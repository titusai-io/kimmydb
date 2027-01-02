//! The field path of a local write: what a `field` collection stores for an insert, a replace
//! and a delete.
//!
//! Pure functions, no transaction. A document of a `field` collection is stored as a record
//! whose `meta` is its merge state in the compact form (`MergeState::encode_compact`) and whose
//! body is the document that state renders. A write loads the state out of the stored record
//! (or starts from nothing), makes the write through the [`Writer`] with the stamp the engine
//! mints, and returns the new meta and the rendered body. The caller writes the record and the
//! oplog entry (the entry carries the same meta).
//!
//! * **One stamp.** The engine's `next_stamp` is called only when the writer needs a stamp, so a
//!   write that changes nothing mints nothing and moves no clock (ADR-208). The record's stamp is
//!   that stamp, which is `max(state.vv)`: the writer's version vector entry is set to the stamp
//!   it was given, and the stamp is strictly above everything the state has seen.
//! * **No loss records.** One member's writes are sequential, so the state of a document that
//!   only this member has written holds no loss record.
//! * **A client's write is held to what can be sent.** The state and the body cross to a peer as one,
//!   so together they are held to `limits::MAX_SENT_BYTES` (ADR-311), on the dry run and so before
//!   a stamp is minted. A delete and a join are never refused for it.
//! * **The document policy does not come here.** A `document` collection keeps its records
//!   and entries as they were (version 1, no meta); the one `if` is at each call site.

use bson::Document;
use kimmy_core::effects::{CellTag, CreationCell, Effects, Outcome, UpsertEffects};
use kimmy_core::limits::{MAX_FIELD_POLICY_LEVELS, check_sent};
use kimmy_core::merge_state::bridge::{bson_to_value, document_to_fields};
use kimmy_core::merge_state::{
    InvalidValue, JoinOptions, MStamp, MergeState, Path, PreparedFreshInsert, StampError,
    StampPlaces, UpdateError, UpdateRefused, Value, Writer, WriterId, Written, paths_len,
};
use kimmy_core::{Error as CoreError, Hlc, Origin, Stamp};

use crate::error::{Result, StorageError};
use crate::state_memory::{Before, ORDINARY_STATE_BYTES, StateMemory};

/// What a field write leaves for the caller to store.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Image {
    /// The compact bytes of the new merge state: the record's and the entry's `meta`.
    pub meta: Vec<u8>,
    /// The document the state renders, in the state's field order. Empty when no life is alive
    /// (a delete): the record is then a tombstone.
    pub body: Vec<u8>,
    /// Whether a life is alive in the new state.
    pub alive: bool,
    /// The stamp the write used, when it made one. `None` for a write that changed nothing.
    pub stamp: Option<Stamp>,
    /// Pre-computed `MergeState::loss_free_hash` when the encoder already produced it (e.g.
    /// [`insert_fresh`]), avoiding a redundant `xxh3_128` pass on the write path.
    pub hash: Option<[u8; 16]>,
}

/// The default join retention `R` of a `field` collection created on a member whose tombstone retention
/// is not configured: 24 hours of oplog window plus the clock bound, in milliseconds, the default of
/// `storage.tombstone_retention_secs`.
pub(crate) const DEFAULT_JOIN_RETENTION_MS: u64 =
    24 * 60 * 60 * 1000 + crate::clock_bound::DEFAULT_MAX_CLOCK_SKEW_MS;

/// Who writes, and under which join retention `R`: the collection's, fixed at its creation, replicated with
/// it and immutable, so that every member computes the same horizon `H = max(vv) - R`. Never read from a
/// local setting after the creation.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct FieldWriter {
    pub writer: WriterId,
    pub retention_ms: u64,
    /// `K` and the cut of the collection's loss records, carried from its creation like `R`.
    pub loss: kimmy_core::LossLimits,
    /// What an insert, a replace or an update is held to: [`kimmy_core::limits::MAX_SENT_BYTES`], and this
    /// much memory for the merge state ([`crate::state_memory`]). `None`, in a test, for neither.
    pub held_to: Option<StateMemory>,
    /// Whether the spent lives of a state are dropped ([`crate::Engine::drop_spent_lives`]).
    pub drops_spent_lives: bool,
}

impl FieldWriter {
    /// The join options of the collection's documents: the library's, with the collection's `R` and its loss limits.
    /// The one place the storage builds them, so every route (an apply, a relayed loss entry, the fold of what was
    /// parked, the rewind, a snapshot page) caps and cuts alike.
    pub(crate) fn options(&self) -> JoinOptions {
        JoinOptions::default()
            .with_retention(self.retention_ms)
            .with_spent_lives_dropped(self.drops_spent_lives)
            .with_loss_limits(usize::from(self.loss.cap), self.loss.cut_bytes as usize)
            .expect("the limits of a collection are validated where it is created or taken")
    }

    /// Refuse what a write left if it could not be sent as one.
    fn admitted(&self, meta: &[u8], body: &[u8]) -> Result<()> {
        if self.held_to.is_some() {
            check_sent(meta.len(), body.len())?;
        }
        Ok(())
    }

    /// [`admit_paths`], if this writer is held to the limit.
    pub(crate) fn admit_paths(&self, doc: &Document) -> Result<()> {
        if self.held_to.is_some() { admit_paths(doc) } else { Ok(()) }
    }

    /// Refuse a write that is to leave `next`, `body` bytes of it, over the record of `before` before the state is
    /// built, if building it takes more memory than one write may take. If not, this is what
    /// [`crate::Engine::make_room`] is to have for it.
    pub(crate) fn admit_memory(
        &self,
        before: Before<'_>,
        next: &Document,
        body: usize,
    ) -> Result<usize> {
        self.held_to.map_or(Ok(0), |memory| memory.admit(before, next, body))
    }
}

/// A writer with the default retention, for the tests of this module and the ones that need a writer and
/// not a collection; production passes the collection's own.
#[cfg(test)]
impl From<WriterId> for FieldWriter {
    fn from(writer: WriterId) -> Self {
        Self {
            writer,
            retention_ms: JoinOptions::default().retention,
            loss: kimmy_core::LossLimits::DEFAULT,
            held_to: Some(StateMemory::UNSET),
            drops_spent_lives: false,
        }
    }
}

/// The merge state a stored record carries. A `field` record without meta is not one this code
/// writes: it is refused as corrupt, not guessed.
pub(crate) fn load(meta: Option<&[u8]>) -> Result<MergeState> {
    let meta = meta.ok_or_else(|| {
        StorageError::Corrupt("a record of a field collection carries no merge state".into())
    })?;
    MergeState::decode_compact(meta)
        .map_err(|e| StorageError::Corrupt(format!("the merge state of a record: {e:?}")))
}

/// [`load`] for a delete, which needs none of the fields ([`MergeState::decode_without_cells`]) but in a state that holds an
/// expiry: only its cells tell which lives are awake ([`MergeState::asleep`]).
pub(crate) fn load_to_delete(stored: Option<&[u8]>) -> Result<MergeState> {
    let meta = stored.ok_or_else(|| {
        StorageError::Corrupt("a record of a field collection carries no merge state".into())
    })?;
    let state = MergeState::decode_without_cells(meta)
        .map_err(|e| StorageError::Corrupt(format!("the merge state of a record: {e:?}")))?;
    if state.has_expiry() { load(stored) } else { Ok(state) }
}

/// The newest wall time any origin of an entry's merged state has written: what U1 holds the entry's state to
/// (`max(vv)`). `None` for an empty version vector.
pub(crate) fn vv_max_wall_ms(meta: &[u8]) -> Result<Option<u64>> {
    let vv = MergeState::vv_of(meta)
        .map_err(|e| StorageError::Corrupt(format!("the merge state of an entry: {e:?}")))?;
    Ok(vv.values().map(|hlc| hlc.wall_ms).max())
}

/// The holes a state applied as state (a page document, a carried delete) leaves: the newest write each
/// writer of its version vector made, by the writer's node and epoch. This member's own live origin is left
/// out: every write of its own epoch is in its own oplog until retention collects it, which has its own
/// path, and a hole over them would send its peers to a snapshot for writes it can serve. An older epoch of
/// its own node is not its live origin and is held like any other.
pub(crate) fn state_holes(vv: &kimmy_core::merge_state::Vv, own: Origin) -> Vec<(Origin, Hlc)> {
    vv.iter()
        .map(|(writer, hlc)| (Origin::new(writer.node, writer.epoch), *hlc))
        .filter(|(origin, _)| *origin != own)
        .collect()
}

pub(crate) fn m_stamp(s: Stamp) -> MStamp {
    s.into()
}

fn refused(what: &str, e: impl std::fmt::Display) -> StorageError {
    StorageError::Core(CoreError::Unsupported(format!("{what}: {e}")))
}

/// The refusal of a whole document the merge state cannot hold, where the writer has answered
/// `None`: it gives no reason, and `None` is also a document that is there already, or one that is
/// the same. Only a write of this member's own client comes here; what a peer sends is joined, and
/// its states are within the limits already.
fn refuse_unholdable(fields: &[(Path, Value)]) -> Result<()> {
    fields.iter().try_for_each(|(path, value)| {
        value.check_input_under(path.segments().len()).map_err(|e| match e {
            InvalidValue::TooDeep => StorageError::Core(CoreError::InvalidUpdate(format!(
                "it would nest a document deeper than {MAX_FIELD_POLICY_LEVELS} levels, the limit \
                 of a collection with the merge policy \"field\""
            ))),
            e => refused("the document", e),
        })
    })
}

/// The writer's refusal of an update or a creation, with its own text, as the request's error
/// (a 400, like any invalid update).
fn update_refused(r: UpdateRefused) -> StorageError {
    StorageError::Core(CoreError::InvalidUpdate(r.to_string()))
}

/// A stamp the writer refused is a defect of the caller, not of the request.
fn stamp_error(e: StampError) -> StorageError {
    StorageError::Corrupt(format!("the write's stamp was refused: {e}"))
}

/// Run one write against `prior` (the stored state, or `None` for a document never stored) and
/// render the result. `mint` is called once per stamp the write needs.
fn write(
    writer: impl Into<FieldWriter>,
    prior: Option<MergeState>,
    mint: &mut dyn FnMut() -> Stamp,
    body: impl FnOnce(
        &mut Writer,
        &mut dyn FnMut() -> MStamp,
    ) -> std::result::Result<Option<Written>, StampError>,
) -> Result<Option<Image>> {
    let writer = writer.into();
    let Some((state, stamp)) = change(writer, prior, mint, body)? else { return Ok(None) };
    let (alive, body) = rendered(&state, &writer.options())?;
    Ok(Some(Image { meta: state.encode_compact(), body, alive, stamp, hash: None }))
}

/// The document `state` renders, and whether it renders one.
fn rendered(state: &MergeState, opts: &JoinOptions) -> Result<(bool, Vec<u8>)> {
    match state.ordered_body(opts) {
        Some(body) => Ok((true, body.map_err(|e| refused("the document", e))?)),
        None => Ok((false, Vec::new())),
    }
}

/// [`write`] without the image: the state that the write leaves, and the stamp it used.
fn change(
    writer: FieldWriter,
    prior: Option<MergeState>,
    mint: &mut dyn FnMut() -> Stamp,
    body: impl FnOnce(
        &mut Writer,
        &mut dyn FnMut() -> MStamp,
    ) -> std::result::Result<Option<Written>, StampError>,
) -> Result<Option<(MergeState, Option<Stamp>)>> {
    let mut w = Writer::from_state(writer.writer, prior.unwrap_or_default(), writer.options());
    let mut minted: Option<Stamp> = None;
    let written = body(&mut w, &mut || {
        let s = mint();
        minted = Some(s);
        m_stamp(s)
    })
    .map_err(stamp_error)?;
    let Some(_written) = written else {
        // `None` is a write that changes nothing, or one the writer refused for the cap.
        return if w.would_hit_writer_cap() {
            Err(update_refused(UpdateRefused::WriterCap))
        } else {
            Ok(None)
        };
    };
    Ok(Some((w.state, minted)))
}

/// What joining a remote entry's state into the stored one leaves for the caller to store.
#[derive(Debug, PartialEq)]
pub(crate) struct Joined {
    /// The compact bytes of the merged state: the record's `meta`.
    pub meta: Vec<u8>,
    /// The document the merged state renders; empty when no life is alive.
    pub body: Vec<u8>,
    /// Whether a life is alive in the merged state.
    pub alive: bool,
    /// Whether the merged state differs from the stored one. A join that does not change it is an
    /// entry the member already covers: nothing is rewritten.
    pub changed: bool,
    /// The loss records the join put into the state that it did not hold: each enters the state here, so the member
    /// appends an entry of its own for it (V6M2).
    pub fresh: Vec<(kimmy_core::merge_state::LossKey, kimmy_core::merge_state::LossValue)>,
    /// What the cap and the cut did to the records of the join, for the refused-records metric.
    pub loss_counts: kimmy_core::merge_state::LossCounts,
}

/// The apply of one replicated entry of a `field` collection: the join of the state it carries
/// into `prior` (the stored state, or `None` for a document never held). Pure, and a semilattice
/// join: the same entries in any order, with repeats, give the same state. Loss records the join
/// reports are not kept here (records are converged by Step 4).
///
/// Both states are taken apart into the merged one: a join of two wide states takes the memory of the
/// two and no more. `stored` is what `prior` was read from. One state has one form, so whether the
/// join changed it is told by the bytes, and no copy of it is kept to compare.
pub(crate) fn join(
    writer: impl Into<FieldWriter>,
    stored: Option<&[u8]>,
    prior: Option<MergeState>,
    other: MergeState,
) -> Result<Joined> {
    let writer = writer.into();
    let opts = writer.options();
    let mut w = Writer::from_state(writer.writer, prior.unwrap_or_default(), opts.clone());
    let (fresh, loss_counts) = w.absorb(other);
    let (alive, body) = rendered(&w.state, &opts)?;
    let fresh = fresh
        .into_iter()
        .filter_map(|key| w.state.losses.get(&key).cloned().map(|value| (key, value)))
        .collect();
    let meta = w.state.encode_compact();
    let changed = match stored {
        Some(stored) => stored != meta,
        None => w.state != MergeState::default(),
    };
    Ok(Joined { meta, body, alive, changed, fresh, loss_counts })
}

/// What a member tells the others of a document in an entry of its own, written at `stamp` (ADR-335): `state` as it stands.
/// `None` where it is too large to be sent as one.
pub(crate) fn told(
    writer: impl Into<FieldWriter>,
    mut state: MergeState,
    stamp: Stamp,
) -> Result<Option<Image>> {
    let writer = writer.into();
    let at = m_stamp(stamp);
    state.vv.insert(at.writer, at.hlc);
    let (alive, body) = rendered(&state, &writer.options())?;
    let meta = state.encode_compact();
    Ok(match writer.admitted(&meta, &body) {
        Ok(()) => Some(Image { meta, body, alive, stamp: Some(stamp), hash: None }),
        Err(_) => None,
    })
}

/// The newest write `state` has seen.
fn newest(state: &MergeState) -> Hlc {
    state.vv.values().copied().max().unwrap_or(Hlc::ZERO)
}

/// A stamp for a dry run: strictly above everything `prior` has seen, so the writer accepts it,
/// and never minted by the engine. A replace is run once with it to learn what it would store
/// (the validator and the indexes need the post-image before the engine mints the real stamp,
/// ADR-148), and once more with the real one.
pub(crate) fn provisional(writer: WriterId, prior: Option<&MergeState>) -> Stamp {
    let top = prior.map_or(Hlc::ZERO, newest);
    Stamp::new(Hlc::new(top.wall_ms.saturating_add(1), 0), writer.node, writer.epoch)
}

/// An insert: a new life, over `prior` when the key holds a tombstone. `None` when a life is
/// alive already (the caller has checked the key; this is the writer's own refusal).
pub(crate) fn insert(
    writer: impl Into<FieldWriter>,
    prior: Option<MergeState>,
    doc: &Document,
    mint: &mut dyn FnMut() -> Stamp,
) -> Result<Option<Image>> {
    let writer = writer.into();
    writer.admit_paths(doc)?;
    let fields = document_to_fields(doc).map_err(|e| refused("the document", e))?;
    let image = write(writer, prior, mint, |w, stamp| w.insert_stamped(&fields, stamp))?;
    if image.is_none() {
        refuse_unholdable(&fields)?;
    }
    if let Some(image) = &image {
        writer.admitted(&image.meta, &image.body)?;
    }
    Ok(image)
}

/// Refuse `doc`, what a write is to leave, if the paths of its fields are over the limit alone. The write itself builds
/// a state that names each of them several times before anyone knows its size, and that can be thousands of times what a
/// request may hold.
fn admit_paths(doc: &Document) -> Result<()> {
    let paths = paths_len(doc);
    if paths > kimmy_core::limits::MAX_SENT_BYTES {
        check_sent(paths, bson::serialize_to_vec(doc)?.len())?;
    }
    Ok(())
}

/// At least what the merge state of a freshly inserted document takes, for any document whose BSON takes `body` bytes.
pub(crate) fn state_of_any_insert(body: usize) -> usize {
    // A field takes 2 bytes beside its name, so `n` fields under names of `body - 2n` bytes are the most of `n` and of
    // the length of a path at once: `body * body / 8` bytes of paths, and the state has each three times.
    (body.saturating_mul(body) / 8).saturating_mul(3).saturating_add(64 * body + 4096)
}

/// Whether an insert is so small that its state is within the limit whatever the document looks like, one of 10 KB
/// say. `prior` is the length of the state of the tombstone that it goes over.
pub(crate) fn always_admitted(prior: usize, body: usize) -> bool {
    let most = state_of_any_insert(body).saturating_add(prior).saturating_add(body);
    most <= kimmy_core::limits::MAX_SENT_BYTES
}

/// `doc`, `body` bytes of it, prepared to be inserted fresh by a writer that is `held_to` a limit, or to none. Refused if
/// it could not be sent, and before the work that takes long for one that is far from it: its paths are sorted, and one of
/// 1 MB is compared to the next. Refused too if its merge state would take more memory than one write may: the insert
/// itself does not build it, but every later write of the document does.
pub(crate) fn prepare_fresh(
    held_to: Option<StateMemory>,
    doc: &Document,
    body: usize,
) -> Result<std::result::Result<PreparedFreshInsert<'_>, InvalidValue>> {
    if let Some(memory) = held_to {
        memory.admit(Before::NONE, doc, body)?;
    }
    let measured = held_to.is_some() && !always_admitted(0, body);
    if measured {
        admit_paths(doc)?;
    }
    let prepared = MergeState::prepare_fresh_insert(doc);
    if let (true, Ok(prepared)) = (measured, &prepared) {
        prepared.check_sent(body)?;
    }
    Ok(prepared)
}

/// Validate a `Field` insert without mutating state or minting a stamp (Phase 1 of combined
/// writes, preserving ADR-208 non-minting across multi-doc batches). `body` is the length of
/// `doc` as it is stored.
///
/// For fresh inserts (`prior_meta.is_none()`), returns `Ok(Some(prepared))` on the 1-pass compact
/// fast path, or `Ok(None)` if the full bridge accepts the document via the fallback writer.
/// For tombstone resurrections (`prior_meta.is_some()`), loads the prior merge state and dry-runs
/// `insert` with a provisional stamp so `Unsupported`, `Corrupt`, and `WriterCap` failures are
/// surfaced before any redb mutation.
pub(crate) fn validate_insert<'a>(
    writer: impl Into<FieldWriter>,
    prior_meta: Option<&[u8]>,
    doc: &'a Document,
    body: usize,
) -> Result<Option<PreparedFreshInsert<'a>>> {
    let writer = writer.into();
    match prior_meta {
        None => match prepare_fresh(writer.held_to, doc, body)? {
            Ok(prepared) => Ok(Some(prepared)),
            Err(_) => {
                // Surface the exact error message `insert` would produce on refused values.
                let fields = document_to_fields(doc).map_err(|e| refused("the document", e))?;
                refuse_unholdable(&fields)?;
                Ok(None)
            }
        },
        Some(meta) => {
            writer.admit_memory(Before { state: meta, ..Before::NONE }, doc, body)?;
            let prior = load(Some(meta))?;
            let probe = provisional(writer.writer, Some(&prior));
            let _ = insert(writer, Some(prior), doc, &mut || probe)?.ok_or_else(|| {
                StorageError::Corrupt("an insert over a live field document".into())
            })?;
            Ok(None)
        }
    }
}

/// Encode an already-validated [`kimmy_core::merge_state::PreparedFreshInsert`] with a freshly
/// minted stamp, reusing the caller's serialized BSON `body`.
pub(crate) fn encode_prepared_fresh(
    writer: impl Into<FieldWriter>,
    prepared: PreparedFreshInsert<'_>,
    body: Vec<u8>,
    mint: &mut dyn FnMut() -> Stamp,
) -> Result<Option<Image>> {
    let writer = writer.into();
    let stamp = mint();
    let mstamp = m_stamp(stamp);
    if mstamp.writer != writer.writer {
        return Err(stamp_error(StampError::OtherWriter {
            writer: writer.writer,
            stamp: mstamp.writer,
        }));
    }
    if mstamp.hlc <= Hlc::ZERO {
        return Err(stamp_error(StampError::NotAbove { top: Hlc::ZERO, stamp: mstamp.hlc }));
    }
    let (meta, hash) = prepared.encode_compact(mstamp.writer, mstamp.hlc);
    Ok(Some(Image { meta, body, alive: true, stamp: Some(stamp), hash: Some(hash) }))
}

/// Stamp an off-lock [`kimmy_core::merge_state::PreparedFreshTemplate`] in place with a freshly
/// minted stamp, reusing the caller's serialized BSON `body` (ADR-299).
pub(crate) fn stamp_prepared_template(
    writer: impl Into<FieldWriter>,
    template: kimmy_core::merge_state::PreparedFreshTemplate,
    body: Vec<u8>,
    mint: &mut dyn FnMut() -> Stamp,
) -> Result<Option<Image>> {
    let writer = writer.into();
    let stamp = mint();
    let mstamp = m_stamp(stamp);
    if mstamp.writer != writer.writer || template.writer() != writer.writer {
        return Err(stamp_error(StampError::OtherWriter {
            writer: writer.writer,
            stamp: mstamp.writer,
        }));
    }
    if mstamp.hlc <= Hlc::ZERO {
        return Err(stamp_error(StampError::NotAbove { top: Hlc::ZERO, stamp: mstamp.hlc }));
    }
    let (meta, hash) = template.stamp_into(mstamp.hlc);
    Ok(Some(Image { meta, body, alive: true, stamp: Some(stamp), hash: Some(hash) }))
}

/// Fast path for a fresh insert (`prior == None`) when the caller already holds `doc` and its
/// serialized BSON `body`.
///
/// Emits bit-for-bit identical `meta`, `body`, `stamp`, and `loss_free_hash` as [`insert`]
/// without constructing a [`MergeState`], running `ordered_document`, or re-serializing BSON.
/// Falls back to [`insert`] if `doc` contains any value the fast encoder refuses, preserving
/// exact error types, messages, and ADR-208 non-minting behavior.
pub(crate) fn insert_fresh(
    writer: impl Into<FieldWriter>,
    doc: &Document,
    body: Vec<u8>,
    mint: &mut dyn FnMut() -> Stamp,
) -> Result<Option<Image>> {
    let writer = writer.into();
    let Ok(prepared) = MergeState::prepare_fresh_insert(doc) else {
        return insert(writer, None, doc, mint);
    };
    encode_prepared_fresh(writer, prepared, body, mint)
}

/// What a write makes of a document that stands.
#[derive(Clone, Copy)]
pub(crate) enum Change<'a> {
    /// A replace: the fields that changed are set, the ones that are gone are unset, as one write.
    Replace(&'a Document),
    /// An operator update as effects: the writer applies them as one write at one stamp, so a
    /// concurrent write of another field, or another member's increment, is kept by the join.
    Update(&'a Effects),
}

impl<'a> Change<'a> {
    /// The update that `effects` are, or without any the replace that leaves `doc`.
    pub(crate) fn of(effects: Option<&'a Effects>, doc: &'a Document) -> Self {
        effects.map_or(Self::Replace(doc), Self::Update)
    }
}

/// [`change`] for one that `how` describes.
fn made(
    writer: FieldWriter,
    prior: MergeState,
    how: Change<'_>,
    mint: &mut dyn FnMut() -> Stamp,
) -> Result<Option<(MergeState, Option<Stamp>)>> {
    let effects = match how {
        Change::Replace(doc) => {
            let fields = document_to_fields(doc).map_err(|e| refused("the document", e))?;
            let left = change(writer, Some(prior), mint, |w, stamp| {
                w.write_replace_stamped(&fields, stamp)
            })?;
            if left.is_none() {
                refuse_unholdable(&fields)?;
            }
            return Ok(left);
        }
        Change::Update(effects) => effects,
    };
    let mut refusal = None;
    let left =
        change(writer, Some(prior), mint, |w, stamp| match effects.apply_stamped(w, stamp) {
            Ok(Outcome::Modified(written)) => Ok(Some(*written)),
            Ok(Outcome::Unchanged) => Ok(None),
            Ok(Outcome::Refused(r)) | Err(UpdateError::Refused(r)) => {
                refusal = Some(r);
                Ok(None)
            }
            Err(UpdateError::Stamp(e)) => Err(e),
        })?;
    match refusal {
        Some(r) => Err(update_refused(r)),
        None => Ok(left),
    }
}

/// [`Change::Replace`] made at once. `None` when nothing would change: no stamp is minted and nothing is stored.
#[cfg(test)]
pub(crate) fn replace(
    writer: impl Into<FieldWriter>,
    prior: MergeState,
    doc: &Document,
    mint: &mut dyn FnMut() -> Stamp,
) -> Result<Option<Image>> {
    let writer = writer.into();
    let Some((state, stamp)) = made(writer, prior, Change::Replace(doc), mint)? else {
        return Ok(None);
    };
    let (alive, body) = rendered(&state, &writer.options())?;
    Ok(Some(Image { meta: state.encode_compact(), body, alive, stamp, hash: None }))
}

/// A write of a stored document that is made but for its stamp: what it leaves is known, and nothing
/// is minted yet (ADR-148).
pub(crate) struct DryRun {
    /// The document it leaves.
    pub body: Vec<u8>,
    rest: Rest,
}

/// What is left to do of a [`DryRun`].
enum Rest {
    /// The stamp is put into the state it leaves, whose newest write until then is `top`.
    Stamp { meta: Vec<u8>, places: StampPlaces, top: Hlc },
    /// It is made again, into the state it found; `None` for one to be decoded again.
    All(Option<MergeState>),
}

/// Make the write `how` into the stored state `meta`, up to its stamp. `None` when nothing would
/// change: no stamp is to be minted and nothing to be stored. A refusal of the writer is an error
/// here. The caller has held the document that results to [`FieldWriter::admit_paths`] and
/// [`FieldWriter::admit_memory`]; `sent` is a replace's document as it came, encoded.
pub(crate) fn dry_run(
    writer: FieldWriter,
    meta: Option<&[u8]>,
    how: Change<'_>,
    sent: &[u8],
) -> Result<Option<DryRun>> {
    let prior = load(meta)?;
    let probe = provisional(writer.writer, Some(&prior));
    let top = newest(&prior);
    let once = prior.stamps_are_only_compared();
    // To copy a state takes less than to decode it again, and twice the memory.
    let copied = !once && meta.is_some_and(|meta| meta.len() <= ORDINARY_STATE_BYTES);
    let copy = copied.then(|| prior.clone());
    let Some((state, _)) = made(writer, prior, how, &mut || probe)? else { return Ok(None) };
    let (_, body) = rendered(&state, &writer.options())?;
    // A replace whose document is not kept as it was sent is made again with the one that is kept.
    let once = once && (matches!(how, Change::Update(_)) || body == sent);
    let (meta, places) = state.encode_to_stamp(probe.hlc);
    writer.admitted(&meta, &body)?;
    let rest = if once { Rest::Stamp { meta, places, top } } else { Rest::All(copy) };
    Ok(Some(DryRun { body, rest }))
}

impl DryRun {
    /// The merge state that the write leaves, with the stamp that `mint` gives, and that stamp. `meta` is the state it
    /// was made into, and `how` the write; for a replace, of the document that [`DryRun::body`] is.
    pub(crate) fn finish(
        self,
        writer: FieldWriter,
        meta: Option<&[u8]>,
        how: Change<'_>,
        mint: &mut dyn FnMut() -> Stamp,
    ) -> Result<(Stamp, Vec<u8>)> {
        let prior = match self.rest {
            Rest::Stamp { mut meta, places, top } => {
                return Ok((put_stamp(writer, &mut meta, &places, top, mint)?, meta));
            }
            Rest::All(Some(prior)) => prior,
            Rest::All(None) => load(meta)?,
        };
        let again = || StorageError::Corrupt("a write the dry run made was refused".into());
        let (state, stamp) = made(writer, prior, how, mint)?.ok_or_else(again)?;
        let (_, body) = rendered(&state, &writer.options())?;
        if body != self.body {
            return Err(StorageError::Corrupt(
                "the stored image differs from the image of the dry run".into(),
            ));
        }
        let meta = state.encode_compact();
        writer.admitted(&meta, &body)?;
        Ok((stamp.expect("a write that changes mints a stamp"), meta))
    }
}

/// The path of every field of `doc`, in its order, a document-valued field before its members:
/// the order `UpsertEffects::creation_list` asks for.
fn post_image_order(doc: &Document) -> Vec<Path> {
    fn walk(d: &Document, above: Option<&Path>, out: &mut Vec<Path>) {
        for (name, value) in d {
            // Below what is no path there is none either.
            let Some(at) = Path::below(above, name) else { continue };
            out.push(at.clone());
            if let bson::Bson::Document(inner) = value {
                walk(inner, Some(&at), out);
            }
        }
    }
    let mut out = Vec::new();
    walk(doc, None, &mut out);
    out
}

/// The creation of an upsert that matched nothing, as the writer's typed creation entry: the
/// filter's equalities, `$setOnInsert`, `$set` and the increments (typed, as counters) in the
/// order of `doc`, the document the engine would insert, which names the `_id`. One record, one
/// entry: the stamp is the later of the two the writer takes (the creation and, beside creation
/// cells, the increment write).
pub(crate) fn upsert(
    writer: impl Into<FieldWriter>,
    prior: Option<MergeState>,
    fx: &UpsertEffects,
    doc: &Document,
    mint: &mut dyn FnMut() -> Stamp,
) -> Result<Option<Image>> {
    let writer = writer.into();
    let Some((state, stamp)) = upserted(writer, prior, fx, doc, mint)? else { return Ok(None) };
    let (alive, body) = rendered(&state, &writer.options())?;
    let meta = state.encode_compact();
    writer.admitted(&meta, &body)?;
    Ok(Some(Image { meta, body, alive, stamp, hash: None }))
}

/// A creation that is made but for its stamp, as a [`DryRun`] is: a refusal has minted nothing, and
/// the state is not made a second time to be written.
pub(crate) struct Creation {
    meta: Vec<u8>,
    /// Of each stamp that it takes: the creation's, and that of the increments beside it.
    places: Vec<StampPlaces>,
    body: Vec<u8>,
    alive: bool,
}

/// The dry run of [`upsert`]. `None` where the creation has to be made again to be written: over
/// a stored state, whose deletes are ended by how old they are.
pub(crate) fn dry_upsert(
    writer: FieldWriter,
    prior: Option<MergeState>,
    fx: &UpsertEffects,
    doc: &Document,
) -> Result<Option<Creation>> {
    #[cfg(test)]
    CREATIONS_MADE.with(|n| n.set(n.get() + 1));
    let over_nothing = prior.is_none();
    let mut probe = provisional(writer.writer, prior.as_ref());
    let mut minted = Vec::new();
    let mut mint = || {
        probe.hlc.wall_ms += 1;
        minted.push(probe.hlc);
        probe
    };
    let made = upserted(writer, prior, fx, doc, &mut mint)?;
    let Some((state, _)) = made else { return Ok(None) };
    let (alive, body) = rendered(&state, &writer.options())?;
    let (meta, places) = state.encode_to_stamps(&minted);
    writer.admitted(&meta, &body)?;
    Ok(over_nothing.then_some(Creation { meta, places, body, alive }))
}

#[cfg(test)]
thread_local! {
    /// How many creations of an upsert this thread has made.
    pub(crate) static CREATIONS_MADE: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl Creation {
    /// What is stored, with the stamps that `mint` gives.
    pub(crate) fn finish(
        self,
        writer: FieldWriter,
        mint: &mut dyn FnMut() -> Stamp,
    ) -> Result<Image> {
        let Self { mut meta, places, body, alive } = self;
        let mut stamp: Option<Stamp> = None;
        for places in &places {
            let top = stamp.map_or(Hlc::ZERO, |last| last.hlc);
            stamp = Some(put_stamp(writer, &mut meta, places, top, mint)?);
        }
        Ok(Image { meta, body, alive, stamp, hash: None })
    }
}

/// Mint the stamp of a write and put it into the state the write leaves, whose newest write until
/// then is `top`.
fn put_stamp(
    writer: FieldWriter,
    meta: &mut [u8],
    places: &StampPlaces,
    top: Hlc,
    mint: &mut dyn FnMut() -> Stamp,
) -> Result<Stamp> {
    let stamp = mint();
    let made = m_stamp(stamp);
    if made.writer != writer.writer {
        let (writer, stamp) = (writer.writer, made.writer);
        return Err(stamp_error(StampError::OtherWriter { writer, stamp }));
    }
    if made.hlc <= top {
        return Err(stamp_error(StampError::NotAbove { top, stamp: made.hlc }));
    }
    places.put(made.hlc, meta);
    Ok(stamp)
}

/// The state that [`upsert`] leaves, with the later of its stamps.
fn upserted(
    writer: FieldWriter,
    prior: Option<MergeState>,
    fx: &UpsertEffects,
    doc: &Document,
    mint: &mut dyn FnMut() -> Stamp,
) -> Result<Option<(MergeState, Option<Stamp>)>> {
    writer.admit_paths(doc)?;
    let order = post_image_order(doc);
    // The effects never name `_id` (it is the upsert's key, the engine's); the document's own
    // `_id` is the first cell of the creation, as it is the first field of an insert.
    let mut cells = fx.creation_list(&order).map_err(update_refused)?;
    if let Some(id) = doc.get("_id") {
        let value = bson_to_value(id).map_err(|e| refused("the _id", e))?;
        let path = Path::flat("_id").map_err(|e| refused("the _id", e))?;
        cells.insert(0, CreationCell { path, value, tag: CellTag::Plain });
    }
    let mut refusal = None;
    let left =
        change(writer, prior, mint, |w, stamp| match w.upsert_create_stamped(&cells, stamp) {
            Ok((created, _)) => Ok(Some(created)),
            Err(UpdateError::Refused(r)) => {
                refusal = Some(r);
                Ok(None)
            }
            Err(UpdateError::Stamp(e)) => Err(e),
        })?;
    match refusal {
        Some(r) => Err(update_refused(r)),
        None => Ok(left),
    }
}

/// A delete: the state keeps the delete and its context, so the record is a tombstone that
/// still carries the state. `None` when no life is alive.
pub(crate) fn delete(
    writer: impl Into<FieldWriter>,
    prior: MergeState,
    mint: &mut dyn FnMut() -> Stamp,
) -> Result<Option<Image>> {
    write(writer, Some(prior), mint, |w, stamp| w.write_delete_stamped(stamp))
}

/// A delete by age (ADR-335): it ends what `prior` has seen and nothing else. `None` when no life is alive.
pub(crate) fn expire(
    writer: impl Into<FieldWriter>,
    prior: MergeState,
    mint: &mut dyn FnMut() -> Stamp,
) -> Result<Option<Image>> {
    write(writer, Some(prior), mint, |w, stamp| w.write_expiry_stamped(stamp))
}

#[cfg(test)]
mod tests {
    use bson::doc;
    use kimmy_core::{Epoch, Hlc, NodeId};

    use super::*;

    fn wid(n: u8) -> WriterId {
        WriterId { node: NodeId::from_bytes([n; 16]), epoch: Epoch::ZERO }
    }

    /// A clock for the test: each call hands out the next HLC for `writer`.
    struct Clock {
        writer: WriterId,
        at: u64,
        calls: usize,
    }

    impl Clock {
        fn new(writer: WriterId) -> Self {
            Self { writer, at: 100, calls: 0 }
        }
        fn mint(&mut self) -> Stamp {
            self.calls += 1;
            self.at += 10;
            Stamp::new(Hlc::new(self.at, 0), self.writer.node, self.writer.epoch)
        }
    }

    fn bytes(d: &Document) -> Vec<u8> {
        bson::serialize_to_vec(d).unwrap()
    }

    fn state_of(i: &Image) -> MergeState {
        MergeState::decode_compact(&i.meta).unwrap()
    }

    #[test]
    fn an_insert_renders_the_document_in_its_field_order_and_stamps_it() {
        let w = wid(1);
        let mut c = Clock::new(w);
        let d = doc! { "_id": 1, "z": 1, "a": { "y": 2, "b": 3 }, "m": [1, 2] };
        let img = insert(w, None, &d, &mut || c.mint()).unwrap().expect("an insert writes");
        assert_eq!(img.body, bytes(&d), "the body is the document, bytes and order");
        assert!(img.alive);
        assert_eq!(c.calls, 1, "one stamp for an insert");
        let stamp = img.stamp.expect("a stamp");
        let state = state_of(&img);
        assert_eq!(state.vv.values().copied().max(), Some(stamp.hlc), "record stamp == max(vv)");
        assert!(state.losses.is_empty(), "sequential writes of one member make no loss record");
    }

    #[test]
    fn a_replace_that_changes_nothing_mints_nothing_and_one_that_changes_makes_one_stamp() {
        let w = wid(1);
        let mut c = Clock::new(w);
        let d = doc! { "_id": 1, "a": 1, "b": "x" };
        let first = insert(w, None, &d, &mut || c.mint()).unwrap().unwrap();
        let calls = c.calls;
        assert!(
            replace(w, state_of(&first), &d, &mut || c.mint()).unwrap().is_none(),
            "the same document is no write"
        );
        assert_eq!(c.calls, calls, "no stamp was minted for it (ADR-208)");

        let d2 = doc! { "_id": 1, "a": 2, "c": true };
        let second = replace(w, state_of(&first), &d2, &mut || c.mint()).unwrap().unwrap();
        assert_eq!(c.calls, calls + 1, "one stamp for a replace");
        assert_eq!(second.body, bytes(&d2));
        let state = state_of(&second);
        assert_eq!(state.vv.values().copied().max(), second.stamp.map(|s| s.hlc));
        assert!(state.losses.is_empty());
    }

    #[test]
    fn a_delete_leaves_a_tombstone_that_keeps_the_state_and_an_insert_over_it_is_a_new_life() {
        let w = wid(1);
        let mut c = Clock::new(w);
        let d = doc! { "_id": 1, "a": 1 };
        let first = insert(w, None, &d, &mut || c.mint()).unwrap().unwrap();
        let gone = delete(w, state_of(&first), &mut || c.mint()).unwrap().unwrap();
        assert!(!gone.alive && gone.body.is_empty());
        assert!(!gone.meta.is_empty(), "the tombstone keeps the state");
        assert!(
            delete(w, state_of(&gone), &mut || c.mint()).unwrap().is_none(),
            "nothing to delete"
        );

        let d2 = doc! { "_id": 1, "b": 2 };
        let back = insert(w, Some(state_of(&gone)), &d2, &mut || c.mint()).unwrap().unwrap();
        assert_eq!(back.body, bytes(&d2));
        assert!(back.alive);
        let (s1, s2) = (state_of(&gone), state_of(&back));
        assert!(s2.lives.len() > s1.lives.len(), "a new life, the old one kept for the join");
        assert!(s2.losses.is_empty());
    }

    #[test]
    fn a_live_document_refuses_an_insert_and_a_field_record_without_meta_is_corrupt() {
        let w = wid(1);
        let mut c = Clock::new(w);
        let d = doc! { "_id": 1 };
        let first = insert(w, None, &d, &mut || c.mint()).unwrap().unwrap();
        let calls = c.calls;
        assert!(insert(w, Some(state_of(&first)), &d, &mut || c.mint()).unwrap().is_none());
        assert_eq!(c.calls, calls, "a refused insert mints nothing");
        assert!(matches!(load(None), Err(StorageError::Corrupt(_))));
        assert!(matches!(load(Some(b"not a state")), Err(StorageError::Corrupt(_))));
    }

    #[test]
    fn a_stamp_not_above_the_state_is_refused_and_writes_nothing() {
        let w = wid(1);
        let mut c = Clock::new(w);
        let first = insert(w, None, &doc! { "_id": 1, "a": 1 }, &mut || c.mint()).unwrap().unwrap();
        let mut low = || Stamp::new(Hlc::new(5, 0), w.node, w.epoch);
        let r = replace(w, state_of(&first), &doc! { "_id": 1, "a": 2 }, &mut low);
        assert!(r.is_err(), "{r:?}");
    }

    /// An older epoch of the receiver's own node is not its live origin: its writes are held like any other's.
    #[test]
    fn an_older_epoch_of_the_receivers_own_node_is_not_skipped() {
        let node = NodeId::from_bytes([3; 16]);
        let own = Origin::new(node, Epoch::from_u64(2));
        let older = Origin::new(node, Epoch::from_u64(1));
        let other = Origin::new(NodeId::from_bytes([4; 16]), Epoch::from_u64(1));
        let mut vv = kimmy_core::merge_state::Vv::new();
        for (origin, wall) in [(own, 30u64), (older, 20), (other, 10)] {
            vv.insert(
                kimmy_core::merge_state::WriterId { node: origin.node, epoch: origin.epoch },
                Hlc::new(wall, 0),
            );
        }

        let holes = state_holes(&vv, own);

        let origins: Vec<Origin> = holes.iter().map(|(origin, _)| *origin).collect();
        assert!(!origins.contains(&own), "the live origin is skipped: {origins:?}");
        assert!(origins.contains(&older), "an older epoch of the same node is not: {origins:?}");
        assert!(origins.contains(&other), "nor is another node: {origins:?}");
    }

    #[test]
    fn insert_fresh_matches_insert_byte_for_byte_and_preserves_refusals() {
        let w = wid(5);
        let cases = [
            doc! { "_id": 1, "z": 1, "a": { "y": 2, "b": 3 }, "m": [1, 2, { "k": "v", "a": 0 }] },
            doc! { "_id": "empty-sub", "e": {}, "arr": [] },
            doc! {
                "_id": bson::oid::ObjectId::from_bytes([7; 12]),
                "null": bson::Bson::Null,
                "i32": 7i32,
                "i64": 1i64 << 42,
                "dbl": -0.0f64,
                "dec": bson::Bson::Decimal128(bson::Decimal128::from_bytes([0x11; 16])),
                "s": "unicode café 🦀",
                "b": true,
                "d": bson::Bson::DateTime(bson::DateTime::from_millis(123456)),
                "bin": bson::Bson::Binary(bson::Binary {
                    subtype: bson::spec::BinarySubtype::Uuid,
                    bytes: vec![1; 16],
                }),
                "ts": bson::Bson::Timestamp(bson::Timestamp { time: 9, increment: 2 }),
                "re": bson::Bson::RegularExpression(bson::Regex {
                    pattern: "^foo".try_into().unwrap(),
                    options: "i".try_into().unwrap(),
                }),
                "a.b": { "$c": 1, "": 2 },
            },
        ];

        for d in &cases {
            let mut c1 = Clock::new(w);
            let mut c2 = Clock::new(w);
            let slow = insert(w, None, d, &mut || c1.mint()).unwrap().unwrap();
            let fast = insert_fresh(w, d, bytes(d), &mut || c2.mint()).unwrap().unwrap();
            assert_eq!(fast.meta, slow.meta, "meta mismatch for {d:?}");
            assert_eq!(fast.body, slow.body, "body mismatch for {d:?}");
            assert_eq!(fast.alive, slow.alive);
            assert_eq!(fast.stamp, slow.stamp);
            assert_eq!(c2.calls, 1);
            assert_eq!(
                fast.hash,
                Some(MergeState::loss_free_hash_of(&slow.meta).unwrap()),
                "hash mismatch for {d:?}"
            );
        }

        // Unsupported BSON type falls back cleanly and mints nothing.
        let mut c = Clock::new(w);
        let bad = doc! { "_id": 1, "x": bson::Bson::MinKey };
        let err = insert_fresh(w, &bad, bytes(&bad), &mut || c.mint()).unwrap_err();
        assert!(matches!(err, StorageError::Core(CoreError::Unsupported(_))));
        assert_eq!(c.calls, 0, "refused insert_fresh must not mint a stamp");

        // Zero HLC stamp is refused as Corrupt, matching Writer::tick_to.
        let good = doc! { "_id": 1 };
        let mut zero = || Stamp::new(Hlc::ZERO, w.node, w.epoch);
        assert!(matches!(
            insert_fresh(w, &good, bytes(&good), &mut zero),
            Err(StorageError::Corrupt(_))
        ));
    }

    /// A write that is made but for its stamp, and given the stamp then, leaves what the same write leaves that is made
    /// with it: over random histories of two writers, into states of one life and of several, long ones and short ones.
    #[test]
    fn a_write_that_gets_its_stamp_later_is_the_write_that_is_made_with_it() {
        use bson::Bson;
        use kimmy_core::merge_state::Value;

        let writer = FieldWriter::from(wid(1));
        let opts = writer.options();
        let (mut stamped, mut copied, mut decoded, mut unchanged, mut refused) = (0, 0, 0, 0, 0);
        for seed in 1u64..300 {
            let mut x = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
            let mut below = move |n: u64| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x % n
            };
            let filler = if seed % 10 == 0 { ORDINARY_STATE_BYTES } else { 10 };
            let value = |r: u64| match r % 5 {
                0 => Bson::from(doc! { "x": r as i32, "y": { "z": r as i64 } }),
                1 => Bson::from(vec![r as i32, 1]),
                2 => Bson::from(format!("text {r}")),
                _ => Bson::from(r as i32),
            };
            let first = doc! { "_id": 1, "a": 1, "b": "x", "filler": "x".repeat(filler) };
            let wall = std::cell::Cell::new(100);
            let next = |by| {
                wall.set(wall.get() + by);
                Stamp::new(Hlc::new(wall.get(), (by % 3) as u16), wid(1).node, wid(1).epoch)
            };
            let mut meta = insert(writer, None, &first, &mut || next(1)).unwrap().unwrap().meta;
            for _ in 0..12 {
                let prior = load(Some(&meta)).unwrap();
                let (alive, body) = rendered(&prior, &opts).unwrap();
                if !alive || below(12) == 0 {
                    // Another life of the document.
                    if alive {
                        let gone = delete(writer, prior, &mut || next(1)).unwrap().unwrap();
                        meta = gone.meta;
                    }
                    let prior = load(Some(&meta)).unwrap();
                    meta =
                        insert(writer, Some(prior), &first, &mut || next(1)).unwrap().unwrap().meta;
                    continue;
                }
                let mut doc = kimmy_core::document_of_body(&body).unwrap();
                if below(8) == 0 {
                    // A write of another member, over the same state.
                    let at = Hlc::new(wall.get() + below(3), 7);
                    let at = Stamp::new(at, wid(2).node, wid(2).epoch);
                    let mut theirs = doc.clone();
                    theirs.insert("theirs", value(below(1000)));
                    let other = replace(wid(2), prior.clone(), &theirs, &mut || at).unwrap();
                    if below(2) == 0 {
                        doc.insert("ours", value(below(1000)));
                        let ours = replace(writer, prior, &doc, &mut || next(1)).unwrap();
                        meta = ours.map_or(meta, |image| image.meta);
                    }
                    if let Some(other) = other {
                        let (prior, other) = (load(Some(&meta)).unwrap(), state_of(&other));
                        meta = join(writer, Some(&meta), Some(prior), other).unwrap().meta;
                        next(5);
                    }
                    continue;
                }
                let name = ["a", "b", "c", "d"][below(4) as usize];
                let mut effects = Effects::new();
                let by_effects = below(2) == 0;
                match below(5) {
                    0 => {
                        doc.remove(name);
                        effects.unset(Path::flat(name).unwrap());
                    }
                    1 => {
                        // Moved to the end, or for effects one more.
                        let moved = doc.remove(name).unwrap_or(Bson::Null);
                        doc.insert(name, moved);
                        effects.inc(Path::flat(name).unwrap(), Value::Int32(1));
                    }
                    2 => {}
                    _ => {
                        let value = value(below(1000));
                        effects.set(Path::flat(name).unwrap(), bson_to_value(&value).unwrap());
                        doc.insert(name, value);
                    }
                }
                let effects = by_effects.then_some(&effects);
                let sent = bytes(&doc);
                let probe = provisional(writer.writer, Some(&prior));
                let made_with = |how, stamp| {
                    let made = made(writer, load(Some(&meta)).unwrap(), how, &mut || stamp)?;
                    Ok::<_, StorageError>(made.map(|(state, _)| {
                        (state.encode_compact(), rendered(&state, &opts).unwrap().1)
                    }))
                };
                let dry = dry_run(writer, Some(&meta), Change::of(effects, &doc), &sent);
                let left = match (made_with(Change::of(effects, &doc), probe), dry) {
                    (Err(at_once), Err(dry)) => {
                        assert_eq!(dry.to_string(), at_once.to_string());
                        refused += 1;
                        continue;
                    }
                    (Ok(None), Ok(None)) => {
                        unchanged += 1;
                        continue;
                    }
                    (Ok(Some((_, body))), Ok(Some(dry))) => {
                        assert_eq!(dry.body, body);
                        match &dry.rest {
                            Rest::Stamp { .. } => stamped += 1,
                            Rest::All(Some(_)) => copied += 1,
                            Rest::All(None) => decoded += 1,
                        }
                        dry
                    }
                    (at_once, dry) => panic!("{at_once:?}, {}", dry.is_ok()),
                };
                let kept = kimmy_core::document_of_body(&left.body).unwrap();
                let how = Change::of(effects, &kept);
                let stamp = next(1 + below(1 << 20));
                let (at, state) = left.finish(writer, Some(&meta), how, &mut || stamp).unwrap();
                assert_eq!(at, stamp);
                assert_eq!(Some(state.clone()), made_with(how, stamp).unwrap().map(|made| made.0));
                meta = state;
            }
        }
        let seen = [stamped, copied, decoded, unchanged, refused];
        assert!(seen.iter().all(|n| *n > 20), "premise: {seen:?}");
    }

    /// 4,000 upserts of random filters and updates give, byte for byte, the documents and the merge
    /// states that 0.76.0 gave for them, and one that is made before its stamp is minted gives those
    /// too.
    #[test]
    fn an_upsert_leaves_the_document_and_the_state_that_it_always_left() {
        use bson::{Bson, doc};
        use std::hash::Hasher;

        let writer = FieldWriter::from(wid(1));
        let mut x = 0x9e37_79b9_7f4a_7c15_u64;
        let mut below = move |n: u64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x % n
        };
        let names = ["a", "b", "aa", "a1", "é", "0", "a-rather-long-name"];
        let (mut digest, mut made, mut twice, mut refused) = (Fnv(0xcbf2_9ce4_8422_2325), 0, 0, 0);
        for round in 0..4000 {
            let path = |below: &mut dyn FnMut(u64) -> u64| {
                if below(40) == 0 {
                    let name = names[below(3) as usize];
                    return vec![name; 60 + below(39) as usize].join(".");
                }
                let levels = 1 + below(5);
                let levels = (0..levels).map(|_| names[below(7) as usize]);
                levels.collect::<Vec<_>>().join(".")
            };
            let value = |below: &mut dyn FnMut(u64) -> u64| match below(9) {
                0 => Bson::from(doc! { "x": below(9) as i32, "a": { "z": below(9) as i64 } }),
                1 => Bson::from(vec![Bson::from(1), Bson::from(doc! { "a": 1 })]),
                2 => Bson::Null,
                3 => Bson::from(doc! {}),
                4 => Bson::Decimal128("1.50".parse().unwrap()),
                5 => Bson::from(0.5),
                6 => Bson::from(below(1 << 40) as i64),
                _ => Bson::from(format!("text {}", below(50))),
            };
            let mut filter = doc! {};
            for _ in 0..below(6) {
                filter.insert(path(&mut below), doc! { "$eq": value(&mut below) });
            }
            let mut update = doc! {};
            for op in ["$set", "$setOnInsert", "$inc", "$unset", "$push"] {
                if below(3) != 0 {
                    continue;
                }
                let mut fields = doc! {};
                for _ in 0..1 + below(4) {
                    let by = if op == "$inc" { Bson::from(2) } else { value(&mut below) };
                    fields.insert(path(&mut below), by);
                }
                update.insert(op, fields);
            }
            let parsed = kimmy_query::filter::parse(&filter).unwrap();
            let Ok(update) = kimmy_query::update::parse(&update) else { continue };
            let Ok(kimmy_query::update_effects::UpsertPlan::Effects { effects, post_image }) =
                kimmy_query::update_effects::plan_upsert(&update, &parsed, 7)
            else {
                refused += 1;
                continue;
            };
            let mut doc = doc! { "_id": round };
            doc.extend(post_image);
            let mut clock = Clock::new(wid(1));
            match upsert(writer, None, &effects, &doc, &mut || clock.mint()) {
                Err(_) => refused += 1,
                Ok(image) => {
                    let image = image.expect("a creation over nothing writes");
                    digest.write(&image.meta);
                    digest.write(&image.body);
                    made += 1;
                    let mut again = Clock::new(wid(1));
                    let dry = dry_upsert(writer, None, &effects, &doc).unwrap();
                    let ready = dry.expect("over nothing it is made once");
                    let ready = ready.finish(writer, &mut || again.mint()).unwrap();
                    assert_eq!(ready, image, "{filter} {doc}");
                    assert_eq!(again.calls, clock.calls);
                    twice += usize::from(clock.calls == 2);
                }
            }
        }
        assert!(made - twice > 1000 && twice > 100 && refused > 100, "{made} {twice} {refused}");
        assert_eq!((made, digest.finish()), (1591, 18_138_717_915_483_892_878));
    }

    /// FNV-1a, for a digest that is the same in every build.
    struct Fnv(u64);

    impl std::hash::Hasher for Fnv {
        fn finish(&self) -> u64 {
            self.0
        }
        fn write(&mut self, bytes: &[u8]) {
            for b in bytes {
                self.0 = (self.0 ^ u64::from(*b)).wrapping_mul(0x0000_0100_0000_01b3);
            }
        }
    }
}
