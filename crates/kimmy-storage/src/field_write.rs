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
use kimmy_core::merge_state::bridge::{bson_to_value, document_to_fields, ordered_to_document};
use kimmy_core::merge_state::{
    InvalidValue, JoinOptions, MStamp, MergeState, Path, PreparedFreshInsert, StampError,
    UpdateError, UpdateRefused, Value, Writer, WriterId, Written, paths_len,
};
use kimmy_core::{Error as CoreError, Hlc, Origin, Stamp};

use crate::error::{Result, StorageError};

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
#[derive(Clone, Copy, Debug)]
pub(crate) struct FieldWriter {
    pub writer: WriterId,
    pub retention_ms: u64,
    /// `K` and the cut of the collection's loss records, carried from its creation like `R`.
    pub loss: kimmy_core::LossLimits,
    /// Whether an insert, a replace or an update is held to [`kimmy_core::limits::MAX_SENT_BYTES`]
    /// (always, outside a test).
    pub capped: bool,
}

impl FieldWriter {
    /// The join options of the collection's documents: the library's, with the collection's `R` and its loss limits.
    /// The one place the storage builds them, so every route (an apply, a relayed loss entry, the fold of what was
    /// parked, the rewind, a snapshot page) caps and cuts alike.
    pub(crate) fn options(&self) -> JoinOptions {
        JoinOptions::default()
            .with_retention(self.retention_ms)
            .with_loss_limits(usize::from(self.loss.cap), self.loss.cut_bytes as usize)
            .expect("the limits of a collection are validated where it is created or taken")
    }

    /// Refuse what a write left if it could not be sent as one.
    fn admitted(&self, image: Option<Image>) -> Result<Option<Image>> {
        if let Some(image) = image.as_ref().filter(|_| self.capped) {
            check_sent(image.meta.len(), image.body.len())?;
        }
        Ok(image)
    }

    /// [`admit_paths`], if this writer is held to the limit.
    pub(crate) fn admit_paths(&self, doc: &Document) -> Result<()> {
        if self.capped { admit_paths(doc) } else { Ok(()) }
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
            capped: true,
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

/// The newest wall time any origin of an entry's merged state has written: what U1 holds the entry's state to
/// (`max(vv)`). `None` for an empty version vector.
pub(crate) fn vv_max_wall_ms(meta: &[u8]) -> Result<Option<u64>> {
    let state = MergeState::decode_compact(meta)
        .map_err(|e| StorageError::Corrupt(format!("the merge state of an entry: {e:?}")))?;
    Ok(state.vv.values().map(|hlc| hlc.wall_ms).max())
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
    MStamp { hlc: s.hlc, writer: WriterId { node: s.node, epoch: s.epoch } }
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
    let opts = writer.options();
    let mut w = Writer::from_state(writer.writer, prior.unwrap_or_default(), opts.clone());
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
    let rendered = w.state.ordered_document(&opts);
    let alive = rendered.is_some();
    let body = match rendered {
        Some(level) => bson::serialize_to_vec(
            &ordered_to_document(&level).map_err(|e| refused("the document", e))?,
        )?,
        None => Vec::new(),
    };
    Ok(Some(Image { meta: w.state.encode_compact(), body, alive, stamp: minted, hash: None }))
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
pub(crate) fn join(
    writer: impl Into<FieldWriter>,
    prior: Option<MergeState>,
    other: &MergeState,
) -> Result<Joined> {
    let writer = writer.into();
    let opts = writer.options();
    let mut w = Writer::from_state(writer.writer, prior.unwrap_or_default(), opts.clone());
    let received = w.receive_report(other);
    let rendered = w.state.ordered_document(&opts);
    let alive = rendered.is_some();
    let body = match rendered {
        Some(level) => bson::serialize_to_vec(
            &ordered_to_document(&level).map_err(|e| refused("the document", e))?,
        )?,
        None => Vec::new(),
    };
    let fresh = received
        .fresh
        .into_iter()
        .filter_map(|key| w.state.losses.get(&key).cloned().map(|value| (key, value)))
        .collect();
    Ok(Joined {
        meta: w.state.encode_compact(),
        body,
        alive,
        changed: received.changed,
        fresh,
        loss_counts: received.counts,
    })
}

/// A stamp for a dry run: strictly above everything `prior` has seen, so the writer accepts it,
/// and never minted by the engine. A replace is run once with it to learn what it would store
/// (the validator and the indexes need the post-image before the engine mints the real stamp,
/// ADR-148), and once more with the real one.
pub(crate) fn provisional(writer: WriterId, prior: &MergeState) -> Stamp {
    let top = prior.vv.values().copied().max().unwrap_or(Hlc::ZERO);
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
    writer.admitted(image)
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

/// `doc`, `body` bytes of it, prepared to be inserted fresh. If `capped`, refused if it could not be sent, and before
/// the work that takes long for one that is far from it: its paths are sorted, and one of 1 MB is compared to the next.
pub(crate) fn prepare_fresh(
    capped: bool,
    doc: &Document,
    body: usize,
) -> Result<std::result::Result<PreparedFreshInsert<'_>, InvalidValue>> {
    let measured = capped && !always_admitted(0, body);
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
        None => match prepare_fresh(writer.capped, doc, body)? {
            Ok(prepared) => Ok(Some(prepared)),
            Err(_) => {
                // Surface the exact error message `insert` would produce on refused values.
                let fields = document_to_fields(doc).map_err(|e| refused("the document", e))?;
                refuse_unholdable(&fields)?;
                Ok(None)
            }
        },
        Some(meta) => {
            let prior = load(Some(meta))?;
            let probe = provisional(writer.writer, &prior);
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

/// A replace: the fields that changed are set, the ones that are gone are unset, as one write.
/// `None` when nothing would change: no stamp is minted and nothing is stored. The caller has held
/// `doc` to [`FieldWriter::admit_paths`], unless it is the stored one.
pub(crate) fn replace(
    writer: impl Into<FieldWriter>,
    prior: MergeState,
    doc: &Document,
    mint: &mut dyn FnMut() -> Stamp,
) -> Result<Option<Image>> {
    let writer = writer.into();
    let fields = document_to_fields(doc).map_err(|e| refused("the document", e))?;
    let image =
        write(writer, Some(prior), mint, |w, stamp| w.write_replace_stamped(&fields, stamp))?;
    if image.is_none() {
        refuse_unholdable(&fields)?;
    }
    writer.admitted(image)
}

/// An operator update as effects: the writer applies them as one write at one stamp, so a
/// concurrent write of another field, or another member's increment, is kept by the join. `None`
/// when nothing changes (no stamp is minted). A refusal of the writer is an error here; W6 maps it.
/// The caller has held the document that results to [`FieldWriter::admit_paths`].
pub(crate) fn update(
    writer: impl Into<FieldWriter>,
    prior: MergeState,
    effects: &Effects,
    mint: &mut dyn FnMut() -> Stamp,
) -> Result<Option<Image>> {
    let writer = writer.into();
    let mut refusal = None;
    let image =
        write(writer, Some(prior), mint, |w, stamp| match effects.apply_stamped(w, stamp) {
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
        None => writer.admitted(image),
    }
}

/// The path of every field of `doc`, in its order, a document-valued field before its members:
/// the order `UpsertEffects::creation_list` asks for.
fn post_image_order(doc: &Document) -> Vec<Path> {
    fn walk(d: &Document, at: &mut Vec<String>, out: &mut Vec<Path>) {
        for (name, value) in d {
            at.push(name.clone());
            if let Ok(p) = Path::new(at.iter().cloned()) {
                out.push(p);
            }
            if let bson::Bson::Document(inner) = value {
                walk(inner, at, out);
            }
            at.pop();
        }
    }
    let mut out = Vec::new();
    walk(doc, &mut Vec::new(), &mut out);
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
    let image =
        write(writer, prior, mint, |w, stamp| match w.upsert_create_stamped(&cells, stamp) {
            Ok((created, _)) => Ok(Some(created)),
            Err(UpdateError::Refused(r)) => {
                refusal = Some(r);
                Ok(None)
            }
            Err(UpdateError::Stamp(e)) => Err(e),
        })?;
    match refusal {
        Some(r) => Err(update_refused(r)),
        None => writer.admitted(image),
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
}
