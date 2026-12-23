//! A drop that reaches a newer life of its collection (ADR-231).
//!
//! A collection's id derives from its name, so two members can create the same
//! name independently, and a drop made on one of them can reach the other after
//! that member has made a life of its own. [`aims_at_a_previous_incarnation`]
//! judges such a drop to be aimed at a life already over here and ignores it.
//! That was right for the collection and wrong for what the other life had put
//! in it: a document of the life before, stamped at or before the drop, that
//! arrived **before** the drop was known (entries arrive in stamp order, so the
//! document precedes the drop that destroys it) was applied into the newer
//! life, and nothing removed it. The member that made the drop had removed it
//! with the drop; the other kept it for good, the counts differed, and the
//! count half's repair ran again every few seconds without converging.
//!
//! The rule here is ADR-081's incarnation floor, extended to the late drop. A
//! collection whose `created` is above the drop and whose floor is below it
//! **owes a sweep**: it removes every record stamped at or before the drop, as
//! a replicated delete at the drop's stamp (no new entry: every member does the
//! same on learning of the drop), indexes and vector rows with them, in chunks
//! that look for a stop between two, and then **sets its floor at the drop**,
//! which is also what says the sweep was done. A record at or before the drop
//! in a life created after it can only be a straggler of the life before:
//! every write this member mints is above its `created`, and the creation was
//! stamped by a clock that had witnessed what it replicated.
//!
//! The floor is set last, so a sweep that was cut short owes again, to the
//! entry that comes round once more and to the start's reconcile
//! ([`Engine::reconcile_late_drops`]), which also heals a store that holds the
//! stragglers of a drop applied before this rule existed.

use kimmy_core::{CollectionId, DocId, Hlc, Stamp};
use redb::{ReadableDatabase, ReadableTable};
use tracing::{debug, info, warn};

use crate::codec;
use crate::engine::{Engine, WriterHolder, doc_range_after};
use crate::error::Result;
use crate::meta::CollectionMeta;
use crate::tables;
use crate::vector_source::{bound_in, chunk_record_is_history, sources_of, visit_run};

/// Records examined in one chunk, and removed at most: one transaction holds
/// the writer for no more than this.
pub(crate) const SWEEP_CHUNK: usize = 1_000;

/// And the bytes of the records examined in one chunk, since a thousand large
/// documents are a large transaction and a large `found`.
const SWEEP_CHUNK_BYTES: usize = 8 * 1024 * 1024;

/// What a sweep asks between two chunks: `Err(Stopping)` when it must end.
pub(crate) type StopCheck<'a> = &'a dyn Fn() -> Result<()>;

/// Test hooks: where a stop lands that a start's SIGTERM would.
#[cfg(test)]
pub(crate) mod hooks {
    use std::cell::Cell;

    thread_local! {
        /// How many drops on this thread took the survivors path.
        static SURVIVORS_PATHS: Cell<usize> = const { Cell::new(0) };
        /// Run once after the next chunk commits on this thread: where a write
        /// lands in the middle of a sweep.
        static AFTER_A_CHUNK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::RefCell::new(None) };
        /// Ask the open to stop (as a SIGTERM at a start does) once this many
        /// chunks have committed on this thread.
        static STOP_THE_OPEN_AFTER: Cell<Option<usize>> = const { Cell::new(None) };
        /// Run once before the writer in which a sweep on this thread next records what it owes.
        static BEFORE_THE_MARKER: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::RefCell::new(None) };
        /// Run once after that commit. An error ends the sweep there, as a death of the process would.
        static AFTER_THE_MARKER: Seam = const { std::cell::RefCell::new(None) };
        /// Run once after the next commit by which a sweep removes a definition.
        static AFTER_A_DEFINITION: Seam = const { std::cell::RefCell::new(None) };
    }

    type Seam = std::cell::RefCell<Option<Box<dyn FnOnce() -> crate::error::Result<()>>>>;

    pub(crate) fn run_before_the_next_marker(f: impl FnOnce() + 'static) {
        BEFORE_THE_MARKER.with(|c| *c.borrow_mut() = Some(Box::new(f)));
    }

    pub(super) fn before_the_marker_commit() {
        let hook = BEFORE_THE_MARKER.with(|c| c.borrow_mut().take());
        if let Some(f) = hook {
            f();
        }
    }

    pub(crate) fn run_after_the_next_marker_commit(
        f: impl FnOnce() -> crate::error::Result<()> + 'static,
    ) {
        AFTER_THE_MARKER.with(|c| *c.borrow_mut() = Some(Box::new(f)));
    }

    pub(super) fn after_the_marker_commit() -> crate::error::Result<()> {
        let hook = AFTER_THE_MARKER.with(|c| c.borrow_mut().take());
        hook.map_or(Ok(()), |f| f())
    }

    pub(crate) fn run_after_the_next_definition_commit(
        f: impl FnOnce() -> crate::error::Result<()> + 'static,
    ) {
        AFTER_A_DEFINITION.with(|c| *c.borrow_mut() = Some(Box::new(f)));
    }

    pub(super) fn after_a_definition_commit() -> crate::error::Result<()> {
        let hook = AFTER_A_DEFINITION.with(|c| c.borrow_mut().take());
        hook.map_or(Ok(()), |f| f())
    }

    pub(crate) fn stop_the_open_after_chunks(chunks: usize) {
        STOP_THE_OPEN_AFTER.with(|c| c.set(Some(chunks)));
    }

    pub(super) fn took_the_survivors_path() {
        SURVIVORS_PATHS.with(|c| c.set(c.get() + 1));
    }

    /// Drops that took the survivors path on this thread so far.
    pub(crate) fn survivors_paths() -> usize {
        SURVIVORS_PATHS.with(|c| c.get())
    }

    pub(crate) fn run_after_the_next_chunk(f: impl FnOnce() + 'static) {
        AFTER_A_CHUNK.with(|c| *c.borrow_mut() = Some(Box::new(f)));
    }

    pub(super) fn after_a_chunk() {
        if let Some(f) = AFTER_A_CHUNK.with(|c| c.borrow_mut().take()) {
            f();
        }
        STOP_THE_OPEN_AFTER.with(|c| match c.get() {
            Some(1) => {
                c.set(None);
                crate::open_progress::tests::THIS_THREAD_STOPS.with(|s| s.set(true));
            }
            Some(n) => c.set(Some(n - 1)),
            None => {}
        });
    }
}

/// How a sweep ended: what it removed, and whether the collection stands. A
/// re-dated life that the sweep leaves with nothing live, and no definition
/// stamped after the drop, is buried by the sweep in its last commit.
struct SweepEnd {
    removed: usize,
    survived: bool,
}

/// What one chunk of a sweep did.
struct Chunk {
    removed: usize,
    /// Records of a `field` collection the sweep rewrote from a live document to a tombstone that keeps
    /// the state left of them: they left the live set as the removed ones did.
    killed: usize,
    skipped: usize,
    last: Option<Vec<u8>>,
    exhausted: bool,
    /// The lowest arrival position among the entries of the records this chunk
    /// kept (stamped after the drop), for a re-dated life.
    first_arrival: Option<u64>,
    /// Whether this chunk left a record stamped after the drop, a tombstone included.
    kept: bool,
    /// For a vector shadow: whether this chunk kept a live non-empty chunk above the floor.
    kept_chunk: bool,
    /// For a vector shadow: whether this chunk kept a delete fact (chunk tombstone or empty set)
    /// stamped above the floor.
    kept_delete_fact: bool,
    /// The vector shadow this commit removed held vectors from, with the documents it removed or thinned.
    shadow_thinned: Option<CollectionId>,
    /// Whether this commit changed what a read of the collection returns: a live record removed (one whose body does
    /// not decode counts), or a record rewritten to another document (the mark, plan 1.3).
    changed: bool,
}

/// A record the sweep removes: its key, the document it held (for the index entries that move), and for a
/// `field` collection the state its burial tombstone keeps.
struct Buried {
    key: Vec<u8>,
    document: Option<bson::Document>,
    state: Option<Vec<u8>>,
    /// The `_id` the record being buried held (a live document's, or a tombstone's), which the tombstone it becomes
    /// keeps.
    id: Option<kimmy_core::DocId>,
}

/// A record of a `field` collection the sweep writes again: the document it held, if it was live, the one it
/// holds now, if it is, and the record. A tombstone with a state of its own is rewritten with what is left of it.
struct Rewrite {
    key: Vec<u8>,
    previous: Option<bson::Document>,
    next: Option<bson::Document>,
    record: kimmy_core::DocRecord,
}

impl Buried {
    /// The `_id` of the document buried, which its vectors are stored under.
    fn source(&self) -> Option<DocId> {
        self.document.as_ref().and_then(id_in).or_else(|| self.id.clone())
    }
}

fn id_in(document: &bson::Document) -> Option<DocId> {
    document.get("_id").and_then(|id| DocId::try_from_bson(id).ok())
}

/// The held vector chunks of what one commit of a sweep removes or thins: those made from data as old as the sweep's
/// stamp ([`kimmy_core::VectorRecord::source_oldest`] at or below its time), each with its key and record, and the
/// documents they are of. A vector made from data after the drop is not taken.
#[derive(Default)]
struct HeldChunks {
    chunks: Vec<(Vec<u8>, bson::Document)>,
    of: Vec<DocId>,
}

impl HeldChunks {
    /// Take in the chunks of `source` that `shadow` holds, and answer the bytes of their records.
    fn take_in(
        &mut self,
        docs: &impl redb::ReadableTable<(u64, &'static [u8]), &'static [u8]>,
        shadow: Option<CollectionId>,
        source: Option<DocId>,
        dropped: Stamp,
    ) -> Result<usize> {
        let (Some(shadow), Some(source)) = (shadow, source) else {
            return Ok(0);
        };
        let (before, mut bytes) = (self.chunks.len(), 0);
        visit_run(docs, shadow, &source, |key, stored, document, chunk| {
            if chunk_record_is_history(&chunk, Some(dropped.hlc)) {
                bytes += key.len() + stored;
                self.chunks.push((key.to_vec(), document));
            }
            true
        })?;
        if self.chunks.len() > before {
            self.of.push(source);
        }
        Ok(bytes)
    }
}

/// What the sweep makes of a record of a `field` collection stamped after the drop.
enum Thinned {
    /// Nothing of it is at or below the drop.
    Same,
    /// Something is, and something after the drop stays: the record is written again.
    Rewrite(Rewrite),
    /// Nothing after the drop is left of it: buried as a record at or below the drop is.
    History(Buried),
    /// Its state does not read; left where it is, counted.
    Unreadable,
}

/// The state a burial tombstone of a `field` record keeps: what is left of the record's own when
/// everything at or below the drop is dropped. A record whose state does not read keeps an empty one:
/// the sweep that buries it must not stop on it.
fn bare_state(meta: Option<&[u8]>, dropped: Hlc) -> Vec<u8> {
    let mut state = crate::field_write::load(meta).unwrap_or_default();
    state.drop_at_or_below(dropped);
    state.encode_compact()
}

/// Whether `standing`'s records are swept as far as the sweep its row records, which stays recorded until the pass over
/// its vector shadow's rows is done.
fn the_pass_still_owed(standing: &CollectionMeta) -> Option<Stamp> {
    standing
        .sweep_owed
        .filter(|owed| standing.incarnation_floor.is_some_and(|floor| floor >= owed.hlc))
}

/// Whether a collection standing here owes a sweep for a drop stamped
/// `dropped`: its life began after the drop (`created` above it) and its floor
/// has not been taken up to it.
pub(crate) fn owes_a_sweep(standing: &CollectionMeta, dropped: Hlc) -> bool {
    dropped < standing.created && standing.incarnation_floor.is_none_or(|floor| floor < dropped)
}

/// **The records a sweep still owes**: `standing`'s record of a sweep it owes where that record is ABOVE the row's
/// floor (or no floor is taken), so records of the life the drop ended are still to be removed. It is the exact
/// complement, over `sweep_owed`, of [`the_pass_still_owed`], and is read through it: the record wherever that function
/// does not keep it. That function keeps the record after the floor is taken up to it until the pass over the vector
/// shadow's rows is done: that pass removes vectors, which no webhook carries, so it holds nothing back here. The row's
/// own floor is read there alone, as the audit of direct floor reads lists it. A probe that holds until the shadow pass
/// is done asks the record whole, and is not this.
fn the_records_still_owed(standing: &CollectionMeta) -> Option<Stamp> {
    standing.sweep_owed.filter(|_| the_pass_still_owed(standing).is_none())
}

/// What a webhook is told of a collection's removals: T, the time of the latest removal, once that removal is
/// complete here, or why no new time is told yet. [`Engine::removal_time`] reads it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemovalTime {
    /// No removal of the collection is held here: no drop record of it or of its database, and no floor.
    Nothing,
    /// T: the latest of the collection's drop record, its database's and the standing row's floor, by `Hlc`, the
    /// removal complete here.
    Complete(Hlc),
    /// A removal is still under way here: no new time is told until it is complete.
    Pending(RemovalPending),
}

impl RemovalTime {
    /// The time of the removal this member holds, complete or still under way; `None` where it holds none.
    pub fn at(&self) -> Option<Hlc> {
        match *self {
            Self::Nothing => None,
            Self::Complete(at)
            | Self::Pending(
                RemovalPending::NotBuried(at)
                | RemovalPending::SweepOwed(at)
                | RemovalPending::RecordsOwed(at),
            ) => Some(at),
        }
    }
}

/// Why a removal is not yet complete here ([`RemovalTime::Pending`]), with the time it is of.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemovalPending {
    /// A drop record (the collection's or its database's) stands over a row whose life began at or before it: the life
    /// is not yet buried. A database's drop commits its record first and buries its collections after.
    NotBuried(Hlc),
    /// The standing row owes a sweep for a drop record: its floor is not yet taken up to it.
    SweepOwed(Hlc),
    /// The standing row's record of the sweep it owes is above its floor: records are still to be removed.
    RecordsOwed(Hlc),
}

/// Why a logical collection's timeline ended at `T` for a webhook subscription.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemovalCause {
    /// The collection (or its database) was dropped, or a sweep ended its life.
    Dropped,
    /// A replacing `$out` bound the logical name to a new physical collection.
    Replaced,
}

impl RemovalCause {
    /// The `invalidate` reason wire value for this cause.
    pub fn invalidate_reason(self) -> crate::watch::InvalidateReason {
        match self {
            Self::Dropped => crate::watch::InvalidateReason::CollectionDropped,
            Self::Replaced => crate::watch::InvalidateReason::CollectionReplaced,
        }
    }
}

/// One physical collection that a logical name served during a stamp interval.
///
/// An oplog entry addressed to `id` belongs to the logical name iff:
/// - when `strict_lower` is true (a bound stage or recreated physical): `entry.stamp.hlc > from`;
/// - when `strict_lower` is false (the logical identity): no lower bound;
/// - and `until.is_none_or(|u| entry.stamp.hlc <= u)`.
///
/// Unbound stages never appear here, so staging writes never match a logical subscription before
/// or after a flip.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ServedPhysical {
    pub id: CollectionId,
    pub from: Hlc,
    pub strict_lower: bool,
    pub until: Option<Hlc>,
}

/// Everything a webhook pass needs about its target collection in one consistent read:
/// its removal time `T`, why `T` ended (`Dropped` vs `Replaced`), its currently visible physical
/// id (if any), and the physical stamp windows whose entries belong to the logical name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WebhookCollectionView {
    pub removal: RemovalTime,
    pub cause: RemovalCause,
    pub visible_id: Option<CollectionId>,
    pub physicals: Vec<ServedPhysical>,
    /// Fingerprint of the visible collection's `VectorConfig`, if vectors are currently configured.
    pub vector_fingerprint: Option<u64>,
}

/// A stage of a logical name whose collection stands on this member, as a webhook pass judges a write into it that its view did not
/// classify: the origin of the stage's creation, the one origin whose binding of it is valid and whose writes into it before that
/// binding are its staging writes, and the binding of it in effect here, if any.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StandingStage {
    pub id: CollectionId,
    pub creator: kimmy_core::Origin,
    pub binding: Option<Stamp>,
}

impl WebhookCollectionView {
    /// Whether `entry` belongs to this logical collection's visible timeline: matches the identity
    /// or any bound/recreated physical in its visible stamp window, never an unbound stage and
    /// never pre-flip staging writes. A write lost to a swap that this member observed is the
    /// exception: it is judged by its collection id alone, at any stamp, which is the name's
    /// identity.
    pub fn matches_entry(&self, entry: &kimmy_core::OplogEntry) -> bool {
        // A write lost to a swap, which this member observed (`OutReplaced`), names the logical identity of its collection and keeps
        // it after the swap, and its stamp is the observation's, above the bind that buried the physical it was minted under. It is
        // judged by its id alone, and not by the stamp windows of the physicals the name was bound to: a window would drop it for
        // good once the flip is in effect. The id is matched against every physical of the view; an observation carries the
        // identity, which is always one of them, so only the identity matches it.
        if entry.kind == kimmy_core::OpKind::OutReplaced {
            return self.physicals.iter().any(|p| p.id == entry.collection);
        }
        self.physicals.iter().any(|p| {
            p.id == entry.collection
                && (!p.strict_lower || entry.stamp.hlc > p.from)
                && p.until.is_none_or(|until| entry.stamp.hlc <= until)
        })
    }

    /// The distinct physical collection ids whose held entries could belong to this logical name.
    pub fn physical_ids(&self) -> Vec<CollectionId> {
        let mut ids = Vec::with_capacity(self.physicals.len());
        for p in &self.physicals {
            if !ids.contains(&p.id) {
                ids.push(p.id);
            }
        }
        ids
    }
}

impl Engine {
    /// Read a logical collection's removal time `T`, its cause (`Dropped` vs `Replaced`), its
    /// currently visible physical id, and the physical stamp windows whose entries belong to the
    /// logical name, all in one read transaction.
    pub fn webhook_collection_view(&self, db: &str, name: &str) -> Result<WebhookCollectionView> {
        use kimmy_core::register_state::{Ready, Visible};
        use kimmy_core::swap::RegisterEvent;

        let txn = self.db().begin_read()?;
        let collections = txn.open_table(tables::COLLECTIONS)?;
        let identity_id = CollectionId::derive(db, name);
        let record = |id: CollectionId| -> Result<Option<Hlc>> {
            crate::ended_marks::removal_floor_at(&txn, id)
        };
        let database = record(kimmy_core::database_drop_id(db))?;
        let timeline = crate::register::timeline_read(&txn, db, name)?;

        let plain_view = || -> Result<WebhookCollectionView> {
            let row: Option<CollectionMeta> = match collections.get((db, name))? {
                Some(value) => Some(serde_json::from_slice(value.value())?),
                None => None,
            };
            let physicals = vec![ServedPhysical {
                id: identity_id,
                from: Hlc::ZERO,
                strict_lower: false,
                until: None,
            }];
            let Some(row) = row else {
                let collection = record(identity_id)?;
                let removal =
                    collection.max(database).map_or(RemovalTime::Nothing, RemovalTime::Complete);
                return Ok(WebhookCollectionView {
                    removal,
                    cause: RemovalCause::Dropped,
                    visible_id: None,
                    physicals,
                    vector_fingerprint: None,
                });
            };
            let vector_fingerprint = row.vector.as_ref().map(kimmy_core::VectorConfig::fingerprint);
            for at in [record(row.id)?, database].into_iter().flatten() {
                if row.created <= at {
                    return Ok(WebhookCollectionView {
                        removal: RemovalTime::Pending(RemovalPending::NotBuried(at)),
                        cause: RemovalCause::Dropped,
                        visible_id: Some(row.id),
                        physicals,
                        vector_fingerprint,
                    });
                }
                if owes_a_sweep(&row, at) {
                    return Ok(WebhookCollectionView {
                        removal: RemovalTime::Pending(RemovalPending::SweepOwed(at)),
                        cause: RemovalCause::Dropped,
                        visible_id: Some(row.id),
                        physicals,
                        vector_fingerprint,
                    });
                }
            }
            if let Some(owed) = the_records_still_owed(&row) {
                return Ok(WebhookCollectionView {
                    removal: RemovalTime::Pending(RemovalPending::RecordsOwed(owed.hlc)),
                    cause: RemovalCause::Dropped,
                    visible_id: Some(row.id),
                    physicals,
                    vector_fingerprint,
                });
            }
            let removal = crate::ended_marks::removal_floor_for(&txn, &row)?
                .map_or(RemovalTime::Nothing, RemovalTime::Complete);
            Ok(WebhookCollectionView {
                removal,
                cause: RemovalCause::Dropped,
                visible_id: Some(row.id),
                physicals,
                vector_fingerprint,
            })
        };

        if timeline.events().is_empty() {
            return plain_view();
        }

        let mut ready: std::collections::HashMap<String, Ready> = Default::default();
        for (_, event) in timeline.events() {
            if let Some(physical) = event.physical() {
                let alive = collections.get((db, physical))?.is_some();
                ready
                    .insert(physical.to_string(), if alive { Ready::Alive } else { Ready::Buried });
            }
        }
        let visible = timeline.visible(|p| ready.get(p).copied().unwrap_or(Ready::Buried));
        let (visible_stamp, visible_id) = match &visible {
            Visible::Identity => return plain_view(),
            Visible::Bound { physical, stamp } | Visible::Created { physical, stamp } => {
                (Some(*stamp), Some(CollectionId::derive(db, physical)))
            }
            Visible::Dropped { stamp } => (Some(*stamp), None),
        };

        let mut physicals: Vec<ServedPhysical> = Vec::new();
        let mut current: Option<(CollectionId, Hlc, bool)> = Some((identity_id, Hlc::ZERO, false));
        let mut latest_t: Option<Hlc> = None;
        let mut latest_cause = RemovalCause::Dropped;

        for (ev_stamp, event) in timeline.events() {
            if visible_stamp.is_some_and(|v| *ev_stamp > v) {
                break;
            }
            match event {
                RegisterEvent::Bind { physical } => {
                    if let Some((id, from, strict_lower)) = current.take() {
                        physicals.push(ServedPhysical {
                            id,
                            from,
                            strict_lower,
                            until: Some(ev_stamp.hlc),
                        });
                    }
                    current = Some((CollectionId::derive(db, physical), ev_stamp.hlc, true));
                    if latest_t.is_none_or(|t| ev_stamp.hlc >= t) {
                        latest_t = Some(ev_stamp.hlc);
                        latest_cause = RemovalCause::Replaced;
                    }
                }
                RegisterEvent::LogicalDrop => {
                    if let Some((id, from, strict_lower)) = current.take() {
                        physicals.push(ServedPhysical {
                            id,
                            from,
                            strict_lower,
                            until: Some(ev_stamp.hlc),
                        });
                    }
                    if latest_t.is_none_or(|t| ev_stamp.hlc >= t) {
                        latest_t = Some(ev_stamp.hlc);
                        latest_cause = RemovalCause::Dropped;
                    }
                }
                RegisterEvent::Create { physical } => {
                    if let Some((id, from, strict_lower)) = current.take() {
                        physicals.push(ServedPhysical {
                            id,
                            from,
                            strict_lower,
                            until: Some(ev_stamp.hlc),
                        });
                        if latest_t.is_none_or(|t| ev_stamp.hlc >= t) {
                            latest_t = Some(ev_stamp.hlc);
                            latest_cause = RemovalCause::Dropped;
                        }
                    }
                    // A recreated physical holds no pre-create staging writes: bound it by the
                    // drop floor (if any) rather than the create stamp so cross-node writes
                    // stamped above the drop are never filtered out.
                    let (from, strict_lower) =
                        latest_t.map_or((Hlc::ZERO, false), |drop_at| (drop_at, true));
                    current = Some((CollectionId::derive(db, physical), from, strict_lower));
                }
            }
        }
        if let Some((id, from, strict_lower)) = current {
            let until = database.filter(|d| *d >= from);
            physicals.push(ServedPhysical { id, from, strict_lower, until });
        }

        // Check whether a database drop or sweep is still in progress on the visible physical row.
        let mut vector_fingerprint = None;
        if let Visible::Bound { physical, .. } | Visible::Created { physical, .. } = &visible
            && let Some(raw) = collections.get((db, physical.as_str()))?
        {
            let row: CollectionMeta = serde_json::from_slice(raw.value())?;
            vector_fingerprint = row.vector.as_ref().map(kimmy_core::VectorConfig::fingerprint);
            for at in [record(row.id)?, database].into_iter().flatten() {
                if row.created <= at {
                    return Ok(WebhookCollectionView {
                        removal: RemovalTime::Pending(RemovalPending::NotBuried(at)),
                        cause: RemovalCause::Dropped,
                        visible_id,
                        physicals,
                        vector_fingerprint,
                    });
                }
                if owes_a_sweep(&row, at) {
                    return Ok(WebhookCollectionView {
                        removal: RemovalTime::Pending(RemovalPending::SweepOwed(at)),
                        cause: RemovalCause::Dropped,
                        visible_id,
                        physicals,
                        vector_fingerprint,
                    });
                }
            }
            if let Some(owed) = the_records_still_owed(&row) {
                return Ok(WebhookCollectionView {
                    removal: RemovalTime::Pending(RemovalPending::RecordsOwed(owed.hlc)),
                    cause: RemovalCause::Dropped,
                    visible_id,
                    physicals,
                    vector_fingerprint,
                });
            }
        }

        // A database drop at or above the latest register event wins (tie goes to the drop).
        if let Some(db_drop) = database
            && latest_t.is_none_or(|t| db_drop >= t)
        {
            latest_t = Some(db_drop);
            latest_cause = RemovalCause::Dropped;
        }
        // When the name is dropped, also honor any newer drop floor recorded on the identity id.
        if matches!(visible, Visible::Dropped { .. })
            && let Some(id_drop) = record(identity_id)?
            && latest_t.is_none_or(|t| id_drop >= t)
        {
            latest_t = Some(id_drop);
            latest_cause = RemovalCause::Dropped;
        }

        let removal = latest_t.map_or(RemovalTime::Nothing, RemovalTime::Complete);
        Ok(WebhookCollectionView {
            removal,
            cause: latest_cause,
            visible_id,
            physicals,
            vector_fingerprint,
        })
    }

    /// The stages of the logical name `name` whose collection stands on this member, each with the origin of its creation and the
    /// binding of it in effect here, all in one read transaction. What a webhook pass judges a write into a stage that its
    /// [`WebhookCollectionView`] did not classify by: only the stage's creator can bind it, so the writes into it that come from
    /// another origin were made where the name answered from it, and a write of the creator's below the binding in effect here
    /// (or with none in effect) is a staging write of an `$out` that may still be running.
    ///
    /// A physical under the stage prefix with no stage row (the vector shadow of a stage) is not listed: no write into it is the
    /// name's. A stage that was buried or abandoned stands no longer, and is not listed. The prefix range is usually empty and
    /// ends at once, and the register is opened only where a stage is found (one point read of a stage row per physical found, then).
    pub fn webhook_standing_stages(&self, db: &str, name: &str) -> Result<Vec<StandingStage>> {
        let txn = self.db().begin_read()?;
        let prefix = format!("{name}{}", kimmy_core::swap::STAGE_NAME_MARK);
        let physicals: Vec<String> = {
            let collections = txn.open_table(tables::COLLECTIONS)?;
            let mut found = Vec::new();
            for row in collections.range((db, prefix.as_str())..=(db, "\u{10FFFF}"))? {
                let (key, _) = row?;
                let physical = key.value().1;
                if !physical.starts_with(&prefix) {
                    break;
                }
                found.push(physical.to_string());
            }
            found
        };
        if physicals.is_empty() {
            return Ok(Vec::new());
        }
        let timeline = crate::register::timeline_read(&txn, db, name)?;
        let mut standing = Vec::with_capacity(physicals.len());
        for physical in &physicals {
            let id = CollectionId::derive(db, physical);
            let Some(row) = crate::register::stage_row_named_read(&txn, id)? else { continue };
            if row.db != db || row.physical != *physical {
                continue;
            }
            standing.push(StandingStage {
                id,
                creator: row.meta.created.origin(),
                binding: timeline.earliest_binding_of(&row.physical),
            });
        }
        Ok(standing)
    }

    /// **T, and whether it is complete**, for the collection `db.name`: ONE function, in ONE read transaction. It
    /// reads the standing row (its floor, `created` and the sweep it owes), the register timeline, and the drop
    /// records of the collection (D1) and of its database (D2).
    ///
    /// A webhook's dispatcher reads it first in a subscription's pass, ahead of the window, and a registration reads it
    /// for the subscription's baseline. **T is the time the life of the collection ended**: the time of the drop that ended it, or, where
    /// the register has swapped the name, the newest visible binding or drop stamp. It is always a finite stamp, the same on every member
    /// that holds the register's mark and rows, and it is stored in a subscription's baseline and told in tokens: never a maximum standing
    /// for "ended for all time" (that is [`crate::ended_marks::Floor`], which only the readers that compare a write ask).
    pub fn removal_time(&self, db: &str, name: &str) -> Result<RemovalTime> {
        Ok(self.webhook_collection_view(db, name)?.removal)
    }
}

impl Engine {
    /// [`Self::sweep_late_drop_until`], stopped by the engine's own stop: what
    /// an apply and a snapshot page ask.
    pub(crate) fn sweep_late_drop(&self, db: &str, name: &str, dropped: Stamp) -> Result<usize> {
        self.sweep_late_drop_until(db, name, dropped, &|| {
            self.check_walk(crate::WalkScope::Background)
        })
    }

    /// Sweep the stragglers of the life before `dropped` out of the collection
    /// `db.name`, if it owes the sweep: the definitions that life brought
    /// (indexes created, and a vector configuration or a validator changed, at or
    /// before the drop), then the records, and the floor taken up to the drop in the
    /// commit of the last chunk. Returns how many records it removed.
    ///
    /// Called with the drop's tombstone already recorded, so a record that
    /// arrives while the sweep runs is refused as history. `stop` is asked
    /// before each chunk: an apply asks the engine's stop, a start the open's
    /// (a SIGTERM at a start sets only that one). A stop ends it with
    /// `Stopping`; the chunks that landed stand and the next call finds the
    /// rest, the floor being unset.
    ///
    /// A life that a drop re-dated (see [`Self::drop_keeping_later_writes`])
    /// and that the sweep leaves with nothing is buried in the commit of its
    /// last chunk.
    pub(crate) fn sweep_late_drop_until(
        &self,
        db: &str,
        name: &str,
        dropped: Stamp,
        stop: StopCheck<'_>,
    ) -> Result<usize> {
        Ok(self.sweep_until(db, name, dropped, stop)?.removed)
    }

    fn sweep_until(
        &self,
        db: &str,
        name: &str,
        dropped: Stamp,
        stop: StopCheck<'_>,
    ) -> Result<SweepEnd> {
        self.sweep_until_with(db, name, dropped, stop, PageHold::none())
    }

    /// [`Self::sweep_until`] for a life a page keeps (P10b: `hold`): the sweep's last chunk, which buries a re-dated life it
    /// leaves empty, does not bury it when `hold.self_kept` is true; a parent's sweep forwards only `hold.shadow_kept`
    /// into its shadow's sweep and source walk.
    fn sweep_until_with(
        &self,
        db: &str,
        name: &str,
        dropped: Stamp,
        stop: StopCheck<'_>,
        hold: PageHold,
    ) -> Result<SweepEnd> {
        self.sweep_until_mode(db, name, dropped, stop, SweepMode::Normal { hold })
    }

    /// Re-evaluate Rule 2 for a vector shadow whose parent's vector configuration just turned off
    /// without dropping stored vectors, when `LIVE_DIGESTS` alone cannot rule out post-floor rows.
    pub(crate) fn recheck_shadow_standing_after_disable(
        &self,
        db: &str,
        shadow_name: &str,
        floor: Stamp,
        stop: StopCheck<'_>,
    ) -> Result<()> {
        if Self::unless_gone(self.get_collection(db, shadow_name))?
            .is_some_and(|standing| owes_a_sweep(&standing, floor.hlc))
        {
            let _ = self.sweep_until_with(db, shadow_name, floor, stop, PageHold::none())?;
            return Ok(());
        }
        let _ = self.sweep_until_mode(db, shadow_name, floor, stop, SweepMode::RecheckShadow)?;
        Ok(())
    }

    fn sweep_until_mode(
        &self,
        db: &str,
        name: &str,
        dropped: Stamp,
        stop: StopCheck<'_>,
        mode: SweepMode,
    ) -> Result<SweepEnd> {
        let recheck_shadow = matches!(mode, SweepMode::RecheckShadow);
        let (kept_by_the_page, shadow_kept_by_the_page) = match mode {
            SweepMode::Normal { hold } => (hold.self_kept, hold.shadow_kept),
            SweepMode::RecheckShadow => (false, false),
        };
        // What the row already owes is run with what is asked, at the greater of the two.
        let dropped = Self::unless_gone(self.get_collection(db, name))?
            .and_then(|standing| standing.sweep_owed)
            .map_or(dropped, |owed| dropped.max(owed));
        // A shadow is decided by its parent: the parent is swept first, and
        // buries the shadow with itself if it is left with nothing. Whatever
        // order a start, a replay or a drop's own path reaches them in.
        // **Only where the drop run is one that ends the parent's earlier life** (ADR-231): a record of the parent's, or
        // its database's, or a sweep it owes, at or above this time. A drop of the shadow alone (vectors turned off
        // with their vectors dropped) says nothing of the parent's documents, and sweeping the parent at its time would
        // remove documents no drop of the parent ended.
        if !recheck_shadow {
            for parent in kimmy_core::summary_meta::parent_chain(name).into_iter().rev() {
                if let Ok(standing) = self.get_collection(db, parent)
                    && owes_a_sweep(&standing, dropped.hlc)
                    && self.the_parents_life_is_ended_at(&standing, dropped.hlc)?
                {
                    // A page's hold for the shadow says nothing about whether the parent stands.
                    self.sweep_until_with(db, parent, dropped, stop, PageHold::none())?;
                }
            }
        }
        let mut survived = true;
        let mut removed = 0usize;
        let mut skipped = 0usize;
        let mut after: Option<Vec<u8>> = None;
        let mut started = false;
        let mut chunks_seen = 0usize;
        let mut restarts = 0usize;
        let mut expected_docs_gen: Option<u64> = None;
        let mut docs_changed_concurrently = false;
        let mut first_arrival: Option<u64> = None;
        let mut kept_after = false;
        let mut kept_chunk_after = false;
        let mut kept_delete_fact_after = false;
        loop {
            stop()?;
            // S-sweep: a stop a test armed lands here, as the node's stop does.
            #[cfg(any(test, feature = "test-hooks"))]
            if !recheck_shadow {
                crate::drop_seams::stop_the_sweep_if_armed()?;
            }
            if !started && !recheck_shadow {
                // Definitions first, so the floor can be committed with the
                // last chunk of records.
                self.sweep_late_definitions(db, name, dropped)?;
            }
            let txn = self.begin_write(WriterHolder::Drop)?;
            let Some(mut standing) = read_collection(&txn, db, name)? else {
                txn.abort()?;
                return Ok(SweepEnd { removed, survived: false });
            };
            if recheck_shadow {
                if owes_a_sweep(&standing, dropped.hlc) {
                    // A pending sweep up to this floor will evaluate Rule 2 itself.
                    txn.abort()?;
                    return Ok(SweepEnd { removed, survived: true });
                }
            } else if !owes_a_sweep(&standing, dropped.hlc) {
                txn.abort()?;
                // The records are swept. Where the pass over the shadow's rows is still owed, since an earlier run
                // failed or was stopped after the last chunk of them, this run goes on to it.
                if !kimmy_core::vector_meta::is_shadow(name)
                    && the_pass_still_owed(&standing).is_some()
                {
                    break;
                }
                return Ok(SweepEnd { removed, survived: true });
            }
            let current_docs_gen = self.docs_generation(standing.id);
            if chunks_seen > 0
                && expected_docs_gen.is_some_and(|expected| current_docs_gen != expected)
            {
                docs_changed_concurrently = true;
            }
            chunks_seen += 1;
            if !started {
                started = true;
                if !recheck_shadow {
                    debug!(
                        db,
                        collection = name,
                        stamp = ?dropped,
                        "a drop reached a newer life of the collection; removing what it holds of the \
                         life before"
                    );
                }
            }
            let chunk = self.remove_stragglers(&txn, &standing, dropped, after)?;
            removed += chunk.removed + chunk.killed;
            skipped += chunk.skipped;
            kept_after |= chunk.kept;
            kept_chunk_after |= chunk.kept_chunk;
            kept_delete_fact_after |= chunk.kept_delete_fact;
            first_arrival = match (first_arrival, chunk.first_arrival) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
            let mut buried = None;
            let mut restart = false;
            let mut capped = false;
            let mut cleared_recheck = false;
            if chunk.exhausted {
                // The floor, in the commit of the last chunk: it says the
                // sweep is done, and there is no instant at which the records
                // are gone and a straggler at the drop's own `Hlc` is refused
                // by neither the tombstone (strict) nor the floor.
                let redated = standing.is_redated();
                let is_shadow = kimmy_core::vector_meta::is_shadow(&standing.name);
                let bury_now = if is_shadow {
                    // Rule 2: a vector shadow stands iff any of the four clauses of
                    // `shadow_stands` holds; `kept_by_the_page` stays as a hold.
                    let facts = self.shadow_standing_facts_in_txn(
                        &txn,
                        &standing,
                        dropped.hlc,
                        kept_chunk_after,
                        kept_delete_fact_after,
                    )?;
                    !kept_by_the_page && !shadow_stands(facts)
                } else {
                    // A life a drop re-dated that holds nothing stamped after the
                    // drop, live or a tombstone, and no definition stamped after it,
                    // has nothing the drop kept: it is buried, in this commit, with
                    // its shadow. A delete made after the drop is a write after it
                    // (ADR-236), and is kept as a live write is.
                    let above_the_drop = crate::register::base_options_in(&txn, standing.id)?
                        .is_some_and(|row| row.at > dropped.hlc)
                        || index_tombstone_above(&txn, standing.id, dropped.hlc)?;
                    let stamped_after = kept_after || above_the_drop || {
                        let rows = txn.open_table(tables::LIVE_DIGESTS)?;
                        crate::live_digest::kept_row(&rows, standing.id.0)?
                            .is_some_and(|row| row.maxw.values().any(|maxw| *maxw > dropped.hlc))
                    };
                    let live = txn
                        .open_table(tables::LIVE_COUNTS)?
                        .get(standing.id.0)?
                        .map_or(0, |count| count.value())
                        .saturating_sub((chunk.removed + chunk.killed) as u64);
                    redated
                        && live == 0
                        && !stamped_after
                        && !kept_by_the_page
                        && !holds_a_definition_stamped_after(&standing, dropped.hlc)
                };
                if bury_now && is_shadow {
                    let live_after = txn
                        .open_table(tables::LIVE_COUNTS)?
                        .get(standing.id.0)?
                        .map_or(0, |count| count.value())
                        .saturating_sub((chunk.removed + chunk.killed) as u64);
                    let concurrent_write =
                        chunks_seen > 1 && (live_after > 0 || docs_changed_concurrently);
                    if concurrent_write {
                        if restarts < MAX_SHADOW_WALK_RESTARTS {
                            restarts += 1;
                            restart = true;
                        } else {
                            capped = true;
                        }
                    } else if recheck_shadow {
                        survived = false;
                        let cause = shadow_retire_cause_in_txn(&txn, standing.id)?;
                        buried = Some(self.bury_standing_in_txn(
                            &txn,
                            db,
                            name,
                            standing.clone(),
                            Vec::new(),
                            Some(dropped),
                            cause,
                        )?);
                    } else {
                        survived = false;
                        buried = Some(self.bury_redated_in_txn(&txn, &standing, dropped)?);
                    }
                } else if bury_now {
                    survived = false;
                    buried = Some(self.bury_redated_in_txn(&txn, &standing, dropped)?);
                } else if recheck_shadow {
                    if standing.sweep_owed.is_some_and(|owed| owed.hlc <= dropped.hlc) {
                        standing.sweep_owed = None;
                        Engine::put_collection_meta(&txn, &standing)?;
                        cleared_recheck = true;
                    }
                } else {
                    if redated && let Some(marker) = standing.redated.as_mut() {
                        marker.first_arrival = match (first_arrival, marker.arrivals_from) {
                            (Some(seen), Some(seed)) => Some(seen.min(seed)),
                            (seen, seed) => seen.or(seed),
                        };
                    }
                    standing.incarnation_floor = Some(dropped.hlc);
                    // What this floor covers is no longer owed. Compared by `Hlc`, which is what a sweep removes by:
                    // a stamp of this time from another node is covered too. A later one, recorded between two
                    // chunks by another apply, stays.
                    // **Where the collection holds a vector shadow, the record stays until the pass over the shadow's
                    // rows is done** (`finish_the_pass_over_the_shadow`), so that a stop leaves the pass owed.
                    let a_pass_is_owed = !kimmy_core::vector_meta::is_shadow(&standing.name)
                        && read_collection(
                            &txn,
                            db,
                            &kimmy_core::vector_meta::shadow_name(&standing.name),
                        )?
                        .is_some();
                    if !a_pass_is_owed
                        && standing.sweep_owed.is_some_and(|owed| owed.hlc <= dropped.hlc)
                    {
                        standing.sweep_owed = None;
                    }
                    Engine::put_collection_meta(&txn, &standing)?;
                }
            }
            // **The mark, in this chunk's own commit (plan 1.2):** a chunk that changed what a read returns
            // raises `swept` on the collection, and on the shadow whose held vectors it took. Last, just before the
            // commit, under the mark's lock, which is held until the commit returns (plan 1.4). A collection this commit
            // buries is gone, and its notice tells the streams.
            let mut held = chunk.changed.then(|| self.lock_the_mark());
            if let Some(held) = &held {
                let mut marked = vec![(db.to_string(), name.to_string())];
                if chunk.shadow_thinned.is_some() {
                    marked.push((db.to_string(), kimmy_core::vector_meta::shadow_name(name)));
                }
                crate::collection_mark::raise(
                    self,
                    &txn,
                    held,
                    &marked,
                    crate::collection_mark::Raise::Swept,
                )?;
            }
            // The mark's lock is held across this commit, which would take it again for an `applied` mark it owed.
            debug_assert!(txn.owes_no_applied_mark(), "a sweep's chunk noted an applied mark");
            let will_bump_docs = txn.live_counts().lock().touches(standing.id.0);
            if recheck_shadow
                && !chunk.changed
                && chunk.removed == 0
                && chunk.killed == 0
                && buried.is_none()
                && !cleared_recheck
            {
                txn.abort()?;
                expected_docs_gen = Some(current_docs_gen);
            } else {
                if kimmy_core::vector_meta::is_shadow(&standing.name) && chunk.removed > 0 {
                    txn.note_vector_generation(standing.id);
                }
                if let Some(shadow) = chunk.shadow_thinned {
                    txn.note_vector_generation(shadow);
                }
                txn.commit()?;
                expected_docs_gen = Some(current_docs_gen + u64::from(will_bump_docs));
            }
            let marked = held.take().is_some();
            #[cfg(test)]
            if !recheck_shadow {
                hooks::after_a_chunk();
            }
            #[cfg(any(test, feature = "test-hooks"))]
            if !recheck_shadow {
                crate::drop_seams::a_sweep_chunk_committed();
            }
            if marked {
                self.wake_for_a_mark();
            }
            if let Some(burial) = buried {
                let ids = self.finish_burial(db, name, burial);
                crate::database_tombstone::Notify::Each.buried(self, db, name, &ids);
            }
            if restart {
                after = None;
                chunks_seen = 0;
                expected_docs_gen = None;
                docs_changed_concurrently = false;
                kept_after = false;
                kept_chunk_after = false;
                kept_delete_fact_after = false;
                continue;
            }
            if capped || chunk.exhausted {
                break;
            }
            after = chunk.last;
        }
        // The shadows this sweep marked are swept before it returns.
        if !recheck_shadow {
            for shadow in kimmy_core::summary_meta::dependent_shadow_names(name) {
                if let Some(owed) = Self::unless_gone(self.get_collection(db, &shadow))?
                    .and_then(|standing| standing.sweep_owed)
                {
                    let hold_for_shadow = if kimmy_core::vector_meta::is_shadow(&shadow)
                        && kimmy_core::vector_meta::base_name(&shadow) == Some(name)
                    {
                        shadow_kept_by_the_page
                    } else {
                        false
                    };
                    removed += self
                        .sweep_until_with(
                            db,
                            &shadow,
                            owed,
                            stop,
                            PageHold::self_only(hold_for_shadow),
                        )?
                        .removed;
                }
            }
            if !kimmy_core::vector_meta::is_shadow(name) {
                removed +=
                    self.finish_the_pass_over_the_shadow(db, name, stop, shadow_kept_by_the_page)?;
            }
        }
        if skipped > 0 {
            warn!(
                db,
                collection = name,
                records = skipped,
                "records of the life before a drop have a header that does not decode and were \
                 left where they are"
            );
        }
        if removed > 0 {
            info!(
                db,
                collection = name,
                records = removed,
                "removed what a collection held of the life before a drop that reached it late"
            );
        }
        Ok(SweepEnd { removed, survived })
    }

    /// The definitions a newer life took in of the one before: the indexes
    /// created at or before the drop (their entries go with them, the drop's
    /// tombstone is recorded for each) and a vector configuration changed at or
    /// before it, as a peer's drop of each at the drop's stamp would have done.
    /// An index with no `created` stamp (one made before the stamp existed) is
    /// left: it cannot be told from the newer life's, and a newer life's
    /// indexes carry a stamp. The records come after.
    fn sweep_late_definitions(&self, db: &str, name: &str, dropped: Stamp) -> Result<()> {
        let Ok(standing) = self.get_collection(db, name) else { return Ok(()) };
        if !owes_a_sweep(&standing, dropped.hlc) {
            return Ok(());
        }
        // The clock passes the floor this sweep takes, before anything is swept (ADR-236
        // item 6), as it passes the floor a life takes at install. The drop can be one this
        // member recorded without witnessing it (a scoped page's `dropped` its sender's
        // coverage did not name, ADR-163), and a write minted below the floor was history
        // on every other member and kept on this one. Passed first, a write that lands
        // while the sweep runs is above the floor, and one minted before is a straggler
        // the chunks still ahead remove.
        self.witness_hlc(dropped.hlc);
        #[cfg(test)]
        hooks::before_the_marker_commit();
        // What to sweep is read once the clock has passed the drop, under the writer: a
        // definition minted below the drop before the witness holds the writer until it
        // commits, and a read before it missed it. The same commit records that the
        // sweep is owed, ahead of anything it removes.
        let Some(standing) = self.record_what_is_owed(db, name, dropped)? else {
            return Ok(());
        };
        #[cfg(test)]
        hooks::after_the_marker_commit()?;
        for index in &standing.indexes {
            // A definition in the drop's own `Hlc` is the drop's, from whichever node
            // (ADR-236): the keep and the burial read it so (`hlc > dropped` is
            // after), and so do the other members' floors (`below_floor`). The
            // index's own stamp is passed where it sorts above the drop's, or the
            // replicated drop's incarnation rule declines it, as it would a real
            // `DropIndex` older than the index, and this member alone keeps it.
            if let Some(created) = index.created.filter(|created| created.hlc <= dropped.hlc) {
                self.drop_index_inner(db, name, &index.name, Some(dropped.max(created)))?;
                #[cfg(test)]
                hooks::after_a_definition_commit()?;
            }
        }
        // As for an index, a change in the drop's own `Hlc` is the drop's, whatever its node
        // (ADR-236), and is turned off at its own stamp where that sorts above the drop's:
        // at the drop's, last-writer-wins would keep it here alone. Judged strictly
        // (`Configured::Swept`), so a configuration changed above that stamp before the
        // disable takes the writer is the newer life's and stays.
        if standing.vector.is_some()
            && let Some(changed) =
                standing.vector_changed.filter(|changed| changed.hlc <= dropped.hlc)
        {
            self.disable_vectors_inner(
                db,
                name,
                false,
                crate::vectors::Configured::Swept(dropped.max(changed)),
                &|_| Ok(false),
            )?;
            #[cfg(test)]
            hooks::after_a_definition_commit()?;
        }
        // And a validator of the life before, removed at its own stamp where that sorts
        // above the drop's, judged strictly like the configuration above (ADR-257).
        if standing.validator.is_some()
            && let Some(changed) =
                standing.validator_changed.filter(|changed| changed.hlc <= dropped.hlc)
        {
            self.set_validator_inner(
                db,
                name,
                None,
                crate::validator::Validated::Swept(dropped.max(changed)),
                &|_| Ok(false),
            )?;
            #[cfg(test)]
            hooks::after_a_definition_commit()?;
        }
        // And a summary configuration of the life before, turned off at its own stamp where
        // that sorts above the drop's (ADR-290).
        if standing.summary.is_some()
            && let Some(changed) =
                standing.summary_changed.filter(|changed| changed.hlc <= dropped.hlc)
        {
            self.disable_summaries_inner(
                db,
                name,
                false,
                crate::summaries::SummaryConfigured::Swept(dropped.max(changed)),
                &|_| Ok(false),
            )?;
            #[cfg(test)]
            hooks::after_a_definition_commit()?;
        }
        Ok(())
    }

    /// Record on the row of `db.name`, in a commit of its own, that it owes the sweep up to `dropped`
    /// ([`CollectionMeta::sweep_owed`], which only rises), and on its shadow's row in the same commit what the shadow
    /// owes of it. Returns the row as it then stands, or `None` where it owes nothing.
    fn record_what_is_owed(
        &self,
        db: &str,
        name: &str,
        dropped: Stamp,
    ) -> Result<Option<CollectionMeta>> {
        let txn = self.begin_write(WriterHolder::Drop)?;
        let Some(mut standing) =
            read_collection(&txn, db, name)?.filter(|standing| owes_a_sweep(standing, dropped.hlc))
        else {
            txn.abort()?;
            return Ok(None);
        };
        let owed = standing.sweep_owed.map_or(dropped, |owed| owed.max(dropped));
        let mut changed = false;
        if standing.sweep_owed != Some(owed) {
            standing.sweep_owed = Some(owed);
            Engine::put_collection_meta(&txn, &standing)?;
            changed = true;
        }
        // The shadow's rows are the collection's vectors, and **a shadow is judged by its parent's life** (ADR-231).
        // One made at or below what the parent owes is of the life before, or took its history in: it is re-dated just
        // above, so that it owes the sweep as the parent does, its rows at or below the time go and those above stay,
        // and it is buried at the sweep's end only if it is left empty with no vector configuration on the parent. It is
        // then marked, in every commit that records or raises its parent's, so that a start finds it if the parent's
        // sweep ends and its own has not.
        for shadow_name in kimmy_core::summary_meta::dependent_shadow_names(name) {
            if let Some(mut shadow) = read_collection(&txn, db, &shadow_name)? {
                let mut moved = false;
                if shadow.created <= owed.hlc {
                    redate(&mut shadow, owed.hlc);
                    moved = true;
                }
                if owes_a_sweep(&shadow, owed.hlc) && shadow.sweep_owed.is_none_or(|own| own < owed)
                {
                    shadow.sweep_owed = Some(owed);
                    moved = true;
                }
                if moved {
                    Engine::put_collection_meta(&txn, &shadow)?;
                    changed = true;
                }
            }
        }
        if changed {
            txn.commit()?;
        } else {
            txn.abort()?;
        }
        Ok(Some(standing))
    }

    /// One record of a `field` collection stamped after the drop `dropped`: what the drop leaves of it. The
    /// record keeps its stamp (its newest write is after the drop) and what of its state is stamped after the
    /// drop; a live one is rendered again from that state, a tombstone keeps it as the state it carries.
    fn thin_field_record(
        &self,
        standing: &CollectionMeta,
        dropped: Hlc,
        key: &[u8],
        raw: &[u8],
    ) -> Result<Thinned> {
        let Ok(record) = codec::decode_doc_record_with_meta(raw) else {
            return Ok(Thinned::Unreadable);
        };
        let Ok(mut state) = crate::field_write::load(record.meta.as_deref()) else {
            return Ok(Thinned::Unreadable);
        };
        if !state.drop_at_or_below(dropped) {
            return Ok(Thinned::Same);
        }
        let previous = record.document()?;
        if state.is_bare() {
            return Ok(Thinned::History(Buried {
                key: key.to_vec(),
                document: previous,
                state: Some(state.encode_compact()),
                id: record.id_for_tombstone(),
            }));
        }
        let joined = crate::field_write::join(self.field_writer(standing)?, None, &state)?;
        // A live record whose state renders dead is not reached by honest histories (a live life beside a delete
        // after the drop was made after that delete, so it is after the drop and stays alive), but a peer's or a
        // damaged store's state can, and the sweep must neither stop nor miscount on it: it becomes a tombstone.
        let (rewritten, next) = if joined.alive {
            let next: bson::Document = bson::deserialize_from_slice(&joined.body)?;
            (kimmy_core::DocRecord::live(record.stamp, joined.body.clone()), Some(next))
        } else {
            // The `_id` it keeps: the live document's or the tombstone's, and only that.
            let tombstone = match record.id_for_tombstone() {
                Some(id) => kimmy_core::DocRecord::field_tombstone(record.stamp, &id),
                None => kimmy_core::DocRecord::tombstone(record.stamp),
            };
            (tombstone, None)
        };
        let mut rewritten = rewritten;
        rewritten.meta = Some(joined.meta);
        Ok(Thinned::Rewrite(Rewrite { key: key.to_vec(), previous, next, record: rewritten }))
    }

    /// One chunk: examine the collection's records after `after`, and replace
    /// each live one stamped at or before the drop with a tombstone at the
    /// drop's stamp.
    ///
    /// A tombstone with no oplog entry behind it, as a snapshot's carried
    /// delete is (ADR-228): the count, the digest (and its `bare_max`) and the
    /// index entries move in this transaction. A stream that saw the
    /// straggler's insert is not sent a delete: there is no entry to send. A
    /// record whose header does not decode is left (counted, warned by the
    /// caller); one whose body does not decode is tombstoned without index
    /// maintenance, as nothing can be said of the entries it made.
    ///
    /// A record of a `field` collection stamped after the drop is thinned ([`Self::thin_field_record`]) and written
    /// again with only what its state holds after the drop; one at or below it is buried with a tombstone that keeps
    /// its version vector as its state.
    fn remove_stragglers(
        &self,
        txn: &crate::engine::WriteTxn<'_>,
        standing: &CollectionMeta,
        dropped: Stamp,
        after: Option<Vec<u8>>,
    ) -> Result<Chunk> {
        // Bounded by SWEEP_CHUNK rows or SWEEP_CHUNK_BYTES examined; the stop
        // is looked for between chunks (walks_stop: a bounded read).
        // Each record the sweep buries, with the document it held, and for a `field` collection the
        // state its burial tombstone keeps; and each record of a `field` collection it rewrites.
        let mut found: Vec<Buried> = Vec::new();
        let mut rewrites: Vec<Rewrite> = Vec::new();
        // And the vectors held of those documents, which go in this commit: their bytes count to its bound.
        let shadow = match kimmy_core::vector_meta::is_shadow(&standing.name) {
            true => None,
            false => read_collection(
                txn,
                &standing.db,
                &kimmy_core::vector_meta::shadow_name(&standing.name),
            )?,
        };
        let mut held = HeldChunks::default();
        let shadow_id = shadow.as_ref().map(|shadow| shadow.id);
        let field = standing.merge_policy == kimmy_core::MergePolicy::Field;
        let (mut examined, mut bytes, mut skipped) = (0usize, 0usize, 0usize);
        let mut last = after.clone();
        let mut exhausted = true;
        let mut first_arrival: Option<u64> = None;
        let mut kept = false;
        let mut kept_chunk = false;
        let mut kept_delete_fact = false;
        // Whether a record this chunk buries changed what a read returns (the mark, plan 1.3).
        let mut read_changed = false;
        let is_shadow = kimmy_core::vector_meta::is_shadow(&standing.name);
        // What a drop of the parent has ended, which a chunk's source is judged by: this sweep's drop can be the
        // shadow's own.
        let parents_bound = match kimmy_core::vector_meta::base_name(&standing.name) {
            Some(base) => {
                let collections = txn.open_table(tables::COLLECTIONS)?;
                bound_in(txn, &collections, &standing.db, base)?
            }
            None => None,
        };
        // The entries of what the life keeps, by arrival, for a re-dated one: the
        // stream that opens without a token begins there and not at a walk of
        // the log. Tombstones stamped after the drop count: a stream that missed
        // a delete would show a document the life no longer has.
        let arrivals = match standing.is_redated() {
            true => Some(txn.open_table(tables::OPLOG_ARRIVAL_SEQ)?),
            false => None,
        };
        {
            let docs = txn.open_table(tables::DOCS)?;
            for row in docs.range(doc_range_after(standing.id, after.as_deref()))? {
                if examined == SWEEP_CHUNK || bytes >= SWEEP_CHUNK_BYTES {
                    exhausted = false;
                    break;
                }
                let (key, value) = row?;
                examined += 1;
                bytes += key.value().1.len() + value.value().len();
                last = Some(key.value().1.to_vec());
                let Ok((stamp, live)) = codec::doc_record_header(value.value()) else {
                    skipped += 1;
                    continue;
                };
                if stamp.hlc > dropped.hlc
                    && let Some(arrivals) = &arrivals
                    && let Some(seq) = arrivals.get(codec::oplog_key(&stamp).as_slice())?
                {
                    let seq = seq.value();
                    first_arrival = Some(first_arrival.map_or(seq, |first| first.min(seq)));
                }
                if field && stamp.hlc > dropped.hlc {
                    // A record of a `field` collection stamped after the drop can still carry cells of
                    // the life before it: the state is cumulative. Only what is stamped after the drop
                    // stays of it. A record that holds nothing else of the life is a write after the
                    // drop and is kept, as is the record with nothing to thin.
                    match self.thin_field_record(
                        standing,
                        dropped.hlc,
                        key.value().1,
                        value.value(),
                    )? {
                        Thinned::Same => {}
                        Thinned::Rewrite(rewrite) => {
                            let id = rewrite.previous.as_ref().and_then(id_in);
                            bytes += held.take_in(&docs, shadow_id, id, dropped)?;
                            rewrites.push(rewrite);
                        }
                        Thinned::History(buried) => {
                            bytes += held.take_in(&docs, shadow_id, buried.source(), dropped)?;
                            // A thinned record goes as history: a read changed where it held a document.
                            read_changed |= buried.document.is_some();
                            found.push(buried);
                            continue;
                        }
                        Thinned::Unreadable => skipped += 1,
                    }
                    kept = true;
                    continue;
                }
                if !live {
                    // A delete after the drop is a write after it (ADR-236): it stays.
                    if stamp.hlc > dropped.hlc {
                        kept = true;
                        kept_delete_fact = true;
                    }
                    continue;
                }
                let dead_by_parent = if stamp.hlc > dropped.hlc && is_shadow {
                    match crate::vectors::classify_shadow_record(parents_bound, value.value()) {
                        crate::vectors::ShadowSweepRow::DeadChunk => true,
                        crate::vectors::ShadowSweepRow::LiveChunk => {
                            kept_chunk = true;
                            false
                        }
                        crate::vectors::ShadowSweepRow::EmptySet => {
                            kept_delete_fact = true;
                            false
                        }
                    }
                } else {
                    false
                };
                kept |= stamp.hlc > dropped.hlc && !dead_by_parent;
                if stamp.hlc <= dropped.hlc || dead_by_parent {
                    let decoded = match field {
                        true => codec::decode_doc_record_with_meta(value.value()),
                        false => codec::decode_doc_record(value.value()),
                    }
                    .and_then(|record| {
                        Ok((record.document()?, record.id_for_tombstone(), record.meta))
                    });
                    let (document, id, meta) = decoded.unwrap_or_else(|e| {
                        warn!(error = %e, "a record of the life before a drop does not decode; removed without its index entries");
                        (None, None, None)
                    });
                    // A tombstone of a `field` collection keeps a state: here what the record's own is
                    // left with when everything at or below the drop is dropped, which for a record
                    // at or below it is its version vector alone.
                    let state = field.then(|| bare_state(meta.as_deref(), dropped.hlc));
                    let buried = Buried { key: key.value().1.to_vec(), document, state, id };
                    bytes += held.take_in(&docs, shadow_id, buried.source(), dropped)?;
                    // Live by its header, whatever its body decodes to: a read changed.
                    read_changed = true;
                    found.push(buried);
                }
            }
        }
        let plain = codec::encode_doc_record(&kimmy_core::DocRecord::tombstone(dropped));
        let mut docs = txn.open_table(tables::DOCS)?;
        for Buried { key, state, id, .. } in &found {
            let tombstone = match state {
                Some(meta) => {
                    let mut record = match id {
                        Some(id) => kimmy_core::DocRecord::field_tombstone(dropped, id),
                        None => kimmy_core::DocRecord::tombstone(dropped),
                    };
                    record.meta = Some(meta.clone());
                    codec::encode_doc_record(&record)
                }
                None => plain.clone(),
            };
            crate::live_count::put_bare_tombstone(
                txn,
                &mut docs,
                standing.id.0,
                key,
                &tombstone,
                crate::vector_removal::Why::Dropped,
            )?;
        }
        for rewrite in &rewrites {
            crate::live_count::put_record(
                txn,
                &mut docs,
                standing.id.0,
                &rewrite.key,
                &codec::encode_doc_record(&rewrite.record),
            )?;
        }
        drop(docs);
        for Buried { key, document: previous, .. } in &found {
            // A removal has no document to key and so no violation to report.
            crate::index::maintain_remote(self, txn, standing, previous.as_ref(), None, key)?;
        }
        // Of a shadow, each removal is a chunk's: what is left of its document's vectors is asked once all are gone.
        if let Some(base) = kimmy_core::vector_meta::base_name(&standing.name)
            && let Some(parent) = read_collection(txn, &standing.db, base)?
        {
            let removed: Vec<&bson::Document> =
                found.iter().filter_map(|buried| buried.document.as_ref()).collect();
            for source in sources_of(&removed) {
                self.after_chunks_removed_in_txn(txn, &parent, &source)?;
            }
        }
        let mut killed = 0usize;
        for rewrite in &rewrites {
            killed += usize::from(rewrite.previous.is_some() && rewrite.next.is_none());
            if rewrite.previous.is_none() && rewrite.next.is_none() {
                continue;
            }
            // The thinned document keeps its stamp and no entry names it again, so nothing wakes the embedding worker
            // for what is left of it: where it holds no vector of its version, the store says so.
            if let (Some(_), Some(next)) = (&standing.vector, &rewrite.next)
                && let Some(id) = next.get("_id").and_then(|id| DocId::try_from_bson(id).ok())
            {
                self.mark_if_left_without_a_vector_in_txn(txn, standing, &id)?;
            }
            // Fields only go, so no violation can come of it; a key it stops holding moves the index
            // entry, and the multikey flag can only stay.
            let (_, multikey, _) = crate::index::maintain_remote(
                self,
                txn,
                standing,
                rewrite.previous.as_ref(),
                rewrite.next.as_ref(),
                &rewrite.key,
            )?;
            crate::index::mark_multikey(txn, &standing.db, &standing.name, &multikey)?;
        }
        // **A held vector made from what this commit removes or thins goes in this commit (ADR-231).** Left to the
        // shadow's own sweep, or to the pass over it, which come after every commit of this one, a search would answer
        // a document thinned here with the text taken out of it.
        let shadow_thinned = match &shadow {
            Some(shadow) => self.remove_held_chunks_in_txn(txn, standing, shadow, held, dropped)?,
            None => None,
        };
        // What a read returns changed: a record live by its header buried (one whose body does not decode counts), a
        // thinned record buried that held a document, or a rewrite to another document.
        let changed =
            read_changed || rewrites.iter().any(|rewrite| rewrite.previous != rewrite.next);
        Ok(Chunk {
            changed,
            removed: found.len(),
            killed,
            skipped,
            last,
            exhausted,
            first_arrival,
            kept,
            kept_chunk,
            kept_delete_fact,
            shadow_thinned,
        })
    }

    /// Remove from `shadow`, the vector shadow of `parent`, the chunks `held` took in, as the sweep removes: a
    /// tombstone at the sweep's stamp with no entry behind it, in `txn`, **which is the commit that removes or thins
    /// their documents.** What follows a removal is written with it. Returns the shadow where something went.
    fn remove_held_chunks_in_txn(
        &self,
        txn: &crate::engine::WriteTxn<'_>,
        parent: &CollectionMeta,
        shadow: &CollectionMeta,
        held: HeldChunks,
        dropped: Stamp,
    ) -> Result<Option<CollectionId>> {
        let HeldChunks { chunks, of } = held;
        if chunks.is_empty() {
            return Ok(None);
        }
        let tombstone = codec::encode_doc_record(&kimmy_core::DocRecord::tombstone(dropped));
        {
            let mut docs = txn.open_table(tables::DOCS)?;
            for (key, _) in &chunks {
                crate::live_count::put_bare_tombstone(
                    txn,
                    &mut docs,
                    shadow.id.0,
                    key,
                    &tombstone,
                    crate::vector_removal::Why::Dropped,
                )?;
            }
        }
        for (key, previous) in &chunks {
            crate::index::maintain_remote(self, txn, shadow, Some(previous), None, key)?;
        }
        for source in &of {
            self.after_chunks_removed_in_txn(txn, parent, source)?;
        }
        Ok(Some(shadow.id))
    }

    /// A replicated drop of the collection `db.name` has reached a member whose
    /// life began at or before it (ADR-231, extended):
    /// **keep what is stamped after the drop**.
    ///
    /// A collection's drop takes this path on every route (an entry, a scoped
    /// page, a whole page's carried drop), and so does a database's drop for
    /// every life its tombstone covers (ADR-236, amending ADR-229's "writes and
    /// all"): `dropped` is then the database's
    /// tombstone, and the life is judged by its `created` like any other. A
    /// member that held a newer life of the name always kept such a write by
    /// its stamp; the member holding the covered life now does too.
    ///
    /// **One write transaction decides** (D-2), the same that buries on the fast
    /// path, so a write stamped after the drop cannot land between the decision
    /// and the burial and be lost though acknowledged:
    ///
    /// - *Fast path.* The collection's kept digest row is present, every
    ///   origin's highest stamp (`maxw`, which includes tombstones and is never
    ///   lowered) is at or below the drop, and no definition (index, vector
    ///   configuration) is stamped after it. Buried and purged as ever
    ///   (ADR-158, ADR-189), nothing read. An absent row is *unknown*, not
    ///   "nothing above" (the walk of an empty collection is cheap). A stale
    ///   `maxw` errs toward the survivors path and is never wrong.
    /// - *Survivors path.* The first commit, in that transaction, records the
    ///   tombstones of the collection and its shadow and **re-dates both** to
    ///   just after the drop (D-1). The life is now what ADR-231 calls a newer
    ///   life that owes a sweep, so a stop, a crash or a redelivery of the drop
    ///   is resumed by what already resumes that: the start's reconcile and
    ///   `sweep_after_an_ignored_drop`. The sweep ([`Self::sweep_until`]) takes the
    ///   floor in its last commit, and buries a life left with nothing in the
    ///   same commit.
    ///
    /// Open streams on the collection end at the first commit, as at a burial.
    pub(crate) fn drop_keeping_later_writes(
        &self,
        db: &str,
        name: &str,
        dropped: Stamp,
        stop: StopCheck<'_>,
        notify: crate::database_tombstone::Notify<'_>,
    ) -> Result<Dropped> {
        self.drop_keeping_later_writes_as(
            db,
            name,
            dropped,
            stop,
            notify,
            crate::ended_marks::Cause::Drop,
        )
    }

    /// [`Self::drop_keeping_later_writes`] for a `cause`: what the drop is, to the marks it writes.
    pub(crate) fn drop_keeping_later_writes_as(
        &self,
        db: &str,
        name: &str,
        dropped: Stamp,
        stop: StopCheck<'_>,
        notify: crate::database_tombstone::Notify<'_>,
        cause: crate::ended_marks::Cause,
    ) -> Result<Dropped> {
        self.drop_keeping_later_writes_with(
            db,
            name,
            dropped,
            stop,
            notify,
            PageHold::none(),
            cause,
        )
    }

    /// [`Self::drop_keeping_later_writes`] with the decision of a page (P10b): `hold.self_kept` says the page that carried the drop's floor
    /// shows the life stands above it (its own life is dated above the floor), so a standing life the keep test would bury because nothing of
    /// it is above the drop is KEPT instead: re-dated to the drop's successor with the marker, its rows at or below the floor swept in place.
    /// `hold.shadow_kept` separately tracks whether the same page also carries a non-superseded life of the collection's vector shadow.
    /// The options row still decides first (a creation above the drop is the creation's life), and a stage is always buried.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn drop_keeping_later_writes_with(
        &self,
        db: &str,
        name: &str,
        dropped: Stamp,
        stop: StopCheck<'_>,
        notify: crate::database_tombstone::Notify<'_>,
        hold: PageHold,
        cause: crate::ended_marks::Cause,
    ) -> Result<Dropped> {
        let dependent_names = kimmy_core::summary_meta::dependent_shadow_names(name);
        // Nothing to bury, answered without taking the writer. Only that: what is
        // buried is read again under the writer below.
        match self.get_collection(db, name) {
            Ok(_) => {}
            Err(crate::StorageError::Core(kimmy_core::Error::CollectionNotFound { .. })) => {
                return Ok(Dropped::Buried(false));
            }
            Err(e) => return Err(e),
        }
        #[cfg(test)]
        crate::sync::race_hooks::reach(crate::sync::race_hooks::Race::Burial);
        let txn = self.begin_write_as(WriterHolder::Ddl, crate::engine::Continuing::No)?;
        let standing = read_collection(&txn, db, name)?
            .filter(|meta| !crate::sync::aims_at_a_previous_incarnation(meta, dropped.hlc));
        let Some(mut meta) = standing else {
            // Buried, or buried and recreated, before the drop took the writer:
            // nothing of what stands now is this drop's to bury.
            txn.abort()?;
            #[cfg(test)]
            crate::sync::race_hooks::absorbed(crate::sync::race_hooks::Race::Burial);
            return Ok(Dropped::Buried(false));
        };
        let mut shadows = Vec::new();
        for shadow_name in &dependent_names {
            if let Some(s) = read_collection(&txn, db, shadow_name)? {
                shadows.push(s);
            }
        }
        // A stage never takes the survivors path (ADR-272, decision 9): a row stamped after the drop kept the
        // stage and its stage meta, the author's valid binding then made a partial output visible, and divergence repair spread it.
        // It is buried whole at the drop, whatever it holds. This is the one place every route to a drop passes: the sweep of a
        // database's drop, the replicated collection drop and the snapshot route.
        let kept = if meta.stage.is_some() {
            Kept::Nothing
        } else {
            self.what_is_stamped_after(&txn, &meta, dropped.hlc)?
        };
        let kept = if hold.self_kept && meta.stage.is_none() && kept == Kept::Nothing {
            Kept::Fact
        } else {
            kept
        };
        if meta.stage.is_some() || kept == Kept::Nothing {
            let a_stage = meta.stage.is_some();
            let burial =
                self.bury_standing_in_txn(&txn, db, name, meta, shadows, Some(dropped), cause)?;
            #[cfg(test)]
            crate::sync::race_hooks::before_stage_burial_commit()?;
            txn.commit()?;
            // Counted by the commit that finished it. A stage the register's own pass already ended is not standing here and was counted
            // there, so a stage's burial by a database's drop is counted once, by whichever of the two made it.
            if a_stage {
                self.count_out_burial(crate::engine::BuryCause::Drop);
            }
            let ids = self.finish_burial(db, name, burial);
            notify.buried(self, db, name, &ids);
            return Ok(Dropped::Buried(true));
        }
        let ids: Vec<CollectionId> =
            std::iter::once(meta.id).chain(shadows.iter().map(|s| s.id)).collect();
        for id in &crate::vector_source::ids_a_drop_is_recorded_under(db, name, meta.id) {
            let _ = crate::ended_marks::record_collection_drop_in(
                &txn,
                crate::ended_marks::cause_of_id(cause, *id, Some((db, name))),
                *id,
                crate::ended_marks::names_of_id(*id, Some((db, name))),
                &dropped,
            )?;
        }
        // Nothing written after this commit has its entry below this position,
        // whatever range of the collection the sweep has already passed.
        let next = next_arrival_in(&txn)?;
        match kept {
            // Kept because the options row says a creation of the name stands above the drop: this is the CREATION's life,
            // dated by the creation and not re-dated: no marker. What the drop ended of it is swept below, as for a re-dated life.
            Kept::Creation(at) => {
                meta.created = at;
                meta.redated = None;
                Engine::put_collection_meta(&txn, &meta)?;
                for shadow in &mut shadows {
                    if what_a_shadow_owes(&txn, shadow)?.is_none_or(|owes| at > owes) {
                        shadow.created = at;
                        shadow.redated = None;
                        Engine::put_collection_meta(&txn, shadow)?;
                    }
                }
            }
            // Kept because a fact is stamped above the drop: the life is re-dated to the drop's successor, with the marker.
            Kept::Fact | Kept::Nothing => {
                redate(&mut meta, dropped.hlc);
                if let Some(marker) = meta.redated.as_mut() {
                    marker.arrivals_from = Some(next);
                }
                Engine::put_collection_meta(&txn, &meta)?;
                // A shadow with a drop of its own above this one is not moved to or below what it owes: moved there,
                // it would never be swept at its own.
                for shadow in &mut shadows {
                    if what_a_shadow_owes(&txn, shadow)?
                        .is_none_or(|owes| dropped.hlc.successor() > owes)
                    {
                        redate(shadow, dropped.hlc);
                        Engine::put_collection_meta(&txn, shadow)?;
                    }
                }
            }
        }
        txn.commit()?;
        #[cfg(test)]
        hooks::took_the_survivors_path();
        notify.buried(self, db, name, &ids);
        let end = self.sweep_until_with(db, name, dropped, stop, hold)?;
        if end.survived {
            for shadow_name in &dependent_names {
                if self.get_collection(db, shadow_name).is_ok() {
                    let hold_for_shadow = if kimmy_core::vector_meta::is_shadow(shadow_name)
                        && kimmy_core::vector_meta::base_name(shadow_name) == Some(name)
                    {
                        hold.shadow_kept
                    } else {
                        false
                    };
                    self.sweep_until_with(
                        db,
                        shadow_name,
                        dropped,
                        stop,
                        PageHold::self_only(hold_for_shadow),
                    )?;
                }
            }
        }
        // Two lines, because the survivors path is taken whenever the collection might
        // hold something stamped after the drop (its digest row is above it, or absent),
        // and the sweep often finds nothing: a tombstone or an overwritten row raises
        // that high-water mark and leaves no live write behind. Saying "kept them" then
        // told an operator a write had survived when the collection was buried whole.
        if end.survived {
            info!(
                db,
                collection = name,
                stamp = ?dropped,
                kept = true,
                "a drop reached a collection holding writes stamped after it; kept them"
            );
        } else {
            info!(
                db,
                collection = name,
                stamp = ?dropped,
                kept = false,
                "a drop reached a collection that might hold writes stamped after it; the \
                 sweep found none that survived, and the collection was buried"
            );
        }
        Ok(if end.survived { Dropped::Kept } else { Dropped::Buried(true) })
    }

    /// What a collection holds stamped after `dropped`, read through the transaction that would bury it (the KEEP TEST). Three things keep a
    /// life: the options row of its id, whose `at` above the drop says a creation of the name stands above it (then the life is the
    /// creation's, dated by it); and a fact stamped above it: a definition, a record or a delete (the digest row's high-water mark, or a
    /// seek when there is no row), or a tombstone of one of the id's indexes (an index created and dropped again above the drop leaves
    /// nothing else of it, and is the same kind of fact as the definition it removed).
    fn what_is_stamped_after(
        &self,
        txn: &crate::engine::WriteTxn<'_>,
        meta: &CollectionMeta,
        dropped: Hlc,
    ) -> Result<Kept> {
        if kimmy_core::vector_meta::is_shadow(&meta.name) {
            if parent_config_above_in_txn(txn, meta, dropped)?
                || holds_a_definition_stamped_after(meta, dropped)
                || index_tombstone_above(txn, meta.id, dropped)?
            {
                return Ok(Kept::Fact);
            }
        } else {
            if let Some(row) = crate::register::base_options_in(txn, meta.id)?
                && row.at > dropped
            {
                return Ok(Kept::Creation(row.at));
            }
            if holds_a_definition_stamped_after(meta, dropped)
                || index_tombstone_above(txn, meta.id, dropped)?
            {
                return Ok(Kept::Fact);
            }
        }
        let rows = txn.open_table(tables::LIVE_DIGESTS)?;
        let Some(row) = crate::live_digest::kept_row(&rows, meta.id.0)? else {
            // No row is *unknown*, unless the collection holds no record at all,
            // which a seek says: a life created and never written (the digest
            // row is made by the first write) has nothing to keep. Without this a
            // database's drop took every such collection through the survivors
            // path, three commits and a notice of its own each (ADR-236).
            let docs = txn.open_table(tables::DOCS)?;
            return Ok(if docs.range(crate::engine::doc_range(meta.id))?.next().is_none() {
                Kept::Nothing
            } else {
                Kept::Fact
            });
        };
        Ok(if row.maxw.values().all(|stamp| *stamp <= dropped) {
            Kept::Nothing
        } else {
            Kept::Fact
        })
    }

    /// Bury a re-dated life that the drop which re-dated it, or a database's
    /// drop that has reached it since, leaves nothing of: the collection and its
    /// shadow, in the caller's transaction. The incarnation rule that turns a
    /// drop away from a life created above it is the very thing being undone,
    /// so this is a mode of its own and not `bury_in_txn`.
    pub(crate) fn bury_redated_in_txn(
        &self,
        txn: &crate::engine::WriteTxn<'_>,
        standing: &CollectionMeta,
        dropped: Stamp,
    ) -> Result<crate::engine::Burial> {
        let mut shadows = Vec::new();
        for shadow_name in kimmy_core::summary_meta::dependent_shadow_names(&standing.name) {
            if let Some(s) = read_collection(txn, &standing.db, &shadow_name)? {
                shadows.push(s);
            }
        }
        self.bury_standing_in_txn(
            txn,
            &standing.db,
            &standing.name,
            standing.clone(),
            shadows,
            Some(dropped),
            crate::ended_marks::Cause::Drop,
        )
    }

    /// Where the count half's repair replays a peer's oplog from for the life
    /// `standing` (ADR-231 item 7, ADR-236): the lowest of its incarnation floor,
    /// its `created`, and the tombstone this member holds for its id.
    ///
    /// The floor is where the life's valid history begins, and it can sort before
    /// `created` (a write kept through a drop, then a creation elsewhere). The
    /// tombstone is the second line behind relaying an ignored drop: a member
    /// whose own late `created` sits above a drop it holds could otherwise ask
    /// for nothing at or below that drop, and a straggler of the life it ended,
    /// set aside or taken in, is judged again by the replay. Everything at or
    /// below the floor or the tombstone is refused as history on the way, so
    /// starting lower costs entries read and returns nothing of a life before.
    pub fn count_repair_replay_from(&self, standing: &CollectionMeta) -> Result<Hlc> {
        // an id the register has buried is no starting point: the replay starts at the lowest of the others
        let tombstone = self.floor_of_id(standing.id)?.and_then(crate::ended_marks::Floor::at);
        Ok([Some(standing.created), standing.incarnation_floor, tombstone]
            .into_iter()
            .flatten()
            .min()
            .unwrap_or(standing.created))
    }

    /// A drop was judged aimed at a life of `current` that has already ended
    /// ([`crate::sync::aims_at_a_previous_incarnation`]): sweep what the newer
    /// life holds of the one before, in the collection and in its vector shadow.
    pub(crate) fn sweep_after_an_ignored_drop(
        &self,
        current: &CollectionMeta,
        dropped: Stamp,
    ) -> Result<()> {
        self.sweep_late_drop(&current.db, &current.name, dropped)?;
        for shadow in kimmy_core::summary_meta::dependent_shadow_names(&current.name) {
            if self.get_collection(&current.db, &shadow).is_ok() {
                self.sweep_late_drop(&current.db, &shadow, dropped)?;
            }
        }
        Ok(())
    }

    /// At a start: sweep every collection that owes one, for a tombstone this
    /// member holds or for what its row records
    /// ([`CollectionMeta::sweep_owed`]), at the greater of the two, so a store
    /// that was left with stragglers (a drop applied before the sweep existed,
    /// or a stop in the middle of one) is healed before it serves. The floor
    /// each sweep sets says it was done, so a store with nothing owed pays one
    /// pass over the collection list. A stop ends it between two chunks and the
    /// next start continues.
    pub fn reconcile_late_drops(&self) -> Result<usize> {
        use crate::open_progress::{OpenPhase, open_stop_requested, set_open_phase};

        let tombstones: std::collections::HashMap<_, _> = self.ended_ids()?.into_iter().collect();
        let owed: Vec<(CollectionMeta, Stamp)> = self
            .all_collections()?
            .into_iter()
            .filter_map(|standing| {
                let dropped = tombstones.get(&standing.id).copied().max(standing.sweep_owed)?;
                owes_a_sweep(&standing, dropped.hlc).then_some((standing, dropped))
            })
            .collect();
        if owed.is_empty() {
            return self.finish_the_owed_walks();
        }
        let before = crate::open_progress::open_snapshot().phase;
        crate::open_progress::set_open_phase_of(OpenPhase::Reconciling, owed.len() as u64);
        let mut removed = 0usize;
        let result = (|| {
            for (n, (standing, dropped)) in owed.iter().enumerate() {
                if open_stop_requested() {
                    return Err(crate::error::StorageError::Stopping(crate::StopReason::Shutdown));
                }
                crate::open_progress::set_open_done(n as u64);
                removed +=
                    self.sweep_late_drop_until(&standing.db, &standing.name, *dropped, &|| {
                        // A SIGTERM at a start sets only the open's stop.
                        if open_stop_requested() {
                            return Err(crate::error::StorageError::Stopping(
                                crate::StopReason::Shutdown,
                            ));
                        }
                        self.check_walk(crate::WalkScope::Background)
                    })?;
            }
            Ok(())
        })();
        set_open_phase(before);
        result?;
        removed += self.finish_the_owed_walks()?;
        info!(
            collections = owed.len(),
            records = removed,
            "swept what newer lives held of the lives before their drops, before serving"
        );
        Ok(removed)
    }
}

// -- A vector shadow is judged by its parent's life (ADR-231) --------------------------------------------------

impl Engine {
    /// Whether a drop that ends the earlier life of `parent` stands at or above `at`: the parent's record, its
    /// database's, or a sweep its row says it owes.
    fn the_parents_life_is_ended_at(&self, parent: &CollectionMeta, at: Hlc) -> Result<bool> {
        let records = [self.ended_at(parent.id)?, self.database_dropped_at(&parent.db)?];
        Ok(records.into_iter().flatten().chain(parent.sweep_owed).any(|drop| drop.hlc >= at))
    }

    /// In the commit that makes the collection `parent`, or raises the floor it is made with, over a vector shadow this
    /// member already holds: what the shadow now owes of the parent's bound, written on its row. **In that commit,** or
    /// a stop between leaves a floored collection over a shadow with nothing to say it owes anything.
    ///
    /// Two things, both resumed by a start. Where the shadow's floor is below the bound it is re-dated just above it
    /// (if it was made at or below) and **marked**, not floored: floored, it would owe no sweep while the rows it took
    /// still stand. And in every case a **walk** of its rows is owed ([`CollectionMeta::source_walk_owed`]), since a
    /// chunk it holds can be made from text the bound ended, under a stamp no floor refuses.
    pub(crate) fn owe_a_held_shadow_in_txn(
        &self,
        txn: &crate::engine::WriteTxn<'_>,
        parent: &CollectionMeta,
    ) -> Result<()> {
        if kimmy_core::vector_meta::is_shadow(&parent.name) {
            return Ok(());
        }
        let shadow_name = kimmy_core::vector_meta::shadow_name(&parent.name);
        let Some(mut shadow) = read_collection(txn, &parent.db, &shadow_name)? else {
            return Ok(());
        };
        let (record, database) = {
            let mut held = [None, None];
            for (slot, id) in
                held.iter_mut().zip([parent.id, kimmy_core::database_drop_id(&parent.db)])
            {
                *slot = crate::ended_marks::ended_at(txn, id)?;
            }
            (held[0], held[1])
        };
        let bound =
            [parent.floor_in_force(), record.map(|drop| drop.hlc), database.map(|drop| drop.hlc)]
                .into_iter()
                .flatten()
                .max();
        let Some(bound) = bound else {
            return Ok(());
        };
        // The drop record at the bound's time where one is held, else a stamp built from it: never an older record.
        let at = [record, database].into_iter().flatten().find(|drop| drop.hlc == bound).unwrap_or(
            Stamp::new(bound, kimmy_core::NodeId::from_bytes([0; 16]), kimmy_core::Epoch::ZERO),
        );
        shadow.source_walk_owed = shadow.source_walk_owed.max(Some(at));
        if shadow.incarnation_floor.is_none_or(|floor| floor < bound) {
            if shadow.created <= bound {
                redate(&mut shadow, bound);
            }
            if shadow.sweep_owed.is_none_or(|own| own < at) {
                shadow.sweep_owed = Some(at);
            }
        }
        Engine::put_collection_meta(txn, &shadow)
    }

    /// After the commit that [`Self::owe_a_held_shadow_in_txn`] wrote in: run what it wrote, the shadow's sweep and
    /// then the walk. A start runs what a stop leaves.
    pub(crate) fn finish_what_a_held_shadow_owes(&self, db: &str, name: &str) -> Result<()> {
        if kimmy_core::vector_meta::is_shadow(name) {
            return Ok(());
        }
        let shadow_name = kimmy_core::vector_meta::shadow_name(name);
        let Some(shadow) = Self::unless_gone(self.get_collection(db, &shadow_name))? else {
            return Ok(());
        };
        if let Some(owed) = shadow.sweep_owed {
            self.sweep_late_drop(db, &shadow_name, owed)?;
        }
        if let Some(owed) = Self::unless_gone(self.get_collection(db, &shadow_name))?
            .and_then(|shadow| shadow.source_walk_owed)
        {
            self.walk_the_shadows_sources(
                db,
                &shadow_name,
                owed,
                &|| self.check_walk(crate::WalkScope::Background),
                false,
            )?;
        }
        Ok(())
    }

    /// The pass a collection's sweep makes over its vector shadow's rows, after its own records are swept and its floor
    /// taken, whether or not the shadow owed a sweep: a shadow whose floor is at or above the drop owes none, and can
    /// still hold a chunk made from text of the life before (it took it before this member heard the drop). The
    /// collection's record of the sweep it owes is what says the pass is owed, and is cleared when it is done. Nothing
    /// to do while the records are still being swept.
    fn finish_the_pass_over_the_shadow(
        &self,
        db: &str,
        name: &str,
        stop: StopCheck<'_>,
        shadow_kept_by_the_page: bool,
    ) -> Result<usize> {
        let Some(standing) = Self::unless_gone(self.get_collection(db, name))? else {
            return Ok(0);
        };
        let Some(owed) = the_pass_still_owed(&standing) else {
            return Ok(0);
        };
        let shadow_name = kimmy_core::vector_meta::shadow_name(name);
        let removed =
            self.walk_the_shadows_sources(db, &shadow_name, owed, stop, shadow_kept_by_the_page)?;
        // S-shadow: a stop a test armed lands here, the rows walked and the record not yet cleared.
        #[cfg(any(test, feature = "test-hooks"))]
        crate::drop_seams::stop_the_shadow_pass_if_armed()?;
        let txn = self.begin_write(WriterHolder::Drop)?;
        match read_collection(&txn, db, name)? {
            // A later one, recorded while the pass ran, stays.
            Some(mut standing)
                if standing.sweep_owed.is_some_and(|marker| marker.hlc <= owed.hlc) =>
            {
                standing.sweep_owed = None;
                Engine::put_collection_meta(&txn, &standing)?;
                txn.commit()?;
            }
            _ => txn.abort()?,
        }
        Ok(removed)
    }

    /// Remove from the shadow `db.name` every chunk made from what `owed` ended
    /// ([`kimmy_core::VectorRecord::source_oldest`] at or below its time), a chunk of rows a commit. The removal is the
    /// sweep's kind: a tombstone at `owed` with no entry behind it. The same chunk arriving again is refused by what it
    /// was made from. The last commit clears the shadow's own record of the walk, where it covers it, and buries the
    /// shadow if Rule 2 (`shadow_stands`) no longer holds at its floor (unless `kept_by_the_page` holds the shadow).
    pub(crate) fn walk_the_shadows_sources(
        &self,
        db: &str,
        name: &str,
        owed: Stamp,
        stop: StopCheck<'_>,
        kept_by_the_page: bool,
    ) -> Result<usize> {
        let mut after: Option<Vec<u8>> = None;
        let mut removed = 0usize;
        let mut chunks_seen = 0usize;
        let mut restarts = 0usize;
        let mut expected_docs_gen: Option<u64> = None;
        let mut docs_changed_concurrently = false;
        let mut kept_chunk_after = false;
        let mut kept_delete_fact_after = false;
        loop {
            stop()?;
            let txn = self.begin_write(WriterHolder::Drop)?;
            let Some(mut shadow) = read_collection(&txn, db, name)? else {
                txn.abort()?;
                return Ok(removed);
            };
            let base = kimmy_core::vector_meta::base_name(name);
            let parents_bound = match base {
                Some(base) => {
                    let collections = txn.open_table(tables::COLLECTIONS)?;
                    crate::ended_marks::later_floor(
                        bound_in(&txn, &collections, db, base)?,
                        Some(crate::ended_marks::Floor::At(owed.hlc)),
                    )
                }
                None => Some(crate::ended_marks::Floor::At(owed.hlc)),
            };
            let own_drop = crate::ended_marks::ended_at(&txn, shadow.id)?;
            let parent_drop = match base {
                Some(base) => crate::ended_marks::ended_at(&txn, CollectionId::derive(db, base))?,
                None => None,
            };
            let db_drop = crate::ended_marks::ended_at(&txn, kimmy_core::database_drop_id(db))?;
            let floor_hlc = [
                Some(owed.hlc),
                parents_bound.and_then(crate::ended_marks::Floor::at),
                shadow.floor_in_force(),
                own_drop.map(|s| s.hlc),
                parent_drop.map(|s| s.hlc),
                db_drop.map(|s| s.hlc),
            ]
            .into_iter()
            .flatten()
            .max()
            .unwrap_or(owed.hlc);
            let floor_stamp = [own_drop, parent_drop, db_drop, Some(owed)]
                .into_iter()
                .flatten()
                .find(|s| s.hlc == floor_hlc)
                .unwrap_or(Stamp::new(
                    floor_hlc,
                    kimmy_core::NodeId::from_bytes([0; 16]),
                    kimmy_core::Epoch::ZERO,
                ));
            let current_docs_gen = self.docs_generation(shadow.id);
            if chunks_seen > 0
                && expected_docs_gen.is_some_and(|expected| current_docs_gen != expected)
            {
                docs_changed_concurrently = true;
            }
            chunks_seen += 1;
            let mut found: Vec<(Vec<u8>, bson::Document)> = Vec::new();
            let mut exhausted = true;
            {
                let docs = txn.open_table(tables::DOCS)?;
                let (mut examined, mut bytes) = (0usize, 0usize);
                let mut last = after.clone();
                for row in docs.range(doc_range_after(shadow.id, after.as_deref()))? {
                    if examined == SWEEP_CHUNK || bytes >= SWEEP_CHUNK_BYTES {
                        exhausted = false;
                        break;
                    }
                    let (key, value) = row?;
                    examined += 1;
                    bytes += key.value().1.len() + value.value().len();
                    last = Some(key.value().1.to_vec());
                    let Ok((stamp, live)) = codec::doc_record_header(value.value()) else {
                        continue;
                    };
                    if !live {
                        if stamp.hlc > floor_hlc {
                            kept_delete_fact_after = true;
                        }
                        continue;
                    }
                    let Ok(Some(document)) = codec::decode_doc_record(value.value())
                        .and_then(|record| Ok(record.document()?))
                    else {
                        if stamp.hlc > floor_hlc {
                            kept_chunk_after = true;
                        }
                        continue;
                    };
                    match bson::deserialize_from_document::<kimmy_core::VectorRecord>(
                        document.clone(),
                    ) {
                        Ok(chunk) if chunk.is_empty_set() => {
                            if stamp.hlc > floor_hlc {
                                kept_delete_fact_after = true;
                            }
                        }
                        Ok(chunk) if chunk_record_is_history(&chunk, parents_bound) => {
                            found.push((key.value().1.to_vec(), document));
                        }
                        _ => {
                            if stamp.hlc > floor_hlc {
                                kept_chunk_after = true;
                            }
                        }
                    }
                }
                after = last;
            }
            let tombstone = codec::encode_doc_record(&kimmy_core::DocRecord::tombstone(owed));
            {
                let mut docs = txn.open_table(tables::DOCS)?;
                for (key, _) in &found {
                    crate::live_count::put_bare_tombstone(
                        &txn,
                        &mut docs,
                        shadow.id.0,
                        key,
                        &tombstone,
                        crate::vector_removal::Why::Dropped,
                    )?;
                }
            }
            for (key, previous) in &found {
                crate::index::maintain_remote(self, &txn, &shadow, Some(previous), None, key)?;
            }
            if let Some(base) = base
                && let Some(parent) = read_collection(&txn, db, base)?
            {
                let documents: Vec<&bson::Document> =
                    found.iter().map(|(_, document)| document).collect();
                for source in sources_of(&documents) {
                    self.after_chunks_removed_in_txn(&txn, &parent, &source)?;
                }
            }
            let mut buried = None;
            let mut restart = false;
            let mut capped = false;
            if exhausted
                && !kept_by_the_page
                && parents_bound != Some(crate::ended_marks::Floor::Ended)
                && !owes_a_sweep(&shadow, floor_hlc)
            {
                let facts = self.shadow_standing_facts_in_txn(
                    &txn,
                    &shadow,
                    floor_hlc,
                    kept_chunk_after,
                    kept_delete_fact_after,
                )?;
                if !shadow_stands(facts) {
                    let live_after = txn
                        .open_table(tables::LIVE_COUNTS)?
                        .get(shadow.id.0)?
                        .map_or(0, |count| count.value())
                        .saturating_sub(found.len() as u64);
                    let concurrent_write =
                        chunks_seen > 1 && (live_after > 0 || docs_changed_concurrently);
                    if concurrent_write {
                        if restarts < MAX_SHADOW_WALK_RESTARTS {
                            restarts += 1;
                            restart = true;
                        } else {
                            capped = true;
                        }
                    } else {
                        let cause = shadow_retire_cause_in_txn(&txn, shadow.id)?;
                        buried = Some(self.bury_standing_in_txn(
                            &txn,
                            db,
                            name,
                            shadow.clone(),
                            Vec::new(),
                            Some(floor_stamp),
                            cause,
                        )?);
                    }
                }
            }
            let clears = buried.is_none()
                && !restart
                && !capped
                && exhausted
                && shadow.source_walk_owed.is_some_and(|walk| walk.hlc <= owed.hlc);
            if clears {
                shadow.source_walk_owed = None;
                Engine::put_collection_meta(&txn, &shadow)?;
            }
            // **The mark (plan 1.2):** a commit that takes chunks a read of the shadow returned raises the
            // shadow's `swept`, last, under the mark's lock, held until the commit returns; a client may watch the
            // shadow by its name.
            let held = (!found.is_empty()).then(|| self.lock_the_mark());
            if let Some(held) = &held {
                crate::collection_mark::raise(
                    self,
                    &txn,
                    held,
                    &[(db.to_string(), name.to_string())],
                    crate::collection_mark::Raise::Swept,
                )?;
            }
            // The mark's lock is held across this commit, which would take it again for an `applied` mark it owed.
            debug_assert!(txn.owes_no_applied_mark(), "the source walk noted an applied mark");
            let will_bump_docs = txn.live_counts().lock().touches(shadow.id.0);
            if found.is_empty() && !clears && buried.is_none() {
                txn.abort()?;
                expected_docs_gen = Some(current_docs_gen);
            } else {
                if !found.is_empty() {
                    txn.note_vector_generation(shadow.id);
                }
                txn.commit()?;
                expected_docs_gen = Some(current_docs_gen + u64::from(will_bump_docs));
            }
            if let Some(held) = held {
                drop(held);
                self.wake_for_a_mark();
            }
            if let Some(burial) = buried {
                let ids = self.finish_burial(db, name, burial);
                crate::database_tombstone::Notify::Each.buried(self, db, name, &ids);
            }
            if !found.is_empty() {
                removed += found.len();
                info!(
                    db,
                    shadow = name,
                    chunks = found.len(),
                    "removed vector chunks made from what a drop of their collection removed"
                );
            }
            if restart {
                after = None;
                chunks_seen = 0;
                expected_docs_gen = None;
                docs_changed_concurrently = false;
                kept_chunk_after = false;
                kept_delete_fact_after = false;
                continue;
            }
            if capped || exhausted {
                return Ok(removed);
            }
        }
    }

    /// What a stop left of the walks: the pass a swept collection still owes over its shadow, the walk a shadow's
    /// own row says it owes, and any pending Rule 2 recheck recorded on a shadow after a vector disable.
    fn finish_the_owed_walks(&self) -> Result<usize> {
        let stop = || {
            if crate::open_progress::open_stop_requested() {
                return Err(crate::error::StorageError::Stopping(crate::StopReason::Shutdown));
            }
            self.check_walk(crate::WalkScope::Background)
        };
        let mut removed = 0;
        for standing in self.all_collections()? {
            if kimmy_core::vector_meta::is_shadow(&standing.name) {
                if let Some(owed) = standing.source_walk_owed {
                    removed += self.walk_the_shadows_sources(
                        &standing.db,
                        &standing.name,
                        owed,
                        &stop,
                        false,
                    )?;
                }
                if let Some(owed) =
                    Self::unless_gone(self.get_collection(&standing.db, &standing.name))?
                        .and_then(|shadow| shadow.sweep_owed)
                {
                    self.recheck_shadow_standing_after_disable(
                        &standing.db,
                        &standing.name,
                        owed,
                        &stop,
                    )?;
                }
            } else if standing.sweep_owed.is_some() {
                removed += self.finish_the_pass_over_the_shadow(
                    &standing.db,
                    &standing.name,
                    &stop,
                    false,
                )?;
            }
        }
        Ok(removed)
    }

    /// Decide inside a `disable_vectors_inner` write transaction (after `parent.vector` has been
    /// written as `None`) whether `shadow_name` still stands under Rule 2 at any finite drop floor
    /// covering it. Shadows with no drop floor are always left standing (`Keep`).
    ///
    /// When `shadow_page_created` is `Some(created)` (from a snapshot page whose shadow is dated
    /// strictly above the parent's disable stamp), retirement is deferred only if `created > floor`
    /// so a behind sender carrying an older unfloored shadow cannot suppress retirement.
    pub(crate) fn retire_shadow_on_disable_in_txn(
        &self,
        txn: &crate::engine::WriteTxn<'_>,
        parent: &CollectionMeta,
        shadow_name: &str,
        shadow_page_created: Option<Hlc>,
    ) -> Result<ShadowDisableOutcome> {
        let Some(mut shadow) = read_collection(txn, &parent.db, shadow_name)? else {
            return Ok(ShadowDisableOutcome::Keep);
        };
        let Some(floor_stamp) = shadow_drop_floor_in_txn(txn, parent, &shadow)? else {
            return Ok(ShadowDisableOutcome::Keep);
        };
        let floor = floor_stamp.hlc;
        if shadow_page_created.is_some_and(|created| created > floor) {
            return Ok(ShadowDisableOutcome::Keep);
        }
        match self.what_is_stamped_after(txn, &shadow, floor)? {
            Kept::Nothing => {
                let cause = shadow_retire_cause_in_txn(txn, shadow.id)?;
                let burial = self.bury_standing_in_txn(
                    txn,
                    &parent.db,
                    shadow_name,
                    shadow,
                    Vec::new(),
                    Some(floor_stamp),
                    cause,
                )?;
                Ok(ShadowDisableOutcome::Buried(burial))
            }
            Kept::Fact | Kept::Creation(_) => {
                if holds_a_definition_stamped_after(&shadow, floor)
                    || index_tombstone_above(txn, shadow.id, floor)?
                {
                    return Ok(ShadowDisableOutcome::Keep);
                }
                let live = txn
                    .open_table(tables::LIVE_COUNTS)?
                    .get(shadow.id.0)?
                    .map_or(0, |count| count.value());
                if live > 0 && !owes_a_sweep(&shadow, floor) && shadow.source_walk_owed.is_none() {
                    return Ok(ShadowDisableOutcome::Keep);
                }
                // Persist `sweep_owed` in this same transaction so a stop or crash before the
                // bounded Rule 2 recheck finishes resumes on startup via `reconcile_late_drops`
                // and keeps divergence probes waiting until the recheck settles.
                if shadow.sweep_owed.is_none_or(|own| own < floor_stamp) {
                    shadow.sweep_owed = Some(floor_stamp);
                    Engine::put_collection_meta(txn, &shadow)?;
                }
                Ok(ShadowDisableOutcome::Recheck(floor_stamp))
            }
        }
    }

    /// Whether a missing vector shadow creation (`CreateCollection(shadow)` or snapshot
    /// `CollectionState` for a shadow) at `created` is already superseded by a newer vector
    /// disable on its standing parent under a finite drop floor, with no shadow definition facts
    /// above that floor.
    pub(crate) fn shadow_superseded_by_disable(
        &self,
        db: &str,
        shadow_name: &str,
        created: Hlc,
        state_indexes: &[kimmy_core::IndexMeta],
        extra_floor: Option<Hlc>,
    ) -> Result<bool> {
        let Some(base) = kimmy_core::vector_meta::base_name(shadow_name) else {
            return Ok(false);
        };
        let Some(parent) = Self::unless_gone(self.get_collection(db, base))? else {
            return Ok(false);
        };
        if parent.vector.is_some()
            || !parent.vector_changed.is_some_and(|changed| changed.hlc >= created)
        {
            return Ok(false);
        }
        let shadow_id = CollectionId::derive(db, shadow_name);
        let floor = [
            self.ended_at(shadow_id)?.map(|s| s.hlc),
            self.ended_at(parent.id)?.map(|s| s.hlc),
            self.database_dropped_at(db)?.map(|s| s.hlc),
            parent.floor_in_force(),
            extra_floor,
        ]
        .into_iter()
        .flatten()
        .max();
        let Some(floor) = floor else {
            return Ok(false);
        };
        if state_indexes.iter().any(|idx| idx.created.is_none_or(|c| c.hlc > floor)) {
            return Ok(false);
        }
        if self.indexes_dropped(Some(shadow_id))?.iter().any(|(_, _, stamp)| stamp.hlc > floor) {
            return Ok(false);
        }
        Ok(true)
    }
    /// Gather the four facts of Rule 2 for `shadow` at `floor` inside the sweep's commit
    /// transaction. Never reads `VECTOR_REMOVALS` or `META_EMPTY_SETS_COLLECTED_THROUGH`.
    fn shadow_standing_facts_in_txn(
        &self,
        txn: &crate::engine::WriteTxn<'_>,
        shadow: &CollectionMeta,
        floor: Hlc,
        chunk_above: bool,
        delete_fact_above: bool,
    ) -> Result<ShadowStandingFacts> {
        let parent_config_above = parent_config_above_in_txn(txn, shadow, floor)?;
        let own_definition_above = holds_a_definition_stamped_after(shadow, floor)
            || index_tombstone_above(txn, shadow.id, floor)?;
        Ok(ShadowStandingFacts {
            parent_config_above,
            chunk_above,
            delete_fact_above,
            own_definition_above,
        })
    }
}

/// Whether `shadow`'s standing parent holds a vector configuration stamped above `floor`
/// (or unstamped).
fn parent_config_above_in_txn(
    txn: &crate::engine::WriteTxn<'_>,
    shadow: &CollectionMeta,
    floor: Hlc,
) -> Result<bool> {
    let Some(base) = kimmy_core::vector_meta::base_name(&shadow.name) else {
        return Ok(false);
    };
    Ok(read_collection(txn, &shadow.db, base)?.is_some_and(|parent| {
        parent.vector.is_some() && parent.vector_changed.is_none_or(|changed| changed.hlc > floor)
    }))
}

/// The finite drop floor covering `shadow`, if any drop has covered the shadow, its parent, or its
/// database. Returns `None` when no drop floor exists.
fn shadow_drop_floor_in_txn(
    txn: &crate::engine::WriteTxn<'_>,
    parent: &CollectionMeta,
    shadow: &CollectionMeta,
) -> Result<Option<Stamp>> {
    let own_drop = crate::ended_marks::ended_at(txn, shadow.id)?;
    let parent_drop = crate::ended_marks::ended_at(txn, parent.id)?;
    let db_drop = crate::ended_marks::ended_at(txn, kimmy_core::database_drop_id(&parent.db))?;
    let floor = [
        own_drop.map(|s| s.hlc),
        parent_drop.map(|s| s.hlc),
        db_drop.map(|s| s.hlc),
        shadow.floor_in_force(),
        parent.floor_in_force(),
    ]
    .into_iter()
    .flatten()
    .max();
    let Some(floor) = floor else {
        return Ok(None);
    };
    let stamp =
        [own_drop, parent_drop, db_drop].into_iter().flatten().find(|s| s.hlc == floor).unwrap_or(
            Stamp::new(floor, kimmy_core::NodeId::from_bytes([0; 16]), kimmy_core::Epoch::ZERO),
        );
    Ok(Some(stamp))
}

/// Maximum full-shadow restarts allowed when concurrent writes land during a multi-chunk shadow
/// walk or Rule 2 recheck. When capped, the durable walk/sweep marker remains on disk for a later
/// pass instead of burying or livelocking.
const MAX_SHADOW_WALK_RESTARTS: usize = 3;

/// Cause for burying a vector shadow under an existing floor: when `shadow_id` already has a
/// record in `DROP_FACTS` or `ENDED_MARKS`, `Cause::Register` leaves marks untouched; otherwise
/// `Cause::Parent` writes a non-fact `by_parent` mark so `owed_purges()` still discovers any
/// unpurged rows after a restart without adding a synthetic `DROP_FACTS` row.
fn shadow_retire_cause_in_txn(
    txn: &crate::engine::WriteTxn<'_>,
    shadow_id: CollectionId,
) -> Result<crate::ended_marks::Cause> {
    Ok(if crate::ended_marks::ended_at(txn, shadow_id)?.is_some() {
        crate::ended_marks::Cause::Register
    } else {
        crate::ended_marks::Cause::Parent
    })
}

/// Whether the snapshot page carrying a drop holds the collection itself and/or its vector shadow
/// in place above the drop, so pre-floor rows are swept in place without burying a life the page
/// carries.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct PageHold {
    pub self_kept: bool,
    pub shadow_kept: bool,
}

impl PageHold {
    pub(crate) const fn none() -> Self {
        Self { self_kept: false, shadow_kept: false }
    }

    pub(crate) const fn self_only(kept: bool) -> Self {
        Self { self_kept: kept, shadow_kept: false }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SweepMode {
    Normal { hold: PageHold },
    RecheckShadow,
}

/// Outcome of checking whether a vector shadow should be retired when its parent disables vectors
/// without `drop_vectors`.
pub(crate) enum ShadowDisableOutcome {
    /// No drop floor covers the shadow, or Rule 2 holds in O(1).
    Keep,
    /// The shadow held nothing above its drop floor and was buried in the same transaction.
    Buried(crate::engine::Burial),
    /// `LIVE_DIGESTS` could not rule out post-floor rows; run a bounded Rule 2 recheck after commit.
    Recheck(Stamp),
}

/// The four clauses of Rule 2 for whether a vector shadow stands at `floor`.
///
/// Member-local removal records (`VECTOR_REMOVALS`) and the collected-empty-sets key
/// (`META_EMPTY_SETS_COLLECTED_THROUGH`) are never read here.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ShadowStandingFacts {
    /// Clause 1: the parent holds a vector configuration above the floor.
    pub parent_config_above: bool,
    /// Clause 2: the shadow holds a non-empty chunk made from a version above the floor.
    pub chunk_above: bool,
    /// Clause 3: the shadow holds a delete fact (a chunk tombstone or an empty set) above the floor.
    pub delete_fact_above: bool,
    /// Clause 4: the shadow holds a definition of its own (ordinary index or index tombstone) above the floor.
    pub own_definition_above: bool,
}

/// Rule 2: the single predicate deciding whether a vector shadow stands.
pub(crate) fn shadow_stands(facts: ShadowStandingFacts) -> bool {
    facts.parent_config_above
        || facts.chunk_above
        || facts.delete_fact_above
        || facts.own_definition_above
}

/// The time up to which `shadow`'s own facts say it owes a sweep: its drop record, or the sweep its row records.
fn what_a_shadow_owes(
    txn: &crate::engine::WriteTxn<'_>,
    shadow: &CollectionMeta,
) -> Result<Option<Hlc>> {
    let record = crate::ended_marks::drops_floor_at(txn, shadow.id)?;
    Ok(record.max(shadow.sweep_owed.map(|owed| owed.hlc)))
}

/// The arrival position the next entry appended to this node's log will take.
pub(crate) fn next_arrival_in(txn: &redb::WriteTransaction) -> Result<u64> {
    let arrival = txn.open_table(tables::OPLOG_ARRIVAL)?;
    crate::arrival_high_water::next_position(
        arrival.last()?.map(|(seq, _)| seq.value()),
        &txn.open_table(tables::META)?,
    )
}

/// What a replicated collection drop did to the collection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Dropped {
    /// Buried (`true`), or nothing of the drop's to bury (`false`).
    Buried(bool),
    /// Writes stamped after the drop stand: the life was re-dated and swept.
    Kept,
}

/// Move a life that a drop met writes after to just above the drop, recording
/// that it was re-dated for the sweep and tokenless stream start.
fn redate(meta: &mut CollectionMeta, dropped: Hlc) {
    meta.created = dropped.successor();
    meta.redated = Some(crate::meta::Redated {
        created: meta.created,
        first_arrival: None,
        arrivals_from: None,
    });
}

/// What keeps a life through a drop (see [`Engine::what_is_stamped_after`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kept {
    /// Nothing is stamped above the drop: the life is buried.
    Nothing,
    /// A fact (a definition, a record, a delete, an index's tombstone) is above the drop: the remains of the life are kept, re-dated.
    Fact,
    /// The options row's `at` is above the drop: a creation of the name stands above it, and the life is that creation's, dated by it.
    Creation(Hlc),
}

/// Whether a tombstone of one of the indexes of `id` is stamped above `dropped`: read through the writer's transaction.
fn index_tombstone_above(
    txn: &crate::engine::WriteTxn<'_>,
    id: CollectionId,
    dropped: Hlc,
) -> Result<bool> {
    let tombstones = txn.open_table(tables::INDEXES_DROPPED)?;
    for row in tombstones.range((id.0, 0u32)..=(id.0, u32::MAX))? {
        let (_, value) = row?;
        if codec::decode_oplog_key(value.value())?.hlc > dropped {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether a definition of `standing` is stamped after `dropped`: an index, or
/// a vector configuration. One with no stamp counts as not after, the rule the
/// sweep applies to it.
fn holds_a_definition_stamped_after(standing: &CollectionMeta, dropped: Hlc) -> bool {
    standing.indexes.iter().any(|index| index.created.is_some_and(|c| c.hlc > dropped))
        || standing.vector_changed.is_some_and(|changed| changed.hlc > dropped)
        || standing.validator_changed.is_some_and(|changed| changed.hlc > dropped)
        || standing.summary_changed.is_some_and(|changed| changed.hlc > dropped)
}

/// The collection `db.name` as `txn` sees it.
fn read_collection(
    txn: &redb::WriteTransaction,
    db: &str,
    name: &str,
) -> Result<Option<CollectionMeta>> {
    let collections = txn.open_table(tables::COLLECTIONS)?;
    match collections.get((db, name))? {
        Some(value) => Ok(Some(serde_json::from_slice(value.value())?)),
        None => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use bson::doc;
    use kimmy_core::Epoch;
    use kimmy_core::{DocId, Hlc, NodeId, Stamp};

    use super::*;
    use crate::live_count::test_support::assert_counts_exact;
    use crate::{Engine, WalkScope};

    const BATCH: usize = 1_024;

    fn engine() -> (Engine, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
    }

    fn pull(into: &Engine, from: &Engine) {
        let mine = into.version_vector().unwrap();
        let theirs = from.version_vector().unwrap();
        if let Some(start) = mine.behind(&theirs) {
            let entries =
                from.entries_for_peer(start, BATCH, WalkScope::Background).unwrap().entries;
            into.apply_batch(&entries).unwrap();
        }
    }

    fn sync(a: &Engine, b: &Engine) {
        pull(a, b);
        pull(b, a);
    }

    fn quiesce(engines: &[&Engine]) {
        for _ in 0..4 {
            for (i, x) in engines.iter().enumerate() {
                for y in &engines[i + 1..] {
                    sync(x, y);
                }
            }
            for e in engines {
                e.finish_purges_now().unwrap();
            }
        }
    }

    fn docs_of(e: &Engine, db: &str, name: &str, ids: &[i64]) -> Vec<i64> {
        let coll = e.get_collection(db, name).unwrap();
        ids.iter().copied().filter(|n| e.get(&coll, &DocId::Int64(*n)).unwrap().is_some()).collect()
    }

    /// A creates and drops; B, which knew nothing, creates the name afterwards.
    /// Entries arrive in stamp order, so A's document reaches B before A's
    /// drop does. The drop is aimed at a life that was over here (it predates
    /// B's creation) and is ignored: and the document of the life before stays
    /// in B's.
    fn the_race() -> (Engine, Engine, tempfile::TempDir, tempfile::TempDir) {
        let (a, da) = engine();
        let (b, db) = engine();
        let on_a = a.create_collection("shop", "orders").unwrap();
        a.insert(&on_a, doc! { "_id": 1i64, "from": "a" }).unwrap();
        assert!(a.drop_collection("shop", "orders").unwrap());
        a.finish_purges_now().unwrap();
        let on_b = b.create_collection("shop", "orders").unwrap();
        assert!(on_b.created > on_a.created, "premise: B's creation is the later");
        b.insert(&on_b, doc! { "_id": 2i64, "from": "b" }).unwrap();
        (a, b, da, db)
    }

    /// The reproducer of the finding: both members end with the same documents,
    /// and B's floor stands at A's drop, which is also what says the sweep was
    /// done.
    #[test]
    fn a_drop_that_reaches_a_newer_life_removes_what_that_life_took_in_of_the_one_before() {
        let (a, b, _da, _db) = the_race();
        quiesce(&[&a, &b]);
        assert_eq!(docs_of(&a, "shop", "orders", &[1, 2]), vec![2]);
        assert_eq!(docs_of(&b, "shop", "orders", &[1, 2]), vec![2], "the straggler is gone");
        for e in [&a, &b] {
            assert_eq!(e.count_by_id(CollectionId::derive("shop", "orders")).unwrap(), Some(1));
            assert_counts_exact(e, "a late drop");
        }
        let dropped = *b
            .collection_tombstones()
            .unwrap()
            .get(&CollectionId::derive("shop", "orders"))
            .unwrap();
        let floor = b.get_collection("shop", "orders").unwrap().incarnation_floor;
        assert_eq!(floor, Some(dropped), "the floor is taken up to the drop");
    }

    use kimmy_core::CollectionId;

    /// Nothing is swept for a life the drop did not end: a document of the
    /// newer life stays, and so does one that arrives after, and a second
    /// delivery of the drop finds nothing owed.
    #[test]
    fn the_sweep_keeps_what_the_newer_life_wrote_and_is_done_once() {
        let (a, b, _da, _db) = the_race();
        quiesce(&[&a, &b]);
        let on_b = b.get_collection("shop", "orders").unwrap();
        b.insert(&on_b, doc! { "_id": 5i64 }).unwrap();
        quiesce(&[&a, &b]);
        assert_eq!(docs_of(&a, "shop", "orders", &[1, 2, 5]), vec![2, 5]);
        assert_eq!(docs_of(&b, "shop", "orders", &[1, 2, 5]), vec![2, 5]);
        let id = CollectionId::derive("shop", "orders");
        let dropped = *b.collection_tombstones().unwrap().get(&id).unwrap();
        let dropped = Stamp::new(dropped, a.node_id(), a.epoch());
        assert!(!owes_a_sweep(&b.get_collection("shop", "orders").unwrap(), dropped.hlc));
        assert_eq!(
            b.sweep_late_drop("shop", "orders", dropped).unwrap(),
            0,
            "nothing is owed twice"
        );
    }

    /// A member D that still holds the old life writes Z after the drop's stamp,
    /// then receives the drop. The drop removes what is stamped at or before it
    /// and keeps Z (ADR-231, extended): D keeps its collection, re-dated to just
    /// after the drop, with Z; and A and B, whose lives are newer, keep Z too.
    /// Everyone ends with {2, 3}; document 1 is gone from all three.
    #[test]
    fn a_drop_keeps_the_write_stamped_after_it_on_the_member_that_took_it() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let (d, _dd) = engine();
        let on_a = a.create_collection("shop", "orders").unwrap();
        a.insert(&on_a, doc! { "_id": 1i64 }).unwrap();
        sync(&a, &d);
        assert!(a.drop_collection("shop", "orders").unwrap());
        a.finish_purges_now().unwrap();
        let on_d = d.get_collection("shop", "orders").unwrap();
        d.insert(&on_d, doc! { "_id": 3i64 }).unwrap();
        let on_b = b.create_collection("shop", "orders").unwrap();
        b.insert(&on_b, doc! { "_id": 2i64 }).unwrap();
        quiesce(&[&a, &b, &d]);
        for (who, e) in [("a", &a), ("b", &b), ("d", &d)] {
            assert_eq!(docs_of(e, "shop", "orders", &[1, 2, 3]), vec![2, 3], "{who}");
            assert_counts_exact(e, who);
        }
    }

    /// Nobody recreated the name: D keeps document 3 in a collection the drop
    /// removed on A, re-dated above the drop and floored at it. A has no
    /// collection to put the write in, but it keeps the name's row, and the
    /// write is stamped above its floor: it makes the collection again on A, dated
    /// just above the drop with the same marker, holding the write alone (before,
    /// the write waited on A as history until the existence repair brought
    /// the collection back).
    #[test]
    fn a_drop_that_meets_a_later_write_keeps_the_collection_re_dated_above_the_drop() {
        let (a, _da) = engine();
        let (d, _dd) = engine();
        let on_a = a.create_collection("shop", "orders").unwrap();
        a.insert(&on_a, doc! { "_id": 1i64 }).unwrap();
        sync(&a, &d);
        assert!(a.drop_collection("shop", "orders").unwrap());
        a.finish_purges_now().unwrap();
        let on_d = d.get_collection("shop", "orders").unwrap();
        d.insert(&on_d, doc! { "_id": 3i64 }).unwrap();
        quiesce(&[&a, &d]);
        let dropped = a.collection_dropped_at(on_a.id).unwrap().unwrap();
        let kept = d.get_collection("shop", "orders").unwrap();
        assert_eq!(docs_of(&d, "shop", "orders", &[1, 3]), vec![3]);
        assert!(kept.created > dropped.hlc, "re-dated above the drop: {:?}", kept.created);
        assert_eq!(kept.incarnation_floor, Some(dropped.hlc));
        let on_a_now = a.get_collection("shop", "orders").expect("the write made it again on A");
        assert_eq!(docs_of(&a, "shop", "orders", &[1, 3]), vec![3], "with the write alone");
        assert_eq!(on_a_now.created, kept.created, "A and D hold the one life");
        assert!(on_a_now.is_redated(), "the remains of the life the drop ended");
    }

    /// A replicated drop that meets nothing stamped after it buries the
    /// collection and purges it as it always did: no collection, no rows, no
    /// floor, counts exact.
    #[test]
    fn a_replicated_drop_that_meets_nothing_later_buries_as_before() {
        let (a, _da) = engine();
        let (d, _dd) = engine();
        let on_a = a.create_collection("shop", "orders").unwrap();
        a.insert(&on_a, doc! { "_id": 1i64 }).unwrap();
        sync(&a, &d);
        assert!(a.drop_collection("shop", "orders").unwrap());
        quiesce(&[&a, &d]);
        assert!(d.get_collection("shop", "orders").is_err());
        assert_eq!(d.rows_under(on_a.id).unwrap(), 0);
        assert_counts_exact(&d, "a buried collection");
    }

    /// A database drop keeps a write stamped after it as a collection's drop does
    /// (ADR-236, amending ADR-229's "writes and all"): the life is re-dated above
    /// the drop of it the dropper minted, the write stands, what was written
    /// before is gone, and the counts are exact. A collection with nothing after
    /// the drop is buried as before.
    #[test]
    fn a_database_drop_keeps_a_collection_holding_a_later_write() {
        let (a, _da) = engine();
        let (d, _dd) = engine();
        let on_a = a.create_collection("shop", "orders").unwrap();
        a.insert(&on_a, doc! { "_id": 1i64 }).unwrap();
        a.create_collection("shop", "items").unwrap();
        sync(&a, &d);
        a.drop_database("shop").unwrap();
        a.finish_purges_now().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        let on_d = d.get_collection("shop", "orders").unwrap();
        d.insert(&on_d, doc! { "_id": 3i64 }).unwrap();
        quiesce(&[&a, &d]);
        let kept = d.get_collection("shop", "orders").expect("kept with the later write");
        let dropped = a.collection_dropped_at(on_a.id).unwrap().unwrap();
        assert!(kept.is_redated() && kept.created > dropped.hlc, "{kept:?}");
        assert_eq!(docs_of(&d, "shop", "orders", &[1, 3]), vec![3]);
        assert!(d.get_collection("shop", "items").is_err(), "nothing after: buried");
        assert_counts_exact(&d, "a database drop");
    }

    /// The same by a whole-database snapshot page, which carries the database's
    /// drop and the collection tombstones the dropper wrote: both keep the later
    /// write, as the entry route does.
    #[test]
    fn a_whole_database_page_keeps_a_collection_holding_a_later_write() {
        let (a, _da) = engine();
        let (d, _dd) = engine();
        let on_a = a.create_collection("shop", "orders").unwrap();
        a.insert(&on_a, doc! { "_id": 1i64 }).unwrap();
        a.create_collection("shop", "items").unwrap();
        sync(&a, &d);
        a.drop_database("shop").unwrap();
        a.finish_purges_now().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        let on_d = d.get_collection("shop", "orders").unwrap();
        d.insert(&on_d, doc! { "_id": 3i64 }).unwrap();
        let page = a.snapshot_page(None, None).unwrap();
        assert!(
            page.dropped_collections
                .iter()
                .any(|(id, _)| *id == kimmy_core::database_drop_id("shop")),
            "premise: the page carries the database's drop fact"
        );
        d.apply_snapshot_page(a.node_id(), &mut crate::SnapshotProgress::whole_database(), &page)
            .unwrap();
        d.finish_purges_now().unwrap();
        assert_eq!(docs_of(&d, "shop", "orders", &[1, 3]), vec![3], "kept, by page");
        assert!(d.get_collection("shop", "items").is_err());
        assert_counts_exact(&d, "a database drop by page");
    }

    /// The scoped route with the database's tombstone held: the collection's own
    /// drop, which the dropper minted above the database's stamp, keeps the later
    /// write too.
    #[test]
    fn a_scoped_page_at_the_databases_own_stamp_keeps_a_collection_holding_a_later_write() {
        let (a, _da) = engine();
        let (d, _dd) = engine();
        let on_a = a.create_collection("shop", "orders").unwrap();
        a.insert(&on_a, doc! { "_id": 1i64 }).unwrap();
        a.create_collection("shop", "items").unwrap();
        sync(&a, &d);
        a.drop_database("shop").unwrap();
        a.finish_purges_now().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        let on_d = d.get_collection("shop", "orders").unwrap();
        d.insert(&on_d, doc! { "_id": 3i64 }).unwrap();
        // D learns of the database's drop first (its tombstone), then the scoped
        // repair of `orders` carries the collection's tombstone at the same stamp.
        let db_drop = a.database_dropped_at("shop").unwrap().unwrap();
        d.record_database_tombstone_for_test(kimmy_core::database_drop_id("shop"), db_drop)
            .unwrap();
        let page = a.snapshot_page(None, Some(on_a.id)).unwrap();
        assert!(page.dropped.is_some_and(|at| at >= db_drop), "premise: the page carries the drop");
        d.apply_snapshot_page(
            a.node_id(),
            &mut crate::SnapshotProgress::of_collection(on_a.id),
            &page,
        )
        .unwrap();
        d.finish_purges_now().unwrap();
        assert_eq!(docs_of(&d, "shop", "orders", &[1, 3]), vec![3], "kept, by a scoped page");
        // And the database's own sweep, which the tombstone held asks for, keeps it.
        d.bury_under_database_tombstones().unwrap();
        assert_eq!(docs_of(&d, "shop", "orders", &[1, 3]), vec![3], "and by the sweep");
    }

    /// D-3, the other side: the scoped repair of a collection the sender dropped
    /// by a drop of its own, in a database that stands, keeps what the receiver
    /// wrote after it, as the entry route does.
    #[test]
    fn a_scoped_page_of_an_explicit_collection_drop_keeps_a_later_write() {
        let (a, _da) = engine();
        let (d, _dd) = engine();
        let on_a = a.create_collection("shop", "orders").unwrap();
        a.insert(&on_a, doc! { "_id": 1i64 }).unwrap();
        sync(&a, &d);
        assert!(a.drop_collection("shop", "orders").unwrap());
        a.finish_purges_now().unwrap();
        let on_d = d.get_collection("shop", "orders").unwrap();
        d.insert(&on_d, doc! { "_id": 3i64 }).unwrap();
        let page = a.snapshot_page(None, Some(on_a.id)).unwrap();
        assert!(page.dropped.is_some(), "premise: the page carries the drop");
        d.apply_snapshot_page(
            a.node_id(),
            &mut crate::SnapshotProgress::of_collection(on_a.id),
            &page,
        )
        .unwrap();
        assert_eq!(docs_of(&d, "shop", "orders", &[1, 3]), vec![3]);
        assert_counts_exact(&d, "a scoped page that kept");
    }

    /// A stop between two chunks of the survivors path leaves the collection
    /// re-dated by the first commit, its floor not taken, and the start's
    /// reconcile finishes it (D-1).
    #[test]
    fn the_survivors_path_stops_between_chunks_and_the_drop_applied_again_finishes() {
        let n = SWEEP_CHUNK * 2 + 17;
        let (b, _dir, id, dropped) = a_store_holding_stragglers(n, 0);
        // The collection holds a record stamped after the drop, and its life
        // began before it: the life the drop is aimed at.
        let mut meta = b.get_collection("shop", "orders").unwrap();
        meta.created = Hlc::new(dropped.hlc.wall_ms - 100, 0);
        {
            let txn = b.begin_write(WriterHolder::Ddl).unwrap();
            Engine::put_collection_meta(&txn, &meta).unwrap();
            txn.commit().unwrap();
        }
        // The fixture's drop is stamped below the collection's real creation, and the life's `created` was moved below it by hand: the options
        // row, which rises and never falls, still holds the real creation above the drop, and the keep test (P8a) would read it as the
        // creation's life. The row follows the life the test says it is.
        crate::register::lower_the_options_row_for_test(&b, id, meta.created);
        let later = Stamp::new(Hlc::new(dropped.hlc.wall_ms + 5, 0), dropped.node, dropped.epoch);
        {
            let key = crate::docs::doc_key(&DocId::Int64(1_000_000)).unwrap();
            let body = bson::serialize_to_vec(&doc! { "_id": 1_000_000i64 }).unwrap();
            let txn = b.begin_write(WriterHolder::Replication).unwrap();
            let mut docs = txn.open_table(tables::DOCS).unwrap();
            crate::live_count::put_record(
                &txn,
                &mut docs,
                id.0,
                &key,
                &codec::encode_doc_record(&kimmy_core::DocRecord::live(later, body)),
            )
            .unwrap();
            drop(docs);
            txn.commit().unwrap();
        }
        let asked = std::cell::Cell::new(0);
        let one_chunk = || {
            asked.set(asked.get() + 1);
            if asked.get() > 1 {
                Err(crate::StorageError::Stopping(crate::StopReason::Shutdown))
            } else {
                Ok(())
            }
        };
        assert!(matches!(
            b.drop_keeping_later_writes(
                "shop",
                "orders",
                dropped,
                &one_chunk,
                crate::database_tombstone::Notify::Each
            ),
            Err(crate::StorageError::Stopping(_))
        ));
        // D-1: re-dated by the first commit, so the sweep is owed and a start
        // finds it; the floor, which says it is done, is not taken yet.
        let standing = b.get_collection("shop", "orders").unwrap();
        assert!(standing.created > dropped.hlc, "re-dated by the first commit");
        assert!(standing.is_redated());
        assert_eq!(standing.incarnation_floor, None);
        assert!(owes_a_sweep(&standing, dropped.hlc));
        assert_eq!(b.collection_dropped_at(id).unwrap(), Some(dropped));
        assert_eq!(b.count_by_id(id).unwrap(), Some((n - SWEEP_CHUNK + 1) as u64));

        assert!(b.reconcile_late_drops().unwrap() > 0, "the start finds it owed");
        let standing = b.get_collection("shop", "orders").unwrap();
        assert!(standing.created > dropped.hlc);
        assert_eq!(standing.incarnation_floor, Some(dropped.hlc));
        assert_eq!(b.count_by_id(id).unwrap(), Some(1));
        assert_counts_exact(&b, "the survivors path");
    }

    /// A second drop over a life already re-dated keeps the first `from`: it is
    /// Each re-date advances `created` to the drop's successor and binds the marker to it.
    #[test]
    fn a_second_re_date_moves_the_marker_to_the_new_created() {
        let mut meta = CollectionMeta::new(
            CollectionId::derive("shop", "orders"),
            "shop",
            "orders",
            Hlc::new(10, 0),
            None,
        );
        redate(&mut meta, Hlc::new(100, 0));
        assert_eq!(meta.created, Hlc::new(100, 0).successor());
        assert!(meta.is_redated());
        redate(&mut meta, Hlc::new(200, 0));
        assert_eq!(meta.created, Hlc::new(200, 0).successor());
        assert!(meta.is_redated());
        meta.created = Hlc::new(300, 0);
        assert!(!meta.is_redated(), "a new life clears the marker");
        redate(&mut meta, Hlc::new(400, 0));
        assert_eq!(meta.created, Hlc::new(400, 0).successor());
        assert!(meta.is_redated());
    }

    /// The rule's two clauses: a life owes a sweep only when it began after the
    /// drop and its floor is below it.
    #[test]
    fn a_life_owes_a_sweep_only_if_it_began_after_the_drop_and_its_floor_is_below_it() {
        let meta = |created: u64, floor: Option<u64>| {
            let mut meta = CollectionMeta::new(
                CollectionId::derive("shop", "orders"),
                "shop",
                "orders",
                Hlc::new(created, 0),
                floor.map(|f| Hlc::new(f, 0)),
            );
            meta.incarnation_floor = floor.map(|f| Hlc::new(f, 0));
            meta
        };
        let drop_at = Hlc::new(100, 0);
        assert!(owes_a_sweep(&meta(200, None), drop_at), "newer, no floor");
        assert!(owes_a_sweep(&meta(200, Some(50)), drop_at), "newer, floor below");
        assert!(!owes_a_sweep(&meta(200, Some(100)), drop_at), "floor at the drop: done");
        assert!(!owes_a_sweep(&meta(200, Some(150)), drop_at), "floor above the drop");
        assert!(!owes_a_sweep(&meta(100, None), drop_at), "created at the drop is not newer");
        assert!(!owes_a_sweep(&meta(50, None), drop_at), "older: the drop is aimed at it");
    }

    /// The vector shadow of a collection is swept with it.
    #[test]
    fn the_vector_shadow_is_swept_with_its_collection() {
        let (b, _db) = engine();
        let parent = b.create_collection("shop", "orders").unwrap();
        b.configure_vectors(
            "shop",
            "orders",
            kimmy_core::VectorConfig {
                fields: vec!["text".into()],
                provider: kimmy_core::ProviderConfig::Byo {},
                dim: 4,
                metric: Default::default(),
                document_prefix: None,
                query_prefix: None,
                chunk: Default::default(),
            },
        )
        .unwrap();
        let shadow =
            b.get_collection("shop", &kimmy_core::vector_meta::shadow_name("orders")).unwrap();
        let node = NodeId::from_bytes([7; 16]);
        let dropped = Stamp::new(Hlc::new(parent.created.wall_ms - 10, 0), node, Epoch::ZERO);
        let straggler = Stamp::new(Hlc::new(parent.created.wall_ms - 20, 0), node, Epoch::ZERO);
        {
            let key = crate::docs::doc_key(&DocId::Int64(1)).unwrap();
            let body = bson::serialize_to_vec(&doc! { "_id": 1i64 }).unwrap();
            let txn = b.begin_write(WriterHolder::Replication).unwrap();
            let mut docs = txn.open_table(tables::DOCS).unwrap();
            crate::live_count::put_record(
                &txn,
                &mut docs,
                shadow.id.0,
                &key,
                &codec::encode_doc_record(&kimmy_core::DocRecord::live(straggler, body)),
            )
            .unwrap();
            drop(docs);
            txn.commit().unwrap();
        }
        assert_eq!(b.count_by_id(shadow.id).unwrap(), Some(1), "premise");
        let generation = b.vector_generation(shadow.id);
        b.sweep_after_an_ignored_drop(&parent, dropped).unwrap();
        assert!(b.vector_generation(shadow.id) > generation, "the vector index was not told");
        assert_eq!(b.count_by_id(shadow.id).unwrap(), Some(0));
        for name in ["orders", shadow.name.as_str()] {
            assert_eq!(
                b.get_collection("shop", name).unwrap().incarnation_floor,
                Some(dropped.hlc),
                "{name}"
            );
        }
        assert_counts_exact(&b, "a shadow swept");
    }

    /// A database drop that reaches a survivor by the database's tombstone alone
    /// (no drop entry for the collection ever comes: the dropper never held it):
    /// the sweep of survivors removes what it took in of the life before.
    #[test]
    fn a_database_tombstone_alone_removes_what_a_survivor_took_in_of_the_life_before() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let (c, _dc) = engine();
        // C holds a life of `shop.orders` that A never receives.
        let on_c = c.create_collection("shop", "orders").unwrap();
        c.insert(&on_c, doc! { "_id": 9i64, "from": "c" }).unwrap();
        // A drops the database (it holds another collection of it).
        a.create_collection("shop", "items").unwrap();
        a.drop_database("shop").unwrap();
        a.finish_purges_now().unwrap();
        let on_b = b.create_collection("shop", "orders").unwrap();
        b.insert(&on_b, doc! { "_id": 2i64, "from": "b" }).unwrap();
        // C's life reaches B before the drop does.
        pull(&b, &c);
        assert_eq!(docs_of(&b, "shop", "orders", &[2, 9]), vec![2, 9], "premise");
        pull(&b, &a);
        b.finish_purges_now().unwrap();
        assert_eq!(docs_of(&b, "shop", "orders", &[2, 9]), vec![2], "the survivor lost document 9");
        assert_counts_exact(&b, "a survivor swept");
    }

    /// A database drop: a collection created after it stands, and what it took
    /// in of the life before, before it learned of the drop, goes.
    #[test]
    fn a_database_drop_removes_what_a_survivor_took_in_of_the_life_before() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let on_a = a.create_collection("shop", "orders").unwrap();
        a.insert(&on_a, doc! { "_id": 1i64, "from": "a" }).unwrap();
        a.drop_database("shop").unwrap();
        a.finish_purges_now().unwrap();
        let on_b = b.create_collection("shop", "orders").unwrap();
        b.insert(&on_b, doc! { "_id": 2i64, "from": "b" }).unwrap();
        quiesce(&[&a, &b]);
        assert_eq!(docs_of(&b, "shop", "orders", &[1, 2]), vec![2], "the survivor keeps its own");
        assert_eq!(docs_of(&a, "shop", "orders", &[1, 2]), vec![2]);
        assert_counts_exact(&b, "a database drop that reached a survivor late");
    }

    /// A store left with the stragglers (a drop applied before the sweep
    /// existed) is healed by the reconcile, once.
    #[test]
    fn the_reconcile_heals_a_store_built_with_the_bug() {
        let (b, _db) = engine();
        let id = CollectionId::derive("shop", "orders");
        let on_b = b.create_collection("shop", "orders").unwrap();
        b.insert(&on_b, doc! { "_id": 2i64 }).unwrap();
        // What the old rule left: a document of the life before, below a drop
        // this member holds, in a life created after it, and no floor.
        let node = NodeId::from_bytes([7; 16]);
        let dropped = Stamp::new(Hlc::new(on_b.created.wall_ms - 10, 0), node, Epoch::ZERO);
        let straggler = Stamp::new(Hlc::new(on_b.created.wall_ms - 20, 0), node, Epoch::ZERO);
        {
            let key = crate::docs::doc_key(&DocId::Int64(1)).unwrap();
            let body = bson::serialize_to_vec(&doc! { "_id": 1i64 }).unwrap();
            let record = kimmy_core::DocRecord::live(straggler, body);
            let txn = b.begin_write(WriterHolder::Replication).unwrap();
            let mut docs = txn.open_table(tables::DOCS).unwrap();
            crate::live_count::put_record(
                &txn,
                &mut docs,
                id.0,
                &key,
                &codec::encode_doc_record(&record),
            )
            .unwrap();
            drop(docs);
            txn.commit().unwrap();
        }
        b.record_collection_drop(id, dropped).unwrap();
        assert_eq!(docs_of(&b, "shop", "orders", &[1, 2]), vec![1, 2], "premise");
        assert!(owes_a_sweep(&b.get_collection("shop", "orders").unwrap(), dropped.hlc));

        assert_eq!(b.reconcile_late_drops().unwrap(), 1);
        assert_eq!(docs_of(&b, "shop", "orders", &[1, 2]), vec![2]);
        assert_eq!(
            b.get_collection("shop", "orders").unwrap().incarnation_floor,
            Some(dropped.hlc)
        );
        assert_counts_exact(&b, "the reconcile");
        assert_eq!(b.reconcile_late_drops().unwrap(), 0, "the floor says it was done");
    }

    /// Raw stragglers: live records of `count` documents stamped before a drop
    /// that this member holds, in a life created after it, with no floor.
    fn a_store_holding_stragglers(
        count: usize,
        pad: usize,
    ) -> (Engine, tempfile::TempDir, CollectionId, Stamp) {
        let (b, dir) = engine();
        let id = CollectionId::derive("shop", "orders");
        let on_b = b.create_collection("shop", "orders").unwrap();
        let node = NodeId::from_bytes([7; 16]);
        let dropped = Stamp::new(Hlc::new(on_b.created.wall_ms - 10, 0), node, Epoch::ZERO);
        let straggler = Stamp::new(Hlc::new(on_b.created.wall_ms - 20, 0), node, Epoch::ZERO);
        let padding = "x".repeat(pad);
        let txn = b.begin_write(WriterHolder::Replication).unwrap();
        let mut docs = txn.open_table(tables::DOCS).unwrap();
        for i in 0..count as i64 {
            let key = crate::docs::doc_key(&DocId::Int64(i)).unwrap();
            let body = bson::serialize_to_vec(&doc! { "_id": i, "pad": padding.as_str() }).unwrap();
            let record = kimmy_core::DocRecord::live(straggler, body);
            crate::live_count::put_record(
                &txn,
                &mut docs,
                id.0,
                &key,
                &codec::encode_doc_record(&record),
            )
            .unwrap();
        }
        drop(docs);
        txn.commit().unwrap();
        b.record_collection_drop(id, dropped).unwrap();
        assert_eq!(b.count_by_id(id).unwrap(), Some(count as u64), "premise");
        (b, dir, id, dropped)
    }

    /// A stop that lands between two chunks leaves exactly the chunks that
    /// committed, the floor unset, and the next call finishes: the chunk is the
    /// unit (a chunk size of a million, or a stop looked for before the first
    /// chunk only, would remove all of it or none).
    #[test]
    fn a_sweep_stops_between_chunks_and_the_next_call_finishes() {
        let n = SWEEP_CHUNK * 2 + 17;
        let (b, _dir, id, dropped) = a_store_holding_stragglers(n, 0);
        let asked = std::cell::Cell::new(0);
        let one_chunk = || {
            asked.set(asked.get() + 1);
            if asked.get() > 1 {
                Err(crate::StorageError::Stopping(crate::StopReason::Shutdown))
            } else {
                Ok(())
            }
        };
        assert!(matches!(
            b.sweep_late_drop_until("shop", "orders", dropped, &one_chunk),
            Err(crate::StorageError::Stopping(_))
        ));
        assert_eq!(
            b.count_by_id(id).unwrap(),
            Some((n - SWEEP_CHUNK) as u64),
            "exactly the one chunk that committed"
        );
        assert_eq!(b.get_collection("shop", "orders").unwrap().incarnation_floor, None);
        assert_counts_exact(&b, "a sweep stopped between chunks");

        assert_eq!(b.sweep_late_drop("shop", "orders", dropped).unwrap(), n - SWEEP_CHUNK);
        assert_eq!(b.count_by_id(id).unwrap(), Some(0));
        assert_eq!(
            b.get_collection("shop", "orders").unwrap().incarnation_floor,
            Some(dropped.hlc)
        );
        assert_counts_exact(&b, "a sweep across chunks");
    }

    /// A chunk is bounded by the bytes it examines as well as by its rows.
    #[test]
    fn a_chunk_is_bounded_by_bytes_too() {
        // Eleven records of a mebibyte: the chunk ends once it has examined
        // eight mebibytes, not after a thousand rows.
        let (b, _dir, id, dropped) = a_store_holding_stragglers(11, 1024 * 1024);
        let asked = std::cell::Cell::new(0);
        let one_chunk = || {
            asked.set(asked.get() + 1);
            if asked.get() > 1 {
                Err(crate::StorageError::Stopping(crate::StopReason::Shutdown))
            } else {
                Ok(())
            }
        };
        let _ = b.sweep_late_drop_until("shop", "orders", dropped, &one_chunk);
        let left = b.count_by_id(id).unwrap().unwrap();
        assert!(
            (1..=4).contains(&left),
            "the first chunk removed too much or too little: {left} left"
        );
        b.sweep_late_drop("shop", "orders", dropped).unwrap();
        assert_eq!(b.count_by_id(id).unwrap(), Some(0));
    }

    /// A SIGTERM at a start sets only the open's stop. It must end a sweep of
    /// one large collection between two chunks, not after the whole of it, and
    /// the next start finishes.
    #[test]
    fn a_stop_at_a_start_ends_the_sweep_of_one_large_collection_between_chunks() {
        let n = SWEEP_CHUNK * 3;
        let (b, _dir, id, _dropped) = a_store_holding_stragglers(n, 0);
        hooks::stop_the_open_after_chunks(1);
        let stopped = b.reconcile_late_drops();
        crate::open_progress::tests::THIS_THREAD_STOPS.with(|s| s.set(false));
        assert!(matches!(stopped, Err(crate::StorageError::Stopping(_))), "{stopped:?}");
        assert_eq!(
            b.count_by_id(id).unwrap(),
            Some((n - SWEEP_CHUNK) as u64),
            "one chunk, then the stop"
        );
        assert_eq!(b.get_collection("shop", "orders").unwrap().incarnation_floor, None);

        assert_eq!(b.reconcile_late_drops().unwrap(), n - SWEEP_CHUNK);
        assert_eq!(b.count_by_id(id).unwrap(), Some(0));
        assert_counts_exact(&b, "a sweep stopped at a start and finished at the next");
    }

    /// The index entries of a swept document go with it, and the document is no
    /// longer found through the index.
    #[test]
    fn a_swept_document_leaves_no_index_entry_behind() {
        let (b, _db) = engine();
        let on_b = b.create_collection("shop", "orders").unwrap();
        b.create_index(
            "shop",
            "orders",
            vec![kimmy_core::IndexField { path: "x".into(), descending: false }],
            false,
            Some("by_x".into()),
        )
        .unwrap();
        b.insert(&on_b, doc! { "_id": 2i64, "x": 6 }).unwrap();
        let id = CollectionId::derive("shop", "orders");
        let node = NodeId::from_bytes([7; 16]);
        let dropped = Stamp::new(Hlc::new(on_b.created.wall_ms - 10, 0), node, Epoch::ZERO);
        let straggler = Stamp::new(Hlc::new(on_b.created.wall_ms - 20, 0), node, Epoch::ZERO);
        let coll = b.get_collection("shop", "orders").unwrap();
        let entry = kimmy_core::OplogEntry {
            stamp: straggler,
            kind: kimmy_core::OpKind::Insert,
            collection: id,
            doc_id: Some(DocId::Int64(1)),
            body: Some(bson::serialize_to_vec(&doc! { "_id": 1i64, "x": 5 }).unwrap()),
            meta: None,
        };
        assert!(b.apply_remote(&coll, &entry).unwrap());
        let entries = |e: &Engine| {
            use redb::ReadableDatabase;
            let db = e.db();
            let txn = db.begin_read().unwrap();
            txn.open_table(tables::INDEX_ENTRIES).unwrap().iter().unwrap().count()
        };
        assert_eq!(entries(&b), 2, "premise: both documents are indexed");
        b.record_collection_drop(id, dropped).unwrap();
        assert_eq!(b.sweep_late_drop("shop", "orders", dropped).unwrap(), 1);
        assert_eq!(entries(&b), 1, "the swept document's index entry is gone");
        assert_eq!(docs_of(&b, "shop", "orders", &[1, 2]), vec![2]);
    }

    /// A record that does not decode does not fail the sweep, or the start:
    /// a body that does not decode is removed without index maintenance, and a
    /// header that does not decode is left where it is.
    #[test]
    fn a_record_that_does_not_decode_does_not_stop_the_sweep() {
        let (b, _dir, id, dropped) = a_store_holding_stragglers(3, 0);
        {
            let node = NodeId::from_bytes([7; 16]);
            let straggler = Stamp::new(Hlc::new(dropped.hlc.wall_ms - 10, 0), node, Epoch::ZERO);
            let txn = b.begin_write(WriterHolder::Replication).unwrap();
            let mut docs = txn.open_table(tables::DOCS).unwrap();
            // A live record whose body is not a document.
            let key = crate::docs::doc_key(&DocId::Int64(100)).unwrap();
            crate::live_count::put_record(
                &txn,
                &mut docs,
                id.0,
                &key,
                &codec::encode_doc_record(&kimmy_core::DocRecord::live(
                    straggler,
                    b"not a bson document".to_vec(),
                )),
            )
            .unwrap();
            // A row whose header is garbage.
            let key = crate::docs::doc_key(&DocId::Int64(101)).unwrap();
            drop(docs);
            // Written outside the counted path on purpose: a row that is not a
            // record at all.
            txn.open_table(tables::DOCS)
                .unwrap()
                .insert((id.0, key.as_slice()), b"x".as_slice())
                .unwrap();
            txn.commit().unwrap();
        }
        let removed = b.sweep_late_drop("shop", "orders", dropped).unwrap();
        assert_eq!(removed, 4, "three documents and the one whose body does not decode");
        assert_eq!(
            b.get_collection("shop", "orders").unwrap().incarnation_floor,
            Some(dropped.hlc),
            "the sweep finished"
        );
    }

    /// The definitions of the life before go with its documents: an index
    /// created in it, and a vector configuration changed in it, are not the
    /// newer life's.
    #[test]
    fn the_definitions_of_the_life_before_are_swept_with_its_documents() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let on_a = a.create_collection("shop", "orders").unwrap();
        a.create_index(
            "shop",
            "orders",
            vec![kimmy_core::IndexField { path: "from".into(), descending: false }],
            false,
            Some("by_from".into()),
        )
        .unwrap();
        a.configure_vectors(
            "shop",
            "orders",
            kimmy_core::VectorConfig {
                fields: vec!["text".into()],
                provider: kimmy_core::ProviderConfig::Byo {},
                dim: 4,
                metric: Default::default(),
                document_prefix: None,
                query_prefix: None,
                chunk: Default::default(),
            },
        )
        .unwrap();
        a.insert(&on_a, doc! { "_id": 1i64, "from": "a", "text": "t" }).unwrap();
        assert!(a.drop_collection("shop", "orders").unwrap());
        a.finish_purges_now().unwrap();
        let on_b = b.create_collection("shop", "orders").unwrap();
        b.insert(&on_b, doc! { "_id": 2i64, "from": "b" }).unwrap();
        quiesce(&[&a, &b]);
        let standing = b.get_collection("shop", "orders").unwrap();
        assert!(
            standing.indexes.is_empty(),
            "the life before's index survived: {:?}",
            standing.indexes
        );
        assert!(standing.vector.is_none(), "the life before's vector configuration survived");
        assert_eq!(docs_of(&b, "shop", "orders", &[1, 2]), vec![2]);
        let a_standing = a.get_collection("shop", "orders").unwrap();
        assert!(a_standing.indexes.is_empty() && a_standing.vector.is_none());
        // And an index of the newer life, made after the drop, stays.
        b.create_index(
            "shop",
            "orders",
            vec![kimmy_core::IndexField { path: "from".into(), descending: false }],
            false,
            Some("by_from".into()),
        )
        .unwrap();
        quiesce(&[&a, &b]);
        assert_eq!(b.get_collection("shop", "orders").unwrap().indexes.len(), 1);
        assert_eq!(a.get_collection("shop", "orders").unwrap().indexes.len(), 1);
    }

    /// The tie the floor exists for: a record stamped at the drop's own `Hlc`.
    #[test]
    fn a_record_stamped_at_the_drops_own_hlc_is_swept_and_one_after_it_is_kept() {
        let (b, _db) = engine();
        let id = CollectionId::derive("shop", "orders");
        let on_b = b.create_collection("shop", "orders").unwrap();
        let node = NodeId::from_bytes([7; 16]);
        let dropped = Stamp::new(Hlc::new(on_b.created.wall_ms - 10, 0), node, Epoch::ZERO);
        let put = |n: i64, stamp: Stamp| {
            let key = crate::docs::doc_key(&DocId::Int64(n)).unwrap();
            let body = bson::serialize_to_vec(&doc! { "_id": n }).unwrap();
            let txn = b.begin_write(WriterHolder::Replication).unwrap();
            let mut docs = txn.open_table(tables::DOCS).unwrap();
            crate::live_count::put_record(
                &txn,
                &mut docs,
                id.0,
                &key,
                &codec::encode_doc_record(&kimmy_core::DocRecord::live(stamp, body)),
            )
            .unwrap();
            drop(docs);
            txn.commit().unwrap();
        };
        put(1, Stamp::new(dropped.hlc, NodeId::from_bytes([9; 16]), Epoch::ZERO));
        put(2, Stamp::new(Hlc::new(dropped.hlc.wall_ms + 1, 0), node, Epoch::ZERO));
        b.record_collection_drop(id, dropped).unwrap();
        assert_eq!(b.sweep_late_drop("shop", "orders", dropped).unwrap(), 1);
        assert_eq!(docs_of(&b, "shop", "orders", &[1, 2]), vec![2]);
    }

    // -- #185 follow-ups: the exceptions, the boundary, the layers ---------------

    fn by_from() -> Vec<kimmy_core::IndexField> {
        vec![kimmy_core::IndexField { path: "from".into(), descending: false }]
    }

    fn byo_config() -> kimmy_core::VectorConfig {
        kimmy_core::VectorConfig {
            fields: vec!["text".into()],
            provider: kimmy_core::ProviderConfig::Byo {},
            dim: 4,
            metric: Default::default(),
            document_prefix: None,
            query_prefix: None,
            chunk: Default::default(),
        }
    }

    /// Rewrite the stored definition of `shop.orders` on `e`.
    fn edit_meta(e: &Engine, edit: impl FnOnce(&mut CollectionMeta)) {
        let mut meta = e.get_collection("shop", "orders").unwrap();
        edit(&mut meta);
        let txn = e.begin_write(WriterHolder::Ddl).unwrap();
        Engine::put_collection_meta(&txn, &meta).unwrap();
        txn.commit().unwrap();
    }

    /// A drops `shop.orders`; B makes the name afterwards. Returns B's id for the
    /// collection and A's drop.
    fn a_drop_and_a_later_life() -> (Engine, Engine, tempfile::TempDir, tempfile::TempDir, Stamp) {
        let (a, da) = engine();
        let (b, db) = engine();
        let on_a = a.create_collection("shop", "orders").unwrap();
        a.insert(&on_a, doc! { "_id": 1i64 }).unwrap();
        assert!(a.drop_collection("shop", "orders").unwrap());
        a.finish_purges_now().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        let on_b = b.create_collection("shop", "orders").unwrap();
        b.insert(&on_b, doc! { "_id": 2i64 }).unwrap();
        let dropped = a.collection_dropped_at(on_a.id).unwrap().unwrap();
        (a, b, da, db, dropped)
    }

    /// f-1. An index with no `created` stamp (one made before the stamp existed)
    /// cannot be told from the newer life's, and the sweep leaves it.
    #[test]
    fn an_index_with_no_created_stamp_is_left_by_the_sweep() {
        let (a, b, _da, _db, _dropped) = a_drop_and_a_later_life();
        b.create_index("shop", "orders", by_from(), false, Some("old_style".into())).unwrap();
        edit_meta(&b, |meta| meta.indexes[0].created = None);
        // Only B takes A's entries: nothing of B's reaches A and comes back to
        // teach the index a stamp before the drop arrives.
        pull(&b, &a);
        let standing = b.get_collection("shop", "orders").unwrap();
        assert_eq!(standing.indexes.len(), 1, "swept: {:?}", standing.indexes);
        assert_eq!(docs_of(&b, "shop", "orders", &[1, 2]), vec![2]);
    }

    /// f-1. The same for a vector configuration with no `vector_changed`.
    #[test]
    fn a_vector_configuration_with_no_vector_changed_is_left_by_the_sweep() {
        let (a, b, _da, _db, _dropped) = a_drop_and_a_later_life();
        b.configure_vectors("shop", "orders", byo_config()).unwrap();
        edit_meta(&b, |meta| meta.vector_changed = None);
        pull(&b, &a);
        let standing = b.get_collection("shop", "orders").unwrap();
        assert!(standing.vector.is_some(), "the unstamped configuration was turned off");
        assert_eq!(docs_of(&b, "shop", "orders", &[1, 2]), vec![2]);
    }

    /// f-1, as ADR-236 rules it. A definition tied at the drop (the same `Hlc`, from a
    /// node above the dropper's) is the drop's: the sweep selects it, and its drop is
    /// not declined, as the members that judge the same definition by their floor
    /// (`below_floor`, `Hlc`, not strict) refuse it. The index's tombstone is recorded at
    /// the index's own stamp, the one that sorts above the drop's. (It was declined and
    /// kept, so the sweeping member held an index every other member refused.)
    #[test]
    fn a_definition_tied_at_the_drop_is_swept_as_the_drops() {
        let (a, b, _da, _db, dropped) = a_drop_and_a_later_life();
        b.create_index("shop", "orders", by_from(), false, Some("tied".into())).unwrap();
        let above = Stamp::new(dropped.hlc, NodeId::from_bytes([0xff; 16]), Epoch::MAX);
        assert!(above > dropped, "premise: the tie sorts above the dropper's");
        edit_meta(&b, |meta| meta.indexes[0].created = Some(above));
        let id = b.get_collection("shop", "orders").unwrap().id;
        pull(&b, &a);
        let standing = b.get_collection("shop", "orders").unwrap();
        assert!(standing.indexes.is_empty(), "the tie was kept: {:?}", standing.indexes);
        assert_eq!(
            b.index_dropped_at(id, kimmy_core::IndexMeta::derive_id("tied")).unwrap(),
            Some(above),
            "the tie's drop is recorded at the index's own stamp"
        );
    }

    /// The same for a vector configuration changed in the drop's own `Hlc` by a node above
    /// the dropper's (ADR-236): the sweep selects it as the drop's and turns it off, though
    /// last-writer-wins would read the drop's stamp as older than the change. The change's
    /// stamp stays the one recorded, as the index's drop is recorded at the index's own.
    /// (It was turned off at the drop's stamp, which lost to the change: this member alone
    /// kept a configuration every other member refused by its floor.)
    #[test]
    fn a_vector_configuration_tied_at_the_drop_is_turned_off_as_the_drops() {
        let (a, b, _da, _db, dropped) = a_drop_and_a_later_life();
        b.configure_vectors("shop", "orders", byo_config()).unwrap();
        let above = Stamp::new(dropped.hlc, NodeId::from_bytes([0xff; 16]), Epoch::MAX);
        assert!(above > dropped, "premise: the tie sorts above the dropper's");
        edit_meta(&b, |meta| meta.vector_changed = Some(above));
        pull(&b, &a);
        let standing = b.get_collection("shop", "orders").unwrap();
        assert!(standing.vector.is_none(), "the tie was kept: {:?}", standing.vector);
        assert_eq!(standing.vector_changed, Some(above), "turned off at the change's own stamp");
        assert_eq!(standing.incarnation_floor, Some(dropped.hlc), "and the sweep finished");
    }

    /// A validator the old life brought (changed at or before the drop) is removed by the
    /// sweep, as its configuration of vectors is; one changed after the drop is the newer
    /// life's and stays (ADR-257).
    #[test]
    fn a_validator_of_the_life_before_is_swept_and_a_later_one_stays() {
        let validator = || kimmy_core::ValidatorSpec {
            schema: bson::doc! { "required": ["a"] },
            action: Default::default(),
            level: Default::default(),
        };
        let (a, b, _da, _db, dropped) = a_drop_and_a_later_life();
        b.set_validator("shop", "orders", Some(validator())).unwrap();
        let before = Stamp::new(
            Hlc::new(dropped.hlc.wall_ms - 1, 0),
            NodeId::from_bytes([1; 16]),
            Epoch::ZERO,
        );
        edit_meta(&b, |meta| meta.validator_changed = Some(before));
        pull(&b, &a);
        let standing = b.get_collection("shop", "orders").unwrap();
        assert!(standing.validator.is_none(), "the old life's validator was kept: {standing:?}");
        assert_eq!(standing.incarnation_floor, Some(dropped.hlc), "and the sweep finished");

        // A validator the newer life set after the drop is not the sweep's.
        let (a, b, _da, _db, _dropped) = a_drop_and_a_later_life();
        b.set_validator("shop", "orders", Some(validator())).unwrap();
        pull(&b, &a);
        assert_eq!(b.get_collection("shop", "orders").unwrap().validator, Some(validator()));
    }

    /// f-1. A newer life's index with the same derived id as the old one's (same
    /// name) survives, and the sweep does not even ask to drop it: no tombstone is
    /// recorded for it, so the outer filter is what holds and not only the guard
    /// inside the drop.
    #[test]
    fn a_newer_lifes_index_with_the_old_ones_derived_id_survives_untouched() {
        let (a, b, _da, _db, dropped) = a_drop_and_a_later_life();
        // The old life had `by_from` too, from A, stamped before its drop.
        let on_a_id = CollectionId::derive("shop", "orders");
        let old = kimmy_core::IndexCreate {
            db: "shop".into(),
            collection: "orders".into(),
            index: kimmy_core::IndexMeta {
                id: kimmy_core::IndexMeta::derive_id("by_from"),
                name: "by_from".into(),
                fields: by_from(),
                unique: false,
                enforcement: Default::default(),
                multikey: false,
                expire_after_secs: None,
                partial_filter: None,
                created: Some(Stamp::new(
                    Hlc::new(dropped.hlc.wall_ms - 1, 0),
                    a.node_id(),
                    a.epoch(),
                )),
            },
        };
        std::thread::sleep(std::time::Duration::from_millis(5));
        let theirs = b.create_index("shop", "orders", by_from(), false, Some("by_from".into()));
        let mine = theirs.unwrap().created.unwrap();
        assert!(mine.hlc > dropped.hlc, "premise: B's index is newer than the drop");
        // A's older definition arrives at B and loses to B's own.
        let entry = crate::engine::ddl_entry(
            old.index.created.unwrap(),
            kimmy_core::OpKind::CreateIndex,
            on_a_id,
            &old,
        )
        .unwrap();
        b.apply_batch(std::slice::from_ref(&entry)).unwrap();
        quiesce(&[&a, &b]);
        let standing = b.get_collection("shop", "orders").unwrap();
        assert_eq!(standing.indexes.len(), 1);
        assert_eq!(standing.indexes[0].created, Some(mine));
        assert_eq!(
            b.index_dropped_at(on_a_id, kimmy_core::IndexMeta::derive_id("by_from")).unwrap(),
            None,
            "the newer index was never offered to the drop of the index"
        );
    }

    /// f-2. A's index `X` of the life before reaches B before B's own
    /// `create_index X`; B's create is told the index exists, and the old life's
    /// drop then used to sweep it, leaving B's client without the index. The create
    /// is now a new creation, stamped under the writer and replicated, so the sweep
    /// leaves it and every member holds the index.
    #[test]
    fn the_restamp_of_an_inherited_index_clears_the_refusal_that_named_it() {
        let (a, da) = engine();
        let (b, db) = engine();
        let _dirs = (da, db);
        let on_a = a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", by_from(), false, Some("by_from".into())).unwrap();
        a.insert(&on_a, doc! { "_id": 1i64, "from": "a" }).unwrap();
        assert!(a.drop_collection("shop", "orders").unwrap());
        a.finish_purges_now().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        let on_b = b.create_collection("shop", "orders").unwrap();
        b.insert(&on_b, doc! { "_id": 2i64, "from": "b" }).unwrap();
        let start = b.version_vector().unwrap().behind(&a.version_vector().unwrap()).unwrap();
        let entries = a.entries_for_peer(start, BATCH, WalkScope::Background).unwrap().entries;
        let drop_at = entries.iter().position(|e| e.kind == kimmy_core::OpKind::DropCollection);
        b.apply_batch(&entries[..drop_at.expect("the drop is in the window")]).unwrap();
        let held = b.get_collection("shop", "orders").unwrap();
        assert!(held.indexes[0].created.unwrap().hlc < held.created, "premise: inherited");
        // A refusal of this definition is remembered here.
        let stamp = held.indexes[0].created.unwrap();
        b.record_refusal_hint(&crate::RefusalHint::new(
            on_b.id,
            crate::HintKind::Index,
            "by_from",
            stamp,
            crate::definition_digest::index_hash(&held.indexes[0]),
        ))
        .unwrap();
        // B's client creates it again: a new creation, and the refusal is mended.
        b.create_index("shop", "orders", by_from(), false, Some("by_from".into())).unwrap();
        assert!(b.refusal_hints(on_b.id).unwrap().is_empty(), "the re-stamp mended it");
    }

    #[test]
    fn an_identical_create_over_an_inherited_index_survives_the_sweep_on_every_member() {
        let (a, da) = engine();
        let (b, db) = engine();
        let (c, dc) = engine();
        let _dirs = (da, db, dc);
        let on_a = a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", by_from(), false, Some("by_from".into())).unwrap();
        a.insert(&on_a, doc! { "_id": 1i64, "from": "a" }).unwrap();
        assert!(a.drop_collection("shop", "orders").unwrap());
        a.finish_purges_now().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        let on_b = b.create_collection("shop", "orders").unwrap();
        b.insert(&on_b, doc! { "_id": 2i64, "from": "b" }).unwrap();
        // B takes A's entries up to the drop: the index of the life before comes in.
        let start = b.version_vector().unwrap().behind(&a.version_vector().unwrap()).unwrap();
        let entries = a.entries_for_peer(start, BATCH, WalkScope::Background).unwrap().entries;
        let drop_at = entries.iter().position(|e| e.kind == kimmy_core::OpKind::DropCollection);
        let (before, rest) = entries.split_at(drop_at.expect("the drop is in the window"));
        b.apply_batch(before).unwrap();
        let inherited = b.get_collection("shop", "orders").unwrap();
        assert_eq!(inherited.indexes.len(), 1, "premise: the old index arrived");
        assert!(
            inherited.indexes[0].created.unwrap().hlc < inherited.created,
            "premise: stamped before B's life"
        );
        // B's client creates it: told it exists.
        let before_stamp = inherited.indexes[0].created;
        let mut live = b.subscribe();
        let answered = b.create_index("shop", "orders", by_from(), false, Some("by_from".into()));
        assert_eq!(answered.unwrap().name, "by_from");
        let after = b.get_collection("shop", "orders").unwrap();
        assert!(after.indexes[0].created > before_stamp, "re-stamped under B's writer");
        // The new creation reaches the live tail (change streams and the like) as
        // any creation does, and not only the oplog.
        let mut published = Vec::new();
        while let Ok(entry) = live.try_recv() {
            published.push((entry.kind, entry.stamp));
        }
        assert_eq!(
            published,
            vec![(kimmy_core::OpKind::CreateIndex, after.indexes[0].created.unwrap())],
            "one CreateIndex, at the new stamp"
        );
        // And the drop arrives.
        b.apply_batch(rest).unwrap();
        quiesce(&[&a, &b, &c]);
        for (who, e) in [("a", &a), ("b", &b), ("c", &c)] {
            match e.get_collection("shop", "orders") {
                Ok(held) => {
                    assert!(
                        held.index("by_from").is_some(),
                        "{who} lost the index: {:?}",
                        held.indexes
                    )
                }
                Err(_) => assert_eq!(who, "never"),
            }
        }
        assert_eq!(docs_of(&b, "shop", "orders", &[1, 2]), vec![2]);
    }

    /// f-2, the other half of its guard: it is a *local* create that re-stamps.
    /// A replicated identical create over the same inherited definition, from a
    /// member that made it later, only merges the stamp forward: this member mints
    /// nothing and appends the arriving entry, or every receiver would answer a
    /// peer's entry with one of its own, and those with another, for ever.
    #[test]
    fn a_replicated_identical_create_over_an_inherited_index_mints_nothing() {
        let (a, da) = engine();
        let (b, db) = engine();
        let (c, dc) = engine();
        let _dirs = (da, db, dc);
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", by_from(), false, Some("by_from".into())).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        // B's life began after A's index was stamped, and takes it as it is.
        b.create_collection("shop", "orders").unwrap();
        let start = b.version_vector().unwrap().behind(&a.version_vector().unwrap()).unwrap();
        let entries = a.entries_for_peer(start, BATCH, WalkScope::Background).unwrap().entries;
        let index_entry =
            entries.iter().find(|e| e.kind == kimmy_core::OpKind::CreateIndex).unwrap();
        b.apply_batch(std::slice::from_ref(index_entry)).unwrap();
        let held = b.get_collection("shop", "orders").unwrap();
        assert!(held.indexes[0].created.unwrap().hlc < held.created, "premise: inherited");
        // C made the same index later still.
        std::thread::sleep(std::time::Duration::from_millis(5));
        c.create_collection("shop", "orders").unwrap();
        let newer = c
            .create_index("shop", "orders", by_from(), false, Some("by_from".into()))
            .unwrap()
            .created
            .unwrap();
        assert!(newer.hlc > held.indexes[0].created.unwrap().hlc, "premise: later");
        let start = b.version_vector().unwrap().behind(&c.version_vector().unwrap()).unwrap();
        let from_c = c.entries_for_peer(start, BATCH, WalkScope::Background).unwrap().entries;
        let own = |e: &Engine| e.version_vector().unwrap().get(e.origin());
        let before = own(&b);
        b.apply_batch(&from_c).unwrap();
        assert_eq!(own(&b), before, "B minted an entry of its own for a peer's creation");
        let merged = b.get_collection("shop", "orders").unwrap();
        assert_eq!(merged.indexes[0].created, Some(newer), "the stamp merges forward");
    }

    /// f-2, narrowly: an identical create over an index stamped at or above the
    /// collection's `created` stays the no-op it is. A client that creates on every
    /// boot mints no definition entry and moves no stamp.
    #[test]
    fn an_identical_create_over_an_index_of_this_life_mints_nothing() {
        let (b, _db) = engine();
        b.create_collection("shop", "orders").unwrap();
        let first = b.create_index("shop", "orders", by_from(), false, Some("by_from".into()));
        let first = first.unwrap();
        let vector = b.version_vector().unwrap();
        for _ in 0..3 {
            let again = b.create_index("shop", "orders", by_from(), false, Some("by_from".into()));
            assert_eq!(again.unwrap().created, first.created);
        }
        assert_eq!(b.version_vector().unwrap(), vector, "an entry was minted");
    }

    /// f-2 for the vector configuration: a local `configure_vectors` is never a
    /// no-op (it takes a fresh stamp and replicates), so the same sequence is safe
    /// already. Pinned, so it stays so.
    #[test]
    fn an_identical_vector_configuration_made_after_inheriting_it_survives_the_sweep() {
        let (a, da) = engine();
        let (b, db) = engine();
        let _dirs = (da, db);
        a.create_collection("shop", "orders").unwrap();
        a.configure_vectors("shop", "orders", byo_config()).unwrap();
        assert!(a.drop_collection("shop", "orders").unwrap());
        a.finish_purges_now().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        b.create_collection("shop", "orders").unwrap();
        let start = b.version_vector().unwrap().behind(&a.version_vector().unwrap()).unwrap();
        let entries = a.entries_for_peer(start, BATCH, WalkScope::Background).unwrap().entries;
        let drop_at =
            entries.iter().position(|e| e.kind == kimmy_core::OpKind::DropCollection).unwrap();
        let (before, rest) = entries.split_at(drop_at);
        b.apply_batch(before).unwrap();
        assert!(b.get_collection("shop", "orders").unwrap().vector.is_some(), "premise: inherited");
        b.configure_vectors("shop", "orders", byo_config()).unwrap();
        b.apply_batch(rest).unwrap();
        quiesce(&[&a, &b]);
        assert!(b.get_collection("shop", "orders").unwrap().vector.is_some());
    }

    /// The count half's replay starts no higher than the tombstone this member holds
    /// for the id (ADR-236), nor than the floor, nor than `created`: a member whose own
    /// creation is above a drop it holds and has not yet floored the life at (a sweep
    /// owed, or a store from before the sweep) still asks for that drop's history.
    #[test]
    fn the_count_repairs_replay_starts_at_the_lowest_of_floor_created_and_tombstone() {
        let (e, _d) = engine();
        let orders = e.create_collection("shop", "orders").unwrap();
        assert_eq!(e.count_repair_replay_from(&orders).unwrap(), orders.created, "nothing lower");

        let below = Hlc::new(orders.created.wall_ms.saturating_sub(10), 0);
        e.record_collection_drop(
            orders.id,
            Stamp::new(below, NodeId::from_bytes([7; 16]), Epoch::ZERO),
        )
        .unwrap();
        assert_eq!(e.count_repair_replay_from(&orders).unwrap(), below, "the tombstone, owed");

        let mut floored = orders.clone();
        floored.incarnation_floor = Some(Hlc::new(below.wall_ms.saturating_sub(5), 0));
        assert_eq!(
            e.count_repair_replay_from(&floored).unwrap(),
            floored.incarnation_floor.unwrap(),
            "the floor, where it is the lowest"
        );
    }

    /// A configuration made while the sweep turns off a tied one (ADR-236 item 2). The sweep
    /// reads the standing configuration without the writer, then turns it off as `Swept`,
    /// and its retry loop reads the definition again. A configuration a client makes in
    /// between, stamped after the drop, is the newer life's: it stays, as it does on every
    /// other member. (`Swept` skipped last-writer-wins, and turned it off at the older swept
    /// stamp: this member alone lost a definition the drop keeps.)
    #[test]
    fn a_configuration_made_while_the_sweep_turns_off_a_tied_one_is_kept() {
        let (a, b, _da, _db, dropped) = a_drop_and_a_later_life();
        let b = std::sync::Arc::new(b);
        b.configure_vectors("shop", "orders", byo_config()).unwrap();
        let above = Stamp::new(dropped.hlc, NodeId::from_bytes([0xff; 16]), Epoch::MAX);
        edit_meta(&b, |meta| meta.vector_changed = Some(above));
        let competing = std::sync::Arc::clone(&b);
        let ((), made) = crate::sync::race_hooks::race(
            crate::sync::race_hooks::Race::VectorRemoval,
            move || {
                let mut config = byo_config();
                config.fields = vec!["body".into()];
                competing.configure_vectors("shop", "orders", config).unwrap()
            },
            || pull(&b, &a),
        );
        let made = made.vector_changed.expect("a local configuration is stamped");
        assert!(made.hlc > dropped.hlc, "premise: the client's configuration is after the drop");
        let standing = b.get_collection("shop", "orders").unwrap();
        assert!(
            standing.vector.is_some(),
            "a configuration stamped after the drop was turned off by the sweep: changed {:?}, \
             made {made:?}",
            standing.vector_changed
        );
        quiesce(&[&a, &b]);
        assert_eq!(
            a.get_collection("shop", "orders").unwrap().vector.is_some(),
            b.get_collection("shop", "orders").unwrap().vector.is_some(),
            "the members agree"
        );
    }

    /// The clock passes the floor a sweep takes, as it passes the one taken at install
    /// (ADR-236 item 6). A scoped page's `dropped` that its sender's coverage does not name
    /// is recorded and swept without a witness (ADR-163), and the sweep takes the floor up
    /// to it. D installs A's newer life from B (whose coverage names neither the creation
    /// nor its floor), then takes A's drop of the life before from C (which recorded it
    /// from a page and holds no entry of A's): D's floor is the drop. With its clock left
    /// below it, D's acknowledged write was history on A, B and C and kept on D for good
    /// (the drop's entry, when it comes, owes no sweep).
    #[test]
    fn a_floor_a_sweep_takes_from_an_unwitnessed_drop_is_passed_by_the_clock() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let (c, _dc) = engine();
        let (d, _dd) = engine();
        let base = crate::engine::physical_now_ms() + 60_000;
        let at = |e: &Engine, t: u64| {
            e.advance_clock_past(&Stamp::new(Hlc::new(base + t, 0), e.node_id(), e.epoch()));
        };
        let scoped = |into: &Engine, from: &Engine, id| {
            let mut progress = crate::SnapshotProgress::of_collection(id);
            let mut pages_applied = 0;
            while !progress.is_complete() {
                let page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
                crate::test_pull::counted(
                    &mut pages_applied,
                    8,
                    into.apply_snapshot_page(from.node_id(), &mut progress, &page).unwrap(),
                );
            }
        };
        at(&a, 100);
        let first = a.create_collection("shop", "orders").unwrap();
        at(&a, 150);
        assert!(a.drop_collection("shop", "orders").unwrap());
        a.finish_purges_now().unwrap();
        let dropped = a.collection_dropped_at(first.id).unwrap().unwrap();
        scoped(&c, &a, first.id);
        assert_eq!(c.collection_dropped_at(first.id).unwrap(), Some(dropped), "premise");
        at(&a, 300);
        a.create_collection("shop", "orders").unwrap();
        scoped(&b, &a, first.id);
        scoped(&d, &b, first.id);
        scoped(&d, &c, first.id);
        let on_d = d.get_collection("shop", "orders").unwrap();
        assert_eq!(on_d.incarnation_floor, Some(dropped.hlc), "premise: the sweep took the floor");
        d.insert(&on_d, doc! { "_id": 1i64 }).unwrap();
        quiesce(&[&a, &b, &c, &d]);
        let held: Vec<Vec<i64>> =
            [&a, &b, &c, &d].iter().map(|e| docs_of(e, "shop", "orders", &[1])).collect();
        assert!(
            held.iter().all(|h| *h == held[0]),
            "A, B, C, D hold orders/1: {held:?}; D's clock {:?} trails its floor {:?}",
            d.clock_last(),
            dropped.hlc
        );
    }

    /// The definitions a sweep removes are read once it has passed the clock, under the
    /// writer (ADR-236 item 6). A local index minted under a clock that trails the drop (a drop
    /// recorded unwitnessed, the precondition of the sweep's witness), after the tombstone and
    /// before the witness, and committed after a read taken before it, was not swept: it stood
    /// at or below the floor on this member alone, and every other member refused its entry
    /// as the ended life's (`definition_of_an_ended_life`). A record minted in the same window
    /// is a straggler the chunks remove; a definition is removed only if the read sees it.
    #[test]
    fn a_local_index_minted_below_the_drop_while_the_sweep_reads_is_swept() {
        let (d, _dd) = engine();
        let orders = d.create_collection("shop", "orders").unwrap();
        // Enough documents that the index build holds the writer while the sweep reads.
        let docs: Vec<bson::Document> = (0..50_000i64).map(|i| doc! { "_id": i, "k": i }).collect();
        d.insert_many(&orders, docs).unwrap();
        let base = crate::engine::physical_now_ms() + 3_600_000;
        let dropped =
            Stamp::new(Hlc::new(base + 150, 0), NodeId::from_bytes([0x01; 16]), Epoch::ZERO);
        // A newer life whose creation this member stored without witnessing it: `created`
        // above the drop, no floor, and the clock below both.
        edit_meta(&d, |meta| {
            meta.created = Hlc::new(base + 300, 0);
            meta.incarnation_floor = None;
        });
        assert!(d.clock_last() < dropped.hlc, "premise: the clock trails the drop");
        d.record_collection_drop(orders.id, dropped).unwrap();
        let current = d.get_collection("shop", "orders").unwrap();
        let d = std::sync::Arc::new(d);
        let before = d.clock_last();
        let building = std::sync::Arc::clone(&d);
        let build = std::thread::spawn(move || {
            building
                .create_index(
                    "shop",
                    "orders",
                    vec![kimmy_core::IndexField::ascending("k")],
                    false,
                    None,
                )
                .unwrap()
        });
        // The build has minted its stamp under the writer and is filling the index.
        while d.clock_last() == before {
            std::thread::yield_now();
        }
        d.sweep_after_an_ignored_drop(&current, dropped).unwrap();
        let made = build.join().unwrap().created.expect("a local index is stamped");
        assert!(made.hlc < dropped.hlc, "premise: minted below the drop: {made:?}");
        let standing = d.get_collection("shop", "orders").unwrap();
        assert_eq!(standing.incarnation_floor, Some(dropped.hlc), "premise: the sweep ran");
        let ended: Vec<_> = standing
            .indexes
            .iter()
            .filter(|index| {
                index.created.is_some_and(|created| {
                    d.definition_of_an_ended_life(&standing, created).unwrap()
                })
            })
            .map(|index| (index.name.clone(), index.created))
            .collect();
        assert!(
            ended.is_empty(),
            "an index of the ended life (at or below the floor) stands after the sweep, on \
             this member alone: {ended:?}"
        );
    }
}
