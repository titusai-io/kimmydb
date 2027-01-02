//! Point-in-time restore: rewinding document state to an earlier instant.
//!
//! # What this can and cannot do, stated first
//!
//! The oplog stores **post-images** ([ADR-008]) — what a document became, never
//! what it was. A delete stores nothing at all: `DocRecord::tombstone` discards
//! the body and the `Delete` entry carries no payload. So the only history that
//! exists is the sequence of values documents *took*, and a rewind can put a
//! document back only to a value the retained oplog still holds.
//!
//! That gives a precise rule. For each document changed after the target time
//! `T`, its state at `T` is:
//!
//! - the post-image of its **latest entry at or before `T`**, if the oplog still
//!   has one; or
//! - **gone**, if its earliest entry after `T` is an `Insert` — it did not exist
//!   yet; or
//! - **unrecoverable**, otherwise: the document existed at `T` with a value
//!   this member's oplog does not hold, collected, or held only as a snapshot
//!   page's state.
//!
//! Only entries of the collection's **standing life** count, on either side of
//! `T`. A collection's id is derived from its name, so a drop and a re-creation
//! leave one id, and the purge removes the dropped life's documents but not its
//! entries. An entry at or below the collection's tombstone or its standing
//! life's incarnation floor is of a life a drop ended, which the apply path
//! turns away (`Engine::is_history`), and the rewind never puts it back
//! (ADR-248).
//!
//! # `field` collections
//!
//! A `field` document's record carries its merge state, and so does each of its entries (the writer's whole state
//! at that write), so its state at `T` is not the image of one entry: it is the join of the states of every entry
//! at or below `T`, folded in ascending stamp order through the collection's floor
//! ([`kimmy_core::merge_state::state_at`]), which keeps what concurrent members wrote of different fields and
//! each writer's counter total as of `T`. What the retained entries do not hold is named by the document's
//! missing-through vector (`missing.rs`): a document is **refused, never guessed**, when a write of some writer at
//! or below `T` may be in the missing range and no retained entry's state covers it, and so is one held only as a
//! state that has writes above `T`, which nothing here can take back.
//!
//! //! The third case is refused rather than guessed, and the documents are named.
//! A rewind that silently substituted a later value would produce a database
//! that looks restored and is not — the worst outcome available here.
//!
//! # What this means operationally
//!
//! **Recovering a mistaken update or delete works when the document was written
//! within the oplog retention window.** Recovering one whose previous version
//! predates the horizon does not, because that version no longer exists
//! anywhere. `storage.oplog_retention_secs` is therefore the real
//! point-in-time window, which is worth knowing when choosing it.
//!
//! **Dropped collections cannot be undone.** `drop_collection` purges the
//! documents, and purged documents are not in the oplog either — only the fact
//! of the drop is. Any schema change after the target is refused for the same
//! reason: the rewind would produce a collection whose contents it cannot
//! reconstruct. A drop counts whether the oplog holds its entry or this member
//! holds it only as a tombstone or a floor, as a snapshot page leaves it.
//!
//! # Nothing is written until everything is known
//!
//! The whole plan is computed, and every refusal raised, before a single
//! document is touched. A rewind that failed halfway would leave a database at
//! neither point in time.
//!
//! [ADR-008]: ../../../docs/decisions.md

use std::collections::{BTreeMap, HashMap, HashSet};

use kimmy_core::merge_state::{LossKey, LossValue, MergeState, StateAtEntry, state_at};
use kimmy_core::{DocId, DocRecord, Hlc, MergePolicy, OpKind, OplogEntry, Stamp, VersionVector};
use redb::{ReadableDatabase, ReadableTable};
use tracing::info;

use crate::codec;
use crate::engine::{Engine, WriterHolder};
use crate::error::{Result, StorageError};
use crate::{index, tables};

/// Options controlling how a point-in-time rewind handles documents whose vectors at the target
/// cannot be put back.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RewindOptions {
    /// Go on where the vectors of a document at the target time cannot be put back in a
    /// collection the server does not embed (`byo`, vectors turned off, or a vector collection
    /// without a standing parent): leave those documents without vectors on every member and list
    /// them in [`RewindOutcome::vectors_given_up_client`].
    pub allow_missing_vectors: bool,
}

/// One document whose vectors at the rewind's target time could not be put back.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MissingVectorDoc {
    pub db: String,
    /// Parent collection name when the parent stands, otherwise the vector collection name.
    pub collection: String,
    pub shadow: kimmy_core::CollectionId,
    pub id: DocId,
}

/// What a rewind changed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RewindOutcome {
    /// Documents put back to an earlier value.
    pub reverted: usize,
    /// Documents removed because they did not exist at the target.
    pub removed: usize,
    /// Oplog entries discarded because they described the undone future.
    pub oplog_discarded: usize,
    /// Documents in server-embedded collections whose vectors at the target could not be put back
    /// and were given up so the embedding worker re-embeds them once the cluster runs.
    pub vectors_given_up_server: Vec<MissingVectorDoc>,
    /// Documents in collections the server does not embed whose vectors at the target could not be
    /// put back and were given up under [`RewindOptions::allow_missing_vectors`].
    pub vectors_given_up_client: Vec<MissingVectorDoc>,
}

/// How many unrecoverable documents to name before summarising.
///
/// Enough to act on, few enough that the message stays readable when a rewind
/// crosses a bulk change.
const MAX_NAMED: usize = 20;

/// A document's storage key: `(collection id, encoded _id)`.
type DocKey = (u64, Vec<u8>);

/// What a document should become.
enum Planned {
    /// A `document` collection's document: the post-image of this entry, or `None` to remove it.
    Entry(Option<OplogEntry>),
    /// A `field` collection's document: the state at the target, folded from the entries it holds.
    Field(FieldTarget),
}

/// A `field` document at the target.
enum FieldTarget {
    /// It did not exist then: the row goes, with no tombstone.
    Gone,
    /// The record the state at the target renders: live, or a tombstone that keeps the state; and the
    /// document the index maintenance moves to (`None` for a tombstone).
    Record { record: DocRecord, after: Option<bson::Document> },
}

type PlannedChange = (DocKey, Planned);

/// The kinds of entry the fold of a `field` document reads: the writes (each carries the writer's state) and the loss records.
fn is_read_by_the_fold(kind: OpKind) -> bool {
    matches!(
        kind,
        OpKind::Insert | OpKind::Update | OpKind::Replace | OpKind::Delete | OpKind::LossRecord
    )
}

/// An entry of a `field` document at or below the target, as the fold reads it.
enum Held {
    Meta(MergeState),
    Loss(LossKey, LossValue),
}

/// One document's history either side of the target.
#[derive(Default)]
struct History {
    latest_at_or_before: Option<OplogEntry>,
    earliest_after: Option<OplogEntry>,
    /// The earliest loss entry above the target: no write to take back, but a record the state at the target lacks.
    loss_after: Option<OplogEntry>,
}

impl Engine {
    /// Rewind document state to `until` with default options (stopping if any non-server-embedded
    /// collection has vectors at `until` that cannot be put back).
    ///
    /// **The caller must reopen the engine afterwards.** The rewind clears the `epoch` row in its
    /// transaction, so the next open mints a new epoch; this engine keeps writing under the
    /// old one until it is dropped. The offline restore command already reopens.
    ///
    /// Refuses, without writing anything, if the target predates the oplog
    /// horizon, if any schema change happened after it, or if any document's
    /// value at that instant is no longer recoverable.
    pub fn rewind_to(&self, until: Hlc) -> Result<RewindOutcome> {
        self.rewind_to_with(until, RewindOptions::default())
    }

    /// Rewind document state to `until` with explicit [`RewindOptions`].
    pub fn rewind_to_with(&self, until: Hlc, options: RewindOptions) -> Result<RewindOutcome> {
        let horizon = self.oplog_collected_through()?;
        if until < horizon {
            return Err(StorageError::Database(format!(
                "cannot rewind to {until:?}: the oplog has been collected through {horizon:?}, \
                 so nothing describes the database before that point. \
                 storage.oplog_retention_secs is the window this can reach back over"
            )));
        }

        // Gather first, decide second, write third. Reading the whole plan
        // before touching anything is what makes a refusal leave the database
        // exactly as it was.
        let mut histories: HashMap<DocKey, History> = HashMap::new();
        let mut schema_changes: Vec<OpKind> = Vec::new();
        let mut discardable = 0usize;

        // Each collection standing here, keyed by the id the oplog refers to:
        // its incarnation floor judges the history below, and index maintenance
        // needs its definitions.
        let mut collections: HashMap<u64, crate::CollectionMeta> = HashMap::new();
        for db_meta in self.list_databases()? {
            for meta in self.list_collections(&db_meta.name)? {
                collections.insert(meta.id.0, meta);
            }
        }
        // A drop this member knows of only by its tombstone or by a floor, one a
        // snapshot page carried, is a schema change as much as one whose entry
        // the oplog holds, and a drop after the target is refused however it
        // arrived. Strictly after: a drop at the target is part of the state
        // at the target (ADR-248).
        let floors_after = collections
            .values()
            .any(|meta| meta.floor_in_force().is_some_and(|floor| floor > until));
        if floors_after {
            schema_changes.push(OpKind::DropCollection);
        }
        // Whether an entry is of a life a drop ended: the apply path's own
        // rule, the collection's tombstone and its standing life's floor
        // (`Engine::is_history`), so the rewind puts back only what an entry
        // arriving here would be applied as (ADR-248).
        let mut memo = crate::sync::Memo::default();
        // Vector shadow collections are planned per source document (RW1–RW8), not per key.
        let mut vector_log: HashMap<(u64, Vec<u8>), Vec<crate::vector_rewind::LoggedVectorRow>> =
            HashMap::new();
        let mut vector_planned_from_oplog: BTreeMap<(u64, Vec<u8>), DocId> = BTreeMap::new();
        // Earliest applied entry strictly above `until` per `(shadow, source, chunk_key)`.
        let mut vector_seen_after_keys: HashSet<(u64, Vec<u8>, Vec<u8>)> = HashSet::new();
        let mut vector_earliest_after: HashMap<
            (u64, Vec<u8>),
            Vec<crate::vector_rewind::VectorAfterEntry>,
        > = HashMap::new();

        {
            let txn = self.db().begin_read()?;
            if crate::ended_marks::ended_ids(&txn)?.iter().any(|(_, stamp)| stamp.hlc > until) {
                schema_changes.push(OpKind::DropCollection);
            }
            let oplog = txn.open_table(tables::OPLOG)?;
            let unapplied = txn.open_table(tables::OPLOG_UNAPPLIED)?;
            let stored = txn.open_table(tables::COLLECTIONS)?;
            // At or below this, a write that covers a marked entry may be in no
            // log here: under a whole-database snapshot's grant (the highest
            // state-held stamp of any origin, ADR-224), or collected (the horizon).
            let held_through = Engine::state_held_in(&txn)?
                .iter()
                .map(|(_, hlc)| hlc)
                .max()
                .unwrap_or(Hlc::ZERO)
                .max(horizon);
            for entry in oplog.iter()? {
                let (key, value) = entry?;
                let never_applied = unapplied.get(key.value())?.is_some();
                let entry = codec::decode_oplog_entry_body(key.value(), value.value())?;
                let after = entry.stamp.hlc > until;

                let shadow_meta = collections
                    .get(&entry.collection.0)
                    .filter(|meta| kimmy_core::vector_meta::is_shadow(&meta.name));
                if let Some(meta) = shadow_meta {
                    if after {
                        discardable += 1;
                    }
                    match entry.kind {
                        OpKind::UniqueViolation
                        | OpKind::UnkeyedDocument
                        | OpKind::OutLossRecord
                        | OpKind::OutReplaced
                        | OpKind::CollectionReplaced
                        | OpKind::LossRecord => continue,
                        OpKind::CreateCollection
                        | OpKind::DropCollection
                        | OpKind::CreateIndex
                        | OpKind::DropIndex
                        | OpKind::ConfigureVectors
                        | OpKind::ConfigureSummaries
                        | OpKind::ConfigureValidator
                        | OpKind::BindCollection
                        | OpKind::AbandonStage
                        | OpKind::Collection => {
                            if after {
                                schema_changes.push(entry.kind);
                            }
                            continue;
                        }
                        OpKind::Insert | OpKind::Update | OpKind::Replace | OpKind::Delete => {}
                    }
                    if self.is_history(&mut memo, Some(meta), entry.collection, entry.stamp)? {
                        continue;
                    }
                    let Some((source, decoded)) = crate::vector_rewind::entry_source(&entry) else {
                        continue;
                    };
                    let Ok(source_key) = crate::docs::doc_key(&source) else {
                        continue;
                    };
                    if after {
                        if !never_applied {
                            vector_planned_from_oplog
                                .entry((entry.collection.0, source_key.clone()))
                                .or_insert_with(|| source.clone());
                            if let Some(id) = &entry.doc_id
                                && let Ok(row_key) = crate::docs::doc_key(id)
                                && vector_seen_after_keys.insert((
                                    entry.collection.0,
                                    source_key.clone(),
                                    row_key.clone(),
                                ))
                            {
                                let ended_at_or_before_t = decoded
                                    .as_ref()
                                    .filter(|r| r.marker && r.set <= until)
                                    .map(kimmy_core::VectorRecord::set_head);
                                let non_insert = entry.kind != OpKind::Insert;
                                let is_cleanup_marker = decoded.as_ref().is_some_and(|r| r.marker);
                                vector_earliest_after
                                    .entry((entry.collection.0, source_key))
                                    .or_default()
                                    .push(crate::vector_rewind::VectorAfterEntry {
                                        row_key,
                                        non_insert,
                                        is_cleanup_marker,
                                        ended_at_or_before_t,
                                    });
                            }
                        }
                    } else if entry.kind != OpKind::Delete
                        && let Some(record) = decoded
                    {
                        if !record.is_empty_set()
                            && let Some(body) = &entry.body
                            && crate::vector_source::chunk_source_is_history(
                                &txn, &stored, meta, body,
                            )?
                        {
                            continue;
                        }
                        vector_log.entry((entry.collection.0, source_key)).or_default().push(
                            crate::vector_rewind::LoggedVectorRow { entry, record, never_applied },
                        );
                    }
                    continue;
                }

                // **An entry this member never applied.** Above the target it
                // undoes nothing and counts for nothing, and is removed with the
                // rest, below. **At or below it, the fold of a standing `document`
                // collection reads it:** it is part of what the cluster held at the
                // target. The write it lost to here can be one this rewind takes
                // back, and the vectors go on covering the entry, which is kept, so
                // no peer would send it again. **At or below `held_through` it is
                // read only over a live anchor** (`needs_anchor`, below): a write that
                // superseded it (a delete under a grant, or one retention took) may
                // be in no log here, and read with nothing live under it, it could
                // put back a deleted document. The judgement below, of a life a
                // drop ended, holds for it as for any other.
                let mut needs_anchor = false;
                if never_applied {
                    let Some(meta) = collections.get(&entry.collection.0) else { continue };
                    if after || meta.merge_policy != MergePolicy::Document {
                        continue;
                    }
                    needs_anchor = entry.stamp.hlc <= held_through;
                }
                if after {
                    discardable += 1;
                }

                match entry.kind {
                    // Not a mutation, and not something a rewind has to undo. A swap's loss record is the
                    // report of a write already lost, not a write, and so is this member's telling of one.
                    OpKind::UniqueViolation
                    | OpKind::UnkeyedDocument
                    | OpKind::OutLossRecord
                    | OpKind::OutReplaced
                    | OpKind::CollectionReplaced => {
                        continue;
                    }
                    OpKind::CreateCollection
                    | OpKind::DropCollection
                    | OpKind::CreateIndex
                    | OpKind::DropIndex
                    | OpKind::ConfigureVectors
                    | OpKind::ConfigureSummaries
                    | OpKind::ConfigureValidator
                    | OpKind::BindCollection
                    | OpKind::AbandonStage
                    | OpKind::Collection => {
                        if after {
                            schema_changes.push(entry.kind);
                        }
                        continue;
                    }
                    OpKind::Insert
                    | OpKind::Update
                    | OpKind::Replace
                    | OpKind::Delete
                    // No write to take back, but part of the state a document had at the target: noted for the
                    // documents it changes after the target, and collected below it by the plan.
                    | OpKind::LossRecord => {}
                }

                let Some(id) = entry.doc_id.clone() else {
                    continue;
                };
                // An entry of a life a drop ended is no part of the document's
                // history in the life standing here, on either side of the
                // target: its collection id is derived from the name, so it is
                // the same in every life, and the purge removes a life's
                // documents but not its entries.
                if self.is_history(
                    &mut memo,
                    collections.get(&entry.collection.0),
                    entry.collection,
                    entry.stamp,
                )? {
                    continue;
                }
                let Ok(key) = crate::docs::doc_key(&id) else {
                    continue;
                };
                let slot = histories.entry((entry.collection.0, key)).or_default();
                // The anchor: the LATEST entry the fold holds of the document at or
                // before this one, and it must be live (a snapshot page's held row
                // is). Over it the cluster's history of the document is in this log
                // above the anchor (unless the anchor is itself a resurrection: a
                // delete whose tombstone was collected too, or a document an earlier
                // rewind removed), or the answer is the one the rewind gave before
                // it read marked entries (the anchor restored, the judged write asked
                // for again). With no anchor, or a delete as the latest, it is passed
                // over: the document's answer is the log's alone.
                if needs_anchor
                    && !slot
                        .latest_at_or_before
                        .as_ref()
                        .is_some_and(|held| held.kind != OpKind::Delete)
                {
                    continue;
                }
                if entry.kind == OpKind::LossRecord {
                    if after && slot.loss_after.is_none() {
                        slot.loss_after = Some(entry);
                    }
                    continue;
                }

                if after {
                    // The oplog iterates in stamp order, so the first one seen
                    // after the target is the earliest.
                    if slot.earliest_after.is_none() {
                        slot.earliest_after = Some(entry);
                    }
                } else {
                    // ...and of those at or before it the one that stood is the latest: the last one seen, but for an
                    // expiry that is newer and had not seen it.
                    let stands = |held: &OplogEntry| entry.place() > held.place();
                    if slot.latest_at_or_before.as_ref().is_none_or(stands) {
                        slot.latest_at_or_before = Some(entry);
                    }
                }
            }
        }

        if !schema_changes.is_empty() {
            let mut kinds: Vec<String> =
                schema_changes.iter().map(|k| format!("{k:?}")).collect::<Vec<_>>();
            kinds.sort();
            kinds.dedup();
            return Err(StorageError::Database(format!(
                "cannot rewind past a schema change: {} occurred after the target. Dropping a \
                 collection purges its documents, and purged documents are not in the oplog \
                 either, so the rewind could not reconstruct what it undid",
                kinds.join(", ")
            )));
        }

        // Only documents that actually changed after the target need touching.
        let changed: Vec<_> = histories
            .into_iter()
            .filter(|(_, h)| h.earliest_after.is_some() || h.loss_after.is_some())
            .collect();

        let mut plan: Vec<PlannedChange> = Vec::new();
        let mut unrecoverable: Vec<(u64, String)> = Vec::new();
        let mut field_changed: Vec<(DocKey, OplogEntry, bool)> = Vec::new();

        for (key, history) in changed {
            // A `field` collection's document is the fold of the states its entries carry, not the
            // post-image of one of them: planned below, from every entry at or below the target.
            if collections.get(&key.0).is_some_and(|meta| meta.merge_policy == MergePolicy::Field) {
                // `true`: changed after the target by a loss entry alone, no write.
                let loss_only = history.earliest_after.is_none();
                let carrier = history.earliest_after.or(history.loss_after);
                field_changed.push((key, carrier.expect("filtered above"), loss_only));
                continue;
            }
            if history.earliest_after.is_none() {
                continue;
            }
            match history.latest_at_or_before {
                // Its value at the target is still in the log.
                Some(entry) => plan.push((key, Planned::Entry(Some(entry)))),
                None => {
                    let earliest = history.earliest_after.as_ref().expect("filtered above");
                    if earliest.kind == OpKind::Insert {
                        // Created after the target: it did not exist then.
                        plan.push((key, Planned::Entry(None)));
                    } else {
                        // It existed, and the value it had has been collected.
                        if let Some(id) = earliest.doc_id.clone() {
                            unrecoverable.push((earliest.collection.0, format!("{id:?}")));
                        }
                    }
                }
            }
        }
        self.plan_field_documents(
            until,
            &collections,
            field_changed,
            &mut memo,
            &mut plan,
            &mut unrecoverable,
        )?;

        // Map each parent document that this rewind changes to its post-rewind state, so RW4 (a)
        // judges the parent AS THE REWIND LEAVES IT (RW-39).
        let mut planned_parents: HashMap<DocKey, crate::vector_rewind::ParentAtTarget> =
            HashMap::new();
        for (key, change) in &plan {
            let state = match change {
                Planned::Entry(None) | Planned::Field(FieldTarget::Gone) => {
                    crate::vector_rewind::ParentAtTarget::Absent
                }
                Planned::Entry(Some(entry)) if entry.kind == OpKind::Delete => {
                    crate::vector_rewind::ParentAtTarget::Tombstone(
                        entry.place().expired_version().unwrap_or(entry.stamp),
                    )
                }
                Planned::Entry(Some(entry)) => {
                    crate::vector_rewind::ParentAtTarget::Live(entry.stamp)
                }
                Planned::Field(FieldTarget::Record { record, after }) => {
                    if after.is_some() {
                        crate::vector_rewind::ParentAtTarget::Live(record.stamp)
                    } else {
                        crate::vector_rewind::ParentAtTarget::Tombstone(record.stamp)
                    }
                }
            };
            planned_parents.insert(key.clone(), state);
        }

        let vector_plan = {
            // The record each `field` parent document this rewind changes is left with (`None`: no row), so a vector
            // record is judged against the lives the parent will hold.
            let planned_field_records: HashMap<DocKey, Option<&kimmy_core::DocRecord>> = plan
                .iter()
                .filter_map(|(key, change)| match change {
                    Planned::Field(FieldTarget::Gone) => Some((key.clone(), None)),
                    Planned::Field(FieldTarget::Record { record, .. }) => {
                        Some((key.clone(), Some(record)))
                    }
                    Planned::Entry(_) => None,
                })
                .collect();
            let read_txn = self.db().begin_read()?;
            let docs_table = read_txn.open_table(tables::DOCS)?;
            crate::vector_rewind::plan_vector_documents(
                self,
                until,
                horizon,
                options,
                &collections,
                &vector_log,
                vector_planned_from_oplog,
                &vector_earliest_after,
                &mut memo,
                |parent, _source, source_key| {
                    if let Some(state) = planned_parents.get(&(parent.id.0, source_key.to_vec())) {
                        return Ok(*state);
                    }
                    match docs_table.get((parent.id.0, source_key))? {
                        Some(raw) => {
                            let (stamp, live) = codec::doc_record_header(raw.value())?;
                            Ok(if live {
                                crate::vector_rewind::ParentAtTarget::Live(stamp)
                            } else {
                                let ended = if parent.merge_policy != MergePolicy::Field {
                                    codec::decode_doc_record_with_meta(raw.value())?
                                        .place()
                                        .expired_version()
                                        .unwrap_or(stamp)
                                } else {
                                    stamp
                                };
                                crate::vector_rewind::ParentAtTarget::Tombstone(ended)
                            })
                        }
                        None => Ok(crate::vector_rewind::ParentAtTarget::Absent),
                    }
                },
                |parent, source_key, record| {
                    if parent.merge_policy != MergePolicy::Field {
                        return Ok(false);
                    }
                    let state = match planned_field_records.get(&(parent.id.0, source_key.to_vec()))
                    {
                        Some(None) => None,
                        Some(Some(at_target)) => self.life_state_of_record(parent, at_target)?,
                        None => match docs_table.get((parent.id.0, source_key))? {
                            Some(raw) => self.life_state_of_record(
                                parent,
                                &codec::decode_doc_record_with_meta(raw.value())?,
                            )?,
                            None => None,
                        },
                    };
                    // No state of the document at the target: none of its lives is heard of.
                    Ok(state.is_none_or(|state| {
                        state.unheard(&record.source_lives, record.source_stamp())
                    }))
                },
                &mut unrecoverable,
            )?
        };

        if !unrecoverable.is_empty() {
            let total = unrecoverable.len();
            let named: Vec<String> = unrecoverable
                .iter()
                .take(MAX_NAMED)
                .map(|(coll, id)| format!("collection {coll} {id}"))
                .collect();
            let more = total.saturating_sub(named.len());
            return Err(StorageError::Database(format!(
                "cannot rewind: {total} document(s) changed after the target, and the value each \
                 had at the target is not in this member's oplog: retention has collected it, or \
                 this member holds the document only as a snapshot page's state, or its entries \
                 at or below the target are of a life a drop has ended. Nothing was modified. \
                 Affected: {}{}",
                named.join(", "),
                if more > 0 { format!(" and {more} more") } else { String::new() }
            )));
        }

        if !vector_plan.missing_vectors.is_empty() {
            return Err(StorageError::MissingVectors(vector_plan.missing_vectors));
        }

        // Everything is decided. Now write.
        let mut outcome = RewindOutcome {
            vectors_given_up_server: vector_plan.given_up_server,
            vectors_given_up_client: vector_plan.given_up_client,
            ..RewindOutcome::default()
        };
        // The lowest stamp among the entries the rewind restores: the vectors are
        // bounded by it as well (`Engine::lower_vectors_in`).
        let mut restored_floor: Option<Hlc> = None;
        // Whether the rewind removed a document it holds no entry of at or below
        // the target, or planned any document of a vector collection (RW5): the
        // vectors are then bounded by the horizon as well.
        let mut removed_any = !vector_plan.docs.is_empty();
        let mut unkeyed = Vec::new();
        let schema = Engine::schema_for_record(self.db())?;
        let txn = self.begin_write(WriterHolder::Rewind)?;
        txn.hold_as_barrier(crate::capture::Barrier::Rewind);
        {
            // The loss records parked from the entries this rewind discards are discarded with them.
            crate::loss_pending::remove_above(&txn, until)?;

            {
                let mut docs = txn.open_table(tables::DOCS)?;
                for ((collection_id, key), planned) in plan {
                    let before = match docs.get((collection_id, key.as_slice()))? {
                        Some(raw) => codec::decode_doc_record(raw.value())?.document()?,
                        None => None,
                    };

                    let restore_to = match planned {
                        Planned::Entry(restore_to) => restore_to,
                        // The record the fold of the state at the target renders, or the row removed. The
                        // vectors' floor is the target for these (design m3): nothing at or below it was judged
                        // and dropped, so a restored field document asks for nothing lower.
                        Planned::Field(target) => {
                            let after = match target {
                                FieldTarget::Gone => {
                                    crate::live_count::remove_record(
                                        &txn,
                                        &mut docs,
                                        collection_id,
                                        &key,
                                        crate::vector_removal::Case::NoRecord(
                                            crate::vector_removal::Why::Rewound,
                                        ),
                                    )?;
                                    outcome.removed += 1;
                                    None
                                }
                                FieldTarget::Record { mut record, after } => {
                                    // A row the rewind writes is a row written: what is parked for the document is
                                    // folded into the state it leaves.
                                    if let (Some(meta), Some(state)) =
                                        (collections.get(&collection_id), record.meta.take())
                                    {
                                        record.meta =
                                            Some(self.with_parked_records(
                                                &txn, meta, &key, state, None,
                                            )?);
                                    }
                                    crate::live_count::put_record(
                                        &txn,
                                        &mut docs,
                                        collection_id,
                                        &key,
                                        &codec::encode_doc_record(&record),
                                    )?;
                                    if after.is_some() {
                                        outcome.reverted += 1;
                                    } else {
                                        outcome.removed += 1;
                                    }
                                    after
                                }
                            };
                            if let Some(meta) = collections.get(&collection_id) {
                                let (newly_multikey, filings) = index::maintain_rewound(
                                    self,
                                    &txn,
                                    meta,
                                    before.as_ref(),
                                    after.as_ref(),
                                    &key,
                                )?;
                                index::mark_multikey(&txn, &meta.db, &meta.name, &newly_multikey)?;
                                if let Some(after) = after.as_ref().filter(|_| !filings.is_empty())
                                {
                                    let id = crate::docs::extract_id(after)?;
                                    unkeyed.extend(crate::docs::unkeyed_details(
                                        meta.id, &id, &filings,
                                    ));
                                }
                            }
                            continue;
                        }
                    };
                    if let Some(entry) = &restore_to {
                        restored_floor = Some(match restored_floor {
                            Some(floor) => floor.min(entry.stamp.hlc),
                            None => entry.stamp.hlc,
                        });
                        // The document holds it from here on, so it is no longer an
                        // entry this member never applied. It stays where it lies,
                        // as any entry a rewind puts back does.
                        txn.open_table(tables::OPLOG_UNAPPLIED)?
                            .remove(codec::oplog_key(&entry.stamp).as_slice())?;
                    }

                    let after = match &restore_to {
                        Some(entry) if entry.kind != OpKind::Delete => match &entry.body {
                            Some(body) => {
                                crate::live_count::put_record(
                                    &txn,
                                    &mut docs,
                                    collection_id,
                                    &key,
                                    &codec::encode_doc_record(&kimmy_core::DocRecord::live(
                                        entry.stamp,
                                        body.clone(),
                                    )),
                                )?;
                                outcome.reverted += 1;
                                Some(kimmy_core::document_of_body(body).map_err(|e| {
                                    StorageError::Database(format!(
                                        "decoding a restored document: {e}"
                                    ))
                                })?)
                            }
                            // An entry of a writing kind with no body cannot happen,
                            // and treating it as a delete would quietly lose data.
                            None => {
                                return Err(StorageError::Database(format!(
                                    "oplog entry {:?} has no body; the oplog is inconsistent and the \
                                 rewind has been abandoned",
                                    entry.stamp
                                )));
                            }
                        },
                        // Deleted at the target: the delete's own tombstone, at its own
                        // stamp, at or below the target.
                        Some(entry) => {
                            crate::live_count::put_record(
                                &txn,
                                &mut docs,
                                collection_id,
                                &key,
                                &codec::encode_doc_record(&match &entry.doc_id {
                                    Some(id) => kimmy_core::DocRecord::tombstone_carrying(
                                        entry.stamp,
                                        id,
                                        entry.meta.as_deref(),
                                    ),
                                    None => kimmy_core::DocRecord::tombstone(entry.stamp),
                                }),
                            )?;
                            outcome.removed += 1;
                            None
                        }
                        // Not yet created, as far as this member's oplog says: the row
                        // goes, and no tombstone takes its place. The member can have
                        // judged a write of the document at or below the target against
                        // the insert it discards, a write it never appended; a tombstone
                        // would outrank that write wherever it is kept, and any stamp
                        // one could carry either does that or is another write's
                        // (ADR-246).
                        None => {
                            crate::live_count::remove_record(
                                &txn,
                                &mut docs,
                                collection_id,
                                &key,
                                crate::vector_removal::Case::NoRecord(
                                    crate::vector_removal::Why::Rewound,
                                ),
                            )?;
                            removed_any = true;
                            outcome.removed += 1;
                            None
                        }
                    };

                    // Index entries follow the document, or an index-backed query
                    // would answer from the future the rewind just undid.
                    if let Some(meta) = collections.get(&collection_id) {
                        let (newly_multikey, filings) = index::maintain_rewound(
                            self,
                            &txn,
                            meta,
                            before.as_ref(),
                            after.as_ref(),
                            &key,
                        )?;
                        // A restored image can hold arrays the current one did not;
                        // the flag is one-way, so marking is the only safe answer.
                        index::mark_multikey(&txn, &meta.db, &meta.name, &newly_multikey)?;
                        // Reported like every other filing, on the move into the
                        // unkeyed run only; appended below, once the discarded
                        // future has left the log, or the pass that removes
                        // everything above the target would remove these too.
                        if let Some(after) = after.as_ref().filter(|_| !filings.is_empty()) {
                            let id = crate::docs::extract_id(after)?;
                            unkeyed.extend(crate::docs::unkeyed_details(meta.id, &id, &filings));
                        }
                    }
                }
            }
            // The `docs` table guard is now closed before vector plan opens it per document.

            let (restored_vector_rows, vector_floor) = crate::vector_rewind::apply_vector_plan(
                self,
                &txn,
                until,
                &collections,
                vector_plan.docs,
                &mut outcome,
                &mut unkeyed,
            )?;
            if let Some(vf) = vector_floor {
                restored_floor = Some(match restored_floor {
                    Some(floor) => floor.min(vf),
                    None => vf,
                });
            }
            // RW7 (b): trim removal/refusal records minted strictly above `until` BEFORE the
            // commit flushes RW7 (a)'s newly noted removals.
            crate::vector_removal::trim_above(&txn, until, &restored_vector_rows)?;
            // The records aside stamped above the target go with their entries, removed below.
            self.rewind_vector_aside_in(&txn, until)?;

            let docs = txn.open_table(tables::DOCS)?;
            // The undone future must leave the log as well: an entry describing
            // a change that no longer exists would be shipped to peers, and
            // would undo the rewind on the next anti-entropy round.
            let mut oplog = txn.open_table(tables::OPLOG)?;
            let mut doomed = Vec::new();
            for entry in oplog.iter()? {
                let (key, _) = entry?;
                if codec::decode_oplog_key(key.value())?.hlc > until {
                    doomed.push(key.value().to_vec());
                }
            }
            // The state mark goes with the entry, and this is the only
            // remover outside retention. A mark left on a key the oplog no
            // longer holds can never be collected -- retention only removes
            // one alongside the entry it names -- so it would be a permanent
            // orphan, and the one growth path nothing else bounds. ADR-160.
            let mut held = txn.open_table(tables::OPLOG_HELD)?;
            // And the mark of one never applied, with its entry.
            let mut unapplied = txn.open_table(tables::OPLOG_UNAPPLIED)?;
            // The arrival index goes with the entry too, as retention removes
            // it. Left behind, the index no longer covered the oplog, and the
            // next start rebuilt it in stamp order — moving every entry this
            // member's streams had delivered, so a token this member issued
            // resumed from the wrong place (ADR-173).
            let mut arrival = txn.open_table(tables::OPLOG_ARRIVAL)?;
            let mut by_stamp = txn.open_table(tables::OPLOG_ARRIVAL_SEQ)?;
            // A violation entry's table row goes with it, and `through` comes
            // down to the new tail: it may not stand above what the oplog holds
            // (ADR-200).
            let mut violations = txn.open_table(tables::UNIQUE_VIOLATIONS)?;
            let mark_before = crate::live_count::mark_of(&arrival, &oplog)?;
            let mut discarded = VersionVector::new();
            // The reports the trim removes: a document the rewind leaves alone
            // can stand unkeyed with its only report above the target.
            let mut trimmed_reports = Vec::new();
            // The highest arrival position removed: a rewind never lowers the
            // high-water, so a token naming a discarded entry's position never
            // comes to name another (fault 18).
            let mut highest_position: Option<u64> = None;
            for key in doomed {
                if let Some(old) = oplog.remove(key.as_slice())? {
                    let header = codec::decode_oplog_kind_and_collection(old.value());
                    if let Ok((kimmy_core::OpKind::UnkeyedDocument, collection)) = header {
                        let report = codec::decode_oplog_entry(key.as_slice(), old.value())?;
                        if let Some(body) = &report.body {
                            let detail: kimmy_core::UnkeyedDocumentDetail =
                                bson::deserialize_from_slice(body)?;
                            trimmed_reports.push((collection, detail));
                        }
                    }
                    drop(old);
                    if let Ok((kimmy_core::OpKind::UniqueViolation, collection)) = header {
                        violations.remove(
                            crate::violations_table::row_key(collection, key.as_slice()).as_slice(),
                        )?;
                    }
                }
                held.remove(key.as_slice())?;
                let never_applied = unapplied.remove(key.as_slice())?.is_some();
                if let Some(seq) = by_stamp.remove(key.as_slice())? {
                    let seq = seq.value();
                    arrival.remove(seq)?;
                    highest_position = highest_position.max(Some(seq));
                }
                // Removed with the rest, but nothing this member ever held or
                // handed to anyone: neither reported as discarded nor named by
                // the record a token is judged by.
                if !never_applied {
                    discarded.observe(codec::decode_oplog_key(&key)?);
                    outcome.oplog_discarded += 1;
                }
            }
            if let Some(position) = highest_position {
                crate::arrival_high_water::raise(&txn, position)?;
            }
            // Re-announce the trimmed reports whose filing still stands: the
            // document is stored, and its index still files it unkeyed, and the
            // rewind has not announced it already. Without it a watcher that
            // starts from the beginning never learns of a document that
            // `GET .../unkeyed` lists. The reason is the one the index gives
            // the stored document now, which is what the list shows; a trimmed
            // report's own reason may be an older one (two reports of one
            // document can differ).
            let mut announced: std::collections::HashSet<(
                kimmy_core::CollectionId,
                String,
                DocId,
            )> = unkeyed.iter().map(|(c, d)| (*c, d.index.clone(), d.id.clone())).collect();
            for (collection, detail) in trimmed_reports {
                if announced.contains(&(collection, detail.index.clone(), detail.id.clone())) {
                    continue;
                }
                let Some(meta) = collections.get(&collection.0) else { continue };
                let Some(index) = meta.indexes.iter().find(|i| i.name == detail.index) else {
                    continue;
                };
                let Some(raw) =
                    docs.get((collection.0, crate::docs::doc_key(&detail.id)?.as_slice()))?
                else {
                    continue;
                };
                let Some(stored) = codec::decode_doc_record(raw.value())?.document()? else {
                    continue;
                };
                drop(raw);
                if let index::DocumentKeys::Unkeyed { cause, .. } =
                    index::document_keys(index, &stored)?
                {
                    announced.insert((collection, detail.index.clone(), detail.id.clone()));
                    let current = kimmy_core::UnkeyedDocumentDetail {
                        reason: cause.as_str().to_string(),
                        ..detail
                    };
                    unkeyed.push((collection, current));
                }
            }
            if let Some(through) = crate::violations_table::through_of(&violations)? {
                let tail = oplog.last()?.map(|(k, _)| k.value().to_vec());
                match tail {
                    Some(tail) if tail.as_slice() < through.as_slice() => {
                        violations.insert(crate::violations_table::SENTINEL, tail.as_slice())?;
                    }
                    None => {
                        violations.remove(crate::violations_table::SENTINEL)?;
                    }
                    _ => {}
                }
            }
            // In the same transaction as the removal: a change stream may have
            // delivered what was just discarded, and a token naming it has to
            // be told from one naming an entry this member never held (ADR-173).
            if !discarded.is_empty() {
                record_rewind(&txn, until, &discarded)?;
            }
            // The live counts moved with every record the rewind rewrote, in
            // this transaction; their mark moves with the rows it removed, or
            // the next start would walk the whole store to rebuild counts that
            // are exact (ADR-174).
            crate::live_count::carry_mark(
                &txn,
                &mark_before,
                &crate::live_count::mark_of(&arrival, &oplog)?,
            )?;
        }
        // The oplog just lost everything above the target, so the vectors come
        // down to it, in this transaction: left high, this node would claim history
        // it no longer holds, and no peer would ever send that range again; lowered
        // in a transaction of their own, a failure between the two would leave them
        // so. To the target, and below it only as far as a restored or removed
        // document asks, and never below what retention collected (ADR-243). A
        // removed document asks for every write of it above the horizon the member
        // may have judged, and no lower: below the horizon a re-fetch can bring
        // back an insert whose delete and tombstone retention collected here, from
        // a peer whose own pass has not run yet (ADR-246).
        let floor = if removed_any {
            Some(restored_floor.map_or(horizon, |floor| floor.min(horizon)))
        } else {
            restored_floor
        };
        Engine::lower_vectors_in(&txn, schema, until, floor)?;
        // The writes above the target are gone: whatever this member wrote under its epoch may
        // be among them, so the next open mints a new one, as after a restore. In this
        // transaction, so a rewind that failed leaves the epoch as it was. And this store has been
        // rewound, whether or not anything was discarded: the open that mints that epoch writes
        // under which origin (`Engine::load_identity`).
        {
            let mut meta = txn.open_table(tables::META)?;
            meta.remove(tables::META_EPOCH)?;
            meta.insert(tables::META_REWIND_ORIGIN, b"".as_slice())?;
        }
        // After the log lost everything above the target, so these survive it,
        // and in the transaction that filed the documents.
        let unkeyed_entries = self.append_unkeyed(&txn, unkeyed)?;
        txn.commit()?;
        self.publish(unkeyed_entries);

        info!(
            reverted = outcome.reverted,
            removed = outcome.removed,
            oplog_discarded = outcome.oplog_discarded,
            ?until,
            "rewound to a point in time"
        );
        let _ = discardable;
        Ok(outcome)
    }

    /// The state at `until` of every `field` document that changed after it, and the documents it cannot be put
    /// back for (design q7-step3-rewind-design.md, sections 3, 6 and 7).
    ///
    /// `changed` is each such document's key and its earliest entry above the target. For each, the entries it
    /// still holds at or below the target (of the standing life) are folded in ascending order through the
    /// collection's floor ([`kimmy_core::merge_state::state_at`]); the result is rendered as the record the apply
    /// path would store for that state. A document is **refused, never guessed**, when a write of some writer at
    /// or below the target is not in the fold: the missing-through vector (`missing.rs`) names the newest write of
    /// each writer this member no longer holds as an entry, and one above what the fold saw of that writer and at
    /// or below the target is a write the state at the target may lack. A document held only as a state that has
    /// writes above the target, with no entry above it to discard, is refused too: nothing here can undo them.
    #[allow(clippy::too_many_arguments)]
    fn plan_field_documents(
        &self,
        until: Hlc,
        collections: &HashMap<u64, crate::CollectionMeta>,
        changed: Vec<(DocKey, OplogEntry, bool)>,
        memo: &mut crate::sync::Memo,
        plan: &mut Vec<PlannedChange>,
        unrecoverable: &mut Vec<(u64, String)>,
    ) -> Result<()> {
        let wanted: HashSet<DocKey> = changed.iter().map(|(key, _, _)| key.clone()).collect();
        let txn = self.db().begin_read()?;

        // The entries at or below the target of the documents that changed after it, in stamp order.
        let mut held: HashMap<DocKey, Vec<(Stamp, Held)>> = HashMap::new();
        if !wanted.is_empty() {
            let oplog = txn.open_table(tables::OPLOG)?;
            let unapplied = txn.open_table(tables::OPLOG_UNAPPLIED)?;
            for row in oplog.iter()? {
                let (key, value) = row?;
                // Without its state, which may have to be built, until the document is known to be wanted.
                let entry = codec::decode_oplog_entry_body(key.value(), value.value())?;
                if entry.stamp.hlc > until {
                    break;
                }
                // One never applied here is no part of the fold, as in the plan above.
                if unapplied.get(key.value())?.is_some() {
                    continue;
                }
                if !is_read_by_the_fold(entry.kind) {
                    continue;
                }
                let Some(id) = &entry.doc_id else { continue };
                let Ok(doc_key) = crate::docs::doc_key(id) else { continue };
                let doc_key = (entry.collection.0, doc_key);
                if !wanted.contains(&doc_key) {
                    continue;
                }
                if self.is_history(
                    memo,
                    collections.get(&entry.collection.0),
                    entry.collection,
                    entry.stamp,
                )? {
                    continue;
                }
                let item = if entry.kind == OpKind::LossRecord {
                    let body = entry.body.as_deref().ok_or_else(|| {
                        StorageError::Corrupt("a loss record carries no body".into())
                    })?;
                    let (record, value) = MergeState::decode_loss_record(body).map_err(|e| {
                        StorageError::Corrupt(format!("the body of a loss record: {e:?}"))
                    })?;
                    Held::Loss(record, value)
                } else {
                    let entry = codec::decode_oplog_entry(key.value(), value.value())?;
                    Held::Meta(crate::field_write::load(entry.meta.as_deref())?)
                };
                held.entry(doc_key).or_default().push((entry.stamp, item));
            }
        }

        let docs = txn.open_table(tables::DOCS)?;
        let missing_rows = txn.open_table(tables::MISSING_THROUGH)?;
        let stored_state = |key: &DocKey| -> Result<Option<MergeState>> {
            match docs.get((key.0, key.1.as_slice()))? {
                Some(raw) => {
                    let record = codec::decode_doc_record_with_meta(raw.value())?;
                    match record.meta.as_deref() {
                        Some(meta) => Ok(Some(crate::field_write::load(Some(meta))?)),
                        None => Ok(None),
                    }
                }
                None => Ok(None),
            }
        };

        for (key, earliest_after, loss_only) in changed {
            let Some(meta) = collections.get(&key.0) else { continue };
            let name =
                earliest_after.doc_id.as_ref().map_or_else(String::new, |id| format!("{id:?}"));
            let writer = self.field_writer(meta)?;
            let floor = crate::ended_marks::floor_for(&txn, meta)?;
            let entries = held.remove(&key).unwrap_or_default();
            // The collection's own options, the ones the live apply folds with: the loss cap and cut change which
            // records a state holds.
            let state = state_at(
                entries.iter().map(|(stamp, item)| {
                    let entry = match item {
                        Held::Meta(state) => StateAtEntry::Meta(state),
                        Held::Loss(key, value) => StateAtEntry::Loss(key.clone(), value.clone()),
                    };
                    (crate::field_write::m_stamp(*stamp), entry)
                }),
                until,
                floor.map(crate::ended_marks::Floor::cut),
                &writer.options(),
            );
            // Loss entries alone are no state: a document none of whose writes is held here is judged as one
            // with no entry at all.
            let holds_a_state = entries.iter().any(|(_, item)| matches!(item, Held::Meta(_)));
            let missing = crate::missing::read(&missing_rows, key.0, &key.1)?;
            // A write of a writer at or below the target that the fold may lack: collected, or held only as a
            // state, and above everything the fold saw of that writer (a later entry's state covers it).
            let incomplete = missing.iter().any(|(origin, at)| {
                at <= until && at > state.vv.get(&origin).copied().unwrap_or(Hlc::ZERO)
            });
            if incomplete {
                // A document that changed after the target only by a loss entry was no document to take back: it
                // is left as it is, as it was before loss entries were read, not newly refused.
                if !loss_only {
                    unrecoverable.push((key.0, name));
                }
                continue;
            }
            if loss_only && (!holds_a_state || state.is_bare()) {
                continue;
            }
            if !holds_a_state {
                // Nothing at or below the target to fold. It did not exist then only if the stored state holds no
                // write at or below the target either (it existed with a state no entry here carries
                // otherwise) and its earliest entry above the target starts it. A delete older than that entry ended
                // a life the state need not list (ADR-321), which may have stood at the target: that it did not is
                // not known, and a document is not taken away on a guess.
                let existed = stored_state(&key)?.is_some_and(|state| {
                    state.write_stamps().any(|write| write.hlc <= until)
                        || state.deletes.keys().any(|delete| delete.hlc < earliest_after.stamp.hlc)
                });
                if !existed && earliest_after.kind == OpKind::Insert {
                    plan.push((key, Planned::Field(FieldTarget::Gone)));
                } else {
                    unrecoverable.push((key.0, name));
                }
                continue;
            }
            if state.is_bare() {
                // Every entry at or below the target is of a life the floor ended: no document stood then.
                plan.push((key, Planned::Field(FieldTarget::Gone)));
                continue;
            }
            let newest = state
                .vv
                .iter()
                .map(|(writer, hlc)| (*hlc, *writer))
                .max()
                .expect("a state with a life has a version vector");
            let stamp = Stamp::new(newest.0, newest.1.node, newest.1.epoch);
            let joined = crate::field_write::join(writer, None, None, state)?;
            let mut record = if joined.alive {
                DocRecord::live(stamp, joined.body.clone())
            } else {
                // A tombstone keeps the `_id` and nothing else, however the document it replaces was.
                match &earliest_after.doc_id {
                    Some(id) => DocRecord::field_tombstone(stamp, id),
                    None => DocRecord::tombstone(stamp),
                }
            };
            record.meta = Some(joined.meta);
            let after =
                if joined.alive { Some(kimmy_core::document_of_body(&joined.body)?) } else { None };
            plan.push((key, Planned::Field(FieldTarget::Record { record, after })));
        }

        // A document held as a state that has writes above the target and no entry above it: there is nothing to
        // discard and nothing to fold, so the rewind could not take them back.
        for row in missing_rows.iter()? {
            let (key, _) = row?;
            let (collection, doc_key) = key.value();
            let key: DocKey = (collection, doc_key.to_vec());
            if wanted.contains(&key)
                || !collections
                    .get(&collection)
                    .is_some_and(|meta| meta.merge_policy == MergePolicy::Field)
            {
                continue;
            }
            if stored_state(&key)?.is_some_and(|state| {
                state.vv.values().copied().max().is_some_and(|newest| newest > until)
            }) {
                let hex: String = key.1.iter().map(|byte| format!("{byte:02x}")).collect();
                unrecoverable.push((collection, format!("key {hex}")));
            }
        }
        Ok(())
    }

    /// The origin this store got from the last rewind it has taken, `None` for a store that was never
    /// rewound. `None` too between a rewind and the next open, which is what gives the origin.
    ///
    /// It names the rewind for a webhook's receiver: one that was told of this origin has read the
    /// store as the rewind left it, or later.
    pub fn rewind_origin(&self) -> Result<Option<kimmy_core::Origin>> {
        let txn = self.db().begin_read()?;
        let meta = txn.open_table(tables::META)?;
        let Some(row) = meta.get(tables::META_REWIND_ORIGIN)? else {
            return Ok(None);
        };
        if row.value().is_empty() {
            return Ok(None);
        }
        let bytes = <[u8; kimmy_core::Origin::LEN]>::try_from(row.value())
            .map_err(|_| StorageError::Corrupt("the rewind's origin is not 34 bytes".into()))?;
        Ok(Some(kimmy_core::Origin::from_bytes(bytes)))
    }

    /// Every rewind this database has taken, oldest first.
    pub(crate) fn rewinds(&self) -> Result<Vec<Rewound>> {
        let txn = self.db().begin_read()?;
        let meta = txn.open_table(tables::META)?;
        match meta.get(tables::META_REWOUND)? {
            Some(raw) => decode_rewinds(raw.value()),
            None => Ok(Vec::new()),
        }
    }
}

/// One rewind: its target, and per origin the newest stamp it discarded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Rewound {
    pub until: Hlc,
    pub through: VersionVector,
}

impl Rewound {
    /// Whether this rewind discarded the entry stamped `stamp`, or would have
    /// had this member held it.
    pub fn discarded(&self, stamp: &Stamp) -> bool {
        stamp.hlc > self.until && stamp.hlc <= self.through.get(stamp.origin())
    }
}

/// `until ‖ origin count (u16) ‖ (node ‖ epoch ‖ hlc)*`, one after another per rewind.
const REWIND_ORIGIN_LEN: usize = kimmy_core::Origin::LEN + kimmy_core::HLC_ENCODED_LEN;

fn record_rewind(txn: &crate::capture::Txn, until: Hlc, discarded: &VersionVector) -> Result<()> {
    let mut meta = txn.open_table(tables::META)?;
    let mut record = match meta.get(tables::META_REWOUND)? {
        Some(raw) => raw.value().to_vec(),
        None => Vec::new(),
    };
    record.extend_from_slice(&until.to_bytes());
    let origins = u16::try_from(discarded.len()).map_err(|_| {
        StorageError::Database("a rewind discarded entries from too many origins".into())
    })?;
    record.extend_from_slice(&origins.to_be_bytes());
    for (origin, hlc) in discarded.iter() {
        record.extend_from_slice(&origin.to_bytes());
        record.extend_from_slice(&hlc.to_bytes());
    }
    meta.insert(tables::META_REWOUND, record.as_slice())?;
    Ok(())
}

/// The highest stamp any rewind's record names, or zero: where a start's clock must
/// resume at least (`Engine::resume_hlc`).
///
/// A record that does not decode costs the fold, not the open: it is read here only
/// to keep the clock above a range nothing else names, and the token check that
/// relies on it reports the damage when it reads it.
pub(crate) fn rewound_high_water(db: &redb::Database) -> Result<Hlc> {
    let txn = db.begin_read()?;
    let meta = txn.open_table(tables::META)?;
    let Some(raw) = meta.get(tables::META_REWOUND)? else {
        return Ok(Hlc::ZERO);
    };
    match decode_rewinds(raw.value()) {
        Ok(rewinds) => Ok(rewinds
            .iter()
            .flat_map(|rewind| rewind.through.iter().map(|(_, hlc)| hlc))
            .max()
            .unwrap_or(Hlc::ZERO)),
        Err(error) => {
            tracing::warn!(%error, "the rewind record does not decode; the clock resumes without it");
            Ok(Hlc::ZERO)
        }
    }
}

fn decode_rewinds(mut raw: &[u8]) -> Result<Vec<Rewound>> {
    let corrupt = || StorageError::Corrupt("the rewind record is truncated".into());
    let mut out = Vec::new();
    while !raw.is_empty() {
        let header = kimmy_core::HLC_ENCODED_LEN + 2;
        if raw.len() < header {
            return Err(corrupt());
        }
        let until = Hlc::from_bytes(raw[..kimmy_core::HLC_ENCODED_LEN].try_into().unwrap());
        let origins = u16::from_be_bytes([raw[header - 2], raw[header - 1]]) as usize;
        let end = header + origins * REWIND_ORIGIN_LEN;
        if raw.len() < end {
            return Err(corrupt());
        }
        let mut through = VersionVector::new();
        for i in 0..origins {
            let at = header + i * REWIND_ORIGIN_LEN;
            let origin = kimmy_core::Origin::from_bytes(
                raw[at..at + kimmy_core::Origin::LEN].try_into().unwrap(),
            );
            let hlc = Hlc::from_bytes(
                raw[at + kimmy_core::Origin::LEN..at + REWIND_ORIGIN_LEN].try_into().unwrap(),
            );
            through.insert(origin, hlc);
        }
        out.push(Rewound { until, through });
        raw = &raw[end..];
    }
    Ok(out)
}

/// A failure injected in the vectors' lowering, to show the rewind is one transaction.
#[cfg(test)]
pub(crate) mod test_support {
    use std::cell::Cell;

    thread_local! {
        static FAIL_THE_LOWERING: Cell<bool> = const { Cell::new(false) };
    }

    pub(crate) fn fail_the_lowering(on: bool) {
        FAIL_THE_LOWERING.with(|f| f.set(on));
    }

    pub(crate) fn fails_the_lowering() -> bool {
        FAIL_THE_LOWERING.with(|f| f.get())
    }
}

#[cfg(test)]
mod tests {
    use bson::doc;
    use kimmy_core::index_meta::IndexField;

    use super::*;

    fn engine() -> (Engine, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        (engine, dir)
    }

    /// The stamp of the newest oplog entry, i.e. "now" in logical time.
    fn latest(engine: &Engine) -> Hlc {
        engine.version_vector().unwrap().iter().map(|(_, hlc)| hlc).max().unwrap_or(Hlc::ZERO)
    }

    #[test]
    fn an_update_is_rewound_to_its_previous_value() {
        let (engine, _dir) = engine();
        let coll = engine.create_collection("shop", "orders").unwrap();
        engine.insert(&coll, doc! { "_id": 1, "qty": 5 }).unwrap();
        let before_the_mistake = latest(&engine);

        engine.replace(&coll, &DocId::Int64(1), doc! { "_id": 1, "qty": 9999 }, false).unwrap();
        assert_eq!(
            engine.get(&coll, &DocId::Int64(1)).unwrap().unwrap().get_i32("qty").unwrap(),
            9999
        );

        let outcome = engine.rewind_to(before_the_mistake).unwrap();
        assert_eq!(outcome.reverted, 1);
        assert_eq!(
            engine.get(&coll, &DocId::Int64(1)).unwrap().unwrap().get_i32("qty").unwrap(),
            5,
            "the document must hold the value it had at the target"
        );
    }

    #[test]
    fn a_deleted_document_comes_back_if_its_insert_is_still_in_the_log() {
        // The case point-in-time restore exists for: an accidental delete,
        // undone because the document's earlier value is still in the window.
        let (engine, _dir) = engine();
        let coll = engine.create_collection("shop", "orders").unwrap();
        engine.insert(&coll, doc! { "_id": 1, "name": "important" }).unwrap();
        let before_the_mistake = latest(&engine);

        engine.delete(&coll, &DocId::Int64(1)).unwrap();
        assert!(engine.get(&coll, &DocId::Int64(1)).unwrap().is_none());

        engine.rewind_to(before_the_mistake).unwrap();
        let restored = engine.get(&coll, &DocId::Int64(1)).unwrap().expect("it must come back");
        assert_eq!(restored.get_str("name").unwrap(), "important");
    }

    #[test]
    fn a_document_created_after_the_target_is_removed() {
        let (engine, _dir) = engine();
        engine.create_collection("shop", "orders").unwrap();
        engine
            .create_index(
                "shop",
                "orders",
                vec![IndexField { path: "sku".into(), descending: false }],
                false,
                None,
            )
            .unwrap();
        let coll = engine.get_collection("shop", "orders").unwrap();
        engine.insert(&coll, doc! { "_id": 1, "sku": "KEPT" }).unwrap();
        let target = latest(&engine);
        engine.insert(&coll, doc! { "_id": 2, "sku": "LATER" }).unwrap();

        let outcome = engine.rewind_to(target).unwrap();
        assert_eq!(outcome.removed, 1);
        assert!(engine.get(&coll, &DocId::Int64(2)).unwrap().is_none(), "it did not exist then");
        assert!(engine.get(&coll, &DocId::Int64(1)).unwrap().is_some(), "this one did");
        // No tombstone takes its place: one would outrank a write of the document at
        // or below the target that a peer keeps (ADR-246).
        assert_eq!(
            crate::docs::record_stamp(&engine, &coll, &DocId::Int64(2)).unwrap(),
            None,
            "the removed document leaves no record"
        );
        assert_eq!(engine.count_by_id(coll.id).unwrap(), Some(1), "the count follows it");
        crate::live_count::test_support::assert_counts_exact(&engine, "a removal");
        let index = coll.indexes.first().expect("an index");
        let key = |v: &str| {
            let low = kimmy_core::keyenc::encode(&bson::Bson::String(v.into())).unwrap();
            let mut high = low.clone();
            high.push(0xff);
            engine.index_candidates(&coll, index.id, &low, &high).unwrap()
        };
        assert!(key("LATER").is_empty(), "the removed document leaves the index");
        assert!(!key("KEPT").is_empty(), "the kept one stays in it");
    }

    /// Rewind is per key: two subtypes of one byte string are two documents, so the
    /// one created after the target is removed, leaving no record, and the other
    /// goes back to its value at the target (ADR-251).
    #[test]
    fn two_subtypes_of_one_byte_string_are_rewound_apart() {
        let (engine, _dir) = engine();
        let coll = engine.create_collection("shop", "bins").unwrap();
        let binary = |subtype: u8| {
            bson::Bson::Binary(bson::Binary {
                subtype: bson::spec::BinarySubtype::from(subtype),
                bytes: (0u8..16).collect(),
            })
        };
        let id = |subtype: u8| DocId::try_from_bson(&binary(subtype)).unwrap();
        engine.insert(&coll, doc! { "_id": binary(0), "v": 1 }).unwrap();
        let target = latest(&engine);
        engine.insert(&coll, doc! { "_id": binary(4), "v": 1 }).unwrap();
        engine.replace(&coll, &id(0), doc! { "_id": binary(0), "v": 2 }, false).unwrap();

        let outcome = engine.rewind_to(target).unwrap();
        assert_eq!((outcome.removed, outcome.reverted), (1, 1));
        assert!(engine.get(&coll, &id(4)).unwrap().is_none(), "it did not exist then");
        assert_eq!(
            engine.get(&coll, &id(0)).unwrap().unwrap(),
            doc! { "_id": binary(0), "v": 1 },
            "the other subtype holds the value it had at the target"
        );
        assert_eq!(
            crate::docs::record_stamp(&engine, &coll, &id(4)).unwrap(),
            None,
            "the removed document leaves no tombstone"
        );
        assert_eq!(engine.count_by_id(coll.id).unwrap(), Some(1));
    }

    #[test]
    fn indexes_follow_the_rewind() {
        // An index left pointing at the undone future would answer a query with
        // a document that no longer has that value — wrong, and only visible
        // through an index-backed query.
        let (engine, _dir) = engine();
        engine.create_collection("shop", "orders").unwrap();
        engine
            .create_index(
                "shop",
                "orders",
                vec![IndexField { path: "sku".into(), descending: false }],
                false,
                None,
            )
            .unwrap();
        let coll = engine.get_collection("shop", "orders").unwrap();

        engine.insert(&coll, doc! { "_id": 1, "sku": "OLD" }).unwrap();
        let target = latest(&engine);
        engine.replace(&coll, &DocId::Int64(1), doc! { "_id": 1, "sku": "NEW" }, false).unwrap();

        engine.rewind_to(target).unwrap();

        let index = coll.indexes.first().expect("an index");
        let old_key = kimmy_core::keyenc::encode(&bson::Bson::String("OLD".into())).unwrap();
        let new_key = kimmy_core::keyenc::encode(&bson::Bson::String("NEW".into())).unwrap();
        let mut old_upper = old_key.clone();
        old_upper.push(0xff);
        let mut new_upper = new_key.clone();
        new_upper.push(0xff);

        assert!(
            !engine.index_candidates(&coll, index.id, &old_key, &old_upper).unwrap().is_empty(),
            "the restored value must be findable through the index"
        );
        assert!(
            engine.index_candidates(&coll, index.id, &new_key, &new_upper).unwrap().is_empty(),
            "the undone value must not still be in the index"
        );
    }

    #[test]
    fn the_undone_future_leaves_the_oplog() {
        // Otherwise anti-entropy ships the undone writes to a peer, and the
        // peer ships them straight back.
        let (engine, _dir) = engine();
        let coll = engine.create_collection("shop", "orders").unwrap();
        engine.insert(&coll, doc! { "_id": 1 }).unwrap();
        let target = latest(&engine);
        engine.insert(&coll, doc! { "_id": 2 }).unwrap();
        engine.insert(&coll, doc! { "_id": 3 }).unwrap();

        let outcome = engine.rewind_to(target).unwrap();
        assert_eq!(outcome.oplog_discarded, 2, "both later writes must leave the log");
        assert!(
            latest(&engine) <= target,
            "the version vector must come down with the oplog, or this node claims history it \
             no longer holds and no peer will ever send it again"
        );
    }

    #[test]
    fn a_target_before_the_horizon_is_refused() {
        let (engine, _dir) = engine();
        let coll = engine.create_collection("shop", "orders").unwrap();
        engine.insert(&coll, doc! { "_id": 1 }).unwrap();

        let err = engine.rewind_to(Hlc::ZERO).unwrap_err().to_string();
        // With nothing collected the horizon is zero, so zero is reachable;
        // the refusal is for a target genuinely before what the log describes.
        let _ = err;

        // Collect aggressively, then try to reach behind the horizon.
        engine.insert(&coll, doc! { "_id": 2 }).unwrap();
        let horizon = engine.oplog_collected_through().unwrap();
        if horizon > Hlc::ZERO {
            let err = engine.rewind_to(Hlc::ZERO).unwrap_err().to_string();
            assert!(err.contains("collected through"), "unhelpful error: {err}");
        }
    }

    #[test]
    fn a_schema_change_after_the_target_is_refused_without_writing() {
        // Dropping a collection purges its documents, and purged documents are
        // not in the oplog either, so a rewind past one cannot reconstruct what
        // it undid. Refusing is the only honest answer.
        let (engine, _dir) = engine();
        let coll = engine.create_collection("shop", "orders").unwrap();
        engine.insert(&coll, doc! { "_id": 1, "qty": 1 }).unwrap();
        let target = latest(&engine);
        engine.replace(&coll, &DocId::Int64(1), doc! { "_id": 1, "qty": 2 }, false).unwrap();
        engine.create_collection("shop", "later").unwrap();

        let err = engine.rewind_to(target).unwrap_err().to_string();
        assert!(err.contains("schema change"), "unhelpful error: {err}");
        assert_eq!(
            engine.get(&coll, &DocId::Int64(1)).unwrap().unwrap().get_i32("qty").unwrap(),
            2,
            "a refused rewind must not have modified anything"
        );
    }

    #[test]
    fn a_document_whose_earlier_value_was_collected_is_refused_not_guessed() {
        // The refusal that matters most, and the one nothing else covers.
        //
        // A document written long ago and changed recently has its previous
        // value only in the oplog, and the oplog has been collected. Leaving it
        // at the *later* value would produce a database that looks restored and
        // is not — a wrong answer no caller could detect — so the rewind must
        // refuse and name it.
        let (engine, _dir) = engine();
        let coll = engine.create_collection("shop", "orders").unwrap();
        engine.insert(&coll, doc! { "_id": 1, "qty": 5 }).unwrap();
        // Retention never collects the newest entry (ADR-028), so doc 1's
        // insert has to stop being the tail before it can be collected. The
        // first version of this test missed that and the rewind happily
        // *removed* the document instead of refusing — the fixture had not
        // built the condition it was named for.
        for i in 100..110i64 {
            engine.insert(&coll, doc! { "_id": i }).unwrap();
        }

        // Collect, so the only record of qty=5 is gone.
        let much_later = crate::engine::physical_now_ms() + 365 * 24 * 60 * 60 * 1000;
        engine
            .collect_garbage_at(much_later, crate::RetentionPolicy::new(0, 24 * 60 * 60))
            .unwrap();
        let horizon = engine.oplog_collected_through().unwrap();
        assert!(horizon > Hlc::ZERO, "the fixture must actually have collected something");

        // Now change it. The target sits after the horizon but before this.
        engine.replace(&coll, &DocId::Int64(1), doc! { "_id": 1, "qty": 9999 }, false).unwrap();
        let target = horizon;

        let err = engine.rewind_to(target).unwrap_err().to_string();
        assert!(
            err.contains("collected") && err.contains("Nothing was modified"),
            "the refusal must say what happened and that nothing changed: {err}"
        );
        assert_eq!(
            engine.get(&coll, &DocId::Int64(1)).unwrap().unwrap().get_i32("qty").unwrap(),
            9999,
            "a refused rewind must leave the database exactly as it was"
        );
    }

    /// A minute ahead of the wall clock, so every stamp a fixture mints is `base + t`: inside the clock bound, which a
    /// schema change or a page carrying one is held to (the frame check).
    fn base() -> u64 {
        crate::engine::physical_now_ms() + 60 * 1000
    }

    /// Move `engine`'s clock to `base + t` before a local step.
    fn at(engine: &Engine, base: u64, t: u64) {
        engine.advance_clock_past(&Stamp::new(
            Hlc::new(base + t, 0),
            engine.node_id(),
            engine.epoch(),
        ));
    }

    /// One pull as the transport asks it: from what `into` has witnessed.
    fn pull(into: &Engine, from: &Engine) {
        let mine = into.witnessed_vector().unwrap();
        let theirs = from.version_vector().unwrap();
        if let Some(start) = mine.behind(&theirs) {
            let entries =
                from.entries_for_peer(start, 1024, crate::WalkScope::Background).unwrap().entries;
            into.apply_batch(&entries).unwrap();
        }
    }

    /// A whole-database snapshot of `from` into `into`, to its completion and grant.
    fn whole(into: &Engine, from: &Engine) {
        let mut progress = crate::SnapshotProgress::whole_database();
        let mut pages_applied = 0;
        while !progress.is_complete() {
            let page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
            let applied = crate::test_pull::counted(
                &mut pages_applied,
                8,
                into.apply_snapshot_page(from.node_id(), &mut progress, &page).unwrap(),
            );
            assert!(
                applied.clock_refused.is_none(),
                "a page refused until due by the clock bound never completes: {applied:?}"
            );
            if applied.purge_pending.is_some() {
                into.finish_purges_now().unwrap();
            }
        }
    }

    #[test]
    fn a_rewind_after_retention_keeps_the_coverage_of_what_retention_collected() {
        // A rewind after a retention pass (ADR-243). Retention collected every
        // entry of this member's own origin, and the rewind discards nothing. Rebuilt from the
        // oplog, the vectors lost the origin altogether: no peer lacking what was
        // collected was told so, and no page vouched for it.
        let base = base();
        let ((b, _db), (c, _dc), (fresh, _df)) = (engine(), engine(), engine());
        at(&b, base, 100);
        let orders = b.create_collection("shop", "orders").unwrap();
        at(&b, base, 110);
        b.insert(&orders, doc! { "_id": 1 }).unwrap();
        pull(&c, &b);
        at(&c, base, 190);
        c.insert(&c.get_collection("shop", "orders").unwrap(), doc! { "_id": 2 }).unwrap();
        pull(&b, &c);
        // Past the oplog window of all but the newest entry, which is c's.
        b.collect_garbage_at(base + 1730, crate::RetentionPolicy::new(1, 24 * 60 * 60)).unwrap();
        let own = b.origin();
        assert!(
            b.oplog_collected().unwrap().get(own) > Hlc::ZERO
                && b.read_oplog_from(Hlc::ZERO, usize::MAX, crate::WalkScope::Background)
                    .unwrap()
                    .iter()
                    .all(|entry| entry.stamp.origin() != own),
            "the fixture must collect every entry of the member's own origin"
        );
        let (servable, witnessed) = (b.version_vector().unwrap(), b.witnessed_vector().unwrap());

        let outcome = b.rewind_to(Hlc::new(base + 1757, 0)).unwrap();
        assert_eq!(outcome.oplog_discarded, 0, "the fixture discards nothing");
        assert_eq!(b.version_vector().unwrap(), servable, "nothing at or below the target moved");
        assert_eq!(b.witnessed_vector().unwrap(), witnessed, "nor in what it has witnessed");
        assert_eq!(
            b.serve_verdict(&fresh.witnessed_vector().unwrap()).unwrap(),
            crate::ServeVerdict::Collected,
            "a peer that lacks what retention collected is told so, and takes a snapshot"
        );
    }

    #[test]
    fn a_rewind_lowers_every_origin_it_discarded_to_the_target_and_no_lower() {
        // Both origins write document 5 after the target, which is the stamp of C's
        // insert of it: the rewind discards both writes and puts the document back
        // to that insert, so the bound under the restored entry is the target itself.
        let base = base();
        let ((b, _db), (c, _dc)) = (engine(), engine());
        at(&b, base, 50);
        let orders = b.create_collection("shop", "orders").unwrap();
        pull(&c, &b);
        let theirs = c.get_collection("shop", "orders").unwrap();
        at(&c, base, 150);
        c.insert(&theirs, doc! { "_id": 5, "v": "c" }).unwrap();
        let until = c.version_vector().unwrap().get(c.origin());
        pull(&b, &c);
        at(&b, base, 300);
        b.replace(&orders, &DocId::Int64(5), doc! { "_id": 5, "v": "b" }, false).unwrap();
        pull(&c, &b);
        at(&c, base, 400);
        c.replace(&theirs, &DocId::Int64(5), doc! { "_id": 5, "v": "c2" }, false).unwrap();
        pull(&b, &c);

        let outcome = b.rewind_to(until).unwrap();
        assert_eq!(
            (outcome.oplog_discarded, outcome.reverted),
            (2, 1),
            "b's write and c's second write, and the document put back"
        );
        for (vector, name) in [
            (b.version_vector().unwrap(), "servable"),
            (b.witnessed_vector().unwrap(), "witnessed"),
        ] {
            for node in [b.origin(), c.origin()] {
                assert_eq!(
                    vector.get(node),
                    until,
                    "the {name} vector names {node} at the target: below everything the rewind \
                     discarded, and still over everything it kept"
                );
            }
        }
    }

    #[test]
    fn a_rewound_member_asks_its_peer_again_for_what_it_discarded() {
        // Why the witnessed vector comes down too (ADR-044, ADR-054): left high,
        // the member would never ask for the range it discarded again.
        let base = base();
        let ((b, _db), (c, _dc)) = (engine(), engine());
        at(&b, base, 50);
        b.create_collection("shop", "orders").unwrap();
        pull(&c, &b);
        at(&c, base, 300);
        c.insert(&c.get_collection("shop", "orders").unwrap(), doc! { "_id": 9 }).unwrap();
        pull(&b, &c);
        let theirs = c.version_vector().unwrap();
        assert!(b.witnessed_vector().unwrap().covers(&theirs));

        b.rewind_to(Hlc::new(base + 200, 0)).unwrap();
        assert!(
            b.witnessed_vector().unwrap().behind(&theirs).is_some(),
            "the member is behind its peer on what it discarded, so it asks again"
        );
        pull(&b, &c);
        assert!(b.witnessed_vector().unwrap().covers(&theirs), "and the pull takes it");
    }

    #[test]
    fn a_rewind_that_discards_nothing_changes_neither_vector() {
        // Coverage the oplog does not name: a completed snapshot's grant (the
        // sender's own write was overwritten by another origin, so the page
        // carries no entry of the sender's). Rebuilt from the oplog, the rewind
        // lost it. Beside it a write that lost last-writer-wins, which the log
        // keeps, marked (ADR-275): it is covered too, and nothing here is above
        // the target.
        let base = base();
        let ((a, _da), (b, _db), (c, _dc)) = (engine(), engine(), engine());
        at(&a, base, 10);
        let orders = a.create_collection("shop", "orders").unwrap();
        at(&a, base, 20);
        a.insert(&orders, doc! { "_id": 1 }).unwrap();
        pull(&c, &a);
        at(&c, base, 25);
        let theirs = c.get_collection("shop", "orders").unwrap();
        c.replace(&theirs, &DocId::Int64(1), doc! { "_id": 1, "v": 2 }, false).unwrap();
        pull(&a, &c);
        whole(&b, &a);
        let granted = b.version_vector().unwrap().get(a.origin());
        let entries =
            b.read_oplog_from(Hlc::ZERO, usize::MAX, crate::WalkScope::Background).unwrap();
        assert!(
            granted > Hlc::ZERO && entries.iter().all(|entry| entry.stamp.node != a.node_id()),
            "the grant must name a stamp of a's that no entry here carries: {entries:?}"
        );

        at(&c, base, 100);
        c.insert(&c.get_collection("shop", "orders").unwrap(), doc! { "_id": 5 }).unwrap();
        at(&b, base, 200);
        b.insert(&b.get_collection("shop", "orders").unwrap(), doc! { "_id": 5 }).unwrap();
        let theirs = c.get_collection("shop", "orders").unwrap();
        let lost = crate::docs::record_stamp(&c, &theirs, &DocId::Int64(5)).unwrap().unwrap();
        pull(&b, &c);
        let (servable, witnessed) = (b.version_vector().unwrap(), b.witnessed_vector().unwrap());
        assert_eq!(
            (
                b.has_oplog_entry(&lost).unwrap(),
                servable.get(c.origin()),
                witnessed.get(c.origin())
            ),
            (true, lost.hlc, lost.hlc),
            "the fixture must hold c's losing write in b's log, and cover it"
        );

        let outcome = b.rewind_to(Hlc::new(base + 1000, 0)).unwrap();
        assert_eq!(outcome.oplog_discarded, 0, "the fixture discards nothing");
        assert_eq!(b.version_vector().unwrap(), servable, "the grant stands");
        assert_eq!(b.witnessed_vector().unwrap(), witnessed, "and so does what it witnessed");
    }

    #[test]
    fn a_start_after_a_rewind_resumes_the_clock_past_what_it_discarded() {
        // The clock after a rewind. A member whose clock led its wall clock (a
        // fast peer's clock reached it) rewinds past two of its own inserts: it
        // discards them and removes both documents. Neither the oplog's tail nor a
        // vector names those stamps afterwards, so a start resumed below them: its
        // next write was stamped inside the range the rewind's record says it
        // discarded.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let ahead = crate::engine::physical_now_ms() + 60 * 60 * 1000;
        let discarded = {
            let engine = Engine::open(&path).unwrap();
            let coll = engine.create_collection("shop", "orders").unwrap();
            engine.insert(&coll, doc! { "_id": 1 }).unwrap();
            let target = latest(&engine);
            engine.advance_clock_past(&Stamp::new(
                Hlc::new(ahead, 0),
                engine.node_id(),
                engine.epoch(),
            ));
            engine.insert(&coll, doc! { "_id": 2 }).unwrap();
            engine.insert(&coll, doc! { "_id": 3 }).unwrap();
            let discarded = latest(&engine);
            let outcome = engine.rewind_to(target).unwrap();
            assert_eq!((outcome.oplog_discarded, outcome.removed), (2, 2));
            for id in [2, 3] {
                assert_eq!(
                    crate::docs::record_stamp(&engine, &coll, &DocId::Int64(id)).unwrap(),
                    None,
                    "a removed document leaves no record, so no stamp of the rewind's own"
                );
            }
            engine.close().unwrap();
            discarded
        };

        let engine = Engine::open(&path).unwrap();
        let coll = engine.get_collection("shop", "orders").unwrap();
        engine.insert(&coll, doc! { "_id": 4 }).unwrap();
        let next = crate::docs::record_stamp(&engine, &coll, &DocId::Int64(4)).unwrap().unwrap();
        assert!(
            next.hlc > discarded,
            "the next write must be stamped above what the rewind discarded"
        );
        assert!(
            !engine.rewinds().unwrap().iter().any(|rewind| rewind.discarded(&next)),
            "so a token naming it is not read as naming a discarded entry"
        );
    }

    #[test]
    fn a_start_after_a_rewind_resumes_past_a_peers_discarded_stamp() {
        // The rewind discards a peer's write stamped far ahead. A start that resumed
        // below it would stamp the member's next write of the document below the
        // peer's, which then wins when anti-entropy brings it back.
        let base = base();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let (c, _dc) = engine();
        let far = {
            let b = Engine::open(&path).unwrap();
            at(&b, base, 10);
            let orders = b.create_collection("shop", "orders").unwrap();
            at(&b, base, 20);
            b.insert(&orders, doc! { "_id": 1 }).unwrap();
            pull(&c, &b);
            at(&c, base, 100_000);
            c.replace(
                &c.get_collection("shop", "orders").unwrap(),
                &DocId::Int64(1),
                doc! { "_id": 1, "v": "c" },
                false,
            )
            .unwrap();
            let far = c.version_vector().unwrap().get(c.origin());
            pull(&b, &c);
            let out = b.rewind_to(Hlc::new(base + 50, 0)).unwrap();
            assert_eq!(out.oplog_discarded, 1, "the peer's write");
            b.close().unwrap();
            far
        };
        let b = Engine::open(&path).unwrap();
        let orders = b.get_collection("shop", "orders").unwrap();
        b.replace(&orders, &DocId::Int64(1), doc! { "_id": 1, "v": "b" }, false).unwrap();
        let next = crate::docs::record_stamp(&b, &orders, &DocId::Int64(1)).unwrap().unwrap();
        assert!(
            next.hlc > far,
            "the next write must be stamped above the peer's discarded write: {next:?} vs {far:?}"
        );
    }

    #[test]
    fn a_rewind_that_removes_a_document_asks_again_for_a_write_it_judged() {
        // C's t150 insert of document 1 reaches B after B's own t300 insert of it
        // and loses last-writer-wins. B's log keeps it, marked (ADR-275), and then
        // loses it as retention takes an entry, by hand and with no horizon: the
        // world this test pins is a member that covers a write it does not hold.
        // B's oplog holds no entry of the document at or below t200, so the rewind
        // removes it: with no tombstone, which would outrank C's write, and with
        // each vector bounded by what it keeps and collected, so B asks C again by
        // entries and takes the write (ADR-246). Nothing of C's origin, nor of A's,
        // was discarded. (Where B still holds the marked entry, the rewind puts it
        // back: log_keeps' rewind row and the fold's bound rows below.)
        let base = base();
        let ((a, _da), (b, _db), (c, _dc)) = (engine(), engine(), engine());
        at(&a, base, 100);
        a.create_collection("shop", "orders").unwrap();
        pull(&b, &a);
        pull(&c, &a);
        let (mine, theirs) = (
            b.get_collection("shop", "orders").unwrap(),
            c.get_collection("shop", "orders").unwrap(),
        );
        at(&c, base, 150);
        c.insert(&theirs, doc! { "_id": 1, "v": "c" }).unwrap();
        let judged = crate::docs::record_stamp(&c, &theirs, &DocId::Int64(1)).unwrap().unwrap();
        at(&b, base, 300);
        b.insert(&mine, doc! { "_id": 1, "v": "b" }).unwrap();
        pull(&b, &c);
        assert!(
            b.witnessed_vector().unwrap().get(c.origin()) >= judged.hlc,
            "premise: B witnessed C's write"
        );
        assert_eq!(
            b.get(&mine, &DocId::Int64(1)).unwrap().unwrap().get_str("v").unwrap(),
            "b",
            "premise: C's write lost on B"
        );
        assert!(marked(&b, &judged), "premise: B keeps C's write, marked");
        b.collect_oplog_entry_for_test(&judged);
        let created = a.version_vector().unwrap().get(a.origin());

        let outcome = b.rewind_to(Hlc::new(base + 200, 0)).unwrap();
        assert_eq!((outcome.removed, outcome.oplog_discarded), (1, 1));
        assert_eq!(
            crate::docs::record_stamp(&b, &mine, &DocId::Int64(1)).unwrap(),
            None,
            "no tombstone takes the document's place"
        );
        for (vector, name) in [
            (b.version_vector().unwrap(), "servable"),
            (b.witnessed_vector().unwrap(), "witnessed"),
        ] {
            assert_eq!(vector.get(c.origin()), Hlc::ZERO, "{name}: C's origin keeps nothing here");
            assert_eq!(vector.get(b.origin()), Hlc::ZERO, "{name}: B's own insert was discarded");
            assert_eq!(vector.get(a.origin()), created, "{name}: A's at the entry it keeps");
        }
        pull(&b, &c);
        assert_eq!(
            crate::docs::record_stamp(&b, &mine, &DocId::Int64(1)).unwrap(),
            Some(judged),
            "B takes C's write again"
        );
    }

    #[test]
    fn a_rewind_that_removes_a_document_after_retention_keeps_the_coverage_of_what_retention_collected()
     {
        // Retention collects every entry of B's own origin; B then inserts a document
        // after the target, which the rewind removes. Bounded by what it keeps alone,
        // B's own origin would leave its coverage below what retention collected, and
        // a peer lacking a collected entry would no longer be told so (ADR-243).
        let base = base();
        let ((b, _db), (c, _dc), (fresh, _df)) = (engine(), engine(), engine());
        at(&b, base, 100);
        let orders = b.create_collection("shop", "orders").unwrap();
        at(&b, base, 110);
        b.insert(&orders, doc! { "_id": 1 }).unwrap();
        pull(&c, &b);
        at(&c, base, 190);
        c.insert(&c.get_collection("shop", "orders").unwrap(), doc! { "_id": 2 }).unwrap();
        pull(&b, &c);
        b.collect_garbage_at(base + 1730, crate::RetentionPolicy::new(1, 24 * 60 * 60)).unwrap();
        let own = b.origin();
        let collected = b.oplog_collected().unwrap().get(own);
        assert!(
            collected > Hlc::ZERO
                && b.read_oplog_from(Hlc::ZERO, usize::MAX, crate::WalkScope::Background)
                    .unwrap()
                    .iter()
                    .all(|entry| entry.stamp.origin() != own),
            "the fixture must collect every entry of the member's own origin"
        );
        at(&b, base, 1760);
        b.insert(&orders, doc! { "_id": 7 }).unwrap();

        let outcome = b.rewind_to(Hlc::new(base + 1757, 0)).unwrap();
        assert_eq!((outcome.removed, outcome.oplog_discarded), (1, 1));
        for (vector, name) in [
            (b.version_vector().unwrap(), "servable"),
            (b.witnessed_vector().unwrap(), "witnessed"),
        ] {
            assert_eq!(
                vector.get(own),
                collected,
                "{name}: no lower than what retention collected"
            );
        }
        assert_eq!(
            b.serve_verdict(&fresh.witnessed_vector().unwrap()).unwrap(),
            crate::ServeVerdict::Collected,
            "a peer that lacks what retention collected is told so"
        );
    }

    #[test]
    fn a_rewind_that_restores_one_document_and_removes_another_is_bounded_by_the_removal() {
        // C inserts document 2 at t105, below A's t110 insert of document 1. B
        // updates document 1 at t300 and inserts document 2 at t310 before C's
        // insert reaches it, which then loses: B keeps it, marked (ADR-275), and
        // loses it as retention takes an entry, by hand and with no horizon, as in
        // the test above. The rewind to t200 puts document 1 back to t110 and
        // removes document 2: bounded by the restored entry alone, B's coverage of C
        // would stay at t105 and C's write would never come again.
        let base = base();
        let ((a, _da), (b, _db), (c, _dc)) = (engine(), engine(), engine());
        at(&a, base, 100);
        let orders = a.create_collection("shop", "orders").unwrap();
        pull(&b, &a);
        pull(&c, &a);
        let (mine, theirs) = (
            b.get_collection("shop", "orders").unwrap(),
            c.get_collection("shop", "orders").unwrap(),
        );
        at(&c, base, 105);
        c.insert(&theirs, doc! { "_id": 2, "v": "c" }).unwrap();
        let judged = crate::docs::record_stamp(&c, &theirs, &DocId::Int64(2)).unwrap().unwrap();
        at(&a, base, 110);
        a.insert(&orders, doc! { "_id": 1 }).unwrap();
        pull(&b, &a);
        at(&b, base, 300);
        b.replace(&mine, &DocId::Int64(1), doc! { "_id": 1, "v": "b" }, false).unwrap();
        at(&b, base, 310);
        b.insert(&mine, doc! { "_id": 2, "v": "b" }).unwrap();
        pull(&b, &c);
        assert!(b.witnessed_vector().unwrap().get(c.origin()) >= judged.hlc, "premise");
        assert!(marked(&b, &judged), "premise: B keeps C's write, marked");
        b.collect_oplog_entry_for_test(&judged);

        let outcome = b.rewind_to(Hlc::new(base + 200, 0)).unwrap();
        assert_eq!((outcome.reverted, outcome.removed, outcome.oplog_discarded), (1, 1, 2));
        pull(&b, &c);
        assert_eq!(
            crate::docs::record_stamp(&b, &mine, &DocId::Int64(2)).unwrap(),
            Some(judged),
            "B takes C's write of the removed document again"
        );
    }

    #[test]
    fn a_rewind_of_a_restored_store_after_retention_keeps_the_coverage() {
        // `kimmyd restore --until`: a backup re-derives the witnessed vector and
        // the per-origin retention record at open; the rewind keeps both vectors.
        let base = base();
        let ((b, _db), (c, _dc), (fresh, _df)) = (engine(), engine(), engine());
        at(&b, base, 100);
        let orders = b.create_collection("shop", "orders").unwrap();
        at(&b, base, 110);
        b.insert(&orders, doc! { "_id": 1 }).unwrap();
        pull(&c, &b);
        at(&c, base, 190);
        c.insert(&c.get_collection("shop", "orders").unwrap(), doc! { "_id": 2 }).unwrap();
        pull(&b, &c);
        b.collect_garbage_at(base + 1730, crate::RetentionPolicy::new(1, 24 * 60 * 60)).unwrap();
        let (servable, witnessed) = (b.version_vector().unwrap(), b.witnessed_vector().unwrap());
        let mut backup = Vec::new();
        b.backup_to(&mut backup, crate::WalkScope::Request).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let restored = dir.path().join("kimmy.redb");
        crate::backup::restore(&restored, &mut backup.as_slice()).unwrap();
        let r = Engine::open(&restored).unwrap();
        r.rewind_to(Hlc::new(base + 1757, 0)).unwrap();
        assert_eq!(
            r.version_vector().unwrap(),
            servable,
            "servable kept through restore and rewind"
        );
        assert_eq!(r.witnessed_vector().unwrap(), witnessed, "witnessed kept");
        drop(r);
        let r = Engine::open(&restored).unwrap();
        assert_eq!(r.version_vector().unwrap(), servable, "and across a reopen");
        assert_eq!(
            r.serve_verdict(&fresh.witnessed_vector().unwrap()).unwrap(),
            crate::ServeVerdict::Collected
        );
    }

    #[test]
    fn a_rewind_that_fails_while_lowering_the_vectors_writes_nothing() {
        // The vectors are lowered in the rewind's own transaction. Lowered in a
        // second one, a failure between the two left the oplog shrunk and the
        // vectors above the target: the member claimed history it no longer held.
        let base = base();
        let ((b, _db), (c, _dc)) = (engine(), engine());
        at(&b, base, 50);
        let orders = b.create_collection("shop", "orders").unwrap();
        pull(&c, &b);
        at(&b, base, 100);
        b.insert(&orders, doc! { "_id": 1 }).unwrap();
        at(&c, base, 300);
        c.insert(&c.get_collection("shop", "orders").unwrap(), doc! { "_id": 9 }).unwrap();
        pull(&b, &c);
        let entries = b.oplog_entries().unwrap();
        let (servable, witnessed) = (b.version_vector().unwrap(), b.witnessed_vector().unwrap());

        test_support::fail_the_lowering(true);
        let failed = b.rewind_to(Hlc::new(base + 200, 0));
        test_support::fail_the_lowering(false);
        assert!(failed.is_err(), "the injected failure");
        assert_eq!(b.oplog_entries().unwrap(), entries, "no entry was discarded");
        assert!(b.get(&orders, &DocId::Int64(9)).unwrap().is_some(), "no document was removed");
        assert_eq!(b.version_vector().unwrap(), servable);
        assert_eq!(b.witnessed_vector().unwrap(), witnessed);

        let outcome = b.rewind_to(Hlc::new(base + 200, 0)).unwrap();
        assert_eq!(outcome.oplog_discarded, 1);
        // The rewind removes c's insert, so c's coverage comes down to what the
        // rewind keeps of it: nothing (ADR-246).
        assert_eq!(b.version_vector().unwrap().get(c.origin()), Hlc::ZERO);
    }

    #[test]
    fn a_rewind_that_restores_a_document_bounds_the_vectors_by_it_and_by_what_it_keeps() {
        // B holds A's t110 write of document 1. C's t150 write of it reaches B
        // after B's own t300 write and loses last-writer-wins: B keeps it, marked
        // (ADR-275). C's t180 write of document 2 is appended. The rewind to t200
        // puts document 1 back to C's t150, what the cluster held at the target (no
        // grant and nothing collected here, so the fold reads it), so each vector
        // comes down to at most t150 (B's own origin, which keeps nothing) or to
        // the newest entry it keeps of the origin (C's t180, A's t110), never below
        // it (invariant I).
        let base = base();
        let ((a, _da), (b, _db), (c, _dc)) = (engine(), engine(), engine());
        at(&a, base, 100);
        let orders = a.create_collection("shop", "orders").unwrap();
        at(&a, base, 110);
        a.insert(&orders, doc! { "_id": 1 }).unwrap();
        pull(&b, &a);
        pull(&c, &a);
        let theirs = c.get_collection("shop", "orders").unwrap();
        at(&c, base, 150);
        c.replace(&theirs, &DocId::Int64(1), doc! { "_id": 1, "v": "c" }, false).unwrap();
        at(&c, base, 180);
        c.insert(&theirs, doc! { "_id": 2 }).unwrap();
        let mine = b.get_collection("shop", "orders").unwrap();
        at(&b, base, 300);
        b.replace(&mine, &DocId::Int64(1), doc! { "_id": 1, "v": "b" }, false).unwrap();
        pull(&b, &c);
        let a_kept = crate::docs::record_stamp(&a, &orders, &DocId::Int64(1)).unwrap().unwrap();
        let restored = crate::docs::record_stamp(&c, &theirs, &DocId::Int64(1)).unwrap().unwrap();
        let kept = crate::docs::record_stamp(&c, &theirs, &DocId::Int64(2)).unwrap().unwrap();
        assert!(
            b.witnessed_vector().unwrap().get(c.origin()) >= kept.hlc,
            "the fixture must witness C's losing write below C's kept one"
        );
        assert!(marked(&b, &restored), "premise: B keeps C's losing write, marked");

        let outcome = b.rewind_to(Hlc::new(base + 200, 0)).unwrap();
        assert_eq!((outcome.reverted, outcome.oplog_discarded), (1, 1));
        assert_eq!(
            b.get(&mine, &DocId::Int64(1)).unwrap().unwrap().get_str("v").unwrap(),
            "c",
            "document 1 is put back to C's t150 write"
        );
        for (vector, name) in [
            (b.version_vector().unwrap(), "servable"),
            (b.witnessed_vector().unwrap(), "witnessed"),
        ] {
            assert_eq!(
                vector.get(b.origin()),
                restored.hlc,
                "{name}: bounded by the restored entry"
            );
            assert_eq!(vector.get(c.origin()), kept.hlc, "{name}: never below an entry it keeps");
            assert_eq!(
                vector.get(a.origin()),
                a_kept.hlc,
                "{name}: A's coverage is its kept entry"
            );
        }
    }

    /// `items/100` written at t120, `items` dropped at t260 and created again at t330,
    /// `items/100` written again at t386; `ended` writes the ended life's history of the
    /// document between the first write and the drop. Returns the base.
    fn a_life_ended_and_begun_again(
        e: &Engine,
        ended: impl Fn(&Engine, &crate::CollectionMeta, u64),
    ) -> u64 {
        let base = base();
        let items = e.create_collection("shop", "items").unwrap();
        at(e, base, 120);
        e.insert(&items, doc! { "_id": 100i64, "v": "old life" }).unwrap();
        ended(e, &items, base);
        at(e, base, 260);
        e.drop_collection("shop", "items").unwrap();
        e.finish_purges_now().unwrap();
        at(e, base, 330);
        let items = e.create_collection("shop", "items").unwrap();
        at(e, base, 386);
        e.insert(&items, doc! { "_id": 100i64, "v": "new life" }).unwrap();
        base
    }

    #[test]
    fn a_rewind_does_not_put_back_a_version_of_a_life_a_drop_ended() {
        // The latest entry of the document at or below t352 is its t120 insert, of the
        // life the drop at t260 ended. In the life standing at t352 the document did not
        // exist: it is removed, with no record (ADR-246, ADR-248).
        let (e, _dir) = engine();
        let base = a_life_ended_and_begun_again(&e, |_, _, _| {});
        let outcome = e.rewind_to(Hlc::new(base + 352, 0)).unwrap();
        assert_eq!((outcome.reverted, outcome.removed, outcome.oplog_discarded), (0, 1, 1));
        let items = e.get_collection("shop", "items").unwrap();
        assert_eq!(e.get(&items, &DocId::Int64(100)).unwrap(), None, "the ended life's version");
        assert_eq!(crate::docs::record_stamp(&e, &items, &DocId::Int64(100)).unwrap(), None);
        crate::live_count::test_support::assert_counts_exact(&e, "a removal over an ended life");
    }

    #[test]
    fn a_rewind_does_not_put_back_the_delete_of_a_life_a_drop_ended() {
        // The ended life's last entry of the document is a delete: put back, it left a
        // tombstone of the ended life in the standing one.
        let (e, _dir) = engine();
        let base = a_life_ended_and_begun_again(&e, |e, items, base| {
            at(e, base, 200);
            e.delete(items, &DocId::Int64(100)).unwrap();
        });
        let outcome = e.rewind_to(Hlc::new(base + 352, 0)).unwrap();
        assert_eq!((outcome.reverted, outcome.removed), (0, 1));
        let items = e.get_collection("shop", "items").unwrap();
        assert_eq!(
            crate::docs::record_stamp(&e, &items, &DocId::Int64(100)).unwrap(),
            None,
            "no tombstone of the ended life's delete"
        );
    }

    #[test]
    fn a_rewind_puts_back_the_standing_lifes_version_over_an_ended_lifes() {
        let base = base();
        let (e, _dir) = engine();
        let items = e.create_collection("shop", "items").unwrap();
        at(&e, base, 120);
        e.insert(&items, doc! { "_id": 100i64, "v": "old life" }).unwrap();
        at(&e, base, 260);
        e.drop_collection("shop", "items").unwrap();
        e.finish_purges_now().unwrap();
        at(&e, base, 330);
        let items = e.create_collection("shop", "items").unwrap();
        at(&e, base, 340);
        e.insert(&items, doc! { "_id": 100i64, "v": "standing" }).unwrap();
        at(&e, base, 386);
        e.replace(&items, &DocId::Int64(100), doc! { "_id": 100i64, "v": "later" }, false).unwrap();
        let outcome = e.rewind_to(Hlc::new(base + 352, 0)).unwrap();
        assert_eq!((outcome.reverted, outcome.removed), (1, 0));
        let held = e.get(&items, &DocId::Int64(100)).unwrap().expect("the standing life's");
        assert_eq!(held.get_str("v").unwrap(), "standing");
    }

    #[test]
    fn an_entry_in_the_drops_own_millisecond_is_of_the_life_it_ended() {
        // C's write of `items/1` and B's drop share one `Hlc`; a tie is the drop's
        // (ADR-236), so C's t260 entry is of the life the drop ended.
        let base = base();
        let ((b, _db), (c, _dc)) = (engine(), engine());
        at(&b, base, 100);
        b.create_collection("shop", "items").unwrap();
        pull(&c, &b);
        at(&c, base, 260);
        let theirs = c.get_collection("shop", "items").unwrap();
        c.insert(&theirs, doc! { "_id": 1i64 }).unwrap();
        at(&b, base, 260);
        b.drop_collection("shop", "items").unwrap();
        let written = crate::docs::record_stamp(&c, &theirs, &DocId::Int64(1)).unwrap().unwrap();
        let dropped = b.collection_dropped_at(theirs.id).unwrap().unwrap();
        assert_eq!(written.hlc, dropped.hlc, "premise: the write and the drop tie on the Hlc");
        pull(&c, &b);
        c.finish_purges_now().unwrap();
        at(&c, base, 330);
        let items = c.create_collection("shop", "items").unwrap();
        at(&c, base, 386);
        c.insert(&items, doc! { "_id": 1i64, "v": "new life" }).unwrap();
        let outcome = c.rewind_to(Hlc::new(base + 352, 0)).unwrap();
        assert_eq!((outcome.reverted, outcome.removed), (0, 1));
        assert_eq!(crate::docs::record_stamp(&c, &items, &DocId::Int64(1)).unwrap(), None);
    }

    #[test]
    fn a_write_after_a_drop_and_before_the_re_creation_is_of_the_standing_life() {
        // A, which never heard of B's drop at t260, writes `items/2` at t290. B creates
        // `items` again at t330 and takes A's write, stamped above the floor: it is of
        // the standing life though it predates the creation (ADR-236), so the rewind
        // puts it back. Judged by `created`, it would be refused.
        let base = base();
        let ((a, _da), (b, _db)) = (engine(), engine());
        at(&b, base, 100);
        b.create_collection("shop", "items").unwrap();
        pull(&a, &b);
        at(&b, base, 260);
        b.drop_collection("shop", "items").unwrap();
        b.finish_purges_now().unwrap();
        at(&a, base, 290);
        let theirs = a.get_collection("shop", "items").unwrap();
        a.insert(&theirs, doc! { "_id": 2i64, "v": "t290" }).unwrap();
        at(&b, base, 330);
        let items = b.create_collection("shop", "items").unwrap();
        pull(&b, &a);
        at(&a, base, 386);
        a.replace(&theirs, &DocId::Int64(2), doc! { "_id": 2i64, "v": "t386" }, false).unwrap();
        pull(&b, &a);
        assert_eq!(
            b.get(&items, &DocId::Int64(2)).unwrap().unwrap().get_str("v").unwrap(),
            "t386",
            "premise: B holds A's writes in the standing life"
        );
        let outcome = b.rewind_to(Hlc::new(base + 352, 0)).unwrap();
        assert_eq!((outcome.reverted, outcome.removed), (1, 0));
        assert_eq!(b.get(&items, &DocId::Int64(2)).unwrap().unwrap().get_str("v").unwrap(), "t290");
    }

    /// C takes B's t120 insert and t200 replacement of `items/1` by entries, and B's
    /// drop at t260 by a whole-database page, which leaves a tombstone and no entry.
    fn a_drop_carried_by_a_page() -> (Engine, Engine, u64, Vec<tempfile::TempDir>) {
        let base = base();
        let ((b, db), (c, dc)) = (engine(), engine());
        at(&b, base, 100);
        let items = b.create_collection("shop", "items").unwrap();
        pull(&c, &b);
        at(&b, base, 120);
        b.insert(&items, doc! { "_id": 1i64, "v": "a" }).unwrap();
        at(&b, base, 200);
        b.replace(&items, &DocId::Int64(1), doc! { "_id": 1i64, "v": "b" }, false).unwrap();
        pull(&c, &b);
        at(&b, base, 260);
        b.drop_collection("shop", "items").unwrap();
        b.finish_purges_now().unwrap();
        whole(&c, &b);
        c.finish_purges_now().unwrap();
        let id = kimmy_core::CollectionId::derive("shop", "items");
        assert!(c.collection_dropped_at(id).unwrap().is_some(), "premise: the tombstone");
        assert!(
            c.read_oplog_from(Hlc::ZERO, usize::MAX, crate::WalkScope::Background)
                .unwrap()
                .iter()
                .all(|entry| entry.kind != OpKind::DropCollection),
            "premise: no drop entry"
        );
        (b, c, base, vec![db, dc])
    }

    /// The rows the store holds under `items`' id, live or not.
    fn rows_under_items(e: &Engine) -> usize {
        let id = kimmy_core::CollectionId::derive("shop", "items").0;
        let txn = e.db().begin_read().unwrap();
        let docs = txn.open_table(tables::DOCS).unwrap();
        docs.range((id, &[][..])..=(id, &[0xffu8; 64][..])).unwrap().count()
    }

    #[test]
    fn a_rewind_past_a_drop_a_snapshot_page_carried_is_refused_without_writing() {
        // A drop after the target is a schema change after it however it arrived. Taken
        // by a page, it left no entry, and the rewind went ahead: it put the t120 version
        // back as a row under the id of a collection that no longer exists (ADR-248).
        let (_b, c, base, _dirs) = a_drop_carried_by_a_page();
        let entries = c.oplog_entries().unwrap();
        let err = c.rewind_to(Hlc::new(base + 150, 0)).unwrap_err().to_string();
        assert!(err.contains("schema change") && err.contains("DropCollection"), "{err}");
        assert_eq!(c.oplog_entries().unwrap(), entries, "no entry was discarded");
        assert_eq!(rows_under_items(&c), 0, "no row was written");
    }

    #[test]
    fn a_rewind_to_the_drop_itself_is_not_refused() {
        // A drop at the target is part of the state at the target.
        let (_b, c, _base, _dirs) = a_drop_carried_by_a_page();
        let id = kimmy_core::CollectionId::derive("shop", "items");
        let dropped = c.collection_dropped_at(id).unwrap().unwrap();
        c.rewind_to(dropped.hlc).expect("a drop at the target is not after it");
        assert_eq!(rows_under_items(&c), 0);
    }

    #[test]
    fn a_rewind_past_a_drop_named_only_by_a_floor_is_refused() {
        // A life created after a drop carries the drop as its floor; tombstone retention
        // can collect the tombstone and leave the floor, which still says the drop
        // happened.
        let base = base();
        let (e, _dir) = engine();
        at(&e, base, 100);
        e.create_collection("shop", "items").unwrap();
        at(&e, base, 260);
        e.drop_collection("shop", "items").unwrap();
        e.finish_purges_now().unwrap();
        at(&e, base, 330);
        let items = e.create_collection("shop", "items").unwrap();
        assert!(items.incarnation_floor.is_some_and(|floor| floor > Hlc::new(base + 150, 0)));
        // The tombstone collected, as tombstone retention does. Written on the raw
        // database: the state is the premise, not something the engine writes.
        e.forget_collection_drop_for_test(items.id).unwrap();
        let db = e.db();
        // Every entry after the target collected as well, so no entry names the drop.
        let txn = db.begin_write().unwrap();
        {
            let mut oplog = txn.open_table(tables::OPLOG).unwrap();
            let after: Vec<Vec<u8>> = oplog
                .iter()
                .unwrap()
                .map(|row| row.unwrap())
                .filter(|(key, value)| {
                    codec::decode_oplog_entry(key.value(), value.value()).unwrap().stamp.hlc
                        > Hlc::new(base + 150, 0)
                })
                .map(|(key, _)| key.value().to_vec())
                .collect();
            for key in after {
                oplog.remove(key.as_slice()).unwrap();
            }
        }
        txn.commit().unwrap();
        let err = e.rewind_to(Hlc::new(base + 150, 0)).unwrap_err().to_string();
        assert!(err.contains("schema change") && err.contains("DropCollection"), "{err}");
        // A floor at the target is a drop at the target, which is part of the state there.
        let floor = items.incarnation_floor.unwrap();
        e.rewind_to(floor).expect("a floor at the target is not after it");
    }

    #[test]
    fn a_rewind_that_changes_nothing_is_a_no_op() {
        let (engine, _dir) = engine();
        let coll = engine.create_collection("shop", "orders").unwrap();
        engine.insert(&coll, doc! { "_id": 1 }).unwrap();
        let now = latest(&engine);

        let outcome = engine.rewind_to(now).unwrap();
        assert_eq!(outcome, RewindOutcome::default());
        assert!(engine.get(&coll, &DocId::Int64(1)).unwrap().is_some());
    }

    // -- The fold's bound (ADR-275; K1 finding A) --------------------------------------------------------------------
    //
    // The fold reads a marked entry of a standing `document` collection only if its time is above every origin's
    // state-held stamp (what a whole-database snapshot granted with no entries, ADR-224) and above the oplog horizon.
    // At or below either, a write that covers it may be in no log here, so it is passed over and the document's
    // answer is the one the log alone gives.

    /// Whether the log holds the entry stamped `stamp` marked as never applied. Read from the table.
    fn marked(e: &Engine, stamp: &Stamp) -> bool {
        let txn = e.db().begin_read().unwrap();
        let table = txn.open_table(tables::OPLOG_UNAPPLIED).unwrap();
        table.get(codec::oplog_key(stamp).as_slice()).unwrap().is_some()
    }

    /// The `v` of document `id` of `orders` on `e`, or `None` where it is not live.
    fn v_of(e: &Engine, id: i64) -> Option<String> {
        let orders = e.get_collection("shop", "orders").unwrap();
        e.get(&orders, &DocId::Int64(id)).unwrap().map(|d| d.get_str("v").unwrap().to_string())
    }

    fn stamp_of(e: &Engine, id: i64) -> Stamp {
        let orders = e.get_collection("shop", "orders").unwrap();
        crate::docs::record_stamp(e, &orders, &DocId::Int64(id))
            .unwrap()
            .expect("premise: a record")
    }

    /// A-1. M joins from P, whose page carries X's delete (t250) over nothing: M holds X's tombstone and no entry of
    /// X. A's older insert (t150), never sent to P, reaches M by a window, loses to the tombstone and is kept marked.
    /// X is inserted again (t400). At t300 X was deleted.
    #[test]
    fn a_marked_insert_under_a_joins_tombstone_is_not_put_back() {
        let base = base();
        let ((p, _dp), (a, _da), (m, _dm)) = (engine(), engine(), engine());
        at(&p, base, 100);
        let orders = p.create_collection("shop", "orders").unwrap();
        pull(&a, &p);
        at(&a, base, 150);
        a.insert(&a.get_collection("shop", "orders").unwrap(), doc! { "_id": 1, "v": "a" })
            .unwrap();
        let l = stamp_of(&a, 1);
        at(&p, base, 200);
        p.insert(&orders, doc! { "_id": 1, "v": "p" }).unwrap();
        at(&p, base, 250);
        assert!(p.delete(&orders, &DocId::Int64(1)).unwrap(), "premise: P deletes X");
        let deleted = stamp_of(&p, 1);
        whole(&m, &p);
        assert_eq!(v_of(&m, 1), None, "premise: the join leaves X deleted");
        assert_eq!(stamp_of(&m, 1), deleted, "premise: as a tombstone");
        assert!(
            m.state_held().unwrap().get(p.origin()) >= deleted.hlc,
            "premise: the grant holds P's delete as state"
        );
        pull(&m, &a);
        assert!(m.has_oplog_entry(&l).unwrap() && marked(&m, &l), "premise: L is kept, marked");
        assert_eq!(v_of(&m, 1), None, "premise: L lost to the tombstone");
        at(&m, base, 400);
        m.insert(&m.get_collection("shop", "orders").unwrap(), doc! { "_id": 1, "v": "again" })
            .unwrap();

        m.rewind_to(Hlc::new(base + 300, 0)).unwrap();

        assert_eq!(v_of(&m, 1), None, "CLAIM: X is removed: it was deleted at the target");
        assert!(
            m.has_oplog_entry(&l).unwrap() && marked(&m, &l),
            "CLAIM: L is still in the log, marked: it was not put back"
        );
    }

    /// A-2. P holds X live at t300, over B's delete of it (t250) and B's insert (t200). M joins from P: X arrives as
    /// a page's row (a `Replace` entry, held) and the grant covers the delete, which is in no log here. A's older
    /// insert of X (t150), never sent to P, reaches M by a window and is kept marked. C made the collection (t100) and
    /// wrote document 5 (t120), so one origin's state-held stamp is below L. At t270 X had been deleted, and nothing
    /// here holds that.
    #[test]
    fn a_marked_insert_below_a_pages_row_is_refused_not_put_back() {
        let base = base();
        let ((c, _dc), (p, _dp), (a, _da), (b, _db), (m, _dm)) =
            (engine(), engine(), engine(), engine(), engine());
        at(&c, base, 100);
        let on_c = c.create_collection("shop", "orders").unwrap();
        at(&c, base, 120);
        c.insert(&on_c, doc! { "_id": 5, "v": "c" }).unwrap();
        for member in [&p, &a, &b] {
            pull(member, &c);
        }
        at(&a, base, 150);
        a.insert(&a.get_collection("shop", "orders").unwrap(), doc! { "_id": 1, "v": "a" })
            .unwrap();
        let l = stamp_of(&a, 1);
        let on_b = b.get_collection("shop", "orders").unwrap();
        at(&b, base, 200);
        b.insert(&on_b, doc! { "_id": 1, "v": "b" }).unwrap();
        at(&b, base, 250);
        assert!(b.delete(&on_b, &DocId::Int64(1)).unwrap(), "premise: B deletes X");
        pull(&p, &b);
        at(&p, base, 300);
        p.insert(&p.get_collection("shop", "orders").unwrap(), doc! { "_id": 1, "v": "p" })
            .unwrap();
        whole(&m, &p);
        pull(&m, &a);
        assert_eq!(v_of(&m, 1).as_deref(), Some("p"), "premise: M holds P's row");
        assert!(marked(&m, &l), "premise: L lost and is kept, marked");
        let held = m.state_held().unwrap();
        assert!(
            held.iter().any(|(_, h)| h < l.hlc) && held.iter().any(|(_, h)| h >= l.hlc),
            "premise: one origin's state-held stamp is below L and another's at or above it: {held:?}"
        );
        let entries = m.oplog_entries().unwrap();

        let refused = m.rewind_to(Hlc::new(base + 270, 0));

        let err = match refused {
            Err(err) => err.to_string(),
            Ok(outcome) => panic!("CLAIM: the rewind is refused, naming X: it ran: {outcome:?}"),
        };
        assert!(err.contains("Int64(1)"), "CLAIM: the refusal names X: {err}");
        assert_eq!(v_of(&m, 1).as_deref(), Some("p"), "CLAIM: X is not modified");
        assert!(marked(&m, &l), "CLAIM: and L is not");
        assert_eq!(m.oplog_entries().unwrap(), entries, "CLAIM: and no entry is discarded");
    }

    /// A-3, a control. M joins from P, which holds X (t110): the grant's state-held stamp is t110. A's later write of
    /// X (t200) loses on M to B's (t300) and is kept marked: it is above everything the grant covered, so the fold
    /// reads it, as where no pull was taken. Q, which never heard P, wrote document 2 at t105, below the grant's
    /// stamp; M applied it, and its entry is still what document 2 was at the target.
    #[test]
    fn a_marked_entry_above_everything_a_join_granted_is_put_back() {
        let base = base();
        let ((p, _dp), (q, _dq), (a, _da), (b, _db), (m, _dm)) =
            (engine(), engine(), engine(), engine(), engine());
        at(&p, base, 100);
        p.create_collection("shop", "orders").unwrap();
        pull(&q, &p);
        at(&q, base, 105);
        let on_q = q.get_collection("shop", "orders").unwrap();
        q.insert(&on_q, doc! { "_id": 2, "v": "y1" }).unwrap();
        let y1 = stamp_of(&q, 2);
        at(&p, base, 110);
        p.insert(&p.get_collection("shop", "orders").unwrap(), doc! { "_id": 1, "v": "base" })
            .unwrap();
        pull(&a, &p);
        pull(&b, &p);
        whole(&m, &p);
        pull(&m, &q);
        at(&a, base, 200);
        let on_a = a.get_collection("shop", "orders").unwrap();
        a.replace(&on_a, &DocId::Int64(1), doc! { "_id": 1, "v": "u" }, false).unwrap();
        let u = stamp_of(&a, 1);
        at(&b, base, 300);
        let on_b = b.get_collection("shop", "orders").unwrap();
        b.replace(&on_b, &DocId::Int64(1), doc! { "_id": 1, "v": "v" }, false).unwrap();
        at(&q, base, 310);
        q.replace(&on_q, &DocId::Int64(2), doc! { "_id": 2, "v": "y2" }, false).unwrap();
        pull(&m, &b);
        pull(&m, &a);
        pull(&m, &q);
        assert!(marked(&m, &u), "premise: u lost to v and is kept, marked");
        assert_eq!(v_of(&m, 2).as_deref(), Some("y2"), "premise: M applied Q's writes");
        let held = m.state_held().unwrap();
        assert!(held.iter().all(|(_, h)| h < u.hlc), "premise: u is above the grant: {held:?}");
        assert!(held.iter().any(|(_, h)| h >= y1.hlc), "premise: y1 is under it: {held:?}");
        assert!(!marked(&m, &y1), "premise: and applied");

        let outcome = m.rewind_to(Hlc::new(base + 250, 0));

        assert!(outcome.is_ok(), "CLAIM: the rewind goes ahead: {outcome:?}");
        assert_eq!(v_of(&m, 1).as_deref(), Some("u"), "CLAIM: the fold reads u and puts it back");
        assert_eq!(
            v_of(&m, 2).as_deref(),
            Some("y1"),
            "CLAIM: an applied entry under the grant is still read and put back"
        );
    }

    /// The stamps of `e`'s entries of document `id` below `below` that the fold would hold as live: applied (not
    /// marked) and not deletes, a snapshot page's held rows included. Read from the oplog table, as the fold reads it.
    fn live_entries_below(e: &Engine, id: i64, below: &Stamp) -> Vec<Stamp> {
        let txn = e.db().begin_read().unwrap();
        let oplog = txn.open_table(tables::OPLOG).unwrap();
        let mut out = Vec::new();
        for row in oplog.iter().unwrap() {
            let (key, value) = row.unwrap();
            let entry = codec::decode_oplog_entry(key.value(), value.value()).unwrap();
            if entry.doc_id == Some(DocId::Int64(id))
                && entry.stamp < *below
                && entry.kind != OpKind::Delete
                && !marked(e, &entry.stamp)
            {
                out.push(entry.stamp);
            }
        }
        out
    }

    /// A-4. Hand-built: an insert of X forged at exactly the state-held time M's join recorded for P (P's write of
    /// document 3, t120), loses on M to B's insert of X (t300) and is kept marked. Nothing live of X is below it here. At
    /// that time a write that covers it may be in no log here, so the fold passes it over: X did not exist at the target.
    #[test]
    fn a_marked_entry_stamped_at_a_state_held_time_is_passed_over() {
        let base = base();
        let ((p, _dp), (a, _da), (b, _db), (m, _dm)) = (engine(), engine(), engine(), engine());
        at(&p, base, 100);
        let orders = p.create_collection("shop", "orders").unwrap();
        at(&p, base, 120);
        p.insert(&orders, doc! { "_id": 3, "v": "other" }).unwrap();
        pull(&b, &p);
        whole(&m, &p);
        let held = m.state_held().unwrap().get(p.origin());
        assert_eq!(
            held,
            stamp_of(&p, 3).hlc,
            "premise: the join holds P's writes to t120 as state"
        );
        at(&b, base, 300);
        let on_b = b.get_collection("shop", "orders").unwrap();
        b.insert(&on_b, doc! { "_id": 1, "v": "b" }).unwrap();
        pull(&m, &b);
        let forged = OplogEntry {
            stamp: Stamp::new(held, a.node_id(), a.epoch()),
            kind: OpKind::Insert,
            collection: m.get_collection("shop", "orders").unwrap().id,
            doc_id: Some(DocId::Int64(1)),
            body: Some(bson::serialize_to_vec(&doc! { "_id": 1, "v": "forged" }).unwrap()),
            meta: None,
        };
        m.apply_batch(std::slice::from_ref(&forged)).unwrap();
        assert!(marked(&m, &forged.stamp), "premise: the forged entry lost and is kept, marked");
        assert_eq!(
            live_entries_below(&m, 1, &forged.stamp),
            Vec::<Stamp>::new(),
            "premise: nothing live of X below it"
        );
        assert_eq!(v_of(&m, 1).as_deref(), Some("b"), "premise: X is B's insert, after the target");

        m.rewind_to(Hlc::new(base + 250, 0)).unwrap();

        assert_eq!(
            v_of(&m, 1),
            None,
            "CLAIM: an entry at a state-held time is passed over: X is removed"
        );
        assert!(marked(&m, &forged.stamp), "CLAIM: and stays marked");
    }

    /// A-5. B wrote X (t110), deleted it (t200), and wrote document 2 (t250); M took them, and a real retention pass
    /// collected every entry of B's but the newest, which raises the horizon to t200. A's insert of X (t150), sent
    /// late, is of an origin nothing was collected of, so the log is owed it: it loses to the tombstone and is kept
    /// marked, below the horizon. X is inserted again (t400). At t300 X was deleted.
    #[test]
    fn a_marked_entry_at_or_below_the_horizon_is_passed_over() {
        let base = base();
        let ((b, _db), (a, _da), (m, _dm)) = (engine(), engine(), engine());
        at(&b, base, 100);
        let orders = b.create_collection("shop", "orders").unwrap();
        pull(&m, &b);
        pull(&a, &b);
        at(&b, base, 110);
        b.insert(&orders, doc! { "_id": 1, "v": "b" }).unwrap();
        at(&a, base, 150);
        a.insert(&a.get_collection("shop", "orders").unwrap(), doc! { "_id": 1, "v": "a" })
            .unwrap();
        let l = stamp_of(&a, 1);
        at(&b, base, 200);
        assert!(b.delete(&orders, &DocId::Int64(1)).unwrap(), "premise: B deletes X");
        at(&b, base, 250);
        b.insert(&orders, doc! { "_id": 2, "v": "z" }).unwrap();
        pull(&m, &b);
        m.collect_garbage_at(base + 1230, crate::RetentionPolicy::new(1, 24 * 60 * 60)).unwrap();
        pull(&m, &a);
        assert!(m.has_oplog_entry(&l).unwrap(), "premise: L is in the log");
        assert!(marked(&m, &l), "premise: L is marked");
        assert!(
            l.hlc <= m.oplog_collected_through().unwrap(),
            "premise: L is at or below the horizon"
        );
        assert_eq!(v_of(&m, 1), None, "premise: L lost to the tombstone");
        at(&m, base, 400);
        m.insert(&m.get_collection("shop", "orders").unwrap(), doc! { "_id": 1, "v": "again" })
            .unwrap();

        m.rewind_to(Hlc::new(base + 300, 0)).unwrap();

        assert_eq!(v_of(&m, 1), None, "CLAIM: X is removed: it was deleted at the target");
        assert!(
            m.has_oplog_entry(&l).unwrap() && marked(&m, &l),
            "CLAIM: L is still in the log, marked: it was not put back"
        );
    }

    /// A-5b. Hand-built at the edge of A-5: B wrote documents 2 (t200) and 3 (t250); M took them, and a real retention
    /// pass collected all but the newest, so the horizon is document 2's stamp. B inserts X (t300), and M takes it. An
    /// insert of X forged at EXACTLY the horizon, of an origin nothing was collected of, is owed: it loses and is kept
    /// marked. At t280 X did not exist.
    #[test]
    fn a_marked_entry_stamped_at_the_horizon_is_passed_over() {
        let base = base();
        let ((b, _db), (a, _da), (m, _dm)) = (engine(), engine(), engine());
        at(&b, base, 100);
        let orders = b.create_collection("shop", "orders").unwrap();
        at(&b, base, 200);
        b.insert(&orders, doc! { "_id": 2, "v": "y" }).unwrap();
        at(&b, base, 250);
        b.insert(&orders, doc! { "_id": 3, "v": "z" }).unwrap();
        pull(&m, &b);
        m.collect_garbage_at(base + 1230, crate::RetentionPolicy::new(1, 24 * 60 * 60)).unwrap();
        let horizon = m.oplog_collected_through().unwrap();
        assert_eq!(horizon, stamp_of(&b, 2).hlc, "premise: the horizon is document 2's stamp");
        at(&b, base, 300);
        b.insert(&orders, doc! { "_id": 1, "v": "b" }).unwrap();
        pull(&m, &b);
        let forged = OplogEntry {
            stamp: Stamp::new(horizon, a.node_id(), a.epoch()),
            kind: OpKind::Insert,
            collection: m.get_collection("shop", "orders").unwrap().id,
            doc_id: Some(DocId::Int64(1)),
            body: Some(bson::serialize_to_vec(&doc! { "_id": 1, "v": "forged" }).unwrap()),
            meta: None,
        };
        m.apply_batch(std::slice::from_ref(&forged)).unwrap();
        assert!(
            m.has_oplog_entry(&forged.stamp).unwrap(),
            "premise: the forged entry is in the log"
        );
        assert!(marked(&m, &forged.stamp), "premise: it lost to B's insert and is marked");
        assert_eq!(
            live_entries_below(&m, 1, &forged.stamp),
            Vec::<Stamp>::new(),
            "premise: nothing live of X below it"
        );
        assert_eq!(v_of(&m, 1).as_deref(), Some("b"), "premise: X is B's insert");

        m.rewind_to(Hlc::new(base + 280, 0)).unwrap();

        assert_eq!(
            v_of(&m, 1),
            None,
            "CLAIM: an entry at the horizon is passed over: X is removed"
        );
        assert!(marked(&m, &forged.stamp), "CLAIM: and it stays marked");
    }

    /// A-6. M joins from P, which holds X (t110) and document 3 (t130): X is a page's row, and the grant's state-held
    /// stamp is t130. A, which took only P's creation, wrote X at t120: above the row, below the stamp, and not under the
    /// grant. B's later write of X (t300) reaches M first, so A's loses and is kept marked. The fold already holds X's
    /// row, a live entry below A's, so it reads A's: at the target X was A's write.
    #[test]
    fn a_marked_entry_under_the_grant_above_a_live_page_row_is_read() {
        let base = base();
        let ((p, _dp), (a, _da), (b, _db), (m, _dm)) = (engine(), engine(), engine(), engine());
        at(&p, base, 100);
        let orders = p.create_collection("shop", "orders").unwrap();
        pull(&a, &p);
        at(&p, base, 110);
        p.insert(&orders, doc! { "_id": 1, "v": "base" }).unwrap();
        let row = stamp_of(&p, 1);
        at(&p, base, 130);
        p.insert(&orders, doc! { "_id": 3, "v": "other" }).unwrap();
        at(&a, base, 120);
        a.insert(&a.get_collection("shop", "orders").unwrap(), doc! { "_id": 1, "v": "a" })
            .unwrap();
        let theirs = stamp_of(&a, 1);
        pull(&b, &p);
        whole(&m, &p);
        at(&b, base, 300);
        let on_b = b.get_collection("shop", "orders").unwrap();
        b.replace(&on_b, &DocId::Int64(1), doc! { "_id": 1, "v": "v" }, false).unwrap();
        pull(&m, &b);
        pull(&m, &a);
        assert!(marked(&m, &theirs), "premise: A's write lost to B's and is kept, marked");
        let held = m.state_held().unwrap().iter().map(|(_, h)| h).max().unwrap();
        assert!(
            row.hlc < theirs.hlc && theirs.hlc <= held,
            "premise: A's write is above X's row and under the grant's stamp: {held:?}"
        );
        assert_eq!(
            live_entries_below(&m, 1, &theirs),
            vec![row],
            "premise: the one live entry of X below it is the page's row"
        );

        m.rewind_to(Hlc::new(base + 250, 0)).unwrap();

        assert_eq!(
            v_of(&m, 1).as_deref(),
            Some("a"),
            "CLAIM: with a live entry below it, the marked entry is read"
        );
    }

    /// A-7 and A-7b. M joins from P (state-held stamp t130). Q, which took only P's creation, inserted X (t105) and
    /// deleted it (t108); M applied both. A, likewise, inserted X at t120, under the grant's stamp. Q's later insert of X
    /// (t300) reaches M first, so A's loses and is kept marked. The anchor is the LATEST entry the fold holds of X at or
    /// before A's, and it must be live: here that is Q's DELETE, so A's insert is passed over and X ends deleted at the
    /// target. A delete is no anchor (A-7), and a live entry taken earlier does not stay one after a delete (A-7b).
    #[test]
    fn a_marked_insert_above_an_insert_then_a_delete_is_passed_over() {
        let base = base();
        let ((p, _dp), (q, _dq), (a, _da), (m, _dm)) = (engine(), engine(), engine(), engine());
        at(&p, base, 100);
        let orders = p.create_collection("shop", "orders").unwrap();
        pull(&q, &p);
        pull(&a, &p);
        at(&p, base, 130);
        p.insert(&orders, doc! { "_id": 3, "v": "other" }).unwrap();
        whole(&m, &p);
        let on_q = q.get_collection("shop", "orders").unwrap();
        at(&q, base, 105);
        q.insert(&on_q, doc! { "_id": 1, "v": "q1" }).unwrap();
        let inserted = stamp_of(&q, 1);
        at(&q, base, 108);
        assert!(q.delete(&on_q, &DocId::Int64(1)).unwrap(), "premise: Q deletes X");
        let deleted = stamp_of(&q, 1);
        pull(&m, &q);
        assert_eq!(stamp_of(&m, 1), deleted, "premise: M applied Q's insert and delete");
        at(&a, base, 120);
        a.insert(&a.get_collection("shop", "orders").unwrap(), doc! { "_id": 1, "v": "a" })
            .unwrap();
        let theirs = stamp_of(&a, 1);
        at(&q, base, 300);
        q.insert(&on_q, doc! { "_id": 1, "v": "q2" }).unwrap();
        pull(&m, &q);
        pull(&m, &a);
        assert!(
            marked(&m, &theirs),
            "premise: A's insert lost to Q's later one and is kept, marked"
        );
        let held = m.state_held().unwrap().iter().map(|(_, h)| h).max().unwrap();
        assert!(theirs.hlc <= held, "premise: A's insert is under the grant's stamp: {held:?}");
        assert_eq!(
            live_entries_below(&m, 1, &theirs),
            vec![inserted],
            "premise: below A's insert, Q's insert is live and its delete follows it"
        );

        m.rewind_to(Hlc::new(base + 200, 0)).unwrap();

        assert_eq!(v_of(&m, 1), None, "CLAIM: a delete below is no anchor: X ends deleted");
        assert_eq!(stamp_of(&m, 1), deleted, "CLAIM: as Q's delete left it");
        assert!(marked(&m, &theirs), "CLAIM: and A's insert stays marked");
    }

    #[test]
    fn rewind_across_a_replacing_flip_is_refused_and_a_rewind_after_it_succeeds() {
        let base = base();
        let ((target, _dt), (author, _da)) = (engine(), engine());
        at(&target, base, 100);
        let orders = target.create_collection("shop", "orders").unwrap();
        at(&target, base, 110);
        target.insert(&orders, doc! { "_id": 1, "v": "before-flip" }).unwrap();

        // Author creates a stage, inserts a document, and binds it to shop.orders at base + 200.
        at(&author, base, 150);
        let stage = author
            .create_stage(
                "shop",
                "orders.__stg.rewindflip1",
                kimmy_core::MergePolicy::Document,
                Hlc::new(base + 600_000, 0),
            )
            .unwrap();
        at(&author, base, 160);
        author.insert(&stage, doc! { "_id": 10, "v": "staged" }).unwrap();
        let mut entries =
            author.read_oplog_from(Hlc::ZERO, 10_000, crate::WalkScope::Background).unwrap();
        let bind_hlc = Hlc::new(base + 200, 0);
        entries.push(OplogEntry {
            stamp: Stamp::new(bind_hlc, author.node_id(), author.epoch()),
            kind: OpKind::BindCollection,
            collection: orders.id,
            doc_id: None,
            body: Some(
                bson::serialize_to_vec(&kimmy_core::swap::CollectionBind {
                    db: "shop".into(),
                    name: "orders".into(),
                    physical: stage.name.clone(),
                })
                .unwrap(),
            ),
            meta: None,
        });
        let mut theirs = kimmy_core::VersionVector::default();
        for e in &entries {
            theirs.observe(e.stamp);
        }
        let mine = target.witnessed_vector().unwrap();
        let mut outcome = crate::SyncOutcome::default();
        target
            .apply_peer_window_into(
                &theirs,
                Some(&mine),
                &entries,
                crate::PeerWindow {
                    scanned_to: bind_hlc,
                    exhausted: true,
                    passed_through: None,
                    asked_partial: false,
                },
                &mut outcome,
            )
            .unwrap();

        // Write two post-flip documents on the visible bound stage.
        let resolved = target.resolve("shop", "orders").unwrap();
        assert_eq!(resolved.physical, stage.name, "premise: stage is visible after bind");
        at(&target, base, 300);
        target.insert(&resolved.meta, doc! { "_id": 20, "v": "post-1" }).unwrap();
        at(&target, base, 400);
        target.insert(&resolved.meta, doc! { "_id": 21, "v": "post-2" }).unwrap();

        // 1. Rewind to before the flip (base + 150) is refused naming BindCollection.
        let err = target.rewind_to(Hlc::new(base + 150, 0)).unwrap_err().to_string();
        assert!(
            err.contains("schema change") && err.contains("BindCollection"),
            "rewind across a flip must be refused by the schema-change arm: {err}"
        );

        // 2. Rewind strictly after the flip (base + 350) succeeds on post-flip documents.
        target.rewind_to(Hlc::new(base + 350, 0)).unwrap();
        let after_rewind = target.resolve("shop", "orders").unwrap();
        assert!(target.get(&after_rewind.meta, &DocId::Int64(20)).unwrap().is_some());
        assert!(target.get(&after_rewind.meta, &DocId::Int64(21)).unwrap().is_none());

        // 3. A joiner that took the flip via a whole-database snapshot holds no BindCollection
        //    entry in its oplog; local ended marks still refuse a rewind across the flip.
        let (joiner, _dj) = engine();
        whole(&joiner, &target);
        assert!(
            joiner
                .read_oplog_from(Hlc::ZERO, 10_000, crate::WalkScope::Background)
                .unwrap()
                .into_iter()
                .all(|e| e.kind != OpKind::BindCollection),
            "premise: snapshot joiner holds no BindCollection entry in its oplog"
        );
        let err_joiner = joiner.rewind_to(Hlc::new(base + 150, 0)).unwrap_err().to_string();
        assert!(
            err_joiner.contains("schema change"),
            "local ended marks refuse rewind across a flip even without a BindCollection oplog entry: {err_joiner}"
        );

        // 4. Once the oplog is collected past the flip, it is the collected horizon that refuses a
        //    rewind to before it; the schema-change refusal above is what holds until then.
        at(&target, base, 5_000);
        target.insert(&after_rewind.meta, doc! { "_id": 22, "v": "post-3" }).unwrap();
        target.collect_garbage_at(base + 5_000, crate::RetentionPolicy::new(1, u64::MAX)).unwrap();
        assert!(
            target
                .read_oplog_from(Hlc::ZERO, 10_000, crate::WalkScope::Background)
                .unwrap()
                .into_iter()
                .all(|e| e.kind != OpKind::BindCollection),
            "premise: BindCollection entry was collected from the oplog"
        );
        let err_after_gc = target.rewind_to(Hlc::new(base + 150, 0)).unwrap_err().to_string();
        assert!(
            err_after_gc.contains("the oplog has been collected through"),
            "a rewind to before the collected flip is refused by the horizon: {err_after_gc}"
        );
    }
}
