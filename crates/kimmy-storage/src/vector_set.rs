//! One set of a document's vectors on a member, in one order.
//!
//! Every vector record carries the id of the write that made it (`set`), and a document's sets are ordered by
//! the whole stamp of the version of the document a set was made from, then its id. A member holds the records of
//! one set of a document at a time, and a record that arrives, by any path, is asked first:
//!
//! - **lower** than the set held: refused, and nothing of it is stored;
//! - **higher**: every record that names the document is removed, and then it is stored, whatever its key holds;
//! - **the same**: stored, and the row stamps decide between two rows of one key.
//!
//! A removal made by a set that arrives from another member is a physical one: the row goes, with its entries in the
//! ordinary indexes, and no tombstone and no log entry stands for it, since the writer's own entries say the same to
//! every member. A removal made by a write on this member (a shorter rewrite, a cleanup, a lower set going before a
//! write) is a delete of each row, as any other: a tombstone, a `Delete` entry, and the event. A held set that is
//! history is removed physically on either path, as the sweep removes it.
//!
//! A held set that is history by the bound in force (made from what a drop of the parent ended) is removed first, as
//! the sweep would remove it, and only then is the order asked.

use bson::Document;
use kimmy_core::{DocId, Hlc, SetHead, VectorRecord};
use redb::ReadableTable;

use crate::codec;
use crate::engine::WriteTxn;
use crate::error::Result;
use crate::meta::CollectionMeta;
use crate::tables;

/// One key of a document's run in a vector collection, as it is held.
pub(crate) struct RunRow {
    /// The key it is stored under, encoded.
    pub key: Vec<u8>,
    /// The record as stored.
    pub document: Document,
    /// What it reads as, where it reads as a vector record at all.
    pub record: Option<VectorRecord>,
    /// Whether the record names the document whose run this is. A row there that does not is debris.
    pub named: bool,
    /// The row's own stamp.
    pub stamp: kimmy_core::Stamp,
}

impl RunRow {
    /// Which removal this row's is: a row of a set of the document is named in the removal record, with its rank and
    /// (an empty set) kept whole; debris names no set and has nothing to put back.
    pub(crate) fn removal_case<'a>(
        &self,
        shadow: &'a CollectionMeta,
        source: &'a DocId,
        cause: crate::vector_removal::Cause,
    ) -> crate::vector_removal::Case<'a> {
        use crate::vector_removal::{Case, Note, Why};
        let (Some(record), true) = (self.record.as_ref(), self.named) else {
            return Case::NoRecord(Why::Debris);
        };
        let Some(id) = self.document.get("_id").and_then(|id| DocId::try_from_bson(id).ok()) else {
            return Case::NoRecord(Why::Debris);
        };
        Case::Recorded(Box::new(Note {
            shadow,
            source,
            row: kimmy_core::RemovedRow {
                id,
                stamp: self.stamp,
                rank: record.set_head().into(),
                oldest: record.source_oldest,
                empty_set: record.is_empty_set().then(|| record.clone()),
                // Resolved at the commit, with the record's time.
                cause: None,
            },
            cause,
        }))
    }

    /// What the order of sets reads of the set a named row belongs to.
    fn head(&self) -> Option<SetHead> {
        self.record.as_ref().filter(|_| self.named).map(VectorRecord::set_head)
    }
}

/// What the order says of a record that arrives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Door {
    /// The record is stored. `forced` where it is higher than the set held, which it is stored over whatever its key
    /// holds (a tombstone too), and the row stamps are not asked.
    Open { forced: bool },
    /// The record is lower than the set held: it is refused.
    Shut,
    /// Under merge policy `field`, every life the arriving record names is ended on this member:
    /// it is refused before the set order is asked.
    EndedLives,
    /// Under merge policy `field`, the record is lower than the set held and names a life the held set does not
    /// (AS-6): it is held aside (`vector_aside`), and offered again at the next write of the document's state.
    Aside,
}

/// **AS-6**: whether the loser of two sets, naming `loser`, is kept aside against a winner naming `winner`: where its
/// lives are not a subset of the winner's. A set of the same lives, or of fewer, is refused or removed as before.
pub(crate) fn kept_aside(loser: &[kimmy_core::Stamp], winner: &[kimmy_core::Stamp]) -> bool {
    !loser.is_empty() && !loser.iter().all(|life| winner.contains(life))
}

/// **AS-6** at the door, of a record `incoming` that ranks below `highest`, the highest set of `held`: whether it is
/// kept aside, not refused. The door asks it, and so does a promotion before it takes a record off the side, so that a
/// record the door would put back stays as it is.
fn lower_and_kept_aside(held: &Held, highest: &SetHead, incoming: &VectorRecord) -> bool {
    !incoming.marker
        && held
            .record_of(highest)
            .is_some_and(|winner| kept_aside(&incoming.source_lives, &winner.source_lives))
}

/// What the converge's door says of a row of a vector collection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Converge {
    /// Hand the row to the apply path, which asks the order of sets.
    Apply,
    /// Leave the row. `Some` names it as refused in this transaction's record of the document.
    Left(Option<kimmy_core::RefusalCause>),
    /// This member holds none of the document: the set's id is asked against the horizon.
    Young,
}

/// What a read of the run found, and what the order makes of an arriving set.
pub(crate) struct Held {
    pub rows: Vec<RunRow>,
}

impl Held {
    /// The highest set held: the head of the greatest named record, by the order of sets.
    pub fn highest(&self) -> Option<SetHead> {
        self.rows.iter().filter_map(RunRow::head).max_by(SetHead::cmp_set)
    }

    /// A named record of the set `head`, where one is held.
    fn record_of(&self, head: &SetHead) -> Option<&VectorRecord> {
        self.rows
            .iter()
            .filter(|row| row.named)
            .filter_map(|row| row.record.as_ref())
            .find(|record| record.set_head().cmp_set(head).is_eq())
    }

    /// The named records that are not an empty set, counted.
    pub fn chunks(&self) -> usize {
        self.rows
            .iter()
            .filter(|row| row.named && row.record.as_ref().is_some_and(|r| !r.is_empty_set()))
            .count()
    }

    /// Whether any record names the document.
    pub fn any_named(&self) -> bool {
        self.rows.iter().any(|row| row.named)
    }
}

/// The parent collection of a vector shadow, read inside `txn`.
pub(crate) fn parent_in_txn(
    txn: &WriteTxn<'_>,
    shadow: &CollectionMeta,
) -> Result<Option<CollectionMeta>> {
    let Some(base) = kimmy_core::vector_meta::base_name(&shadow.name) else {
        return Ok(None);
    };
    let collections = txn.open_table(tables::COLLECTIONS)?;
    match collections.get((shadow.db.as_str(), base))? {
        Some(raw) => Ok(Some(crate::codec::from_row::<CollectionMeta>(raw.value())?)),
        None => Ok(None),
    }
}

/// The bound that ends what a vector collection's parent held, as `txn` has it: the bound its sources are judged by.
pub(crate) fn bound_in_txn(
    txn: &WriteTxn<'_>,
    shadow: &CollectionMeta,
) -> Result<Option<crate::ended_marks::Floor>> {
    let Some(base) = kimmy_core::vector_meta::base_name(&shadow.name) else {
        return Ok(None);
    };
    let collections = txn.open_table(tables::COLLECTIONS)?;
    crate::vector_source::bound_in(txn, &collections, &shadow.db, base)
}

/// Read every key of `source`'s run in `shadow` directly from an already-open `DOCS` table
/// handle (ADR-299).
pub(crate) fn read_run_from_docs(
    docs: &impl ReadableTable<(u64, &'static [u8]), &'static [u8]>,
    shadow: kimmy_core::CollectionId,
    source: &DocId,
) -> Result<Held> {
    let mut rows = Vec::new();
    crate::vector_source::visit_run_records_stamped(
        docs,
        shadow,
        source,
        |key, _, stamp, document| {
            // A String `_id` may hold a `#`, so another document's chunk can sit inside this run: its key says whose
            // it is, and it is not this document's to judge or to remove.
            let of_this = document
                .get("_id")
                .and_then(|id| DocId::try_from_bson(id).ok())
                .and_then(|id| VectorRecord::parse_id(&id))
                .is_some_and(|(named, _)| named.is_of(source));
            if of_this {
                let record = bson::deserialize_from_document::<VectorRecord>(document.clone()).ok();
                let named = record.as_ref().is_some_and(|r| r.source == *source);
                rows.push(RunRow { key: key.to_vec(), document, record, named, stamp });
            }
            true
        },
    )?;
    Ok(Held { rows })
}

impl crate::Engine {
    /// Every key of `source`'s run in `shadow`, as `txn` has it, with what each holds.
    pub(crate) fn read_run_in(
        &self,
        txn: &WriteTxn<'_>,
        shadow: &CollectionMeta,
        source: &DocId,
    ) -> Result<Held> {
        let docs = txn.open_table(tables::DOCS)?;
        read_run_from_docs(&docs, shadow.id, source)
    }

    /// Remove the rows `doomed` of `shadow`, in `txn`: the record and the entries in the ordinary indexes it holds. No
    /// tombstone is left and no entry is logged; **the removal is named in the transaction's removal record of the
    /// document `source`** (`vector_removal`), at its commit. Returns the keys that went, for the caller to say whether
    /// any id of the shadow was moved ([`moved_ids`]).
    pub(crate) fn remove_vector_rows_in<'a>(
        &self,
        txn: &WriteTxn<'_>,
        shadow: &CollectionMeta,
        source: &DocId,
        cause: crate::vector_removal::Cause,
        doomed: impl IntoIterator<Item = &'a RunRow>,
    ) -> Result<Vec<Vec<u8>>> {
        let doomed: Vec<&RunRow> = doomed.into_iter().collect();
        if doomed.is_empty() {
            return Ok(Vec::new());
        }
        let mut removed = Vec::with_capacity(doomed.len());
        {
            let mut docs = txn.open_table(tables::DOCS)?;
            for row in &doomed {
                if crate::live_count::remove_record(
                    txn,
                    &mut docs,
                    shadow.id.0,
                    &row.key,
                    row.removal_case(shadow, source, cause),
                )? {
                    removed.push(*row);
                }
            }
        }
        for row in &removed {
            crate::index::maintain_remote(self, txn, shadow, Some(&row.document), None, &row.key)?;
        }
        Ok(removed.into_iter().map(|row| row.key.clone()).collect())
    }

    /// A held set that is history by the bound in force is removed first, as the sweep would remove it, and whatever the
    /// set that arrives would be. It is named in the removal record like any removal, and **its cause is the bound**
    /// that made it history, so a rewind to before the drop puts it back and a rewind to after does not. An empty set
    /// has no source cell, so it is never history.
    /// Returns what is left of the run, and the keys that went.
    pub(crate) fn remove_held_history_in(
        &self,
        txn: &WriteTxn<'_>,
        shadow: &CollectionMeta,
        source: &DocId,
        held: Held,
    ) -> Result<(Held, Vec<Vec<u8>>)> {
        let (gone, kept) = self.split_held_history_in(txn, shadow, held)?;
        // What ended them is the bound: a drop, at its own time. A rewind to before it puts them back.
        let cause = match bound_in_txn(txn, shadow)? {
            Some(crate::ended_marks::Floor::At(bound)) => crate::vector_removal::Cause::At(bound),
            Some(crate::ended_marks::Floor::Ended) | None => crate::vector_removal::Cause::Unknown,
        };
        let removed = self.remove_vector_rows_in(txn, shadow, source, cause, &gone)?;
        Ok((kept, removed))
    }

    /// The rows of `held` that are history by the bound in force, and the rows that are not.
    pub(crate) fn split_held_history_in(
        &self,
        txn: &WriteTxn<'_>,
        shadow: &CollectionMeta,
        held: Held,
    ) -> Result<(Vec<RunRow>, Held)> {
        let bound = bound_in_txn(txn, shadow)?;
        let (gone, kept): (Vec<RunRow>, Vec<RunRow>) = held.rows.into_iter().partition(|row| {
            row.named
                && row.record.as_ref().is_some_and(|record| {
                    crate::vector_source::chunk_record_is_history(record, bound)
                })
        });
        Ok((gone, Held { rows: kept }))
    }

    /// Under merge policy `field`, remove held non-marker rows made from lives that are all ended
    /// in `life_state`, naming them in this transaction's removal record before the set order is
    /// asked. Cleanup markers are never removed here.
    pub(crate) fn remove_held_ended_lives_in(
        &self,
        txn: &WriteTxn<'_>,
        shadow: &CollectionMeta,
        source: &DocId,
        held: Held,
        life_state: Option<&crate::vector_source::DocumentLifeState>,
    ) -> Result<(Held, Vec<Vec<u8>>)> {
        let Some(state) = life_state else {
            return Ok((held, Vec::new()));
        };
        let (gone, kept): (Vec<RunRow>, Vec<RunRow>) = held.rows.into_iter().partition(|row| {
            row.named
                && row.record.as_ref().is_some_and(|record| {
                    !record.marker && state.ended_by(&record.source_lives, record.source_stamp())
                })
        });
        let removed = self.remove_vector_rows_in(
            txn,
            shadow,
            source,
            crate::vector_removal::Cause::Unknown,
            &gone,
        )?;
        Ok((Held { rows: kept }, removed))
    }

    /// The order's question for a record `incoming` that arrives from another member, by an entry, a page or a
    /// converge, asked in `txn` before row stamps are compared and so seeing what the run's earlier rows left. A held
    /// set that is history goes first, and under `field` any held non-marker chunk made from ended lives goes first
    /// and any arriving non-marker chunk made from ended lives is refused before the set order is asked. Where the
    /// record is higher, every record that names the document goes, and the answer is [`Door::Open`] with `forced`.
    /// Returns the answer and whether anything was removed. A removal that leaves a key with no record (any key but
    /// `stored_at`, where the record is stored next) moves the ids of the shadow, and is counted in this transaction.
    pub(crate) fn ask_the_set_door(
        &self,
        txn: &WriteTxn<'_>,
        shadow: &CollectionMeta,
        incoming: &VectorRecord,
        stored_at: &[u8],
        arrived_at: Hlc,
        known: Option<Option<crate::vector_source::DocumentLifeState>>,
    ) -> Result<(Door, bool)> {
        // The state the AS-1 test read for this record, where it read one: the transaction has written nothing since.
        let life_state = match known {
            Some(state) => state,
            None => match parent_in_txn(txn, shadow)? {
                Some(parent) => self.document_life_state_in(txn, &parent, &incoming.source)?,
                None => None,
            },
        };
        let held = self.read_run_in(txn, shadow, &incoming.source)?;
        let (held, mut removed) = if held.any_named() {
            let (held, mut removed) =
                self.remove_held_history_in(txn, shadow, &incoming.source, held)?;
            let (held, ended_removed) = self.remove_held_ended_lives_in(
                txn,
                shadow,
                &incoming.source,
                held,
                life_state.as_ref(),
            )?;
            removed.extend(ended_removed);
            (held, removed)
        } else {
            (held, Vec::new())
        };
        let door = if !incoming.marker
            && life_state.as_ref().is_some_and(|state| {
                state.ended_by(&incoming.source_lives, incoming.source_stamp())
            }) {
            Door::EndedLives
        } else {
            let incoming_head = incoming.set_head();
            // AS-6 is asked only of a document whose state this member holds: one it holds none of sends every record
            // aside before the door (AS-1).
            let keeps = life_state.is_some();
            match held.highest() {
                None => Door::Open { forced: false },
                Some(highest) if incoming_head.cmp_set(&highest).is_lt() => {
                    if keeps && lower_and_kept_aside(&held, &highest, incoming) {
                        Door::Aside
                    } else {
                        Door::Shut
                    }
                }
                Some(highest) if incoming_head.cmp_set(&highest).is_gt() => {
                    // AS-6: the set it displaces, where that names a life the record does not, goes aside before it is
                    // removed, as an entry of its own rows.
                    if keeps
                        && let Some(loser) = held.record_of(&highest)
                        && !loser.marker
                        && kept_aside(&loser.source_lives, &incoming.source_lives)
                    {
                        let loser_head = loser.set_head();
                        for row in held.rows.iter().filter(|row| {
                            row.named
                                && row
                                    .record
                                    .as_ref()
                                    .is_some_and(|r| r.set_head().cmp_set(&loser_head).is_eq())
                        }) {
                            let (Some(record), Some(id)) = (
                                row.record.as_ref(),
                                row.document
                                    .get("_id")
                                    .and_then(|id| DocId::try_from_bson(id).ok()),
                            ) else {
                                continue;
                            };
                            // The entry that wrote the row, as the log holds it; where retention has taken it, one
                            // made of the row, a replace at its stamp.
                            let logged = txn
                                .open_table(tables::OPLOG)?
                                .get(codec::oplog_key(&row.stamp).as_slice())?
                                .map(|raw| {
                                    codec::decode_oplog_entry(
                                        &codec::oplog_key(&row.stamp),
                                        raw.value(),
                                    )
                                })
                                .transpose()?
                                .filter(|entry| {
                                    entry.collection == shadow.id
                                        && entry.doc_id.as_ref() == Some(&id)
                                        && entry.body.is_some()
                                });
                            let entry = match logged {
                                Some(entry) => entry,
                                None => kimmy_core::OplogEntry {
                                    stamp: row.stamp,
                                    kind: kimmy_core::OpKind::Replace,
                                    collection: shadow.id,
                                    doc_id: Some(id),
                                    body: Some(bson::serialize_to_vec(&row.document)?),
                                    meta: None,
                                },
                            };
                            self.hold_aside_in(txn, shadow, &entry, record)?;
                        }
                    }
                    removed.extend(self.remove_vector_rows_in(
                        txn,
                        shadow,
                        &incoming.source,
                        // The row that ended them is stamped `arrived_at`, whenever it reached this member.
                        crate::vector_removal::Cause::At(arrived_at),
                        held.rows.iter().filter(|r| r.named),
                    )?);
                    Door::Open { forced: true }
                }
                Some(_) => Door::Open { forced: false },
            }
        };
        if removed.iter().any(|key| key.as_slice() != stored_at) {
            crate::vectors::bump_vector_renames(txn, &[shadow.id])?;
        }
        if !removed.is_empty()
            && let Some(base) = kimmy_core::vector_meta::base_name(&shadow.name)
        {
            // The document's set was ended by a row of another member: its embedding mark is judged before this commit,
            // and the index is told when it has landed, whether or not a row of the arrival is stored (VS-14).
            txn.note_a_replicated_vector_row(&shadow.db, base, incoming.source.clone());
            txn.note_vector_rows_removed(shadow.id);
        }
        Ok((door, !removed.is_empty()))
    }

    /// Whether the door would hold `incoming` aside again (AS-6), asked of `txn` as it stands and changing nothing: the
    /// held set as the door would leave it (history and sets of ended lives gone), and the record below its highest.
    pub(crate) fn door_keeps_aside_in(
        &self,
        txn: &WriteTxn<'_>,
        shadow: &CollectionMeta,
        incoming: &VectorRecord,
        state: &crate::vector_source::DocumentLifeState,
    ) -> Result<bool> {
        if incoming.marker || state.ended_by(&incoming.source_lives, incoming.source_stamp()) {
            return Ok(false);
        }
        let held = self.read_run_in(txn, shadow, &incoming.source)?;
        if !held.any_named() {
            return Ok(false);
        }
        let (_, kept) = self.split_held_history_in(txn, shadow, held)?;
        let kept = Held {
            rows: kept
                .rows
                .into_iter()
                .filter(|row| {
                    !(row.named
                        && row.record.as_ref().is_some_and(|record| {
                            !record.marker
                                && state.ended_by(&record.source_lives, record.source_stamp())
                        }))
                })
                .collect(),
        };
        Ok(match kept.highest() {
            Some(highest) if incoming.set_head().cmp_set(&highest).is_lt() => {
                lower_and_kept_aside(&kept, &highest, incoming)
            }
            _ => false,
        })
    }

    /// **The converge's door for a row of a vector collection.** A converge page is a repair, and it must not
    /// bring back what this member ended, so a row is taken only where one of three rules lets it:
    ///
    /// 1. **The collection owes a sweep** (a life whose floor is not yet set): a row is applied only where it is of the
    ///    set this member holds and its key is held, and every other row is left, with the order of sets not asked. A row
    ///    lower than a set held that is not itself history is named as refused; a row of no set held, a higher one, or one
    ///    lower than only history is left with no name.
    /// 2. **Otherwise, and the member holds a row of the document:** the apply path decides, by the order of sets, the
    ///    removal of what a higher set ends, and the cutoff of the empty sets. The young test is not asked.
    /// 3. **Otherwise, the member holds none of the document:** the young test decides, and it reads **the set's id and
    ///    never the row's stamp**, so a set is taken whole or left whole, whatever its rows' stamps are.
    pub(crate) fn converge_door_in(
        &self,
        txn: &WriteTxn<'_>,
        shadow: &CollectionMeta,
        record: &VectorRecord,
        key_held: bool,
        owes_a_sweep: bool,
    ) -> Result<Converge> {
        let held = self.read_run_in(txn, shadow, &record.source)?;
        if owes_a_sweep {
            let (_, kept) = self.split_held_history_in(txn, shadow, held)?;
            return Ok(match kept.highest() {
                Some(highest) => match record.set_head().cmp_set(&highest) {
                    std::cmp::Ordering::Equal if key_held => Converge::Apply,
                    std::cmp::Ordering::Less => {
                        Converge::Left(Some(kimmy_core::RefusalCause::LowerThanTheSetHeld))
                    }
                    _ => Converge::Left(None),
                },
                None => Converge::Left(None),
            });
        }
        Ok(if held.any_named() { Converge::Apply } else { Converge::Young })
    }

    /// The record an entry carries for a vector collection, where it is one: its body reads as a vector record.
    pub(crate) fn vector_record_of(
        coll: &CollectionMeta,
        entry: &kimmy_core::OplogEntry,
    ) -> Option<VectorRecord> {
        if !kimmy_core::vector_meta::is_shadow(&coll.name) || !entry.kind.is_document() {
            return None;
        }
        bson::deserialize_from_slice::<VectorRecord>(entry.body.as_deref()?).ok()
    }

    /// A fresh id for a set: one stamp of this member's clock, minted for one write of vectors and shared by every
    /// record of it.
    pub fn new_vector_set(&self) -> Hlc {
        self.next_stamp().hlc
    }
}

/// The header of the stored record of `id` in `coll` as `txn` has it: its stamp, and whether it is live. `None` where
/// the member holds no record of it at all, a tombstone included.
pub(crate) fn stored_header_in(
    txn: &WriteTxn<'_>,
    coll: &CollectionMeta,
    id: &DocId,
) -> Result<Option<(kimmy_core::Stamp, bool)>> {
    let key = crate::docs::doc_key(id)?;
    let docs = txn.open_table(tables::DOCS)?;
    Ok(match docs.get((coll.id.0, key.as_slice()))? {
        Some(raw) => Some(codec::doc_record_header(raw.value())?),
        None => None,
    })
}

#[cfg(test)]
mod tests {
    use kimmy_core::{
        ChunkSource, Epoch, NodeId, OpKind, OplogEntry, ProviderConfig, Stamp, VectorConfig,
    };

    use super::*;
    use crate::Engine;

    fn engine() -> (Engine, CollectionMeta, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        engine.create_collection("app", "docs").unwrap();
        let config = VectorConfig {
            fields: vec!["body".into()],
            provider: ProviderConfig::Byo {},
            dim: 2,
            metric: Default::default(),
            document_prefix: None,
            query_prefix: None,
            chunk: Default::default(),
        };
        engine.configure_vectors("app", "docs", config).unwrap();
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        (engine, shadow, dir)
    }

    fn chunk(n: u32, version: u64, oldest: Option<u64>, text: &str) -> VectorRecord {
        VectorRecord {
            source: DocId::Int64(1),
            chunk: n,
            source_hlc: Hlc::new(version, 0),
            source_node: kimmy_core::NodeId::from_bytes([0; 16]),
            source_epoch: kimmy_core::Epoch::ZERO,
            source_lives: Vec::new(),
            marker: false,
            set: Hlc::new(version, 0),
            source_oldest: oldest.map(|ms| Hlc::new(ms, 0)),
            vector: vec![n as f32, 1.0],
            text: text.into(),
            config: None,
            text_fp: None,
        }
    }

    /// A drop of `app.docs` at `ms`, as the bound its vectors are judged by, with nothing swept.
    fn the_parent_is_dropped_at(engine: &Engine, ms: u64) {
        let txn = engine.begin_write(crate::engine::WriterHolder::Embedding).unwrap();
        let stamp = Stamp::new(Hlc::new(ms, 0), engine.node_id(), engine.epoch());
        crate::ended_marks::record_collection_drop_in(
            &txn,
            crate::ended_marks::Cause::Drop,
            kimmy_core::CollectionId::derive("app", "docs"),
            None,
            &stamp,
        )
        .unwrap();
        txn.commit().unwrap();
    }

    fn the_text_held(engine: &Engine, shadow: &CollectionMeta) -> Vec<String> {
        engine
            .get_vectors(shadow, &DocId::Int64(1))
            .unwrap()
            .into_iter()
            .map(|r| format!("{}:{}", r.chunk, r.text))
            .collect()
    }

    /// A held set that is history by the bound in force, and a lower set that is not.
    fn a_history_set_is_held() -> (Engine, CollectionMeta, tempfile::TempDir) {
        let (engine, shadow, dir) = engine();
        let held = [chunk(0, 100, Some(5), "history 0"), chunk(1, 100, Some(5), "history 1")];
        assert_eq!(engine.put_vectors(&shadow, &DocId::Int64(1), &held).unwrap(), 2);
        the_parent_is_dropped_at(&engine, 50);
        (engine, shadow, dir)
    }

    #[test]
    fn a_lower_set_that_arrives_beside_a_held_set_that_is_history_is_stored_and_the_held_set_goes()
    {
        let (engine, shadow, _dir) = a_history_set_is_held();
        let lower = chunk(0, 90, None, "R");
        let mut body = bson::serialize_to_document(&lower).unwrap();
        let id = VectorRecord::id(&ChunkSource::from(&DocId::Int64(1)), 0);
        body.insert("_id", id.to_string());
        let entry = OplogEntry {
            stamp: Stamp::new(
                Hlc::new(crate::physical_now_ms() - 1_000, 0),
                NodeId::from_bytes([9; 16]),
                Epoch::ZERO,
            ),
            kind: OpKind::Insert,
            collection: shadow.id,
            doc_id: Some(id),
            body: Some(bson::serialize_to_vec(&body).unwrap()),
            meta: None,
        };
        engine.apply_remote(&shadow, &entry).unwrap();
        assert_eq!(
            the_text_held(&engine, &shadow),
            ["0:R"],
            "CLAIM: the held set that is history has gone, and the lower set stands alone"
        );
    }

    #[test]
    fn a_local_put_lower_than_a_held_set_that_is_history_is_stored_and_the_held_set_goes() {
        let (engine, shadow, _dir) = a_history_set_is_held();
        assert_eq!(
            engine.put_vectors(&shadow, &DocId::Int64(1), &[chunk(0, 90, None, "R")]).unwrap(),
            1,
            "CLAIM: the put is stored, the set held being history"
        );
        assert_eq!(the_text_held(&engine, &shadow), ["0:R"], "CLAIM: and stands alone");
    }
    /// The highest set held is the greatest by the whole stamp: at one source hlc the higher node, then the higher
    /// epoch, whatever the set ids (CB-3).
    fn record_stamp() -> Stamp {
        Stamp::new(Hlc::ZERO, NodeId::from_bytes([0; 16]), Epoch::ZERO)
    }

    #[test]
    fn the_highest_set_held_is_the_greatest_by_the_whole_stamp() {
        let row = |node: u8, epoch: u64, set: u64| {
            let record = VectorRecord {
                source_node: NodeId::from_bytes([node; 16]),
                source_epoch: Epoch::from_u64(epoch),
                source_lives: Vec::new(),
                marker: false,
                set: Hlc::new(set, 0),
                ..chunk(0, 100, None, "x")
            };
            RunRow {
                key: Vec::new(),
                document: bson::Document::new(),
                record: Some(record),
                named: true,
                stamp: record_stamp(),
            }
        };
        let held = Held { rows: vec![row(1, 0, 900), row(9, 0, 100), row(5, 3, 500)] };
        let top = held.highest().expect("a set is held");
        assert_eq!(
            (top.source_stamp.node, top.set),
            (NodeId::from_bytes([9; 16]), Hlc::new(100, 0)),
            "CLAIM: the higher node outranks the higher set id"
        );
        let held = Held { rows: vec![row(5, 2, 900), row(5, 7, 100)] };
        assert_eq!(held.highest().unwrap().set, Hlc::new(100, 0), "CLAIM: then the higher epoch");
    }
}
