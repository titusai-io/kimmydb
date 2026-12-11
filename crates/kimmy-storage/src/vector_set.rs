//! One set of a document's vectors on a member, in one order.
//!
//! Every vector record carries the id of the write that made it (`set`), and a document's sets are ordered by
//! `(source_hlc, set)`: the version of the document a set was made from, then its id. A member holds the records of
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
use kimmy_core::{DocId, Hlc, VectorRecord};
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
}

impl RunRow {
    /// The `(source_hlc, set)` of the set a named row belongs to.
    fn order(&self) -> Option<(Hlc, Hlc)> {
        self.record.as_ref().filter(|_| self.named).map(VectorRecord::order)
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
}

/// What a read of the run found, and what the order makes of an arriving set.
pub(crate) struct Held {
    pub rows: Vec<RunRow>,
}

impl Held {
    /// The highest set held: the order of the greatest named record.
    pub fn highest(&self) -> Option<(Hlc, Hlc)> {
        self.rows.iter().filter_map(RunRow::order).max()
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

/// The bound that ends what a vector collection's parent held, as `txn` has it: the bound its sources are judged by.
fn bound_in_txn(txn: &WriteTxn<'_>, shadow: &CollectionMeta) -> Result<Option<Hlc>> {
    let Some(base) = kimmy_core::vector_meta::base_name(&shadow.name) else {
        return Ok(None);
    };
    let collections = txn.open_table(tables::COLLECTIONS)?;
    let dropped = txn.open_table(tables::COLLECTIONS_DROPPED)?;
    crate::vector_source::bound_in(&collections, &dropped, &shadow.db, base)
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
        let mut rows = Vec::new();
        crate::vector_source::visit_run_records(&docs, shadow.id, source, |key, _, document| {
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
                rows.push(RunRow { key: key.to_vec(), document, record, named });
            }
            true
        })?;
        Ok(Held { rows })
    }

    /// Remove the rows `doomed` of `shadow`, in `txn`: the record and the entries in the ordinary indexes it holds. No
    /// tombstone is left and no entry is logged. Returns the keys that went, for the caller to say whether any id of
    /// the shadow was moved ([`moved_ids`]).
    pub(crate) fn remove_vector_rows_in<'a>(
        &self,
        txn: &WriteTxn<'_>,
        shadow: &CollectionMeta,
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
                if crate::live_count::remove_record(txn, &mut docs, shadow.id.0, &row.key)? {
                    removed.push(*row);
                }
            }
        }
        for row in &removed {
            crate::index::maintain_remote(self, txn, shadow, Some(&row.document), None, &row.key)?;
        }
        Ok(removed.into_iter().map(|row| row.key.clone()).collect())
    }

    /// A held set that is history by the bound in force is removed first, as the sweep would remove it: with no
    /// record, and whatever the set that arrives would be. An empty set has no source cell, so it is never history.
    /// Returns what is left of the run, and the keys that went.
    pub(crate) fn remove_held_history_in(
        &self,
        txn: &WriteTxn<'_>,
        shadow: &CollectionMeta,
        held: Held,
    ) -> Result<(Held, Vec<Vec<u8>>)> {
        let (gone, kept) = self.split_held_history_in(txn, shadow, held)?;
        let removed = self.remove_vector_rows_in(txn, shadow, &gone)?;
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
                    crate::vector_source::source_is_history(record.source_oldest, bound)
                })
        });
        Ok((gone, Held { rows: kept }))
    }

    /// The order's question for a record `incoming` that arrives from another member, by an entry, a page or a
    /// converge, asked in `txn` before row stamps are compared and so seeing what the run's earlier rows left. A held
    /// set that is history goes first. Where the record is higher, every record that names the document goes, and the
    /// answer is [`Door::Open`] with `forced`. Returns the answer and whether anything was removed. A removal that
    /// leaves a key with no record (any key but `stored_at`, where the record is stored next) moves the ids of the
    /// shadow, and is counted in this transaction.
    pub(crate) fn ask_the_set_door(
        &self,
        txn: &WriteTxn<'_>,
        shadow: &CollectionMeta,
        incoming: &VectorRecord,
        stored_at: &[u8],
    ) -> Result<(Door, bool)> {
        let held = self.read_run_in(txn, shadow, &incoming.source)?;
        if !held.any_named() {
            return Ok((Door::Open { forced: false }, false));
        }
        let (held, mut removed) = self.remove_held_history_in(txn, shadow, held)?;
        let door = match held.highest() {
            None => Door::Open { forced: false },
            Some(highest) if incoming.order() < highest => Door::Shut,
            Some(highest) if incoming.order() > highest => {
                removed.extend(self.remove_vector_rows_in(
                    txn,
                    shadow,
                    held.rows.iter().filter(|r| r.named),
                )?);
                Door::Open { forced: true }
            }
            Some(_) => Door::Open { forced: false },
        };
        if removed.iter().any(|key| key.as_slice() != stored_at) {
            crate::vectors::bump_vector_renames(txn, &[shadow.id])?;
        }
        if !removed.is_empty()
            && let Some(base) = kimmy_core::vector_meta::base_name(&shadow.name)
        {
            txn.note_a_replicated_vector_row(&shadow.db, base, incoming.source.clone());
        }
        Ok((door, !removed.is_empty()))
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
        {
            let mut dropped = txn.open_table(tables::COLLECTIONS_DROPPED).unwrap();
            let stamp = Stamp::new(Hlc::new(ms, 0), engine.node_id(), engine.epoch());
            dropped
                .insert(
                    kimmy_core::CollectionId::derive("app", "docs").0,
                    codec::oplog_key(&stamp).as_slice(),
                )
                .unwrap();
        }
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
}
