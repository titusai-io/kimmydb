//! Records no write path can produce, for the tests of readers that must
//! survive them (ADR-187): a document record that does not decode, a
//! collection whose metadata does not, and a well-formed record written as it
//! is (NR-6 (ii): a `field` tombstone whose merge state names no
//! writer). Under `cfg(test)` and the `test-hooks`
//! feature, which only another crate's dev-dependency enables, so absent from
//! every build that ships.
//!
//! Exempt from `every_document_write_moves_the_count` by name: a record that
//! does not decode is not a document, and moving the live count for it would
//! be the drift that guard exists to stop.

use std::path::Path;

use redb::ReadableDatabase;

use crate::engine::{Engine, WriterHolder};
use crate::meta::CollectionMeta;
use crate::tables;

/// Copy the store at `live`, which an engine has open and nobody writes to, to `copy`: its database file, its format file
/// and its commit log, as a process killed now would leave them.
pub fn copy_a_live_store(live: &Path, copy: &Path) {
    let log = |database| crate::commit_log::directory(database);
    std::fs::copy(live, copy).expect("the database file");
    std::fs::copy(crate::format::sidecar_path(live), crate::format::sidecar_path(copy))
        .expect("the format file");
    std::fs::create_dir_all(log(copy)).expect("a directory for the log");
    for segment in std::fs::read_dir(log(live)).expect("the log") {
        let name = segment.expect("a segment").file_name();
        std::fs::copy(log(live).join(&name), log(copy).join(&name)).expect("a segment");
    }
}

impl Engine {
    /// Store bytes that do not decode as a document under `key` in `coll`.
    pub fn store_undecodable_doc_for_test(&self, coll: &CollectionMeta, key: &[u8]) {
        let txn = self.begin_write(WriterHolder::Write).expect("the writer");
        {
            let mut docs = txn.open_table(tables::DOCS).expect("the documents table");
            docs.insert((coll.id.0, key), b"not a document record".as_slice()).expect("the insert");
        }
        txn.commit().expect("the commit");
    }

    /// Store `record` as the record of `id` in `coll`, as it is: a record no write path produces (NR-6 (ii): a
    /// `field` tombstone whose merge state names no writer). It replaces a tombstone with a tombstone, so the
    /// live count has nothing to move.
    pub fn store_doc_record_for_test(
        &self,
        coll: &CollectionMeta,
        id: &kimmy_core::DocId,
        record: &kimmy_core::DocRecord,
    ) {
        let key = crate::docs::doc_key(id).expect("an encodable id");
        let txn = self.begin_write(WriterHolder::Write).expect("the writer");
        {
            let mut docs = txn.open_table(tables::DOCS).expect("the documents table");
            docs.insert(
                (coll.id.0, key.as_slice()),
                crate::codec::encode_doc_record(record).as_slice(),
            )
            .expect("the insert");
        }
        txn.commit().expect("the commit");
    }

    /// Raise this member's WITNESSED vector at `stamp`'s origin to `stamp`, with nothing applied, logged or served: **a
    /// vector claim no write path produces** (NR-27 (i)). Under K1 no healthy member's witnessed vector claims a
    /// write it lacks; this plants that divergence, for a repair to heal. Only the witnessed vector moves: it stands at or
    /// above the served one already, so invariant I (ADR-173) holds, and no document, count or arrival changes.
    pub fn claim_witnessed_for_test(&self, stamp: &kimmy_core::Stamp) {
        let txn = self.begin_write(WriterHolder::Replication).expect("the writer");
        crate::engine::raise_origin_version(
            &txn,
            tables::OPLOG_WITNESSED,
            stamp.origin(),
            stamp.hlc,
        )
        .expect("the raise");
        txn.commit().expect("the commit");
    }

    /// Overwrite a collection's metadata with bytes that do not decode, so
    /// every read of the collection fails rather than finding it absent.
    pub fn corrupt_collection_meta_for_test(&self, db: &str, name: &str) {
        let txn = self.begin_write(WriterHolder::Ddl).expect("the writer");
        {
            let mut collections = txn.open_table(tables::COLLECTIONS).expect("the table");
            collections.insert((db, name), b"not metadata".as_slice()).expect("the insert");
        }
        txn.commit().expect("the commit");
    }

    /// Add a row to the served version vector that does not decode, so every
    /// read of the vector fails.
    pub fn corrupt_version_vector_for_test(&self) {
        let txn = self.begin_write(WriterHolder::Ddl).expect("the writer");
        {
            let mut versions = txn.open_table(tables::OPLOG_VERSIONS).expect("the table");
            versions
                .insert(b"not a node".as_slice(), b"not a clock".as_slice())
                .expect("the insert");
        }
        txn.commit().expect("the commit");
    }

    /// Every commit of this engine takes `longer` from now on, in the append that makes it durable.
    pub fn slow_appends_for_test(&self, longer: std::time::Duration) {
        let ms = longer.as_millis() as u64;
        self.health.append_delay_ms.store(ms, std::sync::atomic::Ordering::Relaxed);
    }

    /// Overwrite every oplog entry with bytes that do not decode, so a read of
    /// the oplog that reaches one fails.
    pub fn corrupt_oplog_for_test(&self) {
        let txn = self.begin_write(WriterHolder::Ddl).expect("the writer");
        {
            let mut oplog = txn.open_table(tables::OPLOG).expect("the table");
            let keys: Vec<Vec<u8>> = redb::ReadableTable::iter(&oplog)
                .expect("the oplog")
                .map(|row| row.expect("a row").0.value().to_vec())
                .collect();
            for key in keys {
                oplog.insert(key.as_slice(), b"not an entry".as_slice()).expect("the insert");
            }
        }
        txn.commit().expect("the commit");
    }

    /// Overwrite the value of the oplog entry stamped `stamp` with bytes that do not decode, as a damaged store holds it.
    pub fn corrupt_oplog_entry_for_test(&self, stamp: &kimmy_core::Stamp) {
        let txn = self.begin_write(WriterHolder::Ddl).expect("the writer");
        {
            let mut oplog = txn.open_table(tables::OPLOG).expect("the table");
            oplog
                .insert(crate::codec::oplog_key(stamp).as_slice(), b"not an entry".as_slice())
                .expect("the insert");
        }
        txn.commit().expect("the commit");
    }

    /// Remove every oplog entry addressed to collection `id`, each as retention's collection of one would
    /// ([`Self::collect_oplog_entry_for_test`]), and leave the vectors and the horizons as they are: the log holds
    /// nothing of the collection, and nothing else of the store moves. -> how many entries it removed.
    pub fn collect_the_oplog_of_for_test(&self, id: kimmy_core::CollectionId) -> usize {
        let stamps: Vec<kimmy_core::Stamp> = {
            let txn = self.db().begin_read().expect("the reader");
            let oplog = txn.open_table(tables::OPLOG).expect("the table");
            redb::ReadableTable::iter(&oplog)
                .expect("the oplog")
                .filter_map(|row| {
                    let (key, value) = row.expect("a row");
                    let (_, collection) =
                        crate::codec::decode_oplog_kind_and_collection(value.value()).ok()?;
                    (collection == id)
                        .then(|| crate::codec::decode_oplog_key(key.value()).expect("a key"))
                })
                .collect()
        };
        for stamp in &stamps {
            self.collect_oplog_entry_for_test(stamp);
        }
        stamps.len()
    }

    /// The newest entry the log holds of each collection in `ids`, by its id ([`Self::newest_entries_in`] in a
    /// read transaction of its own).
    pub fn newest_entries_of(
        &self,
        ids: &std::collections::HashSet<u64>,
    ) -> crate::error::Result<Option<std::collections::HashMap<u64, kimmy_core::Hlc>>> {
        let txn = self.db().begin_read()?;
        self.newest_entries_in(&txn, ids)
    }

    /// Remove one entry's oplog row, its mark if it was never applied and its arrival rows, as retention's
    /// collection of it would, and leave the vectors as they are: covered,
    /// and no longer there to serve (the first exception to ADR-148's
    /// invariant, which ADR-194's tests model).
    pub fn collect_oplog_entry_for_test(&self, stamp: &kimmy_core::Stamp) {
        let key = crate::codec::oplog_key(stamp);
        let txn = self.begin_write(WriterHolder::Ddl).expect("the writer");
        {
            let mut oplog = txn.open_table(tables::OPLOG).expect("the oplog");
            oplog.remove(key.as_slice()).expect("the removal");
            let mut unapplied = txn.open_table(tables::OPLOG_UNAPPLIED).expect("the marks");
            let marked = unapplied.remove(key.as_slice()).expect("the removal").is_some();
            let mut by_stamp = txn.open_table(tables::OPLOG_ARRIVAL_SEQ).expect("the index");
            let seq = by_stamp.remove(key.as_slice()).expect("the removal").map(|seq| seq.value());
            if let Some(seq) = seq {
                let mut arrival = txn.open_table(tables::OPLOG_ARRIVAL).expect("the index");
                arrival.remove(seq).expect("the removal");
                crate::arrival_high_water::raise(&txn, seq).expect("the high-water");
                // Told to the readers as retention's own removal is, a marked entry's excepted (fault 18).
                if !marked {
                    crate::retention_record::record(&txn, seq).expect("the record");
                }
            }
        }
        txn.commit().expect("the commit");
    }

    /// Set retention's coarse horizon to `stamp`, as a pass that collected through it would: what the oplog held at or below it may
    /// be gone.
    pub fn set_oplog_collected_through_for_test(&self, stamp: &kimmy_core::Stamp) {
        let txn = self.begin_write(WriterHolder::Ddl).expect("the writer");
        {
            let mut meta = txn.open_table(tables::META).expect("the table");
            let key = crate::codec::oplog_key(stamp);
            meta.insert(tables::META_OPLOG_COLLECTED_THROUGH, key.as_slice()).expect("the insert");
        }
        txn.commit().expect("the commit");
    }

    /// Put a row under `stamp` in the oplog whose bytes do not decode, so that a read of the oplog that reaches it fails.
    pub fn poison_oplog_for_test(&self, stamp: &kimmy_core::Stamp) {
        let txn = self.begin_write(WriterHolder::Ddl).expect("the writer");
        {
            let mut oplog = txn.open_table(tables::OPLOG).expect("the table");
            let key = crate::codec::oplog_key(stamp);
            oplog.insert(key.as_slice(), [0xff_u8; 3].as_slice()).expect("the insert");
        }
        txn.commit().expect("the commit");
    }

    /// Overwrite one document's record with bytes that do not decode, so a
    /// write that re-reads it fails.
    pub fn corrupt_document_for_test(&self, coll: &CollectionMeta, id: &kimmy_core::DocId) {
        let key = crate::docs::doc_key(id).expect("an encodable id");
        self.store_undecodable_doc_for_test(coll, &key);
    }

    /// Replace the stored epoch row, which the next open reads back instead of minting: the
    /// row a mint on a host whose clock read `epoch.start_hlc()` left, for a test of an open on
    /// a clock behind it. This process keeps the epoch it opened with.
    pub fn set_epoch_row_for_test(&self, epoch: kimmy_core::Epoch) {
        let txn = self.begin_write(WriterHolder::Ddl).expect("the writer");
        {
            let mut meta = txn.open_table(tables::META).expect("the table");
            meta.insert(tables::META_EPOCH, epoch.0.as_slice()).expect("the insert");
        }
        txn.commit().expect("the commit");
    }
}
