//! Durable per-document list of vectors owed after a point-in-time rewind (RW8).
//!
//! When a rewind cannot put back a document's vectors at the target time `T` and gives the document
//! up (either because the server embeds the collection, or because the operator passed
//! `--allow-missing-vectors`), the rewind removes every vector row naming the document and records
//! an entry here in `META` (`vectors_owed:<shadow>:<doc_key>`), carrying the lost set's version
//! and the rewind's target time `T`.
//!
//! One function pays the list — [`Engine::pay_vectors_owed`] — in bounded batches, called:
//! - by `kimmyd restore` **after** `write_replay_floor`, and
//! - by node startup **after** `arm_replay` and **before** serving.
//!
//! It is **never** called inside `Engine::open`: paying before the replay floor is written would
//! let the first start record its own new entries as the floor and forget writes lost under older
//! epochs.

use std::collections::HashMap;

use kimmy_core::{ChunkSource, CollectionId, DocId, Hlc, MergePolicy, Stamp, VectorRecord};
use redb::{ReadableDatabase, ReadableTable};
use serde::{Deserialize, Serialize};

use crate::engine::{Engine, WriteTxn, WriterHolder};
use crate::error::Result;
use crate::meta::CollectionMeta;
use crate::tables;
use crate::vectors::VectorWrite;

/// Number of owed documents paid in one write transaction.
pub(crate) const PAY_BATCH_SIZE: usize = 64;

/// One document whose vectors at a rewind's target could not be put back and was given up.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct OwedVector {
    /// The shadow collection holding the document's vectors.
    pub shadow: CollectionId,
    /// The source document's `_id`.
    pub source: DocId,
    /// The whole stamp of the version of the document the lost set was made from.
    pub lost_version: Stamp,
    /// The rewind's target time `T`: if a set with id strictly above `T` already stands when
    /// paying, nothing new is written.
    pub rewind_target: Hlc,
}

/// Key in `META` for one owed document: `vectors_owed:<16-hex shadow id>:<hex encoded doc key>`.
pub(crate) fn owed_key(shadow: CollectionId, source_key: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut key = format!("{}{:016x}:", tables::META_VECTORS_OWED_PREFIX, shadow.0);
    for byte in source_key {
        let _ = write!(key, "{byte:02x}");
    }
    key
}

/// Record one given-up document in `META` inside the rewind's write transaction.
pub(crate) fn put_in(txn: &WriteTxn<'_>, owed: &OwedVector) -> Result<()> {
    let source_key = crate::docs::doc_key(&owed.source)?;
    let key = owed_key(owed.shadow, &source_key);
    let bytes = bson::serialize_to_vec(owed)?;
    let mut meta = txn.open_table(tables::META)?;
    meta.insert(key.as_str(), bytes.as_slice())?;
    Ok(())
}

/// Remove a planned document's owed entry from `META` inside a rewind's transaction, so a second
/// rewind before the pay decides every planned document fresh while leaving unplanned documents
/// owed.
pub(crate) fn strike_in(
    txn: &WriteTxn<'_>,
    shadow: CollectionId,
    source_key: &[u8],
) -> Result<bool> {
    let key = owed_key(shadow, source_key);
    let mut meta = txn.open_table(tables::META)?;
    let removed = meta.remove(key.as_str())?.is_some();
    Ok(removed)
}

/// Read up to `limit` pending `(meta_key, raw_bytes)` entries from `META`.
fn read_batch(db: &redb::Database, limit: usize) -> Result<Vec<(String, Vec<u8>)>> {
    let txn = db.begin_read()?;
    let meta = txn.open_table(tables::META)?;
    let mut out = Vec::new();
    for row in meta.range(tables::META_VECTORS_OWED_PREFIX..tables::META_VECTORS_OWED_END)? {
        let (k, v) = row?;
        out.push((k.value().to_string(), v.value().to_vec()));
        if out.len() >= limit {
            break;
        }
    }
    Ok(out)
}

impl Engine {
    /// How many documents currently sit on the `vectors_owed` list.
    pub fn vectors_owed_count(&self) -> Result<usize> {
        let txn = self.db().begin_read()?;
        let meta = txn.open_table(tables::META)?;
        let mut count = 0usize;
        for row in meta.range(tables::META_VECTORS_OWED_PREFIX..tables::META_VECTORS_OWED_END)? {
            let _ = row?;
            count += 1;
        }
        Ok(count)
    }

    /// Pay every document on the `vectors_owed` list left by a prior rewind, in bounded batches.
    ///
    /// Returns the total number of entries processed and cleared from the list. Safe to call when
    /// nothing is owed (a cheap range check, zero commits) and safe to interrupt and resume: each
    /// entry leaves the list in the same transaction that writes its empty set.
    pub fn pay_vectors_owed(&self) -> Result<usize> {
        let mut total = 0usize;
        loop {
            let cleared = self.pay_vectors_owed_batch(PAY_BATCH_SIZE)?;
            if cleared == 0 {
                break;
            }
            total += cleared;
        }
        Ok(total)
    }

    /// Pay at most `limit` entries from the `vectors_owed` list in a single transaction.
    ///
    /// Returns how many entries were cleared from the list (0 when the list is empty).
    pub fn pay_vectors_owed_batch(&self, limit: usize) -> Result<usize> {
        if limit == 0 {
            return Ok(0);
        }
        let batch = read_batch(self.db(), limit)?;
        if batch.is_empty() {
            return Ok(0);
        }

        let mut by_id: HashMap<CollectionId, CollectionMeta> = HashMap::new();
        let mut by_name: HashMap<(String, String), CollectionMeta> = HashMap::new();
        for db_meta in self.list_databases()? {
            for meta in self.list_collections(&db_meta.name)? {
                by_id.insert(meta.id, meta.clone());
                by_name.insert((meta.db.clone(), meta.name.clone()), meta);
            }
        }

        self.write_batch(WriterHolder::Embedding, |scope| {
            let mut cleared = 0usize;
            for (meta_key, raw) in &batch {
                let owed: OwedVector = bson::deserialize_from_slice(raw)?;
                let Some(shadow) = by_id.get(&owed.shadow) else {
                    scope.txn().open_table(tables::META)?.remove(meta_key.as_str())?;
                    scope.note_written();
                    cleared += 1;
                    continue;
                };
                let parent = kimmy_core::vector_meta::base_name(&shadow.name)
                    .and_then(|base| by_name.get(&(shadow.db.clone(), base.to_string())));

                let stored = match parent {
                    Some(parent) => {
                        crate::vector_set::stored_header_in(scope.txn(), parent, &owed.source)?
                    }
                    None => None,
                };

                // Skip writing an empty set when the document is now a tombstone at or above the
                // lost set's version.
                if matches!(stored, Some((doc_stamp, false)) if doc_stamp >= owed.lost_version) {
                    scope.txn().open_table(tables::META)?.remove(meta_key.as_str())?;
                    scope.note_written();
                    cleared += 1;
                    continue;
                }

                // Skip writing an empty set when a set with an id strictly above T already stands.
                let held = self.read_run_in(scope.txn(), shadow, &owed.source)?;
                let already_paid = held.rows.iter().any(|row| {
                    row.named && row.record.as_ref().is_some_and(|r| r.set > owed.rewind_target)
                });
                if already_paid {
                    scope.txn().open_table(tables::META)?.remove(meta_key.as_str())?;
                    scope.note_written();
                    cleared += 1;
                    continue;
                }

                // The empty set's version is the higher of the lost set's version and the stored
                // document's stamp, so it outranks every kept copy of the lost set on other
                // members even when this member holds an older version or lacks the document.
                let version = stored
                    .map_or(owed.lost_version, |(doc_stamp, _)| owed.lost_version.max(doc_stamp));
                let set = self.new_vector_set();

                // Under `field`, non-marker records must name at least one life. When the document
                // stands live, name its alive lives; when absent (or a tombstone below the lost
                // version), name a fresh stamp above the tombstone horizon so the door accepts it
                // and the owner re-embeds against the real document state.
                let lives = match parent {
                    Some(parent) if parent.merge_policy == MergePolicy::Field => {
                        let live = scope.lives_of_the_stored_state(parent, &owed.source, false)?;
                        if live.is_empty() {
                            vec![Stamp::new(set, self.node_id(), self.epoch())]
                        } else {
                            live
                        }
                    }
                    _ => Vec::new(),
                };

                // Fresh set id, NO fingerprints (`config: None`, `text_fp: None`) so a server-side
                // embedding worker reads the set as stale and re-embeds the document.
                let empty = VectorRecord::empty_set(
                    owed.source.clone(),
                    version,
                    set,
                    None,
                    lives,
                    None,
                    None,
                );
                let write =
                    VectorWrite::encode(&owed.source, &ChunkSource::from(&owed.source), &[empty])?;
                let _ = scope.put_a_set(shadow, write, false)?;

                // Run the embedding mark's test in the same transaction.
                if let Some(parent) = parent {
                    scope.mark_if_left_without_a_vector(parent, &owed.source)?;
                }

                scope.txn().open_table(tables::META)?.remove(meta_key.as_str())?;
                scope.note_written();
                cleared += 1;
            }
            Ok(cleared)
        })
    }
}
