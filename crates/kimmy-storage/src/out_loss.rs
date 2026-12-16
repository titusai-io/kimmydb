//! A swap's loss records on this member (ADR-272, decision 8): the records in effect, the ones received in position whose physical is
//! not buried here yet, and how a row of either is keyed, judged, backed up, restored and carried by a page.
//!
//! A record is an `OutLossRecord` entry. Its key is the logical name, the document, the place in the document (none for a `document`
//! collection) and the lost write's stamp: several members can mint one record, and they collapse by that key. A row's value is the
//! record's entry whole, under its stamp, so a row says everything the entry says (the document's `_id` with its type, which the
//! order-preserving key encoding of the `_id` does not keep) and a member that holds the row can serve, report and carry the record
//! without its entry.
//!
//! The key is of fixed length, so a page's carry can name any row as where it stopped: the document and the place enter it by a
//! digest of their encodings, and the row's value holds them in full. A row whose key does not derive from its value is damaged.

use kimmy_core::{CollectionId, OpKind, OplogEntry, OutLoss, Stamp, VersionVector};
use redb::{ReadableTable, TableDefinition};

use crate::error::{Result, StorageError};
use crate::tables;

/// The length of a digest in a record's key: of the document's `_id` and of the place in the document.
const DIGEST_LEN: usize = 16;

/// The length of a record's key: the logical name's id, the document's digest, the lost write's stamp and the place's digest.
pub(crate) const RECORD_KEY_LEN: usize = 8 + DIGEST_LEN + Stamp::KEY_LEN + DIGEST_LEN;

/// The length of a pending row's key: the physical's id, then the record's key.
const PENDING_KEY_LEN: usize = 8 + RECORD_KEY_LEN;

/// A record, as a row holds it: its key, its entry and the entry's body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Record {
    pub(crate) key: [u8; RECORD_KEY_LEN],
    pub(crate) entry: OplogEntry,
    pub(crate) loss: OutLoss,
}

impl Record {
    /// The record an `OutLossRecord` entry is: its body must be an [`OutLoss`] whose names derive the entry's collection, and it must
    /// name a document.
    pub(crate) fn of_entry(entry: &OplogEntry) -> Result<Self> {
        if entry.kind != OpKind::OutLossRecord {
            return Err(damaged("a loss record row whose entry is not a loss record"));
        }
        let body = entry.body.as_deref().ok_or_else(|| damaged("a loss record with no body"))?;
        let loss: OutLoss = bson::deserialize_from_slice(body)
            .map_err(|_| damaged("a loss record body that does not decode"))?;
        if CollectionId::derive(&loss.db, &loss.name) != entry.collection {
            return Err(damaged(
                "a loss record whose names derive another collection than its entry's",
            ));
        }
        let id =
            entry.doc_id.as_ref().ok_or_else(|| damaged("a loss record that names no document"))?;
        let key = record_key(entry.collection, &crate::docs::doc_key(id)?, &[], &loss.loser);
        Ok(Record { key, entry: entry.clone(), loss })
    }

    /// The row's value: the entry's stamp, then the entry as the oplog stores it.
    pub(crate) fn value(&self) -> Vec<u8> {
        let mut value = crate::codec::oplog_key(&self.entry.stamp).to_vec();
        value.extend_from_slice(&crate::codec::encode_oplog_entry(&self.entry));
        value
    }

    /// The key of the record's row in [`tables::OUT_LOSS_PENDING`]: the physical first, so that a burial finds its records by a range.
    pub(crate) fn pending_key(&self) -> [u8; PENDING_KEY_LEN] {
        let mut key = [0u8; PENDING_KEY_LEN];
        key[..8].copy_from_slice(&self.loss.physical.0.to_be_bytes());
        key[8..].copy_from_slice(&self.key);
        key
    }
}

/// The key of a record: the logical name's id, a digest of the document's key encoding, the lost write's stamp, and a digest of the
/// place's encoding (all zero for none: a `document` collection's record names the document whole).
pub(crate) fn record_key(
    name: CollectionId,
    doc_key: &[u8],
    place: &[u8],
    loser: &Stamp,
) -> [u8; RECORD_KEY_LEN] {
    let mut key = [0u8; RECORD_KEY_LEN];
    key[..8].copy_from_slice(&name.0.to_be_bytes());
    key[8..8 + DIGEST_LEN].copy_from_slice(&digest(doc_key));
    let at = 8 + DIGEST_LEN;
    key[at..at + Stamp::KEY_LEN].copy_from_slice(&crate::codec::oplog_key(loser));
    if !place.is_empty() {
        key[at + Stamp::KEY_LEN..].copy_from_slice(&digest(place));
    }
    key
}

/// XXH3-128 of `bytes`, big-endian. Two keys that share a digest and a lost write's stamp would collapse, and a stamp is one write's,
/// which names one document: the digest only has to tell apart the places of one write and group the records of one document.
fn digest(bytes: &[u8]) -> [u8; DIGEST_LEN] {
    xxhash_rust::xxh3::xxh3_128(bytes).to_be_bytes()
}

fn damaged(what: &str) -> StorageError {
    StorageError::Corrupt(format!("a swap's loss record: {what}"))
}

/// Judge a row of [`tables::OUT_LOSS_RECORDS`] as its key and value: the value must be a loss record's entry under its stamp, and the
/// key must derive from it.
pub(crate) fn judge_row(key: &[u8], value: &[u8]) -> Result<Record> {
    if value.len() < Stamp::KEY_LEN {
        return Err(damaged("a row too short to hold its entry's stamp"));
    }
    let (stamp, encoded) = value.split_at(Stamp::KEY_LEN);
    let entry = crate::codec::decode_oplog_entry(stamp, encoded)?;
    let record = Record::of_entry(&entry)?;
    if record.key.as_slice() != key {
        return Err(damaged("a row whose key does not derive from its record"));
    }
    Ok(record)
}

/// Judge a row of [`tables::OUT_LOSS_PENDING`]: a record's row under the id of the physical its body names.
pub(crate) fn judge_pending_row(key: &[u8], value: &[u8]) -> Result<Record> {
    if key.len() != PENDING_KEY_LEN {
        return Err(damaged("a pending row key of the wrong length"));
    }
    let record = judge_row(&key[8..], value)?;
    if key[..8] != record.loss.physical.0.to_be_bytes() {
        return Err(damaged("a pending row held under another physical than its record names"));
    }
    Ok(record)
}

/// The two tables of the records a backup carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Carried {
    /// [`tables::OUT_LOSS_RECORDS`].
    Records,
    /// [`tables::OUT_LOSS_PENDING`].
    Pending,
}

impl Carried {
    fn table(self) -> TableDefinition<'static, &'static [u8], &'static [u8]> {
        match self {
            Carried::Records => tables::OUT_LOSS_RECORDS,
            Carried::Pending => tables::OUT_LOSS_PENDING,
        }
    }
}

/// Every row of `which`, as the table stores it. A table that is not there holds none (a table is made by its first row).
pub(crate) fn carried_rows(
    txn: &redb::ReadTransaction,
    which: Carried,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let table = match txn.open_table(which.table()) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
        Err(e) => return Err(e.into()),
    };
    let mut rows = Vec::new();
    for row in table.iter()? {
        let (key, value) = row?;
        rows.push((key.value().to_vec(), value.value().to_vec()));
    }
    Ok(rows)
}

/// Restore a row of `which` from a backup, judged first: a row that does not judge is a damaged backup, refused whole.
pub(crate) fn restore_row(
    txn: &redb::WriteTransaction,
    which: Carried,
    key: &[u8],
    value: &[u8],
) -> Result<()> {
    let judged = match which {
        Carried::Records => judge_row(key, value),
        Carried::Pending => judge_pending_row(key, value),
    };
    judged.map_err(|e| {
        StorageError::Database(format!(
            "the backup is refused as damaged: {e}; nothing was restored"
        ))
    })?;
    txn.open_table(which.table())?.insert(key, value)?;
    Ok(())
}

/// Whether this member holds the record keyed `key` in effect.
pub(crate) fn holds_in_effect(txn: &redb::WriteTransaction, key: &[u8]) -> Result<bool> {
    use redb::TableHandle as _;
    let name = tables::OUT_LOSS_RECORDS.name();
    if !txn.list_tables()?.any(|held| held.name() == name) {
        return Ok(false);
    }
    Ok(txn.open_table(tables::OUT_LOSS_RECORDS)?.get(key)?.is_some())
}

/// Merge the records a whole-database pull carried, at its grant: each one whose entry the grant covers and that this member does not
/// hold already. A record whose entry the grant does not cover is not this pull's to bring: the entry reaches this member on its own
/// route. Returns whether a row was written.
pub(crate) fn merge_granted(
    txn: &redb::WriteTransaction,
    records: &[Record],
    granted: &VersionVector,
) -> Result<bool> {
    let mut wrote = false;
    for record in records {
        if record.entry.stamp.hlc > granted.get(record.entry.stamp.origin()) {
            continue;
        }
        if holds_in_effect(txn, &record.key)? {
            continue;
        }
        txn.open_table(tables::OUT_LOSS_RECORDS)?
            .insert(record.key.as_slice(), record.value().as_slice())?;
        wrote = true;
    }
    Ok(wrote)
}
