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

use crate::engine::WriteTxn;
use crate::error::{Result, StorageError};
use crate::tables;

/// The length of a digest in a record's key: of the document's `_id` and of the place in the document.
const DIGEST_LEN: usize = 16;

/// The length of a record's key: the logical name's id, the document's digest, the lost write's stamp and the place's digest.
pub(crate) const RECORD_KEY_LEN: usize = 8 + DIGEST_LEN + Stamp::KEY_LEN + DIGEST_LEN;

/// The length of a pending row's key: the physical's id, then the record's key.
pub(crate) const PENDING_KEY_LEN: usize = 8 + RECORD_KEY_LEN;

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

/// Whether `txn` holds the table `table` (a table of a swap's loss records is made by its first row: an absent one is empty, and asking
/// does not make it).
fn has_table(
    txn: &redb::WriteTransaction,
    table: TableDefinition<'static, &'static [u8], &'static [u8]>,
) -> Result<bool> {
    use redb::TableHandle as _;
    let name = table.name();
    Ok(txn.list_tables()?.any(|held| held.name() == name))
}

/// Whether this member holds the record keyed `key` in effect.
pub(crate) fn holds_in_effect(txn: &redb::WriteTransaction, key: &[u8]) -> Result<bool> {
    if !has_table(txn, tables::OUT_LOSS_RECORDS)? {
        return Ok(false);
    }
    Ok(txn.open_table(tables::OUT_LOSS_RECORDS)?.get(key)?.is_some())
}

/// Whether this member holds the record keyed `key`, of a write addressed to `physical`, in effect or waiting for that physical's burial:
/// the collapse. A record held only as an entry of the oplog, taken ahead of its position, is not held.
pub(crate) fn holds(
    txn: &redb::WriteTransaction,
    key: &[u8; RECORD_KEY_LEN],
    physical: CollectionId,
) -> Result<bool> {
    if holds_in_effect(txn, key)? {
        return Ok(true);
    }
    if !has_table(txn, tables::OUT_LOSS_PENDING)? {
        return Ok(false);
    }
    let mut pending = [0u8; PENDING_KEY_LEN];
    pending[..8].copy_from_slice(&physical.0.to_be_bytes());
    pending[8..].copy_from_slice(key);
    Ok(txn.open_table(tables::OUT_LOSS_PENDING)?.get(pending.as_slice())?.is_some())
}

/// Whether this member holds the record `record` in effect or waiting, read without the writer: what a window that finds the record's
/// entry held asks before it takes the writer.
pub(crate) fn holds_read(txn: &redb::ReadTransaction, record: &Record) -> Result<bool> {
    for (table, key) in [
        (tables::OUT_LOSS_RECORDS, record.key.as_slice()),
        (tables::OUT_LOSS_PENDING, record.pending_key().as_slice()),
    ] {
        let held = match txn.open_table(table) {
            Ok(table) => table.get(key)?.is_some(),
            Err(redb::TableError::TableDoesNotExist(_)) => false,
            Err(e) => return Err(e.into()),
        };
        if held {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Where the physical a record's write was addressed to stands on this member.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PhysicalHere {
    /// A collection stands under its names here.
    Alive,
    /// The register here does not know it: a physical other than the identity, with no names row. It may yet be created here.
    Unknown,
    /// The register knows it and no collection stands under its names: buried here, or never alive here.
    Gone,
}

/// Where the physical a record's write was addressed to stands here: the identity is the logical name itself, which the register knows
/// from the start; any other physical is known by its names row.
fn physical_here(txn: &redb::WriteTransaction, loss: &OutLoss) -> Result<PhysicalHere> {
    let named = if loss.physical == CollectionId::derive(&loss.db, &loss.name) {
        Some(loss.name.clone())
    } else {
        crate::register::physical_named(txn, loss.physical, &loss.db, &loss.name)?
    };
    let Some(physical) = named else { return Ok(PhysicalHere::Unknown) };
    let alive =
        txn.open_table(tables::COLLECTIONS)?.get((loss.db.as_str(), physical.as_str()))?.is_some();
    Ok(if alive { PhysicalHere::Alive } else { PhysicalHere::Gone })
}

/// Where a record stands once [`enter_in_txn`] has judged it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Entered {
    /// This member held it already, in effect or waiting: nothing was written.
    Held,
    /// Its physical is alive here, or not known here yet: it waits for that physical's burial, untold.
    Waiting,
    /// It is in effect, told by an observation of this member's own.
    InEffect,
}

/// A record enters this member's state (decision 8): in effect, told once, if the register here knows the physical its write was
/// addressed to and it is buried here or was never alive here; else it waits for that physical's burial, which a physical the register
/// does not know yet may still come to. One this member holds already, either way, is not entered again.
pub(crate) fn enter_in_txn(txn: &WriteTxn<'_>, record: &Record) -> Result<Entered> {
    if holds(txn, &record.key, record.loss.physical)? {
        return Ok(Entered::Held);
    }
    if physical_here(txn, &record.loss)? != PhysicalHere::Gone {
        txn.open_table(tables::OUT_LOSS_PENDING)?
            .insert(record.pending_key().as_slice(), record.value().as_slice())?;
        return Ok(Entered::Waiting);
    }
    put_in_effect(txn, record)?;
    Ok(Entered::InEffect)
}

/// Put `record` in effect and tell of it: its row, and the `OutReplaced` observation, under this member's origin and in the caller's
/// transaction, published once that transaction commits.
fn put_in_effect(txn: &WriteTxn<'_>, record: &Record) -> Result<()> {
    txn.open_table(tables::OUT_LOSS_RECORDS)?
        .insert(record.key.as_slice(), record.value().as_slice())?;
    let told = OplogEntry {
        stamp: txn.engine().next_stamp(),
        kind: OpKind::OutReplaced,
        collection: record.entry.collection,
        doc_id: record.entry.doc_id.clone(),
        body: record.entry.body.clone(),
        meta: None,
    };
    crate::engine::append_oplog(txn, &told)?;
    txn.note_out_loss_written(told);
    Ok(())
}

/// The records waiting for `physical`, now buried here, enter this member's state in the burial's own transaction: each one told
/// once. Called by every burial ([`crate::Engine::bury_standing_in_txn`]).
pub(crate) fn promote_buried_in(txn: &WriteTxn<'_>, physical: CollectionId) -> Result<()> {
    if !has_table(txn, tables::OUT_LOSS_PENDING)? {
        return Ok(());
    }
    let from = physical.0.to_be_bytes();
    let waiting: Vec<(Vec<u8>, Vec<u8>)> = {
        let table = txn.open_table(tables::OUT_LOSS_PENDING)?;
        let mut rows = Vec::new();
        for row in table.range(from.as_slice()..)? {
            let (key, value) = row?;
            if !key.value().starts_with(&from) {
                break;
            }
            rows.push((key.value().to_vec(), value.value().to_vec()));
        }
        rows
    };
    for (key, value) in waiting {
        promote(txn, &key, &value)?;
    }
    Ok(())
}

/// The records waiting for a physical of `db.logical` that the register here now knows and that no collection stands under (it came to
/// know a physical never alive here, or one a burial elsewhere in the transaction left) enter this member's state, each told once.
/// Asked by the settle pass of every name it settles; reads nothing when no record waits.
pub(crate) fn promote_known_of(txn: &WriteTxn<'_>, db: &str, logical: &str) -> Result<()> {
    if !has_table(txn, tables::OUT_LOSS_PENDING)? {
        return Ok(());
    }
    let name = CollectionId::derive(db, logical).0.to_be_bytes();
    let waiting: Vec<(Vec<u8>, Vec<u8>)> = {
        let table = txn.open_table(tables::OUT_LOSS_PENDING)?;
        let mut rows = Vec::new();
        for row in table.iter()? {
            let (key, value) = row?;
            // a pending key is the physical's id, then the record's, which starts with the logical name's id
            if key.value().get(8..16) == Some(name.as_slice()) {
                rows.push((key.value().to_vec(), value.value().to_vec()));
            }
        }
        rows
    };
    for (key, value) in waiting {
        let record = judge_pending_row(&key, &value)?;
        if physical_here(txn, &record.loss)? == PhysicalHere::Gone {
            promote(txn, &key, &value)?;
        }
    }
    Ok(())
}

/// A waiting row's record enters the state in effect: the row goes, and the record is put in effect unless it is held there already.
fn promote(txn: &WriteTxn<'_>, key: &[u8], value: &[u8]) -> Result<()> {
    let record = judge_pending_row(key, value)?;
    txn.open_table(tables::OUT_LOSS_PENDING)?.remove(key)?;
    if !holds_in_effect(txn, &record.key)? {
        put_in_effect(txn, &record)?;
    }
    Ok(())
}

/// Merge the records a whole-database pull carried, at its grant, those the sender held in effect and those it held waiting alike: each
/// one whose entry the grant covers enters this member's state as a record taken in position does ([`enter_in_txn`]), judged by where
/// its physical stands here. A record whose entry the grant does not cover is not this pull's to bring: the entry
/// reaches this member on its own route. Returns whether a row was written.
pub(crate) fn merge_granted(
    txn: &WriteTxn<'_>,
    records: &[Record],
    granted: &VersionVector,
) -> Result<bool> {
    let mut wrote = false;
    for record in records {
        if record.entry.stamp.hlc > granted.get(record.entry.stamp.origin()) {
            continue;
        }
        wrote |= enter_in_txn(txn, record)? != Entered::Held;
    }
    Ok(wrote)
}

impl crate::Engine {
    /// Mint the record of a late write this member found, in the transaction that found it (ADR-272, decision 8): under this member's
    /// origin, above everything it has witnessed, appended and served onward, and entered into this member's state. A record this member
    /// holds already, in effect or waiting for its physical's burial, is not minted again: `None`. The transaction's commit flushes on
    /// its own, as every swap mint's does, and counts the record (`kimmy_out_loss_records_total{kind="late_write"}`) once it has landed.
    pub(crate) fn mint_out_loss_in_txn(
        &self,
        txn: &WriteTxn<'_>,
        id: &kimmy_core::DocId,
        loss: OutLoss,
    ) -> Result<Option<OplogEntry>> {
        let name = CollectionId::derive(&loss.db, &loss.name);
        let key = record_key(name, &crate::docs::doc_key(id)?, &[], &loss.loser);
        if holds(txn, &key, loss.physical)? {
            return Ok(None);
        }
        let entry = OplogEntry {
            stamp: self.next_stamp(),
            kind: OpKind::OutLossRecord,
            collection: name,
            doc_id: Some(id.clone()),
            body: Some(bson::serialize_to_vec(&loss)?),
            meta: None,
        };
        let record = Record::of_entry(&entry)?;
        crate::engine::append_oplog(txn, &entry)?;
        // a swap's mint: the finding transaction's commit is flushed on its own
        txn.owe_commits_flushed();
        txn.note_out_loss_minted(entry.clone());
        enter_in_txn(txn, &record)?;
        Ok(Some(entry))
    }

    /// At an open: the records waiting for a physical the register here knows and that is not alive here enter this member's state, each
    /// told once (a burial puts them in effect in its own transaction; this is for one it did not reach, a restored store's). Takes no
    /// writer when none waits. Not asked of a store that opens halted, which writes nothing.
    pub(crate) fn promote_waiting_out_loss_at_open(&self) -> Result<()> {
        use redb::ReadableDatabase as _;
        let waiting = {
            let txn = self.db().begin_read()?;
            carried_rows(&txn, Carried::Pending)?
        };
        if waiting.is_empty() {
            return Ok(());
        }
        let txn = self.begin_write(crate::WriterHolder::Ddl)?;
        let mut promoted = false;
        for (key, value) in waiting {
            let record = judge_pending_row(&key, &value)?;
            if physical_here(&txn, &record.loss)? == PhysicalHere::Gone {
                promote(&txn, &key, &value)?;
                promoted = true;
            }
        }
        if promoted { txn.commit() } else { txn.abort().map_err(Into::into) }
    }
}
