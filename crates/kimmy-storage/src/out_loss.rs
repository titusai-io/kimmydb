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
    /// The register here does not know it ended: a physical other than the identity, with no names row, or one it names that no event in
    /// effect ends. It may yet be created here, or live.
    Unknown,
    /// No collection stands under its names, and the register's answer ends it: buried here, or never alive here.
    Gone,
}

/// Where the physical a record's write was addressed to stands here. The identity is the logical name itself, which the register knows
/// from the start: alive when a collection stands under it, else gone. Any other physical is known by its names row, which says it was
/// named, and not that it ended here: a names row crosses a join with no grant filter, so a stage created above the grant has one here
/// before its creation does. It is gone only when the register's own answer over what this member holds of the name ends it (`dead`: a
/// physical an event in effect buries), `answer` when the caller holds it, and otherwise it is not known to be: it waits.
fn physical_here(
    txn: &redb::WriteTransaction,
    loss: &OutLoss,
    answer: Option<&kimmy_core::register_function::Answer>,
) -> Result<PhysicalHere> {
    let identity = loss.physical == CollectionId::derive(&loss.db, &loss.name);
    let named = if identity {
        Some(loss.name.clone())
    } else {
        crate::register::physical_named(txn, loss.physical, &loss.db, &loss.name)?
    };
    let Some(physical) = named else { return Ok(PhysicalHere::Unknown) };
    let alive =
        txn.open_table(tables::COLLECTIONS)?.get((loss.db.as_str(), physical.as_str()))?.is_some();
    if alive {
        return Ok(PhysicalHere::Alive);
    }
    if identity {
        return Ok(PhysicalHere::Gone);
    }
    let held;
    let answer = match answer {
        Some(answer) => answer,
        None => {
            held = crate::ended_marks::fold_of_what_is_held(txn, &loss.db, &loss.name)?.0;
            &held
        }
    };
    let ended = answer.dead.contains_key(&physical);
    Ok(if ended { PhysicalHere::Gone } else { PhysicalHere::Unknown })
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
    if physical_here(txn, &record.loss, None)? != PhysicalHere::Gone {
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

/// The records waiting for a physical of `db.logical` that the register's answer `answer` now ends and that no collection stands under
/// (a physical never alive here, or one a burial elsewhere in the transaction left) enter this member's state, each told once. Asked by
/// the settle pass of every name it settles; reads nothing when no record waits, and then only the rows of the physicals the answer
/// says ended.
pub(crate) fn promote_known_of(
    txn: &WriteTxn<'_>,
    db: &str,
    logical: &str,
    answer: &kimmy_core::register_function::Answer,
) -> Result<()> {
    if !has_table(txn, tables::OUT_LOSS_PENDING)? {
        return Ok(());
    }
    let mut waiting: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    {
        let table = txn.open_table(tables::OUT_LOSS_PENDING)?;
        for physical in answer.dead.keys() {
            let from = CollectionId::derive(db, physical).0.to_be_bytes();
            for row in table.range(from.as_slice()..)? {
                let (key, value) = row?;
                if !key.value().starts_with(&from) {
                    break;
                }
                // a pending key is the physical's id, then the record's, which starts with the logical name's id
                if key.value().get(8..16)
                    == Some(CollectionId::derive(db, logical).0.to_be_bytes().as_slice())
                {
                    waiting.push((key.value().to_vec(), value.value().to_vec()));
                }
            }
        }
    }
    for (key, value) in waiting {
        let record = judge_pending_row(&key, &value)?;
        if physical_here(txn, &record.loss, Some(answer))? == PhysicalHere::Gone {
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

/// What a row of [`tables::OUT_LATE_FROM`] holds for a physical a register event superseded here: the stamp above which a write to it is
/// late, the names of the logical name it is a physical of, which a record of a late write carries, and, while its stored rows are
/// owed a walk, where that walk stands.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct LateFrom {
    #[serde(with = "serde_bytes")]
    superseded: Vec<u8>,
    db: String,
    name: String,
    /// The scan owed: the key of the last row of the physical the walk judged, empty before the first. `None` when no walk is owed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    walk: Option<serde_bytes::ByteBuf>,
}

impl LateFrom {
    fn superseded(&self) -> Result<Stamp> {
        crate::codec::decode_oplog_key(&self.superseded)
    }
}

fn decode_late_from(raw: &[u8]) -> Result<LateFrom> {
    bson::deserialize_from_slice(raw).map_err(|_| damaged("a late-from row that does not decode"))
}

/// Whether the late-from row `raw` says a walk of its physical's stored rows is owed.
pub(crate) fn walk_owed(raw: &[u8]) -> Result<bool> {
    Ok(decode_late_from(raw)?.walk.is_some())
}

fn late_from(txn: &WriteTxn<'_>, physical: CollectionId) -> Result<Option<LateFrom>> {
    let row =
        txn.open_table(tables::OUT_LATE_FROM)?.get(physical.0)?.map(|raw| raw.value().to_vec());
    row.map(|raw| decode_late_from(&raw)).transpose()
}

fn put_late_from(txn: &WriteTxn<'_>, physical: CollectionId, row: &LateFrom) -> Result<()> {
    txn.open_table(tables::OUT_LATE_FROM)?
        .insert(physical.0, bson::serialize_to_vec(row)?.as_slice())?;
    Ok(())
}

/// Whether a walk of `physical`'s stored rows is owed, as `txn` sees it.
pub(crate) fn scan_owed_in(txn: &WriteTxn<'_>, physical: CollectionId) -> Result<bool> {
    Ok(late_from(txn, physical)?.is_some_and(|row| row.walk.is_some()))
}

/// What judges the writes of a physical a register event supersedes: that event's arrival, or the open of a store that has no memory of
/// having judged them.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Judging {
    Event,
    Open,
}

/// How many rows of a physical one chunk of the walk judges.
pub(crate) const LATE_SCAN_CHUNK: usize = 200;

/// Whether retention has collected oplog entries stamped at or above `stamp`, so that the oplog no longer holds every write made to
/// a physical after it.
fn retention_collected_above(txn: &WriteTxn<'_>, stamp: &Stamp) -> Result<bool> {
    let collected = match txn.open_table(tables::META)?.get(tables::META_OPLOG_COLLECTED_THROUGH)? {
        Some(raw) => crate::codec::decode_oplog_key(raw.value())?.hlc,
        None => kimmy_core::Hlc::ZERO,
    };
    Ok(collected >= stamp.hlc)
}

/// Whether a record stored for `physical` is stamped at or above `hlc`, by the physical's digest row, which holds the highest record
/// stamp per origin and never falls, and by what this transaction has yet to write into it. A physical with no digest row may hold one.
fn stored_at_or_above(
    txn: &WriteTxn<'_>,
    physical: CollectionId,
    hlc: kimmy_core::Hlc,
) -> Result<bool> {
    if txn.live_counts().lock().raised_at_or_above(physical.0, hlc) {
        return Ok(true);
    }
    let rows = txn.open_table(tables::LIVE_DIGESTS)?;
    Ok(match crate::live_digest::kept_row(&rows, physical.0)? {
        Some(row) => row.maxw.values().any(|stored| *stored >= hlc),
        None => true,
    })
}

/// The record of the late write `entry` of a `document` collection, a physical of `db.name`: its post-image cut as every minter cuts
/// it (`kimmy_core::swap::document_image`), none for a delete. `None` for an entry that is no document write of a `document` physical.
fn loss_of_write(db: &str, name: &str, entry: &OplogEntry) -> Option<OutLoss> {
    if !entry.kind.is_document() || entry.meta.is_some() || entry.doc_id.is_none() {
        return None;
    }
    let (image, cut) = match entry.kind {
        OpKind::Delete => (None, false),
        _ => {
            let (image, cut) = kimmy_core::swap::document_image(entry.body.as_deref()?)?;
            (Some(image), cut)
        }
    };
    Some(OutLoss {
        db: db.into(),
        name: name.into(),
        physical: entry.collection,
        loser: entry.stamp,
        image,
        cut,
    })
}

/// The record of the version `record` of the document `id` stored in the physical `physical` of `db.name`, read by the walk of the
/// physical's rows: its body as a write's post-image, or a delete when it is a tombstone that keeps its `_id`. `None` for a row of a
/// `field` collection, and for a tombstone that names no document (one written before tombstones kept it).
fn loss_of_row(
    db: &str,
    name: &str,
    physical: CollectionId,
    record: &kimmy_core::DocRecord,
) -> Option<(kimmy_core::DocId, OutLoss)> {
    if record.meta.is_some() {
        return None;
    }
    let id = record.id_for_tombstone()?;
    let (image, cut) = if record.deleted {
        (None, false)
    } else {
        let (image, cut) = kimmy_core::swap::document_image(&record.body)?;
        (Some(image), cut)
    };
    Some((
        id,
        OutLoss { db: db.into(), name: name.into(), physical, loser: record.stamp, image, cut },
    ))
}

/// Where the walk of `physical`'s stored rows stands: `None` when none is owed, else the key of the last row judged (empty before the
/// first).
#[cfg(test)]
pub(crate) fn walk_cursor_for_test(e: &crate::Engine, physical: CollectionId) -> Option<Vec<u8>> {
    use redb::ReadableDatabase as _;
    let txn = e.db().begin_read().unwrap();
    let rows = txn.open_table(tables::OUT_LATE_FROM).unwrap();
    let raw = rows.get(physical.0).unwrap()?.value().to_vec();
    decode_late_from(&raw).unwrap().walk.map(|cursor| cursor.into_vec())
}

/// Keep, for `physical`, the stamp above which a write to it is late, as the settle pass keeps it for a physical a register event
/// supersedes: a store where that physical is still alive.
#[cfg(test)]
pub(crate) fn note_late_from_for_test(
    e: &crate::Engine,
    physical: CollectionId,
    superseded: &Stamp,
    db: &str,
    name: &str,
) {
    let row = LateFrom {
        superseded: crate::codec::oplog_key(superseded).to_vec(),
        db: db.into(),
        name: name.into(),
        walk: None,
    };
    let txn = e.begin_write(crate::WriterHolder::Ddl).unwrap();
    put_late_from(&txn, physical, &row).unwrap();
    txn.commit().unwrap();
}

impl crate::Engine {
    /// A write's arrival (ADR-272, decision 8): a document write addressed to a physical a register event superseded here, stamped above
    /// that event, is late, and this member mints its record in the transaction that took the write, unless it holds that record
    /// already. Asked of every document write this member takes, applied or history. Reads one row of its physical.
    pub(crate) fn judge_late_write_in(&self, txn: &WriteTxn<'_>, entry: &OplogEntry) -> Result<()> {
        if !entry.kind.is_document() {
            return Ok(());
        }
        let Some(row) = late_from(txn, entry.collection)? else { return Ok(()) };
        if entry.stamp <= row.superseded()? {
            return Ok(());
        }
        if let Some(loss) = loss_of_write(&row.db, &row.name, entry) {
            let id = entry.doc_id.as_ref().expect("a document write names its document");
            self.mint_out_loss_in_txn(txn, id, loss)?;
        }
        Ok(())
    }

    /// A page's version of a document of a physical, that is history here: when a register event here superseded the physical, the version
    /// is kept as the oplog would keep it ([`crate::out_retained`]) and judged as a write's arrival judges it, and an event that comes
    /// later judges it again. Asked of every version a page brings that its collection's history refuses. `true` when it wrote a row
    /// (the version's, or a record's).
    pub(crate) fn retain_page_version_in(
        &self,
        txn: &WriteTxn<'_>,
        entry: &OplogEntry,
    ) -> Result<bool> {
        if !entry.kind.is_document() || late_from(txn, entry.collection)?.is_none() {
            return Ok(false);
        }
        // A version stamped at or below what retention has collected has no oplog entry of its stamp to be kept beside: it is judged
        // now, once, and not kept, where the next pass that collects anything would be the first to remove it.
        if !retention_collected_above(txn, &entry.stamp)? {
            crate::out_retained::retain_in(txn, entry)?;
        }
        self.judge_late_write_in(txn, entry)?;
        Ok(true)
    }

    /// An event's arrival (ADR-272, decision 8): for each physical of `db.logical` that the events in effect here supersede, the stamp
    /// above which a write to it is late is kept, and when it is new or lower than the one kept, the writes to that physical this
    /// member holds above it, and not above the one kept (those were judged against it), are judged late and their records minted, in
    /// the settle pass's transaction: the writes of the oplog, applied and kept alike. When retention has collected entries above the
    /// stamp, the oplog no longer holds every write, and the rows the physical stores are owed a walk: a mark in the physical's row,
    /// which the purger reads and walks in chunks of their own before it takes the physical. An event that lowers the stamp starts
    /// the walk again, since it makes late the rows between the two stamps, which a walk already past them has not judged.
    pub(crate) fn judge_superseded_in(
        &self,
        txn: &WriteTxn<'_>,
        db: &str,
        logical: &str,
        answer: &kimmy_core::register_function::Answer,
        at: Judging,
    ) -> Result<()> {
        for (physical_name, superseded) in &answer.superseded {
            let Some(superseded) = *superseded else { continue };
            let physical = CollectionId::derive(db, physical_name);
            let kept = late_from(txn, physical)?;
            let held = kept.as_ref().map(LateFrom::superseded).transpose()?;
            if held.is_some_and(|held| held <= superseded) {
                continue;
            }
            // a store that opens with no memory of what it judged holds the oplog as its backup carried it, with the records of what
            // the source judged: the rows alone are owed
            let oplog_holds_every_write = match at {
                Judging::Event => {
                    self.judge_oplog_above(txn, db, logical, physical, superseded, held)?;
                    !retention_collected_above(txn, &superseded)?
                }
                Judging::Open => false,
            };
            let rows_to_walk = !oplog_holds_every_write
                && txn
                    .open_table(tables::DOCS)?
                    .range(crate::engine::doc_range(physical))?
                    .next()
                    .is_some();
            let walk = if rows_to_walk {
                Some(serde_bytes::ByteBuf::new())
            } else {
                kept.and_then(|row| row.walk)
            };
            put_late_from(
                txn,
                physical,
                &LateFrom {
                    superseded: crate::codec::oplog_key(&superseded).to_vec(),
                    db: db.into(),
                    name: logical.into(),
                    walk,
                },
            )?;
        }
        Ok(())
    }

    /// At the open of a store that had no late-from table (a restored one's: a backup does not carry it): every swapped name's events
    /// are judged as their arrival judges them, so each physical they supersede is owed its walk and a late write that arrives later
    /// is reported as on any member. Walks nothing: the purger does. Commits nothing when the register names no swapped name.
    pub(crate) fn judge_late_writes_at_open(&self) -> Result<()> {
        let txn = self.begin_write(crate::WriterHolder::Ddl)?;
        let names = crate::register::identity_names(&txn)?;
        if names.is_empty() {
            return txn.abort().map_err(Into::into);
        }
        for (db, logical) in &names {
            let (answer, _, _) = crate::ended_marks::fold_of_what_is_held(&txn, db, logical)?;
            self.judge_superseded_in(&txn, db, logical, &answer, Judging::Open)?;
        }
        txn.commit()
    }

    /// The writes to `physical` this member's oplog holds stamped above `from` and at or below `through` (all above `from` with none),
    /// each judged late and its record minted. The entries kept as never applied are read first, and always; the others only when
    /// something stored for the physical is stamped at or above `from`, which the physical's digest row says (or this transaction has
    /// yet to write into it), or when it has none.
    fn judge_oplog_above(
        &self,
        txn: &WriteTxn<'_>,
        db: &str,
        logical: &str,
        physical: CollectionId,
        from: Stamp,
        through: Option<Stamp>,
    ) -> Result<()> {
        use std::ops::Bound;
        let start = crate::codec::oplog_key(&from);
        let end = through.map(|through| crate::codec::oplog_key(&through));
        let upper = || match &end {
            Some(end) => Bound::Included(end.as_slice()),
            None => Bound::Unbounded,
        };
        let mut found: Vec<(kimmy_core::DocId, OutLoss)> = Vec::new();
        let mut take = |entry: &OplogEntry| {
            if entry.collection == physical
                && let (Some(loss), Some(id)) =
                    (loss_of_write(db, logical, entry), entry.doc_id.clone())
            {
                found.push((id, loss));
            }
        };
        {
            let oplog = txn.open_table(tables::OPLOG)?;
            let unapplied = txn.open_table(tables::OPLOG_UNAPPLIED)?;
            for row in unapplied.range((Bound::Excluded(start.as_slice()), upper()))? {
                let (key, _) = row?;
                if let Some(raw) = oplog.get(key.value())? {
                    take(&crate::codec::decode_oplog_entry(key.value(), raw.value())?);
                }
            }
            if stored_at_or_above(txn, physical, from.hlc)? {
                for row in oplog.range((Bound::Excluded(start.as_slice()), upper()))? {
                    let (key, value) = row?;
                    take(&crate::codec::decode_oplog_entry(key.value(), value.value())?);
                }
            }
        }
        // the versions pages brought of this physical, which were history on arrival and are no entry of the oplog
        for entry in crate::out_retained::read_in(txn, physical, &from, through.as_ref())? {
            take(&entry);
        }
        for (id, loss) in found {
            self.mint_out_loss_in_txn(txn, &id, loss)?;
        }
        Ok(())
    }

    /// One chunk of the walk of `physical`'s stored rows that its row in [`tables::OUT_LATE_FROM`] says is owed: at most `rows` rows
    /// from where the last chunk left off, each one stamped above the physical's late-from stamp judged late and its record minted,
    /// in a transaction of its own. The last chunk clears the mark, which is what lets the purger take the physical. `true` when no
    /// walk is owed any more. Asks the stop first, and is let go of between chunks.
    pub(crate) fn scan_chunk(&self, physical: CollectionId, rows: usize) -> Result<bool> {
        self.check_walk(crate::WalkScope::Background)?;
        let txn = self.begin_write(crate::WriterHolder::Drop)?;
        let Some(mut row) = late_from(&txn, physical)? else {
            txn.abort()?;
            return Ok(true);
        };
        let Some(cursor) = row.walk.take() else {
            txn.abort()?;
            return Ok(true);
        };
        let from = row.superseded()?;
        let mut found: Vec<(kimmy_core::DocId, OutLoss)> = Vec::new();
        let mut last: Option<Vec<u8>> = None;
        let mut visited = 0usize;
        {
            let docs = txn.open_table(tables::DOCS)?;
            let after = (!cursor.is_empty()).then_some(cursor.as_ref());
            for entry in docs.range(crate::engine::doc_range_after(physical, after))?.take(rows) {
                let (key, value) = entry?;
                visited += 1;
                last = Some(key.value().1.to_vec());
                let record = crate::codec::decode_doc_record_with_meta(value.value())?;
                if record.stamp > from
                    && let Some(found_here) = loss_of_row(&row.db, &row.name, physical, &record)
                {
                    found.push(found_here);
                }
            }
        }
        for (id, loss) in found {
            self.mint_out_loss_in_txn(&txn, &id, loss)?;
        }
        let done = visited < rows;
        if !done {
            row.walk = last.map(serde_bytes::ByteBuf::from);
        }
        put_late_from(&txn, physical, &row)?;
        txn.commit()?;
        Ok(done)
    }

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
            if physical_here(&txn, &record.loss, None)? == PhysicalHere::Gone {
                promote(&txn, &key, &value)?;
                promoted = true;
            }
        }
        if promoted { txn.commit() } else { txn.abort().map_err(Into::into) }
    }
}
