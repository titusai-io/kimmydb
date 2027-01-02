//! A swap's loss records on this member (ADR-272, decision 8): the records in effect, the ones received in position whose physical is
//! not buried here yet, and how a row of either is keyed, judged, backed up, restored and carried by a page.
//!
//! A record is an `OutLossRecord` entry. Its key is the logical name, the document, the window it belongs to, the place in the document
//! (none for a `document` collection) and the lost write's stamp: several members can mint one record, and they collapse by that key. A
//! row's value is the record's entry whole, under its stamp, so a row says everything the entry says (the document's `_id` with its
//! type, which the order-preserving key encoding of the `_id` does not keep) and a member that holds the row can serve, report and
//! carry the record without its entry.
//!
//! The key is of fixed length, so a page's carry can name any row as where it stopped: the document and the place enter it by a
//! digest of their encodings, and the row's value holds them in full. A row whose key does not derive from its value is damaged.
//!
//! **The window.** A `document` physical's records are unbounded: its key's window is `0`. A `field` physical's records are one per
//! lost cell, and a document holds at most `K` of them in effect, `K` being the loss cap of the physical the lost write was addressed
//! to: the window of its key. So one document's rows of one `K` are one range of the table, at most `K` rows long, and a name whose
//! physicals mix policies or `K`s keeps one window for each. **What a window keeps is one cell of each lost write before a second cell of
//! any** ([`kimmy_core::merge_state::window_keeps`]): the newest writes' first cells, then their second cells, the whole document of a
//! write first and its fields by name. The window is judged where a record enters the table (see [`put_in_effect`]), on every route, and
//! never again: the cells a member has held only grow, and more cells can only push a cell to a later place, so a cell that is refused or
//! evicted is refused again if it comes back.

use kimmy_core::merge_state::LossAt;
use kimmy_core::{CollectionId, OpKind, OplogEntry, OutLoss, Stamp, VersionVector};
use redb::{ReadableTable, TableDefinition};

use crate::engine::WriteTxn;
use crate::error::{Result, StorageError};
use crate::tables;

/// The length of a digest in a record's key: of the document's `_id` and of the place in the document.
const DIGEST_LEN: usize = 16;

/// The length of a record's key: the logical name's id, the document's digest, the window (`K`, two bytes), the lost write's stamp and
/// the place's digest.
pub(crate) const RECORD_KEY_LEN: usize = 8 + DIGEST_LEN + 2 + Stamp::KEY_LEN + DIGEST_LEN;

/// Where the window starts in a record's key: after the logical name's id and the document's digest.
const WINDOW_AT: usize = 8 + DIGEST_LEN;

/// The length of the part of a key that names a document's window: the name, the document and `K`.
const WINDOW_LEN: usize = WINDOW_AT + 2;

/// The length of a pending row's key: the physical's id, then the record's key.
pub(crate) const PENDING_KEY_LEN: usize = 8 + RECORD_KEY_LEN;

/// A record, as a row holds it: its key, its entry and the entry's body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Record {
    pub(crate) key: [u8; RECORD_KEY_LEN],
    pub(crate) entry: OplogEntry,
    pub(crate) loss: OutLoss,
}

/// A record's cell in its document's window: the lost write's stamp and the place in the document. What a window keeps of its cells is not
/// an order of single cells: it is [`kimmy_core::merge_state::window_keeps`], the same on every member, as the model's and the oracle's.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Rank(Stamp, LossAt);

impl Rank {
    /// The cell the rank is of: the lost write's stamp and the place in the document.
    fn cell(&self) -> (Stamp, LossAt) {
        (self.0, self.1.clone())
    }
}

/// One covered `OUT_LATE_FROM` entry handed from snapshot carry merge to post-grant burial:
/// `(physical, superseded, db, logical)`.
pub(crate) type LateFromTarget = (CollectionId, Stamp, String, String);

impl Record {
    /// The record an `OutLossRecord` entry is: its body must be an [`OutLoss`] whose names derive the entry's collection, and it must
    /// name a document. A cell that does not decode, or a cell with no window, is damaged.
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
        let key = key_of(entry.collection, &loss, id)?;
        Ok(Record { key, entry: entry.clone(), loss })
    }

    /// The window the record is judged by, `None` for a `document` physical's record, which has none.
    pub(crate) fn window(&self) -> Result<Option<Window>> {
        window_of(&self.key, &self.loss)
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

/// A record's window: where its document's window of `K` is in the table, and where the record ranks in it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Window {
    prefix: [u8; WINDOW_LEN],
    cap: usize,
    rank: Rank,
}

/// The window of the record `loss` with key `key`; `None` for a record outside any window.
fn window_of(key: &[u8; RECORD_KEY_LEN], loss: &OutLoss) -> Result<Option<Window>> {
    let Some(cell) = &loss.cell else { return Ok(None) };
    let (at, _) = cell.parts().map_err(|_| damaged("a loss record whose cell does not decode"))?;
    let mut prefix = [0u8; WINDOW_LEN];
    prefix.copy_from_slice(&key[..WINDOW_LEN]);
    Ok(Some(Window { prefix, cap: usize::from(cell.cap), rank: Rank(loss.loser, at) }))
}

/// The key of the record `loss` of the document `id` of the logical name `name`: its cell, if it has one, gives the window and the place.
/// A cell that does not decode, or one with no window, or one beside an image, is damaged.
fn key_of(
    name: CollectionId,
    loss: &OutLoss,
    id: &kimmy_core::DocId,
) -> Result<[u8; RECORD_KEY_LEN]> {
    let (cap, place) = match &loss.cell {
        None => (0, Vec::new()),
        Some(cell) => {
            if cell.cap == 0 || loss.image.is_some() {
                return Err(damaged("a loss record of a cell with no window, or with an image"));
            }
            let (at, _) =
                cell.parts().map_err(|_| damaged("a loss record whose cell does not decode"))?;
            (cell.cap, place_of(&at))
        }
    };
    Ok(record_key(name, &crate::docs::doc_key(id)?, cap, &place, &loss.loser))
}

/// The encoding of a place in a document that enters a record's key by its digest: the cell's place alone, whatever it kept.
fn place_of(at: &LossAt) -> Vec<u8> {
    kimmy_core::merge_state::MergeState::encode_loss_cell(at, None)
}

/// The key of a record: the logical name's id, a digest of the document's key encoding, the window `cap` (`K` of a `field` physical's cell,
/// `0` for a `document` physical's record), the lost write's stamp, and a digest of the place's encoding (all zero for none: a `document`
/// collection's record names the document whole).
pub(crate) fn record_key(
    name: CollectionId,
    doc_key: &[u8],
    cap: u16,
    place: &[u8],
    loser: &Stamp,
) -> [u8; RECORD_KEY_LEN] {
    let mut key = [0u8; RECORD_KEY_LEN];
    key[..8].copy_from_slice(&name.0.to_be_bytes());
    key[8..WINDOW_AT].copy_from_slice(&digest(doc_key));
    key[WINDOW_AT..WINDOW_LEN].copy_from_slice(&cap.to_be_bytes());
    key[WINDOW_LEN..WINDOW_LEN + Stamp::KEY_LEN].copy_from_slice(&crate::codec::oplog_key(loser));
    if !place.is_empty() {
        key[WINDOW_LEN + Stamp::KEY_LEN..].copy_from_slice(&digest(place));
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
    txn: &crate::capture::Txn,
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
    txn: &crate::capture::Txn,
    table: TableDefinition<'static, &'static [u8], &'static [u8]>,
) -> Result<bool> {
    use redb::TableHandle as _;
    let name = table.name();
    Ok(txn.list_tables()?.any(|held| held.name() == name))
}

/// Whether this member holds the record keyed `key` in effect.
pub(crate) fn holds_in_effect(txn: &crate::capture::Txn, key: &[u8]) -> Result<bool> {
    if !has_table(txn, tables::OUT_LOSS_RECORDS)? {
        return Ok(false);
    }
    Ok(txn.open_table(tables::OUT_LOSS_RECORDS)?.get(key)?.is_some())
}

/// Whether this member holds the record keyed `key`, of a write addressed to `physical`, in effect or waiting for that physical's burial:
/// the collapse. A record held only as an entry of the oplog, taken ahead of its position, is not held.
pub(crate) fn holds(
    txn: &crate::capture::Txn,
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

/// Where the physical a record's write was addressed to stands here. Live presence in `COLLECTIONS`
/// is checked first (never treat a still-served local physical as buried before `settle` flips the
/// visible head). When not standing locally, the identity is gone, a physical recorded in
/// `OUT_LATE_FROM` (including one whose register events and names row were compacted below
/// `tombstone_horizon`) is gone, and any other named physical is gone when the register's own
/// answer ends it (`dead`); otherwise it is not known to be buried yet and waits.
fn physical_here(
    txn: &crate::capture::Txn,
    loss: &OutLoss,
    answer: Option<&kimmy_core::register_function::Answer>,
) -> Result<PhysicalHere> {
    let identity = loss.physical == CollectionId::derive(&loss.db, &loss.name);
    let named = if identity {
        Some(loss.name.clone())
    } else {
        crate::register::physical_named(txn, loss.physical, &loss.db, &loss.name)?
    };
    let alive = {
        let collections = txn.open_table(tables::COLLECTIONS)?;
        match &named {
            Some(physical) => collections.get((loss.db.as_str(), physical.as_str()))?.is_some(),
            None => crate::engine::collection_stands_under(&collections, loss.physical)?,
        }
    };
    if alive {
        return Ok(PhysicalHere::Alive);
    }
    if identity || has_late_from_write(txn, loss.physical)? {
        return Ok(PhysicalHere::Gone);
    }
    let Some(physical) = named else { return Ok(PhysicalHere::Unknown) };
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
    /// Its physical is buried here, and the window of its document leaves it out: it is not entered, and never will
    /// be, whatever route brings it again.
    Refused,
}

/// A record enters this member's state (decision 8): in effect, told once, if the register here knows the physical its write was
/// addressed to and it is buried here or was never alive here; else it waits for that physical's burial, which a physical the register
/// does not know yet may still come to. One this member holds already, either way, is not entered again. A `field` cell enters its
/// document's window of `K` (see [`put_in_effect`]).
pub(crate) fn enter_in_txn(txn: &WriteTxn<'_>, record: &Record) -> Result<Entered> {
    if holds(txn, &record.key, record.loss.physical)? {
        return Ok(Entered::Held);
    }
    if physical_here(txn, &record.loss, None)? != PhysicalHere::Gone {
        txn.open_table(tables::OUT_LOSS_PENDING)?
            .insert(record.pending_key().as_slice(), record.value().as_slice())?;
        return Ok(Entered::Waiting);
    }
    Ok(if put_in_effect(txn, record)? { Entered::InEffect } else { Entered::Refused })
}

/// Why a record that reached its window was not kept, as `kimmy_out_loss_records_dropped_total{reason}` counts it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Dropped {
    /// The window of `K` leaves it out, so it was refused at entry.
    Outranked,
    /// A record the window prefers entered a window that was full, and this was one the window no longer keeps.
    Evicted,
}

impl Dropped {
    /// The slot of the reason in [`crate::OUT_LOSS_DROP_REASONS`].
    pub(crate) fn index(self) -> usize {
        match self {
            Dropped::Outranked => 0,
            Dropped::Evicted => 1,
        }
    }
}

/// The rows of the window `window` in effect, as (key, rank): every row of the document that shares its `K`. At most `K` rows; read by a
/// range of the table, whatever else the document holds.
fn window_rows(txn: &WriteTxn<'_>, window: &Window) -> Result<Vec<([u8; RECORD_KEY_LEN], Rank)>> {
    if !has_table(txn, tables::OUT_LOSS_RECORDS)? {
        return Ok(Vec::new());
    }
    let mut from = [0u8; RECORD_KEY_LEN];
    from[..WINDOW_LEN].copy_from_slice(&window.prefix);
    let mut through = [0xffu8; RECORD_KEY_LEN];
    through[..WINDOW_LEN].copy_from_slice(&window.prefix);
    let table = txn.open_table(tables::OUT_LOSS_RECORDS)?;
    let mut rows = Vec::new();
    for row in table.range(from.as_slice()..=through.as_slice())? {
        let (key, value) = row?;
        let held = judge_row(key.value(), value.value())?;
        let Some(held_window) = held.window()? else {
            return Err(damaged("a row of a window that is no cell's"));
        };
        rows.push((held.key, held_window.rank));
    }
    Ok(rows)
}

/// What a window says of a record that would enter it, read: `Err` when the window's `K` cells, with this one among them, leave it out
/// ([`kimmy_core::merge_state::window_keeps`]: one cell of each lost write before a second of any), else the rows it would put out
/// (those the window no longer keeps, once it is in).
fn judge_window(
    txn: &WriteTxn<'_>,
    window: &Window,
) -> Result<std::result::Result<Vec<[u8; RECORD_KEY_LEN]>, Dropped>> {
    let rows = window_rows(txn, window)?;
    let mine = window.rank.cell();
    let kept = kimmy_core::merge_state::window_keeps(
        rows.iter().map(|(_, held)| held.cell()).chain([mine.clone()]),
        window.cap,
    );
    if !kept.contains(&mine) {
        return Ok(Err(Dropped::Outranked));
    }
    Ok(Ok(rows
        .into_iter()
        .filter(|(_, held)| !kept.contains(&held.cell()))
        .map(|(key, _)| key)
        .collect()))
}

/// Put `record` in effect and tell of it, if its window keeps it: its row, and the `OutReplaced` observation, under this member's
/// origin and in the caller's transaction, published once that transaction commits. A `field` cell is judged by its document's window of
/// `K` first, as a key enters: refused (no row, no observation, counted) when the window leaves it out, else it enters and evicts
/// the rows the window no longer keeps (their rows are deleted with no tombstone, counted; the observations they were told by stay in the oplog).
/// `false` when it was refused.
fn put_in_effect(txn: &WriteTxn<'_>, record: &Record) -> Result<bool> {
    let evict = match record.window()? {
        None => Vec::new(),
        Some(window) => match judge_window(txn, &window)? {
            Ok(evict) => evict,
            Err(dropped) => {
                txn.note_out_loss_dropped(dropped);
                return Ok(false);
            }
        },
    };
    {
        let mut table = txn.open_table(tables::OUT_LOSS_RECORDS)?;
        for key in &evict {
            table.remove(key.as_slice())?;
            txn.note_out_loss_dropped(Dropped::Evicted);
        }
        table.insert(record.key.as_slice(), record.value().as_slice())?;
    }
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
    Ok(true)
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
/// reaches this member on its own route. Returns whether the transaction wrote: a row, a waiting record, or a refusal, which moves the
/// dropped counter the commit applies, as the route of a replicated entry counts it.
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

/// Whether a register event superseded `physical` here, so that a write to it is judged late ([`Engine::judge_late_write_in`]).
pub(crate) fn is_judged_late_in(txn: &WriteTxn<'_>, physical: CollectionId) -> Result<bool> {
    Ok(txn.open_table(tables::OUT_LATE_FROM)?.get(physical.0)?.is_some())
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

/// Whether `OUT_LATE_FROM` holds a row for `physical` (read transaction).
pub(crate) fn has_late_from_read(
    txn: &redb::ReadTransaction,
    physical: CollectionId,
) -> Result<bool> {
    match txn.open_table(tables::OUT_LATE_FROM) {
        Ok(table) => Ok(table.get(physical.0)?.is_some()),
        Err(redb::TableError::TableDoesNotExist(_)) => Ok(false),
        Err(e) => Err(e.into()),
    }
}

/// Whether `OUT_LATE_FROM` holds a row for `physical` (write transaction).
pub(crate) fn has_late_from_write(
    txn: &crate::capture::Txn,
    physical: CollectionId,
) -> Result<bool> {
    use redb::TableHandle as _;
    let name = tables::OUT_LATE_FROM.name();
    if !txn.list_tables()?.any(|held| held.name() == name) {
        return Ok(false);
    }
    Ok(txn.open_table(tables::OUT_LATE_FROM)?.get(physical.0)?.is_some())
}

/// Ensure `OUT_LATE_FROM[physical]` records a superseding stamp at or below `superseded`, keeping
/// any lower existing stamp and any existing `walk` cursor. Called before swap register compaction
/// deletes a `Bind` or `Create` event (or advances past the earliest event for the identity).
pub(crate) fn ensure_late_from_in(
    txn: &crate::capture::Txn,
    physical: CollectionId,
    superseded: &Stamp,
    db: &str,
    name: &str,
) -> Result<bool> {
    let existing = {
        let table = txn.open_table(tables::OUT_LATE_FROM)?;
        table.get(physical.0)?.map(|raw| raw.value().to_vec())
    };
    let existing = existing.map(|raw| decode_late_from(&raw)).transpose()?;
    if let Some(row) = &existing
        && row.superseded()? <= *superseded
    {
        return Ok(false);
    }
    let next = LateFrom {
        superseded: crate::codec::oplog_key(superseded).to_vec(),
        db: db.into(),
        name: name.into(),
        walk: existing.and_then(|row| row.walk),
    };
    txn.open_table(tables::OUT_LATE_FROM)?
        .insert(physical.0, bson::serialize_to_vec(&next)?.as_slice())?;
    Ok(true)
}

/// Distinct physical collection ids that currently have at least one waiting row in
/// `OUT_LOSS_PENDING` (read transaction).
pub(crate) fn pending_loss_physical_ids_read(
    txn: &redb::ReadTransaction,
) -> Result<std::collections::HashSet<CollectionId>> {
    let table = match txn.open_table(tables::OUT_LOSS_PENDING) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Default::default()),
        Err(e) => return Err(e.into()),
    };
    let mut ids = std::collections::HashSet::new();
    for row in table.iter()? {
        let (key, _) = row?;
        if let Some(prefix) = key.value().get(..8) {
            ids.insert(CollectionId(u64::from_be_bytes(prefix.try_into().expect("8 bytes"))));
        }
    }
    Ok(ids)
}

/// Distinct physical collection ids that currently have at least one waiting row in
/// `OUT_LOSS_PENDING` (write transaction).
pub(crate) fn pending_loss_physical_ids(
    txn: &crate::capture::Txn,
) -> Result<std::collections::HashSet<CollectionId>> {
    if !has_table(txn, tables::OUT_LOSS_PENDING)? {
        return Ok(Default::default());
    }
    let table = txn.open_table(tables::OUT_LOSS_PENDING)?;
    let mut ids = std::collections::HashSet::new();
    for row in table.iter()? {
        let (key, _) = row?;
        if let Some(prefix) = key.value().get(..8) {
            ids.insert(CollectionId(u64::from_be_bytes(prefix.try_into().expect("8 bytes"))));
        }
    }
    Ok(ids)
}

/// Physical collection ids whose `OUT_LATE_FROM` row still owes a stored-row late-write scan
/// (`walk: Some(_)`) (read transaction).
pub(crate) fn owed_scan_physical_ids_read(
    txn: &redb::ReadTransaction,
) -> Result<std::collections::HashSet<CollectionId>> {
    let table = match txn.open_table(tables::OUT_LATE_FROM) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Default::default()),
        Err(e) => return Err(e.into()),
    };
    let mut ids = std::collections::HashSet::new();
    for row in table.iter()? {
        let (key, value) = row?;
        if walk_owed(value.value())? {
            ids.insert(CollectionId(key.value()));
        }
    }
    Ok(ids)
}

/// Physical collection ids whose `OUT_LATE_FROM` row still owes a stored-row late-write scan
/// (`walk: Some(_)`) (write transaction).
pub(crate) fn owed_scan_physical_ids(
    txn: &crate::capture::Txn,
) -> Result<std::collections::HashSet<CollectionId>> {
    let table = txn.open_table(tables::OUT_LATE_FROM)?;
    let mut ids = std::collections::HashSet::new();
    for row in table.iter()? {
        let (key, value) = row?;
        if walk_owed(value.value())? {
            ids.insert(CollectionId(key.value()));
        }
    }
    Ok(ids)
}

/// All physical collection ids present in `OUT_LATE_FROM` (read transaction).
pub(crate) fn all_late_from_physical_ids_read(
    txn: &redb::ReadTransaction,
) -> Result<Vec<CollectionId>> {
    let table = match txn.open_table(tables::OUT_LATE_FROM) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
        Err(e) => return Err(e.into()),
    };
    let mut ids = Vec::new();
    for row in table.iter()? {
        let (key, _) = row?;
        ids.push(CollectionId(key.value()));
    }
    Ok(ids)
}

/// All physical collection ids present in `OUT_LATE_FROM` (write transaction).
pub(crate) fn all_late_from_physical_ids_write(
    txn: &crate::capture::Txn,
) -> Result<Vec<CollectionId>> {
    use redb::TableHandle as _;
    let name = tables::OUT_LATE_FROM.name();
    if !txn.list_tables()?.any(|held| held.name() == name) {
        return Ok(Vec::new());
    }
    let table = txn.open_table(tables::OUT_LATE_FROM)?;
    let mut ids = Vec::new();
    for row in table.iter()? {
        let (key, _) = row?;
        ids.push(CollectionId(key.value()));
    }
    Ok(ids)
}

/// `OUT_LATE_FROM` rows that cannot be re-derived from the sender's kept `REGISTER` rows
/// (i.e. physicals whose birth or earliest superseding event was compacted), formatted for
/// whole-database snapshot carry on the last page: `(physical_id_be_bytes, encoded LateFrom with
/// node-local walk cleared)`.
pub(crate) fn carry_late_from_rows(txn: &redb::ReadTransaction) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let table = match txn.open_table(tables::OUT_LATE_FROM) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
        Err(e) => return Err(e.into()),
    };
    let mut reg_cache = crate::register::DerivedLateFromCache::open(txn)?;
    let mut out = Vec::new();
    for row in table.iter()? {
        let (key, value) = row?;
        let phys_id = CollectionId(key.value());
        let mut decoded = decode_late_from(value.value())?;
        let superseded = decoded.superseded()?;
        if reg_cache.is_derived(phys_id, &decoded.db, &decoded.name, &superseded)? {
            continue;
        }
        decoded.walk = None;
        out.push((key.value().to_be_bytes().to_vec(), bson::serialize_to_vec(&decoded)?));
    }
    Ok(out)
}

/// All `OUT_LATE_FROM` rows as stored, for online backups (`T_OUT_LATE_FROM`).
pub(crate) fn backup_late_from_rows(
    txn: &redb::ReadTransaction,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let table = match txn.open_table(tables::OUT_LATE_FROM) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
        Err(e) => return Err(e.into()),
    };
    let mut out = Vec::new();
    for row in table.iter()? {
        let (key, value) = row?;
        out.push((key.value().to_be_bytes().to_vec(), value.value().to_vec()));
    }
    Ok(out)
}

/// Validate and decode a carried or backed-up `OUT_LATE_FROM` row.
fn judge_late_from_row(key: &[u8], value: &[u8]) -> Result<(CollectionId, LateFrom, Stamp)> {
    let id_bytes: [u8; 8] =
        key.try_into().map_err(|_| damaged("a late-from row key of the wrong length"))?;
    let row = decode_late_from(value)?;
    let superseded = row.superseded()?;
    Ok((CollectionId(u64::from_be_bytes(id_bytes)), row, superseded))
}

/// Restore a backed-up `OUT_LATE_FROM` row, refusing damaged keys or values.
pub(crate) fn restore_late_from_row(
    txn: &crate::capture::Txn,
    key: &[u8],
    value: &[u8],
) -> Result<()> {
    let (physical, _, _) = judge_late_from_row(key, value).map_err(|e| {
        StorageError::Database(format!(
            "the backup is refused as damaged: {e}; nothing was restored"
        ))
    })?;
    txn.open_table(tables::OUT_LATE_FROM)?.insert(physical.0, value)?;
    Ok(())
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
/// it (`kimmy_core::swap::document_image`), none for a delete. `None` for an entry that is no document write.
fn loss_of_write(db: &str, name: &str, entry: &OplogEntry) -> Option<OutLoss> {
    if !entry.kind.is_document() || entry.doc_id.is_none() {
        return None;
    }
    let (image, cut) = match entry.kind {
        OpKind::Delete => (None, false),
        _ => {
            let (image, cut) = kimmy_core::swap::document_image(entry.body.as_deref()?)?;
            (Some(image), cut)
        }
    };
    Some(OutLoss::of_document(db, name, entry.collection, entry.stamp, image, cut))
}

/// The loss limits a `field` physical's cells are cut and windowed by: `K` and the cut of the options its creation fixed, a fact of the
/// physical and the same on every member (a member's own configuration is not).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FieldLimits {
    cap: u16,
    cut: usize,
}

/// The limits of the physical `physical`, read once and asked again for the same physical: what a scan or a walk of one physical
/// needs for each of its rows.
#[derive(Default)]
struct LimitsOf(Option<(CollectionId, Option<FieldLimits>)>);

impl LimitsOf {
    /// `None` when the physical is no `field` physical, or its options are not held here.
    fn of(&mut self, txn: &WriteTxn<'_>, physical: CollectionId) -> Result<Option<FieldLimits>> {
        if let Some((held, limits)) = self.0
            && held == physical
        {
            return Ok(limits);
        }
        let limits = match crate::register::base_options_in(txn, physical)? {
            Some(options) if options.merge_policy == kimmy_core::MergePolicy::Field => {
                options.loss_limits.map(|l| FieldLimits { cap: l.cap, cut: l.cut_bytes as usize })
            }
            _ => None,
        };
        self.0 = Some((physical, limits));
        Ok(limits)
    }
}

/// The records of the late cells of a `field` document's state `meta`, a physical's write or version: the cells stamped above `after`
/// (`late_cells`), each one record, cut at the physical's cut, carrying the physical's `K`. The whole state is judged, whichever route
/// reads it: a write that makes cells of two stamps in one entry (an upsert that creates a document and increments it) carries the
/// later, and the cells of the earlier are as late.
#[allow(clippy::too_many_arguments)]
fn cell_losses(
    db: &str,
    name: &str,
    physical: CollectionId,
    limits: FieldLimits,
    id: &kimmy_core::DocId,
    meta: &[u8],
    after: &Stamp,
) -> Result<Vec<(kimmy_core::DocId, OutLoss)>> {
    let state = kimmy_core::merge_state::MergeState::decode_compact(meta)
        .map_err(|e| StorageError::Corrupt(format!("the merge state of a late write: {e:?}")))?;
    let cells = kimmy_core::merge_state::late_cells(
        &state,
        &crate::vector_source::mstamp_of(*after),
        None,
        limits.cut,
    );
    Ok(cells
        .into_iter()
        .map(|cell| {
            let loss = OutLoss::of_cell(
                db,
                name,
                physical,
                crate::vector_source::life_stamp(cell.stamp),
                limits.cap,
                &cell.at,
                cell.value.as_ref(),
            );
            (id.clone(), loss)
        })
        .collect())
}

/// The records of the late write or version `entry` of a physical of `db.name` that a register event at `after` superseded: one for a
/// `document` write, one for each late cell of a `field` write's state, the whole state whether the entry is a write's own or a page's
/// version of the document. A `field` physical whose options this member does not hold cannot be judged: it is logged and skipped
/// here, and the write is reported only if a member that holds the options judges it and its record reaches this one.
fn losses_of_entry(
    txn: &WriteTxn<'_>,
    db: &str,
    name: &str,
    entry: &OplogEntry,
    after: &Stamp,
    limits: &mut LimitsOf,
) -> Result<Vec<(kimmy_core::DocId, OutLoss)>> {
    let Some(id) = entry.doc_id.as_ref().filter(|_| entry.kind.is_document()) else {
        return Ok(Vec::new());
    };
    // (what the delete of an expiry carries in a `document` collection is no state)
    let meta = entry.meta.as_deref().filter(|_| entry.place().expired_version().is_none());
    let Some(meta) = meta else {
        return Ok(loss_of_write(db, name, entry)
            .map(|loss| (id.clone(), loss))
            .into_iter()
            .collect());
    };
    let Some(limits) = limits.of(txn, entry.collection)? else {
        tracing::warn!(
            db,
            name,
            "a late write of a field physical whose loss limits are not held here is not reported"
        );
        return Ok(Vec::new());
    };
    cell_losses(db, name, entry.collection, limits, id, meta, after)
}

/// The records of the stored row `record` of the document of a physical of `db.name`, read by the walk of the physical's rows: its body
/// as a write's post-image, or a delete when it is a tombstone that keeps its `_id`; the late cells of its state, when it is a `field`
/// row. Nothing for a tombstone that names no document (one written before tombstones kept it).
fn losses_of_row(
    txn: &WriteTxn<'_>,
    db: &str,
    name: &str,
    physical: CollectionId,
    record: &kimmy_core::DocRecord,
    after: &Stamp,
    limits: &mut LimitsOf,
) -> Result<Vec<(kimmy_core::DocId, OutLoss)>> {
    let Some(id) = record.id_for_tombstone() else { return Ok(Vec::new()) };
    let meta = record.meta.as_deref().filter(|_| record.place().expired_version().is_none());
    if let Some(meta) = meta {
        let Some(limits) = limits.of(txn, physical)? else {
            tracing::warn!(
                db,
                name,
                "a stored row of a field physical whose loss limits are not held here is not reported"
            );
            return Ok(Vec::new());
        };
        return cell_losses(db, name, physical, limits, &id, meta, after);
    }
    let (image, cut) = if record.deleted {
        (None, false)
    } else {
        let Some((image, cut)) = kimmy_core::swap::document_image(&record.body) else {
            return Ok(Vec::new());
        };
        (Some(image), cut)
    };
    Ok(vec![(id, OutLoss::of_document(db, name, physical, record.stamp, image, cut))])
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
    /// already: one for a `document` write, one for each cell the write made of a `field` write. Asked of every document write this
    /// member takes, applied or history. Reads one row of its physical.
    pub(crate) fn judge_late_write_in(&self, txn: &WriteTxn<'_>, entry: &OplogEntry) -> Result<()> {
        self.judge_late_entry_in(txn, entry)
    }

    /// [`Self::judge_late_write_in`], for an entry that is a write's own or a page's version of a document: a `field` document's whole
    /// state is judged cell by cell either way.
    fn judge_late_entry_in(&self, txn: &WriteTxn<'_>, entry: &OplogEntry) -> Result<()> {
        if !entry.kind.is_document() {
            return Ok(());
        }
        let Some(row) = late_from(txn, entry.collection)? else { return Ok(()) };
        let superseded = row.superseded()?;
        if entry.stamp <= superseded {
            return Ok(());
        }
        let found =
            losses_of_entry(txn, &row.db, &row.name, entry, &superseded, &mut LimitsOf::default())?;
        self.mint_found(txn, found)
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
        self.judge_late_entry_in(txn, entry)?;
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

    /// Merge `OUT_LATE_FROM` rows carried on the last page of a whole-database snapshot in the
    /// grant transaction: holds each row to `granted`, keeps the minimum superseding stamp per
    /// physical, judges oplog/retained entries above a newly lowered stamp, and marks any stored
    /// rows of that physical for the late-write scan when retention has collected past the stamp.
    ///
    /// Returns `(wrote, covered)` where `covered` lists every `(physical, superseded, db, logical)`
    /// covered by `granted` so the caller can bury any still-alive non-served local physical
    /// through the normal burial path and promote waiting loss records for buried physicals.
    pub(crate) fn merge_carried_late_from_in(
        &self,
        txn: &WriteTxn<'_>,
        rows: &[(serde_bytes::ByteBuf, serde_bytes::ByteBuf)],
        granted: &VersionVector,
    ) -> Result<(bool, Vec<LateFromTarget>)> {
        let mut wrote = false;
        let mut covered = Vec::new();
        for (key, value) in rows {
            let (physical, carried, superseded) = judge_late_from_row(key, value)?;
            if superseded.hlc > granted.get(superseded.origin()) {
                continue;
            }
            covered.push((physical, superseded, carried.db.clone(), carried.name.clone()));
            let kept = late_from(txn, physical)?;
            let held = kept.as_ref().map(LateFrom::superseded).transpose()?;
            if held.is_some_and(|held| held <= superseded) {
                continue;
            }
            self.judge_oplog_above(txn, &carried.db, &carried.name, physical, superseded, held)?;
            let oplog_holds_every_write = !retention_collected_above(txn, &superseded)?;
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
                    db: carried.db,
                    name: carried.name,
                    walk,
                },
            )?;
            wrote = true;
        }
        Ok((wrote, covered))
    }

    /// At the open of a store that had no late-from table (e.g. an upgraded store or a restore
    /// from a backup predating `T_OUT_LATE_FROM`): every swapped name's events are judged as their
    /// arrival judges them, so each physical they supersede is owed its walk and a late write that
    /// arrives later is reported as on any member. Walks nothing: the purger does. Commits nothing
    /// when the register names no swapped name.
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
        let mut limits = LimitsOf::default();
        let mut take = |entry: &OplogEntry| -> Result<()> {
            if entry.collection == physical {
                found.extend(losses_of_entry(txn, db, logical, entry, &from, &mut limits)?);
            }
            Ok(())
        };
        {
            let oplog = txn.open_table(tables::OPLOG)?;
            let unapplied = txn.open_table(tables::OPLOG_UNAPPLIED)?;
            for row in unapplied.range((Bound::Excluded(start.as_slice()), upper()))? {
                let (key, _) = row?;
                if let Some(raw) = oplog.get(key.value())? {
                    take(&crate::codec::decode_oplog_entry(key.value(), raw.value())?)?;
                }
            }
            if stored_at_or_above(txn, physical, from.hlc)? {
                for row in oplog.range((Bound::Excluded(start.as_slice()), upper()))? {
                    let (key, value) = row?;
                    take(&crate::codec::decode_oplog_entry(key.value(), value.value())?)?;
                }
            }
        }
        // the versions pages brought of this physical, which were history on arrival and are no entry of the oplog
        for entry in crate::out_retained::read_in(txn, physical, &from, through.as_ref())? {
            take(&entry)?;
        }
        self.mint_found(txn, found)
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
        let mut limits = LimitsOf::default();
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
                if record.stamp > from {
                    found.extend(losses_of_row(
                        &txn,
                        &row.db,
                        &row.name,
                        physical,
                        &record,
                        &from,
                        &mut limits,
                    )?);
                }
            }
        }
        self.mint_found(&txn, found)?;
        let done = visited < rows;
        if !done {
            row.walk = last.map(serde_bytes::ByteBuf::from);
        }
        put_late_from(&txn, physical, &row)?;
        txn.commit()?;
        Ok(done)
    }

    /// Mint the records of the late writes this member found, in the transaction that found them (see [`Self::mint_out_loss_in_txn`]).
    /// The cells of one document that one window judges are minted newest write first, and only those the window keeps of them and of the
    /// cells it holds ([`kimmy_core::merge_state::window_keeps`]): the others are outranked by cells that are entries every member will
    /// hold, so no member keeps them whichever way they come, and a late insert of a hundred fields is `K` records, not a hundred (the
    /// rest are counted as refused). A cell found twice counts once.
    fn mint_found(
        &self,
        txn: &WriteTxn<'_>,
        mut found: Vec<(kimmy_core::DocId, OutLoss)>,
    ) -> Result<()> {
        if found.iter().any(|(_, loss)| loss.cell.is_some()) {
            let name_of = |loss: &OutLoss| CollectionId::derive(&loss.db, &loss.name);
            let mut ranked = Vec::with_capacity(found.len());
            for (id, loss) in found {
                let window = window_of(&key_of(name_of(&loss), &loss, &id)?, &loss)?;
                ranked.push((crate::docs::doc_key(&id)?, window, id, loss));
            }
            ranked.sort_by(|a, b| {
                a.0.cmp(&b.0)
                    .then_with(|| {
                        a.1.as_ref().map(|w| w.prefix).cmp(&b.1.as_ref().map(|w| w.prefix))
                    })
                    .then_with(|| b.1.as_ref().map(|w| &w.rank).cmp(&a.1.as_ref().map(|w| &w.rank)))
            });
            // One cell found twice is one cell: a kept entry is read from the marks of the unapplied and from the oplog range, and a page's
            // versions of one document repeat each other's cells. Counted twice, a copy would take the place of a cell that belongs in the
            // window. The copies are equal, a record's body being a function of its key.
            ranked.dedup_by(|a, b| a.1.is_some() && a.0 == b.0 && a.1 == b.1);
            let mut kept: Vec<(kimmy_core::DocId, OutLoss)> = Vec::with_capacity(ranked.len());
            let mut ranked = ranked.into_iter().peekable();
            while let Some(first) = ranked.next() {
                let same = |a: &(Vec<u8>, Option<Window>, _, _),
                            b: &(Vec<u8>, Option<Window>, _, _)| {
                    a.0 == b.0 && a.1.as_ref().map(|w| w.prefix) == b.1.as_ref().map(|w| w.prefix)
                };
                let mut group = vec![first];
                while let Some(next) = ranked.next_if(|next| same(&group[0], next)) {
                    group.push(next);
                }
                let Some(window) = group[0].1.clone() else {
                    kept.extend(group.into_iter().map(|(_, _, id, loss)| (id, loss)));
                    continue;
                };
                // the document's window as this member holds it, with the cells found: what the window keeps of them is what is made,
                // and the rest are outranked by cells every member will hold, whichever way they come
                let keep = kimmy_core::merge_state::window_keeps(
                    window_rows(txn, &window)?
                        .iter()
                        .map(|(_, held)| held.cell())
                        .chain(group.iter().filter_map(|g| g.1.as_ref().map(|w| w.rank.cell()))),
                    window.cap,
                );
                for (_, found_window, id, loss) in group {
                    if found_window.is_some_and(|w| keep.contains(&w.rank.cell())) {
                        kept.push((id, loss));
                    } else if !holds(txn, &key_of(name_of(&loss), &loss, &id)?, loss.physical)? {
                        // a cell held already is found again by the state of a later write; it is counted when the cell that outranks it
                        // enters and evicts it, and refused only if it is not here to be evicted. A cell held that is pending (waiting for the
                        // burial of its physical) is not in the window's rows: it is judged when it is promoted, not counted here
                        txn.note_out_loss_dropped(Dropped::Outranked);
                    }
                }
            }
            found = kept;
        }
        for (id, loss) in found {
            self.mint_out_loss_in_txn(txn, &id, loss)?;
        }
        Ok(())
    }

    /// Mint the record of a late write this member found, in the transaction that found it (ADR-272, decision 8): under this member's
    /// origin, above everything it has witnessed, appended and served onward, and entered into this member's state. A record this member
    /// holds already, in effect or waiting for its physical's burial, is not minted again: `None`. Nor is one that the window of its
    /// document refuses: when the records in effect leave a `field` cell out of the window, they are entries every member will hold, so
    /// every member refuses the cell too, and this one makes no entry for it (counted). The transaction's commit flushes on its own, as every swap
    /// mint's does, and counts the record (`kimmy_out_loss_records_total{kind="late_write"}`) once it has landed.
    pub(crate) fn mint_out_loss_in_txn(
        &self,
        txn: &WriteTxn<'_>,
        id: &kimmy_core::DocId,
        loss: OutLoss,
    ) -> Result<Option<OplogEntry>> {
        let name = CollectionId::derive(&loss.db, &loss.name);
        let key = key_of(name, &loss, id)?;
        if holds(txn, &key, loss.physical)? {
            return Ok(None);
        }
        if let Some(window) = window_of(&key, &loss)?
            && let Err(dropped) = judge_window(txn, &window)?
        {
            txn.note_out_loss_dropped(dropped);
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
