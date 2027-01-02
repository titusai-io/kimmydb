//! The vector records a member holds **aside** (AS-1 to AS-7).
//!
//! Under merge policy `field`, a member that has not heard of a delete can hold a set S made from the life the delete
//! ends, and meet a set N made from the life inserted after it. The order of sets ranks them by stamp and S can win, so
//! N is refused or removed; when the delete arrives S is cleaned up and nothing offers N again. A member cannot judge
//! N there: it has not heard of N's life. So it does not.
//!
//! - **AS-1. The side.** A non-marker record of a `field` document that reaches a door from another member (an entry,
//!   a page row or a converge row) and names a life this member has not heard of goes to [`tables::VECTOR_ASIDE`], not
//!   to the vector collection. It is not compared with the set held and it removes nothing. Its entry joins the log as
//!   a refused row's does (kept, marked as never applied, served onward). A life is heard of when the stored state of
//!   the document holds it, alive or dead, or when it is absent and its time is below the state's horizon; a member
//!   that holds no state of the document has heard of none. A local put never goes aside.
//! - **AS-2. Promotion.** A record whose every life this member has heard of is taken off the side and offered to the
//!   ordinary door as if it arrived then, and leaves the side whatever the door says (stored, or refused and named),
//!   unless the door would put it back (AS-6), in which case it stays as it is. It is asked at the commit of every
//!   transaction that wrote the document's stored state, in that transaction, and by the retention pass.
//! - **AS-3. Collapse.** The side holds one set of a document for each list of lives: the higher by the order of sets
//!   stays, and the lower is refused and named `LowerThanTheSetHeld`.
//! - **AS-4. Pages carry the side.** A whole snapshot's page of a vector collection carries the records aside in the
//!   form of its stored rows, so its grant of coverage never covers an entry the page did not hand over. Scoped and
//!   converge pages grant no coverage and do not carry it. A page never ends inside one key: the stored row and every
//!   row aside at it travel together, so a promotion between two pages loses nothing.
//! - **AS-5. Collection.** The retention pass, in chunks of its own transactions, removes a record aside whose
//!   collection or parent is gone or that is history; promotes one whose lives are all heard of; and, of a document
//!   this member holds no state of, removes one only after it has been aside here longer than the join retention and
//!   the clock bound with no pull in flight, named `MadeFromEndedLives`, judged with the document's other records by
//!   the newest arrival among them and removed with them. Its time aside starts again at a restore. It never judges a
//!   life by its stamp. A record of a document whose state this member holds, naming a life above the state's horizon
//!   that never arrives, stays until the document is written again, its collection goes, or it is history: the
//!   horizon says that life may yet arrive.
//! - **AS-6. The loser of two sets of different lives is kept.** Where the door ranks a set below the one held and the
//!   two name different lives, the lower is held aside unless its lives are a subset of the higher's; a stored set a
//!   higher one displaces is held aside in that case too, as its own entries. Asked only of a document whose state this
//!   member holds.
//! - **AS-7. A life that ends with no delete.** A join of a document's state that ends a life with no delete (a first
//!   insert lost to a newer one) removes the held non-marker set whose lives are all ended, and writes no marker.
//!
//! A rewind removes the records aside stamped above its target with their entries, and those it restores as stored,
//! and never stores a set of a life the document, as the rewind leaves it, has not heard of.

use std::collections::hash_map::Entry;
use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};

use bson::doc;
use kimmy_core::{CollectionId, DocId, MergePolicy, OplogEntry, VectorRecord};
use redb::{ReadableDatabase, ReadableTable, ReadableTableMetadata};
use tracing::warn;

use crate::codec;
use crate::engine::{Position, WriteTxn};
use crate::error::{Result, StorageError};
use crate::meta::CollectionMeta;
use crate::tables;
use crate::vector_source::DocumentLifeState;

/// Rows of the side the retention pass visits per pass. A larger side is covered over the passes that follow, each
/// resuming where the last stopped (ADR-151).
pub const ASIDE_SCAN_BUDGET: usize = 100_000;

/// Rows of the side the retention pass judges per transaction of its writer, which it lets go between two (ADR-151).
pub const ASIDE_COLLECT_CHUNK: usize = 1_000;

/// What became of records held aside, since this member started, by outcome: the series of
/// `kimmy_vector_aside_total`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AsideCounts {
    /// Records that went aside.
    pub held: u64,
    /// Records the door stored when their lives were heard of.
    pub stored: u64,
    /// Records refused and named: at promotion, or by the collapse.
    pub refused: u64,
    /// Records removed without being stored: by the retention pass (their collection or parent gone, history, or
    /// their lives never heard of), and by the purge of a dropped collection.
    pub collected: u64,
}

/// The values of `outcome` in `kimmy_vector_aside_total`, in the order of [`AsideCounts::by_outcome`].
pub const ASIDE_OUTCOMES: [&str; 4] = ["held", "stored", "refused", "collected"];

impl AsideCounts {
    /// The counts in the order of [`ASIDE_OUTCOMES`].
    pub fn by_outcome(&self) -> [u64; 4] {
        [self.held, self.stored, self.refused, self.collected]
    }
}

/// What became of a record aside: the slot of its count, in the order of [`ASIDE_OUTCOMES`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    Held = 0,
    Stored = 1,
    Refused = 2,
    Collected = 3,
}

/// The outcomes of records aside, counted: an engine's since it opened, or a transaction's until it commits. A
/// transaction's move to its engine's only once its commit has landed, so a transaction that aborts counts nothing.
#[derive(Debug, Default)]
pub(crate) struct Counts([AtomicU64; 4]);

impl Counts {
    pub(crate) fn note(&self, outcome: Outcome, n: u64) {
        self.0[outcome as usize].fetch_add(n, Ordering::Relaxed);
    }

    pub(crate) fn add(&self, by: [u64; 4]) {
        for (slot, n) in self.0.iter().zip(by) {
            if n != 0 {
                slot.fetch_add(n, Ordering::Relaxed);
            }
        }
    }

    pub(crate) fn read(&self) -> [u64; 4] {
        std::array::from_fn(|i| self.0[i].load(Ordering::Relaxed))
    }
}

/// The length of a set id in a key of [`tables::VECTOR_ASIDE`].
const SET_LEN: usize = kimmy_core::HLC_ENCODED_LEN;

/// The key of a record aside: its chunk's key, then its set.
fn aside_key(chunk_key: &[u8], set: kimmy_core::Hlc) -> Vec<u8> {
    let mut key = Vec::with_capacity(chunk_key.len() + SET_LEN);
    key.extend_from_slice(chunk_key);
    key.extend_from_slice(&set.to_bytes());
    key
}

/// The chunk's key a key of [`tables::VECTOR_ASIDE`] begins with.
pub(crate) fn chunk_key_of(key: &[u8]) -> &[u8] {
    &key[..key.len().saturating_sub(SET_LEN)]
}

/// The key after every row aside of the chunk at `chunk_key`, and before the next chunk's.
pub(crate) fn past_every_set(chunk_key: &[u8]) -> Vec<u8> {
    let mut key = chunk_key.to_vec();
    key.extend_from_slice(&[0xFF; SET_LEN]);
    key
}

/// The length of the arrival time a row of [`tables::VECTOR_ASIDE`] begins with.
const ARRIVAL_LEN: usize = 8;

/// The length of the parent's id that follows it.
const PARENT_LEN: usize = 8;

/// A row of [`tables::VECTOR_ASIDE`]: when it went aside on this member, by this member's wall clock in milliseconds
/// (AS-5 reads it where the member holds no state of the document, and a restore sets it to the restore's time), the id
/// of the vector collection's parent (the key of the document's row in [`tables::VECTOR_ASIDE_DOCS`] begins with it),
/// then the entry's oplog key and the entry.
fn encode_row(entry: &OplogEntry, arrival_ms: u64, parent: u64) -> Vec<u8> {
    let mut out = arrival_ms.to_be_bytes().to_vec();
    out.extend_from_slice(&parent.to_be_bytes());
    out.extend_from_slice(&codec::oplog_key(&entry.stamp));
    out.extend_from_slice(&codec::encode_oplog_entry(entry));
    out
}

fn too_short() -> StorageError {
    StorageError::Corrupt("a record held aside is too short".into())
}

/// The entry a row of [`tables::VECTOR_ASIDE`] holds.
pub(crate) fn decode_row(value: &[u8]) -> Result<OplogEntry> {
    if value.len() < ARRIVAL_LEN + PARENT_LEN + codec::STAMP_LEN {
        return Err(too_short());
    }
    let (key, entry) = value[ARRIVAL_LEN + PARENT_LEN..].split_at(codec::STAMP_LEN);
    codec::decode_oplog_entry(key, entry)
}

/// When a row of [`tables::VECTOR_ASIDE`] went aside on this member.
pub(crate) fn arrival_of(value: &[u8]) -> Result<u64> {
    let bytes: [u8; ARRIVAL_LEN] =
        value.get(..ARRIVAL_LEN).and_then(|bytes| bytes.try_into().ok()).ok_or_else(too_short)?;
    Ok(u64::from_be_bytes(bytes))
}

/// The id of the parent a row of [`tables::VECTOR_ASIDE`] names.
fn parent_of(value: &[u8]) -> Result<u64> {
    let bytes: [u8; PARENT_LEN] = value
        .get(ARRIVAL_LEN..ARRIVAL_LEN + PARENT_LEN)
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or_else(too_short)?;
    Ok(u64::from_be_bytes(bytes))
}

/// A row of [`tables::VECTOR_ASIDE`] as a restore writes it: its arrival time is the restore's, since the time it went
/// aside is the source member's clock and not this one's.
pub(crate) fn restored_row(value: &[u8], now_ms: u64) -> Result<Vec<u8>> {
    parent_of(value)?;
    let mut out = now_ms.to_be_bytes().to_vec();
    out.extend_from_slice(&value[ARRIVAL_LEN..]);
    Ok(out)
}

/// One record aside, as it is held.
struct SideRow {
    key: Vec<u8>,
    /// When it went aside on this member ([`arrival_of`]).
    arrival: u64,
    entry: OplogEntry,
    record: VectorRecord,
}

/// The key every chunk of `source`'s run begins with, in a vector collection and on the side alike.
fn run_of(source: &DocId) -> Result<Vec<u8>> {
    let after = kimmy_core::keyenc::encode(&bson::Bson::String(VectorRecord::run_prefix(source)))?;
    Ok(after[..after.len() - 2].to_vec())
}

/// The entry and the record of a row of [`tables::VECTOR_ASIDE`], or `None`, logged and counted, where it does not
/// decode: one unreadable row is skipped, never the end of every later commit of its document.
fn read_row(txn: &WriteTxn<'_>, value: &[u8]) -> Option<(OplogEntry, VectorRecord)> {
    let read = decode_row(value).ok().and_then(|entry| {
        let record = bson::deserialize_from_slice::<VectorRecord>(entry.body.as_deref()?).ok()?;
        Some((entry, record))
    });
    if read.is_none() {
        unreadable(txn.engine(), "a record held aside");
    }
    read
}

/// Log and count a row of the side that does not decode.
fn unreadable(engine: &crate::Engine, what: &str) {
    engine.aside_unreadable.fetch_add(1, Ordering::Relaxed);
    warn!(what, "a row of the side does not decode; it is skipped");
}

/// The records `shadow` holds aside of the document `source`, as `txn` has them.
fn side_rows_of_in(txn: &WriteTxn<'_>, shadow: u64, source: &DocId) -> Result<Vec<SideRow>> {
    let run = run_of(source)?;
    let side = txn.open_table(tables::VECTOR_ASIDE)?;
    let mut rows = Vec::new();
    for row in side.range((shadow, run.as_slice())..)? {
        let (key, value) = row?;
        let (id, key) = key.value();
        if id != shadow || !key.starts_with(&run) {
            break;
        }
        let Some((entry, record)) = read_row(txn, value.value()) else {
            continue;
        };
        // The prefix is not proof of the owner: a String `_id` may hold a `#`.
        if record.source == *source {
            rows.push(SideRow {
                key: key.to_vec(),
                arrival: arrival_of(value.value())?,
                entry,
                record,
            });
        }
    }
    Ok(rows)
}

/// The parent of `shadow`, where it is a `field` collection.
fn field_parent_in(txn: &WriteTxn<'_>, shadow: &CollectionMeta) -> Result<Option<CollectionMeta>> {
    Ok(crate::vector_set::parent_in_txn(txn, shadow)?
        .filter(|parent| parent.merge_policy == MergePolicy::Field))
}

/// The vector collection standing under `id`, as `txn` has it.
fn shadow_by_id_in(txn: &WriteTxn<'_>, id: u64) -> Result<Option<CollectionMeta>> {
    let collections = txn.open_table(tables::COLLECTIONS)?;
    for row in collections.iter()? {
        let (_, value) = row?;
        let meta: CollectionMeta = crate::codec::from_row(value.value())?;
        if meta.id == CollectionId(id) && kimmy_core::vector_meta::is_shadow(&meta.name) {
            return Ok(Some(meta));
        }
    }
    Ok(None)
}

/// Remove the row of [`tables::VECTOR_ASIDE_DOCS`] of the document `source` of `parent` where `shadow` holds nothing
/// aside of it any more, in `txn`.
fn forget_document_if_nothing_aside_in(
    txn: &WriteTxn<'_>,
    parent: u64,
    shadow: u64,
    source: &DocId,
) -> Result<()> {
    if side_rows_of_in(txn, shadow, source)?.is_empty() {
        let key = crate::docs::doc_key(source)?;
        if txn.open_table(tables::VECTOR_ASIDE_DOCS)?.remove((parent, key.as_slice()))?.is_some() {
            txn.note_aside_docs_rows(-1);
        }
    }
    Ok(())
}

/// Remove the row `key` of `shadow` from the side, in `txn`. Returns whether it was there.
fn remove_aside_row_in(txn: &WriteTxn<'_>, shadow: u64, key: &[u8]) -> Result<bool> {
    let removed = txn.open_table(tables::VECTOR_ASIDE)?.remove((shadow, key))?.is_some();
    if removed {
        txn.note_aside_rows(-1);
    }
    Ok(removed)
}

/// How the AS-1 test came out for a record at a door: whether it goes aside, and, where the test read it, the life
/// state of its document, so the door does not read it again.
pub(crate) struct Judged {
    pub(crate) aside: bool,
    pub(crate) life_state: Option<Option<DocumentLifeState>>,
}

impl crate::Engine {
    /// **AS-1**: whether `record`, of a row `id` that another member wrote and that reaches a door of `shadow` in
    /// `txn`, names a life this member has not heard of, and so goes aside. Only a non-marker chunk of a `field`
    /// document that names a life: a marker is judged by lives alone and never reads the document (LF-4), and a record
    /// that names no life has none to wait for.
    pub(crate) fn judge_aside_in(
        &self,
        txn: &WriteTxn<'_>,
        shadow: &CollectionMeta,
        id: &DocId,
        record: &VectorRecord,
    ) -> Result<Judged> {
        if record.marker
            || record.source_lives.is_empty()
            || VectorRecord::parse_id(id).is_none()
            || !kimmy_core::vector_meta::is_shadow(&shadow.name)
        {
            return Ok(Judged { aside: false, life_state: None });
        }
        let Some(parent) = field_parent_in(txn, shadow)? else {
            return Ok(Judged { aside: false, life_state: None });
        };
        let state = self.document_life_state_in(txn, &parent, &record.source)?;
        let aside = match &state {
            Some(state) => state.unheard(&record.source_lives, record.source_stamp()),
            // No stored state of the document: no life of it is heard of.
            None => true,
        };
        Ok(Judged { aside, life_state: Some(state) })
    }

    /// **AS-1 and AS-3**: hold `entry`, whose record is `record`, aside in `shadow`, in `txn`. The side keeps one set of
    /// the document for each list of lives: where it holds another set of the same lives, the lower by the order of
    /// sets is refused and named, the arriving one included. Between two rows of one key and one set, the row stamps
    /// decide, and an equal stamp is the same row again. Returns whether the record was refused, and so named here.
    pub(crate) fn hold_aside_in(
        &self,
        txn: &WriteTxn<'_>,
        shadow: &CollectionMeta,
        entry: &OplogEntry,
        record: &VectorRecord,
    ) -> Result<bool> {
        let Some(id) = entry.doc_id.as_ref() else {
            return Err(StorageError::Corrupt("a record held aside names no row".into()));
        };
        let held = side_rows_of_in(txn, shadow.id.0, &record.source)?;
        let incoming = record.set_head();
        let rivals: Vec<&SideRow> = held
            .iter()
            .filter(|row| {
                row.record.source_lives == record.source_lives && row.record.set != record.set
            })
            .collect();
        if rivals.iter().any(|row| row.record.set_head().cmp_set(&incoming).is_gt()) {
            note_refused(txn, shadow, id, entry.stamp, record)?;
            txn.note_aside_outcome(Outcome::Refused);
            return Ok(true);
        }
        for row in &rivals {
            if remove_aside_row_in(txn, shadow.id.0, &row.key)? {
                let row_id = row.entry.doc_id.clone().unwrap_or_else(|| id.clone());
                note_refused(txn, shadow, &row_id, row.entry.stamp, &row.record)?;
                txn.note_aside_outcome(Outcome::Refused);
            }
        }
        let parent = field_parent_in(txn, shadow)?;
        let chunk_key = crate::docs::doc_key(id)?;
        let key = aside_key(&chunk_key, record.set);
        let same = held.iter().find(|row| row.key == key);
        if same.is_none_or(|row| entry.stamp.wins_over(&row.entry.stamp)) {
            // Its arrival on this member, by this member's clock: AS-5 judges a record with no state by how long it has
            // been aside here, never by its stamp.
            let row = encode_row(
                entry,
                self.clock_bound_now_ms(),
                parent.as_ref().map_or(0, |parent| parent.id.0),
            );
            // The count moves by what the table holds at the key, not by what decodes there: a row that does not
            // decode is replaced, and the side holds no more rows than it did.
            let replaced = txn
                .open_table(tables::VECTOR_ASIDE)?
                .insert((shadow.id.0, key.as_slice()), row.as_slice())?
                .is_some();
            if !replaced {
                txn.note_aside_rows(1);
            }
            if same.is_none() {
                txn.note_aside_outcome(Outcome::Held);
            }
        }
        if let Some(parent) = parent {
            let key = crate::docs::doc_key(&record.source)?;
            let value = bson::serialize_to_vec(&doc! {
                "id": record.source.to_bson(),
                "db": shadow.db.as_str(),
                "shadow": shadow.name.as_str(),
            })?;
            let replaced = txn
                .open_table(tables::VECTOR_ASIDE_DOCS)?
                .insert((parent.id.0, key.as_slice()), value.as_slice())?
                .is_some();
            if !replaced {
                txn.note_aside_docs_rows(1);
            }
        }
        Ok(false)
    }

    /// **AS-2**: offer to the door every record aside of each document whose stored state `txn` wrote, whose lives
    /// this member has now heard of. Asked at the commit, after the last row of the transaction and before the marks
    /// and the removal records, which see what it stored and removed.
    pub(crate) fn promote_aside_in(&self, txn: &WriteTxn<'_>) -> Result<()> {
        let written = txn.take_states_written();
        if written.is_empty() {
            return Ok(());
        }
        #[cfg(test)]
        {
            side_work::note();
            if self.promotion_at_commit_off.load(Ordering::Relaxed) {
                return Ok(());
            }
        }
        let mut documents = Vec::new();
        {
            let documents_aside = txn.open_table(tables::VECTOR_ASIDE_DOCS)?;
            for (parent, key) in &written {
                if let Some(value) = documents_aside.get((*parent, key.as_slice()))? {
                    documents.push((*parent, key.clone(), value.value().to_vec()));
                }
            }
        }
        for (parent, key, value) in documents {
            let Some((source, db, name)) = read_document_aside(&value) else {
                unreadable(self, "a document held aside");
                continue;
            };
            let shadow = {
                let collections = txn.open_table(tables::COLLECTIONS)?;
                match collections.get((db.as_str(), name.as_str()))? {
                    Some(raw) => Some(crate::codec::from_row::<CollectionMeta>(raw.value())?),
                    None => None,
                }
            };
            match shadow {
                Some(shadow) => {
                    self.promote_document_in(txn, &shadow, &source)?;
                    forget_document_if_nothing_aside_in(txn, parent, shadow.id.0, &source)?;
                }
                // Its vector collection is gone, and what it held aside with it.
                None => {
                    if txn
                        .open_table(tables::VECTOR_ASIDE_DOCS)?
                        .remove((parent, key.as_slice()))?
                        .is_some()
                    {
                        txn.note_aside_docs_rows(-1);
                    }
                }
            }
        }
        Ok(())
    }

    /// Offer each record aside of `source` in `shadow` whose lives are all heard of to the ordinary door, in `txn`,
    /// unless the door would hold it aside again (AS-6): that one stays as it is, its row, its time aside and the counts
    /// untouched. Returns how many left the side.
    pub(crate) fn promote_document_in(
        &self,
        txn: &WriteTxn<'_>,
        shadow: &CollectionMeta,
        source: &DocId,
    ) -> Result<usize> {
        let rows = side_rows_of_in(txn, shadow.id.0, source)?;
        if rows.is_empty() {
            return Ok(0);
        }
        let Some(parent) = field_parent_in(txn, shadow)? else {
            return Ok(0);
        };
        // The state of the document is the same for every row: promoting a vector row writes no state.
        let Some(state) = self.document_life_state_in(txn, &parent, source)? else {
            return Ok(0);
        };
        let mut left = 0;
        for row in rows {
            if row.entry.doc_id.is_none()
                || state.unheard(&row.record.source_lives, row.record.source_stamp())
            {
                continue;
            }
            if self.door_keeps_aside_in(txn, shadow, &row.record, &state)? {
                continue;
            }
            if !remove_aside_row_in(txn, shadow.id.0, &row.key)? {
                continue;
            }
            left += 1;
            // `Hold`: the entry is already this member's, in its log as never applied or not at all (a page's row),
            // and its coverage was taken when it arrived. Stored, it is appended as applied, and an entry the log held
            // as never applied moves; refused, it stays as it is.
            let applied = self.apply_remote_in_txn(txn, shadow, &row.entry, Position::Hold)?;
            if let crate::docs::RemoteApplied::Applied { .. } = applied {
                // No report follows this apply: the index is told by the generation, and a reader by the mark.
                txn.note_vector_rows_removed(shadow.id);
                txn.note_state_applied(&shadow.db, &shadow.name);
            }
            // Stored is what the collection holds after the door, not what the door answered: a refusal by name that
            // removed a held set first answers as a write, and the same write already stored by another route answers
            // as one too.
            let stored =
                match txn.open_table(tables::DOCS)?.get((shadow.id.0, chunk_key_of(&row.key)))? {
                    Some(raw) => codec::decode_doc_record(raw.value())?.stamp == row.entry.stamp,
                    None => false,
                };
            txn.note_aside_outcome(if stored { Outcome::Stored } else { Outcome::Refused });
        }
        Ok(left)
    }

    /// The records this member holds aside, counted: the gauge `kimmy_vector_rows_aside`.
    pub fn vector_rows_aside(&self) -> u64 {
        self.aside_rows()
    }

    /// What became of the records this member held aside since it opened: the series `kimmy_vector_aside_total`.
    /// Counted once each commit has landed.
    pub fn vector_aside_counts(&self) -> AsideCounts {
        let [held, stored, refused, collected] = self.aside_counts.read();
        AsideCounts { held, stored, refused, collected }
    }

    /// The rows of the side, of either table, that did not decode and were skipped, since this member opened.
    pub fn vector_aside_unreadable(&self) -> u64 {
        self.aside_unreadable.load(Ordering::Relaxed)
    }

    /// The records `shadow` holds aside of `source`, as the entries they arrived as, in key order.
    pub fn vector_records_aside(
        &self,
        shadow: &CollectionMeta,
        source: &DocId,
    ) -> Result<Vec<OplogEntry>> {
        let txn = self.db().begin_read()?;
        let side = txn.open_table(tables::VECTOR_ASIDE)?;
        let run = run_of(source)?;
        let mut out = Vec::new();
        for row in side.range((shadow.id.0, run.as_slice())..)? {
            let (key, value) = row?;
            let (id, key) = key.value();
            if id != shadow.id.0 || !key.starts_with(&run) {
                break;
            }
            let entry = decode_row(value.value())?;
            let ours = entry
                .body
                .as_deref()
                .and_then(|body| bson::deserialize_from_slice::<VectorRecord>(body).ok())
                .is_some_and(|record| record.source == *source);
            if ours {
                out.push(entry);
            }
        }
        Ok(out)
    }
}

/// The document, the database and the vector collection a row of [`tables::VECTOR_ASIDE_DOCS`] names.
fn read_document_aside(value: &[u8]) -> Option<(DocId, String, String)> {
    let named = bson::deserialize_from_slice::<bson::Document>(value).ok()?;
    let source = DocId::try_from_bson(named.get("id")?).ok()?;
    Some((source, named.get_str("db").ok()?.to_owned(), named.get_str("shadow").ok()?.to_owned()))
}

/// A row of the side as a rewind reads it: where it is, its parent, its entry and its document.
struct RowAside {
    shadow: u64,
    key: Vec<u8>,
    parent: u64,
    entry: OplogEntry,
    source: DocId,
}

/// What the retention pass found of one chunk of the side.
struct Chunk {
    /// Records that left the side.
    went: usize,
    /// Rows visited.
    seen: usize,
    /// The last row visited, where the next chunk starts after.
    last: Option<(u64, Vec<u8>)>,
    /// Whether the walk reached the end of the side.
    exhausted: bool,
}

impl crate::Engine {
    /// **AS-5, the retention pass's collection of the side**, in chunks of [`ASIDE_COLLECT_CHUNK`] rows, each one
    /// transaction of the retention writer, which is let go between two, and at most [`ASIDE_SCAN_BUDGET`] rows a
    /// pass, the next pass resuming where this one stopped (ADR-151). Only while the side holds any (one load
    /// otherwise). Each record visited is judged again:
    ///
    /// - its vector collection or its parent no longer stands: it goes with them;
    /// - it is history by its parent's bound (a drop's floor): it goes, as a held row of it does;
    /// - while a pull is in flight, or stored to resume, nothing more is asked of it: no state is read and nothing is
    ///   promoted or collected by its time aside;
    /// - this member holds a state of the document and has heard of every life the record names: it is offered to the
    ///   door, which stores it, refuses it by name (a life absent from the state below its horizon is heard of, and
    ///   ended, so a record made from such lives is refused `MadeFromEndedLives`), or keeps it aside (AS-6);
    /// - **this member holds no state of the document: a life is never judged by the clock.** A whole-database join
    ///   walks a vector collection before its parent as often as after it, and its records wait aside for the
    ///   parent's page. Such a record goes only once it has been aside **on this member** longer than the parent's
    ///   join retention `R` and the clock bound, named `MadeFromEndedLives`: a life that no member has delivered in
    ///   that time is below every member's horizon. The records of one document are judged together, by the newest
    ///   arrival among them, and go together in one transaction, so a set is never split.
    ///
    /// Returns how many records left the side.
    pub(crate) fn collect_vector_aside(&self, now_ms: u64) -> Result<usize> {
        self.collect_vector_aside_within(now_ms, ASIDE_SCAN_BUDGET, ASIDE_COLLECT_CHUNK)
    }

    /// [`Self::collect_vector_aside`] with the budget and the chunk as parameters, so a test can see a pass commit in
    /// chunks and resume without a side of a hundred thousand rows.
    pub(crate) fn collect_vector_aside_within(
        &self,
        now_ms: u64,
        budget: usize,
        chunk: usize,
    ) -> Result<usize> {
        if self.aside_rows() == 0 {
            *self.aside_scan_cursor.lock() = None;
            return Ok(0);
        }
        self.check_walk(crate::WalkScope::Background)?;
        let mut cursor = self.aside_scan_cursor.lock().clone();
        let (mut visited, mut went) = (0usize, 0usize);
        #[cfg(test)]
        let mut chunks = 0usize;
        loop {
            let found = self.collect_aside_chunk(
                now_ms,
                cursor.as_ref(),
                chunk.min(budget - visited).max(1),
            )?;
            visited += found.seen;
            went += found.went;
            #[cfg(test)]
            {
                chunks += 1;
                if chunks == self.aside_chunks_before_a_pull.load(Ordering::Relaxed) {
                    self.pulls_in_flight
                        .lock()
                        .insert((kimmy_core::NodeId::from_bytes([0xEE; 16]), None));
                }
            }
            if found.exhausted {
                // The whole side has been walked: the next pass starts over.
                cursor = None;
                break;
            }
            cursor = found.last;
            if visited >= budget {
                break;
            }
        }
        *self.aside_scan_cursor.lock() = cursor;
        Ok(went)
    }

    /// One chunk of [`Self::collect_vector_aside`]: at most `chunk` rows after `after`, judged in one transaction of the
    /// retention writer, committed where anything left the side and let go otherwise.
    fn collect_aside_chunk(
        &self,
        now_ms: u64,
        after: Option<&(u64, Vec<u8>)>,
        chunk: usize,
    ) -> Result<Chunk> {
        let txn = self.begin_write(crate::engine::WriterHolder::Retention)?;
        // Read under the writer, as the options rows' collection reads it: a page of a pull judges its rows under the
        // writer too, so a pull that began before this transaction is seen here.
        let pulling = !self.pulls_in_flight.lock().is_empty()
            || txn.open_table(tables::SNAPSHOT_PROGRESS)?.first()?.is_some();
        let skew_ms = self.max_clock_skew_ms.load(Ordering::Relaxed);
        let rows: Vec<(u64, Vec<u8>, Vec<u8>)> = {
            let side = txn.open_table(tables::VECTOR_ASIDE)?;
            let start = match after {
                Some((shadow, key)) => std::ops::Bound::Excluded((*shadow, key.as_slice())),
                None => std::ops::Bound::Unbounded,
            };
            let mut rows = Vec::new();
            for row in side.range((start, std::ops::Bound::Unbounded))?.take(chunk) {
                let (key, value) = row?;
                let (shadow, key) = key.value();
                rows.push((shadow, key.to_vec(), value.value().to_vec()));
            }
            rows
        };
        let seen = rows.len();
        let exhausted = seen < chunk;
        let last = rows.last().map(|(shadow, key, _)| (*shadow, key.clone()));
        // What the chunk reads once: each vector collection with its `field` parent and bound, and each document's
        // state.
        let mut standing: HashMap<u64, Option<(CollectionMeta, CollectionMeta)>> = HashMap::new();
        let mut bounds: HashMap<u64, Option<crate::ended_marks::Floor>> = HashMap::new();
        let mut states: HashMap<(u64, Vec<u8>), Option<DocumentLifeState>> = HashMap::new();
        // The documents with no state whose records the chunk has judged by their time aside.
        let mut aged: BTreeSet<(u64, Vec<u8>)> = BTreeSet::new();
        let mut touched: BTreeSet<(u64, u64, Vec<u8>)> = BTreeSet::new();
        let mut sources: HashMap<(u64, Vec<u8>), DocId> = HashMap::new();
        let mut to_promote: Vec<(CollectionMeta, DocId)> = Vec::new();
        let mut went = 0usize;
        for (shadow_id, key, value) in rows {
            let Some((_, record)) = read_row(&txn, &value) else {
                continue;
            };
            let parent_id = parent_of(&value)?;
            let source_key = crate::docs::doc_key(&record.source)?;
            sources.insert((shadow_id, source_key.clone()), record.source.clone());
            if let Entry::Vacant(slot) = standing.entry(shadow_id) {
                slot.insert(match shadow_by_id_in(&txn, shadow_id)? {
                    Some(shadow) => field_parent_in(&txn, &shadow)?.map(|parent| (shadow, parent)),
                    None => None,
                });
            }
            let Some((shadow, parent)) = standing[&shadow_id].clone() else {
                // Its collection, or its parent, is gone: the record goes with it.
                if remove_aside_row_in(&txn, shadow_id, &key)? {
                    txn.note_aside_outcome(Outcome::Collected);
                    touched.insert((parent_id, shadow_id, source_key));
                    went += 1;
                }
                continue;
            };
            if let Entry::Vacant(slot) = bounds.entry(shadow_id) {
                slot.insert(crate::vector_set::bound_in_txn(&txn, &shadow)?);
            }
            if crate::vector_source::chunk_record_is_history(&record, bounds[&shadow_id]) {
                if remove_aside_row_in(&txn, shadow_id, &key)? {
                    txn.note_aside_outcome(Outcome::Collected);
                    touched.insert((parent.id.0, shadow_id, source_key));
                    went += 1;
                }
                continue;
            }
            if pulling {
                continue;
            }
            let doc = (shadow_id, source_key.clone());
            if let Entry::Vacant(slot) = states.entry(doc.clone()) {
                slot.insert(self.document_life_state_in(&txn, &parent, &record.source)?);
            }
            match &states[&doc] {
                Some(state) => {
                    if !state.unheard(&record.source_lives, record.source_stamp())
                        && !to_promote
                            .iter()
                            .any(|(s, source)| s.id == shadow.id && *source == record.source)
                    {
                        to_promote.push((shadow.clone(), record.source.clone()));
                    }
                }
                // The document's records are judged together, by the newest arrival among them, and go together:
                // every record of its run, in this transaction, wherever the chunk ends. One chunk of a set gone and
                // another left would be stored alone once the document's state arrives, and the gone one's entry,
                // applied and covered here, is never sent again.
                None => {
                    if !aged.insert(doc.clone()) {
                        continue;
                    }
                    let waited =
                        parent.join_retention_ms.unwrap_or(u64::MAX).saturating_add(skew_ms);
                    let held = side_rows_of_in(&txn, shadow_id, &record.source)?;
                    let newest = held.iter().map(|row| row.arrival).max().unwrap_or(u64::MAX);
                    if now_ms.saturating_sub(newest) <= waited {
                        continue;
                    }
                    for row in held {
                        if !remove_aside_row_in(&txn, shadow_id, &row.key)? {
                            continue;
                        }
                        let id =
                            row.entry.doc_id.clone().unwrap_or_else(|| row.record.source.clone());
                        txn.vector_removals().lock().note_refused(
                            &shadow,
                            &row.record.source,
                            kimmy_core::RefusedRow {
                                id,
                                stamp: row.entry.stamp,
                                rank: row.record.set_head().into(),
                                oldest: row.record.source_oldest,
                                cause: kimmy_core::RefusalCause::MadeFromEndedLives,
                                empty_set: row.record.is_empty_set().then(|| row.record.clone()),
                            },
                        )?;
                        txn.note_aside_outcome(Outcome::Collected);
                        went += 1;
                    }
                    touched.insert((parent.id.0, shadow_id, source_key));
                }
            }
        }
        for (shadow, source) in &to_promote {
            let left = self.promote_document_in(&txn, shadow, source)?;
            if left > 0 {
                let parent = field_parent_in(&txn, shadow)?.map_or(0, |parent| parent.id.0);
                touched.insert((parent, shadow.id.0, crate::docs::doc_key(source)?));
                went += left;
            }
        }
        for (parent, shadow, source_key) in &touched {
            if let Some(source) = sources.get(&(*shadow, source_key.clone())) {
                forget_document_if_nothing_aside_in(&txn, *parent, *shadow, source)?;
            }
        }
        if went == 0 {
            txn.abort()?;
        } else {
            txn.commit()?;
        }
        Ok(Chunk { went, seen, last, exhausted })
    }

    /// **AS-7**: a write of the state of the `field` document `source` of `parent` that ended a life with no delete
    /// (an insert lost to a newer first insert), or with one by age (ADR-335), removes the held non-marker set of the
    /// document whose lives are all ended, in `txn`, as the door removes one before it asks the order (LF-5), and writes
    /// no marker: a marker names lives, and what an expiry ended can come back. Every member takes the expiry and
    /// removes its own. A set that names a life still alive stays, and so does one of a version the expiry had not seen.
    pub(crate) fn end_the_set_of_lives_ended_without_a_delete_in(
        &self,
        txn: &WriteTxn<'_>,
        parent: &CollectionMeta,
        source: &DocId,
    ) -> Result<()> {
        let name = kimmy_core::vector_meta::shadow_name(&parent.name);
        let shadow =
            match txn.open_table(tables::COLLECTIONS)?.get((parent.db.as_str(), name.as_str()))? {
                Some(raw) => crate::codec::from_row::<CollectionMeta>(raw.value())?,
                None => return Ok(()),
            };
        let held = self.read_run_in(txn, &shadow, source)?;
        if !held.any_named() {
            return Ok(());
        }
        let state = self.document_life_state_in(txn, parent, source)?;
        let (_, removed) =
            self.remove_held_ended_lives_in(txn, &shadow, source, held, state.as_ref())?;
        if !removed.is_empty() {
            crate::vectors::bump_vector_renames(txn, &[shadow.id])?;
            txn.note_a_replicated_vector_row(&shadow.db, &parent.name, source.clone());
            txn.note_vector_rows_removed(shadow.id);
        }
        Ok(())
    }

    /// A rewind's part of the side, in its transaction, after the rewind has put back the vector rows it restores:
    /// every record aside stamped above `until` goes with its entry, which the rewind removes from the log, and so does
    /// every record aside that the rewind restored as stored, the same row at the same stamp (a set a higher one had
    /// displaced aside, AS-6). A record at or below `until` stays aside otherwise, judged again at the commit against
    /// the states the rewind wrote. Returns how many went.
    pub(crate) fn rewind_vector_aside_in(
        &self,
        txn: &WriteTxn<'_>,
        until: kimmy_core::Hlc,
    ) -> Result<usize> {
        if !txn.watches_the_side() {
            return Ok(0);
        }
        // Every row aside, with its parent and document, in one bounded walk of the rewind's own transaction: a rewind
        // rewrites the store, and the side is a part of it.
        let rows: Vec<RowAside> = {
            let side = txn.open_table(tables::VECTOR_ASIDE)?;
            let mut rows = Vec::new();
            for row in side.iter()? {
                let (key, value) = row?;
                let (shadow, key) = key.value();
                let Some((entry, record)) = read_row(txn, value.value()) else {
                    continue;
                };
                rows.push(RowAside {
                    shadow,
                    key: key.to_vec(),
                    parent: parent_of(value.value())?,
                    entry,
                    source: record.source,
                });
            }
            rows
        };
        let mut went = 0usize;
        let mut touched: Vec<(u64, u64, DocId)> = Vec::new();
        for RowAside { shadow, key, parent, entry, source } in rows {
            let doomed = entry.stamp.hlc > until || {
                let docs = txn.open_table(tables::DOCS)?;
                match docs.get((shadow, chunk_key_of(&key)))? {
                    Some(raw) => codec::decode_doc_record(raw.value())?.stamp == entry.stamp,
                    None => false,
                }
            };
            if doomed && remove_aside_row_in(txn, shadow, &key)? {
                went += 1;
                if !touched.iter().any(|(p, s, d)| *p == parent && *s == shadow && *d == source) {
                    touched.push((parent, shadow, source));
                }
            }
        }
        for (parent, shadow, source) in &touched {
            forget_document_if_nothing_aside_in(txn, *parent, *shadow, source)?;
        }
        Ok(went)
    }
}

/// A document by its parent collection's id and its own id.
type ParentDocument = (u64, DocId);

/// The drop purge's chunk of the side (`Engine::purge_step`): up to `limit` rows of the collection `id` in either side
/// table, which holds it as a vector collection ([`tables::VECTOR_ASIDE`]) or as a parent
/// ([`tables::VECTOR_ASIDE_DOCS`]). A vector collection dropped while its parent stands takes the parent's rows of
/// [`tables::VECTOR_ASIDE_DOCS`] for its documents with it, once nothing of them is left aside. Counted as collected.
/// Returns how many went.
pub(crate) fn remove_collection_chunk(txn: &WriteTxn<'_>, id: u64, limit: usize) -> Result<usize> {
    let mut removed = 0usize;
    {
        // Each row's key, and its parent and document when the row can be read.
        let rows: Vec<(Vec<u8>, Option<ParentDocument>)> = {
            let side = txn.open_table(tables::VECTOR_ASIDE)?;
            let mut rows = Vec::new();
            for row in side.range((id, [].as_slice())..)?.take(limit) {
                let (key, value) = row?;
                if key.value().0 != id {
                    break;
                }
                let document = match (parent_of(value.value()), read_row(txn, value.value())) {
                    (Ok(parent), Some((_, record))) => Some((parent, record.source)),
                    _ => None,
                };
                rows.push((key.value().1.to_vec(), document));
            }
            rows
        };
        let mut documents: Vec<(u64, DocId)> = Vec::new();
        for (key, document) in rows {
            if remove_aside_row_in(txn, id, &key)? {
                txn.note_aside_outcome(Outcome::Collected);
                removed += 1;
            }
            if let Some(document) = document
                && !documents.contains(&document)
            {
                documents.push(document);
            }
        }
        for (parent, source) in &documents {
            forget_document_if_nothing_aside_in(txn, *parent, id, source)?;
        }
    }
    if removed < limit {
        let mut documents_aside = txn.open_table(tables::VECTOR_ASIDE_DOCS)?;
        let keys: Vec<Vec<u8>> = {
            let mut keys = Vec::new();
            for row in documents_aside.range((id, [].as_slice())..)?.take(limit - removed) {
                let (key, _) = row?;
                if key.value().0 != id {
                    break;
                }
                keys.push(key.value().1.to_vec());
            }
            keys
        };
        for key in &keys {
            if documents_aside.remove((id, key.as_slice()))?.is_some() {
                txn.note_aside_docs_rows(-1);
            }
        }
        removed += keys.len();
    }
    Ok(removed)
}

/// Whether either side table holds a row under the collection `id`: a purge of `id` is owed them.
pub(crate) fn holds_rows_of(txn: &redb::ReadTransaction, id: u64) -> Result<bool> {
    let side = txn.open_table(tables::VECTOR_ASIDE)?;
    let first = side.range((id, [].as_slice())..)?.next().transpose()?;
    if first.is_some_and(|(key, _)| key.value().0 == id) {
        return Ok(true);
    }
    let documents_aside = txn.open_table(tables::VECTOR_ASIDE_DOCS)?;
    let first = documents_aside.range((id, [].as_slice())..)?.next().transpose()?;
    Ok(first.is_some_and(|(key, _)| key.value().0 == id))
}

/// Whether either side table holds a row under the collection `id` (write transaction).
pub(crate) fn holds_rows_of_in_write(txn: &crate::capture::Txn, id: u64) -> Result<bool> {
    let side = txn.open_table(tables::VECTOR_ASIDE)?;
    let first = side.range((id, [].as_slice())..)?.next().transpose()?;
    if first.is_some_and(|(key, _)| key.value().0 == id) {
        return Ok(true);
    }
    let documents_aside = txn.open_table(tables::VECTOR_ASIDE_DOCS)?;
    let first = documents_aside.range((id, [].as_slice())..)?.next().transpose()?;
    Ok(first.is_some_and(|(key, _)| key.value().0 == id))
}

/// How many records `VECTOR_ASIDE` and `VECTOR_ASIDE_DOCS` hold, read at open.
pub(crate) fn rows_at_open(db: &redb::Database) -> Result<(u64, u64)> {
    let txn = db.begin_read()?;
    let side = txn.open_table(tables::VECTOR_ASIDE)?;
    let documents_aside = txn.open_table(tables::VECTOR_ASIDE_DOCS)?;
    Ok((side.len()?, documents_aside.len()?))
}

fn note_refused(
    txn: &WriteTxn<'_>,
    shadow: &CollectionMeta,
    id: &DocId,
    stamp: kimmy_core::Stamp,
    record: &VectorRecord,
) -> Result<()> {
    txn.vector_removals().lock().note_refused(
        shadow,
        &record.source,
        kimmy_core::RefusedRow {
            id: id.clone(),
            stamp,
            rank: record.set_head().into(),
            oldest: record.source_oldest,
            cause: kimmy_core::RefusalCause::LowerThanTheSetHeld,
            empty_set: record.is_empty_set().then(|| record.clone()),
        },
    )
}

/// Test-only: the arrival time of every record `engine` holds aside, in key order.
#[cfg(test)]
pub(crate) fn arrivals_for_test(engine: &crate::Engine) -> Vec<u64> {
    let txn = engine.db().begin_read().unwrap();
    let side = txn.open_table(tables::VECTOR_ASIDE).unwrap();
    side.iter().unwrap().map(|row| arrival_of(row.unwrap().1.value()).unwrap()).collect()
}

/// Test-only: how many rows [`tables::VECTOR_ASIDE_DOCS`] holds.
#[cfg(test)]
pub(crate) fn documents_aside_for_test(engine: &crate::Engine) -> u64 {
    let txn = engine.db().begin_read().unwrap();
    txn.open_table(tables::VECTOR_ASIDE_DOCS).unwrap().len().unwrap()
}

/// Test-only: the chunk's key of every record `engine` holds aside, in key order.
#[cfg(test)]
pub(crate) fn chunk_keys_aside_for_test(engine: &crate::Engine) -> Vec<Vec<u8>> {
    let txn = engine.db().begin_read().unwrap();
    let side = txn.open_table(tables::VECTOR_ASIDE).unwrap();
    side.iter().unwrap().map(|row| chunk_key_of(row.unwrap().0.value().1).to_vec()).collect()
}

/// Test-only: set the arrival time of the `index`-th record aside, in key order, to `ms`.
#[cfg(test)]
pub(crate) fn set_arrival_for_test(engine: &crate::Engine, index: usize, ms: u64) {
    let db = engine.db();
    let txn = db.begin_write().unwrap();
    {
        let mut side = txn.open_table(tables::VECTOR_ASIDE).unwrap();
        let (shadow, key, mut value) = {
            let row = side.iter().unwrap().nth(index).unwrap().unwrap();
            let (shadow, key) = row.0.value();
            (shadow, key.to_vec(), row.1.value().to_vec())
        };
        value[..ARRIVAL_LEN].copy_from_slice(&ms.to_be_bytes());
        side.insert((shadow, key.as_slice()), value.as_slice()).unwrap();
    }
    txn.commit().unwrap();
}

/// Test-only: put a row that does not decode on the side, at the key a record of the chunk `id` of the set `set` in
/// `shadow` is held at, counted as a commit that holds a record counts it.
#[cfg(test)]
pub(crate) fn plant_unreadable_for_test(
    engine: &crate::Engine,
    shadow: CollectionId,
    id: &DocId,
    set: kimmy_core::Hlc,
) {
    let key = aside_key(&crate::docs::doc_key(id).unwrap(), set);
    let txn = engine.begin_write(crate::engine::WriterHolder::Retention).unwrap();
    txn.open_table(tables::VECTOR_ASIDE)
        .unwrap()
        .insert((shadow.0, key.as_slice()), [0u8; 3].as_slice())
        .unwrap();
    txn.note_aside_rows(1);
    txn.commit().unwrap();
}

/// Test-only: how many rows [`tables::VECTOR_ASIDE`] holds.
#[cfg(test)]
pub(crate) fn side_len_for_test(engine: &crate::Engine) -> u64 {
    let txn = engine.db().begin_read().unwrap();
    txn.open_table(tables::VECTOR_ASIDE).unwrap().len().unwrap()
}

/// Test-only: how many times this thread did any of the side's work at a write or a commit (a document noted, or the
/// side read for promotion), so a test can say that a write with nothing aside does none.
#[cfg(test)]
pub(crate) mod side_work {
    use std::cell::Cell;

    thread_local! {
        static DONE: Cell<u64> = const { Cell::new(0) };
    }

    pub(crate) fn note() {
        DONE.with(|done| done.set(done.get() + 1));
    }

    pub(crate) fn done() -> u64 {
        DONE.with(Cell::get)
    }
}
