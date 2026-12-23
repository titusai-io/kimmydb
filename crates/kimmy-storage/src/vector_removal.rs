//! The removal records of the vector collections.
//!
//! A vector row is removed without a tombstone and without a log entry: what travels between members is the writer's
//! own rows, and a member that did not hold them removes by its door. What this member removed is kept here, in
//! [`tables::VECTOR_REMOVALS`], so that a rewind to a time before the removal can put the row back, and so that a
//! watcher of the vector collection is told that a key was left empty.
//!
//! - **One record per transaction and document**, named in the transaction that removed the rows and **minted after the
//!   last of them**: a time that falls between a row and its record would be a time at which the row stood and no
//!   record said it went.
//! - **Rows put back in the same transaction are not named**: a key that holds a record again at the commit was
//!   replaced, not removed (a rewrite to the same keys), and the log says it. A transaction that leaves no key empty
//!   writes no record and raises no mark.
//! - **A removal that leaves a key with no record raises the vector collection's stream mark**, in the same commit.
//! - **Retention collects a record** when the oplog horizon reaches its own time, never its row's stamp.
//! - **The clock resumes above the newest record** at open.
//!
//! Every writer that removes a row of the documents table says which case it is ([`Case`]), at compile time.

use kimmy_core::{
    CollectionId, DocId, Hlc, RefusalCause, RefusedRow, Removal, RemovalRecord, RemovedRow,
};
use redb::{ReadableDatabase, ReadableTable};

use crate::engine::WriteTxn;
use crate::error::Result;
use crate::meta::CollectionMeta;
use crate::tables;

/// Why a removal of a row names no record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Why {
    /// A drop took the collection, or what a drop ended: the burial and the sweep have their own notice.
    Dropped,
    /// A rewind discarded the row: the rewind is the history, and it writes no record of its own.
    Rewound,
    /// The row was a tombstone (retention collecting it): nothing was live to be put back.
    Collected,
    /// The row was debris in a document's run: it names no document's set and has nothing to restore.
    Debris,
    /// A row that was never live (a bare tombstone a snapshot recorded).
    NeverLive,
    /// A test removes it.
    TestOnly,
}

/// What caused a removal of a vector row, as the record is to say it. A writer of a removal does not compile until it
/// says which.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Cause {
    /// A row that arrived, or a bound, at this time: the `hlc` of the arriving row's stamp, or of the drop that made a
    /// held set history.
    At(Hlc),
    /// This member's own write, in this transaction: the record's own time, minted after its last row.
    ThisWrite,
    /// The cause cannot be known. A rewind that needs it stops.
    Unknown,
}

/// What a vector row's removal gives the record: the collection it was removed from, the row and what caused it.
pub(crate) struct Note<'a> {
    pub shadow: &'a CollectionMeta,
    pub source: &'a DocId,
    pub row: RemovedRow,
    pub cause: Cause,
}

/// Which case a removal of a row is. A writer of the documents table does not compile until it says.
pub(crate) enum Case<'a> {
    /// A removal of a row of the vector collection the note names: named in the removal record of the transaction.
    Recorded(Box<Note<'a>>),
    /// A removal that names no record, and why.
    NoRecord(Why),
}

/// Why a refusal of a vector row is not named: the closed list. **A refusal that is not named says which of these it is**
/// ([`Unnamed::say`]), and a new refusal does not compile until it does: the answer of a door is either [`Refusal::Named`]
/// or one of these.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Unnamed {
    /// The row is made from text a drop ended: the bound's own rule refuses it, with nothing to put back.
    History,
    /// The same write at the same stamp as the row held: it is not a loser, it is the winner again.
    TheSameWrite,
    /// The batch or the page brings a row the log already holds, and the first arrival named it.
    BroughtAgain,
    /// The collection the row names is not here.
    NoCollection,
    /// A local put refused before any row was stamped.
    NeverStamped,
    /// A converge's row left as not young, which is not a refusal of the row but of the whole set.
    NotYoung,
}

impl Unnamed {
    /// Every reason, for the guard that each is said somewhere.
    pub(crate) const ALL: [Unnamed; 6] = [
        Unnamed::History,
        Unnamed::TheSameWrite,
        Unnamed::BroughtAgain,
        Unnamed::NoCollection,
        Unnamed::NeverStamped,
        Unnamed::NotYoung,
    ];

    /// What the reason says, in words.
    pub(crate) fn reason(self) -> &'static str {
        match self {
            Unnamed::History => "made from text a drop ended",
            Unnamed::TheSameWrite => "the same write at the same stamp",
            Unnamed::BroughtAgain => "a row the batch or page brings again",
            Unnamed::NoCollection => "a collection that is not here",
            Unnamed::NeverStamped => "a local put never stamped",
            Unnamed::NotYoung => "a converge's row left as not young",
        }
    }

    /// Say the refusal is not named, and why.
    pub(crate) fn say(self) {
        tracing::debug!(reason = self.reason(), "a vector row was refused and is not named");
    }
}

/// What a door answers of a row of a vector collection that it does not store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// Named in the record of the transaction and the document.
    Named(RefusalCause),
    /// Not named, with its reason.
    Unnamed(Unnamed),
}

/// What a transaction removed, by collection and document, for the commit to name.
#[derive(Default)]
pub(crate) struct Pending {
    docs: std::collections::BTreeMap<(u64, Vec<u8>), PendingDoc>,
}

struct PendingDoc {
    db: String,
    name: String,
    source: DocId,
    rows: Vec<(RemovedRow, Cause)>,
    refused: Vec<RefusedRow>,
}

impl Pending {
    fn doc_of(&mut self, shadow: &CollectionMeta, source: &DocId) -> Result<&mut PendingDoc> {
        let key = (shadow.id.0, crate::docs::doc_key(source)?);
        Ok(self.docs.entry(key).or_insert_with(|| PendingDoc {
            db: shadow.db.clone(),
            name: shadow.name.clone(),
            source: source.clone(),
            rows: Vec::new(),
            refused: Vec::new(),
        }))
    }

    /// Note a row removed.
    pub(crate) fn note(&mut self, note: Note<'_>) -> Result<()> {
        let entry = self.doc_of(note.shadow, note.source)?;
        // A key can be emptied twice in one transaction, by two rows of two sets (a batch that brings a set and then a
        // higher one): each row is named with its own cause, since a rewind asks the cause of the one that stood at its
        // target.
        if !entry.rows.iter().any(|(row, _)| row.id == note.row.id && row.stamp == note.row.stamp) {
            entry.rows.push((note.row, note.cause));
        }
        Ok(())
    }

    /// Note a row refused at a door, and named. A refused row is not stored; this is all that is kept of it.
    pub(crate) fn note_refused(
        &mut self,
        shadow: &CollectionMeta,
        source: &DocId,
        row: RefusedRow,
    ) -> Result<()> {
        let entry = self.doc_of(shadow, source)?;
        if !entry.refused.iter().any(|held| held.id == row.id && held.stamp == row.stamp) {
            entry.refused.push(row);
        }
        Ok(())
    }
}

/// The key of a record: its time, the collection, the document.
fn record_key(time: Hlc, collection: u64, source: &[u8]) -> Vec<u8> {
    let mut key = time.to_bytes().to_vec();
    key.extend_from_slice(&collection.to_be_bytes());
    key.extend_from_slice(source);
    key
}

fn time_of(key: &[u8]) -> Result<Hlc> {
    let bytes: [u8; kimmy_core::HLC_ENCODED_LEN] =
        key.get(..kimmy_core::HLC_ENCODED_LEN).and_then(|bytes| bytes.try_into().ok()).ok_or_else(
            || crate::StorageError::Corrupt("a removal record's key is too short".into()),
        )?;
    Ok(Hlc::from_bytes(bytes))
}

fn collection_of(key: &[u8]) -> Result<CollectionId> {
    let at = kimmy_core::HLC_ENCODED_LEN;
    let bytes: [u8; 8] =
        key.get(at..at + 8).and_then(|bytes| bytes.try_into().ok()).ok_or_else(|| {
            crate::StorageError::Corrupt("a removal record's key is too short".into())
        })?;
    Ok(CollectionId(u64::from_be_bytes(bytes)))
}

fn decode(key: &[u8], value: &[u8]) -> Result<RemovalRecord> {
    Ok(RemovalRecord {
        time: time_of(key)?,
        collection: collection_of(key)?,
        removal: bson::deserialize_from_slice::<Removal>(value)?,
    })
}

/// Name what `txn` removed, in one record per document, after the last row: called by the commit and by nothing else.
/// A key that holds a record again is a row replaced, and is not named. Where a key is left empty the collection's
/// stream mark is owed, in this commit.
pub(crate) fn flush(txn: &WriteTxn<'_>) -> Result<()> {
    let pending = std::mem::take(&mut *txn.vector_removals().lock());
    if pending.docs.is_empty() {
        return Ok(());
    }
    let mut named: Vec<((u64, Vec<u8>), PendingDoc)> = Vec::new();
    {
        let docs = txn.open_table(tables::DOCS)?;
        for ((collection, source_key), mut doc) in pending.docs {
            let mut kept = Vec::with_capacity(doc.rows.len());
            for (row, cause) in doc.rows.drain(..) {
                let key = crate::docs::doc_key(&row.id)?;
                let held = match docs.get((collection, key.as_slice()))? {
                    Some(raw) => crate::codec::doc_record_header(raw.value())?.1,
                    None => false,
                };
                if !held {
                    kept.push((row, cause));
                }
            }
            if !kept.is_empty() || !doc.refused.is_empty() {
                doc.rows = kept;
                named.push(((collection, source_key), doc));
            }
        }
    }
    if named.is_empty() {
        return Ok(());
    }
    // After the last row of the transaction: nothing in it is written below this time.
    let time = txn.engine().next_stamp().hlc;
    let mut table = txn.open_table(tables::VECTOR_REMOVALS)?;
    for ((collection, source_key), doc) in named {
        // A refusal changes no read: only a key left empty owes the collection's mark.
        let left_a_key_empty = !doc.rows.is_empty();
        let rows = doc
            .rows
            .into_iter()
            .map(|(mut row, cause)| {
                row.cause = match cause {
                    Cause::At(hlc) => Some(hlc),
                    Cause::ThisWrite => Some(time),
                    Cause::Unknown => None,
                };
                row
            })
            .collect();
        let removal = Removal { source: doc.source, rows, refused: doc.refused };
        table.insert(
            record_key(time, collection, &source_key).as_slice(),
            bson::serialize_to_vec(&removal)?.as_slice(),
        )?;
        if left_a_key_empty {
            txn.note_state_applied(&doc.db, &doc.name);
        }
    }
    Ok(())
}

/// The newest time any record holds, where the clock resumes.
pub(crate) fn newest_time(db: &redb::Database) -> Result<Hlc> {
    let txn = db.begin_read()?;
    let Ok(table) = txn.open_table(tables::VECTOR_REMOVALS) else {
        return Ok(Hlc::ZERO);
    };
    match table.last()? {
        Some((key, _)) => time_of(key.value()),
        None => Ok(Hlc::ZERO),
    }
}

/// Every record held in `VECTOR_REMOVALS`, of any time, in time order, as `txn` has them.
/// Read offline by a rewind so the guard and refused lists see records at, below, and above the
/// target time.
pub(crate) fn all_records(txn: &redb::ReadTransaction) -> Result<Vec<RemovalRecord>> {
    let Ok(table) = txn.open_table(tables::VECTOR_REMOVALS) else {
        return Ok(Vec::new());
    };
    let mut out = Vec::new();
    for row in table.iter()? {
        let (key, value) = row?;
        out.push(decode(key.value(), value.value())?);
    }
    Ok(out)
}

/// Trim every record strictly above `until`, in `txn`:
/// - Every removed-row name stamped above `until` is removed.
/// - Every removed-row name whose removal was caused above `until` and that now stands in `DOCS`
///   (`restored_rows`) is removed (the undone removal is finished, and the row is held again).
/// - Every other removed-row name stamped at or below `until` stays under its record's time.
/// - Every refused-row name stamped above `until` is removed; every refused-row name stamped at or
///   below `until` stays under its record's time (so a later rewind below `until` still sees it).
/// - A record left with no rows and no refused names is deleted.
///
/// Called inside the rewind's transaction before its own commit flushes newly recorded removals.
pub(crate) fn trim_above(
    txn: &WriteTxn<'_>,
    until: Hlc,
    restored_rows: &std::collections::HashSet<(u64, Vec<u8>, kimmy_core::Stamp)>,
) -> Result<usize> {
    let mut table = txn.open_table(tables::VECTOR_REMOVALS)?;
    let mut changes: Vec<(Vec<u8>, Option<Vec<u8>>)> = Vec::new();
    for row in table.iter()?.rev() {
        let (key, value) = row?;
        if time_of(key.value())? <= until {
            break;
        }
        let collection = collection_of(key.value())?.0;
        let mut removal = bson::deserialize_from_slice::<Removal>(value.value())?;
        let before_rows = removal.rows.len();
        let before_refused = removal.refused.len();
        let mut kept_rows = Vec::with_capacity(removal.rows.len());
        for r in removal.rows.drain(..) {
            if r.stamp.hlc > until {
                continue;
            }
            let row_key = crate::docs::doc_key(&r.id)?;
            if r.cause.is_some_and(|c| c > until)
                && restored_rows.contains(&(collection, row_key, r.stamp))
            {
                continue;
            }
            kept_rows.push(r);
        }
        removal.rows = kept_rows;
        removal.refused.retain(|r| r.stamp.hlc <= until);
        if removal.rows.is_empty() && removal.refused.is_empty() {
            changes.push((key.value().to_vec(), None));
        } else if removal.rows.len() != before_rows || removal.refused.len() != before_refused {
            changes.push((key.value().to_vec(), Some(bson::serialize_to_vec(&removal)?)));
        }
    }
    let mut touched = 0usize;
    for (key, replacement) in changes {
        match replacement {
            None => {
                table.remove(key.as_slice())?;
            }
            Some(bytes) => {
                table.insert(key.as_slice(), bytes.as_slice())?;
            }
        }
        touched += 1;
    }
    Ok(touched)
}

impl crate::Engine {
    /// Every removal record this member holds, in time order: what each transaction removed of each document's vectors.
    pub fn vector_removals(&self) -> Result<Vec<RemovalRecord>> {
        let txn = self.db().begin_read()?;
        let table = txn.open_table(tables::VECTOR_REMOVALS)?;
        let mut out = Vec::new();
        for row in table.iter()? {
            let (key, value) = row?;
            out.push(decode(key.value(), value.value())?);
        }
        Ok(out)
    }

    /// Collect the records whose own time is below `cutoff`, the oplog's cutoff of this retention pass: a record goes
    /// when the oplog horizon passes its time, whatever its rows' stamps say.
    ///
    /// **To the end, a chunk at a time**, as the oplog is collected: the expired records are a prefix of the table, read
    /// in a read transaction up to [`crate::gc::OPLOG_COLLECT_CHUNK`] keys and removed in a commit of their own, the
    /// writer held for one chunk's removal and never for the scan. The stop is looked for before each chunk. A pass
    /// that took one chunk would never catch up with a bulk delete.
    pub(crate) fn collect_vector_removals(&self, cutoff: Hlc) -> Result<usize> {
        let bound = crate::codec::oplog_key_lower_bound(cutoff);
        let mut removed = 0usize;
        loop {
            // Retention serves no client: its walks end at the signal, and the next pass finds the same garbage.
            self.check_walk(crate::WalkScope::Background)?;
            let expired: Vec<Vec<u8>> = {
                let txn = self.db().begin_read()?;
                let table = txn.open_table(tables::VECTOR_REMOVALS)?;
                let mut keys = Vec::new();
                // The keys sort by time, so the expired ones are a prefix: read until the first that is not.
                for row in table.iter()? {
                    let (key, _) = row?;
                    if key.value() >= bound.as_slice() {
                        break;
                    }
                    keys.push(key.value().to_vec());
                    if keys.len() >= crate::gc::OPLOG_COLLECT_CHUNK {
                        break;
                    }
                }
                keys
            };
            if expired.is_empty() {
                break;
            }
            let full = expired.len() >= crate::gc::OPLOG_COLLECT_CHUNK;
            let txn = self.begin_write(crate::engine::WriterHolder::Retention)?;
            {
                let mut table = txn.open_table(tables::VECTOR_REMOVALS)?;
                for key in &expired {
                    if table.remove(key.as_slice())?.is_some() {
                        removed += 1;
                    }
                }
            }
            txn.commit()?;
            if !full {
                break;
            }
        }
        Ok(removed)
    }
}

/// The number of records held, for the tests.
#[cfg(test)]
pub(crate) fn count(db: &redb::Database) -> Result<u64> {
    use redb::ReadableTableMetadata;
    let txn = db.begin_read()?;
    Ok(txn.open_table(tables::VECTOR_REMOVALS)?.len()?)
}

/// A record body, for the tests that put one by hand.
#[cfg(test)]
pub(crate) fn put_by_hand(
    engine: &crate::Engine,
    time: Hlc,
    collection: CollectionId,
    removal: &Removal,
) -> Result<()> {
    let txn = engine.begin_write(crate::engine::WriterHolder::Embedding)?;
    {
        let mut table = txn.open_table(tables::VECTOR_REMOVALS)?;
        table.insert(
            record_key(time, collection.0, &crate::docs::doc_key(&removal.source)?).as_slice(),
            bson::serialize_to_vec(removal)?.as_slice(),
        )?;
    }
    txn.commit()
}

#[cfg(test)]
mod tests {
    use kimmy_core::{Epoch, NodeId, RemovedRow, SetRank, Stamp};

    use super::*;
    use crate::Engine;

    /// RW-47: the clock at open reads the record table. A record is the only trace of a removal, minted after its last
    /// row, so a start that resumed below it would stamp the next write inside a range a record says is past.
    #[test]
    fn a_start_resumes_the_clock_above_the_newest_record() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let ahead = Hlc::new(crate::physical_now_ms() + 60 * 60 * 1000, 3);
        {
            let engine = Engine::open(&path).unwrap();
            let stamp = Stamp::new(ahead, NodeId::from_bytes([1; 16]), Epoch::ZERO);
            let removal = Removal {
                source: DocId::Int64(1),
                rows: vec![RemovedRow {
                    id: DocId::String("1#1".into()),
                    stamp,
                    rank: SetRank {
                        source_stamp: stamp,
                        set: ahead,
                        lives: Vec::new(),
                        marker: false,
                    },
                    oldest: None,
                    empty_set: None,
                    cause: Some(ahead),
                }],
                refused: Vec::new(),
            };
            put_by_hand(&engine, ahead, CollectionId(7), &removal).unwrap();
            assert_eq!(count(engine.db()).unwrap(), 1, "premise: the record is held");
            engine.close().unwrap();
        }
        let engine = Engine::open(&path).unwrap();
        assert!(
            engine.next_stamp().hlc > ahead,
            "CLAIM: the first stamp after the start is above the newest record"
        );
    }

    /// RW-13, the catch-up: more records are expired than one chunk holds, and **one pass collects every one**. A pass
    /// that took a chunk and stopped would never catch up with a bulk delete: at the default horizon of 600 s it would
    /// collect under two a second.
    #[test]
    fn one_pass_collects_every_expired_record_however_many_chunks_they_fill() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let expired = crate::gc::OPLOG_COLLECT_CHUNK * 2 + 5;
        let stamp = Stamp::new(Hlc::new(1, 0), NodeId::from_bytes([1; 16]), Epoch::ZERO);
        {
            let txn = engine.begin_write(crate::engine::WriterHolder::Embedding).unwrap();
            {
                let mut table = txn.open_table(tables::VECTOR_REMOVALS).unwrap();
                for n in 0..=expired as i64 {
                    let removal = Removal {
                        source: DocId::Int64(n),
                        rows: vec![RemovedRow {
                            id: DocId::String(format!("{n}#0")),
                            stamp,
                            rank: SetRank {
                                source_stamp: stamp,
                                set: Hlc::new(1, 0),
                                lives: Vec::new(),
                                marker: false,
                            },
                            oldest: None,
                            empty_set: None,
                            cause: Some(Hlc::new(1, 0)),
                        }],
                        refused: Vec::new(),
                    };
                    // The last is above the cutoff: one that must stay.
                    let time =
                        Hlc::new(if n as usize == expired { 5_000_000 } else { 100 + n as u64 }, 0);
                    table
                        .insert(
                            record_key(time, 7, &crate::docs::doc_key(&removal.source).unwrap())
                                .as_slice(),
                            bson::serialize_to_vec(&removal).unwrap().as_slice(),
                        )
                        .unwrap();
                }
            }
            txn.commit().unwrap();
        }
        assert_eq!(count(engine.db()).unwrap(), expired as u64 + 1, "premise: all are held");
        // A stop is looked for before each chunk: a node that is stopping collects none, and says why.
        engine.stop_walks();
        assert!(
            matches!(
                engine.collect_vector_removals(Hlc::new(1_000_000, 0)),
                Err(crate::StorageError::Stopping(_))
            ),
            "CLAIM: a stopping node's retention pass ends at the stop and does not collect"
        );
        assert_eq!(count(engine.db()).unwrap(), expired as u64 + 1, "CLAIM: and took none");
        engine.lift_stops_for_test();
        let removed = engine.collect_vector_removals(Hlc::new(1_000_000, 0)).unwrap();
        assert_eq!(
            (removed, count(engine.db()).unwrap()),
            (expired, 1),
            "CLAIM: one pass took every expired record, in chunks, and kept the one above the cutoff"
        );
    }

    /// The writers of the documents table that remove a row, by file, and the case each says. A writer that is not here
    /// does not pass the guard below, and one that no longer removes is not left standing in the table.
    const REMOVERS: &[(&str, &str, usize)] = &[
        ("engine.rs", "Why::Dropped", 1),
        ("gc.rs", "Why::Collected", 1),
        ("late_drop.rs", "Why::Dropped", 3),
        ("rewind.rs", "Why::Rewound", 2),
        ("snapshot.rs", "Why::NeverLive", 1),
        ("vector_rewind.rs", "rewind_removal_case(", 1),
        ("vector_set.rs", "row.removal_case(", 1),
        ("vectors.rs", "row.removal_case(", 1),
    ];

    /// RW-15, first half: every product call that removes a row from the documents table, or writes a bare tombstone
    /// over one, says which case it is, and each case is one this list names.
    ///
    /// Not in the list, and why: the general delete (`docs.rs`, `delete_in_txn`) and the entry door's Delete arm can both
    /// reach a row of a vector collection, since storage takes any collection (the API refuses writes by name), but each
    /// writes a tombstone and a Delete entry of its own: the log says it, and no record is owed. The row
    /// `a_delete_of_a_vector_row_by_name_and_a_replicated_delete_of_it_are_logged_not_recorded` holds that.
    #[test]
    fn every_writer_that_removes_a_row_says_which_case_it_is() {
        let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut found: Vec<(String, String, usize)> = Vec::new();
        for entry in std::fs::read_dir(&src).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_string_lossy().to_string();
            if path.extension().is_none_or(|e| e != "rs") || name.ends_with("_tests.rs") {
                continue;
            }
            let whole = std::fs::read_to_string(&path).unwrap();
            let body = match whole.find("#[cfg(test)]\nmod tests") {
                Some(at) => &whole[..at],
                None => &whole,
            };
            for call in ["live_count::remove_record(", "live_count::put_bare_tombstone("] {
                let mut from = 0;
                while let Some(at) = body[from..].find(call) {
                    let start = from + at + call.len();
                    let mut depth = 1;
                    let mut end = start;
                    for (i, c) in body[start..].char_indices() {
                        match c {
                            '(' => depth += 1,
                            ')' => depth -= 1,
                            _ => {}
                        }
                        if depth == 0 {
                            end = start + i;
                            break;
                        }
                    }
                    let text = &body[start..end];
                    let case = [
                        "Why::Dropped",
                        "Why::Collected",
                        "Why::Rewound",
                        "Why::NeverLive",
                        "rewind_removal_case(",
                        "row.removal_case(",
                    ]
                    .into_iter()
                    .find(|case| text.contains(case))
                    .unwrap_or_else(|| panic!("{name}: a removal that says no case: {text}"));
                    match found.iter_mut().find(|(f, c, _)| *f == name && c == case) {
                        Some((_, _, n)) => *n += 1,
                        None => found.push((name.clone(), case.to_string(), 1)),
                    }
                    from = end;
                }
            }
        }
        found.sort();
        let mut expected: Vec<(String, String, usize)> =
            REMOVERS.iter().map(|(f, c, n)| (f.to_string(), c.to_string(), *n)).collect();
        expected.sort();
        assert_eq!(found, expected, "CLAIM: the removers, each with its case, are the ones listed");
    }

    /// RW-15, second half: every reason a refusal is not named is said somewhere, outside this file, and says what it
    /// is; and a reason that is never said is not left standing in the list.
    #[test]
    fn every_unnamed_refusal_says_its_reason_somewhere() {
        let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut product = String::new();
        for entry in std::fs::read_dir(src).unwrap() {
            let path = entry.unwrap().path();
            let file = path.file_name().unwrap().to_str().unwrap().to_string();
            if !file.ends_with(".rs") || file.ends_with("_tests.rs") || file == "vector_removal.rs"
            {
                continue;
            }
            let text = std::fs::read_to_string(&path).unwrap();
            let before_tests =
                text.split("\n#[cfg(test)]\nmod tests {").next().unwrap().to_string();
            product.push_str(&before_tests);
        }
        for why in Unnamed::ALL {
            assert!(
                product.contains(&format!("Unnamed::{why:?}")),
                "CLAIM: {why:?} is said by a refusal somewhere in the product"
            );
            assert!(!why.reason().is_empty(), "CLAIM: {why:?} has its reason in words");
        }
    }
}
