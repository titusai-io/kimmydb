//! What a member can give a peer in place of an oplog entry that no frame holds (ADR-311).
//!
//! An entry of a `field` collection carries its document and the whole merge state. A client's write is held to
//! [`kimmy_core::limits::MAX_SENT_BYTES`], so an entry over a frame is from before that limit. It cannot be cut, and it
//! must not be passed over: what a peer's version vector covers, the peer has. What a peer can get is the state of every
//! document as it is now, by a snapshot of the whole database, as it does for entries that retention has removed.
//!
//! **A snapshot is offered only when it can end.** A member that takes one answers no client until it is whole, and one
//! document that fits on no page would keep it so. So every document that could be too large is measured first: by the ask
//! itself for as long as an ask can wait, and the rest beside it ([`Engine::measure_more`]). From then on a snapshot is
//! offered until a document is found that is too large, also while they are measured again: a peer that has begun one
//! is on its way, and could not go on without it.

use std::collections::BTreeSet;
use std::ops::Bound;
use std::time::{Duration, Instant};

use kimmy_core::{CollectionId, DocId, MergePolicy, OplogEntry};
use parking_lot::Mutex;
use redb::{ReadableDatabase, ReadableTable};

use crate::engine::Engine;
use crate::error::Result;
use crate::meta::CollectionMeta;
use crate::snapshot::{
    SnapshotPage, cursor_reserve, document_wire_len, id_name, tombstone_wire_len,
};
use crate::walk::{WalkScope, open_walk_table};
use crate::{codec, tables};

/// How long after a measure of all documents an ask has them measured again. Only a join makes a document too large in the
/// meantime, since a write that does is refused.
const MEASURED_FOR: Duration = Duration::from_secs(600);

/// How long the measure reads at once. A write of a client can wait for a second behind one long read, and for a few
/// milliseconds behind many short ones. It is no limit: the next read goes on after the last row, however many there are.
const READ_FOR: Duration = Duration::from_millis(50);

/// More than a row takes on a page beside its document and its state, with the largest `_id` a client can write.
const ROW_MARGIN: usize = 64 * 1024;

/// What there is for a peer in place of an entry that no frame holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InPlace {
    /// A snapshot of the whole database.
    Snapshot,
    /// Nothing: why, and until when.
    Nothing(String),
    /// It is not known yet: the documents are still being measured.
    Measuring,
}

/// A row of the documents table: its collection and its key.
type Row = (u64, Vec<u8>);

/// What is known of the size of the documents.
#[derive(Debug, Default)]
pub(crate) struct Measured {
    known: Mutex<Known>,
    /// Held by the one that measures. Nobody waits for it.
    measuring: Mutex<()>,
    /// There is more to measure than the ask had time for, or it is time to do it again.
    more: tokio::sync::Notify,
    /// What each document takes longer to measure in a test, and the reads that the measure has made.
    #[cfg(any(test, feature = "test-hooks"))]
    slow: Mutex<(Duration, usize)>,
}

#[derive(Debug, Default)]
struct Known {
    /// The last row measured, in a measure that has not come to the end.
    after: Option<Row>,
    /// When one last did, and no row was too large. One that is found later takes it back, and time does not.
    all_fit: Option<Instant>,
    /// The row that was too large when it was last read.
    over: Option<Row>,
}

impl Known {
    fn is_due(&self) -> bool {
        self.over.is_none() && self.all_fit.is_none_or(|at| at.elapsed() >= MEASURED_FOR)
    }
}

#[cfg(any(test, feature = "test-hooks"))]
impl Engine {
    /// Each document takes `time` longer to measure from now on.
    pub fn measure_takes_for_test(&self, time: Duration) {
        self.measured_documents.slow.lock().0 = time;
    }
}

#[cfg(test)]
impl Measured {
    pub(crate) fn reads(&self) -> usize {
        self.slow.lock().1
    }

    /// As if another measure ran, until it is dropped.
    pub(crate) fn runs(&self) -> impl Drop + '_ {
        self.measuring.lock()
    }

    pub(crate) fn forget(&self) {
        *self.known.lock() = Known::default();
    }

    /// As if the last measure had ended `ago`.
    pub(crate) fn ended(&self, ago: Duration) {
        self.known.lock().all_fit = Instant::now().checked_sub(ago);
    }
}

/// Where a stretch of the measure ended.
enum Stretch {
    End,
    Paused(Row),
    Over(Row),
}

impl Engine {
    /// What there is for a peer in place of `entries`, which are too large for a frame. If the documents were never all
    /// measured, it measures them for at most `budget`, and for the time of one more.
    pub fn in_place_of_entries(
        &self,
        entries: &[&OplogEntry],
        budget: Duration,
    ) -> Result<InPlace> {
        let room = self.later_page_room()?;
        // Only for a better answer, the document that is probably meant and at once: the measure finds each of them too.
        for entry in entries {
            let Some(id) = &entry.doc_id else {
                return Ok(InPlace::Nothing(
                    "it is of a definition; until retention removes it".into(),
                ));
            };
            let row = (entry.collection.0, crate::docs::doc_key(id)?);
            if let Some(why) = self.too_large_for_a_page(&row, room)? {
                return Ok(InPlace::Nothing(why));
            }
        }
        let measured = &self.measured_documents;
        let over = |known: &Mutex<Known>| known.lock().over.clone();
        if let Some(row) = over(&measured.known) {
            if let Some(why) = self.too_large_for_a_page(&row, room)? {
                return Ok(InPlace::Nothing(why));
            }
            measured.known.lock().over.take_if(|over| *over == row);
        }
        if measured.known.lock().all_fit.is_none() {
            self.measure_more(budget)?;
        }
        if let Some(row) = over(&measured.known)
            && let Some(why) = self.too_large_for_a_page(&row, room)?
        {
            return Ok(InPlace::Nothing(why));
        }
        let known = measured.known.lock();
        if known.is_due() {
            measured.more.notify_one();
        }
        Ok(match known.all_fit {
            Some(_) => InPlace::Snapshot,
            None => InPlace::Measuring,
        })
    }

    /// Go on for `time` with the measure of all documents, and for the time of one more. Whether there is more to do.
    ///
    /// `time` counts from the first document, so that each call comes further, however long what precedes it takes.
    pub fn measure_more(&self, time: Duration) -> Result<bool> {
        let measured = &self.measured_documents;
        let Some(_measuring) = measured.measuring.try_lock() else { return Ok(true) };
        if !measured.known.lock().is_due() {
            return Ok(false);
        }
        let room = self.later_page_room()?;
        let collections = self.collections_with_state()?;
        let until = Instant::now() + time;
        loop {
            let after = measured.known.lock().after.clone();
            let next = until.min(Instant::now() + READ_FOR);
            let stretch = self.measure_documents(&collections, after, room, next)?;
            let mut known = measured.known.lock();
            match stretch {
                Stretch::End => {
                    known.after = None;
                    known.all_fit = Some(Instant::now());
                    return Ok(false);
                }
                Stretch::Paused(row) => known.after = Some(row),
                Stretch::Over(row) => {
                    *known = Known { after: Some(row.clone()), all_fit: None, over: Some(row) };
                    return Ok(false);
                }
            }
            if Instant::now() >= until {
                return Ok(true);
            }
        }
    }

    /// Wait until an ask leaves something for [`Self::measure_more`].
    pub async fn more_to_measure(&self) {
        self.measured_documents.more.notified().await;
    }

    /// Remember a row that a page of a snapshot could not hold, so that no peer is told to take another snapshot for as long
    /// as it is that large.
    pub(crate) fn note_too_large_for_a_page(&self, collection: u64, key: &[u8]) {
        let over = Some((collection, key.to_vec()));
        *self.measured_documents.known.lock() = Known { over, ..Known::default() };
    }

    /// The name of the collection that `entry` wrote to, and of the document.
    pub fn name_of_entry(&self, entry: &OplogEntry) -> Result<(String, String)> {
        let id = entry.doc_id.as_ref().map_or_else(|| "none".to_string(), id_name);
        Ok((self.name_of_a_collection(entry.collection)?, id))
    }

    /// `db.name`, also of a collection that was dropped, or its id if that is all there is.
    fn name_of_a_collection(&self, id: CollectionId) -> Result<String> {
        if let Some(meta) = self.collection_by_id(id)? {
            return Ok(format!("{}.{}", meta.db, meta.name));
        }
        let txn = self.db().begin_read()?;
        let rows = crate::register::rows_of(&txn, id)?;
        let rows = rows.iter().map(|(tag, key, value)| (*tag, key.as_slice(), value.as_slice()));
        Ok(match crate::register::database_and_name_of(rows) {
            Some((db, name)) => format!("{db}.{name}"),
            None => format!("a collection that was dropped, {id}"),
        })
    }

    /// What a page after the first has for its rows.
    fn later_page_room(&self) -> Result<usize> {
        let txn = self.db().begin_read()?;
        let fixed = bson::serialize_to_vec(&SnapshotPage {
            collections: Vec::new(),
            documents: Vec::new(),
            next: None,
            versions: self.figure_vector()?,
            dropped: None,
            dropped_collections: crate::ended_marks::never_swapped_drop_facts(&txn)?,
            deleted_documents: Vec::new(),
            dropped_indexes: self.indexes_dropped(None)?,
            tombstone_horizon: None,
            register: None,
            carried: Vec::new(),
            dropped_database: None,
            register_answer: None,
        })?;
        Ok(self.snapshot_rows_room(fixed.len()))
    }

    /// Why there is no snapshot, and until when, if a page has no room for the document at `row`. A collection that does not
    /// stand sends no row.
    fn too_large_for_a_page(&self, row: &Row, room: usize) -> Result<Option<String>> {
        let (collection, key) = row;
        let Some(meta) = self.collection_by_id(CollectionId(*collection))? else {
            return Ok(None);
        };
        let txn = self.db().begin_read()?;
        let docs = txn.open_table(tables::DOCS)?;
        let Some(stored) = docs.get((*collection, key.as_slice()))? else { return Ok(None) };
        if fits_a_page(key, stored.value(), room)? {
            return Ok(None);
        }
        let record = codec::decode_doc_record(stored.value())?;
        let named = |id: Option<&DocId>| {
            let id = id.map_or_else(|| "no _id".to_string(), id_name);
            format!("the document with {id} of {}.{}", meta.db, meta.name)
        };
        Ok(Some(if record.is_live() {
            let id = record.document()?.map(|d| crate::docs::extract_id(&d)).transpose()?;
            format!(
                "{} is too large for one as it is now; until it is deleted, or its collection dropped",
                named(id.as_ref())
            )
        } else {
            format!(
                "{} was deleted, and what its fields were called is too large for one; until retention removes that, or its \
                 collection is dropped",
                named(record.tombstone_id().as_ref())
            )
        }))
    }

    /// The collections with the merge policy `field`. No document of another can be too large: it has no state beside it.
    fn collections_with_state(&self) -> Result<BTreeSet<u64>> {
        let txn = self.db().begin_read()?;
        let collections =
            open_walk_table(&txn, tables::COLLECTIONS, self.walk(WalkScope::Background))?;
        let mut ids = BTreeSet::new();
        for collection in collections.iter()? {
            let (_, value) = collection?;
            let meta: CollectionMeta = serde_json::from_slice(value.value())?;
            if meta.merge_policy == MergePolicy::Field {
                ids.insert(meta.id.0);
            }
        }
        Ok(ids)
    }

    /// Measure the documents of `collections` after `after` until `until`, or up to the first that fits on no page.
    fn measure_documents(
        &self,
        collections: &BTreeSet<u64>,
        after: Option<Row>,
        room: usize,
        until: Instant,
    ) -> Result<Stretch> {
        let txn = self.db().begin_read()?;
        let docs = open_walk_table(&txn, tables::DOCS, self.walk(WalkScope::Background))?;
        let from = after.as_ref().map_or(0, |(id, _)| *id);
        #[cfg(any(test, feature = "test-hooks"))]
        let slow = {
            let mut slow = self.measured_documents.slow.lock();
            slow.1 += 1;
            slow.0
        };
        for &id in collections.range(from..) {
            let start = match &after {
                Some((at, key)) if *at == id => Bound::Excluded((id, key.as_slice())),
                _ => Bound::Included((id, [].as_slice())),
            };
            let end = match id.checked_add(1) {
                Some(next) => Bound::Excluded((next, [].as_slice())),
                None => Bound::Unbounded,
            };
            for row in docs.range((start, end))? {
                let (key, value) = row?;
                let key = key.value().1;
                if !fits_a_page(key, value.value(), room)? {
                    return Ok(Stretch::Over((id, key.to_vec())));
                }
                #[cfg(any(test, feature = "test-hooks"))]
                std::thread::sleep(slow);
                if Instant::now() >= until {
                    return Ok(Stretch::Paused((id, key.to_vec())));
                }
            }
        }
        Ok(Stretch::End)
    }
}

/// Whether a page with `room` for its rows can hold the row `stored` at `key`.
pub(crate) fn fits_a_page(key: &[u8], stored: &[u8], room: usize) -> Result<bool> {
    if codec::sent_len_at_most(stored)? + ROW_MARGIN <= room {
        return Ok(true);
    }
    let record = codec::decode_doc_record_with_meta(stored)?;
    let state = record.meta.as_ref().map_or(0, Vec::len);
    let row = if record.is_live() {
        // As `snapshot_rows`, which sends no row for a document without an `_id`.
        let Some(document) = record.document()? else { return Ok(true) };
        document_wire_len(record.body.len(), state, &crate::docs::extract_id(&document)?)
    } else {
        tombstone_wire_len(key.len(), state)
    };
    Ok(row + cursor_reserve(key.len(), 0) <= room)
}
