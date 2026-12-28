//! What a member can give a peer in place of an oplog entry that no frame holds (ADR-311).
//!
//! An entry of a `field` collection carries its document and the whole merge state. A client's write is held to
//! [`kimmy_core::limits::MAX_SENT_BYTES`], so an entry over a frame is from before that limit. It cannot be cut, and it
//! must not be passed over: what a peer's version vector covers, the peer has. What a peer can get is the state of every
//! document as it is now, by a snapshot of the whole database, as it does for entries that retention has removed.
//!
//! **A snapshot is offered only when it can end.** A member that takes one answers no client until it is whole, and one
//! document that fits on no page would keep it so. So every document that could be too large is measured first: some at
//! each ask, until all are.

use std::ops::Bound;
use std::time::{Duration, Instant};

use kimmy_core::{CollectionId, MergePolicy, OplogEntry};
use redb::{ReadableDatabase, ReadableTable};

use crate::engine::Engine;
use crate::error::Result;
use crate::meta::CollectionMeta;
use crate::snapshot::{
    SnapshotPage, cursor_reserve, document_wire_len, id_name, tombstone_wire_len,
};
use crate::walk::{WalkScope, open_walk_table};
use crate::{codec, tables};

/// How long the measure of all documents holds. Only a join makes a document too large after it, since a write that
/// does is refused.
const MEASURED_FOR: Duration = Duration::from_secs(600);

/// More than a row takes on a page beside its document and its state, with the largest `_id` a client can write.
const ROW_MARGIN: usize = 64 * 1024;

/// What there is for a peer in place of an entry that no frame holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InPlace {
    /// A snapshot of the whole database.
    Snapshot,
    /// Nothing, because this document is too large for a page of a snapshot, as it is now.
    Nothing(String),
    /// It is not known yet: the documents are still being measured, and the next ask goes on with it.
    Measuring,
}

/// A row of the documents table: its collection and its key.
type Row = (u64, Vec<u8>);

/// How far the measure of the documents is.
#[derive(Debug, Default)]
pub(crate) struct Measured {
    /// The last row measured.
    after: Option<Row>,
    /// When the last of all rows was, and none was too large.
    all_fit: Option<Instant>,
    /// The row that was too large when it was last read.
    over: Option<Row>,
}

/// Where a stretch of the measure ended.
enum Stretch {
    End,
    Paused(Row),
    Over(Row),
}

impl Engine {
    /// What there is for a peer in place of `entries`, which are too large for a frame. Measures the documents for at most
    /// `budget`, and for the time of one more.
    pub fn in_place_of_entries(
        &self,
        entries: &[&OplogEntry],
        budget: Duration,
    ) -> Result<InPlace> {
        let room = self.later_page_room()?;
        for entry in entries {
            let Some(id) = &entry.doc_id else {
                return Ok(InPlace::Nothing("a definition".into()));
            };
            let row = (entry.collection.0, crate::docs::doc_key(id)?);
            if let Some(document) = self.too_large_for_a_page(&row, room)? {
                return Ok(InPlace::Nothing(document));
            }
        }
        // Another ask is measuring.
        let Some(mut measured) = self.measured_documents.try_lock() else {
            return Ok(InPlace::Measuring);
        };
        if let Some(row) = &measured.over {
            if let Some(document) = self.too_large_for_a_page(row, room)? {
                return Ok(InPlace::Nothing(document));
            }
            measured.over = None;
        }
        if measured.all_fit.is_some_and(|at| at.elapsed() < MEASURED_FOR) {
            return Ok(InPlace::Snapshot);
        }
        measured.all_fit = None;
        let after = measured.after.take();
        Ok(match self.measure_documents(after, room, Instant::now() + budget)? {
            Stretch::End => {
                measured.all_fit = Some(Instant::now());
                InPlace::Snapshot
            }
            Stretch::Paused(row) => {
                measured.after = Some(row);
                InPlace::Measuring
            }
            Stretch::Over(row) => {
                measured.after = Some(row.clone());
                let document = self.too_large_for_a_page(&row, room)?;
                measured.over = Some(row);
                document.map_or(InPlace::Measuring, InPlace::Nothing)
            }
        })
    }

    /// Remember a row that a page of a snapshot could not hold, so that no peer is told to take another snapshot for as long
    /// as it is that large.
    pub(crate) fn note_too_large_for_a_page(&self, collection: u64, key: &[u8]) {
        if let Some(mut measured) = self.measured_documents.try_lock() {
            *measured = Measured { over: Some((collection, key.to_vec())), ..Measured::default() };
        }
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

    /// The name of the document at `row`, if a page has no room for it. A collection that does not stand sends no row.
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
        let id = match record.is_live() {
            true => record.document()?.map(|d| crate::docs::extract_id(&d)).transpose()?,
            false => record.tombstone_id(),
        };
        let id = id.as_ref().map_or_else(|| "no _id".to_string(), id_name);
        Ok(Some(format!("the document with {id} of {}.{}", meta.db, meta.name)))
    }

    /// Measure the documents after `after` until `until`, or up to the first that fits on no page. Only those of
    /// collections with the merge policy `field` can be too large: another has no state beside it.
    fn measure_documents(
        &self,
        after: Option<Row>,
        room: usize,
        until: Instant,
    ) -> Result<Stretch> {
        let txn = self.db().begin_read()?;
        let walk = self.walk(WalkScope::Background);
        let docs = open_walk_table(&txn, tables::DOCS, walk)?;
        let collections = open_walk_table(&txn, tables::COLLECTIONS, walk)?;
        let mut ids = std::collections::BTreeSet::new();
        for collection in collections.iter()? {
            let (_, value) = collection?;
            let meta: CollectionMeta = serde_json::from_slice(value.value())?;
            if meta.merge_policy == MergePolicy::Field {
                ids.insert(meta.id.0);
            }
        }
        let from = after.as_ref().map_or(0, |(id, _)| *id);
        for id in ids.split_off(&from) {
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
                if Instant::now() >= until {
                    return Ok(Stretch::Paused((id, key.to_vec())));
                }
            }
        }
        Ok(Stretch::End)
    }
}

/// Whether a page with `room` for its rows can hold the row `stored` at `key`.
fn fits_a_page(key: &[u8], stored: &[u8], room: usize) -> Result<bool> {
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
