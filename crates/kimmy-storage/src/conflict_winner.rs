//! The winner a `conflictResolved` event names, read when the event is delivered (Q7 Step 4, C8).
//!
//! A loss record names the write that lost, never the one that won: the winner is the cell now at the place the record is about, read
//! from the document's stored state at delivery. So a replayed event can show a different winner than its first delivery, and a record
//! that is stale beside a live register (design 7.2) can show the loser itself as the winner. A client that needs the document reads it.

use kimmy_core::CollectionId;
use kimmy_core::DocId;
use kimmy_core::merge_state::{LossAt, MStamp, Value};

use crate::engine::Engine;
use crate::error::Result;
use redb::{ReadableDatabase, ReadableTable};

use crate::{codec, tables};

/// The cell now at the place a loss record is about.
#[derive(Clone, Debug, PartialEq)]
pub struct ConflictWinner {
    /// The stamp of the cell (of the standing life, for a record about the whole document).
    pub stamp: MStamp,
    /// The value now at the path (`None` for a record about the whole document: read the document).
    pub value: Option<Value>,
}

/// What a `conflictResolved` event reports: read with the event, in its one read, on a stream whose events
/// are shown, and carried by it.
#[derive(Clone, Debug, PartialEq)]
pub enum ConflictReport {
    /// The winner now at the place the record is about: `None` where no record or no cell stands.
    Winner(Option<ConflictWinner>),
    /// **A report of an ended life**: the entry is history, or its lost write's stamp is history by the same
    /// predicate, or its collection has no row. No value of any life is sent: the winner and the loser are left out.
    EndedLife,
}

impl Engine {
    /// The winner of the loss record about `at` of document `id` of `collection`, as the stored state has it now: `None` when the
    /// collection or the document is not held, the document is deleted, or no cell stands at the path.
    pub fn conflict_winner(
        &self,
        collection: CollectionId,
        id: &DocId,
        at: &LossAt,
    ) -> Result<Option<ConflictWinner>> {
        let Some(coll) = self.collection_by_id(collection)? else { return Ok(None) };
        let txn = self.db().begin_read()?;
        Ok(self.conflict_winner_in(&txn, &coll, id, at)?.0)
    }

    /// [`Self::conflict_winner`] for the collection's row `coll`, in a read the caller holds; and the vector of the record the
    /// winner is read from (its merge state's), where a record with a state stands.
    pub(crate) fn conflict_winner_in(
        &self,
        txn: &redb::ReadTransaction,
        coll: &crate::CollectionMeta,
        id: &DocId,
        at: &LossAt,
    ) -> Result<(Option<ConflictWinner>, Option<kimmy_core::VersionVector>)> {
        let key = crate::docs::doc_key(id)?;
        let docs = txn.open_table(tables::DOCS)?;
        let Some(raw) = docs.get((coll.id.0, key.as_slice()))? else { return Ok((None, None)) };
        let record = codec::decode_doc_record_with_meta(raw.value())?;
        let Some(meta) = record.meta.as_deref() else { return Ok((None, None)) };
        let state = crate::field_write::load(Some(meta))?;
        let vector: kimmy_core::VersionVector =
            state.vv.iter().map(|(writer, hlc)| (*writer, *hlc)).collect();
        let options = self.field_writer(coll)?.options();
        let winner = match at {
            LossAt::Document => {
                state.standing_life(&options).map(|stamp| ConflictWinner { stamp, value: None })
            }
            LossAt::Field(path) => state.winner(path, &options).map(|cell| {
                // A counter's value is its total, which the register under it does not hold.
                let value = state
                    .visible(&options)
                    .and_then(|read| read.get(path).cloned())
                    .unwrap_or_else(|| cell.value.clone());
                ConflictWinner { stamp: cell.stamp, value: Some(value) }
            }),
        };
        Ok((winner, Some(vector)))
    }

    /// What a `conflictResolved` event of `entry`, a loss entry, reports now ([`ConflictReport`]), in a read of its own: what
    /// a caller with no stream renders. A stream reads it with the event, in the event's one read (`watch.rs`, `told_report`).
    /// The caller passes a loss entry: its kind is not checked here. `None` for one with no document, or a body that does not
    /// decode as a loss record.
    pub fn conflict_report(
        &self,
        entry: &kimmy_core::OplogEntry,
    ) -> Result<Option<ConflictReport>> {
        let seen = self.removals_seen(); // before the snapshot (`crate::collection_names`)
        let txn = self.db().begin_read()?;
        let row =
            self.row_by_id_in(&txn.open_table(tables::COLLECTIONS)?, seen, entry.collection)?;
        Ok(self.conflict_report_in(&txn, row.as_ref(), entry)?.map(|(report, _)| report))
    }

    /// [`Self::conflict_report`] for the collection's row (`None`: no row), in a read the caller holds; and the term the
    /// report adds to H (H-R): the record's vector; with no record, or a state that names no writer,
    /// the no-record term (the figure); nothing for an ended life.
    pub(crate) fn conflict_report_in(
        &self,
        txn: &redb::ReadTransaction,
        row: Option<&crate::CollectionMeta>,
        entry: &kimmy_core::OplogEntry,
    ) -> Result<Option<(ConflictReport, Option<kimmy_core::VersionVector>)>> {
        let (Some(id), Some(body)) = (&entry.doc_id, entry.body.as_deref()) else {
            return Ok(None);
        };
        let Ok((key, _)) = kimmy_core::merge_state::MergeState::decode_loss_record(body) else {
            return Ok(None);
        };
        let Some(row) = row else { return Ok(Some((ConflictReport::EndedLife, None))) };
        // The predicate of history is S2-H's, the life's floor in force: the entry's own stamp, or its lost
        // write's, at or below it.
        let floor = crate::ended_marks::floor_for(txn, row)?;
        let history = |hlc: kimmy_core::Hlc| floor.is_some_and(|floor| floor.covers(hlc));
        if history(entry.stamp.hlc) || history(key.stamp.hlc) {
            return Ok(Some((ConflictReport::EndedLife, None)));
        }
        let (winner, vector) = self.conflict_winner_in(txn, row, id, &key.at)?;
        let term = match vector {
            Some(vector) if !vector.is_empty() => vector,
            _ => Engine::figure_vector_in(txn)?,
        };
        Ok(Some((ConflictReport::Winner(winner), Some(term))))
    }
}
