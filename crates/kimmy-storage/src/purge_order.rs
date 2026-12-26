//! The order in which the drop purger removes a collection's rows (ADR-307).
//!
//! A large collection goes in the order of the file: a [`Plan`] says where the leaves of its range lie,
//! the purger reads them ahead in that order, and each chunk is all the rows of the leaves that come
//! next. **What a chunk removes is decided under the writer** ([`PlannedChunk::remove`]): the rows that
//! redb's own tables have then, in the key ranges the plan named, and none outside the collection's
//! own range, whatever the plan says. A collection is done when a chunk that no plan had a part in
//! finds nothing more from the front of its ranges ([`Engine::purge_step`]), so what a plan leaves out
//! is removed after it.
//!
//! A small one goes in the order of its keys, as what is left of a large one does. Only its reads are
//! in the order of the file: its leaves are brought into the file cache before its first chunk.

use std::cmp::Ordering;
use std::ops::Bound;

use kimmy_core::CollectionId;
use redb::{ReadableDatabase, TableHandle as _};
use tracing::debug;

use crate::engine::{DROP_PURGE_CHUNK, Engine};
use crate::error::Result;
use crate::leaf_order::{MOST, Most, Pages, Plan, Planned, Span, plan};
use crate::tables;
use crate::walk::{WalkScope, open_walk_table};

/// A collection whose leaves in a table are shorter than this together is removed in the order of its
/// keys: the file cache can keep them for as long as that takes, and it keeps the chunks full.
pub(crate) const LARGE: u64 = 4 << 20;

/// How often a plan is tried that cannot be made, with a chunk in the order of the keys after each.
/// The file is a checkpoint further by then.
const TRIES: u8 = 16;

type DocKey = (u64, &'static [u8]);
type EntryKey = tables::IndexKey<'static>;

/// How far the purge of a collection has come. It is in memory only: whoever takes the purge up again
/// plans what is left.
#[derive(Default)]
pub(crate) struct InFileOrder {
    at: Stage,
    /// Where the next plan begins, if not at the front of the range.
    from: Option<Vec<u8>>,
    plan: Option<Plan>,
    /// The plans of the tables that hold little of it.
    small: Vec<Plan>,
    /// The plans of this stage that could not be made.
    failed: u8,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
enum Stage {
    #[default]
    Documents,
    IndexEntries,
    /// What is left, from the front of the ranges.
    Rest,
}

/// The first key of a collection's range and the first one after it, encoded. `None` for the highest
/// id there can be, which has no key after its last.
type Ends = (Vec<u8>, Vec<u8>);

fn encoded<K: redb::Key + 'static>(key: &K::SelfType<'_>) -> Vec<u8> {
    K::as_bytes(key).as_ref().to_vec()
}

pub(crate) fn documents_of(id: CollectionId) -> Option<Ends> {
    let first = |id: u64| encoded::<DocKey>(&(id, [].as_slice()));
    Some((first(id.0), first(id.0.checked_add(1)?)))
}

pub(crate) fn entries_of(id: CollectionId) -> Option<Ends> {
    let first = |id: u64| encoded::<EntryKey>(&(id, 0, [].as_slice(), [].as_slice()));
    Some((first(id.0), first(id.0.checked_add(1)?)))
}

type Bounds<'a, K> =
    (Bound<<K as redb::Value>::SelfType<'a>>, Bound<<K as redb::Value>::SelfType<'a>>);

/// The part of `span` that lies within a collection's range, if any does.
pub(crate) fn within<'a, K: Planned>(
    span: &'a Span,
    (from, to): &'a Ends,
) -> Option<Bounds<'a, K>> {
    let (Bound::Included(last) | Bound::Excluded(last)) = &span.upper else { return None };
    if !K::is_one(&span.lower) || !K::is_one(last) {
        return None;
    }
    let lower = if K::compare(&span.lower, from).is_lt() { from } else { &span.lower };
    let upper =
        if K::compare(last, to).is_lt() { span.upper.as_ref() } else { Bound::Excluded(to) };
    let (Bound::Included(last) | Bound::Excluded(last)) = upper else { return None };
    match K::compare(lower, last) {
        Ordering::Greater => return None,
        Ordering::Equal if matches!(upper, Bound::Excluded(_)) => return None,
        _ => {}
    }
    Some((Bound::Included(K::from_bytes(lower)), upper.map(|key| K::from_bytes(key))))
}

/// The rows a planned chunk removes: those of some leaves.
#[derive(Debug)]
pub(crate) struct PlannedChunk {
    documents: bool,
    spans: Vec<Span>,
}

impl PlannedChunk {
    /// Remove them, and say how many there were. The caller holds the writer and has asked whether the
    /// collection's rows may go.
    pub(crate) fn remove(
        &self,
        txn: &crate::engine::WriteTxn<'_>,
        id: CollectionId,
    ) -> Result<usize> {
        let mut removed = 0;
        if self.documents {
            let Some(ends) = documents_of(id) else { return Ok(0) };
            let mut docs = txn.open_table(tables::DOCS)?;
            for span in &self.spans {
                let rows = span.rows.min(DROP_PURGE_CHUNK - removed);
                if let Some(range) = within::<DocKey>(span, &ends) {
                    removed +=
                        crate::live_count::remove_dropped(txn, &mut docs, id.0, range, rows)?;
                }
            }
        } else {
            let Some(ends) = entries_of(id) else { return Ok(0) };
            let mut entries = txn.open_table(tables::INDEX_ENTRIES)?;
            for span in &self.spans {
                let rows = span.rows.min(DROP_PURGE_CHUNK - removed);
                if let Some(range) = within::<EntryKey>(span, &ends) {
                    removed += entries.remove_first(range, rows, |_, ()| Ok(()))?;
                }
            }
        }
        Ok(removed)
    }
}

impl InFileOrder {
    fn next_stage(&mut self) {
        self.at = match self.at {
            Stage::Documents => Stage::IndexEntries,
            Stage::IndexEntries | Stage::Rest => Stage::Rest,
        };
        (self.from, self.plan, self.failed) = (None, None, 0);
    }

    /// The purge of a collection whose documents go in the order of `plan`, and the rest as ever.
    #[cfg(test)]
    pub(crate) fn of_documents(plan: Plan) -> Self {
        Self { plan: Some(plan), ..Self::default() }
    }

    /// The same for its index entries.
    #[cfg(test)]
    pub(crate) fn of_entries(plan: Plan) -> Self {
        Self { at: Stage::IndexEntries, plan: Some(plan), ..Self::default() }
    }

    /// The leaves of the plan in progress.
    #[cfg(test)]
    pub(crate) fn planned(&self) -> usize {
        self.plan.as_ref().map_or(0, Plan::len)
    }
}

impl Engine {
    /// Read the pages of the next chunk ahead, in the order of the file, and say which rows it is.
    /// `None` is a chunk from the front of the ranges, whose pages [`Self::warm_purge_chunk`] reads.
    ///
    /// Before the writer is taken, and a stop ends it with the stop's error, as it does there.
    pub(crate) fn warm_planned_chunk(
        &self,
        id: CollectionId,
        order: &mut InFileOrder,
    ) -> Result<Option<PlannedChunk>> {
        let file = &**self.log.checkpoints().file();
        // Reading ahead is progress, and takes seconds on a disk that seeks.
        let mut go_on = || {
            self.mark_purge_progress();
            !self.walks_stopping()
        };
        loop {
            let ends = match order.at {
                Stage::Documents => documents_of(id),
                Stage::IndexEntries => entries_of(id),
                Stage::Rest => None,
            };
            let Some(ends) = ends else {
                for small in order.small.drain(..) {
                    small.bring_in(file, &mut go_on);
                }
                return Ok(None);
            };
            if order.plan.is_none() && !self.plan_purge(id, file, order, &ends, &mut go_on) {
                return Ok(None);
            }
            let Some(plan) = &mut order.plan else { continue };
            let spans = plan.next(file, DROP_PURGE_CHUNK, &mut go_on);
            self.check_purge_walk()?;
            if spans.is_empty() {
                (order.from, order.plan) = (plan.goes_on_from(), None);
                if order.from.is_none() {
                    order.next_stage();
                }
                continue;
            }
            let chunk = PlannedChunk { documents: order.at == Stage::Documents, spans };
            // A plan is as old as the last checkpoint, so it can name what is gone.
            if self.warm_spans(&chunk, &ends)? > 0 {
                return Ok(Some(chunk));
            }
        }
    }

    /// Plan the next part of the stage that `order` is at. `false` if that cannot be done now. There may
    /// be no plan after it: a table with little of the collection has none, and the next stage is next.
    fn plan_purge(
        &self,
        id: CollectionId,
        file: &impl Pages,
        order: &mut InFileOrder,
        (from, to): &Ends,
        go_on: &mut dyn FnMut() -> bool,
    ) -> bool {
        let range = (order.from.as_deref().unwrap_or(from), to.as_slice());
        let (large, most) = self.how_to_plan();
        let made = if order.at == Stage::Documents {
            plan::<DocKey, &'static [u8]>(file, tables::DOCS.name(), range, most, go_on)
        } else {
            plan::<EntryKey, ()>(file, tables::INDEX_ENTRIES.name(), range, most, go_on)
        };
        debug!(
            collection = %id,
            of = ?order.at,
            leaves = made.as_ref().map(Plan::len),
            goes_on = made.as_ref().is_some_and(|plan| plan.goes_on_from().is_some()),
            "planned a purge in the order of the file"
        );
        let Some(plan) = made else {
            order.failed += 1;
            if order.failed == TRIES {
                order.next_stage();
            }
            return false;
        };
        let whole = order.from.is_none() && plan.goes_on_from().is_none();
        if whole && plan.bytes() < large {
            order.small.push(plan);
            order.next_stage();
        } else {
            order.plan = Some(plan);
        }
        true
    }

    /// Read the rows of `chunk` into redb's cache, where the hold finds them. How many there are.
    fn warm_spans(&self, chunk: &PlannedChunk, ends: &Ends) -> Result<usize> {
        let txn = self.db().begin_read()?;
        let walk = self.walk(WalkScope::Background);
        let mut rows = 0;
        if chunk.documents {
            let docs = open_walk_table(&txn, tables::DOCS, walk)?;
            for span in &chunk.spans {
                let Some(range) = within::<DocKey>(span, ends) else { continue };
                for row in docs.range(range)?.take(span.rows) {
                    row?;
                    rows += 1;
                }
            }
        } else {
            let entries = open_walk_table(&txn, tables::INDEX_ENTRIES, walk)?;
            for span in &chunk.spans {
                let Some(range) = within::<EntryKey>(span, ends) else { continue };
                for row in entries.range(range)?.take(span.rows) {
                    row?;
                    rows += 1;
                }
            }
        }
        Ok(rows)
    }

    /// Every row of `id`, as a plan that has all of them in one leaf would have it read.
    #[cfg(test)]
    pub(crate) fn warm_everything(&self, id: CollectionId) -> Result<()> {
        for documents in [true, false] {
            let ends = if documents { documents_of(id) } else { entries_of(id) }.unwrap();
            let (lower, last) = ends.clone();
            let whole = Span { lower, upper: Bound::Excluded(last), rows: usize::MAX };
            self.warm_spans(&PlannedChunk { documents, spans: vec![whole] }, &ends)?;
        }
        Ok(())
    }

    /// The error of a stop, if there is one: what a plan reads is not asked for it row by row.
    fn check_purge_walk(&self) -> Result<()> {
        self.check_walk(WalkScope::Background)
    }

    /// From how many bytes of leaves on a table's rows go in the order of the file, and how much one plan
    /// holds.
    fn how_to_plan(&self) -> (u64, Most) {
        #[cfg(test)]
        if let Some(other) = *self.purges.planned_as.lock() {
            return other;
        }
        (LARGE, MOST)
    }
}
