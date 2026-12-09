//! The mark (unit ST, R2; ST plan, section 1): what changed a read of a standing collection with no event of its own.
//!
//! A sweep's chunk that removes a live document or rewrites one to another raises `swept`; a snapshot page's state,
//! or an entry this member already held delivered again, that changes what a read returns and takes no new arrival
//! naming the changed document raises `applied`. Each time is minted by this member (never read from the clock), in
//! the commit that made the change, and only rises. A collection stream keeps both at its open and compares them at
//! every read: a later time ends it (`CollectionDropped` for the sweep, which wins where both rose; else
//! `StateApplied`). A resume of a chain opened at or before either time is refused.
//!
//! A third time, `webhook`, is raised where a repair by replay gives back a `field` write this member had claimed and
//! lacked, and where retention removes a document change that a snapshot page had left held above the cap, which this
//! member never sent and no token this member issued covers (`gc.rs`, `remove_oplog_entries`). Only a webhook reads it:
//! a stream is told of such an entry by the entry, so neither the streams' comparison nor their resume's refusal reads
//! it, and the clock at open and the row's joins do.
//!
//! **One function writes it** ([`raise`]), and only under [`MarkGuard`]: a marking commit's mint-to-commit and an
//! open's read-to-mint exclude each other (plan 1.4), so no stream opens between a mark's mint and its commit with an
//! `opened` above a time it never saw.

use kimmy_core::Hlc;
use redb::ReadableTable;

use crate::engine::Engine;
use crate::error::Result;
use crate::meta::CollectionMeta;
use crate::tables;

/// Which of the times a commit raises.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Raise {
    /// A sweep's chunk.
    Swept,
    /// A page's state, or a change delivered again.
    Applied,
    /// A new `field` entry that gave back a write this member's witnessed vector had covered, or a held document change
    /// that retention removed, which this member never sent and no token this member issued covers: only a webhook
    /// reads it.
    Webhook,
}

/// Held from before a marking commit's mint until that commit has returned, and by an open from before its read
/// until it has minted its `opened` (plan 1.4). A leaf: nothing else is taken under it but the clock's own lock.
pub(crate) struct MarkGuard<'e>(#[allow(dead_code)] parking_lot::MutexGuard<'e, ()>);

impl Engine {
    /// Take the mark's lock (plan 1.4).
    pub(crate) fn lock_the_mark(&self) -> MarkGuard<'_> {
        #[cfg(test)]
        match self.mark_lock.try_lock() {
            Some(held) => return MarkGuard(held),
            None => seam::busy(),
        }
        MarkGuard(self.mark_lock.lock())
    }

    /// Wake every open stream to read again: a mark has risen (plan 1.5). A signal of its own, not a burial's notice.
    pub(crate) fn wake_for_a_mark(&self) {
        let _ = self.marked.send(());
    }
}

/// The mark of the row `db.name`, read in `txn`; `None` where the row is gone (plan 1.5: where there is no row, nothing
/// is compared). One row, no walk: a change stream's batch read asks it.
pub(crate) fn mark_in(
    txn: &redb::ReadTransaction,
    db: &str,
    name: &str,
) -> Result<Option<crate::meta::CollectionMark>> {
    let rows = txn.open_table(tables::COLLECTIONS)?;
    match rows.get((db, name))? {
        Some(raw) => Ok(Some(serde_json::from_slice::<CollectionMeta>(raw.value())?.mark)),
        None => Ok(None),
    }
}

/// Raise `raise`'s time on the rows of `collections` (database, name) in `txn`, to one time minted now. A row that is
/// gone is passed over (a burial has its own notice). Answers the time where a row was raised. The caller holds
/// `held` until `txn` has committed, and wakes the streams after.
pub(crate) fn raise(
    engine: &Engine,
    txn: &redb::WriteTransaction,
    _held: &MarkGuard<'_>,
    collections: &[(String, String)],
    raise: Raise,
) -> Result<Option<Hlc>> {
    if collections.is_empty() {
        return Ok(None);
    }
    let time = engine.next_stamp().hlc;
    let mut raised = false;
    for (db, name) in collections {
        let row: Option<CollectionMeta> = {
            let rows = txn.open_table(tables::COLLECTIONS)?;
            match rows.get((db.as_str(), name.as_str()))? {
                Some(raw) => Some(serde_json::from_slice(raw.value())?),
                None => None,
            }
        };
        let Some(mut row) = row else { continue };
        match raise {
            Raise::Swept => row.mark.swept = Some(time),
            Raise::Applied => row.mark.applied = Some(time),
            Raise::Webhook => row.mark.webhook = Some(time),
        }
        Engine::put_collection_meta(txn, &row)?;
        raised = true;
    }
    #[cfg(test)]
    seam::after_the_mint();
    Ok(raised.then_some(time))
}

/// The mark's seams (ST-25): where a marking commit has minted and not committed, and where a thread finds the mark's
/// lock held and waits for it. Each runs once, on the thread that armed it.
#[cfg(test)]
pub(crate) mod seam {
    use std::cell::RefCell;

    type Hook = RefCell<Option<Box<dyn FnOnce()>>>;

    thread_local! {
        static AFTER_THE_MINT: Hook = const { RefCell::new(None) };
        static BUSY: Hook = const { RefCell::new(None) };
    }

    /// Run `f` once, after the next mint of a mark on this thread, before its commit, with the lock held.
    pub(crate) fn run_after_the_next_mint(f: impl FnOnce() + 'static) {
        AFTER_THE_MINT.with(|c| *c.borrow_mut() = Some(Box::new(f)));
    }

    /// Run `f` once, when this thread next finds the mark's lock held, before it waits for it.
    pub(crate) fn run_when_the_mark_is_busy(f: impl FnOnce() + 'static) {
        BUSY.with(|c| *c.borrow_mut() = Some(Box::new(f)));
    }

    pub(super) fn after_the_mint() {
        if let Some(f) = AFTER_THE_MINT.with(|c| c.borrow_mut().take()) {
            f();
        }
    }

    pub(super) fn busy() {
        if let Some(f) = BUSY.with(|c| c.borrow_mut().take()) {
            f();
        }
    }
}
