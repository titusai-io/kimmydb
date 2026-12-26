//! Checkpoints (ADR-305): when one is made, who waits for one, and the last one.
//!
//! The database file gets what was committed since the last durable commit in one durable commit, and the log can then use
//! that part again. No client waits for one. While one is being made the log grows and the next one covers more.
//!
//! **Where the disk is slower than the writers, they wait for it before they take the writer, and all in the same way.** With
//! the writer, everybody would wait. Each commit is charged what the disk takes for the pages it changed, by the pace the
//! flusher sees, and whoever wants the writer next lets that time pass first ([`Checkpoints::make_way`]). Nothing is charged
//! until half of the ring, or of what may be held in memory for the file, is in use. It makes no difference who writes: a
//! client, a peer's entries, a purge, retention, an index build. What had to wait longer than the others would fall behind for
//! as long as they write.
//!
//! A ring that is full all the same is no error: a commit that finds no room is a durable commit of the database file.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

use super::hooks::{Broken, breaks};
use super::load::{Load, Sums};
use crate::capture::Unlogged;
use crate::checkpoint_sync::OrderedFile;
use crate::engine::{Engine, blocking};
use crate::error::{Result, StorageError};
use crate::tables::{META, META_WAL_APPLIED, META_WAL_RUN};
use crate::wal::SEGMENTS;

/// A checkpoint is made once this much of the log was written since the last one began: what a start after a crash reads is
/// then a small part of the ring.
const LOG_BYTES: u64 = 4 << 20;

/// Or this share of the ring, where that is less.
const LOG_SHARE: u64 = 8;

/// Or once it has about this much to write.
pub(super) const DIRTY_BYTES: u64 = 64 << 20;

/// Or this share of what may be held in memory for the database file, where that is less.
const HELD_SHARE: u64 = 4;

/// And in any case once nothing was committed for this long.
pub(super) const IDLE: Duration = Duration::from_secs(5);

/// From this use of the ring, or of what may be held for the database file, writers let time pass, in thousandths.
const CROWDED: u64 = 500;

/// How often a transaction is charged what the disk takes for the pages it changed, where either is full, and in proportion from
/// [`CROWDED`] on. Charged once, commits come no faster than the disk takes their pages, and that is well before the limit.
const CHARGED: u64 = 4;

/// What a writer waits at most besides, where either is full.
const STEP: Duration = Duration::from_millis(50);

/// The most that the writers can be behind with what they were charged, and so what one waits for that.
const OWED: Duration = Duration::from_secs(5);

/// What a writer waits at most for room where there is none. It would find none with the writer either, and everybody would
/// wait with it.
const ROOM: Duration = Duration::from_secs(30);

/// What a barrier may find to write besides its own rows, by the estimate.
const LITTLE: u64 = 1 << 20;

/// The checkpoints of an engine, beside its log.
pub(crate) struct Checkpoints {
    file: Arc<OrderedFile>,
    /// Whether a scheduler runs. Without one nobody waits, because nothing would come.
    scheduled: AtomicBool,
    turn: Mutex<()>,
    /// There is reason for a checkpoint, or to stop.
    due: Condvar,
    /// When the disk will have taken what the transactions so far were charged for.
    paid: Mutex<Instant>,
    /// What had been written to the database file when the last checkpoint had.
    written: AtomicU64,
}

impl Checkpoints {
    pub(super) fn new(file: Arc<OrderedFile>) -> Self {
        Self {
            file,
            scheduled: AtomicBool::new(false),
            turn: Mutex::new(()),
            due: Condvar::new(),
            paid: Mutex::new(Instant::now()),
            written: AtomicU64::new(0),
        }
    }

    #[cfg(test)]
    pub(super) fn scheduled(&self) -> bool {
        self.scheduled.load(SeqCst)
    }

    pub(super) fn file(&self) -> &Arc<OrderedFile> {
        &self.file
    }

    /// Whether what no checkpoint covers is reason for one.
    fn over(&self, load: &Load, uncovered: Sums) -> bool {
        uncovered.log >= LOG_BYTES.min(load.capacity() / LOG_SHARE)
            || uncovered.dirty >= DIRTY_BYTES.min(self.file.backlog().limit as u64 / HELD_SHARE)
    }

    /// Tell the scheduler, if there is reason, and charge the commit, which by the estimate changed `dirty` bytes.
    pub(super) fn after_a_commit(&self, load: &Load, dirty: u64) {
        if !self.scheduled.load(SeqCst) {
            return;
        }
        if self.over(load, load.uncovered()) {
            let _turn = self.turn.lock();
            self.due.notify_all();
        }
        let over = self.used(load).saturating_sub(CROWDED).min(1000 - CROWDED);
        if over > 0 {
            let times = CHARGED * over * 1000 / (1000 - CROWDED);
            let takes = self.file.time_for(load.changed(dirty).saturating_mul(times) / 1000);
            let now = Instant::now();
            let mut paid = self.paid.lock();
            *paid = (*paid).max(now) + takes.min(OWED);
            *paid = (*paid).min(now + OWED);
        }
    }

    /// The bytes written to the database file since this was asked last: when a checkpoint has just written all there was.
    pub(super) fn written_since(&self) -> u64 {
        let now = self.file.written();
        now.saturating_sub(self.written.swap(now, SeqCst))
    }

    pub(super) fn wake(&self) {
        let _turn = self.turn.lock();
        self.due.notify_all();
    }

    /// Let time pass before a transaction takes the writer, where there is reason (see the module's note), at most until
    /// `deadline`. `stopping` ends the wait. Whether there is room for what the transaction will write; without any it would wait
    /// for the disk with the writer. For a caller **without** the writer.
    pub(super) fn make_way(
        &self,
        load: &Load,
        deadline: Option<Instant>,
        stopping: &dyn Fn() -> bool,
    ) -> bool {
        if !self.scheduled.load(SeqCst) {
            return true;
        }
        let begun = Instant::now();
        // What is charged from here on is for others to wait for, or this one could wait for ever.
        let turn = (*self.paid.lock()).max(begun + pause(self.used(load)));
        let end = deadline.map_or(begun + ROOM, |deadline| deadline.min(begun + ROOM));
        loop {
            let now = Instant::now();
            let full = self.used(load) >= 1000;
            if now >= end || !self.scheduled.load(SeqCst) || stopping() {
                return !full;
            }
            let left = if full { STEP } else { turn.saturating_duration_since(now) };
            if left.is_zero() {
                return true;
            }
            blocking(|| std::thread::sleep(left.min(STEP).min(end - now)));
        }
    }

    /// How near a commit is to waiting for the disk with the writer held, in thousandths of the way there: because the ring has
    /// no room for its frame, or the storage engine none for its pages.
    fn used(&self, load: &Load) -> u64 {
        // A segment can be used again only as a whole, so there may be no room once all but one are in use.
        let ring = load.log_use() * SEGMENTS as u64 / (SEGMENTS as u64 - 1);
        ring.max(self.held_use(load.changed(load.uncovered().dirty)))
    }

    /// How much is held in memory for the database file, or will be by the next checkpoint, which has `dirty` bytes to write
    /// by now, in thousandths of what may be. At the limit whatever makes the storage engine write waits, a read that finds
    /// no room in its cache too.
    pub(super) fn held_use(&self, dirty: u64) -> u64 {
        let backlog = self.file.backlog();
        dirty.max(backlog.held as u64) * 1000 / (backlog.limit as u64).max(1)
    }
}

/// What a writer waits when `thousandths` are in use: nothing until it is crowded, and then in proportion.
pub(super) fn pause(thousandths: u64) -> Duration {
    let over = thousandths.saturating_sub(CROWDED).min(1000 - CROWDED);
    STEP * over as u32 / (1000 - CROWDED) as u32
}

/// Says that the scheduler has ended, on an unwind too: nobody waits for a disk that is given nothing.
struct Scheduled<'a>(&'a Checkpoints);

impl Drop for Scheduled<'_> {
    fn drop(&mut self) {
        self.0.scheduled.store(false, SeqCst);
    }
}

impl Engine {
    /// Make checkpoints until the node is told to stop ([`Self::stop_walks`]), and then one more, of everything committed by
    /// then, while the requests in progress drain. The daemon runs this on a thread of its own. An engine that has none keeps
    /// its log until the ring is full.
    pub fn keep_checkpoints(&self) -> Result<()> {
        let checkpoints = self.log.checkpoints();
        checkpoints.scheduled.store(true, SeqCst);
        let _scheduled = Scheduled(checkpoints);
        let load = self.log.load();
        let (mut commits, mut quiet_since) = (load.now().commits, Instant::now());
        loop {
            let stopping = self.walks_stopping();
            let uncovered = load.uncovered();
            if load.now().commits != commits {
                (commits, quiet_since) = (load.now().commits, Instant::now());
            }
            let idle = quiet_since.elapsed() >= IDLE;
            if uncovered.commits > 0 && (stopping || idle || checkpoints.over(load, uncovered)) {
                self.checkpoint()?;
                quiet_since = Instant::now();
            }
            if stopping {
                return Ok(());
            }
            let mut turn = checkpoints.turn.lock();
            // Looked at again with the lock, under which every reason is told.
            if !self.walks_stopping() && !checkpoints.over(load, load.uncovered()) {
                checkpoints.due.wait_for(&mut turn, IDLE);
            }
        }
    }

    /// Have the disk take what was committed so far, before a transaction that is known to be a barrier takes the writer: it has
    /// to wait for all of that, and with the writer everybody would. What is committed meanwhile is little beside it. For a
    /// caller **without** the writer.
    pub(crate) fn make_way_for_a_barrier(&self) -> Result<()> {
        let file = self.log.checkpoints().file();
        let end = Instant::now() + ROOM;
        // The second one covers what was committed while the first was on its way, and is short.
        for _ in 0..2 {
            let ends = || self.walks_stopping() || self.storage_failed().is_some();
            while file.backlog().flushing && !ends() && Instant::now() < end {
                blocking(|| std::thread::sleep(STEP));
            }
            if self.log.load().uncovered().dirty >= LITTLE {
                self.checkpoint()?;
            }
        }
        Ok(())
    }

    /// Make a checkpoint, and let the log go up to it once it is durable. Whether one was made: not while there is one that is
    /// not durable yet.
    pub(crate) fn checkpoint(&self) -> Result<bool> {
        let Some(slot) = self.log.checkpoints().file().next_checkpoint() else { return Ok(false) };
        let mut hold = self.hold_for_durability();
        // Not a commit of the store's: it changes no row and takes no number, so one that a crash takes back leaves no gap
        // in the log. It writes the number again, because a commit that writes nothing is one that could be left out.
        let txn = Unlogged::new(blocking(|| self.db().begin_write())?);
        let lsn = {
            let mut meta = txn.open_table(META)?;
            let lsn = super::open::applied_in(&meta)?;
            meta.insert(META_WAL_APPLIED, lsn.to_be_bytes().as_slice())?;
            lsn
        };
        let covers = self.log.load().now();
        let dirty = self.log.load().uncovered().dirty;
        self.log.load().started(covers);
        let begun = Instant::now();
        hold.commits();
        if breaks(Broken::ReleasedFirst) {
            // As if the sync were still to come.
            self.log.covered(lsn, covers);
            return Ok(true);
        }
        let made = blocking(|| slot.commit(txn.into_inner(), (lsn, covers)))?;
        self.log.load().measured(dirty, self.log.checkpoints().written_since());
        drop(hold);
        let (lsn, covers) = blocking(|| made.wait())
            .map_err(|_| StorageError::Stopping(crate::StopReason::StorageFailed))?;
        self.log.load().paced(dirty, begun.elapsed());
        self.log.covered(lsn, covers);
        self.count_fsync();
        Ok(true)
    }

    /// Say in the database file, durably and with everything committed, that it needs no log: the store is closed after this.
    /// Nothing is written once the storage has failed, or by a thread that unwinds: then the next start applies the log.
    pub(crate) fn say_that_no_log_is_needed(&self) {
        if self.storage_failed().is_some() || std::thread::panicking() {
            return;
        }
        let marked = (|| -> Result<()> {
            let txn = Unlogged::new(self.db().begin_write()?);
            txn.open_table(META)?.remove(META_WAL_RUN)?;
            Ok(txn.commit()?)
        })();
        if let Err(error) = marked {
            tracing::warn!(%error, "the store is closed without its last checkpoint; the next start applies the commit log");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_writer_waits_only_near_the_limit_and_never_long() {
        assert_eq!(pause(0), Duration::ZERO);
        assert_eq!(pause(CROWDED), Duration::ZERO);
        assert!(pause(CROWDED + 10) > Duration::ZERO && pause(CROWDED + 10) < STEP / 10);
        assert_eq!(pause(1000), STEP);
        assert_eq!(pause(5000), STEP);
    }
}
