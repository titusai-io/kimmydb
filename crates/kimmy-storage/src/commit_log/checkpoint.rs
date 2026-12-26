//! Checkpoints (ADR-305): when one is made, who waits for one, and the last one.
//!
//! The database file gets what was committed since the last durable commit in one durable commit, and the log can then use
//! that part again. No client waits for one. While one is being made the log grows and the next one covers more; only near
//! the end of the ring, or of what is held in memory for the file, a writer lets a little time pass before it takes the
//! writer ([`Checkpoints::make_way`]). What has no client behind it waits earlier: what it changes would only be written
//! sooner than need be, in everybody's way.
//!
//! A ring that is full all the same is no error: a commit that finds no room is a durable commit of the database file.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

use super::hooks::{Broken, breaks};
use super::load::{Load, Sums};
use super::meters::{CHECKPOINT_BUCKETS_US, LogWait, Meters};
use crate::capture::Unlogged;
use crate::checkpoint_sync::OrderedFile;
use crate::engine::{Engine, WriterHolder, blocking};
use crate::error::{Result, StorageError};
use crate::tables::{META, META_WAL_APPLIED, META_WAL_RUN};

/// A checkpoint is made once this much of the log was written since the last one began: what a start after a crash reads is
/// then a small part of the ring.
const LOG_BYTES: u64 = 4 << 20;

/// Or this share of the ring, where that is less.
const LOG_SHARE: u64 = 8;

/// Or once it has about this much to write.
pub(super) const DIRTY_BYTES: u64 = 64 << 20;

/// And in any case once nothing was committed for this long.
pub(super) const IDLE: Duration = Duration::from_secs(5);

/// From this use of the ring, or of what may be held for the database file, writers let time pass, in thousandths.
const CROWDED: u64 = 750;

/// What a writer waits at most, where either is full.
const STEP: Duration = Duration::from_millis(50);

/// What a transaction with no client behind it waits at most for a checkpoint. It is made then all the same.
pub(super) const BACKGROUND: Duration = Duration::from_secs(10);

/// The checkpoints of an engine, beside its log.
pub(crate) struct Checkpoints {
    file: Arc<OrderedFile>,
    /// Whether a scheduler runs. Without one nobody waits, because nothing would come.
    scheduled: AtomicBool,
    turn: Mutex<()>,
    /// There is reason for a checkpoint, or to stop.
    due: Condvar,
    /// One has become durable.
    made: Condvar,
}

impl Checkpoints {
    pub(super) fn new(file: Arc<OrderedFile>) -> Self {
        Self {
            file,
            scheduled: AtomicBool::new(false),
            turn: Mutex::new(()),
            due: Condvar::new(),
            made: Condvar::new(),
        }
    }

    #[cfg(test)]
    pub(super) fn scheduled(&self) -> bool {
        self.scheduled.load(SeqCst)
    }

    pub(super) fn file(&self) -> &Arc<OrderedFile> {
        &self.file
    }

    /// Tell the scheduler, if there is reason.
    pub(super) fn after_a_commit(&self, load: &Load) {
        if self.scheduled.load(SeqCst) && over(load, load.uncovered()) {
            let _turn = self.turn.lock();
            self.due.notify_all();
        }
    }

    pub(super) fn after_one_is_durable(&self) {
        let _turn = self.turn.lock();
        self.made.notify_all();
    }

    pub(super) fn wake(&self) {
        let _turn = self.turn.lock();
        self.due.notify_all();
        self.made.notify_all();
    }

    /// Let time pass before a transaction of `holder` takes the writer, where there is reason (see the module's note).
    /// `stopping` ends a wait. For a caller **without** the writer.
    pub(super) fn make_way(
        &self,
        load: &Load,
        meters: &Meters,
        holder: WriterHolder,
        stopping: &dyn Fn() -> bool,
    ) {
        if !self.scheduled.load(SeqCst) {
            return;
        }
        if matches!(holder, WriterHolder::Drop | WriterHolder::Retention | WriterHolder::IndexBuild)
            && load.uncovered().dirty >= DIRTY_BYTES
        {
            let begun = Instant::now();
            let until = begun + BACKGROUND;
            blocking(|| {
                let mut turn = self.turn.lock();
                while load.uncovered().dirty >= DIRTY_BYTES
                    && self.scheduled.load(SeqCst)
                    && !stopping()
                {
                    if self.made.wait_until(&mut turn, until).timed_out() {
                        break;
                    }
                }
            });
            meters.waited(LogWait::Background, begun.elapsed());
        }
        let pause = pause(load.log_use().max(self.held_use(load.uncovered().dirty)));
        if !pause.is_zero() {
            blocking(|| std::thread::sleep(pause));
            meters.waited(LogWait::Crowded, pause);
        }
    }

    /// How much is held in memory for the database file, or will be by the next checkpoint, which has `dirty` bytes to write
    /// by now, in thousandths of what may be. At the limit whatever makes the storage engine write waits, a read that finds
    /// no room in its cache too.
    pub(super) fn held_use(&self, dirty: u64) -> u64 {
        let backlog = self.file.backlog();
        dirty.max(backlog.held as u64) * 1000 / (backlog.limit as u64).max(1)
    }
}

/// Whether what no checkpoint covers is reason for one.
fn over(load: &Load, uncovered: Sums) -> bool {
    uncovered.log >= LOG_BYTES.min(load.capacity() / LOG_SHARE) || uncovered.dirty >= DIRTY_BYTES
}

/// What a writer waits when `thousandths` are in use: nothing until it is crowded, and then in proportion.
pub(super) fn pause(thousandths: u64) -> Duration {
    let over = thousandths.saturating_sub(CROWDED).min(1000 - CROWDED);
    STEP * over as u32 / (1000 - CROWDED) as u32
}

/// Says that the scheduler has ended, on an unwind too, to whoever waits for it.
struct Scheduled<'a>(&'a Checkpoints);

impl Drop for Scheduled<'_> {
    fn drop(&mut self) {
        self.0.scheduled.store(false, SeqCst);
        self.0.wake();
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
            if uncovered.commits > 0 && (stopping || idle || over(load, uncovered)) {
                self.checkpoint()?;
                quiet_since = Instant::now();
            }
            if stopping {
                return Ok(());
            }
            let mut turn = checkpoints.turn.lock();
            // Looked at again with the lock, under which every reason is told.
            if !self.walks_stopping() && !over(load, load.uncovered()) {
                checkpoints.due.wait_for(&mut turn, IDLE);
            }
        }
    }

    /// Make a checkpoint, and let the log go up to it once it is durable. Whether one was made: not while there is one that is
    /// not durable yet.
    pub(crate) fn checkpoint(&self) -> Result<bool> {
        self.make_a_checkpoint().inspect_err(|_| self.log.meters().checkpoint_failed())
    }

    fn make_a_checkpoint(&self) -> Result<bool> {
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
        drop(hold);
        let (lsn, covers) = blocking(|| made.wait())
            .map_err(|_| StorageError::Stopping(crate::StopReason::StorageFailed))?;
        let took = begun.elapsed();
        self.log.load().paced(dirty, took);
        self.log.meters().checkpoints.add(&CHECKPOINT_BUCKETS_US, took);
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
