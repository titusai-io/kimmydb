//! What an operator is told of the commit log and its checkpoints (ADR-305, ADR-306): `/metrics` and the telemetry bridge
//! read it with [`Engine::commit_log_reading`]. Counters are since the engine was opened.

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

use super::commit::CommitLog;
use crate::engine::Engine;

/// Upper bounds of the append histogram, in microseconds: from a fast disk to one that seeks.
pub const LOG_APPEND_BUCKETS_US: [u64; 10] =
    [100, 250, 500, 1_000, 2_500, 5_000, 10_000, 50_000, 250_000, 1_000_000];

/// Upper bounds of the checkpoint histogram, in microseconds.
pub const CHECKPOINT_BUCKETS_US: [u64; 10] =
    [5_000, 10_000, 25_000, 50_000, 100_000, 250_000, 1_000_000, 5_000_000, 15_000_000, 60_000_000];

/// Why a write took time for the log or for a checkpoint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogWait {
    /// The disk was behind with what was committed, and a transaction let time pass before it took the writer.
    Crowded,
    /// An index drop or a large index build had the disk take what was committed so far, before it took the writer.
    Barrier,
    /// The commit found no room in the ring, or the database file has no space of its own on the disk, and the commit was made
    /// durable in the database file while the writer was held.
    NoRoom,
    /// As much was held in memory for the database file as may be, and a write to that file waited for the disk.
    Memory,
}

impl LogWait {
    pub const ALL: [Self; 4] = [Self::Crowded, Self::Barrier, Self::NoRoom, Self::Memory];
    pub const COUNT: usize = Self::ALL.len();

    pub fn label(self) -> &'static str {
        match self {
            Self::Crowded => "crowded",
            Self::Barrier => "barrier",
            Self::NoRoom => "no_room",
            Self::Memory => "memory",
        }
    }

    pub fn slot(self) -> usize {
        self as usize
    }
}

/// How often something was done and how long it took.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Timings {
    /// Of each bucket, **not** cumulative; what took longer than the last bound is only in `count`.
    pub buckets: [u64; 10],
    pub count: u64,
    pub sum_us: u64,
}

/// See [`Engine::commit_log_reading`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CommitLogReading {
    /// Bytes of the log that the database file does not have durably yet: what a start after a crash would read.
    pub uncovered_bytes: u64,
    pub size_bytes: u64,
    /// The appends that succeeded, by [`LOG_APPEND_BUCKETS_US`].
    pub appends: Timings,
    /// The checkpoints that became durable, from the start of their commit until then, by [`CHECKPOINT_BUCKETS_US`]. A commit
    /// that is durable in the database file by itself is none.
    pub checkpoints: Timings,
    pub checkpoint_failures: u64,
    /// In [`LogWait::ALL`] order.
    pub waited_us: [u64; LogWait::COUNT],
    /// The commits that only the log had when the engine was opened.
    pub applied_at_open: u64,
    /// Whether appends go past the page cache.
    pub direct: bool,
    /// Bytes held in memory for the database file.
    pub held_bytes: u64,
    /// Whether the disk had no room for all of the database file.
    pub blocks_missing: bool,
}

#[derive(Default)]
pub(super) struct Meters {
    pub(super) appends: Timer,
    pub(super) checkpoints: Timer,
    checkpoint_failures: AtomicU64,
    waited_us: [AtomicU64; LogWait::COUNT],
    applied_at_open: u64,
}

#[derive(Default)]
pub(super) struct Timer {
    buckets: [AtomicU64; 10],
    count: AtomicU64,
    sum_us: AtomicU64,
}

impl Timer {
    pub(super) fn add(&self, bounds: &[u64; 10], took: Duration) {
        let us = micros(took);
        if let Some(bucket) = bounds.iter().position(|upper| us <= *upper) {
            self.buckets[bucket].fetch_add(1, Relaxed);
        }
        self.sum_us.fetch_add(us, Relaxed);
        self.count.fetch_add(1, Relaxed);
    }

    fn read(&self) -> Timings {
        // A scrape never shows more in the buckets than it says there were.
        let buckets = self.buckets.each_ref().map(|bucket| bucket.load(Relaxed));
        let count = self.count.load(Relaxed).max(buckets.iter().sum());
        Timings { buckets, count, sum_us: self.sum_us.load(Relaxed) }
    }
}

impl Meters {
    pub(super) fn after_a_start_that_applied(commits: u64) -> Self {
        Self { applied_at_open: commits, ..Default::default() }
    }

    pub(super) fn waited(&self, why: LogWait, time: Duration) {
        self.waited_us[why.slot()].fetch_add(micros(time), Relaxed);
    }

    pub(super) fn checkpoint_failed(&self) {
        self.checkpoint_failures.fetch_add(1, Relaxed);
    }
}

fn micros(time: Duration) -> u64 {
    u64::try_from(time.as_micros()).unwrap_or(u64::MAX)
}

impl CommitLog {
    fn reading(&self) -> CommitLogReading {
        let (meters, load, file) = (self.meters(), self.load(), self.checkpoints().file());
        let mut waited_us = meters.waited_us.each_ref().map(|us| us.load(Relaxed));
        waited_us[LogWait::Memory.slot()] = micros(file.waited_for_memory());
        CommitLogReading {
            uncovered_bytes: load.not_durable(),
            size_bytes: load.capacity(),
            appends: meters.appends.read(),
            checkpoints: meters.checkpoints.read(),
            checkpoint_failures: meters.checkpoint_failures.load(Relaxed),
            waited_us,
            applied_at_open: meters.applied_at_open,
            direct: self.appends_directly(),
            held_bytes: file.backlog().held as u64,
            blocks_missing: file.blocks_are_missing(),
        }
    }
}

impl Engine {
    /// What the commit log and the checkpoints are doing. It waits for no append, no checkpoint and no writer.
    pub fn commit_log_reading(&self) -> CommitLogReading {
        self.log.reading()
    }

    /// How many bytes of the database file may be held in memory until a checkpoint is durable: what
    /// [`crate::OpenOptions::held_for_the_file`] asked for.
    pub fn may_hold_for_the_file(&self) -> usize {
        self.log.checkpoints().file().backlog().limit
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_time_is_counted_in_the_first_bucket_that_holds_it() {
        let timer = Timer::default();
        for us in [100, 101, 1_000_000, 1_000_001] {
            timer.add(&LOG_APPEND_BUCKETS_US, Duration::from_micros(us));
        }
        let read = timer.read();
        assert_eq!(read.buckets, [1, 1, 0, 0, 0, 0, 0, 0, 0, 1]);
        assert_eq!((read.count, read.sum_us), (4, 2_000_202), "one is over every bound");
    }

    #[test]
    fn the_bounds_rise_and_every_cause_has_its_own_slot_and_label() {
        for bounds in [LOG_APPEND_BUCKETS_US, CHECKPOINT_BUCKETS_US] {
            assert!(bounds.is_sorted_by(|a, b| a < b));
        }
        for (i, why) in LogWait::ALL.into_iter().enumerate() {
            assert_eq!(why.slot(), i);
            assert!(LogWait::ALL[..i].iter().all(|other| other.label() != why.label()));
        }
    }
}
