//! What has been committed since the last checkpoint: how much of the log it takes, and about how much the next checkpoint
//! has to write. Counted beside the log, whose own lock is held for the length of an append.

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

use crate::capture::Payload;

/// What a row is taken to change: a page of its own.
const PAGE: u64 = 4096;

const MIB: u64 = 1 << 20;

/// What a checkpoint has to have by the estimate to raise it: the pages that every one writes are few beside that.
const MEASURED: u64 = 8 * MIB;

/// Sums since the engine was opened, of the frames appended.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Sums {
    pub(super) commits: u64,
    /// Bytes of the log.
    pub(super) log: u64,
    /// An estimate of the bytes of the pages changed.
    pub(super) dirty: u64,
}

pub(crate) struct Load {
    appended: Cell,
    /// What of it the last checkpoint that was started covers, and what the last one that is durable does.
    started: Cell,
    covered: Cell,
    capacity: u64,
    /// What a MiB to write took the last checkpoints, in microseconds.
    pace: AtomicU64,
    /// The bytes of pages that the storage engine wrote for each 1000 of the estimate.
    changed: AtomicU64,
}

#[derive(Default)]
struct Cell {
    commits: AtomicU64,
    log: AtomicU64,
    dirty: AtomicU64,
}

impl Cell {
    fn get(&self) -> Sums {
        Sums {
            commits: self.commits.load(Relaxed),
            log: self.log.load(Relaxed),
            dirty: self.dirty.load(Relaxed),
        }
    }

    /// Sums only rise.
    fn raise(&self, to: Sums) {
        self.commits.fetch_max(to.commits, Relaxed);
        self.log.fetch_max(to.log, Relaxed);
        self.dirty.fetch_max(to.dirty, Relaxed);
    }
}

impl Sums {
    fn since(self, before: Self) -> Self {
        Self {
            commits: self.commits.saturating_sub(before.commits),
            log: self.log.saturating_sub(before.log),
            dirty: self.dirty.saturating_sub(before.dirty),
        }
    }
}

impl Load {
    pub(super) fn new(capacity: u64) -> Self {
        Self {
            appended: Default::default(),
            started: Default::default(),
            covered: Default::default(),
            capacity,
            pace: AtomicU64::new(0),
            changed: AtomicU64::new(1000),
        }
    }

    /// A commit was appended and has landed. The estimate of what it changed.
    pub(super) fn add(&self, payload: &Payload) -> u64 {
        let bytes = payload.bytes.len() as u64;
        self.appended.commits.fetch_add(1, Relaxed);
        self.appended.log.fetch_add(crate::wal::frame_bytes(bytes), Relaxed);
        // A row is stored twice at most, as an entry and as a document.
        let dirty = 2 * bytes + PAGE * u64::from(payload.items);
        self.appended.dirty.fetch_add(dirty, Relaxed);
        dirty
    }

    pub(crate) fn now(&self) -> Sums {
        self.appended.get()
    }

    /// A checkpoint of everything up to `sums` is being made.
    pub(super) fn started(&self, sums: Sums) {
        self.started.raise(sums);
    }

    /// Everything up to `sums` is durable in the database file.
    pub(super) fn covered(&self, sums: Sums) {
        self.started.raise(sums);
        self.covered.raise(sums);
    }

    /// A checkpoint that had `dirty` bytes to write took `took`.
    pub(super) fn paced(&self, dirty: u64, took: Duration) {
        let pace = took.as_micros() as u64 * MIB / dirty.max(MIB);
        let before = self.pace.load(Relaxed);
        self.pace.store(if before == 0 { pace } else { (3 * before + pace) / 4 }, Relaxed);
    }

    /// The storage engine wrote `written` bytes for commits whose estimate is `dirty`. More than was thought counts at once,
    /// and less a little at a time, but at every checkpoint: a purge changes a page for hundreds of rows, and the load after it
    /// one for each.
    pub(super) fn measured(&self, dirty: u64, written: u64) {
        let now = written.saturating_mul(1000) / dirty.max(1);
        let before = self.changed.load(Relaxed);
        if now < before {
            self.changed.store((3 * before + now) / 4, Relaxed);
        } else if dirty >= MEASURED {
            self.changed.store(now, Relaxed);
        }
    }

    /// The bytes of the pages changed, for an estimate of them.
    pub(super) fn changed(&self, dirty: u64) -> u64 {
        dirty.saturating_mul(self.changed.load(Relaxed)) / 1000
    }

    /// What the commits after `before` cost in checkpoints, at the pace of the last ones.
    pub(crate) fn cost_since(&self, before: Sums) -> Duration {
        let dirty = self.now().since(before).dirty;
        Duration::from_micros(dirty.saturating_mul(self.pace.load(Relaxed)) / MIB)
    }

    /// The bytes of the ring.
    pub(super) fn capacity(&self) -> u64 {
        self.capacity
    }

    /// What the last checkpoint that is durable covers.
    pub(super) fn durable(&self) -> Sums {
        self.covered.get()
    }

    /// What no checkpoint has begun to cover.
    pub(crate) fn uncovered(&self) -> Sums {
        self.now().since(self.started.get())
    }

    /// The bytes of the log that no durable checkpoint covers.
    pub(super) fn not_durable(&self) -> u64 {
        self.now().since(self.covered.get()).log
    }

    /// How much of the log cannot be used again yet, in thousandths of the ring.
    pub(crate) fn log_use(&self) -> u64 {
        self.not_durable() * 1000 / self.capacity.max(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_commit_is_charged_its_part_of_a_checkpoint() {
        let load = Load::new(64 << 20);
        let commit = Payload { bytes: vec![0; 510 << 10], items: 1 };
        let before = load.now();
        load.add(&commit);
        assert_eq!(
            load.cost_since(before),
            Duration::ZERO,
            "no checkpoint has said what one costs"
        );
        load.paced(64 << 20, Duration::from_millis(640));
        assert_eq!(load.cost_since(before), Duration::from_millis(10), "a MiB of 64");
        assert_eq!(load.cost_since(load.now()), Duration::ZERO);
        load.paced(16 << 20, Duration::from_millis(480));
        assert_eq!(load.cost_since(before), Duration::from_millis(15), "smoothed");
        load.paced(4 << 10, Duration::from_millis(15));
        assert_eq!(load.cost_since(before), Duration::from_millis(15), "a sync alone is no MiB");
    }
}
