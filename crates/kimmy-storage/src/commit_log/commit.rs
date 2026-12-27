//! How a transaction commits (ADR-305): it is appended to the log, durably, and only then committed to the database file
//! without a flush, where readers see it. One that has no frame, or finds no room for it, is a durable commit of the
//! database file instead, a **barrier**.

use std::sync::Arc;
use std::time::Instant;

use super::checkpoint::Checkpoints;
use super::hooks::{Broken, breaks};
use super::load::{Load, Sums};
use super::meters::{LOG_APPEND_BUCKETS_US, LogWait, Meters};
use super::open::applied_in;
use crate::capture::{Barrier, Captured, Payload, Txn};
use crate::checkpoint_sync::OrderedFile;
use crate::error::{Result, StorageError};
use crate::health::StorageHealth;
use crate::tables::{META, META_WAL_APPLIED};
use crate::wal::{Log, WalError, WriteMode};

/// The commit log of an engine. [`Self::commit`] is for whoever holds the writer.
pub(crate) struct CommitLog {
    log: Log,
    health: Arc<StorageHealth>,
    load: Load,
    checkpoints: Checkpoints,
    meters: Meters,
}

/// The number of the commit that `txn` is about to be, written in it: every transaction of a store that is served counts
/// itself, a barrier too, or a frame after it would be taken for one the database file has.
pub(crate) fn number(txn: &Txn) -> Result<u64> {
    let mut meta = txn.open_table(META)?;
    let lsn = applied_in(&meta)? + 1;
    meta.insert(META_WAL_APPLIED, lsn.to_be_bytes().as_slice())?;
    Ok(lsn)
}

impl CommitLog {
    /// The log of the store whose database file is `file`. The start applied `applied` commits that only the log had.
    pub(crate) fn new(
        log: Log,
        file: Arc<OrderedFile>,
        health: Arc<StorageHealth>,
        applied: usize,
    ) -> Self {
        let load = Load::new(log.state().capacity);
        tracing::info!(
            appends = %log.mode(),
            size_bytes = load.capacity(),
            "the commit log is ready"
        );
        let meters = Meters::after_a_start_that_applied(applied as u64);
        Self { log, health, load, checkpoints: Checkpoints::new(file), meters }
    }

    /// Commit `txn`, whose number is `lsn` and whose rows are `captured`. It is durable when this returns, and no reader has
    /// seen it before it was. A transaction that recorded nothing of itself is a barrier.
    ///
    /// An error says that nothing was committed, or is [`StorageError::OutcomeUnknown`]. Once an append has begun there is
    /// no other: the storage has failed then, and the process stops (ADR-188), because the log can hold a commit that the
    /// database file never gets.
    pub(crate) fn commit(&self, mut txn: Txn, lsn: u64, captured: Option<Captured>) -> Result<()> {
        // Where the disk had no room for all of the database file's blocks, a commit is durable in that file before it is
        // acknowledged, or fails there.
        let Some(Captured::Frame(payload)) = captured else {
            return self.commit_durably(txn, lsn);
        };
        if self.room_is_kept() {
            // Before the append: there is nothing to go wrong between it and the commit.
            txn.set_durability(redb::Durability::None).map_err(|e| {
                StorageError::Transaction(format!("a commit without a flush is refused: {e}"))
            })?;
            if breaks(Broken::ShownFirst) {
                self.land(txn, lsn, &payload)?;
                return Ok(self.append(lsn, &payload)?);
            }
            match self.append(lsn, &payload) {
                Ok(()) => return self.land(txn, lsn, &payload),
                // Nothing was written, and the writer that a checkpoint needs is held here: this commit is one.
                Err(e @ (WalError::Full | WalError::TooLarge { .. })) => {
                    tracing::debug!(lsn, cause = ?Barrier::NoRoom, "a commit has no frame");
                    if !matches!(e, WalError::Full) {
                        return self.commit_durably(txn, lsn);
                    }
                }
                Err(e) => return Err(e.into()),
            }
        }
        let begun = Instant::now();
        let committed = self.commit_durably(txn, lsn);
        self.meters.waited(LogWait::NoRoom, begun.elapsed());
        committed
    }

    /// Whether a commit without a flush has its room in the database file. A filesystem that has no way to say so is taken at
    /// its word: nothing would ever change it.
    fn room_is_kept(&self) -> bool {
        let file = self.checkpoints.file();
        file.fully_allocated() || !file.can_allocate()
    }

    fn append(&self, lsn: u64, payload: &Payload) -> std::result::Result<(), WalError> {
        #[cfg(test)]
        {
            crate::hold_meter::test_hooks::backend_call(crate::hold_meter::Io::Sync);
            super::in_a_test::watch(|watch| watch.appending());
        }
        let begun = Instant::now();
        let appended =
            crate::hold_meter::io(crate::hold_meter::Io::Sync, payload.bytes.len(), || {
                self.log.append(lsn, payload.items, &payload.bytes)
            });
        if appended.is_ok() {
            self.meters.appends.add(&LOG_APPEND_BUCKETS_US, begun.elapsed());
        }
        appended
    }

    /// Commit to the database file what the log has.
    fn land(&self, txn: Txn, lsn: u64, payload: &Payload) -> Result<()> {
        let appended = Appended(&self.health);
        #[cfg(test)]
        let landed = super::in_a_test::land(txn);
        #[cfg(not(test))]
        let landed = txn.commit();
        if let Err(e) = landed {
            appended.failed(&e.to_string());
            return Err(StorageError::OutcomeUnknown(format!(
                "the commit is in the commit log and could not be made in the database file: {e}"
            )));
        }
        appended.landed();
        visible(lsn);
        let dirty = self.load.add(payload);
        self.checkpoints.after_a_commit(&self.load, dirty);
        Ok(())
    }

    fn commit_durably(&self, mut txn: Txn, lsn: u64) -> Result<()> {
        // A commit that failed can be in the log under this very number. This one would take its place.
        self.log.expects(lsn)?;
        if breaks(Broken::BarrierWithoutItsNumber) {
            txn.open_table(META)?.insert(META_WAL_APPLIED, (lsn - 1).to_be_bytes().as_slice())?;
        }
        txn.set_durability(redb::Durability::Immediate)
            .expect("a durable commit is always allowed");
        self.health.begin_commit();
        let committed = txn.commit();
        let synced = self.health.synced();
        // Cleared again once read, so the flag is only ever this commit's.
        self.health.begin_commit();
        if let Err(e) = committed {
            return Err(match synced {
                true => StorageError::OutcomeUnknown(e.to_string()),
                false => e.into(),
            });
        }
        if !breaks(Broken::BarrierWithoutItsNumber) {
            self.log.barrier(lsn)?;
        }
        visible(lsn);
        self.load.covered(self.load.now());
        self.checkpoints.written_since();
        Ok(())
    }

    /// A checkpoint that holds every commit up to `lsn` is durable: the log up to there can be used again.
    pub(super) fn covered(&self, lsn: u64, sums: Sums) {
        self.log.release(lsn);
        self.load.covered(sums);
    }

    /// Append a frame that says of itself what it is told to.
    #[cfg(test)]
    pub(super) fn append_as_told(&self, lsn: u64, items: u32, bytes: &[u8]) {
        self.log.append(lsn, items, bytes).unwrap();
    }

    pub(crate) fn load(&self) -> &Load {
        &self.load
    }

    pub(super) fn meters(&self) -> &Meters {
        &self.meters
    }

    /// Whether appends go past the page cache.
    pub(super) fn appends_directly(&self) -> bool {
        self.log.mode() == WriteMode::Direct
    }

    pub(crate) fn checkpoints(&self) -> &Checkpoints {
        &self.checkpoints
    }

    /// See [`Checkpoints::make_way`].
    pub(crate) fn make_way(&self, deadline: Option<Instant>, stopping: &dyn Fn() -> bool) -> bool {
        self.checkpoints.make_way(&self.load, &self.meters, deadline, stopping)
    }

    /// See [`Checkpoints::make_way_for_a_barrier`].
    pub(crate) fn make_way_for_a_barrier(&self, end: Option<Instant>, stopping: &dyn Fn() -> bool) {
        self.checkpoints.make_way_for_a_barrier(&self.load, &self.meters, end, stopping);
    }

    /// The bytes written to the database file so far, for [`Self::aborted`].
    pub(crate) fn written(&self) -> u64 {
        self.checkpoints.file().written()
    }

    /// See [`Checkpoints::aborted`].
    pub(crate) fn aborted(&self, before: u64) {
        self.checkpoints.aborted(before);
    }

    /// The node has been told to stop.
    pub(crate) fn wake(&self) {
        self.checkpoints.wake();
    }
}

/// A reader can see the commit `lsn` from here on.
fn visible(_lsn: u64) {
    #[cfg(test)]
    super::in_a_test::watch(|watch| watch.visible(_lsn));
}

/// A commit that the log has and the database file does not. Let go of without [`Self::landed`], an unwind included, it is
/// the storage's failure: a next commit would have its number.
struct Appended<'a>(&'a StorageHealth);

impl Appended<'_> {
    fn landed(self) {
        std::mem::forget(self);
    }

    fn failed(self, why: &str) {
        self.0.record("commit", &std::io::Error::other(why.to_string()));
        std::mem::forget(self);
    }
}

impl Drop for Appended<'_> {
    fn drop(&mut self) {
        self.0.record("commit", &std::io::Error::other("the commit was given up after its append"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_commit_given_up_after_its_append_is_a_failure_of_the_storage() {
        let health = StorageHealth::default();
        Appended(&health).landed();
        assert!(health.failed().is_none(), "one that landed is none");
        let given_up = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _appended = Appended(&health);
            panic!("between the append and the commit");
        }));
        assert!(given_up.is_err());
        assert_eq!(health.failed().expect("the storage has failed").call, "commit");
    }
}
