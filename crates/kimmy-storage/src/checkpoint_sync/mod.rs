//! The database file, with a sync that does not hold the writer (ADR-306).
//!
//! With a commit log in front of it, a durable commit of the database file is a checkpoint. No
//! client waits for one, and the log keeps what it holds until it is durable. But redb makes it
//! with the writer held, and its sync takes as long as the disk needs for everything that has
//! changed since the last one. [`OrderedFile`] takes that sync out of the hold: for a commit made
//! with [`CheckpointSlot::commit`], a sync hands what was written to a thread, the flusher, and
//! returns. Every other commit is made as before, and is durable when it returns.
//!
//! # The rule
//!
//! **The file on the disk goes through the states it would have gone through with a sync that
//! waits, in the same order, only later.** What is written, resized or synced after a sync that
//! has not finished is held in memory, in order, and reaches the file when its turn comes. A read
//! sees what is held. So a crash leaves a file that redb could have left by itself at an earlier
//! moment, and whatever redb promises of such a file holds.
//!
//! What a sync that has not finished costs is only that redb takes a commit for durable that is
//! not. redb does three things on the strength of that, and all three are calls to the file, which
//! come after the sync here too: it gives out the pages the commit before last was made of, it
//! overwrites that commit's slot in the header, and it cuts off the end of the file. The fourth is
//! done by whoever asked for the commit, and the type guards it: [`Checkpoint::wait`] gives back
//! what the checkpoint covers once it is durable, and nothing else does.
//!
//! # What redb asks of the file
//!
//! Read in the source of **redb 5.0.1**, for a store that one process opens and whose commits have
//! one phase and record no allocator state, as all of the engine's do. `tests::sequence_tests`
//! holds redb to it: if one of those tests fails after an upgrade, read this again against the new
//! source before changing it.
//!
//! - **The body of a transaction** writes nothing but pages the write buffer has no room for
//!   (`PagedCachedFile::write`), and a reader does the same with pages that a commit without a
//!   flush has left there (`PagedCachedFile::read`). They go to space that the last durable commit
//!   does not use.
//! - **Growth**, in a body or in a commit, is `set_len` and at once, on the same thread and with no
//!   write between them, `sync_data` (`TransactionalMemory::grow`). It is there for the headers that
//!   come later: one that names the new length, over a file that is shorter, could not be opened.
//!   Nothing else rests on it, so its place in the order is all that it needs, and it is put there
//!   like a write: see `State::growing`. An abort gives the space back with a `set_len` and no sync
//!   (`rollback_growth`).
//! - **A durable commit** (`WriteTransaction::durable_commit`, `TransactionalMemory::commit`) writes
//!   every page in the buffer, and the header among them, once and at offset 0, in no order that
//!   means anything. Then comes one `sync_data`. The header holds the new commit's slot and the one
//!   of the durable commit before it. If a crash keeps the header and loses a page, the checksums
//!   of the new commit do not add up, and redb opens the one before, none of whose pages were
//!   written to. That is why there can be one sync and not two, and it needs the commit before to
//!   be durable first: the one thing that a sync which only returned early would break.
//! - **Shrinking** is a `set_len` after that sync, with no sync of its own.
//! - **A commit without a flush** makes no call.
//! - **Opening and closing** sync what came before the header's mark of a clean stop and then the
//!   mark. The close makes a last commit of its own first, in two phases. No checkpoint is made
//!   there, so each of those syncs waits, and for what is held as well.
//!
//! # Blocks
//!
//! **A commit that was acknowledged from the log must find room in the file later.** So the blocks
//! are allocated when the file grows, at once even where the new length has to wait for its turn,
//! and those that an earlier build left out are allocated at the open. That changes no data. Where
//! the disk has no room for a whole step the file grows all the same, without blocks, as redb alone
//! would let it, so that the space which is left can be used. Until a later step or an open finds
//! room for everything, [`OrderedFile::fully_allocated`] says no, and the engine makes every commit
//! durable in the file before it acknowledges it: that one fails if the disk is full.
//!
//! # The flusher
//!
//! It takes one step at a time: the pages written up to a `set_len` or a sync, and then that call.
//! It writes the pages in the order they have in the file and sends them to the disk
//! [`Limits::pace`] at a time, so that the log's appends beside it wait for one such piece and not
//! for all of them. It needs neither the writer nor anything of redb's, so whoever holds those can
//! wait for it.
//!
//! **There is one checkpoint at a time.** On a disk that seeks, one takes seconds. Another begun
//! meanwhile would wait behind it in memory, and write once more the pages that both changed. So
//! [`OrderedFile::next_checkpoint`] refuses, without waiting, until the one before is durable, and
//! the caller lets the log grow. What later transactions write meanwhile is held in memory, and
//! [`OrderedFile::backlog`] says how much that is, for the caller to slow them down before the limit
//! stops them.
//!
//! **An error stops the process** ([ADR-188], [`StorageHealth`]). The flusher records the first one
//! and makes no further call. The system reports a failed write once and may answer the next sync
//! with success, so a second try would be a lie. Until the process is gone, every call and everyone
//! who waits is answered with that error.
//!
//! [ADR-188]: ../../../../docs/decisions.md

mod file;
mod pages;
#[cfg(test)]
mod tests;

use std::collections::VecDeque;
use std::io;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed, Ordering::SeqCst};
use std::thread::{JoinHandle, ThreadId};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex, MutexGuard};
use redb::BackendError;

pub(crate) use self::file::{Blocks, Disk, RealFile};
use self::pages::Pages;
use crate::health::{StorageFailure, StorageHealth};

/// The sizes the flusher works to.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Limits {
    /// How many bytes are held in memory before the next write waits for the flusher. One write
    /// can pass it. A read can be what writes: redb makes room in its
    /// cache that way.
    pub held: usize,
    /// How many bytes are sent to the disk at once.
    pub pace: usize,
}

/// A checkpoint of 4 MiB of log was up to 144 MiB of pages (ADR-306), and the pages of later
/// transactions are held beside it. An append to the log can have to wait for one piece. A small member holds
/// less (ADR-334, [`crate::OpenOptions::held_for_the_file`]).
pub(crate) const LIMITS: Limits = Limits { held: 256 << 20, pace: 1 << 20 };

/// What the file has not been given yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Backlog {
    /// A checkpoint is not durable yet, and there can be no other.
    pub flushing: bool,
    /// The bytes held in memory. Those of a checkpoint are included until it is durable, but for
    /// what a large one has written before its commit ended.
    pub held: usize,
    /// Where the next write waits.
    pub limit: usize,
}

/// What the flusher wrote lately and how long the disk took for it. What was longer ago counts less.
#[derive(Debug, Default)]
struct Pace {
    bytes: u64,
    micros: u64,
}

impl Pace {
    fn add(&mut self, bytes: usize, took: Duration) {
        self.bytes = self.bytes * 7 / 8 + bytes as u64;
        self.micros = self.micros * 7 / 8 + took.as_micros() as u64;
    }
}

/// Into how many parts what may be held is divided when it is written with no checkpoint to come of
/// it: enough to be written in the file's order, and few enough that a read looks through them all.
const PARTS: usize = 8;

/// The name of the flusher's thread.
const FLUSHER: &str = "checkpoint-flush";

/// The database file, whose calls take effect in the order in which they were made.
#[derive(Debug)]
pub(crate) struct OrderedFile {
    disk: Box<dyn Disk>,
    health: Arc<StorageHealth>,
    limits: Limits,
    /// What is known of the file's blocks; nothing before the first time it grows and before
    /// [`Self::allocate_holes`]. Whoever allocates some or makes the file shorter holds this, so
    /// that neither undoes what the other does. It is taken before `state`.
    blocks: Mutex<Option<Blocks>>,
    state: Mutex<State>,
    /// Anything in `state` that somebody may wait for has changed.
    changed: Condvar,
    /// Whether [`Self::blocks`] says that some are missing, for who must not wait for that lock.
    blocks_missing: AtomicBool,
    /// How long writes have waited because as much was held as may be, in microseconds.
    waited_us: AtomicU64,
    /// Whether there are steps, for a read that would find nothing in them.
    holding: AtomicBool,
    /// The bytes of all writes so far, whether they are in the file yet or not.
    written: AtomicU64,
    pace: Mutex<Pace>,
    #[cfg(test)]
    broken: Mutex<Option<tests::Broken>>,
}

#[derive(Debug, Default)]
struct State {
    /// What the file has not been given yet, in order. The first one may be on its way.
    steps: VecDeque<Step>,
    /// The bytes held in them.
    bytes: usize,
    /// Calls to the file that other threads are making themselves.
    direct: usize,
    /// The number of the last sync that was put in order, and of the last one that was finished.
    ordered: u64,
    durable: u64,
    checkpoint: Option<Committing>,
    /// The last sync of the last checkpoint.
    last_checkpoint: u64,
    slot_taken: bool,
    /// The thread that made the file longer and has made no other call since. Its next sync is
    /// that of the growth, which only has to keep its place, and not that of a commit: before
    /// that one it writes the header.
    growing: Option<ThreadId>,
    flusher: Option<JoinHandle<()>>,
    /// Whether the file was given anything that no sync has covered.
    unsynced: bool,
    closing: bool,
}

/// A checkpoint's commit in progress.
#[derive(Debug)]
struct Committing {
    thread: ThreadId,
    header_written: bool,
    /// The first sync after the header was last written, which is the one that makes it durable.
    durable_at: Option<u64>,
}

/// Pages to write, and what follows them. Without an `end` it is the last step, and still filling.
#[derive(Debug, Default)]
struct Step {
    pages: Arc<Pages>,
    end: Option<End>,
}

#[derive(Clone, Copy, Debug)]
enum End {
    Resized(u64),
    Synced(u64),
    /// Nothing: there was only no need to hold the pages any longer.
    Written,
}

/// What a sync that returned without an error has done.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Synced {
    /// Everything before it is durable.
    Durable,
    /// It is a checkpoint's or that of a growth, and has its place in the order. Nothing is
    /// durable yet.
    Ordered,
}

/// The right to make the next checkpoint. There is one, and it is given back when this is dropped.
#[must_use]
pub(crate) struct CheckpointSlot(Arc<OrderedFile>);

impl Drop for CheckpointSlot {
    fn drop(&mut self) {
        self.0.state.lock().slot_taken = false;
    }
}

impl std::fmt::Debug for CheckpointSlot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CheckpointSlot").finish_non_exhaustive()
    }
}

/// A checkpoint that was committed and may not be durable yet, and `T`, what it covers: the
/// position in the log up to which the log is no longer needed. There is no way to `T` but
/// [`Self::wait`].
#[must_use = "the log can let nothing go until this has been waited for"]
pub(crate) struct Checkpoint<T> {
    file: Arc<OrderedFile>,
    sync: u64,
    covers: T,
}

impl<T> Checkpoint<T> {
    /// Wait until the checkpoint is durable, and be given what it covers. An error means that it
    /// may never be, and that the process is about to stop. Whoever waits may hold the writer, but
    /// has no reason to.
    pub(crate) fn wait(self) -> Result<T, StorageFailure> {
        self.file.wait_for_sync(self.file.state.lock(), self.sync)?;
        Ok(self.covers)
    }
}

impl CheckpointSlot {
    /// Commit `txn` durably as a checkpoint that covers `covers`, without waiting for the disk.
    /// The caller holds the writer, and can let it go before it waits for the [`Checkpoint`].
    ///
    /// `txn` is a transaction of the database that has this file. If it is not, or if redb no
    /// longer writes its header and syncs it, that is an error of the storage: there is then no
    /// sync that says when the checkpoint is durable.
    pub(crate) fn commit<T>(
        self,
        mut txn: redb::WriteTransaction,
        covers: T,
    ) -> Result<Checkpoint<T>, redb::CommitError> {
        let failed = |e| redb::CommitError::Storage(redb::StorageError::Io(e));
        txn.set_durability(redb::Durability::Immediate)
            .expect("an immediate commit is always allowed");
        let file = &self.0;
        file.check().and_then(|()| file.begin_checkpoint()).map_err(failed)?;
        let committing = EndsCheckpoint(file);
        txn.commit()?;
        let sync = file.state.lock().checkpoint.as_ref().and_then(|c| c.durable_at);
        drop(committing);
        match sync {
            Some(sync) => Ok(Checkpoint { file: Arc::clone(file), sync, covers }),
            None => {
                let error = io::Error::other("a checkpoint was committed without a sync");
                file.health.record("sync_data", &error);
                Err(failed(error))
            }
        }
    }
}

impl State {
    fn flushing(&self) -> bool {
        self.durable < self.last_checkpoint
    }

    /// Whether a call has to be held rather than made.
    fn holds(&self) -> bool {
        self.checkpoint.is_some() || !self.steps.is_empty()
    }

    /// The step that is still filling.
    fn filling(&mut self) -> &mut Step {
        if self.steps.back().is_none_or(|step| step.end.is_some()) {
            self.steps.push_back(Step::default());
        }
        self.steps.back_mut().expect("there is one now")
    }

    /// The file's length after the steps, if one of them changes it.
    fn held_len(&self) -> Option<u64> {
        self.steps.iter().rev().find_map(|step| match step.end {
            Some(End::Resized(len)) => Some(len),
            _ => None,
        })
    }

    /// The longest the file becomes after the step that is on its way.
    fn longest_later(&self) -> u64 {
        let later = self.steps.iter().skip(1).filter_map(|step| match step.end {
            Some(End::Resized(len)) => Some(len),
            _ => None,
        });
        later.max().unwrap_or(0)
    }

    fn end_step(&mut self, end: End) {
        self.filling().end = Some(end);
    }

    /// Put a sync after everything there is.
    fn order_sync(&mut self) -> u64 {
        self.ordered += 1;
        self.end_step(End::Synced(self.ordered));
        self.ordered
    }

    /// The next step for the flusher. One that is still filling is taken as it is where nothing
    /// before it is left to wait for: its pages may be written at any time then. Only a checkpoint
    /// keeps them together for as long as there is room, to write them in the file's order.
    fn next_step(&mut self, limit: usize) -> Option<(Arc<Pages>, End)> {
        if self.direct > 0 {
            return None;
        }
        let take = self.checkpoint.is_none() || self.closing || self.bytes >= limit / 2;
        let step = self.steps.front_mut()?;
        if step.end.is_none() && take {
            step.end = Some(End::Written);
        }
        Some((Arc::clone(&step.pages), step.end?))
    }
}

impl OrderedFile {
    pub(crate) fn new(disk: impl Disk, health: Arc<StorageHealth>, limits: Limits) -> Arc<Self> {
        Arc::new(Self {
            disk: Box::new(disk),
            health,
            limits,
            blocks: Mutex::default(),
            state: Mutex::default(),
            changed: Condvar::new(),
            blocks_missing: AtomicBool::new(false),
            waited_us: AtomicU64::new(0),
            holding: AtomicBool::new(false),
            written: AtomicU64::new(0),
            pace: Mutex::default(),
            #[cfg(test)]
            broken: Mutex::default(),
        })
    }

    /// The right to make a checkpoint, or `None` while the one before is not durable or somebody
    /// else has it. It waits for nothing, and needs no writer to be held.
    pub(crate) fn next_checkpoint(self: &Arc<Self>) -> Option<CheckpointSlot> {
        let mut state = self.state.lock();
        if state.flushing() || state.slot_taken {
            return None;
        }
        state.slot_taken = true;
        Some(CheckpointSlot(Arc::clone(self)))
    }

    /// How far the file is behind. Cheap enough to ask for every transaction.
    pub(crate) fn backlog(&self) -> Backlog {
        let state = self.state.lock();
        Backlog { flushing: state.flushing(), held: state.bytes, limit: self.limits.held }
    }

    /// How many bytes were written since the file was opened, those included that are still held.
    pub(crate) fn written(&self) -> u64 {
        self.written.load(Relaxed)
    }

    /// What the disk takes to be given `bytes` of changed pages, going by what the flusher saw lately.
    /// Nothing before it has written any.
    pub(crate) fn time_for(&self, bytes: u64) -> Duration {
        let pace = self.pace.lock();
        let micros = u128::from(bytes) * u128::from(pace.micros) / u128::from(pace.bytes.max(1));
        Duration::from_micros(u64::try_from(micros).unwrap_or(u64::MAX))
    }

    /// Whether the file has blocks for all of its length, so that a write to it cannot fail for
    /// want of space. While it has not, a commit must be durable in the file before it is
    /// acknowledged. To be asked before each commit, after the last write: the file grows in the
    /// transaction. It can grow in the commit itself too, and what that says counts for the next.
    ///
    /// Where [`Self::can_allocate`] says no, nothing will make this true.
    pub(crate) fn fully_allocated(&self) -> bool {
        *self.blocks.lock() == Some(Blocks::All)
    }

    /// Whether the disk had no room for all of the file when that was last tried. It waits for nothing.
    pub(crate) fn blocks_are_missing(&self) -> bool {
        self.blocks_missing.load(SeqCst)
    }

    /// How long writes to the file have waited, all together, at the limit of what is held.
    pub(crate) fn waited_for_memory(&self) -> Duration {
        Duration::from_micros(self.waited_us.load(SeqCst))
    }

    /// As if a write had waited this long for room in memory.
    #[cfg(test)]
    pub(crate) fn pretend_a_wait_for_memory(&self, time: Duration) {
        self.waited_us.fetch_add(time.as_micros() as u64, SeqCst);
    }

    /// Whether the filesystem has a call to allocate blocks. Where it has none, nobody can say
    /// whether there will be room.
    pub(crate) fn can_allocate(&self) -> bool {
        *self.blocks.lock() != Some(Blocks::CannotAllocate)
    }

    /// Allocate what the file has no blocks for: an earlier build and a restore let it grow
    /// without. For the open, when the store is known to be one this build may write to.
    pub(crate) fn allocate_holes(&self) -> io::Result<()> {
        let mut blocks = self.blocks.lock();
        self.allocate(&mut blocks, 0, self.disk.len()?)
    }

    /// Allocate the blocks from `from` to `to`, and all before them too if some may be missing.
    fn allocate(&self, blocks: &mut Option<Blocks>, from: u64, to: u64) -> io::Result<()> {
        let from = if *blocks == Some(Blocks::All) { from } else { 0 };
        let found = self.disk.allocate(from, to)?;
        if let Blocks::Missing { short } = found
            && !matches!(blocks, Some(Blocks::Missing { .. }))
        {
            tracing::warn!(
                missing_bytes = short,
                file_bytes = to,
                "the disk has no room for the whole database file; the file grows without its \
                 space being reserved, and a write fails when the disk is full"
            );
        }
        self.blocks_missing.store(matches!(found, Blocks::Missing { .. }), SeqCst);
        *blocks = Some(found);
        Ok(())
    }

    fn begin_checkpoint(self: &Arc<Self>) -> io::Result<()> {
        let mut state = self.state.lock();
        assert!(state.checkpoint.is_none(), "one writer makes one checkpoint at a time");
        if state.closing {
            return Err(io::Error::other("the database file is closed"));
        }
        if state.flusher.is_none() {
            let file = Arc::clone(self);
            let thread = std::thread::Builder::new().name(FLUSHER.into());
            // UNSUPERVISED: it ends with the file, which waits for it, and an error or a panic in
            // it goes through `StorageHealth`, which stops the process as any storage error does.
            state.flusher = Some(thread.spawn(move || file.flush())?);
        }
        state.checkpoint = Some(Committing {
            thread: std::thread::current().id(),
            header_written: false,
            durable_at: None,
        });
        Ok(())
    }

    /// An error once the storage has failed, for every call that is not made at once.
    fn check(&self) -> io::Result<()> {
        self.health.failed().map_or(Ok(()), |failure| Err(failed_before(failure)))
    }

    /// Make a call to the file itself, on this thread and with nothing locked. The flusher starts
    /// nothing while there is one.
    fn directly<T>(
        &self,
        mut state: MutexGuard<'_, State>,
        call: impl FnOnce(&dyn Disk) -> io::Result<T>,
    ) -> io::Result<T> {
        struct Done<'a>(&'a OrderedFile);
        impl Drop for Done<'_> {
            fn drop(&mut self) {
                let mut state = self.0.state.lock();
                state.direct -= 1;
                if state.direct == 0 && !state.steps.is_empty() {
                    self.0.changed.notify_all();
                }
            }
        }
        state.direct += 1;
        drop(state);
        let _done = Done(self);
        call(&*self.disk)
    }

    /// Something was put into the steps, or can be taken from them.
    fn held(&self, state: &State) {
        self.holding.store(!state.steps.is_empty(), SeqCst);
        self.changed.notify_all();
    }

    /// Wait for anything to change. A test's disk is told, whose syncs can take until then.
    fn wait_for_the_flusher(&self, state: &mut MutexGuard<'_, State>) {
        #[cfg(test)]
        self.disk.waited_for(true);
        self.changed.wait(state);
        #[cfg(test)]
        self.disk.waited_for(false);
    }

    fn wait_for_sync(
        &self,
        mut state: MutexGuard<'_, State>,
        sync: u64,
    ) -> Result<(), StorageFailure> {
        while state.durable < sync {
            // The flusher records an error before it takes the lock to wake whoever waits.
            if let Some(failure) = self.health.failed() {
                return Err(failure.clone());
            }
            self.wait_for_the_flusher(&mut state);
        }
        Ok(())
    }

    /// Sync, and say what that has done.
    pub(crate) fn sync(&self) -> io::Result<Synced> {
        let mut state = self.state.lock();
        let of_a_growth = state.growing.take() == Some(std::thread::current().id());
        // The flusher can be done with the length before this comes. The sync is still its own.
        let left_to_it = of_a_growth && state.unsynced && state.flusher.is_some() && !state.closing;
        if !self.holds(&state) && !left_to_it {
            state.unsynced = false;
            return self.directly(state, |disk| disk.sync()).map(|()| Synced::Durable);
        }
        self.check()?;
        let sync = state.order_sync();
        self.held(&state);
        if let Some(checkpoint) = &mut state.checkpoint
            && checkpoint.thread == std::thread::current().id()
        {
            if checkpoint.header_written && checkpoint.durable_at.is_none() {
                checkpoint.durable_at = Some(sync);
            }
            return Ok(Synced::Ordered);
        }
        if of_a_growth {
            return Ok(Synced::Ordered);
        }
        self.wait_for_sync(state, sync).map_err(|failure| failed_before(&failure))?;
        Ok(Synced::Durable)
    }

    fn holds(&self, state: &State) -> bool {
        #[cfg(test)]
        if self.is_broken(tests::Broken::Unordered) {
            return state.checkpoint.is_some();
        }
        state.holds()
    }

    /// The flusher's thread.
    fn flush(&self) {
        let flushed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.flush_steps()));
        match flushed {
            Ok(Ok(())) => {}
            Ok(Err((call, error))) => self.health.record(call, &error),
            Err(_) => {
                self.health
                    .record("sync_data", &io::Error::other("the checkpoint flusher panicked"));
            }
        }
        // With the lock taken in between, so that nobody has looked for a failure, found none, and
        // not begun to wait.
        drop(self.state.lock());
        self.changed.notify_all();
    }

    fn flush_steps(&self) -> Result<(), (&'static str, io::Error)> {
        let mut state = self.state.lock();
        loop {
            if self.health.failed().is_some() || (state.closing && state.steps.is_empty()) {
                return Ok(());
            }
            let Some((pages, end)) = state.next_step(self.limits.held) else {
                self.changed.wait(&mut state);
                continue;
            };
            drop(state);
            let unsent = self.write_paced(&pages)?;
            match end {
                End::Resized(len) => self.resize(len).map_err(|e| ("set_len", e))?,
                End::Synced(sync) => {
                    #[cfg(test)]
                    if self.is_broken(tests::Broken::SignalsEarly) {
                        self.state.lock().durable = sync;
                        self.changed.notify_all();
                    }
                    let begun = Instant::now();
                    self.disk.sync().map_err(|e| ("sync_data", e))?;
                    self.pace.lock().add(unsent, begun.elapsed());
                    self.state.lock().durable = sync;
                }
                End::Written => {}
            }
            state = self.state.lock();
            // While it holds anything nobody else writes to the file or syncs it.
            state.unsynced = !matches!(end, End::Synced(_));
            // What it held is in the file now, where a read finds it.
            let step = state.steps.pop_front();
            state.bytes -= pages.bytes();
            self.held(&state);
            MutexGuard::unlocked(&mut state, || drop((step, pages)));
        }
    }

    /// Give the file the length that is due. Making it shorter gives back every block past that,
    /// those included that were allocated for a growth which is still to come.
    fn resize(&self, len: u64) -> io::Result<()> {
        let mut blocks = self.blocks.lock();
        let shrinks = len < self.disk.len()?;
        self.disk.set_len(len)?;
        let later = self.state.lock().longest_later();
        if shrinks && later > len { self.allocate(&mut blocks, len, later) } else { Ok(()) }
    }

    /// Write `pages`, and send them to the disk a piece at a time. How many bytes were written last
    /// and not sent.
    fn write_paced(&self, pages: &Pages) -> Result<usize, (&'static str, io::Error)> {
        let pace = self.limits.pace.max(1);
        // Pages that lie side by side are written as one.
        let mut run: (u64, Vec<u8>) = (0, Vec::new());
        // What was written and not sent yet: the bytes, and where they lie.
        let mut unsent: (usize, Range<u64>) = (0, 0..0);
        let mut begun = Instant::now();
        let mut write = |run: &mut (u64, Vec<u8>), unsent: &mut (usize, Range<u64>)| {
            if run.1.is_empty() {
                return Ok(());
            }
            self.disk.write(run.0, &run.1).map_err(|e| ("write", e))?;
            if unsent.0 == 0 {
                unsent.1.start = run.0;
            }
            unsent.0 += run.1.len();
            unsent.1.end = run.0 + run.1.len() as u64;
            run.1.clear();
            if unsent.0 >= pace {
                let (bytes, range) = std::mem::take(unsent);
                self.disk
                    .write_out(range.start, range.end - range.start)
                    .map_err(|e| ("sync_data", e))?;
                self.pace.lock().add(bytes, begun.elapsed());
                begun = Instant::now();
            }
            Ok(())
        };
        for (at, page) in pages.iter() {
            for (i, piece) in page.chunks(pace).enumerate() {
                let at = at + (i * pace) as u64;
                if run.0 + run.1.len() as u64 != at || run.1.len() + piece.len() > pace {
                    write(&mut run, &mut unsent)?;
                    run.0 = at;
                }
                run.1.extend_from_slice(piece);
            }
        }
        write(&mut run, &mut unsent)?;
        Ok(unsent.0)
    }

    /// Give the file everything that is held and end the flusher. Every thread that uses the file
    /// is done with it.
    pub(crate) fn finish(&self) {
        let mut state = self.state.lock();
        state.closing = true;
        let flusher = state.flusher.take();
        self.changed.notify_all();
        drop(state);
        if let Some(flusher) = flusher {
            #[cfg(test)]
            self.disk.waited_for(true);
            // It catches its own panics.
            let _ = flusher.join();
        }
    }
}

/// The failure that ended the use of the file, as the error of a later call.
fn failed_before(failure: &StorageFailure) -> io::Error {
    let StorageFailure { call, kind, error } = failure;
    io::Error::new(*kind, format!("an earlier {call} failed: {error}"))
}

/// Ends a checkpoint's commit however it ends, a panic included. What it has put in order stays.
struct EndsCheckpoint<'a>(&'a OrderedFile);

impl Drop for EndsCheckpoint<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state.lock();
        state.checkpoint = None;
        state.last_checkpoint = state.ordered;
        self.0.held(&state);
    }
}

/// Fill the parts of `gaps` that lie past `len` with zeros, and leave the rest. `base` is the place
/// in the file of the first byte of `out`.
fn zero_past(len: u64, gaps: &mut Vec<Range<u64>>, base: u64, out: &mut [u8]) {
    gaps.retain_mut(|gap| {
        let from = gap.start.max(len);
        if from < gap.end {
            out[(from - base) as usize..(gap.end - base) as usize].fill(0);
            gap.end = from;
        }
        !gap.is_empty()
    });
}

/// What is read this way is advice ([`crate::leaf_order`]), so an error of the disk is dropped, and
/// nothing is asked of the file cache for what is still held.
impl crate::leaf_order::Pages for OrderedFile {
    fn len(&self) -> Option<u64> {
        redb::StorageBackend::len(self).ok()
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Option<()> {
        redb::StorageBackend::read(self, offset, out).ok()
    }

    fn will_need(&self, offset: u64, len: u64) {
        self.disk.will_need(offset, len);
    }
}

impl redb::StorageBackend for OrderedFile {
    fn len(&self) -> Result<u64, BackendError> {
        let state = self.state.lock();
        match state.held_len() {
            Some(len) => {
                self.check()?;
                Ok(len)
            }
            None => Ok(self.disk.len()?),
        }
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
        #[cfg(test)]
        if self.is_broken(tests::Broken::ReadsMissWhatIsHeld) {
            return Ok(self.disk.read(offset, out)?);
        }
        if !self.holding.load(SeqCst) {
            return Ok(self.disk.read(offset, out)?);
        }
        let end = offset + out.len() as u64;
        let mut gaps = Vec::from([Range { start: offset, end }]);
        {
            let state = self.state.lock();
            self.check()?;
            let held_len = state.held_len();
            if held_len.is_some_and(|len| end > len) {
                return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
            }
            for step in state.steps.iter().rev() {
                // Whatever an earlier step or the file has past this length is cut off by it.
                if let Some(End::Resized(len)) = step.end {
                    zero_past(len, &mut gaps, offset, out);
                }
                let mut missing = Vec::new();
                for gap in gaps {
                    step.pages.copy_to(gap, offset, out, &mut missing);
                }
                gaps = missing;
                if gaps.is_empty() {
                    return Ok(());
                }
            }
            // The file is still shorter than it will be.
            if held_len.is_some() {
                zero_past(self.disk.len()?, &mut gaps, offset, out);
            }
        }
        for gap in gaps {
            let part = (gap.start - offset) as usize..(gap.end - offset) as usize;
            self.disk.read(gap.start, &mut out[part])?;
        }
        Ok(())
    }

    /// The blocks are allocated here and now, and only the length waits for its turn. That can
    /// still happen when the flusher has just met an error. It makes nothing durable and asks the
    /// disk for no error, so it hides none, and the next call here is answered with it.
    fn set_len(&self, len: u64) -> Result<(), BackendError> {
        let mut blocks = self.blocks.lock();
        let mut state = self.state.lock();
        let now = match state.held_len() {
            Some(len) => len,
            None => self.disk.len()?,
        };
        // The sync of a growth is the flusher's too where it has more to do than that: whoever makes
        // the file longer holds redb's writer, and the pages written before it can be many.
        let holds = self.holds(&state)
            || (len > now && state.unsynced && state.flusher.is_some() && !state.closing);
        if holds {
            self.check()?;
        }
        if holds {
            state.end_step(End::Resized(len));
            state.growing = (len > now).then(|| std::thread::current().id());
            self.held(&state);
            drop(state);
            if len > now {
                self.allocate(&mut blocks, now, len)?;
            }
            return Ok(());
        }
        // The file has another length than the growth gave it: the next sync is not the growth's.
        state.growing = None;
        Ok(self.directly(state, |disk| {
            if len > now {
                self.allocate(&mut blocks, now, len)?;
            }
            disk.set_len(len)
        })?)
    }

    fn sync_data(&self) -> Result<(), BackendError> {
        Ok(self.sync().map(|_| ())?)
    }

    fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
        let mut state = self.state.lock();
        if state.growing == Some(std::thread::current().id()) {
            state.growing = None;
        }
        self.written.fetch_add(data.len() as u64, Relaxed);
        // Nothing the flusher needs is held by whoever waits here, and it gets to every step.
        while state.bytes >= self.limits.held && self.holds(&state) {
            self.check()?;
            let begun = Instant::now();
            self.wait_for_the_flusher(&mut state);
            self.waited_us.fetch_add(begun.elapsed().as_micros() as u64, SeqCst);
        }
        if !self.holds(&state) {
            state.unsynced = true;
            return Ok(self.directly(state, |disk| disk.write(offset, data))?);
        }
        self.check()?;
        let before = state.bytes;
        let pages =
            Arc::get_mut(&mut state.filling().pages).expect("a step that fills is not shared");
        let bytes = pages.bytes();
        pages.put(offset, data);
        let pages_so_far = pages.bytes();
        let more = pages_so_far - bytes;
        state.bytes += more;
        // Pages that no checkpoint keeps together come back in parts, for whoever waits for room.
        if state.checkpoint.is_none() && pages_so_far >= self.limits.held / PARTS {
            state.end_step(End::Written);
        }
        self.holding.store(true, SeqCst);
        // The flusher waits for this much of a checkpoint, and for nothing else that a write does.
        let enough = self.limits.held / 2;
        if before < enough && state.bytes >= enough {
            self.changed.notify_all();
        }
        if offset == 0
            && let Some(checkpoint) = &mut state.checkpoint
        {
            checkpoint.header_written = true;
            checkpoint.durable_at = None;
        }
        Ok(())
    }

    fn close(&self) -> Result<(), BackendError> {
        self.finish();
        Ok(self.disk.close()?)
    }
}
