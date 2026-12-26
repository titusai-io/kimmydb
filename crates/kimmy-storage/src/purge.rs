//! The drop purger: what a collection drop held is removed here, after the
//! drop has answered (ADR-189).
//!
//! A drop is its burial ([`Engine::bury_collection`]): one short transaction
//! removes the definition, records the tombstone and mints the entry, and from
//! that commit the collection is gone to every reader and every peer
//! (ADR-158). What it held is left under an id nothing resolves, and this
//! module removes it, a chunk per commit, on one supervised task. Before, the
//! drop's caller removed it: an HTTP `DELETE` answered only when the last row
//! went, and a replicated drop ran the whole removal inside the replication
//! round, so a member pulled nothing, for any database, for as long as it took
//! — about 120 s for 400,000 documents.
//!
//! **Nothing else removes those rows while the node runs.** A creation of the
//! same name used to finish the removal itself, which only moved the wait to
//! the creation; it is refused while rows remain
//! ([`crate::StorageError::CollectionPurging`]) and asks for this id to go next. The
//! retention pass used to finish an owed drop too, and could join one in
//! progress; it now asks this purger to look instead.
//!
//! **The queue is a hint, not a record.** The burial is durable before its ids
//! are handed over, so a crash anywhere leaves ADR-158's state — rows under an
//! id with no collection standing over it — which [`Engine::owed_purges`] finds
//! again: at the purger's start, every [`OWED_CHECK`], and whenever the
//! retention pass asks. The tombstone that marks such rows is not collected
//! while they remain (gc.rs), so the marker outlasts them.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, Instant};

use kimmy_core::CollectionId;
use redb::{ReadableDatabase, ReadableTable};
use tracing::{debug, info};

use crate::engine::Engine;
use crate::error::Result;
use crate::purge_order::InFileOrder;
use crate::tables;

/// How often the purger wakes with nothing handed to it: the idle turn that
/// counts as progress when nothing is owed (ADR-187).
pub const IDLE_TICK: Duration = Duration::from_secs(5);

/// How often the purger looks for owed rows it was not handed: a drop from
/// before a restart, or rows whose tombstone an older collector removed.
pub const OWED_CHECK: Duration = Duration::from_secs(60);

/// How often the purger reports at INFO on a purge it is running and has not finished, and at most how often it says
/// that its idle wait found a purge it began still owing rows.
pub const PURGE_REPORT: Duration = Duration::from_secs(60);

/// When the purger reports a hold at INFO: an id's instant further than this past this member's own deferral
/// (`server.request_timeout_secs`) ahead (an instant the register's burial wrote is at most the deferral ahead, so one
/// further is a hold the clock alone will not end soon; the carry's hold has no instant at all), or an id held back
/// for longer than this without a break, however near its instant is (a hold that a burial running again keeps moving
/// later).
pub const LONG_HOLD: Duration = Duration::from_secs(60);

/// Maximum per-id held-back INFO lines emitted in a single `report_held_back` pass before
/// collapsing the remainder into one summary INFO line.
pub const MAX_HELD_LINES_PER_REPORT: usize = 10;

/// What the purger knows of an id it holds back: since when it has, without a break, and when it last looked whether the
/// id owes rows to say so at INFO (the look and the line are each at most once per [`PURGE_REPORT`]).
#[derive(Clone, Copy)]
struct Held {
    since: Instant,
    last_look: Option<Instant>,
}

/// What the purger has done for one id since it first took it, for its INFO lines: kept from the first `purge_one`
/// of the id to the one that finishes it, across every segment a creation cut short.
#[derive(Default, Clone, Copy)]
struct Tally {
    first: Option<Instant>,
    last_report: Option<Instant>,
    last_owed_line: Option<Instant>,
    rows: usize,
    chunks: usize,
    entries: usize,
    jumped: usize,
    owed_idle_waits: usize,
    warm_us: u64,
    wait_us: u64,
    held_us: u64,
    /// Turns of the purger that found the id held back for its deferral.
    held_turns: usize,
    /// Time the id was held back, from one such turn to the next while the hold lasted (`report_held_back`).
    held_back_us: u64,
    /// The last turn that found the id held back, while the hold lasts.
    held_seen: Option<Instant>,
}

/// The INFO line of a purge that has ended, once per purge that removed rows, with its totals over every segment.
const FINISHED: &str = "removed what a dropped collection held";

impl Tally {
    /// `elapsed_ms` since the purger first took the id, then `warm_ms`, `wait_ms` and `held_ms`, and `between_ms`, what
    /// those three do not account for: waits between chunks and between segments, idle waits included, and the remake
    /// of a name created again while the purge ran.
    fn times_ms(&self) -> [u64; 5] {
        let elapsed_ms = self.first.map_or(0, |at| at.elapsed().as_millis() as u64);
        let (warm_ms, wait_ms, held_ms) =
            (self.warm_us / 1_000, self.wait_us / 1_000, self.held_us / 1_000);
        [
            elapsed_ms,
            warm_ms,
            wait_ms,
            held_ms,
            elapsed_ms.saturating_sub(warm_ms + wait_ms + held_ms),
        ]
    }
}

/// Queue plus the id currently being purged, guarded by one lock so `prioritise_purge` can tell
/// without a race whether a requested id is already active.
#[derive(Default)]
struct PurgeQueue {
    ids: VecDeque<CollectionId>,
    active: Option<CollectionId>,
}

/// Guard holding `PurgeQueue::active` for `id`; clears it on drop (including error or
/// cancellation) unless already cleared atomically under the queue lock.
struct ActivePurge<'a> {
    engine: &'a Engine,
    id: CollectionId,
}

impl Drop for ActivePurge<'_> {
    fn drop(&mut self) {
        self.engine.clear_active(self.id);
    }
}

/// RAII guard marking the drop purger as actively executing a chunk loop (`purge_one` or
/// `scan_one`). Clears the active state and notifies waiters on drop, including on error,
/// cancellation, or panic.
struct PurgeActiveGuard<'a> {
    engine: &'a Engine,
}

impl<'a> PurgeActiveGuard<'a> {
    fn enter(engine: &'a Engine) -> Self {
        engine.purges.active_purges.fetch_add(1, std::sync::atomic::Ordering::Release);
        Self { engine }
    }
}

impl Drop for PurgeActiveGuard<'_> {
    fn drop(&mut self) {
        if self.engine.purges.active_purges.fetch_sub(1, std::sync::atomic::Ordering::AcqRel) == 1 {
            self.engine.purges.purge_inactive.notify_waiters();
        }
    }
}

/// The purger's shared state, one per engine.
#[derive(Default)]
pub(crate) struct Purges {
    /// Ids to purge, in order, plus the currently active id. An id is in `ids` at most once.
    queue: parking_lot::Mutex<PurgeQueue>,
    /// Set when something moved another id to the front while an id is active, so the purger
    /// yields the active one at the next chunk boundary.
    jumped: std::sync::atomic::AtomicBool,
    /// Count of active drop-purger chunk loops (`purge_one` / `scan_one`). Lock-free so callers
    /// such as the replication wake loop can check for active purger writer contention without
    /// touching redb or locking the purge queue.
    active_purges: std::sync::atomic::AtomicUsize,
    /// Notified whenever `active_purges` drops back to zero.
    purge_inactive: tokio::sync::Notify,
    /// Optional test override for the blocked-chunk watchdog interval (defaults to [`PURGE_REPORT`]).
    #[cfg(test)]
    watchdog_interval: parking_lot::Mutex<Option<Duration>>,
    /// Count of blocked-chunk watchdog fires observed on this engine (for testing live async fires).
    #[cfg(test)]
    watchdog_fires: std::sync::atomic::AtomicU64,
    /// Optional test override for mid-turn held-back report cadence (defaults to [`PURGE_REPORT`]).
    #[cfg(test)]
    mid_turn_report_interval: parking_lot::Mutex<Option<Duration>>,
    /// What a test has instead of [`LARGE`](crate::purge_order::LARGE) and
    /// [`MOST`](crate::leaf_order::MOST).
    #[cfg(test)]
    pub(crate) planned_as: parking_lot::Mutex<Option<(usize, crate::leaf_order::Most)>>,
    /// Set when the retention pass asks for an owed check.
    pub(crate) owed_check_asked: std::sync::atomic::AtomicBool,
    wake: tokio::sync::Notify,
    counters: Arc<PurgeCounters>,
    /// When the purger last looked for owed rows. Here rather than in the
    /// purger's loop, so a restart by `Retry` after a failure does not look
    /// again at once and call that progress.
    last_owed_check: parking_lot::Mutex<Option<Instant>>,
    /// Where the chunks of the segment in progress spent their time, for the
    /// purger's DEBUG lines: the read ahead, the wait for the writer, and the
    /// hold. Microseconds, moved by `purge_step` and taken by `purge_one`.
    pub(crate) phases: ChunkPhases,
    /// Per id the purger has begun and not finished: what it did, for its INFO lines.
    tallies: parking_lot::Mutex<std::collections::HashMap<CollectionId, Tally>>,
    /// Per id the purger holds back for its deferral instant (`report_held_back`), forgotten at the first turn that does not.
    held: parking_lot::Mutex<std::collections::HashMap<CollectionId, Held>>,
    /// How many rows one chunk of the walk for late writes judges, when a test has set it: zero is the constant.
    scan_rows: std::sync::atomic::AtomicUsize,
    /// A test's hold on this engine's purge chunks.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) gate: PurgeGate,
    /// A test's hold inside a chunk, after it has taken the writer.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) holding_gate: PurgeGate,
}

/// Where a segment's chunks spent their time (`Purges::phases`), in microseconds.
#[derive(Default)]
pub(crate) struct ChunkPhases {
    warm_us: std::sync::atomic::AtomicU64,
    wait_us: std::sync::atomic::AtomicU64,
    held_us: std::sync::atomic::AtomicU64,
}

impl ChunkPhases {
    /// Add one chunk's read ahead, writer wait and hold.
    pub(crate) fn note(&self, warm: Duration, wait: Duration, held: Duration) {
        use std::sync::atomic::Ordering::Relaxed;
        self.warm_us.fetch_add(warm.as_micros() as u64, Relaxed);
        self.wait_us.fetch_add(wait.as_micros() as u64, Relaxed);
        self.held_us.fetch_add(held.as_micros() as u64, Relaxed);
    }

    /// The totals since the last take, in microseconds, and zero them.
    fn take_us(&self) -> (u64, u64, u64) {
        use std::sync::atomic::Ordering::Relaxed;
        (
            self.warm_us.swap(0, Relaxed),
            self.wait_us.swap(0, Relaxed),
            self.held_us.swap(0, Relaxed),
        )
    }
}

/// What `/metrics` reads of the purger.
#[derive(Default)]
pub struct PurgeCounters {
    /// When the purger last made progress: a chunk committed, an owed check
    /// finished, or an idle turn with nothing queued and nothing owed.
    last_progress: parking_lot::Mutex<Option<Instant>>,
    /// Set while a purge chunk waits for the single writer, from just before
    /// `begin_write` until it returns: the wait alone, not the chunk's own
    /// work or its commit.
    at_writer: std::sync::atomic::AtomicBool,
    /// Set by a chunk that failed, cleared by the next that commits. While it
    /// is set nothing marks progress, and a wait for the writer does not hold
    /// the age either: retrying is not progress (ADR-187), and a purger failing
    /// every chunk must read as old.
    failing: std::sync::atomic::AtomicBool,
}

impl PurgeCounters {
    /// When the purger last made progress; `None` before it first did.
    ///
    /// **While it waits for the writer, now.** A purger queued behind another
    /// holder — an index build files a whole collection in one transaction,
    /// and replicated DDL waits with no budget — is not stuck, and an age that
    /// climbed through that wait would fire the alert on a healthy node. A
    /// writer that is never released is reported by the writer's own series
    /// (`kimmy_write_lock_wait_seconds`, `kimmy_write_lock_held_seconds`), not
    /// by this one. Only the wait: a chunk that has the writer and never
    /// commits reads old, as it should.
    pub fn last_progress(&self) -> Option<Instant> {
        if self.at_writer.load(std::sync::atomic::Ordering::Relaxed)
            && !self.failing.load(std::sync::atomic::Ordering::Relaxed)
        {
            return Some(Instant::now());
        }
        *self.last_progress.lock()
    }

    /// Seeded with `last_progress`, for another crate's metrics test:
    /// `last_progress` is private, with no public setter, so a test that
    /// wants `kimmy_task_progress_age_seconds{task="drop_purger"}` reading
    /// something other than the since-start fallback has no other way to
    /// seed one. Never compiled into a build that ships (`test-hooks` is
    /// off by default, and only a dev-dependency enables it).
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn for_test(last_progress: Option<Instant>) -> Self {
        Self { last_progress: parking_lot::Mutex::new(last_progress), ..Default::default() }
    }

    fn progressed(&self) {
        *self.last_progress.lock() = Some(Instant::now());
    }

    pub(crate) fn waiting_for_writer(&self, waiting: bool) {
        self.at_writer.store(waiting, std::sync::atomic::Ordering::Relaxed);
    }
}

impl Engine {
    /// The purger's counters, for `/metrics`.
    pub fn purge_counters(&self) -> Arc<PurgeCounters> {
        Arc::clone(&self.purges.counters)
    }

    /// Whether the drop purger is currently inside an active chunk loop (`purge_one` or
    /// `scan_one`).
    ///
    /// Lock-free and performs no storage I/O. Returns `false` when the purger is idle or only
    /// waiting on a `PURGE_NOT_BEFORE` deferral.
    pub fn is_purge_active(&self) -> bool {
        self.purges.active_purges.load(std::sync::atomic::Ordering::Acquire) > 0
    }

    /// Wait until [`Self::is_purge_active`] is `false`, without missing a concurrent transition.
    pub async fn wait_until_purge_inactive(&self) {
        loop {
            let notified = self.purges.purge_inactive.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if !self.is_purge_active() {
                return;
            }
            notified.await;
        }
    }

    /// Hand what a burial left to the purger, after the burial committed.
    pub(crate) fn hand_over_purges(&self, ids: &[CollectionId]) {
        {
            let mut queue = self.purges.queue.lock();
            for id in ids {
                if !queue.ids.contains(id) {
                    queue.ids.push_back(*id);
                }
            }
        }
        self.purges.wake.notify_one();
    }

    /// Move `id` to the front of the purge queue, adding it if it is absent.
    ///
    /// Called wherever a creation meets rows under the id it derives. Adding
    /// is the point as much as moving: rows whose tombstone an older collector
    /// removed are found by no owed check, and would block the name for good
    /// if only a queued id could be moved.
    ///
    /// If the purger is already actively purging `id`, this is a no-op: jumping
    /// a purge for the very id it is already removing only tears down and
    /// restarts the active segment on every create retry.
    pub fn prioritise_purge(&self, id: CollectionId) {
        let should_wake = {
            let mut queue = self.purges.queue.lock();
            if queue.active == Some(id) {
                false
            } else {
                queue.ids.retain(|queued| *queued != id);
                queue.ids.push_front(id);
                if queue.active.is_some() {
                    self.purges.jumped.store(true, std::sync::atomic::Ordering::Relaxed);
                }
                true
            }
        };
        if should_wake {
            self.purges.wake.notify_one();
        }
    }

    /// Ask the purger for an owed check. The retention pass calls this where
    /// it used to finish owed drops itself.
    pub fn ask_for_owed_check(&self) {
        self.purges.owed_check_asked.store(true, std::sync::atomic::Ordering::Relaxed);
        self.purges.wake.notify_one();
    }

    /// Whether a creation under `id` must wait for the purger: no collection
    /// stands under the id, and rows are filed under it.
    ///
    /// A collection standing under it is not a pending purge: its rows are its
    /// own, and a creation of that name is refused as a conflict.
    pub fn purge_pending(&self, id: CollectionId) -> Result<bool> {
        let txn = self.db().begin_read()?;
        let collections = txn.open_table(tables::COLLECTIONS)?;
        if crate::engine::collection_stands_under(&collections, id)? {
            return Ok(false);
        }
        drop(collections);
        drop(txn);
        Ok(!self.collection_range_is_empty(id)?)
    }

    /// The instant (this member's wall clock, ms) before which the purger leaves `id`'s rows alone, if that is still ahead: the
    /// register's burial recorded it (ADR-272, decision 5). `None` for a physical with no row, or whose instant has passed.
    pub(crate) fn purge_deferred_until(&self, id: CollectionId) -> Result<Option<u64>> {
        let txn = self.db().begin_read()?;
        let rows = txn.open_table(tables::PURGE_NOT_BEFORE)?;
        let until = rows.get(id.0)?.map(|row| row.value());
        Ok(until.filter(|until| *until > self.clock_bound_now_ms()))
    }

    /// Whether a walk of `id`'s stored rows for the writes a swap made late is owed (ADR-272, decision 8): a mark in the physical's
    /// late-from row, set when an event arrived that the oplog no longer holds every write of, and cleared by the walk's last chunk.
    /// It holds the physical's purge whatever the deferral says, which only holds a purge until an instant.
    pub(crate) fn scan_owed(&self, id: CollectionId) -> Result<bool> {
        let txn = self.db().begin_read()?;
        let rows = txn.open_table(tables::OUT_LATE_FROM)?;
        let owed =
            rows.get(id.0)?.map(|raw| crate::out_loss::walk_owed(raw.value())).transpose()?;
        Ok(owed.unwrap_or(false))
    }

    /// Walk `id`'s stored rows a chunk at a time until none is owed. Where a stop lands is between two chunks, with the cursor of the
    /// last one in the physical's row; the next run, this one's retry or the next start's, takes it from there.
    async fn scan_one(&self, id: CollectionId) -> Result<()> {
        let _purge_active = PurgeActiveGuard::enter(self);
        loop {
            self.mark_purge_progress();
            let rows = match self.purges.scan_rows.load(std::sync::atomic::Ordering::Relaxed) {
                0 => crate::out_loss::LATE_SCAN_CHUNK,
                rows => rows,
            };
            match crate::blocking(|| self.scan_chunk(id, rows)) {
                Ok(done) => {
                    self.purges.counters.failing.store(false, std::sync::atomic::Ordering::Relaxed);
                    self.purges.counters.progressed();
                    if done {
                        return Ok(());
                    }
                }
                Err(e) => {
                    self.purges.counters.failing.store(true, std::sync::atomic::Ordering::Relaxed);
                    let mut queue = self.purges.queue.lock();
                    if queue.active == Some(id) {
                        queue.active = None;
                    }
                    if !queue.ids.contains(&id) {
                        queue.ids.push_back(id);
                    }
                    return Err(e);
                }
            }
            tokio::task::yield_now().await;
        }
    }

    /// Every id a drop left rows under: a tombstone with no collection
    /// standing over it, and something still filed beneath. Found, not
    /// counted: two seeks per dropped id, one read transaction.
    pub fn owed_purges(&self) -> Result<Vec<CollectionId>> {
        let live: std::collections::HashSet<CollectionId> =
            self.all_collections()?.into_iter().map(|c| c.id).collect();
        let txn = self.db().begin_read()?;
        let mut dropped = crate::ended_marks::all_ended_ids(&txn)?;
        dropped.extend(crate::out_loss::all_late_from_physical_ids_read(&txn)?);
        let docs = txn.open_table(tables::DOCS)?;
        let indexes = txn.open_table(tables::INDEX_ENTRIES)?;
        let mut owed = Vec::new();
        for id in dropped {
            if live.contains(&id) {
                continue;
            }
            if docs.range(crate::engine::doc_range(id))?.next().is_some()
                || indexes.range(crate::engine::index_range(id))?.next().is_some()
            {
                owed.push(id);
            }
        }
        Ok(owed)
    }

    /// Run the drop purger until it fails; it never returns `Ok`.
    ///
    /// Driven by `kimmy_task::Retry::forever` under supervision in the daemon,
    /// and directly by tests. An error re-queues the id it was on, at the
    /// back, and is returned for the retry to count and back off; nothing
    /// about a failure is progress. Stopped by being dropped, which happens at
    /// an `await`: a chunk runs to its commit under `blocking`, so a stop
    /// lands between chunks, where the rows left are ADR-158's state.
    pub async fn run_drop_purger(self: Arc<Self>) -> Result<()> {
        loop {
            // Registered before the queue is read, so a hand-over between the
            // read and the wait still wakes it.
            let woken = self.purges.wake.notified();
            tokio::pin!(woken);
            woken.as_mut().enable();

            let asked =
                self.purges.owed_check_asked.swap(false, std::sync::atomic::Ordering::Relaxed);
            let mut owed_found = false;
            let due =
                self.purges.last_owed_check.lock().is_none_or(|at| at.elapsed() >= OWED_CHECK);
            if asked || due {
                let owed = crate::blocking(|| self.owed_purges())?;
                let mut queue = self.purges.queue.lock();
                for id in owed {
                    owed_found = true;
                    if queue.active != Some(id) && !queue.ids.contains(&id) {
                        info!(
                            collection = %id,
                            "a collection drop left rows behind; the drop purger is removing them"
                        );
                        queue.ids.push_back(id);
                    }
                }
                drop(queue);
                *self.purges.last_owed_check.lock() = Some(Instant::now());
                self.mark_purge_progress();
            }

            let mut purged_any = false;
            // The physicals the register buried that are still inside their deferral (decision 5): left for now, taken again at
            // their instant, and not counted as work the purger is failing at. Deduplicated by id so a refused create re-queuing
            // a held id during a turn never skews the idle-progress count.
            let mut held_back: Vec<(CollectionId, u64)> = Vec::new();
            let mut due: Option<u64> = None;
            let mut last_held_report = Instant::now();
            while let Some(active) = self.next_purge() {
                let id = active.id;
                // The walk of the rows a swap made late comes before the purge, deferral or none
                if crate::blocking(|| self.scan_owed(id))? {
                    self.scan_one(id).await?;
                }
                if let Some(until) = crate::blocking(|| self.purge_deferred_until(id))? {
                    drop(active);
                    match held_back.iter_mut().find(|(held, _)| *held == id) {
                        Some((_, earliest)) => *earliest = (*earliest).min(until),
                        None => held_back.push((id, until)),
                    }
                    due = Some(due.map_or(until, |earliest| earliest.min(until)));
                    continue;
                }
                purged_any = true;
                self.purge_one(id).await?;
                drop(active);
                // Report held-back ids on cadence between collections during long turns instead
                // of waiting for the entire queue to drain.
                if !held_back.is_empty()
                    && last_held_report.elapsed() >= self.mid_turn_report_interval()
                {
                    crate::blocking(|| self.report_held_back_pass(&held_back, true));
                    last_held_report = Instant::now();
                }
            }
            if !held_back.is_empty() {
                let mut queue = self.purges.queue.lock();
                for (id, _) in &held_back {
                    if !queue.ids.contains(id) {
                        queue.ids.push_back(*id);
                    }
                }
            }
            // A hold that will not end soon is said at INFO (`report_held_back`); nothing is read while none is held.
            if !held_back.is_empty() || !self.purges.held.lock().is_empty() {
                crate::blocking(|| self.report_held_back(&held_back));
            }

            // An idle turn is progress only when there is truly nothing to do; ids held back for their instant are not work.
            if !purged_any && !owed_found && self.purges.queue.lock().ids.len() == held_back.len() {
                self.mark_purge_progress();
            }
            let wait = match due {
                Some(until) => {
                    let ahead = until.saturating_sub(self.clock_bound_now_ms());
                    Duration::from_millis(ahead.clamp(50, IDLE_TICK.as_millis() as u64))
                }
                None => IDLE_TICK,
            };
            // What the idle wait leaves behind: an id still owed rows here is a purge the purger is not
            // running. Looked up only when the line is wanted (two seeks per dropped id).
            if tracing::enabled!(tracing::Level::DEBUG) {
                let queued = self.purges.queue.lock().ids.len();
                let owed = crate::blocking(|| self.owed_purges());
                debug!(
                    queued,
                    held_back = held_back.len(),
                    owed = owed.as_ref().map_or(-1, |owed| owed.len() as i64),
                    owed_ids = ?owed.ok(),
                    wait_ms = wait.as_millis() as u64,
                    "the drop purger waits"
                );
            }
            // A purge begun and not finished that the wait leaves owing rows is reported at INFO (`report_unfinished`).
            // Nothing is read while no purge is unfinished, which is the state at rest.
            if !self.purges.tallies.lock().is_empty() {
                let held: Vec<CollectionId> = held_back.iter().map(|(id, _)| *id).collect();
                crate::blocking(|| self.report_unfinished(&held));
            }
            let woke_by = tokio::select! {
                () = &mut woken => "notify",
                () = tokio::time::sleep(wait) => "tick",
            };
            debug!(woke_by, "the drop purger woke");
        }
    }

    /// Progress, unless the last chunk failed: nothing the purger does while
    /// it is failing counts until a chunk commits again.
    pub(crate) fn mark_purge_progress(&self) {
        if !self.purges.counters.failing.load(std::sync::atomic::Ordering::Relaxed) {
            self.purges.counters.progressed();
        }
    }

    fn next_purge(&self) -> Option<ActivePurge<'_>> {
        let mut queue = self.purges.queue.lock();
        self.purges.jumped.store(false, std::sync::atomic::Ordering::Relaxed);
        let id = queue.ids.pop_front()?;
        queue.active = Some(id);
        Some(ActivePurge { engine: self, id })
    }

    fn clear_active(&self, id: CollectionId) {
        let mut queue = self.purges.queue.lock();
        if queue.active == Some(id) {
            queue.active = None;
        }
    }

    fn watchdog_interval(&self) -> Duration {
        #[cfg(test)]
        if let Some(d) = *self.purges.watchdog_interval.lock() {
            return d;
        }
        PURGE_REPORT
    }

    fn mid_turn_report_interval(&self) -> Duration {
        #[cfg(test)]
        if let Some(d) = *self.purges.mid_turn_report_interval.lock() {
            return d;
        }
        PURGE_REPORT
    }

    /// Purge `id` a chunk at a time until its ranges are empty, a collection
    /// stands over it again, or another id is moved ahead of it.
    async fn purge_one(&self, id: CollectionId) -> Result<()> {
        let active = {
            let mut queue = self.purges.queue.lock();
            queue.active = Some(id);
            ActivePurge { engine: self, id }
        };
        let purge_active = PurgeActiveGuard::enter(self);

        let started = Instant::now();
        let mut removed = 0usize;
        let mut chunks = 0usize;
        let mut segment_us = (0u64, 0u64, 0u64);
        // A segment's phases start from zero: what an earlier segment left (one that failed) is not this one's.
        let _ = self.purges.phases.take_us();
        {
            let mut tallies = self.purges.tallies.lock();
            let tally = tallies.entry(id).or_default();
            let now = Instant::now();
            tally.first.get_or_insert(now);
            tally.last_report.get_or_insert(now);
            tally.entries += 1;
        }
        debug!(
            collection = %id,
            queued = self.purges.queue.lock().ids.len(),
            "the drop purger takes an id"
        );
        let mut order = InFileOrder::default();
        loop {
            // On entering the chunk, so a purger queued at the writer starts
            // from a fresh mark (the wait itself is held by `at_writer`).
            self.mark_purge_progress();
            let chunk_started = Instant::now();
            let watchdog_every = self.watchdog_interval();
            let counters = Arc::clone(&self.purges.counters);
            let (base_rows, base_chunks) = self
                .purges
                .tallies
                .lock()
                .get(&id)
                .map_or((removed, chunks), |t| (t.rows, t.chunks));
            #[cfg(test)]
            let fires = Arc::new(std::sync::atomic::AtomicU64::new(0));
            #[cfg(test)]
            let fires_task = Arc::clone(&fires);
            struct WatchdogGuard(tokio::task::JoinHandle<()>);
            impl Drop for WatchdogGuard {
                fn drop(&mut self) {
                    self.0.abort();
                }
            }
            // UNSUPERVISED: short-lived per-chunk logging watchdog, aborted on return or drop by
            // `WatchdogGuard`; it holds no engine reference and a panic must not stop the node.
            let _watchdog = WatchdogGuard(tokio::spawn(async move {
                let mut tick = tokio::time::interval_at(
                    tokio::time::Instant::now() + watchdog_every,
                    watchdog_every,
                );
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    tick.tick().await;
                    let waiting_for_writer =
                        counters.at_writer.load(std::sync::atomic::Ordering::Relaxed);
                    let elapsed_ms = chunk_started.elapsed().as_millis() as u64;
                    #[cfg(test)]
                    fires_task.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    Self::log_blocked_chunk(
                        id,
                        elapsed_ms,
                        waiting_for_writer,
                        base_rows,
                        base_chunks,
                    );
                }
            }));
            let chunk = crate::blocking(|| self.purge_step(id, &mut order));
            drop(_watchdog);
            #[cfg(test)]
            self.purges.watchdog_fires.fetch_add(
                fires.load(std::sync::atomic::Ordering::Relaxed),
                std::sync::atomic::Ordering::Relaxed,
            );
            let chunk = match chunk {
                Ok(chunk) => chunk,
                Err(e) => {
                    self.purges.counters.failing.store(true, std::sync::atomic::Ordering::Relaxed);
                    let mut queue = self.purges.queue.lock();
                    if queue.active == Some(id) {
                        queue.active = None;
                    }
                    if !queue.ids.contains(&id) {
                        queue.ids.push_back(id);
                    }
                    return Err(e);
                }
            };
            self.purges.counters.failing.store(false, std::sync::atomic::Ordering::Relaxed);
            self.purges.counters.progressed();
            removed += chunk.rows;
            chunks += 1;
            let (warm, wait, held) = self.purges.phases.take_us();
            segment_us = (segment_us.0 + warm, segment_us.1 + wait, segment_us.2 + held);
            self.tally_chunk(id, chunk.rows, (warm, wait, held));
            // The ranges are exhausted, or a collection stands under the id
            // again and the chunk's guard removed nothing.
            if chunk.last {
                break;
            }
            // Between chunks: where a stop lands, and where a creation that
            // is waiting on another id gets it next.
            tokio::task::yield_now().await;
            if self.purges.jumped.load(std::sync::atomic::Ordering::Relaxed) {
                let queued = {
                    let mut queue = self.purges.queue.lock();
                    if queue.active == Some(id) {
                        queue.active = None;
                    }
                    if !queue.ids.contains(&id) {
                        let at = queue.ids.len().min(1);
                        queue.ids.insert(at, id);
                    }
                    // For the DEBUG line only: no copy of the queue when it is off.
                    if tracing::enabled!(tracing::Level::DEBUG) {
                        queue.ids.iter().copied().collect::<Vec<_>>()
                    } else {
                        Vec::new()
                    }
                };
                Self::segment_line(id, started, removed, chunks, segment_us, "jumped", &queued);
                if let Some(tally) = self.purges.tallies.lock().get_mut(&id) {
                    tally.jumped += 1;
                }
                return Ok(());
            }
        }
        // Clear `active` immediately after the final chunk commits, before post-loop logging and
        // `purge_pending`, so a recreate + re-drop or `prioritise_purge` in that window is never
        // mistaken for the finished purge.
        drop(purge_active);
        drop(active);
        Self::segment_line(id, started, removed, chunks, segment_us, "done", &[]);
        // A short chunk is not always the end: one also comes back empty when a deferral has come to stand over the id
        // since it was taken. Rows still owed (or a look that failed) keep the tally, and `report_unfinished` says at the
        // next idle wait whether the purge has ended. One read, outside the writer.
        if !matches!(crate::blocking(|| self.purge_pending(id)), Ok(false)) {
            return Ok(());
        }
        // The one INFO line of a finished purge, with its totals over every segment. The tally is there: this segment
        // made or found it, and only this task removes it.
        let finished = self.purges.tallies.lock().remove(&id);
        if let Some(tally) = finished.filter(|tally| tally.rows > 0) {
            Self::tally_line(id, &tally, FINISHED);
        }
        Ok(())
    }

    fn log_blocked_chunk(
        id: CollectionId,
        chunk_elapsed_ms: u64,
        waiting_for_writer: bool,
        rows: usize,
        chunks: usize,
    ) {
        info!(
            collection = %id,
            chunk_elapsed_ms,
            waiting_for_writer,
            rows,
            chunks,
            "the drop purger is still waiting inside one chunk"
        );
    }

    /// The DEBUG line a segment of `purge_one` ends with: how it ended, and where its time went. `between_ms` is what the
    /// chunks do not account for: the deferral look, the yield between chunks and the task's wait to run again.
    fn segment_line(
        id: CollectionId,
        started: Instant,
        rows: usize,
        chunks: usize,
        (warm_us, wait_us, held_us): (u64, u64, u64),
        ended: &str,
        queued: &[CollectionId],
    ) {
        let (warm_ms, wait_ms, held_ms) = (warm_us / 1_000, wait_us / 1_000, held_us / 1_000);
        let elapsed_ms = started.elapsed().as_millis() as u64;
        debug!(
            collection = %id,
            ended,
            rows,
            chunks,
            elapsed_ms,
            warm_ms,
            wait_ms,
            held_ms,
            between_ms = elapsed_ms.saturating_sub(warm_ms + wait_ms + held_ms),
            queued = ?queued,
            "the drop purger left an id"
        );
    }

    /// Add one chunk to `id`'s tally, and report the purge at INFO if [`PURGE_REPORT`] has passed since it last did.
    fn tally_chunk(&self, id: CollectionId, rows: usize, (warm, wait, held): (u64, u64, u64)) {
        let mut tallies = self.purges.tallies.lock();
        let Some(tally) = tallies.get_mut(&id) else { return };
        tally.rows += rows;
        tally.chunks += 1;
        tally.warm_us += warm;
        tally.wait_us += wait;
        tally.held_us += held;
        if tally.last_report.is_some_and(|at| at.elapsed() >= PURGE_REPORT) {
            tally.last_report = Some(Instant::now());
            let tally = *tally;
            drop(tallies);
            Self::tally_line(id, &tally, "the drop purger is still removing an id");
        }
    }

    /// At the purger's idle wait, every purge it has begun and not finished: one that still owes rows is a purge it is
    /// not running, said at INFO at most once per [`PURGE_REPORT`] per id, with its totals and the count of such waits
    /// (and not as still removing: nothing is), and with `hold_state` (`none`, `deferred`, `indefinite`, or `unknown`)
    /// plus numeric `ahead_ms` when deferred (one read when the line is due): a deferral that came to stand over a
    /// purge it was running stops it, and leaves the id out of the queue until an owed check puts it back. One that
    /// owes nothing has ended, and its tally goes with the finished line. An id in `held_back` is left to
    /// `report_held_back`: the purger holds it back in its queue. A lookup that fails leaves the tally for the next
    /// wait.
    fn report_unfinished(&self, held_back: &[CollectionId]) {
        let ids: Vec<CollectionId> = self.purges.tallies.lock().keys().copied().collect();
        for id in ids {
            if held_back.contains(&id) {
                continue;
            }
            let Ok(owed) = self.purge_pending(id) else { continue };
            let mut tallies = self.purges.tallies.lock();
            if !owed {
                let ended = tallies.remove(&id);
                drop(tallies);
                if let Some(tally) = ended.filter(|tally| tally.rows > 0) {
                    Self::tally_line(id, &tally, FINISHED);
                }
                continue;
            }
            let Some(tally) = tallies.get_mut(&id) else { continue };
            tally.owed_idle_waits += 1;
            if tally.last_owed_line.is_some_and(|at| at.elapsed() < PURGE_REPORT) {
                continue;
            }
            tally.last_owed_line = Some(Instant::now());
            let tally = *tally;
            let queued = self.purges.queue.lock().ids.contains(&id);
            drop(tallies);
            let (hold_state, ahead_ms) = match self.purge_deferred_until(id) {
                Ok(None) => ("none", None),
                Ok(Some(u64::MAX)) => ("indefinite", None),
                Ok(Some(until)) => {
                    ("deferred", Some(until.saturating_sub(self.clock_bound_now_ms())))
                }
                Err(_) => ("unknown", None),
            };
            let [elapsed_ms, warm_ms, wait_ms, held_ms, between_ms] = tally.times_ms();
            info!(
                collection = %id,
                queued,
                hold_state = %hold_state,
                ahead_ms,
                rows = tally.rows,
                chunks = tally.chunks,
                entries = tally.entries,
                jumped = tally.jumped,
                owed_idle_waits = tally.owed_idle_waits,
                held_turns = tally.held_turns,
                held_back_ms = tally.held_back_us / 1_000,
                elapsed_ms,
                warm_ms,
                wait_ms,
                held_ms,
                between_ms,
                "the drop purger is waiting idle while an id it began still owes rows"
            );
        }
    }

    /// At each turn of the purger, every id it holds back for its deferral instant (`held_back`, with the instant; an id
    /// the turn met more than once counts once, at its earliest instant). One that still owes rows is said at INFO when
    /// its instant is indefinite (the carry's hold) or more than [`LONG_HOLD`] past this member's own deferral ahead,
    /// or when the purger has held it back for longer than [`LONG_HOLD`] without a break, however near its instant (a
    /// hold kept moving later); the look whether it owes rows, and so the line, is at most once per [`PURGE_REPORT`]
    /// per id. A short hold that clears is the deferral working as meant and says nothing; so does an id that owes
    /// nothing, or whose lookup fails. An id the turn does not hold back is forgotten, and a later hold of it starts
    /// again. A purge the purger has begun counts the turn and the time in its tally (`held_turns`, `held_back_ms`).
    fn report_held_back(&self, held_back: &[(CollectionId, u64)]) {
        self.report_held_back_pass(held_back, false);
    }

    /// Emit due held-back INFO lines. When `mid_turn` is true, `held_back` is only the subset of
    /// held ids seen so far in this turn, so neither `tallies` nor `purges.held` retention is
    /// mutated (preserving age and rate-limit state for held ids still later in `queue.ids`) and
    /// every reported id is marked `queued=true`.
    fn report_held_back_pass(&self, held_back: &[(CollectionId, u64)], mid_turn: bool) {
        let mut ids: Vec<(CollectionId, u64)> = Vec::with_capacity(held_back.len());
        for &(id, until) in held_back {
            match ids.iter_mut().find(|(seen, _)| *seen == id) {
                Some((_, earliest)) => *earliest = (*earliest).min(until),
                None => ids.push((id, until)),
            }
        }
        let turn = Instant::now();
        if !mid_turn {
            {
                let mut tallies = self.purges.tallies.lock();
                for (id, tally) in tallies.iter_mut() {
                    if ids.iter().any(|(held, _)| held == id) {
                        tally.held_turns += 1;
                        if let Some(seen) = tally.held_seen {
                            tally.held_back_us +=
                                turn.saturating_duration_since(seen).as_micros() as u64;
                        }
                        tally.held_seen = Some(turn);
                    } else {
                        tally.held_seen = None;
                    }
                }
            }
            self.purges.held.lock().retain(|id, _| ids.iter().any(|(held, _)| held == id));
        }
        let now = self.clock_bound_now_ms();
        let far = self.purge_deferral_ms().saturating_add(LONG_HOLD.as_millis() as u64);
        let total_held = ids.len();
        let mut emitted = 0usize;
        let mut suppressed = 0usize;
        for (id, until) in ids {
            let ahead = until.saturating_sub(now);
            // Decided and marked under the lock, so the look is at most once per PURGE_REPORT per id.
            let held_for = {
                let mut known = self.purges.held.lock();
                let seen = known.entry(id).or_insert(Held { since: turn, last_look: None });
                let held_for = seen.since.elapsed();
                if until != u64::MAX && ahead <= far && held_for <= LONG_HOLD {
                    continue;
                }
                if seen.last_look.is_some_and(|at| at.elapsed() < PURGE_REPORT) {
                    continue;
                }
                seen.last_look = Some(Instant::now());
                held_for
            };
            if !matches!(self.purge_pending(id), Ok(true)) {
                continue;
            }
            if emitted >= MAX_HELD_LINES_PER_REPORT {
                suppressed += 1;
                continue;
            }
            emitted += 1;
            let (hold_state, ahead_ms) =
                if until == u64::MAX { ("indefinite", None) } else { ("deferred", Some(ahead)) };
            let queued = mid_turn || self.purges.queue.lock().ids.contains(&id);
            let begun = self.purges.tallies.lock().contains_key(&id);
            info!(
                collection = %id,
                hold_state = %hold_state,
                ahead_ms,
                held_for_ms = held_for.as_millis() as u64,
                queued,
                begun,
                "the drop purger is holding back an id that still owes rows"
            );
        }
        if suppressed > 0 {
            info!(
                suppressed,
                total_held, "the drop purger is holding back additional ids that still owe rows"
            );
        }
    }

    /// The INFO line of a purge's tally, finished ([`FINISHED`]) or still removing: everything since the purger first
    /// took the id.
    fn tally_line(id: CollectionId, tally: &Tally, message: &'static str) {
        let [elapsed_ms, warm_ms, wait_ms, held_ms, between_ms] = tally.times_ms();
        info!(
            collection = %id,
            rows = tally.rows,
            chunks = tally.chunks,
            entries = tally.entries,
            jumped = tally.jumped,
            owed_idle_waits = tally.owed_idle_waits,
            held_turns = tally.held_turns,
            held_back_ms = tally.held_back_us / 1_000,
            elapsed_ms,
            warm_ms,
            wait_ms,
            held_ms,
            between_ms,
            "{message}"
        );
    }

    /// Log each owed id at start, without purging: the purger finishes them
    /// once the node serves (ADR-158's second addendum).
    pub(crate) fn announce_owed_purges(&self) -> Result<()> {
        for id in self.owed_purges()? {
            info!(
                collection = %id,
                "a collection drop was interrupted; the drop purger finishes it once this node \
                 is serving"
            );
        }
        Ok(())
    }
}

/// A test's hold on one engine's purge chunks: open, closed, or letting a
/// number of chunks through. Per engine, so a peer's own drop in the same test
/// is not held, and tests running in parallel do not share it.
#[cfg(any(test, feature = "test-hooks"))]
#[derive(Default)]
pub(crate) struct PurgeGate {
    state: parking_lot::Mutex<GateState>,
    changed: parking_lot::Condvar,
}

#[cfg(any(test, feature = "test-hooks"))]
#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
enum GateState {
    #[default]
    Open,
    /// This many more chunks may pass; zero is closed.
    Allow(usize),
    /// The next chunk fails with an injected error, then the gate is open.
    FailNext,
    /// Every chunk fails with an injected error until the gate is set again.
    FailAlways,
}

/// How long a chunk waits at a closed gate before the test is declared broken.
#[cfg(any(test, feature = "test-hooks"))]
const GATE_TIMEOUT: Duration = Duration::from_secs(30);

#[cfg(any(test, feature = "test-hooks"))]
impl PurgeGate {
    fn set(&self, state: GateState) {
        *self.state.lock() = state;
        self.changed.notify_all();
    }

    /// Wait until a chunk may pass. Panics if a test never opens it, so a
    /// mistake fails the test rather than hanging it.
    pub(crate) fn pass(&self) -> Result<()> {
        let mut state = self.state.lock();
        let deadline = Instant::now() + GATE_TIMEOUT;
        loop {
            match *state {
                GateState::Open => return Ok(()),
                GateState::FailNext => {
                    *state = GateState::Open;
                    return Err(crate::sync::count_hooks::injected());
                }
                GateState::FailAlways => return Err(crate::sync::count_hooks::injected()),
                GateState::Allow(n) if n > 0 => {
                    *state = GateState::Allow(n - 1);
                    self.changed.notify_all();
                    return Ok(());
                }
                GateState::Allow(_) => {
                    if self.changed.wait_until(&mut state, deadline).timed_out() {
                        panic!(
                            "the purge gate on this engine was never opened: a chunk waited {} s",
                            GATE_TIMEOUT.as_secs()
                        );
                    }
                }
            }
        }
    }
}

#[cfg(any(test, feature = "test-hooks"))]
impl Engine {
    /// Hold every purge chunk on this engine until opened.
    pub fn close_purge_gate(&self) {
        self.purges.gate.set(GateState::Allow(0));
    }

    /// Let purge chunks on this engine through.
    pub fn open_purge_gate(&self) {
        self.purges.gate.set(GateState::Open);
    }

    /// Let `n` more chunks through, then hold the rest.
    pub fn allow_purge_chunks(&self, n: usize) {
        self.purges.gate.set(GateState::Allow(n));
    }

    /// Fail the next chunk with an injected error, then open.
    pub fn fail_next_purge_chunk(&self) {
        self.purges.gate.set(GateState::FailNext);
    }

    /// Fail every chunk with an injected error until the gate is set again.
    pub fn fail_every_purge_chunk(&self) {
        self.purges.gate.set(GateState::FailAlways);
    }

    /// Let one chunk of the walk for late writes judge `rows` rows, so that a walk is more than one chunk with few rows.
    pub fn set_scan_chunk_rows(&self, rows: usize) {
        self.purges.scan_rows.store(rows, std::sync::atomic::Ordering::Relaxed);
    }

    /// Hold every purge chunk after it has taken the writer, until released.
    pub fn hold_purge_chunks_at_the_writer(&self) {
        self.purges.holding_gate.set(GateState::Allow(0));
    }

    /// Let purge chunks held at the writer go on.
    pub fn release_purge_chunks_at_the_writer(&self) {
        self.purges.holding_gate.set(GateState::Open);
    }

    /// Do on this thread what the drop purger would, to the end: every
    /// queued id, then every owed one. For a test in which the purge having
    /// finished is a premise rather than the subject. Returns the rows removed.
    pub fn finish_purges_now(&self) -> Result<usize> {
        let mut ids: Vec<CollectionId> = self.purges.queue.lock().ids.drain(..).collect();
        for id in self.owed_purges()? {
            if !ids.contains(&id) {
                ids.push(id);
            }
        }
        let mut rows = 0;
        for id in ids {
            rows += self.purge_dropped_collection(id)?;
        }
        Ok(rows)
    }

    /// The ids queued for the purger, in order.
    pub fn queued_purges(&self) -> Vec<CollectionId> {
        self.purges.queue.lock().ids.iter().copied().collect()
    }

    /// Rows filed under `id`, documents and index entries.
    pub fn rows_under(&self, id: CollectionId) -> Result<usize> {
        let txn = self.db().begin_read()?;
        let docs = txn.open_table(tables::DOCS)?;
        let indexes = txn.open_table(tables::INDEX_ENTRIES)?;
        let mut rows = 0;
        for row in docs.range(crate::engine::doc_range(id))? {
            row?;
            rows += 1;
        }
        for row in indexes.range(crate::engine::index_range(id))? {
            row?;
            rows += 1;
        }
        Ok(rows)
    }

    /// Remove `db.name`'s definition and its tombstone and leave its rows: the
    /// state an older collector left when it collected a tombstone whose drop
    /// still owed rows (ADR-158's residual, before its addendum).
    pub fn forget_collection_leaving_rows(&self, db: &str, name: &str) -> Result<CollectionId> {
        let meta = self.get_collection(db, name)?;
        let txn = self.begin_write(crate::engine::WriterHolder::Ddl)?;
        {
            let mut collections = txn.open_table(tables::COLLECTIONS)?;
            collections.remove((db, name))?;
            txn.note_collection_id_removed(meta.id);
            if let Some(logical) = kimmy_core::swap::logical_of_stage(name) {
                txn.note_unbound_stage_logical(db, logical);
            }
        }
        crate::ended_marks::forget_id_for_test(&txn, meta.id)?;
        crate::register::forget_visible_row(&txn, db, name)?;
        txn.commit()?;
        Ok(meta.id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::DROP_PURGE_CHUNK;

    fn open(dir: &tempfile::TempDir) -> Arc<Engine> {
        Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap())
    }

    /// A collection of more than two chunks of documents.
    fn a_large_collection(engine: &Engine, name: &str) -> CollectionId {
        let coll = engine.create_collection("shop", name).unwrap();
        let rows = DROP_PURGE_CHUNK * 2 + 7;
        engine
            .insert_many(&coll, (0..rows).map(|i| bson::doc! { "_id": i as i64 }).collect())
            .unwrap();
        coll.id
    }

    /// Poll `done` every 10 ms for up to ten seconds; a condition that never
    /// holds fails the test rather than hanging it.
    async fn eventually(what: &str, done: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !done() {
            assert!(Instant::now() < deadline, "{what} did not happen within ten seconds");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_purger_removes_what_a_burial_handed_it() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(&dir);
        let id = a_large_collection(&engine, "orders");
        engine.drop_collection("shop", "orders").unwrap();
        assert!(engine.rows_under(id).unwrap() > DROP_PURGE_CHUNK, "the drop left its rows");

        let purger = tokio::spawn(Arc::clone(&engine).run_drop_purger());
        eventually("the purge", || engine.rows_under(id).unwrap() == 0).await;
        assert!(engine.queued_purges().is_empty());
        assert!(engine.collection_dropped_at(id).unwrap().is_some(), "the tombstone stays");
        purger.abort();
    }

    /// ADR-187's age for the purger, with the writer wait apart from it (the
    /// second ruling's N4). Another holder has the single writer, as an index
    /// build does for a whole collection: the purger queued behind it reads
    /// fresh for as long as the hold lasts, and each committed chunk marks
    /// progress once the writer is free.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_purgers_age_holds_while_another_holder_has_the_writer() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(&dir);
        let id = a_large_collection(&engine, "orders");
        let counters = engine.purge_counters();
        engine.drop_collection("shop", "orders").unwrap();

        let (held, is_held) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let holding = Arc::clone(&engine);
        let holder = std::thread::spawn(move || {
            let _hold = holding.hold_writer(crate::engine::WriterHolder::Bulk);
            held.send(()).unwrap();
            let _ = released.recv_timeout(Duration::from_secs(20));
        });
        is_held.recv().unwrap();

        let purger = tokio::spawn(Arc::clone(&engine).run_drop_purger());
        eventually("the purger waiting for the writer", || {
            counters.at_writer.load(std::sync::atomic::Ordering::Relaxed)
        })
        .await;
        tokio::time::sleep(Duration::from_millis(1_200)).await;
        let age = counters.last_progress().map(|at| at.elapsed());
        assert!(
            age.is_some_and(|age| age < Duration::from_millis(50)),
            "queued behind another holder reads fresh, not {age:?}"
        );
        assert!(engine.rows_under(id).unwrap() > 0, "and it removed nothing while it waited");

        let before = *counters.last_progress.lock();
        release.send(()).unwrap();
        holder.join().unwrap();
        eventually("the purge", || engine.rows_under(id).unwrap() == 0).await;
        assert!(*counters.last_progress.lock() > before, "the chunks marked progress");
        purger.abort();
    }

    /// A purger that fails every chunk reads old: neither its restarts by
    /// `Retry`, nor the owed check, nor entering the writer again count as
    /// progress while the last chunk failed (the delta review's M-b).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_purger_failing_every_chunk_shows_a_rising_age() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(&dir);
        a_large_collection(&engine, "orders");
        engine.drop_collection("shop", "orders").unwrap();
        engine.fail_every_purge_chunk();
        let counters = engine.purge_counters();

        let first = Arc::clone(&engine).run_drop_purger().await;
        assert!(first.is_err(), "{first:?}");
        let stuck_at = *counters.last_progress.lock();
        for restart in 0..3 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let again = Arc::clone(&engine).run_drop_purger().await;
            assert!(again.is_err(), "restart {restart}: {again:?}");
            assert_eq!(
                *counters.last_progress.lock(),
                stuck_at,
                "restart {restart}: a failing purger made no progress"
            );
        }
        let age = counters.last_progress().map(|at| at.elapsed()).unwrap();
        assert!(age >= Duration::from_millis(150), "the age rose: {age:?}");

        engine.open_purge_gate();
        let purger = tokio::spawn(Arc::clone(&engine).run_drop_purger());
        eventually("the first commit's mark", || *counters.last_progress.lock() > stuck_at).await;
        purger.abort();
    }

    /// Only the wait for the writer holds the age (the delta review's L6): a
    /// chunk that has taken the writer and does not finish, as a commit that
    /// hangs would not, reads old.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_chunk_that_holds_the_writer_and_does_not_finish_reads_old() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(&dir);
        a_large_collection(&engine, "orders");
        engine.hold_purge_chunks_at_the_writer();
        engine.drop_collection("shop", "orders").unwrap();
        let counters = engine.purge_counters();

        let purger = tokio::spawn(Arc::clone(&engine).run_drop_purger());
        tokio::time::sleep(Duration::from_millis(1_200)).await;
        let waiting = counters.at_writer.load(std::sync::atomic::Ordering::Relaxed);
        let age = counters.last_progress().map(|at| at.elapsed());
        // Released before asserting, so a failure does not leave the chunk
        // parked for the gate's timeout.
        engine.release_purge_chunks_at_the_writer();
        purger.abort();
        assert!(!waiting, "past the wait");
        assert!(
            age.is_some_and(|age| age >= Duration::from_secs(1)),
            "a chunk holding the writer reads old, not {age:?}"
        );
    }

    /// A purger whose last chunk failed does not read fresh while its next
    /// chunk waits for the writer (the delta review's item 2): the wait holds
    /// the age only for a purger that is not failing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failing_purger_waiting_for_the_writer_still_reads_old() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(&dir);
        let id = a_large_collection(&engine, "orders");
        engine.drop_collection("shop", "orders").unwrap();
        let counters = engine.purge_counters();
        engine.fail_next_purge_chunk();
        assert!(Arc::clone(&engine).run_drop_purger().await.is_err());
        let stuck_at = *counters.last_progress.lock();

        let (held, is_held) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let holding = Arc::clone(&engine);
        let holder = std::thread::spawn(move || {
            let _hold = holding.hold_writer(crate::engine::WriterHolder::Bulk);
            held.send(()).unwrap();
            let _ = released.recv_timeout(Duration::from_secs(20));
        });
        is_held.recv().unwrap();
        let purger = tokio::spawn(Arc::clone(&engine).run_drop_purger());
        eventually("the retry waiting for the writer", || {
            counters.at_writer.load(std::sync::atomic::Ordering::Relaxed)
        })
        .await;
        tokio::time::sleep(Duration::from_millis(1_200)).await;
        let read = counters.last_progress();
        release.send(()).unwrap();
        holder.join().unwrap();
        assert_eq!(read, stuck_at, "a failing purger's wait holds nothing");
        eventually("the purge", || engine.rows_under(id).unwrap() == 0).await;
        assert!(*counters.last_progress.lock() > stuck_at, "the commit clears the failure");
        purger.abort();
    }

    /// A failed chunk is not progress and loses nothing: its id goes back on
    /// the queue and the error is returned, for `Retry` to count and back off
    /// (the first review's M2). The purge then finishes on the next run.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failed_chunk_puts_its_id_back_and_returns_the_error() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(&dir);
        let id = a_large_collection(&engine, "orders");
        engine.drop_collection("shop", "orders").unwrap();
        let rows = engine.rows_under(id).unwrap();

        engine.fail_next_purge_chunk();
        let failed =
            tokio::time::timeout(Duration::from_secs(10), Arc::clone(&engine).run_drop_purger())
                .await
                .expect("a failed chunk returns at once");
        assert!(failed.is_err(), "{failed:?}");
        assert_eq!(engine.queued_purges(), vec![id], "the id is back on the queue");
        assert_eq!(engine.rows_under(id).unwrap(), rows, "and nothing was removed");

        let purger = tokio::spawn(Arc::clone(&engine).run_drop_purger());
        eventually("the purge on the next run", || engine.rows_under(id).unwrap() == 0).await;
        purger.abort();
    }

    /// Rows with no tombstone over them (ADR-158's residual before its
    /// addendum) are found by no owed check; a creation that meets them adds
    /// the id, and the purger removes them (the second ruling's N1).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_purger_removes_rows_with_no_tombstone_once_a_creation_asks() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(&dir);
        a_large_collection(&engine, "orders");
        let id = engine.forget_collection_leaving_rows("shop", "orders").unwrap();
        let purger = tokio::spawn(Arc::clone(&engine).run_drop_purger());

        assert!(matches!(
            engine.create_collection("shop", "orders"),
            Err(crate::StorageError::CollectionPurging { .. })
        ));
        eventually("the purge", || engine.rows_under(id).unwrap() == 0).await;
        engine.create_collection("shop", "orders").unwrap();
        purger.abort();
    }

    /// Stopped mid-purge, the purger leaves ADR-158's state, which a
    /// restarted engine does not finish in `open` (the first review's M3) and
    /// its purger does.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_purge_stopped_part_way_is_left_to_the_restarted_purger_and_not_to_open() {
        let dir = tempfile::tempdir().unwrap();
        let id = {
            let engine = open(&dir);
            let id = a_large_collection(&engine, "orders");
            engine.allow_purge_chunks(1);
            engine.drop_collection("shop", "orders").unwrap();
            let rows = engine.rows_under(id).unwrap();
            let purger = tokio::spawn(Arc::clone(&engine).run_drop_purger());
            eventually("one chunk", || engine.rows_under(id).unwrap() == rows - DROP_PURGE_CHUNK)
                .await;
            // The stop lands at the purger's next `await`. The chunk parked
            // at the gate is synchronous and cannot be interrupted, so the
            // gate is opened after the abort: that chunk commits, and the
            // task stops at the yield after it, with rows still owed.
            purger.abort();
            engine.open_purge_gate();
            let _ = purger.await;
            assert!(engine.rows_under(id).unwrap() > 0, "the stop left rows owed");
            id
        };

        let engine = open(&dir);
        let owed = engine.rows_under(id).unwrap();
        assert!(owed > 0, "open removed nothing");
        let purger = tokio::spawn(Arc::clone(&engine).run_drop_purger());
        eventually("the purge after the restart", || engine.rows_under(id).unwrap() == 0).await;
        purger.abort();
    }

    /// Hold `id`'s purge until `until` on this member's clock (`u64::MAX` is the carry's hold), as a burial does; `None`
    /// takes the hold away.
    fn hold(engine: &Engine, id: CollectionId, until: Option<u64>) {
        let txn = engine.begin_write(crate::engine::WriterHolder::Ddl).unwrap();
        {
            let mut rows = txn.open_table(crate::tables::PURGE_NOT_BEFORE).unwrap();
            match until {
                Some(until) => {
                    rows.insert(id.0, until).unwrap();
                }
                None => {
                    rows.remove(id.0).unwrap();
                }
            }
        }
        txn.commit().unwrap();
    }

    /// Run `body` on a runtime of this thread, so that what it logs is this thread's to capture.
    fn on_this_thread<T>(body: impl std::future::Future<Output = T>) -> T {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(body)
    }

    const IDLE_OWED: &str = "the drop purger is waiting idle while an id it began still owes rows";
    const HELD: &str = "the drop purger is holding back an id that still owes rows";

    /// A deferral that comes to stand over an id part way through its purge empties the next chunk: the segment ends
    /// "done" with rows still owed. That is not the end of the purge, and is not reported as it; the idle wait says the
    /// id still owes rows, and the purge, once it really ends, says so in one line with every row it removed.
    #[test]
    fn a_purge_a_deferral_stops_part_way_is_reported_finished_once_when_it_ends() {
        use std::sync::atomic::Ordering::Relaxed;
        let dir = tempfile::tempdir().unwrap();
        let engine = open(&dir);
        let id = a_large_collection(&engine, "orders");
        engine.drop_collection("shop", "orders").unwrap();
        let rows = engine.rows_under(id).unwrap();

        // One chunk, and a creation moves another id ahead.
        let first = crate::log_capture::logs_of(|| {
            engine.purges.jumped.store(true, Relaxed);
            on_this_thread(engine.purge_one(id)).unwrap();
        });
        assert!(!first.contains(FINISHED), "{first}");
        // Idle with rows owed and no hold over the id: the unexpected case, and the line says there is no hold.
        let parked = crate::log_capture::logs_of(|| engine.report_unfinished(&[]));
        assert!(
            parked.contains(IDLE_OWED)
                && parked.contains("hold_state=none")
                && !parked.contains("ahead_ms="),
            "{parked}"
        );
        let idle_waits = |engine: &Engine| engine.purges.tallies.lock()[&id].owed_idle_waits;
        assert_eq!(idle_waits(&engine), 1);
        engine.purges.tallies.lock().get_mut(&id).unwrap().last_owed_line = None;

        hold(&engine, id, Some(u64::MAX));
        let stopped = crate::log_capture::logs_of(|| {
            on_this_thread(engine.purge_one(id)).unwrap();
            engine.report_unfinished(&[]);
        });
        assert!(engine.rows_under(id).unwrap() > 0, "premise: the hold left rows owed");
        assert!(!stopped.contains(FINISHED), "an emptied chunk is not the end:\n{stopped}");
        // Taken, not held back: the idle line, which names the hold that stopped it.
        assert!(
            stopped.contains(IDLE_OWED)
                && stopped.contains("hold_state=indefinite")
                && !stopped.contains("ahead_ms="),
            "{stopped}"
        );
        assert_eq!(idle_waits(&engine), 2);
        engine.purges.tallies.lock().get_mut(&id).unwrap().last_owed_line = None;

        // Held back for its deferral, the id is the held-back line's, not the idle line's, and its waits are not
        // counted as idle ones; its tally counts the turns that held it back.
        let held = crate::log_capture::logs_of(|| {
            engine.report_held_back(&[(id, u64::MAX)]);
            engine.report_unfinished(&[id]);
            engine.report_held_back(&[(id, u64::MAX)]);
            engine.report_unfinished(&[id]);
        });
        assert_eq!(held.matches(HELD).count(), 1, "{held}");
        assert!(
            held.contains("hold_state=indefinite")
                && !held.contains("ahead_ms=")
                && held.contains("begun=true"),
            "{held}"
        );
        assert!(!held.contains(IDLE_OWED), "{held}");
        assert_eq!(idle_waits(&engine), 2, "a held-back id's waits are not idle ones");
        assert_eq!(engine.purges.tallies.lock()[&id].held_turns, 2);

        hold(&engine, id, None);
        engine.purges.jumped.store(false, Relaxed);
        let ended = crate::log_capture::logs_of(|| {
            on_this_thread(engine.purge_one(id)).unwrap();
            engine.report_unfinished(&[]);
        });
        assert_eq!(engine.rows_under(id).unwrap(), 0);
        assert_eq!(ended.matches(FINISHED).count(), 1, "one finished line:\n{ended}");
        assert!(ended.contains(&format!(" rows={rows} ")), "every row the drop left:\n{ended}");
        assert!(ended.contains(" held_turns=2 ") && ended.contains(" held_back_ms="), "{ended}");
        assert!(engine.purges.tallies.lock().is_empty());
    }

    /// One turn can meet a held id more than once: a refused creation puts it back on the queue while another id's
    /// purge keeps the turn going. It is still one id, said at most once a minute.
    #[test]
    fn an_id_a_turn_holds_back_more_than_once_is_said_once() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(&dir);
        let id = a_large_collection(&engine, "orders");
        engine.drop_collection("shop", "orders").unwrap();
        let said = |held: &[(CollectionId, u64)]| {
            crate::log_capture::logs_of(|| engine.report_held_back(held)).matches(HELD).count()
        };
        assert_eq!(
            said(&[(id, u64::MAX), (id, u64::MAX), (id, u64::MAX)]),
            1,
            "one line for one id"
        );
        assert_eq!(said(&[(id, u64::MAX), (id, u64::MAX)]), 0, "and not again within the minute");
        // The turn's earliest instant for the id is the one that counts: here a short hold, which says nothing.
        let other = a_large_collection(&engine, "lines");
        engine.drop_collection("shop", "lines").unwrap();
        let near = engine.clock_bound_now_ms() + 1_000;
        assert_eq!(said(&[(other, u64::MAX), (other, near)]), 0, "{other:?}");
    }

    /// The held-back line is for a hold the clock will not end soon: the carry's hold, or an instant more than
    /// [`LONG_HOLD`] past this member's deferral ahead. A hold inside that says nothing, the line comes at most once a
    /// minute per id, and an id that owes nothing says nothing.
    #[test]
    fn a_long_or_indefinite_hold_is_said_once_a_minute_and_a_short_one_not_at_all() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(&dir);
        engine.set_purge_deferral(Duration::from_secs(60));
        let id = a_large_collection(&engine, "orders");
        engine.drop_collection("shop", "orders").unwrap();
        let now = engine.clock_bound_now_ms();
        let said = |held: &[(CollectionId, u64)]| {
            crate::log_capture::logs_of(|| engine.report_held_back(held)).matches(HELD).count()
        };

        assert_eq!(said(&[(id, now + 30_000)]), 0, "inside the deferral");
        assert_eq!(said(&[]), 0, "the hold clears");
        assert_eq!(said(&[(id, now + 60_000 + 50_000)]), 0, "inside the deferral and LONG_HOLD");
        let long = crate::log_capture::logs_of(|| engine.report_held_back(&[(id, now + 600_000)]));
        assert_eq!(long.matches(HELD).count(), 1, "{long}");
        let ahead: u64 = long
            .split_whitespace()
            .find_map(|field| field.strip_prefix("ahead_ms=")?.parse().ok())
            .expect("a number of milliseconds");
        assert!(
            (590_000..=600_000).contains(&ahead)
                && long.contains("hold_state=deferred")
                && long.contains("queued=true"),
            "{long}"
        );
        assert_eq!(said(&[(id, now + 600_000)]), 0, "at most once a minute");
        assert_eq!(said(&[(id, u64::MAX)]), 0, "the same id, within the minute");
        assert_eq!(said(&[]), 0, "no longer held back: forgotten");
        assert_eq!(said(&[(id, u64::MAX)]), 1, "held back again, indefinitely");
        let none = CollectionId::derive("shop", "never_held_rows");
        assert_eq!(said(&[(none, u64::MAX)]), 0, "an id that owes nothing");
    }

    /// A hold that a burial running again keeps moving later is near on every turn, and still a hold the purger is
    /// stuck behind: held back without a break for longer than [`LONG_HOLD`], the id is said, with how long; a short
    /// hold that clears is not, and one held again starts from the new hold.
    #[test]
    fn a_hold_kept_a_few_seconds_ahead_is_said_once_it_has_lasted_long_hold() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(&dir);
        engine.set_purge_deferral(Duration::from_secs(60));
        let id = a_large_collection(&engine, "orders");
        engine.drop_collection("shop", "orders").unwrap();
        let soon = |engine: &Engine| engine.clock_bound_now_ms() + 5_000;
        let said = |held: &[(CollectionId, u64)]| {
            crate::log_capture::logs_of(|| engine.report_held_back(held))
        };
        // A host up for less than this cannot hold an `Instant` that far back: nothing to show there.
        if Instant::now().checked_sub(LONG_HOLD + Duration::from_secs(1)).is_none() {
            return;
        }
        // The purger has held it back without a break since `ago`.
        let backdate = |ago: Duration| {
            if let Some(since) = Instant::now().checked_sub(ago) {
                engine.purges.held.lock().get_mut(&id).unwrap().since = since;
            }
        };

        assert!(!said(&[(id, soon(&engine))]).contains(HELD), "a short hold, just begun");
        backdate(Duration::from_secs(30));
        assert!(!said(&[(id, soon(&engine))]).contains(HELD), "refreshed, inside LONG_HOLD");
        backdate(LONG_HOLD + Duration::from_secs(1));
        let long = said(&[(id, soon(&engine))]);
        assert_eq!(long.matches(HELD).count(), 1, "{long}");
        let held_for: u64 = long
            .split_whitespace()
            .find_map(|field| field.strip_prefix("held_for_ms=")?.parse().ok())
            .expect("a number of milliseconds");
        assert!(held_for > 60_000, "{long}");
        let ahead: u64 = long
            .split_whitespace()
            .find_map(|field| field.strip_prefix("ahead_ms=")?.parse().ok())
            .expect("a number of milliseconds");
        assert!(
            ahead <= 5_000 && long.contains("hold_state=deferred"),
            "the instant is near:\n{long}"
        );
        assert!(!said(&[(id, soon(&engine))]).contains(HELD), "at most once a minute");

        // A hold that clears is forgotten: held again, it is a short hold again.
        assert!(!said(&[]).contains(HELD));
        assert!(!said(&[(id, soon(&engine))]).contains(HELD), "a new short hold");
    }

    /// The purger's own loop: a dropped collection held back indefinitely is said at its idle wait, and one held for
    /// less than the deferral is not.
    #[test]
    fn the_purger_says_when_it_holds_back_an_id_indefinitely_and_not_for_a_short_hold() {
        let run = |until: &dyn Fn(&Engine) -> u64| {
            let dir = tempfile::tempdir().unwrap();
            let engine = open(&dir);
            engine.set_purge_deferral(Duration::from_secs(60));
            let id = a_large_collection(&engine, "orders");
            engine.drop_collection("shop", "orders").unwrap();
            hold(&engine, id, Some(until(&engine)));
            let log = crate::log_capture::logs_of(|| {
                on_this_thread(async {
                    let purger = Arc::clone(&engine).run_drop_purger();
                    let _ = tokio::time::timeout(Duration::from_millis(300), purger).await;
                });
            });
            assert!(engine.rows_under(id).unwrap() > 0, "premise: the hold kept the rows");
            log
        };
        let indefinite = run(&|_| u64::MAX);
        assert_eq!(indefinite.matches(HELD).count(), 1, "{indefinite}");
        assert!(
            indefinite.contains("hold_state=indefinite") && !indefinite.contains("ahead_ms="),
            "{indefinite}"
        );
        let short = run(&|engine| engine.clock_bound_now_ms() + 30_000);
        assert!(!short.contains(HELD), "{short}");
    }

    const CHUNK_WATCHDOG: &str = "the drop purger is still waiting inside one chunk";
    const HELD_SUMMARY: &str = "the drop purger is holding back additional ids that still owe rows";

    /// Calling `prioritise_purge` for the id already being purged must neither re-enqueue it nor
    /// jump the active segment; prioritising a *different* id still jumps at the next chunk boundary.
    #[test]
    fn prioritise_purge_for_the_active_id_does_not_jump_or_requeue_it() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(&dir);
        let a = a_large_collection(&engine, "orders");
        let b = a_large_collection(&engine, "lines");
        engine.drop_collection("shop", "orders").unwrap();
        engine.drop_collection("shop", "lines").unwrap();

        // While `a` is active, prioritising `a` does nothing: no jump, not re-queued.
        engine.close_purge_gate();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let purger = tokio::spawn(Arc::clone(&engine).run_drop_purger());
            // Let chunk 1 of `a` start and pause before chunk 2.
            engine.allow_purge_chunks(1);
            let deadline = Instant::now() + Duration::from_secs(5);
            while engine.purges.queue.lock().active != Some(a) {
                assert!(Instant::now() < deadline, "purger never activated `a`");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            for _ in 0..5 {
                engine.prioritise_purge(a);
            }
            assert!(
                !engine.purges.jumped.load(std::sync::atomic::Ordering::Relaxed),
                "prioritising the active id must not set `jumped`"
            );
            assert!(
                !engine.purges.queue.lock().ids.contains(&a),
                "prioritising the active id must not re-enqueue it"
            );

            // Prioritising a different id (`b`) DOES set `jumped` and moves `b` to the front.
            engine.prioritise_purge(b);
            assert!(
                engine.purges.jumped.load(std::sync::atomic::Ordering::Relaxed),
                "prioritising another id while `a` is active must set `jumped`"
            );
            assert_eq!(engine.purges.queue.lock().ids.front().copied(), Some(b));

            engine.open_purge_gate();
            let deadline = Instant::now() + Duration::from_secs(10);
            while engine.rows_under(a).unwrap() > 0 || engine.rows_under(b).unwrap() > 0 {
                assert!(Instant::now() < deadline, "purges did not finish");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            purger.abort();
        });
    }

    /// A chunk blocked inside `purge_step` past the watchdog interval logs an INFO watchdog line
    /// naming the collection, chunk elapsed time, and writer-wait flag.
    #[test]
    fn blocked_chunk_watchdog_logs_while_a_single_chunk_is_held() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(&dir);
        let id = a_large_collection(&engine, "orders");
        engine.drop_collection("shop", "orders").unwrap();
        *engine.purges.watchdog_interval.lock() = Some(Duration::from_millis(30));

        // Hold inside the first chunk after taking the writer, release after 120 ms.
        engine.hold_purge_chunks_at_the_writer();
        let releaser = Arc::clone(&engine);
        let handle = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(120));
            releaser.release_purge_chunks_at_the_writer();
        });

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let eng_for_task = Arc::clone(&engine);
        rt.block_on(async move {
            tokio::spawn(async move { eng_for_task.purge_one(id).await }).await.unwrap().unwrap();
        });
        handle.join().unwrap();
        assert!(
            engine.purges.watchdog_fires.load(std::sync::atomic::Ordering::Relaxed) >= 1,
            "blocked-chunk watchdog must fire while a single chunk is held past the interval"
        );
        assert_eq!(engine.rows_under(id).unwrap(), 0);

        // Pin the exact structured INFO line emitted by the watchdog.
        let line =
            crate::log_capture::logs_of(|| Engine::log_blocked_chunk(id, 61_000, true, 42, 3));
        assert!(
            line.contains(CHUNK_WATCHDOG)
                && line.contains("chunk_elapsed_ms=61000")
                && line.contains("waiting_for_writer=true")
                && line.contains("rows=42")
                && line.contains("chunks=3"),
            "{line}"
        );
    }

    /// When more than `MAX_HELD_LINES_PER_REPORT` ids are held back at once, only the first
    /// `MAX_HELD_LINES_PER_REPORT` per-id lines are emitted plus one summary line naming the
    /// suppressed count, and a repeat call within the minute emits nothing.
    #[test]
    fn held_back_flood_caps_per_id_lines_and_logs_summary() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(&dir);
        let total = MAX_HELD_LINES_PER_REPORT + 5;
        let mut held = Vec::with_capacity(total);
        for i in 0..total {
            let name = format!("coll_{i}");
            let coll = engine.create_collection("shop", &name).unwrap();
            engine.insert(&coll, bson::doc! { "_id": "x" }).unwrap();
            engine.drop_collection("shop", &name).unwrap();
            held.push((coll.id, u64::MAX));
        }

        let first = crate::log_capture::logs_of(|| engine.report_held_back(&held));
        assert_eq!(
            first.matches(HELD).count(),
            MAX_HELD_LINES_PER_REPORT,
            "capped to MAX_HELD_LINES_PER_REPORT per-id lines:\n{first}"
        );
        assert_eq!(first.matches(HELD_SUMMARY).count(), 1, "one flood summary line:\n{first}");
        assert!(
            first.contains("suppressed=5") && first.contains(&format!("total_held={total}")),
            "{first}"
        );

        let repeat = crate::log_capture::logs_of(|| engine.report_held_back(&held));
        assert_eq!(repeat.matches(HELD).count(), 0, "rate-limited within minute:\n{repeat}");
        assert_eq!(repeat.matches(HELD_SUMMARY).count(), 0, "summary rate-limited too:\n{repeat}");
    }

    /// A held-back id is reported on cadence during a long turn while another id is purging,
    /// without waiting for the entire queue to drain.
    #[test]
    fn mid_turn_held_back_reporting_fires_while_another_purge_runs() {
        // It gives the purger 400 ms for its turn.
        crate::capture::equivalence::not_in_this_test();
        let dir = tempfile::tempdir().unwrap();
        let engine = open(&dir);
        let held_id = a_large_collection(&engine, "held_orders");
        let work_id = a_large_collection(&engine, "work_orders");
        engine.drop_collection("shop", "held_orders").unwrap();
        engine.drop_collection("shop", "work_orders").unwrap();
        hold(&engine, held_id, Some(u64::MAX));
        *engine.purges.mid_turn_report_interval.lock() = Some(Duration::from_millis(1));

        // Queue `held_id` before `work_id`, then keep another id queued behind `work_id` so the
        // mid-turn report fires right after `work_id` finishes even before the turn ends.
        let extra_id = a_large_collection(&engine, "extra_orders");
        engine.drop_collection("shop", "extra_orders").unwrap();
        {
            let mut q = engine.purges.queue.lock();
            q.ids.clear();
            q.ids.push_back(held_id);
            q.ids.push_back(work_id);
            q.ids.push_back(extra_id);
        }

        let log = crate::log_capture::logs_of(|| {
            on_this_thread(async {
                // Consume the pending notify permit left by `drop_collection` so the purger runs
                // one turn and then waits for the deferral timer instead of immediately taking a
                // second turn.
                let _ =
                    tokio::time::timeout(Duration::from_millis(1), engine.purges.wake.notified())
                        .await;
                let purger = Arc::clone(&engine).run_drop_purger();
                let _ = tokio::time::timeout(Duration::from_millis(400), purger).await;
            });
        });
        assert_eq!(log.matches(HELD).count(), 1, "held-back id reported once mid-turn:\n{log}");
        assert!(log.contains("hold_state=indefinite"), "{log}");
        let held_pos = log.find(HELD).expect("held-back line present");
        let extra_done = format!("{FINISHED} collection={extra_id}");
        let extra_pos = log.find(&extra_done).expect("extra_id finished line present");
        assert!(
            held_pos < extra_pos,
            "held-back id must be reported mid-turn before extra_id finishes:\n{log}"
        );
    }

    /// A reopened engine with an empty `VECTOR_ASIDE` table and a remaining row in
    /// `VECTOR_ASIDE_DOCS` must still report the collection range non-empty and purge pending.
    #[test]
    fn reopened_engine_with_only_vector_aside_docs_row_is_not_empty() {
        let dir = tempfile::tempdir().unwrap();
        let id = {
            let engine = open(&dir);
            let coll = engine.create_collection("shop", "orders").unwrap();
            engine.drop_collection("shop", "orders").unwrap();
            assert!(engine.collection_range_is_empty(coll.id).unwrap());
            let db = engine.db();
            let txn = db.begin_write().unwrap();
            {
                let mut table = txn.open_table(tables::VECTOR_ASIDE_DOCS).unwrap();
                table.insert((coll.id.0, b"doc1".as_slice()), b"orphaned".as_slice()).unwrap();
            }
            txn.commit().unwrap();
            coll.id
        };
        let reopened = open(&dir);
        assert_eq!(reopened.vector_rows_aside(), 0);
        assert_eq!(reopened.vector_aside_unreadable(), 0);
        assert!(
            !reopened.collection_range_is_empty(id).unwrap(),
            "orphaned VECTOR_ASIDE_DOCS row must keep collection_range_is_empty false"
        );
        assert!(
            reopened.purge_pending(id).unwrap(),
            "orphaned VECTOR_ASIDE_DOCS row must keep purge_pending true"
        );
        on_this_thread(reopened.purge_one(id)).unwrap();
        assert!(reopened.collection_range_is_empty(id).unwrap());
        assert!(!reopened.purge_pending(id).unwrap());
    }

    /// Mid-turn held-back reporting must not evict held ids still waiting later in `queue.ids`,
    /// must not double-count `tally.held_turns`, and must report `queued=true`.
    #[test]
    fn mid_turn_report_preserves_later_held_ids_and_logs_queued_true() {
        if Instant::now().checked_sub(LONG_HOLD + Duration::from_secs(2)).is_none() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let engine = open(&dir);
        engine.set_purge_deferral(Duration::from_secs(60));
        let held_a = a_large_collection(&engine, "held_a");
        let work_b = a_large_collection(&engine, "work_b");
        let held_c = a_large_collection(&engine, "held_c");
        engine.drop_collection("shop", "held_a").unwrap();
        engine.drop_collection("shop", "work_b").unwrap();
        engine.drop_collection("shop", "held_c").unwrap();
        hold(&engine, held_a, Some(u64::MAX));
        hold(&engine, held_c, Some(engine.clock_bound_now_ms() + 5_000));
        let aged_since = Instant::now().checked_sub(LONG_HOLD + Duration::from_secs(2)).unwrap();
        engine.purges.held.lock().insert(held_c, Held { since: aged_since, last_look: None });
        // Give `held_a` a tally so we also verify mid-turn reporting does not double-count its turn.
        engine.purges.tallies.lock().insert(held_a, Tally::default());
        *engine.purges.mid_turn_report_interval.lock() = Some(Duration::from_millis(1));
        {
            let mut q = engine.purges.queue.lock();
            q.ids.clear();
            q.ids.push_back(held_a);
            q.ids.push_back(work_b);
            q.ids.push_back(held_c);
        }

        let log = crate::log_capture::logs_of(|| {
            on_this_thread(async {
                // Consume the pending notify permit left by `drop_collection` so the purger runs
                // one turn and then waits for the deferral timer instead of immediately taking a
                // second turn.
                let _ =
                    tokio::time::timeout(Duration::from_millis(1), engine.purges.wake.notified())
                        .await;
                let purger = Arc::clone(&engine).run_drop_purger();
                let _ = tokio::time::timeout(Duration::from_millis(400), purger).await;
            });
        });

        let held_a_line = log
            .lines()
            .find(|l| l.contains(HELD) && l.contains(&format!("collection={held_a}")))
            .unwrap_or_else(|| panic!("expected held-back line for held_a:\n{log}"));
        assert!(
            held_a_line.contains("queued=true") && held_a_line.contains("hold_state=indefinite"),
            "mid-turn line must report queued=true:\n{held_a_line}"
        );
        let held_c_line = log
            .lines()
            .find(|l| l.contains(HELD) && l.contains(&format!("collection={held_c}")))
            .unwrap_or_else(|| panic!("later queued held_c must keep its age and log:\n{log}"));
        assert!(
            held_c_line.contains("hold_state=deferred") && held_c_line.contains("queued=true"),
            "{held_c_line}"
        );
        // Only the end-of-turn pass increments `held_turns` (not the mid-turn pass too).
        assert_eq!(
            engine.purges.tallies.lock()[&held_a].held_turns,
            1,
            "one turn must count as one held_turn"
        );
    }

    /// Handing over a new burial for an id that is currently active must still enqueue it so a
    /// recreate + re-drop right after the final chunk commits is never dropped, and dropping the
    /// `next_purge()` guard clears `active` even before `purge_one` runs.
    #[test]
    fn hand_over_purges_enqueues_reburial_of_active_id() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(&dir);
        let id = a_large_collection(&engine, "orders");
        engine.drop_collection("shop", "orders").unwrap();
        {
            let mut q = engine.purges.queue.lock();
            q.ids.clear();
            q.ids.push_back(id);
        }
        let active = engine.next_purge().expect("queued id activated");
        assert_eq!(active.id, id);
        assert_eq!(engine.purges.queue.lock().active, Some(id));
        engine.hand_over_purges(&[id]);
        assert!(
            engine.purges.queue.lock().ids.contains(&id),
            "hand_over_purges must enqueue a re-burial even while `id` is active"
        );
        drop(active);
        assert_eq!(
            engine.purges.queue.lock().active,
            None,
            "dropping the next_purge guard must clear active before purge_one runs"
        );
    }

    /// `is_purge_active` is false when idle or holding back a deferred id, true only while chunks
    /// are actively being removed, wakes `wait_until_purge_inactive` on completion, and resets on
    /// both unwind and task abort.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn is_purge_active_tracks_active_chunks_ignores_deferrals_and_resets_on_drop() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(&dir);
        assert!(!engine.is_purge_active(), "idle engine has no active purge");

        // A deferred id held back by PURGE_NOT_BEFORE must not keep `is_purge_active` true.
        let deferred_id = a_large_collection(&engine, "deferred");
        engine.drop_collection("shop", "deferred").unwrap();
        hold(&engine, deferred_id, Some(u64::MAX));

        let purger = tokio::spawn(Arc::clone(&engine).run_drop_purger());
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            !engine.is_purge_active(),
            "deferred collection held back must not mark purge active"
        );
        assert!(engine.rows_under(deferred_id).unwrap() > 0);

        // A runnable drop activates `is_purge_active` while chunk purging is in progress.
        let work_id = a_large_collection(&engine, "orders");
        let work_rows = engine.rows_under(work_id).unwrap();
        engine.allow_purge_chunks(1);
        engine.drop_collection("shop", "orders").unwrap();

        eventually("first chunk committed", || {
            engine.rows_under(work_id).unwrap() == work_rows - DROP_PURGE_CHUNK
        })
        .await;
        assert!(engine.is_purge_active(), "purge must be active while paused between chunks");

        // `wait_until_purge_inactive` must stay parked while the purge is active.
        assert!(
            tokio::time::timeout(Duration::from_millis(50), engine.wait_until_purge_inactive())
                .await
                .is_err(),
            "wait_until_purge_inactive must not resolve while purge is active"
        );

        let waiter = {
            let engine = Arc::clone(&engine);
            tokio::spawn(async move {
                engine.wait_until_purge_inactive().await;
            })
        };
        engine.open_purge_gate();
        tokio::time::timeout(Duration::from_secs(10), waiter)
            .await
            .expect("wait_until_purge_inactive must wake once purge finishes")
            .unwrap();
        eventually("work_id drained", || engine.rows_under(work_id).unwrap() == 0).await;
        assert!(
            !engine.is_purge_active(),
            "purge_active must clear after completion even with deferred_id still held back"
        );

        // Aborting the purger mid-purge drops the guard and resets `is_purge_active`.
        let aborted_id = a_large_collection(&engine, "aborted");
        let aborted_rows = engine.rows_under(aborted_id).unwrap();
        engine.allow_purge_chunks(1);
        engine.drop_collection("shop", "aborted").unwrap();
        eventually("aborted first chunk committed", || {
            engine.rows_under(aborted_id).unwrap() == aborted_rows - DROP_PURGE_CHUNK
        })
        .await;
        assert!(engine.is_purge_active());
        purger.abort();
        engine.open_purge_gate();
        let _ = purger.await;
        assert!(!engine.is_purge_active(), "aborting the purger must reset is_purge_active");

        // Guard drop on panic unwinding also resets `is_purge_active`.
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = PurgeActiveGuard::enter(&engine);
            assert!(engine.is_purge_active());
            panic!("simulated panic inside purge guard");
        }));
        assert!(panicked.is_err());
        assert!(!engine.is_purge_active(), "panic unwind must drop PurgeActiveGuard");
    }
}
