//! Multi-writer single-transaction group commit (`WriteCombiner`, ADR-295).
//!
//! Under adaptive `DurabilityClass::Coalesced` (`!force_full_window`), concurrent local inserts
//! (`insert*` and `insert_many*`) prepare BSON/IDs in parallel off-lock on each caller's thread,
//! enqueue into per-engine single/bulk queues, and elect a single leader thread that opens ONE
//! `redb::WriteTransaction` via `Engine::begin_write_for_combiner`, executes every drained
//! operation with 2-phase zero-mutation per-request error isolation over a single
//! `BulkWriteTables<'txn>`, commits inline with `Durability::Immediate` (1 transaction, 1 fsync),
//! publishes all oplog entries in HLC order, and wakes every follower with its exact result.
//!
//! Non-combinable writes (DDL, replication, swap mints, `replace*`, `delete*`, `write_batch`,
//! `modify_where`, `put_vectors`) continue through `Engine::begin_write` untouched and serialize
//! cleanly against the combiner leader on `writer_gate`, with any pending non-durable barrier
//! tickets carried along by the combiner leader's inline durable commit.

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bson::Document;
use kimmy_core::{DocId, DocVersion, Error as CoreError, MergePolicy, OplogEntry};
use parking_lot::{Condvar, Mutex};
use redb::ReadableTable;
use tracing::warn;

use crate::codec;
use crate::docs::{BulkInsertError, CheckedInsert, ID_FIELD, InsertMode, doc_key, with_id_first};
use crate::engine::{
    BulkWriteTables, Engine, WriteTxn, WriterHolder, blocking, meter_writer_wait, write_wait_budget,
};
use crate::error::{Result, StorageError};
use crate::field_write;
use crate::index::PlannedInsertIndexes;
use crate::meta::CollectionMeta;

/// Maximum number of logical operations drained into a single combined transaction.
pub(crate) const MAX_COMBINED_OPS: usize = 256;

/// Maximum total documents drained into a single combined transaction (W1 fairness cap).
/// At least one operation is always drained when the queues are non-empty, even if a single
/// bulk request exceeds this cap.
pub(crate) const MAX_COMBINED_DOCS: usize = 1_000;

/// Upper bound on adaptive micro-linger before opening a combined transaction when recent waves
/// observed concurrent writers. Eliminates closed-loop `1 + (N - 1)` two-wave splits while adding
/// `0 µs` latency to solo writers.
const MAX_LINGER: Duration = Duration::from_micros(350);

/// Recency window for adaptive micro-linger: if no multi-writer batch completed within this
/// interval, treat the next arrival as a solo writer (`0 µs` linger).
const RECENT_CONCURRENCY_WINDOW: Duration = Duration::from_millis(10);

/// Multi-writer single-transaction group commit coordinator owned by [`Engine`].
pub(crate) struct WriteCombiner {
    state: Mutex<CombinerState>,
    /// Wakes a lingering leader when enough concurrent work arrives, durability changes,
    /// writes close, or the host halts.
    leader_wake: Condvar,
}

struct CombinerState {
    /// Single-document insert queue (always drained ahead of `bulks` for W1 fairness).
    singles: VecDeque<Arc<Slot>>,
    /// Bulk `insert_many` queue.
    bulks: VecDeque<Arc<Slot>>,
    /// Active non-cancelled operations currently waiting in `singles` + `bulks`.
    queued_ops: usize,
    /// Total documents across active non-cancelled operations in `singles` + `bulks`.
    queued_docs: usize,
    /// True while a leader thread owns the combiner loop (lingering, acquiring `writer_gate`,
    /// or committing a wave). Cleared only when no non-cancelled waiters remain.
    leader_active: bool,
    /// Active coalescing window configured by `Engine::set_durability`, or `None` when disabled.
    window: Option<Duration>,
    /// Number of operations drained in the most recently completed wave.
    last_batch_ops: usize,
    /// When the most recently completed wave finished.
    last_batch_ended: Option<Instant>,
    /// Consecutive waves that drained zero bulks while a non-cancelled bulk was waiting
    /// (bounded anti-starvation for bulks whose `doc_count >= MAX_COMBINED_DOCS`).
    bulk_skipped_waves: u32,
}

impl WriteCombiner {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(CombinerState {
                singles: VecDeque::new(),
                bulks: VecDeque::new(),
                queued_ops: 0,
                queued_docs: 0,
                leader_active: false,
                window: None,
                last_batch_ops: 0,
                last_batch_ended: None,
                bulk_skipped_waves: 0,
            }),
            leader_wake: Condvar::new(),
        }
    }

    /// Update the configured coalescing window (from `set_durability` / `set_durability_fixed_window`)
    /// and wake any lingering leader immediately.
    pub(crate) fn set_window(&self, window: Option<Duration>) {
        let mut state = self.state.lock();
        state.window = window;
        drop(state);
        self.leader_wake.notify_all();
    }

    /// Wake any lingering leader immediately (called on `close_writes` and `halt_for`).
    pub(crate) fn notify_all(&self) {
        let _guard = self.state.lock();
        drop(_guard);
        self.leader_wake.notify_all();
    }
}

/// Document prepared off-lock on the caller's thread (steps 1–6 of `check_insert`):
/// pure CPU, zero locks, zero database reads.
struct PreparedDoc {
    id: DocId,
    key: Vec<u8>,
    doc: Document,
    body: Vec<u8>,
}

enum OpPayload {
    Single { coll: CollectionMeta, doc: Result<PreparedDoc> },
    Bulk { coll: CollectionMeta, docs: Vec<Result<PreparedDoc>> },
}

enum OpOutcome {
    Single(Result<(DocId, DocVersion)>),
    Bulk(std::result::Result<Vec<(DocId, DocVersion)>, BulkInsertError>),
}

/// Lock ordering invariant: ALWAYS acquire `WriteCombiner::state` BEFORE `Slot::state` whenever
/// both locks are needed. Never acquire `WriteCombiner::state` while holding `Slot::state`.
struct Slot {
    state: Mutex<SlotInner>,
    ready: Condvar,
    doc_count: usize,
    is_bulk: bool,
}

struct SlotInner {
    payload: Option<OpPayload>,
    cancelled: bool,
    dequeued: bool,
    promoted_to_leader: bool,
    outcome: Option<OpOutcome>,
}

impl Slot {
    fn new(payload: OpPayload, doc_count: usize, is_bulk: bool) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(SlotInner {
                payload: Some(payload),
                cancelled: false,
                dequeued: false,
                promoted_to_leader: false,
                outcome: None,
            }),
            ready: Condvar::new(),
            doc_count,
            is_bulk,
        })
    }

    fn deliver(&self, outcome: OpOutcome) {
        let mut inner = self.state.lock();
        inner.outcome = Some(outcome);
        drop(inner);
        self.ready.notify_one();
    }

    fn take_outcome(&self) -> Option<OpOutcome> {
        self.state.lock().outcome.take()
    }
}

enum WaitEvent {
    Done(OpOutcome),
    BecameLeader,
    TimedOut,
}

/// RAII guard for the active combiner leader. On any early return or panic unwind where leadership
/// was not explicitly handed off, cancels `own_slot` if it is still queued (so unwinding can never
/// promote the panicking thread's own slot and brick the combiner) and promotes the next
/// non-cancelled waiter (or clears `leader_active = false` if no waiters remain).
struct LeaderGuard<'a> {
    combiner: &'a WriteCombiner,
    own_slot: &'a Arc<Slot>,
    active: bool,
}

impl<'a> LeaderGuard<'a> {
    fn new(combiner: &'a WriteCombiner, own_slot: &'a Arc<Slot>) -> Self {
        Self { combiner, own_slot, active: true }
    }

    /// Record wave stats and hand off leadership under a single `combiner.state` acquisition.
    /// Returns the next promoted leader's slot (to notify after releasing `combiner.state`), if any.
    fn finish_and_handoff(&mut self, batch_ops: usize, ended_at: Instant) -> Option<Arc<Slot>> {
        self.active = false;
        let mut state = self.combiner.state.lock();
        state.last_batch_ops = batch_ops;
        state.last_batch_ended = Some(ended_at);
        promote_next_or_clear_locked(&mut state)
    }

    /// Hand off leadership without overwriting wave stats (e.g. on leader `WriterBusy`).
    fn handoff_only(&mut self) -> Option<Arc<Slot>> {
        self.active = false;
        let mut state = self.combiner.state.lock();
        promote_next_or_clear_locked(&mut state)
    }
}

impl Drop for LeaderGuard<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        let next = {
            let mut state = self.combiner.state.lock();
            let mut inner = self.own_slot.state.lock();
            if !inner.cancelled && !inner.dequeued {
                inner.cancelled = true;
                inner.payload = None;
                state.queued_ops = state.queued_ops.saturating_sub(1);
                state.queued_docs = state.queued_docs.saturating_sub(self.own_slot.doc_count);
            }
            drop(inner);
            promote_next_or_clear_locked(&mut state)
        };
        if let Some(slot) = next {
            slot.ready.notify_one();
        }
    }
}

/// Find the next non-cancelled waiting slot (singles first, then bulks) and promote it to leader,
/// or clear `state.leader_active = false` if no waiters remain.
///
/// Caller holds `combiner.state`. Does NOT notify the condvar while holding the lock.
fn promote_next_or_clear_locked(state: &mut CombinerState) -> Option<Arc<Slot>> {
    for queue in [&mut state.singles, &mut state.bulks] {
        while let Some(front) = queue.front() {
            let mut inner = front.state.lock();
            if inner.cancelled {
                drop(inner);
                queue.pop_front();
                continue;
            }
            inner.promoted_to_leader = true;
            drop(inner);
            return Some(Arc::clone(front));
        }
    }
    state.leader_active = false;
    None
}

/// RAII guard over drained slots that have already been marked `dequeued = true`.
/// If the leader panics before delivering outcomes, every undelivered follower slot receives a
/// storage error and is woken rather than hanging forever.
struct DrainedBatchGuard {
    slots: Vec<Arc<Slot>>,
}

impl DrainedBatchGuard {
    fn new(slots: Vec<Arc<Slot>>) -> Self {
        Self { slots }
    }

    fn take_slots(&mut self) -> Vec<Arc<Slot>> {
        std::mem::take(&mut self.slots)
    }
}

impl Drop for DrainedBatchGuard {
    fn drop(&mut self) {
        for slot in self.slots.drain(..) {
            let err = StorageError::Database("write combiner leader panicked".into());
            let outcome = if slot.is_bulk {
                OpOutcome::Bulk(Err(BulkInsertError::transaction(err)))
            } else {
                OpOutcome::Single(Err(err))
            };
            slot.deliver(outcome);
        }
    }
}

/// Per-document validated Phase 1 state for an operation, ready for Phase 2 apply.
struct ValidatedDoc<'a> {
    doc: &'a Document,
    checked: CheckedInsert,
    planned_indexes: Option<(usize, PlannedInsertIndexes)>,
    prepared_fresh: Option<kimmy_core::merge_state::PreparedFreshInsert<'a>>,
}

/// Per-bulk-op outcome inside [`Engine::execute_bulk_in_batch`] before commit.
type BulkBatchOutcome =
    std::result::Result<(Vec<(DocId, DocVersion)>, Vec<OplogEntry>), BulkInsertError>;

/// Phase 1 + Phase 2 outcome for a single drained operation before transaction commit.
enum StagedOp {
    /// Failed deterministically in Phase 1 with zero redb mutations and zero HLC stamps minted.
    Rejected(OpOutcome),
    /// Applied in Phase 2; awaiting `txn.commit()`.
    Applied(OpOutcome),
}

/// Prepare a single document off-lock (steps 1–6 of `check_insert`).
fn prepare_doc_off_lock(caps_apply: bool, doc: Document) -> Result<PreparedDoc> {
    let (id, id_value) = match doc.get(ID_FIELD) {
        Some(value) => (DocId::try_from_bson(value)?, value.clone()),
        None => {
            let id = DocId::generate();
            let value = id.to_bson();
            (id, value)
        }
    };
    if caps_apply {
        kimmy_core::limits::check_id(&id)?;
    }
    let doc = with_id_first(doc, id_value);
    let key = doc_key(&id)?;
    let body = bson::serialize_to_vec(&doc)?;
    if caps_apply {
        kimmy_core::limits::check_document(body.len())?;
    }
    Ok(PreparedDoc { id, key, doc, body })
}

/// Prepare a bulk batch off-lock, stopping at the first pure-input error (later documents can
/// never be reached before an earlier pure-input error, while earlier documents must still be
/// checked against stored state inside the transaction to preserve exact error-index ordering).
fn prepare_docs_off_lock(caps_apply: bool, docs: Vec<Document>) -> Vec<Result<PreparedDoc>> {
    let mut out = Vec::with_capacity(docs.len());
    for doc in docs {
        match prepare_doc_off_lock(caps_apply, doc) {
            Ok(prepared) => out.push(Ok(prepared)),
            Err(e) => {
                out.push(Err(e));
                break;
            }
        }
    }
    out
}

/// Clone a shared transaction-level `StorageError` (`Stopping`, `Halted`, `OutcomeUnknown`, I/O)
/// so every affected caller in a combined wave receives the exact error variant.
fn clone_shared_error(err: &StorageError) -> StorageError {
    match err {
        StorageError::OutcomeUnknown(s) => StorageError::OutcomeUnknown(s.clone()),
        StorageError::Stopping(reason) => StorageError::Stopping(*reason),
        StorageError::Halted(s) => StorageError::Halted(s.clone()),
        StorageError::Database(s) => StorageError::Database(s.clone()),
        StorageError::Transaction(s) => StorageError::Transaction(s.clone()),
        StorageError::Corrupt(s) => StorageError::Corrupt(s.clone()),
        StorageError::Io(e) => StorageError::Io(std::io::Error::new(e.kind(), e.to_string())),
        StorageError::WriterBusy { waited } => StorageError::WriterBusy { waited: *waited },
        other => StorageError::Database(other.to_string()),
    }
}

fn shared_error_outcome(is_bulk: bool, err: &StorageError) -> OpOutcome {
    let cloned = clone_shared_error(err);
    if is_bulk {
        OpOutcome::Bulk(Err(BulkInsertError::transaction(cloned)))
    } else {
        OpOutcome::Single(Err(cloned))
    }
}

#[cfg(test)]
mod panic_hook {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use crate::Engine;

    static PANIC_IN_BATCH_ENGINE: AtomicUsize = AtomicUsize::new(0);
    static PANIC_BEFORE_DRAIN_ENGINE: AtomicUsize = AtomicUsize::new(0);

    pub(super) fn arm_leader_panic_in_batch(engine: &Engine) {
        PANIC_IN_BATCH_ENGINE.store(std::ptr::from_ref(engine) as usize, Ordering::SeqCst);
    }

    pub(super) fn arm_leader_panic_before_drain(engine: &Engine) {
        PANIC_BEFORE_DRAIN_ENGINE.store(std::ptr::from_ref(engine) as usize, Ordering::SeqCst);
    }

    pub(super) fn maybe_panic_before_drain(engine: &Engine) {
        let addr = std::ptr::from_ref(engine) as usize;
        if PANIC_BEFORE_DRAIN_ENGINE
            .compare_exchange(addr, 0, Ordering::SeqCst, Ordering::Relaxed)
            .is_ok()
        {
            panic!("test-injected combiner leader panic before drain");
        }
    }

    pub(super) fn maybe_panic_in_batch(engine: &Engine) {
        let addr = std::ptr::from_ref(engine) as usize;
        if PANIC_IN_BATCH_ENGINE
            .compare_exchange(addr, 0, Ordering::SeqCst, Ordering::Relaxed)
            .is_ok()
        {
            panic!("test-injected combiner leader panic");
        }
    }
}

impl Engine {
    /// Submit a single-document insert through [`WriteCombiner`].
    pub(crate) fn submit_combined_insert(
        &self,
        coll: &CollectionMeta,
        doc: Document,
    ) -> Result<(DocId, DocVersion)> {
        // Off-lock parallel CPU prep on caller's own thread.
        let prepared = prepare_doc_off_lock(self.caps_apply(), doc);
        let slot = Slot::new(OpPayload::Single { coll: coll.clone(), doc: prepared }, 1, false);
        match self.submit_combined_slot(slot) {
            OpOutcome::Single(res) => res,
            OpOutcome::Bulk(_) => unreachable!("single slot always returns single outcome"),
        }
    }

    /// Submit a multi-document bulk insert through [`WriteCombiner`].
    pub(crate) fn submit_combined_insert_many(
        &self,
        coll: &CollectionMeta,
        docs: Vec<Document>,
    ) -> std::result::Result<Vec<(DocId, DocVersion)>, BulkInsertError> {
        if docs.is_empty() {
            return Ok(Vec::new());
        }
        let doc_count = docs.len();
        // Off-lock parallel CPU prep on caller's own thread.
        let prepared = prepare_docs_off_lock(self.caps_apply(), docs);
        let slot =
            Slot::new(OpPayload::Bulk { coll: coll.clone(), docs: prepared }, doc_count, true);
        match self.submit_combined_slot(slot) {
            OpOutcome::Bulk(res) => res,
            OpOutcome::Single(_) => unreachable!("bulk slot always returns bulk outcome"),
        }
    }

    /// Enqueue `slot`, wait as a follower or run as leader, and return its outcome.
    fn submit_combined_slot(&self, slot: Arc<Slot>) -> OpOutcome {
        let enqueued_at = Instant::now();
        let budget = write_wait_budget();
        let deadline = budget.and_then(|b| enqueued_at.checked_add(b));

        // Track active writer BEFORE enqueueing so non-combinable writers and tests observe
        // every queued combiner caller, and release strictly on exit via RAII.
        let _active_guard = self.enter_active_writer();

        let combiner = self.combiner();
        let is_leader = {
            let mut state = combiner.state.lock();
            if slot.is_bulk {
                state.bulks.push_back(Arc::clone(&slot));
            } else {
                state.singles.push_back(Arc::clone(&slot));
            }
            state.queued_ops += 1;
            state.queued_docs += slot.doc_count;

            if !state.leader_active {
                state.leader_active = true;
                true
            } else {
                // Wake a lingering leader immediately if we reached the wave target or doc cap.
                if (state.last_batch_ops > 1 && state.queued_ops >= state.last_batch_ops)
                    || state.queued_docs >= MAX_COMBINED_DOCS
                {
                    combiner.leader_wake.notify_one();
                }
                false
            }
        };

        if is_leader {
            return self.run_combiner_leader(&slot);
        }

        // Follower path: wait on our private slot condvar inside `blocking(...)`, honoring
        // `write_wait_budget()` only until a leader dequeues our slot.
        match self.wait_as_follower(&slot, deadline) {
            WaitEvent::Done(outcome) => outcome,
            WaitEvent::BecameLeader => self.run_combiner_leader(&slot),
            WaitEvent::TimedOut => {
                let waited = enqueued_at.elapsed();
                self.record_writer_wait(waited);
                meter_writer_wait(waited);
                self.record_writer_wait_timeout();
                warn!(
                    waited_ms = waited.as_millis() as u64,
                    caller = if slot.is_bulk {
                        WriterHolder::Bulk.label()
                    } else {
                        WriterHolder::Write.label()
                    },
                    "a combined write gave up waiting for the storage writer; another transaction \
                     held it for the whole wait"
                );
                let err = StorageError::WriterBusy { waited };
                if slot.is_bulk {
                    OpOutcome::Bulk(Err(BulkInsertError::transaction(err)))
                } else {
                    OpOutcome::Single(Err(err))
                }
            }
        }
    }

    fn wait_as_follower(&self, slot: &Arc<Slot>, deadline: Option<Instant>) -> WaitEvent {
        let combiner = self.combiner();
        blocking(|| {
            loop {
                let timed_out = {
                    let mut inner = slot.state.lock();
                    loop {
                        if let Some(outcome) = inner.outcome.take() {
                            return WaitEvent::Done(outcome);
                        }
                        if inner.promoted_to_leader {
                            inner.promoted_to_leader = false;
                            return WaitEvent::BecameLeader;
                        }
                        if inner.dequeued {
                            // Once dequeued by a leader, wait unconditionally for commit outcome.
                            slot.ready.wait(&mut inner);
                            continue;
                        }
                        match deadline {
                            Some(d) => {
                                if slot.ready.wait_until(&mut inner, d).timed_out() {
                                    break true;
                                }
                            }
                            None => {
                                slot.ready.wait(&mut inner);
                            }
                        }
                    }
                };

                if timed_out {
                    // Re-check and cancel under strict lock order (`combiner.state` -> `slot.state`)
                    // so cancellation can never race with dequeue or leader promotion.
                    let mut state = combiner.state.lock();
                    let mut inner = slot.state.lock();
                    if let Some(outcome) = inner.outcome.take() {
                        return WaitEvent::Done(outcome);
                    }
                    if inner.promoted_to_leader {
                        inner.promoted_to_leader = false;
                        return WaitEvent::BecameLeader;
                    }
                    if inner.dequeued {
                        // Leader dequeued us right as our timer fired; wait for commit outcome.
                        continue;
                    }
                    inner.cancelled = true;
                    inner.payload = None;
                    state.queued_ops = state.queued_ops.saturating_sub(1);
                    state.queued_docs = state.queued_docs.saturating_sub(slot.doc_count);
                    return WaitEvent::TimedOut;
                }
            }
        })
    }

    /// Execute combined waves until `own_slot` has produced its outcome, then hand off leadership
    /// to the next queued waiter (if any).
    fn run_combiner_leader(&self, own_slot: &Arc<Slot>) -> OpOutcome {
        let combiner = self.combiner();
        let mut leader_guard = LeaderGuard::new(combiner, own_slot);
        let mut continuation = false;

        loop {
            // If our own slot was somehow already completed, hand off and return.
            if let Some(outcome) = own_slot.take_outcome() {
                if let Some(next) = leader_guard.handoff_only() {
                    next.ready.notify_one();
                }
                return outcome;
            }

            // Phase A: Adaptive micro-linger BEFORE acquiring `writer_gate` (0 µs for solo writes,
            // continuation waves, or when a deferred bulk is due to drain).
            if !continuation {
                self.adaptive_micro_linger();
            }

            // Phase B: Acquire a `WriteTxn` via `Engine::begin_write_for_combiner` BEFORE draining
            // queues, so any writers arriving while we wait on `writer_gate` ride in this wave.
            let initial_holder =
                if own_slot.is_bulk { WriterHolder::Bulk } else { WriterHolder::Write };
            let mut txn = match self.begin_write_for_combiner(initial_holder) {
                Ok(txn) => txn,
                Err(StorageError::WriterBusy { waited }) => {
                    // Only this leader's budget expired; leave followers untouched in FIFO order
                    // and hand off leadership to the next queued waiter.
                    let next = {
                        let mut state = combiner.state.lock();
                        let mut inner = own_slot.state.lock();
                        if !inner.cancelled && !inner.dequeued {
                            inner.cancelled = true;
                            inner.payload = None;
                            state.queued_ops = state.queued_ops.saturating_sub(1);
                            state.queued_docs =
                                state.queued_docs.saturating_sub(own_slot.doc_count);
                        }
                        drop(inner);
                        leader_guard.active = false;
                        promote_next_or_clear_locked(&mut state)
                    };
                    if let Some(next_slot) = next {
                        next_slot.ready.notify_one();
                    }
                    let err = StorageError::WriterBusy { waited };
                    return if own_slot.is_bulk {
                        OpOutcome::Bulk(Err(BulkInsertError::transaction(err)))
                    } else {
                        OpOutcome::Single(Err(err))
                    };
                }
                Err(err) => {
                    // Engine is stopping, halted, or failed to open a write transaction:
                    // drain all currently queued slots and fail them promptly.
                    let all_slots = {
                        let mut state = combiner.state.lock();
                        let drained = drain_all_for_failure_locked(&mut state);
                        leader_guard.active = false;
                        state.leader_active = false;
                        drained
                    };
                    let mut own_outcome = None;
                    for slot in all_slots {
                        let outcome = shared_error_outcome(slot.is_bulk, &err);
                        if Arc::ptr_eq(&slot, own_slot) {
                            own_outcome = Some(outcome);
                        } else {
                            slot.deliver(outcome);
                        }
                    }
                    return own_outcome
                        .unwrap_or_else(|| shared_error_outcome(own_slot.is_bulk, &err));
                }
            };

            #[cfg(test)]
            panic_hook::maybe_panic_before_drain(self);

            // Phase C: Drain the batch (singles first with bounded bulk anti-starvation).
            let (drained_slots, payloads, has_bulk) = {
                let mut state = combiner.state.lock();
                drain_batch_locked(&mut state)
            };
            let batch_ops = drained_slots.len();
            if batch_ops == 0 {
                debug_assert!(batch_ops > 0, "combiner leader drained an empty batch");
                let _ = txn.abort();
                if let Some(outcome) = own_slot.take_outcome() {
                    if let Some(next) = leader_guard.handoff_only() {
                        next.ready.notify_one();
                    }
                    return outcome;
                }
                let still_queued = {
                    let inner = own_slot.state.lock();
                    !inner.cancelled && !inner.dequeued && inner.payload.is_some()
                };
                if !still_queued {
                    if let Some(next) = leader_guard.handoff_only() {
                        next.ready.notify_one();
                    }
                    let err = StorageError::Database("combiner leader lost its own slot".into());
                    return shared_error_outcome(own_slot.is_bulk, &err);
                }
                continuation = true;
                continue;
            }
            let mut batch_guard = DrainedBatchGuard::new(drained_slots);

            // Attribute the hold accurately (`Bulk` if any bulk op is included, `Write` otherwise).
            txn.set_holder(if has_bulk { WriterHolder::Bulk } else { WriterHolder::Write });

            #[cfg(test)]
            panic_hook::maybe_panic_in_batch(self);

            // Phase D: Execute every op with 2-phase zero-mutation isolation over one `BulkWriteTables`.
            let (staged, entries, succeeded_ops) = self.execute_combined_batch(&txn, payloads);

            // Phase E: Commit (or abort if 0 ops succeeded), publish, hand off, and wake followers.
            let final_outcomes: Vec<OpOutcome> = if succeeded_ops == 0 {
                let _ = txn.abort();
                staged
                    .into_iter()
                    .map(|s| match s {
                        StagedOp::Rejected(o) | StagedOp::Applied(o) => o,
                    })
                    .collect()
            } else {
                txn.set_combined_inline(succeeded_ops as u64);
                match txn.commit() {
                    Ok(()) => {
                        // Publish ALL oplog entries in exact HLC order BEFORE waking any caller!
                        if !entries.is_empty() {
                            self.publish(entries);
                        }
                        staged
                            .into_iter()
                            .map(|s| match s {
                                StagedOp::Rejected(o) | StagedOp::Applied(o) => o,
                            })
                            .collect()
                    }
                    Err(commit_err) => {
                        // Commit failed (e.g. `OutcomeUnknown` on sync_data failure):
                        // do NOT publish entries; applied ops receive the commit error while
                        // Phase 1 rejected ops keep their deterministic rejection error.
                        staged
                            .into_iter()
                            .enumerate()
                            .map(|(idx, s)| match s {
                                StagedOp::Rejected(o) => o,
                                StagedOp::Applied(_) => shared_error_outcome(
                                    batch_guard.slots[idx].is_bulk,
                                    &commit_err,
                                ),
                            })
                            .collect()
                    }
                }
            };

            let ended_at = Instant::now();
            let slots = batch_guard.take_slots();
            let own_in_batch = slots.iter().any(|s| Arc::ptr_eq(s, own_slot));

            // Update adaptive linger stats and, if our own op completed in this wave, hand off
            // leadership BEFORE waking followers so woken callers immediately see fresh state.
            let next_leader = if own_in_batch {
                leader_guard.finish_and_handoff(batch_ops, ended_at)
            } else {
                let mut state = combiner.state.lock();
                state.last_batch_ops = batch_ops;
                state.last_batch_ended = Some(ended_at);
                None
            };
            if let Some(next_slot) = next_leader {
                next_slot.ready.notify_one();
            }

            let mut own_outcome = None;
            for (slot, outcome) in slots.into_iter().zip(final_outcomes) {
                if Arc::ptr_eq(&slot, own_slot) {
                    own_outcome = Some(outcome);
                } else {
                    slot.deliver(outcome);
                }
            }

            if let Some(outcome) = own_outcome {
                return outcome;
            }
            // Otherwise our own slot is still queued (e.g. a bulk op deferred behind singles);
            // keep leadership and run the next wave immediately without lingering.
            continuation = true;
        }
    }

    /// Adaptive micro-linger before `begin_write_for_combiner`:
    /// - Solo writer (`queued_ops == 1` and (`last_batch_ops <= 1` or > 10 ms idle)): `0 µs`!
    /// - Deferred bulk due (`bulk_skipped_waves >= 1`): `0 µs`!
    /// - Recent concurrency (`queued_ops < last_batch_ops` and `last_batch_ops > 1` within 10 ms):
    ///   wait on `leader_wake` up to `min(window, 350 µs)` (also capped by `write_wait_budget()`),
    ///   waking immediately when `queued_ops >= last_batch_ops`, `queued_docs >= MAX_COMBINED_DOCS`,
    ///   `writes_closed`, `halted`, or `!combiner_enabled`.
    fn adaptive_micro_linger(&self) {
        let combiner = self.combiner();
        let mut state = combiner.state.lock();
        if state.bulk_skipped_waves >= 1 {
            return;
        }
        let recent =
            state.last_batch_ended.is_some_and(|at| at.elapsed() <= RECENT_CONCURRENCY_WINDOW);
        if state.last_batch_ops <= 1 || !recent {
            return;
        }
        if state.queued_ops >= state.last_batch_ops || state.queued_docs >= MAX_COMBINED_DOCS {
            return;
        }
        let Some(window) = state.window else {
            return;
        };
        let mut linger = window.min(MAX_LINGER);
        if let Some(remaining) = write_wait_budget() {
            linger = linger.min(remaining);
        }
        if linger.is_zero() {
            return;
        }
        let Some(deadline) = Instant::now().checked_add(linger) else {
            return;
        };
        blocking(|| {
            while state.queued_ops < state.last_batch_ops
                && state.queued_docs < MAX_COMBINED_DOCS
                && !self.is_writes_closed()
                && !self.is_halted()
                && self.combiner_enabled()
                && state.window.is_some()
            {
                if combiner.leader_wake.wait_until(&mut state, deadline).timed_out() {
                    break;
                }
            }
        });
    }

    /// Execute all drained operations inside a single `WriteTxn` over one `BulkWriteTables<'txn>`
    /// with strict 2-phase zero-mutation per-request error isolation.
    fn execute_combined_batch(
        &self,
        txn: &WriteTxn<'_>,
        payloads: Vec<OpPayload>,
    ) -> (Vec<StagedOp>, Vec<OplogEntry>, usize) {
        let mut tables = match BulkWriteTables::open_for_write(txn) {
            Ok(t) => t,
            Err(e) => {
                let staged = payloads
                    .into_iter()
                    .map(|p| {
                        let is_bulk = matches!(p, OpPayload::Bulk { .. });
                        StagedOp::Applied(shared_error_outcome(is_bulk, &e))
                    })
                    .collect();
                return (staged, Vec::new(), 0);
            }
        };

        let mut staged: Vec<StagedOp> = Vec::with_capacity(payloads.len());
        let mut entries: Vec<OplogEntry> = Vec::new();
        let mut succeeded_ops: usize = 0;

        let mut iter = payloads.into_iter();
        while let Some(payload) = iter.next() {
            match payload {
                OpPayload::Single { coll, doc } => {
                    match self.execute_single_in_batch(txn, &mut tables, &coll, doc) {
                        Ok(Ok((id, version, entry))) => {
                            entries.push(entry);
                            succeeded_ops += 1;
                            staged.push(StagedOp::Applied(OpOutcome::Single(Ok((id, version)))));
                        }
                        Ok(Err(phase1_err)) => {
                            staged.push(StagedOp::Rejected(OpOutcome::Single(Err(phase1_err))));
                        }
                        Err(phase2_err) => {
                            // Catastrophic Phase 2 storage error: discard the transaction.
                            drop(tables);
                            fail_all_applied_on_phase2_error(&mut staged, false, iter, &phase2_err);
                            return (staged, Vec::new(), 0);
                        }
                    }
                }
                OpPayload::Bulk { coll, docs } => {
                    match self.execute_bulk_in_batch(txn, &mut tables, &coll, docs) {
                        Ok(Ok((ids, op_entries))) => {
                            entries.extend(op_entries);
                            succeeded_ops += 1;
                            staged.push(StagedOp::Applied(OpOutcome::Bulk(Ok(ids))));
                        }
                        Ok(Err(phase1_err)) => {
                            staged.push(StagedOp::Rejected(OpOutcome::Bulk(Err(phase1_err))));
                        }
                        Err(phase2_err) => {
                            drop(tables);
                            fail_all_applied_on_phase2_error(&mut staged, true, iter, &phase2_err);
                            return (staged, Vec::new(), 0);
                        }
                    }
                }
            }
        }

        if succeeded_ops > 0
            && let Err(finish_err) = tables.finish(txn)
        {
            // `tables.finish` failed: discard the transaction; all Applied ops fail with
            // `finish_err` while Rejected ops keep their deterministic Phase 1 error.
            for slot_staged in &mut staged {
                if let StagedOp::Applied(outcome) = slot_staged {
                    let is_bulk = matches!(outcome, OpOutcome::Bulk(_));
                    *outcome = shared_error_outcome(is_bulk, &finish_err);
                }
            }
            return (staged, Vec::new(), 0);
        }

        (staged, entries, succeeded_ops)
    }

    /// Execute one single-document insert inside a combined batch.
    ///
    /// Returns:
    /// - `Ok(Ok(...))` on success (Phase 1 & Phase 2 succeeded),
    /// - `Ok(Err(e))` on Phase 1 rejection (ZERO redb mutations, ZERO HLC stamps minted),
    /// - `Err(e)` on catastrophic Phase 2 storage error (caller must abort the transaction).
    fn execute_single_in_batch<'txn>(
        &self,
        txn: &'txn WriteTxn<'_>,
        tables: &mut BulkWriteTables<'txn>,
        coll: &CollectionMeta,
        prepared: Result<PreparedDoc>,
    ) -> Result<Result<(DocId, DocVersion, OplogEntry)>> {
        // Phase 1 (READ-ONLY — zero redb mutations, zero HLC stamps minted).
        let prepared = match prepared {
            Ok(p) => p,
            Err(e) => return Ok(Err(e)),
        };
        if let Err(e) = self.check_validation(coll, None, &prepared.doc) {
            return Ok(Err(e));
        }
        let prior_meta = match probe_existing_for_insert(
            tables,
            coll,
            &prepared.key,
            &prepared.doc,
            &prepared.id,
        ) {
            Ok(m) => m,
            Err(e) => return Ok(Err(e)),
        };
        let planned_indexes = match tables.plan_indexes_for_insert(
            self,
            txn,
            coll,
            &prepared.doc,
            &prepared.key,
            None,
        ) {
            Ok(p) => p,
            Err(e) => return Ok(Err(e)),
        };
        let prepared_fresh = if coll.merge_policy == MergePolicy::Field {
            let writer = match self.field_writer(coll) {
                Ok(w) => w,
                Err(e) => return Ok(Err(e)),
            };
            match field_write::validate_insert(writer, prior_meta.as_deref(), &prepared.doc) {
                Ok(p) => p,
                Err(e) => return Ok(Err(e)),
            }
        } else {
            None
        };

        // Phase 2 (APPLY — guaranteed to succeed barring catastrophic redb I/O error).
        if let Some((cache_pos, planned)) = planned_indexes {
            tables.apply_planned_indexes_for_insert(coll, cache_pos, &prepared.key, planned)?;
        }
        let checked =
            CheckedInsert { id: prepared.id, key: prepared.key, body: prepared.body, prior_meta };
        let mode = match prepared_fresh {
            Some(prepared) => InsertMode::PreparedFresh(prepared),
            None => InsertMode::Plain,
        };
        let (id, entry, version) =
            self.write_insert(txn, tables, coll, &prepared.doc, checked, mode)?;
        Ok(Ok((id, version, entry)))
    }

    /// Execute one bulk `insert_many` inside a combined batch (all-or-nothing isolation).
    ///
    /// Returns:
    /// - `Ok(Ok(...))` on full batch success,
    /// - `Ok(Err(BulkInsertError))` on Phase 1 rejection (ZERO redb mutations, ZERO HLC stamps),
    /// - `Err(StorageError)` on catastrophic Phase 2 storage error (caller must abort txn).
    fn execute_bulk_in_batch<'txn>(
        &self,
        txn: &'txn WriteTxn<'_>,
        tables: &mut BulkWriteTables<'txn>,
        coll: &CollectionMeta,
        prepared_docs: Vec<Result<PreparedDoc>>,
    ) -> Result<BulkBatchOutcome> {
        let len = prepared_docs.len();
        let mut seen_ids: HashSet<Vec<u8>> = HashSet::with_capacity(len);
        let has_unique = match tables.has_unique_index(txn, coll) {
            Ok(u) => u,
            Err(e) => return Ok(Err(BulkInsertError::transaction(e))),
        };
        let mut seen_unique_keys: Option<HashSet<(u32, Vec<u8>)>> =
            (has_unique && len > 1).then(|| HashSet::with_capacity(len));

        // Phase 1a (READ-ONLY): pure-input errors, validation, DOCS + intra-batch `_id` uniqueness,
        // and secondary index keyability + uniqueness (against INDEX_ENTRIES + intra-batch unique).
        // Separate `docs` storage so `ValidatedDoc<'_>` can borrow `&Document` in Phase 1b & 2.
        let mut docs_owned: Vec<Document> = Vec::with_capacity(len);
        let mut stage1: Vec<(CheckedInsert, Option<(usize, PlannedInsertIndexes)>)> =
            Vec::with_capacity(len);

        for (index, item) in prepared_docs.into_iter().enumerate() {
            let prepared = match item {
                Ok(p) => p,
                Err(source) => return Ok(Err(BulkInsertError { index: Some(index), source })),
            };
            if let Err(source) = self.check_validation(coll, None, &prepared.doc) {
                return Ok(Err(BulkInsertError { index: Some(index), source }));
            }
            let prior_meta = match probe_existing_for_insert(
                tables,
                coll,
                &prepared.key,
                &prepared.doc,
                &prepared.id,
            ) {
                Ok(m) => m,
                Err(source) => return Ok(Err(BulkInsertError { index: Some(index), source })),
            };
            if !seen_ids.insert(prepared.key.clone()) {
                let named = prepared
                    .doc
                    .get(ID_FIELD)
                    .map_or_else(|| prepared.id.to_string(), ToString::to_string);
                return Ok(Err(BulkInsertError {
                    index: Some(index),
                    source: CoreError::DuplicateKey(named).into(),
                }));
            }
            let planned_indexes = match tables.plan_indexes_for_insert(
                self,
                txn,
                coll,
                &prepared.doc,
                &prepared.key,
                seen_unique_keys.as_mut(),
            ) {
                Ok(p) => p,
                Err(source) => return Ok(Err(BulkInsertError { index: Some(index), source })),
            };
            docs_owned.push(prepared.doc);
            stage1.push((
                CheckedInsert {
                    id: prepared.id,
                    key: prepared.key,
                    body: prepared.body,
                    prior_meta,
                },
                planned_indexes,
            ));
        }

        // Phase 1b (READ-ONLY): for `MergePolicy::Field`, validate every document's merge state
        // before mutating anything or minting any HLC stamp (preserves v0.70.1 error ordering
        // and ADR-208 non-minting).
        let mut validated: Vec<ValidatedDoc<'_>> = Vec::with_capacity(len);
        let field_writer = if coll.merge_policy == MergePolicy::Field {
            match self.field_writer(coll) {
                Ok(w) => Some(w),
                Err(source) => return Ok(Err(BulkInsertError { index: Some(0), source })),
            }
        } else {
            None
        };

        for (index, (doc, (checked, planned_indexes))) in docs_owned.iter().zip(stage1).enumerate()
        {
            let prepared_fresh = if let Some(writer) = field_writer {
                match field_write::validate_insert(writer, checked.prior_meta.as_deref(), doc) {
                    Ok(p) => p,
                    Err(source) => return Ok(Err(BulkInsertError { index: Some(index), source })),
                }
            } else {
                None
            };
            validated.push(ValidatedDoc { doc, checked, planned_indexes, prepared_fresh });
        }

        // Phase 2 (APPLY): write index entries, mint stamps in submission order, write DOCS/OPLOG.
        let mut ids = Vec::with_capacity(len);
        let mut entries = Vec::with_capacity(len);
        for item in validated {
            if let Some((cache_pos, planned)) = item.planned_indexes {
                tables.apply_planned_indexes_for_insert(
                    coll,
                    cache_pos,
                    &item.checked.key,
                    planned,
                )?;
            }
            let mode = match item.prepared_fresh {
                Some(prepared) => InsertMode::PreparedFresh(prepared),
                None => InsertMode::Plain,
            };
            let (id, entry, version) =
                self.write_insert(txn, tables, coll, item.doc, item.checked, mode)?;
            ids.push((id, version));
            entries.push(entry);
        }

        Ok(Ok((ids, entries)))
    }
}

/// Read-only `DOCS` probe for Phase 1 insert validation: returns `Err(DuplicateKey)` if a live
/// document occupies `key`, or `Ok(prior_meta)` if absent or tombstoned.
fn probe_existing_for_insert(
    tables: &BulkWriteTables<'_>,
    coll: &CollectionMeta,
    key: &[u8],
    doc: &Document,
    id: &DocId,
) -> Result<Option<Vec<u8>>> {
    let (occupied, prior_meta) = match tables.docs.get((coll.id.0, key))? {
        Some(raw) => {
            let bytes = raw.value();
            if codec::doc_record_is_live(bytes)? {
                (true, None)
            } else if coll.merge_policy == MergePolicy::Field {
                let meta = codec::decode_doc_record_with_meta(bytes)?.meta.ok_or_else(|| {
                    StorageError::Corrupt(
                        "a record of a field collection carries no merge state".into(),
                    )
                })?;
                (false, Some(meta))
            } else {
                (false, None)
            }
        }
        None => (false, None),
    };
    if occupied {
        let named = doc.get(ID_FIELD).map_or_else(|| id.to_string(), ToString::to_string);
        return Err(CoreError::DuplicateKey(named).into());
    }
    Ok(prior_meta)
}

/// Prune any cancelled slots at the front of `bulks` and report whether a live bulk is waiting.
fn has_live_bulk_locked(bulks: &mut VecDeque<Arc<Slot>>) -> bool {
    while let Some(front) = bulks.front() {
        if front.state.lock().cancelled {
            bulks.pop_front();
            continue;
        }
        return true;
    }
    false
}

/// Drain up to `MAX_COMBINED_OPS` / `MAX_COMBINED_DOCS` from `singles` first, then `bulks`,
/// marking every drained slot `dequeued = true`.
///
/// Bounded anti-starvation: if a previous wave drained zero bulks while a non-cancelled bulk was
/// waiting (`bulk_skipped_waves >= 1`), drain the head non-cancelled bulk first (then fill any
/// remaining op/doc budget with singles and further bulks) so bulks with `doc_count >= 1_000`
/// cannot starve under continuous single-insert traffic. Always drains at least 1 op if any
/// non-cancelled op exists.
fn drain_batch_locked(state: &mut CombinerState) -> (Vec<Arc<Slot>>, Vec<OpPayload>, bool) {
    let mut slots = Vec::with_capacity(state.queued_ops.min(MAX_COMBINED_OPS));
    let mut payloads = Vec::with_capacity(slots.capacity());
    let mut docs_in_batch = 0usize;
    let mut has_bulk = false;

    // 0. Bounded bulk anti-starvation: if a waiting bulk was skipped by the previous wave,
    // drain the head non-cancelled bulk first and fill any remaining room with singles.
    if state.bulk_skipped_waves >= 1 {
        while let Some(slot) = state.bulks.pop_front() {
            let mut inner = slot.state.lock();
            if inner.cancelled {
                continue;
            }
            inner.dequeued = true;
            let payload = inner.payload.take().expect("non-cancelled queued slot carries payload");
            drop(inner);
            state.queued_ops = state.queued_ops.saturating_sub(1);
            state.queued_docs = state.queued_docs.saturating_sub(slot.doc_count);
            docs_in_batch += slot.doc_count;
            has_bulk = true;
            slots.push(slot);
            payloads.push(payload);
            break;
        }
        state.bulk_skipped_waves = 0;
    }

    // 1. Drain singles first (W1 fairness), or fill remaining budget after a due bulk.
    while slots.len() < MAX_COMBINED_OPS && docs_in_batch < MAX_COMBINED_DOCS {
        let Some(slot) = state.singles.pop_front() else {
            break;
        };
        let mut inner = slot.state.lock();
        if inner.cancelled {
            continue;
        }
        inner.dequeued = true;
        let payload = inner.payload.take().expect("non-cancelled queued slot carries payload");
        drop(inner);
        state.queued_ops = state.queued_ops.saturating_sub(1);
        state.queued_docs = state.queued_docs.saturating_sub(slot.doc_count);
        docs_in_batch += slot.doc_count;
        slots.push(slot);
        payloads.push(payload);
    }

    // 2. Drain bulks while respecting MAX_COMBINED_OPS and MAX_COMBINED_DOCS (always taking at
    // least one op if `slots` is empty so oversized bulks still make forward progress).
    while slots.len() < MAX_COMBINED_OPS {
        let Some(front) = state.bulks.front() else {
            break;
        };
        let cancelled = front.state.lock().cancelled;
        if cancelled {
            state.bulks.pop_front();
            continue;
        }
        if !slots.is_empty() && docs_in_batch.saturating_add(front.doc_count) > MAX_COMBINED_DOCS {
            break;
        }
        let slot = state.bulks.pop_front().expect("checked front");
        let mut inner = slot.state.lock();
        if inner.cancelled {
            continue;
        }
        inner.dequeued = true;
        let payload = inner.payload.take().expect("non-cancelled queued slot carries payload");
        drop(inner);
        state.queued_ops = state.queued_ops.saturating_sub(1);
        state.queued_docs = state.queued_docs.saturating_sub(slot.doc_count);
        docs_in_batch += slot.doc_count;
        has_bulk = true;
        slots.push(slot);
        payloads.push(payload);
    }

    if has_bulk {
        state.bulk_skipped_waves = 0;
    } else if has_live_bulk_locked(&mut state.bulks) {
        state.bulk_skipped_waves = state.bulk_skipped_waves.saturating_add(1);
    } else {
        state.bulk_skipped_waves = 0;
    }

    (slots, payloads, has_bulk)
}

/// Drain every non-cancelled slot across both queues when `begin_write_for_combiner` fails with a
/// terminal engine error (`Stopping`, `Halted`, or database failure).
fn drain_all_for_failure_locked(state: &mut CombinerState) -> Vec<Arc<Slot>> {
    let mut out = Vec::with_capacity(state.queued_ops);
    for queue in [&mut state.singles, &mut state.bulks] {
        while let Some(slot) = queue.pop_front() {
            let mut inner = slot.state.lock();
            if inner.cancelled {
                continue;
            }
            inner.dequeued = true;
            inner.payload = None;
            drop(inner);
            out.push(slot);
        }
    }
    state.queued_ops = 0;
    state.queued_docs = 0;
    state.bulk_skipped_waves = 0;
    out
}

/// Convert all previously `Applied` ops, the failing op itself, and all remaining ops in the wave
/// to `phase2_err` while preserving any earlier deterministic Phase 1 `Rejected` errors.
fn fail_all_applied_on_phase2_error(
    staged: &mut Vec<StagedOp>,
    current_is_bulk: bool,
    remaining: impl Iterator<Item = OpPayload>,
    phase2_err: &StorageError,
) {
    for prev in staged.iter_mut() {
        if let StagedOp::Applied(outcome) = prev {
            let is_bulk = matches!(outcome, OpOutcome::Bulk(_));
            *outcome = shared_error_outcome(is_bulk, phase2_err);
        }
    }
    staged.push(StagedOp::Applied(shared_error_outcome(current_is_bulk, phase2_err)));
    for rem in remaining {
        let is_bulk = matches!(rem, OpPayload::Bulk { .. });
        staged.push(StagedOp::Applied(shared_error_outcome(is_bulk, phase2_err)));
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Barrier};
    use std::time::{Duration, Instant};

    use bson::doc;
    use kimmy_core::{
        DocId, Error as CoreError, MergePolicy, ValidationAction, ValidationLevel, ValidatorSpec,
    };

    use crate::combiner::{MAX_COMBINED_DOCS, panic_hook};
    use crate::{
        DurabilityClass, Engine, IndexField, StorageError, WalkScope, WriterHolder,
        with_write_wait_budget,
    };

    fn open_coalesced() -> (Arc<Engine>, tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let engine = Arc::new(Engine::open(&path).unwrap());
        engine.set_durability(DurabilityClass::Coalesced, Duration::from_millis(500));
        (engine, dir, path)
    }

    #[test]
    fn solo_insert_commits_immediately_with_zero_linger_and_exact_metrics() {
        let (engine, _dir, path) = open_coalesced();
        let coll = engine.create_collection("app", "items").unwrap();

        let c0 = engine.commits();
        let f0 = engine.fsyncs();
        let g0 = engine.grouped_commits();
        let dur_slot = WriterHolder::Durability.slot();
        let dh0 = engine.writer_hold().count[dur_slot];

        let started = Instant::now();
        let id = engine.insert(&coll, doc! { "_id": "solo-1", "v": 42 }).unwrap();
        let elapsed = started.elapsed();

        assert_eq!(id, DocId::String("solo-1".into()));
        assert!(elapsed < Duration::from_millis(100), "solo insert lingered: {elapsed:?}");
        assert_eq!(engine.commits() - c0, 1);
        assert_eq!(engine.fsyncs() - f0, 1);
        assert_eq!(engine.grouped_commits() - g0, 0);
        assert_eq!(engine.writer_hold().count[dur_slot] - dh0, 0);

        drop(engine);
        let reopened = Engine::open(&path).unwrap();
        let coll = reopened.get_collection("app", "items").unwrap();
        assert_eq!(reopened.get(&coll, &id).unwrap().unwrap().get_i32("v").unwrap(), 42);
    }

    #[test]
    fn sixteen_concurrent_inserts_combine_into_at_most_two_transactions_and_fsyncs() {
        let (engine, _dir, path) = open_coalesced();
        let coll = engine.create_collection("app", "c16").unwrap();

        let c0 = engine.commits();
        let f0 = engine.fsyncs();
        let g0 = engine.grouped_commits();
        let write_slot = WriterHolder::Write.slot();
        let holds0 = engine.writer_hold().count[write_slot];

        // Hold writer_gate briefly so all 16 threads enqueue together deterministically.
        let hold = engine.hold_writer(WriterHolder::Bulk);
        let barrier = Arc::new(Barrier::new(16));
        let mut handles = Vec::new();
        for i in 0..16i64 {
            let (engine, coll, barrier) = (Arc::clone(&engine), coll.clone(), Arc::clone(&barrier));
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                engine.insert(&coll, doc! { "_id": i, "n": i }).unwrap()
            }));
        }
        // Wait until all 16 callers have enqueued into the combiner.
        let deadline = Instant::now() + Duration::from_secs(5);
        while engine.combiner().state.lock().queued_ops < 16 {
            assert!(Instant::now() < deadline, "all 16 writers never queued");
            std::thread::sleep(Duration::from_millis(1));
        }
        drop(hold);

        for h in handles {
            h.join().unwrap();
        }

        let commits = engine.commits() - c0;
        let fsyncs = engine.fsyncs() - f0;
        let grouped = engine.grouped_commits() - g0;
        let write_holds = engine.writer_hold().count[write_slot] - holds0;

        assert_eq!(commits, 16);
        assert!(fsyncs <= 2, "expected <= 2 fsyncs for 16 concurrent inserts, got {fsyncs}");
        assert!(write_holds <= 2, "expected <= 2 redb transactions, got {write_holds}");
        assert_eq!(grouped, commits - fsyncs, "grouped must equal commits - fsyncs");

        drop(engine);
        let reopened = Engine::open(&path).unwrap();
        let coll = reopened.get_collection("app", "c16").unwrap();
        assert_eq!(reopened.count(&coll, WalkScope::Request).unwrap(), 16);
    }

    #[test]
    fn per_request_error_isolation_in_single_combined_transaction() {
        let (engine, _dir, path) = open_coalesced();
        engine.create_collection("app", "iso").unwrap();
        // Attach a schema validator requiring `score` to be a number >= 0.
        let spec = ValidatorSpec {
            schema: doc! {
                "type": "object",
                "required": ["score"],
                "properties": {
                    "score": { "type": "number", "minimum": 0 }
                }
            },
            level: ValidationLevel::Strict,
            action: ValidationAction::Error,
        };
        engine.set_validator("app", "iso", Some(spec)).unwrap();
        engine
            .create_index(
                "app",
                "iso",
                vec![IndexField::ascending("email")],
                true,
                Some("email_uniq".into()),
            )
            .unwrap();
        let coll = engine.get_collection("app", "iso").unwrap();

        // Seed existing doc for duplicate `_id` (#3) and existing unique email (#5).
        engine
            .insert(&coll, doc! { "_id": "dup-id", "email": "taken@example.com", "score": 1 })
            .unwrap();

        let c0 = engine.commits();
        let f0 = engine.fsyncs();
        let g0 = engine.grouped_commits();

        let hold = engine.hold_writer(WriterHolder::Bulk);
        let docs = vec![
            doc! { "_id": "ok-1", "email": "u1@example.com", "score": 10 },
            doc! { "_id": "ok-2", "email": "u2@example.com", "score": 20 },
            doc! { "_id": "dup-id", "email": "u3@example.com", "score": 30 }, // #3 dup _id
            doc! { "_id": "ok-4", "email": "u4@example.com", "score": 40 },
            doc! { "_id": "u5", "email": "taken@example.com", "score": 50 }, // #5 unique violation
            doc! { "_id": "ok-6", "email": "u6@example.com", "score": 60 },
            doc! { "_id": "bad-7", "email": "u7@example.com", "score": -5 }, // #7 validation error
            doc! { "_id": "ok-8", "email": "u8@example.com", "score": 80 },
        ];
        let mut handles = Vec::new();
        for (idx, d) in docs.into_iter().enumerate() {
            let (engine, coll) = (Arc::clone(&engine), coll.clone());
            handles.push(std::thread::spawn(move || (idx, engine.insert(&coll, d))));
        }

        let deadline = Instant::now() + Duration::from_secs(5);
        while engine.combiner().state.lock().queued_ops < 8 {
            assert!(Instant::now() < deadline, "all 8 writers never queued");
            std::thread::sleep(Duration::from_millis(1));
        }
        drop(hold);

        let mut results = Vec::new();
        for h in handles {
            results.push(h.join().unwrap());
        }
        results.sort_by_key(|(idx, _)| *idx);

        assert!(results[0].1.is_ok(), "#1 must succeed: {:?}", results[0].1);
        assert!(results[1].1.is_ok(), "#2 must succeed: {:?}", results[1].1);
        assert!(
            matches!(results[2].1, Err(StorageError::Core(CoreError::DuplicateKey(_)))),
            "#3 must fail with DuplicateKey: {:?}",
            results[2].1
        );
        assert!(results[3].1.is_ok(), "#4 must succeed: {:?}", results[3].1);
        assert!(
            matches!(results[4].1, Err(StorageError::Core(CoreError::UniqueViolation { .. }))),
            "#5 must fail with UniqueViolation: {:?}",
            results[4].1
        );
        assert!(results[5].1.is_ok(), "#6 must succeed: {:?}", results[5].1);
        assert!(
            matches!(results[6].1, Err(StorageError::Core(CoreError::DocumentInvalid { .. }))),
            "#7 must fail with DocumentInvalid: {:?}",
            results[6].1
        );
        assert!(results[7].1.is_ok(), "#8 must succeed: {:?}", results[7].1);

        // Exactly 5 succeeded ops in 1 transaction & 1 fsync.
        assert_eq!(engine.commits() - c0, 5);
        assert_eq!(engine.fsyncs() - f0, 1);
        assert_eq!(engine.grouped_commits() - g0, 4);

        drop(engine);
        let reopened = Engine::open(&path).unwrap();
        let coll = reopened.get_collection("app", "iso").unwrap();
        assert_eq!(reopened.count(&coll, WalkScope::Request).unwrap(), 6); // 1 seed + 5 ok
        for id in ["ok-1", "ok-2", "ok-4", "ok-6", "ok-8"] {
            assert!(reopened.get(&coll, &DocId::String(id.into())).unwrap().is_some());
        }
        for id in ["u5", "bad-7"] {
            assert!(reopened.get(&coll, &DocId::String(id.into())).unwrap().is_none());
        }
    }

    #[test]
    fn bulk_and_single_mix_with_all_or_nothing_bulk_isolation() {
        let (engine, _dir, path) = open_coalesced();
        engine.create_collection("app", "mix").unwrap();
        engine
            .create_index(
                "app",
                "mix",
                vec![IndexField::ascending("code")],
                true,
                Some("code_uniq".into()),
            )
            .unwrap();
        let coll = engine.get_collection("app", "mix").unwrap();
        engine.insert(&coll, doc! { "_id": "seed", "code": "COLLIDE" }).unwrap();

        let c0 = engine.commits();
        let f0 = engine.fsyncs();
        let g0 = engine.grouped_commits();

        let hold = engine.hold_writer(WriterHolder::Bulk);

        // 1 valid 50-doc bulk
        let good_bulk: Vec<_> = (0..50i64)
            .map(|i| doc! { "_id": format!("good-{i}"), "code": format!("G-{i}") })
            .collect();
        // 1 bad 50-doc bulk whose doc #37 collides on the unique index
        let bad_bulk: Vec<_> = (0..50i64)
            .map(|i| {
                let code = if i == 37 { "COLLIDE".to_string() } else { format!("B-{i}") };
                doc! { "_id": format!("bad-{i}"), "code": code }
            })
            .collect();

        let h_good = {
            let (e, c) = (Arc::clone(&engine), coll.clone());
            std::thread::spawn(move || e.insert_many(&c, good_bulk))
        };
        let h_bad = {
            let (e, c) = (Arc::clone(&engine), coll.clone());
            std::thread::spawn(move || e.insert_many(&c, bad_bulk))
        };
        let mut h_singles = Vec::new();
        for i in 0..4i64 {
            let (e, c) = (Arc::clone(&engine), coll.clone());
            h_singles.push(std::thread::spawn(move || {
                e.insert(&c, doc! { "_id": format!("s-{i}"), "code": format!("S-{i}") })
            }));
        }

        let deadline = Instant::now() + Duration::from_secs(5);
        while engine.combiner().state.lock().queued_ops < 6 {
            assert!(Instant::now() < deadline, "all 6 ops never queued");
            std::thread::sleep(Duration::from_millis(1));
        }
        drop(hold);

        let good_res = h_good.join().unwrap();
        let bad_res = h_bad.join().unwrap();
        assert_eq!(good_res.expect("good bulk must succeed").len(), 50);
        let bad_err = bad_res.expect_err("bad bulk must fail");
        assert_eq!(bad_err.index, Some(37), "bad bulk must pinpoint index 37: {bad_err:?}");
        assert!(
            matches!(bad_err.source, StorageError::Core(CoreError::UniqueViolation { .. })),
            "expected UniqueViolation: {bad_err:?}"
        );
        for h in h_singles {
            h.join().unwrap().expect("single insert must succeed");
        }

        // 1 valid bulk + 4 singles = 5 succeeded ops in 1 txn & 1 fsync.
        assert_eq!(engine.commits() - c0, 5);
        assert_eq!(engine.fsyncs() - f0, 1);
        assert_eq!(engine.grouped_commits() - g0, 4);

        drop(engine);
        let reopened = Engine::open(&path).unwrap();
        let coll = reopened.get_collection("app", "mix").unwrap();
        // 1 seed + 50 good bulk + 4 singles = 55; ZERO docs from bad bulk!
        assert_eq!(reopened.count(&coll, WalkScope::Request).unwrap(), 55);
        for i in 0..50i64 {
            assert!(
                reopened.get(&coll, &DocId::String(format!("bad-{i}"))).unwrap().is_none(),
                "bad bulk doc {i} leaked"
            );
        }
    }

    #[test]
    fn w1_fairness_drains_singles_first_and_caps_at_max_combined_docs() {
        let (engine, _dir, _path) = open_coalesced();
        let coll = engine.create_collection("app", "fair").unwrap();

        let hold = engine.hold_writer(WriterHolder::Bulk);

        // Enqueue 2 bulks of 600 docs each (= 1,200 docs > MAX_COMBINED_DOCS = 1,000)
        // plus 5 single-doc inserts.
        let make_bulk = |prefix: &'static str| -> Vec<bson::Document> {
            (0..600i64).map(|i| doc! { "_id": format!("{prefix}-{i}") }).collect()
        };
        let b1 = {
            let (e, c) = (Arc::clone(&engine), coll.clone());
            std::thread::spawn(move || e.insert_many_stamped(&c, make_bulk("b1")).unwrap())
        };
        let b2 = {
            let (e, c) = (Arc::clone(&engine), coll.clone());
            std::thread::spawn(move || e.insert_many_stamped(&c, make_bulk("b2")).unwrap())
        };
        // Wait for both bulks to enqueue first, THEN enqueue singles so singles arrive AFTER bulks.
        let deadline = Instant::now() + Duration::from_secs(5);
        while engine.combiner().state.lock().queued_ops < 2 {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(1));
        }

        let mut singles = Vec::new();
        for i in 0..5i64 {
            let (e, c) = (Arc::clone(&engine), coll.clone());
            singles.push(std::thread::spawn(move || {
                e.insert_stamped(&c, doc! { "_id": format!("s-{i}") }).unwrap()
            }));
        }
        while engine.combiner().state.lock().queued_ops < 7 {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(1));
        }

        let f0 = engine.fsyncs();
        let c0 = engine.commits();
        drop(hold);

        let b1_out = b1.join().unwrap();
        let b2_out = b2.join().unwrap();
        let single_stamps: Vec<_> = singles.into_iter().map(|h| h.join().unwrap().1).collect();

        // All 5 singles must have been stamped BEFORE the first doc of either bulk (W1 fairness).
        let max_single_stamp = *single_stamps.iter().max().unwrap();
        let min_bulk_stamp = b1_out[0].1.min(b2_out[0].1);
        assert!(
            max_single_stamp < min_bulk_stamp,
            "singles must drain before bulks: max_single={max_single_stamp:?} vs min_bulk={min_bulk_stamp:?}"
        );

        // 5 + 600 = 605 <= 1,000 fits in wave 1; adding the second 600-doc bulk would be 1,205 > 1,000,
        // so it must spill to wave 2 (exactly 2 fsyncs for 7 logical ops).
        assert_eq!(MAX_COMBINED_DOCS, 1_000);
        assert_eq!(engine.commits() - c0, 7);
        assert_eq!(engine.fsyncs() - f0, 2, "second 600-doc bulk must split into a second wave");
        assert_eq!(engine.count(&coll, WalkScope::Request).unwrap(), 1_205);
    }

    #[test]
    fn all_rejected_batch_commits_nothing() {
        let (engine, _dir, _path) = open_coalesced();
        let coll = engine.create_collection("app", "rej").unwrap();
        engine.insert(&coll, doc! { "_id": 1 }).unwrap();
        engine.insert(&coll, doc! { "_id": 2 }).unwrap();

        let c0 = engine.commits();
        let f0 = engine.fsyncs();
        let g0 = engine.grouped_commits();

        let hold = engine.hold_writer(WriterHolder::Bulk);
        let h1 = {
            let (e, c) = (Arc::clone(&engine), coll.clone());
            std::thread::spawn(move || e.insert(&c, doc! { "_id": 1 }))
        };
        let h2 = {
            let (e, c) = (Arc::clone(&engine), coll.clone());
            std::thread::spawn(move || e.insert(&c, doc! { "_id": 2 }))
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while engine.combiner().state.lock().queued_ops < 2 {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(1));
        }
        drop(hold);

        assert!(matches!(h1.join().unwrap(), Err(StorageError::Core(CoreError::DuplicateKey(_)))));
        assert!(matches!(h2.join().unwrap(), Err(StorageError::Core(CoreError::DuplicateKey(_)))));
        assert_eq!(engine.commits() - c0, 0, "all-rejected batch must commit nothing");
        assert_eq!(engine.fsyncs() - f0, 0, "all-rejected batch must fsync nothing");
        assert_eq!(engine.grouped_commits() - g0, 0);
    }

    #[test]
    fn durable_and_fixed_window_bypass_combiner() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let coll = engine.create_collection("app", "byp").unwrap();

        // Default is Durable -> combiner disabled.
        assert!(!engine.combiner_enabled());
        let (c0, f0, g0) = (engine.commits(), engine.fsyncs(), engine.grouped_commits());
        for i in 0..4i64 {
            engine.insert(&coll, doc! { "_id": i }).unwrap();
        }
        assert_eq!(engine.commits() - c0, 4);
        assert_eq!(engine.fsyncs() - f0, 4);
        assert_eq!(engine.grouped_commits() - g0, 0);

        // Coalesced enables combiner.
        engine.set_durability(DurabilityClass::Coalesced, Duration::from_millis(50));
        assert!(engine.combiner_enabled());

        // Fixed-window disables combiner (preserves barrier-race & swap-mint tests).
        engine.set_durability_fixed_window(Duration::from_millis(5));
        assert!(!engine.combiner_enabled());
        engine.insert(&coll, doc! { "_id": 100 }).unwrap();
        assert_eq!(engine.count(&coll, WalkScope::Request).unwrap(), 5);
    }

    #[test]
    fn shutdown_halt_timeout_and_leader_panic_never_hang_or_leak() {
        // 1. Follower `write_wait_budget()` expiration while writer_gate is held, AND leader
        //    `WriterBusy` handing off leadership cleanly to a patient follower.
        {
            let (engine, _dir, _path) = open_coalesced();
            let coll = engine.create_collection("app", "busy").unwrap();
            let hold = engine.hold_writer(WriterHolder::Bulk);

            // Leader with short 30 ms budget -> times out with WriterBusy.
            let h_leader = {
                let (e, c) = (Arc::clone(&engine), coll.clone());
                std::thread::spawn(move || {
                    let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
                    rt.block_on(with_write_wait_budget(Duration::from_millis(30), async {
                        e.insert(&c, doc! { "_id": "leader-timeout" })
                    }))
                })
            };
            let deadline = Instant::now() + Duration::from_secs(5);
            while !engine.combiner().state.lock().leader_active {
                assert!(Instant::now() < deadline);
                std::thread::sleep(Duration::from_millis(1));
            }
            // Follower 1 with short 30 ms budget -> cancels cleanly before dequeue.
            let h_f1 = {
                let (e, c) = (Arc::clone(&engine), coll.clone());
                std::thread::spawn(move || {
                    let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
                    rt.block_on(with_write_wait_budget(Duration::from_millis(30), async {
                        e.insert(&c, doc! { "_id": "follower-timeout" })
                    }))
                })
            };
            // Follower 2 with NO budget -> must inherit leadership and succeed once `hold` drops!
            let h_f2 = {
                let (e, c) = (Arc::clone(&engine), coll.clone());
                std::thread::spawn(move || e.insert(&c, doc! { "_id": "follower-ok" }))
            };

            assert!(matches!(h_leader.join().unwrap(), Err(StorageError::WriterBusy { .. })));
            assert!(matches!(h_f1.join().unwrap(), Err(StorageError::WriterBusy { .. })));
            drop(hold);
            assert_eq!(h_f2.join().unwrap().unwrap(), DocId::String("follower-ok".into()));
            assert!(!engine.combiner().state.lock().leader_active);
            assert_eq!(engine.combiner().state.lock().queued_ops, 0);
        }

        // 2. `close_writes` while combiner callers are queued fails them promptly with Stopping.
        {
            let (engine, _dir, _path) = open_coalesced();
            let coll = engine.create_collection("app", "close").unwrap();
            let hold = engine.hold_writer(WriterHolder::Bulk);
            let h1 = {
                let (e, c) = (Arc::clone(&engine), coll.clone());
                std::thread::spawn(move || e.insert(&c, doc! { "_id": 1 }))
            };
            let h2 = {
                let (e, c) = (Arc::clone(&engine), coll.clone());
                std::thread::spawn(move || e.insert(&c, doc! { "_id": 2 }))
            };
            let deadline = Instant::now() + Duration::from_secs(5);
            while engine.combiner().state.lock().queued_ops < 2 {
                assert!(Instant::now() < deadline);
                std::thread::sleep(Duration::from_millis(1));
            }
            let closer = {
                let e = Arc::clone(&engine);
                std::thread::spawn(move || e.close_writes(Duration::from_secs(5)))
            };
            std::thread::sleep(Duration::from_millis(10));
            drop(hold);
            assert!(closer.join().unwrap());
            assert!(matches!(h1.join().unwrap(), Err(StorageError::Stopping(_))));
            assert!(matches!(h2.join().unwrap(), Err(StorageError::Stopping(_))));
            assert!(!engine.combiner().state.lock().leader_active);
        }

        // 3. `halt` while combiner callers are queued fails them promptly with Halted.
        {
            let (engine, _dir, _path) = open_coalesced();
            let coll = engine.create_collection("app", "halt").unwrap();
            let hold = engine.hold_writer(WriterHolder::Bulk);
            let h1 = {
                let (e, c) = (Arc::clone(&engine), coll.clone());
                std::thread::spawn(move || e.insert(&c, doc! { "_id": 1 }))
            };
            let h2 = {
                let (e, c) = (Arc::clone(&engine), coll.clone());
                std::thread::spawn(move || e.insert(&c, doc! { "_id": 2 }))
            };
            let deadline = Instant::now() + Duration::from_secs(5);
            while engine.combiner().state.lock().queued_ops < 2 {
                assert!(Instant::now() < deadline);
                std::thread::sleep(Duration::from_millis(1));
            }
            let halter = {
                let e = Arc::clone(&engine);
                std::thread::spawn(move || e.halt_by_guard())
            };
            std::thread::sleep(Duration::from_millis(10));
            drop(hold);
            halter.join().unwrap().unwrap();
            assert!(matches!(h1.join().unwrap(), Err(StorageError::Halted(_))));
            assert!(matches!(h2.join().unwrap(), Err(StorageError::Halted(_))));
            assert!(!engine.combiner().state.lock().leader_active);
        }

        // 4. Panic inside leader wakes drained followers with an error and leaves combiner usable.
        {
            let (engine, _dir, _path) = open_coalesced();
            let coll = engine.create_collection("app", "panic").unwrap();
            let hold = engine.hold_writer(WriterHolder::Bulk);
            panic_hook::arm_leader_panic_in_batch(&engine);

            let h1 = {
                let (e, c) = (Arc::clone(&engine), coll.clone());
                std::thread::spawn(move || {
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        e.insert(&c, doc! { "_id": 1 })
                    }))
                })
            };
            let h2 = {
                let (e, c) = (Arc::clone(&engine), coll.clone());
                std::thread::spawn(move || {
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        e.insert(&c, doc! { "_id": 2 })
                    }))
                })
            };
            let deadline = Instant::now() + Duration::from_secs(5);
            while engine.combiner().state.lock().queued_ops < 2 {
                assert!(Instant::now() < deadline);
                std::thread::sleep(Duration::from_millis(1));
            }
            drop(hold);

            let r1 = h1.join().unwrap();
            let r2 = h2.join().unwrap();
            // Exactly one thread was the leader (panicked) and the other was the follower
            // (received an error instead of hanging).
            assert!(
                (r1.is_err() && matches!(r2, Ok(Err(_))))
                    || (r2.is_err() && matches!(r1, Ok(Err(_)))),
                "expected one panic and one clean follower error: r1={r1:?} r2={r2:?}"
            );
            assert!(!engine.combiner().state.lock().leader_active);
            // Combiner remains fully operational afterwards!
            engine.insert(&coll, doc! { "_id": "after-panic" }).unwrap();
            assert!(engine.get(&coll, &DocId::String("after-panic".into())).unwrap().is_some());
        }
    }

    #[test]
    fn field_policy_combined_inserts_and_tombstone_resurrection_work_atomically() {
        let (engine, _dir, path) = open_coalesced();
        let coll = engine
            .create_collection_with_policy("app", "fields", MergePolicy::Field, None)
            .unwrap();
        // Seed and delete `_id: "resurrect"` so it holds a field tombstone.
        engine.insert(&coll, doc! { "_id": "resurrect", "a": 1 }).unwrap();
        assert!(engine.delete(&coll, &DocId::String("resurrect".into())).unwrap());

        let hold = engine.hold_writer(WriterHolder::Bulk);
        let h_fresh = {
            let (e, c) = (Arc::clone(&engine), coll.clone());
            std::thread::spawn(move || e.insert_versioned(&c, doc! { "_id": "fresh", "x": 7 }))
        };
        let h_resurrect = {
            let (e, c) = (Arc::clone(&engine), coll.clone());
            std::thread::spawn(move || {
                e.insert_versioned(&c, doc! { "_id": "resurrect", "a": 2, "b": "hi" })
            })
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while engine.combiner().state.lock().queued_ops < 2 {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(1));
        }
        drop(hold);

        let (id1, v1) = h_fresh.join().unwrap().unwrap();
        let (id2, v2) = h_resurrect.join().unwrap().unwrap();
        assert_eq!(id1, DocId::String("fresh".into()));
        assert_eq!(id2, DocId::String("resurrect".into()));
        assert!(matches!(v1, kimmy_core::DocVersion::Etag(_, _)));
        assert!(matches!(v2, kimmy_core::DocVersion::Etag(_, _)));

        drop(engine);
        let reopened = Engine::open(&path).unwrap();
        let coll = reopened.get_collection("app", "fields").unwrap();
        assert_eq!(
            reopened
                .get(&coll, &DocId::String("fresh".into()))
                .unwrap()
                .unwrap()
                .get_i32("x")
                .unwrap(),
            7
        );
        assert_eq!(
            reopened
                .get(&coll, &DocId::String("resurrect".into()))
                .unwrap()
                .unwrap()
                .get_i32("a")
                .unwrap(),
            2
        );
    }

    #[test]
    fn same_wave_duplicate_id_and_unique_key_conflict_isolates_winner_and_loser() {
        let (engine, _dir, path) = open_coalesced();
        engine.create_collection("app", "race").unwrap();
        engine
            .create_index(
                "app",
                "race",
                vec![IndexField::ascending("email")],
                true,
                Some("email_uniq".into()),
            )
            .unwrap();
        let coll = engine.get_collection("app", "race").unwrap();

        let (c0, f0) = (engine.commits(), engine.fsyncs());
        let hold = engine.hold_writer(WriterHolder::Bulk);

        // Two writers racing on the exact same `_id`, and two racing on the same unique email.
        let h_id1 = {
            let (e, c) = (Arc::clone(&engine), coll.clone());
            std::thread::spawn(move || e.insert(&c, doc! { "_id": "same", "email": "a@ex.com" }))
        };
        let h_id2 = {
            let (e, c) = (Arc::clone(&engine), coll.clone());
            std::thread::spawn(move || e.insert(&c, doc! { "_id": "same", "email": "b@ex.com" }))
        };
        let h_u1 = {
            let (e, c) = (Arc::clone(&engine), coll.clone());
            std::thread::spawn(move || e.insert(&c, doc! { "_id": "u1", "email": "dup@ex.com" }))
        };
        let h_u2 = {
            let (e, c) = (Arc::clone(&engine), coll.clone());
            std::thread::spawn(move || e.insert(&c, doc! { "_id": "u2", "email": "dup@ex.com" }))
        };

        let deadline = Instant::now() + Duration::from_secs(5);
        while engine.combiner().state.lock().queued_ops < 4 {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(1));
        }
        drop(hold);

        let r_ids = [h_id1.join().unwrap(), h_id2.join().unwrap()];
        let id_ok = r_ids.iter().filter(|r| r.is_ok()).count();
        let id_dup = r_ids
            .iter()
            .filter(|r| matches!(r, Err(StorageError::Core(CoreError::DuplicateKey(_)))))
            .count();
        assert_eq!((id_ok, id_dup), (1, 1), "same-wave _id race: {r_ids:?}");

        let r_us = [h_u1.join().unwrap(), h_u2.join().unwrap()];
        let u_ok = r_us.iter().filter(|r| r.is_ok()).count();
        let u_dup = r_us
            .iter()
            .filter(|r| matches!(r, Err(StorageError::Core(CoreError::UniqueViolation { .. }))))
            .count();
        assert_eq!((u_ok, u_dup), (1, 1), "same-wave unique race: {r_us:?}");

        assert_eq!(engine.commits() - c0, 2);
        assert_eq!(engine.fsyncs() - f0, 1);

        drop(engine);
        let reopened = Engine::open(&path).unwrap();
        let coll = reopened.get_collection("app", "race").unwrap();
        assert_eq!(reopened.count(&coll, WalkScope::Request).unwrap(), 2);
    }

    #[test]
    fn leader_panic_while_own_slot_is_still_queued_does_not_brick_combiner() {
        // Case A: Leader panics BEFORE draining (own_slot is still queued in `singles`),
        // with a follower waiting behind it. `LeaderGuard::drop` must cancel own_slot
        // first, promote the follower, never store the panicked leader's doc, and leave
        // subsequent writes working cleanly.
        {
            let (engine, _dir, _path) = open_coalesced();
            let coll = engine.create_collection("app", "p_pre").unwrap();
            let hold = engine.hold_writer(WriterHolder::Bulk);
            panic_hook::arm_leader_panic_before_drain(&engine);

            let h_leader = {
                let (e, c) = (Arc::clone(&engine), coll.clone());
                std::thread::spawn(move || {
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        e.insert(&c, doc! { "_id": "panicked-leader" })
                    }))
                })
            };
            let deadline = Instant::now() + Duration::from_secs(5);
            while !engine.combiner().state.lock().leader_active {
                assert!(Instant::now() < deadline);
                std::thread::sleep(Duration::from_millis(1));
            }
            let h_follower = {
                let (e, c) = (Arc::clone(&engine), coll.clone());
                std::thread::spawn(move || e.insert(&c, doc! { "_id": "promoted-follower" }))
            };
            while engine.combiner().state.lock().queued_ops < 2 {
                assert!(Instant::now() < deadline);
                std::thread::sleep(Duration::from_millis(1));
            }
            drop(hold);

            assert!(h_leader.join().unwrap().is_err(), "leader must panic before drain");
            assert_eq!(
                h_follower.join().unwrap().expect("follower must inherit leadership and succeed"),
                DocId::String("promoted-follower".into())
            );
            assert!(
                engine.get(&coll, &DocId::String("panicked-leader".into())).unwrap().is_none(),
                "panicked leader's write must not be committed"
            );
            assert!(!engine.combiner().state.lock().leader_active);
            assert_eq!(engine.combiner().state.lock().queued_ops, 0);
            engine.insert(&coll, doc! { "_id": "post-panic-ok" }).unwrap();
        }

        // Case B: A 1,000-doc bulk leader drains a singles-only wave (leaving its own
        // bulk slot still queued in `bulks`) and panics mid-batch. `LeaderGuard::drop`
        // must cancel the bulk leader's own slot so it is neither committed nor promoted
        // to a dead thread, and subsequent writes succeed cleanly.
        {
            let (engine, _dir, _path) = open_coalesced();
            let coll = engine.create_collection("app", "p_bulk").unwrap();
            let hold = engine.hold_writer(WriterHolder::Bulk);
            panic_hook::arm_leader_panic_in_batch(&engine);

            let big_bulk: Vec<_> =
                (0..MAX_COMBINED_DOCS as i64).map(|i| doc! { "_id": format!("pb-{i}") }).collect();
            let h_bulk = {
                let (e, c) = (Arc::clone(&engine), coll.clone());
                std::thread::spawn(move || {
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        e.insert_many(&c, big_bulk)
                    }))
                })
            };
            let deadline = Instant::now() + Duration::from_secs(5);
            while !engine.combiner().state.lock().leader_active {
                assert!(Instant::now() < deadline);
                std::thread::sleep(Duration::from_millis(1));
            }
            // Enqueue a single so wave 1 drains ONLY the single (1 + 1000 > 1000),
            // leaving `h_bulk`'s own_slot still queued in `bulks` when wave 1 panics!
            let h_single = {
                let (e, c) = (Arc::clone(&engine), coll.clone());
                std::thread::spawn(move || e.insert(&c, doc! { "_id": "single-in-panicked-wave" }))
            };
            while engine.combiner().state.lock().queued_ops < 2 {
                assert!(Instant::now() < deadline);
                std::thread::sleep(Duration::from_millis(1));
            }
            drop(hold);

            assert!(h_bulk.join().unwrap().is_err(), "bulk leader must panic");
            assert!(
                h_single.join().unwrap().is_err(),
                "single in panicked wave must receive error instead of hanging"
            );
            assert!(!engine.combiner().state.lock().leader_active);
            assert_eq!(engine.combiner().state.lock().queued_ops, 0);
            assert_eq!(engine.count(&coll, WalkScope::Request).unwrap(), 0);
            engine.insert(&coll, doc! { "_id": "after-bulk-leader-panic" }).unwrap();
            assert_eq!(engine.count(&coll, WalkScope::Request).unwrap(), 1);
        }
    }

    #[test]
    fn thousand_doc_bulk_does_not_starve_under_continuous_single_traffic() {
        use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

        let (engine, _dir, _path) = open_coalesced();
        let coll = engine.create_collection("app", "nostarve").unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let next_id = Arc::new(AtomicI64::new(0));
        let mut single_threads = Vec::new();
        for _ in 0..4 {
            let (e, c, stop, next_id) =
                (Arc::clone(&engine), coll.clone(), Arc::clone(&stop), Arc::clone(&next_id));
            single_threads.push(std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    let id = next_id.fetch_add(1, Ordering::Relaxed);
                    e.insert(&c, doc! { "_id": format!("s-{id}") }).unwrap();
                }
            }));
        }

        // Let continuous single traffic build up first.
        std::thread::sleep(Duration::from_millis(15));

        let bulk_docs: Vec<_> =
            (0..MAX_COMBINED_DOCS as i64).map(|i| doc! { "_id": format!("bulk-{i}") }).collect();
        let (tx, rx) = std::sync::mpsc::channel();
        let h_bulk = {
            let (e, c) = (Arc::clone(&engine), coll.clone());
            std::thread::spawn(move || {
                let res = e.insert_many(&c, bulk_docs);
                let _ = tx.send(res);
            })
        };

        let bulk_res = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("1,000-doc bulk starved under continuous single-insert traffic");
        stop.store(true, Ordering::Relaxed);

        h_bulk.join().unwrap();
        for h in single_threads {
            h.join().unwrap();
        }
        assert_eq!(bulk_res.expect("bulk must succeed").len(), MAX_COMBINED_DOCS);
        assert!(!engine.combiner().state.lock().leader_active);
        assert_eq!(engine.combiner().state.lock().queued_ops, 0);
    }
}
