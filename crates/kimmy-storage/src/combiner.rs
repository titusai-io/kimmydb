//! Multi-writer single-transaction group commit (`WriteCombiner`, ADR-295).
//!
//! Under adaptive `DurabilityClass::Coalesced` (`!force_full_window`), concurrent local inserts
//! (`insert*` and `insert_many*`) prepare BSON/IDs in parallel off-lock on each caller's thread,
//! enqueue into per-engine single/bulk queues, and elect a single leader thread that opens ONE
//! write transaction via `Engine::begin_write`, executes every drained
//! operation with 2-phase zero-mutation per-request error isolation over a single
//! `BulkWriteTables<'txn>`, commits it as every transaction is (one append to the commit log, ADR-305),
//! publishes all oplog entries in HLC order, and wakes every follower with its exact result.
//!
//! Replaces, deletes, and updates and find-and-modifies of one document ride in the same waves
//! (ADR-301). After the inserts of a wave the leader runs them one at a time, in arrival order, on
//! the same transaction and through the same function a transaction of its own would use, so each
//! reads the document as the requests before it left it. A request that is refused before it has
//! changed anything costs its neighbours nothing; one that fails after a change ends the wave, and
//! the other requests like it run again, each in a transaction of its own.
//!
//! Non-combinable writes (DDL, replication, swap mints, expiry, `write_batch`, `modify_where` over
//! many documents or a collection scan, `put_vectors`) continue through `Engine::begin_write`
//! untouched and serialize cleanly against the combiner leader on `writer_gate`.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bson::Document;
use kimmy_core::deadline::Deadline;
use kimmy_core::merge_state::{PreparedFreshTemplate, WriterId};
use kimmy_core::{DocId, DocVersion, Error as CoreError, MergePolicy, OpKind, OplogEntry};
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
use crate::index::{PlannedInsertIndexes, ReadyKeys, RequestEntries};
use crate::meta::CollectionMeta;
use crate::state_memory::StateMemory;

/// Maximum number of logical operations drained into a single combined transaction.
pub(crate) const MAX_COMBINED_OPS: usize = 256;

/// Base maximum total documents drained into a single combined transaction (W1 fairness &
/// slow-disk cap). At least one operation is always drained when the queues are non-empty, even
/// if a single bulk request exceeds this cap.
pub(crate) const MAX_COMBINED_DOCS: usize = 1_000;

/// Maximum adaptive document cap per combined wave when EWMA wave lock-hold is fast
/// (`< FAST_WAVE_HOLD_THRESHOLD`), amortizing one append across up to 32 concurrent 100-doc bulks
/// on NVMe/SSD storage (ADR-299).
pub(crate) const MAX_ADAPTIVE_COMBINED_DOCS: usize = 3_200;

/// Hard payload byte cap per combined wave (4 MiB) so large documents cannot bloat a single
/// transaction's dirty-page footprint or hold duration (ADR-299).
pub(crate) const MAX_COMBINED_BYTES: usize = 4 * 1024 * 1024;

/// How many bytes of index keys count for one of a document in [`MAX_COMBINED_BYTES`], where the
/// keys are more than that: a wave of many operations writes 64 MiB of them at most, what ends a
/// commit of a request that is made in several ([`crate::index::ENTRY_BYTES_ENDING_A_COMMIT`]).
/// The keys of ordinary documents never come to it.
const KEY_BYTES_FOR_ONE: usize = 16;

/// What an operation counts for in the bytes of a wave. One whose keys were not all made off the
/// lock has more of them than many operations may have together, and gets a wave of its own.
fn wave_bytes(bodies: usize, room_left: usize) -> usize {
    let keys = crate::index::MAX_READY_KEY_BYTES - room_left;
    bodies.max(if room_left == 0 { MAX_COMBINED_BYTES } else { keys / KEY_BYTES_FOR_ONE })
}

/// EWMA wave lock-hold ceiling below which the adaptive doc cap may scale above
/// [`MAX_COMBINED_DOCS`]. Slow/rotational disks stay above this threshold and remain pinned at
/// [`MAX_COMBINED_DOCS`] (ADR-299).
pub(crate) const FAST_WAVE_HOLD_THRESHOLD: Duration = Duration::from_millis(20);

/// EWMA wave lock-hold at or below which the adaptive doc cap reaches
/// [`MAX_ADAPTIVE_COMBINED_DOCS`]; between this and [`FAST_WAVE_HOLD_THRESHOLD`] the cap scales
/// linearly down to [`MAX_COMBINED_DOCS`].
const FAST_WAVE_FULL_SCALE_HOLD: Duration = Duration::from_millis(10);

/// Minimum document count for a fast wave to qualify for lowering/seeding the bulk EWMA
/// (prevents solo 1-doc inserts from prematurely widening the bulk wave cap).
const EWMA_MIN_FAST_WAVE_DOCS: usize = 100;

/// Upper bound on adaptive micro-linger before opening a combined transaction when recent waves
/// observed concurrent writers. Eliminates closed-loop `1 + (N - 1)` two-wave splits while adding
/// `0 µs` latency to solo writers.
const MAX_LINGER: Duration = Duration::from_micros(350);

/// How long a wave goes on taking queued replaces, deletes and updates before it commits. At least
/// one runs in every wave, whatever this says.
const MUTATION_BUDGET: Duration = FAST_WAVE_HOLD_THRESHOLD;

/// The most [`MUTATION_BUDGET`] is stretched to on a store whose commits are slow. A wave there may
/// spend as long on its requests as its commit takes, since a shorter one would only pay for the
/// commit more often.
const MAX_MUTATION_BUDGET: Duration = Duration::from_millis(100);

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
    /// Replaces, deletes and single-document modifies, run one at a time after a wave's inserts.
    mutations: VecDeque<Arc<Slot>>,
    /// Active non-cancelled operations currently waiting in the three queues.
    queued_ops: usize,
    /// Total documents across active non-cancelled operations in `singles` + `bulks`.
    queued_docs: usize,
    /// Total serialized BSON payload bytes across active non-cancelled operations in `singles` + `bulks`.
    queued_bytes: usize,
    /// True while a leader thread owns the combiner loop (lingering, acquiring `writer_gate`,
    /// or committing a wave). Cleared only when no non-cancelled waiters remain.
    leader_active: bool,
    /// Active coalescing window configured by `Engine::set_durability`, or `None` when disabled.
    window: Option<Duration>,
    /// Number of operations drained in the most recently completed wave.
    last_batch_ops: usize,
    /// Smoothed short-window concurrency target (decayed max of recent multi-op waves) so a
    /// transient split wave does not lock the linger into `10 + 22` oscillation (ADR-299).
    smoothed_target_ops: usize,
    /// When the most recently completed wave finished.
    last_batch_ended: Option<Instant>,
    /// EWMA of recent wave lock-hold duration in microseconds (alpha = 0.25) used to gate the
    /// adaptive wave doc cap above [`MAX_COMBINED_DOCS`] on fast storage (ADR-299).
    ewma_wave_hold_us: Option<u64>,
    /// Consecutive waves that drained zero bulks while a non-cancelled bulk was waiting
    /// (bounded anti-starvation for bulks whose `doc_count >= MAX_COMBINED_DOCS`).
    bulk_skipped_waves: u32,
    /// EWMA of recent wave commits in microseconds (alpha = 0.25), which
    /// [`Self::mutation_budget`] is measured against.
    ewma_commit_us: u64,
}

impl CombinerState {
    /// Whether a single-document request is waiting, of either kind: what keeps a wave's
    /// document cap at [`MAX_COMBINED_DOCS`].
    fn has_interactive(&self) -> bool {
        !self.singles.is_empty() || !self.mutations.is_empty()
    }

    /// Take a cancelled or drained slot's share out of the queue totals.
    fn forget(&mut self, slot: &Slot) {
        self.queued_ops = self.queued_ops.saturating_sub(1);
        self.queued_docs = self.queued_docs.saturating_sub(slot.doc_count);
        self.queued_bytes = self.queued_bytes.saturating_sub(slot.payload_bytes);
    }

    fn record_commit(&mut self, took: Duration) {
        let us = u64::try_from(took.as_micros()).unwrap_or(u64::MAX);
        self.ewma_commit_us = self.ewma_commit_us.saturating_mul(3).saturating_add(us) / 4;
    }

    /// How long the wave now starting may spend on its mutations.
    fn mutation_budget(&self) -> Duration {
        Duration::from_micros(self.ewma_commit_us).clamp(MUTATION_BUDGET, MAX_MUTATION_BUDGET)
    }

    /// Adaptive document cap for the current wave (ADR-299).
    ///
    /// Returns [`MAX_COMBINED_DOCS`] whenever:
    /// - no bulk-scale fast wave has been observed yet (`ewma_wave_hold_us.is_none()`),
    /// - EWMA wave lock-hold is `>= FAST_WAVE_HOLD_THRESHOLD` (e.g. rotational HDDs), or
    /// - `has_singles` is `true` (preserving strict W1 single-insert tail-latency fairness).
    fn effective_doc_cap(&self, has_singles: bool) -> usize {
        if has_singles {
            return MAX_COMBINED_DOCS;
        }
        let Some(ewma_us) = self.ewma_wave_hold_us else {
            return MAX_COMBINED_DOCS;
        };
        let threshold_us = FAST_WAVE_HOLD_THRESHOLD.as_micros() as u64;
        if ewma_us >= threshold_us {
            return MAX_COMBINED_DOCS;
        }
        let full_us = FAST_WAVE_FULL_SCALE_HOLD.as_micros() as u64;
        if ewma_us <= full_us {
            return MAX_ADAPTIVE_COMBINED_DOCS;
        }
        let span = threshold_us - full_us;
        let extra = (MAX_ADAPTIVE_COMBINED_DOCS - MAX_COMBINED_DOCS) as u64;
        let scaled = ((threshold_us - ewma_us) * extra) / span;
        MAX_COMBINED_DOCS + scaled as usize
    }

    /// Record wave completion stats (ops, smoothed concurrency target, and hold-duration EWMA).
    fn record_wave_stats(
        &mut self,
        batch_ops: usize,
        batch_docs: usize,
        wave_hold: Duration,
        ended_at: Instant,
    ) {
        let recent = self
            .last_batch_ended
            .is_some_and(|at| ended_at.saturating_duration_since(at) <= RECENT_CONCURRENCY_WINDOW);
        if batch_ops <= 1 {
            self.smoothed_target_ops = batch_ops;
        } else if recent {
            let decayed = (self.smoothed_target_ops * 3) / 4;
            self.smoothed_target_ops = batch_ops.max(decayed);
        } else {
            self.smoothed_target_ops = batch_ops;
        }
        self.last_batch_ops = batch_ops;
        self.last_batch_ended = Some(ended_at);

        let hold_us = u64::try_from(wave_hold.as_micros()).unwrap_or(u64::MAX);
        let threshold_us = FAST_WAVE_HOLD_THRESHOLD.as_micros() as u64;
        if hold_us >= threshold_us.saturating_mul(2) {
            // Sudden slow-disk spike: clamp EWMA immediately so the very next wave drops to 1,000.
            self.ewma_wave_hold_us = Some(hold_us);
        } else if hold_us >= threshold_us || batch_docs >= EWMA_MIN_FAST_WAVE_DOCS {
            self.ewma_wave_hold_us = Some(match self.ewma_wave_hold_us {
                None => hold_us,
                Some(prev) => (prev.saturating_mul(3).saturating_add(hold_us)) / 4,
            });
        }
    }

    fn linger_target_ops(&self) -> usize {
        self.smoothed_target_ops.max(self.last_batch_ops)
    }
}

impl WriteCombiner {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(CombinerState {
                singles: VecDeque::new(),
                bulks: VecDeque::new(),
                mutations: VecDeque::new(),
                queued_ops: 0,
                queued_docs: 0,
                queued_bytes: 0,
                leader_active: false,
                window: None,
                last_batch_ops: 0,
                smoothed_target_ops: 0,
                last_batch_ended: None,
                ewma_wave_hold_us: None,
                bulk_skipped_waves: 0,
                ewma_commit_us: 0,
            }),
            leader_wake: Condvar::new(),
        }
    }

    /// Update the configured coalescing window (from `Engine::set_durability`)
    /// and wake any lingering leader immediately.
    pub(crate) fn set_window(&self, window: Option<Duration>) {
        let mut state = self.state.lock();
        state.window = window;
        drop(state);
        self.leader_wake.notify_all();
    }

    /// How many operations are waiting, for a test that must know a request has queued.
    #[cfg(test)]
    pub(crate) fn queued_ops(&self) -> usize {
        self.state.lock().queued_ops
    }

    /// Wake any lingering leader immediately (called on `close_writes` and `halt_for`).
    pub(crate) fn notify_all(&self) {
        let _guard = self.state.lock();
        drop(_guard);
        self.leader_wake.notify_all();
    }
}

/// Document prepared off-lock on the caller's thread (steps 1–6 of `check_insert`, plus
/// pre-serialized `QMS` v2 compact template for `MergePolicy::Field` collections): pure CPU,
/// zero locks, zero database reads.
struct PreparedDoc {
    id: DocId,
    key: Vec<u8>,
    /// Of the collection and `key`, for [`WaveIds`].
    hash: u64,
    doc: Document,
    body: Vec<u8>,
    field_template: Option<PreparedFreshTemplate>,
    /// Its keys in the indexes that the caller's copy of the collection names.
    index_keys: Vec<ReadyKeys>,
}

enum OpPayload {
    Single { coll: CollectionMeta, doc: Box<Result<PreparedDoc>> },
    Bulk { coll: CollectionMeta, docs: Vec<Result<PreparedDoc>> },
    Mutation(Mutation),
}

impl OpPayload {
    /// How many documents it inserts.
    fn documents(&self) -> usize {
        match self {
            OpPayload::Single { .. } => 1,
            OpPayload::Bulk { docs, .. } => docs.len(),
            OpPayload::Mutation(_) => 0,
        }
    }
}

/// What a replace, delete or modify did in the transaction it was given: [`Engine::submit_combined_mutation`].
pub(crate) enum Combined<T> {
    /// The caller's answer, and the entry to publish when something was written.
    Done { answer: T, entry: Option<OplogEntry> },
    /// Nothing was written, and the request has to run in a transaction of its own.
    RunAlone,
}

impl<T> Combined<T> {
    pub(crate) fn done(answer: T, entry: Option<OplogEntry>) -> Self {
        Combined::Done { answer, entry }
    }
}

/// A mutation's own work, on the transaction of the wave it rides in.
type MutationRun = Box<dyn FnOnce(&Engine, &WriteTxn<'_>) -> Result<Combined<()>> + Send>;

/// A queued replace, delete or modify. `run` leaves its answer where the caller finds it, and
/// answers with the entry it wrote, if any.
struct Mutation {
    run: MutationRun,
    /// The caller's request deadline (ADR-266), which is its own thread's: the leader runs the
    /// mutation under this one and not under the deadline of the request it is serving itself.
    deadline: Option<Instant>,
    /// The caller's span, so that what the mutation logs names its request.
    span: tracing::Span,
}

enum OpOutcome {
    Single(Result<(DocId, DocVersion)>),
    Bulk(std::result::Result<Vec<(DocId, DocVersion)>, BulkInsertError>),
    Mutation(MutationOutcome),
}

enum MutationOutcome {
    /// It ran and the wave committed: the answer is where the caller left room for it.
    Answered,
    Failed(StorageError),
    RunAlone,
    /// It panicked. The caller's own thread takes the panic up again.
    Panicked(Box<dyn std::any::Any + Send>),
}

/// Which queue an operation waits in, and so which kind of outcome it is given.
#[derive(Clone, Copy, PartialEq, Eq)]
enum SlotKind {
    Single,
    Bulk,
    Mutation,
}

impl SlotKind {
    fn holder(self) -> WriterHolder {
        match self {
            SlotKind::Bulk => WriterHolder::Bulk,
            SlotKind::Single | SlotKind::Mutation => WriterHolder::Write,
        }
    }

    fn failed(self, err: StorageError) -> OpOutcome {
        match self {
            SlotKind::Single => OpOutcome::Single(Err(err)),
            SlotKind::Bulk => OpOutcome::Bulk(Err(BulkInsertError::transaction(err))),
            SlotKind::Mutation => OpOutcome::Mutation(MutationOutcome::Failed(err)),
        }
    }
}

/// Lock ordering invariant: ALWAYS acquire `WriteCombiner::state` BEFORE `Slot::state` whenever
/// both locks are needed. Never acquire `WriteCombiner::state` while holding `Slot::state`.
struct Slot {
    state: Mutex<SlotInner>,
    ready: Condvar,
    async_ready: tokio::sync::Notify,
    doc_count: usize,
    payload_bytes: usize,
    kind: SlotKind,
}

struct SlotInner {
    payload: Option<OpPayload>,
    cancelled: bool,
    dequeued: bool,
    /// When a leader took a mutation out of the queue: the end of its wait for the writer.
    dequeued_at: Option<Instant>,
    promoted_to_leader: bool,
    outcome: Option<OpOutcome>,
}

impl Slot {
    fn new(
        payload: OpPayload,
        doc_count: usize,
        payload_bytes: usize,
        kind: SlotKind,
    ) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(SlotInner {
                payload: Some(payload),
                cancelled: false,
                dequeued: false,
                dequeued_at: None,
                promoted_to_leader: false,
                outcome: None,
            }),
            ready: Condvar::new(),
            async_ready: tokio::sync::Notify::new(),
            doc_count,
            payload_bytes,
            kind,
        })
    }

    fn notify(&self) {
        self.ready.notify_one();
        self.async_ready.notify_one();
    }

    fn deliver(&self, outcome: OpOutcome) {
        let mut inner = self.state.lock();
        inner.outcome = Some(outcome);
        drop(inner);
        self.notify();
    }

    fn take_outcome(&self) -> Option<OpOutcome> {
        self.state.lock().outcome.take()
    }
}

/// RAII guard for an async follower awaiting `slot.async_ready`: if the future is dropped before
/// completion (e.g. client disconnect or outer timeout), cancels the slot if still queued and
/// hands off leadership if a leader had already promoted this slot.
struct AsyncFollowerGuard<'a> {
    combiner: &'a WriteCombiner,
    slot: &'a Arc<Slot>,
    active: bool,
}

impl<'a> AsyncFollowerGuard<'a> {
    fn new(combiner: &'a WriteCombiner, slot: &'a Arc<Slot>) -> Self {
        Self { combiner, slot, active: true }
    }

    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for AsyncFollowerGuard<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        let next = {
            let mut state = self.combiner.state.lock();
            let mut inner = self.slot.state.lock();
            let was_promoted = inner.promoted_to_leader;
            if was_promoted {
                inner.promoted_to_leader = false;
            }
            if !inner.cancelled && !inner.dequeued {
                inner.cancelled = true;
                inner.payload = None;
                state.forget(self.slot);
            }
            drop(inner);
            if was_promoted { promote_next_or_clear_locked(&mut state) } else { None }
        };
        if let Some(next_slot) = next {
            next_slot.notify();
        }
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
    fn finish_and_handoff(
        &mut self,
        batch_ops: usize,
        batch_docs: usize,
        wave_hold: Duration,
        ended_at: Instant,
    ) -> Option<Arc<Slot>> {
        self.active = false;
        let mut state = self.combiner.state.lock();
        state.record_wave_stats(batch_ops, batch_docs, wave_hold, ended_at);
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
                state.forget(self.own_slot);
            }
            drop(inner);
            promote_next_or_clear_locked(&mut state)
        };
        if let Some(slot) = next {
            slot.notify();
        }
    }
}

/// Find the next non-cancelled waiting slot (singles, then bulks, then mutations) and promote it to leader,
/// or clear `state.leader_active = false` if no waiters remain.
///
/// Caller holds `combiner.state`. Does NOT notify the condvar while holding the lock.
fn promote_next_or_clear_locked(state: &mut CombinerState) -> Option<Arc<Slot>> {
    for queue in [&mut state.singles, &mut state.bulks, &mut state.mutations] {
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
            slot.deliver(slot.kind.failed(err));
        }
    }
}

/// Per-document validated Phase 1 state for an accepted operation, ready for wave-wide Phase 2.
struct ValidatedWaveDoc {
    doc: Document,
    checked: CheckedInsert,
    planned_indexes: Option<(usize, PlannedInsertIndexes)>,
    field_template: Option<PreparedFreshTemplate>,
}

/// The ids that the accepted requests of a wave insert, and those of the request that is looked at. An id is found by a
/// hash that was made before the writer was taken, and is then compared.
#[derive(Default)]
struct WaveIds {
    /// Where the first document of each hash stands: its request's place among the accepted, and its own in the request.
    places: HashMap<u64, (usize, usize), std::hash::BuildHasherDefault<HashedAlready>>,
    /// What the request that is looked at put there.
    own: Vec<u64>,
    /// Where the store has none.
    vacant: Vacant,
}

/// The hasher of what is a hash.
#[derive(Default)]
struct HashedAlready(u64);

impl std::hash::Hasher for HashedAlready {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, _: &[u8]) {
        unreachable!("only hashes are kept");
    }

    fn write_u64(&mut self, hash: u64) {
        self.0 = hash;
    }
}

impl WaveIds {
    /// The hash of a document's id in its collection. It is keyed by this process, so that no client can make ids of one
    /// hash.
    fn hash(coll: kimmy_core::CollectionId, key: &[u8]) -> u64 {
        use std::hash::BuildHasher as _;
        static KEYED: std::sync::LazyLock<std::hash::RandomState> =
            std::sync::LazyLock::new(std::hash::RandomState::new);
        KEYED.hash_one((coll.0, key))
    }

    /// Take the id of `doc`, the next document of the request after `request`. False when the wave inserts it already.
    fn take(
        &mut self,
        coll: &CollectionMeta,
        doc: &PreparedDoc,
        accepted: &[AcceptedWaveOp],
        request: &[ValidatedWaveDoc],
    ) -> bool {
        use std::collections::hash_map::Entry;
        let same = |other: &ValidatedWaveDoc| other.checked.key == doc.key;
        let (op, at) = match self.places.entry(doc.hash) {
            Entry::Vacant(place) => {
                place.insert((accepted.len(), request.len()));
                self.own.push(doc.hash);
                return true;
            }
            Entry::Occupied(place) => *place.get(),
        };
        let of_coll = |op: &&AcceptedWaveOp| op.coll.id == coll.id;
        let first = match accepted.get(op) {
            Some(op) => of_coll(&op) && same(&op.docs[at]),
            None => same(&request[at]),
        };
        // Two ids of one hash, which does not happen: only the first has a place, so look at every one.
        let taken = first
            || request.iter().any(same)
            || accepted.iter().filter(of_coll).any(|op| op.docs.iter().any(same));
        !taken
    }

    /// The request that was looked at is accepted, or it is refused and none of its ids are taken.
    fn settle(&mut self, accepted: bool) {
        for hash in self.own.drain(..) {
            if !accepted {
                self.places.remove(&hash);
            }
        }
    }
}

/// A stretch of `DOCS` with no row in it, as a lookup of this wave found it: from the key looked up to the next row of the
/// collection, or to its end. The ids of a request mostly come in order, and those that fall into it need no lookup.
///
/// It holds for as long as the wave has written nothing (its Phase 1).
#[derive(Default)]
struct Vacant {
    stretch: Option<Stretch>,
    /// The stretches found since the last one that spared a lookup.
    unused: u8,
}

struct Stretch {
    collection: u64,
    from: Vec<u8>,
    /// The next row's key; `None` where the collection has none.
    until: Option<Vec<u8>>,
}

impl Vacant {
    /// Finding a stretch costs more than a plain lookup, so ids in no order stop looking for one.
    const UNUSED: u8 = 4;

    /// For a wave of `documents`: one alone has no use for a stretch.
    fn for_wave_of(documents: usize) -> Self {
        Self { stretch: None, unused: if documents > 1 { 0 } else { Self::UNUSED } }
    }

    fn holds(&mut self, collection: u64, key: &[u8]) -> bool {
        let holds = self.stretch.as_ref().is_some_and(|stretch| {
            stretch.collection == collection
                && stretch.from.as_slice() <= key
                && stretch.until.as_deref().is_none_or(|until| key < until)
        });
        if holds {
            self.unused = 0;
        }
        holds
    }

    fn worth_finding(&self) -> bool {
        self.unused < Self::UNUSED
    }

    fn found(&mut self, collection: u64, from: &[u8], until: Option<&[u8]>) {
        let (from, until) = (from.to_vec(), until.map(<[u8]>::to_vec));
        self.stretch = Some(Stretch { collection, from, until });
        self.unused += 1;
    }
}

/// The refusal of a document whose id is taken, in the store or by the wave.
fn id_is_taken(prepared: &PreparedDoc) -> StorageError {
    let named =
        prepared.doc.get(ID_FIELD).map_or_else(|| prepared.id.to_string(), ToString::to_string);
    CoreError::DuplicateKey(named).into()
}

/// An operation that passed full Phase 1 validation and is queued for wave-wide Phase 2 apply.
struct AcceptedWaveOp {
    op_idx: usize,
    is_bulk: bool,
    coll: CollectionMeta,
    docs: Vec<ValidatedWaveDoc>,
}

/// Outcome for a single operation before transaction commit.
enum StagedOp {
    /// Stands whatever becomes of the transaction: an insert that failed deterministically in
    /// Phase 1 with zero redb mutations and zero HLC stamps minted, or a mutation that changed
    /// nothing and read nothing this transaction wrote.
    Rejected(OpOutcome),
    /// Stands once `txn.commit()` has succeeded.
    Applied(OpOutcome),
}

/// Stands for an outcome that is replaced before anyone is answered: the operation's transaction has
/// already failed ([`Wave::failed`]).
const PENDING: OpOutcome = OpOutcome::Mutation(MutationOutcome::RunAlone);

/// What one transaction has done so far.
#[derive(Default)]
struct Wave {
    /// One per slot of the batch, in the same order.
    staged: Vec<StagedOp>,
    /// To publish once the transaction commits, in the order their stamps were minted.
    entries: Vec<OplogEntry>,
    /// Operations that wrote something.
    succeeded_ops: usize,
    /// Whether the transaction holds a write that a later operation may have read.
    wrote: bool,
    /// Why the transaction cannot be committed: an operation failed after it changed something.
    failed: Option<StorageError>,
    /// What the inserts were made of and nobody needs any more.
    spent: Spent,
}

/// The documents and rows of a wave that are written. To free them takes about as long as one table's rows, so it is done
/// when the next wave has the writer.
#[derive(Default)]
struct Spent {
    _documents: Vec<Document>,
    _rows: Vec<crate::live_count::BatchDocWrite>,
}

/// Prepare a single document off-lock (steps 1–6 of `check_insert`, plus `Field` compact
/// template when `field_writer` is `Some`), with its index keys as long as there is `room` for
/// those of its operation.
fn prepare_doc_off_lock(
    coll: &CollectionMeta,
    held_to: Option<StateMemory>,
    field_writer: Option<WriterId>,
    doc: Document,
    room: &mut usize,
) -> Result<PreparedDoc> {
    let (id, id_value) = match doc.get(ID_FIELD) {
        Some(value) => (DocId::try_from_bson(value)?, value.clone()),
        None => {
            let id = DocId::generate();
            let value = id.to_bson();
            (id, value)
        }
    };
    if held_to.is_some() {
        kimmy_core::limits::check_id(&id)?;
    }
    let doc = with_id_first(doc, id_value);
    let key = doc_key(&id)?;
    let body = bson::serialize_to_vec(&doc)?;
    if held_to.is_some() {
        kimmy_core::limits::check_document(&body)?;
    }
    let mut field_template = None;
    // What the merge state cannot hold is left to the check in the transaction, which names it.
    if let Some(writer) = field_writer
        && let Ok(prepared) = field_write::prepare_fresh(held_to, &doc, body.len())?
    {
        field_template = Some(prepared.build_template(writer));
    }
    let hash = WaveIds::hash(coll.id, &key);
    let index_keys = crate::index::ready_keys(&coll.indexes, &doc, room);
    Ok(PreparedDoc { id, key, hash, doc, body, field_template, index_keys })
}

/// Prepare a bulk batch off-lock, stopping at the first pure-input error (later documents can
/// never be reached before an earlier pure-input error, while earlier documents must still be
/// checked against stored state inside the transaction to preserve exact error-index ordering).
fn prepare_docs_off_lock(
    coll: &CollectionMeta,
    held_to: Option<StateMemory>,
    field_writer: Option<WriterId>,
    docs: Vec<Document>,
    room: &mut usize,
) -> Vec<Result<PreparedDoc>> {
    let mut out = Vec::with_capacity(docs.len());
    for doc in docs {
        match prepare_doc_off_lock(coll, held_to, field_writer, doc, room) {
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

fn shared_error_outcome(kind: SlotKind, err: &StorageError) -> OpOutcome {
    kind.failed(clone_shared_error(err))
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
        let slot = self.prepare_single_slot(coll, doc);
        match self.submit_combined_slot(slot) {
            OpOutcome::Single(res) => res,
            _ => unreachable!("single slot always returns single outcome"),
        }
    }

    /// Async counterpart to [`Self::submit_combined_insert`] that awaits follower completion on
    /// `tokio::sync::Notify` with zero `block_in_place` OS-thread handoffs for followers (ADR-299).
    pub(crate) async fn submit_combined_insert_async(
        &self,
        coll: &CollectionMeta,
        doc: Document,
    ) -> Result<(DocId, DocVersion)> {
        let slot = self.prepare_single_slot(coll, doc);
        match self.submit_combined_slot_async(slot).await {
            OpOutcome::Single(res) => res,
            _ => unreachable!("single slot always returns single outcome"),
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
        let slot = self.prepare_bulk_slot(coll, docs);
        match self.submit_combined_slot(slot) {
            OpOutcome::Bulk(res) => res,
            _ => unreachable!("bulk slot always returns bulk outcome"),
        }
    }

    /// Async counterpart to [`Self::submit_combined_insert_many`] (ADR-299).
    pub(crate) async fn submit_combined_insert_many_async(
        &self,
        coll: &CollectionMeta,
        docs: Vec<Document>,
    ) -> std::result::Result<Vec<(DocId, DocVersion)>, BulkInsertError> {
        if docs.is_empty() {
            return Ok(Vec::new());
        }
        let slot = self.prepare_bulk_slot(coll, docs);
        match self.submit_combined_slot_async(slot).await {
            OpOutcome::Bulk(res) => res,
            _ => unreachable!("bulk slot always returns bulk outcome"),
        }
    }

    fn prepare_single_slot(&self, coll: &CollectionMeta, doc: Document) -> Arc<Slot> {
        // Off-lock parallel CPU prep on caller's own thread.
        let field_writer =
            (coll.merge_policy == MergePolicy::Field).then(|| self.field_writer_id());
        let mut room = crate::index::MAX_READY_KEY_BYTES;
        let prepared = prepare_doc_off_lock(coll, self.held_to(), field_writer, doc, &mut room);
        let bodies = prepared.as_ref().map_or(0, |p| p.body.len());
        let payload_bytes = wave_bytes(bodies, room);
        Slot::new(
            OpPayload::Single { coll: coll.clone(), doc: Box::new(prepared) },
            1,
            payload_bytes,
            SlotKind::Single,
        )
    }

    fn prepare_bulk_slot(&self, coll: &CollectionMeta, docs: Vec<Document>) -> Arc<Slot> {
        let doc_count = docs.len();
        // Off-lock parallel CPU prep on caller's own thread.
        let field_writer =
            (coll.merge_policy == MergePolicy::Field).then(|| self.field_writer_id());
        let mut room = crate::index::MAX_READY_KEY_BYTES;
        let prepared = prepare_docs_off_lock(coll, self.held_to(), field_writer, docs, &mut room);
        let bodies = prepared.iter().map(|r| r.as_ref().map_or(0, |p| p.body.len())).sum();
        let payload_bytes = wave_bytes(bodies, room);
        Slot::new(
            OpPayload::Bulk { coll: coll.clone(), docs: prepared },
            doc_count,
            payload_bytes,
            SlotKind::Bulk,
        )
    }

    /// Run `run` in a transaction shared with the other clients' writes that are waiting for the
    /// writer, and answer once that transaction is durable (ADR-301).
    ///
    /// `run` is one request's whole write except the transaction's lifecycle, and may run on another
    /// caller's thread. It sees every write that ran before it in the transaction. An error it
    /// returns is its own caller's alone if it has changed nothing by then, which the shared writers
    /// note as they begin ([`WriteTxn::note_mutation`]).
    ///
    /// `None` when the request has to be made again in a transaction of its own: `run` asked for
    /// that, or another request of the wave failed part way and took the transaction with it.
    /// Nothing of this one was written then.
    pub(crate) fn submit_combined_mutation<T: Send + 'static>(
        &self,
        run: impl FnOnce(&Engine, &WriteTxn<'_>) -> Result<Combined<T>> + Send + 'static,
    ) -> Option<Result<T>> {
        let answer = Arc::new(Mutex::new(None));
        let room = Arc::clone(&answer);
        let mutation = Mutation {
            run: Box::new(move |engine, txn| {
                Ok(match run(engine, txn)? {
                    Combined::Done { answer, entry } => {
                        *room.lock() = Some(answer);
                        Combined::done((), entry)
                    }
                    Combined::RunAlone => Combined::RunAlone,
                })
            }),
            deadline: Deadline::current(),
            span: tracing::Span::current(),
        };
        let slot = Slot::new(OpPayload::Mutation(mutation), 1, 0, SlotKind::Mutation);
        let OpOutcome::Mutation(outcome) = self.submit_combined_slot(slot) else {
            unreachable!("a mutation slot always returns a mutation outcome")
        };
        match outcome {
            MutationOutcome::Answered => {
                Some(Ok(answer.lock().take().expect("a mutation that ran left its answer")))
            }
            MutationOutcome::Failed(err) => Some(Err(err)),
            MutationOutcome::RunAlone => None,
            MutationOutcome::Panicked(panic) => std::panic::resume_unwind(panic),
        }
    }

    fn enqueue_slot(&self, slot: &Arc<Slot>) -> bool {
        let combiner = self.combiner();
        let mut state = combiner.state.lock();
        match slot.kind {
            SlotKind::Single => state.singles.push_back(Arc::clone(slot)),
            SlotKind::Bulk => state.bulks.push_back(Arc::clone(slot)),
            SlotKind::Mutation => state.mutations.push_back(Arc::clone(slot)),
        }
        state.queued_ops += 1;
        state.queued_docs += slot.doc_count;
        state.queued_bytes = state.queued_bytes.saturating_add(slot.payload_bytes);

        if !state.leader_active {
            state.leader_active = true;
            true
        } else {
            let target_ops = state.linger_target_ops();
            let doc_cap = state.effective_doc_cap(state.has_interactive());
            // Wake a lingering leader immediately if we reached the wave target, doc cap, or byte cap.
            if (state.last_batch_ops > 1 && state.queued_ops >= target_ops)
                || state.queued_docs >= doc_cap
                || state.queued_bytes >= MAX_COMBINED_BYTES
            {
                combiner.leader_wake.notify_one();
            }
            false
        }
    }

    fn timeout_outcome(&self, slot: &Slot, enqueued_at: Instant) -> OpOutcome {
        let waited = enqueued_at.elapsed();
        self.record_writer_wait(waited);
        meter_writer_wait(waited);
        self.record_writer_wait_timeout();
        warn!(
            waited_ms = waited.as_millis() as u64,
            caller = slot.kind.holder().label(),
            "a combined write gave up waiting for the storage writer; another transaction \
             held it for the whole wait"
        );
        slot.kind.failed(StorageError::WriterBusy { waited })
    }

    /// Enqueue `slot`, wait as a follower or run as leader, and return its outcome.
    fn submit_combined_slot(&self, slot: Arc<Slot>) -> OpOutcome {
        let enqueued_at = Instant::now();
        let budget = write_wait_budget();
        let deadline = budget.and_then(|b| enqueued_at.checked_add(b));

        if self.enqueue_slot(&slot) {
            return blocking(|| self.run_combiner_leader(&slot));
        }

        // Follower path: wait on our private slot condvar inside `blocking(...)`, honoring
        // `write_wait_budget()` only until a leader dequeues our slot.
        match self.wait_as_follower(&slot, deadline) {
            WaitEvent::Done(outcome) => {
                // The wait a transaction of its own would have recorded as it took the writer.
                let dequeued_at = slot.state.lock().dequeued_at;
                if let Some(at) = dequeued_at {
                    let waited = at.saturating_duration_since(enqueued_at);
                    self.record_writer_wait(waited);
                    meter_writer_wait(waited);
                }
                outcome
            }
            WaitEvent::BecameLeader => blocking(|| self.run_combiner_leader(&slot)),
            WaitEvent::TimedOut => self.timeout_outcome(&slot, enqueued_at),
        }
    }

    /// Async enqueue + follower wait on `tokio::sync::Notify` (ADR-299). Only the elected leader
    /// enters `blocking(...)`; followers never consume blocking OS threads while waiting.
    async fn submit_combined_slot_async(&self, slot: Arc<Slot>) -> OpOutcome {
        let enqueued_at = Instant::now();
        let budget = write_wait_budget();
        let deadline = budget.and_then(|b| enqueued_at.checked_add(b));

        if self.enqueue_slot(&slot) {
            return blocking(|| self.run_combiner_leader(&slot));
        }

        match self.wait_as_follower_async(&slot, deadline).await {
            WaitEvent::Done(outcome) => outcome,
            WaitEvent::BecameLeader => blocking(|| self.run_combiner_leader(&slot)),
            WaitEvent::TimedOut => self.timeout_outcome(&slot, enqueued_at),
        }
    }

    async fn wait_as_follower_async(
        &self,
        slot: &Arc<Slot>,
        deadline: Option<Instant>,
    ) -> WaitEvent {
        let combiner = self.combiner();
        let mut drop_guard = AsyncFollowerGuard::new(combiner, slot);

        loop {
            let notified = slot.async_ready.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let dequeued = {
                let mut inner = slot.state.lock();
                if let Some(outcome) = inner.outcome.take() {
                    drop_guard.disarm();
                    return WaitEvent::Done(outcome);
                }
                if inner.promoted_to_leader {
                    inner.promoted_to_leader = false;
                    drop_guard.disarm();
                    return WaitEvent::BecameLeader;
                }
                inner.dequeued
            };

            if dequeued {
                notified.await;
                continue;
            }

            let timed_out = match deadline {
                Some(d) => {
                    let remaining = d.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        true
                    } else {
                        tokio::time::timeout(remaining, notified).await.is_err()
                    }
                }
                None => {
                    notified.await;
                    false
                }
            };

            if timed_out {
                let mut state = combiner.state.lock();
                let mut inner = slot.state.lock();
                if let Some(outcome) = inner.outcome.take() {
                    drop_guard.disarm();
                    return WaitEvent::Done(outcome);
                }
                if inner.promoted_to_leader {
                    inner.promoted_to_leader = false;
                    drop_guard.disarm();
                    return WaitEvent::BecameLeader;
                }
                if inner.dequeued {
                    continue;
                }
                inner.cancelled = true;
                inner.payload = None;
                state.forget(slot);
                drop_guard.disarm();
                return WaitEvent::TimedOut;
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
                    state.forget(slot);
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
                    next.notify();
                }
                return outcome;
            }

            // Phase A: Adaptive micro-linger BEFORE acquiring `writer_gate` (0 µs for solo writes,
            // continuation waves, or when a deferred bulk is due to drain).
            if !continuation {
                self.adaptive_micro_linger();
            }

            // Phase B: Acquire a `WriteTxn` via `Engine::begin_write` BEFORE draining
            // queues, so any writers arriving while we wait on `writer_gate` ride in this wave.
            let mut txn = match self.begin_write(own_slot.kind.holder()) {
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
                            state.forget(own_slot);
                        }
                        drop(inner);
                        leader_guard.active = false;
                        promote_next_or_clear_locked(&mut state)
                    };
                    if let Some(next_slot) = next {
                        next_slot.notify();
                    }
                    return own_slot.kind.failed(StorageError::WriterBusy { waited });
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
                        let outcome = shared_error_outcome(slot.kind, &err);
                        if Arc::ptr_eq(&slot, own_slot) {
                            own_outcome = Some(outcome);
                        } else {
                            slot.deliver(outcome);
                        }
                    }
                    return own_outcome
                        .unwrap_or_else(|| shared_error_outcome(own_slot.kind, &err));
                }
            };
            let hold_started = Instant::now();
            let committed = self.log.load().now();

            #[cfg(test)]
            panic_hook::maybe_panic_before_drain(self);

            // Phase C: Drain the inserts (singles first with bounded bulk anti-starvation). The
            // mutations stay queued until each is run.
            let (drained_slots, payloads, batch_docs, has_bulk, has_mutations, budget) = {
                let mut state = combiner.state.lock();
                let (slots, payloads, docs, has_bulk) = drain_batch_locked(&mut state);
                let has_mutations = has_live_locked(&mut state.mutations);
                (slots, payloads, docs, has_bulk, has_mutations, state.mutation_budget())
            };
            if drained_slots.is_empty() && !has_mutations {
                debug_assert!(has_mutations, "combiner leader drained an empty batch");
                let _ = txn.abort();
                if let Some(outcome) = own_slot.take_outcome() {
                    if let Some(next) = leader_guard.handoff_only() {
                        next.notify();
                    }
                    return outcome;
                }
                let still_queued = {
                    let inner = own_slot.state.lock();
                    !inner.cancelled && !inner.dequeued && inner.payload.is_some()
                };
                if !still_queued {
                    if let Some(next) = leader_guard.handoff_only() {
                        next.notify();
                    }
                    let err = StorageError::Database("combiner leader lost its own slot".into());
                    return shared_error_outcome(own_slot.kind, &err);
                }
                continuation = true;
                continue;
            }
            let mut batch_guard = DrainedBatchGuard::new(drained_slots);

            // Attribute the hold accurately (`Bulk` if any bulk op is included, `Write` otherwise).
            txn.set_holder(if has_bulk { WriterHolder::Bulk } else { WriterHolder::Write });

            #[cfg(test)]
            panic_hook::maybe_panic_in_batch(self);

            // From here to the end of the commit this thread works for every request of the wave,
            // so the deadline of the one it is serving itself is set aside (ADR-266).
            let leaders_deadline = Deadline::suspend();

            // Phase D: Execute every insert with 2-phase zero-mutation isolation over one
            // `BulkWriteTables`, then the mutations, each seeing what ran before it.
            let mut wave = if payloads.is_empty() {
                Wave::default()
            } else {
                self.execute_combined_batch(&txn, payloads)
            };
            let mut mutating = Duration::ZERO;
            if wave.failed.is_none() {
                let started = Instant::now();
                self.run_mutations(&txn, &mut batch_guard, &mut wave, budget);
                mutating = started.elapsed();
            }
            let Wave { staged, entries, succeeded_ops, failed, spent, .. } = wave;
            let batch_ops = batch_guard.slots.len();

            // Phase E: Commit (or abort if 0 ops succeeded), publish, hand off, and wake followers.
            let mut committing = None;
            let final_outcomes: Vec<OpOutcome> = if let Some(err) = failed {
                // An operation failed after it had changed something, and nothing takes its changes
                // back but the abort. A mutation is made again by its caller; an insert, whose
                // documents were consumed, is answered with what happened.
                let _ = txn.abort();
                staged
                    .into_iter()
                    .zip(&batch_guard.slots)
                    .map(|(s, slot)| match s {
                        StagedOp::Rejected(o) => o,
                        StagedOp::Applied(_) if slot.kind == SlotKind::Mutation => {
                            OpOutcome::Mutation(MutationOutcome::RunAlone)
                        }
                        StagedOp::Applied(_) => shared_error_outcome(slot.kind, &err),
                    })
                    .collect()
            } else if succeeded_ops == 0 {
                let _ = txn.abort();
                staged
                    .into_iter()
                    .map(|s| match s {
                        StagedOp::Rejected(o) | StagedOp::Applied(o) => o,
                    })
                    .collect()
            } else {
                txn.set_combined_inline(succeeded_ops as u64);
                let commit_started = Instant::now();
                let committed = txn.commit();
                committing = Some(commit_started.elapsed());
                match committed {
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
                                StagedOp::Applied(_) => {
                                    shared_error_outcome(batch_guard.slots[idx].kind, &commit_err)
                                }
                            })
                            .collect()
                    }
                }
            };

            drop(leaders_deadline);

            let ended_at = Instant::now();
            // The bulk cap follows what the inserts and the commit cost, not the mutations. What the wave adds to the next
            // checkpoint is part of it: a log on a fast disk says nothing of the database file's.
            let wave_hold =
                ended_at.saturating_duration_since(hold_started).saturating_sub(mutating)
                    + self.log.load().cost_since(committed);
            if let Some(took) = committing {
                combiner.state.lock().record_commit(took);
            }
            let slots = batch_guard.take_slots();
            let own_in_batch = slots.iter().any(|s| Arc::ptr_eq(s, own_slot));

            // Update adaptive linger + EWMA wave-hold stats and, if our own op completed in this
            // wave, hand off leadership BEFORE waking followers so woken callers immediately see
            // fresh state.
            let next_leader = if own_in_batch {
                leader_guard.finish_and_handoff(batch_ops, batch_docs, wave_hold, ended_at)
            } else {
                let mut state = combiner.state.lock();
                state.record_wave_stats(batch_ops, batch_docs, wave_hold, ended_at);
                None
            };
            if let Some(next_slot) = next_leader {
                next_slot.notify();
            }

            let mut own_outcome = None;
            for (slot, outcome) in slots.into_iter().zip(final_outcomes) {
                if Arc::ptr_eq(&slot, own_slot) {
                    own_outcome = Some(outcome);
                } else {
                    slot.deliver(outcome);
                }
            }

            drop(spent);
            if let Some(outcome) = own_outcome {
                return outcome;
            }
            // Otherwise our own slot is still queued (e.g. a bulk op deferred behind singles);
            // keep leadership and run the next wave immediately without lingering.
            continuation = true;
        }
    }

    /// Adaptive micro-linger before `begin_write`:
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
        let target_ops = state.linger_target_ops();
        let doc_cap = state.effective_doc_cap(state.has_interactive());
        if state.queued_ops >= target_ops
            || state.queued_docs >= doc_cap
            || state.queued_bytes >= MAX_COMBINED_BYTES
        {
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
            while state.queued_ops < state.linger_target_ops()
                && state.queued_docs < state.effective_doc_cap(state.has_interactive())
                && state.queued_bytes < MAX_COMBINED_BYTES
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
    /// using a wave-wide Phase 1 (read-only validation) -> Phase 2 (sorted `CursorMut` table-by-table
    /// bulk-splicing) split with strict all-or-nothing per-request error isolation (ADR-299).
    fn execute_combined_batch(&self, txn: &WriteTxn<'_>, payloads: Vec<OpPayload>) -> Wave {
        let op_count = payloads.len();

        let mut tables = match BulkWriteTables::open_for_write(txn) {
            Ok(t) => t,
            Err(e) => {
                // Every op is answered with the failure, and no mutation runs after it.
                let staged = payloads.iter().map(|_| StagedOp::Applied(PENDING)).collect();
                return Wave { staged, failed: Some(e), ..Wave::default() };
            }
        };

        // ---- Wave-Wide Phase 1 (READ-ONLY — zero redb mutations, zero HLC stamps minted) ----
        let mut staged: Vec<Option<StagedOp>> = (0..op_count).map(|_| None).collect();
        let documents = payloads.iter().map(OpPayload::documents).sum();
        let mut ids = WaveIds { vacant: Vacant::for_wave_of(documents), ..WaveIds::default() };
        let mut wave_unique_keys: HashMap<(u64, u32), HashSet<Vec<u8>>> = HashMap::new();
        let mut accepted: Vec<AcceptedWaveOp> = Vec::with_capacity(op_count);
        let mut total_accepted_docs = 0usize;

        for (op_idx, payload) in payloads.into_iter().enumerate() {
            match payload {
                OpPayload::Single { coll, doc } => {
                    let validated = self.validate_single_in_wave(
                        txn,
                        &mut tables,
                        &coll,
                        *doc,
                        (&mut ids, &accepted),
                        &wave_unique_keys,
                    );
                    ids.settle(validated.is_ok());
                    match validated {
                        Ok(validated) => {
                            if op_idx + 1 < op_count {
                                commit_unique_keys_to_wave(
                                    &tables,
                                    coll.id.0,
                                    &validated,
                                    &mut wave_unique_keys,
                                );
                            }
                            total_accepted_docs += 1;
                            accepted.push(AcceptedWaveOp {
                                op_idx,
                                is_bulk: false,
                                coll,
                                docs: vec![validated],
                            });
                        }
                        Err(phase1_err) => {
                            staged[op_idx] =
                                Some(StagedOp::Rejected(OpOutcome::Single(Err(phase1_err))));
                        }
                    }
                }
                OpPayload::Bulk { coll, docs } => {
                    let validated = self.validate_bulk_in_wave(
                        txn,
                        &mut tables,
                        &coll,
                        docs,
                        (&mut ids, &accepted),
                        &wave_unique_keys,
                    );
                    ids.settle(validated.is_ok());
                    match validated {
                        Ok(validated_docs) => {
                            if op_idx + 1 < op_count {
                                for vd in &validated_docs {
                                    commit_unique_keys_to_wave(
                                        &tables,
                                        coll.id.0,
                                        vd,
                                        &mut wave_unique_keys,
                                    );
                                }
                            }
                            total_accepted_docs += validated_docs.len();
                            accepted.push(AcceptedWaveOp {
                                op_idx,
                                is_bulk: true,
                                coll,
                                docs: validated_docs,
                            });
                        }
                        Err(phase1_err) => {
                            staged[op_idx] =
                                Some(StagedOp::Rejected(OpOutcome::Bulk(Err(phase1_err))));
                        }
                    }
                }
                OpPayload::Mutation(_) => unreachable!("mutations are not drained with inserts"),
            }
        }

        if accepted.is_empty() {
            let staged = staged
                .into_iter()
                .map(|s| s.expect("every rejected op recorded its outcome"))
                .collect();
            return Wave { staged, ..Wave::default() };
        }

        // ---- Wave-Wide Phase 2 (mint stamps in exact apply order, then bulk-splice sorted) ----
        let succeeded_ops = accepted.len();
        let mut doc_writes = Vec::with_capacity(total_accepted_docs);
        let mut index_writes: Vec<(u64, u32, Vec<u8>, Vec<u8>)> = Vec::new();
        let mut oplog_entries = Vec::with_capacity(total_accepted_docs);
        let mut fresh = Vec::with_capacity(total_accepted_docs);
        let mut any_loss_entries = false;
        let mut documents = Vec::with_capacity(total_accepted_docs);

        let phase2_result: Result<()> = (|| {
            for op in accepted {
                if op.is_bulk {
                    let mut ids = Vec::with_capacity(op.docs.len());
                    for item in op.docs {
                        let mode = match item.field_template {
                            Some(tmpl) => InsertMode::PreparedTemplate(tmpl),
                            None => InsertMode::Plain,
                        };
                        let res = self.stage_insert_for_batch(
                            txn,
                            &tables,
                            &op.coll,
                            &item.doc,
                            item.checked,
                            mode,
                            oplog_entries.len(),
                        )?;
                        if let Some((cache_pos, planned)) = item.planned_indexes {
                            tables.stage_planned_indexes_for_insert(
                                &op.coll,
                                cache_pos,
                                &res.doc_write.key,
                                planned,
                                &mut index_writes,
                            );
                        }
                        ids.push((res.id, res.version));
                        doc_writes.push(res.doc_write);
                        documents.push(item.doc);
                        oplog_entries.push(res.entry);
                        fresh.push(res.fresh);
                        if !res.loss_entries.is_empty() {
                            any_loss_entries = true;
                            oplog_entries.extend(res.loss_entries);
                            fresh.resize(oplog_entries.len(), None);
                        }
                    }
                    staged[op.op_idx] = Some(StagedOp::Applied(OpOutcome::Bulk(Ok(ids))));
                } else {
                    let item = op.docs.into_iter().next().expect("single op has 1 doc");
                    let mode = match item.field_template {
                        Some(tmpl) => InsertMode::PreparedTemplate(tmpl),
                        None => InsertMode::Plain,
                    };
                    let res = self.stage_insert_for_batch(
                        txn,
                        &tables,
                        &op.coll,
                        &item.doc,
                        item.checked,
                        mode,
                        oplog_entries.len(),
                    )?;
                    if let Some((cache_pos, planned)) = item.planned_indexes {
                        tables.stage_planned_indexes_for_insert(
                            &op.coll,
                            cache_pos,
                            &res.doc_write.key,
                            planned,
                            &mut index_writes,
                        );
                    }
                    staged[op.op_idx] =
                        Some(StagedOp::Applied(OpOutcome::Single(Ok((res.id, res.version)))));
                    doc_writes.push(res.doc_write);
                    documents.push(item.doc);
                    oplog_entries.push(res.entry);
                    fresh.push(res.fresh);
                    if !res.loss_entries.is_empty() {
                        any_loss_entries = true;
                        oplog_entries.extend(res.loss_entries);
                        fresh.resize(oplog_entries.len(), None);
                    }
                }
            }

            // Flush Phase 2 table-by-table in sorted key order via `CursorMut::insert_before`.
            if !index_writes.is_empty() {
                index_writes.sort_unstable();
                index_writes.dedup();
                tables.splice_index_entries(txn, &index_writes)?;
            }
            tables.store_wave(txn, &mut doc_writes, &oplog_entries, &fresh)?;
            tables.finish(txn)?;
            Ok(())
        })();

        if let Err(phase2_err) = phase2_result {
            let staged =
                staged.into_iter().map(|slot| slot.unwrap_or(StagedOp::Applied(PENDING))).collect();
            return Wave { staged, failed: Some(phase2_err), ..Wave::default() };
        }

        if any_loss_entries {
            oplog_entries.retain(|e| e.kind != OpKind::LossRecord);
        }
        let staged =
            staged.into_iter().map(|s| s.expect("every op produced a staged outcome")).collect();
        let spent = Spent { _documents: documents, _rows: doc_writes };
        Wave { staged, entries: oplog_entries, succeeded_ops, wrote: true, failed: None, spent }
    }

    /// Run the queued mutations on the wave's transaction, oldest first, until none is waiting or
    /// the wave is full. Requests that arrive meanwhile are taken too.
    ///
    /// Each slot goes to `batch` as it leaves its queue, with its outcome at the same place in
    /// `wave.staged`. An outcome that rests on writes of this transaction, its own or an earlier
    /// request's, is `Applied` and stands only if the transaction commits.
    fn run_mutations(
        &self,
        txn: &WriteTxn<'_>,
        batch: &mut DrainedBatchGuard,
        wave: &mut Wave,
        budget: Duration,
    ) {
        let started = Instant::now();
        let mut bytes = 0usize;
        let mut ran = 0usize;
        while ran == 0
            || (batch.slots.len() < MAX_COMBINED_OPS
                && bytes < MAX_COMBINED_BYTES
                && started.elapsed() < budget)
        {
            let Some((slot, mutation)) = pop_mutation_locked(&mut self.combiner().state.lock())
            else {
                break;
            };
            ran += 1;
            batch.slots.push(slot);

            let _deadline = Deadline::adopt(mutation.deadline);
            txn.take_mutated();
            let entries_before = txn.entry_bytes();
            let run = mutation.run;
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                mutation.span.in_scope(|| run(self, txn))
            }));
            let changed = txn.take_mutated();
            let rests_on_writes = wave.wrote || changed;

            let (outcome, failure) = match result {
                Ok(Ok(Combined::Done { entry, .. })) => {
                    debug_assert_eq!(entry.is_some(), changed, "a mutation logs what it changes");
                    if let Some(entry) = entry {
                        let keys = (txn.entry_bytes() - entries_before) / KEY_BYTES_FOR_ONE;
                        bytes += entry.body.as_ref().map_or(0, Vec::len).max(keys);
                        wave.entries.push(entry);
                        wave.succeeded_ops += 1;
                        wave.wrote = true;
                    }
                    (MutationOutcome::Answered, None)
                }
                Ok(Ok(Combined::RunAlone)) => (MutationOutcome::RunAlone, None),
                Ok(Err(err)) => {
                    let shared = changed.then(|| clone_shared_error(&err));
                    (MutationOutcome::Failed(err), shared)
                }
                Err(panic) => (
                    MutationOutcome::Panicked(panic),
                    changed.then(|| StorageError::Database("a combined write panicked".into())),
                ),
            };
            let outcome = OpOutcome::Mutation(outcome);
            if failure.is_some() {
                // Its own answer is the failure, whatever becomes of the others.
                wave.staged.push(StagedOp::Rejected(outcome));
                wave.failed = failure;
                return;
            }
            wave.staged.push(if rests_on_writes {
                StagedOp::Applied(outcome)
            } else {
                StagedOp::Rejected(outcome)
            });
        }
    }

    /// Read-only Phase 1 validation for a single-document insert inside a wave.
    fn validate_single_in_wave<'txn>(
        &self,
        txn: &'txn WriteTxn<'_>,
        tables: &mut BulkWriteTables<'txn>,
        coll: &CollectionMeta,
        prepared: Result<PreparedDoc>,
        (ids, accepted): (&mut WaveIds, &[AcceptedWaveOp]),
        wave_unique_keys: &HashMap<(u64, u32), HashSet<Vec<u8>>>,
    ) -> Result<ValidatedWaveDoc> {
        let mut prepared = prepared?;
        self.check_validation(coll, None, &prepared.doc)?;
        if !ids.take(coll, &prepared, accepted, &[]) {
            return Err(id_is_taken(&prepared));
        }
        let prior_meta = probe_existing_for_insert(tables, coll, &prepared, &mut ids.vacant)?;
        let places = tables.places_of_ready_keys(txn, coll)?;
        let planned_indexes = tables.plan_indexes_for_insert(
            self,
            txn,
            coll,
            &prepared.doc,
            &prepared.key,
            Some((&places, &mut prepared.index_keys)),
            Some(wave_unique_keys),
            None,
            &mut RequestEntries::default(),
        )?;
        let field_template = if coll.merge_policy == MergePolicy::Field {
            let writer = self.field_writer(coll)?;
            if prior_meta.is_none()
                && let Some(tmpl) = prepared.field_template
                && tmpl.writer() == writer.writer
            {
                Some(tmpl)
            } else {
                let _ = self.validate_insert(
                    writer,
                    prior_meta.as_deref(),
                    &prepared.doc,
                    prepared.body.len(),
                )?;
                None
            }
        } else {
            None
        };
        Ok(ValidatedWaveDoc {
            doc: prepared.doc,
            checked: CheckedInsert {
                id: prepared.id,
                key: prepared.key,
                body: prepared.body,
                prior_meta,
            },
            planned_indexes,
            field_template,
        })
    }

    /// Read-only Phase 1 validation for a bulk `insert_many` inside a wave (all-or-nothing).
    fn validate_bulk_in_wave<'txn>(
        &self,
        txn: &'txn WriteTxn<'_>,
        tables: &mut BulkWriteTables<'txn>,
        coll: &CollectionMeta,
        prepared_docs: Vec<Result<PreparedDoc>>,
        (ids, accepted): (&mut WaveIds, &[AcceptedWaveOp]),
        wave_unique_keys: &HashMap<(u64, u32), HashSet<Vec<u8>>>,
    ) -> std::result::Result<Vec<ValidatedWaveDoc>, BulkInsertError> {
        let len = prepared_docs.len();
        let has_any_index =
            tables.has_any_index(txn, coll).map_err(BulkInsertError::transaction)?;
        let places =
            tables.places_of_ready_keys(txn, coll).map_err(BulkInsertError::transaction)?;
        let has_unique = has_any_index
            && tables.has_unique_index(txn, coll).map_err(BulkInsertError::transaction)?;
        let mut seen_unique_keys: Option<HashSet<(u32, Vec<u8>)>> =
            (has_unique && len > 1).then(|| HashSet::with_capacity(len));

        // Phase 1a (READ-ONLY): pure-input errors, validation, DOCS + wave + intra-batch `_id`
        // uniqueness, and secondary index keyability + uniqueness.
        let mut stage1: Vec<ValidatedWaveDoc> = Vec::with_capacity(len);
        let mut entries = RequestEntries::default();
        for (index, item) in prepared_docs.into_iter().enumerate() {
            let mut prepared =
                item.map_err(|source| BulkInsertError { index: Some(index), source })?;
            self.check_validation(coll, None, &prepared.doc)
                .map_err(|source| BulkInsertError { index: Some(index), source })?;
            if !ids.take(coll, &prepared, accepted, &stage1) {
                return Err(BulkInsertError { index: Some(index), source: id_is_taken(&prepared) });
            }
            let prior_meta = probe_existing_for_insert(tables, coll, &prepared, &mut ids.vacant)
                .map_err(|source| BulkInsertError { index: Some(index), source })?;
            let planned_indexes = if has_any_index {
                tables
                    .plan_indexes_for_insert(
                        self,
                        txn,
                        coll,
                        &prepared.doc,
                        &prepared.key,
                        Some((&places, &mut prepared.index_keys)),
                        Some(wave_unique_keys),
                        seen_unique_keys.as_mut(),
                        &mut entries,
                    )
                    .map_err(|source| BulkInsertError { index: Some(index), source })?
            } else {
                None
            };
            stage1.push(ValidatedWaveDoc {
                doc: prepared.doc,
                checked: CheckedInsert {
                    id: prepared.id,
                    key: prepared.key,
                    body: prepared.body,
                    prior_meta,
                },
                planned_indexes,
                field_template: prepared.field_template,
            });
        }

        // Phase 1b (READ-ONLY): for `MergePolicy::Field`, validate every document's merge state
        // before mutating anything or minting any HLC stamp (preserves v0.70.1 error ordering
        // and ADR-208 non-minting).
        if coll.merge_policy == MergePolicy::Field {
            let writer = self
                .field_writer(coll)
                .map_err(|source| BulkInsertError { index: Some(0), source })?;
            for (index, item) in stage1.iter_mut().enumerate() {
                if item.checked.prior_meta.is_none()
                    && item
                        .field_template
                        .as_ref()
                        .is_some_and(|tmpl| tmpl.writer() == writer.writer)
                {
                    continue;
                }
                item.field_template = None;
                let _ = self
                    .validate_insert(
                        writer,
                        item.checked.prior_meta.as_deref(),
                        &item.doc,
                        item.checked.body.len(),
                    )
                    .map_err(|source| BulkInsertError { index: Some(index), source })?;
            }
        }

        Ok(stage1)
    }
}

/// Record a validated document's unique secondary index keys into the wave's
/// Phase 1 set (called ONLY after the entire owning op passed Phase 1).
fn commit_unique_keys_to_wave(
    tables: &BulkWriteTables<'_>,
    coll_id: u64,
    doc: &ValidatedWaveDoc,
    wave_unique_keys: &mut HashMap<(u64, u32), HashSet<Vec<u8>>>,
) {
    if let Some((cache_pos, planned)) = &doc.planned_indexes {
        for (idx_pos, keys, _) in planned {
            let (index_id, unique) = tables.cached_index_id_and_unique(*cache_pos, *idx_pos);
            if unique {
                let set = wave_unique_keys.entry((coll_id, index_id)).or_default();
                for k in keys {
                    set.insert(k.clone());
                }
            }
        }
    }
}

/// Read-only `DOCS` probe for Phase 1 insert validation: returns `Err(DuplicateKey)` if a live
/// document occupies `key`, or `Ok(prior_meta)` if absent or tombstoned.
fn probe_existing_for_insert(
    tables: &BulkWriteTables<'_>,
    coll: &CollectionMeta,
    prepared: &PreparedDoc,
    vacant: &mut Vacant,
) -> Result<Option<Vec<u8>>> {
    let key = prepared.key.as_slice();
    if vacant.holds(coll.id.0, key) {
        return Ok(None);
    }
    let row = if vacant.worth_finding() {
        match tables.docs.range((coll.id.0, key)..)?.next().transpose()? {
            Some((next, row)) if next.value() == (coll.id.0, key) => Some(row),
            next => {
                let next = next.as_ref().map(|(next, _)| next.value());
                let until = next.filter(|(of, _)| *of == coll.id.0).map(|(_, key)| key);
                vacant.found(coll.id.0, key, until);
                None
            }
        }
    } else {
        tables.docs.get((coll.id.0, key))?
    };
    let (occupied, prior_meta) = match row {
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
        return Err(id_is_taken(prepared));
    }
    Ok(prior_meta)
}

/// Prune any cancelled slots at the front of `queue` and report whether a live one is waiting.
fn has_live_locked(queue: &mut VecDeque<Arc<Slot>>) -> bool {
    while let Some(front) = queue.front() {
        if front.state.lock().cancelled {
            queue.pop_front();
            continue;
        }
        return true;
    }
    false
}

/// Take the oldest waiting mutation, marking its slot `dequeued = true`.
fn pop_mutation_locked(state: &mut CombinerState) -> Option<(Arc<Slot>, Mutation)> {
    while let Some(slot) = state.mutations.pop_front() {
        let mut inner = slot.state.lock();
        if inner.cancelled {
            continue;
        }
        inner.dequeued = true;
        inner.dequeued_at = Some(Instant::now());
        let payload = inner.payload.take().expect("non-cancelled queued slot carries payload");
        drop(inner);
        state.forget(&slot);
        let OpPayload::Mutation(mutation) = payload else {
            unreachable!("only mutations wait in their queue")
        };
        return Some((slot, mutation));
    }
    None
}

/// Drain up to `MAX_COMBINED_OPS` / `effective_doc_cap` / `MAX_COMBINED_BYTES` from `singles`
/// first, then `bulks`, marking every drained slot `dequeued = true`.
///
/// Bounded anti-starvation: if a previous wave drained zero bulks while a non-cancelled bulk was
/// waiting (`bulk_skipped_waves >= 1`), drain the head non-cancelled bulk first (then fill any
/// remaining op/doc/byte budget with singles and further bulks) so bulks with
/// `doc_count >= MAX_COMBINED_DOCS` cannot starve under continuous single-insert traffic.
/// Always drains at least 1 op if any non-cancelled op exists.
fn drain_batch_locked(state: &mut CombinerState) -> (Vec<Arc<Slot>>, Vec<OpPayload>, usize, bool) {
    let mut slots = Vec::with_capacity(state.queued_ops.min(MAX_COMBINED_OPS));
    let mut payloads = Vec::with_capacity(slots.capacity());
    let mut docs_in_batch = 0usize;
    let mut bytes_in_batch = 0usize;
    let mut has_bulk = false;
    let mut has_singles = false;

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
            state.forget(&slot);
            docs_in_batch += slot.doc_count;
            bytes_in_batch = bytes_in_batch.saturating_add(slot.payload_bytes);
            has_bulk = true;
            slots.push(slot);
            payloads.push(payload);
            break;
        }
        state.bulk_skipped_waves = 0;
    }

    // 1. Drain singles first (W1 fairness), or fill remaining budget after a due bulk.
    // Peek `front.payload_bytes` before popping so the 4 MiB byte cap holds uniformly across
    // both `singles` and `bulks` (always taking at least one op when `slots` is empty).
    while slots.len() < MAX_COMBINED_OPS && docs_in_batch < MAX_COMBINED_DOCS {
        let Some(front) = state.singles.front() else {
            break;
        };
        let cancelled = front.state.lock().cancelled;
        if cancelled {
            state.singles.pop_front();
            continue;
        }
        if !slots.is_empty()
            && bytes_in_batch.saturating_add(front.payload_bytes) > MAX_COMBINED_BYTES
        {
            break;
        }
        let slot = state.singles.pop_front().expect("checked front");
        let mut inner = slot.state.lock();
        if inner.cancelled {
            continue;
        }
        inner.dequeued = true;
        let payload = inner.payload.take().expect("non-cancelled queued slot carries payload");
        drop(inner);
        state.forget(&slot);
        docs_in_batch += slot.doc_count;
        bytes_in_batch = bytes_in_batch.saturating_add(slot.payload_bytes);
        has_singles = true;
        slots.push(slot);
        payloads.push(payload);
    }

    // 2. Drain bulks while respecting MAX_COMBINED_OPS, the EWMA-budgeted effective doc cap
    // (strictly `MAX_COMBINED_DOCS` whenever singles rode in this wave or EWMA hold >= 20 ms),
    // and MAX_COMBINED_BYTES (always taking at least one op if `slots` is empty).
    let doc_cap = state.effective_doc_cap(has_singles || !state.mutations.is_empty());
    while slots.len() < MAX_COMBINED_OPS {
        let Some(front) = state.bulks.front() else {
            break;
        };
        let cancelled = front.state.lock().cancelled;
        if cancelled {
            state.bulks.pop_front();
            continue;
        }
        if !slots.is_empty()
            && (docs_in_batch.saturating_add(front.doc_count) > doc_cap
                || bytes_in_batch.saturating_add(front.payload_bytes) > MAX_COMBINED_BYTES)
        {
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
        state.forget(&slot);
        docs_in_batch += slot.doc_count;
        bytes_in_batch = bytes_in_batch.saturating_add(slot.payload_bytes);
        has_bulk = true;
        slots.push(slot);
        payloads.push(payload);
    }

    if has_bulk {
        state.bulk_skipped_waves = 0;
    } else if has_live_locked(&mut state.bulks) {
        state.bulk_skipped_waves = state.bulk_skipped_waves.saturating_add(1);
    } else {
        state.bulk_skipped_waves = 0;
    }

    (slots, payloads, docs_in_batch, has_bulk)
}

/// Drain every non-cancelled slot across both queues when `begin_write` fails with a
/// terminal engine error (`Stopping`, `Halted`, or database failure).
fn drain_all_for_failure_locked(state: &mut CombinerState) -> Vec<Arc<Slot>> {
    let mut out = Vec::with_capacity(state.queued_ops);
    for queue in [&mut state.singles, &mut state.bulks, &mut state.mutations] {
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
    state.queued_bytes = 0;
    state.bulk_skipped_waves = 0;
    out
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Barrier};
    use std::time::{Duration, Instant};

    use bson::doc;
    use kimmy_core::{
        DocId, Error as CoreError, MergePolicy, ValidationAction, ValidationLevel, ValidatorSpec,
    };

    use crate::combiner::{
        AcceptedWaveOp, KEY_BYTES_FOR_ONE, MAX_COMBINED_BYTES, MAX_COMBINED_DOCS, PreparedDoc,
        ValidatedWaveDoc, WaveIds, panic_hook, prepare_doc_off_lock, wave_bytes,
    };
    use crate::docs::CheckedInsert;
    use crate::meta::CollectionMeta;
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

    /// The keys of ordinary documents do not come to what their bodies do. Many large keys take a
    /// wave's room, and an operation that has more of them than are made before the writer has all
    /// of it.
    #[test]
    fn an_operation_counts_for_its_index_keys_in_a_wave() {
        let all = crate::index::MAX_READY_KEY_BYTES;
        assert_eq!(wave_bytes(100, all), 100);
        assert_eq!(wave_bytes(100, all - 1600), 100);
        assert_eq!(wave_bytes(100, all - 16_000), 1000);
        assert_eq!(wave_bytes(100, 1), (all - 1) / 16);
        assert_eq!(wave_bytes(100, 0), MAX_COMBINED_BYTES);
        assert_eq!(wave_bytes(MAX_COMBINED_BYTES + 1, 0), MAX_COMBINED_BYTES + 1);
        // What all the operations of a wave may have in keys: what ends a commit of a request.
        assert_eq!(MAX_COMBINED_BYTES * KEY_BYTES_FOR_ONE, 64 << 20);
    }

    #[test]
    fn solo_insert_commits_immediately_with_zero_linger_and_exact_metrics() {
        let (engine, _dir, path) = open_coalesced();
        let coll = engine.create_collection("app", "items").unwrap();

        // Each insert is alone. A linger would be in every one of them, and a stall of a runner's disk, 228 ms once,
        // in one: so the quickest counts.
        let dur_slot = WriterHolder::Durability.slot();
        let mut quickest = Duration::MAX;
        for n in 1..=5 {
            let c0 = engine.commits();
            let f0 = engine.fsyncs();
            let g0 = engine.grouped_commits();
            let dh0 = engine.writer_hold().count[dur_slot];

            let started = Instant::now();
            let id =
                engine.insert(&coll, doc! { "_id": format!("solo-{n}"), "v": 41 + n }).unwrap();
            quickest = quickest.min(started.elapsed());

            assert_eq!(id, DocId::String(format!("solo-{n}")));
            assert_eq!(engine.commits() - c0, 1);
            assert_eq!(engine.fsyncs() - f0, 1);
            assert_eq!(engine.grouped_commits() - g0, 0);
            assert_eq!(engine.writer_hold().count[dur_slot] - dh0, 0);
        }
        assert!(quickest < Duration::from_millis(100), "solo inserts lingered: {quickest:?}");

        drop(engine);
        let reopened = Engine::open(&path).unwrap();
        let coll = reopened.get_collection("app", "items").unwrap();
        for n in 1..=5 {
            let id = DocId::String(format!("solo-{n}"));
            assert_eq!(reopened.get(&coll, &id).unwrap().unwrap().get_i32("v").unwrap(), 41 + n);
        }
    }

    /// What a lookup found free in one collection says nothing of another that the same wave writes to.
    #[test]
    fn a_stretch_without_rows_is_of_one_collection() {
        let (engine, _dir, _path) = open_coalesced();
        let empty = engine.create_collection("app", "empty").unwrap();
        let coll = engine.create_collection("app", "taken").unwrap();
        engine.insert(&coll, doc! { "_id": 5_i64 }).unwrap();

        let payloads = [
            engine.prepare_bulk_slot(&empty, vec![doc! { "_id": 1_i64 }, doc! { "_id": 2_i64 }]),
            engine.prepare_bulk_slot(&coll, vec![doc! { "_id": 5_i64 }]),
        ]
        .map(|slot| slot.state.lock().payload.take().unwrap());
        let txn = engine.begin_write(WriterHolder::Bulk).unwrap();
        let wave = engine.execute_combined_batch(&txn, payloads.into());
        assert!(matches!(wave.staged[0], super::StagedOp::Applied(super::OpOutcome::Bulk(Ok(_)))));
        assert!(matches!(
            wave.staged[1],
            super::StagedOp::Rejected(super::OpOutcome::Bulk(Err(_)))
        ));
        txn.abort().unwrap();
    }

    /// Whatever the order of the ids and whatever stands around them, an insert is refused for an id that a live document
    /// has, and for no other: also where a stretch without rows spares the lookup.
    #[test]
    fn an_id_is_found_taken_in_any_order_beside_any_rows() {
        for policy in [MergePolicy::Field, MergePolicy::Document] {
            let (engine, _dir, _path) = open_coalesced();
            let coll = |name: &str| {
                engine.create_collection_with_policy("app", name, policy, None).unwrap()
            };
            // Neighbours on either side in `DOCS`, whichever ids the names give.
            let colls = [coll("a"), coll("b"), coll("c")];
            let mut standing = [const { std::collections::BTreeSet::<i64>::new() }; 3];
            let mut state = 0x9e37_79b9_7f4a_7c15u64;
            let mut below = move |n: u64| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state % n
            };
            let (mut taken, mut refused) = (0, 0);
            for _ in 0..400 {
                let which = below(3) as usize;
                let (coll, standing) = (&colls[which], &mut standing[which]);
                if below(4) == 0
                    && let Some(id) = standing.iter().nth(below(20) as usize).copied()
                {
                    assert!(engine.delete(coll, &DocId::Int64(id)).unwrap());
                    standing.remove(&id);
                    continue;
                }
                let (from, len) = (below(1_500) as i64, below(12) as i64 + 1);
                let mut ids: Vec<i64> = match below(4) {
                    0 => (from..from + len).collect(),
                    1 => (from..from + len).rev().collect(),
                    2 => (from..from + 7 * len).step_by(7).collect(),
                    _ => (0..len).map(|_| below(1_500) as i64).collect(),
                };
                let mut seen = std::collections::HashSet::new();
                ids.retain(|id| seen.insert(*id));
                let first_taken = ids.iter().position(|id| standing.contains(id));
                let documents = ids.iter().map(|id| doc! { "_id": *id }).collect();
                match (engine.insert_many_versioned(coll, documents), first_taken) {
                    (Ok(_), None) => {
                        standing.extend(ids);
                        taken += 1;
                    }
                    (Err(error), Some(at)) => {
                        assert_eq!(error.index, Some(at), "{ids:?}: {error:?}");
                        refused += 1;
                    }
                    (answer, expected) => panic!("{ids:?}: {expected:?}, and {answer:?}"),
                }
            }
            assert!(taken > 50 && refused > 50, "premise: both came up: {taken}, {refused}");
        }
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

    /// The keys that a caller makes before it has the writer are of the indexes that its copy of the collection names. The
    /// rows are of those that there are: with an index made since, one dropped, and one dropped and made again of another
    /// field under its name, which gives it the same id.
    #[test]
    fn index_rows_are_of_the_indexes_that_there_are_and_not_of_the_callers_copy() {
        use redb::{ReadableDatabase as _, ReadableTable as _};

        let (engine, _dir, _path) = open_coalesced();
        engine.create_collection("app", "keys").unwrap();
        let make = |name: &str, field: &str, unique: bool| {
            let fields = vec![IndexField::ascending(field)];
            engine.create_index("app", "keys", fields, unique, Some(name.into())).unwrap();
        };
        make("stays", "a", false);
        make("again", "a", false);
        make("goes", "b", false);
        let before = engine.get_collection("app", "keys").unwrap();
        engine.drop_index("app", "keys", "again").unwrap();
        make("again", "b", false);
        engine.drop_index("app", "keys", "goes").unwrap();
        make("new", "c", true);
        let now = engine.get_collection("app", "keys").unwrap();
        let id = |of: &CollectionMeta, name: &str| {
            of.indexes.iter().find(|index| index.name == name).unwrap().id
        };
        assert_eq!(id(&before, "again"), id(&now, "again"), "premise: one id for both");

        let doc = |id: i64| doc! { "_id": id, "a": id, "b": [id, id + 100], "c": -id };
        let mut docs = Vec::new();
        for (coll, first) in [(&before, 0), (&now, 10), (&before, 20)] {
            engine.insert(coll, doc(first)).unwrap();
            engine.insert_many(coll, (first + 1..first + 5).map(doc).collect()).unwrap();
            docs.extend((first..first + 5).map(doc));
        }
        // A unique index that the caller does not know of refuses all the same.
        let again = doc! { "_id": 99, "c": -3_i64 };
        for result in [
            engine.insert(&before, again.clone()).map(|_| ()),
            engine.insert_many(&before, vec![again]).map(|_| ()).map_err(|e| e.source),
        ] {
            let refused = matches!(
                result,
                Err(StorageError::Core(CoreError::UniqueViolation { ref index, .. })) if index == "new"
            );
            assert!(refused, "{result:?}");
        }

        let mut expected = Vec::new();
        for index in &now.indexes {
            for doc in &docs {
                let of = crate::docs::doc_key(&DocId::Int64(doc.get_i64("_id").unwrap())).unwrap();
                for key in crate::index::index_keys(index, doc).unwrap() {
                    expected.push((now.id.0, index.id, key, of.clone()));
                }
            }
        }
        expected.sort();
        let txn = engine.db().begin_read().unwrap();
        let stored: Vec<_> = txn
            .open_table(crate::tables::INDEX_ENTRIES)
            .unwrap()
            .iter()
            .unwrap()
            .map(|row| {
                let row = row.unwrap();
                let (coll, index, key, doc) = row.0.value();
                (coll, index, key.to_vec(), doc.to_vec())
            })
            .collect();
        assert_eq!(stored, expected);
        let again = engine.get_collection("app", "keys").unwrap();
        let multikey: Vec<_> = again.indexes.iter().map(|i| (&*i.name, i.multikey)).collect();
        assert!(multikey.contains(&("again", true)) && multikey.contains(&("stays", false)));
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
    fn the_durable_class_bypasses_the_combiner() {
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

        // And back.
        engine.set_durability(DurabilityClass::Durable, Duration::ZERO);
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

    #[test]
    fn adaptive_wave_cap_scales_on_fast_waves_caps_bytes_and_clamps_on_slow_disk() {
        use crate::combiner::{
            FAST_WAVE_HOLD_THRESHOLD, MAX_ADAPTIVE_COMBINED_DOCS, MAX_COMBINED_BYTES,
        };

        let combiner = super::WriteCombiner::new();
        let now = Instant::now();
        {
            let mut st = combiner.state.lock();
            // Initially (no bulk waves recorded): strictly base 1,000 docs.
            assert_eq!(st.effective_doc_cap(false), MAX_COMBINED_DOCS);
            assert_eq!(st.effective_doc_cap(true), MAX_COMBINED_DOCS);

            // A solo 1-doc fast wave must NOT prematurely widen the bulk cap.
            st.record_wave_stats(1, 1, Duration::from_millis(2), now);
            assert_eq!(st.effective_doc_cap(false), MAX_COMBINED_DOCS);
            assert_eq!(st.linger_target_ops(), 1);

            // Sustained fast bulk waves (< 10 ms) scale up to MAX_ADAPTIVE_COMBINED_DOCS (3,200).
            st.record_wave_stats(
                10,
                1_000,
                Duration::from_millis(8),
                now + Duration::from_millis(1),
            );
            assert_eq!(st.effective_doc_cap(false), MAX_ADAPTIVE_COMBINED_DOCS);
            // When singles are present in the wave, W1 fairness still pins cap to 1,000!
            assert_eq!(st.effective_doc_cap(true), MAX_COMBINED_DOCS);

            // Intermediate fast hold (15 ms): scales proportionally between 1,000 and 3,200.
            st.ewma_wave_hold_us = Some(15_000);
            let mid = st.effective_doc_cap(false);
            assert!(
                mid > MAX_COMBINED_DOCS && mid < MAX_ADAPTIVE_COMBINED_DOCS,
                "expected proportional mid cap, got {mid}"
            );

            // Slow / rotational disk wave (>= 20 ms EWMA): immediately clamps to 1,000.
            st.ewma_wave_hold_us = Some(FAST_WAVE_HOLD_THRESHOLD.as_micros() as u64);
            assert_eq!(st.effective_doc_cap(false), MAX_COMBINED_DOCS);

            // Sudden slow-disk spike (>= 40 ms) overrides a fast EWMA immediately on the next wave!
            st.ewma_wave_hold_us = Some(5_000);
            assert_eq!(st.effective_doc_cap(false), MAX_ADAPTIVE_COMBINED_DOCS);
            st.record_wave_stats(
                10,
                1_000,
                Duration::from_millis(60),
                now + Duration::from_millis(2),
            );
            assert_eq!(st.effective_doc_cap(false), MAX_COMBINED_DOCS);

            // Smoothed linger target prevents `10 + 22` split-wave collapse: after a 32-op wave,
            // a transient 10-op wave decays to 24 instead of snapping down to 10.
            st.record_wave_stats(32, 32, Duration::from_millis(5), now + Duration::from_millis(3));
            assert_eq!(st.linger_target_ops(), 32);
            st.record_wave_stats(10, 10, Duration::from_millis(5), now + Duration::from_millis(4));
            assert_eq!(st.linger_target_ops(), 24);
        }

        // Verify MAX_COMBINED_BYTES (4 MiB) caps waves even when EWMA allows 3,200 docs.
        let (engine, _dir, _path) = open_coalesced();
        let coll = engine.create_collection("app", "bytecap").unwrap();
        {
            let mut st = engine.combiner().state.lock();
            st.ewma_wave_hold_us = Some(5_000);
            assert_eq!(st.effective_doc_cap(false), MAX_ADAPTIVE_COMBINED_DOCS);
        }
        let hold = engine.hold_writer(WriterHolder::Bulk);
        // Each bulk is 200 docs * ~16 KiB = ~3.2 MiB; two bulks = ~6.4 MiB > 4 MiB,
        // even though 400 docs << 3,200 docs -> must split into 2 fsyncs!
        let big_pad = "x".repeat(16 * 1024);
        let make_heavy_bulk = |prefix: &'static str| -> Vec<bson::Document> {
            (0..200i64).map(|i| doc! { "_id": format!("{prefix}-{i}"), "p": &big_pad }).collect()
        };
        const { assert!(2 * 200 * (16 * 1024) > MAX_COMBINED_BYTES) };
        let h1 = {
            let (e, c) = (Arc::clone(&engine), coll.clone());
            let b = make_heavy_bulk("h1");
            std::thread::spawn(move || e.insert_many(&c, b).unwrap())
        };
        let h2 = {
            let (e, c) = (Arc::clone(&engine), coll.clone());
            let b = make_heavy_bulk("h2");
            std::thread::spawn(move || e.insert_many(&c, b).unwrap())
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while engine.combiner().state.lock().queued_ops < 2 {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(1));
        }
        let f0 = engine.fsyncs();
        drop(hold);
        assert_eq!(h1.join().unwrap().len(), 200);
        assert_eq!(h2.join().unwrap().len(), 200);
        assert_eq!(
            engine.fsyncs() - f0,
            2,
            "byte cap (4 MiB) must split two 3.2 MiB bulks into 2 waves even when doc cap is 3,200"
        );

        // Verify MAX_COMBINED_BYTES (4 MiB) also caps waves of heavy single-doc inserts.
        let hold = engine.hold_writer(WriterHolder::Bulk);
        let heavy_single_pad = "y".repeat(2_500_000);
        const { assert!(2 * 2_500_000 > MAX_COMBINED_BYTES) };
        let s1 = {
            let (e, c, p) = (Arc::clone(&engine), coll.clone(), heavy_single_pad.clone());
            std::thread::spawn(move || e.insert(&c, doc! { "_id": "heavy-s1", "p": p }).unwrap())
        };
        let s2 = {
            let (e, c, p) = (Arc::clone(&engine), coll.clone(), heavy_single_pad);
            std::thread::spawn(move || e.insert(&c, doc! { "_id": "heavy-s2", "p": p }).unwrap())
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while engine.combiner().state.lock().queued_ops < 2 {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(1));
        }
        let f1 = engine.fsyncs();
        drop(hold);
        s1.join().unwrap();
        s2.join().unwrap();
        assert_eq!(
            engine.fsyncs() - f1,
            2,
            "byte cap (4 MiB) must split two 2.5 MiB single inserts into 2 waves"
        );
    }

    #[test]
    fn async_follower_wait_combines_and_handles_timeout_and_cancellation() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let (engine, _dir, _path) = open_coalesced();
            let coll = engine.create_collection("app", "async_c").unwrap();

            // 1. 32 concurrent async tasks combine into <= 2 fsyncs.
            let c0 = engine.commits();
            let f0 = engine.fsyncs();
            let hold = engine.hold_writer(WriterHolder::Bulk);
            let mut tasks = Vec::new();
            for i in 0..32i64 {
                let (e, c) = (Arc::clone(&engine), coll.clone());
                tasks.push(tokio::spawn(async move {
                    e.insert_versioned_async(&c, doc! { "_id": format!("a-{i}"), "v": i }).await
                }));
            }
            let deadline = Instant::now() + Duration::from_secs(5);
            while engine.combiner().state.lock().queued_ops < 32 {
                assert!(Instant::now() < deadline);
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            drop(hold);
            for t in tasks {
                t.await.unwrap().unwrap();
            }
            assert_eq!(engine.commits() - c0, 32);
            assert!(engine.fsyncs() - f0 <= 2);

            // 2. Async follower timeout + future drop cancellation never brick the combiner.
            let hold = engine.hold_writer(WriterHolder::Bulk);
            let e_leader = Arc::clone(&engine);
            let c_leader = coll.clone();
            let t_leader = tokio::spawn(async move {
                e_leader.insert_versioned_async(&c_leader, doc! { "_id": "keep-leader" }).await
            });
            while !engine.combiner().state.lock().leader_active {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            // Follower with short budget -> WriterBusy.
            let e_timeout = Arc::clone(&engine);
            let c_timeout = coll.clone();
            let timeout_res = with_write_wait_budget(Duration::from_millis(30), async move {
                e_timeout.insert_versioned_async(&c_timeout, doc! { "_id": "async-timeout" }).await
            })
            .await;
            assert!(matches!(timeout_res, Err(StorageError::WriterBusy { .. })));

            // Follower cancelled via `abort()` mid-await!
            let e_abort = Arc::clone(&engine);
            let c_abort = coll.clone();
            let t_abort = tokio::spawn(async move {
                e_abort.insert_versioned_async(&c_abort, doc! { "_id": "async-aborted" }).await
            });
            while engine.combiner().state.lock().queued_ops < 2 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            t_abort.abort();
            let _ = t_abort.await;
            drop(hold);

            t_leader.await.unwrap().unwrap();
            assert!(!engine.combiner().state.lock().leader_active);
            assert_eq!(engine.combiner().state.lock().queued_ops, 0);
            assert!(engine.get(&coll, &DocId::String("async-aborted".into())).unwrap().is_none());
            // Subsequent async bulk insert succeeds cleanly.
            let bulk = vec![doc! { "_id": "post-1" }, doc! { "_id": "post-2" }];
            let out = engine.insert_many_versioned_async(&coll, bulk).await.unwrap();
            assert_eq!(out.len(), 2);
        });
    }

    /// Ids are told apart by their keys and not by their hashes, in one request and between two, and the ids of a refused
    /// request are free for the next.
    #[test]
    fn ids_of_one_hash_are_told_apart_and_a_refused_requests_are_free() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let coll = engine.create_collection("app", "ids").unwrap();
        let elsewhere = engine.create_collection("app", "elsewhere").unwrap();
        let prepared = |id: i64, hash: u64| {
            let held_to = engine.held_to();
            let doc = doc! { "_id": id };
            let doc = prepare_doc_off_lock(&coll, held_to, None, doc, &mut 0).unwrap();
            PreparedDoc { hash, ..doc }
        };
        let validated = |doc: PreparedDoc| ValidatedWaveDoc {
            doc: doc.doc,
            checked: CheckedInsert { id: doc.id, key: doc.key, body: doc.body, prior_meta: None },
            planned_indexes: None,
            field_template: None,
        };

        let mut ids = WaveIds::default();
        let mut accepted = Vec::new();
        // One request takes three ids, of which two have one hash.
        let mut request = Vec::new();
        for (id, hash) in [(1, 7), (2, 7), (3, 8)] {
            let doc = prepared(id, hash);
            assert!(ids.take(&coll, &doc, &accepted, &request), "{id} is new");
            request.push(validated(doc));
        }
        for (id, hash) in [(1, 7), (2, 7), (3, 8)] {
            assert!(!ids.take(&coll, &prepared(id, hash), &accepted, &request), "{id} in it");
        }
        ids.settle(true);
        let docs = request;
        accepted.push(AcceptedWaveOp { op_idx: 0, is_bulk: true, coll: coll.clone(), docs });

        // The next is refused for an id of the first, after it took one of its own and one of a hash that is there.
        let mut request = Vec::new();
        for (id, hash) in [(4, 9), (5, 8)] {
            let doc = prepared(id, hash);
            assert!(ids.take(&coll, &doc, &accepted, &request), "{id} is new");
            request.push(validated(doc));
        }
        assert!(!ids.take(&coll, &prepared(2, 7), &accepted, &request));
        ids.settle(false);

        assert!(ids.take(&coll, &prepared(4, 9), &accepted, &[]), "nobody inserted it");
        ids.settle(false);
        for (id, hash) in [(1, 7), (2, 7), (3, 8)] {
            assert!(!ids.take(&coll, &prepared(id, hash), &accepted, &[]), "{id} is taken still");
            assert!(ids.take(&elsewhere, &prepared(id, hash), &accepted, &[]), "not there");
        }
    }
}
