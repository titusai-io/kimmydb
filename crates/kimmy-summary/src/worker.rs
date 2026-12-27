//! Background oplog-driven summary compaction worker (ADR-290).
//!
//! Consumes the cluster change stream under persisted consumer `"summary-worker"`, tracks dirty
//! groups per summary-enabled collection, deduplicates bursts via configurable debouncing,
//! enforces per-collection rate limits and isolated exponential backoff, caps process-wide
//! outbound LLM concurrency in an owned [`tokio::task::JoinSet`], guards against minority
//! partition spend without halting oplog cursor progress, heals remote LWW regressions by
//! watching remote `{coll}.__summaries` oplog entries, and cancels cleanly on
//! [`kimmy_task::Shutdown`].

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bson::Bson;
use kimmy_cluster::{MajorityStatus, Members};
use kimmy_core::{
    CollectionId, DocId, OpKind, OplogEntry, ResumeToken, Stamp, SummaryConfig,
    SummaryProviderConfig, SummarySet, summary_meta,
};
use kimmy_storage::class_step;
use kimmy_storage::summaries::{SummaryGuard, SummaryWriteOutcome};
use kimmy_storage::{
    ChangeEvent, Engine, Feature, Met, Reader, WalkScope, WatchOptions, WatchScope,
};
use kimmy_task::Shutdown;
use parking_lot::Mutex;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;
use tracing::{info, warn};

use crate::coverage::{
    CompactionMode, CompactionPlan, GroupCoverage, GroupKeyResult, SourceRecord, StandingSummary,
    SummaryStatus, build_current_summary_doc, build_failure_summary_doc, extract_group_key,
    plan_group_compaction,
};
use crate::error::{FailureClass, Result, SummaryError};
use crate::metrics::SummaryMetrics;
use crate::policy::SummaryPolicy;
use crate::prompt::{FoldGate, execute_compaction};
use crate::provider::{SummaryProvider, TokenUsage, build_provider};

/// Persisted oplog consumer name in `tables::META`.
pub const CONSUMER: &str = "summary-worker";

/// Ownership & loop tick period, tied to `kimmy_cluster::yielding::tied::SUMMARY_OWNERSHIP_TICK`.
pub const OWNERSHIP_TICK: Duration = Duration::from_secs(5);

/// Initial retry backoff delay after a retryable provider failure, tied to
/// `kimmy_cluster::yielding::tied::SUMMARY_RETRY_DELAY`.
pub const RETRY_DELAY: Duration = Duration::from_secs(5);

/// Maximum per-collection exponential backoff delay (and `Retry-After` cap).
pub const BACKOFF_CAP: Duration = Duration::from_secs(300);

/// Duration a newly gained collection's ownership must hold before reconciling (ADR-201).
pub const OWNERSHIP_SETTLE: Duration = Duration::from_secs(30);

/// Periodic read-only reconciliation interval to heal B3 divergence repairs (5 minutes).
pub const RECONCILE_INTERVAL: Duration = Duration::from_secs(300);

/// Consecutive retryable failure count at which a `"current"` summary transitions once to `"stale"`.
pub const STALE_AFTER_RETRYABLE_FAILURES: u32 = 3;

/// Maximum dirty groups tracked in memory per collection before overflowing to full reconcile.
pub const MAX_DIRTY_GROUPS: usize = 8_192;

/// Capacity of the bounded `doc_to_group` cache tracking `(CollectionId, DocId) -> group DocId`.
pub const DOC_TO_GROUP_CAP: usize = 65_536;

/// Default process-wide concurrent outbound LLM calls.
pub const DEFAULT_MAX_CONCURRENT_CALLS: usize = 4;

/// Maximum time a held oplog resume token waits before checkpointing to `tables::META`.
const POSITION_WAIT: Duration = Duration::from_secs(1);

const _: () = {
    assert!(
        OWNERSHIP_TICK.as_millis()
            == kimmy_cluster::yielding::tied::SUMMARY_OWNERSHIP_TICK.as_millis()
    );
    assert!(
        RETRY_DELAY.as_millis() == kimmy_cluster::yielding::tied::SUMMARY_RETRY_DELAY.as_millis()
    );
};

/// Ownership predicate keyed by `"{db}/{collection}"`.
pub type OwnerCheck = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// Majority-visibility predicate for the spend guard (ADR-290 §3.2).
pub type MajorityCheck = Arc<dyn Fn() -> MajorityStatus + Send + Sync>;

/// Custom provider factory hook (used by tests to inject [`crate::FakeSummaryProvider`]).
pub type ProviderFactory = Arc<
    dyn Fn(&SummaryProviderConfig, &SummaryPolicy) -> Result<Arc<dyn SummaryProvider>>
        + Send
        + Sync,
>;

/// Runtime configuration for [`SummaryWorker`].
#[derive(Clone, Debug)]
pub struct SummaryWorkerConfig {
    /// Process-wide concurrent outbound LLM call cap (default `4`).
    pub max_concurrent_calls: usize,
    /// Pause outbound LLM calls when `visible_live * 2 <= cluster_size` (default `true`).
    pub require_majority: bool,
    /// Ownership settle period when cluster ownership is wired (default `30s`).
    pub ownership_settle: Duration,
    /// Periodic ownership & maintenance tick (default `5s`).
    pub ownership_tick: Duration,
    /// Periodic read-only reconcile interval (default `300s`).
    pub reconcile_interval: Duration,
    /// Initial retry backoff delay for retryable provider failures (default `5s`).
    pub retry_delay: Duration,
    /// Maximum retry backoff delay (default `300s`).
    pub backoff_cap: Duration,
    /// Maximum wait before flushing a held oplog consumer position (default `1s`).
    pub position_wait: Duration,
}

impl Default for SummaryWorkerConfig {
    fn default() -> Self {
        Self {
            max_concurrent_calls: DEFAULT_MAX_CONCURRENT_CALLS,
            require_majority: true,
            ownership_settle: OWNERSHIP_SETTLE,
            ownership_tick: OWNERSHIP_TICK,
            reconcile_interval: RECONCILE_INTERVAL,
            retry_delay: RETRY_DELAY,
            backoff_cap: BACKOFF_CAP,
            position_wait: POSITION_WAIT,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct CollectionKey {
    db: String,
    collection: String,
}

impl CollectionKey {
    fn new(db: impl Into<String>, collection: impl Into<String>) -> Self {
        Self { db: db.into(), collection: collection.into() }
    }
}

/// Bounded O(1) insertion/lookup map for `(CollectionId, DocId) -> group DocId`.
struct BoundedDocGroupCache {
    cap: usize,
    next_gen: u64,
    map: HashMap<(CollectionId, DocId), (DocId, u64)>,
    order: VecDeque<((CollectionId, DocId), u64)>,
}

impl BoundedDocGroupCache {
    fn new(cap: usize) -> Self {
        Self { cap: cap.max(1), next_gen: 0, map: HashMap::new(), order: VecDeque::new() }
    }

    fn insert(&mut self, key: (CollectionId, DocId), group: DocId) -> Option<DocId> {
        self.next_gen = self.next_gen.wrapping_add(1);
        let generation = self.next_gen;
        let prev = self.map.insert(key.clone(), (group, generation)).map(|(old, _)| old);
        self.order.push_back((key, generation));
        while self.map.len() > self.cap {
            let Some((old_key, old_gen)) = self.order.pop_front() else {
                break;
            };
            if self.map.get(&old_key).is_some_and(|(_, g)| *g == old_gen) {
                self.map.remove(&old_key);
            }
        }
        // Periodically compact stale queue entries if updates churn the same keys.
        if self.order.len() > self.cap.saturating_mul(2) {
            let live = &self.map;
            self.order.retain(|(k, g)| live.get(k).is_some_and(|(_, cur)| cur == g));
        }
        prev
    }

    fn remove(&mut self, key: &(CollectionId, DocId)) -> Option<DocId> {
        self.map.remove(key).map(|(old, _)| old)
    }
}

/// Per-collection token bucket enforcing `compaction.max_calls_per_minute`.
struct TokenBucket {
    rate_per_sec: f64,
    capacity: f64,
    tokens: f64,
    last_refill: Instant,
}

impl TokenBucket {
    fn new(max_calls_per_minute: u32, now: Instant) -> Self {
        let cap = f64::from(max_calls_per_minute.max(1));
        Self { rate_per_sec: cap / 60.0, capacity: cap, tokens: cap, last_refill: now }
    }

    fn update_rate(&mut self, max_calls_per_minute: u32, now: Instant) {
        self.refill(now);
        let cap = f64::from(max_calls_per_minute.max(1));
        if (self.capacity - cap).abs() > f64::EPSILON {
            self.capacity = cap;
            self.rate_per_sec = cap / 60.0;
            if self.tokens > cap {
                self.tokens = cap;
            }
        }
    }

    fn refill(&mut self, now: Instant) {
        let elapsed = now.saturating_duration_since(self.last_refill).as_secs_f64();
        if elapsed > 0.0 {
            self.tokens = (self.tokens + elapsed * self.rate_per_sec).min(self.capacity);
            self.last_refill = now;
        }
    }

    fn try_acquire(&mut self, now: Instant) -> Result<(), Duration> {
        self.refill(now);
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            Ok(())
        } else {
            let needed = (1.0 - self.tokens).max(0.0);
            let wait_secs = (needed / self.rate_per_sec).max(0.001);
            Err(Duration::from_secs_f64(wait_secs))
        }
    }

    /// Refund one pre-acquired token when a dispatched task completed without calling the LLM
    /// (e.g. `NoOp`, `DeleteEmpty`, `SuppressedPermanent`, or early race skip).
    fn refund_one(&mut self) {
        self.tokens = (self.tokens + 1.0).min(self.capacity);
    }
}

#[derive(Clone, Copy, Debug)]
struct DirtyEntry {
    first_dirty: Instant,
    due_at: Instant,
}

struct CollectionState {
    dirty_groups: BTreeMap<DocId, DirtyEntry>,
    in_flight: HashSet<DocId>,
    needs_reconcile: bool,
    reconcile_due_at: Option<Instant>,
    rate_limiter: Arc<Mutex<TokenBucket>>,
    rate_limited_until: Option<Instant>,
    /// Collection-wide consecutive retryable provider/storage failures driving backoff delay.
    backoff_failures: u32,
    /// Per-group consecutive retryable provider failures driving write-once `"stale"` at >= 3.
    group_retryable_failures: HashMap<DocId, u32>,
    backoff_until: Option<Instant>,
    stale_groups: HashSet<DocId>,
    /// Suppressed permanent failures: `group_id -> (live_source_digest, config_fingerprint)`.
    permanent_error_cache: HashMap<DocId, (u128, u64)>,
}

impl CollectionState {
    fn new(max_calls_per_minute: u32, now: Instant) -> Self {
        Self {
            dirty_groups: BTreeMap::new(),
            in_flight: HashSet::new(),
            needs_reconcile: false,
            reconcile_due_at: None,
            rate_limiter: Arc::new(Mutex::new(TokenBucket::new(max_calls_per_minute, now))),
            rate_limited_until: None,
            backoff_failures: 0,
            group_retryable_failures: HashMap::new(),
            backoff_until: None,
            stale_groups: HashSet::new(),
            permanent_error_cache: HashMap::new(),
        }
    }

    fn mark_dirty(&mut self, group_id: DocId, debounce: Duration, now: Instant) {
        if let Some(entry) = self.dirty_groups.get_mut(&group_id) {
            let max_due = entry.first_dirty + debounce.saturating_mul(4);
            entry.due_at = (now + debounce).min(max_due);
            return;
        }
        if self.dirty_groups.len() >= MAX_DIRTY_GROUPS {
            self.schedule_reconcile(now + debounce);
            return;
        }
        self.dirty_groups.insert(group_id, DirtyEntry { first_dirty: now, due_at: now + debounce });
    }

    fn schedule_reconcile(&mut self, due: Instant) {
        self.needs_reconcile = true;
        self.reconcile_due_at = Some(match self.reconcile_due_at {
            Some(existing) => existing.min(due),
            None => due,
        });
    }
}

/// Outcome returned by one `JoinSet` group compaction task.
struct GroupTaskOutcome {
    key: CollectionKey,
    group_id: DocId,
    result: GroupResult,
}

struct RetryableFailureDetail {
    guard: SummaryGuard,
    group_key: Bson,
    standing: Option<StandingSummary>,
    error: SummaryError,
}

enum GroupResult {
    NoOp,
    Committed { mode: CompactionMode },
    Deleted,
    SkippedRace,
    SuppressedPermanent,
    Cancelled,
    RetryableFailure(Box<RetryableFailureDetail>),
    PermanentFailure { live_digest: u128, config_fingerprint: u64, error: SummaryError },
    StorageFailure(SummaryError),
}

/// Gate passed into [`execute_compaction`] that re-checks shutdown, ownership, majority visibility,
/// active config fingerprint, per-collection rate limit, and global semaphore before every batch
/// LLM call (ADR-290 §4.5 #6).
struct WorkerFoldGate {
    engine: Arc<Engine>,
    db: String,
    collection: String,
    expected_guard: SummaryGuard,
    shutdown: Shutdown,
    am_owner: Option<OwnerCheck>,
    majority_check: Option<MajorityCheck>,
    require_majority: bool,
    rate_limiter: Arc<Mutex<TokenBucket>>,
    semaphore: Arc<Semaphore>,
    metrics: Arc<SummaryMetrics>,
    first_call_permitted: bool,
}

impl WorkerFoldGate {
    /// Re-verify shutdown, ownership, majority visibility, and standing collection/config
    /// incarnation before issuing any outbound LLM call.
    async fn check_guards(&self) -> Result<()> {
        if self.shutdown.has_begun() {
            return Err(SummaryError::Cancelled);
        }
        if let Some(check) = &self.am_owner
            && !check(&format!("{}/{}", self.db, self.collection))
        {
            return Err(SummaryError::Cancelled);
        }
        if self.require_majority
            && let Some(check) = &self.majority_check
            && !check().has_majority
        {
            return Err(SummaryError::Cancelled);
        }

        let engine = Arc::clone(&self.engine);
        let db = self.db.clone();
        let coll = self.collection.clone();
        let expected = self.expected_guard;
        // UNSUPERVISED: one-shot blocking metadata guard read awaited immediately by the supervised summary worker.
        let still_valid = tokio::task::spawn_blocking(move || {
            let Ok(meta) = engine.get_collection(&db, &coll) else {
                return false;
            };
            meta.id == expected.source_id
                && meta.created == expected.source_created
                && meta.summary.as_ref().map(SummaryConfig::fingerprint)
                    == Some(expected.config_fingerprint)
        })
        .await
        .unwrap_or(false);
        if !still_valid {
            return Err(SummaryError::Cancelled);
        }
        Ok(())
    }
}

#[async_trait]
impl FoldGate for WorkerFoldGate {
    type CallGuard = OwnedSemaphorePermit;

    async fn before_call(&mut self) -> Result<Self::CallGuard> {
        self.check_guards().await?;

        // First call's rate-limit token was already consumed by the main loop before dispatch;
        // subsequent calls inside a multi-batch fold or corrective retry draw from the bucket here
        // and re-check all guards after waking from any rate-limit sleep (SHOULD-2).
        if self.first_call_permitted {
            self.first_call_permitted = false;
        } else {
            loop {
                let wait = {
                    let mut bucket = self.rate_limiter.lock();
                    bucket.try_acquire(Instant::now())
                };
                match wait {
                    Ok(()) => break,
                    Err(delay) => {
                        self.metrics.record_rate_limited();
                        tokio::select! {
                            biased;
                            _ = self.shutdown.wait_begun() => return Err(SummaryError::Cancelled),
                            _ = tokio::time::sleep(delay) => {}
                        }
                        self.check_guards().await?;
                    }
                }
            }
        }

        let permit = tokio::select! {
            biased;
            _ = self.shutdown.wait_begun() => return Err(SummaryError::Cancelled),
            res = Arc::clone(&self.semaphore).acquire_owned() => {
                res.map_err(|_| SummaryError::Cancelled)?
            }
        };
        self.check_guards().await?;
        Ok(permit)
    }

    fn record_usage(&mut self, usage: TokenUsage) {
        self.metrics.record_provider_call(usage.input_tokens, usage.output_tokens);
    }

    fn record_hierarchical_fold(&mut self) {
        self.metrics.record_hierarchical_fold();
    }
}

/// Keeps `{coll}.__summaries` shadows up to date behind the oplog without ever blocking writes.
pub struct SummaryWorker {
    engine: Arc<Engine>,
    config: SummaryWorkerConfig,
    policy: SummaryPolicy,
    metrics: Arc<SummaryMetrics>,
    shutdown: Shutdown,
    am_owner: Option<OwnerCheck>,
    majority_check: Option<MajorityCheck>,
    provider_factory: ProviderFactory,
    doc_to_group: BoundedDocGroupCache,
    collections: BTreeMap<CollectionKey, CollectionState>,
    owned_since: HashMap<CollectionKey, Instant>,
    settled_owned: HashSet<CollectionKey>,
    was_majority_blocked: bool,
    last_majority_defer_at: Option<Instant>,
    last_ownership_tick: Option<Instant>,
    last_reconcile_sweep: Instant,
    has_persisted_position: bool,
    semaphore: Arc<Semaphore>,
    #[cfg(test)]
    opened: Arc<Mutex<Vec<WatchOptions>>>,
    #[cfg(test)]
    oplog_entries_seen: Arc<std::sync::atomic::AtomicU64>,
    /// The last entry the stream passed over with none that concerns summaries after it.
    #[cfg(test)]
    passed_to: Arc<Mutex<Option<Stamp>>>,
}

impl SummaryWorker {
    pub fn new(engine: Arc<Engine>, shutdown: Shutdown) -> Self {
        Self::with_config(engine, SummaryWorkerConfig::default(), shutdown)
    }

    pub fn with_config(
        engine: Arc<Engine>,
        config: SummaryWorkerConfig,
        shutdown: Shutdown,
    ) -> Self {
        let max_calls = config.max_concurrent_calls.max(1);
        Self {
            engine,
            config,
            policy: SummaryPolicy::default(),
            metrics: Arc::new(SummaryMetrics::new()),
            shutdown,
            am_owner: None,
            majority_check: None,
            provider_factory: Arc::new(build_provider),
            doc_to_group: BoundedDocGroupCache::new(DOC_TO_GROUP_CAP),
            collections: BTreeMap::new(),
            owned_since: HashMap::new(),
            settled_owned: HashSet::new(),
            was_majority_blocked: false,
            last_majority_defer_at: None,
            last_ownership_tick: None,
            last_reconcile_sweep: Instant::now(),
            has_persisted_position: false,
            semaphore: Arc::new(Semaphore::new(max_calls)),
            #[cfg(test)]
            opened: Arc::new(Mutex::new(Vec::new())),
            #[cfg(test)]
            oplog_entries_seen: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            #[cfg(test)]
            passed_to: Arc::default(),
        }
    }

    pub fn set_policy(&mut self, policy: SummaryPolicy) {
        self.policy = policy;
    }

    pub fn set_owner_check(&mut self, check: OwnerCheck) {
        self.am_owner = Some(check);
    }

    pub fn set_majority_check(&mut self, check: MajorityCheck) {
        self.majority_check = Some(check);
    }

    /// Convenience helper wiring [`kimmy_cluster::Members::majority_status`] directly.
    pub fn set_members(&mut self, members: Members, expected_members: Option<usize>) {
        self.set_majority_check(Arc::new(move || members.majority_status(expected_members)));
    }

    pub fn set_provider_factory(&mut self, factory: ProviderFactory) {
        self.provider_factory = factory;
    }

    /// Override provider creation with a fixed [`SummaryProvider`] (e.g. [`crate::FakeSummaryProvider`]).
    pub fn set_provider_override(&mut self, provider: Arc<dyn SummaryProvider>) {
        self.provider_factory = Arc::new(move |_, _| Ok(Arc::clone(&provider)));
    }

    pub fn metrics(&self) -> Arc<SummaryMetrics> {
        Arc::clone(&self.metrics)
    }

    pub fn set_metrics(&mut self, metrics: Arc<SummaryMetrics>) {
        self.metrics = metrics;
    }

    #[cfg(test)]
    fn opened_watches(&self) -> Arc<Mutex<Vec<WatchOptions>>> {
        Arc::clone(&self.opened)
    }

    #[cfg(test)]
    fn oplog_entries_seen(&self) -> Arc<std::sync::atomic::AtomicU64> {
        Arc::clone(&self.oplog_entries_seen)
    }

    #[cfg(test)]
    fn passed_to(&self) -> Arc<Mutex<Option<Stamp>>> {
        Arc::clone(&self.passed_to)
    }

    fn is_owner_of(&self, db: &str, collection: &str) -> bool {
        match &self.am_owner {
            None => true,
            Some(check) => check(&format!("{db}/{collection}")),
        }
    }

    fn is_majority_blocked(&self) -> bool {
        if !self.config.require_majority {
            return false;
        }
        match &self.majority_check {
            None => false,
            Some(check) => !check().has_majority,
        }
    }

    fn update_stale_gauge(&self) {
        let total: usize = self.collections.values().map(|s| s.stale_groups.len()).sum();
        self.metrics.set_stale_groups(total as u64);
    }

    /// Persist `consumer_position:summary-worker` only when at least one
    /// summary-enabled collection is tracked or a position row already exists
    /// in `META`. Stores without summaries avoid needless write transactions on
    /// idle and newly upgraded nodes; enabling summaries adds the collection to
    /// `self.collections` and reconciles immediately.
    fn persist_position(&mut self, token: ResumeToken) -> Result<()> {
        if self.collections.is_empty() && !self.has_persisted_position {
            return Ok(());
        }
        kimmy_storage::blocking(|| self.engine.put_consumer_position(CONSUMER, token))?;
        self.has_persisted_position = true;
        Ok(())
    }

    /// Run the summary worker until [`Shutdown`] begins or an unrecoverable storage error occurs.
    pub async fn run(&mut self) -> Result<()> {
        let mut resume = stored_position(&self.engine)?;
        self.has_persisted_position = resume.is_some();
        let mut recovering = false;

        loop {
            if self.shutdown.has_begun() {
                return Ok(());
            }

            // Never scan the entire oplog from `Hlc::ZERO` when `resume.is_none()`.
            // Instead, open the change stream at the current oplog tail (`start_at: None`)
            // first so every subsequent DDL and write is observed live, and then run
            // `refresh_ownership` to discover and reconcile only summary-enabled collections.
            let options = WatchOptions {
                resume_after: resume.clone(),
                start_at: None,
                reader: Reader::WakeUp,
            };
            #[cfg(test)]
            let opened_options = options.clone();
            let mut stream = match self.engine.watch(WatchScope::Cluster, options) {
                Ok(stream) => stream,
                Err(e) if is_lost_position(&e) && resume.is_some() => {
                    warn!(
                        error = %e,
                        "summary worker's recorded oplog position expired; reopening at oplog \
                         tail and reconciling owned collections"
                    );
                    resume = None;
                    recovering = true;
                    continue;
                }
                Err(e) => {
                    let err: SummaryError = e.into();
                    err.note_fault();
                    return Err(err);
                }
            };
            #[cfg(test)]
            self.opened.lock().push(opened_options);

            info!(resumed = resume.is_some(), recovering, "summary worker started");
            let now = Instant::now();
            self.refresh_ownership(now, true)?;
            if std::mem::take(&mut recovering) {
                self.schedule_reconcile_all_owned(now);
            }

            match self.drive(&mut stream).await {
                Ok(DriveExit::Shutdown) => {
                    info!("summary worker stopped cleanly");
                    return Ok(());
                }
                Ok(DriveExit::Invalidated(reason)) => {
                    warn!(
                        ?reason,
                        "summary change stream invalidated; reopening at oplog tail and \
                         reconciling owned collections"
                    );
                    resume = None;
                    recovering = true;
                }
                Err(e) => {
                    if self.shutdown.has_begun() || e.is_cancelled() {
                        info!("summary worker stopped during shutdown");
                        return Ok(());
                    }
                    e.note_fault();
                    return Err(e);
                }
            }
        }
    }

    async fn drive(&mut self, stream: &mut kimmy_storage::ChangeStream) -> Result<DriveExit> {
        let mut join_set: JoinSet<GroupTaskOutcome> = JoinSet::new();
        let mut in_flight_tasks: HashMap<tokio::task::Id, (CollectionKey, DocId)> = HashMap::new();
        let mut pending_token: Option<ResumeToken> = None;
        let mut token_held_since: Option<Instant> = None;

        loop {
            if self.shutdown.has_begun() {
                join_set.shutdown().await;
                if let Some(tok) = pending_token.take() {
                    let _ = self.persist_position(tok);
                }
                return Ok(DriveExit::Shutdown);
            }

            let now = Instant::now();

            // 1. Check majority-visibility spend guard transitions.
            let blocked = self.is_majority_blocked();
            self.metrics.set_majority_blocked(blocked);
            if self.was_majority_blocked && !blocked {
                info!("summary worker regained majority visibility; scheduling reconciliation");
                self.schedule_reconcile_all_owned(now);
            }
            self.was_majority_blocked = blocked;

            // 2. Ownership settle & periodic 5-min reconcile sweep.
            let ownership_due = self.last_ownership_tick.is_none_or(|last| {
                now.saturating_duration_since(last) >= self.config.ownership_tick
            });
            if ownership_due {
                class_step::phase(class_step::Phase::Local);
                self.refresh_ownership(now, false)?;
                if now.saturating_duration_since(self.last_reconcile_sweep)
                    >= self.config.reconcile_interval
                {
                    self.schedule_reconcile_all_owned(now);
                    self.last_reconcile_sweep = now;
                }
            }

            // 3. Run due read-only collection reconciliations (discovers groups / orphans / B3 drift).
            if !blocked {
                class_step::phase(class_step::Phase::Local);
                self.run_due_reconciles(now)?;
            }

            // 4. Flush held oplog position if due (even while majority_blocked!).
            if let Some(since) = token_held_since
                && now.saturating_duration_since(since) >= self.config.position_wait
                && let Some(tok) = pending_token.take()
            {
                class_step::phase(class_step::Phase::Local);
                self.persist_position(tok)?;
                token_held_since = None;
                self.metrics.progressed();
                class_step::beat();
            }

            // 5. Dispatch due dirty groups into owned JoinSet (when not majority_blocked).
            if blocked {
                self.note_deferred_if_due(now);
            } else {
                self.dispatch_due_groups(now, &mut join_set, &mut in_flight_tasks)?;
            }

            // 6. Compute next wake deadline and set ADR-213 phase cleanly from the main loop.
            let wake_after = self.next_wake_delay(now, token_held_since, blocked);
            if join_set.is_empty() {
                class_step::phase(class_step::Phase::Waiting);
            } else {
                class_step::phase(class_step::Phase::Remote);
            }
            class_step::beat();

            let sleep = tokio::time::sleep(wake_after);
            tokio::pin!(sleep);

            tokio::select! {
                biased;

                _ = self.shutdown.wait_begun() => {
                    join_set.shutdown().await;
                    if let Some(tok) = pending_token.take() {
                        let _ = self.persist_position(tok);
                    }
                    return Ok(DriveExit::Shutdown);
                }

                Some(joined) = join_set.join_next_with_id(), if !join_set.is_empty() => {
                    class_step::phase(class_step::Phase::Local);
                    match joined {
                        Ok((task_id, outcome)) => {
                            in_flight_tasks.remove(&task_id);
                            self.handle_task_outcome(outcome)?;
                            self.metrics.progressed();
                            class_step::beat();
                        }
                        Err(join_err) => {
                            if let Some((key, gid)) = in_flight_tasks.remove(&join_err.id())
                                && let Some(st) = self.collections.get_mut(&key)
                            {
                                st.in_flight.remove(&gid);
                            }
                            if !join_err.is_cancelled() {
                                warn!(error = %join_err, "summary group task panicked");
                            }
                        }
                    }
                }

                met = stream.next_concerning(&self.engine, Feature::Summaries) => {
                    class_step::phase(class_step::Phase::Local);
                    match met {
                        // Entries of collections with no summaries, however many: a position to hold.
                        Some(Met::Passed(token)) => {
                            #[cfg(test)]
                            {
                                *self.passed_to.lock() = Some(token.to_stamp());
                            }
                            pending_token = Some(token);
                            token_held_since.get_or_insert_with(Instant::now);
                            class_step::beat();
                        }
                        Some(Met::Event(ChangeEvent::Change { entry, token, .. })) => {
                            #[cfg(test)]
                            self.oplog_entries_seen
                                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            self.handle_oplog_entry(&entry, Instant::now())?;
                            pending_token = Some(token);
                            token_held_since.get_or_insert_with(Instant::now);
                            class_step::beat();
                        }
                        Some(Met::Event(ChangeEvent::Invalidate { reason })) => {
                            join_set.shutdown().await;
                            in_flight_tasks.clear();
                            for st in self.collections.values_mut() {
                                st.in_flight.clear();
                            }
                            if let Some(tok) = pending_token.take() {
                                self.persist_position(tok)?;
                            }
                            return Ok(DriveExit::Invalidated(reason));
                        }
                        None => {
                            join_set.shutdown().await;
                            in_flight_tasks.clear();
                            for st in self.collections.values_mut() {
                                st.in_flight.clear();
                            }
                            if self.shutdown.has_begun()
                                || self.engine.walk_stop(WalkScope::Background).is_some()
                            {
                                return Ok(DriveExit::Shutdown);
                            }
                            if let Some(tok) = stream.take_filtered_checkpoint() {
                                pending_token = Some(tok);
                            }
                            if let Some(tok) = pending_token.take() {
                                self.persist_position(tok)?;
                            }
                            let cause = stream.ended_by().map_or_else(
                                || "change stream closed with no error recorded".to_string(),
                                ToString::to_string,
                            );
                            return Err(SummaryError::StreamEnded { cause });
                        }
                    }
                }

                _ = &mut sleep => {
                    if let Some(tok) = stream.take_filtered_checkpoint() {
                        pending_token = Some(tok);
                        token_held_since.get_or_insert_with(Instant::now);
                    }
                    if let Some(tok) = pending_token.take() {
                        class_step::phase(class_step::Phase::Local);
                        self.persist_position(tok)?;
                        token_held_since = None;
                    }
                    self.metrics.progressed();
                    class_step::cycle(false);
                }
            }
        }
    }

    fn note_deferred_if_due(&mut self, now: Instant) {
        let has_due = self.collections.values().any(|st| {
            st.needs_reconcile || st.dirty_groups.values().any(|entry| entry.due_at <= now)
        });
        if has_due {
            let should_count = self.last_majority_defer_at.is_none_or(|last| {
                now.saturating_duration_since(last) >= self.config.ownership_tick
            });
            if should_count {
                self.metrics.record_deferred_partition();
                self.last_majority_defer_at = Some(now);
            }
        }
    }

    fn next_wake_delay(
        &self,
        now: Instant,
        token_held_since: Option<Instant>,
        blocked: bool,
    ) -> Duration {
        let mut wake = self.config.ownership_tick;
        if let Some(since) = token_held_since {
            let due = since + self.config.position_wait;
            wake = wake.min(due.saturating_duration_since(now));
        }
        if !blocked {
            for st in self.collections.values() {
                if let Some(until) = st.backoff_until
                    && until > now
                {
                    wake = wake.min(until.saturating_duration_since(now));
                    continue;
                }
                if let Some(until) = st.rate_limited_until
                    && until > now
                {
                    wake = wake.min(until.saturating_duration_since(now));
                    continue;
                }
                if st.needs_reconcile
                    && let Some(due) = st.reconcile_due_at
                {
                    wake = wake.min(due.saturating_duration_since(now));
                }
                for (gid, entry) in &st.dirty_groups {
                    if !st.in_flight.contains(gid) {
                        wake = wake.min(entry.due_at.saturating_duration_since(now));
                    }
                }
            }
        }
        wake.max(Duration::from_millis(5))
    }

    fn refresh_ownership(&mut self, now: Instant, initial: bool) -> Result<()> {
        self.last_ownership_tick = Some(now);
        let enabled_colls = kimmy_storage::blocking(|| -> Result<Vec<_>> {
            let mut out = Vec::new();
            for db in self.engine.list_databases()? {
                out.extend(self.engine.summary_enabled_collections(&db.name)?);
            }
            Ok(out)
        })?;
        let mut currently_enabled = HashSet::new();
        let mut owned_count = 0u64;

        for coll in enabled_colls {
            let key = CollectionKey::new(&coll.db, &coll.name);
            currently_enabled.insert(key.clone());
            if self.is_owner_of(&coll.db, &coll.name) {
                owned_count += 1;
                let since = *self.owned_since.entry(key.clone()).or_insert(now);
                let settle_done = self.am_owner.is_none()
                    || now.saturating_duration_since(since) >= self.config.ownership_settle;
                if settle_done && self.settled_owned.insert(key.clone()) {
                    let max_cpm =
                        coll.summary.as_ref().map_or(30, |c| c.compaction.max_calls_per_minute);
                    let st = self
                        .collections
                        .entry(key)
                        .or_insert_with(|| CollectionState::new(max_cpm, now));
                    st.schedule_reconcile(now);
                } else if initial && self.am_owner.is_none() {
                    let max_cpm =
                        coll.summary.as_ref().map_or(30, |c| c.compaction.max_calls_per_minute);
                    let st = self
                        .collections
                        .entry(key)
                        .or_insert_with(|| CollectionState::new(max_cpm, now));
                    st.schedule_reconcile(now);
                }
            } else {
                self.owned_since.remove(&key);
                self.settled_owned.remove(&key);
                if let Some(st) = self.collections.get_mut(&key) {
                    st.dirty_groups.clear();
                    st.needs_reconcile = false;
                    st.reconcile_due_at = None;
                }
            }
        }

        // Prune dropped or disabled collections.
        self.owned_since.retain(|k, _| currently_enabled.contains(k));
        self.settled_owned.retain(|k| currently_enabled.contains(k));
        self.collections.retain(|k, _| currently_enabled.contains(k));
        self.update_stale_gauge();
        class_step::with_cell(|cell| cell.set_owned(owned_count));
        class_step::beat();
        Ok(())
    }

    fn schedule_reconcile_all_owned(&mut self, now: Instant) {
        let keys: Vec<CollectionKey> = self.settled_owned.iter().cloned().collect();
        for key in keys {
            if let Some(st) = self.collections.get_mut(&key) {
                st.schedule_reconcile(now);
            }
        }
    }

    fn handle_oplog_entry(&mut self, entry: &OplogEntry, now: Instant) -> Result<()> {
        match entry.kind {
            OpKind::ConfigureSummaries => {
                if let Some(body) = &entry.body
                    && let Ok(set) = bson::deserialize_from_slice::<SummarySet>(body)
                {
                    let key = CollectionKey::new(&set.db, &set.collection);
                    if let Some(cfg) = set.config {
                        if self.is_owner_of(&set.db, &set.collection) {
                            let st = self.collections.entry(key.clone()).or_insert_with(|| {
                                CollectionState::new(cfg.compaction.max_calls_per_minute, now)
                            });
                            st.rate_limiter
                                .lock()
                                .update_rate(cfg.compaction.max_calls_per_minute, now);
                            st.permanent_error_cache.clear();
                            st.backoff_failures = 0;
                            st.group_retryable_failures.clear();
                            st.stale_groups.clear();
                            st.backoff_until = None;
                            st.schedule_reconcile(now);
                            self.owned_since.entry(key.clone()).or_insert(now);
                            if self.am_owner.is_none() {
                                self.settled_owned.insert(key);
                            }
                            self.update_stale_gauge();
                        }
                    } else {
                        self.collections.remove(&key);
                        self.owned_since.remove(&key);
                        self.settled_owned.remove(&key);
                        self.update_stale_gauge();
                    }
                }
                return Ok(());
            }
            OpKind::DropCollection => {
                // Next ownership refresh or lookup will clean up state; trigger quick refresh.
                self.last_ownership_tick = None;
                return Ok(());
            }
            OpKind::Insert | OpKind::Update | OpKind::Replace | OpKind::Delete => {}
            _ => return Ok(()),
        }

        // Answered from memory, as the stream asked when it read the entry
        // (`ChangeStream::next_concerning`): the summaries can have been turned off since. One passed
        // over was met before a configuration was visible, and the change's own entry schedules the
        // reconcile that reads its document.
        if !self.engine.may_concern_summaries(entry.collection) {
            return Ok(());
        }

        let Some(coll) =
            kimmy_storage::blocking(|| self.engine.collection_by_id(entry.collection))?
        else {
            return Ok(());
        };

        // Case C (MUST-2): Remote writes/deletes on `{coll}.__summaries` trigger healing on owner.
        // Self-authored writes (`entry.stamp.node == self.engine.node_id()`) are ignored to
        // prevent self-triggering loops!
        if summary_meta::is_shadow(&coll.name) {
            if entry.stamp.node == self.engine.node_id() {
                return Ok(());
            }
            let Some(base_name) = summary_meta::base_name(&coll.name) else {
                return Ok(());
            };
            let Some(group_id) = entry.doc_id.clone() else {
                return Ok(());
            };
            let Ok(base_meta) =
                kimmy_storage::blocking(|| self.engine.get_collection(&coll.db, base_name))
            else {
                return Ok(());
            };
            let Some(cfg) = base_meta.summary.as_ref() else {
                return Ok(());
            };
            if !self.is_owner_of(&coll.db, base_name) {
                self.metrics.record_skipped_not_owned();
                return Ok(());
            }
            let key = CollectionKey::new(&coll.db, base_name);
            let st = self
                .collections
                .entry(key)
                .or_insert_with(|| CollectionState::new(cfg.compaction.max_calls_per_minute, now));
            st.mark_dirty(group_id, Duration::from_millis(cfg.compaction.debounce_ms), now);
            return Ok(());
        }

        // Ignore other shadow collections (e.g. `*.__vectors`).
        if summary_meta::is_any_shadow(&coll.name) {
            return Ok(());
        }

        let Some(cfg) = coll.summary.as_ref() else {
            return Ok(());
        };

        if !self.is_owner_of(&coll.db, &coll.name) {
            self.metrics.record_skipped_not_owned();
            return Ok(());
        }

        let key = CollectionKey::new(&coll.db, &coll.name);
        let debounce = Duration::from_millis(cfg.compaction.debounce_ms);
        let st = self
            .collections
            .entry(key)
            .or_insert_with(|| CollectionState::new(cfg.compaction.max_calls_per_minute, now));
        st.rate_limiter.lock().update_rate(cfg.compaction.max_calls_per_minute, now);

        let Some(doc_id) = entry.doc_id.clone() else {
            return Ok(());
        };

        // Whole-collection mode (`group_by: None`) always routes directly to `"__all"` without
        // reading storage or polluting `doc_to_group`.
        let Some(group_by_path) = cfg.group_by.as_deref() else {
            st.mark_dirty(
                DocId::String(summary_meta::WHOLE_COLLECTION_GROUP_ID.into()),
                debounce,
                now,
            );
            return Ok(());
        };

        match entry.kind {
            OpKind::Insert | OpKind::Update | OpKind::Replace => {
                // Always read the materialized standing document (not unmerged `entry.body`) so
                // concurrent `MergePolicy::Field` older-stamp peer writes route to the true
                // merged group key rather than a stale/partial oplog payload.
                let doc = kimmy_storage::blocking(|| self.engine.get(&coll, &doc_id))?;
                let Some(doc) = doc else {
                    // Document was already deleted/tombstoned since this oplog entry.
                    if let Some(old) = self.doc_to_group.remove(&(coll.id, doc_id)) {
                        st.mark_dirty(old, debounce, now);
                    } else {
                        st.schedule_reconcile(now + debounce);
                    }
                    return Ok(());
                };

                match extract_group_key(&doc, Some(group_by_path)) {
                    GroupKeyResult::Grouped { id: new_group, .. } => {
                        let prev = self.doc_to_group.insert((coll.id, doc_id), new_group.clone());
                        if let Some(old_group) = prev {
                            if old_group != new_group {
                                st.mark_dirty(old_group, debounce, now);
                            }
                        } else if matches!(entry.kind, OpKind::Update | OpKind::Replace) {
                            // Cache miss on update/replace: schedule debounced reconcile in case
                            // the document moved out of another group.
                            st.schedule_reconcile(now + debounce);
                        }
                        st.mark_dirty(new_group, debounce, now);
                    }
                    GroupKeyResult::Ungrouped => {
                        self.metrics.record_skipped_ungrouped(1);
                        if let Some(old_group) = self.doc_to_group.remove(&(coll.id, doc_id)) {
                            st.mark_dirty(old_group, debounce, now);
                        } else if matches!(entry.kind, OpKind::Update | OpKind::Replace) {
                            st.schedule_reconcile(now + debounce);
                        }
                    }
                }
            }
            OpKind::Delete => {
                if let Some(old_group) = self.doc_to_group.remove(&(coll.id, doc_id)) {
                    st.mark_dirty(old_group, debounce, now);
                } else {
                    st.schedule_reconcile(now + debounce);
                }
            }
            _ => {}
        }

        Ok(())
    }

    fn run_due_reconciles(&mut self, now: Instant) -> Result<()> {
        let due_keys: Vec<CollectionKey> = self
            .collections
            .iter()
            .filter_map(|(k, st)| {
                let due = st.needs_reconcile
                    && st.reconcile_due_at.is_some_and(|t| t <= now)
                    && st.backoff_until.is_none_or(|b| b <= now);
                due.then(|| k.clone())
            })
            .collect();

        for key in due_keys {
            if let Some(st) = self.collections.get_mut(&key) {
                st.needs_reconcile = false;
                st.reconcile_due_at = None;
            }
            if !self.is_owner_of(&key.db, &key.collection) {
                continue;
            }
            self.reconcile_collection(&key, now)?;
        }
        Ok(())
    }

    fn reconcile_collection(&mut self, key: &CollectionKey, now: Instant) -> Result<()> {
        type ReconcileRead = (
            CollectionId,
            SummaryConfig,
            BTreeMap<DocId, Vec<SourceRecord>>,
            BTreeMap<DocId, StandingSummary>,
            Vec<(DocId, DocId)>,
        );
        let read: Option<ReconcileRead> =
            kimmy_storage::blocking(|| -> Result<Option<ReconcileRead>> {
                let Ok(source_meta) = self.engine.get_collection(&key.db, &key.collection) else {
                    return Ok(None);
                };
                let Some(cfg) = source_meta.summary.clone() else {
                    return Ok(None);
                };
                let Some(shadow_meta) = self.engine.summary_collection(&key.db, &key.collection)?
                else {
                    return Ok(None);
                };

                // 1. Walk all live source docs and group them.
                let mut live_groups: BTreeMap<DocId, Vec<SourceRecord>> = BTreeMap::new();
                let mut doc_groups: Vec<(DocId, DocId)> = Vec::new();
                let track_groups = cfg.group_by.is_some();
                self.engine.for_each_doc_view(
                    &source_meta,
                    WalkScope::Background,
                    |doc_id, encoded_key, view, doc| {
                        if let GroupKeyResult::Grouped { id: gid, .. } =
                            extract_group_key(&doc, cfg.group_by.as_deref())
                        {
                            if track_groups {
                                doc_groups.push((doc_id.clone(), gid.clone()));
                            }
                            live_groups.entry(gid).or_default().push(SourceRecord {
                                doc_id,
                                encoded_key,
                                view,
                                doc,
                            });
                        }
                        Ok(true)
                    },
                )?;

                // 2. Walk all standing summary docs.
                let mut standing_groups: BTreeMap<DocId, StandingSummary> = BTreeMap::new();
                self.engine.for_each_doc_view(
                    &shadow_meta,
                    WalkScope::Background,
                    |gid, _encoded_key, view, doc| {
                        standing_groups.insert(gid, StandingSummary::from_doc(view.stamp, &doc));
                        Ok(true)
                    },
                )?;

                Ok(Some((source_meta.id, cfg, live_groups, standing_groups, doc_groups)))
            })?;

        let Some((source_id, cfg, mut live_groups, standing_groups, doc_groups)) = read else {
            return Ok(());
        };
        for (doc_id, gid) in doc_groups {
            self.doc_to_group.insert((source_id, doc_id), gid);
        }

        let mut all_gids: HashSet<DocId> = live_groups.keys().cloned().collect();
        all_gids.extend(standing_groups.keys().cloned());

        let Some(st) = self.collections.get_mut(key) else {
            return Ok(());
        };
        let fp = cfg.fingerprint();

        for gid in all_gids {
            let records = live_groups.remove(&gid).unwrap_or_default();
            let standing = standing_groups.get(&gid);
            let plan = plan_group_compaction(records, standing, &cfg);
            match plan {
                CompactionPlan::NoOp => {
                    // Already current — 0 LLM calls!
                    st.stale_groups.remove(&gid);
                    st.group_retryable_failures.remove(&gid);
                }
                CompactionPlan::DeleteEmpty { .. } => {
                    st.mark_dirty(gid, Duration::ZERO, now);
                }
                CompactionPlan::Incremental { target_coverage, .. }
                | CompactionPlan::FullRecompact { target_coverage, .. } => {
                    if st.permanent_error_cache.get(&gid)
                        == Some(&(target_coverage.source_digest, fp))
                    {
                        continue;
                    }
                    st.mark_dirty(gid, Duration::ZERO, now);
                }
            }
        }
        self.update_stale_gauge();
        Ok(())
    }

    fn dispatch_due_groups(
        &mut self,
        now: Instant,
        join_set: &mut JoinSet<GroupTaskOutcome>,
        in_flight_tasks: &mut HashMap<tokio::task::Id, (CollectionKey, DocId)>,
    ) -> Result<()> {
        let keys: Vec<CollectionKey> = self.collections.keys().cloned().collect();

        for key in keys {
            if self.semaphore.available_permits() == 0 {
                break;
            }
            if !self.is_owner_of(&key.db, &key.collection) {
                continue;
            }

            // Pick due groups for this collection.
            let (due_group, rate_limiter, suppressed_entry) = {
                let Some(st) = self.collections.get_mut(&key) else {
                    continue;
                };
                if st.backoff_until.is_some_and(|b| b > now) {
                    continue;
                }
                let next_gid = st
                    .dirty_groups
                    .iter()
                    .filter(|(gid, entry)| entry.due_at <= now && !st.in_flight.contains(*gid))
                    .min_by_key(|(_, entry)| entry.due_at)
                    .map(|(gid, _)| gid.clone());
                let Some(gid) = next_gid else {
                    continue;
                };

                // Check per-collection rate limit before launching a task.
                let rl_result = st.rate_limiter.lock().try_acquire(now);
                match rl_result {
                    Ok(()) => {
                        st.rate_limited_until = None;
                        st.dirty_groups.remove(&gid);
                        st.in_flight.insert(gid.clone());
                        let suppressed = st.permanent_error_cache.get(&gid).copied();
                        (gid, Arc::clone(&st.rate_limiter), suppressed)
                    }
                    Err(wait) => {
                        let new_until = now + wait;
                        if st.rate_limited_until.is_none_or(|prev| prev <= now) {
                            self.metrics.record_rate_limited();
                        }
                        st.rate_limited_until = Some(new_until);
                        continue;
                    }
                }
            };

            let engine = Arc::clone(&self.engine);
            let policy = self.policy.clone();
            let provider_factory = Arc::clone(&self.provider_factory);
            let shutdown = self.shutdown.clone();
            let am_owner = self.am_owner.clone();
            let majority_check = self.majority_check.clone();
            let require_majority = self.config.require_majority;
            let semaphore = Arc::clone(&self.semaphore);
            let metrics = Arc::clone(&self.metrics);
            let task_key = key.clone();

            let track_key = task_key.clone();
            let track_gid = due_group.clone();
            // UNSUPERVISED: bounded per-group compaction future owned and joined/aborted by the supervised worker's JoinSet.
            let handle = join_set.spawn(async move {
                let result = run_group_compaction_task(
                    engine,
                    task_key.clone(),
                    due_group.clone(),
                    policy,
                    provider_factory,
                    shutdown,
                    am_owner,
                    majority_check,
                    require_majority,
                    rate_limiter,
                    semaphore,
                    metrics,
                    suppressed_entry,
                )
                .await;
                GroupTaskOutcome { key: task_key, group_id: due_group, result }
            });
            in_flight_tasks.insert(handle.id(), (track_key, track_gid));
        }

        Ok(())
    }

    fn handle_task_outcome(&mut self, outcome: GroupTaskOutcome) -> Result<()> {
        let now = Instant::now();
        let retry_delay = self.config.retry_delay;
        let backoff_cap = self.config.backoff_cap;
        let Some(st) = self.collections.get_mut(&outcome.key) else {
            return Ok(());
        };
        st.in_flight.remove(&outcome.group_id);

        match outcome.result {
            GroupResult::NoOp => {
                st.group_retryable_failures.remove(&outcome.group_id);
                st.stale_groups.remove(&outcome.group_id);
            }
            GroupResult::Committed { mode } => {
                st.backoff_failures = 0;
                st.backoff_until = None;
                st.group_retryable_failures.remove(&outcome.group_id);
                st.stale_groups.remove(&outcome.group_id);
                st.permanent_error_cache.remove(&outcome.group_id);
                self.metrics.record_update(mode == CompactionMode::Incremental);
                class_step::ok();
            }
            GroupResult::Deleted => {
                // Deleting an empty group makes 0 LLM calls, so it must NOT reset provider
                // outage backoff (`backoff_failures` / `backoff_until`).
                st.group_retryable_failures.remove(&outcome.group_id);
                st.stale_groups.remove(&outcome.group_id);
                st.permanent_error_cache.remove(&outcome.group_id);
                self.metrics.record_delete();
                class_step::ok();
            }
            GroupResult::SkippedRace
            | GroupResult::SuppressedPermanent
            | GroupResult::Cancelled => {}
            GroupResult::StorageFailure(error) => {
                warn!(
                    db = %outcome.key.db,
                    collection = %outcome.key.collection,
                    group = %outcome.group_id,
                    error = %error,
                    "local storage failure during summary compaction"
                );
                self.metrics.record_failure(&error);
                error.note_fault();

                st.backoff_failures = st.backoff_failures.saturating_add(1);
                let shift = st.backoff_failures.saturating_sub(1).min(6);
                let delay = retry_delay.saturating_mul(1u32 << shift).min(backoff_cap);
                let retry_at = now + delay;
                st.backoff_until = Some(retry_at);
                st.dirty_groups
                    .entry(outcome.group_id)
                    .or_insert(DirtyEntry { first_dirty: now, due_at: retry_at });
            }
            GroupResult::RetryableFailure(detail) => {
                let RetryableFailureDetail { guard, group_key, standing, error } = *detail;
                self.metrics.record_failure(&error);
                error.note_fault();

                st.backoff_failures = st.backoff_failures.saturating_add(1);
                let group_attempts = {
                    let count =
                        st.group_retryable_failures.entry(outcome.group_id.clone()).or_insert(0);
                    *count = count.saturating_add(1);
                    *count
                };
                let shift = st.backoff_failures.saturating_sub(1).min(6);
                let base_delay = retry_delay.saturating_mul(1u32 << shift).min(backoff_cap);
                let delay = error.retry_after().map_or(base_delay, |ra| base_delay.max(ra));
                let retry_at = now + delay;

                // Re-queue the group so it retries after backoff.
                st.backoff_until = Some(retry_at);
                st.dirty_groups
                    .entry(outcome.group_id.clone())
                    .or_insert(DirtyEntry { first_dirty: now, due_at: retry_at });

                // Write-once `"stale"` transition per group once that group hits >= 3 consecutive
                // retryable failures (ADR-290 §4.3 & §6.4). Once committed into `stale_groups`,
                // subsequent failures (4, 5, ...) do NOT rewrite the shadow doc.
                let should_mark_stale = group_attempts >= STALE_AFTER_RETRYABLE_FAILURES
                    && !st.stale_groups.contains(&outcome.group_id);

                if should_mark_stale
                    && let Some(standing) = standing
                    && standing.status == Some(SummaryStatus::Current)
                {
                    let fp_hex = format!("{:016x}", guard.config_fingerprint);
                    let now_ms = kimmy_storage::physical_now_ms() as i64;
                    let stale_doc = build_failure_summary_doc(
                        &outcome.group_id,
                        group_key,
                        Some(&standing),
                        SummaryStatus::Stale,
                        &fp_hex,
                        FailureClass::Retryable.as_str(),
                        error.error_code(),
                        &error.to_string(),
                        group_attempts,
                        now_ms,
                    );
                    let cov =
                        standing.coverage.as_ref().cloned().unwrap_or_else(GroupCoverage::empty);
                    let engine = Arc::clone(&self.engine);
                    let db = outcome.key.db.clone();
                    let coll = outcome.key.collection.clone();
                    let gid = outcome.group_id.clone();
                    let write_res = kimmy_storage::blocking(|| {
                        engine.put_summary_if_current(
                            &db,
                            &coll,
                            &guard,
                            &gid,
                            Some(standing.stamp),
                            stale_doc,
                            &cov.digest_hex(),
                            &cov.version_vector,
                        )
                    });
                    match write_res {
                        Ok(SummaryWriteOutcome::Committed(_)) => {
                            st.stale_groups.insert(outcome.group_id);
                        }
                        Ok(SummaryWriteOutcome::Skipped) => {}
                        Err(e) => {
                            let err = SummaryError::Storage(e);
                            err.note_fault();
                            warn!(error = %err, "failed to write stale status for summary group");
                        }
                    }
                }
            }
            GroupResult::PermanentFailure { live_digest, config_fingerprint, error } => {
                self.metrics.record_failure(&error);
                error.note_fault();
                st.group_retryable_failures.remove(&outcome.group_id);
                st.stale_groups.remove(&outcome.group_id);
                st.permanent_error_cache
                    .insert(outcome.group_id, (live_digest, config_fingerprint));
            }
        }

        self.update_stale_gauge();
        Ok(())
    }
}

enum DriveExit {
    Shutdown,
    Invalidated(kimmy_storage::InvalidateReason),
}

#[allow(clippy::too_many_arguments)]
async fn run_group_compaction_task(
    engine: Arc<Engine>,
    key: CollectionKey,
    group_id: DocId,
    policy: SummaryPolicy,
    provider_factory: ProviderFactory,
    shutdown: Shutdown,
    am_owner: Option<OwnerCheck>,
    majority_check: Option<MajorityCheck>,
    require_majority: bool,
    rate_limiter: Arc<Mutex<TokenBucket>>,
    semaphore: Arc<Semaphore>,
    metrics: Arc<SummaryMetrics>,
    suppressed_permanent: Option<(u128, u64)>,
) -> GroupResult {
    if shutdown.has_begun() {
        rate_limiter.lock().refund_one();
        return GroupResult::Cancelled;
    }

    // Read source meta, shadow meta, live records for this group, and standing summary on blocking pool.
    let read_engine = Arc::clone(&engine);
    let read_key = key.clone();
    let read_gid = group_id.clone();
    // UNSUPERVISED: one-shot blocking group snapshot read awaited directly by this group compaction task.
    let snapshot = tokio::task::spawn_blocking(move || -> Result<Option<GroupReadSnapshot>> {
        let source_meta = match read_engine.get_collection(&read_key.db, &read_key.collection) {
            Ok(m) => m,
            Err(kimmy_storage::StorageError::Core(
                kimmy_core::Error::DatabaseNotFound(_)
                | kimmy_core::Error::CollectionNotFound { .. },
            )) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let Some(cfg) = source_meta.summary.clone() else {
            return Ok(None);
        };
        let Some(shadow_meta) =
            read_engine.summary_collection(&read_key.db, &read_key.collection)?
        else {
            return Ok(None);
        };
        let Some(guard) = SummaryGuard::from_metas(&source_meta, &shadow_meta) else {
            return Ok(None);
        };

        let mut records = Vec::new();
        let mut group_key_bson: Option<Bson> = None;
        read_engine.for_each_doc_view(
            &source_meta,
            WalkScope::Background,
            |doc_id, encoded_key, view, doc| {
                if let GroupKeyResult::Grouped { id: gid, key: gkey } =
                    extract_group_key(&doc, cfg.group_by.as_deref())
                    && gid == read_gid
                {
                    if group_key_bson.is_none() {
                        group_key_bson = Some(gkey);
                    }
                    records.push(SourceRecord { doc_id, encoded_key, view, doc });
                }
                Ok(true)
            },
        )?;

        let standing = read_engine
            .get_stamped(&shadow_meta, &read_gid)?
            .map(|(stamp, doc)| StandingSummary::from_doc(stamp, &doc));

        let group_key =
            group_key_bson
                .or_else(|| standing.as_ref().map(|s| s.group_key.clone()))
                .unwrap_or_else(|| {
                    if cfg.group_by.is_none() { Bson::Null } else { read_gid.to_bson() }
                });

        Ok(Some(GroupReadSnapshot { config: cfg, guard, group_key, records, standing }))
    })
    .await;

    let snap = match snapshot {
        Ok(Ok(Some(s))) => s,
        Ok(Ok(None)) => {
            rate_limiter.lock().refund_one();
            return GroupResult::SkippedRace;
        }
        Ok(Err(e)) => {
            rate_limiter.lock().refund_one();
            if e.is_cancelled() {
                return GroupResult::Cancelled;
            }
            return GroupResult::StorageFailure(e);
        }
        Err(_) => {
            rate_limiter.lock().refund_one();
            return GroupResult::Cancelled;
        }
    };

    let plan = plan_group_compaction(snap.records, snap.standing.as_ref(), &snap.config);
    let fp_hex = snap.config.fingerprint_hex();
    let fp = snap.config.fingerprint();

    match plan {
        CompactionPlan::NoOp => {
            rate_limiter.lock().refund_one();
            GroupResult::NoOp
        }
        CompactionPlan::DeleteEmpty { standing_stamp, standing_digest } => {
            // Deleting an empty group uses 0 LLM calls: refund the pre-acquired rate-limit token.
            rate_limiter.lock().refund_one();
            let del_engine = Arc::clone(&engine);
            let db = key.db.clone();
            let coll = key.collection.clone();
            let gid = group_id.clone();
            let guard = snap.guard;
            // UNSUPERVISED: one-shot blocking empty-group summary delete awaited directly by this group compaction task.
            let outcome = tokio::task::spawn_blocking(move || {
                del_engine.delete_summary_if_current(
                    &db,
                    &coll,
                    &guard,
                    &gid,
                    standing_stamp,
                    standing_digest.as_deref(),
                )
            })
            .await;
            match outcome {
                Ok(Ok(SummaryWriteOutcome::Committed(_))) => GroupResult::Deleted,
                Ok(Ok(SummaryWriteOutcome::Skipped)) => GroupResult::SkippedRace,
                Ok(Err(e)) => {
                    let err = SummaryError::Storage(e);
                    if err.is_cancelled() {
                        GroupResult::Cancelled
                    } else {
                        GroupResult::StorageFailure(err)
                    }
                }
                Err(_) => GroupResult::Cancelled,
            }
        }
        CompactionPlan::Incremental { ref target_coverage, .. }
        | CompactionPlan::FullRecompact { ref target_coverage, .. } => {
            let expected_standing_stamp = match &plan {
                CompactionPlan::Incremental { standing_stamp, .. } => Some(*standing_stamp),
                CompactionPlan::FullRecompact { standing_stamp, .. } => *standing_stamp,
                _ => None,
            };
            let target_coverage = target_coverage.clone();

            // Check permanent-error suppression cache before calling the provider!
            if suppressed_permanent == Some((target_coverage.source_digest, fp)) {
                rate_limiter.lock().refund_one();
                return GroupResult::SuppressedPermanent;
            }

            let provider = match provider_factory(&snap.config.provider, &policy) {
                Ok(p) => p,
                Err(err) => {
                    rate_limiter.lock().refund_one();
                    return finish_with_error(
                        engine,
                        &key,
                        &group_id,
                        snap.guard,
                        snap.group_key,
                        snap.standing,
                        expected_standing_stamp,
                        &target_coverage,
                        &fp_hex,
                        fp,
                        err,
                    )
                    .await;
                }
            };

            let mut gate = WorkerFoldGate {
                engine: Arc::clone(&engine),
                db: key.db.clone(),
                collection: key.collection.clone(),
                expected_guard: snap.guard,
                shutdown: shutdown.clone(),
                am_owner,
                majority_check,
                require_majority,
                rate_limiter,
                semaphore,
                metrics,
                first_call_permitted: true,
            };

            match execute_compaction(&plan, &snap.config, provider.as_ref(), &shutdown, &mut gate)
                .await
            {
                Ok(output) => {
                    let now_ms = kimmy_storage::physical_now_ms() as i64;
                    let summary_doc = build_current_summary_doc(
                        &group_id,
                        snap.group_key,
                        output.summary,
                        &target_coverage,
                        &fp_hex,
                        output.incremental_count,
                        output.mode,
                        now_ms,
                    );
                    let digest_hex = target_coverage.digest_hex();
                    let new_vv = target_coverage.version_vector.clone();
                    let put_engine = Arc::clone(&engine);
                    let db = key.db.clone();
                    let coll = key.collection.clone();
                    let gid = group_id.clone();
                    let guard = snap.guard;
                    // UNSUPERVISED: one-shot blocking current summary commit awaited directly by this group compaction task.
                    let committed = tokio::task::spawn_blocking(move || {
                        put_engine.put_summary_if_current(
                            &db,
                            &coll,
                            &guard,
                            &gid,
                            expected_standing_stamp,
                            summary_doc,
                            &digest_hex,
                            &new_vv,
                        )
                    })
                    .await;
                    match committed {
                        Ok(Ok(SummaryWriteOutcome::Committed(_))) => {
                            GroupResult::Committed { mode: output.mode }
                        }
                        Ok(Ok(SummaryWriteOutcome::Skipped)) => GroupResult::SkippedRace,
                        Ok(Err(e)) => {
                            let err = SummaryError::Storage(e);
                            if err.is_cancelled() {
                                GroupResult::Cancelled
                            } else {
                                GroupResult::StorageFailure(err)
                            }
                        }
                        Err(_) => GroupResult::Cancelled,
                    }
                }
                Err(err) => {
                    finish_with_error(
                        engine,
                        &key,
                        &group_id,
                        snap.guard,
                        snap.group_key,
                        snap.standing,
                        expected_standing_stamp,
                        &target_coverage,
                        &fp_hex,
                        fp,
                        err,
                    )
                    .await
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn finish_with_error(
    engine: Arc<Engine>,
    key: &CollectionKey,
    group_id: &DocId,
    guard: SummaryGuard,
    group_key: Bson,
    standing: Option<StandingSummary>,
    expected_standing_stamp: Option<Stamp>,
    target_coverage: &GroupCoverage,
    fp_hex: &str,
    fp: u64,
    error: SummaryError,
) -> GroupResult {
    match error.failure_class() {
        None => GroupResult::Cancelled,
        Some(FailureClass::Retryable) => {
            GroupResult::RetryableFailure(Box::new(RetryableFailureDetail {
                guard,
                group_key,
                standing,
                error,
            }))
        }
        Some(FailureClass::Permanent) => {
            // Permanent error: immediately persist `status: "error"` + `lastError` while
            // preserving any prior `summary` and `coverage` (ADR-290 §4.3 & §6.4).
            let now_ms = kimmy_storage::physical_now_ms() as i64;
            let err_doc = build_failure_summary_doc(
                group_id,
                group_key,
                standing.as_ref(),
                SummaryStatus::Error,
                fp_hex,
                FailureClass::Permanent.as_str(),
                error.error_code(),
                &error.to_string(),
                1,
                now_ms,
            );
            // Guard with the coverage actually stored in `err_doc`: `GroupCoverage::empty()` when
            // `standing` is `None`, so an error doc can never dominate and clobber a peer's
            // concurrent valid `"current"` summary (MUST-4).
            let cov_for_guard = standing
                .as_ref()
                .and_then(|s| s.coverage.clone())
                .unwrap_or_else(GroupCoverage::empty);
            let digest_hex = cov_for_guard.digest_hex();
            let vv = cov_for_guard.version_vector.clone();
            let db = key.db.clone();
            let coll = key.collection.clone();
            let gid = group_id.clone();
            // UNSUPERVISED: one-shot blocking failure status commit awaited directly by this group compaction task.
            let write_res = tokio::task::spawn_blocking(move || {
                engine.put_summary_if_current(
                    &db,
                    &coll,
                    &guard,
                    &gid,
                    expected_standing_stamp,
                    err_doc,
                    &digest_hex,
                    &vv,
                )
            })
            .await;
            if let Ok(Err(e)) = write_res {
                let err = SummaryError::Storage(e);
                return if err.is_cancelled() {
                    GroupResult::Cancelled
                } else {
                    GroupResult::StorageFailure(err)
                };
            }

            GroupResult::PermanentFailure {
                live_digest: target_coverage.source_digest,
                config_fingerprint: fp,
                error,
            }
        }
    }
}

struct GroupReadSnapshot {
    config: SummaryConfig,
    guard: SummaryGuard,
    group_key: Bson,
    records: Vec<SourceRecord>,
    standing: Option<StandingSummary>,
}

fn stored_position(engine: &Engine) -> Result<Option<ResumeToken>> {
    match kimmy_storage::blocking(|| engine.consumer_position(CONSUMER)) {
        Err(kimmy_storage::StorageError::Core(kimmy_core::Error::MalformedResumeToken)) => {
            Err(SummaryError::StoredPositionUnusable { consumer: CONSUMER.to_string() })
        }
        other => Ok(other?),
    }
}

fn is_lost_position(e: &kimmy_storage::StorageError) -> bool {
    matches!(e, kimmy_storage::StorageError::Core(kimmy_core::Error::ResumeTokenExpired))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use bson::doc;
    use kimmy_core::{
        Epoch, Hlc, MergePolicy, NodeId, OpKind, OplogEntry, SummaryCompactionConfig,
        SummaryProviderConfig,
    };

    use super::*;
    use crate::error::TransportKind;
    use crate::provider::{CompletionResponse, FakeSummaryProvider};

    fn test_engine() -> (Arc<Engine>, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        (engine, dir)
    }

    fn fast_worker_config() -> SummaryWorkerConfig {
        SummaryWorkerConfig {
            max_concurrent_calls: 4,
            require_majority: true,
            ownership_settle: Duration::from_millis(20),
            ownership_tick: Duration::from_millis(30),
            reconcile_interval: Duration::from_secs(300),
            retry_delay: Duration::from_millis(25),
            backoff_cap: Duration::from_millis(100),
            position_wait: Duration::from_millis(30),
        }
    }

    fn summary_config(
        group_by: Option<&str>,
        debounce_ms: u64,
        full_recompact_every: u32,
        max_calls_per_minute: u32,
    ) -> SummaryConfig {
        SummaryConfig {
            group_by: group_by.map(String::from),
            order_by: Some("seq".into()),
            fields: Some(vec!["text".into()]),
            instructions: Some("Summarize briefly.".into()),
            output_schema: None,
            provider: SummaryProviderConfig::OpenAi {
                model: "gpt-4o-mini".into(),
                endpoint: None,
                api_key_env: "OPENAI_API_KEY".into(),
                max_output_tokens: Some(256),
            },
            compaction: SummaryCompactionConfig {
                debounce_ms,
                full_recompact_every,
                max_input_chars: 16_000,
                max_calls_per_minute,
            },
        }
    }

    async fn wait_until<F>(timeout: Duration, mut pred: F)
    where
        F: FnMut() -> bool,
    {
        let start = Instant::now();
        while start.elapsed() < timeout {
            if pred() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        panic!("timed out after {timeout:?} waiting for condition");
    }

    #[tokio::test]
    async fn whole_collection_and_grouped_end_to_end_lifecycle_including_moves_and_empty_delete() {
        let (engine, _dir) = test_engine();
        let coll = engine.create_collection("app", "msgs").unwrap();
        let cfg = summary_config(Some("conv"), 20, 2, 600);
        engine.configure_summaries("app", "msgs", cfg).unwrap();
        let shadow = engine.summary_collection("app", "msgs").unwrap().unwrap();

        let provider = Arc::new(FakeSummaryProvider::new());
        provider.set_default_usage(TokenUsage { input_tokens: 50, output_tokens: 20 });

        let shutdown = Shutdown::new();
        let mut worker =
            SummaryWorker::with_config(Arc::clone(&engine), fast_worker_config(), shutdown.clone());
        worker.set_provider_override(Arc::clone(&provider) as Arc<dyn SummaryProvider>);
        let metrics = worker.metrics();
        let opened = worker.opened_watches();

        let handle = tokio::spawn(async move { worker.run().await });
        wait_until(Duration::from_secs(5), || !opened.lock().is_empty()).await;

        // Insert doc 1 in group "c1" + ungrouped doc (missing conv).
        engine
            .insert(&coll, doc! { "_id": "m1", "conv": "c1", "seq": 1, "text": "hello" })
            .unwrap();
        engine.insert(&coll, doc! { "_id": "m_bad", "seq": 2, "text": "no group" }).unwrap();

        let c1_id = DocId::String("c1".into());
        let c2_id = DocId::String("c2".into());

        wait_until(Duration::from_secs(5), || {
            engine.get(&shadow, &c1_id).unwrap().is_some()
                && metrics.snapshot().skipped_ungrouped >= 1
        })
        .await;

        let s1 = engine.get(&shadow, &c1_id).unwrap().unwrap();
        assert_eq!(s1.get_str("status").unwrap(), "current");
        assert_eq!(s1.get_str("compactionMode").unwrap(), "full");
        assert_eq!(s1.get_i64("incrementalCount").unwrap(), 0);
        assert_eq!(s1.get_document("coverage").unwrap().get_i64("sourceCount").unwrap(), 1);

        // Pure append into c1 -> Incremental!
        engine
            .insert(&coll, doc! { "_id": "m2", "conv": "c1", "seq": 2, "text": "world" })
            .unwrap();
        wait_until(Duration::from_secs(5), || {
            engine.get(&shadow, &c1_id).unwrap().and_then(|d| {
                d.get_document("coverage").ok().and_then(|c| c.get_i64("sourceCount").ok())
            }) == Some(2)
        })
        .await;
        let s2 = engine.get(&shadow, &c1_id).unwrap().unwrap();
        assert_eq!(s2.get_str("compactionMode").unwrap(), "incremental");
        assert_eq!(s2.get_i64("incrementalCount").unwrap(), 1);

        // Group move: move m2 from c1 -> c2. c1 recompacts (count=1, mode=full), c2 appears (count=1)!
        engine
            .replace(
                &coll,
                &DocId::String("m2".into()),
                doc! { "_id": "m2", "conv": "c2", "seq": 2, "text": "moved to c2" },
                false,
            )
            .unwrap();
        wait_until(Duration::from_secs(5), || {
            let c1_ok = engine.get(&shadow, &c1_id).unwrap().and_then(|d| {
                d.get_document("coverage").ok().and_then(|c| c.get_i64("sourceCount").ok())
            }) == Some(1);
            let c2_ok = engine.get(&shadow, &c2_id).unwrap().is_some();
            c1_ok && c2_ok
        })
        .await;
        let s_c1_after_move = engine.get(&shadow, &c1_id).unwrap().unwrap();
        assert_eq!(s_c1_after_move.get_str("compactionMode").unwrap(), "full");

        // Group move: A -> ungrouped (m2 loses `conv`), then ungrouped -> A (m2 regains `conv: "c2"`).
        engine
            .replace(
                &coll,
                &DocId::String("m2".into()),
                doc! { "_id": "m2", "seq": 2, "text": "now ungrouped" },
                false,
            )
            .unwrap();
        wait_until(Duration::from_secs(5), || {
            engine.get(&shadow, &c2_id).unwrap().is_none() && metrics.snapshot().deletes >= 1
        })
        .await;

        // Move ungrouped doc back into c2 -> c2 summary resurrects!
        engine
            .replace(
                &coll,
                &DocId::String("m2".into()),
                doc! { "_id": "m2", "conv": "c2", "seq": 2, "text": "regrouped into c2" },
                false,
            )
            .unwrap();
        wait_until(Duration::from_secs(5), || engine.get(&shadow, &c2_id).unwrap().is_some()).await;

        // Delete last doc in c2 -> c2 summary doc is deleted cleanly!
        engine.delete(&coll, &DocId::String("m2".into())).unwrap();
        wait_until(Duration::from_secs(5), || engine.get(&shadow, &c2_id).unwrap().is_none()).await;

        // Resurrect c2 by inserting a new doc -> c2 summary reappears!
        engine.insert(&coll, doc! { "_id": "m3", "conv": "c2", "seq": 3, "text": "back" }).unwrap();
        wait_until(Duration::from_secs(5), || engine.get(&shadow, &c2_id).unwrap().is_some()).await;

        // Idempotent restart: shut down worker, start fresh worker -> 0 additional LLM calls!
        shutdown.begin();
        handle.await.unwrap().unwrap();
        let calls_before_restart = provider.call_count();

        let shutdown2 = Shutdown::new();
        let mut worker2 = SummaryWorker::with_config(
            Arc::clone(&engine),
            fast_worker_config(),
            shutdown2.clone(),
        );
        worker2.set_provider_override(Arc::clone(&provider) as Arc<dyn SummaryProvider>);
        let handle2 = tokio::spawn(async move { worker2.run().await });
        tokio::time::sleep(Duration::from_millis(200)).await;
        shutdown2.begin();
        handle2.await.unwrap().unwrap();
        assert_eq!(
            provider.call_count(),
            calls_before_restart,
            "restart on current summaries must make 0 LLM calls"
        );
    }

    /// The worker is running, and has been shown entries of the collection, when summaries are turned on: the summary
    /// covers the documents it passed over and the ones written after. The same after the collection is dropped and
    /// made again, whose entries concern the worker only once it is configured.
    #[tokio::test]
    async fn summaries_turned_on_in_the_middle_of_a_stream_cover_every_document() {
        let (engine, _dir) = test_engine();
        let coll = engine.create_collection("app", "msgs").unwrap();
        let provider = Arc::new(FakeSummaryProvider::new());
        let shutdown = Shutdown::new();
        let mut worker =
            SummaryWorker::with_config(Arc::clone(&engine), fast_worker_config(), shutdown.clone());
        worker.set_provider_override(Arc::clone(&provider) as Arc<dyn SummaryProvider>);
        let opened = worker.opened_watches();
        let handle = tokio::spawn(async move { worker.run().await });
        wait_until(Duration::from_secs(5), || !opened.lock().is_empty()).await;

        let insert = |coll: &kimmy_storage::CollectionMeta, ids: std::ops::Range<i64>| {
            for i in ids {
                engine.insert(coll, doc! { "_id": i, "seq": i, "text": "t" }).unwrap();
            }
        };
        let covers = async |count: i64| {
            let all = DocId::String(summary_meta::WHOLE_COLLECTION_GROUP_ID.into());
            wait_until(Duration::from_secs(10), || {
                let shadow = engine.summary_collection("app", "msgs").unwrap().unwrap();
                engine.get(&shadow, &all).unwrap().and_then(|d| {
                    d.get_document("coverage").ok().and_then(|c| c.get_i64("sourceCount").ok())
                }) == Some(count)
            })
            .await;
        };

        insert(&coll, 0..5);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(provider.call_count(), 0, "premise: passed over, with nothing configured");
        insert(&coll, 5..10);
        engine.configure_summaries("app", "msgs", summary_config(None, 20, 10, 600)).unwrap();
        insert(&coll, 10..15);
        covers(15).await;
        // And once the reconcile is over, which could have covered those: by their own entries.
        tokio::time::sleep(Duration::from_millis(200)).await;
        insert(&coll, 15..20);
        covers(20).await;

        engine.drop_collection("app", "msgs").unwrap();
        // The rows of the life before are the purger's to remove before the name is free (ADR-189).
        engine.finish_purges_now().unwrap();
        let again = engine.create_collection("app", "msgs").unwrap();
        assert_eq!(again.id, coll.id, "premise: the same id");
        insert(&again, 0..3);
        tokio::time::sleep(Duration::from_millis(100)).await;
        engine.configure_summaries("app", "msgs", summary_config(None, 20, 10, 600)).unwrap();
        insert(&again, 3..6);
        covers(6).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        insert(&again, 6..9);
        covers(9).await;
        shutdown.begin();
        handle.await.unwrap().unwrap();
    }

    fn newest_stamp(engine: &Engine) -> Stamp {
        let all = kimmy_storage::WalkScope::Background;
        engine.read_oplog_from(Hlc::ZERO, 10_000, all).unwrap().last().unwrap().stamp
    }

    /// Wait until the one summary of `app.msgs` on `engine` covers `count` documents.
    async fn the_summary_covers(engine: &Engine, count: i64) {
        let all = DocId::String(summary_meta::WHOLE_COLLECTION_GROUP_ID.into());
        wait_until(Duration::from_secs(10), || {
            let Some(shadow) = engine.summary_collection("app", "msgs").unwrap() else {
                return false;
            };
            engine.get(&shadow, &all).unwrap().and_then(|d| {
                d.get_document("coverage").ok().and_then(|c| c.get_i64("sourceCount").ok())
            }) == Some(count)
        })
        .await;
    }

    /// The configuration is made on another member, and comes here in the middle of its writes: the worker of this one
    /// has passed over the documents that came before it, and its summary covers them all the same.
    #[tokio::test]
    async fn summaries_turned_on_by_a_peer_cover_every_document() {
        let (peer, _peer_dir) = test_engine();
        let (here, _dir) = test_engine();
        let coll = peer.create_collection("app", "msgs").unwrap();
        let insert = |ids: std::ops::Range<i64>| {
            for i in ids {
                peer.insert(&coll, doc! { "_id": i, "seq": i, "text": "t" }).unwrap();
            }
        };
        let take_everything = || {
            let all = kimmy_storage::WalkScope::Background;
            let entries = peer.entries_for_peer(Hlc::ZERO, 10_000, all).unwrap();
            let outcome = here.apply_batch(&entries.entries).unwrap();
            assert!(!outcome.stopped(), "premise: all of it is taken: {outcome:?}");
        };
        let provider = Arc::new(FakeSummaryProvider::new());
        let shutdown = Shutdown::new();
        let mut worker =
            SummaryWorker::with_config(Arc::clone(&here), fast_worker_config(), shutdown.clone());
        worker.set_provider_override(Arc::clone(&provider) as Arc<dyn SummaryProvider>);
        let (opened, passed) = (worker.opened_watches(), worker.passed_to());
        let handle = tokio::spawn(async move { worker.run().await });
        wait_until(Duration::from_secs(5), || !opened.lock().is_empty()).await;

        insert(0..5);
        take_everything();
        let newest = newest_stamp(&here);
        wait_until(Duration::from_secs(5), || *passed.lock() == Some(newest)).await;
        assert_eq!(provider.call_count(), 0, "premise: passed over, with nothing configured");
        insert(5..10);
        peer.configure_summaries("app", "msgs", summary_config(None, 20, 10, 600)).unwrap();
        insert(10..15);
        take_everything();
        the_summary_covers(&here, 15).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        insert(15..20);
        take_everything();
        the_summary_covers(&here, 20).await;
        shutdown.begin();
        handle.await.unwrap().unwrap();
    }

    /// The worker was stopped when summaries were turned on, between writes: started again, its summary covers the
    /// documents of before the change, of after it, and the ones written once it runs.
    #[tokio::test]
    async fn summaries_turned_on_while_the_worker_is_stopped_cover_every_document() {
        let (engine, _dir) = test_engine();
        let coll = engine.create_collection("app", "msgs").unwrap();
        let insert = |ids: std::ops::Range<i64>| {
            for i in ids {
                engine.insert(&coll, doc! { "_id": i, "seq": i, "text": "t" }).unwrap();
            }
        };
        let start = async || {
            let provider = Arc::new(FakeSummaryProvider::new());
            let shutdown = Shutdown::new();
            let mut worker = SummaryWorker::with_config(
                Arc::clone(&engine),
                fast_worker_config(),
                shutdown.clone(),
            );
            worker.set_provider_override(Arc::clone(&provider) as Arc<dyn SummaryProvider>);
            let (opened, passed) = (worker.opened_watches(), worker.passed_to());
            let handle = tokio::spawn(async move { worker.run().await });
            wait_until(Duration::from_secs(5), || !opened.lock().is_empty()).await;
            (provider, passed, shutdown, handle)
        };
        let (provider, passed, shutdown, handle) = start().await;
        insert(0..5);
        let newest = newest_stamp(&engine);
        wait_until(Duration::from_secs(5), || *passed.lock() == Some(newest)).await;
        assert_eq!(provider.call_count(), 0, "premise: passed over, with nothing configured");
        shutdown.begin();
        handle.await.unwrap().unwrap();

        insert(5..10);
        engine.configure_summaries("app", "msgs", summary_config(None, 20, 10, 600)).unwrap();
        insert(10..15);
        let (_provider, _passed, shutdown, handle) = start().await;
        the_summary_covers(&engine, 15).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        insert(15..20);
        the_summary_covers(&engine, 20).await;
        shutdown.begin();
        handle.await.unwrap().unwrap();
    }

    /// An entry of a collection with no summaries, or of one dropped since, is passed over with no row of the catalogue
    /// read, whatever the number of collections; one that concerns the worker costs one row to place.
    #[tokio::test]
    async fn an_entry_that_is_not_the_workers_reads_no_collection() {
        let (engine, _dir) = test_engine();
        for i in 0..50 {
            engine.create_collection("app", &format!("c{i:03}")).unwrap();
        }
        let [plain, gone, summed] =
            ["plain", "gone", "summed"].map(|n| engine.create_collection("app", n).unwrap());
        engine.configure_summaries("app", "summed", summary_config(None, 20, 10, 600)).unwrap();
        for coll in [&plain, &gone, &summed] {
            engine.insert(coll, doc! { "_id": 1, "text": "t" }).unwrap();
        }
        engine.drop_collection("app", "gone").unwrap();
        let mut worker =
            SummaryWorker::with_config(Arc::clone(&engine), fast_worker_config(), Shutdown::new());
        let log = engine
            .read_oplog_from(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
            .unwrap();
        let read = kimmy_storage::collection_names::row_reads::on_this_thread;
        for (coll, rows) in [(&plain, 0), (&gone, 0), (&summed, 1)] {
            let entry = log
                .iter()
                .find(|e| e.collection == coll.id && e.kind == OpKind::Insert)
                .expect("premise: its entry is in the log");
            let before = read();
            worker.handle_oplog_entry(entry, Instant::now()).unwrap();
            assert_eq!(read() - before, rows, "an entry of {}", coll.name);
        }
        assert_eq!(worker.collections.len(), 1, "only the configured collection is the worker's");
    }

    #[tokio::test]
    async fn debounce_coalesces_burst_of_writes_into_one_llm_call() {
        let (engine, _dir) = test_engine();
        let coll = engine.create_collection("app", "burst").unwrap();
        engine.configure_summaries("app", "burst", summary_config(None, 250, 20, 600)).unwrap();
        let shadow = engine.summary_collection("app", "burst").unwrap().unwrap();

        let provider = Arc::new(FakeSummaryProvider::new());
        let shutdown = Shutdown::new();
        let mut worker =
            SummaryWorker::with_config(Arc::clone(&engine), fast_worker_config(), shutdown.clone());
        worker.set_provider_override(Arc::clone(&provider) as Arc<dyn SummaryProvider>);
        let opened = worker.opened_watches();
        let handle = tokio::spawn(async move { worker.run().await });

        // Wait for the worker's change stream to subscribe, then fire a burst of 10 writes.
        wait_until(Duration::from_secs(5), || !opened.lock().is_empty()).await;
        for i in 0..10 {
            engine
                .insert(
                    &coll,
                    doc! { "_id": format!("b{i}"), "seq": i, "text": format!("msg {i}") },
                )
                .unwrap();
        }

        let all_id = DocId::String("__all".into());
        wait_until(Duration::from_secs(5), || {
            engine.get(&shadow, &all_id).unwrap().and_then(|d| {
                d.get_document("coverage").ok().and_then(|c| c.get_i64("sourceCount").ok())
            }) == Some(10)
        })
        .await;

        assert_eq!(
            provider.call_count(),
            1,
            "burst of 10 writes within debounce window must coalesce into 1 LLM call"
        );

        shutdown.begin();
        handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn failing_collection_does_not_starve_healthy_collection_and_writes_stale_once_at_3() {
        let (engine, _dir) = test_engine();
        let coll_a = engine.create_collection("app", "failing").unwrap();
        let coll_b = engine.create_collection("app", "healthy").unwrap();

        let mut cfg_a = summary_config(None, 10, 20, 600);
        cfg_a.instructions = Some("COLL_A".into());
        let mut cfg_b = summary_config(None, 10, 20, 600);
        cfg_b.instructions = Some("COLL_B".into());
        engine.configure_summaries("app", "failing", cfg_a).unwrap();
        engine.configure_summaries("app", "healthy", cfg_b).unwrap();

        let shadow_a = engine.summary_collection("app", "failing").unwrap().unwrap();
        let shadow_b = engine.summary_collection("app", "healthy").unwrap().unwrap();

        let fail_a = Arc::new(AtomicBool::new(false));
        let fail_a_clone = Arc::clone(&fail_a);
        let provider = Arc::new(FakeSummaryProvider::new());
        provider.set_handler(Arc::new(move |req| {
            let is_a = req.messages.iter().any(|m| m.content.contains("COLL_A"));
            if is_a && fail_a_clone.load(Ordering::SeqCst) {
                return Err(SummaryError::Transport {
                    provider: "fake",
                    kind: TransportKind::Timeout,
                    detail: "simulated outage".into(),
                });
            }
            Ok(CompletionResponse {
                content: "ok summary".into(),
                usage: TokenUsage { input_tokens: 10, output_tokens: 5 },
            })
        }));

        let shutdown = Shutdown::new();
        let mut worker =
            SummaryWorker::with_config(Arc::clone(&engine), fast_worker_config(), shutdown.clone());
        worker.set_provider_override(Arc::clone(&provider) as Arc<dyn SummaryProvider>);
        let metrics = worker.metrics();
        let handle = tokio::spawn(async move { worker.run().await });

        let all_id = DocId::String("__all".into());
        // First produce a `"current"` summary on coll_a.
        engine.insert(&coll_a, doc! { "_id": "a1", "seq": 1, "text": "v1" }).unwrap();
        wait_until(Duration::from_secs(5), || {
            engine
                .get(&shadow_a, &all_id)
                .unwrap()
                .is_some_and(|d| d.get_str("status").ok() == Some("current"))
        })
        .await;

        // Now trigger outage for coll_a and insert a new doc on BOTH coll_a and coll_b.
        fail_a.store(true, Ordering::SeqCst);
        engine.insert(&coll_a, doc! { "_id": "a2", "seq": 2, "text": "v2" }).unwrap();
        engine.insert(&coll_b, doc! { "_id": "b1", "seq": 1, "text": "healthy" }).unwrap();

        // Healthy coll_b must succeed promptly despite coll_a failing!
        wait_until(Duration::from_secs(5), || {
            engine
                .get(&shadow_b, &all_id)
                .unwrap()
                .is_some_and(|d| d.get_str("status").ok() == Some("current"))
        })
        .await;

        // Wait until coll_a hits >= 3 retryable failures and transitions to `"stale"`.
        wait_until(Duration::from_secs(5), || {
            metrics.snapshot().failures_retryable >= 3
                && metrics.snapshot().stale_groups == 1
                && engine
                    .get(&shadow_a, &all_id)
                    .unwrap()
                    .is_some_and(|d| d.get_str("status").ok() == Some("stale"))
        })
        .await;
        let (stale_stamp_at_3, stale_doc) =
            engine.get_stamped(&shadow_a, &all_id).unwrap().unwrap();
        assert_eq!(stale_doc.get_str("summary").unwrap(), "ok summary", "prior summary preserved");

        // Wait for failures #4 and #5 — standing stamp must NOT change (write-once stale)!
        wait_until(Duration::from_secs(5), || metrics.snapshot().failures_retryable >= 5).await;
        let (stale_stamp_after_5, _) = engine.get_stamped(&shadow_a, &all_id).unwrap().unwrap();
        assert_eq!(
            stale_stamp_after_5, stale_stamp_at_3,
            "retryable failures 4 and 5 must NOT rewrite the stale summary document"
        );

        shutdown.begin();
        handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn majority_guard_pauses_llm_while_advancing_cursor_then_heals() {
        let (engine, _dir) = test_engine();
        let coll = engine.create_collection("app", "part").unwrap();
        engine.configure_summaries("app", "part", summary_config(None, 10, 20, 600)).unwrap();
        let shadow = engine.summary_collection("app", "part").unwrap().unwrap();

        let has_maj = Arc::new(AtomicBool::new(false));
        let has_maj_check = Arc::clone(&has_maj);

        let provider = Arc::new(FakeSummaryProvider::new());
        let shutdown = Shutdown::new();
        let mut worker =
            SummaryWorker::with_config(Arc::clone(&engine), fast_worker_config(), shutdown.clone());
        worker.set_provider_override(Arc::clone(&provider) as Arc<dyn SummaryProvider>);
        worker.set_majority_check(Arc::new(move || {
            let ok = has_maj_check.load(Ordering::SeqCst);
            MajorityStatus {
                visible_live: if ok { 2 } else { 1 },
                cluster_size: 3,
                has_majority: ok,
            }
        }));
        let metrics = worker.metrics();
        let opened = worker.opened_watches();
        let handle = tokio::spawn(async move { worker.run().await });
        wait_until(Duration::from_secs(5), || !opened.lock().is_empty()).await;

        engine.insert(&coll, doc! { "_id": "p1", "seq": 1, "text": "during partition" }).unwrap();

        // Cursor must advance even while majority-blocked, and 0 LLM calls may happen!
        wait_until(Duration::from_secs(5), || {
            engine.consumer_position(CONSUMER).unwrap().is_some()
                && metrics.snapshot().majority_blocked == 1
                && metrics.snapshot().deferred_partition >= 1
        })
        .await;
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(provider.call_count(), 0, "minority member must make 0 LLM calls");
        assert!(engine.get(&shadow, &DocId::String("__all".into())).unwrap().is_none());

        // Partition heals -> majority returns -> automatic reconciliation summarizes p1!
        has_maj.store(true, Ordering::SeqCst);
        wait_until(Duration::from_secs(5), || {
            engine.get(&shadow, &DocId::String("__all".into())).unwrap().is_some()
                && metrics.snapshot().majority_blocked == 0
        })
        .await;
        assert_eq!(provider.call_count(), 1);

        shutdown.begin();
        handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn drop_and_recreate_mid_llm_call_skips_stale_commit_cleanly() {
        let (engine, _dir) = test_engine();
        let coll = engine.create_collection("app", "race").unwrap();
        let cfg = summary_config(None, 10, 20, 600);
        engine.configure_summaries("app", "race", cfg.clone()).unwrap();

        let provider = Arc::new(FakeSummaryProvider::new());
        let gate = provider.block_calls();

        let shutdown = Shutdown::new();
        let mut worker =
            SummaryWorker::with_config(Arc::clone(&engine), fast_worker_config(), shutdown.clone());
        worker.set_provider_override(Arc::clone(&provider) as Arc<dyn SummaryProvider>);
        let handle = tokio::spawn(async move { worker.run().await });

        let old_shadow = engine.summary_collection("app", "race").unwrap().unwrap();
        let started = provider.wait_call_started();
        engine.insert(&coll, doc! { "_id": "r1", "seq": 1, "text": "old life" }).unwrap();
        started.await;

        // Mid-LLM-call: drop, purge, recreate, and re-enable summaries on the same name!
        engine.drop_collection("app", "race").unwrap();
        engine.purge_dropped_collection(coll.id).unwrap();
        engine.purge_dropped_collection(old_shadow.id).unwrap();
        let new_coll = engine.create_collection("app", "race").unwrap();
        engine.configure_summaries("app", "race", cfg).unwrap();
        let new_shadow = engine.summary_collection("app", "race").unwrap().unwrap();
        assert_eq!(new_coll.name, "race");

        // Release blocked LLM call from old incarnation -> must be skipped by SummaryGuard!
        provider.unblock_calls();
        gate.notify_waiters();
        tokio::time::sleep(Duration::from_millis(150)).await;

        assert!(
            engine.get(&new_shadow, &DocId::String("__all".into())).unwrap().is_none(),
            "stale in-flight LLM result from dropped incarnation must not commit into recreated shadow"
        );

        // Also test disable with drop_summaries=false mid-LLM-call!
        let gate2 = provider.block_calls();
        let started2 = provider.wait_call_started();
        engine.insert(&new_coll, doc! { "_id": "r2", "seq": 2, "text": "before disable" }).unwrap();
        started2.await;
        engine.disable_summaries("app", "race", false).unwrap();
        provider.unblock_calls();
        gate2.notify_waiters();
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            engine.get(&new_shadow, &DocId::String("__all".into())).unwrap().is_none(),
            "in-flight LLM result after disable_summaries(drop_summaries=false) must not commit"
        );

        shutdown.begin();
        handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn shutdown_cancels_in_flight_llm_call_promptly() {
        let (engine, _dir) = test_engine();
        let coll = engine.create_collection("app", "stop").unwrap();
        engine.configure_summaries("app", "stop", summary_config(None, 10, 20, 600)).unwrap();

        let provider = Arc::new(FakeSummaryProvider::new());
        provider.set_delay(Some(Duration::from_secs(60)));

        let shutdown = Shutdown::new();
        let mut worker =
            SummaryWorker::with_config(Arc::clone(&engine), fast_worker_config(), shutdown.clone());
        worker.set_provider_override(Arc::clone(&provider) as Arc<dyn SummaryProvider>);
        let handle = tokio::spawn(async move { worker.run().await });

        let started = provider.wait_call_started();
        engine.insert(&coll, doc! { "_id": "s1", "seq": 1, "text": "slow" }).unwrap();
        started.await;

        let t0 = Instant::now();
        shutdown.begin();
        handle.await.unwrap().unwrap();
        assert!(t0.elapsed() < Duration::from_secs(2), "worker must cancel slow LLM call promptly");
    }

    #[tokio::test]
    async fn remote_lww_stale_summary_heals_via_remote_shadow_oplog_watch() {
        // MUST-2 regression test: remote peer applies an older/stale summary overwriting ours
        // (or resurrects a deleted empty group); worker sees remote shadow oplog entry and heals!
        let (engine, _dir) = test_engine();
        let coll = engine.create_collection("app", "lww").unwrap();
        let cfg = summary_config(Some("conv"), 10, 20, 600);
        engine.configure_summaries("app", "lww", cfg.clone()).unwrap();
        let shadow = engine.summary_collection("app", "lww").unwrap().unwrap();

        let provider = Arc::new(FakeSummaryProvider::new());
        let shutdown = Shutdown::new();
        let mut worker =
            SummaryWorker::with_config(Arc::clone(&engine), fast_worker_config(), shutdown.clone());
        worker.set_provider_override(Arc::clone(&provider) as Arc<dyn SummaryProvider>);
        let handle = tokio::spawn(async move { worker.run().await });

        let c1_id = DocId::String("c1".into());
        engine.insert(&coll, doc! { "_id": "d1", "conv": "c1", "seq": 1, "text": "one" }).unwrap();
        engine.insert(&coll, doc! { "_id": "d2", "conv": "c1", "seq": 2, "text": "two" }).unwrap();
        wait_until(Duration::from_secs(5), || {
            engine.get(&shadow, &c1_id).unwrap().and_then(|d| {
                d.get_document("coverage").ok().and_then(|c| c.get_i64("sourceCount").ok())
            }) == Some(2)
        })
        .await;
        let calls_after_converged = provider.call_count();
        // Verify self-writes did not trigger a loop!
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(provider.call_count(), calls_after_converged, "self-writes must not loop");

        // Simulate a remote peer's LWW write installing a stale partial summary (sourceCount=1)
        // at a higher stamp on `{coll}.__summaries`!
        let remote_node = NodeId::generate();
        assert_ne!(remote_node, engine.node_id());
        let (standing_stamp, _) = engine.get_stamped(&shadow, &c1_id).unwrap().unwrap();
        let higher_remote_stamp =
            Stamp::new(Hlc::new(standing_stamp.hlc.wall_ms + 10_000, 0), remote_node, Epoch::ZERO);
        let stale_remote_doc = doc! {
            "_id": "c1",
            "groupKey": "c1",
            "status": "current",
            "summary": "stale partial remote summary",
            "coverage": {
                "sourceCount": 1i64,
                "sourceDigest": "00000000000000000000000000000001",
                "versionVector": {},
                "maxHlc": "1:0"
            },
            "configFingerprint": cfg.fingerprint_hex(),
            "incrementalCount": 0i64,
            "compactionMode": "full",
            "updatedAt": bson::DateTime::from_millis(1_700_000_000_000),
            "lastError": Bson::Null,
        };
        let remote_entry = OplogEntry {
            stamp: higher_remote_stamp,
            kind: OpKind::Replace,
            collection: shadow.id,
            doc_id: Some(c1_id.clone()),
            body: Some(bson::serialize_to_vec(&stale_remote_doc).unwrap()),
            meta: None,
        };
        assert!(engine.apply_remote(&shadow, &remote_entry).unwrap());

        // Worker sees remote shadow oplog entry, detects coverage mismatch, and heals to count=2!
        wait_until(Duration::from_secs(5), || {
            engine.get(&shadow, &c1_id).unwrap().and_then(|d| {
                d.get_document("coverage").ok().and_then(|c| c.get_i64("sourceCount").ok())
            }) == Some(2)
        })
        .await;
        assert!(provider.call_count() > calls_after_converged);

        // Also test remote resurrection-after-delete healing (MUST-2): delete all docs in c1,
        // wait for c1 summary deletion, then apply a remote shadow write resurrecting c1 ->
        // worker sees remote shadow oplog entry and deletes the resurrected phantom summary!
        engine.delete(&coll, &DocId::String("d1".into())).unwrap();
        engine.delete(&coll, &DocId::String("d2".into())).unwrap();
        wait_until(Duration::from_secs(5), || engine.get(&shadow, &c1_id).unwrap().is_none()).await;

        let resurrect_stamp =
            Stamp::new(Hlc::new(standing_stamp.hlc.wall_ms + 30_000, 0), remote_node, Epoch::ZERO);
        let resurrect_entry = OplogEntry {
            stamp: resurrect_stamp,
            kind: OpKind::Replace,
            collection: shadow.id,
            doc_id: Some(c1_id.clone()),
            body: Some(bson::serialize_to_vec(&stale_remote_doc).unwrap()),
            meta: None,
        };
        assert!(engine.apply_remote(&shadow, &resurrect_entry).unwrap());
        assert!(engine.get(&shadow, &c1_id).unwrap().is_some());

        wait_until(Duration::from_secs(5), || engine.get(&shadow, &c1_id).unwrap().is_none()).await;

        shutdown.begin();
        handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn field_policy_older_stamp_concurrent_merge_triggers_worker_recompaction() {
        // Replicate a genuine MergePolicy::Field collection + base document across two engines
        // (matching `kimmy-storage::field_apply_tests`), then let peer B write `extra` at `s1`
        // while node A concurrently writes `title` at `s2 > s1`. After the worker summarizes A's
        // state, replicating peer B's older-stamp `s1` into A merges `extra` while leaving
        // standing `record.stamp == s2`!
        let (engine_b, _dir_b) = test_engine();
        let (engine, _dir) = test_engine();
        let coll_b = engine_b
            .create_collection_with_policy("app", "field_notes", MergePolicy::Field, None)
            .unwrap();
        let creation =
            engine_b.entries_for_peer(Hlc::ZERO, 1_000, WalkScope::Background).unwrap().entries;
        engine.apply_batch(&creation).unwrap();
        let coll = engine.get_collection("app", "field_notes").unwrap();

        let mut cfg = summary_config(None, 10, 20, 600);
        cfg.fields = None;
        engine.configure_summaries("app", "field_notes", cfg).unwrap();
        let shadow = engine.summary_collection("app", "field_notes").unwrap().unwrap();

        tokio::time::sleep(Duration::from_millis(5)).await;
        let doc_id = DocId::String("note-1".into());
        let (_, base_stamp) = engine_b.insert_stamped(&coll_b, doc! { "_id": "note-1" }).unwrap();
        let base_entry = engine_b.oplog_entry(&base_stamp).unwrap().unwrap();
        engine.apply_batch(&[base_entry]).unwrap();

        tokio::time::sleep(Duration::from_millis(5)).await;
        // Peer B writes `extra` at s1.
        engine_b
            .replace(&coll_b, &doc_id, doc! { "_id": "note-1", "extra": "merged-from-peer" }, false)
            .unwrap();
        let peer_entries = engine_b
            .entries_for_peer(base_stamp.hlc, 1_000, WalkScope::Background)
            .unwrap()
            .entries;
        let peer_entry = peer_entries.into_iter().last().unwrap();
        let s1 = peer_entry.stamp;

        let provider = Arc::new(FakeSummaryProvider::new());
        let shutdown = Shutdown::new();
        let mut worker =
            SummaryWorker::with_config(Arc::clone(&engine), fast_worker_config(), shutdown.clone());
        worker.set_provider_override(Arc::clone(&provider) as Arc<dyn SummaryProvider>);
        let handle = tokio::spawn(async move { worker.run().await });

        // Node A (unaware of s1) writes `title` at s2 > s1.
        engine.advance_clock_past(&Stamp::new(
            Hlc::new(s1.hlc.wall_ms + 100, 0),
            engine.node_id(),
            engine.epoch(),
        ));
        engine.replace(&coll, &doc_id, doc! { "_id": "note-1", "title": "alpha" }, false).unwrap();
        let (s2, _) = engine.get_stamped(&coll, &doc_id).unwrap().unwrap();
        assert!(s1.hlc < s2.hlc, "peer write must have strictly older HLC");

        let all_id = DocId::String("__all".into());
        wait_until(Duration::from_secs(5), || {
            engine
                .get(&shadow, &all_id)
                .unwrap()
                .is_some_and(|d| d.get_str("summary").ok().is_some_and(|s| s.contains("alpha")))
        })
        .await;
        let digest_before = engine
            .get(&shadow, &all_id)
            .unwrap()
            .unwrap()
            .get_document("coverage")
            .unwrap()
            .get_str("sourceDigest")
            .unwrap()
            .to_string();

        // Replicate peer B's older-stamp Field entry into node A.
        engine.apply_batch(&[peer_entry]).unwrap();
        let (standing_after_merge, merged_doc) =
            engine.get_stamped(&coll, &doc_id).unwrap().unwrap();
        assert_eq!(
            standing_after_merge, s2,
            "standing record.stamp must remain node A's newer stamp"
        );
        assert_eq!(merged_doc.get_str("extra").unwrap(), "merged-from-peer");

        // Worker must detect the state_hash / origins change and full-recompact!
        wait_until(Duration::from_secs(5), || {
            engine
                .get(&shadow, &all_id)
                .unwrap()
                .and_then(|d| {
                    d.get_document("coverage")
                        .ok()
                        .and_then(|c| c.get_str("sourceDigest").ok().map(String::from))
                })
                .is_some_and(|d| d != digest_before)
        })
        .await;
        let healed = engine.get(&shadow, &all_id).unwrap().unwrap();
        assert_eq!(healed.get_str("compactionMode").unwrap(), "full");
        assert!(
            healed.get_str("summary").unwrap().contains("merged-from-peer"),
            "healed summary must include field merged at older stamp"
        );

        shutdown.begin();
        handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn ttl_expiry_deletes_empty_group_summary() {
        let (engine, _dir) = test_engine();
        let coll = engine.create_collection("app", "ephemeral").unwrap();
        let ttl_idx = engine
            .create_index_with(
                "app",
                "ephemeral",
                vec![kimmy_core::IndexField { path: "createdAt".into(), descending: false }],
                false,
                kimmy_core::Enforcement::default(),
                Some("ttl_idx".into()),
                Some(60),
                None,
            )
            .unwrap();
        engine
            .configure_summaries("app", "ephemeral", summary_config(Some("g"), 10, 20, 600))
            .unwrap();
        let shadow = engine.summary_collection("app", "ephemeral").unwrap().unwrap();

        let provider = Arc::new(FakeSummaryProvider::new());
        let shutdown = Shutdown::new();
        let mut worker =
            SummaryWorker::with_config(Arc::clone(&engine), fast_worker_config(), shutdown.clone());
        worker.set_provider_override(Arc::clone(&provider) as Arc<dyn SummaryProvider>);
        let handle = tokio::spawn(async move { worker.run().await });

        let old_ts = 1_700_000_000_000i64;
        engine
            .insert(
                &coll,
                doc! {
                    "_id": "t1",
                    "g": "expiring",
                    "seq": 1,
                    "text": "temporary",
                    "createdAt": bson::DateTime::from_millis(old_ts),
                },
            )
            .unwrap();

        let gid = DocId::String("expiring".into());
        wait_until(Duration::from_secs(5), || engine.get(&shadow, &gid).unwrap().is_some()).await;

        // Run TTL expiry past `old_ts + 60s` -> source doc expires and summary is deleted cleanly!
        let outcome = engine.expire_documents(&coll, &ttl_idx, (old_ts as u64) + 120_000).unwrap();
        assert_eq!(outcome.deleted, 1);

        wait_until(Duration::from_secs(5), || engine.get(&shadow, &gid).unwrap().is_none()).await;

        shutdown.begin();
        handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn permanent_error_persists_status_suppresses_retries_and_recovers_on_change() {
        let (engine, _dir) = test_engine();
        let coll = engine.create_collection("app", "perm").unwrap();
        engine.configure_summaries("app", "perm", summary_config(None, 10, 20, 600)).unwrap();
        let shadow = engine.summary_collection("app", "perm").unwrap().unwrap();

        let provider = Arc::new(FakeSummaryProvider::new());
        provider.push_content("good v1");
        provider.push_error(SummaryError::ProviderRejected {
            provider: "fake",
            status: 400,
            detail: "invalid request".into(),
            retry_after: None,
        });
        provider.push_content("recovered v3");

        let shutdown = Shutdown::new();
        let mut worker =
            SummaryWorker::with_config(Arc::clone(&engine), fast_worker_config(), shutdown.clone());
        worker.set_provider_override(Arc::clone(&provider) as Arc<dyn SummaryProvider>);
        let metrics = worker.metrics();
        let handle = tokio::spawn(async move { worker.run().await });

        let all_id = DocId::String("__all".into());
        engine.insert(&coll, doc! { "_id": "p1", "seq": 1, "text": "v1" }).unwrap();
        wait_until(Duration::from_secs(5), || {
            engine
                .get(&shadow, &all_id)
                .unwrap()
                .is_some_and(|d| d.get_str("status").ok() == Some("current"))
        })
        .await;

        // Insert p2 -> triggers permanent HTTP 400 -> status becomes "error", preserving "good v1".
        engine.insert(&coll, doc! { "_id": "p2", "seq": 2, "text": "v2" }).unwrap();
        wait_until(Duration::from_secs(5), || {
            metrics.snapshot().failures_permanent == 1
                && engine
                    .get(&shadow, &all_id)
                    .unwrap()
                    .is_some_and(|d| d.get_str("status").ok() == Some("error"))
        })
        .await;
        let err_doc = engine.get(&shadow, &all_id).unwrap().unwrap();
        assert_eq!(err_doc.get_str("summary").unwrap(), "good v1");
        assert_eq!(
            err_doc.get_document("lastError").unwrap().get_str("class").unwrap(),
            "permanent"
        );

        // Suppressed: no additional LLM calls while source docs and config are unchanged.
        let calls_when_errored = provider.call_count();
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(provider.call_count(), calls_when_errored);

        // Insert p3 -> live digest changes -> suppression lifts and summary recovers to "current"!
        engine.insert(&coll, doc! { "_id": "p3", "seq": 3, "text": "v3" }).unwrap();
        wait_until(Duration::from_secs(5), || {
            engine
                .get(&shadow, &all_id)
                .unwrap()
                .is_some_and(|d| d.get_str("status").ok() == Some("current"))
        })
        .await;
        let ok_doc = engine.get(&shadow, &all_id).unwrap().unwrap();
        assert_eq!(ok_doc.get_str("summary").unwrap(), "recovered v3");

        shutdown.begin();
        handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn ownership_handoff_skips_non_owned_and_reconciles_after_settle() {
        let (engine, _dir) = test_engine();
        let coll = engine.create_collection("app", "owned").unwrap();
        engine.configure_summaries("app", "owned", summary_config(None, 10, 20, 600)).unwrap();
        let shadow = engine.summary_collection("app", "owned").unwrap().unwrap();

        let owned = Arc::new(AtomicBool::new(false));
        let owned_check = Arc::clone(&owned);
        let provider = Arc::new(FakeSummaryProvider::new());

        let shutdown = Shutdown::new();
        let mut worker =
            SummaryWorker::with_config(Arc::clone(&engine), fast_worker_config(), shutdown.clone());
        worker.set_provider_override(Arc::clone(&provider) as Arc<dyn SummaryProvider>);
        worker.set_owner_check(Arc::new(move |_| owned_check.load(Ordering::SeqCst)));
        let metrics = worker.metrics();
        let opened = worker.opened_watches();
        let handle = tokio::spawn(async move { worker.run().await });
        wait_until(Duration::from_secs(5), || !opened.lock().is_empty()).await;

        engine.insert(&coll, doc! { "_id": "o1", "seq": 1, "text": "not owned yet" }).unwrap();
        wait_until(Duration::from_secs(5), || metrics.snapshot().skipped_not_owned >= 1).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(provider.call_count(), 0, "non-owner must make 0 LLM calls");

        // Gain ownership -> after settle, worker reconciles and summarizes o1!
        owned.store(true, Ordering::SeqCst);
        wait_until(Duration::from_secs(5), || {
            engine.get(&shadow, &DocId::String("__all".into())).unwrap().is_some()
        })
        .await;
        assert_eq!(provider.call_count(), 1);

        shutdown.begin();
        handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn per_collection_rate_limit_throttles_excess_calls() {
        let (engine, _dir) = test_engine();
        let coll = engine.create_collection("app", "rl").unwrap();
        // 1 call per minute => bucket starts with 1 token; 2nd group is rate-limited!
        engine.configure_summaries("app", "rl", summary_config(Some("g"), 5, 20, 1)).unwrap();
        let shadow = engine.summary_collection("app", "rl").unwrap().unwrap();

        let provider = Arc::new(FakeSummaryProvider::new());
        let shutdown = Shutdown::new();
        let mut worker =
            SummaryWorker::with_config(Arc::clone(&engine), fast_worker_config(), shutdown.clone());
        worker.set_provider_override(Arc::clone(&provider) as Arc<dyn SummaryProvider>);
        let metrics = worker.metrics();
        let handle = tokio::spawn(async move { worker.run().await });

        engine.insert(&coll, doc! { "_id": "1", "g": "g1", "seq": 1, "text": "one" }).unwrap();
        engine.insert(&coll, doc! { "_id": "2", "g": "g2", "seq": 2, "text": "two" }).unwrap();

        wait_until(Duration::from_secs(5), || {
            metrics.snapshot().rate_limited >= 1
                && (engine.get(&shadow, &DocId::String("g1".into())).unwrap().is_some()
                    || engine.get(&shadow, &DocId::String("g2".into())).unwrap().is_some())
        })
        .await;
        assert_eq!(
            provider.call_count(),
            1,
            "rate limit of 1/min must allow only 1 immediate call"
        );

        shutdown.begin();
        handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn multi_group_outage_marks_every_group_stale_once_independently() {
        // MUST-1 regression test: on a multi-group collection during a provider outage,
        // BOTH g1 and g2 must independently transition to `"stale"` after 3 failures each,
        // and neither may be rewritten on subsequent retryable failures.
        let (engine, _dir) = test_engine();
        let coll = engine.create_collection("app", "multi_stale").unwrap();
        engine
            .configure_summaries("app", "multi_stale", summary_config(Some("g"), 5, 20, 600))
            .unwrap();
        let shadow = engine.summary_collection("app", "multi_stale").unwrap().unwrap();

        let outage = Arc::new(AtomicBool::new(false));
        let outage_flag = Arc::clone(&outage);
        let provider = Arc::new(FakeSummaryProvider::new());
        provider.set_handler(Arc::new(move |req| {
            if outage_flag.load(Ordering::SeqCst) {
                return Err(SummaryError::Transport {
                    provider: "fake",
                    kind: TransportKind::Timeout,
                    detail: "outage".into(),
                });
            }
            let text = req.messages.last().map(|m| m.content.as_str()).unwrap_or("");
            Ok(CompletionResponse {
                content: format!("ok:{text}"),
                usage: TokenUsage { input_tokens: 10, output_tokens: 5 },
            })
        }));

        let mut wcfg = fast_worker_config();
        wcfg.retry_delay = Duration::from_millis(15);
        wcfg.backoff_cap = Duration::from_millis(30);

        let shutdown = Shutdown::new();
        let mut worker = SummaryWorker::with_config(Arc::clone(&engine), wcfg, shutdown.clone());
        worker.set_provider_override(Arc::clone(&provider) as Arc<dyn SummaryProvider>);
        let metrics = worker.metrics();
        let handle = tokio::spawn(async move { worker.run().await });

        let g1 = DocId::String("g1".into());
        let g2 = DocId::String("g2".into());
        engine.insert(&coll, doc! { "_id": "a1", "g": "g1", "seq": 1, "text": "one" }).unwrap();
        engine.insert(&coll, doc! { "_id": "b1", "g": "g2", "seq": 1, "text": "two" }).unwrap();
        wait_until(Duration::from_secs(5), || {
            engine
                .get(&shadow, &g1)
                .unwrap()
                .is_some_and(|d| d.get_str("status").ok() == Some("current"))
                && engine
                    .get(&shadow, &g2)
                    .unwrap()
                    .is_some_and(|d| d.get_str("status").ok() == Some("current"))
        })
        .await;

        // Start outage and dirty both g1 and g2.
        outage.store(true, Ordering::SeqCst);
        engine.insert(&coll, doc! { "_id": "a2", "g": "g1", "seq": 2, "text": "one-b" }).unwrap();
        engine.insert(&coll, doc! { "_id": "b2", "g": "g2", "seq": 2, "text": "two-b" }).unwrap();

        wait_until(Duration::from_secs(5), || {
            metrics.snapshot().stale_groups == 2
                && engine
                    .get(&shadow, &g1)
                    .unwrap()
                    .is_some_and(|d| d.get_str("status").ok() == Some("stale"))
                && engine
                    .get(&shadow, &g2)
                    .unwrap()
                    .is_some_and(|d| d.get_str("status").ok() == Some("stale"))
        })
        .await;

        let (g1_stale_stamp, _) = engine.get_stamped(&shadow, &g1).unwrap().unwrap();
        let (g2_stale_stamp, _) = engine.get_stamped(&shadow, &g2).unwrap().unwrap();
        let failures_at_stale = metrics.snapshot().failures_retryable;
        assert!(failures_at_stale >= 6, "each group needed 3 failures, got {failures_at_stale}");

        // Wait for additional retryable failures -> neither stale doc may be rewritten!
        wait_until(Duration::from_secs(5), || {
            metrics.snapshot().failures_retryable >= failures_at_stale + 4
        })
        .await;
        assert_eq!(engine.get_stamped(&shadow, &g1).unwrap().unwrap().0, g1_stale_stamp);
        assert_eq!(engine.get_stamped(&shadow, &g2).unwrap().unwrap().0, g2_stale_stamp);

        shutdown.begin();
        handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn grouped_field_policy_older_stamp_peer_merge_missing_group_by_routes_to_standing_group()
    {
        // MUST-2 regression test: on a grouped MergePolicy::Field collection (`group_by: "conv"`),
        // peer B writes `{ "_id": "note-1", "extra": "peer-only" }` (NO `conv` in `entry.body`!)
        // at older stamp `s1`, while node A wrote `{ "_id": "note-1", "conv": "c1", "title": "alpha" }`
        // at newer stamp `s2 > s1`. When node A receives peer B's entry, the worker must read the
        // merged standing doc (which still has `conv: "c1"`), NOT misclassify it as ungrouped, and
        // full-recompact group `c1` with `"peer-only"`.
        let (engine_b, _dir_b) = test_engine();
        let (engine, _dir) = test_engine();
        let coll_b = engine_b
            .create_collection_with_policy("app", "grouped_field", MergePolicy::Field, None)
            .unwrap();
        let creation =
            engine_b.entries_for_peer(Hlc::ZERO, 1_000, WalkScope::Background).unwrap().entries;
        engine.apply_batch(&creation).unwrap();
        let coll = engine.get_collection("app", "grouped_field").unwrap();

        let mut cfg = summary_config(Some("conv"), 10, 20, 600);
        cfg.fields = None;
        engine.configure_summaries("app", "grouped_field", cfg).unwrap();
        let shadow = engine.summary_collection("app", "grouped_field").unwrap().unwrap();

        tokio::time::sleep(Duration::from_millis(5)).await;
        let doc_id = DocId::String("note-1".into());
        let (_, base_stamp) = engine_b.insert_stamped(&coll_b, doc! { "_id": "note-1" }).unwrap();
        let base_entry = engine_b.oplog_entry(&base_stamp).unwrap().unwrap();
        engine.apply_batch(&[base_entry]).unwrap();

        tokio::time::sleep(Duration::from_millis(5)).await;
        // Peer B writes `extra` WITHOUT `conv` at older stamp s1.
        engine_b
            .replace(&coll_b, &doc_id, doc! { "_id": "note-1", "extra": "peer-only" }, false)
            .unwrap();
        let peer_entry = engine_b
            .entries_for_peer(base_stamp.hlc, 1_000, WalkScope::Background)
            .unwrap()
            .entries
            .into_iter()
            .last()
            .unwrap();
        let s1 = peer_entry.stamp;

        // Node A writes `conv: "c1"` and `title: "alpha"` at newer stamp s2 > s1.
        engine.advance_clock_past(&Stamp::new(
            Hlc::new(s1.hlc.wall_ms + 100, 0),
            engine.node_id(),
            engine.epoch(),
        ));
        engine
            .replace(
                &coll,
                &doc_id,
                doc! { "_id": "note-1", "conv": "c1", "title": "alpha" },
                false,
            )
            .unwrap();

        let provider = Arc::new(FakeSummaryProvider::new());
        let shutdown = Shutdown::new();
        let mut worker =
            SummaryWorker::with_config(Arc::clone(&engine), fast_worker_config(), shutdown.clone());
        worker.set_provider_override(Arc::clone(&provider) as Arc<dyn SummaryProvider>);
        let metrics = worker.metrics();
        let handle = tokio::spawn(async move { worker.run().await });

        let c1_id = DocId::String("c1".into());
        wait_until(Duration::from_secs(5), || {
            engine
                .get(&shadow, &c1_id)
                .unwrap()
                .is_some_and(|d| d.get_str("summary").ok().is_some_and(|s| s.contains("alpha")))
        })
        .await;
        let ungrouped_before = metrics.snapshot().skipped_ungrouped;

        // Replicate peer B's older-stamp entry (missing `conv` in `entry.body`).
        engine.apply_batch(&[peer_entry]).unwrap();

        // Worker must route to standing group `c1` (NOT count as ungrouped!) and recompact with `peer-only`.
        wait_until(Duration::from_secs(5), || {
            engine
                .get(&shadow, &c1_id)
                .unwrap()
                .is_some_and(|d| d.get_str("summary").ok().is_some_and(|s| s.contains("peer-only")))
        })
        .await;
        assert_eq!(
            metrics.snapshot().skipped_ungrouped,
            ungrouped_before,
            "older-stamp peer write missing group_by in entry.body must not be counted as ungrouped"
        );

        shutdown.begin();
        handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn idle_store_without_summaries_writes_no_consumer_position() {
        let (engine, _dir) = test_engine();
        let coll = engine.create_collection("app", "plain").unwrap();
        engine.insert(&coll, doc! { "_id": "d1", "text": "no summaries configured" }).unwrap();

        let provider = Arc::new(FakeSummaryProvider::new());
        let shutdown = Shutdown::new();
        let mut worker =
            SummaryWorker::with_config(Arc::clone(&engine), fast_worker_config(), shutdown.clone());
        worker.set_provider_override(Arc::clone(&provider) as Arc<dyn SummaryProvider>);
        let handle = tokio::spawn(async move { worker.run().await });

        // Wait past several position_wait intervals while writes arrive on a non-summary collection.
        tokio::time::sleep(Duration::from_millis(120)).await;
        engine.insert(&coll, doc! { "_id": "d2", "text": "still no summaries" }).unwrap();
        tokio::time::sleep(Duration::from_millis(120)).await;

        assert_eq!(
            engine.consumer_position(CONSUMER).unwrap(),
            None,
            "stores without summary-enabled collections must not persist a consumer position row"
        );

        // Once summaries are enabled, consumer_position is persisted normally.
        engine.configure_summaries("app", "plain", summary_config(None, 10, 20, 600)).unwrap();
        wait_until(Duration::from_secs(5), || {
            engine.consumer_position(CONSUMER).unwrap().is_some()
        })
        .await;

        shutdown.begin();
        handle.await.unwrap().unwrap();
    }

    /// While no collection has summaries the worker decodes no entry of the log, and gets to its end; and where a
    /// position is recorded, from a time when one had, it goes on being.
    #[tokio::test]
    async fn with_no_summaries_the_worker_reads_no_entry() {
        let (engine, _dir) = test_engine();
        let coll = engine.create_collection("app", "plain").unwrap();
        let start = ResumeToken::new(newest_stamp(&engine).hlc, engine.origin());
        engine.put_consumer_position(CONSUMER, start).unwrap();
        let shutdown = Shutdown::new();
        let mut worker =
            SummaryWorker::with_config(Arc::clone(&engine), fast_worker_config(), shutdown.clone());
        let (opened, passed) = (worker.opened_watches(), worker.passed_to());
        let handle = tokio::spawn(async move { worker.run().await });
        wait_until(Duration::from_secs(5), || !opened.lock().is_empty()).await;

        let read = kimmy_storage::watch::entry_reads::on_this_thread;
        let before = read();
        for batch in 0..20i64 {
            let docs = (0..50i64).map(|n| doc! { "_id": batch * 50 + n }).collect();
            engine.insert_many(&coll, docs).unwrap();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let newest = newest_stamp(&engine);
        wait_until(Duration::from_secs(5), || *passed.lock() == Some(newest)).await;
        wait_until(Duration::from_secs(5), || {
            engine.consumer_position(CONSUMER).unwrap().map(|at| at.to_stamp()) == Some(newest)
        })
        .await;
        assert_eq!(read() - before, 0, "entries decoded");
        shutdown.begin();
        handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn cold_restart_without_summary_collections_does_not_replay_historical_oplog() {
        let (engine, _dir) = test_engine();
        let plain = engine.create_collection("app", "plain").unwrap();
        for i in 0..500 {
            engine
                .insert(
                    &plain,
                    doc! { "_id": format!("d{i}"), "seq": i, "text": format!("historical {i}") },
                )
                .unwrap();
        }
        assert_eq!(engine.consumer_position(CONSUMER).unwrap(), None);

        let provider = Arc::new(FakeSummaryProvider::new());
        let shutdown = Shutdown::new();
        let mut worker =
            SummaryWorker::with_config(Arc::clone(&engine), fast_worker_config(), shutdown.clone());
        worker.set_provider_override(Arc::clone(&provider) as Arc<dyn SummaryProvider>);
        let opened = worker.opened_watches();
        let seen = worker.oplog_entries_seen();
        let handle = tokio::spawn(async move { worker.run().await });

        wait_until(Duration::from_secs(5), || !opened.lock().is_empty()).await;
        // Give the worker several ticks to prove it stays idle at tail with zero historical replay.
        tokio::time::sleep(Duration::from_millis(120)).await;

        {
            let watches = opened.lock();
            assert_eq!(watches.len(), 1);
            assert_eq!(watches[0].resume_after, None);
            assert_eq!(
                watches[0].start_at, None,
                "cold start without resume token must open at oplog tail, never Hlc::ZERO"
            );
        }
        assert_eq!(
            seen.load(Ordering::Relaxed),
            0,
            "cold restart without summary collections must replay 0 historical oplog entries"
        );
        assert_eq!(engine.consumer_position(CONSUMER).unwrap(), None);
        assert_eq!(provider.call_count(), 0);

        // Live ConfigureSummaries + insert after startup is observed promptly via the tail stream.
        let chats = engine.create_collection("app", "chats").unwrap();
        engine.configure_summaries("app", "chats", summary_config(None, 10, 20, 600)).unwrap();
        let shadow = engine.summary_collection("app", "chats").unwrap().unwrap();
        engine.insert(&chats, doc! { "_id": "live1", "seq": 1, "text": "hello live" }).unwrap();

        let all_id = DocId::String("__all".into());
        wait_until(Duration::from_secs(5), || {
            engine
                .get(&shadow, &all_id)
                .unwrap()
                .is_some_and(|d| d.get_str("status").ok() == Some("current"))
                && engine.consumer_position(CONSUMER).unwrap().is_some()
        })
        .await;
        assert!(
            seen.load(Ordering::Relaxed) < 20,
            "only live post-startup oplog entries should be seen, got {}",
            seen.load(Ordering::Relaxed)
        );

        shutdown.begin();
        handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn cold_start_with_preexisting_summary_collection_reconciles_without_hlc_zero_replay() {
        let (engine, _dir) = test_engine();
        // Seed unrelated historical oplog entries while the worker is stopped.
        let noise = engine.create_collection("app", "noise").unwrap();
        for i in 0..200 {
            engine
                .insert(&noise, doc! { "_id": format!("n{i}"), "text": format!("unrelated {i}") })
                .unwrap();
        }

        // Configure summaries and insert pre-existing docs while the worker is stopped.
        let chats = engine.create_collection("app", "chats").unwrap();
        engine
            .configure_summaries("app", "chats", summary_config(Some("conv"), 10, 20, 600))
            .unwrap();
        let shadow = engine.summary_collection("app", "chats").unwrap().unwrap();
        for i in 0..3 {
            engine
                .insert(
                    &chats,
                    doc! { "_id": format!("a{i}"), "conv": "g1", "seq": i, "text": format!("g1 {i}") },
                )
                .unwrap();
        }
        for i in 0..2 {
            engine
                .insert(
                    &chats,
                    doc! { "_id": format!("b{i}"), "conv": "g2", "seq": i, "text": format!("g2 {i}") },
                )
                .unwrap();
        }
        assert_eq!(engine.consumer_position(CONSUMER).unwrap(), None);

        let provider = Arc::new(FakeSummaryProvider::new());
        let shutdown = Shutdown::new();
        let mut worker =
            SummaryWorker::with_config(Arc::clone(&engine), fast_worker_config(), shutdown.clone());
        worker.set_provider_override(Arc::clone(&provider) as Arc<dyn SummaryProvider>);
        let opened = worker.opened_watches();
        let seen = worker.oplog_entries_seen();
        let handle = tokio::spawn(async move { worker.run().await });

        let g1 = DocId::String("g1".into());
        let g2 = DocId::String("g2".into());
        wait_until(Duration::from_secs(5), || {
            let g1_count = engine.get(&shadow, &g1).unwrap().and_then(|d| {
                d.get_document("coverage").ok().and_then(|c| c.get_i64("sourceCount").ok())
            });
            let g2_count = engine.get(&shadow, &g2).unwrap().and_then(|d| {
                d.get_document("coverage").ok().and_then(|c| c.get_i64("sourceCount").ok())
            });
            g1_count == Some(3) && g2_count == Some(2)
        })
        .await;

        {
            let watches = opened.lock();
            assert_eq!(watches.len(), 1);
            assert_eq!(watches[0].resume_after, None);
            assert_eq!(
                watches[0].start_at, None,
                "cold start must open at oplog tail and reconcile summary collections directly"
            );
        }
        // Only the self-authored summary shadow writes (at most a handful) should appear on the
        // tail stream — never the 200+ historical oplog entries.
        assert!(
            seen.load(Ordering::Relaxed) < 20,
            "must not replay historical oplog entries from Hlc::ZERO, saw {}",
            seen.load(Ordering::Relaxed)
        );

        // Subsequent live writes after startup are picked up via the tail watch stream.
        engine
            .insert(&chats, doc! { "_id": "a3", "conv": "g1", "seq": 3, "text": "live append" })
            .unwrap();
        wait_until(Duration::from_secs(5), || {
            engine.get(&shadow, &g1).unwrap().and_then(|d| {
                d.get_document("coverage").ok().and_then(|c| c.get_i64("sourceCount").ok())
            }) == Some(4)
        })
        .await;

        shutdown.begin();
        handle.await.unwrap().unwrap();
    }

    #[test]
    fn is_lost_position_matches_only_resume_token_expired() {
        assert!(is_lost_position(&kimmy_storage::StorageError::Core(
            kimmy_core::Error::ResumeTokenExpired,
        )));
        assert!(!is_lost_position(&kimmy_storage::StorageError::Core(
            kimmy_core::Error::MalformedResumeToken,
        )));
        assert!(!is_lost_position(&kimmy_storage::StorageError::Core(
            kimmy_core::Error::InvalidQuery("bad".into()),
        )));
        assert!(!is_lost_position(&kimmy_storage::StorageError::Corrupt("corrupt".into())));
    }

    #[tokio::test]
    async fn startup_resume_token_expired_reopens_at_tail_and_reconciles_preexisting_docs() {
        let (engine, _dir) = test_engine();
        let chats = engine.create_collection("app", "chats").unwrap();
        engine.configure_summaries("app", "chats", summary_config(None, 10, 20, 600)).unwrap();
        let shadow = engine.summary_collection("app", "chats").unwrap().unwrap();

        // Insert an initial doc and capture a valid resume token at that oplog entry.
        engine.insert(&chats, doc! { "_id": "m1", "seq": 1, "text": "first" }).unwrap();
        let mut probe = engine
            .watch(
                WatchScope::Cluster,
                WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() },
            )
            .unwrap();
        let mut token = None;
        while let Some(ev) = probe.next(&engine).await {
            if let ChangeEvent::Change { token: t, .. } = ev {
                token = Some(t);
                break;
            }
        }
        let expired_token = token.expect("initial stream must yield a resume token");
        drop(probe);
        engine.put_consumer_position(CONSUMER, expired_token.clone()).unwrap();

        // Advance oplog and run GC so the stored consumer position is expired.
        engine.insert(&chats, doc! { "_id": "m2", "seq": 2, "text": "second" }).unwrap();
        engine
            .collect_garbage_at(
                kimmy_storage::physical_now_ms() + 1_000_000_000,
                kimmy_storage::RetentionPolicy::new(0, 0),
            )
            .unwrap();
        assert!(
            matches!(
                engine.watch(
                    WatchScope::Cluster,
                    WatchOptions {
                        resume_after: Some(expired_token),
                        start_at: None,
                        reader: Reader::WakeUp,
                    },
                ),
                Err(kimmy_storage::StorageError::Core(kimmy_core::Error::ResumeTokenExpired))
            ),
            "premise: stored consumer position must be expired before worker starts"
        );

        let provider = Arc::new(FakeSummaryProvider::new());
        let shutdown = Shutdown::new();
        let mut worker =
            SummaryWorker::with_config(Arc::clone(&engine), fast_worker_config(), shutdown.clone());
        worker.set_provider_override(Arc::clone(&provider) as Arc<dyn SummaryProvider>);
        let opened = worker.opened_watches();
        let handle = tokio::spawn(async move { worker.run().await });

        // Worker must recover from ResumeTokenExpired by reopening at tail (`resume_after: None`)
        // and reconciling pre-existing docs (`m1` + `m2`).
        let all_id = DocId::String("__all".into());
        wait_until(Duration::from_secs(5), || {
            engine.get(&shadow, &all_id).unwrap().and_then(|d| {
                d.get_document("coverage").ok().and_then(|c| c.get_i64("sourceCount").ok())
            }) == Some(2)
        })
        .await;

        {
            let watches = opened.lock();
            assert_eq!(watches.len(), 1);
            assert_eq!(watches[0].resume_after, None);
            assert_eq!(watches[0].start_at, None);
        }

        shutdown.begin();
        handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn live_stream_invalidation_reopens_at_tail_and_reconciles_missed_docs() {
        let (engine, _dir) = test_engine();
        let chats = engine.create_collection("app", "chats").unwrap();
        engine.configure_summaries("app", "chats", summary_config(None, 10, 20, 600)).unwrap();
        let shadow = engine.summary_collection("app", "chats").unwrap().unwrap();

        let provider = Arc::new(FakeSummaryProvider::new());
        let shutdown = Shutdown::new();
        let mut worker =
            SummaryWorker::with_config(Arc::clone(&engine), fast_worker_config(), shutdown.clone());
        worker.set_provider_override(Arc::clone(&provider) as Arc<dyn SummaryProvider>);
        let opened = worker.opened_watches();
        let handle = tokio::spawn(async move { worker.run().await });

        wait_until(Duration::from_secs(5), || !opened.lock().is_empty()).await;
        engine.insert(&chats, doc! { "_id": "m1", "seq": 1, "text": "initial" }).unwrap();
        let all_id = DocId::String("__all".into());
        wait_until(Duration::from_secs(5), || {
            engine.get(&shadow, &all_id).unwrap().and_then(|d| {
                d.get_document("coverage").ok().and_then(|c| c.get_i64("sourceCount").ok())
            }) == Some(1)
        })
        .await;
        assert_eq!(opened.lock().len(), 1);

        // Synchronously (without yielding to the worker task on this current_thread runtime)
        // insert `m2` followed by `m3` (so `m2` is not the newest oplog entry and GC collects it)
        // before the live stream can read `m2`, forcing
        // `ChangeEvent::Invalidate { reason: ConsumerLagged }` -> `DriveExit::Invalidated`.
        engine.insert(&chats, doc! { "_id": "m2", "seq": 2, "text": "missed-by-gc" }).unwrap();
        engine.insert(&chats, doc! { "_id": "m3", "seq": 3, "text": "after-m2" }).unwrap();
        engine
            .collect_garbage_at(
                kimmy_storage::physical_now_ms() + 1_000_000_000,
                kimmy_storage::RetentionPolicy::new(0, 0),
            )
            .unwrap();

        // Worker must reopen with `resume_after: None` and reconcile both `m2` and `m3` even
        // though `m2`'s oplog entry was already collected.
        wait_until(Duration::from_secs(5), || {
            opened.lock().len() >= 2
                && engine.get(&shadow, &all_id).unwrap().and_then(|d| {
                    d.get_document("coverage").ok().and_then(|c| c.get_i64("sourceCount").ok())
                }) == Some(3)
        })
        .await;

        {
            let watches = opened.lock();
            assert!(
                watches.len() >= 2,
                "expected reopen after invalidation, got {}",
                watches.len()
            );
            assert_eq!(watches[1].resume_after, None);
            assert_eq!(watches[1].start_at, None);
        }

        shutdown.begin();
        handle.await.unwrap().unwrap();
    }
}
