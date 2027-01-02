//! The webhook dispatcher: an ordinary oplog consumer that dials out.
//!
//! # Progress is replicated, which is what makes failover work
//!
//! Each node records, per subscription, a [`VersionVector`] of what it has
//! delivered — "for events originating at node X, delivered through HLC H".
//! Records live in `__kimmy.__webhook_progress` keyed `{subscription}:{node}`,
//! so **a node only ever writes its own** and there is nothing for
//! last-writer-wins to discard. Any node reads the others' records to learn
//! what the cluster has already sent.
//!
//! That is the piece that makes a death survivable. When the owner dies, the
//! next owner resumes from the records rather than from the beginning — see
//! [`crate::ownership`] for who that is and why deriving it is not leader
//! election. It takes another member's record only lowered to what it holds
//! itself (V1-W), so a change the earlier owner sent and the next owner lacks
//! is sent again once it arrives: a repeat, never a loss.
//!
//! # At-least-once, and why that is the honest guarantee
//!
//! Progress advances **after** a delivery succeeds, so a crash mid-flight
//! redelivers rather than skipping. Exactly-once is not achievable over a
//! network by any design, so every delivery carries the originating `Stamp`
//! (hlc, node and epoch) as a globally unique `X-Kimmy-Event-Id`, and
//! deduplicating is a set-membership test on the receiver.
//!
//! # The egress policy is re-checked before every delivery
//!
//! Not only at registration. A hostname is not a destination: a name that
//! resolves publicly when a webhook is registered can resolve to
//! `169.254.169.254` an hour later. Checking once would validate a promise DNS
//! can withdraw.
//!
//! The check's lookup is under the delivery's own deadline and off the
//! runtime's workers: a resolver that stops answering fails the delivery at
//! the timeout, as an endpoint that stops answering does.
//!
//! # A pass plans serially, delivers concurrently, and applies serially
//!
//! Only the network call runs concurrently, under a semaphore of
//! [`Limits::max_concurrent_deliveries`]. Everything that touches the engine —
//! reading progress, choosing a batch, recording what landed — stays on one
//! thread, so there is no interleaving to reason about and no way for two
//! subscriptions' progress writes to race.
//!
//! Concurrency is not an optimisation here. A serial pass lets one endpoint
//! that has stopped answering hold the whole node for the delivery timeout,
//! delaying every subscription behind it — which is the cross-subscription
//! interference the per-subscription [`Backoff`] exists to prevent, one layer
//! up. The bound is what keeps a webhook on a hot collection from consuming
//! every outbound connection the node has.
//!
//! # An event is never dropped for being large
//!
//! A batch is trimmed to fit [`Limits::max_payload_bytes`]; the remainder goes
//! next pass. A single event whose document alone exceeds the cap is delivered
//! with `fullDocument` omitted and `fullDocumentOmitted` set, so the receiver
//! still learns the change happened and can fetch the document itself. Skipping
//! it would leave a gap the receiver could never detect — the thing
//! [`invalidate`] exists to avoid.

use kimmy_core::Epoch;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bson::{Document, doc};
use kimmy_core::{
    Hlc, MAX_TOKEN_ORIGINS, NodeId, OpKind, OplogEntry, Origin, ResumeToken, Stamp, VersionVector,
};
use kimmy_query::budget::ExpressionMemory;
use kimmy_storage::sync::{WindowEnd, coverage_up_to};
use kimmy_storage::{ConflictReport, ResumeRefusal, ShownForDelivery};
use serde_json::{Value, json};
use tracing::{debug, info, warn};
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::egress::EgressPolicy;
use crate::event_filter::mark_not_evaluated;
use crate::filter_memory::{LIGHT_BYTES, counted};
use crate::semantic::{
    BoundedSetCache, ResolvedSemantic, SEMANTIC_MATCH, VECTOR_CONFIG_CHANGED, VectorSetKey,
    decode_vector_entry, render_webhook_semantic_match, score_chunks,
};
use crate::state::SharedState;
use crate::webhooks::{WEBHOOKS_COLLECTION, WEBHOOKS_DB};

/// Where per-node delivery progress lives.
pub const PROGRESS_COLLECTION: &str = "__webhook_progress";

/// Events delivered in one request.
///
/// A bulk load writes far faster than any endpoint can answer, so events are
/// batched rather than sent one per request. Small enough that a failed batch
/// is a cheap retry.
const BATCH: usize = 64;

/// A window of the log also ends with the entry with which the documents in it come to this much (ADR-323). It holds the
/// documents only that the events or the filter need.
const WINDOW_BYTES: usize = 4 << 20;

/// How long a delivery may take before it counts as failed.
const DELIVERY_TIMEOUT: Duration = Duration::from_secs(10);

/// How often a node looks for work.
const TICK: Duration = Duration::from_secs(2);

// The yield evaluator's bounds for this class derive from these two (ADR-213): a
// `Waiting` bound of 15 ticks and a `Remote` bound of one delivery's deadline plus
// grace. They are mirrored in `kimmy_cluster::yielding::tied`, and a change here
// that would loosen a bound there fails to compile.
const _: () = {
    assert!(TICK.as_millis() == kimmy_cluster::yielding::tied::DISPATCH_TICK.as_millis());
    assert!(
        DELIVERY_TIMEOUT.as_millis() == kimmy_cluster::yielding::tied::DELIVERY_TIMEOUT.as_millis()
    );
};

#[cfg(test)]
thread_local! {
    /// The entries and the bytes of documents of each window read for a subscription.
    static WINDOWS: std::cell::RefCell<Vec<(String, usize, usize)>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Backoff bounds for an endpoint that is failing.
const BACKOFF_MIN: Duration = Duration::from_secs(2);
const BACKOFF_MAX: Duration = Duration::from_secs(300);

/// Maximum number of rounds one subscription may drain within a single dispatcher tick.
///
/// Each round delivers up to `BATCH` (64) events or scans up to `BATCH * 4` (256)
/// oplog entries, so a single 2-second tick can drain up to 4,096 delivered events
/// or 16,384 skipped/filtered entries per subscription while bounding per-subscription
/// work so no single hot subscription can monopolise the dispatcher.
const DEFAULT_MAX_ROUNDS_PER_TICK: usize = 64;

/// Maximum consecutive quiet or filtered-out windows a single subscription may scan
/// and coalesce into one progress or coverage write within a single round of a tick.
///
/// Bounds per-subscription Phase 1 scan time while avoiding replicated progress writes
/// on every 256-row window during a long quiet or filtered drain burst.
const MAX_SKIP_WINDOWS_PER_ROUND: usize = 16;

/// Maximum wall-clock time a dispatcher tick spends starting follow-up drain rounds.
///
/// Kept strictly below [`TICK`] so the dispatcher returns to its `Waiting` phase and
/// `stall_point` on cadence and stays within ADR-213 yielding bounds.
const DEFAULT_TICK_DRAIN_BUDGET: Duration = Duration::from_millis(1_500);

const _: () = {
    assert!(DEFAULT_TICK_DRAIN_BUDGET.as_millis() < TICK.as_millis());
    assert!(DEFAULT_MAX_ROUNDS_PER_TICK >= 1);
    assert!(MAX_SKIP_WINDOWS_PER_ROUND >= 1);
};

/// What one node will spend on delivery.
///
/// Held together rather than passed as loose numbers so the dispatcher's
/// signature does not grow a parameter every time a bound is added.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    /// Deliveries in flight at once, across every subscription this node owns.
    pub max_concurrent_deliveries: usize,
    /// The largest request body a delivery may carry.
    pub max_payload_bytes: usize,
    /// How old a subscription's resume point may get before it is written
    /// forward even though nothing was delivered.
    ///
    /// Not a knob an operator sets — a cadence. See
    /// [`Limits::DEFAULT_PROGRESS_HEARTBEAT`] for why it exists at all.
    pub progress_heartbeat: Duration,
    /// How long this member's retention keeps the oplog (`storage.oplog_retention_secs`).
    pub oplog_retention: Duration,
    /// From the moment a quiet subscription's token comes due to the pass that sends it: one tick.
    pub dispatcher_pass: Duration,
    /// One failed delivery, its first backoff, and the pass that tries again.
    pub one_retry: Duration,
    /// How far ahead of this member's clock another member's may run (`storage.max_clock_skew_secs`).
    pub clock_difference: Duration,
    /// Maximum rounds a single subscription may drain within one dispatcher tick.
    ///
    /// Caps per-subscription work per tick so a deep backlog on one subscription
    /// cannot starve sibling subscriptions or monopolise the dispatcher.
    pub max_rounds_per_tick: usize,
    /// Maximum wall-clock time a single dispatcher tick spends starting follow-up
    /// drain rounds after its first round.
    pub tick_drain_budget: Duration,
}

impl Limits {
    /// Why the resume point has to move even when nothing is delivered.
    ///
    /// Retention collects by age. A subscription's resume point only advanced
    /// when something was delivered, so a webhook on a quiet collection — or on
    /// a busy one that goes quiet for a night — sat still while the horizon
    /// walked toward it, and was invalidated for "falling behind" events it had
    /// never been going to be sent. Every healthy webhook died one retention
    /// window after its last delivery.
    ///
    /// A minute, against a retention window measured in hours: frequent enough
    /// that the horizon never catches up, rare enough that an idle node writes
    /// once a minute per subscription rather than once per two-second tick.
    pub const DEFAULT_PROGRESS_HEARTBEAT: Duration = Duration::from_secs(60);

    /// The margin a quiet subscription's token is moved by ahead of retention: the heartbeat
    /// scan, a dispatcher pass, one retry and the allowed clock difference, and a second over.
    pub fn margin(&self) -> Duration {
        self.progress_heartbeat
            + self.dispatcher_pass
            + self.one_retry
            + self.clock_difference
            + Duration::from_secs(1)
    }

    /// A token's component older than this, at `now_ms`, is within the margin of retention:
    /// `now − oplog retention + margin`.
    pub fn moved_before(&self, now_ms: u64) -> Hlc {
        let retention = u64::try_from(self.oplog_retention.as_millis()).unwrap_or(u64::MAX);
        let margin = u64::try_from(self.margin().as_millis()).unwrap_or(u64::MAX);
        Hlc::new(now_ms.saturating_sub(retention).saturating_add(margin), 0)
    }

    /// **The configuration check:** where the margin is at least the oplog
    /// retention, a quiet subscription's token can be collected before an empty delivery moves it, and its receiver is told to read
    /// again. The node still starts; it says so once, in a log line and in its own topology entry
    /// (`webhookMarginWarning`). `None` where the retention is above the margin. The four terms, the margin and the
    /// retention, in seconds.
    pub fn margin_warning(&self) -> Option<Value> {
        let margin = self.margin();
        (margin >= self.oplog_retention).then(|| {
            json!({
                "progressHeartbeatSecs": self.progress_heartbeat.as_secs(),
                "dispatcherPassSecs": self.dispatcher_pass.as_secs(),
                "oneRetrySecs": self.one_retry.as_secs(),
                "clockDifferenceSecs": self.clock_difference.as_secs(),
                "marginSecs": margin.as_secs(),
                "oplogRetentionSecs": self.oplog_retention.as_secs(),
            })
        })
    }
}

impl Default for Limits {
    /// The same numbers as `webhooks` in the config file, so a test and a
    /// default-configured node behave alike.
    fn default() -> Self {
        Self {
            max_concurrent_deliveries: 8,
            max_payload_bytes: 1024 * 1024,
            progress_heartbeat: Self::DEFAULT_PROGRESS_HEARTBEAT,
            oplog_retention: Duration::from_secs(24 * 60 * 60),
            dispatcher_pass: TICK,
            one_retry: DELIVERY_TIMEOUT + BACKOFF_MIN.saturating_mul(2) + TICK,
            clock_difference: Duration::from_millis(kimmy_storage::DEFAULT_MAX_CLOCK_SKEW_MS),
            max_rounds_per_tick: DEFAULT_MAX_ROUNDS_PER_TICK,
            tick_drain_budget: DEFAULT_TICK_DRAIN_BUDGET,
        }
    }
}

/// What one dispatch pass did, for tests and for metrics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DispatchOutcome {
    pub delivered: usize,
    pub failed: usize,
    pub skipped_not_owner: usize,
    /// Subscriptions passed over because they are still backing off.
    pub skipped_backoff: usize,
    /// Deliveries a keeping receiver refused with `412`, naming the token it holds: not a failure of the endpoint, and
    /// no backoff. The member plans from what was named at its next pass.
    pub refused: usize,
    /// Change events written to a dead-letter collection after reaching `maxAttempts`.
    pub dead_lettered: usize,
    /// Change events dropped after reaching `maxAttempts` with no `deadLetterCollection`.
    pub dropped: usize,
}

/// Per-subscription failure state, held across passes.
///
/// **Per subscription, not per pass.** One endpoint that has stopped answering
/// must not slow deliveries to every other endpoint on the node — which is
/// exactly what a single shared backoff does, and what this replaces.
#[derive(Default)]
pub struct Backoff {
    failures: std::collections::HashMap<String, (u32, std::time::Instant)>,
    /// When this process last wrote a subscription's progress on the heartbeat.
    wrote: std::collections::HashMap<String, std::time::Instant>,
    /// When a keeping receiver last accepted an empty delivery of a subscription: at most one is sent a
    /// period, and the period is the margin. In memory: a restart may send one more, which is harmless.
    empty_accepted: std::collections::HashMap<String, std::time::Instant>,
    /// Last-seen `(url, max_attempts)` per subscription so `PATCH`ing either resets stale backoff
    /// and failure counts on whichever member delivers the subscription.
    seen_config: std::collections::HashMap<String, (String, Option<u32>)>,
    /// Bounded deduplication cache of emitted `(source, source_stamp, set)` keys per semantic
    /// subscription so multi-chunk documents spanning adjacent oplog windows emit at most once.
    semantic_emitted: std::collections::HashMap<String, BoundedSetCache>,
    /// Test seam: called right after a subscription's window has been scanned, so a
    /// test can land an entry at the one point where reading this node's position
    /// too late would cover an entry the scan never saw.
    #[cfg(test)]
    after_scan: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Test seam: called before a subscription's window is read (fault 18, plan 4.2), where a retention pass that
    /// committed after a horizon read first would go unseen.
    #[cfg(test)]
    before_scan: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Test seam (WH-34): called ONCE, just after a keeping subscription's window is read (`entries_for_delivery`), so
    /// a test can apply an entry and then a drop that the window never saw. Taken when it runs.
    #[cfg(test)]
    after_window: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Test seam (WH-28): called as a keeping subscription's pass begins, before its one read (`resume_verdict`),
    /// so a test can bring writes that arrive below the boundary that read takes and inside the vector it
    /// witnesses.
    #[cfg(test)]
    before_read: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Test seam (WH-27): called after an endpoint accepted a delivery and before the pass records it. `true` stops
    /// the member there, as a crash would: nothing of the delivery is recorded and the pass ends.
    #[cfg(test)]
    stop_after_accept: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    /// Test seam (WH-46 (c)): called just after a keeping subscription's one read (`resume_verdict`, in
    /// `start_from_token`), as its pass goes on to plan, so a test can bring an entry that arrives above the vector that
    /// read witnessed.
    #[cfg(test)]
    after_read: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Test seam (WH-50 (d)): called just after the cap of a subscription with no token is read (this member's
    /// witnessed vector), before its window, so a test can bring an entry that arrives above that read.
    #[cfg(test)]
    after_cap_read: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Test seam (WH-12): called just BEFORE a subscription with no token reads the cap (the witnessed vector), so a
    /// test can commit a whole page's grant where a read of the span's top taken ahead of the cap would miss what the
    /// grant raises. A keeping subscription has `before_read` for the same place.
    #[cfg(test)]
    before_cap_read: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl Backoff {
    /// Call `hook` after each window scan (tests only).
    #[cfg(test)]
    pub(crate) fn with_after_scan_hook(mut self, hook: impl Fn() + Send + Sync + 'static) -> Self {
        self.after_scan = Some(Arc::new(hook));
        self
    }

    /// Call `hook` before each window scan (tests only).
    #[cfg(test)]
    pub(crate) fn with_before_scan_hook(mut self, hook: impl Fn() + Send + Sync + 'static) -> Self {
        self.before_scan = Some(Arc::new(hook));
        self
    }

    /// Call `hook` ONCE, just after the next keeping subscription's window read (tests only).
    #[cfg(test)]
    pub(crate) fn with_after_window_hook(
        mut self,
        hook: impl Fn() + Send + Sync + 'static,
    ) -> Self {
        self.after_window = Some(Arc::new(hook));
        self
    }

    /// Call `hook` before each keeping subscription's one read (tests only).
    #[cfg(test)]
    pub(crate) fn with_before_read_hook(mut self, hook: impl Fn() + Send + Sync + 'static) -> Self {
        self.before_read = Some(Arc::new(hook));
        self
    }

    /// Ask `stop` after each accepted delivery, before it is recorded; `true` stops the member there (tests only).
    #[cfg(test)]
    pub(crate) fn with_stop_after_accept(
        mut self,
        stop: impl Fn() -> bool + Send + Sync + 'static,
    ) -> Self {
        self.stop_after_accept = Some(Arc::new(stop));
        self
    }

    /// Call `hook` just after each keeping subscription's one read, as its pass goes on to plan (tests only).
    #[cfg(test)]
    pub(crate) fn with_after_read_hook(mut self, hook: impl Fn() + Send + Sync + 'static) -> Self {
        self.after_read = Some(Arc::new(hook));
        self
    }

    /// Call `hook` just after each subscription's position is read before its window (tests only).
    #[cfg(test)]
    pub(crate) fn with_after_cap_read_hook(
        mut self,
        hook: impl Fn() + Send + Sync + 'static,
    ) -> Self {
        self.after_cap_read = Some(Arc::new(hook));
        self
    }

    /// Call `hook` just before each tokenless subscription's cap is read (tests only).
    #[cfg(test)]
    pub(crate) fn with_before_cap_read_hook(
        mut self,
        hook: impl Fn() + Send + Sync + 'static,
    ) -> Self {
        self.before_cap_read = Some(Arc::new(hook));
        self
    }

    /// Whether this subscription may be attempted now.
    fn ready(&self, subscription: &str) -> bool {
        match self.failures.get(subscription) {
            Some((_, next)) => std::time::Instant::now() >= *next,
            None => true,
        }
    }

    fn failed(&mut self, subscription: &str) {
        let entry =
            self.failures.entry(subscription.to_string()).or_insert((0, std::time::Instant::now()));
        entry.0 = entry.0.saturating_add(1);
        // Doubling, capped. Capped because an endpoint that comes back after an
        // hour should be noticed in minutes, not left waiting for a delay that
        // grew while it was down.
        let delay = BACKOFF_MIN.saturating_mul(1u32 << entry.0.min(8));
        entry.1 = std::time::Instant::now() + delay.min(BACKOFF_MAX);
    }

    fn succeeded(&mut self, subscription: &str) {
        self.failures.remove(subscription);
    }

    /// Forget subscriptions that no longer exist.
    ///
    /// Failure state is otherwise only cleared by a successful delivery, which
    /// a removed subscription can never have — so a subscription deleted while
    /// its endpoint was failing would leave its entry behind forever.
    fn prune(&mut self, live: &std::collections::HashSet<&str>) {
        self.failures.retain(|id, _| live.contains(id.as_str()));
        self.wrote.retain(|id, _| live.contains(id.as_str()));
        self.empty_accepted.retain(|id, _| live.contains(id.as_str()));
        self.seen_config.retain(|id, _| live.contains(id.as_str()));
        self.semantic_emitted.retain(|id, _| live.contains(id.as_str()));
    }

    /// Reset failure count and backoff delay when a subscription's `url` or `maxAttempts` changed
    /// (for example via `PATCH`). Returns `true` if a previously seen config changed.
    fn sync_config(&mut self, subscription: &str, url: &str, max_attempts: Option<u32>) -> bool {
        if let Some((prev_url, prev_max)) = self.seen_config.get_mut(subscription) {
            if prev_url.as_str() != url || *prev_max != max_attempts {
                *prev_url = url.to_string();
                *prev_max = max_attempts;
                self.failures.remove(subscription);
                return true;
            }
            false
        } else {
            self.seen_config.insert(subscription.to_string(), (url.to_string(), max_attempts));
            false
        }
    }

    fn semantic_cache(&self, subscription: &str) -> Option<&BoundedSetCache> {
        self.semantic_emitted.get(subscription)
    }

    fn note_semantic_emitted(&mut self, subscription: &str, keys: Vec<VectorSetKey>) {
        if keys.is_empty() {
            return;
        }
        let cache = self.semantic_emitted.entry(subscription.to_string()).or_default();
        for key in keys {
            cache.insert(key);
        }
    }

    /// Whether the heartbeat wrote this subscription's progress less than `window` ago.
    fn wrote_within(&self, subscription: &str, window: Duration) -> bool {
        self.wrote.get(subscription).is_some_and(|at| at.elapsed() < window)
    }

    /// The heartbeat has just written this subscription's progress.
    fn note_wrote(&mut self, subscription: &str) {
        self.wrote.insert(subscription.to_string(), std::time::Instant::now());
    }

    /// Whether a receiver of this subscription accepted an empty delivery less than `period` ago (the empty delivery's period).
    fn empty_within(&self, subscription: &str, period: Duration) -> bool {
        self.empty_accepted.get(subscription).is_some_and(|at| at.elapsed() < period)
    }

    /// A receiver of this subscription has just accepted an empty delivery.
    fn note_empty(&mut self, subscription: &str) {
        self.empty_accepted.insert(subscription.to_string(), std::time::Instant::now());
    }

    /// Consecutive failures recorded for a subscription.
    pub fn failure_count(&self, subscription: &str) -> u32 {
        self.failures.get(subscription).map(|(n, _)| *n).unwrap_or(0)
    }

    /// Mark a backed-off subscription ready for its next attempt now while keeping its failure count.
    pub fn expire_delay(&mut self, subscription: &str) {
        if let Some((_, next)) = self.failures.get_mut(subscription) {
            *next = std::time::Instant::now();
        }
    }
}

/// Read the union of every node's progress for a subscription: the maximum of
/// every record. The dispatcher does not plan from it: it plans from V1-W's
/// place ([`ProgressRecords::place`]), which takes another member's record only
/// lowered to what this member holds.
///
/// An error when the records could not all be read, the node's stop
/// included: a union of the ones that were would be lower than the truth, and
/// a subscription planned from it could be told to read again as fallen behind.
///
/// An entry of a record that cannot be read (a key that is not an origin, such
/// as the node-only form written before epochs, or a value that is not an HLC)
/// counts as nothing delivered, so the events it covered are sent again
/// (at-least-once, as before). It is reported with a `warn!` naming the
/// subscription, the record and the key, once per process for each
/// (subscription, key); later hits log at `debug`. No metric counts it.
///
/// A walk of every node's progress records ([`progress_records`]). The union is of every record, used or not, so which
/// rewinds a record has to name changes nothing here.
pub fn union_progress(
    state: &SharedState,
    subscription: &str,
) -> kimmy_storage::Result<VersionVector> {
    Ok(progress_records(state, subscription, None)?.union)
}

/// Every member's progress record of one subscription, as a pass plans from them (V1-W): this member's own, with the
/// stamp of the stored document, apart from the others.
///
/// **A record that does not name every rewind asked for is from before one of them.** What it says was delivered, and
/// what it says was told of a drop, is of a store that is gone: a write the rewind took away can come back from another
/// member at a stamp the record covers, and it would never be sent. So where some record names them all, only the records
/// that do are used. Where none does, all are used, the place is lowered to the cap, this member's own record's too, and
/// the receiver is owed an `invalidate` ([`Self::before_a_rewind`]). A record names them once its receiver has accepted an
/// `invalidate` since. What it costs to leave a record out is a repeat, until its member writes it again.
///
/// **One record has to name them all, and not several together.** Two members that were both rewound can each have told
/// the receiver of their own rewind alone. Nobody has then read under both.
#[derive(Debug, Default)]
struct ProgressRecords {
    /// This member's own record: its delivered vector, and the stamp of the stored document (`None`: it cannot be
    /// read). `None`: this member has no record of its own for the subscription.
    own: Option<(VersionVector, Option<Stamp>)>,
    /// Every other member's record's delivered vector.
    others: Vec<VersionVector>,
    /// **`told`** for a subscription with no token: the latest `endedThrough` of the records used, the registration's
    /// seed (the baseline) among them, merged by maximum as `delivered` is. `None`: no record says the receiver was
    /// told of a removal.
    ended_through: Option<Hlc>,
    /// What the records say a notice told a receiver with no token of the span ([`SpanTold`]): `heldTold` and `markTold`
    /// of every record, used or not, each merged by maximum as `delivered` is. Where no record names every rewind asked
    /// for, none of them is in it. Never `drop_again`: a record has no such mark.
    span: SpanTold,
    /// The maximum of every record, used or not: what [`union_progress`] answers, and what an `invalidate`'s id names.
    union: VersionVector,
    /// The rewinds a record has to name: this member's own, and those the documents of the same walk name
    /// ([`RewindDocuments`]). The receiver has to have been told of each.
    rewinds: Vec<Origin>,
    /// A rewind is asked for, and no record names every one that is.
    before_a_rewind: bool,
}

impl ProgressRecords {
    /// **V1-W's adopt test**: another member's record is adopted only where this member has no record of its own, or
    /// that record covers the stamp of this member's own record, at that stamp's origin. Two stamps are two members'
    /// clocks, so the test compares this member's own stamp with a figure at this member's own origin. Where it cannot
    /// tell (a stamp that cannot be read), it does not adopt: the cost is a repeat, never a loss.
    fn adopts(&self, other: &VersionVector) -> bool {
        match &self.own {
            None => true,
            Some((_, Some(stamp))) => other.get(stamp.origin()) >= stamp.hlc,
            Some((_, None)) => false,
        }
    }

    /// **V1-W:** where a pass with no token to plan from starts, under `cap`, the witnessed vector of its one read.
    /// This member's own record, raised by each record [`Self::adopts`] takes, lowered origin by origin to the cap.
    /// The own record is not lowered: every place this member writes is under a cap it read. Only one from before a
    /// rewind is, which took away what that cap stood for.
    fn place(&self, cap: &VersionVector) -> VersionVector {
        let mut place = match &self.own {
            Some((own, _)) if self.before_a_rewind => own.meet(cap),
            Some((own, _)) => own.clone(),
            None => VersionVector::new(),
        };
        for other in &self.others {
            if self.adopts(other) {
                place.merge(&other.meet(cap));
            }
        }
        place
    }
}

/// One progress record as [`progress_records`] reads it.
#[derive(Default)]
struct ProgressRecord {
    /// This member's own.
    own: bool,
    delivered: VersionVector,
    ended_through: Option<Hlc>,
    /// Its `markTold`, which names the rewinds its receiver was told of.
    marks: VersionVector,
}

/// Read every member's progress record of `subscription` (a walk: the dispatcher calls it inside the plan's
/// `blocking`, ADR-199), and the stamp of this member's own (one point read, `document_stamp`). An entry of a record
/// that cannot be read counts as nothing delivered, as [`union_progress`] says.
///
/// **The rewinds a record has to name** to be used beside one that does ([`ProgressRecords`]) are `own`, this store's own
/// rewind, and those the documents of the same walk name ([`RewindDocuments`]): read with the records they judge, so a
/// member that holds a record that names a rewind holds the rewind's document too. With none, every record is used.
fn progress_records(
    state: &SharedState,
    subscription: &str,
    own: Option<Origin>,
) -> kimmy_storage::Result<ProgressRecords> {
    let mut records = ProgressRecords::default();
    let meta = match state.engine.get_collection(WEBHOOKS_DB, PROGRESS_COLLECTION) {
        Ok(meta) => meta,
        // Created on first use: no progress recorded anywhere yet.
        Err(kimmy_storage::StorageError::Core(kimmy_core::Error::CollectionNotFound {
            ..
        })) => {
            records.rewinds = RewindDocuments::default().keys(state.engine.node_id(), own);
            records.before_a_rewind = !records.rewinds.is_empty();
            return Ok(records);
        }
        Err(e) => return Err(e),
    };
    let own_key = progress_record_id(state.engine.node_id(), subscription);
    let prefix = format!("{subscription}:");
    let mut read: Vec<ProgressRecord> = Vec::new();
    let mut documents = RewindDocuments::default();
    state.engine.for_each_doc(&meta, kimmy_storage::WalkScope::Background, |_id, document| {
        let Ok(record) = document.get_str("_id") else {
            return Ok(true);
        };
        documents.see(record);
        if record.starts_with(&prefix) {
            let mut one = ProgressRecord {
                own: record == own_key,
                ended_through: ended_through_of(&document),
                ..ProgressRecord::default()
            };
            if let Ok(vector) = document.get_document("delivered") {
                read_delivered(subscription, record, vector, &mut one.delivered);
            }
            if let Ok(held) = document.get_document(HELD_TOLD_FIELD) {
                read_delivered(subscription, record, held, &mut records.span.held);
            }
            if let Ok(marks) = document.get_document(MARK_TOLD_FIELD) {
                read_delivered(subscription, record, marks, &mut one.marks);
            }
            read.push(one);
        }
        Ok(true)
    })?;
    let rewinds = documents.keys(state.engine.node_id(), own);
    // With no rewind asked for, every record names them all.
    let knows = |record: &ProgressRecord| names_every(&record.marks, &rewinds);
    records.before_a_rewind = !rewinds.is_empty() && !read.iter().any(knows);
    let mut own_record = None;
    for record in read {
        records.union.merge(&record.delivered);
        records.span.marks.merge(&record.marks);
        if !records.before_a_rewind && !knows(&record) {
            continue;
        }
        records.ended_through = records.ended_through.max(record.ended_through);
        if record.own {
            own_record = Some(record.delivered);
        } else {
            records.others.push(record.delivered);
        }
    }
    // Several records can name between them what none of them names alone. Carried into one record, that would say that
    // the receiver was told of them all.
    if records.before_a_rewind {
        records.span.marks =
            records.span.marks.iter().filter(|(origin, _)| !rewinds.contains(origin)).collect();
    }
    if let Some(own) = own_record {
        let stamp =
            state.engine.document_stamp(&meta, &kimmy_core::DocId::String(own_key.clone()))?;
        records.own = Some((own, stamp));
    }
    records.rewinds = rewinds;
    Ok(records)
}

/// What is wrong with one entry of a progress record's `delivered` document.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProgressFault {
    /// The key is a bare node id, the form written before epochs.
    NodeOnlyKey,
    /// The key is not an origin and not a node id.
    MalformedKey,
    /// The value is not a binary.
    ValueNotBinary,
    /// The value is binary but not an encoded HLC.
    ValueWrongLength,
}

impl ProgressFault {
    fn describe(self) -> &'static str {
        match self {
            Self::NodeOnlyKey => "key is a node id with no epoch (the form written before epochs)",
            Self::MalformedKey => "key is not an origin (`<node uuid>/<36 hex epoch>`)",
            Self::ValueNotBinary => "value is not binary",
            Self::ValueWrongLength => "value is not a 10-byte HLC",
        }
    }
}

/// How many (subscription, key) pairs are remembered as already reported. A
/// bound, so a record full of invented keys cannot grow the set without end:
/// past it a fault is logged at `debug` only.
const REPORTED_FAULTS_MAX: usize = 1024;

/// Whether this fault has been reported at `warn` in this process.
///
/// `true` the first time a (subscription, key) pair is seen. The reader runs
/// every pass, so a bad entry would otherwise log on every pass.
fn first_report(subscription: &str, key: &str) -> bool {
    use std::collections::HashSet;
    use std::sync::OnceLock;
    static SEEN: OnceLock<parking_lot::Mutex<HashSet<(String, String)>>> = OnceLock::new();
    let mut seen = SEEN.get_or_init(Default::default).lock();
    seen.len() < REPORTED_FAULTS_MAX && seen.insert((subscription.to_string(), key.to_string()))
}

/// Report an entry of a progress record the reader cannot use.
///
/// The entry counts as nothing delivered, as it always has: the events it
/// would have covered are sent again (at-least-once). The report is the log
/// line, once per process for each (subscription, key); later hits are `debug`.
fn report_progress_fault(subscription: &str, record: &str, key: &str, fault: ProgressFault) {
    if first_report(subscription, key) {
        warn!(
            subscription,
            record,
            key,
            fault = fault.describe(),
            "a webhook progress entry cannot be read; it counts as nothing delivered, so the \
             events it covered are sent again"
        );
    } else {
        debug!(
            subscription,
            record,
            key,
            fault = fault.describe(),
            "webhook progress entry unreadable"
        );
    }
}

/// Merge one progress record's `delivered` document into `union`.
fn read_delivered(
    subscription: &str,
    record: &str,
    delivered: &Document,
    union: &mut VersionVector,
) {
    for (key, hlc) in delivered {
        let Ok(origin) = key.parse::<kimmy_core::Origin>() else {
            let fault = if key.parse::<NodeId>().is_ok() {
                ProgressFault::NodeOnlyKey
            } else {
                ProgressFault::MalformedKey
            };
            report_progress_fault(subscription, record, key, fault);
            continue;
        };
        // The HLC is stored as its own byte encoding rather than a
        // string: it has no `FromStr`, and its wall clock is a `u64`
        // that BSON cannot hold as an integer above `i64::MAX` — the
        // bug that once stopped half of all collections replicating.
        let bson::Bson::Binary(binary) = hlc else {
            report_progress_fault(subscription, record, key, ProgressFault::ValueNotBinary);
            continue;
        };
        let Ok(bytes) = <[u8; kimmy_core::HLC_ENCODED_LEN]>::try_from(binary.bytes.as_slice())
        else {
            report_progress_fault(subscription, record, key, ProgressFault::ValueWrongLength);
            continue;
        };
        let mut one = VersionVector::new();
        one.insert(origin, Hlc::from_bytes(bytes));
        union.merge(&one);
    }
}

/// Drop every node's progress record for a subscription that is gone.
///
/// Called when a subscription is removed. Without it `__webhook_progress`
/// accumulates one orphaned record per node that ever delivered the
/// subscription, and nothing ever reads or collects them again.
///
/// Best-effort: the subscription is already deleted by the time this runs, and
/// failing the removal over leftover bookkeeping would be the worse outcome.
pub fn forget_progress(state: &SharedState, subscription: &str) {
    let Ok(meta) = state.engine.get_collection(WEBHOOKS_DB, PROGRESS_COLLECTION) else {
        return;
    };
    let prefix = format!("{subscription}:");
    let registered_id = format!("{REGISTERED_ID_PREFIX}{subscription}");
    let semantic_inv_id = format!("{SEMANTIC_INVALIDATED_PREFIX}{subscription}");
    let mut stale = Vec::new();
    // The walk is subscriptions times members, and subscriptions are a
    // client's to add: off the async worker (ADR-199).
    let listed = kimmy_storage::blocking(|| {
        state.engine.for_each_doc(&meta, kimmy_storage::WalkScope::Request, |_id, document| {
            if let Ok(id) = document.get_str("_id")
                && (id.starts_with(&prefix) || id == registered_id || id == semantic_inv_id)
            {
                stale.push(id.to_string());
            }
            Ok(true)
        })
    });
    // What was listed is removed either way; the rest stays for no reader,
    // as a failed removal below does.
    if let Err(e) = listed {
        warn!(subscription, error = %e, "could not list all of a removed webhook's progress");
    }
    for id in stale {
        if let Err(e) = state.engine.delete(&meta, &kimmy_core::DocId::String(id.clone())) {
            warn!(subscription, record = %id, error = %e, "could not remove webhook progress");
        }
    }
}

/// The progress collection, created on first use.
///
/// `__` is reserved for internal objects, so this takes the sanctioned way
/// in, as the registry itself does. Creating it is the node's bookkeeping,
/// not a client request's effect, so a registration that creates it has not
/// yet committed anything of its own (ADR-192).
pub(crate) fn progress_collection(
    state: &SharedState,
) -> Result<kimmy_storage::CollectionMeta, kimmy_storage::StorageError> {
    match state.engine.get_collection(WEBHOOKS_DB, PROGRESS_COLLECTION) {
        Ok(meta) => Ok(meta),
        Err(_) => state.engine.create_system_collection(WEBHOOKS_DB, PROGRESS_COLLECTION),
    }
}

/// The progress collection where it exists, `None` where it does not (no progress recorded on this member yet). A
/// reader asks this one, and never creates the collection: [`progress_collection`] is for a writer.
pub(crate) fn progress_collection_if_any(
    state: &SharedState,
) -> kimmy_storage::Result<Option<kimmy_storage::CollectionMeta>> {
    match state.engine.get_collection(WEBHOOKS_DB, PROGRESS_COLLECTION) {
        Ok(meta) => Ok(Some(meta)),
        Err(kimmy_storage::StorageError::Core(kimmy_core::Error::CollectionNotFound {
            ..
        })) => Ok(None),
        Err(e) => Err(e),
    }
}

/// The progress record of `subscription` on this node, delivered up to
/// `progress`: its id, and the document.
pub(crate) fn progress_record(
    state: &SharedState,
    subscription: &str,
    progress: &VersionVector,
) -> (kimmy_core::DocId, Document) {
    progress_record_of(state.engine.node_id(), subscription, progress)
}

/// [`progress_record`] for a named node: the record `node` writes.
fn progress_record_of(
    node_id: NodeId,
    subscription: &str,
    progress: &VersionVector,
) -> (kimmy_core::DocId, Document) {
    let delivered = delivered_document(progress);
    let id = progress_record_id(node_id, subscription);
    let document = doc! { "_id": id.clone(), "delivered": delivered };
    (kimmy_core::DocId::String(id), document)
}

/// A vector as a progress record writes `delivered`: each origin's wire string, each value a generic `Binary` of
/// [`Hlc::to_bytes`], in the vector's own order (origins ascending).
fn delivered_document(vector: &VersionVector) -> Document {
    let mut delivered = Document::new();
    for (node, hlc) in vector.iter() {
        delivered.insert(node.to_string(), hlc_binary(hlc));
    }
    delivered
}

/// An `Hlc` as a progress record stores one: its own byte encoding, as a generic `Binary` (its wall clock is a `u64`,
/// which BSON cannot hold as an integer above `i64::MAX`).
fn hlc_binary(hlc: Hlc) -> bson::Binary {
    bson::Binary { subtype: bson::spec::BinarySubtype::Generic, bytes: hlc.to_bytes().to_vec() }
}

/// The field of a progress record with no token that holds `told`: the removal time T its receiver accepted the
/// `invalidate` of, stored as `delivered`'s values are. The registration's seed holds the baseline. A keeping
/// subscription's `told` is its token's, and its record holds none.
const ENDED_THROUGH_FIELD: &str = "endedThrough";

/// The `endedThrough` a progress record holds, `None` where it holds none or one that does not read (which counts as
/// nothing told: the cost is an `invalidate` sent again, never an entry left out).
fn ended_through_of(document: &Document) -> Option<Hlc> {
    let bson::Bson::Binary(binary) = document.get(ENDED_THROUGH_FIELD)? else {
        return None;
    };
    let bytes = <[u8; kimmy_core::HLC_ENCODED_LEN]>::try_from(binary.bytes.as_slice()).ok()?;
    Some(Hlc::from_bytes(bytes))
}

/// The registration's progress seed: `subscription`'s record on this node, delivered up to `delivered`, with the
/// baseline `endedThrough` where the registering member reads a complete removal T, and none where T is pending or
/// there is none.
pub(crate) fn progress_seed(
    state: &SharedState,
    subscription: &str,
    delivered: &VersionVector,
    ended_through: Option<Hlc>,
) -> (kimmy_core::DocId, Document) {
    let (id, mut seed) = progress_record(state, subscription, delivered);
    if let Some(ended) = ended_through {
        seed.insert(ENDED_THROUGH_FIELD, hlc_binary(ended));
    }
    (id, seed)
}

/// The prefix of the id of the document that holds a subscription's registration: `registered:<subscription>`.
const REGISTERED_ID_PREFIX: &str = "registered:";

/// The prefix of the id of the document recording which semantic config fingerprint a
/// `vectorConfigChanged` invalidate has already been delivered for.
const SEMANTIC_INVALIDATED_PREFIX: &str = "semantic-invalidated:";

pub(crate) fn semantic_invalidated_id(subscription: &str) -> kimmy_core::DocId {
    kimmy_core::DocId::String(format!("{SEMANTIC_INVALIDATED_PREFIX}{subscription}"))
}

fn semantic_invalidated_for(
    state: &SharedState,
    subscription: &str,
) -> kimmy_storage::Result<Option<u64>> {
    let Some(meta) = progress_collection_if_any(state)? else {
        return Ok(None);
    };
    let id = semantic_invalidated_id(subscription);
    // Of flushed state, as the subscription it is asked for is: the change of a subscription removes this with it.
    let Some(doc) = state.engine.flushed_document(&meta, &id)? else {
        return Ok(None);
    };
    Ok(doc.get_i64("fingerprint").ok().map(|bits| bits as u64))
}

fn clear_semantic_invalidated(
    state: &SharedState,
    subscription: &str,
) -> kimmy_storage::Result<()> {
    let Some(meta) = progress_collection_if_any(state)? else {
        return Ok(());
    };
    let id = semantic_invalidated_id(subscription);
    if state.engine.get(&meta, &id)?.is_some() {
        let _ = state.engine.delete(&meta, &id)?;
    }
    Ok(())
}

fn record_semantic_invalidated(
    state: &SharedState,
    subscription: &str,
    fingerprint: u64,
) -> Result<(), String> {
    let meta = progress_collection(state).map_err(|e| e.to_string())?;
    let id = semantic_invalidated_id(subscription);
    let doc_id_str = format!("{SEMANTIC_INVALIDATED_PREFIX}{subscription}");
    let doc = doc! { "_id": doc_id_str, "fingerprint": fingerprint as i64 };
    state.engine.replace(&meta, &id, doc, true).map(|_| ()).map_err(|e| e.to_string())
}

/// **The registration, as a document of its own**: the version vector the registering member read when it registered
/// `subscription`, written in the same commit as the seed and never replaced. The seed is the registrar's progress record,
/// which its next delivery replaces, so no other member could tell what was there when the subscription began. A write lost to a
/// swap that a member observed at or below this vector, at its own origin, was known to the registrar before the subscription
/// was: it is not sent.
pub(crate) fn registered_record(
    subscription: &str,
    registered: &VersionVector,
) -> (kimmy_core::DocId, Document) {
    let id = format!("{REGISTERED_ID_PREFIX}{subscription}");
    let document = doc! { "_id": id.clone(), "delivered": delivered_document(registered) };
    (kimmy_core::DocId::String(id), document)
}

/// What `subscription` was registered at ([`registered_record`]): empty where this member holds no such document (a
/// subscription registered by a build that wrote none, or one the member has not been sent yet), which floors nothing.
fn registered_of(state: &SharedState, subscription: &str) -> kimmy_storage::Result<VersionVector> {
    let mut registered = VersionVector::new();
    let Some(meta) = progress_collection_if_any(state)? else {
        return Ok(registered);
    };
    let (id, _) = registered_record(subscription, &VersionVector::new());
    if let Some(document) = state.engine.get(&meta, &id)?
        && let Ok(vector) = document.get_document("delivered")
    {
        read_delivered(
            subscription,
            document.get_str("_id").unwrap_or_default(),
            vector,
            &mut registered,
        );
    }
    Ok(registered)
}

/// The id of the progress record `node` writes for `subscription`.
fn progress_record_id(node_id: NodeId, subscription: &str) -> String {
    format!("{subscription}:{node_id}")
}

/// The fields of a progress record with no token that hold what a notice told of the span ([`SpanTold`]): `heldTold`,
/// the highest write held as state that an accepted `invalidate` told of at each origin, and `markTold`, the time of each
/// member's own mark that one told of. Both are stored as `delivered`'s values are. The registration's seed holds
/// neither: a new subscription is owed the span. A keeping subscription's are its token's, and its record holds none.
const HELD_TOLD_FIELD: &str = "heldTold";
const MARK_TOLD_FIELD: &str = "markTold";

/// **Leave the other members the document that says that this store was rewound**: `rewind:<origin>`, the origin this
/// store got from its last rewind, in the progress collection, where every member reads it.
///
/// It writes only where this store has a rewind, the progress collection is there, and the document is not: one document
/// for each rewind, never replaced, with no field but its id. **It never creates the collection;** a later call writes
/// the document once a registration has. The node's start calls it before a peer is served, because a member can stop
/// before its first pass. Each pass calls it before its loop over the subscriptions, because after a restore to a time
/// before the first webhook the collection comes later, and no start follows.
///
/// It writes as a client's write does, so the collection's validator, or a full disk, refuses it as it would refuse one.
/// The error is returned and not logged here: the caller logs it, once.
pub fn write_the_rewind(state: &SharedState) -> kimmy_storage::Result<()> {
    let Some(key) = state.engine.rewind_origin()? else {
        return Ok(());
    };
    crate::durable_cursors::write_the_rewind_origin(state, key)?;
    let Some(meta) = progress_collection_if_any(state)? else {
        return Ok(());
    };
    let id = rewind_id(key);
    if state.engine.get(&meta, &kimmy_core::DocId::String(id.clone()))?.is_some() {
        return Ok(());
    }
    state.engine.insert(&meta, doc! { "_id": id }).map(|_| ())
}

/// Record what this node has delivered, and `told`: the record is replaced whole, so EVERY write carries
/// `endedThrough`, the heartbeat's among them. It only ever holds a removal's time T: what the records already told, or
/// a T whose `invalidate` the receiver has just accepted. **It carries `heldTold` and `markTold` the same way**: what
/// the records already told of the span, or what an `invalidate` the receiver has just accepted told. A writer that
/// left them out would have the span told again.
fn record_progress(
    state: &SharedState,
    subscription: &str,
    progress: &VersionVector,
    ended_through: Option<Hlc>,
    span: &SpanTold,
) -> Result<(), String> {
    let meta = progress_collection(state).map_err(|e| e.to_string())?;
    let (id, mut document) = progress_seed(state, subscription, progress, ended_through);
    insert_span(&mut document, span);
    state.engine.replace(&meta, &id, document, true).map(|_| ()).map_err(|e| e.to_string())
}

/// Write what `span` holds into a progress record's `document`: nothing for a part that is empty.
fn insert_span(document: &mut Document, span: &SpanTold) {
    if !span.held.is_empty() {
        document.insert(HELD_TOLD_FIELD, delivered_document(&span.held));
    }
    if !span.marks.is_empty() {
        document.insert(MARK_TOLD_FIELD, delivered_document(&span.marks));
    }
}

// --- N2: a receiver that keeps a token -------------------------------------------------------------------------------
//
// A webhook is a change stream whose client is the receiver. A subscription registered with `receiverToken: true` sends
// every delivery FROM the token it believes the receiver holds and TO the token the delivery leads to, both in the
// signed body. The receiver applies a delivery only where `from` is the token it holds, stores `to`, and answers 2xx
// with `X-Kimmy-Token: <to>`; otherwise it applies nothing and answers `412` naming the token it holds, or `none`.
//
// For a keeping receiver the TOKEN decides what it is sent: the member plans from the token's delivered vector,
// lowered to what it holds (V1), and the progress records keep only what each member heard the receiver hold. A
// subscription with no token is delivered as before.

/// The header a keeping receiver answers with: the token it now holds, or [`HOLDS_NONE`].
const TOKEN_HEADER: &str = "x-kimmy-token";

/// What a receiver that holds no token names: no issued token is that short.
const HOLDS_NONE: &str = "none";

/// The first byte of a keeping receiver's token, ahead of the subscription's digest.
const TOKEN_TAG: u8 = b'W';

/// The bytes of the subscription's digest a token carries (the token holds the subscription).
const TOKEN_DIGEST_LEN: usize = 8;

/// The reason a receiver is told to read again because this member cannot continue from its token (E3).
const EVENTS_NOT_RETAINED: &str = "EventsNotRetained";

fn subscription_digest(subscription: &str) -> [u8; TOKEN_DIGEST_LEN] {
    use sha2::{Digest, Sha256};
    let full = Sha256::digest(subscription.as_bytes());
    let mut out = [0u8; TOKEN_DIGEST_LEN];
    out.copy_from_slice(&full[..TOKEN_DIGEST_LEN]);
    out
}

/// A keeping receiver's token on the wire: base64url over a tag, the subscription's digest and an issued resume
/// token, which carries the issuing member, the delivered vector, H and the chain's `lowest`.
fn encode_token(subscription: &str, token: &ResumeToken) -> String {
    use base64::Engine as _;
    let b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let inner = b64.decode(token.encode()).expect("a resume token's own encoding decodes");
    let mut raw = Vec::with_capacity(1 + TOKEN_DIGEST_LEN + inner.len());
    raw.push(TOKEN_TAG);
    raw.extend_from_slice(&subscription_digest(subscription));
    raw.extend_from_slice(&inner);
    b64.encode(raw)
}

/// [`encode_token`]'s inverse. `None` for a token that does not decode, is not an issued token, or is another
/// subscription's (a failed delivery, never a silent reset). Its sizes are bounded at decode as a stream token's
/// are.
fn decode_token(subscription: &str, text: &str) -> Option<ResumeToken> {
    use base64::Engine as _;
    let b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let raw = b64.decode(text).ok()?;
    let (head, inner) = raw.split_at_checked(1 + TOKEN_DIGEST_LEN)?;
    if head[0] != TOKEN_TAG || head[1..] != subscription_digest(subscription) {
        return None;
    }
    ResumeToken::decode_client(&b64.encode(inner)).ok()
}

/// What a member believes a keeping receiver holds, as a progress record keeps it.
#[derive(Clone, Debug, Default)]
struct Belief {
    /// The token the receiver is believed to hold, sent as `from`. Empty: it holds none.
    holds: String,
    /// The token the member plans from: the latest the receiver accepted or named. Empty: none yet.
    place: String,
    /// When the member that wrote the record heard it, on that member's clock.
    heard_ms: i64,
}

/// Record what this member heard a keeping receiver hold, with the delivered vector of the token it plans from, and
/// the arrival boundary in force (N2-D). **Every write of the record carries the boundary:** the record is replaced
/// whole, so a write that left it out would lose it.
fn record_keeping(
    state: &SharedState,
    subscription: &str,
    belief: &Belief,
    delivered: &VersionVector,
    boundary: Option<u64>,
) -> Result<(), String> {
    record_keeping_with(state, subscription, belief, delivered, boundary, None, None)
}

/// [`record_keeping`], with the coverage of a quiet pass: `coverage` is the token the pass planned
/// from and the vector it scanned from that token. Like every write of the record, it carries the boundary.
///
/// `ended_through` is what a record written before any token was accepted still holds, and the replacement keeps: the
/// removal time told (`endedThrough`, the registration's baseline). A record that replaced it without it would have the
/// receiver told of a removal that came before it was registered. A first delivery has been told nothing of the span, so
/// none is kept.
fn record_keeping_with(
    state: &SharedState,
    subscription: &str,
    belief: &Belief,
    delivered: &VersionVector,
    boundary: Option<u64>,
    coverage: Option<(&str, &VersionVector)>,
    ended_through: Option<Hlc>,
) -> Result<(), String> {
    let meta = progress_collection(state).map_err(|e| e.to_string())?;
    let (id, mut document) = progress_record(state, subscription, delivered);
    if let Some(ended) = ended_through {
        document.insert(ENDED_THROUGH_FIELD, hlc_binary(ended));
    }
    document.insert("holds", belief.holds.clone());
    document.insert("place", belief.place.clone());
    document.insert("heardMs", belief.heard_ms);
    if let Some(boundary) = boundary {
        document.insert(BOUNDARY_FIELD, i64::try_from(boundary).unwrap_or(i64::MAX));
    }
    if let Some((token, through)) = coverage {
        // `through` is written as `delivered` is.
        let (_, scanned) = progress_record(state, subscription, through);
        let through = scanned.get_document("delivered").cloned().unwrap_or_default();
        document.insert(COVERAGE_FIELD, doc! { "of": token_digest(token), "through": through });
    }
    state.engine.replace(&meta, &id, document, true).map(|_| ()).map_err(|e| e.to_string())
}

/// The field of a keeping subscription's progress record that holds the arrival boundary (N2-D).
const BOUNDARY_FIELD: &str = "boundary";

/// The field of a keeping subscription's progress record that holds a quiet pass's coverage:
/// `{ of, through }`, the digest of the token the pass planned from and the vector it scanned (written as `delivered`
/// is). What one member scanned from a token and found nothing in to send, the next member planning from that token
/// need not scan again: it plans from the join.
const COVERAGE_FIELD: &str = "coverage";

/// A token's digest as a coverage names it: the first 8 bytes of the SHA-256 of the token as the receiver
/// holds it, in lower-case hex.
fn token_digest(token: &str) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(token.as_bytes())[..8].iter().map(|b| format!("{b:02x}")).collect()
}

/// The coverage of `token`: the join of what EVERY member's record of `subscription` covers of it, each
/// record whose coverage's `of` is the token's digest. Empty where none does. An entry that cannot be read counts as
/// covering nothing, as [`read_delivered`] says.
fn read_coverage(
    state: &SharedState,
    subscription: &str,
    token: &str,
) -> kimmy_storage::Result<VersionVector> {
    let mut coverage = VersionVector::new();
    let Some(meta) = progress_collection_if_any(state)? else {
        return Ok(coverage);
    };
    let digest = token_digest(token);
    let prefix = format!("{subscription}:");
    state.engine.for_each_doc(&meta, kimmy_storage::WalkScope::Background, |_id, document| {
        if let Ok(record) = document.get_str("_id")
            && record.starts_with(&prefix)
            && let Ok(covered) = document.get_document(COVERAGE_FIELD)
            && covered.get_str("of").is_ok_and(|of| of == digest)
            && let Ok(through) = covered.get_document("through")
        {
            read_delivered(subscription, record, through, &mut coverage);
        }
        Ok(true)
    })?;
    Ok(coverage)
}

/// The coverage of `token` THIS member's own record of `subscription` holds, `None` where it holds none of it.
fn own_coverage_of(
    state: &SharedState,
    subscription: &str,
    token: &str,
) -> kimmy_storage::Result<Option<VersionVector>> {
    let Some(meta) = progress_collection_if_any(state)? else {
        return Ok(None);
    };
    let (id, _) = progress_record(state, subscription, &VersionVector::new());
    let digest = token_digest(token);
    Ok(state.engine.get(&meta, &id)?.and_then(|document| {
        let covered = document.get_document(COVERAGE_FIELD).ok()?;
        if covered.get_str("of").ok()? != digest {
            return None;
        }
        let mut through = VersionVector::new();
        let record = document.get_str("_id").unwrap_or_default().to_string();
        read_delivered(subscription, &record, covered.get_document("through").ok()?, &mut through);
        Some(through)
    }))
}

/// Whether this member's coverage of `token` is due to be written: its own record was last written `heartbeat` or
/// more before `now_ms`, by its stamp; no own record counts as due. Where this pass `rewrote` the record for
/// N2-D (in [`start_from_token`], on every pass from another member's token), the stamp is this pass's and says
/// nothing: coverage is due there where the record holds none of `token` (the rewrite carries one of the same token).
///
/// **A window that stopped short of the cap** (`reached_cap` false) is stale whatever the member last wrote:
/// its coverage is due that pass, so a long run of entries that are not the
/// subscription's is walked a window a pass, not a window a heartbeat. Only a window that reached the cap waits.
fn coverage_due(
    state: &SharedState,
    subscription: &str,
    token: &str,
    now_ms: u64,
    heartbeat: Duration,
    rewrote: bool,
    reached_cap: bool,
) -> kimmy_storage::Result<bool> {
    if !reached_cap {
        return Ok(true);
    }
    if rewrote {
        return Ok(own_coverage_of(state, subscription, token)?.is_none());
    }
    let Some(meta) = progress_collection_if_any(state)? else {
        return Ok(true);
    };
    let (id, _) = progress_record(state, subscription, &VersionVector::new());
    let heartbeat = u64::try_from(heartbeat.as_millis()).unwrap_or(u64::MAX);
    Ok(match state.engine.document_stamp(&meta, &id)? {
        None => true,
        Some(stamp) => now_ms.saturating_sub(stamp.hlc.wall_ms) >= heartbeat,
    })
}

/// The arrival boundary THIS member's own progress record holds for `subscription` (N2-D), `None` where it holds none.
/// Only the member's own record: the boundary is a position in this member's arrival order, and another member's
/// record names one in its own.
fn read_boundary(state: &SharedState, subscription: &str) -> kimmy_storage::Result<Option<u64>> {
    let Some(meta) = progress_collection_if_any(state)? else {
        return Ok(None);
    };
    let (id, _) = progress_record(state, subscription, &VersionVector::new());
    Ok(state
        .engine
        .get(&meta, &id)?
        .and_then(|document| document.get_i64(BOUNDARY_FIELD).ok())
        .and_then(|boundary| u64::try_from(boundary).ok()))
}

/// The belief to plan from: of every member's record of `subscription`, the one heard latest. `None` where no
/// record holds one: the first delivery, from nothing. A wrong choice costs one refused request, never a wrong
/// send: N2 is the guard.
///
/// **And the rewinds the receiver has to have been told of**, read in the same walk: `own`, this store's own rewind, and
/// those the progress collection's documents name ([`RewindDocuments`]). So the dispatcher walks the collection no more
/// often than it did.
fn read_belief(
    state: &SharedState,
    subscription: &str,
    own: Option<Origin>,
) -> kimmy_storage::Result<(Option<Belief>, Vec<Origin>)> {
    let mut documents = RewindDocuments::default();
    let meta = match state.engine.get_collection(WEBHOOKS_DB, PROGRESS_COLLECTION) {
        Ok(meta) => meta,
        Err(kimmy_storage::StorageError::Core(kimmy_core::Error::CollectionNotFound {
            ..
        })) => return Ok((None, documents.keys(state.engine.node_id(), own))),
        Err(e) => return Err(e),
    };
    let prefix = format!("{subscription}:");
    let mut latest: Option<Belief> = None;
    state.engine.for_each_doc(&meta, kimmy_storage::WalkScope::Background, |_id, document| {
        let Ok(id) = document.get_str("_id") else {
            return Ok(true);
        };
        documents.see(id);
        if id.starts_with(&prefix)
            && let (Ok(holds), Ok(place), Ok(heard_ms)) =
                (document.get_str("holds"), document.get_str("place"), document.get_i64("heardMs"))
            && latest.as_ref().is_none_or(|known| heard_ms > known.heard_ms)
        {
            latest = Some(Belief { holds: holds.to_string(), place: place.to_string(), heard_ms });
        }
        Ok(true)
    })?;
    Ok((latest, documents.keys(state.engine.node_id(), own)))
}

/// What one keeping subscription waits for (N1's wait): the nodes whose writes this member lacks, and since when.
#[derive(Clone, Debug)]
pub struct Wait {
    nodes: Vec<NodeId>,
    since_ms: u64,
}

fn named(nodes: &[NodeId]) -> String {
    nodes.iter().map(ToString::to_string).collect::<Vec<_>>().join(",")
}

/// N1's wait begins, or goes on: one `INFO` line as it begins, naming the subscription and the nodes.
fn begin_wait(state: &SharedState, subscription: &str, nodes: Vec<NodeId>) {
    let mut waits = state.webhook_waits.lock();
    match waits.get_mut(subscription) {
        Some(wait) => wait.nodes = nodes,
        None => {
            info!(
                subscription,
                waiting_on = %named(&nodes),
                "a webhook waits: this member lacks writes its receiver was shown, and sends nothing until it holds them"
            );
            waits.insert(
                subscription.to_string(),
                Wait { nodes, since_ms: kimmy_storage::physical_now_ms() },
            );
        }
    }
}

/// N1's wait ends, where it stood: one `INFO` line, naming the subscription and the nodes it waited for.
fn end_wait(state: &SharedState, subscription: &str) {
    let ended = state.webhook_waits.lock().remove(subscription);
    if let Some(wait) = ended {
        info!(
            subscription,
            waited_on = %named(&wait.nodes),
            waited_ms = kimmy_storage::physical_now_ms().saturating_sub(wait.since_ms),
            "a webhook's wait has ended: this member holds what its receiver was shown"
        );
    }
}

/// The subscription `id`'s `waitingOn` status: each node this member waits for, since when (its clock, ms), and
/// whether the member list holds it. Empty where it waits for nothing.
pub(crate) fn waiting_on(state: &SharedState, id: &Value) -> Value {
    let Some(id) = id.as_str() else { return json!([]) };
    let members = state.members().map(kimmy_cluster::Members::node_ids);
    let waits = state.webhook_waits.lock();
    let Some(wait) = waits.get(id) else { return json!([]) };
    Value::Array(
        wait.nodes
            .iter()
            .map(|node| {
                json!({
                    "node": node.to_string(),
                    "since": wait.since_ms,
                    "listed": members.as_ref().is_some_and(|m| m.contains(node)),
                })
            })
            .collect(),
    )
}

/// A subscription whose receiver this member cannot reach now: it waits under backoff and stays active, and its
/// status says why.
#[derive(Clone, Debug)]
pub struct Unreachable {
    /// This member's clock (ms) at the first failed delivery of the run.
    since_ms: u64,
    /// The last answer: the failure as the delivery saw it (no answer, a status, a `412` naming no token).
    last_answer: String,
    /// What the delivery it could not make carries, as this member planned it: the change events in its envelope (the
    /// plan's `events`; an `invalidate` is not one), never an estimate of the backlog; and the reason of the read-again
    /// it owes, if it carries one, alone or ahead of its events.
    events: usize,
    read_again: Option<String>,
}

/// A delivery of `plan` failed with `answer`: the subscription's `unreachable` status begins, or goes on.
fn note_unreachable(state: &SharedState, plan: &Planned, answer: &str) {
    // A read-again leads its envelope, alone or ahead of the change events (`assemble`'s `first`); no change
    // event is an `invalidate`. A drop's `invalidate` is not a read-again: it is the removal told, and `readAgain`
    // names only the two read-again reasons.
    let read_again = serde_json::from_str::<Value>(&plan.delivery.body)
        .ok()
        .and_then(|body| body["events"].as_array().cloned())
        .and_then(|events| match events.first() {
            Some(first) if first["operationType"] == "invalidate" => first["reason"]
                .as_str()
                .filter(|reason| {
                    *reason == EVENTS_NOT_RETAINED
                        || *reason == kimmy_storage::InvalidateReason::StateApplied.as_str()
                })
                .map(str::to_string),
            _ => None,
        });
    let mut unreachable = state.webhook_unreachable.lock();
    let since_ms = unreachable
        .get(&plan.job.id)
        .map_or_else(kimmy_storage::physical_now_ms, |known| known.since_ms);
    unreachable.insert(
        plan.job.id.clone(),
        Unreachable { since_ms, last_answer: answer.to_string(), events: plan.events, read_again },
    );
}

/// The subscription `id`'s `unreachable` status, `{ since, lastAnswer, owes }`, while its receiver cannot be reached;
/// `None` where it can.
pub(crate) fn unreachable_of(state: &SharedState, id: &Value) -> Option<Value> {
    let id = id.as_str()?;
    let unreachable = state.webhook_unreachable.lock();
    let known = unreachable.get(id)?;
    Some(json!({
        "since": known.since_ms,
        "lastAnswer": known.last_answer,
        "owes": { "events": known.events, "readAgain": known.read_again },
    }))
}

/// A drop's `invalidate` held by hold (a): a change of the dropped life, at or below T, that this member holds only
/// above its cap (as a page left it), waited for so that `told` does not filter it for good. The hold ends when a pull
/// brings the cover, or retention takes the change.
#[derive(Clone, Debug)]
pub struct DropHold {
    /// This member's clock (ms) when the hold was first seen.
    since_ms: u64,
    /// The change the `invalidate` waits for.
    entry: Stamp,
}

/// Says what hold (a) holds the subscription `id`'s drop `invalidate` for, as this pass found it: `entry`, since the first
/// pass that found it held, whatever change it waits for now; or nothing (`None`), which ends the status.
fn note_drop_hold(state: &SharedState, id: &str, now_ms: u64, entry: Option<Stamp>) {
    let mut holds = state.webhook_drop_holds.lock();
    let Some(entry) = entry else {
        holds.remove(id);
        return;
    };
    let since_ms = holds.get(id).map_or(now_ms, |known| known.since_ms);
    holds.insert(id.to_owned(), DropHold { since_ms, entry });
}

/// The subscription `id`'s `dropNoticeHeld` status, `{ since, entry }` (`entry` the held change's `eventId`), while
/// hold (a) holds its drop's `invalidate`; `None` where it does not.
pub(crate) fn drop_notice_held_of(state: &SharedState, id: &Value) -> Option<Value> {
    let id = id.as_str()?;
    let holds = state.webhook_drop_holds.lock();
    let known = holds.get(id)?;
    Some(json!({ "since": known.since_ms, "entry": stamp_event_id(&known.entry) }))
}

/// **The place that `EventsNotRetained` to a receiver with no token stands for,** kept from the pass that first planned the
/// event until a delivery is accepted and recorded.
///
/// The receiver may act on the first send and its answer be lost, and a receiver that has acted on an id may drop it when
/// it arrives again. So no send with that id may cover more than the first one did: each retry hashes THIS place into its
/// id (`point_of_union`), and the acceptance of any of them moves the record to this place and no further. What landed
/// since is above the record, so it is sent, or, where retention took it, told by a next event with an id of its own.
///
/// It is not changed because retention removed more: with a new place at each retry, a receiver that answers too late
/// would be told to read again by every one of them. However old it is, a retry loses nothing by it. It ends where the
/// delivery is recorded (the next event needs an id of its own), where the stored union has moved, where this member does
/// not own the subscription, where the subscription is gone, and with the process.
#[derive(Clone, Debug)]
pub struct ReadAgainPlace {
    /// The stored union the event was planned from, which its id names too.
    union: VersionVector,
    /// The cap of the pass that first planned the event.
    place: VersionVector,
}

/// The place this pass's `EventsNotRetained` to a receiver with no token stands for ([`ReadAgainPlace`]): the kept one,
/// while the stored union is the one it was kept with; else `cap`, this pass's, which is kept from now on.
fn read_again_place(
    state: &SharedState,
    subscription: &str,
    union: &VersionVector,
    cap: VersionVector,
) -> VersionVector {
    let mut places = state.webhook_read_again_places.lock();
    if let Some(kept) = places.get(subscription).filter(|kept| kept.union == *union) {
        return kept.place.clone();
    }
    let kept = ReadAgainPlace { union: union.clone(), place: cap.clone() };
    places.insert(subscription.to_owned(), kept);
    cap
}

/// Where a keeping subscription's pass starts: the token it believes the receiver holds.
struct FromToken {
    /// What the records say the receiver holds; default (holds none, no place) where none says.
    belief: Belief,
    /// The token planned from, decoded; `None` for the first delivery.
    place: Option<ResumeToken>,
    /// The token's delivered vector, as it stands; for the first delivery, V1-W's place under the cap (the
    /// records). The pass plans from it lowered to the cap ([`Self::cap`]).
    delivered: VersionVector,
    /// **The cap**: the witnessed vector of the pass's one read (`resume_verdict`'s; for the first delivery, the
    /// read of it the records are lowered to). Nothing above it is planned, and the pass's place is never raised
    /// above it.
    cap: VersionVector,
    /// The token's H, which every event sent joins.
    h: VersionVector,
    /// The token's chain's `lowest`.
    lowest: Option<Hlc>,
    /// The arrival boundary in force for this pass (N2-D): entries that arrived below it are judged. `None`: none.
    boundary: Option<u64>,
    /// What quiet passes scanned from the token planned from: the join of every member's coverage
    /// of it ([`read_coverage`]). For the first delivery, which has no token, only what this member's own record covers
    /// of nothing ([`own_coverage_of`]): a shared coverage of nothing would let one member's scan cover another's
    /// observation of a write lost to a swap, which no member is ever sent. The pass plans from the token's delivered
    /// vector joined with it, lowered to the cap.
    coverage: VersionVector,
    /// **What the place covers of this member's own writes by another member's account**, for a subscription that lists
    /// `outReplaced`: at each of this node's origins, where the token's delivered vector joined with the coverage (under the
    /// cap) is above what this member itself delivered of it ([`Self::told_here`]). Empty for any other. A document entry at or
    /// below it was delivered, by the member that issued the token or scanned, and is not owed again. A write lost to a swap
    /// ([`OpKind::OutReplaced`]) is this member's own observation, which no other member is ever sent: a vector that passes it
    /// says nothing of whether it was told, so it is not covered by this.
    covered_elsewhere: VersionVector,
    /// What this member itself delivered at the origins of [`Self::covered_elsewhere`]: the delivered vector of a token it
    /// issued, joined with the coverage its own record holds of the token. The pass plans from it there, so its read starts
    /// below the observations the others' place passes and its own place never claims one it did not send; absent where it
    /// delivered nothing, which a window reads from the origin's epoch.
    told_here: VersionVector,
    /// This pass rewrote this member's own record for N2-D (a token another member issued): its stamp is this pass's,
    /// and says nothing of when coverage was last written.
    rewrote_record: bool,
    /// **`told`**: the removal time the receiver was told of. On a token, the token's `endedThrough`, and the records
    /// decide nothing. For the first delivery, the records' (the registration's seed), as a pass with no token reads
    /// it: its first `to` carries it. `None`: nothing told.
    told: Option<Hlc>,
    /// **The floor, as T's judgement**: the verdict refused the token `BelowTheFloor`. Only drops set a floor, so for
    /// a keeping webhook that refusal is not a read-again: the pass plans from the token, and [`owes_the_drop`] reads
    /// this with the token's own `lowest` and T.
    below_the_floor: bool,
    /// The stored union of every member's progress record ([`ProgressRecords::union`]), read for the first delivery
    /// only: a read-again there takes its `B` from it, as a pass with no token does. Empty on a token.
    union: VersionVector,
    /// **The arrival position of the pass's one read**, the same read as [`Self::cap`]: where the fresh arrival boundary
    /// of every read-again is taken ([`take_boundary`]).
    position: u64,
    /// What the receiver was told of the span: the token's `heldTold`, mark times told and "tell the drop again". Empty
    /// for the first delivery: a new subscription is owed the span.
    span: SpanTold,
    /// **The rewinds the receiver has to have been told of**: this store's own and those the progress collection's
    /// documents name, read in the walk this start made ([`read_belief`]; for the first delivery,
    /// [`progress_records`]). Every `invalidate` of the pass tells each ([`pays_of`]).
    rewinds: Vec<Origin>,
}

impl FromToken {
    /// The place the pass plans from: the token's delivered vector joined with the coverage, under the cap, and at the origins
    /// the others' account passes ([`Self::covered_elsewhere`]) only what this member itself delivered there.
    fn planned_place(&self) -> VersionVector {
        let mut place = self.delivered.clone();
        place.merge(&self.coverage);
        self.lowered(place.meet(&self.cap))
    }

    /// `place` with, at the origins the others' account passes ([`Self::covered_elsewhere`]), only what this member itself
    /// delivered there.
    fn lowered(&self, place: VersionVector) -> VersionVector {
        if self.covered_elsewhere.is_empty() {
            return place;
        }
        let mut lowered = VersionVector::new();
        for (origin, hlc) in place.iter() {
            if !self.covered_elsewhere.names(origin) {
                lowered.insert(origin, hlc);
            } else if self.told_here.names(origin) {
                lowered.insert(origin, self.told_here.get(origin).min(hlc));
            }
        }
        lowered
    }

    /// The receiver holds none, and this member knows a place: it is owed one read-again with `from` empty, ahead of
    /// what is sent from the place.
    fn lost(&self) -> bool {
        self.belief.holds.is_empty() && self.place.is_some()
    }
}

/// How a keeping subscription's pass begins.
enum KeepingStart {
    /// N1's wait: this member does not hold the token's H, and sends nothing (E4).
    Waits,
    /// The token is refused here: the receiver is told to read again. The nodes are those whose writes this member lacks
    /// and does not wait for, because the token does not know of a rewind.
    Refused(ResumeRefusal, FromToken, Vec<NodeId>),
    /// Plan from the token.
    Plan(FromToken),
}

/// Whether `operations` names the operation that tells a write lost to a swap.
fn lists_out_replaced(operations: &[String]) -> bool {
    operations.iter().any(|o| o == crate::out_replaced_event::OUT_REPLACED)
}

/// **A write lost to a swap is told by the member that observed it, and only its own place says it was.** The observation is
/// stamped at this member's own origin among its ordinary writes, and no member is ever sent another's. So a vector another member
/// issued, or scanned, can pass its stamp without anyone having told it: the old owner of a subscription delivers a later write
/// of this member's, and its delivered vector then stands above an observation it never held. A pass that takes the subscription
/// over from that place would never send it.
///
/// Where the place at this node's origins is above what this member itself delivered of it, `from` keeps both: what the place
/// covers (`covered_elsewhere`, which still spares the document entries it delivered, so the receiver's copy is not sent again) and
/// what this member delivered (`told_here`, which the pass plans from at those origins). `own_token` says the token is this
/// member's own: what it delivered is its vector there, and the coverage of the others joins nothing. For any other token this
/// member has told nothing of it but what its own record covers, and the read starts at the origin's epoch. Both are floored at what the
/// subscription was registered at ([`registered_record`]): an observation at or below it was held by the registrar before there was a
/// subscription to tell it to.
fn keep_own_observations_owed(
    state: &SharedState,
    job: &Job,
    from: &mut FromToken,
    own_token: bool,
) -> kimmy_storage::Result<()> {
    let node = state.engine.node_id();
    let mut told = VersionVector::new();
    if own_token {
        told.merge(&from.delivered);
    }
    if let Some(own) = own_coverage_of(state, &job.id, &from.belief.place)? {
        told.merge(&own);
    }
    // What the registrar had seen when the subscription began is no observation of this member's to send.
    told.merge(&registered_of(state, &job.id)?);
    let mut place = from.delivered.clone();
    place.merge(&from.coverage);
    let place = place.meet(&from.cap);
    for (origin, hlc) in place.iter() {
        if origin.node == node && told.get(origin) < hlc {
            from.covered_elsewhere.insert(origin, hlc);
            if told.names(origin) {
                from.told_here.insert(origin, told.get(origin));
            }
        }
    }
    Ok(())
}

/// [`keep_own_observations_owed`] for a pass with no token: `place` is V1-W's, this member's own record raised by the records it
/// adopted, and `own` is what this member's own record says it delivered (`None`: it has none). Where `place` stands above `own`
/// at one of this node's origins, the adopted record passes writes of this member's that it never told, and an observation of a
/// write lost to a swap among them: no member is ever sent another's. Returns the place lowered there to what this member itself
/// delivered, or `registered` holds if that is more (absent where neither names the origin, which a window reads from the epoch), and
/// what `place` covers there, by another's account.
fn told_here_at_own_origins(
    node: NodeId,
    place: VersionVector,
    own: Option<&VersionVector>,
    registered: &VersionVector,
) -> (VersionVector, VersionVector) {
    let mut lowered = VersionVector::new();
    let mut elsewhere = VersionVector::new();
    for (origin, hlc) in place.iter() {
        let told = own.map_or(Hlc::ZERO, |own| own.get(origin)).max(registered.get(origin));
        if origin.node != node || told >= hlc {
            lowered.insert(origin, hlc);
            continue;
        }
        elsewhere.insert(origin, hlc);
        if own.is_some_and(|own| own.names(origin)) || registered.names(origin) {
            lowered.insert(origin, told);
        }
    }
    (lowered, elsewhere)
}

/// The start of a keeping subscription's pass: the belief and the boundary this member's record holds, then
/// [`kimmy_storage::Engine::resume_verdict`] on the token the belief names (the one read, the refusals, N1), with N1's
/// wait answered first (E4).
///
/// **N2-D**: a pass that plans from a token another member issued takes the arrival boundary from the verdict's one read
/// (`position`: no second read) and records it in this member's OWN progress record BEFORE it sends; the record write
/// failing, nothing is sent. Every other pass judges by the boundary its record holds, read here: the boundary stays
/// until the member next plans from another member's token. It is held in the record and not in memory, because a batch
/// cut short leaves older entries for a later pass, which plans from this member's own token, perhaps after a restart. A
/// member restarted while its belief still names another member's token (it stopped after the receiver accepted, before
/// its record was written) takes a fresh boundary again, b2 at or above the b1 it took before: what arrived between the
/// two is judged too, which is resume-safe, since every entry below b2 is one this member held before it sent from that
/// token. A token "another member issued" is one of another ORIGIN (node and epoch), as `resume_verdict`'s refusals
/// judge it: this node's own token from an earlier epoch (before a restore or a rewind minted the present one) is
/// another member's, and the pass takes a fresh boundary rather than trust a record the restore or rewind may have taken
/// back.
///
/// `removal` is this member's own removal of the collection, and `own` this store's own rewind. The rewinds the receiver
/// has to have been told of are it and those the progress collection's documents name ([`FromToken::rewinds`]): where
/// the token does not name them all, it is not waited for ([`kimmy_storage::Engine::resume_verdict`]), and what it was
/// told of a drop starts again ([`told_since_a_rewind`]). A first delivery has no token, so it knows of none.
fn start_from_token(
    state: &SharedState,
    job: &Job,
    verdict_collection: kimmy_core::CollectionId,
    removal: &kimmy_storage::RemovalTime,
    own: Option<Origin>,
) -> kimmy_storage::Result<KeepingStart> {
    let (belief, rewinds) = read_belief(state, &job.id, own)?;
    let belief = belief.unwrap_or_default();
    let recorded = read_boundary(state, &job.id)?;
    let place = match belief.place.as_str() {
        "" => None,
        text => match decode_token(&job.id, text) {
            Some(token) => Some(token),
            None => {
                if first_report(&job.id, "place") {
                    warn!(
                        subscription = %job.id,
                        "a webhook progress record names a token this member cannot read; it plans as from nothing, and \
                         the receiver's answer corrects it"
                    );
                }
                None
            }
        },
    };
    let Some(token) = place else {
        end_wait(state, &job.id);
        // The first delivery starts as a tokenless pass does: V1-W's place, under the cap this read takes. With no
        // record of its own, this member adopts another's, lowered; from its first accepted send the token rules.
        let records = progress_records(state, &job.id, own)?;
        // The position and the cap are ONE read: a read-again of the first delivery takes its boundary from the same
        // position as it takes its cap.
        let (position, cap) = state.engine.position_and_witnessed()?;
        let delivered = records.place(&cap);
        // **How far this member itself looked from nothing:** the coverage of the empty token, read from its OWN record
        // only, never `read_coverage`. No other member writes it, so none adopts it, and no member's scan can cover another
        // member's observation of a write lost to a swap here.
        let coverage = own_coverage_of(state, &job.id, &belief.place)?.unwrap_or_default();
        return Ok(KeepingStart::Plan(FromToken {
            belief,
            place: None,
            delivered,
            cap,
            h: VersionVector::new(),
            lowest: None,
            boundary: recorded,
            coverage,
            covered_elsewhere: VersionVector::new(),
            told_here: VersionVector::new(),
            rewrote_record: false,
            told: told_since_a_rewind(records.ended_through, removal, records.rewinds.is_empty()),
            below_the_floor: false,
            union: records.union,
            position,
            span: SpanTold::default(),
            rewinds: records.rewinds,
        }));
    };
    let verdict = state.engine.resume_verdict(verdict_collection, &token, &rewinds)?;
    if !verdict.behind.is_empty() {
        begin_wait(state, &job.id, verdict.behind);
        return Ok(KeepingStart::Waits);
    }
    end_wait(state, &job.id);
    let issued = token.issued.clone().expect("a decoded keeping token is an issued token");
    let belief_place = belief.place.clone();
    let another_members = issued.by != state.engine.origin();
    let mut from = FromToken {
        belief,
        place: Some(token),
        delivered: issued.delivered,
        cap: verdict.witnessed,
        h: issued.h.unwrap_or_default(),
        lowest: issued.lowest,
        boundary: recorded,
        coverage: read_coverage(state, &job.id, &belief_place)?,
        covered_elsewhere: VersionVector::new(),
        told_here: VersionVector::new(),
        rewrote_record: false,
        told: told_since_a_rewind(
            issued.ended_through,
            removal,
            names_every(&issued.mark_told, &rewinds),
        ),
        below_the_floor: false,
        union: VersionVector::new(),
        position: verdict.position,
        span: SpanTold {
            held: issued.held_told,
            marks: issued.mark_told,
            drop_again: issued.drop_again,
        },
        rewinds,
    };
    if lists_out_replaced(&job.operations) {
        keep_own_observations_owed(state, job, &mut from, !another_members)?;
    }
    // **The floor is not a refusal here**: ADR-278's floor refusal is the stream's, and stays so in `resume_verdict`.
    // Here, in the webhook's own reading of it, it is REPLACED by T's judgement, and never sends an `EventsNotRetained`:
    // only drops set a floor. The pass plans from the token, and its owed test ([`owes_the_drop`]) reads the refusal with
    // the token's own `lowest` and T, never `told`: where `lowest` is at or below T the drop's order is owed whatever
    // `told` says; a token refused by its stamp alone is planned from as any token is. `Rewound` and `Collected` are
    // refused as before; a span held as state is not a refusal here, it is told by a notice ([`SpanDue`]).
    let refused = match verdict.refused {
        Some(ResumeRefusal::BelowTheFloor) => {
            from.below_the_floor = true;
            None
        }
        refused => refused,
    };
    Ok(match refused {
        Some(refused) => KeepingStart::Refused(refused, from, verdict.not_waited_for),
        None => {
            if another_members {
                take_boundary(state, job, &mut from)?;
            }
            KeepingStart::Plan(from)
        }
    })
}

/// **The fresh arrival boundary, taken in ONE place:** the position of the pass's one read
/// ([`FromToken::position`]), recorded in this member's OWN progress record BEFORE anything is sent; the record write
/// failing, nothing is sent. Every site that sends a read-again calls it, after the subscription's backoff check: the
/// pass over a token another member issued ([`start_from_token`]), the refused token's, the lost receiver's, E3's, the
/// drop's and the notice's. After a read-again the receiver holds what a read of this member showed, so an entry that
/// arrived before the read, and is sent after it, is passed over where this member already holds a newer version of its
/// document ([`kimmy_storage::Engine::shown_for_delivery`]).
///
/// The record is replaced whole: a coverage of this same token, which this member scanned, is kept, and any other goes.
/// A later boundary replaces an earlier one, and only judges more.
///
/// **It returns at once where this pass has already taken it:** the pass's one read gives one position, so a takeover that
/// then sends a read-again would write the same record a second time in the same pass, and each write replicates. The
/// check is here, in the one function, and not at its callers.
fn take_boundary(
    state: &SharedState,
    job: &Job,
    from: &mut FromToken,
) -> kimmy_storage::Result<()> {
    if from.rewrote_record && from.boundary == Some(from.position) {
        return Ok(());
    }
    from.boundary = Some(from.position);
    let kept = own_coverage_of(state, &job.id, &from.belief.place)?;
    record_keeping_with(
        state,
        &job.id,
        &from.belief,
        &from.delivered,
        from.boundary,
        kept.as_ref().map(|through| (from.belief.place.as_str(), through)),
        from.place.is_none().then_some(from.told).flatten(),
    )
    .map_err(kimmy_storage::StorageError::Transaction)?;
    from.rewrote_record = true;
    Ok(())
}

/// A keeping token issued by this member, at `stamp`, for `delivered`, with H, the chain's `lowest`, and
/// `endedThrough`: the removal time its receiver was told of, carried into EVERY token issued, a read-again's and an
/// empty delivery's among them, so a token never forgets what was told. It carries what was told of the span (`span`)
/// the same way.
#[allow(clippy::too_many_arguments)]
fn keeping_token(
    state: &SharedState,
    job: &Job,
    stamp: Stamp,
    delivered: VersionVector,
    h: VersionVector,
    lowest: Option<Hlc>,
    ended_through: Option<Hlc>,
    span: &SpanTold,
) -> String {
    let token = ResumeToken::issued(stamp, state.engine.origin(), delivered)
        .in_chain(None, lowest)
        .in_h(Some(h))
        .in_ended_through(ended_through)
        .in_span_told(span.held.clone(), span.marks.clone(), span.drop_again);
    encode_token(&job.id, &token)
}

/// The highest stamp `vector` names, `None` where it names none: what [`stamp_for`] stamps a token with, and where the
/// `B` of an `invalidate` is read from ([`top_hlc`], [`read_again_b`]).
fn top_of(vector: &VersionVector) -> Option<Stamp> {
    vector
        .iter()
        .max_by_key(|(_, hlc)| *hlc)
        .map(|(origin, hlc)| Stamp::new(hlc, origin.node, origin.epoch))
}

/// The stamp a keeping token names where no event gives one: the top of what it covers, else the place's own.
fn stamp_for(state: &SharedState, from: &FromToken, delivered: &VersionVector) -> Stamp {
    top_of(delivered).or_else(|| from.place.as_ref().map(ResumeToken::to_stamp)).unwrap_or_else(
        || {
            let origin = state.engine.origin();
            Stamp::new(Hlc::ZERO, origin.node, origin.epoch)
        },
    )
}

/// **The stamp of the token a read-again or a drop's `invalidate` leads to**: the top of the pass's cap, as
/// [`stamp_for`] gives it for the cap, which is the stamp of the read-again the event replaces, kept. A drop's
/// `invalidate` takes it, and so does every read-again, alone ([`read_again`]) or leading a frame
/// ([`keeping_delivery`]), wherever its place falls short of the cap. It is not raised where it is at or below T: the
/// told token is not before T because its `endedThrough` is T and its chain has no `lowest`, and the floor may still
/// refuse it by its stamp, which the owed test does not act on ([`owes_the_drop`]). The cap's top, not the place's: the
/// receiver reads again under the cap, so a rewind that discards what that read showed discards the stamp, and the
/// token is refused `Rewound`. It lasts only until the next delivery the receiver accepts: an ordinary delivery's token
/// is stamped at its own last event.
fn told_stamp(state: &SharedState, from: &FromToken) -> Stamp {
    stamp_for(state, from, &from.cap)
}

/// **Whether the drop's `invalidate` is owed this pass**: only where T is complete here (a pending removal owes nothing
/// yet, and the pass plans as it would without it), and then
/// - **by `told`:** T is above the removal time the receiver was told of;
/// - **by the floor, for a keeping receiver:** its token was refused `BelowTheFloor` and the token's own chain `lowest`
///   (not the stamp it falls back to) is at or below T: the chain delivered something of the life T ended, so the
///   drop's order is owed whatever `told` says. A token refused by its stamp alone owes nothing by the floor: what that
///   says of a webhook's token, `endedThrough` already says, through `told`.
/// - **by the mark, for a keeping receiver:** its token says "tell the drop again" ([`SpanTold::drop_again`]) and T is
///   at or above `told`: a read-again was built by a member whose own removal was not yet through `told`, and this one
///   has it complete, so the receiver is told the drop once more. The event's token no longer has the mark.
fn owes_the_drop(
    removal: &kimmy_storage::RemovalTime,
    told: Option<Hlc>,
    keeping: Option<&FromToken>,
) -> Option<Hlc> {
    let &kimmy_storage::RemovalTime::Complete(t) = removal else { return None };
    let by_the_floor = keeping
        .is_some_and(|from| from.below_the_floor && from.lowest.is_some_and(|lowest| lowest <= t));
    let by_the_mark =
        keeping.is_some_and(|from| from.span.drop_again) && told.is_none_or(|told| told <= t);
    (by_the_floor || by_the_mark || told.is_none_or(|told| told < t)).then_some(t)
}

/// Whether this member's own removal of the collection is not yet through `told`, the removal time its receiver was told
/// of: it holds none, holds one still pending, or holds an earlier one. A read-again built then marks its token "tell
/// the drop again" ([`SpanTold::drop_again`]). `false` where nothing was told of a removal.
fn behind_a_told_drop(removal: &kimmy_storage::RemovalTime, told: Option<Hlc>) -> bool {
    told.is_some_and(
        |told| !matches!(removal, kimmy_storage::RemovalTime::Complete(t) if *t >= told),
    )
}

// --- A rewind --------------------------------------------------------------------------------------------------------
//
// After a point-in-time rewind a receiver's copy can hold what the rewind took away, and no change says so. So every
// receiver is told once to read again, at every rewind that succeeded. The rewind is named by the origin that the store got
// from it, which an `invalidate` adds to the mark times it tells (`markTold`, [`SpanTold::marks`]): a receiver whose token
// or record names it has read since.

// **The rewind travels**. A member that joins later, or was away, has to tell the receiver of a rewind it did not take.
// So a rewound store leaves a document in the progress collection, which replicates as a record does: `rewind:<origin>`,
// one for each rewind, never replaced ([`write_the_rewind`]). Whoever holds a record that names a rewind holds its
// document: by entries the document is stamped below every record that names it, and by pages `rewind:` comes before
// `wh_`.

/// The prefix of the id of a rewind's document. No subscription's id starts so: a subscription's is `wh_` and a UUID,
/// and its records' ids start with it.
const REWIND_ID_PREFIX: &str = "rewind:";

/// The id of the document of the rewind that gave a store the origin `key`.
fn rewind_id(key: Origin) -> String {
    format!("{REWIND_ID_PREFIX}{key}")
}

/// The rewinds the documents of one walk of the progress collection name, of each node the newest epoch (ADR-274: the
/// newest epoch of a node wins). One document for each rewind, so no write replaces another, and the times the
/// documents were written do not count.
#[derive(Debug, Default)]
struct RewindDocuments(std::collections::BTreeMap<NodeId, Epoch>);

impl RewindDocuments {
    /// One document of the walk, by its id: kept where it is a rewind's. An id that is not one, or whose origin cannot
    /// be read, is passed over.
    fn see(&mut self, id: &str) {
        let Some(key) =
            id.strip_prefix(REWIND_ID_PREFIX).and_then(|key| key.parse::<Origin>().ok())
        else {
            return;
        };
        let newest = self.0.entry(key.node).or_insert(key.epoch);
        if key.epoch > *newest {
            *newest = key.epoch;
        }
    }

    /// **The rewinds a receiver has to have been told of:** `own`, this store's own from its META, which always counts,
    /// and of every OTHER node the newest epoch the documents name. A document of this member's own node is not read: a
    /// store knows its own rewind better than a copy of a document does.
    fn keys(self, me: NodeId, own: Option<Origin>) -> Vec<Origin> {
        let mut keys: Vec<Origin> = self
            .0
            .into_iter()
            .filter(|(node, _)| *node != me)
            .map(|(node, epoch)| Origin::new(node, epoch))
            .collect();
        keys.extend(own);
        keys.sort();
        keys
    }
}

/// Whether the mark times told, `marks`, name every one of `rewinds`. No times are compared: an origin is there only
/// because its receiver accepted an `invalidate` that named it.
fn names_every(marks: &VersionVector, rewinds: &[Origin]) -> bool {
    rewinds.iter().all(|rewind| marks.names(*rewind))
}

/// **`told` starts again after a rewind.** What the receiver was told of a drop can name a drop that the rewound store
/// never had, and everything at or below it would never be sent. So where the receiver does not know of a rewind
/// (`knows` is `false`), it is the lower of what was told and this member's own removal, and nothing where this member has
/// none. A drop that comes back later is above it, and is told again.
///
/// **A removal that is still under way counts as told only where what was told is below it.** The receiver is about to
/// read, and it can read what is still to be removed. So a drop that came back, and whose removal is not complete yet, is
/// told again when it is.
///
/// Asked wherever `told` is first set, ahead of every way out of the pass: a read-again carries `told` into the token or
/// the record that also names the rewind, and from then on the receiver knows of it.
fn told_since_a_rewind(
    told: Option<Hlc>,
    removal: &kimmy_storage::RemovalTime,
    knows: bool,
) -> Option<Hlc> {
    if knows {
        return told;
    }
    let removed = removal.at();
    match removal {
        kimmy_storage::RemovalTime::Pending(_) => told.filter(|told| Some(*told) < removed),
        // `None` is the lowest of the two, which is "nothing was told".
        kimmy_storage::RemovalTime::Nothing | kimmy_storage::RemovalTime::Complete(_) => {
            told.min(removed)
        }
    }
}

/// `marks` as a token can hold them, at most [`MAX_TOKEN_ORIGINS`]: above that the oldest times go, and never `member`'s
/// own or one of `rewinds`. A token left to cut them itself keeps the lowest origins, which can leave a rewind out: the
/// receiver would then be told of it at every pass. An entry that goes costs one more notice from its member.
fn marks_for_a_token(marks: VersionVector, member: Origin, rewinds: &[Origin]) -> VersionVector {
    let over = marks.len().saturating_sub(MAX_TOKEN_ORIGINS);
    if over == 0 {
        return marks;
    }
    let mut oldest: Vec<(Hlc, Origin)> = marks
        .iter()
        .filter(|(origin, _)| *origin != member && !rewinds.contains(origin))
        .map(|(origin, time)| (time, origin))
        .collect();
    oldest.sort_unstable();
    oldest.truncate(over);
    let gone: BTreeSet<Origin> = oldest.into_iter().map(|(_, origin)| origin).collect();
    marks.iter().filter(|(origin, _)| !gone.contains(origin)).collect()
}

// --- The span: state this member holds with no change of its own -----------------------------------------------------
//
// A write can reach this member as state only: a snapshot page's document, a delete a page carried, a write its own
// witnessed vector claimed and lacked (`state_held`, and the collection's mark). The changes that made it are not here
// to send, so the receiver is told once, by an `invalidate` with the reason `StateApplied` (the notice), to read again.
// The notice goes in front of the pass's batch, for either kind of receiver, and its `to` goes as far as the pass
// looked. A receiver is told again only when more arrives.

/// **What a receiver was told of the span.** A keeping receiver's is in its token and a receiver with no token's in the
/// progress records; every token and every record written carries it, so what was told is never forgotten.
#[derive(Clone, Debug, Default)]
struct SpanTold {
    /// Per origin, the highest write held as state that an accepted `invalidate` told of.
    held: VersionVector,
    /// Per member, the time of its own mark of the collection that an accepted `invalidate` told of. A member's times
    /// are its own clock's, so each is compared only with the same member's. A rewind the receiver was told of is here
    /// too, under its origin, at the start of that origin's epoch.
    marks: VersionVector,
    /// The token says the drop is to be told again ([`owes_the_drop`]). Only a keeping receiver's token carries it.
    drop_again: bool,
}

/// **What a pass owes a receiver of the span:** the part of what the pass read that the receiver stands short of and was
/// not told.
#[derive(Debug, Default)]
struct SpanDue {
    /// Per origin, the writes held as state above both the place the receiver stands at and what it was told.
    tops: VersionVector,
    /// This member's mark time of the collection, where it is above the one told for this member, with the member.
    mark: Option<(Origin, Hlc)>,
    /// The rewinds the receiver was not told of.
    rewinds: Vec<Origin>,
}

impl SpanDue {
    /// Nothing is owed.
    fn is_empty(&self) -> bool {
        self.tops.is_empty() && self.mark.is_none() && self.rewinds.is_empty()
    }

    /// **`B` of an `invalidate` that pays this:** the owed top, else the time of the mark that is owed, else the latest
    /// start of an epoch that an untold rewind gave.
    fn b(&self) -> Option<Hlc> {
        top_of(&self.tops)
            .map(|top| top.hlc)
            .or(self.mark.map(|(_, time)| time))
            .or_else(|| self.rewinds.iter().map(|rewind| rewind.epoch.start_hlc()).max())
    }
}

/// What the `invalidate`s of one pass pay of the span: what is owed ([`SpanDue`], which they name in their ids), and what
/// the receiver will have been told once it accepts one (`told`), which is what the pass READ, never what a later read
/// finds: a write that lands in between is owed by the next pass.
struct Pays {
    due: SpanDue,
    told: SpanTold,
}

/// **Read the span, AFTER the pass's cap, and judge what is owed.** `standing` is the place the pass plans from: the
/// token's delivered vector joined with what quiet passes covered of it and lowered to the cap, or for a receiver with no
/// token the place planned from, joined with what the others' account passes at this member's own origins (not the place
/// lowered there); `was` is what it was told. A top is owed where it is above both; a mark time where it
/// is above the one told for this member.
///
/// `behind_a_drop` is [`behind_a_told_drop`] for a keeping receiver and `false` for one with no token. It is ASSIGNED,
/// not added to what `was` says: the token built from what this reads carries "tell the drop again" as this member's
/// own removal stands now, so a member that has finished its removal never passes the mark on.
///
/// Read after the cap, so a state applied after the cap's read is told by this pass or the next and never skipped: it is
/// above the cap, and a place never passes the cap.
///
/// **Every `invalidate` tells every one of `rewinds`,** whatever it is sent for and whether or not the collection has a
/// row or a mark. One that `was` does not name is owed, and is told by the pass's `invalidate` or by a notice. Its time is
/// the start of its epoch, which is above every mark this member held at the rewind and below every later one. So a mark
/// from before the rewind is paid with it, and a later one is not.
fn pays_of(
    state: &SharedState,
    job: &Job,
    standing: &VersionVector,
    was: &SpanTold,
    behind_a_drop: bool,
    rewinds: &[Origin],
) -> kimmy_storage::Result<Pays> {
    let (tops, mark) = state.engine.webhook_state_owed(&job.database, &job.collection)?;
    let member = state.engine.origin();
    let mut due = SpanDue::default();
    for (origin, top) in tops.iter() {
        if top > standing.get(origin) && top > was.held.get(origin) {
            due.tops.insert(origin, top);
        }
    }
    let mut told = was.clone();
    told.held.merge(&tops);
    if let Some(time) = mark {
        if time > was.marks.get(member) {
            due.mark = Some((member, time));
        }
        let mut read = VersionVector::new();
        read.insert(member, time);
        told.marks.merge(&read);
    }
    due.rewinds = rewinds.iter().copied().filter(|rewind| !was.marks.names(*rewind)).collect();
    told.marks.merge(&rewinds.iter().map(|rewind| (*rewind, rewind.epoch.start_hlc())).collect());
    told.marks = marks_for_a_token(told.marks, member, rewinds);
    told.drop_again = behind_a_drop;
    Ok(Pays { due, told })
}

/// **The `eventId` of an `invalidate`**: `invalidate-<collection id, 16 hex>-<B>-<point>`, `B` an `Hlc` written as
/// its `Display` (`{wall}.{counter}`, the text of every event's `clusterTime`), and `<point>` what the delivery
/// continues from ([`point_of_from`], [`point_of_union`]). A retry of the same send repeats it; a delivery accepted
/// in between changes it.
fn invalidate_id(job: &Job, b: Hlc, point: &str) -> String {
    format!("invalidate-{:016x}-{b}-{point}", job.collection_id)
}

/// `<point>` for a keeping receiver: the first 16 hex characters of the SHA-256 of the `from` token as it is sent in
/// the body (empty for a first delivery, or a receiver that holds none). A token's digest as a coverage names it.
fn point_of_from(from: &str) -> String {
    token_digest(from)
}

/// `<point>` for a receiver with no token: the first 16 hex characters of the SHA-256 of the stored union's BSON bytes,
/// the vector written as a progress record writes `delivered` ([`delivered_document`]). **An `invalidate` that pays a top
/// or a mark time hashes what it pays after the union** (`pays`: the owed tops, this member's mark time with the member,
/// and the rewinds it tells of): two events of one union that tell different things have two ids, so a receiver that
/// drops an id it has acted on never drops one that tells it more.
///
/// **`EventsNotRetained` hashes its place last** (`place`, [`ReadAgainPlace`]): its record moves over changes that were
/// never sent, so its id says how far. The place alone, without what is paid. `None` for the span's notice and the drop's
/// event, whose records pass over nothing the receiver is still to be sent.
fn point_of_union(union: &VersionVector, pays: &SpanDue, place: Option<&VersionVector>) -> String {
    use sha2::{Digest, Sha256};
    // A document of binaries under string keys always encodes; an empty `<point>` would only be a weaker id.
    let mut bytes = bson::serialize_to_vec(&delivered_document(union)).unwrap_or_default();
    if !pays.is_empty() {
        let mut paid = doc! { "held": delivered_document(&pays.tops) };
        if let Some((member, time)) = pays.mark {
            paid.insert("mark", doc! { "member": member.to_string(), "time": hlc_binary(time) });
        }
        if !pays.rewinds.is_empty() {
            let rewinds: Vec<String> = pays.rewinds.iter().map(Origin::to_string).collect();
            paid.insert("rewinds", rewinds);
        }
        bytes.extend(bson::serialize_to_vec(&paid).unwrap_or_default());
    }
    if let Some(place) = place {
        let place = doc! { "place": delivered_document(place) };
        bytes.extend(bson::serialize_to_vec(&place).unwrap_or_default());
    }
    Sha256::digest(&bytes)[..8].iter().map(|b| format!("{b:02x}")).collect()
}

/// The `Hlc` of the highest stamp `vector` names, else [`Hlc::ZERO`].
fn top_hlc(vector: &VersionVector) -> Hlc {
    top_of(vector).map_or(Hlc::ZERO, |top| top.hlc)
}

/// **`B` of a keeping read-again**, never this member's cap or progress: on a token, from the TOKEN the receiver
/// presented, which every member decodes the same (the `Hlc` of the top of its delivered vector, else of its own
/// stamp); on a first delivery, which plans as a pass with no token does, from the stored union; else [`Hlc::ZERO`].
fn read_again_b(from: &FromToken) -> Hlc {
    match &from.place {
        Some(token) => top_of(&from.delivered).map_or(token.hlc, |top| top.hlc),
        None => top_hlc(&from.union),
    }
}

/// An `invalidate` event: the receiver reads the collection again, replaces its copy, and applies later events on
/// top, whatever the `reason` (which only says why). `clusterTime` is `b` in the id's own text, and the id is
/// [`invalidate_id`]'s.
fn invalidate_event(job: &Job, reason: &str, b: Hlc, point: &str) -> Value {
    json!({
        "eventId": invalidate_id(job, b, point),
        "operationType": "invalidate",
        "reason": reason,
        "clusterTime": b.to_string(),
        "database": job.database,
        "collection": job.collection,
    })
}

/// A keeping read-again's `invalidate`: `B` the owed top, or the time of the mark that is owed, where it pays the span
/// ([`SpanDue::b`]), else from the presented token ([`read_again_b`]); `<point>` the `from` as sent.
fn keeping_read_again_event(job: &Job, from: &FromToken, reason: &str, pays: &Pays) -> Value {
    let b = pays.due.b().unwrap_or_else(|| read_again_b(from));
    invalidate_event(job, reason, b, &point_of_from(&from.belief.holds))
}

/// A keeping delivery's body: the envelope with `from` and `to`, all of it signed.
fn keeping_envelope(subscription: &str, from: &str, to: &str, events: &[Value]) -> String {
    json!({ "subscription": subscription, "from": from, "to": to, "events": events }).to_string()
}

/// A delivery that carries one `invalidate` alone, `from` what the receiver is believed to hold, `to` a token for
/// `delivered`: the receiver reads again and goes on from there. The new token's H is the old one lowered, origin by
/// origin, to the pass's cap (an `invalidate` adds nothing to it): H is unchanged wherever N1 passed; it is lowered
/// only where a rewind discarded what it names, so the next pass does not refuse the token this member has just issued
/// for the same discarded write. The chain's `lowest` starts again with the read, and `told` is carried. Its
/// `invalidate` carries the `invalidate` id, with `B` from the presented token ([`read_again_b`]).
///
/// **The token's stamp is the top of the cap** ([`told_stamp`]), whatever `delivered` is: the receiver reads again
/// under the cap, so a rewind that discards what that read showed must discard the stamp. Taken from `delivered`, a
/// place short of the cap (a window cut short in entries none wanted) would leave the stamp below what it read.
///
/// **It pays the span its pass read** (`pays`): its `to` carries what the pass read of the tops and the mark, and its
/// `B` is the owed top, or the time of the mark that is owed, where something is owed. The same function sends the
/// span's notice, with the reason `StateApplied`.
fn read_again(
    state: &SharedState,
    job: Job,
    from: &FromToken,
    delivered: VersionVector,
    reason: &str,
    pays: &Pays,
) -> Planned {
    let stamp = told_stamp(state, from);
    let to = keeping_token(
        state,
        &job,
        stamp,
        delivered.clone(),
        from.h.meet(&from.cap),
        None,
        from.told,
        &pays.told,
    );
    let event = keeping_read_again_event(&job, from, reason, pays);
    keeping_alone(job, from, to, delivered, event)
}

/// **The drop's `invalidate` to a keeping receiver**: ONE event, alone, `reason` `CollectionDropped`, `B` = T (the
/// cut), `<point>` the `from` as sent. Its `to` covers the place carried as far as the pass may (`delivered`: never
/// past a wanted entry above T, which still goes after it), and carries `endedThrough` = T, the chain's `lowest`
/// started again and the stamp of the cap's top ([`told_stamp`]). So the told token is not before T, and nothing of the
/// collection at or below T is sent after it. H is unmoved: an `invalidate` adds nothing to it.
///
/// **It pays the span too** (`pays`), and its `B` stays T: where a drop and a span are owed together this one event is
/// told, after the held entries at or below T, and no notice goes beside it. Its token carries "tell the drop again" as
/// `pays` has it, which is as this member's removal stands: clear, unless T is below what the receiver was told.
fn drop_notice(
    state: &SharedState,
    job: Job,
    from: &FromToken,
    delivered: VersionVector,
    t: Hlc,
    reason: kimmy_storage::InvalidateReason,
    pays: &Pays,
) -> Planned {
    let told = from.told.max(Some(t));
    let to = keeping_token(
        state,
        &job,
        told_stamp(state, from),
        delivered.clone(),
        from.h.clone(),
        None,
        told,
        &pays.told,
    );
    let event = invalidate_event(&job, reason.as_str(), t, &point_of_from(&from.belief.holds));
    keeping_alone(job, from, to, delivered, event)
}

/// A keeping delivery of `event` alone, `to` a token for `delivered`.
fn keeping_alone(
    job: Job,
    from: &FromToken,
    to: String,
    delivered: VersionVector,
    event: Value,
) -> Planned {
    let events = vec![event];
    let body = keeping_envelope(&job.id, &from.belief.holds, &to, &events);
    let first_event_id = first_event_id(&events);
    Planned {
        progress: delivered.clone(),
        cap: delivered.clone(),
        through: WindowEnd::Exhausted,
        delivery: Delivery {
            body,
            stamps: Vec::new(),
            first_event_id,
            keeping: Some(KeepingSend {
                to,
                delivered,
                belief: from.belief.clone(),
                place_delivered: from.delivered.clone(),
                place_ended_through: from.place.is_none().then_some(from.told).flatten(),
                boundary: from.boundary,
                empty: false,
            }),
            dead_letter_events: Vec::new(),
        },
        events: 0,
        ended_through: None,
        span: SpanTold::default(),
        prior_span: SpanTold::default(),
        may_continue: false,
        rounds_used: 1,
        semantic_invalidated_fp: None,
        emitted_semantic_sets: Vec::new(),
        job,
    }
}

/// Build an `invalidate` delivery (`vectorConfigChanged`) for a semantic webhook whose collection's
/// `VectorConfig` changed or was removed.
#[allow(clippy::too_many_arguments)]
fn semantic_config_invalidate(
    state: &SharedState,
    job: Job,
    fingerprint: u64,
    keeping: Option<&FromToken>,
    progress: VersionVector,
    cap: VersionVector,
    told: Option<Hlc>,
    span: &SpanTold,
) -> Planned {
    let event = json!({
        "eventId": format!("sci1-{}-{fingerprint:016x}", job.id),
        "operationType": "invalidate",
        "reason": VECTOR_CONFIG_CHANGED,
        "database": job.database,
        "collection": job.collection,
    });
    let mut plan = match keeping {
        Some(from) => {
            let delivered = progress.clone();
            let stamp = stamp_for(state, from, &delivered);
            let to = keeping_token(
                state,
                &job,
                stamp,
                delivered.clone(),
                from.h.clone(),
                from.lowest,
                from.told,
                &from.span,
            );
            keeping_alone(job, from, to, delivered, event)
        }
        None => bare_alone(job, progress, cap, WindowEnd::Exhausted, event, told, span),
    };
    plan.semantic_invalidated_fp = Some(fingerprint);
    plan
}

/// **The empty delivery's due test at one origin:** the scan there, capped at
/// the cap (`scanned_at`), is above the token's own component there (`token_at`), and that component is older than the
/// threshold (`moved_before`, `now − retention + margin`). A token that names no component for an origin has
/// [`Hlc::ZERO`] there, older than any threshold: one empty delivery for each origin new to a token is the design (an
/// origin the scan reached only by the carry-forward comes due too; once a `to` names it, every later `to` does).
fn empty_delivery_due_at(token_at: Hlc, scanned_at: Hlc, moved_before: Hlc) -> bool {
    scanned_at > token_at && token_at < moved_before
}

/// Whether the empty delivery is due for `from`'s token after `scan`, the vector the pass scanned from it (under the cap): at some
/// origin, by [`empty_delivery_due_at`]. Tested on the token's own vector, never on the place planned from.
fn empty_delivery_due(from: &FromToken, scan: &VersionVector, moved_before: Hlc) -> bool {
    scan.iter().any(|(origin, scanned)| {
        empty_delivery_due_at(
            from.delivered.get(origin),
            scanned.min(from.cap.get(origin)),
            moved_before,
        )
    })
}

/// Whether this pass sends `from`'s receiver an empty delivery: a token planned from, an owed `invalidate` first
/// (not here: `lost()` is answered before), the delivery due, the subscription out of backoff, and no empty delivery accepted
/// within the period (the margin).
fn sends_empty_delivery(
    from: &FromToken,
    scan: &VersionVector,
    job: &Job,
    backoff: &Backoff,
    limits: Limits,
    now_ms: u64,
) -> bool {
    from.place.is_some()
        && !from.lost()
        && empty_delivery_due(from, scan, limits.moved_before(now_ms))
        && backoff.ready(&job.id)
        && !backoff.empty_within(&job.id, limits.margin())
}

/// **The empty delivery:** `from` the token the receiver holds, `to` a token for the token's
/// vector joined with the scan and lowered to the cap, and NO events. H is the token's, unmoved: nothing is shown. The
/// chain's `lowest` is the token's. Once it is accepted, it is recorded as any keeping delivery is: the new place, with
/// no coverage (the coverage of the old token goes).
fn empty_delivery(
    state: &SharedState,
    job: Job,
    from: &FromToken,
    scan: &VersionVector,
) -> Planned {
    let mut delivered = from.lowered(from.delivered.clone());
    delivered.merge(scan);
    let delivered = delivered.meet(&from.cap);
    let stamp = stamp_for(state, from, &delivered);
    let to = keeping_token(
        state,
        &job,
        stamp,
        delivered.clone(),
        from.h.clone(),
        from.lowest,
        from.told,
        &from.span,
    );
    let body = keeping_envelope(&job.id, &from.belief.holds, &to, &[]);
    Planned {
        progress: delivered.clone(),
        cap: delivered.clone(),
        through: WindowEnd::Exhausted,
        delivery: Delivery {
            body,
            stamps: Vec::new(),
            first_event_id: first_event_id(&[]),
            keeping: Some(KeepingSend {
                to,
                delivered,
                belief: from.belief.clone(),
                place_delivered: from.delivered.clone(),
                place_ended_through: from.place.is_none().then_some(from.told).flatten(),
                boundary: from.boundary,
                empty: true,
            }),
            dead_letter_events: Vec::new(),
        },
        events: 0,
        ended_through: None,
        span: SpanTold::default(),
        prior_span: SpanTold::default(),
        may_continue: false,
        rounds_used: 1,
        semantic_invalidated_fp: None,
        emitted_semantic_sets: Vec::new(),
        job,
    }
}

/// E3's read-again for a receiver with NO token: one delivery carrying one bare `invalidate`, `EventsNotRetained`, alone.
/// Once it is accepted, the record is raised from `progress` to `place` at every origin (`through` the whole window), so
/// what lies at or below it is covered by the receiver's read and not sent. `place` is the cap of the pass that FIRST
/// planned the event ([`ReadAgainPlace`]), never a later pass's. No event is counted as delivered. Its id's `B` comes from
/// the stored union (`union`: its top, [`Hlc::ZERO`] where it is empty), its `<point>` from the union and then the place,
/// and its record keeps `told`.
///
/// **It pays the span its pass read** (`pays`): where something is owed its `B` is the owed top, or the time of the mark
/// that is owed, and its `<point>` hashes what it pays ([`point_of_union`]); its record keeps what the pass read.
fn bare_collected_read_again(
    job: Job,
    progress: VersionVector,
    place: VersionVector,
    union: &VersionVector,
    told: Option<Hlc>,
    pays: &Pays,
) -> Planned {
    let b = pays.due.b().unwrap_or_else(|| top_hlc(union));
    let point = point_of_union(union, &pays.due, Some(&place));
    let event = invalidate_event(&job, EVENTS_NOT_RETAINED, b, &point);
    bare_alone(job, progress, place, WindowEnd::Exhausted, event, told, &pays.told)
}

/// The span's notice for a receiver with NO token, alone: one delivery carrying one bare `invalidate` with `reason`, which
/// pays what its pass read (`pays`), as [`bare_collected_read_again`] does. Once it is accepted, the record is raised from
/// `progress` to `cap`, which the caller sets no further than the pass looked.
fn bare_read_again(
    job: Job,
    reason: &str,
    progress: VersionVector,
    cap: VersionVector,
    union: &VersionVector,
    told: Option<Hlc>,
    pays: &Pays,
) -> Planned {
    let event = bare_read_again_event(&job, reason, union, pays);
    bare_alone(job, progress, cap, WindowEnd::Exhausted, event, told, &pays.told)
}

/// The `invalidate` of [`bare_read_again`], which also goes in front of a batch.
fn bare_read_again_event(job: &Job, reason: &str, union: &VersionVector, pays: &Pays) -> Value {
    let b = pays.due.b().unwrap_or_else(|| top_hlc(union));
    invalidate_event(job, reason, b, &point_of_union(union, &pays.due, None))
}

/// **The drop's `invalidate` to a receiver with no token**: ONE bare event, alone, `reason` `CollectionDropped`, `B` =
/// T, `<point>` the stored union. Once it is accepted the record moves as far as `through` (never past a wanted entry
/// above T, which still goes after it) and keeps `endedThrough` = T. It pays the span too (`pays`): its `<point>` hashes
/// what it pays, and its record keeps what the pass read.
#[allow(clippy::too_many_arguments)]
fn bare_drop_notice(
    job: Job,
    progress: VersionVector,
    cap: VersionVector,
    through: WindowEnd,
    union: &VersionVector,
    told: Option<Hlc>,
    t: Hlc,
    reason: kimmy_storage::InvalidateReason,
    pays: &Pays,
) -> Planned {
    let event = invalidate_event(&job, reason.as_str(), t, &point_of_union(union, &pays.due, None));
    bare_alone(job, progress, cap, through, event, told.max(Some(t)), &pays.told)
}

/// A delivery of `event` alone to a receiver with no token, recorded once accepted with `ended_through` and `span`.
fn bare_alone(
    job: Job,
    progress: VersionVector,
    cap: VersionVector,
    through: WindowEnd,
    event: Value,
    ended_through: Option<Hlc>,
    span: &SpanTold,
) -> Planned {
    let events = vec![event];
    Planned {
        delivery: Delivery {
            body: envelope(&job.id, &events),
            stamps: Vec::new(),
            first_event_id: first_event_id(&events),
            keeping: None,
            dead_letter_events: Vec::new(),
        },
        progress,
        cap,
        through,
        events: 0,
        ended_through,
        span: span.clone(),
        prior_span: span.clone(),
        may_continue: false,
        rounds_used: 1,
        semantic_invalidated_fp: None,
        emitted_semantic_sets: Vec::new(),
        job,
    }
}

/// What a keeping delivery carries beside its body, for the answer.
struct KeepingSend {
    /// The `to` token in the body: what a receiver that applies the delivery answers with.
    to: String,
    /// Its delivered vector, which this member's record keeps.
    delivered: VersionVector,
    /// The belief the delivery was planned from.
    belief: Belief,
    /// The delivered vector of the token planned from, which the record keeps when the receiver names `none`.
    place_delivered: VersionVector,
    /// The registration baseline (`endedThrough`) kept on a first-delivery coverage write when no token has been accepted yet.
    place_ended_through: Option<Hlc>,
    /// The arrival boundary in force for the pass (N2-D), which every record write after the answer carries.
    boundary: Option<u64>,
    /// An empty delivery: once it is accepted, the period starts again.
    empty: bool,
}

/// How a delivery landed.
#[derive(Debug)]
enum Landed {
    /// The endpoint accepted it; a keeping receiver answered with the `to` token.
    Accepted,
    /// A keeping receiver refused it, `412`, naming the token it holds (or [`HOLDS_NONE`]).
    Named(String),
}

/// Whether an entry belongs to a subscription whose target collection is judged by `matches_collection`.
fn wanted_matching(
    entry: &OplogEntry,
    matches_collection: impl Fn(&OplogEntry) -> bool,
    operations: &[String],
) -> bool {
    // What a consumer is handed is `is_delivered_to_consumers`, and only that: every other local observation is no event.
    if !kimmy_storage::is_delivered_to_consumers(entry.kind) || !matches_collection(entry) {
        return false;
    }
    // Schema changes and violation records are not document changes; a webhook
    // asked for changes to documents.
    let name = match entry.kind {
        OpKind::Insert => "insert",
        OpKind::Update => "update",
        OpKind::Replace => "replace",
        OpKind::Delete => "delete",
        // A loss record is told only to a subscription that NAMES `conflictResolved`: an empty list is the
        // document operations, never the new one. An entry that cannot be rendered (no document key, a
        // body that does not decode) is not wanted, so progress steps over it like any other entry that is
        // not the subscription's.
        OpKind::LossRecord => {
            return crate::conflict_event::is_renderable(entry)
                && operations.iter().any(|o| o == CONFLICT_RESOLVED);
        }
        // A write a replacing `$out` made late is told the same way: to a subscription that NAMES `outReplaced`, of the name the
        // write was addressed to.
        OpKind::OutReplaced => {
            return crate::out_replaced_event::is_renderable(entry)
                && operations.iter().any(|o| o == crate::out_replaced_event::OUT_REPLACED);
        }
        _ => return false,
    };
    operations.is_empty() || operations.iter().any(|o| o == name)
}

/// Whether an entry belongs to a subscription (single physical collection id).
#[cfg(test)]
fn wanted(entry: &OplogEntry, collection_id: u64, operations: &[String]) -> bool {
    wanted_matching(entry, |e| e.collection.0 == collection_id, operations)
}

/// **Whether a scanned entry waits for its stage's binding**: it is addressed to a stage of the name that stands here (`stages`,
/// read after the window) and that the pass's view did not classify (`classified`: the view's physical ids), and it is not a
/// staging write. A staging write is the stage creator's, below the binding of the stage in effect here, or with none in
/// effect: the creator's writes arrive in its stamp order, so a member that holds one holds every binding below it. Any other
/// write into the stage was made where the name answered from it, above its binding: this member cannot yet say whether it is
/// a change of the name, so the pass's place may not pass it.
fn waits_for_a_binding(
    entry: &OplogEntry,
    stages: &[kimmy_storage::StandingStage],
    classified: &[kimmy_core::CollectionId],
) -> bool {
    let Some(stage) = stages.iter().find(|stage| stage.id == entry.collection) else {
        return false;
    };
    if classified.contains(&stage.id) {
        return false;
    }
    let staging = entry.stamp.origin() == stage.creator
        && stage.binding.is_none_or(|bound| entry.stamp < bound);
    !staging
}

/// **What a keeping subscription's batch is taken from**: its `operations` is judged on the name SENT, which only the
/// read makes (a `field` entry is shown as the member holds the document), so a document entry of the collection is taken
/// here whatever its kind, and judged after the read ([`assemble`]); what the list leaves out is then covered as an entry
/// that is not wanted is. A list that names no document operation lists no document event under any name, so there, and
/// for any other entry, it is judged as [`wanted_matching`] judges it.
fn taken_for_keeping_matching(
    entry: &OplogEntry,
    matches_collection: impl Fn(&OplogEntry) -> bool,
    operations: &[String],
) -> bool {
    if entry.kind.is_document()
        && (operations.is_empty()
            || operations.iter().any(|o| DOCUMENT_OPERATIONS.contains(&o.as_str())))
    {
        return matches_collection(entry);
    }
    wanted_matching(entry, matches_collection, operations)
}

/// The names a document event is sent under.
const DOCUMENT_OPERATIONS: [&str; 4] = ["insert", "update", "replace", "delete"];

/// Whether `operations` asks for an event sent under `name` (an empty list: the document operations).
fn listed(operations: &[String], name: &str) -> bool {
    operations.is_empty() || operations.iter().any(|o| o == name)
}

/// The name a document entry's own write is shown by.
fn own_operation(kind: OpKind) -> &'static str {
    match kind {
        OpKind::Insert => "insert",
        OpKind::Update => "update",
        OpKind::Replace => "replace",
        OpKind::Delete => "delete",
        _ => "unknown",
    }
}

/// The operation name a subscription lists to be told of lost writes.
const CONFLICT_RESOLVED: &str = "conflictResolved";

/// Why a document event is sent without its document: its receiver keeps no token.
const NO_RECEIVER_TOKEN: &str = "noReceiverToken";

/// The event body a receiver gets, in the change-stream shape.
///
/// The same field names a WebSocket subscriber sees, so a consumer can move
/// between the two without relearning anything — plus the database and
/// collection names, which a WebSocket subscriber does not need (it named them
/// to connect) but a webhook receiver fed by several subscriptions does.
pub fn render(entry: &OplogEntry, database: &str, collection: &str) -> Value {
    let mut payload = render_without_document(entry, database, collection);
    if let Ok(Some(document)) = entry.document() {
        payload["fullDocument"] = crate::json::document_to_json(&document);
    }
    payload
}

/// The same event with the document left out.
///
/// What a receiver gets when one document alone exceeds the payload cap. It
/// still carries the event id, the operation and the document key, so the
/// change is not lost — only the copy of the document is, and the receiver can
/// read that itself.
fn render_without_document(entry: &OplogEntry, database: &str, collection: &str) -> Value {
    let operation = match entry.kind {
        OpKind::Insert => "insert",
        OpKind::Update => "update",
        OpKind::Replace => "replace",
        OpKind::Delete => "delete",
        _ => "unknown",
    };
    let mut payload = json!({
        "eventId": event_id(entry),
        "operationType": operation,
        "clusterTime": entry.stamp.hlc.to_string(),
        "database": database,
        "collection": collection,
    });
    if let Some(id) = &entry.doc_id {
        payload["documentKey"] = json!({ "_id": crate::json::bson_to_json(&id.to_bson()) });
    }
    payload
}

/// **A document entry's event for a receiver that keeps a token, as S2 shows it**: the name and the document of
/// `shown`, the read [`kimmy_storage::Engine::shown_for_delivery`] made, never the entry's own body. An entry S2 sends
/// bare (history here, or a collection with no row) goes under its own name with `documentKey` and no `fullDocument`;
/// so does one the read showed nothing for. With `with_document` false the document is left out (rule 2 of
/// [`assemble`]).
fn render_shown(
    entry: &OplogEntry,
    database: &str,
    collection: &str,
    shown: Option<&kimmy_storage::Shown>,
    with_document: bool,
) -> Value {
    let mut payload = render_without_document(entry, database, collection);
    if let Some(shown) = shown {
        payload["operationType"] = json!(shown.operation);
        if with_document && let Some(document) = &shown.document {
            payload["fullDocument"] = crate::json::document_to_json(document);
        }
    }
    payload
}

/// **A document entry's event for a receiver that keeps no token** (every collection): the bare form, under the
/// entry's own name, with `documentKey` and `documentOmitted: "noReceiverToken"`, and no document. No read is made
/// for it. The name is the write's and says nothing of what stands now: such a receiver reads the document.
fn render_tokenless(entry: &OplogEntry, database: &str, collection: &str) -> Value {
    let mut payload = render_without_document(entry, database, collection);
    payload["documentOmitted"] = json!(NO_RECEIVER_TOKEN);
    payload
}

/// The body envelope, so the cap covers what actually goes on the wire rather
/// than the events alone.
fn envelope(subscription: &str, events: &[Value]) -> String {
    json!({ "subscription": subscription, "events": events }).to_string()
}

/// How many bytes the envelope costs before any event is in it.
///
/// Measured rather than assumed: the subscription id is inside it, and a
/// hand-counted constant would drift the moment the envelope gains a field.
fn envelope_overhead(subscription: &str) -> usize {
    envelope(subscription, &[]).len()
}

/// What a subscription's filter may take over the events of one batch: a tick. The dispatcher goes
/// through its subscriptions one after another, and one whose filter took longer would keep the
/// others from being looked at when they are due.
const FILTER_TIME: Duration = TICK;

/// A subscription's filter over one batch, with what is left of its time.
struct BatchFilter<'a> {
    filter: &'a crate::event_filter::EventFilter,
    memory: &'a ExpressionMemory,
    left: Duration,
    subscription: &'a str,
}

/// What a filter says of an event.
enum Judged {
    Is(bool),
    /// The time or the memory for one evaluation is not enough for this event: it is sent and
    /// says so ([`mark_not_evaluated`]).
    NotEvaluated,
    /// The events before it have taken the time: the batch ends here, and the event is the first
    /// of the next, which has all of it.
    NextBatch,
}

impl BatchFilter<'_> {
    /// `first` is whether nothing of the batch was judged before this event.
    fn judge(&mut self, target: &crate::event_filter::EventTarget<'_>, first: bool) -> Judged {
        let began = Instant::now();
        let answer = {
            let _deadline = kimmy_core::deadline::Deadline::scope(Some(self.left));
            let _memory = self.memory.scope();
            self.filter.matches_event(target)
        };
        self.left = self.left.saturating_sub(began.elapsed());
        match answer {
            Ok(matches) => Judged::Is(matches),
            Err(kimmy_core::Error::DeadlineExceeded | kimmy_core::Error::MemoryBusy { .. })
                if !first =>
            {
                Judged::NextBatch
            }
            Err(err) => {
                warn!(
                    subscription = self.subscription,
                    operation = target.operation,
                    error = %err,
                    "a webhook's filter could not be evaluated for an event; the event is sent \
                     without its document"
                );
                Judged::NotEvaluated
            }
        }
    }
}

/// Choose the events that fit within `max_payload_bytes`, and render them.
///
/// Returns the body and the stamps it covers — the stamps rather than the
/// entries because that is all advancing progress needs.
///
/// Three rules, in order:
///
/// 1. Events are taken in oplog order and stop at the first one that would not
///    fit. The rest go next pass; ordering per subscription is preserved.
/// 2. If the *first* event does not fit on its own, it is re-rendered without
///    `fullDocument` and sent alone. An event is never dropped for being large.
/// 3. That lone event goes out even if it still does not fit, which can only
///    happen with an enormous `_id`. A subscription that refused to send it
///    would never advance past it.
///
/// Each event is read with S2's one read ([`kimmy_storage::Engine::shown_for_delivery`]): a loss entry's
/// `conflictResolved` reports what that read found, and for a keeping subscription (`keeping`) every event's term joins
/// H and its oldest cell the chain's `lowest`. A read that fails is an error for a keeping subscription, whose token
/// must not claim an event whose H it did not read; for a subscription with no token a loss entry is then told with no
/// winner, as it was before.
///
/// `first` are the `invalidate`s that go in front of the batch, for either kind of receiver: the read-again a receiver
/// that holds none is owed, or the notice of the span. They are counted in the payload, and the first change is sent
/// whatever they leave of it (rule 2 asks `len() == ahead`, never `is_empty()`).
///
/// `memory` is what the filter's expressions hold is drawn from.
///
/// Optional context passed into [`assemble`] for evaluating semantic shadow oplog entries.
struct SemanticAssemble<'a> {
    parent_meta: &'a kimmy_storage::CollectionMeta,
    shadow_meta: &'a kimmy_storage::CollectionMeta,
    emitted_before: Option<&'a BoundedSetCache>,
}

#[allow(clippy::too_many_arguments)]
fn assemble(
    engine: &kimmy_storage::Engine,
    job: &Job,
    entries: &[OplogEntry],
    max_payload_bytes: usize,
    keeping: Option<&KeepingFrame>,
    first: Vec<Value>,
    semantic_ctx: Option<SemanticAssemble<'_>>,
    memory: &ExpressionMemory,
) -> kimmy_storage::Result<Assembled> {
    let subscription = job.id.as_str();
    let mut filter = job.filter.as_ref().map(|filter| BatchFilter {
        filter,
        memory,
        left: FILTER_TIME,
        subscription,
    });
    let mut out = Assembled {
        events: first,
        stamps: Vec::new(),
        dead_letter_events: Vec::new(),
        h: VersionVector::new(),
        lowest: None,
        passed_over: 0,
        filtered: 0,
        told: None,
        emitted_semantic_sets: Vec::new(),
    };
    // Pre-group shadow vector records in this window by `(source, source_stamp, set)` so multi-chunk
    // documents are always scored across every chunk present in the window (and merged with stored
    // chunks of the same set).
    let mut window_vector_groups: std::collections::HashMap<
        VectorSetKey,
        Vec<kimmy_core::VectorRecord>,
    > = std::collections::HashMap::new();
    if let Some(shadow_id) = job.shadow_id {
        for entry in entries {
            if entry.collection == shadow_id
                && let Some(rec) = decode_vector_entry(entry)
            {
                let key = VectorSetKey::of(&rec);
                let bucket = window_vector_groups.entry(key).or_default();
                if !bucket.iter().any(|r| r.chunk == rec.chunk) {
                    bucket.push(rec);
                }
            }
        }
    }
    let mut in_batch_seen: std::collections::HashSet<VectorSetKey> =
        std::collections::HashSet::new();
    // Accumulated rather than re-serialising the whole batch per candidate,
    // which would be quadratic in the batch size. Compact JSON adds exactly the
    // event's own text plus a comma once there is something to separate it
    // from.
    let mut used = envelope_overhead(subscription)
        + keeping.map_or(0, |frame| frame.reserve)
        + out.events.iter().map(|e| e.to_string().len() + 1).sum::<usize>();
    let ahead = out.events.len();

    for entry in entries {
        if out.events.len() - ahead >= BATCH {
            break;
        }
        if job.shadow_id == Some(entry.collection) {
            let (Some(sem), Some(sem_ctx)) = (&job.semantic, semantic_ctx.as_ref()) else {
                out.stamps.push(entry.stamp);
                out.filtered += 1;
                continue;
            };
            let Some(record) = decode_vector_entry(entry) else {
                out.stamps.push(entry.stamp);
                out.filtered += 1;
                continue;
            };
            let set_key = VectorSetKey::of(&record);
            if in_batch_seen.contains(&set_key)
                || sem_ctx.emitted_before.is_some_and(|c| c.contains(&set_key))
            {
                out.stamps.push(entry.stamp);
                out.filtered += 1;
                continue;
            }
            let mut chunks = window_vector_groups.get(&set_key).cloned().unwrap_or_default();
            if let Ok(stored) = engine.flushed_vectors(sem_ctx.shadow_meta, &record.source) {
                for s in stored {
                    if VectorSetKey::of(&s) == set_key && !chunks.iter().any(|r| r.chunk == s.chunk)
                    {
                        chunks.push(s);
                    }
                }
            }
            if !chunks.iter().any(|r| r.chunk == record.chunk) {
                chunks.push(record);
            }
            let Some(matched) = score_chunks(sem, &chunks) else {
                in_batch_seen.insert(set_key);
                out.stamps.push(entry.stamp);
                out.filtered += 1;
                continue;
            };
            let Some(parent_doc) = engine.flushed_document(sem_ctx.parent_meta, &matched.source)?
            else {
                in_batch_seen.insert(set_key);
                out.stamps.push(entry.stamp);
                out.filtered += 1;
                continue;
            };
            let judged = filter.as_mut().map_or(Judged::Is(true), |filter| {
                filter.judge(
                    &crate::event_filter::EventTarget {
                        operation: SEMANTIC_MATCH,
                        doc_id: Some(&matched.source),
                        document: Some(&parent_doc),
                    },
                    out.stamps.is_empty(),
                )
            });
            let not_evaluated = match judged {
                Judged::Is(true) => false,
                Judged::NotEvaluated => true,
                Judged::NextBatch => break,
                Judged::Is(false) => {
                    in_batch_seen.insert(set_key);
                    out.stamps.push(entry.stamp);
                    out.filtered += 1;
                    continue;
                }
            };
            let mut candidate = render_webhook_semantic_match(
                &event_id(entry),
                &job.database,
                &job.collection,
                &matched,
                Some(&parent_doc),
                entry.stamp.hlc,
                None,
            );
            if not_evaluated {
                mark_not_evaluated(&mut candidate);
            }
            let cost = candidate.to_string().len() + usize::from(!out.events.is_empty());
            if used + cost <= max_payload_bytes {
                used += cost;
                if job.max_attempts.is_some() {
                    out.dead_letter_events.push(DeadLetterEvent::from_semantic(
                        entry,
                        &matched.source,
                        &parent_doc,
                        job.dead_letter_collection.is_some(),
                    ));
                }
                in_batch_seen.insert(set_key.clone());
                out.emitted_semantic_sets.push(set_key);
                out.events.push(candidate);
                out.take(entry, &ShownForDelivery::default());
                continue;
            }
            if out.events.len() == ahead {
                let stripped = render_webhook_semantic_match(
                    &event_id(entry),
                    &job.database,
                    &job.collection,
                    &matched,
                    None,
                    entry.stamp.hlc,
                    Some(crate::conflict_event::PAYLOAD_TOO_LARGE),
                );
                if job.max_attempts.is_some() {
                    out.dead_letter_events.push(DeadLetterEvent::from_semantic(
                        entry,
                        &matched.source,
                        &parent_doc,
                        job.dead_letter_collection.is_some(),
                    ));
                }
                in_batch_seen.insert(set_key.clone());
                out.emitted_semantic_sets.push(set_key);
                out.events.push(stripped);
                out.take(entry, &ShownForDelivery::default());
                warn!(
                    subscription,
                    event = %event_id(entry),
                    "semantic webhook event exceeds the payload cap; delivering it without document"
                );
            }
            break;
        }
        // Told of an expiry that a newer version outlived, a receiver would let go of a document that stands. (A keeping one is
        // sent the document instead.) It is covered as an entry that is not wanted is.
        if keeping.is_none() && engine.is_an_expiry_outlived(entry)? {
            out.stamps.push(entry.stamp);
            out.passed_over += 1;
            continue;
        }
        let shown = if let Some(frame) = keeping {
            engine.shown_for_delivery(entry, frame.boundary)?
        } else if entry.kind.is_loss_record() {
            engine.shown_for_delivery(entry, None).unwrap_or_default()
        } else if entry.kind.is_document()
            && entry.kind != OpKind::Delete
            && job.filter.as_ref().is_some_and(|f| !f.reads_only_id())
        {
            engine.shown_for_delivery(entry, None)?
        } else {
            ShownForDelivery::default()
        };
        // N2-D: passed over below the boundary. No event, and covered as an entry that is not wanted is: its stamp
        // joins what the delivery covers, and nothing joins H or the chain's `lowest`.
        if shown.passed_over {
            out.stamps.push(entry.stamp);
            out.passed_over += 1;
            continue;
        }
        // **`operations` is judged on the name SENT**: a keeping subscription's document entry was taken whatever its
        // kind ([`taken_for_keeping`]), and its event's name is the one the read made. One the list leaves out sends
        // nothing, and is covered as an entry that is not wanted is: its stamp joins what the delivery covers, and
        // nothing joins H or the chain's `lowest`.
        if keeping.is_some() && entry.kind.is_document() {
            let sent =
                shown.shown.as_ref().map_or_else(|| own_operation(entry.kind), |s| s.operation);
            if !listed(&job.operations, sent) {
                out.stamps.push(entry.stamp);
                out.filtered += 1;
                continue;
            }
        }
        // Server-side `filter`: shared predicate with WebSocket `watch` so evaluation semantics
        // never diverge. Filtered-out entries still join `out.stamps` so progress/coverage
        // advances past them without sending an event (and without adding to H or `lowest`).
        let mut not_evaluated = false;
        if let Some(filter) = &mut filter {
            let (operation, document) = if entry.kind.is_document() {
                let op = if keeping.is_some() {
                    shown.shown.as_ref().map_or_else(|| own_operation(entry.kind), |s| s.operation)
                } else {
                    own_operation(entry.kind)
                };
                let doc = if entry.kind == OpKind::Delete && keeping.is_none() {
                    None
                } else {
                    shown.shown.as_ref().and_then(|s| s.document.as_ref())
                };
                (op, doc)
            } else if entry.kind.is_loss_record() {
                (CONFLICT_RESOLVED, None)
            } else if entry.kind == OpKind::OutReplaced {
                (crate::out_replaced_event::OUT_REPLACED, None)
            } else {
                (own_operation(entry.kind), None)
            };
            let target = crate::event_filter::EventTarget {
                operation,
                doc_id: entry.doc_id.as_ref(),
                document,
            };
            match filter.judge(&target, out.stamps.is_empty()) {
                Judged::Is(true) => {}
                Judged::NotEvaluated => not_evaluated = true,
                Judged::NextBatch => break,
                Judged::Is(false) => {
                    out.stamps.push(entry.stamp);
                    out.filtered += 1;
                    continue;
                }
            }
        }
        // A loss entry is told by the owner whatever its origin (V6M2), as the event of its record: the same
        // `eventId` for every entry that carries it. What it reports is read here, at the delivery being planned.
        // The size judged below is the size of what is sent: for a keeping receiver, the document S2 showed.
        let Some(mut candidate) =
            render_entry(entry, &job.database, &job.collection, &shown, job.keeps_token, false)
        else {
            continue;
        };
        if not_evaluated {
            mark_not_evaluated(&mut candidate);
        }
        let cost = candidate.to_string().len() + usize::from(!out.events.is_empty());
        if used + cost <= max_payload_bytes {
            used += cost;
            if job.max_attempts.is_some() {
                out.dead_letter_events.push(DeadLetterEvent::from_entry(
                    entry,
                    &candidate,
                    &shown,
                    job.dead_letter_collection.is_some(),
                ));
            }
            out.events.push(candidate);
            out.take(entry, &shown);
            continue;
        }

        if out.events.len() == ahead {
            if entry.kind.is_loss_record() || entry.kind == OpKind::OutReplaced {
                // Rule 2 for a lost write: the winner can be a whole subdocument or array (the loser's value is
                // cut at the collection's cut), so the winner's value comes off, and says so, rather than the
                // event being skipped. Its `eventId`, kind, path, loser and the winner's stamp stay.
                let trimmed = render_entry(
                    entry,
                    &job.database,
                    &job.collection,
                    &shown,
                    job.keeps_token,
                    true,
                )
                .unwrap_or(candidate);
                if job.max_attempts.is_some() {
                    out.dead_letter_events.push(DeadLetterEvent::from_entry(
                        entry,
                        &trimmed,
                        &shown,
                        job.dead_letter_collection.is_some(),
                    ));
                }
                out.events.push(trimmed);
                out.take(entry, &shown);
                warn!(
                    subscription,
                    "webhook event exceeds the payload cap; delivering it without the winner's or the lost image"
                );
                break;
            }
            // Rule 2: too large on its own, so the document comes off rather
            // than the event being skipped. The size was judged on what is sent: for a keeping receiver the
            // document S2 showed, so the event keeps S2's name. One with no token is sent no document, so its
            // event goes as it is (rule 3).
            let stripped = if job.keeps_token {
                let mut stripped = render_shown(
                    entry,
                    &job.database,
                    &job.collection,
                    shown.shown.as_ref(),
                    false,
                );
                stripped["fullDocumentOmitted"] = json!(true);
                stripped["omittedReason"] = json!(crate::conflict_event::PAYLOAD_TOO_LARGE);
                stripped
            } else {
                candidate
            };
            if job.max_attempts.is_some() {
                out.dead_letter_events.push(DeadLetterEvent::from_entry(
                    entry,
                    &stripped,
                    &shown,
                    job.dead_letter_collection.is_some(),
                ));
            }
            out.events.push(stripped);
            out.take(entry, &shown);
            warn!(
                subscription,
                event = %event_id(entry),
                "webhook event exceeds the payload cap; delivering it without fullDocument"
            );
        }
        // Rule 1: whether this event was stripped or left for later, the batch
        // ends here.
        break;
    }
    Ok(out)
}

/// What a keeping delivery's assembly adds.
struct KeepingFrame {
    /// The bytes reserved in the envelope for `from` and `to`. `to` is made once the batch is chosen, so its size is
    /// estimated from the vectors it can carry; an estimate short of it lets the body pass the cap by the difference.
    reserve: usize,
    /// The arrival boundary in force (N2-D): an entry that arrived below it is judged by the record stored for it.
    boundary: Option<u64>,
}

/// Metadata retained for each change event in a batch when `maxAttempts` is configured,
/// so the dispatcher can write dead-letter documents or drop warnings on give-up.
struct DeadLetterEvent {
    stamp: Stamp,
    /// Canonical cross-member event id (`rendered["eventId"]`): equals `stamp_event_id` for
    /// document operations and the canonical `cr1-...` / `or1-...` id for `conflictResolved`
    /// and `outReplaced`.
    event_id: String,
    operation_type: String,
    doc_id: Option<kimmy_core::DocId>,
    document: Option<Document>,
}

impl DeadLetterEvent {
    fn from_entry(
        entry: &OplogEntry,
        rendered: &Value,
        shown: &ShownForDelivery,
        capture_document: bool,
    ) -> Self {
        let event_id = rendered["eventId"]
            .as_str()
            .map(str::to_string)
            .unwrap_or_else(|| stamp_event_id(&entry.stamp));
        let operation_type = rendered["operationType"]
            .as_str()
            .unwrap_or_else(|| own_operation(entry.kind))
            .to_string();
        let document = if capture_document && entry.kind.is_document() {
            match &shown.shown {
                Some(s) => s.document.clone(),
                None if entry.kind == OpKind::Delete => None,
                None => {
                    entry.body.as_deref().and_then(|body| kimmy_core::document_of_body(body).ok())
                }
            }
        } else {
            None
        };
        Self {
            stamp: entry.stamp,
            event_id,
            operation_type,
            doc_id: entry.doc_id.clone(),
            document,
        }
    }

    fn from_semantic(
        entry: &OplogEntry,
        parent_id: &kimmy_core::DocId,
        parent_doc: &Document,
        capture_document: bool,
    ) -> Self {
        Self {
            stamp: entry.stamp,
            event_id: event_id(entry),
            operation_type: SEMANTIC_MATCH.to_string(),
            doc_id: Some(parent_id.clone()),
            document: capture_document.then(|| parent_doc.clone()),
        }
    }
}

/// Deterministic `_id` for a dead-letter document, derived from `(subscription_id, event_id)`
/// so concurrent owners during failover and replicated `conflictResolved`/`outReplaced` records
/// deduplicate to a single dead-letter document.
pub(crate) fn dlq_document_id(subscription_id: &str, event_id: &str) -> String {
    format!("dlq:{subscription_id}:{event_id}")
}

/// The events [`assemble`] chose, and what a keeping delivery's token takes from them.
struct Assembled {
    events: Vec<Value>,
    stamps: Vec<Stamp>,
    dead_letter_events: Vec<DeadLetterEvent>,
    /// The terms the events add to H.
    h: VersionVector,
    /// The lowest stamp the events delivered, or oldest cell they showed; a creation apart.
    lowest: Option<Hlc>,
    /// How many of `stamps` were passed over below the boundary (N2-D), with no event.
    passed_over: usize,
    /// How many of `stamps` a keeping subscription's `operations` left out by the name sent, with no event.
    filtered: usize,
    /// What the `invalidate` in front of the events tells of the span, once the receiver accepts it, where one is in
    /// front (set by the caller): a keeping delivery's token carries it, and is made as a read-again's is. `None`: none
    /// is in front, and the token carries what the receiver was told.
    told: Option<SpanTold>,
    /// Semantic vector sets emitted in this batch, recorded in [`Backoff`] only once the delivery is
    /// accepted so a failed delivery retries cleanly.
    emitted_semantic_sets: Vec<VectorSetKey>,
}

impl Assembled {
    /// `entry`'s event is in the batch.
    fn take(&mut self, entry: &OplogEntry, shown: &ShownForDelivery) {
        self.stamps.push(entry.stamp);
        if let Some(term) = &shown.h_term {
            self.h.merge(term);
        }
        if entry.kind != OpKind::CreateCollection {
            let at = shown.oldest.map_or(entry.stamp.hlc, |cell| cell.min(entry.stamp.hlc));
            self.lowest = Some(self.lowest.map_or(at, |low| low.min(at)));
        }
    }

    /// The body for a subscription with no token, as before.
    fn into_delivery(self, subscription: &str) -> Delivery {
        let first_event_id = first_event_id(&self.events);
        Delivery {
            body: envelope(subscription, &self.events),
            stamps: self.stamps,
            first_event_id,
            keeping: None,
            dead_letter_events: self.dead_letter_events,
        }
    }
}

/// One entry as the event a receiver gets, from what S2's one read found (`shown`): a document change in the
/// change-stream shape, or a loss entry as `conflictResolved` (its report: none where the read found nothing to tell).
/// `None` for a loss entry that cannot be told (`wanted` keeps those out of a batch).
///
/// **What each receiver is sent**: one that keeps a token (`keeps_token`) is sent a document event as S2 shows it
/// ([`render_shown`]), never the entry's body; one that keeps none is sent the bare form ([`render_tokenless`]) and a
/// `conflictResolved` with neither value ([`crate::conflict_event::body_without_values`]). A report of an ended life
/// leaves both values out as `historyEntry` for either receiver: that reason is kept over `noReceiverToken`.
fn render_entry(
    entry: &OplogEntry,
    database: &str,
    collection: &str,
    shown: &ShownForDelivery,
    keeps_token: bool,
    omit_winner_value: bool,
) -> Option<Value> {
    if entry.kind == OpKind::OutReplaced {
        // the image is left out where the event would not fit its payload cap, and for a receiver that keeps no token
        let mut event = if !keeps_token {
            crate::out_replaced_event::body_without_values(entry)?
        } else if omit_winner_value {
            crate::out_replaced_event::body(entry, Some(crate::conflict_event::PAYLOAD_TOO_LARGE))?
        } else {
            crate::out_replaced_event::body(entry, None)?
        };
        event["database"] = json!(database);
        event["collection"] = json!(collection);
        return Some(event);
    }
    if !entry.kind.is_loss_record() {
        return Some(if keeps_token {
            render_shown(entry, database, collection, shown.shown.as_ref(), true)
        } else {
            render_tokenless(entry, database, collection)
        });
    }
    let mut event = match (&shown.report, keeps_token) {
        (Some(ConflictReport::EndedLife), _) => {
            crate::conflict_event::body_reported(entry, &ConflictReport::EndedLife)?
        }
        (Some(ConflictReport::Winner(winner)), true) => {
            crate::conflict_event::body(entry, winner.clone(), omit_winner_value)?
        }
        (None, true) => crate::conflict_event::body(entry, None, omit_winner_value)?,
        (Some(ConflictReport::Winner(winner)), false) => {
            crate::conflict_event::body_without_values(entry, winner.clone())?
        }
        (None, false) => crate::conflict_event::body_without_values(entry, None)?,
    };
    event["database"] = json!(database);
    event["collection"] = json!(collection);
    Some(event)
}

/// One batch, rendered and ready to send.
struct Delivery {
    body: String,
    stamps: Vec<Stamp>,
    /// The `eventId` of the first event in the batch: what `X-Kimmy-Event-Id` carries.
    first_event_id: String,
    /// For a keeping receiver: the `to` token and what the answer is judged against.
    keeping: Option<KeepingSend>,
    /// Change events in the batch, retained when `maxAttempts` is configured.
    dead_letter_events: Vec<DeadLetterEvent>,
}

/// A globally unique id for one change.
///
/// The originating stamp: `{hlc}-{node}-{epoch}`, the epoch as its 36 lowercase hex
/// digits. Unique without coordination (two epochs of one node can share an HLC, so the
/// epoch is part of it), identical on every node that holds the entry, and stable across
/// redeliveries — which is exactly what a receiver needs to deduplicate.
pub fn event_id(entry: &OplogEntry) -> String {
    stamp_event_id(&entry.stamp)
}

/// [`event_id`] of the change stamped `stamp`.
fn stamp_event_id(stamp: &Stamp) -> String {
    format!("{}-{}-{}", stamp.hlc, stamp.node, stamp.epoch.to_hex())
}

/// The `X-Kimmy-Event-Id` of a batch: the `eventId` of its first event, empty for none. A document event's is its stamp's; a
/// `conflictResolved` event's is the id of its record, the same whichever member's entry carried it.
fn first_event_id(events: &[Value]) -> String {
    events.first().and_then(|e| e["eventId"].as_str()).unwrap_or_default().to_string()
}

/// `HMAC-SHA256(secret, timestamp || "." || body)`, hex.
///
/// The timestamp is inside the signature so a captured delivery cannot be
/// replayed later with a fresh one — signing the body alone would leave the
/// timestamp free to change.
pub fn sign(secret: &str, timestamp_ms: u64, body: &str) -> String {
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::Sha256;

    let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(secret.as_bytes())
        .expect("HMAC accepts a key of any length");
    mac.update(timestamp_ms.to_string().as_bytes());
    mac.update(b".");
    mac.update(body.as_bytes());
    mac.finalize().into_bytes().iter().map(|b| format!("{b:02x}")).collect()
}

/// One subscription, as the dispatcher needs it.
struct Job {
    id: String,
    url: String,
    secret: String,
    /// The names, kept alongside the derived id: every delivered event carries
    /// them, so a receiver fed by several subscriptions can route without
    /// parsing anything out of the URL it registered.
    database: String,
    collection: String,
    collection_id: u64,
    operations: Vec<String>,
    /// Optional server-side filter predicate evaluated before delivery.
    filter: Option<crate::event_filter::EventFilter>,
    /// The filter takes more than there was room for beside those of the others, so it is in memory
    /// only while the batch of this subscription is planned: [`job_again`] reads it for that.
    filter_apart: bool,
    /// Maximum consecutive delivery failures before giving up (`None` = retry forever).
    max_attempts: Option<u32>,
    /// Optional collection in `database` where dead-lettered events are written.
    dead_letter_collection: Option<String>,
    /// Optional resolved semantic subscription specification.
    semantic: Option<ResolvedSemantic>,
    /// Derived shadow collection id (`{coll}.__vectors`) when `semantic` is active and
    /// `operations` includes `semanticMatch`.
    shadow_id: Option<kimmy_core::CollectionId>,
    /// `receiverToken: true`: the receiver keeps a token, and N2 holds.
    keeps_token: bool,
}

/// The registry, or `None` when no subscription has ever been registered here
/// and so there is no collection yet. Any other failure is an error: it is not
/// an empty registry.
fn registry(
    engine: &kimmy_storage::Engine,
) -> kimmy_storage::Result<Option<kimmy_storage::CollectionMeta>> {
    match engine.get_collection(WEBHOOKS_DB, WEBHOOKS_COLLECTION) {
        Ok(meta) => Ok(Some(meta)),
        Err(kimmy_storage::StorageError::Core(kimmy_core::Error::CollectionNotFound {
            ..
        })) => Ok(None),
        Err(e) => Err(e),
    }
}

/// Registered subscriptions by state, counted from the registry at the moment
/// of asking: what `kimmy_webhook_subscriptions` reads at every scrape
/// (ADR-187).
///
/// Counted by the `state` field alone, so a record the dispatcher cannot load
/// is still counted, as active: it is registered, and not being delivered is
/// a fault, not a reason to vanish from the count. A record that cannot be
/// decoded at all is counted as `unreadable` rather than failing the count,
/// so one bad record cannot take the whole page down with it. A registry
/// that cannot be read is an error, and fails the scrape.
///
/// What stalls a subscription this member delivers is counted in the same
/// walk, from the two maps the listing reads (`waitingOn`, `unreachable`),
/// and only for a record that stands: a removed subscription keeps its entry
/// there until the next pass, and is counted no longer than it is listed.
///
/// Off the async worker: any principal with a webhook grant can add
/// subscriptions, so the walk is as long as a client makes it (ADR-153).
pub fn subscription_counts(
    state: &crate::state::AppState,
) -> kimmy_storage::Result<SubscriptionCounts> {
    // Taken before the walk, so that no lock the dispatcher takes is held over it.
    let waiting: BTreeSet<String> = state.webhook_waits.lock().keys().cloned().collect();
    let unreachable: BTreeSet<String> = state.webhook_unreachable.lock().keys().cloned().collect();
    kimmy_storage::blocking(|| {
        let mut counts = SubscriptionCounts::default();
        let Some(meta) = registry(&state.engine)? else {
            return Ok(counts);
        };
        // For a scrape of `/metrics`, which is a request.
        // No record is decoded: a filter decoded for each of many scrapes at one time ended a
        // small member.
        state.engine.for_each_body_or_unreadable(
            &meta,
            kimmy_storage::WalkScope::Request,
            |_key, body| {
                let Some(record) = body.and_then(decodable) else {
                    counts.unreadable += 1;
                    return Ok(true);
                };
                counts.active += 1;
                if let Ok(id) = record.get_str("_id") {
                    counts.waiting += u64::from(waiting.contains(id));
                    counts.unreachable += u64::from(unreachable.contains(id));
                }
                Ok(true)
            },
        )?;
        Ok(counts)
    })
}

/// The record of `body`, where all of its BSON values can be read without decoding into a
/// [`bson::Document`].
pub(crate) fn readable_body(body: &[u8]) -> Option<&bson::RawDocument> {
    fn reads(value: bson::RawBsonRef) -> bool {
        match value {
            bson::RawBsonRef::Document(of) => all(of),
            bson::RawBsonRef::Array(of) => of.into_iter().all(|value| value.is_ok_and(reads)),
            bson::RawBsonRef::JavaScriptCodeWithScope(code) => all(code.scope),
            _ => true,
        }
    }
    fn all(record: &bson::RawDocument) -> bool {
        record.iter().all(|field| field.is_ok_and(|(_, value)| reads(value)))
    }
    let record = bson::RawDocument::from_bytes(body).ok()?;
    all(record).then_some(record)
}

/// Whether a raw `_id` field is a valid [`kimmy_core::DocId`] type (matching
/// [`kimmy_core::DocId::try_from_bson`] without heap allocation).
fn valid_raw_id(id: bson::RawBsonRef<'_>) -> bool {
    match id {
        bson::RawBsonRef::ObjectId(_)
        | bson::RawBsonRef::String(_)
        | bson::RawBsonRef::Int32(_)
        | bson::RawBsonRef::Int64(_)
        | bson::RawBsonRef::Binary(_) => true,
        bson::RawBsonRef::Decimal128(d) => {
            kimmy_core::DocId::try_from_bson(&bson::Bson::Decimal128(d)).is_ok()
        }
        _ => false,
    }
}

/// The record of `body`, where all of it can be read and its `_id` is a valid
/// [`kimmy_core::DocId`]: what decoding it asks, without what it takes.
pub(crate) fn decodable(body: &[u8]) -> Option<&bson::RawDocument> {
    readable_body(body).filter(|record| record.get("_id").ok().flatten().is_some_and(valid_raw_id))
}

/// [`subscription_counts`]' answer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SubscriptionCounts {
    pub active: u64,
    /// Records that do not decode as a document.
    pub unreadable: u64,
    /// Those this member sends nothing because it lacks a write their receiver
    /// was shown ([`Wait`]). Active as well.
    pub waiting: u64,
    /// Those whose endpoint did not take this member's last delivery
    /// ([`Unreachable`]). Active as well, and one can be waiting too.
    pub unreachable: u64,
}

/// The job that a registry record describes, or `None` for one that is skipped. A filter that takes
/// more than `room` is left out ([`Job::filter_apart`]), and is not made where its values alone do.
fn job_of(document: &Document, room: usize) -> Option<Job> {
    let (Ok(id), Ok(url), Ok(secret), Ok(db), Ok(coll)) = (
        document.get_str("_id"),
        document.get_str("url"),
        document.get_str("secret"),
        document.get_str("database"),
        document.get_str("collection"),
    ) else {
        return None;
    };
    // Derived rather than stored, so a collection dropped and recreated
    // under the same name keeps working — ids come from the name (ADR-031).
    let collection_id = kimmy_core::ids::CollectionId::derive(db, coll).0;
    let operations: Vec<String> = document
        .get_array("operations")
        .map(|a| a.iter().filter_map(|v| v.as_str().map(str::to_string)).collect())
        .unwrap_or_default();
    // One that is not counted is kept whatever the others take.
    let room = room.max(LIGHT_BYTES - 1);
    let mut filter_apart = false;
    let filter = match document.get("filter") {
        Some(raw @ bson::Bson::Document(_)) if kimmy_query::budget::kept_bytes(raw) > room => {
            filter_apart = true;
            None
        }
        Some(bson::Bson::Document(raw)) => {
            match crate::event_filter::EventFilter::from_document(raw) {
                Ok(parsed) => {
                    filter_apart = parsed.held_bytes() > room;
                    (!filter_apart).then_some(parsed)
                }
                Err(err) => {
                    warn!(
                        subscription = %id,
                        error = %err.message,
                        "a webhook registry record has an invalid filter; it is skipped"
                    );
                    return None;
                }
            }
        }
        None => None,
        Some(_) => {
            warn!(
                subscription = %id,
                "a webhook registry record has a non-document filter; it is skipped"
            );
            return None;
        }
    };
    let max_attempts = match document.get("maxAttempts") {
        None => None,
        Some(_) => match crate::webhooks::stored_max_attempts(document) {
            Some(n) => Some(n),
            None => {
                warn!(
                    subscription = %id,
                    "a webhook registry record has an invalid maxAttempts; it is skipped"
                );
                return None;
            }
        },
    };
    let dead_letter_collection = match document.get("deadLetterCollection") {
        None => None,
        Some(bson::Bson::String(s)) => Some(s.clone()),
        Some(_) => {
            warn!(
                subscription = %id,
                "a webhook registry record has a non-string deadLetterCollection; it is skipped"
            );
            return None;
        }
    };
    let semantic = match document.get("semantic") {
        Some(bson::Bson::Document(raw)) => match ResolvedSemantic::from_bson_doc(raw) {
            Ok(parsed) => Some(parsed),
            Err(err) => {
                warn!(
                    subscription = %id,
                    error = %err.message,
                    "a webhook registry record has an invalid semantic spec; it is skipped"
                );
                return None;
            }
        },
        None => None,
        Some(_) => {
            warn!(
                subscription = %id,
                "a webhook registry record has a non-document semantic spec; it is skipped"
            );
            return None;
        }
    };
    let shadow_id =
        (semantic.is_some() && operations.iter().any(|o| o == SEMANTIC_MATCH)).then(|| {
            kimmy_core::ids::CollectionId::derive(db, &kimmy_core::vector_meta::shadow_name(coll))
        });
    Some(Job {
        id: id.to_string(),
        url: url.to_string(),
        secret: secret.to_string(),
        database: db.to_string(),
        collection: coll.to_string(),
        collection_id,
        operations,
        filter,
        filter_apart,
        max_attempts,
        dead_letter_collection,
        semantic,
        shadow_id,
        keeps_token: document.get_bool("receiverToken").unwrap_or(false),
    })
}

/// Every subscription the dispatcher can deliver.
///
/// **A read that fails is an error, not an empty list** (ADR-187): an empty
/// list here wrote a backlog of 0 and reset the dispatcher's age, a healthy
/// value after a read that saw nothing. **One record that does not decode is
/// not a failed read**: it is skipped with a warning naming its key, and every
/// other subscription still loads. The scrape counts it as `unreadable`. A
/// record missing a field is still skipped, silently; that is a delivery
/// defect of its own and is not changed here.
///
/// A walk of the registry: the dispatcher calls it inside the plan's
/// `blocking` (ADR-199).
///
/// Read by the door of what follows the log, as the rest of the pass is (ADR-303).
fn load_jobs(state: &SharedState) -> kimmy_storage::Result<Vec<Job>> {
    let Some(meta) = registry(&state.engine)? else {
        return Ok(Vec::new());
    };
    let mut jobs: Vec<Job> = Vec::new();
    // As much as the filters may take that are registered here. A larger peer can have let in more,
    // and what an earlier release let in stands: those are read again when their job has its turn.
    let mut room = state.filter_memory().of_webhooks();
    state.engine.for_each_flushed_doc_or_undecodable(
        &meta,
        kimmy_storage::WalkScope::Background,
        |key, document| {
            let Some(document) = document else {
                let key: String = key.iter().map(|b| format!("{b:02x}")).collect();
                warn!(record = %key, "a webhook registry record does not decode; it is skipped");
                return Ok(true);
            };
            if let Some(job) = job_of(&document, room) {
                room -= job.filter.as_ref().map_or(0, |filter| counted(filter.held_bytes()));
                jobs.push(job);
            }
            Ok(true)
        },
    )?;
    let mut standing = Vec::with_capacity(jobs.len());
    for job in jobs {
        let id = kimmy_core::DocId::String(job.id.clone());
        if state.engine.with_body(&meta, &id, |body| body.is_some())? {
            standing.push(job);
        }
    }
    Ok(standing)
}

/// The job of `id` as its record is now, for one whose filter was not kept ([`Job::filter_apart`]).
fn job_again(state: &SharedState, id: &str) -> kimmy_storage::Result<Option<Job>> {
    let Some(meta) = registry(&state.engine)? else { return Ok(None) };
    let document =
        state.engine.flushed_document(&meta, &kimmy_core::DocId::String(id.to_string()))?;
    let job = document.as_ref().and_then(|document| job_of(document, usize::MAX));
    Ok(job.map(|job| Job { filter_apart: true, ..job }))
}

/// The batch planned last needs its filter no more: let it go if it was not one to keep.
fn let_filter_go(planned: &mut [Planned]) {
    if let Some(last) = planned.last_mut().filter(|last| last.job.filter_apart) {
        last.job.filter = None;
    }
}

/// Where a scanned window ended: the oplog's end, or the last entry it examined.
/// Every entry from where it began through there was looked at, wanted or not.
fn window_end(window: &kimmy_storage::OplogWindow) -> WindowEnd {
    if window.exhausted {
        return WindowEnd::Exhausted;
    }
    match window.entries.last() {
        Some(last) if last.stamp.hlc <= window.scanned_to => WindowEnd::Through(last.stamp),
        Some(last) => {
            WindowEnd::Through(Stamp::new(window.scanned_to, last.stamp.node, last.stamp.epoch))
        }
        // An empty window that is not the tail cannot be: nothing was examined, so
        // nothing is claimed.
        None => WindowEnd::Before(Stamp::new(Hlc::ZERO, NodeId::from_bytes([0; 16]), Epoch::ZERO)),
    }
}

/// Raise `progress`, for every origin in `cap`, to the lower of the cap (the
/// witnessed vector of the pass's one read, before the window was scanned) and
/// where the window ended, and never lower anything: the same rule as ADR-082's
/// for a sync window, through the same function. The cap is the vector `behind`
/// was asked of: ONE VECTOR, so a place carried forward is never left behind at
/// an origin the next pass would read again for nothing.
fn carry_forward(progress: &mut VersionVector, cap: &VersionVector, end: WindowEnd) {
    progress.merge(&coverage_up_to(cap, end));
}

/// A subscription with a batch ready to go out.
struct Planned {
    job: Job,
    /// The place planned from, to be advanced once the batch lands.
    progress: VersionVector,
    /// The cap: the witnessed vector of the pass's one read, taken **before the window
    /// was scanned**, and how far the pass got through that window: once the batch
    /// lands, every origin is raised to the lower of the two (see `carry_forward`).
    /// For `EventsNotRetained` to a receiver with no token, the place it stands for
    /// instead, an earlier pass's cap where this is a retry ([`ReadAgainPlace`]).
    cap: VersionVector,
    through: WindowEnd,
    delivery: Delivery,
    /// Events in the batch — the count `DispatchOutcome` and the metrics report.
    events: usize,
    /// For a subscription with no token: `told`, as its record keeps it once the delivery is accepted. What the records
    /// already told, or the T of a drop's `invalidate` this delivery carries. Unused for a keeping receiver, whose
    /// token carries it.
    ended_through: Option<Hlc>,
    /// For a subscription with no token: what its record keeps of the span once the delivery is accepted ([`SpanTold`]):
    /// what the records already told, or what the `invalidate` this delivery carries told. Unused for a keeping receiver,
    /// whose token carries it.
    span: SpanTold,
    /// For a subscription with no token: the span before any leading `invalidate` in this batch,
    /// kept when giving up via `maxAttempts` so an unaccepted `StateApplied` notice is not lost.
    prior_span: SpanTold,
    /// Whether this subscription may drain another window within the same tick once this
    /// delivery is accepted and its progress recorded.
    may_continue: bool,
    /// Number of windows scanned in Phase 1 (coalesced quiet/filtered windows plus this batch)
    /// to charge against [`Limits::max_rounds_per_tick`].
    rounds_used: usize,
    /// When set, this delivery is a `vectorConfigChanged` invalidate for a semantic webhook;
    /// once accepted, record this fingerprint in `__webhook_progress` so the invalidate is not
    /// re-sent on subsequent ticks until the subscription is updated.
    semantic_invalidated_fp: Option<u64>,
    /// Semantic vector sets included in this delivery, recorded in [`Backoff`] once accepted.
    emitted_semantic_sets: Vec<VectorSetKey>,
}

/// The `to` token's size, estimated before the batch is chosen: a token over every origin it can carry, for the
/// payload cap's reserve, with the JSON of `from` and `to` around it. `span` is what the token can carry of the span: the
/// most a delivery of this pass can tell ([`Pays::told`]).
fn estimated_to(
    state: &SharedState,
    job: &Job,
    from: &FromToken,
    progress: &VersionVector,
    cap: &VersionVector,
    span: &SpanTold,
) -> usize {
    let mut delivered = progress.clone();
    delivered.merge(cap);
    let mut h = from.h.clone();
    h.merge(&delivered);
    let stamp = stamp_for(state, from, &delivered);
    keeping_token(state, job, stamp, delivered, h, Some(Hlc::MAX), Some(Hlc::MAX), span).len()
        + r#","from":"","to":"""#.len()
}

/// A keeping delivery: the events `assembled` chose, `from` what the receiver is believed to hold, `to` a token for
/// where they lead. Its delivered vector is the place planned from with each event's stamp, carried forward under the
/// cap as far as the window was gone through; its H joins each event's term; its chain's `lowest` takes theirs
/// (starting again after a read-again).
///
/// **`to` takes its cap ONLY from the plan's lowering.** The place planned from is the token's vector lowered to the
/// cap, each event is at or below the cap, and the carry-forward is under it, so `to` is under the cap with no
/// second cap of its own. The lowering shows only through `to`: a second cap here, origin by origin, would hide a
/// plan that was not lowered.
fn keeping_delivery(
    state: &SharedState,
    job: &Job,
    from: &FromToken,
    assembled: Assembled,
    progress: &VersionVector,
    cap: &VersionVector,
    through: WindowEnd,
) -> Delivery {
    let mut delivered = progress.clone();
    for stamp in &assembled.stamps {
        delivered.observe(*stamp);
    }
    carry_forward(&mut delivered, cap, through);
    let mut h = from.h.clone();
    h.merge(&assembled.h);
    // A frame that opens with a read-again, the lost receiver's or the span's notice (`assembled.told`), starts the chain
    // again, as that read-again does alone.
    let reads_again = assembled.told.is_some();
    let kept = if reads_again { None } else { from.lowest };
    let lowest = match (kept, assembled.lowest) {
        (Some(kept), Some(new)) => Some(kept.min(new)),
        (kept, new) => kept.or(new),
    };
    // A frame that opens with a read-again is stamped as that read-again is alone: from the top of the cap, not from
    // its last event, so a rewind of what the receiver reads again is seen by the token.
    let stamp = match assembled.stamps.last() {
        _ if reads_again => told_stamp(state, from),
        Some(last) => *last,
        None => stamp_for(state, from, &delivered),
    };
    let span = assembled.told.as_ref().unwrap_or(&from.span);
    let to = keeping_token(state, job, stamp, delivered.clone(), h, lowest, from.told, span);
    let first_event_id = first_event_id(&assembled.events);
    let body = keeping_envelope(&job.id, &from.belief.holds, &to, &assembled.events);
    Delivery {
        body,
        stamps: assembled.stamps,
        first_event_id,
        keeping: Some(KeepingSend {
            to,
            delivered,
            belief: from.belief.clone(),
            place_delivered: from.delivered.clone(),
            place_ended_through: from.place.is_none().then_some(from.told).flatten(),
            boundary: from.boundary,
            empty: false,
        }),
        dead_letter_events: assembled.dead_letter_events,
    }
}

/// A keeping receiver refused a delivery with `412`, naming `named`. Not a failure of the endpoint and no backoff:
/// this member records what was named, heard now, and plans from it at its next pass. `none` keeps the place, and
/// the next delivery opens with one read-again from an empty `from`. A token this member cannot read, or another
/// subscription's, is a failed delivery, under backoff, logged once.
fn heard_named(
    state: &SharedState,
    plan: &Planned,
    named: String,
    backoff: &mut Backoff,
    outcome: &mut DispatchOutcome,
    local_oks: &mut u64,
    local_faults: &mut u64,
) {
    use kimmy_storage::class_step;
    let keeping =
        plan.delivery.keeping.as_ref().expect("only a keeping delivery is answered with a token");
    let heard_ms = kimmy_storage::physical_now_ms() as i64;
    let (belief, delivered) = if named == HOLDS_NONE {
        let belief = Belief { holds: String::new(), place: keeping.belief.place.clone(), heard_ms };
        (belief, keeping.place_delivered.clone())
    } else {
        match decode_token(&plan.job.id, &named) {
            Some(token) => {
                let delivered = token.issued.map(|issued| issued.delivered).unwrap_or_default();
                (Belief { holds: named.clone(), place: named, heard_ms }, delivered)
            }
            None => {
                class_step::remote_fault();
                backoff.failed(&plan.job.id);
                state.metrics.record_webhook_delivery(false, plan.events);
                outcome.failed += 1;
                if first_report(&plan.job.id, "named") {
                    warn!(
                        subscription = %plan.job.id,
                        url = %plan.job.url,
                        "a webhook receiver refused a delivery naming a token this member cannot read, or another \
                         subscription's; a failed delivery"
                    );
                }
                return;
            }
        }
    };
    match record_keeping(state, &plan.job.id, &belief, &delivered, keeping.boundary) {
        Ok(()) => {
            *local_oks += 1;
            class_step::ok();
        }
        Err(e) => {
            warn!(subscription = %plan.job.id, error = %e, "could not record webhook progress");
            *local_faults += 1;
            class_step::local_fault();
        }
    }
    backoff.succeeded(&plan.job.id);
    outcome.refused += 1;
    debug!(subscription = %plan.job.id, holds_none = belief.holds.is_empty(), "a webhook receiver named the token it holds");
}

/// Run one dispatcher tick over every subscription this node owns.
///
/// Executes an initial round across all owned subscriptions, then continues
/// draining subscriptions that made strict forward progress and still have work
/// remaining, bounded by [`Limits::max_rounds_per_tick`] per subscription and
/// [`Limits::tick_drain_budget`] wall-clock time across the tick, yielding
/// between rounds so other runtime tasks and sibling subscriptions are not
/// starved.
pub async fn dispatch_tick(
    state: &SharedState,
    client: &reqwest::Client,
    policy: &EgressPolicy,
    me: NodeId,
    members: &BTreeSet<NodeId>,
    backoff: &mut Backoff,
    limits: Limits,
) -> DispatchOutcome {
    let owners = crate::ownership::Owners::over_set(me, members.clone());
    dispatch_tick_owned(state, client, policy, &owners, backoff, limits).await
}

/// Why a round stopped early, if it did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StopReason {
    /// Round completed normally.
    None,
    /// Node is shutting down or test `stop_after_accept` hook stopped early: do not record a cycle.
    Silent,
    /// Round aborted early on a local fault (`load_jobs` or `write_the_rewind`): record a bad
    /// cycle only if no local steps succeeded across the tick.
    LocalFault,
}

/// Result of one single plan-deliver-apply round.
struct RoundReport {
    outcome: DispatchOutcome,
    /// Subscriptions that made strict forward progress and still have more work
    /// ahead in the oplog, eligible for a follow-up round in the same tick.
    more_work: std::collections::HashSet<String>,
    /// Number of windows scanned in this round per subscription that wants to continue.
    rounds_consumed: std::collections::HashMap<String, usize>,
    /// Whether the round ended early and how the caller should report `class_step::cycle`.
    stop_reason: StopReason,
    local_faults: u64,
    local_oks: u64,
    read_failed: bool,
    /// Max backlog (ms) measured across subscriptions in this round that are NOT
    /// continuing into a follow-up round, carried across rounds of the same tick
    /// so draining healthy subscriptions never hides a stalled sibling's backlog.
    stalled_backlog_ms: u64,
    /// Max backlog (ms) across all subscriptions measured in this round.
    backlog_ms: u64,
}

/// [`dispatch_tick`], asking `owners` which subscriptions this member delivers.
pub async fn dispatch_tick_owned(
    state: &SharedState,
    client: &reqwest::Client,
    policy: &EgressPolicy,
    owners: &crate::ownership::Owners,
    backoff: &mut Backoff,
    limits: Limits,
) -> DispatchOutcome {
    use kimmy_storage::class_step;
    let max_rounds = limits.max_rounds_per_tick.max(1);
    let max_skip_windows = max_rounds.min(MAX_SKIP_WINDOWS_PER_ROUND);
    let started = std::time::Instant::now();
    let tick_deadline = started + limits.tick_drain_budget;
    let mut total = DispatchOutcome::default();
    let mut total_local_faults = 0u64;
    let mut total_local_oks = 0u64;
    let mut rounds_used: std::collections::HashMap<String, usize> =
        std::collections::HashMap::new();
    let mut round_budgets: Option<std::collections::HashMap<String, usize>> = None;
    let mut carried_backlog_ms = 0u64;
    let mut any_read_failed = false;

    loop {
        let round = dispatch_round_owned(
            state,
            client,
            policy,
            owners,
            backoff,
            limits,
            round_budgets.as_ref(),
            max_skip_windows,
            Some(tick_deadline),
        )
        .await;
        total.delivered += round.outcome.delivered;
        total.failed += round.outcome.failed;
        total.skipped_not_owner += round.outcome.skipped_not_owner;
        total.skipped_backoff += round.outcome.skipped_backoff;
        total.refused += round.outcome.refused;
        total.dead_lettered += round.outcome.dead_lettered;
        total.dropped += round.outcome.dropped;
        total_local_faults += round.local_faults;
        total_local_oks += round.local_oks;
        any_read_failed |= round.read_failed;

        match round.stop_reason {
            StopReason::Silent => return total,
            StopReason::LocalFault => {
                class_step::cycle(total_local_faults > 0 && total_local_oks == 0);
                return total;
            }
            StopReason::None => {}
        }

        carried_backlog_ms = carried_backlog_ms.max(round.stalled_backlog_ms);
        if !any_read_failed {
            let effective_backlog_ms = carried_backlog_ms.max(round.backlog_ms);
            state.metrics.set_webhook_backlog(effective_backlog_ms / 1_000);
        }

        let mut next_budgets = std::collections::HashMap::new();
        for id in round.more_work {
            let consumed = round.rounds_consumed.get(&id).copied().unwrap_or(1);
            let count = rounds_used.entry(id.clone()).or_insert(0);
            *count += consumed;
            if *count < max_rounds {
                next_budgets.insert(id, max_rounds - *count);
            }
        }
        if next_budgets.is_empty() || std::time::Instant::now() >= tick_deadline {
            break;
        }
        round_budgets = Some(next_budgets);
        tokio::task::yield_now().await;
    }

    class_step::cycle(total_local_faults > 0 && total_local_oks == 0);
    total
}

/// Run one dispatch pass over every subscription this node owns.
///
/// Exposed rather than buried in the loop so a test can drive a single pass
/// deterministically instead of sleeping and hoping.
///
/// Three phases, and the split is deliberate: **plan** serially, **deliver**
/// concurrently under a bound, **apply** serially. Every engine read and write
/// is in a serial phase, so two subscriptions can never race each other's
/// progress records, and only the network call — the slow part, and the part a
/// dead endpoint stalls — overlaps.
pub async fn dispatch_once(
    state: &SharedState,
    client: &reqwest::Client,
    policy: &EgressPolicy,
    me: NodeId,
    members: &BTreeSet<NodeId>,
    backoff: &mut Backoff,
    limits: Limits,
) -> DispatchOutcome {
    let owners = crate::ownership::Owners::over_set(me, members.clone());
    dispatch_once_owned(state, client, policy, &owners, backoff, limits).await
}

/// [`dispatch_once`], asking `owners` which subscriptions this member delivers:
/// the live members that may own webhooks by what they say about themselves,
/// which leaves out one that is catching up (ADR-201).
pub async fn dispatch_once_owned(
    state: &SharedState,
    client: &reqwest::Client,
    policy: &EgressPolicy,
    owners: &crate::ownership::Owners,
    backoff: &mut Backoff,
    limits: Limits,
) -> DispatchOutcome {
    let round =
        dispatch_round_owned(state, client, policy, owners, backoff, limits, None, 1, None).await;
    match round.stop_reason {
        StopReason::Silent => return round.outcome,
        StopReason::LocalFault => {
            kimmy_storage::class_step::cycle(round.local_faults > 0 && round.local_oks == 0);
            return round.outcome;
        }
        StopReason::None => {}
    }
    if !round.read_failed {
        state.metrics.set_webhook_backlog(round.backlog_ms / 1_000);
    }
    kimmy_storage::class_step::cycle(round.local_faults > 0 && round.local_oks == 0);
    round.outcome
}

/// One plan-deliver-apply round over either all owned subscriptions (`round_budgets == None`)
/// or the subset eligible for a follow-up drain round within the same tick, coalescing up to
/// `max_skip_windows` consecutive quiet/filtered windows into one progress or coverage write.
#[allow(clippy::too_many_arguments)]
async fn dispatch_round_owned(
    state: &SharedState,
    client: &reqwest::Client,
    policy: &EgressPolicy,
    owners: &crate::ownership::Owners,
    backoff: &mut Backoff,
    limits: Limits,
    round_budgets: Option<&std::collections::HashMap<String, usize>>,
    max_skip_windows: usize,
    tick_deadline: Option<std::time::Instant>,
) -> RoundReport {
    use kimmy_storage::class_step::{self, Phase};
    let mut outcome = DispatchOutcome::default();
    let mut planned: Vec<Planned> = Vec::new();
    let mut more_work: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut rounds_consumed: std::collections::HashMap<String, usize> =
        std::collections::HashMap::new();
    // The class's heartbeat for this pass (ADR-213): what it did locally, so a
    // pass that failed locally and succeeded at nothing is a bad cycle, and how
    // many subscriptions it owns. Wait for read room in `WriterGate` so queued
    // HTTP traffic does not count against `LOCAL_BOUND`, then enter `Local` once
    // the pass starts reading.
    let mut local_faults = 0u64;
    let mut local_oks = 0u64;

    // The backlog, gathered as the pass already walks the registry rather
    // than recomputed on every `/metrics` scrape. The subscription counts are
    // read at the scrape instead (ADR-187).
    let mut sub_backlogs: Vec<(String, u64)> = Vec::new();
    let now_ms = kimmy_storage::physical_now_ms();

    // --- Phase 1: plan, serially -------------------------------------------
    // Any read in the plan that failed. The pass still delivers what it could
    // plan, but it reports neither a backlog nor progress: a subscription whose
    // read failed was not measured, and a backlog without it would be a
    // healthy value after a failed read (ADR-187).
    let mut read_failed = false;
    // The pass reads each registration whole, so it waits for the room that the longest of them
    // takes, before anything else: a filter read here while others read one ended a small member.
    // A registry that cannot be read is for the plan below to report.
    class_step::phase(Phase::WriterGate);
    let mut room = match registry(&state.engine) {
        Ok(Some(meta)) => {
            crate::webhooks::room_for_longest(state, &meta, kimmy_storage::WalkScope::Background)
                .await
                .unwrap_or(None)
        }
        _ => None,
    };
    class_step::phase(Phase::Local);
    // Off the async worker, whole (ADR-199): the registry, each
    // subscription's progress and its oplog window are walks, subscriptions
    // are a client's to add, and the plan awaits nothing, so one hand-off
    // covers it.
    let stop_reason = kimmy_storage::blocking(|| {
        // The test switch fails this step **without calling the backend**.
        let loaded = if class_step::test_fail_step(class_step::Class::Webhooks) {
            Err(kimmy_storage::StorageError::Transaction("test fail step".into()))
        } else {
            load_jobs(state).and_then(|jobs| Ok((jobs, state.engine.rewind_origin()?)))
        };
        let (jobs, own) = match loaded {
            Ok(loaded) => loaded,
            Err(kimmy_storage::StorageError::Stopping(reason)) => {
                debug!(%reason, "webhook dispatch ended: this node is shutting down");
                return StopReason::Silent;
            }
            Err(e) => {
                // Nothing is written: no backlog and no progress, so the
                // dispatcher's age goes on rising until a pass can read the
                // registry again. No owner check ran, so `owned` keeps its last
                // value; the caller reports a bad cycle if nothing succeeded in
                // this tick.
                warn!(
                    error = %e,
                    "could not read the webhook registry, or whether this database was rewound; nothing was dispatched"
                );
                local_faults += 1;
                class_step::local_fault();
                return StopReason::LocalFault;
            }
        };
        // **The rewind's document**, before the loop over the subscriptions: so before the question who owns one, and
        // once a pass. A member that delivers none of them still leaves it for the member that does. Where it cannot be
        // written, NOTHING is sent this pass: a receiver told of this store's rewind by this member alone would hold a
        // mark that no other member can recognise. One warning, not one for each subscription; the next pass tries again.
        match write_the_rewind(state) {
            Ok(()) => {}
            Err(kimmy_storage::StorageError::Stopping(reason)) => {
                debug!(%reason, "webhook dispatch ended: this node is shutting down");
                return StopReason::Silent;
            }
            Err(e) => {
                warn!(
                    error = %e,
                    "could not leave the other members the document of this database's rewind; nothing was dispatched"
                );
                local_faults += 1;
                class_step::local_fault();
                return StopReason::LocalFault;
            }
        }
        // Kept to the end of the plan only where a record is read whole again in it.
        if !jobs.iter().any(|job| job.filter_apart) {
            room = None;
        }
        let live: std::collections::HashSet<&str> = jobs.iter().map(|j| j.id.as_str()).collect();
        backoff.prune(&live);
        for job in &jobs {
            if backoff.sync_config(&job.id, &job.url, job.max_attempts) {
                state.webhook_unreachable.lock().remove(&job.id);
            }
        }
        state.webhook_waits.lock().retain(|id, _| live.contains(id.as_str()));
        state.webhook_unreachable.lock().retain(|id, _| live.contains(id.as_str()));
        state.webhook_drop_holds.lock().retain(|id, _| live.contains(id.as_str()));
        state.webhook_read_again_places.lock().retain(|id, _| live.contains(id.as_str()));
        let progress_coll_id =
            kimmy_core::ids::CollectionId::derive(WEBHOOKS_DB, PROGRESS_COLLECTION);
        let mut owned_jobs = 0u64;
        // A read or a record write that fails ends this subscription's pass with nothing sent for it: the node's stop
        // ends the whole pass quietly, any other error is a local fault, and the subscription is not measured.
        macro_rules! or_skip {
            ($label:lifetime, $subscription:expr, $read:expr, $what:literal) => {
                match $read {
                    Ok(read) => read,
                    Err(kimmy_storage::StorageError::Stopping(reason)) => {
                        debug!(%reason, "webhook dispatch ended: this node is shutting down");
                        return StopReason::Silent;
                    }
                    Err(e) => {
                        warn!(subscription = %$subscription, error = %e, $what);
                        read_failed = true;
                        local_faults += 1;
                        class_step::local_fault();
                        continue $label;
                    }
                }
            };
        }
        'jobs: for mut job in jobs {
            let_filter_go(&mut planned);
            // A beat per subscription planned: a plan over a great many is long
            // and must not read as stuck.
            class_step::beat();
            if !owners.owns_subscription(&job.id) {
                // A member that does not deliver the subscription waits for nothing on its behalf.
                state.webhook_waits.lock().remove(&job.id);
                state.webhook_unreachable.lock().remove(&job.id);
                state.webhook_drop_holds.lock().remove(&job.id);
                state.webhook_read_again_places.lock().remove(&job.id);
                if round_budgets.is_none() {
                    outcome.skipped_not_owner += 1;
                }
                continue 'jobs;
            }
            owned_jobs += 1;
            let sub_window_budget = match round_budgets {
                Some(budgets) => match budgets.get(&job.id) {
                    Some(&remaining) => remaining.min(max_skip_windows).max(1),
                    None => continue 'jobs,
                },
                None => max_skip_windows.max(1),
            };
            if job.filter_apart {
                // The record as it is now, whole: a change since the list was read is as good as one
                // before it, and no batch is planned from half of each.
                let again = or_skip!(
                    'jobs,
                    job.id,
                    job_again(state, &job.id),
                    "could not read a webhook's filter; nothing is sent for the subscription this pass"
                );
                let Some(again) = again else { continue 'jobs };
                job = again;
                if backoff.sync_config(&job.id, &job.url, job.max_attempts) {
                    state.webhook_unreachable.lock().remove(&job.id);
                }
            }

            // **T and visible physicals**: what this member holds of the collection's removals,
            // replacements, and served physical intervals, read FIRST in the subscription's pass,
            // ahead of the token's verdict and the window. Read after the window, a drop or flip
            // applied in between would be told before an entry of its life the window never saw.
            // A failed read sends nothing for the subscription this pass: no plan is made without
            // knowing what is owed.
            let view = match state.engine.webhook_collection_view(&job.database, &job.collection) {
                Ok(view) => view,
                Err(kimmy_storage::StorageError::Stopping(reason)) => {
                    debug!(%reason, "webhook dispatch ended: this node is shutting down");
                    return StopReason::Silent;
                }
                Err(e) => {
                    warn!(subscription = %job.id, error = %e, "could not read a collection's removal time");
                    read_failed = true;
                    local_faults += 1;
                    class_step::local_fault();
                    continue;
                }
            };
            let removal = view.removal;
            let removal_reason = view.cause.invalidate_reason();
            let verdict_collection =
                view.visible_id.unwrap_or(kimmy_core::CollectionId(job.collection_id));
            let physical_ids = view.physical_ids();
            // **What this member holds at or below T, above its version vector** (hold (a)): the collection's changes
            // under a held mark, which a window may start above and a caught-up pass reads no window for. Read AFTER T,
            // so nothing of the ended life can come after it, and BEFORE the cap (the token's one read, or the
            // tokenless read of the witnessed vector): a change not marked now is under the version vector now, so
            // under the cap, and the window answers for it. Read after the cap, a cover landing in between would take
            // the mark while the cap did not hold the change, and the drop would be told past it. What the subscription
            // takes of the log is the job's alone, so it is asked here, for either kind of receiver, and only the
            // stamps are kept.
            let keeps = job.keeps_token;
            let shadow_id = job.shadow_id;
            let taken = |e: &OplogEntry| {
                if shadow_id.is_some_and(|sid| {
                    e.collection == sid && matches!(e.kind, OpKind::Insert | OpKind::Replace)
                }) {
                    return true;
                }
                if keeps {
                    taken_for_keeping_matching(e, |e| view.matches_entry(e), &job.operations)
                } else {
                    wanted_matching(e, |e| view.matches_entry(e), &job.operations)
                }
            };
            let held_below_t = match removal {
                kimmy_storage::RemovalTime::Complete(t) => {
                    state.engine.held_stamps_through(&physical_ids, t, taken)
                }
                kimmy_storage::RemovalTime::Nothing | kimmy_storage::RemovalTime::Pending(_) => {
                    Ok(Vec::new())
                }
            };
            let held_below_t = match held_below_t {
                Ok(held) => held,
                Err(kimmy_storage::StorageError::Stopping(reason)) => {
                    debug!(%reason, "webhook dispatch ended: this node is shutting down");
                    return StopReason::Silent;
                }
                Err(e) => {
                    warn!(subscription = %job.id, error = %e, "could not read the changes held below a collection's removal");
                    read_failed = true;
                    local_faults += 1;
                    class_step::local_fault();
                    continue;
                }
            };

            // **A receiver that keeps a token:** the pass starts from the token it is believed to hold, not from the
            // records: ONE verdict on it (the one read, the refusals, N1), N1's wait answered first (E4), then a
            // refusal, which tells the receiver to read again (E3) from this member's present place.
            let mut keeping = if job.keeps_token {
                #[cfg(test)]
                if let Some(hook) = &backoff.before_read {
                    hook();
                }
                match start_from_token(state, &job, verdict_collection, &removal, own) {
                    Ok(KeepingStart::Waits) => continue,
                    Ok(KeepingStart::Refused(refused, mut from, not_waited_for)) => {
                        // The read-again is a delivery to the receiver, so it waits for the subscription's backoff as
                        // a change does: a receiver that does not answer is not dialled again at every pass. Nothing
                        // is recorded and the verdict is read afresh each pass, so the refusal stands and the
                        // read-again goes at the first pass after the backoff ends.
                        if !backoff.ready(&job.id) {
                            outcome.skipped_backoff += 1;
                            continue;
                        }
                        // The read-again's place is this member's present place under the cap: the cap itself, which
                        // the next pass asks `behind` of (ONE VECTOR). Below it, at an origin where the witnessed
                        // vector is above the version vector, the next pass would read what it holds only as state
                        // again, and a window of entries none wanted would stall it.
                        let present = from.cap.clone();
                        let reason = match refused {
                            // `HeldSpan` and `BelowTheFloor` never reach here: the webhook's verdict does not answer a
                            // span held as state (the notice tells it, below), and [`start_from_token`] answers the
                            // floor with T's judgement. The arms stay for the match.
                            ResumeRefusal::HeldSpan => {
                                kimmy_storage::InvalidateReason::StateApplied.as_str()
                            }
                            ResumeRefusal::Rewound
                            | ResumeRefusal::Collected
                            | ResumeRefusal::BelowTheFloor => EVENTS_NOT_RETAINED,
                        };
                        debug!(subscription = %job.id, ?refused, reason, "a webhook's token is refused here; its receiver is told to read again");
                        // The read-again pays the span its pass reads, and takes the fresh arrival boundary, after the
                        // backoff check and before it is sent.
                        let pays = or_skip!('jobs,
                            job.id,
                            pays_of(
                                state,
                                &job,
                                &from.delivered,
                                &from.span,
                                behind_a_told_drop(&removal, from.told),
                                &from.rewinds
                            ),
                            "could not read the state this member holds without its changes"
                        );
                        or_skip!('jobs,
                            job.id,
                            take_boundary(state, &job, &mut from),
                            "could not record a webhook's arrival boundary"
                        );
                        // Nothing waits, so the subscription's status names nobody: this line alone says whose writes
                        // the receiver's new copy may lack.
                        if !not_waited_for.is_empty() {
                            info!(
                                subscription = %job.id,
                                lacks = %named(&not_waited_for),
                                "a webhook's receiver was not told of a rewind yet, so it is told to read again now, while \
                                 this member lacks writes of these nodes; a write of theirs that comes later is sent"
                            );
                        }
                        planned.push(read_again(state, job, &from, present, reason, &pays));
                        continue;
                    }
                    Ok(KeepingStart::Plan(from)) => {
                        #[cfg(test)]
                        if let Some(hook) = &backoff.after_read {
                            hook();
                        }
                        Some(from)
                    }
                    Err(kimmy_storage::StorageError::Stopping(reason)) => {
                        debug!(%reason, "webhook dispatch ended: this node is shutting down");
                        return StopReason::Silent;
                    }
                    Err(e) => {
                        warn!(
                            subscription = %job.id,
                            error = %e,
                            "could not read where a webhook's receiver stands, or record its arrival boundary"
                        );
                        read_failed = true;
                        local_faults += 1;
                        class_step::local_fault();
                        continue;
                    }
                }
            } else {
                None
            };

            // **The cap**: the witnessed vector of the pass's one read. Nothing above it is planned, and ONE VECTOR
            // answers both `behind` and the carry-forward (WH-53).
            //
            // A keeping subscription's cap is its one read's (`resume_verdict`'s). **V1:** it plans from the token's
            // vector lowered, origin by origin, to the cap, its own token too, so a change the token covers and this
            // member lacks is in a later window. The lowering is kept only in the `to` of an accepted send (which
            // follows the plan): until one is accepted, the receiver holds the old token, nothing of this member's
            // has reached it, and each pass lowers afresh. A first delivery's place is V1-W's, already under the
            // cap.
            //
            // A tokenless subscription reads the cap here, BEFORE the window (as the version vector was read before,
            // and for the same reason: an entry appended between this read and the scan is above it, so it stays
            // uncovered and is delivered by a later pass), after its records, and plans from V1-W's place under it.
            //
            // **Coverage:** a token's place is its delivered vector JOINED with what quiet passes covered of
            // it ([`FromToken::coverage`]), then lowered to the cap. So E3 below reads the joined place: coverage can
            // spare a read-again, never cause one.
            //
            // **A tokenless pass for a subscription that lists `outReplaced` plans below the place at its own origins** where
            // another member's record stands above what this member's own does ([`told_here_at_own_origins`]): the same rule
            // a token's takeover keeps ([`keep_own_observations_owed`]).
            let mut tokenless_covered_elsewhere = VersionVector::new();
            let (mut progress, cap, told, union, span, rewinds) = match keeping.as_ref() {
                Some(from) if from.place.is_some() => (
                    from.planned_place(),
                    from.cap.clone(),
                    from.told,
                    VersionVector::new(),
                    from.span.clone(),
                    from.rewinds.clone(),
                ),
                Some(from) => (
                    from.planned_place(),
                    from.cap.clone(),
                    from.told,
                    from.union.clone(),
                    from.span.clone(),
                    from.rewinds.clone(),
                ),
                None => {
                    let records = match progress_records(state, &job.id, own) {
                        Ok(records) => records,
                        // The node is stopping: the pass ends quietly, planning nothing from records it did not
                        // finish reading.
                        Err(kimmy_storage::StorageError::Stopping(reason)) => {
                            debug!(%reason, "webhook dispatch ended: this node is shutting down");
                            return StopReason::Silent;
                        }
                        // Not measured, and not planned: a lower place than the truth sends again what was sent.
                        Err(e) => {
                            warn!(subscription = %job.id, error = %e, "could not read a subscription's progress");
                            read_failed = true;
                            local_faults += 1;
                            class_step::local_fault();
                            continue;
                        }
                    };
                    #[cfg(test)]
                    if let Some(hook) = &backoff.before_cap_read {
                        hook();
                    }
                    let cap = match state.engine.witnessed_vector() {
                        Ok(cap) => cap,
                        Err(e) => {
                            warn!(subscription = %job.id, error = %e, "could not read this node's witnessed vector");
                            read_failed = true;
                            local_faults += 1;
                            class_step::local_fault();
                            continue;
                        }
                    };
                    #[cfg(test)]
                    if let Some(hook) = &backoff.after_cap_read {
                        hook();
                    }
                    // **V1-W**: this member's own record, raised by another's lowered to the cap only where it has
                    // none, or that record covers its own record's stamp. `told` is the records', and the id of a
                    // read-again or a drop's `invalidate` names the stored union. So is what the receiver was told of
                    // the span.
                    let place = records.place(&cap);
                    let place = if lists_out_replaced(&job.operations) {
                        let own = records.own.as_ref().map(|(own, _)| {
                            if records.before_a_rewind { own.meet(&cap) } else { own.clone() }
                        });
                        let registered = match registered_of(state, &job.id) {
                            Ok(registered) => registered,
                            Err(kimmy_storage::StorageError::Stopping(reason)) => {
                                debug!(%reason, "webhook dispatch ended: this node is shutting down");
                                return StopReason::Silent;
                            }
                            Err(e) => {
                                warn!(subscription = %job.id, error = %e, "could not read when a subscription was registered");
                                read_failed = true;
                                local_faults += 1;
                                class_step::local_fault();
                                continue;
                            }
                        };
                        let (lowered, elsewhere) = told_here_at_own_origins(
                            state.engine.node_id(),
                            place,
                            own.as_ref(),
                            &registered,
                        );
                        tokenless_covered_elsewhere = elsewhere;
                        lowered
                    } else {
                        place
                    };
                    let told = told_since_a_rewind(
                        records.ended_through,
                        &removal,
                        !records.before_a_rewind,
                    );
                    (place, cap, told, records.union, records.span, records.rewinds)
                }
            };
            // **What the place covers by another member's account** ([`FromToken::covered_elsewhere`]): a document entry at or below
            // it is delivered, whatever this member's own place says, and a write lost to a swap is not.
            let covered_elsewhere_through = match keeping.as_ref() {
                Some(from) => from.covered_elsewhere.clone(),
                None => tokenless_covered_elsewhere,
            };
            let covered_elsewhere = |e: &OplogEntry| {
                e.kind != OpKind::OutReplaced
                    && covered_elsewhere_through.get(e.stamp.origin()) >= e.stamp.hlc
            };
            // **The span, read AFTER the cap** (see [`pays_of`]): what this pass owes the receiver of the state this
            // member holds with no change of its own, and what it will have been told once an `invalidate` that pays it
            // is accepted. Read before anything moves `progress`: the place the receiver stands at is what was planned
            // from. A keeping receiver whose own removal of the collection is not yet through what it was told of marks
            // the token of every read-again it is sent "tell the drop again".
            //
            // **It reads the place unlowered:** the receiver stands at what the others' account passes as well as at what this member
            // planned from, and a state this member has told is not owed again because the plan went below it.
            let standing = {
                let mut place = progress.clone();
                place.merge(&covered_elsewhere_through);
                place
            };
            let pays = or_skip!('jobs,
                job.id,
                pays_of(
                    state,
                    &job,
                    &standing,
                    &span,
                    keeping.is_some() && behind_a_told_drop(&removal, told),
                    &rewinds
                ),
                "could not read the state this member holds without its changes"
            );
            // A receiver that holds none is owed a read-again, which pays the span itself.
            let lost = keeping.as_ref().is_some_and(FromToken::lost);
            // **The drop's `invalidate`, owed**: T is complete here, and above `told` or below the refused token's
            // chain `lowest` ([`owes_the_drop`]).
            let owed_drop = owes_the_drop(&removal, told, keeping.as_ref());
            // **Semantic vector-config / model change invalidation:**
            // Only invalidate when the collection still exists and no collection drop is owed or
            // pending, so a dropped collection drains pre-drop history and emits `CollectionDropped`
            // rather than falsely emitting `vectorConfigChanged`.
            if let Some(config_fp) = job.semantic.as_ref().map(|s| s.config_fingerprint)
                && view.visible_id.is_some()
                && owed_drop.is_none()
                && !matches!(removal, kimmy_storage::RemovalTime::Pending(_))
            {
                if view.vector_fingerprint != Some(config_fp) {
                    let already_notified = or_skip!('jobs,
                        job.id,
                        semantic_invalidated_for(state, &job.id),
                        "could not read semantic webhook invalidation status"
                    );
                    if already_notified == Some(config_fp) {
                        continue 'jobs;
                    }
                    if !backoff.ready(&job.id) {
                        outcome.skipped_backoff += 1;
                        continue 'jobs;
                    }
                    debug!(
                        subscription = %job.id,
                        "a collection's vector configuration changed; invalidating semantic webhook"
                    );
                    planned.push(semantic_config_invalidate(
                        state,
                        job,
                        config_fp,
                        keeping.as_ref(),
                        progress,
                        cap,
                        told,
                        &span,
                    ));
                    continue 'jobs;
                } else {
                    // Collection matches `config_fp` again (e.g., reverted config or updated):
                    // clear any persisted invalidation marker so a future change re-fires cleanly.
                    or_skip!('jobs,
                        job.id,
                        clear_semantic_invalidated(state, &job.id),
                        "could not clear semantic webhook invalidation status"
                    );
                }
            }
            // **The notice** (see [`SpanDue`]): the span is owed, and nothing else that is owed pays it. A receiver that
            // holds none is sent a read-again that pays it, and the drop's `invalidate`, where it is owed, pays it too.
            let notice_owed = owed_drop.is_none() && !lost && !pays.due.is_empty();
            // **Hold (a), asked of the held list**: the first change at or below T the drop's `invalidate` waits for,
            // wherever the window starts and whether or not there is one. The same tests as the window's search below:
            // taken (asked as the list was read), not told past, above the place, at or below T, and the cap no part of
            // it.
            let waits_for = |held: &Stamp, t: Hlc| {
                told.is_none_or(|told| held.hlc > told)
                    && progress.get(held.origin()) < held.hlc
                    && covered_elsewhere_through.get(held.origin()) < held.hlc
                    && held.hlc <= t
            };
            let waited_for = owed_drop
                .and_then(|t| held_below_t.iter().copied().find(|held| waits_for(held, t)));
            // **Hold (a)'s status**, set and ended HERE alone: the first of those changes that stands ABOVE the cap, so
            // that cannot be sent yet. A cover can leave the mark of a change the cap now holds: the event still waits for
            // that one, which goes first, but nothing holds it back, and the status does not name it.
            let held_back = owed_drop.and_then(|t| {
                held_below_t
                    .iter()
                    .copied()
                    .find(|held| waits_for(held, t) && held.hlc > cap.get(held.origin()))
            });
            note_drop_hold(state, &job.id, now_ms, held_back);
            // `behind` answers "from where must I read", which is the same question anti-entropy asks of a peer.
            // `None` means the place already covers everything this node held at the cap: it is caught up, and there
            // is nothing to read or deliver. **The owed test is asked ahead of this early `continue`**, only to decide
            // whether there is anything to do: a removal by a page's sweep appends nothing, so a caught-up
            // subscription is still owed the drop's `invalidate`. While hold (a) holds that event, there is nothing to
            // do here either.
            let behind = progress.behind(&cap);
            if behind.is_none() && (owed_drop.is_none() || waited_for.is_some()) {
                // Nothing new: a receiver that holds none still gets its read-again.
                let reason = kimmy_storage::InvalidateReason::StateApplied.as_str();
                if let Some(keeping) = keeping.as_mut().filter(|k| k.lost()) {
                    // It waits for the subscription's backoff, as a change does below. The receiver still holds none,
                    // so the read-again is owed again at the next pass, and goes at the first one after the backoff
                    // ends.
                    if !backoff.ready(&job.id) {
                        outcome.skipped_backoff += 1;
                        continue;
                    }
                    or_skip!('jobs,
                        job.id,
                        take_boundary(state, &job, keeping),
                        "could not record a webhook's arrival boundary"
                    );
                    planned.push(read_again(state, job, keeping, progress, reason, &pays));
                    continue;
                }
                // **The notice, alone** (see [`SpanDue`]): the place is carried as far as the pass looked, which is the
                // cap, and the receiver is told to read again. It waits for the backoff as a read-again does.
                if notice_owed {
                    if !backoff.ready(&job.id) {
                        outcome.skipped_backoff += 1;
                        continue;
                    }
                    debug!(subscription = %job.id, "a webhook's receiver is told of state held without its changes");
                    planned.push(match keeping.as_mut() {
                        Some(keeping) => {
                            or_skip!('jobs,
                                job.id,
                                take_boundary(state, &job, keeping),
                                "could not record a webhook's arrival boundary"
                            );
                            read_again(state, job, keeping, progress, reason, &pays)
                        }
                        None => bare_read_again(job, reason, progress, cap, &union, told, &pays),
                    });
                    continue;
                }
                // **The empty delivery:** nothing to send, and the token may still be old where what was scanned from it
                // is not. Here no window was read: the scan is the token's coverage.
                if let Some(keeping) = keeping.as_ref()
                    && sends_empty_delivery(
                        keeping,
                        &keeping.coverage,
                        &job,
                        backoff,
                        limits,
                        now_ms,
                    )
                {
                    planned.push(empty_delivery(state, job, keeping, &keeping.coverage));
                }
                continue;
            }

            // Backoff is checked after the progress read but before the oplog scan
            // and the delivery. Reading a small system collection is not what one
            // dead endpoint must not cost the others; dialling it is.
            if !backoff.ready(&job.id) {
                // Counted as backlog even though the scan is skipped: a
                // subscription is only in backoff because a delivery carrying
                // events just failed, so it is precisely the one falling behind.
                // The resume point's age is the honest approximation available
                // without reading the oplog.
                if let Some(from) = behind {
                    sub_backlogs.push((job.id.clone(), now_ms.saturating_sub(from.wall_ms)));
                }
                outcome.skipped_backoff += 1;
                continue;
            }
            // **Caught up, and the drop's `invalidate` owed**: everything at or below the cap is delivered, so nothing
            // at or below T under it is left to go first, and there is no window to read. Nothing at or below T is held
            // above it either (`waited_for`). The event goes alone; its `to` is the place. (A receiver that holds none
            // is told to read again by it.)
            let Some(from) = behind else {
                let Some(t) = owed_drop.filter(|_| waited_for.is_none()) else { continue };
                debug!(subscription = %job.id, %t, "a collection's removal is told to a webhook's receiver");
                planned.push(match keeping.as_mut() {
                    Some(keeping) => {
                        or_skip!('jobs,
                            job.id,
                            take_boundary(state, &job, keeping),
                            "could not record a webhook's arrival boundary"
                        );
                        drop_notice(state, job, keeping, progress, t, removal_reason, &pays)
                    }
                    None => bare_drop_notice(
                        job,
                        progress,
                        cap,
                        WindowEnd::Exhausted,
                        &union,
                        told,
                        t,
                        removal_reason,
                        &pays,
                    ),
                });
                continue;
            };

            let mut current_from = from;
            let mut skipped_windows: usize = 0;
            let skip_progress_coll = (job.database != WEBHOOKS_DB).then_some(progress_coll_id);
            'windows: loop {
                let from = current_from;
                #[cfg(test)]
                if let Some(hook) = &backoff.before_scan {
                    hook();
                }
                // What this node applied, and nothing its log keeps only for a peer.
                //
                // **A lowered pass passes what cannot be owed without counting it.** Where this member plans below another
                // member's place at its own origins ([`FromToken::covered_elsewhere`]), the read starts at the first of its own
                // entries, which can be the start of the retained log. An entry the place stands above, or a document entry of
                // its own the others' account covers, is not owed whatever follows ([`owed`] asks both), so it is passed
                // over, and the window holds 256 that are not: the log is read in one window, not a window a pass.
                //
                // **Internal progress records are also skipped without consuming window capacity** for non-system
                // subscriptions: otherwise >= 256 quiet subscriptions writing to `__kimmy.__webhook_progress` would
                // fill each other's 256-row windows and enter a self-amplifying write loop on idle ticks.
                //
                // **The document of a change is held where [`assemble`] needs it**: for a receiver that keeps a token, for
                // a filter on more than the `_id`, and for a dead letter. What the subscription does not take is counted
                // without it, and so is what its place covers, as the entry that the window begins with: were its bytes
                // counted, a large one would end each window right behind it. An entry of vectors is scored from what it
                // holds, and a lost write is in no other place.
                let shows = job.keeps_token
                    || job.dead_letter_collection.is_some()
                    || job.filter.as_ref().is_some_and(|filter| !filter.reads_only_id());
                let has_elsewhere = !covered_elsewhere_through.is_empty();
                let read = state.engine.entries_for_delivery_passing(
                    from,
                    kimmy_storage::WindowRoom { entries: BATCH * 4, bytes: WINDOW_BYTES },
                    kimmy_storage::WalkScope::Background,
                    |stamp| has_elsewhere && progress.get(stamp.origin()) >= stamp.hlc,
                    |entry| {
                        skip_progress_coll.is_some_and(|id| entry.collection == id)
                            || (has_elsewhere && covered_elsewhere(entry))
                    },
                    |entry| {
                        !entry.kind.is_document()
                            || shadow_id == Some(entry.collection)
                            || (shows
                                && taken(entry)
                                && progress.get(entry.stamp.origin()) < entry.stamp.hlc)
                    },
                );
                let window = match read {
                    Ok(window) => window,
                    // The node is stopping: the pass ends quietly, and the next
                    // start's delivers what this one did not.
                    Err(kimmy_storage::StorageError::Stopping(reason)) => {
                        debug!(%reason, "webhook dispatch ended: this node is shutting down");
                        return StopReason::Silent;
                    }
                    Err(e) => {
                        warn!(subscription = %job.id, error = %e, "could not read the oplog for a subscription");
                        read_failed = true;
                        local_faults += 1;
                        class_step::local_fault();
                        continue 'jobs;
                    }
                };
                #[cfg(test)]
                WINDOWS.with(|windows| {
                    let bytes = window.entries.iter().flat_map(|e| &e.body).map(Vec::len).sum();
                    let read = (job.id.clone(), window.entries.len(), bytes);
                    windows.borrow_mut().push(read);
                });
                #[cfg(test)]
                if keeping.is_some()
                    && let Some(hook) = backoff.after_window.take()
                {
                    hook();
                }
                // **E3's first test**: the events this subscription still needs may have been collected. No member stops
                // a subscription for that (E1): where, at some origin, what retention has removed there, capped at the
                // cap, is above the place planned from, the receiver is told to read again, and delivery goes on from
                // the present place under the cap.
                //
                // - **Per origin, capped**: an entry held above the cap (under `Hold`) that retention removed is not owed
                //   by this pass, whose place there is lowered to the cap; and an origin nothing was removed from owes
                //   nothing. The coarse horizon (one stamp against the lowest behind component) answered neither.
                // - **Read after the window, never before it** (fault 18, plan 4.2). A retention pass that committed
                //   between a record read first and the window took what the window then never saw, and the place passed
                //   it in silence. Read after, a pass made before the window is in the record, and one made after it took
                //   nothing the window did not already hold.
                // - **One read-again, alone.** A keeping receiver is sent ONE conditional `invalidate`,
                //   `EventsNotRetained`, from the token it is believed to hold, `to` the present place under the cap. A
                //   receiver with no token is sent one bare `invalidate`, and once it accepts it the record moves to the
                //   place the event stands for: the cap of the pass that first planned it, kept for its retries, which its
                //   id names ([`ReadAgainPlace`]). What lies at or below that place is covered by the receiver's read, not
                //   sent. It counts as no event delivered, and stops nothing.
                // - A store an earlier build collected has its record seeded once with the coarse horizon at every origin
                //   it holds (`seed_collected_if_untracked`), which would cost one needless read-again here; 0.62.0 is a
                //   wipe, so no such store reaches it.
                let collected = match state.engine.oplog_collected() {
                    Ok(collected) => collected,
                    Err(e) => {
                        warn!(subscription = %job.id, error = %e, "could not read what retention has collected");
                        read_failed = true;
                        local_faults += 1;
                        class_step::local_fault();
                        continue 'jobs;
                    }
                };
                if collected.iter().any(|(origin, removed)| {
                    removed.min(cap.get(origin))
                        > progress.get(origin).max(covered_elsewhere_through.get(origin))
                }) {
                    debug!(subscription = %job.id, "a webhook's events were collected; its receiver is told to read again");
                    planned.push(match keeping.as_mut() {
                        Some(from) => {
                            or_skip!('jobs,
                                job.id,
                                take_boundary(state, &job, from),
                                "could not record a webhook's arrival boundary"
                            );
                            read_again(state, job, from, cap, EVENTS_NOT_RETAINED, &pays)
                        }
                        None => {
                            let place = read_again_place(state, &job.id, &union, cap);
                            bare_collected_read_again(job, progress, place, &union, told, &pays)
                        }
                    });
                    continue 'jobs;
                }
                #[cfg(test)]
                if let Some(hook) = &backoff.after_scan {
                    hook();
                }
                // Where the window ended: the oplog's end, or the last entry it examined.
                // Every entry from `from` through there was looked at, wanted or not.
                let mut end = window_end(&window);
                let (exhausted, scanned_to) = (window.exhausted, window.scanned_to);
                let mut scanned = window.entries;
                // ONE predicate for the backlog count and the batch: wanted, not covered, and stamped at or below the
                // cap at its origin. An entry above the cap arrived after the one read: a later pass, whose cap holds
                // it, sends it. (An entry another member's write superseded is skipped in storage, K1.)
                //
                // A keeping subscription's document entries are judged on the name SENT, after the read: they are taken
                // here whatever their kind ([`taken_for_keeping`]), and what `assemble` leaves out by its list is covered
                // with the batch, so `taken` and this count stay one count.
                //
                // **Rule 1**: THE FILTER IS `told` ALONE, in this ONE predicate, for either kind of receiver. An entry
                // stamped at or below the removal time the receiver was told of is never sent (the one exception to
                // at-least-once: it would put a removed document back into a copy just read again). It is covered as an
                // entry that is not wanted is.
                let untold = |e: &OplogEntry| told.is_none_or(|told| e.stamp.hlc > told);
                let owed = |e: &&OplogEntry| {
                    taken(e)
                        && untold(e)
                        && progress.get(e.stamp.origin()) < e.stamp.hlc
                        && !covered_elsewhere(e)
                        && e.stamp.hlc <= cap.get(e.stamp.origin())
                };
                // **A write into a stage that this member's view did not classify waits for the stage's binding.** The view
                // matches an entry of a stage only once the binding of that stage is in effect here, so a write that was made
                // where the name answers from the stage (above its binding), and that reached this member first, is not
                // wanted by the view, and a place that passes it would cover it for good: the binding, when it comes, finds
                // `told` at its own time and owes no `invalidate`. So the window is cut before such a write, and the place
                // goes no further, until the binding reaches this member or the stage is gone.
                //
                // The stages are read AFTER the window, so a stage that landed between the view and the cap is in the list.
                // A stage's own creator's writes below its binding (or with none in effect) are its staging writes and never
                // wait: they are never the name's, and an `$out` in flight holds nothing back. A write the old owner's account covers
                // is not waited for, as it is not owed ([`owed`]): the read passes it over before this sees it, and this keeps the
                // two lists of what a pass holds the same.
                let stages = if scanned.is_empty() {
                    Vec::new()
                } else {
                    or_skip!('jobs,
                        job.id,
                        state.engine.webhook_standing_stages(&job.database, &job.collection),
                        "could not read the stages of a subscription's collection"
                    )
                };
                let taken_if_bound = |e: &OplogEntry| {
                    if keeps {
                        taken_for_keeping_matching(e, |_| true, &job.operations)
                    } else {
                        wanted_matching(e, |_| true, &job.operations)
                    }
                };
                let waiting = scanned.iter().position(|e| {
                    waits_for_a_binding(e, &stages, &physical_ids)
                        && taken_if_bound(e)
                        && untold(e)
                        && progress.get(e.stamp.origin()) < e.stamp.hlc
                        && !covered_elsewhere(e)
                        && e.stamp.hlc <= cap.get(e.stamp.origin())
                });
                let held_at: Option<Hlc> = waiting.map(|at| {
                    let held = scanned[at].stamp;
                    debug!(subscription = %job.id, entry = %stamp_event_id(&held), "a write into a replacement collection waits for its binding to reach this member");
                    sub_backlogs
                        .push((job.id.clone(), now_ms.saturating_sub(held.hlc.wall_ms)));
                    end = WindowEnd::Before(held);
                    scanned.truncate(at);
                    held.hlc
                });
                let undelivered_wanted = scanned.iter().filter(owed).count();
                let mut batch: Vec<OplogEntry> = scanned.iter().filter(owed).cloned().collect();
                let mut drop_held = false;
                // **The drop's `invalidate`: ORDER, NOT OMISSION** (rules 2 and 3, hold (a); the ONE site of the cut, T).
                // While it is owed:
                // - every wanted, undelivered entry at or below T under the cap goes FIRST, in the window's order: the
                //   batch is cut at T, so entries on both sides of it never share a delivery;
                // - then the `invalidate`, ALONE, once the scan has gone past every stamp at T's `Hlc` (or reached the
                //   log's end) and found no wanted, undelivered entry at or below T, asked WITHOUT the cap (hold (a)): an
                //   entry held above the cap at or below T is waited for, since `told` would filter it for good once told;
                // - then what is above T. While the event waits, nothing above T goes, and the place moves no further than
                //   the first wanted entry above T.
                if let Some(t) = owed_drop {
                    batch.retain(|e| e.stamp.hlc <= t);
                    if batch.is_empty() {
                        let held = scanned
                            .iter()
                            .find(|e| {
                                taken(e)
                                    && untold(e)
                                    && progress.get(e.stamp.origin()) < e.stamp.hlc
                                    && !covered_elsewhere(e)
                                    && e.stamp.hlc <= t
                            })
                            .map(|e| e.stamp);
                        // A window cut at a write that waits for its binding was scanned only below that write.
                        let past = held_at.map_or(exhausted || scanned_to > t, |at| at > t);
                        if let Some(at) = scanned.iter().position(|e| owed(&e) && e.stamp.hlc > t) {
                            end = WindowEnd::Before(scanned[at].stamp);
                            scanned.truncate(at);
                        }
                        // The window's search sees only what the window scanned: the held list answers for what stands below
                        // where it started.
                        let held = held.or(waited_for);
                        drop_held = held.is_some();
                        if held.is_none() && past {
                            // The place, carried over what this window scanned short of what still goes after the event.
                            let mut place = progress.clone();
                            for entry in &scanned {
                                if entry.stamp.hlc <= cap.get(entry.stamp.origin()) {
                                    place.observe(entry.stamp);
                                }
                            }
                            carry_forward(&mut place, &cap, end);
                            debug!(subscription = %job.id, %t, "a collection's removal is told to a webhook's receiver");
                            planned.push(match keeping.as_mut() {
                                Some(keeping) => {
                                    or_skip!('jobs,
                                        job.id,
                                        take_boundary(state, &job, keeping),
                                        "could not record a webhook's arrival boundary"
                                    );
                                    drop_notice(
                                        state,
                                        job,
                                        keeping,
                                        place,
                                        t,
                                        removal_reason,
                                        &pays,
                                    )
                                }
                                None => bare_drop_notice(
                                    job,
                                    place.clone(),
                                    place,
                                    WindowEnd::Exhausted,
                                    &union,
                                    told,
                                    t,
                                    removal_reason,
                                    &pays,
                                ),
                            });
                            continue 'jobs;
                        }
                    }
                }

                if batch.is_empty()
                    && let Some(keeping) = keeping.as_mut()
                {
                    // A keeping receiver's place moves only with a delivery: no heartbeat writes it. A receiver that holds
                    // none still gets its read-again.
                    let reason = kimmy_storage::InvalidateReason::StateApplied.as_str();
                    if keeping.lost() {
                        or_skip!('jobs,
                            job.id,
                            take_boundary(state, &job, keeping),
                            "could not record a webhook's arrival boundary"
                        );
                        planned.push(read_again(state, job, keeping, progress, reason, &pays));
                        continue 'jobs;
                    }
                    // **The scan:** the place planned from (the token joined with its coverage, under the
                    // cap), with every entry this window examined at or below the cap, carried forward as far as the
                    // window went (as the tokenless heartbeat below carries its place).
                    let mut scan = progress.clone();
                    for entry in &scanned {
                        if entry.stamp.hlc <= cap.get(entry.stamp.origin()) {
                            scan.observe(entry.stamp);
                        }
                    }
                    carry_forward(&mut scan, &cap, end);
                    // **The notice, alone** (see [`SpanDue`]): the receiver is told, and its place is the scan, as far as the
                    // pass looked. A first delivery is owed it too.
                    if notice_owed {
                        debug!(subscription = %job.id, "a webhook's receiver is told of state held without its changes");
                        or_skip!('jobs,
                            job.id,
                            take_boundary(state, &job, keeping),
                            "could not record a webhook's arrival boundary"
                        );
                        planned.push(read_again(state, job, keeping, scan, reason, &pays));
                        continue 'jobs;
                    }
                    // **The empty delivery:** the token is moved by an empty delivery where it is old and the scan is not.
                    if sends_empty_delivery(keeping, &scan, &job, backoff, limits, now_ms) {
                        planned.push(empty_delivery(state, job, keeping, &scan));
                        continue 'jobs;
                    }
                    let can_skip_more =
                        !exhausted && held_at.is_none() && !drop_held && scan != progress;
                    if can_skip_more
                        && skipped_windows + 1 < sub_window_budget
                        && tick_deadline.is_none_or(|d| std::time::Instant::now() < d)
                        && let Some(next_from) = scan.behind(&cap)
                    {
                        progress = scan;
                        current_from = next_from;
                        skipped_windows += 1;
                        class_step::beat();
                        continue 'windows;
                    }
                    // **Coverage:** otherwise the scan is recorded as this token's coverage in this member's own record, with
                    // the boundary in force, so the next pass, here or on another member, plans from it and does
                    // not scan it again: at once where this window stopped short of the cap (or coalesced prior quiet
                    // windows), else on the heartbeat.
                    let reached_cap = cap.iter().all(|(origin, hlc)| scan.get(origin) >= hlc);
                    let due = if skipped_windows > 0 {
                        Ok(true)
                    } else {
                        coverage_due(
                            state,
                            &job.id,
                            &keeping.belief.place,
                            now_ms,
                            limits.progress_heartbeat,
                            keeping.rewrote_record,
                            reached_cap,
                        )
                    };
                    match due {
                        Ok(false) => {}
                        Ok(true) => match record_keeping_with(
                            state,
                            &job.id,
                            &keeping.belief,
                            &keeping.delivered,
                            keeping.boundary,
                            Some((keeping.belief.place.as_str(), &scan)),
                            // A first delivery's rewrite keeps the registration's baseline, as `take_boundary` does
                            keeping.place.is_none().then_some(keeping.told).flatten(),
                        ) {
                            Ok(()) => {
                                local_oks += 1;
                                class_step::ok();
                                if can_skip_more {
                                    more_work.insert(job.id.clone());
                                    rounds_consumed.insert(job.id.clone(), skipped_windows + 1);
                                }
                            }
                            Err(e) => {
                                warn!(subscription = %job.id, error = %e, "could not record a webhook's coverage");
                                local_faults += 1;
                                class_step::local_fault();
                            }
                        },
                        Err(kimmy_storage::StorageError::Stopping(reason)) => {
                            debug!(%reason, "webhook dispatch ended: this node is shutting down");
                            return StopReason::Silent;
                        }
                        Err(e) => {
                            warn!(subscription = %job.id, error = %e, "could not read a webhook's own progress record");
                            local_faults += 1;
                            class_step::local_fault();
                        }
                    }
                    continue 'jobs;
                }
                if batch.is_empty() {
                    // Nothing here was this subscription's — every entry belonged to
                    // another collection or another operation. Progress still advances
                    // over them, because deciding an entry is not yours *is* the work,
                    // and a position that never moves is one the retention horizon
                    // eventually overtakes. A webhook on a quiet collection in a busy
                    // database would otherwise be told to read again for events
                    // it was never going to be sent.
                    //
                    // Safe by construction: `scanned` is contiguous from `from`, and
                    // nothing in it matched `wanted`, so nothing deliverable is being
                    // stepped over.
                    //
                    // **Idle/tail windows wait on the heartbeat; full unwanted windows
                    // drain immediately.** Recording progress is itself a write, so an
                    // idle subscription whose window reached the end of the oplog writes
                    // at most once per `Limits::DEFAULT_PROGRESS_HEARTBEAT` (60 s) — and
                    // never twice in a row — rather than chasing its own progress writes.
                    // A full unwanted window that stops short of the tail (`!exhausted`)
                    // cannot wait on the heartbeat without falling behind sustained write
                    // traffic, so it advances immediately, coalescing consecutive quiet
                    // windows per round and continuing across bounded rounds in a tick.
                    //
                    // **The notice, alone** (see [`SpanDue`]): the receiver is told, and the record moves as far as the
                    // pass looked (what it scanned at or below the cap), as the heartbeat below carries it.
                    if notice_owed {
                        let mut place = progress.clone();
                        for entry in &scanned {
                            if entry.stamp.hlc <= cap.get(entry.stamp.origin()) {
                                place.observe(entry.stamp);
                            }
                        }
                        carry_forward(&mut place, &cap, end);
                        debug!(subscription = %job.id, "a webhook's receiver is told of state held without its changes");
                        let reason = kimmy_storage::InvalidateReason::StateApplied.as_str();
                        planned.push(bare_read_again(
                            job,
                            reason,
                            place.clone(),
                            place,
                            &union,
                            told,
                            &pays,
                        ));
                        continue 'jobs;
                    }
                    let full_unwanted_window = !exhausted && held_at.is_none() && !drop_held;
                    let stale = skipped_windows > 0
                        || full_unwanted_window
                        || (now_ms.saturating_sub(from.wall_ms)
                            >= limits.progress_heartbeat.as_millis() as u64
                            && !(matches!(end, WindowEnd::Exhausted)
                                && backoff.wrote_within(&job.id, limits.progress_heartbeat)));
                    if stale {
                        let before_progress = progress.clone();
                        // Only what was scanned at or below the cap: above it, an entry this pass does not plan.
                        for entry in &scanned {
                            if entry.stamp.hlc <= cap.get(entry.stamp.origin()) {
                                progress.observe(entry.stamp);
                            }
                        }
                        // And every origin the window did not mention: the whole window
                        // was looked at, so each is as far on as the window reached,
                        // and not past the cap.
                        carry_forward(&mut progress, &cap, end);
                        let can_skip_more = full_unwanted_window && progress != before_progress;
                        if can_skip_more
                            && skipped_windows + 1 < sub_window_budget
                            && tick_deadline.is_none_or(|d| std::time::Instant::now() < d)
                            && let Some(next_from) = progress.behind(&cap)
                        {
                            current_from = next_from;
                            skipped_windows += 1;
                            class_step::beat();
                            continue 'windows;
                        }
                        match record_progress(state, &job.id, &progress, told, &span) {
                            Ok(()) => {
                                backoff.note_wrote(&job.id);
                                local_oks += 1;
                                class_step::ok();
                                if can_skip_more {
                                    more_work.insert(job.id.clone());
                                    rounds_consumed.insert(job.id.clone(), skipped_windows + 1);
                                }
                            }
                            Err(e) => {
                                warn!(subscription = %job.id, error = %e, "could not record webhook progress");
                                local_faults += 1;
                                class_step::local_fault();
                            }
                        }
                    }
                    continue 'jobs;
                }

                // **An `invalidate` in front of the batch,** for either kind of receiver: the read-again a receiver that holds
                // none is owed, or the span's notice. It pays the span (`pays`), and the delivery's `to` carries what it told.
                // It is a read-again, so the fresh arrival boundary is taken before the batch is judged by it.
                let leads = lost || notice_owed;
                let reason = kimmy_storage::InvalidateReason::StateApplied.as_str();
                let first = if !leads {
                    Vec::new()
                } else if let Some(from) = keeping.as_mut() {
                    or_skip!('jobs,
                        job.id,
                        take_boundary(state, &job, from),
                        "could not record a webhook's arrival boundary"
                    );
                    vec![keeping_read_again_event(&job, from, reason, &pays)]
                } else {
                    vec![bare_read_again_event(&job, reason, &union, &pays)]
                };
                let frame = keeping.as_ref().map(|from| KeepingFrame {
                    reserve: from.belief.holds.len()
                        + estimated_to(state, &job, from, &progress, &cap, &pays.told),
                    boundary: from.boundary,
                });
                let semantic_metas = if job.semantic.is_some() && job.shadow_id.is_some() {
                    // Not the forms a request asks, which can wait for a flush: every other subscription would wait too.
                    let parent = match state
                        .engine
                        .flushed_resolve(&job.database, &job.collection)
                        .map_err(crate::error::ApiError::from)
                    {
                        Ok(resolved) => Some(resolved.meta),
                        Err(e) if e.code == crate::error::ErrorCode::NotFound => None,
                        Err(e) if e.code == crate::error::ErrorCode::NodeStopping => {
                            debug!(error = %e.message, "webhook dispatch ended: this node is shutting down");
                            return StopReason::Silent;
                        }
                        Err(e) => {
                            warn!(subscription = %job.id, error = %e.message, "could not read parent collection for semantic webhook");
                            read_failed = true;
                            local_faults += 1;
                            class_step::local_fault();
                            continue 'jobs;
                        }
                    };
                    let shadow = match state
                        .engine
                        .flushed_vector_collection(&job.database, &job.collection)
                        .map_err(crate::error::ApiError::from)
                    {
                        Ok(meta) => meta,
                        Err(e) if e.code == crate::error::ErrorCode::NotFound => None,
                        Err(e) if e.code == crate::error::ErrorCode::NodeStopping => {
                            debug!(error = %e.message, "webhook dispatch ended: this node is shutting down");
                            return StopReason::Silent;
                        }
                        Err(e) => {
                            warn!(subscription = %job.id, error = %e.message, "could not read vector shadow collection for semantic webhook");
                            read_failed = true;
                            local_faults += 1;
                            class_step::local_fault();
                            continue 'jobs;
                        }
                    };
                    parent.zip(shadow)
                } else {
                    None
                };
                let semantic_ctx =
                    semantic_metas.as_ref().map(|(parent_meta, shadow_meta)| SemanticAssemble {
                        parent_meta,
                        shadow_meta,
                        emitted_before: backoff.semantic_cache(&job.id),
                    });
                // Off the worker: a filter has two seconds for the events of a batch.
                let mut assembled = match kimmy_storage::blocking(|| {
                    assemble(
                        &state.engine,
                        &job,
                        &batch,
                        limits.max_payload_bytes,
                        frame.as_ref(),
                        first,
                        semantic_ctx,
                        state.aggregate_memory().expressions(),
                    )
                }) {
                    Ok(assembled) => assembled,
                    Err(kimmy_storage::StorageError::Stopping(reason)) => {
                        debug!(%reason, "webhook dispatch ended: this node is shutting down");
                        return StopReason::Silent;
                    }
                    Err(e) => {
                        warn!(subscription = %job.id, error = %e, "could not read what a webhook's events show");
                        read_failed = true;
                        local_faults += 1;
                        class_step::local_fault();
                        continue 'jobs;
                    }
                };
                let taken = assembled.stamps.len();
                // Sent: what was taken, less what was passed over below the boundary (N2-D) and what the list or filter left out.
                let events = taken - assembled.passed_over - assembled.filtered;
                // A batch passed over whole still sends its request, with no events: its `to` covers what was passed over,
                // so the next pass does not take the same entries again.
                // Through the whole window when this batch takes every wanted entry in it;
                // otherwise (the batch cap, the payload cap) only through the last entry
                // it takes, since the wanted ones after that are still to come.
                let through = match assembled.stamps.last() {
                    Some(last) if taken < undelivered_wanted => WindowEnd::Through(*last),
                    _ => end,
                };
                // When every entry in the batch was filtered out (and no leading `invalidate` is owed),
                // advance progress/coverage without sending an empty HTTP request.
                if assembled.events.is_empty() {
                    if let Some(from) = keeping.as_mut() {
                        if assembled.passed_over == 0
                            && (job.filter.is_some() || job.semantic.is_some())
                        {
                            let mut scan = progress.clone();
                            for stamp in &assembled.stamps {
                                scan.observe(*stamp);
                            }
                            carry_forward(&mut scan, &cap, through);
                            if sends_empty_delivery(from, &scan, &job, backoff, limits, now_ms) {
                                planned.push(empty_delivery(state, job, from, &scan));
                            } else {
                                let can_skip_more = held_at.is_none()
                                    && (!exhausted || taken < undelivered_wanted)
                                    && scan != progress;
                                if can_skip_more
                                    && skipped_windows + 1 < sub_window_budget
                                    && tick_deadline.is_none_or(|d| std::time::Instant::now() < d)
                                    && let Some(next_from) = scan.behind(&cap)
                                {
                                    progress = scan;
                                    current_from = next_from;
                                    skipped_windows += 1;
                                    class_step::beat();
                                    continue 'windows;
                                }
                                match record_keeping_with(
                                    state,
                                    &job.id,
                                    &from.belief,
                                    &from.delivered,
                                    from.boundary,
                                    Some((from.belief.place.as_str(), &scan)),
                                    from.place.is_none().then_some(from.told).flatten(),
                                ) {
                                    Ok(()) => {
                                        local_oks += 1;
                                        class_step::ok();
                                        if can_skip_more {
                                            more_work.insert(job.id.clone());
                                            rounds_consumed
                                                .insert(job.id.clone(), skipped_windows + 1);
                                        }
                                    }
                                    Err(e) => {
                                        warn!(subscription = %job.id, error = %e, "could not record a webhook's coverage");
                                        local_faults += 1;
                                        class_step::local_fault();
                                    }
                                }
                            }
                            continue 'jobs;
                        }
                    } else {
                        let before_progress = progress.clone();
                        for stamp in &assembled.stamps {
                            progress.observe(*stamp);
                        }
                        carry_forward(&mut progress, &cap, through);
                        let can_skip_more = held_at.is_none()
                            && (!exhausted || taken < undelivered_wanted)
                            && progress != before_progress;
                        if can_skip_more
                            && skipped_windows + 1 < sub_window_budget
                            && tick_deadline.is_none_or(|d| std::time::Instant::now() < d)
                            && let Some(next_from) = progress.behind(&cap)
                        {
                            current_from = next_from;
                            skipped_windows += 1;
                            class_step::beat();
                            continue 'windows;
                        }
                        match record_progress(state, &job.id, &progress, told, &span) {
                            Ok(()) => {
                                backoff.note_wrote(&job.id);
                                local_oks += 1;
                                class_step::ok();
                                if can_skip_more {
                                    more_work.insert(job.id.clone());
                                    rounds_consumed.insert(job.id.clone(), skipped_windows + 1);
                                }
                            }
                            Err(e) => {
                                warn!(subscription = %job.id, error = %e, "could not record webhook progress");
                                local_faults += 1;
                                class_step::local_fault();
                            }
                        }
                        continue 'jobs;
                    }
                }
                // Backlog is the age of the oldest event this subscription has **not
                // delivered**, and it is only measured here — where there demonstrably
                // is one. Deriving it from the resume point instead would have an idle,
                // fully caught-up subscription report a backlog that grows with the
                // clock, which is an alert firing for a webhook that is working.
                if let Some(oldest) = batch.first() {
                    sub_backlogs
                        .push((job.id.clone(), now_ms.saturating_sub(oldest.stamp.hlc.wall_ms)));
                }
                if leads {
                    assembled.told = Some(pays.told.clone());
                }
                let emitted_semantic_sets = std::mem::take(&mut assembled.emitted_semantic_sets);
                let delivery = match &keeping {
                    None => assembled.into_delivery(&job.id),
                    Some(from) => {
                        keeping_delivery(state, &job, from, assembled, &progress, &cap, through)
                    }
                };
                let may_continue =
                    !leads && held_at.is_none() && (!exhausted || taken < undelivered_wanted);
                let prior_span = span.clone();
                planned.push(Planned {
                    job,
                    progress,
                    cap,
                    through,
                    delivery,
                    events,
                    ended_through: told,
                    span: if leads { pays.told } else { span },
                    prior_span,
                    may_continue,
                    rounds_used: skipped_windows + 1,
                    semantic_invalidated_fp: None,
                    emitted_semantic_sets,
                });
                break 'windows;
            }
        }
        let_filter_go(&mut planned);
        // The owner checks ran: what this member owns, and a plan that read what it
        // needed is a local success.
        class_step::with_cell(|cell| cell.set_owned(owned_jobs));
        StopReason::None
    });
    drop(room);
    if stop_reason != StopReason::None {
        return RoundReport {
            outcome,
            more_work,
            rounds_consumed,
            stop_reason,
            local_faults,
            local_oks,
            read_failed,
            stalled_backlog_ms: 0,
            backlog_ms: 0,
        };
    }

    // --- Phase 2: deliver, concurrently under a bound ----------------------
    //
    // `max(1)` because a semaphore of zero permits never wakes. The config
    // refuses zero at startup; this makes a hand-built `Limits` in a test
    // deliver slowly rather than hang forever.
    let permits = Arc::new(tokio::sync::Semaphore::new(limits.max_concurrent_deliveries.max(1)));
    // `Remote`: every wait in these deliveries is bounded by a timer of ours (one
    // deadline covers the egress check and the send), and each completion beats.
    if !planned.is_empty() {
        class_step::phase(Phase::Remote);
    }
    let results = futures::future::join_all(planned.iter().map(|plan| {
        let permits = Arc::clone(&permits);
        async move {
            // Held for the request only. A subscription waiting for a permit is
            // not holding one.
            let _permit = permits.acquire().await;
            let result = deliver(client, policy, &plan.job, &plan.delivery).await;
            class_step::beat();
            result
        }
    }))
    .await;
    class_step::phase(Phase::Local);

    // --- Phase 3: apply, serially ------------------------------------------
    for (mut plan, result) in planned.into_iter().zip(results) {
        let result = match result {
            // A keeping receiver named the token it holds: recorded, and planned from at the next pass.
            Ok(Landed::Named(named)) => {
                // The receiver answered: it is reachable.
                state.webhook_unreachable.lock().remove(&plan.job.id);
                heard_named(
                    state,
                    &plan,
                    named,
                    backoff,
                    &mut outcome,
                    &mut local_oks,
                    &mut local_faults,
                );
                continue;
            }
            Ok(Landed::Accepted) => {
                state.webhook_unreachable.lock().remove(&plan.job.id);
                Ok(())
            }
            Err(failure) => Err(failure),
        };
        match result {
            Ok(()) => {
                let before_progress = plan.progress.clone();
                for stamp in &plan.delivery.stamps {
                    plan.progress.observe(*stamp);
                }
                // Every origin as far on as the window was gone through, so an origin
                // with nothing wanted in it (this node's own, say) does not pin the
                // next scan at its floor.
                carry_forward(&mut plan.progress, &plan.cap, plan.through);
                // An accepted empty delivery starts the period again; a failed one does not, and is retried under
                // the backoff.
                if plan.delivery.keeping.as_ref().is_some_and(|keeping| keeping.empty) {
                    backoff.note_empty(&plan.job.id);
                }
                #[cfg(test)]
                if backoff.stop_after_accept.as_ref().is_some_and(|stop| stop()) {
                    return RoundReport {
                        outcome,
                        more_work,
                        rounds_consumed,
                        stop_reason: StopReason::Silent,
                        local_faults,
                        local_oks,
                        read_failed,
                        stalled_backlog_ms: 0,
                        backlog_ms: 0,
                    };
                }
                // Recorded only after the endpoint accepted it. Recording first
                // would turn a failed delivery into a silently skipped event. A keeping receiver's record keeps the
                // token it now holds, heard now.
                let recorded = if let Some(fp) = plan.semantic_invalidated_fp {
                    let base = match &plan.delivery.keeping {
                        Some(keeping) => {
                            let belief = Belief {
                                holds: keeping.to.clone(),
                                place: keeping.to.clone(),
                                heard_ms: kimmy_storage::physical_now_ms() as i64,
                            };
                            record_keeping(
                                state,
                                &plan.job.id,
                                &belief,
                                &keeping.delivered,
                                keeping.boundary,
                            )
                        }
                        None => Ok(()),
                    };
                    base.and_then(|()| record_semantic_invalidated(state, &plan.job.id, fp))
                } else {
                    match &plan.delivery.keeping {
                        Some(keeping) => {
                            let belief = Belief {
                                holds: keeping.to.clone(),
                                place: keeping.to.clone(),
                                heard_ms: kimmy_storage::physical_now_ms() as i64,
                            };
                            record_keeping(
                                state,
                                &plan.job.id,
                                &belief,
                                &keeping.delivered,
                                keeping.boundary,
                            )
                        }
                        None => record_progress(
                            state,
                            &plan.job.id,
                            &plan.progress,
                            plan.ended_through,
                            &plan.span,
                        ),
                    }
                };
                match recorded {
                    Ok(()) => {
                        backoff.note_semantic_emitted(&plan.job.id, plan.emitted_semantic_sets);
                        // The record holds the place a read-again stood for, so a next one is another event
                        // ([`ReadAgainPlace`]). Ended here, and not left to the union's having moved: where another
                        // member's record came by a snapshot page, ahead of its own entry, the union can already be
                        // above that place. A record that was NOT written keeps the place: the same event goes again.
                        state.webhook_read_again_places.lock().remove(&plan.job.id);
                        // The position was just written: the heartbeat waits out its interval
                        // from here, not writing again on the first idle pass.
                        backoff.note_wrote(&plan.job.id);
                        local_oks += 1;
                        class_step::ok();
                        let advanced = match &plan.delivery.keeping {
                            Some(keeping) => keeping.delivered != before_progress,
                            None => plan.progress != before_progress,
                        };
                        if plan.may_continue && advanced {
                            more_work.insert(plan.job.id.clone());
                            rounds_consumed.insert(plan.job.id.clone(), plan.rounds_used);
                        }
                    }
                    // A `record_progress` error after a delivery that landed: this
                    // member's store, so a local fault.
                    Err(e) => {
                        warn!(subscription = %plan.job.id, error = %e, "could not record webhook progress");
                        local_faults += 1;
                        class_step::local_fault();
                    }
                }
                backoff.succeeded(&plan.job.id);
                state.metrics.record_webhook_delivery(true, plan.events);
                outcome.delivered += plan.events;
                debug!(subscription = %plan.job.id, events = plan.events, "delivered");
            }
            Err(failure) => {
                // Neutral for yielding either way: a delivery that fails is an
                // endpoint, a resolver or a network, which says nothing of this
                // member's health; a policy refusal of an address is this node's
                // configuration, and not health either.
                if failure.config {
                    class_step::config_fault();
                } else {
                    class_step::remote_fault();
                }
                // A host not looked up because the node's lookups were all
                // busy says nothing about this subscription's endpoint, and
                // they can be filled by somebody else's names: it is retried
                // at the next pass without counting against the backoff.
                if !failure.lookups_busy {
                    backoff.failed(&plan.job.id);
                    // It waits under backoff, stays active, and says why. Its place is not moved: nothing here
                    // records it.
                    note_unreachable(state, &plan, &failure.message);
                }
                state.metrics.record_webhook_delivery(false, plan.events);
                outcome.failed += 1;
                if failure.lookups_busy {
                    // Takes no backoff, so every pass retries it: a WARN per
                    // pass per subscription would be a log line a second for
                    // as long as somebody else holds the lookups. Counted as a
                    // failed delivery above all the same.
                    debug!(
                        subscription = %plan.job.id,
                        error = %failure.message,
                        "webhook delivery deferred; the node's lookups are busy"
                    );
                } else {
                    let attempts = backoff.failure_count(&plan.job.id);
                    warn!(
                        subscription = %plan.job.id,
                        url = %plan.job.url,
                        error = %failure.message,
                        attempts,
                        "webhook delivery failed"
                    );
                    if let Some(max_attempts) = plan.job.max_attempts
                        && !plan.delivery.dead_letter_events.is_empty()
                        && attempts >= max_attempts
                    {
                        handle_give_up(
                            state,
                            &mut plan,
                            attempts,
                            &failure,
                            backoff,
                            &mut outcome,
                            &mut local_oks,
                            &mut local_faults,
                        );
                    }
                }
            }
        }
    }
    let backlog_ms = sub_backlogs.iter().map(|(_, ms)| *ms).max().unwrap_or(0);
    let stalled_backlog_ms = sub_backlogs
        .iter()
        .filter(|(id, _)| !more_work.contains(id))
        .map(|(_, ms)| *ms)
        .max()
        .unwrap_or(0);
    RoundReport {
        outcome,
        more_work,
        rounds_consumed,
        stop_reason: StopReason::None,
        local_faults,
        local_oks,
        read_failed,
        stalled_backlog_ms,
        backlog_ms,
    }
}

/// Maximum byte length for `lastError` when a dead-letter envelope must be trimmed to fit
/// [`kimmy_core::limits::MAX_DOCUMENT_BYTES`].
const MAX_DLQ_ERROR_BYTES: usize = 4096;

/// Truncate a UTF-8 string to at most `max_bytes` bytes at a valid character boundary.
fn truncate_utf8(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Write dead-letter documents for a poisoned batch under deterministic `_id`s.
///
/// Deduplicates on `_id` (`dlq:{subscription_id}:{event_id}`) so concurrent owners during
/// failover and replicated `conflictResolved`/`outReplaced` entries converge to a single
/// dead-letter document rather than duplicates.
///
/// If embedding the source document pushes the dead-letter envelope past
/// [`kimmy_core::limits::MAX_DOCUMENT_BYTES`], or past
/// [`kimmy_core::limits::MAX_SENT_BYTES`] with its merge state, `document` is omitted (`null`) with
/// `documentOmitted: true` and `omittedReason: "documentTooLarge"` so a valid near-16 MiB
/// source document never permanently wedges the subscription. The same with
/// `omittedReason: "documentTooDeep"` where the envelope, which is a level around it, would nest
/// deeper than the collection takes.
///
/// Returns the number of newly inserted dead-letter documents.
fn write_dead_letter_batch(
    state: &SharedState,
    job: &Job,
    dlq_collection: &str,
    events: &[DeadLetterEvent],
    attempts: u32,
    failure: &Failure,
) -> Result<usize, String> {
    let meta = crate::exec::collection_for_write(state, &job.database, dlq_collection)
        .map_err(|e| e.message)?;
    let levels = match meta.merge_policy {
        kimmy_core::MergePolicy::Field => kimmy_core::limits::MAX_FIELD_POLICY_LEVELS,
        kimmy_core::MergePolicy::Document => kimmy_core::limits::MAX_DOCUMENT_LEVELS,
    };
    let dead_lettered_at = kimmy_storage::physical_now_ms() as i64;
    let mut written = 0usize;
    state
        .engine
        .write_batch(kimmy_storage::WriterHolder::Write, |scope| {
            for ev in events {
                let id_str = dlq_document_id(&job.id, &ev.event_id);
                let doc_id = kimmy_core::DocId::String(id_str.clone());
                if scope.get(&meta, &doc_id)?.is_some() {
                    continue;
                }
                let document_key = match &ev.doc_id {
                    Some(id) => bson::Bson::Document(doc! { "_id": id.to_bson() }),
                    None => bson::Bson::Null,
                };
                let document = match &ev.document {
                    Some(doc) => bson::Bson::Document(doc.clone()),
                    None => bson::Bson::Null,
                };
                let last_status = match failure.status {
                    Some(code) => bson::Bson::Int32(i32::from(code)),
                    None => bson::Bson::Null,
                };
                let mut dlq_doc = doc! {
                    "_id": id_str,
                    "subscriptionId": job.id.clone(),
                    "sourceCollection": job.collection.clone(),
                    "eventStamp": stamp_event_id(&ev.stamp),
                    "operationType": ev.operation_type.clone(),
                    "documentKey": document_key,
                    "document": document,
                    "attempts": i64::from(attempts),
                    "lastStatus": last_status,
                    "lastError": failure.message.clone(),
                    "deadLetteredAt": dead_lettered_at,
                };
                // Check serialized size and depth BEFORE calling `scope.insert` so a source document near
                // a cap never poisons `WriteScope` with the refusal.
                let refused = match bson::serialize_to_vec(&dlq_doc) {
                    Ok(bytes) if bytes.len() > kimmy_core::limits::MAX_DOCUMENT_BYTES => {
                        Some("documentTooLarge")
                    }
                    Ok(bytes) if !kimmy_core::limits::nests_within(&bytes, levels) => {
                        Some("documentTooDeep")
                    }
                    Ok(bytes)
                        if meta.merge_policy == kimmy_core::MergePolicy::Field
                            && state.engine.too_large_with_its_state(&dlq_doc, bytes.len()) =>
                    {
                        Some("documentTooLarge")
                    }
                    Ok(_) => None,
                    Err(_) => Some("documentTooLarge"),
                };
                if let Some(reason) = refused {
                    if !matches!(dlq_doc.get("document"), None | Some(bson::Bson::Null)) {
                        dlq_doc.insert("document", bson::Bson::Null);
                        dlq_doc.insert("documentOmitted", true);
                        dlq_doc.insert("omittedReason", reason);
                    }
                    let still_too_large = !bson::serialize_to_vec(&dlq_doc)
                        .is_ok_and(|bytes| bytes.len() <= kimmy_core::limits::MAX_DOCUMENT_BYTES);
                    if still_too_large {
                        dlq_doc.insert(
                            "lastError",
                            truncate_utf8(&failure.message, MAX_DLQ_ERROR_BYTES).to_string(),
                        );
                    }
                }
                scope.insert(&meta, dlq_doc)?;
                written += 1;
            }
            Ok(())
        })
        .map_err(|e| e.to_string())?;
    Ok(written)
}

/// Give up on a poisoned batch that has reached `maxAttempts` consecutive delivery failures:
/// dead-letter every change event (if `deadLetterCollection` is configured) or log a `WARN`
/// drop, then advance progress past the batch and reset backoff.
///
/// If writing to `deadLetterCollection` fails, progress is NOT advanced and backoff stays in
/// place so the events are retried rather than silently lost.
#[allow(clippy::too_many_arguments)]
fn handle_give_up(
    state: &SharedState,
    plan: &mut Planned,
    attempts: u32,
    failure: &Failure,
    backoff: &mut Backoff,
    outcome: &mut DispatchOutcome,
    local_oks: &mut u64,
    local_faults: &mut u64,
) {
    use kimmy_storage::class_step;
    for stamp in &plan.delivery.stamps {
        plan.progress.observe(*stamp);
    }
    carry_forward(&mut plan.progress, &plan.cap, plan.through);

    let advance = |plan: &Planned| -> Result<(), String> {
        match &plan.delivery.keeping {
            Some(keeping) => record_keeping_with(
                state,
                &plan.job.id,
                &keeping.belief,
                &keeping.place_delivered,
                keeping.boundary,
                Some((keeping.belief.place.as_str(), &keeping.delivered)),
                keeping.place_ended_through,
            ),
            None => record_progress(
                state,
                &plan.job.id,
                &plan.progress,
                plan.ended_through,
                &plan.prior_span,
            ),
        }
    };

    if let Some(dlq_coll) = &plan.job.dead_letter_collection {
        let written = match kimmy_storage::blocking(|| {
            write_dead_letter_batch(
                state,
                &plan.job,
                dlq_coll,
                &plan.delivery.dead_letter_events,
                attempts,
                failure,
            )
        }) {
            Ok(written) => written,
            Err(e) => {
                warn!(
                    subscription = %plan.job.id,
                    database = %plan.job.database,
                    collection = %plan.job.collection,
                    dead_letter_collection = %dlq_coll,
                    attempts,
                    error = %e,
                    "could not write webhook dead-letter events; progress will not advance"
                );
                *local_faults += 1;
                class_step::local_fault();
                return;
            }
        };
        // Record committed dead-letter writes immediately before advancing progress so an
        // `advance` error followed by a deduplicated retry (`written == 0`) does not under-count.
        state.metrics.record_webhook_dead_lettered(written);
        outcome.dead_lettered += written;
        match advance(plan) {
            Ok(()) => {
                state.webhook_unreachable.lock().remove(&plan.job.id);
                backoff.succeeded(&plan.job.id);
                backoff.note_wrote(&plan.job.id);
                *local_oks += 1;
                class_step::ok();
                warn!(
                    subscription = %plan.job.id,
                    database = %plan.job.database,
                    collection = %plan.job.collection,
                    dead_letter_collection = %dlq_coll,
                    events = plan.delivery.dead_letter_events.len(),
                    written,
                    attempts,
                    last_status = ?failure.status,
                    last_error = %failure.message,
                    "webhook events dead-lettered after reaching maxAttempts"
                );
            }
            Err(e) => {
                warn!(
                    subscription = %plan.job.id,
                    error = %e,
                    "could not record webhook progress after dead-lettering"
                );
                *local_faults += 1;
                class_step::local_fault();
            }
        }
    } else {
        match advance(plan) {
            Ok(()) => {
                let count = plan.delivery.dead_letter_events.len();
                for ev in &plan.delivery.dead_letter_events {
                    warn!(
                        subscription = %plan.job.id,
                        database = %plan.job.database,
                        collection = %plan.job.collection,
                        url = %plan.job.url,
                        event_stamp = %stamp_event_id(&ev.stamp),
                        operation_type = %ev.operation_type,
                        document_key = ?ev.doc_id,
                        attempts,
                        last_status = ?failure.status,
                        last_error = %failure.message,
                        "webhook event dropped after reaching maxAttempts with no deadLetterCollection"
                    );
                }
                state.webhook_unreachable.lock().remove(&plan.job.id);
                backoff.succeeded(&plan.job.id);
                backoff.note_wrote(&plan.job.id);
                state.metrics.record_webhook_dropped(count);
                outcome.dropped += count;
                *local_oks += 1;
                class_step::ok();
            }
            Err(e) => {
                warn!(
                    subscription = %plan.job.id,
                    error = %e,
                    "could not record webhook progress after dropping events"
                );
                *local_faults += 1;
                class_step::local_fault();
            }
        }
    }
}

/// Why a delivery failed.
#[derive(Debug)]
struct Failure {
    /// The egress policy refused an address (blocked, not http, no host): this
    /// node's configuration, which counts as a config fault and not as a remote
    /// one. Everything else (transport, a status, a timeout, an unresolvable host)
    /// is remote.
    config: bool,
    message: String,
    /// HTTP status code returned by the endpoint, when an HTTP response was received.
    status: Option<u16>,
    /// The host was not looked up because the node's lookups were all busy
    /// (`kimmy_egress::MAX_LOOKUPS_IN_FLIGHT`): not counted against the
    /// subscription's backoff.
    lookups_busy: bool,
    /// The delivery's own deadline ran out, in the lookup of the host or in the
    /// send: a typed remote failure, whatever the message says.
    timed_out: bool,
}

impl Failure {
    fn http(status: reqwest::StatusCode, message: String) -> Self {
        Self {
            config: false,
            message,
            status: Some(status.as_u16()),
            lookups_busy: false,
            timed_out: false,
        }
    }
}

impl From<String> for Failure {
    fn from(message: String) -> Self {
        Self { message, status: None, lookups_busy: false, config: false, timed_out: false }
    }
}

async fn deliver(
    client: &reqwest::Client,
    policy: &EgressPolicy,
    job: &Job,
    delivery: &Delivery,
) -> Result<Landed, Failure> {
    deliver_within(client, policy, job, delivery, DELIVERY_TIMEOUT).await
}

/// [`deliver`] under a deadline the caller names: [`DELIVERY_TIMEOUT`] in the
/// dispatcher, and a short one in the test that proves a hung resolver fails the
/// delivery as a timeout and holds no runtime worker meanwhile.
async fn deliver_within(
    client: &reqwest::Client,
    policy: &EgressPolicy,
    job: &Job,
    delivery: &Delivery,
    timeout: Duration,
) -> Result<Landed, Failure> {
    // No URL and no subscription id on the span. A webhook URL is an operator's
    // endpoint and its path routinely carries a token; the subscription id is
    // already in the log line beside every outcome, where it is not being
    // shipped to a third party (ADR-068).
    let span = tracing::info_span!(
        "webhook.deliver",
        otel.kind = "client",
        events = delivery.stamps.len() as i64,
    );
    let _entered = span.enter();

    // One deadline for the check and the send. The check resolves the host,
    // and a resolver that does not answer is this delivery failing, retried
    // under the subscription's backoff like an endpoint that does not answer:
    // neither may hold the pass past the delivery timeout, and the lookup runs
    // on the blocking pool, so it holds no runtime worker while it waits.
    let deadline = tokio::time::Instant::now() + timeout;

    // Re-checked here, not just at registration: a name that resolved publicly
    // then can resolve inward now. And kept beside the client's own resolver,
    // because behind a proxy that resolver sees only the proxy's name: this is
    // then the only check of the target's addresses.
    match tokio::time::timeout_at(deadline, policy.check_async(&job.url)).await {
        Ok(checked) => checked.map_err(|e| Failure {
            message: e.to_string(),
            status: None,
            lookups_busy: e.is_lookups_busy(),
            config: !e.is_transient(),
            timed_out: false,
        })?,
        Err(_) => {
            return Err(Failure {
                message: format!(
                    "the host did not resolve within the {} s delivery timeout",
                    timeout.as_secs()
                ),
                status: None,
                lookups_busy: false,
                config: false,
                timed_out: true,
            });
        }
    }

    // Signed at the moment of sending rather than when the batch was planned,
    // so the timestamp a receiver checks against replay is the send time.
    let timestamp = kimmy_storage::physical_now_ms();
    let signature = sign(&job.secret, timestamp, &delivery.body);
    let first = delivery.first_event_id.clone();

    let mut request = client
        .post(&job.url)
        .header("content-type", "application/json")
        .header("x-kimmy-event-id", first)
        .header("x-kimmy-timestamp", timestamp.to_string())
        .header("x-kimmy-signature", signature)
        .body(delivery.body.clone());

    // Carry the trace across the boundary, so a receiver that also speaks W3C
    // trace context can show the delivery it handled as a continuation of the
    // write that caused it. **Not signed**, deliberately: `sign` covers the
    // body and the timestamp, which is what replay protection needs, and adding
    // a header a proxy is allowed to rewrite to the signed set would turn any
    // tracing-aware hop into a delivery failure.
    //
    // With no propagator installed the closure writes nothing, so a node with
    // telemetry off sends exactly the headers it always did — which the
    // `no_traceparent_when_nothing_is_installed` test pins.
    let mut headers = std::collections::HashMap::new();
    opentelemetry::global::get_text_map_propagator(|propagator| {
        propagator.inject_context(&span.context(), &mut MapInjector(&mut headers));
    });
    for (name, value) in headers {
        request = request.header(name, value);
    }

    let response = match tokio::time::timeout_at(deadline, request.send()).await {
        Ok(sent) => sent.map_err(|e| Failure::from(e.to_string()))?,
        Err(_) => {
            return Err(Failure {
                message: format!(
                    "the endpoint did not answer within the {} s delivery timeout",
                    timeout.as_secs()
                ),
                status: None,
                lookups_busy: false,
                config: false,
                timed_out: true,
            });
        }
    };

    let status = response.status();
    let Some(keeping) = &delivery.keeping else {
        return if status.is_success() {
            Ok(Landed::Accepted)
        } else {
            Err(Failure::http(status, format!("endpoint returned {status}")))
        };
    };
    // A keeping receiver: it accepts with a 2xx that echoes `to`, and refuses with a `412` naming what it holds.
    let named =
        response.headers().get(TOKEN_HEADER).and_then(|v| v.to_str().ok()).map(str::to_string);
    if status.is_success() {
        // A 2xx without the echo is a failed delivery, retried: a receiver that ignores the rule must not move the
        // place (WH-25).
        return match named {
            Some(echo) if echo == keeping.to => Ok(Landed::Accepted),
            _ => Err(Failure::http(
                status,
                format!("endpoint returned {status} without echoing the delivery's token"),
            )),
        };
    }
    match (status, named) {
        (reqwest::StatusCode::PRECONDITION_FAILED, Some(named)) => Ok(Landed::Named(named)),
        // A `412` that names no token (a proxy's own) is a failed delivery, under backoff, and never "holds
        // none".
        (reqwest::StatusCode::PRECONDITION_FAILED, None) => {
            Err(Failure::http(status, "endpoint returned 412 naming no token".to_string()))
        }
        (status, _) => Err(Failure::http(status, format!("endpoint returned {status}"))),
    }
}

/// Collect the propagated headers before they are attached to a request.
///
/// A map rather than injecting straight into `reqwest::RequestBuilder`, because
/// `Injector::set` takes `&mut self` and a builder is consumed by `header`.
/// Going through a map also makes the injected set testable without a socket.
struct MapInjector<'a>(&'a mut std::collections::HashMap<String, String>);

impl opentelemetry::propagation::Injector for MapInjector<'_> {
    fn set(&mut self, key: &str, value: String) {
        self.0.insert(key.to_string(), value);
    }
}

/// Run the dispatcher until the process ends.
/// The delivery client, built before the dispatcher is spawned.
///
/// Separate from [`run`] so that a client which will not build is a **startup
/// failure** rather than a task that returns (ADR-184). It used to be built
/// inside `run`, which logged and returned — and since nothing watched the
/// task, the node went on serving with webhooks permanently undelivered. The
/// comment below already called that "loudly"; an error line at startup
/// followed by silence for ever is not.
///
/// There is no configuration that turns webhook delivery off. A subscription is
/// created at runtime through the API, and the configuration's own validation
/// refuses a zero payload cap on the grounds that a node "may deliver
/// webhooks" — so the duty is mandatory on every node, and a node that cannot
/// construct its egress protections does not start.
pub fn client(policy: &EgressPolicy) -> reqwest::Result<reqwest::Client> {
    // Redirects are refused: a permitted host answering `302` to
    // `169.254.169.254` would otherwise walk the request through the policy.
    // And the client resolves through the policy itself, so the addresses the
    // egress check approves are the addresses the connection uses — two
    // separate resolutions would give a zero-TTL name a window between them.
    //
    // Not `unwrap_or_default()` anywhere up the call: a default client follows
    // redirects and resolves unchecked, so falling back to it would silently
    // shed both egress protections.
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .dns_resolver(Arc::new(crate::egress::CheckedResolver::new(policy.clone())))
        .build()
}

pub async fn run(
    state: SharedState,
    policy: EgressPolicy,
    me: NodeId,
    members: Option<kimmy_cluster::Members>,
    limits: Limits,
    client: reqwest::Client,
    shutdown: kimmy_task::Shutdown,
) {
    use kimmy_storage::class_step::{self, Phase};
    info!("webhook dispatcher started");
    let owners = crate::ownership::Owners::over(me, members).gated_by(state.catch_up().cloned());
    let mut backoff = Backoff::default();
    loop {
        // Asked every tick rather than once: the whole point is that ownership
        // follows the live set, and what its members say, as they change.
        // Node ids, not addresses: ownership must follow the node, not where
        // it happens to be listening (ADR-051).
        // The pass itself always runs on the tick. Backoff is held per
        // subscription inside it, so a failing endpoint delays only its own
        // deliveries and every other subscription keeps its cadence.
        dispatch_tick_owned(&state, &client, &policy, &owners, &mut backoff, limits).await;
        // At the task's own `Waiting` point: where the test switch's stall blocks,
        // and where the heartbeat's phase says it is between passes.
        class_step::phase(Phase::Waiting);
        kimmy_task::stall_point("webhook_dispatcher", &shutdown).await;
        tokio::time::sleep(TICK).await;
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use kimmy_core::Epoch;
    use kimmy_core::{DocId, NodeId, Stamp};

    use super::*;
    use crate::second_dispatcher::a_second_dispatcher;

    fn node(byte: u8) -> NodeId {
        NodeId::from_bytes([byte; 16])
    }

    /// **Under lag: a removal time that goes DOWN after it was told.** A swapped name's removal time T is the time of the newest
    /// event that ended what the name answered from: the bind that replaced it, the drop that removed it, or the creation that
    /// followed a drop it had not heard of. A binding never lowers it, since a later visible binding wins whatever order they
    /// arrive in; a drop does where a creation above it was applied first (the creation's time, then the drop's). Told at
    /// `high`, T lowered to `low`: no `invalidate` is owed (what was told is above
    /// it, and the member is "behind" the told drop, so a read-again it builds says "tell the drop again"); a later drop above `high` is
    /// owed, at its own time, and is not silenced; and once T is back at or above `high` the drop-again mark is owed. A write stamped
    /// between `low` and `high` is not what T decides: the window carries it (it is above T), and nothing here refuses it.
    #[test]
    fn a_removal_time_that_goes_down_after_it_was_told_loses_no_later_invalidate() {
        use kimmy_storage::RemovalTime::{Complete, Nothing};
        let (low, high, later) = (Hlc::new(130, 0), Hlc::new(150, 0), Hlc::new(200, 0));
        // told at high, T lowered to low: nothing owed, behind the told drop
        assert_eq!(
            owes_the_drop(&Complete(low), Some(high), None),
            None,
            "nothing is owed below what was told"
        );
        assert!(
            behind_a_told_drop(&Complete(low), Some(high)),
            "the member is behind the told drop"
        );
        // the lowered T and a receiver told of nothing: owed, at the lowered time (the first drop it hears)
        assert_eq!(owes_the_drop(&Complete(low), None, None), Some(low));
        // a later drop: T rises above what was told, so it is owed at its own time, and the member is no longer behind
        assert_eq!(
            owes_the_drop(&Complete(later), Some(high), None),
            Some(later),
            "a later drop is told"
        );
        assert!(!behind_a_told_drop(&Complete(later), Some(high)));
        // T back at what was told: not owed by `told`, and not behind
        assert_eq!(owes_the_drop(&Complete(high), Some(high), None), None);
        assert!(!behind_a_told_drop(&Complete(high), Some(high)));
        // a removal that is not known here at all is behind a told one
        assert!(behind_a_told_drop(&Nothing, Some(high)));
        // after a rewind the receiver does not know of, `told` starts again at the lower of what was told and this member's removal
        assert_eq!(told_since_a_rewind(Some(high), &Complete(low), false), Some(low));
        assert_eq!(told_since_a_rewind(Some(high), &Complete(low), true), Some(high));
    }

    /// **The position is read before the window is scanned.** An entry that lands
    /// after the scan, older than the window's end but above this node's position for
    /// its origin as the pass read it, was never looked at, so it must not be covered:
    /// the next pass delivers it. Read after the scan, the position would include it
    /// and progress would be raised over an event nobody sent.
    ///
    /// The entry is landed by the seam (`Backoff::with_after_scan_hook`) right after
    /// the scan.
    #[tokio::test]
    async fn an_entry_that_lands_after_the_scan_is_not_covered_by_the_pass() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        let watched = state.engine.create_collection("shop", "orders").unwrap();

        // A receiver that accepts every delivery.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut raw = Vec::new();
                    let mut buf = [0u8; 4096];
                    loop {
                        let Ok(n) = stream.read(&mut buf).await else { return };
                        if n == 0 {
                            return;
                        }
                        raw.extend_from_slice(&buf[..n]);
                        let text = String::from_utf8_lossy(&raw).into_owned();
                        if let Some((head, body)) = text.split_once("\r\n\r\n") {
                            let len: usize = head
                                .lines()
                                .find_map(|l| {
                                    l.to_lowercase()
                                        .strip_prefix("content-length:")
                                        .and_then(|v| v.trim().parse().ok())
                                })
                                .unwrap_or(0);
                            if body.len() >= len {
                                break;
                            }
                        }
                    }
                    let _ = stream
                        .write_all(
                            b"HTTP/1.1 200 X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                });
            }
        });
        subscribe(
            &state,
            "wh_a",
            bson::doc! {
                "url": format!("http://{addr}/hook"), "secret": "s", "database": "shop",
                "collection": "orders", "operations": ["insert"],
            },
        );

        let (q, x) = (node(0x11), node(0x22));
        let base = kimmy_storage::physical_now_ms() - 600_000;
        let entry = |origin: NodeId, ms: u64, n: i64| kimmy_core::OplogEntry {
            stamp: Stamp::new(Hlc::new(base + ms, 0), origin, Epoch::ZERO),
            kind: OpKind::Insert,
            collection: watched.id,
            doc_id: Some(DocId::Int64(n)),
            body: Some(bson::serialize_to_vec(&bson::doc! { "_id": n }).unwrap()),
            meta: None,
        };
        // More than a window of `Q`'s entries, and one early entry of `X`, all of it
        // covered by a record another node wrote.
        for n in 0..300i64 {
            state.engine.apply_remote(&watched, &entry(q, n as u64, n)).unwrap();
        }
        state.engine.apply_remote(&watched, &entry(x, 10, 1_000)).unwrap();
        let progress =
            state.engine.create_system_collection("__kimmy", "__webhook_progress").unwrap_or_else(
                |_| state.engine.get_collection("__kimmy", "__webhook_progress").unwrap(),
            );
        let bytes = |ms: u64| bson::Binary {
            subtype: bson::spec::BinarySubtype::Generic,
            bytes: Hlc::new(base + ms, 0).to_bytes().to_vec(),
        };
        state
            .engine
            .insert(
                &progress,
                bson::doc! { "_id": format!("wh_a:{q}"),
                "delivered": {
                    kimmy_core::Origin::new(q, Epoch::ZERO).to_string(): bytes(299),
                    kimmy_core::Origin::new(x, Epoch::ZERO).to_string(): bytes(10),
                } },
            )
            .unwrap();

        // The seam lands `X`'s second entry once, after the first window is scanned:
        // older than that window's end (the 256th entry), above `X`'s position.
        let landed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (engine, meta, flag) =
            (Arc::clone(&state.engine), watched.clone(), Arc::clone(&landed));
        let late = entry(x, 100, 1_001);
        let mut backoff = Backoff::default().with_after_scan_hook(move || {
            if !flag.swap(true, std::sync::atomic::Ordering::SeqCst) {
                engine.apply_remote(&meta, &late).unwrap();
            }
        });

        let policy = EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]);
        let client = client(&policy).unwrap();
        let (me, live) = (NodeId::generate(), BTreeSet::new());
        let mut delivered = 0;
        for _ in 0..8 {
            delivered +=
                dispatch_once(&state, &client, &policy, me, &live, &mut backoff, Limits::default())
                    .await
                    .delivered;
        }
        assert!(landed.load(std::sync::atomic::Ordering::SeqCst), "the seam ran");
        assert_eq!(delivered, 1, "the entry that landed after the scan is delivered, once");
    }

    /// Fault 18 (plan 4.2, row RA-5): **the retention horizon is read with the window, not before it.** A retention
    /// pass commits after this pass has read the horizon and before it reads the window (the seam
    /// `Backoff::with_before_scan_hook`), and removes an insert the subscription wants and was never sent, keeping a
    /// newer one. Its position never passes it in silence.
    ///
    /// No member stops a subscription for retention (E1); the receiver, which has no token, is told to read again (E3).
    /// The receiver records each body. CLAIMS: (1) the FIRST body it gets after the seam's removal is the bare
    /// `invalidate`, `EventsNotRetained`, with no insert body before it; (2) the subscription is present in the
    /// registry; (3) a second `dispatch_once` sends no second `invalidate`.
    #[tokio::test]
    async fn a_removal_between_the_horizon_and_the_window_is_not_passed_over() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        let watched = state.engine.create_collection("shop", "orders").unwrap();
        let (addr, receiver) = a_telling_receiver().await;
        subscribe(
            &state,
            "wh_a",
            bson::doc! {
                "url": format!("http://{addr}/hook"), "secret": "s", "database": "shop",
                "collection": "orders", "operations": ["insert"],
            },
        );
        let newest = |engine: &kimmy_storage::Engine| {
            engine
                .read_oplog_from(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
                .unwrap()
                .into_iter()
                .rfind(|e| e.kind == OpKind::Insert && e.collection == watched.id)
                .expect("premise: the insert's entry")
        };
        std::thread::sleep(Duration::from_millis(20));
        state.engine.insert(&watched, bson::doc! { "_id": 1i64 }).unwrap();
        let first = newest(state.engine.as_ref());
        std::thread::sleep(Duration::from_millis(20));
        state.engine.insert(&watched, bson::doc! { "_id": 2i64 }).unwrap();
        let second = newest(state.engine.as_ref());
        assert!(first.stamp.hlc.wall_ms < second.stamp.hlc.wall_ms, "premise: the first is older");
        let seamed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (engine, kept, flag) = (Arc::clone(&state.engine), second.clone(), Arc::clone(&seamed));
        let mut backoff = Backoff::default().with_before_scan_hook(move || {
            if !flag.swap(true, std::sync::atomic::Ordering::SeqCst) {
                engine
                    .collect_garbage_at(
                        kept.stamp.hlc.wall_ms + 1_000,
                        kimmy_storage::RetentionPolicy::new(1, u64::MAX),
                    )
                    .unwrap();
            }
        });
        let policy = EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]);
        let client = client(&policy).unwrap();
        let (me, live) = (NodeId::generate(), BTreeSet::new());

        let outcome =
            dispatch_once(&state, &client, &policy, me, &live, &mut backoff, Limits::default())
                .await;

        assert!(seamed.load(std::sync::atomic::Ordering::SeqCst), "premise: the seam ran");
        assert!(
            !state.engine.has_oplog_entry(&first.stamp).unwrap()
                && state.engine.has_oplog_entry(&second.stamp).unwrap(),
            "premise: the pass removed the first insert and kept the second"
        );
        let bodies = receiver.bodies();
        let first_body =
            bodies.first().map(|b| b["events"].as_array().cloned().unwrap_or_default());
        assert!(
            first_body
                .as_ref()
                .is_some_and(|events| events.len() == 1 && is_read_again(&events[0])),
            "CLAIM: the first body after the removal is the bare `invalidate`, `EventsNotRetained`, with no insert \
             body before it: {:?} ({outcome:?})",
            receiver.ids_from(0)
        );
        assert!(active(&state, "wh_a"), "CLAIM: the subscription is active");
        dispatch_once(&state, &client, &policy, me, &live, &mut backoff, Limits::default()).await;
        assert_eq!(
            invalidate_bodies(&receiver),
            1,
            "CLAIM: a second pass sends no second `invalidate`: {:?}",
            receiver.bodies()
        );
    }

    /// `ReadAgain`: an `invalidate` whose reason is `EventsNotRetained` (E3).
    fn is_read_again(event: &serde_json::Value) -> bool {
        event["operationType"] == "invalidate" && event["reason"] == "EventsNotRetained"
    }

    /// How many bodies `receiver` was sent that hold an `invalidate`.
    fn invalidate_bodies(receiver: &TellingReceiver) -> usize {
        receiver
            .bodies()
            .iter()
            .filter(|b| {
                b["events"]
                    .as_array()
                    .is_some_and(|e| e.iter().any(|e| e["operationType"] == "invalidate"))
            })
            .count()
    }

    /// Whether the registry holds `subscription` ACTIVE (E1): present. No subscription has a stopped state, so a stop
    /// could only be a delete; presence is what one breaks.
    fn active(state: &SharedState, subscription: &str) -> bool {
        state.engine.get_collection(WEBHOOKS_DB, WEBHOOKS_COLLECTION).is_ok_and(|meta| {
            state.engine.get(&meta, &DocId::String(subscription.to_string())).unwrap().is_some()
        })
    }

    /// **A write the log keeps and this member never applied is delivered to
    /// nobody, and does not hold the position back.** It comes last in the
    /// window here, so a pass that left it out of what it sends and still
    /// counted it among what it has to send would stop short of it.
    ///
    /// Hand-built, for the lost write to come last: the row of the newer write
    /// it lost to is taken out of the log, as retention takes an entry.
    #[tokio::test]
    async fn a_write_never_applied_is_not_delivered_and_the_position_passes_it() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        let watched = state.engine.create_collection("shop", "orders").unwrap();

        // A receiver that accepts every delivery.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut raw = Vec::new();
                    let mut buf = [0u8; 4096];
                    loop {
                        let Ok(n) = stream.read(&mut buf).await else { return };
                        if n == 0 {
                            return;
                        }
                        raw.extend_from_slice(&buf[..n]);
                        let text = String::from_utf8_lossy(&raw).into_owned();
                        if let Some((head, body)) = text.split_once("\r\n\r\n") {
                            let len: usize = head
                                .lines()
                                .find_map(|l| {
                                    l.to_lowercase()
                                        .strip_prefix("content-length:")
                                        .and_then(|v| v.trim().parse().ok())
                                })
                                .unwrap_or(0);
                            if body.len() >= len {
                                break;
                            }
                        }
                    }
                    let _ = stream
                        .write_all(
                            b"HTTP/1.1 200 X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                });
            }
        });
        subscribe(
            &state,
            "wh_a",
            bson::doc! {
                "url": format!("http://{addr}/hook"), "secret": "s", "database": "shop",
                "collection": "orders", "operations": ["insert"],
            },
        );

        let (q, x) = (node(0x11), node(0x22));
        let base = kimmy_storage::physical_now_ms() - 600_000;
        let entry = |origin: NodeId, ms: u64, n: i64| kimmy_core::OplogEntry {
            stamp: Stamp::new(Hlc::new(base + ms, 0), origin, Epoch::ZERO),
            kind: OpKind::Insert,
            collection: watched.id,
            doc_id: Some(DocId::Int64(n)),
            body: Some(bson::serialize_to_vec(&bson::doc! { "_id": n }).unwrap()),
            meta: None,
        };
        let (wanted_one, newer, lost) = (entry(q, 100, 2), entry(q, 300, 1), entry(x, 200, 1));
        assert!(state.engine.apply_remote(&watched, &wanted_one).unwrap(), "premise: applied");
        assert!(state.engine.apply_remote(&watched, &newer).unwrap(), "premise: applied");
        assert!(!state.engine.apply_remote(&watched, &lost).unwrap(), "premise: it lost");
        state.engine.collect_oplog_entry_for_test(&newer.stamp);

        let policy = EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]);
        let client = client(&policy).unwrap();
        let (me, live) = (NodeId::generate(), BTreeSet::new());
        let mut backoff = Backoff::default();

        let outcome =
            dispatch_once(&state, &client, &policy, me, &live, &mut backoff, Limits::default())
                .await;

        assert_eq!(outcome.delivered, 1, "CLAIM: the applied write alone is delivered");
        let progress = state.engine.get_collection(WEBHOOKS_DB, PROGRESS_COLLECTION).unwrap();
        let record = state
            .engine
            .get(&progress, &DocId::String(format!("wh_a:{}", state.engine.node_id())))
            .unwrap()
            .expect("premise: the pass recorded its position");
        let x_origin = kimmy_core::Origin::new(x, Epoch::ZERO).to_string();
        let reached = match record.get_document("delivered").unwrap().get(&x_origin) {
            Some(bson::Bson::Binary(binary)) => {
                Some(Hlc::from_bytes(binary.bytes.as_slice().try_into().unwrap()))
            }
            _ => None,
        };
        assert!(
            reached.is_some_and(|reached| reached >= lost.stamp.hlc),
            "CLAIM: the position reaches past the write that was not delivered: {record}"
        );
    }

    /// **A member is behind the drop its receiver was told of** while its own removal of the collection is not yet
    /// through it: it holds none, one still pending, or an earlier one. Nothing was told of a removal: it never is.
    #[test]
    fn a_member_is_behind_a_told_drop_unless_its_removal_is_complete_at_or_above_it() {
        use kimmy_storage::RemovalPending::{NotBuried, SweepOwed};
        use kimmy_storage::RemovalTime::{Complete, Nothing, Pending};
        let at = |ms| Hlc::new(ms, 0);
        let told = at(1_000);
        let cases = [
            ("no removal held", Nothing, true),
            ("pending, below it", Pending(NotBuried(at(500))), true),
            ("pending, above it", Pending(SweepOwed(at(2_000))), true),
            ("complete, below it", Complete(at(999)), true),
            ("complete, at it", Complete(told), false),
            ("complete, above it by the counter", Complete(Hlc::new(1_000, 1)), false),
            ("complete, above it", Complete(at(2_000)), false),
        ];
        for (what, removal, behind) in &cases {
            assert_eq!(
                behind_a_told_drop(removal, Some(told)),
                *behind,
                "CLAIM: with a drop told, a removal {what}"
            );
            assert!(
                !behind_a_told_drop(removal, None),
                "CLAIM: with no drop told, a removal {what} is never behind"
            );
        }
    }

    /// **What was told of a drop, after a rewind.** A receiver that knows of the rewind has it as it was. For one that does
    /// not, it is never above a removal that is complete here, and a removal still under way at or below it leaves nothing.
    #[test]
    fn what_was_told_of_a_drop_starts_again_at_a_rewind_the_receiver_does_not_know_of() {
        use kimmy_storage::RemovalPending::{NotBuried, RecordsOwed, SweepOwed};
        use kimmy_storage::RemovalTime::{Complete, Nothing, Pending};
        let at = |ms| Hlc::new(ms, 0);
        let told = Some(at(1_000));
        let cases = [
            ("none held", Nothing, None),
            ("complete, at what was told", Complete(at(1_000)), told),
            ("complete, below it", Complete(at(999)), Some(at(999))),
            ("complete, above it", Complete(at(2_000)), told),
            ("pending, at what was told", Pending(SweepOwed(at(1_000))), None),
            ("pending, below it", Pending(NotBuried(at(999))), None),
            ("pending, above it", Pending(RecordsOwed(at(2_000))), told),
        ];
        for (what, removal, starts_at) in &cases {
            assert_eq!(
                told_since_a_rewind(told, removal, false),
                *starts_at,
                "CLAIM: the receiver does not know of the rewind, and the removal is {what}"
            );
            assert_eq!(
                told_since_a_rewind(told, removal, true),
                told,
                "CLAIM: the receiver knows of the rewind, and the removal is {what}"
            );
            assert_eq!(
                told_since_a_rewind(None, removal, false),
                None,
                "CLAIM: nothing was told of a drop, and the removal is {what}"
            );
        }
    }

    /// An origin is raised to the lower of its position and the window's end, and an
    /// origin already further on is left where it is: progress only moves forward.
    #[test]
    fn carrying_forward_raises_to_the_lower_of_position_and_window_end_and_never_lowers() {
        let (a, b, c) = (node(1), node(2), node(3));
        let mut progress = VersionVector::new();
        progress.insert(kimmy_core::Origin::new(a, kimmy_core::Epoch::ZERO), Hlc::new(900, 0)); // already past the window
        progress.insert(kimmy_core::Origin::new(b, kimmy_core::Epoch::ZERO), Hlc::new(10, 0));
        let mut current = VersionVector::new();
        current.insert(kimmy_core::Origin::new(a, kimmy_core::Epoch::ZERO), Hlc::new(1_000, 0));
        current.insert(kimmy_core::Origin::new(b, kimmy_core::Epoch::ZERO), Hlc::new(1_000, 0));
        current.insert(kimmy_core::Origin::new(c, kimmy_core::Epoch::ZERO), Hlc::new(50, 0)); // below the window's end: only its own position
        carry_forward(
            &mut progress,
            &current,
            WindowEnd::Through(Stamp::new(Hlc::new(500, 0), c, Epoch::ZERO)),
        );
        assert_eq!(
            progress.get(kimmy_core::Origin::new(a, kimmy_core::Epoch::ZERO)),
            Hlc::new(900, 0),
            "never lowered"
        );
        assert_eq!(
            progress.get(kimmy_core::Origin::new(b, kimmy_core::Epoch::ZERO)),
            Hlc::new(500, 0),
            "raised to the window's end"
        );
        assert_eq!(
            progress.get(kimmy_core::Origin::new(c, kimmy_core::Epoch::ZERO)),
            Hlc::new(50, 0),
            "and no further than this node held"
        );
        // The tail of the oplog: everything this node held.
        carry_forward(&mut progress, &current, WindowEnd::Exhausted);
        assert_eq!(
            progress.get(kimmy_core::Origin::new(b, kimmy_core::Epoch::ZERO)),
            Hlc::new(1_000, 0)
        );
        assert_eq!(
            progress.get(kimmy_core::Origin::new(c, kimmy_core::Epoch::ZERO)),
            Hlc::new(50, 0)
        );
    }

    /// A window that reached the end of the oplog is the whole tail, and one that did
    /// not ends at the last entry it examined.
    #[test]
    fn a_window_ends_at_the_tail_or_at_its_last_entry() {
        let entry = |ms: u64, byte: u8| kimmy_core::OplogEntry {
            stamp: Stamp::new(Hlc::new(ms, 0), node(byte), Epoch::ZERO),
            kind: OpKind::Insert,
            collection: kimmy_core::CollectionId(1),
            doc_id: Some(DocId::Int64(1)),
            body: None,
            meta: None,
        };
        let window = |exhausted: bool, scanned_to: u64| kimmy_storage::OplogWindow {
            entries: vec![entry(10, 1), entry(20, 2)],
            scanned_to: Hlc::new(scanned_to, 0),
            exhausted,
            passed_through: None,
        };
        assert_eq!(window_end(&window(true, 20)), WindowEnd::Exhausted);
        assert_eq!(
            window_end(&window(false, 20)),
            WindowEnd::Through(Stamp::new(Hlc::new(20, 0), node(2), Epoch::ZERO))
        );
        // The scan examined rows past the last one kept: the last entry is as far as
        // anything was delivered. And one that stopped short of it (a row withheld at
        // the end) claims only what it examined, under the last entry's origin.
        assert_eq!(
            window_end(&window(false, 25)),
            WindowEnd::Through(Stamp::new(Hlc::new(20, 0), node(2), Epoch::ZERO))
        );
        assert_eq!(
            window_end(&window(false, 15)),
            WindowEnd::Through(Stamp::new(Hlc::new(15, 0), node(2), Epoch::ZERO))
        );
    }

    fn subscribe(state: &SharedState, id: &str, record: bson::Document) {
        let meta =
            state.engine.create_system_collection(WEBHOOKS_DB, WEBHOOKS_COLLECTION).unwrap_or_else(
                |_| state.engine.get_collection(WEBHOOKS_DB, WEBHOOKS_COLLECTION).unwrap(),
            );
        let mut document = bson::doc! { "_id": id };
        document.extend(record);
        state.engine.insert(&meta, document).unwrap();
    }

    /// A lookup that does not answer until it is released: it holds every
    /// thread that calls it, as a resolver that does not answer holds
    /// `getaddrinfo`'s caller. Each caller is released at the latest after
    /// [`HUNG_FOR`], all at once, so that a test of broken code fails rather
    /// than hangs.
    pub(crate) struct HungLookup {
        entered: std::sync::atomic::AtomicBool,
        held: std::sync::atomic::AtomicBool,
        released: std::sync::Mutex<bool>,
        wake: std::sync::Condvar,
    }

    const HUNG_FOR: Duration = Duration::from_secs(20);

    impl HungLookup {
        pub(crate) fn new() -> Arc<Self> {
            Arc::new(Self {
                entered: Default::default(),
                held: Default::default(),
                released: std::sync::Mutex::new(false),
                wake: std::sync::Condvar::new(),
            })
        }

        pub(crate) fn lookup(self: &Arc<Self>) -> crate::egress::Lookup {
            let hung = Arc::clone(self);
            Arc::new(move |_host: &str| {
                use std::sync::atomic::Ordering::SeqCst;
                hung.held.store(true, SeqCst);
                hung.entered.store(true, SeqCst);
                let released = hung.released.lock().unwrap();
                let _ = hung.wake.wait_timeout_while(released, HUNG_FOR, |r| !*r).unwrap();
                hung.held.store(false, SeqCst);
                Err(std::io::Error::other("the hung lookup was released"))
            })
        }

        pub(crate) fn entered(&self) -> bool {
            self.entered.load(std::sync::atomic::Ordering::SeqCst)
        }

        pub(crate) fn held(&self) -> bool {
            self.held.load(std::sync::atomic::Ordering::SeqCst)
        }

        pub(crate) fn release(&self) {
            *self.released.lock().unwrap() = true;
            self.wake.notify_all();
        }

        /// Yield until the lookup has been called. The ceiling, in real time,
        /// is for a lookup that is never called at all, so that such a test
        /// fails rather than spins: it times nothing that passes.
        pub(crate) async fn until_entered(&self) {
            let started = std::time::Instant::now();
            while !self.entered() {
                assert!(started.elapsed() < HUNG_FOR, "the lookup was never called");
                tokio::task::yield_now().await;
            }
        }
    }

    fn a_delivery(url: &str) -> (Job, Delivery) {
        let job = Job {
            id: "wh_test".into(),
            url: url.into(),
            secret: "s".into(),
            database: "shop".into(),
            collection: "orders".into(),
            collection_id: 1,
            operations: Vec::new(),
            filter: None,
            filter_apart: false,
            max_attempts: None,
            dead_letter_collection: None,
            semantic: None,
            shadow_id: None,
            keeps_token: false,
        };
        (
            job,
            Delivery {
                body: "{}".into(),
                stamps: Vec::new(),
                first_event_id: String::new(),
                keeping: None,
                dead_letter_events: Vec::new(),
            },
        )
    }

    /// **A resolver that does not answer fails the delivery at its deadline,
    /// and holds no runtime worker meanwhile.** The egress check before a
    /// delivery used to resolve the host with a blocking `getaddrinfo` on the
    /// dispatcher's worker, outside the delivery timeout: a DNS outage held the
    /// worker for the resolver's own timeout, once per delivery in turn.
    ///
    /// On a runtime of one thread, a probe task counts the turns it gets while
    /// the lookup is held: none, if the lookup holds the thread. Time is
    /// paused and moved by hand, so the deadline is the delivery's own and
    /// nothing that passes is timed. The failure is the delivery's, in its own
    /// words, and not a policy refusal.
    #[tokio::test(start_paused = true)]
    async fn a_lookup_that_never_answers_fails_the_delivery_at_its_deadline_off_the_worker() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        let hung = HungLookup::new();
        let policy =
            EgressPolicy::new(crate::egress::WEBHOOKS, Vec::new()).with_lookup(hung.lookup());
        let client = client(&policy).unwrap();
        let (job, delivery) = a_delivery("http://hangs.example/hook");

        let turns_while_held = Arc::new(AtomicUsize::new(0));
        let probe = tokio::spawn({
            let (hung, turns) = (Arc::clone(&hung), Arc::clone(&turns_while_held));
            async move {
                loop {
                    if hung.held() {
                        turns.fetch_add(1, SeqCst);
                    }
                    tokio::task::yield_now().await;
                }
            }
        });
        let delivering =
            tokio::spawn(async move { deliver(&client, &policy, &job, &delivery).await });
        hung.until_entered().await;
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        assert!(
            turns_while_held.load(SeqCst) > 0,
            "the runtime ran nothing while the lookup was held"
        );
        assert!(hung.held(), "the lookup returned before the runtime ran anything else");
        probe.abort();

        tokio::time::advance(DELIVERY_TIMEOUT).await;
        for _ in 0..100 {
            if delivering.is_finished() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(delivering.is_finished(), "the delivery outlived its deadline");
        assert!(hung.held(), "premise: the lookup is still unanswered");
        let err = delivering.await.unwrap().unwrap_err();
        assert_eq!(err.message, "the host did not resolve within the 10 s delivery timeout");
        assert!(!err.lookups_busy, "a lookup that ran out the deadline counts as a failure");
        hung.release();
    }

    /// **The canary** (A9, on real time). A runtime of **one worker**, a resolver
    /// that blocks on a channel the test holds, and a delivery with a short
    /// injected deadline. While the resolver is blocked a canary task on the same
    /// single worker must complete (it can only if the lookup holds no runtime
    /// worker), and the delivery then fails as a typed remote timeout, and not as a
    /// configuration fault. **No assertion depends on elapsed time**: the 30 s is a
    /// ceiling that fails only on a hang, which is what the synchronous check
    /// restored would be.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn a_hung_resolver_holds_no_worker_and_the_delivery_times_out_as_remote() {
        let hung = HungLookup::new();
        let policy =
            EgressPolicy::new(crate::egress::WEBHOOKS, Vec::new()).with_lookup(hung.lookup());
        let client = client(&policy).unwrap();
        let (job, delivery) = a_delivery("http://hung.example/hook");
        let ceiling = Duration::from_secs(30);
        let delivering = tokio::spawn(async move {
            deliver_within(&client, &policy, &job, &delivery, Duration::from_millis(200)).await
        });
        hung.until_entered().await;
        assert!(hung.held(), "premise: the resolver is blocked on the test's channel");
        let (told, canary) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let _ = told.send(());
        });
        tokio::time::timeout(ceiling, canary)
            .await
            .expect("the canary ran while the resolver was held (the ceiling is for a hang)")
            .unwrap();
        assert!(hung.held(), "the canary finished while the resolver was still blocked");
        let failed = tokio::time::timeout(ceiling, delivering)
            .await
            .expect("the delivery ended (the ceiling is for a hang)")
            .unwrap()
            .unwrap_err();
        assert!(failed.timed_out, "typed as a timeout: {failed:?}");
        assert!(!failed.config && !failed.lookups_busy, "and remote: {failed:?}");
        hung.release();
    }

    /// **A stop during a hung lookup does not wait for it.** The supervisor
    /// stops the dispatcher by aborting it, which lands at its next yield; the
    /// lookup holds a blocking-pool thread, not the task, so the delivery ends
    /// at once and the lookup is left to finish with nobody waiting.
    #[tokio::test(start_paused = true)]
    async fn a_stop_during_a_hung_lookup_ends_the_delivery_without_waiting_for_the_lookup() {
        let hung = HungLookup::new();
        let policy =
            EgressPolicy::new(crate::egress::WEBHOOKS, Vec::new()).with_lookup(hung.lookup());
        let client = client(&policy).unwrap();
        let (job, delivery) = a_delivery("http://hangs.example/hook");
        let delivering =
            tokio::spawn(async move { deliver(&client, &policy, &job, &delivery).await });
        hung.until_entered().await;

        delivering.abort();
        let ended = delivering.await;
        assert!(ended.as_ref().is_err_and(|e| e.is_cancelled()), "{ended:?}");
        assert!(hung.held(), "the delivery ended while the lookup was still unanswered");
        hung.release();
    }

    /// The heartbeat a pass leaves (ADR-213), read back from the class's own cell: a
    /// delivery that fails is **remote** (an endpoint's doing, never this member's),
    /// an address the egress policy refuses is **config**, a registry that cannot be
    /// read is **local** and a bad cycle, and what the member owned is counted. A
    /// cell on the pass's task, so only it sees them.
    #[tokio::test(flavor = "current_thread")]
    async fn a_pass_classifies_what_it_saw_as_remote_config_or_local_and_counts_what_it_owns() {
        use kimmy_storage::class_step::{self, ClassCell, MonotonicClock};
        let cell = |_: &str| ClassCell::leak(std::sync::Arc::new(MonotonicClock::new()));
        let pass = |state: SharedState, policy: EgressPolicy, cell: &'static ClassCell| async move {
            let client = client(&policy).unwrap();
            let mut backoff = Backoff::default();
            let (me, live) = (NodeId::generate(), BTreeSet::new());
            class_step::scope(cell, async {
                dispatch_once(&state, &client, &policy, me, &live, &mut backoff, Limits::default())
                    .await
            })
            .await
        };
        let event_for = |dir: &tempfile::TempDir, url: &str| {
            let state = crate::state::tests::a_state(dir);
            let coll = state.engine.create_collection("shop", "orders").unwrap();
            subscribe(
                &state,
                "wh_a",
                bson::doc! {
                    "url": url, "secret": "s", "database": "shop",
                    "collection": "orders", "operations": ["insert"],
                },
            );
            state.engine.insert(&coll, bson::doc! { "_id": 1 }).unwrap();
            state
        };

        // An endpoint nothing listens on: remote.
        let dir = tempfile::tempdir().unwrap();
        let state = event_for(&dir, "http://127.0.0.1:1/hook");
        let remote = cell("remote");
        let outcome = pass(
            state,
            EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]),
            remote,
        )
        .await;
        assert_eq!(outcome.failed, 1, "the delivery failed");
        let r = remote.reading();
        assert_eq!((r.remote_fault, r.config_fault, r.local_fault), (1, 0, 0), "{r:?}");
        assert_eq!(
            (r.owned, r.cycles, r.cycles_bad),
            (1, 1, 0),
            "it owned the subscription: {r:?}"
        );

        // An address the policy refuses: config, and not remote.
        let dir = tempfile::tempdir().unwrap();
        let state = event_for(&dir, "http://127.0.0.1:1/hook");
        let config = cell("config");
        let outcome =
            pass(state, EgressPolicy::new(crate::egress::WEBHOOKS, Vec::new()), config).await;
        assert_eq!(outcome.failed, 1);
        let r = config.reading();
        assert_eq!((r.config_fault, r.remote_fault, r.local_fault), (1, 0, 0), "{r:?}");

        // A registry the pass cannot read: a local fault and a bad cycle, owning
        // nothing it could count.
        let dir = tempfile::tempdir().unwrap();
        let state = event_for(&dir, "http://127.0.0.1:1/hook");
        let local = cell("local");
        class_step::test_fail_step_on_this_thread(class_step::Class::Webhooks, true);
        pass(state, EgressPolicy::new(crate::egress::WEBHOOKS, Vec::new()), local).await;
        class_step::test_fail_step_on_this_thread(class_step::Class::Webhooks, false);
        let r = local.reading();
        assert_eq!((r.local_fault, r.remote_fault, r.config_fault), (1, 0, 0), "{r:?}");
        assert_eq!((r.cycles, r.cycles_bad, r.owned), (1, 1, 0), "{r:?}");
    }

    /// **A delivery whose host was not looked up, because the node's lookups
    /// were all busy, does not count against its subscription's backoff.** The
    /// lookups can be filled by somebody else's names; counting them would back
    /// every subscription off for up to five minutes on another's doing. It is
    /// failed, counted and logged, and tried again at the next pass. A host
    /// that was looked up and did not resolve still counts.
    #[tokio::test]
    async fn a_delivery_refused_for_busy_lookups_is_retried_at_the_next_pass_without_backoff() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        let coll = state.engine.create_collection("shop", "orders").unwrap();
        subscribe(
            &state,
            "wh_a",
            bson::doc! {
                "url": "http://busy.example/hook", "secret": "s", "database": "shop",
                "collection": "orders", "operations": ["insert"],
            },
        );
        state.engine.insert(&coll, bson::doc! { "_id": 1 }).unwrap();

        let hung = HungLookup::new();
        let policy =
            EgressPolicy::new(crate::egress::WEBHOOKS, Vec::new()).with_lookup(hung.lookup());
        let holders: Vec<_> = (0..crate::egress::MAX_LOOKUPS_IN_FLIGHT)
            .map(|i| {
                let policy = policy.clone();
                tokio::spawn(
                    async move { policy.check_async(&format!("http://h{i}.example/")).await },
                )
            })
            .collect();
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }

        let client = client(&policy).unwrap();
        let mut backoff = Backoff::default();
        let (me, live) = (NodeId::generate(), BTreeSet::new());
        for pass in 0..2 {
            let outcome =
                dispatch_once(&state, &client, &policy, me, &live, &mut backoff, Limits::default())
                    .await;
            assert_eq!(
                (outcome.failed, outcome.skipped_backoff),
                (1, 0),
                "pass {pass}: {outcome:?}"
            );
            assert_eq!(backoff.failure_count("wh_a"), 0, "pass {pass}");
        }

        hung.release();
        for holder in holders {
            let _ = holder.await;
        }
        let outcome =
            dispatch_once(&state, &client, &policy, me, &live, &mut backoff, Limits::default())
                .await;
        assert_eq!(outcome.failed, 1, "{outcome:?}");
        assert_eq!(backoff.failure_count("wh_a"), 1, "a host that did not resolve counts");
    }

    /// **Behind a proxy, the check before the send is the only check of the
    /// target.** A client that sends through a proxy, as one honouring
    /// `HTTP_PROXY` does, dials the proxy, so its own checked resolver is asked
    /// about the proxy and never about the target. A host that resolves inward
    /// has to be refused by the check `deliver` makes first, and the request
    /// must never reach the proxy.
    #[tokio::test]
    async fn behind_a_proxy_the_check_before_the_send_refuses_an_inward_host() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // A proxy that answers every request `200` and counts them.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = listener.local_addr().unwrap();
        let requests = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&requests);
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                counted.fetch_add(1, SeqCst);
                let mut buf = vec![0u8; 4096];
                let _ = socket.read(&mut buf).await;
                let _ = socket
                    .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                    .await;
            }
        });

        let inward: crate::egress::Lookup =
            Arc::new(|_host: &str| Ok(vec!["10.0.0.5".parse().unwrap()]));
        let policy = EgressPolicy::new(crate::egress::WEBHOOKS, Vec::new()).with_lookup(inward);
        // The delivery client as `client` builds it, sending through the proxy.
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .dns_resolver(Arc::new(crate::egress::CheckedResolver::new(policy.clone())))
            .proxy(reqwest::Proxy::http(format!("http://{proxy}")).unwrap())
            .build()
            .unwrap();

        // Premise: the client's own resolver never sees the target. Sent
        // straight, the request goes through the proxy and is answered.
        let straight = client.post("http://inward.example/hook").send().await.unwrap();
        assert!(straight.status().is_success(), "{}", straight.status());
        assert_eq!(requests.load(SeqCst), 1);

        let (job, delivery) = a_delivery("http://inward.example/hook");
        let err = deliver(&client, &policy, &job, &delivery).await.unwrap_err().message;
        assert!(err.contains("10.0.0.5") && err.contains("not a public address"), "{err}");
        assert_eq!(requests.load(SeqCst), 1, "the refused delivery reached the proxy");
    }

    /// The subscription counts are read from the registry at the scrape
    /// (ADR-187), with no dispatcher pass behind them, and a record the
    /// dispatcher cannot load is counted: it is registered, and not being
    /// delivered is not a reason to vanish from the count.
    ///
    /// No subscription is stopped: wh_b's record carries a `state` of `invalidated`, which only an earlier build wrote
    /// and no 0.62.0 store holds, written here by hand. No `state` is read any more. CLAIMS: (1) every record that
    /// decodes is counted active, wh_b among them; (2) the page says so and has no `invalidated` value. The
    /// dispatcher's load skipping the malformed wh_c is a guard, after.
    #[test]
    fn the_subscription_counts_are_read_at_the_scrape_and_count_what_the_dispatcher_skips() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        assert_eq!(
            subscription_counts(&state).unwrap(),
            SubscriptionCounts::default(),
            "no registry yet"
        );
        let whole = bson::doc! {
            "url": "https://example.com/hook", "secret": "s", "database": "shop",
            "collection": "orders", "operations": ["insert"],
        };
        subscribe(&state, "wh_a", whole.clone());
        let mut stated = whole;
        stated.insert("state", "invalidated");
        subscribe(&state, "wh_b", stated);
        subscribe(&state, "wh_c", bson::doc! { "url": "https://example.com/no-secret" });

        let readings = state.storage_readings().unwrap();
        assert_eq!(
            readings.webhook_active, 3,
            "CLAIM 1: every record that decodes is counted active: a stored `state` is not read"
        );
        let out = state.metrics.render_with(&readings);
        assert!(
            out.contains("kimmy_webhook_subscriptions{state=\"active\"} 3\n")
                && !out.contains("kimmy_webhook_subscriptions{state=\"invalidated\"}"),
            "CLAIM 2: the page counts 3 active, and has no `invalidated` value: {out}"
        );
        assert_eq!(load_jobs(&state).unwrap().len(), 2, "the dispatcher skips the malformed one");
    }

    /// The parsed filters of all subscriptions together were in memory at each pass. Now there are
    /// no more than may be registered here, and the others are read when their job has its turn.
    #[test]
    fn a_pass_keeps_no_more_filters_than_may_be_registered() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        let numbers: Vec<i32> = (0..1_000).collect();
        let filter = bson::doc! { "n": { "$in": numbers } };
        let one = crate::event_filter::EventFilter::from_document(&filter).unwrap().held_bytes();
        state.set_filter_memory(4 * (2 * one + 100));
        for id in ["wh_a", "wh_b", "wh_c", "wh_d"] {
            let record = bson::doc! {
                "url": format!("https://example.com/{id}"), "secret": "s", "database": "shop",
                "collection": "orders", "operations": ["insert"], "filter": filter.clone(),
            };
            subscribe(&state, id, record);
        }
        let jobs = load_jobs(&state).unwrap();
        assert_eq!(jobs.len(), 4, "none is left out");
        let kept: Vec<_> = jobs.iter().filter(|job| !job.filter_apart).collect();
        assert_eq!(kept.len(), 2);
        assert!(kept.iter().all(|job| job.filter.is_some()));
        for apart in jobs.iter().filter(|job| job.filter_apart) {
            assert!(apart.filter.is_none());
            let again = job_again(&state, &apart.id).unwrap().unwrap();
            assert!(again.filter_apart && again.filter.is_some());
            assert_eq!((again.id, again.url), (apart.id.clone(), apart.url.clone()));
        }
    }

    /// A pass reads each registration whole. Where one is long it waits for the room to read it, as
    /// the requests that read it do.
    #[tokio::test]
    async fn a_pass_waits_for_room_to_read_a_long_registration() {
        use std::time::Duration;
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        state.engine.create_collection("shop", "orders").unwrap();
        let numbers: Vec<i64> = (0..40_000).collect();
        let record = bson::doc! {
            "url": "http://127.0.0.1:9/hook", "secret": "s", "database": "shop",
            "collection": "orders", "operations": ["insert"],
            "filter": { "n": { "$in": numbers } },
        };
        subscribe(&state, "wh_long", record);
        let client = reqwest::Client::new();
        let policy = EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]);
        let me = node(1);
        let live = BTreeSet::from([me]);
        let mut backoff = Backoff::default();
        let room = state.filter_memory().room_to_read(usize::MAX).await;
        let mut pass = std::pin::pin!(dispatch_once(
            &state,
            &client,
            &policy,
            me,
            &live,
            &mut backoff,
            Limits::default()
        ));
        let waited = tokio::time::timeout(Duration::from_millis(200), &mut pass).await;
        assert!(waited.is_err(), "the pass read the record without room");
        drop(room);
        tokio::time::timeout(Duration::from_secs(5), pass).await.expect("the pass ends");
    }

    /// No subscription is stopped: a subscription whose stored record carries a `state` of `invalidated`, which only an
    /// earlier build wrote and no 0.62.0 store holds (written here by hand), is delivered as any other: the dispatcher
    /// reads no `state`. wh_t, the same subscription with no `state`, posts to the same receiver; each body names its
    /// subscription. CLAIMS: in one pass, (1) wh_t is sent document 1, and (2) so is wh_s.
    #[tokio::test]
    async fn a_subscription_whose_record_carries_a_state_is_delivered() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        let watched = state.engine.create_collection("shop", "orders").unwrap();
        let (addr, receiver) = a_telling_receiver().await;
        let whole = bson::doc! {
            "url": format!("http://{addr}/hook"), "secret": "s", "database": "shop",
            "collection": "orders", "operations": ["insert"],
        };
        subscribe(&state, "wh_t", whole.clone());
        let mut stated = whole;
        stated.insert("state", "invalidated");
        subscribe(&state, "wh_s", stated);
        state.engine.insert(&watched, bson::doc! { "_id": 1i64 }).unwrap();
        let policy = EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]);
        let client = client(&policy).unwrap();
        let (me, live) = (NodeId::generate(), BTreeSet::new());
        let mut backoff = Backoff::default();

        let outcome =
            dispatch_once(&state, &client, &policy, me, &live, &mut backoff, Limits::default())
                .await;

        let sent_one = |subscription: &str| {
            receiver.bodies().iter().any(|b| {
                b["subscription"] == subscription
                    && b["events"]
                        .as_array()
                        .is_some_and(|e| e.iter().any(|e| e["documentKey"]["_id"] == 1))
            })
        };
        assert!(
            sent_one("wh_t"),
            "CLAIM 1: wh_t, with no `state`, is sent document 1: {:?} ({outcome:?})",
            receiver.bodies()
        );
        assert!(
            sent_one("wh_s"),
            "CLAIM 2: wh_s, whose record carries a `state`, is sent document 1 too: {:?} ({outcome:?})",
            receiver.bodies()
        );
    }

    /// A registry that cannot be read is an error from the dispatcher's load,
    /// not an empty registry (ADR-187), through the real read: the dispatcher
    /// reports no backlog and no progress. The scrape fails too, though here
    /// it fails at the collection listing, which reads the same metadata
    /// first, so this does not pin the subscription count's own propagation:
    /// nothing can fail the documents table while the listing still reads.
    #[tokio::test]
    async fn an_unreadable_registry_is_an_error_to_the_dispatcher_and_the_scrape() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        subscribe(&state, "wh_a", bson::doc! { "url": "https://example.com/hook" });
        state.engine.corrupt_collection_meta_for_test(WEBHOOKS_DB, WEBHOOKS_COLLECTION);

        assert!(load_jobs(&state).is_err(), "an unreadable registry is not an empty one");
        state.metrics.set_webhook_backlog(42);
        let later = std::time::Instant::now() + Duration::from_secs(1_000);
        let read = |state: &SharedState| {
            let s = state.metrics.snapshot_with_at(&Default::default(), later);
            (
                s.webhook_backlog_secs,
                s.task_progress_age_secs[crate::metrics::progress_slot("webhook_dispatcher")],
            )
        };
        let before = read(&state);
        let client = reqwest::Client::new();
        let policy = EgressPolicy::new(crate::egress::WEBHOOKS, Vec::new());
        let mut backoff = Backoff::default();
        let (me, live) = (NodeId::generate(), BTreeSet::new());
        dispatch_once(&state, &client, &policy, me, &live, &mut backoff, Limits::default()).await;
        assert_eq!(read(&state), before, "the backlog and the dispatcher's age are untouched");

        assert!(state.storage_readings().is_err(), "the scrape fails rather than reading 0");
    }

    /// A pass in which a read after the registry fails writes neither the
    /// backlog nor progress (ADR-187): the subscription it could not read was
    /// not measured. It used to read a failed version vector as caught up, and
    /// skip a subscription whose oplog window it could not read, and then
    /// report a healthy backlog either way. The position read is the cap's, the
    /// witnessed vector (it was the version vector).
    #[tokio::test]
    async fn a_pass_whose_later_reads_fail_writes_no_backlog_and_no_progress() {
        for (arm, break_it) in [
            (
                "the witnessed vector",
                (|engine: &kimmy_storage::Engine| {
                    engine.fail_next_for_test(kimmy_storage::FailPoint::WitnessedRead, 1)
                }) as fn(&_),
            ),
            ("the oplog window", kimmy_storage::Engine::corrupt_oplog_for_test),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let state = crate::state::tests::a_state(&dir);
            subscribe(
                &state,
                "wh_a",
                bson::doc! {
                    "url": "https://example.com/hook", "secret": "s", "database": "shop",
                    "collection": "orders", "operations": ["insert"],
                },
            );
            let coll = state.engine.create_collection("shop", "orders").unwrap();
            state.engine.insert(&coll, bson::doc! { "_id": 1 }).unwrap();
            break_it(&state.engine);

            state.metrics.set_webhook_backlog(42);
            let later = std::time::Instant::now() + Duration::from_secs(1_000);
            let read = |state: &SharedState| {
                let s = state.metrics.snapshot_with_at(&Default::default(), later);
                (
                    s.webhook_backlog_secs,
                    s.task_progress_age_secs[crate::metrics::progress_slot("webhook_dispatcher")],
                )
            };
            let before = read(&state);
            let client = reqwest::Client::new();
            let policy = EgressPolicy::new(crate::egress::WEBHOOKS, Vec::new());
            let (me, live) = (NodeId::generate(), BTreeSet::new());
            let mut backoff = Backoff::default();
            let outcome =
                dispatch_once(&state, &client, &policy, me, &live, &mut backoff, Limits::default())
                    .await;
            assert_eq!(outcome.delivered, 0, "{arm}: premise: nothing went out");
            assert_eq!(read(&state), before, "{arm}: the backlog and the age are untouched");
        }
    }

    /// One record that does not decode is counted, not a failed scrape: the
    /// rest of the page, and every other subscription, still reads.
    #[test]
    fn an_undecodable_record_is_counted_as_unreadable_and_the_rest_still_read_and_load() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        let whole = bson::doc! {
            "url": "https://example.com/hook", "secret": "s", "database": "shop",
            "collection": "orders", "operations": ["insert"],
        };
        subscribe(&state, "wh_a", whole);
        let meta = state.engine.get_collection(WEBHOOKS_DB, WEBHOOKS_COLLECTION).unwrap();
        // Stored ahead of every real record, so a walk that stopped at it
        // would load nothing: the shape the dispatcher's load used to have.
        state.engine.store_undecodable_doc_for_test(&meta, b"\x00broken");

        let readings = state.storage_readings().expect("one bad record does not fail the scrape");
        assert_eq!((readings.webhook_active, readings.webhook_unreadable), (1, 1));
        let out = state.metrics.render_with(&readings);
        assert!(out.contains("kimmy_webhook_subscriptions{state=\"unreadable\"} 1\n"), "{out}");
        // And delivery goes on for every other subscription: the bad record is
        // skipped, not a reason to load nothing.
        let jobs = load_jobs(&state).expect("one bad record is not a failed read");
        assert_eq!(jobs.iter().map(|j| j.id.as_str()).collect::<Vec<_>>(), ["wh_a"]);
    }

    /// The signature a receiver validates. Recorded from the implementation
    /// that first produced it, because a change here is not a failing build
    /// but a fleet of webhook receivers rejecting deliveries they should
    /// accept — and the signature is over `timestamp || "." || body`, so the
    /// framing matters as much as the HMAC. RFC 4231 covers the primitive in
    /// `kimmy-cluster`'s `protocol.rs`.
    #[test]
    fn a_webhook_signature_is_what_it_has_always_been() {
        assert_eq!(
            sign("webhook-secret", 1_725_000_000_000, "{\"a\":1}"),
            "681e8c00c9729c98988c22dfd6baeba0507b96d7f87ae2d4a0e3466439a84fc7"
        );
    }

    /// A writer a test can read back.
    #[derive(Clone, Default)]
    struct Captured(Arc<parking_lot::Mutex<Vec<u8>>>);

    impl std::io::Write for Captured {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
        type Writer = Captured;
        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    /// Run `body` and return the log lines it wrote at `warn` or above.
    fn warnings_of(body: impl FnOnce()) -> Vec<String> {
        let sink = Captured::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(sink.clone())
            .with_max_level(tracing::Level::WARN)
            .without_time()
            .with_ansi(false)
            .finish();
        let _not_alone = a_second_dispatcher();
        tracing::subscriber::with_default(subscriber, body);
        let out = String::from_utf8(sink.0.lock().clone()).expect("utf-8");
        out.lines().map(str::to_string).collect()
    }

    /// Progress written by `progress_record_of` is read back whole, and a union of two
    /// records keeps the higher position of each origin.
    #[test]
    fn progress_written_with_origin_keys_reads_back() {
        let (a, b) = (node(1), node(2));
        let epoch = Epoch::new(Hlc::new(7, 0), [9; 8]);
        let mut written = VersionVector::new();
        written.insert(kimmy_core::Origin::new(a, Epoch::ZERO), Hlc::new(100, 3));
        written.insert(kimmy_core::Origin::new(a, epoch), Hlc::new(200, 0));
        written.insert(kimmy_core::Origin::new(b, epoch), Hlc::new(50, 1));
        let (_, document) = progress_record_of(a, "wh_round", &written);
        assert_eq!(document.get_str("_id").unwrap(), format!("wh_round:{a}"));

        let mut read = VersionVector::new();
        let warnings = warnings_of(|| {
            read_delivered(
                "wh_round",
                "wh_round:x",
                document.get_document("delivered").unwrap(),
                &mut read,
            )
        });
        assert_eq!(read, written, "every origin comes back with its own position");
        assert!(warnings.is_empty(), "{warnings:?}");
    }

    /// **The mark times told, cut to what a token holds, keep a rewind and this member's own.** Both have the oldest times
    /// and the highest origins here: a cut by time alone, or the token's own cut, leaves them out, and the receiver would be
    /// told of the rewind at every pass. The oldest of the others go, and no more than have to.
    #[test]
    fn mark_times_over_a_tokens_limit_keep_the_rewind_and_the_members_own() {
        let of = |n: u64, node| Origin::new(node, Epoch::new(Hlc::new(n, 0), [0; 8]));
        let (member, rewind) = (of(1, node(0xFE)), of(2, node(0xFF)));
        let others: Vec<(Origin, Hlc)> = (0..MAX_TOKEN_ORIGINS as u64 + 3)
            .map(|n| (of(100 + n, node(1)), Hlc::new(10_000 - n, 0)))
            .collect();
        let told = [(member, Hlc::new(1, 0)), (rewind, rewind.epoch.start_hlc())];
        let marks: VersionVector = others.iter().copied().chain(told).collect();

        let cut = marks_for_a_token(marks, member, &[rewind]);
        // Five too many: the five oldest of the others, which are the last five of the list.
        let kept = others.len() - 5;
        let wanted: VersionVector = others[..kept].iter().copied().chain(told).collect();
        assert_eq!(wanted.len(), MAX_TOKEN_ORIGINS, "premise: the limit is reached and not passed");
        assert_eq!(cut, wanted, "the rewind and the member's own stay, and the oldest others go");

        let token = ResumeToken::issued(
            Stamp::new(Hlc::new(1, 0), member.node, member.epoch),
            member,
            VersionVector::new(),
        )
        .in_span_told(VersionVector::new(), cut.clone(), false);
        let read =
            decode_token("wh_cut", &encode_token("wh_cut", &token)).expect("the token reads");
        let marks = read.issued.expect("an issued token").mark_told;
        assert!(names_every(&marks, &[rewind, member]), "the token itself cuts nothing more");

        assert_eq!(
            marks_for_a_token(cut.clone(), member, &[rewind]),
            cut,
            "at the limit, all stay"
        );
    }

    /// **An `invalidate` that tells of a rewind says which.** A receiver drops an id that it has acted on, so two rewinds told
    /// over the same stored records have two ids, and neither is the id of an event that tells of none. Its `B` is the start of
    /// the latest rewind's epoch where nothing else is owed, and what else is owed goes before it.
    #[test]
    fn two_rewinds_told_over_the_same_records_have_two_ids() {
        let of = |n: u64| Origin::new(node(1), Epoch::new(Hlc::new(n, 0), [0; 8]));
        let telling =
            |rewinds: &[Origin]| SpanDue { rewinds: rewinds.to_vec(), ..SpanDue::default() };
        let union: VersionVector = [(of(1), Hlc::new(5, 0))].into_iter().collect();
        let ids: BTreeSet<String> = [vec![], vec![of(10)], vec![of(20)], vec![of(10), of(20)]]
            .iter()
            .map(|rewinds| point_of_union(&union, &telling(rewinds), None))
            .collect();
        assert_eq!(ids.len(), 4, "each has its own id: {ids:?}");

        let mut due = telling(&[of(10), of(20)]);
        assert!(!due.is_empty() && telling(&[]).is_empty(), "a rewind that was not told is owed");
        assert_eq!(due.b(), Some(Hlc::new(20, 0)), "the latest rewind's start");
        due.mark = Some((of(10), Hlc::new(15, 0)));
        assert_eq!(due.b(), Some(Hlc::new(15, 0)), "a mark that is owed goes before it");
    }

    /// Each unusable shape is reported at `warn` once across two reads of the record, counts
    /// as nothing delivered, and does not stop a good entry beside it.
    #[test]
    fn each_unusable_progress_shape_warns_once() {
        let good = kimmy_core::Origin::new(node(5), Epoch::ZERO);
        let hlc = |ms: u64| bson::Binary {
            subtype: bson::spec::BinarySubtype::Generic,
            bytes: Hlc::new(ms, 0).to_bytes().to_vec(),
        };
        // One record per shape, with a good entry under another key.
        let other = kimmy_core::Origin::new(node(7), Epoch::ZERO);
        let cases: [(&str, String, bson::Bson, &str); 4] = [
            ("wh_old", node(6).to_string(), hlc(10).into(), "no epoch"),
            ("wh_bad", "not-an-origin".to_string(), hlc(10).into(), "not an origin"),
            ("wh_text", good.to_string(), bson::Bson::String("x".into()), "not binary"),
            (
                "wh_short",
                good.to_string(),
                bson::Binary { subtype: bson::spec::BinarySubtype::Generic, bytes: vec![1, 2, 3] }
                    .into(),
                "not a 10-byte",
            ),
        ];
        for (subscription, key, value, needle) in cases {
            let mut delivered = Document::new();
            delivered.insert(key.clone(), value);
            delivered.insert(other.to_string(), hlc(99));
            let record = format!("{subscription}:n");
            let mut union = VersionVector::new();
            let warnings = warnings_of(|| {
                read_delivered(subscription, &record, &delivered, &mut union);
                read_delivered(subscription, &record, &delivered, &mut union);
            });
            assert_eq!(warnings.len(), 1, "{subscription}: {warnings:?}");
            let line = &warnings[0];
            for named in [subscription, record.as_str(), key.as_str(), needle] {
                assert!(line.contains(named), "{subscription}: {named:?} not in {line}");
            }
            assert_eq!(union.len(), 1, "{subscription}: only the good entry counts");
            assert_eq!(union.get(other), Hlc::new(99, 0));
        }
    }

    fn entry(kind: OpKind, collection: u64, ms: u64) -> OplogEntry {
        OplogEntry {
            stamp: Stamp::new(Hlc::new(ms, 0), NodeId::generate(), Epoch::ZERO),
            kind,
            collection: kimmy_core::ids::CollectionId(collection),
            doc_id: Some(DocId::Int64(1)),
            body: None,
            meta: None,
        }
    }

    #[test]
    fn a_signature_covers_the_timestamp_as_well_as_the_body() {
        // Signing the body alone would leave the timestamp free to change, so a
        // captured delivery could be replayed later with a fresh one and still
        // verify.
        let a = sign("secret", 1_000, "{}");
        let b = sign("secret", 2_000, "{}");
        assert_ne!(a, b, "the timestamp must be inside the signature");

        assert_ne!(sign("secret", 1_000, "{}"), sign("other", 1_000, "{}"));
        assert_eq!(sign("secret", 1_000, "{}"), sign("secret", 1_000, "{}"));
        assert_eq!(a.len(), 64, "hex-encoded SHA-256");
    }

    #[test]
    fn the_secret_never_appears_in_a_signature() {
        let secret = "a-very-recognizable-webhook-secret";
        let signature = sign(secret, 1, "{}");
        assert!(!signature.contains(secret));
    }

    #[test]
    fn an_event_id_is_stable_and_unique() {
        // Stable across redeliveries, so a receiver deduplicating on it works;
        // unique per change, so two changes never collapse into one.
        let e = entry(OpKind::Insert, 1, 100);
        assert_eq!(event_id(&e), event_id(&e), "must be stable");
        assert_ne!(event_id(&e), event_id(&entry(OpKind::Insert, 1, 101)));
    }

    #[test]
    fn two_epochs_of_one_node_at_one_hlc_give_two_event_ids() {
        // A restored member's new epoch can stamp a write at an HLC its old epoch already used
        // (a clock behind the lost writes): two changes, which a receiver deduplicating on the
        // id must not collapse into one.
        let old = entry(OpKind::Insert, 1, 100);
        let mut new = old.clone();
        new.stamp.epoch = Epoch::new(old.stamp.hlc, [1; 8]);
        assert_ne!(event_id(&old), event_id(&new));
        let header = |e: &OplogEntry| super::first_event_id(&[super::render(e, "d", "c")]);
        assert_ne!(header(&old), header(&new), "nor the X-Kimmy-Event-Id header");
        assert_eq!(header(&new), event_id(&new), "the header is the first event's id");
    }

    /// A loss entry of collection `collection` whose body decodes.
    fn a_loss_entry(collection: u64) -> OplogEntry {
        use kimmy_core::merge_state::{
            LossKey, LossKind, LossValue, MStamp, MergeState, Path, Value, WriterId,
        };
        let writer = WriterId { node: NodeId::from_bytes([3; 16]), epoch: Epoch::ZERO };
        let key = LossKey::field(
            LossKind::Clash,
            Path::flat("x").unwrap(),
            MStamp { hlc: Hlc::new(5, 0), writer },
        );
        OplogEntry {
            body: Some(MergeState::encode_loss_record(&key, &LossValue::Value(Value::Int64(1)))),
            ..entry(OpKind::LossRecord, collection, 9)
        }
    }

    /// An observation of a write a replacing `$out` made late, of the name `app.orders`, whose body decodes.
    fn an_out_replaced_entry() -> OplogEntry {
        let loss = kimmy_core::OutLoss {
            db: "app".into(),
            name: "orders".into(),
            physical: kimmy_core::ids::CollectionId::derive("app", "orders"),
            loser: Stamp::new(Hlc::new(5, 0), NodeId::from_bytes([3; 16]), Epoch::ZERO),
            image: Some(bson::serialize_to_vec(&bson::doc! { "_id": 1_i64, "v": "late" }).unwrap()),
            cut: false,
            cell: None,
        };
        OplogEntry {
            body: Some(bson::serialize_to_vec(&loss).unwrap()),
            ..entry(
                OpKind::OutReplaced,
                kimmy_core::ids::CollectionId::derive("app", "orders").0,
                9,
            )
        }
    }

    /// `outReplaced` is opt-in: only a subscription that lists it is told the observation, on the name it was addressed to, and one that
    /// cannot be rendered is told to no one.
    #[test]
    fn an_out_replaced_entry_is_wanted_only_by_a_subscription_that_lists_it() {
        let told = an_out_replaced_entry();
        let id = told.collection.0;
        let listed = vec!["outReplaced".to_string()];
        assert!(wanted(&told, id, &listed), "a subscription that lists it is told");
        assert!(wanted(&told, id, &["insert".to_string(), "outReplaced".to_string()]));
        assert!(!wanted(&told, id, &[]), "an empty list is the document operations, not this one");
        assert!(!wanted(&told, id, &["conflictResolved".to_string()]), "nor is the other opt-in");
        assert!(!wanted(&told, id + 1, &listed), "another name's is not its");
        let mut garbled = told.clone();
        garbled.body = Some(vec![1, 2, 3]);
        assert!(!wanted(&garbled, id, &listed), "one whose body does not decode cannot be told");
        let mut elsewhere = told.clone();
        elsewhere.collection = kimmy_core::ids::CollectionId(id + 1);
        assert!(
            !wanted(&elsewhere, id + 1, &listed),
            "one whose names derive another collection than its own is not told"
        );
    }

    /// An event of a lost write that alone would not fit the payload cap is sent, without its image and saying why, and never skipped.
    #[test]
    fn an_out_replaced_event_that_alone_exceeds_the_payload_cap_is_sent_without_its_image() {
        let dir = tempfile::tempdir().unwrap();
        let engine = kimmy_storage::Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let mut told = an_out_replaced_entry();
        let loss = kimmy_core::OutLoss {
            image: Some(
                bson::serialize_to_vec(&bson::doc! { "_id": 1_i64, "v": "x".repeat(3000) })
                    .unwrap(),
            ),
            ..bson::deserialize_from_slice(told.body.as_deref().unwrap()).unwrap()
        };
        told.body = Some(bson::serialize_to_vec(&loss).unwrap());
        let job = Job {
            id: "wh_test".into(),
            url: "http://hook.example/".into(),
            secret: "s".into(),
            database: "app".into(),
            collection: "orders".into(),
            collection_id: told.collection.0,
            operations: vec!["outReplaced".into()],
            filter: None,
            filter_apart: false,
            max_attempts: None,
            dead_letter_collection: None,
            semantic: None,
            shadow_id: None,
            keeps_token: true,
        };
        let cap = envelope_overhead("wh_test") + 1_000;
        let shown = ShownForDelivery::default();
        assert!(
            render_entry(&told, "app", "orders", &shown, true, false).unwrap().to_string().len()
                > cap,
            "premise: the whole event does not fit"
        );

        let assembled = assemble(
            &engine,
            &job,
            std::slice::from_ref(&told),
            cap,
            None,
            Vec::new(),
            None,
            &ExpressionMemory::default(),
        )
        .unwrap();

        assert_eq!(assembled.events.len(), 1, "the event is sent, not skipped");
        assert_eq!(assembled.events[0]["imageOmitted"], true, "{}", assembled.events[0]);
        assert_eq!(assembled.events[0]["omittedReason"], "payloadTooLarge");
        assert!(assembled.events[0].get("image").is_none(), "{}", assembled.events[0]);
    }

    /// Neither a tokenless webhook nor a token-keeping webhook (even with `boundary: None`) is told of an expiry
    /// where a write stands that the expiry had not seen (ADR-335), under both `field` and `document` merge policies:
    /// a receiver would otherwise let go of a document that stands. Where nothing stands, the receiver is told of it.
    #[test]
    fn a_webhook_is_not_told_of_an_expiry_that_a_newer_write_outlived() {
        use kimmy_storage::{Engine, SnapshotProgress};
        for policy in [kimmy_core::MergePolicy::Field, kimmy_core::MergePolicy::Document] {
            let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
            let [a, b] = [0, 1].map(|n| Engine::open(&dirs[n].path().join("kimmy.redb")).unwrap());
            a.create_collection_with_policy("shop", "orders", policy, None).unwrap();
            let by = vec![kimmy_core::IndexField::ascending("at")];
            a.create_index_with(
                "shop",
                "orders",
                by,
                false,
                Default::default(),
                None,
                Some(1),
                None,
            )
            .unwrap();
            let coll = a.get_collection("shop", "orders").unwrap();
            let id = kimmy_core::DocId::Int64(1);
            let order = |text: &str| {
                bson::doc! { "_id": 1i64, "text": text, "at": bson::DateTime::from_millis(1_000) }
            };
            a.insert(&coll, order("v1")).unwrap();
            let page = a.snapshot_page(None, None).unwrap();
            b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &page)
                .unwrap();
            let pause = || std::thread::sleep(Duration::from_millis(3));
            pause();
            b.replace(&coll, &id, order("v2"), false).unwrap();
            pause();
            a.name_expired_versions(true);
            assert_eq!(a.expire_documents(&coll, &coll.indexes[0], 10_000_000).unwrap().deleted, 1);
            let changes = |engine: &Engine| {
                let mut entries = engine
                    .read_oplog_from(kimmy_core::Hlc::ZERO, 100, kimmy_storage::WalkScope::Request)
                    .unwrap();
                entries.retain(|entry| entry.kind.is_document());
                entries
            };
            let sent = |keeps_token: bool, entries: &[OplogEntry]| {
                let job = Job {
                    id: "wh_test".into(),
                    url: "http://hook.example/".into(),
                    secret: "s".into(),
                    database: "shop".into(),
                    collection: "orders".into(),
                    collection_id: coll.id.0,
                    operations: Vec::new(),
                    filter: None,
                    filter_apart: false,
                    max_attempts: None,
                    dead_letter_collection: None,
                    semantic: None,
                    shadow_id: None,
                    keeps_token,
                };
                let frame = keeps_token.then_some(KeepingFrame { reserve: 0, boundary: None });
                let memory = ExpressionMemory::default();
                let out = assemble(
                    &a,
                    &job,
                    entries,
                    1_000_000,
                    frame.as_ref(),
                    Vec::new(),
                    None,
                    &memory,
                )
                .unwrap();
                let kinds: Vec<String> = out
                    .events
                    .iter()
                    .map(|event| event["operationType"].as_str().unwrap().to_owned())
                    .collect();
                (kinds, out.stamps.len(), out.passed_over)
            };
            let expiry = changes(&a).pop().unwrap();
            assert_eq!(expiry.kind, OpKind::Delete, "{policy:?}: premise");
            let told = (vec!["delete".to_owned()], 1, 0);
            for keeps in [false, true] {
                assert_eq!(
                    sent(keeps, std::slice::from_ref(&expiry)),
                    told,
                    "{policy:?} keeps={keeps}: nothing stands, so it is told"
                );
            }

            let unseen = changes(&b).pop().unwrap();
            assert_eq!(unseen.kind, OpKind::Replace, "{policy:?}: premise");
            a.apply_batch(std::slice::from_ref(&unseen)).unwrap();
            let held =
                a.get(&coll, &id).unwrap().expect("the write that the expiry had not seen stands");
            assert_eq!(held.get_str("text").unwrap(), "v2", "{policy:?}");
            // Oplog stamp order puts `unseen` before `expiry`: neither tokenless nor token-keeping
            // webhooks may emit a trailing `delete`.
            let batch = [unseen, expiry];
            assert_eq!(
                sent(false, &batch),
                (vec!["replace".to_owned()], 2, 1),
                "{policy:?} tokenless: expiry is covered and not told"
            );
            let (kinds, stamps, passed_over) = sent(true, &batch);
            assert_eq!(stamps, 2, "{policy:?} keeping");
            assert!(
                !kinds.iter().any(|k| k == "delete"),
                "{policy:?} keeping: no trailing delete, got {kinds:?}"
            );
            if policy == kimmy_core::MergePolicy::Document {
                assert_eq!((kinds, passed_over), (vec!["replace".to_owned()], 1));
            }
        }
    }

    /// A subscription that keeps a token is sent the lost image, one that keeps none is sent none, and one whose event alone would not
    /// fit its payload cap is sent it without the image: the same event, under one `eventId`.
    #[test]
    fn an_out_replaced_event_is_sent_with_the_image_only_where_it_is_wanted() {
        let told = an_out_replaced_entry();
        let shown = ShownForDelivery::default();
        let full = render_entry(&told, "app", "orders", &shown, true, false).unwrap();
        assert_eq!(full["operationType"], "outReplaced", "{full}");
        assert_eq!(full["image"], json!({ "_id": 1, "v": "late" }), "{full}");
        assert_eq!(
            (full["database"].as_str(), full["collection"].as_str()),
            (Some("app"), Some("orders"))
        );
        let bare = render_entry(&told, "app", "orders", &shown, false, false).unwrap();
        assert_eq!(bare["imageOmitted"], true, "{bare}");
        assert_eq!(bare["omittedReason"], "noReceiverToken", "{bare}");
        assert!(bare.get("image").is_none() && bare.get("truncated").is_none(), "{bare}");
        let trimmed = render_entry(&told, "app", "orders", &shown, true, true).unwrap();
        assert_eq!(trimmed["omittedReason"], "payloadTooLarge", "{trimmed}");
        for other in [&bare, &trimmed] {
            assert_eq!(other["eventId"], full["eventId"], "one id whatever is left out");
        }
    }

    /// `conflictResolved` is opt-in: only a subscription that lists it is told a loss entry, on its own collection, and one that
    /// cannot be rendered is told to no one.
    #[test]
    fn a_loss_entry_is_wanted_only_by_a_subscription_that_lists_conflict_resolved() {
        let loss = a_loss_entry(7);
        let listed = vec!["conflictResolved".to_string()];
        assert!(wanted(&loss, 7, &listed), "a subscription that lists it is told");
        assert!(wanted(&loss, 7, &["insert".to_string(), "conflictResolved".to_string()]));
        assert!(!wanted(&loss, 7, &[]), "an empty list is the document operations, not this one");
        assert!(!wanted(&loss, 7, &["insert".to_string()]), "nor is a list that does not name it");
        assert!(!wanted(&loss, 8, &listed), "another collection's record is not its");
        let mut no_key = a_loss_entry(7);
        no_key.doc_id = None;
        assert!(!wanted(&no_key, 7, &listed), "a loss entry without a document key cannot be told");
        let mut garbled = a_loss_entry(7);
        garbled.body = Some(vec![0xff, 0xff]);
        assert!(!wanted(&garbled, 7, &listed), "nor one whose body does not decode");
        // A document event is wanted by a list that does not name `conflictResolved`, as it always was.
        assert!(wanted(&entry(OpKind::Insert, 7, 1), 7, &["insert".to_string()]));
        assert!(
            !wanted(&entry(OpKind::Insert, 7, 1), 7, &listed),
            "and a list of only it asks for no document change"
        );
    }

    #[test]
    fn only_document_changes_are_delivered() {
        // A webhook asked for changes to documents. Schema changes carry no
        // document, and a violation record is not a change at all.
        for kind in [
            OpKind::CreateCollection,
            OpKind::DropIndex,
            OpKind::UniqueViolation,
            OpKind::UnkeyedDocument,
            OpKind::LossRecord,
            // A swap's entries (ADR-272): a register event is a schema change and its loss record is a record of
            // its own, whose bytes a `conflictResolved` consumer would read as merge state. The observation that a
            // record entered this member's state is told only to a subscription that lists `outReplaced`.
            OpKind::BindCollection,
            OpKind::AbandonStage,
            OpKind::OutLossRecord,
            OpKind::OutReplaced,
            OpKind::CollectionReplaced,
        ] {
            assert!(!wanted(&entry(kind, 1, 1), 1, &[]), "{kind:?} must not be delivered");
            assert!(
                !wanted(&entry(kind, 1, 1), 1, &["conflictResolved".to_string()])
                    || kind == OpKind::LossRecord,
                "{kind:?} is not a conflictResolved either"
            );
        }
        for kind in [OpKind::Insert, OpKind::Update, OpKind::Replace, OpKind::Delete] {
            assert!(wanted(&entry(kind, 1, 1), 1, &[]), "{kind:?} should be delivered");
        }
    }

    #[test]
    fn a_subscription_only_sees_its_own_collection() {
        assert!(wanted(&entry(OpKind::Insert, 7, 1), 7, &[]));
        assert!(!wanted(&entry(OpKind::Insert, 8, 1), 7, &[]));
    }

    #[test]
    fn an_operation_filter_is_honoured_and_empty_means_all() {
        let filter = vec!["insert".to_string(), "delete".to_string()];
        assert!(wanted(&entry(OpKind::Insert, 1, 1), 1, &filter));
        assert!(wanted(&entry(OpKind::Delete, 1, 1), 1, &filter));
        assert!(!wanted(&entry(OpKind::Update, 1, 1), 1, &filter));
        // Empty is "everything", which is what someone who did not think about
        // it wants.
        assert!(wanted(&entry(OpKind::Update, 1, 1), 1, &[]));
    }

    #[test]
    fn a_rendered_event_carries_what_a_receiver_needs() {
        let rendered = render(&entry(OpKind::Insert, 1, 100), "shop", "orders").to_string();
        assert!(rendered.contains("eventId"), "{rendered}");
        assert!(rendered.contains("\"operationType\":\"insert\""), "{rendered}");
        assert!(rendered.contains("documentKey"), "{rendered}");
    }

    #[test]
    fn a_rendered_document_key_carries_a_binary_subtype() {
        let mut generic = entry(OpKind::Insert, 1, 100);
        generic.doc_id = Some(DocId::Binary { subtype: 0x00, bytes: vec![9; 16] });
        let mut uuid = generic.clone();
        uuid.doc_id = Some(DocId::Binary { subtype: 0x04, bytes: vec![9; 16] });
        for (entry, subtype) in [(&generic, "00"), (&uuid, "04")] {
            let full = render(entry, "shop", "orders");
            assert_eq!(full["documentKey"]["_id"]["$binary"]["subType"], subtype, "{full}");
            let bare = render_without_document(entry, "shop", "orders");
            assert_eq!(bare["documentKey"]["_id"]["$binary"]["subType"], subtype, "{bare}");
        }
    }

    #[test]
    fn a_rendered_event_names_its_database_and_collection() {
        // A receiver fed by several subscriptions routes on these. They
        // shipped as empty strings for all of M6 — this is the test that was
        // missing.
        let rendered = render(&entry(OpKind::Insert, 1, 100), "shop", "orders");
        assert_eq!(rendered["database"], "shop");
        assert_eq!(rendered["collection"], "orders");
    }

    #[test]
    fn backoff_state_does_not_outlive_its_subscription() {
        // Failure state is otherwise only cleared by a successful delivery,
        // which a removed subscription can never have.
        let mut backoff = Backoff::default();
        backoff.failed("wh_kept");
        backoff.failed("wh_removed");
        backoff.note_wrote("wh_kept");
        backoff.note_wrote("wh_removed");

        backoff.prune(&std::collections::HashSet::from(["wh_kept"]));

        assert_eq!(backoff.failure_count("wh_kept"), 1, "a live subscription keeps its state");
        assert_eq!(backoff.failure_count("wh_removed"), 0, "a removed one is forgotten");
        let hour = Duration::from_secs(3_600);
        assert!(backoff.wrote_within("wh_kept", hour), "and keeps when it was last written");
        assert!(
            !backoff.wrote_within("wh_removed", hour),
            "a removed one's write is forgotten too"
        );
    }

    // --- N2-D (WH-27 and WH-28) --------------------------------------------------------------------------------------
    //
    // A member that first plans from a token it did not issue records the arrival boundary in its own progress record
    // before it sends; below that boundary N1-D's pass-over applies to a `document` collection's entries. Every row's
    // writes of document 7 arrive at B before the pass that takes the boundary: below it BY CONSTRUCTION, never read off
    // the record. PREMISE of every row: arrival positions are never reused. No window here collects by retention.

    /// Document 7: the one whose older write is the row's.
    const X: i64 = 7;

    /// One request a keeping receiver was sent, and how it answered.
    #[derive(Clone, Debug)]
    struct Heard {
        body: serde_json::Value,
        status: u16,
        /// The token it answered with: the one it now holds, or the one it named.
        token: String,
        /// Whether the answer reached the sender: `false` where it was lost on the way back.
        answered: bool,
    }

    impl Heard {
        fn sent_from(&self) -> Option<&str> {
            self.body["from"].as_str()
        }
        fn sent_to(&self) -> Option<&str> {
            self.body["to"].as_str()
        }
        fn events(&self) -> Vec<serde_json::Value> {
            self.body["events"].as_array().cloned().unwrap_or_default()
        }
    }

    /// The requests of `heard`, as the documents each carried and how each was answered (a premise's message).
    fn summary(heard: &[Heard]) -> Vec<(u16, bool, Vec<serde_json::Value>)> {
        heard
            .iter()
            .map(|h| {
                let ids = h.events().iter().map(|e| e["documentKey"]["_id"].clone()).collect();
                (h.status, h.answered, ids)
            })
            .collect()
    }

    /// A receiver that keeps one token, as N2 says a keeping receiver does: it applies a delivery only if its `from` is
    /// the token it holds, stores `to` and echoes it (`X-Kimmy-Token`); otherwise it applies nothing and answers `412`
    /// naming the token it holds, or `none`. It keeps the events it applied, in order, and every request as it judged it.
    /// `lose_next` loses the next answer on the way back, the request judged (WH-20's lost answer).
    #[derive(Default)]
    struct KeepingReceiver {
        held: parking_lot::Mutex<Option<String>>,
        applied: parking_lot::Mutex<Vec<serde_json::Value>>,
        heard: parking_lot::Mutex<Vec<Heard>>,
        lose_next: std::sync::atomic::AtomicBool,
    }

    impl KeepingReceiver {
        fn held(&self) -> Option<String> {
            self.held.lock().clone()
        }
        fn heard(&self) -> Vec<Heard> {
            self.heard.lock().clone()
        }
        fn applied(&self) -> Vec<serde_json::Value> {
            self.applied.lock().clone()
        }

        fn judge(&self, body: &serde_json::Value) -> (u16, String) {
            let mut held = self.held.lock();
            let holding = held.clone().unwrap_or_default();
            match (body["from"].as_str(), body["to"].as_str()) {
                (Some(from), Some(to)) if from == holding => {
                    if let Some(events) = body["events"].as_array() {
                        self.applied.lock().extend(events.iter().cloned());
                    }
                    *held = Some(to.to_string());
                    (200, to.to_string())
                }
                _ => (412, held.clone().unwrap_or_else(|| "none".to_string())),
            }
        }
    }

    /// Serve a [`KeepingReceiver`] on a real socket, for the life of the test.
    async fn a_keeping_receiver() -> (std::net::SocketAddr, Arc<KeepingReceiver>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let receiver = Arc::new(KeepingReceiver::default());
        let serving = Arc::clone(&receiver);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let receiver = Arc::clone(&serving);
                tokio::spawn(async move {
                    let mut raw = Vec::new();
                    let mut buf = [0u8; 8192];
                    let body = loop {
                        let Ok(n) = stream.read(&mut buf).await else { return };
                        if n == 0 {
                            return;
                        }
                        raw.extend_from_slice(&buf[..n]);
                        let text = String::from_utf8_lossy(&raw).into_owned();
                        if let Some((head, body)) = text.split_once("\r\n\r\n") {
                            let len: usize = head
                                .lines()
                                .find_map(|l| {
                                    l.to_lowercase()
                                        .strip_prefix("content-length:")
                                        .and_then(|v| v.trim().parse().ok())
                                })
                                .unwrap_or(0);
                            if body.len() >= len {
                                break body.to_string();
                            }
                        }
                    };
                    let parsed: serde_json::Value =
                        serde_json::from_str(&body).unwrap_or(serde_json::Value::Null);
                    let (status, token) = receiver.judge(&parsed);
                    let answered =
                        !receiver.lose_next.swap(false, std::sync::atomic::Ordering::SeqCst);
                    receiver.heard.lock().push(Heard {
                        body: parsed,
                        status,
                        token: token.clone(),
                        answered,
                    });
                    if !answered {
                        return; // the connection closes with no answer
                    }
                    let response = format!(
                        "HTTP/1.1 {status} X\r\nX-Kimmy-Token: {token}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                    let _ = stream.write_all(response.as_bytes()).await;
                });
            }
        });
        (addr, receiver)
    }

    /// One dispatcher pass on `state`, as `me`, the only member it knows of (so it owns the subscription).
    async fn a_keeping_pass(
        state: &SharedState,
        me: NodeId,
        backoff: &mut Backoff,
    ) -> DispatchOutcome {
        let policy = EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]);
        let client = client(&policy).unwrap();
        dispatch_once(state, &client, &policy, me, &BTreeSet::new(), backoff, Limits::default())
            .await
    }

    /// `state` RESTARTED: a new `SharedState` over the same storage. Nothing the dispatcher held in memory survives (the
    /// state, and the `Backoff`, which each pass after it starts afresh); what is stored stays. The engine handle is
    /// shared rather than the file reopened, as api.rs's restart is.
    fn restarted(state: SharedState) -> SharedState {
        let engine = Arc::clone(&state.engine);
        drop(state);
        let tokens =
            kimmy_auth::TokenIssuer::new("a-state-test-secret-a-state-test-secret", 3600).unwrap();
        crate::state_with_egress(
            engine,
            tokens,
            false,
            crate::RateLimits::disabled(),
            EgressPolicy::new(crate::egress::WEBHOOKS, Vec::new()),
        )
        .unwrap()
    }

    /// Every entry `state` has logged, as a peer is served it.
    fn logged(state: &SharedState) -> Vec<OplogEntry> {
        state
            .engine
            .entries_for_peer(Hlc::ZERO, 100_000, kimmy_storage::WalkScope::Background)
            .unwrap()
            .entries
    }

    /// The token B's next pass plans from: the place its records believe the receiver holds.
    fn place_of(state: &SharedState, subscription: &str) -> Option<String> {
        read_belief(state, subscription, None).unwrap().0.map(|belief| belief.place)
    }

    /// The takeover the rows share.
    struct Takeover {
        _dirs: [tempfile::TempDir; 3],
        /// The writer: it made `shop.orders` and makes every write of it.
        w: SharedState,
        /// The member that takes over.
        b: SharedState,
        receiver: Arc<KeepingReceiver>,
        /// The token the receiver held from A when B took over.
        a_token: String,
        subscription: &'static str,
    }

    /// The takeover WH-27 and WH-28 share. W makes `shop.orders` and writes document 1. A, where the subscription is
    /// registered for a keeping receiver, takes them and delivers document 1, so the receiver holds A's token. Then
    /// `then` writes on W what A never holds. B takes every entry W logged and A's own entries (the registration and
    /// A's progress record), so its next pass plans from A's token: a token B did not issue. Premises: B's belief names
    /// A's token, and B holds A's H, so N1 lets it serve.
    async fn a_takeover(subscription: &'static str, then: impl FnOnce(&SharedState)) -> Takeover {
        let dirs = [
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        ];
        let (w, a, b) = (
            crate::state::tests::a_state(&dirs[0]),
            crate::state::tests::a_state(&dirs[1]),
            crate::state::tests::a_state(&dirs[2]),
        );
        let on_w = w.engine.create_collection("shop", "orders").unwrap();
        w.engine.insert(&on_w, bson::doc! { "_id": 1i64 }).unwrap();
        let (addr, receiver) = a_keeping_receiver().await;
        let hook = bson::doc! {
            "url": format!("http://{addr}/hook"), "secret": "s", "database": "shop",
            "collection": "orders", "operations": Vec::<String>::new(), "receiverToken": true,
        };
        subscribe(&a, subscription, hook);
        a.engine.apply_batch(&logged(&w)).unwrap();
        a_keeping_pass(&a, node(0xAA), &mut Backoff::default()).await;
        let a_token = receiver.held().unwrap_or_else(|| {
            panic!(
                "premise: A delivered and the receiver holds A's token: {:?}",
                summary(&receiver.heard())
            )
        });
        assert_eq!(
            receiver.applied().iter().map(|e| e["documentKey"]["_id"].clone()).collect::<Vec<_>>(),
            vec![serde_json::json!(1)],
            "premise: the receiver applied document 1, from A"
        );

        then(&w);
        let a_origin = a.engine.origin();
        let a_own: Vec<_> =
            logged(&a).into_iter().filter(|e| e.stamp.origin() == a_origin).collect();
        b.engine.apply_batch(&logged(&w)).unwrap();
        b.engine.apply_batch(&a_own).unwrap();
        assert_eq!(
            place_of(&b, subscription).as_deref(),
            Some(a_token.as_str()),
            "premise: B's belief names A's token, so its next pass plans from a token it did not issue"
        );
        let issued = decode_token(subscription, &a_token)
            .and_then(|token| token.issued)
            .expect("premise: A's token reads");
        let witnessed = b.engine.witnessed_vector().unwrap();
        assert!(
            issued
                .h
                .as_ref()
                .unwrap_or(&issued.delivered)
                .iter()
                .all(|(origin, hlc)| witnessed.get(origin) >= hlc),
            "premise: B holds A's H, so N1 lets it serve"
        );
        Takeover { _dirs: dirs, w, b, receiver, a_token, subscription }
    }

    /// WH-27's world. On W, after document 1: `ahead` wanted inserts (documents 100 on), then an OLDER and a NEWER write
    /// of document 7 (an insert, `v` "older", then a replace, `v` "newer"): neither a delete, and none of them held by A.
    /// The window is read in stamp order and a batch takes 64 (`BATCH`), so the inserts fill B's takeover pass and the
    /// writes of document 7 are left by the cut for a later pass, which plans from B's own token. They arrived at B before
    /// its takeover: below its boundary.
    async fn a_takeover_cut_short(subscription: &'static str, ahead: i64) -> Takeover {
        a_takeover(subscription, |w| {
            let on_w = w.engine.get_collection("shop", "orders").unwrap();
            for id in 100..100 + ahead {
                w.engine.insert(&on_w, bson::doc! { "_id": id }).unwrap();
            }
            w.engine.insert(&on_w, bson::doc! { "_id": X, "v": "older" }).unwrap();
            w.engine
                .replace(&on_w, &DocId::Int64(X), bson::doc! { "_id": X, "v": "newer" }, false)
                .unwrap();
        })
        .await
    }

    /// The premise of a pass cut short, on the wire: it sent one request, which the receiver accepted, carrying wanted
    /// events and NONE of document 7 (the cut left it). Its `to`.
    fn cut_and_accepted(pass: &[Heard]) -> String {
        assert!(
            pass.len() == 1 && pass[0].status == 200 && !pass[0].events().is_empty(),
            "premise: the pass sent one request, with events, and the receiver accepted it: {:?}",
            summary(pass)
        );
        assert!(
            !pass[0].events().iter().any(|e| e["documentKey"]["_id"] == X),
            "premise: no request of the pass carries document 7: the cut left it: {:?}",
            summary(pass)
        );
        pass[0].sent_to().expect("premise: a keeping request carries `to`").to_string()
    }

    /// The `v` of each write of document 7 the receiver applied, in order.
    fn applied_of_x(receiver: &KeepingReceiver) -> Vec<String> {
        receiver
            .applied()
            .iter()
            .filter(|e| e["documentKey"]["_id"] == X)
            .map(|e| e["fullDocument"]["v"].as_str().unwrap_or_default().to_string())
            .collect()
    }

    /// The CLAIMS of WH-27's legs and of WH-28, with the witness: after the passes that follow, B writes document 2 and
    /// runs two more. The older write of document 7 was NEVER applied, and document 2 IS THE NEXT BODY APPLIED after B
    /// wrote it ("not applied" alone is true of a member that sends nothing or waits).
    async fn the_older_write_was_never_applied_and_the_next_is(
        b: &SharedState,
        receiver: &KeepingReceiver,
    ) {
        let on_b = b.engine.get_collection("shop", "orders").unwrap();
        b.engine.insert(&on_b, bson::doc! { "_id": 2i64 }).unwrap();
        let before = receiver.applied().len();
        for _ in 0..2 {
            a_keeping_pass(b, node(0xBB), &mut Backoff::default()).await;
        }
        assert!(
            !applied_of_x(receiver).iter().any(|v| v == "older"),
            "CLAIM: the older write of document 7, which arrived below the boundary, is never applied: {:?}",
            applied_of_x(receiver)
        );
        assert_eq!(
            receiver.applied().get(before).map(|e| e["documentKey"]["_id"].clone()),
            Some(serde_json::json!(2)),
            "CLAIM: the next body applied after B writes document 2 is document 2's (the witness): {:?}",
            summary(&receiver.heard())
        );
    }

    /// WH-27, leg (a) (after a whole pass, a record made after the send is there and the restart reads it). B takes over
    /// from A's token, its batch cut short (64 inserts ahead of document 7); the receiver accepts and the pass records. B
    /// is RESTARTED. Its next pass plans from B's OWN token, so it takes no boundary, and judges by the one its record
    /// holds: the older write of document 7, below it and older than the newer write B stores, is passed over. PREMISES:
    /// the cut, on the wire; the pass was recorded (B's belief names its own token). CLAIMS, WITH THE WITNESS:
    /// [`the_older_write_was_never_applied_and_the_next_is`].
    #[tokio::test]
    async fn a_takeover_cut_short_then_restarted_still_passes_the_older_write_over() {
        let world = a_takeover_cut_short("wh_n2_27a", 64).await;
        let at = world.receiver.heard().len();
        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        let to_1 = cut_and_accepted(&world.receiver.heard()[at..]);
        assert_eq!(
            place_of(&world.b, world.subscription).as_deref(),
            Some(to_1.as_str()),
            "premise: the whole pass was recorded: B's belief names its own token"
        );

        let b = restarted(world.b);
        for _ in 0..2 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }

        the_older_write_was_never_applied_and_the_next_is(&b, &world.receiver).await;
    }

    /// WH-27, leg (b): the member is STOPPED after the receiver accepts and before the pass records (the seam
    /// `Backoff::with_stop_after_accept`), then RESTARTED. B takes over from A's token, its batch cut short; the receiver
    /// accepts (it holds B's `to`, to1) and B stops with nothing recorded. Restarted, B's belief still names A's token: it
    /// plans from another member's token again, takes a fresh boundary and records it before it sends; the receiver refuses the
    /// send `412`, naming to1, and B's belief write records to1. Its next pass plans from to1, B's OWN token, and judges by the
    /// boundary its record holds: the older write of document 7 is passed over. A refused send is not a delivery. PREMISES: the
    /// stop after the accept, and the cut, on the wire; the delivery not recorded (B's belief still names A's token); the `412`
    /// naming to1, on the wire, and the belief written. CLAIMS, WITH THE WITNESS:
    /// [`the_older_write_was_never_applied_and_the_next_is`].
    #[tokio::test]
    async fn a_takeover_stopped_before_its_record_then_restarted_still_passes_the_older_write_over()
    {
        let world = a_takeover_cut_short("wh_n2_27b", 64).await;
        let stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let once = Arc::clone(&stopped);
        let mut stopping = Backoff::default()
            .with_stop_after_accept(move || !once.swap(true, std::sync::atomic::Ordering::SeqCst));
        let at = world.receiver.heard().len();
        a_keeping_pass(&world.b, node(0xBB), &mut stopping).await;
        assert!(
            stopped.load(std::sync::atomic::Ordering::SeqCst),
            "premise: the member stopped after the receiver accepted"
        );
        let to_1 = cut_and_accepted(&world.receiver.heard()[at..]);
        assert_eq!(
            world.receiver.held().as_deref(),
            Some(to_1.as_str()),
            "premise: the receiver holds to1"
        );
        assert_eq!(
            place_of(&world.b, world.subscription).as_deref(),
            Some(world.a_token.as_str()),
            "premise: the delivery was not recorded: B's belief still names A's token"
        );

        let b = restarted(world.b);
        let at = world.receiver.heard().len();
        a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        let refused = world.receiver.heard()[at..].to_vec();
        assert!(
            refused.len() == 1
                && refused[0].sent_from() == Some(world.a_token.as_str())
                && refused[0].status == 412
                && refused[0].token == to_1,
            "premise: restarted, B plans from A's token again, and the receiver refuses it `412`, naming to1: {:?}",
            summary(&refused)
        );
        assert_eq!(
            place_of(&b, world.subscription).as_deref(),
            Some(to_1.as_str()),
            "premise: the `412`'s belief write: B's belief names to1, its own token"
        );
        for _ in 0..2 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }

        the_older_write_was_never_applied_and_the_next_is(&b, &world.receiver).await;
    }

    /// WH-27, the leg of a write in between (a heartbeat, belief or coverage write between the cut batch and the next
    /// pass). The write is the BELIEF write, made on a `412`; the coverage write has a row of its own. B takes over from
    /// A's token with 128 inserts ahead of document 7, so two batches pass before it: pass 1, whole and recorded (to1);
    /// pass 2, from to1, which the receiver applies (it holds to2) and whose answer is lost on the way back (WH-20); its
    /// retry, the backoff made ready as WH-20's is, still from to1, refused `412` naming to2, B's own, and B's belief write
    /// records to2. B is RESTARTED. Its next pass plans from to2, B's OWN token, and judges by the boundary its record
    /// holds, which the belief write carried. PREMISES: each cut, on the wire (no request of pass 1 or pass 2 carries
    /// document 7); pass 1 recorded; pass 2 applied and its answer lost; the retry's `412` naming to2, and the belief
    /// written. CLAIMS, WITH THE WITNESS: [`the_older_write_was_never_applied_and_the_next_is`].
    #[tokio::test]
    async fn a_belief_written_between_the_cut_batch_and_a_restart_keeps_the_boundary() {
        let world = a_takeover_cut_short("wh_n2_27c", 128).await;
        let at = world.receiver.heard().len();
        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        let to_1 = cut_and_accepted(&world.receiver.heard()[at..]);
        assert_eq!(
            place_of(&world.b, world.subscription).as_deref(),
            Some(to_1.as_str()),
            "premise: pass 1 was recorded: B's belief names to1"
        );

        world.receiver.lose_next.store(true, std::sync::atomic::Ordering::SeqCst);
        let at = world.receiver.heard().len();
        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        let lost = world.receiver.heard()[at..].to_vec();
        assert!(
            lost.len() == 1 && lost[0].sent_from() == Some(to_1.as_str()) && !lost[0].answered,
            "premise: pass 2 planned from to1 and its answer was lost: {:?}",
            summary(&lost)
        );
        let to_2 = cut_and_accepted(&lost);
        assert_eq!(
            world.receiver.held().as_deref(),
            Some(to_2.as_str()),
            "premise: the receiver holds to2"
        );

        let at = world.receiver.heard().len();
        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        let refused = world.receiver.heard()[at..].to_vec();
        assert!(
            refused.len() == 1
                && refused[0].sent_from() == Some(to_1.as_str())
                && refused[0].status == 412
                && refused[0].token == to_2,
            "premise: the retry, from to1, is refused `412`, naming to2: {:?}",
            summary(&refused)
        );
        assert_eq!(
            place_of(&world.b, world.subscription).as_deref(),
            Some(to_2.as_str()),
            "premise: the belief write: B's belief names to2, its own token"
        );

        let b = restarted(world.b);
        for _ in 0..2 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }

        the_older_write_was_never_applied_and_the_next_is(&b, &world.receiver).await;
    }

    /// WH-28 (the one read). A member that takes over from another member's token reads the boundary (the next arrival
    /// position) and its witnessed vector in ONE read. Here an OLDER and then a NEWER write of document 7 (an insert, `v`
    /// "older", then a replace, `v` "newer": neither a delete, and neither in A's H) are brought to B at the seam BEFORE
    /// that read (`Backoff::with_before_read_hook`), on B's takeover pass alone: both arrive below the boundary and inside
    /// the witnessed vector, and the newer stands live. The older is passed over; the newer is sent. Read in two
    /// transactions, with the seam between them, both would stand above the boundary and inside the vector, and nothing
    /// would be passed over. PREMISES: the seam ran; B served (its wait ended): a request of B's was accepted with events,
    /// on the wire. CLAIMS, WITH THE WITNESS: [`the_older_write_was_never_applied_and_the_next_is`]. The planted bug, the
    /// boundary read in an earlier transaction, moves the seam to between the two reads.
    #[tokio::test]
    async fn the_writes_brought_before_the_one_read_of_a_takeover_send_nothing_older() {
        let world = a_takeover("wh_n2_28", |_| {}).await;
        let on_w = world.w.engine.get_collection("shop", "orders").unwrap();
        world.w.engine.insert(&on_w, bson::doc! { "_id": X, "v": "older" }).unwrap();
        world
            .w
            .engine
            .replace(&on_w, &DocId::Int64(X), bson::doc! { "_id": X, "v": "newer" }, false)
            .unwrap();
        let pair: Vec<_> =
            logged(&world.w).into_iter().filter(|e| e.doc_id == Some(DocId::Int64(X))).collect();
        assert!(
            pair.len() == 2 && pair.iter().all(|e| e.kind != OpKind::Delete),
            "premise: an older and a newer write of document 7, neither a delete"
        );

        let seamed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (engine, brought, once) = (Arc::clone(&world.b.engine), pair, Arc::clone(&seamed));
        let mut takeover = Backoff::default().with_before_read_hook(move || {
            if !once.swap(true, std::sync::atomic::Ordering::SeqCst) {
                engine.apply_batch(&brought).unwrap();
            }
        });
        let at = world.receiver.heard().len();
        a_keeping_pass(&world.b, node(0xBB), &mut takeover).await;
        assert!(
            seamed.load(std::sync::atomic::Ordering::SeqCst),
            "premise: the seam ran, on B's takeover pass"
        );
        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        let after = world.receiver.heard()[at..].to_vec();
        assert!(
            after.iter().any(|h| h.status == 200 && !h.events().is_empty()),
            "premise: B served (its wait ended): a request of B's was accepted with events: {:?}",
            summary(&after)
        );

        the_older_write_was_never_applied_and_the_next_is(&world.b, &world.receiver).await;
    }

    // --- A drop told in order (WH-34, WH-52 (d)) -------------------------------------------------------------------------
    //
    // A drop's `invalidate`: `reason` `CollectionDropped`, `clusterTime` T (the drop's own `Hlc`, written as `Hlc`'s
    // `Display`, `{wall}.{counter}`), and the `invalidate` id, `invalidate-<collection id, 16 hex>-<T>-<point>`,
    // `<point>` the first 16 hex of the SHA-256 of the `from` token as it was sent in the body (a keeping receiver).
    // Labels: a `premise:` asserts only what the test itself set up (its own steps, hold (a), `state_held`, a seam's
    // own state); every assert on what the product answers, sends or stores is a `CLAIM`.

    /// The events `receiver` applied from the `at`-th on, by what each is: `"inv"` for an `invalidate`, else its
    /// document's `_id` as text. "Before the `invalidate`" is then one comparison of two indexes.
    fn applied_order_from(receiver: &KeepingReceiver, at: usize) -> Vec<String> {
        receiver
            .applied()
            .get(at..)
            .unwrap_or_default()
            .iter()
            .map(|e| {
                if e["operationType"] == "invalidate" {
                    "inv".to_string()
                } else {
                    e["documentKey"]["_id"].to_string()
                }
            })
            .collect()
    }

    /// The id of a drop's `invalidate`: `invalidate-<collection id, 16 hex>-<T>-<point>`, T written as the HLC
    /// (`{wall}.{counter}`), `<point>` the first 16 hex characters of the SHA-256 of the `from` token as it was sent in
    /// the body ([`token_digest`]).
    fn a_drops_event_id(collection: kimmy_core::CollectionId, t: Hlc, from: &str) -> String {
        format!("invalidate-{:016x}-{t}-{}", collection.0, token_digest(from))
    }

    /// The witness rule for the drop of `shop.orders`, on the first accepted request that carried an `invalidate`: its
    /// `reason` (`CollectionDropped`), its `clusterTime` (T, in the id's own text) and its `eventId` (`<point>` from that
    /// request's `from` as sent). Each is a CLAIM: it reads what was sent.
    fn assert_the_drops_invalidate(receiver: &KeepingReceiver, t: Hlc, leg: &str) {
        let heard = receiver.heard();
        let Some(request) = heard.iter().find(|h| {
            h.status == 200 && h.events().iter().any(|e| e["operationType"] == "invalidate")
        }) else {
            panic!(
                "CLAIM ({leg}): an accepted request carried the `invalidate`: {:?}",
                summary(&heard)
            );
        };
        let event = request
            .events()
            .into_iter()
            .find(|e| e["operationType"] == "invalidate")
            .unwrap_or_default();
        let from = request.sent_from().unwrap_or_default();
        assert_eq!(
            event["reason"], "CollectionDropped",
            "CLAIM ({leg}): the `invalidate`'s reason is `CollectionDropped`: {event}"
        );
        assert_eq!(
            event["clusterTime"].as_str(),
            Some(t.to_string().as_str()),
            "CLAIM ({leg}): the `invalidate`'s `clusterTime` is T, the drop's `Hlc`, the id's own text: {event}"
        );
        assert_eq!(
            event["eventId"].as_str(),
            Some(a_drops_event_id(orders_id(), t, from).as_str()),
            "CLAIM ({leg}): the `invalidate` carries the `invalidate` id, `<point>` from the `from` sent ({from:?}): {event}"
        );
    }

    /// T as the test reads it: the drop's own stamp, as the drop's record of `shop.orders` on `state` carries it (the
    /// stored record is the product's: a CLAIM, a setup read).
    fn t_of_the_drop(state: &SharedState) -> Hlc {
        state
            .engine
            .collection_dropped_at(orders_id())
            .unwrap()
            .expect("CLAIM (setup read): the drop's record of `shop.orders` stands")
            .hlc
    }

    /// WH-34: T and the window, a keeping receiver. S makes `shop.orders`, writes document 1 and delivers it, so the
    /// receiver holds S's token. S then writes u (document 3), wanted: the subscription is BEHIND when the pass starts, by
    /// construction (u is written after the last accepted delivery), with no assert. On that pass the seam just AFTER the
    /// window read (`Backoff::with_after_window_hook`, run once) applies e (document 5), an entry of the life, and then
    /// the drop of `shop.orders`, and finishes its purge, so the removal is complete. The window holds u and neither of
    /// those, by construction (both are made at the seam, after the window was read to the log's end). Three more passes
    /// follow. PREMISE: the seam ran (its own flag). RED CLAIM: over that pass and the ones after it the receiver applies
    /// u, then e, then the `invalidate`; then that `invalidate`'s `reason`, `clusterTime` T and id, T the drop's own
    /// stamp. The planted bug moves T's read past the seam: that pass then reads T, and the `invalidate` goes before e.
    #[tokio::test]
    async fn a_change_and_a_drop_applied_just_after_the_window_read_send_u_then_e_then_the_invalidate()
     {
        let subscription = "wh_3_34";
        let dir = tempfile::tempdir().unwrap();
        let s = crate::state::tests::a_state(&dir);
        s.engine.create_collection("shop", "orders").unwrap();
        write_of(&s, 1, "first");
        let (addr, receiver) = a_keeping_receiver().await;
        subscribe(&s, subscription, hook_for(addr, true));
        a_keeping_pass(&s, node(0x34), &mut Backoff::default()).await;
        assert!(
            receiver.held().is_some(),
            "CLAIM (setup read): the first delivery was accepted, and the receiver holds S's token: {:?}",
            summary(&receiver.heard())
        );
        a_moment();
        write_of(&s, U, "u");
        let at = receiver.applied().len();

        let seamed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (engine, once) = (Arc::clone(&s.engine), Arc::clone(&seamed));
        let mut seam = Backoff::default().with_after_window_hook(move || {
            once.store(true, std::sync::atomic::Ordering::SeqCst);
            let on = engine.get_collection("shop", "orders").unwrap();
            engine.insert(&on, bson::doc! { "_id": E, "v": "e" }).unwrap();
            engine.drop_collection("shop", "orders").unwrap();
            engine.finish_purges_now().unwrap();
        });
        a_keeping_pass(&s, node(0x34), &mut seam).await;
        assert!(
            seamed.load(std::sync::atomic::Ordering::SeqCst),
            "premise: the seam ran, just after the pass's window read"
        );
        for _ in 0..3 {
            a_keeping_pass(&s, node(0x34), &mut Backoff::default()).await;
        }

        let (u, e) = (serde_json::json!(U).to_string(), serde_json::json!(E).to_string());
        assert_eq!(
            applied_order_from(&receiver, at),
            vec![u, e, "inv".to_string()],
            "CLAIM (u, e, then the invalidate): the receiver applies u, then e, then ONE `invalidate`, and nothing else: \
             {:?}",
            summary(&receiver.heard())
        );
        let t = t_of_the_drop(&s);
        assert_the_drops_invalidate(&receiver, t, "the invalidate");
    }

    /// WH-34b (it catches T read after the window): T and the window, with NOTHING wanted in the window, a keeping
    /// receiver. S makes `shop.orders` and `shop.other`, writes document 1 of `shop.orders` and delivers it, so the
    /// receiver holds S's token. S then writes x, an insert into `shop.other`, which the subscription does not take:
    /// the subscription is BEHIND when the pass starts, by construction (x is written after the last accepted
    /// delivery), with no assert, and the pass's batch is empty. On that pass the seam just AFTER the window read
    /// (`Backoff::with_after_window_hook`, run once) applies e (document 5), an entry of the life, and then the drop
    /// of `shop.orders` (no re-creation), and finishes its purge, so the removal is complete. The window holds x and
    /// neither of those, by construction (both are made at the seam, after the window was read to the log's end).
    /// Three more passes follow. PREMISE: the seam ran (its own flag). RED CLAIM: over that pass and the ones after it
    /// the receiver applies e, then the `invalidate`, and nothing else; then that `invalidate`'s `reason`,
    /// `clusterTime` T and id, T the drop's own stamp. CLAIM (setup read): the first delivery was accepted.
    ///
    /// **The plant it separates** reads T past the seam. That pass then holds T complete, its batch is empty,
    /// nothing at or below T is held, and the window reached the log's end: the `invalidate` goes in that very
    /// pass, before e, and e, at or below the `told` T, is never sent. WH-34's world cannot show it: there u,
    /// wanted, is that pass's batch, so the `invalidate` waits for it under the plant too, and u, e, then the
    /// `invalidate` holds in both builds. At 0f94b262 no `invalidate` tells a drop with no row (as in WH-3n): e is
    /// applied alone, and the CLAIM fails.
    #[tokio::test]
    async fn a_change_and_a_drop_applied_just_after_a_window_read_with_nothing_wanted_send_e_then_the_invalidate()
     {
        let subscription = "wh_3_34b";
        let dir = tempfile::tempdir().unwrap();
        let s = crate::state::tests::a_state(&dir);
        s.engine.create_collection("shop", "orders").unwrap();
        let elsewhere = s.engine.create_collection("shop", "other").unwrap();
        write_of(&s, 1, "first");
        let (addr, receiver) = a_keeping_receiver().await;
        subscribe(&s, subscription, hook_for(addr, true));
        a_keeping_pass(&s, node(0x34), &mut Backoff::default()).await;
        assert!(
            receiver.held().is_some(),
            "CLAIM (setup read): the first delivery was accepted, and the receiver holds S's token: {:?}",
            summary(&receiver.heard())
        );
        a_moment();
        // x: an insert into `shop.other`, which this subscription does not take.
        s.engine.insert(&elsewhere, bson::doc! { "_id": 11i64, "v": "x" }).unwrap();
        let at = receiver.applied().len();

        let seamed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (engine, once) = (Arc::clone(&s.engine), Arc::clone(&seamed));
        let mut seam = Backoff::default().with_after_window_hook(move || {
            once.store(true, std::sync::atomic::Ordering::SeqCst);
            let on = engine.get_collection("shop", "orders").unwrap();
            engine.insert(&on, bson::doc! { "_id": E, "v": "e" }).unwrap();
            engine.drop_collection("shop", "orders").unwrap();
            engine.finish_purges_now().unwrap();
        });
        a_keeping_pass(&s, node(0x34), &mut seam).await;
        assert!(
            seamed.load(std::sync::atomic::Ordering::SeqCst),
            "premise: the seam ran, just after the pass's window read"
        );
        for _ in 0..3 {
            a_keeping_pass(&s, node(0x34), &mut Backoff::default()).await;
        }

        let e = serde_json::json!(E).to_string();
        assert_eq!(
            applied_order_from(&receiver, at),
            vec![e, "inv".to_string()],
            "CLAIM (e, then the invalidate): the receiver applies e, then ONE `invalidate`, and nothing else: {:?}",
            summary(&receiver.heard())
        );
        let t = t_of_the_drop(&s);
        assert_the_drops_invalidate(&receiver, t, "WH-34b, the invalidate");
    }

    fn root() -> crate::state::Auth {
        crate::state::Auth(kimmy_auth::Principal::superuser("root"))
    }

    fn vectors_of(field: &str) -> kimmy_core::VectorConfig {
        kimmy_core::VectorConfig {
            fields: vec![field.into()],
            provider: kimmy_core::ProviderConfig::Byo {},
            dim: 2,
            metric: Default::default(),
            document_prefix: None,
            query_prefix: None,
            chunk: Default::default(),
        }
    }

    /// A cursor refreshed after a drop is refused as one of an absent collection: carried past the drop, its client would
    /// never be told of it. After a change that leaves the collection standing, it is refreshed.
    #[tokio::test]
    async fn a_cursor_is_not_carried_past_a_drop() {
        use crate::durable_cursors::{PutCursorRequest, get, put};
        let dir = tempfile::tempdir().unwrap();
        let s = crate::state::tests::a_state(&dir);
        let orders = s.engine.create_collection("shop", "orders").unwrap();
        let mut stream = s
            .engine
            .watch(
                kimmy_storage::WatchScope::Database("shop".into()),
                kimmy_storage::WatchOptions::default(),
            )
            .unwrap();
        write_of(&s, 1, "first");
        let event = stream.next(&s.engine).await.unwrap();
        let kimmy_storage::ChangeEvent::Change { token, .. } = event else { panic!("{event:?}") };
        let ask = |resume_token, refresh| PutCursorRequest { resume_token, refresh, reset: false };
        put(&s, &root(), "shop", "orders", "c", &ask(Some(token.encode()), false)).unwrap();
        s.engine.configure_vectors("shop", "orders", vectors_of("v")).unwrap();
        let answer = put(&s, &root(), "shop", "orders", "c", &ask(None, true)).unwrap();
        assert_eq!(answer["refreshed"], true, "{answer}");

        s.engine.drop_collection("shop", "orders").unwrap();
        let refused = put(&s, &root(), "shop", "orders", "c", &ask(None, true)).unwrap_err();
        assert_eq!(refused.code, crate::error::ErrorCode::NotFound, "{}", refused.message);
        s.engine.purge_dropped_collection(orders.id).unwrap();
        s.engine.create_collection("shop", "orders").unwrap();
        let later = get(&s, &root(), "shop", "orders", "c").unwrap();
        assert_eq!(later["invalidated"], true, "CLAIM: its client is told of the drop: {later}");
    }

    // --- The cap, V1 and V1-W ---------------------------------------------------------------------------------------------
    //
    // The cap is the witnessed vector of the pass's one read. V1: a keeping subscription plans from its token's vector
    // lowered, origin by origin, to the cap, and `to` takes its cap only from that lowering. V1-W: a member raises its place
    // by another member's record, lowered to the cap, only if it has no record of its own for the subscription, or that
    // record covers the stamp of its own. ONE predicate for the backlog count and the batch. Every RED row fails at its
    // named CLAIM on efbbf62b; every pin and guard passes there.

    /// Document 5: e, the change of origin o that the member under test lacks.
    const E: i64 = 5;
    /// Document 3: u, a wanted change of another origin than e's that the member under test sends while it lacks e.
    const U: i64 = 3;
    /// Document 7 of the held worlds: e is its insert and f (or h) its later replace, both of origin o.
    const HELD: i64 = 7;
    /// Document 9: w, the witness: a wanted write made after the row's world, which must be the next body.
    const W: i64 = 9;

    fn a_moment() {
        std::thread::sleep(Duration::from_millis(5));
    }

    fn orders_id() -> kimmy_core::CollectionId {
        kimmy_core::ids::CollectionId::derive("shop", "orders")
    }

    /// Every entry `state` has logged under its own origin.
    fn own_logged(state: &SharedState) -> Vec<OplogEntry> {
        let origin = state.engine.origin();
        logged(state).into_iter().filter(|e| e.stamp.origin() == origin).collect()
    }

    /// The collections' creations `maker` logged.
    fn creations(maker: &SharedState) -> Vec<OplogEntry> {
        logged(maker).into_iter().filter(|e| e.kind == OpKind::CreateCollection).collect()
    }

    /// The newest entry `state` logged for document `id` of `shop.orders`.
    fn newest_of(state: &SharedState, id: i64) -> OplogEntry {
        logged(state)
            .into_iter()
            .rfind(|e| e.collection == orders_id() && e.doc_id == Some(DocId::Int64(id)))
            .expect("premise: the write is logged")
    }

    /// `state`'s write of document `id` of `shop.orders`, with `v`: its entry.
    fn write_of(state: &SharedState, id: i64, v: &str) -> OplogEntry {
        let on = state.engine.get_collection("shop", "orders").unwrap();
        state.engine.insert(&on, bson::doc! { "_id": id, "v": v }).unwrap();
        newest_of(state, id)
    }

    /// Whether `state` holds document `id` of `shop.orders` as `v`.
    fn holds_as(state: &SharedState, id: i64, v: &str) -> bool {
        state
            .engine
            .get_collection("shop", "orders")
            .ok()
            .and_then(|meta| state.engine.get(&meta, &DocId::Int64(id)).unwrap())
            .is_some_and(|d| d.get_str("v").is_ok_and(|held| held == v))
    }

    /// Whether `events` carry the event of `entry` (its `eventId`: the entry's stamp).
    fn carries(events: &[serde_json::Value], entry: &OplogEntry) -> bool {
        let id = event_id(entry);
        events.iter().any(|e| e["eventId"] == id.as_str())
    }

    /// The subscription document of a webhook on `shop.orders` for `addr`; `keeping`: `receiverToken: true`.
    fn hook_for(addr: std::net::SocketAddr, keeping: bool) -> bson::Document {
        bson::doc! {
            "url": format!("http://{addr}/hook"), "secret": "s", "database": "shop",
            "collection": "orders", "operations": Vec::<String>::new(), "receiverToken": keeping,
        }
    }

    /// Register `id` on `state` as the registry registers a subscription (webhooks.rs :242–245): with its SEED, this
    /// member's version vector recorded as delivered, read under the writer and written in the same commit.
    fn register_seeded(state: &SharedState, id: &str, record: bson::Document) {
        let meta =
            state.engine.create_system_collection(WEBHOOKS_DB, WEBHOOKS_COLLECTION).unwrap_or_else(
                |_| state.engine.get_collection(WEBHOOKS_DB, WEBHOOKS_COLLECTION).unwrap(),
            );
        let progress = progress_collection(state).unwrap();
        let mut document = bson::doc! { "_id": id };
        document.extend(record);
        state
            .engine
            .write_batch(kimmy_storage::WriterHolder::Write, |scope| {
                let now = state.engine.version_vector()?;
                let (seed_id, seed) = progress_record(state, id, &now);
                let (registered_id, registered) = registered_record(id, &now);
                scope.insert(&meta, document)?;
                scope.replace(&progress, &seed_id, seed, true)?;
                scope.replace(&progress, &registered_id, registered, true)?;
                Ok(())
            })
            .unwrap();
    }

    /// Every member's progress record of `subscription`, as `state` holds them: each record's id and its `delivered`.
    fn records_of(state: &SharedState, subscription: &str) -> Vec<(String, VersionVector)> {
        let Ok(meta) = state.engine.get_collection(WEBHOOKS_DB, PROGRESS_COLLECTION) else {
            return Vec::new();
        };
        let prefix = format!("{subscription}:");
        let mut out = Vec::new();
        state
            .engine
            .for_each_doc(&meta, kimmy_storage::WalkScope::Background, |_id, document| {
                if let Ok(id) = document.get_str("_id")
                    && id.starts_with(&prefix)
                    && let Ok(delivered) = document.get_document("delivered")
                {
                    let mut vector = VersionVector::new();
                    read_delivered(subscription, id, delivered, &mut vector);
                    out.push((id.to_string(), vector));
                }
                Ok(true)
            })
            .unwrap();
        out
    }

    /// `member`'s own progress record of `subscription`, as `state` holds it. `None`: there is none.
    fn record_of(
        state: &SharedState,
        subscription: &str,
        member: &SharedState,
    ) -> Option<VersionVector> {
        let id = format!("{subscription}:{}", member.engine.node_id());
        records_of(state, subscription).into_iter().find(|(record, _)| *record == id).map(|r| r.1)
    }

    /// Whether `state` holds the registration of `subscription`.
    fn holds_registration(state: &SharedState, subscription: &str) -> bool {
        state.engine.get_collection(WEBHOOKS_DB, WEBHOOKS_COLLECTION).is_ok_and(|meta| {
            state.engine.get(&meta, &DocId::String(subscription.to_string())).unwrap().is_some()
        })
    }

    /// The stamp of `state`'s OWN progress record of `subscription`, as V1-W reads it: the stored document's, with
    /// `document_stamp` (docs.rs :658) at the id `{subscription}:{node}`.
    fn own_record_stamp(state: &SharedState, subscription: &str) -> Option<Stamp> {
        let meta = state.engine.get_collection(WEBHOOKS_DB, PROGRESS_COLLECTION).ok()?;
        let id = format!("{subscription}:{}", state.engine.node_id());
        state.engine.document_stamp(&meta, &DocId::String(id)).unwrap()
    }

    /// The delivered vector of the token `receiver` holds, decoded. `None`: it holds none.
    fn held_vector(receiver: &KeepingReceiver, subscription: &str) -> Option<VersionVector> {
        receiver
            .held()
            .and_then(|t| decode_token(subscription, &t))
            .and_then(|t| t.issued)
            .map(|i| i.delivered)
    }

    /// One pass of `state` as `me`, with `backoff`, under `limits`.
    async fn a_pass_under(
        state: &SharedState,
        me: NodeId,
        backoff: &mut Backoff,
        limits: Limits,
    ) -> DispatchOutcome {
        let policy = EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]);
        let client = client(&policy).unwrap();
        dispatch_once(state, &client, &policy, me, &BTreeSet::new(), backoff, limits).await
    }

    /// Limits under which every pass of a subscription with nothing wanted RECORDS its position (the heartbeat at 0).
    fn every_pass_records() -> Limits {
        Limits { progress_heartbeat: Duration::ZERO, ..Limits::default() }
    }

    /// `to` takes collection `id` whole from `from` by a one-collection page (`SnapshotProgress::of_collection`): what
    /// the pages carry is applied as STATE, under `Hold`, and a scoped snapshot grants nothing.
    fn by_pages(to: &SharedState, from: &SharedState, id: kimmy_core::CollectionId) {
        let mut progress = kimmy_storage::SnapshotProgress::of_collection(id);
        let mut pages = 0;
        while !progress.is_complete() {
            let page =
                from.engine.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
            // 8: a collection of a document or two
            kimmy_storage::test_pull::counted(
                &mut pages,
                8,
                to.engine
                    .apply_snapshot_page(from.engine.node_id(), &mut progress, &page)
                    .expect("premise: the page is taken"),
            );
        }
    }

    /// `into` pulls everything `from` holds, as a window served from the start, in position.
    fn a_pull(into: &SharedState, from: &SharedState) {
        let window = from
            .engine
            .entries_for_peer(Hlc::ZERO, 100_000, kimmy_storage::WalkScope::Background)
            .unwrap();
        into.engine
            .apply_peer_batch(
                &from.engine.witnessed_vector().unwrap(),
                &window.entries,
                window.scanned_to,
                window.exhausted,
            )
            .unwrap();
    }

    /// A receiver with NO token: it answers every delivery 200 and keeps each body, in order.
    #[derive(Default)]
    struct TellingReceiver {
        bodies: parking_lot::Mutex<Vec<serde_json::Value>>,
    }

    impl TellingReceiver {
        fn bodies(&self) -> Vec<serde_json::Value> {
            self.bodies.lock().clone()
        }
        /// The events of every body from the `at`-th on.
        fn told_from(&self, at: usize) -> Vec<serde_json::Value> {
            self.bodies()
                .get(at..)
                .unwrap_or_default()
                .iter()
                .flat_map(|b| b["events"].as_array().cloned().unwrap_or_default())
                .collect()
        }
        /// The document ids of each body from the `at`-th on (a premise's message).
        fn ids_from(&self, at: usize) -> Vec<Vec<serde_json::Value>> {
            self.bodies()
                .get(at..)
                .unwrap_or_default()
                .iter()
                .map(|b| {
                    b["events"]
                        .as_array()
                        .cloned()
                        .unwrap_or_default()
                        .iter()
                        .map(|e| e["documentKey"]["_id"].clone())
                        .collect()
                })
                .collect()
        }
    }

    /// Serve a [`TellingReceiver`] on a real socket, for the life of the test.
    async fn a_telling_receiver() -> (std::net::SocketAddr, Arc<TellingReceiver>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let receiver = Arc::new(TellingReceiver::default());
        let serving = Arc::clone(&receiver);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let receiver = Arc::clone(&serving);
                tokio::spawn(async move {
                    let mut raw = Vec::new();
                    let mut buf = [0u8; 8192];
                    let body = loop {
                        let Ok(n) = stream.read(&mut buf).await else { return };
                        if n == 0 {
                            return;
                        }
                        raw.extend_from_slice(&buf[..n]);
                        let text = String::from_utf8_lossy(&raw).into_owned();
                        if let Some((head, body)) = text.split_once("\r\n\r\n") {
                            let len: usize = head
                                .lines()
                                .find_map(|l| {
                                    l.to_lowercase()
                                        .strip_prefix("content-length:")
                                        .and_then(|v| v.trim().parse().ok())
                                })
                                .unwrap_or(0);
                            if body.len() >= len {
                                break body.to_string();
                            }
                        }
                    };
                    let parsed: serde_json::Value =
                        serde_json::from_str(&body).unwrap_or(serde_json::Value::Null);
                    receiver.bodies.lock().push(parsed);
                    let _ = stream
                        .write_all(
                            b"HTTP/1.1 200 X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                });
            }
        });
        (addr, receiver)
    }

    // -- WH-46 and WH-47 (a), (b): a keeping receiver, a takeover by a member that lacks a covered change -------------

    /// The world WH-46 (a), (b) and (c) and WH-47 (a) and (b) share (WH-46, its route hand-driven). W makes `shop.orders`
    /// under `policy` and writes e (document 5), of origin o. A takes them, so A holds e BEFORE the KEEPING subscription
    /// is registered there, and the registration's seed covers e. A writes document 1 and delivers it from nothing, so the
    /// receiver holds A's token: its delivered vector covers e (the seed), and its H does not name e. B takes the
    /// collection's creation and A's own entries (the registration, the seed, document 1 and A's record), and not e.
    /// PREMISES: A's token covers e and its H does not name e; B's belief names A's token; B's witnessed vector lacks e; B
    /// holds H, so N1 lets it serve.
    struct Lacking {
        _dirs: [tempfile::TempDir; 3],
        /// The writer of e.
        w: SharedState,
        /// The member that delivered first, and holds e.
        a: SharedState,
        /// The member that takes over, lacking e.
        b: SharedState,
        receiver: Arc<KeepingReceiver>,
        e: OplogEntry,
        subscription: &'static str,
    }

    async fn a_takeover_lacking_e(
        subscription: &'static str,
        policy: kimmy_core::MergePolicy,
    ) -> Lacking {
        let dirs = [
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        ];
        let (w, a, b) = (
            crate::state::tests::a_state(&dirs[0]),
            crate::state::tests::a_state(&dirs[1]),
            crate::state::tests::a_state(&dirs[2]),
        );
        w.engine.create_collection_with_policy("shop", "orders", policy, None).unwrap();
        let e = write_of(&w, E, "e");
        a.engine.apply_batch(&logged(&w)).unwrap();
        let (addr, receiver) = a_keeping_receiver().await;
        register_seeded(&a, subscription, hook_for(addr, true));
        a_moment();
        write_of(&a, 1, "a");
        a_keeping_pass(&a, node(0xAA), &mut Backoff::default()).await;
        let a_token = receiver.held().unwrap_or_else(|| {
            panic!(
                "premise: A delivered and the receiver holds A's token: {:?}",
                summary(&receiver.heard())
            )
        });
        assert_eq!(
            receiver.applied().iter().map(|e| e["documentKey"]["_id"].clone()).collect::<Vec<_>>(),
            vec![serde_json::json!(1)],
            "premise: the receiver applied document 1, from A"
        );
        let issued = decode_token(subscription, &a_token)
            .and_then(|token| token.issued)
            .expect("premise: A's token reads");
        let h = issued.h.clone().expect("premise: A's token carries H");
        assert!(
            issued.delivered.get(e.stamp.origin()) >= e.stamp.hlc
                && h.get(e.stamp.origin()) < e.stamp.hlc,
            "premise: A's token covers e and its H does not name e: delivered {:?}, H {:?}, e {:?}",
            issued.delivered,
            h,
            e.stamp
        );

        b.engine.apply_batch(&creations(&w)).unwrap();
        b.engine.apply_batch(&own_logged(&a)).unwrap();
        assert!(
            holds_registration(&b, subscription) && record_of(&b, subscription, &a).is_some(),
            "premise: B holds the registration and A's record"
        );
        assert_eq!(
            place_of(&b, subscription).as_deref(),
            Some(a_token.as_str()),
            "premise: B's belief names A's token"
        );
        let witnessed = b.engine.witnessed_vector().unwrap();
        assert!(
            witnessed.get(e.stamp.origin()) < e.stamp.hlc && !holds_as(&b, E, "e"),
            "premise: B's witnessed vector lacks e"
        );
        assert!(
            h.iter().all(|(origin, hlc)| witnessed.get(origin) >= hlc),
            "premise: B holds A's H, so N1 lets it serve"
        );
        Lacking { _dirs: dirs, w, a, b, receiver, e, subscription }
    }

    /// The step the keeping rows' worlds share: B writes u (document 3), of B's origin, another than e's, under its cap
    /// and the live write of its document (so a boundary does not pass it over). A PREMISE, asserted before u is sent:
    /// u's stamp is above the receiver's token and above every member's record, at u's origin. Then B passes, with
    /// `backoff`. Answers u's entry and the requests of that pass.
    async fn b_sends_u(
        b: &SharedState,
        receiver: &KeepingReceiver,
        subscription: &str,
        backoff: &mut Backoff,
    ) -> (OplogEntry, Vec<Heard>) {
        let u = write_of(b, U, "u");
        let token = held_vector(receiver, subscription).unwrap_or_default();
        let records = records_of(b, subscription);
        assert!(
            token.get(u.stamp.origin()) < u.stamp.hlc
                && records.iter().all(|(_, record)| record.get(u.stamp.origin()) < u.stamp.hlc),
            "premise: u's stamp is above the receiver's token and every member's record at u's origin: token \
             {token:?}, records {records:?}, u {:?}",
            u.stamp
        );
        let at = receiver.heard().len();
        a_keeping_pass(b, node(0xBB), backoff).await;
        (u, receiver.heard()[at..].to_vec())
    }

    /// Whether the request that carried u was accepted, its answer heard.
    fn u_accepted(pass: &[Heard], u: &OplogEntry) -> bool {
        pass.iter().any(|h| h.status == 200 && h.answered && carries(&h.events(), u))
    }

    /// WH-46's FIRST CLAIM, in (a), (b), (c) and (s): u is accepted, and the receiver holds a token B issued (its
    /// `issued.by` is B's origin).
    fn the_first_claim(
        b: &SharedState,
        receiver: &KeepingReceiver,
        subscription: &str,
        u: &OplogEntry,
        pass: &[Heard],
    ) {
        let by = receiver
            .held()
            .and_then(|t| decode_token(subscription, &t))
            .and_then(|t| t.issued)
            .map(|issued| issued.by);
        assert!(
            u_accepted(pass, u) && by == Some(b.engine.origin()),
            "CLAIM: u is accepted, and the receiver holds a token B issued: {:?}",
            summary(pass)
        );
    }

    /// e reaches B, by a pull of every entry W logged. PREMISE, asserted as it arrives: e wins on B (B holds document 5
    /// as e wrote it).
    fn e_reaches(b: &SharedState, w: &SharedState) {
        b.engine.apply_batch(&logged(w)).unwrap();
        assert!(holds_as(b, E, "e"), "premise: e wins on B as it arrives");
    }

    /// WH-46's CLAIM: when e reaches B, IT IS DELIVERED: within B's next two passes, the receiver applies e.
    async fn e_is_delivered(b: &SharedState, receiver: &KeepingReceiver, e: &OplogEntry) {
        let at = receiver.heard().len();
        for _ in 0..2 {
            a_keeping_pass(b, node(0xBB), &mut Backoff::default()).await;
        }
        assert!(
            carries(&receiver.applied(), e),
            "CLAIM: when e reaches B, it is delivered: {:?}",
            summary(&receiver.heard()[at..])
        );
    }

    /// WH-46 (a), the `document` leg. B takes over from A's token, which covers e, lacking e. B delivers u, accepted,
    /// before e reaches it. On efbbf62b u was planned from the token's vector unlowered, so the `to` the receiver holds
    /// covers e. PREMISES: [`a_takeover_lacking_e`]'s, the one in [`b_sends_u`], and e wins on B as it arrives. FIRST
    /// CLAIM: u is accepted, and the receiver holds a token B issued. CLAIM: when e reaches B, IT IS DELIVERED.
    #[tokio::test]
    async fn a_takeover_lacking_a_change_its_token_covers_delivers_it_when_it_arrives_document() {
        let world = a_takeover_lacking_e("wh_1c_46a", kimmy_core::MergePolicy::Document).await;
        let (u, pass) =
            b_sends_u(&world.b, &world.receiver, world.subscription, &mut Backoff::default()).await;
        the_first_claim(&world.b, &world.receiver, world.subscription, &u, &pass);
        e_reaches(&world.b, &world.w);
        e_is_delivered(&world.b, &world.receiver, &world.e).await;
    }

    /// WH-46 (b), the `field` leg: (a)'s world and claims in a `field` collection.
    #[tokio::test]
    async fn a_takeover_lacking_a_change_its_token_covers_delivers_it_when_it_arrives_field() {
        let world = a_takeover_lacking_e("wh_1c_46b", kimmy_core::MergePolicy::Field).await;
        let (u, pass) =
            b_sends_u(&world.b, &world.receiver, world.subscription, &mut Backoff::default()).await;
        the_first_claim(&world.b, &world.receiver, world.subscription, &u, &pass);
        e_reaches(&world.b, &world.w);
        e_is_delivered(&world.b, &world.receiver, &world.e).await;
    }

    /// WH-46 (c), the one read. (a)'s world; e arrives at the seam just after B's one read
    /// (`Backoff::with_after_read_hook`), on B's takeover pass, which is the pass that sends u (the SEAM pass). The cap is
    /// the vector that read witnessed, which lacks e. PREMISES: (a)'s; the seam ran; e won on B as it arrived. FIRST
    /// CLAIM: u is accepted, and the receiver holds a token B issued. CLAIM: e, which reached B in that pass, IS
    /// DELIVERED. The planted bug takes the cap from a witnessed vector read after the one read.
    #[tokio::test]
    async fn a_change_that_arrives_just_after_the_one_read_of_a_takeover_is_delivered() {
        let world = a_takeover_lacking_e("wh_1c_46c", kimmy_core::MergePolicy::Document).await;
        let seamed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (engine, brought, once) =
            (Arc::clone(&world.b.engine), vec![world.e.clone()], Arc::clone(&seamed));
        let mut seam = Backoff::default().with_after_read_hook(move || {
            if !once.swap(true, std::sync::atomic::Ordering::SeqCst) {
                engine.apply_batch(&brought).unwrap();
            }
        });
        let (u, pass) = b_sends_u(&world.b, &world.receiver, world.subscription, &mut seam).await;
        assert!(
            seamed.load(std::sync::atomic::Ordering::SeqCst),
            "premise: the seam ran, on B's takeover pass"
        );
        assert!(holds_as(&world.b, E, "e"), "premise: e won on B as it arrived, at the seam");
        the_first_claim(&world.b, &world.receiver, world.subscription, &u, &pass);
        e_is_delivered(&world.b, &world.receiver, &world.e).await;
    }

    /// WH-46 (s), the seed of the first delivery. W writes e; A takes it, and the KEEPING subscription is registered on A
    /// after, so A's seed covers e. NO delivery is made before B's first. B takes the collection's creation and A's own
    /// entries (the registration and A's seed), and not e. PREMISES: B's witnessed vector lacks e; B's records include A's
    /// seed, which covers e; B has no own record; B's records name no belief or place; the receiver holds no token; the
    /// one in [`b_sends_u`]. B's FIRST delivery is u, accepted, before e reaches B by a pull. FIRST CLAIM: u is accepted,
    /// and the receiver holds a token B issued. CLAIM: when e reaches B, IT IS DELIVERED.
    #[tokio::test]
    async fn a_first_delivery_from_a_seed_that_covers_a_change_it_lacks_delivers_it_when_it_arrives()
     {
        let subscription = "wh_1c_46s";
        let dirs = [
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        ];
        let (w, a, b) = (
            crate::state::tests::a_state(&dirs[0]),
            crate::state::tests::a_state(&dirs[1]),
            crate::state::tests::a_state(&dirs[2]),
        );
        w.engine.create_collection("shop", "orders").unwrap();
        let e = write_of(&w, E, "e");
        a.engine.apply_batch(&logged(&w)).unwrap();
        let (addr, receiver) = a_keeping_receiver().await;
        register_seeded(&a, subscription, hook_for(addr, true));
        b.engine.apply_batch(&creations(&w)).unwrap();
        b.engine.apply_batch(&own_logged(&a)).unwrap();

        assert!(
            b.engine.witnessed_vector().unwrap().get(e.stamp.origin()) < e.stamp.hlc,
            "premise: B's witnessed vector lacks e"
        );
        assert!(
            record_of(&b, subscription, &a)
                .is_some_and(|seed| seed.get(e.stamp.origin()) >= e.stamp.hlc),
            "premise: B's records include A's seed, which covers e: {:?}",
            records_of(&b, subscription)
        );
        assert!(
            holds_registration(&b, subscription) && record_of(&b, subscription, &a).is_some(),
            "premise: B holds the registration and A's record"
        );
        assert!(record_of(&b, subscription, &b).is_none(), "premise: B has no own record");
        assert!(
            place_of(&b, subscription).is_none(),
            "premise: B's records name no belief or place"
        );
        assert!(receiver.held().is_none(), "premise: the receiver holds no token");

        let (u, pass) = b_sends_u(&b, &receiver, subscription, &mut Backoff::default()).await;
        the_first_claim(&b, &receiver, subscription, &u, &pass);
        e_reaches(&b, &w);
        e_is_delivered(&b, &receiver, &e).await;
    }

    /// WH-46 (o), V1's lowering for the member's OWN token. HAND-BUILT: no product route builds an own token above the
    /// cap. B's progress record names, as belief and place, a token ISSUED BY B whose delivered vector at o is above B's
    /// witnessed vector there, covering e, which B lacks; its H is empty, at or below B's witnessed vector, so N1 does not
    /// wait; a keeping receiver holds it; no retention has run. PREMISES (before u): the token decodes with `issued.by`
    /// B's origin; its delivered vector at o is above B's witnessed vector and at or above e; B lacks e; H is at or below
    /// B's witnessed vector; the horizon is ZERO; the one in [`b_sends_u`] (u is the live write of its document, and B's
    /// own token takes no boundary). FIRST CLAIM: u is accepted, and the receiver holds u's `to` (not the hand-built
    /// token). CLAIM: when e reaches B, IT IS DELIVERED.
    #[tokio::test]
    async fn an_own_token_above_the_cap_is_lowered_so_a_change_it_covers_is_delivered_when_it_arrives()
     {
        let subscription = "wh_1c_46o";
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let (w, b) =
            (crate::state::tests::a_state(&dirs[0]), crate::state::tests::a_state(&dirs[1]));
        w.engine.create_collection("shop", "orders").unwrap();
        let e = write_of(&w, E, "e");
        b.engine.apply_batch(&creations(&w)).unwrap();
        let (addr, receiver) = a_keeping_receiver().await;
        subscribe(&b, subscription, hook_for(addr, true));

        let mut delivered = b.engine.version_vector().unwrap();
        delivered.observe(e.stamp);
        let stamp = top_of(&delivered).expect("a vector with an origin has a top");
        let built = encode_token(
            subscription,
            &ResumeToken::issued(stamp, b.engine.origin(), delivered.clone())
                .in_chain(None, None)
                .in_h(Some(VersionVector::new())),
        );
        let belief = Belief {
            holds: built.clone(),
            place: built.clone(),
            heard_ms: kimmy_storage::physical_now_ms() as i64,
        };
        record_keeping(&b, subscription, &belief, &delivered, None).unwrap();
        *receiver.held.lock() = Some(built.clone());

        let issued = decode_token(subscription, &built)
            .and_then(|t| t.issued)
            .expect("premise: the hand-built token reads");
        let witnessed = b.engine.witnessed_vector().unwrap();
        assert_eq!(issued.by, b.engine.origin(), "premise: the token was issued by B");
        assert!(
            issued.delivered.get(e.stamp.origin()) > witnessed.get(e.stamp.origin())
                && issued.delivered.get(e.stamp.origin()) >= e.stamp.hlc,
            "premise: its delivered vector at o is above B's witnessed vector there, and at or above e"
        );
        assert!(!holds_as(&b, E, "e"), "premise: B lacks e");
        assert!(
            issued.h.as_ref().is_some_and(|h| h.iter().all(|(o, hlc)| witnessed.get(o) >= hlc)),
            "premise: H is at or below B's witnessed vector"
        );
        assert_eq!(
            b.engine.oplog_collected_through().unwrap(),
            Hlc::ZERO,
            "premise: the horizon is ZERO"
        );
        assert_eq!(
            place_of(&b, subscription).as_deref(),
            Some(built.as_str()),
            "premise: B's record names the hand-built token"
        );

        let (u, pass) = b_sends_u(&b, &receiver, subscription, &mut Backoff::default()).await;
        let u_to = pass
            .iter()
            .find(|h| carries(&h.events(), &u))
            .and_then(Heard::sent_to)
            .map(str::to_string);
        assert!(
            u_accepted(&pass, &u)
                && u_to.is_some()
                && receiver.held() == u_to
                && receiver.held().as_deref() != Some(built.as_str()),
            "CLAIM: u is accepted, and the receiver holds u's `to`: {:?}",
            summary(&pass)
        );
        e_reaches(&b, &w);
        e_is_delivered(&b, &receiver, &e).await;
    }

    /// WH-47 (a) and (b): WH-46's world; B delivers u, accepted, and the receiver returns to A, which holds e, before e
    /// reaches B. PREMISES: [`a_takeover_lacking_e`]'s; the one in [`b_sends_u`]; u accepted, and the receiver holds a
    /// token B issued; A takes B's own entries, and the token A plans from was issued by B; A holds e. CLAIM: A DELIVERS
    /// e (within two passes).
    async fn the_token_handed_on_lets_the_next_deliver_e(
        subscription: &'static str,
        policy: kimmy_core::MergePolicy,
    ) {
        let world = a_takeover_lacking_e(subscription, policy).await;
        let (u, pass) =
            b_sends_u(&world.b, &world.receiver, world.subscription, &mut Backoff::default()).await;
        let held = world.receiver.held().unwrap_or_default();
        assert!(
            u_accepted(&pass, &u)
                && decode_token(subscription, &held)
                    .and_then(|t| t.issued)
                    .is_some_and(|i| i.by == world.b.engine.origin()),
            "premise: u is accepted, and the receiver holds a token B issued: {:?}",
            summary(&pass)
        );

        world.a.engine.apply_batch(&own_logged(&world.b)).unwrap();
        assert!(
            place_of(&world.a, subscription)
                .and_then(|t| decode_token(subscription, &t))
                .and_then(|t| t.issued)
                .is_some_and(|i| i.by == world.b.engine.origin()),
            "premise: the token A plans from was issued by B"
        );
        assert!(holds_as(&world.a, E, "e"), "premise: A holds e");
        let at = world.receiver.heard().len();
        for _ in 0..2 {
            a_keeping_pass(&world.a, node(0xAA), &mut Backoff::default()).await;
        }
        assert!(
            carries(&world.receiver.applied(), &world.e),
            "CLAIM: A delivers e: {:?}",
            summary(&world.receiver.heard()[at..])
        );
    }

    /// WH-47 (a), the `document` leg: [`the_token_handed_on_lets_the_next_deliver_e`].
    #[tokio::test]
    async fn the_token_a_member_lacking_a_change_hands_on_lets_the_next_deliver_it_document() {
        the_token_handed_on_lets_the_next_deliver_e("wh_1c_47a", kimmy_core::MergePolicy::Document)
            .await;
    }

    /// WH-47 (b), the `field` leg: [`the_token_handed_on_lets_the_next_deliver_e`].
    #[tokio::test]
    async fn the_token_a_member_lacking_a_change_hands_on_lets_the_next_deliver_it_field() {
        the_token_handed_on_lets_the_next_deliver_e("wh_1c_47b", kimmy_core::MergePolicy::Field)
            .await;
    }

    // -- WH-47 (d), WH-52 (a) and (b), WH-47 (f): an entry held above the cap ------------------------------------------

    /// The held world WH-47 (d) and (f) and WH-52 (a) and (b) share. W makes `shop.orders` and B takes its creation;
    /// the subscription is registered on B with its seed (`keeping` or not). W then writes w0 (document 10), e
    /// (document 7's insert, `v` "e") and f (document 7's replace, `v` "f"), all of origin o: w0 older than e, e than
    /// f. B takes W's entries through w0 in position, and document 7 by a ONE-COLLECTION page of `shop.orders`, so it
    /// holds f under `Hold` and never sees e. PREMISES: B's witnessed vector lacks e, and f stands above it; B's log
    /// holds f; f is IN THE PASS's WINDOW: B's own record at o is below w0, so the subscription is behind at o below f,
    /// with w0 wanted and under the cap.
    struct HeldAbove {
        _dirs: [tempfile::TempDir; 2],
        w: SharedState,
        b: SharedState,
        e: OplogEntry,
        f: OplogEntry,
    }

    fn a_change_held_above_the_cap(subscription: &str, hook: bson::Document) -> HeldAbove {
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let (w, b) =
            (crate::state::tests::a_state(&dirs[0]), crate::state::tests::a_state(&dirs[1]));
        let on_w = w.engine.create_collection("shop", "orders").unwrap();
        b.engine.apply_batch(&creations(&w)).unwrap();
        register_seeded(&b, subscription, hook);
        a_moment();
        let w0 = write_of(&w, 10, "w0");
        a_moment();
        let e = write_of(&w, HELD, "e");
        a_moment();
        w.engine
            .replace(&on_w, &DocId::Int64(HELD), bson::doc! { "_id": HELD, "v": "f" }, false)
            .unwrap();
        let f = newest_of(&w, HELD);
        let through_w0: Vec<_> = logged(&w).into_iter().filter(|x| x.stamp <= w0.stamp).collect();
        b.engine.apply_batch(&through_w0).unwrap();
        by_pages(&b, &w, orders_id());

        let witnessed = b.engine.witnessed_vector().unwrap();
        let o = e.stamp.origin();
        assert!(
            witnessed.get(o) < e.stamp.hlc
                && witnessed.get(o) < f.stamp.hlc
                && holds_as(&b, HELD, "f"),
            "premise: B holds document 7 as f wrote it, its witnessed vector lacks e, and f stands above it: \
             witnessed {:?}, e {:?}, f {:?}",
            witnessed.get(o),
            e.stamp,
            f.stamp
        );
        assert!(
            b.engine.oplog_entry(&f.stamp).unwrap().is_some()
                && b.engine.oplog_entry(&e.stamp).unwrap().is_none(),
            "premise: B's log holds f (under `Hold`) and not e"
        );
        assert!(
            record_of(&b, subscription, &b).is_some_and(|own| own.get(o) < w0.stamp.hlc)
                && witnessed.get(o) >= w0.stamp.hlc,
            "premise: f is in the pass's window: B's place at o is below w0, which is under the cap: {:?}",
            records_of(&b, subscription)
        );
        HeldAbove { _dirs: dirs, w, b, e, f }
    }

    /// WH-47 (d), the `to` side, a healthy world with no race. [`a_change_held_above_the_cap`] for a KEEPING receiver, whose
    /// first delivery is B's. B writes u (document 3, of B's origin, under its cap) and passes. A holds e (W's entries through e:
    /// it is the live write of document 7 there) and takes B's own entries, so the receiver moves to A. FIRST CLAIM: B does NOT
    /// send f. PREMISES after it: u is accepted, and the receiver holds a token B issued; the token A plans from was issued by B;
    /// A holds e. CLAIM: A DELIVERS e.
    #[tokio::test]
    async fn a_change_held_above_the_cap_is_not_sent_and_the_token_handed_on_lets_the_next_deliver_the_one_below_it()
     {
        let subscription = "wh_1c_47d";
        let (addr, receiver) = a_keeping_receiver().await;
        let world = a_change_held_above_the_cap(subscription, hook_for(addr, true));
        let dir_a = tempfile::tempdir().unwrap();
        let a = crate::state::tests::a_state(&dir_a);
        let through_e: Vec<_> =
            logged(&world.w).into_iter().filter(|x| x.stamp <= world.e.stamp).collect();
        a.engine.apply_batch(&through_e).unwrap();
        let u = write_of(&world.b, U, "u");

        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        let pass = receiver.heard();
        assert!(
            !pass.iter().any(|h| carries(&h.events(), &world.f)),
            "CLAIM: B does not send f: {:?}",
            summary(&pass)
        );
        assert!(
            u_accepted(&pass, &u)
                && receiver
                    .held()
                    .and_then(|t| decode_token(subscription, &t))
                    .and_then(|t| t.issued)
                    .is_some_and(|i| i.by == world.b.engine.origin()),
            "premise: u is accepted, and the receiver holds a token B issued: {:?}",
            summary(&pass)
        );

        a.engine.apply_batch(&own_logged(&world.b)).unwrap();
        assert!(
            place_of(&a, subscription)
                .and_then(|t| decode_token(subscription, &t))
                .and_then(|t| t.issued)
                .is_some_and(|i| i.by == world.b.engine.origin()),
            "premise: the token A plans from was issued by B"
        );
        assert!(holds_as(&a, HELD, "e"), "premise: A holds e");
        let at = receiver.heard().len();
        for _ in 0..2 {
            a_keeping_pass(&a, node(0xAA), &mut Backoff::default()).await;
        }
        assert!(
            carries(&receiver.applied(), &world.e),
            "CLAIM: A delivers e: {:?}",
            summary(&receiver.heard()[at..])
        );
    }

    /// WH-52 (a), nothing above the cap. [`a_change_held_above_the_cap`] for a keeping receiver; B writes u and
    /// passes. FIRST CLAIM: the pass's bodies carry u and NOT f. Then a pull raises B's vector past f (asserted),
    /// and B passes twice more. CLAIM: over that pass and the ones after it, EXACTLY ONE body carries f.
    #[tokio::test]
    async fn a_change_above_the_cap_is_sent_once_after_a_pull_covers_it() {
        let subscription = "wh_1c_52a";
        let (addr, receiver) = a_keeping_receiver().await;
        let world = a_change_held_above_the_cap(subscription, hook_for(addr, true));
        let u = write_of(&world.b, U, "u");

        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        let pass: Vec<serde_json::Value> =
            receiver.heard().iter().flat_map(Heard::events).collect();
        assert!(
            carries(&pass, &u) && !carries(&pass, &world.f),
            "CLAIM: the pass's bodies carry u and not f: {:?}",
            summary(&receiver.heard())
        );

        a_pull(&world.b, &world.w);
        assert!(
            world.b.engine.witnessed_vector().unwrap().get(world.f.stamp.origin())
                >= world.f.stamp.hlc,
            "premise: the pull raises B's vector past f"
        );
        for _ in 0..2 {
            a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        }
        let carrying_f = receiver.heard().iter().filter(|h| carries(&h.events(), &world.f)).count();
        assert_eq!(
            carrying_f,
            1,
            "CLAIM: over that pass and the ones after it, exactly one body carries f: {:?}",
            summary(&receiver.heard())
        );
    }

    /// WH-52 (b), the count (a PIN on efbbf62b). [`a_change_held_above_the_cap`] for a keeping receiver; B writes u, then
    /// takes v, an entry of a THIRD origin (Q's) in another collection, not wanted and under the cap, stamped after u.
    /// PREMISES: v stands in the window after u; the window reaches the log's end. CLAIM: the pass's `to` reaches v.
    #[tokio::test]
    async fn the_to_of_a_pass_with_a_change_above_the_cap_reaches_the_windows_end() {
        let subscription = "wh_1c_52b";
        let (addr, receiver) = a_keeping_receiver().await;
        let world = a_change_held_above_the_cap(subscription, hook_for(addr, true));
        let u = write_of(&world.b, U, "u");
        a_moment();
        let dir_q = tempfile::tempdir().unwrap();
        let q = crate::state::tests::a_state(&dir_q);
        let elsewhere = q.engine.create_collection("shop", "other").unwrap();
        q.engine.insert(&elsewhere, bson::doc! { "_id": 1i64 }).unwrap();
        let v = logged(&q).pop().expect("premise: Q's write is logged");
        world.b.engine.apply_batch(&logged(&q)).unwrap();

        assert!(
            v.stamp > u.stamp
                && v.collection != orders_id()
                && world.b.engine.witnessed_vector().unwrap().get(v.stamp.origin()) >= v.stamp.hlc,
            "premise: v, of a third origin, unwanted and under the cap, stands after u"
        );
        assert!(
            world
                .b
                .engine
                .entries_for_delivery(Hlc::ZERO, BATCH * 4, kimmy_storage::WalkScope::Background)
                .unwrap()
                .exhausted,
            "premise: the window reaches the log's end"
        );
        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        let to = receiver
            .heard()
            .last()
            .and_then(Heard::sent_to)
            .and_then(|t| decode_token(subscription, t))
            .and_then(|t| t.issued)
            .map(|i| i.delivered)
            .unwrap_or_default();
        assert!(
            to.get(v.stamp.origin()) >= v.stamp.hlc,
            "CLAIM: the pass's `to` reaches v: {to:?}, v {:?}",
            v.stamp
        );
    }

    /// WH-52 (d), hold (a). The world of (a) and (b), [`a_change_held_above_the_cap`], for a keeping receiver: g is f,
    /// document 7's replace of origin o, held by B under `Hold` above its cap, and B's place at o is below w0, so the window
    /// starts below g. The world's page is of a `document` collection (`create_collection` makes one), so it applies no
    /// `field` state; PREMISE: B's `state_held` is not above the position. CLAIM (the position part): B's place at g's
    /// origin is below g. Then B drops `shop.orders` and finishes its purge, so a drop's `invalidate` is owed, with T the
    /// drop's own stamp; g is at or below T and still above B's cap (read: CLAIMs). B passes. CLAIM: NO `invalidate` that
    /// pass (vacuous on 0f94b262). Then the cover: B pulls W's whole log, which raises its vector past g (read: a CLAIM);
    /// PREMISE (hold (a), by the test's steps): every write of the dropped collection the test made was made on W and handed
    /// to B by the cover, so nothing wanted at or below T stands above the next pass's cap. Three more passes. RED CLAIM:
    /// after the cover, g, then the `invalidate`; then that `invalidate`'s `reason`, `clusterTime` T and id. The pass before
    /// the cover carries w0 (wanted, at or below T, under the cap), so its batch is not empty and hold (a)'s search does not
    /// run on it: this row does not reach the hold. WH-52e (w0 written elsewhere) reaches it, and WH-52f asks the same order
    /// with one more pass before the cover.
    #[tokio::test]
    async fn a_drops_invalidate_waits_while_a_change_below_t_is_held_above_the_cap_and_follows_it_after_the_cover()
     {
        let subscription = "wh_3_52d";
        let (addr, receiver) = a_keeping_receiver().await;
        let world = a_change_held_above_the_cap(subscription, hook_for(addr, true));
        let o = world.f.stamp.origin();
        let position = record_of(&world.b, subscription, &world.b).unwrap_or_default();
        let held = world.b.engine.state_held().unwrap();
        assert!(
            held.iter().all(|(origin, hlc)| hlc <= position.get(origin)),
            "premise: the page applied no `field` state: B's `state_held` is not above the position: \
             state_held {held:?}, position {position:?}"
        );
        assert!(
            position.get(o) < world.f.stamp.hlc,
            "CLAIM (the position part): g stands above where the pass's window starts: B's place at g's origin is \
             below g: {position:?}, g {:?}",
            world.f.stamp
        );

        a_moment();
        assert!(
            world.b.engine.drop_collection("shop", "orders").unwrap(),
            "CLAIM (setup read): the drop of `shop.orders` answers that it dropped it"
        );
        world.b.engine.finish_purges_now().unwrap();
        let t = t_of_the_drop(&world.b);
        assert!(
            world.f.stamp.hlc <= t
                && world.b.engine.witnessed_vector().unwrap().get(o) < world.f.stamp.hlc,
            "CLAIM (setup read): g is at or below T, and still above B's cap: g {:?}, T {t}",
            world.f.stamp
        );

        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        let pass = receiver.heard();
        assert!(
            !pass.iter().any(|h| h.events().iter().any(|e| e["operationType"] == "invalidate")),
            "CLAIM (no invalidate that pass): while g stands above the cap, no `invalidate` is sent: {:?}",
            summary(&pass)
        );

        let handed: Vec<Stamp> = logged(&world.w).iter().map(|x| x.stamp).collect();
        a_pull(&world.b, &world.w);
        assert!(
            handed.contains(&world.e.stamp) && handed.contains(&world.f.stamp),
            "premise: (hold (a), by the test's steps) every write of the dropped collection the test made was made on \
             W, and the cover handed W's whole log to B before the next pass: nothing wanted at or below T stands \
             above its cap"
        );
        assert!(
            world.b.engine.witnessed_vector().unwrap().get(o) >= world.f.stamp.hlc,
            "CLAIM (setup read): the cover raises B's vector past g"
        );
        let at = receiver.applied().len();
        for _ in 0..3 {
            a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        }

        let after = receiver.applied().get(at..).unwrap_or_default().to_vec();
        let g_at = after.iter().position(|e| e["eventId"] == event_id(&world.f).as_str());
        let invalidate_at = after.iter().position(|e| e["operationType"] == "invalidate");
        assert!(
            matches!((g_at, invalidate_at), (Some(g), Some(invalidate)) if g < invalidate),
            "CLAIM (after the cover, g, then the invalidate): the receiver applies g, then the `invalidate`: {:?}",
            applied_order_from(&receiver, at)
        );
        assert_the_drops_invalidate(&receiver, t, "the invalidate");
    }

    /// [`a_change_held_above_the_cap`] with w0 written to ANOTHER collection (`shop.elsewhere`, wanted by no
    /// subscription here), so that nothing at or below T under the cap is left for the subscription, and the first
    /// pass after a drop has an empty batch. Everything else is that world's, premises included: B's witnessed vector
    /// lacks e and f stands above it; B's log holds f and not e; f is IN THE PASS's WINDOW: B's own record at o is below
    /// w0, which is under the cap.
    fn a_change_held_above_the_cap_w0_elsewhere(
        subscription: &str,
        hook: bson::Document,
    ) -> HeldAbove {
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let (w, b) =
            (crate::state::tests::a_state(&dirs[0]), crate::state::tests::a_state(&dirs[1]));
        let on_w = w.engine.create_collection("shop", "orders").unwrap();
        b.engine.apply_batch(&creations(&w)).unwrap();
        register_seeded(&b, subscription, hook);
        a_moment();
        let w0 = write_elsewhere(&w, 10);
        a_moment();
        let e = write_of(&w, HELD, "e");
        a_moment();
        w.engine
            .replace(&on_w, &DocId::Int64(HELD), bson::doc! { "_id": HELD, "v": "f" }, false)
            .unwrap();
        let f = newest_of(&w, HELD);
        let through_w0: Vec<_> = logged(&w).into_iter().filter(|x| x.stamp <= w0.stamp).collect();
        b.engine.apply_batch(&through_w0).unwrap();
        by_pages(&b, &w, orders_id());

        let witnessed = b.engine.witnessed_vector().unwrap();
        let o = e.stamp.origin();
        assert!(
            witnessed.get(o) < e.stamp.hlc
                && witnessed.get(o) < f.stamp.hlc
                && holds_as(&b, HELD, "f"),
            "premise: B holds document 7 as f wrote it, its witnessed vector lacks e, and f stands above it: \
             witnessed {:?}, e {:?}, f {:?}",
            witnessed.get(o),
            e.stamp,
            f.stamp
        );
        assert!(
            b.engine.oplog_entry(&f.stamp).unwrap().is_some()
                && b.engine.oplog_entry(&e.stamp).unwrap().is_none(),
            "premise: B's log holds f (under `Hold`) and not e"
        );
        assert!(
            record_of(&b, subscription, &b).is_some_and(|own| own.get(o) < w0.stamp.hlc)
                && witnessed.get(o) >= w0.stamp.hlc,
            "premise: f is in the pass's window: B's place at o is below w0 (written elsewhere), which is under the \
             cap: {:?}",
            records_of(&b, subscription)
        );
        HeldAbove { _dirs: dirs, w, b, e, f }
    }

    /// The subscription `id` as the API lists it on `state` (every subscription of `shop.orders`), as root.
    fn listed_on(state: &SharedState, id: &str) -> serde_json::Value {
        let root = crate::state::Auth(kimmy_auth::Principal::new(
            "root",
            vec![kimmy_auth::Grant::superuser()],
        ));
        let all = crate::webhooks::tests::list(state, &root, "shop", "orders")
            .expect("CLAIM (setup read): the API answers the list");
        all["webhooks"]
            .as_array()
            .and_then(|hooks| hooks.iter().find(|h| h["id"] == id))
            .cloned()
            .unwrap_or_else(|| panic!("CLAIM (setup read): the subscription is listed: {all}"))
    }

    /// WH-52e, hold (a) REACHED (it catches a search for the drop that is asked with the cap). WH-52 (d)'s world with w0
    /// written ELSEWHERE ([`a_change_held_above_the_cap_w0_elsewhere`]), for a keeping receiver: g is f, held by B under
    /// `Hold` above its cap, B's place at o is below w0, so the window starts below g, and nothing the subscription wants
    /// at or below T is under the cap. PREMISE: B's `state_held` is not above the position. CLAIM (the position part):
    /// B's place at g's origin is below g. B drops `shop.orders` and finishes its purge (T, the drop's own stamp); g is
    /// at or below T and still above B's cap (setup reads). B passes: its batch is EMPTY, so hold (a)'s search runs.
    /// CLAIMS: NO `invalidate` that pass; and the subscription as the API lists it carries `dropNoticeHeld`, naming g's
    /// `eventId` (the rule that a held drop notice is shown). Then the cover, as WH-52 (d)'s (a CLAIM that it raises B's
    /// vector past g), and three passes. CLAIMS: g, then the `invalidate`; its `reason`, `clusterTime` T and id. At
    /// 0f94b262 no `dropNoticeHeld` is listed: RED at that CLAIM.
    #[tokio::test]
    async fn a_drops_invalidate_held_by_a_change_above_the_cap_with_nothing_else_owed_waits_and_is_listed_as_held()
     {
        let subscription = "wh_3_52e";
        let (addr, receiver) = a_keeping_receiver().await;
        let world = a_change_held_above_the_cap_w0_elsewhere(subscription, hook_for(addr, true));
        let o = world.f.stamp.origin();
        let position = record_of(&world.b, subscription, &world.b).unwrap_or_default();
        let held = world.b.engine.state_held().unwrap();
        assert!(
            held.iter().all(|(origin, hlc)| hlc <= position.get(origin)),
            "premise: the page applied no `field` state: B's `state_held` is not above the position: \
             state_held {held:?}, position {position:?}"
        );
        assert!(
            position.get(o) < world.f.stamp.hlc,
            "CLAIM (the position part): g stands above where the pass's window starts: B's place at g's origin is \
             below g: {position:?}, g {:?}",
            world.f.stamp
        );

        a_moment();
        assert!(
            world.b.engine.drop_collection("shop", "orders").unwrap(),
            "CLAIM (setup read): the drop of `shop.orders` answers that it dropped it"
        );
        world.b.engine.finish_purges_now().unwrap();
        let t = t_of_the_drop(&world.b);
        assert!(
            world.f.stamp.hlc <= t
                && world.b.engine.witnessed_vector().unwrap().get(o) < world.f.stamp.hlc,
            "CLAIM (setup read): g is at or below T, and still above B's cap: g {:?}, T {t}",
            world.f.stamp
        );

        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        let pass = receiver.heard();
        assert!(
            !pass.iter().any(|h| h.events().iter().any(|e| e["operationType"] == "invalidate")),
            "CLAIM (WH-52e, no invalidate that pass): while g stands above the cap, no `invalidate` is sent: {:?}",
            summary(&pass)
        );
        let listed = listed_on(&world.b, subscription);
        assert_eq!(
            listed["dropNoticeHeld"]["entry"].as_str(),
            Some(event_id(&world.f).as_str()),
            "CLAIM (WH-52e, the hold is listed): the subscription's `dropNoticeHeld` names g's `eventId`: {listed}"
        );

        let handed: Vec<Stamp> = logged(&world.w).iter().map(|x| x.stamp).collect();
        a_pull(&world.b, &world.w);
        assert!(
            handed.contains(&world.e.stamp) && handed.contains(&world.f.stamp),
            "premise: (hold (a), by the test's steps) every write of the dropped collection the test made was made on \
             W, and the cover handed W's whole log to B before the next pass: nothing wanted at or below T stands \
             above its cap"
        );
        assert!(
            world.b.engine.witnessed_vector().unwrap().get(o) >= world.f.stamp.hlc,
            "CLAIM (setup read): the cover raises B's vector past g"
        );
        let at = receiver.applied().len();
        for _ in 0..3 {
            a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        }

        let after = receiver.applied().get(at..).unwrap_or_default().to_vec();
        let g_at = after.iter().position(|e| e["eventId"] == event_id(&world.f).as_str());
        let invalidate_at = after.iter().position(|e| e["operationType"] == "invalidate");
        assert!(
            matches!((g_at, invalidate_at), (Some(g), Some(invalidate)) if g < invalidate),
            "CLAIM (WH-52e, after the cover, g, then the invalidate): the receiver applies g, then the \
             `invalidate`: {:?}",
            applied_order_from(&receiver, at)
        );
        assert_the_drops_invalidate(&receiver, t, "WH-52e");
    }

    /// WH-52f. WH-52 (d) exactly, with ONE more keeping pass of B before the cover. The first pass delivers w0 and sends
    /// no `invalidate` (CLAIM, as WH-52 (d)'s). CLAIM (setup read): the second pass's window starts ABOVE g (the token's
    /// vector met with B's cap, asked `behind` of the cap: B's own origin, whose place holds the drop's entry, is the
    /// only one behind). The second pass finds w0 delivered and g still above the cap. CLAIMS: no `invalidate`,
    /// `CollectionDropped`, in that pass (a build whose caught-up pass asks no hold fails here); the subscription as
    /// listed carries `dropNoticeHeld` naming g's `eventId` (at 0f94b262 none is listed: RED at that CLAIM); from the
    /// second pass on, through the cover and three passes, the receiver applies g, and then ONE `invalidate`, after it;
    /// that `invalidate`'s `reason`, `clusterTime` T and id; and once it is sent, no `dropNoticeHeld` is listed.
    #[tokio::test]
    async fn a_drops_invalidate_waits_for_a_change_held_above_the_cap_after_a_pass_that_delivered_below_t()
     {
        let subscription = "wh_3_52f";
        let (addr, receiver) = a_keeping_receiver().await;
        let world = a_change_held_above_the_cap(subscription, hook_for(addr, true));
        let o = world.f.stamp.origin();
        let position = record_of(&world.b, subscription, &world.b).unwrap_or_default();
        let held = world.b.engine.state_held().unwrap();
        assert!(
            held.iter().all(|(origin, hlc)| hlc <= position.get(origin)),
            "premise: the page applied no `field` state: B's `state_held` is not above the position: \
             state_held {held:?}, position {position:?}"
        );
        assert!(
            position.get(o) < world.f.stamp.hlc,
            "CLAIM (the position part): g stands above where the pass's window starts: B's place at g's origin is \
             below g: {position:?}, g {:?}",
            world.f.stamp
        );

        a_moment();
        assert!(
            world.b.engine.drop_collection("shop", "orders").unwrap(),
            "CLAIM (setup read): the drop of `shop.orders` answers that it dropped it"
        );
        world.b.engine.finish_purges_now().unwrap();
        let t = t_of_the_drop(&world.b);
        assert!(
            world.f.stamp.hlc <= t
                && world.b.engine.witnessed_vector().unwrap().get(o) < world.f.stamp.hlc,
            "CLAIM (setup read): g is at or below T, and still above B's cap: g {:?}, T {t}",
            world.f.stamp
        );

        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        let pass = receiver.heard();
        assert!(
            !pass.iter().any(|h| h.events().iter().any(|e| e["operationType"] == "invalidate")),
            "CLAIM (WH-52f, no invalidate that pass): while g stands above the cap, no `invalidate` is sent: {:?}",
            summary(&pass)
        );
        let at = receiver.applied().len();
        let next_start = the_next_windows_start(&world.b, &receiver, subscription);
        assert!(
            next_start.is_some_and(|start| start > world.f.stamp.hlc),
            "CLAIM (WH-52f, setup read): the second pass's window starts above g: {next_start:?}, g {:?}",
            world.f.stamp
        );
        let heard = receiver.heard().len();
        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        let second = receiver.heard().get(heard..).unwrap_or_default().to_vec();
        assert_eq!(
            drop_notices(&second),
            0,
            "CLAIM (WH-52f, no drop notice in the second pass): while g stands above the cap, no `invalidate`, \
             `CollectionDropped`, is sent: {:?}",
            summary(&second)
        );
        let listed = listed_on(&world.b, subscription);
        assert_eq!(
            listed["dropNoticeHeld"]["entry"].as_str(),
            Some(event_id(&world.f).as_str()),
            "CLAIM (WH-52f, the hold is listed): the subscription's `dropNoticeHeld` names g's `eventId`: {listed}"
        );

        let handed: Vec<Stamp> = logged(&world.w).iter().map(|x| x.stamp).collect();
        a_pull(&world.b, &world.w);
        assert!(
            handed.contains(&world.e.stamp) && handed.contains(&world.f.stamp),
            "premise: (hold (a), by the test's steps) every write of the dropped collection the test made was made on \
             W, and the cover handed W's whole log to B before the next pass: nothing wanted at or below T stands \
             above its cap"
        );
        assert!(
            world.b.engine.witnessed_vector().unwrap().get(o) >= world.f.stamp.hlc,
            "CLAIM (setup read): the cover raises B's vector past g"
        );
        for _ in 0..3 {
            a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        }

        let after = receiver.applied().get(at..).unwrap_or_default().to_vec();
        let g_at = after.iter().position(|e| e["eventId"] == event_id(&world.f).as_str());
        let invalidates: Vec<usize> = after
            .iter()
            .enumerate()
            .filter(|(_, e)| e["operationType"] == "invalidate")
            .map(|(i, _)| i)
            .collect();
        assert!(
            matches!((g_at, invalidates.as_slice()), (Some(g), [invalidate]) if g < *invalidate),
            "CLAIM (WH-52f, g, then ONE invalidate): from the second pass on, the receiver applies g, then ONE \
             `invalidate`, after it: {:?}",
            applied_order_from(&receiver, at)
        );
        assert_the_drops_invalidate(&receiver, t, "WH-52f");
        let listed = listed_on(&world.b, subscription);
        assert!(
            listed.get("dropNoticeHeld").is_none(),
            "CLAIM (WH-52f, the hold is gone once the notice is sent): no `dropNoticeHeld` is listed: {listed}"
        );
    }

    /// **A replacement's `invalidate` waits for a change of the replaced collection held above the cap.** The world of
    /// [`a_change_held_above_the_cap`]: g (f) is held by B under `Hold` above its cap, a change of the collection the name
    /// answers from. B writes once of its own after g, and a stage another member made is bound above g, so T is the bind and
    /// the collection that held g is the one the bind replaced. CLAIMS: while g stands above the cap, no `invalidate` is sent
    /// and the held notice names g, though the window starts above g; after the cover, g, then ONE `invalidate`,
    /// `CollectionReplaced` at T. Without the replaced collection among the ids asked for what is held, the `invalidate` goes
    /// first and g, at or below what the receiver was told, is never sent.
    #[tokio::test]
    async fn a_replacements_invalidate_waits_for_a_change_of_the_replaced_collection_held_above_the_cap()
     {
        let subscription = "wh_replaced_held";
        let (addr, receiver) = a_keeping_receiver().await;
        let world = a_change_held_above_the_cap(subscription, hook_for(addr, true));
        let o = world.f.stamp.origin();
        let author_dir = tempfile::tempdir().unwrap();
        let author = crate::state::tests::a_state(&author_dir);
        // A write of B's own after g, so that the first pass carries B's place at its own origin above g and the next
        // window starts above g: only the held list answers for g there.
        a_moment();
        let mine = write_elsewhere(&world.b, 99);
        assert!(mine.stamp.hlc > world.f.stamp.hlc, "premise: B's own write is stamped above g");
        a_moment();
        let (stage, stage_entries) =
            replicate_unbound_stage(&world.b, &author, "orders.__stg.heldflip", 20, "staged");
        let t = bind_orders_stage(&world.b, &author, &stage_entries, &stage.name);
        assert_eq!(
            world.b.engine.resolve("shop", "orders").unwrap().physical,
            stage.name,
            "premise: B flipped"
        );
        assert!(
            world.f.stamp.hlc <= t
                && world.b.engine.witnessed_vector().unwrap().get(o) < world.f.stamp.hlc,
            "premise: g is at or below T, and still above B's cap: g {:?}, T {t}",
            world.f.stamp
        );
        let held = world.b.engine.held_stamps_through(&[orders_id()], t, |_| true).unwrap();
        assert!(held.contains(&world.f.stamp), "premise: g is held under the identity: {held:?}");

        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        let at = receiver.applied().len();
        let next_start = the_next_windows_start(&world.b, &receiver, subscription);
        assert!(
            next_start.is_none_or(|start| start > world.f.stamp.hlc),
            "premise: the second pass's window starts above g, or there is none: {next_start:?}, g {:?}; applied {:?}",
            world.f.stamp,
            applied_order_from(&receiver, 0)
        );
        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        let before_cover: Vec<String> = applied_order_from(&receiver, 0);
        assert!(
            !before_cover.iter().any(|e| e == "inv"),
            "CLAIM: while g stands above the cap, no `invalidate` is sent: {before_cover:?}"
        );
        let listed = listed_on(&world.b, subscription);
        assert_eq!(
            listed["dropNoticeHeld"]["entry"].as_str(),
            Some(event_id(&world.f).as_str()),
            "CLAIM: the held notice names g: {listed}"
        );

        a_pull(&world.b, &world.w);
        assert!(
            world.b.engine.witnessed_vector().unwrap().get(o) >= world.f.stamp.hlc,
            "premise: the cover raises B's vector past g"
        );
        for _ in 0..3 {
            a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        }
        let after = receiver.applied().get(at..).unwrap_or_default().to_vec();
        let g_at = after.iter().position(|e| e["eventId"] == event_id(&world.f).as_str());
        let invalidates: Vec<&serde_json::Value> =
            after.iter().filter(|e| e["operationType"] == "invalidate").collect();
        let inv_at = after.iter().position(|e| e["operationType"] == "invalidate");
        assert!(
            matches!((g_at, inv_at), (Some(g), Some(i)) if g < i) && invalidates.len() == 1,
            "CLAIM: after the cover, g, then ONE invalidate: {:?}",
            applied_order_from(&receiver, at)
        );
        assert_eq!(invalidates[0]["reason"], "CollectionReplaced", "{:?}", invalidates[0]);
        assert_eq!(invalidates[0]["clusterTime"].as_str(), Some(t.to_string().as_str()));
    }

    /// The `invalidate`s, `CollectionDropped`, that `heard` carried: a drop's notices.
    fn drop_notices(heard: &[Heard]) -> usize {
        heard
            .iter()
            .flat_map(Heard::events)
            .filter(|e| e["operationType"] == "invalidate" && e["reason"] == "CollectionDropped")
            .count()
    }

    /// The `invalidate`s, `CollectionDropped`, `receiver` applied from the `at`-th event on.
    fn drop_notices_applied_from(receiver: &KeepingReceiver, at: usize) -> usize {
        receiver
            .applied()
            .get(at..)
            .unwrap_or_default()
            .iter()
            .filter(|e| e["operationType"] == "invalidate" && e["reason"] == "CollectionDropped")
            .count()
    }

    /// Where `state`'s next keeping pass starts its window, read as the pass reads it: the vector of the token
    /// `receiver` holds, met with `state`'s witnessed vector (the cap), asked `behind` of the cap. A setup read of the
    /// store and the wire, not of the dispatcher. `None`: the receiver holds no token, or nothing is behind.
    fn the_next_windows_start(
        state: &SharedState,
        receiver: &KeepingReceiver,
        subscription: &str,
    ) -> Option<Hlc> {
        let place = held_vector(receiver, subscription)?;
        let cap = state.engine.witnessed_vector().unwrap();
        place.meet(&cap).behind(&cap)
    }

    /// `state` drops `shop.orders` and finishes its purge, so the removal is complete there: T, the drop's own stamp.
    fn drops_the_orders(state: &SharedState) -> Hlc {
        a_moment();
        assert!(
            state.engine.drop_collection("shop", "orders").unwrap(),
            "CLAIM (setup read): the drop of `shop.orders` answers that it dropped it"
        );
        state.engine.finish_purges_now().unwrap();
        t_of_the_drop(state)
    }

    /// WH-52g, the cover lands INSIDE the pass. WH-52f's world and steps, with the cover moved INTO the second pass: it
    /// runs from the seam just after the keeping pass's one read (`Backoff::with_after_read_hook`, once), so after the
    /// pass's cap is read. The first pass delivers w0 and sends no `invalidate` (CLAIM). CLAIM (setup read): the second
    /// pass's window starts above g. CLAIM (setup read): the cover landed inside the second pass: the seam ran, and B's
    /// vector has passed g. CLAIMS: no `invalidate`, `CollectionDropped`, in that pass (a list of held changes read
    /// after the cap finds g released, while the cap and the window do not hold g); then, over three passes, g, then
    /// ONE `invalidate`; that `invalidate`'s `reason`, `clusterTime` T and id. At 0f94b262 no `invalidate` follows g:
    /// RED at that CLAIM.
    #[tokio::test]
    async fn a_drops_invalidate_waits_for_a_change_whose_cover_lands_inside_the_pass_after_its_cap()
    {
        let leg = "WH-52g";
        let subscription = "wh_3_52g";
        let (addr, receiver) = a_keeping_receiver().await;
        let world = a_change_held_above_the_cap(subscription, hook_for(addr, true));
        let o = world.f.stamp.origin();
        let t = drops_the_orders(&world.b);
        assert!(
            world.f.stamp.hlc <= t
                && world.b.engine.witnessed_vector().unwrap().get(o) < world.f.stamp.hlc,
            "CLAIM ({leg}, setup read): g is at or below T, and still above B's cap: g {:?}, T {t}",
            world.f.stamp
        );

        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        let first = receiver.heard();
        assert_eq!(
            drop_notices(&first),
            0,
            "CLAIM ({leg}, no drop notice in the first pass): {:?}",
            summary(&first)
        );
        let at = receiver.applied().len();
        let next_start = the_next_windows_start(&world.b, &receiver, subscription);
        assert!(
            next_start.is_some_and(|start| start > world.f.stamp.hlc),
            "CLAIM ({leg}, setup read): the second pass's window starts above g: {next_start:?}, g {:?}",
            world.f.stamp
        );

        let seamed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (into, from, once) =
            (Arc::clone(&world.b.engine), Arc::clone(&world.w.engine), Arc::clone(&seamed));
        let mut seam = Backoff::default().with_after_read_hook(move || {
            if !once.swap(true, std::sync::atomic::Ordering::SeqCst) {
                let window = from
                    .entries_for_peer(Hlc::ZERO, 100_000, kimmy_storage::WalkScope::Background)
                    .unwrap();
                into.apply_peer_batch(
                    &from.witnessed_vector().unwrap(),
                    &window.entries,
                    window.scanned_to,
                    window.exhausted,
                )
                .unwrap();
            }
        });
        let heard = receiver.heard().len();
        a_keeping_pass(&world.b, node(0xBB), &mut seam).await;
        let second = receiver.heard().get(heard..).unwrap_or_default().to_vec();
        assert!(
            seamed.load(std::sync::atomic::Ordering::SeqCst)
                && world.b.engine.witnessed_vector().unwrap().get(o) >= world.f.stamp.hlc,
            "CLAIM ({leg}, setup read): the cover landed inside the second pass, after its one read: the seam ran, and \
             B's vector has passed g"
        );
        assert_eq!(
            drop_notices(&second),
            0,
            "CLAIM ({leg}, no drop notice in the pass the cover landed in): g was held when the pass read its cap: {:?}",
            summary(&second)
        );

        for _ in 0..3 {
            a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        }
        let after = receiver.applied().get(at..).unwrap_or_default().to_vec();
        let g_at = after.iter().position(|e| e["eventId"] == event_id(&world.f).as_str());
        let invalidates: Vec<usize> = after
            .iter()
            .enumerate()
            .filter(|(_, e)| e["operationType"] == "invalidate")
            .map(|(i, _)| i)
            .collect();
        assert!(
            matches!((g_at, invalidates.as_slice()), (Some(g), [invalidate]) if g < *invalidate),
            "CLAIM (WH-52g, g, then ONE invalidate): from the second pass on, the receiver applies g, then ONE \
             `invalidate`, after it: {:?}",
            applied_order_from(&receiver, at)
        );
        assert_the_drops_invalidate(&receiver, t, leg);
    }

    /// WH-52h, the held list is asked BY COLLECTION. W makes `shop.orders` and `shop.other`; B takes both creations, and
    /// the subscription is registered on B with its seed, for a keeping receiver. W writes document 7 of `shop.other` (e)
    /// and replaces it (g); B takes `shop.other` by a one-collection page, so it holds g under `Hold` above its cap. B
    /// writes 1 into `shop.orders` and passes: 1 is delivered (CLAIM (setup read)). B drops `shop.orders` (T). CLAIM
    /// (setup read): g, of `shop.other`, is at or below T, B's log holds it, and it stands above B's cap. Three passes,
    /// with NO cover. CLAIMS: the receiver applies the drop's ONE `invalidate`, `CollectionDropped` (a change of another
    /// collection does not hold it); its `reason`, `clusterTime` T and id; no `dropNoticeHeld` is listed. At 0f94b262 no
    /// `CollectionDropped` `invalidate` is sent: RED at the first.
    #[tokio::test]
    async fn a_change_of_another_collection_held_above_the_cap_does_not_hold_a_drops_invalidate() {
        let leg = "WH-52h";
        let subscription = "wh_3_52h";
        let (addr, receiver) = a_keeping_receiver().await;
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let (w, b) =
            (crate::state::tests::a_state(&dirs[0]), crate::state::tests::a_state(&dirs[1]));
        w.engine.create_collection("shop", "orders").unwrap();
        let other = w.engine.create_collection("shop", "other").unwrap();
        b.engine.apply_batch(&creations(&w)).unwrap();
        register_seeded(&b, subscription, hook_for(addr, true));
        a_moment();
        w.engine.insert(&other, bson::doc! { "_id": HELD, "v": "e" }).unwrap();
        a_moment();
        w.engine
            .replace(&other, &DocId::Int64(HELD), bson::doc! { "_id": HELD, "v": "g" }, false)
            .unwrap();
        let g = logged(&w)
            .into_iter()
            .rfind(|x| x.collection == other.id && x.doc_id == Some(DocId::Int64(HELD)))
            .expect("premise: g is logged");
        by_pages(&b, &w, other.id);
        a_moment();
        let one = write_of(&b, 1, "one");
        a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        assert!(
            carries(&receiver.applied(), &one),
            "CLAIM ({leg}, setup read): 1 is delivered: {:?}",
            summary(&receiver.heard())
        );

        let t = drops_the_orders(&b);
        let o = g.stamp.origin();
        assert!(
            g.collection != orders_id()
                && g.stamp.hlc <= t
                && b.engine.oplog_entry(&g.stamp).unwrap().is_some()
                && b.engine.witnessed_vector().unwrap().get(o) < g.stamp.hlc,
            "CLAIM ({leg}, setup read): g, of `shop.other`, at or below T, is in B's log and above its cap: g {:?}, T \
             {t}",
            g.stamp
        );
        let at = receiver.applied().len();
        for _ in 0..3 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }
        assert_eq!(
            drop_notices_applied_from(&receiver, at),
            1,
            "CLAIM (WH-52h): with g of another collection still held above the cap, the receiver applies the drop's \
             ONE `invalidate`, CollectionDropped, with no cover: {:?}",
            applied_order_from(&receiver, at)
        );
        assert_the_drops_invalidate(&receiver, t, leg);
        let listed = listed_on(&b, subscription);
        assert!(
            listed.get("dropNoticeHeld").is_none(),
            "CLAIM ({leg}): no `dropNoticeHeld` is listed: {listed}"
        );
    }

    /// WH-52t, WH-52f for a receiver with NO token. [`a_change_held_above_the_cap`] for a TELLING receiver (the
    /// subscription registered on B with its seed). B drops `shop.orders` (T); g is at or below T and above B's cap
    /// (CLAIM (setup read)). The first pass delivers w0; the second finds g still above the cap. CLAIMS: no
    /// `invalidate`, `CollectionDropped`, in either pass; the subscription as listed carries `dropNoticeHeld` naming g's
    /// `eventId` (at 0f94b262 none is listed: RED at that CLAIM); after the cover and three passes, g, then ONE
    /// `invalidate`, `CollectionDropped`, after it, with `clusterTime` T and an `eventId` of the `invalidate` form for
    /// `shop.orders` and T (its `<point>`, of the stored union, is claimed by n2's tokenless rows); once it is sent, no
    /// `dropNoticeHeld` is listed.
    #[tokio::test]
    async fn a_drops_invalidate_waits_for_a_change_held_above_the_cap_for_a_receiver_with_no_token()
    {
        let leg = "WH-52t";
        let subscription = "wh_3_52t";
        let (addr, receiver) = a_telling_receiver().await;
        let world = a_change_held_above_the_cap(subscription, hook_for(addr, false));
        let o = world.f.stamp.origin();
        let t = drops_the_orders(&world.b);
        assert!(
            world.f.stamp.hlc <= t
                && world.b.engine.witnessed_vector().unwrap().get(o) < world.f.stamp.hlc,
            "CLAIM ({leg}, setup read): g is at or below T, and still above B's cap: g {:?}, T {t}",
            world.f.stamp
        );
        let is_a_drop_notice = |e: &serde_json::Value| {
            e["operationType"] == "invalidate" && e["reason"] == "CollectionDropped"
        };

        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        let at = receiver.bodies().len();
        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        assert!(
            !receiver.told_from(0).iter().any(is_a_drop_notice),
            "CLAIM ({leg}, no drop notice in the first two passes): while g stands above the cap: {:?}",
            receiver.ids_from(0)
        );
        let listed = listed_on(&world.b, subscription);
        assert_eq!(
            listed["dropNoticeHeld"]["entry"].as_str(),
            Some(event_id(&world.f).as_str()),
            "CLAIM (WH-52t, the hold is listed): the subscription's `dropNoticeHeld` names g's `eventId`: {listed}"
        );

        a_pull(&world.b, &world.w);
        assert!(
            world.b.engine.witnessed_vector().unwrap().get(o) >= world.f.stamp.hlc,
            "CLAIM ({leg}, setup read): the cover raises B's vector past g"
        );
        for _ in 0..3 {
            a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        }
        let after = receiver.told_from(at);
        let g_at = after.iter().position(|e| e["eventId"] == event_id(&world.f).as_str());
        let notices: Vec<usize> =
            after.iter().enumerate().filter(|(_, e)| is_a_drop_notice(e)).map(|(i, _)| i).collect();
        assert!(
            matches!((g_at, notices.as_slice()), (Some(g), [notice]) if g < *notice),
            "CLAIM (WH-52t, g, then ONE invalidate): from the second pass on, the receiver is sent g, then ONE \
             `invalidate`, CollectionDropped, after it: {:?}",
            receiver.ids_from(at)
        );
        let notice = after.into_iter().find(|e| is_a_drop_notice(e)).unwrap_or_default();
        let prefix = format!("invalidate-{:016x}-{t}-", orders_id().0);
        assert!(
            notice["clusterTime"].as_str() == Some(t.to_string().as_str())
                && notice["eventId"].as_str().is_some_and(|id| id.starts_with(&prefix)),
            "CLAIM ({leg}): the `invalidate`'s `clusterTime` is T, and its `eventId` is the `invalidate` id for \
             `shop.orders` and T ({prefix}<point>): {notice}"
        );
        let listed = listed_on(&world.b, subscription);
        assert!(
            listed.get("dropNoticeHeld").is_none(),
            "CLAIM ({leg}, the hold is gone once the notice is sent): no `dropNoticeHeld` is listed: {listed}"
        );
    }

    /// WH-52i, the held list is judged against `told`. W makes `shop.orders`; B takes its creation. W writes document 7
    /// (e) and replaces it (g); B takes `shop.orders` by a one-collection page, so it holds g under `Hold` above its cap.
    /// B drops `shop.orders` (T1). CLAIM (setup read): g is at or below T1, B's log holds it, and it stands above B's
    /// cap. B makes the name again, and the subscription is registered on B through the API (`webhooks::register`, for a
    /// keeping receiver), so its baseline is T1. B writes 1, of the new life, and passes: 1 is delivered (CLAIM (setup
    /// read)), and the receiver's `to` carries the baseline. B drops the name again (T2). CLAIM (setup read): T2 is above
    /// T1, and B still holds g above its cap. Three passes, with NO cover. CLAIMS: the receiver applies the T2 drop's ONE
    /// `invalidate`, `CollectionDropped` (a held change at or below what was told does not hold it); its `reason`,
    /// `clusterTime` T2 and id. At 0f94b262 no `CollectionDropped` `invalidate` is sent: RED at the first.
    #[tokio::test]
    async fn a_change_held_at_or_below_what_was_told_does_not_hold_a_later_drops_invalidate() {
        let leg = "WH-52i";
        let (addr, receiver) = a_keeping_receiver().await;
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let (w, b) =
            (crate::state::tests::a_state(&dirs[0]), crate::state::tests::a_state(&dirs[1]));
        let on_w = w.engine.create_collection("shop", "orders").unwrap();
        b.engine.apply_batch(&creations(&w)).unwrap();
        a_moment();
        write_of(&w, HELD, "e");
        a_moment();
        w.engine
            .replace(&on_w, &DocId::Int64(HELD), bson::doc! { "_id": HELD, "v": "g" }, false)
            .unwrap();
        let g = newest_of(&w, HELD);
        by_pages(&b, &w, orders_id());
        let o = g.stamp.origin();
        let held_above = |b: &SharedState| {
            b.engine.oplog_entry(&g.stamp).unwrap().is_some()
                && b.engine.witnessed_vector().unwrap().get(o) < g.stamp.hlc
        };

        let t1 = drops_the_orders(&b);
        assert!(
            g.stamp.hlc <= t1 && held_above(&b),
            "CLAIM ({leg}, setup read): g is at or below T1, in B's log and above its cap: g {:?}, T1 {t1}",
            g.stamp
        );
        a_moment();
        b.engine.create_collection("shop", "orders").unwrap();
        let root = crate::state::Auth(kimmy_auth::Principal::new(
            "root",
            vec![kimmy_auth::Grant::superuser()],
        ));
        let request = crate::webhooks::RegisterRequest {
            url: format!("http://{addr}/hook"),
            operations: None,
            receiver_token: true,
            filter: None,
            max_attempts: None,
            dead_letter_collection: None,
            semantic: None,
        };
        let policy = EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]);
        let registered = crate::webhooks::register(&b, &root, "shop", "orders", &request, &policy)
            .await
            .expect("CLAIM (WH-52i, setup read): the registration is taken");
        let subscription = registered["id"]
            .as_str()
            .expect("CLAIM (WH-52i, setup read): the registration answers its id")
            .to_string();
        a_moment();
        let one = write_of(&b, 1, "one");
        a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        assert!(
            carries(&receiver.applied(), &one),
            "CLAIM ({leg}, setup read): 1, of the new life, is delivered: {:?}",
            summary(&receiver.heard())
        );

        let t2 = drops_the_orders(&b);
        assert!(
            t2 > t1 && held_above(&b),
            "CLAIM ({leg}, setup read): the second drop (T2) is above T1, and B still holds g above its cap: T1 {t1}, \
             T2 {t2}"
        );
        let at = receiver.applied().len();
        for _ in 0..3 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }
        assert_eq!(
            drop_notices_applied_from(&receiver, at),
            1,
            "CLAIM (WH-52i): with g, at or below what was told (T1), still held above the cap, the receiver applies \
             the T2 drop's ONE `invalidate`, CollectionDropped, with no cover: {:?}",
            applied_order_from(&receiver, at)
        );
        assert_the_drops_invalidate(&receiver, t2, leg);
        let listed = listed_on(&b, &subscription);
        assert!(
            listed.get("dropNoticeHeld").is_none(),
            "CLAIM ({leg}): no `dropNoticeHeld` is listed: {listed}"
        );
    }

    /// WH-52j, the held list ends at T. W makes `shop.orders`; B takes its creation, and the subscription is registered
    /// on B with its seed, for a keeping receiver. Then W writes 1 (so it is above the seed), B takes W's log, and B
    /// delivers 1 (CLAIM (setup read)). W drops the name (T), finishes its purge, makes the name again, and writes h,
    /// document 7 of the new life. B takes W's log through the drop and finishes its purge, then through the new life's
    /// creation, and takes `shop.orders` by a one-collection page, so it holds h under `Hold` above its cap. CLAIM (setup
    /// read): h is above T, in B's log and above its cap. Three passes, with NO cover. CLAIMS: the receiver applies the
    /// drop's ONE `invalidate`, `CollectionDropped` (a held change above T does not hold it), and not h; its `reason`,
    /// `clusterTime` T and id. Then the cover (CLAIM (setup read): B's vector passes h) and three passes. CLAIM: h
    /// follows the `invalidate`. At 0f94b262 no `CollectionDropped` `invalidate` is sent: RED at the first.
    #[tokio::test]
    async fn a_change_held_above_t_does_not_hold_the_drops_invalidate_and_follows_it_after_the_cover()
     {
        let leg = "WH-52j";
        let subscription = "wh_3_52j";
        let (addr, receiver) = a_keeping_receiver().await;
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let (w, b) =
            (crate::state::tests::a_state(&dirs[0]), crate::state::tests::a_state(&dirs[1]));
        w.engine.create_collection("shop", "orders").unwrap();
        b.engine.apply_batch(&creations(&w)).unwrap();
        register_seeded(&b, subscription, hook_for(addr, true));
        a_moment();
        let one = write_of(&w, 1, "one");
        b.engine.apply_batch(&logged(&w)).unwrap();
        a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        assert!(
            carries(&receiver.applied(), &one),
            "CLAIM ({leg}, setup read): 1 is delivered: {:?}",
            summary(&receiver.heard())
        );

        a_moment();
        assert!(
            w.engine.drop_collection("shop", "orders").unwrap(),
            "CLAIM ({leg}, setup read): W's drop of `shop.orders` answers that it dropped it"
        );
        w.engine.finish_purges_now().unwrap();
        let dropped = logged(&w).into_iter().rfind(|x| x.kind == OpKind::DropCollection);
        a_moment();
        w.engine.create_collection("shop", "orders").unwrap();
        let remade = logged(&w).into_iter().rfind(|x| x.kind == OpKind::CreateCollection);
        a_moment();
        let h = write_of(&w, HELD, "h");
        let (Some(dropped), Some(remade)) = (dropped, remade) else {
            panic!("premise: W's drop and its making the name again are logged");
        };
        let through = |end: Stamp| -> Vec<OplogEntry> {
            logged(&w).into_iter().filter(|x| x.stamp <= end).collect()
        };
        b.engine.apply_batch(&through(dropped.stamp)).unwrap();
        b.engine.finish_purges_now().unwrap();
        b.engine.apply_batch(&through(remade.stamp)).unwrap();
        by_pages(&b, &w, orders_id());
        let t = t_of_the_drop(&b);
        let o = h.stamp.origin();
        assert!(
            h.stamp.hlc > t
                && b.engine.oplog_entry(&h.stamp).unwrap().is_some()
                && b.engine.witnessed_vector().unwrap().get(o) < h.stamp.hlc,
            "CLAIM ({leg}, setup read): h is above T, in B's log and above its cap: h {:?}, T {t}",
            h.stamp
        );

        let at = receiver.applied().len();
        for _ in 0..3 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }
        assert!(
            drop_notices_applied_from(&receiver, at) == 1
                && !carries(&receiver.applied()[at..], &h),
            "CLAIM (WH-52j, the notice goes): with h, above T, still held above the cap, the receiver applies the \
             drop's ONE `invalidate`, CollectionDropped, and not h, with no cover: {:?}",
            applied_order_from(&receiver, at)
        );
        assert_the_drops_invalidate(&receiver, t, leg);

        a_pull(&b, &w);
        assert!(
            b.engine.witnessed_vector().unwrap().get(o) >= h.stamp.hlc,
            "CLAIM ({leg}, setup read): the cover raises B's vector past h"
        );
        for _ in 0..3 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }
        let after = receiver.applied().get(at..).unwrap_or_default().to_vec();
        let h_at = after.iter().position(|e| e["eventId"] == event_id(&h).as_str());
        let notice_at = after
            .iter()
            .position(|e| e["operationType"] == "invalidate" && e["reason"] == "CollectionDropped");
        assert!(
            matches!((notice_at, h_at), (Some(notice), Some(h)) if notice < h),
            "CLAIM ({leg}, then h): after the cover, h follows the `invalidate`: {:?}",
            applied_order_from(&receiver, at)
        );
    }

    /// WH-52k, the held list is judged against the place. [`a_change_held_above_the_cap`] for a keeping receiver (g is f,
    /// held by B under `Hold` above its cap). W writes x (document 8); B takes a window of W's that carries e and x and
    /// OMITS g, with W's witnessed vector (held_gap_tests.rs's covered mark that is not superseded). CLAIM (setup read):
    /// B's version vector has passed g, and g's held mark stands (`held_marks_covered_by` names it). B passes. CLAIM
    /// (setup read): the receiver's token has passed g at g's origin (the place is above g). B drops `shop.orders` (T).
    /// CLAIM (setup read): g is at or below T and its mark still stands. Three passes, with NO cover. CLAIMS: the receiver
    /// applies the drop's ONE `invalidate`, `CollectionDropped` (a held change at or below the place does not hold it);
    /// its `reason`, `clusterTime` T and id. At 0f94b262 no `CollectionDropped` `invalidate` is sent: RED at the first.
    #[tokio::test]
    async fn a_change_held_at_or_below_the_place_does_not_hold_the_drops_invalidate() {
        let leg = "WH-52k";
        let subscription = "wh_3_52k";
        let (addr, receiver) = a_keeping_receiver().await;
        let world = a_change_held_above_the_cap(subscription, hook_for(addr, true));
        let (b, g) = (&world.b, &world.f);
        let o = g.stamp.origin();
        a_moment();
        let x = write_of(&world.w, 8, "x");
        b.engine
            .apply_peer_batch(
                &world.w.engine.witnessed_vector().unwrap(),
                &[world.e.clone(), x.clone()],
                x.stamp.hlc,
                true,
            )
            .unwrap();
        let marked = |b: &SharedState| {
            b.engine
                .held_marks_covered_by(&b.engine.witnessed_vector().unwrap())
                .unwrap()
                .iter()
                .any(|(span, stamps)| span.origin == o && stamps.contains(&g.stamp.hlc))
        };
        assert!(
            b.engine.version_vector().unwrap().get(o) >= g.stamp.hlc && marked(b),
            "CLAIM ({leg}, setup read): a window that omits g raises B's version vector past it, and g's held mark \
             stands: vector {:?}, g {:?}",
            b.engine.version_vector().unwrap().get(o),
            g.stamp
        );
        a_keeping_pass(b, node(0xBB), &mut Backoff::default()).await;
        let place = held_vector(&receiver, subscription).unwrap_or_default();
        assert!(
            place.get(o) >= g.stamp.hlc,
            "CLAIM ({leg}, setup read): the receiver's token has passed g at its origin: {place:?}, g {:?}",
            g.stamp
        );

        let t = drops_the_orders(b);
        assert!(
            g.stamp.hlc <= t && marked(b),
            "CLAIM ({leg}, setup read): g is at or below T, and its held mark still stands: g {:?}, T {t}",
            g.stamp
        );
        let at = receiver.applied().len();
        for _ in 0..3 {
            a_keeping_pass(b, node(0xBB), &mut Backoff::default()).await;
        }
        assert_eq!(
            drop_notices_applied_from(&receiver, at),
            1,
            "CLAIM (WH-52k): with g's mark standing at or below the place, the receiver applies the drop's ONE \
             `invalidate`, CollectionDropped, with no cover: {:?}",
            applied_order_from(&receiver, at)
        );
        assert_the_drops_invalidate(&receiver, t, leg);
    }

    /// WH-52m, WH-52n and WH-52p's opening: WH-52e's world and steps through its listed hold, for a keeping receiver.
    /// [`a_change_held_above_the_cap_w0_elsewhere`] (g is f); B drops `shop.orders` (T), g at or below T and above B's
    /// cap (setup reads); B passes. CLAIM: the subscription as the API lists it carries `dropNoticeHeld`, naming g's
    /// `eventId`. At 0f94b262 none is listed: the three rows are RED at that CLAIM.
    async fn a_listed_hold(
        subscription: &str,
        leg: &str,
    ) -> (HeldAbove, std::net::SocketAddr, Arc<KeepingReceiver>) {
        let (addr, receiver) = a_keeping_receiver().await;
        let world = a_change_held_above_the_cap_w0_elsewhere(subscription, hook_for(addr, true));
        let g = world.f.stamp;
        let t = drops_the_orders(&world.b);
        assert!(
            g.hlc <= t && world.b.engine.witnessed_vector().unwrap().get(g.origin()) < g.hlc,
            "CLAIM ({leg}, setup read): g is at or below T, and above B's cap: g {g:?}, T {t}"
        );
        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        let listed = listed_on(&world.b, subscription);
        assert_eq!(
            listed["dropNoticeHeld"]["entry"].as_str(),
            Some(event_id(&world.f).as_str()),
            "CLAIM ({leg}, the hold is listed): the subscription's `dropNoticeHeld` names g's `eventId`: {listed}"
        );
        (world, addr, receiver)
    }

    /// WH-52m, the status ends with the ownership. [`a_listed_hold`]; a moment later B passes again, and holds it still.
    /// CLAIM: `since` is as the first pass left it, and g is still named. Then B passes with another member live that
    /// owns the subscription. PREMISE: B does not own it in that view. CLAIM (setup read): the pass skips it as not B's.
    /// CLAIM: no `dropNoticeHeld` is listed on B, which holds back nothing it does not deliver. At 0f94b262 RED at "the
    /// hold is listed".
    #[tokio::test]
    async fn a_member_that_no_longer_delivers_a_subscription_lists_no_drop_notice_held() {
        let leg = "WH-52m";
        let subscription = "wh_3_52m";
        let (world, _addr, _receiver) = a_listed_hold(subscription, leg).await;
        let me = node(0xBB);
        let first = listed_on(&world.b, subscription)["dropNoticeHeld"].clone();
        a_moment();
        a_keeping_pass(&world.b, me, &mut Backoff::default()).await;
        let second = listed_on(&world.b, subscription)["dropNoticeHeld"].clone();
        assert!(
            first["since"].is_u64() && second == first,
            "CLAIM ({leg}, since): a second pass that holds the notice leaves `since` as the first set it, and names g \
             still: first {first}, second {second}"
        );
        let members = (1..=u8::MAX)
            .filter(|&byte| byte != 0xBB)
            .map(|byte| BTreeSet::from([node(byte)]))
            .find(|members| !crate::ownership::owns(subscription, me, members))
            .expect("premise: some member is ranked above B for the subscription");
        let policy = EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]);
        let client = client(&policy).unwrap();
        let outcome = dispatch_once(
            &world.b,
            &client,
            &policy,
            me,
            &members,
            &mut Backoff::default(),
            Limits::default(),
        )
        .await;
        assert_eq!(
            outcome.skipped_not_owner, 1,
            "CLAIM ({leg}, setup read): the pass skips the subscription as another member's"
        );
        let listed = listed_on(&world.b, subscription);
        assert!(
            listed.get("dropNoticeHeld").is_none(),
            "CLAIM ({leg}): no `dropNoticeHeld` is listed by a member that does not deliver the subscription: {listed}"
        );
    }

    /// WH-52n, the status ends with its subscription. [`a_listed_hold`]; then the subscription's registry document is
    /// removed (CLAIM (setup read): the removal answers that it removed it), B passes, and the same id is registered
    /// again. CLAIM: no `dropNoticeHeld` is listed, before any further pass. Read off the API's listing. At 0f94b262 RED
    /// at "the hold is listed".
    #[tokio::test]
    async fn a_subscription_removed_and_registered_again_lists_no_drop_notice_held_of_the_first() {
        let leg = "WH-52n";
        let subscription = "wh_3_52n";
        let (world, addr, _receiver) = a_listed_hold(subscription, leg).await;
        let b = &world.b;
        let registry = b.engine.get_collection(WEBHOOKS_DB, WEBHOOKS_COLLECTION).unwrap();
        assert!(
            b.engine.delete(&registry, &DocId::String(subscription.to_string())).unwrap(),
            "CLAIM ({leg}, setup read): the removal of the subscription answers that it removed it"
        );
        a_keeping_pass(b, node(0xBB), &mut Backoff::default()).await;
        register_seeded(b, subscription, hook_for(addr, true));
        let listed = listed_on(b, subscription);
        assert!(
            listed.get("dropNoticeHeld").is_none(),
            "CLAIM ({leg}): no `dropNoticeHeld` of the removed subscription is listed: {listed}"
        );
    }

    /// WH-52p, the status ends when its change can be sent. [`a_listed_hold`]; then the cover, as a batch with NO window
    /// (`apply_batch`), which raises B's vector past g and leaves g's held mark. CLAIMS (setup read): B's witnessed vector
    /// has passed g, and g's mark still stands (`held_marks_covered_by` names it). Then one pass whose answer is lost, so
    /// B's place does not move. CLAIMS (setup read): that pass sent ONE request, it carried g, and its answer was lost;
    /// and it sent no `invalidate`, `CollectionDropped`. CLAIM: no `dropNoticeHeld` is listed, although the drop's event
    /// has not gone: nothing at or below T stands above the cap. At 0f94b262 RED at "the hold is listed".
    #[tokio::test]
    async fn a_drop_notice_is_not_listed_as_held_once_its_change_is_covered_though_it_has_not_gone()
    {
        let leg = "WH-52p";
        let subscription = "wh_3_52p";
        let (world, _addr, receiver) = a_listed_hold(subscription, leg).await;
        let (b, g) = (&world.b, world.f.stamp);
        b.engine.apply_batch(&logged(&world.w)).unwrap();
        let witnessed = b.engine.witnessed_vector().unwrap();
        assert!(
            witnessed.get(g.origin()) >= g.hlc,
            "CLAIM ({leg}, setup read): the cover raises B's witnessed vector past g: {witnessed:?}, g {g:?}"
        );
        assert!(
            b.engine
                .held_marks_covered_by(&witnessed)
                .unwrap()
                .iter()
                .any(|(span, stamps)| { span.origin == g.origin() && stamps.contains(&g.hlc) }),
            "CLAIM ({leg}, setup read): a cover with no window leaves g's held mark standing: g {g:?}"
        );
        let before = receiver.heard().len();
        receiver.lose_next.store(true, std::sync::atomic::Ordering::SeqCst);
        a_keeping_pass(b, node(0xBB), &mut Backoff::default()).await;
        let pass = receiver.heard().get(before..).unwrap_or_default().to_vec();
        assert!(
            pass.len() == 1
                && !pass[0].answered
                && pass[0].events().iter().any(|e| e["eventId"] == event_id(&world.f).as_str()),
            "CLAIM ({leg}, setup read): the pass sent ONE request, it carried g, and its answer was lost: {:?}",
            summary(&pass)
        );
        assert_eq!(
            drop_notices(&pass),
            0,
            "CLAIM ({leg}, setup read): the drop's `invalidate` has not gone: {:?}",
            summary(&pass)
        );
        let listed = listed_on(b, subscription);
        assert!(
            listed.get("dropNoticeHeld").is_none(),
            "CLAIM ({leg}): no `dropNoticeHeld` is listed once the cap holds g: {listed}"
        );
    }

    /// WH-52q and WH-52r's opening: WH-52f's world and steps through its first pass, for a keeping receiver.
    /// [`a_change_held_above_the_cap`] (g is f); B drops `shop.orders` (T), g at or below T and above B's cap (setup
    /// reads); B passes, which delivers w0. CLAIM: the subscription as the API lists it carries `dropNoticeHeld`, naming
    /// g's `eventId`. At 0f94b262 none is listed: the two rows are RED at that CLAIM. CLAIM (setup read): the next pass's
    /// window starts ABOVE g, so only the held list can see g there, and the receiver's place covers w0.
    async fn a_listed_hold_below_the_window(
        subscription: &str,
        leg: &str,
    ) -> (HeldAbove, Arc<KeepingReceiver>, Hlc) {
        let (addr, receiver) = a_keeping_receiver().await;
        let world = a_change_held_above_the_cap(subscription, hook_for(addr, true));
        let g = world.f.stamp;
        let t = drops_the_orders(&world.b);
        assert!(
            g.hlc <= t && world.b.engine.witnessed_vector().unwrap().get(g.origin()) < g.hlc,
            "CLAIM ({leg}, setup read): g is at or below T, and above B's cap: g {g:?}, T {t}"
        );
        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        let listed = listed_on(&world.b, subscription);
        assert_eq!(
            listed["dropNoticeHeld"]["entry"].as_str(),
            Some(event_id(&world.f).as_str()),
            "CLAIM ({leg}, the hold is listed): the subscription's `dropNoticeHeld` names g's `eventId`: {listed}"
        );
        let next_start = the_next_windows_start(&world.b, &receiver, subscription);
        assert!(
            next_start.is_some_and(|start| start > g.hlc),
            "CLAIM ({leg}, setup read): the second pass's window starts above g: {next_start:?}, g {g:?}"
        );
        (world, receiver, t)
    }

    /// WH-52q, the held read FAILS. [`a_listed_hold_below_the_window`]; then one pass in which the read of the held
    /// changes fails (`FailPoint::HeldStampsRead`, once), as T's own failed read does. CLAIM: nothing is sent for the
    /// subscription in that pass: a failure taken as "nothing held" would tell the drop past g, which would never be
    /// sent. CLAIM (setup read): a read of that pass failed (it wrote no backlog). Then a pass without the failure.
    /// CLAIMS: still no `invalidate`, `CollectionDropped`, and the hold still names g; CLAIM (setup read): g is still
    /// above B's cap. At 0f94b262 RED at "the hold is listed".
    #[tokio::test]
    async fn a_failed_read_of_the_changes_held_below_a_drop_sends_nothing_that_pass() {
        let leg = "WH-52q";
        let subscription = "wh_3_52q";
        let (world, receiver, _t) = a_listed_hold_below_the_window(subscription, leg).await;
        let (b, g) = (&world.b, world.f.stamp);
        let at = receiver.heard().len();
        b.metrics.set_webhook_backlog(42);
        b.engine.fail_next_for_test(kimmy_storage::FailPoint::HeldStampsRead, 1);
        a_keeping_pass(b, node(0xBB), &mut Backoff::default()).await;
        let failed = receiver.heard().get(at..).unwrap_or_default().to_vec();
        assert!(
            failed.is_empty(),
            "CLAIM ({leg}, nothing is sent): the read of the held changes failed, so nothing is sent that pass: {:?}",
            summary(&failed)
        );
        let now = std::time::Instant::now();
        let backlog = b.metrics.snapshot_with_at(&Default::default(), now).webhook_backlog_secs;
        assert_eq!(
            backlog, 42,
            "CLAIM ({leg}, setup read): a read of that pass failed, so it wrote no backlog"
        );

        a_keeping_pass(b, node(0xBB), &mut Backoff::default()).await;
        let next = receiver.heard().get(at..).unwrap_or_default().to_vec();
        assert_eq!(
            drop_notices(&next),
            0,
            "CLAIM ({leg}, no drop notice after the failure): while g stands above the cap, no `invalidate`, \
             `CollectionDropped`, is sent: {:?}",
            summary(&next)
        );
        assert!(
            b.engine.witnessed_vector().unwrap().get(g.origin()) < g.hlc,
            "CLAIM ({leg}, setup read): g is still above B's cap: g {g:?}"
        );
        let listed = listed_on(b, subscription);
        assert_eq!(
            listed["dropNoticeHeld"]["entry"].as_str(),
            Some(event_id(&world.f).as_str()),
            "CLAIM ({leg}, the hold stands): the subscription's `dropNoticeHeld` still names g's `eventId`: {listed}"
        );
    }

    /// WH-52r, the hold ENDS BY RETENTION (docs/webhooks.md). [`a_listed_hold_below_the_window`]; then retention on B
    /// removes every entry older than just above g, g and its mark with them, as WH-48 does it. B's place covers w0, so
    /// what retention took below the cap is not owed, and no read-again is due. CLAIM (setup read): g is out of B's log,
    /// and B's cap has still not passed it. Three passes. CLAIMS: ONE `invalidate` is applied, `CollectionDropped`, with
    /// its `clusterTime` T and its id, and no other `invalidate`; no `dropNoticeHeld` is listed. At 0f94b262 RED at "the
    /// hold is listed".
    #[tokio::test]
    async fn a_drops_invalidate_is_sent_once_retention_takes_the_change_it_waits_for() {
        let leg = "WH-52r";
        let subscription = "wh_3_52r";
        let (world, receiver, t) = a_listed_hold_below_the_window(subscription, leg).await;
        let (b, g) = (&world.b, world.f.stamp);
        let at = receiver.applied().len();
        b.engine
            .collect_garbage_at(
                g.hlc.wall_ms + 1 + 1_000,
                kimmy_storage::RetentionPolicy::new(1, u64::MAX),
            )
            .unwrap();
        assert!(
            b.engine.oplog_entry(&g).unwrap().is_none()
                && b.engine.witnessed_vector().unwrap().get(g.origin()) < g.hlc,
            "CLAIM ({leg}, setup read): retention took g out of B's log, and B's cap has not passed it: g {g:?}"
        );
        for _ in 0..3 {
            a_keeping_pass(b, node(0xBB), &mut Backoff::default()).await;
        }
        let invalidates = receiver
            .applied()
            .get(at..)
            .unwrap_or_default()
            .iter()
            .filter(|e| e["operationType"] == "invalidate")
            .count();
        assert!(
            invalidates == 1 && drop_notices_applied_from(&receiver, at) == 1,
            "CLAIM ({leg}): once retention has taken g, the receiver applies ONE `invalidate`, CollectionDropped: {:?}",
            applied_order_from(&receiver, at)
        );
        assert_the_drops_invalidate(&receiver, t, leg);
        let listed = listed_on(b, subscription);
        assert!(
            listed.get("dropNoticeHeld").is_none(),
            "CLAIM ({leg}, the hold is gone once the notice is sent): no `dropNoticeHeld` is listed: {listed}"
        );
    }

    /// WH-47 (f): [`a_change_held_above_the_cap`] for a TOKENLESS receiver (h is the held replace, f's place), so the
    /// subscription is registered on B and A has no own record. A holds e (W's entries through e). B passes; then A
    /// takes B's own entries (the registration, the seed and B's record). PREMISES: B's witnessed vector lacks e, and
    /// h is above it; h is in B's window; A holds e; A has no own progress record (so it adopts B's). CLAIM: when A
    /// plans, A DELIVERS e (within two passes).
    #[tokio::test]
    async fn a_record_is_not_raised_above_the_cap_so_the_next_member_tells_what_it_lacked() {
        let subscription = "wh_1c_47f";
        let (addr, receiver) = a_telling_receiver().await;
        let world = a_change_held_above_the_cap(subscription, hook_for(addr, false));
        let dir_a = tempfile::tempdir().unwrap();
        let a = crate::state::tests::a_state(&dir_a);
        let through_e: Vec<_> =
            logged(&world.w).into_iter().filter(|x| x.stamp <= world.e.stamp).collect();
        a.engine.apply_batch(&through_e).unwrap();

        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        a.engine.apply_batch(&own_logged(&world.b)).unwrap();
        assert!(holds_as(&a, HELD, "e"), "premise: A holds e");
        assert!(record_of(&a, subscription, &a).is_none(), "premise: A has no own progress record");
        let at = receiver.bodies().len();
        for _ in 0..2 {
            a_keeping_pass(&a, node(0xAA), &mut Backoff::default()).await;
        }
        assert!(
            carries(&receiver.told_from(at), &world.e),
            "CLAIM: A delivers e: {:?}",
            receiver.ids_from(at)
        );
    }

    /// WH-47 (r), the read-again's `to` under the cap: a PIN. A takeover. The world for o: P makes a `field` collection,
    /// `shop.notes`, with a unique index on `email`, so that P's LAST entry is an observation of its own (a `UniqueViolation`,
    /// which no window carries), as WH-53's world makes N's; B pulls P's window, so B's witnessed vector at o stands above its
    /// version vector. Then P makes a LATER write of document 1, and B takes `shop.notes` by a one-collection page, which
    /// carries that row strictly newer than what B holds, so it holds a span of o as state (`state_held`), above A's token. B
    /// then makes more than `BATCH * 4` ordinary writes of its own to ANOTHER collection, before the takeover. The takeover
    /// sends the notice (`StateApplied`), which the receiver applies, and whose `to` stops where its window stopped (there is
    /// no refusal and no cap-high `to` any more); then B writes w (document 9) to the subscription's collection. PREMISES:
    /// version(B)[o] < witnessed(B)[o], before and after P's later write and the page; state_held(B)[o] above A's token at o;
    /// the unwanted entries are B's own, in another collection, each above version(B)[o], more than `BATCH * 4`; the horizon
    /// is ZERO. CLAIMS: (1) the receiver applies ONE notice (`StateApplied`); (2) w is the NEXT body, within three passes
    /// after the accept (the filler sends no body); (3) ONE `StateApplied` goes in all.
    #[tokio::test]
    async fn a_read_again_after_a_held_span_does_not_stall_the_next_wanted_write() {
        let world = a_takeover("wh_1c_47r", |_| {}).await;
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let (p, q) =
            (crate::state::tests::a_state(&dirs[0]), crate::state::tests::a_state(&dirs[1]));
        let notes = p
            .engine
            .create_collection_with_policy("shop", "notes", kimmy_core::MergePolicy::Field, None)
            .unwrap();
        let email = kimmy_storage::IndexField { path: "email".into(), descending: false };
        p.engine.create_index("shop", "notes", vec![email], true, Some("by_email".into())).unwrap();
        p.engine.insert(&notes, bson::doc! { "_id": 1i64, "email": "x@" }).unwrap();
        q.engine.apply_batch(&logged(&p)).unwrap();
        a_moment();
        p.engine.insert(&notes, bson::doc! { "_id": 3i64, "email": "y@" }).unwrap();
        a_moment();
        let on_q = q.engine.get_collection("shop", "notes").unwrap();
        q.engine.insert(&on_q, bson::doc! { "_id": 2i64, "email": "y@" }).unwrap();
        p.engine
            .apply_batch(
                &own_logged(&q).into_iter().filter(|e| e.kind.is_document()).collect::<Vec<_>>(),
            )
            .unwrap();
        let o = p.engine.origin();
        a_pull(&world.b, &p);
        let version = world.b.engine.version_vector().unwrap().get(o);
        let witnessed = world.b.engine.witnessed_vector().unwrap().get(o);
        assert!(
            version < witnessed,
            "premise: version(B)[o] < witnessed(B)[o]: version {version:?}, witnessed {witnessed:?}"
        );
        a_moment();
        p.engine
            .replace(
                &notes,
                &DocId::Int64(1),
                bson::doc! { "_id": 1i64, "email": "x@", "n": 2i64 },
                false,
            )
            .unwrap();
        by_pages(&world.b, &p, kimmy_core::ids::CollectionId::derive("shop", "notes"));
        let (version, witnessed) = (
            world.b.engine.version_vector().unwrap().get(o),
            world.b.engine.witnessed_vector().unwrap().get(o),
        );
        assert!(
            version < witnessed,
            "premise: after P's later write and the page, still version(B)[o] < witnessed(B)[o]: version \
             {version:?}, witnessed {witnessed:?}"
        );

        a_moment();
        let elsewhere = world.b.engine.create_collection("shop", "other").unwrap();
        for id in 0..(BATCH * 4 + 44) as i64 {
            world.b.engine.insert(&elsewhere, bson::doc! { "_id": id }).unwrap();
        }
        let unwanted: Vec<_> = own_logged(&world.b)
            .into_iter()
            .filter(|x| x.collection == elsewhere.id && x.kind.is_document())
            .collect();
        let newest = unwanted.last().expect("premise: the unwanted writes are logged").stamp;
        assert!(
            unwanted.len() > BATCH * 4 && unwanted.iter().all(|x| x.stamp.hlc > version),
            "premise: more than `BATCH * 4` unwanted entries, B's own, in another collection, each above version(B)[o]"
        );
        let token =
            decode_token(world.subscription, &world.a_token).expect("premise: A's token reads");
        let held = world.b.engine.state_held().unwrap().get(o);
        let token_at_o = token.issued.as_ref().map_or(Hlc::ZERO, |i| i.delivered.get(o));
        assert!(
            held > token_at_o,
            "premise: B holds a span of o as state above A's token: state_held[o] {held:?}, token[o] {token_at_o:?}"
        );
        assert_eq!(
            world.b.engine.oplog_collected_through().unwrap(),
            Hlc::ZERO,
            "premise: the horizon is ZERO"
        );

        let at = world.receiver.heard().len();
        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        let read_agains = world
            .receiver
            .applied()
            .iter()
            .filter(|x| x["operationType"] == "invalidate" && x["reason"] == "StateApplied")
            .count();
        assert_eq!(
            read_agains,
            1,
            "CLAIM (WH-47 (r), 1): the receiver applies one notice (`StateApplied`): {:?}",
            summary(&world.receiver.heard()[at..])
        );
        // The read-again's `to` is not the cap. The notice's `to` stops where the window stopped, and this world's filler
        // (more than `BATCH * 4` entries) lies beyond one window, so the place may be short of the newest unwanted entry.
        // What the row claims is that the stall does not come back: the passes that follow walk the rest, and w is the
        // first document sent. Read the window's end as the place's.
        let to = held_vector(&world.receiver, world.subscription).unwrap_or_default();

        let w = write_of(&world.b, W, "w");
        let at = world.receiver.heard().len();
        for _ in 0..3 {
            a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        }
        // The filler is unwanted, so a pass over it sends no request: the next request after the accept is the next body.
        let next = world.receiver.heard().get(at).cloned();
        assert!(
            next.as_ref().is_some_and(|h| {
                h.status == 200
                    && carries(&h.events(), &w)
                    && h.events().iter().all(|e| e["operationType"] != "invalidate")
            }),
            "CLAIM (WH-47 (r), 2): w is the NEXT body, within three passes after the accept: the notice's `to` {to:?}, \
             the newest unwanted entry {newest:?}, the requests {:?}",
            summary(&world.receiver.heard()[at..])
        );
        assert_eq!(
            state_applied_among(&world.receiver.applied()),
            1,
            "CLAIM (WH-47 (r), 3): ONE `StateApplied` goes in all: {:?}",
            summary(&world.receiver.heard())
        );
    }

    // -- WH-50: a receiver with no token, under V1-W's rule ------------------------------------------------------------

    /// The world WH-50 (a), (c) and (d) share, and (b)'s start. W makes `shop.orders` and A takes its creation; the
    /// TOKENLESS subscription is registered on A with its seed. W writes e (document 5), of origin o; A takes it and
    /// tells the receiver, so A's record covers e. B takes the collection's creation and A's own entries (the
    /// registration and A's record), and not e. PREMISES: A told e; A's record covers e; B's witnessed vector lacks e.
    struct Told {
        _dirs: [tempfile::TempDir; 3],
        w: SharedState,
        a: SharedState,
        b: SharedState,
        receiver: Arc<TellingReceiver>,
        e: OplogEntry,
        subscription: &'static str,
    }

    async fn a_told_change_and_a_takeover_lacking_it(subscription: &'static str) -> Told {
        let dirs = [
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        ];
        let (w, a, b) = (
            crate::state::tests::a_state(&dirs[0]),
            crate::state::tests::a_state(&dirs[1]),
            crate::state::tests::a_state(&dirs[2]),
        );
        w.engine.create_collection("shop", "orders").unwrap();
        a.engine.apply_batch(&logged(&w)).unwrap();
        let (addr, receiver) = a_telling_receiver().await;
        register_seeded(&a, subscription, hook_for(addr, false));
        a_moment();
        let e = write_of(&w, E, "e");
        a.engine.apply_batch(&logged(&w)).unwrap();
        a_keeping_pass(&a, node(0xAA), &mut Backoff::default()).await;
        assert!(
            carries(&receiver.told_from(0), &e),
            "premise: A told e: {:?}",
            receiver.ids_from(0)
        );
        assert!(
            record_of(&a, subscription, &a).is_some_and(|r| r.get(e.stamp.origin()) >= e.stamp.hlc),
            "premise: A's record covers e"
        );
        b.engine.apply_batch(&creations(&w)).unwrap();
        b.engine.apply_batch(&own_logged(&a)).unwrap();
        assert!(
            b.engine.witnessed_vector().unwrap().get(e.stamp.origin()) < e.stamp.hlc
                && record_of(&b, subscription, &a)
                    .is_some_and(|r| r.get(e.stamp.origin()) >= e.stamp.hlc),
            "premise: B's witnessed vector lacks e, and A's record, as B holds it, covers e"
        );
        assert!(
            holds_registration(&b, subscription) && record_of(&b, subscription, &a).is_some(),
            "premise: B holds the registration and A's record"
        );
        Told { _dirs: dirs, w, a, b, receiver, e, subscription }
    }

    /// B writes u (document 3), a wanted change of B's origin, another than e's, under its cap. A PREMISE, asserted
    /// before u is sent: u's stamp is above every member's record at u's origin.
    fn b_writes_u_uncovered(world: &Told) -> OplogEntry {
        let u = write_of(&world.b, U, "u");
        let records = records_of(&world.b, world.subscription);
        assert!(
            records.iter().all(|(_, record)| record.get(u.stamp.origin()) < u.stamp.hlc),
            "premise: u's stamp is above every member's record at u's origin: {records:?}"
        );
        u
    }

    /// The PREMISES of WH-50 (a), (c) and (d), read from storage after B's own write, and the CLAIM on B's own record,
    /// read at the same moment, ahead of the main claim. PREMISES: B's own record stands; A's record does NOT cover its
    /// stamp (A's record, at the origin of the stamp of B's own record, is below that stamp). CLAIM: B's own record is
    /// below e at o.
    fn b_wrote_its_own_record_below_e(world: &Told) {
        let own = record_of(&world.b, world.subscription, &world.b);
        let stamp = own_record_stamp(&world.b, world.subscription);
        assert!(own.is_some() && stamp.is_some(), "premise: B's own record stands");
        let stamp = stamp.unwrap();
        let a_record = record_of(&world.b, world.subscription, &world.a).unwrap_or_default();
        assert!(
            a_record.get(stamp.origin()) < stamp.hlc,
            "premise: A's record does not cover the stamp of B's own record: A's {:?}, the stamp {stamp:?}",
            a_record.get(stamp.origin())
        );
        let own = own.unwrap();
        assert!(
            own.get(world.e.stamp.origin()) < world.e.stamp.hlc,
            "CLAIM: B's own record is below e at e's origin: {:?}, e {:?}",
            own.get(world.e.stamp.origin()),
            world.e.stamp
        );
    }

    /// WH-50's main CLAIM: e reaches B (a pull of W's log), and the receiver IS TOLD OF IT within B's next two passes.
    async fn when_e_reaches_b_the_receiver_is_told(world: &Told, arrived: bool) {
        if !arrived {
            world.b.engine.apply_batch(&logged(&world.w)).unwrap();
        }
        let at = world.receiver.bodies().len();
        for _ in 0..2 {
            a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        }
        assert!(
            carries(&world.receiver.told_from(at), &world.e),
            "CLAIM: when e reaches B, the receiver is told of it: {:?}",
            world.receiver.ids_from(at)
        );
    }

    /// WH-50 (a), by a telling. [`a_told_change_and_a_takeover_lacking_it`]; B tells u, so B's own record is written;
    /// then e reaches B. CLAIMS, in order: (1) u is told by B; (2) B's own record is below e at o, with its premises
    /// ([`b_wrote_its_own_record_below_e`]); (3) when e reaches B, THE RECEIVER IS TOLD OF IT.
    #[tokio::test]
    async fn a_tokenless_takeover_tells_a_change_it_lacked_after_telling_another() {
        let world = a_told_change_and_a_takeover_lacking_it("wh_1c_50a").await;
        let u = b_writes_u_uncovered(&world);
        let at = world.receiver.bodies().len();
        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        assert!(
            carries(&world.receiver.told_from(at), &u),
            "CLAIM: u is told by B: {:?}",
            world.receiver.ids_from(at)
        );
        b_wrote_its_own_record_below_e(&world);
        when_e_reaches_b_the_receiver_is_told(&world, false).await;
    }

    /// WH-50 (c), by the heartbeat. As (a), but B tells nothing: an unwanted entry of B's own (another collection) leaves
    /// B behind, and the progress heartbeat is set so that the pass RECORDS: B's own record is written by the
    /// carry-forward. PREMISE: the pass told nothing. CLAIMS, in order: (1) B's own record is below e at o, with its
    /// premises; (2) when e reaches B, the receiver is told of it.
    #[tokio::test]
    async fn a_tokenless_takeover_tells_a_change_it_lacked_after_a_heartbeat_record() {
        let world = a_told_change_and_a_takeover_lacking_it("wh_1c_50c").await;
        let elsewhere = world.b.engine.create_collection("shop", "other").unwrap();
        world.b.engine.insert(&elsewhere, bson::doc! { "_id": 1i64 }).unwrap();
        let at = world.receiver.bodies().len();
        a_pass_under(&world.b, node(0xBB), &mut Backoff::default(), every_pass_records()).await;
        assert_eq!(world.receiver.bodies().len(), at, "premise: B's pass told nothing");
        b_wrote_its_own_record_below_e(&world);
        when_e_reaches_b_the_receiver_is_told(&world, false).await;
    }

    /// WH-50 (d), the seam. (a)'s world; e arrives at the seam just after the position is read before the window
    /// (`Backoff::with_after_cap_read_hook`, where the cap is read), in the pass that tells u and so writes B's own
    /// record (the SEAM pass). The premises and the claim on B's own record are asserted AFTER the seam pass. CLAIMS, in
    /// order: (1) u is told by B; (2) after the seam pass, B's own record is below e at o; (3) the receiver is told of
    /// e. The planted bug takes the cap that lowers A's record from a later read.
    #[tokio::test]
    async fn a_change_that_arrives_after_the_cap_read_of_a_tokenless_takeover_is_told() {
        let world = a_told_change_and_a_takeover_lacking_it("wh_1c_50d").await;
        let u = b_writes_u_uncovered(&world);
        let seamed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (engine, brought, once) =
            (Arc::clone(&world.b.engine), vec![world.e.clone()], Arc::clone(&seamed));
        let mut seam = Backoff::default().with_after_cap_read_hook(move || {
            if !once.swap(true, std::sync::atomic::Ordering::SeqCst) {
                engine.apply_batch(&brought).unwrap();
            }
        });
        let at = world.receiver.bodies().len();
        a_keeping_pass(&world.b, node(0xBB), &mut seam).await;
        assert!(seamed.load(std::sync::atomic::Ordering::SeqCst), "premise: the seam ran");
        assert!(holds_as(&world.b, E, "e"), "premise: e won on B as it arrived, at the seam");
        assert!(
            carries(&world.receiver.told_from(at), &u),
            "CLAIM: u is told by B: {:?}",
            world.receiver.ids_from(at)
        );
        b_wrote_its_own_record_below_e(&world);
        when_e_reaches_b_the_receiver_is_told(&world, true).await;
    }

    /// WH-50 (b), the guard: a change BOTH held and A told is not told again. Its world, stated: B has no own record. A
    /// tells e (its record covers it); B takes A's own entries and W's whole log, so it holds e, and writes w. PREMISES:
    /// B holds e; B has no own record. CLAIM: e is not told again: the witness, w is the next body.
    #[tokio::test]
    async fn a_tokenless_takeover_does_not_tell_again_a_change_both_held_and_the_other_told() {
        let world = a_told_change_and_a_takeover_lacking_it("wh_1c_50b").await;
        world.b.engine.apply_batch(&logged(&world.w)).unwrap();
        assert!(holds_as(&world.b, E, "e"), "premise: B holds e");
        assert!(
            record_of(&world.b, world.subscription, &world.b).is_none(),
            "premise: B has no own record"
        );
        let w = write_of(&world.b, W, "w");
        let at = world.receiver.bodies().len();
        for _ in 0..2 {
            a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        }
        let next = world.receiver.bodies().get(at).cloned().unwrap_or_default();
        let next = next["events"].as_array().cloned().unwrap_or_default();
        assert!(
            !carries(&world.receiver.told_from(at), &world.e) && carries(&next, &w),
            "CLAIM: e is not told again, and w is the next body: {:?}",
            world.receiver.ids_from(at)
        );
    }

    /// WH-50 (e), taking turns (a guard). The TOKENLESS subscription is registered on B, so A has no own record before its
    /// turn. B tells document 1, so it has its own record, r_B. W writes c (document 2). Delivery moves to A, which takes
    /// W's log and B's own entries, and tells c: A's record covers c and r_B's stamp. Delivery moves back to B, which
    /// takes c and A's own entries, and B writes w. PREMISES: A had no own record before its turn; B's own record stands
    /// and is below c at c's origin; A's record covers r_B's stamp at that stamp's origin; A's record covers c; B holds c.
    /// CLAIM: c is NOT TOLD AGAIN: the witness, w is the next body from B.
    #[tokio::test]
    async fn members_that_take_turns_do_not_tell_again_what_the_other_told_and_covered() {
        let subscription = "wh_1c_50e";
        let dirs = [
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        ];
        let (w, a, b) = (
            crate::state::tests::a_state(&dirs[0]),
            crate::state::tests::a_state(&dirs[1]),
            crate::state::tests::a_state(&dirs[2]),
        );
        w.engine.create_collection("shop", "orders").unwrap();
        b.engine.apply_batch(&logged(&w)).unwrap();
        let (addr, receiver) = a_telling_receiver().await;
        register_seeded(&b, subscription, hook_for(addr, false));
        a_moment();
        let one = write_of(&w, 1, "1");
        b.engine.apply_batch(&logged(&w)).unwrap();
        a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        assert!(carries(&receiver.told_from(0), &one), "premise: B told document 1");
        let r_b = own_record_stamp(&b, subscription).expect("premise: B's own record stands");

        a_moment();
        let c = write_of(&w, 2, "c");
        a.engine.apply_batch(&logged(&w)).unwrap();
        a.engine.apply_batch(&own_logged(&b)).unwrap();
        assert!(
            record_of(&a, subscription, &a).is_none(),
            "premise: A has no own progress record before its turn"
        );
        let at = receiver.bodies().len();
        a_keeping_pass(&a, node(0xAA), &mut Backoff::default()).await;
        assert!(
            carries(&receiver.told_from(at), &c),
            "premise: A told c: {:?}",
            receiver.ids_from(at)
        );

        b.engine.apply_batch(&logged(&w)).unwrap();
        b.engine.apply_batch(&own_logged(&a)).unwrap();
        let own = record_of(&b, subscription, &b).unwrap_or_default();
        let a_record = record_of(&b, subscription, &a).unwrap_or_default();
        assert!(
            own_record_stamp(&b, subscription) == Some(r_b)
                && own.get(c.stamp.origin()) < c.stamp.hlc,
            "premise: B's own record, r_B, stands and is below c at c's origin"
        );
        assert!(
            a_record.get(r_b.origin()) >= r_b.hlc,
            "premise: A's record covers r_B's stamp at that stamp's origin: {:?}, r_B {r_b:?}",
            a_record.get(r_b.origin())
        );
        assert!(a_record.get(c.stamp.origin()) >= c.stamp.hlc, "premise: A's record covers c");
        assert!(holds_as(&b, 2, "c"), "premise: B holds c");

        let witness = write_of(&b, W, "w");
        let at = receiver.bodies().len();
        for _ in 0..2 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }
        let next = receiver.bodies().get(at).cloned().unwrap_or_default();
        let next = next["events"].as_array().cloned().unwrap_or_default();
        assert!(
            !carries(&receiver.told_from(at), &c) && carries(&next, &witness),
            "CLAIM: c is not told again: w is the next body from B: {:?}",
            receiver.ids_from(at)
        );
    }

    // -- WH-51, WH-53: pins -------------------------------------------------------------------------------------------

    /// WH-51, a marked entry in the count (a PIN). The TOKENLESS subscription is registered on B with its seed, and B
    /// writes x (document 1), wanted. Q writes m (document 7); P takes it and deletes document 7; B takes `shop.orders` by
    /// a one-collection page of P's, so it holds document 7's tombstone, with no entry, and then takes m, which loses to
    /// the tombstone and is kept MARKED as never applied (ADR-275). PREMISES: m is in B's log and not applied; B's
    /// delivery window passes it over, and it is LAST in the window; nothing else wanted is left undelivered (x is the one
    /// wanted entry). CLAIM: the position reaches the window's END in that pass: B's record covers m at m's origin.
    #[tokio::test]
    async fn a_marked_last_entry_lets_the_position_reach_the_windows_end() {
        let subscription = "wh_1c_51";
        let dirs = [
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        ];
        let (q, p, b) = (
            crate::state::tests::a_state(&dirs[0]),
            crate::state::tests::a_state(&dirs[1]),
            crate::state::tests::a_state(&dirs[2]),
        );
        q.engine.create_collection("shop", "orders").unwrap();
        p.engine.apply_batch(&logged(&q)).unwrap();
        b.engine.apply_batch(&logged(&q)).unwrap();
        let (addr, receiver) = a_telling_receiver().await;
        register_seeded(&b, subscription, hook_for(addr, false));
        a_moment();
        let x = write_of(&b, 1, "x");
        a_moment();
        let m = write_of(&q, HELD, "m");
        p.engine.apply_batch(&logged(&q)).unwrap();
        a_moment();
        let on_p = p.engine.get_collection("shop", "orders").unwrap();
        assert!(
            p.engine.delete(&on_p, &DocId::Int64(HELD)).unwrap(),
            "premise: P deletes document 7"
        );
        by_pages(&b, &p, orders_id());
        b.engine.apply_batch(std::slice::from_ref(&m)).unwrap();

        let peer = logged(&b);
        let delivery = b
            .engine
            .entries_for_delivery(Hlc::ZERO, 100_000, kimmy_storage::WalkScope::Background)
            .unwrap()
            .entries;
        assert!(
            peer.iter().any(|e| e.stamp == m.stamp) && !holds_as(&b, HELD, "m"),
            "premise: m is in B's log, and not applied"
        );
        assert!(
            !delivery.iter().any(|e| e.stamp == m.stamp)
                && peer.last().map(|e| e.stamp) == Some(m.stamp),
            "premise: B's delivery window passes m over, and m is last in the window: {:?}",
            peer.iter().map(|e| (e.kind, e.stamp)).collect::<Vec<_>>()
        );
        let place = record_of(&b, subscription, &b).unwrap_or_default();
        let left: Vec<_> = delivery
            .iter()
            .filter(|e| wanted(e, orders_id().0, &[]))
            .filter(|e| place.get(e.stamp.origin()) < e.stamp.hlc)
            .map(|e| e.stamp)
            .collect();
        assert_eq!(left, vec![x.stamp], "premise: nothing else wanted is left undelivered");

        a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        assert!(carries(&receiver.told_from(0), &x), "premise: B told x");
        let reached = record_of(&b, subscription, &b).unwrap_or_default().get(m.stamp.origin());
        assert!(
            reached >= m.stamp.hlc,
            "CLAIM: the position reaches the window's end in that pass: {reached:?}, m {:?}",
            m.stamp
        );
    }

    /// WH-53, one vector (a PIN). N makes `shop.people` (`field`) with a unique index on `email`; N's LAST entry is an
    /// observation (a `UniqueViolation` of its own, which no window carries), and O pulls N to its end. The TOKENLESS
    /// subscription is registered on O after the pull; then O makes more than `BATCH * 4` writes of its own to another
    /// collection, stamped after N's, and a wanted one past them. N writes nothing more; the progress heartbeat is set so
    /// that every pass records its position. PREMISES: version(O)[N] < witnessed(O)[N]; the wanted entry is past the
    /// first `BATCH * 4` of the window. CLAIM: the wanted entry is delivered within three passes.
    #[tokio::test]
    async fn a_position_behind_only_an_observation_does_not_stall_delivery() {
        let subscription = "wh_1c_53";
        let dirs = [
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        ];
        let (n, p, owner) = (
            crate::state::tests::a_state(&dirs[0]),
            crate::state::tests::a_state(&dirs[1]),
            crate::state::tests::a_state(&dirs[2]),
        );
        let people = n
            .engine
            .create_collection_with_policy("shop", "people", kimmy_core::MergePolicy::Field, None)
            .unwrap();
        let email = kimmy_storage::IndexField { path: "email".into(), descending: false };
        n.engine
            .create_index("shop", "people", vec![email], true, Some("by_email".into()))
            .unwrap();
        n.engine.insert(&people, bson::doc! { "_id": 1i64, "email": "x@" }).unwrap();
        p.engine.apply_batch(&logged(&n)).unwrap();
        a_moment();
        n.engine.insert(&people, bson::doc! { "_id": 3i64, "email": "y@" }).unwrap();
        a_moment();
        let on_p = p.engine.get_collection("shop", "people").unwrap();
        p.engine.insert(&on_p, bson::doc! { "_id": 2i64, "email": "y@" }).unwrap();
        n.engine
            .apply_batch(
                &own_logged(&p).into_iter().filter(|e| e.kind.is_document()).collect::<Vec<_>>(),
            )
            .unwrap();
        a_pull(&owner, &n);
        let at_n = n.engine.origin();
        assert!(
            owner.engine.version_vector().unwrap().get(at_n)
                < owner.engine.witnessed_vector().unwrap().get(at_n),
            "premise: version(O)[N] < witnessed(O)[N]"
        );

        owner.engine.create_collection("shop", "orders").unwrap();
        let (addr, receiver) = a_telling_receiver().await;
        register_seeded(&owner, subscription, hook_for(addr, false));
        a_moment();
        let elsewhere = owner.engine.create_collection("shop", "other").unwrap();
        for id in 0..(BATCH * 4 + 44) as i64 {
            owner.engine.insert(&elsewhere, bson::doc! { "_id": id }).unwrap();
        }
        let wanted_one = write_of(&owner, 1, "wanted");
        let place = record_of(&owner, subscription, &owner).unwrap_or_default();
        let from = place
            .behind(&owner.engine.version_vector().unwrap())
            .expect("premise: the subscription is behind");
        let first = owner
            .engine
            .entries_for_delivery(from, BATCH * 4, kimmy_storage::WalkScope::Background)
            .unwrap();
        assert!(
            !first.entries.iter().any(|e| e.stamp == wanted_one.stamp),
            "premise: the wanted entry is past the first `BATCH * 4` of the window"
        );

        let at = receiver.bodies().len();
        for _ in 0..3 {
            a_pass_under(&owner, node(0x0B), &mut Backoff::default(), every_pass_records()).await;
            if carries(&receiver.told_from(at), &wanted_one) {
                break;
            }
        }
        assert!(
            carries(&receiver.told_from(at), &wanted_one),
            "CLAIM: the wanted entry is delivered within three passes: {:?}",
            receiver.ids_from(at)
        );
    }

    // -- E1 and E3's first test (WH-33 (a), (b); WH-48) ---------------------------------------------------------------

    /// WH-33's seam: this member writes document 2 and then document 3, 2 the older. The next pass's `before_scan`
    /// hook, which stands after the subscription's read and AHEAD OF THE WINDOW, runs a retention pass by hand, once:
    /// it removes every entry older than 3 (2 among them, wanted and never sent) and keeps 3. PREMISE here: before it
    /// nothing is collected, so the subscription is not behind retention.
    fn a_removal_at_the_seam(
        state: &SharedState,
    ) -> (OplogEntry, OplogEntry, Backoff, Arc<std::sync::atomic::AtomicBool>) {
        let two = write_of(state, 2, "two");
        a_moment();
        let three = write_of(state, 3, "three");
        assert!(two.stamp.hlc.wall_ms < three.stamp.hlc.wall_ms, "premise: 2 is older than 3");
        assert_eq!(
            state.engine.oplog_collected_through().unwrap(),
            Hlc::ZERO,
            "premise: before the seam nothing is collected: the subscription is not behind retention"
        );
        let seamed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (engine, flag, at) =
            (Arc::clone(&state.engine), Arc::clone(&seamed), three.stamp.hlc.wall_ms);
        let backoff = Backoff::default().with_before_scan_hook(move || {
            if !flag.swap(true, std::sync::atomic::Ordering::SeqCst) {
                engine
                    .collect_garbage_at(
                        at + 1_000,
                        kimmy_storage::RetentionPolicy::new(1, u64::MAX),
                    )
                    .unwrap();
            }
        });
        (two, three, backoff, seamed)
    }

    /// WH-33's premises after the seam's pass: the seam ran; it removed 2 and kept 3; retention's record names 2.
    fn assert_the_seam_removed(
        state: &SharedState,
        seamed: &std::sync::atomic::AtomicBool,
        two: &OplogEntry,
        three: &OplogEntry,
    ) {
        assert!(seamed.load(std::sync::atomic::Ordering::SeqCst), "premise: the seam ran");
        assert!(
            !state.engine.has_oplog_entry(&two.stamp).unwrap()
                && state.engine.has_oplog_entry(&three.stamp).unwrap(),
            "premise: the seam removed 2 and kept 3"
        );
        assert!(
            state.engine.oplog_collected().unwrap().get(two.stamp.origin()) >= two.stamp.hlc,
            "premise: after it, retention's record names 2"
        );
    }

    /// WH-33 (a), a KEEPING receiver. The subscription delivers document 1, so the receiver holds a token; then
    /// [`a_removal_at_the_seam`]. CLAIMS: the position does not pass 2 in silence: (1) the receiver applies ONE
    /// `invalidate`, `EventsNotRetained`; (2) delivery goes on: document 4, written after, is applied.
    #[tokio::test]
    async fn a_removal_between_retentions_read_and_the_window_is_told_to_a_keeping_receiver() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        state.engine.create_collection("shop", "orders").unwrap();
        let (addr, receiver) = a_keeping_receiver().await;
        register_seeded(&state, "wh_1c_33a", hook_for(addr, true));
        a_moment();
        let one = write_of(&state, 1, "one");
        a_keeping_pass(&state, node(0xAA), &mut Backoff::default()).await;
        assert!(
            carries(&receiver.applied(), &one) && receiver.held().is_some(),
            "premise: 1 is delivered, and the receiver holds a token: {:?}",
            summary(&receiver.heard())
        );
        a_moment();
        let (two, three, mut backoff, seamed) = a_removal_at_the_seam(&state);

        a_keeping_pass(&state, node(0xAA), &mut backoff).await;

        assert_the_seam_removed(&state, &seamed, &two, &three);
        let told = receiver.applied().iter().filter(|e| is_read_again(e)).count();
        assert_eq!(
            told,
            1,
            "CLAIM: the receiver applies ONE `invalidate`, `EventsNotRetained`: {:?}",
            summary(&receiver.heard())
        );
        let four = write_of(&state, 4, "four");
        for _ in 0..2 {
            a_keeping_pass(&state, node(0xAA), &mut Backoff::default()).await;
        }
        assert!(
            carries(&receiver.applied(), &four),
            "CLAIM: delivery goes on: 4 is applied: {:?}",
            summary(&receiver.heard())
        );
    }

    /// WH-33 (b), a subscription with NO `receiverToken`, at the same seam. CLAIMS: (1) the first body after the seam
    /// is ONE bare `invalidate`, `EventsNotRetained`, alone; (2) delivery goes on: document 4, written after, is
    /// sent.
    #[tokio::test]
    async fn a_removal_between_retentions_read_and_the_window_is_told_to_a_receiver_with_no_token()
    {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        state.engine.create_collection("shop", "orders").unwrap();
        let (addr, receiver) = a_telling_receiver().await;
        register_seeded(&state, "wh_1c_33b", hook_for(addr, false));
        a_moment();
        let one = write_of(&state, 1, "one");
        a_keeping_pass(&state, node(0xAA), &mut Backoff::default()).await;
        assert!(
            carries(&receiver.told_from(0), &one),
            "premise: 1 is delivered: {:?}",
            receiver.ids_from(0)
        );
        a_moment();
        let (two, three, mut backoff, seamed) = a_removal_at_the_seam(&state);
        let at = receiver.bodies().len();

        a_keeping_pass(&state, node(0xAA), &mut backoff).await;

        assert_the_seam_removed(&state, &seamed, &two, &three);
        let first =
            receiver.bodies().get(at).map(|b| b["events"].as_array().cloned().unwrap_or_default());
        assert!(
            first.as_ref().is_some_and(|events| events.len() == 1 && is_read_again(&events[0])),
            "CLAIM: the first body after the seam is ONE bare `invalidate`, `EventsNotRetained`, alone: {:?}",
            receiver.ids_from(at)
        );
        let four = write_of(&state, 4, "four");
        for _ in 0..2 {
            a_keeping_pass(&state, node(0xAA), &mut Backoff::default()).await;
        }
        assert!(
            carries(&receiver.told_from(at), &four),
            "CLAIM: delivery goes on: 4 is sent: {:?}",
            receiver.ids_from(at)
        );
    }

    /// WH5-w: a read-again that the receiver accepted and this member did not record. A subscription with no token; document
    /// 1 is delivered, documents 2 and 3 are written, and retention takes 2. The pass sends the read-again, the receiver
    /// accepts it, and the seam `Backoff::with_stop_after_accept` stops the pass there, once: a write of the record that
    /// fails leaves the same state. The process goes on, with what it holds in memory. Document 4 is written, and three
    /// passes run with no seam. PREMISES: 2's entry is gone and 3's stands; the seam ran. CLAIMS (WH5-w): (setup read)
    /// document 1 is delivered; the stopped pass recorded nothing; (1) `EventsNotRetained` is sent twice, with ONE id: the
    /// receiver that has acted on it can drop the second; (2) document 4 is sent. RED before the fix at 2: the second send
    /// has the first one's id, and its acceptance moves the record over document 4. Plant: the place let go at the answer,
    /// not where the record is written (1).
    #[tokio::test]
    async fn a_read_again_accepted_and_not_recorded_keeps_its_id_and_a_later_write_is_sent() {
        let (leg, subscription) = ("WH5-w", "wh5_5w");
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        state.engine.create_collection("shop", "orders").unwrap();
        let (addr, receiver) = a_telling_receiver().await;
        register_seeded(&state, subscription, hook_for(addr, false));
        a_moment();
        let one = write_of(&state, 1, "one");
        a_keeping_pass(&state, node(0xAA), &mut Backoff::default()).await;
        assert!(
            carries(&receiver.told_from(0), &one),
            "CLAIM ({leg}, setup read): document 1 is delivered: {:?}",
            receiver.ids_from(0)
        );
        a_moment();
        let two = write_of(&state, 2, "two");
        a_moment();
        let three = write_of(&state, 3, "three");
        state
            .engine
            .collect_garbage_at(
                three.stamp.hlc.wall_ms + 1_000,
                kimmy_storage::RetentionPolicy::new(1, u64::MAX),
            )
            .unwrap();
        assert!(
            !state.engine.has_oplog_entry(&two.stamp).unwrap()
                && state.engine.has_oplog_entry(&three.stamp).unwrap(),
            "premise ({leg}): retention took 2 and left 3"
        );
        let records = records_of(&state, subscription);
        let at = receiver.bodies().len();
        let stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let once = Arc::clone(&stopped);
        let mut stopping = Backoff::default()
            .with_stop_after_accept(move || !once.swap(true, std::sync::atomic::Ordering::SeqCst));
        a_keeping_pass(&state, node(0xAA), &mut stopping).await;
        assert!(
            stopped.load(std::sync::atomic::Ordering::SeqCst),
            "premise ({leg}): the pass stopped after the receiver accepted"
        );
        assert_eq!(
            records_of(&state, subscription),
            records,
            "CLAIM ({leg}, setup read): the stopped pass recorded nothing"
        );
        a_moment();
        let four = write_of(&state, 4, "four");
        for _ in 0..3 {
            a_keeping_pass(&state, node(0xAA), &mut Backoff::default()).await;
        }
        let told = receiver.told_from(at);
        let again: Vec<_> = told.iter().filter(|e| is_read_again(e)).collect();
        assert!(
            again.len() == 2
                && again[0]["eventId"].is_string()
                && again[0]["eventId"] == again[1]["eventId"],
            "CLAIM ({leg}, 1): `EventsNotRetained` is sent twice, with ONE id: {again:?}"
        );
        assert!(
            carries(&told, &four),
            "CLAIM ({leg}, 2): document 4 is sent: {:?}",
            receiver.ids_from(at)
        );
    }

    /// WH-48, its first plant: retention removes an entry f that B holds under `Hold` ABOVE its witnessed vector, and
    /// the position B plans from is lowered below it.
    ///
    /// W makes `shop.orders`; B takes its creation, and the KEEPING subscription, for inserts, is registered on B with
    /// its seed. W writes e (document 7's insert), w0 (document 10's insert) and f (document 7's replace, not wanted),
    /// all of origin o. B takes W's entries through w0 in position, and document 7 by a one-collection page, so B's log
    /// holds f under `Hold` above its witnessed vector. A takes all of W's entries and B's own (the registration and the
    /// seed) and delivers e and w0 from nothing: the token covers f at o. A then writes document 11; B takes A's own
    /// entries (its record, and 11). Retention on B removes every entry older than just above f.
    ///
    /// PREMISES: (i) f is the HIGHEST stamp retention removes, so `oplog_collected_through() == f`; (ii) the next wanted
    /// entry's origin, A's, has `token[A] < f`; (iii) at every origin q other than o, `min(collected[q],
    /// witnessed[q]) <= token[q]`; (iv) `token[o] >= f`. CLAIM: NO `EventsNotRetained` is sent, and 11 arrives.
    ///
    /// Retention's removal of f is told once, all the same: B held f as state, never sent it, and the removal raises the
    /// collection's webhook time (`webhooks.md`). B sends ONE `invalidate`, `StateApplied`, ahead of 11, though the token
    /// covers f (the time does not know that). The CLAIM is about the reason that must not be sent, `EventsNotRetained`.
    #[tokio::test]
    async fn retention_of_an_entry_held_above_the_cap_sends_no_events_not_retained() {
        let subscription = "wh_1c_48";
        let dirs = [
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        ];
        let (w, a, b) = (
            crate::state::tests::a_state(&dirs[0]),
            crate::state::tests::a_state(&dirs[1]),
            crate::state::tests::a_state(&dirs[2]),
        );
        let (addr, receiver) = a_keeping_receiver().await;
        let on_w = w.engine.create_collection("shop", "orders").unwrap();
        b.engine.apply_batch(&creations(&w)).unwrap();
        let mut hook = hook_for(addr, true);
        hook.insert("operations", vec!["insert"]);
        register_seeded(&b, subscription, hook);
        a_moment();
        let e = write_of(&w, HELD, "e");
        a_moment();
        let w0 = write_of(&w, 10, "w0");
        a_moment();
        w.engine
            .replace(&on_w, &DocId::Int64(HELD), bson::doc! { "_id": HELD, "v": "f" }, false)
            .unwrap();
        let f = newest_of(&w, HELD);
        let through_w0: Vec<_> = logged(&w).into_iter().filter(|x| x.stamp <= w0.stamp).collect();
        b.engine.apply_batch(&through_w0).unwrap();
        by_pages(&b, &w, orders_id());
        let o = f.stamp.origin();
        let witnessed = b.engine.witnessed_vector().unwrap();
        assert!(
            witnessed.get(o) >= w0.stamp.hlc
                && witnessed.get(o) < f.stamp.hlc
                && b.engine.oplog_entry(&f.stamp).unwrap().is_some()
                && holds_as(&b, HELD, "f"),
            "premise: B's log holds f under `Hold`, above its witnessed vector, which covers w0"
        );

        a.engine.apply_batch(&logged(&w)).unwrap();
        a.engine.apply_batch(&own_logged(&b)).unwrap();
        a_moment();
        a_keeping_pass(&a, node(0xAA), &mut Backoff::default()).await;
        assert!(
            carries(&receiver.applied(), &e) && carries(&receiver.applied(), &w0),
            "premise: A delivers e and w0: {:?}",
            summary(&receiver.heard())
        );
        let token = receiver
            .held()
            .and_then(|t| decode_token(subscription, &t))
            .and_then(|t| t.issued)
            .expect("premise: the receiver holds A's token")
            .delivered;
        assert!(
            token.get(o) >= f.stamp.hlc,
            "premise (iv): the token's own component at o is at or above f"
        );
        a_moment();
        let eleven = write_of(&a, 11, "eleven");
        b.engine.apply_batch(&own_logged(&a)).unwrap();

        b.engine
            .collect_garbage_at(
                f.stamp.hlc.wall_ms + 1 + 1_000,
                kimmy_storage::RetentionPolicy::new(1, u64::MAX),
            )
            .unwrap();

        assert_eq!(
            b.engine.oplog_collected_through().unwrap(),
            f.stamp.hlc,
            "premise (i): retention removed f as the highest stamp it removed"
        );
        assert!(
            !b.engine.has_oplog_entry(&f.stamp).unwrap()
                && b.engine.has_oplog_entry(&eleven.stamp).unwrap(),
            "premise (i): f is removed, and 11 is kept"
        );
        assert!(
            token.get(eleven.stamp.origin()) < f.stamp.hlc,
            "premise (ii): the next wanted entry's origin (A's) has token[A] < f"
        );
        let (collected, witnessed) =
            (b.engine.oplog_collected().unwrap(), b.engine.witnessed_vector().unwrap());
        for (q, at_q) in collected.iter() {
            if q != o {
                assert!(
                    at_q.min(witnessed.get(q)) <= token.get(q),
                    "premise (iii): at {q:?}, min(collected, witnessed) is at or below the token"
                );
            }
        }
        let at = receiver.heard().len();

        for _ in 0..2 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }

        let after = receiver.heard().get(at..).unwrap_or_default().to_vec();
        assert!(
            !after.iter().any(|h| h.events().iter().any(is_read_again))
                && carries(&receiver.applied(), &eleven),
            "CLAIM: no `EventsNotRetained` is sent, and the next wanted entry (11) arrives: {:?}",
            summary(&after)
        );
    }

    // -- Retention takes a change that B held as state and never sent (WH-57b) ----------------------------------------
    //
    // WH-48 asks that the removal is not told as `EventsNotRetained`. These rows ask what is told: the receiver reads again,
    // once, for each removal. An `a_moment()` stands between the steps, so the stamps of one step are below those of the next.

    /// A receiver of either kind, for a row that runs once for each.
    enum Receiving {
        Keeping(Arc<KeepingReceiver>),
        Telling(Arc<TellingReceiver>),
    }

    impl Receiving {
        /// Serve a receiver that keeps a token, or one that holds none.
        async fn serving(keeping: bool) -> (std::net::SocketAddr, Receiving) {
            if keeping {
                let (addr, receiver) = a_keeping_receiver().await;
                (addr, Receiving::Keeping(receiver))
            } else {
                let (addr, receiver) = a_telling_receiver().await;
                (addr, Receiving::Telling(receiver))
            }
        }

        /// Every event the receiver took, in order: a keeping receiver's applied events, or the events of every body a
        /// receiver with no token was sent.
        fn events(&self) -> Vec<serde_json::Value> {
            match self {
                Receiving::Keeping(receiver) => receiver.applied(),
                Receiving::Telling(receiver) => receiver.told_from(0),
            }
        }

        /// The place `state` plans from for `subscription`: the token's delivered vector, or the member's own record.
        fn place(&self, state: &SharedState, subscription: &str) -> VersionVector {
            match self {
                Receiving::Keeping(receiver) => held_vector(receiver, subscription),
                Receiving::Telling(_) => record_of(state, subscription, state),
            }
            .expect("premise: the member holds a place for the receiver")
        }
    }

    /// What `events` are, in order: an `invalidate` is its reason, any other event is its document's `_id`.
    fn what_was_told(events: &[serde_json::Value]) -> Vec<String> {
        events
            .iter()
            .map(|e| {
                if e["operationType"] == "invalidate" {
                    e["reason"].as_str().unwrap_or_default().to_string()
                } else {
                    e["documentKey"]["_id"].to_string()
                }
            })
            .collect()
    }

    /// What the receiver took from its `at`-th event on ([`what_was_told`]).
    fn told_since(receiver: &Receiving, at: usize) -> Vec<String> {
        what_was_told(receiver.events().get(at..).unwrap_or_default())
    }

    /// Passes of `state` until the receiver has taken `entry`, at most three. Whether it has.
    async fn passes_until_taken(
        state: &SharedState,
        receiver: &Receiving,
        entry: &OplogEntry,
    ) -> bool {
        for _ in 0..3 {
            a_keeping_pass(state, node(0xBB), &mut Backoff::default()).await;
            if carries(&receiver.events(), entry) {
                return true;
            }
        }
        false
    }

    /// Retention on `state` removes every entry older than just above `g`, as WH-48 does it.
    fn retention_just_above(state: &SharedState, g: &Stamp) {
        state
            .engine
            .collect_garbage_at(
                g.hlc.wall_ms + 1 + 1_000,
                kimmy_storage::RetentionPolicy::new(1, u64::MAX),
            )
            .unwrap();
    }

    /// SETUP READS (ii) and (iii) after retention on B took `g`: g is out of B's log and `kept` is in it; B's witnessed
    /// vector is still below g; and at EVERY origin retention has collected, `min(collected, witnessed)` is at or below
    /// `place`, so no read-again for collected events is due at any origin, and what tells the receiver is the removal
    /// of g alone.
    fn assert_the_place_covers_all_but_g(
        b: &SharedState,
        g: &Stamp,
        kept: &Stamp,
        place: &VersionVector,
        leg: &str,
    ) {
        let witnessed = b.engine.witnessed_vector().unwrap();
        assert!(
            !b.engine.has_oplog_entry(g).unwrap()
                && b.engine.has_oplog_entry(kept).unwrap()
                && witnessed.get(g.origin()) < g.hlc,
            "CLAIM ({leg}, setup read): g is out of B's log, the entry kept is in it, and B's \
             cap has not passed g: g {g:?}, witnessed {witnessed:?}"
        );
        for (q, at_q) in b.engine.oplog_collected().unwrap().iter() {
            assert!(
                at_q.min(witnessed.get(q)) <= place.get(q),
                "CLAIM ({leg}, setup read): at {q:?}, min(collected, witnessed) is at or below \
                 the place: collected {at_q:?}, witnessed {witnessed:?}, place {place:?}"
            );
        }
    }

    /// WH-57b and WH-57bn's one body, for a receiver that keeps a token and one that holds none. W makes `shop.orders`
    /// (`document`); B takes its creation, and the subscription is registered on B with its seed. W writes w0 (document
    /// 10); B takes W's entries through w0 in position and passes, which delivers w0. W writes g (document 7's insert);
    /// B takes `shop.orders` by a one-collection page, so g is held under `Hold` above B's cap and is never sent. B writes
    /// document 5 and delivers it: B's own earlier entries are stamped below g, so retention takes them too, and without
    /// a delivery of B's own write after g the read-again for collected events would fire at B's own origin, and the row
    /// would prove nothing. B writes y (document 11) and does not pass. Retention on B removes every entry older than just
    /// above g.
    ///
    /// PREMISES: (i) before retention, g is in B's log above B's witnessed vector (a premise of the world), and the row's
    /// mark is empty and no origin's `state_held` is above the receiver's place (a setup read of the product); (ii) after
    /// retention, g is out of the log, y is in it, and B's witnessed vector is still below g; (iii) after it, at EVERY
    /// origin retention has collected, `min(collected, witnessed)` is at or below the place ((ii) and (iii) are setup
    /// reads too). CLAIMS: (1) two passes later the receiver took ONE `invalidate`, `StateApplied`, and then y: no
    /// `EventsNotRetained`, and g never as an event; (2) three more passes send nothing, and a later insert on B (document
    /// 12) is the next body; (3) W writes g2 (document 8); B takes it by a page, writes document 13 and delivers it;
    /// retention takes g2 (setup reads (ii) and (iii) again): ONE more `StateApplied`, alone, and no `EventsNotRetained` in
    /// all. RED before the fix at 1: y arrives alone.
    async fn a_change_retention_takes_before_it_was_sent(subscription: &str, keeping: bool) {
        let leg = if keeping { "WH-57b" } else { "WH-57bn" };
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let (w, b) =
            (crate::state::tests::a_state(&dirs[0]), crate::state::tests::a_state(&dirs[1]));
        let (addr, receiver) = Receiving::serving(keeping).await;
        w.engine
            .create_collection_with_policy(
                "shop",
                "orders",
                kimmy_core::MergePolicy::Document,
                None,
            )
            .unwrap();
        b.engine.apply_batch(&creations(&w)).unwrap();
        register_seeded(&b, subscription, hook_for(addr, keeping));
        a_moment();
        let w0 = write_of(&w, 10, "w0");
        let through_w0: Vec<_> = logged(&w).into_iter().filter(|x| x.stamp <= w0.stamp).collect();
        b.engine.apply_batch(&through_w0).unwrap();
        assert!(
            passes_until_taken(&b, &receiver, &w0).await,
            "CLAIM ({leg}, setup read): B delivers w0: {:?}",
            what_was_told(&receiver.events())
        );
        a_moment();
        let g = write_of(&w, HELD, "g");
        by_pages(&b, &w, orders_id());
        let o = g.stamp.origin();
        let witnessed = b.engine.witnessed_vector().unwrap();
        let (held, place) = (b.engine.state_held().unwrap(), receiver.place(&b, subscription));
        assert!(
            witnessed.get(o) >= w0.stamp.hlc
                && witnessed.get(o) < g.stamp.hlc
                && b.engine.oplog_entry(&g.stamp).unwrap().is_some()
                && holds_as(&b, HELD, "g"),
            "premise ({leg}, i): B's log holds g above its witnessed vector, which covers w0: \
             {witnessed:?}, g {:?}",
            g.stamp
        );
        assert!(
            b.engine.get_collection("shop", "orders").unwrap().mark.is_empty()
                && held.iter().all(|(origin, top)| top <= place.get(origin)),
            "CLAIM ({leg}, setup read): the row's mark is empty, and no `state_held` is above \
             the place: {held:?}"
        );
        a_moment();
        let five = write_of(&b, 5, "five");
        assert!(
            passes_until_taken(&b, &receiver, &five).await && !carries(&receiver.events(), &g),
            "CLAIM ({leg}, setup read): B delivers its own write, and not g, above its cap: {:?}",
            what_was_told(&receiver.events())
        );
        a_moment();
        let y = write_of(&b, 11, "y");

        retention_just_above(&b, &g.stamp);

        let place = receiver.place(&b, subscription);
        assert_the_place_covers_all_but_g(&b, &g.stamp, &y.stamp, &place, leg);
        let at = receiver.events().len();
        for _ in 0..2 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }
        assert_eq!(
            told_since(&receiver, at),
            ["StateApplied", "11"],
            "CLAIM ({leg}, 1): once retention has taken g, the receiver is told ONE `invalidate`, \
             `StateApplied`, and then y: no `EventsNotRetained`, and g is never an event: {:?}",
            what_was_told(&receiver.events())
        );

        let at = receiver.events().len();
        for _ in 0..3 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }
        assert!(
            told_since(&receiver, at).is_empty(),
            "CLAIM ({leg}, 2): three more passes send no `invalidate`, and nothing else: {:?}",
            what_was_told(&receiver.events())
        );
        a_moment();
        write_of(&b, 12, "twelve");
        for _ in 0..2 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }
        assert_eq!(
            told_since(&receiver, at),
            ["12"],
            "CLAIM ({leg}, 2): a later insert on B (document 12) is the next body: {:?}",
            what_was_told(&receiver.events())
        );

        a_moment();
        let g2 = write_of(&w, 8, "g2");
        by_pages(&b, &w, orders_id());
        a_moment();
        let thirteen = write_of(&b, 13, "thirteen");
        assert!(
            b.engine.oplog_entry(&g2.stamp).unwrap().is_some()
                && b.engine.witnessed_vector().unwrap().get(o) < g2.stamp.hlc,
            "premise ({leg}, 3, i): B's log holds g2 above its witnessed vector"
        );
        assert!(
            passes_until_taken(&b, &receiver, &thirteen).await,
            "CLAIM ({leg}, setup read): B delivers document 13: {:?}",
            what_was_told(&receiver.events())
        );

        retention_just_above(&b, &g2.stamp);

        let place = receiver.place(&b, subscription);
        assert_the_place_covers_all_but_g(&b, &g2.stamp, &thirteen.stamp, &place, leg);
        let at = receiver.events().len();
        for _ in 0..2 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }
        assert_eq!(
            told_since(&receiver, at),
            ["StateApplied"],
            "CLAIM ({leg}, 3): once retention has taken g2, the receiver is told ONE more \
             `invalidate`, `StateApplied`, alone: {:?}",
            what_was_told(&receiver.events())
        );
        let told = what_was_told(&receiver.events());
        assert!(
            told.iter().filter(|t| t.as_str() == "StateApplied").count() == 2
                && !told.iter().any(|t| t.as_str() == "EventsNotRetained"),
            "CLAIM ({leg}, 3): in all the receiver was told `StateApplied` twice, and never \
             `EventsNotRetained`: {told:?}"
        );
    }

    /// WH-57b, a receiver that keeps a token: [`a_change_retention_takes_before_it_was_sent`].
    #[tokio::test]
    async fn a_change_retention_takes_before_it_was_sent_is_told_to_a_keeping_receiver() {
        a_change_retention_takes_before_it_was_sent("wh4d_57b", true).await;
    }

    /// WH-57bn, a receiver with NO token: [`a_change_retention_takes_before_it_was_sent`].
    #[tokio::test]
    async fn a_change_retention_takes_before_it_was_sent_is_told_to_a_receiver_with_no_token() {
        a_change_retention_takes_before_it_was_sent("wh4d_57bn", false).await;
    }

    // ---- WH-35 (d) and (e): the read after a rewind ("after a rewind, read again"). HAND-BUILT tokens, as WH-46 (o)'s:
    // a token whose own entry the rewind kept while its H names a write the rewind discarded (d), and a token whose H
    // also names another node's write that no rewind discarded (e). "Discarded" is read from the engine (has_oplog_entry
    // before and after the rewind, and the stamp against the target), since the rewind's record is storage's own.

    /// Document 21: x, A's write above the rewind's target, which the rewind discards.
    const REWOUND_X: i64 = 21;
    /// Document 22: y, the peer's write below the target, which A holds and the rewind keeps ((d) only).
    const KEPT_Y: i64 = 22;
    /// Document 23: w, the peer's write that A lacks and no rewind of A discarded ((e) only).
    const LACKED_W: i64 = 23;
    /// Document 24: z, a write A makes after the reopen: the next body once delivery goes on.
    const AFTER_Z: i64 = 24;

    /// The world WH-35 (d) and (e) share, through the reopen: A, with the keeping subscription, and a peer of ANOTHER
    /// node. Every collection is made before the target (a rewind refuses across a schema change). With `with_y`, the
    /// peer writes y and A applies it, both before the target (so the rewind keeps it). Then A writes x above the
    /// target; A is rewound to the target, closed and reopened from its file (a new epoch of A's node).
    struct RewoundWorld {
        _dirs: [tempfile::TempDir; 2],
        /// A, reopened after the rewind.
        a: SharedState,
        peer: SharedState,
        until: Hlc,
        /// A's origin before the rewind: the issuer of the hand-built token.
        a_old: kimmy_core::Origin,
        /// A's witnessed vector just before the rewind.
        before: VersionVector,
        x: OplogEntry,
        y: Option<OplogEntry>,
        receiver: Arc<KeepingReceiver>,
    }

    async fn a_rewound_member(subscription: &str, with_y: bool) -> RewoundWorld {
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let (a, peer) =
            (crate::state::tests::a_state(&dirs[0]), crate::state::tests::a_state(&dirs[1]));
        assert_ne!(
            a.engine.origin().node,
            peer.engine.origin().node,
            "premise: the peer is another node"
        );
        a.engine.create_collection("shop", "orders").unwrap();
        progress_collection(&a).unwrap();
        let (addr, receiver) = a_keeping_receiver().await;
        subscribe(&a, subscription, hook_for(addr, true));
        peer.engine.apply_batch(&creations(&a)).unwrap();
        let y = with_y.then(|| {
            let y = write_of(&peer, KEPT_Y, "y");
            a.engine.apply_batch(std::slice::from_ref(&y)).unwrap();
            assert!(
                a.engine.has_oplog_entry(&y.stamp).unwrap(),
                "premise: A holds y before the rewind"
            );
            y
        });
        a_moment();
        let until = Hlc::new(kimmy_storage::physical_now_ms(), 0);
        a_moment();
        let x = write_of(&a, REWOUND_X, "x");
        let a_old = a.engine.origin();
        assert!(x.stamp.hlc > until, "premise: x is above the rewind's target");
        assert!(
            a.engine.has_oplog_entry(&x.stamp).unwrap(),
            "premise: A holds x before the rewind"
        );
        let before = a.engine.witnessed_vector().unwrap();

        let engine = Arc::clone(&a.engine);
        drop(a);
        let engine = Arc::try_unwrap(engine)
            .unwrap_or_else(|_| panic!("premise: nothing else holds the engine for the rewind"));
        let rewound = engine.rewind_to(until).unwrap();
        assert!(rewound.oplog_discarded >= 1, "premise: the rewind discarded x: {rewound:?}");
        engine.close().map_err(|e| format!("{e:?}")).unwrap();
        let a = crate::state::tests::a_state(&dirs[0]);
        RewoundWorld { _dirs: dirs, a, peer, until, a_old, before, x, y, receiver }
    }

    /// Hand-build a token A issued before the rewind, stamped `stamp`, with delivered vector and H both `h`; record it
    /// as A's belief and place (after the reopen, so no `412` round trip), and have the receiver hold it.
    fn believe_hand_built(
        world: &RewoundWorld,
        subscription: &str,
        stamp: Stamp,
        h: &VersionVector,
    ) -> String {
        let built = encode_token(
            subscription,
            &ResumeToken::issued(stamp, world.a_old, h.clone())
                .in_chain(None, None)
                .in_h(Some(h.clone())),
        );
        let belief = Belief {
            holds: built.clone(),
            place: built.clone(),
            heard_ms: kimmy_storage::physical_now_ms() as i64,
        };
        record_keeping(&world.a, subscription, &belief, h, None).unwrap();
        *world.receiver.held.lock() = Some(built.clone());
        built
    }

    /// The read-agains (`EventsNotRetained`) the receiver applied.
    fn read_agains_applied(receiver: &KeepingReceiver) -> usize {
        receiver.applied().iter().filter(|e| is_read_again(e)).count()
    }

    /// Whether `receiver` applied document `id` of `shop.orders` after the first read-again it applied.
    fn applied_after_the_read_again(receiver: &KeepingReceiver, id: i64) -> bool {
        let applied = receiver.applied();
        let told = applied.iter().position(is_read_again).unwrap_or(applied.len());
        applied.iter().skip(told + 1).any(|e| e["documentKey"]["_id"] == id)
    }

    /// Whether the receiver applied its read-again from `built`: a request from `built` carried it and was applied.
    fn read_again_from(receiver: &KeepingReceiver, built: &str) -> bool {
        receiver.heard().iter().any(|h| {
            h.status == 200
                && h.body["from"].as_str() == Some(built)
                && h.events().iter().any(is_read_again)
        })
    }

    /// WH-35 (d), the stamp survives. HAND-BUILT. [`a_rewound_member`] with y: the token's stamp is y's (kept by the
    /// rewind), and its delivered vector and H are {A_old: x, peer: y} (H names x, which the rewind discarded).
    /// PREMISES, from the engine, after the reopen: (d-p1) the stamp was kept; (d-p2) the H component was discarded;
    /// (d-p3) A is below H at A_old; (d-p3b) A holds y, so the rewind's lack at A_old is the ONLY lack; (d-p4) nothing
    /// is collected; (d-p5) the receiver holds the token and A's record names it. CLAIMS: (d1) ONE read-again
    /// (`invalidate`, `EventsNotRetained`), from the token; (d2) then delivery goes on: z is applied after it.
    #[tokio::test]
    async fn a_token_whose_h_names_a_write_a_rewind_discarded_is_told_to_read_again_then_delivery_goes_on()
     {
        let subscription = "wh_1c_35d";
        let world = a_rewound_member(subscription, true).await;
        let y = world.y.clone().expect("premise: the world has y");

        let mut h = VersionVector::new();
        h.observe(world.x.stamp);
        h.observe(y.stamp);
        let built = believe_hand_built(&world, subscription, y.stamp, &h);

        let a = &world.a;
        let witnessed = a.engine.witnessed_vector().unwrap();
        assert!(
            a.engine.has_oplog_entry(&y.stamp).unwrap() && y.stamp.hlc <= world.until,
            "premise (d-p1): the token's stamp was kept: A holds y, at or below the target"
        );
        assert!(
            !a.engine.has_oplog_entry(&world.x.stamp).unwrap() && world.x.stamp.hlc > world.until,
            "premise (d-p2): the H component was discarded: A held x before the rewind and not after, above the target"
        );
        assert!(
            witnessed.get(world.a_old) < world.x.stamp.hlc,
            "premise (d-p3): A is below H at A_old: {witnessed:?}"
        );
        assert!(
            witnessed.get(y.stamp.origin()) >= y.stamp.hlc,
            "premise (d-p3b): A holds y, so the lack at A_old is the only lack: {witnessed:?}"
        );
        assert_eq!(
            a.engine.oplog_collected_through().unwrap(),
            Hlc::ZERO,
            "premise (d-p4): nothing is collected"
        );
        assert!(
            world.receiver.held().as_deref() == Some(built.as_str())
                && place_of(a, subscription).as_deref() == Some(built.as_str()),
            "premise (d-p5): the receiver holds the token, and A's record names it"
        );

        for _ in 0..3 {
            a_keeping_pass(a, node(0xAA), &mut Backoff::default()).await;
        }

        assert!(
            read_agains_applied(&world.receiver) == 1 && read_again_from(&world.receiver, &built),
            "CLAIM (d1): ONE read-again (`invalidate`, `EventsNotRetained`), from the token: {:?}",
            summary(&world.receiver.heard())
        );
        write_of(a, AFTER_Z, "z");
        for _ in 0..2 {
            a_keeping_pass(a, node(0xAA), &mut Backoff::default()).await;
        }
        assert!(
            applied_after_the_read_again(&world.receiver, AFTER_Z),
            "CLAIM (d2): then delivery goes on: z is applied after the read-again: {:?}",
            summary(&world.receiver.heard())
        );
    }

    /// A rewound member that lacks another node's write too: nothing is waited for until the receiver was told of the
    /// rewind. HAND-BUILT. [`a_rewound_member`] without y; after the target the peer writes w, which A does not take. The
    /// token's stamp is x's (discarded), and its delivered vector and H are {A_old: x, peer: w}. PREMISES, from the engine:
    /// (p1) the stamp was discarded; (p2) A held nothing of the peer's origin before the rewind, so no rewind of A
    /// discarded w; (p3) A is below H at both origins, and lacks w; (p4) nothing is collected; (p5) the receiver holds the
    /// token and A's record names it. CLAIMS: (1) while A lacks w, ONE `invalidate`, `EventsNotRetained`, from the token,
    /// and `waitingOn` names nobody. Then A applies w; PREMISE (p6) A holds w. CLAIMS: (2) w is applied, after the
    /// `invalidate`, and no second `invalidate` is; (3) then delivery goes on: z is applied after it.
    #[tokio::test]
    async fn a_rewound_member_lacking_another_nodes_write_tells_the_receiver_at_once_and_sends_the_write_when_it_comes()
     {
        let subscription = "wh_1c_35e";
        let world = a_rewound_member(subscription, false).await;
        let lacked = write_of(&world.peer, LACKED_W, "w");
        let peer_origin = world.peer.engine.origin();

        let mut h = VersionVector::new();
        h.observe(world.x.stamp);
        h.observe(lacked.stamp);
        let built = believe_hand_built(&world, subscription, world.x.stamp, &h);

        let a = &world.a;
        let witnessed = a.engine.witnessed_vector().unwrap();
        assert!(
            !a.engine.has_oplog_entry(&world.x.stamp).unwrap() && world.x.stamp.hlc > world.until,
            "premise (p1): the token's stamp was discarded: A held x before the rewind and not after, above the target"
        );
        assert_eq!(
            world.before.get(peer_origin),
            Hlc::ZERO,
            "premise (p2): A held nothing of the peer's origin before the rewind, so no rewind of A discarded w"
        );
        assert!(
            witnessed.get(world.a_old) < world.x.stamp.hlc
                && witnessed.get(peer_origin) < lacked.stamp.hlc
                && !a.engine.has_oplog_entry(&lacked.stamp).unwrap(),
            "premise (p3): A is below H at A_old and at the peer's origin, and lacks w: {witnessed:?}"
        );
        assert_eq!(
            a.engine.oplog_collected_through().unwrap(),
            Hlc::ZERO,
            "premise (p4): nothing is collected"
        );
        assert!(
            world.receiver.held().as_deref() == Some(built.as_str())
                && place_of(a, subscription).as_deref() == Some(built.as_str()),
            "premise (p5): the receiver holds the token, and A's record names it"
        );

        for _ in 0..3 {
            a_keeping_pass(a, node(0xAA), &mut Backoff::default()).await;
        }

        let told = || {
            let applied = world.receiver.applied();
            applied.iter().filter(|e| e["operationType"] == "invalidate").count()
        };
        let waiting = waiting_on(a, &json!(subscription));
        assert!(
            told() == 1
                && read_agains_applied(&world.receiver) == 1
                && read_again_from(&world.receiver, &built)
                && waiting == json!([]),
            "CLAIM (1): while A lacks w, ONE `invalidate`, `EventsNotRetained`, from the token, and nobody is waited for: \
             {:?}, waiting on {waiting}",
            summary(&world.receiver.heard())
        );

        a.engine.apply_batch(std::slice::from_ref(&lacked)).unwrap();
        assert!(
            a.engine.has_oplog_entry(&lacked.stamp).unwrap()
                && a.engine.witnessed_vector().unwrap().get(peer_origin) >= lacked.stamp.hlc,
            "premise (p6): A holds w"
        );
        for _ in 0..3 {
            a_keeping_pass(a, node(0xAA), &mut Backoff::default()).await;
        }
        assert!(
            applied_after_the_read_again(&world.receiver, LACKED_W) && told() == 1,
            "CLAIM (2): given w, w is applied after the `invalidate`, and no second `invalidate` is: {:?}",
            summary(&world.receiver.heard())
        );
        write_of(a, AFTER_Z, "z");
        for _ in 0..2 {
            a_keeping_pass(a, node(0xAA), &mut Backoff::default()).await;
        }
        assert!(
            applied_after_the_read_again(&world.receiver, AFTER_Z),
            "CLAIM (3): then delivery goes on: z is applied after the read-again: {:?}",
            summary(&world.receiver.heard())
        );
    }

    // -- Coverage and E2, the empty delivery -------------------------------------------------------------------------
    //
    // Every margin and threshold a premise reads is computed HERE, from the `Limits` fields the test set: a premise
    // never calls the product's margin or threshold.

    const SECOND_MS: u64 = 1_000;
    const HOUR_MS: u64 = 60 * 60 * SECOND_MS;
    const DAY_MS: u64 = 24 * HOUR_MS;

    /// The origin of the hand-stamped writes of the E2 rows: a member these tests never run, whose entries are applied
    /// as a peer's are (`apply_remote`), at the stamps the row names.
    fn quiet_origin() -> NodeId {
        node(0x77)
    }

    /// The digest a record's coverage names the token it was scanned from by: the first 8 bytes of the SHA-256 of
    /// the token as the receiver holds it, in lower-case hex.
    fn token_digest(token: &str) -> String {
        use sha2::{Digest, Sha256};
        Sha256::digest(token.as_bytes())[..8].iter().map(|b| format!("{b:02x}")).collect()
    }

    /// The coverage `member`'s progress record of `subscription` holds, as `state` holds that record (`coverage: { of,
    /// through }`, `through` written as `delivered` is): the digest of the token it was scanned from, and its vector.
    /// `None` where the record, or the field, is not there.
    fn coverage_in(
        state: &SharedState,
        subscription: &str,
        member: &SharedState,
    ) -> Option<(String, VersionVector)> {
        let meta = state.engine.get_collection(WEBHOOKS_DB, PROGRESS_COLLECTION).ok()?;
        let id = format!("{subscription}:{}", member.engine.node_id());
        let record = state.engine.get(&meta, &DocId::String(id.clone())).unwrap()?;
        let coverage = record.get_document("coverage").ok()?;
        let of = coverage.get_str("of").ok()?.to_string();
        let mut through = VersionVector::new();
        read_delivered(subscription, &id, coverage.get_document("through").ok()?, &mut through);
        Some((of, through))
    }

    /// The coverage `state`'s OWN progress record of `subscription` holds.
    fn own_coverage(state: &SharedState, subscription: &str) -> Option<(String, VersionVector)> {
        coverage_in(state, subscription, state)
    }

    /// E2's margin, by the test's own arithmetic over `limits`: the heartbeat, the pass, one retry and the clock
    /// difference, and 1 s over.
    fn margin_of(limits: &Limits) -> Duration {
        limits.progress_heartbeat
            + limits.dispatcher_pass
            + limits.one_retry
            + limits.clock_difference
            + Duration::from_secs(1)
    }

    /// E2's threshold at `now_ms`, `now − oplog retention + margin`, by the test's own arithmetic over `limits`.
    fn threshold_of(limits: &Limits, now_ms: u64) -> Hlc {
        let ms = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
        Hlc::new(
            now_ms.saturating_sub(ms(limits.oplog_retention)).saturating_add(ms(margin_of(limits))),
            0,
        )
    }

    /// Limits under which the margin is 1 s (the heartbeat, the pass, the retry and the difference all 0), and the oplog
    /// retention is `retention`: every pass records, and E2's threshold is `now − retention + 1 s`.
    fn e2_limits(retention: Duration) -> Limits {
        Limits {
            progress_heartbeat: Duration::ZERO,
            dispatcher_pass: Duration::ZERO,
            one_retry: Duration::ZERO,
            clock_difference: Duration::ZERO,
            oplog_retention: retention,
            ..Limits::default()
        }
    }

    /// Limits under which E2's threshold is the fixed stamp `(at_ms, 0)`, whatever the clock reads. The oplog
    /// retention is longer than the age of any clock, so `now - retention` is 0 at every `now`, and the margin carries
    /// the stamp: it is 1 s over the clock difference (the heartbeat, the pass and the retry are 0), so the clock
    /// difference is `at_ms` less 1 s. Every pass records (the heartbeat is 0). Asserted here: the threshold is
    /// `(at_ms, 0)` at the clock now and an hour on, so that no delay of a slow machine can move it between a premise
    /// and a pass.
    fn limits_with_threshold_at(at_ms: u64) -> Limits {
        let limits = Limits {
            clock_difference: Duration::from_millis(at_ms.saturating_sub(1_000)),
            ..e2_limits(Duration::from_millis(u64::MAX))
        };
        let now = kimmy_storage::physical_now_ms();
        assert!(
            at_ms >= 1_000
                && threshold_of(&limits, now) == Hlc::new(at_ms, 0)
                && threshold_of(&limits, now + 3_600_000) == Hlc::new(at_ms, 0),
            "premise: the threshold is the one stamp {at_ms} at every reading of the clock"
        );
        limits
    }

    /// A HAND-STAMPED insert of `{ _id: id }` into `shop.<collection>`, of `origin` at `(wall_ms, 0)`, applied on `state`
    /// as a peer's entry is. PREMISE: `state` applied it. Its entry.
    fn a_stamped(
        state: &SharedState,
        collection: &str,
        origin: NodeId,
        wall_ms: u64,
        id: i64,
    ) -> OplogEntry {
        let meta = state.engine.get_collection("shop", collection).unwrap();
        let entry = OplogEntry {
            stamp: Stamp::new(Hlc::new(wall_ms, 0), origin, Epoch::ZERO),
            kind: OpKind::Insert,
            collection: meta.id,
            doc_id: Some(DocId::Int64(id)),
            body: Some(bson::serialize_to_vec(&bson::doc! { "_id": id }).unwrap()),
            meta: None,
        };
        the_same_entry_on(state, collection, &entry);
        entry
    }

    /// `state` applies `entry`, of `shop.<collection>`, as a peer's entry. PREMISE: it is applied.
    fn the_same_entry_on(state: &SharedState, collection: &str, entry: &OplogEntry) {
        let meta = state.engine.get_collection("shop", collection).unwrap();
        assert!(
            state.engine.apply_remote(&meta, entry).unwrap()
                && state.engine.has_oplog_entry(&entry.stamp).unwrap(),
            "premise: the hand-stamped entry {:?} is applied and logged",
            entry.stamp
        );
    }

    /// `state`'s write of `{ _id: id }` into `shop.elsewhere`, a collection no subscription here wants: its entry.
    fn write_elsewhere(state: &SharedState, id: i64) -> OplogEntry {
        let meta = state
            .engine
            .get_collection("shop", "elsewhere")
            .or_else(|_| state.engine.create_collection("shop", "elsewhere"))
            .unwrap();
        state.engine.insert(&meta, bson::doc! { "_id": id }).unwrap();
        logged(state)
            .into_iter()
            .rfind(|e| e.collection == meta.id && e.doc_id == Some(DocId::Int64(id)))
            .expect("premise: the write elsewhere is logged")
    }

    /// The requests of `heard` that carried no event: empty deliveries.
    fn empty_requests(heard: &[Heard]) -> Vec<Heard> {
        heard.iter().filter(|h| h.events().is_empty()).cloned().collect()
    }

    /// Whether `pass` holds ONE empty delivery from `from` that the receiver accepted, and the receiver now holds its
    /// `to`.
    fn an_empty_delivery_accepted(pass: &[Heard], from: &str, receiver: &KeepingReceiver) -> bool {
        let empty = empty_requests(pass);
        empty.len() == 1
            && empty[0].status == 200
            && empty[0].answered
            && empty[0].sent_from() == Some(from)
            && empty[0].sent_to().is_some()
            && receiver.held().as_deref() == empty[0].sent_to()
    }

    /// The H of `token` (the one it carries, or its delivered vector where it carries none).
    fn h_of(subscription: &str, token: &str) -> Option<VersionVector> {
        decode_token(subscription, token).and_then(|t| t.issued).map(|i| i.h.unwrap_or(i.delivered))
    }

    /// One member, A, a keeping subscription on `shop.orders` registered with its seed, and `shop.elsewhere`, which no
    /// subscription wants. The receiver holds nothing yet.
    async fn a_member_keeping(
        subscription: &str,
    ) -> (tempfile::TempDir, SharedState, Arc<KeepingReceiver>) {
        let dir = tempfile::tempdir().unwrap();
        let a = crate::state::tests::a_state(&dir);
        a.engine.create_collection("shop", "orders").unwrap();
        a.engine.create_collection("shop", "elsewhere").unwrap();
        let (addr, receiver) = a_keeping_receiver().await;
        register_seeded(&a, subscription, hook_for(addr, true));
        a_moment();
        (dir, a, receiver)
    }

    /// A delivers what it owes (a pass under the default limits); PREMISE: the receiver accepted it, applying `ids`.
    /// The token it holds.
    async fn delivered_from_nothing(
        a: &SharedState,
        receiver: &KeepingReceiver,
        ids: &[i64],
    ) -> String {
        a_keeping_pass(a, node(0xAA), &mut Backoff::default()).await;
        let token = receiver.held().unwrap_or_else(|| {
            panic!(
                "premise: A delivered and the receiver holds A's token: {:?}",
                summary(&receiver.heard())
            )
        });
        assert_eq!(
            receiver.applied().iter().map(|e| e["documentKey"]["_id"].clone()).collect::<Vec<_>>(),
            ids.iter().map(|id| serde_json::json!(id)).collect::<Vec<_>>(),
            "premise: the receiver applied {ids:?}, from A"
        );
        token
    }

    /// WH-37 (b). One member, A, a quiet subscription: A delivers document 1 (T1); a second later A writes `x` to
    /// ANOTHER collection and passes under a heartbeat of 0. CLAIM 1: A's own record holds coverage under T1's digest,
    /// at or below A's witnessed vector, and the subscription is caught up as the fix makes it: the coverage covers
    /// every entry at or below the cap of the pass that wrote it (at or above the witnessed vector read just before
    /// that pass), and no wanted entry is owed above the token joined with it. Then the limits are set, in the test,
    /// so that E2's threshold is a fixed stamp between T1's component and the coverage's. PREMISES: the token's
    /// component is older than the threshold, and the coverage's is not. CLAIM: THE RUNNING DISPATCHER makes the empty
    /// delivery: one request with no events, from T1, accepted, and the receiver holds its `to`.
    #[tokio::test]
    async fn a_quiet_subscriptions_running_dispatcher_moves_the_token_by_an_empty_delivery() {
        let subscription = "wh_1c_37b";
        let (_dir, a, receiver) = a_member_keeping(subscription).await;
        write_of(&a, 1, "a");
        let t1 = delivered_from_nothing(&a, &receiver, &[1]).await;
        std::thread::sleep(Duration::from_secs(1));
        let x = write_elsewhere(&a, 1);
        let before = a.engine.witnessed_vector().unwrap();
        let at = receiver.heard().len();
        a_pass_under(&a, node(0xAA), &mut Backoff::default(), every_pass_records()).await;
        assert!(
            receiver.heard().len() == at,
            "premise: the quiet pass sends nothing: {:?}",
            summary(&receiver.heard()[at..])
        );

        let coverage = own_coverage(&a, subscription);
        let witnessed = a.engine.witnessed_vector().unwrap();
        let token = held_vector(&receiver, subscription).expect("premise: the receiver holds T1");
        let caught_up = coverage.as_ref().is_some_and(|(of, through)| {
            let mut joined = token.clone();
            joined.merge(through);
            *of == token_digest(&t1)
                && through.iter().all(|(origin, hlc)| witnessed.get(origin) >= hlc)
                && before.iter().all(|(origin, hlc)| through.get(origin) >= hlc)
                && logged(&a)
                    .iter()
                    .filter(|e| e.collection == orders_id())
                    .all(|e| joined.get(e.stamp.origin()) >= e.stamp.hlc)
        });
        assert!(
            caught_up,
            "CLAIM 1: A's own record holds coverage under T1's digest ({}), at or below A's witnessed vector, covering \
             every entry at or below its pass's cap, and nothing wanted is owed: {coverage:?}",
            token_digest(&t1)
        );

        let own = a.engine.origin();
        let (_, through) = coverage.unwrap();
        let mid = (token.get(own).wall_ms + x.stamp.hlc.wall_ms) / 2;
        let limits = limits_with_threshold_at(mid);
        let threshold = threshold_of(&limits, kimmy_storage::physical_now_ms());
        assert!(
            token.get(own) < threshold && through.get(own) >= threshold,
            "premise: T1's component is older than the threshold, and the coverage's is not: T1 {:?}, coverage {:?}, \
             threshold {threshold:?}",
            token.get(own),
            through.get(own)
        );
        let at = receiver.heard().len();
        a_pass_under(&a, node(0xAA), &mut Backoff::default(), limits).await;
        assert!(
            an_empty_delivery_accepted(&receiver.heard()[at..], &t1, &receiver),
            "CLAIM: the running dispatcher makes the empty delivery, from T1, and the receiver holds its `to`: {:?}",
            summary(&receiver.heard()[at..])
        );
    }

    /// WH-37 (b), the early-`continue` leg (a world that reaches the early `continue` with E2 due). M, another member, is
    /// made first, and B takes M's own entries (its start-up writes) before it writes, so the token B issues names M's
    /// origin (PREMISE: T names M's origin; a token that named nothing for M would make an empty delivery due on M's own
    /// first pass, which records no coverage). B delivers document 1 from nothing (T, B's OWN token); the record write
    /// that follows is B's last entry. M takes B's own entries, and passes under a heartbeat of 0: its first pass, from T
    /// (a token M did not issue), finds nothing wanted. CLAIM 1: M's own record holds coverage under T's digest, and it
    /// covers B's record write. B then takes M's progress records by a ONE-COLLECTION page, so B holds M's record as
    /// state and its witnessed vector does not hold M's write of it. PREMISES: B holds M's coverage; T joined with it
    /// covers B's witnessed vector (B's next pass is caught up at its cap: the early `continue`); T's component at B is
    /// older than the threshold under the limits set; the coverage is above it there. CLAIM: B's pass sends the empty
    /// delivery, from T, accepted, and the receiver holds its `to`.
    #[tokio::test]
    async fn a_caught_up_subscription_whose_token_is_old_is_sent_the_empty_delivery_at_the_early_continue()
     {
        let subscription = "wh_1c_37b2";
        let (_dir, b, receiver) = a_member_keeping(subscription).await;
        let dir_m = tempfile::tempdir().unwrap();
        let m = crate::state::tests::a_state(&dir_m);
        b.engine.apply_batch(&own_logged(&m)).unwrap();
        write_of(&b, 1, "b");
        let t = delivered_from_nothing(&b, &receiver, &[1]).await;
        let m_origin = m.engine.origin();
        assert!(
            held_vector_of(subscription, &t).is_some_and(|t| t.get(m_origin) > Hlc::ZERO),
            "premise: T names M's origin"
        );
        let record_write = logged(&b).pop().expect("premise: B's log is not empty");
        assert!(
            record_write.collection == progress_collection(&b).unwrap().id,
            "premise: B's last entry is its record write: {:?}",
            record_write.collection
        );

        m.engine.apply_batch(&own_logged(&b)).unwrap();
        let at = receiver.heard().len();
        a_pass_under(&m, node(0xCC), &mut Backoff::default(), every_pass_records()).await;
        assert!(
            receiver.heard().len() == at,
            "premise: M's pass sends nothing: {:?}",
            summary(&receiver.heard()[at..])
        );
        let coverage = own_coverage(&m, subscription);
        let b_origin = b.engine.origin();
        assert!(
            coverage.as_ref().is_some_and(|(of, through)| {
                *of == token_digest(&t) && through.get(b_origin) >= record_write.stamp.hlc
            }),
            "CLAIM 1: M's own record holds coverage under T's digest ({}), covering B's record write: {coverage:?}",
            token_digest(&t)
        );

        by_pages(&b, &m, progress_collection(&m).unwrap().id);
        let (_, through) = coverage.unwrap();
        assert_eq!(
            coverage_in(&b, subscription, &m).map(|c| c.1),
            Some(through.clone()),
            "premise: B holds M's record, with its coverage"
        );
        let token = held_vector(&receiver, subscription).expect("premise: the receiver holds T");
        let mut joined = token.clone();
        joined.merge(&through);
        let witnessed = b.engine.witnessed_vector().unwrap();
        assert!(
            joined.meet(&witnessed).behind(&witnessed).is_none(),
            "premise: T joined with M's coverage covers B's witnessed vector, so B's pass is caught up at its cap: \
             joined {joined:?}, witnessed {witnessed:?}"
        );
        let limits = e2_limits(Duration::from_secs(1));
        let threshold = threshold_of(&limits, kimmy_storage::physical_now_ms());
        assert!(
            token.get(b_origin) < threshold && through.get(b_origin) > token.get(b_origin),
            "premise: T's component at B is older than the threshold ({threshold:?}), and the coverage is above it: \
             T {:?}, coverage {:?}",
            token.get(b_origin),
            through.get(b_origin)
        );
        let at = receiver.heard().len();
        a_pass_under(&b, node(0xBB), &mut Backoff::default(), limits).await;
        assert!(
            an_empty_delivery_accepted(&receiver.heard()[at..], &t, &receiver),
            "CLAIM: B's pass sends the empty delivery, from T, and the receiver holds its `to`: {:?}",
            summary(&receiver.heard()[at..])
        );
    }

    /// WH-37 (a), a GREEN pin. A delivers document 1 (T1); B takes A's own entries as they stand then. A delivers
    /// document 2 (T2), the NEWER token; B takes only document 2's entry, and holds none of A's later records. B's
    /// retention removes every entry older than B's own start-up writes, which T2 does not name (no member of B's origin
    /// reached A). PREMISES: B has collected past T1's vector; at every origin, B's collected record, capped at B's
    /// witnessed vector, is at or below T2's vector. B passes, three times. CLAIMS: no `EventsNotRetained` is applied
    /// (one refused `412` from T1 is allowed), and the newer token is planned from; then B writes document 3, and it is
    /// the next body applied.
    #[tokio::test]
    async fn a_member_that_never_heard_of_the_newer_token_gives_the_receiver_no_read_again_it_accepts()
     {
        let subscription = "wh_1c_37a";
        let (_dir, a, receiver) = a_member_keeping(subscription).await;
        write_of(&a, 1, "a");
        let t1 = delivered_from_nothing(&a, &receiver, &[1]).await;
        let old_records = own_logged(&a);
        a_moment();
        let two = write_of(&a, 2, "a");
        a_keeping_pass(&a, node(0xAA), &mut Backoff::default()).await;
        let t2 = receiver.held().filter(|t2| *t2 != t1).expect("premise: A delivered 2 (T2)");

        let dir_b = tempfile::tempdir().unwrap();
        let b = crate::state::tests::a_state(&dir_b);
        b.engine.apply_batch(&old_records).unwrap();
        b.engine.apply_batch(std::slice::from_ref(&two)).unwrap();
        a_moment();
        b.engine
            .collect_garbage_at(before_its_own(&b), kimmy_storage::RetentionPolicy::new(0, 86_400))
            .unwrap();
        let collected = b.engine.oplog_collected().unwrap();
        let witnessed = b.engine.witnessed_vector().unwrap();
        let (old, newer) = (
            held_vector_of(subscription, &t1).unwrap(),
            held_vector_of(subscription, &t2).unwrap(),
        );
        assert!(
            collected.iter().any(|(origin, hlc)| hlc.min(witnessed.get(origin)) > old.get(origin)),
            "premise: B has collected past T1's vector: collected {collected:?}, T1 {old:?}"
        );
        assert!(
            collected
                .iter()
                .all(|(origin, hlc)| hlc.min(witnessed.get(origin)) <= newer.get(origin)),
            "premise: at every origin B's collected record, capped, is at or below T2's vector: collected \
             {collected:?}, T2 {newer:?}"
        );

        let at = receiver.heard().len();
        for _ in 0..3 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }
        let from_b = receiver.heard()[at..].to_vec();
        assert!(
            read_agains_applied(&receiver) == 0
                && from_b
                    .iter()
                    .filter(|h| h.status == 412)
                    .all(|h| h.sent_from() == Some(t1.as_str()))
                && place_of(&b, subscription).is_some_and(|place| place != t1),
            "CLAIM: no `EventsNotRetained` is applied (one refused `412` from T1 is allowed), and the newer token is \
             planned from: {:?}",
            summary(&from_b)
        );
        let before = receiver.applied().len();
        write_of(&b, 3, "b");
        for _ in 0..2 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }
        assert_eq!(
            receiver.applied().get(before).map(|e| e["documentKey"]["_id"].clone()),
            Some(serde_json::json!(3)),
            "CLAIM: then the next wanted write, document 3, is the next body applied: {:?}",
            summary(&receiver.heard()[at..])
        );
    }

    /// The time of `member`'s oldest own entry (its start-up writes): a retention pass run as of then removes every entry
    /// older, and none of `member`'s own. PREMISE: `member` logged one.
    fn before_its_own(member: &SharedState) -> u64 {
        own_logged(member)
            .iter()
            .map(|e| e.stamp.hlc.wall_ms)
            .min()
            .expect("premise: the member logged its own start-up writes")
    }

    /// The delivered vector of `token`, decoded.
    fn held_vector_of(subscription: &str, token: &str) -> Option<VersionVector> {
        decode_token(subscription, token).and_then(|t| t.issued).map(|i| i.delivered)
    }

    /// WH-37 (c)'s and (e)'s second half: B takes `b_takes` (A's own entries from before E2) and `quiet` (the quiet
    /// origin's entries, u among them), then a NEWER entry of the quiet origin. One retention pass, by hand, on B: it
    /// removes every entry older than B's own start-up writes, which the token does not name (no member of B's origin
    /// reached A). PREMISES: it removed u, and nothing of B's origin. B passes three times. CLAIM: the receiver ACCEPTS
    /// no `EventsNotRetained` (one refused `412` is allowed).
    async fn b_removes_u_and_takes_over(
        receiver: &KeepingReceiver,
        b_takes: &[OplogEntry],
        quiet: &[(&str, OplogEntry)],
        u: &OplogEntry,
    ) {
        let dir_b = tempfile::tempdir().unwrap();
        let b = crate::state::tests::a_state(&dir_b);
        b.engine.apply_batch(b_takes).unwrap();
        for (collection, entry) in quiet {
            the_same_entry_on(&b, collection, entry);
        }
        a_moment();
        a_stamped(&b, "elsewhere", quiet_origin(), kimmy_storage::physical_now_ms(), 199);
        a_moment();
        b.engine
            .collect_garbage_at(before_its_own(&b), kimmy_storage::RetentionPolicy::new(0, 86_400))
            .unwrap();
        assert!(
            !b.engine.has_oplog_entry(&u.stamp).unwrap()
                && b.engine.oplog_collected().unwrap().get(u.stamp.origin()) >= u.stamp.hlc,
            "premise: B's retention pass removed u"
        );
        assert_eq!(
            b.engine.oplog_collected().unwrap().get(b.engine.origin()),
            Hlc::ZERO,
            "premise: B's retention pass removed nothing of B's own origin"
        );
        let at = receiver.heard().len();
        for _ in 0..3 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }
        assert!(
            read_agains_applied(receiver) == 0,
            "CLAIM: the receiver accepts no `EventsNotRetained` (one refused `412` is allowed): {:?}",
            summary(&receiver.heard()[at..])
        );
    }

    /// WH-37 (c), THE QUIET ORIGIN. W's write T (wanted, stamped an hour ago) is delivered: the token's component for W
    /// is T. A then takes W's earlier write, stamped a day and an hour ago, and a retention pass (2 h) removes it, so
    /// the record of what was removed for W stands a day below T. W then writes u, wanted by no subscription, stamped
    /// now. PREMISES: the record removed for W stands a day below T; (storage) u is in A's oplog, above the token's
    /// component, at or below A's witnessed vector; under the limits set (retention 600 s, margin 1 s) T is older than
    /// the threshold and u is not older than `now − retention`. A passes. CLAIM: THE EMPTY DELIVERY IS ACCEPTED BEFORE
    /// the retention pass on B. Then [`b_removes_u_and_takes_over`].
    #[tokio::test]
    async fn a_quiet_origins_token_component_is_moved_before_a_takeover_removes_what_it_scanned() {
        let subscription = "wh_1c_37c";
        let dir = tempfile::tempdir().unwrap();
        let a = crate::state::tests::a_state(&dir);
        a.engine.create_collection("shop", "orders").unwrap();
        a.engine.create_collection("shop", "elsewhere").unwrap();
        let (addr, receiver) = a_keeping_receiver().await;
        register_seeded(&a, subscription, hook_for(addr, true));
        a_moment();
        let now = kimmy_storage::physical_now_ms();
        let t = a_stamped(&a, "orders", quiet_origin(), now - HOUR_MS, 20);
        let token_text = delivered_from_nothing(&a, &receiver, &[20]).await;
        let token = held_vector(&receiver, subscription).unwrap();
        // W's earlier write, a day below T, and the retention pass that removes it (T, an hour old, it keeps).
        let removed = a_stamped(&a, "elsewhere", quiet_origin(), now - DAY_MS - HOUR_MS, 100);
        a.engine
            .collect_garbage_at(
                kimmy_storage::physical_now_ms(),
                kimmy_storage::RetentionPolicy::new(2 * 3_600, 86_400),
            )
            .unwrap();
        assert!(
            !a.engine.has_oplog_entry(&removed.stamp).unwrap()
                && a.engine.has_oplog_entry(&t.stamp).unwrap(),
            "premise: retention removed W's earlier write and kept T"
        );
        let w = t.stamp.origin();
        let collected = a.engine.oplog_collected().unwrap().get(w);
        assert!(
            token.get(w) == t.stamp.hlc
                && collected >= removed.stamp.hlc
                && collected.wall_ms + DAY_MS <= t.stamp.hlc.wall_ms,
            "premise: the token's component for W is T, and the record removed for W stands a day below it: token \
             {:?}, collected {collected:?}, T {:?}",
            token.get(w),
            t.stamp
        );
        let b_takes = own_logged(&a);

        let u = a_stamped(&a, "elsewhere", quiet_origin(), kimmy_storage::physical_now_ms(), 101);
        let limits = e2_limits(Duration::from_secs(600));
        let now = kimmy_storage::physical_now_ms();
        let threshold = threshold_of(&limits, now);
        assert!(
            a.engine.has_oplog_entry(&u.stamp).unwrap()
                && u.stamp.hlc > token.get(w)
                && u.stamp.hlc <= a.engine.witnessed_vector().unwrap().get(w),
            "premise: u is in A's oplog, above the token's component, at or below A's witnessed vector"
        );
        assert!(
            t.stamp.hlc < threshold && u.stamp.hlc.wall_ms >= now.saturating_sub(600 * SECOND_MS),
            "premise: T is older than the threshold ({threshold:?}), and u is not older than `now − retention`"
        );
        let at = receiver.heard().len();
        a_pass_under(&a, node(0xAA), &mut Backoff::default(), limits).await;
        assert!(
            an_empty_delivery_accepted(&receiver.heard()[at..], &token_text, &receiver),
            "CLAIM: the empty delivery is accepted before the retention pass on B: {:?}",
            summary(&receiver.heard()[at..])
        );

        b_removes_u_and_takes_over(
            &receiver,
            &b_takes,
            &[("orders", t), ("elsewhere", u.clone())],
            &u,
        )
        .await;
    }

    /// WH-37 (d), THE MARGIN's TERMS, a leg at the threshold. The limits set the pass, the retry and the clock
    /// difference to 60 s each (far above the test's run), the heartbeat to 0, and keep the default retention of 24 h:
    /// the margin is 181 s. W's write T, wanted, is hand-stamped 30 s past the threshold, and delivered; then W writes
    /// u, wanted by none, stamped now. PREMISES, asserted: the three terms; the margin; T's age (past the threshold by
    /// less than the smallest of the three terms); u is in A's oplog, above the token's component, at or below A's
    /// witnessed vector. CLAIM: THIS PASS SENDS THE EMPTY DELIVERY.
    #[tokio::test]
    async fn a_token_component_just_past_the_threshold_is_moved_by_an_empty_delivery() {
        let subscription = "wh_1c_37d";
        let (_dir, a, receiver) = a_member_keeping(subscription).await;
        let limits = Limits {
            progress_heartbeat: Duration::ZERO,
            dispatcher_pass: Duration::from_secs(60),
            one_retry: Duration::from_secs(60),
            clock_difference: Duration::from_secs(60),
            ..Limits::default()
        };
        let threshold = threshold_of(&limits, kimmy_storage::physical_now_ms());
        let t = a_stamped(&a, "orders", quiet_origin(), threshold.wall_ms - 30 * SECOND_MS, 20);
        let token_text = delivered_from_nothing(&a, &receiver, &[20]).await;
        let token = held_vector(&receiver, subscription).unwrap();
        let w = t.stamp.origin();
        let u = a_stamped(&a, "elsewhere", quiet_origin(), kimmy_storage::physical_now_ms(), 101);

        let smallest = limits.dispatcher_pass.min(limits.one_retry).min(limits.clock_difference);
        assert!(
            smallest >= Duration::from_secs(60)
                && limits.progress_heartbeat.is_zero()
                && limits.oplog_retention == Duration::from_secs(24 * 60 * 60)
                && margin_of(&limits) == Duration::from_secs(181),
            "premise: the three terms are 60 s each, the heartbeat 0, the retention 24 h, and the margin 181 s"
        );
        let threshold = threshold_of(&limits, kimmy_storage::physical_now_ms());
        let past = threshold.wall_ms.saturating_sub(token.get(w).wall_ms);
        assert!(
            token.get(w) == t.stamp.hlc
                && token.get(w) < threshold
                && u128::from(past) < smallest.as_millis(),
            "premise: T is past the threshold ({threshold:?}) by less than the smallest term: by {past} ms"
        );
        assert!(
            a.engine.has_oplog_entry(&u.stamp).unwrap()
                && u.stamp.hlc > token.get(w)
                && u.stamp.hlc <= a.engine.witnessed_vector().unwrap().get(w),
            "premise: u is in A's oplog, above the token's component, at or below A's witnessed vector"
        );
        let at = receiver.heard().len();
        a_pass_under(&a, node(0xAA), &mut Backoff::default(), limits).await;
        assert!(
            an_empty_delivery_accepted(&receiver.heard()[at..], &token_text, &receiver),
            "CLAIM: this pass sends the empty delivery: {:?}",
            summary(&receiver.heard()[at..])
        );
    }

    /// WH-37 (e), A NEW ORIGIN: "a token with no component for an origin counts as older than any threshold". A delivers
    /// document 1 from its seed: the token names A's origin alone. W, new to the token, writes u, wanted by no
    /// subscription, stamped now. PREMISES: the token names no component for W; every component it does name is younger
    /// than the threshold under the default limits; u is in A's oplog, the token has no component for W, and u is at or
    /// below A's witnessed vector. A passes under the default limits. CLAIM: THE EMPTY DELIVERY IS ACCEPTED BEFORE u IS
    /// REMOVED. Then [`b_removes_u_and_takes_over`], B lacking A's coverage records.
    #[tokio::test]
    async fn a_new_origins_first_write_moves_the_token_by_an_empty_delivery() {
        let subscription = "wh_1c_37e";
        let (_dir, a, receiver) = a_member_keeping(subscription).await;
        write_of(&a, 1, "a");
        let token_text = delivered_from_nothing(&a, &receiver, &[1]).await;
        let token = held_vector(&receiver, subscription).unwrap();
        let b_takes = own_logged(&a);
        let u = a_stamped(&a, "elsewhere", quiet_origin(), kimmy_storage::physical_now_ms(), 101);
        let w = u.stamp.origin();

        let threshold = threshold_of(&Limits::default(), kimmy_storage::physical_now_ms());
        assert!(
            token.iter().all(|(origin, _)| origin != w)
                && token.iter().all(|(_, hlc)| hlc >= threshold),
            "premise: the token names no component for W, and every one it names is younger than the threshold \
             ({threshold:?}): {token:?}"
        );
        assert!(
            a.engine.has_oplog_entry(&u.stamp).unwrap()
                && u.stamp.hlc <= a.engine.witnessed_vector().unwrap().get(w),
            "premise: u is in A's oplog, the token has no component for W, and u is at or below A's witnessed \
             vector"
        );
        let at = receiver.heard().len();
        a_keeping_pass(&a, node(0xAA), &mut Backoff::default()).await;
        assert!(
            an_empty_delivery_accepted(&receiver.heard()[at..], &token_text, &receiver),
            "CLAIM: the empty delivery is accepted before u is removed: {:?}",
            summary(&receiver.heard()[at..])
        );

        b_removes_u_and_takes_over(&receiver, &b_takes, &[("elsewhere", u.clone())], &u).await;
    }

    /// The limits of WH-38's later passes: the retention 1 h, the pass term 600 s and every other term 0, so the margin
    /// (601 s, and the period between empty deliveries) is below the retention and far above the test's run.
    fn wh38_limits() -> Limits {
        Limits {
            progress_heartbeat: Duration::ZERO,
            dispatcher_pass: Duration::from_secs(600),
            one_retry: Duration::ZERO,
            clock_difference: Duration::ZERO,
            oplog_retention: Duration::from_secs(3_600),
            ..Limits::default()
        }
    }

    /// WH-38, E2's guard, a GREEN guard. One member, A, a quiet subscription. W's write T, wanted, stamped an hour ago,
    /// is delivered; W then writes u, wanted by none, stamped just above T (OLD, so an empty delivery's `to` leaves W's
    /// component old). First, three passes under a heartbeat of 0 and the default limits, A writing elsewhere before
    /// each. PREMISES: the margin is below the retention; every component with something to move is younger than the
    /// threshold. Then four passes under [`wh38_limits`], with one backoff, a pass interval ([`TICK`]) apart, A writing
    /// elsewhere and W one more unwanted entry, stamped just above its last (W's backlog arriving late), before each.
    /// PREMISES: the margin is below the retention; T is older than the threshold, and the scan (u) is above it; before
    /// each later pass, W's new entry is older than the threshold and the newest at W, as A holds it (so E2 is due at
    /// every later pass, and only the period holds it to one). PREMISE, at the start and at the end: no boundary is in
    /// A's record. CLAIMS, counting EVERY request with no events: none in the first passes; at most ONE in the later
    /// passes (a period is the margin); and H is unmoved by it.
    #[tokio::test]
    async fn a_quiet_subscription_is_sent_at_most_one_empty_delivery_a_period_and_never_while_young()
     {
        let subscription = "wh_1c_38";
        let (_dir, a, receiver) = a_member_keeping(subscription).await;
        let t_ms = kimmy_storage::physical_now_ms() - HOUR_MS;
        let t = a_stamped(&a, "orders", quiet_origin(), t_ms, 20);
        delivered_from_nothing(&a, &receiver, &[20]).await;
        assert_eq!(
            read_boundary(&a, subscription).unwrap(),
            None,
            "premise: no boundary at the start"
        );
        let token = held_vector(&receiver, subscription).unwrap();
        let w = t.stamp.origin();
        a_stamped(&a, "elsewhere", quiet_origin(), t_ms + 1, 101);

        let young = every_pass_records();
        let threshold = threshold_of(&young, kimmy_storage::physical_now_ms());
        assert!(
            margin_of(&young) < young.oplog_retention
                && token.iter().all(|(_, hlc)| hlc >= threshold),
            "premise: the margin is below the retention, and every component is younger than the threshold \
             ({threshold:?}): {token:?}"
        );
        let at = receiver.heard().len();
        for id in 1..=3 {
            write_elsewhere(&a, id);
            a_pass_under(&a, node(0xAA), &mut Backoff::default(), young).await;
        }
        let first = receiver.heard()[at..].to_vec();

        let old = wh38_limits();
        let threshold = threshold_of(&old, kimmy_storage::physical_now_ms());
        assert!(
            margin_of(&old) < old.oplog_retention
                && token.get(w) < threshold
                && a.engine.witnessed_vector().unwrap().get(w) > token.get(w),
            "premise: the margin is below the retention; T is older than the threshold ({threshold:?}) and the scan is \
             above it"
        );
        let at = receiver.heard().len();
        let mut backoff = Backoff::default();
        for id in 4..=7 {
            if id > 4 {
                tokio::time::sleep(TICK).await;
            }
            write_elsewhere(&a, id);
            let backlog =
                a_stamped(&a, "elsewhere", quiet_origin(), t_ms + 1 + id.unsigned_abs(), 200 + id);
            let threshold = threshold_of(&old, kimmy_storage::physical_now_ms());
            assert!(
                backlog.stamp.hlc < threshold
                    && a.engine.witnessed_vector().unwrap().get(w) == backlog.stamp.hlc,
                "premise: W's entry before later pass {id} is older than the threshold ({threshold:?}) and the \
                 newest at W, as A holds it: {:?}",
                backlog.stamp
            );
            a_pass_under(&a, node(0xAA), &mut backoff, old).await;
        }
        let later = receiver.heard()[at..].to_vec();
        assert_eq!(
            read_boundary(&a, subscription).unwrap(),
            None,
            "premise: no boundary at the end"
        );

        assert!(
            empty_requests(&first).is_empty(),
            "CLAIM: no request with no events while every component with something to move is younger than the \
             threshold: {:?}",
            summary(&first)
        );
        let empty = empty_requests(&later);
        assert!(
            empty.len() <= 1,
            "CLAIM: at most one request with no events in a period: {:?}",
            summary(&later)
        );
        assert!(
            empty.iter().all(|h| {
                let (from, to) =
                    (h.sent_from().unwrap_or_default(), h.sent_to().unwrap_or_default());
                h_of(subscription, from).is_some()
                    && h_of(subscription, from) == h_of(subscription, to)
            }),
            "CLAIM: H is unmoved by an empty delivery: {:?}",
            summary(&later)
        );
    }

    /// WH-38's leg, AN IDLE ORIGIN, a GREEN guard. One member, A. W's write T, wanted, stamped an hour ago, is delivered,
    /// and W writes nothing more. Four passes under [`wh38_limits`], A writing elsewhere before each. PREMISES: T is
    /// older than the threshold, and the scan is not above it (A's witnessed vector at W is T's); every other component
    /// is younger; no boundary at the start or the end. CLAIM: NO REQUEST over those passes.
    #[tokio::test]
    async fn an_idle_origin_past_the_threshold_with_nothing_to_move_is_sent_nothing() {
        let subscription = "wh_1c_38i";
        let (_dir, a, receiver) = a_member_keeping(subscription).await;
        let t =
            a_stamped(&a, "orders", quiet_origin(), kimmy_storage::physical_now_ms() - HOUR_MS, 20);
        delivered_from_nothing(&a, &receiver, &[20]).await;
        assert_eq!(
            read_boundary(&a, subscription).unwrap(),
            None,
            "premise: no boundary at the start"
        );
        let token = held_vector(&receiver, subscription).unwrap();
        let w = t.stamp.origin();

        let limits = wh38_limits();
        let threshold = threshold_of(&limits, kimmy_storage::physical_now_ms());
        assert!(
            token.get(w) < threshold
                && a.engine.witnessed_vector().unwrap().get(w) == token.get(w)
                && token.iter().filter(|(origin, _)| *origin != w).all(|(_, hlc)| hlc >= threshold),
            "premise: T is older than the threshold ({threshold:?}), the scan is not above it, and every other \
             component is younger: {token:?}"
        );
        let at = receiver.heard().len();
        let mut backoff = Backoff::default();
        for id in 1..=4 {
            write_elsewhere(&a, id);
            a_pass_under(&a, node(0xAA), &mut backoff, limits).await;
        }
        assert_eq!(
            read_boundary(&a, subscription).unwrap(),
            None,
            "premise: no boundary at the end"
        );
        assert!(
            receiver.heard().len() == at,
            "CLAIM: no request over several heartbeats: {:?}",
            summary(&receiver.heard()[at..])
        );
    }

    /// WH-47 (c): the token B hands on is E2's. [`a_takeover_lacking_e`]; B writes `x` to ANOTHER collection (B's
    /// origin, of which A's token names nothing), and passes under a heartbeat of 0, with nothing wanted. PREMISES: A's
    /// token names no component for B's origin; (storage) x is in B's oplog, at or below B's witnessed vector. CLAIM 1:
    /// the receiver ACCEPTS an empty delivery from B, and holds a `to` B issued. Then A takes B's own entries.
    /// PREMISES: the token A plans from was issued by B; A holds e. CLAIM: A DELIVERS e.
    #[tokio::test]
    async fn the_token_an_empty_delivery_hands_on_lets_the_next_deliver_what_its_maker_lacked() {
        let world = a_takeover_lacking_e("wh_1c_47c", kimmy_core::MergePolicy::Document).await;
        let x = write_elsewhere(&world.b, 1);
        let a_token = world.receiver.held().unwrap_or_default();
        let token = held_vector(&world.receiver, world.subscription).unwrap_or_default();
        assert!(
            token.iter().all(|(origin, _)| origin != x.stamp.origin())
                && world.b.engine.has_oplog_entry(&x.stamp).unwrap()
                && x.stamp.hlc <= world.b.engine.witnessed_vector().unwrap().get(x.stamp.origin()),
            "premise: A's token names no component for B's origin, and x is in B's oplog under its witnessed vector"
        );
        let at = world.receiver.heard().len();
        a_pass_under(&world.b, node(0xBB), &mut Backoff::default(), every_pass_records()).await;
        let pass = world.receiver.heard()[at..].to_vec();
        let by = world
            .receiver
            .held()
            .and_then(|t| decode_token(world.subscription, &t))
            .and_then(|t| t.issued)
            .map(|issued| issued.by);
        assert!(
            an_empty_delivery_accepted(&pass, &a_token, &world.receiver)
                && by == Some(world.b.engine.origin()),
            "CLAIM 1: the receiver accepts an empty delivery from B, and holds a `to` B issued: {:?}",
            summary(&pass)
        );

        world.a.engine.apply_batch(&own_logged(&world.b)).unwrap();
        assert!(
            place_of(&world.a, world.subscription)
                .and_then(|t| decode_token(world.subscription, &t))
                .and_then(|t| t.issued)
                .is_some_and(|i| i.by == world.b.engine.origin()),
            "premise: the token A plans from was issued by B"
        );
        assert!(holds_as(&world.a, E, "e"), "premise: A holds e");
        let at = world.receiver.heard().len();
        for _ in 0..2 {
            a_keeping_pass(&world.a, node(0xAA), &mut Backoff::default()).await;
        }
        assert!(
            carries(&world.receiver.applied(), &world.e),
            "CLAIM: A delivers e: {:?}",
            summary(&world.receiver.heard()[at..])
        );
    }

    /// WH-47 (e): the same for a pass that records COVERAGE and delivers nothing, A planning with it.
    /// [`a_takeover_lacking_e`]; B sends u, accepted ([`b_sends_u`]). W then replaces e with f, and B takes
    /// `shop.orders` by a one-collection page, so it holds f under `Hold`, above its witnessed vector, and its log holds
    /// f and not e (WH-52 (e)'s held construction). B writes `x` to ANOTHER collection and passes under a heartbeat of 0.
    /// PREMISES: u accepted, and the receiver holds a token B issued; every component of it is younger than the
    /// threshold under the default limits (no E2 is due); B holds f above its witnessed vector, and its log holds f and
    /// not e; the window starts at or below f; the pass sends nothing. CLAIM 1: B's own record holds coverage under the
    /// digest of the receiver's token, at or below B's witnessed vector at every origin. Then A takes B's own entries.
    /// PREMISES: the token A plans from was issued by B; A holds e. CLAIM: A, PLANNING WITH IT, DELIVERS e.
    #[tokio::test]
    async fn the_coverage_a_member_lacking_a_change_records_lets_the_next_deliver_it() {
        let world = a_takeover_lacking_e("wh_1c_47e", kimmy_core::MergePolicy::Document).await;
        let (u, pass) =
            b_sends_u(&world.b, &world.receiver, world.subscription, &mut Backoff::default()).await;
        let held = world.receiver.held().unwrap_or_default();
        assert!(
            u_accepted(&pass, &u)
                && decode_token(world.subscription, &held)
                    .and_then(|t| t.issued)
                    .is_some_and(|i| i.by == world.b.engine.origin()),
            "premise: u is accepted, and the receiver holds a token B issued: {:?}",
            summary(&pass)
        );
        let token = held_vector(&world.receiver, world.subscription).unwrap_or_default();
        let threshold = threshold_of(&Limits::default(), kimmy_storage::physical_now_ms());
        assert!(
            token.iter().all(|(_, hlc)| hlc >= threshold),
            "premise: every component of B's token is younger than the threshold ({threshold:?}): {token:?}"
        );
        a_moment();
        let on_w = world.w.engine.get_collection("shop", "orders").unwrap();
        world
            .w
            .engine
            .replace(&on_w, &DocId::Int64(E), bson::doc! { "_id": E, "v": "f" }, false)
            .unwrap();
        let f = newest_of(&world.w, E);
        by_pages(&world.b, &world.w, orders_id());
        let witnessed = world.b.engine.witnessed_vector().unwrap();
        let (o, own) = (world.e.stamp.origin(), world.b.engine.origin());
        assert!(
            witnessed.get(o) < world.e.stamp.hlc
                && witnessed.get(o) < f.stamp.hlc
                && holds_as(&world.b, E, "f"),
            "premise: B holds document 5 as f wrote it, its witnessed vector lacks e, and f stands above it"
        );
        assert!(
            world.b.engine.oplog_entry(&f.stamp).unwrap().is_some()
                && world.b.engine.oplog_entry(&world.e.stamp).unwrap().is_none(),
            "premise: B's log holds f (under `Hold`) and not e"
        );
        write_elsewhere(&world.b, 1);
        let witnessed = world.b.engine.witnessed_vector().unwrap();
        assert!(
            token.get(own) < f.stamp.hlc && witnessed.get(own) > token.get(own),
            "premise: the window starts at or below f: the token's component at B's origin is below f, and behind B's \
             witnessed vector: token {:?}, witnessed {:?}, f {:?}",
            token.get(own),
            witnessed.get(own),
            f.stamp
        );
        let at = world.receiver.heard().len();
        a_pass_under(&world.b, node(0xBB), &mut Backoff::default(), every_pass_records()).await;
        assert!(
            world.receiver.heard().len() == at,
            "premise: the pass sends nothing: {:?}",
            summary(&world.receiver.heard()[at..])
        );
        let coverage = own_coverage(&world.b, world.subscription);
        let witnessed = world.b.engine.witnessed_vector().unwrap();
        assert!(
            coverage.as_ref().is_some_and(|(of, through)| {
                *of == token_digest(&held)
                    && through.iter().all(|(origin, hlc)| witnessed.get(origin) >= hlc)
            }),
            "CLAIM 1: B's own record holds coverage under the receiver's token's digest ({}), at or below B's \
             witnessed vector: {coverage:?}",
            token_digest(&held)
        );

        world.a.engine.apply_batch(&own_logged(&world.b)).unwrap();
        assert!(
            place_of(&world.a, world.subscription)
                .and_then(|t| decode_token(world.subscription, &t))
                .and_then(|t| t.issued)
                .is_some_and(|i| i.by == world.b.engine.origin()),
            "premise: the token A plans from was issued by B"
        );
        assert!(holds_as(&world.a, E, "e"), "premise: A holds e");
        let at = world.receiver.heard().len();
        for _ in 0..2 {
            a_keeping_pass(&world.a, node(0xAA), &mut Backoff::default()).await;
        }
        assert!(
            carries(&world.receiver.applied(), &world.e),
            "CLAIM: A, planning with B's coverage, delivers e: {:?}",
            summary(&world.receiver.heard()[at..])
        );
    }

    /// WH-52 (e), a GREEN pin. The held world of [`a_change_held_above_the_cap`], built with a GAP so that the token's
    /// components can stand on either side of a threshold: W makes `shop.orders`; B takes its creation, and the keeping
    /// subscription is registered on B; W writes w0 (document 10), which B takes. Two seconds later B writes u (document
    /// 3, B's origin) and delivers w0 and u from nothing. Then W writes e (document 7) and f (its replace), and B takes
    /// document 7 by a ONE-COLLECTION page, so it holds f under `Hold`, above its cap, and never sees e. The limits set
    /// the threshold at a fixed stamp half a second after w0 (see [`limits_with_threshold_at`]). PREMISES: B holds f
    /// above its witnessed vector, and its log holds f and not e; the window starts at or below f (the token's component
    /// at B's origin, below f, is behind B's witnessed vector); the HELD ORIGIN's token component is PAST the threshold,
    /// and B's is YOUNGER. CLAIM: NO EMPTY DELIVERY over three passes. Witness, in the same test: B writes document 9
    /// (B's origin, under its cap), and it is the next body.
    #[tokio::test]
    async fn an_entry_held_above_the_cap_at_an_old_component_moves_no_token() {
        let subscription = "wh_1c_52e";
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let (w, b) =
            (crate::state::tests::a_state(&dirs[0]), crate::state::tests::a_state(&dirs[1]));
        let on_w = w.engine.create_collection("shop", "orders").unwrap();
        b.engine.apply_batch(&creations(&w)).unwrap();
        let (addr, receiver) = a_keeping_receiver().await;
        register_seeded(&b, subscription, hook_for(addr, true));
        a_moment();
        let w0 = write_of(&w, 10, "w0");
        let through_w0: Vec<_> = logged(&w).into_iter().filter(|x| x.stamp <= w0.stamp).collect();
        b.engine.apply_batch(&through_w0).unwrap();
        std::thread::sleep(Duration::from_secs(2));
        let u = write_of(&b, U, "u");
        a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        assert!(
            u_accepted(&receiver.heard(), &u)
                && receiver.applied().iter().any(|e| e["documentKey"]["_id"] == 10),
            "premise: B delivered w0 and u, accepted: {:?}",
            summary(&receiver.heard())
        );
        a_moment();
        let e = write_of(&w, HELD, "e");
        a_moment();
        w.engine
            .replace(&on_w, &DocId::Int64(HELD), bson::doc! { "_id": HELD, "v": "f" }, false)
            .unwrap();
        let f = newest_of(&w, HELD);
        by_pages(&b, &w, orders_id());

        let witnessed = b.engine.witnessed_vector().unwrap();
        let (o, own) = (e.stamp.origin(), b.engine.origin());
        assert!(
            witnessed.get(o) < e.stamp.hlc
                && witnessed.get(o) < f.stamp.hlc
                && holds_as(&b, HELD, "f"),
            "premise: B holds document 7 as f wrote it, its witnessed vector lacks e, and f stands above it"
        );
        assert!(
            b.engine.oplog_entry(&f.stamp).unwrap().is_some()
                && b.engine.oplog_entry(&e.stamp).unwrap().is_none(),
            "premise: B's log holds f (under `Hold`) and not e"
        );
        let token =
            held_vector(&receiver, subscription).expect("premise: the receiver holds B's token");
        assert!(
            token.get(own) < f.stamp.hlc && witnessed.get(own) > token.get(own),
            "premise: the window starts at or below f: the token's component at B's origin is below f, and behind B's \
             witnessed vector: token {:?}, witnessed {:?}, f {:?}",
            token.get(own),
            witnessed.get(own),
            f.stamp
        );
        let target = token.get(o).wall_ms + 500;
        let limits = limits_with_threshold_at(target);
        let threshold = threshold_of(&limits, kimmy_storage::physical_now_ms());
        assert!(
            token.get(o) < threshold && token.get(own) >= threshold,
            "premise: the held origin's token component is past the threshold ({threshold:?}), and B's is younger: \
             {token:?}"
        );
        let at = receiver.heard().len();
        let mut backoff = Backoff::default();
        for _ in 0..3 {
            a_pass_under(&b, node(0xBB), &mut backoff, limits).await;
        }
        assert!(
            empty_requests(&receiver.heard()[at..]).is_empty(),
            "CLAIM: no empty delivery is made over several heartbeats: {:?}",
            summary(&receiver.heard()[at..])
        );
        let before = receiver.applied().len();
        write_of(&b, W, "w");
        for _ in 0..2 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }
        assert_eq!(
            receiver.applied().get(before).map(|e| e["documentKey"]["_id"].clone()),
            Some(serde_json::json!(W)),
            "CLAIM (the witness): a later wanted insert under the cap, of B's origin, is the next body: {:?}",
            summary(&receiver.heard()[at..])
        );
    }

    /// WH-52 (h): the cap of the pass that reads no window, where the scan is the token's coverage. W makes
    /// `shop.orders`, and B takes its creation only; W writes e (document 5), which A takes. Two seconds later B writes
    /// `b0` to ANOTHER collection, which A takes, so the token names B's origin. A registers the keeping subscription
    /// with its seed, writes document 1 and delivers it: the receiver holds T, A's. W writes `e2` to a third collection,
    /// which A takes, and A passes under a heartbeat of 0. PREMISES: T is A's, at or above e at o (W's origin) and at or
    /// above b0 at B's; every component of T is younger than the threshold, and T names every origin A has witnessed (no
    /// E2 is due on A); A's pass sends nothing. CLAIM 1: A's own record holds coverage under T's digest, at or above e2
    /// at o, above T there. Then B takes A's own entries up to T's component at A's origin (not A's record writes after
    /// the delivery), and the progress collection by a ONE-COLLECTION page, so it holds A's record (its coverage of T)
    /// as state, under `Hold`, with no grant. PREMISES: B holds A's record as A does (the page of a system collection is
    /// taken); B's belief names T; B's witnessed vector at o is below e, and B holds T's H; nothing is behind (T is at
    /// or above B's witnessed vector at every origin). The limits set the threshold at a fixed stamp half a second after
    /// T's component at o (see [`limits_with_threshold_at`]). PREMISE: T's component at o is past the threshold, and
    /// every other is younger. B passes once. CLAIM 2: NO EMPTY DELIVERY is made from the coverage held above B's cap.
    #[tokio::test]
    async fn a_coverage_held_above_the_cap_at_an_old_component_moves_no_token() {
        let subscription = "wh_1c_52h";
        let dirs = [
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        ];
        let (w, a, b) = (
            crate::state::tests::a_state(&dirs[0]),
            crate::state::tests::a_state(&dirs[1]),
            crate::state::tests::a_state(&dirs[2]),
        );
        w.engine.create_collection("shop", "orders").unwrap();
        b.engine.apply_batch(&creations(&w)).unwrap();
        let e = write_of(&w, E, "e");
        a.engine.apply_batch(&logged(&w)).unwrap();
        std::thread::sleep(Duration::from_secs(2));
        let b0 = write_elsewhere(&b, 1);
        a.engine.apply_batch(&own_logged(&b)).unwrap();
        let (addr, receiver) = a_keeping_receiver().await;
        register_seeded(&a, subscription, hook_for(addr, true));
        a_moment();
        write_of(&a, 1, "a");
        a_keeping_pass(&a, node(0xAA), &mut Backoff::default()).await;
        let t = receiver.held().unwrap_or_default();
        let token = held_vector(&receiver, subscription).unwrap_or_default();
        let (o, own_a, own_b) = (e.stamp.origin(), a.engine.origin(), b.engine.origin());
        assert!(
            decode_token(subscription, &t).and_then(|t| t.issued).is_some_and(|i| i.by == own_a)
                && token.get(o) >= e.stamp.hlc
                && token.get(own_b) >= b0.stamp.hlc,
            "premise: the receiver holds T, A's, at or above e at o and at or above b0 at B's origin: {:?}",
            summary(&receiver.heard())
        );

        a_moment();
        let other = w.engine.create_collection("shop", "other").unwrap();
        w.engine.insert(&other, bson::doc! { "_id": 1i64 }).unwrap();
        let e2 = logged(&w).pop().expect("premise: W's write to a third collection is logged");
        let above_e: Vec<_> = logged(&w).into_iter().filter(|x| x.stamp > e.stamp).collect();
        a.engine.apply_batch(&above_e).unwrap();
        let threshold = threshold_of(&every_pass_records(), kimmy_storage::physical_now_ms());
        let witnessed_a = a.engine.witnessed_vector().unwrap();
        assert!(
            token.iter().all(|(_, hlc)| hlc >= threshold)
                && witnessed_a.iter().all(|(origin, _)| token.get(origin) > Hlc::ZERO),
            "premise: every component of T is younger than the threshold ({threshold:?}), and T names every origin A \
             has witnessed, so no E2 is due on A: T {token:?}, witnessed {witnessed_a:?}"
        );
        let at = receiver.heard().len();
        a_pass_under(&a, node(0xAA), &mut Backoff::default(), every_pass_records()).await;
        assert!(
            receiver.heard().len() == at,
            "premise: A's pass sends nothing: {:?}",
            summary(&receiver.heard()[at..])
        );
        let coverage = own_coverage(&a, subscription);
        assert!(
            coverage.as_ref().is_some_and(|(of, through)| {
                *of == token_digest(&t)
                    && through.get(o) >= e2.stamp.hlc
                    && e2.stamp.hlc > token.get(o)
            }),
            "CLAIM 1: A's own record holds coverage under T's digest ({}), at or above e2 at o, above T there: \
             {coverage:?}",
            token_digest(&t)
        );

        let upto = token.get(own_a);
        let before: Vec<_> = own_logged(&a).into_iter().filter(|x| x.stamp.hlc <= upto).collect();
        b.engine.apply_batch(&before).unwrap();
        let progress = a.engine.get_collection(WEBHOOKS_DB, PROGRESS_COLLECTION).unwrap();
        by_pages(&b, &a, progress.id);
        let record = DocId::String(format!("{subscription}:{}", a.engine.node_id()));
        let read = |s: &SharedState| {
            s.engine
                .get_collection(WEBHOOKS_DB, PROGRESS_COLLECTION)
                .ok()
                .and_then(|meta| s.engine.get(&meta, &record).unwrap())
        };
        assert!(
            read(&b).is_some() && read(&b) == read(&a),
            "premise: B holds A's record as A does (the page of the progress collection is taken): {:?}",
            read(&b)
        );
        assert_eq!(
            place_of(&b, subscription).as_deref(),
            Some(t.as_str()),
            "premise: B's belief names T"
        );
        let witnessed = b.engine.witnessed_vector().unwrap();
        let h = decode_token(subscription, &t)
            .and_then(|t| t.issued)
            .and_then(|i| i.h)
            .unwrap_or_default();
        assert!(
            witnessed.get(o) < e.stamp.hlc
                && h.iter().all(|(origin, hlc)| witnessed.get(origin) >= hlc),
            "premise: B's witnessed vector at o is below e, and B holds T's H: witnessed {witnessed:?}, H {h:?}"
        );
        assert!(
            witnessed.iter().all(|(origin, hlc)| token.get(origin) >= hlc),
            "premise: nothing is behind: T is at or above B's witnessed vector at every origin: T {token:?}, \
             witnessed {witnessed:?}"
        );

        let target = token.get(o).wall_ms + 500;
        let limits = limits_with_threshold_at(target);
        let threshold = threshold_of(&limits, kimmy_storage::physical_now_ms());
        assert!(
            token.get(o) < threshold
                && token.iter().filter(|(origin, _)| *origin != o).all(|(_, hlc)| hlc >= threshold),
            "premise: T's component at o is past the threshold ({threshold:?}), and every other is younger: \
             {token:?}"
        );
        let at = receiver.heard().len();
        a_pass_under(&b, node(0xBB), &mut Backoff::default(), limits).await;
        assert!(
            empty_requests(&receiver.heard()[at..]).is_empty(),
            "CLAIM 2: no empty delivery is made from a coverage held above the cap: {:?}",
            summary(&receiver.heard()[at..])
        );
    }

    /// WH-27, a write in between, THE COVERAGE HALF, beside the belief half. [`a_takeover`] with, on W after document 1:
    /// 64 wanted inserts (documents 100 on), then 600 writes to ANOTHER collection (more than two whole windows, `BATCH *
    /// 4` = 256, of nothing wanted: the cut pass's window ends some 190 into them, and to1 is carried to its end), then
    /// the older and the newer write of document 7. B writes one entry to the other collection before its takeover pass,
    /// so its cap holds its own origin and to1 names it (a token that lacks an origin is moved by E2 at once, which this
    /// row is not about). B's takeover pass is cut short and accepted (to1). PREMISES: the cut, on the wire; to1 names B's
    /// origin; B's belief names to1; B's record holds a boundary. B's next pass runs under a heartbeat of 0: its window
    /// holds nothing wanted. PREMISE: it sends nothing. CLAIMS: (1) a heartbeat writes coverage into B's record, under
    /// to1's digest; (2) that write keeps the boundary. Then B is RESTARTED, and
    /// [`the_older_write_was_never_applied_and_the_next_is`].
    #[tokio::test]
    async fn a_coverage_write_between_the_cut_batch_and_a_restart_keeps_the_boundary() {
        let world = a_takeover("wh_n2_27s4", |w| {
            let on_w = w.engine.get_collection("shop", "orders").unwrap();
            for id in 100..164 {
                w.engine.insert(&on_w, bson::doc! { "_id": id }).unwrap();
            }
            for id in 0..600 {
                write_elsewhere(w, id);
            }
            w.engine.insert(&on_w, bson::doc! { "_id": X, "v": "older" }).unwrap();
            w.engine
                .replace(&on_w, &DocId::Int64(X), bson::doc! { "_id": X, "v": "newer" }, false)
                .unwrap();
        })
        .await;
        write_elsewhere(&world.b, 9_000);
        let at = world.receiver.heard().len();
        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        let to_1 = cut_and_accepted(&world.receiver.heard()[at..]);
        assert!(
            held_vector_of(world.subscription, &to_1)
                .is_some_and(|to1| to1.get(world.b.engine.origin()) > Hlc::ZERO),
            "premise: to1 names B's origin"
        );
        assert_eq!(
            place_of(&world.b, world.subscription).as_deref(),
            Some(to_1.as_str()),
            "premise: the cut pass was recorded: B's belief names to1"
        );
        let boundary = read_boundary(&world.b, world.subscription).unwrap();
        assert!(boundary.is_some(), "premise: B's record holds a boundary");

        let at = world.receiver.heard().len();
        a_pass_under(&world.b, node(0xBB), &mut Backoff::default(), every_pass_records()).await;
        assert!(
            world.receiver.heard().len() == at,
            "premise: the pass after the cut sends nothing: {:?}",
            summary(&world.receiver.heard()[at..])
        );
        let coverage = own_coverage(&world.b, world.subscription);
        assert!(
            coverage.as_ref().is_some_and(|(of, _)| *of == token_digest(&to_1)),
            "CLAIM 1: a heartbeat writes coverage into B's record, under to1's digest ({}): {coverage:?}",
            token_digest(&to_1)
        );
        assert_eq!(
            read_boundary(&world.b, world.subscription).unwrap(),
            boundary,
            "CLAIM 2: the coverage write keeps the boundary"
        );

        let b = restarted(world.b);
        for _ in 0..3 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }
        the_older_write_was_never_applied_and_the_next_is(&b, &world.receiver).await;
    }

    /// W18-walk: a pass whose window stopped short of the cap is coverage-stale whatever the member last wrote, so it
    /// records coverage that pass; only a window that reached the cap waits for the heartbeat. One member, A, a quiet
    /// keeping subscription, at the DEFAULT limits: A delivers document 1 (T1), then writes 1,000 entries to ANOTHER
    /// collection, then document 2. PREMISES: the unwanted run is more than three windows (`BATCH * 4` = 256 each); the
    /// heartbeat is the default 60 s; the receiver holds T1. A passes six times, one backoff, well inside a heartbeat.
    /// CLAIM: document 2 is the next body applied: the run is walked a window a pass, not a window a heartbeat.
    #[tokio::test]
    async fn a_quiet_subscription_behind_a_long_unwanted_run_delivers_within_a_few_passes_at_the_default_heartbeat()
     {
        const RUN: i64 = 1_000;
        const _: () = assert!(
            RUN as usize > 3 * BATCH * 4,
            "premise: the unwanted run is more than three windows"
        );
        let subscription = "wh_1c_w18w";
        let (_dir, a, receiver) = a_member_keeping(subscription).await;
        write_of(&a, 1, "a");
        let t1 = delivered_from_nothing(&a, &receiver, &[1]).await;
        let elsewhere = a.engine.get_collection("shop", "elsewhere").unwrap();
        for id in 0..RUN {
            a.engine.insert(&elsewhere, bson::doc! { "_id": id }).unwrap();
        }
        write_of(&a, 2, "a");
        let limits = Limits::default();
        assert_eq!(
            limits.progress_heartbeat,
            Duration::from_secs(60),
            "premise: the heartbeat is the default 60 s"
        );
        assert_eq!(receiver.held().as_deref(), Some(t1.as_str()), "premise: the receiver holds T1");
        let before = receiver.applied().len();
        let mut backoff = Backoff::default();
        for _ in 0..6 {
            a_pass_under(&a, node(0xAA), &mut backoff, limits).await;
        }
        assert_eq!(
            receiver.applied().get(before).map(|e| e["documentKey"]["_id"].clone()),
            Some(serde_json::json!(2)),
            "CLAIM: within six passes at the default heartbeat, document 2 is the next body applied: {:?}",
            summary(&receiver.heard())
        );
    }

    /// W18-walk, THE FIRST DELIVERY: the same walk for a subscription whose receiver holds no token yet. One member, A, a keeping
    /// subscription registered with its seed, then 1,000 entries written to ANOTHER collection, then document 2. PREMISES: the unwanted
    /// run is more than three windows (`BATCH * 4` = 256 each); the receiver holds nothing and has heard nothing; the heartbeat is the
    /// default 60 s. A passes six times, one backoff, well inside a heartbeat. CLAIM: document 2 is the first body applied and the
    /// receiver then holds a token: the run is walked a window a pass, not stood behind until retention collects it.
    #[tokio::test]
    async fn a_first_delivery_behind_a_long_unwanted_run_delivers_within_a_few_passes_at_the_default_heartbeat()
     {
        const RUN: i64 = 1_000;
        const _: () = assert!(
            RUN as usize > 3 * BATCH * 4,
            "premise: the unwanted run is more than three windows"
        );
        let subscription = "wh_1c_w18n";
        let (_dir, a, receiver) = a_member_keeping(subscription).await;
        let elsewhere = a.engine.get_collection("shop", "elsewhere").unwrap();
        for id in 0..RUN {
            a.engine.insert(&elsewhere, bson::doc! { "_id": id }).unwrap();
        }
        write_of(&a, 2, "a");
        let limits = Limits::default();
        assert_eq!(
            limits.progress_heartbeat,
            Duration::from_secs(60),
            "premise: the heartbeat is the default 60 s"
        );
        assert!(
            receiver.held().is_none() && receiver.heard().is_empty(),
            "premise: the receiver holds nothing and has heard nothing"
        );
        let mut backoff = Backoff::default();
        for _ in 0..6 {
            a_pass_under(&a, node(0xAA), &mut backoff, limits).await;
        }
        assert_eq!(
            receiver.applied().first().map(|e| e["documentKey"]["_id"].clone()),
            Some(serde_json::json!(2)),
            "CLAIM: within six passes at the default heartbeat, document 2 is the first body applied: {:?}",
            summary(&receiver.heard())
        );
        assert!(receiver.held().is_some(), "CLAIM: the receiver then holds a token");
    }

    /// W18-walk, THE FOREIGN-TOKEN LEG: the same walk where the member plans from a token ANOTHER member issued, so every
    /// pass rewrites its own record for N2-D before it scans. A window that stopped short of the cap is coverage-stale
    /// on that pass too. B writes one entry of its own, which A takes before it delivers, so A's token names B's origin
    /// (and no empty delivery is due there). A delivers document 1 (T1), writes 1,000 entries to ANOTHER collection,
    /// then document 2. B takes A's own entries. PREMISES: the unwanted run is more than three windows; the heartbeat is
    /// the default 60 s; B's belief names T1, a token B did not issue; T1 names B's origin. B passes six times, one
    /// backoff, well inside a heartbeat. CLAIM: document 2 is the next body applied.
    #[tokio::test]
    async fn a_takeover_behind_a_long_unwanted_run_delivers_within_a_few_passes_at_the_default_heartbeat()
     {
        const RUN: i64 = 1_000;
        const _: () = assert!(
            RUN as usize > 3 * BATCH * 4,
            "premise: the unwanted run is more than three windows"
        );
        let subscription = "wh_1c_w18f";
        let (_dir, a, receiver) = a_member_keeping(subscription).await;
        let dir_b = tempfile::tempdir().unwrap();
        let b = crate::state::tests::a_state(&dir_b);
        let b_own = b.engine.create_collection("shop", "b_own").unwrap();
        b.engine.insert(&b_own, bson::doc! { "_id": 1i64 }).unwrap();
        let b_writes: Vec<_> =
            own_logged(&b).into_iter().filter(|e| e.collection == b_own.id).collect();
        a.engine.apply_batch(&b_writes).unwrap();
        a_moment();
        write_of(&a, 1, "a");
        let t1 = delivered_from_nothing(&a, &receiver, &[1]).await;
        let elsewhere = a.engine.get_collection("shop", "elsewhere").unwrap();
        for id in 0..RUN {
            a.engine.insert(&elsewhere, bson::doc! { "_id": id }).unwrap();
        }
        write_of(&a, 2, "a");
        b.engine.apply_batch(&own_logged(&a)).unwrap();
        let limits = Limits::default();
        assert_eq!(
            limits.progress_heartbeat,
            Duration::from_secs(60),
            "premise: the heartbeat is the default 60 s"
        );
        assert_eq!(
            place_of(&b, subscription).as_deref(),
            Some(t1.as_str()),
            "premise: B's belief names T1, a token B did not issue"
        );
        assert!(
            held_vector_of(subscription, &t1)
                .is_some_and(|t1| t1.get(b.engine.origin()) > Hlc::ZERO),
            "premise: T1 names B's origin"
        );
        let before = receiver.applied().len();
        let mut backoff = Backoff::default();
        for _ in 0..6 {
            a_pass_under(&b, node(0xBB), &mut backoff, limits).await;
        }
        assert_eq!(
            receiver.applied().get(before).map(|e| e["documentKey"]["_id"].clone()),
            Some(serde_json::json!(2)),
            "CLAIM: within six passes from another member's token at the default heartbeat, document 2 is the next \
             body applied: {:?}",
            summary(&receiver.heard())
        );
    }

    /// The change after a drop's `invalidate` that retention released. [`a_listed_hold_below_the_window`]; then, WHILE
    /// the hold stands, the name is made again on B and y is written to it (y is above T, so it goes after the drop's
    /// `invalidate`, which waits for g). One pass. CLAIM (WH-52s, the hold stands): nothing is sent: y does not go ahead
    /// of the `invalidate`. Then retention on B removes every entry older than just above g, g and its mark with them, as
    /// WH-52r does it; the cut is below y. CLAIMS (setup read): g is out of B's log, and B's cap has not passed it; y is
    /// still in B's log. Three passes. CLAIMS: the receiver applies ONE `invalidate`, `CollectionDropped`, with T and its id;
    /// from the first of those events on, exactly the `invalidate` and then y (11), and not g or w0 (WH-52s); and it was
    /// sent no other `invalidate`. GREEN: the hold ended, and what follows it is what follows any `invalidate`, though y
    /// was written before it was told.
    #[tokio::test]
    async fn the_change_after_a_drops_invalidate_that_retention_released_is_the_next_body() {
        let leg = "WH-52s";
        let subscription = "wh_4_52s";
        let (world, receiver, t) = a_listed_hold_below_the_window(subscription, leg).await;
        const Y: i64 = 11;
        let (b, g) = (&world.b, world.f.stamp);
        let at = receiver.applied().len();
        a_moment();
        b.engine.create_collection("shop", "orders").unwrap();
        let y = write_of(b, Y, "y");
        let heard_at = receiver.heard().len();
        a_keeping_pass(b, node(0xBB), &mut Backoff::default()).await;
        let sent = receiver.heard().get(heard_at..).unwrap_or_default().to_vec();
        assert!(
            sent.is_empty(),
            "CLAIM ({leg}, the hold stands): while g stands above the cap, nothing is sent, y not ahead of the \
             `invalidate`: {:?}",
            summary(&sent)
        );
        b.engine
            .collect_garbage_at(
                g.hlc.wall_ms + 1 + 1_000,
                kimmy_storage::RetentionPolicy::new(1, u64::MAX),
            )
            .unwrap();
        assert!(
            b.engine.oplog_entry(&g).unwrap().is_none()
                && b.engine.witnessed_vector().unwrap().get(g.origin()) < g.hlc,
            "CLAIM ({leg}, setup read): retention took g out of B's log, and B's cap has not passed it: g {g:?}"
        );
        assert!(
            b.engine.has_oplog_entry(&y.stamp).unwrap(),
            "CLAIM ({leg}, setup read): the retention cut is below y, which stays in B's log: y {:?}",
            y.stamp
        );
        for _ in 0..3 {
            a_keeping_pass(b, node(0xBB), &mut Backoff::default()).await;
        }
        assert!(
            drop_notices_applied_from(&receiver, at) == 1,
            "CLAIM ({leg}, setup read): the receiver applies the drop's ONE `invalidate`: {:?}",
            applied_order_from(&receiver, at)
        );
        assert_the_drops_invalidate(&receiver, t, leg);

        assert_eq!(
            applied_order_from(&receiver, at),
            vec!["inv".to_string(), Y.to_string()],
            "CLAIM ({leg}): from `at` on, the receiver applies the `invalidate` and then y, and nothing else: {:?}",
            summary(&receiver.heard())
        );
        assert_eq!(
            receiver
                .heard()
                .iter()
                .flat_map(Heard::events)
                .filter(|e| e["operationType"] == "invalidate")
                .count(),
            1,
            "CLAIM ({leg}): and the receiver was sent no other `invalidate`: {:?}",
            summary(&receiver.heard())
        );
    }

    /// A read-again for collected events goes while a drop's `invalidate` waits, and the drop is still owed after it.
    /// [`a_listed_hold`] (g, held above B's cap and at or below T, is named by the status; B's place at the origin is
    /// below w0, which B holds under its cap); then retention on B removes every entry older than just below g, so w0
    /// goes with what came before it and g stays. w0 is in `shop.elsewhere`, which the subscription does not want: the
    /// read-again test asks by origin (what retention removed there, against the place), not by what is wanted, so it
    /// still fires. CLAIM (setup read): w0 is out of B's log, g is in it, and B's cap has not passed g. B passes. CLAIM
    /// (WH-55): the pass sends ONE `invalidate`, `EventsNotRetained`, alone, and the receiver applies it (so no
    /// `CollectionDropped` goes with it); the status still names g's `eventId`. That status is set before the read-again
    /// is sent, so it does not show the drop is still owed once the read-again is accepted: one more pass. CLAIMS (WH-55,
    /// the drop is still owed): that pass sends nothing (no second read-again, no `CollectionDropped`), and the status
    /// still names g. Then the cover, as WH-52p does it (`apply_batch` of W's log, with no window), and three passes.
    /// CLAIMS: g is applied, then the `invalidate`; exactly ONE `CollectionDropped` is sent after the cover, and the
    /// `invalidate` events of any reason sent after it number exactly one. GREEN: what retention took below the cap is
    /// the receiver's to read again, a held change is not a reason to leave it unsaid, and the read-again does not tell
    /// the drop.
    #[tokio::test]
    async fn a_read_again_for_collected_events_goes_while_a_drops_invalidate_is_held() {
        let leg = "WH-55";
        let subscription = "wh_4_55";
        let (world, _addr, receiver) = a_listed_hold(subscription, leg).await;
        let (b, g) = (&world.b, world.f.stamp);
        let w0 = logged(&world.w)
            .into_iter()
            .rfind(|x| x.doc_id == Some(DocId::Int64(10)) && x.kind == OpKind::Insert)
            .expect("premise: the write elsewhere is logged on W");
        assert!(
            w0.stamp.hlc.wall_ms + 1 < g.hlc.wall_ms,
            "premise: g was written after w0, with the pauses of the world's steps between: w0 {:?}, g {g:?}",
            w0.stamp
        );
        b.engine
            .collect_garbage_at(
                g.hlc.wall_ms - 1 + 1_000,
                kimmy_storage::RetentionPolicy::new(1, u64::MAX),
            )
            .unwrap();
        assert!(
            !b.engine.has_oplog_entry(&w0.stamp).unwrap()
                && b.engine.has_oplog_entry(&g).unwrap()
                && b.engine.witnessed_vector().unwrap().get(g.origin()) < g.hlc,
            "CLAIM ({leg}, setup read): retention took w0 out of B's log, g is still in it, and B's cap has not passed \
             g: w0 {:?}, g {g:?}",
            w0.stamp
        );
        let at = receiver.heard().len();

        a_keeping_pass(b, node(0xBB), &mut Backoff::default()).await;

        let sent = receiver.heard().get(at..).unwrap_or_default().to_vec();
        assert!(
            sent.len() == 1
                && sent[0].status == 200
                && sent[0].events().len() == 1
                && is_read_again(&sent[0].events()[0]),
            "CLAIM ({leg}): the pass sends the read-again, ONE `invalidate`, EventsNotRetained, alone, and the receiver \
             applies it: {:?}",
            summary(&sent)
        );
        let listed = listed_on(b, subscription);
        assert_eq!(
            listed["dropNoticeHeld"]["entry"].as_str(),
            Some(event_id(&world.f).as_str()),
            "CLAIM ({leg}, the hold stands): the subscription's `dropNoticeHeld` still names g's `eventId`: {listed}"
        );

        let at = receiver.heard().len();
        a_keeping_pass(b, node(0xBB), &mut Backoff::default()).await;
        let again = receiver.heard().get(at..).unwrap_or_default().to_vec();
        assert!(
            again.is_empty(),
            "CLAIM ({leg}, the drop is still owed): the read-again was accepted, and that pass sends nothing: no \
             second read-again, and no drop `invalidate` while g is held: {:?}",
            summary(&again)
        );
        let listed = listed_on(b, subscription);
        assert_eq!(
            listed["dropNoticeHeld"]["entry"].as_str(),
            Some(event_id(&world.f).as_str()),
            "CLAIM ({leg}, the drop is still owed): after the read-again was accepted, `dropNoticeHeld` still names g's \
             `eventId`: {listed}"
        );

        b.engine.apply_batch(&logged(&world.w)).unwrap();
        let (heard_at, applied_at) = (receiver.heard().len(), receiver.applied().len());
        for _ in 0..3 {
            a_keeping_pass(b, node(0xBB), &mut Backoff::default()).await;
        }
        let after = receiver.applied().get(applied_at..).unwrap_or_default().to_vec();
        let g_at = after.iter().position(|e| e["eventId"] == event_id(&world.f).as_str());
        let invalidate_at = after.iter().position(|e| e["operationType"] == "invalidate");
        assert!(
            matches!((g_at, invalidate_at), (Some(first), Some(notice)) if first < notice),
            "CLAIM ({leg}, after the cover, g, then the drop's `invalidate`): the receiver applies g, then the \
             `invalidate`: {:?}",
            applied_order_from(&receiver, applied_at)
        );
        let sent = receiver.heard().get(heard_at..).unwrap_or_default().to_vec();
        assert_eq!(
            drop_notices(&sent),
            1,
            "CLAIM ({leg}, the drop is told once): exactly ONE `invalidate`, `CollectionDropped`, is sent after the \
             cover: {:?}",
            summary(&sent)
        );
        assert_eq!(
            sent.iter()
                .flat_map(Heard::events)
                .filter(|e| e["operationType"] == "invalidate")
                .count(),
            1,
            "CLAIM ({leg}, no other `invalidate`): and the `invalidate` events of any reason sent after the cover \
             number exactly one: {:?}",
            summary(&sent)
        );
    }

    // -- State held above the place, part 2: WH-12 (the read order) and 4.11 (a page that lands while the delivery is open) ---
    //
    // These rows need a seam in the pass, which only this module can name (`Backoff`'s hooks are `#[cfg(test)]` and
    // `pub(crate)`), so they live here and not in n2. Every row claims what the receiver is SENT. A `premise` reads the
    // test's own steps and what storage answers to them. Nothing here names a field or a function the fix adds.

    /// `to` takes the whole of `from` by snapshot pages, as STATE, and is granted `from`'s version vector (a page of the
    /// WHOLE database grants the sender's vector, unlike [`by_pages`], which scopes one collection and grants nothing).
    fn by_whole_pages(to: &kimmy_storage::Engine, from: &kimmy_storage::Engine) {
        let mut progress = kimmy_storage::SnapshotProgress::whole_database();
        let mut pages = 0;
        while !progress.is_complete() {
            let page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
            kimmy_storage::test_pull::counted(
                &mut pages,
                8,
                to.apply_snapshot_page(from.node_id(), &mut progress, &page)
                    .expect("premise: the page is taken"),
            );
        }
    }

    /// Document `n` of `shop.notes` (a `field` collection, made on `engine` if it is not there) written on `engine`. Answers
    /// the write's stamp.
    fn writes_notes(engine: &kimmy_storage::Engine, n: i64) -> Stamp {
        let notes = engine
            .create_collection_with_policy("shop", "notes", kimmy_core::MergePolicy::Field, None)
            .unwrap_or_else(|_| engine.get_collection("shop", "notes").unwrap());
        engine.insert(&notes, bson::doc! { "_id": n, "n": n }).unwrap();
        let origin = engine.origin();
        engine
            .entries_for_peer(Hlc::ZERO, 100_000, kimmy_storage::WalkScope::Background)
            .unwrap()
            .entries
            .into_iter()
            .filter(|e| {
                e.stamp.origin() == origin
                    && e.collection == notes.id
                    && e.doc_id == Some(DocId::Int64(n))
            })
            .map(|e| e.stamp)
            .max()
            .expect("premise: the write is logged")
    }

    /// The `StateApplied` events among `events`.
    fn state_applied_among(events: &[serde_json::Value]) -> usize {
        events
            .iter()
            .filter(|e| e["operationType"] == "invalidate" && e["reason"] == "StateApplied")
            .count()
    }

    /// WH-12's world, for both receivers: B holds `shop.orders` (`document`) and a subscription made with its seed; S holds
    /// one document of `shop.notes`. B writes document 1 (a wanted entry to send) and S writes document 1 of `notes`
    /// (the span's top). Answers the directories, B, S and the stamp of S's write.
    fn a_wanted_entry_and_a_span_to_come(
        subscription: &str,
        keeping: bool,
        addr: std::net::SocketAddr,
    ) -> ([tempfile::TempDir; 2], SharedState, SharedState, Stamp) {
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let (b, s) =
            (crate::state::tests::a_state(&dirs[0]), crate::state::tests::a_state(&dirs[1]));
        b.engine.create_collection("shop", "orders").unwrap();
        register_seeded(&b, subscription, hook_for(addr, keeping));
        a_moment();
        write_of(&b, 1, "one");
        a_moment();
        let top = writes_notes(&s.engine, 1);
        (dirs, b, s, top)
    }

    /// WH-12, the read order, a receiver that KEEPS a token (the seam is `before_read`, just ahead of the pass's one read).
    /// A whole page's grant commits at the seam, in a pass with a wanted entry to send (`document` 1): it raises B's
    /// witnessed vector to S's top and B's `state_held` with it. PREMISES: the seam ran in that pass; B's witnessed vector
    /// covers the top and `state_held` holds it. CLAIM (setup read): that pass delivers document 1. CLAIM (WH-12, 1): the
    /// receiver applies ONE `invalidate`, `StateApplied`, in this pass or the next: `state_held` is read AFTER the cap, so the
    /// grant is read with it. RED before the fix at 1: nothing tells the receiver. Plants: the tops read ahead of the seam,
    /// which puts the place over the top with nothing told. (The mark read early is no plant: it is compared with the time
    /// told, so reading it early only delays the notice to the next pass, which the claim allows.)
    #[tokio::test]
    async fn a_whole_pages_grant_that_lands_just_ahead_of_the_read_is_told_to_a_keeping_receiver() {
        let (leg, subscription) = ("WH-12", "wh4b_12");
        let (addr, receiver) = a_keeping_receiver().await;
        let (_dirs, b, s, top) = a_wanted_entry_and_a_span_to_come(subscription, true, addr);
        let seamed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (engine_b, engine_s, once) =
            (Arc::clone(&b.engine), Arc::clone(&s.engine), Arc::clone(&seamed));
        let mut backoff = Backoff::default().with_before_read_hook(move || {
            if !once.swap(true, std::sync::atomic::Ordering::SeqCst) {
                by_whole_pages(&engine_b, &engine_s);
            }
        });
        a_keeping_pass(&b, node(0xBB), &mut backoff).await;
        assert!(
            seamed.load(std::sync::atomic::Ordering::SeqCst)
                && b.engine.witnessed_vector().unwrap().get(top.origin()) >= top.hlc
                && b.engine.state_held().unwrap().get(top.origin()) >= top.hlc,
            "premise ({leg}): the seam ran in that pass, and the grant put the top under B's cap and in `state_held`"
        );
        assert!(
            receiver.applied().iter().any(|e| e["documentKey"]["_id"] == 1),
            "CLAIM ({leg}, setup read): that pass delivers document 1: {:?}",
            summary(&receiver.heard())
        );
        a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        assert_eq!(
            state_applied_among(&receiver.applied()),
            1,
            "CLAIM ({leg}, 1): the receiver applies ONE `StateApplied`, in the seam's pass or the next: {:?}",
            summary(&receiver.heard())
        );
    }

    /// WH-12n: WH-12 for a receiver with NO token. The seam is `before_cap_read`, the new test seam just ahead of the cap's
    /// read in the tokenless arm (the one product change of part 2). The premises and claims are WH-12's, on the bodies the
    /// telling receiver kept. RED before the fix at 1.
    #[tokio::test]
    async fn a_whole_pages_grant_that_lands_just_ahead_of_the_read_is_told_to_a_receiver_with_no_token()
     {
        let (leg, subscription) = ("WH-12n", "wh4b_12n");
        let (addr, receiver) = a_telling_receiver().await;
        let (_dirs, b, s, top) = a_wanted_entry_and_a_span_to_come(subscription, false, addr);
        let seamed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (engine_b, engine_s, once) =
            (Arc::clone(&b.engine), Arc::clone(&s.engine), Arc::clone(&seamed));
        let mut backoff = Backoff::default().with_before_cap_read_hook(move || {
            if !once.swap(true, std::sync::atomic::Ordering::SeqCst) {
                by_whole_pages(&engine_b, &engine_s);
            }
        });
        a_keeping_pass(&b, node(0xBB), &mut backoff).await;
        assert!(
            seamed.load(std::sync::atomic::Ordering::SeqCst)
                && b.engine.witnessed_vector().unwrap().get(top.origin()) >= top.hlc
                && b.engine.state_held().unwrap().get(top.origin()) >= top.hlc,
            "premise ({leg}): the seam ran in that pass, and the grant put the top under B's cap and in `state_held`"
        );
        assert!(
            receiver.told_from(0).iter().any(|e| e["documentKey"]["_id"] == 1),
            "CLAIM ({leg}, setup read): that pass delivers document 1: {:?}",
            receiver.ids_from(0)
        );
        a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        assert_eq!(
            state_applied_among(&receiver.told_from(0)),
            1,
            "CLAIM ({leg}, 1): the receiver is sent ONE `StateApplied`, in the seam's pass or the next: {:?}",
            receiver.ids_from(0)
        );
    }

    /// 4.11, a receiver with NO token: a page that lands while the delivery is open. B holds `shop.orders` (`field`) with
    /// document 1 and a subscription made with its seed; S writes document 1 of `notes` and B takes `notes` by a
    /// one-collection page, so a top stands above the place. B's first pass sends the notice and document 1; the seam
    /// `stop_after_accept` runs after the receiver accepts and before the pass records: S writes document 2 of `notes`,
    /// B takes `notes` again by a page (a second, higher top), and the seam answers "go on". PREMISES: the seam ran; the
    /// second top is above the first. CLAIMS (4.11): (1) the first pass sends ONE `StateApplied`; (2) the next pass sends
    /// ONE more, for the top the page raised while the delivery was open; (3) the pass after it sends none. RED before the
    /// fix at 1. Plant: the tops recorded as told are read at the acceptance (2). No keeping leg: a keeping receiver's `to`
    /// is built before the send, so that fault has no place to be.
    #[tokio::test]
    async fn a_page_that_lands_while_the_delivery_is_open_is_told_by_the_next_pass_to_a_receiver_with_no_token()
     {
        let (leg, subscription) = ("4.11", "wh4b_411");
        let (addr, receiver) = a_telling_receiver().await;
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let (b, s) =
            (crate::state::tests::a_state(&dirs[0]), crate::state::tests::a_state(&dirs[1]));
        b.engine
            .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
            .unwrap();
        register_seeded(&b, subscription, hook_for(addr, false));
        a_moment();
        write_of(&b, 1, "one");
        a_moment();
        let first = writes_notes(&s.engine, 1);
        let notes_id = s.engine.get_collection("shop", "notes").unwrap().id;
        by_pages(&b, &s, notes_id);
        let second = Arc::new(parking_lot::Mutex::new(None::<Stamp>));
        let (engine_b, engine_s, put) =
            (Arc::clone(&b.engine), Arc::clone(&s.engine), Arc::clone(&second));
        let mut stopping = Backoff::default().with_stop_after_accept(move || {
            if put.lock().is_none() {
                a_moment();
                *put.lock() = Some(writes_notes(&engine_s, 2));
                let mut progress = kimmy_storage::SnapshotProgress::of_collection(notes_id);
                let mut pages = 0;
                while !progress.is_complete() {
                    let page = engine_s
                        .snapshot_page(progress.after().cloned(), progress.scope())
                        .unwrap();
                    kimmy_storage::test_pull::counted(
                        &mut pages,
                        8,
                        engine_b
                            .apply_snapshot_page(engine_s.node_id(), &mut progress, &page)
                            .expect("premise: the page is taken"),
                    );
                }
            }
            false
        });
        a_keeping_pass(&b, node(0xBB), &mut stopping).await;
        let second = second.lock().expect("premise: the seam ran, after the receiver accepted");
        assert!(
            second.hlc > first.hlc
                && b.engine.state_held().unwrap().get(second.origin()) >= second.hlc,
            "premise ({leg}): the second top {second:?} is above the first {first:?} and in `state_held`"
        );
        assert_eq!(
            state_applied_among(&receiver.told_from(0)),
            1,
            "CLAIM ({leg}, 1): the first pass sends ONE `StateApplied`: {:?}",
            receiver.ids_from(0)
        );
        a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        assert_eq!(
            state_applied_among(&receiver.told_from(0)),
            2,
            "CLAIM ({leg}, 2): the next pass sends ONE more, for the top the page raised while the delivery was open: {:?}",
            receiver.ids_from(0)
        );
        a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        assert_eq!(
            state_applied_among(&receiver.told_from(0)),
            2,
            "CLAIM ({leg}, 3): the pass after it sends none: {:?}",
            receiver.ids_from(0)
        );
    }

    // ---- outReplaced through the dispatcher ------------------------------------------------------------------------------------

    /// A peer's filled stage of `shop.orders`, its binding, and a late write of document `id` to the identity, stamped above the
    /// binding: the three windows a member that takes them in turn is sent. The peer is returned so it outlives the entries.
    fn a_swap_and_a_late_write(
        onto: &SharedState,
        id: i64,
    ) -> (tempfile::TempDir, kimmy_storage::Engine, OplogEntry) {
        use kimmy_core::{CollectionBind, MergePolicy};
        let stage = "orders.__stg.p1";
        let peer_dir = tempfile::tempdir().unwrap();
        let peer = kimmy_storage::Engine::open(&peer_dir.path().join("kimmy.redb")).unwrap();
        let deadline = Hlc::new(kimmy_storage::physical_now_ms() + 60_000, 0);
        let made = peer.create_stage("shop", stage, MergePolicy::Document, deadline).unwrap();
        peer.insert(&made, bson::doc! { "_id": 1, "v": "new" }).unwrap();
        let staged: Vec<OplogEntry> = peer
            .entries_for_peer(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
            .unwrap()
            .entries
            .into_iter()
            .filter(|e| e.collection == kimmy_core::ids::CollectionId::derive("shop", stage))
            .collect();
        onto.engine.apply_batch(&staged).unwrap();
        let last = staged.iter().map(|e| e.stamp.hlc.wall_ms).max().unwrap();
        let served = onto.engine.resolve("shop", "orders").unwrap();
        let life = served.meta.created.wall_ms.max(served.visible.map_or(0, |v| v.hlc.wall_ms));
        let wall = [life, last, kimmy_storage::physical_now_ms()].into_iter().max().unwrap() + 1;
        let bind = OplogEntry {
            stamp: Stamp::new(Hlc::new(wall, 0), peer.node_id(), peer.epoch()),
            kind: OpKind::BindCollection,
            collection: orders_id(),
            doc_id: None,
            body: Some(
                bson::serialize_to_vec(&CollectionBind {
                    db: "shop".into(),
                    name: "orders".into(),
                    physical: stage.into(),
                })
                .unwrap(),
            ),
            meta: None,
        };
        let late = OplogEntry {
            stamp: Stamp::new(Hlc::new(wall + 5, 0), peer.node_id(), peer.epoch()),
            kind: OpKind::Replace,
            collection: orders_id(),
            doc_id: Some(DocId::Int64(id)),
            body: Some(bson::serialize_to_vec(&bson::doc! { "_id": id, "v": "late" }).unwrap()),
            meta: None,
        };
        for entry in [&bind, &late] {
            let mut theirs = VersionVector::default();
            for e in &staged {
                theirs.observe(e.stamp);
            }
            theirs.observe(bind.stamp);
            theirs.observe(entry.stamp);
            let mine = onto.engine.witnessed_vector().unwrap();
            onto.engine
                .apply_peer_window_into(
                    &theirs,
                    Some(&mine),
                    std::slice::from_ref(entry),
                    kimmy_storage::PeerWindow {
                        scanned_to: entry.stamp.hlc,
                        exhausted: true,
                        passed_through: None,
                        asked_partial: false,
                    },
                    &mut kimmy_storage::SyncOutcome::default(),
                )
                .unwrap();
        }
        (peer_dir, peer, late)
    }

    fn out_replaced_told(state: &SharedState) -> Vec<OplogEntry> {
        state
            .engine
            .entries_for_delivery(Hlc::ZERO, 100_000, kimmy_storage::WalkScope::Background)
            .unwrap()
            .entries
            .into_iter()
            .filter(|e| e.kind == OpKind::OutReplaced)
            .collect()
    }

    fn a_hook_listing(addr: std::net::SocketAddr, operations: &[&str]) -> bson::Document {
        bson::doc! {
            "url": format!("http://{addr}/hook"), "secret": "s", "database": "shop",
            "collection": "orders",
            "operations": operations.iter().map(|o| o.to_string()).collect::<Vec<_>>(),
            "receiverToken": true,
        }
    }

    /// The opt-in, end to end: one member, two keeping subscriptions of `shop.orders`, one that lists `outReplaced` and one with the
    /// default list. A peer's stage is bound to the name and a write stamped above the binding arrives: the member reports it. The
    /// subscription that lists the operation is sent an `outReplaced` with the event id of the lost write, and the other is sent none.
    #[tokio::test]
    async fn a_late_write_is_sent_to_the_subscription_that_lists_it_and_to_no_other() {
        let dir = tempfile::tempdir().unwrap();
        let b = crate::state::tests::a_state(&dir);
        b.engine.create_collection("shop", "orders").unwrap();
        write_of(&b, 5, "old");
        let (listed_addr, listed) = a_keeping_receiver().await;
        let (default_addr, default) = a_keeping_receiver().await;
        register_seeded(
            &b,
            "wh_out_replaced_listed",
            a_hook_listing(listed_addr, &["insert", "outReplaced"]),
        );
        register_seeded(&b, "wh_out_replaced_default", a_hook_listing(default_addr, &[]));
        a_moment();
        let (_pd, _peer, late) = a_swap_and_a_late_write(&b, 5);
        assert_eq!(
            out_replaced_told(&b).len(),
            1,
            "premise: the member reported the late write once"
        );
        for _ in 0..4 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }
        let id = crate::out_replaced_event::out_replaced_event_id(
            orders_id(),
            &DocId::Int64(5),
            &late.stamp,
        );
        let carried = |r: &KeepingReceiver| {
            r.heard()
                .iter()
                .flat_map(|h| h.events())
                .filter(|e| e["eventId"] == id.as_str())
                .count()
        };
        let ops = |r: &KeepingReceiver| {
            r.heard()
                .iter()
                .flat_map(|h| h.events())
                .map(|e| e["operationType"].clone())
                .collect::<Vec<_>>()
        };
        assert!(
            carried(&listed) >= 1,
            "the listing subscription is sent the outReplaced: heard {:?}",
            ops(&listed)
        );
        assert_eq!(carried(&default), 0, "the default list is sent none: {:?}", ops(&default));
    }

    /// A takeover from another member's place: A owns a keeping subscription of `shop.orders` that lists
    /// `outReplaced`. B reports a late write (its own observation z). A takes B's own entries (the replicated record, which waits on
    /// A where the identity still stands, and B's later write u), so A's delivered vector at B's origin passes z though A told
    /// nothing; A delivers its own write and the receiver holds A's token. B then delivers from A's token, and sends its observation
    /// of the lost write: no member is sent another's, so A's place cannot have covered it.
    #[tokio::test]
    async fn a_member_that_takes_over_sends_its_own_out_replaced_that_the_old_place_covers() {
        let subscription = "wh_out_replaced_takeover";
        let dirs = [
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        ];
        let (w, a, b) = (
            crate::state::tests::a_state(&dirs[0]),
            crate::state::tests::a_state(&dirs[1]),
            crate::state::tests::a_state(&dirs[2]),
        );
        w.engine.create_collection("shop", "orders").unwrap();
        w.engine.create_collection("shop", "other").unwrap();
        a.engine.apply_batch(&creations(&w)).unwrap();
        b.engine.apply_batch(&creations(&w)).unwrap();
        let (addr, receiver) = a_keeping_receiver().await;
        register_seeded(&a, subscription, a_hook_listing(addr, &["insert", "outReplaced"]));
        a_moment();

        let (_pd, _peer, late) = a_swap_and_a_late_write(&b, 5);
        let z = out_replaced_told(&b);
        assert_eq!(z.len(), 1, "premise: B reported the late write once (its own observation z)");
        let other = b.engine.get_collection("shop", "other").unwrap();
        b.engine.insert(&other, bson::doc! { "_id": "u" }).unwrap();

        a.engine.apply_batch(&own_logged(&b)).unwrap();
        assert!(
            out_replaced_told(&a).is_empty(),
            "premise: A holds the record and has told nothing"
        );
        a_moment();
        write_of(&a, 1, "a");
        a_keeping_pass(&a, node(0xAA), &mut Backoff::default()).await;
        let a_token = receiver.held().expect("premise: the receiver holds A's token");
        let issued = decode_token(subscription, &a_token)
            .and_then(|t| t.issued)
            .expect("premise: A's token reads");
        assert!(
            issued.delivered.get(b.engine.origin()) >= z[0].stamp.hlc,
            "premise: A's delivered vector at B's origin covers z: {:?} against {:?}",
            issued.delivered,
            z[0].stamp
        );

        b.engine.apply_batch(&own_logged(&a)).unwrap();
        assert_eq!(
            place_of(&b, subscription).as_deref(),
            Some(a_token.as_str()),
            "premise: B's belief names A's token"
        );
        for _ in 0..4 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }
        let id = crate::out_replaced_event::out_replaced_event_id(
            orders_id(),
            &DocId::Int64(5),
            &late.stamp,
        );
        let heard: Vec<_> = receiver
            .heard()
            .iter()
            .flat_map(|h| h.events())
            .map(|e| (e["operationType"].clone(), e["eventId"].clone()))
            .collect();
        assert!(
            heard.iter().any(|(_, e)| *e == id.as_str()),
            "CLAIM: B sends its own outReplaced of the late write; the receiver heard {heard:?}"
        );
    }

    /// The same takeover on a member whose retention has collected entries of its own before the observation: what it collected is
    /// not owed, so the member is not told to read again from the lowered place, and it still sends the observation.
    #[tokio::test]
    async fn a_member_that_takes_over_after_retention_collected_its_early_writes_is_not_told_to_read_again()
     {
        let subscription = "wh_out_replaced_takeover_collected";
        let dirs = [
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        ];
        let (w, a, b) = (
            crate::state::tests::a_state(&dirs[0]),
            crate::state::tests::a_state(&dirs[1]),
            crate::state::tests::a_state(&dirs[2]),
        );
        w.engine.create_collection("shop", "orders").unwrap();
        w.engine.create_collection("shop", "other").unwrap();
        a.engine.apply_batch(&creations(&w)).unwrap();
        b.engine.apply_batch(&creations(&w)).unwrap();
        let (addr, receiver) = a_keeping_receiver().await;
        register_seeded(&a, subscription, a_hook_listing(addr, &["insert", "outReplaced"]));
        a_moment();

        let other = b.engine.get_collection("shop", "other").unwrap();
        b.engine.insert(&other, bson::doc! { "_id": "early" }).unwrap();
        let early = own_logged(&b).last().expect("B logged its write").stamp;
        a_moment();
        b.engine.insert(&other, bson::doc! { "_id": "later" }).unwrap();
        a_moment();
        retention_just_above(&b, &early);
        assert!(
            !b.engine.has_oplog_entry(&early).unwrap()
                && b.engine.oplog_collected().unwrap().get(b.engine.origin()) >= early.hlc,
            "premise: retention collected B's early write"
        );
        let (_pd, _peer, late) = a_swap_and_a_late_write(&b, 5);
        let z = out_replaced_told(&b);
        assert_eq!(z.len(), 1, "premise: B reported the late write once (its own observation z)");
        let other = b.engine.get_collection("shop", "other").unwrap();
        b.engine.insert(&other, bson::doc! { "_id": "u" }).unwrap();

        a.engine.apply_batch(&own_logged(&b)).unwrap();
        assert!(
            out_replaced_told(&a).is_empty(),
            "premise: A holds the record and has told nothing"
        );
        a_moment();
        write_of(&a, 1, "a");
        a_keeping_pass(&a, node(0xAA), &mut Backoff::default()).await;
        let a_token = receiver.held().expect("premise: the receiver holds A's token");
        let issued = decode_token(subscription, &a_token)
            .and_then(|t| t.issued)
            .expect("premise: A's token reads");
        assert!(
            issued.delivered.get(b.engine.origin()) >= z[0].stamp.hlc,
            "premise: A's delivered vector at B's origin covers z: {:?} against {:?}",
            issued.delivered,
            z[0].stamp
        );

        b.engine.apply_batch(&own_logged(&a)).unwrap();
        assert_eq!(
            place_of(&b, subscription).as_deref(),
            Some(a_token.as_str()),
            "premise: B's belief names A's token"
        );
        for _ in 0..4 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }
        let id = crate::out_replaced_event::out_replaced_event_id(
            orders_id(),
            &DocId::Int64(5),
            &late.stamp,
        );
        let heard: Vec<_> = receiver
            .heard()
            .iter()
            .flat_map(|h| h.events())
            .map(|e| (e["operationType"].clone(), e["eventId"].clone()))
            .collect();
        assert!(
            heard.iter().any(|(_, e)| *e == id.as_str()),
            "CLAIM: B sends its own outReplaced of the late write; the receiver heard {heard:?}"
        );
    }

    /// The same takeover, for what the old owner did deliver: B wrote a document before the swap, A delivered it, and B, taking the
    /// subscription over from A's place, sends its own `outReplaced` and not that document again.
    #[tokio::test]
    async fn a_member_that_takes_over_does_not_send_again_the_writes_the_old_place_delivered() {
        let subscription = "wh_out_replaced_takeover_documents";
        let dirs = [
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        ];
        let (w, a, b) = (
            crate::state::tests::a_state(&dirs[0]),
            crate::state::tests::a_state(&dirs[1]),
            crate::state::tests::a_state(&dirs[2]),
        );
        w.engine.create_collection("shop", "orders").unwrap();
        w.engine.create_collection("shop", "other").unwrap();
        a.engine.apply_batch(&creations(&w)).unwrap();
        b.engine.apply_batch(&creations(&w)).unwrap();
        let (addr, receiver) = a_keeping_receiver().await;
        register_seeded(&a, subscription, a_hook_listing(addr, &["insert", "outReplaced"]));
        a_moment();

        write_of(&b, 9, "before the swap");
        let (_pd, _peer, late) = a_swap_and_a_late_write(&b, 5);
        let z = out_replaced_told(&b);
        assert_eq!(z.len(), 1, "premise: B reported the late write once (its own observation z)");
        let other = b.engine.get_collection("shop", "other").unwrap();
        b.engine.insert(&other, bson::doc! { "_id": "u" }).unwrap();

        a.engine.apply_batch(&own_logged(&b)).unwrap();
        assert!(
            out_replaced_told(&a).is_empty(),
            "premise: A holds the record and has told nothing"
        );
        a_moment();
        write_of(&a, 1, "a");
        a_keeping_pass(&a, node(0xAA), &mut Backoff::default()).await;
        let a_token = receiver.held().expect("premise: the receiver holds A's token");
        let issued = decode_token(subscription, &a_token)
            .and_then(|t| t.issued)
            .expect("premise: A's token reads");
        assert!(
            issued.delivered.get(b.engine.origin()) >= z[0].stamp.hlc,
            "premise: A's delivered vector at B's origin covers z: {:?} against {:?}",
            issued.delivered,
            z[0].stamp
        );

        b.engine.apply_batch(&own_logged(&a)).unwrap();
        assert_eq!(
            place_of(&b, subscription).as_deref(),
            Some(a_token.as_str()),
            "premise: B's belief names A's token"
        );
        for _ in 0..4 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }
        let id = crate::out_replaced_event::out_replaced_event_id(
            orders_id(),
            &DocId::Int64(5),
            &late.stamp,
        );
        let heard: Vec<_> = receiver
            .heard()
            .iter()
            .flat_map(|h| h.events())
            .map(|e| (e["operationType"].clone(), e["eventId"].clone()))
            .collect();
        assert!(
            heard.iter().any(|(_, e)| *e == id.as_str()),
            "B sends its own outReplaced of the late write; the receiver heard {heard:?}"
        );
        let nines = receiver
            .heard()
            .iter()
            .flat_map(|h| h.events())
            .filter(|e| e["operationType"] == "insert" && e["documentKey"]["_id"] == 9)
            .count();
        assert_eq!(nines, 1, "the write A delivered is not sent again: heard {heard:?}");
    }

    /// A takeover behind a long history of the new owner's own: B has written many entries of its own that A's seed covers, then
    /// the swap's observation z and a write u. A delivers (its place passes z), and B takes the subscription over. B's lowered place
    /// starts its read at the first of its own entries, so what it reads past is the history A's place covers. CLAIM: B sends z
    /// within two passes, and not after one pass for each window of the history.
    #[tokio::test]
    async fn a_member_that_takes_over_behind_a_long_history_of_its_own_sends_its_observation_within_two_passes()
     {
        const FILLER: i64 = 20 * (BATCH * 4) as i64;
        let subscription = "wh_out_replaced_takeover_long";
        let dirs = [
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        ];
        let (w, a, b) = (
            crate::state::tests::a_state(&dirs[0]),
            crate::state::tests::a_state(&dirs[1]),
            crate::state::tests::a_state(&dirs[2]),
        );
        w.engine.create_collection("shop", "orders").unwrap();
        w.engine.create_collection("shop", "other").unwrap();
        a.engine.apply_batch(&creations(&w)).unwrap();
        b.engine.apply_batch(&creations(&w)).unwrap();
        let other = b.engine.get_collection("shop", "other").unwrap();
        for id in 0..FILLER {
            b.engine.insert(&other, bson::doc! { "_id": id }).unwrap();
        }
        a.engine.apply_batch(&own_logged(&b)).unwrap();
        let (addr, receiver) = a_keeping_receiver().await;
        register_seeded(&a, subscription, a_hook_listing(addr, &["insert", "outReplaced"]));
        a_moment();

        let (_pd, _peer, late) = a_swap_and_a_late_write(&b, 5);
        let z = out_replaced_told(&b);
        assert_eq!(z.len(), 1, "premise: B reported the late write once (its own observation z)");
        b.engine.insert(&other, bson::doc! { "_id": "u" }).unwrap();
        let held = a.engine.version_vector().unwrap().get(b.engine.origin());
        let newer: Vec<_> = own_logged(&b).into_iter().filter(|e| e.stamp.hlc > held).collect();
        a.engine.apply_batch(&newer).unwrap();
        assert!(
            out_replaced_told(&a).is_empty(),
            "premise: A holds the record and has told nothing"
        );
        a_moment();
        write_of(&a, 1, "a");
        a_keeping_pass(&a, node(0xAA), &mut Backoff::default()).await;
        let a_token = receiver.held().expect("premise: the receiver holds A's token");
        let issued = decode_token(subscription, &a_token)
            .and_then(|t| t.issued)
            .expect("premise: A's token reads");
        assert!(
            issued.delivered.get(b.engine.origin()) >= z[0].stamp.hlc,
            "premise: A's delivered vector at B's origin covers z: {:?} against {:?}",
            issued.delivered,
            z[0].stamp
        );

        let held = b.engine.version_vector().unwrap().get(a.engine.origin());
        let newer: Vec<_> = own_logged(&a).into_iter().filter(|e| e.stamp.hlc > held).collect();
        b.engine.apply_batch(&newer).unwrap();
        assert_eq!(
            place_of(&b, subscription).as_deref(),
            Some(a_token.as_str()),
            "premise: B's belief names A's token"
        );
        for _ in 0..2 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }
        let id = crate::out_replaced_event::out_replaced_event_id(
            orders_id(),
            &DocId::Int64(5),
            &late.stamp,
        );
        let heard: Vec<_> = receiver
            .heard()
            .iter()
            .flat_map(|h| h.events())
            .map(|e| (e["operationType"].clone(), e["eventId"].clone()))
            .collect();
        assert!(
            heard.iter().any(|(_, e)| *e == id.as_str()),
            "CLAIM: within two passes B sends its own outReplaced; the receiver heard {heard:?}"
        );
    }

    /// [`a_hook_listing`] for a receiver that keeps no token.
    fn a_tokenless_hook_listing(addr: std::net::SocketAddr, operations: &[&str]) -> bson::Document {
        let mut hook = a_hook_listing(addr, operations);
        hook.insert("receiverToken", false);
        hook
    }

    /// The takeover of a subscription whose receiver keeps no token: A, which holds B's record of the late write pending, delivers a
    /// later write of B's, so its own record covers B's origin past B's observation z. B takes over and adopts A's record. CLAIM 1:
    /// B sends z, which no member is ever sent but B's own; CLAIM 2, the control: the document A delivered is not sent again.
    #[tokio::test]
    async fn a_member_that_takes_over_a_tokenless_webhook_sends_its_own_out_replaced_that_the_old_record_covers()
     {
        let subscription = "wh_out_replaced_tokenless";
        let dirs = [
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        ];
        let (w, a, b) = (
            crate::state::tests::a_state(&dirs[0]),
            crate::state::tests::a_state(&dirs[1]),
            crate::state::tests::a_state(&dirs[2]),
        );
        w.engine.create_collection("shop", "orders").unwrap();
        w.engine.create_collection("shop", "other").unwrap();
        a.engine.apply_batch(&creations(&w)).unwrap();
        b.engine.apply_batch(&creations(&w)).unwrap();
        let (addr, receiver) = a_telling_receiver().await;
        register_seeded(
            &a,
            subscription,
            a_tokenless_hook_listing(addr, &["insert", "outReplaced"]),
        );
        a_moment();

        write_of(&b, 9, "before the swap");
        let (_pd, _peer, late) = a_swap_and_a_late_write(&b, 5);
        let z = out_replaced_told(&b);
        assert_eq!(z.len(), 1, "premise: B reported the late write once (its own observation z)");
        let other = b.engine.get_collection("shop", "other").unwrap();
        b.engine.insert(&other, bson::doc! { "_id": "u" }).unwrap();

        a.engine.apply_batch(&own_logged(&b)).unwrap();
        assert!(
            out_replaced_told(&a).is_empty(),
            "premise: A holds the record and has told nothing"
        );
        a_moment();
        write_of(&a, 1, "a");
        a_keeping_pass(&a, node(0xAA), &mut Backoff::default()).await;
        let ids: Vec<_> =
            receiver.told_from(0).iter().map(|e| e["documentKey"]["_id"].clone()).collect();
        assert!(
            ids.contains(&serde_json::json!(9)) && ids.contains(&serde_json::json!(1)),
            "premise: A delivered documents 9 and 1: {ids:?}"
        );
        assert!(
            record_of(&a, subscription, &a)
                .is_some_and(|r| r.get(b.engine.origin()) >= z[0].stamp.hlc),
            "premise: A's record covers B's origin through z"
        );

        b.engine.apply_batch(&own_logged(&a)).unwrap();
        assert!(record_of(&b, subscription, &b).is_none(), "premise: B holds no record of its own");
        assert!(record_of(&b, subscription, &a).is_some(), "premise: B holds A's record");
        for _ in 0..4 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }
        let id = crate::out_replaced_event::out_replaced_event_id(
            orders_id(),
            &DocId::Int64(5),
            &late.stamp,
        );
        let told = receiver.told_from(0);
        assert!(
            told.iter().any(|e| e["eventId"] == id.as_str()),
            "CLAIM 1: B sends its own outReplaced of the late write; the receiver heard {told:?}"
        );
        let nines = told
            .iter()
            .filter(|e| e["operationType"] == "insert" && e["documentKey"]["_id"] == 9)
            .count();
        assert_eq!(nines, 1, "CLAIM 2: the write A delivered is not sent again: heard {told:?}");
    }

    /// A takeover whose first window stops short of the observation: W wrote more than three windows that B holds and A does not,
    /// below z. A delivers (its place passes z at B's origin, and names nothing of W's writes), and B takes the subscription over.
    /// B's first pass reads a window of W's writes only, and sends an empty delivery, because B's origin is new to the token. The
    /// empty delivery's place keeps the lowered place at B's origin, so what B has not looked through is never claimed. CLAIM: within
    /// six more passes the receiver hears z.
    #[tokio::test]
    async fn a_takeover_whose_first_window_stops_short_of_its_observation_moves_the_token_no_further_than_it_scanned()
     {
        const FILLER: i64 = 3 * (BATCH * 4) as i64;
        let subscription = "wh_out_replaced_takeover_short";
        let dirs = [
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        ];
        let (w, a, b) = (
            crate::state::tests::a_state(&dirs[0]),
            crate::state::tests::a_state(&dirs[1]),
            crate::state::tests::a_state(&dirs[2]),
        );
        w.engine.create_collection("shop", "orders").unwrap();
        w.engine.create_collection("shop", "other").unwrap();
        a.engine.apply_batch(&creations(&w)).unwrap();
        b.engine.apply_batch(&creations(&w)).unwrap();
        let (addr, receiver) = a_keeping_receiver().await;
        register_seeded(&a, subscription, a_hook_listing(addr, &["insert", "outReplaced"]));
        a_moment();

        let w_other = w.engine.get_collection("shop", "other").unwrap();
        for id in 0..FILLER {
            w.engine.insert(&w_other, bson::doc! { "_id": id }).unwrap();
        }
        let fillers: Vec<_> =
            own_logged(&w).into_iter().filter(|e| e.kind == OpKind::Insert).collect();
        b.engine.apply_batch(&own_logged(&w)).unwrap();
        a_moment();

        let (_pd, peer, late) = a_swap_and_a_late_write(&b, 5);
        let z = out_replaced_told(&b);
        assert_eq!(z.len(), 1, "premise: B reported the late write once (its own observation z)");
        let other = b.engine.get_collection("shop", "other").unwrap();
        b.engine.insert(&other, bson::doc! { "_id": "u" }).unwrap();

        a.engine.apply_batch(&own_logged(&b)).unwrap();
        write_of(&a, 1, "a");
        a_keeping_pass(&a, node(0xAA), &mut Backoff::default()).await;
        let a_token = receiver.held().expect("premise: the receiver holds A's token");
        b.engine.apply_batch(&own_logged(&a)).unwrap();

        let issued = decode_token(subscription, &a_token)
            .and_then(|t| t.issued)
            .expect("premise: A's token reads");
        let first = fillers.first().expect("premise: W wrote fillers").stamp;
        let last = fillers.last().expect("premise: W wrote fillers").stamp;
        assert!(z[0].stamp.hlc > last.hlc, "premise: z is stamped above every filler of W");
        assert!(
            issued.delivered.get(w.engine.origin()) < first.hlc,
            "premise: A's token is below W's first filler: {:?}",
            issued.delivered
        );
        assert!(
            issued.delivered.get(b.engine.origin()) >= z[0].stamp.hlc,
            "premise: A's token covers z at B's origin: {:?}",
            issued.delivered
        );
        assert!(
            !issued.delivered.names(peer.origin()),
            "premise: A's token names no component at the stage peer's origin"
        );
        assert_eq!(
            place_of(&b, subscription).as_deref(),
            Some(a_token.as_str()),
            "premise: B's belief names A's token"
        );

        let before = receiver.heard().len();
        a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        let heard = receiver.heard();
        assert!(
            heard.len() == before + 1
                && heard.last().is_some_and(|h| h.events().is_empty() && h.status == 200),
            "premise: B's first pass sent an empty delivery, answered 200: {:?}",
            summary(&heard)
        );
        for _ in 0..5 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }
        let id = crate::out_replaced_event::out_replaced_event_id(
            orders_id(),
            &DocId::Int64(5),
            &late.stamp,
        );
        let sent: Vec<_> = receiver
            .heard()
            .iter()
            .flat_map(|h| h.events())
            .map(|e| (e["operationType"].clone(), e["eventId"].clone()))
            .collect();
        assert!(
            sent.iter().any(|(_, e)| *e == id.as_str()),
            "CLAIM: B sends its own outReplaced of the late write; the receiver heard {sent:?}"
        );
    }
    /// A first delivery's coverage of nothing is read from the member's own record only. B writes the swap's observation z and then
    /// more than two windows of writes the subscription does not take; A takes them all, and its first-delivery passes walk past z
    /// and write its coverage of nothing. B takes over before the receiver has been sent anything, and adopts A's record. CLAIM: B
    /// sends z, which no member is ever sent but B's own. Planning from A's coverage as well would pass z, and nobody would send it.
    #[tokio::test]
    async fn a_member_that_takes_over_a_first_delivery_sends_its_observation_a_scan_of_the_old_owner_passed()
     {
        const RUN: i64 = 2 * (BATCH * 4) as i64 + 50;
        let subscription = "wh_out_replaced_first_delivery_own_coverage";
        let dirs = [
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        ];
        let (w, a, b) = (
            crate::state::tests::a_state(&dirs[0]),
            crate::state::tests::a_state(&dirs[1]),
            crate::state::tests::a_state(&dirs[2]),
        );
        w.engine.create_collection("shop", "orders").unwrap();
        w.engine.create_collection("shop", "other").unwrap();
        a.engine.apply_batch(&creations(&w)).unwrap();
        b.engine.apply_batch(&creations(&w)).unwrap();
        let (addr, receiver) = a_keeping_receiver().await;
        register_seeded(&a, subscription, a_hook_listing(addr, &["insert", "outReplaced"]));
        a_moment();

        let (_pd, _peer, late) = a_swap_and_a_late_write(&b, 5);
        let z = out_replaced_told(&b);
        assert_eq!(z.len(), 1, "premise: B reported the late write once (its own observation z)");
        let other = b.engine.get_collection("shop", "other").unwrap();
        for id in 0..RUN {
            b.engine.insert(&other, bson::doc! { "_id": id }).unwrap();
        }
        a.engine.apply_batch(&own_logged(&b)).unwrap();
        for _ in 0..2 {
            a_keeping_pass(&a, node(0xAA), &mut Backoff::default()).await;
        }
        assert!(
            receiver.held().is_none() && receiver.heard().is_empty(),
            "premise: nothing has been sent to the receiver: {:?}",
            summary(&receiver.heard())
        );
        assert!(
            own_coverage_of(&a, subscription, "")
                .unwrap()
                .is_some_and(|c| c.get(b.engine.origin()) >= z[0].stamp.hlc),
            "premise: A's coverage of nothing passes z at B's origin"
        );

        b.engine.apply_batch(&own_logged(&a)).unwrap();
        assert!(record_of(&b, subscription, &b).is_none(), "premise: B holds no record of its own");
        assert!(
            read_coverage(&b, subscription, "").unwrap().get(b.engine.origin()) >= z[0].stamp.hlc,
            "premise: B holds A's coverage of nothing"
        );
        for _ in 0..4 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }
        let id = crate::out_replaced_event::out_replaced_event_id(
            orders_id(),
            &DocId::Int64(5),
            &late.stamp,
        );
        let sent: Vec<_> = receiver
            .heard()
            .iter()
            .flat_map(|h| h.events())
            .map(|e| (e["operationType"].clone(), e["eventId"].clone()))
            .collect();
        assert!(
            sent.iter().any(|(_, e)| *e == id.as_str()),
            "CLAIM: B sends its own outReplaced of the late write; the receiver heard {sent:?}"
        );
    }

    /// A tokenless subscription that lists outReplaced is registered on A AFTER B observed z (the registration covers z at B's
    /// origin, through B's later write u). B delivers it with no record of its own. CLAIM: z, which B observed before the
    /// subscription was registered, is not sent.
    #[tokio::test]
    async fn a_tokenless_member_sends_no_observation_it_made_before_the_subscription_was_registered()
     {
        let subscription = "wh_out_replaced_before_registration_tokenless";
        let dirs = [
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        ];
        let (w, a, b) = (
            crate::state::tests::a_state(&dirs[0]),
            crate::state::tests::a_state(&dirs[1]),
            crate::state::tests::a_state(&dirs[2]),
        );
        w.engine.create_collection("shop", "orders").unwrap();
        w.engine.create_collection("shop", "other").unwrap();
        a.engine.apply_batch(&creations(&w)).unwrap();
        b.engine.apply_batch(&creations(&w)).unwrap();
        let (addr, receiver) = a_telling_receiver().await;
        let (_pd, _peer, late) = a_swap_and_a_late_write(&b, 5);
        let z = out_replaced_told(&b);
        assert_eq!(z.len(), 1, "premise: B observed z");
        let other = b.engine.get_collection("shop", "other").unwrap();
        b.engine.insert(&other, bson::doc! { "_id": "u" }).unwrap();
        a.engine.apply_batch(&own_logged(&b)).unwrap();
        a_moment();
        register_seeded(
            &a,
            subscription,
            a_tokenless_hook_listing(addr, &["insert", "outReplaced"]),
        );
        a_moment();
        assert!(
            record_of(&a, subscription, &a)
                .is_some_and(|r| r.get(b.engine.origin()) > z[0].stamp.hlc),
            "premise: the registration seed covers z at B's origin"
        );
        b.engine.apply_batch(&own_logged(&a)).unwrap();
        assert!(record_of(&b, subscription, &b).is_none(), "premise: B holds no record of its own");
        for _ in 0..4 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }
        let id = crate::out_replaced_event::out_replaced_event_id(
            orders_id(),
            &DocId::Int64(5),
            &late.stamp,
        );
        let told = receiver.told_from(0);
        assert!(
            record_of(&b, subscription, &b).is_some(),
            "control: B passed and wrote its own record"
        );
        assert!(
            !told.iter().any(|e| e["eventId"] == id.as_str()),
            "CLAIM: z predates the registration and is not sent; heard {told:?}"
        );
    }

    /// The tokenless row above, and B writes again after the registration, and A delivers that write. A's record then passes the
    /// registration at B's origin, so B, which has no record of its own, adopts a place past what the registration holds there. CLAIM:
    /// B still lowers the place to the registration there and not to nothing, and z, which B observed before the registration, is
    /// not sent.
    #[tokio::test]
    async fn a_tokenless_member_whose_adopted_record_passes_the_registration_still_sends_no_observation_from_before_it()
     {
        let subscription = "wh_out_replaced_before_registration_adopted";
        let dirs = [
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        ];
        let (w, a, b) = (
            crate::state::tests::a_state(&dirs[0]),
            crate::state::tests::a_state(&dirs[1]),
            crate::state::tests::a_state(&dirs[2]),
        );
        w.engine.create_collection("shop", "orders").unwrap();
        w.engine.create_collection("shop", "other").unwrap();
        a.engine.apply_batch(&creations(&w)).unwrap();
        b.engine.apply_batch(&creations(&w)).unwrap();
        let (addr, receiver) = a_telling_receiver().await;
        let (_pd, _peer, late) = a_swap_and_a_late_write(&b, 5);
        let z = out_replaced_told(&b);
        assert_eq!(z.len(), 1, "premise: B observed z");
        let other = b.engine.get_collection("shop", "other").unwrap();
        b.engine.insert(&other, bson::doc! { "_id": "u" }).unwrap();
        a.engine.apply_batch(&own_logged(&b)).unwrap();
        a_moment();
        register_seeded(
            &a,
            subscription,
            a_tokenless_hook_listing(addr, &["insert", "outReplaced"]),
        );
        a_moment();
        let registered_at = record_of(&a, subscription, &a)
            .expect("premise: A holds the registration seed")
            .get(b.engine.origin());
        assert!(
            registered_at > z[0].stamp.hlc,
            "premise: the registration seed covers z at B's origin"
        );
        b.engine.insert(&other, bson::doc! { "_id": "v" }).unwrap();
        a.engine.apply_batch(&own_logged(&b)).unwrap();
        a_moment();
        write_of(&a, 1, "a");
        a_keeping_pass(&a, node(0xAA), &mut Backoff::default()).await;
        assert!(
            record_of(&a, subscription, &a)
                .is_some_and(|r| r.get(b.engine.origin()) > registered_at),
            "premise: A delivered a write after B's, so its record is past the registration at B's origin"
        );
        let sent_by_a = receiver.told_from(0).len();
        b.engine.apply_batch(&own_logged(&a)).unwrap();
        assert!(record_of(&b, subscription, &b).is_none(), "premise: B holds no record of its own");
        for _ in 0..4 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }
        let id = crate::out_replaced_event::out_replaced_event_id(
            orders_id(),
            &DocId::Int64(5),
            &late.stamp,
        );
        assert!(
            record_of(&b, subscription, &b).is_some(),
            "control: B passed and wrote its own record"
        );
        let told = receiver.told_from(sent_by_a);
        assert!(
            !told.iter().any(|e| e["eventId"] == id.as_str()),
            "CLAIM: z predates the registration and B does not send it; B's pass told {told:?}"
        );
    }

    /// The same with a receiver that keeps a token. Registered on A after z; A delivers first (its token covers z at B's origin);
    /// B takes over from it. CLAIM: z, from before the registration, is not sent.
    #[tokio::test]
    async fn a_member_that_takes_over_sends_no_observation_it_made_before_the_subscription_was_registered()
     {
        let subscription = "wh_out_replaced_before_registration_takeover";
        let dirs = [
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        ];
        let (w, a, b) = (
            crate::state::tests::a_state(&dirs[0]),
            crate::state::tests::a_state(&dirs[1]),
            crate::state::tests::a_state(&dirs[2]),
        );
        w.engine.create_collection("shop", "orders").unwrap();
        w.engine.create_collection("shop", "other").unwrap();
        a.engine.apply_batch(&creations(&w)).unwrap();
        b.engine.apply_batch(&creations(&w)).unwrap();
        let (addr, receiver) = a_keeping_receiver().await;
        let (_pd, _peer, late) = a_swap_and_a_late_write(&b, 5);
        let z = out_replaced_told(&b);
        assert_eq!(z.len(), 1, "premise: B observed z");
        let other = b.engine.get_collection("shop", "other").unwrap();
        b.engine.insert(&other, bson::doc! { "_id": "u" }).unwrap();
        a.engine.apply_batch(&own_logged(&b)).unwrap();
        a_moment();
        register_seeded(&a, subscription, a_hook_listing(addr, &["insert", "outReplaced"]));
        a_moment();
        write_of(&a, 1, "a");
        a_keeping_pass(&a, node(0xAA), &mut Backoff::default()).await;
        let a_token = receiver.held().expect("premise: the receiver holds A's token");
        b.engine.apply_batch(&own_logged(&a)).unwrap();
        assert_eq!(
            place_of(&b, subscription).as_deref(),
            Some(a_token.as_str()),
            "premise: B's belief names A's token"
        );
        let before = receiver.heard().len();
        for _ in 0..4 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }
        let id = crate::out_replaced_event::out_replaced_event_id(
            orders_id(),
            &DocId::Int64(5),
            &late.stamp,
        );
        let heard: Vec<_> = receiver
            .heard()
            .iter()
            .flat_map(|h| h.events())
            .map(|e| {
                (e["operationType"].clone(), e["eventId"].clone(), e["documentKey"]["_id"].clone())
            })
            .collect();
        assert!(receiver.heard().len() > before, "control: B sent something: {heard:?}");
        assert!(
            !heard.iter().any(|(_, e, _)| *e == id.as_str()),
            "CLAIM: z predates the registration and is not sent; heard {heard:?}"
        );
    }

    /// Replicate all entries from `entries` (authored by `author`) into `target`.
    fn apply_author_entries(target: &SharedState, entries: &[OplogEntry]) {
        apply_entries_to(&target.engine, entries);
    }

    /// [`apply_author_entries`] for an engine, so that a test hook that holds only the engine can apply entries too.
    fn apply_entries_to(engine: &kimmy_storage::Engine, entries: &[OplogEntry]) {
        let mut theirs = VersionVector::default();
        for entry in entries {
            theirs.observe(entry.stamp);
        }
        let mine = engine.witnessed_vector().unwrap();
        let mut outcome = kimmy_storage::SyncOutcome::default();
        engine
            .apply_peer_window_into(
                &theirs,
                Some(&mine),
                entries,
                kimmy_storage::PeerWindow {
                    scanned_to: entries.last().map_or(Hlc::ZERO, |e| e.stamp.hlc),
                    exhausted: true,
                    passed_through: None,
                    asked_partial: false,
                },
                &mut outcome,
            )
            .unwrap();
    }

    /// Create a stage on `author` with one staging document, replicate the unbound stage + staging
    /// write into `target`, and return `(stage_meta, author_entries_so_far)`.
    fn replicate_unbound_stage(
        target: &SharedState,
        author: &SharedState,
        physical: &str,
        staging_doc_id: i64,
        staging_val: &str,
    ) -> (kimmy_storage::CollectionMeta, Vec<OplogEntry>) {
        let stage = author
            .engine
            .create_stage(
                "shop",
                physical,
                kimmy_core::MergePolicy::Document,
                Hlc::new(u64::MAX / 2, 0),
            )
            .unwrap();
        author
            .engine
            .insert(&stage, bson::doc! { "_id": staging_doc_id, "v": staging_val })
            .unwrap();
        let entries = author
            .engine
            .read_oplog_from(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
            .unwrap();
        apply_author_entries(target, &entries);
        (stage, entries)
    }

    /// Apply a `BindCollection` entry authored by `author` for `shop.orders -> physical` at a
    /// stamp strictly above every write on both `target` and `author`, returning its `Hlc`.
    fn bind_orders_stage(
        target: &SharedState,
        author: &SharedState,
        prior_author_entries: &[OplogEntry],
        physical: &str,
    ) -> Hlc {
        let highest_target = target
            .engine
            .read_oplog_from(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
            .unwrap()
            .into_iter()
            .map(|e| e.stamp.hlc)
            .max()
            .unwrap_or(Hlc::ZERO);
        let highest_author =
            prior_author_entries.iter().map(|e| e.stamp.hlc).max().unwrap_or(Hlc::ZERO);
        let highest = highest_target.max(highest_author);
        let bind_hlc = highest.successor();
        let bind_stamp = Stamp::new(bind_hlc, author.engine.node_id(), author.engine.epoch());
        // A writer's own clock stamps its binding, so whatever it writes next is above it: advance
        // the author's clock past the binding so a later stage cannot collide with its stamp.
        author.engine.advance_clock_past(&bind_stamp);
        let bind = OplogEntry {
            stamp: bind_stamp,
            kind: OpKind::BindCollection,
            collection: kimmy_core::CollectionId::derive("shop", "orders"),
            doc_id: None,
            body: Some(
                bson::serialize_to_vec(&kimmy_core::swap::CollectionBind {
                    db: "shop".into(),
                    name: "orders".into(),
                    physical: physical.into(),
                })
                .unwrap(),
            ),
            meta: None,
        };
        let mut all = prior_author_entries.to_vec();
        all.push(bind);
        apply_author_entries(target, &all);
        bind_hlc
    }

    /// Write a document into whichever physical collection currently serves `shop.orders` and
    /// return its oplog entry.
    fn write_visible_order(state: &SharedState, id: i64, v: &str) -> OplogEntry {
        let resolved = state.engine.resolve("shop", "orders").unwrap();
        state.engine.insert(&resolved.meta, bson::doc! { "_id": id, "v": v }).unwrap();
        state
            .engine
            .read_oplog_from(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
            .unwrap()
            .into_iter()
            .rfind(|e| e.collection == resolved.meta.id && e.doc_id == Some(DocId::Int64(id)))
            .expect("the inserted document's entry is in the oplog")
    }

    async fn run_swap_passes(s: &SharedState, me: NodeId) {
        for _ in 0..4 {
            a_keeping_pass(s, me, &mut Backoff::default()).await;
        }
    }

    #[tokio::test]
    async fn a_replacing_flip_sends_collection_replaced_skips_staging_writes_and_delivers_post_flip_writes()
     {
        let dir = tempfile::tempdir().unwrap();
        let author_dir = tempfile::tempdir().unwrap();
        let s = crate::state::tests::a_state(&dir);
        let author = crate::state::tests::a_state(&author_dir);
        s.engine.create_collection("shop", "orders").unwrap();

        let (keep_addr, keep_rx) = a_keeping_receiver().await;
        let (bare_addr, bare_rx) = a_telling_receiver().await;
        let mut keep_hook = hook_for(keep_addr, true);
        keep_hook.insert("operations", vec!["insert"]);
        let mut bare_hook = hook_for(bare_addr, false);
        bare_hook.insert("operations", vec!["insert"]);
        register_seeded(&s, "wh_swap_keep", keep_hook);
        register_seeded(&s, "wh_swap_bare", bare_hook);

        let me = node(0x51);

        // Pre-flip write on identity.
        a_moment();
        write_visible_order(&s, 1, "old");
        run_swap_passes(&s, me).await;
        assert!(
            keep_rx.applied().iter().any(|e| e["documentKey"]["_id"] == 1
                && e["collection"] == "orders"
                && e["fullDocument"]["v"] == "old"),
            "keeping receiver receives pre-flip doc 1: {:?}",
            keep_rx.applied()
        );
        assert!(
            bare_rx
                .told_from(0)
                .iter()
                .any(|e| e["documentKey"]["_id"] == 1 && e["collection"] == "orders"),
            "tokenless receiver receives pre-flip doc 1: {:?}",
            bare_rx.told_from(0)
        );

        // Unbound stage 1 + staging write: NEVER delivered to either receiver.
        a_moment();
        let (stage1, stage1_entries) =
            replicate_unbound_stage(&s, &author, "orders.__stg.swaptest1", 10, "staged-1");
        run_swap_passes(&s, me).await;
        assert!(
            !keep_rx.applied().iter().any(|e| e["documentKey"]["_id"] == 10),
            "keeping receiver must never see unbound staging doc 10: {:?}",
            keep_rx.applied()
        );
        assert!(
            !bare_rx.told_from(0).iter().any(|e| e["documentKey"]["_id"] == 10),
            "tokenless receiver must never see unbound staging doc 10: {:?}",
            bare_rx.told_from(0)
        );
        assert!(
            !keep_rx.applied().iter().any(|e| e["operationType"] == "invalidate"),
            "no invalidate before bind: {:?}",
            keep_rx.applied()
        );

        // Flip 1: bind stage 1 to shop.orders.
        let s1 = bind_orders_stage(&s, &author, &stage1_entries, &stage1.name);
        let view1 = s.engine.webhook_collection_view("shop", "orders").unwrap();
        assert_eq!(
            (view1.removal, view1.cause, view1.visible_id),
            (
                kimmy_storage::RemovalTime::Complete(s1),
                kimmy_storage::RemovalCause::Replaced,
                Some(stage1.id)
            ),
            "premise: view1 after bind 1 = {view1:?}"
        );
        run_swap_passes(&s, me).await;

        let keep_invs: Vec<_> =
            keep_rx.applied().into_iter().filter(|e| e["operationType"] == "invalidate").collect();
        assert_eq!(
            keep_invs.len(),
            1,
            "keeping receiver gets ONE invalidate on flip 1: {keep_invs:?}"
        );
        assert_eq!(keep_invs[0]["reason"], "CollectionReplaced");
        assert_eq!(keep_invs[0]["clusterTime"], s1.to_string());
        assert_eq!(keep_invs[0]["collection"], "orders");

        let bare_invs: Vec<_> = bare_rx
            .told_from(0)
            .into_iter()
            .filter(|e| e["operationType"] == "invalidate")
            .collect();
        assert_eq!(
            bare_invs.len(),
            1,
            "tokenless receiver gets ONE invalidate on flip 1: {bare_invs:?}"
        );
        assert_eq!(bare_invs[0]["reason"], "CollectionReplaced");
        assert_eq!(bare_invs[0]["clusterTime"], s1.to_string());
        assert_eq!(bare_invs[0]["collection"], "orders");

        // Pre-flip staging write doc 10 is STILL never delivered after the flip.
        assert!(
            !keep_rx.applied().iter().any(|e| e["documentKey"]["_id"] == 10),
            "keeping receiver must never receive pre-flip staging doc 10: {:?}",
            keep_rx.applied()
        );
        assert!(
            !bare_rx.told_from(0).iter().any(|e| e["documentKey"]["_id"] == 10),
            "tokenless receiver must never receive pre-flip staging doc 10: {:?}",
            bare_rx.told_from(0)
        );

        // Post-flip write on the visible bound stage 1 IS delivered under logical name "orders".
        let post1 = write_visible_order(&s, 20, "after-flip-1");
        assert!(post1.stamp.hlc > s1, "premise: post-flip write is stamped above s1");
        assert_eq!(post1.collection, stage1.id, "premise: write went to bound stage 1");
        run_swap_passes(&s, me).await;

        assert!(
            keep_rx.applied().iter().any(|e| e["documentKey"]["_id"] == 20
                && e["collection"] == "orders"
                && e["fullDocument"]["v"] == "after-flip-1"),
            "keeping receiver receives post-flip doc 20 with logical name and fullDocument: {:?}",
            keep_rx.applied()
        );
        assert!(
            bare_rx
                .told_from(0)
                .iter()
                .any(|e| e["documentKey"]["_id"] == 20 && e["collection"] == "orders"),
            "tokenless receiver receives post-flip doc 20 with logical name: {:?}",
            bare_rx.told_from(0)
        );

        // Second flip (stage 1 -> stage 2): staging doc 30 skipped, second CollectionReplaced sent,
        // and post-flip-2 doc 40 delivered under logical name "orders".
        let (stage2, stage2_entries) =
            replicate_unbound_stage(&s, &author, "orders.__stg.swaptest2", 30, "staged-2");
        let s2 = bind_orders_stage(&s, &author, &stage2_entries, &stage2.name);
        assert!(s2 > s1, "premise: second flip is stamped above first");
        run_swap_passes(&s, me).await;

        let keep_invs: Vec<_> =
            keep_rx.applied().into_iter().filter(|e| e["operationType"] == "invalidate").collect();
        assert_eq!(keep_invs.len(), 2, "keeping receiver gets second invalidate on flip 2");
        assert_eq!(keep_invs[1]["reason"], "CollectionReplaced");
        assert_eq!(keep_invs[1]["clusterTime"], s2.to_string());

        let bare_invs: Vec<_> = bare_rx
            .told_from(0)
            .into_iter()
            .filter(|e| e["operationType"] == "invalidate")
            .collect();
        assert_eq!(bare_invs.len(), 2, "tokenless receiver gets second invalidate on flip 2");
        assert_eq!(bare_invs[1]["reason"], "CollectionReplaced");
        assert_eq!(bare_invs[1]["clusterTime"], s2.to_string());

        assert!(
            !keep_rx.applied().iter().any(|e| e["documentKey"]["_id"] == 30)
                && !bare_rx.told_from(0).iter().any(|e| e["documentKey"]["_id"] == 30),
            "pre-flip staging doc 30 on stage 2 is never delivered"
        );

        let post2 = write_visible_order(&s, 40, "after-flip-2");
        assert!(post2.stamp.hlc > s2, "premise: post-flip-2 write is stamped above s2");
        run_swap_passes(&s, me).await;

        assert!(
            keep_rx.applied().iter().any(|e| e["documentKey"]["_id"] == 40
                && e["collection"] == "orders"
                && e["fullDocument"]["v"] == "after-flip-2"),
            "keeping receiver receives post-flip-2 doc 40: {:?}",
            keep_rx.applied()
        );
        assert!(
            bare_rx
                .told_from(0)
                .iter()
                .any(|e| e["documentKey"]["_id"] == 40 && e["collection"] == "orders"),
            "tokenless receiver receives post-flip-2 doc 40: {:?}",
            bare_rx.told_from(0)
        );
    }

    #[tokio::test]
    async fn a_drop_after_a_flip_sends_collection_dropped_and_recreated_writes_are_delivered() {
        let dir = tempfile::tempdir().unwrap();
        let author_dir = tempfile::tempdir().unwrap();
        let s = crate::state::tests::a_state(&dir);
        let author = crate::state::tests::a_state(&author_dir);
        s.engine.create_collection("shop", "orders").unwrap();

        let (keep_addr, keep_rx) = a_keeping_receiver().await;
        let (bare_addr, bare_rx) = a_telling_receiver().await;
        register_seeded(&s, "wh_drop_after_flip_keep", hook_for(keep_addr, true));
        register_seeded(&s, "wh_drop_after_flip_bare", hook_for(bare_addr, false));

        let me = node(0x52);

        // Flip to stage 1 and deliver a post-flip write.
        let (stage1, stage1_entries) =
            replicate_unbound_stage(&s, &author, "orders.__stg.dropafterflip1", 10, "staged");
        let _s1 = bind_orders_stage(&s, &author, &stage1_entries, &stage1.name);
        run_swap_passes(&s, me).await;

        let on_stage = write_visible_order(&s, 20, "on-stage");
        assert_eq!(on_stage.collection, stage1.id, "premise: write went to bound stage 1");
        run_swap_passes(&s, me).await;
        assert!(keep_rx.applied().iter().any(|e| e["documentKey"]["_id"] == 20));
        assert!(bare_rx.told_from(0).iter().any(|e| e["documentKey"]["_id"] == 20));

        // Logically drop shop.orders after the flip.
        s.engine.drop_collection("shop", "orders").unwrap();
        run_swap_passes(&s, me).await;

        let keep_reasons: Vec<_> = keep_rx
            .applied()
            .into_iter()
            .filter(|e| e["operationType"] == "invalidate")
            .map(|e| e["reason"].as_str().unwrap_or_default().to_string())
            .collect();
        assert_eq!(
            keep_reasons,
            vec!["CollectionReplaced", "CollectionDropped"],
            "keeping receiver sees CollectionReplaced then CollectionDropped"
        );
        let bare_reasons: Vec<_> = bare_rx
            .told_from(0)
            .into_iter()
            .filter(|e| e["operationType"] == "invalidate")
            .map(|e| e["reason"].as_str().unwrap_or_default().to_string())
            .collect();
        assert_eq!(
            bare_reasons,
            vec!["CollectionReplaced", "CollectionDropped"],
            "tokenless receiver sees CollectionReplaced then CollectionDropped"
        );

        // Recreate shop.orders (backed by a hidden __rc. physical) and write doc 50.
        s.engine.create_collection("shop", "orders").unwrap();
        let recreated = write_visible_order(&s, 50, "recreated");
        assert_ne!(
            recreated.collection,
            kimmy_core::CollectionId::derive("shop", "orders"),
            "premise: recreated collection is served by a hidden physical id"
        );
        run_swap_passes(&s, me).await;

        assert!(
            keep_rx.applied().iter().any(|e| e["documentKey"]["_id"] == 50
                && e["collection"] == "orders"
                && e["fullDocument"]["v"] == "recreated"),
            "keeping receiver receives recreated doc 50 under logical name: {:?}",
            keep_rx.applied()
        );
        assert!(
            bare_rx
                .told_from(0)
                .iter()
                .any(|e| e["documentKey"]["_id"] == 50 && e["collection"] == "orders"),
            "tokenless receiver receives recreated doc 50 under logical name: {:?}",
            bare_rx.told_from(0)
        );
    }

    #[tokio::test]
    async fn a_pre_flip_write_arrives_before_collection_replaced_and_a_post_flip_subscription_gets_no_stale_invalidate()
     {
        let dir = tempfile::tempdir().unwrap();
        let author_dir = tempfile::tempdir().unwrap();
        let s = crate::state::tests::a_state(&dir);
        let author = crate::state::tests::a_state(&author_dir);
        s.engine.create_collection("shop", "orders").unwrap();

        let (pre_addr, pre_rx) = a_keeping_receiver().await;
        register_seeded(&s, "wh_order_pre", hook_for(pre_addr, true));

        let me = node(0x53);

        // Deliver initial doc 1 so the receiver holds a token.
        a_moment();
        write_visible_order(&s, 1, "initial");
        run_swap_passes(&s, me).await;
        let before = pre_rx.applied().len();

        // Commit pre-flip doc 2, staging doc 10, AND the bind all before the next pass.
        a_moment();
        write_visible_order(&s, 2, "last-before-flip");
        let (stage1, stage1_entries) =
            replicate_unbound_stage(&s, &author, "orders.__stg.ordercheck1", 10, "staged");
        let s1 = bind_orders_stage(&s, &author, &stage1_entries, &stage1.name);
        run_swap_passes(&s, me).await;

        let order = applied_order_from(&pre_rx, before);
        assert_eq!(
            order,
            vec!["2", "inv"],
            "pre-flip doc 2 is delivered before CollectionReplaced, and staging doc 10 is skipped"
        );
        let inv = pre_rx
            .applied()
            .into_iter()
            .find(|e| e["operationType"] == "invalidate")
            .expect("CollectionReplaced was delivered");
        assert_eq!(inv["reason"], "CollectionReplaced");
        assert_eq!(inv["clusterTime"], s1.to_string());

        // Register a new subscription AFTER the flip, seeding endedThrough from Engine::removal_time
        // just as POST /webhooks does.
        let (post_addr, post_rx) = a_keeping_receiver().await;
        let baseline = s.engine.removal_time("shop", "orders").unwrap();
        assert_eq!(
            baseline,
            kimmy_storage::RemovalTime::Complete(s1),
            "removal_time reports the flip timestamp for new webhook registration"
        );
        {
            let meta = s.engine.get_collection(WEBHOOKS_DB, WEBHOOKS_COLLECTION).unwrap();
            let progress = progress_collection(&s).unwrap();
            let mut doc = bson::doc! { "_id": "wh_order_post" };
            doc.extend(hook_for(post_addr, true));
            s.engine
                .write_batch(kimmy_storage::WriterHolder::Write, |scope| {
                    let now = s.engine.version_vector()?;
                    let (seed_id, seed) = progress_seed(&s, "wh_order_post", &now, Some(s1));
                    scope.insert(&meta, doc)?;
                    scope.replace(&progress, &seed_id, seed, true)?;
                    Ok(())
                })
                .unwrap();
        }

        write_visible_order(&s, 20, "post-sub-write");
        run_swap_passes(&s, me).await;

        assert!(
            post_rx.applied().iter().any(|e| e["documentKey"]["_id"] == 20
                && e["collection"] == "orders"
                && e["fullDocument"]["v"] == "post-sub-write"),
            "post-flip subscription receives doc 20: {:?}",
            post_rx.applied()
        );
        assert!(
            !post_rx.applied().iter().any(|e| e["operationType"] == "invalidate"),
            "post-flip subscription does not receive a stale CollectionReplaced: {:?}",
            post_rx.applied()
        );
    }

    /// A write to the replaced collection that is stamped above the bind and reaches the delivering member after the flip is
    /// not delivered, to either kind of receiver: the collection the name answers with is the stage, and the late write is
    /// lost by the flip, as a stream of the name does not hand it either. A write to the stage after the flip, made on the
    /// same member afterwards, is.
    #[tokio::test]
    async fn a_late_write_to_the_replaced_collection_above_the_bind_is_not_delivered_after_the_flip()
     {
        let (sd, cd, ad) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        let s = crate::state::tests::a_state(&sd);
        let author = crate::state::tests::a_state(&cd);
        let unflipped = crate::state::tests::a_state(&ad);
        s.engine.create_collection("shop", "orders").unwrap();
        unflipped.engine.create_collection("shop", "orders").unwrap();
        let (keep_addr, keep_rx) = a_keeping_receiver().await;
        let (bare_addr, bare_rx) = a_telling_receiver().await;
        register_seeded(&s, "wh_late_keep", hook_for(keep_addr, true));
        register_seeded(&s, "wh_late_bare", hook_for(bare_addr, false));
        let me = node(0x65);
        let (stage, stage_entries) =
            replicate_unbound_stage(&s, &author, "orders.__stg.latewrite1", 10, "staged");
        let bind_at = bind_orders_stage(&s, &author, &stage_entries, &stage.name);
        run_swap_passes(&s, me).await;
        // A member that has not heard of the flip writes to the name, above the bind, and its write reaches S.
        std::thread::sleep(Duration::from_millis(80));
        let late = write_visible_order(&unflipped, 99, "late");
        assert!(late.stamp.hlc > bind_at, "premise: the late write is stamped above the bind");
        assert_ne!(late.collection, stage.id, "premise: it is a write to the replaced collection");
        apply_author_entries(&s, std::slice::from_ref(&late));
        run_swap_passes(&s, me).await;
        a_moment();
        write_visible_order(&s, 20, "after");
        run_swap_passes(&s, me).await;
        for (leg, events) in [("keeping", keep_rx.applied()), ("tokenless", bare_rx.told_from(0))] {
            assert!(
                events.iter().any(|e| e["documentKey"]["_id"] == 20),
                "premise: the {leg} receiver is sent the write to the stage: {events:?}"
            );
            assert!(
                !events.iter().any(|e| e["documentKey"]["_id"] == 99),
                "the {leg} receiver is not sent the late write to the replaced collection: {events:?}"
            );
        }
    }

    /// **The mark a webhook owes is that of the physical collection the name is served by.** After a flip the identity is
    /// buried: its mark is gone with it, and a read by the logical name reaches the stage. A replayed write below the
    /// member's witnessed vector raises the serving stage's webhook mark, and the receiver is owed it; read from the
    /// identity's own row, nothing would be.
    #[tokio::test]
    async fn the_mark_a_page_raises_on_the_stage_a_flipped_name_is_served_by_is_owed() {
        let (sd, cd) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let s = crate::state::tests::a_state(&sd);
        let author = crate::state::tests::a_state(&cd);
        s.engine.create_collection("shop", "orders").unwrap();
        // a field collection raises its webhook mark when a replayed write lands below what S already witnessed
        let stage = author
            .engine
            .create_stage(
                "shop",
                "orders.__stg.marked1",
                kimmy_core::MergePolicy::Field,
                Hlc::new(u64::MAX / 2, 0),
            )
            .unwrap();
        author.engine.insert(&stage, bson::doc! { "_id": 10, "v": "staged" }).unwrap();
        let stage_entries = author
            .engine
            .read_oplog_from(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
            .unwrap();
        apply_author_entries(&s, &stage_entries);
        let bind_hlc = bind_orders_stage(&s, &author, &stage_entries, &stage.name);
        // Move the author's clock past the binding it stamped, so subsequent writes of the author
        // sort above the bind regardless of wall clock.
        author.engine.advance_clock_past(&Stamp::new(
            bind_hlc,
            author.engine.node_id(),
            author.engine.epoch(),
        ));
        let job = Job {
            id: "wh_marked".to_string(),
            url: String::new(),
            secret: String::new(),
            database: "shop".to_string(),
            collection: "orders".to_string(),
            collection_id: kimmy_core::CollectionId::derive("shop", "orders").0,
            operations: Vec::new(),
            filter: None,
            filter_apart: false,
            max_attempts: None,
            dead_letter_collection: None,
            semantic: None,
            shadow_id: None,
            keeps_token: false,
        };
        let pays = |s: &SharedState| {
            pays_of(s, &job, &VersionVector::new(), &SpanTold::default(), false, &[])
                .expect("the read is answered")
        };
        assert!(
            s.engine.resolve("shop", "orders").unwrap().meta.mark.for_webhooks().is_none(),
            "premise: the serving stage has no mark yet"
        );
        assert!(pays(&s).due.mark.is_none(), "nothing is owed before the serving stage is marked");
        // The author writes to the stage above the bind, then writes a later entry to another
        // collection. S applies the later entry first so its witnessed vector for the author moves
        // past the stage write; when the stage write then arrives, it lands below what S has
        // already witnessed and raises the serving stage's webhook mark deterministically.
        a_moment();
        author.engine.insert(&stage, bson::doc! { "_id": 11, "v": "paged" }).unwrap();
        let late: Vec<_> = author
            .engine
            .read_oplog_from(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
            .unwrap()
            .into_iter()
            .filter(|e| {
                e.collection == stage.id && e.kind.is_document() && !stage_entries.contains(e)
            })
            .collect();
        assert_eq!(late.len(), 1, "premise: the document's own entry is the one S lacks");
        assert!(late[0].stamp.hlc > bind_hlc, "premise: the stage write is stamped above the bind");
        a_moment();
        let notes = author
            .engine
            .create_collection_with_policy("shop", "notes", kimmy_core::MergePolicy::Field, None)
            .unwrap();
        author.engine.insert(&notes, bson::doc! { "_id": 1, "n": 1 }).unwrap();
        let notes_entries: Vec<_> = author
            .engine
            .read_oplog_from(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
            .unwrap()
            .into_iter()
            .filter(|e| e.collection == notes.id)
            .collect();
        apply_author_entries(&s, &notes_entries);
        assert!(
            s.engine.witnessed_vector().unwrap().get(author.engine.origin()) > late[0].stamp.hlc,
            "premise: S has already witnessed the author past the stage write"
        );
        apply_author_entries(&s, &late);
        let raised = s.engine.resolve("shop", "orders").unwrap().meta.mark.for_webhooks();
        assert!(raised.is_some(), "premise: the replayed write raised the serving stage's mark");
        let owed = pays(&s).due.mark;
        assert_eq!(
            owed.map(|(member, time)| (member, Some(time))),
            Some((s.engine.origin(), raised)),
            "the receiver is owed the serving stage's mark, as this member's"
        );
    }
    /// A post-flip write made on another member (A, which has the flip) reaches the delivering member (S) before the
    /// binding does, because the binding's origin (the `$out` writer) is another member. The receiver was already told
    /// the flip (`endedThrough` = the bind's time, as after a takeover from A). S's view does not match the write while
    /// the stage is unbound here, so S holds its place below the write until the binding arrives, and then sends it. The
    /// write S's own client made to the name before it flipped, above the bind, is a late write of the replaced
    /// collection and is never sent. S tells nothing of the flip: the receiver was told.
    #[tokio::test]
    async fn a_post_flip_write_that_reaches_a_member_before_the_binding_is_sent_once_the_binding_arrives()
     {
        let (sd, cd, ad) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        let s = crate::state::tests::a_state(&sd);
        let author = crate::state::tests::a_state(&cd);
        let a = crate::state::tests::a_state(&ad);
        s.engine.create_collection("shop", "orders").unwrap();
        a_moment();
        write_visible_order(&s, 1, "identity");
        a_moment();
        let (stage, stage_entries) =
            replicate_unbound_stage(&s, &author, "orders.__stg.takeover1", 10, "staged");
        // A has the stage and the binding; S has the stage only.
        let t2 = bind_orders_stage(&a, &author, &stage_entries, &stage.name);
        assert_eq!(
            a.engine.resolve("shop", "orders").unwrap().physical,
            stage.name,
            "premise: A flipped"
        );
        let bind = a
            .engine
            .read_oplog_from(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
            .unwrap()
            .into_iter()
            .find(|e| e.kind == OpKind::BindCollection)
            .expect("premise: A holds the binding");
        // The receiver was told the flip by A (a takeover), and S's place is S's version vector now.
        let (keep_addr, keep_rx) = a_keeping_receiver().await;
        {
            let meta =
                s.engine.create_system_collection(WEBHOOKS_DB, WEBHOOKS_COLLECTION).unwrap_or_else(
                    |_| s.engine.get_collection(WEBHOOKS_DB, WEBHOOKS_COLLECTION).unwrap(),
                );
            let progress = progress_collection(&s).unwrap();
            let mut doc = bson::doc! { "_id": "wh_takeover" };
            doc.extend(hook_for(keep_addr, true));
            s.engine
                .write_batch(kimmy_storage::WriterHolder::Write, |scope| {
                    let now = s.engine.version_vector()?;
                    let (seed_id, seed) = progress_seed(&s, "wh_takeover", &now, Some(t2));
                    scope.insert(&meta, doc)?;
                    scope.replace(&progress, &seed_id, seed, true)?;
                    Ok(())
                })
                .unwrap();
        }
        let me = node(0x64);
        // A post-flip write on A, to the stage it serves, reaches S ahead of the binding.
        a_moment();
        let post = write_visible_order(&a, 77, "post-flip-on-A");
        assert!(
            post.stamp.hlc > t2 && post.collection == stage.id,
            "premise: post-flip, on the stage"
        );
        apply_author_entries(&s, std::slice::from_ref(&post));
        assert!(
            s.engine.resolve("shop", "orders").unwrap().physical == "orders",
            "premise: S has not flipped"
        );
        // A client of S, which has not flipped, writes to the name: the identity, stamped above A's write.
        let on_s = write_visible_order(&s, 66, "late-on-S");
        assert!(on_s.stamp > post.stamp, "premise: S's write is stamped above A's");
        run_swap_passes(&s, me).await;
        // The binding reaches S.
        let mut all = stage_entries.clone();
        all.push(bind);
        apply_author_entries(&s, &all);
        assert_eq!(
            s.engine.resolve("shop", "orders").unwrap().physical,
            stage.name,
            "premise: S flipped"
        );
        run_swap_passes(&s, me).await;
        // Sentinel: a write on S after its flip is delivered.
        a_moment();
        write_visible_order(&s, 88, "post-flip-on-S");
        run_swap_passes(&s, me).await;
        assert!(
            keep_rx.applied().iter().any(|e| e["documentKey"]["_id"] == 88),
            "premise: S delivers its own post-flip write: {:?}",
            keep_rx.applied()
        );
        let applied = keep_rx.applied();
        assert!(
            applied.iter().any(|e| e["documentKey"]["_id"] == 77),
            "the write that reached the member before the binding is sent once it has the binding: {applied:?}"
        );
        assert!(
            !applied.iter().any(|e| e["documentKey"]["_id"] == 66),
            "the write made to the replaced collection above the bind is never sent: {applied:?}"
        );
        assert!(
            !applied.iter().any(|e| e["operationType"] == "invalidate"),
            "this member owes the receiver no invalidate: it was told the flip: {applied:?}"
        );
    }

    /// The entry of `state`'s oplog that binds `shop.orders`.
    fn the_binding_in(state: &SharedState) -> OplogEntry {
        state
            .engine
            .read_oplog_from(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
            .unwrap()
            .into_iter()
            .find(|e| e.kind == OpKind::BindCollection)
            .expect("premise: the member holds the binding")
    }

    /// A receiver with no token. S has the stage's writes and the post-flip write of a third member (C, which has the flip), and
    /// learns neither the binding nor what the receiver was told of it until later: the record that tells it arrives
    /// together with the binding. S's passes before that do not know that the flip was told, so a hold that depended on that
    /// knowledge would let its place pass the write; the write waits for the binding whatever S knows, and is sent once it
    /// has it.
    #[tokio::test]
    async fn a_receiver_with_no_token_gets_a_post_flip_write_held_before_this_member_learned_the_flip_was_told()
     {
        let (sd, cd, ad) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        let s = crate::state::tests::a_state(&sd);
        let author = crate::state::tests::a_state(&cd);
        let c = crate::state::tests::a_state(&ad);
        s.engine.create_collection("shop", "orders").unwrap();
        let (bare_addr, bare_rx) = a_telling_receiver().await;
        register_seeded(&s, "wh_toldlate", hook_for(bare_addr, false));
        let me = node(0x67);
        a_moment();
        write_visible_order(&s, 1, "identity");
        run_swap_passes(&s, me).await;
        a_moment();
        let (stage, stage_entries) =
            replicate_unbound_stage(&s, &author, "orders.__stg.toldlate", 10, "staged");
        let tb = bind_orders_stage(&c, &author, &stage_entries, &stage.name);
        let bind = the_binding_in(&c);
        a_moment();
        let post = write_visible_order(&c, 77, "post-flip-on-C");
        assert!(
            post.stamp.hlc > tb && post.collection == stage.id,
            "premise: post-flip, on the stage"
        );
        apply_author_entries(&s, std::slice::from_ref(&post));
        a_moment();
        write_visible_order(&s, 66, "late-on-S");
        run_swap_passes(&s, me).await;
        assert!(
            !bare_rx.told_from(0).iter().any(|e| e["documentKey"]["_id"] == 77),
            "premise: the write is not sent while the binding is not here: {:?}",
            bare_rx.told_from(0)
        );
        // What the receiver was told of the flip reaches S, with the binding.
        {
            let progress = progress_collection(&s).unwrap();
            let (id, mut record) =
                progress_record_of(node(0x66), "wh_toldlate", &VersionVector::new());
            record.insert(ENDED_THROUGH_FIELD, hlc_binary(tb));
            s.engine
                .write_batch(kimmy_storage::WriterHolder::Write, |scope| {
                    scope.replace(&progress, &id, record, true)?;
                    Ok(())
                })
                .unwrap();
        }
        let mut all = stage_entries.clone();
        all.push(bind);
        apply_author_entries(&s, &all);
        assert_eq!(
            s.engine.resolve("shop", "orders").unwrap().physical,
            stage.name,
            "premise: S flipped"
        );
        let at = bare_rx.told_from(0).len();
        run_swap_passes(&s, me).await;
        let told = bare_rx.told_from(0);
        assert!(
            told[at..].iter().any(|e| e["documentKey"]["_id"] == 77),
            "the write held for the binding is sent once the member has it: {told:?}"
        );
        assert!(
            !told[at..].iter().any(|e| e["operationType"] == "invalidate"),
            "the receiver was told the flip, so none is owed: {told:?}"
        );
        assert!(
            !told.iter().any(|e| e["documentKey"]["_id"] == 66),
            "the write made to the replaced collection above the bind is never sent: {told:?}"
        );
    }

    /// The stage and the post-flip write land on S between the pass's view and its cap, so the view has no stage to
    /// classify the write by: the stage list is read after the window, and holds the write for the binding.
    #[tokio::test]
    async fn a_stage_and_a_post_flip_write_that_land_between_the_view_and_the_cap_wait_for_the_binding()
     {
        let (sd, cd, ad) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        let s = crate::state::tests::a_state(&sd);
        let author = crate::state::tests::a_state(&cd);
        let a = crate::state::tests::a_state(&ad);
        s.engine.create_collection("shop", "orders").unwrap();
        a_moment();
        write_visible_order(&s, 1, "identity");
        a_moment();
        let (stage, stage_entries) =
            replicate_unbound_stage(&a, &author, "orders.__stg.between1", 10, "staged");
        let t2 = bind_orders_stage(&a, &author, &stage_entries, &stage.name);
        let bind = the_binding_in(&a);
        a_moment();
        let post = write_visible_order(&a, 77, "post-flip-on-A");
        assert!(
            post.stamp.hlc > t2 && post.collection == stage.id,
            "premise: post-flip, on the stage"
        );
        let (keep_addr, keep_rx) = a_keeping_receiver().await;
        {
            let meta =
                s.engine.create_system_collection(WEBHOOKS_DB, WEBHOOKS_COLLECTION).unwrap_or_else(
                    |_| s.engine.get_collection(WEBHOOKS_DB, WEBHOOKS_COLLECTION).unwrap(),
                );
            let progress = progress_collection(&s).unwrap();
            let mut doc = bson::doc! { "_id": "wh_between" };
            doc.extend(hook_for(keep_addr, true));
            s.engine
                .write_batch(kimmy_storage::WriterHolder::Write, |scope| {
                    let now = s.engine.version_vector()?;
                    let (seed_id, seed) = progress_seed(&s, "wh_between", &now, Some(t2));
                    scope.insert(&meta, doc)?;
                    scope.replace(&progress, &seed_id, seed, true)?;
                    Ok(())
                })
                .unwrap();
        }
        let me = node(0x68);
        let engine = Arc::clone(&s.engine);
        let (landing, post_in) = (stage_entries.clone(), post.clone());
        let once = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let ran = Arc::clone(&once);
        let mut backoff = Backoff::default().with_before_read_hook(move || {
            if !once.swap(true, std::sync::atomic::Ordering::SeqCst) {
                apply_entries_to(&engine, &landing);
                apply_entries_to(&engine, std::slice::from_ref(&post_in));
                let r = engine.resolve("shop", "orders").unwrap();
                engine.insert(&r.meta, bson::doc! { "_id": 66, "v": "late-on-S" }).unwrap();
            }
        });
        a_keeping_pass(&s, me, &mut backoff).await;
        assert!(ran.load(std::sync::atomic::Ordering::SeqCst), "premise: the seam ran");
        assert!(
            !keep_rx.applied().iter().any(|e| e["documentKey"]["_id"] == 77),
            "the write is not sent while the binding is not here: {:?}",
            keep_rx.applied()
        );
        apply_entries_to(&s.engine, std::slice::from_ref(&bind));
        assert_eq!(
            s.engine.resolve("shop", "orders").unwrap().physical,
            stage.name,
            "premise: S flipped"
        );
        run_swap_passes(&s, me).await;
        assert!(
            keep_rx.applied().iter().any(|e| e["documentKey"]["_id"] == 77),
            "the write is sent once the member has the binding: {:?}",
            keep_rx.applied()
        );
    }

    /// A stage that is not bound holds back nothing, and one that is abandoned owes the receiver nothing: the identity's
    /// writes go on while the stage stands unbound, with the stage's own creator's staging writes never sent, and when the
    /// stage is abandoned instead of bound nothing is told and nothing of the stage is sent.
    #[tokio::test]
    async fn an_unbound_stage_holds_back_no_change_and_an_abandoned_stage_owes_nothing() {
        let (sd, cd) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let s = crate::state::tests::a_state(&sd);
        let author = crate::state::tests::a_state(&cd);
        s.engine.create_collection("shop", "orders").unwrap();
        let (keep_addr, keep_rx) = a_keeping_receiver().await;
        let (bare_addr, bare_rx) = a_telling_receiver().await;
        register_seeded(&s, "wh_abandon_keep", hook_for(keep_addr, true));
        register_seeded(&s, "wh_abandon_bare", hook_for(bare_addr, false));
        let me = node(0x69);
        a_moment();
        write_visible_order(&s, 1, "identity");
        run_swap_passes(&s, me).await;
        let (stage, _) =
            replicate_unbound_stage(&s, &author, "orders.__stg.abandoned", 10, "staged");
        a_moment();
        write_visible_order(&s, 5, "while-staged");
        run_swap_passes(&s, me).await;
        let ids = |events: Vec<serde_json::Value>| -> Vec<String> {
            events
                .iter()
                .filter(|e| e["operationType"] != "invalidate")
                .map(|e| e["documentKey"]["_id"].to_string())
                .collect()
        };
        for (leg, events) in [("keeping", keep_rx.applied()), ("tokenless", bare_rx.told_from(0))] {
            assert!(
                ids(events.clone()).contains(&"5".to_string()),
                "the {leg} receiver is sent doc 5 while the stage stands unbound: {events:?}"
            );
            assert!(
                !ids(events.clone()).contains(&"10".to_string())
                    && !events.iter().any(|e| e["operationType"] == "invalidate"),
                "the {leg} receiver is sent no staging write and told nothing: {events:?}"
            );
        }
        // The stage's creator abandons it, and S hears of it.
        assert!(
            author.engine.abandon_stage_of_this_origin("shop", &stage.name, &|| true).unwrap(),
            "premise: the creator abandoned the stage"
        );
        let everything = author
            .engine
            .read_oplog_from(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
            .unwrap();
        apply_author_entries(&s, &everything);
        assert!(
            s.engine.get_collection("shop", &stage.name).is_err(),
            "premise: the stage is gone on S"
        );
        assert_eq!(
            s.engine.resolve("shop", "orders").unwrap().physical,
            "orders",
            "premise: no flip"
        );
        run_swap_passes(&s, me).await;
        a_moment();
        write_visible_order(&s, 6, "after");
        run_swap_passes(&s, me).await;
        for (leg, events) in [("keeping", keep_rx.applied()), ("tokenless", bare_rx.told_from(0))] {
            let sent = ids(events.clone());
            assert!(
                !events.iter().any(|e| e["operationType"] == "invalidate"),
                "an abandoned stage owes the {leg} receiver no invalidate: {events:?}"
            );
            assert!(
                !sent.contains(&"10".to_string()),
                "no staging write is sent to the {leg} receiver: {sent:?}"
            );
            assert_eq!(
                sent.iter().filter(|id| id.as_str() == "5").count(),
                1,
                "doc 5 reached the {leg} receiver exactly once: {sent:?}"
            );
            assert!(sent.contains(&"6".to_string()), "and the write after is sent: {sent:?}");
        }
    }

    /// The creator's own write above its binding is not a staging write: it arrives with the binding inside one pass, after the
    /// pass's view, and the other write of the pass covers nothing it must not.
    #[tokio::test]
    async fn a_post_flip_write_by_the_stages_creator_that_arrives_with_the_binding_inside_a_pass_is_not_taken_for_staging()
     {
        let (sd, cd, ad) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        let s = crate::state::tests::a_state(&sd);
        let author = crate::state::tests::a_state(&cd);
        let a = crate::state::tests::a_state(&ad);
        s.engine.create_collection("shop", "orders").unwrap();
        a_moment();
        write_visible_order(&s, 1, "identity");
        a_moment();
        let (stage, stage_entries) =
            replicate_unbound_stage(&s, &author, "orders.__stg.creator1", 10, "staged");
        let t2 = bind_orders_stage(&a, &author, &stage_entries, &stage.name);
        let bind = the_binding_in(&a);
        // The creator writes into its stage again, above the binding.
        std::thread::sleep(Duration::from_millis(80));
        author
            .engine
            .insert(&stage, bson::doc! { "_id": 78, "v": "post-flip-by-creator" })
            .unwrap();
        let e2 = author
            .engine
            .read_oplog_from(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
            .unwrap()
            .into_iter()
            .rfind(|e| e.collection == stage.id && e.doc_id == Some(DocId::Int64(78)))
            .expect("premise: the creator's write is logged");
        assert!(
            e2.stamp.hlc > t2 && e2.stamp.origin() == bind.stamp.origin(),
            "premise: above the binding, by its origin"
        );
        let (keep_addr, keep_rx) = a_keeping_receiver().await;
        {
            let meta =
                s.engine.create_system_collection(WEBHOOKS_DB, WEBHOOKS_COLLECTION).unwrap_or_else(
                    |_| s.engine.get_collection(WEBHOOKS_DB, WEBHOOKS_COLLECTION).unwrap(),
                );
            let progress = progress_collection(&s).unwrap();
            let mut doc = bson::doc! { "_id": "wh_creator" };
            doc.extend(hook_for(keep_addr, true));
            s.engine
                .write_batch(kimmy_storage::WriterHolder::Write, |scope| {
                    let now = s.engine.version_vector()?;
                    let (seed_id, seed) = progress_seed(&s, "wh_creator", &now, Some(t2));
                    scope.insert(&meta, doc)?;
                    scope.replace(&progress, &seed_id, seed, true)?;
                    Ok(())
                })
                .unwrap();
        }
        let me = node(0x6A);
        let engine = Arc::clone(&s.engine);
        let (binding, written) = (bind.clone(), e2.clone());
        let once = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let ran = Arc::clone(&once);
        let mut backoff = Backoff::default().with_before_read_hook(move || {
            if !once.swap(true, std::sync::atomic::Ordering::SeqCst) {
                let r = engine.resolve("shop", "orders").unwrap();
                engine
                    .insert(&r.meta, bson::doc! { "_id": 66, "v": "before-the-flip-on-S" })
                    .unwrap();
                apply_entries_to(&engine, &[binding.clone(), written.clone()]);
            }
        });
        a_keeping_pass(&s, me, &mut backoff).await;
        assert!(ran.load(std::sync::atomic::Ordering::SeqCst), "premise: the seam ran");
        assert_eq!(
            s.engine.resolve("shop", "orders").unwrap().physical,
            stage.name,
            "premise: S flipped"
        );
        run_swap_passes(&s, me).await;
        assert!(
            keep_rx.applied().iter().any(|e| e["documentKey"]["_id"] == 78),
            "the creator's write above its binding is sent: {:?}",
            keep_rx.applied()
        );
    }

    /// A write that waits for its stage's binding holds the place only while the stage stands: when the stage's creator abandons it
    /// and the member hears of it, the stage is gone, the write is no change of the name, and delivery goes on at once, with nothing
    /// told. While it waits, the writes after it wait behind it.
    #[tokio::test]
    async fn a_write_waiting_for_a_binding_is_let_go_when_the_stage_is_abandoned() {
        let (sd, cd, ad) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        let s = crate::state::tests::a_state(&sd);
        let author = crate::state::tests::a_state(&cd);
        let a = crate::state::tests::a_state(&ad);
        s.engine.create_collection("shop", "orders").unwrap();
        a_moment();
        write_visible_order(&s, 1, "identity");
        a_moment();
        let (stage, stage_entries) =
            replicate_unbound_stage(&s, &author, "orders.__stg.letgo1", 10, "staged");
        // A holds the stage and the binding, which only A has: the author never heard of it.
        bind_orders_stage(&a, &author, &stage_entries, &stage.name);
        let (keep_addr, keep_rx) = a_keeping_receiver().await;
        register_seeded(&s, "wh_letgo", hook_for(keep_addr, true));
        let me = node(0x6C);
        run_swap_passes(&s, me).await;
        a_moment();
        let post = write_visible_order(&a, 77, "post-flip-on-A");
        assert_eq!(post.collection, stage.id, "premise: the write is on the stage");
        apply_author_entries(&s, std::slice::from_ref(&post));
        a_moment();
        write_visible_order(&s, 5, "after-the-wait-begins");
        run_swap_passes(&s, me).await;
        let ids = |events: Vec<serde_json::Value>| -> Vec<String> {
            events
                .iter()
                .filter(|e| e["operationType"] != "invalidate")
                .map(|e| e["documentKey"]["_id"].to_string())
                .collect()
        };
        assert!(
            !ids(keep_rx.applied()).contains(&"5".to_string()),
            "the write after the waiting one waits behind it: {:?}",
            keep_rx.applied()
        );
        // The stage's creator abandons it, and S hears of it.
        assert!(
            author.engine.abandon_stage_of_this_origin("shop", &stage.name, &|| true).unwrap(),
            "premise: the creator, which has no binding, abandoned the stage"
        );
        let everything = author
            .engine
            .read_oplog_from(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
            .unwrap();
        apply_author_entries(&s, &everything);
        assert!(
            s.engine.get_collection("shop", &stage.name).is_err(),
            "premise: the stage is gone on S"
        );
        run_swap_passes(&s, me).await;
        a_moment();
        write_visible_order(&s, 6, "after");
        run_swap_passes(&s, me).await;
        let applied = keep_rx.applied();
        let sent = ids(applied.clone());
        assert!(
            sent.contains(&"5".to_string()) && sent.contains(&"6".to_string()),
            "the writes that waited behind it, and the one after, are sent: {applied:?}"
        );
        assert!(
            !sent.contains(&"77".to_string()) && !sent.contains(&"10".to_string()),
            "nothing of the abandoned stage is sent: {applied:?}"
        );
        assert!(
            !applied.iter().any(|e| e["operationType"] == "invalidate"),
            "an abandoned stage owes the receiver no invalidate: {applied:?}"
        );
    }

    /// A write held for an earlier binding goes ahead of the `invalidate` of a later replacement: the place may not pass it, and
    /// the removal told for the later replacement would filter it for good.
    #[tokio::test]
    async fn a_write_held_for_an_earlier_binding_goes_before_a_later_replacements_invalidate() {
        let (sd, c1, c2, ad) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        let s = crate::state::tests::a_state(&sd);
        let author1 = crate::state::tests::a_state(&c1);
        let author2 = crate::state::tests::a_state(&c2);
        let a = crate::state::tests::a_state(&ad);
        s.engine.create_collection("shop", "orders").unwrap();
        a_moment();
        write_visible_order(&s, 1, "identity");
        a_moment();
        let (stage1, entries1) =
            replicate_unbound_stage(&a, &author1, "orders.__stg.first1", 10, "staged-1");
        let t2 = bind_orders_stage(&a, &author1, &entries1, &stage1.name);
        let bind1 = the_binding_in(&a);
        a_moment();
        let post = write_visible_order(&a, 77, "post-flip-on-A");
        assert!(
            post.stamp.hlc > t2 && post.collection == stage1.id,
            "premise: post-flip, on the first stage"
        );
        // S has the first stage and the write, but not the binding.
        apply_entries_to(&s.engine, &entries1);
        let before_the_write = s.engine.version_vector().unwrap();
        apply_author_entries(&s, std::slice::from_ref(&post));
        let (keep_addr, keep_rx) = a_keeping_receiver().await;
        {
            let meta =
                s.engine.create_system_collection(WEBHOOKS_DB, WEBHOOKS_COLLECTION).unwrap_or_else(
                    |_| s.engine.get_collection(WEBHOOKS_DB, WEBHOOKS_COLLECTION).unwrap(),
                );
            let progress = progress_collection(&s).unwrap();
            let mut doc = bson::doc! { "_id": "wh_two_stages" };
            doc.extend(hook_for(keep_addr, true));
            s.engine
                .write_batch(kimmy_storage::WriterHolder::Write, |scope| {
                    let (seed_id, seed) =
                        progress_seed(&s, "wh_two_stages", &before_the_write, Some(t2));
                    scope.insert(&meta, doc)?;
                    scope.replace(&progress, &seed_id, seed, true)?;
                    Ok(())
                })
                .unwrap();
        }
        // A second replacement, bound above the write, reaches S whole.
        a_moment();
        let (stage2, entries2) =
            replicate_unbound_stage(&s, &author2, "orders.__stg.second2", 20, "staged-2");
        let t3 = bind_orders_stage(&s, &author2, &entries2, &stage2.name);
        assert!(t3 > post.stamp.hlc, "premise: the second binding is above the write");
        let me = node(0x6B);
        run_swap_passes(&s, me).await;
        assert!(
            keep_rx.applied().is_empty(),
            "nothing is sent while the write waits for its binding, and the later replacement waits behind it: {:?}",
            keep_rx.applied()
        );
        apply_entries_to(&s.engine, std::slice::from_ref(&bind1));
        run_swap_passes(&s, me).await;
        assert_eq!(
            applied_order_from(&keep_rx, 0),
            vec!["77", "inv"],
            "the write goes first, then the invalidate of the later replacement: {:?}",
            keep_rx.applied()
        );
        let invalidates: Vec<_> =
            keep_rx.applied().into_iter().filter(|e| e["operationType"] == "invalidate").collect();
        assert_eq!(invalidates[0]["clusterTime"], t3.to_string());
    }

    fn an_entry_of(stamp: Stamp, collection: kimmy_core::CollectionId) -> OplogEntry {
        OplogEntry {
            stamp,
            kind: OpKind::Insert,
            collection,
            doc_id: Some(DocId::Int64(1)),
            body: None,
            meta: None,
        }
    }

    #[test]
    fn a_write_waits_for_a_binding_only_into_an_unclassified_stage_and_not_as_its_creators_staging_write()
     {
        let creator = kimmy_core::Origin::new(node(0x10), Epoch::ZERO);
        let other = kimmy_core::Origin::new(node(0x20), Epoch::ZERO);
        let at = |origin: kimmy_core::Origin, wall: u64| {
            Stamp::new(Hlc::new(wall, 0), origin.node, origin.epoch)
        };
        let (x, y) = (kimmy_core::CollectionId(1), kimmy_core::CollectionId(2));
        let unbound = [kimmy_storage::StandingStage { id: x, creator, binding: None }];
        let bound =
            [kimmy_storage::StandingStage { id: x, creator, binding: Some(at(creator, 100)) }];
        let wait = |entry: &OplogEntry,
                    stages: &[kimmy_storage::StandingStage],
                    classified: &[kimmy_core::CollectionId]| {
            waits_for_a_binding(entry, stages, classified)
        };
        assert!(
            !wait(&an_entry_of(at(other, 150), y), &bound, &[]),
            "an id that is no stage here: no"
        );
        assert!(
            !wait(&an_entry_of(at(other, 150), x), &bound, &[x]),
            "a stage the view classified: no"
        );
        assert!(
            !wait(&an_entry_of(at(creator, 50), x), &unbound, &[]),
            "the creator's, with no binding here: no"
        );
        assert!(
            !wait(&an_entry_of(at(creator, 50), x), &bound, &[]),
            "the creator's, below the binding: no"
        );
        assert!(
            wait(&an_entry_of(at(creator, 150), x), &bound, &[]),
            "the creator's, above the binding: yes"
        );
        assert!(
            wait(&an_entry_of(at(other, 50), x), &unbound, &[]),
            "another origin's, with no binding here: yes"
        );
        assert!(
            wait(&an_entry_of(at(other, 150), x), &bound, &[]),
            "another origin's, above the binding: yes"
        );
    }

    async fn a_tick_under(
        state: &SharedState,
        me: NodeId,
        backoff: &mut Backoff,
        limits: Limits,
    ) -> DispatchOutcome {
        let policy = EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]);
        let client = client(&policy).unwrap();
        dispatch_tick(state, &client, &policy, me, &BTreeSet::new(), backoff, limits).await
    }

    fn throughput_limits() -> Limits {
        Limits { tick_drain_budget: Duration::from_secs(30), ..Limits::default() }
    }

    /// A single dispatcher tick drains more than 2,000 non-matching and filtered-out rows
    /// (far past one `BATCH * 4 = 256` window) for both tokenless and keeping subscriptions,
    /// without sending empty HTTP batches, and delivers the trailing matching event in the same tick.
    #[tokio::test]
    async fn tick_drain_skips_over_two_thousand_filtered_and_unwanted_rows_in_one_tick() {
        const SKIP_COUNT: i64 = 2_200;
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        let orders = state.engine.create_collection("shop", "orders").unwrap();
        let quiet_orders = state.engine.create_collection("shop", "quiet_orders").unwrap();
        let clicks = state.engine.create_collection("shop", "clicks").unwrap();

        let (keep_addr, keep_rx) = a_keeping_receiver().await;
        let (bare_addr, bare_rx) = a_telling_receiver().await;
        let (quiet_addr, quiet_rx) = a_telling_receiver().await;

        let mut keep_filtered = a_hook_listing(keep_addr, &["insert"]);
        keep_filtered.insert("filter", bson::doc! { "tier": "vip" });
        register_seeded(&state, "wh_tick_keep_filter", keep_filtered);

        let mut bare_filtered = a_tokenless_hook_listing(bare_addr, &["insert"]);
        bare_filtered.insert("filter", bson::doc! { "tier": "vip" });
        register_seeded(&state, "wh_tick_bare_filter", bare_filtered);

        register_seeded(
            &state,
            "wh_tick_bare_quiet",
            bson::doc! {
                "url": format!("http://{quiet_addr}/hook"),
                "secret": "s",
                "database": "shop",
                "collection": "quiet_orders",
                "operations": ["insert"],
                "receiverToken": false,
            },
        );

        // 2,200 non-matching rows in `orders` (filtered out by `EventFilter`) and 2,200 rows in
        // `clicks` (unwanted collection), followed by a single matching `vip` order and a single
        // insert into `quiet_orders`.
        for i in 0..SKIP_COUNT {
            state.engine.insert(&orders, bson::doc! { "_id": i, "tier": "standard" }).unwrap();
        }
        for i in 0..SKIP_COUNT {
            state.engine.insert(&clicks, bson::doc! { "_id": i }).unwrap();
        }
        state.engine.insert(&orders, bson::doc! { "_id": 99_999i64, "tier": "vip" }).unwrap();
        state.engine.insert(&quiet_orders, bson::doc! { "_id": 77_777i64 }).unwrap();

        let oplog_before = state
            .engine
            .entries_for_delivery(Hlc::ZERO, 100_000, kimmy_storage::WalkScope::Background)
            .unwrap()
            .entries
            .len();
        let mut backoff = Backoff::default();
        let outcome = a_tick_under(&state, node(0xAA), &mut backoff, throughput_limits()).await;
        let oplog_growth = state
            .engine
            .entries_for_delivery(Hlc::ZERO, 100_000, kimmy_storage::WalkScope::Background)
            .unwrap()
            .entries
            .len()
            - oplog_before;
        assert!(
            oplog_growth <= 12,
            "quiet/filtered drain bursts across 4,400+ rows must coalesce progress writes instead of writing every 256 rows: grew by {oplog_growth} entries"
        );
        assert_eq!(outcome.failed, 0, "no delivery failures expected: {outcome:?}");

        // Keeping filtered webhook: 1 HTTP delivery carrying only the VIP order.
        assert_eq!(
            keep_rx.heard().len(),
            1,
            "keeping filtered webhook must not send empty HTTP batches: {:?}",
            summary(&keep_rx.heard())
        );
        let keep_ids: Vec<_> =
            keep_rx.applied().iter().map(|e| e["documentKey"]["_id"].clone()).collect();
        assert_eq!(
            keep_ids,
            vec![serde_json::json!(99_999)],
            "keeping filtered webhook must deliver only the trailing VIP order in one tick"
        );

        // Tokenless filtered webhook: only the VIP order delivered, progress covers the tail.
        let bare_events = bare_rx.told_from(0);
        let bare_ids: Vec<_> =
            bare_events.iter().map(|e| e["documentKey"]["_id"].clone()).collect();
        assert_eq!(
            bare_ids,
            vec![serde_json::json!(99_999)],
            "tokenless filtered webhook must deliver only the trailing VIP order in one tick"
        );

        // Tokenless quiet webhook on `quiet_orders` crossed all 4,400+ unwanted rows (`orders` +
        // `clicks`) in one tick and delivered its single trailing insert.
        let quiet_events = quiet_rx.told_from(0);
        let quiet_ids: Vec<_> =
            quiet_events.iter().map(|e| e["documentKey"]["_id"].clone()).collect();
        assert_eq!(
            quiet_ids,
            vec![serde_json::json!(77_777)],
            "quiet tokenless webhook must cross 4,400+ unwanted rows and deliver its trailing insert in one tick: got {:?}",
            quiet_ids
        );
    }

    /// A single dispatcher tick drains more than 2,000 matching events to a fast mock receiver
    /// (both tokenless and keeping) in exact oplog order with zero duplicates.
    #[tokio::test]
    async fn tick_drain_delivers_over_two_thousand_matching_events_in_one_tick() {
        const TOTAL: i64 = 2_050;
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        let orders = state.engine.create_collection("shop", "orders").unwrap();

        let (keep_addr, keep_rx) = a_keeping_receiver().await;
        let (bare_addr, bare_rx) = a_telling_receiver().await;
        register_seeded(&state, "wh_tick_match_keep", a_hook_listing(keep_addr, &["insert"]));
        register_seeded(
            &state,
            "wh_tick_match_bare",
            a_tokenless_hook_listing(bare_addr, &["insert"]),
        );

        for i in 0..TOTAL {
            state.engine.insert(&orders, bson::doc! { "_id": i, "seq": i }).unwrap();
        }

        let mut backoff = Backoff::default();
        let outcome = a_tick_under(&state, node(0xAA), &mut backoff, throughput_limits()).await;
        assert_eq!(outcome.failed, 0, "no failures expected: {outcome:?}");
        assert_eq!(
            outcome.delivered,
            (TOTAL * 2) as usize,
            "both subscriptions must deliver all {TOTAL} events in one tick: {outcome:?}"
        );

        let keep_ids: Vec<i64> =
            keep_rx.applied().iter().map(|e| e["documentKey"]["_id"].as_i64().unwrap()).collect();
        let expected: Vec<i64> = (0..TOTAL).collect();
        assert_eq!(keep_ids, expected, "keeping receiver must get all events in order, once");

        let bare_ids: Vec<i64> = bare_rx
            .told_from(0)
            .iter()
            .map(|e| e["documentKey"]["_id"].as_i64().unwrap())
            .collect();
        assert_eq!(bare_ids, expected, "tokenless receiver must get all events in order, once");
    }

    /// A window of the log holds the documents that the events need, those of a receiver that keeps a token and of a dead
    /// letter, and ends by their bytes; every event still goes out once, in order. For a receiver that is sent no document
    /// it holds none, so large ones leave it its 256 entries, and what a subscription does not take is held for none.
    #[tokio::test]
    async fn a_window_holds_the_documents_that_the_events_need_and_ends_by_their_bytes() {
        const DOCS: i64 = 300;
        const TEXT: usize = 100_000;
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        let orders = state.engine.create_collection("shop", "orders").unwrap();
        let clicks = state.engine.create_collection("shop", "clicks").unwrap();
        let (keep_addr, keep_rx) = a_keeping_receiver().await;
        let (bare_addr, bare_rx) = a_telling_receiver().await;
        let (dead_addr, dead_rx) = a_telling_receiver().await;
        register_seeded(&state, "wh_keep", a_hook_listing(keep_addr, &["insert"]));
        register_seeded(&state, "wh_bare", a_tokenless_hook_listing(bare_addr, &["insert"]));
        let mut dead_letters = a_tokenless_hook_listing(dead_addr, &["insert"]);
        dead_letters.insert("maxAttempts", 3);
        dead_letters.insert("deadLetterCollection", "undelivered");
        register_seeded(&state, "wh_dead", dead_letters);
        for i in 0..DOCS {
            let text = "x".repeat(TEXT);
            state.engine.insert(&orders, bson::doc! { "_id": i, "text": &text }).unwrap();
            state.engine.insert(&clicks, bson::doc! { "_id": i, "text": text }).unwrap();
        }
        WINDOWS.take();
        let outcome =
            a_tick_under(&state, node(0xAA), &mut Backoff::default(), throughput_limits()).await;
        assert_eq!((outcome.failed, outcome.delivered), (0, 3 * DOCS as usize), "{outcome:?}");
        let ids = |events: Vec<Value>| -> Vec<i64> {
            events.iter().map(|e| e["documentKey"]["_id"].as_i64().unwrap()).collect()
        };
        let all: Vec<i64> = (0..DOCS).collect();
        let kept = keep_rx.applied();
        assert!(kept.iter().all(|e| e["fullDocument"]["text"].as_str().unwrap().len() == TEXT));
        assert_eq!(ids(kept), all);
        assert_eq!(ids(bare_rx.told_from(0)), all);
        assert_eq!(ids(dead_rx.told_from(0)), all);

        let windows = WINDOWS.take();
        let of = |id: &str| -> Vec<(usize, usize)> {
            let of = windows.iter().filter(|(of, _, _)| of == id);
            of.map(|(_, entries, bytes)| (*entries, *bytes)).collect()
        };
        let bare = of("wh_bare");
        assert!(bare.iter().all(|(_, bytes)| *bytes == 0), "{bare:?}");
        assert_eq!(bare[0].0, BATCH * 4);
        let one = TEXT + 200;
        for id in ["wh_keep", "wh_dead"] {
            let of = of(id);
            assert!(of.iter().all(|(_, bytes)| *bytes < WINDOW_BYTES + one), "{id}: {of:?}");
            // Each is ended by the bytes, or by the 256 entries, until one comes to the end of the log. A request takes a part
            // of a window, so more follow, with what is left.
            let last = of.iter().position(|(n, bytes)| *bytes < WINDOW_BYTES && *n < BATCH * 4);
            let (full, rest) = of.split_at(last.unwrap());
            assert!(full.iter().any(|(_, bytes)| *bytes >= WINDOW_BYTES), "{id}: {of:?}");
            assert!(rest.is_sorted_by(|a, b| a.0 >= b.0), "{id}: {of:?}");
            // Documents of two collections alternate, and of `clicks` it holds none.
            assert!(of[0].0 > 2 * (WINDOW_BYTES / one), "{id}: {of:?}");
        }
    }

    /// The end of a window is a stamp of one member, and raises the place of each member that sorts after it only to the
    /// stamp before. So a window that began at a large write of one member and ended with the next stamp, of a member that
    /// sorts before it, would leave the first where it was, and every pass after it would read the same. All that the
    /// members wrote goes out, in order and once, also where several have a write at each of the two stamps.
    #[tokio::test]
    async fn a_window_of_large_writes_of_several_members_does_not_end_where_the_next_begins_with_it()
     {
        const LATER: u64 = 1_000;
        let members = [node(0x11), node(0x22), node(0x33), node(0x44)];
        for (at_first, at_next) in [
            // The second member writes a large document, the first one has the next stamp.
            (vec![1], vec![0]),
            (vec![1, 2, 3], vec![0]),
            (vec![0, 1, 2, 3], vec![0, 1, 2, 3]),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let state = crate::state::tests::a_state(&dir);
            let orders = state.engine.create_collection("shop", "orders").unwrap();
            let (keep_addr, keep_rx) = a_keeping_receiver().await;
            let (filter_addr, filter_rx) = a_telling_receiver().await;
            let (dead_addr, dead_rx) = a_telling_receiver().await;
            register_seeded(&state, "wh_keep", a_hook_listing(keep_addr, &["insert"]));
            let mut filtered = a_tokenless_hook_listing(filter_addr, &["insert"]);
            filtered.insert("filter", bson::doc! { "tier": "vip" });
            register_seeded(&state, "wh_filter", filtered);
            let mut dead_letters = a_tokenless_hook_listing(dead_addr, &["insert"]);
            dead_letters.insert("maxAttempts", 3);
            dead_letters.insert("deadLetterCollection", "undelivered");
            register_seeded(&state, "wh_dead", dead_letters);

            let first = Hlc::new(kimmy_storage::physical_now_ms() - 600_000, 0);
            let later = Hlc::new(first.wall_ms + LATER, 0);
            let mut all = Vec::new();
            let mut write = |member: usize, hlc: Hlc, large: bool| {
                let id = all.len() as i64;
                all.push(id);
                let text = "x".repeat(if large { WINDOW_BYTES } else { 1 });
                let body = bson::doc! { "_id": id, "tier": "vip", "text": text };
                let entry = kimmy_core::OplogEntry {
                    stamp: Stamp::new(hlc, members[member], Epoch::ZERO),
                    kind: OpKind::Insert,
                    collection: orders.id,
                    doc_id: Some(DocId::Int64(id)),
                    body: Some(bson::serialize_to_vec(&body).unwrap()),
                    meta: None,
                };
                assert!(state.engine.apply_remote(&orders, &entry).unwrap(), "premise: applied");
            };
            for &member in &at_first {
                write(member, first, true);
            }
            for &member in &at_next {
                write(member, first.successor(), false);
            }
            for member in 0..members.len() {
                write(member, later, false);
            }

            let mut backoff = Backoff::default();
            for _ in 0..all.len() + 2 {
                let limits =
                    Limits { tick_drain_budget: Duration::from_secs(2), ..Limits::default() };
                a_tick_under(&state, node(0xAA), &mut backoff, limits).await;
            }
            let ids = |events: Vec<Value>| -> Vec<i64> {
                events.iter().map(|e| e["documentKey"]["_id"].as_i64().unwrap()).collect()
            };
            let got = [keep_rx.applied(), filter_rx.told_from(0), dead_rx.told_from(0)].map(ids);
            for (who, got) in ["keep", "filter", "dead"].iter().zip(got) {
                assert_eq!(got, all, "{who}: {at_first:?}, then {at_next:?}");
            }
        }
    }

    /// Per-subscription round cap and wall-clock tick drain budget bound work per tick so a
    /// deep backlog on one subscription stops cleanly and sibling subscriptions are never starved.
    #[tokio::test]
    async fn tick_drain_respects_round_cap_and_budget_without_starving_siblings() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // --- Part 1: per-subscription round cap ---
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        let hot = state.engine.create_collection("shop", "hot").unwrap();
        let sibling = state.engine.create_collection("shop", "sibling").unwrap();

        let (hot_addr, hot_rx) = a_telling_receiver().await;
        let (sib_addr, sib_rx) = a_telling_receiver().await;
        register_seeded(
            &state,
            "wh_a_hot",
            bson::doc! {
                "url": format!("http://{hot_addr}/hook"),
                "secret": "s",
                "database": "shop",
                "collection": "hot",
                "operations": ["insert"],
                "receiverToken": false,
            },
        );
        register_seeded(
            &state,
            "wh_z_sibling",
            bson::doc! {
                "url": format!("http://{sib_addr}/hook"),
                "secret": "s",
                "database": "shop",
                "collection": "sibling",
                "operations": ["insert"],
                "receiverToken": false,
            },
        );

        for i in 0..500i64 {
            state.engine.insert(&hot, bson::doc! { "_id": i }).unwrap();
        }
        for i in 0..5i64 {
            state.engine.insert(&sibling, bson::doc! { "_id": i }).unwrap();
        }

        let mut backoff = Backoff::default();
        let capped = Limits { max_rounds_per_tick: 3, ..Limits::default() };
        let outcome = a_tick_under(&state, node(0xAA), &mut backoff, capped).await;
        assert_eq!(outcome.failed, 0);
        assert_eq!(
            hot_rx.told_from(0).len(),
            3 * BATCH,
            "hot subscription must stop cleanly at max_rounds_per_tick (3 * 64 = 192)"
        );
        assert_eq!(
            sib_rx.told_from(0).len(),
            5,
            "sibling subscription must receive all 5 events on the same tick without starvation"
        );

        // --- Part 2: wall-clock tick drain budget ---
        let dir2 = tempfile::tempdir().unwrap();
        let state2 = crate::state::tests::a_state(&dir2);
        let hot2 = state2.engine.create_collection("shop", "hot").unwrap();
        let sib2 = state2.engine.create_collection("shop", "sibling").unwrap();

        // Slow-ish receiver (35 ms per response) so a 50 ms budget stops after 1-2 rounds.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let slow_addr = listener.local_addr().unwrap();
        let slow_hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let slow_hits_srv = Arc::clone(&slow_hits);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let slow_hits_srv = Arc::clone(&slow_hits_srv);
                tokio::spawn(async move {
                    let mut raw = Vec::new();
                    let mut buf = [0u8; 4096];
                    loop {
                        let Ok(n) = stream.read(&mut buf).await else { return };
                        if n == 0 {
                            return;
                        }
                        raw.extend_from_slice(&buf[..n]);
                        let text = String::from_utf8_lossy(&raw).into_owned();
                        if let Some((head, body)) = text.split_once("\r\n\r\n") {
                            let len: usize = head
                                .lines()
                                .find_map(|l| {
                                    l.to_lowercase()
                                        .strip_prefix("content-length:")
                                        .and_then(|v| v.trim().parse().ok())
                                })
                                .unwrap_or(0);
                            if body.len() >= len {
                                break;
                            }
                        }
                    }
                    slow_hits_srv.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(35)).await;
                    let _ = stream
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                });
            }
        });
        let (sib2_addr, sib2_rx) = a_telling_receiver().await;
        register_seeded(
            &state2,
            "wh_a_slow_hot",
            bson::doc! {
                "url": format!("http://{slow_addr}/hook"),
                "secret": "s",
                "database": "shop",
                "collection": "hot",
                "operations": ["insert"],
                "receiverToken": false,
            },
        );
        register_seeded(
            &state2,
            "wh_z_fast_sib",
            bson::doc! {
                "url": format!("http://{sib2_addr}/hook"),
                "secret": "s",
                "database": "shop",
                "collection": "sibling",
                "operations": ["insert"],
                "receiverToken": false,
            },
        );
        for i in 0..5i64 {
            state2.engine.insert(&sib2, bson::doc! { "_id": i }).unwrap();
        }
        for i in 0..500i64 {
            state2.engine.insert(&hot2, bson::doc! { "_id": i }).unwrap();
        }
        let mut backoff2 = Backoff::default();
        let budgeted = Limits {
            max_rounds_per_tick: 64,
            tick_drain_budget: Duration::from_millis(50),
            ..Limits::default()
        };
        let outcome2 = a_tick_under(&state2, node(0xAA), &mut backoff2, budgeted).await;
        assert_eq!(outcome2.failed, 0);
        let slow_batches = slow_hits.load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            (1..=3).contains(&slow_batches),
            "budget must stop draining early instead of sending all 8 batches: got {slow_batches}"
        );
        assert_eq!(
            sib2_rx.told_from(0).len(),
            5,
            "fast sibling must still get all 5 events on the same budgeted tick"
        );
    }

    /// A delivery failure (HTTP 500) stops draining that subscription immediately within the tick,
    /// enters backoff, does not retry-storm, and leaves progress unmoved.
    #[tokio::test]
    async fn tick_drain_stops_immediately_on_http_500_without_retry_storm() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        let orders = state.engine.create_collection("shop", "orders").unwrap();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let fail_addr = listener.local_addr().unwrap();
        let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let hits_srv = Arc::clone(&hits);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let hits_srv = Arc::clone(&hits_srv);
                tokio::spawn(async move {
                    let mut raw = Vec::new();
                    let mut buf = [0u8; 4096];
                    loop {
                        let Ok(n) = stream.read(&mut buf).await else { return };
                        if n == 0 {
                            return;
                        }
                        raw.extend_from_slice(&buf[..n]);
                        let text = String::from_utf8_lossy(&raw).into_owned();
                        if let Some((head, body)) = text.split_once("\r\n\r\n") {
                            let len: usize = head
                                .lines()
                                .find_map(|l| {
                                    l.to_lowercase()
                                        .strip_prefix("content-length:")
                                        .and_then(|v| v.trim().parse().ok())
                                })
                                .unwrap_or(0);
                            if body.len() >= len {
                                break;
                            }
                        }
                    }
                    hits_srv.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let _ = stream
                        .write_all(
                            b"HTTP/1.1 500 ERR\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                });
            }
        });

        register_seeded(&state, "wh_tick_500", a_tokenless_hook_listing(fail_addr, &["insert"]));
        let progress_before = union_progress(&state, "wh_tick_500").unwrap();
        for i in 0..500i64 {
            state.engine.insert(&orders, bson::doc! { "_id": i }).unwrap();
        }

        let mut backoff = Backoff::default();
        let outcome = a_tick_under(&state, node(0xAA), &mut backoff, Limits::default()).await;
        assert_eq!(outcome.failed, 1, "exactly one failed attempt: {outcome:?}");
        assert_eq!(outcome.delivered, 0);
        assert_eq!(
            outcome.skipped_backoff, 0,
            "failed subscription must stop immediately and not be re-planned within the same tick"
        );
        assert_eq!(
            hits.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "HTTP 500 must stop draining immediately with no retry storm within the tick"
        );
        assert_eq!(backoff.failure_count("wh_tick_500"), 1, "subscription entered backoff");
        assert_eq!(
            union_progress(&state, "wh_tick_500").unwrap(),
            progress_before,
            "progress must not advance on delivery failure"
        );
    }

    /// Draining stops immediately on `waits_for_a_binding` (no spin loop across the tick cap),
    /// keeps progress strictly below the held write, and delivers once the binding arrives.
    #[tokio::test]
    async fn tick_drain_stops_on_waits_for_a_binding_without_spinning() {
        let (sd, cd, ad) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        let s = crate::state::tests::a_state(&sd);
        let author = crate::state::tests::a_state(&cd);
        let a = crate::state::tests::a_state(&ad);
        s.engine.create_collection("shop", "orders").unwrap();
        let clicks = s.engine.create_collection("shop", "clicks").unwrap();
        a_moment();
        write_visible_order(&s, 1, "identity");
        a_moment();

        let (keep_addr, keep_rx) = a_keeping_receiver().await;
        register_seeded(&s, "wh_tick_bind", hook_for(keep_addr, true));

        // 600 unwanted rows (more than two 256-row windows) written BEFORE the held stage write
        // so their HLC stamps sort ahead of the held write in the oplog.
        for i in 0..600i64 {
            s.engine.insert(&clicks, bson::doc! { "_id": i }).unwrap();
        }
        a_moment();

        let (stage, stage_entries) =
            replicate_unbound_stage(&a, &author, "orders.__stg.tickhold", 10, "staged");
        let t2 = bind_orders_stage(&a, &author, &stage_entries, &stage.name);
        let bind = the_binding_in(&a);
        a_moment();
        let post = write_visible_order(&a, 77, "post-flip-on-A");
        assert!(post.stamp.hlc > t2 && post.collection == stage.id);

        apply_entries_to(&s.engine, &stage_entries);
        apply_entries_to(&s.engine, std::slice::from_ref(&post));
        // Add more than one 256-row window of trailing entries AFTER the held write so the window
        // containing the held write is NOT exhausted (`!exhausted && held_at.is_some()`).
        a_moment();
        for i in 600..900i64 {
            s.engine.insert(&clicks, bson::doc! { "_id": i }).unwrap();
        }

        let scans = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let scans_hook = Arc::clone(&scans);
        let mut backoff = Backoff::default().with_before_scan_hook(move || {
            scans_hook.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        });
        let me = node(0x68);
        a_tick_under(&s, me, &mut backoff, throughput_limits()).await;

        let scan_count = scans.load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            (3..=5).contains(&scan_count),
            "must drain the 600 unwanted rows (~3 windows) and stop immediately on waits_for_a_binding without spinning to 64: got {scan_count} scans"
        );
        assert!(
            !keep_rx.applied().iter().any(|e| e["documentKey"]["_id"] == 77),
            "held write must not be delivered before binding arrives"
        );
        // Progress / coverage must stay strictly below the held write's stamp.
        let covered = own_coverage_of(&s, "wh_tick_bind", "").unwrap().unwrap_or_default();
        assert!(
            covered.get(post.stamp.origin()) < post.stamp.hlc,
            "coverage must stay strictly below held write stamp {:?}, got {:?}",
            post.stamp,
            covered
        );

        // Once the binding arrives, the first tick delivers the `CollectionReplaced` invalidate
        // (stopping cleanly after the drop notice) and the next tick delivers the held write.
        apply_entries_to(&s.engine, std::slice::from_ref(&bind));
        let mut backoff2 = Backoff::default();
        a_tick_under(&s, me, &mut backoff2, throughput_limits()).await;
        assert!(
            keep_rx
                .applied()
                .iter()
                .any(|e| e["operationType"] == "invalidate" && e["reason"] == "CollectionReplaced"),
            "first tick after binding must deliver CollectionReplaced invalidate: {:?}",
            keep_rx.applied()
        );
        a_tick_under(&s, me, &mut backoff2, throughput_limits()).await;
        assert!(
            keep_rx.applied().iter().any(|e| e["documentKey"]["_id"] == 77),
            "held write must be delivered once binding arrives: {:?}",
            keep_rx.applied()
        );
    }

    /// Multi-window draining preserves `outReplaced` takeover delivery and applies server-side
    /// `EventFilter` on every follow-up window without leaking non-matching documents.
    #[tokio::test]
    async fn tick_drain_preserves_out_replaced_and_event_filter_across_windows() {
        const FILLER: i64 = 700;
        let subscription = "wh_tick_out_replaced_filter";
        let dirs = [
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        ];
        let (w, a, b) = (
            crate::state::tests::a_state(&dirs[0]),
            crate::state::tests::a_state(&dirs[1]),
            crate::state::tests::a_state(&dirs[2]),
        );
        w.engine.create_collection("shop", "orders").unwrap();
        w.engine.create_collection("shop", "other").unwrap();
        a.engine.apply_batch(&creations(&w)).unwrap();
        b.engine.apply_batch(&creations(&w)).unwrap();

        let (addr, receiver) = a_keeping_receiver().await;
        let mut hook = a_hook_listing(addr, &["insert", "outReplaced"]);
        hook.insert("filter", bson::doc! { "tier": "vip" });
        register_seeded(&a, subscription, hook);
        a_moment();

        // Write pre-swap filler in `other` (> 2 windows) followed by an `outReplaced` observation,
        // then post-swap live `"standard"` filler docs (> 2 windows) and VIP docs in `orders` so
        // `EventFilter` is exercised across multiple follow-up windows on live documents.
        let b_other = b.engine.get_collection("shop", "other").unwrap();
        for i in 0..FILLER {
            b.engine.insert(&b_other, bson::doc! { "_id": i }).unwrap();
        }
        let (_pd, _peer, late) = a_swap_and_a_late_write(&b, 5);
        let z = out_replaced_told(&b);
        assert_eq!(z.len(), 1, "premise: B recorded its outReplaced observation");
        let b_orders_now = b.engine.resolve("shop", "orders").unwrap().meta;
        for i in 0..FILLER {
            b.engine
                .insert(&b_orders_now, bson::doc! { "_id": 10_000 + i, "tier": "standard" })
                .unwrap();
        }
        b.engine.insert(&b_orders_now, bson::doc! { "_id": 88_001i64, "tier": "vip" }).unwrap();
        b.engine
            .insert(&b_orders_now, bson::doc! { "_id": 88_002i64, "tier": "standard" })
            .unwrap();
        b.engine.insert(&b_orders_now, bson::doc! { "_id": 88_003i64, "tier": "vip" }).unwrap();

        // Deliver a single VIP insert on A so A's token covers B's origin past z.
        a.engine.apply_batch(&own_logged(&b)).unwrap();
        a_moment();
        let a_orders = a.engine.resolve("shop", "orders").unwrap().meta;
        a.engine.insert(&a_orders, bson::doc! { "_id": 99_001i64, "tier": "vip" }).unwrap();
        let mut backoff_a = Backoff::default();
        a_tick_under(&a, node(0xAA), &mut backoff_a, throughput_limits()).await;

        // Now B takes over: tick 1 delivers the `CollectionReplaced` invalidate (stopping cleanly
        // after the drop notice), and tick 2 drains across the 700+ live `"standard"` docs,
        // delivers B's own `outReplaced` observation and both VIP docs, and never leaks any
        // `"standard"` document on any follow-up window.
        b.engine.apply_batch(&own_logged(&a)).unwrap();
        let mut backoff_b = Backoff::default();
        let heard_before_b = receiver.heard().len();
        a_tick_under(&b, node(0xBB), &mut backoff_b, throughput_limits()).await;
        assert_eq!(
            receiver.heard().len(),
            heard_before_b + 1,
            "tick 1 on B must stop cleanly right after sending the CollectionReplaced invalidate: {:?}",
            summary(&receiver.heard()[heard_before_b..])
        );
        a_tick_under(&b, node(0xBB), &mut backoff_b, throughput_limits()).await;

        let all_events: Vec<serde_json::Value> =
            receiver.heard().iter().flat_map(|h| h.events()).collect();
        let expected_or_id = crate::out_replaced_event::out_replaced_event_id(
            orders_id(),
            &DocId::Int64(5),
            &late.stamp,
        );
        assert!(
            all_events.iter().any(|e| e["eventId"] == expected_or_id.as_str()),
            "B must deliver its own outReplaced observation in one tick: {:?}",
            all_events
                .iter()
                .map(|e| (e["operationType"].clone(), e["documentKey"].clone()))
                .collect::<Vec<_>>()
        );
        // No non-matching `"standard"` insert may leak across any window.
        let leaked_standard: Vec<_> = all_events
            .iter()
            .filter(|e| {
                e["operationType"] == "insert"
                    && e.get("fullDocument").and_then(|d| d.get("tier")).and_then(|v| v.as_str())
                        == Some("standard")
            })
            .collect();
        assert!(
            leaked_standard.is_empty(),
            "EventFilter must apply on every follow-up window without leaking standard docs: {leaked_standard:?}"
        );
        let vip_ids: Vec<i64> = all_events
            .iter()
            .filter(|e| e["operationType"] == "insert")
            .filter_map(|e| e["documentKey"]["_id"].as_i64())
            .collect();
        assert!(
            vip_ids.contains(&88_001) && vip_ids.contains(&88_003) && vip_ids.contains(&99_001),
            "all VIP inserts must be delivered: {vip_ids:?}"
        );
    }

    /// Regression test: `>= 256` quiet tokenless subscriptions after a burst of unwanted writes
    /// must not feed on each other's `__kimmy.__webhook_progress` writes into an endless
    /// self-amplifying write storm on subsequent idle ticks.
    #[tokio::test]
    async fn tick_drain_quiet_subscriptions_above_window_size_do_not_self_amplify() {
        const SUBS: usize = 260;
        const BURST: i64 = 260;
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        let _quiet = state.engine.create_collection("shop", "quiet").unwrap();
        let clicks = state.engine.create_collection("shop", "clicks").unwrap();
        let (addr, _rx) = a_telling_receiver().await;

        let registry =
            state.engine.create_system_collection(WEBHOOKS_DB, WEBHOOKS_COLLECTION).unwrap_or_else(
                |_| state.engine.get_collection(WEBHOOKS_DB, WEBHOOKS_COLLECTION).unwrap(),
            );
        let progress = progress_collection(&state).unwrap();
        let now = state.engine.version_vector().unwrap();
        state
            .engine
            .write_batch(kimmy_storage::WriterHolder::Write, |scope| {
                for i in 0..SUBS {
                    let id = format!("wh_quiet_{i:04}");
                    let (seed_id, seed) = progress_seed(&state, &id, &now, None);
                    scope.insert(
                        &registry,
                        bson::doc! {
                            "_id": id,
                            "url": format!("http://{addr}/hook"),
                            "secret": "s",
                            "database": "shop",
                            "collection": "quiet",
                            "operations": ["insert"],
                            "receiverToken": false,
                        },
                    )?;
                    scope.replace(&progress, &seed_id, seed, true)?;
                }
                Ok(())
            })
            .unwrap();

        // Single burst of unwanted writes (`> BATCH * 4 = 256`).
        for i in 0..BURST {
            state.engine.insert(&clicks, bson::doc! { "_id": i }).unwrap();
        }

        let oplog_len = || {
            state
                .engine
                .entries_for_delivery(Hlc::ZERO, 100_000, kimmy_storage::WalkScope::Background)
                .unwrap()
                .entries
                .len()
        };

        let limits = Limits {
            max_rounds_per_tick: 4,
            tick_drain_budget: Duration::from_secs(30),
            ..Limits::default()
        };
        let mut backoff = Backoff::default();
        let me = node(0xAA);

        // Tick 1: drains the 260-row unwanted burst.
        a_tick_under(&state, me, &mut backoff, limits).await;
        let len_after_t1 = oplog_len();

        // Ticks 2 and 3 with ZERO user writes must converge: zero additional progress writes.
        a_tick_under(&state, me, &mut backoff, limits).await;
        let len_after_t2 = oplog_len();
        a_tick_under(&state, me, &mut backoff, limits).await;
        let len_after_t3 = oplog_len();

        assert_eq!(
            len_after_t2, len_after_t1,
            "idle tick 2 must not sustain a progress write storm: t1={len_after_t1}, t2={len_after_t2}, t3={len_after_t3}"
        );
        assert_eq!(
            len_after_t3, len_after_t1,
            "idle tick 3 must not sustain a progress write storm: t1={len_after_t1}, t2={len_after_t2}, t3={len_after_t3}"
        );
    }
}
