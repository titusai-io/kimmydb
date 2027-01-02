//! The replication loop: find peers, sync with them, repeat.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use kimmy_core::NodeId;
use kimmy_storage::Engine;
use tracing::{Instrument, debug, error, info, warn};

use crate::discovery::SeedSource;
use crate::health::{DEFAULT_FANOUT, ListedLive, PeerHealth};
use crate::membership::Members;
use crate::protocol::ProtocolError;
use crate::repair_ledger::Judged;
use crate::transport::{
    Dialled, DivergenceProbe, PeerStalls, PullTurn, Repair, dial_for_round, dial_unlisted,
    sync_once_dialled_pooled, sync_once_pooled,
};

/// How often to run a round against every known peer.
pub const DEFAULT_SYNC_INTERVAL: Duration = Duration::from_secs(5);
/// How long an origin must stand stalled before the cut digest compares it whole. Internal.
pub const DEFAULT_DIGEST_STALL: Duration = Duration::from_secs(10 * 60);

/// How often to re-resolve the seed sources.
///
/// Separate from the sync interval and deliberately slower: DNS is the
/// expensive half, and a Kubernetes Service does not change pod set every few
/// seconds. But it must happen *repeatedly* — a node that resolved only at
/// startup would never see a peer that joined after it.
pub const DEFAULT_DISCOVERY_INTERVAL: Duration = Duration::from_secs(30);

/// What the loop reports about a peer's staleness after each successful round:
/// the peer, and how far it trails this node when that exceeds tombstone
/// retention (`None` when within the window).
pub type PeerStalenessHook = Arc<dyn Fn(NodeId, Option<u64>) + Send + Sync>;

/// What one sync tick did, for the caller to count (ADR-123).
///
/// Everything here is a fact only the loop can see: which rounds failed,
/// which peers it is leaving alone, and what the rounds that succeeded had
/// to skip. Each is a number that says "something is wrong" when
/// `kimmy_replication_lag_seconds` says nothing — a failed round reports no
/// lag at all, by design (ADR-122), so a cluster wedged on a round that
/// fails every time read 0 lag and every member live for as long as it was
/// wedged.
///
/// A tick makes one **contact** per peer and may make several **pulls**
/// within it, draining a backlog while the batch cap keeps truncating it
/// (ADR-157). The counters of what the entries did — `ddl_applied`,
/// `ddl_refused`, `ddl_declined`, the two `entries_skipped_*` and
/// `repair_rounds` — sum over the pulls, which is the work the tick actually
/// did. The divergence pair is per contact, one `divergence_checks` or one `divergence_skips`
/// per peer, decided by the tick's last pull at it; and `failed` is per
/// contact too, since a failure ends one.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RoundReport {
    /// Each digest ask this loop sent in the tick, with the peer it went to. Filled ONLY when
    /// `ReplicationConfig::record_rounds_for_tests` is set: a record, which changes nothing sent and no time of sending.
    pub digest_asks: Vec<(NodeId, kimmy_storage::DigestAsk)>,
    /// Each repair this loop planned in the tick: peer, collection, kind. Filled ONLY when
    /// `record_rounds_for_tests` is set, as `digest_asks`.
    pub repairs_planned: Vec<(NodeId, kimmy_core::CollectionId, crate::transport::Repair)>,
    /// Rounds in this tick that failed, whatever the cause: a peer that could
    /// not be reached, a handshake that was refused, a batch that could not
    /// be applied. One per peer attempted, so at most the fanout. A caller
    /// adds this to a counter; a counter that keeps rising while the lag
    /// gauge sits at 0 is the shape of the silent wedge.
    pub failed: usize,
    /// Peers this node is currently backing off from after failures, as of
    /// the end of the tick: 0 when every known peer answered its last
    /// round, or when there are no peers. A level, for a gauge.
    pub backing_off: usize,
    /// Replicated schema changes the rounds in this tick applied —
    /// `SyncOutcome::ddl`, summed over the pulls, counted as each apply
    /// commits (ADR-177). Entries **applied**, not received: a refused,
    /// declined, unknown-collection or purge-pending one is not counted here.
    /// Nor is a replayed drop this node had already recorded, or a change for
    /// a collection dropped here (counted only as superseded); no outcome
    /// series counts those two. Nor is a change whose entry this node
    /// already held as sent: that is [`Self::ddl_held`]. A change applied
    /// again with its entry not held — a definition standing here whose
    /// entry is not, a creation or drop that is history — is counted
    /// (`kimmy_sync_ddl_applied_total`).
    pub ddl_applied: usize,
    /// Replicated schema changes the rounds in this tick carried that this
    /// node already held, entry and all, and so did not apply again or
    /// append — `SyncOutcome::ddl_held`, summed over the pulls
    /// (`kimmy_sync_ddl_held_total`).
    pub ddl_held: usize,
    /// Replicated schema changes the rounds in this tick could not apply to
    /// this node's state and skipped — `SyncOutcome::ddl_refused`, summed
    /// over the peers reached. Each one is an index this node now lacks and
    /// its peers hold, and nothing will retry it; the `warn!` at the time
    /// names it.
    pub ddl_refused: usize,
    /// Replicated index drops the rounds in this tick declined because the
    /// index here was created after the drop — `SyncOutcome::ddl_declined`,
    /// summed over the peers reached (ADR-141).
    pub ddl_declined: usize,
    /// Collections the cross-member divergence check currently has confirmed
    /// against some peer (ADR-133): held there and not here, or held by
    /// both with disagreeing document counts. A level, like `backing_off` —
    /// but keyed per peer, and for the count half per collection *and* peer,
    /// not per tick: a finding clears only when a later contact with the
    /// specific peer that reported it (and, for a count finding, the same
    /// probe of the same collection against that peer) no longer sees it,
    /// never merely because some tick's union of every peer reached that
    /// tick came up empty. See `DivergenceTracker::observe` for why a
    /// per-tick reading would have left this permanently unable to confirm
    /// past a handful of peers, or past one collection. It moves for exactly
    /// the condition that left every other field in this report at its
    /// healthiest value while the cluster silently lost data.
    pub divergent_collections: usize,
    /// Contacts in this tick whose round actually ran the cross-member
    /// check — the pull reached the peer's true tail, so `sync_once`
    /// returned a `divergent` set rather than `None` (ADR-135). A counter,
    /// summed over the peers reached.
    ///
    /// Without it `divergent_collections` reading 0 means two different
    /// things — *checked, and the peers agree* and *not checked at all* —
    /// and an operator cannot tell them apart from the metric alone. This
    /// is the half that says the reading is worth something.
    ///
    /// Incremented in the same branch that folds the finding into
    /// `DivergenceTracker`, not beside it, so this can never report a check
    /// the tracker was not told about.
    pub divergence_checks: usize,
    /// Contacts in this tick whose round did **not** run the check: the
    /// round completed but the pull was truncated by the batch cap
    /// (ADR-133's skip, ADR-135's counter), or the round failed (ADR-145).
    /// A counter, on the same terms.
    ///
    /// A failed round is in `failed` *and* here, since ADR-145: whatever
    /// failed and however far it got, the gauge was not re-examined on
    /// that round, which is the one thing this counter says. So
    /// `divergence_checks + divergence_skips` is every round this tick
    /// attempted, and `failed` is the part of the skips that failed. Before
    /// ADR-145 a failed round was in neither, and a member whose every
    /// round failed read as *both flat* — the same shape as a member with
    /// no peers — while its gauge went on serving a number half an hour
    /// old.
    pub divergence_skips: usize,
    /// Distinct collection ids remembered as register holes from the existence half that this
    /// member still holds no record of (gauge, expected 0).
    pub register_holes: usize,
    /// `(peer, id)` pairs currently standing stopped at an entry into a missing register physical
    /// created within this member's coverage (gauge, expected 0).
    pub register_stops: usize,
    /// Scoped register physical answers whose creation stamp sat above this member's witnessed
    /// vector (counter).
    pub register_answer_above_vector: usize,
    /// Count-repair fallbacks on a held hidden physical refused without a scoped snapshot (counter).
    pub count_repair_hidden_refused: usize,
    /// Register divergence detector counters accumulated during this tick.
    pub register_detector: crate::register_repair::RegisterDetectorCounts,
    /// Checked contacts in this tick in which the count half of the check
    /// compared the probed collection's count against the peer's
    /// (ADR-145). A counter. `divergence_checks` says the check ran;
    /// this says the half that catches a lost run of documents did.
    pub divergence_count_compared: usize,
    /// Checked contacts in this tick in which the count half was deferred:
    /// the rotation named a collection and the probe was dropped because
    /// the peer is behind this node and still advancing (ADR-133 defect 2,
    /// as amended by ADR-145). A counter. Rising on a busy cluster is
    /// ordinary; `divergence_count_compared` flat while this and
    /// `divergence_checks` rise is a count half that has not looked at
    /// anything.
    pub divergence_count_deferred: usize,
    /// Collections the cut digest compared in this tick (B3), equal or not.
    /// A counter, summed over the checked contacts; flat while
    /// `divergence_checks` rises is a digest that has looked at nothing, which
    /// a gauge reading 0 cannot say.
    pub digest_compared: usize,
    /// Checked contacts whose peer answered no digest: one that failed to
    /// compute it. Never compared.
    pub digest_unanswered: usize,
    /// Contacts asked with the cut alone, to learn whether the peer answers a
    /// digest before this node pays for its own scan.
    pub digest_probed: usize,
    /// Collections not compared in this tick, by reason (`Defer::ALL` order):
    /// none of them silent.
    pub digest_deferred: [usize; kimmy_storage::Defer::ALL.len()],
    /// Collections the cut digest currently has confirmed against some peer
    /// (B3). A level. Also counted in `divergent_collections`; this says which
    /// half moved it.
    pub digest_divergent_collections: usize,
    /// What the document repair counted in this tick (repair design section 15.2).
    pub repair: crate::transport::RepairCounts,
    /// Collections the loop guard has stopped for recurring. A level.
    pub digest_repair_stopped: usize,
    /// Whether `cluster.divergence_repair` is on. A level, for a gauge.
    pub repair_enabled: bool,
    /// The collected-through horizon's wall time, in seconds since the epoch: the cutoff of
    /// the last retention pass that collected a tombstone, or this build's reset at open. A
    /// level, for a gauge; 0 when the store has none (a read that failed).
    pub tombstone_horizon_secs: u64,
    /// Kept digest rows a self-check found disagreeing with their records and
    /// corrected, since the process started. A level; zero on a healthy node.
    pub digest_drift_total: u64,
    /// Collections whose definition digest (B3 half 2) was compared in this tick,
    /// equal or not. A counter, summed over the checked contacts; **not** the
    /// ones a refusal hint explained, which are `definition_explained`.
    pub definition_compared: usize,
    /// Collections whose definitions differed and a valid refusal hint covered
    /// every differing name: counted as their own outcome, never as compared, so
    /// an operator can see refusals masking collections.
    pub definition_explained: usize,
    /// Checked contacts whose peer answered no definition digest: one that
    /// failed to compute it, or saw two different cuts.
    pub definition_unanswered: usize,
    /// Collections whose definitions were not compared in this tick, by reason
    /// (`DefinitionDefer::ALL` order): none of them silent.
    pub definition_deferred: [usize; kimmy_storage::DefinitionDefer::ALL.len()],
    /// Collections the definition digest currently has confirmed against some
    /// peer (B3 half 2). A level. Also counted in `divergent_collections`; this
    /// says which half moved it.
    pub definition_divergent_collections: usize,
    /// When the check last ran against any peer — the instant of the last
    /// contact whose round ran it; `None` before the first such contact
    /// (ADR-145, ADR-154). Carried on every tick, checked or not, so it is
    /// a level the receiver replaces. The receiver computes the age from it
    /// *when the age is read*, not when this report was made: a report
    /// that carried the age itself, as ADR-145 first had it, froze the age
    /// with everything else on a member whose tick did not end — a loop
    /// waiting on the single writer pushed nothing for an hour, and the one
    /// series meant to say its gauge was old read the same number on every
    /// scrape (ADR-154). An instant cannot go stale: seconds since it is a
    /// subtraction the reader does against its own clock, whether or not
    /// this loop ever ticks again.
    pub divergence_last_check: Option<Instant>,
    /// When a round with any peer last completed — the contact's last pull
    /// came back and its lag was measured; `None` before the first
    /// (ADR-187). Carried on every tick as a level, like the check's
    /// instant, and for the same reason: the reader subtracts it from its
    /// own clock, so the age of `kimmy_replication_lag_seconds` and the
    /// other figures this loop sets keeps rising through ticks whose every
    /// round fails and through a tick that never ends.
    ///
    /// **Rounds, not ticks and not checks.** A tick in which every round
    /// failed still reports, and a check can be skipped while rounds
    /// complete, so neither says the lag gauge was re-measured.
    pub last_completed_round: Option<Instant>,
    /// Batches the rounds in this tick stopped short at an entry for a
    /// collection this node does not hold — `SyncOutcome::unknown_collection`,
    /// summed over the peers reached (ADR-148). A counter. Each one is a
    /// window this node re-serves from the same place next round until the
    /// collection is here; the round plans a snapshot from the peer to
    /// bring it, and `repair_rounds` counts that happening.
    pub entries_skipped_unknown_collection: usize,
    /// Entries the rounds in this tick left for a later window because
    /// they sat above the vector the peer had advertised for their origin
    /// — `SyncOutcome::deferred`, summed (ADR-148). A counter. Ordinary and
    /// rare on a busy cluster: the peer appended them between advertising
    /// and serving, and the next round takes them from the right position.
    pub entries_skipped_beyond_advertised: usize,
    /// Batches the rounds in this tick stopped short at a replicated
    /// creation waiting for this node's drop purger to remove what an earlier
    /// collection of that name held — `SyncOutcome::purge_pending`, summed
    /// (ADR-189). A counter. Each one is a window re-served from the same
    /// place until the purge is done; nothing is missing, so no repair is
    /// planned.
    pub entries_skipped_purge_pending: usize,
    /// Batches the rounds in this tick stopped short at an entry of a field collection whose clock is
    /// more than `max_clock_skew_secs` ahead of this node's, and snapshot pages stopped at such a
    /// document — `SyncOutcome::clock_refused`, summed (U1). A counter. Each one is a window or page
    /// re-served from the same place until the entry is due; nothing is missing, so no repair is
    /// planned.
    pub entries_skipped_clock_refused: usize,
    /// Pulls in this tick spent on a *count* repair against a peer (ADR-148):
    /// re-serving its oplog from below this node's position, or pulling its
    /// snapshot, because the check confirmed a divergence against it or a
    /// batch stopped at a collection this node lacks. A counter. Rising is
    /// a repair under way; it stops when the repair is done.
    pub repair_rounds: usize,
    /// Where the tick's pulls spent their time, how long what they carried
    /// had waited, and how each contact ended (ADR-175). Counters and
    /// histograms, summed over the tick.
    pub pulls: PullReport,
    /// Whether this tick was scheduled by a reset rather than by the
    /// ticker's own interval (ADR-195): the previous tick ended `Budget`
    /// while still advancing on at least one peer, and this one continues
    /// draining it at once instead of after a full `sync_interval_secs`.
    /// True for every tick in a reset chain, not only the first.
    pub reset: bool,
    /// Whether this tick was an early retry of one that found no peers, rather
    /// than the ticker's own interval (ADR-202's addendum): a member that
    /// starts before discovery or SWIM has named anyone would otherwise serve
    /// out a full `sync_interval_secs` before its first pull. Exclusive with
    /// [`Self::reset`], and never a tick that opened (`tick_opened`).
    pub early_retry: bool,
    /// Peers this tick had to choose from, after discovery or membership and
    /// the addresses that answered as this node itself were taken out: 0 is a
    /// tick that found none.
    pub peers_known: usize,
    /// How many resolutions of the seeds have completed so far this run, a
    /// counter: the ticker's own, and one more for each early retry of a tick that
    /// found nothing discovered (ADR-202's addendum), so a resolver that failed at
    /// the start is asked again within a retry and not a discovery interval later.
    /// A resolution runs beside the loop, one at a time, so a resolver that hangs
    /// adds nothing here and holds nothing up.
    pub discoveries: u64,
    /// Whether this tick called `stalls.tick_opened()` (ADR-195): about
    /// once `sync_interval_secs` has passed since the last one did,
    /// whether the ticks in between were ordinary or a chain of resets.
    /// What `REPAIR_COOLDOWN_ROUNDS` and the not-moved-sighting throttle
    /// behind `FROZEN_CONTACTS` both advance on — never true on every tick
    /// of a reset chain, or either constant's wall-clock reasoning breaks.
    pub opened: bool,
}

/// Upper bounds of `kimmy_sync_pull_seconds`, in microseconds (ADR-175).
///
/// Dense where an ordinary pull lands, and reaching as far as a phase can
/// really go:
/// - **Bottom:** a converged window of a few entries on localhost takes about
///   a millisecond.
/// - **Ordinary pulls:** a full 1,024-entry batch applied in 25–30 ms on a
///   local benchmark (0.30.1's notes), and round 0310's drain fitted 22–23
///   full windows into a five-second tick, about 220 ms a pull.
/// - **Top:** not the tick. The first pull of a contact always runs, and
///   `cluster.sync_interval_secs` has no upper bound. `serve` is bounded by
///   the 30 s request timeout. `wait` is bounded by nothing: a replicated
///   batch takes the writer without a budget, behind whatever holds it, and a
///   retention pass has held it for ten to twelve minutes. So the bounds
///   run past 30 s to fifteen minutes.
pub const PULL_BUCKETS_US: [u64; 16] = [
    1_000,
    5_000,
    10_000,
    25_000,
    50_000,
    100_000,
    250_000,
    500_000,
    1_000_000,
    2_500_000,
    5_000_000,
    10_000_000,
    30_000_000,
    60_000_000,
    300_000_000,
    900_000_000,
];

/// Upper bounds of `kimmy_sync_entry_wait_seconds`, in microseconds
/// (ADR-175).
///
/// An entry written just before a tick waits for the pull alone, a few
/// milliseconds; one written just after waits the whole interval, five
/// seconds by default; and one behind a backlog waits as long as the drain.
/// So the bounds are dense below the interval, where one tick's cadence is
/// read, and wide above it, where a backlog's age is, up to the hour.
pub const ENTRY_WAIT_BUCKETS_US: [u64; 11] = [
    100_000,
    250_000,
    500_000,
    1_000_000,
    2_000_000,
    5_000_000,
    10_000_000,
    30_000_000,
    60_000_000,
    300_000_000,
    3_600_000_000,
];

/// A histogram as the loop gathers it: observations in each bucket, **not**
/// cumulative, with an implicit `+Inf` the count covers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Histogram<const N: usize> {
    pub buckets: [u64; N],
    pub count: u64,
    pub sum_us: u64,
}

impl<const N: usize> Default for Histogram<N> {
    fn default() -> Self {
        Self { buckets: [0; N], count: 0, sum_us: 0 }
    }
}

impl<const N: usize> Histogram<N> {
    /// One observation against `bounds`, in microseconds.
    pub fn observe(&mut self, value: Duration, bounds: &[u64; N]) {
        let us = u64::try_from(value.as_micros()).unwrap_or(u64::MAX);
        if let Some(slot) = bounds.iter().position(|upper| us <= *upper) {
            self.buckets[slot] += 1;
        }
        self.count += 1;
        self.sum_us = self.sum_us.saturating_add(us);
    }

    /// Fold in another histogram over the same bounds.
    pub fn add(&mut self, other: &Self) {
        for (into, from) in self.buckets.iter_mut().zip(other.buckets) {
            *into += from;
        }
        self.count += other.count;
        self.sum_us = self.sum_us.saturating_add(other.sum_us);
    }
}

/// How a tick's contact with a peer ended (ADR-175): whether it left a
/// backlog behind for the next tick, and if so what stopped the drain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContactEnd {
    /// The last pull did not come back truncated: nothing more could be
    /// pulled from this peer at once. The ordinary end. Not proof there is
    /// nothing left — a batch stopped at a collection this node lacks ends
    /// here too, and `kimmy_sync_entries_skipped_total` says so — and not
    /// proof nothing is waiting: what the peer appends after its window was
    /// served waits for the next tick.
    CaughtUp,
    /// Truncated, and the next pull would not have fitted in what was left
    /// of the tick (ADR-157): a backlog carried into the next tick because
    /// the tick's time ran out.
    Budget,
    /// Truncated with time left, at [`MAX_PULLS_PER_CONTACT`]: a backlog
    /// carried because the contact made as many pulls as one may.
    Ceiling,
    /// A pull failed, which ends the contact however far it got.
    Failed,
}

impl ContactEnd {
    pub const COUNT: usize = 4;
    pub const ALL: [ContactEnd; Self::COUNT] =
        [Self::CaughtUp, Self::Budget, Self::Ceiling, Self::Failed];

    pub fn label(self) -> &'static str {
        match self {
            Self::CaughtUp => "caught_up",
            Self::Budget => "budget",
            Self::Ceiling => "ceiling",
            Self::Failed => "failed",
        }
    }

    pub fn slot(self) -> usize {
        self as usize
    }
}

/// What the tick's pulls measured (ADR-175). See [`PullTiming`](kimmy_storage::PullTiming).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PullReport {
    /// The peer's walk and the wire, per pull.
    pub serve: Histogram<{ PULL_BUCKETS_US.len() }>,
    /// Waiting for this node's single writer while applying, per pull.
    pub wait: Histogram<{ PULL_BUCKETS_US.len() }>,
    /// Applying, less the wait, per pull.
    pub apply: Histogram<{ PULL_BUCKETS_US.len() }>,
    /// Entries the pulls carried. Against `apply`'s sum, the cost of one.
    pub entries: u64,
    /// How long the oldest entry this node lacked had waited when its pull
    /// arrived, per pull that carried one.
    pub entry_wait: Histogram<{ ENTRY_WAIT_BUCKETS_US.len() }>,
    /// Pulls whose oldest lacked entry was stamped ahead of this node's
    /// clock, and so could not be observed in `entry_wait`.
    pub entry_wait_ahead: u64,
    /// Contacts, by how they ended, in [`ContactEnd::ALL`] order.
    pub contacts: [u64; ContactEnd::COUNT],
}

impl PullReport {
    /// Fold in one pull.
    pub fn pulled(&mut self, pull: &kimmy_storage::PullTiming) {
        self.serve.observe(pull.serve, &PULL_BUCKETS_US);
        self.wait.observe(pull.wait, &PULL_BUCKETS_US);
        self.apply.observe(pull.apply, &PULL_BUCKETS_US);
        self.entries += pull.entries as u64;
        match pull.oldest_lacked {
            Some(kimmy_storage::EntryWait::Waited(waited)) => {
                self.entry_wait.observe(waited, &ENTRY_WAIT_BUCKETS_US)
            }
            Some(kimmy_storage::EntryWait::Ahead) => self.entry_wait_ahead += 1,
            None => {}
        }
    }

    /// Count one contact's end.
    pub fn ended(&mut self, end: ContactEnd) {
        self.contacts[end.slot()] += 1;
    }

    /// Fold in another report: a tick's, into a running total.
    pub fn add(&mut self, other: &PullReport) {
        for (into, from) in [
            (&mut self.serve, &other.serve),
            (&mut self.wait, &other.wait),
            (&mut self.apply, &other.apply),
        ] {
            into.add(from);
        }
        self.entries += other.entries;
        self.entry_wait.add(&other.entry_wait);
        self.entry_wait_ahead += other.entry_wait_ahead;
        for (into, from) in self.contacts.iter_mut().zip(other.contacts) {
            *into += from;
        }
    }
}

/// What a contact does after a pull that succeeded (ADR-157, ADR-175).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AfterPull {
    /// Pull from this peer again this tick.
    Again,
    /// The contact is over, and this is why.
    End(ContactEnd),
}

/// Decide [`AfterPull`] from whether the pull came back `truncated`, whether
/// another would `fit` in the tick, and how many `pulls` the contact has
/// made. Out of the loop so the decision the `ended` label reports is one
/// with a test of its own, and so the label cannot be decided apart from what
/// the loop does.
fn after_pull(truncated: bool, fits: bool, pulls: usize) -> AfterPull {
    match (truncated, fits) {
        (false, _) => AfterPull::End(ContactEnd::CaughtUp),
        (true, false) => AfterPull::End(ContactEnd::Budget),
        (true, true) if pulls < MAX_PULLS_PER_CONTACT => AfterPull::Again,
        (true, true) => AfterPull::End(ContactEnd::Ceiling),
    }
}

/// Whether `peer`'s `took` makes it the new slowest contact of the tick,
/// against `current` — the tick-overrun warning's `slowest_peer` (ADR-154).
/// Out of the loop for the same reason `after_pull` is: one decision with a
/// test of its own, made once per contact end rather than three times inline.
fn slower(
    current: Option<(SocketAddr, Duration)>,
    peer: SocketAddr,
    took: Duration,
) -> Option<(SocketAddr, Duration)> {
    match current {
        Some((_, d)) if d >= took => current,
        _ => Some((peer, took)),
    }
}

/// What the loop reports after every sync tick. See [`RoundReport`].
pub type RoundHook = Arc<dyn Fn(RoundReport) + Send + Sync>;

/// A stand-in for resolving the seeds: see [`ReplicationConfig::resolver`].
pub type Resolver = Arc<
    dyn Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = BTreeSet<SocketAddr>> + Send>>
        + Send
        + Sync,
>;

pub struct ReplicationConfig {
    pub seeds: Vec<SeedSource>,
    pub secret: String,
    /// This node's own listener, so it does not sync with itself.
    pub local: SocketAddr,
    pub sync_interval: Duration,
    pub discovery_interval: Duration,
    /// Peers contacted per round.
    ///
    /// A cap rather than a quota: a cluster smaller than this contacts
    /// everyone. Keeping it constant is what makes the per-round cost
    /// independent of cluster size.
    pub fanout: usize,
    /// Where to send discovered addresses so membership can announce to them.
    ///
    /// Membership finds the rest of the cluster by gossip once it has *one*
    /// contact, but a node that starts alone has none — so discovery keeps
    /// feeding it, not only at startup.
    pub announce: Option<tokio::sync::mpsc::Sender<SocketAddr>>,
    /// Live members according to SWIM, when membership is running.
    ///
    /// Preferred over discovery once it knows anyone: discovery reports who was
    /// *configured*, membership reports who is *up*, and only the second can
    /// tell a node that was removed from a Service from one that never
    /// answered. Discovery remains the bootstrap and the fallback.
    pub members: Option<Members>,
    /// Called after each sync round with the round's worst replication lag,
    /// in milliseconds: how far behind in time this node is against the peers
    /// it reached (ADR-122). Milliseconds since ADR-175: whole seconds,
    /// truncated, could not read an effect of a few seconds.
    ///
    /// A callback rather than a metrics handle: the peer's version vector —
    /// the only thing lag can honestly be computed from — exists nowhere but
    /// this loop, and this crate has no business knowing what the caller does
    /// with the number (ADR-043 called this shape out when deferring the
    /// metric). Not called when no peer was reached: an unreachable cluster
    /// has *unknown* lag, and overwriting the last known value with zero
    /// would report the outage as perfect health.
    pub on_lag: Option<std::sync::Arc<dyn Fn(u64) + Send + Sync>>,
    /// This node's `storage.tombstone_retention_secs`: the window past which a
    /// peer that has not caught up may resurrect a delete (ADR-085).
    pub tombstone_retention: Duration,
    /// Called after every successful round with the peer's id and, when it
    /// trails this node by more than tombstone retention, by how much;
    /// `None` when it is within the window. Same shape as `on_lag`, for the
    /// same reason: the peer's vector exists nowhere but this loop.
    pub on_peer_staleness: Option<PeerStalenessHook>,
    /// Called once after every sync tick, reached peers or not, with what
    /// the tick did that `on_lag` cannot say: rounds that failed, peers
    /// being backed off, schema changes refused (ADR-123). Same shape as
    /// `on_lag`, for the same reason — this crate knows nothing about
    /// metrics — and unlike `on_lag` it *is* called when no peer was
    /// reached, because "every round failed" is precisely the report.
    pub on_round: Option<RoundHook>,
    /// How long an origin must stand stalled before the cut digest compares it whole (D1-a;:
    /// 10 minutes, and at least `STALL_PROBES` answered probes). Internal, not an operator setting: the rows set it
    /// short. Carried into the loop's `PeerStalls`, which judges each (peer, origin) against it.
    pub digest_stall: Duration,
    /// How long a peer behind this member must stand still before its document counts are compared all the same
    /// ([`crate::FROZEN_AFTER`]). Internal, not an operator setting: a test with a short interval sets it short.
    pub frozen_after: Duration,
    /// Fill the round report's `digest_asks` and `repairs_planned` (a record for tests: each ask and planned
    /// repair cloned). Off by default; kimmyd never sets it.
    pub record_rounds_for_tests: bool,
    /// Where each peer's last advertised vector is kept, for the replication
    /// lag gauge to be computed from when it is read (ADR-175's addendum).
    pub lag_vectors: Option<std::sync::Arc<LagVectors>>,
    /// The catching-up marker (ADR-202): judged every tick from what the tick's
    /// successful contacts read, and re-read from its file so an operator's
    /// clear is live.
    pub catch_up: Option<Arc<crate::catchup::CatchUp>>,
    /// `cluster.expected_members`: the mutual clear also requires this many
    /// members (reached, plus this one).
    pub expected_members: Option<usize>,
    /// How long an address that answered as this node itself stays out of the
    /// peers before it is dialled once more (ADR-202). The address can come to
    /// name another node (a copy of a data directory fixed and restarted with a
    /// new id, a service or load-balancer address whose backends changed), so
    /// the answer is not kept for the life of the process.
    pub self_recheck: Duration,
    /// What resolves the seeds, in place of resolving [`Self::seeds`] themselves:
    /// for a test that needs a resolver that hangs, fails or counts its calls.
    /// `None` is every real node.
    pub resolver: Option<Resolver>,
    /// `cluster.divergence_repair`: whether a confirmed digest finding plans a document
    /// repair. Off, the detectors keep running and nothing is planned (each skipped plan is
    /// counted `disabled`).
    pub divergence_repair: bool,
    /// `cluster.repair_max_documents`: a collection with more live documents than this is
    /// not repaired by a document repair (counted `too_large`).
    pub repair_max_documents: u64,
    /// `cluster.repair_max_index_documents`: a collection with more live documents than this
    /// is not given a repaired index (counted `too_large` in the definition series).
    pub repair_max_index_documents: u64,
    /// `cluster.register_repair_cooldown_secs`: how long a whole-database repair pull waits
    /// before it is tried again with that peer after failing or being released for not moving,
    /// and how long a peer's answer that it holds a fact parked is remembered.
    pub register_repair_cooldown: Duration,
    /// `cluster.push_notify_enabled`: whether this member sends best-effort `Notify` wake-up
    /// hints on local commit and wakes its pull loop early on inbound `Notify` hints.
    /// Periodic anti-entropy (`sync_interval`) remains the sole correctness mechanism.
    pub push_notify_enabled: bool,
    /// `cluster.push_notify_debounce_ms`: trailing-edge burst coalescing window after a
    /// leading-edge `Notify` hint (an idle local commit fires immediately; follow-up commits
    /// within this window coalesce into one trailing hint at `last_dispatched_at + window`),
    /// and minimum spacing between wake-triggered pull ticks.
    pub push_notify_debounce: Duration,
    /// Shared wake handle wired from `transport::serve_with_wake` to wake this loop when an
    /// authenticated `Message::Notify` arrives ahead of our witnessed watermark.
    pub pull_wake: Option<crate::push_notify::PullWake>,
    /// Hook counting `Notify` hints successfully sent to peers.
    pub on_push_notify_sent: Option<crate::push_notify::PushNotifyCountHook>,
    /// Hook counting local commits or in-flight hints coalesced rather than sent individually.
    pub on_push_notify_coalesced: Option<crate::push_notify::PushNotifyCountHook>,
    /// Hook counting wake-triggered pull ticks started from inbound `Notify` hints.
    pub on_push_notify_woke_pull: Option<crate::push_notify::PushNotifyCountHook>,
    /// Override idle TTL for `pull_pool` in tests (defaults to `POOL_IDLE_TTL`).
    #[cfg(test)]
    pub(crate) pool_idle_ttl: Option<Duration>,
}

/// Each peer's last advertised vector, kept for the replication lag gauge,
/// which is computed from them when it is read rather than pushed after a
/// round that succeeded (ADR-175's addendum, ADR-194).
///
/// Recorded whenever a round has read a peer's vectors, whether the round
/// then succeeded or failed, so a peer whose every round fails after that
/// read still counts: in round 0430 the gauge read 0 on a member missing
/// another's writes, because only successful rounds reported. A round that
/// fails before it reads them leaves the last one standing. An entry goes
/// when membership no longer lists the peer as live, a member SWIM marked
/// down included. The gauge never freezes, since it is
/// computed against the clock and this node's current witnessed vector, and
/// it clears as soon as the entries arrive by any route, a third member's
/// included.
#[derive(Debug, Default)]
pub struct LagVectors(
    parking_lot::Mutex<std::collections::HashMap<SocketAddr, kimmy_core::VersionVector>>,
);

impl LagVectors {
    /// Keep `theirs` as `peer`'s last advertised vector.
    pub fn record(&self, peer: SocketAddr, theirs: kimmy_core::VersionVector) {
        self.0.lock().insert(peer, theirs);
    }

    /// Forget every peer that is not in `live`.
    pub fn retain(&self, live: &std::collections::BTreeSet<SocketAddr>) {
        self.0.lock().retain(|peer, _| live.contains(peer));
    }

    /// How far behind this node is, in milliseconds, at `now_ms`, given
    /// what it has `witnessed`: the most over every peer kept, 0 for none.
    pub fn lag_ms(&self, witnessed: &kimmy_core::VersionVector, now_ms: u64) -> u64 {
        self.0
            .lock()
            .values()
            .map(|theirs| kimmy_storage::lag_behind_ms(witnessed, theirs, now_ms))
            .max()
            .unwrap_or(0)
    }
}

/// The most pulls one contact makes in a tick, however much of the tick's
/// budget is left (ADR-157's addendum). A constant, not a setting.
///
/// The budget ends an ordinary drain, and it cannot end a bad one early: a
/// peer that answers every pull with a window that moves nothing and says it
/// is not exhausted is pulled from again until the tick's deadline. What such
/// a pull costs is its connection: a fresh TCP and TLS handshake and the HMAC
/// exchange, about 14 ms on localhost even from a peer doing no work, which
/// is 145 pulls in a two-second tick and 326 in a five-second one. A pull a
/// real drain makes costs more — round 0310's re-serve drain fitted 22–23
/// full windows into each five-second tick — so the two cannot be told apart
/// by rate, only bounded.
///
/// 128 is above every tick of real draining measured, with room to spare, and
/// at the default interval it holds a peer like that to under two seconds of
/// a five-second tick. What it costs a real drain is a spill: a tick that
/// could have pulled more than 128 full windows (about 131,000 entries) from
/// one peer leaves the rest to the next tick, one tick later per 131,000
/// entries at most.
pub const MAX_PULLS_PER_CONTACT: usize = 128;

/// How long an address that answered as this node itself stays out of the peers
/// before it is dialled once more (ADR-202).
pub const SELF_RECHECK: Duration = Duration::from_secs(300);

impl ReplicationConfig {
    pub fn new(seeds: Vec<SeedSource>, secret: String, local: SocketAddr) -> Self {
        Self {
            seeds,
            secret,
            local,
            sync_interval: DEFAULT_SYNC_INTERVAL,
            discovery_interval: DEFAULT_DISCOVERY_INTERVAL,
            fanout: DEFAULT_FANOUT,
            announce: None,
            members: None,
            on_lag: None,
            // The storage default (the oplog window plus the clock bound); a caller with a configured window passes
            // its own, and zero disables the check.
            tombstone_retention: Duration::from_millis(
                24 * 60 * 60 * 1000 + kimmy_storage::DEFAULT_MAX_CLOCK_SKEW_MS,
            ),
            on_peer_staleness: None,
            on_round: None,
            digest_stall: DEFAULT_DIGEST_STALL,
            frozen_after: crate::FROZEN_AFTER,
            record_rounds_for_tests: false,
            lag_vectors: None,
            catch_up: None,
            expected_members: None,
            self_recheck: SELF_RECHECK,
            resolver: None,
            divergence_repair: true,
            repair_max_documents: 2_000_000,
            repair_max_index_documents: 250_000,
            register_repair_cooldown: Duration::from_secs(600),
            push_notify_enabled: false,
            push_notify_debounce: crate::push_notify::DEFAULT_PUSH_NOTIFY_DEBOUNCE,
            pull_wake: None,
            on_push_notify_sent: None,
            on_push_notify_coalesced: None,
            on_push_notify_woke_pull: None,
            #[cfg(test)]
            pool_idle_ttl: None,
        }
    }
}

/// The first delay of an early retry of a tick that found no peers, doubling
/// at each try.
const EARLY_RETRY_BASE: Duration = Duration::from_millis(250);

/// How many early retries a run of peerless ticks gets: 250 ms, 500 ms, 1 s and
/// 2 s, 3.75 s in all, after which the ticker's own interval is the cadence.
const EARLY_RETRIES: u32 = 4;

/// Apply what a contact's replies carried to `members`: each block the peer sent,
/// ordered by when its frame decoded, and each echo of this member's own block
/// (ADR-213). **Taken whether or not the round then succeeded**: the frames were
/// read, and an apply at the contact's end can no longer replace a block decoded
/// later. The confirmation is the echo, never the fact that a request was sent.
pub(crate) fn apply_facts_read(members: &Members, stalls: &mut PeerStalls) {
    for read in stalls.take_facts_read() {
        members.record_peer_facts(
            read.node,
            read.facts,
            read.generation,
            read.decoded_seq,
            Instant::now(),
        );
    }
    for (node, echo) in stalls.take_echoes_read() {
        members.note_echo(node, echo.as_ref());
    }
}

/// When to retry a tick early, given how many ticks in a row found no peers
/// (ADR-202's addendum): `None` for none, for more than [`EARLY_RETRIES`], and
/// for a delay that would not be earlier than the interval itself.
///
/// A member that starts before discovery or SWIM has named a peer is not
/// marked, and serves what it holds, until its first pull; waiting the whole
/// interval for it is the window this closes. A tick with no peers makes no
/// call, so the retries cost a few local reads and nothing of any peer's, and
/// a member that is really alone is on the ordinary cadence after the fourth.
fn early_retry_delay(peerless_ticks: u32, interval: Duration) -> Option<Duration> {
    if peerless_ticks == 0 || peerless_ticks > EARLY_RETRIES {
        return None;
    }
    let delay = EARLY_RETRY_BASE * 2u32.pow(peerless_ticks - 1);
    (delay < interval).then_some(delay)
}

/// What the first pull of a contact is charged for the dial that came before it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DialCharge {
    /// The pull dialled its own connection, inside its clock.
    None,
    /// The dial succeeded, in this long (measured by the dial itself).
    Made(Duration),
    /// The dial failed; the round waited this long for it.
    Failed(Duration),
}

/// How long a pull took, for `Contact::pulled` and `fits_before`: the round, and the
/// dial's own time added to it. The round's clock starts when the dial is in hand, so
/// a dial the round waited for is not counted twice, and one that finished early is
/// not left out.
fn pull_took(round: Duration, dial: DialCharge) -> Duration {
    match dial {
        DialCharge::None => round,
        DialCharge::Made(dial) | DialCharge::Failed(dial) => round + dial,
    }
}

/// One dial a tick started: its result is the connection, ready for the round.
/// Aborts the dial when dropped, whether or not it is being awaited: a round that is
/// waiting for its dial when the loop ends takes the dial with it, which a bare
/// `JoinHandle` would not (dropping one detaches the task).
struct DialTask(tokio::task::JoinHandle<Result<Dialled, ProtocolError>>);

impl std::future::Future for DialTask {
    type Output = Result<Result<Dialled, ProtocolError>, tokio::task::JoinError>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        std::pin::Pin::new(&mut self.0).poll(cx)
    }
}

impl Drop for DialTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The dials a tick started, by peer, each taken when that peer's round begins.
#[derive(Default)]
struct DialsInFlight(BTreeMap<SocketAddr, DialTask>);

impl DialsInFlight {
    fn take(&mut self, peer: &SocketAddr) -> Option<DialTask> {
        self.0.remove(peer)
    }
}

/// Wait until `wake` has at least one pending hint, enforcing at least
/// `min_gap` since `last_wake_at` so continuous commit streams coalesce rather
/// than spinning back-to-back wake ticks.
///
/// While the local drop purger is actively removing chunks of a dropped
/// collection (`engine.is_purge_active()`), early pull wakes are paused so
/// concurrent peer writes coalesce onto the periodic `sync_interval` tick
/// instead of fragmenting replication into single-entry write commits that
/// contend with `drop_purger` for the single writer.
async fn wait_for_pull_wake(
    engine: &Engine,
    wake: Option<&crate::push_notify::PullWake>,
    last_wake_at: Option<Instant>,
    min_gap: Duration,
) {
    let Some(wake) = wake else {
        std::future::pending::<()>().await;
        return;
    };
    loop {
        if engine.is_purge_active() {
            engine.wait_until_purge_inactive().await;
        }
        wake.wait().await;
        if engine.is_purge_active() {
            continue;
        }
        if let Some(last) = last_wake_at {
            let elapsed = last.elapsed();
            if elapsed < min_gap {
                tokio::time::sleep(min_gap - elapsed).await;
                if engine.is_purge_active() {
                    continue;
                }
            }
        }
        return;
    }
}

/// The loop's next tick: at once where `now` is set, which this takes, and by the ticker otherwise.
///
/// Ready the first time it is polled with `now` set, so the turn that takes the flag is the turn that runs the tick.
async fn tick_or_now(ticker: &mut tokio::time::Interval, now: &mut bool) {
    if !std::mem::take(now) {
        ticker.tick().await;
    }
}

/// Run anti-entropy against known peers, forever.
pub async fn replicate(engine: Arc<Engine>, config: ReplicationConfig) {
    let mut discovered: BTreeSet<SocketAddr> = BTreeSet::new();
    let discovered_shared = Arc::new(parking_lot::Mutex::new(BTreeSet::new()));
    let mut health = PeerHealth::new(config.fanout, config.sync_interval);
    // What membership listed as live at the tick before, for the peers it lists again (a backoff is a guess made from failed
    // rounds, and membership is the better evidence that a peer is back).
    let mut listed_live = ListedLive::default();
    let mut discovery = ticker(config.discovery_interval);
    let mut sync = ticker(config.sync_interval);

    // The cross-member divergence check (ADR-133): which collection this
    // tick probes for a document count, and which findings have recurred
    // often enough to confirm. Owned by the loop, not the engine — like
    // `health` and `stale_peers` below, it is a fact about this process's
    // ticks, not about the data.
    let mut divergence = kimmy_storage::DivergenceTracker::new();
    // What the cut digest remembers between ticks (B3): which collections a
    // self-check verified and when, and when a finding was last logged.
    let mut digest_state = DigestState::default();
    let mut definition_state = DefinitionState::default();
    // Where each peer last stood behind this node, and for how long
    // (ADR-145): what lets the count half tell a peer that is catching up
    // from one that has stopped. Owned here for the same reason as the
    // tracker, and read and written inside the round, which is where the
    // peer's vector exists.
    let mut stalls = PeerStalls::new();
    stalls.set_catch_up(config.catch_up.clone());
    // The round report's records are kept only where a test asks for them: kimmyd always sets `on_round` (its
    // metrics), so its presence cannot be the test.
    stalls.recording = config.record_rounds_for_tests;
    stalls.set_digest_stall(config.digest_stall);
    stalls.set_frozen_after(config.frozen_after);
    stalls.set_pages_for(config.sync_interval);
    #[cfg(test)]
    stalls.watched_as(engine.node_id());
    // What the loop guard of the document repair judges time by: the time since here.
    let loop_started = Instant::now();
    digest_state.repair_planned = config.divergence_repair;
    definition_state.repair_planned = config.divergence_repair;
    // Addresses that answered the handshake with this node's own id (ADR-202),
    // and when: left out of the peers, and never a failed round, until
    // `config.self_recheck` has passed, when they are dialled once more, quietly
    // (the address may name another node by then). Bounded by the addresses
    // discovery and membership offer.
    let mut self_addresses: BTreeMap<SocketAddr, Instant> = BTreeMap::new();
    // The peers a yielding class is waiting on, said once per interval each.
    let mut unconfirmed_warned = crate::facts::UnconfirmedWarn::default();
    // What the lease on a peer's block is derived from (ADR-201).
    if let Some(members) = &config.members {
        members.configure_lease(config.sync_interval, config.fanout);
        members.seed_static_peers(&config.seeds, config.local);
    }
    // The immediate facts exchanges membership asks for (ADR-247), run beside
    // this loop, never in it: an ask that came while a tick drained would wait
    // for the tick. Aborted when the loop ends, with every exchange in flight.
    let _exchanging = config.members.as_ref().and_then(|members| {
        let queue = members.take_exchange_queue()?;
        Some(crate::exchange::Driver::start(
            Arc::clone(&engine),
            config.secret.clone(),
            members.clone(),
            queue,
        ))
    });
    // Whether spent lives are dropped follows what the members say (ADR-321).
    let _spent_lives = config.members.as_ref().map(|members| {
        crate::spent_lives::Gate::start(&engine, members.clone(), config.expected_members)
    });
    // Best-effort outbound push-notify driver: runs beside this loop and is
    // aborted with it. Disabled when `push_notify_enabled` is false.
    let _push_notify = config.push_notify_enabled.then(|| {
        crate::push_notify::Driver::start(
            Arc::clone(&engine),
            config.secret.clone(),
            config.local,
            config.members.clone(),
            Arc::clone(&discovered_shared),
            config.push_notify_debounce,
            config.on_push_notify_sent.clone(),
            config.on_push_notify_coalesced.clone(),
        )
    });
    // A snapshot this node was part-way through when it stopped resumes where
    // it left off rather than transferring everything again (ADR-161). Never
    // fatal: the record is an optimisation, and a node that will not start
    // because it cannot read one is a worse failure than the transfer it
    // avoids.
    match engine.snapshots_to_resume() {
        Ok(recorded) => stalls.resume_snapshots(recorded),
        Err(e) => {
            warn!(error = %e, "could not read the recorded snapshot pulls; any that were in flight start again")
        }
    }
    stalls.set_register_repair_cooldown(config.register_repair_cooldown);
    // When the check last ran against anyone, so the report can say how old
    // the tracker's reading is (ADR-145). A tick in which every round fails
    // moves nothing else about the check. The report carries the instant,
    // not the age (ADR-154): the age is the reader's subtraction, so it
    // keeps rising while a tick of this loop is stuck and nothing here runs.
    let mut last_check = LastCheck::default();
    let mut last_round = LastCheck::default();

    // Peers currently flagged as stale rejoiners, so the warning fires on the
    // transition and not on every round they stay that way.
    let mut stale_peers: BTreeSet<NodeId> = BTreeSet::new();
    let retention_ms = config.tombstone_retention.as_millis() as u64;

    // Peers a tick ended `Budget` on while genuinely advancing (ADR-157's
    // addendum): read at the top of the *next* sync tick, alongside
    // `health`'s own rotation, so a contact that ran out of this tick's
    // budget while still draining is not made to wait a full interval for
    // its next pull. Cleared by that tick's own selection, not appended to,
    // so a peer that stops advancing simply falls out of it.
    let mut carry_forward: BTreeSet<SocketAddr> = BTreeSet::new();
    // Peers whose `BeyondHorizon` a tick set aside and did not get to ask again
    // before its budget ran out (ADR-224): contacted first in the next tick, where
    // a second refusal is a snapshot. The set-aside is bounded to one tick that
    // way, whatever the other contacts did.
    let mut carry_deferred: BTreeSet<SocketAddr> = BTreeSet::new();
    // Tracks how long each currently carried address has been carried since joining the
    // carried set or last being displaced by a lapsed whole-pull reservation (R-3).
    let mut carried_tracker = crate::whole_pull_gate::CarriedTracker::default();
    // The sync tick being run, for the rounds' set-aside judgement.
    let mut sync_ticks: u64 = 0;
    // Whether the tick about to run was scheduled by a reset (immediately
    // after a draining tick) rather than by the ticker's own interval. Read
    // and cleared at the top of the sync arm; set at the bottom of the
    // previous one, and carried onto `RoundReport::reset` for the tick it
    // names.
    let mut tick_is_a_reset = false;
    // When `stalls.tick_opened()` last ran (ADR-195): what a *reset* tick's
    // own open is gated on. An ordinary tick always opens, exactly as every
    // tick did before this change — its own cadence is the ticker's, not
    // this variable's, and gating it on an elapsed-time comparison too would
    // read as jitter: `tick_started` is taken a few milliseconds after the
    // ticker actually fired, so an ordinary tick's own gap from the last
    // open lands under `sync_interval` as often as over it, and a strict
    // `>=` would silently drop close to half of ordinary opens with no
    // drain and no reset anywhere in sight. A reset tick opens only once
    // `sync_interval` has actually passed since the last open, because a
    // reset chain can run far longer than one tick — ADR-157's own measured
    // case was some seventy minutes of a single peer draining — and opening
    // every one of those minutes' worth of reset ticks as a fresh contact
    // for every OTHER peer's rotation slot they carried along with them
    // would freeze `REPAIR_COOLDOWN_ROUNDS` (ADR-148) and the not-moved-
    // sighting throttle behind `FROZEN_CONTACTS` (ADR-145) for the whole
    // chain, not just slow their advance the way `>=` jitter does — both
    // are wall-clock by their own reasoning (sixty rounds is five minutes
    // at the default interval, three sightings is fifteen seconds at it),
    // and neither should be able to reach its threshold in far less
    // wall-clock time than that, whichever direction the timing tips.
    let mut last_opened: Option<Instant> = None;
    // Ticks in a row that found no peers, and whether the tick about to run was
    // scheduled early because the last one did (see `early_retry_delay`).
    let mut peerless_ticks: u32 = 0;
    let mut tick_is_early_retry = false;
    // Push-notify wake scheduling: tracks when the next periodic anti-entropy
    // tick is due so wake ticks never starve or postpone the periodic timer,
    // which peers were woken, and the last wake instant for rate-limiting.
    let mut next_periodic_tick = Instant::now() + config.sync_interval;
    let mut tick_is_a_wake = false;
    let mut woken_peers: BTreeSet<SocketAddr> = BTreeSet::new();
    let mut last_wake_at: Option<Instant> = None;
    let mut discoveries: u64 = 0;
    // The seeds are resolved beside the loop, never inside it: a resolver that
    // hangs (DNS that does not answer) holds a task for its own timeout (at
    // the bound its resolver configuration gives it, 15 s at least, for `dns:` and `k8s:`), and awaited in the
    // loop's own arm it held every sync tick with it. One at a
    // time, so a hung one is not stacked on by the next; the peers last resolved
    // are kept until a resolution completes. A resolution is a task the loop owns:
    // it is waited for in its own arm, and aborted when the loop ends, which lets
    // go of what it holds with it.
    struct Resolving(tokio::time::Instant, tokio::task::JoinHandle<BTreeSet<SocketAddr>>);
    impl Drop for Resolving {
        fn drop(&mut self) {
            self.1.abort();
        }
    }
    let mut resolving: Option<Resolving> = None;
    // The dials of seeds that membership does not list, of the last discovery: owned by the loop,
    // so that they end with it.
    let mut unlisted_dials = tokio::task::JoinSet::new();
    // Persistent outbound pull stream pool owned exclusively by this replication
    // loop (never shared with `push_notify`).
    #[cfg(test)]
    let mut pull_pool = match config.pool_idle_ttl {
        Some(ttl) => crate::pool::PeerStreamPool::with_idle_ttl(ttl),
        None => crate::pool::PeerStreamPool::new(),
    };
    #[cfg(not(test))]
    let mut pull_pool = crate::pool::PeerStreamPool::new();
    // Set by a wake: the next turn is a tick, whatever the ticker says.
    let mut pull_now = false;

    loop {
        let pool_reap_sleep = async {
            match pull_pool.next_expiry() {
                Some(until) => tokio::time::sleep_until(until).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            () = pool_reap_sleep => {
                let expired = pull_pool.take_expired();
                crate::pool::close_pooled_streams(expired).await;
            }
            _ = discovery.tick() => {
                match resolving.as_ref().map(|r| r.0) {
                    // In flight: waited for, never stacked on, and said when it has
                    // been going on for a discovery interval or longer (not at the
                    // early retries' own ticks, which come while it is new).
                    Some(since) => {
                        if let Some(resolving_secs) =
                            slow_resolution(since, config.discovery_interval)
                        {
                            warn!(
                                resolving_secs,
                                "resolving the seeds is taking longer than a discovery \
                                 interval; the peers last resolved are kept and no second \
                                 resolution is started"
                            );
                        }
                    }
                    None => {
                        let resolver = config.resolver.clone();
                        let seeds = config.seeds.clone();
                        let local = config.local;
                        let announce = config.announce.clone();
                        // UNSUPERVISED: one resolution at a time, whose end is the
                        // loop's next message; a resolver that panics ends its task
                        // without an answer, which the loop sees as an error and
                        // clears (it costs one resolution, not discovery), and the
                        // guard aborts the task if the loop itself ends first.
                        let task = tokio::spawn(async move {
                            let found = match resolver {
                                Some(resolver) => resolver().await,
                                None => resolve(&seeds, local).await,
                            };
                            // Offer every resolved address to membership, from here
                            // and not from the loop's join arm below: a sync tick
                            // stuck on frozen peers holds that arm for as long as
                            // its dials time out, and the offers are what lets a
                            // member find a cluster whatever the tick is doing.
                            // Announcing to one membership already knows is
                            // harmless (foca ignores it), and doing it every
                            // interval is what lets a node that started alone join
                            // the cluster whenever it appears.
                            if let Some(announce) = &announce {
                                for peer in &found {
                                    let _ = announce.try_send(*peer);
                                }
                            }
                            found
                        });
                        resolving = Some(Resolving(tokio::time::Instant::now(), task));
                    }
                }
            }
            joined = async { (&mut resolving.as_mut().unwrap().1).await }, if resolving.is_some() => {
                resolving = None;
                let found = match joined {
                    Ok(found) => found,
                    Err(e) => {
                        warn!(error = %e, "resolving the seeds ended without an answer");
                        continue;
                    }
                };
                let fresh = found != discovered;
                discovered = found;
                *discovered_shared.lock() = discovered.clone();
                if let Some(members) = &config.members {
                    let self_set: BTreeSet<SocketAddr> = self_addresses
                        .keys()
                        .copied()
                        .chain(std::iter::once(config.local))
                        .collect();
                    members.record_discovered_peers(discovered.iter().copied(), &self_set);
                }
                discoveries += 1;
                debug!(count = discovered.len(), "resolved peers");
                // A round goes to the members that membership lists, whenever it lists any, so a
                // seed it does not list is dialled here, once for each discovery (ADR-274): a
                // restore that its guard holds has joined no membership, and one whose seeds name
                // nobody is answered only by whoever dials it. Seeds alone, as discovery resolves
                // them, and never an address that an answer named.
                if let Some(members) = &config.members
                    && !members.is_empty()
                {
                    // One batch at a time: any dial of the last still out is ended, and what has
                    // ended is taken out of the set.
                    unlisted_dials.abort_all();
                    while unlisted_dials.try_join_next().is_some() {}
                    let listed = members.snapshot();
                    let unlisted = discovered.iter().copied().filter(|seed| {
                        !listed.contains(seed)
                            && *seed != config.local
                            && !self_addresses.contains_key(seed)
                    });
                    for seed in unlisted {
                        // UNSUPERVISED: one bounded dial, whose panic ends that dial only; the set
                        // aborts it with the loop.
                        unlisted_dials.spawn(dial_unlisted(
                            Arc::clone(&engine),
                            seed,
                            config.secret.clone(),
                            members.clone(),
                        ));
                    }
                }
                // The last tick found nobody, and this answer names someone it had
                // not: it gets its early tick now rather than at the next one of the
                // ticker's own. An answer that changes nothing (a lone member whose
                // seed resolves to its own address, again and again) earns none.
                if fresh && peerless_ticks > 0 && !discovered.is_empty() {
                    sync.reset_immediately();
                    tick_is_early_retry = true;
                }
            }
            () = wait_for_pull_wake(
                &engine,
                config.pull_wake.as_ref(),
                last_wake_at,
                config.push_notify_debounce,
            ), if config.push_notify_enabled
                && config.pull_wake.is_some()
                && !tick_is_a_wake
                && !tick_is_a_reset =>
            {
                if !engine.is_purge_active()
                    && let Some(wake) = &config.pull_wake
                {
                    let hints = wake.drain();
                    if !hints.is_empty() {
                        let ahead = crate::push_notify::filter_ahead_of_witnessed(&engine, &hints);
                        if !ahead.is_empty() {
                            let now = Instant::now();
                            self_addresses.retain(|_, at| at.elapsed() < config.self_recheck);
                            let ready_targets: BTreeSet<SocketAddr> = match &config.members {
                                Some(members) if !members.is_empty() => members
                                    .entries()
                                    .into_iter()
                                    .filter(|(addr, node)| {
                                        ahead.contains_key(node)
                                            && *addr != config.local
                                            && !self_addresses.contains_key(addr)
                                            && health.ready(*addr, now)
                                    })
                                    .map(|(addr, _)| addr)
                                    .collect(),
                                _ => discovered
                                    .iter()
                                    .copied()
                                    .filter(|addr| {
                                        *addr != config.local
                                            && !self_addresses.contains_key(addr)
                                            && health.ready(*addr, now)
                                    })
                                    .collect(),
                            };
                            if !ready_targets.is_empty() {
                                if let Some(hook) = &config.on_push_notify_woke_pull {
                                    hook(1);
                                }
                                woken_peers.extend(ready_targets);
                                tick_is_a_wake = true;
                                last_wake_at = Some(now);
                                // The next turn of this loop runs the pull, without the timer: a timer
                                // made due now still fires at its next millisecond, or the one after,
                                // and a write waits for it on every member that pulls it.
                                sync.reset();
                                pull_now = true;
                            }
                        }
                    }
                }
            }
            () = tick_or_now(&mut sync, &mut pull_now) => {
                // The catching-up wait counts from the first of these (ADR-202).
                if let Some(catch_up) = &config.catch_up {
                    catch_up.configure(config.fanout, config.tombstone_retention);
                    catch_up.first_tick(Instant::now());
                }
                // Whether the *previous* tick scheduled this one by a reset
                // (a `Budget`-ended, advancing contact) rather than this one
                // firing from the ticker's own interval. Consumed here, once,
                // however this tick itself ends.
                let this_tick_is_a_reset = std::mem::take(&mut tick_is_a_reset);
                let this_tick_is_an_early_retry = std::mem::take(&mut tick_is_early_retry);
                let raw_wake = std::mem::take(&mut tick_is_a_wake);
                let raw_woken_peers = std::mem::take(&mut woken_peers);
                if this_tick_is_a_reset {
                    debug!(
                        "reset tick starting, continuing a draining contact rather than \
                         waiting out the rest of the interval"
                    );
                }
                // When this tick began, so the tick that overran the
                // interval is named once it ends (ADR-154). The loop cannot
                // say anything *while* a tick is stuck — the stuck tick is
                // this arm, and a tick that starts while the previous one
                // has not finished does not exist in a `select!` loop, whose
                // arms run to completion — so the live signal for a stuck
                // tick is the age series computed on read, and this is the
                // line that says afterwards how long it was and that it was
                // this loop.
                let tick_started = Instant::now();
                let (this_tick_is_a_wake, this_woken_peers) =
                    if !raw_wake || tick_started >= next_periodic_tick {
                        next_periodic_tick = tick_started + config.sync_interval;
                        (false, BTreeSet::new())
                    } else {
                        (true, raw_woken_peers)
                    };
                // The marks made so far, ahead of this tick's first contact: a rule is
                // not applied over one made later (ADR-202).
                let marks_before = config.catch_up.as_ref().map(|catch_up| catch_up.marks_seen());
                sync_ticks += 1;
                stalls.begin_tick(sync_ticks);
                // This member's own block goes on every request of the tick
                // (ADR-201): the loop reads it once, from the cache, and a
                // peer that answers has read it.
                let sent_facts = config.members.as_ref().and_then(Members::local_facts);
                stalls.set_local_facts(
                    sent_facts.as_ref().map(|(facts, _)| facts.clone()),
                    sent_facts.as_ref().map(|(_, generation)| *generation),
                );
                stalls.set_members(config.members.clone());
                // A subset, not everyone: anti-entropy is transitive, so a
                // write reaches the cluster through intermediate peers without
                // every node contacting every other one every interval.
                // Membership when it knows anyone, discovery otherwise. A node
                // that has just started has resolved seeds but not yet gossiped
                // with them, so discovery is what gets the first round out.
                let mut peers = match &config.members {
                    Some(members) if !members.is_empty() => {
                        let mut live = members.snapshot();
                        live.remove(&config.local);
                        live
                    }
                    _ => discovered.clone(),
                };
                // An address that answered as this node itself is not a peer
                // (ADR-202): not dialled again, and never a failed round.
                self_addresses.retain(|_, at| at.elapsed() < config.self_recheck);
                peers.retain(|peer| !self_addresses.contains_key(peer));
                // Reap expired pooled pull streams and any streams for peers
                // no longer in `peers` before selecting and dialling contacts.
                let mut stale_streams = pull_pool.take_expired();
                stale_streams.extend(pull_pool.retain_live(&peers));
                crate::pool::close_pooled_streams(stale_streams).await;
                // A peer membership lists as live that it did not list at the tick before is ready at once and backs off from the
                // base again, however long this node's own failed rounds had put it off. Only a listing counts: the discovery
                // fallback, used while membership is empty, lists no one.
                let listed = match &config.members {
                    Some(members) if !members.is_empty() => peers.clone(),
                    _ => BTreeSet::new(),
                };
                for peer in listed_live.newly_listed(&listed) {
                    health.came_up(peer, Instant::now());
                }
                // A peer membership no longer lists as live, one SWIM marked
                // down included, counts no more towards the lag gauge.
                if let Some(lag) = &config.lag_vectors {
                    lag.retain(&peers);
                }

                // The round's worst lag across the peers actually reached.
                // `None` when nothing answered, and then nothing is reported:
                // an unreachable cluster has unknown lag, not zero lag.
                let mut round_lag: Option<u64> = None;
                let mut report = RoundReport::default();

                // This tick's turn in the divergence check's rotation
                // (ADR-133): a fresh, cheap read of what this node holds —
                // metadata only — and this node's own count of whichever
                // collection is up next, computed once and reused against
                // every peer this tick rather than once per peer.
                //
                // A failure to read it must not reach `advance_probe` at
                // all, empty set or otherwise: `advance_probe` sweeps its
                // count-side state against whatever it is handed, on the
                // reasoning that a collection absent from that set is
                // *provably* gone (ADR-133, defect 6) — true of a fresh
                // read, and false of a transient error standing in for one.
                // Passing an empty set on error used to be harmless, before
                // that sweep existed; now it would read a storage hiccup as
                // "this node holds nothing" and silently discard every live
                // count finding, the exact silence this check exists to
                // rule out. `advance_probe_on` is where that decision lives,
                // pulled out on its own so it is a function with a test
                // rather than a branch inside this loop.
                // The loop guard's clock and its unjudged deadlines do not wait on the
                // listing: a storage hiccup there must not hold a repair in `awaiting`
                // past its deadline.
                stalls.set_repair_time(tick_started.saturating_duration_since(loop_started));
                for (key, verdict) in stalls.expire_repairs() {
                    log_repair_verdict(key.peer, key.collection, verdict);
                }
                let mine_collections = engine.all_collection_ids();
                if let Ok(held) = &mine_collections {
                    digest_state.prune(held);
                    definition_state.begin_tick();
                    let members = config.members.as_ref().map(|members| members.node_ids());
                    definition_state.prune(held, members.as_ref());
                    stalls.retain_definition_detail(members.as_ref(), held);
                    // The loop guard of the document repair: its clock and rotation
                    // (one collection per contact, so a rotation is one tick per held
                    // collection), the repairs whose deadline passed unjudged, and
                    // everything about a collection or member that is gone (R7).
                    stalls.set_repair_clock(
                        tick_started.saturating_duration_since(loop_started),
                        config.sync_interval * u32::try_from(held.len().max(1)).unwrap_or(u32::MAX),
                    );
                    let known = stalls.retain_ledger(held, members.as_ref());
                    retain_tracker_members(&mut divergence, known.as_ref(), config.divergence_repair);
                }
                if let Err(e) = &mine_collections {
                    warn!(error = %e, "divergence check: could not list this node's own \
                          collections; skipping this tick's probe rotation");
                }
                // A snapshot pull recorded with a member the live list has lacked for the grace is forgotten, with its staged carry: the
                // retention pass keeps every options row while a pull is recorded, so a pull of a member that has gone must not stay
                // (ADR-272). Nothing is judged without a member list.
                let live_members = config.members.as_ref().map(|members| members.node_ids());
                tick_third_door_g_for_config(&mut stalls, &config, Instant::now());
                forget_pulls_of_unlisted_peers(&engine, &mut stalls, live_members.as_ref());
                match &config.catch_up {
                    Some(catch_up) => {
                        if let Some(owing) = catch_up.replay_owing_peers() {
                            crate::register_repair::forget_dead_whole_cursors(
                                &engine,
                                &mut stalls,
                                Some(&owing),
                                true,
                            );
                        }
                    }
                    None => {
                        crate::register_repair::forget_dead_whole_cursors(
                            &engine,
                            &mut stalls,
                            None,
                            true,
                        );
                    }
                }
                if let Err(error) =
                    stalls.plan_pending_register_repairs(&engine, live_members.as_ref())
                {
                    warn!(%error, "could not refresh pending register repair plans");
                }
                divergence.name_probe(stalls.probe_of_a_replay());
                let probe = advance_probe_on(&mut divergence, mine_collections).map(|id| {
                    // This node's count and the vector it is judged against,
                    // from one snapshot so the vector cannot name an entry the
                    // count missed (ADR-168). A read of the kept count since
                    // ADR-174, not a walk; still off the worker, as every
                    // storage read from the loop is (ADR-153).
                    match kimmy_storage::blocking(|| engine.count_probe_reading(id)) {
                        Ok((vector, mine_count)) => {
                            DivergenceProbe { id, mine_count, mine_at: Some(vector) }
                        }
                        Err(e) => {
                            warn!(error = %e, collection = %id, "divergence check: could not \
                                  read this node's side of the count probe; comparing existence \
                                  only this tick");
                            DivergenceProbe { id, mine_count: None, mine_at: None }
                        }
                    }
                });
                // The tick's wall-clock budget for draining (ADR-157). A
                // peer whose pull the batch cap truncated is pulled from
                // again inside this tick rather than left for the next one,
                // so a member behind by more than one batch is not held to
                // one batch per interval — 1,024 entries every five seconds
                // whatever the wire or the writer could do. The budget is
                // the interval itself, and it is spent against a margin —
                // see `Contact::fits_before` — so a tick that drains stops
                // short of the period it owns rather than one pull past it,
                // and ADR-154's overrun warning goes on meaning a tick that
                // was stuck rather than a tick that was busy.
                let deadline = tick_started + config.sync_interval;
                // What the repair cooldown (ADR-148) and the not-moved
                // sighting throttle behind `FROZEN_CONTACTS` (ADR-145) both
                // count against: every ordinary tick, exactly as before this
                // change, plus a reset tick only once an interval has
                // actually passed since the last open (ADR-195). An
                // ordinary tick's own gap from the last open is not reliably
                // `>= sync_interval` by a strict comparison -- `tick_started`
                // is read a few milliseconds after the ticker actually fired,
                // so an ordinary cadence lands a hair under the interval as
                // often as over it, and gating every tick on that comparison
                // would silently drop close to half of ordinary opens to
                // timer jitter, with no drain and no reset in sight.
                if !(this_tick_is_a_reset || this_tick_is_an_early_retry || this_tick_is_a_wake)
                    || last_opened
                        .is_none_or(|last| tick_started.saturating_duration_since(last) >= config.sync_interval)
                {
                    stalls.tick_opened();
                    last_opened = Some(tick_started);
                    report.opened = true;
                }
                // Carried peers first, filtered against this tick's live
                // `peers` (ADR-195): a peer SWIM has since marked
                // down, or membership has otherwise dropped, must not be
                // dialled from stale state, and must not reappear in
                // `LagVectors` after `lag.retain(&peers)` above already
                // dropped it this tick. They take fanout's slots first, so
                // a cluster with more draining peers than `fanout` still
                // contacts at most `fanout` this tick; `select_excluding`
                // fills only what is left.
                // R-1: release an active planned whole-database pull whose elapsed time
                // since last movement (less apply, purger, and near-clock exclusions)
                // exceeds `catch_up_wait_secs` with an attempt since that movement.
                let r1_wait = config
                    .catch_up
                    .as_ref()
                    .map_or(Duration::from_secs(120), |catch_up| catch_up.wait());
                let _ = stalls.check_r1_release(r1_wait);
                // Keep draining and set-aside carried sets separate until after R-3's
                // displacement check so a displaced victim is restored at the layer
                // that survives the tick (`resume_next_tick` vs `carry_deferred`).
                let draining_carried: BTreeSet<SocketAddr> =
                    carry_forward.iter().copied().filter(|peer| peers.contains(peer)).collect();
                carry_forward.clear();
                let deferred_carried: BTreeSet<SocketAddr> =
                    carry_deferred.iter().copied().filter(|peer| peers.contains(peer)).collect();
                carry_deferred.clear();
                #[cfg(test)]
                {
                    let carried_all: BTreeSet<SocketAddr> = draining_carried
                        .iter()
                        .copied()
                        .chain(deferred_carried.iter().copied())
                        .collect();
                    crate::loop_seam::note(
                        engine.node_id(),
                        crate::loop_seam::Seen::Tick { carried: carried_all },
                    );
                }
                // And, where this member holds a whole-database pull, one contact for the
                // pull whose turn it is, asked last. "Held" is the judge's own test with
                // the judge's own set: the member list, or without one the peers reached
                // within the wait.
                let held_by = match &config.members {
                    Some(members) => Some(members.node_ids()),
                    None => config
                        .catch_up
                        .as_ref()
                        .map(|catch_up| catch_up.reached_within(Instant::now())),
                };
                let listed_at =
                    config.members.as_ref().map(Members::entries).unwrap_or_default();
                let wake_targets =
                    (this_tick_is_a_wake && !this_woken_peers.is_empty()).then_some(&this_woken_peers);
                let reserved = choose_contacts_with_reservation_and_wake(
                    &peers,
                    &draining_carried,
                    &deferred_carried,
                    &mut carried_tracker,
                    &mut stalls,
                    held_by.as_ref(),
                    &listed_at,
                    &mut health,
                    config.fanout,
                    config.sync_interval,
                    Instant::now(),
                    wake_targets,
                );
                let contacts = reserved.contacts;
                let displacement = reserved.displacement;
                for node in &contacts.missed {
                    stalls.turn_missed(*node);
                }
                let mut pull_contact = contacts.pull;
                #[cfg(test)]
                let pull_added = contacts.added;
                let chosen = contacts.queue;
                // Chosen once: `select`/`select_excluding` advances its own
                // rotation, so asking it again mid-tick would move on to
                // other peers rather than hand back the ones this tick is
                // draining. A peer still truncated goes to the back of the
                // queue, so the tick round-robins its peers rather than
                // draining one to exhaustion: a member behind on two origins
                // advances on both, and one deep backlog does not spend the
                // whole budget.
                // Every peer this tick has contacted or queued, so a peer added when a
                // snapshot is set aside is one that was not already going to be asked.
                // The held pull's peer and any displaced carried peer are among them so
                // `extras` cannot re-add a displaced peer in the tick that displaced it.
                let mut tried: BTreeSet<SocketAddr> =
                    chosen.iter().copied().chain(pull_contact).collect();
                if let Some(choice) = displacement
                    && let Some(victim) = choice.displaced_victim
                {
                    tried.insert(victim);
                }
                // Every chosen peer is dialled now, together, and its round runs
                // when its turn comes. The dials were one after the other with the
                // rounds, so each peer that did not answer cost its whole dial
                // timeout (5 s) in front of every peer behind it, and three of them
                // held the tick, discovery's join and the round's report for
                // fifteen. Now the tick waits for the longest, once. The rounds
                // stay in order and one at a time: they share `stalls` and queue
                // for the single writer, and it is the dial that waits on a peer.
                // Aborted with the tick, so a dial still running when it ends does
                // not outlive it.
                let mut draining: VecDeque<Contact> =
                    chosen.into_iter().map(Contact::new).collect();
                let mut dialling = DialsInFlight::default();
                for contact in &draining {
                    // Peers with a fresh pooled stream reuse it directly without
                    // spending a fresh TCP + TLS + HMAC handshake.
                    if pull_pool.contains_fresh(&contact.peer) {
                        continue;
                    }
                    // Its own span, not the contact's: the contact's `cluster.sync` span
                    // opens at its first pull (the doc on `Contact::span`), and one made
                    // here would count the time this peer waited behind the others.
                    let dial = dial_for_round(
                        Arc::clone(&engine),
                        contact.peer,
                        config.secret.clone(),
                        config.members.clone(),
                    )
                    .instrument(tracing::info_span!(
                        "cluster.dial",
                        otel.kind = "client",
                        peer = %contact.peer
                    ));
                    // UNSUPERVISED: one dial, whose end is the result its round awaits; a
                    // panic in it is that round's failure, and the guard aborts it with the tick.
                    let task = DialTask(tokio::spawn(dial));
                    dialling.0.insert(contact.peer, task);
                }
                // Contacts whose `BeyondHorizon` was set aside (ADR-224), asked again
                // when everything else in the tick has finished, a truncated contact
                // still draining included.
                let mut set_aside: Vec<Contact> = Vec::new();
                // A row may have a set-aside asked again whatever is left of the tick (`loop_seam`).
                #[cfg(test)]
                let set_aside_again = crate::loop_seam::set_aside_again(engine.node_id());
                #[cfg(not(test))]
                let set_aside_again = false;
                // The peers this tick reached by a *successful* round, with what
                // their vectors and blocks showed: what the catching-up marker is
                // judged on (ADR-202).
                let mut tick_reached: Vec<crate::catchup::Reached> = Vec::new();
                // The contact whose pulls this tick summed to the most wall
                // time, named in the tick-overrun warning below: the peer
                // the tick's own length is most attributable to.
                let mut slowest_contact: Option<(SocketAddr, Duration)> = None;
                // Peers this tick ends `Budget` on while genuinely advancing
                // (ADR-195): carried into `carry_forward` for the
                // next tick, which a reset then schedules immediately rather
                // than after a full interval.
                let mut resume_next_tick: BTreeSet<SocketAddr> = BTreeSet::new();
                if let Some(choice) = displacement {
                    restore_displaced_victim(
                        choice,
                        &mut resume_next_tick,
                        &mut carry_deferred,
                        &mut stalls,
                        &listed_at,
                    );
                }
                loop {
                    let mut contact = match draining.pop_front() {
                        Some(contact) => contact,
                        None => match set_aside.pop() {
                            // Asked again only with time left in the tick; one that
                            // would run past it waits for the next, where it is
                            // contacted first and a second refusal is a snapshot.
                            Some(contact) if set_aside_again || Instant::now() < deadline => {
                                contact
                            }
                            Some(contact) => {
                                for contact in std::iter::once(contact).chain(set_aside.drain(..)) {
                                    carry_deferred.insert(contact.peer);
                                    // One that did a window of a repair is a contact of
                                    // this tick, without a check.
                                    if contact.pulls > 0 {
                                        report.divergence_skips += 1;
                                        contact.finish();
                                    }
                                }
                                // On to the held pull's contact, which nothing else of
                                // this tick stands in for.
                                continue;
                            }
                            // Last, the held pull's contact: dialled now, with no
                            // question of the time left.
                            None => match pull_contact.take() {
                                Some(peer) => Contact {
                                    pull: true,
                                    #[cfg(test)]
                                    added: pull_added,
                                    ..Contact::new(peer)
                                },
                                None => break,
                            },
                        },
                    };
                    let peer = contact.peer;
                    // May this contact's `BeyondHorizon` be set aside? Only if someone
                    // else can serve this member first: another contact waits in the
                    // tick, or a live peer that is not backing off can be added. With
                    // nobody, the snapshot is taken at once, as in a cluster of two.
                    // Never for the held pull's contact: set aside, its refusal would
                    // count nothing against the pull and take a slot of the next tick.
                    let can_defer = !contact.pull
                        && (!draining.is_empty()
                            || !health.extras(&peers, &tried, Instant::now(), 1).is_empty());
                    stalls.allow_horizon_deferral(can_defer);
                    // Sequential rather than concurrent: a round is cheap when
                    // converged, and syncing with every peer at once would make
                    // a large cluster stampede one node that fell behind.
                    let span = contact.span();
                    // The first pull of a contact goes over the connection dialled
                    // at the top of the tick; a further pull of a drain, and a peer
                    // asked again after a set-aside, dial their own. The dial was
                    // made beside the loop, so the round's clock starts when it is in
                    // hand, and what the pull is charged for the dial is the dial's
                    // own time (`pull_took`), whether it finished long before this
                    // turn or was waited for here: the contact's next pull pays a
                    // dial, and `fits_before` judges it by this one.
                    let waiting_from = Instant::now();
                    let dial = match dialling.take(&peer) {
                        Some(dial) => Some(dial.await),
                        None => None,
                    };
                    let waited = waiting_from.elapsed();
                    let started = Instant::now();
                    let mut dialled_in = DialCharge::None;
                    let (pulled, returned_stream) = match dial {
                        Some(dial) => match dial {
                            Ok(Ok(dialled)) => {
                                dialled_in = DialCharge::Made(dialled.dial_took());
                                sync_once_dialled_pooled(
                                    &engine,
                                    peer,
                                    &config.secret,
                                    probe.clone(),
                                    &mut stalls,
                                    dialled,
                                    pull_pool.idle_ttl(),
                                )
                                .instrument(span)
                                .await
                            }
                            Ok(Err(e)) => {
                                dialled_in = DialCharge::Failed(waited);
                                (Err(e), None)
                            }
                            Err(e) => {
                                dialled_in = DialCharge::Failed(waited);
                                (
                                    Err(std::io::Error::other(format!("dialling {peer}: {e}"))
                                        .into()),
                                    None,
                                )
                            }
                        },
                        None => {
                            let pooled = pull_pool.take(&peer);
                            sync_once_pooled(
                                &engine,
                                peer,
                                &config.secret,
                                config.members.as_ref(),
                                probe.clone(),
                                &mut stalls,
                                pooled,
                                pull_pool.idle_ttl(),
                            )
                            .instrument(span)
                            .await
                        }
                    };
                    if let Some(mut stream) = returned_stream {
                        if peers.contains(&peer) && !self_addresses.contains_key(&peer) {
                            if let Some(mut evicted) = pull_pool.put(peer, stream) {
                                crate::transport::close(&mut evicted.stream).await;
                            }
                        } else {
                            crate::transport::close(&mut stream.stream).await;
                        }
                    }
                    let took = pull_took(started.elapsed(), dialled_in);
                    // Taken whether the round succeeded or not: a window
                    // applied before a failure later in the round is work
                    // done, and the pull series must not lose it in exactly
                    // the conditions they exist to diagnose (ADR-175).
                    // Every vector a round read, whatever became of the
                    // round after (ADR-175's addendum).
                    for (peer, theirs) in stalls.take_vectors_read() {
                        if let Some(lag) = &config.lag_vectors {
                            lag.record(peer, theirs);
                        }
                    }
                    if let Some(members) = &config.members {
                        for peer in stalls.take_facts_undecodable() {
                            members.note_undecodable(peer, Instant::now());
                        }
                    }
                    // What the peer said about itself, and what it holds of ours.
                    if let Some(members) = &config.members {
                        apply_facts_read(members, &mut stalls);
                    }
                    if let Some(members) = &config.members {
                        for (class, peer) in unconfirmed_warned.sweep(members, Instant::now()) {
                            warn!(
                                class = class.label(),
                                %peer,
                                "a peer has not echoed this member's block, which says it \
                                 yields the class; this member keeps owning the class \
                                 until every live peer has echoed it"
                            );
                        }
                        // A live peer heard from not at all keeps this member
                        // owning that peer's webhook and embedding share too.
                        for peer in members.unheard_beyond_lease(Instant::now()) {
                            members.note_unheard(peer, Instant::now());
                        }
                    }
                    while let Some(pull) = stalls.take_pull() {
                        report.pulls.pulled(&pull);
                    }
                    // Likewise what those applies refused, declined and
                    // skipped: counted as they committed, not only when the
                    // round went on to succeed (ADR-177).
                    let applied = stalls.take_applied();
                    report.ddl_applied += applied.ddl_applied;
                    report.ddl_held += applied.ddl_held;
                    report.ddl_refused += applied.ddl_refused;
                    report.ddl_declined += applied.ddl_declined;
                    report.entries_skipped_unknown_collection += applied.unknown_collection;
                    report.entries_skipped_beyond_advertised += applied.deferred;
                    report.entries_skipped_purge_pending += applied.purge_pending;
                    report.entries_skipped_clock_refused += applied.clock_refused;
                    tick_reached.extend(stalls.take_reached_after(&pulled));
                    #[cfg(test)]
                    crate::loop_seam::note(
                        engine.node_id(),
                        crate::loop_seam::Seen::Round(crate::loop_seam::Round {
                            peer,
                            of: match (contact.pull, contact.added) {
                                (false, _) => crate::loop_seam::Of::Ordinary,
                                (true, false) => crate::loop_seam::Of::PullPicked,
                                (true, true) => crate::loop_seam::Of::PullAdded,
                            },
                            began: started,
                            at: Instant::now(),
                            ended: match &pulled {
                                Ok(o) if o.horizon_deferred || o.pull_set_aside => {
                                    crate::loop_seam::Ended::SetAside
                                }
                                Ok(o) => {
                                    crate::loop_seam::Ended::Answered {
                                        truncated: o.truncated,
                                        advanced: o.advanced,
                                    }
                                }
                                Err(_) => crate::loop_seam::Ended::Failed,
                            },
                            asked_a_page: stalls.asked_a_page(),
                        }),
                    );
                    // Every end of a contact, a refused dial among them, ahead of the
                    // arms below (ADR-202).
                    stalls.round_ended(peer, config.members.as_ref(), &pulled);
                    match pulled {
                        Ok(outcome) if outcome.horizon_deferred || outcome.pull_set_aside => {
                            // The peer answered, so it is up. Nothing else of a pull's
                            // accounting applies: no pull, no check, no lag, no
                            // position. Asked again after the tick's other contacts,
                            // and they are added if there are none left. But where a
                            // count repair is under way its window came all the same
                            // (ADR-324), and is counted as any.
                            health.succeeded(peer);
                            if outcome.pull_set_aside {
                                contact.pulled(&outcome, took);
                                report.repair_rounds += usize::from(outcome.count_repair);
                            }
                            if draining.is_empty() {
                                for extra in health.extras(&peers, &tried, Instant::now(), 2) {
                                    tried.insert(extra);
                                    draining.push_back(Contact::new(extra));
                                }
                            }
                            set_aside.push(contact);
                        }
                        Ok(mut outcome) => {
                            contact.pulled(&outcome, took);
                            health.succeeded(peer);
                            report.repair_rounds += usize::from(outcome.count_repair);
                            // More of the peer's oplog behind the cap, and
                            // budget left to go and get it: this contact is
                            // not over, so nothing below runs for it yet.
                            // Everything below is decided by the tick's
                            // *last* pull from the peer — the lag it left,
                            // where the peer stands, and above all the
                            // divergence accounting, which stays exactly one
                            // check or one skip per peer per tick (ADR-133,
                            // ADR-135, ADR-145). A truncated pull has no
                            // check to fold in and would otherwise be
                            // counted as a skip on a tick that goes on to
                            // check.
                            let fits = outcome.truncated && contact.fits_before(deadline);
                            // A row may fix a draining contact's pulls in the tick (`loop_seam`); never the held
                            // pull's.
                            #[cfg(test)]
                            let fits = match crate::loop_seam::drain_pulls(engine.node_id()) {
                                Some(most) if !contact.pull => {
                                    outcome.truncated && contact.pulls < most
                                }
                                _ => fits,
                            };
                            let ended = match after_pull(outcome.truncated, fits, contact.pulls) {
                                AfterPull::Again => {
                                    // The held pull's contact is taken with nothing else
                                    // left, and adds nothing: queued again it is alone, so
                                    // no other contact counts it as one to ask first.
                                    debug_assert!(
                                        !contact.pull
                                            || (draining.is_empty() && set_aside.is_empty()),
                                        "the held pull's contact is not alone"
                                    );
                                    // A round beside a replay makes its check with the first pull
                                    // of the tick, and the replay's windows follow it (ADR-324).
                                    contact.keep_check(&mut outcome);
                                    draining.push_back(contact);
                                    continue;
                                }
                                AfterPull::End(ended) => ended,
                            };
                            std::mem::take(&mut contact.checked).put_back(&mut outcome);
                            // How the contact ended, counted once per contact
                            // on the pull that ended it (ADR-175).
                            report.pulls.ended(ended);
                            // Out of tick time but still advancing: carried
                            // into the next tick rather than left for a full
                            // interval (ADR-195). Never `Ceiling`, whether or
                            // not it was advancing: resetting one would let a
                            // peer spin another `MAX_PULLS_PER_CONTACT` pulls
                            // back to back on every reset instead of waiting
                            // for the ordinary next tick, the unbounded share
                            // of every tick ADR-157 exists to prevent,
                            // reached through `Ceiling` rather than `Budget`.
                            // The held pull's contact is never carried: it has its turn,
                            // and otherwise the rotation has it as any peer.
                            if ended == ContactEnd::Budget && outcome.advanced && !contact.pull {
                                resume_next_tick.insert(peer);
                            }
                            // A completed round, which is what re-measures the
                            // lag (ADR-187): here, on the pull that ended the
                            // contact, and never in the `Err` arm.
                            last_round.ran(Instant::now());
                            if ended == ContactEnd::Ceiling {
                                // Budget left and still truncated at the
                                // ceiling (ADR-157's addendum). The contact
                                // ends here as though the budget had run out,
                                // and the next tick resumes from wherever
                                // this one stood. A real drain deeper than the
                                // ceiling reaches it too, and says so at info;
                                // only a contact none of whose pulls moved this
                                // node's position is the shape of a peer
                                // serving windows that cannot advance, and that
                                // is the one worth a warning. Moved, not
                                // applied: a partial window drains what this
                                // node holds without applying anything, and
                                // advances all the same (ADR-194).
                                if contact.advanced > 0 {
                                    info!(
                                        peer = %peer,
                                        pulls = contact.pulls,
                                        applied = contact.applied,
                                        advanced = contact.advanced,
                                        "pull ceiling reached for this peer this tick; the next \
                                         tick resumes"
                                    );
                                } else {
                                    warn!(
                                        peer = %peer,
                                        pulls = contact.pulls,
                                        applied = contact.applied,
                                        advanced = 0,
                                        "pull ceiling reached for this peer this tick with no pull \
                                         moving this node's position; the next tick resumes"
                                    );
                                }
                            }
                            // `i64` throughout: `tracing-opentelemetry` has
                            // no `record_u64`, so an unsigned value is
                            // formatted with `Debug` and reaches a collector
                            // as a string nothing can graph.
                            contact.record("lag_ms", outcome.lag_ms as i64);
                            // The last pull's reading, not the worst of the
                            // tick's: lag is a level, and a drain that
                            // closed a backlog has left the peer where the
                            // final pull says it did.
                            round_lag = Some(round_lag.unwrap_or(0).max(outcome.lag_ms));
                            if let Some(node) = outcome.peer {
                                // Folded in only when the check actually ran
                                // against this peer this contact
                                // (`exhausted`, see `sync_once`) — a peer
                                // whose round had a backlog too deep to
                                // reach its tail must not be read as having
                                // reconciled, and `observe` treats "not
                                // called" and "called with nothing found" as
                                // the two different facts they are
                                // (ADR-133). `divergent` and `count_probe`
                                // are always set together by `sync_once`, so
                                // `divergent`'s presence alone gates both.
                                //
                                // The two counters are incremented in these
                                // same two arms rather than beside them
                                // (ADR-135), so what they report and what the
                                // tracker was told are decided by one branch
                                // and cannot drift: a "check" cannot be
                                // counted for a contact the fold below never
                                // received. `Some` — including `Some` of an
                                // empty set — is the check having run and
                                // found nothing, which is exactly what the
                                // gauge's 0 is supposed to mean; `None` is
                                // ADR-133's cap-truncation skip, which the
                                // gauge alone cannot distinguish from it. A
                                // round that *failed* reaches neither arm; it
                                // is counted in `failed` and as a skip in the
                                // `Err` arm below (ADR-145).
                                //
                                // The count half's own pair and the check's
                                // clock sit in this same arm for the same
                                // reason (ADR-145): a comparison the tracker
                                // was not handed cannot be counted, and the
                                // age cannot reset on a contact whose finding
                                // was not folded in.
                                if let Some(existence) = outcome.divergent.take() {
                                    report.divergence_checks += 1;
                                    last_check.ran(Instant::now());
                                    let count = outcome.count_probe.take();
                                    if let Some((coll, divergent)) = count {
                                        stalls.judge_hidden_physical_count_finding(
                                            node, coll, divergent,
                                        );
                                    }
                                    if count.is_some() {
                                        report.divergence_count_compared += 1;
                                    } else if outcome.count_probe_deferred {
                                        report.divergence_count_deferred += 1;
                                    }
                                    fold_check(
                                        &mut divergence,
                                        node,
                                        existence,
                                        count,
                                        outcome.count_probe_deferred,
                                        probe.as_ref(),
                                    );
                                    // The cut digest of the same contact (B3):
                                    // folded into the tracker's own set, which
                                    // no repair is planned from.
                                    if let Some(round) = outcome.digest.take() {
                                        fold_digest_round(
                                            &engine,
                                            &mut divergence,
                                            &mut digest_state,
                                            &mut stalls,
                                            node,
                                            peer,
                                            round,
                                            &mut report,
                                        );
                                    }
                                    // The definition digest of the same contact
                                    // (B3 half 2): its own fold, in its own `if`,
                                    // so that a digest round that was busy,
                                    // unanswered or failed does not take it with
                                    // it. Into the tracker's fourth set, which no
                                    // repair is planned from.
                                    if let Some(round) = outcome.definitions.take() {
                                        fold_definition_round(
                                            &engine,
                                            &mut divergence,
                                            &mut definition_state,
                                            &mut stalls,
                                            node,
                                            peer,
                                            round,
                                            &mut report,
                                        );
                                    }
                                    // Detection to repair (ADR-148): what
                                    // the check has confirmed against this
                                    // peer is asked for on the next round
                                    // with it, from below this node's
                                    // position — the collection's whole
                                    // history from its creation, or the
                                    // peer's snapshot for a collection this
                                    // node does not hold at all.
                                    let catching_up =
                                        CatchingUp::of(&config, node, outcome.peer_catching_up);
                                    plan_count_repairs(
                                        &engine,
                                        &divergence,
                                        &mut stalls,
                                        node,
                                        peer,
                                        catching_up,
                                    );
                                    // The cut digest's findings plan a document repair
                                    // (repair design section 3).
                                    let digest_confirmed = divergence.digest_confirmed_against(node);
                                    plan_digest_repairs(
                                        &engine,
                                        &config,
                                        &mut stalls,
                                        &digest_state,
                                        node,
                                        peer,
                                        &digest_confirmed,
                                        catching_up,
                                    );
                                    stalls.retain_digest(node, &digest_confirmed);
                                    // And the definition digest's: a plain index this
                                    // member lacks is built from the peer's first page.
                                    let definition_confirmed =
                                        divergence.definition_confirmed_against(node);
                                    plan_definition_repairs(
                                        &engine,
                                        &config,
                                        &mut stalls,
                                        node,
                                        peer,
                                        &definition_confirmed,
                                        catching_up,
                                    );
                                    stalls.retain_definition(node, &definition_confirmed);
                                } else {
                                    report.divergence_skips += 1;
                                }
                                let stale = retention_ms > 0 && outcome.behind_ms > retention_ms;
                                let was = stale_peers.contains(&node);
                                if stale && !was {
                                    stale_peers.insert(node);
                                    warn!(
                                        %peer,
                                        node = %node,
                                        behind_secs = outcome.behind_ms / 1_000,
                                        retention_secs = retention_ms / 1_000,
                                        "peer trails this node by more than tombstone \
                                         retention; deletes it missed may already be \
                                         collected here, so merging it can resurrect them \
                                         — a stale rejoiner should be reset, not merged"
                                    );
                                } else if !stale && was {
                                    stale_peers.remove(&node);
                                    info!(%peer, node = %node, "peer is back within tombstone retention");
                                }
                                if let Some(report) = &config.on_peer_staleness {
                                    report(node, stale.then_some(outcome.behind_ms));
                                }
                            }
                            slowest_contact = slower(slowest_contact, contact.peer, contact.total_took);
                            contact.finish();
                        }
                        // This node's own stop ended the round: a walk or an
                        // apply stopped at the signal so the store can close.
                        // Not the peer's failure, so no backoff, no failed
                        // round and nothing above debug; what the round had
                        // not applied is pulled again after the restart.
                        Err(crate::protocol::ProtocolError::Stopping(reason)) => {
                            debug!(%peer, %reason, "sync round ended: this node is shutting down");
                            // Not counted as a contact's end either: that
                            // count says how a running node's contacts end,
                            // and the last round of a process's life is none
                            // of its four ends.
                            // This pull's own time was never folded into
                            // `contact.total_took` (`pulled()` runs only on
                            // `Ok`), so it is added here.
                            slowest_contact =
                                slower(slowest_contact, contact.peer, contact.total_took + took);
                            contact.finish();
                        }
                        // The apply stopped at an entry that is not due yet (U1): the
                        // peer sent what it holds and this node's storage is fine. No
                        // backoff, no failed round: the window is pulled again on the
                        // next tick and applies once the entry is due.
                        Err(crate::protocol::ProtocolError::ClockStop(reason)) => {
                            debug!(%peer, %reason, "sync round ended at an entry that is not due yet");
                            slowest_contact =
                                slower(slowest_contact, contact.peer, contact.total_took + took);
                            contact.finish();
                        }
                        // A peer being unreachable is the normal state of a
                        // cluster, not an error worth stopping for — but it is
                        // worth backing off, so a node that is not coming back
                        // stops costing a connection every interval.
                        //
                        // A failure ends the tick's contact with this peer,
                        // however much budget is left and however truncated
                        // the pull before it was: a failed round goes
                        // through the health backoff, and retrying it inside
                        // the tick would spend the budget on a peer that has
                        // just said it cannot answer (ADR-157).
                        // The address is this node itself: a seed that names it by an
                        // address it does not bind, or a copy of its data directory
                        // on another host. Not a peer that failed, so no back-off,
                        // no failure counted and no warning per tick: the address is
                        // remembered and left out (the transport said why, once).
                        // An older epoch of its node, or this host superseded (ADR-274): the
                        // contact ended, no round ran, and nobody failed.
                        Err(crate::protocol::ProtocolError::Superseded) => {
                            debug!(%peer, "left out: a superseded host");
                            slowest_contact =
                                slower(slowest_contact, contact.peer, contact.total_took + took);
                            contact.finish();
                        }
                        // A member whose mistaken-restore guard has not passed (ADR-274): the
                        // contact ended, no round ran, and nobody failed. It is dialled again at
                        // the next tick, and handed a report each time.
                        Err(crate::protocol::ProtocolError::Undecided) => {
                            debug!(%peer, "left out: its mistaken-restore guard has not passed");
                            slowest_contact =
                                slower(slowest_contact, contact.peer, contact.total_took + took);
                            contact.finish();
                        }
                        Err(crate::protocol::ProtocolError::SelfContact) => {
                            self_addresses.insert(peer, Instant::now());
                            if let Some(mut stale) = pull_pool.evict(&peer) {
                                crate::transport::close(&mut stale.stream).await;
                            }
                            if let Some(members) = &config.members {
                                let self_set: BTreeSet<SocketAddr> = self_addresses
                                    .keys()
                                    .copied()
                                    .chain(std::iter::once(config.local))
                                    .collect();
                                members
                                    .record_discovered_peers(discovered.iter().copied(), &self_set);
                            }
                            debug!(%peer, "left out: the peer at this address is this node");
                            slowest_contact =
                                slower(slowest_contact, contact.peer, contact.total_took + took);
                            contact.finish();
                        }
                        Err(e) => {
                            let now = Instant::now();
                            // Reported on the first failure and then at a
                            // bounded cadence, not once and never again: a peer
                            // that never recovers has to stay visible, or a
                            // half-converged cluster looks like a healthy one.
                            let due = health.failed(peer, now);
                            let failures = health.failures(peer);
                            report.failed += 1;
                            // A failed round did not run the check, whatever
                            // failed and however far it got — so it is a
                            // skip too (ADR-145). Not a check: running the
                            // check on the strength of a round that did not
                            // complete would reopen ADR-133's hole. Before
                            // this a member whose every round failed read
                            // as "both counters flat", indistinguishable
                            // from a member with no peers, while its gauge
                            // served a value nothing had re-examined.
                            report.divergence_skips += 1;
                            report.pulls.ended(ContactEnd::Failed);
                            if due {
                                warn!(%peer, error = %e, failures, "sync round failed; backing off");
                            } else {
                                debug!(%peer, error = %e, failures, "sync round failed");
                            }
                            // Whatever earlier pulls of this contact merged
                            // is still merged, and still worth one line.
                            slowest_contact =
                                slower(slowest_contact, contact.peer, contact.total_took + took);
                            contact.finish();
                        }
                    }
                }
                // The catching-up marker (ADR-202): the operator's clear is read
                // live, and a set marker is judged on what this tick reached.
                if let (Some(catch_up), Some(marks_before)) = (&config.catch_up, marks_before) {
                    judge_catch_up_since(
                        catch_up,
                        &engine,
                        &stalls,
                        config.members.as_ref(),
                        &tick_reached,
                        config.expected_members,
                        marks_before,
                        Instant::now(),
                    );
                }
                // A draining peer left with time still worth having: rather
                // than wait out the rest of this interval, the next tick
                // fires at once and picks it back up first (ADR-195).
                // `MissedTickBehavior::Delay` (`ticker`, below) means this
                // reset changes only the *next* tick's timing, not any
                // tick's own deadline or any other peer's schedule.
                if !resume_next_tick.is_empty() {
                    sync.reset_immediately();
                    carry_forward = resume_next_tick;
                    tick_is_a_reset = true;
                }
                // A tick that found no peers is tried again early, with a backoff
                // and a cap (`early_retry_delay`), where it would otherwise wait
                // out the interval; one that found any ends the run. No peers
                // means no contact, so no reset was scheduled above either.
                if peers.is_empty() {
                    peerless_ticks = peerless_ticks.saturating_add(1);
                    if let Some(delay) = early_retry_delay(peerless_ticks, config.sync_interval) {
                        sync.reset_after(delay);
                        tick_is_early_retry = true;
                        // Nothing discovered either, as when the resolver failed
                        // at the start: ask it again now, so the retry has
                        // something to find, rather than a discovery interval
                        // later. One per retry, so at most four per run of
                        // peerless ticks, and never a loop against a failing
                        // resolver: the ticker's own interval is the cadence after.
                        let asks_again = discovered.is_empty();
                        if asks_again {
                            discovery.reset_immediately();
                        }
                        debug!(
                            delay_ms = delay.as_millis() as u64,
                            peerless_ticks,
                            asks_again,
                            "no peers found; retrying the sync tick early rather than waiting \
                             out the interval"
                        );
                    }
                } else {
                    peerless_ticks = 0;
                }
                // Restore the periodic anti-entropy deadline after a wake tick so
                // continuous push-notify wakes can never starve or postpone the
                // periodic full-rotation timer.
                if this_tick_is_a_wake && !tick_is_a_reset && !tick_is_early_retry {
                    let now = Instant::now();
                    if next_periodic_tick <= now {
                        sync.reset_immediately();
                    } else {
                        sync.reset_at(tokio::time::Instant::from_std(next_periodic_tick));
                    }
                }
                report.reset = this_tick_is_a_reset;
                report.early_retry = this_tick_is_an_early_retry;
                report.peers_known = peers.len();
                report.discoveries = discoveries;
                if let (Some(on_lag), Some(lag_ms)) = (&config.on_lag, round_lag) {
                    on_lag(lag_ms);
                }
                // Read every tick regardless of whether anything reports it,
                // for the same reason the line above computes `report`
                // unconditionally: the tracker's own state does not depend
                // on whether a caller wired up `on_round`, only `observe`
                // above does, and that already ran per peer contacted.
                report.divergent_collections = divergence.confirmed_count();
                report.digest_divergent_collections = divergence.digest_confirmed_count();
                report.repair.add(&stalls.take_repair_counts());
                report.digest_repair_stopped = stalls.stopped_collections();
                report.repair_enabled = config.divergence_repair;
                report.tombstone_horizon_secs = engine
                    .tombstone_horizon()
                    .ok()
                    .flatten()
                    .map_or(0, |horizon| horizon.wall_ms / 1_000);
                report.definition_divergent_collections = divergence.definition_confirmed_count();
                report.digest_drift_total = engine.digest_drift_total();
                let live_member_ids: Option<std::collections::HashSet<NodeId>> =
                    config.members.as_ref().map(|m| m.node_ids().into_iter().collect());
                report.register_holes = stalls.register_holes_gauge(&engine);
                report.register_stops =
                    stalls.register_stops_gauge(&engine, live_member_ids.as_ref());
                let (above_vec, hidden_refused) = stalls.take_register_counts();
                report.register_answer_above_vector = above_vec;
                report.count_repair_hidden_refused = hidden_refused;
                report.register_detector = stalls.take_register_detector_counts();
                // And when that reading was last re-examined (ADR-145): the
                // tracker keeps its last value through any number of ticks
                // in which no check ran, and this is what lets the reader
                // say how old it is. The instant rather than the age
                // (ADR-154), so that the reader's number goes on rising
                // through a tick of this loop that never ends.
                report.divergence_last_check = last_check.at();
                report.last_completed_round = last_round.at();
                // Reported whether or not anything was reached: the tick in
                // which every round failed is the one an operator most needs
                // to hear about, and it is the one `on_lag` says nothing for.
                if let Some(on_round) = &config.on_round {
                    report.backing_off = health.backing_off(Instant::now());
                    // Filled only where `record_rounds_for_tests` is set (`stalls.recording`); otherwise both are empty.
                    (report.digest_asks, report.repairs_planned) = stalls.take_recorded();
                    on_round(report.clone());
                }
                // A tick that took longer than the interval is the shape of
                // a loop that was stuck — behind the single writer, in the
                // round that found this — and it is logged once it is back,
                // with how long it was gone (ADR-154). Not per round: the
                // rounds run one after another inside the tick, and it is
                // the tick's length, not any one round's, that the age
                // series and the operator's threshold are written against.
                // The ticker does not catch up on missed ticks (`ticker`
                // below): one tick follows this one at once, the rest a full
                // interval apart, so a stall of any length is one line.
                let tick_took = tick_started.elapsed();
                if tick_took >= config.sync_interval {
                    // Where the tick's time went, so the line answers its own
                    // question rather than sending an operator to a sampler:
                    // this tick's pulls, serve (the peer's walk and the
                    // wire), wait (queued for this node's single writer) and
                    // apply (the commits and their fsync), summed across
                    // every contact (`report.pulls`'s histograms, reset each
                    // tick at its start). And which peer accounts for most
                    // of the tick's own length: the contact whose pulls
                    // summed to the most wall time, not the one with the
                    // single slowest pull, since a tick's length is the sum
                    // of what it spent on each peer in turn (ADR-157: the
                    // rounds run one after another inside the tick).
                    let slowest_peer = slowest_contact.map_or_else(
                        || "none".to_string(),
                        |(peer, _)| peer.to_string(),
                    );
                    let slowest_peer_ms =
                        slowest_contact.map_or(0, |(_, took)| took.as_millis() as u64);
                    warn!(
                        elapsed_secs = tick_took.as_secs(),
                        interval_secs = config.sync_interval.as_secs(),
                        peers = peers.len(),
                        serve_ms = report.pulls.serve.sum_us / 1_000,
                        wait_ms = report.pulls.wait.sum_us / 1_000,
                        apply_ms = report.pulls.apply.sum_us / 1_000,
                        slowest_peer,
                        slowest_peer_ms,
                        "a sync tick took longer than cluster.sync_interval_secs; \
                         kimmy_sync_divergent_collections was not re-examined while it ran"
                    );
                }
            }
        }
    }
}

/// What a sync tick contacts.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct TickContacts {
    /// In the order they are first asked: the carried peers, then the rotation's picks.
    pub queue: Vec<SocketAddr>,
    /// The tick's one contact of a held whole-database pull's peer, asked after everything
    /// else. It is never also in `queue`.
    pub pull: Option<SocketAddr>,
    /// Whether that contact is one the rotation did not pick: one more than the fanout gave.
    pub added: bool,
    /// The pulls whose turn came and whose peer could be given no contact.
    pub missed: Vec<NodeId>,
}

/// Choose a tick's contacts: the carried peers and the rotation's picks, and, apart from
/// them, **the contact of one held whole-database pull.**
///
/// A whole pull's round does not come back truncated, so its peer is never carried, and
/// carried peers take the fanout's slots first: with `cluster.fanout` of them the rotation
/// hands out nobody, and without a contact of its own the pull gets no round for as long
/// as they drain (ADR-202's addendum).
///
/// `turns` is walked in order. A pull whose node is among the carried peers has its
/// contact. One that can be given none (not held; no address; none of its addresses in
/// `peers` and ready) is answered in `missed`, and the turn passes on. The first of the
/// rest takes the turn; a pull behind it waits.
///
/// **The rotation is asked exactly as it would be with no pull held,** so no other peer's
/// contacts change: leaving the pull's address out of its choice changes the list its
/// cursor indexes from tick to tick, and the cursor can lock into a cycle that never
/// reaches some other peer. Where the rotation picks an address of the pull's node, that
/// pick is the pull's contact; otherwise one more is added.
///
/// `listed` is the member list's addresses and their nodes. A node's addresses are those
/// listed for it; with an empty list, the one its pull's last round reached it at. Of
/// those that can be dialled, that last one is taken, else the lowest.
pub(crate) fn choose_contacts(
    peers: &BTreeSet<SocketAddr>,
    carried: &BTreeSet<SocketAddr>,
    turns: &[PullTurn],
    listed: &[(SocketAddr, NodeId)],
    health: &mut PeerHealth,
    now: Instant,
) -> TickContacts {
    choose_contacts_with_wake(peers, carried, turns, listed, health, now, None)
}

pub(crate) fn choose_contacts_with_wake(
    peers: &BTreeSet<SocketAddr>,
    carried: &BTreeSet<SocketAddr>,
    turns: &[PullTurn],
    listed: &[(SocketAddr, NodeId)],
    health: &mut PeerHealth,
    now: Instant,
    wake_targets: Option<&BTreeSet<SocketAddr>>,
) -> TickContacts {
    // The address taken of `among`: the one the pull's last round reached its peer at, else
    // the lowest.
    let taken = |among: &[SocketAddr], last: Option<SocketAddr>| {
        last.filter(|last| among.contains(last)).or_else(|| among.iter().copied().min())
    };
    let mut missed = Vec::new();
    let mut chosen = None;
    for turn in turns {
        let addresses: Vec<SocketAddr> = if listed.is_empty() {
            turn.dialled.into_iter().collect()
        } else {
            listed.iter().filter(|(_, node)| *node == turn.node).map(|(at, _)| *at).collect()
        };
        if addresses.iter().any(|at| carried.contains(at)) {
            continue;
        }
        let usable: Vec<SocketAddr> = addresses
            .iter()
            .copied()
            .filter(|at| turn.held && peers.contains(at) && health.ready(*at, now))
            .collect();
        match taken(&usable, turn.dialled) {
            Some(otherwise) => {
                chosen = Some((addresses, otherwise, turn.dialled));
                break;
            }
            None => missed.push(turn.node),
        }
    }
    let mut picks = match wake_targets {
        Some(targets) => {
            let budget = health.fanout().saturating_sub(carried.len());
            targets
                .iter()
                .copied()
                .filter(|peer| {
                    peers.contains(peer) && !carried.contains(peer) && health.ready(*peer, now)
                })
                .take(budget)
                .collect()
        }
        None => health.select_excluding(peers, carried, now, carried.len()),
    };
    let mut added = false;
    let pull = chosen.map(|(addresses, otherwise, last)| {
        let of_its_node: Vec<SocketAddr> =
            picks.iter().copied().filter(|pick| addresses.contains(pick)).collect();
        match taken(&of_its_node, last) {
            Some(pick) => {
                picks.retain(|other| *other != pick);
                pick
            }
            None => {
                added = true;
                otherwise
            }
        }
    });
    let queue = carried.iter().copied().chain(picks).collect();
    TickContacts { queue, pull, added, missed }
}

/// Result of [`choose_contacts_with_reservation`]: the tick's chosen contacts plus any
/// carried peer displaced (or free slot taken) for a lapsed whole-pull reservation.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ReservedTickContacts {
    pub contacts: TickContacts,
    pub displacement: Option<crate::whole_pull_gate::DisplacementChoice>,
}

/// Apply R-3 reservation update and lapsed-reservation slot selection on top of
/// [`choose_contacts`].
#[allow(clippy::too_many_arguments)]
pub(crate) fn choose_contacts_with_reservation(
    peers: &BTreeSet<SocketAddr>,
    draining_carried: &BTreeSet<SocketAddr>,
    deferred_carried: &BTreeSet<SocketAddr>,
    carried_tracker: &mut crate::whole_pull_gate::CarriedTracker,
    stalls: &mut PeerStalls,
    held_by: Option<&BTreeSet<NodeId>>,
    listed: &[(SocketAddr, NodeId)],
    health: &mut PeerHealth,
    fanout: usize,
    sync_interval: Duration,
    now: Instant,
) -> ReservedTickContacts {
    choose_contacts_with_reservation_and_wake(
        peers,
        draining_carried,
        deferred_carried,
        carried_tracker,
        stalls,
        held_by,
        listed,
        health,
        fanout,
        sync_interval,
        now,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn choose_contacts_with_reservation_and_wake(
    peers: &BTreeSet<SocketAddr>,
    draining_carried: &BTreeSet<SocketAddr>,
    deferred_carried: &BTreeSet<SocketAddr>,
    carried_tracker: &mut crate::whole_pull_gate::CarriedTracker,
    stalls: &mut PeerStalls,
    held_by: Option<&BTreeSet<NodeId>>,
    listed: &[(SocketAddr, NodeId)],
    health: &mut PeerHealth,
    fanout: usize,
    sync_interval: Duration,
    now: Instant,
    wake_targets: Option<&BTreeSet<SocketAddr>>,
) -> ReservedTickContacts {
    let mut carried: BTreeSet<SocketAddr> =
        draining_carried.iter().copied().chain(deferred_carried.iter().copied()).collect();
    carried_tracker.sync_with_carried(&carried);
    let listed_nodes: BTreeSet<NodeId> = listed.iter().map(|(_, node)| *node).collect();
    stalls.whole_pull_gate_mut().update_reservation(
        now,
        &listed_nodes,
        listed,
        peers,
        health,
        sync_interval,
    );
    let displacement = stalls.whole_pull_gate_mut().choose_displacement_for_tick(
        now,
        fanout,
        draining_carried,
        deferred_carried,
        &carried,
        carried_tracker,
        listed,
        peers,
        health,
    );
    if let Some(choice) = displacement {
        if let Some(victim) = choice.displaced_victim {
            carried.remove(&victim);
        }
        carried.insert(choice.addr);
    }
    let turns = stalls.pull_turns(held_by);
    let contacts =
        choose_contacts_with_wake(peers, &carried, &turns, listed, health, now, wake_targets);
    ReservedTickContacts { contacts, displacement }
}

/// Restore a displaced carried peer at the layer that survives the tick:
/// - a draining peer goes into `resume_next_tick` (not `carry_forward` directly, which the
///   tick's end assigns over whenever any other contact ends on budget);
/// - a set-aside peer goes back into `carry_deferred` AND its `horizon_deferred` tick is
///   re-stamped to the current tick so its next refusal is a snapshot.
pub(crate) fn restore_displaced_victim(
    choice: crate::whole_pull_gate::DisplacementChoice,
    resume_next_tick: &mut BTreeSet<SocketAddr>,
    carry_deferred: &mut BTreeSet<SocketAddr>,
    stalls: &mut PeerStalls,
    listed: &[(SocketAddr, NodeId)],
) {
    let Some(victim) = choice.displaced_victim else {
        return;
    };
    if choice.victim_was_draining {
        resume_next_tick.insert(victim);
    }
    if choice.victim_was_deferred {
        carry_deferred.insert(victim);
        stalls.restamp_horizon_deferral_for_addr(victim, listed);
    }
}

/// One tick's contact with one peer: the pulls it made, what they merged,
/// and how long the slowest of them took (ADR-157).
///
/// A tick makes as many pulls from a peer as the batch cap and its budget
/// call for, and they are one conversation, not one per pull. So the span
/// and the merged line belong to the contact rather than to a pull: a drain
/// reads as one line naming twelve pulls and twelve thousand entries, where
/// a line per pull would bury the tick that made them in twelve identical
/// ones. `pulls` is the number an operator reads a drain by — a steady 1 is
/// a cluster keeping up, a number that keeps rising is one that is not.
struct Contact {
    peer: SocketAddr,
    /// This is the tick's contact of a held whole pull ([`choose_contacts`]): no refusal
    /// of its is set aside, nobody waits on it as someone else to ask first, and it is not
    /// carried into the next tick.
    pull: bool,
    /// And the rotation did not pick it.
    #[cfg(test)]
    added: bool,
    /// One span per peer per contact, not one per tick: an anti-entropy
    /// tick against three peers is three conversations with three different
    /// outcomes, and folding them into one span would lose which peer was
    /// the slow one — the only thing anybody opens this trace to find out.
    /// `applied`, `ddl` and `lag_ms` are declared empty and filled when the
    /// contact ends, so a contact whose pull failed still leaves a span with
    /// the peer on it rather than nothing at all.
    ///
    /// Built on the contact's first pull rather than when the tick queues
    /// it, because a subscriber stamps a span's start when it is *created*:
    /// building every peer's span at the top of the tick would start them
    /// all at the same instant and give a peer served last a duration
    /// inflated by however long the peers before it took, which is the one
    /// reading this span exists for.
    span: Option<tracing::Span>,
    pulls: usize,
    applied: usize,
    ddl: usize,
    /// Pulls whose window the sender's budget ended (ADR-194).
    partial: usize,
    /// Pulls that moved this node's position, applied or not: what the
    /// ceiling's warning counts (ADR-157, ADR-194).
    advanced: usize,
    /// The check an earlier of its pulls made, where the last one makes none.
    checked: crate::transport::Checked,
    /// Everything the pulls accounted for, [`kimmy_storage::SyncOutcome::total`]
    /// summed: what decides whether this contact merged anything worth a
    /// line, on the same terms as before a contact could make more than one
    /// pull.
    total: usize,
    /// The longest any of this contact's pulls took, and the estimate of
    /// what the next one would cost.
    slowest: Duration,
    /// Every one of this contact's pulls, summed: what a tick-overrun
    /// warning (ADR-154) names as the slowest peer, since that is the peer
    /// a tick's own length is most attributable to.
    total_took: Duration,
}

impl Contact {
    fn new(peer: SocketAddr) -> Self {
        Self {
            peer,
            pull: false,
            #[cfg(test)]
            added: false,
            span: None,
            pulls: 0,
            applied: 0,
            ddl: 0,
            partial: 0,
            advanced: 0,
            total: 0,
            checked: Default::default(),
            slowest: Duration::ZERO,
            total_took: Duration::ZERO,
        }
    }

    /// Keep the check a pull that others follow has made, for the contact's end.
    fn keep_check(&mut self, outcome: &mut kimmy_storage::SyncOutcome) {
        let made = crate::transport::Checked::take(outcome);
        if made.ran() {
            self.checked = made;
        }
    }

    /// The span this contact's pulls run under, created on the first of
    /// them. See the field.
    fn span(&mut self) -> tracing::Span {
        let peer = self.peer;
        self.span
            .get_or_insert_with(|| {
                tracing::info_span!(
                    "cluster.sync",
                    otel.kind = "client",
                    peer = %peer,
                    applied = tracing::field::Empty,
                    ddl = tracing::field::Empty,
                    lag_ms = tracing::field::Empty,
                )
            })
            .clone()
    }

    /// Record a field on the contact's span, if it has one — it has, by the
    /// time anything is recorded, since only a pull produces a value.
    fn record(&self, field: &str, value: i64) {
        if let Some(span) = &self.span {
            span.record(field, value);
        }
    }

    /// Fold in what one pull of this contact brought back, and what it cost.
    fn pulled(&mut self, outcome: &kimmy_storage::SyncOutcome, took: Duration) {
        self.pulls += 1;
        self.applied += outcome.applied;
        self.ddl += outcome.ddl;
        self.partial += usize::from(outcome.partial);
        self.advanced += usize::from(outcome.advanced);
        self.total += outcome.total();
        self.slowest = self.slowest.max(took);
        self.total_took += took;
    }

    /// Whether another pull of this contact can be expected to finish before
    /// `deadline` — the tick's budget — judged on the slowest pull it has
    /// already made (ADR-157).
    ///
    /// The estimate, rather than "is there any time left at all": a tick
    /// that starts a pull with a millisecond to spare runs a whole pull past
    /// its own period, so *every* tick that saturated its budget would
    /// overrun it and fire ADR-154's warning — one line per tick for the
    /// whole of the backlog this drain exists to clear, in place of the one
    /// line per stall that warning was written to be.
    ///
    /// The slowest rather than the last, because a drain's pulls are the
    /// same shape — a full batch each — so the longest one is the honest
    /// estimate of the next, and one quick pull cannot talk the tick into a
    /// slow one. It is still an estimate: a pull slower than every pull
    /// before it, by more than the slack left over, can cross the line
    /// anyway. That makes the overrun rare and worth reading rather than
    /// impossible, which is what ADR-154's warning needs of it.
    fn fits_before(&self, deadline: Instant) -> bool {
        deadline.checked_duration_since(Instant::now()).is_some_and(|left| left > self.slowest)
    }

    /// The tick is done with this peer, having pulled from it or failed
    /// against it: record what the contact merged on its span, and say so
    /// once.
    fn finish(self) {
        self.record("applied", self.applied as i64);
        self.record("ddl", self.ddl as i64);
        // A partial window can carry nothing and still move the position
        // (ADR-194): a contact that drained one says so too.
        if self.total > 0 || self.partial > 0 {
            info!(
                peer = %self.peer,
                pulls = self.pulls,
                applied = self.applied,
                ddl = self.ddl,
                partial = self.partial,
                "merged from peer"
            );
        }
    }
}

/// How long a resolution has been running, in seconds, once that is longer than
/// a discovery interval (`None` while it is not: the loop says nothing of a
/// resolution that has had less time than the next one would have had).
fn slow_resolution(since: tokio::time::Instant, discovery_interval: Duration) -> Option<u64> {
    let age = since.elapsed();
    (age >= discovery_interval).then_some(age.as_secs())
}

/// A ticker for one of the loop's two arms, which does not catch up on
/// ticks it missed (ADR-154).
///
/// Tokio's default fires every missed tick at once, back to back, after a
/// tick that overran. A sync tick that waited on the single writer for an
/// hour at the default five-second interval would be followed by some 720
/// rounds against every peer the fanout selects, fired as fast as they
/// complete — a stampede on a cluster that has just come out of a stall,
/// to make up for ticks whose work the next one does anyway. `Delay` fires
/// the one tick that was due and schedules the rest a full interval apart
/// from there, as ADR-151 set on the retention collector for the same
/// reason. Discovery
/// gets the same for the same shape: a resolve that stalled on DNS should
/// not be followed by a burst of resolves.
fn ticker(period: Duration) -> tokio::time::Interval {
    let mut ticker = tokio::time::interval(period);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticker
}

/// When the cross-member divergence check last ran against any peer
/// (ADR-145).
///
/// `DivergenceTracker::confirmed_count` is a level the loop re-reads every
/// tick, and it keeps its last value through any number of ticks in which
/// no check ran — a member whose every round fails re-reads the same number
/// for as long as the wedge lasts, and nothing on the report said how old it
/// was. This is the clock the report reads that from. It advances only in
/// the arm that folds a finding into the tracker, so the age can never
/// reset on a contact the tracker was not told about, and it advances for
/// a contact with *any* peer: the gauge is a union over peers, so its
/// reading is as fresh as the last check against anyone.
///
/// `None` before the first check, rather than a value: a node that has
/// never checked has no reading to be old. The caller renders that as `0`
/// beside a `ran` counter that also reads `0`, which is what ADR-135's
/// objection to an age gauge — that the never-checked case has no honest
/// number — comes down to once the counter is there to carry it.
///
/// The loop hands the reader the instant, not an age it computed
/// (ADR-154): an age computed here is as of the moment this loop last got
/// to the end of a tick, and on the member whose tick was stuck behind the
/// writer for an hour that moment was an hour old, so the age froze with
/// the gauge it was meant to qualify. The instant is what the reader
/// subtracts from its own clock, and that subtraction needs nothing from
/// this loop.
#[derive(Debug, Default)]
struct LastCheck(Option<Instant>);

impl LastCheck {
    /// A check ran, at `now`.
    fn ran(&mut self, now: Instant) {
        self.0 = Some(now);
    }

    /// When the last check ran; `None` if none has.
    fn at(&self) -> Option<Instant> {
        self.0
    }

    /// How long ago the last check ran, as of `now`; `None` if none has.
    /// The reader's subtraction (`Metrics` in `kimmy-api` does it against
    /// its own clock, ADR-154); here so the loop's half of the contract has
    /// a test of its own.
    #[cfg(test)]
    fn age(&self, now: Instant) -> Option<Duration> {
        self.at().map(|at| now.saturating_duration_since(at))
    }
}

/// How long a verified digest row is not walked again while it has not moved.
const SELF_CHECK_MEMO: Duration = Duration::from_secs(600);

/// How often a finding that stays confirmed is logged again.
const DIGEST_WARN_EVERY: Duration = Duration::from_secs(600);

/// What the loop remembers for the cut digest between ticks.
#[derive(Default)]
struct DigestState {
    /// A collection's kept row as the last self-check verified it, and when:
    /// not walked again while it is unchanged and the memo has not expired. The
    /// memo cannot see a later record change that leaves the row alone, which
    /// is the persistent-drift case the check exists for, so it expires.
    verified: std::collections::HashMap<
        kimmy_core::CollectionId,
        (u128, BTreeMap<kimmy_core::Origin, kimmy_core::Hlc>, Instant),
    >,
    /// When each confirmed `(peer, collection)` was last logged.
    warned: std::collections::HashMap<(NodeId, kimmy_core::CollectionId), Instant>,
    /// Whether a confirmed finding plans a document repair (`cluster.divergence_repair`),
    /// which is what the finding's WARN says.
    repair_planned: bool,
    /// The cut each `(peer, collection)`'s last exact mismatch was compared at: what a
    /// document repair planned from the finding counts its progress against (R3).
    cuts: std::collections::HashMap<(NodeId, kimmy_core::CollectionId), kimmy_core::VersionVector>,
}

impl DigestState {
    /// Forget what is about a collection this node no longer holds, and what
    /// has outlived its use: a drop-and-recreate would otherwise inherit a
    /// warning's timer, and the maps would only grow.
    fn prune(&mut self, held: &BTreeSet<kimmy_core::CollectionId>) {
        self.verified.retain(|id, (_, _, at)| held.contains(id) && at.elapsed() < SELF_CHECK_MEMO);
        self.warned.retain(|(_, id), at| held.contains(id) && at.elapsed() < DIGEST_WARN_EVERY * 6);
        self.cuts.retain(|(_, id), _| held.contains(id));
    }
}

/// Forget the snapshot pulls recorded with, or held for, a member the live list `live` has lacked for `crate::transport::MEMBER_GRACE`: in
/// memory and in storage, with what each staged of the carry (ADR-272). A failure to read or to clear is said, and the row stays
/// until a later tick: growth, no harm.
pub(crate) fn forget_pulls_of_unlisted_peers(
    engine: &Engine,
    stalls: &mut PeerStalls,
    live: Option<&BTreeSet<NodeId>>,
) {
    let recorded = match kimmy_storage::blocking(|| engine.snapshot_pull_peers()) {
        Ok(recorded) => recorded,
        Err(error) => {
            warn!(%error, "could not list the recorded snapshot pulls; none is judged this tick");
            return;
        }
    };
    for peer in stalls.pulls_of_unlisted_peers(&recorded, live) {
        match kimmy_storage::blocking(|| engine.forget_snapshot_pulls_of(peer)) {
            Ok(_) => {
                info!(%peer, "a snapshot pull with a member the cluster no longer lists was forgotten")
            }
            Err(error) => {
                warn!(%peer, %error, "a snapshot pull with an unlisted member was forgotten, and its stored row could not be cleared")
            }
        }
    }
}

/// R7 for the divergence tracker: forget the confirmed and pending findings of a member that
/// was removed (`known` is the live members and those within the grace, see
/// [`PeerStalls::retain_ledger`]).
///
/// Only with the repair switched on. The findings of a removed member held the 0.49 gauges up
/// for the life of the process, and the loop guard needs them gone to judge a standing
/// finding; with `cluster.divergence_repair = false` nothing is repaired, and the gauges stay
/// exactly what 0.49 reported.
fn retain_tracker_members(
    tracker: &mut kimmy_storage::DivergenceTracker,
    known: Option<&BTreeSet<NodeId>>,
    repair_enabled: bool,
) {
    if repair_enabled {
        tracker.retain_members(known);
    }
}

/// Fold one contact's cut-digest round into the tracker and the report (B3).
///
/// **A mismatch is verified before it is reported.** The requester checks its
/// own kept row against a walk of that one collection (one read transaction for
/// both, a correction by XOR delta in a short write, a budget, one at a time):
/// a row that drifted from its records would otherwise report a finding for
/// ever. If it had drifted, the row is corrected, an ERROR is logged, the drift
/// counted, and nothing is reported for this comparison; the next contact
/// compares again. The peer's own drift is found by the peer's own check.
#[allow(clippy::too_many_arguments)]
fn fold_digest_round(
    engine: &Engine,
    tracker: &mut kimmy_storage::DivergenceTracker,
    state: &mut DigestState,
    stalls: &mut PeerStalls,
    node: NodeId,
    peer: SocketAddr,
    round: kimmy_storage::DigestRound,
    report: &mut RoundReport,
) {
    use kimmy_storage::{Defer, DigestAnswered, DigestOutcome, SelfCheck};
    // Per collection where the design says per collection: a contact that came
    // to nothing for all of them (a busy peer, this side's failure) is counted
    // against each of the collections it planned over.
    match round.answered {
        DigestAnswered::Unanswered => report.digest_unanswered += 1,
        DigestAnswered::Probed => report.digest_probed += 1,
        DigestAnswered::Busy => report.digest_deferred[Defer::Busy.index()] += round.held.max(1),
        DigestAnswered::Failed => report.digest_deferred[Defer::Error.index()] += round.held.max(1),
        DigestAnswered::Answered => {}
    }
    // Entries of the peer's answer that did not decode, dropped.
    report.digest_deferred[Defer::Malformed.index()] += round.malformed;
    let mut answered_for = std::collections::HashSet::new();
    for verdict in &round.verdicts {
        answered_for.insert(verdict.collection);
        match verdict.outcome {
            DigestOutcome::Deferred(reason) => report.digest_deferred[reason.index()] += 1,
            DigestOutcome::Compared { equal: true, .. } => {
                report.digest_compared += 1;
                tracker.observe_digest(node, verdict.collection, false);
                // The first compared probe after a repair's end judges it (R2).
                if let Some(v) =
                    stalls.judge_digest_repair(node, verdict.collection, Judged::Effective)
                {
                    log_repair_verdict(node, verdict.collection, v);
                }
            }
            DigestOutcome::Compared { equal: false, mine, theirs } => {
                match verify_row(engine, state, verdict.collection) {
                    SelfCheck::Exact => {
                        report.digest_compared += 1;
                        if let Some(v) = stalls.judge_digest_repair(
                            node,
                            verdict.collection,
                            Judged::Ineffective,
                        ) {
                            log_repair_verdict(node, verdict.collection, v);
                        }
                        state.cuts.insert((node, verdict.collection), round.cut.clone());
                        let newly = tracker.observe_digest(node, verdict.collection, true);
                        let confirmed = tracker.is_digest_confirmed(node, verdict.collection);
                        let key = (node, verdict.collection);
                        let due = state
                            .warned
                            .get(&key)
                            .is_none_or(|at| at.elapsed() >= DIGEST_WARN_EVERY);
                        if confirmed && (newly || due) {
                            state.warned.insert(key, Instant::now());
                            let maxw = engine
                                .digest_row(verdict.collection)
                                .ok()
                                .flatten()
                                .map(|row| format!("{:?}", row.maxw))
                                .unwrap_or_default();
                            if state.repair_planned {
                                warn!(
                                    %peer,
                                    node = %node,
                                    collection = %verdict.collection,
                                    mine = format!("{mine:032x}"),
                                    theirs = format!("{theirs:032x}"),
                                    maxw = %maxw,
                                    "a confirmed digest divergence; a document repair is planned. \
                                     The cut digest of a collection differs from this peer's on \
                                     two consecutive comparisons, with what each side had not yet \
                                     processed set aside. The API cannot always say which member \
                                     is behind: read (operations.md, The cut digest) before wiping \
                                     either member"
                                );
                            } else {
                                warn!(
                                    %peer,
                                    node = %node,
                                    collection = %verdict.collection,
                                    mine = format!("{mine:032x}"),
                                    theirs = format!("{theirs:032x}"),
                                    maxw = %maxw,
                                    "the cut digest of a collection differs from this peer's on \
                                     two consecutive comparisons, with what each side had not yet \
                                     processed set aside; detect only, no repair is planned. The \
                                     API cannot always say which member is behind: read \
                                     (operations.md, The cut digest) before wiping either member"
                                );
                            }
                        }
                    }
                    SelfCheck::Corrected => {
                        // Reported as nothing: the row, not the cluster, was
                        // wrong, and it is right now.
                        state.verified.remove(&verdict.collection);
                        report.digest_deferred[Defer::Corrected.index()] += 1;
                        error!(
                            %peer,
                            collection = %verdict.collection,
                            "this node's kept digest of a collection disagreed with its records \
                             and has been corrected; no divergence is reported for this comparison"
                        );
                    }
                    SelfCheck::Busy => {
                        report.digest_deferred[Defer::SelfCheckBusy.index()] += 1;
                    }
                }
            }
        }
    }
    for (collection, reason) in round.plan_deferred {
        if !answered_for.contains(&collection) {
            report.digest_deferred[reason.index()] += 1;
        }
    }
}

/// Which side of a contact is catching up, for the repair plans: this member's own `CatchUp`
/// marker, and the peer's `catching_up` fact. A repair compares rows (or definitions) against
/// a peer, and either side mid-catch-up would be repaired from or to a state that is about to
/// change (review B m9; a restored member is marked catching up). An index built over a
/// collection still arriving is rebuilt by every following page.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct CatchingUp {
    pub(crate) own: bool,
    pub(crate) peer: bool,
}

impl CatchingUp {
    /// This member's marker, and the peer's as the block this contact carried said it
    /// (`said`, `SyncOutcome::peer_catching_up`) or as membership holds it for `node`; either
    /// is enough (ADR-237's addendum). Membership alone cannot see a peer it lists under
    /// another id (a wiped member SWIM has not renamed yet) or does not list yet (one found by
    /// discovery), nor a block it refused on ordering.
    fn of(config: &ReplicationConfig, node: NodeId, said: bool) -> Self {
        Self {
            own: config.catch_up.as_ref().is_some_and(|catch_up| catch_up.is_set()),
            peer: said
                || config.members.as_ref().is_some_and(|members| {
                    members.peer_states().get(&node)
                        == Some(&crate::facts::PeerState::IneligibleCatchingUp)
                }),
        }
    }

    fn either(self) -> bool {
        self.own || self.peer
    }
}

/// Why a confirmed finding is not planned a repair before the planner is asked (repair design
/// sections 3 and 5): the order is the switch, the catching-up gates, then the size gate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RepairGate {
    /// `cluster.divergence_repair` is off: counted `disabled`.
    Disabled,
    /// This member or the peer is catching up: not counted.
    CatchingUp,
    /// The collection holds more live documents than the gate: counted `too_large`.
    TooLarge,
    Open,
}

fn repair_gate(
    config: &ReplicationConfig,
    catching_up: bool,
    live_documents: u64,
    limit: u64,
) -> RepairGate {
    if !config.divergence_repair {
        RepairGate::Disabled
    } else if catching_up {
        RepairGate::CatchingUp
    } else if live_documents > limit {
        RepairGate::TooLarge
    } else {
        RepairGate::Open
    }
}

/// Plan a definition repair for each definition finding confirmed against `node`: the
/// switch, the catching-up gates and the size gate, then the planner's own.
fn plan_definition_repairs(
    engine: &Engine,
    config: &ReplicationConfig,
    stalls: &mut PeerStalls,
    node: NodeId,
    peer: SocketAddr,
    confirmed: &BTreeSet<kimmy_core::CollectionId>,
    catching_up: CatchingUp,
) {
    use crate::transport::{DigestPlan, DigestRepairOutcome};
    let catching_up = catching_up.either();
    for collection in confirmed {
        let finding = stalls.definition_finding_confirmed(node, *collection);
        if finding.newly_stopped {
            error!(
                %peer,
                node = %node,
                collection = %collection,
                kind = "definition",
                episodes = finding.episodes,
                window_secs = crate::repair_ledger::EPISODE_WINDOW.as_secs(),
                stopped_for_secs = crate::repair_ledger::STOP_FOR.as_secs(),
                "a divergence recurs after repair; repair of this collection is stopped"
            );
        }
        // The requester's own count (the sender's is no concern of this build), the kept O(1)
        // figure. The apply reads it again immediately before the build: the collection can
        // grow between here and there.
        let live = live_documents(engine, *collection);
        match repair_gate(config, catching_up, live, config.repair_max_index_documents) {
            RepairGate::Disabled => {
                stalls.definition_repair_refused(node, *collection, DigestRepairOutcome::Disabled);
                continue;
            }
            RepairGate::TooLarge => {
                stalls.definition_repair_refused(node, *collection, DigestRepairOutcome::TooLarge);
                continue;
            }
            RepairGate::CatchingUp => continue,
            RepairGate::Open => {}
        }
        if stalls.plan_definition_repair(node, *collection, config.repair_max_index_documents)
            == DigestPlan::Planned
        {
            warn!(
                %peer,
                node = %node,
                collection = %collection,
                "divergence confirmed; planned a definition repair from this peer on the next \
                 round with it"
            );
        }
    }
}

/// The live documents this member holds in `collection`, for the repair size gates. A count
/// that cannot be read is as large as can be, so the gate refuses rather than lets a repair
/// through that it could not size; a collection this member does not hold has none.
fn live_documents(engine: &Engine, collection: kimmy_core::CollectionId) -> u64 {
    gate_count(engine.count_by_id(collection))
}

fn gate_count<E>(read: Result<Option<u64>, E>) -> u64 {
    match read {
        Ok(Some(live)) => live,
        Ok(None) => 0,
        Err(_) => u64::MAX,
    }
}

/// Plan a document repair for each digest finding confirmed against `node`, or count why
/// not (repair design sections 3 and 5): the switch, the catching-up gates, the size gate,
/// then the planner's own (a count repair, a whole-database pull, the loop guard).
#[allow(clippy::too_many_arguments)]
fn plan_digest_repairs(
    engine: &Engine,
    config: &ReplicationConfig,
    stalls: &mut PeerStalls,
    state: &DigestState,
    node: NodeId,
    peer: SocketAddr,
    confirmed: &BTreeSet<kimmy_core::CollectionId>,
    catching_up: CatchingUp,
) {
    use crate::transport::{DigestPlan, DigestRepairOutcome};
    let catching_up = catching_up.either();
    for collection in confirmed {
        let finding = stalls.digest_finding_confirmed(node, *collection);
        if finding.newly_stopped {
            error!(
                %peer,
                node = %node,
                collection = %collection,
                kind = "digest",
                episodes = finding.episodes,
                window_secs = crate::repair_ledger::EPISODE_WINDOW.as_secs(),
                stopped_for_secs = crate::repair_ledger::STOP_FOR.as_secs(),
                "a divergence recurs after repair; repair of this collection is stopped"
            );
        }
        let live = live_documents(engine, *collection);
        match repair_gate(config, catching_up, live, config.repair_max_documents) {
            RepairGate::Disabled => {
                stalls.digest_repair_refused(node, *collection, DigestRepairOutcome::Disabled);
                continue;
            }
            RepairGate::TooLarge => {
                stalls.digest_repair_refused(node, *collection, DigestRepairOutcome::TooLarge);
                continue;
            }
            RepairGate::CatchingUp => continue,
            RepairGate::Open => {}
        }
        let cut = state.cuts.get(&(node, *collection)).cloned().unwrap_or_default();
        if stalls.plan_digest_repair(node, *collection, cut) == DigestPlan::Planned {
            // Walk the collection's size now and the gate's more, and no further.
            stalls.bound_converge(
                node,
                *collection,
                live.saturating_add(config.repair_max_documents),
            );
            warn!(
                %peer,
                node = %node,
                collection = %collection,
                "divergence confirmed; planned a document repair from this peer on the next \
                 round with it"
            );
        }
    }
}

/// Log what the loop guard made of a repair at its judgement (repair design section 15.2).
fn log_repair_verdict(
    peer: NodeId,
    collection: kimmy_core::CollectionId,
    verdict: crate::repair_ledger::Verdict,
) {
    use crate::repair_ledger::Verdict;
    match verdict {
        Verdict::Ineffective { level, not_before }
        | Verdict::UnjudgedClimb { level, not_before } => {
            // Once, on entering level 2.
            if level == 2 {
                warn!(
                    node = %peer,
                    collection = %collection,
                    level,
                    not_before_secs = not_before.as_secs(),
                    "a divergence repair did not clear the finding; backing off"
                );
            } else {
                debug!(node = %peer, collection = %collection, level, "a divergence repair did not clear the finding");
            }
        }
        Verdict::TransientClimb { .. } | Verdict::Effective | Verdict::Transient => {}
    }
}

/// How long a definition finding is not logged again for the same
/// `(peer, collection)` once it has been.
const DEFINITION_WARN_EVERY: Duration = Duration::from_secs(600);

/// The most definition-finding WARNs one peer's contacts raise in one tick: a
/// fleet with the same legacy refusal on many collections confirms them all on
/// the second contact after a start, and a hundred lines would bury the rest.
/// The rest are named in one summary line and WARN at their next due time.
const DEFINITION_WARNS_PER_PEER_PER_TICK: usize = 20;

/// Consecutive definition-deferred contacts, with the cut not advancing at the
/// stamp's origin, after which the stamp is named (h2-N4).
const DEFINITION_STUCK_AFTER: u32 = 60;

/// What the loop remembers for the definition digest between ticks.
#[derive(Default)]
struct DefinitionState {
    /// When each confirmed `(peer, collection)` was last logged. A key space of
    /// its own: a definition and a digest finding on one collection must not
    /// suppress each other.
    warned: std::collections::HashMap<(NodeId, kimmy_core::CollectionId), Instant>,
    /// Consecutive `definition_above_cut` contacts per `(peer, collection)` on
    /// which the cut at the stamp's origin did not advance: the origin, the
    /// cut's component last seen, and the count.
    stuck: std::collections::HashMap<
        (NodeId, kimmy_core::CollectionId),
        (kimmy_core::Origin, kimmy_core::Hlc, u32),
    >,
    /// When a stuck stamp was last named.
    stuck_warned: std::collections::HashMap<(NodeId, kimmy_core::CollectionId), Instant>,
    /// WARNs raised against each peer in this tick.
    warned_this_tick: std::collections::HashMap<NodeId, usize>,
    /// Whether a confirmed finding plans a definition repair (`cluster.divergence_repair`),
    /// which is what the finding's WARN says.
    repair_planned: bool,
}

impl DefinitionState {
    /// A new tick: the per-peer WARN budget starts over.
    fn begin_tick(&mut self) {
        self.warned_this_tick.clear();
    }

    /// Forget what is about a collection this node no longer holds, and what has
    /// outlived its use, so the maps do not grow.
    /// `peers` is the members the node still has (`None` when it has no list):
    /// what is about a peer that left goes too.
    fn prune(
        &mut self,
        held: &BTreeSet<kimmy_core::CollectionId>,
        peers: Option<&BTreeSet<NodeId>>,
    ) {
        let kept = |node: &NodeId, id: &kimmy_core::CollectionId| {
            held.contains(id) && peers.is_none_or(|peers| peers.contains(node))
        };
        self.warned
            .retain(|(node, id), at| kept(node, id) && at.elapsed() < DEFINITION_WARN_EVERY * 6);
        self.stuck.retain(|(node, id), _| kept(node, id));
        self.stuck_warned
            .retain(|(node, id), at| kept(node, id) && at.elapsed() < DEFINITION_WARN_EVERY * 6);
    }
}

/// Fold one contact's definition-digest round into the tracker, the detail set
/// and the report (B3 half 2). Independent of the cut digest's fold: neither
/// waits on the other.
///
/// - A **compared** mismatch is observed; two consecutive confirm a finding,
///   logged once and then at most once an interval, and at most
///   [`DEFINITION_WARNS_PER_PEER_PER_TICK`] a tick against one peer, the rest
///   named in a summary line and logged when next due.
/// - An **explained** mismatch (a valid refusal hint covers every differing
///   name) is its own outcome and never `compared`; it clears the pending
///   mismatch.
/// - The collections whose digest still differs are kept as the **detail set**,
///   so the next contact asks for their per-index lists; it persists across
///   explained contacts and ends when the digests match.
/// - Everything that is not a comparison is counted, per collection, by reason.
#[allow(clippy::too_many_arguments)]
fn fold_definition_round(
    engine: &Engine,
    tracker: &mut kimmy_storage::DivergenceTracker,
    state: &mut DefinitionState,
    stalls: &mut PeerStalls,
    node: NodeId,
    peer: SocketAddr,
    round: kimmy_storage::DefinitionRound,
    report: &mut RoundReport,
) {
    use kimmy_storage::{DefinitionAnswered, DefinitionDefer, DefinitionOutcome};
    match round.answered {
        DefinitionAnswered::Unanswered => report.definition_unanswered += 1,
        DefinitionAnswered::Failed => {
            report.definition_deferred[DefinitionDefer::Error.index()] += round.held.max(1);
        }
        DefinitionAnswered::Answered => {}
    }
    // Entries of the peer's answer that did not decode, dropped.
    report.definition_deferred[DefinitionDefer::Malformed.index()] += round.malformed;
    let mut detail: BTreeSet<kimmy_core::CollectionId> =
        stalls.definition_detail(&node).into_iter().collect();
    let mut held_back: Vec<kimmy_core::CollectionId> = Vec::new();
    for verdict in &round.verdicts {
        let id = verdict.collection;
        let key = (node, id);
        // Adopt a higher definition floor carried on any compared entry (including `Explained`)
        // when `cluster.divergence_repair` is enabled. Never lowers, never runs on deferred
        // entries or arbitrary definition mismatches (`adopt_floor` is `None`).
        let mut floor_adopted = false;
        if state.repair_planned
            && let Some(floor) = verdict.adopt_floor
        {
            match engine.collection_by_id(id) {
                Ok(Some(meta)) => {
                    match engine.adopt_definition_floor(&meta.db, &meta.name, floor) {
                        Ok(adopted) if adopted.raised => {
                            floor_adopted = true;
                            report.repair.definition_floors_adopted += 1;
                            info!(
                                %peer,
                                node = %node,
                                collection = %id,
                                db = %meta.db,
                                name = %meta.name,
                                floor = ?floor,
                                indexes_removed = ?adopted.indexes_removed,
                                validator_removed = adopted.validator_removed,
                                "adopted a peer's definition floor through the definition probe"
                            );
                        }
                        Ok(_) => {}
                        Err(e) => {
                            warn!(
                                %peer,
                                node = %node,
                                collection = %id,
                                floor = ?floor,
                                error = %e,
                                "could not adopt a peer's definition floor"
                            );
                        }
                    }
                }
                Ok(None) => {}
                Err(e) => {
                    warn!(
                        %peer,
                        node = %node,
                        collection = %id,
                        floor = ?floor,
                        error = %e,
                        "could not read collection to adopt a peer's definition floor"
                    );
                }
            }
        }
        // If adopting the floor brought this member's definitions into agreement with the peer's,
        // treat the contact as matched so no divergence finding or definition repair is raised.
        let resolved_by_floor = floor_adopted
            && matches!(
                verdict.outcome,
                DefinitionOutcome::Compared { equal: false, theirs, .. }
                    if matches!(
                        engine.collection_by_id(id),
                        Ok(Some(ref updated))
                            if kimmy_storage::definition_digest::definition_digest(updated) == theirs
                    )
            );
        if resolved_by_floor {
            state.stuck.remove(&key);
            report.definition_compared += 1;
            tracker.observe_definition(node, id, false);
            detail.remove(&id);
            if let Some(v) = stalls.judge_definition_repair(node, id, Judged::Effective, false) {
                log_repair_verdict(node, id, v);
            }
            continue;
        }
        match &verdict.outcome {
            DefinitionOutcome::Deferred(reason) => {
                report.definition_deferred[reason.index()] += 1;
                match (reason, verdict.above) {
                    (DefinitionDefer::DefinitionAboveCut, Some((origin, cut_at))) => {
                        note_stuck_stamp(state, node, peer, id, origin, cut_at);
                    }
                    _ => {
                        state.stuck.remove(&key);
                    }
                }
            }
            DefinitionOutcome::Compared { equal: true, .. } => {
                state.stuck.remove(&key);
                report.definition_compared += 1;
                tracker.observe_definition(node, id, false);
                detail.remove(&id);
                // The first compared definition digest after a repair's end judges it.
                if let Some(v) = stalls.judge_definition_repair(node, id, Judged::Effective, false)
                {
                    log_repair_verdict(node, id, v);
                }
            }
            DefinitionOutcome::Compared { equal: false, mine, theirs, differing } => {
                state.stuck.remove(&key);
                report.definition_compared += 1;
                if let Some(v) =
                    stalls.judge_definition_repair(node, id, Judged::Ineffective, false)
                {
                    log_repair_verdict(node, id, v);
                }
                let newly = tracker.observe_definition(node, id, true);
                detail.insert(id);
                let confirmed = tracker.is_definition_confirmed(node, id);
                let due =
                    state.warned.get(&key).is_none_or(|at| at.elapsed() >= DEFINITION_WARN_EVERY);
                if confirmed && (newly || due) {
                    let used = state.warned_this_tick.entry(node).or_default();
                    if *used >= DEFINITION_WARNS_PER_PEER_PER_TICK {
                        held_back.push(id);
                        continue;
                    }
                    *used += 1;
                    state.warned.insert(key, Instant::now());
                    let (db, name) = match engine.collection_by_id(id) {
                        Ok(Some(meta)) => (meta.db, meta.name),
                        _ => ("<db>".to_string(), id.to_string()),
                    };
                    if state.repair_planned {
                        warn!(
                            %peer,
                            node = %node,
                            collection = %id,
                            mine = format!("{mine:032x}"),
                            theirs = format!("{theirs:032x}"),
                            differing = ?differing.iter().map(ToString::to_string).collect::<Vec<_>>(),
                            "a confirmed definition divergence; a definition repair is planned. The \
                             definitions of a collection differ from this peer's on two \
                             consecutive comparisons. The repair builds one plain index this \
                             member lacks and the peer holds; a unique or TTL index, a rival under \
                             one name, and an index the peer dropped stay findings. Read \
                             GET /v1/db/{db}/coll/{name}/indexes on both members and compare the \
                             definition the finding names (read `expireAfterSeconds` and `unique` \
                             before recreating anything: a shorter TTL deletes documents)"
                        );
                    } else {
                        warn!(
                            %peer,
                            node = %node,
                            collection = %id,
                            mine = format!("{mine:032x}"),
                            theirs = format!("{theirs:032x}"),
                            differing = ?differing.iter().map(ToString::to_string).collect::<Vec<_>>(),
                            "the definitions of a collection differ from this peer's on two \
                             consecutive comparisons; detect only, no repair is planned. Read \
                             GET /v1/db/{db}/coll/{name}/indexes on both members and compare the \
                             definition the finding names (read `expireAfterSeconds` and `unique` \
                             before recreating anything: a shorter TTL deletes documents). A \
                             refusal older than this member's last start leaves no counter trace, \
                             and the refusal hints that would explain one exist only from 0.49.0"
                        );
                    }
                }
            }
            DefinitionOutcome::Explained { .. } => {
                state.stuck.remove(&key);
                report.definition_explained += 1;
                tracker.observe_definition(node, id, false);
                detail.insert(id);
                // Explained by a refusal hint: this build refused what the repair built, so
                // the repair is not effective. The finding un-confirms and the planner stops.
                if let Some(v) = stalls.judge_definition_repair(node, id, Judged::Ineffective, true)
                {
                    log_repair_verdict(node, id, v);
                }
            }
        }
    }
    stalls.set_definition_detail(node, detail);
    if !held_back.is_empty() {
        let first: Vec<String> = held_back.iter().take(5).map(ToString::to_string).collect();
        warn!(
            %peer,
            node = %node,
            held_back = held_back.len(),
            first = ?first,
            "{} more definition findings against this peer were not logged this tick; each is \
             logged at the next contact it is due",
            held_back.len()
        );
    }
}

/// Count one more contact on which a collection's definition stamp was above the
/// cut, and name the stamp once it has not advanced for
/// [`DEFINITION_STUCK_AFTER`] of them (h2-N4). A stamp from an origin one member
/// can no longer witness (a decommissioned node's last create reached one
/// member) is above the cut for ever; a peer that is only lagging has its cut
/// advance at the origin every few contacts, which starts the count over.
fn note_stuck_stamp(
    state: &mut DefinitionState,
    node: NodeId,
    peer: SocketAddr,
    id: kimmy_core::CollectionId,
    origin: kimmy_core::Origin,
    cut_at: kimmy_core::Hlc,
) {
    let key = (node, id);
    let count = match state.stuck.get_mut(&key) {
        Some((held_origin, last, count)) if *held_origin == origin && cut_at <= *last => {
            *count = count.saturating_add(1);
            *count
        }
        _ => {
            state.stuck.insert(key, (origin, cut_at, 1));
            1
        }
    };
    if count >= DEFINITION_STUCK_AFTER
        && state.stuck_warned.get(&key).is_none_or(|at| at.elapsed() >= DEFINITION_WARN_EVERY)
    {
        state.stuck_warned.insert(key, Instant::now());
        warn!(
            %peer,
            node = %node,
            collection = %id,
            origin = %origin,
            cut_at = ?cut_at,
            contacts = count,
            "a definition of a collection is stamped above the cut and the cut at its origin has \
             not advanced for {count} contacts, so its definition digest is never compared with \
             this peer: the stamp may come from a node this cluster can no longer hear from"
        );
    }
}

/// Verify a collection's kept digest row, unless it was verified unchanged
/// within the memo's life. Anything but a verdict is "busy": a storage error is
/// logged and defers the comparison rather than reporting on a row nobody could
/// check.
fn verify_row(
    engine: &Engine,
    state: &mut DigestState,
    collection: kimmy_core::CollectionId,
) -> kimmy_storage::SelfCheck {
    use kimmy_storage::SelfCheck;
    let row = match kimmy_storage::blocking(|| engine.digest_row(collection)) {
        Ok(Some(row)) => row,
        Ok(None) => return SelfCheck::Exact,
        Err(e) => {
            warn!(error = %e, %collection, "could not read this node's digest row to verify it");
            return SelfCheck::Busy;
        }
    };
    if let Some((digest, maxw, at)) = state.verified.get(&collection)
        && *digest == row.digest
        && *maxw == row.maxw
        && at.elapsed() < SELF_CHECK_MEMO
    {
        return SelfCheck::Exact;
    }
    match kimmy_storage::blocking(|| {
        engine.verify_digest_row(collection, kimmy_storage::ScanBudget::self_check())
    }) {
        Ok(SelfCheck::Exact) => {
            state.verified.insert(collection, (row.digest, row.maxw, Instant::now()));
            SelfCheck::Exact
        }
        Ok(other) => other,
        Err(e) => {
            warn!(error = %e, %collection, "could not verify this node's digest row");
            SelfCheck::Busy
        }
    }
}

/// The collection id this tick probes for a count, given the result of
/// reading this node's own collection set — or `None`, without touching
/// `tracker` at all, when that read failed.
///
/// A read failure is *not* an empty set standing in for one:
/// `DivergenceTracker::advance_probe` sweeps its count-side confirmation
/// state against whatever it is handed, on the premise that a collection
/// absent from that set is provably gone: this node no longer holds it
/// (ADR-133, defect 6). That premise holds for a genuine read and fails for
/// a read that merely errored — a transient storage hiccup is not evidence
/// this node suddenly holds zero collections, and reading it that way would
/// silently discard every live count finding for as long as the error
/// lasts. So `advance_probe` is not called at all on that path: the
/// rotation's cursor stays exactly where it was, and every finding survives
/// untouched into the next tick, which may read cleanly.
fn advance_probe_on<E>(
    tracker: &mut kimmy_storage::DivergenceTracker,
    mine: Result<BTreeSet<kimmy_core::CollectionId>, E>,
) -> Option<kimmy_core::CollectionId> {
    match mine {
        Ok(ids) => tracker.advance_probe(&ids),
        Err(_) => None,
    }
}

/// Resolve every seed source, dropping this node's own address.
async fn resolve(seeds: &[SeedSource], local: SocketAddr) -> BTreeSet<SocketAddr> {
    let mut out = BTreeSet::new();
    // All at once, so the seeds share their time and do not add it: a bound on
    // each seed (`SEED_LOOKUP_FLOOR` or more) is a bound on the whole when no seed waits
    // for another.
    // Dropped with this future, which aborts the lookups still going: a stop
    // does not wait for one.
    let mut lookups = tokio::task::JoinSet::new();
    for (i, seed) in seeds.iter().cloned().enumerate() {
        // UNSUPERVISED: one lookup of one seed; a panic in it loses that seed's answer for this resolution, which the join below reports, and the next tick asks again
        lookups.spawn(async move { (i, seed.resolve().await) });
    }
    while let Some(joined) = lookups.join_next().await {
        let Ok((i, answer)) = joined else {
            // A lookup that panicked answers for nobody; the others still do.
            warn!("a seed lookup ended without an answer");
            continue;
        };
        match answer {
            Ok(addrs) => out.extend(addrs),
            // A name that does not resolve yet is what a cluster looks like
            // while it is starting. Logged, not fatal.
            Err(e) => warn!(seed = %seeds[i].describe(), error = %e, "could not resolve seed"),
        }
    }

    // A headless Service resolves to *every* pod including this one, and a node
    // syncing with itself would do work to learn nothing.
    out.remove(&local);
    out
}

#[cfg(test)]
thread_local! {
    /// A test seam: run once, by the next judgement on this thread, between what the tick
    /// reads (this member's own parked writes the last of it) and the replay's settle.
    pub(crate) static TEST_BEFORE_SETTLE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    /// How many times a judgement on this thread has read this member's own parked writes: what
    /// a row that hooks [`TEST_BEFORE_SETTLE`] asserts had happened.
    pub(crate) static TEST_TICK_PARKED_READS: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
}

/// Judge the catching-up marker once, at the end of a tick, from what the tick's
/// successful contacts read (ADR-202): the operator's clear is read live, and a
/// set marker is evaluated against this member's own vectors, the members SWIM
/// holds, and whether a whole-database snapshot pull from a current member is
/// still under way, **whichever peers this tick happened to reach**. `since` is
/// Advance replay-beyond-horizon recovery on a tick for `config`: runs unconditionally
/// regardless of `config.divergence_repair` (replay-beyond-horizon recovery is not gated
/// by the divergence-repair switch).
pub(crate) fn tick_third_door_g_for_config(
    stalls: &mut PeerStalls,
    config: &ReplicationConfig,
    now: Instant,
) -> Vec<NodeId> {
    match &config.catch_up {
        Some(catch_up) => stalls.tick_third_door_g(catch_up, now),
        None => Vec::new(),
    }
}

/// What [`CatchUp::marks_seen`](crate::catchup::CatchUp::marks_seen) gave ahead
/// of the tick's first contact, and the judgement is made at `now`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn judge_catch_up_since(
    catch_up: &crate::catchup::CatchUp,
    engine: &Engine,
    stalls: &PeerStalls,
    members: Option<&Members>,
    reached: &[crate::catchup::Reached],
    expected_members: Option<usize>,
    since: crate::catchup::MarksSeen,
    now: Instant,
) -> crate::catchup::Decision {
    let live = members.map(Members::node_ids);
    // What the tick tells the replay of this member's own origin, every tick and
    // first (ADR-212): the start-race guard, and, while the replay is armed, the
    // members that owe it (SWIM's live ones and the peers reached, until each has
    // answered or been gone for the dwell). An origin a contact's vector names is
    // not one of those: a member that has gone for good keeps its id in every
    // vector, and holds nothing a live peer cannot also serve.
    catch_up.replay_note_members(&crate::catchup::ReplayTick {
        me: engine.node_id(),
        members,
        reached,
        expected_members,
        now,
    });
    // This member's own parked writes, read outside the marker's guard: what holds it gated, and
    // what the replay's settle waits for. The read is taken to stand only where no replay apply
    // was in progress at it or has begun or ended since; one that fails lowers and settles
    // nothing, and the rest of the judgement runs.
    let reading = catch_up.own_park_reading();
    let parked = kimmy_storage::blocking(|| engine.own_parked_events());
    #[cfg(test)]
    TEST_TICK_PARKED_READS.with(|reads| reads.set(reads.get() + 1));
    #[cfg(test)]
    if let Some(hook) = TEST_BEFORE_SETTLE.with(|slot| slot.borrow_mut().take()) {
        hook();
    }
    let parked = parked
        .inspect_err(|e| {
            warn!(error = %e, "could not read this member's own parked writes at this tick");
        })
        .ok();
    catch_up.own_park_read(reading, parked, now);
    catch_up.refresh();
    // A held pull's mark that could not be written is made again at each tick too, since no
    // later ask may come.
    if stalls.snapshot_pending(None)
        && let Err(e) = catch_up.mark_again_if_unwritten(now)
    {
        warn!(error = %e, "could not write the catching-up marker for a snapshot");
    }
    // A park whose mark has not reached the disk is marked again, ahead of the answer that this
    // member holds no marker: that is the member it is for.
    if let Err(e) = catch_up.mark_park_if_owed(now) {
        warn!(error = %e, "could not write the catching-up marker for a parked write");
    }
    if !catch_up.is_set() {
        return crate::catchup::Decision::NotSet;
    }
    // Whose snapshot cursors can hold this member: a current member's. Without
    // membership there is no live set, and a peer that has not been reached within
    // the wait (gone, replaced) must not hold it for ever.
    let snapshot_from = live.clone().or_else(|| {
        let mut reached_lately = catch_up.reached_within(now);
        reached_lately.extend(reached.iter().map(|peer| peer.node));
        Some(reached_lately)
    });
    let vectors = kimmy_storage::blocking(|| {
        Ok::<_, kimmy_storage::StorageError>((engine.witnessed_figure()?, engine.figure_vector()?))
    });
    // What the level clear needs beside that.
    let unfinished = stalls.unfinished_whole_pulls();
    let in_force = engine.names_expired_versions();
    // The pulls that can hold this member, and whether any of them is still moving.
    let (moving, stalled) = stalls.held_pulls(snapshot_from.as_ref(), catch_up.wait(), now);
    #[cfg(test)]
    crate::loop_seam::note(
        engine.node_id(),
        crate::loop_seam::Seen::Judged {
            at: now,
            stalled: stalled.iter().map(|s| s.peer).collect(),
        },
    );
    match vectors {
        Ok((mine_witnessed, mine_servable)) => catch_up.evaluate(&crate::catchup::Tick {
            me: engine.node_id(),
            reached,
            mine_witnessed: &mine_witnessed,
            mine_servable: &mine_servable,
            snapshot_pending: moving,
            stalled: &stalled,
            live: live.as_ref(),
            expected_members,
            now,
            since,
            level: Some(crate::level_clear::Level {
                in_force,
                unfinished: &unfinished,
                wall_ms: crate::catchup::now_ms(),
            }),
        }),
        Err(e) => {
            warn!(error = %e, "could not read this member's vectors to judge the catching-up marker");
            crate::catchup::Decision::Kept
        }
    }
}

/// Fold one checked contact with `node` into the tracker (ADR-133): the existence half and
/// the count probe it compared, or, when the gate deferred the tick's `probe` (ADR-168), that
/// it compared nothing, which suspends a count finding of that collection until a compared
/// probe renews or clears it.
fn fold_check(
    divergence: &mut kimmy_storage::DivergenceTracker,
    node: NodeId,
    existence: BTreeSet<kimmy_core::CollectionId>,
    count: Option<(kimmy_core::CollectionId, bool)>,
    deferred: bool,
    probe: Option<&DivergenceProbe>,
) {
    divergence.observe(node, kimmy_storage::DivergenceFindings { existence, count });
    if deferred && let Some(probe) = probe {
        divergence.observe_count_deferred(node, probe.id);
    }
}

/// Plan the repairs what the check has confirmed against `node` asks for (ADR-148), and
/// return how many were planned. One per collection, on the next round with the peer; a
/// collection repaired against it waits out the cooldown unless the finding clears first.
///
/// A count finding whose latest probe the gate deferred plans nothing
/// (`DivergenceTracker::observe_count_deferred`) and keeps the cooldown of the repair it
/// planned before, so a finding that cannot be compared against a peer that trails this
/// member and moves is not repaired again every cooldown on old evidence.
///
/// Nothing is planned from a peer that is catching up, and no count finding is planned while
/// this member is (`catching_up`, ADR-237's addendum), as for the digest and definition
/// repairs: a repair from a member part-way through a snapshot reads a state that is about to
/// change, and so does a count this member took while catching up. A collection the peer holds
/// and this member lacks (the existence half) is still planned while only this member is
/// catching up: it is what brings a collection the member's own catch-up cannot, such as one
/// its replay of its own origin stops at. A finding stands and is planned on the first contact
/// after the marker clears.
pub(crate) fn plan_count_repairs(
    engine: &Engine,
    divergence: &kimmy_storage::DivergenceTracker,
    stalls: &mut PeerStalls,
    node: NodeId,
    peer: SocketAddr,
    catching_up: CatchingUp,
) -> usize {
    let confirmed = divergence.confirmed_against(node);
    let existence = divergence.existence_confirmed_against(node);
    let held = |collection: &&kimmy_core::CollectionId| {
        if existence.contains(*collection) { catching_up.peer } else { catching_up.either() }
    };
    let mut planned = 0;
    for collection in confirmed.iter().filter(|c| !held(c)) {
        if existence.contains(collection) {
            if stalls.plan_existence_repair(node, *collection) {
                planned += 1;
                warn!(
                    %peer,
                    node = %node,
                    collection = %collection,
                    repair = ?Repair::Snapshot,
                    "divergence confirmed; planned a repair from this peer on the next round with it"
                );
            }
            continue;
        }
        let repair = repair_for(engine, *collection);
        if repair == Repair::Snapshot
            && engine.is_held_hidden_physical(*collection).unwrap_or(false)
        {
            if stalls.plan_hidden_physical_count_whole_pull(engine, node, peer, *collection) {
                planned += 1;
            }
            continue;
        }
        if stalls.plan_repair(node, *collection, repair) {
            planned += 1;
            warn!(
                %peer,
                node = %node,
                collection = %collection,
                ?repair,
                "divergence confirmed; planned a repair from this peer on the next round with it"
            );
        }
    }
    stalls.retain_repaired(node, &divergence.reported_against(node));
    planned
}

/// The repair a confirmed divergence of `collection` plans (ADR-148): a replay of the
/// peer's oplog for a collection this member holds, a snapshot for one it does not.
///
/// The replay starts where the standing life's valid history begins, which is its
/// incarnation floor and not its creation: a write stamped after the drop that preceded
/// this life (a member that kept it through the drop, ADR-231 extended) is part of the
/// life and sorts before the creation, and a replay from the creation would never serve
/// it. And no higher than the tombstone held for the id (ADR-236), so a drop this member
/// holds below a late `created` of its own is replayed past too
/// (`Engine::count_repair_replay_from`).
fn repair_for(engine: &Engine, collection: kimmy_core::CollectionId) -> Repair {
    match engine.collection_by_id(collection) {
        Ok(Some(meta)) => match engine.count_repair_replay_from(&meta) {
            Ok(from) => Repair::Replay { from },
            Err(_) => Repair::Snapshot,
        },
        _ => Repair::Snapshot,
    }
}

// The gate directly above the module, where the source audits look for it.
#[path = "count_finding_tests.rs"]
#[cfg(test)]
mod count_finding_tests;

#[cfg(test)]
mod tests {
    use kimmy_core::Epoch;
    /// A confirmed count divergence replays from the lowest of the life's floor, its
    /// `created` and the tombstone held for its id; a collection not held is a snapshot.
    #[test]
    fn a_count_repair_replays_from_the_tombstone_below_a_late_creation() {
        use kimmy_core::{CollectionId, Hlc, NodeId, Stamp};
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let orders = engine.create_collection("shop", "orders").unwrap();
        assert_eq!(super::repair_for(&engine, orders.id), Repair::Replay { from: orders.created });
        let below = Hlc::new(orders.created.wall_ms - 10, 0);
        engine
            .record_database_tombstone_for_test(
                orders.id,
                Stamp::new(below, NodeId::from_bytes([7; 16]), Epoch::ZERO),
            )
            .unwrap();
        assert_eq!(super::repair_for(&engine, orders.id), Repair::Replay { from: below });
        let absent = CollectionId::derive("shop", "absent");
        assert_eq!(super::repair_for(&engine, absent), Repair::Snapshot);
    }

    /// The lag gauge's source (ADR-175's addendum): what a peer advertised,
    /// against what this node has witnessed now. It grows with the clock
    /// while the entries are missing, whatever became of the rounds that read
    /// the vector, clears once they arrive by any route, and drops a peer
    /// membership no longer lists as live.
    #[test]
    fn the_lag_is_computed_from_each_peers_last_vector_when_read() {
        use kimmy_core::{Hlc, NodeId, VersionVector};
        let origin = kimmy_core::Origin::new(NodeId::from_bytes([7; 16]), kimmy_core::Epoch::ZERO);
        let peer: SocketAddr = "127.0.0.1:3".parse().unwrap();
        let lag = LagVectors::default();
        let mut theirs = VersionVector::new();
        theirs.insert(origin, Hlc::new(10_000, 0));
        let mut mine = VersionVector::new();
        mine.insert(origin, Hlc::new(4_000, 0));
        assert_eq!(lag.lag_ms(&mine, 20_000), 0, "nothing kept, no lag");

        lag.record(peer, theirs.clone());
        let now = lag.lag_ms(&mine, 20_000);
        assert!(now > 0, "behind a peer that holds newer: {now}");
        assert!(lag.lag_ms(&mine, 25_000) > now, "it grows with the clock between rounds");

        let caught_up = theirs.clone();
        assert_eq!(lag.lag_ms(&caught_up, 25_000), 0, "cleared once the entries are here");

        lag.retain(&std::collections::BTreeSet::new());
        assert_eq!(lag.lag_ms(&mine, 25_000), 0, "a peer no longer live no longer counts");
    }

    use super::*;

    /// ADR-202's addendum: the delay doubles from 250 ms, there are four, and a
    /// delay that would not be earlier than the interval is not one.
    #[test]
    fn the_early_retry_doubles_is_capped_and_is_never_later_than_the_interval() {
        let five = Duration::from_secs(5);
        let delays: Vec<_> = (0..=6).map(|n| early_retry_delay(n, five)).collect();
        assert_eq!(
            delays,
            [
                None,
                Some(Duration::from_millis(250)),
                Some(Duration::from_millis(500)),
                Some(Duration::from_secs(1)),
                Some(Duration::from_secs(2)),
                None,
                None,
            ],
            "none for a tick that found peers, four retries, then the interval's own"
        );
        assert_eq!(early_retry_delay(1, Duration::from_millis(100)), None, "a short interval");
        assert_eq!(early_retry_delay(1, Duration::from_millis(250)), None, "not earlier");
        let one = Duration::from_secs(1);
        assert_eq!(early_retry_delay(2, one), Some(Duration::from_millis(500)));
        assert_eq!(early_retry_delay(3, one), None, "a delay of the interval is not early");
    }

    /// Reports of a loop whose seeds name no one and whose members start empty,
    /// on virtual time: a sync interval of a minute, so a tick that comes any
    /// sooner is an early retry, and nothing here depends on how long the host
    /// takes.
    fn peerless_loop(
        engine: &Arc<Engine>,
    ) -> (tokio::sync::mpsc::UnboundedReceiver<RoundReport>, Members, tokio::task::JoinHandle<()>)
    {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
        let members = Members::default();
        let local = "127.0.0.1:1".parse().unwrap();
        let mut config =
            ReplicationConfig::new(vec![SeedSource::Static(vec![])], "a-secret".into(), local);
        config.sync_interval = Duration::from_secs(60);
        // Far longer than any run of these tests, so the seeds are resolved by
        // the first discovery tick and by an early retry asking again, and
        // never by the ticker.
        config.discovery_interval = Duration::from_secs(600);
        config.members = Some(members.clone());
        config.on_round = Some(Arc::new(move |report| {
            let _ = tx.send(report);
        }));
        (rx, members, tokio::spawn(replicate(Arc::clone(engine), config)))
    }

    /// The sync loop starts the catching-up wait at its first tick: before it a
    /// marked member is never `unknown` for want of a counting peer, at any
    /// instant, and once the loop has ticked, with no peer to reach, it is
    /// `unknown` a full wait later. Instants are virtual, the ticks are counted.
    #[tokio::test(start_paused = true)]
    async fn the_loop_starts_the_catching_up_wait_at_its_first_tick() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let marker_dir = tempfile::tempdir().unwrap();
        crate::catchup::write_marker(marker_dir.path(), crate::CatchUpReason::SeededEmpty).unwrap();
        let wait = Duration::from_secs(120);
        let catch_up = crate::catchup::CatchUp::open(marker_dir.path(), wait);
        let far = Instant::now() + wait * 3;
        assert!(catch_up.gated(Instant::now()));
        assert!(!catch_up.unknown(far), "premise: no tick yet, so never unknown");

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
        let local = "127.0.0.1:1".parse().unwrap();
        let mut config =
            ReplicationConfig::new(vec![SeedSource::Static(vec![])], "a-secret".into(), local);
        config.sync_interval = Duration::from_secs(60);
        config.discovery_interval = Duration::from_secs(600);
        config.members = Some(Members::default());
        config.catch_up = Some(Arc::clone(&catch_up));
        config.on_round = Some(Arc::new(move |report| {
            let _ = tx.send(report);
        }));
        let looping = tokio::spawn(replicate(Arc::clone(&engine), config));
        let first = rx.recv().await.unwrap();
        assert!(first.opened, "{first:?}");
        assert!(catch_up.gated(Instant::now()), "gated inside the wait from the first tick");
        assert!(catch_up.unknown(far), "unknown a full wait after it");
        looping.abort();
    }

    /// **A tick that finds no peers is tried again early**, and a peer found
    /// ends the run. A member that starts before discovery or SWIM has named
    /// anyone served its old state for a whole interval before its first pull,
    /// and so before a returning member could learn it was behind every peer's
    /// horizon. The retries are reports of their own (`early_retry`), never
    /// open a tick (`opened`), and a peerless run that comes again starts over
    /// from the first delay.
    #[tokio::test(start_paused = true)]
    async fn a_tick_that_finds_no_peers_is_retried_early_and_a_peer_found_ends_the_run() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let (mut rx, members, looping) = peerless_loop(&engine);
        let first = rx.recv().await.unwrap();
        assert_eq!(first.peers_known, 0);
        assert!(first.opened && !first.early_retry, "the first tick is the ticker's: {first:?}");

        let at = tokio::time::Instant::now();
        let second = rx.recv().await.unwrap();
        assert!(second.early_retry && !second.opened && !second.reset, "{second:?}");
        assert_eq!(second.peers_known, 0);
        assert!(at.elapsed() < Duration::from_secs(1), "the retry did not wait out the interval");

        // A member SWIM now lists, at an address nobody answers: the next tick
        // finds a peer, and ends the run.
        let dead =
            tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap();
        members.insert_for_test(dead, kimmy_core::NodeId::generate());
        let third = rx.recv().await.unwrap();
        assert!(third.early_retry, "still the second retry: {third:?}");
        assert!(!third.opened, "a retry that finds a peer is still not an opening tick: {third:?}");
        assert_eq!(third.peers_known, 1);
        assert_eq!(third.failed, 1, "the round against it ran");
        let at = tokio::time::Instant::now();
        let fourth = rx.recv().await.unwrap();
        assert!(!fourth.early_retry && fourth.peers_known == 1, "{fourth:?}");
        assert!(
            at.elapsed() >= Duration::from_secs(50),
            "back on the interval: {:?}",
            at.elapsed()
        );

        // The peer goes: a new run of peerless ticks starts from the first delay.
        members.remove_for_test(&dead);
        let fifth = rx.recv().await.unwrap();
        assert_eq!(fifth.peers_known, 0);
        assert!(!fifth.early_retry, "the ticker's own tick: {fifth:?}");
        let at = tokio::time::Instant::now();
        let sixth = rx.recv().await.unwrap();
        assert!(sixth.early_retry && sixth.peers_known == 0, "{sixth:?}");
        assert!(
            at.elapsed() < Duration::from_millis(300),
            "from the first delay: {:?}",
            at.elapsed()
        );
        looping.abort();
    }

    /// **A peer dialled by discovery through a partition is dialled in the tick after membership lists it.** Membership is empty
    /// (the discovery fallback), the peer's rounds fail and it backs off a whole interval; then SWIM lists it as live. Its backoff
    /// was a guess made from failed rounds and membership is the better evidence, so the tick after the listing dials it, where
    /// the backoff would have held it back (here until the interval after, and at most for the cap in a cluster that had been
    /// partitioned for long).
    #[tokio::test(start_paused = true)]
    async fn a_peer_dialled_by_discovery_through_a_partition_is_dialled_in_the_tick_after_membership_lists_it()
     {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let dead =
            tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
        let members = Members::default();
        let local = "127.0.0.1:1".parse().unwrap();
        let mut config =
            ReplicationConfig::new(vec![SeedSource::Static(vec![dead])], "a-secret".into(), local);
        config.sync_interval = Duration::from_secs(60);
        config.discovery_interval = Duration::from_secs(600);
        config.members = Some(members.clone());
        config.on_round = Some(Arc::new(move |report| {
            let _ = tx.send(report);
        }));
        let looping = tokio::spawn(replicate(Arc::clone(&engine), config));

        // Discovery names the peer, the round against it fails, and it backs off for a whole interval.
        let mut dialled = None;
        for _ in 0..12 {
            let report = rx.recv().await.unwrap();
            if report.failed == 1 {
                dialled = Some(report);
                break;
            }
        }
        let dialled = dialled.expect("discovery found the peer and dialled it");
        assert_eq!(dialled.peers_known, 1, "{dialled:?}");
        assert_eq!(
            dialled.backing_off, 1,
            "premise: it is backing off after the failure: {dialled:?}"
        );

        // SWIM lists it: the next tick dials it again at once.
        members.insert_for_test(dead, kimmy_core::NodeId::generate());
        let next = rx.recv().await.unwrap();
        assert!(!next.early_retry, "the next tick is the ticker's: {next:?}");
        assert_eq!(next.peers_known, 1, "{next:?}");
        assert_eq!(
            next.failed, 1,
            "membership lists the peer: it is dialled at once, not left in the backoff its failed rounds put it in: {next:?}"
        );
        looping.abort();
    }

    /// **A peer membership has listed all along keeps backing off while its rounds fail.** The reset is for a peer that is listed
    /// again, not for one that is listed: a peer SWIM still lists as live, whose rounds fail every time, is dialled on its
    /// backoff (up to the cap), not on every tick. Five ticks, a minute apart: the backoff skips at least two of them.
    #[tokio::test(start_paused = true)]
    async fn a_peer_membership_has_listed_all_along_keeps_backing_off_while_its_rounds_fail() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let dead =
            tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
        let members = Members::default();
        members.insert_for_test(dead, kimmy_core::NodeId::generate());
        let local = "127.0.0.1:1".parse().unwrap();
        let mut config =
            ReplicationConfig::new(vec![SeedSource::Static(vec![])], "a-secret".into(), local);
        config.sync_interval = Duration::from_secs(60);
        config.discovery_interval = Duration::from_secs(600);
        config.members = Some(members);
        config.on_round = Some(Arc::new(move |report| {
            let _ = tx.send(report);
        }));
        let looping = tokio::spawn(replicate(Arc::clone(&engine), config));

        let mut dials = 0;
        for tick in 0..5 {
            let report = rx.recv().await.unwrap();
            assert_eq!(report.peers_known, 1, "tick {tick}: {report:?}");
            dials += report.failed;
        }
        looping.abort();
        assert!(dials >= 1, "premise: the peer was dialled and failed");
        assert!(
            dials <= 3,
            "five ticks of a peer listed all along and failing: {dials} dials. Its backoff doubles (0 s, 60 s, 120 s, 240 s), so it is dialled at the first tick, \
             the second and the fourth at most; every tick means the listing reset it"
        );
    }

    /// The bound: a member with no peers at all makes the first tick and four
    /// early ones, and then ticks only on its interval. A minute's interval and
    /// thirty seconds of virtual time: five reports, no more.
    #[tokio::test(start_paused = true)]
    async fn a_member_that_never_finds_a_peer_retries_four_times_and_then_waits_its_interval() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let (mut rx, _members, looping) = peerless_loop(&engine);
        tokio::time::sleep(Duration::from_secs(30)).await;
        let mut reports = Vec::new();
        while let Ok(report) = rx.try_recv() {
            reports.push(report);
        }
        looping.abort();
        assert_eq!(reports.len(), 5, "the tick and four retries: {reports:?}");
        assert!(!reports[0].early_retry && reports[1..].iter().all(|r| r.early_retry));
        assert!(reports.iter().all(|r| r.peers_known == 0 && r.failed == 0));
        assert_eq!(reports.iter().filter(|r| r.opened).count(), 1, "only the first opens");
    }

    /// A loop whose seeds are resolved by `resolver`, and whose reports are
    /// read on virtual time: a sync interval of a minute and a discovery
    /// interval of ten seconds, so that over a hundred seconds the resolver is
    /// asked for many times if nothing stops it.
    fn loop_resolved_by(
        engine: &Arc<Engine>,
        resolver: Resolver,
    ) -> (tokio::sync::mpsc::UnboundedReceiver<RoundReport>, tokio::task::JoinHandle<()>) {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
        let local = "127.0.0.1:1".parse().unwrap();
        let mut config =
            ReplicationConfig::new(vec![SeedSource::Static(vec![])], "a-secret".into(), local);
        config.sync_interval = Duration::from_secs(60);
        config.discovery_interval = Duration::from_secs(10);
        config.resolver = Some(resolver);
        config.on_round = Some(Arc::new(move |report| {
            let _ = tx.send(report);
        }));
        (rx, tokio::spawn(replicate(Arc::clone(engine), config)))
    }

    /// **A sync tick that is stuck does not hold up the offers of a resolution that
    /// is already running.** The offers to membership were made by the loop's join
    /// arm, which a tick stuck on frozen peers (its dials time out one after the
    /// other) holds for as long as it lasts; the resolution task makes them itself
    /// now. The tick is stuck by the round hook, which blocks in the first tick
    /// that follows the start of the second resolution; that resolution waits for
    /// the block and then answers, and its offer must reach membership while the hook
    /// is still blocked. Real time on a runtime with threads to spare, since the
    /// hook blocks one of them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn a_stuck_tick_does_not_hold_back_the_offers_of_a_resolution_in_flight() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let offered: SocketAddr = "127.0.0.1:2".parse().unwrap();
        let blocked = Arc::new(AtomicBool::new(false));
        let block_began = Arc::new(tokio::sync::Notify::new());
        let released = Arc::new(AtomicBool::new(false));
        let asked = Arc::new(AtomicUsize::new(0));
        let (announce, mut offers) = tokio::sync::mpsc::channel::<SocketAddr>(16);

        let local = "127.0.0.1:1".parse().unwrap();
        let mut config =
            ReplicationConfig::new(vec![SeedSource::Static(vec![])], "a-secret".into(), local);
        config.sync_interval = Duration::from_secs(60);
        config.discovery_interval = Duration::from_millis(50);
        config.announce = Some(announce);
        config.resolver = Some({
            let block_began = Arc::clone(&block_began);
            let asked = Arc::clone(&asked);
            Arc::new(move || {
                let first = asked.fetch_add(1, SeqCst) == 0;
                let block_began = Arc::clone(&block_began);
                Box::pin(async move {
                    if first {
                        return BTreeSet::new();
                    }
                    // The second resolution is running before the tick blocks and
                    // answers only once it has.
                    block_began.notified().await;
                    BTreeSet::from([offered])
                })
            })
        });
        config.on_round = Some({
            let blocked = Arc::clone(&blocked);
            let released = Arc::clone(&released);
            let asked = Arc::clone(&asked);
            let block_began = Arc::clone(&block_began);
            Arc::new(move |_report| {
                // The first tick after the second resolution has started (an
                // early retry: this member has no peer), which a block before it
                // would have kept from starting.
                if asked.load(SeqCst) >= 2 && !blocked.swap(true, SeqCst) {
                    // Woken from a thread of its own: a wake from this worker
                    // would put the task in this worker's queue, which is what
                    // is blocked.
                    let began = Arc::clone(&block_began);
                    std::thread::spawn(move || began.notify_one());
                    let until = std::time::Instant::now() + Duration::from_secs(10);
                    while !released.load(SeqCst) && std::time::Instant::now() < until {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                }
            })
        });
        let looping = tokio::spawn(replicate(Arc::clone(&engine), config));

        // Polled with the thread's own clock: the hook holds a worker, and the test
        // does not lean on the runtime's timers while it does.
        let until = std::time::Instant::now() + Duration::from_secs(5);
        let got = loop {
            match offers.try_recv() {
                Ok(peer) => break Some(peer),
                Err(_) if std::time::Instant::now() >= until => break None,
                Err(_) => std::thread::sleep(Duration::from_millis(10)),
            }
        };
        let still_blocked = !released.load(SeqCst);
        released.store(true, SeqCst);
        looping.abort();
        assert_eq!(got, Some(offered), "the offer arrived");
        assert!(still_blocked, "while the tick was still stuck, not after it");
    }

    /// **A peer that does not answer costs the tick its dial timeout once, not once
    /// per such peer.** Two listeners accept the connection and say nothing, so each
    /// dial waits out the TLS bound (5 s); the third peer answers. The dials were one
    /// after the other with the rounds, so the second silent peer was dialled 5 s
    /// after the first and the tick took ten; they are together now, so both see
    /// their connection at the same time and the tick ends after one bound. Real
    /// time, since the bound is a real timeout on a real socket.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn peers_that_do_not_answer_are_waited_for_together_and_not_one_after_the_other() {
        async fn silent() -> (SocketAddr, tokio::task::JoinHandle<Instant>) {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let seen = tokio::spawn(async move {
                let (held, _) = listener.accept().await.unwrap();
                let at = Instant::now();
                // Held open, never spoken to, until the test ends.
                tokio::spawn(async move {
                    let _held = held;
                    std::future::pending::<()>().await;
                });
                at
            });
            (addr, seen)
        }
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let healthy_dir = tempfile::tempdir().unwrap();
        let healthy_engine =
            Arc::new(Engine::open(&healthy_dir.path().join("kimmy.redb")).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let healthy = listener.local_addr().unwrap();
        let serving =
            tokio::spawn(crate::transport::serve(healthy_engine, listener, "a-secret".to_string()));
        let (first, first_seen) = silent().await;
        let (second, second_seen) = silent().await;

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<(Instant, RoundReport)>();
        let local = "127.0.0.1:1".parse().unwrap();
        let mut config =
            ReplicationConfig::new(vec![SeedSource::Static(vec![])], "a-secret".into(), local);
        config.sync_interval = Duration::from_secs(60);
        config.discovery_interval = Duration::from_secs(600);
        config.resolver = Some(Arc::new(move || {
            Box::pin(async move { BTreeSet::from([first, second, healthy]) })
        }));
        config.on_round = Some(Arc::new(move |report| {
            let _ = tx.send((Instant::now(), report));
        }));
        let looping = tokio::spawn(replicate(Arc::clone(&engine), config));

        let first_at = tokio::time::timeout(Duration::from_secs(20), first_seen)
            .await
            .expect("the first silent peer was dialled")
            .unwrap();
        let second_at = tokio::time::timeout(Duration::from_secs(20), second_seen)
            .await
            .expect("the second silent peer was dialled")
            .unwrap();
        let apart = if second_at > first_at { second_at - first_at } else { first_at - second_at };
        // The tick that has all three: the first may have found nobody yet.
        let (ended, report) = loop {
            let (at, report) = tokio::time::timeout(Duration::from_secs(30), rx.recv())
                .await
                .expect("a tick with the three peers ended")
                .unwrap();
            if report.peers_known == 3 {
                break (at, report);
            }
        };
        looping.abort();
        serving.abort();
        assert!(apart < Duration::from_secs(2), "dialled {apart:?} apart, one after the other");
        assert_eq!(report.failed, 2, "the two silent peers failed: {report:?}");
        let took = ended - first_at.min(second_at);
        assert!(
            took < Duration::from_secs(8),
            "the tick took {took:?}: two bounds of 5 s one after the other, not one"
        );
    }

    /// **A dial still running when the loop ends is aborted with it.** The tick
    /// dials its peers beside the round, and the guard that holds the dials aborts
    /// them when the loop's future is dropped; without it the dial goes on, holding
    /// its socket, until its own 5 s bound. A silent listener accepts the connection
    /// and the loop is aborted while that dial waits on it: the listener must see the
    /// connection end (EOF) well before the bound.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_dial_in_flight_ends_with_the_loop() {
        use tokio::io::AsyncReadExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let silent = listener.local_addr().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let local = "127.0.0.1:1".parse().unwrap();
        let mut config =
            ReplicationConfig::new(vec![SeedSource::Static(vec![])], "a-secret".into(), local);
        config.sync_interval = Duration::from_secs(60);
        config.discovery_interval = Duration::from_secs(600);
        config.resolver = Some(Arc::new(move || Box::pin(async move { BTreeSet::from([silent]) })));
        let looping = tokio::spawn(replicate(engine, config));
        let (mut held, _) = tokio::time::timeout(Duration::from_secs(20), listener.accept())
            .await
            .expect("the loop dialled the silent listener")
            .unwrap();
        let aborted = Instant::now();
        looping.abort();
        let _ = looping.await;
        // The dial's ClientHello arrives first; the end of the connection is what is read for.
        let ended = tokio::time::timeout(Duration::from_secs(3), async {
            let mut buf = [0u8; 4096];
            loop {
                match held.read(&mut buf).await {
                    Ok(0) | Err(_) => return,
                    Ok(_) => {}
                }
            }
        })
        .await;
        assert!(
            ended.is_ok(),
            "the dial was still holding its connection {:?} after the loop ended",
            aborted.elapsed()
        );
    }

    /// What a first pull is charged for its dial is the dial's own time, added once:
    /// a dial that finished before the round's turn and one the round waited for cost
    /// the same, since the round's clock starts when the dial is in hand.
    #[test]
    fn a_first_pull_is_charged_its_dials_own_time_once() {
        let round = Duration::from_millis(20);
        let dial = Duration::from_millis(80);
        // Finished long before the turn, or awaited at it: the dial's time is the same.
        assert_eq!(pull_took(round, DialCharge::Made(dial)), Duration::from_millis(100));
        // A pull that dialled for itself had the dial inside its clock already.
        assert_eq!(
            pull_took(Duration::from_millis(100), DialCharge::None),
            Duration::from_millis(100)
        );
        // A dial that failed is what the round waited for it.
        assert_eq!(
            pull_took(Duration::ZERO, DialCharge::Failed(Duration::from_secs(5))),
            Duration::from_secs(5)
        );
    }

    /// **A resolver that never answers holds up neither the sync ticks nor the
    /// loop.** The seeds were resolved inside the loop's own discovery arm, so DNS
    /// that did not answer held every tick behind it for its own timeout, and
    /// A3's early retries could run into it four times more. The resolution runs
    /// beside the loop now, one at a time: over 100 s of virtual time with a
    /// resolver that hangs, the loop makes the first tick, the four early
    /// retries and the ticker's own tick at a minute, the resolver is asked for
    /// once and not again while it is hanging, and no resolution completes.
    #[tokio::test(start_paused = true)]
    async fn a_resolver_that_never_answers_holds_up_neither_the_ticks_nor_the_loop() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = Arc::clone(&asked);
        let (mut rx, looping) = loop_resolved_by(
            &engine,
            Arc::new(move || {
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Box::pin(std::future::pending())
            }),
        );
        tokio::time::sleep(Duration::from_secs(100)).await;
        let mut reports = Vec::new();
        while let Ok(report) = rx.try_recv() {
            reports.push(report);
        }
        looping.abort();
        assert_eq!(
            reports.len(),
            6,
            "the first tick, four early retries and the tick at a minute: {reports:?}"
        );
        assert!(reports.iter().all(|r| r.discoveries == 0), "nothing was resolved: {reports:?}");
        assert_eq!(
            asked.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "a resolution that is still running is not started again, ten discovery ticks on"
        );
    }

    /// A slow resolver is waited for beside the loop, and what it finds is used
    /// when it answers: the ticks go on while it works (the first tick and the
    /// early retries find nothing), and the tick after it answers contacts the
    /// peer it found.
    #[tokio::test(start_paused = true)]
    async fn a_slow_resolver_is_waited_for_beside_the_loop_and_its_answer_is_used() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let dead =
            tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap();
        let (mut rx, looping) = loop_resolved_by(
            &engine,
            Arc::new(move || {
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_secs(20)).await;
                    BTreeSet::from([dead])
                })
            }),
        );
        let mut reports = Vec::new();
        // The tick at a minute is the first after the answer at 20 s; twelve reports
        // are far more than it needs, so a loop that never uses the answer ends the
        // test here and not never.
        while reports.len() < 12 && reports.last().is_none_or(|r: &RoundReport| r.peers_known == 0)
        {
            reports.push(
                tokio::time::timeout(Duration::from_secs(300), rx.recv()).await.unwrap().unwrap(),
            );
        }
        looping.abort();
        let last = reports.last().unwrap();
        assert_eq!(last.peers_known, 1, "the resolved address is a peer: {last:?}");
        assert_eq!(last.failed, 1, "and the round against it ran: {last:?}");
        assert!(last.discoveries >= 1);
        assert!(
            reports[..reports.len() - 1].iter().all(|r| r.peers_known == 0),
            "before the answer there was nobody: {reports:?}"
        );
        assert!(reports.len() >= 5, "the ticks went on while it worked: {reports:?}");
    }

    /// **An answer that comes after the early retries are spent gets its own early
    /// tick**, as it did when the resolution ran inside the loop: the last tick
    /// found nobody, and waiting out a sync interval (a minute here) for the
    /// ticker's next one would be a worse start than before the resolution moved.
    /// The resolver answers at 5 s, after the first tick and its four retries have
    /// all found nobody; the first tick that finds the peer is the early one the
    /// answer earned (`early_retry`), and not the ticker's own at a minute.
    ///
    /// **Read from the report, not from the clock**: a tick reports when it ends,
    /// and the early tick's contact with the peer (an address nothing listens on)
    /// can take a connect timeout of virtual time, which the paused clock may
    /// advance by while the refusal is still being read.
    #[tokio::test(start_paused = true)]
    async fn an_answer_after_the_early_retries_gets_an_early_tick() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let dead =
            tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap();
        let (mut rx, looping) = loop_resolved_by(
            &engine,
            Arc::new(move || {
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    BTreeSet::from([dead])
                })
            }),
        );
        let mut reports = Vec::new();
        loop {
            let r =
                tokio::time::timeout(Duration::from_secs(300), rx.recv()).await.unwrap().unwrap();
            let found = r.peers_known > 0;
            reports.push(r);
            if found || reports.len() > 20 {
                break;
            }
        }
        looping.abort();
        let last = reports.last().unwrap();
        assert_eq!(last.peers_known, 1, "the answer was used: {reports:?}");
        assert!(
            last.early_retry,
            "the first tick with a peer is the early one the answer earned, not the ticker's \
             own a sync interval later: {reports:?}"
        );
        assert_eq!(reports.len(), 6, "the first tick, four retries, then the early tick");
    }

    /// **The peers last resolved are used while the next resolution is still
    /// running**, and the next one is started. The first resolution answers; every
    /// one after it hangs. Over 200 s the resolver is asked again (a resolution that
    /// has answered leaves nothing in flight), and every tick after the one that
    /// found the peer still knows it.
    #[tokio::test(start_paused = true)]
    async fn the_peers_last_resolved_are_kept_while_the_next_resolution_runs() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let dead =
            tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = Arc::clone(&calls);
        let (mut rx, looping) = loop_resolved_by(
            &engine,
            Arc::new(move || {
                let n = counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Box::pin(async move {
                    if n == 0 { BTreeSet::from([dead]) } else { std::future::pending().await }
                })
            }),
        );
        tokio::time::sleep(Duration::from_secs(200)).await;
        let mut reports = Vec::new();
        while let Ok(report) = rx.try_recv() {
            reports.push(report);
        }
        looping.abort();
        let first = reports.iter().position(|r| r.peers_known > 0).expect("a tick found the peer");
        assert!(reports.len() - first >= 3, "{reports:?}");
        assert!(
            reports[first..].iter().all(|r| r.peers_known == 1),
            "kept while the second resolution hangs: {reports:?}"
        );
        assert!(calls.load(std::sync::atomic::Ordering::SeqCst) >= 2, "a second one was started");
    }

    /// **A resolver that panics costs one resolution, not discovery.** The task that
    /// ran it ends without an answer, which clears the resolution in flight; the
    /// next discovery tick asks again, and the peer it finds is used.
    #[tokio::test(start_paused = true)]
    async fn a_resolver_that_panics_once_does_not_end_discovery() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let dead =
            tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = Arc::clone(&calls);
        let (mut rx, looping) = loop_resolved_by(
            &engine,
            Arc::new(move || {
                let n = counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Box::pin(async move {
                    if n == 0 {
                        panic!("a resolver that panics once");
                    }
                    BTreeSet::from([dead])
                })
            }),
        );
        tokio::time::sleep(Duration::from_secs(200)).await;
        let mut reports = Vec::new();
        while let Ok(report) = rx.try_recv() {
            reports.push(report);
        }
        looping.abort();
        assert!(calls.load(std::sync::atomic::Ordering::SeqCst) >= 2, "it was asked again");
        assert!(reports.iter().any(|r| r.peers_known > 0), "discovery went on: {reports:?}");
    }

    /// **An answer that changes nothing earns no early tick.** A lone member whose
    /// seed resolves to its own address (set aside once it answers as this node)
    /// is peerless however often it resolves, and every answer is the same one: an
    /// early tick for each would run the loop at the discovery interval and keep the
    /// ticker's own tick, when that is the longer, from ever firing. On the real
    /// clock, as the handshake that sets the address aside is real I/O: a sync
    /// interval of 2 s and a discovery interval of half of one, over 9 s. The loop
    /// makes the first tick, the early tick the first answer earned, and three
    /// early retries (the delays that fit inside the interval) among the ticker's
    /// own ticks; one early tick per answer made fourteen of seventeen reports.
    #[tokio::test]
    async fn an_answer_that_changes_nothing_earns_no_early_tick() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let own = listener.local_addr().unwrap();
        tokio::spawn(crate::transport::serve(Arc::clone(&engine), listener, "a-secret".into()));
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
        let mut config = ReplicationConfig::new(
            vec![SeedSource::Static(vec![])],
            "a-secret".into(),
            "127.0.0.1:1".parse().unwrap(),
        );
        config.sync_interval = Duration::from_secs(2);
        config.discovery_interval = Duration::from_millis(500);
        config.resolver = Some(Arc::new(move || Box::pin(async move { BTreeSet::from([own]) })));
        config.on_round = Some(Arc::new(move |report| {
            let _ = tx.send(report);
        }));
        let looping = tokio::spawn(replicate(Arc::clone(&engine), config));
        tokio::time::sleep(Duration::from_secs(9)).await;
        let mut reports = Vec::new();
        while let Ok(report) = rx.try_recv() {
            reports.push(report);
        }
        looping.abort();
        let early = reports.iter().filter(|r| r.early_retry).count();
        assert!(
            early <= 5,
            "{early} early ticks in 9 s for answers that named nobody new: {reports:?}"
        );
        // At least one of the ticker's own: the loop went on. How many is the
        // host's to decide (a stalled runner makes fewer); the early bound above
        // is what an early tick per answer fails.
        assert!(
            reports.len() > early,
            "the ticker's own ticks went on: {} of {}: {reports:?}",
            reports.len() - early,
            reports.len()
        );
    }

    /// **A loop that has peers gets no early tick from a later answer**, even a
    /// new one: an early tick is for a tick that found nobody. The resolver
    /// answers one address, then two; after the first tick that has a peer (which
    /// may itself be the early one the first answer earned) no report is early.
    #[tokio::test(start_paused = true)]
    async fn a_loop_with_peers_gets_no_early_tick_from_a_later_answer() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let one = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap();
        let two = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = Arc::clone(&calls);
        let (mut rx, looping) = loop_resolved_by(
            &engine,
            Arc::new(move || {
                let n = counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Box::pin(async move {
                    if n == 0 { BTreeSet::from([one]) } else { BTreeSet::from([one, two]) }
                })
            }),
        );
        tokio::time::sleep(Duration::from_secs(200)).await;
        let mut reports = Vec::new();
        while let Ok(report) = rx.try_recv() {
            reports.push(report);
        }
        looping.abort();
        let first = reports.iter().position(|r| r.peers_known > 0).expect("a tick found a peer");
        assert!(
            reports[first + 1..].iter().all(|r| !r.early_retry),
            "a loop with peers was given an early tick: {reports:?}"
        );
        assert!(reports.len() - first >= 3, "ticks went on: {reports:?}");
    }

    /// A resolution that has answered is followed by another: the resolver is
    /// asked once per discovery interval (ten seconds here) for as long as it
    /// answers, and not once.
    #[tokio::test(start_paused = true)]
    async fn a_resolution_that_answered_is_followed_by_the_next_discovery_tick() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let dead =
            tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap();
        let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = Arc::clone(&asked);
        let (_rx, looping) = loop_resolved_by(
            &engine,
            Arc::new(move || {
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Box::pin(async move { BTreeSet::from([dead]) })
            }),
        );
        tokio::time::sleep(Duration::from_secs(55)).await;
        looping.abort();
        let asked = asked.load(std::sync::atomic::Ordering::SeqCst);
        assert!(asked >= 5, "asked {asked} times in 55 s at a ten-second interval");
    }

    /// **A resolution is called slow only once it has run for a discovery
    /// interval or longer.** The early retries of a peerless member ask the
    /// resolver again at the start, so a discovery tick comes while the first
    /// resolution is milliseconds old; that is not "taking longer than a discovery
    /// interval", and saying so at `WARN` was noise at every start.
    #[tokio::test(start_paused = true)]
    async fn a_resolution_is_slow_only_once_it_is_a_discovery_interval_old() {
        let interval = Duration::from_secs(10);
        let since = tokio::time::Instant::now();
        assert_eq!(slow_resolution(since, interval), None, "just started");
        tokio::time::advance(interval - Duration::from_millis(1)).await;
        assert_eq!(slow_resolution(since, interval), None, "a millisecond short of it");
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(slow_resolution(since, interval), Some(10), "a discovery interval old");
        tokio::time::advance(Duration::from_secs(25)).await;
        assert_eq!(slow_resolution(since, interval), Some(35));
    }

    /// **A resolution in flight ends with the loop.** The task that runs it is
    /// aborted when the loop is dropped, so a resolver that never answers does not
    /// outlive the loop that asked it (and what it holds, a connection or a
    /// buffer, goes with it). The resolver here holds a guard, and the guard
    /// is released once the loop is aborted.
    #[tokio::test(start_paused = true)]
    async fn a_resolution_in_flight_ends_with_the_loop() {
        struct Held(Arc<std::sync::atomic::AtomicBool>);
        impl Drop for Held {
            fn drop(&mut self) {
                self.0.store(false, std::sync::atomic::Ordering::SeqCst);
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let held = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = Arc::clone(&held);
        let (_rx, looping) = loop_resolved_by(
            &engine,
            Arc::new(move || {
                flag.store(true, std::sync::atomic::Ordering::SeqCst);
                let guard = Held(Arc::clone(&flag));
                Box::pin(async move {
                    let _guard = guard;
                    std::future::pending::<BTreeSet<SocketAddr>>().await
                })
            }),
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(held.load(std::sync::atomic::Ordering::SeqCst), "the resolution is running");
        looping.abort();
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(
            !held.load(std::sync::atomic::Ordering::SeqCst),
            "the resolution outlived the loop that asked for it"
        );
    }

    /// An address that answered as this node itself is not a peer, and not one
    /// the tick counts: `peers_known` is read after those are taken out, so a
    /// member whose only listed address is its own is peerless, and retried
    /// early, as one with no address at all. On the real clock, since the
    /// handshake it depends on is real I/O under timeouts that virtual time
    /// would run out; the assertions are on the reports.
    #[tokio::test]
    async fn an_address_that_answers_as_this_node_is_not_a_peer_in_the_report() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let own = listener.local_addr().unwrap();
        tokio::spawn(crate::transport::serve(Arc::clone(&engine), listener, "a-secret".into()));
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
        let members = Members::default();
        // Listed by an address other than the one the loop binds: the handshake
        // names this node, and the address is set aside.
        members.insert_for_test(own, engine.node_id());
        let mut config = ReplicationConfig::new(
            vec![SeedSource::Static(vec![])],
            "a-secret".into(),
            "127.0.0.1:1".parse().unwrap(),
        );
        config.sync_interval = Duration::from_secs(2);
        config.discovery_interval = Duration::from_secs(600);
        config.members = Some(members);
        config.on_round = Some(Arc::new(move |report| {
            let _ = tx.send(report);
        }));
        let looping = tokio::spawn(replicate(Arc::clone(&engine), config));
        async fn next(rx: &mut tokio::sync::mpsc::UnboundedReceiver<RoundReport>) -> RoundReport {
            tokio::time::timeout(Duration::from_secs(20), rx.recv())
                .await
                .expect("the loop ticks")
                .expect("it is running")
        }

        let first = next(&mut rx).await;
        assert_eq!(first.peers_known, 1, "dialled once, to learn it is this node: {first:?}");
        assert_eq!(first.failed, 0, "and never a failed round: {first:?}");
        let second = next(&mut rx).await;
        assert_eq!(second.peers_known, 0, "set aside, so no peer: {second:?}");
        assert!(!second.early_retry, "the ticker's own tick: {second:?}");
        let third = next(&mut rx).await;
        assert!(third.early_retry && third.peers_known == 0, "peerless, so retried: {third:?}");
        looping.abort();
    }

    /// **A peerless tick with nothing discovered asks the resolver again**, once
    /// for each early retry and no more. A resolver that failed at the start would
    /// otherwise be asked again a discovery interval later (30 s by default),
    /// which the retries cannot wait for. The discovery interval here is ten
    /// minutes, so the count of resolutions in the reports is the first
    /// discovery tick's and the retries', and over 200 s of virtual time, past
    /// the retries and through three of the ticker's own peerless ticks, it does
    /// not grow: a failing resolver is not asked in a loop.
    #[tokio::test(start_paused = true)]
    async fn a_peerless_tick_with_nothing_discovered_resolves_again_once_per_retry() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let (mut rx, _members, looping) = peerless_loop(&engine);
        tokio::time::sleep(Duration::from_secs(30)).await;
        let mut reports = Vec::new();
        while let Ok(report) = rx.try_recv() {
            reports.push(report);
        }
        assert_eq!(reports.len(), 5, "the tick and four retries: {reports:?}");
        // The first discovery tick (before or after the first sync tick, whichever
        // the loop's select takes first) and one per retry, minus the one the first
        // tick may have shared with it.
        let after_retries = reports[4].discoveries;
        assert!(
            (4..=5).contains(&after_retries),
            "the seeds were resolved {after_retries} times by the fourth retry"
        );
        assert!(
            reports[2..].iter().all(|r| r.discoveries >= 2),
            "from the second retry on, each follows a resolution it asked for: {reports:?}"
        );

        // Past the retries, three more peerless ticks of the ticker's own.
        tokio::time::sleep(Duration::from_secs(200)).await;
        let mut later = Vec::new();
        while let Ok(report) = rx.try_recv() {
            later.push(report);
        }
        looping.abort();
        assert!(later.len() >= 3, "the ticker's own ticks went on: {later:?}");
        assert!(
            later.iter().all(|r| !r.early_retry && r.discoveries == after_retries),
            "a failing resolver is not asked in a loop: {later:?}"
        );
    }

    #[test]
    fn a_contact_ends_on_what_stopped_it() {
        // ADR-175's `ended` label is this decision, so each arm is checked
        // on its own: an untruncated pull ends the contact whatever else is
        // true, a truncated one that would not fit is the budget, and one
        // that would fit pulls again until the ceiling.
        assert_eq!(after_pull(false, true, 1), AfterPull::End(ContactEnd::CaughtUp));
        assert_eq!(
            after_pull(false, false, MAX_PULLS_PER_CONTACT),
            AfterPull::End(ContactEnd::CaughtUp)
        );
        assert_eq!(after_pull(true, false, 1), AfterPull::End(ContactEnd::Budget));
        assert_eq!(
            after_pull(true, false, MAX_PULLS_PER_CONTACT),
            AfterPull::End(ContactEnd::Budget),
            "out of time at the ceiling is still out of time"
        );
        assert_eq!(after_pull(true, true, MAX_PULLS_PER_CONTACT - 1), AfterPull::Again);
        assert_eq!(
            after_pull(true, true, MAX_PULLS_PER_CONTACT),
            AfterPull::End(ContactEnd::Ceiling)
        );
    }

    #[test]
    fn the_slowest_contact_is_the_one_whose_pulls_summed_to_the_most_time() {
        // The tick-overrun warning's `slowest_peer` (ADR-154): the contact a
        // tick's own length is most attributable to, not the first one seen
        // or the one with the single slowest pull.
        let a: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let b: SocketAddr = "127.0.0.1:2".parse().unwrap();

        assert_eq!(
            slower(None, a, Duration::from_millis(5)),
            Some((a, Duration::from_millis(5))),
            "the first contact is the slowest so far by default"
        );

        let after_a = slower(None, a, Duration::from_secs(1));
        assert_eq!(
            slower(after_a, b, Duration::from_millis(1)),
            after_a,
            "a faster contact does not displace a slower one already recorded"
        );
        assert_eq!(
            slower(after_a, b, Duration::from_secs(2)),
            Some((b, Duration::from_secs(2))),
            "a slower contact does displace it"
        );

        // A tie keeps the earlier contact rather than churning on equal
        // times: `slower` is called once per contact end, in the order they
        // ended, so keeping `current` on a tie is what makes the result the
        // *first* of equally slow contacts, not an arbitrary one.
        assert_eq!(
            slower(Some((a, Duration::from_secs(1))), b, Duration::from_secs(1)),
            Some((a, Duration::from_secs(1))),
            "a tie keeps the contact already recorded"
        );
    }

    #[test]
    fn an_entry_stamped_ahead_is_counted_and_not_observed_as_a_wait() {
        // ADR-175: a wait that would be negative is clock skew, and folding
        // it into the histogram as zero would read as an entry that arrived
        // at once. It is counted apart instead, and a pull that carried
        // nothing this node lacked is neither.
        let pull = |oldest_lacked| kimmy_storage::PullTiming {
            entries: 3,
            oldest_lacked,
            ..Default::default()
        };
        let mut report = PullReport::default();
        report.pulled(&pull(Some(kimmy_storage::EntryWait::at(1_000, 900))));
        report.pulled(&pull(None));
        report.pulled(&pull(Some(kimmy_storage::EntryWait::at(1_000, 3_500))));

        assert_eq!(report.entry_wait_ahead, 1, "{report:?}");
        assert_eq!(report.entry_wait.count, 1, "only the real wait is observed: {report:?}");
        assert_eq!(report.entry_wait.sum_us, 2_500_000, "{report:?}");
        assert_eq!(report.serve.count, 3, "every pull is a pull, whatever it carried: {report:?}");
        assert_eq!(report.entries, 9, "{report:?}");
    }

    #[tokio::test]
    async fn resolution_drops_this_node() {
        // Kubernetes headless DNS returns every pod, including the one asking.
        let local: SocketAddr = "127.0.0.1:7900".parse().unwrap();
        let other: SocketAddr = "127.0.0.1:7901".parse().unwrap();
        let seeds = vec![SeedSource::Static(vec![local, other])];

        let peers = resolve(&seeds, local).await;

        assert_eq!(peers, BTreeSet::from([other]), "a node must not sync with itself");
    }

    /// A name server on loopback that reads every query and answers none, or,
    /// when `answer_nxdomain`, answers every one NXDOMAIN. Set as the process's
    /// test name server for as long as the returned guard lives.
    async fn test_name_server(
        answer_nxdomain: bool,
    ) -> (tokio::sync::MutexGuard<'static, ()>, tokio::task::JoinHandle<()>) {
        use hickory_resolver::proto::op::{Message, ResponseCode};
        let only = crate::discovery::TEST_DNS_LOCK.lock().await;
        let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        crate::discovery::set_test_dns_server(Some(socket.local_addr().unwrap()));
        let task = tokio::spawn(async move {
            let mut buf = vec![0u8; 1024];
            while let Ok((len, from)) = socket.recv_from(&mut buf).await {
                if !answer_nxdomain {
                    continue;
                }
                let Ok(request) = Message::from_vec(&buf[..len]) else {
                    continue;
                };
                let mut response = Message::response(request.id, request.op_code);
                if let Some(query) = request.queries.first() {
                    response.add_query(query.clone());
                }
                response.metadata.response_code = ResponseCode::NXDomain;
                response.metadata.recursion_available = true;
                response.metadata.recursion_desired = request.metadata.recursion_desired;
                if let Ok(bytes) = response.to_vec() {
                    let _ = socket.send_to(&bytes, from).await;
                }
            }
        });
        (only, task)
    }

    #[tokio::test]
    async fn an_unresolvable_seed_does_not_lose_the_others() {
        // One bad DNS name must not blind a node to every peer it can reach.
        // Against a name server of the test's own, so the host's resolver is
        // not what decides how long a name that does not exist takes to fail.
        let (_only, server) = test_name_server(true).await;
        let good: SocketAddr = "127.0.0.1:7901".parse().unwrap();
        let seeds = vec![
            SeedSource::Dns { name: "no-such-host.invalid".into(), port: 7900 },
            SeedSource::Static(vec![good]),
        ];

        let peers = resolve(&seeds, "127.0.0.1:7900".parse().unwrap()).await;
        crate::discovery::set_test_dns_server(None);
        server.abort();

        assert!(peers.contains(&good));
    }

    #[tokio::test(start_paused = true)]
    async fn seeds_nobody_answers_share_one_bound_and_do_not_add_up() {
        // Two `dns:` seeds at a resolver that drops every query. Resolved one
        // after the other they would take the bound twice, and a discovery tick
        // would wait that long for peers it was never going to find. The clock is
        // the runtime's, paused: it moves when nothing else can.
        let (_only, server) = test_name_server(false).await;
        let good: SocketAddr = "127.0.0.1:7901".parse().unwrap();
        let seeds = vec![
            SeedSource::Dns { name: "a.hung.test".into(), port: 7900 },
            SeedSource::Kubernetes { name: "b.hung.test".into(), port: 7900 },
            SeedSource::Static(vec![good]),
        ];

        let started = tokio::time::Instant::now();
        let peers = resolve(&seeds, "127.0.0.1:7900".parse().unwrap()).await;
        let took = started.elapsed();
        crate::discovery::set_test_dns_server(None);
        server.abort();

        let bound = crate::discovery::SEED_LOOKUP_FLOOR;
        assert_eq!(peers, BTreeSet::from([good]), "the seed that answers is not lost");
        assert!(took >= bound, "each hung seed waited out its bound: {took:?}");
        assert!(
            took < bound * 3 / 2,
            "and the two waited together, not one after the other: {took:?}"
        );
    }

    #[tokio::test]
    async fn duplicate_addresses_are_collapsed() {
        // Overlapping seed sources are normal; syncing twice per round is not.
        let a: SocketAddr = "127.0.0.1:7901".parse().unwrap();
        let seeds = vec![SeedSource::Static(vec![a]), SeedSource::Static(vec![a])];

        let peers = resolve(&seeds, "127.0.0.1:7900".parse().unwrap()).await;

        assert_eq!(peers.len(), 1);
    }

    /// The fanout scaling defect, composed the way the real loop composes
    /// it: `PeerHealth::select`'s own rotation feeding `DivergenceTracker`,
    /// not a hand-written stand-in for either. `DivergenceTracker`'s unit
    /// tests already pin that it confirms across non-adjacent contacts in
    /// isolation; this is the piece that pins the *other* half actually
    /// produces contacts shaped that way at a cluster size the default
    /// fanout cannot cover in one pass, so a future change to either
    /// `select`'s rotation policy or the tracker's keying cannot silently
    /// re-break the composition while each component's own tests stay
    /// green.
    #[test]
    fn a_peer_confirms_despite_a_fanout_smaller_than_the_cluster() {
        use std::collections::HashMap;

        let peers: BTreeSet<SocketAddr> =
            (0..8).map(|i| format!("127.0.0.1:{}", 7900 + i).parse().unwrap()).collect();
        // Stands in for the handshake's introduction in the real protocol,
        // which is where a `SocketAddr` and a `NodeId` are actually paired.
        let ids: HashMap<SocketAddr, NodeId> = peers
            .iter()
            .enumerate()
            .map(|(i, &addr)| (addr, NodeId::from_bytes((i as u128).to_be_bytes())))
            .collect();
        // Past the sixth of eight peers at the default fanout of 3 -- two
        // ticks in a row cannot possibly both reach it by round-robin alone.
        let divergent_peer = *peers.iter().nth(5).unwrap();
        let divergent_collection = kimmy_core::CollectionId(1);

        let mut health = PeerHealth::new(DEFAULT_FANOUT, Duration::from_secs(5));
        let mut tracker = kimmy_storage::DivergenceTracker::new();
        let now = Instant::now();

        for _ in 0..40 {
            for addr in health.select(&peers, now) {
                health.succeeded(addr);
                let existence = if addr == divergent_peer {
                    BTreeSet::from([divergent_collection])
                } else {
                    BTreeSet::new()
                };
                let findings = kimmy_storage::DivergenceFindings { existence, count: None };
                tracker.observe(ids[&addr], findings);
            }
            if tracker.confirmed_count() > 0 {
                break;
            }
        }
        assert_eq!(tracker.confirmed_count(), 1, "confirms at 8 peers despite fanout 3");
    }

    /// Defect 6's sweep introduced a regression of its own: a transient
    /// failure to read this node's own collections must not be handed to
    /// `advance_probe` as an empty set, or it silently discards every live
    /// count finding on the strength of an error rather than a fact.
    #[test]
    fn a_read_failure_leaves_confirmed_count_findings_untouched() {
        let mut tracker = kimmy_storage::DivergenceTracker::new();
        let p = NodeId::from_bytes(1u128.to_be_bytes());
        let mismatched = kimmy_storage::DivergenceFindings {
            existence: BTreeSet::new(),
            count: Some((kimmy_core::CollectionId(7), true)),
        };
        tracker.observe(p, mismatched.clone());
        tracker.observe(p, mismatched);
        assert_eq!(tracker.confirmed_count(), 1, "confirmed before the read failure");

        // Stands in for `engine.all_collection_ids()` failing this tick —
        // not for it succeeding with nothing in it.
        let failed: Result<BTreeSet<kimmy_core::CollectionId>, &str> = Err("transient");
        let probe = advance_probe_on(&mut tracker, failed);

        assert_eq!(probe, None, "nothing to probe when the read itself failed");
        assert_eq!(
            tracker.confirmed_count(),
            1,
            "a read failure must not be read as \"this node holds nothing\""
        );
    }

    /// The margin the drain's budget is spent against (ADR-157): a tick
    /// starts another pull only when the pull before it would have fitted
    /// in the time left, so a tick that saturates its budget stops short of
    /// its own period rather than one whole pull past it.
    ///
    /// Deciding on "is there any time left at all" instead makes every tick
    /// that saturates its budget end *after* `tick_started + sync_interval`,
    /// which fires ADR-154's overrun warning on every one of them — one line
    /// per tick for the whole of a backlog, in place of the one line per
    /// stall that warning was written to be, and in exactly the condition
    /// draining exists to clear. Measured at 0.07 s to 2.33 s past a
    /// two-second interval, on every saturated tick.
    #[test]
    fn a_pull_is_started_only_when_the_pull_before_it_would_have_fitted() {
        let outcome = kimmy_storage::SyncOutcome::default();
        let mut contact = Contact::new("127.0.0.1:7900".parse().unwrap());
        let now = Instant::now();

        // Nothing measured yet. The first pull of a contact is not decided
        // here — the tick always makes it — so this only says a contact
        // with no measurement is not held back by one.
        assert!(contact.fits_before(now + Duration::from_millis(50)));
        assert!(!contact.fits_before(now), "no budget left, no pull");

        contact.pulled(&outcome, Duration::from_millis(400));
        assert!(
            contact.fits_before(now + Duration::from_millis(900)),
            "a pull's worth of budget and more to spare"
        );
        assert!(
            !contact.fits_before(now + Duration::from_millis(300)),
            "less budget than the pull before it took"
        );

        // The slowest pull of the contact, not the last: a drain's pulls are
        // a full batch each, so one quick one must not talk the tick into a
        // slow one.
        contact.pulled(&outcome, Duration::from_millis(10));
        assert!(!contact.fits_before(now + Duration::from_millis(300)));
    }

    /// A tick that overran is followed by *one* tick at once — the one that
    /// was already due — and then by the next a full interval later, not by
    /// a burst of every tick it missed (ADR-154). Under paused time the
    /// runtime advances the clock to the next due tick when nothing else
    /// can run, so "how long until the next tick" is the elapsed time around
    /// the await: nothing for the due one, one interval for the one after
    /// it, where tokio's default would give nothing 720 times over.
    #[tokio::test(start_paused = true)]
    async fn a_tick_that_overran_is_followed_by_the_next_a_full_interval_later() {
        let period = Duration::from_secs(5);
        let mut sync = ticker(period);
        sync.tick().await; // the first tick fires at once

        // The tick's work took an hour: 720 ticks fell due while it ran.
        tokio::time::advance(Duration::from_secs(3_600)).await;

        let before = tokio::time::Instant::now();
        sync.tick().await;
        assert_eq!(before.elapsed(), Duration::ZERO, "the tick that was due fires at once");
        let before = tokio::time::Instant::now();
        sync.tick().await;
        assert_eq!(
            before.elapsed(),
            period,
            "the one after it is a full interval later: no burst of the 719 others"
        );
        let before = tokio::time::Instant::now();
        sync.tick().await;
        assert_eq!(before.elapsed(), period, "and the spacing holds from there");
    }

    /// The age the reader computes from what the report carries (ADR-145,
    /// ADR-154): absent before any check has run, rising through ticks in
    /// which every round failed — nothing touches the clock on a failed
    /// round — and back to zero the moment a check runs. The report carries
    /// the instant; the age is a subtraction against whatever clock reads
    /// it, which is why it also rises through a tick that never ends.
    #[test]
    fn the_check_age_is_absent_then_rises_through_failed_rounds_and_resets_on_a_check() {
        let mut last = LastCheck::default();
        let t0 = Instant::now();
        assert_eq!(last.at(), None, "nothing has run, so there is no instant to carry");
        assert_eq!(last.age(t0), None, "nothing has run, so nothing is old");

        last.ran(t0);
        assert_eq!(last.at(), Some(t0), "the report carries the instant itself");
        assert_eq!(last.age(t0), Some(Duration::ZERO));

        // Three ticks of failed rounds: the `Err` arm never calls `ran`, so
        // the age is simply the clock.
        let t1 = t0 + Duration::from_secs(5);
        let t2 = t0 + Duration::from_secs(10);
        let t3 = t0 + Duration::from_secs(15);
        assert_eq!(last.age(t1), Some(Duration::from_secs(5)));
        assert_eq!(last.age(t2), Some(Duration::from_secs(10)));
        assert_eq!(last.age(t3), Some(Duration::from_secs(15)), "rises with the wedge");

        last.ran(t3);
        assert_eq!(last.age(t3), Some(Duration::ZERO), "a check resets it");
        assert_eq!(last.age(t3 + Duration::from_secs(2)), Some(Duration::from_secs(2)));
    }

    /// ADR-187 at the loop: the instant a report carries for the replication
    /// writer's age is a **completed round**, never a tick. A tick in which
    /// every round failed still reports, and an age reset there would read
    /// fresh on a member that has not measured its lag since it started.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn only_a_completed_round_is_progress_and_a_failed_one_is_not() {
        const SECRET: &str = "a-loop-test-secret";
        async fn ticks(
            engine: &Arc<Engine>,
            peer: std::net::SocketAddr,
            n: usize,
        ) -> Vec<RoundReport> {
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
            let local = "127.0.0.1:1".parse().unwrap();
            let mut config =
                ReplicationConfig::new(vec![SeedSource::Static(vec![peer])], SECRET.into(), local);
            config.sync_interval = Duration::from_millis(100);
            config.discovery_interval = Duration::from_millis(100);
            config.on_round = Some(Arc::new(move |report| {
                let _ = tx.send(report);
            }));
            let looping = tokio::spawn(replicate(Arc::clone(engine), config));
            let mut seen = Vec::new();
            while seen.len() < n {
                let report = tokio::time::timeout(Duration::from_secs(20), rx.recv()).await;
                seen.push(report.expect("the loop ticks").expect("the loop is running"));
            }
            looping.abort();
            seen
        }
        let dir = tempfile::tempdir().unwrap();
        let here = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());

        // A peer nobody answers for: bound and released, so a connect fails.
        let dead =
            tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap();
        let failing = ticks(&here, dead, 3).await;
        assert!(failing.iter().any(|r| r.failed > 0), "the rounds failed: {failing:?}");
        assert!(
            failing.iter().all(|r| r.last_completed_round.is_none()),
            "a failed round is not progress: {failing:?}"
        );

        let peer_dir = tempfile::tempdir().unwrap();
        let peer = Arc::new(Engine::open(&peer_dir.path().join("kimmy.redb")).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(crate::transport::serve(peer, listener, SECRET.into()));
        let before = Instant::now();
        let working = ticks(&here, addr, 3).await;
        assert!(
            working.iter().any(|r| r.last_completed_round.is_some_and(|at| at >= before)),
            "a round that completed is: {working:?}"
        );
    }

    /// ADR-177 at the loop: a round that fails after its apply committed
    /// still reports what the apply refused. The receiver holds a definition
    /// it cannot arbitrate against the sender's, so the sender's create is
    /// refused; the round against the sender then fails right after its
    /// apply. The refusal must reach the round report once, and the failure
    /// must too.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_round_that_fails_after_its_apply_still_reports_what_the_apply_refused() {
        const SECRET: &str = "a-loop-test-secret";
        async fn node() -> (Arc<Engine>, std::net::SocketAddr, tempfile::TempDir) {
            let dir = tempfile::tempdir().unwrap();
            let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(crate::transport::serve(Arc::clone(&engine), listener, SECRET.into()));
            (engine, addr, dir)
        }
        let (a, a_addr, _a_dir) = node().await;
        let (b, b_addr, _b_dir) = node().await;
        let source_dir = tempfile::tempdir().unwrap();
        let source = Engine::open(&source_dir.path().join("kimmy.redb")).unwrap();

        // B holds `by_email` with no creation stamp to arbitrate by; A creates
        // a different `by_email`, which B must refuse.
        source.create_collection("shop", "orders").unwrap();
        source
            .create_index(
                "shop",
                "orders",
                vec![kimmy_core::IndexField::ascending("email")],
                false,
                Some("by_email".into()),
            )
            .unwrap();
        let mut page = source.snapshot_page(None, None).unwrap();
        for state in &mut page.collections {
            for index in &mut state.indexes {
                index.created = None;
            }
        }
        page.documents.clear();
        page.versions = kimmy_core::VersionVector::default();
        b.apply_snapshot_page(
            a.node_id(),
            &mut kimmy_storage::SnapshotProgress::whole_database(),
            &page,
        )
        .unwrap();
        a.create_collection("shop", "orders").unwrap();
        a.create_index(
            "shop",
            "orders",
            vec![kimmy_core::IndexField::ascending("email")],
            true,
            Some("by_email".into()),
        )
        .unwrap();

        let _failing = crate::transport::test_hooks::FailingAfterApply::against(a_addr);
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
        let mut config =
            ReplicationConfig::new(vec![SeedSource::Static(vec![a_addr])], SECRET.into(), b_addr);
        config.sync_interval = Duration::from_millis(100);
        config.discovery_interval = Duration::from_millis(100);
        config.on_round = Some(Arc::new(move |report| {
            let _ = tx.send(report);
        }));
        let looping = tokio::spawn(replicate(Arc::clone(&b), config));

        let mut seen = RoundReport::default();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        while seen.failed == 0 || seen.ddl_refused == 0 {
            // Out of time, the assertions below say which signal never came.
            let Ok(Some(report)) = tokio::time::timeout_at(deadline, rx.recv()).await else {
                break;
            };
            seen.failed += report.failed;
            seen.ddl_refused += report.ddl_refused;
            seen.ddl_applied += report.ddl_applied;
        }
        // A few more ticks: the refusal is not counted again.
        for _ in 0..3 {
            if let Ok(Some(report)) = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await
            {
                seen.ddl_refused += report.ddl_refused;
                seen.ddl_applied += report.ddl_applied;
            }
        }
        looping.abort();

        assert!(seen.failed >= 1, "the round failed after its apply: {seen:?}");
        assert_eq!(seen.ddl_refused, 1, "and its refusal is reported, once: {seen:?}");
        // `kimmy_sync_ddl_applied_total` counts entries applied, not entries
        // received: the collection's creation is an apply, and the refused
        // index is not.
        assert_eq!(seen.ddl_applied, 1, "the collection, not the refused index: {seen:?}");
    }

    /// U1's refusal is nobody's failure even if it surfaces as an error out of a pull: no backoff, no
    /// failed round, nothing counted in `report.failed`, and the next tick pulls again.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_round_that_ends_at_a_clock_stop_is_not_a_failure_and_is_pulled_again() {
        const SECRET: &str = "a-loop-test-secret";
        let a_dir = tempfile::tempdir().unwrap();
        let a = Arc::new(Engine::open(&a_dir.path().join("kimmy.redb")).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a_addr = listener.local_addr().unwrap();
        tokio::spawn(crate::transport::serve(Arc::clone(&a), listener, SECRET.into()));
        let orders = a.create_collection("shop", "orders").unwrap();
        let b_dir = tempfile::tempdir().unwrap();
        let b = Arc::new(Engine::open(&b_dir.path().join("kimmy.redb")).unwrap());
        let b_addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let stopping = crate::transport::test_hooks::ClockStoppingAfterApply::against(b.node_id());
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
        let mut config =
            ReplicationConfig::new(vec![SeedSource::Static(vec![a_addr])], SECRET.into(), b_addr);
        config.sync_interval = Duration::from_millis(100);
        config.discovery_interval = Duration::from_millis(100);
        config.on_round = Some(Arc::new(move |report| {
            let _ = tx.send(report);
        }));
        let looping = tokio::spawn(replicate(Arc::clone(&b), config));

        // Deterministic: one entry is written before each pull that is expected, and the next is written only
        // once the hook has refused the previous one (the first pull needs no write: the creation is there). A pull happens only when the donor is ahead, so each
        // write is exactly one pull; the wait is on that event, with a generous bound only to fail a hang.
        // The donor already holds the collection's creation, so the first pull (and the first refusal) is that.
        for expected in 1..=4usize {
            if expected > 1 {
                a.insert(&orders, bson::doc! { "_id": expected as i64 }).unwrap();
            }
            tokio::time::timeout(Duration::from_secs(30), async {
                while stopping.hits() < expected {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("the next tick pulls again: pull {expected} never came"));
        }
        looping.abort();

        let mut seen = RoundReport::default();
        while let Ok(report) = rx.try_recv() {
            seen.failed += report.failed;
            seen.backing_off = seen.backing_off.max(report.backing_off);
        }
        assert!(
            stopping.hits() >= 4,
            "one refused pull for the creation and for each entry written"
        );
        assert_eq!(seen.failed, 0, "a clock stop is no failed round: {seen:?}");
        assert_eq!(seen.backing_off, 0, "and no peer is backed off for it: {seen:?}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_round_reports_the_schema_changes_its_pulls_applied() {
        // `kimmy_sync_ddl_applied_total{via="pull"}` is this count, summed
        // over rounds: a pull that applies a collection and an index reports
        // two, and later rounds, which find both witnessed, report none.
        const SECRET: &str = "a-loop-test-secret";
        let a_dir = tempfile::tempdir().unwrap();
        let a = Arc::new(Engine::open(&a_dir.path().join("kimmy.redb")).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a_addr = listener.local_addr().unwrap();
        tokio::spawn(crate::transport::serve(Arc::clone(&a), listener, SECRET.into()));
        a.create_collection("shop", "orders").unwrap();
        a.create_index(
            "shop",
            "orders",
            vec![kimmy_core::IndexField::ascending("email")],
            false,
            Some("by_email".into()),
        )
        .unwrap();

        let b_dir = tempfile::tempdir().unwrap();
        let b = Arc::new(Engine::open(&b_dir.path().join("kimmy.redb")).unwrap());
        let b_addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
        let mut config =
            ReplicationConfig::new(vec![SeedSource::Static(vec![a_addr])], SECRET.into(), b_addr);
        config.sync_interval = Duration::from_millis(100);
        config.discovery_interval = Duration::from_millis(100);
        config.on_round = Some(Arc::new(move |report| {
            let _ = tx.send(report);
        }));
        let looping = tokio::spawn(replicate(Arc::clone(&b), config));

        let mut applied = 0;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        while applied < 2 {
            let Ok(Some(report)) = tokio::time::timeout_at(deadline, rx.recv()).await else {
                break;
            };
            applied += report.ddl_applied;
        }
        // A few more ticks: a pull that finds nothing new applies nothing.
        for _ in 0..3 {
            if let Ok(Some(report)) = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await
            {
                applied += report.ddl_applied;
            }
        }
        looping.abort();

        assert_eq!(applied, 2, "the collection and the index, once each");
        assert!(b.get_collection("shop", "orders").is_ok(), "and B holds them");
    }

    /// A whole-database snapshot from one peer, one page applied and the rest to
    /// come, on a fresh engine; and the peer's id.
    fn part_way_through_a_snapshot()
    -> ((Engine, tempfile::TempDir), NodeId, kimmy_storage::SnapshotProgress) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let source_dir = tempfile::tempdir().unwrap();
        let source = Engine::open(&source_dir.path().join("kimmy.redb")).unwrap();
        let orders = source.create_collection("shop", "orders").unwrap();
        let docs: Vec<_> = (0..(kimmy_storage::SNAPSHOT_PAGE as i64 + 20))
            .map(|i| bson::doc! { "_id": i })
            .collect();
        source.insert_many(&orders, docs).unwrap();
        let mut progress = kimmy_storage::SnapshotProgress::whole_database();
        let page = source.snapshot_page(None, None).unwrap();
        engine.apply_snapshot_page(source.node_id(), &mut progress, &page).unwrap();
        assert!(!progress.is_complete() && progress.pages() == 1, "premise: part-way");
        ((engine, dir), source.node_id(), progress)
    }

    fn other_peer_this_member_covers(engine: &Engine) -> [crate::catchup::Reached; 1] {
        [crate::catchup::Reached {
            node: NodeId::from_bytes([4; 16]),
            servable: engine.version_vector().unwrap(),
            witnessed: kimmy_core::VersionVector::new(),
            facts: None,
        }]
    }

    /// A judgement, now, of a tick whose first contact came after every mark made so far.
    fn judge_catch_up(
        catch_up: &crate::catchup::CatchUp,
        engine: &Engine,
        stalls: &PeerStalls,
        members: Option<&Members>,
        reached: &[crate::catchup::Reached],
        expected_members: Option<usize>,
    ) -> crate::catchup::Decision {
        judge_catch_up_at(
            catch_up,
            engine,
            stalls,
            members,
            reached,
            expected_members,
            Instant::now(),
        )
    }

    /// [`judge_catch_up`], judged at `now`.
    fn judge_catch_up_at(
        catch_up: &crate::catchup::CatchUp,
        engine: &Engine,
        stalls: &PeerStalls,
        members: Option<&Members>,
        reached: &[crate::catchup::Reached],
        expected_members: Option<usize>,
        now: Instant,
    ) -> crate::catchup::Decision {
        let since = catch_up.marks_seen();
        judge_catch_up_since(
            catch_up,
            engine,
            stalls,
            members,
            reached,
            expected_members,
            since,
            now,
        )
    }

    /// A snapshot pull from one peer is still under way, and the tick reached only
    /// another, which this member covers, with membership listing the first as
    /// live: it is not cleared, because the snapshot is still to land. Without the
    /// pull, the same tick clears it.
    #[test]
    fn a_pending_snapshot_holds_the_marker_whichever_peer_the_tick_reached() {
        let ((engine, _dir), snapshot_peer, progress) = part_way_through_a_snapshot();
        let reached = other_peer_this_member_covers(&engine);
        let members = Members::default();
        members.insert_for_test("127.0.0.1:7001".parse().unwrap(), snapshot_peer);
        let mut pulling = PeerStalls::new();
        pulling.resume_snapshots(vec![(snapshot_peer, progress)]);

        let marker_dir = tempfile::tempdir().unwrap();
        let held = crate::catchup::CatchUp::open(marker_dir.path(), Duration::from_secs(120));
        held.mark(crate::CatchUpReason::Snapshot).unwrap();
        assert_eq!(
            judge_catch_up(&held, &engine, &pulling, Some(&members), &reached, None),
            crate::catchup::Decision::Kept
        );
        assert!(held.is_set(), "the snapshot is still to land");

        let free_dir = tempfile::tempdir().unwrap();
        let free = crate::catchup::CatchUp::open(free_dir.path(), Duration::from_secs(120));
        free.mark(crate::CatchUpReason::Snapshot).unwrap();
        assert_eq!(
            judge_catch_up(&free, &engine, &PeerStalls::new(), Some(&members), &reached, None),
            crate::catchup::Decision::Cleared("dominance")
        );
    }

    /// Without membership there is no live set, and a cursor for a peer that has
    /// not been reached within the wait (gone, replaced) does not hold the member
    /// for ever; one for a peer reached lately does.
    #[test]
    fn without_membership_a_cursor_for_a_peer_not_reached_lately_does_not_hold_the_marker() {
        let ((engine, _dir), snapshot_peer, progress) = part_way_through_a_snapshot();
        let reached = other_peer_this_member_covers(&engine);
        let mut pulling = PeerStalls::new();
        pulling.resume_snapshots(vec![(snapshot_peer, progress)]);

        // The snapshot's peer has never been reached: its cursor is a ghost.
        let ghost_dir = tempfile::tempdir().unwrap();
        let ghost = crate::catchup::CatchUp::open(ghost_dir.path(), Duration::from_secs(120));
        ghost.mark(crate::CatchUpReason::Snapshot).unwrap();
        assert_eq!(
            judge_catch_up(&ghost, &engine, &pulling, None, &reached, None),
            crate::catchup::Decision::Cleared("dominance")
        );

        // The same tick also reached the snapshot's peer: its pull is real.
        let real_dir = tempfile::tempdir().unwrap();
        let real = crate::catchup::CatchUp::open(real_dir.path(), Duration::from_secs(120));
        real.mark(crate::CatchUpReason::Snapshot).unwrap();
        let both = [
            reached[0].clone(),
            crate::catchup::Reached {
                node: snapshot_peer,
                servable: kimmy_core::VersionVector::new(),
                witnessed: kimmy_core::VersionVector::new(),
                facts: None,
            },
        ];
        assert_eq!(
            judge_catch_up(&real, &engine, &pulling, None, &both, None),
            crate::catchup::Decision::Kept
        );
    }

    /// a snapshot pull recorded with a member the live list lacks is forgotten, in memory and in storage, once the member has been
    /// absent for the grace without a break; the retention pass keeps every options row while a pull is recorded, so a pull of a member that has gone
    /// must not stay. (i) absent for less than the grace: kept. (ii) absent for the grace: forgotten. (iii) listed again before the grace: the clock
    /// starts again. (iv) no member list, or an empty one: nothing is judged, and no clock runs. Mutants: no grace (forgotten when first seen
    /// absent); the empty-list guard removed; the clock not reset when the peer is listed again.
    #[test]
    fn a_pull_recorded_with_a_member_the_list_lacks_is_forgotten_after_the_grace_and_not_before() {
        let ((engine, _dir), peer, progress) = part_way_through_a_snapshot();
        let other = NodeId::from_bytes([9; 16]);
        let others = BTreeSet::from([other]);
        let both = BTreeSet::from([peer, other]);
        let mut stalls = PeerStalls::new();
        stalls.resume_snapshots(vec![(peer, progress)]);
        let recorded = || engine.snapshots_to_resume().unwrap().len();
        let held = |stalls: &PeerStalls| stalls.pulls_held_for_test().contains(&peer);
        let at = |stalls: &mut PeerStalls, secs: u64| {
            stalls.set_repair_clock(Duration::from_secs(secs), Duration::from_secs(5));
        };
        let grace = crate::transport::MEMBER_GRACE.as_secs();
        assert_eq!(recorded(), 1, "premise: the pull is recorded");
        assert!(held(&stalls), "premise: and held in memory");

        // (iv) no list, and an empty one, however long: nothing is judged
        for (n, live) in [None, Some(BTreeSet::new())].iter().enumerate() {
            at(&mut stalls, 1000 * (n as u64 + 1) * grace);
            forget_pulls_of_unlisted_peers(&engine, &mut stalls, live.as_ref());
            assert_eq!((recorded(), held(&stalls)), (1, true), "no member list judges nothing");
        }
        // the list appears, without the peer: the clock starts at this tick, not before
        let start = 5000 * grace;
        at(&mut stalls, start);
        forget_pulls_of_unlisted_peers(&engine, &mut stalls, Some(&others));
        assert_eq!(recorded(), 1, "the first tick that lacks the peer forgets nothing");
        // (i) less than the grace
        at(&mut stalls, start + grace - 1);
        forget_pulls_of_unlisted_peers(&engine, &mut stalls, Some(&others));
        assert_eq!((recorded(), held(&stalls)), (1, true), "absent for less than the grace");
        // (iii) listed again, and absent again: the clock starts again
        at(&mut stalls, start + grace);
        forget_pulls_of_unlisted_peers(&engine, &mut stalls, Some(&both));
        at(&mut stalls, start + grace + 10);
        forget_pulls_of_unlisted_peers(&engine, &mut stalls, Some(&others));
        at(&mut stalls, start + 2 * grace + 9);
        forget_pulls_of_unlisted_peers(&engine, &mut stalls, Some(&others));
        assert_eq!(
            (recorded(), held(&stalls)),
            (1, true),
            "listed in between: the grace runs from the first tick that lacked the peer after it"
        );
        // (ii) the grace passes without a break
        at(&mut stalls, start + 2 * grace + 10);
        forget_pulls_of_unlisted_peers(&engine, &mut stalls, Some(&others));
        assert_eq!((recorded(), held(&stalls)), (0, false), "forgotten, stored and held");
    }

    /// a pull recorded with a member that is listed is never judged, whatever the clock says. Mutant: the pulls of listed members judged.
    #[test]
    fn a_pull_recorded_with_a_listed_member_is_never_forgotten_whatever_the_clock_says() {
        let ((engine, _dir), peer, progress) = part_way_through_a_snapshot();
        let mut stalls = PeerStalls::new();
        stalls.resume_snapshots(vec![(peer, progress)]);
        let live = BTreeSet::from([peer, NodeId::from_bytes([9; 16])]);
        let grace = crate::transport::MEMBER_GRACE.as_secs();
        for tick in 0..4u64 {
            stalls.set_repair_clock(Duration::from_secs(tick * 10 * grace), Duration::from_secs(5));
            forget_pulls_of_unlisted_peers(&engine, &mut stalls, Some(&live));
        }
        assert_eq!(engine.snapshots_to_resume().unwrap().len(), 1, "a listed member's pull stays");
        assert!(stalls.pulls_held_for_test().contains(&peer), "in memory too");
    }

    /// A woken pull runs on the loop's next turn, once: the first poll is ready, with no timer in it, and the next is the
    /// ticker's again.
    #[tokio::test]
    async fn a_pull_asked_for_is_ready_at_once_and_only_once() {
        let mut ticker = tokio::time::interval(Duration::from_secs(3600));
        ticker.tick().await;
        let mut now = true;
        let mut polled = |now: &mut bool| {
            let mut turn = std::pin::pin!(tick_or_now(&mut ticker, now));
            let mut context = std::task::Context::from_waker(std::task::Waker::noop());
            turn.as_mut().poll(&mut context).is_ready()
        };
        assert!(polled(&mut now), "ready the first time it is polled");
        assert!(!now, "and taken");
        assert!(!polled(&mut now), "the periodic round keeps its own schedule");
    }

    /// The count a judgement is held to is read ahead of the tick's first contact, once, and
    /// handed to the judgement: read any later, it would take in the marks made while the tick
    /// was reading what it is judged on. A guard on the source text.
    #[test]
    fn the_tick_reads_the_marks_ahead_of_its_first_contact() {
        let source = include_str!("peers.rs");
        let production = source.split("\n#[cfg(test)]\nmod tests {").next().unwrap();
        let from = &production[production.find("pub async fn replicate(").expect("replicate")..];
        let body = &from[..from.find("\n}\n").expect("the end of replicate")];
        let dense: String = body.split_whitespace().collect();
        let read = dense
            .find("letmarks_before=config.catch_up.as_ref().map(|catch_up|catch_up.marks_seen());")
            .expect("the count is read for the tick");
        let tick = dense.find("()=tick_or_now(&mutsync,&mutpull_now)=>").expect("the tick's arm");
        assert!(tick < read, "read by each tick, and not once ahead of the loop");
        let contact = dense.find("dial_for_round(").expect("the tick's first contact");
        assert!(read < contact, "read ahead of the first contact");
        // What follows the call's own name and parenthesis: the name holds `since`.
        let call = "judge_catch_up_since(";
        let after = &dense[dense.find(call).expect("the judgement takes it") + call.len()..];
        let arguments = &after[..after.find(");").expect("the end of the call")];
        assert!(arguments.contains("marks_before,"), "the judgement is handed it: {arguments}");
        assert_eq!(dense.matches("marks_seen()").count(), 1, "read once");
    }

    /// The end of every contact is recorded at one point, ahead of the match on what it came
    /// to, which several ends leave by arms of their own (ADR-202). A guard on the source text.
    #[test]
    fn the_tick_records_each_contacts_end_ahead_of_the_match() {
        let source = include_str!("peers.rs");
        let production = source.split("\n#[cfg(test)]\nmod tests {").next().unwrap();
        let from = &production[production.find("pub async fn replicate(").expect("replicate")..];
        let body = &from[..from.find("\n}\n").expect("the end of replicate")];
        let dense: String = body.split_whitespace().collect();
        let call = "stalls.round_ended(";
        let at = dense.find(call).expect("the contact's end is recorded");
        let matched = dense.find("matchpulled{").expect("the match on the contact's end");
        assert!(at < matched, "ahead of the match");
        assert_eq!(dense.matches(call).count(), 1, "at one point");
        let after = &dense[at + call.len()..];
        let arguments = &after[..after.find(");").expect("the end of the call")];
        assert_eq!(arguments.trim_end_matches(','), "peer,config.members.as_ref(),&pulled");
    }

    /// the replication tick forgets the pulls of members the live list has lacked for the grace. A source guard: the call stands in `replicate`,
    /// before the definition of the function. Mutant: the call removed.
    #[test]
    fn the_tick_forgets_the_pulls_of_unlisted_members() {
        let source = include_str!("peers.rs");
        let production = source.split("\n#[cfg(test)]\nmod tests {").next().unwrap();
        let start = production.find("pub async fn replicate(").expect("replicate");
        let def = production.find("fn forget_pulls_of_unlisted_peers(").expect("the function");
        assert!(start < def, "the function is defined after the loop");
        assert_eq!(
            production[start..def].matches("forget_pulls_of_unlisted_peers(").count(),
            1,
            "the tick calls it once"
        );
    }

    /// The tick's judgement is what settles the replay: the members SWIM lists live
    /// and the peers reached are the ones the floor waits on, and the floor goes
    /// only once every one of them has answered.
    #[test]
    fn the_judgement_settles_the_replay_floor_once_every_member_that_can_answer_has() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let marker_dir = tempfile::tempdir().unwrap();
        let catch_up = crate::catchup::CatchUp::open(marker_dir.path(), Duration::from_secs(120));
        catch_up.arm_replay(kimmy_core::Hlc::new(50, 0), None).unwrap();
        let on_disk = || crate::catchup::replay_floor_on_disk(marker_dir.path());
        assert_eq!(on_disk(), Some(kimmy_core::Hlc::new(50, 0)));

        // SWIM lists a member no tick has reached; the one reached has answered.
        let reached = other_peer_this_member_covers(&engine);
        let listed = NodeId::from_bytes([5; 16]);
        let members = Members::default();
        members.insert_for_test("127.0.0.1:7005".parse().unwrap(), listed);
        catch_up.replay_finished(reached[0].node);
        judge_catch_up(&catch_up, &engine, &PeerStalls::new(), Some(&members), &reached, None);
        assert!(
            catch_up.replay_armed() && on_disk().is_some(),
            "the listed member has not answered"
        );

        catch_up.replay_finished(listed);
        judge_catch_up(&catch_up, &engine, &PeerStalls::new(), Some(&members), &reached, None);
        assert!(
            !catch_up.replay_armed() && on_disk().is_none(),
            "every member that can answer has"
        );
    }

    /// A member that owes the replay and is missing from SWIM's live set for one
    /// tick (a short network cut, or its own restart) settles nothing: the replay
    /// stays armed, the floor stays on disk, the marker stays set, and the next
    /// round with it asks the replay (the transport asks while the replay is
    /// armed and the peer has not answered).
    #[test]
    fn one_tick_with_an_owing_member_missing_from_the_live_set_settles_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let marker_dir = tempfile::tempdir().unwrap();
        crate::catchup::write_marker(marker_dir.path(), crate::CatchUpReason::Restored).unwrap();
        let catch_up = crate::catchup::CatchUp::open(marker_dir.path(), Duration::from_secs(120));
        catch_up.arm_replay(kimmy_core::Hlc::new(50, 0), None).unwrap();
        let on_disk = || crate::catchup::replay_floor_on_disk(marker_dir.path());

        // B is reached every tick and has answered; C is live and owes.
        let reached = other_peer_this_member_covers(&engine);
        let owing = NodeId::from_bytes([5; 16]);
        let owing_addr: SocketAddr = "127.0.0.1:7005".parse().unwrap();
        let members = Members::default();
        members.insert_for_test("127.0.0.1:7004".parse().unwrap(), reached[0].node);
        members.insert_for_test(owing_addr, owing);
        catch_up.replay_finished(reached[0].node);
        assert_eq!(
            judge_catch_up(&catch_up, &engine, &PeerStalls::new(), Some(&members), &reached, None),
            crate::catchup::Decision::Kept,
            "C owes the replay"
        );

        // One tick on which SWIM has C down.
        members.remove_for_test(&owing_addr);
        judge_catch_up(&catch_up, &engine, &PeerStalls::new(), Some(&members), &reached, None);
        members.insert_for_test(owing_addr, owing);

        assert!(catch_up.replay_armed(), "the replay is still armed");
        assert!(on_disk().is_some(), "the floor is still on disk");
        assert!(!catch_up.replay_answered(owing), "so the next round with C asks it");
        assert!(catch_up.is_set(), "and the marker did not clear while C owes");
    }

    /// A member that has gone for good keeps its id in every vector for ever. It
    /// holds nothing a live peer cannot also serve, so the floor waits on it only
    /// for the start-race guard's window (ADR-212), a wait after the first
    /// contact, in case it is a member not listed yet: not for ever, which would
    /// keep the floor until it fell below every peer's horizon.
    #[test]
    fn an_origin_only_named_in_a_vector_holds_the_floor_only_for_the_guard_window() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let marker_dir = tempfile::tempdir().unwrap();
        let catch_up = crate::catchup::CatchUp::open(marker_dir.path(), Duration::from_secs(120));
        let t0 = Instant::now();
        catch_up.arm_replay_at(kimmy_core::Hlc::new(50, 0), None, t0).unwrap();

        let departed =
            kimmy_core::Origin::new(NodeId::from_bytes([7; 16]), kimmy_core::Epoch::ZERO);
        let mut servable = engine.version_vector().unwrap();
        servable.insert(departed, kimmy_core::Hlc::new(10, 0));
        let peer = NodeId::from_bytes([4; 16]);
        let reached = [crate::catchup::Reached {
            node: peer,
            servable,
            witnessed: kimmy_core::VersionVector::new(),
            facts: None,
        }];
        catch_up.replay_finished(peer);
        judge_catch_up_at(&catch_up, &engine, &PeerStalls::new(), None, &reached, None, t0);
        assert!(catch_up.replay_armed(), "within the window the departed origin holds it");
        assert!(crate::catchup::replay_floor_on_disk(marker_dir.path()).is_some());
        let after = t0 + Duration::from_secs(120);
        judge_catch_up_at(&catch_up, &engine, &PeerStalls::new(), None, &reached, None, after);
        assert!(!catch_up.replay_armed(), "and not past it");
        assert_eq!(crate::catchup::replay_floor_on_disk(marker_dir.path()), None);
    }
}

/// What a test of a fold logs on its thread: one global subscriber for the
/// module's tests, so a callsite first hit by another test thread is not cached
/// as unwanted.
#[cfg(test)]
pub(crate) mod fold_logs {
    use std::cell::RefCell;
    use std::io::Write;
    use std::sync::Once;

    thread_local! {
        static CAPTURE: RefCell<Option<Vec<u8>>> = const { RefCell::new(None) };
    }

    struct Sink;

    impl Write for Sink {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            CAPTURE.with(|c| {
                if let Some(out) = c.borrow_mut().as_mut() {
                    out.extend_from_slice(buf);
                }
            });
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// What `body` logs on this thread: one global subscriber, so a callsite
    /// first hit by another test thread is not cached as unwanted.
    pub(crate) fn logs_of(body: impl FnOnce()) -> String {
        static ONCE: Once = Once::new();
        ONCE.call_once(|| {
            let subscriber =
                tracing_subscriber::fmt().with_writer(|| Sink).with_ansi(false).finish();
            tracing::subscriber::set_global_default(subscriber).expect("one global subscriber");
        });
        CAPTURE.with(|c| *c.borrow_mut() = Some(Vec::new()));
        body();
        CAPTURE.with(|c| String::from_utf8(c.borrow_mut().take().unwrap_or_default()).unwrap())
    }
}

/// The fold of a contact's cut-digest round, through the same function the loop
/// calls, with a real engine behind the self-check.
#[cfg(test)]
mod digest_fold_tests {
    use bson::doc;
    use kimmy_core::CollectionId;
    use kimmy_storage::{
        Defer, DigestAnswered, DigestOutcome, DigestRound, DigestVerdict, DivergenceTracker,
    };

    use super::fold_logs::logs_of;
    use super::*;

    struct Fixture {
        engine: Engine,
        collection: CollectionId,
        tracker: DivergenceTracker,
        state: DigestState,
        stalls: PeerStalls,
        report: RoundReport,
        node: NodeId,
        peer: SocketAddr,
        _dir: tempfile::TempDir,
    }

    fn fixture() -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let coll = engine.create_collection("shop", "orders").unwrap();
        for i in 0..5i64 {
            engine.insert(&coll, doc! { "_id": i }).unwrap();
        }
        Fixture {
            engine,
            collection: coll.id,
            tracker: DivergenceTracker::default(),
            state: DigestState::default(),
            stalls: PeerStalls::new(),
            report: RoundReport::default(),
            node: NodeId::from_bytes([3; 16]),
            peer: "127.0.0.1:9".parse().unwrap(),
            _dir: dir,
        }
    }

    impl Fixture {
        fn fold(&mut self, round: DigestRound) -> String {
            let Fixture { engine, tracker, state, stalls, report, node, peer, .. } = self;
            logs_of(|| {
                fold_digest_round(engine, tracker, state, stalls, *node, *peer, round, report)
            })
        }

        fn mismatch(&self) -> DigestRound {
            let mut round = DigestRound::new(DigestAnswered::Answered);
            round.verdicts.push(DigestVerdict {
                collection: self.collection,
                outcome: DigestOutcome::Compared { equal: false, mine: 1, theirs: 2 },
            });
            round
        }

        fn equal(&self) -> DigestRound {
            let mut round = DigestRound::new(DigestAnswered::Answered);
            round.verdicts.push(DigestVerdict {
                collection: self.collection,
                outcome: DigestOutcome::Compared { equal: true, mine: 1, theirs: 1 },
            });
            round
        }
    }

    fn warns(logs: &str) -> usize {
        logs.matches("the cut digest of a collection differs").count()
    }

    /// A mismatch seen on two compared contacts is a finding: both gauges move,
    /// one WARN says so, and nothing is planned from it.
    #[test]
    fn a_confirmed_digest_finding_moves_both_gauges_warns_once_and_plans_nothing() {
        let mut f = fixture();
        let first = f.fold(f.mismatch());
        assert_eq!(warns(&first), 0, "one mismatch is not yet a finding: {first}");
        assert_eq!(f.tracker.digest_confirmed_count(), 0);
        let second = f.fold(f.mismatch());
        assert_eq!(warns(&second), 1, "{second}");
        assert!(second.contains("WARN"), "{second}");
        assert_eq!(f.tracker.digest_confirmed_count(), 1);
        assert_eq!(f.tracker.confirmed_count(), 1, "the gauge both halves feed");
        assert!(f.tracker.confirmed_against(f.node).is_empty(), "a repair would be planned");
        assert_eq!(f.report.digest_compared, 2);
        // Still confirmed, a minute later: not logged again.
        let third = f.fold(f.mismatch());
        assert_eq!(warns(&third), 0, "the same finding is logged once per ten minutes: {third}");
        assert_eq!(f.tracker.digest_confirmed_count(), 1);
    }

    /// The count finding the gate suspended (its latest probe deferred, ADR-168) keeps
    /// `kimmy_sync_divergent_collections` lit for as long as this member takes writes; a
    /// cut digest of the same peer and collection that compares equal quiets it, through
    /// the fold the loop runs: the gauge clears, nothing is planned, and the cooldown of
    /// its repair is still held.
    #[test]
    fn a_compared_equal_digest_round_quiets_the_suspended_count_finding() {
        let mut f = fixture();
        let (node, id) = (f.node, f.collection);
        let mismatched = kimmy_storage::DivergenceFindings {
            existence: BTreeSet::new(),
            count: Some((id, true)),
        };
        f.tracker.observe(node, mismatched.clone());
        f.tracker.observe(node, mismatched);
        f.tracker.observe_count_deferred(node, id);
        assert_eq!(f.tracker.confirmed_count(), 1, "premise: suspended, and still lit");
        assert!(f.tracker.confirmed_against(node).is_empty(), "premise: plans nothing");

        // A digest the contact did not compare leaves it.
        f.fold(DigestRound::new(DigestAnswered::Busy));
        assert_eq!(f.tracker.confirmed_count(), 1, "silence is not reconciliation");
        // A mismatch of the digest is not the count finding's evidence either way.
        f.fold(f.mismatch());
        assert_eq!(f.tracker.confirmed_count(), 1);

        f.fold(f.equal());
        assert_eq!(f.tracker.confirmed_count(), 0, "the gauge is no longer lit");
        assert!(f.tracker.confirmed_against(node).is_empty());
        assert_eq!(
            f.tracker.reported_against(node),
            BTreeSet::from([id]),
            "the cooldown of its repair is kept"
        );
    }

    /// The cut an exact mismatch was compared at is kept for the repair its finding plans,
    /// whose progress is counted against it (repair design section 4, R3).
    #[test]
    fn the_cut_of_an_exact_mismatch_is_kept_for_the_repair_it_plans() {
        let mut f = fixture();
        let mut cut = kimmy_core::VersionVector::new();
        cut.insert(
            kimmy_core::Origin::new(NodeId::from_bytes([9; 16]), kimmy_core::Epoch::ZERO),
            kimmy_core::Hlc::new(1_000, 0),
        );
        let mut round = f.mismatch();
        round.cut = cut.clone();
        f.fold(round);
        assert_eq!(f.state.cuts.get(&(f.node, f.collection)), Some(&cut));
    }

    /// With the switch on, the finding says a repair is planned; the old text stays when off.
    #[test]
    fn the_finding_says_a_repair_is_planned_exactly_when_the_switch_is_on() {
        let mut f = fixture();
        f.state.repair_planned = true;
        f.fold(f.mismatch());
        let on = f.fold(f.mismatch());
        assert!(on.contains("a document repair is planned"), "{on}");
        assert!(!on.contains("detect only"), "{on}");
        let mut f = fixture();
        f.fold(f.mismatch());
        let off = f.fold(f.mismatch());
        assert!(off.contains("detect only, no repair is planned"), "{off}");
    }

    /// The first compared digest after a repair's end judges it: a match is effective, a
    /// mismatch is not, and a deferred comparison judges nothing.
    #[test]
    fn the_first_compared_digest_after_a_repair_judges_it() {
        use crate::transport::DigestPlan;
        let finished = |f: &mut Fixture| {
            f.stalls.set_repair_clock(Duration::from_secs(60), Duration::from_secs(300));
            let plan = f.stalls.plan_digest_repair(
                f.node,
                f.collection,
                kimmy_core::VersionVector::default(),
            );
            assert_eq!(plan, DigestPlan::Planned);
            f.stalls.repair_due(f.node, false);
            f.stalls.repair_finished(f.node);
        };
        let mut f = fixture();
        finished(&mut f);
        let mut deferred = DigestRound::new(DigestAnswered::Answered);
        deferred.verdicts.push(DigestVerdict {
            collection: f.collection,
            outcome: DigestOutcome::Deferred(Defer::Moved),
        });
        f.fold(deferred);
        assert_eq!(f.stalls.take_repair_counts().digest_judgements, [0; 4], "a deferral judged");
        f.fold(f.equal());
        let counts = f.stalls.take_repair_counts();
        assert_eq!(counts.digest_judgements[crate::transport::Judgement::Effective.index()], 1);
        let mut g = fixture();
        finished(&mut g);
        g.fold(g.mismatch());
        let counts = g.stalls.take_repair_counts();
        assert_eq!(counts.digest_judgements[crate::transport::Judgement::Ineffective.index()], 1);
    }

    /// The same finding is logged again when ten minutes have passed.
    #[test]
    fn a_finding_that_stays_is_logged_again_after_ten_minutes() {
        let mut f = fixture();
        f.fold(f.mismatch());
        assert_eq!(warns(&f.fold(f.mismatch())), 1);
        let key = (f.node, f.collection);
        let long_ago = Instant::now() - DIGEST_WARN_EVERY - Duration::from_secs(1);
        f.state.warned.insert(key, long_ago);
        assert_eq!(warns(&f.fold(f.mismatch())), 1, "due again");
        assert_eq!(warns(&f.fold(f.mismatch())), 0, "and then quiet");
    }

    /// An equal comparison clears the finding.
    #[test]
    fn an_equal_comparison_clears_a_finding() {
        let mut f = fixture();
        f.fold(f.mismatch());
        f.fold(f.mismatch());
        assert_eq!(f.tracker.digest_confirmed_count(), 1);
        f.fold(f.equal());
        assert_eq!(f.tracker.digest_confirmed_count(), 0);
        assert_eq!(f.tracker.confirmed_count(), 0);
    }

    /// A mismatch is reported only after this node's own row is verified: a
    /// drifted row is corrected, counted, logged as an error, and observed as
    /// nothing, so it can neither confirm nor clear a finding.
    #[test]
    fn a_mismatch_over_a_drifted_row_is_corrected_and_not_observed() {
        let mut f = fixture();
        f.engine.corrupt_digest_row_for_test(f.collection, 0xabc).unwrap();
        let logs = f.fold(f.mismatch());
        assert_eq!(warns(&logs), 0);
        assert!(logs.contains("ERROR") && logs.contains("has been corrected"), "{logs}");
        assert_eq!(f.report.digest_deferred[Defer::Corrected.index()], 1);
        assert_eq!(f.report.digest_compared, 0, "not a comparison");
        assert_eq!(f.engine.digest_drift_total(), 1);
        // Observed as nothing: a second mismatch is the first, not the second.
        f.fold(f.mismatch());
        assert_eq!(f.tracker.digest_confirmed_count(), 0, "the corrected comparison was observed");
        // And an equal result in between did not reset a finding it had no
        // part in: confirm, then corrupt, then see a mismatch.
        f.fold(f.mismatch());
        assert_eq!(f.tracker.digest_confirmed_count(), 1);
        f.engine.corrupt_digest_row_for_test(f.collection, 0xdef).unwrap();
        f.state.verified.clear();
        f.fold(f.mismatch());
        assert_eq!(f.tracker.digest_confirmed_count(), 1, "a corrected comparison cleared it");
    }

    /// A verified row is not walked again while it is unchanged and the memo
    /// has not expired, and is when the memo has.
    #[test]
    fn a_verified_row_is_not_walked_again_inside_the_memo() {
        let mut f = fixture();
        f.fold(f.mismatch());
        assert!(f.state.verified.contains_key(&f.collection));
        // Drift introduced behind the memo goes unseen until it expires.
        f.engine.corrupt_digest_row_for_test(f.collection, 0x1).unwrap();
        f.state.verified.clear();
        f.fold(f.mismatch());
        assert_eq!(f.report.digest_deferred[Defer::Corrected.index()], 1);
        f.state.verified.insert(
            f.collection,
            (u128::MAX, BTreeMap::new(), Instant::now() - SELF_CHECK_MEMO - Duration::from_secs(1)),
        );
        f.fold(f.mismatch());
        assert_eq!(
            f.state.verified.get(&f.collection).map(|(d, _, _)| *d != u128::MAX),
            Some(true)
        );
    }

    /// Every reason lands in its own slot of the report, once per collection.
    #[test]
    fn each_deferral_is_counted_under_its_own_reason() {
        let mut f = fixture();
        for reason in Defer::ALL {
            let mut round = DigestRound::new(DigestAnswered::Answered);
            round.verdicts.push(DigestVerdict {
                collection: f.collection,
                outcome: DigestOutcome::Deferred(reason),
            });
            f.fold(round);
        }
        assert_eq!(f.report.digest_deferred, [1; Defer::ALL.len()]);
        assert_eq!(f.report.digest_compared, 0);
    }

    /// What a contact came to for all its collections is counted per
    /// collection it planned over, and a collection the plan deferred is not
    /// counted again when the answer has a verdict for it.
    #[test]
    fn a_round_that_came_to_nothing_is_counted_per_collection() {
        let mut f = fixture();
        let mut busy = DigestRound::new(DigestAnswered::Busy);
        busy.held = 4;
        f.fold(busy);
        let mut failed = DigestRound::new(DigestAnswered::Failed);
        failed.held = 3;
        f.fold(failed);
        assert_eq!(f.report.digest_deferred[Defer::Busy.index()], 4);
        assert_eq!(f.report.digest_deferred[Defer::Error.index()], 3);
        f.fold(DigestRound::new(DigestAnswered::Unanswered));
        f.fold(DigestRound::new(DigestAnswered::Probed));
        f.fold(DigestRound::new(DigestAnswered::Probed));
        assert_eq!((f.report.digest_unanswered, f.report.digest_probed), (1, 2));
        let mut malformed = DigestRound::new(DigestAnswered::Answered);
        malformed.malformed = 2;
        f.fold(malformed);
        assert_eq!(f.report.digest_deferred[Defer::Malformed.index()], 2);

        let other = CollectionId(99);
        let mut planned = DigestRound::new(DigestAnswered::Answered);
        planned.plan_deferred = vec![(f.collection, Defer::BareTombstone), (other, Defer::Horizon)];
        planned.verdicts.push(DigestVerdict {
            collection: f.collection,
            outcome: DigestOutcome::Deferred(Defer::BareTombstone),
        });
        f.fold(planned);
        assert_eq!(f.report.digest_deferred[Defer::BareTombstone.index()], 1, "counted twice");
        assert_eq!(f.report.digest_deferred[Defer::Horizon.index()], 1, "the plan's own was lost");
    }

    /// The state kept between ticks forgets a collection the node no longer
    /// holds, and what has outlived its use.
    #[test]
    fn the_digest_state_forgets_what_is_gone_or_stale() {
        let mut f = fixture();
        let gone = CollectionId(7);
        let key = (f.node, f.collection);
        f.state.verified.insert(f.collection, (1, BTreeMap::new(), Instant::now()));
        f.state.verified.insert(gone, (1, BTreeMap::new(), Instant::now()));
        f.state.warned.insert(key, Instant::now());
        f.state.warned.insert((f.node, gone), Instant::now());
        f.state.prune(&BTreeSet::from([f.collection]));
        assert!(f.state.verified.contains_key(&f.collection));
        assert!(!f.state.verified.contains_key(&gone));
        assert!(f.state.warned.contains_key(&key));
        assert!(!f.state.warned.contains_key(&(f.node, gone)));
        f.state
            .verified
            .insert(f.collection, (1, BTreeMap::new(), Instant::now() - SELF_CHECK_MEMO * 2));
        f.state.prune(&BTreeSet::from([f.collection]));
        assert!(f.state.verified.is_empty(), "an expired memo is dropped");
    }
}

/// The fold of a contact's definition-digest round (B3 half 2), through the same
/// function the loop calls.
#[cfg(test)]
mod definition_fold_tests {
    use bson::doc;
    use kimmy_core::{CollectionId, Hlc};
    use kimmy_storage::{
        DefinitionAnswered, DefinitionDefer, DefinitionOutcome, DefinitionRound, DefinitionVerdict,
        DivergenceTracker,
    };

    use super::fold_logs::logs_of;
    use super::*;

    struct Fixture {
        engine: Engine,
        collection: CollectionId,
        tracker: DivergenceTracker,
        state: DefinitionState,
        stalls: PeerStalls,
        report: RoundReport,
        node: NodeId,
        peer: SocketAddr,
        _dir: tempfile::TempDir,
    }

    fn fixture() -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let coll = engine.create_collection("shop", "orders").unwrap();
        engine.insert(&coll, doc! { "_id": 1 }).unwrap();
        Fixture {
            engine,
            collection: coll.id,
            tracker: DivergenceTracker::default(),
            state: DefinitionState::default(),
            stalls: PeerStalls::new(),
            report: RoundReport::default(),
            node: NodeId::from_bytes([3; 16]),
            peer: "127.0.0.1:9".parse().unwrap(),
            _dir: dir,
        }
    }

    impl Fixture {
        fn fold(&mut self, round: DefinitionRound) -> String {
            let Fixture { engine, tracker, state, stalls, report, node, peer, .. } = self;
            logs_of(|| {
                fold_definition_round(engine, tracker, state, stalls, *node, *peer, round, report)
            })
        }

        fn mismatch(&self, names: &[&str]) -> DefinitionRound {
            self.round_of(DefinitionOutcome::Compared {
                equal: false,
                mine: 1,
                theirs: 2,
                differing: names.iter().map(|n| kimmy_storage::DefinitionKey::index(*n)).collect(),
            })
        }

        fn equal(&self) -> DefinitionRound {
            self.round_of(DefinitionOutcome::Compared {
                equal: true,
                mine: 1,
                theirs: 1,
                differing: Vec::new(),
            })
        }

        fn explained(&self, names: &[&str]) -> DefinitionRound {
            self.round_of(DefinitionOutcome::Explained {
                differing: names.iter().map(|n| kimmy_storage::DefinitionKey::index(*n)).collect(),
            })
        }

        fn round_of(&self, outcome: DefinitionOutcome) -> DefinitionRound {
            let mut round = DefinitionRound::new(DefinitionAnswered::Answered);
            round.held = 1;
            round.verdicts.push(DefinitionVerdict {
                collection: self.collection,
                outcome,
                above: None,
                adopt_floor: None,
            });
            round
        }
    }

    fn warns(logs: &str) -> usize {
        logs.matches("the definitions of a collection differ").count()
    }

    /// Two compared mismatches are a finding: both gauges move, one WARN names
    /// the index of the latest contact, and nothing is planned from it.
    #[test]
    fn a_confirmed_definition_finding_moves_both_gauges_warns_once_and_plans_nothing() {
        let mut f = fixture();
        let first = f.fold(f.mismatch(&[]));
        assert_eq!(warns(&first), 0, "one mismatch is not yet a finding: {first}");
        assert_eq!(f.tracker.definition_confirmed_count(), 0);
        let second = f.fold(f.mismatch(&["ttl"]));
        assert_eq!(warns(&second), 1, "{second}");
        assert!(second.contains("WARN") && second.contains("ttl"), "names the index: {second}");
        assert!(
            second.contains("GET /v1/db/shop/coll/orders/indexes"),
            "points at the comparison: {second}"
        );
        assert!(
            !second.contains("kimmy_sync_ddl_refused_total"),
            "not at a counter a pre-upgrade refusal never moved: {second}"
        );
        assert_eq!(f.tracker.definition_confirmed_count(), 1);
        assert_eq!(f.tracker.confirmed_count(), 1, "the gauge both halves feed");
        assert!(f.tracker.confirmed_against(f.node).is_empty(), "no repair is planned from it");
        assert_eq!(f.report.definition_compared, 2);
    }

    /// An explained mismatch is its own outcome, never `compared`; it clears the
    /// pending mismatch, and keeps the collection in the detail set, because its
    /// digest still differs.
    #[test]
    fn an_explained_mismatch_is_counted_as_explained_clears_pending_and_keeps_the_detail() {
        let mut f = fixture();
        f.fold(f.mismatch(&[]));
        assert!(
            f.stalls.definition_detail(&f.node).contains(&f.collection),
            "asks for the detail next"
        );
        let logs = f.fold(f.explained(&["ttl"]));
        assert_eq!(warns(&logs), 0);
        assert_eq!(f.report.definition_explained, 1);
        assert_eq!(f.report.definition_compared, 1, "only the first was a comparison");
        assert!(f.stalls.definition_detail(&f.node).contains(&f.collection), "still differs");
        // And the pending mismatch is gone: the next mismatch is a first again.
        let logs = f.fold(f.mismatch(&["ttl"]));
        assert_eq!(warns(&logs), 0, "{logs}");
        assert_eq!(f.tracker.definition_confirmed_count(), 0);
    }

    #[test]
    fn a_match_clears_the_finding_and_the_detail() {
        let mut f = fixture();
        f.fold(f.mismatch(&[]));
        f.fold(f.mismatch(&["ttl"]));
        assert_eq!(f.tracker.definition_confirmed_count(), 1);
        f.fold(f.equal());
        assert_eq!(f.tracker.definition_confirmed_count(), 0);
        assert!(f.stalls.definition_detail(&f.node).is_empty());
    }

    /// h2-N1: a fleet with the same legacy refusal on many collections confirms
    /// them all at once. At most twenty lines per peer per tick, then one summary
    /// line with the count and the first few names; the rest at their next due
    /// time.
    #[test]
    fn a_hundred_findings_against_one_peer_in_a_tick_give_twenty_lines_and_one_summary() {
        let mut f = fixture();
        let many: Vec<CollectionId> = (1000..1100u64).map(CollectionId).collect();
        let round = |outcome: &dyn Fn() -> DefinitionOutcome| {
            let mut round = DefinitionRound::new(DefinitionAnswered::Answered);
            round.held = many.len();
            for id in &many {
                round.verdicts.push(DefinitionVerdict {
                    collection: *id,
                    outcome: outcome(),
                    above: None,
                    adopt_floor: None,
                });
            }
            round
        };
        let mismatch = || DefinitionOutcome::Compared {
            equal: false,
            mine: 1,
            theirs: 2,
            differing: vec![kimmy_storage::DefinitionKey::index("ttl")],
        };
        f.state.begin_tick();
        f.fold(round(&mismatch));
        f.state.begin_tick();
        let logs = f.fold(round(&mismatch));
        assert_eq!(warns(&logs), 20, "{logs}");
        assert_eq!(logs.matches("more definition findings").count(), 1, "one summary: {logs}");
        assert!(logs.contains("80 more"), "the count of what was held back: {logs}");
        // The next tick gives the rest, still within the budget: none of them
        // was logged yet, so none is waiting out the rate limit.
        f.state.begin_tick();
        let logs = f.fold(round(&mismatch));
        assert_eq!(warns(&logs), 20, "the next twenty: {logs}");
        assert_eq!(f.tracker.definition_confirmed_count(), 100);
    }

    /// A definition and a digest finding on one collection must not suppress each
    /// other: the WARN key spaces are separate.
    #[test]
    fn a_definition_warn_and_a_digest_warn_on_one_collection_do_not_suppress_each_other() {
        let mut f = fixture();
        let mut digest_state = DigestState::default();
        let mut definition_logs = String::new();
        let mut digest_logs = String::new();
        for _ in 0..2 {
            let mut digest =
                kimmy_storage::DigestRound::new(kimmy_storage::DigestAnswered::Answered);
            digest.verdicts.push(kimmy_storage::DigestVerdict {
                collection: f.collection,
                outcome: kimmy_storage::DigestOutcome::Compared {
                    equal: false,
                    mine: 1,
                    theirs: 2,
                },
            });
            let Fixture { engine, tracker, stalls, report, node, peer, .. } = &mut f;
            digest_logs.push_str(&logs_of(|| {
                fold_digest_round(
                    engine,
                    tracker,
                    &mut digest_state,
                    stalls,
                    *node,
                    *peer,
                    digest,
                    report,
                )
            }));
            definition_logs.push_str(&f.fold(f.mismatch(&["ttl"])));
        }
        assert_eq!(digest_logs.matches("the cut digest of a collection differs").count(), 1);
        assert_eq!(warns(&definition_logs), 1, "{definition_logs}");
    }

    /// A confirmed finding is logged again only when it is due, not on every
    /// contact; and the map forgets a collection that is gone.
    #[test]
    fn a_confirmed_finding_is_logged_once_per_interval_and_the_map_forgets_what_is_gone() {
        let mut f = fixture();
        f.fold(f.mismatch(&[]));
        assert_eq!(warns(&f.fold(f.mismatch(&["ttl"]))), 1);
        assert_eq!(warns(&f.fold(f.mismatch(&["ttl"]))), 0, "not again within the interval");
        f.state.warned.values_mut().for_each(|at| {
            *at = Instant::now() - DEFINITION_WARN_EVERY - Duration::from_secs(1);
        });
        assert_eq!(warns(&f.fold(f.mismatch(&["ttl"]))), 1, "due again");
        f.state.prune(&BTreeSet::new(), None);
        assert!(f.state.warned.is_empty(), "forgotten with the collection");
    }

    #[test]
    fn a_round_that_came_to_nothing_is_counted_for_every_collection_it_planned_over() {
        let mut f = fixture();
        let mut round = DefinitionRound::new(DefinitionAnswered::Failed);
        round.held = 4;
        f.fold(round);
        assert_eq!(f.report.definition_deferred[DefinitionDefer::Error.index()], 4);
        f.fold(DefinitionRound::new(DefinitionAnswered::Unanswered));
        assert_eq!(f.report.definition_unanswered, 1);
        let mut round = DefinitionRound::new(DefinitionAnswered::Answered);
        round.malformed = 2;
        f.fold(round);
        assert_eq!(f.report.definition_deferred[DefinitionDefer::Malformed.index()], 2);
        let mut round = f.mismatch(&[]);
        round.verdicts[0].outcome = DefinitionOutcome::Deferred(DefinitionDefer::Horizon);
        f.fold(round);
        assert_eq!(f.report.definition_deferred[DefinitionDefer::Horizon.index()], 1);
        assert_eq!(f.report.definition_compared, 0, "none of them a comparison");
    }

    fn above(origin: kimmy_core::Origin, cut_at: u64) -> DefinitionRound {
        let mut round = DefinitionRound::new(DefinitionAnswered::Answered);
        round.held = 1;
        round.verdicts.push(DefinitionVerdict {
            collection: CollectionId(1),
            outcome: DefinitionOutcome::Deferred(DefinitionDefer::DefinitionAboveCut),
            above: Some((origin, Hlc::new(cut_at, 0))),
            adopt_floor: None,
        });
        round
    }

    /// h2-N4: a stamp the cut can never cover is named after sixty contacts on
    /// which the cut at its origin did not advance; a peer that is only lagging
    /// (the cut advances every few contacts) never reaches it.
    #[test]
    fn a_frozen_stamp_is_named_after_sixty_contacts_and_a_lagging_peer_never_is() {
        let mut f = fixture();
        let origin = kimmy_core::Origin::new(NodeId::from_bytes([9; 16]), kimmy_core::Epoch::ZERO);
        let mut logs = String::new();
        for _ in 0..59 {
            logs.push_str(&f.fold(above(origin, 500)));
        }
        assert!(!logs.contains("has not advanced"), "not before sixty: {logs}");
        logs.push_str(&f.fold(above(origin, 500)));
        assert_eq!(logs.matches("has not advanced").count(), 1, "{logs}");
        assert!(logs.contains(&format!("{origin}")), "names the origin: {logs}");
        // And not again straight away.
        assert_eq!(f.fold(above(origin, 500)).matches("has not advanced").count(), 0);

        let mut lagging = fixture();
        let mut logs = String::new();
        for i in 0..100u64 {
            // The cut at the origin advances every fifth contact.
            logs.push_str(&lagging.fold(above(origin, 500 + i / 5)));
        }
        assert!(!logs.contains("has not advanced"), "a lagging peer: {logs}");
    }

    #[test]
    fn a_stuck_count_ends_when_the_collection_is_compared_again() {
        let mut f = fixture();
        let origin = kimmy_core::Origin::new(NodeId::from_bytes([9; 16]), kimmy_core::Epoch::ZERO);
        for _ in 0..59 {
            f.fold(above(origin, 500));
        }
        // Compared once: the stamp is covered, the count starts over.
        let mut round = f.equal();
        round.verdicts[0].collection = CollectionId(1);
        f.fold(round);
        let mut logs = String::new();
        for _ in 0..59 {
            logs.push_str(&f.fold(above(origin, 500)));
        }
        assert!(!logs.contains("has not advanced"), "{logs}");
    }

    /// A stamp from another origin starts the count over: a frozen stamp of X
    /// followed by one of Y whose cut is lower does not inherit X's count.
    #[test]
    fn a_changed_origin_restarts_the_stuck_count() {
        let mut f = fixture();
        let (x, y) = (
            kimmy_core::Origin::new(NodeId::from_bytes([9; 16]), kimmy_core::Epoch::ZERO),
            kimmy_core::Origin::new(NodeId::from_bytes([8; 16]), kimmy_core::Epoch::ZERO),
        );
        for _ in 0..59 {
            f.fold(above(x, 500));
        }
        let mut logs = f.fold(above(y, 400));
        for _ in 0..58 {
            logs.push_str(&f.fold(above(y, 400)));
        }
        assert!(!logs.contains("has not advanced"), "Y has counted 59 contacts: {logs}");
        logs.push_str(&f.fold(above(y, 400)));
        assert_eq!(logs.matches("has not advanced").count(), 1, "Y's own sixtieth: {logs}");
        assert!(logs.contains(&format!("{y}")), "{logs}");
    }

    /// What is about a collection this node no longer holds, or a peer that left,
    /// goes from the stuck-stamp map as from the others.
    #[test]
    fn the_stuck_map_is_pruned_by_collection_and_by_peer() {
        let mut f = fixture();
        let origin = kimmy_core::Origin::new(NodeId::from_bytes([9; 16]), kimmy_core::Epoch::ZERO);
        f.fold(above(origin, 500));
        let held = BTreeSet::from([CollectionId(1)]);
        let members = BTreeSet::from([f.node]);
        f.state.prune(&held, Some(&members));
        assert_eq!(f.state.stuck.len(), 1, "held, and its peer is a member");
        f.state.prune(&BTreeSet::new(), Some(&members));
        assert!(f.state.stuck.is_empty(), "the collection is gone");
        f.fold(above(origin, 500));
        f.state.prune(&held, Some(&BTreeSet::from([NodeId::from_bytes([77; 16])])));
        assert!(f.state.stuck.is_empty(), "the peer left");
        f.fold(above(origin, 500));
        f.state.prune(&held, None);
        assert_eq!(f.state.stuck.len(), 1, "no member list: nothing to judge peers by");
    }

    // -- Definition floor adoption through the definition probe -----------------------------------

    fn cut_of(a: &Engine, b: &Engine) -> kimmy_core::VersionVector {
        a.witnessed_vector().unwrap().meet(&b.witnessed_vector().unwrap())
    }

    fn sync_entries(from: &Engine, to: &Engine) {
        let entries = from
            .entries_for_peer(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
            .unwrap()
            .entries;
        let theirs = from.version_vector().unwrap();
        let mine = to.witnessed_vector().unwrap();
        let mut out = kimmy_storage::SyncOutcome::default();
        to.apply_peer_window_into(
            &theirs,
            Some(&mine),
            &entries,
            kimmy_storage::PeerWindow {
                scanned_to: entries.last().map_or(Hlc::ZERO, |e| e.stamp.hlc),
                exhausted: true,
                passed_through: None,
                asked_partial: false,
            },
            &mut out,
        )
        .unwrap();
    }

    fn probe_round(
        requester: &Engine,
        responder: &Engine,
        cut: kimmy_core::VersionVector,
        detail: impl IntoIterator<Item = CollectionId>,
    ) -> DefinitionRound {
        let ask = kimmy_storage::DefinitionAsk::new(cut, detail);
        let reply = responder.definition_answer(&ask).unwrap();
        let verdicts = requester.definition_compare(&ask, &reply).unwrap();
        DefinitionRound {
            answered: DefinitionAnswered::Answered,
            held: verdicts.len().max(1),
            verdicts,
            malformed: 0,
        }
    }

    fn make_stage_and_bind(
        author: &Engine,
        db: &str,
        logical: &str,
        stage: &str,
        wall_ms: u64,
    ) -> (kimmy_core::OplogEntry, kimmy_core::OplogEntry) {
        author.advance_clock_past(&kimmy_core::Stamp::new(
            Hlc::new(wall_ms, 0),
            author.node_id(),
            author.epoch(),
        ));
        let deadline = Hlc::new(wall_ms + 60_000, 0);
        author.create_stage(db, stage, kimmy_core::MergePolicy::Document, deadline).unwrap();
        let stage_id = CollectionId::derive(db, stage);
        let stage_entry = author
            .entries_for_peer(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
            .unwrap()
            .entries
            .into_iter()
            .find(|e| e.kind == kimmy_core::OpKind::CreateCollection && e.collection == stage_id)
            .unwrap();
        let bind_stamp = kimmy_core::Stamp::new(
            Hlc::new(stage_entry.stamp.hlc.wall_ms + 50, 0),
            stage_entry.stamp.node,
            stage_entry.stamp.epoch,
        );
        let body = kimmy_core::CollectionBind {
            db: db.into(),
            name: logical.into(),
            physical: stage.into(),
        };
        let bind_entry = kimmy_core::OplogEntry {
            stamp: bind_stamp,
            kind: kimmy_core::OpKind::BindCollection,
            collection: CollectionId::derive(db, logical),
            doc_id: None,
            body: Some(bson::serialize_to_vec(&body).unwrap()),
            meta: None,
        };
        let mut theirs = kimmy_core::VersionVector::default();
        theirs.observe(bind_entry.stamp);
        let mine = author.witnessed_vector().unwrap();
        let mut out = kimmy_storage::SyncOutcome::default();
        author
            .apply_peer_window_into(
                &theirs,
                Some(&mine),
                std::slice::from_ref(&bind_entry),
                kimmy_storage::PeerWindow {
                    scanned_to: bind_entry.stamp.hlc,
                    exhausted: true,
                    passed_through: None,
                    asked_partial: false,
                },
                &mut out,
            )
            .unwrap();
        author.advance_clock_past(&bind_entry.stamp);
        (stage_entry, bind_entry)
    }

    /// A member that missed a drop (so its served stage still carries an older index `x` and no
    /// floor) adopts the higher `definition_floor` from a peer through the definition probe alone:
    /// `x` is removed, `kept` stays, digests agree, NO divergence finding is raised, NO detail or
    /// repair is planned, and the adoption is logged and counted. Covers both an unexplained
    /// mismatch and an `Explained` detail contact.
    #[test]
    fn a_member_that_missed_a_drop_adopts_the_peers_definition_floor_through_the_probe_without_a_finding()
     {
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let a = Engine::open(&dir_a.path().join("a.redb")).unwrap();
        let b = Engine::open(&dir_b.path().join("b.redb")).unwrap();

        let base = kimmy_storage::physical_now_ms() + 1_000;
        let stage_name = "orders.__stg.s1";
        let stage_id = CollectionId::derive("shop", stage_name);

        // Author B creates orders, stage, index `x` at t_x, a drop floor at t_drop > t_x, and
        // index `kept` at t_kept > t_drop, plus identical documents on both members.
        a.advance_clock_past(&kimmy_core::Stamp::new(Hlc::new(base, 0), a.node_id(), a.epoch()));
        b.advance_clock_past(&kimmy_core::Stamp::new(Hlc::new(base, 0), b.node_id(), b.epoch()));
        let (_stage_entry, _bind_entry) =
            make_stage_and_bind(&b, "shop", "orders", stage_name, base + 10);
        let stage_b = b.get_collection("shop", stage_name).unwrap();
        b.insert(&stage_b, doc! { "_id": 1_i64, "x": 1_i64, "k": 2_i64 }).unwrap();
        let x_meta = b
            .create_index(
                "shop",
                "orders",
                vec![kimmy_core::IndexField::ascending("x")],
                false,
                Some("x_1".into()),
            )
            .unwrap();
        let floor_t = Hlc::new(x_meta.created.unwrap().hlc.wall_ms + 10, 0);
        b.advance_clock_past(&kimmy_core::Stamp::new(
            Hlc::new(floor_t.wall_ms + 10, 0),
            b.node_id(),
            b.epoch(),
        ));
        b.create_index(
            "shop",
            "orders",
            vec![kimmy_core::IndexField::ascending("k")],
            false,
            Some("kept_1".into()),
        )
        .unwrap();

        // Sync entries to A so both hold equal document counts and both hold `x_1` and `kept_1`.
        sync_entries(&b, &a);
        assert_eq!(a.count_by_id(stage_id).unwrap(), b.count_by_id(stage_id).unwrap());
        assert!(a.get_collection("shop", stage_name).unwrap().index("x_1").is_some());

        // B has floor_t (removing x_1 on B), while A missed the drop (no floor, still holds x_1).
        b.adopt_definition_floor("shop", stage_name, floor_t).unwrap();
        assert!(b.get_collection("shop", stage_name).unwrap().index("x_1").is_none());
        assert!(a.get_collection("shop", stage_name).unwrap().index("x_1").is_some());
        assert_eq!(a.get_collection("shop", stage_name).unwrap().definition_floor, None);

        // Ensure cut names floor_t (sync one marker write on B above floor_t).
        sync_entries(&b, &a);
        sync_entries(&a, &b);
        let cut = cut_of(&a, &b);
        assert!(cut.iter().any(|(_, h)| floor_t <= h), "premise: cut names floor_t");

        // Run ONLY A's definition probe against B with divergence_repair ON.
        let mut tracker = DivergenceTracker::default();
        let mut state = DefinitionState { repair_planned: true, ..Default::default() };
        let mut stalls = PeerStalls::new();
        let mut report = RoundReport::default();
        let round = probe_round(&a, &b, cut.clone(), []);
        assert!(
            matches!(
                round.verdicts.iter().find(|v| v.collection == stage_id).unwrap().outcome,
                DefinitionOutcome::Compared { equal: false, .. }
            ),
            "premise: before adoption, digests differ"
        );
        let logs = logs_of(|| {
            fold_definition_round(
                &a,
                &mut tracker,
                &mut state,
                &mut stalls,
                b.node_id(),
                "127.0.0.1:9".parse().unwrap(),
                round,
                &mut report,
            )
        });

        // A adopted floor_t, removed x_1, kept kept_1, raised no finding, planned no repair.
        let stage_a = a.get_collection("shop", stage_name).unwrap();
        assert_eq!(stage_a.definition_floor, Some(floor_t), "A adopted floor_t");
        assert!(stage_a.index("x_1").is_none(), "x_1 removed on A");
        assert!(stage_a.index("kept_1").is_some(), "kept_1 kept on A");
        assert_eq!(
            kimmy_storage::definition_digest::definition_digest(&stage_a),
            kimmy_storage::definition_digest::definition_digest(
                &b.get_collection("shop", stage_name).unwrap()
            ),
            "digests now agree"
        );
        assert_eq!(tracker.definition_confirmed_count(), 0, "no confirmed finding raised");
        assert_eq!(tracker.confirmed_count(), 0, "no finding on either gauge");
        assert!(stalls.definition_detail(&b.node_id()).is_empty(), "no detail requested");
        assert_eq!(report.repair.definition_floors_adopted, 1, "adoption counted");
        assert!(logs.contains("adopted a peer's definition floor"), "adoption logged: {logs}");
        assert!(logs.contains("x_1"), "log names removed index: {logs}");

        // Second leg: an `Explained` verdict with a higher peer floor ALSO adopts the floor.
        let floor_t2 = Hlc::new(floor_t.wall_ms + 50, 0);
        b.adopt_definition_floor("shop", stage_name, floor_t2).unwrap();
        let mut explained_round = DefinitionRound::new(DefinitionAnswered::Answered);
        explained_round.held = 1;
        explained_round.verdicts.push(DefinitionVerdict {
            collection: stage_id,
            outcome: DefinitionOutcome::Explained {
                differing: vec![kimmy_storage::DefinitionKey::index("kept_1")],
            },
            above: None,
            adopt_floor: Some(floor_t2),
        });
        fold_definition_round(
            &a,
            &mut tracker,
            &mut state,
            &mut stalls,
            b.node_id(),
            "127.0.0.1:9".parse().unwrap(),
            explained_round,
            &mut report,
        );
        assert_eq!(
            a.get_collection("shop", stage_name).unwrap().definition_floor,
            Some(floor_t2),
            "Explained verdict also adopts the peer's higher definition_floor"
        );
        assert_eq!(report.repair.definition_floors_adopted, 2);
    }

    /// Cut gate and raise-only guard: a peer's definition_floor above EVERY component of the
    /// ask's cut is NOT adopted at that contact, and IS adopted at a later cut that names it;
    /// a lower floor offered later changes nothing.
    #[test]
    fn the_definition_probe_never_adopts_a_floor_above_every_component_of_the_cut_and_never_lowers()
    {
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let a = Engine::open(&dir_a.path().join("a.redb")).unwrap();
        let b = Engine::open(&dir_b.path().join("b.redb")).unwrap();

        let base = kimmy_storage::physical_now_ms() + 1_000;
        let stage_name = "orders.__stg.cut";
        let stage_id = CollectionId::derive("shop", stage_name);
        a.advance_clock_past(&kimmy_core::Stamp::new(Hlc::new(base, 0), a.node_id(), a.epoch()));
        b.advance_clock_past(&kimmy_core::Stamp::new(Hlc::new(base, 0), b.node_id(), b.epoch()));
        let (stage_entry, _) = make_stage_and_bind(&b, "shop", "orders", stage_name, base + 10);
        // Deliver ONLY the hidden stage creation to A (A has taken nothing above stage_entry).
        let mut theirs = kimmy_core::VersionVector::default();
        theirs.observe(stage_entry.stamp);
        let mine = a.witnessed_vector().unwrap();
        let mut out = kimmy_storage::SyncOutcome::default();
        a.apply_peer_window_into(
            &theirs,
            Some(&mine),
            std::slice::from_ref(&stage_entry),
            kimmy_storage::PeerWindow {
                scanned_to: stage_entry.stamp.hlc,
                exhausted: true,
                passed_through: None,
                asked_partial: false,
            },
            &mut out,
        )
        .unwrap();

        // B's stage gets a definition_floor strictly above EVERY component of cut_of(&a, &b).
        let low_cut = cut_of(&a, &b);
        let max_cut = low_cut.iter().map(|(_, h)| h.wall_ms).max().unwrap_or(0);
        let high_floor = Hlc::new(max_cut + 10_000, 0);
        assert!(
            low_cut.iter().all(|(_, h)| h < high_floor),
            "premise: high_floor is above every component of the cut"
        );
        b.adopt_definition_floor("shop", stage_name, high_floor).unwrap();

        let mut tracker = DivergenceTracker::default();
        let mut state = DefinitionState { repair_planned: true, ..Default::default() };
        let mut stalls = PeerStalls::new();
        let mut report = RoundReport::default();

        // At low_cut: NOT adopted.
        let round_low = probe_round(&a, &b, low_cut.clone(), []);
        fold_definition_round(
            &a,
            &mut tracker,
            &mut state,
            &mut stalls,
            b.node_id(),
            "127.0.0.1:9".parse().unwrap(),
            round_low,
            &mut report,
        );
        assert_eq!(
            a.get_collection("shop", stage_name).unwrap().definition_floor,
            None,
            "floor above every component of the cut must not be adopted"
        );
        assert_eq!(report.repair.definition_floors_adopted, 0);

        // At a later cut that names high_floor: adopted.
        let mut high_cut = low_cut;
        high_cut.observe(kimmy_core::Stamp::new(high_floor, b.node_id(), b.epoch()));
        let round_high = probe_round(&a, &b, high_cut.clone(), []);
        fold_definition_round(
            &a,
            &mut tracker,
            &mut state,
            &mut stalls,
            b.node_id(),
            "127.0.0.1:9".parse().unwrap(),
            round_high,
            &mut report,
        );
        assert_eq!(
            a.get_collection("shop", stage_name).unwrap().definition_floor,
            Some(high_floor),
            "floor named by the later cut is adopted"
        );
        assert_eq!(report.repair.definition_floors_adopted, 1);

        // Offering a LOWER floor later changes nothing (never lowers).
        let lower_floor = Hlc::new(high_floor.wall_ms - 500, 0);
        let mut lower_round = DefinitionRound::new(DefinitionAnswered::Answered);
        lower_round.held = 1;
        lower_round.verdicts.push(DefinitionVerdict {
            collection: stage_id,
            outcome: DefinitionOutcome::Compared {
                equal: true,
                mine: 1,
                theirs: 1,
                differing: Vec::new(),
            },
            above: None,
            adopt_floor: Some(lower_floor),
        });
        fold_definition_round(
            &a,
            &mut tracker,
            &mut state,
            &mut stalls,
            b.node_id(),
            "127.0.0.1:9".parse().unwrap(),
            lower_round,
            &mut report,
        );
        assert_eq!(
            a.get_collection("shop", stage_name).unwrap().definition_floor,
            Some(high_floor),
            "a lower floor never lowers the held definition_floor"
        );
        assert_eq!(report.repair.definition_floors_adopted, 1);
    }

    /// Floor-only mismatch (definitions identical, floors differ) adopts the floor on the next
    /// probe so a subsequent late definition at or below the drop is refused as history on both.
    /// Conversely, an arbitrary definition mismatch with no higher peer floor adopts nothing and
    /// leaves the finding intact.
    #[test]
    fn the_definition_probe_adopts_a_floor_only_mismatch_and_never_adopts_on_an_arbitrary_definition_mismatch()
     {
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let a = Engine::open(&dir_a.path().join("a.redb")).unwrap();
        let b = Engine::open(&dir_b.path().join("b.redb")).unwrap();

        let base = kimmy_storage::physical_now_ms() + 1_000;
        let stage_name = "orders.__stg.floor_only";
        let stage_id = CollectionId::derive("shop", stage_name);
        a.advance_clock_past(&kimmy_core::Stamp::new(Hlc::new(base, 0), a.node_id(), a.epoch()));
        b.advance_clock_past(&kimmy_core::Stamp::new(Hlc::new(base, 0), b.node_id(), b.epoch()));
        let _ = make_stage_and_bind(&b, "shop", "orders", stage_name, base + 10);
        sync_entries(&b, &a);
        sync_entries(&a, &b);

        // Give B a floor while both hold identical (empty) index lists.
        let floor_t = Hlc::new(base + 200, 0);
        b.adopt_definition_floor("shop", stage_name, floor_t).unwrap();
        let mut cut = cut_of(&a, &b);
        cut.observe(kimmy_core::Stamp::new(floor_t, b.node_id(), b.epoch()));

        let mut tracker = DivergenceTracker::default();
        let mut state = DefinitionState { repair_planned: true, ..Default::default() };
        let mut stalls = PeerStalls::new();
        let mut report = RoundReport::default();

        let round = probe_round(&a, &b, cut, []);
        assert!(
            matches!(
                round.verdicts.iter().find(|v| v.collection == stage_id).unwrap().outcome,
                DefinitionOutcome::Compared { equal: true, .. }
            ),
            "premise: definitions match; only floors differ"
        );
        fold_definition_round(
            &a,
            &mut tracker,
            &mut state,
            &mut stalls,
            b.node_id(),
            "127.0.0.1:9".parse().unwrap(),
            round,
            &mut report,
        );
        assert_eq!(
            a.get_collection("shop", stage_name).unwrap().definition_floor,
            Some(floor_t),
            "A adopted floor_t on a floor-only mismatch"
        );
        assert_eq!(report.repair.definition_floors_adopted, 1);

        // A late index stamped at or below floor_t is now refused as history on BOTH A and B.
        let late_stamp = kimmy_core::Stamp::new(floor_t, b.node_id(), b.epoch());
        let late_meta = kimmy_core::IndexMeta {
            id: kimmy_core::IndexMeta::derive_id("late_1"),
            name: "late_1".into(),
            fields: vec![kimmy_core::IndexField::ascending("z")],
            unique: false,
            enforcement: kimmy_core::Enforcement::Local,
            multikey: false,
            expire_after_secs: None,
            partial_filter: None,
            created: Some(late_stamp),
        };
        let late_entry = kimmy_core::OplogEntry {
            stamp: late_stamp,
            kind: kimmy_core::OpKind::CreateIndex,
            collection: stage_id,
            doc_id: None,
            body: Some(
                bson::serialize_to_vec(&kimmy_core::IndexCreate {
                    db: "shop".into(),
                    collection: stage_name.into(),
                    index: late_meta,
                })
                .unwrap(),
            ),
            meta: None,
        };
        for member in [&a, &b] {
            let mut theirs = kimmy_core::VersionVector::default();
            theirs.observe(late_entry.stamp);
            let mine = member.witnessed_vector().unwrap();
            let mut out = kimmy_storage::SyncOutcome::default();
            member
                .apply_peer_window_into(
                    &theirs,
                    Some(&mine),
                    std::slice::from_ref(&late_entry),
                    kimmy_storage::PeerWindow {
                        scanned_to: late_entry.stamp.hlc,
                        exhausted: true,
                        passed_through: None,
                        asked_partial: false,
                    },
                    &mut out,
                )
                .unwrap();
            assert!(
                member.get_collection("shop", stage_name).unwrap().index("late_1").is_none(),
                "late definition at or below adopted floor is history on both members"
            );
        }

        // Negative leg: an arbitrary definition mismatch with equal floors must NOT adopt anything
        // and must still raise a divergence finding after two contacts.
        b.advance_clock_past(&kimmy_core::Stamp::new(
            Hlc::new(floor_t.wall_ms + 50, 0),
            b.node_id(),
            b.epoch(),
        ));
        b.create_index(
            "shop",
            "orders",
            vec![kimmy_core::IndexField::ascending("m")],
            false,
            Some("extra_1".into()),
        )
        .unwrap();
        let mut mismatch_cut = cut_of(&a, &b);
        for (o, h) in b.version_vector().unwrap().iter() {
            mismatch_cut.observe(kimmy_core::Stamp::new(h, o.node, o.epoch));
        }
        for _ in 0..2 {
            let r = probe_round(&a, &b, mismatch_cut.clone(), [stage_id]);
            fold_definition_round(
                &a,
                &mut tracker,
                &mut state,
                &mut stalls,
                b.node_id(),
                "127.0.0.1:9".parse().unwrap(),
                r,
                &mut report,
            );
        }
        assert_eq!(
            report.repair.definition_floors_adopted, 1,
            "arbitrary definition mismatch adopted no floor"
        );
        assert_eq!(
            a.get_collection("shop", stage_name).unwrap().definition_floor,
            Some(floor_t),
            "A's definition_floor did not move on an arbitrary mismatch"
        );
        assert_eq!(
            tracker.definition_confirmed_count(),
            1,
            "the arbitrary definition mismatch is still confirmed as a finding"
        );
    }

    /// After adoption by the lower member, the member that refused `x` holds no finding and no
    /// stopped definition repair for the collection once it probes again.
    #[test]
    fn after_floor_adoption_the_member_that_refused_the_index_holds_no_finding_and_no_stopped_repair()
     {
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let a = Engine::open(&dir_a.path().join("a.redb")).unwrap();
        let b = Engine::open(&dir_b.path().join("b.redb")).unwrap();

        let base = kimmy_storage::physical_now_ms() + 1_000;
        let stage_name = "orders.__stg.after";
        let stage_id = CollectionId::derive("shop", stage_name);
        a.advance_clock_past(&kimmy_core::Stamp::new(Hlc::new(base, 0), a.node_id(), a.epoch()));
        b.advance_clock_past(&kimmy_core::Stamp::new(Hlc::new(base, 0), b.node_id(), b.epoch()));
        let _ = make_stage_and_bind(&b, "shop", "orders", stage_name, base + 10);
        let x_meta = b
            .create_index(
                "shop",
                "orders",
                vec![kimmy_core::IndexField::ascending("x")],
                false,
                Some("x_1".into()),
            )
            .unwrap();
        sync_entries(&b, &a);
        let floor_t = Hlc::new(x_meta.created.unwrap().hlc.wall_ms + 10, 0);
        b.adopt_definition_floor("shop", stage_name, floor_t).unwrap();
        let mut cut = cut_of(&a, &b);
        cut.observe(kimmy_core::Stamp::new(floor_t, b.node_id(), b.epoch()));

        // B (the member that refused x_1) probes A twice -> confirmed finding on B, plans a
        // definition repair, and runs one ineffective repair cycle before A adopts.
        let mut tracker_b = DivergenceTracker::default();
        let mut state_b = DefinitionState { repair_planned: true, ..Default::default() };
        let mut stalls_b = PeerStalls::new();
        let mut report_b = RoundReport::default();
        for _ in 0..2 {
            let r = probe_round(&b, &a, cut.clone(), [stage_id]);
            fold_definition_round(
                &b,
                &mut tracker_b,
                &mut state_b,
                &mut stalls_b,
                a.node_id(),
                "127.0.0.1:9".parse().unwrap(),
                r,
                &mut report_b,
            );
        }
        assert_eq!(tracker_b.definition_confirmed_count(), 1, "premise: B has a confirmed finding");
        let confirmed = tracker_b.definition_confirmed_against(a.node_id());
        let cfg = ReplicationConfig::new(Vec::new(), String::new(), "127.0.0.1:9".parse().unwrap());
        plan_definition_repairs(
            &b,
            &cfg,
            &mut stalls_b,
            a.node_id(),
            "127.0.0.1:9".parse().unwrap(),
            &confirmed,
            CatchingUp { own: false, peer: false },
        );

        // Now A probes B and adopts floor_t (removing x_1 on A).
        let mut tracker_a = DivergenceTracker::default();
        let mut state_a = DefinitionState { repair_planned: true, ..Default::default() };
        let mut stalls_a = PeerStalls::new();
        let mut report_a = RoundReport::default();
        let round_a = probe_round(&a, &b, cut.clone(), []);
        fold_definition_round(
            &a,
            &mut tracker_a,
            &mut state_a,
            &mut stalls_a,
            b.node_id(),
            "127.0.0.1:9".parse().unwrap(),
            round_a,
            &mut report_a,
        );
        assert!(a.get_collection("shop", stage_name).unwrap().index("x_1").is_none());

        // B probes A again: digests now match, clearing B's finding with zero stopped repairs.
        let round_b_after = probe_round(&b, &a, cut, []);
        fold_definition_round(
            &b,
            &mut tracker_b,
            &mut state_b,
            &mut stalls_b,
            a.node_id(),
            "127.0.0.1:9".parse().unwrap(),
            round_b_after,
            &mut report_b,
        );
        assert_eq!(tracker_b.definition_confirmed_count(), 0, "B holds no finding after adoption");
        assert!(stalls_b.definition_detail(&a.node_id()).is_empty(), "B cleared detail");
        assert_eq!(
            stalls_b.definition_stopped_collections(),
            0,
            "B holds no stopped definition repair for the collection"
        );
    }

    /// With `cluster.divergence_repair` off (`state.repair_planned = false`), the definition probe
    /// does not adopt the peer's floor and the definition finding stays.
    #[test]
    fn with_divergence_repair_off_the_definition_probe_does_not_adopt_a_floor_and_the_finding_stands()
     {
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let a = Engine::open(&dir_a.path().join("a.redb")).unwrap();
        let b = Engine::open(&dir_b.path().join("b.redb")).unwrap();

        let base = kimmy_storage::physical_now_ms() + 1_000;
        let stage_name = "orders.__stg.off";
        let stage_id = CollectionId::derive("shop", stage_name);
        a.advance_clock_past(&kimmy_core::Stamp::new(Hlc::new(base, 0), a.node_id(), a.epoch()));
        b.advance_clock_past(&kimmy_core::Stamp::new(Hlc::new(base, 0), b.node_id(), b.epoch()));
        let _ = make_stage_and_bind(&b, "shop", "orders", stage_name, base + 10);
        let x_meta = b
            .create_index(
                "shop",
                "orders",
                vec![kimmy_core::IndexField::ascending("x")],
                false,
                Some("x_1".into()),
            )
            .unwrap();
        sync_entries(&b, &a);
        let floor_t = Hlc::new(x_meta.created.unwrap().hlc.wall_ms + 10, 0);
        b.adopt_definition_floor("shop", stage_name, floor_t).unwrap();
        let mut cut = cut_of(&a, &b);
        cut.observe(kimmy_core::Stamp::new(floor_t, b.node_id(), b.epoch()));

        let mut tracker = DivergenceTracker::default();
        let mut state = DefinitionState { repair_planned: false, ..Default::default() };
        let mut stalls = PeerStalls::new();
        let mut report = RoundReport::default();

        for _ in 0..2 {
            let round = probe_round(&a, &b, cut.clone(), [stage_id]);
            fold_definition_round(
                &a,
                &mut tracker,
                &mut state,
                &mut stalls,
                b.node_id(),
                "127.0.0.1:9".parse().unwrap(),
                round,
                &mut report,
            );
        }

        assert_eq!(
            a.get_collection("shop", stage_name).unwrap().definition_floor,
            None,
            "with divergence_repair off, no floor is adopted"
        );
        assert!(
            a.get_collection("shop", stage_name).unwrap().index("x_1").is_some(),
            "with divergence_repair off, x_1 stays"
        );
        assert_eq!(report.repair.definition_floors_adopted, 0);
        assert_eq!(
            tracker.definition_confirmed_count(),
            1,
            "with divergence_repair off, the finding stands"
        );
    }

    /// A definition floor is always a drop's time and never a binding's stamp: when member M serves
    /// a bound stage holding index `i`, receives a late hidden creation of the identity above the
    /// binding, and runs `reconcile_late_drops`, neither the identity nor the served stage gets a
    /// floor at the binding's stamp, M's backup restores cleanly, and a peer probing M through the
    /// definition probe adopts no floor and keeps `i`.
    #[test]
    fn a_peer_probing_a_swapped_stage_after_hidden_creation_and_reconcile_adopts_no_binding_stamp_floor()
     {
        let dir_m = tempfile::tempdir().unwrap();
        let dir_p = tempfile::tempdir().unwrap();
        let dir_o = tempfile::tempdir().unwrap();
        let m = Engine::open(&dir_m.path().join("m.redb")).unwrap();
        let peer = Engine::open(&dir_p.path().join("p.redb")).unwrap();
        let other = Engine::open(&dir_o.path().join("o.redb")).unwrap();

        let base = kimmy_storage::physical_now_ms() + 1_000;
        let stage_name = "orders.__stg.bind_a";
        let stage_id = CollectionId::derive("shop", stage_name);
        for e in [&m, &peer, &other] {
            e.advance_clock_past(&kimmy_core::Stamp::new(
                Hlc::new(base, 0),
                e.node_id(),
                e.epoch(),
            ));
        }

        // Step 1: M and peer both serve the bound stage holding index `i_1` (created below bind).
        m.create_collection("shop", "orders").unwrap();
        let deadline = Hlc::new(base + 60_000, 0);
        m.create_stage("shop", stage_name, kimmy_core::MergePolicy::Document, deadline).unwrap();
        let stage_entry = m
            .entries_for_peer(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
            .unwrap()
            .entries
            .into_iter()
            .find(|e| e.kind == kimmy_core::OpKind::CreateCollection && e.collection == stage_id)
            .unwrap();
        let idx_meta = m
            .create_index(
                "shop",
                "orders",
                vec![kimmy_core::IndexField::ascending("i")],
                false,
                Some("i_1".into()),
            )
            .unwrap();
        let bind_stamp = kimmy_core::Stamp::new(
            Hlc::new(idx_meta.created.unwrap().hlc.wall_ms + 20, 0),
            stage_entry.stamp.node,
            stage_entry.stamp.epoch,
        );
        let bind_entry = kimmy_core::OplogEntry {
            stamp: bind_stamp,
            kind: kimmy_core::OpKind::BindCollection,
            collection: CollectionId::derive("shop", "orders"),
            doc_id: None,
            body: Some(
                bson::serialize_to_vec(&kimmy_core::CollectionBind {
                    db: "shop".into(),
                    name: "orders".into(),
                    physical: stage_name.into(),
                })
                .unwrap(),
            ),
            meta: None,
        };
        for target in [&m, &peer] {
            sync_entries(&m, target);
            let mut theirs = kimmy_core::VersionVector::default();
            theirs.observe(bind_entry.stamp);
            let mine = target.witnessed_vector().unwrap();
            let mut out = kimmy_storage::SyncOutcome::default();
            target
                .apply_peer_window_into(
                    &theirs,
                    Some(&mine),
                    std::slice::from_ref(&bind_entry),
                    kimmy_storage::PeerWindow {
                        scanned_to: bind_entry.stamp.hlc,
                        exhausted: true,
                        passed_through: None,
                        asked_partial: false,
                    },
                    &mut out,
                )
                .unwrap();
            target.advance_clock_past(&bind_entry.stamp);
        }
        assert_eq!(m.resolve("shop", "orders").unwrap().physical, stage_name);
        assert!(peer.get_collection("shop", stage_name).unwrap().index("i_1").is_some());

        // Step 2: Another member creates `orders` at a stamp ABOVE the binding, delivered to M,
        // and M runs `reconcile_late_drops` (simulating restart).
        other.advance_clock_past(&kimmy_core::Stamp::new(
            Hlc::new(bind_stamp.hlc.wall_ms + 20, 0),
            other.node_id(),
            other.epoch(),
        ));
        other.create_collection("shop", "orders").unwrap();
        sync_entries(&other, &m);
        m.reconcile_late_drops().unwrap();

        // Step 3: Another stage creation runs the settle pass on M.
        m.create_stage(
            "shop",
            "orders.__stg.bind_b",
            kimmy_core::MergePolicy::Document,
            Hlc::new(bind_stamp.hlc.wall_ms + 60_000, 0),
        )
        .unwrap();

        // M's served stage has NO floor at the binding's stamp, keeps i_1, and backup restores cleanly.
        let stage_m = m.get_collection("shop", stage_name).unwrap();
        assert_ne!(
            stage_m.definition_floor,
            Some(bind_stamp.hlc),
            "the served stage's definition_floor must never be the binding's stamp"
        );
        assert!(stage_m.index("i_1").is_some(), "M keeps i_1");
        let mut backup_bytes = Vec::new();
        m.backup_to(&mut backup_bytes, kimmy_storage::WalkScope::Background).unwrap();
        let restore_dir = tempfile::tempdir().unwrap();
        kimmy_storage::backup::restore(
            &restore_dir.path().join("restored.redb"),
            &mut backup_bytes.as_slice(),
        )
        .expect("M's backup restores cleanly");

        // Peer half: peer probes M through the definition probe (with divergence_repair ON).
        // M sends no binding-stamp floor, peer adopts nothing and keeps i_1.
        let mut cut = cut_of(&peer, &m);
        for (o, h) in m.version_vector().unwrap().iter() {
            cut.observe(kimmy_core::Stamp::new(h, o.node, o.epoch));
        }
        let mut tracker = DivergenceTracker::default();
        let mut state = DefinitionState { repair_planned: true, ..Default::default() };
        let mut stalls = PeerStalls::new();
        let mut report = RoundReport::default();
        let round = probe_round(&peer, &m, cut, []);
        fold_definition_round(
            &peer,
            &mut tracker,
            &mut state,
            &mut stalls,
            m.node_id(),
            "127.0.0.1:9".parse().unwrap(),
            round,
            &mut report,
        );
        assert_eq!(report.repair.definition_floors_adopted, 0, "peer adopts no floor from M");
        let stage_p = peer.get_collection("shop", stage_name).unwrap();
        assert_eq!(stage_p.definition_floor, None, "peer's stage holds no floor");
        assert!(stage_p.index("i_1").is_some(), "peer keeps i_1");
        assert_eq!(tracker.definition_confirmed_count(), 0, "no finding between peer and M");
    }

    /// The tick that lists the collections this node holds prunes the definition
    /// state and the per-peer detail set by them and by the members it still
    /// has. A textual guard, as the repo keeps for a place a contact must call
    /// something: a refactor that drops either call leaves both maps growing with
    /// every peer removed and every collection dropped. The text is read without
    /// its comments, and each call must stand directly in the tick's
    /// `if let Ok(held)` block, not in a branch inside it that may never run.
    #[test]
    fn the_tick_prunes_the_definition_state_and_the_detail_set() {
        let source = include_str!("peers.rs");
        let production = source.split("\n#[cfg(test)]").next().unwrap();
        let code = tick_calls_guard::without_comments(production);
        let block = tick_calls_guard::block_after(&code, "if let Ok(held) = &mine_collections {");
        let direct = tick_calls_guard::at_depth_one(&block);
        for call in [
            "definition_state.prune(held, members.as_ref())",
            "stalls.retain_definition_detail(members.as_ref(), held)",
            "stalls.retain_ledger(held, members.as_ref())",
            "retain_tracker_members(&mut divergence, known.as_ref(), config.divergence_repair)",
        ] {
            assert_eq!(code.matches(call).count(), 1, "{call}: once in the code");
            assert_eq!(direct.matches(call).count(), 1, "{call}: directly in the held block");
        }
        // The clock and the deadlines are read before the listing, so a failed listing
        // does not skip them.
        for call in ["stalls.set_repair_time(", "stalls.expire_repairs()"] {
            assert_eq!(code.matches(call).count(), 1, "{call}: once in the code");
            assert_eq!(block.matches(call).count(), 0, "{call}: not inside the held block");
            let before = code.find("let mine_collections = engine.all_collection_ids()").unwrap();
            assert!(code.find(call).unwrap() < before, "{call}: before the listing");
        }
    }

    /// R7's grace and the switch: a peer down for less than the grace loses no finding (and
    /// no ledger entry); one removed beyond it loses both; with the repair switched off the
    /// tracker is not pruned at all, so the gauges are 0.49's.
    #[test]
    fn a_member_down_inside_the_grace_keeps_its_findings_and_the_switch_off_keeps_049s_gauges() {
        for enabled in [true, false] {
            let mut stalls = PeerStalls::new();
            let mut tracker = kimmy_storage::DivergenceTracker::new();
            let (p, q) = (NodeId::from_bytes([1; 16]), NodeId::from_bytes([2; 16]));
            let (cp, cq) = (kimmy_core::CollectionId(7), kimmy_core::CollectionId(8));
            let held = BTreeSet::from([cp, cq]);
            for (peer, c) in [(p, cp), (q, cq)] {
                tracker.observe_digest(peer, c, true);
                tracker.observe_digest(peer, c, true);
            }
            assert_eq!(tracker.digest_confirmed_count(), 2);
            stalls.set_repair_clock(Duration::ZERO, Duration::from_secs(5));
            stalls.retain_ledger(&held, Some(&BTreeSet::from([p, q])));
            // `p` is down for eleven hours.
            stalls.set_repair_clock(Duration::from_secs(11 * 3600), Duration::from_secs(5));
            let known = stalls.retain_ledger(&held, Some(&BTreeSet::from([q])));
            retain_tracker_members(&mut tracker, known.as_ref(), enabled);
            assert_eq!(tracker.digest_confirmed_count(), 2, "down inside the grace loses nothing");
            // And removed for good: gone with the repair on, kept as 0.49 kept it with it off.
            stalls.set_repair_clock(Duration::from_secs(13 * 3600), Duration::from_secs(5));
            let known = stalls.retain_ledger(&held, Some(&BTreeSet::from([q])));
            retain_tracker_members(&mut tracker, known.as_ref(), enabled);
            assert_eq!(tracker.digest_confirmed_count(), if enabled { 1 } else { 2 });
        }
    }

    /// A repair is not planned while this member or the peer is catching up: either marker
    /// alone gates it, the peer's from this contact's block or from what membership holds,
    /// and a peer that is not catching up does not.
    #[test]
    fn either_side_catching_up_gates_a_repair() {
        use crate::facts::Facts;
        let peer = NodeId::from_bytes([5; 16]);
        let dir = tempfile::tempdir().unwrap();
        let catch_up = crate::catchup::CatchUp::open(dir.path(), Duration::from_secs(120));
        let members = Members::default();
        members.insert_for_test("127.0.0.1:9".parse().unwrap(), peer);
        let mut config =
            ReplicationConfig::new(Vec::new(), "secret".into(), "127.0.0.1:1".parse().unwrap());
        config.catch_up = Some(Arc::clone(&catch_up));
        config.members = Some(members.clone());
        let hear = |catching_up: bool| {
            members.record_peer_facts_for_test(
                peer,
                Facts { boot: vec![1; 16], catching_up, ..Facts::default() },
                Duration::ZERO,
            );
        };
        hear(false);
        assert_eq!(CatchingUp::of(&config, peer, false), CatchingUp::default(), "neither side is");
        assert!(CatchingUp::of(&config, peer, true).peer, "this contact's block says it is");
        hear(true);
        assert!(CatchingUp::of(&config, peer, false).peer, "membership holds that it is");
        hear(false);
        catch_up.mark(crate::facts::CatchUpReason::Snapshot).unwrap();
        let own = CatchingUp::of(&config, peer, false);
        assert!(own.own && !own.peer && own.either(), "this member's marker is set");
    }

    /// A count that cannot be read refuses the repair rather than letting it through.
    #[test]
    fn a_size_gate_count_that_cannot_be_read_is_as_large_as_can_be() {
        assert_eq!(gate_count::<()>(Ok(Some(7))), 7);
        assert_eq!(gate_count::<()>(Ok(None)), 0, "a collection this member does not hold");
        assert_eq!(gate_count(Err(())), u64::MAX);
        let config =
            ReplicationConfig::new(Vec::new(), "secret".into(), "127.0.0.1:1".parse().unwrap());
        assert_eq!(
            repair_gate(&config, false, gate_count(Err(())), config.repair_max_documents),
            RepairGate::TooLarge
        );
    }

    /// The gates before the planner, in order: the switch wins over everything, then a side
    /// catching up, then the size, at the boundary.
    #[test]
    fn the_gates_before_the_planner_are_in_order_and_the_size_gate_is_at_the_boundary() {
        let mut config =
            ReplicationConfig::new(Vec::new(), "secret".into(), "127.0.0.1:1".parse().unwrap());
        assert_eq!(repair_gate(&config, false, 10, 10), RepairGate::Open, "at the gate");
        assert_eq!(repair_gate(&config, false, 11, 10), RepairGate::TooLarge);
        assert_eq!(repair_gate(&config, true, 11, 10), RepairGate::CatchingUp, "before size");
        config.divergence_repair = false;
        assert_eq!(repair_gate(&config, true, 11, 10), RepairGate::Disabled, "before all");
    }

    /// The tick's three repair plans read the catching-up marker the peer's block carried on
    /// this contact (`outcome.peer_catching_up`) beside what membership holds. No end-to-end
    /// test sees each plan's share: a count repair's replay planned from a peer catching up
    /// also waits in `repair_due`, and the document and definition repairs need a confirmed
    /// digest finding against such a peer. Textual, like the guards above.
    #[test]
    fn the_tick_plans_every_repair_with_what_this_contact_said_of_catching_up() {
        let source = include_str!("peers.rs");
        let production = source.split("\n#[cfg(test)]").next().unwrap();
        let code = tick_calls_guard::compact(&tick_calls_guard::without_comments(production));
        assert_eq!(
            code.matches("letcatching_up=CatchingUp::of(&config,node,outcome.peer_catching_up);")
                .count(),
            1,
            "the tick reads this contact's block for the plans"
        );
        for call in [
            "plan_count_repairs(&engine,&divergence,&mutstalls,node,peer,catching_up,);",
            "&digest_confirmed,catching_up,);",
            "&definition_confirmed,catching_up,);",
        ] {
            assert_eq!(code.matches(call).count(), 1, "{call}: planned without it");
        }
    }

    /// The tick plans a document repair from each confirmed digest finding and a definition
    /// repair from each confirmed definition finding, and forgets the cooldown of a finding
    /// that cleared: a refactor that drops any of the four leaves a finding no repair is
    /// ever planned from, or a cooldown that never clears. Textual, like the guard above.
    #[test]
    fn the_tick_plans_and_forgets_both_repairs() {
        let source = include_str!("peers.rs");
        let production = source.split("\n#[cfg(test)]").next().unwrap();
        let code = tick_calls_guard::without_comments(production);
        for call in [
            "plan_digest_repairs(\n",
            "plan_definition_repairs(\n",
            "stalls.retain_digest(node, &digest_confirmed)",
            "stalls.retain_definition(node, &definition_confirmed)",
            "divergence.digest_confirmed_against(node)",
            "divergence.definition_confirmed_against(node)",
        ] {
            let compact: String = code.split_whitespace().collect();
            let want: String = call.split_whitespace().collect();
            let defined = compact.matches(&format!("fn{want}")).count();
            assert!(
                compact.matches(&want).count() > defined,
                "{call}: not called by the tick (only defined)"
            );
        }
    }

    /// The storms run the loop's tick (`peers/revc_storm_tests.rs`), and after the count half
    /// moved into `fold_check` and `plan_count_repairs` and the tracker's pruning into
    /// `retain_tracker_members` they stopped doing so without any test failing, so they said
    /// nothing of those. Textual, like the guards above: the storm tick must **call** each of
    /// the functions the loop's tick calls for the count half, the tracker and the ledger (a
    /// call site, not the function's own definition, which the loop's text holds too), none of
    /// the pre-merge inline forms, and the count check, the digest fold and the count planner in
    /// that order: the planner reads what the digest fold did to the finding (a compared-equal
    /// digest quiets a suspended one), so a tick that plans first never exercises it.
    #[test]
    fn the_storm_tick_calls_what_the_loops_tick_calls() {
        let production = include_str!("peers.rs").split("\n#[cfg(test)]").next().unwrap();
        let loop_code = tick_calls_guard::compact(&tick_calls_guard::without_comments(production));
        let storm_code = tick_calls_guard::compact(&tick_calls_guard::without_comments(
            include_str!("peers/revc_storm_tests.rs"),
        ));
        for call in [
            "fold_check",
            "plan_count_repairs",
            "retain_tracker_members",
            "fold_digest_round",
            "fold_definition_round",
            "plan_digest_repairs",
            "plan_definition_repairs",
            "advance_probe_on",
            ".retain_ledger",
            ".retain_digest",
            ".retain_definition",
            ".set_repair_time",
            ".set_repair_clock",
            ".expire_repairs",
        ] {
            assert!(
                !tick_calls_guard::call_sites(&loop_code, call).is_empty(),
                "{call}: the loop no longer calls it; update the guard"
            );
            assert!(
                !tick_calls_guard::call_sites(&storm_code, call).is_empty(),
                "{call}: the storm tick does not call it"
            );
        }
        for form in ["divergence.observe(", "divergence.retain_members(", ".retain_repaired("] {
            assert!(
                !storm_code.contains(form),
                "{form}: an inline form of what the loop reaches through its functions"
            );
        }
        for (what, code) in [("loop", &loop_code), ("storm", &storm_code)] {
            let first = |call| {
                *tick_calls_guard::call_sites(code, call)
                    .first()
                    .unwrap_or_else(|| panic!("{what}: no call site of {call}"))
            };
            assert!(
                first("fold_check") < first("fold_digest_round")
                    && first("fold_digest_round") < first("plan_count_repairs"),
                "{what}: the count check, the digest fold and the count planner must run in \
                 that order"
            );
        }
    }

    /// The text handling of the guard above, with a test of its own so the guard
    /// is known to see what it claims to.
    mod tick_calls_guard {
        /// The text with every whitespace character removed, so a call split over lines
        /// matches however rustfmt wrapped it.
        pub(super) fn compact(text: &str) -> String {
            text.split_whitespace().collect()
        }

        /// Where `name` is called in compacted text: its occurrences followed by `(`, not
        /// preceded by `fn` (its own definition) or by an identifier character (a longer name);
        /// a method is named with its dot (`.retain_ledger`).
        pub(super) fn call_sites(compact: &str, name: &str) -> Vec<usize> {
            let needle = format!("{name}(");
            compact
                .match_indices(&needle)
                .map(|(at, _)| at)
                .filter(|&at| {
                    // A method (`.name`) has its receiver glued to it in compacted text.
                    if name.starts_with('.') {
                        return true;
                    }
                    let before = &compact[..at];
                    let ident =
                        before.chars().next_back().is_some_and(|c| c.is_alphanumeric() || c == '_');
                    !before.ends_with("fn") && !ident
                })
                .collect()
        }

        /// Line comments and block comments removed, so a call that is only
        /// written in one is not counted.
        pub(super) fn without_comments(source: &str) -> String {
            let mut out = String::new();
            let mut rest = source;
            while !rest.is_empty() {
                if let Some(tail) = rest.strip_prefix("//") {
                    rest = tail.find('\n').map_or("", |n| &tail[n..]);
                } else if let Some(tail) = rest.strip_prefix("/*") {
                    rest = tail.find("*/").map_or("", |n| &tail[n + 2..]);
                } else {
                    let c = rest.chars().next().unwrap();
                    out.push(c);
                    rest = &rest[c.len_utf8()..];
                }
            }
            out
        }

        /// The text between the braces of the block `opening` ends with.
        pub(super) fn block_after(code: &str, opening: &str) -> String {
            assert_eq!(code.matches(opening).count(), 1, "{opening}: the one block");
            let start = code.find(opening).unwrap() + opening.len();
            let mut depth = 1usize;
            for (at, c) in code[start..].char_indices() {
                match c {
                    '{' => depth += 1,
                    '}' => {
                        depth -= 1;
                        if depth == 0 {
                            return code[start..start + at].to_string();
                        }
                    }
                    _ => {}
                }
            }
            panic!("{opening}: the block does not close");
        }

        /// A block's own statements: whatever sits inside a nested brace pair
        /// (a branch, a loop, a closure) is left out.
        pub(super) fn at_depth_one(block: &str) -> String {
            let mut depth = 0usize;
            let mut out = String::new();
            for c in block.chars() {
                match c {
                    '{' => depth += 1,
                    '}' => depth -= 1,
                    _ if depth == 0 => out.push(c),
                    _ => {}
                }
            }
            out
        }

        #[test]
        fn a_call_in_a_comment_or_under_a_branch_is_not_a_call() {
            let call = "definition_state.prune(held)";
            let commented =
                format!("if let Ok(held) = &x {{\n // {call};\n /* {call} */ other();\n}}");
            let code = without_comments(&commented);
            let block = block_after(&code, "if let Ok(held) = &x {");
            assert_eq!(at_depth_one(&block).matches(call).count(), 0, "commented out");
            let branched = format!("if let Ok(held) = &x {{\n if false {{ {call}; }}\n}}");
            let code = without_comments(&branched);
            let block = block_after(&code, "if let Ok(held) = &x {");
            assert_eq!(at_depth_one(&block).matches(call).count(), 0, "under a branch");
            let live = format!("if let Ok(held) = &x {{\n {call};\n}}");
            let block = block_after(&without_comments(&live), "if let Ok(held) = &x {");
            assert_eq!(at_depth_one(&block).matches(call).count(), 1, "a live call is seen");
        }

        #[test]
        fn a_definition_or_a_longer_name_is_not_a_call_site() {
            let text = compact(
                "fn fold_check(a: A) {}\n fn plan(b: B) { refold_check(b); stalls\n .retain_ledger(x); \
                 fold_check(\n c); }",
            );
            assert_eq!(call_sites(&text, "fold_check").len(), 1, "only the call, over two lines");
            assert_eq!(call_sites(&text, ".retain_ledger").len(), 1, "a method named by its dot");
            assert!(call_sites(&text, "plan_count_repairs").is_empty());
        }
    }

    mod push_notify_loop_tests {
        use super::*;
        use std::sync::atomic::{AtomicU64, Ordering};
        use tokio::net::TcpListener;

        const SECRET: &str = "push-notify-loop-secret";

        #[test]
        fn choose_contacts_with_wake_targets_ready_woken_peers_and_keeps_safety_gates() {
            let p1: SocketAddr = "127.0.0.1:7101".parse().unwrap();
            let p2: SocketAddr = "127.0.0.1:7102".parse().unwrap();
            let p3: SocketAddr = "127.0.0.1:7103".parse().unwrap();
            let peers = BTreeSet::from([p1, p2, p3]);
            let now = Instant::now();
            let mut health = PeerHealth::new(2, Duration::from_secs(5));
            // Back off p2 so a wake targeting p2 must NOT bypass backoff.
            health.failed(p2, now);

            let wake = BTreeSet::from([p1, p2]);
            let contacts = choose_contacts_with_wake(
                &peers,
                &BTreeSet::new(),
                &[],
                &[],
                &mut health,
                now,
                Some(&wake),
            );
            assert_eq!(
                contacts.queue,
                vec![p1],
                "only ready woken peer is picked; backed-off p2 skipped"
            );

            // Carried peers keep priority and fanout cap is still enforced.
            let carried = BTreeSet::from([p3]);
            let wake_all = BTreeSet::from([p1, p3]);
            let contacts = choose_contacts_with_wake(
                &peers,
                &carried,
                &[],
                &[],
                &mut health,
                now,
                Some(&wake_all),
            );
            assert_eq!(
                contacts.queue,
                vec![p3, p1],
                "carried runs first; no duplicates; within fanout=2"
            );
        }

        #[tokio::test]
        async fn push_notify_wakes_peer_pull_ahead_of_long_sync_interval_and_ignores_stale_hints() {
            let dir_a = tempfile::tempdir().unwrap();
            let dir_b = tempfile::tempdir().unwrap();
            let engine_a = Arc::new(Engine::open(&dir_a.path().join("a.redb")).unwrap());
            let engine_b = Arc::new(Engine::open(&dir_b.path().join("b.redb")).unwrap());

            let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr_a = listener_a.local_addr().unwrap();
            let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr_b = listener_b.local_addr().unwrap();

            let wake_a = crate::push_notify::PullWake::new();
            let wake_b = crate::push_notify::PullWake::new();
            let members_a = Members::default();
            members_a.insert_for_test(addr_b, engine_b.node_id());
            let members_b = Members::default();
            members_b.insert_for_test(addr_a, engine_a.node_id());

            let serve_a = tokio::spawn(crate::transport::serve_with_wake(
                Arc::clone(&engine_a),
                listener_a,
                SECRET.into(),
                None,
                None,
                None,
                Arc::new(crate::tls::ClusterTls::new().unwrap()),
                Some(members_a.clone()),
                Some(wake_a.clone()),
            ));
            let serve_b = tokio::spawn(crate::transport::serve_with_wake(
                Arc::clone(&engine_b),
                listener_b,
                SECRET.into(),
                None,
                None,
                None,
                Arc::new(crate::tls::ClusterTls::new().unwrap()),
                Some(members_b.clone()),
                Some(wake_b.clone()),
            ));

            let sent_a = Arc::new(AtomicU64::new(0));
            let woke_b = Arc::new(AtomicU64::new(0));

            let mut cfg_a = ReplicationConfig::new(vec![], SECRET.into(), addr_a);
            cfg_a.sync_interval = Duration::from_secs(60);
            cfg_a.members = Some(members_a);
            cfg_a.push_notify_enabled = true;
            cfg_a.push_notify_debounce = Duration::from_millis(15);
            cfg_a.pull_wake = Some(wake_a);
            cfg_a.on_push_notify_sent = Some(Arc::new({
                let sent_a = Arc::clone(&sent_a);
                move |n| {
                    sent_a.fetch_add(n, Ordering::Relaxed);
                }
            }));

            let mut cfg_b = ReplicationConfig::new(vec![], SECRET.into(), addr_b);
            cfg_b.sync_interval = Duration::from_secs(60);
            cfg_b.members = Some(members_b);
            cfg_b.push_notify_enabled = true;
            cfg_b.push_notify_debounce = Duration::from_millis(15);
            cfg_b.pull_wake = Some(wake_b.clone());
            cfg_b.on_push_notify_woke_pull = Some(Arc::new({
                let woke_b = Arc::clone(&woke_b);
                move |n| {
                    woke_b.fetch_add(n, Ordering::Relaxed);
                }
            }));

            let loop_a = tokio::spawn(replicate(Arc::clone(&engine_a), cfg_a));
            let loop_b = tokio::spawn(replicate(Arc::clone(&engine_b), cfg_b));

            // Let initial startup tick finish so the 60s timer is idle.
            tokio::time::sleep(Duration::from_millis(200)).await;
            let woke_before = woke_b.load(Ordering::Relaxed);

            // Commit on A and verify B pulls promptly well ahead of the 60s sync interval.
            let coll_a = engine_a.create_collection("app", "orders").unwrap();
            engine_a.insert(&coll_a, bson::doc! { "item": "rocket" }).unwrap();

            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                if let Ok(coll_b) = engine_b.get_collection("app", "orders")
                    && engine_b.count(&coll_b, kimmy_storage::WalkScope::Request).unwrap_or(0) == 1
                {
                    break;
                }
                assert!(Instant::now() < deadline, "peer B did not pull via push-notify within 5s");
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            assert!(sent_a.load(Ordering::Relaxed) >= 1, "A sent at least one notify");
            assert!(woke_b.load(Ordering::Relaxed) > woke_before, "B woke its pull loop on Notify");

            // Wait briefly for any trailing notify to settle, then send a stale hint (hlc <= witnessed)
            // and verify B does not wake again.
            tokio::time::sleep(Duration::from_millis(150)).await;
            let woke_settled = woke_b.load(Ordering::Relaxed);
            let witnessed_a = crate::push_notify::max_hlc_for_node(
                &engine_b.witnessed_figure().unwrap(),
                engine_a.node_id(),
            );
            assert!(witnessed_a > kimmy_core::Hlc::ZERO);
            wake_b.wake(engine_a.node_id(), witnessed_a);
            tokio::time::sleep(Duration::from_millis(150)).await;
            assert_eq!(
                woke_b.load(Ordering::Relaxed),
                woke_settled,
                "stale hint at or below witnessed watermark must not wake pull loop"
            );

            loop_a.abort();
            loop_b.abort();
            serve_a.abort();
            serve_b.abort();
        }

        #[tokio::test]
        async fn push_notify_disabled_does_not_send_or_wake() {
            let dir_a = tempfile::tempdir().unwrap();
            let dir_b = tempfile::tempdir().unwrap();
            let engine_a = Arc::new(Engine::open(&dir_a.path().join("a.redb")).unwrap());
            let engine_b = Arc::new(Engine::open(&dir_b.path().join("b.redb")).unwrap());

            let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr_a = listener_a.local_addr().unwrap();
            let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr_b = listener_b.local_addr().unwrap();

            let members_a = Members::default();
            members_a.insert_for_test(addr_b, engine_b.node_id());
            let members_b = Members::default();
            members_b.insert_for_test(addr_a, engine_a.node_id());

            let serve_a = tokio::spawn(crate::transport::serve_with(
                Arc::clone(&engine_a),
                listener_a,
                SECRET.into(),
                None,
                None,
                None,
                Arc::new(crate::tls::ClusterTls::new().unwrap()),
                Some(members_a.clone()),
            ));
            let serve_b = tokio::spawn(crate::transport::serve_with(
                Arc::clone(&engine_b),
                listener_b,
                SECRET.into(),
                None,
                None,
                None,
                Arc::new(crate::tls::ClusterTls::new().unwrap()),
                Some(members_b.clone()),
            ));

            let sent_a = Arc::new(AtomicU64::new(0));
            let woke_b = Arc::new(AtomicU64::new(0));
            let wake_b = crate::push_notify::PullWake::new();

            let mut cfg_a = ReplicationConfig::new(vec![], SECRET.into(), addr_a);
            cfg_a.sync_interval = Duration::from_secs(60);
            cfg_a.members = Some(members_a);
            cfg_a.push_notify_enabled = false;
            cfg_a.on_push_notify_sent = Some(Arc::new({
                let sent_a = Arc::clone(&sent_a);
                move |n| {
                    sent_a.fetch_add(n, Ordering::Relaxed);
                }
            }));

            let mut cfg_b = ReplicationConfig::new(vec![], SECRET.into(), addr_b);
            cfg_b.sync_interval = Duration::from_secs(60);
            cfg_b.members = Some(members_b);
            cfg_b.push_notify_enabled = false;
            cfg_b.pull_wake = Some(wake_b.clone());
            cfg_b.on_push_notify_woke_pull = Some(Arc::new({
                let woke_b = Arc::clone(&woke_b);
                move |n| {
                    woke_b.fetch_add(n, Ordering::Relaxed);
                }
            }));

            let loop_a = tokio::spawn(replicate(Arc::clone(&engine_a), cfg_a));
            let loop_b = tokio::spawn(replicate(Arc::clone(&engine_b), cfg_b));

            tokio::time::sleep(Duration::from_millis(200)).await;
            let coll_a = engine_a.create_collection("app", "orders").unwrap();
            engine_a.insert(&coll_a, bson::doc! { "item": "silent" }).unwrap();
            // Even a manual wake hint must be ignored while push_notify_enabled is false.
            wake_b.wake(engine_a.node_id(), kimmy_core::Hlc::new(u64::MAX / 2, 0));

            tokio::time::sleep(Duration::from_millis(350)).await;
            assert_eq!(sent_a.load(Ordering::Relaxed), 0, "disabled driver sends nothing");
            assert_eq!(woke_b.load(Ordering::Relaxed), 0, "disabled loop ignores wake hints");
            assert!(
                engine_b.get_collection("app", "orders").is_err(),
                "without push-notify, B waits for its 60s timer pull"
            );

            loop_a.abort();
            loop_b.abort();
            serve_a.abort();
            serve_b.abort();
        }

        #[tokio::test]
        async fn push_notify_zero_debounce_delivers_without_overwriting_woken_peers() {
            let dir_a = tempfile::tempdir().unwrap();
            let dir_b = tempfile::tempdir().unwrap();
            let engine_a = Arc::new(Engine::open(&dir_a.path().join("a.redb")).unwrap());
            let engine_b = Arc::new(Engine::open(&dir_b.path().join("b.redb")).unwrap());

            let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr_a = listener_a.local_addr().unwrap();
            let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr_b = listener_b.local_addr().unwrap();

            let wake_a = crate::push_notify::PullWake::new();
            let wake_b = crate::push_notify::PullWake::new();
            let members_a = Members::default();
            members_a.insert_for_test(addr_b, engine_b.node_id());
            let members_b = Members::default();
            members_b.insert_for_test(addr_a, engine_a.node_id());

            let serve_a = tokio::spawn(crate::transport::serve_with_wake(
                Arc::clone(&engine_a),
                listener_a,
                SECRET.into(),
                None,
                None,
                None,
                Arc::new(crate::tls::ClusterTls::new().unwrap()),
                Some(members_a.clone()),
                Some(wake_a.clone()),
            ));
            let serve_b = tokio::spawn(crate::transport::serve_with_wake(
                Arc::clone(&engine_b),
                listener_b,
                SECRET.into(),
                None,
                None,
                None,
                Arc::new(crate::tls::ClusterTls::new().unwrap()),
                Some(members_b.clone()),
                Some(wake_b.clone()),
            ));

            let woke_b = Arc::new(AtomicU64::new(0));

            let mut cfg_a = ReplicationConfig::new(vec![], SECRET.into(), addr_a);
            cfg_a.sync_interval = Duration::from_secs(60);
            cfg_a.members = Some(members_a);
            cfg_a.push_notify_enabled = true;
            cfg_a.push_notify_debounce = Duration::ZERO;
            cfg_a.pull_wake = Some(wake_a);

            let mut cfg_b = ReplicationConfig::new(vec![], SECRET.into(), addr_b);
            cfg_b.sync_interval = Duration::from_secs(60);
            cfg_b.members = Some(members_b);
            cfg_b.push_notify_enabled = true;
            cfg_b.push_notify_debounce = Duration::ZERO;
            cfg_b.pull_wake = Some(wake_b.clone());
            cfg_b.on_push_notify_woke_pull = Some(Arc::new({
                let woke_b = Arc::clone(&woke_b);
                move |n| {
                    woke_b.fetch_add(n, Ordering::Relaxed);
                }
            }));

            let loop_a = tokio::spawn(replicate(Arc::clone(&engine_a), cfg_a));
            let loop_b = tokio::spawn(replicate(Arc::clone(&engine_b), cfg_b));

            tokio::time::sleep(Duration::from_millis(200)).await;
            let coll_a = engine_a.create_collection("app", "fast").unwrap();
            for i in 0..5 {
                engine_a.insert(&coll_a, bson::doc! { "seq": i }).unwrap();
            }

            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                if let Ok(coll_b) = engine_b.get_collection("app", "fast")
                    && engine_b.count(&coll_b, kimmy_storage::WalkScope::Request).unwrap_or(0) == 5
                {
                    break;
                }
                assert!(Instant::now() < deadline, "zero-debounce writes did not converge on B");
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            assert!(woke_b.load(Ordering::Relaxed) >= 1, "B woke on zero-debounce Notify");

            loop_a.abort();
            loop_b.abort();
            serve_a.abort();
            serve_b.abort();
        }

        async fn start_paused_drop_purge(engine: &Arc<Engine>) -> tokio::task::JoinHandle<()> {
            let coll = engine.create_collection("local", "to_drop").unwrap();
            let rows = kimmy_storage::engine::DROP_PURGE_CHUNK * 2 + 7;
            engine
                .insert_many(&coll, (0..rows).map(|i| bson::doc! { "_id": i as i64 }).collect())
                .unwrap();
            engine.allow_purge_chunks(1);
            engine.drop_collection("local", "to_drop").unwrap();
            let purger = tokio::spawn({
                let engine = Arc::clone(engine);
                async move {
                    let _ = engine.run_drop_purger().await;
                }
            });
            let deadline = Instant::now() + Duration::from_secs(5);
            while !engine.is_purge_active() {
                assert!(Instant::now() < deadline, "drop purger never became active");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            purger
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn push_notify_defers_early_wake_while_drop_purge_is_active_and_converges_on_sync_interval()
         {
            let dir_a = tempfile::tempdir().unwrap();
            let dir_b = tempfile::tempdir().unwrap();
            let engine_a = Arc::new(Engine::open(&dir_a.path().join("a.redb")).unwrap());
            let engine_b = Arc::new(Engine::open(&dir_b.path().join("b.redb")).unwrap());

            let purger_b = start_paused_drop_purge(&engine_b).await;

            let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr_a = listener_a.local_addr().unwrap();
            let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr_b = listener_b.local_addr().unwrap();

            let wake_a = crate::push_notify::PullWake::new();
            let wake_b = crate::push_notify::PullWake::new();
            let members_a = Members::default();
            members_a.insert_for_test(addr_b, engine_b.node_id());
            let members_b = Members::default();
            members_b.insert_for_test(addr_a, engine_a.node_id());

            let serve_a = tokio::spawn(crate::transport::serve_with_wake(
                Arc::clone(&engine_a),
                listener_a,
                SECRET.into(),
                None,
                None,
                None,
                Arc::new(crate::tls::ClusterTls::new().unwrap()),
                Some(members_a.clone()),
                Some(wake_a.clone()),
            ));
            let serve_b = tokio::spawn(crate::transport::serve_with_wake(
                Arc::clone(&engine_b),
                listener_b,
                SECRET.into(),
                None,
                None,
                None,
                Arc::new(crate::tls::ClusterTls::new().unwrap()),
                Some(members_b.clone()),
                Some(wake_b.clone()),
            ));

            let sent_a = Arc::new(AtomicU64::new(0));
            let woke_b = Arc::new(AtomicU64::new(0));

            let mut cfg_a = ReplicationConfig::new(vec![], SECRET.into(), addr_a);
            cfg_a.sync_interval = Duration::from_secs(60);
            cfg_a.members = Some(members_a);
            cfg_a.push_notify_enabled = true;
            cfg_a.push_notify_debounce = Duration::from_millis(15);
            cfg_a.pull_wake = Some(wake_a);
            cfg_a.on_push_notify_sent = Some(Arc::new({
                let sent_a = Arc::clone(&sent_a);
                move |n| {
                    sent_a.fetch_add(n, Ordering::Relaxed);
                }
            }));

            let mut cfg_b = ReplicationConfig::new(vec![], SECRET.into(), addr_b);
            cfg_b.sync_interval = Duration::from_millis(400);
            cfg_b.members = Some(members_b);
            cfg_b.push_notify_enabled = true;
            cfg_b.push_notify_debounce = Duration::from_millis(15);
            cfg_b.pull_wake = Some(wake_b);
            cfg_b.on_push_notify_woke_pull = Some(Arc::new({
                let woke_b = Arc::clone(&woke_b);
                move |n| {
                    woke_b.fetch_add(n, Ordering::Relaxed);
                }
            }));

            let loop_a = tokio::spawn(replicate(Arc::clone(&engine_a), cfg_a));
            let loop_b = tokio::spawn(replicate(Arc::clone(&engine_b), cfg_b));

            tokio::time::sleep(Duration::from_millis(150)).await;
            let coll_a = engine_a.create_collection("app", "coalesce").unwrap();
            for i in 0..3 {
                engine_a.insert(&coll_a, bson::doc! { "seq": i }).unwrap();
                tokio::time::sleep(Duration::from_millis(40)).await;
            }

            // Replication still converges via B's periodic sync_interval, without early push-notify wakes.
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                if let Ok(coll_b) = engine_b.get_collection("app", "coalesce")
                    && engine_b.count(&coll_b, kimmy_storage::WalkScope::Request).unwrap_or(0) == 3
                {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "B did not converge on sync_interval during active purge"
                );
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            assert!(sent_a.load(Ordering::Relaxed) >= 1, "A sent Notify hints");
            assert_eq!(
                woke_b.load(Ordering::Relaxed),
                0,
                "B must not trigger early push-notify pull wakes while drop_purger is active"
            );

            engine_b.open_purge_gate();
            purger_b.abort();
            let _ = purger_b.await;
            loop_a.abort();
            loop_b.abort();
            serve_a.abort();
            serve_b.abort();
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn push_notify_resumes_immediately_after_drop_purge_finishes() {
            let dir_a = tempfile::tempdir().unwrap();
            let dir_b = tempfile::tempdir().unwrap();
            let engine_a = Arc::new(Engine::open(&dir_a.path().join("a.redb")).unwrap());
            let engine_b = Arc::new(Engine::open(&dir_b.path().join("b.redb")).unwrap());

            let purger_b = start_paused_drop_purge(&engine_b).await;

            let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr_a = listener_a.local_addr().unwrap();
            let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr_b = listener_b.local_addr().unwrap();

            let wake_a = crate::push_notify::PullWake::new();
            let wake_b = crate::push_notify::PullWake::new();
            let members_a = Members::default();
            members_a.insert_for_test(addr_b, engine_b.node_id());
            let members_b = Members::default();
            members_b.insert_for_test(addr_a, engine_a.node_id());

            let serve_a = tokio::spawn(crate::transport::serve_with_wake(
                Arc::clone(&engine_a),
                listener_a,
                SECRET.into(),
                None,
                None,
                None,
                Arc::new(crate::tls::ClusterTls::new().unwrap()),
                Some(members_a.clone()),
                Some(wake_a.clone()),
            ));
            let serve_b = tokio::spawn(crate::transport::serve_with_wake(
                Arc::clone(&engine_b),
                listener_b,
                SECRET.into(),
                None,
                None,
                None,
                Arc::new(crate::tls::ClusterTls::new().unwrap()),
                Some(members_b.clone()),
                Some(wake_b.clone()),
            ));

            let sent_a = Arc::new(AtomicU64::new(0));
            let woke_b = Arc::new(AtomicU64::new(0));

            let mut cfg_a = ReplicationConfig::new(vec![], SECRET.into(), addr_a);
            cfg_a.sync_interval = Duration::from_secs(60);
            cfg_a.members = Some(members_a);
            cfg_a.push_notify_enabled = true;
            cfg_a.push_notify_debounce = Duration::from_millis(15);
            cfg_a.pull_wake = Some(wake_a);
            cfg_a.on_push_notify_sent = Some(Arc::new({
                let sent_a = Arc::clone(&sent_a);
                move |n| {
                    sent_a.fetch_add(n, Ordering::Relaxed);
                }
            }));

            let mut cfg_b = ReplicationConfig::new(vec![], SECRET.into(), addr_b);
            cfg_b.sync_interval = Duration::from_secs(60);
            cfg_b.members = Some(members_b);
            cfg_b.push_notify_enabled = true;
            cfg_b.push_notify_debounce = Duration::from_millis(15);
            cfg_b.pull_wake = Some(wake_b);
            cfg_b.on_push_notify_woke_pull = Some(Arc::new({
                let woke_b = Arc::clone(&woke_b);
                move |n| {
                    woke_b.fetch_add(n, Ordering::Relaxed);
                }
            }));

            let loop_a = tokio::spawn(replicate(Arc::clone(&engine_a), cfg_a));
            let loop_b = tokio::spawn(replicate(Arc::clone(&engine_b), cfg_b));

            // Let initial startup tick settle so the 60s timer is idle.
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert_eq!(woke_b.load(Ordering::Relaxed), 0);

            // Commit on A while B's drop purge is active: A notifies, B must stay asleep.
            let coll_a = engine_a.create_collection("app", "resume").unwrap();
            engine_a.insert(&coll_a, bson::doc! { "item": "during_purge" }).unwrap();

            let deadline = Instant::now() + Duration::from_secs(5);
            while sent_a.load(Ordering::Relaxed) == 0 {
                assert!(Instant::now() < deadline, "A did not send Notify");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
            assert_eq!(
                woke_b.load(Ordering::Relaxed),
                0,
                "Notify hint must not wake pull loop while drop purge is active"
            );
            assert!(
                engine_b.get_collection("app", "resume").is_err(),
                "B must not pull ahead of 60s sync_interval while drop purge is active"
            );

            // Finish B's drop purge: pending hint immediately wakes B ahead of the 60s sync interval.
            engine_b.open_purge_gate();
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                if let Ok(coll_b) = engine_b.get_collection("app", "resume")
                    && engine_b.count(&coll_b, kimmy_storage::WalkScope::Request).unwrap_or(0) == 1
                {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "B did not wake promptly after drop purge finished"
                );
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            assert!(!engine_b.is_purge_active());
            assert!(
                woke_b.load(Ordering::Relaxed) >= 1,
                "B woke via push-notify after purge ended"
            );

            // Subsequent writes also wake immediately ahead of the 60s sync interval.
            tokio::time::sleep(Duration::from_millis(100)).await;
            let woke_after_first = woke_b.load(Ordering::Relaxed);
            engine_a.insert(&coll_a, bson::doc! { "item": "after_purge" }).unwrap();
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                if let Ok(coll_b) = engine_b.get_collection("app", "resume")
                    && engine_b.count(&coll_b, kimmy_storage::WalkScope::Request).unwrap_or(0) == 2
                {
                    break;
                }
                assert!(Instant::now() < deadline, "B did not wake for subsequent write");
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            assert!(
                woke_b.load(Ordering::Relaxed) > woke_after_first,
                "push-notify continues waking pulls normally once purge is inactive"
            );

            purger_b.abort();
            let _ = purger_b.await;
            loop_a.abort();
            loop_b.abort();
            serve_a.abort();
            serve_b.abort();
        }

        #[tokio::test]
        async fn push_notify_leading_edge_wakes_idle_peer_ahead_of_large_debounce_and_coalesces_follow_up_burst()
         {
            let dir_a = tempfile::tempdir().unwrap();
            let dir_b = tempfile::tempdir().unwrap();
            let engine_a = Arc::new(Engine::open(&dir_a.path().join("a.redb")).unwrap());
            let engine_b = Arc::new(Engine::open(&dir_b.path().join("b.redb")).unwrap());

            let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr_a = listener_a.local_addr().unwrap();
            let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr_b = listener_b.local_addr().unwrap();

            let wake_a = crate::push_notify::PullWake::new();
            let wake_b = crate::push_notify::PullWake::new();
            let members_a = Members::default();
            members_a.insert_for_test(addr_b, engine_b.node_id());
            let members_b = Members::default();
            members_b.insert_for_test(addr_a, engine_a.node_id());

            let serve_a = tokio::spawn(crate::transport::serve_with_wake(
                Arc::clone(&engine_a),
                listener_a,
                SECRET.into(),
                None,
                None,
                None,
                Arc::new(crate::tls::ClusterTls::new().unwrap()),
                Some(members_a.clone()),
                Some(wake_a.clone()),
            ));
            let serve_b = tokio::spawn(crate::transport::serve_with_wake(
                Arc::clone(&engine_b),
                listener_b,
                SECRET.into(),
                None,
                None,
                None,
                Arc::new(crate::tls::ClusterTls::new().unwrap()),
                Some(members_b.clone()),
                Some(wake_b.clone()),
            ));

            // Create and sync the collection before starting the push-notify loops so both
            // sender debouncer and receiver pull-wake pacing start completely idle.
            let coll_a = engine_a.create_collection("app", "leading").unwrap();
            crate::transport::sync_once(&engine_b, addr_a, SECRET, None).await.unwrap();
            let coll_b = engine_b.get_collection("app", "leading").unwrap();

            let sent_a = Arc::new(AtomicU64::new(0));
            let coalesced_a = Arc::new(AtomicU64::new(0));
            let woke_b = Arc::new(AtomicU64::new(0));

            let debounce = Duration::from_millis(1_500);
            let mut cfg_a = ReplicationConfig::new(vec![], SECRET.into(), addr_a);
            cfg_a.sync_interval = Duration::from_secs(60);
            cfg_a.members = Some(members_a);
            cfg_a.push_notify_enabled = true;
            cfg_a.push_notify_debounce = debounce;
            cfg_a.pull_wake = Some(wake_a);
            cfg_a.on_push_notify_sent = Some(Arc::new({
                let sent_a = Arc::clone(&sent_a);
                move |n| {
                    sent_a.fetch_add(n, Ordering::Relaxed);
                }
            }));
            cfg_a.on_push_notify_coalesced = Some(Arc::new({
                let coalesced_a = Arc::clone(&coalesced_a);
                move |n| {
                    coalesced_a.fetch_add(n, Ordering::Relaxed);
                }
            }));

            let mut cfg_b = ReplicationConfig::new(vec![], SECRET.into(), addr_b);
            cfg_b.sync_interval = Duration::from_secs(60);
            cfg_b.members = Some(members_b);
            cfg_b.push_notify_enabled = true;
            cfg_b.push_notify_debounce = debounce;
            cfg_b.pull_wake = Some(wake_b);
            cfg_b.on_push_notify_woke_pull = Some(Arc::new({
                let woke_b = Arc::clone(&woke_b);
                move |n| {
                    woke_b.fetch_add(n, Ordering::Relaxed);
                }
            }));

            let loop_a = tokio::spawn(replicate(Arc::clone(&engine_a), cfg_a));
            let loop_b = tokio::spawn(replicate(Arc::clone(&engine_b), cfg_b));

            // Let initial startup tick settle so the 60s sync timer is idle.
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert_eq!(woke_b.load(Ordering::Relaxed), 0);

            // 1. Idle write converges via leading edge (< 700 ms) despite 1500 ms debounce.
            engine_a.insert(&coll_a, bson::doc! { "seq": 0 }).unwrap();
            let t_idle1 = Instant::now();
            let deadline = Instant::now() + Duration::from_secs(2);
            while engine_b.count(&coll_b, kimmy_storage::WalkScope::Request).unwrap_or(0) < 1 {
                assert!(Instant::now() < deadline, "peer B did not converge on first idle write");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let elapsed1 = t_idle1.elapsed();
            assert!(
                elapsed1 < Duration::from_millis(700),
                "first idle write must converge ahead of 1500 ms debounce; took {elapsed1:?}"
            );
            // Wait briefly for A's in-flight send task to finish and increment `sent_a`
            // before snapshotting `sent_before_burst`.
            let sent_deadline = Instant::now() + Duration::from_millis(500);
            while sent_a.load(Ordering::Relaxed) == 0 && Instant::now() < sent_deadline {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert!(sent_a.load(Ordering::Relaxed) >= 1, "A sent leading-edge Notify");
            assert!(woke_b.load(Ordering::Relaxed) >= 1, "B woke on leading-edge Notify");

            // 2. Immediate follow-up burst of 10 writes coalesces into the trailing window.
            let sent_before_burst = sent_a.load(Ordering::Relaxed);
            let coalesced_before_burst = coalesced_a.load(Ordering::Relaxed);
            let woke_before_burst = woke_b.load(Ordering::Relaxed);
            for i in 1..=10 {
                engine_a.insert(&coll_a, bson::doc! { "seq": i }).unwrap();
                tokio::task::yield_now().await;
            }

            let deadline = Instant::now() + Duration::from_secs(5);
            while engine_b.count(&coll_b, kimmy_storage::WalkScope::Request).unwrap_or(0) < 11 {
                assert!(Instant::now() < deadline, "peer B did not converge on 10-doc burst");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;

            let burst_sent = sent_a.load(Ordering::Relaxed) - sent_before_burst;
            let burst_coalesced = coalesced_a.load(Ordering::Relaxed) - coalesced_before_burst;
            let burst_woke = woke_b.load(Ordering::Relaxed) - woke_before_burst;
            assert!(
                burst_coalesced >= 8,
                "follow-up burst of 10 must coalesce: coalesced={burst_coalesced}, sent={burst_sent}"
            );
            assert!(
                burst_sent <= 2,
                "follow-up burst must collapse into trailing notify: sent={burst_sent}, coalesced={burst_coalesced}"
            );
            assert!(
                (1..=2).contains(&burst_woke),
                "peer B should wake cleanly once or twice for the coalesced burst: woke={burst_woke}"
            );

            // 3. After going idle (debounce + 150 ms), another single write again converges
            // via the leading edge (< 700 ms).
            tokio::time::sleep(debounce + Duration::from_millis(150)).await;
            engine_a.insert(&coll_a, bson::doc! { "seq": 11 }).unwrap();
            let t_idle2 = Instant::now();
            let deadline = Instant::now() + Duration::from_secs(2);
            while engine_b.count(&coll_b, kimmy_storage::WalkScope::Request).unwrap_or(0) < 12 {
                assert!(Instant::now() < deadline, "peer B did not converge on second idle write");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let elapsed2 = t_idle2.elapsed();
            assert!(
                elapsed2 < Duration::from_millis(700),
                "second idle write must converge via leading edge ahead of 1500 ms debounce; took {elapsed2:?}"
            );

            loop_a.abort();
            loop_b.abort();
            serve_a.abort();
            serve_b.abort();
        }
    }
}

// The real-loop storms of the repair build's third review (a child of `peers`, so it can call
// the tick's private functions).
#[cfg(test)]
mod revc_storm_tests;
