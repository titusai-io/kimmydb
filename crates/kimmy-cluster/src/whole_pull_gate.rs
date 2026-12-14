//! Whole-database repair pull gate, reservation, cooldowns, and carried-peer displacement.
//!
//! Planned whole-database pulls (register divergence repairs, replay-beyond-horizon recovery,
//! and hidden-physical count repairs) share one active slot across all peers so a member never
//! runs two planned whole-database pulls concurrently.
//!
//! - **R-1 (active hold bound):** an active planned pull is released once its elapsed time since
//!   last movement, less named exclusions (applying a page, waiting on this member's drop purger,
//!   and near-clock waits), exceeds `catch_up_wait_secs` AND at least one attempt (a round with
//!   its peer or a missed pull-contact turn) ended without moving it since that movement.
//!   Whether the release counts against the pull for the stall latch depends solely on whether
//!   the newest round attributed to the pull under the stall latch's attribution (reached or
//!   listed at the dialled address, never "last dialled there") ended on a failure of this
//!   member's own (`Local` or `Stopping`).
//! - **R-2 (time-based cooldown):** failed or released pulls cool in time
//!   (`cluster.register_repair_cooldown_secs`) whether or not the peer is reached.
//! - **R-3 (oldest-first reservation and displacement):** due pulls that can start now are
//!   served oldest first; the free gate is reserved for the oldest such pull for one reservation
//!   period (`listed_peers * sync_interval`). If the period lapses without the pull's first page
//!   being asked, the gate stays held through its scheduled round: it takes a free fanout slot
//!   when one exists, or displaces the longest-carried peer for one round (at most once per
//!   period), restoring the displaced peer at the layer that survives the tick.
//! - **Silence clock:** a stored repair candidate loses its place once it has been silent for
//!   the grace period (`MEMBER_GRACE`, 12 h, lowerable in tests), whether listed or unlisted.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use kimmy_core::{CollectionId, NodeId};
use kimmy_storage::register_detector::RegisterFact;

use crate::health::PeerHealth;
use crate::transport::{MEMBER_GRACE, PullHoldSnapshot};

/// Default time-based cooldown for planned whole-database repair pulls (`R-2`).
pub const DEFAULT_REGISTER_REPAIR_COOLDOWN: Duration = Duration::from_secs(600);

/// Which kind of planned whole-database pull holds or waits for the gate.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum PlannedPullKind {
    /// Register divergence repair carrying specific facts from pending repair records.
    Register,
    /// Replay-beyond-horizon whole-database recovery pull.
    ReplayBeyondHorizon,
    /// Count repair of a held hidden physical past replay.
    HiddenPhysicalCount(CollectionId),
}

/// Key identifying one queued planned pull in the gate.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct PlannedPullKey {
    pub peer: NodeId,
    pub kind: PlannedPullKind,
}

/// One queued planned whole-database pull waiting for the gate.
#[derive(Clone, Debug)]
struct PlannedPullEntry {
    peer: NodeId,
    kind: PlannedPullKind,
    facts: BTreeSet<RegisterFact>,
    /// Monotonic order for normal starts (oldest first among pulls that can start now).
    due_seq: u64,
    /// Monotonic order for displaced-slot starts (bumped on a failed displaced dial).
    displace_seq: u64,
}

/// The single planned whole-database pull currently holding the gate.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ActiveWholePull {
    pub peer: NodeId,
    pub kind: PlannedPullKind,
    pub facts: BTreeSet<RegisterFact>,
}

/// Reservation of the free gate for the oldest eligible due pull.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct GateReservation {
    pub peer: NodeId,
    pub kind: PlannedPullKind,
    pub since: Instant,
    pub period: Duration,
    /// True once `period` has lapsed with no first page asked: the gate stays held
    /// from the lapse through the scheduled round.
    pub lapsed: bool,
    /// True when created at lapse for a pull whose last dial failed (allowed to use
    /// a displaced slot, never allowed to block a pull that can start normally before lapse).
    pub for_displacement_only: bool,
}

/// Outcome of an R-1 active-pull release.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ReleaseDecision {
    pub peer: NodeId,
    pub kind: PlannedPullKind,
    /// True when the release counts as a failed round against the pull for the stall
    /// latch (false when the newest stall-latch-attributed round ended on a local or
    /// stopping failure of this member's own).
    pub count_for_h: bool,
}

/// A lapsed reservation scheduled into a tick's contact set.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DisplacementChoice {
    pub peer: NodeId,
    pub kind: PlannedPullKind,
    pub addr: SocketAddr,
    /// The carried peer displaced for this tick, or `None` when a free slot was taken.
    pub displaced_victim: Option<SocketAddr>,
    /// True when `displaced_victim` was a draining peer (must be restored into
    /// `resume_next_tick`, not `carry_forward` directly).
    pub victim_was_draining: bool,
    /// True when `displaced_victim` was a set-aside peer (must be restored into
    /// `carry_deferred` with its deferral re-stamped to this tick).
    pub victim_was_deferred: bool,
}

/// Tracks how long each currently carried address has been carried since joining the
/// carried set or last being displaced, so displacement rotates fairly across all
/// carried peers.
#[derive(Clone, Debug, Default)]
pub(crate) struct CarriedTracker {
    /// Monotonic counter advancing on each sync tick and each displacement.
    seq: u64,
    /// When each currently carried address joined the carried set or was last displaced.
    carried_since: BTreeMap<SocketAddr, u64>,
}

impl CarriedTracker {
    /// Synchronise with the addresses carried into the current tick: drop addresses
    /// that left the carried set and stamp newly joined ones.
    pub(crate) fn sync_with_carried(&mut self, carried: &BTreeSet<SocketAddr>) {
        self.seq = self.seq.saturating_add(1);
        let now_seq = self.seq;
        self.carried_since.retain(|addr, _| carried.contains(addr));
        for addr in carried {
            self.carried_since.entry(*addr).or_insert(now_seq);
        }
    }

    /// Pick the peer carried longest among `carried`, breaking ties by address.
    pub(crate) fn pick_longest_carried(
        &self,
        carried: &BTreeSet<SocketAddr>,
    ) -> Option<SocketAddr> {
        carried
            .iter()
            .copied()
            .min_by_key(|addr| (self.carried_since.get(addr).copied().unwrap_or(0), *addr))
    }

    /// Restart `victim`'s carried count after displacing it so the next period picks
    /// the next longest-carried peer.
    pub(crate) fn mark_displaced(&mut self, victim: SocketAddr) {
        self.seq = self.seq.saturating_add(1);
        self.carried_since.insert(victim, self.seq);
    }
}

/// Accumulated guard-allowed time for an unstarted `ReplayBeyondHorizon` pull.
///
/// Counts only time when the gate would let this peer's pull start (no other peer holds
/// the gate, no other pull holds the reservation, and this peer is not cooling; the
/// test hold switch still counts as guard-allowed time). Accumulates across pauses and
/// arms afresh when a failed pull's cooldown ends.
#[derive(Clone, Copy, Debug)]
struct GUnstartedClock {
    /// Earliest instant this unstarted stretch became due (horizon wait end or cooldown end).
    arm_at: Instant,
    /// Guard-allowed time accumulated across eligible stretches so far.
    accumulated: Duration,
    /// Start of the currently running eligible stretch, or `None` while paused.
    eligible_since: Option<Instant>,
}

/// One-at-a-time gate, reservation, cooldowns, and silence clock for planned
/// whole-database repair pulls.
#[derive(Debug)]
pub(crate) struct WholePullGate {
    cooldown: Duration,
    silence_grace: Duration,
    next_seq: u64,
    planned: BTreeMap<PlannedPullKey, PlannedPullEntry>,
    active: Option<ActiveWholePull>,
    reservation: Option<GateReservation>,
    last_displaced_at: Option<Instant>,
    displacement_wait_since: Option<Instant>,
    /// R-2 per-(peer, fact) cooldown for failed/released register repair pulls.
    register_cooldowns: HashMap<(NodeId, RegisterFact), Instant>,
    /// R-2 per-(peer, fact) memory of a peer's "recorded parked" answer.
    parked_answer_cooldowns: HashMap<(NodeId, RegisterFact), Instant>,
    /// R-2 per-peer cooldown for replay-beyond-horizon recovery pulls.
    g_cooldowns: HashMap<NodeId, Instant>,
    /// Guard-allowed time clocks for unstarted replay-beyond-horizon pulls.
    g_unstarted_clocks: BTreeMap<NodeId, GUnstartedClock>,
    /// Instant the active slot (or an unrelated reservation) most recently became free.
    gate_became_free_at: Option<Instant>,
    /// R-2 per-(peer, collection) cooldown for hidden-physical count repairs.
    hidden_count_cooldowns: HashMap<(NodeId, CollectionId), Instant>,
    /// Per-peer cooldown expiry for any released planned pull (drives SP exclusion
    /// while cooling even if its facts are temporarily re-evaluated).
    cooling_peers: HashMap<NodeId, Instant>,
    /// Peers whose last dialled round failed (cleared when a dialled round succeeds).
    last_dial_failed: BTreeSet<NodeId>,
    /// Silence clock per candidate peer (listed or unlisted).
    candidate_silent_since: HashMap<NodeId, Instant>,
    /// Test-only hold switch: keeps planned `Register` and `ReplayBeyondHorizon` pulls
    /// from starting without blocking confirmation, records, asks, or ordinary pulls.
    #[cfg(test)]
    hold_planned_pulls: bool,
}

impl Default for WholePullGate {
    fn default() -> Self {
        Self::new(DEFAULT_REGISTER_REPAIR_COOLDOWN)
    }
}

impl WholePullGate {
    pub(crate) fn new(cooldown: Duration) -> Self {
        Self {
            cooldown,
            silence_grace: MEMBER_GRACE,
            next_seq: 0,
            planned: BTreeMap::new(),
            active: None,
            reservation: None,
            last_displaced_at: None,
            displacement_wait_since: None,
            register_cooldowns: HashMap::new(),
            parked_answer_cooldowns: HashMap::new(),
            g_cooldowns: HashMap::new(),
            g_unstarted_clocks: BTreeMap::new(),
            gate_became_free_at: None,
            hidden_count_cooldowns: HashMap::new(),
            cooling_peers: HashMap::new(),
            last_dial_failed: BTreeSet::new(),
            candidate_silent_since: HashMap::new(),
            #[cfg(test)]
            hold_planned_pulls: false,
        }
    }

    pub(crate) fn set_cooldown(&mut self, cooldown: Duration) {
        self.cooldown = cooldown;
    }

    pub(crate) fn cooldown(&self) -> Duration {
        self.cooldown
    }

    #[cfg(test)]
    pub(crate) fn set_silence_grace_for_test(&mut self, grace: Duration) {
        self.silence_grace = grace;
    }

    #[cfg(test)]
    pub(crate) fn set_hold_planned_pulls_for_test(&mut self, held: bool) {
        self.hold_planned_pulls = held;
    }

    #[cfg(test)]
    pub(crate) fn planned_pulls_held_for_test(&self) -> bool {
        self.hold_planned_pulls
    }

    fn bump_seq(&mut self) -> u64 {
        self.next_seq = self.next_seq.saturating_add(1);
        self.next_seq
    }

    fn is_held_by_test(&self, kind: PlannedPullKind) -> bool {
        #[cfg(test)]
        {
            self.hold_planned_pulls
                && matches!(kind, PlannedPullKind::Register | PlannedPullKind::ReplayBeyondHorizon)
        }
        #[cfg(not(test))]
        {
            let _ = kind;
            false
        }
    }

    /// Queue a planned whole-database pull (or add facts to an existing queued Register
    /// pull for `peer`). Preserves existing `due_seq` / `displace_seq` if already queued.
    pub(crate) fn enqueue(
        &mut self,
        peer: NodeId,
        kind: PlannedPullKind,
        facts: impl IntoIterator<Item = RegisterFact>,
    ) {
        let key = PlannedPullKey { peer, kind };
        if let Some(entry) = self.planned.get_mut(&key) {
            entry.facts.extend(facts);
            return;
        }
        let seq = self.bump_seq();
        self.planned.insert(
            key,
            PlannedPullEntry {
                peer,
                kind,
                facts: facts.into_iter().collect(),
                due_seq: seq,
                displace_seq: seq,
            },
        );
    }

    /// Set the exact pending-record fact set for `peer`'s planned Register pull (enqueuing if
    /// absent, or updating `entry.facts` in place while preserving `due_seq` and `displace_seq`).
    pub(crate) fn set_register_facts(&mut self, peer: NodeId, facts: BTreeSet<RegisterFact>) {
        let key = PlannedPullKey { peer, kind: PlannedPullKind::Register };
        if let Some(entry) = self.planned.get_mut(&key) {
            entry.facts = facts;
            return;
        }
        let seq = self.bump_seq();
        self.planned.insert(
            key,
            PlannedPullEntry {
                peer,
                kind: PlannedPullKind::Register,
                facts,
                due_seq: seq,
                displace_seq: seq,
            },
        );
    }

    /// Peers currently queued for a planned `Register` pull.
    pub(crate) fn planned_register_peers(&self) -> Vec<NodeId> {
        self.planned
            .keys()
            .filter(|k| k.kind == PlannedPullKind::Register)
            .map(|k| k.peer)
            .collect()
    }

    /// Peers currently queued for a planned `ReplayBeyondHorizon` pull.
    pub(crate) fn planned_replay_beyond_horizon_peers(&self) -> Vec<NodeId> {
        self.planned
            .keys()
            .filter(|k| k.kind == PlannedPullKind::ReplayBeyondHorizon)
            .map(|k| k.peer)
            .collect()
    }

    /// Whether the guard would allow `peer`'s `ReplayBeyondHorizon` pull to start at `now`
    /// (ignoring the test hold switch, which stands in for an undialled peer).
    fn g_guard_allows(&self, peer: NodeId, now: Instant) -> bool {
        if self.active.is_some() {
            return false;
        }
        if self.g_cooldowns.get(&peer).is_some_and(|until| now < *until) {
            return false;
        }
        if let Some(res) = self.reservation
            && (res.peer != peer || res.kind != PlannedPullKind::ReplayBeyondHorizon)
        {
            return false;
        }
        true
    }

    /// Flush accumulated guard-allowed time on all unstarted G clocks at `now`, pausing any
    /// peer that is not allowed and starting/resuming any peer that is allowed.
    fn sync_g_unstarted_clocks(&mut self, now: Instant) {
        let peers: Vec<NodeId> = self.g_unstarted_clocks.keys().copied().collect();
        for peer in peers {
            let allowed = self.g_guard_allows(peer, now);
            let gate_free = self.gate_became_free_at;
            if let Some(clock) = self.g_unstarted_clocks.get_mut(&peer) {
                if allowed {
                    if let Some(since) = clock.eligible_since {
                        clock.accumulated =
                            clock.accumulated.saturating_add(now.saturating_duration_since(since));
                        clock.eligible_since = Some(now);
                    } else {
                        let start =
                            gate_free.map_or(clock.arm_at, |f| clock.arm_at.max(f)).min(now);
                        clock.accumulated =
                            clock.accumulated.saturating_add(now.saturating_duration_since(start));
                        clock.eligible_since = Some(now);
                    }
                } else if let Some(since) = clock.eligible_since.take() {
                    clock.accumulated =
                        clock.accumulated.saturating_add(now.saturating_duration_since(since));
                }
            }
        }
    }

    /// Queue a `ReplayBeyondHorizon` pull for `peer` whose horizon wait ran out at `due_at`,
    /// arming its unstarted guard-allowed clock if newly queued.
    pub(crate) fn enqueue_replay_beyond_horizon(
        &mut self,
        peer: NodeId,
        due_at: Instant,
        now: Instant,
    ) {
        let key = PlannedPullKey { peer, kind: PlannedPullKind::ReplayBeyondHorizon };
        if self.planned.contains_key(&key) {
            return;
        }
        self.enqueue(peer, PlannedPullKind::ReplayBeyondHorizon, []);
        let is_active = self
            .active
            .as_ref()
            .is_some_and(|a| a.peer == peer && a.kind == PlannedPullKind::ReplayBeyondHorizon);
        if !is_active {
            let allowed = self.g_guard_allows(peer, now);
            let clock = if allowed {
                let start = self.gate_became_free_at.map_or(due_at, |f| due_at.max(f)).min(now);
                GUnstartedClock {
                    arm_at: due_at,
                    accumulated: now.saturating_duration_since(start),
                    eligible_since: Some(now),
                }
            } else {
                GUnstartedClock {
                    arm_at: due_at,
                    accumulated: Duration::ZERO,
                    eligible_since: None,
                }
            };
            self.g_unstarted_clocks.insert(peer, clock);
        }
    }

    /// Drop an unbegun planned `ReplayBeyondHorizon` pull for `peer` (e.g., when the peer
    /// served a replay page). Does nothing if the pull is already active.
    pub(crate) fn drop_unbegun_replay_beyond_horizon(&mut self, peer: NodeId, now: Instant) {
        if self
            .active
            .as_ref()
            .is_some_and(|a| a.peer == peer && a.kind == PlannedPullKind::ReplayBeyondHorizon)
        {
            return;
        }
        self.cancel_at(peer, PlannedPullKind::ReplayBeyondHorizon, now);
    }

    /// Advance every unstarted `ReplayBeyondHorizon` peer's guard-allowed clock at `now`
    /// and return peers whose accumulated guard-allowed time has reached `wait` without
    /// any dialled round asking their first page.
    pub(crate) fn tick_g_unstarted(&mut self, now: Instant, wait: Duration) -> Vec<NodeId> {
        self.g_unstarted_clocks.retain(|peer, _| {
            self.planned.contains_key(&PlannedPullKey {
                peer: *peer,
                kind: PlannedPullKind::ReplayBeyondHorizon,
            }) && !self
                .active
                .as_ref()
                .is_some_and(|a| a.peer == *peer && a.kind == PlannedPullKind::ReplayBeyondHorizon)
        });
        self.sync_g_unstarted_clocks(now);
        let expired: Vec<NodeId> = self
            .g_unstarted_clocks
            .iter()
            .filter(|(_, clock)| clock.accumulated >= wait)
            .map(|(peer, _)| *peer)
            .collect();
        for &peer in &expired {
            self.cancel_at(peer, PlannedPullKind::ReplayBeyondHorizon, now);
            self.g_cooldowns.remove(&peer);
        }
        expired
    }

    /// Free an active `ReplayBeyondHorizon` pull whose completed cursor predated the
    /// horizon wait end, leaving it queued without cooldown or strike so the next round
    /// starts a fresh pull from page 1.
    pub(crate) fn release_active_replay_for_fresh_pull(
        &mut self,
        peer: NodeId,
        due_at: Instant,
        now: Instant,
    ) {
        if self
            .active
            .as_ref()
            .is_some_and(|a| a.peer == peer && a.kind == PlannedPullKind::ReplayBeyondHorizon)
        {
            self.active = None;
            self.gate_became_free_at = Some(now);
            self.g_unstarted_clocks.insert(
                peer,
                GUnstartedClock {
                    arm_at: due_at.max(now),
                    accumulated: Duration::ZERO,
                    eligible_since: None,
                },
            );
            self.sync_g_unstarted_clocks(now);
        }
    }

    /// Whether `(peer, kind)` is either currently active or queued in the gate.
    pub(crate) fn has_planned_or_active(&self, peer: NodeId, kind: PlannedPullKind) -> bool {
        self.active.as_ref().is_some_and(|a| a.peer == peer && a.kind == kind)
            || self.planned.contains_key(&PlannedPullKey { peer, kind })
    }

    /// Whether `(peer, fact)` is currently under R-2 register repair cooldown at `now`.
    pub(crate) fn is_register_fact_cooling(
        &self,
        peer: NodeId,
        fact: &RegisterFact,
        now: Instant,
    ) -> bool {
        self.register_cooldowns.get(&(peer, *fact)).is_some_and(|until| now < *until)
    }

    /// Forget a remembered parked answer once `peer` answers `RecordedUnparked` for `fact`.
    pub(crate) fn clear_parked_answer(&mut self, peer: NodeId, fact: RegisterFact) {
        self.parked_answer_cooldowns.remove(&(peer, fact));
    }

    /// If `peer` either holds the active planned pull or may take the gate right now to start a
    /// planned pull (preferring the reserved kind, else oldest due), return that kind.
    pub(crate) fn active_or_startable_kind_for(
        &self,
        peer: NodeId,
        now: Instant,
    ) -> Option<PlannedPullKind> {
        if let Some(active) = &self.active {
            return (active.peer == peer).then_some(active.kind);
        }
        if let Some(res) = self.reservation {
            if res.peer == peer && self.may_start(peer, res.kind, now) {
                return Some(res.kind);
            }
            return None;
        }
        self.planned
            .values()
            .filter(|entry| entry.peer == peer && self.may_start(peer, entry.kind, now))
            .min_by_key(|entry| (entry.due_seq, entry.kind))
            .map(|entry| entry.kind)
    }

    /// Remove a planned pull (discharged, dropped, or ended). Clears any matching
    /// active hold or reservation immediately.
    pub(crate) fn cancel(&mut self, peer: NodeId, kind: PlannedPullKind) {
        self.cancel_at(peer, kind, Instant::now());
    }

    /// Remove a planned pull at `now`, updating unstarted G clocks if the gate or
    /// reservation became free.
    pub(crate) fn cancel_at(&mut self, peer: NodeId, kind: PlannedPullKind, now: Instant) {
        self.planned.remove(&PlannedPullKey { peer, kind });
        if kind == PlannedPullKind::ReplayBeyondHorizon {
            self.g_unstarted_clocks.remove(&peer);
        }
        let mut freed = false;
        if self.active.as_ref().is_some_and(|a| a.peer == peer && a.kind == kind) {
            self.active = None;
            freed = true;
        }
        if self.reservation.is_some_and(|r| r.peer == peer && r.kind == kind) {
            self.reservation = None;
            freed = true;
        }
        if freed {
            self.gate_became_free_at = Some(now);
            self.sync_g_unstarted_clocks(now);
        }
    }

    /// Remove specific discharged facts from a peer's planned Register pull; if none
    /// remain, cancel that Register pull and free its reservation if held.
    pub(crate) fn discharge_facts(&mut self, peer: NodeId, discharged: &BTreeSet<RegisterFact>) {
        let key = PlannedPullKey { peer, kind: PlannedPullKind::Register };
        let empty = if let Some(entry) = self.planned.get_mut(&key) {
            entry.facts.retain(|f| !discharged.contains(f));
            entry.facts.is_empty()
        } else {
            false
        };
        if empty {
            self.cancel(peer, PlannedPullKind::Register);
        }
    }

    pub(crate) fn active(&self) -> Option<&ActiveWholePull> {
        self.active.as_ref()
    }

    pub(crate) fn reservation(&self) -> Option<GateReservation> {
        self.reservation
    }

    /// Record that a dialled round with `peer` succeeded.
    pub(crate) fn record_dial_succeeded(&mut self, peer: NodeId) {
        self.last_dial_failed.remove(&peer);
    }

    /// Record that a dialled round with `peer` failed.
    pub(crate) fn record_dial_failed(&mut self, peer: NodeId) {
        self.last_dial_failed.insert(peer);
    }

    pub(crate) fn last_dial_succeeded(&self, peer: NodeId) -> bool {
        !self.last_dial_failed.contains(&peer)
    }

    // -- R-2 time-based cooldowns ----------------------------------------------------------------

    /// Cool a Register pull's facts for `peer` for `self.cooldown` from `now`.
    pub(crate) fn cool_register_facts(
        &mut self,
        peer: NodeId,
        facts: impl IntoIterator<Item = RegisterFact>,
        now: Instant,
    ) {
        let until = now + self.cooldown;
        for fact in facts {
            self.register_cooldowns.insert((peer, fact), until);
        }
        self.cooling_peers.insert(peer, until);
    }

    /// Remember that `peer` answered "recorded parked" for `fact` until `now + cooldown`.
    pub(crate) fn record_parked_answer(&mut self, peer: NodeId, fact: RegisterFact, now: Instant) {
        self.parked_answer_cooldowns.insert((peer, fact), now + self.cooldown);
    }

    /// Whether `peer`'s parked answer for `fact` is still remembered at `now`.
    pub(crate) fn is_parked_answer_cooling(
        &self,
        peer: NodeId,
        fact: &RegisterFact,
        now: Instant,
    ) -> bool {
        self.parked_answer_cooldowns.get(&(peer, *fact)).is_some_and(|until| now < *until)
    }

    /// Cool a replay-beyond-horizon pull for `peer` until `now + cooldown`.
    pub(crate) fn cool_replay_beyond_horizon(&mut self, peer: NodeId, now: Instant) {
        let until = now + self.cooldown;
        self.g_cooldowns.insert(peer, until);
        self.cooling_peers.insert(peer, until);
    }

    /// Cool a hidden-physical count repair for `(peer, collection)` until `now + cooldown`.
    pub(crate) fn cool_hidden_physical_count(
        &mut self,
        peer: NodeId,
        collection: CollectionId,
        now: Instant,
    ) {
        let until = now + self.cooldown;
        self.hidden_count_cooldowns.insert((peer, collection), until);
        self.cooling_peers.insert(peer, until);
    }

    /// Whether `entry` is currently cooling under R-2 at `now`.
    fn is_entry_cooling(&self, entry: &PlannedPullEntry, now: Instant) -> bool {
        match entry.kind {
            PlannedPullKind::Register => {
                if entry.facts.is_empty() {
                    self.cooling_peers.get(&entry.peer).is_some_and(|until| now < *until)
                } else {
                    // Cooling while every fact of this peer's Register pull is cooling.
                    entry.facts.iter().all(|fact| {
                        self.register_cooldowns
                            .get(&(entry.peer, *fact))
                            .is_some_and(|until| now < *until)
                    })
                }
            }
            PlannedPullKind::ReplayBeyondHorizon => {
                self.g_cooldowns.get(&entry.peer).is_some_and(|until| now < *until)
            }
            PlannedPullKind::HiddenPhysicalCount(collection) => self
                .hidden_count_cooldowns
                .get(&(entry.peer, collection))
                .is_some_and(|until| now < *until),
        }
    }

    /// Whether `peer` is cooling for `kind` at `now` (public query for tests and planner).
    pub(crate) fn is_cooling(&self, peer: NodeId, kind: PlannedPullKind, now: Instant) -> bool {
        match self.planned.get(&PlannedPullKey { peer, kind }) {
            Some(entry) => self.is_entry_cooling(entry, now),
            None => match kind {
                PlannedPullKind::Register => {
                    self.cooling_peers.get(&peer).is_some_and(|until| now < *until)
                }
                PlannedPullKind::ReplayBeyondHorizon => {
                    self.g_cooldowns.get(&peer).is_some_and(|until| now < *until)
                }
                PlannedPullKind::HiddenPhysicalCount(collection) => self
                    .hidden_count_cooldowns
                    .get(&(peer, collection))
                    .is_some_and(|until| now < *until),
            },
        }
    }

    // -- Silence clock (Q-D, listed or unlisted) -------------------------------------------------

    /// Note that `peer` is a stored candidate that has not answered yet.
    pub(crate) fn note_candidate_silent(&mut self, peer: NodeId, now: Instant) {
        self.candidate_silent_since.entry(peer).or_insert(now);
    }

    /// Record that `peer` answered a contact, clearing its silence clock.
    pub(crate) fn record_peer_answered(&mut self, peer: NodeId) {
        self.candidate_silent_since.remove(&peer);
    }

    /// Whether `peer` has been silent for at least `self.silence_grace` (whether listed
    /// or unlisted).
    pub(crate) fn is_candidate_silent_past_grace(&self, peer: NodeId, now: Instant) -> bool {
        self.candidate_silent_since
            .get(&peer)
            .is_some_and(|since| now.saturating_duration_since(*since) >= self.silence_grace)
    }

    // -- SP pull-contact exclusion (D's rule (a)) ------------------------------------------------

    /// Whether `peer`'s held whole-database pull is excluded from SP's added pull contact.
    ///
    /// Every planned D pull that is NOT the planner's active one (cooling, or due and
    /// waiting behind the gate) is excluded so SP skips it with no `missed_turn_at`
    /// record and any rotation pick of its peer stays an ordinary contact.
    pub(crate) fn is_excluded_from_pull_contact(&self, peer: NodeId, now: Instant) -> bool {
        if self.active.as_ref().is_some_and(|a| a.peer == peer) {
            return false;
        }
        let has_planned = self.planned.keys().any(|k| k.peer == peer);
        let is_cooling_peer = self.cooling_peers.get(&peer).is_some_and(|until| now < *until);
        has_planned || is_cooling_peer
    }

    // -- Gate admission & active transitions -----------------------------------------------------

    /// Whether `(peer, kind)` may take the gate right now to ask its first page.
    pub(crate) fn may_start(&self, peer: NodeId, kind: PlannedPullKind, now: Instant) -> bool {
        if self.active.is_some() || self.is_held_by_test(kind) {
            return false;
        }
        let Some(entry) = self.planned.get(&PlannedPullKey { peer, kind }) else {
            return false;
        };
        if self.is_entry_cooling(entry, now) {
            return false;
        }
        if let Some(res) = self.reservation {
            return res.peer == peer && res.kind == kind;
        }
        true
    }

    /// Claim the gate when the round actually asks the pull's first page (reservation
    /// ending (a)). Returns `true` if claimed, `false` if refused.
    pub(crate) fn take_gate_for_first_page(
        &mut self,
        peer: NodeId,
        kind: PlannedPullKind,
        now: Instant,
    ) -> bool {
        if !self.may_start(peer, kind, now) {
            return false;
        }
        // Flush any running unstarted G clocks before the active slot becomes busy.
        self.sync_g_unstarted_clocks(now);
        if kind == PlannedPullKind::ReplayBeyondHorizon {
            self.g_unstarted_clocks.remove(&peer);
        }
        let facts = self
            .planned
            .get(&PlannedPullKey { peer, kind })
            .map(|e| e.facts.clone())
            .unwrap_or_default();
        self.active = Some(ActiveWholePull { peer, kind, facts });
        self.reservation = None;
        self.displacement_wait_since = None;
        self.sync_g_unstarted_clocks(now);
        true
    }

    /// Complete the active planned pull (grant landed): frees the gate and removes the
    /// planned entry.
    pub(crate) fn complete_active(&mut self, peer: NodeId) {
        self.complete_active_at(peer, Instant::now());
    }

    /// Complete the active planned pull at `now`: frees the gate, removes the planned entry,
    /// and resumes any paused unstarted G clocks without resetting their accumulated time.
    pub(crate) fn complete_active_at(&mut self, peer: NodeId, now: Instant) {
        if let Some(active) = self.active.take()
            && active.peer == peer
        {
            self.planned.remove(&PlannedPullKey { peer: active.peer, kind: active.kind });
            if active.kind == PlannedPullKind::ReplayBeyondHorizon {
                self.g_unstarted_clocks.remove(&peer);
                self.g_cooldowns.remove(&peer);
            }
            self.cooling_peers.remove(&peer);
            self.gate_became_free_at = Some(now);
            self.sync_g_unstarted_clocks(now);
        }
    }

    /// Fail the active planned pull (e.g., terminal failure): frees the gate, cools under
    /// R-2, and moves the pull to the back of `due_seq` and `displace_seq`.
    pub(crate) fn fail_active(&mut self, peer: NodeId, now: Instant) {
        if let Some(active) = self.active.take()
            && active.peer == peer
        {
            self.cool_and_requeue(active, now);
            self.gate_became_free_at = Some(now);
            self.sync_g_unstarted_clocks(now);
        }
    }

    fn cool_and_requeue(&mut self, active: ActiveWholePull, now: Instant) {
        match active.kind {
            PlannedPullKind::Register => {
                self.cool_register_facts(active.peer, active.facts.iter().copied(), now);
            }
            PlannedPullKind::ReplayBeyondHorizon => {
                self.cool_replay_beyond_horizon(active.peer, now);
                // Re-arm the unstarted fallback clock for when cooldown expires.
                self.g_unstarted_clocks.insert(
                    active.peer,
                    GUnstartedClock {
                        arm_at: now + self.cooldown,
                        accumulated: Duration::ZERO,
                        eligible_since: None,
                    },
                );
            }
            PlannedPullKind::HiddenPhysicalCount(collection) => {
                self.cool_hidden_physical_count(active.peer, collection, now);
            }
        }
        let new_seq = self.bump_seq();
        if let Some(entry) =
            self.planned.get_mut(&PlannedPullKey { peer: active.peer, kind: active.kind })
        {
            entry.due_seq = new_seq;
            entry.displace_seq = new_seq;
        }
    }

    // -- R-1 release evaluation ------------------------------------------------------------------

    /// Evaluate R-1 against the active planned pull at `now` with `wait`
    /// (`cluster.catch_up_wait_secs`) and the active peer's hold snapshot.
    ///
    /// Releases the gate iff BOTH hold:
    /// 1. Effective idle time since `moved_at` (less page-apply time, local drop-purger
    ///    wait, and near-clock wait) exceeds `wait`;
    /// 2. At least one attempt (a round with its peer or a missed pull-contact turn) ended
    ///    without moving the pull strictly after `moved_at`.
    pub(crate) fn evaluate_r1_release(
        &mut self,
        now: Instant,
        wait: Duration,
        hold: Option<PullHoldSnapshot>,
    ) -> Option<ReleaseDecision> {
        let _active = self.active.as_ref()?;
        let hold = hold?;
        let effective_idle = hold.effective_idle(now);
        if effective_idle <= wait {
            return None;
        }
        if !hold.had_attempt_since_move() {
            return None;
        }
        // Invariant: an active planned pull was made active by a round that
        // reached its peer, so a stall-latch-attributed round is always on record.
        debug_assert!(
            hold.newest_h_round_own_failure.is_some(),
            "an active planned pull must have an H-attributed round on record at R-1 release"
        );
        let count_for_h = hold.newest_h_round_own_failure != Some(true);
        let released = self.active.take().expect("checked above");
        let peer = released.peer;
        let kind = released.kind;
        self.cool_and_requeue(released, now);
        self.gate_became_free_at = Some(now);
        self.sync_g_unstarted_clocks(now);
        Some(ReleaseDecision { peer, kind, count_for_h })
    }

    // -- R-3 reservation & displacement ----------------------------------------------------------

    /// Find a ready address for `node` among `listed` and `peers`.
    fn ready_addr_for(
        node: NodeId,
        listed: &[(SocketAddr, NodeId)],
        peers: &BTreeSet<SocketAddr>,
        health: &PeerHealth,
        now: Instant,
    ) -> Option<SocketAddr> {
        listed
            .iter()
            .filter(|(addr, id)| *id == node && peers.contains(addr) && health.ready(*addr, now))
            .map(|(addr, _)| *addr)
            .min()
    }

    /// Update the free-gate reservation for the current tick at `now`.
    ///
    /// - Enforces reservation ending (c): drops the reservation as soon as the pull is no
    ///   longer planned, is cooling, its peer is unlisted, its peer is in dial back-off, or
    ///   (for a pre-lapse normal reservation) its last dial failed.
    /// - Marks an existing reservation as `lapsed` once `period` (`listed_peers * sync_interval`)
    ///   has elapsed without its first page being asked.
    /// - Otherwise reserves the free gate for the oldest due pull that can start now.
    /// - When no pull can start normally (e.g., its last dial failed) and a displaceable pull
    ///   has waited a full period, creates a lapsed displacement-only reservation so the
    ///   displaced slot can retry it.
    pub(crate) fn update_reservation(
        &mut self,
        now: Instant,
        listed_nodes: &BTreeSet<NodeId>,
        listed: &[(SocketAddr, NodeId)],
        peers: &BTreeSet<SocketAddr>,
        health: &PeerHealth,
        sync_interval: Duration,
    ) {
        if self.active.is_some() {
            self.reservation = None;
            self.displacement_wait_since = None;
            return;
        }
        let period = sync_interval
            .saturating_mul(u32::try_from(listed_nodes.len().max(1)).unwrap_or(u32::MAX));

        // Rule (c): drop existing reservation if pull is no longer eligible.
        if let Some(res) = self.reservation {
            let key = PlannedPullKey { peer: res.peer, kind: res.kind };
            let still_ok = self.planned.get(&key).is_some_and(|entry| {
                !self.is_held_by_test(entry.kind)
                    && !self.is_entry_cooling(entry, now)
                    && listed_nodes.contains(&entry.peer)
                    && Self::ready_addr_for(entry.peer, listed, peers, health, now).is_some()
                    && (res.for_displacement_only
                        || res.lapsed
                        || self.last_dial_succeeded(entry.peer))
            });
            if !still_ok {
                self.reservation = None;
                self.gate_became_free_at = Some(now);
                self.sync_g_unstarted_clocks(now);
            }
        }

        if let Some(res) = &mut self.reservation {
            if !res.lapsed && now.saturating_duration_since(res.since) >= res.period {
                res.lapsed = true;
            }
            return;
        }

        // Pick oldest due pull that can start now (requires last_dial_succeeded).
        let oldest_startable = self
            .planned
            .values()
            .filter(|entry| {
                !self.is_held_by_test(entry.kind)
                    && !self.is_entry_cooling(entry, now)
                    && listed_nodes.contains(&entry.peer)
                    && self.last_dial_succeeded(entry.peer)
                    && Self::ready_addr_for(entry.peer, listed, peers, health, now).is_some()
            })
            .min_by_key(|entry| (entry.due_seq, entry.peer, entry.kind))
            .map(|entry| (entry.peer, entry.kind));

        if let Some((peer, kind)) = oldest_startable {
            self.sync_g_unstarted_clocks(now);
            self.reservation = Some(GateReservation {
                peer,
                kind,
                since: now,
                period,
                lapsed: false,
                for_displacement_only: false,
            });
            self.displacement_wait_since = None;
            self.sync_g_unstarted_clocks(now);
            return;
        }

        // No pull can start normally; check if any pull is eligible for a displaced slot
        // (does not require `last_dial_succeeded`).
        let oldest_displaceable = self
            .planned
            .values()
            .filter(|entry| {
                !self.is_held_by_test(entry.kind)
                    && !self.is_entry_cooling(entry, now)
                    && listed_nodes.contains(&entry.peer)
                    && Self::ready_addr_for(entry.peer, listed, peers, health, now).is_some()
            })
            .min_by_key(|entry| (entry.displace_seq, entry.peer, entry.kind))
            .map(|entry| (entry.peer, entry.kind));

        if let Some((peer, kind)) = oldest_displaceable {
            let since = *self.displacement_wait_since.get_or_insert(now);
            let period_passed = now.saturating_duration_since(since) >= period
                && self
                    .last_displaced_at
                    .is_none_or(|last| now.saturating_duration_since(last) >= period);
            if period_passed {
                self.sync_g_unstarted_clocks(now);
                self.reservation = Some(GateReservation {
                    peer,
                    kind,
                    since,
                    period,
                    lapsed: true,
                    for_displacement_only: true,
                });
                self.sync_g_unstarted_clocks(now);
            }
        } else {
            self.displacement_wait_since = None;
        }
    }

    /// Reservation ending (b): called at the end of ANY round with `peer`.
    ///
    /// If `peer` held the reservation and the round ended without asking the pull's
    /// first page (whether dial failed, timed out, returned an error, or returned `Ok`
    /// out of step), drop the reservation and send the pull to the back of the order.
    pub(crate) fn on_round_ended_for_reservation(&mut self, peer: NodeId, asked_first_page: bool) {
        self.on_round_ended_for_reservation_at(peer, asked_first_page, Instant::now());
    }

    pub(crate) fn on_round_ended_for_reservation_at(
        &mut self,
        peer: NodeId,
        asked_first_page: bool,
        now: Instant,
    ) {
        if asked_first_page {
            return;
        }
        let Some(res) = self.reservation else {
            return;
        };
        if res.peer != peer {
            return;
        }
        self.reservation = None;
        self.displacement_wait_since = None;
        let new_seq = self.bump_seq();
        if let Some(entry) =
            self.planned.get_mut(&PlannedPullKey { peer: res.peer, kind: res.kind })
        {
            entry.due_seq = new_seq;
            if res.lapsed {
                entry.displace_seq = new_seq;
            }
        }
        self.gate_became_free_at = Some(now);
        self.sync_g_unstarted_clocks(now);
    }

    /// If the reservation has lapsed, schedule its peer for one round in this tick:
    /// - When a fanout slot is free (`carried.len() < fanout`), takes a free slot and
    ///   displaces nobody.
    /// - When every slot is carried (`carried.len() >= fanout`), displaces the peer
    ///   carried longest (at most once per reservation period), restarting its count.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn choose_displacement_for_tick(
        &mut self,
        now: Instant,
        fanout: usize,
        draining_carried: &BTreeSet<SocketAddr>,
        deferred_carried: &BTreeSet<SocketAddr>,
        carried: &BTreeSet<SocketAddr>,
        carried_tracker: &mut CarriedTracker,
        listed: &[(SocketAddr, NodeId)],
        peers: &BTreeSet<SocketAddr>,
        health: &PeerHealth,
    ) -> Option<DisplacementChoice> {
        if self.active.is_some() {
            return None;
        }
        let res = self.reservation?;
        if !res.lapsed {
            return None;
        }
        let addr = Self::ready_addr_for(res.peer, listed, peers, health, now)?;
        if carried.contains(&addr) {
            // Already carried into this tick's contact set; no displacement needed.
            return None;
        }
        if carried.len() < fanout {
            // A free slot exists on the tick of the lapse: take it and displace nobody.
            return Some(DisplacementChoice {
                peer: res.peer,
                kind: res.kind,
                addr,
                displaced_victim: None,
                victim_was_draining: false,
                victim_was_deferred: false,
            });
        }
        // Every slot is carried: enforce at most one displacement per reservation period.
        if self
            .last_displaced_at
            .is_some_and(|last| now.saturating_duration_since(last) < res.period)
        {
            return None;
        }
        let victim = carried_tracker.pick_longest_carried(carried)?;
        carried_tracker.mark_displaced(victim);
        self.last_displaced_at = Some(now);
        Some(DisplacementChoice {
            peer: res.peer,
            kind: res.kind,
            addr,
            displaced_victim: Some(victim),
            victim_was_draining: draining_carried.contains(&victim),
            victim_was_deferred: deferred_carried.contains(&victim),
        })
    }
}
