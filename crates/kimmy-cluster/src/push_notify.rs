//! Best-effort push-notify wake-up hints on local commit (cluster protocol 8).
//!
//! Periodic pull anti-entropy (`cluster.sync_interval_secs`) remains the sole
//! correctness mechanism. This module only accelerates healthy cross-member
//! delivery by sending a tiny authenticated [`Message::Notify`] hint when a
//! local write commits, and waking the receiving peer's pull loop early when
//! the hinted `Hlc` is ahead of what it has witnessed for that origin.
//!
//! A dropped, delayed, reordered, or coalesced `Notify` never causes lost
//! writes, stuck sync, or divergence. Slow or unreachable peers never block
//! the local writer and never grow unbounded queues.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use kimmy_core::{Hlc, NodeId, VersionVector};
use kimmy_storage::Engine;
use tokio::sync::broadcast::error::RecvError;
use tracing::{debug, error};

use crate::membership::Members;
use crate::pool::{POOL_IDLE_TTL, PeerStreamPool, PooledPeerStream, close_pooled_streams};
use crate::protocol::{Message, ProtocolError, write_frame};
use crate::transport::{
    close, dial, dial_claimed, held_stream_is_gone, peer_dial_refused, peer_epoch_current,
    sync_refused,
};

/// Default trailing-edge coalescing window after a leading-edge `Notify` hint.
pub const DEFAULT_PUSH_NOTIFY_DEBOUNCE: Duration = Duration::from_millis(25);

/// Maximum configurable `cluster.push_notify_debounce_ms` (ten seconds).
pub const MAX_PUSH_NOTIFY_DEBOUNCE_MS: u64 = 10_000;

/// Bound on a single best-effort `Notify` dial + write so a stalled peer
/// cannot hold an in-flight slot for long.
const NOTIFY_TIMEOUT: Duration = Duration::from_secs(2);

/// Cooldown after a failed `Notify` send to a peer before trying again, so a
/// burst of local writes does not hammer a dead or partitioned peer before
/// SWIM removes it from membership.
const PEER_FAILURE_COOLDOWN: Duration = Duration::from_secs(1);

/// Maximum distinct origins kept pending in [`PullWake`] so even a misbehaving
/// peer cannot grow unbounded wake state.
const MAX_PENDING_WAKES: usize = 1024;

/// Maximum immediately-ready broadcast events drained per loop wake so bursts
/// coalesce in O(1) without starving timers or joins.
const MAX_DRAIN_PER_WAKE: usize = 1024;

/// Callback invoked with the count of push-notify events (sent, coalesced, or
/// woke-pull) so the caller can export metrics without coupling this crate to
/// telemetry.
pub type PushNotifyCountHook = Arc<dyn Fn(u64) + Send + Sync>;

/// Shared wake-up handle from the inbound replication server
/// ([`Message::Notify`]) to the outbound replication loop (`peers::replicate`).
#[derive(Clone, Default)]
pub struct PullWake {
    inner: Arc<PullWakeInner>,
}

#[derive(Default)]
struct PullWakeInner {
    pending: parking_lot::Mutex<BTreeMap<NodeId, Hlc>>,
    notify: tokio::sync::Notify,
}

impl PullWake {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record a wake hint for `origin` at `hlc`, coalescing with any pending
    /// hint for the same origin via `max`. Returns `false` if the pending map
    /// is at its cap for a new origin.
    pub fn wake(&self, origin: NodeId, hlc: Hlc) -> bool {
        {
            let mut pending = self.inner.pending.lock();
            if let Some(existing) = pending.get_mut(&origin) {
                if hlc > *existing {
                    *existing = hlc;
                }
            } else {
                if pending.len() >= MAX_PENDING_WAKES {
                    return false;
                }
                pending.insert(origin, hlc);
            }
        }
        self.inner.notify.notify_one();
        true
    }

    /// Drain all pending `(origin, max_hlc)` hints atomically.
    pub fn drain(&self) -> BTreeMap<NodeId, Hlc> {
        let mut pending = self.inner.pending.lock();
        std::mem::take(&mut *pending)
    }

    /// Whether any wake hints are currently queued.
    pub fn has_pending(&self) -> bool {
        !self.inner.pending.lock().is_empty()
    }

    /// Wait until at least one wake hint is pending, without missing a
    /// concurrent [`Self::wake`] call.
    pub(crate) async fn wait(&self) {
        loop {
            let notified = self.inner.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.has_pending() {
                return;
            }
            notified.await;
        }
    }
}

/// The highest `Hlc` witnessed across all epochs of `node`, or `Hlc::ZERO`
/// when `node` has never been witnessed.
pub(crate) fn max_hlc_for_node(vector: &VersionVector, node: NodeId) -> Hlc {
    vector
        .iter()
        .filter(|(origin, _)| origin.node == node)
        .map(|(_, hlc)| hlc)
        .max()
        .unwrap_or(Hlc::ZERO)
}

/// Whether an inbound `Notify { origin, hlc }` is strictly ahead of what this
/// member has already witnessed for `origin` (and does not name this member
/// itself).
pub(crate) fn should_wake_for_notify(
    witnessed: &VersionVector,
    local_node: NodeId,
    origin: NodeId,
    hlc: Hlc,
) -> bool {
    if origin == local_node || hlc == Hlc::ZERO {
        return false;
    }
    hlc > max_hlc_for_node(witnessed, origin)
}

/// Filter `hints` to those still strictly ahead of `engine`'s current
/// witnessed version vector. On a storage read error, returns empty so
/// periodic anti-entropy handles catch-up safely.
pub(crate) fn filter_ahead_of_witnessed(
    engine: &Engine,
    hints: &BTreeMap<NodeId, Hlc>,
) -> BTreeMap<NodeId, Hlc> {
    let Ok(witnessed) = engine.witnessed_figure() else {
        return BTreeMap::new();
    };
    let local = engine.node_id();
    hints
        .iter()
        .filter(|(origin, hlc)| should_wake_for_notify(&witnessed, local, **origin, **hlc))
        .map(|(origin, hlc)| (*origin, *hlc))
        .collect()
}

/// Whether a committed oplog entry represents a local replicated mutation that
/// peers should be notified about.
///
/// Member-local observations (`UniqueViolation`, `UnkeyedDocument`,
/// `OutReplaced`, `CollectionReplaced`) are never replicated and do not
/// advance `OPLOG_FIGURE`, so notifying peers for them would cause spurious
/// wake-ups and redundant pulls.
pub(crate) fn entry_notifies_peers(entry: &kimmy_core::OplogEntry, local_node: NodeId) -> bool {
    entry.stamp.node == local_node && !entry.kind.is_local_observation()
}

/// Send one best-effort authenticated `Notify` frame to `peer`, reusing
/// `pooled` when it is fresh, unrefused, and live, and returning the stream for
/// pooling on success.
///
/// If a reused stream fails with `Io` or `Closed` (e.g. peer restarted mid-idle),
/// the dead stream is dropped and transparently redialled ONCE within `timeout`
/// before returning an error.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn send_notify_pooled(
    engine: &Engine,
    peer: SocketAddr,
    secret: &str,
    members: Option<&Members>,
    origin: NodeId,
    hlc: Hlc,
    timeout: Duration,
    pooled: Option<PooledPeerStream>,
    idle_ttl: Duration,
) -> Result<PooledPeerStream, ProtocolError> {
    tokio::time::timeout(timeout, async {
        if let Some(mut entry) = pooled {
            let usable = !sync_refused()
                && !peer_dial_refused(peer, entry.their_node)
                && peer_epoch_current(engine, entry.their_node, entry.their_epoch)
                && entry.last_used.elapsed() < idle_ttl
                && !held_stream_is_gone(&mut entry.stream).await;
            if usable {
                match write_frame(&mut entry.stream, &Message::Notify { origin, hlc }).await {
                    Ok(()) => {
                        entry.last_used = tokio::time::Instant::now();
                        return Ok(entry);
                    }
                    Err(ProtocolError::Io(_) | ProtocolError::Closed) => {
                        debug!(
                            %peer,
                            "pooled push-notify stream closed; transparently redialling once"
                        );
                        drop(entry);
                    }
                    Err(e) => {
                        close(&mut entry.stream).await;
                        return Err(e);
                    }
                }
            } else {
                close(&mut entry.stream).await;
            }
        }

        let (mut stream, their_node, their_epoch) =
            dial_claimed(engine, peer, secret, members).await?;
        if their_node == engine.node_id() {
            close(&mut stream).await;
            return Err(ProtocolError::SelfContact);
        }
        write_frame(&mut stream, &Message::Notify { origin, hlc }).await?;
        Ok(PooledPeerStream {
            stream,
            their_node,
            their_epoch,
            last_used: tokio::time::Instant::now(),
        })
    })
    .await
    .unwrap_or_else(|_| Err(ProtocolError::TimedOut("push notify".into())))
}

/// Send one best-effort authenticated `Notify` frame to `peer`.
pub(crate) async fn send_notify(
    engine: &Engine,
    peer: SocketAddr,
    secret: &str,
    members: Option<&Members>,
    origin: NodeId,
    hlc: Hlc,
    timeout: Duration,
) -> Result<(), ProtocolError> {
    tokio::time::timeout(timeout, async {
        let (mut stream, their_node) = dial(engine, peer, secret, members).await?;
        if their_node == engine.node_id() {
            close(&mut stream).await;
            return Err(ProtocolError::SelfContact);
        }
        write_frame(&mut stream, &Message::Notify { origin, hlc }).await?;
        close(&mut stream).await;
        Ok(())
    })
    .await
    .unwrap_or_else(|_| Err(ProtocolError::TimedOut("push notify".into())))
}

/// Outcome of deciding whether to dispatch a pending local HLC immediately
/// (leading edge) or wait for the trailing-edge coalescing deadline.
#[derive(Debug, PartialEq, Eq)]
enum DebounceAction {
    /// Dispatch this HLC to live peers immediately.
    DispatchNow(Hlc),
    /// Nothing ready yet, or a trailing-edge timer is armed at `flush_at`.
    Wait,
}

/// Leading-edge wakeup / trailing-edge burst coalescer for local commits (ADR-292).
///
/// When idle (no dispatch within `window`, or `window` is zero), the first local
/// commit dispatches immediately with zero artificial delay. Follow-up commits
/// arriving inside `window` of `last_dispatched_at` fold into `pending_hlc` via
/// `max` and flush once at the fixed trailing edge `last_dispatched_at + window`.
#[derive(Debug)]
struct BurstDebouncer {
    window: Duration,
    last_dispatched_at: Option<tokio::time::Instant>,
    pending_hlc: Option<Hlc>,
    flush_at: Option<tokio::time::Instant>,
}

impl BurstDebouncer {
    fn new(window: Duration) -> Self {
        Self { window, last_dispatched_at: None, pending_hlc: None, flush_at: None }
    }

    fn flush_at(&self) -> Option<tokio::time::Instant> {
        self.flush_at
    }

    /// Record a local commit HLC (plus any already-skipped lag count) and return
    /// how many notifications were coalesced into `pending_hlc`.
    fn record(&mut self, hlc: Hlc, extra_coalesced: u64) -> u64 {
        if hlc == Hlc::ZERO {
            return 0;
        }
        if let Some(prev) = self.pending_hlc {
            self.pending_hlc = Some(prev.max(hlc));
            extra_coalesced.saturating_add(1)
        } else {
            self.pending_hlc = Some(hlc);
            extra_coalesced
        }
    }

    /// Dispatch `pending_hlc` immediately if idle (`window == 0` or at least
    /// `window` has elapsed since `last_dispatched_at`); otherwise arm the
    /// fixed trailing-edge flush at `last_dispatched_at + window`.
    fn take_ready_or_arm(&mut self, now: tokio::time::Instant) -> DebounceAction {
        let Some(hlc) = self.pending_hlc else {
            return DebounceAction::Wait;
        };
        let can_fire_now = self.window.is_zero()
            || self
                .last_dispatched_at
                .is_none_or(|last| now.saturating_duration_since(last) >= self.window);
        if !can_fire_now
            && let Some(deadline) =
                self.last_dispatched_at.and_then(|last| last.checked_add(self.window))
        {
            self.flush_at = Some(deadline);
            return DebounceAction::Wait;
        }
        self.pending_hlc = None;
        self.flush_at = None;
        self.last_dispatched_at = Some(now);
        DebounceAction::DispatchNow(hlc)
    }

    /// Handle the trailing-edge timer firing at `now`.
    fn on_timer(&mut self, now: tokio::time::Instant) -> Option<Hlc> {
        self.flush_at = None;
        let hlc = self.pending_hlc.take()?;
        self.last_dispatched_at = Some(now);
        Some(hlc)
    }
}

/// Per-peer coalescing and in-flight bound state. Memory is strictly O(1) per
/// live peer: at most one send task in flight and one coalesced follow-up HLC.
#[derive(Debug, Default)]
struct PeerNotifyState {
    in_flight: bool,
    last_sent_hlc: Hlc,
    queued_hlc: Option<Hlc>,
    retry_after: Option<Instant>,
}

/// Outcome of deciding whether to dispatch a notify hint to a single peer.
#[derive(Debug, PartialEq, Eq)]
enum PeerAction {
    /// Already sent at or above this HLC; nothing to do.
    AlreadySent,
    /// A send is already in flight or the peer is in failure cooldown;
    /// coalesced/suppressed without spawning another task.
    Coalesced,
    /// Spawn a send task for this HLC (sets `in_flight = true`).
    Send(Hlc),
}

impl PeerNotifyState {
    fn offer(&mut self, hlc: Hlc, now: Instant) -> PeerAction {
        if hlc <= self.last_sent_hlc {
            return PeerAction::AlreadySent;
        }
        if self.in_flight {
            self.queued_hlc = Some(self.queued_hlc.map_or(hlc, |q| q.max(hlc)));
            return PeerAction::Coalesced;
        }
        if self.retry_after.is_some_and(|until| now < until) {
            return PeerAction::Coalesced;
        }
        self.in_flight = true;
        self.queued_hlc = None;
        PeerAction::Send(hlc)
    }

    fn finish_ok(&mut self, sent_hlc: Hlc) -> Option<Hlc> {
        self.in_flight = false;
        self.last_sent_hlc = self.last_sent_hlc.max(sent_hlc);
        self.retry_after = None;
        self.queued_hlc.take().filter(|next| *next > self.last_sent_hlc)
    }

    fn finish_err(&mut self, now: Instant, cooldown: Duration) {
        self.in_flight = false;
        self.queued_hlc = None;
        self.retry_after = Some(now + cooldown);
    }
}

fn record_count(hook: &Option<PushNotifyCountHook>, count: u64) {
    if count > 0
        && let Some(hook) = hook
    {
        hook(count);
    }
}

fn target_peers(
    members: Option<&Members>,
    discovered: &parking_lot::Mutex<BTreeSet<SocketAddr>>,
    local: SocketAddr,
    self_addresses: &BTreeMap<SocketAddr, Instant>,
) -> BTreeSet<SocketAddr> {
    let mut peers = match members {
        Some(members) if !members.is_empty() => members.snapshot(),
        _ => discovered.lock().clone(),
    };
    peers.remove(&local);
    peers.retain(|peer| !self_addresses.contains_key(peer));
    peers
}

/// The driver of a replication loop's outbound push-notify hints: runs beside
/// `peers::replicate` and is aborted when dropped (along with every in-flight
/// notify send).
pub(crate) struct Driver(tokio::task::JoinHandle<()>);

impl Driver {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn start(
        engine: Arc<Engine>,
        secret: String,
        local: SocketAddr,
        members: Option<Members>,
        discovered: Arc<parking_lot::Mutex<BTreeSet<SocketAddr>>>,
        debounce: Duration,
        on_sent: Option<PushNotifyCountHook>,
        on_coalesced: Option<PushNotifyCountHook>,
    ) -> Self {
        Self::start_with_idle_ttl(
            engine,
            secret,
            local,
            members,
            discovered,
            debounce,
            on_sent,
            on_coalesced,
            POOL_IDLE_TTL,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn start_with_idle_ttl(
        engine: Arc<Engine>,
        secret: String,
        local: SocketAddr,
        members: Option<Members>,
        discovered: Arc<parking_lot::Mutex<BTreeSet<SocketAddr>>>,
        debounce: Duration,
        on_sent: Option<PushNotifyCountHook>,
        on_coalesced: Option<PushNotifyCountHook>,
        idle_ttl: Duration,
    ) -> Self {
        // Snapshot the current local watermark BEFORE subscribing so any commit
        // after `subscribe()` advances strictly beyond `initial_local_hlc` even
        // if the broadcast ring lags immediately.
        let initial_local_hlc = engine
            .witnessed_figure()
            .ok()
            .map_or(Hlc::ZERO, |v| max_hlc_for_node(&v, engine.node_id()));
        // Subscribe ahead of spawning so commits immediately after start are
        // observed without a startup race.
        let events = engine.subscribe();
        // UNSUPERVISED: owned by the replication loop and aborted with it; each
        // notify send is best-effort with periodic anti-entropy as the sole
        // correctness mechanism.
        Self(tokio::spawn(run(
            engine,
            events,
            initial_local_hlc,
            secret,
            local,
            members,
            discovered,
            debounce,
            on_sent,
            on_coalesced,
            idle_ttl,
        )))
    }
}

impl Drop for Driver {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_hlc(
    engine: &Arc<Engine>,
    local_node: NodeId,
    secret: &str,
    local: SocketAddr,
    members: Option<&Members>,
    discovered: &parking_lot::Mutex<BTreeSet<SocketAddr>>,
    on_coalesced: &Option<PushNotifyCountHook>,
    self_addresses: &mut BTreeMap<SocketAddr, Instant>,
    peer_states: &mut HashMap<SocketAddr, PeerNotifyState>,
    notify_pool: &mut PeerStreamPool,
    in_flight: &mut tokio::task::JoinSet<(
        SocketAddr,
        Hlc,
        Result<PooledPeerStream, ProtocolError>,
    )>,
    task_peers: &mut HashMap<tokio::task::Id, SocketAddr>,
    hlc: Hlc,
) {
    self_addresses.retain(|_, at| at.elapsed() < crate::peers::SELF_RECHECK);
    let peers = target_peers(members, discovered, local, self_addresses);
    peer_states.retain(|peer, state| state.in_flight || peers.contains(peer));
    let removed = notify_pool.retain_live(&peers);
    close_pooled_streams(removed).await;
    let idle_ttl = notify_pool.idle_ttl();
    let now = Instant::now();
    for peer in peers {
        let state = peer_states.entry(peer).or_default();
        match state.offer(hlc, now) {
            PeerAction::AlreadySent => {}
            PeerAction::Coalesced => {
                record_count(on_coalesced, 1);
            }
            PeerAction::Send(send_hlc) => {
                let pooled = notify_pool.take(&peer);
                let engine = Arc::clone(engine);
                let secret = secret.to_owned();
                let members = members.cloned();
                // UNSUPERVISED: one best-effort notify send owned by this
                // driver's JoinSet and aborted when the driver drops.
                let handle = in_flight.spawn(async move {
                    let res = send_notify_pooled(
                        &engine,
                        peer,
                        &secret,
                        members.as_ref(),
                        local_node,
                        send_hlc,
                        NOTIFY_TIMEOUT,
                        pooled,
                        idle_ttl,
                    )
                    .await;
                    (peer, send_hlc, res)
                });
                task_peers.insert(handle.id(), peer);
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run(
    engine: Arc<Engine>,
    mut events: tokio::sync::broadcast::Receiver<Arc<kimmy_core::OplogEntry>>,
    initial_local_hlc: Hlc,
    secret: String,
    local: SocketAddr,
    members: Option<Members>,
    discovered: Arc<parking_lot::Mutex<BTreeSet<SocketAddr>>>,
    debounce: Duration,
    on_sent: Option<PushNotifyCountHook>,
    on_coalesced: Option<PushNotifyCountHook>,
    idle_ttl: Duration,
) {
    let local_node = engine.node_id();
    let mut last_observed_local_hlc = initial_local_hlc;
    let mut debouncer = BurstDebouncer::new(debounce);
    let mut peer_states: HashMap<SocketAddr, PeerNotifyState> = HashMap::new();
    let mut self_addresses: BTreeMap<SocketAddr, Instant> = BTreeMap::new();
    let mut notify_pool = PeerStreamPool::with_idle_ttl(idle_ttl);
    let mut in_flight: tokio::task::JoinSet<(
        SocketAddr,
        Hlc,
        Result<PooledPeerStream, ProtocolError>,
    )> = tokio::task::JoinSet::new();
    let mut task_peers: HashMap<tokio::task::Id, SocketAddr> = HashMap::new();

    let note_local_hlc = |hlc: Hlc, coalesced_extra: u64, debouncer: &mut BurstDebouncer| {
        let coalesced = debouncer.record(hlc, coalesced_extra);
        record_count(&on_coalesced, coalesced);
    };

    let handle_lagged =
        |skipped: u64, last_observed_local_hlc: &mut Hlc, debouncer: &mut BurstDebouncer| {
            // Only notify/coalesce on ring lag if our own local watermark actually
            // advanced; a burst of replicated peer entries can overflow the shared
            // broadcast ring without any local commit having occurred.
            if let Ok(witnessed) = engine.witnessed_figure() {
                let hlc = max_hlc_for_node(&witnessed, local_node);
                if hlc > *last_observed_local_hlc {
                    *last_observed_local_hlc = hlc;
                    note_local_hlc(hlc, skipped.saturating_sub(1), debouncer);
                }
            }
        };

    loop {
        let debounce_sleep = async {
            match debouncer.flush_at() {
                Some(until) => tokio::time::sleep_until(until).await,
                None => std::future::pending().await,
            }
        };
        let pool_reap_sleep = async {
            match notify_pool.next_expiry() {
                Some(until) => tokio::time::sleep_until(until).await,
                None => std::future::pending().await,
            }
        };

        tokio::select! {
            received = events.recv() => {
                match received {
                    Ok(entry) => {
                        if entry_notifies_peers(&entry, local_node) {
                            last_observed_local_hlc = last_observed_local_hlc.max(entry.stamp.hlc);
                            note_local_hlc(entry.stamp.hlc, 0, &mut debouncer);
                        }
                    }
                    Err(RecvError::Lagged(skipped)) => {
                        handle_lagged(skipped, &mut last_observed_local_hlc, &mut debouncer);
                    }
                    Err(RecvError::Closed) => {
                        close_pooled_streams(notify_pool.drain_all()).await;
                        return;
                    }
                }
                // Drain additional ready events in a bounded batch BEFORE deciding
                // whether to dispatch, so already-queued bursts collapse into a single
                // max_hlc with zero split leading/trailing sends.
                for _ in 0..MAX_DRAIN_PER_WAKE {
                    match events.try_recv() {
                        Ok(entry) => {
                            if entry_notifies_peers(&entry, local_node) {
                                last_observed_local_hlc =
                                    last_observed_local_hlc.max(entry.stamp.hlc);
                                note_local_hlc(entry.stamp.hlc, 0, &mut debouncer);
                            }
                        }
                        Err(tokio::sync::broadcast::error::TryRecvError::Lagged(skipped)) => {
                            handle_lagged(skipped, &mut last_observed_local_hlc, &mut debouncer);
                        }
                        Err(tokio::sync::broadcast::error::TryRecvError::Empty) => break,
                        Err(tokio::sync::broadcast::error::TryRecvError::Closed) => {
                            close_pooled_streams(notify_pool.drain_all()).await;
                            return;
                        }
                    }
                }
                if let DebounceAction::DispatchNow(hlc) =
                    debouncer.take_ready_or_arm(tokio::time::Instant::now())
                {
                    dispatch_hlc(
                        &engine,
                        local_node,
                        &secret,
                        local,
                        members.as_ref(),
                        &discovered,
                        &on_coalesced,
                        &mut self_addresses,
                        &mut peer_states,
                        &mut notify_pool,
                        &mut in_flight,
                        &mut task_peers,
                        hlc,
                    )
                    .await;
                }
            }
            () = debounce_sleep => {
                let Some(hlc) = debouncer.on_timer(tokio::time::Instant::now()) else {
                    continue;
                };
                dispatch_hlc(
                    &engine,
                    local_node,
                    &secret,
                    local,
                    members.as_ref(),
                    &discovered,
                    &on_coalesced,
                    &mut self_addresses,
                    &mut peer_states,
                    &mut notify_pool,
                    &mut in_flight,
                    &mut task_peers,
                    hlc,
                )
                .await;
            }
            () = pool_reap_sleep => {
                let expired = notify_pool.take_expired();
                close_pooled_streams(expired).await;
            }
            Some(joined) = in_flight.join_next_with_id(), if !in_flight.is_empty() => {
                let (peer, sent_hlc, res) = match joined {
                    Ok((id, done)) => {
                        task_peers.remove(&id);
                        done
                    }
                    Err(e) => {
                        if let Some(peer) = task_peers.remove(&e.id()) {
                            if let Some(mut stale) = notify_pool.evict(&peer) {
                                close(&mut stale.stream).await;
                            }
                            if let Some(state) = peer_states.get_mut(&peer) {
                                state.finish_err(Instant::now(), PEER_FAILURE_COOLDOWN);
                            }
                        }
                        if e.is_panic() {
                            error!(error = %e, "a push-notify send task panicked");
                        }
                        continue;
                    }
                };
                self_addresses.retain(|_, at| at.elapsed() < crate::peers::SELF_RECHECK);
                let live_peers =
                    target_peers(members.as_ref(), &discovered, local, &self_addresses);
                let Some(state) = peer_states.get_mut(&peer) else {
                    if let Ok(mut entry) = res {
                        close(&mut entry.stream).await;
                    }
                    continue;
                };
                match res {
                    Ok(mut entry) => {
                        record_count(&on_sent, 1);
                        if let Some(next_hlc) = state.finish_ok(sent_hlc)
                            && live_peers.contains(&peer)
                        {
                            state.in_flight = true;
                            let engine = Arc::clone(&engine);
                            let secret = secret.clone();
                            let members = members.clone();
                            let pool_ttl = notify_pool.idle_ttl();
                            // UNSUPERVISED: follow-up coalesced notify owned by this
                            // driver's JoinSet and aborted when the driver drops.
                            let handle = in_flight.spawn(async move {
                                let res = send_notify_pooled(
                                    &engine,
                                    peer,
                                    &secret,
                                    members.as_ref(),
                                    local_node,
                                    next_hlc,
                                    NOTIFY_TIMEOUT,
                                    Some(entry),
                                    pool_ttl,
                                )
                                .await;
                                (peer, next_hlc, res)
                            });
                            task_peers.insert(handle.id(), peer);
                        } else if live_peers.contains(&peer)
                            && !engine.is_stopping()
                            && engine.halted().is_none()
                            && !sync_refused()
                            && !peer_dial_refused(peer, entry.their_node)
                            && peer_epoch_current(&engine, entry.their_node, entry.their_epoch)
                        {
                            if let Some(mut evicted) = notify_pool.put(peer, entry) {
                                close(&mut evicted.stream).await;
                            }
                        } else {
                            close(&mut entry.stream).await;
                        }
                    }
                    Err(ProtocolError::SelfContact) => {
                        self_addresses.insert(peer, Instant::now());
                        peer_states.remove(&peer);
                        if let Some(mut stale) = notify_pool.evict(&peer) {
                            close(&mut stale.stream).await;
                        }
                        continue;
                    }
                    Err(e) => {
                        debug!(
                            %peer,
                            error = %e,
                            "best-effort push notify failed; periodic anti-entropy will converge"
                        );
                        if let Some(mut stale) = notify_pool.evict(&peer) {
                            close(&mut stale.stream).await;
                        }
                        state.finish_err(Instant::now(), PEER_FAILURE_COOLDOWN);
                    }
                }
                if !state.in_flight && !live_peers.contains(&peer) {
                    peer_states.remove(&peer);
                    if let Some(mut stale) = notify_pool.evict(&peer) {
                        close(&mut stale.stream).await;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kimmy_core::{Epoch, Origin};
    use std::sync::atomic::{AtomicU64, Ordering};
    use tokio::net::TcpListener;

    const SECRET: &str = "push-notify-test-secret";

    #[test]
    fn pull_wake_coalesces_same_origin_and_caps_distinct_origins() {
        let wake = PullWake::new();
        let a = NodeId::from_bytes([1; 16]);
        assert!(wake.wake(a, Hlc::new(10, 0)));
        assert!(wake.wake(a, Hlc::new(5, 0)), "older hlc keeps higher pending hlc");
        assert!(wake.wake(a, Hlc::new(20, 1)));
        let drained = wake.drain();
        assert_eq!(drained.len(), 1);
        assert_eq!(drained[&a], Hlc::new(20, 1));
        assert!(!wake.has_pending());

        // Cap at MAX_PENDING_WAKES distinct origins.
        for i in 0..MAX_PENDING_WAKES {
            let mut bytes = [0u8; 16];
            bytes[..8].copy_from_slice(&(i as u64).to_be_bytes());
            assert!(wake.wake(NodeId::from_bytes(bytes), Hlc::new(1, 0)));
        }
        let overflow = NodeId::from_bytes([0xFF; 16]);
        assert!(!wake.wake(overflow, Hlc::new(99, 0)), "cap refuses unbounded origin growth");
        assert_eq!(wake.drain().len(), MAX_PENDING_WAKES);
    }

    #[test]
    fn should_wake_checks_watermark_across_epochs_and_ignores_self_or_zero() {
        let local = NodeId::from_bytes([1; 16]);
        let peer = NodeId::from_bytes([2; 16]);
        let mut witnessed = VersionVector::default();
        witnessed.insert(Origin::new(peer, Epoch::from_u64(1)), Hlc::new(100, 0));
        witnessed.insert(Origin::new(peer, Epoch::from_u64(2)), Hlc::new(200, 3));

        assert!(!should_wake_for_notify(&witnessed, local, local, Hlc::new(999, 0)), "never self");
        assert!(!should_wake_for_notify(&witnessed, local, peer, Hlc::ZERO), "never zero");
        assert!(!should_wake_for_notify(&witnessed, local, peer, Hlc::new(150, 0)), "stale hlc");
        assert!(
            !should_wake_for_notify(&witnessed, local, peer, Hlc::new(200, 3)),
            "equal hlc is already witnessed"
        );
        assert!(
            should_wake_for_notify(&witnessed, local, peer, Hlc::new(200, 4)),
            "strictly newer hlc wakes"
        );
        let unseen = NodeId::from_bytes([3; 16]);
        assert!(
            should_wake_for_notify(&witnessed, local, unseen, Hlc::new(1, 0)),
            "unseen origin with non-zero hlc wakes"
        );
    }

    #[test]
    fn peer_notify_state_bounds_in_flight_to_one_and_coalesces_bursts() {
        let mut state = PeerNotifyState::default();
        let t0 = Instant::now();

        // First offer sends immediately.
        assert_eq!(state.offer(Hlc::new(10, 0), t0), PeerAction::Send(Hlc::new(10, 0)));
        assert!(state.in_flight);

        // Bursts while in flight coalesce into a single queued_hlc without spawning a second send.
        assert_eq!(state.offer(Hlc::new(11, 0), t0), PeerAction::Coalesced);
        assert_eq!(state.offer(Hlc::new(15, 0), t0), PeerAction::Coalesced);
        assert_eq!(state.offer(Hlc::new(12, 0), t0), PeerAction::Coalesced);
        assert_eq!(state.queued_hlc, Some(Hlc::new(15, 0)));

        // Completing the first send yields the single highest coalesced HLC.
        assert_eq!(state.finish_ok(Hlc::new(10, 0)), Some(Hlc::new(15, 0)));
        state.in_flight = true;
        assert_eq!(state.finish_ok(Hlc::new(15, 0)), None);

        // Offering an already-sent HLC is a no-op.
        assert_eq!(state.offer(Hlc::new(15, 0), t0), PeerAction::AlreadySent);

        // On send error, queued hints are dropped and cooldown suppresses immediate retries.
        assert_eq!(state.offer(Hlc::new(20, 0), t0), PeerAction::Send(Hlc::new(20, 0)));
        assert_eq!(state.offer(Hlc::new(21, 0), t0), PeerAction::Coalesced);
        state.finish_err(t0, Duration::from_secs(1));
        assert!(!state.in_flight);
        assert_eq!(state.queued_hlc, None);
        assert_eq!(
            state.offer(Hlc::new(22, 0), t0 + Duration::from_millis(500)),
            PeerAction::Coalesced
        );
        assert_eq!(
            state.offer(Hlc::new(22, 0), t0 + Duration::from_secs(2)),
            PeerAction::Send(Hlc::new(22, 0))
        );
    }

    #[tokio::test]
    async fn driver_coalesces_write_burst_and_wakes_live_peer() {
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let engine_a = Arc::new(Engine::open(&dir_a.path().join("a.redb")).unwrap());
        let engine_b = Arc::new(Engine::open(&dir_b.path().join("b.redb")).unwrap());

        let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr_b = listener_b.local_addr().unwrap();
        let wake_b = PullWake::new();
        let serve_b = tokio::spawn(crate::transport::serve_with_wake(
            Arc::clone(&engine_b),
            listener_b,
            SECRET.into(),
            None,
            None,
            None,
            Arc::new(crate::tls::ClusterTls::new().unwrap()),
            None,
            Some(wake_b.clone()),
        ));

        let members_a = Members::default();
        members_a.insert_for_test(addr_b, engine_b.node_id());
        let discovered = Arc::new(parking_lot::Mutex::new(BTreeSet::new()));
        let sent = Arc::new(AtomicU64::new(0));
        let coalesced = Arc::new(AtomicU64::new(0));
        let _driver = Driver::start(
            Arc::clone(&engine_a),
            SECRET.into(),
            "127.0.0.1:1".parse().unwrap(),
            Some(members_a),
            discovered,
            Duration::from_millis(30),
            Some(Arc::new({
                let sent = Arc::clone(&sent);
                move |n| {
                    sent.fetch_add(n, Ordering::Relaxed);
                }
            })),
            Some(Arc::new({
                let coalesced = Arc::clone(&coalesced);
                move |n| {
                    coalesced.fetch_add(n, Ordering::Relaxed);
                }
            })),
        );

        // Commit a burst of 20 documents rapidly on A.
        let coll = engine_a.create_collection("app", "events").unwrap();
        for i in 0..20 {
            engine_a.insert(&coll, bson::doc! { "seq": i }).unwrap();
        }

        // B's PullWake receives a hint naming A well within 1s.
        tokio::time::timeout(Duration::from_secs(5), wake_b.wait())
            .await
            .expect("peer B wakes promptly on Notify");
        let hints = wake_b.drain();
        assert!(hints.contains_key(&engine_a.node_id()), "wake hint names origin A: {hints:?}");
        assert!(sent.load(Ordering::Relaxed) >= 1, "at least one notify sent");
        assert!(
            coalesced.load(Ordering::Relaxed) >= 1,
            "burst commits coalesced: sent={}, coalesced={}",
            sent.load(Ordering::Relaxed),
            coalesced.load(Ordering::Relaxed)
        );
        assert!(
            sent.load(Ordering::Relaxed) < 20,
            "burst must coalesce rather than sending one notify per commit"
        );
        serve_b.abort();
    }

    #[tokio::test]
    async fn dead_peer_never_blocks_local_writes() {
        let dir_a = tempfile::tempdir().unwrap();
        let engine_a = Arc::new(Engine::open(&dir_a.path().join("a.redb")).unwrap());

        // Bind then drop a listener so connection is immediately refused.
        let dead_addr = {
            let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
            l.local_addr().unwrap()
        };
        let members_a = Members::default();
        members_a.insert_for_test(dead_addr, NodeId::from_bytes([9; 16]));
        let discovered = Arc::new(parking_lot::Mutex::new(BTreeSet::new()));
        let sent = Arc::new(AtomicU64::new(0));
        let _driver = Driver::start(
            Arc::clone(&engine_a),
            SECRET.into(),
            "127.0.0.1:1".parse().unwrap(),
            Some(members_a),
            discovered,
            Duration::from_millis(5),
            Some(Arc::new({
                let sent = Arc::clone(&sent);
                move |n| {
                    sent.fetch_add(n, Ordering::Relaxed);
                }
            })),
            None,
        );

        let coll = engine_a.create_collection("app", "events").unwrap();
        let started = Instant::now();
        for i in 0..25 {
            engine_a.insert(&coll, bson::doc! { "seq": i }).unwrap();
        }
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "writes must never block behind a dead peer: {:?}",
            started.elapsed()
        );
        assert_eq!(sent.load(Ordering::Relaxed), 0, "dead peer receives no sent count");
    }

    #[tokio::test]
    async fn local_observation_entry_never_notifies_peers() {
        use kimmy_core::{CollectionId, OpKind, OplogEntry, Stamp};

        let local = NodeId::from_bytes([1; 16]);
        let remote = NodeId::from_bytes([2; 16]);
        let make = |node, kind| OplogEntry {
            stamp: Stamp { hlc: Hlc::new(10, 0), node, epoch: Epoch::from_u64(1) },
            kind,
            collection: CollectionId(1),
            doc_id: None,
            body: None,
            meta: None,
        };
        assert!(entry_notifies_peers(&make(local, OpKind::Insert), local));
        assert!(!entry_notifies_peers(&make(remote, OpKind::Insert), local));
        for local_only in [
            OpKind::UniqueViolation,
            OpKind::UnkeyedDocument,
            OpKind::OutReplaced,
            OpKind::CollectionReplaced,
        ] {
            assert!(
                !entry_notifies_peers(&make(local, local_only), local),
                "{local_only:?} must not trigger peer notify"
            );
        }

        // End-to-end: trigger a real UniqueViolation observation on B during replicated apply
        // and verify B emits 0 Notify hints and never wakes A.
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let engine_a = Arc::new(Engine::open(&dir_a.path().join("a.redb")).unwrap());
        let engine_b = Arc::new(Engine::open(&dir_b.path().join("b.redb")).unwrap());

        let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr_a = listener_a.local_addr().unwrap();
        let wake_a = PullWake::new();
        let serve_a = tokio::spawn(crate::transport::serve_with_wake(
            Arc::clone(&engine_a),
            listener_a,
            SECRET.into(),
            None,
            None,
            None,
            Arc::new(crate::tls::ClusterTls::new().unwrap()),
            None,
            Some(wake_a.clone()),
        ));

        // Create collection + unique index on A and sync it to B.
        let coll_a = engine_a.create_collection("app", "users").unwrap();
        engine_a
            .create_index(
                "app",
                "users",
                vec![kimmy_storage::IndexField::ascending("email")],
                true,
                Some("email_unique".into()),
            )
            .unwrap();
        crate::transport::sync_once(&engine_b, addr_a, SECRET, None).await.unwrap();
        let coll_b = engine_b.get_collection("app", "users").unwrap();

        // Insert a local document on B BEFORE starting B's push-notify driver.
        engine_b.insert(&coll_b, bson::doc! { "email": "dup@example.com", "from": "b" }).unwrap();

        let members_b = Members::default();
        members_b.insert_for_test(addr_a, engine_a.node_id());
        let discovered_b = Arc::new(parking_lot::Mutex::new(BTreeSet::new()));
        let sent_b = Arc::new(AtomicU64::new(0));
        let coalesced_b = Arc::new(AtomicU64::new(0));
        let _driver_b = Driver::start(
            Arc::clone(&engine_b),
            SECRET.into(),
            "127.0.0.1:2".parse().unwrap(),
            Some(members_b),
            discovered_b,
            Duration::from_millis(5),
            Some(Arc::new({
                let sent_b = Arc::clone(&sent_b);
                move |n| {
                    sent_b.fetch_add(n, Ordering::Relaxed);
                }
            })),
            Some(Arc::new({
                let coalesced_b = Arc::clone(&coalesced_b);
                move |n| {
                    coalesced_b.fetch_add(n, Ordering::Relaxed);
                }
            })),
        );

        // Insert a conflicting email on A and pull it into B, publishing a UniqueViolation
        // observation stamped with B's own node id.
        let mut observe_b = engine_b.subscribe();
        engine_a.insert(&coll_a, bson::doc! { "email": "dup@example.com", "from": "a" }).unwrap();
        crate::transport::sync_once(&engine_b, addr_a, SECRET, None).await.unwrap();

        let mut saw_violation = false;
        while let Ok(entry) = observe_b.try_recv() {
            if entry.kind == OpKind::UniqueViolation && entry.stamp.node == engine_b.node_id() {
                saw_violation = true;
            }
        }
        assert!(saw_violation, "premise: replicated conflict emitted a local UniqueViolation");

        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(sent_b.load(Ordering::Relaxed), 0, "local observation must not send Notify");
        assert_eq!(
            coalesced_b.load(Ordering::Relaxed),
            0,
            "local observation must not count as coalesced"
        );
        assert!(!wake_a.has_pending(), "peer A must not be woken by B's local observation");
        serve_a.abort();
    }

    #[tokio::test]
    async fn broadcast_lag_from_replicated_entries_does_not_inflate_coalesced_or_notify() {
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let engine_a = Arc::new(Engine::open(&dir_a.path().join("a.redb")).unwrap());
        let engine_b = Arc::new(Engine::open(&dir_b.path().join("b.redb")).unwrap());

        let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr_a = listener_a.local_addr().unwrap();
        let wake_a = PullWake::new();
        let serve_a = tokio::spawn(crate::transport::serve_with_wake(
            Arc::clone(&engine_a),
            listener_a,
            SECRET.into(),
            None,
            None,
            None,
            Arc::new(crate::tls::ClusterTls::new().unwrap()),
            None,
            Some(wake_a.clone()),
        ));

        // Seed one local commit on B before starting B's driver so B already has a non-zero
        // local watermark (`initial_local_hlc > Hlc::ZERO`).
        let coll_b = engine_b.create_collection("app", "local_seed").unwrap();
        engine_b.insert(&coll_b, bson::doc! { "seed": 1 }).unwrap();

        // Write 1,100 documents on A (> 1,024 broadcast ring capacity) using bulk insert.
        let coll_a = engine_a.create_collection("app", "bulk").unwrap();
        let docs: Vec<bson::Document> = (0..1_100).map(|i| bson::doc! { "seq": i }).collect();
        engine_a.insert_many(&coll_a, docs).unwrap();

        let members_b = Members::default();
        members_b.insert_for_test(addr_a, engine_a.node_id());
        let discovered_b = Arc::new(parking_lot::Mutex::new(BTreeSet::new()));
        let sent_b = Arc::new(AtomicU64::new(0));
        let coalesced_b = Arc::new(AtomicU64::new(0));
        let _driver_b = Driver::start(
            Arc::clone(&engine_b),
            SECRET.into(),
            "127.0.0.1:2".parse().unwrap(),
            Some(members_b),
            discovered_b,
            Duration::from_millis(5),
            Some(Arc::new({
                let sent_b = Arc::clone(&sent_b);
                move |n| {
                    sent_b.fetch_add(n, Ordering::Relaxed);
                }
            })),
            Some(Arc::new({
                let coalesced_b = Arc::clone(&coalesced_b);
                move |n| {
                    coalesced_b.fetch_add(n, Ordering::Relaxed);
                }
            })),
        );

        // Pull both batches from A -> B, overflowing B's 1,024-slot broadcast ring with
        // remote-origin entries while B makes zero new local commits.
        crate::transport::sync_once(&engine_b, addr_a, SECRET, None).await.unwrap();
        crate::transport::sync_once(&engine_b, addr_a, SECRET, None).await.unwrap();

        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(sent_b.load(Ordering::Relaxed), 0, "replicated lag must not send Notify");
        assert_eq!(
            coalesced_b.load(Ordering::Relaxed),
            0,
            "replicated lag must not inflate coalesced counter"
        );
        assert!(!wake_a.has_pending(), "peer A must not be woken by B's replicated-entry lag");
        serve_a.abort();
    }

    #[tokio::test]
    async fn wildcard_local_self_dial_is_cached_and_not_counted_as_sent() {
        let dir_a = tempfile::tempdir().unwrap();
        let engine_a = Arc::new(Engine::open(&dir_a.path().join("a.redb")).unwrap());

        let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr_a = listener_a.local_addr().unwrap();
        let serve_a = tokio::spawn(crate::transport::serve_with_wake(
            Arc::clone(&engine_a),
            listener_a,
            SECRET.into(),
            None,
            None,
            None,
            Arc::new(crate::tls::ClusterTls::new().unwrap()),
            None,
            None,
        ));

        // Discovery-only mode with wildcard bind `0.0.0.0:<port>` and `discovered` containing
        // our own concrete `127.0.0.1:<port>` address.
        let wildcard_local: SocketAddr = format!("0.0.0.0:{}", addr_a.port()).parse().unwrap();
        let discovered = Arc::new(parking_lot::Mutex::new(BTreeSet::from([addr_a])));
        let sent = Arc::new(AtomicU64::new(0));
        let _driver = Driver::start(
            Arc::clone(&engine_a),
            SECRET.into(),
            wildcard_local,
            None,
            discovered,
            Duration::from_millis(10),
            Some(Arc::new({
                let sent = Arc::clone(&sent);
                move |n| {
                    sent.fetch_add(n, Ordering::Relaxed);
                }
            })),
            None,
        );

        let coll = engine_a.create_collection("app", "selfcheck").unwrap();
        engine_a.insert(&coll, bson::doc! { "seq": 1 }).unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        engine_a.insert(&coll, bson::doc! { "seq": 2 }).unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;

        assert_eq!(sent.load(Ordering::Relaxed), 0, "self-contact must never count as sent");
        serve_a.abort();
    }

    #[test]
    fn burst_debouncer_fires_leading_edge_when_idle_and_coalesces_burst_to_trailing_edge() {
        let window = Duration::from_millis(25);
        let mut debouncer = BurstDebouncer::new(window);
        let t0 = tokio::time::Instant::now();

        // Empty state waits without arming a timer, and Hlc::ZERO is ignored.
        assert_eq!(debouncer.take_ready_or_arm(t0), DebounceAction::Wait);
        assert_eq!(debouncer.flush_at(), None);
        assert_eq!(debouncer.record(Hlc::ZERO, 5), 0);
        assert_eq!(debouncer.take_ready_or_arm(t0), DebounceAction::Wait);

        // Idle leading edge dispatches immediately without waiting `window`.
        assert_eq!(debouncer.record(Hlc::new(10, 0), 0), 0);
        assert_eq!(debouncer.take_ready_or_arm(t0), DebounceAction::DispatchNow(Hlc::new(10, 0)));
        assert_eq!(debouncer.flush_at(), None);

        // Follow-up burst inside `window` folds via `max` and anchors `flush_at` to `t0 + window`.
        assert_eq!(debouncer.record(Hlc::new(11, 0), 0), 0);
        assert_eq!(
            debouncer.take_ready_or_arm(t0 + Duration::from_millis(5)),
            DebounceAction::Wait
        );
        assert_eq!(debouncer.flush_at(), Some(t0 + window));

        assert_eq!(debouncer.record(Hlc::new(15, 0), 0), 1);
        assert_eq!(
            debouncer.take_ready_or_arm(t0 + Duration::from_millis(12)),
            DebounceAction::Wait
        );
        assert_eq!(
            debouncer.flush_at(),
            Some(t0 + window),
            "subsequent burst entries must not slide the trailing deadline"
        );

        assert_eq!(debouncer.record(Hlc::new(13, 0), 2), 3);
        assert_eq!(
            debouncer.take_ready_or_arm(t0 + Duration::from_millis(18)),
            DebounceAction::Wait
        );
        assert_eq!(debouncer.flush_at(), Some(t0 + window));

        // Trailing-edge timer fires with the highest pending HLC and clears `flush_at`.
        let t_trail = t0 + window;
        assert_eq!(debouncer.on_timer(t_trail), Some(Hlc::new(15, 0)));
        assert_eq!(debouncer.flush_at(), None);
        assert_eq!(debouncer.on_timer(t_trail + Duration::from_millis(1)), None);

        // Return to idle (`now - last_dispatched_at >= window`) fires leading edge again.
        let t_idle = t_trail + window;
        assert_eq!(debouncer.record(Hlc::new(20, 0), 0), 0);
        assert_eq!(
            debouncer.take_ready_or_arm(t_idle),
            DebounceAction::DispatchNow(Hlc::new(20, 0))
        );
        assert_eq!(debouncer.flush_at(), None);

        // Timer-starvation guard: if a trailing flush is armed and another event arrives
        // at or past `flush_at` before the timer branch wins `select!`, dispatch immediately
        // and clear `flush_at`.
        assert_eq!(debouncer.record(Hlc::new(21, 0), 0), 0);
        assert_eq!(
            debouncer.take_ready_or_arm(t_idle + Duration::from_millis(10)),
            DebounceAction::Wait
        );
        assert_eq!(debouncer.flush_at(), Some(t_idle + window));

        let t_past_flush = t_idle + window;
        assert_eq!(debouncer.record(Hlc::new(22, 0), 0), 1);
        assert_eq!(
            debouncer.take_ready_or_arm(t_past_flush),
            DebounceAction::DispatchNow(Hlc::new(22, 0))
        );
        assert_eq!(debouncer.flush_at(), None);

        // A follow-up after that starvation-guard dispatch is anchored to `t_past_flush + window`,
        // even if a non-monotonic clock sample `now < last_dispatched_at` is observed.
        assert_eq!(debouncer.record(Hlc::new(23, 0), 0), 0);
        assert_eq!(debouncer.take_ready_or_arm(t_idle), DebounceAction::Wait);
        assert_eq!(debouncer.flush_at(), Some(t_past_flush + window));
        assert_eq!(
            debouncer.take_ready_or_arm(t_past_flush + Duration::from_millis(5)),
            DebounceAction::Wait
        );
        assert_eq!(debouncer.flush_at(), Some(t_past_flush + window));

        // Recording `extra_coalesced > 0` from empty `pending_hlc` returns `extra_coalesced`
        // verbatim, and `Duration::MAX` overflow falls back to immediate dispatch without panic.
        let mut huge = BurstDebouncer::new(Duration::MAX);
        assert_eq!(huge.record(Hlc::new(1, 0), 3), 3);
        assert_eq!(huge.take_ready_or_arm(t0), DebounceAction::DispatchNow(Hlc::new(1, 0)));
        assert_eq!(huge.flush_at(), None);
        assert_eq!(huge.record(Hlc::new(2, 0), 0), 0);
        assert_eq!(
            huge.take_ready_or_arm(t0 + Duration::from_millis(1)),
            DebounceAction::DispatchNow(Hlc::new(2, 0)),
            "checked_add overflow must fall back to immediate dispatch without panicking"
        );
        assert_eq!(huge.flush_at(), None);

        // Zero window always dispatches immediately on every wake without arming a timer.
        let mut zero = BurstDebouncer::new(Duration::ZERO);
        assert_eq!(zero.record(Hlc::new(1, 0), 0), 0);
        assert_eq!(zero.take_ready_or_arm(t0), DebounceAction::DispatchNow(Hlc::new(1, 0)));
        assert_eq!(zero.flush_at(), None);
        assert_eq!(zero.record(Hlc::new(2, 0), 0), 0);
        assert_eq!(zero.take_ready_or_arm(t0), DebounceAction::DispatchNow(Hlc::new(2, 0)));
        assert_eq!(zero.flush_at(), None);
        // Pre-drained batch with zero window still collapses into one dispatch.
        assert_eq!(zero.record(Hlc::new(3, 0), 0), 0);
        assert_eq!(zero.record(Hlc::new(4, 0), 0), 1);
        assert_eq!(zero.take_ready_or_arm(t0), DebounceAction::DispatchNow(Hlc::new(4, 0)));
        assert_eq!(zero.flush_at(), None);
    }

    #[tokio::test]
    async fn driver_fires_idle_commit_immediately_without_waiting_full_debounce() {
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let engine_a = Arc::new(Engine::open(&dir_a.path().join("a.redb")).unwrap());
        let engine_b = Arc::new(Engine::open(&dir_b.path().join("b.redb")).unwrap());

        let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr_b = listener_b.local_addr().unwrap();
        let wake_b = PullWake::new();
        let serve_b = tokio::spawn(crate::transport::serve_with_wake(
            Arc::clone(&engine_b),
            listener_b,
            SECRET.into(),
            None,
            None,
            None,
            Arc::new(crate::tls::ClusterTls::new().unwrap()),
            None,
            Some(wake_b.clone()),
        ));

        // Create collection before starting the driver so the first test write is a clean
        // single idle commit.
        let coll = engine_a.create_collection("app", "events").unwrap();

        let members_a = Members::default();
        members_a.insert_for_test(addr_b, engine_b.node_id());
        let discovered = Arc::new(parking_lot::Mutex::new(BTreeSet::new()));
        let sent = Arc::new(AtomicU64::new(0));
        let coalesced = Arc::new(AtomicU64::new(0));
        let debounce = Duration::from_millis(1_500);
        let _driver = Driver::start(
            Arc::clone(&engine_a),
            SECRET.into(),
            "127.0.0.1:1".parse().unwrap(),
            Some(members_a),
            discovered,
            debounce,
            Some(Arc::new({
                let sent = Arc::clone(&sent);
                move |n| {
                    sent.fetch_add(n, Ordering::Relaxed);
                }
            })),
            Some(Arc::new({
                let coalesced = Arc::clone(&coalesced);
                move |n| {
                    coalesced.fetch_add(n, Ordering::Relaxed);
                }
            })),
        );
        tokio::task::yield_now().await;

        // 1. Single idle commit wakes peer immediately (< 700 ms) despite 1500 ms debounce.
        engine_a.insert(&coll, bson::doc! { "seq": 0 }).unwrap();
        let t_idle = Instant::now();
        tokio::time::timeout(Duration::from_millis(700), wake_b.wait())
            .await
            .expect("idle commit must wake peer immediately ahead of 1500 ms debounce");
        let idle_elapsed = t_idle.elapsed();
        assert!(
            idle_elapsed < Duration::from_millis(700),
            "idle leading-edge wake took {idle_elapsed:?}"
        );
        let hints = wake_b.drain();
        assert!(hints.contains_key(&engine_a.node_id()), "wake hint names origin A: {hints:?}");

        // 2. Immediate follow-up 10-doc burst coalesces into a single trailing notify.
        for i in 1..=10 {
            engine_a.insert(&coll, bson::doc! { "seq": i }).unwrap();
            tokio::task::yield_now().await;
        }
        let expected_hlc =
            max_hlc_for_node(&engine_a.witnessed_figure().unwrap(), engine_a.node_id());

        let mut seen_hlc = Hlc::ZERO;
        let deadline = Instant::now() + Duration::from_secs(5);
        while seen_hlc < expected_hlc {
            let remaining = deadline
                .checked_duration_since(Instant::now())
                .expect("coalesced burst must deliver final HLC via trailing notify");
            tokio::time::timeout(remaining, wake_b.wait())
                .await
                .expect("coalesced burst must fire trailing notify after 1500 ms window");
            if let Some(&hlc) = wake_b.drain().get(&engine_a.node_id()) {
                seen_hlc = seen_hlc.max(hlc);
            }
        }
        assert!(
            seen_hlc >= expected_hlc,
            "trailing notify must carry final burst HLC: seen={seen_hlc:?}, expected={expected_hlc:?}"
        );

        // Wait briefly for the in-flight send task to finish and record `on_sent`.
        let deadline = Instant::now() + Duration::from_millis(500);
        while sent.load(Ordering::Relaxed) < 2 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;

        let total_sent = sent.load(Ordering::Relaxed);
        let total_coalesced = coalesced.load(Ordering::Relaxed);
        assert!(
            total_coalesced >= 8,
            "10-doc follow-up burst must coalesce: coalesced={total_coalesced}, sent={total_sent}"
        );
        assert!(
            total_sent <= 2,
            "idle commit + 10-doc burst must emit at most 2 notifies: sent={total_sent}, coalesced={total_coalesced}"
        );

        serve_b.abort();
    }
}
