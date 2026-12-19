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
use crate::protocol::{Message, ProtocolError, write_frame};
use crate::transport::{close, dial};

/// Default debounce window for coalescing local commits before notifying peers.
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
        let (mut stream, _their_node) = dial(engine, peer, secret, members).await?;
        write_frame(&mut stream, &Message::Notify { origin, hlc }).await?;
        close(&mut stream).await;
        Ok(())
    })
    .await
    .unwrap_or_else(|_| Err(ProtocolError::TimedOut("push notify".into())))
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
) -> BTreeSet<SocketAddr> {
    let mut peers = match members {
        Some(members) if !members.is_empty() => members.snapshot(),
        _ => discovered.lock().clone(),
    };
    peers.remove(&local);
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
        // Subscribe ahead of spawning so commits immediately after start are
        // observed without a startup race.
        let events = engine.subscribe();
        // UNSUPERVISED: owned by the replication loop and aborted with it; each
        // notify send is best-effort with periodic anti-entropy as the sole
        // correctness mechanism.
        Self(tokio::spawn(run(
            engine,
            events,
            secret,
            local,
            members,
            discovered,
            debounce,
            on_sent,
            on_coalesced,
        )))
    }
}

impl Drop for Driver {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[allow(clippy::too_many_arguments)]
async fn run(
    engine: Arc<Engine>,
    mut events: tokio::sync::broadcast::Receiver<Arc<kimmy_core::OplogEntry>>,
    secret: String,
    local: SocketAddr,
    members: Option<Members>,
    discovered: Arc<parking_lot::Mutex<BTreeSet<SocketAddr>>>,
    debounce: Duration,
    on_sent: Option<PushNotifyCountHook>,
    on_coalesced: Option<PushNotifyCountHook>,
) {
    let local_node = engine.node_id();
    let mut pending_hlc: Option<Hlc> = None;
    let mut debounce_until: Option<tokio::time::Instant> = None;
    let mut peer_states: HashMap<SocketAddr, PeerNotifyState> = HashMap::new();
    let mut in_flight: tokio::task::JoinSet<(SocketAddr, Hlc, Result<(), ProtocolError>)> =
        tokio::task::JoinSet::new();

    let note_local_hlc =
        |hlc: Hlc,
         coalesced_extra: u64,
         pending_hlc: &mut Option<Hlc>,
         debounce_until: &mut Option<tokio::time::Instant>| {
            if hlc == Hlc::ZERO {
                return;
            }
            let mut coalesced = coalesced_extra;
            if let Some(prev) = *pending_hlc {
                coalesced = coalesced.saturating_add(1);
                *pending_hlc = Some(prev.max(hlc));
            } else {
                *pending_hlc = Some(hlc);
                *debounce_until = Some(tokio::time::Instant::now() + debounce);
            }
            record_count(&on_coalesced, coalesced);
        };

    loop {
        let debounce_sleep = async {
            match debounce_until {
                Some(until) => tokio::time::sleep_until(until).await,
                None => std::future::pending().await,
            }
        };

        tokio::select! {
            received = events.recv() => {
                match received {
                    Ok(entry) => {
                        if entry.stamp.node == local_node {
                            note_local_hlc(entry.stamp.hlc, 0, &mut pending_hlc, &mut debounce_until);
                        }
                    }
                    Err(RecvError::Lagged(skipped)) => {
                        // A write burst overflowed the broadcast ring: recover our
                        // latest local HLC from storage and coalesce the entire
                        // skipped stretch into one pending hint.
                        if let Ok(witnessed) = engine.witnessed_figure() {
                            let hlc = max_hlc_for_node(&witnessed, local_node);
                            note_local_hlc(
                                hlc,
                                skipped.saturating_sub(1),
                                &mut pending_hlc,
                                &mut debounce_until,
                            );
                        }
                    }
                    Err(RecvError::Closed) => return,
                }
                // Drain additional ready events in a bounded batch so rapid bursts
                // coalesce without spinning the select loop.
                for _ in 0..MAX_DRAIN_PER_WAKE {
                    match events.try_recv() {
                        Ok(entry) => {
                            if entry.stamp.node == local_node {
                                note_local_hlc(
                                    entry.stamp.hlc,
                                    0,
                                    &mut pending_hlc,
                                    &mut debounce_until,
                                );
                            }
                        }
                        Err(tokio::sync::broadcast::error::TryRecvError::Lagged(skipped)) => {
                            if let Ok(witnessed) = engine.witnessed_figure() {
                                let hlc = max_hlc_for_node(&witnessed, local_node);
                                note_local_hlc(
                                    hlc,
                                    skipped.saturating_sub(1),
                                    &mut pending_hlc,
                                    &mut debounce_until,
                                );
                            }
                        }
                        Err(tokio::sync::broadcast::error::TryRecvError::Empty) => break,
                        Err(tokio::sync::broadcast::error::TryRecvError::Closed) => return,
                    }
                }
            }
            () = debounce_sleep => {
                debounce_until = None;
                let Some(hlc) = pending_hlc.take() else { continue };
                let peers = target_peers(members.as_ref(), &discovered, local);
                peer_states.retain(|peer, state| state.in_flight || peers.contains(peer));
                let now = Instant::now();
                for peer in peers {
                    let state = peer_states.entry(peer).or_default();
                    match state.offer(hlc, now) {
                        PeerAction::AlreadySent => {}
                        PeerAction::Coalesced => {
                            record_count(&on_coalesced, 1);
                        }
                        PeerAction::Send(send_hlc) => {
                            let engine = Arc::clone(&engine);
                            let secret = secret.clone();
                            let members = members.clone();
                            // UNSUPERVISED: one best-effort notify send owned by this
                            // driver's JoinSet and aborted when the driver drops.
                            in_flight.spawn(async move {
                                let res = send_notify(
                                    &engine,
                                    peer,
                                    &secret,
                                    members.as_ref(),
                                    local_node,
                                    send_hlc,
                                    NOTIFY_TIMEOUT,
                                )
                                .await;
                                (peer, send_hlc, res)
                            });
                        }
                    }
                }
            }
            Some(joined) = in_flight.join_next(), if !in_flight.is_empty() => {
                let (peer, sent_hlc, res) = match joined {
                    Ok(done) => done,
                    Err(e) => {
                        if e.is_panic() {
                            error!(error = %e, "a push-notify send task panicked");
                        }
                        continue;
                    }
                };
                let live_peers = target_peers(members.as_ref(), &discovered, local);
                let Some(state) = peer_states.get_mut(&peer) else { continue };
                match res {
                    Ok(()) => {
                        record_count(&on_sent, 1);
                        if let Some(next_hlc) = state.finish_ok(sent_hlc)
                            && live_peers.contains(&peer)
                        {
                            state.in_flight = true;
                            let engine = Arc::clone(&engine);
                            let secret = secret.clone();
                            let members = members.clone();
                            // UNSUPERVISED: follow-up coalesced notify owned by this
                            // driver's JoinSet and aborted when the driver drops.
                            in_flight.spawn(async move {
                                let res = send_notify(
                                    &engine,
                                    peer,
                                    &secret,
                                    members.as_ref(),
                                    local_node,
                                    next_hlc,
                                    NOTIFY_TIMEOUT,
                                )
                                .await;
                                (peer, next_hlc, res)
                            });
                        }
                    }
                    Err(e) => {
                        debug!(
                            %peer,
                            error = %e,
                            "best-effort push notify failed; periodic anti-entropy will converge"
                        );
                        state.finish_err(Instant::now(), PEER_FAILURE_COOLDOWN);
                    }
                }
                if !state.in_flight && !live_peers.contains(&peer) {
                    peer_states.remove(&peer);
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
}
