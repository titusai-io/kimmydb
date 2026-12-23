//! Bounded per-peer TLS stream pool for replication (`push_notify` and `sync_pull`).
//!
//! Cluster protocol 8 already serves multiple frames per authenticated connection
//! up to `SERVE_IDLE_TIMEOUT` (300 s). Keeping one idle stream per live peer
//! per subsystem eliminates the per-hop TCP + TLS 1.3 + channel-bound HMAC
//! handshake cost without changing the wire protocol.
//!
//! Each subsystem (`push_notify` and `peers::replicate`) owns its own pool and
//! never shares a socket with the other. The pool itself holds no `Arc<Engine>`
//! and spawns no background tasks (ADR-184); callers reap expired and evicted
//! streams explicitly and close them via [`crate::transport::close`] so the
//! serving side observes a clean TLS `close_notify` well before its idle bound.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::time::Duration;

use kimmy_core::{Epoch, NodeId};
use tokio::net::TcpStream;
use tokio::time::Instant;
use tokio_rustls::client::TlsStream;

/// Maximum time a pooled peer stream may sit idle before the client proactively
/// closes it with TLS `close_notify`.
///
/// Strictly below [`crate::transport::STREAM_REUSE_WITHIN`] (270 s), which is
/// strictly below [`crate::transport::SERVE_IDLE_TIMEOUT`] (300 s), so an idle
/// cluster closes pooled connections cleanly from the client side and never
/// triggers `kimmy_sync_serve_failures_total{reason="idle"}`.
pub(crate) const POOL_IDLE_TTL: Duration = Duration::from_secs(120);

const _: () = assert!(
    POOL_IDLE_TTL.as_secs() < crate::transport::STREAM_REUSE_WITHIN.as_secs(),
    "pooled streams must expire before the round reuse bound"
);
const _: () = assert!(
    crate::transport::STREAM_REUSE_WITHIN.as_secs()
        < crate::transport::SERVE_IDLE_TIMEOUT.as_secs(),
    "the round reuse bound must stay below the server idle timeout"
);

/// Maximum distinct peer streams held simultaneously in one pool.
///
/// When full, inserting a new peer evicts the least-recently-used idle stream
/// and returns it to the caller for clean TLS shutdown.
pub(crate) const MAX_POOLED_PEERS: usize = 64;

/// One authenticated peer stream held in a [`PeerStreamPool`].
pub(crate) struct PooledStream<S = TlsStream<TcpStream>> {
    pub(crate) stream: S,
    pub(crate) their_node: NodeId,
    pub(crate) their_epoch: Epoch,
    pub(crate) last_used: Instant,
}

/// Concrete TLS-over-TCP pooled peer stream used in production.
pub(crate) type PooledPeerStream = PooledStream<TlsStream<TcpStream>>;

/// Bounded, LRU-evicting, idle-expiring pool of authenticated per-peer streams.
///
/// Holds no `Arc<Engine>` and spawns no background tasks. Every method that
/// removes an idle or evicted stream returns it so the caller can close it
/// cleanly with [`crate::transport::close`].
pub(crate) struct PeerStreamPool<S = TlsStream<TcpStream>> {
    entries: BTreeMap<SocketAddr, PooledStream<S>>,
    idle_ttl: Duration,
    max_peers: usize,
}

impl<S> Default for PeerStreamPool<S> {
    fn default() -> Self {
        Self::new()
    }
}

impl<S> PeerStreamPool<S> {
    /// Create a pool with the production defaults ([`POOL_IDLE_TTL`], [`MAX_POOLED_PEERS`]).
    pub(crate) fn new() -> Self {
        Self { entries: BTreeMap::new(), idle_ttl: POOL_IDLE_TTL, max_peers: MAX_POOLED_PEERS }
    }

    /// Create a pool with a custom idle TTL.
    pub(crate) fn with_idle_ttl(idle_ttl: Duration) -> Self {
        Self { entries: BTreeMap::new(), idle_ttl, max_peers: MAX_POOLED_PEERS }
    }

    /// Create a pool with custom idle TTL and capacity limits for unit tests.
    #[cfg(test)]
    pub(crate) fn with_limits(idle_ttl: Duration, max_peers: usize) -> Self {
        Self { entries: BTreeMap::new(), idle_ttl, max_peers }
    }

    /// The idle TTL enforced by this pool.
    pub(crate) fn idle_ttl(&self) -> Duration {
        self.idle_ttl
    }

    /// Number of streams currently held in the pool.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether the pool currently holds a non-expired stream for `peer`.
    pub(crate) fn contains_fresh(&self, peer: &SocketAddr) -> bool {
        let now = Instant::now();
        self.entries
            .get(peer)
            .is_some_and(|entry| now.saturating_duration_since(entry.last_used) < self.idle_ttl)
    }

    /// Check out the pooled stream for `peer`, if any.
    pub(crate) fn take(&mut self, peer: &SocketAddr) -> Option<PooledStream<S>> {
        self.entries.remove(peer)
    }

    /// Return a stream for `peer` to the pool.
    ///
    /// Returns any displaced stream (either a prior stream for the same `peer`,
    /// or the least-recently-used idle stream when at capacity) so the caller
    /// can close it cleanly.
    pub(crate) fn put(
        &mut self,
        peer: SocketAddr,
        entry: PooledStream<S>,
    ) -> Option<PooledStream<S>> {
        if self.max_peers == 0 {
            return Some(entry);
        }
        if let Some(prev) = self.entries.insert(peer, entry) {
            return Some(prev);
        }
        if self.entries.len() > self.max_peers {
            // Evict the oldest idle stream other than the entry we just inserted
            // (or the oldest overall if timestamps tie).
            let oldest = self
                .entries
                .iter()
                .filter(|(addr, _)| **addr != peer)
                .min_by_key(|(_, e)| e.last_used)
                .map(|(addr, _)| *addr);
            if let Some(victim) = oldest {
                return self.entries.remove(&victim);
            }
        }
        None
    }

    /// Remove and return the pooled stream for `peer`, if any.
    pub(crate) fn evict(&mut self, peer: &SocketAddr) -> Option<PooledStream<S>> {
        self.entries.remove(peer)
    }

    /// Retain only streams whose peer address is in `live`, returning all
    /// removed streams so the caller can close them cleanly.
    pub(crate) fn retain_live(&mut self, live: &BTreeSet<SocketAddr>) -> Vec<PooledStream<S>> {
        let dead: Vec<SocketAddr> =
            self.entries.keys().copied().filter(|peer| !live.contains(peer)).collect();
        dead.into_iter().filter_map(|peer| self.entries.remove(&peer)).collect()
    }

    /// Earliest instant at which a currently pooled stream will expire, or
    /// `None` when the pool is empty.
    pub(crate) fn next_expiry(&self) -> Option<Instant> {
        let ttl = self.idle_ttl;
        self.entries.values().filter_map(|entry| entry.last_used.checked_add(ttl)).min()
    }

    /// Remove and return every stream whose idle duration has reached or
    /// exceeded `idle_ttl`.
    pub(crate) fn take_expired(&mut self) -> Vec<PooledStream<S>> {
        let now = Instant::now();
        let ttl = self.idle_ttl;
        let expired: Vec<SocketAddr> = self
            .entries
            .iter()
            .filter(|(_, entry)| now.saturating_duration_since(entry.last_used) >= ttl)
            .map(|(peer, _)| *peer)
            .collect();
        expired.into_iter().filter_map(|peer| self.entries.remove(&peer)).collect()
    }

    /// Drain and return all pooled streams (e.g. on clean loop exit).
    pub(crate) fn drain_all(&mut self) -> Vec<PooledStream<S>> {
        std::mem::take(&mut self.entries).into_values().collect()
    }
}

/// Cleanly close a batch of evicted or expired pooled streams concurrently with
/// TLS `close_notify`, without spawning background tasks, bounded by a single
/// [`crate::transport::CLOSE_TIMEOUT`] so one unresponsive peer cannot starve
/// healthy peers of a clean shutdown.
pub(crate) async fn close_pooled_streams(streams: Vec<PooledPeerStream>) {
    close_streams_within(
        streams.into_iter().map(|entry| entry.stream).collect(),
        crate::transport::CLOSE_TIMEOUT,
    )
    .await;
}

async fn close_streams_within<S>(mut pending: Vec<S>, bound: Duration)
where
    S: tokio::io::AsyncWrite + Unpin,
{
    if pending.is_empty() {
        return;
    }
    if pending.len() == 1 {
        let mut stream = pending.into_iter().next().expect("len == 1");
        let _ = tokio::time::timeout(bound, tokio::io::AsyncWriteExt::shutdown(&mut stream)).await;
        return;
    }
    let close_all = std::future::poll_fn(|cx| {
        use std::pin::Pin;
        use std::task::Poll;

        pending.retain_mut(|stream| Pin::new(stream).poll_shutdown(cx).is_pending());
        if pending.is_empty() { Poll::Ready(()) } else { Poll::Pending }
    });
    let _ = tokio::time::timeout(bound, close_all).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addr(port: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], port))
    }

    fn entry(id: u8, last_used: Instant) -> PooledStream<u8> {
        PooledStream {
            stream: id,
            their_node: NodeId::from_bytes([id; 16]),
            their_epoch: Epoch::from_u64(1),
            last_used,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn pool_lru_eviction_and_replace_return_displaced_stream() {
        let mut pool = PeerStreamPool::with_limits(Duration::from_secs(60), 2);
        let t0 = Instant::now();

        assert!(pool.put(addr(1), entry(1, t0)).is_none());
        tokio::time::advance(Duration::from_secs(1)).await;
        let t1 = Instant::now();
        assert!(pool.put(addr(2), entry(2, t1)).is_none());
        assert_eq!(pool.len(), 2);

        // Replacing an existing peer returns its prior stream without evicting another peer.
        tokio::time::advance(Duration::from_secs(1)).await;
        let t2 = Instant::now();
        let replaced = pool.put(addr(1), entry(11, t2)).expect("prior stream for peer 1");
        assert_eq!(replaced.stream, 1);
        assert_eq!(pool.len(), 2);

        // Inserting peer 3 now evicts peer 2 (oldest idle at t1 < t2).
        tokio::time::advance(Duration::from_secs(1)).await;
        let t3 = Instant::now();
        let evicted = pool.put(addr(3), entry(3, t3)).expect("LRU victim");
        assert_eq!(evicted.stream, 2);
        assert_eq!(pool.len(), 2);
        assert_eq!(pool.take(&addr(1)).unwrap().stream, 11);
        assert_eq!(pool.take(&addr(3)).unwrap().stream, 3);
        assert_eq!(pool.len(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn pool_next_expiry_and_take_expired_follow_idle_ttl() {
        let ttl = Duration::from_secs(10);
        let mut pool = PeerStreamPool::with_idle_ttl(ttl);
        assert_eq!(pool.next_expiry(), None);

        let t0 = Instant::now();
        pool.put(addr(1), entry(1, t0));
        tokio::time::advance(Duration::from_secs(4)).await;
        let t1 = Instant::now();
        pool.put(addr(2), entry(2, t1));

        assert_eq!(pool.next_expiry(), Some(t0 + ttl));
        assert!(pool.contains_fresh(&addr(1)));
        assert!(pool.contains_fresh(&addr(2)));
        assert!(pool.take_expired().is_empty());

        // Advance to exact expiry of peer 1 (t0 + 10s = t1 + 6s).
        tokio::time::advance(Duration::from_secs(6)).await;
        assert!(!pool.contains_fresh(&addr(1)));
        assert!(pool.contains_fresh(&addr(2)));

        let expired = pool.take_expired();
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].stream, 1);
        assert_eq!(pool.next_expiry(), Some(t1 + ttl));

        // Advance past peer 2's expiry.
        tokio::time::advance(Duration::from_secs(4)).await;
        let expired = pool.take_expired();
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].stream, 2);
        assert_eq!(pool.next_expiry(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn pool_retain_live_and_evict_return_removed_streams() {
        let mut pool = PeerStreamPool::new();
        let now = Instant::now();
        pool.put(addr(1), entry(1, now));
        pool.put(addr(2), entry(2, now));
        pool.put(addr(3), entry(3, now));

        let live = BTreeSet::from([addr(1), addr(3)]);
        let removed = pool.retain_live(&live);
        assert_eq!(removed.len(), 1);
        assert_eq!(removed[0].stream, 2);
        assert_eq!(pool.len(), 2);

        let evicted = pool.evict(&addr(3)).expect("evicted peer 3");
        assert_eq!(evicted.stream, 3);
        assert_eq!(pool.len(), 1);
        assert!(pool.evict(&addr(3)).is_none());
    }

    #[tokio::test]
    async fn concurrent_close_does_not_let_a_stalled_peer_starve_healthy_peers() {
        use std::io;
        use std::pin::Pin;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::task::{Context, Poll};

        struct MockStream {
            stalled: bool,
            shut_down: Arc<AtomicBool>,
        }

        impl tokio::io::AsyncWrite for MockStream {
            fn poll_write(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                buf: &[u8],
            ) -> Poll<io::Result<usize>> {
                Poll::Ready(Ok(buf.len()))
            }

            fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }

            fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                if self.stalled {
                    Poll::Pending
                } else {
                    self.shut_down.store(true, Ordering::SeqCst);
                    Poll::Ready(Ok(()))
                }
            }
        }

        let stalled_done = Arc::new(AtomicBool::new(false));
        let healthy_a_done = Arc::new(AtomicBool::new(false));
        let healthy_b_done = Arc::new(AtomicBool::new(false));
        let streams = vec![
            MockStream { stalled: true, shut_down: Arc::clone(&stalled_done) },
            MockStream { stalled: false, shut_down: Arc::clone(&healthy_a_done) },
            MockStream { stalled: false, shut_down: Arc::clone(&healthy_b_done) },
        ];

        let started = std::time::Instant::now();
        close_streams_within(streams, Duration::from_millis(60)).await;
        let elapsed = started.elapsed();

        assert!(
            healthy_a_done.load(Ordering::SeqCst) && healthy_b_done.load(Ordering::SeqCst),
            "healthy streams must finish shutdown concurrently despite a stalled stream ahead of them"
        );
        assert!(!stalled_done.load(Ordering::SeqCst));
        assert!(
            elapsed < Duration::from_millis(300),
            "batch close must complete within one bound, took {elapsed:?}"
        );
    }
}
