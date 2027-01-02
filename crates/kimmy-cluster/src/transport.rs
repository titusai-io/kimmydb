//! Serving peers, and syncing with them.
//!
//! One TCP listener answers questions about what this node holds; one task
//! periodically asks the same questions of its peers. Both sides drive the
//! anti-entropy already in `kimmy-storage` — nothing here decides what wins,
//! which entries are missing, or how a merge resolves. That was built and
//! tested without a network on purpose, and this layer only moves bytes.
//!
//! ```text
//!   serve()                          sync_once()
//!     accept                            connect + handshake
//!     handshake                         AskVersions  ─────▶
//!            ◀───── AskVersions         ◀───── Vectors
//!     Vectors ─────▶                    behind(theirs)?
//!            ◀───── AskEntries          AskEntries  ─────▶
//!     Entries ─────▶                    ◀───── Entries
//!                                       apply_batch
//! ```
//!
//! A round is one-directional: it pulls. Both peers running it against each
//! other is what converges them, and that falls out of every node running the
//! same loop rather than needing a push half.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use kimmy_core::{CollectionId, Hlc, NodeId, VersionVector};
use kimmy_storage::{Engine, SnapshotPage, SnapshotProgress, SyncOutcome};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::Instant;
use tracing::{debug, error, info, warn};

use kimmy_core::oplog::OplogEntry;

use crate::behind_park::{KeptPage, LastTry, Through, Vouch};
use crate::catchup::PageEnd;
use crate::membership::Members;
use crate::protocol::{
    MAX_BATCH, MAX_FRAME, Message, ProtocolError, Standing, nonce, proof_is_valid, prove,
    read_frame, write_frame,
};
use crate::repair_ledger::{
    Confirmed, End, Judged, Key as LedgerKey, LedgerKind, MayPlan, RepairLedger, Transient, Verdict,
};

/// How much of a frame the entries themselves may occupy.
///
/// The rest is the `Entries` envelope and BSON's per-element overhead in an array,
/// both small; a mebibyte of slack is far more than either needs and costs one
/// entry's worth of throughput in the rare case this matters at all.
const ENTRY_BUDGET: usize = MAX_FRAME - (1024 * 1024);

/// Whether a batch fits in one frame, and how much of it does if not.
pub(crate) enum Fits {
    All,
    Only(usize),
}

/// A size `entry` does not exceed on the wire, found without serializing it.
fn at_most(entry: &OplogEntry) -> usize {
    let id = entry.doc_id.as_ref().map_or(0, kimmy_storage::codec::doc_id_encoded_len);
    let long = |bytes: &Option<Vec<u8>>| bytes.as_ref().map_or(0, Vec::len);
    1024 + 4 * id + long(&entry.body) + long(&entry.meta)
}

/// How many leading entries fit inside [`ENTRY_BUDGET`].
///
/// Sizes each entry once and takes a running total, rather than serializing the
/// whole batch to find out it is too big and then doing it again for a smaller one.
/// The common case is a single pass that says `All`.
///
/// A batch that fits by far is not serialized for this: what an entry has beside its body, its state and its `_id` is
/// a few hundred bytes. (Nor would one be that cannot be encoded: that takes a stamp past what BSON's integers hold, which
/// the bound on clocks lets into no log.)
pub(crate) fn how_many_fit(entries: &[OplogEntry]) -> Fits {
    if entries.iter().map(at_most).sum::<usize>() <= ENTRY_BUDGET {
        return Fits::All;
    }
    let mut total = 0usize;
    for (i, entry) in entries.iter().enumerate() {
        let size = match bson::serialize_to_vec(entry) {
            Ok(bytes) => bytes.len(),
            // Unencodable here means unencodable in the batch too, so stopping short
            // hands the caller the prefix that can be sent and lets the real error
            // surface where it is reported properly.
            Err(_) => return Fits::Only(i),
        };
        if total + size > ENTRY_BUDGET {
            return Fits::Only(i);
        }
        total += size;
    }
    Fits::All
}

/// Count an ask of `peer` whose first entry no frame holds, and name the entry's document at `ERROR` once per
/// [`crate::health::WARN_INTERVAL`] (ADR-311).
fn say_unsendable(engine: &Engine, entry: &OplogEntry, peer: NodeId) {
    static SAID: crate::said_once::SaidOnce = crate::said_once::SaidOnce::new();
    engine.note_unsendable();
    let stamp = entry.stamp;
    let subject = format!("{} {stamp:?}", engine.node_id());
    if !SAID.due(&subject, std::time::Instant::now(), crate::health::WARN_INTERVAL) {
        return;
    }
    let bytes = entry.body.as_ref().map_or(0, Vec::len) + entry.meta.as_ref().map_or(0, Vec::len);
    let (collection, id) = kimmy_storage::blocking(|| engine.name_of_entry(entry))
        .unwrap_or_else(|e| (format!("{} ({e})", entry.collection), "unknown".into()));
    error!(
        %collection, %id, ?stamp, bytes, %peer,
        "the oplog entry of the document with {id} of {collection} is too large to be sent to another member; one \
         that lacks it receives nothing that this member wrote after it, until retention has removed the entry. \
         Delete the document or drop its collection, and see \"An oplog entry is too large to be sent\" in the \
         operations guide"
    );
}

/// How long a peer has to complete the handshake.
///
/// Without it a connection that opens and then says nothing holds a task
/// forever, which is a denial of service that costs the other side nothing.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// How long one request may take.
pub(crate) const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// How much of a round's [`REQUEST_TIMEOUT`] a snapshot pull leaves unspent
/// before it stops asking for pages (ADR-152).
///
/// The timeout wraps the whole round and cancels it at whatever await point
/// it reaches, which for a snapshot was the middle of a frame: the page in
/// flight was lost, and the next round asked for page one again. A pull now
/// checks the round's deadline *between* pages and asks for no more once it
/// is this close. A page in flight when the deadline passes is still applied
/// — it is one transaction — and the cursor after it recorded before the
/// next frame; what the reserve buys is that the round ends on a page
/// boundary of its own choosing rather than wherever the timeout fell. Five
/// seconds is several pages' worth on a loaded member and a small fraction
/// of the round.
const SNAPSHOT_PAGE_RESERVE: Duration = Duration::from_secs(5);

/// How long dialling a peer may take, covering the TCP connect and the TLS
/// handshake that follows it.
///
/// Both were previously unbounded, and the cost of that was not paid by the
/// unreachable peer. A sync round walks its peers sequentially and awaits each
/// one, so a peer whose host drops packets rather than refusing them blocks the
/// round for the kernel's connect timeout — around two minutes at the usual six
/// SYN retries — and the round's own tick cannot fire while it is blocked. One
/// stopped node therefore slowed replication to every *healthy* node behind it
/// in the round, turning a six-second convergence into a four-minute one.
///
/// Short, because this bounds a dial to a peer on the same network rather than
/// a request against it: a peer that cannot complete both handshakes in this
/// long is one the round is better off recording as failed and backing off
/// from, which is exactly what [`crate::PeerHealth`] then does.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// How long the serving side waits for the first byte of the next request on a
/// connection before it ends it, and how long a frame that has begun may stall.
///
/// **Why a bound at all.** A dialler that dies without a FIN or an RST (a power
/// loss, a cut cable) leaves the server reading a socket that will never speak, and
/// the server writes nothing meanwhile, so TCP never notices either. Each such
/// connection held a task, a file descriptor and a TLS session for the life of the
/// process. Keepalive ([`KEEPALIVE_IDLE`]) detects the dead peer; this ends a peer
/// that is alive at TCP and silent at ours.
///
/// **Why 300 s.** The longest legitimate gap between two requests on one connection
/// is a dialler working between them, and the work that takes time is local storage:
/// it applies what a request returned (a batch of at most 1,024 entries or a
/// snapshot page of at most 63 MiB, one transaction) and *waits as long as it takes*
/// for the single writer first, since background work sets no wait budget
/// ([`kimmy_storage::with_write_wait_budget`]). **That wait has no queue bound**: the
/// writer's lock is not first come first served, and what can hold it ahead of a pull
/// (client writes, TTL, retention, the embedding worker, pushes and replays from
/// every other peer, purge chunks) has no count. So the margin rests on measured
/// holds and on the wedge bound, not on an arithmetic of queue places. Measured
/// (ADR-220): no hold over 30 s in either round of its measurement, the worst one
/// that is not a drop the embedding worker's at 8.04 s; ADR-177's own observation was
/// a drop apply of 60 to 71 s. Past [`crate::yielding::WRITER_WEDGE`] (60 s) a hold is
/// a wedge, and the member says so, except an index build or drop, which has no
/// bound. 300 s is five times the wedge bound and some 37 times the worst measured
/// hold, asserted below to stay at least three times the wedge bound if that moves.
///
/// **What happens past it.** A dialler whose apply (an index build inside a
/// replicated `createIndex`, or a wait behind a local one) outlasts it finds the
/// connection ended. It does not send on it: before the one request that can follow
/// an apply, the round looks at how long it has been since it last heard from the
/// peer, and past [`STREAM_REUSE_WITHIN`] it ends the round without that check (it
/// runs on the next round). The serving side counts the end as `idle`, at INFO.
pub(crate) const SERVE_IDLE_TIMEOUT: Duration = Duration::from_secs(300);

const _: () = assert!(
    SERVE_IDLE_TIMEOUT.as_secs() >= 3 * crate::yielding::WRITER_WEDGE.as_secs(),
    "the serve idle bound is derived from the writer wedge bound"
);

/// How long after the last frame it heard a round still trusts its connection with
/// another request: the serving side's idle bound less a margin for the apply's
/// last moments and the clocks of the two ends.
pub(crate) const STREAM_REUSE_WITHIN: Duration = Duration::from_secs(270);

const _: () = assert!(STREAM_REUSE_WITHIN.as_secs() < SERVE_IDLE_TIMEOUT.as_secs());

/// The payload of the error [`WriteProgress`] raises, so that only this bound's own
/// timeout is a serving-side `timeout`; the kernel's `ETIMEDOUT` (a keepalive that
/// found the peer gone) carries the same kind and stays `io`.
#[derive(Debug)]
struct WriteStalled(Duration);

impl std::fmt::Display for WriteStalled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the peer made no progress reading for {:?}", self.0)
    }
}

impl std::error::Error for WriteStalled {}

/// Whether `e` is [`WriteProgress`]'s own timeout.
fn is_write_stall(e: &io::Error) -> bool {
    e.get_ref().is_some_and(|inner| inner.is::<WriteStalled>())
}

/// A stream whose writes must make progress: a write (or flush) that is `Pending`
/// for `stall` without letting any bytes through ends with `TimedOut`. A peer that
/// is alive at TCP and has stopped reading answers every zero-window probe, so
/// neither keepalive nor retransmission ever ends the connection, and the serving
/// side's task would wait on its answer for ever. Each chunk the kernel takes
/// restarts the clock, so a slow reader is not a stalled one.
///
/// **What a "chunk" is for a TLS stream.** `poll_write` takes plaintext into the TLS
/// session's buffer and reports progress as it does; but `poll_flush` reports none
/// until everything buffered has gone: the final flush of an answer (up to the
/// session's buffer limit, 64 KiB) must complete within the stall bound. A reader
/// slower than about 2 KiB/s is therefore cut at the end of an answer, though it
/// was reading all along.
struct WriteProgress<S> {
    inner: S,
    stall: Duration,
    waiting: Option<std::pin::Pin<Box<tokio::time::Sleep>>>,
}

impl<S> WriteProgress<S> {
    fn new(inner: S, stall: Duration) -> Self {
        Self { inner, stall, waiting: None }
    }

    /// Judge a write-side poll: progress clears the clock, and a pending one is
    /// allowed `stall` from the first time it was pending.
    fn judged<T>(
        &mut self,
        polled: std::task::Poll<io::Result<T>>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<T>> {
        use std::future::Future;
        use std::task::Poll;
        match polled {
            Poll::Ready(result) => {
                self.waiting = None;
                Poll::Ready(result)
            }
            Poll::Pending => {
                let stall = self.stall;
                let timer = self.waiting.get_or_insert_with(|| Box::pin(tokio::time::sleep(stall)));
                if timer.as_mut().poll(cx).is_ready() {
                    self.waiting = None;
                    Poll::Ready(Err(io::Error::new(io::ErrorKind::TimedOut, WriteStalled(stall))))
                } else {
                    Poll::Pending
                }
            }
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for WriteProgress<S> {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for WriteProgress<S> {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        let polled = std::pin::Pin::new(&mut self.inner).poll_write(cx, buf);
        self.judged(polled, cx)
    }
    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        let polled = std::pin::Pin::new(&mut self.inner).poll_flush(cx);
        self.judged(polled, cx)
    }
    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        let polled = std::pin::Pin::new(&mut self.inner).poll_shutdown(cx);
        self.judged(polled, cx)
    }
}

/// How long a frame that has begun may go without its next bytes: a request's body
/// is written at once by a live peer, so this is a peer that stopped mid-frame.
const SERVE_FRAME_STALL: Duration = REQUEST_TIMEOUT;

/// TCP keepalive on every cluster connection, dialled and accepted: the first probe
/// after 30 s idle, then every 10 s, three unanswered probes ending the connection,
/// so a peer that vanished is found in about 60 s. The kernel answers the probes of
/// a live peer, so a connection a dialler holds idle for a long tick is unaffected.
const KEEPALIVE_IDLE: Duration = Duration::from_secs(30);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
const KEEPALIVE_PROBES: u32 = 3;

/// Turn keepalive on for `stream`. Best effort: a socket that refuses it still
/// serves, and the idle bound still ends a dead peer.
fn set_keepalive(stream: &TcpStream) {
    let _ = stream.set_nodelay(true);
    let keepalive = socket2::TcpKeepalive::new()
        .with_time(KEEPALIVE_IDLE)
        .with_interval(KEEPALIVE_INTERVAL)
        .with_retries(KEEPALIVE_PROBES);
    if let Err(e) = socket2::SockRef::from(stream).set_tcp_keepalive(&keepalive) {
        // Said once per process: it is the same failure for every connection, and an
        // operator should learn that keepalive is off, not read it per connection.
        static SAID: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
        if !SAID.swap(true, std::sync::atomic::Ordering::Relaxed) {
            warn!(
                error = %e,
                "could not set TCP keepalive on a cluster connection; a peer that vanishes \
                 without closing is found by the idle bound alone"
            );
        }
    }
}

/// How long a round waits for the answer to its **first** request, `AskVersions`.
///
/// The rest of a round has [`REQUEST_TIMEOUT`] (30 s), because its answers can be
/// large and walk the oplog, except the two replies [`REPLY_SILENCE_TIMEOUT`] bounds
/// by silence. This one cannot be slow: the serving side answers it with two
/// small read transactions over the version tables (one row per origin) and its
/// own block from memory, behind neither the writer nor a walk. A peer that took
/// the connection and the handshake and then does not answer it within the
/// handshake's own 10 s is frozen, gone or wedged, and waiting 30 s for it only
/// holds the rest of the tick (the rounds are one after another) behind it.
const FIRST_REPLY_TIMEOUT: Duration = HANDSHAKE_TIMEOUT;

const _: () = assert!(FIRST_REPLY_TIMEOUT.as_secs() < REQUEST_TIMEOUT.as_secs());

/// [`FIRST_REPLY_TIMEOUT`], or a test's shorter one.
fn first_reply_timeout() -> Duration {
    #[cfg(test)]
    if let Some(shorter) = test_hooks::FIRST_REPLY.with(|t| t.get()) {
        return shorter;
    }
    FIRST_REPLY_TIMEOUT
}

/// How long a round waits, in **silence**, for the reply to a request whose serving
/// side is bounded: the first byte of the answer, and then each read of a frame
/// that has begun. It is not a bound on the frame: a large window that keeps
/// arriving is not cut short by this bound (the round's own 30 s still applies).
///
/// Two requests have it, after [`FIRST_REPLY_TIMEOUT`]'s `AskVersions`:
/// - **A pull that can take a partial window** (ADR-194), `AskEntries` with `held`
///   and `partial`. The serving walk ends at its 2 s or 65,536-row budget, so the
///   answer does not wait on a long walk, and no pull of round 0580's 3,425 had a
///   serve phase over 2.5 s. The own-origin replay also sends `held`, but asks for
///   no partial window and walks without a budget: it keeps [`REQUEST_TIMEOUT`].
/// - **The divergence check**, `AskDivergence`. It is answered from metadata and
///   kept counts: the collections' incarnations, the named collection's kept count
///   (ADR-174), the cut digest under `ScanBudget::default()` (200 ms and 8 MiB,
///   one probe at a time, a second is answered busy and not waited for) and the
///   definition digest (one read transaction over metadata). Only the digest scan
///   has a wall budget: the rest are per-collection loops, so the reply's cost
///   grows with the number of collections (about 0.4 s at 2,000, measured in
///   review), and the risk that remains is cold metadata on slow storage or a
///   starved runtime. A lab with frozen peers (2026-10-28) found it the request
///   every 30 s round timeout was waiting on.
///
/// A peer that answered the first request and then says nothing is frozen, gone or
/// wedged, and waiting [`REQUEST_TIMEOUT`] (30 s) for it holds the rest of the tick
/// behind it. A snapshot's pages are not a pull, and every request not named here
/// keeps [`REQUEST_TIMEOUT`].
const REPLY_SILENCE_TIMEOUT: Duration = HANDSHAKE_TIMEOUT;

const _: () = assert!(REPLY_SILENCE_TIMEOUT.as_millis() < REQUEST_TIMEOUT.as_millis());

// A served window's walk ends at its time budget, and that, twice over (the walk and
// the wire and the requester's own scheduling), must fit inside the silence bound.
const _: () = assert!(
    kimmy_storage::ExamineBudget::SERVE_TIME.as_secs() * 2 < REPLY_SILENCE_TIMEOUT.as_secs()
);

/// One frame, with [`REPLY_SILENCE_TIMEOUT`] of silence: a wait that runs out
/// fails the round as `what` timed out.
async fn read_reply_within_silence<S>(
    stream: &mut S,
    what: &'static str,
) -> Result<Message, ProtocolError>
where
    S: AsyncRead + Unpin,
{
    let silence = REPLY_SILENCE_TIMEOUT;
    let waits = crate::protocol::FrameWaits { idle: silence, stall: silence };
    match crate::protocol::read_frame_within(stream, waits).await {
        Err(ProtocolError::Idle | ProtocolError::TimedOut(_)) => {
            Err(ProtocolError::TimedOut(what.into()))
        }
        other => other,
    }
}

/// The reply to a pull that can take a partial window (`partial`, ADR-194), bounded by
/// silence as `the reply to a pull`; any other window request (a replay) keeps the
/// round's own limit.
async fn read_pull_reply<S>(stream: &mut S, partial: bool) -> Result<Message, ProtocolError>
where
    S: AsyncRead + Unpin,
{
    if !partial {
        return read_frame(stream).await;
    }
    read_reply_within_silence(stream, "the reply to a pull").await
}

/// The reply to the divergence check, bounded by silence as `the reply to the
/// divergence check`.
async fn read_divergence_reply<S>(stream: &mut S) -> Result<Message, ProtocolError>
where
    S: AsyncRead + Unpin,
{
    read_reply_within_silence(stream, "the reply to the divergence check").await
}

/// Called on the serving side with what a pushed batch became (ADR-140), so
/// the receiver's own counters see a refusal that arrived by push exactly as
/// one that arrived by pull.
pub type PushHook = Arc<dyn Fn(&SyncOutcome) + Send + Sync>;

/// Called on the serving side once per peer connection that ended in an
/// error on this side, with why, for `kimmy_sync_serve_failures_total`; and once
/// for a frame read leniently whose bad field was dropped (`malformed`).
pub type ServeFailHook = Arc<dyn Fn(ServeFailure) + Send + Sync>;

/// Called once per accept error that is the listener's own, with which
/// listener it was, for `kimmy_accept_errors_total`.
pub type AcceptErrorHook = Arc<dyn Fn(AcceptListener) + Send + Sync>;

/// Which of the node's listeners an accept error came from: a fixed set, so
/// the series is always all of them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AcceptListener {
    /// The replication listener, [`serve_with`].
    Cluster,
    /// The HTTP listener, which lives in the daemon.
    Http,
}

impl AcceptListener {
    pub const COUNT: usize = 2;
    pub const ALL: [Self; Self::COUNT] = [Self::Cluster, Self::Http];

    pub const fn slot(self) -> usize {
        self as usize
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::Cluster => "cluster",
            Self::Http => "http",
        }
    }
}

/// Whether an accept that failed with `error` is the listener's failure, one
/// that refuses every client until it clears (out of descriptors, of buffers,
/// of memory), rather than one client's connection that failed first.
///
/// The second kind is a connection the kernel had already queued: it was
/// aborted, reset or refused, or on Linux `accept(2)` reports the network
/// error the new socket is carrying (see [`pending_connection_error`]). Each
/// belongs to that one client, and the next `accept` is not affected. Anything
/// else, an unknown errno included, is treated as the listener's own, which
/// costs a short wait and errs toward not spinning.
pub fn accept_error_is_the_listeners(error: &io::Error) -> bool {
    use io::ErrorKind::{ConnectionAborted, ConnectionRefused, ConnectionReset};
    !matches!(error.kind(), ConnectionAborted | ConnectionReset | ConnectionRefused)
        && !pending_connection_error(error)
}

/// The errors Linux's `accept(2)` may return for the connection it is
/// accepting rather than for the listener: the "pending" network errors of the
/// man page.
///
/// **`EPERM` is not one of them**, though a firewall rule can return it for
/// one connection: a security module or a seccomp policy that denies `accept`
/// itself answers `EPERM` before the connection is dequeued, so it stays
/// queued and every retry fails the same way. Treated as one client's error
/// it would bring back the loop that spins on a core.
#[cfg(target_os = "linux")]
fn pending_connection_error(error: &io::Error) -> bool {
    matches!(
        error.raw_os_error(),
        Some(
            libc::ENETDOWN
                | libc::EPROTO
                | libc::ENOPROTOOPT
                | libc::EHOSTDOWN
                | libc::ENONET
                | libc::EHOSTUNREACH
                | libc::EOPNOTSUPP
                | libc::ENETUNREACH
        )
    )
}

#[cfg(not(target_os = "linux"))]
fn pending_connection_error(_: &io::Error) -> bool {
    false
}

/// The first wait after a listener-level accept error.
const ACCEPT_BACKOFF_MIN: Duration = Duration::from_millis(50);

/// The longest wait between attempts, so a listener that has been failing
/// for a while notices descriptors coming back within a second.
const ACCEPT_BACKOFF_MAX: Duration = Duration::from_secs(1);

/// The least time between two `WARN`s about accept errors. Every error is
/// counted; only the log is thinned, because a node out of descriptors fails
/// about once per back-off for as long as it stays out.
const ACCEPT_WARN_EVERY: Duration = Duration::from_secs(10);

/// What the accept loop has seen of consecutive listener-level errors: how
/// long to wait after the next one, and when it last said so.
///
/// A failed `accept` on `EMFILE` leaves the connection in the kernel's queue,
/// so the listener stays readable and the next `accept` fails at once: with
/// no wait the loop spins on a core, and the spin delays the work that would
/// release the descriptors.
struct AcceptBackoff {
    next: Duration,
    errors: u64,
    last_warned: Option<Instant>,
    /// A `WARN` has been printed and its recovery not yet said.
    warned_since_recovery: bool,
}

impl AcceptBackoff {
    fn new() -> Self {
        Self {
            next: ACCEPT_BACKOFF_MIN,
            errors: 0,
            last_warned: None,
            warned_since_recovery: false,
        }
    }

    /// The wait to take after this error, doubling up to the cap.
    fn failed(&mut self) -> Duration {
        let wait = self.next;
        self.next = (self.next * 2).min(ACCEPT_BACKOFF_MAX);
        self.errors += 1;
        wait
    }

    /// Whether this error is due a `WARN`, given the time it happened.
    fn should_warn(&mut self, now: Instant) -> bool {
        let due = self.last_warned.is_none_or(|at| now.duration_since(at) >= ACCEPT_WARN_EVERY);
        if due {
            self.last_warned = Some(now);
            self.warned_since_recovery = true;
        }
        due
    }

    /// Whether a recovery is due its line: one is, once, after a `WARN`. That
    /// is bounded by the `WARN`'s own timer, so a listener that flaps at its
    /// limit says "accepting again" as often as it says it cannot, and a short
    /// episode that did warn is not left without its ending.
    fn recovery_is_due(&mut self) -> bool {
        std::mem::take(&mut self.warned_since_recovery)
    }

    /// An accept succeeded: the errors so far, and the wait starts over.
    ///
    /// `last_warned` is kept: a node at its descriptor limit alternates one
    /// accepted connection with a run of errors, and forgetting the last line
    /// here would log again for every one of them.
    fn recovered(&mut self) -> u64 {
        let errors = std::mem::take(&mut self.errors);
        self.next = ACCEPT_BACKOFF_MIN;
        errors
    }
}

/// Accept until one connection arrives, waiting out the listener's own
/// errors with a bounded, doubling back-off and counting each.
///
/// An error that is one client's connection going away before it was
/// accepted is neither waited on nor counted (see
/// [`accept_error_is_the_listeners`]); it is the next connection's turn.
/// `accept` is a closure so a test can put errors in front of a real
/// listener.
async fn accept_with_backoff<T, F, Fut>(
    mut accept: F,
    backoff: &mut AcceptBackoff,
    on_error: Option<&AcceptErrorHook>,
) -> T
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = io::Result<T>>,
{
    loop {
        let error = match accept().await {
            Ok(accepted) => {
                let errors = backoff.recovered();
                if errors > 0 && backoff.recovery_is_due() {
                    info!(errors, "cluster listener is accepting again");
                }
                return accepted;
            }
            Err(error) => error,
        };
        if !accept_error_is_the_listeners(&error) {
            debug!(%error, "a peer connection failed before it was accepted");
            continue;
        }
        if let Some(hook) = on_error {
            hook(AcceptListener::Cluster);
        }
        let wait = backoff.failed();
        if backoff.should_warn(Instant::now()) {
            warn!(
                %error,
                errno = error.raw_os_error(),
                errors = backoff.errors,
                retry_in_ms = wait.as_millis() as u64,
                "cluster listener failed to accept; peers cannot connect until this clears, \
                 and the listener keeps trying"
            );
        }
        tokio::time::sleep(wait).await;
    }
}

/// Why this node failed to serve a peer's replication connection: a fixed
/// set, so the series is always all of them.
///
/// A peer that disconnects cleanly between requests is not a failure, and is
/// not here. Neither is a TLS handshake that never completes: anything that
/// can open a TCP socket to the port can fail one, so counting them would
/// count port scans, and the handshake is not yet a peer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ServeFailure {
    /// Reading or writing the connection failed: a peer that went away
    /// mid-exchange, the `Broken pipe` and `Connection reset` of a pusher that
    /// gave up waiting (ProtocolError::Io).
    Io,
    /// A bounded wait ran out in the middle of an exchange: the handshake, a frame
    /// that began and stopped arriving, or an answer the peer stopped reading
    /// (ProtocolError::TimedOut, or a write that made no progress).
    Timeout,
    /// A frame this node could not read or would not accept
    /// (ProtocolError::Malformed, TooLarge).
    Malformed,
    /// This node's own storage failed answering the peer: a read to serve it,
    /// or a write applying a window it pushed. A pushed entry that does not
    /// decode is `Malformed` (ProtocolError::Local).
    Local,
    /// The peer failed the shared-secret proof, or hung up on reading this
    /// node's, which is how a member with a different secret ends it
    /// (ProtocolError::Unauthenticated).
    Unauthenticated,
    /// The peer reported a fault of its own (ProtocolError::Fault).
    Fault,
    /// The TLS session gave no channel binding, so the peer was refused
    /// before the handshake.
    Binding,
    /// This node refused the peer at the handshake: it runs another release
    /// (ProtocolError::Release).
    Release,
    /// The connection sent no request for the idle bound ([`SERVE_IDLE_TIMEOUT`]):
    /// a dialler that died without closing it, or one working locally for longer
    /// (ProtocolError::Idle). Its own label and logged at INFO, since the second
    /// is expected during an index build and an alert on `timeout` must not fire
    /// for it.
    Idle,
}

impl ServeFailure {
    pub const COUNT: usize = 9;
    pub const ALL: [Self; Self::COUNT] = [
        Self::Io,
        Self::Timeout,
        Self::Malformed,
        Self::Local,
        Self::Unauthenticated,
        Self::Fault,
        Self::Binding,
        Self::Release,
        Self::Idle,
    ];

    pub const fn slot(self) -> usize {
        self as usize
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::Io => "io",
            Self::Timeout => "timeout",
            Self::Malformed => "malformed",
            Self::Local => "local",
            Self::Unauthenticated => "unauthenticated",
            Self::Fault => "fault",
            Self::Binding => "binding",
            Self::Release => "release",
            Self::Idle => "idle",
        }
    }

    /// What a serve that ended in `error` counts as, or `None` for the one
    /// ending that is not a failure: the peer closed the connection between
    /// requests. Exhaustive, so a new `ProtocolError` has to be placed.
    pub fn of(error: &ProtocolError) -> Option<Self> {
        match error {
            ProtocolError::Closed => None,
            // A write that made no progress for the stall bound is a peer that is
            // alive and stopped reading: a wait that ran out, not a broken pipe. The
            // kernel's own `ETIMEDOUT` (keepalive found the peer gone) is `Io`.
            ProtocolError::Io(e) if is_write_stall(e) => Some(Self::Timeout),
            ProtocolError::Io(_) => Some(Self::Io),
            ProtocolError::TimedOut(_) => Some(Self::Timeout),
            ProtocolError::Idle => Some(Self::Idle),
            ProtocolError::Malformed(_) | ProtocolError::TooLarge { .. } => Some(Self::Malformed),
            ProtocolError::Local(_) => Some(Self::Local),
            // Handled before this is asked: a node shutting down refuses
            // pushes, which is not a failure to count.
            ProtocolError::Stopping(_) => None,
            // An entry that is not due yet is nobody's failure: it applies on a later tick.
            ProtocolError::ClockStop(_) => None,
            // This node dialled itself; the dialler ends it, and it is not a
            // failure of a peer.
            ProtocolError::SelfContact => None,
            // A probe was answered, and ends there.
            ProtocolError::Probed => None,
            // One end's guard has not passed: the contact ends, and nobody failed.
            ProtocolError::Undecided => None,
            // A superseded host: the contact ends, and nobody failed.
            ProtocolError::Superseded => None,
            ProtocolError::Unauthenticated => Some(Self::Unauthenticated),
            ProtocolError::Fault(_) => Some(Self::Fault),
            ProtocolError::Release(_) => Some(Self::Release),
        }
    }
}

/// What a served walk may examine (ADR-194): the budget a window asked for
/// in part ends at, and the cap on one asked for whole.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ServeBudgets {
    pub(crate) partial: kimmy_storage::ExamineBudget,
    /// [`REQUEST_TIMEOUT`]: the requester of a whole window has stopped
    /// waiting by then, and cannot take one in part.
    pub(crate) whole: Duration,
    /// How long to wait for the next request, and for the rest of one begun
    /// ([`SERVE_IDLE_TIMEOUT`], [`SERVE_FRAME_STALL`]).
    pub(crate) waits: crate::protocol::FrameWaits,
}

impl ServeBudgets {
    /// What a node serves its peers with, read when a connection is served.
    pub(crate) fn serving() -> Self {
        Self {
            partial: kimmy_storage::ExamineBudget::serve(),
            whole: REQUEST_TIMEOUT,
            waits: crate::protocol::FrameWaits {
                idle: SERVE_IDLE_TIMEOUT,
                stall: SERVE_FRAME_STALL,
            },
        }
    }
}

/// Serve peer requests until the listener fails, building the TLS here.
///
/// For callers with no startup to fail — the tests, and the in-crate helpers.
/// The daemon uses [`serve_with`] and builds the TLS before it commits to
/// serving, so a failure there is a startup error rather than a task that
/// returns (ADR-184).
pub async fn serve(engine: Arc<Engine>, listener: TcpListener, secret: String) {
    let tls =
        Arc::new(crate::tls::ClusterTls::new().expect("cluster TLS for a locally served listener"));
    serve_with(engine, listener, secret, None, None, None, tls, None).await
}

/// [`serve`], reporting each pushed batch's outcome to `on_pushed`.
/// Serve replication, over TLS the caller has already built.
///
/// The TLS comes in rather than being built here, because building it can fail
/// and a failure is fatal: falling back to plaintext would mean an operator who
/// configured a cluster expecting encrypted replication silently got none
/// (ADR-040 says the encryption is always on, with no switch). This used to
/// build it and `return` on failure, which made "fatal" fatal to *this task*
/// only — the node went on serving while no peer could pull from it, and
/// nothing watched the task. Built before the node commits to serving, it is a
/// startup failure instead (ADR-184).
///
/// Generated once per process, not per connection: the certificate proves
/// nothing on its own (see [`crate::tls`]), so reusing it costs nothing, and
/// generating a keypair per peer would be a denial-of-service lever anyone who
/// can open a socket could pull.
/// The `KIMMY_TEST_REFUSE_SYNC` test switch (ADR-213): while set, the replication
/// listener accepts each connection and drops it unanswered, and this member dials no
/// peer (it never completes a contact in either direction). Armed by the daemon
/// only once the node serves. Process-wide, as the switch is.
static TEST_REFUSE_SYNC: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Make the replication listener drop every connection unanswered.
pub fn set_test_refuse_sync(on: bool) {
    TEST_REFUSE_SYNC.store(on, std::sync::atomic::Ordering::SeqCst);
}

/// One peer `KIMMY_TEST_REFUSE_DIAL` makes this member dial nobody at: by its
/// cluster address, or by its node id (known only once the handshake has proved
/// it, so that dial is refused after it).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DialRefusal {
    Address(SocketAddr),
    Node(kimmy_core::NodeId),
}

static TEST_REFUSE_DIAL: std::sync::RwLock<Vec<DialRefusal>> = std::sync::RwLock::new(Vec::new());

/// Make this member dial none of `peers` (a test switch: ADR-212's addendum).
/// Their dials to this member, and everything else, go on: a one-way partition.
pub fn set_test_refuse_dial(peers: Vec<DialRefusal>) {
    if let Ok(mut refused) = TEST_REFUSE_DIAL.write() {
        *refused = peers;
    }
}

fn dial_refused(check: impl Fn(&DialRefusal) -> bool) -> bool {
    TEST_REFUSE_DIAL.read().is_ok_and(|refused| refused.iter().any(check))
}

/// Whether the process-wide `KIMMY_TEST_REFUSE_SYNC` switch is currently armed.
pub(crate) fn sync_refused() -> bool {
    TEST_REFUSE_SYNC.load(std::sync::atomic::Ordering::SeqCst)
}

/// Whether `KIMMY_TEST_REFUSE_DIAL` currently refuses either the peer's address
/// or its authenticated node id.
pub(crate) fn peer_dial_refused(peer: SocketAddr, node: kimmy_core::NodeId) -> bool {
    dial_refused(|r| *r == DialRefusal::Address(peer) || *r == DialRefusal::Node(node))
}

/// Whether `epoch`, proved by `node` when a stream was opened, is still at
/// least as new as the newest epoch this member knows for `node` (ADR-274 D13).
///
/// Returns `false` if this member has learned of a newer epoch for `node` (or
/// cannot read its epoch table), causing outbound callers to close the pooled
/// stream and redial through `dial_claimed` / `open_handshake_claimed` so a
/// superseded peer receives `Message::Superseded` and a replacement on the same
/// address is authenticated freshly.
pub(crate) fn peer_epoch_current(
    engine: &Engine,
    node: kimmy_core::NodeId,
    epoch: kimmy_core::Epoch,
) -> bool {
    #[cfg(test)]
    if test_hooks::should_fail_dial_newest_epoch(node) {
        return false;
    }
    match kimmy_storage::blocking(|| engine.newest_epoch(node)) {
        Ok(newest) => crate::containment::runs_round(newest, epoch),
        Err(_) => false,
    }
}

/// Say, at `WARN` and no more than once a minute per requesting member, that a window was
/// refused because this node holds the history only as a snapshot's state (ADR-224).
///
/// The peer is told `BeyondHorizon`, which for retention reads as "storage
/// retention should be the same on every member". That is not the reason here, and
/// only this side knows which it is.
pub(crate) fn say_state_held_refusal(engine: &Engine, peer: NodeId) {
    static LAST: std::sync::Mutex<Vec<(NodeId, Instant)>> = std::sync::Mutex::new(Vec::new());
    let now = Instant::now();
    let due = {
        let mut last = LAST.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        last.retain(|(_, at)| now.duration_since(*at) < Duration::from_secs(60));
        match last.iter().any(|(node, _)| *node == peer) {
            true => false,
            false => {
                last.push((peer, now));
                true
            }
        }
    };
    if due {
        let held = engine.state_held().map(|held| format!("{held:?}")).unwrap_or_default();
        warn!(
            %peer,
            state_held = %held,
            "refused a peer a window across history this member holds only as the state a \
             snapshot gave it (not retention); the peer is told BeyondHorizon and will ask \
             another member or take a snapshot"
        );
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn serve_with(
    engine: Arc<Engine>,
    listener: TcpListener,
    secret: String,
    on_pushed: Option<PushHook>,
    on_failed: Option<ServeFailHook>,
    on_accept_error: Option<AcceptErrorHook>,
    tls: Arc<crate::tls::ClusterTls>,
    members: Option<Members>,
) {
    serve_with_wake(
        engine,
        listener,
        secret,
        on_pushed,
        on_failed,
        on_accept_error,
        tls,
        members,
        None,
    )
    .await;
}

/// [`serve_with`], wired with an optional [`crate::push_notify::PullWake`] so
/// inbound authenticated [`Message::Notify`] hints wake this member's pull loop
/// when they advance past its witnessed watermark.
#[allow(clippy::too_many_arguments)]
pub async fn serve_with_wake(
    engine: Arc<Engine>,
    listener: TcpListener,
    secret: String,
    on_pushed: Option<PushHook>,
    on_failed: Option<ServeFailHook>,
    on_accept_error: Option<AcceptErrorHook>,
    tls: Arc<crate::tls::ClusterTls>,
    members: Option<Members>,
    pull_wake: Option<crate::push_notify::PullWake>,
) {
    let local = listener.local_addr().ok();
    info!(bind = ?local, "serving cluster replication over TLS");

    let mut backoff = AcceptBackoff::new();
    let mut conns: tokio::task::JoinSet<()> = tokio::task::JoinSet::new();
    loop {
        while let Some(done) = conns.try_join_next() {
            if let Err(e) = done
                && e.is_panic()
            {
                warn!(error = %e, "a cluster connection task panicked");
            }
        }
        let (stream, peer) = tokio::select! {
            accepted = accept_with_backoff(|| listener.accept(), &mut backoff, on_accept_error.as_ref()) => accepted,
            Some(done) = conns.join_next(), if !conns.is_empty() => {
                if let Err(e) = done
                    && e.is_panic()
                {
                    warn!(error = %e, "a cluster connection task panicked");
                }
                continue;
            }
        };

        // `KIMMY_TEST_REFUSE_SYNC`: accepted and dropped, no handshake and no answer.
        // SWIM runs on its own socket and the client HTTP listener is another
        // listener altogether, so neither is touched.
        if TEST_REFUSE_SYNC.load(std::sync::atomic::Ordering::SeqCst) {
            drop(stream);
            continue;
        }

        set_keepalive(&stream);
        let engine = Arc::clone(&engine);
        let secret = secret.clone();
        let on_pushed = on_pushed.clone();
        let on_failed = on_failed.clone();
        let members = members.clone();
        let pull_wake = pull_wake.clone();
        let acceptor = tls.acceptor();
        // One task per peer: a slow or hostile peer must not stall the others,
        // and a panic in one connection must not take the listener down. The
        // TLS handshake happens inside the task for the same reason — it is
        // the first thing an attacker can make slow. Tracked in `conns` so
        // dropping `serve_with_wake` on shutdown immediately aborts all idle
        // and active inbound peer connections.
        // UNSUPERVISED: one task per inbound connection, owned by this listener's
        // JoinSet and aborted when serve_with_wake drops; a panic in one connection
        // must not stop the node.
        conns.spawn(async move {
            // Bounded by the handshake's own bound: the dialler gives its side 5 s
            // ([`CONNECT_TIMEOUT`]), so a connection that has not completed TLS in
            // twice that is not a peer working, and it held a task and a descriptor
            // for nothing. Not counted, as a failed TLS handshake is not: anything
            // that can reach the port can cause one.
            let tls_stream =
                match tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await {
                    Ok(Ok(s)) => s,
                    Ok(Err(e)) => {
                        debug!(%peer, error = %e, "TLS handshake failed");
                        return;
                    }
                    Err(_) => {
                        debug!(%peer, "TLS handshake did not complete in time");
                        return;
                    }
                };
            let binding = {
                let (_, conn) = tls_stream.get_ref();
                match crate::tls::binding(conn) {
                    Ok(b) => b,
                    Err(e) => {
                        warn!(%peer, error = %e, "no channel binding; refusing the peer");
                        if let Some(hook) = &on_failed {
                            hook(ServeFailure::Binding);
                        }
                        return;
                    }
                }
            };
            serve_connection_with_wake(
                &engine,
                tls_stream,
                &secret,
                &binding,
                on_pushed.as_ref(),
                on_failed.as_ref(),
                peer,
                ServeBudgets::serving(),
                members.as_ref(),
                pull_wake.as_ref(),
            )
            .await;
        });
    }
}

/// A storage error as the protocol names it: this node's own stop is
/// [`ProtocolError::Stopping`], which is neither the peer's failure nor the
/// round's; a failure of this node's own storage is [`ProtocolError::Local`]
/// whatever the caller offers; and anything else is what `otherwise` makes of
/// its text.
pub(crate) fn from_storage(
    e: kimmy_storage::StorageError,
    otherwise: impl FnOnce(String) -> ProtocolError,
) -> ProtocolError {
    match e {
        kimmy_storage::StorageError::Stopping(reason) => {
            ProtocolError::Stopping(reason.to_string())
        }
        // Not a fault of the peer's frame or of this node's storage (U1): retried on the tick.
        e @ kimmy_storage::StorageError::ClockRefused(_) => ProtocolError::ClockStop(e.to_string()),
        e if is_local_failure(&e) => ProtocolError::Local(e.to_string()),
        e => otherwise(e.to_string()),
    }
}

/// Whether an apply that failed failed on this node's own storage, rather
/// than on what the peer sent: a push whose entry does not decode is the
/// peer's frame, and a full disk is this node's. Exhaustive, so a new
/// storage error has to be placed.
fn is_local_failure(e: &kimmy_storage::StorageError) -> bool {
    use kimmy_storage::StorageError as E;
    match e {
        E::Database(_)
        | E::Transaction(_)
        | E::Io(_)
        | E::WriterBusy { .. }
        | E::RefusedStore { .. }
        | E::StoreInUse(_)
        | E::OutcomeUnknown(_)
        | E::NotEnoughSpace { .. }
        | E::Stopping(_)
        // A halted host (ADR-274) refuses an apply on its own account: this node's, not the peer's.
        | E::Halted(_) => true,
        // A client request's answer, never an apply's; placed by what
        // stopped it.
        E::PartiallyApplied { cause, .. } => is_local_failure(cause),
        E::Core(_)
        | E::Corrupt(_)
        | E::UnsupportedFormat { .. }
        | E::UnparseablePartialFilter { .. }
        | E::Stale { .. }
        | E::CollectionPurging { .. }
        // A client's write refused because this member has not made a newer register event visible (D10): nobody's failure,
        // and never an apply's.
        | E::NameSuperseded { .. }
        // A user's schema change refused before it was written because this member's own stamps would be refused:
        // nobody's failure, and never an apply's.
        | E::OwnStampsRefused(_)
        // A client's vector configuration refused because the name was swapped, or has a swap in flight (ADR-272, decision 12):
        // nobody's failure, and never an apply's.
        | E::SwappedNameKeepsNoVectors { .. }
        | E::SwappedNameKeepsNoSummaries { .. }
        | E::MissingVectors(_)
        | E::SwapInFlight { .. }
        // A client's vector put or delete refused because this member lacks the version of the document its vectors
        // were made from: nobody's failure, and never an apply's.
        | E::DocumentNotHere { .. }
        // Placed, but never asked: a clock refusal is answered as `ProtocolError::ClockStop` by the
        // callers (`from_storage`, the push receiver) before this is, and it is nobody's failure.
        | E::ClockRefused(_) => false,
        // A snapshot page's row no page can carry: about the row, never an
        // apply's (ADR-249).
        E::SnapshotRowTooLarge { .. } => false,
        // The register a snapshot carries does not fit a page: about the sender's own state, never an apply's.
        E::SnapshotRegisterCarryTooLarge { .. } => false,
        // A backup refused because this member holds a parked register event at or below its witnessed vector:
        // retryable local state, never an apply's.
        E::ParkedRegisterEventCovered { .. } => false,
        // A replacing `$out` refused because its target changed or carries vectors: a client's answer, never an apply's.
        E::OutTargetChanged { .. }
        | E::OutTargetHasVectors { .. }
        | E::OutTargetHasSummaries { .. }
        | E::OutTargetAppendOnly { .. } => false,
    }
}

/// A block a reply carried, with what it needs to be ordered when it is applied
/// (ADR-213).
#[derive(Clone, Debug, PartialEq)]
pub struct FactsRead {
    pub node: NodeId,
    pub facts: Arc<crate::facts::Facts>,
    pub generation: Option<u64>,
    pub decoded_seq: u64,
}

/// Serve one authenticated-or-not peer connection to its end, and say how it
/// ended: a clean close at `debug`, anything else at `WARN` and to
/// `on_failed`, which is what makes a serve failure visible outside the log.
#[allow(clippy::too_many_arguments)]
async fn serve_connection<S>(
    engine: &Engine,
    stream: S,
    secret: &str,
    binding: &[u8],
    on_pushed: Option<&PushHook>,
    on_failed: Option<&ServeFailHook>,
    peer: impl std::fmt::Display,
    budgets: ServeBudgets,
    members: Option<&Members>,
) where
    S: AsyncRead + AsyncWrite + Unpin,
{
    serve_connection_with_wake(
        engine, stream, secret, binding, on_pushed, on_failed, peer, budgets, members, None,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
async fn serve_connection_with_wake<S>(
    engine: &Engine,
    stream: S,
    secret: &str,
    binding: &[u8],
    on_pushed: Option<&PushHook>,
    on_failed: Option<&ServeFailHook>,
    peer: impl std::fmt::Display,
    budgets: ServeBudgets,
    members: Option<&Members>,
    pull_wake: Option<&crate::push_notify::PullWake>,
) where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let Err(e) = serve_peer_counting(
        engine, stream, secret, binding, on_pushed, on_failed, budgets, members, pull_wake,
    )
    .await
    else {
        return;
    };
    // One line per connection, not a warning per push: the refusal ends the
    // connection, and a node shutting down is doing what it was told.
    if let ProtocolError::Stopping(_) = &e {
        info!(%peer, "refused a pushed window: this node is shutting down");
        return;
    }
    match ServeFailure::of(&e) {
        None => debug!(%peer, "peer disconnected"),
        Some(ServeFailure::Unauthenticated) => {
            warn!(
                %peer,
                error = %e,
                reason = ServeFailure::Unauthenticated.label(),
                "peer connection failed: the peer did not complete the shared-secret handshake; \
                 its cluster_secret likely differs from this node's, it is not a member, or it \
                 went away mid-handshake (e.g. shutting down)"
            );
            if let Some(hook) = on_failed {
                hook(ServeFailure::Unauthenticated);
            }
        }
        Some(ServeFailure::Idle) => {
            info!(
                %peer,
                reason = ServeFailure::Idle.label(),
                "ended a replication connection that sent no request for the idle bound"
            );
            if let Some(hook) = on_failed {
                hook(ServeFailure::Idle);
            }
        }
        Some(reason) => {
            warn!(%peer, error = %e, reason = reason.label(), "peer connection failed");
            if let Some(hook) = on_failed {
                hook(reason);
            }
        }
    }
}

/// The two debug lines that bracket a serve walk, a peer's `AskEntries` being
/// read from the oplog: `a serve walk started for a peer's pull` when it begins
/// and `a serve walk ended` when the walk is over, whichever way it ended (a
/// window, the cap, the stop, an error) and whatever became of the connection.
/// Written by a guard on the thread that walks, so an end is never missed.
struct ServeWalk {
    peer: NodeId,
}

/// Says, once for each peer in this process, that its digest request carried a cut
/// that is not a version vector and was answered as if it had asked for no digest.
fn say_malformed_digest_cut(peer: NodeId) {
    static SAID: std::sync::Mutex<Vec<NodeId>> = std::sync::Mutex::new(Vec::new());
    let mut said = SAID.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if first_malformed_cut_report(&mut said, peer) {
        warn!(
            %peer,
            "the peer's digest request carried a cut that is not a version vector; it is \
             answered as a request for no digest, and the rest of the divergence check goes on"
        );
    } else {
        debug!(%peer, "another digest request whose cut is not a version vector");
    }
}

/// Says, once for each peer in this process (up to [`MALFORMED_CUT_SAID_MAX`] peers), that its
/// `Vectors` answer carried a `replay_from` that is not a replay position and was read as no
/// ask, so the round went on and no replay was served to it.
fn say_malformed_replay_from(peer: NodeId) {
    static SAID: std::sync::Mutex<Vec<NodeId>> = std::sync::Mutex::new(Vec::new());
    let mut said = SAID.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if first_malformed_cut_report(&mut said, peer) {
        warn!(
            %peer,
            "the peer's answer asked for a replay from a replay_from that is not a replay \
             position (a stamp of its own node); it is read as no ask, and the round goes on"
        );
    } else {
        debug!(%peer, "another answer whose replay_from is not a replay position");
    }
}

/// How many peers are remembered as told about a malformed cut. A bound, so a stream of
/// distinct authenticated peer ids cannot grow the list without end: past it a peer is said at
/// `debug` only, as the webhook progress faults are past theirs.
const MALFORMED_CUT_SAID_MAX: usize = 1024;

/// Whether `peer`'s malformed field (a digest cut, a `replay_from`) is said now: the first time
/// it is seen, recorded in `said`,
/// while fewer than [`MALFORMED_CUT_SAID_MAX`] peers are.
fn first_malformed_cut_report(said: &mut Vec<NodeId>, peer: NodeId) -> bool {
    if said.len() >= MALFORMED_CUT_SAID_MAX || said.contains(&peer) {
        return false;
    }
    said.push(peer);
    true
}

#[cfg(test)]
mod malformed_cut_report_tests {
    use super::*;

    /// The peers already told about are remembered so each is said once, and the memory is
    /// bounded: a stream of distinct authenticated peer ids cannot grow it without end.
    #[test]
    fn the_peers_said_once_are_remembered_up_to_a_bound() {
        let mut said = Vec::new();
        let peer = |n: u32| {
            let mut bytes = [0u8; 16];
            bytes[..4].copy_from_slice(&n.to_be_bytes());
            NodeId::from_bytes(bytes)
        };
        assert!(first_malformed_cut_report(&mut said, peer(0)), "the first time is said");
        assert!(!first_malformed_cut_report(&mut said, peer(0)), "and not again");
        for n in 1..3_000 {
            first_malformed_cut_report(&mut said, peer(n));
        }
        assert_eq!(said.len(), MALFORMED_CUT_SAID_MAX, "{} peers remembered", said.len());
        assert!(!first_malformed_cut_report(&mut said, peer(5_000)), "past the bound: not said");
        assert!(!first_malformed_cut_report(&mut said, peer(0)), "an early one is still said once");
    }
}

impl ServeWalk {
    fn begin(peer: NodeId) -> Self {
        debug!(?peer, "a serve walk started for a peer's pull");
        Self { peer }
    }
}

impl Drop for ServeWalk {
    fn drop(&mut self) {
        debug!(peer = ?self.peer, "a serve walk ended");
    }
}

/// `budgets` bounds each window's walk (ADR-194): one asked for in part ends
/// at its budget, and one asked for whole at the cap, which its requester
/// cannot take in part and has stopped waiting for by then.
async fn serve_peer<S>(
    engine: &Engine,
    stream: S,
    secret: &str,
    binding: &[u8],
    on_pushed: Option<&PushHook>,
    budgets: ServeBudgets,
    members: Option<&Members>,
) -> Result<(), ProtocolError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    serve_peer_counting(engine, stream, secret, binding, on_pushed, None, budgets, members, None)
        .await
}

/// [`serve_peer`], with the hook a failure that does not end the connection is
/// counted through (a digest request whose cut is malformed).
#[allow(clippy::too_many_arguments)]
async fn serve_peer_counting<S>(
    engine: &Engine,
    stream: S,
    secret: &str,
    binding: &[u8],
    on_pushed: Option<&PushHook>,
    on_failed: Option<&ServeFailHook>,
    budgets: ServeBudgets,
    members: Option<&Members>,
    pull_wake: Option<&crate::push_notify::PullWake>,
) -> Result<(), ProtocolError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // Every write this side makes must make progress (see `WriteProgress`), as
    // every read it makes does.
    let mut stream = WriteProgress::new(stream, budgets.waits.stall);
    let (peer, peer_epoch) = tokio::time::timeout(
        HANDSHAKE_TIMEOUT,
        accept_handshake_claimed(engine, &mut stream, secret, binding, members),
    )
    .await
    .map_err(|_| ProtocolError::TimedOut("handshake".into()))??;
    debug!(?peer, "peer authenticated");
    // The same connection, seen from the listener: this node dialled itself.
    if peer == engine.node_id() {
        note_self_contact(peer);
        return Ok(());
    }

    // The replay this connection asked the peer for, and where it stands: the
    // running cursor a page is validated against. Advanced only from this side's
    // own ack, never from the shared cursor the outbound path moves (ADR-212's
    // addendum).
    let mut replay_cursor: Option<kimmy_core::Stamp> = None;
    loop {
        if engine.is_stopping() || TEST_REFUSE_SYNC.load(std::sync::atomic::Ordering::SeqCst) {
            return Ok(());
        }
        if engine.halted().is_some() {
            return Err(ProtocolError::Closed);
        }
        let (frame, undecodable, decoded_seq) =
            crate::protocol::read_frame_noting_facts_within(&mut stream, budgets.waits).await?;
        if engine.is_stopping() || TEST_REFUSE_SYNC.load(std::sync::atomic::Ordering::SeqCst) {
            return Ok(());
        }
        if engine.halted().is_some() {
            return Err(ProtocolError::Closed);
        }
        // ADR-274 D13: an already-open persistent stream must not keep serving
        // a peer whose authenticated epoch has since been superseded by a newer
        // epoch this member learned from another peer or relay.
        if let Some(claimed) = peer_epoch {
            let newest = kimmy_storage::blocking(|| engine.newest_epoch(peer))
                .map_err(|e| from_storage(e, ProtocolError::Local))?;
            if engine.is_stopping() {
                return Ok(());
            }
            if !crate::containment::runs_round(newest, claimed) {
                let _ =
                    write_frame(&mut stream, &Message::Superseded { node: peer, epoch: newest })
                        .await;
                return Err(ProtocolError::Superseded);
            }
        }
        match frame {
            Message::AskVersions { facts, facts_gen, echo } => {
                if undecodable && let Some(members) = members {
                    members.note_undecodable(peer, std::time::Instant::now());
                }
                // The requester's own block, which a member that is only ever
                // contacted hands over this way (ADR-201). Recorded **before the
                // reply is written**, and ordered by when its frame decoded
                // (ADR-213), so the echo on the reply names what is held.
                if let Some(members) = members {
                    if let Some(facts) = facts {
                        members.record_peer_facts(
                            peer,
                            facts,
                            facts_gen,
                            decoded_seq,
                            std::time::Instant::now(),
                        );
                    }
                    // What the requester holds of this member's block: the
                    // confirmation is the reader's (ADR-213). Never counted
                    // because a frame was written.
                    members.note_echo(peer, echo.as_ref());
                }
                // Advertise the figure vectors (ADR-282) rather than raw `OPLOG_VERSIONS` /
                // `OPLOG_WITNESSED`: member-local observations are never shipped to peers and are
                // excluded from snapshot grants, so advertising them here would leave a peer at
                // the figure appearing behind (and looping `BeyondHorizon` once retention collects
                // the observation).
                let servable =
                    engine.figure_vector().map_err(|e| ProtocolError::Local(e.to_string()))?;
                // Read after the servable vector, never before: the witnessed figure stays at or
                // above the servable figure by construction (ADR-054, ADR-282), and reading it
                // second keeps that true of the pair on the wire, so the requester's gate can
                // only ever read this node as further along, never as short of what it can serve.
                let witnessed =
                    engine.witnessed_figure().map_err(|e| ProtocolError::Local(e.to_string()))?;
                let ours = members.and_then(Members::local_facts);
                let facts_gen = ours.as_ref().map(|(_, generation)| *generation);
                let facts = ours.map(|(block, _)| block);
                // The requester's block as held **after** recording the request's.
                let echo = members.map(|members| members.echo_for(peer));
                // This member's replay of its own origin is owed by this peer: ask
                // for it here, on the contact the peer opened.
                let catch_up = members.and_then(Members::catch_up);
                replay_cursor = catch_up
                    .filter(|c| c.replay_armed() && !c.replay_answered(peer))
                    .map(|c| c.replay_from(peer, engine.node_id()));
                write_frame(
                    &mut stream,
                    &Message::Vectors {
                        servable,
                        witnessed,
                        facts,
                        facts_gen,
                        echo,
                        replay_from: replay_cursor,
                        newest_epochs: relayed_epochs(engine),
                    },
                )
                .await?;
            }
            Message::ReplayEntries { from, entries, exhausted, horizon, scanned_to } => {
                let counters = replay_counters();
                let refuse = |why: &str| {
                    counters.bump(Via::Inbound, ReplayResult::Refused);
                    warn!(?peer, why, "refused a page of a replay");
                    ProtocolError::Malformed(format!("a page of a replay: {why}"))
                };
                let (Some(catch_up), Some(cursor)) =
                    (members.and_then(Members::catch_up), replay_cursor)
                else {
                    return Err(refuse("this connection asked for none"));
                };
                if !catch_up.replay_armed() || catch_up.replay_answered(peer) {
                    // Answered meanwhile, by the outbound path: nothing more is owed.
                    replay_cursor = None;
                    write_frame(
                        &mut stream,
                        &Message::ReplayAck { next_from: cursor, done: true, stalled: None },
                    )
                    .await?;
                    continue;
                }
                if from != cursor {
                    return Err(refuse("it does not begin where this connection's replay is"));
                }
                if horizon {
                    match catch_up.replay_beyond_horizon(peer, std::time::Instant::now()) {
                        crate::catchup::Horizon::First => warn!(
                            ?peer,
                            "the peer has collected the oplog this member's replay asks from, so \
                             it cannot say what it holds of this member's own origin; the replay \
                             stays owed and asks again next contact"
                        ),
                        crate::catchup::Horizon::Again => {}
                        crate::catchup::Horizon::PlanStatePull => warn!(
                            ?peer,
                            "the peer has answered this member's replay with a horizon for the \
                             whole catch-up wait; the peer stays owing and a whole-database \
                             snapshot pull from it will answer the replay"
                        ),
                    }
                    write_frame(
                        &mut stream,
                        &Message::ReplayAck { next_from: cursor, done: false, stalled: None },
                    )
                    .await?;
                    continue;
                }
                let me = engine.node_id();
                if entries.len() > MAX_BATCH {
                    return Err(refuse("it carries more entries than a batch"));
                }
                if scanned_to.node != me {
                    return Err(refuse("the position it reached is not one of this member's"));
                }
                // In stamp order: two epochs of this member can hold one HLC.
                let mut previous = from;
                for entry in &entries {
                    if entry.stamp.node != me || entry.stamp <= previous {
                        return Err(refuse(
                            "its entries are not this member's own, in order, above its start",
                        ));
                    }
                    previous = entry.stamp;
                }
                if scanned_to < previous {
                    return Err(refuse("it scanned to before its own last entry"));
                }
                let page = replay_apply(
                    engine,
                    catch_up,
                    &format!("{peer:?}"),
                    peer,
                    from,
                    entries,
                    scanned_to,
                    exhausted,
                    Via::Inbound,
                )?;
                if engine.is_stopping() {
                    return Ok(());
                }
                let ack = match page {
                    ReplayPage::Stalled(stall) => {
                        Message::ReplayAck { next_from: cursor, done: false, stalled: Some(stall) }
                    }
                    ReplayPage::Done { next } => {
                        replay_cursor = None;
                        Message::ReplayAck { next_from: next, done: true, stalled: None }
                    }
                    ReplayPage::Advanced { next } | ReplayPage::Empty { next } => {
                        replay_cursor = Some(next);
                        Message::ReplayAck { next_from: next, done: false, stalled: None }
                    }
                };
                write_frame(&mut stream, &ack).await?;
            }
            Message::AskWitnessed {} => {
                let witnessed =
                    engine.witnessed_figure().map_err(|e| ProtocolError::Local(e.to_string()))?;
                write_frame(&mut stream, &Message::Witnessed(witnessed)).await?;
            }
            Message::AskEntries { from, limit, held, marked, partial } => {
                // A whole window beside what the requester holds is its replay of its own writes (`replay_own_origin_at`):
                // a pull takes a partial window, and the repair of a count names nothing held.
                let replay = if partial { None } else { held.as_ref() };
                if let Some(held) = replay {
                    let ours = kimmy_storage::blocking(|| engine.figure_vector())
                        .map_err(|e| from_storage(e, ProtocolError::Local))?;
                    if !ours.iter().any(|(at, hlc)| at.node == peer && hlc > held.get(at)) {
                        write_frame(
                            &mut stream,
                            &Message::Entries {
                                entries: Vec::new(),
                                scanned_to: from,
                                exhausted: true,
                                passed_through: None,
                            },
                        )
                        .await?;
                        continue;
                    }
                }
                // Tell a peer below the horizon rather than serving it what is
                // left: it would apply that, advance its version vector, and
                // never learn what had been collected. Judged per origin when
                // the peer said what it holds — a threshold below the horizon
                // is not a gap if everything under it is the peer's own
                // coverage — and by the threshold alone for a peer that did
                // not (ADR-097).
                //
                // Two reasons a window is unservable, one answer on the wire: retention
                // removed an entry the peer lacks, or this node never held it because a
                // whole-database snapshot gave it the state (ADR-224). The second is
                // counted and said here, where the reason is known, because the peer
                // cannot tell.
                let verdict = match &held {
                    Some(held) => engine.serve_verdict(held),
                    None => engine.serve_verdict_from(from),
                }
                .map_err(|e| ProtocolError::Local(e.to_string()))?;
                if verdict != kimmy_storage::ServeVerdict::Serve {
                    if verdict == kimmy_storage::ServeVerdict::StateHeld {
                        engine.note_state_held_refusal();
                        say_state_held_refusal(engine, peer);
                    }
                    write_frame(&mut stream, &Message::BeyondHorizon {}).await?;
                    continue;
                }

                // The peer's limit is a request, not an instruction: honouring
                // an arbitrary one would let it ask for the whole oplog in a
                // single frame.
                let limit = limit.min(MAX_BATCH);
                // What the peer has already processed of each origin is not
                // served again: the threshold is one stamp for every origin,
                // and without this a caught-up peer is re-served the whole
                // oplog above its oldest position (ADR-171).
                // Off the worker: passing over what the peer holds can walk the
                // retained oplog to reach the first entry it lacks, in one read
                // transaction (ADR-153).
                // Bounded by what it examines (ADR-194): a requester that
                // can take a partial window gets one at the budget, however
                // few entries it holds, and one that cannot is cut off at
                // the round it will have given up on by then.
                let budget = match partial {
                    true => budgets.partial,
                    false => kimmy_storage::ExamineBudget::time(budgets.whole),
                };
                let window = match kimmy_storage::blocking(|| {
                    // Bracketed in the log from inside the blocking call, so the
                    // end line is written when the walk is over and not when the
                    // connection's future is dropped: a test that stops a member
                    // mid-walk waits on the start line instead of guessing from
                    // which connections are open.
                    let _walk = ServeWalk::begin(peer);
                    match replay {
                        Some(held) => {
                            engine.serve_entries_to_peer(from, limit, Some(held), &[], Some(budget))
                        }
                        None => engine.serve_entries_to_peer(
                            from,
                            limit,
                            held.as_ref(),
                            &marked,
                            Some(budget),
                        ),
                    }
                }) {
                    Ok(window) => window,
                    // The walk ended at this node's stop, so it can close its
                    // store. The connection ends here, and the peer backs off
                    // as from any peer that went away: not a serve failure.
                    Err(kimmy_storage::StorageError::Stopping(reason)) => {
                        debug!(%reason, "stopped serving a peer's pull: this node is shutting down");
                        return Ok(());
                    }
                    Err(e) => return Err(ProtocolError::Local(e.to_string())),
                };
                if engine.is_stopping() {
                    return Ok(());
                }

                // A whole window asked for, and the cap reached first: the
                // requester has timed out by now, and cannot take a partial
                // window, so nothing is sent. The connection ends as it does
                // at the stop, quietly: not a serve failure.
                if !partial && window.passed_through.is_some() {
                    debug!(
                        cap_ms = budgets.whole.as_millis() as u64,
                        "ended a peer's pull at the cap on a window it cannot take in part"
                    );
                    return Ok(());
                }

                // The window ends by bytes too (`kimmy_storage::SERVED_WINDOW_BYTES`),
                // with the entry that passes them. One from before the limit on what a
                // client may write (ADR-311) can still put it over a frame, and so can
                // several at the two stamps it begins with, where it does not end.
                // Failing the
                // write would drop the connection, and the same oversized batch is the
                // next thing to send on every round — so replication would never
                // recover. Answer with the count that fits instead, and let the
                // requester ask again; see `Message::BatchTooLarge` for why serving
                // fewer entries unasked would be a silent gap rather than a kindness.
                match how_many_fit(&window.entries) {
                    Fits::All => {
                        write_frame(
                            &mut stream,
                            &Message::Entries {
                                entries: window.entries,
                                scanned_to: window.scanned_to,
                                exhausted: window.exhausted,
                                passed_through: window.passed_through,
                            },
                        )
                        .await?
                    }
                    Fits::Only(fits) => {
                        if fits == 0 {
                            say_unsendable(engine, &window.entries[0], peer);
                        }
                        warn!(%limit, %fits, "batch does not fit in a frame; asking the peer for fewer");
                        write_frame(&mut stream, &Message::BatchTooLarge { fits }).await?;
                    }
                }
            }
            Message::AskSnapshot { after, collection } => {
                #[cfg(test)]
                if crate::loop_seam::page_is_faulted(engine.node_id()) {
                    let reason = "a page the test's seam faults".to_string();
                    write_frame(&mut stream, &Message::Fault(reason.clone())).await?;
                    return Err(ProtocolError::Local(reason));
                }
                // The whole database, or the one collection a repair named
                // (ADR-152); resumed from wherever the requester says.
                #[allow(unused_mut)]
                let mut page = match engine.snapshot_page(after, collection) {
                    Ok(page) => page,
                    // As a window's walk: the connection ends, quietly.
                    Err(kimmy_storage::StorageError::Stopping(reason)) => {
                        debug!(%reason, "stopped serving a peer's snapshot: this node is shutting down");
                        return Ok(());
                    }
                    // A row no page can carry (a document larger than a frame):
                    // the requester is told which, rather than left with a
                    // connection that closed.
                    Err(
                        e @ (kimmy_storage::StorageError::SnapshotRowTooLarge { .. }
                        | kimmy_storage::StorageError::SnapshotRegisterCarryTooLarge { .. }),
                    ) => {
                        if matches!(e, kimmy_storage::StorageError::SnapshotRowTooLarge { .. }) {
                            engine.note_unsendable();
                        }
                        // The row is asked for again every round: said once per
                        // interval and row, and the text names an `_id` by a prefix.
                        use crate::said_once::SaidOnce;
                        static SAID: SaidOnce = SaidOnce::new();
                        let reason = e.to_string();
                        let now = std::time::Instant::now();
                        if SAID.due(&reason, now, crate::health::WARN_INTERVAL) {
                            warn!(error = %reason, "a snapshot page cannot be served");
                        } else {
                            debug!(error = %reason, "a snapshot page cannot be served");
                        }
                        write_frame(&mut stream, &Message::Fault(reason.clone())).await?;
                        return Err(ProtocolError::Local(reason));
                    }
                    Err(e) => return Err(ProtocolError::Local(e.to_string())),
                };
                if engine.is_stopping() {
                    return Ok(());
                }
                #[cfg(test)]
                if collection.is_none() {
                    test_hooks::filter_whole_snapshot_page(engine.node_id(), &mut page);
                }
                write_frame(&mut stream, &Message::Snapshot(Box::new(page))).await?;
            }
            Message::AskDivergence { probe, digest, definitions, register } => {
                // A digest request whose cut did not decode reads as none, so the
                // count half is answered and the connection goes on (ADR-139): said
                // once for each peer, and counted with the other malformed frames.
                if crate::protocol::take_malformed_digest_cut() {
                    say_malformed_digest_cut(peer);
                    if let Some(hook) = on_failed {
                        hook(ServeFailure::Malformed);
                    }
                }
                // Metadata only, whatever `probe` is — see
                // `Engine::all_collection_ids`. Recreation physicals are covered by
                // the register divergence exchange and omitted from the existence list.
                let held: std::collections::BTreeMap<CollectionId, Hlc> =
                    kimmy_storage::blocking(|| {
                        let mut map = engine.collection_incarnations()?;
                        let recreations: std::collections::BTreeSet<CollectionId> = engine
                            .all_collections()?
                            .into_iter()
                            .filter(|c| kimmy_core::is_recreation_name(&c.name))
                            .map(|c| c.id)
                            .collect();
                        map.retain(|id, _| !recreations.contains(id));
                        Ok::<_, kimmy_storage::StorageError>(map)
                    })
                    .map_err(|e| ProtocolError::Local(e.to_string()))?;
                if engine.is_stopping() {
                    return Ok(());
                }
                // The one document read in this exchange, bounded to the
                // single collection the requester named (ADR-133).
                let probe_count = match probe {
                    // The kept count of that collection (ADR-174), not a walk;
                    // off the worker as every storage read here is (ADR-153).
                    Some(id) => kimmy_storage::blocking(|| engine.count_by_id(id))
                        .map_err(|e| ProtocolError::Local(e.to_string()))?,
                    None => None,
                };
                if engine.is_stopping() {
                    return Ok(());
                }
                // The cut digest (B3), if the requester asked for it: a
                // failure of it must never fail the count half, so anything
                // but a stop is a reason to answer without digests.
                let digest_cut = digest.as_ref().map(|ask| ask.cut.clone());
                let (digests, digest_busy) = match digest {
                    Some(ask) => match kimmy_storage::blocking(|| {
                        engine.digest_answer(&ask, kimmy_storage::ScanBudget::default())
                    }) {
                        Ok(Some(reply)) => (Some(reply), false),
                        Ok(None) => (None, true),
                        Err(kimmy_storage::StorageError::Stopping(reason)) => {
                            debug!(%reason, "stopped answering a peer's digest probe: this node is shutting down");
                            return Ok(());
                        }
                        Err(e) => {
                            warn!(error = %e, "could not answer a peer's digest probe; answering without it");
                            (None, false)
                        }
                    },
                    None => (None, false),
                };
                // The definition digest (B3 half 2), if the requester asked for
                // it. Computed outside the cut digest's answer and with its own
                // degrade: a fault of one half must not remove the other, and the
                // digest's busy flag does not gate it (answering is one metadata
                // read in one transaction, with no scan to be busy about). Present
                // iff asked, so an answer to an older requester is what it was.
                //
                // The request carries the cut the digest's carries, built once; a
                // request whose two cuts differ was judged at two cuts and is
                // answered without definitions rather than at either.
                let definitions = match definitions {
                    Some(ask) if digest_cut.as_ref().is_some_and(|cut| *cut != ask.cut) => {
                        warn!(
                            "a peer's divergence request carried two different cuts; \
                             answering without definitions"
                        );
                        None
                    }
                    Some(ask) => match kimmy_storage::blocking(|| engine.definition_answer(&ask)) {
                        Ok(reply) => Some(reply),
                        Err(kimmy_storage::StorageError::Stopping(reason)) => {
                            debug!(%reason, "stopped answering a peer's definition probe: this node is shutting down");
                            return Ok(());
                        }
                        Err(e) => {
                            warn!(error = %e, "could not answer a peer's definition probe; answering without it");
                            None
                        }
                    },
                    None => None,
                };
                let register_reply = match register {
                    Some(ask) => {
                        #[cfg(test)]
                        let page_limit = test_hooks::register_reply_page_limit(engine.node_id());
                        #[cfg(not(test))]
                        let page_limit = crate::protocol::MAX_REGISTER_ASK_FACTS;
                        match kimmy_storage::blocking(|| {
                            crate::register_repair::answer_register_ask(engine, &ask, page_limit)
                        }) {
                            #[allow(unused_mut)]
                            Ok(mut reply) => {
                                #[cfg(test)]
                                if let Some(ref mut r) = reply {
                                    test_hooks::override_register_fact_answers(engine.node_id(), r);
                                }
                                reply
                            }
                            Err(kimmy_storage::StorageError::Stopping(reason)) => {
                                debug!(%reason, "stopped answering a peer's register divergence probe: this node is shutting down");
                                return Ok(());
                            }
                            Err(e) => {
                                warn!(error = %e, "could not answer a peer's register divergence probe; answering without it");
                                None
                            }
                        }
                    }
                    None => None,
                };
                if engine.is_stopping() {
                    return Ok(());
                }
                write_frame(
                    &mut stream,
                    &Message::Divergence {
                        collections: held.keys().copied().collect(),
                        probe_count,
                        incarnations: held.into_iter().collect(),
                        digests,
                        digest_busy,
                        definitions,
                        register: register_reply,
                    },
                )
                .await?;
            }
            Message::Push { entries, scanned_to, exhausted, versions } => {
                // The same cap a pull is served under: a peer must not be able
                // to hand this node an unbounded batch to apply in one go.
                if entries.len() > MAX_BATCH {
                    let reason = format!(
                        "a push of {} entries exceeds the {MAX_BATCH} entry batch limit",
                        entries.len()
                    );
                    let _ = write_frame(&mut stream, &Message::Fault(reason.clone())).await;
                    return Err(ProtocolError::Malformed(reason));
                }
                // Through `apply_peer_batch`, exactly as a pulled window is
                // (ADR-143): the coverage rule raises the witnessed vector only
                // over what the window carried, so this node never witnesses
                // past an entry it was not sent; a schema change it applies is
                // appended onward; one it cannot apply is refused, counted and
                // reported (ADR-123), which is the answer the pusher is waiting
                // for (ADR-140).
                // A batch this node could not apply is said to the pusher
                // before hanging up, as a refused batch size is above: without
                // it the pusher reads only a closed connection, and the reason
                // is in this node's log alone.
                let mut outcome = SyncOutcome::default();
                // Off the async worker, as the pull's apply is: see there.
                let applied = kimmy_storage::blocking(|| {
                    engine.apply_peer_batch_into(
                        &versions,
                        &entries,
                        scanned_to,
                        exhausted,
                        &mut outcome,
                    )
                });
                #[cfg(test)]
                let applied = if test_hooks::push_clock_stops(engine.node_id()) {
                    Err(kimmy_storage::StorageError::ClockRefused(Box::new(
                        test_hooks::a_clock_stop(),
                    )))
                } else {
                    applied
                };
                // A clock refusal that came back as an error (U1) is answered as the stop it is:
                // the normal `Pushed` reply carrying `clock_refused` and `stopped_at`, which is the
                // "not yet" the pusher's confirmation waits on. Never a Fault frame, which the
                // pusher reads as a failed push and backs off from.
                let applied = match applied {
                    Err(kimmy_storage::StorageError::ClockRefused(stop)) => {
                        outcome.clock_refused = outcome.clock_refused.max(1);
                        outcome.clock_refused_at = Some(*stop);
                        Ok(())
                    }
                    other => other,
                };
                // Whether or not the window then failed: the outcome holds
                // only what a commit made final, as a pulled window's does,
                // and what none did is delivered again and counted then
                // (ADR-177).
                if let Some(hook) = on_pushed {
                    hook(&outcome);
                }
                // A push can release a parked write, as a pulled window can. (No row holds this
                // point either.)
                if let Some(catch_up) = members.and_then(Members::catch_up) {
                    apply_kept(engine, catch_up);
                }
                if let Err(e) = applied {
                    let reason = format!("the pushed window could not be applied: {e}");
                    if matches!(e, kimmy_storage::StorageError::Stopping(_)) || engine.is_stopping()
                    {
                        return Err(ProtocolError::Stopping(reason));
                    }
                    let _ = write_frame(&mut stream, &Message::Fault(reason.clone())).await;
                    return Err(if is_local_failure(&e) {
                        ProtocolError::Local(reason)
                    } else {
                        ProtocolError::Malformed(reason)
                    });
                }
                if engine.is_stopping() {
                    return Ok(());
                }
                write_frame(
                    &mut stream,
                    &Message::Pushed {
                        applied: outcome.applied,
                        ddl: outcome.ddl,
                        ddl_held: outcome.ddl_held,
                        ddl_refused: outcome.ddl_refused,
                        unknown_collection: outcome.unknown_collection,
                        ddl_declined: outcome.ddl_declined,
                        deferred: outcome.deferred,
                        purge_pending: outcome.purge_pending,
                        clock_refused: outcome.clock_refused,
                        clock_due_in_ms: outcome
                            .clock_refused_at
                            .as_ref()
                            .map_or(0, |stop| stop.due_in_ms),
                        refused: outcome.refused_at.clone(),
                        stopped_at: outcome.stopped_at(),
                    },
                )
                .await?;
            }
            Message::Notify { origin, hlc } => {
                if let Some(wake) = pull_wake {
                    match engine.witnessed_figure() {
                        Ok(witnessed) => {
                            if crate::push_notify::should_wake_for_notify(
                                &witnessed,
                                engine.node_id(),
                                origin,
                                hlc,
                            ) {
                                wake.wake(origin, hlc);
                                debug!(%peer, %origin, ?hlc, "received push-notify hint ahead of watermark; waking pull loop");
                            } else {
                                debug!(%peer, %origin, ?hlc, "ignored stale or local push-notify hint");
                            }
                        }
                        Err(e) => {
                            debug!(%peer, %origin, error = %e, "could not read witnessed vector for push-notify hint; leaving to periodic pull");
                        }
                    }
                }
            }
            Message::Fault(reason) => return Err(ProtocolError::Fault(reason)),
            // A verified peer tells this host that a newer epoch of its node exists (ADR-274): it
            // acts, and the contact ends.
            Message::Superseded { node, epoch } => {
                crate::containment::act_on_tell(engine, node, epoch);
                return Err(ProtocolError::Superseded);
            }
            // Anything else is a peer talking out of turn.
            other => {
                let reason = format!("unexpected message: {other:?}");
                let _ = write_frame(&mut stream, &Message::Fault(reason.clone())).await;
                return Err(ProtocolError::Malformed(reason));
            }
        }
    }
}

/// Answer an inbound handshake: prove ourselves, then demand proof.
pub(crate) async fn accept_handshake<S>(
    engine: &Engine,
    stream: &mut S,
    secret: &str,
    binding: &[u8],
    // This member's set: whether its guard holds it, and what it answers a restore's guard.
    members: Option<&Members>,
) -> Result<kimmy_core::NodeId, ProtocolError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    accept_handshake_claimed(engine, stream, secret, binding, members).await.map(|(node, _)| node)
}

/// [`accept_handshake`], also returning the verified epoch the peer claimed in
/// `Hello` so long-lived persistent server loops can re-check ADR-274
/// containment before serving subsequent frames.
pub(crate) async fn accept_handshake_claimed<S>(
    engine: &Engine,
    stream: &mut S,
    secret: &str,
    binding: &[u8],
    // This member's set: whether its guard holds it, and what it answers a restore's guard.
    members: Option<&Members>,
) -> Result<(kimmy_core::NodeId, Option<kimmy_core::Epoch>), ProtocolError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let Message::Hello { node, nonce: their_nonce, protocol, epoch: claimed, probe, schema } =
        read_frame(stream).await?
    else {
        return Err(ProtocolError::Malformed("expected Hello".into()));
    };
    if protocol != Some(crate::protocol::PROTOCOL) {
        // Logged once, with the peer's address, by the serve-failure line.
        let reason = crate::protocol::release_fault(protocol);
        let _ = write_frame(stream, &Message::Fault(reason.clone())).await;
        return Err(ProtocolError::Release(reason));
    }
    // A member of this release on another storage schema was upgraded, or put back, apart from
    // the rest (ADR-286). Logged as the release refusal is.
    if let Some(reason) = crate::protocol::schema_fault(schema) {
        let _ = write_frame(stream, &Message::Fault(reason.clone())).await;
        return Err(ProtocolError::Release(reason));
    }
    // The mistaken-restore guard's probe (ADR-274): answered with a Welcome, which proves this
    // member holds the secret and says its epoch, and nothing follows. It records nothing and acts
    // on nothing. Without the mark an epoch-less Hello is a build from before containment, and is
    // refused by name.
    let claimed = match (probe, claimed) {
        (true, _) => None,
        (false, Some(epoch)) => Some(epoch),
        (false, None) => {
            let reason = crate::protocol::pre_containment_fault();
            let _ = write_frame(stream, &Message::Fault(reason.clone())).await;
            return Err(ProtocolError::Release(reason));
        }
    };

    // A halted host (ADR-274) answers nobody, whether its guard halted it or it was told of a
    // newer epoch of its node: it serves nothing, so an answer of it would say nothing of where
    // its node runs, and would halt a restore that replaces it. The daemon stops this listener
    // soon after a halt; this closes the time between.
    if engine.halted().is_some() {
        return Err(ProtocolError::Closed);
    }
    // A member its mistaken-restore guard holds is undecided: it says so at once, in a `Welcome`
    // with no epoch, and records nothing of whoever asked.
    let undecided = members.filter(|members| members.guard_standing() == Standing::Undecided);

    // Answer their challenge and issue ours in the same frame.
    let ours = nonce(engine.node_id());
    write_frame(
        stream,
        &Message::Welcome {
            node: engine.node_id(),
            nonce: ours.clone(),
            proof: prove(secret, &their_nonce, binding),
            protocol: Some(crate::protocol::PROTOCOL),
            schema: Some(crate::protocol::SCHEMA),
            epoch: undecided.is_none().then(|| engine.epoch()),
            guard: members
                .filter(|_| probe || undecided.is_some())
                .map(|members| Box::new(members.guard_answer(engine, node))),
        },
    )
    .await?;
    if probe {
        return Err(ProtocolError::Probed);
    }

    // A peer that reads our proof and hangs up is a peer whose secret does
    // not match: that is what `open_handshake` does on a proof it cannot
    // verify, before it would answer with one of its own. So a close here is
    // an authentication failure, not the ordinary end of a contact.
    let proof = match read_frame(stream).await {
        Ok(Message::Confirm { proof }) => proof,
        Ok(_) => return Err(ProtocolError::Malformed("expected Confirm".into())),
        Err(ProtocolError::Closed) => return Err(ProtocolError::Unauthenticated),
        Err(e) => return Err(e),
    };
    if !proof_is_valid(secret, &ours, binding, &proof) {
        // Deliberately terse: telling a caller *why* their proof failed helps
        // them iterate towards a valid one.
        let _ = write_frame(stream, &Message::Fault("authentication failed".into())).await;
        return Err(ProtocolError::Unauthenticated);
    }
    // Undecided, and the proof has verified: the dialler's report is read, as one answer for this
    // member's guard, and nothing else of the dialler is read or believed.
    if let Some(members) = undecided {
        if let Ok(Message::GuardReport { answer }) = read_frame(stream).await {
            members.note_guard_report(node, *answer);
        }
        return Err(ProtocolError::Undecided);
    }
    // The proof has verified: only now is the peer's claim of its epoch believed (ADR-274). It is
    // bounded by this member's clock, recorded, and the contact ends if it is beyond the bound.
    if let Some(claimed) = claimed {
        believe_claim(engine, node, claimed)?;
        // A newer host of this node dialled this one and its proof verified: this host is
        // superseded.
        if node == engine.node_id() && claimed > engine.epoch() {
            crate::containment::act_on_tell(engine, node, claimed);
            return Err(ProtocolError::Superseded);
        }
        // The dialler is on an epoch older than the newest this member knows of its node: tell it,
        // after its Confirm has verified, and run no round with it. Equal is no tell: a host that
        // dials its own address is not halted.
        let newest = kimmy_storage::blocking(|| engine.newest_epoch(node))
            .map_err(|e| from_storage(e, ProtocolError::Local))?;
        if !crate::containment::runs_round(newest, claimed) {
            let _ = write_frame(stream, &Message::Superseded { node, epoch: newest }).await;
            return Err(ProtocolError::Superseded);
        }
    }
    Ok((node, claimed))
}

/// The newest-epoch rows this member relays on its vectors (ADR-274): at most
/// [`crate::containment::MAX_RELAYED_EPOCHS`], the newest by epoch start. A cut is said once.
fn relayed_epochs(engine: &Engine) -> Vec<(kimmy_core::NodeId, kimmy_core::Epoch)> {
    static SAID: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    let (rows, cut) = engine.newest_epoch_rows(crate::containment::MAX_RELAYED_EPOCHS);
    if cut && !SAID.swap(true, std::sync::atomic::Ordering::Relaxed) {
        warn!(
            cap = crate::containment::MAX_RELAYED_EPOCHS,
            "this member holds more newest-epoch rows than it relays: the newest by epoch start \
             are sent and the rest are not (said once); a host still learns it is superseded from \
             the table of the peer it meets"
        );
    }
    rows
}

/// Believe a verified peer's claim of its epoch: within this member's clock bound, record it;
/// beyond it, or the maximum epoch, record nothing and end the contact with a line that names the
/// peer, the epoch's start and the bound (a member with a skewed clock would otherwise be
/// unreachable with no reason). Called after the peer's proof has verified, from both ends of the
/// handshake: push, replay and exchange all pass through `dial` and `accept_handshake`.
fn believe_claim(
    engine: &Engine,
    peer: kimmy_core::NodeId,
    epoch: kimmy_core::Epoch,
) -> Result<(), ProtocolError> {
    let clock = crate::containment::bound_clock_ms(
        kimmy_storage::physical_now_ms(),
        engine.logical_clock_wall_ms(),
    );
    let skew = engine.clock_bound().skew_ms;
    if !crate::containment::claim_within_bound(clock, skew, &epoch) {
        let start = epoch.start_hlc();
        warn!(
            ?peer,
            epoch_start = %start,
            bound_ms = clock.saturating_add(skew),
            "refused a verified peer's epoch: it starts beyond this member's clock bound \
             (storage.max_clock_skew_secs), so nothing was recorded and the contact ends; a member \
             whose clock is ahead cannot be reached until it is due"
        );
        return Err(ProtocolError::Release(format!(
            "the epoch the peer claims starts at {start}, beyond this member's clock bound of \
             {} ms",
            clock.saturating_add(skew)
        )));
    }
    // Recording the newer epoch of this host's own node, which a newer host's handshake brings, is
    // the intended path: the row is what the halt reads, and an equal epoch (a host dialling its
    // own address) raises nothing. A first sight of an epoch writes a row, which is a blocking
    // write on a runtime worker.
    kimmy_storage::blocking(|| engine.note_epoch(peer, epoch))
        .map_err(|e| from_storage(e, ProtocolError::Local))?;
    // A verified handshake with another node ends a fresh epoch's guard (ADR-274); a host dialling
    // its own address does not.
    if peer != engine.node_id() {
        engine.note_met_a_peer();
    }
    Ok(())
}

/// The one collection this round wants a peer's document count for, and this
/// node's own count of it — computed once by the caller so a tick contacting
/// several peers pays for that collection's scan once, not once per peer
/// (ADR-133).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DivergenceProbe {
    pub id: kimmy_core::CollectionId,
    pub mine_count: Option<u64>,
    /// This node's witnessed vector, read in the same snapshot as
    /// `mine_count` — what that count can have seen (ADR-168).
    ///
    /// The count is read once per tick, before the tick's pulls, and the
    /// peer's count is read when the probe reaches it, after them. So this
    /// node's count can predate entries the peer's already covers, and a
    /// comparison of the two on a member draining a backlog reads its own
    /// lag as a divergence. The gate judges that against this vector, not
    /// against the fresher one the round reads after its pull. `None` from a
    /// caller that did not read it, which leaves the gate as it was before
    /// ADR-168: only the peer's side is judged.
    pub mine_at: Option<VersionVector>,
}

/// Run one anti-entropy round against `peer`, pulling what this node lacks.
///
/// `probe` drives the cross-member divergence check (ADR-133): a message or
/// two is spent on it only in the branch where the round finds nothing left
/// to pull, since that is the one state a truncated sync window can fake —
/// see `kimmy_storage::divergence` for what is compared and why only that
/// branch is safe to check without flapping during ordinary catch-up.
///
/// A round with no memory of the peer: the count half of the check is gated
/// as ADR-133 first had it, on the vectors ADR-146 corrected it to — dropped
/// while the peer has not processed everything this node has — because a
/// peer can only be read as *frozen* rather than catching up across
/// contacts, and this call has seen none. The loop, which has, calls
/// [`sync_once_with`] and carries a [`PeerStalls`] between rounds — which is
/// also where a snapshot that did not fit the round is left to resume
/// (ADR-152); this call, with no memory, starts one over.
pub async fn sync_once(
    engine: &Engine,
    peer: SocketAddr,
    secret: &str,
    probe: Option<DivergenceProbe>,
) -> Result<SyncOutcome, ProtocolError> {
    sync_once_with(engine, peer, secret, probe, &mut PeerStalls::new()).await
}

/// [`sync_once`], remembering where each peer stood behind this node on the
/// contacts before this one (ADR-145).
///
/// `stalls` is read and updated in the round's own check branch, since that
/// is where the peer's vector exists: the count half of the divergence
/// check runs against a peer that is behind this node only once its
/// processed position behind this node has come back unchanged on
/// [`FROZEN_CONTACTS`] consecutive checked contacts — see
/// `divergence_probe_for` for why a moving position and a still one are
/// different facts. "Behind" is judged on the vector the peer says it has
/// processed.
pub async fn sync_once_with(
    engine: &Engine,
    peer: SocketAddr,
    secret: &str,
    probe: Option<DivergenceProbe>,
    stalls: &mut PeerStalls,
) -> Result<SyncOutcome, ProtocolError> {
    let (mut stream, their_node, their_epoch) = dial_claimed(engine, peer, secret, None).await?;
    stalls.note_peer_epoch(their_node, their_epoch);
    let outcome = sync_over(engine, &mut stream, peer, their_node, probe, stalls).await;
    close(&mut stream).await;
    outcome
}

/// How long a dialler gives its TLS close: one record out and the socket's
/// write half shut, which a live peer takes at once.
pub(crate) const CLOSE_TIMEOUT: Duration = Duration::from_millis(500);

/// End a dialled exchange in order: TLS `close_notify`, then the write half.
///
/// A connection dropped without it reaches the peer as an end with no
/// `close_notify`, which rustls reports as an error and not as the end, and
/// which the serving side logged at `WARN` as a failed peer connection, on
/// every round from every peer (0.40.0, 0.40.1). Bounded, since a peer that
/// has stopped reading must not hold a round, or a stop, up; and best effort,
/// since the exchange has already ended and nothing depends on it.
pub(crate) async fn close<S: AsyncWrite + Unpin>(stream: &mut S) {
    use tokio::io::AsyncWriteExt;
    let _ = tokio::time::timeout(CLOSE_TIMEOUT, stream.shutdown()).await;
}

/// Dial `peer`, complete TLS and the handshake, and hand back the stream and
/// the peer's proven node id. The prelude every client-side exchange shares.
pub(crate) async fn dial(
    engine: &Engine,
    peer: SocketAddr,
    secret: &str,
    members: Option<&Members>,
) -> Result<(tokio_rustls::client::TlsStream<TcpStream>, kimmy_core::NodeId), ProtocolError> {
    let (stream, their_node, _) = dial_claimed(engine, peer, secret, members).await?;
    Ok((stream, their_node))
}

/// [`dial`], and the epoch the peer proved at the handshake (ADR-274): what a round that
/// replays to the peer is bounded by.
pub(crate) async fn dial_claimed(
    engine: &Engine,
    peer: SocketAddr,
    secret: &str,
    // This member's set, from which an undecided peer is handed a report (ADR-274).
    members: Option<&Members>,
) -> Result<
    (tokio_rustls::client::TlsStream<TcpStream>, kimmy_core::NodeId, kimmy_core::Epoch),
    ProtocolError,
> {
    // `KIMMY_TEST_REFUSE_SYNC` refuses both directions: the listener drops what
    // peers dial, and this member dials nobody, because its own requests would carry
    // an echo and confirm a yield, which is what a peer that never completes a contact
    // must not do.
    if TEST_REFUSE_SYNC.load(std::sync::atomic::Ordering::SeqCst) {
        return Err(io::Error::new(
            io::ErrorKind::ConnectionRefused,
            "KIMMY_TEST_REFUSE_SYNC: this member dials no peer",
        )
        .into());
    }
    if dial_refused(|r| *r == DialRefusal::Address(peer)) {
        return Err(io::Error::new(
            io::ErrorKind::ConnectionRefused,
            "KIMMY_TEST_REFUSE_DIAL: this member dials no such peer",
        )
        .into());
    }
    let tcp =
        tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(peer)).await.map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                format!("connecting to {peer} timed out after {CONNECT_TIMEOUT:?}"),
            )
        })??;

    set_keepalive(&tcp);

    // Reuse the process-wide stateless client connector so outbound dials do not
    // generate and discard an unused self-signed server certificate per round.
    let connector = crate::tls::ClusterTls::client_connector();

    // Bounded for the same reason as the connect above, and separately from it:
    // a host that completes a TCP handshake and then says nothing leaves the
    // TLS handshake waiting, which stalls the round just as effectively as an
    // unroutable address does.
    let mut stream = tokio::time::timeout(
        CONNECT_TIMEOUT,
        connector.connect(crate::tls::ClusterTls::server_name(), tcp),
    )
    .await
    .map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            format!("TLS handshake with {peer} timed out after {CONNECT_TIMEOUT:?}"),
        )
    })?
    .map_err(|e| ProtocolError::Malformed(format!("TLS handshake with {peer}: {e}")))?;

    let binding = {
        let (_, conn) = stream.get_ref();
        crate::tls::binding(conn).map_err(ProtocolError::Malformed)?
    };

    let opened = tokio::time::timeout(
        HANDSHAKE_TIMEOUT,
        open_handshake_claimed(engine, &mut stream, secret, &binding, members),
    )
    .await
    .map_err(|_| ProtocolError::TimedOut("handshake".into()))?;
    if let Err(ProtocolError::Undecided) = opened {
        // Closed in order, so that the report is read before the end of the stream is.
        close(&mut stream).await;
    }
    let (their_node, their_epoch) = opened?;
    if dial_refused(|r| *r == DialRefusal::Node(their_node)) {
        return Err(io::Error::new(
            io::ErrorKind::ConnectionRefused,
            "KIMMY_TEST_REFUSE_DIAL: this member dials no such peer",
        )
        .into());
    }
    // A node that dials an address of its own gets its own id back. Nothing it
    // reads there is a statement about the cluster, and the catching-up marker
    // must never count it as a member reached (ADR-202).
    if their_node == engine.node_id() {
        note_self_contact(peer);
        return Err(ProtocolError::SelfContact);
    }
    Ok((stream, their_node, their_epoch))
}

/// The mistaken-restore guard's probe (ADR-274): dial `peer`, say a `Hello` that is a probe and
/// carries no epoch, and return who answered, with its answer for the guard, where a `Welcome`
/// came back whose proof verifies. Records nothing, sends nothing else, and ends there. The
/// caller bounds it with the guard's window.
pub(crate) async fn probe_answer(
    own: NodeId,
    peer: SocketAddr,
    secret: &str,
) -> Option<(NodeId, Option<Box<crate::protocol::GuardAnswer>>)> {
    let attempt = async {
        let tcp = TcpStream::connect(peer).await.ok()?;
        set_keepalive(&tcp);
        let connector = crate::tls::ClusterTls::client_connector();
        let mut stream =
            connector.connect(crate::tls::ClusterTls::server_name(), tcp).await.ok()?;
        let binding = {
            let (_, conn) = stream.get_ref();
            crate::tls::binding(conn).ok()?
        };
        let challenge = nonce(own);
        let hello = Message::Hello {
            node: own,
            nonce: challenge.clone(),
            protocol: Some(crate::protocol::PROTOCOL),
            schema: Some(crate::protocol::SCHEMA),
            epoch: None,
            probe: true,
        };
        write_frame(&mut stream, &hello).await.ok()?;
        match read_frame(&mut stream).await.ok()? {
            Message::Welcome { node, proof, protocol, guard, schema, .. }
                if protocol == Some(crate::protocol::PROTOCOL)
                    && crate::protocol::schema_fault(schema).is_none()
                    && proof_is_valid(secret, &challenge, &binding, &proof) =>
            {
                Some((node, guard))
            }
            _ => None,
        }
    };
    attempt.await
}

/// One dial of a seed that membership does not list (ADR-274), made for what its handshake alone
/// does: a member its guard holds, which has joined no membership and which nobody would
/// otherwise dial, is handed this member's report. No round runs on it, and nothing is counted or
/// backed off, whatever it ends in.
pub(crate) async fn dial_unlisted(
    engine: Arc<Engine>,
    peer: SocketAddr,
    secret: String,
    members: Members,
) {
    match dial(&engine, peer, &secret, Some(&members)).await {
        Ok((mut stream, _)) => close(&mut stream).await,
        Err(e) => debug!(%peer, error = %e, "dialled a seed that membership does not list"),
    }
}

/// A connection [`dial`] opened for a round that has not started: dialled with the
/// tick's other peers at once, and used when its peer's turn comes.
pub(crate) struct Dialled {
    stream: tokio_rustls::client::TlsStream<TcpStream>,
    their_node: kimmy_core::NodeId,
    /// The epoch the peer proved at the handshake (ADR-274).
    their_epoch: kimmy_core::Epoch,
    /// When the dial finished: how long the stream has been held is what decides
    /// whether it is trusted ([`HELD_STREAM_MAX_AGE`]).
    at: Instant,
    /// How long the dial took, which the contact's first pull is charged with as
    /// when the dial was made inside it (the next pull's estimate counts a dial).
    took: Duration,
    /// The member set it was dialled with, for a dial made again.
    members: Option<Members>,
}

impl Dialled {
    pub(crate) fn dial_took(&self) -> Duration {
        self.took
    }
}

/// [`dial`] as a task's whole body, for a tick that dials its peers together. Owns
/// what it needs, so it can run beside the loop that will use the result.
pub(crate) async fn dial_for_round(
    engine: Arc<Engine>,
    peer: SocketAddr,
    secret: String,
    members: Option<Members>,
) -> Result<Dialled, ProtocolError> {
    let started = Instant::now();
    let (stream, their_node, their_epoch) =
        dial_claimed(&engine, peer, &secret, members.as_ref()).await?;
    let at = Instant::now();
    let took = at.duration_since(started);
    Ok(Dialled { stream, their_node, their_epoch, at, took, members })
}

/// How long a dialled stream may be held before its round and still be used as it
/// is. A peer that froze, or whose host went, after the dial finished leaves a
/// stream that looks alive and answers nothing, and a round on it waits out
/// [`REQUEST_TIMEOUT`] (30 s), where a dial to the same peer fails in
/// [`CONNECT_TIMEOUT`]. Older than the bound a dial itself is given, the stream
/// is dialled again first: what the dial knew of the peer is no longer news.
pub(crate) const HELD_STREAM_MAX_AGE: Duration = CONNECT_TIMEOUT;

/// Whether a stream held idle has been ended from the far end: a read that is ready
/// at once, with the end of the stream, an error or bytes nobody asked for. A peer
/// sends nothing between rounds, so a stream that is alive has nothing to read.
///
/// **Two things that would make a dead stream read as alive, and what is done
/// about each.** (1) Tokio's co-operative budget: a task that has spent it gets
/// `Pending` from a socket read without the socket being looked at, so the poll is
/// `unconstrained`, and the task yields first, which also refills the budget.
/// (2) Tokio's readiness is cached, and learns of a close when the I/O driver
/// processes the event; the yield gives the driver its turn at the scheduler, but
/// does not promise it. A close the driver has not yet seen reads as alive, and the
/// round on that stream fails and backs off, as it would have before the stream
/// was pre-dialled.
///
/// **Why not a kernel `recv(MSG_PEEK | MSG_DONTWAIT)`**, which has no cache. It
/// would be sound here: the dial reads the server's session tickets before it reads
/// `Welcome`, so nothing unasked-for is waiting on a healthy held stream, and bytes
/// or an end on it (a `close_notify` included) do mean the peer is gone. It is not
/// used because it needs either `unsafe` (this crate has none) or a socket library's
/// `peek` on the raw socket (a dependency, added for keepalive in another change),
/// to close a gap whose cost, when it opens, is one failed round and a back-off.
/// Reading through the TLS layer needs neither.
pub(crate) async fn held_stream_is_gone<S: AsyncRead + Unpin>(stream: &mut S) -> bool {
    use std::future::Future;
    use tokio::io::AsyncReadExt;
    tokio::task::yield_now().await;
    let mut byte = [0u8; 1];
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    let mut read = std::pin::pin!(tokio::task::unconstrained(stream.read(&mut byte)));
    read.as_mut().poll(&mut cx).is_ready()
}

/// [`sync_once_with`] over a connection dialled earlier in the tick. It waited for
/// the rounds ahead of it. If the peer ended it meanwhile (it restarted, or its
/// side went away), or it has been held longer than [`HELD_STREAM_MAX_AGE`], it is
/// dialled once more, here, before the round: a peer that is up is not recorded
/// as having failed for a connection that was only old, and one that froze while
/// the stream waited costs a dial's bound and not a request's. A dial that fails
/// after that is the round's failure, as for any dial.
pub(crate) async fn sync_once_dialled(
    engine: &Engine,
    peer: SocketAddr,
    secret: &str,
    probe: Option<DivergenceProbe>,
    stalls: &mut PeerStalls,
    dialled: Dialled,
) -> Result<SyncOutcome, ProtocolError> {
    sync_once_dialled_within(engine, peer, secret, probe, stalls, dialled, HELD_STREAM_MAX_AGE)
        .await
}

/// [`sync_once_dialled`] with `max_age` for [`HELD_STREAM_MAX_AGE`], for a test that
/// cannot hold a stream for five seconds.
async fn sync_once_dialled_within(
    engine: &Engine,
    peer: SocketAddr,
    secret: &str,
    probe: Option<DivergenceProbe>,
    stalls: &mut PeerStalls,
    dialled: Dialled,
    max_age: Duration,
) -> Result<SyncOutcome, ProtocolError> {
    let Dialled { mut stream, mut their_node, mut their_epoch, at, members, .. } = dialled;
    let old = at.elapsed() > max_age;
    if old || held_stream_is_gone(&mut stream).await {
        debug!(%peer, old, "a connection dialled for this tick is not used as it is; dialling again");
        close(&mut stream).await;
        (stream, their_node, their_epoch) =
            dial_claimed(engine, peer, secret, members.as_ref()).await?;
    }
    stalls.note_peer_epoch(their_node, their_epoch);
    let outcome = sync_over(engine, &mut stream, peer, their_node, probe, stalls).await;
    close(&mut stream).await;
    outcome
}

/// Metadata captured by [`sync_over_within_tracked`] to decide whether the
/// underlying connection is still in step and safe to keep in a peer pool.
pub(crate) struct SyncOverMeta {
    /// `true` iff the round succeeded, stayed in wire step (no
    /// `ReplayServed::OutOfStep`), and did not exceed `STREAM_REUSE_WITHIN`.
    pub(crate) stream_reusable: bool,
    /// `true` once any reply frame was decoded from the peer in this call.
    /// `false` means the stream failed on the very first `AskVersions` write or
    /// `Vectors` read before any round side effect occurred.
    pub(crate) heard_any: bool,
    /// When the peer last spoke on this stream.
    pub(crate) last_heard: Instant,
}

/// Decide whether a completed round's stream may be returned to a
/// [`crate::pool::PeerStreamPool`], closing it cleanly with TLS `close_notify`
/// whenever it is not kept.
#[allow(clippy::too_many_arguments)]
async fn finish_pooled_stream(
    engine: &Engine,
    mut stream: tokio_rustls::client::TlsStream<TcpStream>,
    peer: SocketAddr,
    their_node: kimmy_core::NodeId,
    their_epoch: kimmy_core::Epoch,
    outcome: &Result<SyncOutcome, ProtocolError>,
    meta: &SyncOverMeta,
    idle_ttl: Duration,
) -> Option<crate::pool::PooledPeerStream> {
    let idle_elapsed = meta.last_heard.elapsed();
    let keep = outcome.is_ok()
        && meta.stream_reusable
        && !engine.is_stopping()
        && engine.halted().is_none()
        && !sync_refused()
        && !peer_dial_refused(peer, their_node)
        && peer_epoch_current(engine, their_node, their_epoch)
        && idle_elapsed < idle_ttl;
    if keep {
        let last_used = tokio::time::Instant::now()
            .checked_sub(idle_elapsed)
            .unwrap_or_else(tokio::time::Instant::now);
        Some(crate::pool::PooledPeerStream { stream, their_node, their_epoch, last_used })
    } else {
        close(&mut stream).await;
        None
    }
}

/// [`sync_once_dialled`] variant that returns the stream for pooling when the
/// round succeeds cleanly and remains in step.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn sync_once_dialled_pooled(
    engine: &Engine,
    peer: SocketAddr,
    secret: &str,
    probe: Option<DivergenceProbe>,
    stalls: &mut PeerStalls,
    dialled: Dialled,
    idle_ttl: Duration,
) -> (Result<SyncOutcome, ProtocolError>, Option<crate::pool::PooledPeerStream>) {
    let Dialled { mut stream, mut their_node, mut their_epoch, at, members, .. } = dialled;
    let old = at.elapsed() > HELD_STREAM_MAX_AGE;
    if old
        || sync_refused()
        || peer_dial_refused(peer, their_node)
        || !peer_epoch_current(engine, their_node, their_epoch)
        || held_stream_is_gone(&mut stream).await
    {
        debug!(%peer, old, "a connection dialled for this tick is not used as it is; dialling again");
        close(&mut stream).await;
        match dial_claimed(engine, peer, secret, members.as_ref()).await {
            Ok((s, n, e)) => {
                stream = s;
                their_node = n;
                their_epoch = e;
            }
            Err(e) => return (Err(e), None),
        }
    }
    stalls.note_peer_epoch(their_node, their_epoch);
    let (outcome, meta) = sync_over_within_tracked(
        engine,
        &mut stream,
        peer,
        their_node,
        probe,
        stalls,
        REQUEST_TIMEOUT,
    )
    .await;
    let reusable = finish_pooled_stream(
        engine,
        stream,
        peer,
        their_node,
        their_epoch,
        &outcome,
        &meta,
        idle_ttl,
    )
    .await;
    (outcome, reusable)
}

/// Run one anti-entropy round, reusing `pooled` when it is fresh, unrefused,
/// and live, and returning the stream for pooling if it finishes cleanly and in
/// step.
///
/// If a **reused** stream fails on the very first `AskVersions` write or
/// `Vectors` read (before any round side effect) with `Closed` or `Io(_)`, it
/// is closed and retried **once** on a fresh `dial_claimed` without penalizing
/// `PeerHealth`. Fresh dial failures and mid-round failures are never retried.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn sync_once_pooled(
    engine: &Engine,
    peer: SocketAddr,
    secret: &str,
    members: Option<&Members>,
    probe: Option<DivergenceProbe>,
    stalls: &mut PeerStalls,
    pooled: Option<crate::pool::PooledPeerStream>,
    idle_ttl: Duration,
) -> (Result<SyncOutcome, ProtocolError>, Option<crate::pool::PooledPeerStream>) {
    if let Some(mut entry) = pooled {
        let usable = !sync_refused()
            && !peer_dial_refused(peer, entry.their_node)
            && peer_epoch_current(engine, entry.their_node, entry.their_epoch)
            && entry.last_used.elapsed() < idle_ttl
            && !held_stream_is_gone(&mut entry.stream).await;
        if usable {
            stalls.note_peer_epoch(entry.their_node, entry.their_epoch);
            let (outcome, meta) = sync_over_within_tracked(
                engine,
                &mut entry.stream,
                peer,
                entry.their_node,
                probe.clone(),
                stalls,
                REQUEST_TIMEOUT,
            )
            .await;
            if !meta.heard_any
                && matches!(outcome, Err(ProtocolError::Closed | ProtocolError::Io(_)))
            {
                debug!(
                    %peer,
                    "reused pooled stream closed before first reply; retrying once on a fresh dial"
                );
                // Undo the pre-exchange `reached` mark so if the retry dial
                // fails, `stalls.round_ended` observes the same state as a
                // fresh dial.
                stalls.round.reached = None;
                drop(entry);
            } else {
                let reusable = finish_pooled_stream(
                    engine,
                    entry.stream,
                    peer,
                    entry.their_node,
                    entry.their_epoch,
                    &outcome,
                    &meta,
                    idle_ttl,
                )
                .await;
                return (outcome, reusable);
            }
        } else {
            debug!(%peer, "pooled peer stream is stale, refused, or closed; closing and dialling fresh");
            close(&mut entry.stream).await;
        }
    }

    let (mut stream, their_node, their_epoch) =
        match dial_claimed(engine, peer, secret, members).await {
            Ok(dialled) => dialled,
            Err(e) => return (Err(e), None),
        };
    stalls.note_peer_epoch(their_node, their_epoch);
    let (outcome, meta) = sync_over_within_tracked(
        engine,
        &mut stream,
        peer,
        their_node,
        probe,
        stalls,
        REQUEST_TIMEOUT,
    )
    .await;
    let reusable = finish_pooled_stream(
        engine,
        stream,
        peer,
        their_node,
        their_epoch,
        &outcome,
        &meta,
        idle_ttl,
    )
    .await;
    (outcome, reusable)
}

/// Say, once per process, that a contact was with a node that has this node's id.
///
/// Two things look the same from here: a seed that names **this** node by an
/// address it does not bind (a wildcard bind reached by a loopback or service
/// address), and **another host** started from a copy of this node's data
/// directory, which holds the same node id. Neither is a peer, and both are ended
/// at the handshake; the line names the address, so the operator can tell which.
fn note_self_contact(peer: impl std::fmt::Display) {
    static SAID: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    if !SAID.swap(true, std::sync::atomic::Ordering::Relaxed) {
        info!(
            %peer,
            "a connection reached a node with this node's own id, and is ended; it is not a \
             peer. If that address is one of this node's own, a seed names it by an address it \
             does not bind; if it is another host, that host was started from a copy of this \
             node's data directory and must be given its own"
        );
    }
}

/// The body of [`sync_once`], over a connection [`dial`] opened: one round,
/// bounded by [`REQUEST_TIMEOUT`] on the time it spends outside this node's
/// own applies (ADR-177).
async fn sync_over<S>(
    engine: &Engine,
    stream: S,
    peer: SocketAddr,
    their_node: kimmy_core::NodeId,
    probe: Option<DivergenceProbe>,
    stalls: &mut PeerStalls,
) -> Result<SyncOutcome, ProtocolError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    sync_over_within(engine, stream, peer, their_node, probe, stalls, REQUEST_TIMEOUT).await
}

/// Whether the round under way is to be followed, on its connection, by another pass, and if so
/// the contact is marked to go on.
///
/// It is where this round's own replay stopped on `stopped_behind`, an entry behind an event this
/// member held parked, and the round's pull has released that event: the entries from there on are
/// the replay's to bring, where this member's own later writes stand above them, so without another
/// pass the member would hold the event without them until another contact (ADR-148). Not where
/// the entry is no further on than the one the contact last went on for, not on a connection that
/// has been quiet too long, and not past the round's deadline.
fn goes_on(
    engine: &Engine,
    stalls: &mut PeerStalls,
    stopped_behind: Option<kimmy_core::Stamp>,
    snapshot_deadline: Instant,
    clock: &RoundClock,
) -> Result<bool, ProtocolError> {
    let Some(at) = stopped_behind else {
        return Ok(false);
    };
    // The contact's own guard, which rests on no clock: each pass goes on from further on.
    if stalls.gone_on_for.is_some_and(|last| at <= last) {
        return Ok(false);
    }
    if clock.quiet_too_long() {
        return Ok(false);
    }
    if Instant::now() >= snapshot_deadline {
        return Ok(false);
    }
    let still_behind = kimmy_storage::blocking(|| engine.stands_behind_a_parked_event(&at))
        .map_err(|e| ProtocolError::Local(e.to_string()))?;
    if still_behind {
        return Ok(false);
    }
    stalls.gone_on_for = Some(at);
    stalls.goes_on = true;
    Ok(true)
}

/// One contact's outcome from two passes on its connection. What a pass did adds up; where the
/// contact stands is the later pass's to say. A later pass the peer could not serve, set aside as
/// `horizon_deferred`, adds nothing: the contact did pull, and is not reported deferred.
///
/// Both sides name every field, so a new one has to be given its rule here.
fn join_passes(earlier: SyncOutcome, later: SyncOutcome) -> SyncOutcome {
    if later.horizon_deferred {
        return earlier;
    }
    let SyncOutcome {
        applied,
        superseded,
        ddl,
        ddl_held,
        unknown_collection,
        unknown,
        ddl_refused,
        ddl_declined,
        refused_at,
        deferred,
        purge_pending,
        purge_pending_at,
        parked_stop,
        parked_stop_at,
        clock_refused,
        clock_refused_at,
        peer: _,
        behind_ms: _,
        lag_ms: _,
        exhausted: _,
        divergent: _,
        count_probe: _,
        count_probe_deferred: _,
        digest: _,
        definitions: _,
        truncated: _,
        partial,
        advanced,
        coverage_raised,
        repairing,
        count_repair,
        peer_catching_up: _,
        horizon_deferred: _,
        pull_set_aside: _,
        writer_wait,
    } = earlier;
    SyncOutcome {
        applied: applied + later.applied,
        superseded: superseded + later.superseded,
        ddl: ddl + later.ddl,
        ddl_held: ddl_held + later.ddl_held,
        unknown_collection: unknown_collection + later.unknown_collection,
        unknown: unknown.or(later.unknown),
        ddl_refused: ddl_refused + later.ddl_refused,
        ddl_declined: ddl_declined + later.ddl_declined,
        refused_at: refused_at.into_iter().chain(later.refused_at).collect(),
        deferred: deferred + later.deferred,
        purge_pending: purge_pending + later.purge_pending,
        purge_pending_at: purge_pending_at.or(later.purge_pending_at),
        parked_stop: parked_stop + later.parked_stop,
        parked_stop_at: parked_stop_at.or(later.parked_stop_at),
        clock_refused: clock_refused + later.clock_refused,
        clock_refused_at: clock_refused_at.or(later.clock_refused_at),
        peer: later.peer,
        behind_ms: later.behind_ms,
        lag_ms: later.lag_ms,
        exhausted: later.exhausted,
        divergent: later.divergent,
        count_probe: later.count_probe,
        count_probe_deferred: later.count_probe_deferred,
        digest: later.digest,
        definitions: later.definitions,
        truncated: later.truncated,
        partial: partial || later.partial,
        advanced: advanced || later.advanced,
        coverage_raised: coverage_raised || later.coverage_raised,
        repairing: repairing || later.repairing,
        count_repair: count_repair || later.count_repair,
        peer_catching_up: later.peer_catching_up,
        horizon_deferred: later.horizon_deferred,
        // As with a later pass that was set aside whole: an earlier one of the contact did pull.
        pull_set_aside: false,
        writer_wait: writer_wait + later.writer_wait,
    }
}

/// [`sync_over`] with `limit` for [`REQUEST_TIMEOUT`], for a test that cannot
/// wait thirty seconds.
async fn sync_over_within<S>(
    engine: &Engine,
    stream: S,
    peer: SocketAddr,
    their_node: kimmy_core::NodeId,
    probe: Option<DivergenceProbe>,
    stalls: &mut PeerStalls,
    limit: Duration,
) -> Result<SyncOutcome, ProtocolError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    sync_over_within_tracked(engine, stream, peer, their_node, probe, stalls, limit).await.0
}

/// [`sync_over_within`], also reporting [`SyncOverMeta`] so pooled callers know
/// whether the stream stayed in wire step and fresh enough to reuse.
async fn sync_over_within_tracked<S>(
    engine: &Engine,
    stream: S,
    peer: SocketAddr,
    their_node: kimmy_core::NodeId,
    probe: Option<DivergenceProbe>,
    stalls: &mut PeerStalls,
    limit: Duration,
) -> (Result<SyncOutcome, ProtocolError>, SyncOverMeta)
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    sync_over_within_tracked_clock(
        engine,
        stream,
        peer,
        their_node,
        probe,
        stalls,
        limit,
        RoundClock::default(),
    )
    .await
}

/// [`sync_over_within_tracked`] with an explicit [`RoundClock`] (for tests that
/// shorten `reuse_within`).
#[allow(clippy::too_many_arguments)]
async fn sync_over_within_tracked_clock<S>(
    engine: &Engine,
    mut stream: S,
    peer: SocketAddr,
    their_node: kimmy_core::NodeId,
    probe: Option<DivergenceProbe>,
    stalls: &mut PeerStalls,
    limit: Duration,
    clock: RoundClock,
) -> (Result<SyncOutcome, ProtocolError>, SyncOverMeta)
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // What a snapshot pull checks between pages (ADR-152): the round's limit
    // less the reserve, in wall time, applies included. It is what ends a
    // snapshot round on a page boundary, and what bounds one round's hold on
    // the tick; the deadline below, which excludes this node's applies
    // (ADR-177), judges only the peer and would not.
    let snapshot_deadline = Instant::now() + limit.saturating_sub(SNAPSHOT_PAGE_RESERVE);
    // One contact: a round, and while a round is marked to go on, another on the same
    // connection (`goes_on`), all in the one exchange budget.
    let contact = async {
        stalls.goes_on = false;
        stalls.gone_on_for = None;
        let mut joined = sync_round(
            engine,
            &mut stream,
            peer,
            their_node,
            probe.clone(),
            stalls,
            snapshot_deadline,
            &clock,
        )
        .await?;
        while std::mem::take(&mut stalls.goes_on) {
            // The reached list keeps one pass's entry, the last served one's: a deferred pass
            // clears it, so the earlier pass's is put back then, and a contact that fails drops it
            // whole. The other reads stay where they are and a later pass's follow them, as two
            // contacts' would: nothing a cancelled pass could take with it is held here.
            let reached = std::mem::take(&mut stalls.reached_candidates);
            let later = sync_round(
                engine,
                &mut stream,
                peer,
                their_node,
                probe.clone(),
                stalls,
                snapshot_deadline,
                &clock,
            )
            .await?;
            let deferred = later.horizon_deferred || later.pull_set_aside;
            joined = join_passes(joined, later);
            if deferred {
                stalls.reached_candidates = reached;
                break;
            }
        }
        Ok::<SyncOutcome, ProtocolError>(joined)
    };
    let result = match within_exchange_budget(limit, &clock, contact).await {
        Some(res) => res,
        None => Err(ProtocolError::TimedOut("sync round".into())),
    };
    let stream_reusable = result.is_ok() && clock.stream_in_step() && !clock.quiet_too_long();
    let meta = SyncOverMeta {
        stream_reusable,
        heard_any: clock.heard_any(),
        last_heard: clock.last_heard(),
    };
    (result, meta)
}

/// Ask `peer` what it holds of this member's own origin above the replay floor
/// (the lowest position any start since the last complete replay saw at open), and
/// read it (ADR-202).
///
/// **Why it is needed.** A member that lost writes it made (a volume restored
/// from a backup, a crash under `coalesced` durability that a peer had already
/// pulled from) writes again at start (the root user, its topology record), at
/// a stamp above the lost ones. A version vector keeps only the highest stamp per
/// origin, so this member's vector then says it holds everything of its own
/// origin the peer has, and no ordinary pull serves the lost entries again.
///
/// **What it proves.** An entry of this member's origin above the position at
/// open that its own oplog does not hold is a write this member made and no
/// longer holds. That is exact: this run's own writes are in the oplog before
/// any peer can be served them, so a plain restart finds nothing. Any such
/// entry marks the member `restored` before it is applied. Every stamp read,
/// whether or not it is lost, moves the local clock past itself, so a write made
/// from here on is stamped above it even if the wall clock is behind.
///
/// **Bounded and resumable.** It goes on page by page until the peer's answer is
/// exhausted or the round's page budget is spent, remembering how far it got.
/// A peer's `BeyondHorizon` answer is **not** an answer: the peer cannot tell
/// what it holds of this origin from where the replay asks, and no snapshot
/// follows for that reason. The replay stays owed by that peer, is reported once,
/// and asks again next round from a position that has moved on with the peers'
/// retention.
#[allow(clippy::too_many_arguments)]
async fn replay_own_origin<S>(
    engine: &Engine,
    stream: &mut S,
    peer: SocketAddr,
    their_node: kimmy_core::NodeId,
    theirs: &VersionVector,
    catch_up: &crate::catchup::CatchUp,
    deadline: Instant,
    clock: &RoundClock,
) -> Result<(), ProtocolError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    replay_own_origin_at(
        engine,
        stream,
        peer,
        their_node,
        theirs,
        catch_up,
        deadline,
        clock,
        std::time::Instant::now(),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn replay_own_origin_at<S>(
    engine: &Engine,
    stream: &mut S,
    peer: SocketAddr,
    their_node: kimmy_core::NodeId,
    theirs: &VersionVector,
    catch_up: &crate::catchup::CatchUp,
    deadline: Instant,
    clock: &RoundClock,
    now: std::time::Instant,
) -> Result<(), ProtocolError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let me = engine.node_id();
    let mut from = catch_up.replay_from(their_node, me);
    // Asked whatever `theirs` says: the peer may have been given more of this member's writes since it said that. One that
    // holds nothing more says so without a walk.
    let mut limit = MAX_BATCH;
    loop {
        // Everything of every other origin is "held", so the peer's walk passes
        // over it and serves only this node's entries after `from`: by node across
        // epochs (the lost writes sit in the epochs before this one), each epoch
        // held to where `from` leaves it in stamp order.
        let mut held = theirs.clone();
        for (origin, _) in theirs.iter().filter(|(origin, _)| origin.node == me) {
            held.insert(origin, replay_held_at(origin, from));
        }
        write_frame(
            stream,
            &Message::AskEntries {
                from: from.hlc,
                limit,
                held: Some(held),
                marked: Vec::new(),
                partial: false,
            },
        )
        .await?;
        let entries = match read_frame(stream).await? {
            Message::Entries { entries, exhausted, scanned_to, .. } => {
                (entries, exhausted, scanned_to)
            }
            Message::BatchTooLarge { fits } if fits > 0 && fits < limit => {
                limit = fits;
                continue;
            }
            Message::BeyondHorizon {} => {
                match catch_up.replay_beyond_horizon(their_node, now) {
                    crate::catchup::Horizon::First => warn!(
                        %peer,
                        "the peer cannot serve the oplog this member's replay asks from (it was \
                         collected, or the peer holds that history only as a snapshot's state), \
                         so it cannot say what it holds of this member's own origin; the replay \
                         stays owed and asks again next round"
                    ),
                    crate::catchup::Horizon::Again => {}
                    crate::catchup::Horizon::PlanStatePull => warn!(
                        %peer,
                        "the peer has answered this member's replay with a horizon for the whole \
                         catch-up wait; the peer stays owing and a whole-database snapshot pull \
                         from it is planned to answer the replay"
                    ),
                }
                return Ok(());
            }
            Message::Fault(reason) => return Err(ProtocolError::Fault(reason)),
            other => {
                return Err(ProtocolError::Malformed(format!(
                    "expected Entries for a replay of this member's origin, got {other:?}"
                )));
            }
        };
        clock.heard_now();
        let (entries, exhausted, scanned_to) = entries;
        // A page that is not the end was cut after its last row, which can be another member's: one that landed there since
        // `theirs` was told. Where that row ties with a write of this member's that sorts after it, the write is still to come.
        let scanned_to = match entries.last() {
            Some(last) => replay_position_through(last.stamp, me),
            None => crate::catchup::replay_after(scanned_to, me),
        };
        match replay_apply(
            engine,
            catch_up,
            &peer,
            their_node,
            from,
            entries,
            scanned_to,
            exhausted,
            Via::Outbound,
        )? {
            ReplayPage::Stalled(_) => {
                // Something these entries wait for is not here yet (a collection, a
                // purge, a due clock, or the parked event they stand behind, in
                // position): the ordinary machinery brings it, and the replay goes on
                // from where it was.
                return Ok(());
            }
            ReplayPage::Done { .. } => return Ok(()),
            ReplayPage::Advanced { next } => from = next,
            // An empty page that is not the end: the walk was cut where it
            // stopped, and the replay goes on from there if that moved.
            ReplayPage::Empty { next } if next > from => from = next,
            ReplayPage::Empty { .. } => return Ok(()),
        }
        // The replay stays owed and asks again next round, from where the cursor is;
        // after a long apply it does not send on a connection that may be gone.
        if Instant::now() >= deadline || clock.quiet_too_long() {
            return Ok(());
        }
    }
}

/// Where a replay cursor leaves `origin`, an epoch of the cursor's node, as a position a
/// walk's `held` names: the walk serves that origin's entries above it. An epoch at or before
/// the cursor's has been read through the cursor's HLC; one after it has not yet been read at
/// that HLC (its entry there sorts after the cursor), so it is held to the HLC before. The same
/// rule as `coverage_up_to` for a window that ends `Through` the cursor.
pub(crate) fn replay_held_at(origin: kimmy_core::Origin, cursor: kimmy_core::Stamp) -> Hlc {
    if origin.epoch <= cursor.epoch { cursor.hlc } else { cursor.hlc.predecessor() }
}

/// The replay position of `node` after a walk that examined every row through `p`, the
/// last row it examined (a row of any node): `p` itself when it is `node`'s; for a row of a
/// node that sorts before `node`, the HLC before `p`'s with the largest epoch, since none of
/// `node`'s rows at `p`'s HLC was examined; for one that sorts after, `p`'s HLC with the
/// largest epoch, since all of them were.
pub(crate) fn replay_position_through(
    p: kimmy_core::Stamp,
    node: kimmy_core::NodeId,
) -> kimmy_core::Stamp {
    match p.node.cmp(&node) {
        std::cmp::Ordering::Equal => p,
        std::cmp::Ordering::Less => crate::catchup::replay_after(p.hlc.predecessor(), node),
        std::cmp::Ordering::Greater => crate::catchup::replay_after(p.hlc, node),
    }
}

/// Whether `vector` names an entry of `cursor`'s node after the cursor, in any epoch.
pub(crate) fn holds_after(vector: &VersionVector, cursor: kimmy_core::Stamp) -> bool {
    vector
        .iter()
        .any(|(origin, hlc)| origin.node == cursor.node && hlc > replay_held_at(origin, cursor))
}

/// What applying one page of a replay came to.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ReplayPage {
    /// The page named something this member must first receive by the ordinary
    /// pull: nothing was advanced, and nothing is answered.
    Stalled(crate::protocol::ReplayStall),
    /// The replay reached the end of what the peer holds: it is answered.
    Done { next: kimmy_core::Stamp },
    /// More may follow, after `next`.
    Advanced { next: kimmy_core::Stamp },
    /// No entry of this member's origin in the page, and not the end.
    Empty { next: kimmy_core::Stamp },
}

/// What a page that did not stop has read behind a parked write: through its last entry, or, with
/// no entry and more to come, through where its walk reached. An end with no entry adds nothing.
fn record_page_read(
    catch_up: &crate::catchup::CatchUp,
    peer: kimmy_core::NodeId,
    from: kimmy_core::Stamp,
    own: &[kimmy_core::OplogEntry],
    scanned_to: kimmy_core::Stamp,
    exhausted: bool,
) {
    let through = match own.last() {
        Some(last) => last.stamp,
        None if !exhausted => scanned_to,
        None => return,
    };
    if let Some(read) = Vouch::new(from, Through::To(through)) {
        catch_up.behind.read_behind(peer, read);
    }
}

/// The spans a pull would name, cut below the lowest parked write of this member's own that
/// `peer` does not vouch for: a mark at or above it is not asked of this peer. The list of marks is
/// cut with the span, since the record of what was asked is compared with it, and a mark that comes
/// back once the peer vouches then counts as added. Nothing changes where nothing of this member's
/// own is parked.
type MarkedSpans = Vec<(kimmy_storage::MarkedRange, Vec<Hlc>)>;

fn without_what_is_not_vouched(
    engine: &Engine,
    catch_up: Option<&crate::catchup::CatchUp>,
    peer: NodeId,
    spans: MarkedSpans,
) -> Result<(MarkedSpans, Vec<kimmy_core::Stamp>), ProtocolError> {
    let own = engine.origin();
    let parked = kimmy_storage::blocking(|| engine.own_parked_events())
        .map_err(|e| from_storage(e, ProtocolError::Malformed))?;
    let unvouched: Vec<kimmy_core::Stamp> = parked
        .iter()
        .copied()
        .filter(|at| !catch_up.is_some_and(|catch_up| catch_up.behind.vouches(peer, at)))
        .collect();
    if !spans.iter().any(|(span, _)| span.origin == own) {
        return Ok((spans, unvouched));
    }
    let Some(lowest) = unvouched.iter().min().map(|at| at.hlc) else {
        return Ok((spans, unvouched));
    };
    let filtered = spans
        .into_iter()
        .filter_map(|(span, mut marks)| {
            if span.origin != own {
                return Some((span, marks));
            }
            marks.retain(|mark| *mark < lowest);
            let through = *marks.last()?;
            Some((kimmy_storage::MarkedRange { through, ..span }, marks))
        })
        .collect();
    Ok((filtered, unvouched))
}

/// Apply what is kept of each peer's replay pages, where its first entry no longer stands behind
/// an event held parked, by the function that applies a page: whatever released the event, and
/// whether or not the replay is still armed. **It fails nothing of its caller's:** what is not
/// applied stays kept, to be tried again at the next of these points, and why is logged, counted
/// and named by the periodic line.
pub(crate) fn apply_kept(engine: &Engine, catch_up: &crate::catchup::CatchUp) {
    if catch_up.behind.nothing_kept() {
        return;
    }
    for (peer, first) in catch_up.behind.kept_firsts() {
        match kimmy_storage::blocking(|| engine.stands_behind_a_parked_event(&first)) {
            Ok(false) => {}
            Ok(true) => continue,
            Err(e) => {
                warn!(error = %e, "could not read whether what is kept may be applied");
                continue;
            }
        }
        // Counted as any apply, and not asked whether the replay is armed: turned away, what is
        // kept would read as applied.
        let Some(_applying) = catch_up.replay_applying(false) else { continue };
        let Some(mut kept) = catch_up.behind.take(peer) else { continue };
        let applied = apply_replay_page(
            engine,
            catch_up,
            &peer,
            peer,
            kept.from,
            kept.entries(),
            kept.scanned_to,
            kept.exhausted,
            kept.via,
            PageIs::Kept,
        );
        // A stop has put back what it did not take. An error leaves all of it kept.
        if let Err(e) = applied {
            let local = !matches!(e, ProtocolError::Malformed(_));
            let result =
                if local { ReplayResult::KeptFailedLocal } else { ReplayResult::KeptFailedEntry };
            replay_counters().bump(kept.via, result);
            warn!(
                %peer,
                entries = kept.len(),
                error = %e,
                local,
                "what is kept of this peer's replay, behind a write of this member's own, could \
                 not be applied; it stays kept and is tried again"
            );
            kept.last_try = Some(LastTry::Failed { local, error: e.to_string() });
            catch_up.behind.put_back(peer, kept);
        }
    }
}

/// Which way a replay page travelled, for the counters and the log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Via {
    Outbound,
    Inbound,
}

/// Apply one page of the entries a peer holds of this member's own origin: the
/// body both the replay this member asks for and the one a peer serves it share
/// (ADR-212's addendum), so there is one behaviour to prove.
///
/// **Every served entry of this member's own that it has no oplog row for is applied;
/// only some prove that it lost them.** Its own retention removes rows too, and an ask
/// whose position was cut before a pass, or one that reaches below what an earlier pass
/// removed, is served such entries. One proves a loss only where it lies above what
/// retention has removed of its origin ([`Engine::oplog_collected`]). That record is
/// read **after** the lookups: a pass removes rows and raises it in one transaction and
/// it only rises, so it covers every row a lookup missed because a pass had taken it.
///
/// **It finishes only on `exhausted`.** An empty page that is not the end (a
/// walk cut by a budget, a batch cut to fit a frame) says nothing about what
/// lies beyond it, so it never answers the replay: it can only move the cursor to
/// where the peer's walk reached.
#[allow(clippy::too_many_arguments)]
pub(crate) fn replay_apply(
    engine: &Engine,
    catch_up: &crate::catchup::CatchUp,
    peer: &dyn std::fmt::Display,
    their_node: kimmy_core::NodeId,
    from: kimmy_core::Stamp,
    entries: Vec<kimmy_core::OplogEntry>,
    scanned_to: kimmy_core::Stamp,
    exhausted: bool,
    via: Via,
) -> Result<ReplayPage, ProtocolError> {
    #[cfg(test)]
    if let Some(hook) = TEST_BEFORE_REPLAY_APPLY.with(|slot| slot.borrow_mut().take()) {
        hook();
    }
    // First, and in one hold with the look at whether the replay is armed: while the page is in
    // hand no rule clears this member and the replay does not settle. A page that finds the replay
    // over applies nothing, and nothing is answered.
    let Some(_applying) = catch_up.replay_applying(true) else {
        return Ok(ReplayPage::Done { next: from });
    };
    apply_replay_page(
        engine,
        catch_up,
        peer,
        their_node,
        from,
        entries,
        scanned_to,
        exhausted,
        via,
        PageIs::Served,
    )
}

/// Where a page handed to [`apply_replay_page`] comes from, which says what is kept of it when it
/// stops.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PageIs {
    /// A peer has just served it: kept from where it stopped only where that is behind a parked
    /// event.
    Served,
    /// It was kept: what is not applied is kept again, whatever stopped it.
    Kept,
}

/// The body of [`replay_apply`], under the guard its caller holds.
#[allow(clippy::too_many_arguments)]
fn apply_replay_page(
    engine: &Engine,
    catch_up: &crate::catchup::CatchUp,
    peer: &dyn std::fmt::Display,
    their_node: kimmy_core::NodeId,
    from: kimmy_core::Stamp,
    entries: Vec<kimmy_core::OplogEntry>,
    scanned_to: kimmy_core::Stamp,
    exhausted: bool,
    via: Via,
    page_is: PageIs,
) -> Result<ReplayPage, ProtocolError> {
    let me = engine.node_id();
    // After `from` in stamp order: an entry of another epoch at `from`'s HLC is after it.
    let own: Vec<_> =
        entries.into_iter().filter(|entry| entry.stamp.node == me && entry.stamp > from).collect();
    for entry in &own {
        engine.advance_clock_past(&entry.stamp);
    }
    let missing: Vec<_> = kimmy_storage::blocking(|| {
        #[cfg(test)]
        if let Some(hook) = TEST_BEFORE_REPLAY_LOOKUPS.with(std::cell::Cell::take) {
            hook(engine);
        }
        own.iter()
            .map(|entry| engine.has_oplog_entry(&entry.stamp).map(|held| (entry, held)))
            .collect::<Result<Vec<_>, _>>()
    })
    .map_err(|e| ProtocolError::Local(e.to_string()))?
    .into_iter()
    .filter(|(_, held)| !held)
    .map(|(entry, _)| entry.clone())
    .collect();
    if !missing.is_empty() {
        // After the lookups, never before them (see above).
        let removed = kimmy_storage::blocking(|| engine.oplog_collected())
            .map_err(|e| ProtocolError::Local(e.to_string()))?;
        let proof: Vec<_> = missing
            .iter()
            .filter(|entry| entry.stamp.hlc > removed.get(entry.stamp.origin()))
            .map(|entry| entry.stamp.hlc)
            .collect();
        if let Some(lost_max) = proof.iter().copied().max() {
            // Said once for each peer in an armed episode, the first page that shows it, and
            // not once for every page of a long replay (the same line for the outbound and
            // the inbound way); what each later page did is counted, and the end is said.
            if catch_up.replay_first_loss_from(their_node) {
                warn!(
                    %peer,
                    entries = proof.len(),
                    "the peer holds writes this member made and no longer holds; it is marked \
                     restored until it has caught up, and reads them back"
                );
            } else {
                debug!(%peer, entries = proof.len(), "another page of writes this member lost");
            }
            catch_up
                .mark_proven(
                    crate::facts::CatchUpReason::Restored,
                    their_node,
                    lost_max,
                    std::time::Instant::now(),
                )
                .map_err(|e| {
                    ProtocolError::Local(format!("writing the catching-up marker: {e}"))
                })?;
        } else {
            debug!(
                %peer,
                entries = missing.len(),
                "entries of this member's own that its retention removed: they prove no loss"
            );
        }
        #[cfg(test)]
        if let Some(hook) = TEST_BEFORE_REPLAY_BATCH.with(|slot| slot.borrow_mut().take()) {
            hook();
        }
        // The parked writes of this member's own before the batch, and after it: one that is
        // there only after is a park this batch made. A read that fails ahead of the batch
        // applies nothing.
        let parked_before = kimmy_storage::blocking(|| engine.own_parked_events())
            .map_err(|e| ProtocolError::Local(e.to_string()))?;
        let batch = kimmy_storage::blocking(|| engine.apply_batch(&missing));
        #[cfg(test)]
        if batch.is_ok()
            && let Some(hook) = TEST_AFTER_REPLAY_BATCH.with(|slot| slot.borrow_mut().take())
        {
            hook();
        }
        // Read whether the batch succeeded or failed. One that fails here is taken as a new park:
        // where there was none, the next tick's read lowers what was raised.
        let parked_after = kimmy_storage::blocking(|| engine.own_parked_events());
        let new_park = match &parked_after {
            Ok(after) => after.iter().any(|at| !parked_before.contains(at)),
            Err(_) => true,
        };
        // What the page vouches for and what is kept of it are recorded first: neither is lost
        // to a mark that cannot be written.
        let stalled = match &batch {
            Ok(outcome) if outcome.stopped() => {
                // Whatever stopped the batch, the page is not done: the replay asks for it
                // again. The stall names the cause (a clock stop applies once the entry is
                // due). A page is counted when it is first stopped: what is kept of it is
                // tried again and again, and no try counts it once more.
                if page_is == PageIs::Served {
                    replay_counters().bump(via, ReplayResult::Stalled);
                }
                let why = if outcome.unknown.is_some() {
                    crate::protocol::ReplayStall::UnknownCollection
                } else if outcome.purge_pending > 0 {
                    crate::protocol::ReplayStall::PurgePending
                } else if outcome.parked_stop > 0 {
                    crate::protocol::ReplayStall::ParkedEvent
                } else {
                    crate::protocol::ReplayStall::ClockRefused
                };
                if let Some(at) = outcome.stopped_at() {
                    let parked = why == crate::protocol::ReplayStall::ParkedEvent;
                    // Read as far as just below the stop. A stop for another cause on the
                    // page's first entry has read nothing.
                    if (parked || own.first().is_some_and(|first| first.stamp < at))
                        && let Some(read) = Vouch::new(from, Through::Below(at))
                    {
                        catch_up.behind.read_behind(their_node, read);
                    }
                    if parked || page_is == PageIs::Kept {
                        let tail: Vec<_> =
                            own.iter().filter(|entry| entry.stamp >= at).cloned().collect();
                        if let Some(mut tail) =
                            KeptPage::new(tail, from, scanned_to, exhausted, via)
                        {
                            match page_is {
                                PageIs::Served => catch_up.behind.keep(their_node, tail),
                                PageIs::Kept => {
                                    tail.last_try = Some(LastTry::Stalled(why));
                                    catch_up.behind.put_back(their_node, tail);
                                }
                            }
                        }
                    }
                    // Kept for the round that asked for this page, so only for a replay this
                    // member asked for: one a peer serves on its own contact is applied beside
                    // that round.
                    if parked && via == Via::Outbound {
                        catch_up.replay_stopped_behind_a_park(their_node, at);
                    }
                }
                Some(why)
            }
            Ok(_) => {
                record_page_read(catch_up, their_node, from, &own, scanned_to, exhausted);
                None
            }
            Err(_) => None,
        };
        let marked = if new_park { catch_up.park_made(std::time::Instant::now()) } else { Ok(()) };
        // The batch's error first, else the read's, else the mark's. What this member's store
        // did is this member's; anything else is what the peer sent.
        batch.map_err(|e| from_storage(e, ProtocolError::Malformed))?;
        parked_after.map_err(|e| ProtocolError::Local(e.to_string()))?;
        marked.map_err(|e| {
            ProtocolError::Local(format!("writing the catching-up marker for a parked write: {e}"))
        })?;
        if let Some(why) = stalled {
            return Ok(ReplayPage::Stalled(why));
        }
    } else {
        record_page_read(catch_up, their_node, from, &own, scanned_to, exhausted);
    }
    if !own.is_empty() {
        replay_counters().applied(via);
    }
    catch_up.replay_count_page(their_node, own.len());
    // The end of a peer's replay is said once, with what it came to.
    let finish = || {
        let (pages, entries) = catch_up.replay_take_progress(their_node);
        info!(
            %peer,
            pages,
            entries,
            via = match via {
                Via::Outbound => "outbound",
                Via::Inbound => "inbound",
            },
            "the peer's replay of this member's own origin is finished"
        );
        catch_up.replay_finished(their_node);
    };
    let Some(last) = own.last().map(|entry| entry.stamp) else {
        if exhausted {
            finish();
            return Ok(ReplayPage::Done { next: from });
        }
        let next = scanned_to.max(from);
        if next > from {
            catch_up.replay_advanced(their_node, next);
        }
        return Ok(ReplayPage::Empty { next });
    };
    catch_up.replay_advanced(their_node, last);
    if exhausted {
        finish();
        return Ok(ReplayPage::Done { next: last });
    }
    Ok(ReplayPage::Advanced { next: last })
}

/// What the replay did, by way and result, for `kimmy_replay_total{via,result}`.
/// `inbound` is the replay a peer served on a connection it opened, `outbound` the
/// one this member asked for on a connection it dialled.
pub struct ReplayCounters {
    cells: [[std::sync::atomic::AtomicU64; 7]; 2],
}

/// The result a replay page ended in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplayResult {
    /// This member sent a page to a peer that asked.
    Served,
    /// This member applied a page that carried entries of its own origin, the peer's
    /// served or its own asked-for; an empty page is not counted.
    Applied,
    /// A page was refused as not what was asked for.
    Refused,
    /// The ack did not come in time, and the replay ended for that contact.
    AckTimeout,
    /// A page named a collection this member lacks, or one it is purging: the page is
    /// not applied, and the replay goes on at a later contact, once an ordinary
    /// round has brought the collection.
    Stalled,
    /// What was kept of a peer's replay behind a write of this member's own could not be
    /// applied, on this member's own storage: it stays kept.
    KeptFailedLocal,
    /// The same, on what the entry is.
    KeptFailedEntry,
}

impl ReplayResult {
    pub const ALL: [Self; 7] = [
        Self::Served,
        Self::Applied,
        Self::Refused,
        Self::AckTimeout,
        Self::Stalled,
        Self::KeptFailedLocal,
        Self::KeptFailedEntry,
    ];

    pub const fn label(self) -> &'static str {
        match self {
            Self::Served => "served",
            Self::Applied => "applied",
            Self::Refused => "refused",
            Self::AckTimeout => "ack_timeout",
            Self::Stalled => "stalled",
            Self::KeptFailedLocal => "kept_failed_local",
            Self::KeptFailedEntry => "kept_failed_entry",
        }
    }
}

impl ReplayCounters {
    const fn new() -> Self {
        Self {
            cells: [
                [const { std::sync::atomic::AtomicU64::new(0) }; 7],
                [const { std::sync::atomic::AtomicU64::new(0) }; 7],
            ],
        }
    }

    fn bump(&self, via: Via, result: ReplayResult) {
        #[cfg(test)]
        if result == ReplayResult::Stalled {
            TEST_STALLED_HERE.with(|stalls| stalls.set(stalls.get() + 1));
        }
        self.cells[via as usize][result as usize]
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    pub(crate) fn applied(&self, via: Via) {
        self.bump(via, ReplayResult::Applied);
    }

    /// The count for one way and result, since start.
    pub fn get(&self, inbound: bool, result: ReplayResult) -> u64 {
        let via = if inbound { Via::Inbound } else { Via::Outbound };
        self.cells[via as usize][result as usize].load(std::sync::atomic::Ordering::Relaxed)
    }
}

static REPLAY_COUNTERS: ReplayCounters = ReplayCounters::new();

/// The process's replay counters.
pub fn replay_counters() -> &'static ReplayCounters {
    &REPLAY_COUNTERS
}

/// How long a replay may spend serving one contact: the smaller of a second and a
/// quarter of a request's timeout, so it never eats the ordinary round.
pub(crate) const REPLAY_SERVE_TIME: Duration = {
    let quarter = REQUEST_TIMEOUT.as_millis() as u64 / 4;
    Duration::from_millis(if quarter < 1_000 { quarter } else { 1_000 })
};

/// How long the serving side waits for the ack of one page: well inside a round.
pub(crate) const REPLAY_ACK_WAIT: Duration = Duration::from_secs(2);

/// The most pages a replay serves on one contact.
pub(crate) const REPLAY_MAX_PAGES: usize = 16;

#[cfg(test)]
thread_local! {
    /// A test's own page cap, on the thread its round runs on.
    static TEST_REPLAY_MAX_PAGES: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    /// A test's own serve time box, so a loaded runner cannot end a serve early.
    static TEST_REPLAY_SERVE_TIME: std::cell::Cell<Option<Duration>> = const { std::cell::Cell::new(None) };
    /// A test's own time budget for the serve's walk, to cut it short.
    static TEST_REPLAY_EXAMINE_TIME: std::cell::Cell<Option<Duration>> = const { std::cell::Cell::new(None) };
    /// A test's own row budget for the serve's walk, to cut it short.
    static TEST_REPLAY_EXAMINE_ROWS: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
    /// Pages the serve on this thread has sent since the test cleared it.
    static TEST_REPLAY_PAGES_SENT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Run once, by the next replay page applied on this thread, inside its lookups and before
    /// the first of them: what runs on a member during a contact.
    static TEST_BEFORE_REPLAY_LOOKUPS: std::cell::Cell<Option<fn(&Engine)>> = const { std::cell::Cell::new(None) };
    /// A test seam: run once, by the next replay page applied on this thread, ahead of all
    /// of it: after the arm's test that the replay is armed, and before anything of the apply.
    static TEST_BEFORE_REPLAY_APPLY: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    /// A test seam: run once, by the next round on this thread that replays this member's own
    /// origin, after that replay and before the round's pull asks.
    static TEST_AFTER_THE_REPLAY: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    /// A test seam: run once, by the next pull on this thread, with its ask answered and
    /// before its window is applied.
    static TEST_BEFORE_THE_WINDOW_APPLIES: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    /// How many replay pages applied on this thread have stalled: for rows that need a count
    /// no other row of the binary moves.
    pub(crate) static TEST_STALLED_HERE: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// A test seam: run once, by the next replay page applied on this thread that has a
    /// batch, after its proof of loss has marked and before the batch.
    static TEST_BEFORE_REPLAY_BATCH: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    /// A test seam: run once, by the next replay page applied on this thread that has a
    /// batch, after the batch has committed and before anything is made of its outcome.
    static TEST_AFTER_REPLAY_BATCH: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

fn replay_examine_time(left: Duration) -> Duration {
    #[cfg(test)]
    if let Some(time) = TEST_REPLAY_EXAMINE_TIME.with(std::cell::Cell::get) {
        return time;
    }
    left
}

fn replay_examine_rows() -> u64 {
    #[cfg(test)]
    if let Some(rows) = TEST_REPLAY_EXAMINE_ROWS.with(std::cell::Cell::get) {
        return rows;
    }
    kimmy_storage::ExamineBudget::serve().rows
}

fn replay_serve_time() -> Duration {
    #[cfg(test)]
    if let Some(time) = TEST_REPLAY_SERVE_TIME.with(std::cell::Cell::get) {
        return time;
    }
    REPLAY_SERVE_TIME
}

fn replay_max_pages() -> usize {
    #[cfg(test)]
    if let Some(cap) = TEST_REPLAY_MAX_PAGES.with(std::cell::Cell::get) {
        return cap;
    }
    REPLAY_MAX_PAGES
}

/// How the replay served on a contact ended.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ReplayServed {
    /// The connection is in step and the round goes on: the replay ended
    /// (answered, stalled, out of budget or pages), and the ordinary pull and
    /// push follow on it.
    InStep,
    /// An ack did not come in time. The stream may still hold it, so nothing more
    /// can be read from it: the round ends here, as a quiet end and not a failure.
    OutOfStep,
}

/// Serve the replay a peer asked for on this connection (ADR-212's addendum):
/// the entries this member holds of the **peer's own origin** above `asked`, in
/// pages, each answered by an ack, until the peer has all of them, a page cap, the
/// time box, a stall (which the ordinary pull must first clear) or a stop.
///
/// **A read only.** It takes no writer and runs under `kimmy_storage::blocking`. The peer
/// keeps what it is sent, and its next write, stamped above, would cover for good what was left out.
/// The cursor is this member's own last-sent stamp; the ack is a check on it, and
/// the replay ends for this contact when the ack does not advance it.
async fn serve_replay<S>(
    engine: &Engine,
    stream: &mut S,
    peer: SocketAddr,
    their_node: kimmy_core::NodeId,
    theirs: &VersionVector,
    asked: kimmy_core::Stamp,
    their_epoch: kimmy_core::Epoch,
) -> Result<ReplayServed, ProtocolError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let started = Instant::now();
    let counters = replay_counters();
    let mut from = asked;
    let mut sent_pages = 0usize;
    loop {
        if sent_pages >= replay_max_pages() || started.elapsed() >= replay_serve_time() {
            return Ok(ReplayServed::InStep);
        }
        sent_pages += 1;
        // Every other origin is "held", whatever the peer says it holds of them: the
        // replay is about the peer's own origin alone, so the walk passes over
        // the rest unread and uncounted, and the horizon is judged for that origin
        // alone (a peer that lacks another origin's collected entries must not be
        // told the replay is out of reach).
        let ours = engine.figure_vector().map_err(|e| from_storage(e, ProtocolError::Local))?;
        let mut held = theirs.clone();
        for (origin, _) in ours.iter() {
            // by node across epochs: the peer's lost writes sit in its earlier epochs,
            // each held to where `from` leaves it in stamp order
            held.insert(
                origin,
                if origin.node == their_node {
                    replay_held_at(origin, from)
                } else {
                    kimmy_core::Hlc::MAX
                },
            );
        }
        for (origin, _) in theirs.iter().filter(|(origin, _)| origin.node == their_node) {
            held.insert(origin, replay_held_at(origin, from));
        }
        let verdict =
            engine.serve_verdict(&held).map_err(|e| from_storage(e, ProtocolError::Local))?;
        if verdict == kimmy_storage::ServeVerdict::StateHeld {
            // As the listener does for a pull (ADR-224): counted and said here, because
            // the peer is told a horizon and cannot tell which kind.
            engine.note_state_held_refusal();
            say_state_held_refusal(engine, their_node);
        }
        let (entries, exhausted, horizon, scanned_to) =
            if verdict != kimmy_storage::ServeVerdict::Serve {
                (Vec::new(), false, true, from)
            } else {
                if !holds_after(&ours, from) {
                    // Nothing held after where the replay asks: the whole answer.
                    (Vec::new(), true, false, from)
                } else {
                    let budget = kimmy_storage::ExamineBudget {
                        time: replay_examine_time(
                            replay_serve_time().saturating_sub(started.elapsed()),
                        ),
                        rows: replay_examine_rows(),
                    };
                    let window = match kimmy_storage::blocking(|| {
                        let _walk = ServeWalk::begin(their_node);
                        engine.serve_entries_to_peer(
                            from.hlc,
                            MAX_BATCH,
                            Some(&held),
                            &[],
                            Some(budget),
                        )
                    }) {
                        Ok(window) => window,
                        // This node's own stop is neither the peer's failure nor the
                        // round's: it ends the contact quietly (`ProtocolError::Stopping`).
                        Err(e) => return Err(from_storage(e, ProtocolError::Local)),
                    };
                    // The last row the walk read: another member's, where a full page holds one that landed after `held`
                    // was read.
                    let last_read = window.entries.last().map(|entry| entry.stamp);
                    let mut entries: Vec<_> = window
                        .entries
                        .into_iter()
                        // Not an entry of an epoch above the peer's: a newer host of its node wrote
                        // those, and they are not the lost writes this replay is for (ADR-274).
                        .filter(|entry| {
                            entry.stamp.node == their_node
                                && entry.stamp > from
                                && entry.stamp.epoch <= their_epoch
                        })
                        .collect();
                    let mut exhausted = window.exhausted && window.passed_through.is_none();
                    if let Fits::Only(fits) = how_many_fit(&entries) {
                        // This side sizes the page: the peer cannot negotiate a limit.
                        entries.truncate(fits.max(1).min(entries.len()));
                        exhausted = false;
                    }
                    (
                        entries,
                        exhausted,
                        false,
                        // An empty page that is not the end was cut by the budget at
                        // `passed_through`, the exact last row the walk examined, or at
                        // the page's own last row.
                        window.passed_through.or(last_read).map_or(
                            crate::catchup::replay_after(window.scanned_to, their_node),
                            |p| replay_position_through(p, their_node),
                        ),
                    )
                }
            };
        let last_sent = entries.last().map(|entry| entry.stamp);
        // The cursor after this page is this member's own: the last stamp sent, or
        // where an empty page's walk reached.
        let after = last_sent.unwrap_or(scanned_to).max(from);
        let count = entries.len();
        write_frame(
            stream,
            &Message::ReplayEntries { from, entries, exhausted, horizon, scanned_to: after },
        )
        .await?;
        counters.bump(Via::Inbound, ReplayResult::Served);
        #[cfg(test)]
        TEST_REPLAY_PAGES_SENT.with(|n| n.set(n.get() + 1));
        let ack = match tokio::time::timeout(REPLAY_ACK_WAIT, read_frame(stream)).await {
            Ok(frame) => frame?,
            Err(_) => {
                counters.bump(Via::Inbound, ReplayResult::AckTimeout);
                warn!(
                    %peer,
                    "the peer did not acknowledge a page of the replay of its own origin in \
                     time; the replay ends for this contact and goes on at the next"
                );
                return Ok(ReplayServed::OutOfStep);
            }
        };
        match ack {
            Message::ReplayAck { next_from, done, stalled } => {
                info!(%peer, entries = count, exhausted, done, "served a page of a peer's replay");
                if next_from.node != their_node {
                    return Err(ProtocolError::Malformed(
                        "a replay ack names a position that is not the peer's own".into(),
                    ));
                }
                if done || stalled.is_some() || horizon || exhausted {
                    return Ok(ReplayServed::InStep);
                }
                // The ack is a check, not the cursor: a peer that does not advance
                // past what was sent, or past where the last page began, ends it.
                if next_from <= from || last_sent.is_some_and(|sent| next_from < sent) {
                    return Ok(ReplayServed::InStep);
                }
                if after <= from {
                    return Ok(ReplayServed::InStep);
                }
                from = after;
            }
            Message::Fault(reason) => return Err(ProtocolError::Fault(reason)),
            other => {
                return Err(ProtocolError::Malformed(format!(
                    "expected ReplayAck for a page of a replay, got {other:?}"
                )));
            }
        }
    }
}

/// Clear the stored rows of the pulls `stalls` forgot in memory since the last call, and what each staged of the carry (ADR-272).
///
/// The retention pass collects no options row while a pull is recorded: a pull this node will never resume would keep every row for ever.
/// A failure is said and not raised: the row stays, which is growth and no harm, and the next pull with the peer overwrites or completes it.
pub(crate) fn flush_forgotten_pulls(engine: &Engine, stalls: &mut PeerStalls) {
    for (peer, scope) in stalls.take_forgotten_pulls() {
        if let Err(error) = kimmy_storage::blocking(|| engine.forget_snapshot_progress(peer, scope))
        {
            warn!(%peer, %error, "a snapshot pull was forgotten, and its stored row could not be cleared");
        }
    }
}

/// One round with `their_node` over `stream`, unbounded: [`sync_over`] puts
/// the peer's deadline around it (ADR-177), hands it `snapshot_deadline`, the
/// wall-time instant past which a snapshot pull asks for no more pages this
/// round (ADR-152), and the `clock` its applies are timed on. Separate so a
/// test can hand it a deadline of its own.
#[allow(clippy::too_many_arguments)]
async fn sync_round<S>(
    engine: &Engine,
    stream: &mut S,
    peer: SocketAddr,
    their_node: kimmy_core::NodeId,
    probe: Option<DivergenceProbe>,
    stalls: &mut PeerStalls,
    snapshot_deadline: Instant,
    clock: &RoundClock,
) -> Result<SyncOutcome, ProtocolError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // Noted for the contact's end, which the loop records (`round_ended`): the peer is reached,
    // its handshake done. The rest of the notes stand, since one contact can run several rounds.
    stalls.round.reached = Some(their_node);
    // The scoped pulls an earlier round abandoned (a repair that did not advance, or ended): their stored rows go now (ADR-272).
    flush_forgotten_pulls(engine, stalls);
    // What is kept behind a write of this member's own that has since taken effect is applied
    // before anything is asked.
    if let Some(catch_up) = &stalls.catch_up {
        apply_kept(engine, catch_up);
    }
    // Both of the peer's vectors, on the one frame every round spends
    // anyway (ADR-146): what it can serve drives the pull, and what it
    // has processed drives the count half's gate below.
    let ours = stalls.local_facts.clone();
    // What this member holds of the peer's block, as the confirmation of the
    // peer's yield (ADR-213): only what is recorded, read now and not at the
    // start of the tick, so an earlier contact's block is counted.
    let echo = stalls.members.as_ref().map(|members| members.echo_for(their_node));
    write_frame(stream, &Message::AskVersions { facts: ours, facts_gen: stalls.local_gen, echo })
        .await?;
    let (frame, undecodable, decoded_seq) = tokio::time::timeout(
        first_reply_timeout(),
        crate::protocol::read_frame_noting_facts(stream),
    )
    .await
    .map_err(|_| ProtocolError::TimedOut("the first reply".into()))??;
    // In the poll that decoded the frame, as the facts flag is.
    let malformed_ask = crate::protocol::take_malformed_replay_from();
    clock.heard_now();
    if malformed_ask {
        say_malformed_replay_from(their_node);
    }
    let (theirs, their_witnessed, their_facts, asked_replay) = match frame {
        Message::Vectors {
            servable,
            witnessed,
            facts,
            facts_gen,
            echo,
            replay_from,
            newest_epochs,
        } => {
            // The rows a verified peer relays are the third source of a newer epoch (ADR-274),
            // bounded on receipt: one about this host's own node that is newer halts it, and the
            // contact ends.
            if crate::containment::take_relayed(engine, &newest_epochs) {
                return Err(ProtocolError::Superseded);
            }
            if undecodable {
                stalls.facts_undecodable.push(their_node);
            }
            // What the peer says about itself, kept for the loop to hand to
            // `Members` once the contact is done (ADR-201), stamped with when
            // this frame decoded so a late apply cannot undo a later block
            // (ADR-213). The reply's echo is what the peer holds of ours.
            if let Some(facts) = &facts {
                // Now, and not at the contact's end: the data that follows is of a member that says so (ADR-321).
                if let Some(members) = &stalls.members {
                    members.hear_words(their_node, facts, Some(&servable), decoded_seq);
                }
                stalls.facts_read.push(FactsRead {
                    node: their_node,
                    facts: facts.clone(),
                    generation: facts_gen,
                    decoded_seq,
                });
            }
            stalls.echoes_read.push((their_node, echo));
            // A replay position past the clock bound is not served this round: the peer asks again
            // once it is due.
            let replay_from = engine.believed_replay_from(replay_from);
            (servable, witnessed, facts, replay_from)
        }
        Message::Fault(reason) => return Err(ProtocolError::Fault(reason)),
        // The member answering tells this host that a newer epoch of its node exists (ADR-274).
        Message::Superseded { node, epoch } => {
            crate::containment::act_on_tell(engine, node, epoch);
            return Err(ProtocolError::Superseded);
        }
        other => {
            return Err(ProtocolError::Malformed(format!("expected Vectors, got {other:?}")));
        }
    };
    // What the peer's block says of its catching-up marker, read before the block
    // is handed on: the count half's gate below defers on it.
    let peer_catching_up = their_facts.as_ref().is_some_and(|facts| facts.catching_up);
    // What the peer says it holds and has processed is believed up to the clock bound and no further
    // by what only reads it: the lag gauge and the catching-up judgement. A component far ahead would
    // otherwise never be covered (the member stays catching up for ever) or would settle a replay that
    // was not answered. The pull itself and the apply keep the vectors as sent: the apply clamps what it
    // takes as coverage (`apply_peer_window_arrived_into`), and an entry the peer holds is applied or refused
    // by the rule of its own collection, not by what the peer claims of its clock.
    let (believed_servable, believed_witnessed) =
        engine.clamp_peer_vectors(&theirs, &their_witnessed);
    // For the lag gauge, whatever becomes of the round from here.
    stalls.vectors_read.push((peer, believed_servable.clone()));
    // What this contact read, for the catching-up marker's judgement (ADR-202):
    // kept by the loop only if the round then succeeds.
    stalls.reached_candidates.push(crate::catchup::Reached {
        node: their_node,
        servable: believed_servable,
        witnessed: believed_witnessed,
        facts: their_facts,
    });

    // The replay this peer asked for, answered **before** the ordinary pull and push
    // (ADR-212's addendum): a push naming a collection the peer's lost DDL created
    // would otherwise stop at an unknown collection. A read only, time-boxed, and it
    // never costs the round: when it ends the ordinary round goes on, unless an ack
    // did not come and the stream may still hold it, which ends the round quietly.
    if let Some(asked) = asked_replay
        && asked.node != their_node
    {
        return Err(ProtocolError::Malformed(
            "Vectors asks for a replay from a position that is not the peer's own".into(),
        ));
    }
    if let Some(asked) = asked_replay
        && serve_replay(
            engine,
            stream,
            peer,
            their_node,
            &theirs,
            asked,
            stalls.peer_epochs.get(&their_node).copied().unwrap_or(kimmy_core::Epoch::MAX),
        )
        .await?
            == ReplayServed::OutOfStep
    {
        clock.mark_out_of_step();
        return Ok(SyncOutcome::default());
    }

    // What an earlier round left here, if it ended before reading it, is not this round's.
    if let Some(catch_up) = &stalls.catch_up {
        catch_up.take_replay_stop_behind_a_park(their_node);
    }
    // This run's replay of its own origin (ADR-202), once against each distinct
    // peer, the first time it is reached: what that peer holds of this member's
    // origin above the persisted floor, which no ordinary pull would serve,
    // because the vector this member holds has moved past it (this run's own
    // writes, or the start before it). A peer that is behind on this origin
    // settles nothing for the peer that is not.
    if let Some(catch_up) = stalls.catch_up.clone() {
        if catch_up.replay_armed() && !catch_up.replay_answered(their_node) {
            let now = stalls.hold_now();
            replay_own_origin_at(
                engine,
                stream,
                peer,
                their_node,
                &theirs,
                &catch_up,
                snapshot_deadline,
                clock,
                now,
            )
            .await?;
            #[cfg(test)]
            if let Some(hook) = TEST_AFTER_THE_REPLAY.with(|slot| slot.borrow_mut().take()) {
                hook();
            }
        }
        stalls.sync_replay_beyond_horizon_plans(&catch_up);
    }

    // What this round's own replay stopped behind, where it stopped behind a parked event.
    let stopped_behind = stalls
        .catch_up
        .as_ref()
        .and_then(|catch_up| catch_up.take_replay_stop_behind_a_park(their_node));

    // A repair planned against this peer (ADR-148) asks from below
    // this node's position — from the earlier of the divergent collection's
    // creation and its incarnation floor, or for the peer's snapshot — where the position alone would say
    // there is nothing to pull. A replay is judged against the peer's
    // horizon by the threshold it asks from rather than by the vector
    // it holds, so a floor below what the peer retains becomes the
    // snapshot it would have been anyway.
    let repair = stalls.repair_due(their_node, peer_catching_up);
    let opened = Opened {
        peer,
        node: their_node,
        theirs,
        witnessed: their_witnessed,
        catching_up: peer_catching_up,
        stopped_behind,
        snapshot_deadline,
    };
    match repair {
        Some(repair) if stalls.goes_beside_the_pull(their_node) => {
            if stalls.window_has_the_round(their_node, clock) {
                // Without the check: nothing was pulled, so what the peer has and this member has not may only be new.
                return repair_window(engine, stream, &opened, repair, false, probe, stalls, clock)
                    .await;
            }
            pull_then_repair(engine, stream, &opened, repair, probe, stalls, clock).await
        }
        repair => {
            let step = Step { repair, beside: false, check: true };
            pull_step(engine, stream, &opened, step, probe, stalls, clock).await
        }
    }
}

/// What a round opened with: the peer, what it said it holds and has processed, and how long the round may ask for pages.
struct Opened {
    peer: SocketAddr,
    node: kimmy_core::NodeId,
    theirs: VersionVector,
    witnessed: VersionVector,
    catching_up: bool,
    /// What this round's own replay stopped behind, where it stopped behind a parked event.
    stopped_behind: Option<kimmy_core::Stamp>,
    snapshot_deadline: Instant,
}

/// Which pull of a round this is ([`pull_step`]).
struct Step {
    /// The repair that says what to ask for; an ordinary pull with none.
    repair: Option<(CollectionId, Repair)>,
    /// An ordinary pull with a count repair under way behind it. It names no span this member holds as state (ADR-172), as
    /// no round of a repair does: a replay serves its range whole, and what a page of a snapshot brought would be asked
    /// for again after every page.
    beside: bool,
    /// Whether the divergence check follows, where the pull reached the peer's tail or had nothing to ask for.
    check: bool,
}

/// A round with a count repair under way (ADR-324): what is new at the peer first, as in any round, and then one window
/// of the repair, a window of its replay or the pages of its scoped snapshot. So the length of a repair costs work and
/// does not hold up what the peer writes meanwhile; and each round has one window of either, so neither keeps the other
/// from its end.
///
/// **Why the position cannot run ahead of the hole the repair is there to fill.** The hole is an entry at or below this
/// member's witnessed position that it does not hold, which is why no pull brings it: it was passed before the repair
/// was planned. The pull here starts at that position and claims what it walked from there on, without a gap, as it does
/// with no repair. The repair's window starts below it, in the middle of what the peer holds, and claims nothing: a
/// replay's window is applied against what the peer holds *and this member has already witnessed*, so there is nothing
/// it could raise, and a scoped snapshot grants no coverage (ADR-152). Nor is it recorded that the hole is filled, but
/// by the end of the repair, in memory. A restart in the middle therefore finds on disk the position its pulls earned
/// and no sign of the repair; the check finds the difference again, and the repair starts from the floor again.
///
/// **Whatever the pull is answered, the repair has its window**, in this round or the next. It goes on behind a pull that
/// stopped, at a collection this member has no record of or an entry it cannot take yet, and behind one that was set
/// aside (ADR-224). Behind one that failed, or left no time or no connection for a window, it cannot, and then the next
/// round is the window's alone: a pull that fails every time would otherwise be the end of the repair as well. The one
/// answer it waits for is the peer's whole state, which brings the collection, and so it does for the second ask of a pull
/// that was set aside, which brings that state if it is refused too.
#[allow(clippy::too_many_arguments)]
async fn pull_then_repair<S>(
    engine: &Engine,
    stream: &mut S,
    opened: &Opened,
    repair: (CollectionId, Repair),
    probe: Option<DivergenceProbe>,
    stalls: &mut PeerStalls,
    clock: &RoundClock,
) -> Result<SyncOutcome, ProtocolError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let node = opened.node;
    // The check comes with the first pull of a tick that reaches the peer's tail, and does not wait for the repair to:
    // it is what says that a repair is no longer needed.
    let check = probe.is_some() && !stalls.checked_beside.contains(&node);
    let step = Step { repair: None, beside: true, check };
    stalls.whole_pull_done = false;
    // Where the pull does not come back.
    stalls.owe_a_window(node, true);
    let mut pulled = pull_step(engine, stream, opened, step, probe.clone(), stalls, clock).await?;
    stalls.owe_a_window(node, false);
    if pulled.divergent.is_some() {
        stalls.checked_beside.insert(node);
    }
    let mark = |outcome: &mut SyncOutcome| {
        outcome.repairing = true;
        outcome.count_repair = true;
    };
    if let (collection, Repair::Replay { .. }) = repair
        && pulled.digest.as_ref().is_some_and(|round| holds_the_same(round, collection))
        // A replay is also what releases an event of this member's own that it holds parked, of any collection.
        && kimmy_storage::blocking(|| engine.own_parked_events())
            .map_err(|e| from_storage(e, ProtocolError::Malformed))?
            .is_empty()
    {
        stalls.repair_finished(node);
        info!(
            peer = %opened.peer,
            %collection,
            "repair ended early: the two members hold the same documents of the collection"
        );
        mark(&mut pulled);
        return Ok(pulled);
    }
    if std::mem::take(&mut stalls.whole_pull_done) {
        // This member was behind what the peer retains and has just taken its whole state, the collection's with it.
        stalls.repair_finished(node);
        info!(
            peer = %opened.peer,
            collection = %repair.0,
            "repair ended early: the peer's whole-database snapshot brought the collection"
        );
        mark(&mut pulled);
        return Ok(pulled);
    }
    // Where a whole-database pull has begun, or the round goes on for another reason, the repair waits, and that is not
    // held against it. So it does where the connection has been quiet too long, or a link is so slow that the pull has
    // left no time for a window: then that has the next round to itself.
    let left = (opened.snapshot_deadline + SNAPSHOT_PAGE_RESERVE + clock.applying())
        .saturating_duration_since(Instant::now());
    let no_room = clock.quiet_too_long() || left < stalls.window_took(node);
    if no_room || stalls.goes_on || !pulled.exhausted && stalls.whole_pull_held(node) {
        stalls.owe_a_window(node, no_room);
        stalls.replay_waiting(node);
        return Ok(pulled);
    }
    // What is set aside is the snapshot of the whole database, so that another member may serve this one first. The
    // repair asks this peer, and for one collection: it is not set aside (ADR-224).
    let set_aside = pulled.horizon_deferred;
    let check = pulled.exhausted && pulled.divergent.is_none();
    // One that runs out of the round's time behind the pull has the next round to itself. No more than the next: where it
    // fails there too, the pull has the round after.
    stalls.owe_a_window(node, true);
    let repaired =
        repair_window(engine, stream, opened, repair, check, probe, stalls, clock).await?;
    let (exhausted, truncated) = (pulled.exhausted, pulled.truncated);
    let stood = (pulled.peer, pulled.behind_ms, pulled.lag_ms);
    let checked = Checked::take(&mut pulled);
    let mut joined = join_passes(pulled, repaired);
    joined.exhausted &= exhausted;
    joined.truncated |= truncated;
    checked.put_back(&mut joined);
    mark(&mut joined);
    if set_aside {
        joined.pull_set_aside = true;
        // The contact is asked again in any case, and not before the tick's others.
        stalls.goes_on = false;
    }
    if joined.peer.is_none() {
        // The repair went to another kind of pull before it asked for anything.
        (joined.peer, joined.behind_ms, joined.lag_ms) = stood;
    }
    Ok(joined)
}

/// One window of a count repair: of its replay, or the pages of its snapshot for one interval.
#[allow(clippy::too_many_arguments)]
async fn repair_window<S>(
    engine: &Engine,
    stream: &mut S,
    opened: &Opened,
    repair: (CollectionId, Repair),
    check: bool,
    probe: Option<DivergenceProbe>,
    stalls: &mut PeerStalls,
    clock: &RoundClock,
) -> Result<SyncOutcome, ProtocolError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (asked, applying) = (Instant::now(), clock.applying());
    let step = Step { repair: Some(repair), beside: false, check };
    let outcome = pull_step(engine, stream, opened, step, probe, stalls, clock).await?;
    if let Some(repairs) = stalls.repairs.get_mut(&opened.node) {
        repairs.window_owed = false;
        repairs.window_took =
            asked.elapsed().saturating_sub(clock.applying().saturating_sub(applying));
    }
    Ok(outcome)
}

/// Whether a cut digest compared `collection` and found the same documents on both sides: every key the two do not agree
/// to compare (one written above the cut) comes whole with the pull that brings that write.
fn holds_the_same(round: &kimmy_storage::DigestRound, collection: CollectionId) -> bool {
    round.verdicts.iter().any(|verdict| {
        verdict.collection == collection
            && matches!(verdict.outcome, kimmy_storage::DigestOutcome::Compared { equal: true, .. })
    })
}

/// What a round's divergence check left in its outcome, taken out of the outcome of a pull that others follow.
#[derive(Debug, Default)]
pub(crate) struct Checked {
    divergent: Option<BTreeSet<CollectionId>>,
    count_probe: Option<(CollectionId, bool)>,
    count_probe_deferred: bool,
    digest: Option<kimmy_storage::DigestRound>,
    definitions: Option<kimmy_storage::DefinitionRound>,
}

impl Checked {
    pub(crate) fn take(outcome: &mut SyncOutcome) -> Self {
        Self {
            divergent: outcome.divergent.take(),
            count_probe: outcome.count_probe.take(),
            count_probe_deferred: std::mem::take(&mut outcome.count_probe_deferred),
            digest: outcome.digest.take(),
            definitions: outcome.definitions.take(),
        }
    }

    pub(crate) fn ran(&self) -> bool {
        self.divergent.is_some()
    }

    /// Into the outcome of a later pull, if that one made no check of its own.
    pub(crate) fn put_back(self, outcome: &mut SyncOutcome) {
        if self.ran() && outcome.divergent.is_none() {
            let Self { divergent, count_probe, count_probe_deferred, digest, definitions } = self;
            outcome.divergent = divergent;
            outcome.count_probe = count_probe;
            outcome.count_probe_deferred = count_probe_deferred;
            outcome.digest = digest;
            outcome.definitions = definitions;
        }
    }
}

/// One pull of a round, from what the peer opened it with: the ordinary one, or what a repair asks for.
async fn pull_step<S>(
    engine: &Engine,
    stream: &mut S,
    opened: &Opened,
    step: Step,
    probe: Option<DivergenceProbe>,
    stalls: &mut PeerStalls,
    clock: &RoundClock,
) -> Result<SyncOutcome, ProtocolError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let Opened {
        peer,
        node: their_node,
        ref theirs,
        witnessed: ref their_witnessed,
        catching_up: peer_catching_up,
        stopped_behind,
        snapshot_deadline,
    } = *opened;
    let Step { repair, beside, check } = step;
    let processed = their_witnessed;

    // What we have *seen*, not what we could serve. Asking against the
    // servable vector re-requests everything a node processed without
    // appending — last-writer-wins losers, DDL it refused, declined or
    // judged history, and stamps covered by a batch's window that it was
    // never sent, such as a withheld `UniqueViolation` — on every round,
    // forever (ADR-054). Replicated DDL that applies is *not* among them:
    // `apply_ddl` appends the originating entry.
    let mine = engine.witnessed_figure().map_err(|e| from_storage(e, ProtocolError::Malformed))?;
    let replay_floor = match repair {
        Some((_, Repair::Replay { from })) => Some(from),
        _ => None,
    };
    // What a window of this pull may raise this member's position to: what the peer holds, and for a replay, which
    // starts in the middle of that, no more than this member has witnessed already (`pull_then_repair`).
    let raises_to = if replay_floor.is_some() { theirs.meet(&mine) } else { theirs.clone() };
    // What this node holds as state at or below its own position (ADR-172).
    // The peer passes over everything that position covers (ADR-171), so
    // these entries would never be served again and their marks would stay
    // until retention. Named as spans, so the peer serves them and ADR-169
    // releases them on arrival: only the part of a span the peer advertises
    // reaching, and not beside a repair, whose replay serves its range whole.
    // Each span resumes past what this peer already served of it, so a span
    // whose bottom the peer cannot serve is walked once rather than re-served
    // from the same place on every pull.
    let marked = if repair.is_none() && !beside {
        let spans = kimmy_storage::blocking(|| engine.held_marks_covered_by(&mine))
            .map_err(|e| from_storage(e, ProtocolError::Malformed))?;
        let reachable = spans
            .into_iter()
            .filter_map(|(span, marks)| {
                let through = span.through.min(theirs.get(span.origin));
                (through >= span.from).then(|| {
                    let marks: Vec<Hlc> =
                        marks.into_iter().filter(|mark| *mark <= through).collect();
                    (kimmy_storage::MarkedRange { through, ..span }, marks)
                })
            })
            .collect();
        let (reachable, unvouched) =
            without_what_is_not_vouched(engine, stalls.catch_up.as_deref(), their_node, reachable)?;
        stalls.set_marks_withheld(their_node, &unvouched);
        stalls.marks_to_ask(their_node, reachable, std::time::Instant::now())
    } else {
        Vec::new()
    };
    if repair.is_none()
        && !beside
        && stalls.marks_named_changed(their_node, &marked)
        && !marked.is_empty()
    {
        info!(
            %peer,
            spans = marked.len(),
            "asking the peer to serve entries this node holds as state below its own position"
        );
    }
    let from = match (mine.behind(theirs), repair) {
        (_, Some((_, Repair::Replay { from: floor }))) => Some(floor),
        (
            behind,
            Some((
                _,
                Repair::Snapshot
                | Repair::Converge
                | Repair::Definitions
                | Repair::Register
                | Repair::HiddenPhysicalWhole
                | Repair::ReplayBeyondHorizon,
            )),
        ) => Some(behind.unwrap_or(Hlc::ZERO)),
        (_, None) => entries_threshold(&mine, theirs, &marked),
    };
    let Some(from) = from else {
        // Nothing to pull, but the peer's own position is still news:
        // how far *it* trails *us* is what says whether it has been
        // away longer than tombstone retention.
        //
        // It is also the one belief a truncated sync window can hold
        // falsely without anything on the anti-entropy path noticing
        // (ADR-133): `mine` already claims to cover every origin `theirs`
        // advertised, which is exactly finding 14's signature. Asking the
        // peer what it actually holds is cheap precisely because this
        // branch is common on a converged cluster — though not, on its
        // own, on a busy one; see the `exhausted` branch below for the
        // other place this check runs.
        //
        // A whole-database snapshot left to resume with this peer is moot only
        // when it has no non-refusal live reason (pending register records,
        // hidden-physical count repair, or owing replay).
        if !stalls.has_non_refusal_whole_pull_reason(engine, their_node) {
            stalls.snapshot_forgotten(their_node, None);
        }
        stalls.clear_door_stops_for_peer(their_node, None);
        stalls.horizon_resolved(their_node);
        if goes_on(engine, stalls, stopped_behind, snapshot_deadline, clock)? || !check {
            return Ok(SyncOutcome {
                peer: Some(their_node),
                behind_ms: behind_beyond_horizon(engine, theirs, &mine)?,
                exhausted: true,
                peer_catching_up,
                ..SyncOutcome::default()
            });
        }
        let position = stalls.position(their_node, processed, &mine, theirs, probe.as_ref());
        let busy = probe.as_ref().map(|p| p.id);
        let catching_up = count_catching_up(peer_catching_up, stalls.catch_up.as_deref());
        let gate = divergence_probe_for(probe, position, catching_up);
        if catching_up && gate.deferred {
            debug!(%peer, peer_catching_up, "count probe deferred: a member is catching up");
        }
        let context = Some(DigestContext {
            theirs_witnessed: their_witnessed,
            busy,
            capable: stalls.digest_capable.contains(&their_node),
            detail: stalls.definition_detail(&their_node),
            raise: stalls.raised(their_node),
        });
        if clock.quiet_too_long() {
            // After a replay whose apply was long: no request on a connection the
            // serving side may have ended. The check runs next round.
            debug!(%peer, "the divergence check is left to the next round: this connection has been quiet too long");
            return Ok(SyncOutcome {
                peer: Some(their_node),
                behind_ms: behind_beyond_horizon(engine, theirs, &mine)?,
                exhausted: true,
                peer_catching_up,
                ..SyncOutcome::default()
            });
        }
        let reg_prepared = stalls.prepare_register_ask(engine, their_node, their_witnessed);
        let reg_wire_ask = reg_prepared.as_ref().map(|(_, wire_ask)| wire_ask.clone());
        let (findings, digest, definitions, asked, reg_reply) =
            ask_divergence(engine, stream, gate.probe, context, reg_wire_ask).await?;
        clock.heard_now();
        stalls.record_ask(their_node, asked.as_ref());
        stalls.note_digest(their_node, digest.as_ref());
        if let (Some((detector_ask, wire_ask)), Some((reply, state_reply))) =
            (reg_prepared, reg_reply)
        {
            stalls.process_register_reply(
                engine,
                their_node,
                theirs,
                &detector_ask,
                &reply,
                state_reply.as_ref(),
                &wire_ask.asked_facts,
            );
        }
        return Ok(SyncOutcome {
            peer: Some(their_node),
            behind_ms: behind_beyond_horizon(engine, theirs, &mine)?,
            divergent: Some(findings.existence),
            count_probe: findings.count,
            count_probe_deferred: gate.deferred,
            digest,
            definitions,
            exhausted: true,
            peer_catching_up,
            ..SyncOutcome::default()
        });
    };

    // Ask for a full batch; if the peer says that will not fit, ask again for the
    // number it named. At most one retry, because the peer answers with a count
    // rather than a refusal. The retry re-reads the window at the smaller limit,
    // so the window end the peer reports matches the entries it sends and the
    // coverage rules are untouched.
    //
    // The vector `from` came from travels with it, so the peer can judge
    // its horizon per origin rather than by the threshold alone.
    let mut limit = MAX_BATCH;
    let held = if replay_floor.is_some() { None } else { Some(mine.clone()) };
    // Every pull that says what it holds can take a partial window (ADR-194):
    // the sender's walk passes over what `held` covers, and that is the walk
    // a budget bounds. A replay sends no `held` and keeps every row it reads,
    // so it fills at `limit` as it always did.
    let asked_partial = held.is_some();
    // What the request sends as held, none for a repair replay: what the apply judges the release
    // of a parked write of this member's own against.
    let held_as_sent = held.clone();
    // Where the sender's scan starts, as this request names it: the floor a
    // partial window must pass is measured from here.
    let start_sent = marked.iter().map(|span| span.from).fold(from, Hlc::min);
    // From the ask to the answer, retry included (ADR-175). Read only for a
    // window: a snapshot is not asked for here, and its pages are not a pull.
    let asked = std::time::Instant::now();
    let mut answer = match repair {
        Some((
            collection,
            snapshot @ (Repair::Snapshot
            | Repair::Converge
            | Repair::Definitions
            | Repair::Register
            | Repair::HiddenPhysicalWhole
            | Repair::ReplayBeyondHorizon),
        )) => {
            let scope = match snapshot {
                Repair::Register | Repair::HiddenPhysicalWhole | Repair::ReplayBeyondHorizon => {
                    None
                }
                _ => Some(collection),
            };
            if stalls.snapshot_resumes(their_node, scope, snapshot.policy()) {
                info!(
                    %peer,
                    collection = %collection,
                    ?snapshot,
                    "repairing: resuming the peer's snapshot from where the last round left it"
                );
            } else if snapshot == Repair::Register {
                warn!(
                    %peer,
                    "repairing: pulling the peer's whole-database snapshot for a confirmed \
                     register divergence"
                );
            } else if snapshot == Repair::HiddenPhysicalWhole {
                warn!(
                    %peer,
                    collection = %collection,
                    "repairing: pulling the peer's whole-database snapshot for a confirmed count \
                     divergence on a held hidden physical collection"
                );
            } else if snapshot == Repair::ReplayBeyondHorizon {
                warn!(
                    %peer,
                    "repairing: pulling the peer's whole-database snapshot to answer a replay \
                     refused beyond its horizon"
                );
            } else if snapshot == Repair::Converge {
                warn!(
                    %peer,
                    collection = %collection,
                    "repairing: pulling the peer's snapshot of a collection this node holds a \
                     confirmed digest divergence in, to apply rows over rows it already holds"
                );
            } else if snapshot == Repair::Definitions {
                warn!(
                    %peer,
                    collection = %collection,
                    "repairing: pulling the first page of the peer's snapshot of a collection \
                     this node holds a confirmed definition divergence in, to build an index it \
                     lacks"
                );
            } else {
                warn!(
                    %peer,
                    collection = %collection,
                    "repairing: pulling the peer's snapshot of a collection this node lacks \
                     or holds a confirmed divergence in"
                );
            }
            Message::BeyondHorizon {}
        }
        _ => {
            if clock.quiet_too_long() {
                // A replay's long apply ahead of this request: not sent on a
                // connection the serving side may have ended. The round is left
                // for the next one, which pulls this window.
                debug!(%peer, "the pull is left to the next round: this connection has been quiet too long");
                // The contact is a skipped check, as a pull that found its peer level
                // and left the check is: it names the peer, so the loop counts it
                // (`ran` + `skipped` is every contact), and carries the real lag.
                return Ok(SyncOutcome {
                    peer: Some(their_node),
                    behind_ms: behind_beyond_horizon(engine, theirs, &mine)?,
                    peer_catching_up,
                    ..SyncOutcome::default()
                });
            }
            write_frame(
                stream,
                &Message::AskEntries {
                    from,
                    limit,
                    held: held.clone(),
                    marked: marked.clone(),
                    partial: asked_partial,
                },
            )
            .await?;
            let answer = read_pull_reply(stream, asked_partial).await?;
            clock.heard_now();
            answer
        }
    };

    if let Message::BatchTooLarge { fits } = answer {
        if fits == 0 {
            // One entry alone exceeds the frame, so no limit can carry it. Name it
            // rather than probing: this cannot replicate until the entry is gone.
            return Err(ProtocolError::Malformed(format!(
                "a single oplog entry at or after {from:?} exceeds the {MAX_FRAME} \
                 byte frame limit and cannot replicate"
            )));
        }
        limit = fits;
        warn!(%peer, %limit, "peer cannot fit a full batch; asking for what it offered");
        let retry = Message::AskEntries {
            from,
            limit,
            held,
            marked: marked.clone(),
            partial: asked_partial,
        };
        write_frame(stream, &retry).await?;
        answer = read_pull_reply(stream, asked_partial).await?;
        clock.heard_now();
    }

    // Answered with a window (or with nothing to give because this member is
    // level): whatever was set aside for this peer is settled (ADR-224). Not by
    // a window of a replay, which asks from another place than the pull does and
    // says nothing of how that is answered.
    if repair.is_none() && !matches!(answer, Message::BeyondHorizon {}) {
        stalls.horizon_resolved(their_node);
    }

    // Whether this round's own pull reached the peer's true tail — the
    // fact that lets the divergence check also run on a round that
    // pulled something, rather than only on a round that found nothing
    // left to pull (ADR-133). A *completed* snapshot pull earns the same
    // reading — every page the peer had as of the pull, the snapshot's own
    // version of "reached the tail" — and one left to resume for the next
    // round (ADR-152) does not.
    let mut window_exhausted = false;
    // Whether pulling again from this peer at once would carry more
    // (ADR-157): the fact the loop drains a backlog on rather than waiting
    // a whole interval per batch. Narrower than `!window_exhausted` — see
    // where it is set below, and `SyncOutcome::truncated`.
    let mut window_truncated = false;
    // Whether a span this request named resumes further on for it.
    let mut spans_resumed = false;
    let mut outcome = match answer {
        // The batch, and what it proved: an exhausted window is the peer's
        // whole tail, any other ends at the stamp the peer says it scanned
        // to. Either way the witnessed vector is raised for every origin
        // the peer advertised, including stamps it holds but never ships —
        // a `UniqueViolation` (ADR-029) — because otherwise such a stamp
        // pins `behind` at its floor and the same window is re-served
        // every round for the life of the cluster (ADR-082). The peer
        // reports where its window ended rather than leaving it to be
        // deduced from how many entries arrived, which a withheld entry
        // could make a lie (ADR-127). The decision lives in storage
        // (`coverage_up_to`), where it is tested between engines
        // without a network.
        Message::Entries { entries, scanned_to, exhausted, passed_through } => {
            // Where the sender's budget ended the window, when this request
            // asked for a partial one; one nobody asked for is not believed,
            // and the window is read as it always was (ADR-194).
            let partial_end = passed_through.filter(|_| asked_partial);
            if let Some(p) = partial_end
                && let Err(why) = partial_window_holds(p, &entries, scanned_to, start_sent)
            {
                warn!(%peer, ?from, ?p, "peer answered a partial window it cannot have served: {why}");
                return Err(ProtocolError::Malformed(format!(
                    "peer at {peer} answered a partial window from {from:?} it cannot have \
                     served: {why}"
                )));
            }
            // A correct sender cannot produce an empty, non-exhausted
            // window: `read_oplog_from_where` only stops short of the
            // true end of the oplog at an entry it kept, the one that
            // fills the window by count or by bytes, so it never
            // breaks without having pushed at least one (U1's proof, over every withheld
            // arrangement and limit). This combination is therefore not
            // an ordinary capped pull with nothing new to offer — it is
            // a peer claiming both "nothing here" and "more exists",
            // which nothing downstream can safely read as convergence.
            // Failed as a malformed round rather than silently treated
            // as "not exhausted, do not check": that would fold a
            // genuine signal into the same bucket as an unremarkable
            // capped pull, and a failed round is exactly the shape
            // `kimmy_sync_failures_total` exists to make visible.
            if is_unreachable_from_a_correct_sender(entries.len(), exhausted, partial_end) {
                // Logged unconditionally, not left to the caller's
                // generic per-peer failure debounce: that debounce is
                // right for the ordinary noise of a peer going up and
                // down, and wrong here, because it can route this
                // occurrence's very first sighting to `debug` if the
                // same peer already had an unrelated failure recently —
                // leaving nothing but a bare counter increment for a
                // condition whose whole point is that it should never
                // occur at all. The counter says something is wrong;
                // this is what says what.
                warn!(
                    %peer,
                    ?from,
                    "peer answered an empty batch while reporting its tail was not \
                     reached; a correct sender cannot produce this, refusing the round"
                );
                return Err(ProtocolError::Malformed(format!(
                    "peer at {peer} answered an empty batch from {from:?} while reporting \
                     its tail was not reached — a correct sender cannot produce this"
                )));
            }
            // The peer serves this node from its oplog, so a whole-database
            // snapshot left to resume with it is moot; a cursor kept past
            // this point would resume a walk the position has moved on from.
            stalls.snapshot_forgotten(their_node, None);
            let last = entries.last().map(|entry| entry.stamp.hlc);
            let served = asked.elapsed();
            let mut entries = entries;
            if replay_floor.is_some() {
                // What is above that is for the pull to bring, in its order.
                entries.retain(|entry| entry.stamp.hlc <= raises_to.get(entry.stamp.origin()));
            }
            // The oldest entry this node lacked, and how long it had waited to
            // be carried here (ADR-175). Lacked, not merely carried: a replay
            // re-serves history this node holds, and a span it holds as state
            // sits below its position (ADR-172), and either would read as a
            // wait as old as the entry. The window is in stamp order, so the
            // first such entry is the oldest. Taken before applying, so the
            // clock is read when the batch arrived.
            let now_ms = kimmy_storage::physical_now_ms();
            let oldest_lacked = entries
                .iter()
                .find(|entry| entry.stamp.hlc > mine.get(entry.stamp.origin()))
                .map(|entry| kimmy_storage::EntryWait::at(entry.stamp.hlc.wall_ms, now_ms));
            let mut outcome = SyncOutcome::default();
            // Off the async worker. An apply takes as long as the work its
            // entries carry — an index build files every document of its
            // collection in one transaction, and every entry can wait for the
            // single writer — and a worker held that long stalls every task
            // queued behind it, `/metrics` among them (ADR-153). A collection
            // drop no longer purges here; it only buries (ADR-189).
            let window = kimmy_storage::PeerWindow {
                scanned_to,
                exhausted,
                passed_through: partial_end,
                asked_partial,
            };
            #[cfg(test)]
            std::thread::sleep(test_hooks::BEFORE_APPLY_TAKES.with(|t| t.get()));
            #[cfg(test)]
            if let Some(hook) = TEST_BEFORE_THE_WINDOW_APPLIES.with(|slot| slot.borrow_mut().take())
            {
                hook();
            }
            // A parked write of this member's own that this window carries inside a span the
            // request named is released only where the peer still vouches for it, asked in the
            // release's own transaction. A decline is noted for the record of what was asked.
            let vouching = stalls.catch_up.clone();
            let declined = std::cell::Cell::new(false);
            let vouched = |parked: &kimmy_core::Stamp| {
                let vouched = vouching
                    .as_ref()
                    .is_some_and(|catch_up| catch_up.behind.vouches(their_node, parked));
                if !vouched {
                    declined.set(true);
                }
                vouched
            };
            let arrival =
                kimmy_storage::Arrival::Pull { held: held_as_sent.as_ref(), vouched: &vouched };
            // Timed from inside the closure, not around `blocking()`: on a
            // multi-thread runtime `blocking` is `block_in_place`, which can
            // itself take a moment to hand this worker's queued tasks to
            // another before the closure runs (longer still if every other
            // worker is already blocked and the runtime must start one) —
            // real time, but neither this batch's own work nor a wait for
            // the writer, so it belongs in neither `apply` nor `wait`
            // rather than being misread as either.
            let (applied, apply_time) = kimmy_storage::blocking(|| {
                let started = std::time::Instant::now();
                let applied = engine.apply_peer_window_arrived_into(
                    &raises_to,
                    Some(&mine),
                    &entries,
                    window,
                    arrival,
                    &mut outcome,
                );
                (applied, started.elapsed())
            });
            #[cfg(test)]
            let apply_time = {
                let extra = test_hooks::APPLY_TAKES.with(|t| t.get());
                std::thread::sleep(extra);
                apply_time + extra
            };
            clock.applied_for(apply_time);
            // Recorded whether or not the batch then errored: the outcome
            // holds only what a commit made final, and what none did is
            // served again and counted then (ADR-177).
            let counted = &mut stalls.applied;
            counted.ddl_applied += outcome.ddl;
            counted.ddl_held += outcome.ddl_held;
            counted.ddl_refused += outcome.ddl_refused;
            counted.ddl_declined += outcome.ddl_declined;
            counted.unknown_collection += outcome.unknown_collection;
            counted.purge_pending += outcome.purge_pending;
            counted.clock_refused += outcome.clock_refused;
            counted.deferred += outcome.deferred;
            #[cfg(test)]
            let applied = if test_hooks::clock_stops_after_apply(engine.node_id()) {
                Err(kimmy_storage::StorageError::ClockRefused(Box::new(test_hooks::a_clock_stop())))
            } else {
                applied
            };
            // A window can release a parked write, whether or not it then failed: what was kept
            // behind it is applied before anything else is asked.
            if let Some(catch_up) = &stalls.catch_up {
                let started = std::time::Instant::now();
                apply_kept(engine, catch_up);
                clock.applied_for(started.elapsed());
            }
            applied.map_err(|e| from_storage(e, ProtocolError::Malformed))?;
            #[cfg(test)]
            if repair.is_none() {
                match test_hooks::AFTER_A_PULL.with(|then| then.get()) {
                    test_hooks::AfterAPull::GoesOn => {}
                    test_hooks::AfterAPull::Fails => {
                        return Err(ProtocolError::Malformed("a failure of the pull alone".into()));
                    }
                    test_hooks::AfterAPull::IsQuietTooLong => {
                        clock.quiet.store(true, std::sync::atomic::Ordering::Relaxed);
                    }
                }
            }
            #[cfg(test)]
            if test_hooks::fails_after_apply(peer) {
                return Err(ProtocolError::Malformed("a failure injected after the apply".into()));
            }
            let pull = kimmy_storage::PullTiming {
                serve: served,
                wait: outcome.writer_wait,
                apply: apply_time.saturating_sub(outcome.writer_wait),
                entries: entries.len(),
                oldest_lacked,
            };
            // Handed over now, while nothing after the commit can have
            // failed: see `PeerStalls::pulled`.
            stalls.pulled.push_back(pull);
            // The peer's tail was reached if the batch took the whole
            // window up to the vector the peer advertised. An entry
            // deferred above that vector does not change that: it lies
            // past the tail the peer announced, and the divergence check
            // compares against that announced vector, so the check may
            // run. Gating it on nothing deferred would silence the check
            // for as long as writes keep landing between the peer's two
            // reads — exactly the busy cluster the check exists for. A
            // batch stopped at a collection this node lacks did not reach
            // the tail (ADR-148).
            // Nor did one stopped at a creation waiting for the drop purger
            // (ADR-189).
            let stopped = outcome.stopped();
            // A replay is at its end where it has passed all this member had witnessed when it began: what the peer has
            // written since comes with the pull before it, so a peer that never stops writing does not keep the replay
            // from ending.
            let exhausted = exhausted
                || replay_floor.is_some() && {
                    let held = raises_to.iter().map(|(_, at)| at).max().unwrap_or(Hlc::ZERO);
                    let until = stalls.replay_until(their_node, held);
                    last.is_some_and(|last| last > until)
                };
            window_exhausted = exhausted && !stopped;
            // And whether the loop should spend another of this tick's
            // pulls here (ADR-157). `exhausted` is the peer's own statement
            // that its scan stopped at the limit with more log behind it,
            // which is what makes a second pull worth making — never the
            // entry count, which is the inference ADR-126 removed. The two
            // conditions beside it are what makes the second pull *move*:
            // a batch that stopped at a collection this node lacks is
            // re-served from the same place and stops at the same entry
            // until the repair planned above brings the collection, and a
            // window whose every entry sat above the vector the peer
            // introduced it with left this node's position exactly where it
            // was. Pulling again on either would spend the tick's budget
            // asking the same question.
            // A partial window moved this node's position by what it passed
            // through, however few entries it carried, so pulling again moves
            // it further (ADR-194).
            window_truncated = !exhausted
                && !stopped
                && (partial_end.is_some() || outcome.deferred < entries.len());
            outcome.partial = partial_end.is_some();
            // Where each span this request named resumes against this peer
            // (ADR-172). A batch stopped at a collection this node lacks did
            // not take what it carried past the stop, so it moves nothing.
            if !marked.is_empty() && !stopped {
                // A partial window ends at what it passed through, not at
                // its last entry, with the same tie rule (ADR-194).
                let ended = partial_end.or_else(|| entries.last().map(|entry| entry.stamp));
                spans_resumed = exhausted || ended.is_some();
                stalls.marks_served(their_node, ended, exhausted, std::time::Instant::now());
            }
            // A release declined for want of a vouch: what was just recorded as walked past is
            // dropped, after it was recorded, so that the mark is asked of this peer again as
            // soon as it vouches. Until then the ask is cut below it, and the declined stamps
            // stay noted in `PassedMarks` so the register detector does not excuse them.
            if declined.get() {
                if let Ok(parked) = kimmy_storage::blocking(|| engine.own_parked_events()) {
                    let unvouched: Vec<kimmy_core::Stamp> = parked
                        .into_iter()
                        .filter(|at| {
                            !stalls
                                .catch_up
                                .as_ref()
                                .is_some_and(|cu| cu.behind.vouches(their_node, at))
                        })
                        .collect();
                    stalls.record_marks_declined(their_node, &unvouched);
                }
                stalls.marks_ask_again(their_node, engine.origin());
            }
            match (repair, &outcome.unknown) {
                // A replay under way: done when it reached the tail,
                // escalated to a snapshot if it stopped at a collection
                // this node lacks — the peer's oplog cannot supply the
                // creation either — or cannot come past an entry, and
                // otherwise continued from where the window ended.
                (Some((collection, Repair::Replay { .. })), unknown) => {
                    // A batch stopped at a creation waiting for the drop
                    // purger took nothing from the stop on (ADR-189), so
                    // the replay resumes after the last entry before it,
                    // not after the window.
                    // The same for a batch stopped at an entry whose clock is not due yet
                    // (U1): it was refused, not taken, and the replay must not resume past it.
                    let next = match outcome.stopped_at() {
                        Some(stop) => entries
                            .iter()
                            .take_while(|entry| entry.stamp != stop)
                            .last()
                            .map_or(from, |entry| entry.stamp.hlc),
                        None => last.unwrap_or(from),
                    };
                    // Where the entries from one stamp on do not fit into a frame together, the
                    // peer sends the first of them, and is asked for the same ones again: a
                    // replay names a stamp and nothing it was sent.
                    let stands = !window_exhausted && !stopped && next <= from;
                    if stands {
                        warn!(
                            %peer,
                            collection = %collection,
                            ?from,
                            "the peer's entries from here on do not fit into one frame; the \
                             repair goes on with its snapshot of the collection"
                        );
                    }
                    if unknown.is_some() || stands {
                        if engine
                            .is_held_hidden_physical(collection)
                            .map_err(|e| from_storage(e, ProtocolError::Malformed))?
                        {
                            stalls.plan_hidden_physical_count_whole_pull(
                                engine, their_node, peer, collection,
                            );
                            stalls.repair_finished(their_node);
                        } else {
                            stalls.repair_continues(their_node, Repair::Snapshot);
                        }
                    } else if window_exhausted {
                        stalls.repair_finished(their_node);
                        info!(
                            %peer,
                            collection = %collection,
                            "repair complete: the peer's oplog was re-served to where this node stood when \
                             the repair began"
                        );
                    } else {
                        stalls.repair_continues(their_node, Repair::Replay { from: next });
                        if stopped {
                            stalls.replay_waiting(their_node);
                        }
                    }
                }
                // A batch stopped at a collection this node does not
                // hold: its creation was witnessed here without being
                // applied, or has aged out of the peer's oplog, and
                // only the peer's snapshot brings it. Planned here, on
                // the strength of the stop itself, rather than left to
                // the divergence check — which cannot run on a round
                // that did not reach the tail, and this one never will
                // until the collection is here. Exempt from the cooldown a
                // finished repair leaves: the stop is the reason, not a finding.
                (None, Some(unknown)) => {
                    stalls.clear_door_stops_for_peer(their_node, Some(unknown.id));
                    if stalls.plan_unknown_collection_fetch_for_stop(engine, their_node, unknown) {
                        warn!(
                            %peer,
                            collection = %unknown.id,
                            name = unknown.name.as_deref().unwrap_or("unknown"),
                            "planned a snapshot from this peer to repair a collection this \
                             node lacks; the next round with it pulls the snapshot"
                        );
                    }
                }
                (None, None) => {
                    // Window round got past without stopping at an unknown collection: reset the
                    // hidden-physical door's stop count for this peer.
                    stalls.clear_door_stops_for_peer(their_node, None);
                }
                _ => {}
            }
            Ok(outcome)
        }
        // The peer has collected what we need — or a repair asked for
        // its snapshot outright. Fall back to current state: the whole
        // database for the horizon, register repairs, or hidden-physical
        // count repairs; the one collection for ordinary scoped repairs
        // (ADR-152). A pull that does not finish inside the round leaves
        // its pages applied and its cursor with `stalls`, and the next
        // round with this peer goes on from there.
        Message::BeyondHorizon {} => {
            if let Some((collection, Repair::Replay { .. })) = repair
                && engine
                    .is_held_hidden_physical(collection)
                    .map_err(|e| from_storage(e, ProtocolError::Malformed))?
            {
                stalls.plan_hidden_physical_count_whole_pull(engine, their_node, peer, collection);
                stalls.repair_finished(their_node);
                return Ok(SyncOutcome::default());
            }
            let scope = match repair {
                Some((
                    _,
                    Repair::Register | Repair::HiddenPhysicalWhole | Repair::ReplayBeyondHorizon,
                ))
                | None => None,
                Some((collection, _)) => Some(collection),
            };
            let policy = repair.map_or(kimmy_storage::SnapshotPolicy::All, |(_, r)| r.policy());
            // An ordinary pull refused by a peer is set aside once rather than
            // answered with a whole-database snapshot at once (ADR-224): the
            // peer may only hold a hole, and another member may serve this one by
            // entries. Not a repair (its snapshot is the point), and not a pull
            // already resuming a snapshot (it is part-way through one).
            if repair.is_none()
                && !stalls.snapshot_resumes(their_node, None, kimmy_storage::SnapshotPolicy::All)
                && stalls.horizon_decision(their_node) == HorizonDecision::Defer
            {
                info!(
                    %peer,
                    "the peer cannot serve this member a window; its snapshot waits for the \
                     tick's other contacts to serve it first"
                );
                // Nothing else of the round happened: no pull, no divergence
                // check, no position, and the peer is not counted as reached for
                // the catching-up marker: what this contact read of it is dropped.
                stalls.reached_candidates.clear();
                return Ok(SyncOutcome {
                    peer: Some(their_node),
                    horizon_deferred: true,
                    ..SyncOutcome::default()
                });
            }
            if repair.is_none()
                && !stalls.snapshot_resumes(their_node, None, kimmy_storage::SnapshotPolicy::All)
            {
                warn!(%peer, "behind the peer's retention horizon; falling back to a snapshot");
            }
            // A whole-database snapshot is about to replace what this member
            // holds, and until it has arrived the member is stale: it says so
            // (ADR-202). Only a scope of `None` marks: a repair's snapshot of one
            // collection is the ordinary machinery on a member that is current.
            if scope.is_none() {
                let begins = stalls.whole_pull_would_begin(their_node);
                if let Some(catch_up) = &stalls.catch_up {
                    let now = std::time::Instant::now();
                    let marked = if begins {
                        // What it holds before the pull, for the level clear; one that cannot be read covers nothing.
                        let held = kimmy_storage::blocking(|| engine.witnessed_figure()).ok();
                        let mut there = stalls.listed_now();
                        there.insert(engine.node_id());
                        there.insert(their_node);
                        let wall_ms = crate::catchup::now_ms();
                        catch_up.pull_begins_holding(
                            now,
                            their_node,
                            held.as_ref(),
                            &there,
                            wall_ms,
                        )
                    } else {
                        catch_up.mark_again_if_unwritten(now)
                    };
                    if let Err(e) = marked {
                        warn!(
                            error = %e,
                            "could not write the catching-up marker for a snapshot; failing the join"
                        );
                        return Err(ProtocolError::Local(format!(
                            "could not write the catching-up marker for a snapshot: {e}"
                        )));
                    }
                }
                if let Some((collection, planned_repair)) = repair {
                    match planned_repair {
                        Repair::Register => {
                            let claimed = stalls.claim_gate_for_planned_pull(
                                their_node,
                                crate::whole_pull_gate::PlannedPullKind::Register,
                            );
                            if claimed {
                                stalls.round.asked_planned_first_page = true;
                            }
                            let record_ids = stalls.note_register_pull_active(their_node);
                            if !record_ids.is_empty() {
                                let _ = kimmy_storage::blocking(|| {
                                    engine.attach_snapshot_progress_register_records(
                                        their_node,
                                        &record_ids,
                                    )
                                });
                            }
                        }
                        Repair::HiddenPhysicalWhole => {
                            let claimed = stalls.claim_gate_for_planned_pull(
                                their_node,
                                crate::whole_pull_gate::PlannedPullKind::HiddenPhysicalCount(
                                    collection,
                                ),
                            );
                            if claimed {
                                stalls.round.asked_planned_first_page = true;
                            }
                            let _ = kimmy_storage::blocking(|| {
                                engine.attach_snapshot_progress_count_hidden(their_node, collection)
                            });
                        }
                        Repair::ReplayBeyondHorizon => {
                            let claimed = stalls.claim_gate_for_planned_pull(
                                their_node,
                                crate::whole_pull_gate::PlannedPullKind::ReplayBeyondHorizon,
                            );
                            if claimed {
                                stalls.round.asked_planned_first_page = true;
                            }
                        }
                        _ => {}
                    }
                } else {
                    // Ordinary wire `BeyondHorizon`: persist `by_refusal` in its own commit
                    // before any page writes so it survives a restart ahead of page 1.
                    let _ = kimmy_storage::blocking(|| {
                        engine.mark_snapshot_progress_by_refusal(their_node)
                    });
                }
                stalls.sync_whole_progress_metadata_from_store(engine, their_node);
                stalls.whole_database_takes_over(their_node);
                if begins {
                    stalls.hold_begins(their_node);
                    stalls.hold_moved(their_node);
                }
            }
            let pulled = pull_snapshot(
                engine,
                stream,
                peer,
                their_node,
                scope,
                policy,
                stalls,
                match stalls.pages_for {
                    // The pages of one collection leave the peer's new writes their turn (ADR-324).
                    Some(pages_for)
                        if scope.is_some() && policy == kimmy_storage::SnapshotPolicy::All =>
                    {
                        snapshot_deadline.min(Instant::now() + pages_for)
                    }
                    _ => snapshot_deadline,
                },
                clock,
            )
            .await?;
            // A whole pull's last page can release a parked write. Here, and not between a
            // page's two steps. (No row holds this point: the head of the next round would
            // apply it too, and the member is gated until then.)
            if let Some(catch_up) = &stalls.catch_up {
                apply_kept(engine, catch_up);
            }
            window_exhausted = pulled.complete;
            if pulled.complete {
                let first_asked = if scope.is_none() {
                    stalls.take_whole_first_page_asked(their_node)
                } else {
                    None
                };
                let answered_replay = if scope.is_none()
                    && let Some(first_asked) = first_asked
                    && let Some(catch_up) = stalls.catch_up.clone()
                {
                    catch_up.replay_answered_by_whole_pull(their_node, first_asked)
                } else {
                    false
                };
                match repair {
                    Some((_, Repair::Register)) => {
                        stalls.on_register_pull_completed(engine, their_node);
                        if answered_replay {
                            stalls.on_replay_beyond_horizon_answered(their_node);
                        }
                    }
                    Some((collection, Repair::HiddenPhysicalWhole)) => {
                        stalls.on_hidden_physical_count_completed(engine, their_node, collection);
                        if answered_replay {
                            stalls.on_replay_beyond_horizon_answered(their_node);
                        }
                    }
                    Some((_, Repair::ReplayBeyondHorizon)) => {
                        stalls.on_replay_beyond_horizon_pull_completed(
                            engine,
                            their_node,
                            answered_replay,
                        );
                    }
                    Some((collection, _)) => {
                        let origin = stalls.active_snapshot_origin(their_node);
                        if let Some(answer) = &pulled.register_answer {
                            stalls.note_register_scoped_answer(
                                engine, their_node, peer, collection, origin, answer,
                            );
                        }
                        stalls.repair_finished(their_node);
                        info!(%peer, collection = %collection, "repair complete: snapshot pulled");
                    }
                    None => {
                        stalls.whole_pull_done = true;
                        if answered_replay {
                            stalls.on_replay_beyond_horizon_answered(their_node);
                        }
                        // Any completed ordinary whole pull may have discharged pending register
                        // repair records at its grant; refresh planned pulls immediately.
                        stalls.refresh_pending_register_repairs(engine);
                    }
                }
            }
            // The peer no longer holds the collection (it dropped it since the finding):
            // there is nothing to converge to. Not applied, not a stall: the repair ends
            // and takes the cooldown, and the divergence check re-judges the finding.
            if let Some((collection, r)) = repair
                && !matches!(
                    r,
                    Repair::Register | Repair::HiddenPhysicalWhole | Repair::ReplayBeyondHorizon
                )
                && pulled.sender_dropped
            {
                stalls.repair_ended_transient(their_node, Transient::Dropped);
                warn!(
                    %peer,
                    collection = %collection,
                    "a converge repair found the peer no longer holds the collection; \
                     abandoned until the divergence check reports it again or the cooldown \
                     passes"
                );
            }
            // The first page carries the successor of the life standing here (ADR-235): the
            // repair ends as a judged end, and the count kind's snapshot of the collection,
            // which buries through ADR-235's route and has its own cooldown, is planned.
            if let Some((collection, r)) = repair
                && !matches!(
                    r,
                    Repair::Register | Repair::HiddenPhysicalWhole | Repair::ReplayBeyondHorizon
                )
                && pulled.history
            {
                stalls.repair_finished(their_node);
                if engine
                    .is_held_hidden_physical(collection)
                    .map_err(|e| from_storage(e, ProtocolError::Malformed))?
                {
                    stalls.plan_hidden_physical_count_whole_pull(
                        engine, their_node, peer, collection,
                    );
                } else {
                    let planned = stalls.plan_repair(their_node, collection, Repair::Snapshot);
                    warn!(
                        %peer,
                        collection = %collection,
                        planned,
                        "a repair found the peer's life of the collection began after a drop that \
                         ended the one standing here; nothing was applied, and a snapshot of the \
                         collection is planned to end the standing life"
                    );
                }
            }
            Ok(pulled.outcome)
        }
        other => Err(ProtocolError::Malformed(format!("expected Entries, got {other:?}"))),
    }?;
    outcome.repairing = repair.is_some();
    outcome.count_repair = matches!(
        repair,
        Some((_, Repair::Replay { .. } | Repair::Snapshot | Repair::HiddenPhysicalWhole))
    );

    // How far behind in time this node is after the round: the age of
    // the newest entry it holds from any origin the peer, as of the vector
    // it opened with, holds newer entries of. Zero in the caught-up steady
    // state; while a backlog wider than one batch drains, it grows with
    // the clock — which is what an operator wants a gauge for, and what
    // the span of missing history did not do for a bulk insert whose
    // stamps all lay within a second (ADR-122). `theirs` is a round old
    // by now, so this is a floor — a peer that raced ahead during the
    // round shows up next round.
    let after = engine.witnessed_figure().map_err(|e| from_storage(e, ProtocolError::Malformed))?;
    // What ADR-157's ceiling counts: a pull that moved the position, which a
    // partial window can do without applying anything (ADR-194).
    //
    // Judged from what this pull's own window did, not from diffing `mine`
    // against `after`: the whole vector also moves on a busy node for
    // reasons this pull had nothing to do with — a client write, a TTL
    // expiry, another origin's confirm push landing between the two reads —
    // which used to read as this pull having advanced when it had not.
    // `outcome.partial` alone is enough to mean progress: a partial window
    // this node did not ask for is never accepted (`partial_end` requires
    // `asked_partial`), and one it did ask for is checked against the floor
    // before it is believed (`partial_window_holds` rejects `p` at or below
    // `start_sent`'s successor), so an accepted partial window has already
    // been proven to have passed a point beyond where this request's own
    // scan started — there is no case where it is accepted and did not
    // move. `outcome.coverage_raised` is `Engine::apply_peer_window_arrived_into`'s
    // own answer, from comparing the batch's own witnessed vector against
    // the `held` this pull's own `AskEntries` sent (`mine`, passed into
    // that call above) rather than against a fresh read of the current
    // one, so it cannot be perturbed by anything outside this pull either.
    outcome.advanced =
        advanced(outcome.coverage_raised, outcome.applied, outcome.partial, spans_resumed);
    let mine = after;
    outcome.lag_ms = kimmy_storage::lag_behind_ms(&mine, theirs, kimmy_storage::physical_now_ms());
    outcome.exhausted = window_exhausted;
    outcome.truncated = window_truncated;
    // Only when the pull reached the peer's tail: a round still working
    // through a backlog deeper than one batch has not earned the belief
    // the check depends on, and must not spend a message finding out
    // (ADR-133). This is what lets a busy cluster — many small rounds,
    // each comfortably under the batch cap — still get checked on
    // nearly every round, unlike a single global "nothing to pull" gate,
    // which a continuous trickle of new writes can starve indefinitely.
    // Ahead of the questions about the tail: a pull that did not reach it may still have released
    // what this round's replay stopped behind.
    let followed = goes_on(engine, stalls, stopped_behind, snapshot_deadline, clock)?;
    if followed || !check {
        // The check is the last pass's: made now it would see what the replay has yet to bring.
        // Or it is not this pull's to make.
    } else if window_exhausted && clock.quiet_too_long() {
        // The apply (its writer wait, a replicated index build) took so long that the
        // serving side has ended the connection, or is about to: the check would send
        // a request on a stream it has dropped, and the round would fail and back a
        // live peer off. It is skipped (`divergent` stays `None`, as for a truncated
        // window) and runs on the next round.
        debug!(%peer, "the divergence check is left to the next round: this connection has been quiet too long");
    } else if window_exhausted {
        let position = stalls.position(their_node, processed, &mine, theirs, probe.as_ref());
        let busy = probe.as_ref().map(|p| p.id);
        let catching_up = count_catching_up(peer_catching_up, stalls.catch_up.as_deref());
        let gate = divergence_probe_for(probe, position, catching_up);
        if catching_up && gate.deferred {
            debug!(%peer, peer_catching_up, "count probe deferred: a member is catching up");
        }
        let context = Some(DigestContext {
            theirs_witnessed: their_witnessed,
            busy,
            capable: stalls.digest_capable.contains(&their_node),
            detail: stalls.definition_detail(&their_node),
            raise: stalls.raised(their_node),
        });
        let reg_prepared = stalls.prepare_register_ask(engine, their_node, their_witnessed);
        let reg_wire_ask = reg_prepared.as_ref().map(|(_, wire_ask)| wire_ask.clone());
        let (findings, digest, definitions, asked, reg_reply) =
            ask_divergence(engine, stream, gate.probe, context, reg_wire_ask).await?;
        clock.heard_now();
        stalls.record_ask(their_node, asked.as_ref());
        stalls.note_digest(their_node, digest.as_ref());
        if let (Some((detector_ask, wire_ask)), Some((reply, state_reply))) =
            (reg_prepared, reg_reply)
        {
            stalls.process_register_reply(
                engine,
                their_node,
                theirs,
                &detector_ask,
                &reply,
                state_reply.as_ref(),
                &wire_ask.asked_facts,
            );
        }
        outcome.divergent = Some(findings.existence);
        outcome.count_probe = findings.count;
        outcome.count_probe_deferred = gate.deferred;
        outcome.digest = digest;
        outcome.definitions = definitions;
    }
    // The other direction is a different question: how far the peer
    // trails this node, in history it can no longer be served. A peer
    // that is more than tombstone retention behind may be holding
    // documents this node has deleted and already collected the
    // tombstones for — the resurrection case (ADR-085). Reported, not
    // acted on: the loop decides what to say about it.
    outcome.behind_ms = behind_beyond_horizon(engine, theirs, &mine)?;
    outcome.peer = Some(their_node);
    outcome.peer_catching_up = peer_catching_up;
    Ok(outcome)
}

/// How far the peer trails this node where it can no longer catch up
/// incrementally — the measure a stale-rejoiner verdict is made on.
///
/// Not the bare span between the two vectors: an origin that wrote nothing
/// for longer than tombstone retention and then wrote once leaves every peer
/// trailing it by the whole silence until their next round, and a restarted
/// member does exactly that when it re-registers itself. Measured on a
/// converged three-member cluster: the first round after a member came back
/// named *both* peers stale — behind by the time since the previous restart
/// — and withdrew it five seconds later. The retention record says whether
/// the gap holds anything the peer cannot be served, and only then does the
/// span mean what the verdict says it means (ADR-097).
fn behind_beyond_horizon(
    engine: &Engine,
    theirs: &kimmy_core::VersionVector,
    mine: &kimmy_core::VersionVector,
) -> Result<u64, ProtocolError> {
    let collected =
        engine.oplog_collected_figure().map_err(|e| from_storage(e, ProtocolError::Malformed))?;
    Ok(kimmy_storage::lag_beyond_horizon_ms(theirs, mine, &collected))
}

/// Whether to trust the peer's document count this round, given where the
/// peer stands: its *witnessed* vector, fetched at the top of this round,
/// against this node's own witnessed vector as of just before asking
/// (ADR-133, on the vectors ADR-146 corrected it to).
///
/// The gate that gets a caller into a divergence check at all —
/// `mine.behind(&theirs).is_none()`, or the analogous `exhausted` check —
/// only protects *this node's* belief that it is not behind the peer. It
/// says nothing about the reverse: whether the *peer* is behind this node.
/// A peer that has simply not yet pulled this node's own recent writes will
/// answer a probe with a stale, lower count for any collection those writes
/// touched — a real difference, but ordinary replication lag, not a
/// divergence. Measured on the round that produced finding 14's cluster:
/// peers lagged 130–260 s behind each other in steady operation, which
/// would otherwise have kept the count half of this check reporting a
/// mismatch, and the two-tick confirmation does not filter it out, because
/// a lagging peer reproduces the same mismatch on every consecutive contact.
///
/// `theirs.behind(&mine)` asks the reverse question directly: is there
/// anything `mine` holds, at any origin, that `theirs` has not yet
/// witnessed? `Some` means the peer is behind this node and its answer
/// cannot be trusted for a count this round, so the probe is dropped
/// (`None`) — the existence half is unaffected, since it never depends on
/// the peer being caught up on anything of *this* node's.
///
/// **Both sides of that question are witnessed vectors (ADR-146).** The
/// gate first compared the peer's *servable* vector — what `AskVersions`
/// answered, what the peer can hand onward — against this node's
/// *witnessed* one, and the two are not the same measure. A peer that
/// processed this node's latest entry from some origin without appending
/// it — the loser of a concurrent write (ADR-054), a schema change it
/// refused or declined, a `UniqueViolation` stamp it witnessed through a
/// batch's coverage without ever being sent the entry (`entries_for_peer`
/// withholds one from a pull and a push alike, ADR-029) — has a servable
/// position on that origin below this node's witnessed
/// position, for ever. Under the servable gate it read as behind
/// indefinitely: before ADR-145 the count half was silently never compared
/// against it, and after, it read as behind-and-still and was compared for
/// the wrong reason after [`FROZEN_CONTACTS`] deferred contacts — on a
/// converged idle cluster, a steady trickle of `deferred` from a peer that
/// had nothing to catch up on. "Behind" means what ADR-133 says only when
/// it is asked of what the peer has *processed*, which is the vector
/// the `Vectors` reply carries beside the servable one.
///
/// **Behind and still is not behind and catching up (ADR-145).** The rule
/// above reads every peer that is behind as a peer that is catching up, and
/// a peer whose inbound replication has wedged is behind for good: on a
/// three-member cluster where one member's every round failed for half an
/// hour, the two healthy members ran the check some 250 times each and the
/// count half never once compared against the wedged member, while four
/// collections sat with different document counts on it and the same fifty
/// names everywhere — the existence half agreed, the count half never
/// looked, and the gauge said 0 with `ran` climbing. What tells the two
/// apart is not how far behind the peer is but whether it is *moving*: a
/// backlog draining advances the peer's position on some origin it trails
/// this node on every round, and a wedge leaves every such position exactly
/// where it was. So the probe is dropped only for a peer that is behind
/// **and advancing** — [`PeerPosition::Advancing`] — and compared once its
/// position behind this node has come back unchanged on
/// [`FROZEN_CONTACTS`] consecutive checked contacts. The defect-2 argument
/// still holds in full for the advancing case, which is every healthy
/// lagging peer; the frozen case is the one it was never about.
///
/// The dropped probe is reported as `deferred` so a caller can count it.
/// Without that a count half that never runs against a peer permanently
/// behind is indistinguishable from one that runs and agrees, which is
/// what the wedged cluster above read as.
///
/// **Either member catching up defers, whatever its position (ADR-237's
/// addendum).** A member taking a whole-database snapshot holds the pages it
/// has applied as state its vector does not name, and its vector does not move
/// until the last page grants the coverage (ADR-152, ADR-224): it reads as
/// behind and *still*, so after [`FROZEN_CONTACTS`] contacts the rule above
/// compared its part-way count, two such contacts confirmed a finding, and a
/// repair was planned from it (lab row 7 of 0.50.0, against a member 59 pages
/// into a 394-page snapshot). Its marker says what the vector cannot, and the
/// peer's block on this contact's `Vectors` carries it (ADR-201). The deferral
/// ends when the marker clears. Cleared by dominance or the mutual clear, the
/// member's vector then covers what it holds, and the next contact is judged by
/// position alone; removed by an operator from a member part-way through a
/// snapshot, it is set again at its next snapshot round, and one compared
/// mismatch confirms nothing.
fn divergence_probe_for(
    probe: Option<DivergenceProbe>,
    position: PeerPosition,
    catching_up: bool,
) -> CountGate {
    match position {
        _ if catching_up => CountGate { probe: None, deferred: probe.is_some() },
        PeerPosition::Advancing => CountGate { probe: None, deferred: probe.is_some() },
        PeerPosition::CaughtUp | PeerPosition::Frozen => CountGate { probe, deferred: false },
    }
}

/// Whether either member of this contact is catching up, for the count half
/// (ADR-237's addendum): the peer's block on this contact's `Vectors` said its
/// marker is set (`peer`), or this member's own is. A peer that sends no block
/// (a version before ADR-201) is read as not catching up, as before.
fn count_catching_up(peer: bool, own: Option<&crate::catchup::CatchUp>) -> bool {
    peer || own.is_some_and(crate::catchup::CatchUp::is_set)
}

/// The count half's position for a contact, from both sides (ADR-168).
///
/// Either side behind and moving defers: a count read while one side was
/// still taking in entries the other's count had seen is a comparison of two
/// moments, not of two members. Otherwise either side standing still
/// compares — the standing-still rule of ADR-145, now on both sides, so a
/// member that is itself wedged is compared too — and neither side behind
/// compares at once.
fn combine(peer_side: PeerPosition, self_side: PeerPosition) -> PeerPosition {
    use PeerPosition::{Advancing, CaughtUp, Frozen};
    match (peer_side, self_side) {
        (Advancing, _) | (_, Advancing) => Advancing,
        (Frozen, _) | (_, Frozen) => Frozen,
        (CaughtUp, CaughtUp) => CaughtUp,
    }
}

/// What [`divergence_probe_for`] decided: the probe to send, if any, and
/// whether a probe the rotation named was held back this contact.
#[derive(Clone, Debug, PartialEq, Eq)]
struct CountGate {
    probe: Option<DivergenceProbe>,
    deferred: bool,
}

/// How many consecutive checked contacts a peer's processed position behind
/// this node must come back unchanged on before the peer is read as frozen
/// rather than catching up (ADR-145).
///
/// A named constant rather than a setting: this is the number of sightings
/// a stall needs before it stops being a coincidence, not a knob an
/// operator tunes per deployment. Three, because a peer with a backlog
/// moves on every round it completes, so even one unchanged sighting is
/// unusual, and three in a row is a peer that has stopped — at the default
/// interval, fifteen seconds of standing still on a cluster whose healthy
/// members converge in five. A larger value would only delay the count half
/// against a peer that is already wedged; a smaller one would trust a peer
/// that merely missed one round's pull from this node, which the fanout
/// rotation on a cluster larger than a few members makes routine.
pub const FROZEN_CONTACTS: u32 = 3;

/// How long a peer's processed position must also have stood still before the peer is read as frozen (ADR-324).
///
/// Contacts alone are no measure of a stop. A member that applies a large batch, or that is short of processor time,
/// moves its position when the batch is done, and another member with a short interval has three contacts with it in
/// that time: it read the peer as frozen, compared a count the peer was about to bring up to date, and planned a replay
/// of the whole collection for a member that was only behind. A minute is more than a round of a member that keeps up
/// takes. It is no proof of a stop: a round's limit does not count the member's own applies, and one that applies a
/// batch or builds an index for longer than a minute is still read as frozen. The replay that follows then is for
/// nothing, and ends early once the member has caught up; it does not hold up what the member writes (`pull_then_repair`).
/// A peer that has stopped for good, which is what the rule is for, is found a minute after it stopped.
pub const FROZEN_AFTER: Duration = Duration::from_secs(60);

/// Where a peer stands against this node, as of the contact just opened
/// (ADR-145). The count half of the divergence check trusts a peer's
/// document count in the first and third states and not the second.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeerPosition {
    /// The peer has processed everything this node has — its witnessed
    /// vector is not behind this node's at any origin. ADR-133's own
    /// trusted case, on the vector ADR-146 corrected it to.
    CaughtUp,
    /// The peer has not processed something this node has, on some origin,
    /// and its processed position there moved since the last checked
    /// contact, or this node has too few sightings of it to say. Ordinary
    /// catch-up: its count is stale and must not be compared (ADR-133,
    /// defect 2).
    Advancing,
    /// The peer is behind this node and its processed position on every
    /// origin it trails this node on has come back unchanged on
    /// [`FROZEN_CONTACTS`] consecutive checked contacts, over [`FROZEN_AFTER`]
    /// or longer. Not catching up:
    /// whatever its count says is what it holds, and will keep holding.
    Frozen,
}

/// What is kept of one whole-database pull for the catching-up marker's judgement
/// (ADR-202): when anything last moved it, and what its peer's rounds have come to
/// since. A held pull with no record is moving.
#[derive(Debug)]
struct PullHold {
    /// A page landed, the join started again, a wait that moves it was met, it was
    /// loaded at a start, or it began.
    moved_at: std::time::Instant,
    /// A round with its peer has ended without moving it since then.
    counted: bool,
    /// The cursor a page last waited at for this member's clock, and when the first
    /// refusal at that cursor said the page would be due.
    clock_wait: Option<(Option<kimmy_storage::SnapshotCursor>, std::time::Instant)>,
    /// Set while the last round that reached the peer ended on a failure of this
    /// member's own and did not move the pull.
    own_fault: Option<OwnFault>,
    /// When a round with its peer last ended, however it ended: whose turn the next tick's
    /// pull contact is ([`PeerStalls::pull_turns`]).
    round_at: Option<std::time::Instant>,
    /// The address the last round that reached its peer was dialled at.
    dialled: Option<SocketAddr>,
    /// When its turn last came and its peer could be given no contact.
    missed_turn_at: Option<std::time::Instant>,
    /// Cumulative time spent applying pages of this pull since `moved_at` (excluded
    /// from R-1's active-hold clock).
    apply_excluded: Duration,
    /// Cumulative time spent waiting on this node's drop purger since `moved_at`
    /// (excluded from R-1's active-hold clock).
    purge_wait_excluded: Duration,
    /// Start of an ongoing wait on this node's drop purger, if one is active.
    purge_waiting_since: Option<std::time::Instant>,
    /// Cumulative time spent in a near-clock wait since `moved_at` (excluded from
    /// R-1's active-hold clock).
    near_clock_excluded: Duration,
    /// Start of an ongoing near-clock wait, if one is active.
    near_clock_waiting_since: Option<std::time::Instant>,
    /// When a round attributed to this pull by R-1 (reached, listed at dialled address,
    /// or last dialled there) last ended without moving it.
    r1_round_without_move_at: Option<std::time::Instant>,
    /// Whether the newest round attributed to this pull under the stall latch's
    /// attribution (reached, or listed at dialled address — never "last dialled there")
    /// ended on a failure of this member's own (`Local` or `Stopping`). Recorded in
    /// `round_ended` ahead of `nothing_to_count`; missed turns never overwrite this.
    newest_h_round_own_failure: Option<bool>,
}

/// Read-only view of a [`PullHold`] consumed by R-1 active-pull release evaluation.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PullHoldSnapshot {
    pub moved_at: std::time::Instant,
    pub apply_excluded: Duration,
    pub purge_wait_excluded: Duration,
    pub purge_waiting_since: Option<std::time::Instant>,
    pub near_clock_excluded: Duration,
    pub near_clock_waiting_since: Option<std::time::Instant>,
    pub r1_round_without_move_at: Option<std::time::Instant>,
    pub missed_turn_at: Option<std::time::Instant>,
    pub newest_h_round_own_failure: Option<bool>,
}

impl PullHoldSnapshot {
    /// Elapsed time since `moved_at` less R-1's three named exclusions: page apply time,
    /// local drop-purger wait, and near-clock wait.
    pub(crate) fn effective_idle(&self, now: std::time::Instant) -> Duration {
        let elapsed = now.saturating_duration_since(self.moved_at);
        let purge = self.purge_wait_excluded.saturating_add(
            self.purge_waiting_since
                .map_or(Duration::ZERO, |since| now.saturating_duration_since(since)),
        );
        let near_clock = self.near_clock_excluded.saturating_add(
            self.near_clock_waiting_since
                .map_or(Duration::ZERO, |since| now.saturating_duration_since(since)),
        );
        elapsed.saturating_sub(self.apply_excluded).saturating_sub(purge).saturating_sub(near_clock)
    }

    /// Whether an attempt (a round with its peer or a missed pull-contact turn) ended
    /// without moving the pull strictly after `moved_at`.
    pub(crate) fn had_attempt_since_move(&self) -> bool {
        self.r1_round_without_move_at.is_some_and(|at| at > self.moved_at)
            || self.missed_turn_at.is_some_and(|at| at > self.moved_at)
    }
}

/// An incomplete whole-database pull as a tick's choice of its pull contact walks them
/// ([`PeerStalls::pull_turns`], in the order of their turns).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PullTurn {
    pub node: NodeId,
    /// The address the last round that reached the peer was dialled at, if any has since
    /// this run began.
    pub dialled: Option<SocketAddr>,
    /// Whether the catching-up marker's judge would hold this member for it.
    pub held: bool,
}

#[derive(Debug)]
struct OwnFault {
    error: String,
    /// When the judgement last warned of it.
    warned: parking_lot::Mutex<Option<std::time::Instant>>,
}

/// What the contact under way has noted for [`PeerStalls::round_ended`], which
/// takes it at every call: of all the rounds the contact ran.
#[derive(Debug, Default)]
struct RoundNotes {
    /// The peer the handshake proved.
    reached: Option<NodeId>,
    /// The round moved that peer's whole-database pull.
    moved: bool,
    /// The round asked for a page of a whole-database pull.
    asked: bool,
    /// The round asked for the first page of a reserved planned whole-database pull.
    asked_planned_first_page: bool,
    /// The round observed a local drop-purger wait on a whole-database pull.
    purge_waited: bool,
    /// The round observed a near-clock wait on a whole-database pull.
    near_clock_waited: bool,
}

/// How often a fault of this member's own that holds a pull up is said again.
const OWN_FAULT_WARN_EVERY: Duration = Duration::from_secs(600);

/// Where each peer last stood behind this node, and for how many contacts
/// it has stood there (ADR-145).
///
/// Kept here, beside the gate that reads it, rather than in `PeerHealth` or
/// `DivergenceTracker`. `PeerHealth` is failure bookkeeping keyed by
/// address, and it *forgets* a peer on every successful round — the exact
/// rounds this memo is built from, since a frozen peer answers every one of
/// this node's pulls perfectly. `DivergenceTracker` is `kimmy-storage`'s,
/// transport-free by design, and keyed by what a check *found*; this is
/// keyed by what the wire said before the check ran, which is transport's
/// own business and the one place the peer's vector exists. Keyed by node
/// id, as the tracker is, because the handshake has already paired the
/// address with one by the time the round reads the vector, and it is the
/// id a restarted member keeps.
///
/// Only the origins the peer *trails this node on* are remembered, at the
/// peer's *processed* position for each — its witnessed vector against this
/// node's (ADR-146), so a position only ever means "has not processed", and
/// an entry the peer processed without appending does not read as a
/// trailing position that never moves. The peer's own origin is never among
/// them — nothing has processed more of a node's writes than the node — so
/// a wedged member that is still taking local writes reads as still, which
/// it is on every origin that matters here. An origin this node itself
/// moved ahead on between two contacts joins the map without breaking the
/// run, because that is this node advancing, not the peer; an origin the
/// peer moved on breaks it, whether it caught up on that origin entirely or
/// only got closer.
///
/// The invariant the memo and the gate hold together: the count probe is
/// deferred only for a peer whose witnessed vector trails this node's
/// witnessed vector on some origin *and* is still advancing there.
///
/// Since ADR-148 it also carries the repairs planned against each peer:
/// what to ask the peer for on the next round that the position alone
/// would not ask for, keyed by the collection the repair is on behalf of.
/// Kept here for the same reason as the stall memo — it is read and written
/// inside the round, against the peer the round is with.
/// An origin is stalled only after at least this many answered probes, as well as the stall time.
pub const STALL_PROBES: u32 = 3;

/// (D1-a) One (peer, origin)'s stall: the plain figure it has stood at, since when, over how many answered
/// probes in a row D1-a (1) to (3) held.
#[derive(Debug, Clone, Copy)]
struct StallTrack {
    plain: Hlc,
    since: std::time::Instant,
    probes: u32,
}

#[derive(Debug, Default)]
pub struct PeerStalls {
    /// Whether this loop records, for its round report, each digest ask it sends and each repair it plans:
    /// set only where a round observer is wired up (`ReplicationConfig::on_round`), so that a loop no one observes
    /// keeps nothing. Recording changes nothing sent, and no time of sending.
    pub(crate) recording: bool,
    /// The digest asks this loop sent since the last report, with the peer each went to (`recording` only).
    pub(crate) recorded_asks: Vec<(NodeId, kimmy_storage::DigestAsk)>,
    /// The repairs this loop planned since the last report: peer, collection, kind (`recording` only).
    pub(crate) recorded_plans: Vec<(NodeId, CollectionId, Repair)>,
    /// The stall time ([`crate::ReplicationConfig::digest_stall`]), carried here from the loop's config or set
    /// by a row that drives its contacts by hand; `None` is the default.
    digest_stall: Option<std::time::Duration>,
    /// Per (peer, origin): the plain figure the origin has held, the first
    /// answered probe at which D1-a (1) to (3) all held, and how many answered probes in a row they have held at. In
    /// memory only: a restart starts the count again.
    stall_tracks: HashMap<(NodeId, kimmy_core::Origin), StallTrack>,
    /// The time a held pull's record is stamped with, where a test holds it.
    #[cfg(test)]
    hold_clock: Option<std::time::Instant>,
    /// The member whose loop this is, for the test's record of that loop.
    #[cfg(test)]
    member: Option<NodeId>,
    /// A record for each whole-database pull begun or loaded in this run, by peer.
    /// Read only for a pull held in `snapshots`; a pull that begins replaces it.
    holds: HashMap<NodeId, PullHold>,
    round: RoundNotes,
    by_peer: HashMap<NodeId, Stall>,
    /// How long a position stands still before it is [`PeerPosition::Frozen`]: [`FROZEN_AFTER`] where nothing is set
    /// ([`crate::ReplicationConfig::frozen_after`]).
    frozen_after: Option<Duration>,
    /// The peers whose check was made in this tick ahead of a count repair's window ([`pull_then_repair`]).
    checked_beside: BTreeSet<NodeId>,
    /// An ordinary pull's whole-database snapshot was completed: read by the round that has a count repair behind it.
    whole_pull_done: bool,
    /// The ticks opened while a replay was under way ([`Self::probe_of_a_replay`]).
    replay_probes: usize,
    /// How long a round asks for the pages of one collection's snapshot, set by the loop to its interval, so that what
    /// the peer writes meanwhile has its turn. `None` is the round's own deadline.
    pages_for: Option<Duration>,
    /// The vectors rounds have read since the loop last took them: each
    /// peer's `theirs`, for the lag gauge (ADR-175's addendum).
    vectors_read: Vec<(SocketAddr, VersionVector)>,
    /// This member's own block, sent with every `AskVersions` this tick
    /// (ADR-201); set by the loop at the start of a tick.
    local_facts: Option<Arc<crate::facts::Facts>>,
    /// The generation of `local_facts` (ADR-213).
    local_gen: Option<u64>,
    /// The member set, to say on each request what is held of the peer's block.
    members: Option<Members>,
    /// The blocks peers sent this tick, with the peer, until the loop takes them.
    facts_read: Vec<FactsRead>,
    /// What each answering peer's reply said it holds of this member's block,
    /// until the loop takes it.
    echoes_read: Vec<(NodeId, Option<crate::protocol::Echo>)>,
    /// Peers whose block this tick did not decode, until the loop takes them.
    facts_undecodable: Vec<NodeId>,
    /// What each contact's vector read showed, until the loop takes it: kept
    /// only for a round that then succeeded (ADR-202).
    reached_candidates: Vec<crate::catchup::Reached>,
    /// The catching-up marker (ADR-202): set when a peer answers a pull with
    /// `BeyondHorizon` and this node takes a whole-database snapshot, and the
    /// owner of the replay of this node's own origin.
    catch_up: Option<Arc<crate::catchup::CatchUp>>,
    /// The epoch each peer proved at the handshake of the contact that is about to run a round
    /// (ADR-274), set by the dial that made the contact: a replay serves the peer entries of its
    /// node up to this epoch and no further. A round that did not handshake (a test's) has none.
    peer_epochs: HashMap<NodeId, kimmy_core::Epoch>,
    /// Where this node stood behind each peer when its probe count was read,
    /// on the origins it then trailed that peer on (ADR-168) — the mirror of
    /// `by_peer`, so a member that is itself draining a backlog is not read
    /// as holding a different count from a member that has more of it.
    by_self: HashMap<NodeId, Stall>,
    /// Peers that have answered a digest request with digests (B3): only to
    /// these does this node pay for its own scan before asking, so a peer that
    /// predates the digest is not made to wait on one it will ignore.
    digest_capable: HashSet<NodeId>,
    /// The collections whose definition digest differed from each peer's at the
    /// last contact, so the next asks for their per-index detail (B3 half 2).
    /// Written by the loop after its fold, and pruned with the collection set
    /// and the members, so it cannot grow with what is gone.
    definition_detail: HashMap<NodeId, BTreeSet<CollectionId>>,
    repairs: HashMap<NodeId, Repairs>,
    /// The loop guard of the document repair (repair design section 4): what stops a
    /// repair that changes nothing from running for ever. In memory only (R6).
    ledger: RepairLedger,
    /// The time the ledger judges by, as a duration since the loop started, set by the
    /// loop at the start of each tick ([`Self::set_repair_clock`]).
    repair_clock: Duration,
    /// When each member was last in the live member list, as `repair_clock`: a member the
    /// live list lacks for less than [`MEMBER_GRACE`] is a member that is down, not removed
    /// (R7), and its loop-guard state stays.
    members_seen: BTreeMap<NodeId, Duration>,
    /// The refusals already counted for a standing finding, so a finding the plan gates
    /// refuse is counted once, not at every contact it stands (`too_large`, `disabled`,
    /// `skipped_count_repair`). Forgotten when the finding stops being reported.
    refusals_counted: HashSet<(NodeId, CollectionId, LedgerKind, DigestRepairOutcome)>,
    /// What the document repair counted since the loop last took it.
    repair_counts: RepairCounts,
    /// Peers that have sent a repair page with no tombstone horizon (a build before it), said
    /// once each: from such a peer nothing is young.
    no_horizon_said: HashSet<NodeId>,
    /// Snapshot pulls left to resume, one per peer (ADR-152): where the next
    /// page begins and what the completed snapshot grants, carried across
    /// rounds so a snapshot that does not fit one round goes on from its
    /// last page rather than page one. Beside the repairs for the reason
    /// they are here — written inside the round, against the peer the round
    /// is with — and written after every page, before the next frame, so a
    /// round the timeout cancels leaves the pages it applied recorded.
    snapshots: HashMap<NodeId, SnapshotProgress>,
    /// The pulls forgotten in memory (ADR-272), by peer and scope, whose stored rows are still to be cleared: the retention pass
    /// collects no options row while a pull is recorded, so a pull nobody will resume must not stay recorded. Taken by
    /// [`flush_forgotten_pulls`], which has the engine.
    forgotten_pulls: Vec<(NodeId, Option<CollectionId>)>,
    /// When each peer a pull is recorded with was first seen absent from the live member list, as `repair_clock`, until it is listed again
    /// ([`Self::pulls_of_unlisted_peers`]). In memory only: the grace starts again at a restart.
    pulls_absent_since: BTreeMap<NodeId, Duration>,
    /// Where each held span resumes against each peer (ADR-172), keyed by
    /// peer and origin: see [`PeerStalls::marks_to_ask`].
    marks_asked: HashMap<(NodeId, kimmy_core::Origin), SpanAsked>,
    /// The spans the last request to each peer named, with how many marks
    /// each covered, until [`PeerStalls::marks_served`] records the answer.
    marks_pending: HashMap<NodeId, Vec<(kimmy_storage::MarkedRange, Vec<Hlc>)>>,
    /// The spans each peer was last named in the log, by origin and upper
    /// bound, so the line is written when they change and not on every pull.
    marks_logged: HashMap<NodeId, Vec<(kimmy_core::Origin, Hlc)>>,
    /// The timing of the last window this node applied, until the loop takes
    /// it (ADR-175). The only place a pull's timing is carried, and not on the
    /// outcome: the batch is committed before the round's fallible tail — the
    /// divergence check is a network round trip — and a round that fails
    /// there, or that the timeout cancels, returns no outcome for work that
    /// was done. A second copy on the outcome would be right exactly when it
    /// is not needed, and a reader of it would lose those pulls silently.
    ///
    /// **One slot, not one per peer, and that is only sound under an
    /// invariant:** whoever calls [`sync_once_with`] with this `PeerStalls`
    /// takes the slot with [`PeerStalls::take_pull`] immediately after every
    /// call, whatever the call returned, before calling again. The
    /// replication loop is the one caller and does. A second caller that
    /// skipped the take would leave a timing for the next round to collect
    /// as its own, or have its own overwritten by the next.
    ///
    /// Deliberately not cleared anywhere else — not when a tick opens, not
    /// when a round begins. A defensive clear would make a timing wrongly
    /// left behind indistinguishable from none having been stored, and
    /// hide exactly the violation this invariant is written down to catch.
    pulled: std::collections::VecDeque<kimmy_storage::PullTiming>,
    /// What the rounds since this was last taken applied and counted, taken
    /// with [`PeerStalls::take_applied`] under the same invariant as
    /// `pulled`: recorded as each apply commits, so a round that fails after
    /// its apply still reports what the apply refused, declined and skipped
    /// (ADR-177).
    applied: AppliedCounts,
    /// Peers whose `BeyondHorizon` this member set aside rather than answer with a
    /// snapshot, and the tick each was set aside in (ADR-224). A peer is here from
    /// the moment it is set aside until a round with it is answered with a window.
    horizon_deferred: HashMap<NodeId, u64>,
    /// The tick the loop is in, for [`Self::horizon_decision`]. `0` for a bare
    /// `sync_once`, which has no tick.
    deferral_tick: u64,
    /// Whether the contact about to run may be set aside: the loop says so when
    /// another contact is waiting in the tick or a peer can be added to it.
    /// `false` for a bare `sync_once`, which snapshots at once.
    deferral_open: bool,
    /// Set by a round of the contact under way that is to be followed by another pass
    /// ([`goes_on`]); taken by the contact.
    goes_on: bool,
    /// The stalled entry the contact under way last went on for.
    gone_on_for: Option<kimmy_core::Stamp>,
    /// Route (a): remembered `(peer, id) -> created` holes where an existence repair received
    /// `ScopedRegisterAnswer::Physical` for a collection this member has no record of and whose
    /// creation is covered by this member's witnessed vector. Prevents re-asking in the same run.
    register_holes: HashMap<(NodeId, CollectionId), kimmy_core::Stamp>,
    /// Route (b): remembered `(peer, id) -> (created, parked)` where an unknown-collection fetch
    /// received `ScopedRegisterAnswer::Physical` with `created <= witnessed`. Prevents re-planning
    /// the fetch on subsequent stops.
    register_stops_remembered: HashMap<(NodeId, CollectionId), (kimmy_core::Stamp, bool)>,
    /// Route (b): `(peer, id) -> created` pairs currently standing stopped at an entry into a
    /// physical collection remembered above. Pruned when a record arrives or the peer leaves the
    /// live member list.
    register_stops_standing: HashMap<(NodeId, CollectionId), kimmy_core::Stamp>,
    /// Route (b): `(peer, id)` pairs already warned once in this run.
    register_stop_warned: HashSet<(NodeId, CollectionId)>,
    /// Route (c): `(peer, id)` pairs whose hidden-physical count-repair fallback refusal was
    /// already warned once in this run.
    hidden_count_fallback_warned: HashSet<(NodeId, CollectionId)>,
    /// Route (a)/(b): physical register answers whose `created` stamp sat above this member's
    /// witnessed vector (guard counter, not a hole).
    register_answer_above_vector: usize,
    /// Route (c): count-repair fallbacks on a held hidden physical refused without a scoped pull.
    count_repair_hidden_refused: usize,
    /// One-at-a-time gate, reservation, cooldowns, and silence clock for planned whole-database
    /// repair pulls.
    whole_pull_gate: crate::whole_pull_gate::WholePullGate,
    /// Per-peer register divergence detector, confirmation, candidate selection, and door state.
    register_divergence: crate::register_repair::RegisterDivergenceState,
    /// Own parked stamps withheld from each peer for want of a vouch (`without_what_is_not_vouched`).
    marks_withheld: HashMap<NodeId, BTreeSet<kimmy_core::Stamp>>,
    /// Own parked stamps whose release was declined at apply for want of a vouch (`marks_ask_again`).
    marks_declined: HashMap<NodeId, BTreeSet<kimmy_core::Stamp>>,
    /// Instant page 1 (`after == None`) was asked for each active whole-database pull in this
    /// run: used so only a whole pull begun at or after a peer's horizon wait ended answers it.
    whole_first_page_asked_at: HashMap<NodeId, std::time::Instant>,
}

/// Which route planned a scoped `Repair::Snapshot`, so a `ScopedRegisterAnswer::Physical` reply
/// is handled by the route that asked for it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum SnapshotOrigin {
    #[default]
    Other,
    Existence,
    UnknownFetch,
}

/// What a round does when its peer answers `BeyondHorizon` to an ordinary pull.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HorizonDecision {
    /// Take the whole-database snapshot from this peer now.
    Snapshot,
    /// Set the peer aside; the tick's other contacts get this member first.
    Defer,
}

/// The counts a committed apply produced that a round's report carries.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AppliedCounts {
    /// Schema-change entries the apply took as applied —
    /// `SyncOutcome::ddl`, not those whose entry this node already held;
    /// see `RoundReport::ddl_applied`.
    pub ddl_applied: usize,
    /// Schema-change entries this node already held as sent —
    /// `SyncOutcome::ddl_held`; see `RoundReport::ddl_held`.
    pub ddl_held: usize,
    pub ddl_refused: usize,
    pub ddl_declined: usize,
    pub unknown_collection: usize,
    pub deferred: usize,
    /// Batches stopped at a creation waiting for the drop purger (ADR-189).
    pub purge_pending: usize,
    /// Batches stopped at an entry or state of a `field` collection whose clock is past the bound (U1):
    /// `SyncOutcome::clock_refused`, summed.
    pub clock_refused: usize,
}

/// Local apply time a round's deadline does not charge the peer for
/// (ADR-177). A round is bounded because a peer can be slow or silent; this
/// node's own apply, however long it takes, says nothing about the peer.
struct RoundClock {
    applying_nanos: std::sync::atomic::AtomicU64,
    /// How long after the last frame heard the round still sends on its connection
    /// ([`STREAM_REUSE_WITHIN`]); a field so a test can shorten it.
    reuse_within: Duration,
    /// When the peer last spoke on this round's connection: the serving side's idle
    /// bound runs from there, through any apply.
    heard: parking_lot::Mutex<Instant>,
    /// Whether this round has decoded at least one reply frame from the peer.
    heard_any: std::sync::atomic::AtomicBool,
    /// `false` once a late/unread frame may still arrive on the stream (e.g.
    /// `ReplayServed::OutOfStep`), preventing reuse in a peer stream pool.
    stream_in_step: std::sync::atomic::AtomicBool,
    /// Quiet too long whatever the time.
    #[cfg(test)]
    quiet: std::sync::atomic::AtomicBool,
}

impl Default for RoundClock {
    fn default() -> Self {
        Self {
            applying_nanos: Default::default(),
            reuse_within: STREAM_REUSE_WITHIN,
            heard: parking_lot::Mutex::new(Instant::now()),
            heard_any: std::sync::atomic::AtomicBool::new(false),
            stream_in_step: std::sync::atomic::AtomicBool::new(true),
            #[cfg(test)]
            quiet: std::sync::atomic::AtomicBool::new(false),
        }
    }
}

impl RoundClock {
    /// A frame was just read from the peer.
    fn heard_now(&self) {
        *self.heard.lock() = Instant::now();
        self.heard_any.store(true, std::sync::atomic::Ordering::Relaxed);
    }

    fn heard_any(&self) -> bool {
        self.heard_any.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn last_heard(&self) -> Instant {
        *self.heard.lock()
    }

    fn mark_out_of_step(&self) {
        self.stream_in_step.store(false, std::sync::atomic::Ordering::Relaxed);
    }

    fn stream_in_step(&self) -> bool {
        self.stream_in_step.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Whether the connection has been quiet so long that the serving side may have
    /// ended it: asked before **every** request that can follow an apply (a replay
    /// page's, a window's, the divergence check), since any of them may follow a
    /// long one.
    fn quiet_too_long(&self) -> bool {
        #[cfg(test)]
        if self.quiet.load(std::sync::atomic::Ordering::Relaxed) {
            return true;
        }
        self.heard.lock().elapsed() >= self.reuse_within
    }
}

impl RoundClock {
    fn applied_for(&self, took: Duration) {
        let nanos = u64::try_from(took.as_nanos()).unwrap_or(u64::MAX);
        self.applying_nanos.fetch_add(nanos, std::sync::atomic::Ordering::Relaxed);
    }

    fn applying(&self) -> Duration {
        Duration::from_nanos(self.applying_nanos.load(std::sync::atomic::Ordering::Relaxed))
    }
}

/// Run `round` with `limit` on the time it spends outside this node's own
/// applies: the deadline moves on by however long each apply took. The apply
/// is synchronous inside the round's poll, so a plain timeout could not cut
/// it short anyway; it only failed the round at the next await after it,
/// and counted a slow local apply as a failure of a peer that had answered
/// at once.
async fn within_exchange_budget<F: std::future::Future>(
    limit: Duration,
    clock: &RoundClock,
    round: F,
) -> Option<F::Output> {
    let started = tokio::time::Instant::now();
    tokio::pin!(round);
    loop {
        let deadline = started + limit + clock.applying();
        tokio::select! {
            biased;
            out = &mut round => return Some(out),
            () = tokio::time::sleep_until(deadline) => {
                if tokio::time::Instant::now() >= started + limit + clock.applying() {
                    return None;
                }
            }
        }
    }
}

/// Where one origin's held span resumes against one peer (ADR-172).
#[derive(Clone, Debug)]
struct SpanAsked {
    /// Where the next request for this origin's span starts: past every entry
    /// of it the peer has served, or past its top once a window reached the
    /// peer's tail.
    resume: Hlc,
    /// The marks below `resume` when this was last asked, ascending. A mark
    /// below `resume` that is not among them was added where no window from
    /// this peer has walked, so the record is dropped and the span asked from
    /// its bottom. Kept as the stamps rather than a count: a mark released and
    /// a lower one added in the same interval leave a count unchanged.
    below: Vec<Hlc>,
    /// When the record last moved.
    at: std::time::Instant,
}

/// How long a span's resume point stands before the span is asked from its
/// bottom again (ADR-172): once the span is dropped, the bound on how long a
/// release waits when the peer takes a missing entry below the resume point,
/// by restore, a replay, or its own release on an origin gone quiet, which
/// moves nothing this node can see. Every window that serves the span
/// refreshes the record, so it does not run while the span is still named. Entries below the resume point were walked and did not carry the
/// entry, so no other signal reopens them. Five minutes is the repair
/// cooldown's length at the default interval.
pub const MARKS_REASK_AFTER: Duration = Duration::from_secs(300);

/// The stamp a pull asks from, when no repair is planned (ADR-171, ADR-172).
///
/// This node's threshold on the peer, as `VersionVector::behind` gives it.
/// **Never lowered for a span**: a sender that reads `marked` lowers its own
/// scan start to the spans, and one that predates the field would serve every
/// entry from a lowered stamp, the drain ADR-171 removed. When this node is
/// behind on nothing but names spans, the highest stamp the peer advertises:
/// a sender that reads `marked` serves the spans, and one that does not
/// serves the entries at or above that stamp, which this node already holds.
/// `None` when there is nothing to ask.
pub fn entries_threshold(
    mine: &VersionVector,
    theirs: &VersionVector,
    marked: &[kimmy_storage::MarkedRange],
) -> Option<Hlc> {
    mine.behind(theirs).or_else(|| {
        (!marked.is_empty()).then(|| theirs.iter().map(|(_, hlc)| hlc).max().unwrap_or(Hlc::ZERO))
    })
}

/// How a round repairs a hole against one peer (ADR-148).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Repair {
    /// Ask the peer for its oplog from this stamp — below this node's
    /// position — window by window until a window reaches the peer's tail.
    /// Everything this node already holds is superseded on the way; what it
    /// lacks lands. A floor the peer no longer retains becomes a snapshot.
    Replay { from: Hlc },
    /// Pull the peer's snapshot: current state, collections included. What
    /// a collection this node lacks outright needs, since the oplog window
    /// that carries its documents has already lost its creation.
    Snapshot,
    /// Pull the peer's scoped snapshot of the collection under
    /// [`kimmy_storage::SnapshotPolicy::Converge`]: **documents only**, applied
    /// over rows this member already holds. The repair of a confirmed cut-digest
    /// finding. It restores no definition, drops nothing, plans no shadow
    /// repair, and never persists, resumes or forgets a stored cursor.
    Converge,
    /// Pull the first page of the peer's scoped snapshot of the collection under
    /// [`kimmy_storage::SnapshotPolicy::Definitions`]: of it, build at most one plain
    /// index this member lacks. The repair of a confirmed definition finding. The pull
    /// ends after its one page; no document is applied.
    Definitions,
    /// Pull the peer's whole-database snapshot (scope `None`, policy `All`) to discharge pending
    /// register repair records. Governed by `WholePullGate`, not gated by `divergence_repair`.
    Register,
    /// Pull the peer's whole-database snapshot (scope `None`, policy `All`) to heal a confirmed
    /// count divergence on a held hidden physical past replay. Governed by `WholePullGate`.
    HiddenPhysicalWhole,
    /// Pull the peer's whole-database snapshot (scope `None`, policy `All`) to answer a replay
    /// refused beyond the peer's horizon for the catch-up wait. Governed by `WholePullGate`,
    /// not gated by `divergence_repair`.
    ReplayBeyondHorizon,
}

/// What a repair is for, which keys the planner: the count half's repairs and the
/// digest's are separate repairs of one collection, each with its own cooldown, so
/// neither half's bookkeeping can erase the other's.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum RepairKind {
    /// A confirmed count or existence finding: a replay or a snapshot.
    Count,
    /// A confirmed cut-digest finding: a `Converge` pull.
    Digest,
    /// A confirmed definition finding: a `Definitions` pull.
    Definition,
    /// A register divergence or hidden-physical whole-database repair.
    Register,
}

impl Repairs {
    /// Take what the active repair accumulated, leaving the next repair a clean slate.
    fn take_end_data(&mut self) -> EndData {
        EndData {
            tally: std::mem::take(&mut self.tally),
            left_ids: std::mem::take(&mut self.left_ids),
            definitions: std::mem::take(&mut self.definitions),
            definitions_left: std::mem::take(&mut self.definitions_left),
        }
    }
}

impl RepairKind {
    /// The loop guard's kind for a repair that has one (the count and register halves have none).
    fn ledger(self) -> Option<LedgerKind> {
        match self {
            RepairKind::Count | RepairKind::Register => None,
            RepairKind::Digest => Some(LedgerKind::Digest),
            RepairKind::Definition => Some(LedgerKind::Definition),
        }
    }
}

impl Repair {
    /// The kind of finding this repair answers.
    pub fn kind(self) -> RepairKind {
        match self {
            Repair::Replay { .. } | Repair::Snapshot => RepairKind::Count,
            Repair::Converge => RepairKind::Digest,
            Repair::Definitions => RepairKind::Definition,
            Repair::Register | Repair::HiddenPhysicalWhole | Repair::ReplayBeyondHorizon => {
                RepairKind::Register
            }
        }
    }

    /// The snapshot policy a pull for this repair applies its pages under.
    fn policy(self) -> kimmy_storage::SnapshotPolicy {
        match self {
            Repair::Converge => kimmy_storage::SnapshotPolicy::Converge,
            Repair::Definitions => kimmy_storage::SnapshotPolicy::Definitions,
            Repair::Replay { .. }
            | Repair::Snapshot
            | Repair::Register
            | Repair::HiddenPhysicalWhole
            | Repair::ReplayBeyondHorizon => kimmy_storage::SnapshotPolicy::All,
        }
    }
}

/// How a document repair ended, or was refused before it started: the `outcome` label
/// of `kimmy_sync_digest_repairs_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DigestRepairOutcome {
    /// The pull ran to its end.
    Applied,
    /// A plan gate: the collection holds more live documents than
    /// `cluster.repair_max_documents`.
    TooLarge,
    /// `REPAIR_ATTEMPTS` rounds applied nothing.
    Abandoned,
    /// A peer error, a stop, a drop, a whole-database pull taking the peer over,
    /// a cancellation (the loop guard's R1).
    Transient,
    /// A count repair of the collection is queued, active or cooling.
    SkippedCountRepair,
    /// A plan gate: `cluster.divergence_repair` is off.
    Disabled,
}

impl DigestRepairOutcome {
    pub const ALL: [Self; 6] = [
        Self::Applied,
        Self::TooLarge,
        Self::Abandoned,
        Self::Transient,
        Self::SkippedCountRepair,
        Self::Disabled,
    ];

    /// The outcomes of a definition repair: the document repair's, without the one about a
    /// count repair of the collection.
    pub const DEFINITION: [Self; 5] =
        [Self::Applied, Self::TooLarge, Self::Abandoned, Self::Transient, Self::Disabled];

    pub const fn label(self) -> &'static str {
        match self {
            Self::Applied => "applied",
            Self::TooLarge => "too_large",
            Self::Abandoned => "abandoned",
            Self::Transient => "transient",
            Self::SkippedCountRepair => "skipped_count_repair",
            Self::Disabled => "disabled",
        }
    }

    pub const fn index(self) -> usize {
        self as usize
    }
}

/// What the loop guard made of a repair at its compared probe: the `result` label of
/// `kimmy_sync_digest_repair_judgements_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Judgement {
    Effective,
    Ineffective,
    /// The deadline passed with no compared probe.
    Unjudged,
    /// The collection was stopped for recurring.
    Recurring,
}

impl Judgement {
    pub const ALL: [Self; 4] =
        [Self::Effective, Self::Ineffective, Self::Unjudged, Self::Recurring];

    pub const fn label(self) -> &'static str {
        match self {
            Self::Effective => "effective",
            Self::Ineffective => "ineffective",
            Self::Unjudged => "unjudged",
            Self::Recurring => "recurring",
        }
    }

    pub const fn index(self) -> usize {
        self as usize
    }
}

/// What a document repair's pages did, by row: the `result` label of
/// `kimmy_sync_digest_repair_rows_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowResult {
    Applied,
    /// Young lost inserts written.
    Created,
    /// Live rows this member held nothing for and the policy did not write.
    Left,
    /// Tombstone rows this member held nothing for.
    LeftTombstone,
    /// Rows that addressed a life this member has buried.
    Superseded,
}

impl RowResult {
    pub const ALL: [Self; 5] =
        [Self::Applied, Self::Created, Self::Left, Self::LeftTombstone, Self::Superseded];

    pub const fn label(self) -> &'static str {
        match self {
            Self::Applied => "applied",
            Self::Created => "created",
            Self::Left => "left",
            Self::LeftTombstone => "left_tombstone",
            Self::Superseded => "superseded",
        }
    }

    pub const fn index(self) -> usize {
        self as usize
    }
}

/// The document repair's counters since the loop last took them
/// ([`PeerStalls::take_repair_counts`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RepairCounts {
    pub digest_repairs: [usize; DigestRepairOutcome::ALL.len()],
    pub digest_judgements: [usize; Judgement::ALL.len()],
    pub digest_rows: [usize; RowResult::ALL.len()],
    /// The definition repair's ends and plan gates (`DigestRepairOutcome`, with
    /// `skipped_count_repair` never used).
    pub definition_repairs: [usize; DigestRepairOutcome::ALL.len()],
    pub definition_judgements: [usize; DefinitionJudgement::ALL.len()],
    /// What the repair's pages did with their indexes (`kimmy_storage::DEFINITION_RESULTS`).
    pub definition_indexes: [usize; kimmy_storage::DEFINITION_RESULTS.len()],
    /// Definition floors adopted from peers through the definition probe.
    pub definition_floors_adopted: usize,
}

impl RepairCounts {
    pub fn add(&mut self, other: &RepairCounts) {
        for (a, b) in self.digest_repairs.iter_mut().zip(other.digest_repairs) {
            *a += b;
        }
        for (a, b) in self.digest_judgements.iter_mut().zip(other.digest_judgements) {
            *a += b;
        }
        for (a, b) in self.digest_rows.iter_mut().zip(other.digest_rows) {
            *a += b;
        }
        for (a, b) in self.definition_repairs.iter_mut().zip(other.definition_repairs) {
            *a += b;
        }
        for (a, b) in self.definition_judgements.iter_mut().zip(other.definition_judgements) {
            *a += b;
        }
        for (a, b) in self.definition_indexes.iter_mut().zip(other.definition_indexes) {
            *a += b;
        }
        self.definition_floors_adopted += other.definition_floors_adopted;
    }
}

/// The INFO line that reports a repair's end, and the WARN for rows a document repair left
/// or indexes a definition repair left (repair design section 15.2). Fields are structured; the texts are fixed.
fn log_repair_end(
    peer: NodeId,
    collection: CollectionId,
    kind: RepairKind,
    outcome: DigestRepairOutcome,
    data: &EndData,
) {
    let (tally, left_ids, definitions) = (&data.tally, &data.left_ids, &data.definitions);
    let outcome = outcome.label();
    match kind {
        RepairKind::Digest => {
            let first_ids: Vec<String> = left_ids.iter().map(ToString::to_string).collect();
            info!(
                peer = %peer,
                collection = %collection,
                kind = "digest",
                outcome,
                applied = tally.applied,
                created = tally.created,
                left = tally.left,
                left_tombstone = tally.left_tombstone,
                superseded = tally.superseded,
                first_ids = ?first_ids,
                "a divergence repair ended"
            );
            if tally.left > 0 {
                warn!(
                    peer = %peer,
                    collection = %collection,
                    left = tally.left,
                    first_ids = ?first_ids,
                    "a divergence repair left rows it will not write; the operator rule in \
                     operations.md decides"
                );
            }
        }
        RepairKind::Definition => {
            let skipped = definitions.rival
                + definitions.unique
                + definitions.ttl
                + definitions.history
                + definitions.tombstoned
                + definitions.ambiguous
                + definitions.gone
                + definitions.too_large;
            info!(
                peer = %peer,
                collection = %collection,
                kind = "definition",
                outcome,
                built = definitions.built,
                refused = definitions.refused,
                skipped,
                rival = definitions.rival,
                unique = definitions.unique,
                ttl = definitions.ttl,
                history = definitions.history,
                tombstoned = definitions.tombstoned,
                ambiguous = definitions.ambiguous,
                "a divergence repair ended"
            );
            // A gone end is transient and retried, not a remainder for the operator.
            if skipped > definitions.gone {
                warn!(
                    peer = %peer,
                    collection = %collection,
                    built = definitions.built,
                    unique = definitions.unique,
                    ttl = definitions.ttl,
                    rival = definitions.rival,
                    history = definitions.history,
                    tombstoned = definitions.tombstoned,
                    ambiguous = definitions.ambiguous,
                    gone = definitions.gone,
                    too_large = definitions.too_large,
                    left = ?data.definitions_left,
                    "a definition repair left indexes it will not build; the operator rule in \
                     operations.md decides"
                );
            }
        }
        RepairKind::Count | RepairKind::Register => {}
    }
}

/// What the loop guard made of a definition repair at its compared definition digest: the
/// `result` label of `kimmy_sync_definition_repair_judgements_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DefinitionJudgement {
    Effective,
    Ineffective,
    /// The comparison came back explained by a refusal hint: the repair was refused by this
    /// build. Not effective; the finding un-confirms and the planner stops.
    Explained,
    /// No compared definition digest arrived within the deadline.
    Unjudged,
}

impl DefinitionJudgement {
    pub const ALL: [Self; 4] =
        [Self::Effective, Self::Ineffective, Self::Explained, Self::Unjudged];

    pub const fn label(self) -> &'static str {
        match self {
            Self::Effective => "effective",
            Self::Ineffective => "ineffective",
            Self::Explained => "explained",
            Self::Unjudged => "unjudged",
        }
    }

    pub const fn index(self) -> usize {
        self as usize
    }
}

/// What the repair under way has written so far, for the line that reports its end and
/// for the loop guard's idea of progress.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Tally {
    pub applied: usize,
    pub created: usize,
    pub left: usize,
    pub left_tombstone: usize,
    pub superseded: usize,
    /// Of `applied` and `created`, the rows at or below the cut of the finding that planned
    /// the repair.
    pub applied_at_cut: usize,
    pub created_at_cut: usize,
    /// For a definition repair: the indexes it built (R3's progress for the kind).
    pub built: usize,
}

impl Tally {
    /// R3's progress for a document repair: it wrote a row **at or below the cut of the
    /// finding**. Under live writes almost every pull also applies tail rows above the cut,
    /// which ordinary replication brings as well; counting those would lower the level on
    /// nearly every repair and a standing ambiguous id would never climb to the cap.
    fn made_progress(&self) -> bool {
        self.applied_at_cut + self.created_at_cut > 0
    }
}

/// What the repair under way accumulated, taken when it ends so the line that reports its end
/// is its own and the next repair against the peer starts clean.
#[derive(Debug, Default)]
struct EndData {
    tally: Tally,
    left_ids: Vec<kimmy_core::DocId>,
    definitions: kimmy_storage::DefinitionRestore,
    definitions_left: Vec<String>,
}

/// Why a document repair was not planned (the planner's answer to a confirmed finding).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DigestPlan {
    Planned,
    /// Queued, active, or cooling already.
    Duplicate,
    /// A count repair of the collection is queued, active or cooling.
    SkippedCountRepair,
    /// A whole-database pull is pending for the peer.
    WholeDatabasePending,
    /// The loop guard said no.
    Held(MayPlan),
}

/// The repairs planned against one peer.
#[derive(Debug, Default)]
struct Repairs {
    /// What the active repair has written (a document repair).
    tally: Tally,
    /// The cut of the finding each queued document repair was planned for, and of the one
    /// active: what its pages' rows are counted against for progress.
    cuts: BTreeMap<CollectionId, VersionVector>,
    active_cut: VersionVector,
    /// The ids of the first live rows the active document repair left, and what the active
    /// definition repair did with its page's indexes, for the line that reports its end.
    left_ids: Vec<kimmy_core::DocId>,
    definitions: kimmy_storage::DefinitionRestore,
    definitions_left: Vec<String>,
    /// A Converge repair is handed out once per contact and the contact after it is an
    /// ordinary one, so a repair of a large collection cannot starve this peer's ordinary
    /// replication (repair design section 2.6). `handed` is set once the contact has had its
    /// Converge pull, `rest_next` makes the next contact the ordinary one, and `resting` is
    /// that contact.
    handed: bool,
    rest_next: bool,
    resting: bool,
    /// The size gate of each queued definition repair, and of the one active
    /// (`cluster.repair_max_index_documents`).
    limits: BTreeMap<CollectionId, u64>,
    active_limit: u64,
    /// The most rows (documents and tombstones) each queued Converge repair may walk,
    /// and the active one: sized from the collection when it was planned, so a
    /// collection that keeps growing under the pull cannot make it chase the tail for
    /// ever (0: unbounded).
    row_bounds: BTreeMap<CollectionId, usize>,
    active_row_bound: usize,
    /// Which route planned each queued scoped snapshot repair, and the active one.
    snapshot_origins: BTreeMap<CollectionId, SnapshotOrigin>,
    active_snapshot_origin: SnapshotOrigin,
    /// The repair in progress, and the collection it is for.
    active: Option<(CollectionId, Repair)>,
    /// Where the replay in progress ends, from its first window on ([`PeerStalls::replay_until`]).
    active_until: Option<Hlc>,
    /// The replays set aside for the fetch of a collection that a pull stopped at: the end each had, and its rounds
    /// without progress. Where it goes on from is in `queued`, with the replay (ADR-324).
    set_aside: BTreeMap<CollectionId, (Option<Hlc>, u32)>,
    /// How long the peer took over the last window of the repair in progress, and whether the next one has a round to
    /// itself: the last found no room behind the pull, or one of the two did not come back (ADR-324).
    window_took: Duration,
    window_owed: bool,
    /// Consecutive rounds the repair in progress has been handed out for
    /// without making progress — a round that failed, or a snapshot round
    /// that applied no page. Counted when the next round opens, from
    /// `advanced`; reset by a round that advanced. At [`REPAIR_ATTEMPTS`]
    /// the repair is abandoned and takes the cooldown, so a repair that
    /// cannot complete costs the same as one that can rather than retrying
    /// every round for the life of the process.
    stalled: u32,
    /// Whether the round last handed the repair advanced it — a replay's
    /// window moved, a snapshot's page landed (ADR-152). Read and cleared
    /// when the next round opens, so that round is the first of a new run
    /// rather than the second: the count is incremented before a round
    /// runs, because a round that fails never returns here, and a reset
    /// inside the round would otherwise leave the advancing round counted.
    advanced: bool,
    /// Planned behind it, one per collection per kind.
    queued: BTreeMap<(CollectionId, RepairKind), Repair>,
    /// Collections repaired against this peer, with the contacts since: not
    /// repaired again until the check reports them clear, or
    /// [`REPAIR_COOLDOWN_ROUNDS`] contacts have passed — so a divergence a
    /// repair cannot close costs one repair per cooldown, not one per
    /// contact.
    done: BTreeMap<(CollectionId, RepairKind), u32>,
    /// Whether this tick's contact with the peer has already been counted
    /// against the cooldowns above (ADR-157). Cleared by
    /// [`PeerStalls::tick_opened`].
    ///
    /// A tick makes several pulls at a peer while it is draining a backlog,
    /// and each one asks [`PeerStalls::repair_due`] what to run — but the
    /// cooldown is a wall-clock measure wearing a round's clothing, sixty
    /// rounds being five minutes at the default interval. Counted per pull
    /// it would expire in seconds during exactly the backlog a repair must
    /// not be competing with for the tick's budget.
    counted: bool,
}

impl Repairs {
    /// The collection a pull stopped at because this member has no record of it, while its fetch is queued.
    fn unknown_fetch(&self) -> Option<CollectionId> {
        self.snapshot_origins
            .iter()
            .filter(|(_, origin)| **origin == SnapshotOrigin::UnknownFetch)
            .map(|(collection, _)| *collection)
            .find(|collection| {
                self.queued.get(&(*collection, RepairKind::Count)) == Some(&Repair::Snapshot)
            })
    }
}

/// Contacts with a peer after which a collection repaired against it may be
/// repaired again without the check having reported it clear in between
/// (ADR-148). A contact is a peer per sync tick, however many pulls the tick
/// made at it (ADR-157). Sixty is five minutes at the default interval: long
/// enough
/// that a divergence a repair cannot close — a definition this build
/// refuses, say — does not cost a replay every round, short enough that a
/// hole reopened after a repair is not left for the life of the process.
pub const REPAIR_COOLDOWN_ROUNDS: u32 = 60;

/// The most pages one Converge round pulls, and the longest it runs: a repair of a large
/// collection is O(collection), and its round must not starve the peer's ordinary replication
/// (repair design section 2.6). At 512 documents a page, 20 pages is about 10,000 documents. The
/// round after it is an ordinary one, and the repair resumes in memory on the round after that.
pub const CONVERGE_ROUND_PAGES: usize = 20;
pub const CONVERGE_ROUND_TIME: Duration = Duration::from_secs(10);

#[cfg(test)]
thread_local! {
    /// A test's own page cap for a Converge round, on the thread its round runs on.
    static TEST_CONVERGE_ROUND_PAGES: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

fn converge_round_pages() -> usize {
    #[cfg(test)]
    if let Some(cap) = TEST_CONVERGE_ROUND_PAGES.with(std::cell::Cell::get) {
        return cap;
    }
    CONVERGE_ROUND_PAGES
}

/// How long a member may be absent from the live member list before the loop guard forgets it
/// (R7). Long enough for a restart, a partition or a maintenance window; a removed member's
/// state is a few bytes and goes after it.
pub const MEMBER_GRACE: Duration = Duration::from_secs(12 * 3600);

/// Rounds a repair may be handed out for without advancing before it is
/// abandoned and takes the cooldown (ADR-148).
///
/// A replay advances every round that completes — its window moves — and a
/// snapshot advances on every page it applies, across rounds (ADR-152), so
/// a repair that does not advance is one whose round keeps failing before a
/// page lands. Before ADR-152 a snapshot advanced only by completing inside
/// `REQUEST_TIMEOUT`, and one of a large database was exactly the repair
/// that could keep not finishing; now it is abandoned only when three
/// rounds in a row apply nothing.
/// Three, for the reason [`FROZEN_CONTACTS`] is three: one is a peer
/// having a bad moment, three in a row is a repair that is not going to
/// complete on this route, and the cooldown then keeps it to one attempt
/// every few minutes instead of one every round.
pub const REPAIR_ATTEMPTS: u32 = 3;

/// One peer's remembered position and how long it has held it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Stall {
    /// When the remembered positions were first seen where they are.
    since: std::time::Instant,
    /// The peer's processed position, as of the last checked contact, on
    /// every origin it then trailed this node on.
    trailing: BTreeMap<kimmy_core::Origin, Hlc>,
    /// Consecutive checked contacts on which every remembered position came
    /// back unchanged.
    unchanged: u32,
    /// Whether a not-moved sighting has already been recorded for this peer
    /// since its contact was last opened (ADR-195): a still position seen
    /// again before the next open does not record a second one. Cleared by
    /// [`PeerStalls::tick_opened`], on the same open a checked contact's
    /// several pulls, or a whole chain of reset ticks continuing one, share.
    /// A position that *moved* is always recorded, whatever this flag says:
    /// it only throttles repeating "nothing changed".
    counted_this_open: bool,
}

impl Stall {
    fn at(now: std::time::Instant) -> Self {
        Self { since: now, trailing: BTreeMap::new(), unchanged: 0, counted_this_open: false }
    }

    /// Fold in one checked contact at `now`: what trails now, and whether every position remembered came back unchanged.
    /// The answer is whether they have stood for [`FROZEN_CONTACTS`] contacts and for `after`.
    ///
    /// A not-moved sighting already recorded since this contact was last
    /// opened does not count again (ADR-195): a moved position always
    /// does, whatever the timing. Otherwise a rapid run of pulls inside
    /// one open -- several pulls of one contact, or a whole chain of
    /// reset ticks continuing it -- could reach `FROZEN_CONTACTS` far
    /// faster than three actually-opened contacts would.
    fn fold(
        &mut self,
        trailing: BTreeMap<kimmy_core::Origin, Hlc>,
        still: bool,
        now: std::time::Instant,
        after: Duration,
    ) -> PeerPosition {
        if !still {
            self.since = now;
        }
        if !(still && self.counted_this_open) {
            self.unchanged = if still { self.unchanged.saturating_add(1) } else { 0 };
            self.counted_this_open = true;
        }
        self.trailing = trailing;
        let stood =
            self.unchanged >= FROZEN_CONTACTS && now.saturating_duration_since(self.since) >= after;
        if stood { PeerPosition::Frozen } else { PeerPosition::Advancing }
    }
}

impl PeerStalls {
    pub fn new() -> Self {
        Self::default()
    }

    /// With [`FROZEN_CONTACTS`] alone to say that a peer is frozen: for a test whose contacts take no time.
    #[cfg(test)]
    pub(crate) fn by_contacts() -> Self {
        Self { frozen_after: Some(Duration::ZERO), ..Self::default() }
    }

    /// (D1-a) Judge each origin's stall against `peer` from one answered probe's `marks`. An origin is STALLED
    /// where, on every answered probe over at least the stall time and at least [`STALL_PROBES`] of them, (1) the plain
    /// figure has not moved, (2) one side or the other holds a record or a bare tombstone above it, and (3) neither
    /// side's version vector is above it. Any one failing starts the count again.
    fn note_stalls(&mut self, peer: NodeId, marks: &kimmy_storage::DigestMarks) {
        let now = std::time::Instant::now();
        let origins: std::collections::BTreeSet<kimmy_core::Origin> = marks
            .plain
            .iter()
            .map(|(o, _)| o)
            .chain(marks.peer_above.iter().map(|(o, _)| o))
            .chain(marks.mine_above.iter().map(|(o, _)| o))
            .collect();
        // An origin this probe names nothing of has no stall left against the peer.
        self.stall_tracks.retain(|(p, o), _| *p != peer || origins.contains(o));
        for origin in origins {
            let plain = marks.plain.get(origin);
            let held_above =
                marks.peer_above.get(origin) > plain || marks.mine_above.get(origin) > plain;
            let version_above = marks.peer_version_above.get(origin) > plain
                || marks.mine_version_above.get(origin) > plain;
            let key = (peer, origin);
            if !held_above || version_above {
                self.stall_tracks.remove(&key);
                continue;
            }
            match self.stall_tracks.get_mut(&key) {
                Some(track) if track.plain == plain => track.probes += 1,
                _ => {
                    self.stall_tracks.insert(key, StallTrack { plain, since: now, probes: 1 });
                }
            }
        }
    }

    /// (D1-a and D1-b) The origins this side holds STALLED against `peer`: raised in the next ask's cut.
    pub(crate) fn raised(&self, peer: NodeId) -> std::collections::BTreeSet<kimmy_core::Origin> {
        let stall = self.digest_stall();
        self.stall_tracks
            .iter()
            .filter(|((p, _), track)| {
                *p == peer && track.probes >= STALL_PROBES && track.since.elapsed() >= stall
            })
            .map(|((_, origin), _)| *origin)
            .collect()
    }

    /// Set the stall time this loop's comparisons will judge by.
    pub fn set_digest_stall(&mut self, stall: std::time::Duration) {
        self.digest_stall = Some(stall);
    }

    /// The stall time this loop holds: the one set, or the default ([`crate::DEFAULT_DIGEST_STALL`]): what
    /// `raised` judges by.
    pub fn digest_stall(&self) -> std::time::Duration {
        self.digest_stall.unwrap_or(crate::DEFAULT_DIGEST_STALL)
    }

    /// Keep, from now, a record of each digest ask sent and each repair planned (`take_recorded`). Record only:
    /// nothing sent, and no time of sending, changes.
    pub fn record(&mut self, on: bool) {
        self.recording = on;
    }

    /// The asks sent and the repairs planned since the last take, emptied.
    #[allow(clippy::type_complexity)]
    pub fn take_recorded(
        &mut self,
    ) -> (Vec<(NodeId, kimmy_storage::DigestAsk)>, Vec<(NodeId, CollectionId, Repair)>) {
        (std::mem::take(&mut self.recorded_asks), std::mem::take(&mut self.recorded_plans))
    }

    /// Note the epoch `node` proved at the handshake of the contact the next round runs on.
    pub(crate) fn note_peer_epoch(&mut self, node: NodeId, epoch: kimmy_core::Epoch) {
        self.peer_epochs.insert(node, epoch);
    }

    /// The collections to ask `peer` for the definition detail of, at the next
    /// contact.
    pub fn definition_detail(&self, peer: &NodeId) -> Vec<CollectionId> {
        self.definition_detail
            .get(peer)
            .map(|set| set.iter().copied().collect())
            .unwrap_or_default()
    }

    /// Set the collections to ask `peer` for the definition detail of; an empty
    /// set forgets the peer.
    pub fn set_definition_detail(&mut self, peer: NodeId, detail: BTreeSet<CollectionId>) {
        if detail.is_empty() {
            self.definition_detail.remove(&peer);
        } else {
            self.definition_detail.insert(peer, detail);
        }
    }

    /// Forget the detail of a collection this node no longer holds and of a
    /// peer that is no longer a member (`peers` is `None` when the members are
    /// not known, and only the collections are pruned).
    pub fn retain_definition_detail(
        &mut self,
        peers: Option<&BTreeSet<NodeId>>,
        held: &BTreeSet<CollectionId>,
    ) {
        self.definition_detail.retain(|peer, set| {
            set.retain(|id| held.contains(id));
            peers.is_none_or(|peers| peers.contains(peer)) && !set.is_empty()
        });
    }

    /// Remember that `peer` answers digests, once it has: only to such a peer
    /// does this node pay for its own scan before asking (B3).
    fn note_digest(&mut self, peer: NodeId, round: Option<&kimmy_storage::DigestRound>) {
        use kimmy_storage::DigestAnswered::{Answered, Busy, Failed, Probed, Unanswered};
        if let Some(marks) = round.and_then(|r| r.marks.as_ref()) {
            self.note_stalls(peer, marks);
        }
        match round.map(|r| r.answered) {
            Some(Answered | Busy | Probed) => {
                self.digest_capable.insert(peer);
            }
            // A peer that answered before and sends none now has been rolled
            // back: it is asked with the cut alone again, not made to wait on
            // a scan it will ignore.
            Some(Unanswered) => {
                self.digest_capable.remove(&peer);
            }
            // This side's own failure says nothing of the peer.
            Some(Failed) | None => {}
        }
    }

    /// The timing of the window the last round applied, if one was applied
    /// since this was last taken, whether or not the round went on to
    /// succeed (ADR-175).
    pub fn take_pull(&mut self) -> Option<kimmy_storage::PullTiming> {
        self.pulled.pop_front()
    }

    /// The vectors the rounds since this was last taken read from their
    /// peers, whether or not the rounds went on to succeed.
    /// Send `facts` with every request from now on.
    pub fn set_local_facts(
        &mut self,
        facts: Option<Arc<crate::facts::Facts>>,
        generation: Option<u64>,
    ) {
        self.local_facts = facts;
        self.local_gen = generation;
    }

    /// The tick the replication loop is in, so that [`Self::horizon_decision`] can
    /// tell a peer set aside in this tick from one set aside in an earlier one.
    pub fn begin_tick(&mut self, tick: u64) {
        self.deferral_tick = tick;
        self.checked_beside.clear();
    }

    /// How long a position must stand still to be read as [`PeerPosition::Frozen`]
    /// ([`crate::ReplicationConfig::frozen_after`]).
    pub fn set_frozen_after(&mut self, still_for: Duration) {
        self.frozen_after = Some(still_for);
    }

    /// How long a round asks for the pages of one collection's snapshot.
    pub fn set_pages_for(&mut self, pages_for: Duration) {
        self.pages_for = Some(pages_for);
    }

    /// Whether the contact about to run may have its `BeyondHorizon` set aside
    /// (ADR-224). The loop says yes when another contact is waiting in the tick, or
    /// a live peer that is not backing off can be added to it; with nobody else to
    /// try, a snapshot now is what a single-peer cluster does and what this must be.
    pub fn allow_horizon_deferral(&mut self, open: bool) {
        self.deferral_open = open;
    }

    /// What to do with a `BeyondHorizon` from `node` to an ordinary pull.
    ///
    /// **Bounded.** A peer is set aside once, then asked again after the tick's
    /// other contacts; if it answers `BeyondHorizon` again, in that tick or the next,
    /// the snapshot is taken. So the snapshot is at most one tick late, whatever the
    /// other contacts did, and a peer set aside in a tick that ended before the second
    /// ask is snapshotted on its next contact. An entry older than that is stale and
    /// ignored.
    pub(crate) fn horizon_decision(&mut self, node: NodeId) -> HorizonDecision {
        // A peer set aside in this tick or the one before is still owed its second ask.
        // One set aside longer ago was never settled (the contact failed, or the peer
        // fell out of the tick's choice): that episode is over, and this refusal is a
        // new one, set aside again if there is someone to ask first. Without the
        // expiry a failed contact left a stale entry that turned a later, unrelated
        // refusal into a snapshot at once.
        match (self.second_ask_owed(node), self.deferral_open) {
            (true, _) => {
                self.horizon_deferred.remove(&node);
                HorizonDecision::Snapshot
            }
            (false, true) => {
                self.horizon_deferred.insert(node, self.deferral_tick);
                HorizonDecision::Defer
            }
            (false, false) => {
                self.horizon_deferred.remove(&node);
                HorizonDecision::Snapshot
            }
        }
    }

    /// Whether a pull from `node` was set aside in this tick or the one before, and
    /// not asked for again since.
    fn second_ask_owed(&self, node: NodeId) -> bool {
        let standing = self.horizon_deferred.get(&node);
        standing.is_some_and(|set| self.deferral_tick <= set.saturating_add(1))
    }

    /// A pull from `node` was answered with a window: whatever was set aside for
    /// it is settled.
    fn horizon_resolved(&mut self, node: NodeId) {
        self.horizon_deferred.remove(&node);
    }

    /// Re-stamp any live horizon deferral for a peer listed at `addr` to the current
    /// `deferral_tick` so a set-aside peer displaced for one tick is still owed its
    /// second-refusal snapshot on the next tick.
    pub(crate) fn restamp_horizon_deferral_for_addr(
        &mut self,
        addr: SocketAddr,
        listed: &[(SocketAddr, NodeId)],
    ) {
        let tick = self.deferral_tick;
        for (at, node) in listed {
            if *at == addr && self.horizon_deferred.contains_key(node) {
                self.horizon_deferred.insert(*node, tick);
            }
        }
    }

    /// Configure the time-based cooldown for planned whole-database repair pulls.
    pub(crate) fn set_register_repair_cooldown(&mut self, cooldown: Duration) {
        self.whole_pull_gate.set_cooldown(cooldown);
    }

    /// Inspect the planned whole-database pull gate.
    pub(crate) fn whole_pull_gate(&self) -> &crate::whole_pull_gate::WholePullGate {
        &self.whole_pull_gate
    }

    /// Mutably access the planned whole-database pull gate.
    pub(crate) fn whole_pull_gate_mut(&mut self) -> &mut crate::whole_pull_gate::WholePullGate {
        &mut self.whole_pull_gate
    }

    /// Note that the active round asked for the first page of a reserved planned pull.
    pub(crate) fn note_planned_first_page_asked(&mut self) {
        self.round.asked_planned_first_page = true;
    }

    /// Snapshot the R-1 hold state for `peer`, if a whole-database pull hold exists.
    pub(crate) fn pull_hold_snapshot(&self, peer: NodeId) -> Option<PullHoldSnapshot> {
        self.holds.get(&peer).map(|h| PullHoldSnapshot {
            moved_at: h.moved_at,
            apply_excluded: h.apply_excluded,
            purge_wait_excluded: h.purge_wait_excluded,
            purge_waiting_since: h.purge_waiting_since,
            near_clock_excluded: h.near_clock_excluded,
            near_clock_waiting_since: h.near_clock_waiting_since,
            r1_round_without_move_at: h.r1_round_without_move_at,
            missed_turn_at: h.missed_turn_at,
            newest_h_round_own_failure: h.newest_h_round_own_failure,
        })
    }

    /// Record time spent applying a page of `peer`'s whole-database pull so R-1 excludes
    /// apply duration from its active-hold clock.
    pub(crate) fn record_pull_apply_time(&mut self, peer: NodeId, elapsed: Duration) {
        if let Some(hold) = self.holds.get_mut(&peer) {
            hold.apply_excluded = hold.apply_excluded.saturating_add(elapsed);
        }
    }

    /// Record that `peer`'s whole-database pull is waiting on this member's drop purger
    /// so R-1 excludes that wait from its active-hold clock.
    pub(crate) fn note_pull_purge_wait(&mut self, peer: NodeId) {
        self.round.purge_waited = true;
        let now = self.hold_now();
        if let Some(hold) = self.holds.get_mut(&peer) {
            hold.purge_waiting_since.get_or_insert(now);
        }
    }

    /// Record that `peer`'s whole-database pull is in a near-clock wait so R-1 excludes
    /// that wait from its active-hold clock.
    pub(crate) fn note_pull_near_clock_wait(&mut self, peer: NodeId) {
        self.round.near_clock_waited = true;
        let now = self.hold_now();
        if let Some(hold) = self.holds.get_mut(&peer) {
            hold.near_clock_waiting_since.get_or_insert(now);
        }
    }

    /// Evaluate R-1 release on the active planned pull at the hold clock's `now` and,
    /// if released, apply the stall-latch count when `decision.count_for_h` holds.
    pub(crate) fn check_r1_release(
        &mut self,
        wait: Duration,
    ) -> Option<crate::whole_pull_gate::ReleaseDecision> {
        let now = self.hold_now();
        let active_peer = self.whole_pull_gate.active()?.peer;
        let snapshot = self.pull_hold_snapshot(active_peer);
        let decision = self.whole_pull_gate.evaluate_r1_release(now, wait, snapshot)?;
        self.register_divergence.on_planned_pull_released(decision.peer, decision.kind);
        if decision.count_for_h
            && let Some(hold) = self.holds.get_mut(&decision.peer)
        {
            hold.counted = true;
        }
        Some(decision)
    }

    /// Inspect `(counted, own_fault_present)` for a held pull, for test premises.
    #[cfg(test)]
    pub(crate) fn hold_flags_for_test(&self, peer: NodeId) -> Option<(bool, bool)> {
        self.holds.get(&peer).map(|h| (h.counted, h.own_fault.is_some()))
    }

    /// Mark `peer`'s pull as having moved now (resets exclusions, `counted`, `own_fault`).
    #[cfg(test)]
    pub(crate) fn move_pull_for_test(&mut self, peer: NodeId) {
        self.hold_cursor_moved(peer);
    }

    /// Hand the rounds the catching-up marker.
    pub fn set_catch_up(&mut self, catch_up: Option<Arc<crate::catchup::CatchUp>>) {
        self.catch_up = catch_up;
    }

    /// Whether the contact's rounds since the last [`Self::round_ended`] asked for a page of a whole-database pull.
    #[cfg(test)]
    pub(crate) fn asked_a_page(&self) -> bool {
        self.round.asked
    }

    /// A contact with `dialled` has ended with `pulled`: the one point where what a round came
    /// to is recorded for the whole-database pulls held here (ADR-202).
    ///
    /// A round that did not move a pull counts against it where it failed, or asked for a
    /// page of it. It is recorded for the peer the round reached and for every member listed
    /// at the address dialled, since a refused dial proves no id. A round that ended on a
    /// failure of this member's own counts against nobody, and where it reached the peer it
    /// takes back what was counted against that peer's pull: the peer can deliver.
    pub(crate) fn round_ended(
        &mut self,
        dialled: SocketAddr,
        members: Option<&Members>,
        pulled: &Result<SyncOutcome, ProtocolError>,
    ) {
        let round = std::mem::take(&mut self.round);
        let listed_there: BTreeSet<NodeId> = members
            .into_iter()
            .flat_map(Members::entries)
            .filter(|(at, _)| *at == dialled)
            .map(|(_, node)| node)
            .collect();
        // The turn counts every round, however it ended, ahead of every way out below: the
        // pull of the peer it reached, of every member listed at the address dialled, and of
        // any whose last round reached it there.
        let ended_at = self.hold_now();
        let own = match pulled {
            Err(e @ (ProtocolError::Local(_) | ProtocolError::Stopping(_))) => Some(e),
            _ => None,
        };
        let own_failure = own.is_some();
        for (peer, hold) in &mut self.holds {
            let is_reached = round.reached == Some(*peer);
            if is_reached {
                hold.dialled = Some(dialled);
            }
            let h_attributed = is_reached || listed_there.contains(peer);
            let r1_attributed = h_attributed || hold.dialled == Some(dialled);
            if r1_attributed {
                hold.round_at = Some(ended_at);
                if !(round.moved && is_reached) {
                    hold.r1_round_without_move_at = Some(ended_at);
                }
                if !round.purge_waited
                    && let Some(since) = hold.purge_waiting_since.take()
                {
                    hold.purge_wait_excluded = hold
                        .purge_wait_excluded
                        .saturating_add(ended_at.saturating_duration_since(since));
                }
                if !round.near_clock_waited
                    && let Some(since) = hold.near_clock_waiting_since.take()
                {
                    hold.near_clock_excluded = hold
                        .near_clock_excluded
                        .saturating_add(ended_at.saturating_duration_since(since));
                }
            }
            // Recorded strictly under the stall latch's attribution (reached or listed at
            // the dialled address, never "last dialled there"), ahead of `nothing_to_count`.
            if h_attributed {
                hold.newest_h_round_own_failure = Some(own_failure);
            }
        }
        // Update the planned whole-pull gate's dial status, silence clock, and reservation
        // ending (b) ahead of any early return below.
        let gate_peers: BTreeSet<NodeId> =
            listed_there.iter().copied().chain(round.reached).collect();
        for peer in &gate_peers {
            match pulled {
                Ok(_) => {
                    if round.reached == Some(*peer) {
                        self.whole_pull_gate.record_dial_succeeded(*peer);
                        self.whole_pull_gate.record_peer_answered(*peer);
                    }
                }
                Err(_) => {
                    self.whole_pull_gate.record_dial_failed(*peer);
                }
            }
            self.whole_pull_gate.on_round_ended_for_reservation_at(
                *peer,
                round.asked_planned_first_page,
                ended_at,
            );
        }
        // Replay-beyond-horizon strike accounting: an H-counted failure on an active
        // `ReplayBeyondHorizon` pull that reached its peer and asked a snapshot page
        // cools the pull and counts one strike (giving up on the third strike).
        // Own failures (`Local`/`Stopping`), dial failures before reach, R-1 releases,
        // join restarts, moot drops, and served-page drops are NOT strikes.
        if round.asked
            && let Some(reached_peer) = round.reached
            && self.whole_pull_gate.active().is_some_and(|a| {
                a.peer == reached_peer
                    && a.kind == crate::whole_pull_gate::PlannedPullKind::ReplayBeyondHorizon
            })
            && let Err(err) = pulled
            && !own_failure
            && !matches!(
                err,
                ProtocolError::SelfContact
                    | ProtocolError::ClockStop(_)
                    | ProtocolError::Superseded
                    | ProtocolError::Undecided
            )
        {
            self.whole_pull_gate.fail_active(reached_peer, ended_at);
            if let Some(catch_up) = self.catch_up.clone()
                && catch_up.record_horizon_strike(reached_peer, &err.to_string())
            {
                self.whole_pull_gate.cancel_at(
                    reached_peer,
                    crate::whole_pull_gate::PlannedPullKind::ReplayBeyondHorizon,
                    ended_at,
                );
            }
        }
        if let Some(hold) = round.reached.and_then(|peer| self.holds.get_mut(&peer)) {
            if own.is_some() && !round.moved {
                hold.counted = false;
            }
            // A shutdown is no fault of the storage: only a local failure is kept to be said.
            match own {
                Some(e @ ProtocolError::Local(_)) if !round.moved => {
                    let error = e.to_string();
                    match &mut hold.own_fault {
                        Some(fault) => fault.error = error,
                        None => {
                            hold.own_fault = Some(OwnFault { error, warned: Default::default() });
                        }
                    }
                }
                _ => hold.own_fault = None,
            }
        }
        let nothing_to_count = match pulled {
            Ok(_) => !round.asked,
            Err(e) => own.is_some() || matches!(e, ProtocolError::SelfContact),
        };
        if nothing_to_count {
            return;
        }
        let against: BTreeSet<NodeId> = listed_there.into_iter().chain(round.reached).collect();
        for peer in against {
            if round.moved && round.reached == Some(peer) {
                continue;
            }
            if let Some(hold) = self.holds.get_mut(&peer) {
                hold.counted = true;
            }
        }
    }

    /// A pull of `peer` as a row of the turn's holds one: of the whole database, begun now by the
    /// hold's clock, or with `scope` a repair's pull of one collection. No page.
    #[cfg(test)]
    pub(crate) fn hold_a_pull_for_test(
        &mut self,
        peer: NodeId,
        scope: Option<CollectionId>,
    ) -> &mut SnapshotProgress {
        if scope.is_none() {
            self.hold_begins(peer);
        }
        self.snapshot_progress(peer, scope, kimmy_storage::SnapshotPolicy::All)
    }

    /// What the contact under way noted: the peer its handshake proved, and whether it asked
    /// for a page of a whole pull.
    #[cfg(test)]
    pub(crate) fn note_a_round_for_test(&mut self, reached: Option<NodeId>, asked: bool) {
        self.round.reached = reached;
        self.round.asked = asked;
    }

    /// When a round with `peer` last ended, and when its turn was last missed.
    #[cfg(test)]
    pub(crate) fn turn_record_for_test(
        &self,
        peer: NodeId,
    ) -> (Option<std::time::Instant>, Option<std::time::Instant>) {
        self.holds.get(&peer).map_or((None, None), |h| (h.round_at, h.missed_turn_at))
    }

    /// Every incomplete whole-database pull, in the order of their turns at a tick's pull
    /// contact: those with no round since they were begun or loaded first, then the one
    /// whose last round is oldest, then by node id. `held_by` is the set the catching-up
    /// marker's judge holds this member for ([`Self::is_held`]). One it does not hold is
    /// listed all the same: its turn is walked, and recorded as missed.
    pub(crate) fn pull_turns(&self, held_by: Option<&BTreeSet<NodeId>>) -> Vec<PullTurn> {
        let now = self.hold_now();
        let mut turns: Vec<(Option<std::time::Instant>, PullTurn)> = self
            .snapshots
            .iter()
            .filter(|(node, progress)| {
                progress.scope().is_none()
                    && !progress.is_complete()
                    && !self.whole_pull_gate.is_excluded_from_pull_contact(**node, now)
            })
            .map(|(node, progress)| {
                let hold = self.holds.get(node);
                let turn = PullTurn {
                    node: *node,
                    dialled: hold.and_then(|hold| hold.dialled),
                    held: Self::is_held(node, progress, held_by),
                };
                (hold.and_then(|hold| hold.round_at), turn)
            })
            .collect();
        turns.sort_by_key(|(round_at, turn)| (*round_at, turn.node));
        turns.into_iter().map(|(_, turn)| turn).collect()
    }

    /// The turn of `peer`'s pull came and its peer could be given no contact. The turn is
    /// not spent: it keeps its place, and has the next one it can take.
    pub(crate) fn turn_missed(&mut self, peer: NodeId) {
        let now = self.hold_now();
        if let Some(hold) = self.holds.get_mut(&peer) {
            hold.missed_turn_at = Some(now);
            #[cfg(test)]
            if let Some(member) = self.member {
                crate::loop_seam::note(member, crate::loop_seam::Seen::TurnMissed { node: peer });
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn watched_as(&mut self, member: NodeId) {
        self.member = Some(member);
    }

    /// The held whole-database pulls as the catching-up marker is judged on them at `now`:
    /// whether any is moving, and those that have stalled. Held is what
    /// [`Self::snapshot_pending`] counts. **Stalled is both** that nothing has moved the pull
    /// for `wait` and that a round has ended without moving it since it last moved. Says, at
    /// once and every ten minutes, where a held pull's peer is answering and this member's own
    /// storage is what fails.
    pub(crate) fn held_pulls(
        &self,
        live: Option<&BTreeSet<NodeId>>,
        wait: Duration,
        now: std::time::Instant,
    ) -> (bool, Vec<crate::catchup::StalledPull>) {
        let mut moving = false;
        let mut stalled = Vec::new();
        for (peer, progress) in &self.snapshots {
            if !Self::is_held(peer, progress, live) {
                continue;
            }
            let Some(hold) = self.holds.get(peer) else {
                moving = true;
                continue;
            };
            if let Some(fault) = &hold.own_fault {
                let mut warned = fault.warned.lock();
                if warned.is_none_or(|at| now.saturating_duration_since(at) >= OWN_FAULT_WARN_EVERY)
                {
                    *warned = Some(now);
                    warn!(
                        %peer,
                        pages = progress.pages(),
                        error = %fault.error,
                        "this member is catching up, and a round with this peer fails on this \
                         member's own storage: the snapshot pull cannot go on until that is put \
                         right, and such a round counts nothing against the peer"
                    );
                }
            }
            let idle = now.saturating_duration_since(hold.moved_at);
            if hold.counted && idle > wait {
                stalled.push(crate::catchup::StalledPull {
                    peer: *peer,
                    pages: progress.pages(),
                    idle,
                });
            } else {
                moving = true;
            }
        }
        stalled.sort_by_key(|pull| pull.peer);
        (moving, stalled)
    }

    /// A whole-database pull, incomplete, of a peer in `live`: with pages applied or none.
    fn is_held(
        peer: &NodeId,
        progress: &SnapshotProgress,
        live: Option<&BTreeSet<NodeId>>,
    ) -> bool {
        progress.scope().is_none()
            && !progress.is_complete()
            && live.is_none_or(|live| live.contains(peer))
    }

    /// The members the cluster lists live, as this loop has them; none without a membership.
    fn listed_now(&self) -> std::collections::BTreeSet<NodeId> {
        self.members.as_ref().map(Members::node_ids).unwrap_or_default()
    }

    /// The peers a whole-database pull from which has begun and is not complete, whether they are listed or not.
    pub(crate) fn unfinished_whole_pulls(&self) -> std::collections::BTreeSet<NodeId> {
        self.snapshots
            .iter()
            .filter(|(_, progress)| progress.scope().is_none() && !progress.is_complete())
            .map(|(peer, _)| *peer)
            .collect()
    }

    /// Whether a whole-database pull from `peer` is about to begin: none is in memory for it,
    /// whether or not it is listed.
    fn whole_pull_would_begin(&self, peer: NodeId) -> bool {
        !self
            .snapshots
            .get(&peer)
            .is_some_and(|progress| progress.scope().is_none() && !progress.is_complete())
    }

    /// The time a held pull's record is stamped with.
    fn hold_now(&self) -> std::time::Instant {
        #[cfg(test)]
        if let Some(now) = self.hold_clock {
            return now;
        }
        std::time::Instant::now()
    }

    /// The record of a pull that begins, or is loaded at a start: moved now.
    fn hold_begins(&mut self, peer: NodeId) {
        let moved_at = self.hold_now();
        let hold = PullHold {
            moved_at,
            counted: false,
            clock_wait: None,
            own_fault: None,
            round_at: None,
            dialled: None,
            missed_turn_at: None,
            apply_excluded: Duration::ZERO,
            purge_wait_excluded: Duration::ZERO,
            purge_waiting_since: None,
            near_clock_excluded: Duration::ZERO,
            near_clock_waiting_since: None,
            r1_round_without_move_at: None,
            newest_h_round_own_failure: None,
        };
        self.holds.insert(peer, hold);
    }

    /// Something moved `peer`'s whole-database pull in this round.
    fn hold_moved(&mut self, peer: NodeId) {
        self.round.moved = true;
        let now = self.hold_now();
        if let Some(hold) = self.holds.get_mut(&peer) {
            hold.moved_at = now;
            hold.counted = false;
            hold.own_fault = None;
            hold.apply_excluded = Duration::ZERO;
            hold.purge_wait_excluded = Duration::ZERO;
            hold.purge_waiting_since = None;
            hold.near_clock_excluded = Duration::ZERO;
            hold.near_clock_waiting_since = None;
        }
    }

    /// The pages of `peer`'s pull moved its cursor: a page landed, or the join started again.
    fn hold_cursor_moved(&mut self, peer: NodeId) {
        if let Some(hold) = self.holds.get_mut(&peer) {
            hold.clock_wait = None;
        }
        self.hold_moved(peer);
    }

    /// A page at `cursor` was refused for this member's clock, due in `due_in`: whether the
    /// wait moves the pull. It does where the page comes due within `wait`, and for one cursor
    /// only until the time its first refusal said: a sender whose clock runs ahead and keeps
    /// writing would otherwise answer every ask with a page due soon and never due.
    fn hold_waits_for_the_clock(
        &mut self,
        peer: NodeId,
        cursor: Option<kimmy_storage::SnapshotCursor>,
        due_in: Duration,
        wait: Duration,
    ) -> bool {
        let now = self.hold_now();
        let Some(hold) = self.holds.get_mut(&peer) else { return due_in <= wait };
        match &hold.clock_wait {
            Some((at, first_due)) if *at == cursor => due_in <= wait && now < *first_due,
            _ => {
                // A due time past what an `Instant` holds is never reached.
                let first_due = now.checked_add(due_in).unwrap_or(now);
                hold.clock_wait = Some((cursor, first_due));
                due_in <= wait
            }
        }
    }

    /// The time a held pull's movement, its begin and a clock wait are stamped with, held at
    /// `now`, or the real one with `None`.
    #[cfg(test)]
    pub(crate) fn set_hold_clock_for_test(&mut self, now: Option<std::time::Instant>) {
        self.hold_clock = now;
    }

    /// What the contacts since the last call read, for the catching-up marker.
    ///
    /// **Kept only if the round succeeded**: the marker is judged on successful
    /// contacts, and a round that read a peer's vectors and then failed read
    /// nothing it can rely on. The round is passed in, and not a flag, so the
    /// answer cannot be got wrong at the call.
    pub fn take_reached_after<T, E>(
        &mut self,
        round: &Result<T, E>,
    ) -> Vec<crate::catchup::Reached> {
        let candidates = std::mem::take(&mut self.reached_candidates);
        if round.is_ok() { candidates } else { Vec::new() }
    }

    /// Whether a whole-database snapshot pull from a current member is held, which
    /// the catching-up marker waits out while it moves (ADR-202,
    /// [`Self::held_pulls`]): the filter `resume_snapshots` applies, but that a pull
    /// with no page counts. Its first page may yet land, and a join that started
    /// again is at no page while it is half applied. One that is complete is not
    /// (applying the last page sets it complete before steps that can still fail, and
    /// the entry stays until the round ends); a repair's scoped pull is the ordinary
    /// anti-entropy machinery on a member that is otherwise current, and does not hold
    /// it; and a departed peer's cursor cannot hold this member.
    pub fn snapshot_pending(&self, live: Option<&std::collections::BTreeSet<NodeId>>) -> bool {
        self.snapshots.iter().any(|(peer, progress)| Self::is_held(peer, progress, live))
    }

    /// The peers whose block did not decode since the last call.
    pub fn take_facts_undecodable(&mut self) -> Vec<NodeId> {
        std::mem::take(&mut self.facts_undecodable)
    }

    pub fn take_facts_read(&mut self) -> Vec<FactsRead> {
        std::mem::take(&mut self.facts_read)
    }

    /// Say what is held of each peer's block with every request from now on.
    pub fn set_members(&mut self, members: Option<Members>) {
        self.members = members;
    }

    /// The echoes the replies carried, with the peer, taken once.
    pub fn take_echoes_read(&mut self) -> Vec<(NodeId, Option<crate::protocol::Echo>)> {
        std::mem::take(&mut self.echoes_read)
    }

    pub fn take_vectors_read(&mut self) -> Vec<(SocketAddr, VersionVector)> {
        std::mem::take(&mut self.vectors_read)
    }

    /// What the applies since this was last taken refused, declined and
    /// skipped, whether or not their rounds went on to succeed (ADR-177).
    pub fn take_applied(&mut self) -> AppliedCounts {
        std::mem::take(&mut self.applied)
    }

    /// The held spans to name to `peer` on this pull (ADR-172), from `current`,
    /// the spans this node holds with the stamps of the marks each covers.
    ///
    /// Each span starts where it resumes against this peer: past what the
    /// peer's earlier windows served of it. A span resumed past its top is
    /// left out. That is the peer having served everything it retains inside
    /// it, and asking again would re-walk its oplog to find the rest absent.
    ///
    /// **The peer moving on the span's origin changes nothing here.** The
    /// entries below the resume point were walked and did not carry a marked
    /// entry, and entries above it are named from it as the span's top rises
    /// with what the peer advertises. Re-asking from the bottom on every such
    /// move re-walked the whole span on every tick of a busy origin, which for
    /// a span wider than a tick's pull ceiling never reached the backlog above
    /// it.
    ///
    /// The record is dropped, and the span asked from its bottom, only when a
    /// mark below the resume point is one it did not hold when last asked,
    /// which only a snapshot or a repair adds and each once, or
    /// [`MARKS_REASK_AFTER`] after the record last moved. Nothing resets the
    /// resume point in the middle of a walk. Origins no longer held are
    /// forgotten.
    pub fn marks_to_ask(
        &mut self,
        peer: NodeId,
        current: Vec<(kimmy_storage::MarkedRange, Vec<Hlc>)>,
        now: std::time::Instant,
    ) -> Vec<kimmy_storage::MarkedRange> {
        self.marks_asked.retain(|(asked_of, origin), _| {
            *asked_of != peer || current.iter().any(|(span, _)| span.origin == *origin)
        });
        let mut named = Vec::new();
        let mut pending = Vec::new();
        for (span, marks) in current {
            let key = (peer, span.origin);
            if let Some(asked) = self.marks_asked.get(&key) {
                let below_now = marks.partition_point(|mark| *mark < asked.resume);
                let added =
                    marks[..below_now].iter().any(|mark| asked.below.binary_search(mark).is_err());
                if added || now.saturating_duration_since(asked.at) >= MARKS_REASK_AFTER {
                    self.marks_asked.remove(&key);
                }
            }
            let from = match self.marks_asked.get_mut(&key) {
                Some(asked) => {
                    let below_now = marks.partition_point(|mark| *mark < asked.resume);
                    asked.below = marks[..below_now].to_vec();
                    asked.resume.max(span.from)
                }
                None => span.from,
            };
            if from <= span.through {
                let named_span = kimmy_storage::MarkedRange { from, ..span };
                named.push(named_span);
                pending.push((named_span, marks));
            }
        }
        self.marks_pending.insert(peer, pending);
        named
    }

    /// Record the currently unvouched own parked stamps withheld from `peer`
    /// (`without_what_is_not_vouched`). Also drops any declined stamp that is now vouched or
    /// no longer parked.
    pub(crate) fn set_marks_withheld(&mut self, peer: NodeId, unvouched: &[kimmy_core::Stamp]) {
        if unvouched.is_empty() {
            self.marks_withheld.remove(&peer);
            self.marks_declined.remove(&peer);
        } else {
            let set: BTreeSet<kimmy_core::Stamp> = unvouched.iter().copied().collect();
            if let Some(declined) = self.marks_declined.get_mut(&peer) {
                declined.retain(|s| set.contains(s));
            }
            self.marks_withheld.insert(peer, set);
        }
    }

    /// Record own parked stamps whose release was declined at apply for want of a vouch from
    /// `peer` (`marks_ask_again`).
    pub(crate) fn record_marks_declined(&mut self, peer: NodeId, stamps: &[kimmy_core::Stamp]) {
        if !stamps.is_empty() {
            self.marks_declined.entry(peer).or_default().extend(stamps.iter().copied());
        }
    }

    /// Build the per-peer [`kimmy_storage::register_detector::PassedMarks`] view for `peer`:
    /// every origin's HLC walked past in `marks_asked` plus every own parked stamp withheld or
    /// declined for want of a vouch from `peer`.
    pub fn passed_marks_for(&self, peer: NodeId) -> kimmy_storage::register_detector::PassedMarks {
        let mut walked_past = VersionVector::new();
        for ((p, origin), asked) in &self.marks_asked {
            if *p == peer && asked.resume > Hlc::ZERO {
                walked_past.insert(*origin, asked.resume.predecessor());
            }
        }
        let mut withheld_or_declined = BTreeSet::new();
        if let Some(set) = self.marks_withheld.get(&peer) {
            withheld_or_declined.extend(set.iter().copied());
        }
        if let Some(set) = self.marks_declined.get(&peer) {
            withheld_or_declined.extend(set.iter().copied());
        }
        kimmy_storage::register_detector::PassedMarks { walked_past, withheld_or_declined }
    }

    /// Snapshot of the live member list known to this loop, if any.
    fn listed_live_members(&self) -> Option<BTreeSet<NodeId>> {
        self.members.as_ref().map(|m| m.node_ids())
    }

    /// Build the register divergence ask for a settled contact with `peer`.
    pub(crate) fn prepare_register_ask(
        &mut self,
        engine: &Engine,
        peer: NodeId,
        peer_witnessed: &VersionVector,
    ) -> Option<(kimmy_storage::register_detector::RegisterDetectorAsk, crate::protocol::RegisterAsk)>
    {
        let passed = self.passed_marks_for(peer);
        match self.register_divergence.build_ask(engine, peer, peer_witnessed, &passed) {
            Ok(pair) => Some(pair),
            Err(error) => {
                warn!(%peer, %error, "could not build register divergence ask; skipping register half");
                None
            }
        }
    }

    /// Fold a complete register divergence reply from `peer` into confirmation state and planner.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn process_register_reply(
        &mut self,
        engine: &Engine,
        peer: NodeId,
        peer_serving_vector: &VersionVector,
        ask: &kimmy_storage::register_detector::RegisterDetectorAsk,
        reply: &kimmy_storage::register_detector::RegisterDetectorReply,
        state_reply: Option<&kimmy_storage::register_detector::RegisterStateReply>,
        asked_facts: &[kimmy_storage::register_detector::RegisterFact],
    ) {
        let passed = self.passed_marks_for(peer);
        let listed = self.listed_live_members();
        let now = self.hold_now();
        if let Err(error) = self.register_divergence.process_reply(
            engine,
            &mut self.whole_pull_gate,
            peer,
            peer_serving_vector,
            ask,
            reply,
            state_reply,
            asked_facts,
            &passed,
            listed.as_ref(),
            now,
        ) {
            warn!(%peer, %error, "could not process register divergence reply");
        }
    }

    /// Reconcile durable pending register repair records in storage with `whole_pull_gate`.
    pub fn plan_pending_register_repairs(
        &mut self,
        engine: &Engine,
        listed_live: Option<&BTreeSet<NodeId>>,
    ) -> kimmy_storage::Result<()> {
        let now = self.hold_now();
        self.register_divergence.plan_pending_records(
            engine,
            &mut self.whole_pull_gate,
            listed_live,
            now,
        )
    }

    pub(crate) fn refresh_pending_register_repairs(&mut self, engine: &Engine) {
        let listed = self.listed_live_members();
        let _ = self.plan_pending_register_repairs(engine, listed.as_ref());
    }

    /// Claim the whole-pull gate when a planned `Register` or `HiddenPhysicalCount` pull begins
    /// asking its first page. Returns `true` when the gate transitioned from free to active.
    pub(crate) fn claim_gate_for_planned_pull(
        &mut self,
        peer: NodeId,
        kind: crate::whole_pull_gate::PlannedPullKind,
    ) -> bool {
        if self.whole_pull_gate.active().is_some_and(|a| a.peer == peer && a.kind == kind) {
            return false;
        }
        let now = self.hold_now();
        self.whole_pull_gate.take_gate_for_first_page(peer, kind, now)
    }

    /// Snapshot pending record IDs attached to `peer`'s active Register pull.
    pub(crate) fn note_register_pull_active(&mut self, peer: NodeId) -> Vec<u64> {
        self.register_divergence.note_register_pull_active(peer)
    }

    /// Judge a completed `Repair::Register` pull against `peer`.
    pub(crate) fn on_register_pull_completed(&mut self, engine: &Engine, peer: NodeId) {
        let listed = self.listed_live_members();
        let now = self.hold_now();
        if let Err(error) = self.register_divergence.on_register_pull_completed(
            engine,
            &mut self.whole_pull_gate,
            peer,
            listed.as_ref(),
            now,
        ) {
            warn!(%peer, %error, "could not judge completed register repair pull");
        }
    }

    /// Queue a whole-database pull through `whole_pull_gate` for a confirmed count divergence on
    /// a held hidden physical past replay.
    pub(crate) fn plan_hidden_physical_count_whole_pull(
        &mut self,
        engine: &Engine,
        peer_node: NodeId,
        peer_addr: SocketAddr,
        collection: CollectionId,
    ) -> bool {
        let now = self.hold_now();
        let planned = self.register_divergence.plan_hidden_physical_count_whole_pull(
            engine,
            &mut self.whole_pull_gate,
            peer_node,
            collection,
            now,
        );
        if planned {
            warn!(
                %peer_addr,
                node = %peer_node,
                collection = %collection,
                "count repair on a held hidden physical past replay planned a whole-database \
                 snapshot pull"
            );
        }
        planned
    }

    /// Judge a completed `Repair::HiddenPhysicalWhole` pull against `(peer, collection)`.
    pub(crate) fn on_hidden_physical_count_completed(
        &mut self,
        engine: &Engine,
        peer: NodeId,
        collection: CollectionId,
    ) {
        let now = self.hold_now();
        self.register_divergence.on_hidden_physical_count_completed(
            engine,
            &mut self.whole_pull_gate,
            peer,
            collection,
            now,
        );
    }

    /// Synchronise `ReplayBeyondHorizon` planned pulls in `whole_pull_gate` with `catch_up`:
    /// enqueue newly due peers and drop any unbegun planned pull whose peer served a page or
    /// answered by another route (not a strike).
    pub(crate) fn sync_replay_beyond_horizon_plans(&mut self, catch_up: &crate::catchup::CatchUp) {
        let now = self.hold_now();
        let due_map = catch_up.advance_horizon_waits(now);
        for (&peer, &due_at) in &due_map {
            self.whole_pull_gate.enqueue_replay_beyond_horizon(peer, due_at, now);
        }
        for peer in self.whole_pull_gate.planned_replay_beyond_horizon_peers() {
            if !due_map.contains_key(&peer) {
                self.whole_pull_gate.drop_unbegun_replay_beyond_horizon(peer, now);
            }
        }
    }

    /// Tick-time replay-beyond-horizon recovery check: promote refusing peers whose wait has
    /// elapsed (even if no further refusal arrived after an inbound one), sync planned pulls,
    /// and give up on any peer whose accumulated guard-allowed time reached a catch-up wait
    /// without a dialled round starting its pull.
    pub(crate) fn tick_third_door_g(
        &mut self,
        catch_up: &crate::catchup::CatchUp,
        now: std::time::Instant,
    ) -> Vec<NodeId> {
        let due_map = catch_up.advance_horizon_waits(now);
        for (&peer, &due_at) in &due_map {
            self.whole_pull_gate.enqueue_replay_beyond_horizon(peer, due_at, now);
        }
        for peer in self.whole_pull_gate.planned_replay_beyond_horizon_peers() {
            if !due_map.contains_key(&peer) {
                self.whole_pull_gate.drop_unbegun_replay_beyond_horizon(peer, now);
            }
        }
        let expired = self.whole_pull_gate.tick_g_unstarted(now, catch_up.wait());
        for &peer in &expired {
            catch_up.give_up_horizon_unstarted(peer);
        }
        expired
    }

    /// Note that page 1 (`after == None`) of `peer`'s whole-database snapshot was asked now.
    pub(crate) fn note_whole_first_page_asked(&mut self, peer: NodeId) {
        let now = self.hold_now();
        self.whole_first_page_asked_at.insert(peer, now);
    }

    /// Take the timestamp when page 1 of `peer`'s whole-database snapshot was asked in this run.
    fn take_whole_first_page_asked(&mut self, peer: NodeId) -> Option<std::time::Instant> {
        self.whole_first_page_asked_at.remove(&peer)
    }

    /// Remove any planned `ReplayBeyondHorizon` pull once `peer`'s replay was answered by a
    /// completed whole-database pull.
    fn on_replay_beyond_horizon_answered(&mut self, peer: NodeId) {
        let now = self.hold_now();
        self.whole_pull_gate.cancel_at(
            peer,
            crate::whole_pull_gate::PlannedPullKind::ReplayBeyondHorizon,
            now,
        );
    }

    /// Complete a `Repair::ReplayBeyondHorizon` pull: if its first page was asked at or after
    /// the horizon wait ended (`answered_replay == true`), complete and clear the planned pull;
    /// otherwise free the active slot without cooldown or strike so the next round starts a
    /// fresh pull from page 1.
    fn on_replay_beyond_horizon_pull_completed(
        &mut self,
        engine: &Engine,
        peer: NodeId,
        answered_replay: bool,
    ) {
        let now = self.hold_now();
        if answered_replay {
            self.whole_pull_gate.complete_active_at(peer, now);
        } else if let Some(due_at) =
            self.catch_up.as_ref().and_then(|cu| cu.replay_horizon_due_at(peer))
        {
            self.whole_pull_gate.release_active_replay_for_fresh_pull(peer, due_at, now);
        } else {
            self.whole_pull_gate.complete_active_at(peer, now);
        }
        self.refresh_pending_register_repairs(engine);
    }

    /// Judge a completed hidden-physical count pull once the next count comparison arrives.
    pub(crate) fn judge_hidden_physical_count_finding(
        &mut self,
        peer: NodeId,
        collection: CollectionId,
        still_divergent: bool,
    ) {
        let now = self.hold_now();
        self.register_divergence.judge_hidden_physical_count_finding(
            &mut self.whole_pull_gate,
            peer,
            collection,
            still_divergent,
            now,
        );
    }

    /// Whether `(peer, collection)` has a hidden-physical count pull queued or active in the gate.
    pub(crate) fn is_hidden_physical_count_planned_or_active(
        &self,
        peer: NodeId,
        collection: CollectionId,
    ) -> bool {
        self.whole_pull_gate.has_planned_or_active(
            peer,
            crate::whole_pull_gate::PlannedPullKind::HiddenPhysicalCount(collection),
        )
    }

    /// Whether `peer`'s stored whole-database cursor carries any non-refusal live reason
    /// (pending register repair records, queued/active hidden-physical count repair, or owing
    /// replay). Used to avoid forgetting a D/G/(c) cursor as "moot by position".
    pub(crate) fn has_non_refusal_whole_pull_reason(&self, engine: &Engine, peer: NodeId) -> bool {
        if self
            .catch_up
            .as_ref()
            .and_then(|cu| cu.replay_owing_peers())
            .is_some_and(|owing| owing.contains(&peer))
        {
            return true;
        }
        let stored = engine.snapshot_progress_for(peer).ok().flatten();
        let mem = self.snapshots.get(&peer).filter(|p| p.scope().is_none());
        let check = |p: &SnapshotProgress| -> bool {
            let r = p.live_reasons();
            if r.count_repair_hidden_collection
                .is_some_and(|coll| self.is_hidden_physical_count_planned_or_active(peer, coll))
            {
                return true;
            }
            if !r.register_record_ids.is_empty()
                && let Ok(records) = engine.pending_register_repair_records()
            {
                let pending: BTreeSet<u64> = records.into_iter().map(|rec| rec.id).collect();
                if r.register_record_ids.iter().any(|id| pending.contains(id)) {
                    return true;
                }
            }
            false
        };
        stored.as_ref().is_some_and(check) || mem.is_some_and(check)
    }

    /// Copy persisted `live_reasons` and `begin_ms` from `SNAPSHOT_PROGRESS` onto the in-memory
    /// whole-database [`SnapshotProgress`] for `peer` (initializing `begin_ms` if still `None`),
    /// so `apply_snapshot_page` never overwrites persisted reasons or the original begin time.
    pub(crate) fn sync_whole_progress_metadata_from_store(
        &mut self,
        engine: &Engine,
        peer: NodeId,
    ) {
        let stored = engine.snapshot_progress_for(peer).ok().flatten();
        let progress = self.snapshot_progress(peer, None, kimmy_storage::SnapshotPolicy::All);
        if let Some(stored) = stored
            && stored.scope().is_none()
        {
            if let Some(begin_ms) = stored.begin_ms() {
                progress.set_begin_ms(begin_ms);
            }
            let src = stored.live_reasons();
            let dst = progress.live_reasons_mut();
            dst.by_refusal |= src.by_refusal;
            for id in &src.register_record_ids {
                if !dst.register_record_ids.contains(id) {
                    dst.register_record_ids.push(*id);
                }
            }
            dst.register_record_ids.sort_unstable();
            if dst.count_repair_hidden_collection.is_none() {
                dst.count_repair_hidden_collection = src.count_repair_hidden_collection;
            }
        }
        if progress.begin_ms().is_none() {
            progress.set_begin_ms(kimmy_storage::physical_now_ms());
        }
    }

    /// Drop in-memory snapshot progress and hold state for `peer`'s forgotten whole-database pull.
    pub(crate) fn forget_whole_pull_in_memory(&mut self, peer: NodeId) {
        if self.snapshots.get(&peer).is_some_and(|p| p.scope().is_none()) {
            self.snapshots.remove(&peer);
        }
        self.holds.remove(&peer);
        self.whole_first_page_asked_at.remove(&peer);
    }

    /// Read the accumulated register divergence detector counters.
    pub fn register_detector_counts(&self) -> crate::register_repair::RegisterDetectorCounts {
        self.register_divergence.counts()
    }

    /// Take and zero the accumulated register divergence detector counters.
    pub fn take_register_detector_counts(
        &mut self,
    ) -> crate::register_repair::RegisterDetectorCounts {
        self.register_divergence.take_counts()
    }

    /// Handle any other repair active on `peer` when a planned whole-database pull takes the
    /// round:
    /// - active count `Replay`: put back into `queued` at its current floor with `stalled = 0`;
    /// - active count scoped `Snapshot`: put back into `queued` and forget its scoped cursor so
    ///   it starts again at page one after the whole pull;
    /// - active/queued `Converge` or `Definitions`: abandoned via `whole_database_takes_over`.
    fn shelve_or_takeover_for_whole_pull(&mut self, peer: NodeId) {
        let mut forget_scoped = None;
        if let Some(repairs) = self.repairs.get_mut(&peer)
            && let Some((collection, active)) = repairs.active
        {
            match active {
                Repair::Replay { from } => {
                    repairs.active = None;
                    repairs.stalled = 0;
                    repairs.advanced = false;
                    repairs.queued.insert((collection, RepairKind::Count), Repair::Replay { from });
                }
                Repair::Snapshot => {
                    repairs.active = None;
                    repairs.stalled = 0;
                    repairs.advanced = false;
                    repairs.queued.insert((collection, RepairKind::Count), Repair::Snapshot);
                    forget_scoped = Some(collection);
                }
                Repair::Converge | Repair::Definitions => {}
                Repair::Register | Repair::HiddenPhysicalWhole | Repair::ReplayBeyondHorizon => {}
            }
        }
        if let Some(coll) = forget_scoped
            && self.snapshots.get(&peer).is_some_and(|p| p.scope() == Some(coll))
        {
            self.snapshots.remove(&peer);
            self.forgotten_pulls.push((peer, Some(coll)));
        }
        self.whole_database_takes_over(peer);
    }

    #[cfg(test)]
    pub(crate) fn set_max_register_ask_facts_for_test(&mut self, max: usize) {
        self.register_divergence.set_max_ask_facts_for_test(max);
    }

    #[cfg(test)]
    pub(crate) fn set_max_register_facts_per_record_for_test(&mut self, max: usize) {
        self.register_divergence.set_max_facts_per_record_for_test(max);
    }

    #[cfg(test)]
    pub(crate) fn record_register_answer_for_test(
        &mut self,
        peer: NodeId,
        fact: kimmy_storage::register_detector::RegisterFact,
        answer: kimmy_storage::register_detector::RegisterFactAnswer,
    ) {
        self.register_divergence.record_answer_for_test(peer, fact, answer);
    }

    #[cfg(test)]
    pub(crate) fn known_peer_horizon_for_test(&self, peer: NodeId) -> Option<Hlc> {
        self.register_divergence.known_peer_horizon_for_test(peer)
    }

    #[cfg(test)]
    pub(crate) fn set_register_reply_page_limit_for_test(&mut self, max: usize) {
        self.register_divergence.set_max_reply_page_facts_for_test(max);
    }

    #[cfg(test)]
    pub(crate) fn register_reply_page_limit_for_test(&self) -> usize {
        self.register_divergence.max_reply_page_facts()
    }

    /// Forget what `peer` has served of `origin`'s span, so that the whole span is asked of it
    /// again.
    fn marks_ask_again(&mut self, peer: NodeId, origin: kimmy_core::Origin) {
        self.marks_asked.remove(&(peer, origin));
    }

    /// Record where the spans the last request to `peer` named resume, from
    /// the window it answered with (ADR-172): past the window's last entry,
    /// for a window truncated at the cap, and past each span's top for one
    /// that reached the peer's tail. The last entry's full stamp decides the
    /// tie, as the coverage rule's does (ADR-148): an origin that sorts after
    /// it at the same timestamp was not examined, and resumes at it.
    pub fn marks_served(
        &mut self,
        peer: NodeId,
        last: Option<kimmy_core::Stamp>,
        exhausted: bool,
        now: std::time::Instant,
    ) {
        let Some(pending) = self.marks_pending.remove(&peer) else {
            return;
        };
        for (span, marks) in pending {
            let resume = if exhausted {
                span.through.successor()
            } else {
                match last {
                    Some(last) if span.origin <= last.origin() => {
                        last.hlc.successor().max(span.from)
                    }
                    Some(last) => last.hlc.max(span.from),
                    None => span.from,
                }
            };
            let below = marks[..marks.partition_point(|mark| *mark < resume)].to_vec();
            self.marks_asked.insert((peer, span.origin), SpanAsked { resume, below, at: now });
        }
    }

    /// Whether the spans named to `peer` differ, by origin and upper bound,
    /// from the last ones this answered for (ADR-172). What the log line is
    /// written on, so a span walked a window at a time is logged once.
    pub fn marks_named_changed(
        &mut self,
        peer: NodeId,
        named: &[kimmy_storage::MarkedRange],
    ) -> bool {
        let now: Vec<(kimmy_core::Origin, Hlc)> =
            named.iter().map(|span| (span.origin, span.through)).collect();
        let before = self.marks_logged.insert(peer, now.clone()).unwrap_or_default();
        before != now
    }

    /// Take up the snapshot pulls the engine recorded before this process
    /// started (ADR-161), so one interrupted by a restart resumes at its last
    /// recorded page rather than at page one.
    ///
    /// Only pulls that are unfinished and have applied a page are taken: a
    /// completed one has nothing to resume, and one that recorded no page is
    /// the same as no record at all. `snapshot_progress` already drops a
    /// resumed pull whose scope is not the one a round wants, so a stale
    /// record cannot redirect a round -- the worst it costs is being
    /// discarded.
    pub fn resume_snapshots(&mut self, recorded: Vec<(NodeId, SnapshotProgress)>) {
        for (peer, progress) in recorded {
            if progress.is_complete() || progress.pages() == 0 {
                continue;
            }
            info!(
                %peer,
                pages = progress.pages(),
                documents = progress.documents(),
                cursor = ?progress.after().map(ToString::to_string),
                "resuming a snapshot pull this node was part-way through"
            );
            if progress.scope().is_none() {
                self.hold_begins(peer);
            }
            self.snapshots.insert(peer, progress);
        }
    }

    /// A tick has opened, so the next pull at each peer opens that peer's
    /// contact for it: what [`Self::repair_due`] counts against
    /// [`REPAIR_COOLDOWN_ROUNDS`], and what `observe`/`observe_self` may
    /// record one repeated not-moved sighting against before
    /// [`FROZEN_CONTACTS`] (ADR-145), both count once per open, not once
    /// per pull or per tick. The replication loop calls this about once
    /// `cluster.sync_interval_secs` (ADR-195), whether that interval held
    /// one ordinary tick or a whole chain of reset ticks continuing one
    /// draining contact.
    pub fn tick_opened(&mut self) {
        self.checked_beside.clear();
        for repairs in self.repairs.values_mut() {
            repairs.counted = false;
        }
        for stall in self.by_peer.values_mut() {
            stall.counted_this_open = false;
        }
        for stall in self.by_self.values_mut() {
            stall.counted_this_open = false;
        }
    }

    /// Plan `repair` against `peer` on behalf of `collection` (ADR-148).
    /// `false` when one is already planned or under way for it, or one ran
    /// and the finding has not cleared or cooled down since.
    pub fn plan_repair(&mut self, peer: NodeId, collection: CollectionId, repair: Repair) -> bool {
        self.plan_repair_from(peer, collection, repair, false)
    }

    /// Plan a scoped snapshot for a confirmed existence finding (route (a)). Skips planning if a
    /// register hole is already remembered for `(peer, collection)` in this run.
    pub fn plan_existence_repair(&mut self, peer: NodeId, collection: CollectionId) -> bool {
        if self.register_holes.contains_key(&(peer, collection)) {
            return false;
        }
        let planned = self.plan_repair_from(peer, collection, Repair::Snapshot, false);
        if planned && let Some(repairs) = self.repairs.get_mut(&peer) {
            repairs.snapshot_origins.insert(collection, SnapshotOrigin::Existence);
        }
        planned
    }

    /// Plan the snapshot that a stop at a collection this node cannot make asks for (route (b)).
    /// When `(peer, collection)` already answered with a covered register physical, remembers the
    /// standing stop, warns once, and refuses to plan a second scoped fetch.
    pub fn plan_unknown_collection_fetch(
        &mut self,
        peer: NodeId,
        collection: CollectionId,
    ) -> bool {
        if let Some(&(created, _)) = self.register_stops_remembered.get(&(peer, collection)) {
            self.register_stops_standing.insert((peer, collection), created);
            if self.register_stop_warned.insert((peer, collection)) {
                warn!(
                    node = %peer,
                    collection = %collection,
                    created = ?created,
                    "this member is covered past the creation of a collection it has no \
                     record of; replication from this peer stops at that entry until its \
                     register is repaired"
                );
            }
            return false;
        }
        let planned = self.plan_repair_from(peer, collection, Repair::Snapshot, true);
        if planned && let Some(repairs) = self.repairs.get_mut(&peer) {
            repairs.snapshot_origins.insert(collection, SnapshotOrigin::UnknownFetch);
        }
        planned
    }

    /// Clear remembered door stop state for `peer` (every collection except `keep_id`, if any)
    /// when a window round gets past without stopping or stops on a different collection.
    pub(crate) fn clear_door_stops_for_peer(
        &mut self,
        peer: NodeId,
        keep_id: Option<CollectionId>,
    ) {
        self.register_divergence.clear_door_stops_for_peer(peer, keep_id);
        self.register_stops_remembered.retain(|&(p, id), _| p != peer || keep_id == Some(id));
    }

    /// Hidden-physical door entry point called by `sync_round` on an unknown-collection stop:
    /// - Round 1: remembers the stopping entry stamp and plans a scoped snapshot fetch.
    /// - Round 2 (`note_register_scoped_answer`): remembers `Physical { created, parked }`.
    /// - Round 3 (same entry stamp, remembered answer standing): confirms in one write
    ///   transaction (state-held row + pending repair record if `!parked`, or state-held row +
    ///   WARN if `parked`), queues the whole-database pull, and returns `false` (no second scoped
    ///   fetch). A parked answer lapses after `register_repair_cooldown` from when received.
    pub(crate) fn plan_unknown_collection_fetch_for_stop(
        &mut self,
        engine: &Engine,
        peer: NodeId,
        unknown: &kimmy_storage::sync::UnknownCollection,
    ) -> bool {
        let listed = self.listed_live_members();
        let now = self.hold_now();
        let action = self.register_divergence.on_unknown_collection_stop(
            engine,
            &mut self.whole_pull_gate,
            peer,
            unknown.id,
            unknown.stamp,
            unknown.is_loss_record,
            listed.as_ref(),
            now,
        );
        match action {
            crate::register_repair::DoorStopAction::PlanScopedFetch => {
                let planned = self.plan_repair_from(peer, unknown.id, Repair::Snapshot, true);
                if planned && let Some(repairs) = self.repairs.get_mut(&peer) {
                    repairs.snapshot_origins.insert(unknown.id, SnapshotOrigin::UnknownFetch);
                }
                planned
            }
            crate::register_repair::DoorStopAction::ConfirmedAndQueued
            | crate::register_repair::DoorStopAction::ConfirmedParkedOnly
            | crate::register_repair::DoorStopAction::AlreadyWaiting => {
                if let Some(&(created, _)) = self.register_stops_remembered.get(&(peer, unknown.id))
                {
                    self.register_stops_standing.insert((peer, unknown.id), created);
                    if self.register_stop_warned.insert((peer, unknown.id)) {
                        warn!(
                            node = %peer,
                            collection = %unknown.id,
                            created = ?created,
                            "this member is covered past the creation of a collection it has no \
                             record of; replication from this peer stops at that entry until its \
                             register is repaired"
                        );
                    }
                }
                false
            }
        }
    }

    /// Record what a scoped snapshot repair learned when the sender answered `register_answer`.
    pub(crate) fn note_register_scoped_answer(
        &mut self,
        engine: &Engine,
        peer_node: NodeId,
        peer_addr: SocketAddr,
        collection: CollectionId,
        origin: SnapshotOrigin,
        answer: &kimmy_storage::ScopedRegisterAnswer,
    ) {
        let kimmy_storage::ScopedRegisterAnswer::Physical { created, parked, recreation_logical } =
            *answer
        else {
            return;
        };
        let Ok(witnessed) = engine.witnessed_figure() else { return };
        let now = self.hold_now();
        let listed = self.listed_live_members();
        match origin {
            SnapshotOrigin::Existence => {
                if engine.has_record_of_physical(collection, created).unwrap_or(false) {
                    return;
                }
                if created.hlc > witnessed.get(created.origin()) {
                    self.register_answer_above_vector += 1;
                    return;
                }
                if self.register_holes.insert((peer_node, collection), created).is_none() {
                    warn!(
                        %peer_addr,
                        node = %peer_node,
                        collection = %collection,
                        created = ?created,
                        parked,
                        "existence repair learned that a collection this member has no record of \
                         belongs to the swap register and was created within this member's coverage"
                    );
                }
                self.register_divergence.confirm_existence_physical(
                    engine,
                    &mut self.whole_pull_gate,
                    peer_node,
                    collection,
                    created,
                    parked,
                    recreation_logical,
                    listed.as_ref(),
                    now,
                );
            }
            SnapshotOrigin::UnknownFetch => {
                if created.hlc > witnessed.get(created.origin()) {
                    self.register_answer_above_vector += 1;
                    return;
                }
                self.register_stops_remembered.insert((peer_node, collection), (created, parked));
                self.register_divergence.remember_door_physical(
                    peer_node,
                    collection,
                    created,
                    parked,
                    recreation_logical,
                    now,
                );
            }
            SnapshotOrigin::Other => {}
        }
    }

    /// Route (c): record that a count-repair fallback on a held hidden physical was refused
    /// without planning or sending a scoped snapshot. Warns once per `(peer, collection)` per run.
    pub(crate) fn note_hidden_count_fallback_refused(
        &mut self,
        peer_node: NodeId,
        peer_addr: SocketAddr,
        collection: CollectionId,
    ) {
        self.count_repair_hidden_refused += 1;
        if self.hidden_count_fallback_warned.insert((peer_node, collection)) {
            warn!(
                %peer_addr,
                node = %peer_node,
                collection = %collection,
                "count repair on a held hidden physical collection refused scoped snapshot \
                 fallback; the finding remains in kimmy_sync_divergent_collections"
            );
        }
    }

    /// Which route originated the currently active scoped snapshot repair for `peer`.
    pub(crate) fn active_snapshot_origin(&self, peer: NodeId) -> SnapshotOrigin {
        self.repairs.get(&peer).map_or(SnapshotOrigin::Other, |r| r.active_snapshot_origin)
    }

    /// Distinct collection ids remembered as register holes (route (a)) that this member still
    /// holds no record of. Falls immediately when a record arrives by any route.
    pub fn register_holes_gauge(&self, engine: &Engine) -> usize {
        let mut ids: BTreeSet<CollectionId> = BTreeSet::new();
        for (&(_, id), &created) in &self.register_holes {
            if !engine.has_record_of_physical(id, created).unwrap_or(false) {
                ids.insert(id);
            }
        }
        ids.len()
    }

    /// Count of `(peer, id)` pairs standing stopped on a covered missing register physical (route
    /// (b)). Prunes pairs whose record has arrived or whose peer left a non-empty live member list.
    pub fn register_stops_gauge(
        &mut self,
        engine: &Engine,
        live_members: Option<&HashSet<NodeId>>,
    ) -> usize {
        self.register_stops_standing.retain(|&(peer, id), &mut created| {
            let still_missing = !engine.has_record_of_physical(id, created).unwrap_or(false);
            let peer_present = match live_members {
                Some(members) if !members.is_empty() => members.contains(&peer),
                _ => true,
            };
            still_missing && peer_present
        });
        self.register_stops_standing.len()
    }

    /// Take the route (a)/(b)/(c) register diagnostic counters since the last tick.
    pub fn take_register_counts(&mut self) -> (usize, usize) {
        (
            std::mem::take(&mut self.register_answer_above_vector),
            std::mem::take(&mut self.count_repair_hidden_refused),
        )
    }

    fn plan_repair_from(
        &mut self,
        peer: NodeId,
        collection: CollectionId,
        repair: Repair,
        exempt_from_cooldown: bool,
    ) -> bool {
        let kind = repair.kind();
        // A digest repair is not planned beside a count repair of the collection, queued,
        // active or cooling: the replay lands what a digest repair would for the ids it
        // holds. (A count repair is not refused beside a digest one.)
        if kind == RepairKind::Digest && self.count_repair_pending(peer, collection) {
            return false;
        }
        // And not for a peer with a whole-database pull pending: the in-memory
        // progress holds one entry per peer, and the two would reset each other
        // every round.
        if kind != RepairKind::Count && self.whole_database_pending(peer) {
            return false;
        }
        let repairs = self.repairs.entry(peer).or_default();
        if (!exempt_from_cooldown && repairs.done.contains_key(&(collection, kind)))
            || repairs.active.is_some_and(|(id, r)| id == collection && r.kind() == kind)
            || repairs.queued.contains_key(&(collection, kind))
        {
            return false;
        }
        if exempt_from_cooldown {
            repairs.done.remove(&(collection, kind));
        }
        if kind == RepairKind::Count {
            // A new repair takes nothing over from one of the collection that was planned before it.
            repairs.set_aside.remove(&collection);
            repairs.snapshot_origins.remove(&collection);
        }
        repairs.queued.insert((collection, kind), repair);
        // Record only: filled only where a round observer is set; nothing planned changes.
        if self.recording {
            self.recorded_plans.push((peer, collection, repair));
        }
        true
    }

    /// Record `ask`, the digest ask this loop just sent to `peer`, for the round report: only where a round
    /// observer is set (`recording`). Nothing sent changes, and no time of sending.
    pub(crate) fn record_ask(&mut self, peer: NodeId, ask: Option<&kimmy_storage::DigestAsk>) {
        if self.recording
            && let Some(ask) = ask
        {
            self.recorded_asks.push((peer, ask.clone()));
        }
    }

    /// Whether a count repair of `collection` is queued, active or cooling against `peer`.
    fn count_repair_pending(&self, peer: NodeId, collection: CollectionId) -> bool {
        self.repairs.get(&peer).is_some_and(|repairs| {
            repairs.done.contains_key(&(collection, RepairKind::Count))
                || repairs.queued.contains_key(&(collection, RepairKind::Count))
                || repairs
                    .active
                    .is_some_and(|(id, r)| id == collection && r.kind() == RepairKind::Count)
        })
    }

    /// Whether a whole-database pull is pending for `peer`: begun, with a page applied,
    /// and not complete. (`snapshot_pending` is across all peers.)
    fn whole_database_pending(&self, peer: NodeId) -> bool {
        self.snapshots.get(&peer).is_some_and(|progress| {
            progress.scope().is_none() && !progress.is_complete() && progress.pages() > 0
        })
    }

    /// The loop guard's time and the rotation it is judged by, set at the start of each
    /// tick: `now` since the loop started, and how long the count rotation takes to name
    /// every collection once (the deadline of R2 and the de-duplication of R4 read it).
    pub fn set_repair_clock(&mut self, now: Duration, rotation: Duration) {
        self.set_repair_time(now);
        self.ledger.set_rotation(rotation);
    }

    /// Only the loop guard's time: set at the start of every tick, before the collections
    /// are listed, so the deadlines of unjudged repairs pass whether or not the listing
    /// succeeds.
    pub fn set_repair_time(&mut self, now: Duration) {
        self.repair_clock = now;
    }

    /// What the document repair counted since this was last called.
    pub fn take_repair_counts(&mut self) -> RepairCounts {
        std::mem::take(&mut self.repair_counts)
    }

    /// Collections the loop guard has stopped for recurring (a gauge).
    pub fn stopped_collections(&mut self) -> usize {
        self.ledger.stopped_collections(LedgerKind::Digest, self.repair_clock)
    }

    pub fn definition_stopped_collections(&mut self) -> usize {
        self.ledger.stopped_collections(LedgerKind::Definition, self.repair_clock)
    }

    /// Whether this is the first repair page `peer` has sent with no tombstone horizon.
    fn first_without_horizon(&mut self, peer: NodeId) -> bool {
        self.no_horizon_said.insert(peer)
    }

    /// A digest finding against `peer` for `collection` is confirmed, as it is at every
    /// contact it stands: the first one after a repair cleared it is an episode (R4).
    pub fn digest_finding_confirmed(
        &mut self,
        peer: NodeId,
        collection: CollectionId,
    ) -> Confirmed {
        let key = LedgerKey { peer, collection, kind: LedgerKind::Digest };
        let confirmed = self.ledger.confirmed(key, self.repair_clock);
        if confirmed.newly_stopped {
            self.repair_counts.digest_judgements[Judgement::Recurring.index()] += 1;
        }
        confirmed
    }

    /// Plan a document repair of `collection` against `peer` for a confirmed digest
    /// finding, or say why not (R5 and the planner's gates).
    pub fn plan_digest_repair(
        &mut self,
        peer: NodeId,
        collection: CollectionId,
        cut: VersionVector,
    ) -> DigestPlan {
        if self.count_repair_pending(peer, collection) {
            self.digest_repair_refused(peer, collection, DigestRepairOutcome::SkippedCountRepair);
            return DigestPlan::SkippedCountRepair;
        }
        if self.whole_database_pending(peer) {
            return DigestPlan::WholeDatabasePending;
        }
        let key = LedgerKey { peer, collection, kind: LedgerKind::Digest };
        match self.ledger.may_plan(key, self.repair_clock) {
            MayPlan::Yes => {}
            held => return DigestPlan::Held(held),
        }
        if !self.plan_repair(peer, collection, Repair::Converge) {
            return DigestPlan::Duplicate;
        }
        self.ledger.started(key, self.repair_clock);
        if let Some(repairs) = self.repairs.get_mut(&peer) {
            repairs.cuts.insert(collection, cut);
        }
        DigestPlan::Planned
    }

    /// Plan a definition repair of `collection` against `peer` for a confirmed definition
    /// finding, or say why not. Independent of a count repair for the collection (it changes
    /// no document); not for a peer with a whole-database pull pending; held by the loop
    /// guard. `limit` is `cluster.repair_max_index_documents`.
    pub fn plan_definition_repair(
        &mut self,
        peer: NodeId,
        collection: CollectionId,
        limit: u64,
    ) -> DigestPlan {
        if self.whole_database_pending(peer) {
            return DigestPlan::WholeDatabasePending;
        }
        let key = LedgerKey { peer, collection, kind: LedgerKind::Definition };
        match self.ledger.may_plan(key, self.repair_clock) {
            MayPlan::Yes => {}
            held => return DigestPlan::Held(held),
        }
        if !self.plan_repair(peer, collection, Repair::Definitions) {
            return DigestPlan::Duplicate;
        }
        self.ledger.started(key, self.repair_clock);
        if let Some(repairs) = self.repairs.get_mut(&peer) {
            repairs.limits.insert(collection, limit);
        }
        DigestPlan::Planned
    }

    /// Bound the queued Converge repair of `collection` against `peer`: it ends as finished
    /// once its pages have carried `documents` rows, documents and tombstones, and two
    /// full pages' worth more (the planner passes the collection's live count when it
    /// plans, and the size gate on top), however much the collection has grown by then
    /// (repair design section 2.6).
    ///
    /// **Rows, not pages** (ADR-249): a page is cut by its byte budget
    /// (`kimmy_storage::SNAPSHOT_PAGE_BYTES`) as well as at `SNAPSHOT_PAGE` rows, so a page
    /// of large documents carries fewer; counted in pages, that would end the repair
    /// before it had walked the collection. A full page is `SNAPSHOT_PAGE` rows, so where
    /// every page is full this is the bound it was, `documents / SNAPSHOT_PAGE + 2` pages.
    pub fn bound_converge(&mut self, peer: NodeId, collection: CollectionId, documents: u64) {
        let rows = documents.saturating_add(2 * kimmy_storage::SNAPSHOT_PAGE as u64);
        let rows = usize::try_from(rows).unwrap_or(usize::MAX);
        if let Some(repairs) = self.repairs.get_mut(&peer) {
            repairs.row_bounds.insert(collection, rows);
        }
    }

    /// The rows the active Converge repair against `peer` may walk (0: unbounded).
    fn converge_row_bound(&self, peer: NodeId) -> usize {
        self.repairs.get(&peer).map_or(0, |repairs| repairs.active_row_bound)
    }

    /// A definition plan gate refused a repair (`too_large`, `disabled`).
    pub fn definition_repair_refused(
        &mut self,
        peer: NodeId,
        collection: CollectionId,
        why: DigestRepairOutcome,
    ) {
        if self.refusals_counted.insert((peer, collection, LedgerKind::Definition, why)) {
            self.repair_counts.definition_repairs[why.index()] += 1;
        }
    }

    /// A definition finding against `peer` for `collection` is confirmed, as at every contact
    /// it stands (R4).
    pub fn definition_finding_confirmed(
        &mut self,
        peer: NodeId,
        collection: CollectionId,
    ) -> Confirmed {
        let key = LedgerKey { peer, collection, kind: LedgerKind::Definition };
        self.ledger.confirmed(key, self.repair_clock)
    }

    /// The first compared definition digest after a repair's end said `judged`; `explained`
    /// when the comparison was explained by a refusal hint (not effective).
    pub fn judge_definition_repair(
        &mut self,
        peer: NodeId,
        collection: CollectionId,
        judged: Judged,
        explained: bool,
    ) -> Option<Verdict> {
        let key = LedgerKey { peer, collection, kind: LedgerKind::Definition };
        let verdict = self.ledger.judge(key, self.repair_clock, judged)?;
        let result = match (judged, explained) {
            (_, true) => DefinitionJudgement::Explained,
            (Judged::Effective, false) => DefinitionJudgement::Effective,
            (Judged::Ineffective, false) => DefinitionJudgement::Ineffective,
        };
        self.repair_counts.definition_judgements[result.index()] += 1;
        Some(verdict)
    }

    /// Forget definition repairs done against `peer` for collections the definition digest
    /// no longer reports against it.
    pub fn retain_definition(&mut self, peer: NodeId, still_reported: &BTreeSet<CollectionId>) {
        if let Some(repairs) = self.repairs.get_mut(&peer) {
            repairs.done.retain(|(collection, kind), _| {
                *kind != RepairKind::Definition || still_reported.contains(collection)
            });
        }
        self.refusals_counted.retain(|(p, c, kind, _)| {
            *p != peer || *kind != LedgerKind::Definition || still_reported.contains(c)
        });
    }

    /// A plan gate refused a document repair: counted where it is refused, not at a pull's
    /// end (`too_large`, `disabled`).
    pub fn digest_repair_refused(
        &mut self,
        peer: NodeId,
        collection: CollectionId,
        why: DigestRepairOutcome,
    ) {
        if self.refusals_counted.insert((peer, collection, LedgerKind::Digest, why)) {
            self.repair_counts.digest_repairs[why.index()] += 1;
        }
    }

    /// The first compared probe of the digest after a repair's end said `judged` (R2).
    pub fn judge_digest_repair(
        &mut self,
        peer: NodeId,
        collection: CollectionId,
        judged: Judged,
    ) -> Option<Verdict> {
        let key = LedgerKey { peer, collection, kind: LedgerKind::Digest };
        let verdict = self.ledger.judge(key, self.repair_clock, judged)?;
        let result = match judged {
            Judged::Effective => Judgement::Effective,
            Judged::Ineffective => Judgement::Ineffective,
        };
        self.repair_counts.digest_judgements[result.index()] += 1;
        Some(verdict)
    }

    /// End the repairs whose deadline passed with no compared probe (R2). Returns the
    /// keys and what became of each, for the loop's log.
    pub fn expire_repairs(&mut self) -> Vec<(LedgerKey, Verdict)> {
        let expired = self.ledger.expire(self.repair_clock);
        for (key, _) in &expired {
            match key.kind {
                LedgerKind::Digest => {
                    self.repair_counts.digest_judgements[Judgement::Unjudged.index()] += 1;
                }
                LedgerKind::Definition => {
                    self.repair_counts.definition_judgements
                        [DefinitionJudgement::Unjudged.index()] += 1;
                }
            }
        }
        expired
    }

    /// R7: forget the loop guard's state for collections no longer held and for members that
    /// were removed. `live` is the cluster's live member list, which SWIM shrinks the moment
    /// a member is marked down (a restart, a six-second cut); a member is removed only when
    /// it has been absent from it for [`MEMBER_GRACE`], so a peer that is down for a tick
    /// keeps its level, back-off and arm. Returns the members to keep (the live ones and the
    /// ones in grace) for the tracker's pruning, or `None` when there is no member list.
    pub fn retain_ledger(
        &mut self,
        held: &BTreeSet<CollectionId>,
        live: Option<&BTreeSet<NodeId>>,
    ) -> Option<BTreeSet<NodeId>> {
        let known = live.map(|live| {
            let now = self.repair_clock;
            for peer in live {
                self.members_seen.insert(*peer, now);
            }
            self.members_seen.retain(|_, seen| now.saturating_sub(*seen) < MEMBER_GRACE);
            self.members_seen.keys().copied().collect::<BTreeSet<NodeId>>()
        });
        self.ledger.retain(held, known.as_ref());
        if let Some(known) = &known {
            self.no_horizon_said.retain(|peer| known.contains(peer));
            self.repairs.retain(|peer, _| known.contains(peer));
            self.refusals_counted.retain(|(peer, ..)| known.contains(peer));
        }
        known
    }

    /// The document repair against `peer` for `collection` ended as `end`, counted as
    /// `outcome`.
    fn digest_ended(
        &mut self,
        peer: NodeId,
        collection: CollectionId,
        end: End,
        outcome: DigestRepairOutcome,
    ) {
        self.repair_ended_as(
            peer,
            collection,
            RepairKind::Digest,
            end,
            outcome,
            EndData::default(),
        );
    }

    /// A repair with a ledger entry ended as `end`, counted in its kind's series.
    fn repair_ended_as(
        &mut self,
        peer: NodeId,
        collection: CollectionId,
        kind: RepairKind,
        end: End,
        outcome: DigestRepairOutcome,
        data: EndData,
    ) {
        let Some(ledger_kind) = kind.ledger() else {
            return;
        };
        log_repair_end(peer, collection, kind, outcome, &data);
        match ledger_kind {
            LedgerKind::Digest => self.repair_counts.digest_repairs[outcome.index()] += 1,
            LedgerKind::Definition => {
                self.repair_counts.definition_repairs[outcome.index()] += 1;
            }
        }
        let key = LedgerKey { peer, collection, kind: ledger_kind };
        if let Some(Verdict::TransientClimb { level, not_before }) =
            self.ledger.ended(key, self.repair_clock, end)
        {
            warn!(
                peer = %peer,
                collection = %collection,
                level,
                not_before_secs = not_before.as_secs(),
                "a divergence repair has ended without a result three times running; backing off"
            );
        }
    }

    /// A definition repair's page applied: the indexes it built and skipped are counted, and
    /// a build is the repair's progress.
    fn definitions_page_applied(&mut self, peer: NodeId, applied: &kimmy_storage::SnapshotApplied) {
        let counts = applied.definitions.counts();
        for (slot, n) in self.repair_counts.definition_indexes.iter_mut().zip(counts) {
            *slot += n;
        }
        if let Some(repairs) = self.repairs.get_mut(&peer) {
            repairs.tally.built += applied.definitions.built;
            repairs.definitions = applied.definitions;
            repairs.definitions_left.clone_from(&applied.definitions_left);
        }
    }

    /// A document repair's page applied: what it wrote is added to the repair's tally and
    /// to the row counters.
    fn converge_page_applied(&mut self, peer: NodeId, applied: &kimmy_storage::SnapshotApplied) {
        let page = Tally {
            applied: applied.applied,
            created: applied.created,
            left: applied.left,
            left_tombstone: applied.left_tombstone,
            superseded: applied.superseded,
            applied_at_cut: applied.applied_at_cut,
            created_at_cut: applied.created_at_cut,
            built: 0,
        };
        let rows = &mut self.repair_counts.digest_rows;
        rows[RowResult::Applied.index()] += page.applied;
        rows[RowResult::Created.index()] += page.created;
        rows[RowResult::Left.index()] += page.left;
        rows[RowResult::LeftTombstone.index()] += page.left_tombstone;
        rows[RowResult::Superseded.index()] += page.superseded;
        if let Some(repairs) = self.repairs.get_mut(&peer) {
            for id in &applied.left_ids {
                if repairs.left_ids.len() < kimmy_storage::LEFT_IDS_NAMED {
                    repairs.left_ids.push(id.clone());
                }
            }
            let tally = &mut repairs.tally;
            tally.applied += page.applied;
            tally.created += page.created;
            tally.left += page.left;
            tally.left_tombstone += page.left_tombstone;
            tally.superseded += page.superseded;
            tally.applied_at_cut += page.applied_at_cut;
            tally.created_at_cut += page.created_at_cut;
        }
    }

    /// The repair the round with `peer` now opening runs, if any: the one
    /// under way, or the next planned. Also counts the round against every
    /// repair done for this peer, for the cooldown, and against the repair
    /// under way, which is abandoned to the cooldown after
    /// [`REPAIR_ATTEMPTS`] rounds that did not advance it.
    ///
    /// While `peer_catching_up` (the peer's block on this contact says so) a count
    /// repair's replay is not handed out: one under way stays under way and one
    /// queued stays queued, and the round is not counted against it, since it was
    /// not handed out. It reads a state that is about to change, and it was planned
    /// before the peer said so (ADR-237's addendum). A snapshot of one collection is
    /// handed out: it only adds what this member lacks, and the one a pull plans when
    /// it stops at a collection this member has no record of is what lets the pull go
    /// on.
    pub fn repair_due(
        &mut self,
        peer: NodeId,
        peer_catching_up: bool,
    ) -> Option<(CollectionId, Repair)> {
        // Planned whole-database pulls (register divergence repairs and hidden-physical count
        // repairs) are governed by `WholePullGate`, exempt from the `whole_pending` promotion
        // filter so they resume their own whole-database cursor, and take priority over any
        // other active or queued repair on `peer`.
        let now = self.hold_now();
        if let Some(planned_kind) = self.whole_pull_gate.active_or_startable_kind_for(peer, now) {
            let target = match planned_kind {
                crate::whole_pull_gate::PlannedPullKind::Register => {
                    Some((CollectionId(0), Repair::Register))
                }
                crate::whole_pull_gate::PlannedPullKind::HiddenPhysicalCount(coll) => {
                    Some((coll, Repair::HiddenPhysicalWhole))
                }
                crate::whole_pull_gate::PlannedPullKind::ReplayBeyondHorizon => {
                    Some((CollectionId(0), Repair::ReplayBeyondHorizon))
                }
            };
            if let Some((coll, repair)) = target {
                self.shelve_or_takeover_for_whole_pull(peer);
                return Some((coll, repair));
            }
        }
        let repairs = self.repairs.get_mut(&peer)?;
        // Repairs with a ledger entry that this call ends, for the loop guard.
        let mut ended: Vec<(CollectionId, RepairKind, EndData)> = Vec::new();
        // Queued Converge repairs a count repair of their collection made redundant.
        let mut redundant: Vec<CollectionId> = Vec::new();
        // Once per contact, not once per pull: a draining tick asks this
        // several times, and the cooldown below is a constant argued in
        // minutes (ADR-157). The stall accounting under it stays per pull,
        // because a pull *is* a round the repair was handed out for.
        if !std::mem::replace(&mut repairs.counted, true) {
            repairs.done.retain(|_, contacts| {
                *contacts += 1;
                *contacts < REPAIR_COOLDOWN_ROUNDS
            });
            // A new contact: its Converge pull is not yet handed out, and it is the resting
            // one if the last had a Converge pull.
            repairs.handed = false;
            repairs.resting = std::mem::take(&mut repairs.rest_next);
        }
        // The alternation is per peer, not per repair (repair design section 2.6): after any
        // Converge or Definitions pull to this peer the next contact is an ordinary one,
        // whichever repair comes next, and a second pull of the contact that had one is
        // ordinary too. Nothing is counted as stalled: the repair was not handed out. (A
        // count repair is not alternated; ADR-148.)
        let ordinary = repairs.resting || repairs.handed;
        if ordinary && matches!(repairs.active, Some((_, Repair::Converge | Repair::Definitions))) {
            return None;
        }
        let fetch = repairs.unknown_fetch();
        if peer_catching_up
            && fetch.is_none()
            && matches!(repairs.active, Some((_, Repair::Replay { .. })))
        {
            return None;
        }
        // A repair handed out on the previous round and neither advanced
        // nor finished since: the round failed, or the snapshot landed no
        // page. Counted here rather than at the failure, because a round
        // that fails never returns to this module at all; a round that
        // advanced says so and starts the run again, so exactly
        // `REPAIR_ATTEMPTS` rounds landing nothing abandon a repair whether
        // or not it had advanced before them.
        if repairs.active.is_some() {
            if std::mem::take(&mut repairs.advanced) {
                repairs.stalled = 0;
            } else {
                repairs.stalled += 1;
            }
            if repairs.stalled >= REPAIR_ATTEMPTS
                && let Some((collection, abandoned)) = repairs.active.take()
            {
                warn!(
                    node = %peer,
                    collection = %collection,
                    attempts = REPAIR_ATTEMPTS,
                    "a repair against this peer has not advanced; abandoning it until the \
                     divergence check reports the collection again or the cooldown passes"
                );
                repairs.done.insert((collection, abandoned.kind()), 0);
                if abandoned.kind() != RepairKind::Count {
                    ended.push((collection, abandoned.kind(), repairs.take_end_data()));
                }
                repairs.stalled = 0;
                repairs.advanced = false;
                // Whatever of its snapshot was pulled is kept — the pages
                // are applied — but not resumed: the next repair of the
                // collection, after the cooldown, starts over.
                if self.snapshots.get(&peer).is_some_and(|p| p.scope() == Some(collection)) {
                    self.snapshots.remove(&peer);
                    self.forgotten_pulls.push((peer, Some(collection)));
                }
            }
        }
        // The pull stops at that collection again until it is here, and what the peer wrote after it waits. So its fetch
        // goes before a replay, which goes on after it from where it was, to where it was to end (ADR-324). It cannot
        // keep the replay from ending: it is planned by a pull, and the round of a pull has a window of the replay.
        if fetch.is_some()
            && let Some((collection, replay @ Repair::Replay { .. })) = repairs.active
        {
            repairs.active = None;
            repairs.set_aside.insert(collection, (repairs.active_until, repairs.stalled));
            repairs.queued.insert((collection, RepairKind::Count), replay);
        }
        if repairs.active.is_none() {
            // A document (Converge) repair waits while a whole-database pull is pending
            // for this peer: the in-memory progress holds one entry per peer, and the two
            // would reset each other every round.
            let whole_pending = self.snapshots.get(&peer).is_some_and(|progress| {
                progress.scope().is_none() && !progress.is_complete() && progress.pages() > 0
            });
            let mut keys: Vec<_> = repairs.queued.keys().copied().collect();
            keys.sort_by_key(|(collection, _)| Some(*collection) != fetch);
            let mut next = None;
            for (collection, kind) in keys {
                // A document or definition repair waits for the whole-database pull, and for
                // the contact that is ordinary.
                if kind != RepairKind::Count && (whole_pending || ordinary) {
                    continue;
                }
                // A count repair's replay waits for a peer that is catching up.
                if peer_catching_up
                    && matches!(
                        repairs.queued.get(&(collection, kind)),
                        Some(Repair::Replay { .. })
                    )
                {
                    continue;
                }
                // The count gate again, at promotion: a Converge queued before a count repair
                // of the same collection was planned would run beside it, for nothing.
                if kind == RepairKind::Digest
                    && (repairs.done.contains_key(&(collection, RepairKind::Count))
                        || repairs.queued.contains_key(&(collection, RepairKind::Count)))
                {
                    repairs.queued.remove(&(collection, kind));
                    repairs.cuts.remove(&collection);
                    redundant.push(collection);
                    continue;
                }
                next = Some((collection, kind));
                break;
            }
            repairs.active =
                next.and_then(|key| repairs.queued.remove(&key).map(|repair| (key.0, repair)));
            let left = match repairs.active {
                Some((collection, Repair::Replay { .. })) => repairs.set_aside.remove(&collection),
                _ => None,
            };
            (repairs.active_until, repairs.stalled) = left.unwrap_or_default();
            repairs.advanced = false;
            repairs.window_took = Duration::ZERO;
            repairs.window_owed = false;
            repairs.tally = Tally::default();
            repairs.left_ids.clear();
            repairs.definitions = Default::default();
            repairs.definitions_left.clear();
            repairs.active_cut = match repairs.active {
                Some((collection, Repair::Converge)) => {
                    repairs.cuts.remove(&collection).unwrap_or_default()
                }
                _ => VersionVector::default(),
            };
            repairs.active_limit = match repairs.active {
                Some((collection, Repair::Definitions)) => {
                    repairs.limits.remove(&collection).unwrap_or(0)
                }
                _ => 0,
            };
            repairs.active_row_bound = match repairs.active {
                Some((collection, Repair::Converge)) => {
                    repairs.row_bounds.remove(&collection).unwrap_or(0)
                }
                _ => 0,
            };
            repairs.active_snapshot_origin = match repairs.active {
                Some((collection, Repair::Snapshot)) => {
                    repairs.snapshot_origins.remove(&collection).unwrap_or(SnapshotOrigin::Other)
                }
                _ => SnapshotOrigin::Other,
            };
        }
        let active = repairs.active;
        if matches!(active, Some((_, Repair::Converge | Repair::Definitions))) {
            // Handed out: this contact has had its pull and the next one rests.
            repairs.handed = true;
            repairs.rest_next = true;
        }
        for (collection, kind, data) in ended {
            self.repair_ended_as(
                peer,
                collection,
                kind,
                End::Transient(Transient::Abandoned),
                DigestRepairOutcome::Abandoned,
                data,
            );
        }
        for collection in redundant {
            self.repair_ended_as(
                peer,
                collection,
                RepairKind::Digest,
                End::Transient(Transient::Cancelled),
                DigestRepairOutcome::SkippedCountRepair,
                EndData::default(),
            );
        }
        active
    }

    /// Whether a snapshot pull scoped to `scope` was left to resume with
    /// `peer`: one that applied at least a page and has not completed.
    fn snapshot_resumes(
        &self,
        peer: NodeId,
        scope: Option<CollectionId>,
        policy: kimmy_storage::SnapshotPolicy,
    ) -> bool {
        self.snapshots.get(&peer).is_some_and(|p| {
            p.scope() == scope && p.policy() == policy && p.pages() > 0 && !p.is_complete()
        })
    }

    /// The snapshot pull with `peer` scoped to `scope`: the one left to
    /// resume, or a fresh one. A pull left over for another scope is
    /// dropped — a round pulls one snapshot, and the one it wants is this.
    fn snapshot_progress(
        &mut self,
        peer: NodeId,
        scope: Option<CollectionId>,
        policy: kimmy_storage::SnapshotPolicy,
    ) -> &mut SnapshotProgress {
        let cut = self.repairs.get(&peer).map(|r| r.active_cut.clone()).unwrap_or_default();
        let limit = self.repairs.get(&peer).map_or(0, |r| r.active_limit);
        let fresh = || match (scope, policy) {
            (Some(id), kimmy_storage::SnapshotPolicy::Converge) => {
                SnapshotProgress::of_collection_converging(id, cut.clone())
            }
            (Some(id), kimmy_storage::SnapshotPolicy::Definitions) => {
                SnapshotProgress::of_collection_definitions(id, limit)
            }
            (Some(id), _) => SnapshotProgress::of_collection(id),
            (None, _) => SnapshotProgress::whole_database(),
        };
        let progress = self.snapshots.entry(peer).or_insert_with(fresh);
        // Keyed by scope **and policy**: a left-over progress of the other kind is
        // never reused, whatever its scope.
        if progress.scope() != scope || progress.policy() != policy || progress.is_complete() {
            *progress = fresh();
        }
        progress
    }

    /// A page of the snapshot with `peer` was applied: the repair it
    /// serves, if it serves one, advanced, and its stall run starts again —
    /// exactly as a replay's does when its window moves (ADR-152).
    fn snapshot_advanced(&mut self, peer: NodeId) {
        let scope = self.snapshots.get(&peer).and_then(SnapshotProgress::scope);
        if let Some(repairs) = self.repairs.get_mut(&peer)
            && let Some((collection, repair)) = repairs.active
            // Its own snapshot (a Snapshot, Converge, Register, or HiddenPhysicalWhole repair,
            // whatever progress is held), or the snapshot of its collection a refused replay
            // fell back to.
            && (matches!(
                repair,
                Repair::Snapshot
                    | Repair::Converge
                    | Repair::Register
                    | Repair::HiddenPhysicalWhole
                    | Repair::ReplayBeyondHorizon
            ) || scope == Some(collection))
        {
            repairs.advanced = true;
        }
    }

    /// The snapshot with `peer` stopped at a page that waits for this node's
    /// drop purger (ADR-189): the repair it serves is waiting, not stalled.
    /// Nothing is wrong with the peer or the page, and the wait ends when the
    /// purge does (a purger that dies stops the process, ADR-184), so it must
    /// not count towards [`REPAIR_ATTEMPTS`] and be abandoned into the
    /// cooldown with its cursor dropped.
    fn snapshot_waiting(&mut self, peer: NodeId) {
        self.snapshot_advanced(peer);
    }

    /// The snapshot pull with `peer` is complete: nothing to resume.
    fn snapshot_done(&mut self, peer: NodeId) {
        self.snapshots.remove(&peer);
    }

    /// Forget a snapshot pull scoped to `scope` left to resume with `peer`,
    /// if there is one. The pages it applied stay applied; what is dropped
    /// is the cursor, for a round that showed the pull is no longer the
    /// one wanted.
    /// The stored row of the pull, and what it staged of the carry, is cleared by [`flush_forgotten_pulls`] (ADR-272).
    fn snapshot_forgotten(&mut self, peer: NodeId, scope: Option<CollectionId>) {
        if self.snapshots.get(&peer).is_some_and(|p| p.scope() == scope) {
            self.snapshots.remove(&peer);
            if scope.is_none() {
                self.whole_first_page_asked_at.remove(&peer);
            }
            self.forgotten_pulls.push((peer, scope));
        }
    }

    /// The peers a pull is held for in memory.
    #[cfg(test)]
    pub(crate) fn pulls_held_for_test(&self) -> Vec<NodeId> {
        self.snapshots.keys().copied().collect()
    }

    /// The pulls forgotten since the last call, for the one that has the engine to clear their stored rows.
    fn take_forgotten_pulls(&mut self) -> Vec<(NodeId, Option<CollectionId>)> {
        std::mem::take(&mut self.forgotten_pulls)
    }

    /// The peers whose pulls, recorded or held in memory, are to be forgotten: absent from the live member list (`live`) for
    /// [`MEMBER_GRACE`] without a break, by the loop guard's clock. Their in-memory pulls are removed here; the caller clears the stored
    /// rows. A peer listed again before the grace loses its clock. `None`, or an EMPTY list, forgets nothing and keeps no clock: a node
    /// that has just started has no member list yet, and a list that is empty says nothing of who has left (ADR-272).
    pub fn pulls_of_unlisted_peers(
        &mut self,
        recorded: &[NodeId],
        live: Option<&BTreeSet<NodeId>>,
    ) -> Vec<NodeId> {
        let Some(live) = live.filter(|live| !live.is_empty()) else {
            self.pulls_absent_since.clear();
            return Vec::new();
        };
        let now = self.repair_clock;
        let mut absent: BTreeSet<NodeId> = recorded.iter().copied().collect();
        absent.extend(self.snapshots.keys().copied());
        absent.retain(|peer| !live.contains(peer));
        self.pulls_absent_since.retain(|peer, _| absent.contains(peer));
        let mut due = Vec::new();
        for peer in absent {
            let since = *self.pulls_absent_since.entry(peer).or_insert(now);
            if now.saturating_sub(since) >= MEMBER_GRACE {
                self.pulls_absent_since.remove(&peer);
                self.snapshots.remove(&peer);
                due.push(peer);
            }
        }
        due
    }

    /// A whole-database pull is about to start for `peer`: an active `Converge` repair
    /// against it is abandoned as transient (it changes nothing but takes the cooldown),
    /// so the two never reset each other's in-memory progress round after round (the
    /// gate at planning cannot see a pull that starts after the repair was planned).
    fn whole_database_takes_over(&mut self, peer: NodeId) {
        let Some(repairs) = self.repairs.get_mut(&peer) else {
            return;
        };
        // Queued digest repairs go too: a queued repair `repair_due` promotes would
        // get a round and reset the whole-database cursor to page one, so with k queued
        // the catch-up would restart k times. They are re-planned when the finding is
        // reported again, after the pull.
        let mut ended: Vec<(CollectionId, RepairKind, EndData)> = repairs
            .queued
            .keys()
            .filter(|(_, kind)| *kind != RepairKind::Count)
            .map(|(collection, kind)| (*collection, *kind, EndData::default()))
            .collect();
        repairs.queued.retain(|(_, kind), _| *kind == RepairKind::Count);
        repairs.cuts.clear();
        repairs.limits.clear();
        if let Some((collection, active @ (Repair::Converge | Repair::Definitions))) =
            repairs.active
        {
            repairs.active = None;
            repairs.done.insert((collection, active.kind()), 0);
            repairs.stalled = 0;
            repairs.advanced = false;
            ended.push((collection, active.kind(), repairs.take_end_data()));
            warn!(
                node = %peer,
                collection = %collection,
                "a whole-database pull from this peer takes over; the repair against it is \
                 abandoned until the divergence check reports the collection again or the \
                 cooldown passes"
            );
        }
        for (collection, kind, data) in ended {
            self.repair_ended_as(
                peer,
                collection,
                kind,
                End::Transient(Transient::WholeDatabaseTookOver),
                DigestRepairOutcome::Transient,
                data,
            );
        }
    }

    /// The repair under way against `peer` continues next round as `next`.
    fn repair_continues(&mut self, peer: NodeId, next: Repair) {
        if let Some(repairs) = self.repairs.get_mut(&peer)
            && let Some(active) = &mut repairs.active
            && active.1 != next
        {
            active.1 = next;
            // It advanced, so the stall run starts again at the next round. One that goes on
            // from where it was did not: a round of it counts as one that landed nothing.
            repairs.advanced = true;
        }
    }

    /// The replay with `peer` stopped at an entry that this member cannot take yet: a creation that waits for its drop
    /// purger, a clock that is not due, what stands behind a parked event. It is waiting, not stalled, as at
    /// [`Self::snapshot_waiting`].
    fn replay_waiting(&mut self, peer: NodeId) {
        if let Some(repairs) = self.repairs.get_mut(&peer)
            && repairs.active.is_some()
        {
            repairs.advanced = true;
        }
    }

    /// Cancel the repairs of `collection` still queued against any peer,
    /// returning how many. One under way finishes as it would: its page has
    /// already been judged.
    fn repairs_cancelled(&mut self, collection: CollectionId) -> usize {
        let mut cancelled: Vec<(NodeId, RepairKind)> = Vec::new();
        let total = self
            .repairs
            .iter_mut()
            .map(|(peer, repairs)| {
                [RepairKind::Count, RepairKind::Digest, RepairKind::Definition]
                    .into_iter()
                    .filter(|kind| {
                        let removed = repairs.queued.remove(&(collection, *kind)).is_some();
                        if *kind == RepairKind::Count {
                            repairs.set_aside.remove(&collection);
                        }
                        if removed && *kind != RepairKind::Count {
                            repairs.cuts.remove(&collection);
                            repairs.limits.remove(&collection);
                            cancelled.push((*peer, *kind));
                        }
                        removed
                    })
                    .count()
            })
            .sum();
        for (peer, kind) in cancelled {
            self.repair_ended_as(
                peer,
                collection,
                kind,
                End::Transient(Transient::Cancelled),
                DigestRepairOutcome::Transient,
                EndData::default(),
            );
        }
        total
    }

    /// The repair under way against `peer` is done.
    pub(crate) fn repair_finished(&mut self, peer: NodeId) {
        self.repair_ended(peer, None);
    }

    /// The repair under way against `peer` ended without a result to judge: `why` is
    /// the loop guard's R1 reason. For a document repair only; the count half has no
    /// ledger.
    fn repair_ended_transient(&mut self, peer: NodeId, why: Transient) {
        self.repair_ended(peer, Some(why));
    }

    fn repair_ended(&mut self, peer: NodeId, transient: Option<Transient>) {
        let mut ledger_end = None;
        if let Some(repairs) = self.repairs.get_mut(&peer)
            && let Some((collection, finished)) = repairs.active.take()
        {
            repairs.done.insert((collection, finished.kind()), 0);
            repairs.stalled = 0;
            // The page that finished it must not be read as advancing the
            // next repair planned for this peer.
            repairs.advanced = false;
            if finished.kind() != RepairKind::Count {
                ledger_end = Some((collection, finished.kind(), repairs.take_end_data()));
            } else {
                repairs.take_end_data();
            }
            if self.snapshots.get(&peer).is_some_and(|p| p.scope() == Some(collection)) {
                self.snapshots.remove(&peer);
                self.forgotten_pulls.push((peer, Some(collection)));
            }
        }
        if let Some((collection, kind, data)) = ledger_end {
            // A definition page that did not carry the collection (it is gone on the sender,
            // or the sender predates the scope) built nothing and says nothing of the
            // finding: a transient end (repair design R1), not a judged one.
            let transient = transient.or_else(|| {
                (kind == RepairKind::Definition && data.definitions.gone > 0)
                    .then_some(Transient::Gone)
            });
            let (end, outcome) = match transient {
                Some(why) => (End::Transient(why), DigestRepairOutcome::Transient),
                None => {
                    let progress = match kind {
                        RepairKind::Definition => data.tally.built > 0,
                        _ => data.tally.made_progress(),
                    };
                    (End::Finished { progress }, DigestRepairOutcome::Applied)
                }
            };
            self.repair_ended_as(peer, collection, kind, end, outcome, data);
        }
    }

    /// Forget repairs done against `peer` for collections the check no
    /// longer reports against it, so a finding that comes back is repaired
    /// again rather than waiting out the cooldown.
    pub fn retain_repaired(&mut self, peer: NodeId, still_reported: &BTreeSet<CollectionId>) {
        if let Some(repairs) = self.repairs.get_mut(&peer) {
            repairs.done.retain(|(collection, kind), _| {
                *kind != RepairKind::Count || still_reported.contains(collection)
            });
        }
    }

    /// The digest's counterpart of [`Self::retain_repaired`]: forget digest repairs
    /// done against `peer` for collections the digest no longer reports against it.
    /// Touches only digest entries; the count half's set never holds a digest
    /// finding, and this never holds a count one.
    pub fn retain_digest(&mut self, peer: NodeId, still_reported: &BTreeSet<CollectionId>) {
        if let Some(repairs) = self.repairs.get_mut(&peer) {
            repairs.done.retain(|(collection, kind), _| {
                *kind != RepairKind::Digest || still_reported.contains(collection)
            });
        }
        self.refusals_counted.retain(|(p, c, kind, _)| {
            *p != peer || *kind != LedgerKind::Digest || still_reported.contains(c)
        });
    }

    /// Whether the repair under way against `peer` leaves the round its ordinary pull ([`pull_then_repair`]): a replay,
    /// and the snapshot of a collection. Not the snapshot of one a pull stopped at because this member has no record of
    /// it: the pull stops there again until that is here. The first ask for a collection the peer lists and this member
    /// does not is a round of its own, as its answer may be a line and is read against the vector this member asked
    /// with; the pages after it go beside the pull.
    fn goes_beside_the_pull(&self, peer: NodeId) -> bool {
        self.repairs.get(&peer).is_some_and(|repairs| match repairs.active {
            Some((_, Repair::Replay { .. })) => true,
            Some((collection, Repair::Snapshot)) => match repairs.active_snapshot_origin {
                SnapshotOrigin::Other => true,
                SnapshotOrigin::Existence => self.snapshot_resumes(
                    peer,
                    Some(collection),
                    kimmy_storage::SnapshotPolicy::All,
                ),
                SnapshotOrigin::UnknownFetch => false,
            },
            _ => false,
        })
    }

    /// Say whether the window of the repair under way against `peer` is owed a round to itself.
    fn owe_a_window(&mut self, peer: NodeId, owed: bool) {
        if let Some(repairs) = self.repairs.get_mut(&peer) {
            repairs.window_owed = owed;
        }
    }

    /// Whether the window of the repair under way against `peer` has this round to itself, asked once for each round. Not
    /// where a whole-database pull is part-way, which brings the collection, nor where a pull that was set aside is owed its
    /// second ask, which begins one (ADR-224), and not on a connection that was quiet too long before it.
    fn window_has_the_round(&mut self, peer: NodeId, clock: &RoundClock) -> bool {
        let owed = self.repairs.get_mut(&peer).is_some_and(|r| std::mem::take(&mut r.window_owed));
        let pull_first = self.whole_pull_held(peer) || self.second_ask_owed(peer);
        owed && !pull_first && !clock.quiet_too_long()
    }

    /// How long `peer` took over the last window of the repair under way, as an estimate of the next.
    fn window_took(&self, peer: NodeId) -> Duration {
        self.repairs.get(&peer).map_or(Duration::ZERO, |repairs| repairs.window_took)
    }

    /// Whether a whole-database pull from `peer` is part-way.
    fn whole_pull_held(&self, peer: NodeId) -> bool {
        self.snapshots.get(&peer).is_some_and(|p| p.scope().is_none() && !p.is_complete())
    }

    /// Where the replay under way against `peer` ends: `held`, the highest position its first window could reach, for
    /// all its windows.
    fn replay_until(&mut self, peer: NodeId, held: Hlc) -> Hlc {
        match self.repairs.get_mut(&peer) {
            Some(repairs) => *repairs.active_until.get_or_insert(held),
            None => held,
        }
    }

    /// The collection this tick's probe is to name, out of the rotation's turn: every second tick, one whose replay is
    /// under way against a peer. The members compare a collection that is written to only where the probe names it, and
    /// the comparison may end the replay.
    pub(crate) fn probe_of_a_replay(&mut self) -> Option<CollectionId> {
        let replayed: BTreeSet<CollectionId> = self
            .repairs
            .values()
            .filter_map(|repairs| match repairs.active {
                Some((collection, Repair::Replay { .. })) => Some(collection),
                _ => None,
            })
            .collect();
        if replayed.is_empty() {
            return None;
        }
        self.replay_probes = self.replay_probes.wrapping_add(1);
        let (turn, among) = (self.replay_probes, replayed.len());
        if turn % 2 == 0 {
            return None;
        }
        replayed.into_iter().nth(turn / 2 % among)
    }

    /// Whether a repair is planned or under way against `peer`.
    pub fn repairing(&self, peer: NodeId) -> bool {
        self.repairs
            .get(&peer)
            .is_some_and(|repairs| repairs.active.is_some() || !repairs.queued.is_empty())
    }

    /// Where this checked contact with `peer` stands for the count half, on
    /// both sides (ADR-168): the peer's position behind this node
    /// ([`Self::observe`]) and this node's position behind the peer when its
    /// count was read ([`Self::observe_self`]), folded by [`combine`].
    ///
    /// `processed` is the vector the peer's side is judged on (what the peer
    /// says it has processed); `mine` is this node's witnessed vector just
    /// before the check; `servable` is what the peer said it can serve when
    /// the contact opened; `probe` carries the vector this node's count was
    /// read at.
    pub fn position(
        &mut self,
        peer: NodeId,
        processed: &VersionVector,
        mine: &VersionVector,
        servable: &VersionVector,
        probe: Option<&DivergenceProbe>,
    ) -> PeerPosition {
        let theirs = self.observe(peer, processed, mine);
        let ours = self.observe_self(peer, servable, probe.and_then(|p| p.mine_at.as_ref()));
        combine(theirs, ours)
    }

    /// Fold in where this node stood when its probe count was read, against
    /// what the peer could serve when this contact opened, and say whether
    /// this node was behind the peer and still moving (ADR-168).
    ///
    /// **The mirror of [`Self::observe`], on the other pair of vectors.** The
    /// peer's side asks whether the peer has *processed* everything this node
    /// has, so it is judged witnessed against witnessed (ADR-146). This side
    /// asks whether this node's count had seen everything the peer's count
    /// can have — whether this node had processed everything the peer can
    /// *serve* — which is the pull's own question, `mine.behind(&theirs)`:
    /// this node's witnessed vector against the peer's servable one. Judged
    /// on the peer's *witnessed* vector instead, an entry the peer processed
    /// without appending — which it can never send, so this node processes it
    /// only by pulling from its origin — would read as a position this node
    /// trails on until then, and
    /// an idle cluster would defer the count against that peer for
    /// [`FROZEN_CONTACTS`] contacts after every such entry: the trickle
    /// ADR-146 removed, reintroduced in reverse.
    ///
    /// The peer's local writes enter the map: they are exactly what this node
    /// trails a writing peer on. So can this node's own origin, when a local
    /// write made after `mine_at` was read has already reached the peer; that
    /// defers, which is right, since the count predates that write too.
    ///
    /// A still position is judged as the peer's is — unchanged on
    /// [`FROZEN_CONTACTS`] consecutive checked contacts compares — and the sync
    /// loop does not reach it: a checked contact leaves this node covering the
    /// peer's servable vector, and the next tick re-reads `mine_at`, so the run
    /// restarts. A member whose inbound replication has stopped is caught by
    /// its peers' side (ADR-145). The rule is kept so a self side reading the
    /// same position on consecutive contacts compares rather than defers
    /// indefinitely; it compares only where the gate before ADR-168 did. `None` —
    /// no vector read with the count — forgets any memo and answers
    /// [`PeerPosition::CaughtUp`], which leaves the decision to the peer's
    /// side alone, as before ADR-168.
    pub fn observe_self(
        &mut self,
        peer: NodeId,
        servable: &VersionVector,
        mine_at: Option<&VersionVector>,
    ) -> PeerPosition {
        let Some(mine_at) = mine_at else {
            self.by_self.remove(&peer);
            return PeerPosition::CaughtUp;
        };
        let trailing: BTreeMap<kimmy_core::Origin, Hlc> = servable
            .iter()
            .filter(|(origin, theirs_at)| mine_at.get(*origin) < *theirs_at)
            .map(|(origin, _)| (origin, mine_at.get(origin)))
            .collect();
        if trailing.is_empty() {
            self.by_self.remove(&peer);
            return PeerPosition::CaughtUp;
        }

        let (now, after) = (self.hold_now(), self.frozen_after.unwrap_or(FROZEN_AFTER));
        let stall = self.by_self.entry(peer).or_insert_with(|| Stall::at(now));
        let still = !stall.trailing.is_empty()
            && stall.trailing.iter().all(|(origin, at)| mine_at.get(*origin) == *at);
        // Defensive: the sync loop does not reach `Frozen` here. `peers` re-reads
        // `mine_at` every tick, and a checked contact leaves this node covering
        // the peer's servable vector, so on the next checked contact every
        // trailing origin has moved and the run starts again. A member whose
        // inbound replication has stopped makes no checked contacts at all; its
        // PEERS' side catches it (ADR-145). Kept so a self side read at the same
        // position contact after contact compares rather than defers for ever.
        stall.fold(trailing, still, now, after)
    }

    /// Fold in the vector this checked contact with `peer` opened with, and
    /// say where the peer stands. `theirs` is the peer's witnessed vector as
    /// fetched at the top of the round; `mine` is this node's witnessed
    /// vector as of just before the check.
    ///
    /// Called once per contact the check runs on, and not on a contact
    /// ADR-133's cap-truncation skip applies to: "consecutive" is
    /// consecutive *checked* contacts, and a truncated pull in between says
    /// nothing about whether the peer moved.
    pub fn observe(
        &mut self,
        peer: NodeId,
        theirs: &VersionVector,
        mine: &VersionVector,
    ) -> PeerPosition {
        let trailing: BTreeMap<kimmy_core::Origin, Hlc> = mine
            .iter()
            .filter(|(origin, mine_at)| theirs.get(*origin) < *mine_at)
            .map(|(origin, _)| (origin, theirs.get(origin)))
            .collect();
        if trailing.is_empty() {
            self.by_peer.remove(&peer);
            return PeerPosition::CaughtUp;
        }

        let (now, after) = (self.hold_now(), self.frozen_after.unwrap_or(FROZEN_AFTER));
        let stall = self.by_peer.entry(peer).or_insert_with(|| Stall::at(now));
        let still = !stall.trailing.is_empty()
            && stall.trailing.iter().all(|(origin, at)| theirs.get(*origin) == *at);
        stall.fold(trailing, still, now, after)
    }
}

/// Whether a pull moved this node's position (ADR-157's ceiling, and the
/// carry-forward gate this pull's contact end decides on): applied entries,
/// a resumed span, an accepted partial window, or coverage raised for an
/// origin other than this node's own.
///
/// Out of the loop for the same reason [`is_unreachable_from_a_correct_sender`]
/// is: a decision worth a truth table and a test of its own, not four
/// conditions inlined at the one call site. `coverage_raised` must already
/// exclude this node's own origin by the time it reaches here — that
/// exclusion is `kimmy_storage`'s: it compares the batch's own witnessed
/// vector against the `held` this pull's own `AskEntries` sent, not
/// against a fresh read of the current one, so nothing here can be
/// perturbed by activity outside this pull.
fn advanced(coverage_raised: bool, applied: usize, partial: bool, spans_resumed: bool) -> bool {
    applied > 0 || spans_resumed || partial || coverage_raised
}

/// Whether a peer's `Entries` answer combines a claim no correct sender can
/// produce: an empty batch while also reporting its tail was not reached.
///
/// `read_oplog_from_where` only stops short of the batch limit by reaching
/// the true end of the peer's oplog, and it never returns having kept zero
/// entries without doing so — so `!exhausted` implies at least one entry,
/// over every arrangement of withheld entries and every limit (U1's proof).
/// Pulled out as its own function because the one-line condition it replaces
/// is exactly what an incautious edit is likely to simplify: `!exhausted`
/// alone reads as "the same thing, shorter" and is not — it would refuse
/// every ordinary capped pull on a busy cluster, which is the overwhelming
/// common case this function must leave alone. See the truth table in this
/// function's own tests for the one cell that is actually the error.
fn is_unreachable_from_a_correct_sender(
    entries_len: usize,
    exhausted: bool,
    partial_end: Option<kimmy_core::Stamp>,
) -> bool {
    // A partial window this node asked for may be empty and not exhausted:
    // the sender's budget ended it among entries this node holds (ADR-194).
    entries_len == 0 && !exhausted && partial_end.is_none()
}

/// Whether a partial window's end is one a correct sender could have
/// reported (ADR-194): at or past its last entry, at the stamp its scan says
/// it reached, and past the floor, the successor of where this request
/// asked the scan to start. `Err` with what it breaks.
fn partial_window_holds(
    p: kimmy_core::Stamp,
    entries: &[OplogEntry],
    scanned_to: Hlc,
    start_sent: Hlc,
) -> Result<(), String> {
    if let Some(last) = entries.last()
        && p < last.stamp
    {
        return Err(format!("it ends at {p:?}, before its last entry at {:?}", last.stamp));
    }
    if p.hlc != scanned_to {
        return Err(format!("it ends at {p:?}, but says its scan reached {scanned_to:?}"));
    }
    if p.hlc <= start_sent.successor() {
        return Err(format!(
            "it ends at {p:?}, not past the floor after {start_sent:?} where the scan began"
        ));
    }
    Ok(())
}

/// Ask the peer what it holds, and compare against what this node holds
/// (ADR-133). One message each way, on the connection already open for this
/// round.
async fn ask_divergence<S>(
    engine: &Engine,
    stream: &mut S,
    probe: Option<DivergenceProbe>,
    digest: Option<DigestContext<'_>>,
    register_ask: Option<crate::protocol::RegisterAsk>,
) -> Result<
    (
        kimmy_storage::DivergenceFindings,
        Option<kimmy_storage::DigestRound>,
        Option<kimmy_storage::DefinitionRound>,
        // The digest ask sent, for the round report's record; `None` where none was sent.
        Option<kimmy_storage::DigestAsk>,
        // Complete register divergence reply after merging all continuation pages.
        Option<(
            kimmy_storage::register_detector::RegisterDetectorReply,
            Option<kimmy_storage::register_detector::RegisterStateReply>,
        )>,
    ),
    ProtocolError,
>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // Read fresh per peer contacted this tick, unlike `probe`'s count: this
    // is a metadata scan, not a document read, so paying it once per peer
    // rather than caching it across the tick's peer loop is not the cost
    // this module bounds (see the module docs on `Engine::all_collection_ids`).
    let mine_collections =
        engine.all_collection_ids().map_err(|e| from_storage(e, ProtocolError::Malformed))?;
    // Read on the same rhythm and for the same reason: one row per dropped
    // collection, no document. Without it a collection this node destroyed
    // on purpose reads as one it is merely missing, and the repair the
    // finding plans pulls it back from whichever peer has not applied the
    // drop yet.
    let mine_dropped =
        engine.collection_tombstones().map_err(|e| from_storage(e, ProtocolError::Malformed))?;

    // The cut digest's `T1` (B3 design 2.4), before the request goes out and
    // with nothing held across the exchange. Planned in full only for a peer
    // that has answered a digest before; to any other the cut alone is sent,
    // so a peer that predates the digest is not made to wait on a scan it will
    // ignore.
    let budget = kimmy_storage::ScanBudget::default();
    // A fault of the digest's own (a record the scan cannot decode, a row that
    // cannot be read) costs the digest and never the contact: the existence and
    // count findings of this round, and the pull already applied, must not be
    // lost to it. Only a stop is fatal.
    let mut failed = false;
    let plan = match &digest {
        Some(ctx) if ctx.capable => {
            let planned = degrade_digest(
                "plan",
                kimmy_storage::blocking(|| {
                    engine.digest_plan(ctx.theirs_witnessed, ctx.busy, &ctx.raise, budget)
                }),
            )?;
            failed = planned.is_none();
            planned
        }
        _ => None,
    };
    let ask = match (&plan, &digest) {
        _ if failed => None,
        (Some(plan), _) => Some(plan.ask.clone()),
        (None, Some(ctx)) => match degrade_digest("plan", engine.witnessed_figure())? {
            Some(mine) => {
                let cut = mine.meet(ctx.theirs_witnessed);
                Some(kimmy_storage::DigestAsk {
                    plain: cut.clone(),
                    cut,
                    uncovered: Vec::new(),
                    busy: ctx.busy,
                })
            }
            None => {
                failed = true;
                None
            }
        },
        (None, None) => None,
    };

    // What this contact asks, kept for the round report's record; a clone, so nothing sent changes.
    let asked = ask.clone();

    // The definition digest (B3 half 2), asked of every peer on every checked
    // contact: it costs a few bytes and no scan, so there is no capability to
    // learn. A peer that predates it ignores the field and is counted
    // `unanswered`, which is the whole signal. At **the same cut** as the cut
    // digest's request: the digest's plan when there is one, else the cut the
    // cut-only request carries, else one read now; built once, so the two halves
    // are judged at one cut.
    let mut definitions_failed = false;
    let definition_ask = match &digest {
        Some(ctx) => {
            let cut = match &ask {
                Some(ask) => Some(ask.cut.clone()),
                None => degrade_digest("plan", engine.witnessed_figure())?
                    .map(|mine| mine.meet(ctx.theirs_witnessed)),
            };
            definitions_failed = cut.is_none();
            cut.map(|cut| kimmy_storage::DefinitionAsk::new(cut, ctx.detail.iter().copied()))
        }
        None => None,
    };

    write_frame(
        stream,
        &Message::AskDivergence {
            probe: probe.as_ref().map(|p| p.id),
            digest: ask.clone(),
            definitions: definition_ask.clone(),
            register: register_ask.clone(),
        },
    )
    .await?;
    let (
        peer_collections,
        probe_count,
        peer_incarnations,
        digests,
        digest_busy,
        definitions,
        first_register,
    ) = match read_divergence_reply(stream).await? {
        Message::Divergence {
            collections,
            probe_count,
            incarnations,
            digests,
            digest_busy,
            definitions,
            register,
        } => (collections, probe_count, incarnations, digests, digest_busy, definitions, register),
        Message::Fault(reason) => return Err(ProtocolError::Fault(reason)),
        other => {
            return Err(ProtocolError::Malformed(format!("expected Divergence, got {other:?}")));
        }
    };

    // Merge multi-page register divergence replies (`uncollected_after` / `drops_after`).
    let register_reply = match (register_ask, first_register) {
        (Some(base_ask), Some(first)) => {
            use crate::protocol::RegisterDropsReply;
            use crate::register_repair::{MAX_REGISTER_REPLY_PAGES, merge_fact_page};
            use kimmy_storage::register_detector::{DropCompareReply, RegisterDetectorReply};

            let mut uncollected_all = std::collections::BTreeMap::new();
            let mut uncollected_next = first.uncollected.next.clone();
            merge_fact_page(&mut uncollected_all, first.uncollected);

            let mut drops_not_compared: Option<Hlc> = None;
            let mut drops_all = std::collections::BTreeMap::new();
            let mut drops_next = match first.drops {
                RegisterDropsReply::Compared(page) => {
                    let next = page.next.clone();
                    merge_fact_page(&mut drops_all, page);
                    next
                }
                RegisterDropsReply::NotCompared { peer_horizon } => {
                    drops_not_compared = Some(peer_horizon);
                    None
                }
            };
            let fact_answers: Vec<kimmy_storage::register_detector::RegisterFactAnswer> =
                first.fact_answers.into_iter().map(|(_, ans)| ans).collect();
            let state_reply = first.state_reply;

            let mut page_count = 1usize;
            while (uncollected_next.is_some() || drops_next.is_some())
                && page_count < MAX_REGISTER_REPLY_PAGES
            {
                let mut next_ask = base_ask.clone();
                next_ask.asked_facts.clear();
                next_ask.state_by_db = None;
                next_ask.uncollected_after = uncollected_next.clone();
                next_ask.drops_after = drops_next.clone();
                let want_uncollected = uncollected_next.is_some();
                let want_drops = drops_next.is_some();
                write_frame(
                    stream,
                    &Message::AskDivergence {
                        probe: None,
                        digest: None,
                        definitions: None,
                        register: Some(next_ask),
                    },
                )
                .await?;
                let next_reg = match read_divergence_reply(stream).await? {
                    Message::Divergence { register, .. } => register,
                    Message::Fault(reason) => return Err(ProtocolError::Fault(reason)),
                    other => {
                        return Err(ProtocolError::Malformed(format!(
                            "expected Divergence continuation, got {other:?}"
                        )));
                    }
                };
                let Some(next_reg) = next_reg else {
                    break;
                };
                if want_uncollected {
                    uncollected_next = next_reg.uncollected.next.clone();
                    merge_fact_page(&mut uncollected_all, next_reg.uncollected);
                }
                if want_drops {
                    match next_reg.drops {
                        RegisterDropsReply::Compared(page) => {
                            drops_next = page.next.clone();
                            merge_fact_page(&mut drops_all, page);
                        }
                        RegisterDropsReply::NotCompared { peer_horizon } => {
                            drops_not_compared = Some(peer_horizon);
                            drops_next = None;
                        }
                    }
                }
                page_count += 1;
            }

            let drops = match drops_not_compared {
                Some(peer_horizon) => DropCompareReply::NotCompared { peer_horizon },
                None => DropCompareReply::Compared { differing: drops_all },
            };
            Some((
                RegisterDetectorReply {
                    uncollected_differing: uncollected_all,
                    drops,
                    fact_answers,
                },
                state_reply,
            ))
        }
        _ => None,
    };

    // `T2`: every predicate again and the comparison, against the fresh state.
    use kimmy_storage::{DigestAnswered, DigestRound};
    let held = plan.as_ref().map_or(1, |p| p.collections().max(1));
    let round = match digest {
        None => None,
        Some(_) if failed => {
            let mut round = DigestRound::new(DigestAnswered::Failed);
            round.held = 1;
            Some(round)
        }
        Some(_) => Some(match (digests, digest_busy) {
            (Some(reply), _) => match plan {
                Some(plan) => {
                    match degrade_digest(
                        "comparison",
                        kimmy_storage::blocking(|| engine.digest_compare(&plan, &reply, budget)),
                    )? {
                        Some(verdicts) => {
                            // (D1-a) This side's two sets, against the same plain cut the peer judged by; a fault reading them
                            // costs this probe's evidence and nothing else.
                            let mine = degrade_digest(
                                "marks",
                                kimmy_storage::blocking(|| engine.digest_marks(&plan.plain)),
                            )?;
                            DigestRound {
                                answered: DigestAnswered::Answered,
                                verdicts,
                                plan_deferred: plan.deferred().collect(),
                                held,
                                malformed: reply.malformed as usize,
                                cut: plan.plain.clone(),
                                marks: mine.map(|(mine_above, mine_version_above)| {
                                    kimmy_storage::DigestMarks {
                                        plain: plan.plain.clone(),
                                        peer_above: reply.above.clone(),
                                        peer_version_above: reply.version_above.clone(),
                                        mine_above,
                                        mine_version_above,
                                    }
                                }),
                            }
                        }
                        None => {
                            let mut round = DigestRound::new(DigestAnswered::Failed);
                            round.held = held;
                            round
                        }
                    }
                }
                // Asked with the cut alone: nothing to compare yet, and the
                // peer is known to answer from now on.
                None => DigestRound::new(DigestAnswered::Probed),
            },
            (None, true) => {
                let mut round = DigestRound::new(DigestAnswered::Busy);
                round.held = held;
                round
            }
            (None, false) => DigestRound::new(DigestAnswered::Unanswered),
        }),
    };

    // The definition digest's `T2`, its own comparison with its own degrade: a
    // fault of the digest's must not remove it, nor the reverse.
    use kimmy_storage::{DefinitionAnswered, DefinitionRound};
    let held_collections = mine_collections.len().max(1);
    let definition_round = match (&definition_ask, definitions_failed) {
        (None, true) => {
            let mut round = DefinitionRound::new(DefinitionAnswered::Failed);
            round.held = held_collections;
            Some(round)
        }
        (None, false) => None,
        (Some(ask), _) => Some(match definitions {
            Some(reply) => match degrade_digest(
                "definition comparison",
                kimmy_storage::blocking(|| engine.definition_compare(ask, &reply)),
            )? {
                Some(verdicts) => DefinitionRound {
                    answered: DefinitionAnswered::Answered,
                    verdicts,
                    held: held_collections,
                    malformed: reply.malformed as usize,
                },
                None => {
                    let mut round = DefinitionRound::new(DefinitionAnswered::Failed);
                    round.held = held_collections;
                    round
                }
            },
            None => DefinitionRound::new(DefinitionAnswered::Unanswered),
        }),
    };

    let mine = kimmy_storage::DivergenceLocalState {
        collections: mine_collections,
        probe: probe.map(|p| (p.id, p.mine_count)),
        dropped: mine_dropped,
    };
    let peer = kimmy_storage::DivergencePeerAnswer {
        collections: peer_collections.into_iter().collect(),
        probe_count,
        incarnations: peer_incarnations.into_iter().collect(),
    };
    Ok((
        kimmy_storage::compare_divergence(&mine, &peer),
        round,
        definition_round,
        asked,
        register_reply,
    ))
}

/// A storage error of the digest's own: a stop is fatal to the contact, as
/// anything is that must end it; anything else is logged (at most once a
/// minute, since a persistent fault recurs every contact) and costs only the
/// digest, which the caller counts as `deferred{reason="error"}`.
fn degrade_digest<T>(
    what: &str,
    result: std::result::Result<T, kimmy_storage::StorageError>,
) -> Result<Option<T>, ProtocolError> {
    static LAST_WARNED_SECS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    match result {
        Ok(value) => Ok(Some(value)),
        Err(e @ kimmy_storage::StorageError::Stopping(_)) => {
            Err(from_storage(e, ProtocolError::Malformed))
        }
        Err(e) => {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_secs());
            let last = LAST_WARNED_SECS.load(std::sync::atomic::Ordering::Relaxed);
            if now.saturating_sub(last) >= 60
                && LAST_WARNED_SECS
                    .compare_exchange(
                        last,
                        now,
                        std::sync::atomic::Ordering::Relaxed,
                        std::sync::atomic::Ordering::Relaxed,
                    )
                    .is_ok()
            {
                warn!(error = %e, step = what, "a divergence digest failed on this side; the contact goes on without it");
            }
            Ok(None)
        }
    }
}

/// What the digest probe of one contact needs beyond the count probe's (B3).
struct DigestContext<'a> {
    /// The peer's witnessed vector, which the cut is taken against.
    theirs_witnessed: &'a VersionVector,
    /// The busy collection this contact's rotation names.
    busy: Option<CollectionId>,
    /// Whether the peer has answered a digest before.
    capable: bool,
    /// The collections whose per-index detail the definition probe asks for:
    /// those whose definition digest differed at the last contact with this peer.
    detail: Vec<CollectionId>,
    /// (D1-b) The origins this side holds STALLED against the peer: raised in the cut of this contact's ask.
    raise: std::collections::BTreeSet<kimmy_core::Origin>,
}

/// What one round's snapshot pull came to (ADR-152).
struct SnapshotPulled {
    /// What applying the pages changed, so a caller sees a snapshot the
    /// same way it sees an incremental round.
    outcome: SyncOutcome,
    /// Whether the final page landed. `false` is a pull left to resume: its
    /// pages stay applied, its cursor is with the [`PeerStalls`], and the
    /// next round with the peer goes on from it.
    complete: bool,
    /// A `Converge` page said the sender no longer holds the collection
    /// (`SnapshotPage::dropped`): nothing was applied, the repair is over.
    sender_dropped: bool,
    /// The first page of a `Converge` or `Definitions` pull carries the successor of the
    /// life standing here (ADR-235): nothing was applied, the repair is over, and the count
    /// kind's snapshot buries.
    history: bool,
    /// On a scoped pull, the sender's register answer (`Identity` or `Physical`), if any.
    register_answer: Option<kimmy_storage::ScopedRegisterAnswer>,
}

/// Whether a page answering a snapshot scoped to `id` carries anything of
/// another collection — what a sender that predates the scope serves.
fn served_beyond_scope(page: &SnapshotPage, id: CollectionId) -> bool {
    page.documents.iter().any(|d| d.collection != id)
        || page.collections.iter().any(|c| CollectionId::derive(&c.db, &c.name) != id)
}

/// Pull a snapshot, page by page, until the peer says it is complete or the
/// round's budget is spent (ADR-152).
///
/// `scope` is the one collection to pull, for a repair (ADR-148), or `None`
/// for the whole database a member below the peer's retention horizon
/// needs. Where the pull stands is kept in `stalls`, against `node`, and is
/// moved after every page *before* the next is asked for: a page applied is
/// one transaction, so a round the timeout cancels at the next frame leaves
/// every page it applied recorded, and the next round asks for the page
/// after them rather than page one. `deadline` is checked between pages,
/// never inside one — a page in flight when it passes is finished and
/// recorded. Every page applied is the repair advancing
/// ([`PeerStalls::snapshot_advanced`]), so a slow-but-moving snapshot is
/// never abandoned as stalled; [`REPAIR_ATTEMPTS`] counts rounds that
/// applied nothing.
#[allow(clippy::too_many_arguments)]
async fn pull_snapshot<S>(
    engine: &Engine,
    stream: &mut S,
    peer: SocketAddr,
    node: NodeId,
    scope: Option<CollectionId>,
    policy: kimmy_storage::SnapshotPolicy,
    stalls: &mut PeerStalls,
    deadline: Instant,
    clock: &RoundClock,
) -> Result<SnapshotPulled, ProtocolError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut outcome = SyncOutcome::default();
    let round_started = std::time::Instant::now();
    let mut pages = 0usize;
    // Documents the pages carried that were history here (`is_history`), or
    // whose collection this node holds a tombstone for. Kept for the log
    // rather than folded into the round's outcome: it says a repair that
    // wrote nothing did so because everything on it was already buried, not
    // because it stalled, and reading it as the round's `superseded` would
    // count on this route what only part of the entries path counts on that
    // one.
    let mut superseded = 0usize;
    let resumed = stalls.snapshot_resumes(node, scope, policy);
    let mut whole_from_older_peer = false;

    loop {
        let after = stalls.snapshot_progress(node, scope, policy).after().cloned();
        if clock.quiet_too_long() {
            // Before every page, the first included: a long apply ahead of it (a
            // replay's, or the previous page's) and the serving side may have ended the
            // connection. The snapshot resumes from the page recorded, next round.
            debug!(%peer, "the snapshot is left to the next round: this connection has been quiet too long");
            return Ok(SnapshotPulled {
                outcome,
                complete: false,
                sender_dropped: false,
                history: false,
                register_answer: None,
            });
        }
        #[cfg(test)]
        if scope.is_none()
            && crate::loop_seam::pages_per_round(engine.node_id()).is_some_and(|most| pages >= most)
        {
            return Ok(SnapshotPulled {
                outcome,
                complete: false,
                sender_dropped: false,
                history: false,
                register_answer: None,
            });
        }
        let asking_first_page = scope.is_none() && after.is_none();
        write_frame(stream, &Message::AskSnapshot { after, collection: scope }).await?;
        if scope.is_none() {
            stalls.round.asked = true;
            if asking_first_page {
                stalls.note_whole_first_page_asked(node);
            }
        }
        let page = match read_frame(stream).await? {
            Message::Snapshot(page) => {
                clock.heard_now();
                page
            }
            Message::Fault(reason) => return Err(ProtocolError::Fault(reason)),
            other => {
                return Err(ProtocolError::Malformed(format!("expected Snapshot, got {other:?}")));
            }
        };

        // A sender before the field ignores the scope and serves its whole
        // database. Applied as it comes: that is the snapshot a repair
        // pulled before ADR-152, correct and only dearer, and it grants no
        // coverage under a scope either. Said once a round, because the log
        // is where an operator learns the roll is not finished.
        if let Some(id) = scope
            && !whole_from_older_peer
            && served_beyond_scope(&page, id)
        {
            whole_from_older_peer = true;
            info!(
                %peer,
                collection = %id,
                "the peer answered a snapshot of one collection with its whole database (a \
                 version before the field); applying it as it comes"
            );
        }

        if policy == kimmy_storage::SnapshotPolicy::Converge
            && page.tombstone_horizon.is_none()
            && stalls.first_without_horizon(node)
        {
            info!(
                %peer,
                node = %node,
                "this peer sent no tombstone horizon: young rows are not admitted from it"
            );
        }
        // A page of a whole-database pull is applied by a member that is marked and not
        // serving through the stall latch: the first of two steps, the second once it is
        // known what became of the page, with no await between them. If the marker cannot
        // be written, refuse the page and fail the join before applying anything.
        let catch_up = stalls.catch_up.clone().filter(|_| scope.is_none());
        let arriving = match catch_up.as_ref() {
            Some(catch_up) => {
                let (mut arriving, marked) = catch_up.page_arrives(std::time::Instant::now());
                if let Err(e) = marked {
                    arriving.end(PageEnd::FailedHere);
                    drop(arriving);
                    warn!(
                        error = %e,
                        "could not write the catching-up marker for a snapshot page; failing the join"
                    );
                    return Err(ProtocolError::Local(format!(
                        "could not write the catching-up marker for a snapshot page: {e}"
                    )));
                }
                Some(arriving)
            }
            None => None,
        };
        // Applied, and the progress moved, before anything else is awaited:
        // this is the point a cancelled round resumes from.
        let progress = stalls.snapshot_progress(node, scope, policy);
        let before = progress.pages();
        let asked_at = progress.after().cloned();
        #[cfg(test)]
        test_hooks::run_before_a_page_is_applied();
        let applying = std::time::Instant::now();
        // A definition repair builds an index over the collection's documents, which is
        // long enough to take this async worker off its other tasks (up to the size gate);
        // a document page is bounded by its page.
        let applied = if policy == kimmy_storage::SnapshotPolicy::Definitions {
            kimmy_storage::blocking(|| engine.apply_snapshot_page(node, progress, &page))
        } else {
            engine.apply_snapshot_page(node, progress, &page)
        };
        #[cfg(test)]
        std::thread::sleep(test_hooks::APPLY_TAKES.with(|t| t.get()));
        let apply_elapsed = applying.elapsed();
        clock.applied_for(apply_elapsed);
        let advanced = progress.pages() > before;
        let complete = progress.is_complete();
        let (total_pages, total_documents) = (progress.pages(), progress.documents());
        let total_rows = progress.rows();
        let cursor = progress.after().map(ToString::to_string);
        if scope.is_none() {
            stalls.record_pull_apply_time(node, apply_elapsed);
        }
        if advanced {
            stalls.snapshot_advanced(node);
            pages += 1;
        }
        if scope.is_none() {
            // What became of the page, asked in this order: did it land or move the pull
            // (an error after the commit included); did it fail on this member's own
            // storage; else nothing. Settled ahead of the `?` below.
            let mut end = PageEnd::LandedNothing;
            match &applied {
                _ if advanced => {
                    stalls.hold_cursor_moved(node);
                    end = PageEnd::MovedThePull;
                }
                Ok(applied) if applied.restarts > 0 => {
                    stalls.hold_cursor_moved(node);
                    end = PageEnd::MovedThePull;
                }
                Ok(applied) => {
                    if let Some(stop) = &applied.clock_refused {
                        let wait = catch_up.as_ref().map_or(Duration::ZERO, |c| c.wait());
                        let due_in = Duration::from_millis(stop.due_in_ms);
                        if stalls.hold_waits_for_the_clock(node, asked_at, due_in, wait) {
                            stalls.hold_moved(node);
                            stalls.note_pull_near_clock_wait(node);
                            end = PageEnd::MovedThePull;
                        }
                    } else if applied.purge_pending.is_some() {
                        stalls.hold_moved(node);
                        stalls.note_pull_purge_wait(node);
                        end = PageEnd::MovedThePull;
                    }
                }
                Err(e) if is_local_failure(e) => end = PageEnd::FailedHere,
                Err(_) => {}
            }
            if let Some(mut arriving) = arriving {
                arriving.end(end);
            }
        }
        let applied = applied.map_err(|e| from_storage(e, ProtocolError::Malformed))?;
        // The last page found a stage the sender buried after the first page read it, by an event that page's grant does not cover: it
        // was not applied, and the progress is back at page one, so this loop asks again from the start (ADR-272, decision 9; Q6.6, unit
        // E). The restart is the pull's progress, so a stall run starts again, and it ends: a stage restarts a join once
        // (`Engine::snapshot_restarted`), so the restarts are bounded by the stages the sender buries while the join runs.
        if applied.restarts > 0 {
            stalls.snapshot_advanced(node);
            debug!(%peer, "the snapshot restarts from its first page");
            continue;
        }
        match policy {
            kimmy_storage::SnapshotPolicy::Converge => stalls.converge_page_applied(node, &applied),
            kimmy_storage::SnapshotPolicy::Definitions => {
                stalls.definitions_page_applied(node, &applied);
            }
            kimmy_storage::SnapshotPolicy::All => {}
        }
        // A Converge page from a sender that no longer holds the collection applied
        // nothing and moved nothing: the pull ends here, abandoned.
        if applied.sender_dropped {
            return Ok(SnapshotPulled {
                outcome,
                complete: false,
                sender_dropped: true,
                history: false,
                register_answer: applied.register_answer,
            });
        }
        if applied.history {
            stalls.definitions_page_applied(node, &applied);
            return Ok(SnapshotPulled {
                outcome,
                complete: false,
                sender_dropped: false,
                history: true,
                register_answer: None,
            });
        }
        // A page one of whose collections went while the page restored its
        // definitions (ADR-257) applied nothing past that point and did not move
        // the pull. The snapshot ends here for this round, planned as it was, and
        // asks for the same page on a later one, which judges it from its top:
        // asked again at once, it could meet the same change still being made.
        // Not a purge wait: there may be nothing being purged.
        if let Some(gone) = applied.overtaken {
            info!(
                %peer,
                collection = %gone,
                "a snapshot page's collection went while the page restored it; the snapshot \
                 resumes from that page on a later round"
            );
            return Ok(SnapshotPulled {
                outcome,
                complete: false,
                sender_dropped: false,
                history: false,
                register_answer: None,
            });
        }
        // A page that would create a collection whose earlier life this node
        // is still purging applied nothing and moved nothing (ADR-189). The
        // snapshot ends here for this round, planned as it was, and asks for
        // the same page once the drop purger is done: pulling on would only
        // be refused the same way.
        // A document of a field collection whose clock is past the bound (U1): the page was rolled back
        // whole and the snapshot did not move. A stop, never a skip: it is asked for again next round
        // from the same cursor and applies once the document is due. The peer is not at fault.
        if let Some(stop) = &applied.clock_refused {
            outcome.clock_refused += 1;
            outcome.clock_refused_at = Some(stop.clone());
            stalls.applied.clock_refused += 1;
            stalls.snapshot_waiting(node);
            return Ok(SnapshotPulled {
                outcome,
                complete: false,
                sender_dropped: false,
                history: false,
                register_answer: None,
            });
        }
        if let Some(waiting) = applied.purge_pending {
            outcome.purge_pending += 1;
            stalls.applied.purge_pending += 1;
            stalls.snapshot_waiting(node);
            info!(
                %peer,
                collection = %waiting,
                "a snapshot page waits for this node's drop purger to remove what an earlier \
                 collection of that name held; the snapshot resumes from that page on a later \
                 round"
            );
            return Ok(SnapshotPulled {
                outcome,
                complete: false,
                sender_dropped: false,
                history: false,
                register_answer: None,
            });
        }
        outcome.applied += applied.applied;
        // Counted where a refusal reached through the oplog is, so the
        // metric and the round report do not depend on the route (ADR-123).
        outcome.ddl_refused += applied.ddl_refused;
        stalls.applied.ddl_refused += applied.ddl_refused;
        superseded += applied.superseded;
        // A page restores a vector configuration without its shadow, which
        // is its own collection (ADR-178): a scoped snapshot of a configured
        // collection carries only that collection. Pulled from the same peer
        // as a repair of its own, so it arrives at the origin's `created`
        // with its vectors, rather than minted here at this node's clock.
        for shadow in &applied.shadows_missing {
            if stalls.plan_repair(node, *shadow, Repair::Snapshot) {
                info!(
                    %peer,
                    collection = %shadow,
                    "a snapshot restored a vector configuration whose shadow this node does \
                     not hold; pulling the peer's snapshot of the shadow"
                );
            }
        }
        // A shadow whose collection this node buried after the shadow was
        // created: the peer is behind on that drop, the page restored nothing
        // (ADR-178), and a pull of it planned from another peer would pull
        // the same parentless shadow.
        for shadow in &applied.shadows_orphaned {
            let cancelled = stalls.repairs_cancelled(*shadow);
            info!(
                %peer,
                collection = %shadow,
                cancelled,
                "a snapshot carried a vector shadow whose collection this node has dropped \
                 since; restored nothing"
            );
        }

        if complete {
            stalls.snapshot_done(node);
            info!(
                %peer,
                documents = outcome.applied,
                superseded,
                pages,
                total_pages,
                total_documents,
                resumed,
                "caught up from a snapshot"
            );
            return Ok(SnapshotPulled {
                outcome,
                complete: true,
                sender_dropped: false,
                history: false,
                register_answer: applied.register_answer,
            });
        }
        // A Converge repair is bounded by the collection's size when it was planned: a
        // collection under a faster insert load than the pull walks would otherwise never
        // reach its last page. The repair ends as finished, and the loop guard judges it.
        // In rows its pages carried, so a page cut short by its bytes spends only what it
        // carried (`bound_converge`).
        let bound = stalls.converge_row_bound(node);
        if policy == kimmy_storage::SnapshotPolicy::Converge && bound > 0 && total_rows >= bound {
            info!(
                %peer,
                total_pages,
                total_rows,
                bound,
                documents = outcome.applied,
                "a converge repair has walked the collection's size at its start; it ends here \
                 and the divergence check judges it"
            );
            return Ok(SnapshotPulled {
                outcome,
                complete: true,
                sender_dropped: false,
                history: false,
                register_answer: None,
            });
        }
        // A Converge round is bounded by time as well as by pages (repair design section
        // 2.6): the round after it is an ordinary one.
        if policy == kimmy_storage::SnapshotPolicy::Converge
            && (pages >= converge_round_pages() || round_started.elapsed() >= CONVERGE_ROUND_TIME)
        {
            info!(
                %peer,
                pages,
                documents = outcome.applied,
                cursor = cursor.as_deref().unwrap_or("-"),
                "a converge repair's round is spent; the next round with this peer is an \
                 ordinary one, and the repair resumes on the round after"
            );
            return Ok(SnapshotPulled {
                outcome,
                complete: false,
                sender_dropped: false,
                history: false,
                register_answer: None,
            });
        }
        // The page budget stays wall time, apply included (ADR-152): it is what
        // bounds how long one round with this peer holds the tick's sequential
        // contact loop. Moved on by apply time like the round's deadline, pages
        // this node was slow to apply would each buy the next, and a slow
        // snapshot would run to its end in one round.
        if Instant::now() >= deadline {
            info!(
                %peer,
                pages,
                documents = outcome.applied,
                superseded,
                total_pages,
                total_documents,
                cursor = cursor.as_deref().unwrap_or("-"),
                "snapshot left to resume on the next round with this peer: the round's \
                 budget is spent"
            );
            return Ok(SnapshotPulled {
                outcome,
                complete: false,
                sender_dropped: false,
                history: false,
                register_answer: None,
            });
        }
    }
}

/// Open a handshake: challenge them, check the answer, then answer theirs.
///
/// Returns the peer's node id, as it introduced itself and then proved it
/// holds the cluster secret — the name a sync outcome is reported under — and
/// the epoch it proved with it (ADR-274), which the round's replay is bounded by.
async fn open_handshake_claimed<S>(
    engine: &Engine,
    stream: &mut S,
    secret: &str,
    binding: &[u8],
    members: Option<&Members>,
) -> Result<(kimmy_core::NodeId, kimmy_core::Epoch), ProtocolError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let ours = nonce(engine.node_id());
    write_frame(
        stream,
        &Message::Hello {
            node: engine.node_id(),
            nonce: ours.clone(),
            protocol: Some(crate::protocol::PROTOCOL),
            schema: Some(crate::protocol::SCHEMA),
            epoch: Some(engine.epoch()),
            probe: false,
        },
    )
    .await?;

    let (their_node, their_nonce, proof, their_epoch) = match read_frame(stream).await? {
        Message::Welcome { node, nonce, proof, protocol, epoch, guard, schema } => {
            if protocol != Some(crate::protocol::PROTOCOL) {
                let reason = crate::protocol::release_fault(protocol);
                warn!(peer = ?node, "refusing a peer: {reason}");
                let _ = write_frame(stream, &Message::Fault(reason.clone())).await;
                return Err(ProtocolError::Release(reason));
            }
            if let Some(reason) = crate::protocol::schema_fault(schema) {
                warn!(peer = ?node, "refusing a peer: {reason}");
                let _ = write_frame(stream, &Message::Fault(reason.clone())).await;
                return Err(ProtocolError::Release(reason));
            }
            // Read before the absence of an epoch is: an undecided member's `Welcome` carries
            // none, which is not a build from before containment. Nothing it says of itself is
            // believed: no epoch is recorded, no tell is acted on and no peer is met (ADR-274).
            if guard.is_some_and(|answer| answer.standing == Standing::Undecided) {
                if !proof_is_valid(secret, &ours, binding, &proof) {
                    return Err(ProtocolError::Unauthenticated);
                }
                // Neither write's failure changes how the contact ends.
                let proof = prove(secret, &nonce, binding);
                let _ = write_frame(stream, &Message::Confirm { proof }).await;
                if let Some(members) = members {
                    let answer = Box::new(members.guard_answer(engine, node));
                    let _ = write_frame(stream, &Message::GuardReport { answer }).await;
                }
                return Err(ProtocolError::Undecided);
            }
            let Some(epoch) = epoch else {
                let reason = crate::protocol::pre_containment_fault();
                warn!(peer = ?node, "refusing a peer: {reason}");
                let _ = write_frame(stream, &Message::Fault(reason.clone())).await;
                return Err(ProtocolError::Release(reason));
            };
            (node, nonce, proof, epoch)
        }
        Message::Fault(reason) => return Err(ProtocolError::Fault(reason)),
        other => {
            return Err(ProtocolError::Malformed(format!("expected Welcome, got {other:?}")));
        }
    };

    // Checked *before* answering their challenge: proving ourselves to an
    // unauthenticated peer would tell it whether its guess at the secret was
    // close, and hands it a valid proof for a nonce it chose.
    if !proof_is_valid(secret, &ours, binding, &proof) {
        return Err(ProtocolError::Unauthenticated);
    }
    // The responder's proof has verified: its claim of its epoch is believed now, bounded
    // (ADR-274).
    believe_claim(engine, their_node, their_epoch)?;

    write_frame(stream, &Message::Confirm { proof: prove(secret, &their_nonce, binding) }).await?;
    // A newer host of this node answered: this host is superseded and halts (a verified Welcome,
    // within the bound).
    if their_node == engine.node_id() && their_epoch > engine.epoch() {
        crate::containment::act_on_tell(engine, their_node, their_epoch);
        return Err(ProtocolError::Superseded);
    }
    // The responder is on an epoch older than the newest this member knows of its node: send the
    // tell after the Confirm, and run no round with it.
    #[cfg(test)]
    if test_hooks::should_fail_dial_newest_epoch(their_node) {
        return Err(ProtocolError::Local("armed dial newest_epoch failure".into()));
    }
    let newest = kimmy_storage::blocking(|| engine.newest_epoch(their_node))
        .map_err(|e| from_storage(e, ProtocolError::Local))?;
    if !crate::containment::runs_round(newest, their_epoch) {
        let _ = write_frame(stream, &Message::Superseded { node: their_node, epoch: newest }).await;
        return Err(ProtocolError::Superseded);
    }
    Ok((their_node, their_epoch))
}

/// [`open_handshake_claimed`], for a test that wants the peer's node alone.
#[cfg(test)]
pub(crate) async fn open_handshake<S>(
    engine: &Engine,
    stream: &mut S,
    secret: &str,
    binding: &[u8],
) -> Result<kimmy_core::NodeId, ProtocolError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    open_handshake_claimed(engine, stream, secret, binding, None).await.map(|(node, _)| node)
}

/// Test-only ways to make a round's own apply slow. `cfg(test)`.
#[cfg(test)]
pub(crate) mod test_hooks {
    type PageHook = Box<dyn Fn()>;

    thread_local! {
        static BEFORE_A_PAGE: std::cell::RefCell<Option<PageHook>> =
            const { std::cell::RefCell::new(None) };
    }

    /// Takes the hook of [`before_a_page_is_applied`] off this thread when dropped.
    pub struct BeforeAPage;

    impl Drop for BeforeAPage {
        fn drop(&mut self) {
            drop(BEFORE_A_PAGE.take());
        }
    }

    /// Run `run` on this thread as each snapshot page is about to be applied: the last thing
    /// before the apply.
    pub fn before_a_page_is_applied(run: impl Fn() + 'static) -> BeforeAPage {
        BEFORE_A_PAGE.set(Some(Box::new(run)));
        BeforeAPage
    }

    pub(super) fn run_before_a_page_is_applied() {
        BEFORE_A_PAGE.with_borrow(|hook| {
            if let Some(hook) = hook {
                hook();
            }
        });
    }

    /// Rounds against this peer fail right after their window is applied and
    /// counted. Keyed by the peer's address, so a test's replication loop,
    /// which runs on the runtime's threads, can set it without touching any
    /// other test's rounds.
    pub static FAIL_AFTER_APPLY: std::sync::Mutex<Option<std::net::SocketAddr>> =
        std::sync::Mutex::new(None);

    pub fn fails_after_apply(peer: std::net::SocketAddr) -> bool {
        *FAIL_AFTER_APPLY.lock().unwrap_or_else(|e| e.into_inner()) == Some(peer)
    }

    /// Pulls APPLIED BY this node end with U1's clock refusal surfacing as an *error* out of the apply, which
    /// the designed paths never do: the hook that exercises what the round loop does with one. Keyed by the
    /// pulling engine's node id (random per engine), never by an address: tests run concurrently on ephemeral
    /// ports the OS reuses, and a hook keyed by a port fires against whichever test gets it next.
    pub static CLOCK_STOP_AFTER_APPLY: std::sync::Mutex<Option<kimmy_core::NodeId>> =
        std::sync::Mutex::new(None);
    /// How many pulls [`CLOCK_STOP_AFTER_APPLY`] has refused since it was last set.
    pub static CLOCK_STOPS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

    pub fn clock_stops_after_apply(node: kimmy_core::NodeId) -> bool {
        let on = *CLOCK_STOP_AFTER_APPLY.lock().unwrap_or_else(|e| e.into_inner()) == Some(node);
        if on {
            CLOCK_STOPS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        on
    }

    pub fn a_clock_stop() -> kimmy_storage::ClockStop {
        let node = kimmy_core::NodeId::from_bytes([9; 16]);
        kimmy_storage::ClockStop {
            origin: kimmy_core::Origin { node, epoch: kimmy_core::Epoch::ZERO },
            stamp: kimmy_core::Stamp::new(
                kimmy_core::Hlc::new(1, 0),
                node,
                kimmy_core::Epoch::ZERO,
            ),
            reason: kimmy_storage::ClockRefusal::Vv,
            due_in_ms: 1,
        }
    }

    static REGISTER_REPLY_PAGE_LIMITS: std::sync::LazyLock<
        std::sync::Mutex<std::collections::HashMap<kimmy_core::NodeId, usize>>,
    > = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));

    pub fn set_register_reply_page_limit(node: kimmy_core::NodeId, limit: Option<usize>) {
        let mut map = REGISTER_REPLY_PAGE_LIMITS.lock().unwrap_or_else(|e| e.into_inner());
        match limit {
            Some(l) => {
                map.insert(node, l.max(1));
            }
            None => {
                map.remove(&node);
            }
        }
    }

    pub(super) fn register_reply_page_limit(node: kimmy_core::NodeId) -> usize {
        REGISTER_REPLY_PAGE_LIMITS
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&node)
            .copied()
            .unwrap_or(crate::protocol::MAX_REGISTER_ASK_FACTS)
    }

    static OMIT_COLLECTION_FROM_WHOLE_PAGE: std::sync::LazyLock<
        std::sync::Mutex<std::collections::HashMap<kimmy_core::NodeId, kimmy_core::CollectionId>>,
    > = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));

    pub fn set_omit_collection_from_whole_page(
        node: kimmy_core::NodeId,
        collection: Option<kimmy_core::CollectionId>,
    ) {
        let mut map = OMIT_COLLECTION_FROM_WHOLE_PAGE.lock().unwrap_or_else(|e| e.into_inner());
        match collection {
            Some(id) => {
                map.insert(node, id);
            }
            None => {
                map.remove(&node);
            }
        }
    }

    pub(super) fn filter_whole_snapshot_page(
        node: kimmy_core::NodeId,
        page: &mut kimmy_storage::SnapshotPage,
    ) {
        let Some(omit) = OMIT_COLLECTION_FROM_WHOLE_PAGE
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&node)
            .copied()
        else {
            return;
        };
        let key_bytes = omit.0.to_be_bytes();
        page.collections.retain(|c| kimmy_core::CollectionId::derive(&c.db, &c.name) != omit);
        page.documents.retain(|d| d.collection != omit);
        page.carried.retain(|row| {
            !(row.table == kimmy_storage::CARRY_REGISTER_STAGES && row.key.as_ref() == key_bytes)
        });
    }

    static FORCE_FACT_ANSWER_UNPARKED: std::sync::LazyLock<
        std::sync::Mutex<
            std::collections::HashMap<
                kimmy_core::NodeId,
                std::collections::BTreeSet<kimmy_storage::register_detector::RegisterFact>,
            >,
        >,
    > = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));

    pub fn set_force_fact_answer_unparked(
        node: kimmy_core::NodeId,
        fact: kimmy_storage::register_detector::RegisterFact,
        on: bool,
    ) {
        let mut map = FORCE_FACT_ANSWER_UNPARKED.lock().unwrap_or_else(|e| e.into_inner());
        if on {
            map.entry(node).or_default().insert(fact);
        } else if let Some(set) = map.get_mut(&node) {
            set.remove(&fact);
        }
    }

    pub(super) fn override_register_fact_answers(
        node: kimmy_core::NodeId,
        reply: &mut crate::protocol::RegisterReply,
    ) {
        let map = FORCE_FACT_ANSWER_UNPARKED.lock().unwrap_or_else(|e| e.into_inner());
        let Some(forced) = map.get(&node) else {
            return;
        };
        for (fact, ans) in &mut reply.fact_answers {
            if forced.contains(fact) {
                *ans = kimmy_storage::register_detector::RegisterFactAnswer::RecordedUnparked;
            }
        }
    }

    /// The push receiver of this node answers its next batches as if the apply had returned U1's
    /// refusal as an *error*: the hook that exercises the fold into a `Pushed` reply, which the
    /// designed route (the batch loop turns the refusal into an outcome first) never reaches.
    pub static PUSH_CLOCK_STOP: std::sync::Mutex<Option<kimmy_core::NodeId>> =
        std::sync::Mutex::new(None);

    pub fn push_clock_stops(node: kimmy_core::NodeId) -> bool {
        *PUSH_CLOCK_STOP.lock().unwrap_or_else(|e| e.into_inner()) == Some(node)
    }

    /// Fail the dial's `newest_epoch` storage read alone for the given peer node (before
    /// the round reaches the peer), leaving every other read in the tick untouched.
    pub static FAIL_DIAL_NEWEST_EPOCH: std::sync::Mutex<Option<kimmy_core::NodeId>> =
        std::sync::Mutex::new(None);

    /// RAII guard clearing [`FAIL_DIAL_NEWEST_EPOCH`] on drop.
    pub struct DialNewestEpochFault;

    impl Drop for DialNewestEpochFault {
        fn drop(&mut self) {
            *FAIL_DIAL_NEWEST_EPOCH.lock().unwrap_or_else(|e| e.into_inner()) = None;
        }
    }

    /// Arm the dial `newest_epoch` read fault for `peer` until the returned guard drops.
    pub fn fail_dial_newest_epoch(peer: kimmy_core::NodeId) -> DialNewestEpochFault {
        *FAIL_DIAL_NEWEST_EPOCH.lock().unwrap_or_else(|e| e.into_inner()) = Some(peer);
        DialNewestEpochFault
    }

    pub(super) fn should_fail_dial_newest_epoch(peer: kimmy_core::NodeId) -> bool {
        *FAIL_DIAL_NEWEST_EPOCH.lock().unwrap_or_else(|e| e.into_inner()) == Some(peer)
    }

    /// [`PUSH_CLOCK_STOP`] set for `node` until dropped.
    pub struct ClockStoppingAPush(());

    impl ClockStoppingAPush {
        pub fn at(node: kimmy_core::NodeId) -> Self {
            *PUSH_CLOCK_STOP.lock().unwrap_or_else(|e| e.into_inner()) = Some(node);
            Self(())
        }
    }

    impl Drop for ClockStoppingAPush {
        fn drop(&mut self) {
            *PUSH_CLOCK_STOP.lock().unwrap_or_else(|e| e.into_inner()) = None;
        }
    }

    /// [`CLOCK_STOP_AFTER_APPLY`] set for `node` until dropped.
    pub struct ClockStoppingAfterApply(());

    impl ClockStoppingAfterApply {
        pub fn against(node: kimmy_core::NodeId) -> Self {
            CLOCK_STOPS.store(0, std::sync::atomic::Ordering::SeqCst);
            *CLOCK_STOP_AFTER_APPLY.lock().unwrap_or_else(|e| e.into_inner()) = Some(node);
            Self(())
        }

        pub fn hits(&self) -> usize {
            CLOCK_STOPS.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    impl Drop for ClockStoppingAfterApply {
        fn drop(&mut self) {
            *CLOCK_STOP_AFTER_APPLY.lock().unwrap_or_else(|e| e.into_inner()) = None;
        }
    }

    /// [`FAIL_AFTER_APPLY`] set for `peer` until dropped, so a test that panics
    /// does not leave it set.
    pub struct FailingAfterApply(());

    impl FailingAfterApply {
        pub fn against(peer: std::net::SocketAddr) -> Self {
            *FAIL_AFTER_APPLY.lock().unwrap_or_else(|e| e.into_inner()) = Some(peer);
            Self(())
        }
    }

    impl Drop for FailingAfterApply {
        fn drop(&mut self) {
            *FAIL_AFTER_APPLY.lock().unwrap_or_else(|e| e.into_inner()) = None;
        }
    }

    /// What becomes of an ordinary pull once its window is applied. Not of a repair's.
    #[derive(Clone, Copy)]
    pub enum AfterAPull {
        GoesOn,
        Fails,
        IsQuietTooLong,
    }

    thread_local! {
        pub static AFTER_A_PULL: std::cell::Cell<AfterAPull> =
            const { std::cell::Cell::new(AfterAPull::GoesOn) };
        /// A shorter first-reply bound for a test that cannot wait ten seconds.
        pub static FIRST_REPLY: std::cell::Cell<Option<std::time::Duration>> =
            const { std::cell::Cell::new(None) };
        /// Slept after a round's window is applied, inside the apply's time.
        pub static APPLY_TAKES: std::cell::Cell<std::time::Duration> =
            const { std::cell::Cell::new(std::time::Duration::ZERO) };
        /// Slept just before `kimmy_storage::blocking`'s closure is called —
        /// standing in for whatever real delay can land between deciding to
        /// apply and the closure's own first instruction actually running
        /// (`block_in_place` provisioning a worker on a saturated runtime,
        /// among others): real time, but neither this batch's own work nor a
        /// wait for the writer, so it must show up in neither `apply` nor
        /// `wait`.
        pub static BEFORE_APPLY_TAKES: std::cell::Cell<std::time::Duration> =
            const { std::cell::Cell::new(std::time::Duration::ZERO) };
    }
}

/// Test support: peer connections served as [`serve_with`] serves them, and
/// how each ended, for this module's tests and `confirm`'s.
#[cfg(test)]
pub(crate) mod test_serving {
    use super::*;

    /// A stream that says how its reads ended: `Ok(0)`, the end TLS reports
    /// after `close_notify`, or an error.
    pub(crate) struct Recording<S> {
        pub(crate) inner: S,
        pub(crate) ended: Arc<parking_lot::Mutex<Option<String>>>,
    }

    impl<S: AsyncRead + Unpin> AsyncRead for Recording<S> {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            let before = buf.filled().len();
            let polled = std::pin::Pin::new(&mut self.inner).poll_read(cx, buf);
            match &polled {
                std::task::Poll::Ready(Ok(())) if buf.filled().len() == before => {
                    *self.ended.lock() = Some("close_notify".into());
                }
                std::task::Poll::Ready(Err(e)) => *self.ended.lock() = Some(format!("{e}")),
                _ => {}
            }
            polled
        }
    }

    impl<S: AsyncWrite + Unpin> AsyncWrite for Recording<S> {
        fn poll_write(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<io::Result<usize>> {
            std::pin::Pin::new(&mut self.inner).poll_write(cx, buf)
        }
        fn poll_flush(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::pin::Pin::new(&mut self.inner).poll_flush(cx)
        }
        fn poll_shutdown(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
        }
    }

    /// Serve one connection accepted on `listener` as `serve_with` does, and
    /// answer how its reads ended.
    pub(crate) async fn serve_one_recording(
        engine: Arc<Engine>,
        listener: tokio::net::TcpListener,
        secret: &str,
    ) -> Option<String> {
        let (tcp, peer) = listener.accept().await.unwrap();
        let tls = crate::tls::ClusterTls::new().unwrap();
        let stream = tls.acceptor().accept(tcp).await.unwrap();
        let binding = crate::tls::binding(stream.get_ref().1).unwrap();
        let ended = Arc::new(parking_lot::Mutex::new(None));
        let recording = Recording { inner: stream, ended: Arc::clone(&ended) };
        serve_connection(
            &engine,
            recording,
            secret,
            &binding,
            None,
            None,
            peer,
            ServeBudgets::serving(),
            None,
        )
        .await;
        ended.lock().take()
    }

    /// Serve one connection accepted on `listener` with `budgets`, and answer how it
    /// ended: the failure it was counted as, if any.
    pub(crate) async fn serve_one_counting(
        engine: Arc<Engine>,
        listener: tokio::net::TcpListener,
        secret: &str,
        budgets: ServeBudgets,
    ) -> Vec<ServeFailure> {
        let (tcp, peer) = listener.accept().await.unwrap();
        let tls = crate::tls::ClusterTls::new().unwrap();
        let stream = tls.acceptor().accept(tcp).await.unwrap();
        let binding = crate::tls::binding(stream.get_ref().1).unwrap();
        let failures = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let hook: ServeFailHook = {
            let failures = Arc::clone(&failures);
            Arc::new(move |why| failures.lock().push(why))
        };
        serve_connection(&engine, stream, secret, &binding, None, Some(&hook), peer, budgets, None)
            .await;
        std::mem::take(&mut *failures.lock())
    }

    /// A node's serve counted: every failure, from the hook that is called
    /// at exactly the lines that log `peer connection failed` at WARN, and
    /// every connection's end, so a test waits for the ends it caused rather
    /// than for a time a slow runner can outlast.
    pub(crate) struct Counted {
        pub(crate) failures: Arc<parking_lot::Mutex<Vec<ServeFailure>>>,
        ended: tokio::sync::watch::Receiver<usize>,
    }

    impl Counted {
        /// Wait until `n` connections have ended, all told.
        pub(crate) async fn ended(&mut self, n: usize) {
            let waited =
                tokio::time::timeout(Duration::from_secs(10), self.ended.wait_for(|e| *e >= n));
            assert!(waited.await.is_ok(), "{n} connections never ended");
        }
    }

    /// Serve `listener` as [`serve_with`] does, each connection counted.
    pub(crate) fn serve_counted(
        engine: Arc<Engine>,
        listener: tokio::net::TcpListener,
        secret: &str,
    ) -> Counted {
        let failures = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let hook: ServeFailHook = {
            let failures = Arc::clone(&failures);
            Arc::new(move |reason| failures.lock().push(reason))
        };
        let (count, ended) = tokio::sync::watch::channel(0usize);
        let count = Arc::new(count);
        let secret = secret.to_string();
        let tls = Arc::new(crate::tls::ClusterTls::new().unwrap());
        tokio::spawn(async move {
            while let Ok((tcp, peer)) = listener.accept().await {
                let (engine, secret, hook) = (Arc::clone(&engine), secret.clone(), hook.clone());
                let (count, acceptor) = (Arc::clone(&count), tls.acceptor());
                tokio::spawn(async move {
                    if let Ok(stream) = acceptor.accept(tcp).await {
                        let binding = crate::tls::binding(stream.get_ref().1).unwrap();
                        serve_connection(
                            &engine,
                            stream,
                            &secret,
                            &binding,
                            None,
                            Some(&hook),
                            peer,
                            ServeBudgets::serving(),
                            None,
                        )
                        .await;
                    }
                    count.send_modify(|n| *n += 1);
                });
            }
        });
        Counted { failures, ended }
    }
}

#[cfg(test)]
mod yield_tests;

#[cfg(test)]
mod replay_tests;

#[cfg(test)]
mod stalled_pull_tests;

#[cfg(test)]
mod clock_stop_site_tests;

#[cfg(test)]
mod count_repair_front_tests;

#[cfg(test)]
mod clock_stop_push_tests;

#[cfg(test)]
mod digest_repair_tests;

#[cfg(test)]
mod repair_review_tests;

#[cfg(test)]
mod containment_tests;

#[cfg(test)]
mod guard_answer_tests;

#[cfg(test)]
mod stall_decision_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::second_dispatcher::a_second_dispatcher;
    use kimmy_core::Epoch;

    fn emfile() -> io::Error {
        io::Error::from_raw_os_error(24)
    }

    fn counting_hook() -> (AcceptErrorHook, Arc<std::sync::atomic::AtomicU64>) {
        let seen = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let hook: AcceptErrorHook = Arc::new({
            let seen = Arc::clone(&seen);
            move |listener| {
                assert_eq!(listener, AcceptListener::Cluster);
                seen.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        });
        (hook, seen)
    }

    /// A listener out of descriptors fails every accept at once, so a loop
    /// that does not wait spins. The clock is paused, so a wait costs no real
    /// time and the elapsed virtual time is exactly what the loop slept: a
    /// loop with no back-off reads zero here, however many errors it takes.
    #[tokio::test(start_paused = true)]
    async fn accept_errors_are_waited_out_and_counted_then_accepting_resumes() {
        let (hook, counted) = counting_hook();
        let mut backoff = AcceptBackoff::new();
        let calls = std::sync::atomic::AtomicU32::new(0);
        let started = Instant::now();
        let got = accept_with_backoff(
            || {
                let n = calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                async move { if n < 8 { Err(emfile()) } else { Ok(n) } }
            },
            &mut backoff,
            Some(&hook),
        )
        .await;
        assert_eq!(got, 8, "the accept after the errors is the one returned");
        assert_eq!(calls.load(std::sync::atomic::Ordering::Relaxed), 9);
        assert_eq!(counted.load(std::sync::atomic::Ordering::Relaxed), 8);
        // 50 + 100 + 200 + 400 + 800, then the cap for the other three.
        assert_eq!(started.elapsed(), Duration::from_millis(1550 + 3 * 1000));
        // Recovered: the next episode starts again from the shortest wait.
        assert_eq!(backoff.errors, 0);
        assert_eq!(backoff.failed(), ACCEPT_BACKOFF_MIN);
    }

    /// A client whose connection went away before it was accepted is not the
    /// listener failing: no wait, and not counted.
    #[tokio::test(start_paused = true)]
    async fn a_connection_lost_before_accept_is_neither_waited_on_nor_counted() {
        let (hook, counted) = counting_hook();
        let mut backoff = AcceptBackoff::new();
        let calls = std::sync::atomic::AtomicU32::new(0);
        let started = Instant::now();
        let got = accept_with_backoff(
            || {
                let n = calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                async move {
                    match n {
                        0 => Err(io::ErrorKind::ConnectionAborted.into()),
                        1 => Err(io::ErrorKind::ConnectionReset.into()),
                        _ => Ok(n),
                    }
                }
            },
            &mut backoff,
            Some(&hook),
        )
        .await;
        assert_eq!(got, 2);
        assert_eq!(counted.load(std::sync::atomic::Ordering::Relaxed), 0);
        assert_eq!(started.elapsed(), Duration::ZERO);
    }

    /// Every message a test's subscriber saw, at any level.
    #[derive(Clone, Default)]
    struct Messages(Arc<std::sync::Mutex<Vec<String>>>);

    impl tracing::Subscriber for Messages {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::Id {
            tracing::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::Id, _: &tracing::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            struct Message(String);
            impl tracing::field::Visit for Message {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    if field.name() == "message" {
                        self.0 = format!("{value:?}");
                    }
                }
            }
            let mut message = Message(String::new());
            event.record(&mut message);
            self.0.lock().unwrap().push(message.0);
        }
        fn enter(&self, _: &tracing::Id) {}
        fn exit(&self, _: &tracing::Id) {}
    }

    /// The two debug lines that bracket a serve walk: the start when the walk
    /// begins and the end when it is over, whichever way it is over, a panic
    /// included, since a cluster test that waits for a walk in flight counts
    /// starts against ends and an end that never came would read as a walk for
    /// ever.
    #[test]
    fn a_serve_walk_is_bracketed_by_its_start_and_end_lines_even_if_it_panics() {
        let messages = Messages::default();
        let seen = Arc::clone(&messages.0);
        let _not_alone = a_second_dispatcher();
        let _recording = tracing::subscriber::set_default(messages);
        let peer = kimmy_core::NodeId::generate();
        {
            let _walk = ServeWalk::begin(peer);
            assert_eq!(*seen.lock().unwrap(), ["a serve walk started for a peer's pull"]);
        }
        assert_eq!(
            *seen.lock().unwrap(),
            ["a serve walk started for a peer's pull", "a serve walk ended"]
        );
        seen.lock().unwrap().clear();
        let panicked = std::panic::catch_unwind(|| {
            let _walk = ServeWalk::begin(NodeId::generate());
            panic!("a walk that panics");
        });
        assert!(panicked.is_err());
        assert_eq!(
            *seen.lock().unwrap(),
            ["a serve walk started for a peer's pull", "a serve walk ended"],
            "the end line is written on the way out of a panic too"
        );
    }

    /// The `WARN` is thinned to one per [`ACCEPT_WARN_EVERY`] while the
    /// errors go on, and starts over after a recovery.
    #[tokio::test(start_paused = true)]
    async fn the_accept_warning_is_rate_limited() {
        let mut backoff = AcceptBackoff::new();
        assert!(backoff.should_warn(Instant::now()));
        tokio::time::advance(ACCEPT_WARN_EVERY - Duration::from_millis(1)).await;
        assert!(!backoff.should_warn(Instant::now()));
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(backoff.should_warn(Instant::now()));
        // A recovery does not forget it: an episode that follows a run of
        // successes is still inside the interval, and stays quiet.
        backoff.recovered();
        assert!(!backoff.should_warn(Instant::now()));
        tokio::time::advance(ACCEPT_WARN_EVERY).await;
        assert!(backoff.should_warn(Instant::now()));
    }

    /// Every event a test's subscriber saw at `WARN` or `INFO`: its level, its
    /// message, and the `errno` it carried, if any.
    type Line = (tracing::Level, String, Option<i64>);

    #[derive(Clone, Default)]
    struct Lines(Arc<std::sync::Mutex<Vec<Line>>>);

    impl tracing::Subscriber for Lines {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::Id {
            tracing::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::Id, _: &tracing::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            #[derive(Default)]
            struct Fields {
                message: String,
                errno: Option<i64>,
            }
            impl tracing::field::Visit for Fields {
                fn record_i64(&mut self, field: &tracing::field::Field, value: i64) {
                    if field.name() == "errno" {
                        self.errno = Some(value);
                    }
                }
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    if field.name() == "message" {
                        self.message = format!("{value:?}");
                    }
                }
            }
            let level = *event.metadata().level();
            if level > tracing::Level::INFO {
                return;
            }
            let mut fields = Fields::default();
            event.record(&mut fields);
            self.0.lock().unwrap().push((level, fields.message, fields.errno));
        }
        fn enter(&self, _: &tracing::Id) {}
        fn exit(&self, _: &tracing::Id) {}
    }

    /// Run `errors` accept errors and then one success that takes `hold_last`
    /// to arrive, and return what was logged.
    async fn logged_for(errors: u32, hold_last: Duration) -> Vec<Line> {
        let lines = Lines::default();
        let seen = Arc::clone(&lines.0);
        let _not_alone = a_second_dispatcher();
        let _recording = tracing::subscriber::set_default(lines);
        let mut backoff = AcceptBackoff::new();
        let calls = std::sync::atomic::AtomicU32::new(0);
        accept_with_backoff(
            || {
                let n = calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                async move {
                    if n < errors {
                        Err(emfile())
                    } else {
                        tokio::time::sleep(hold_last).await;
                        Ok(n)
                    }
                }
            },
            &mut backoff,
            None,
        )
        .await;
        seen.lock().unwrap().clone()
    }

    /// The `WARN` exists, names the OS error number as an integer, and is one
    /// line for a run of errors inside the interval, not one per error.
    #[tokio::test(start_paused = true)]
    async fn a_run_of_accept_errors_logs_one_warn_carrying_the_errno() {
        let lines = logged_for(8, Duration::ZERO).await;
        let warns: Vec<_> = lines.iter().filter(|l| l.0 == tracing::Level::WARN).collect();
        assert_eq!(warns.len(), 1, "one WARN for eight errors in 4.55 s: {lines:?}");
        assert_eq!(warns[0].2, Some(24), "the errno, as an integer: {lines:?}");
        assert!(warns[0].1.contains("failed to accept"), "{lines:?}");
        // The episode warned, so its ending is said, once, even though it was short.
        let infos = lines.iter().filter(|l| l.0 == tracing::Level::INFO).count();
        assert_eq!(infos, 1, "{lines:?}");
    }

    /// A listener at its limit alternates an accepted connection with an
    /// error, over and over. Each ending is not a line: the `WARN` is one per
    /// interval, and a recovery follows only a `WARN`.
    #[tokio::test(start_paused = true)]
    async fn a_listener_flapping_at_its_limit_logs_one_warn_and_one_recovery() {
        let lines = Lines::default();
        let seen = Arc::clone(&lines.0);
        let _not_alone = a_second_dispatcher();
        let _recording = tracing::subscriber::set_default(lines);
        let mut backoff = AcceptBackoff::new();
        for _ in 0..25 {
            let failed = std::sync::atomic::AtomicBool::new(false);
            accept_with_backoff(
                || {
                    let first = !failed.swap(true, std::sync::atomic::Ordering::Relaxed);
                    async move { if first { Err(emfile()) } else { Ok(()) } }
                },
                &mut backoff,
                None,
            )
            .await;
        }
        let lines = seen.lock().unwrap().clone();
        let count = |level| lines.iter().filter(|l| l.0 == level).count();
        assert_eq!((count(tracing::Level::WARN), count(tracing::Level::INFO)), (1, 1), "{lines:?}");
    }

    /// Past the interval the `WARN` says so again, and a recovery after that
    /// long an episode says so once.
    #[tokio::test(start_paused = true)]
    async fn a_long_episode_warns_again_and_its_recovery_is_logged_once() {
        // The interval and a little more spent in one accept that never
        // returns an error, then a recovery: one WARN, then one INFO.
        let lines = logged_for(1, ACCEPT_WARN_EVERY + Duration::from_secs(1)).await;
        let count = |level| lines.iter().filter(|l| l.0 == level).count();
        assert_eq!((count(tracing::Level::WARN), count(tracing::Level::INFO)), (1, 1), "{lines:?}");
        // Sixteen errors last past an interval: a second WARN, and one
        // recovery after it, not one per WARN's worth of errors.
        let lines = logged_for(16, Duration::ZERO).await;
        let count = |level| lines.iter().filter(|l| l.0 == level).count();
        assert_eq!((count(tracing::Level::WARN), count(tracing::Level::INFO)), (2, 1), "{lines:?}");
    }

    /// The connections `accept(2)` reports a pending network error for, and
    /// the ones the kernel aborted, belong to one client. Anything else,
    /// including an errno this build has never heard of, is the listener's.
    #[test]
    fn a_connection_the_kernel_had_already_failed_is_not_the_listeners_error() {
        use io::ErrorKind::{ConnectionAborted, ConnectionRefused, ConnectionReset};
        for kind in [ConnectionAborted, ConnectionReset, ConnectionRefused] {
            assert!(!accept_error_is_the_listeners(&io::Error::from(kind)), "{kind:?}");
        }
        #[cfg(target_os = "linux")]
        for errno in [
            libc::ENETDOWN,
            libc::EPROTO,
            libc::ENOPROTOOPT,
            libc::EHOSTDOWN,
            libc::ENONET,
            libc::EHOSTUNREACH,
            libc::EOPNOTSUPP,
            libc::ENETUNREACH,
        ] {
            let error = io::Error::from_raw_os_error(errno);
            assert!(!accept_error_is_the_listeners(&error), "errno {errno}: {error}");
        }
        // The listener's own, `EPERM` (a denied `accept` stays queued and fails
        // again at once) and an errno nothing here has heard of included.
        for errno in [24, 23, 12, 105, 1, 9999] {
            let error = io::Error::from_raw_os_error(errno);
            assert!(accept_error_is_the_listeners(&error), "errno {errno}: {error}");
        }
    }

    /// Recovery against a real listener: errors in front of it, then a peer
    /// that connects is accepted and its address is the peer's.
    #[tokio::test]
    async fn the_listener_serves_a_peer_after_the_errors_clear() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (hook, counted) = counting_hook();
        let mut backoff = AcceptBackoff::new();
        let failing = std::sync::atomic::AtomicU32::new(3);
        let dial = tokio::spawn(async move { TcpStream::connect(addr).await.unwrap() });
        let (_stream, peer) = accept_with_backoff(
            || {
                let fail = failing
                    .try_update(
                        std::sync::atomic::Ordering::Relaxed,
                        std::sync::atomic::Ordering::Relaxed,
                        |n| n.checked_sub(1),
                    )
                    .is_ok();
                let listener = &listener;
                async move { if fail { Err(emfile()) } else { listener.accept().await } }
            },
            &mut backoff,
            Some(&hook),
        )
        .await;
        let dialled = dial.await.unwrap();
        assert_eq!(peer, dialled.local_addr().unwrap());
        assert_eq!(counted.load(std::sync::atomic::Ordering::Relaxed), 3);
    }

    /// The truth table `is_unreachable_from_a_correct_sender` decides. Only
    /// one of the four cells is the error; the other three are all ordinary
    /// traffic, and the one an edit is most likely to break by accident —
    /// a non-empty, non-exhausted batch, the shape of every capped pull on
    /// a busy cluster — is asserted explicitly rather than left implied.
    #[test]
    fn only_an_empty_non_exhausted_batch_is_unreachable_from_a_correct_sender() {
        assert!(
            is_unreachable_from_a_correct_sender(0, false, None),
            "the one cell that is the error: nothing shipped, tail not reached"
        );
        assert!(
            !is_unreachable_from_a_correct_sender(0, true, None),
            "an empty batch because the peer's whole tail really was empty"
        );
        assert!(
            !is_unreachable_from_a_correct_sender(50, false, None),
            "an ordinary capped pull -- the regression a `!exhausted` shortcut would introduce"
        );
        assert!(
            !is_unreachable_from_a_correct_sender(50, true, None),
            "a full batch that happened to reach the tail on its last entry"
        );
        // A partial window this node asked for (ADR-194): empty and not
        // exhausted is what the sender's budget makes of a stretch this node
        // holds all of.
        let p = Some(kimmy_core::Stamp::new(Hlc::new(9, 0), node(1), Epoch::ZERO));
        assert!(
            !is_unreachable_from_a_correct_sender(0, false, p),
            "a partial window that passed over only what this node holds"
        );
        assert!(!is_unreachable_from_a_correct_sender(50, false, p));
    }

    /// The truth table `advanced` decides. `coverage_raised` is a caller's
    /// promise (`kimmy_storage` already excludes this node's own origin,
    /// comparing the batch's own witnessed vector against `mine`, before it
    /// reaches here), so this table's own job is only the disjunction: any
    /// one signal is enough, all four false is the only false, and nothing
    /// here should ever read this node's own activity as this pull having
    /// moved anything.
    #[test]
    fn a_pull_is_advanced_by_any_one_of_its_own_signals() {
        assert!(!advanced(false, 0, false, false), "nothing at all: not advanced");
        assert!(advanced(false, 1, false, false), "applied alone is enough");
        assert!(advanced(false, 0, true, false), "an accepted partial window is enough");
        assert!(advanced(false, 0, false, true), "a resumed span is enough");
        assert!(advanced(true, 0, false, false), "coverage raised for another origin is enough");
        assert!(advanced(true, 1, true, true), "all four together, still advanced");
        // The case this gate exists for: only this node's own origin moved
        // (a client write, a TTL expiry, an unrelated confirm push) while
        // the pull itself carried nothing, applied nothing, was not partial
        // and resumed no span. `coverage_raised` is `false` for exactly this
        // case, by its own contract, so the gate reads not-advanced.
        assert!(
            !advanced(false, 0, false, false),
            "only this node's own origin moved -- not this pull's progress -- must not read as advanced"
        );
    }

    /// A partial window's end, as the requester checks it (ADR-194): past
    /// its last entry, at the stamp its scan reached, and past the floor
    /// after where this request asked the scan to start. Anything else is
    /// refused as malformed.
    #[test]
    fn a_partial_windows_end_is_checked_against_its_entries_its_scan_and_its_floor() {
        let at =
            |wall, node_id| kimmy_core::Stamp::new(Hlc::new(wall, 0), node(node_id), Epoch::ZERO);
        let entry = |stamp: kimmy_core::Stamp| OplogEntry {
            stamp,
            kind: kimmy_core::OpKind::Insert,
            collection: CollectionId(1),
            doc_id: None,
            body: None,
            meta: None,
        };
        let start = Hlc::new(10, 0);
        let p = at(20, 5);
        assert!(partial_window_holds(p, &[], p.hlc, start).is_ok(), "empty, past the floor");
        assert!(partial_window_holds(p, &[entry(at(20, 5))], p.hlc, start).is_ok(), "at its entry");
        assert!(partial_window_holds(p, &[entry(at(15, 9))], p.hlc, start).is_ok());
        let before_last = partial_window_holds(p, &[entry(at(20, 6))], p.hlc, start);
        assert!(before_last.is_err(), "it ends before its own last entry");
        let elsewhere = partial_window_holds(p, &[], Hlc::new(21, 0), start);
        assert!(elsewhere.is_err(), "its scan says it reached somewhere else");
        let at_the_floor = at(10, 5);
        assert!(
            partial_window_holds(at_the_floor, &[], at_the_floor.hlc, start).is_err(),
            "not past the floor"
        );
        let floor = kimmy_core::Stamp::new(start.successor(), node(5), Epoch::ZERO);
        assert!(partial_window_holds(floor, &[], floor.hlc, start).is_err(), "at the floor itself");
    }

    fn node(n: u128) -> NodeId {
        NodeId::from_bytes(n.to_be_bytes())
    }

    fn vector(entries: &[(NodeId, u64)]) -> VersionVector {
        entries
            .iter()
            .map(|&(node, wall)| {
                (kimmy_core::Origin::new(node, kimmy_core::Epoch::ZERO), Hlc::new(wall, 0))
            })
            .collect()
    }

    fn probe() -> Option<DivergenceProbe> {
        Some(DivergenceProbe {
            id: kimmy_core::CollectionId(7),
            mine_count: Some(10),
            mine_at: None,
        })
    }

    /// The resume points `sync_round` names held spans through (ADR-172). A
    /// span is named from its bottom; after a truncated window it resumes past
    /// the window's last entry, with the full stamp deciding a tie; after a
    /// window that reached the tail it is left out. It is named from its bottom
    /// again only when a mark is added below the resume point, when the record
    /// is older than `MARKS_REASK_AFTER`, and of a different peer. A mark added
    /// above the resume point is named from the resume point. Origins no
    /// longer held are forgotten, and a request answered by anything but a
    /// window moves nothing.
    #[test]
    fn peer_stalls_resume_each_span_past_what_the_peer_served() {
        let peer = node(1);
        let other = node(2);
        let origin = node(3);
        let span = |from: Hlc, through: u64| kimmy_storage::MarkedRange {
            origin: kimmy_core::Origin::new(origin, kimmy_core::Epoch::ZERO),
            from,
            through: Hlc::new(through, 0),
        };
        let at = |wall: u64| Hlc::new(wall, 0);
        let held = |walls: &[u64]| {
            let marks: Vec<Hlc> = walls.iter().map(|&w| at(w)).collect();
            vec![(span(marks[0], *walls.last().unwrap()), marks)]
        };
        let stamp = |wall: u64, n: u128| kimmy_core::Stamp::new(at(wall), node(n), Epoch::ZERO);
        let t0 = std::time::Instant::now();
        let mut stalls = PeerStalls::new();

        assert_eq!(stalls.marks_to_ask(peer, held(&[10, 100]), t0), vec![span(at(10), 100)]);
        // A window truncated at the cap, ending at an entry of this origin.
        stalls.marks_served(peer, Some(stamp(40, 3)), false, t0);
        assert_eq!(
            stalls.marks_to_ask(peer, held(&[10, 100]), t0),
            vec![span(at(40).successor(), 100)],
            "resumes past the last entry"
        );
        // Truncated at an entry of an origin that sorts before this one, at
        // the same timestamp: this origin's entry there was not examined.
        stalls.marks_served(peer, Some(stamp(60, 2)), false, t0);
        assert_eq!(
            stalls.marks_to_ask(peer, held(&[10, 100]), t0),
            vec![span(at(60), 100)],
            "a tie resumes at it"
        );
        // Answered by a snapshot or a failed round: nothing recorded, so the
        // pending request is simply named again.
        assert_eq!(stalls.marks_to_ask(peer, held(&[10, 100]), t0), vec![span(at(60), 100)]);
        // A window that reached the peer's tail.
        stalls.marks_served(peer, Some(stamp(200, 3)), true, t0);
        assert!(stalls.marks_to_ask(peer, held(&[10, 100]), t0).is_empty(), "answered: left out");
        assert!(stalls.marks_to_ask(peer, held(&[10]), t0).is_empty(), "a mark released since");
        assert_eq!(
            stalls.marks_to_ask(peer, held(&[10, 150]), t0),
            vec![span(at(100).successor(), 150)],
            "a mark added above the resume point is named from the resume point"
        );
        stalls.marks_served(peer, None, true, t0);
        assert_eq!(
            stalls.marks_to_ask(peer, held(&[5, 150]), t0),
            vec![span(at(5), 150)],
            "one mark released and a lower one added, the count unchanged: from the bottom"
        );
        stalls.marks_served(peer, None, true, t0);
        assert_eq!(
            stalls.marks_to_ask(peer, held(&[5, 10, 150]), t0),
            vec![span(at(5), 150)],
            "a mark added below the resume point: named from the bottom again"
        );
        stalls.marks_served(peer, None, true, t0);
        assert!(stalls.marks_to_ask(peer, held(&[5, 10, 150]), t0).is_empty());
        assert_eq!(
            stalls.marks_to_ask(peer, held(&[5, 10, 150]), t0 + MARKS_REASK_AFTER),
            vec![span(at(5), 150)],
            "and after the record expires"
        );
        assert_eq!(
            stalls.marks_to_ask(other, held(&[5, 10, 150]), t0),
            vec![span(at(5), 150)],
            "another peer"
        );
        stalls.marks_served(peer, None, true, t0);
        assert!(stalls.marks_to_ask(peer, Vec::new(), t0).is_empty(), "nothing held");
        assert_eq!(
            stalls.marks_to_ask(peer, held(&[5, 10, 150]), t0),
            vec![span(at(5), 150)],
            "and a span held again after that is named from its bottom"
        );
    }

    /// The log line for held spans is written when they change by origin and
    /// upper bound, not as a span walks a window at a time (ADR-172).
    #[test]
    fn the_spans_named_are_logged_when_they_change() {
        let peer = node(1);
        let span = |from: u64, through: u64| kimmy_storage::MarkedRange {
            origin: kimmy_core::Origin::new(node(3), kimmy_core::Epoch::ZERO),
            from: Hlc::new(from, 0),
            through: Hlc::new(through, 0),
        };
        let mut stalls = PeerStalls::new();
        assert!(stalls.marks_named_changed(peer, &[span(10, 100)]));
        assert!(!stalls.marks_named_changed(peer, &[span(40, 100)]), "resumed, same span");
        assert!(stalls.marks_named_changed(peer, &[span(40, 90)]), "a new top");
        assert!(stalls.marks_named_changed(peer, &[]));
        assert!(!stalls.marks_named_changed(peer, &[]));
    }

    /// The request's `from` is never lowered for a span (ADR-172): the
    /// threshold when behind, the peer's newest stamp when behind on nothing
    /// and naming spans, and nothing otherwise.
    #[test]
    fn a_pull_asks_from_its_threshold_and_never_from_a_span() {
        let me = node(1);
        let peer = node(2);
        let span = [kimmy_storage::MarkedRange {
            origin: kimmy_core::Origin::new(me, kimmy_core::Epoch::ZERO),
            from: Hlc::new(1, 0),
            through: Hlc::new(2, 0),
        }];
        let mine = vector(&[(me, 50), (peer, 30)]);
        let behind = vector(&[(me, 50), (peer, 40)]);
        assert_eq!(entries_threshold(&mine, &behind, &span), Some(Hlc::new(30, 0)));
        assert_eq!(entries_threshold(&mine, &behind, &[]), Some(Hlc::new(30, 0)));
        let level = vector(&[(me, 45), (peer, 30)]);
        assert_eq!(entries_threshold(&mine, &level, &span), Some(Hlc::new(45, 0)));
        assert_eq!(entries_threshold(&mine, &level, &[]), None);
    }

    /// ADR-195: a not-moved sighting recorded again before the contact's
    /// next open does not count, so several pulls of one contact -- or a
    /// whole chain of reset ticks continuing it, none of which reopen it --
    /// cannot reach `FROZEN_CONTACTS` faster than that many actually-opened
    /// contacts would. A *moved* position always counts, whatever the
    /// timing -- asserted here too, so the throttle cannot be read as
    /// silencing everything rather than only repeated stillness.
    #[test]
    fn a_repeated_not_moved_sighting_since_the_contact_last_opened_does_not_count_again() {
        let peer = node(1);
        let me = node(2);
        let mut stalls = PeerStalls::by_contacts();

        let mine = vector(&[(me, 100), (peer, 5)]);
        let theirs = vector(&[(me, 10), (peer, 5)]);

        stalls.tick_opened();
        // First sighting: the memo being written, not yet a "still" count.
        assert_eq!(stalls.observe(peer, &theirs, &mine), PeerPosition::Advancing);
        // Immediately again, same position, no reopen in between: this must
        // not be the second of `FROZEN_CONTACTS` -- it must not count at all.
        for _ in 0..FROZEN_CONTACTS {
            assert_eq!(
                stalls.observe(peer, &theirs, &mine),
                PeerPosition::Advancing,
                "throttled: none of these reopened the contact"
            );
        }

        // Once the contact reopens, the same still position counts again --
        // once per open, since each recorded sighting sets the flag the next
        // open clears.
        for sighting in 1..FROZEN_CONTACTS {
            stalls.tick_opened();
            assert_eq!(
                stalls.observe(peer, &theirs, &mine),
                PeerPosition::Advancing,
                "sighting {sighting} after reopening: not yet frozen"
            );
        }
        stalls.tick_opened();
        assert_eq!(
            stalls.observe(peer, &theirs, &mine),
            PeerPosition::Frozen,
            "FROZEN_CONTACTS opens later: now it counts"
        );
    }

    #[test]
    fn a_moved_position_always_counts_whether_or_not_the_contact_reopened() {
        let peer = node(1);
        let me = node(2);
        let mut stalls = PeerStalls::by_contacts();
        stalls.tick_opened(); // once, at the start -- never again below

        let mine = vector(&[(me, 100), (peer, 5)]);
        for their_wall in [10u64, 20, 30, 40] {
            let theirs = vector(&[(me, their_wall), (peer, 5)]);
            assert_eq!(
                stalls.observe(peer, &theirs, &mine),
                PeerPosition::Advancing,
                "a moved position is never throttled, opened or not"
            );
        }
    }

    /// The complement of the throttle test above: an ordinary tick opens
    /// every contact it checks (ADR-195's `last_opened` fires about once
    /// `sync_interval`, which is exactly ordinary cadence when nothing is
    /// draining), so a still position seen on every one of those ticks
    /// counts every time -- reaching `Frozen` in exactly `FROZEN_CONTACTS`
    /// checked contacts, the same as before this throttle existed at all.
    #[test]
    fn an_opened_contact_every_tick_counts_every_still_sighting() {
        let peer = node(1);
        let me = node(2);
        let mut stalls = PeerStalls::by_contacts();

        let mine = vector(&[(me, 100), (peer, 5)]);
        let theirs = vector(&[(me, 10), (peer, 5)]);

        // The baseline sighting: the memo being written, not yet a "still"
        // count, whether or not the contact that wrote it was opened.
        stalls.tick_opened();
        assert_eq!(stalls.observe(peer, &theirs, &mine), PeerPosition::Advancing);

        for sighting in 0..FROZEN_CONTACTS {
            stalls.tick_opened();
            let position = stalls.observe(peer, &theirs, &mine);
            if sighting + 1 < FROZEN_CONTACTS {
                assert_eq!(position, PeerPosition::Advancing, "sighting {sighting}");
            } else {
                assert_eq!(position, PeerPosition::Frozen, "the {sighting}th opened sighting");
            }
        }
    }

    /// The truth table `divergence_probe_for` decides over `PeerStalls`
    /// (ADR-133 defect 2, as amended by ADR-145 and ADR-146), on the
    /// vectors the gate is judged on: the peer's witnessed vector against
    /// this node's. Three rows: a peer that is behind and moving is
    /// deferred, every time; a peer that is behind and has stood still for
    /// `FROZEN_CONTACTS` checked contacts is compared; a peer that is not
    /// behind is compared at once. The gate's `deferred` flag — what the
    /// `deferred` outcome is counted from — is asserted alongside the probe
    /// on every row, so the counter cannot say one thing while the wire
    /// does another.
    #[test]
    fn the_count_probe_is_deferred_for_a_moving_peer_and_compared_for_a_still_one() {
        let peer = node(1);
        let me = node(2);
        let mut stalls = PeerStalls::by_contacts();

        // Behind and advancing: the peer's processed position on this
        // node's origin moves on every contact, the shape of a backlog
        // draining.
        let mine = vector(&[(me, 100), (peer, 5)]);
        for their_wall in [10u64, 20, 30, 40, 50] {
            let theirs = vector(&[(me, their_wall), (peer, 5)]);
            let position = stalls.observe(peer, &theirs, &mine);
            assert_eq!(position, PeerPosition::Advancing, "moved since last contact");
            let gate = divergence_probe_for(probe(), position, false);
            assert_eq!(gate, CountGate { probe: None, deferred: true }, "at {their_wall}");
        }

        // Behind and frozen: the same processed position comes back on
        // contact after contact, each its own opened one (ADR-195). The
        // first sighting is the memo being written, the next
        // `FROZEN_CONTACTS` are it standing still, and the probe goes out
        // on the last of those.
        let mut stalls = PeerStalls::by_contacts();
        let theirs = vector(&[(me, 50), (peer, 5)]);
        for sighting in 1..=FROZEN_CONTACTS {
            stalls.tick_opened();
            let position = stalls.observe(peer, &theirs, &mine);
            assert_eq!(position, PeerPosition::Advancing, "sighting {sighting}: not yet frozen");
            assert!(divergence_probe_for(probe(), position, false).deferred, "sighting {sighting}");
        }
        stalls.tick_opened();
        let position = stalls.observe(peer, &theirs, &mine);
        assert_eq!(position, PeerPosition::Frozen, "unchanged for FROZEN_CONTACTS contacts");
        assert_eq!(
            divergence_probe_for(probe(), position, false),
            CountGate { probe: probe(), deferred: false },
            "a still peer's count is what it holds and will keep holding"
        );
        // And stays compared while it stays still.
        assert_eq!(stalls.observe(peer, &theirs, &mine), PeerPosition::Frozen);

        // Not behind: compared at once, no memory needed, and a memo that
        // existed is dropped rather than left to count a peer that has
        // since caught up.
        let caught_up = vector(&[(me, 100), (peer, 5)]);
        let position = stalls.observe(peer, &caught_up, &mine);
        assert_eq!(position, PeerPosition::CaughtUp);
        assert_eq!(
            divergence_probe_for(probe(), position, false),
            CountGate { probe: probe(), deferred: false }
        );
        assert!(stalls.by_peer.is_empty(), "nothing to remember about a peer that is level");

        // No probe named this tick is neither compared nor deferred,
        // whatever the peer's position.
        assert_eq!(
            divergence_probe_for(None, PeerPosition::Advancing, false),
            CountGate { probe: None, deferred: false },
            "nothing in rotation is not a deferral"
        );
    }

    /// Either member catching up defers the probe whatever the position, a still
    /// peer's included (ADR-237's addendum), and is counted `deferred` like a
    /// moving one; with nothing named in rotation it is not a deferral. Either
    /// marker, the peer's block or this member's own, is enough.
    #[test]
    fn a_member_catching_up_defers_the_count_probe_in_every_position() {
        for position in [PeerPosition::CaughtUp, PeerPosition::Advancing, PeerPosition::Frozen] {
            assert_eq!(
                divergence_probe_for(probe(), position, true),
                CountGate { probe: None, deferred: true },
                "{position:?}"
            );
            assert_eq!(
                divergence_probe_for(None, position, true),
                CountGate { probe: None, deferred: false },
                "{position:?}: nothing in rotation is not a deferral"
            );
        }
        let dir = tempfile::tempdir().unwrap();
        let own = crate::catchup::CatchUp::open(dir.path(), Duration::from_secs(120));
        assert!(!count_catching_up(false, None), "no block and no marker");
        assert!(!count_catching_up(false, Some(&own)), "a marker that is not set");
        assert!(count_catching_up(true, Some(&own)), "the peer's block says so");
        own.mark(crate::CatchUpReason::Snapshot).unwrap();
        assert!(count_catching_up(false, Some(&own)), "this member's own marker");
    }

    /// Contacts say nothing of time: a peer that builds an index stands still for as many as fit in that, and is only
    /// behind. It is frozen after [`FROZEN_CONTACTS`] contacts **and** [`FROZEN_AFTER`], on either side of the count,
    /// and a move starts both again.
    #[test]
    fn a_peer_is_frozen_after_three_contacts_and_a_minute() {
        use PeerPosition::{Advancing, Frozen};
        let (peer, me) = (node(1), node(2));
        let mut stalls = PeerStalls::new();
        let begun = std::time::Instant::now();
        let mut contact = |after: Duration, theirs: u64| {
            stalls.set_hold_clock_for_test(Some(begun + after));
            stalls.tick_opened();
            let (behind, ahead) = (vector(&[(me, theirs)]), vector(&[(me, 1_000)]));
            let peers = stalls.observe(peer, &behind, &ahead);
            assert_eq!(stalls.observe_self(peer, &ahead, Some(&behind)), peers, "after {after:?}");
            peers
        };
        let secs = Duration::from_secs;
        for second in 0..60 {
            assert_eq!(contact(secs(second), 50), Advancing, "a contact each second: {second}");
        }
        assert_eq!(contact(secs(60), 50), Frozen, "a minute, and long past three contacts");
        assert_eq!(contact(secs(61), 60), Advancing, "it moved");
        assert_eq!(contact(secs(120), 60), Advancing, "59 s since");
        assert_eq!(contact(secs(200), 60), Advancing, "the second time where it was");
        assert_eq!(contact(secs(201), 60), Frozen, "and the third");
    }

    /// The two movements that must not break a stall's run, and the one that
    /// must — all on witnessed positions (ADR-146). This node moving ahead
    /// on its own origin, or gaining a new origin from a third member, is
    /// this node advancing, not the peer; the peer's own writes never enter
    /// the map at all, because nothing has processed more of a node's
    /// writes than the node. The peer processing more of an origin it
    /// trails — even without catching up on it — is the peer advancing, and
    /// resets the run.
    #[test]
    fn a_stall_survives_this_nodes_own_progress_and_breaks_on_the_peers() {
        let peer = node(1);
        let me = node(2);
        let third = node(3);
        let mut stalls = PeerStalls::by_contacts();

        // What the peer has processed, on each contact -- each its own
        // opened contact, as a real tick's first pull always is (ADR-195).
        let theirs = vector(&[(me, 50), (peer, 5)]);
        stalls.tick_opened();
        stalls.observe(peer, &theirs, &vector(&[(me, 100), (peer, 5)]));
        // This node writes more: its own origin moves, the peer's position
        // there does not.
        stalls.tick_opened();
        stalls.observe(peer, &theirs, &vector(&[(me, 200), (peer, 5)]));
        // This node pulls a third member's writes the peer has none of: a
        // new trailing origin appears at the peer's position of zero.
        stalls.tick_opened();
        stalls.observe(peer, &theirs, &vector(&[(me, 300), (peer, 5), (third, 40)]));
        // The peer takes a local write: its own origin moves, which is never
        // in the map.
        stalls.tick_opened();
        let theirs_wrote = vector(&[(me, 50), (peer, 9)]);
        let mine = vector(&[(me, 300), (peer, 5), (third, 40)]);
        assert_eq!(
            stalls.observe(peer, &theirs_wrote, &mine),
            PeerPosition::Frozen,
            "three unchanged sightings despite everything this node and the peer did locally"
        );

        // The peer processes some of this node's writes — closer, still
        // behind.
        let theirs_moved = vector(&[(me, 120), (peer, 9)]);
        assert_eq!(
            stalls.observe(peer, &theirs_moved, &mine),
            PeerPosition::Advancing,
            "closer on an origin it trails is movement, and the run restarts"
        );
        assert_eq!(stalls.by_peer[&peer].unchanged, 0);
    }

    /// ADR-168's mirror of the table above, on this node's side: this node
    /// behind the peer when its count was read, and still moving, defers;
    /// standing still for `FROZEN_CONTACTS` checked contacts compares, so a
    /// member whose own inbound replication has stopped is still checked;
    /// level compares at once. Judged on the vector the count was read at
    /// against what the peer can serve.
    #[test]
    fn this_node_behind_and_moving_defers_and_standing_still_compares() {
        let peer = node(1);
        let me = node(2);
        let their_servable = vector(&[(me, 50), (peer, 100)]);

        // Draining the peer's writes: this node's position on the peer's
        // origin moves on every contact.
        let mut stalls = PeerStalls::by_contacts();
        for my_wall in [10u64, 20, 30, 40, 50, 60, 70] {
            let mine_at = vector(&[(me, 50), (peer, my_wall)]);
            let position = stalls.observe_self(peer, &their_servable, Some(&mine_at));
            assert_eq!(position, PeerPosition::Advancing, "at {my_wall}");
            let gate =
                divergence_probe_for(probe(), combine(PeerPosition::CaughtUp, position), false);
            assert_eq!(gate, CountGate { probe: None, deferred: true }, "at {my_wall}");
        }

        // Wedged: the same position comes back, each contact its own opened
        // one (ADR-195).
        let mut stalls = PeerStalls::by_contacts();
        let stuck = vector(&[(me, 50), (peer, 40)]);
        for sighting in 1..=FROZEN_CONTACTS {
            stalls.tick_opened();
            let position = stalls.observe_self(peer, &their_servable, Some(&stuck));
            assert_eq!(position, PeerPosition::Advancing, "sighting {sighting}: not yet frozen");
        }
        stalls.tick_opened();
        let position = stalls.observe_self(peer, &their_servable, Some(&stuck));
        assert_eq!(position, PeerPosition::Frozen, "unchanged for FROZEN_CONTACTS contacts");
        assert_eq!(
            divergence_probe_for(probe(), combine(PeerPosition::CaughtUp, position), false),
            CountGate { probe: probe(), deferred: false },
            "a member that has stopped taking in its peer's writes is compared"
        );

        // Level: compared at once, and the memo goes.
        let level = vector(&[(me, 50), (peer, 100)]);
        assert_eq!(
            stalls.observe_self(peer, &their_servable, Some(&level)),
            PeerPosition::CaughtUp
        );
        assert!(stalls.by_self.is_empty());

        // This node's own writes are never a position it trails on.
        let ahead_on_me = vector(&[(me, 500), (peer, 100)]);
        assert_eq!(
            stalls.observe_self(peer, &their_servable, Some(&ahead_on_me)),
            PeerPosition::CaughtUp
        );

        // No vector read with the count: this side says nothing.
        assert_eq!(stalls.observe_self(peer, &their_servable, None), PeerPosition::CaughtUp);
    }

    /// Why this node's side is judged against what the peer can SERVE. A
    /// peer that processed an entry without appending it has a witnessed
    /// position this node can never reach, because the entry is never sent.
    /// Judged on that, this node would trail for ever -- deferred, then
    /// frozen and compared -- on a cluster with nothing to catch up on: the
    /// trickle ADR-146 removed, in reverse. `position` must hand the
    /// servable vector to this side and the witnessed one to the peer's.
    #[test]
    fn this_node_is_judged_on_what_the_peer_can_serve_not_on_what_it_processed() {
        let peer = node(1);
        let me = node(2);
        let their_servable = vector(&[(me, 50), (peer, 80)]);
        let their_witnessed = vector(&[(me, 50), (peer, 100)]);
        let mine = vector(&[(me, 50), (peer, 80)]);
        let probe = Some(DivergenceProbe {
            id: kimmy_core::CollectionId(7),
            mine_count: Some(10),
            mine_at: Some(mine.clone()),
        });

        let mut stalls = PeerStalls::by_contacts();
        for contact in 0..=FROZEN_CONTACTS {
            let position =
                stalls.position(peer, &their_witnessed, &mine, &their_servable, probe.as_ref());
            assert_eq!(
                position,
                PeerPosition::CaughtUp,
                "contact {contact}: nothing to catch up on"
            );
            assert!(!divergence_probe_for(probe.clone(), position, false).deferred);
        }

        // The same reading on the witnessed vector: what the wrong pairing does.
        let mut stalls = PeerStalls::by_contacts();
        assert_eq!(
            stalls.observe_self(peer, &their_witnessed, Some(&mine)),
            PeerPosition::Advancing,
            "behind for ever on an entry it can never be sent"
        );
    }

    /// `combine`'s table: either side moving defers; otherwise either side
    /// standing still compares; neither behind compares.
    #[test]
    fn either_side_moving_defers_and_otherwise_a_still_side_compares() {
        use PeerPosition::{Advancing, CaughtUp, Frozen};
        for (peer_side, self_side, expected) in [
            (CaughtUp, CaughtUp, CaughtUp),
            (Advancing, CaughtUp, Advancing),
            (CaughtUp, Advancing, Advancing),
            (Advancing, Frozen, Advancing),
            (Frozen, Advancing, Advancing),
            (Frozen, CaughtUp, Frozen),
            (CaughtUp, Frozen, Frozen),
            (Frozen, Frozen, Frozen),
            (Advancing, Advancing, Advancing),
        ] {
            assert_eq!(combine(peer_side, self_side), expected, "{peer_side:?} {self_side:?}");
        }
    }

    /// The defect ADR-146 corrects, at the gate. A peer that processed this
    /// node's latest entry without appending it — the loser of a concurrent
    /// write, say — has a servable position below this node's witnessed
    /// one on that origin and a witnessed position level with it. Judged
    /// on what it has processed, it is not behind and is compared at once;
    /// judged on what it can serve, as the gate was, it is behind for ever
    /// and reads as advancing, then frozen. A peer whose witnessed vector
    /// does trail is behind, whatever it can serve.
    #[test]
    fn a_peer_that_processed_without_appending_is_not_behind() {
        let peer = node(1);
        let me = node(2);
        let mine = vector(&[(me, 100), (peer, 5)]);
        let their_servable = vector(&[(me, 80), (peer, 5)]);
        let their_witnessed = vector(&[(me, 100), (peer, 5)]);

        let mut stalls = PeerStalls::by_contacts();
        for _ in 0..=FROZEN_CONTACTS {
            let position = stalls.observe(peer, &their_witnessed, &mine);
            assert_eq!(position, PeerPosition::CaughtUp, "processed everything this node has");
            assert_eq!(
                divergence_probe_for(probe(), position, false),
                CountGate { probe: probe(), deferred: false }
            );
        }
        assert!(stalls.by_peer.is_empty(), "nothing to remember about a peer that is level");

        // The same peer on the servable vector: what the gate did before,
        // and what it still does for a peer that did not say what it has
        // processed. Each contact its own opened one (ADR-195).
        let mut stalls = PeerStalls::by_contacts();
        for _ in 0..FROZEN_CONTACTS {
            stalls.tick_opened();
            let position = stalls.observe(peer, &their_servable, &mine);
            assert_eq!(position, PeerPosition::Advancing, "behind on what it can serve");
            assert!(divergence_probe_for(probe(), position, false).deferred);
        }
        stalls.tick_opened();
        assert_eq!(
            stalls.observe(peer, &their_servable, &mine),
            PeerPosition::Frozen,
            "and then compared for the wrong reason: the position never moves"
        );

        // A peer that has genuinely not processed everything is behind,
        // however much it can serve.
        let mut stalls = PeerStalls::by_contacts();
        let trailing = vector(&[(me, 90), (peer, 5)]);
        let position = stalls.observe(peer, &trailing, &mine);
        assert_eq!(position, PeerPosition::Advancing);
        assert_eq!(
            divergence_probe_for(probe(), position, false),
            CountGate { probe: None, deferred: true }
        );
    }

    /// A peer that answers `AskVersions` with both vectors and a witnessed
    /// position level with this node's, over the wire this round runs on, is
    /// compared even though it can serve less than it has processed.
    #[tokio::test]
    async fn a_peer_is_gated_on_what_it_processed_and_not_on_what_it_can_serve() {
        use tokio::io::DuplexStream;

        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let orders = engine.create_collection("shop", "orders").unwrap();
        engine.insert(&orders, bson::doc! { "_id": 1 }).unwrap();
        let mine = engine.witnessed_vector().unwrap();
        let me = engine.origin();
        assert!(mine.get(me) > Hlc::ZERO, "this node has something a peer can trail");
        let probe = Some(DivergenceProbe { id: orders.id, mine_count: Some(1), mine_at: None });
        let their_node = node(9);
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();

        // A peer that has processed everything this node has but can serve
        // less of it: the entry it processed without appending.
        let mut trailing = VersionVector::new();
        trailing.insert(me, Hlc::new(1, 0));
        let processed = mine.clone();

        async fn fake_peer(mut stream: DuplexStream, answer: Message) {
            match read_frame(&mut stream).await.unwrap() {
                Message::AskVersions { .. } => {}
                other => panic!("the round opens by asking for both vectors, got {other:?}"),
            }
            write_frame(&mut stream, &answer).await.unwrap();
            match read_frame(&mut stream).await.unwrap() {
                Message::AskDivergence { .. } => {}
                other => panic!("nothing to pull, so the check comes next, got {other:?}"),
            }
            let divergence = Message::Divergence {
                collections: Vec::new(),
                probe_count: Some(1),
                incarnations: Vec::new(),
                digests: None,
                digest_busy: false,
                definitions: None,
                register: None,
            };
            write_frame(&mut stream, &divergence).await.unwrap();
        }

        // Both vectors, gated on what it has processed.
        let (ours, theirs) = tokio::io::duplex(MAX_FRAME);
        let answer = Message::Vectors {
            servable: trailing.clone(),
            witnessed: processed,
            facts: None,
            facts_gen: None,
            echo: None,
            replay_from: None,
            newest_epochs: Vec::new(),
        };
        let peer = tokio::spawn(fake_peer(theirs, answer));
        let mut stalls = PeerStalls::new();
        let outcome =
            sync_over(&engine, ours, addr, their_node, probe.clone(), &mut stalls).await.unwrap();
        peer.await.unwrap();
        assert_eq!(
            outcome.count_probe,
            Some((orders.id, false)),
            "compared, and equal: {outcome:?}"
        );
        assert!(!outcome.count_probe_deferred, "{outcome:?}");
    }

    /// What a peer says it holds and has processed is believed up to the clock bound and no further, where the
    /// frame is read: the round, the lag gauge and the catching-up judgement all see the clamped vectors.
    ///
    /// A peer that answers one round (it processed all this node has, so nothing is pulled and the check comes
    /// next) with `answer`, and what the round read of it.
    async fn a_round_answered_with(
        engine: &Engine,
        answer: Message,
        orders: kimmy_core::CollectionId,
    ) -> PeerStalls {
        use tokio::io::DuplexStream;

        async fn fake_peer(mut stream: DuplexStream, answer: Message) {
            match read_frame(&mut stream).await.unwrap() {
                Message::AskVersions { .. } => {}
                other => panic!("the round opens by asking for both vectors, got {other:?}"),
            }
            write_frame(&mut stream, &answer).await.unwrap();
            match read_frame(&mut stream).await.unwrap() {
                Message::AskDivergence { .. } => {}
                other => panic!("nothing to pull, so the check comes next, got {other:?}"),
            }
            let divergence = Message::Divergence {
                collections: Vec::new(),
                probe_count: Some(1),
                incarnations: Vec::new(),
                digests: None,
                digest_busy: false,
                definitions: None,
                register: None,
            };
            write_frame(&mut stream, &divergence).await.unwrap();
        }

        let probe = Some(DivergenceProbe { id: orders, mine_count: Some(1), mine_at: None });
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let (ours, theirs) = tokio::io::duplex(MAX_FRAME);
        let peer = tokio::spawn(fake_peer(theirs, answer));
        let mut stalls = PeerStalls::new();
        sync_over(engine, ours, addr, node(9), probe, &mut stalls).await.unwrap();
        peer.await.unwrap();
        stalls
    }

    #[tokio::test]
    async fn a_vector_frame_is_read_up_to_the_clock_bound_and_no_further() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let orders = engine.create_collection("shop", "orders").unwrap();
        engine.insert(&orders, bson::doc! { "_id": 1 }).unwrap();
        let mine = engine.witnessed_vector().unwrap();
        let stranger = kimmy_core::Origin { node: node(77), epoch: kimmy_core::Epoch::ZERO };
        let claimed = Hlc::new(kimmy_storage::physical_now_ms() + 3_600_000, 0);
        let mut processed = mine.clone();
        processed.insert(stranger, claimed);
        let answer = Message::Vectors {
            servable: mine,
            witnessed: processed,
            facts: None,
            facts_gen: None,
            echo: None,
            replay_from: None,
            newest_epochs: Vec::new(),
        };

        let stalls = a_round_answered_with(&engine, answer, orders.id).await;

        let limit = kimmy_storage::physical_now_ms() + kimmy_storage::DEFAULT_MAX_CLOCK_SKEW_MS;
        let read = stalls.reached_candidates[0].witnessed.get(stranger);
        assert!(
            read.wall_ms <= limit && read < claimed,
            "the frame's claim of an hour ahead was read as it stands: {read:?}"
        );
        assert_eq!(
            engine.clock_refusals(),
            vec![(stranger.node.to_string(), 1)],
            "counted once for the frame, under the origin that made the claim"
        );
    }

    #[tokio::test]
    async fn a_replay_position_past_the_clock_bound_is_not_served() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let orders = engine.create_collection("shop", "orders").unwrap();
        engine.insert(&orders, bson::doc! { "_id": 1 }).unwrap();
        let mine = engine.witnessed_vector().unwrap();
        let far = kimmy_core::Stamp::new(
            Hlc::new(kimmy_storage::physical_now_ms() + 3_600_000, 0),
            node(9),
            kimmy_core::Epoch::ZERO,
        );
        let answer = Message::Vectors {
            servable: mine.clone(),
            witnessed: mine,
            facts: None,
            facts_gen: None,
            echo: None,
            replay_from: Some(far),
            newest_epochs: Vec::new(),
        };

        // The round goes on to the check: the replay was not served, so no replay page was sent.
        a_round_answered_with(&engine, answer, orders.id).await;

        assert_eq!(engine.clock_refusals(), vec![(node(9).to_string(), 1)], "counted, by the peer");
    }

    /// The served side records the block a requester sends and answers with its
    /// own, and notes that the requester has read it (ADR-201). A requester that
    /// sends none is answered the same.
    #[tokio::test]
    async fn the_serve_arm_exchanges_blocks() {
        use crate::facts::Facts;
        const SECRET: &str = "a-facts-test-secret";
        const BINDING: &[u8] = b"a-facts-test-binding";
        let dir = tempfile::tempdir().unwrap();
        let served = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let asker_dir = tempfile::tempdir().unwrap();
        let asker = Engine::open(&asker_dir.path().join("kimmy.redb")).unwrap();
        let members = Members::default();
        let asker_node = asker.node_id();
        members.insert_for_test("127.0.0.1:7001".parse().unwrap(), asker_node);
        let mine = Facts { boot: vec![4; 16], ttl_disabled: true, ..Facts::default() };
        members.set_facts_source(Arc::new({
            let mine = mine.clone();
            move || mine.clone()
        }));
        let theirs = Facts { boot: vec![5; 16], catching_up: true, ..Facts::default() };

        let (mut ours, far) = tokio::io::duplex(MAX_FRAME);
        let serving = async {
            let _ = serve_peer(
                &served,
                far,
                SECRET,
                BINDING,
                None,
                ServeBudgets::serving(),
                Some(&members),
            )
            .await;
        };
        let asking = async {
            open_handshake(&asker, &mut ours, SECRET, BINDING).await.unwrap();
            write_frame(
                &mut ours,
                &Message::AskVersions {
                    facts: Some(Arc::new(theirs.clone())),
                    facts_gen: None,
                    echo: None,
                },
            )
            .await
            .unwrap();
            let with = read_frame(&mut ours).await.unwrap();
            // A requester with no block: none sent, none recorded, none required.
            write_frame(
                &mut ours,
                &Message::AskVersions { facts: None, facts_gen: None, echo: None },
            )
            .await
            .unwrap();
            let without = read_frame(&mut ours).await.unwrap();
            drop(ours);
            (with, without)
        };
        let ((), (with, without)) = tokio::join!(serving, asking);
        match with {
            Message::Vectors { facts, .. } => assert_eq!(facts.as_deref(), Some(&mine)),
            other => panic!("{other:?}"),
        }
        match without {
            Message::Vectors { facts, .. } => assert_eq!(facts.as_deref(), Some(&mine)),
            other => panic!("{other:?}"),
        }
        assert_eq!(
            members.peer_states()[&asker_node],
            crate::facts::PeerState::IneligibleCatchingUp,
            "the requester's block was recorded"
        );
        assert!(members.unconfirmed_peers(crate::facts::OwnerClass::Ttl).is_empty());
    }

    /// A peer has read this member's block only when a frame of its own says so:
    /// an echo naming this member's boot and a generation at least the one that set
    /// the bit. A reply that went out, with or without the peer reading it, confirms
    /// nothing (ADR-213, A1).
    #[tokio::test]
    async fn the_serve_side_confirms_on_an_echo_and_never_because_a_frame_was_written() {
        use crate::facts::{Facts, OwnerClass, Yielding};
        use crate::protocol::Echo;
        const SECRET: &str = "a-confirm-test-secret";
        const BINDING: &[u8] = b"a-confirm-test-binding";
        const BOOT: [u8; 16] = [5; 16];

        // One connection: what it asks, and whether it stays to read the answer.
        async fn confirmed(echo: Option<Echo>, reads_the_answer: bool) -> bool {
            let dir = tempfile::tempdir().unwrap();
            let served = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
            let asker_dir = tempfile::tempdir().unwrap();
            let asker = Engine::open(&asker_dir.path().join("kimmy.redb")).unwrap();
            let members = Members::default();
            let asker_node = asker.node_id();
            members.insert_for_test("127.0.0.1:7001".parse().unwrap(), asker_node);
            // A member that yields ttl, so there is a block to confirm.
            members.set_facts_source(Arc::new(|| Facts {
                boot: BOOT.to_vec(),
                yielding: Yielding { ttl: true, ..Yielding::default() },
                ..Facts::default()
            }));
            let (_, generation) = members.local_facts().unwrap();
            let echo =
                echo.map(|echo| Echo { generation: echo.generation.max(generation), ..echo });
            let (mut ours, far) = tokio::io::duplex(MAX_FRAME);
            let serving = async {
                let _ = serve_peer(
                    &served,
                    far,
                    SECRET,
                    BINDING,
                    None,
                    ServeBudgets::serving(),
                    Some(&members),
                )
                .await;
            };
            let asking = async {
                open_handshake(&asker, &mut ours, SECRET, BINDING).await.unwrap();
                let asks = Message::AskVersions {
                    facts: Some(Arc::new(Facts::default())),
                    facts_gen: Some(1),
                    echo,
                };
                write_frame(&mut ours, &asks).await.unwrap();
                if reads_the_answer {
                    let _ = read_frame(&mut ours).await.unwrap();
                }
                drop(ours);
            };
            tokio::join!(serving, asking);
            members.unconfirmed_peers(OwnerClass::Ttl).is_empty()
        }

        let mine = Echo { boot: BOOT.to_vec(), generation: 0 };
        assert!(confirmed(Some(mine.clone()), true).await, "an echo of this boot confirms");
        assert!(
            !confirmed(None, true).await,
            "a requester that sent a block and read the answer, and echoed nothing, confirms \
             nothing: a 0.43 peer never does"
        );
        assert!(
            !confirmed(Some(Echo { boot: vec![6; 16], generation: 500 }), true).await,
            "an echo of another boot confirms nothing, however high its generation"
        );
        assert!(
            !confirmed(Some(Echo { boot: Vec::new(), generation: 500 }), true).await,
            "an empty echo says the peer holds nothing"
        );
        assert!(
            confirmed(Some(mine), false).await,
            "the echo is on the request: it confirms whether or not the reply is read"
        );
    }

    /// The requester sends its own block with `AskVersions` and keeps the one
    /// the answer carries, for the loop to hand to `Members`; an answer without
    /// one leaves nothing.
    #[tokio::test]
    async fn the_sync_arm_sends_its_block_and_keeps_the_answer() {
        use crate::facts::Facts;
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let sent = Facts { boot: vec![6; 16], ..Facts::default() };
        let answered = Facts { boot: vec![7; 16], embeddings_disabled: true, ..Facts::default() };
        let vector = engine.version_vector().unwrap();

        async fn peer(mut stream: tokio::io::DuplexStream, answer: Message, expect: Option<Facts>) {
            match read_frame(&mut stream).await.unwrap() {
                Message::AskVersions { facts, .. } => {
                    assert_eq!(facts.as_deref(), expect.as_ref());
                }
                other => panic!("{other:?}"),
            }
            write_frame(&mut stream, &answer).await.unwrap();
            // The round then asks for nothing it lacks: it ends at the check or
            // at the close; either way this side is done.
        }

        let mut stalls = PeerStalls::new();
        stalls.set_local_facts(Some(Arc::new(sent.clone())), Some(3));
        let (ours, theirs) = tokio::io::duplex(MAX_FRAME);
        let answer = Message::Vectors {
            servable: vector.clone(),
            witnessed: vector.clone(),
            facts: Some(Arc::new(answered.clone())),
            facts_gen: Some(8),
            echo: None,
            replay_from: None,
            newest_epochs: Vec::new(),
        };
        let far = tokio::spawn(peer(theirs, answer, Some(sent)));
        let _ = sync_over(&engine, ours, addr, node(9), None, &mut stalls).await;
        far.await.unwrap();
        let read = stalls.take_facts_read();
        assert_eq!(read.len(), 1);
        assert_eq!(
            (read[0].node, &*read[0].facts, read[0].generation),
            (node(9), &answered, Some(8))
        );
        assert!(read[0].decoded_seq > 0, "stamped as it decoded");
        assert_eq!(stalls.take_echoes_read(), vec![(node(9), None)], "the reply carried no echo");
        assert!(stalls.take_facts_read().is_empty(), "taken once");

        stalls.set_local_facts(None, None);
        let (ours, theirs) = tokio::io::duplex(MAX_FRAME);
        let bare = Message::Vectors {
            servable: vector.clone(),
            witnessed: vector,
            facts: None,
            facts_gen: None,
            echo: None,
            replay_from: None,
            newest_epochs: Vec::new(),
        };
        let far = tokio::spawn(peer(theirs, bare, None));
        let _ = sync_over(&engine, ours, addr, node(9), None, &mut stalls).await;
        far.await.unwrap();
        assert!(stalls.take_facts_read().is_empty(), "an answer with no block leaves none");
    }

    /// A round that fails after the peer's vectors arrived still leaves them
    /// for the lag gauge (ADR-175's addendum): a peer whose every round
    /// fails, as in round 0430, counts towards the lag rather than vanishing
    /// from it.
    #[tokio::test]
    async fn a_round_that_fails_after_the_vectors_still_records_them() {
        use tokio::io::DuplexStream;
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let addr: SocketAddr = "127.0.0.1:2".parse().unwrap();
        let mut ahead = VersionVector::new();
        ahead.insert(kimmy_core::Origin::new(node(7), kimmy_core::Epoch::ZERO), Hlc::new(5_000, 0));

        async fn fake_peer(mut stream: DuplexStream, servable: VersionVector) {
            match read_frame(&mut stream).await.unwrap() {
                Message::AskVersions { .. } => {}
                other => panic!("the round opens by asking for both vectors, got {other:?}"),
            }
            let answer = Message::Vectors {
                servable: servable.clone(),
                witnessed: servable,
                facts: None,
                facts_gen: None,
                echo: None,
                replay_from: None,
                newest_epochs: Vec::new(),
            };
            write_frame(&mut stream, &answer).await.unwrap();
            // Asked for entries, it hangs up: the round fails here.
            let _ = read_frame(&mut stream).await;
        }
        let (ours, theirs) = tokio::io::duplex(MAX_FRAME);
        let peer = tokio::spawn(fake_peer(theirs, ahead.clone()));
        let mut stalls = PeerStalls::new();
        let failed = sync_over(&engine, ours, addr, node(7), None, &mut stalls).await;
        peer.await.unwrap();
        assert!(failed.is_err(), "the round failed: {failed:?}");
        assert_eq!(stalls.take_vectors_read(), [(addr, ahead)], "its vectors are kept");
        assert!(stalls.take_vectors_read().is_empty(), "taken once");
    }

    /// ADR-148 at the wire: a peer whose window carries entries above the
    /// vector it advertised for their origin. The receiver applies nothing
    /// above that vector, witnesses exactly what the vector promised, and
    /// still runs the divergence check, because the tail it needs is the one
    /// the peer announced and a deferred entry lies past it. What it never
    /// does is what it did: observe the entries and claim everything of
    /// that origin below them.
    #[tokio::test]
    async fn entries_above_the_advertised_vector_are_neither_applied_nor_witnessed() {
        use tokio::io::DuplexStream;

        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let orders = engine.create_collection("shop", "orders").unwrap();
        let origin = node(3);
        let advertised = Hlc::new(5_000, 0);
        let mut theirs = VersionVector::new();
        theirs.insert(kimmy_core::Origin::new(origin, kimmy_core::Epoch::ZERO), advertised);
        let entry = |wall: u64, id: i32| OplogEntry {
            stamp: kimmy_core::Stamp::new(Hlc::new(wall, 0), origin, Epoch::ZERO),
            kind: kimmy_core::OpKind::Insert,
            collection: orders.id,
            doc_id: Some(kimmy_core::DocId::Int64(id.into())),
            body: Some(bson::serialize_to_vec(&bson::doc! { "_id": id }).unwrap()),
            meta: None,
        };
        let window = vec![entry(4_000, 1), entry(7_000, 2), entry(8_000, 3)];

        async fn fake_peer(
            mut stream: DuplexStream,
            theirs: VersionVector,
            window: Vec<OplogEntry>,
        ) {
            match read_frame(&mut stream).await.unwrap() {
                Message::AskVersions { .. } => {}
                other => panic!("expected AskVersions, got {other:?}"),
            }
            let answer = Message::Vectors {
                servable: theirs.clone(),
                witnessed: theirs,
                facts: None,
                facts_gen: None,
                echo: None,
                replay_from: None,
                newest_epochs: Vec::new(),
            };
            write_frame(&mut stream, &answer).await.unwrap();
            match read_frame(&mut stream).await.unwrap() {
                Message::AskEntries { .. } => {}
                other => panic!("expected AskEntries, got {other:?}"),
            }
            let scanned_to = window.last().unwrap().stamp.hlc;
            let entries = Message::Entries {
                entries: window,
                scanned_to,
                exhausted: true,
                passed_through: None,
            };
            write_frame(&mut stream, &entries).await.unwrap();
            // The window was taken whole up to the advertised vector, so the
            // round reached the tail the peer announced and runs the check —
            // the entries it left lie past that tail, not short of it.
            match read_frame(&mut stream).await.unwrap() {
                Message::AskDivergence { .. } => {}
                other => panic!("expected AskDivergence, got {other:?}"),
            }
            let answer = Message::Divergence {
                collections: Vec::new(),
                probe_count: None,
                incarnations: Vec::new(),
                digests: None,
                digest_busy: false,
                definitions: None,
                register: None,
            };
            write_frame(&mut stream, &answer).await.unwrap();
        }

        let (ours, peer_end) = tokio::io::duplex(MAX_FRAME);
        let peer = tokio::spawn(fake_peer(peer_end, theirs.clone(), window));
        let mut stalls = PeerStalls::new();
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let outcome = sync_over(&engine, ours, addr, node(9), None, &mut stalls).await.unwrap();
        peer.await.unwrap();

        assert_eq!(outcome.applied, 1, "the entry the vector covered: {outcome:?}");
        assert_eq!(outcome.deferred, 2, "the two above it were left: {outcome:?}");
        assert!(outcome.exhausted, "the window was taken whole up to the advertised vector");
        assert_eq!(
            outcome.divergent,
            Some(std::collections::BTreeSet::new()),
            "so the check ran on a round that deferred: {outcome:?}"
        );
        assert_eq!(engine.count(&orders, kimmy_storage::WalkScope::Request).unwrap(), 1);
        let mine = engine.witnessed_vector().unwrap();
        assert_eq!(
            mine.get(kimmy_core::Origin::new(origin, kimmy_core::Epoch::ZERO)),
            advertised,
            "witnessed exactly what was advertised"
        );
        assert_eq!(mine.behind(&theirs), None);
        // The peer advertises them next round, and this node asks from its
        // own position, below them.
        let mut later = VersionVector::new();
        later.insert(kimmy_core::Origin::new(origin, kimmy_core::Epoch::ZERO), Hlc::new(8_000, 0));
        assert_eq!(mine.behind(&later), Some(advertised));
    }

    /// A planned replay (ADR-148) asks from the floor it was planned with,
    /// judged by the threshold rather than the vector, though the position
    /// says there is nothing to pull; it continues from where a truncated
    /// window ended and finishes on an exhausted one, after which the round
    /// is an ordinary round again.
    #[tokio::test]
    async fn a_replay_stopped_at_a_creation_waiting_for_a_purge_resumes_before_it() {
        // A replay's window that stops at a creation waiting for this node's
        // drop purger (ADR-189) took nothing from the stop on, so the next
        // round asks from the last entry before the stop, not from the end of
        // the window, which would skip the creation and the entry after it.
        use tokio::io::DuplexStream;

        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let orders = engine.create_collection("shop", "orders").unwrap();
        let old = engine.create_collection("shop", "gone").unwrap();
        engine.insert(&old, bson::doc! { "_id": 1 }).unwrap();
        engine.drop_collection("shop", "gone").unwrap();
        let origin = node(3);
        // Later than the local drop, so the creation is one and not history.
        let base = kimmy_storage::physical_now_ms() + 60_000;
        let mut theirs = VersionVector::new();
        theirs.insert(
            kimmy_core::Origin::new(origin, kimmy_core::Epoch::ZERO),
            Hlc::new(base + 9_000, 0),
        );
        engine.absorb_witnessed(&theirs).unwrap();
        let insert = |wall: u64, id: i32| OplogEntry {
            stamp: kimmy_core::Stamp::new(Hlc::new(wall, 0), origin, Epoch::ZERO),
            kind: kimmy_core::OpKind::Insert,
            collection: orders.id,
            doc_id: Some(kimmy_core::DocId::Int64(id.into())),
            body: Some(bson::serialize_to_vec(&bson::doc! { "_id": id }).unwrap()),
            meta: None,
        };
        let create = OplogEntry {
            stamp: kimmy_core::Stamp::new(Hlc::new(base + 3_000, 0), origin, Epoch::ZERO),
            kind: kimmy_core::OpKind::CreateCollection,
            collection: CollectionId::derive("shop", "gone"),
            doc_id: None,
            body: Some(
                bson::serialize_to_vec(&kimmy_core::CollectionCreate {
                    db: "shop".into(),
                    name: "gone".into(),
                    merge_policy: kimmy_core::MergePolicy::Document,
                    validator: None,
                    join_retention_ms: None,
                    loss_limits: None,
                    stage: None,
                    indexes: Vec::new(),
                    validator_changed: None,
                    append_only: false,
                })
                .unwrap(),
            ),
            meta: None,
        };
        let window = vec![insert(base + 2_000, 1), create, insert(base + 4_000, 2)];

        async fn fake_peer(
            mut stream: DuplexStream,
            theirs: VersionVector,
            expect_from: Hlc,
            window: Vec<OplogEntry>,
        ) {
            assert!(matches!(read_frame(&mut stream).await.unwrap(), Message::AskVersions { .. }));
            let answer = Message::Vectors {
                servable: theirs.clone(),
                witnessed: theirs,
                facts: None,
                facts_gen: None,
                echo: None,
                replay_from: None,
                newest_epochs: Vec::new(),
            };
            write_frame(&mut stream, &answer).await.unwrap();
            match read_frame(&mut stream).await.unwrap() {
                Message::AskEntries { from, .. } => assert_eq!(from, expect_from),
                other => panic!("expected AskEntries, got {other:?}"),
            }
            let scanned_to = window.last().unwrap().stamp.hlc;
            let entries = Message::Entries {
                entries: window,
                scanned_to,
                exhausted: false,
                passed_through: None,
            };
            write_frame(&mut stream, &entries).await.unwrap();
        }

        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let mut stalls = PeerStalls::new();
        let floor = Hlc::new(base + 1_000, 0);
        assert!(stalls.plan_repair(node(9), orders.id, Repair::Replay { from: floor }));

        let (ours, peer_end) = tokio::io::duplex(MAX_FRAME);
        let peer = tokio::spawn(fake_peer(peer_end, theirs.clone(), floor, window.clone()));
        let outcome = sync_over(&engine, ours, addr, node(9), None, &mut stalls).await.unwrap();
        peer.await.unwrap();
        assert_eq!(outcome.purge_pending, 1, "{outcome:?}");
        assert_eq!(outcome.applied, 1, "only the entry before the stop: {outcome:?}");
        assert!(outcome.unknown.is_none(), "no snapshot planned: {outcome:?}");

        // The next round asks from the entry before the stop, and so does each until the purge is done: the replay waits,
        // which is no stall.
        let resume = Hlc::new(base + 2_000, 0);
        for round in 1..=2 * REPAIR_ATTEMPTS {
            let (ours, peer_end) = tokio::io::duplex(MAX_FRAME);
            let peer = tokio::spawn(fake_peer(peer_end, theirs.clone(), resume, window.clone()));
            let outcome = sync_over(&engine, ours, addr, node(9), None, &mut stalls).await.unwrap();
            peer.await.unwrap();
            assert_eq!(outcome.purge_pending, 1, "round {round}: {outcome:?}");
            assert!(stalls.repairing(node(9)), "round {round}: a waiting replay is kept");
        }
        engine.finish_purges_now().unwrap();
        let (ours, peer_end) = tokio::io::duplex(MAX_FRAME);
        let peer = tokio::spawn(fake_peer(peer_end, theirs.clone(), resume, window));
        let outcome = sync_over(&engine, ours, addr, node(9), None, &mut stalls).await.unwrap();
        peer.await.unwrap();
        assert_eq!(outcome.purge_pending, 0, "{outcome:?}");
        assert!(engine.get_collection("shop", "gone").is_ok(), "the creation applied");
    }

    /// A count repair is a replay of the collection's history (ADR-148). A peer that
    /// cannot serve it (it holds that history only as a snapshot's state, ADR-224, or the
    /// collection's creation has left its oplog) answers `BeyondHorizon`, and the repair
    /// falls back to the peer's snapshot of **that collection**, as a repair's snapshot is
    /// scoped (ADR-152): it used to pull the whole database, and to mark this member
    /// catching up, which it is not, for a repair of one collection.
    #[tokio::test]
    async fn a_refused_count_replay_pulls_the_collections_snapshot_and_marks_nothing() {
        use tokio::io::DuplexStream;

        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let orders = engine.create_collection("shop", "orders").unwrap();
        let origin = node(3);
        let theirs = vector(&[(origin, 9_000)]);
        // What a count repair is for lies below this member's position, and the pull before it has nothing to ask for.
        engine.absorb_witnessed(&theirs).unwrap();

        async fn fake_peer(
            mut stream: DuplexStream,
            theirs: VersionVector,
            orders: CollectionId,
            page: SnapshotPage,
        ) {
            match read_frame(&mut stream).await.unwrap() {
                Message::AskVersions { .. } => {}
                other => panic!("expected AskVersions, got {other:?}"),
            }
            let answer = Message::Vectors {
                servable: theirs.clone(),
                witnessed: theirs,
                facts: None,
                facts_gen: None,
                echo: None,
                replay_from: None,
                newest_epochs: Vec::new(),
            };
            write_frame(&mut stream, &answer).await.unwrap();
            match read_frame(&mut stream).await.unwrap() {
                Message::AskEntries { .. } => {}
                other => panic!("expected AskEntries, got {other:?}"),
            }
            write_frame(&mut stream, &Message::BeyondHorizon {}).await.unwrap();
            match read_frame(&mut stream).await.unwrap() {
                Message::AskSnapshot { after: None, collection } => {
                    assert_eq!(collection, Some(orders), "the repair's own collection")
                }
                other => panic!("expected AskSnapshot, got {other:?}"),
            }
            write_frame(&mut stream, &Message::Snapshot(Box::new(page))).await.unwrap();
            if let Ok(Message::AskDivergence { .. }) = read_frame(&mut stream).await {
                let divergence = Message::Divergence {
                    collections: Vec::new(),
                    probe_count: None,
                    incarnations: Vec::new(),
                    digests: None,
                    digest_busy: false,
                    definitions: None,
                    register: None,
                };
                let _ = write_frame(&mut stream, &divergence).await;
            }
        }

        let marker_dir = tempfile::tempdir().unwrap();
        let catch_up = crate::catchup::CatchUp::open(marker_dir.path(), Duration::from_secs(120));
        assert!(catch_up.marker().is_none(), "premise: not catching up");
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let mut stalls = PeerStalls::new();
        stalls.set_catch_up(Some(Arc::clone(&catch_up)));
        assert!(stalls.plan_repair(
            node(9),
            orders.id,
            Repair::Replay { from: Hlc::new(1_000, 0) }
        ));

        let (ours, peer_end) = tokio::io::duplex(MAX_FRAME);
        let page = snapshot_page(origin, &[2_000], None, theirs.clone(), true);
        let peer = tokio::spawn(fake_peer(peer_end, theirs, orders.id, page));
        let outcome = sync_over(&engine, ours, addr, node(9), None, &mut stalls).await.unwrap();
        peer.await.unwrap();
        assert!(outcome.repairing, "{outcome:?}");
        assert!(catch_up.marker().is_none(), "a repair of one collection marks nothing");
        assert!(!stalls.repairing(node(9)), "the snapshot finished the repair");
    }

    /// And that snapshot, cut short a page a round, advances the repair it serves, so
    /// the repair is not abandoned after `REPAIR_ATTEMPTS` rounds that each landed a page
    /// of it: it resumes from its cursor until it completes.
    #[tokio::test]
    async fn a_refused_count_replays_snapshot_resumes_until_it_completes() {
        use tokio::io::DuplexStream;

        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let orders = engine.create_collection("shop", "orders").unwrap();
        let origin = node(3);
        let theirs = vector(&[(origin, 9_000)]);
        // What a count repair is for lies below this member's position, and the pull before it has nothing to ask for.
        engine.absorb_witnessed(&theirs).unwrap();

        async fn fake_peer(
            mut stream: DuplexStream,
            theirs: VersionVector,
            orders: CollectionId,
            expect_after: Option<kimmy_storage::SnapshotCursor>,
            page: SnapshotPage,
        ) {
            let _ = read_frame(&mut stream).await.unwrap();
            let answer = Message::Vectors {
                servable: theirs.clone(),
                witnessed: theirs,
                facts: None,
                facts_gen: None,
                echo: None,
                replay_from: None,
                newest_epochs: Vec::new(),
            };
            write_frame(&mut stream, &answer).await.unwrap();
            match read_frame(&mut stream).await.unwrap() {
                Message::AskEntries { .. } => {}
                other => panic!("expected AskEntries, got {other:?}"),
            }
            write_frame(&mut stream, &Message::BeyondHorizon {}).await.unwrap();
            match read_frame(&mut stream).await.unwrap() {
                Message::AskSnapshot { after, collection } => {
                    assert_eq!(collection, Some(orders), "the repair's own collection");
                    assert_eq!(after, expect_after, "resumed from its cursor");
                }
                other => panic!("expected AskSnapshot, got {other:?}"),
            }
            write_frame(&mut stream, &Message::Snapshot(Box::new(page))).await.unwrap();
            if let Ok(Message::AskDivergence { .. }) = read_frame(&mut stream).await {
                let divergence = Message::Divergence {
                    collections: Vec::new(),
                    probe_count: None,
                    incarnations: Vec::new(),
                    digests: None,
                    digest_busy: false,
                    definitions: None,
                    register: None,
                };
                let _ = write_frame(&mut stream, &divergence).await;
            }
        }

        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(
            node(9),
            orders.id,
            Repair::Replay { from: Hlc::new(1_000, 0) }
        ));
        let pages = u64::from(REPAIR_ATTEMPTS) + 1;
        let mut after = None;
        for n in 0..pages {
            let wall = 1_000 * (n + 1);
            let next = (n + 1 < pages).then(|| cursor(wall));
            let page = snapshot_page(origin, &[wall], next.clone(), theirs.clone(), n == 0);
            let (mut ours, peer_end) = tokio::io::duplex(MAX_FRAME);
            let peer =
                tokio::spawn(fake_peer(peer_end, theirs.clone(), orders.id, after.clone(), page));
            let clock = RoundClock::default();
            sync_round(&engine, &mut ours, addr, node(9), None, &mut stalls, spent(), &clock)
                .await
                .unwrap();
            drop(ours);
            peer.await.unwrap();
            after = next;
        }
        assert!(!stalls.repairing(node(9)), "the snapshot completed and finished the repair");
    }

    #[tokio::test]
    async fn a_planned_replay_asks_below_the_position_until_the_tail_is_reached() {
        use tokio::io::DuplexStream;

        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let orders = engine.create_collection("shop", "orders").unwrap();
        let origin = node(3);
        let mut theirs = VersionVector::new();
        theirs.insert(kimmy_core::Origin::new(origin, kimmy_core::Epoch::ZERO), Hlc::new(9_000, 0));
        // The hole: the position claims the origin through 9_000 while
        // nothing of it was ever applied.
        engine.absorb_witnessed(&theirs).unwrap();
        let entry = |wall: u64, id: i32| OplogEntry {
            stamp: kimmy_core::Stamp::new(Hlc::new(wall, 0), origin, Epoch::ZERO),
            kind: kimmy_core::OpKind::Insert,
            collection: orders.id,
            doc_id: Some(kimmy_core::DocId::Int64(id.into())),
            body: Some(bson::serialize_to_vec(&bson::doc! { "_id": id }).unwrap()),
            meta: None,
        };

        /// One round of the peer's side: answer the vectors, expect
        /// `AskEntries` from `expect_from` with no vector, serve `window`.
        async fn fake_peer(
            mut stream: DuplexStream,
            theirs: VersionVector,
            expect_from: Hlc,
            window: Vec<OplogEntry>,
            exhausted: bool,
        ) {
            match read_frame(&mut stream).await.unwrap() {
                Message::AskVersions { .. } => {}
                other => panic!("expected AskVersions, got {other:?}"),
            }
            let answer = Message::Vectors {
                servable: theirs.clone(),
                witnessed: theirs,
                facts: None,
                facts_gen: None,
                echo: None,
                replay_from: None,
                newest_epochs: Vec::new(),
            };
            write_frame(&mut stream, &answer).await.unwrap();
            match read_frame(&mut stream).await.unwrap() {
                Message::AskEntries { from, held, .. } => {
                    assert_eq!(from, expect_from, "a replay asks from its floor");
                    assert_eq!(held, None, "and is judged by the threshold, not the vector");
                }
                other => panic!("expected AskEntries, got {other:?}"),
            }
            let scanned_to = window.last().unwrap().stamp.hlc;
            let entries =
                Message::Entries { entries: window, scanned_to, exhausted, passed_through: None };
            write_frame(&mut stream, &entries).await.unwrap();
            if exhausted {
                match read_frame(&mut stream).await.unwrap() {
                    Message::AskDivergence { .. } => {}
                    other => panic!("the tail was reached, so the check follows, got {other:?}"),
                }
                let divergence = Message::Divergence {
                    collections: Vec::new(),
                    probe_count: None,
                    incarnations: Vec::new(),
                    digests: None,
                    digest_busy: false,
                    definitions: None,
                    register: None,
                };
                write_frame(&mut stream, &divergence).await.unwrap();
            }
        }

        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(
            node(9),
            orders.id,
            Repair::Replay { from: Hlc::new(1_000, 0) }
        ));
        assert!(!stalls.plan_repair(node(9), orders.id, Repair::Snapshot), "one per collection");

        // Round one: a truncated window from the floor.
        let (ours, peer_end) = tokio::io::duplex(MAX_FRAME);
        let window = vec![entry(2_000, 1), entry(3_000, 2)];
        let peer =
            tokio::spawn(fake_peer(peer_end, theirs.clone(), Hlc::new(1_000, 0), window, false));
        let outcome = sync_over(&engine, ours, addr, node(9), None, &mut stalls).await.unwrap();
        peer.await.unwrap();
        assert_eq!(outcome.applied, 2, "{outcome:?}");
        assert!(outcome.repairing, "{outcome:?}");
        assert!(stalls.repairing(node(9)), "continues next round");

        // Round two: from where the window ended, to the tail.
        let (ours, peer_end) = tokio::io::duplex(MAX_FRAME);
        let window = vec![entry(3_000, 2), entry(9_000, 3)];
        let peer =
            tokio::spawn(fake_peer(peer_end, theirs.clone(), Hlc::new(3_000, 0), window, true));
        let outcome = sync_over(&engine, ours, addr, node(9), None, &mut stalls).await.unwrap();
        peer.await.unwrap();
        assert_eq!(outcome.applied, 1, "{outcome:?}");
        assert!(outcome.repairing && outcome.exhausted, "{outcome:?}");
        assert!(!stalls.repairing(node(9)), "done");
        assert_eq!(
            engine.count(&orders, kimmy_storage::WalkScope::Request).unwrap(),
            3,
            "the hole is closed"
        );
        assert!(
            !stalls.plan_repair(node(9), orders.id, Repair::Snapshot),
            "not repaired again until the finding clears or the cooldown passes"
        );
        let mut still = BTreeSet::new();
        still.insert(orders.id);
        stalls.retain_repaired(node(9), &still);
        assert!(!stalls.plan_repair(node(9), orders.id, Repair::Snapshot), "still reported");
        stalls.retain_repaired(node(9), &BTreeSet::new());
        assert!(stalls.plan_repair(node(9), orders.id, Repair::Snapshot), "cleared, so again");
    }

    /// A snapshot page as a fake peer serves it: one collection, documents
    /// with `origin`'s stamps at `walls`, the cursor and the vector given.
    fn snapshot_page(
        origin: NodeId,
        walls: &[u64],
        next: Option<kimmy_storage::SnapshotCursor>,
        versions: VersionVector,
        first: bool,
    ) -> SnapshotPage {
        let collection = CollectionId::derive("shop", "orders");
        let collections = if first {
            vec![kimmy_storage::CollectionState {
                db: "shop".into(),
                name: "orders".into(),
                indexes: Vec::new(),
                vector: None,
                // The incarnation the sender holds, older than every
                // document it carries, as a real sender's would be.
                created: Hlc::ZERO,
                vector_changed: None,
                incarnation_floor: None,
                definition_floor: None,
                stage: None,
                validator: None,
                validator_changed: None,
                summary: None,
                summary_changed: None,
                merge_policy: kimmy_core::MergePolicy::Document,
                merge_policy_at: None,
                join_retention_ms: None,
                loss_limits: None,
                append_only: false,
            }]
        } else {
            Vec::new()
        };
        let documents = walls
            .iter()
            .map(|&wall| kimmy_storage::SnapshotDoc {
                collection,
                id: kimmy_core::DocId::Int64(wall as i64),
                stamp: kimmy_core::Stamp::new(Hlc::new(wall, 0), origin, Epoch::ZERO),
                body: Some(bson::serialize_to_vec(&bson::doc! { "_id": wall as i64 }).unwrap()),
                meta: None,
            })
            .collect();
        SnapshotPage {
            collections,
            documents,
            next,
            versions,
            dropped: None,
            dropped_collections: Vec::new(),
            dropped_indexes: Vec::new(),
            tombstone_horizon: None,
            register: None,
            carried: Vec::new(),
            dropped_database: None,
            deleted_documents: Vec::new(),
            register_answer: None,
        }
    }

    fn cursor(after: u64) -> kimmy_storage::SnapshotCursor {
        kimmy_storage::SnapshotCursor {
            collection: CollectionId::derive("shop", "orders"),
            after_key: after.to_be_bytes().to_vec(),
            until_key: None,
            carry: kimmy_storage::Carry::Done,
        }
    }

    /// A deadline a snapshot pull has already passed, and one it never
    /// reaches within a test.
    fn spent() -> Instant {
        Instant::now() - Duration::from_secs(1)
    }
    fn ample() -> Instant {
        Instant::now() + Duration::from_secs(600)
    }

    /// ADR-152 on the horizon path, over the wire. A whole-database snapshot
    /// whose round budget is spent after one page leaves that page applied
    /// and its cursor with the `PeerStalls`; the next round asks for the
    /// page after it, not page one, and the coverage adopted when the final
    /// page lands is the vector served with the *first* page — the peer's
    /// later vector, served with the last page, is not covered, so the next
    /// round still asks for what the peer wrote in between. Nothing is
    /// witnessed before the end: the pages' documents move no vector.
    #[tokio::test]
    async fn a_snapshot_cut_short_resumes_from_its_cursor_and_grants_the_first_pages_vector() {
        use tokio::io::DuplexStream;

        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let origin = node(3);
        let first_vector = vector(&[(origin, 3_000)]);
        let last_vector = vector(&[(origin, 9_000)]);
        let their_node = node(9);
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();

        /// One round of the peer's side: vectors, `BeyondHorizon` to the
        /// pull, then the snapshot pages it is asked for, in order, each
        /// asked for from the cursor expected.
        async fn fake_peer(
            mut stream: DuplexStream,
            theirs: VersionVector,
            pages: Vec<(Option<kimmy_storage::SnapshotCursor>, SnapshotPage)>,
            then_check: bool,
        ) {
            match read_frame(&mut stream).await.unwrap() {
                Message::AskVersions { .. } => {}
                other => panic!("expected AskVersions, got {other:?}"),
            }
            let answer = Message::Vectors {
                servable: theirs.clone(),
                witnessed: theirs,
                facts: None,
                facts_gen: None,
                echo: None,
                replay_from: None,
                newest_epochs: Vec::new(),
            };
            write_frame(&mut stream, &answer).await.unwrap();
            match read_frame(&mut stream).await.unwrap() {
                Message::AskEntries { .. } => {}
                other => panic!("expected AskEntries, got {other:?}"),
            }
            write_frame(&mut stream, &Message::BeyondHorizon {}).await.unwrap();
            for (expect_after, page) in pages {
                match read_frame(&mut stream).await.unwrap() {
                    Message::AskSnapshot { after, collection: None } => {
                        assert_eq!(after, expect_after, "asked from where the last page ended");
                    }
                    other => panic!("expected a whole-database AskSnapshot, got {other:?}"),
                }
                write_frame(&mut stream, &Message::Snapshot(Box::new(page))).await.unwrap();
            }
            if then_check {
                match read_frame(&mut stream).await.unwrap() {
                    Message::AskDivergence { .. } => {}
                    other => panic!("a completed snapshot reached the tail, got {other:?}"),
                }
                let divergence = Message::Divergence {
                    collections: Vec::new(),
                    probe_count: None,
                    incarnations: Vec::new(),
                    digests: None,
                    digest_busy: false,
                    definitions: None,
                    register: None,
                };
                write_frame(&mut stream, &divergence).await.unwrap();
            }
            // Nothing more must be asked: the round's budget is spent, or
            // the round is over.
            assert!(
                matches!(read_frame(&mut stream).await, Err(ProtocolError::Closed)),
                "the requester asked for more than the round allowed"
            );
        }

        let mut stalls = PeerStalls::new();
        let orders = CollectionId::derive("shop", "orders");

        // Round one: budget already spent, so one page and no more.
        let (ours, peer_end) = tokio::io::duplex(MAX_FRAME);
        let page1 =
            snapshot_page(origin, &[1_000, 2_000], Some(cursor(2_000)), first_vector.clone(), true);
        let peer =
            tokio::spawn(fake_peer(peer_end, last_vector.clone(), vec![(None, page1)], false));
        let mut ours = ours;
        let outcome = sync_round(
            &engine,
            &mut ours,
            addr,
            their_node,
            None,
            &mut stalls,
            spent(),
            &RoundClock::default(),
        )
        .await
        .unwrap();
        drop(ours);
        peer.await.unwrap();
        assert_eq!(outcome.applied, 2, "the page landed: {outcome:?}");
        assert!(!outcome.exhausted, "left to resume is not the tail: {outcome:?}");
        assert!(
            stalls.snapshot_resumes(their_node, None, kimmy_storage::SnapshotPolicy::All),
            "the cursor is kept"
        );
        assert_eq!(stalls.snapshots[&their_node].after(), Some(&cursor(2_000)));
        // The catching-up marker waits it out (ADR-202): a whole-database cursor
        // that is not complete, for a peer that is still a member, and for no
        // other.
        assert!(stalls.snapshot_pending(None), "a whole-database snapshot is under way");
        let members: std::collections::BTreeSet<NodeId> = [their_node].into();
        assert!(stalls.snapshot_pending(Some(&members)));
        let departed: std::collections::BTreeSet<NodeId> = [node(4)].into();
        assert!(
            !stalls.snapshot_pending(Some(&departed)),
            "a departed peer's cursor cannot hold this member"
        );
        let meta = engine.collection_by_id(orders).unwrap().expect("the definition arrived");
        assert_eq!(engine.count(&meta, kimmy_storage::WalkScope::Request).unwrap(), 2);
        assert_eq!(
            engine
                .witnessed_vector()
                .unwrap()
                .get(kimmy_core::Origin::new(origin, kimmy_core::Epoch::ZERO)),
            Hlc::ZERO,
            "nothing is witnessed until the snapshot completes"
        );

        // Round two: from the cursor, with the budget intact, to the end.
        // The peer has written on: the final page's vector is higher.
        let (ours, peer_end) = tokio::io::duplex(MAX_FRAME);
        let page2 =
            snapshot_page(origin, &[4_000], Some(cursor(4_000)), last_vector.clone(), false);
        let page3 = snapshot_page(origin, &[9_000], None, last_vector.clone(), false);
        let peer = tokio::spawn(fake_peer(
            peer_end,
            last_vector.clone(),
            vec![(Some(cursor(2_000)), page2), (Some(cursor(4_000)), page3)],
            true,
        ));
        let mut ours = ours;
        let outcome = sync_round(
            &engine,
            &mut ours,
            addr,
            their_node,
            None,
            &mut stalls,
            ample(),
            &RoundClock::default(),
        )
        .await
        .unwrap();
        drop(ours);
        peer.await.unwrap();
        assert_eq!(outcome.applied, 2, "{outcome:?}");
        assert!(outcome.exhausted, "a completed snapshot is the tail: {outcome:?}");
        assert!(outcome.divergent.is_some(), "so the check ran: {outcome:?}");
        assert!(
            !stalls.snapshot_resumes(their_node, None, kimmy_storage::SnapshotPolicy::All),
            "nothing left to resume"
        );
        assert!(!stalls.snapshot_pending(None), "a completed snapshot holds nothing");
        assert_eq!(
            engine.count(&meta, kimmy_storage::WalkScope::Request).unwrap(),
            4,
            "every page, each exactly once"
        );
        let mine = engine.witnessed_vector().unwrap();
        assert!(mine.covers(&first_vector), "the first page's vector is adopted: {mine:?}");
        assert!(
            !mine.covers(&last_vector),
            "not the last page's: what the peer wrote behind the cursor since is still asked \
             for — {mine:?}"
        );
        assert_eq!(mine.behind(&last_vector), Some(Hlc::new(3_000, 0)));
    }

    /// A join whose last page the receiver refused (the sender buried a stage after the first page read it, by an event that page's grant
    /// does not cover: ADR-272, decision 9) is asked for again from page one by this loop, and ends: the restart is the
    /// pull's progress, the stage restarts it once, and the second pass completes with the newer stage whole.
    #[tokio::test]
    async fn a_join_the_last_page_restarts_asks_again_from_page_one_and_ends() {
        use kimmy_core::{CollectionBind, MergePolicy, OpKind, OplogEntry, Stamp};
        use tokio::io::DuplexStream;

        const DB: &str = "shop";
        const STAGES: [&str; 2] = ["orders.__stg.p1", "orders.__stg.p2"];
        fn open() -> (Engine, tempfile::TempDir) {
            let dir = tempfile::tempdir().unwrap();
            (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
        }
        fn window(m: &Engine, entries: &[OplogEntry]) {
            let mut theirs = VersionVector::default();
            for entry in entries {
                theirs.observe(entry.stamp);
            }
            let mine = m.witnessed_vector().unwrap();
            let end = kimmy_storage::PeerWindow {
                scanned_to: entries.last().map_or(Hlc::ZERO, |e| e.stamp.hlc),
                exhausted: true,
                passed_through: None,
                asked_partial: false,
            };
            m.apply_peer_window_into(
                &theirs,
                Some(&mine),
                entries,
                end,
                &mut SyncOutcome::default(),
            )
            .unwrap();
        }
        fn bind(by: &Engine, physical: &str, wall: u64) -> OplogEntry {
            OplogEntry {
                stamp: Stamp::new(Hlc::new(wall, 0), by.node_id(), by.epoch()),
                kind: OpKind::BindCollection,
                collection: CollectionId::derive(DB, "orders"),
                doc_id: None,
                body: Some(
                    bson::serialize_to_vec(&CollectionBind {
                        db: DB.into(),
                        name: "orders".into(),
                        physical: physical.into(),
                    })
                    .unwrap(),
                ),
                meta: None,
            }
        }
        fn served(m: &Engine) -> String {
            m.resolve(DB, "orders").unwrap().physical
        }

        // the author of two stages (six documents each) and of their bindings (a binding is valid only from its stage's creation's origin), and
        // the sender that serves the first stage
        let (a, _da) = open();
        let (sender, _ds) = open();
        let deadline = Hlc::new(kimmy_storage::physical_now_ms() + 60_000, 0);
        for (k, name) in STAGES.iter().enumerate() {
            let stage = a.create_stage(DB, name, MergePolicy::Document, deadline).unwrap();
            for i in 1..=6 {
                let id = i64::try_from(k).unwrap() * 10 + i;
                a.insert(&stage, bson::doc! { "_id": id, "v": "x".repeat(40) }).unwrap();
            }
        }
        let entries_of = |name: &str| -> Vec<OplogEntry> {
            let id = CollectionId::derive(DB, name);
            let all = a.entries_for_peer(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background);
            all.unwrap().entries.into_iter().filter(|entry| entry.collection == id).collect()
        };
        let orders = sender.create_collection(DB, "orders").unwrap();
        sender.insert(&orders, bson::doc! { "_id": 1, "v": "old" }).unwrap();
        sender.apply_batch(&entries_of(STAGES[0])).unwrap();
        let second = entries_of(STAGES[1]);
        let base = second
            .iter()
            .map(|entry| entry.stamp.hlc.wall_ms)
            .chain([
                sender.get_collection(DB, "orders").unwrap().created.wall_ms,
                kimmy_storage::physical_now_ms(),
            ])
            .max()
            .unwrap()
            + 1;
        window(&sender, &[bind(&a, STAGES[0], base)]);
        assert_eq!(served(&sender), STAGES[0], "premise: the sender serves the first stage");
        // the second swap, made by the sender's page reader before the second page of the first pass
        let swap = (second, bind(&a, STAGES[1], base + 10));
        let page_ones = std::sync::atomic::AtomicUsize::new(0);
        let made = std::sync::atomic::AtomicBool::new(false);
        sender.set_snapshot_room_for_test(Some(1_500));
        let hook = move |engine: &Engine, after: Option<&kimmy_storage::SnapshotCursor>| {
            use std::sync::atomic::Ordering::SeqCst;
            if after.is_none() {
                page_ones.fetch_add(1, SeqCst);
            } else if page_ones.load(SeqCst) == 1 && !made.swap(true, SeqCst) {
                engine.apply_batch(&swap.0).unwrap();
                window(engine, std::slice::from_ref(&swap.1));
            }
        };
        sender.set_snapshot_reader_hook_for_test(Some(std::sync::Arc::new(hook)));
        let sender = std::sync::Arc::new(sender);

        /// The peer: its vectors, `BeyondHorizon` to the entries, then the snapshot pages it is asked for, read from the sender as they
        /// are asked; what it was asked after, in order.
        async fn serving_peer(
            mut stream: DuplexStream,
            sender: std::sync::Arc<Engine>,
        ) -> Vec<Option<String>> {
            let mut asked = Vec::new();
            while let Ok(message) = read_frame(&mut stream).await {
                match message {
                    Message::AskVersions { .. } => {
                        let theirs = sender.version_vector().unwrap();
                        let answer = Message::Vectors {
                            servable: theirs.clone(),
                            witnessed: theirs,
                            facts: None,
                            facts_gen: None,
                            echo: None,
                            replay_from: None,
                            newest_epochs: Vec::new(),
                        };
                        write_frame(&mut stream, &answer).await.unwrap();
                    }
                    Message::AskEntries { .. } => {
                        write_frame(&mut stream, &Message::BeyondHorizon {}).await.unwrap();
                    }
                    Message::AskSnapshot { after, collection } => {
                        asked.push(after.as_ref().map(ToString::to_string));
                        let page = sender.snapshot_page(after, collection).unwrap();
                        write_frame(&mut stream, &Message::Snapshot(Box::new(page))).await.unwrap();
                    }
                    Message::AskDivergence { .. } => {
                        let divergence = Message::Divergence {
                            collections: Vec::new(),
                            probe_count: None,
                            incarnations: Vec::new(),
                            digests: None,
                            digest_busy: false,
                            definitions: None,
                            register: None,
                        };
                        write_frame(&mut stream, &divergence).await.unwrap();
                    }
                    other => panic!("unexpected {other:?}"),
                }
            }
            asked
        }

        let (j, _dj) = open();
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let mut stalls = PeerStalls::new();
        let (mut ours, peer_end) = tokio::io::duplex(MAX_FRAME);
        let peer = tokio::spawn(serving_peer(peer_end, sender.clone()));
        let outcome = sync_round(
            &j,
            &mut ours,
            addr,
            sender.node_id(),
            None,
            &mut stalls,
            ample(),
            &RoundClock::default(),
        )
        .await
        .unwrap();
        drop(ours);
        let asked = peer.await.unwrap();
        assert_eq!(
            asked.iter().filter(|after| after.is_none()).count(),
            2,
            "page one was asked for twice: the join restarted once: {asked:?}"
        );
        assert!(asked[0].is_none() && asked.last().unwrap().is_some(), "{asked:?}");
        assert!(
            outcome.exhausted,
            "the join completed, and the round reached the tail: {outcome:?}"
        );
        assert!(
            !stalls.snapshot_pending(None),
            "nothing is left to resume: the second pass completed"
        );
        assert_eq!(j.snapshot_join_restarts(), 1, "the restart was counted once");
        assert_eq!(served(&j), STAGES[1], "the name is served from the newer stage");
        let newer = j.get_collection(DB, STAGES[1]).unwrap();
        assert_eq!(
            j.count(&newer, kimmy_storage::WalkScope::Request).unwrap(),
            6,
            "with every document of it"
        );
    }

    /// A scoped snapshot repair whose page waits for this node's drop purger
    /// (ADR-189) waits for as many rounds as the purge takes: it is not
    /// counted as stalled, so it is not abandoned at `REPAIR_ATTEMPTS`, and
    /// its cursor is kept. Once the purge is done the same page applies.
    #[tokio::test]
    async fn a_snapshot_repair_waiting_on_a_purge_is_kept_past_the_stall_limit() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let origin = node(3);
        let theirs = vector(&[(origin, 9_000)]);
        let their_node = node(9);
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let orders = CollectionId::derive("shop", "orders");
        // This node's own earlier life of the name, dropped, its rows owed.
        let old = engine.create_collection("shop", "orders").unwrap();
        engine.insert(&old, bson::doc! { "_id": "old" }).unwrap();
        engine.drop_collection("shop", "orders").unwrap();
        assert!(engine.purge_pending(orders).unwrap());
        engine.absorb_witnessed(&theirs).unwrap();

        /// The peer's side: vectors, then the scoped snapshot, one page.
        async fn fake_peer(
            mut stream: tokio::io::DuplexStream,
            theirs: VersionVector,
            page: SnapshotPage,
        ) {
            assert!(matches!(read_frame(&mut stream).await.unwrap(), Message::AskVersions { .. }));
            let answer = Message::Vectors {
                servable: theirs.clone(),
                witnessed: theirs,
                facts: None,
                facts_gen: None,
                echo: None,
                replay_from: None,
                newest_epochs: Vec::new(),
            };
            write_frame(&mut stream, &answer).await.unwrap();
            match read_frame(&mut stream).await.unwrap() {
                Message::AskSnapshot { after, .. } => {
                    assert_eq!(after, None, "the same page again: nothing moved")
                }
                other => panic!("expected AskSnapshot, got {other:?}"),
            }
            write_frame(&mut stream, &Message::Snapshot(Box::new(page))).await.unwrap();
            let _ = read_frame(&mut stream).await;
        }

        // A later life of the name at the sender, so the page is a creation
        // here and not history.
        let created = kimmy_storage::physical_now_ms() + 60_000;
        let written = created + 1;
        let mut page =
            snapshot_page(origin, &[written], Some(cursor(written)), theirs.clone(), true);
        page.collections[0].created = Hlc::new(created, 0);

        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(their_node, orders, Repair::Snapshot));
        for round in 0..REPAIR_ATTEMPTS * 2 {
            let (mut ours, peer_end) = tokio::io::duplex(MAX_FRAME);
            let peer = tokio::spawn(fake_peer(peer_end, theirs.clone(), page.clone()));
            let outcome = sync_round(
                &engine,
                &mut ours,
                addr,
                their_node,
                None,
                &mut stalls,
                spent(),
                &RoundClock::default(),
            )
            .await
            .unwrap();
            drop(ours);
            peer.await.unwrap();
            assert_eq!(outcome.purge_pending, 1, "round {round}: {outcome:?}");
            assert_eq!(outcome.applied, 0, "round {round}: {outcome:?}");
            assert!(stalls.repairing(their_node), "round {round}: a waiting repair is kept");
        }

        engine.finish_purges_now().unwrap();
        let (mut ours, peer_end) = tokio::io::duplex(MAX_FRAME);
        let peer = tokio::spawn(fake_peer(peer_end, theirs.clone(), page));
        let outcome = sync_round(
            &engine,
            &mut ours,
            addr,
            their_node,
            None,
            &mut stalls,
            spent(),
            &RoundClock::default(),
        )
        .await
        .unwrap();
        drop(ours);
        peer.await.unwrap();
        assert_eq!(outcome.purge_pending, 0, "{outcome:?}");
        assert_eq!(outcome.applied, 1, "the page applies once the purge is done: {outcome:?}");
        assert!(engine.get_collection("shop", "orders").is_ok());
    }

    /// A peer for a scoped snapshot repair: vectors, then the one page for every ask of it, and
    /// nothing diverging where a round that completed its pull asks. Answers
    /// where each ask of the page began.
    async fn one_page_peer(
        mut stream: tokio::io::DuplexStream,
        theirs: VersionVector,
        page: SnapshotPage,
    ) -> Vec<Option<kimmy_storage::SnapshotCursor>> {
        assert!(matches!(read_frame(&mut stream).await.unwrap(), Message::AskVersions { .. }));
        let answer = Message::Vectors {
            servable: theirs.clone(),
            witnessed: theirs,
            facts: None,
            facts_gen: None,
            echo: None,
            replay_from: None,
            newest_epochs: Vec::new(),
        };
        write_frame(&mut stream, &answer).await.unwrap();
        let mut asked = Vec::new();
        loop {
            let answer = match read_frame(&mut stream).await {
                Ok(Message::AskSnapshot { after, .. }) => {
                    asked.push(after);
                    Message::Snapshot(Box::new(page.clone()))
                }
                Ok(Message::AskDivergence { .. }) => Message::Divergence {
                    collections: Vec::new(),
                    probe_count: None,
                    incarnations: Vec::new(),
                    digests: None,
                    digest_busy: false,
                    definitions: None,
                    register: None,
                },
                _ => break,
            };
            if write_frame(&mut stream, &answer).await.is_err() {
                break;
            }
        }
        asked
    }

    /// A page whose collection went while the page restored it (ADR-257) ends
    /// the pull for the round: the same page is not asked for again in that
    /// round, the pull is not complete and has not moved, and nothing is counted
    /// as a purge wait. A later round asks for the page again and completes.
    #[tokio::test]
    async fn a_snapshot_page_overtaken_ends_the_pull_for_the_round_and_a_later_round_takes_it() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let origin = node(3);
        let theirs = vector(&[(origin, 9_000)]);
        let their_node = node(9);
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let orders = CollectionId::derive("shop", "orders");
        engine.absorb_witnessed(&theirs).unwrap();

        let page = snapshot_page(origin, &[5_000], None, theirs.clone(), true);
        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(their_node, orders, Repair::Snapshot));
        engine.overtake_the_next_page_restore_for_tests();

        let (mut ours, peer_end) = tokio::io::duplex(MAX_FRAME);
        let peer = tokio::spawn(one_page_peer(peer_end, theirs.clone(), page.clone()));
        let outcome = sync_round(
            &engine,
            &mut ours,
            addr,
            their_node,
            None,
            &mut stalls,
            ample(),
            &RoundClock::default(),
        )
        .await
        .unwrap();
        drop(ours);
        let asked = peer.await.unwrap();
        assert_eq!(asked, vec![None], "CLAIM: the page is asked for once in the round");
        let stands_at = stalls
            .snapshots
            .get(&their_node)
            .map(|progress| (progress.pages(), progress.after().cloned(), progress.is_complete()));
        assert_eq!(
            (stalls.repairing(their_node), stands_at, outcome.purge_pending, outcome.applied),
            (true, Some((0, None, false)), 0, 0),
            "CLAIM: the pull is not complete and has not moved: (the repair is kept, the pull stands at its first page, \
             purge waits, documents applied): {outcome:?}"
        );

        let (mut ours, peer_end) = tokio::io::duplex(MAX_FRAME);
        let peer = tokio::spawn(one_page_peer(peer_end, theirs.clone(), page));
        let outcome = sync_round(
            &engine,
            &mut ours,
            addr,
            their_node,
            None,
            &mut stalls,
            ample(),
            &RoundClock::default(),
        )
        .await
        .unwrap();
        drop(ours);
        assert_eq!(
            peer.await.unwrap(),
            vec![None],
            "CLAIM: a later round asks for the same page, once"
        );
        assert_eq!(
            (stalls.repairing(their_node), outcome.applied),
            (false, 1),
            "CLAIM: a later round completes the pull: (the repair is kept, documents applied): {outcome:?}"
        );
        assert!(engine.get_collection("shop", "orders").is_ok());
    }

    /// A repair whose page is overtaken every round has not advanced: unlike a
    /// wait on the drop purger, it counts towards `REPAIR_ATTEMPTS` and is
    /// abandoned, so that a page which could never be taken does not hold the
    /// peer's one repair for ever.
    #[tokio::test]
    async fn a_snapshot_repair_overtaken_every_round_is_abandoned_at_the_stall_limit() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let origin = node(3);
        let theirs = vector(&[(origin, 9_000)]);
        let their_node = node(9);
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let orders = CollectionId::derive("shop", "orders");
        engine.absorb_witnessed(&theirs).unwrap();
        let page = snapshot_page(origin, &[5_000], None, theirs.clone(), true);
        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(their_node, orders, Repair::Snapshot));

        for round in 0..REPAIR_ATTEMPTS {
            engine.overtake_the_next_page_restore_for_tests();
            let (mut ours, peer_end) = tokio::io::duplex(MAX_FRAME);
            let peer = tokio::spawn(one_page_peer(peer_end, theirs.clone(), page.clone()));
            let outcome = sync_round(
                &engine,
                &mut ours,
                addr,
                their_node,
                None,
                &mut stalls,
                ample(),
                &RoundClock::default(),
            )
            .await
            .unwrap();
            drop(ours);
            assert_eq!(peer.await.unwrap(), vec![None], "round {round}: asked for the page");
            assert_eq!(outcome.applied, 0, "round {round}: {outcome:?}");
            assert!(stalls.repairing(their_node), "round {round}: still planned");
        }
        assert_eq!(
            (stalls.repair_due(their_node, false), stalls.repairing(their_node)),
            (None, false),
            "CLAIM: after the stall limit the repair is abandoned: (what is due, a repair is planned)"
        );
    }

    /// ADR-152 on the repair path. A snapshot repair asks for the one
    /// collection it was planned for, resumes from its cursor on the next
    /// round, is not abandoned while pages keep landing — one page per round
    /// for more rounds than `REPAIR_ATTEMPTS` — finishes when the final
    /// page lands, and grants no coverage on the way or at the end: the
    /// position carries the rest. Three rounds that apply nothing still
    /// abandon it.
    #[tokio::test]
    async fn a_snapshot_repair_pulls_one_collection_resumes_and_is_abandoned_only_when_nothing_lands()
     {
        use tokio::io::DuplexStream;

        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let origin = node(3);
        let theirs = vector(&[(origin, 9_000)]);
        let their_node = node(9);
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let orders = CollectionId::derive("shop", "orders");
        // The hole: the position already claims the origin, so nothing
        // says the collection is missing except the repair.
        engine.absorb_witnessed(&theirs).unwrap();

        /// One round of the peer's side of a snapshot repair: vectors, then
        /// straight to a scoped `AskSnapshot` — no `AskEntries`, the repair
        /// asks for the snapshot outright — answered with `page`; a
        /// completed page is followed by the check.
        async fn fake_peer(
            mut stream: DuplexStream,
            theirs: VersionVector,
            expect_after: Option<kimmy_storage::SnapshotCursor>,
            page: Option<SnapshotPage>,
        ) {
            match read_frame(&mut stream).await.unwrap() {
                Message::AskVersions { .. } => {}
                other => panic!("expected AskVersions, got {other:?}"),
            }
            let answer = Message::Vectors {
                servable: theirs.clone(),
                witnessed: theirs,
                facts: None,
                facts_gen: None,
                echo: None,
                replay_from: None,
                newest_epochs: Vec::new(),
            };
            write_frame(&mut stream, &answer).await.unwrap();
            // A round that fails before a page lands: the peer goes away.
            let Some(page) = page else { return };
            match read_frame(&mut stream).await.unwrap() {
                Message::AskSnapshot { after, collection } => {
                    assert_eq!(collection, Some(CollectionId::derive("shop", "orders")));
                    assert_eq!(after, expect_after, "resumed from the last page applied");
                }
                other => panic!("expected a scoped AskSnapshot, got {other:?}"),
            }
            let complete = page.next.is_none();
            write_frame(&mut stream, &Message::Snapshot(Box::new(page))).await.unwrap();
            if complete {
                match read_frame(&mut stream).await.unwrap() {
                    Message::AskDivergence { .. } => {}
                    other => panic!("expected AskDivergence, got {other:?}"),
                }
                let divergence = Message::Divergence {
                    collections: Vec::new(),
                    probe_count: None,
                    incarnations: Vec::new(),
                    digests: None,
                    digest_busy: false,
                    definitions: None,
                    register: None,
                };
                write_frame(&mut stream, &divergence).await.unwrap();
            }
            assert!(matches!(read_frame(&mut stream).await, Err(ProtocolError::Closed)));
        }

        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(their_node, orders, Repair::Snapshot));

        // More rounds than a stalled repair survives, each landing one page
        // and stopping on a spent budget.
        let rounds = REPAIR_ATTEMPTS as u64 * 2;
        for round in 0..rounds {
            let wall = 1_000 * (round + 1);
            let after = (round > 0).then(|| cursor(wall - 1_000));
            let page =
                snapshot_page(origin, &[wall], Some(cursor(wall)), theirs.clone(), round == 0);
            let (ours, peer_end) = tokio::io::duplex(MAX_FRAME);
            let peer = tokio::spawn(fake_peer(peer_end, theirs.clone(), after, Some(page)));
            let mut ours = ours;
            let outcome = sync_round(
                &engine,
                &mut ours,
                addr,
                their_node,
                None,
                &mut stalls,
                spent(),
                &RoundClock::default(),
            )
            .await
            .unwrap();
            drop(ours);
            peer.await.unwrap();
            assert_eq!(outcome.applied, 1, "round {round}: {outcome:?}");
            assert!(outcome.repairing && !outcome.exhausted, "round {round}: {outcome:?}");
            assert!(stalls.repairing(their_node), "round {round}: a moving repair is kept");
            assert!(
                stalls.snapshot_resumes(
                    their_node,
                    Some(orders),
                    kimmy_storage::SnapshotPolicy::All
                ),
                "round {round}"
            );
            assert!(
                !stalls.snapshot_pending(None),
                "round {round}: a repair's scoped snapshot never holds the catching-up marker"
            );
        }

        // The final page, with the budget intact: done, and the check runs.
        let last = snapshot_page(origin, &[9_000], None, theirs.clone(), false);
        let (ours, peer_end) = tokio::io::duplex(MAX_FRAME);
        let peer = tokio::spawn(fake_peer(
            peer_end,
            theirs.clone(),
            Some(cursor(1_000 * rounds)),
            Some(last),
        ));
        let mut ours = ours;
        let outcome = sync_round(
            &engine,
            &mut ours,
            addr,
            their_node,
            None,
            &mut stalls,
            ample(),
            &RoundClock::default(),
        )
        .await
        .unwrap();
        drop(ours);
        peer.await.unwrap();
        assert!(outcome.repairing && outcome.exhausted, "{outcome:?}");
        assert!(outcome.divergent.is_some(), "{outcome:?}");
        assert!(!stalls.repairing(their_node), "done");
        assert!(!stalls.snapshot_resumes(
            their_node,
            Some(orders),
            kimmy_storage::SnapshotPolicy::All
        ));
        let meta = engine.collection_by_id(orders).unwrap().expect("the collection arrived");
        assert_eq!(
            engine.count(&meta, kimmy_storage::WalkScope::Request).unwrap(),
            rounds + 1,
            "every page exactly once"
        );
        assert_eq!(
            engine.witnessed_vector().unwrap(),
            theirs,
            "a scoped snapshot grants nothing: the position is what it was"
        );

        // A second repair whose every round fails before a page lands is
        // abandoned after `REPAIR_ATTEMPTS` of them, snapshot or not.
        stalls.retain_repaired(their_node, &BTreeSet::new());
        assert!(stalls.plan_repair(their_node, orders, Repair::Snapshot));
        for attempt in 0..REPAIR_ATTEMPTS {
            let (ours, peer_end) = tokio::io::duplex(MAX_FRAME);
            let peer = tokio::spawn(fake_peer(peer_end, theirs.clone(), None, None));
            let mut ours = ours;
            let failed = sync_round(
                &engine,
                &mut ours,
                addr,
                their_node,
                None,
                &mut stalls,
                ample(),
                &RoundClock::default(),
            )
            .await;
            drop(ours);
            peer.await.unwrap();
            assert!(failed.is_err(), "attempt {attempt}: the peer went away");
        }
        assert_eq!(
            stalls.repair_due(their_node, false),
            None,
            "abandoned after three rounds that landed nothing"
        );
        assert!(!stalls.repairing(their_node));
    }

    /// A scoped snapshot of a vector-configured collection carries only that
    /// collection, and a page makes no shadow (ADR-178). The member used to be
    /// left configured without a shadow, which nothing healed; the page now
    /// plans a snapshot of the shadow from the same peer, which brings it at
    /// the origin's `created`, against a real `serve`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_scoped_snapshot_of_a_configured_collection_brings_its_shadow_at_the_origins_stamp() {
        const SECRET: &str = "a-shadow-repair-secret";
        let a_dir = tempfile::tempdir().unwrap();
        let a = Arc::new(Engine::open(&a_dir.path().join("kimmy.redb")).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(serve(Arc::clone(&a), listener, SECRET.into()));

        let orders = a.create_collection("shop", "orders").unwrap();
        a.configure_vectors(
            "shop",
            "orders",
            kimmy_core::VectorConfig {
                fields: vec!["text".into()],
                provider: kimmy_core::ProviderConfig::Byo {},
                dim: 4,
                metric: Default::default(),
                document_prefix: None,
                query_prefix: None,
                chunk: Default::default(),
            },
        )
        .unwrap();
        a.insert(&orders, bson::doc! { "_id": 1, "text": "hello" }).unwrap();
        let shadow_name = kimmy_core::vector_meta::shadow_name("orders");
        let origin_shadow = a.get_collection("shop", &shadow_name).unwrap();

        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        // The hole: the position already claims the origin, so only a repair
        // of the collection brings it, as a scoped snapshot.
        b.absorb_witnessed(&a.witnessed_vector().unwrap()).unwrap();
        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(a.node_id(), orders.id, Repair::Snapshot));

        for _ in 0..6 {
            sync_once_with(&b, addr, SECRET, None, &mut stalls).await.unwrap();
            if !stalls.repairing(a.node_id()) {
                break;
            }
        }
        assert!(b.get_collection("shop", "orders").unwrap().vector.is_some(), "configured");
        let shadow = b.get_collection("shop", &shadow_name).expect("and its shadow");
        assert_eq!(shadow.created, origin_shadow.created, "at the origin's stamp");
        assert!(!stalls.repairing(a.node_id()), "both repairs done");
    }

    /// The rolling-upgrade half of the tombstone rule, over the wire. A
    /// peer running a version before `incarnations` answers without the
    /// field, which arrives here as an empty one (`protocol.rs` pins that
    /// on the bytes), and so says nothing about which life of a collection
    /// it holds. For an id this node has a tombstone for, that silence is
    /// read as the incarnation this node dropped: not reported, so nothing
    /// plans a repair that would pull the buried life back from the member
    /// that has not applied the drop yet. Deliberate, and what it costs is
    /// stated on `divergence::compare`.
    ///
    /// The controls sit against the same engine and the same answer, so the
    /// rule cannot pass by quietly reporting nothing at all: a collection
    /// this node holds no tombstone for is reported from that very answer,
    /// and the same peer naming an incarnation *after* the drop is reported
    /// too — which is also what pins the field's journey from the wire into
    /// the comparison, rather than being read as absent whatever arrives.
    /// Level with the drop is the same-millisecond tie, and is the life
    /// that was dropped.
    #[tokio::test]
    async fn a_peer_that_names_no_incarnation_does_not_reopen_a_collection_dropped_here() {
        use tokio::io::DuplexStream;

        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let bench = CollectionId::derive("shop", "bench");
        let ledger = CollectionId::derive("shop", "ledger");
        engine.create_collection("shop", "bench").unwrap();
        assert!(engine.drop_collection("shop", "bench").unwrap());
        let dropped = engine.collection_dropped_at(bench).unwrap().expect("the tombstone");

        /// The peer's side: the vectors, then an answer naming both
        /// collections and whatever it knows of their incarnations.
        async fn fake_peer(
            mut stream: DuplexStream,
            theirs: VersionVector,
            incarnations: Vec<(CollectionId, Hlc)>,
        ) {
            match read_frame(&mut stream).await.unwrap() {
                Message::AskVersions { .. } => {}
                other => panic!("expected AskVersions, got {other:?}"),
            }
            let answer = Message::Vectors {
                servable: theirs.clone(),
                witnessed: theirs,
                facts: None,
                facts_gen: None,
                echo: None,
                replay_from: None,
                newest_epochs: Vec::new(),
            };
            write_frame(&mut stream, &answer).await.unwrap();
            match read_frame(&mut stream).await.unwrap() {
                Message::AskDivergence { .. } => {}
                other => panic!("expected AskDivergence, got {other:?}"),
            }
            let divergence = Message::Divergence {
                collections: vec![
                    CollectionId::derive("shop", "bench"),
                    CollectionId::derive("shop", "ledger"),
                ],
                probe_count: None,
                incarnations,
                digests: None,
                digest_busy: false,
                definitions: None,
                register: None,
            };
            write_frame(&mut stream, &divergence).await.unwrap();
            assert!(matches!(read_frame(&mut stream).await, Err(ProtocolError::Closed)));
        }

        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let their_node = node(9);
        // Nothing to pull, so the round is the check and nothing else.
        let theirs = VersionVector::new();
        let mut stalls = PeerStalls::new();

        for (incarnations, expected, what) in [
            (
                Vec::new(),
                vec![ledger],
                "a peer that names no incarnation holds the one this node dropped",
            ),
            (
                vec![(bench, dropped.hlc), (ledger, Hlc::ZERO)],
                vec![ledger],
                "an incarnation level with the drop is the life the drop ended",
            ),
            (
                vec![(bench, dropped.hlc.successor()), (ledger, Hlc::ZERO)],
                vec![bench, ledger],
                "an incarnation after the drop is a genuine recreation",
            ),
        ] {
            let (ours, peer_end) = tokio::io::duplex(MAX_FRAME);
            let peer = tokio::spawn(fake_peer(peer_end, theirs.clone(), incarnations));
            let outcome =
                sync_over(&engine, ours, addr, their_node, None, &mut stalls).await.unwrap();
            peer.await.unwrap();
            assert_eq!(
                outcome.divergent,
                Some(expected.into_iter().collect()),
                "{what}: {outcome:?}"
            );
        }
    }

    /// A repair that never completes — every round with the peer failing,
    /// or a snapshot too large to finish inside the request timeout — is
    /// abandoned after `REPAIR_ATTEMPTS` rounds that did not advance it,
    /// and takes the cooldown exactly as a completed one does. Without
    /// this it is retried on every round for the life of the process, and
    /// a full-database snapshot every five seconds is a wedge of its own.
    #[test]
    fn a_repair_that_never_advances_is_abandoned_and_takes_the_cooldown() {
        let peer = node(1);
        let collection = CollectionId(7);
        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(peer, collection, Repair::Snapshot));

        // Handed out exactly `REPAIR_ATTEMPTS` times, the number the
        // warning names.
        for attempt in 0..REPAIR_ATTEMPTS {
            assert_eq!(
                stalls.repair_due(peer, false),
                Some((collection, Repair::Snapshot)),
                "attempt {attempt}"
            );
        }
        // The round after that abandons it rather than asking again.
        assert_eq!(stalls.repair_due(peer, false), None, "abandoned");
        assert!(!stalls.repairing(peer));
        assert!(!stalls.plan_repair(peer, collection, Repair::Snapshot), "and cooling down");

        // So is a replay that goes on from where it was, round after round.
        let mut stalls = PeerStalls::new();
        let replay = Repair::Replay { from: Hlc::new(5, 0) };
        assert!(stalls.plan_repair(peer, collection, replay));
        for attempt in 0..REPAIR_ATTEMPTS {
            assert_eq!(stalls.repair_due(peer, false), Some((collection, replay)), "{attempt}");
            stalls.repair_continues(peer, replay);
        }
        assert_eq!(stalls.repair_due(peer, false), None, "abandoned");

        // A repair that *does* advance keeps its place, however long it
        // takes: the run restarts on every window it moves.
        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(peer, collection, Repair::Replay { from: Hlc::new(1, 0) }));
        for wall in 1..=(REPAIR_ATTEMPTS as u64 * 4) {
            assert!(stalls.repair_due(peer, false).is_some(), "still going at {wall}");
            stalls.repair_continues(peer, Repair::Replay { from: Hlc::new(wall, 0) });
        }
        assert!(stalls.repairing(peer), "a repair making progress is never abandoned");
    }

    /// A count repair's replay is not handed to a peer that is catching up (ADR-237's
    /// addendum), and the rounds it waits are not counted against it: one under way is
    /// handed out again once the peer has caught up, however many rounds went by, and one
    /// queued is promoted only then. A snapshot of one collection is handed out all the
    /// same, queued or under way: it only adds what this member lacks.
    #[test]
    fn a_count_repair_waits_while_its_peer_catches_up_and_is_not_abandoned_for_it() {
        let peer = node(1);
        let collection = CollectionId(7);
        let replay = Repair::Replay { from: Hlc::new(1, 0) };
        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(peer, collection, replay));
        assert_eq!(stalls.repair_due(peer, false), Some((collection, replay)));
        for round in 1..=REPAIR_ATTEMPTS * 3 {
            assert_eq!(stalls.repair_due(peer, true), None, "round {round}: handed out");
        }
        assert!(stalls.repairing(peer), "still under way");
        assert_eq!(
            stalls.repair_due(peer, false),
            Some((collection, replay)),
            "handed out again once the peer has caught up, not abandoned"
        );

        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(peer, collection, replay));
        assert_eq!(stalls.repair_due(peer, true), None, "promoted for a peer catching up");
        assert!(stalls.repairing(peer), "left queued");
        assert_eq!(stalls.repair_due(peer, false), Some((collection, replay)));

        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(peer, collection, Repair::Snapshot));
        for round in 1..=2 {
            assert_eq!(
                stalls.repair_due(peer, true),
                Some((collection, Repair::Snapshot)),
                "round {round}: a snapshot held for a peer catching up"
            );
        }
    }

    /// The count after progress (ADR-152). A repair that advanced — a page
    /// landed, a window moved — is handed out for exactly `REPAIR_ATTEMPTS`
    /// rounds that land nothing before it is abandoned, the same as one
    /// that never advanced: the round that advanced is not the first of
    /// the run. The count was incremented when a round opened and reset
    /// inside the round that advanced, so the next round opened at one
    /// and two empty rounds abandoned a repair that had just made
    /// progress.
    #[test]
    fn a_repair_that_advanced_survives_three_rounds_landing_nothing_and_not_a_fourth() {
        let peer = node(1);
        let collection = CollectionId(7);

        // A snapshot repair: a page landed in the round it was handed to.
        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(peer, collection, Repair::Snapshot));
        assert_eq!(stalls.repair_due(peer, false), Some((collection, Repair::Snapshot)));
        stalls.snapshot_advanced(peer);
        for empty in 1..=REPAIR_ATTEMPTS {
            assert_eq!(
                stalls.repair_due(peer, false),
                Some((collection, Repair::Snapshot)),
                "empty round {empty} after the page: still handed out"
            );
        }
        assert_eq!(stalls.repair_due(peer, false), None, "and abandoned on the round after");
        assert!(!stalls.repairing(peer));

        // A replay, and a run that restarts: two empty rounds, then the
        // window moves, then three more before the fourth abandons it.
        let mut stalls = PeerStalls::new();
        let replay = Repair::Replay { from: Hlc::new(1, 0) };
        assert!(stalls.plan_repair(peer, collection, replay));
        assert_eq!(stalls.repair_due(peer, false), Some((collection, replay)));
        stalls.repair_continues(peer, Repair::Replay { from: Hlc::new(2, 0) });
        assert!(stalls.repair_due(peer, false).is_some(), "first empty round");
        assert!(stalls.repair_due(peer, false).is_some(), "second empty round");
        stalls.repair_continues(peer, Repair::Replay { from: Hlc::new(3, 0) });
        for empty in 1..=REPAIR_ATTEMPTS {
            assert!(stalls.repair_due(peer, false).is_some(), "empty round {empty} after the move");
        }
        assert_eq!(stalls.repair_due(peer, false), None, "abandoned on the fourth");
    }

    // -- The repair of a confirmed digest finding: kinds, gates, progress ---------------------

    /// A digest repair and a count repair of one collection are two repairs: the
    /// planner is keyed by the collection **and the kind** (v2.1 section 3).
    #[test]
    fn a_digest_repair_is_planned_beside_nothing_and_after_a_count_repair_is_refused() {
        let peer = node(1);
        let collection = CollectionId(7);

        // The digest repair alone: planned once, then not again.
        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(peer, collection, Repair::Converge));
        assert!(!stalls.plan_repair(peer, collection, Repair::Converge), "one per kind");

        // A count repair queued, active or cooling for the collection refuses a digest
        // repair: the replay lands what a digest repair would for ids it holds.
        for stage in ["queued", "active", "cooling"] {
            let mut stalls = PeerStalls::new();
            assert!(stalls.plan_repair(peer, collection, Repair::Snapshot));
            match stage {
                "queued" => {}
                "active" => assert!(stalls.repair_due(peer, false).is_some()),
                _ => {
                    assert!(stalls.repair_due(peer, false).is_some());
                    stalls.repair_finished(peer);
                }
            }
            assert!(
                !stalls.plan_repair(peer, collection, Repair::Converge),
                "a digest repair was planned beside a {stage} count repair"
            );
        }

        // The other way round is not refused: the count repair is the superset, and a
        // digest repair waiting behind it is harmless.
        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(peer, collection, Repair::Converge));
        assert!(stalls.plan_repair(peer, collection, Repair::Snapshot));
    }

    /// The count half's bookkeeping never reaches a digest repair's: `retain_repaired`
    /// is the count half's and clears only count entries, and `retain_digest` the
    /// digest's (the v2.1 review's first Blocker: a digest repair finishing into the
    /// shared ledger was erased on the next tick, because its collection is not in the
    /// count set).
    #[test]
    fn the_count_halfs_retain_never_erases_a_finished_digest_repair() {
        let peer = node(1);
        let collection = CollectionId(7);
        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(peer, collection, Repair::Converge));
        assert_eq!(stalls.repair_due(peer, false), Some((collection, Repair::Converge)));
        stalls.repair_finished(peer);
        assert!(!stalls.plan_repair(peer, collection, Repair::Converge), "cooling down");

        // Every tick calls this with the count half's set, which does not hold it.
        stalls.retain_repaired(peer, &BTreeSet::new());
        assert!(
            !stalls.plan_repair(peer, collection, Repair::Converge),
            "the count half's retain erased the digest repair's cooldown"
        );

        // The digest's own retain, with the finding gone, clears it.
        stalls.retain_digest(peer, &BTreeSet::new());
        assert!(stalls.plan_repair(peer, collection, Repair::Converge), "cleared, so again");

        // And the reverse: a count repair's cooldown is not the digest's to clear.
        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(peer, collection, Repair::Snapshot));
        assert!(stalls.repair_due(peer, false).is_some());
        stalls.repair_finished(peer);
        stalls.retain_digest(peer, &BTreeSet::new());
        assert!(
            !stalls.plan_repair(peer, collection, Repair::Snapshot),
            "the digest's retain erased the count repair's cooldown"
        );
    }

    /// a pull `PeerStalls` forgets in memory is cleared in storage by the flush, with its recorded row: the retention pass keeps every
    /// options row while a pull is recorded, so a pull nobody will resume must not stay recorded. Only a pull memory held is forgotten (a forget of
    /// another scope, or of a pull memory does not hold, changes nothing). Mutants: the forget does not queue the pull; the flush clears nothing.
    #[test]
    fn a_pull_forgotten_in_memory_is_cleared_in_storage_by_the_flush() {
        let a_dir = tempfile::tempdir().unwrap();
        let a = Engine::open(&a_dir.path().join("kimmy.redb")).unwrap();
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        let orders = a.create_collection("shop", "orders").unwrap();
        let docs: Vec<_> = (0..(kimmy_storage::SNAPSHOT_PAGE as i64 + 20))
            .map(|i| bson::doc! { "_id": i })
            .collect();
        a.insert_many(&orders, docs).unwrap();
        let mut progress = kimmy_storage::SnapshotProgress::whole_database();
        let page = a.snapshot_page(None, None).unwrap();
        b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
        assert!(!progress.is_complete() && progress.pages() == 1, "premise: part-way");
        let peer = a.node_id();
        assert_eq!(b.snapshots_to_resume().unwrap().len(), 1, "premise: the pull is recorded");
        let mut stalls = PeerStalls::new();
        stalls.resume_snapshots(vec![(peer, progress)]);

        // a pull of another scope is not this one's to forget
        stalls.snapshot_forgotten(peer, Some(CollectionId(7)));
        flush_forgotten_pulls(&b, &mut stalls);
        assert_eq!(b.snapshots_to_resume().unwrap().len(), 1, "another scope: nothing forgotten");
        assert_eq!(stalls.pulls_held_for_test(), vec![peer]);

        stalls.snapshot_forgotten(peer, None);
        flush_forgotten_pulls(&b, &mut stalls);
        assert!(b.snapshots_to_resume().unwrap().is_empty(), "the stored row went with the pull");
        assert!(stalls.pulls_held_for_test().is_empty());
        // and a pull memory no longer holds forgets nothing, and fails nothing
        stalls.snapshot_forgotten(peer, None);
        flush_forgotten_pulls(&b, &mut stalls);
        assert!(b.snapshots_to_resume().unwrap().is_empty());
    }

    /// a repair abandoned for want of advancing (the other removal beside `snapshot_forgotten`) queues its scoped pull to be forgotten in storage.
    /// Mutant: the abandonment does not queue the pull.
    #[test]
    fn an_abandoned_repair_queues_its_scoped_pull_to_be_forgotten_in_storage() {
        let peer = node(1);
        let collection = CollectionId(7);
        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(peer, collection, Repair::Converge));
        let mut progress = kimmy_storage::SnapshotProgress::of_collection(collection);
        progress.test_mark_paged();
        stalls.snapshots.insert(peer, progress);
        let next = |stalls: &mut PeerStalls| {
            for _ in 0..2 {
                stalls.tick_opened();
                if let Some(due) = stalls.repair_due(peer, false) {
                    return Some(due);
                }
            }
            None
        };
        for empty in 1..=REPAIR_ATTEMPTS {
            assert!(next(&mut stalls).is_some(), "round {empty}");
        }
        assert_eq!(next(&mut stalls), None, "premise: abandoned after rounds that landed nothing");
        assert!(stalls.snapshots.is_empty(), "premise: its pull is forgotten in memory");
        assert_eq!(stalls.take_forgotten_pulls(), vec![(peer, Some(collection))]);
    }

    /// the end of a scoped repair (one of the two removals beside `snapshot_forgotten`) clears the stored row of its pull too.
    /// Mutant: the removal does not queue the pull.
    #[test]
    fn a_repair_that_ends_clears_the_stored_row_of_its_scoped_pull() {
        let a_dir = tempfile::tempdir().unwrap();
        let a = Engine::open(&a_dir.path().join("kimmy.redb")).unwrap();
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        let orders = a.create_collection("shop", "orders").unwrap();
        let docs: Vec<_> = (0..(kimmy_storage::SNAPSHOT_PAGE as i64 + 20))
            .map(|i| bson::doc! { "_id": i })
            .collect();
        a.insert_many(&orders, docs).unwrap();
        let peer = a.node_id();
        let collection = orders.id;
        let mut scoped = kimmy_storage::SnapshotProgress::of_collection(collection);
        let page = a.snapshot_page(None, Some(collection)).unwrap();
        b.apply_snapshot_page(peer, &mut scoped, &page).unwrap();
        assert!(!scoped.is_complete() && scoped.pages() == 1, "premise: a scoped pull part-way");
        assert_eq!(b.snapshots_to_resume().unwrap().len(), 1, "premise: its row is recorded");
        let mut stalls = PeerStalls::new();
        stalls.resume_snapshots(vec![(peer, scoped)]);
        assert!(stalls.plan_repair(peer, collection, Repair::Snapshot));
        stalls.tick_opened();
        assert!(stalls.repair_due(peer, false).is_some(), "premise: the repair is handed out");
        stalls.repair_finished(peer);
        flush_forgotten_pulls(&b, &mut stalls);
        assert!(stalls.pulls_held_for_test().is_empty(), "the pull is forgotten in memory");
        assert!(b.snapshots_to_resume().unwrap().is_empty(), "and its stored row is cleared");
    }

    /// No Converge is planned for a peer that has a whole-database pull pending: the
    /// in-memory progress holds one entry per peer, and the two would reset each
    /// other every round.
    #[test]
    fn no_converge_is_planned_while_a_whole_database_pull_is_pending() {
        let peer = node(1);
        let other = node(2);
        let collection = CollectionId(7);
        let mut stalls = PeerStalls::new();
        // A whole-database pull that has applied a page and has not finished.
        let mut progress = kimmy_storage::SnapshotProgress::whole_database();
        progress.test_mark_paged();
        stalls.snapshots.insert(peer, progress);
        assert!(
            !stalls.plan_repair(peer, collection, Repair::Converge),
            "planned while a whole-database pull is pending"
        );
        assert!(
            stalls.plan_repair(other, collection, Repair::Converge),
            "another peer's pull is no reason to refuse"
        );
        // A scoped repair's pull is not the whole-database kind.
        let mut scoped = PeerStalls::new();
        scoped
            .snapshots
            .insert(peer, kimmy_storage::SnapshotProgress::of_collection(CollectionId(9)));
        assert!(scoped.plan_repair(peer, collection, Repair::Converge));
    }

    /// A pull of one kind never reuses the progress of the other, even for one scope.
    #[test]
    fn progress_is_keyed_by_scope_and_policy() {
        let peer = node(1);
        let scope = CollectionId(7);
        let mut stalls = PeerStalls::new();
        let all = stalls.snapshot_progress(peer, Some(scope), kimmy_storage::SnapshotPolicy::All);
        all.test_mark_paged();
        assert!(stalls.snapshot_resumes(peer, Some(scope), kimmy_storage::SnapshotPolicy::All));
        assert!(
            !stalls.snapshot_resumes(peer, Some(scope), kimmy_storage::SnapshotPolicy::Converge),
            "an All progress offered itself to a Converge pull"
        );
        let converge =
            stalls.snapshot_progress(peer, Some(scope), kimmy_storage::SnapshotPolicy::Converge);
        assert_eq!(converge.policy(), kimmy_storage::SnapshotPolicy::Converge);
        assert_eq!(converge.pages(), 0, "a Converge pull started from a left-over progress");
    }

    /// A multi-round Converge repair advances and is not abandoned while pages land,
    /// and three rounds that land nothing abandon it (the stall accounting every
    /// snapshot repair has, with the new arm).
    #[test]
    fn a_converge_repair_advances_per_page_and_is_abandoned_only_when_nothing_lands() {
        let peer = node(1);
        let collection = CollectionId(7);
        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(peer, collection, Repair::Converge));
        // The next Converge round, as the loop makes contacts: a Converge round and an
        // ordinary one alternate (repair design section 2.6), so a round is at most two
        // contacts away.
        let next = |stalls: &mut PeerStalls| {
            for _ in 0..2 {
                stalls.tick_opened();
                if let Some(due) = stalls.repair_due(peer, false) {
                    return Some(due);
                }
            }
            None
        };
        for round in 0..REPAIR_ATTEMPTS * 2 {
            assert_eq!(next(&mut stalls), Some((collection, Repair::Converge)), "round {round}");
            stalls.snapshot_advanced(peer);
        }
        assert!(stalls.repairing(peer), "a Converge repair landing pages is never abandoned");
        for empty in 1..=REPAIR_ATTEMPTS {
            assert!(next(&mut stalls).is_some(), "empty round {empty}");
        }
        assert_eq!(next(&mut stalls), None, "abandoned after three that landed nothing");
        assert!(!stalls.plan_repair(peer, collection, Repair::Converge), "and cooling down");
    }

    /// A Converge repair waits while a whole-database pull is pending for its peer, and
    /// a whole-database pull that starts after it was planned abandons an active one.
    #[test]
    fn a_whole_database_pull_and_a_converge_repair_never_reset_each_other() {
        let (peer, other) = (node(1), node(2));
        let collection = CollectionId(7);
        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(peer, collection, Repair::Converge));
        // A whole-database pull becomes pending for the peer after the repair was queued.
        let mut progress = kimmy_storage::SnapshotProgress::whole_database();
        progress.test_mark_paged();
        stalls.snapshots.insert(peer, progress);
        assert_eq!(
            stalls.repair_due(peer, false),
            None,
            "a Converge repair was handed out beside the pull"
        );
        assert!(stalls.repairing(peer), "and it is kept, queued");
        // The pull ends; the repair is handed out.
        stalls.snapshots.remove(&peer);
        assert_eq!(stalls.repair_due(peer, false), Some((collection, Repair::Converge)));

        // A pull that starts while a Converge repair is active abandons it.
        assert!(stalls.plan_repair(peer, CollectionId(8), Repair::Converge));
        stalls.whole_database_takes_over(peer);
        assert!(
            !stalls.repairing(peer),
            "the active or a queued Converge repair survived the takeover"
        );
        assert!(
            !stalls.plan_repair(peer, collection, Repair::Converge),
            "and it takes the cooldown"
        );
        // Another peer's repair and a count repair are untouched.
        assert!(stalls.plan_repair(other, collection, Repair::Snapshot));
        assert!(stalls.repair_due(other, false).is_some());
        stalls.whole_database_takes_over(other);
        assert!(
            stalls.repairing(other),
            "a count repair is not the whole-database pull's to abandon"
        );
    }

    /// A repair of the same collection queued against another peer is cancelled
    /// whatever its kind, as a count repair's is.
    #[test]
    fn repairs_cancelled_for_a_collection_cancels_both_kinds() {
        let (a, b) = (node(1), node(2));
        let collection = CollectionId(7);
        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(a, collection, Repair::Converge));
        assert!(stalls.plan_repair(b, collection, Repair::Snapshot));
        assert_eq!(stalls.repairs_cancelled(collection), 2);
        assert!(!stalls.repairing(a) && !stalls.repairing(b));
    }

    /// A Converge repair against a real `serve`: one collection's scoped snapshot, applied
    /// as rows over rows the requester already holds. The newer row lands; a row the
    /// requester holds nothing for lands only because it is young (stamped after every
    /// tombstone cutoff either member has applied: neither has collected anything here, so
    /// the rule admits it, and the storage tests pin the old-row case); the sender's index
    /// is not created; nothing is granted; and nothing is left to resume or recorded.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_converge_repair_applies_newer_rows_over_held_rows_and_nothing_else() {
        const SECRET: &str = "a-converge-repair-secret";
        let a_dir = tempfile::tempdir().unwrap();
        let a = Arc::new(Engine::open(&a_dir.path().join("kimmy.redb")).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(serve(Arc::clone(&a), listener, SECRET.into()));
        let orders = a.create_collection("shop", "orders").unwrap();
        a.insert(&orders, bson::doc! { "_id": 1, "v": 1 }).unwrap();

        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        let mut ordinary = PeerStalls::new();
        sync_once_with(&b, addr, SECRET, None, &mut ordinary).await.unwrap();
        assert_eq!(
            b.get(&b.get_collection("shop", "orders").unwrap(), &kimmy_core::DocId::Int64(1))
                .unwrap()
                .unwrap()
                .get_i32("v")
                .unwrap(),
            1,
            "premise: the requester holds the first version"
        );

        // The sender moves on: a newer version of 1, a row 2 the requester never gets, and
        // an index. The requester's position is raised to claim all of it, so only a
        // repair brings anything.
        std::thread::sleep(Duration::from_millis(5));
        a.replace(&orders, &kimmy_core::DocId::Int64(1), bson::doc! { "_id": 1, "v": 2 }, false)
            .unwrap();
        a.insert(&orders, bson::doc! { "_id": 2, "v": 7 }).unwrap();
        a.create_index(
            "shop",
            "orders",
            vec![kimmy_storage::IndexField::ascending("v")],
            false,
            Some("by_v".into()),
        )
        .unwrap();
        b.absorb_witnessed(&a.witnessed_vector().unwrap()).unwrap();
        let position = b.witnessed_vector().unwrap();

        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(a.node_id(), orders.id, Repair::Converge));
        for _ in 0..8 {
            // One contact each, as the loop makes them: the Converge pull and an ordinary one
            // alternate.
            stalls.tick_opened();
            sync_once_with(&b, addr, SECRET, None, &mut stalls).await.unwrap();
            if !stalls.repairing(a.node_id()) {
                break;
            }
        }
        assert!(!stalls.repairing(a.node_id()), "the repair finished");
        let meta = b.get_collection("shop", "orders").unwrap();
        let version = |id: i64| {
            b.get(&meta, &kimmy_core::DocId::Int64(id)).unwrap().map(|d| d.get_i32("v").unwrap())
        };
        assert_eq!(version(1), Some(2), "the newer row over the held one");
        assert_eq!(version(2), Some(7), "a young lost insert is written by the rule of section 13");
        assert!(
            b.list_indexes("shop", "orders").unwrap().is_empty(),
            "the sender's index was created by a document repair"
        );
        assert_eq!(b.witnessed_vector().unwrap(), position, "a scoped pull grants nothing");
        assert!(
            !stalls.snapshot_resumes(
                a.node_id(),
                Some(orders.id),
                kimmy_storage::SnapshotPolicy::Converge
            ),
            "nothing is left to resume"
        );
        assert!(b.snapshots_to_resume().unwrap().is_empty(), "a cursor was recorded");
    }

    /// A repair whose first page carries the successor of the life standing here writes
    /// nothing into the ended life, ends, and plans the count kind's scoped snapshot, which
    /// buries it (ADR-235): after the second round this member holds the sender's life.
    #[tokio::test]
    async fn a_repair_of_a_life_the_sender_made_after_a_drop_ends_and_plans_the_snapshot_that_buries()
     {
        const SECRET: &str = "a-history-repair-secret";
        for repair in [Repair::Converge, Repair::Definitions] {
            let a_dir = tempfile::tempdir().unwrap();
            let a = Arc::new(Engine::open(&a_dir.path().join("kimmy.redb")).unwrap());
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(serve(Arc::clone(&a), listener, SECRET.into()));
            let first = a.create_collection("shop", "orders").unwrap();
            a.insert(&first, bson::doc! { "_id": 1 }).unwrap();
            let b_dir = tempfile::tempdir().unwrap();
            let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
            let mut ordinary = PeerStalls::new();
            for _ in 0..3 {
                ordinary.tick_opened();
                sync_once_with(&b, addr, SECRET, None, &mut ordinary).await.unwrap();
            }
            let held = |e: &Engine, id: i64| {
                let meta = e.get_collection("shop", "orders").unwrap();
                e.get(&meta, &kimmy_core::DocId::Int64(id)).unwrap().is_some()
            };
            assert!(held(&b, 1), "premise: B holds life 0");
            std::thread::sleep(Duration::from_millis(5));
            assert!(a.drop_collection("shop", "orders").unwrap());
            a.finish_purges_now().unwrap();
            std::thread::sleep(Duration::from_millis(5));
            let second = a.create_collection("shop", "orders").unwrap();
            a.insert(&second, bson::doc! { "_id": 2 }).unwrap();
            // The tombstone has aged out on A, and B claims A's whole history.
            a.forget_collection_drop_for_test(first.id).unwrap();
            b.absorb_witnessed(&a.witnessed_vector().unwrap()).unwrap();

            let mut stalls = PeerStalls::new();
            assert!(stalls.plan_repair(a.node_id(), first.id, repair));
            stalls.tick_opened();
            sync_once_with(&b, addr, SECRET, None, &mut stalls).await.unwrap();
            assert!(held(&b, 1) && !held(&b, 2), "{repair:?}: the ended life was written into");
            assert!(stalls.repairing(a.node_id()), "{repair:?}: the burying snapshot is planned");
            for _ in 0..6 {
                stalls.tick_opened();
                sync_once_with(&b, addr, SECRET, None, &mut stalls).await.unwrap();
                // The page that creates the new life waits for the drop purger (ADR-189).
                b.finish_purges_now().unwrap();
                if !stalls.repairing(a.node_id()) {
                    break;
                }
            }
            assert!(!held(&b, 1) && held(&b, 2), "{repair:?}: B did not end up with A's life");
        }
    }

    /// A Converge round is bounded by pages, and the round after it is an ordinary one
    /// (repair design section 2.6): a repair of a collection of three pages with a cap of one
    /// page a round takes five contacts and finishes, and in between the peer is pulled
    /// ordinarily.
    #[tokio::test]
    async fn a_converge_round_is_capped_and_alternates_with_an_ordinary_round() {
        const SECRET: &str = "a-converge-cap-secret";
        let a_dir = tempfile::tempdir().unwrap();
        let a = Arc::new(Engine::open(&a_dir.path().join("kimmy.redb")).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(serve(Arc::clone(&a), listener, SECRET.into()));
        let orders = a.create_collection("shop", "orders").unwrap();
        let docs = 2 * kimmy_storage::SNAPSHOT_PAGE as i64 + 6;
        let first: Vec<_> = (0..docs).map(|i| bson::doc! { "_id": i, "v": 1 }).collect();
        a.insert_many(&orders, first).unwrap();
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        let mut ordinary = PeerStalls::new();
        for _ in 0..6 {
            ordinary.tick_opened();
            sync_once_with(&b, addr, SECRET, None, &mut ordinary).await.unwrap();
        }
        std::thread::sleep(Duration::from_millis(5));
        for i in 0..docs {
            a.replace(
                &orders,
                &kimmy_core::DocId::Int64(i),
                bson::doc! { "_id": i, "v": 2 },
                false,
            )
            .unwrap();
        }
        b.absorb_witnessed(&a.witnessed_vector().unwrap()).unwrap();
        let meta = b.get_collection("shop", "orders").unwrap();
        let stale = || {
            (0..docs)
                .filter(|i| {
                    b.get(&meta, &kimmy_core::DocId::Int64(*i)).unwrap().unwrap().get_i32("v").ok()
                        == Some(1)
                })
                .count()
        };
        assert_eq!(stale() as i64, docs, "premise: B holds every stale version");

        TEST_CONVERGE_ROUND_PAGES.with(|cap| cap.set(Some(1)));
        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(a.node_id(), orders.id, Repair::Converge));
        let mut rounds = Vec::new();
        for _ in 0..8 {
            stalls.tick_opened();
            let outcome = sync_once_with(&b, addr, SECRET, None, &mut stalls).await.unwrap();
            rounds.push((outcome.repairing, stale()));
            if !stalls.repairing(a.node_id()) {
                break;
            }
        }
        TEST_CONVERGE_ROUND_PAGES.with(|cap| cap.set(None));
        assert!(!stalls.repairing(a.node_id()), "the repair finished: {rounds:?}");
        assert_eq!(stale(), 0, "every row was repaired");
        // Strict alternation: a Converge round (repairing), an ordinary one (not), and so on,
        // the last Converge round being the one that finished.
        let repairing: Vec<bool> = rounds.iter().map(|(r, _)| *r).collect();
        assert_eq!(repairing, [true, false, true, false, true], "{rounds:?}");
        // One page a Converge round: the stale count falls by about a page each.
        assert!(rounds[0].1 as i64 >= docs - kimmy_storage::SNAPSHOT_PAGE as i64, "{rounds:?}");
        assert_eq!(rounds[0].1, rounds[1].1, "the ordinary round repaired nothing: {rounds:?}");
    }

    /// a round clears the stored rows of the pulls forgotten before it, first of all, so that every forget (the converged position's, the scoped
    /// repairs') reaches storage at the next round, and one call is the only place. A source guard: the call is in `sync_round` before its first request, and
    /// nowhere else in the production code. Mutant: the call removed.
    #[test]
    fn a_round_flushes_the_forgotten_pulls_before_it_asks_anything() {
        let source = include_str!("transport.rs");
        let production = source.split("\n#[cfg(test)]\nmod tests {").next().unwrap();
        let call = "    flush_forgotten_pulls(engine, stalls);\n";
        assert_eq!(
            production.matches("flush_forgotten_pulls(engine, stalls);").count(),
            1,
            "one call"
        );
        let start = production.find("async fn sync_round<S>(").expect("sync_round");
        let at = production[start..].find(call).expect("the call is in sync_round");
        let ask = production[start..].find("Message::AskVersions").expect("the first request");
        assert!(at < ask, "the call comes before the first request");
    }

    /// The Definitions page's index build runs off the async worker (review B m10). A source
    /// guard: a build over up to the size gate's documents on a tokio worker stalls its other
    /// tasks, and no timing test of ours would see it on an idle runtime.
    #[test]
    fn the_definitions_page_is_applied_under_blocking() {
        let source = include_str!("transport.rs");
        let needle =
            ["kimmy_storage::blocking(|| engine.", "apply_snapshot_page(node, progress, &page))"]
                .concat();
        assert_eq!(source.matches(&needle).count(), 1);
        let at = source.find(&needle).unwrap();
        let before = &source[at.saturating_sub(200)..at];
        assert!(before.contains("SnapshotPolicy::Definitions"), "{before}");
    }

    /// A Converge repair ends once it has walked the pages its bound allows, whether or not
    /// the collection has more (review B m9): a collection of three pages bounded at two
    /// finishes with the third unwalked, and the repair is then judged.
    #[tokio::test]
    async fn a_converge_repair_ends_at_its_page_bound_however_much_the_collection_grew() {
        const SECRET: &str = "a-converge-bound-secret";
        let a_dir = tempfile::tempdir().unwrap();
        let a = Arc::new(Engine::open(&a_dir.path().join("kimmy.redb")).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(serve(Arc::clone(&a), listener, SECRET.into()));
        let orders = a.create_collection("shop", "orders").unwrap();
        let docs = 2 * kimmy_storage::SNAPSHOT_PAGE as i64 + 6;
        let first: Vec<_> = (0..docs).map(|i| bson::doc! { "_id": i, "v": 1 }).collect();
        a.insert_many(&orders, first).unwrap();
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        let mut ordinary = PeerStalls::new();
        for _ in 0..6 {
            ordinary.tick_opened();
            sync_once_with(&b, addr, SECRET, None, &mut ordinary).await.unwrap();
        }
        std::thread::sleep(Duration::from_millis(5));
        for i in 0..docs {
            a.replace(
                &orders,
                &kimmy_core::DocId::Int64(i),
                bson::doc! { "_id": i, "v": 2 },
                false,
            )
            .unwrap();
        }
        b.absorb_witnessed(&a.witnessed_vector().unwrap()).unwrap();
        let meta = b.get_collection("shop", "orders").unwrap();
        let stale = || {
            (0..docs)
                .filter(|i| {
                    b.get(&meta, &kimmy_core::DocId::Int64(*i)).unwrap().unwrap().get_i32("v").ok()
                        == Some(1)
                })
                .count()
        };
        assert_eq!(stale() as i64, docs, "premise: B holds every stale version");

        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(a.node_id(), orders.id, Repair::Converge));
        // No documents counted: the bound is two full pages' worth of rows.
        stalls.bound_converge(a.node_id(), orders.id, 0);
        for _ in 0..4 {
            stalls.tick_opened();
            sync_once_with(&b, addr, SECRET, None, &mut stalls).await.unwrap();
            if !stalls.repairing(a.node_id()) {
                break;
            }
        }
        assert!(!stalls.repairing(a.node_id()), "the repair ended at its bound");
        let left = stale() as i64;
        assert!(left > 0 && left < docs, "two pages walked, the rest not: {left} of {docs}");
    }

    /// A collection on `a`, served, held stale on `b`: `docs` documents written,
    /// pulled by `b`, then each rewritten on `a` with `v: 2` (and `pad`), so every one
    /// `b` holds is a stale version a converge repair must replace.
    async fn stale_on_b(
        docs: i64,
        pad: usize,
        secret: &'static str,
    ) -> (
        Arc<Engine>,
        Engine,
        std::net::SocketAddr,
        CollectionId,
        tempfile::TempDir,
        tempfile::TempDir,
    ) {
        let a_dir = tempfile::tempdir().unwrap();
        let a = Arc::new(Engine::open(&a_dir.path().join("kimmy.redb")).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(serve(Arc::clone(&a), listener, secret.into()));
        let orders = a.create_collection("shop", "orders").unwrap();
        let text = "x".repeat(pad);
        for chunk in (0..docs).collect::<Vec<_>>().chunks(32) {
            let batch = chunk.iter().map(|i| bson::doc! { "_id": *i, "v": 1, "pad": text.clone() });
            a.insert_many(&orders, batch.collect()).unwrap();
        }
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        let mut ordinary = PeerStalls::new();
        for _ in 0..16 {
            ordinary.tick_opened();
            sync_once_with(&b, addr, secret, None, &mut ordinary).await.unwrap();
            if b.version_vector().unwrap().get(a.origin())
                == a.version_vector().unwrap().get(a.origin())
            {
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(5));
        for i in 0..docs {
            let doc = bson::doc! { "_id": i, "v": 2, "pad": text.clone() };
            a.replace(&orders, &kimmy_core::DocId::Int64(i), doc, false).unwrap();
        }
        b.absorb_witnessed(&a.witnessed_vector().unwrap()).unwrap();
        (a, b, addr, orders.id, a_dir, b_dir)
    }

    /// The documents of `collection` on `b` still at `v: 1`.
    fn stale_left(b: &Engine, docs: i64) -> i64 {
        let meta = b.get_collection("shop", "orders").unwrap();
        (0..docs)
            .filter(|i| {
                b.get(&meta, &kimmy_core::DocId::Int64(*i)).unwrap().unwrap().get_i32("v").ok()
                    == Some(1)
            })
            .count() as i64
    }

    /// Run the planned Converge repair of `collection` from `a` to its end.
    async fn converge_to_its_end(
        b: &Engine,
        a: NodeId,
        addr: std::net::SocketAddr,
        secret: &str,
        collection: CollectionId,
        documents: u64,
    ) {
        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(a, collection, Repair::Converge));
        // The bound the planner gives a collection of this size (with no gate's margin).
        stalls.bound_converge(a, collection, documents);
        for _ in 0..16 {
            stalls.tick_opened();
            sync_once_with(b, addr, secret, None, &mut stalls).await.unwrap();
            if !stalls.repairing(a) {
                return;
            }
        }
        panic!("the repair did not end in 16 rounds");
    }

    /// A Converge repair counts rows, with the byte budget: a collection of 140 documents of
    /// about 1 MiB, which pages hold about 63 of each, converges whole. Counted in
    /// pages, the bound the planner gives it (140 / 512 + 2 = 2 pages) ended the
    /// repair after about 126; counted in rows it carried, it walks all 140.
    #[tokio::test]
    async fn a_converge_repair_of_megabyte_documents_walks_the_whole_collection() {
        const SECRET: &str = "a-converge-large-secret";
        let docs = 140i64;
        let (a, b, addr, orders, _a_dir, _b_dir) = stale_on_b(docs, 1024 * 1024, SECRET).await;
        assert_eq!(stale_left(&b, docs), docs, "premise: B holds every stale version");
        converge_to_its_end(&b, a.node_id(), addr, SECRET, orders, docs as u64).await;
        assert_eq!(stale_left(&b, docs), 0, "every document repaired");
    }

    /// Entries that do not fit into one frame, and that a replay would ask for again and again: two in a row of one
    /// member, those of several members at one stamp, and at two neighbouring ones where this member is behind too. The
    /// repair ends with all of them here, and what the peer writes afterwards comes as before.
    #[tokio::test]
    async fn a_replay_that_cannot_come_past_large_entries_goes_on_with_a_snapshot() {
        use kimmy_core::{DocId, MergePolicy, OpKind, Stamp};
        const SECRET: &str = "a-replay-large-secret";
        const LARGE: usize = 14 * 1024 * 1024;
        let members: Vec<_> = (1..=5).map(|i| NodeId::from_bytes([i; 16])).collect();
        for (at_first, at_next, held_as_state) in [
            (vec![], vec![], true),
            (vec![0, 1, 2, 3, 4], vec![], true),
            (vec![4], vec![0, 1, 2, 3], false),
        ] {
            let what = format!("{at_first:?}, then {at_next:?}");
            let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
            let a = Arc::new(Engine::open(&a_dir.path().join("kimmy.redb")).unwrap());
            let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(serve(Arc::clone(&a), listener, SECRET.into()));
            let policy =
                if at_first.is_empty() { MergePolicy::Field } else { MergePolicy::Document };
            let orders = a.create_collection_with_policy("shop", "orders", policy, None).unwrap();
            let mut stalls = PeerStalls::new();
            sync_once_with(&b, addr, SECRET, None, &mut stalls).await.unwrap();

            let mut all = Vec::new();
            if at_first.is_empty() {
                // From before the limit on what a client may write: 58 MB each with the merge state, which has the
                // long name three times for each number.
                a.lift_admission_caps_for_test();
                for id in 0..2i64 {
                    let numbers: bson::Document =
                        (0..80).map(|i| (format!("f{i}"), 1i32.into())).collect();
                    a.insert(&orders, bson::doc! { "_id": id, "n".repeat(240_000): numbers })
                        .unwrap();
                    all.push(id);
                }
            }
            let first = Hlc::new(kimmy_storage::physical_now_ms() + 1_000, 0);
            for (stamped, hlc) in [(&at_first, first), (&at_next, first.successor())] {
                for member in stamped {
                    let id = all.len() as i64;
                    let body = bson::doc! { "_id": id, "text": "x".repeat(LARGE) };
                    let entry = OplogEntry {
                        stamp: Stamp::new(hlc, members[*member], Epoch::ZERO),
                        kind: OpKind::Insert,
                        collection: orders.id,
                        doc_id: Some(DocId::Int64(id)),
                        body: Some(bson::serialize_to_vec(&body).unwrap()),
                        meta: None,
                    };
                    assert!(a.apply_remote(&orders, &entry).unwrap(), "premise: applied");
                    all.push(id);
                }
            }
            a.insert(&orders, bson::doc! { "_id": 100i64 }).unwrap();
            all.push(100);
            if held_as_state {
                // B counts all of it as witnessed, and has none of it: what a repair is for.
                b.absorb_witnessed(&a.witnessed_vector().unwrap()).unwrap();
            }
            let here = b.get_collection("shop", "orders").unwrap();
            let missing = |ids: &[i64]| -> Vec<i64> {
                let lacks = |id: &&i64| b.get(&here, &DocId::Int64(**id)).unwrap().is_none();
                ids.iter().filter(lacks).copied().collect()
            };
            assert_eq!(missing(&all), all, "{what}: premise");

            let repair = Repair::Replay { from: orders.created };
            assert!(stalls.plan_repair(a.node_id(), orders.id, repair));
            for _ in 0..12 {
                stalls.tick_opened();
                sync_once_with(&b, addr, SECRET, None, &mut stalls).await.unwrap();
                let stalled = stalls.repairs.get(&a.node_id()).map_or(0, |repairs| repairs.stalled);
                assert_eq!(stalled, 0, "{what}: a round asked for what the one before it had");
                if !stalls.repairing(a.node_id()) {
                    break;
                }
            }
            assert!(!stalls.repairing(a.node_id()), "{what}: the repair does not end");
            assert_eq!(missing(&all), Vec::<i64>::new(), "{what}: not repaired");

            a.insert(&orders, bson::doc! { "_id": 101i64 }).unwrap();
            for _ in 0..8 {
                stalls.tick_opened();
                sync_once_with(&b, addr, SECRET, None, &mut stalls).await.unwrap();
            }
            assert_eq!(missing(&[101]), Vec::<i64>::new(), "{what}: nothing comes after it");
        }
    }

    /// The cooldown: a repair done for a collection is not planned again
    /// for `REPAIR_COOLDOWN_ROUNDS` contacts with that peer unless the check
    /// reports it clear, and is again after. One `tick_opened` per round
    /// here, because a contact is a peer per tick (ADR-157) and this is the
    /// one-pull-per-tick shape a converged cluster has.
    #[test]
    fn a_repaired_collection_waits_out_the_cooldown_before_repairing_again() {
        let peer = node(1);
        let collection = CollectionId(7);
        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(peer, collection, Repair::Snapshot));
        assert_eq!(stalls.repair_due(peer, false), Some((collection, Repair::Snapshot)));
        stalls.repair_finished(peer);
        assert!(!stalls.repairing(peer));
        for _ in 1..REPAIR_COOLDOWN_ROUNDS {
            stalls.tick_opened();
            assert_eq!(stalls.repair_due(peer, false), None);
            assert!(!stalls.plan_repair(peer, collection, Repair::Snapshot), "cooling down");
        }
        stalls.tick_opened();
        assert_eq!(stalls.repair_due(peer, false), None);
        assert!(stalls.plan_repair(peer, collection, Repair::Snapshot), "cooled down");
    }

    /// A shadow's page that restored nothing, because its collection is
    /// buried here (ADR-178), cancels the pulls of it still queued against
    /// other peers; the one under way finishes as any repair does.
    #[test]
    fn an_orphaned_shadow_cancels_its_queued_repairs_and_not_the_one_under_way() {
        let (under_way, queued) = (node(1), node(2));
        let (shadow, other) = (CollectionId(7), CollectionId(8));
        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(under_way, shadow, Repair::Snapshot));
        assert_eq!(stalls.repair_due(under_way, false), Some((shadow, Repair::Snapshot)));
        assert!(stalls.plan_repair(queued, other, Repair::Snapshot));
        assert!(stalls.plan_repair(queued, shadow, Repair::Snapshot));

        assert_eq!(stalls.repairs_cancelled(shadow), 1);
        assert_eq!(stalls.repair_due(under_way, false), Some((shadow, Repair::Snapshot)));
        assert_eq!(stalls.repair_due(queued, false), Some((other, Repair::Snapshot)));
        stalls.repair_finished(queued);
        assert!(!stalls.repairing(queued), "the shadow's pull is gone");
    }

    /// A tick that pulls from a peer a dozen times while draining a backlog
    /// spends **one** contact of the cooldown, not a dozen (ADR-157). The
    /// constant is sixty because sixty is five minutes at the default
    /// interval; counted per pull, a drain would spend it in seconds and a
    /// divergence the repair cannot close would replay the collection's
    /// whole history every few ticks, against the very backlog the tick's
    /// budget is there to clear.
    #[test]
    fn a_tick_that_pulls_many_times_spends_one_contact_of_the_repair_cooldown() {
        let peer = node(1);
        let collection = CollectionId(7);
        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(peer, collection, Repair::Snapshot));
        stalls.tick_opened();
        assert_eq!(stalls.repair_due(peer, false), Some((collection, Repair::Snapshot)));
        stalls.repair_finished(peer);

        // One tick, a hundred pulls: far past the cooldown's count, and it
        // has not moved.
        stalls.tick_opened();
        for _ in 0..(REPAIR_COOLDOWN_ROUNDS as usize * 2) {
            assert_eq!(stalls.repair_due(peer, false), None);
        }
        assert!(
            !stalls.plan_repair(peer, collection, Repair::Snapshot),
            "a drained tick is one contact, so the cooldown has barely started"
        );

        // And the ticks after it do move it.
        for _ in 1..REPAIR_COOLDOWN_ROUNDS {
            stalls.tick_opened();
            assert_eq!(stalls.repair_due(peer, false), None);
        }
        assert!(stalls.plan_repair(peer, collection, Repair::Snapshot), "cooled down");
    }

    /// ADR-195: a reset tick is a continuation of the tick that ended
    /// `Budget`, not a fresh round against any of its carried peers
    /// (`peers.rs`'s own loop calls `tick_opened` only when
    /// `!this_tick_is_a_reset`) -- so however many reset ticks a rapid
    /// drain fires back-to-back, they must spend no more of the repair
    /// cooldown than the one ordinary tick they continue. This pins the
    /// call pattern the loop actually uses: `tick_opened` once per ordinary
    /// tick, skipped on every reset tick that follows one, one `repair_due`
    /// a tick either way (this node's own single pull against an
    /// already-caught-up peer). Flipping the skip -- calling `tick_opened`
    /// on the reset ticks too, exactly the bug this guards against -- makes
    /// the cooldown clear after the first ordinary tick's reset run alone,
    /// long before `REPAIR_COOLDOWN_ROUNDS` ordinary ticks have passed.
    #[test]
    fn a_reset_tick_does_not_spend_an_extra_contact_of_the_repair_cooldown() {
        let peer = node(1);
        let collection = CollectionId(7);
        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(peer, collection, Repair::Snapshot));
        stalls.tick_opened();
        assert_eq!(stalls.repair_due(peer, false), Some((collection, Repair::Snapshot)));
        stalls.repair_finished(peer);

        for _ in 1..REPAIR_COOLDOWN_ROUNDS {
            // One ordinary tick, opening the peer's contact for it...
            stalls.tick_opened();
            assert_eq!(stalls.repair_due(peer, false), None);
            // ...followed by several reset ticks continuing it, which must
            // not call `tick_opened` and so must not move the cooldown
            // either -- a drain firing resets back-to-back is still the
            // one contact its first, Budget-ending tick opened.
            for _ in 0..5 {
                assert_eq!(
                    stalls.repair_due(peer, false),
                    None,
                    "a reset tick is not a fresh contact"
                );
            }
            assert!(
                !stalls.plan_repair(peer, collection, Repair::Snapshot),
                "cooling down, however many reset ticks ran"
            );
        }
        stalls.tick_opened();
        assert_eq!(stalls.repair_due(peer, false), None);
        assert!(
            stalls.plan_repair(peer, collection, Repair::Snapshot),
            "cooled down after REPAIR_COOLDOWN_ROUNDS ordinary ticks, not before"
        );
    }

    /// A window asked for whole, whose walk reaches the cap first, is not
    /// sent in part: the requester cannot take it, and has given up by then.
    /// The connection ends quietly, a debug line and no serve failure, and
    /// the walk ends with it rather than running on for nobody (ADR-194).
    #[tokio::test]
    async fn a_whole_window_past_the_cap_ends_the_connection_without_a_failure() {
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        let orders = b.create_collection("shop", "orders").unwrap();
        for i in 0..50 {
            b.insert(&orders, bson::doc! { "_id": i }).unwrap();
        }
        // A requester that holds all of it but one later write of its own: a
        // whole window is its replay of those (ADR-303), and one with nothing
        // to replay is answered without a walk. Every row before that one is
        // passed over, and only the cap can end the walk short of it.
        let held = b.version_vector().unwrap();
        let a_dir = tempfile::tempdir().unwrap();
        let a = Engine::open(&a_dir.path().join("kimmy.redb")).unwrap();
        let last = held.iter().map(|(_, hlc)| hlc).max().unwrap();
        b.apply_batch(&[OplogEntry {
            stamp: kimmy_core::Stamp::new(Hlc::new(last.wall_ms + 1, 0), a.node_id(), a.epoch()),
            kind: kimmy_core::OpKind::Insert,
            collection: orders.id,
            doc_id: Some(kimmy_core::DocId::Int64(50)),
            body: Some(bson::serialize_to_vec(&bson::doc! { "_id": 50 }).unwrap()),
            meta: None,
        }])
        .unwrap();

        const SECRET: &str = "a-cap-test-secret";
        const BINDING: &[u8] = b"a-cap-test-binding";
        let failures = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let hook: ServeFailHook = {
            let failures = Arc::clone(&failures);
            Arc::new(move |reason| failures.lock().push(reason))
        };
        let (mut ours, theirs) = tokio::io::duplex(MAX_FRAME);
        let serving = serve_connection(
            &b,
            theirs,
            SECRET,
            BINDING,
            None,
            Some(&hook),
            "peer",
            ServeBudgets { whole: Duration::ZERO, ..ServeBudgets::serving() },
            None,
        );
        let asking = async {
            open_handshake(&a, &mut ours, SECRET, BINDING).await.unwrap();
            let ask = Message::AskEntries {
                from: Hlc::ZERO,
                limit: MAX_BATCH,
                held: Some(held),
                marked: Vec::new(),
                partial: false,
            };
            write_frame(&mut ours, &ask).await.unwrap();
            read_frame(&mut ours).await
        };
        let ((), answer) = tokio::join!(serving, asking);
        assert!(matches!(answer, Err(ProtocolError::Closed)), "no window was sent: {answer:?}");
        assert_eq!(*failures.lock(), [], "the cap is not a serve failure");
    }

    /// One snapshot pull of `b` by `a` through the listener and the requester's
    /// pull, and what each end came to.
    async fn pull_through(
        a: &Engine,
        b: &Engine,
        scope: Option<CollectionId>,
        policy: kimmy_storage::SnapshotPolicy,
    ) -> (Result<(), ProtocolError>, Result<SnapshotPulled, ProtocolError>) {
        pull_through_with(a, b, scope, policy, &mut PeerStalls::new()).await
    }

    /// [`pull_through`], resuming whatever pull `stalls` holds with `b`.
    async fn pull_through_with(
        a: &Engine,
        b: &Engine,
        scope: Option<CollectionId>,
        policy: kimmy_storage::SnapshotPolicy,
        stalls: &mut PeerStalls,
    ) -> (Result<(), ProtocolError>, Result<SnapshotPulled, ProtocolError>) {
        const SECRET: &str = "a-page-bytes-secret";
        const BINDING: &[u8] = b"a-page-bytes-binding";
        let (mut ours, theirs) = tokio::io::duplex(1 << 20);
        let serving = async {
            serve_peer(b, theirs, SECRET, BINDING, None, ServeBudgets::serving(), None).await
        };
        let pulling = async {
            open_handshake(a, &mut ours, SECRET, BINDING).await.unwrap();
            let clock = RoundClock::default();
            let deadline = Instant::now() + Duration::from_secs(300);
            let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
            let pulled = pull_snapshot(
                a,
                &mut ours,
                addr,
                b.node_id(),
                scope,
                policy,
                stalls,
                deadline,
                &clock,
            )
            .await;
            drop(ours);
            pulled
        };
        tokio::join!(serving, pulling)
    }

    /// **A scoped snapshot repair ends at the collection as it stood when it began, and
    /// frees the repair slot.** The receiver lacks collection `grow`; its sender keeps
    /// inserting monotonic ids faster than the pull walks (two pages of new rows between
    /// one page and the next). The pull used to chase that tail for ever, advancing every
    /// round and so never abandoned, and held the peer's one repair slot, so a second repair
    /// queued against the same peer was never handed out. Now the pull ends at the last key
    /// the collection had when its first page was served; the rows written after arrive by
    /// entries.
    #[tokio::test]
    async fn a_scoped_snapshot_repair_ends_at_the_collection_as_it_stood_and_frees_the_slot() {
        const SECRET: &str = "a-tail-chasing-secret";
        const BINDING: &[u8] = b"a-tail-chasing-binding";
        let a_dir = tempfile::tempdir().unwrap();
        let a = Engine::open(&a_dir.path().join("kimmy.redb")).unwrap();
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        let grow = b.create_collection("shop", "grow").unwrap();
        let quiet = b.create_collection("shop", "quiet").unwrap();
        b.insert(&quiet, bson::doc! { "_id": 0 }).unwrap();
        let rows = |from: i64, n: i64| -> Vec<bson::Document> {
            (from..from + n).map(|i| bson::doc! { "_id": i, "v": 1 }).collect()
        };
        let page = kimmy_storage::SNAPSHOT_PAGE as i64;
        // Three pages' worth when the repair begins.
        b.insert_many(&grow, rows(0, 3 * page)).unwrap();
        let mut next_id = 3 * page;
        let node = b.node_id();

        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(node, grow.id, Repair::Snapshot));
        assert!(stalls.plan_repair(node, quiet.id, Repair::Snapshot), "queued behind it");
        // The pull before the snapshot would bring all of it by entries: this member counts it as had, so that what is
        // here is what the snapshot brought.
        let counts_as_had = || a.absorb_witnessed(&b.witnessed_vector().unwrap()).unwrap();
        counts_as_had();
        let active = |stalls: &PeerStalls| stalls.repairs.get(&node).and_then(|r| r.active);
        // One page a round: the snapshot deadline is past, and it is checked between pages.
        // The round is the production one, so the slot is freed by its own call.
        async fn round(a: &Engine, b: &Engine, node: NodeId, stalls: &mut PeerStalls) {
            const SECRET: &str = "a-tail-chasing-secret";
            const BINDING: &[u8] = b"a-tail-chasing-binding";
            let (mut ours, theirs) = tokio::io::duplex(1 << 20);
            let serving =
                serve_peer(b, theirs, SECRET, BINDING, None, ServeBudgets::serving(), None);
            let asking = async {
                open_handshake(a, &mut ours, SECRET, BINDING).await.unwrap();
                let outcome = sync_round(
                    a,
                    &mut ours,
                    "127.0.0.1:1".parse().unwrap(),
                    node,
                    None,
                    stalls,
                    Instant::now(),
                    &RoundClock::default(),
                )
                .await;
                drop(ours);
                outcome
            };
            tokio::join!(serving, asking).1.expect("the round");
        }

        let mut freed_after = None;
        for n in 1..=30 {
            round(&a, &b, node, &mut stalls).await;
            if active(&stalls).is_none() {
                freed_after = Some(n);
                break;
            }
            assert_eq!(active(&stalls), Some((grow.id, Repair::Snapshot)), "round {n}");
            // The tail grows faster than the walk.
            b.insert_many(&grow, rows(next_id, 2 * page)).unwrap();
            next_id += 2 * page;
            counts_as_had();
        }
        let freed_after = freed_after.expect("30 rounds and the snapshot chased the tail still");
        assert!(freed_after <= 4, "it walks the three pages it began with: {freed_after}");
        // The next round hands the queued repair out (a document: its one page completes it).
        round(&a, &b, node, &mut stalls).await;
        let handed = a.get_collection("shop", "quiet").expect("the queued repair ran");
        assert_eq!(a.count_by_id(handed.id).unwrap(), Some(1));
        // What was written after it began is not in the snapshot's pull: it comes by entries.
        let received = a.get_collection("shop", "grow").unwrap();
        assert_eq!(a.count_by_id(received.id).unwrap(), Some(3 * page as u64));
    }

    /// The v0.51.0 stall (ADR-249): 600 documents of 130 KiB, whose first page
    /// was 68 MB, over a frame, so the listener refused it and the pull failed
    /// for good. Pages are cut by bytes now (`SNAPSHOT_PAGE_BYTES`), and the
    /// whole-database, scoped and converge pulls complete. A document no page can
    /// carry is answered with a `Fault` naming it, not a closed connection.
    #[tokio::test]
    async fn snapshot_pages_of_large_documents_cross_within_a_frame() {
        use kimmy_storage::SnapshotPolicy::{All, Converge};
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        let coll = b.create_collection("shop", "wide").unwrap();
        let pad = "x".repeat(130 * 1024);
        for chunk in 0..6i64 {
            let docs = (0..100i64)
                .map(|i| bson::doc! { "_id": chunk * 100 + i, "pad": pad.clone() })
                .collect();
            b.insert_many(&coll, docs).unwrap();
        }
        for scope in [None, Some(coll.id)] {
            let a_dir = tempfile::tempdir().unwrap();
            let a = Engine::open(&a_dir.path().join("kimmy.redb")).unwrap();
            let (served, pulled) = pull_through(&a, &b, scope, All).await;
            // The requester closing after its last page is the listener's end.
            assert!(matches!(served, Ok(()) | Err(ProtocolError::Closed)), "{served:?}");
            let pulled = pulled.unwrap();
            assert!(pulled.complete, "the pull completes");
            let held = a.get_collection("shop", "wide").unwrap();
            assert_eq!(a.count(&held, kimmy_storage::WalkScope::Request).unwrap(), 600);
            // A converge pull of what it holds crosses as well.
            let (served, pulled) = pull_through(&a, &b, Some(held.id), Converge).await;
            assert!(matches!(served, Ok(()) | Err(ProtocolError::Closed)), "{served:?}");
            assert!(pulled.unwrap().complete, "a converge pull completes");
        }

        // A document larger than a page holds: refused by name.
        b.set_snapshot_room_for_test(Some(64 * 1024));
        let a_dir = tempfile::tempdir().unwrap();
        let a = Engine::open(&a_dir.path().join("kimmy.redb")).unwrap();
        let (served, pulled) = pull_through(&a, &b, Some(coll.id), All).await;
        b.set_snapshot_room_for_test(None);
        assert!(
            matches!(&served, Err(ProtocolError::Local(why)) if why.contains("cannot cross")),
            "the listener ends the connection: {served:?}"
        );
        match pulled {
            Err(ProtocolError::Fault(reason)) => {
                assert!(
                    reason.contains("document with _id Int64(0)")
                        && reason.contains("cannot cross"),
                    "{reason}"
                );
            }
            other => {
                panic!("expected a Fault naming the document, got {:?}", other.map(|p| p.complete))
            }
        }
    }

    /// The listener says a row's refusal at `WARN` once per interval, and at `DEBUG`
    /// every other time the row is asked for: a document no page can carry is asked
    /// for again every round, and one line a round would fill the log.
    #[tokio::test]
    async fn a_refused_snapshot_row_is_warned_of_once_per_interval() {
        use kimmy_storage::SnapshotPolicy::All;
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        let coll = b.create_collection("shop", "refused").unwrap();
        // An `_id` no other test refuses: the table of what was said is the process's.
        b.insert(&coll, bson::doc! { "_id": 7_100_001i64, "pad": "x".repeat(130 * 1024) }).unwrap();
        b.set_snapshot_room_for_test(Some(64 * 1024));
        let lines = Lines::default();
        let seen = Arc::clone(&lines.0);
        let _not_alone = a_second_dispatcher();
        let _recording = tracing::subscriber::set_default(lines);
        for _ in 0..2 {
            let a_dir = tempfile::tempdir().unwrap();
            let a = Engine::open(&a_dir.path().join("kimmy.redb")).unwrap();
            let (served, _pulled) = pull_through(&a, &b, Some(coll.id), All).await;
            assert!(matches!(&served, Err(ProtocolError::Local(why)) if why.contains("7100001")));
        }
        b.set_snapshot_room_for_test(None);
        let warned = seen
            .lock()
            .unwrap()
            .iter()
            .filter(|(level, message, _)| {
                *level == tracing::Level::WARN
                    && message.contains("a snapshot page cannot be served")
            })
            .count();
        assert_eq!(warned, 1, "the refusal of the row is said once for two rounds");
    }

    /// The listener names the document of an entry no frame holds, and its collection, at `ERROR` once per interval,
    /// and counts every ask (ADR-311).
    #[tokio::test]
    async fn an_entry_no_frame_holds_is_named_once_per_interval_and_counted_at_every_ask() {
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        b.lift_admission_caps_for_test();
        let policy = kimmy_core::MergePolicy::Field;
        let coll = b.create_collection_with_policy("shop", "wide", policy, None).unwrap();
        let before = b.version_vector().unwrap();
        // The state has the long name three times for each of the numbers under it: 72 MB.
        let numbers: bson::Document = (0..99).map(|i| (format!("f{i}"), 1i32.into())).collect();
        b.insert(&coll, bson::doc! { "_id": 7i64, "n".repeat(240_000): numbers }).unwrap();

        let lines = Lines::default();
        let seen = Arc::clone(&lines.0);
        let _not_alone = a_second_dispatcher();
        let _recording = tracing::subscriber::set_default(lines);
        let a_dir = tempfile::tempdir().unwrap();
        let a = Engine::open(&a_dir.path().join("kimmy.redb")).unwrap();
        let ask = async || {
            const SECRET: &str = "an-unsendable-test-secret";
            const BINDING: &[u8] = b"an-unsendable-test-binding";
            let (mut ours, theirs) = tokio::io::duplex(1024 * 1024);
            let serving = async {
                serve_peer(&b, theirs, SECRET, BINDING, None, ServeBudgets::serving(), None).await
            };
            let asking = async {
                open_handshake(&a, &mut ours, SECRET, BINDING).await.unwrap();
                let (from, held) = (before.get(b.origin()), Some(before.clone()));
                let marked = Vec::new();
                let ask = Message::AskEntries { from, limit: 1, held, marked, partial: true };
                write_frame(&mut ours, &ask).await.unwrap();
                let answer = read_frame(&mut ours).await.unwrap();
                drop(ours);
                answer
            };
            tokio::join!(serving, asking).1
        };
        let errors = || -> Vec<String> {
            let seen = seen.lock().unwrap();
            let said = seen.iter().filter(|(level, ..)| *level == tracing::Level::ERROR);
            said.map(|(_, message, _)| message.clone()).collect()
        };
        for asks in 1..=3 {
            let answer = ask().await;
            assert!(matches!(answer, Message::BatchTooLarge { fits: 0 }), "{answer:.300?}");
            assert_eq!(b.unsendable(), asks);
        }
        let said = errors();
        assert_eq!(said.len(), 1, "{said:#?}");
        assert!(said[0].contains("the document with _id Int64(7) of shop.wide"), "{said:#?}");
    }

    /// The same through the listener with binary `_id`s of 4 KiB, which cross as
    /// arrays of integers, about ten bytes a byte: 512 documents of 110,000 bytes
    /// were counted within a page and crossed at 78.9 MB, so the listener could
    /// not write the page and the pull failed with no fault. Counted at the size
    /// they cross in, the pages are cut to fit and the pull completes.
    #[tokio::test]
    async fn snapshot_pages_of_large_binary_ids_cross_within_a_frame() {
        use kimmy_storage::SnapshotPolicy::All;
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        b.lift_admission_caps_for_test();
        let coll = b.create_collection("shop", "bin").unwrap();
        let pad = "x".repeat(110_000);
        for chunk in 0..8u32 {
            let docs = (0..64u32)
                .map(|i| {
                    let mut bytes = vec![0u8; 4096];
                    bytes[..4].copy_from_slice(&(chunk * 64 + i).to_be_bytes());
                    let id = bson::Binary { subtype: bson::spec::BinarySubtype::Generic, bytes };
                    bson::doc! { "_id": bson::Bson::Binary(id), "pad": pad.clone() }
                })
                .collect();
            b.insert_many(&coll, docs).unwrap();
        }
        let a_dir = tempfile::tempdir().unwrap();
        let a = Engine::open(&a_dir.path().join("kimmy.redb")).unwrap();
        let (served, pulled) = pull_through(&a, &b, Some(coll.id), All).await;
        assert!(matches!(served, Ok(()) | Err(ProtocolError::Closed)), "{served:?}");
        assert!(pulled.is_ok_and(|p| p.complete), "the pull completes");
        let held = a.get_collection("shop", "bin").unwrap();
        assert_eq!(a.count(&held, kimmy_storage::WalkScope::Request).unwrap(), 512);
    }

    /// A pushed window this node cannot apply is answered with a `Fault`
    /// naming why, not a hang-up. The pusher reports the member pending with
    /// what it reads; a closed connection told it only "peer closed the
    /// connection", on a member that had logged the reason.
    #[tokio::test]
    async fn a_push_that_cannot_be_applied_is_answered_with_the_reason() {
        let a_dir = tempfile::tempdir().unwrap();
        let a = Engine::open(&a_dir.path().join("kimmy.redb")).unwrap();
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        a.create_collection("shop", "orders").unwrap();
        let mut window =
            a.entries_for_peer(Hlc::ZERO, MAX_BATCH, kimmy_storage::WalkScope::Background).unwrap();
        // A creation whose body does not decode: an error from the apply
        // itself, after the batch passed every check the arm makes first.
        window.entries[0].body = Some(vec![0xde, 0xad]);

        const SECRET: &str = "a-push-test-secret";
        const BINDING: &[u8] = b"a-push-test-binding";
        let (mut ours, theirs) = tokio::io::duplex(MAX_FRAME);
        let serving = async {
            serve_peer(&b, theirs, SECRET, BINDING, None, ServeBudgets::serving(), None).await
        };
        let pushing = async {
            open_handshake(&a, &mut ours, SECRET, BINDING).await.unwrap();
            let push = Message::Push {
                entries: window.entries,
                scanned_to: window.scanned_to,
                exhausted: window.exhausted,
                versions: a.version_vector().unwrap(),
            };
            write_frame(&mut ours, &push).await.unwrap();
            read_frame(&mut ours).await
        };
        let (served, answer) = tokio::join!(serving, pushing);

        match answer {
            Ok(Message::Fault(reason)) => {
                assert!(reason.contains("could not be applied"), "{reason}");
            }
            other => panic!("expected a Fault naming the reason, got {other:?}"),
        }
        assert!(matches!(served, Err(ProtocolError::Malformed(_))), "{served:?}");
        assert!(b.get_collection("shop", "orders").is_err(), "nothing was applied");
    }

    /// Push `entries` to `b` through the served arm, with a push hook, and hand
    /// back what the hook was given (summed) and whether the push failed.
    async fn push_counted(
        b: &Engine,
        versions: VersionVector,
        entries: Vec<OplogEntry>,
    ) -> (SyncOutcome, bool) {
        const SECRET: &str = "a-push-count-secret";
        const BINDING: &[u8] = b"a-push-count-binding";
        let pusher_dir = tempfile::tempdir().unwrap();
        let pusher = Engine::open(&pusher_dir.path().join("kimmy.redb")).unwrap();
        let seen = Arc::new(std::sync::Mutex::new(SyncOutcome::default()));
        let hook: PushHook = Arc::new({
            let seen = Arc::clone(&seen);
            move |outcome: &SyncOutcome| {
                let mut seen = seen.lock().unwrap();
                seen.ddl_refused += outcome.ddl_refused;
                seen.ddl_declined += outcome.ddl_declined;
                seen.unknown_collection += outcome.unknown_collection;
                seen.deferred += outcome.deferred;
            }
        });
        let (mut ours, theirs) = tokio::io::duplex(MAX_FRAME);
        let serving = async {
            serve_peer(b, theirs, SECRET, BINDING, Some(&hook), ServeBudgets::serving(), None).await
        };
        let pushing = async {
            open_handshake(&pusher, &mut ours, SECRET, BINDING).await.unwrap();
            let scanned_to = entries.last().unwrap().stamp.hlc;
            let push = Message::Push { entries, scanned_to, exhausted: false, versions };
            write_frame(&mut ours, &push).await.unwrap();
            let answer = read_frame(&mut ours).await;
            drop(ours);
            answer
        };
        let (_, answer) = tokio::join!(serving, pushing);
        assert!(
            !kimmy_storage::sync::count_hooks::armed(),
            "the injected failure was never reached"
        );
        let failed = matches!(answer, Ok(Message::Fault(_)));
        let seen = std::mem::take(&mut *seen.lock().unwrap());
        (seen, failed)
    }

    /// Serve one connection over an in-memory stream, driven from the other
    /// end by `client`, and return the reasons the serve reported failing.
    async fn serve_failures<F, Fut>(client: F) -> Vec<ServeFailure>
    where
        F: FnOnce(tokio::io::DuplexStream, Arc<Engine>) -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        const SECRET: &str = "a-serve-failure-secret";
        const BINDING: &[u8] = b"a-serve-failure-binding";
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let client_dir = tempfile::tempdir().unwrap();
        let peer = Arc::new(Engine::open(&client_dir.path().join("kimmy.redb")).unwrap());
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let hook: ServeFailHook = {
            let seen = Arc::clone(&seen);
            Arc::new(move |reason| seen.lock().unwrap().push(reason))
        };
        let (ours, theirs) = tokio::io::duplex(MAX_FRAME);
        let serving = serve_connection(
            &engine,
            theirs,
            SECRET,
            BINDING,
            None,
            Some(&hook),
            "peer",
            ServeBudgets::serving(),
            None,
        );
        tokio::join!(serving, client(ours, peer));
        std::mem::take(&mut *seen.lock().unwrap())
    }

    #[tokio::test]
    async fn a_peer_that_goes_away_mid_exchange_is_a_serve_failure_counted_as_io() {
        // The pusher that stops waiting: its request arrives, and the answer
        // meets a closed connection. This is the `Broken pipe` of rounds
        // 0380-0400, which reached nothing but a WARN line.
        let seen = serve_failures(|mut ours, peer| async move {
            open_handshake(&peer, &mut ours, "a-serve-failure-secret", b"a-serve-failure-binding")
                .await
                .unwrap();
            write_frame(
                &mut ours,
                &Message::AskVersions { facts: None, facts_gen: None, echo: None },
            )
            .await
            .unwrap();
            drop(ours);
        })
        .await;
        assert_eq!(seen, vec![ServeFailure::Io]);
    }

    #[tokio::test]
    async fn a_member_with_a_different_secret_is_a_serve_failure_counted_as_unauthenticated() {
        // What a real member does on a proof it cannot verify: it hangs up
        // after reading ours, before sending its own. That close used to read
        // as the ordinary end of a contact, so a member with the wrong secret
        // was never counted at all.
        let seen = serve_failures(|mut ours, peer| async move {
            let refused =
                open_handshake(&peer, &mut ours, "a-different-secret", b"a-serve-failure-binding")
                    .await;
            assert!(matches!(refused, Err(ProtocolError::Unauthenticated)), "{refused:?}");
            drop(ours);
        })
        .await;
        assert_eq!(seen, vec![ServeFailure::Unauthenticated]);
    }

    #[tokio::test]
    async fn a_peer_whose_proof_is_wrong_is_a_serve_failure_counted_as_unauthenticated() {
        let seen = serve_failures(|mut ours, peer| async move {
            write_frame(
                &mut ours,
                &Message::Hello {
                    node: peer.node_id(),
                    nonce: nonce(peer.node_id()),
                    protocol: Some(crate::protocol::PROTOCOL),
                    schema: Some(crate::protocol::SCHEMA),
                    epoch: Some(peer.epoch()),
                    probe: false,
                },
            )
            .await
            .unwrap();
            assert!(matches!(read_frame(&mut ours).await.unwrap(), Message::Welcome { .. }));
            write_frame(&mut ours, &Message::Confirm { proof: vec![0; 32] }).await.unwrap();
            // Held open until the server has answered, so the failure is the
            // proof and not a closed connection.
            let _ = read_frame(&mut ours).await;
        })
        .await;
        assert_eq!(seen, vec![ServeFailure::Unauthenticated]);
    }

    /// Write `message` as a 0.52 build did, which has no `protocol` field at all:
    /// the key is absent from the frame, not present as null.
    async fn write_frame_without_protocol<W: AsyncWrite + Unpin>(
        writer: &mut W,
        message: &Message,
    ) {
        write_frame_without(writer, message, "protocol").await;
    }

    /// Writes `message` as a build whose frame has no `field` writes it.
    async fn write_frame_without<W: AsyncWrite + Unpin>(
        writer: &mut W,
        message: &Message,
        field: &str,
    ) {
        use tokio::io::AsyncWriteExt;
        let mut document = bson::serialize_to_document(message).unwrap();
        let mut removed = false;
        for (_, variant) in document.iter_mut() {
            if let bson::Bson::Document(fields) = variant {
                removed |= fields.remove(field).is_some();
            }
        }
        assert!(removed, "the message carries a {field} field to leave out");
        let body = bson::serialize_to_vec(&document).unwrap();
        writer.write_all(&(body.len() as u32).to_be_bytes()).await.unwrap();
        writer.write_all(&body).await.unwrap();
        writer.flush().await.unwrap();
    }

    /// A `Hello` that names no protocol, which is a 0.52 build's.
    #[tokio::test]
    async fn a_hello_without_a_protocol_is_refused_by_name_and_the_refuser_sends_the_fault() {
        const SECRET: &str = "a-release-secret";
        const BINDING: &[u8] = b"a-release-binding";
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let (mut ours, mut theirs) = tokio::io::duplex(MAX_FRAME);
        let peer = kimmy_core::NodeId::generate();
        let refusing = accept_handshake(&engine, &mut theirs, SECRET, BINDING, None);
        let asking = async {
            write_frame_without_protocol(
                &mut ours,
                &Message::Hello {
                    node: peer,
                    nonce: nonce(peer),
                    protocol: Some(0),
                    schema: Some(crate::protocol::SCHEMA),
                    epoch: None,
                    probe: false,
                },
            )
            .await;
            read_frame(&mut ours).await.unwrap()
        };
        let (refused, answer) =
            tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(refusing, asking) })
                .await
                .expect("the refusal ends the handshake");
        let Err(ProtocolError::Release(reason)) = refused else {
            panic!("expected a release refusal, got {refused:?}");
        };
        assert_eq!(
            reason,
            format!(
                "this member speaks cluster protocol {} (KimmyDB {}); the peer speaks none \
                 (0.52.x or older); every member must run one release",
                crate::protocol::PROTOCOL,
                kimmy_core::build::PUSH_NOTIFY_PROTOCOL_RELEASE
            )
        );
        assert_eq!(answer, Message::Fault(reason));
    }

    /// A `Hello` that names another protocol is refused the same way, naming it.
    #[tokio::test]
    async fn a_hello_naming_another_protocol_is_refused_naming_both() {
        const SECRET: &str = "a-release-secret";
        const BINDING: &[u8] = b"a-release-binding";
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let (mut ours, mut theirs) = tokio::io::duplex(MAX_FRAME);
        let peer = kimmy_core::NodeId::generate();
        let refusing = accept_handshake(&engine, &mut theirs, SECRET, BINDING, None);
        let asking = async {
            write_frame(
                &mut ours,
                &Message::Hello {
                    node: peer,
                    nonce: nonce(peer),
                    protocol: Some(2),
                    schema: Some(crate::protocol::SCHEMA),
                    epoch: None,
                    probe: false,
                },
            )
            .await
            .unwrap();
            read_frame(&mut ours).await.unwrap()
        };
        let (refused, answer) = tokio::join!(refusing, asking);
        assert!(matches!(refused, Err(ProtocolError::Release(_))), "{refused:?}");
        let Message::Fault(reason) = answer else { panic!("expected a Fault, got {answer:?}") };
        let ours = format!("protocol {}", crate::protocol::PROTOCOL);
        assert!(reason.contains(&ours) && reason.contains("cluster protocol 2"), "{reason}");
    }

    /// Protocol 8 refuses a protocol-7 peer cleanly at the handshake, naming both.
    #[tokio::test]
    async fn a_hello_naming_protocol_7_is_refused_by_protocol_8() {
        const SECRET: &str = "a-release-secret";
        const BINDING: &[u8] = b"a-release-binding";
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let (mut ours, mut theirs) = tokio::io::duplex(MAX_FRAME);
        let peer = kimmy_core::NodeId::generate();
        let refusing = accept_handshake(&engine, &mut theirs, SECRET, BINDING, None);
        let asking = async {
            write_frame(
                &mut ours,
                &Message::Hello {
                    node: peer,
                    nonce: nonce(peer),
                    protocol: Some(7),
                    schema: Some(crate::protocol::SCHEMA),
                    epoch: Some(kimmy_core::Epoch::from_u64(1)),
                    probe: false,
                },
            )
            .await
            .unwrap();
            read_frame(&mut ours).await.unwrap()
        };
        let (refused, answer) =
            tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(refusing, asking) })
                .await
                .expect("protocol 7 refusal ends the handshake promptly");
        assert!(matches!(refused, Err(ProtocolError::Release(_))), "{refused:?}");
        let Message::Fault(reason) = answer else { panic!("expected a Fault, got {answer:?}") };
        assert!(
            reason.contains("cluster protocol 8 (KimmyDB 0.67.0)")
                && reason.contains("cluster protocol 7"),
            "{reason}"
        );
    }

    /// A `Welcome` that names no protocol is refused by the initiator, which
    /// sends the Fault before it answers the challenge.
    #[tokio::test]
    async fn a_welcome_without_a_protocol_is_refused_by_name_and_the_refuser_sends_the_fault() {
        const SECRET: &str = "a-release-secret";
        const BINDING: &[u8] = b"a-release-binding";
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let (mut ours, mut theirs) = tokio::io::duplex(MAX_FRAME);
        let peer = kimmy_core::NodeId::generate();
        let refusing = open_handshake(&engine, &mut theirs, SECRET, BINDING);
        let answering = async {
            let Message::Hello { nonce: asked, protocol, .. } =
                read_frame(&mut ours).await.unwrap()
            else {
                panic!("expected a Hello");
            };
            assert_eq!(protocol, Some(crate::protocol::PROTOCOL));
            write_frame_without_protocol(
                &mut ours,
                &Message::Welcome {
                    node: peer,
                    nonce: nonce(peer),
                    proof: prove(SECRET, &asked, BINDING),
                    protocol: Some(0),
                    schema: Some(crate::protocol::SCHEMA),
                    epoch: None,
                    guard: None,
                },
            )
            .await;
            read_frame(&mut ours).await.unwrap()
        };
        let (refused, answer) = tokio::join!(refusing, answering);
        let Err(ProtocolError::Release(reason)) = refused else {
            panic!("expected a release refusal, got {refused:?}");
        };
        assert!(reason.contains("the peer speaks none (0.52.x or older)"), "{reason}");
        assert_eq!(answer, Message::Fault(reason));
    }

    /// A `Hello` of this protocol naming another storage schema, or none, is refused by name: a
    /// member upgraded, or put back to a copy of its old store, apart from the rest (ADR-286).
    #[tokio::test]
    async fn a_hello_naming_another_schema_or_none_is_refused_naming_both() {
        const SECRET: &str = "a-release-secret";
        const BINDING: &[u8] = b"a-release-binding";
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        for (theirs, says) in [
            (
                Some(crate::protocol::SCHEMA - 1),
                format!("the peer keeps storage schema {}", crate::protocol::SCHEMA - 1),
            ),
            (None, "the peer names none".to_string()),
        ] {
            let (mut ours, mut theirs_end) = tokio::io::duplex(MAX_FRAME);
            let peer = kimmy_core::NodeId::generate();
            let refusing = accept_handshake(&engine, &mut theirs_end, SECRET, BINDING, None);
            let asking = async {
                let hello = Message::Hello {
                    node: peer,
                    nonce: nonce(peer),
                    protocol: Some(crate::protocol::PROTOCOL),
                    schema: theirs.or(Some(0)),
                    epoch: Some(kimmy_core::Epoch::from_u64(1)),
                    probe: false,
                };
                if theirs.is_some() {
                    write_frame(&mut ours, &hello).await.unwrap();
                } else {
                    write_frame_without(&mut ours, &hello, "schema").await;
                }
                read_frame(&mut ours).await.unwrap()
            };
            let (refused, answer) = tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(refusing, asking)
            })
            .await
            .expect("the refusal ends the handshake");
            let Err(ProtocolError::Release(reason)) = refused else {
                panic!("expected a release refusal, got {refused:?}");
            };
            assert!(
                reason.starts_with(&format!(
                    "this member keeps storage schema {} (KimmyDB {})",
                    crate::protocol::SCHEMA,
                    kimmy_core::build::SCHEMA_19_RELEASE
                )),
                "{reason}"
            );
            assert!(reason.contains(&says), "{reason}");
            assert_eq!(answer, Message::Fault(reason));
            assert_eq!(
                engine.newest_epoch(peer).unwrap(),
                kimmy_core::Epoch::ZERO,
                "nothing was recorded"
            );
        }
    }

    /// The dialler refuses a `Welcome` naming another storage schema the same way, before it
    /// answers the challenge, and says so to the peer.
    #[tokio::test]
    async fn a_welcome_naming_another_schema_is_refused_by_the_dialler() {
        const SECRET: &str = "a-release-secret";
        const BINDING: &[u8] = b"a-release-binding";
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let (mut ours, mut theirs) = tokio::io::duplex(MAX_FRAME);
        let peer = kimmy_core::NodeId::generate();
        let refusing = open_handshake(&engine, &mut theirs, SECRET, BINDING);
        let answering = async {
            let Message::Hello { nonce: asked, schema, .. } = read_frame(&mut ours).await.unwrap()
            else {
                panic!("expected a Hello");
            };
            assert_eq!(schema, Some(crate::protocol::SCHEMA), "the dialler names its schema");
            write_frame(
                &mut ours,
                &Message::Welcome {
                    node: peer,
                    nonce: nonce(peer),
                    proof: prove(SECRET, &asked, BINDING),
                    protocol: Some(crate::protocol::PROTOCOL),
                    schema: Some(crate::protocol::SCHEMA + 1),
                    epoch: Some(kimmy_core::Epoch::from_u64(1)),
                    guard: None,
                },
            )
            .await
            .unwrap();
            read_frame(&mut ours).await.unwrap()
        };
        let (refused, answer) = tokio::join!(refusing, answering);
        let Err(ProtocolError::Release(reason)) = refused else {
            panic!("expected a release refusal, got {refused:?}");
        };
        assert!(
            reason.contains(&format!(
                "the peer keeps storage schema {}",
                crate::protocol::SCHEMA + 1
            )),
            "{reason}"
        );
        assert_eq!(answer, Message::Fault(reason));
        assert_eq!(
            engine.newest_epoch(peer).unwrap(),
            kimmy_core::Epoch::ZERO,
            "nothing was recorded"
        );
    }

    #[tokio::test]
    async fn a_frame_the_server_cannot_read_is_a_serve_failure_counted_as_malformed() {
        let seen = serve_failures(|mut ours, _| async move {
            use tokio::io::AsyncWriteExt;
            ours.write_all(&4u32.to_be_bytes()).await.unwrap();
            ours.write_all(b"junk").await.unwrap();
            let _ = read_frame(&mut ours).await;
        })
        .await;
        assert_eq!(seen, vec![ServeFailure::Malformed]);
    }

    #[tokio::test]
    async fn a_peer_that_closes_between_requests_is_not_a_serve_failure() {
        let seen = serve_failures(|mut ours, peer| async move {
            open_handshake(&peer, &mut ours, "a-serve-failure-secret", b"a-serve-failure-binding")
                .await
                .unwrap();
            write_frame(
                &mut ours,
                &Message::AskVersions { facts: None, facts_gen: None, echo: None },
            )
            .await
            .unwrap();
            let _ = read_frame(&mut ours).await.unwrap();
            drop(ours);
        })
        .await;
        assert_eq!(seen, Vec::new(), "a clean close is how every contact ends");
    }

    #[test]
    fn an_apply_that_fails_on_this_nodes_storage_is_local_and_on_the_peers_entry_is_not() {
        use kimmy_storage::StorageError as E;
        assert!(is_local_failure(&E::Io(std::io::ErrorKind::StorageFull.into())));
        assert!(is_local_failure(&E::Database("no space".into())));
        assert!(!is_local_failure(&E::Corrupt("document too short".into())));
    }

    /// A test hook never fires against another test: it is keyed by an engine's random node id, not by an address
    /// that a concurrent test can be given a moment later.
    #[test]
    fn a_hook_set_for_one_engine_never_fires_for_another() {
        let (one, other) = (NodeId::from_bytes([21; 16]), NodeId::from_bytes([22; 16]));
        let stopping = test_hooks::ClockStoppingAfterApply::against(one);
        assert!(!test_hooks::clock_stops_after_apply(other), "not another engine");
        assert_eq!(stopping.hits(), 0, "and not counted");
        assert!(test_hooks::clock_stops_after_apply(one));
        assert_eq!(stopping.hits(), 1);
        drop(stopping);
        assert!(!test_hooks::clock_stops_after_apply(one), "cleared on drop");
    }

    /// U1's refusal is neither the peer's frame nor this node's storage: if one surfaces as an error
    /// anyway it becomes a `ClockStop`, which is not a serve failure and is not counted as malformed.
    #[test]
    fn a_clock_refusal_that_surfaces_as_an_error_is_nobodys_failure() {
        use kimmy_storage::StorageError as E;
        let stop = kimmy_storage::ClockStop {
            origin: kimmy_core::Origin {
                node: NodeId::from_bytes([3; 16]),
                epoch: kimmy_core::Epoch::ZERO,
            },
            stamp: kimmy_core::Stamp::new(
                Hlc::new(9, 0),
                NodeId::from_bytes([3; 16]),
                kimmy_core::Epoch::ZERO,
            ),
            reason: kimmy_storage::ClockRefusal::Vv,
            due_in_ms: 5,
        };
        let refusal = || E::ClockRefused(Box::new(stop.clone()));
        let mapped = from_storage(refusal(), ProtocolError::Malformed);
        assert!(matches!(mapped, ProtocolError::ClockStop(_)), "not Malformed: {mapped:?}");
        let mapped = from_storage(refusal(), ProtocolError::Local);
        assert!(matches!(mapped, ProtocolError::ClockStop(_)), "not Local: {mapped:?}");
        assert_eq!(ServeFailure::of(&mapped), None, "not a serve failure of anyone");
        assert!(!is_local_failure(&refusal()), "and not this node's storage");
    }

    #[test]
    fn every_protocol_error_but_a_clean_close_is_a_serve_failure_with_its_own_label() {
        let cases = [
            (ProtocolError::Closed, None),
            (ProtocolError::Io(std::io::ErrorKind::BrokenPipe.into()), Some(ServeFailure::Io)),
            (ProtocolError::TimedOut("handshake".into()), Some(ServeFailure::Timeout)),
            (ProtocolError::Malformed("x".into()), Some(ServeFailure::Malformed)),
            (ProtocolError::TooLarge { size: MAX_FRAME + 1 }, Some(ServeFailure::Malformed)),
            (ProtocolError::Local("disk full".into()), Some(ServeFailure::Local)),
            (ProtocolError::Unauthenticated, Some(ServeFailure::Unauthenticated)),
            (ProtocolError::Fault("x".into()), Some(ServeFailure::Fault)),
            (ProtocolError::Release("x".into()), Some(ServeFailure::Release)),
        ];
        for (error, expected) in cases {
            assert_eq!(ServeFailure::of(&error), expected, "{error}");
        }
        let labels: std::collections::HashSet<_> =
            ServeFailure::ALL.iter().map(|r| r.label()).collect();
        assert_eq!(labels.len(), ServeFailure::COUNT, "one label each");
        for (slot, reason) in ServeFailure::ALL.iter().enumerate() {
            assert_eq!(reason.slot(), slot, "ALL is in slot order");
        }
    }

    /// The same window pushed twice is applied once: the second push finds
    /// the collection and the index held, entries and all, commits nothing
    /// for them, and reports them held rather than applied. Applied is what
    /// `kimmy_sync_ddl_applied_total{via="push"}` counts, and held what
    /// `kimmy_sync_ddl_held_total{via="push"}` does, so the overlap of a
    /// burst's windows still shows (ADR-143) without reading as work done.
    #[tokio::test]
    async fn a_window_pushed_twice_reports_its_schema_changes_applied_then_held() {
        let a_dir = tempfile::tempdir().unwrap();
        let a = Engine::open(&a_dir.path().join("kimmy.redb")).unwrap();
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        a.create_collection("shop", "orders").unwrap();
        let field = |p: &str| kimmy_core::IndexField { path: p.into(), descending: false };
        a.create_index("shop", "orders", vec![field("a")], false, Some("by_a".into())).unwrap();
        let window =
            a.entries_for_peer(Hlc::ZERO, MAX_BATCH, kimmy_storage::WalkScope::Background).unwrap();
        let versions = a.version_vector().unwrap();

        const SECRET: &str = "a-push-twice-secret";
        const BINDING: &[u8] = b"a-push-twice-binding";
        let hooked = Arc::new(std::sync::Mutex::new(Vec::new()));
        let hook: PushHook = Arc::new({
            let hooked = Arc::clone(&hooked);
            move |outcome: &SyncOutcome| {
                hooked.lock().unwrap().push((outcome.ddl, outcome.ddl_held))
            }
        });
        let (mut ours, theirs) = tokio::io::duplex(MAX_FRAME);
        let serving = async {
            serve_peer(&b, theirs, SECRET, BINDING, Some(&hook), ServeBudgets::serving(), None)
                .await
        };
        let pushing = async {
            open_handshake(&a, &mut ours, SECRET, BINDING).await.unwrap();
            let mut answered = Vec::new();
            for _ in 0..2 {
                let push = Message::Push {
                    entries: window.entries.clone(),
                    scanned_to: window.scanned_to,
                    exhausted: window.exhausted,
                    versions: versions.clone(),
                };
                write_frame(&mut ours, &push).await.unwrap();
                match read_frame(&mut ours).await.unwrap() {
                    Message::Pushed { ddl, ddl_held, .. } => answered.push((ddl, ddl_held)),
                    other => panic!("expected Pushed, got {other:?}"),
                }
            }
            drop(ours);
            answered
        };
        let (_, answered) = tokio::join!(serving, pushing);

        assert_eq!(
            answered,
            vec![(2, 0), (0, 2)],
            "the collection and the index, applied, then held"
        );
        assert_eq!(*hooked.lock().unwrap(), vec![(2, 0), (0, 2)], "and counted so");
    }

    /// The window a pull re-serves `into` from `from` after a push: above what
    /// `into` witnesses of each origin.
    fn re_served(into: &Engine, window: &[OplogEntry]) -> Vec<OplogEntry> {
        let held = into.witnessed_vector().unwrap();
        window.iter().filter(|e| e.stamp.hlc > held.get(e.stamp.origin())).cloned().collect()
    }

    /// A drop declined in a push that then fails is counted by the push, once:
    /// the pulled delivery of the same drop after it is a replay (ADR-177).
    #[tokio::test]
    async fn a_decline_in_a_push_that_fails_is_counted_once_with_its_pulled_replay() {
        let a_dir = tempfile::tempdir().unwrap();
        let a = Engine::open(&a_dir.path().join("kimmy.redb")).unwrap();
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        a.create_collection("shop", "orders").unwrap();
        let field = |p: &str| kimmy_core::IndexField { path: p.into(), descending: false };
        a.create_index("shop", "orders", vec![field("a")], false, Some("by_a".into())).unwrap();
        let theirs = a.version_vector().unwrap();
        let first =
            a.entries_for_peer(Hlc::ZERO, MAX_BATCH, kimmy_storage::WalkScope::Background).unwrap();
        b.apply_peer_batch(&theirs, &first.entries[..1], first.entries[0].stamp.hlc, false)
            .unwrap();
        a.drop_index("shop", "orders", "by_a").unwrap();
        a.create_index("shop", "orders", vec![field("b")], false, Some("by_a".into())).unwrap();
        let whole =
            a.entries_for_peer(Hlc::ZERO, MAX_BATCH, kimmy_storage::WalkScope::Background).unwrap();
        let drop =
            whole.entries.iter().find(|e| e.kind == kimmy_core::OpKind::DropIndex).unwrap().clone();
        let recreate = whole.entries.last().unwrap().clone();
        let theirs = a.version_vector().unwrap();
        b.apply_peer_batch(&theirs, std::slice::from_ref(&recreate), recreate.stamp.hlc, false)
            .unwrap();
        let mut broken = whole.entries[0].clone();
        broken.stamp = kimmy_core::Stamp::new(
            Hlc::new(drop.stamp.hlc.wall_ms + 1, 0),
            drop.stamp.node,
            drop.stamp.epoch,
        );
        broken.body = Some(vec![0xde, 0xad]);
        let mut versions = theirs.clone();
        versions.insert(a.origin(), Hlc::new(drop.stamp.hlc.wall_ms + 10_000, 0));

        let (pushed, failed) = push_counted(&b, versions, vec![drop.clone(), broken]).await;
        assert!(failed, "the push fails after the decline");
        let replay = re_served(&b, std::slice::from_ref(&drop));
        let pulled = match replay.last() {
            Some(last) => b.apply_peer_batch(&theirs, &replay, last.stamp.hlc, false).unwrap(),
            None => SyncOutcome::default(),
        };
        assert_eq!(
            pushed.ddl_declined + pulled.ddl_declined,
            1,
            "push {pushed:?}, then pulled {pulled:?}"
        );
    }

    /// A refusal a push's own earlier commit covered, in a push that then
    /// fails, is counted by the push: the pull after it starts above it.
    #[tokio::test]
    async fn a_refusal_a_failing_push_covered_is_counted_by_the_push() {
        let dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let orders = b.create_collection("shop", "orders").unwrap();
        let origin = node(3);
        let (_, window) = a_window_with_a_refused_index(&orders, origin);
        let refused = window[1].clone();
        // A definition B can apply, after the refusal and from the same origin:
        // its append raises B's witnessed vector past the refusal.
        let mut applied = refused.clone();
        let mut create: kimmy_core::IndexCreate =
            bson::deserialize_from_slice(applied.body.as_ref().unwrap()).unwrap();
        create.index.name = "by_a".into();
        create.index.id = kimmy_core::IndexMeta::derive_id("by_a");
        create.index.unique = false;
        create.index.enforcement = kimmy_core::Enforcement::Local;
        applied.body = Some(bson::serialize_to_vec(&create).unwrap());
        applied.stamp =
            kimmy_core::Stamp::new(Hlc::new(refused.stamp.hlc.wall_ms + 1, 0), origin, Epoch::ZERO);
        let mut broken = applied.clone();
        broken.stamp =
            kimmy_core::Stamp::new(Hlc::new(refused.stamp.hlc.wall_ms + 2, 0), origin, Epoch::ZERO);
        broken.body = Some(vec![0xde, 0xad]);
        let versions = vector(&[(origin, 9_000)]);
        let window = vec![refused, applied, broken];

        let (pushed, failed) = push_counted(&b, versions.clone(), window.clone()).await;
        assert!(failed, "the push fails after the covering commit");
        assert!(b.get_collection("shop", "orders").unwrap().index("by_a").is_some());
        let again = re_served(&b, &window[..2]);
        let pulled = match again.last() {
            Some(last) => b.apply_peer_batch(&versions, &again, last.stamp.hlc, false).unwrap(),
            None => SyncOutcome::default(),
        };
        assert_eq!(
            pushed.ddl_refused + pulled.ddl_refused,
            1,
            "push {pushed:?}, then pulled {pulled:?}"
        );
    }

    /// A push whose apply fails after its last commit counts what it refused,
    /// as the same push succeeding would: nothing of the window is delivered
    /// again (ADR-177). The failure is injected where reporting a committed
    /// run can fail, through storage's `test-hooks`.
    #[tokio::test]
    async fn a_push_that_fails_after_its_last_commit_counts_what_it_refused() {
        let dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let orders = b.create_collection("shop", "orders").unwrap();
        let origin = node(3);
        let (versions, window) = a_window_with_a_refused_index(&orders, origin);

        kimmy_storage::sync::count_hooks::fail_next(
            kimmy_storage::sync::count_hooks::Fail::AfterLastCommit,
        );
        let (pushed, failed) = push_counted(&b, versions.clone(), window.clone()).await;
        assert!(failed, "the push fails after its last commit");
        let again = re_served(&b, &window);
        let pulled = match again.last() {
            Some(last) => b.apply_peer_batch(&versions, &again, last.stamp.hlc, false).unwrap(),
            None => SyncOutcome::default(),
        };
        assert_eq!(
            pushed.ddl_refused + pulled.ddl_refused,
            1,
            "push {pushed:?}, then pulled {pulled:?}"
        );
    }

    /// A window for a round against a fake peer: an insert into `orders`, and
    /// an index creation this node refuses (coordinated enforcement is
    /// unsupported), so the apply has a refused definition to count.
    fn a_window_with_a_refused_index(
        orders: &kimmy_storage::CollectionMeta,
        origin: NodeId,
    ) -> (VersionVector, Vec<OplogEntry>) {
        let insert = OplogEntry {
            stamp: kimmy_core::Stamp::new(Hlc::new(4_000, 0), origin, Epoch::ZERO),
            kind: kimmy_core::OpKind::Insert,
            collection: orders.id,
            doc_id: Some(kimmy_core::DocId::Int64(1)),
            body: Some(bson::serialize_to_vec(&bson::doc! { "_id": 1 }).unwrap()),
            meta: None,
        };
        let refused = kimmy_core::IndexCreate {
            db: "shop".into(),
            collection: "orders".into(),
            index: kimmy_core::IndexMeta {
                id: kimmy_core::IndexMeta::derive_id("coordinated"),
                name: "coordinated".into(),
                fields: vec![kimmy_core::IndexField { path: "a".into(), descending: false }],
                unique: true,
                enforcement: kimmy_core::Enforcement::Coordinated,
                multikey: false,
                expire_after_secs: None,
                partial_filter: None,
                created: None,
            },
        };
        let create = OplogEntry {
            stamp: kimmy_core::Stamp::new(Hlc::new(5_000, 0), origin, Epoch::ZERO),
            kind: kimmy_core::OpKind::CreateIndex,
            collection: orders.id,
            doc_id: None,
            body: Some(bson::serialize_to_vec(&refused).unwrap()),
            meta: None,
        };
        let mut theirs = VersionVector::new();
        theirs.insert(kimmy_core::Origin::new(origin, kimmy_core::Epoch::ZERO), Hlc::new(5_000, 0));
        (theirs, vec![insert, create])
    }

    /// A fake peer that answers at once: its vectors, the window, and, if
    /// `answer_divergence`, the divergence check the exhausted window asks
    /// for. Otherwise it holds the connection open and says nothing more.
    async fn a_prompt_peer(
        mut stream: tokio::io::DuplexStream,
        theirs: VersionVector,
        window: Vec<OplogEntry>,
        answer_divergence: bool,
    ) {
        match read_frame(&mut stream).await.unwrap() {
            Message::AskVersions { .. } => {}
            other => panic!("expected AskVersions, got {other:?}"),
        }
        let answer = Message::Vectors {
            servable: theirs.clone(),
            witnessed: theirs,
            facts: None,
            facts_gen: None,
            echo: None,
            replay_from: None,
            newest_epochs: Vec::new(),
        };
        write_frame(&mut stream, &answer).await.unwrap();
        match read_frame(&mut stream).await.unwrap() {
            Message::AskEntries { .. } => {}
            other => panic!("expected AskEntries, got {other:?}"),
        }
        let scanned_to = window.last().unwrap().stamp.hlc;
        write_frame(
            &mut stream,
            &Message::Entries {
                entries: window,
                scanned_to,
                exhausted: true,
                passed_through: None,
            },
        )
        .await
        .unwrap();
        let Ok(Message::AskDivergence { .. }) = read_frame(&mut stream).await else {
            return;
        };
        if !answer_divergence {
            tokio::time::sleep(Duration::from_secs(30)).await;
            return;
        }
        // Well inside the round's budget, and long enough for the runtime's
        // timer to see the deadline pass while the round waits: an answer in
        // the same instant would let even a deadline that charged the apply
        // go unnoticed.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let answer = Message::Divergence {
            collections: Vec::new(),
            probe_count: None,
            incarnations: Vec::new(),
            digests: None,
            digest_busy: false,
            definitions: None,
            register: None,
        };
        let _ = write_frame(&mut stream, &answer).await;
    }

    /// ADR-177: a round's own apply outlasting the round's deadline, against
    /// a peer that answered at once, is not the peer failing. The round
    /// succeeds, and what the apply refused is counted.
    #[tokio::test]
    async fn a_round_whose_own_apply_outlasts_the_deadline_against_a_prompt_peer_succeeds() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let orders = engine.create_collection("shop", "orders").unwrap();
        let (theirs, window) = a_window_with_a_refused_index(&orders, node(3));

        let (ours, peer_end) = tokio::io::duplex(MAX_FRAME);
        let peer = tokio::spawn(a_prompt_peer(peer_end, theirs, window, true));
        let mut stalls = PeerStalls::new();
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let limit = Duration::from_millis(200);
        test_hooks::APPLY_TAKES.with(|t| t.set(limit * 3));
        let round = sync_over_within(&engine, ours, addr, node(9), None, &mut stalls, limit).await;
        test_hooks::APPLY_TAKES.with(|t| t.set(Duration::ZERO));
        peer.await.unwrap();

        let outcome = round.expect("the peer answered at once; the apply's time is this node's");
        assert_eq!(outcome.applied, 1, "{outcome:?}");
        assert_eq!(stalls.take_applied().ddl_refused, 1, "the refused definition is counted");
        assert_eq!(engine.count(&orders, kimmy_storage::WalkScope::Request).unwrap(), 1);
    }

    /// Whatever real delay lands between deciding to apply and the closure
    /// that does it actually starting -- `block_in_place` provisioning a
    /// worker on a saturated multi-thread runtime, among others -- is
    /// neither this batch's own work nor a wait for the writer, and must
    /// not be misread as either. `BEFORE_APPLY_TAKES` stands in for it
    /// directly, since nothing in this process can reliably force a real
    /// scheduling delay of a chosen size.
    #[tokio::test]
    async fn apply_excludes_a_delay_before_its_own_closure_runs() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let orders = engine.create_collection("shop", "orders").unwrap();
        let origin = node(3);
        let insert = OplogEntry {
            stamp: kimmy_core::Stamp::new(Hlc::new(4_000, 0), origin, Epoch::ZERO),
            kind: kimmy_core::OpKind::Insert,
            collection: orders.id,
            doc_id: Some(kimmy_core::DocId::Int64(1)),
            body: Some(bson::serialize_to_vec(&bson::doc! { "_id": 1 }).unwrap()),
            meta: None,
        };
        let mut theirs = VersionVector::new();
        theirs.insert(kimmy_core::Origin::new(origin, kimmy_core::Epoch::ZERO), Hlc::new(4_000, 0));

        let (ours, peer_end) = tokio::io::duplex(MAX_FRAME);
        let peer = tokio::spawn(a_prompt_peer(peer_end, theirs, vec![insert], true));
        let mut stalls = PeerStalls::new();
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let delay = Duration::from_millis(400);
        test_hooks::BEFORE_APPLY_TAKES.with(|t| t.set(delay));

        let started = Instant::now();
        let round = sync_over_within(
            &engine,
            ours,
            addr,
            node(9),
            None,
            &mut stalls,
            Duration::from_secs(5),
        )
        .await;
        let took = started.elapsed();

        test_hooks::BEFORE_APPLY_TAKES.with(|t| t.set(Duration::ZERO));
        peer.await.unwrap();

        round.expect("the peer answered at once");
        let pull = stalls.take_pull().expect("a window was pulled");
        assert!(took >= delay, "the injected delay must have actually happened: {took:?}");
        // No absolute ceiling on `apply` or `wait`: the commit is a real
        // fsync'd write and takes whatever the disk takes. The delay and the
        // closure are disjoint stretches of the round, so if the delay stayed
        // out of both phases they fit in `took` side by side, whatever the
        // disk did. Charged to either, the delay is counted twice and the
        // sum overshoots `took` by about `delay`.
        assert!(
            took >= delay + pull.apply + pull.wait,
            "the delay is neither this batch's own work nor a wait for the writer: {pull:?} \
             in {took:?}"
        );
    }

    /// ADR-177: what an apply refused is counted when it commits, not only
    /// when the round goes on to succeed. The peer here stops answering after
    /// the window, so the round does fail, and must still report the refusal.
    #[tokio::test]
    async fn what_a_committed_apply_refused_is_counted_when_the_round_then_fails() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let orders = engine.create_collection("shop", "orders").unwrap();
        let (theirs, window) = a_window_with_a_refused_index(&orders, node(3));

        let (ours, peer_end) = tokio::io::duplex(MAX_FRAME);
        let peer = tokio::spawn(a_prompt_peer(peer_end, theirs, window, false));
        let mut stalls = PeerStalls::new();
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let limit = Duration::from_millis(200);
        let round = sync_over_within(&engine, ours, addr, node(9), None, &mut stalls, limit).await;
        peer.abort();

        assert!(matches!(round, Err(ProtocolError::TimedOut(_))), "{round:?}");
        assert_eq!(
            engine.count(&orders, kimmy_storage::WalkScope::Request).unwrap(),
            1,
            "the apply committed"
        );
        assert_eq!(stalls.take_applied().ddl_refused, 1, "and its refusal is counted");
    }

    /// ADR-177's negative: a peer that is slow is still a failed round. The
    /// apply's time comes off the deadline, and nothing else does.
    #[tokio::test]
    async fn a_round_against_a_slow_peer_still_times_out() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        engine.create_collection("shop", "orders").unwrap();
        let mut theirs = VersionVector::new();
        theirs
            .insert(kimmy_core::Origin::new(node(3), kimmy_core::Epoch::ZERO), Hlc::new(5_000, 0));

        let (ours, mut peer_end) = tokio::io::duplex(MAX_FRAME);
        let peer = tokio::spawn(async move {
            let _ = read_frame(&mut peer_end).await;
            let answer = Message::Vectors {
                servable: theirs.clone(),
                witnessed: theirs,
                facts: None,
                facts_gen: None,
                echo: None,
                replay_from: None,
                newest_epochs: Vec::new(),
            };
            write_frame(&mut peer_end, &answer).await.unwrap();
            let _ = read_frame(&mut peer_end).await;
            // Asked for entries, and never answers.
            tokio::time::sleep(Duration::from_secs(30)).await;
        });
        let mut stalls = PeerStalls::new();
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let limit = Duration::from_millis(200);
        let started = std::time::Instant::now();
        let round = sync_over_within(&engine, ours, addr, node(9), None, &mut stalls, limit).await;
        peer.abort();

        assert!(matches!(round, Err(ProtocolError::TimedOut(_))), "{round:?}");
        assert!(started.elapsed() < limit * 5, "at the deadline: {:?}", started.elapsed());
        assert_eq!(stalls.take_applied(), AppliedCounts::default(), "nothing was applied");
    }

    /// ADR-177 keeps a snapshot's page budget on wall time, apply included:
    /// it is what bounds one round's hold on the tick's sequential contact
    /// loop (ADR-152, ADR-157). Pages that are slow to apply each spend it;
    /// they do not each buy the next.
    #[tokio::test]
    async fn slow_snapshot_pages_still_end_the_round_at_its_page_budget() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let origin = node(3);
        let theirs = vector(&[(origin, 9_000)]);
        const PAGES: u64 = 6;

        let (mut ours, mut peer_end) = tokio::io::duplex(MAX_FRAME);
        let peer = tokio::spawn(async move {
            let _ = read_frame(&mut peer_end).await;
            let answer = Message::Vectors {
                servable: theirs.clone(),
                witnessed: theirs.clone(),
                facts: None,
                facts_gen: None,
                echo: None,
                replay_from: None,
                newest_epochs: Vec::new(),
            };
            write_frame(&mut peer_end, &answer).await.unwrap();
            let _ = read_frame(&mut peer_end).await;
            write_frame(&mut peer_end, &Message::BeyondHorizon {}).await.unwrap();
            let mut served = 0;
            for n in 0..PAGES {
                let Ok(Message::AskSnapshot { .. }) = read_frame(&mut peer_end).await else {
                    break;
                };
                let wall = 1_000 * (n + 1);
                let next = (n + 1 < PAGES).then(|| cursor(wall));
                let page = snapshot_page(origin, &[wall], next, theirs.clone(), n == 0);
                if write_frame(&mut peer_end, &Message::Snapshot(Box::new(page))).await.is_err() {
                    break;
                }
                served += 1;
            }
            served
        });
        let mut stalls = PeerStalls::new();
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        test_hooks::APPLY_TAKES.with(|t| t.set(Duration::from_millis(300)));
        let deadline = Instant::now() + Duration::from_millis(500);
        let clock = RoundClock::default();
        let round = within_exchange_budget(
            Duration::from_secs(30),
            &clock,
            sync_round(&engine, &mut ours, addr, node(9), None, &mut stalls, deadline, &clock),
        )
        .await;
        test_hooks::APPLY_TAKES.with(|t| t.set(Duration::ZERO));
        drop(ours);
        let served = peer.await.unwrap();

        assert!(served < PAGES, "{served} of {PAGES} pages in one round: {round:?}");
        let outcome = round.expect("inside the round's deadline").unwrap();
        assert!(!outcome.exhausted, "left to resume, not run to its end: {outcome:?}");
        assert!(
            stalls.snapshot_resumes(node(9), None, kimmy_storage::SnapshotPolicy::All),
            "resumed next round from its cursor"
        );
    }

    /// A definition a snapshot page carries that this node refuses is counted
    /// where one reached through the oplog is: in what the round applied,
    /// which the loop reports whatever the round returned (ADR-177).
    #[tokio::test]
    async fn a_definition_refused_from_a_snapshot_page_is_counted() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let origin = node(3);
        let theirs = vector(&[(origin, 9_000)]);
        let mut page = snapshot_page(origin, &[1_000], None, theirs.clone(), true);
        page.collections[0].indexes.push(kimmy_core::IndexMeta {
            id: kimmy_core::IndexMeta::derive_id("coordinated"),
            name: "coordinated".into(),
            fields: vec![kimmy_core::IndexField { path: "a".into(), descending: false }],
            unique: true,
            enforcement: kimmy_core::Enforcement::Coordinated,
            multikey: false,
            expire_after_secs: None,
            partial_filter: None,
            created: Some(kimmy_core::Stamp::new(Hlc::new(500, 0), origin, Epoch::ZERO)),
        });

        let (mut ours, mut peer_end) = tokio::io::duplex(MAX_FRAME);
        let peer = tokio::spawn(async move {
            let _ = read_frame(&mut peer_end).await;
            let answer = Message::Vectors {
                servable: theirs.clone(),
                witnessed: theirs,
                facts: None,
                facts_gen: None,
                echo: None,
                replay_from: None,
                newest_epochs: Vec::new(),
            };
            write_frame(&mut peer_end, &answer).await.unwrap();
            let _ = read_frame(&mut peer_end).await;
            write_frame(&mut peer_end, &Message::BeyondHorizon {}).await.unwrap();
            let _ = read_frame(&mut peer_end).await;
            write_frame(&mut peer_end, &Message::Snapshot(Box::new(page))).await.unwrap();
            if let Ok(Message::AskDivergence { .. }) = read_frame(&mut peer_end).await {
                let answer = Message::Divergence {
                    collections: Vec::new(),
                    probe_count: None,
                    incarnations: Vec::new(),
                    digests: None,
                    digest_busy: false,
                    definitions: None,
                    register: None,
                };
                let _ = write_frame(&mut peer_end, &answer).await;
            }
        });
        let mut stalls = PeerStalls::new();
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let clock = RoundClock::default();
        let round =
            sync_round(&engine, &mut ours, addr, node(9), None, &mut stalls, ample(), &clock).await;
        drop(ours);
        let _ = peer.await;
        round.expect("the page applies");
        assert_eq!(stalls.take_applied().ddl_refused, 1, "the refused definition is counted");
    }

    /// The deadline moves on by exactly the time applies took, not more: an
    /// apply buys its own duration and no slack for a peer that is slow after
    /// it. Counted twice, the extension let such a peer through.
    #[tokio::test]
    async fn an_apply_moves_the_deadline_on_by_its_own_duration_and_no_more() {
        let limit = Duration::from_millis(200);
        let apply = Duration::from_millis(300);
        let clock = RoundClock::default();
        let started = std::time::Instant::now();
        // Apply, then a peer that answers 300 ms later: 600 ms in all, past the
        // 500 ms a 200 ms limit and a 300 ms apply allow, and inside 800 ms.
        let round = within_exchange_budget(limit, &clock, async {
            let applying = std::time::Instant::now();
            std::thread::sleep(apply);
            clock.applied_for(applying.elapsed());
            tokio::time::sleep(Duration::from_millis(300)).await;
        })
        .await;
        assert!(round.is_none(), "a peer slow past the limit, apply aside, times out");
        let took = started.elapsed();
        assert!(
            took >= limit + apply && took < limit + apply * 2,
            "at the limit plus the apply: {took:?}"
        );
        assert!(clock.applying() >= apply && clock.applying() < apply + Duration::from_millis(50));
    }

    /// A drop declined in a batch that then errors is counted by the round
    /// that declined it, once: its tombstone is durable, so the window served
    /// again carries a replay, which is not counted (ADR-177).
    #[tokio::test]
    async fn a_decline_in_a_batch_that_errors_is_counted_once() {
        let a_dir = tempfile::tempdir().unwrap();
        let a = Engine::open(&a_dir.path().join("kimmy.redb")).unwrap();
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        a.create_collection("shop", "orders").unwrap();
        let field = |p: &str| kimmy_core::IndexField { path: p.into(), descending: false };
        a.create_index("shop", "orders", vec![field("a")], false, Some("by_a".into())).unwrap();
        // B holds the collection only: the first index never reached it, so
        // B has no tombstone of the name when the recreation supersedes it.
        let theirs = a.version_vector().unwrap();
        let first =
            a.entries_for_peer(Hlc::ZERO, MAX_BATCH, kimmy_storage::WalkScope::Background).unwrap();
        b.apply_peer_batch(&theirs, &first.entries[..1], first.entries[0].stamp.hlc, false)
            .unwrap();
        a.drop_index("shop", "orders", "by_a").unwrap();
        a.create_index("shop", "orders", vec![field("b")], false, Some("by_a".into())).unwrap();
        let theirs = a.version_vector().unwrap();
        let whole =
            a.entries_for_peer(Hlc::ZERO, MAX_BATCH, kimmy_storage::WalkScope::Background).unwrap();
        let drop =
            whole.entries.iter().find(|e| e.kind == kimmy_core::OpKind::DropIndex).unwrap().clone();
        let recreate = whole.entries.last().unwrap().clone();
        // B holds the recreation, so the older drop is declined there.
        b.apply_peer_batch(&theirs, std::slice::from_ref(&recreate), recreate.stamp.hlc, false)
            .unwrap();
        // An entry that cannot be applied, after the drop in the same batch.
        let mut broken = whole.entries[0].clone();
        broken.stamp = kimmy_core::Stamp::new(
            Hlc::new(drop.stamp.hlc.wall_ms + 1, 0),
            drop.stamp.node,
            drop.stamp.epoch,
        );
        broken.body = Some(vec![0xde, 0xad]);

        async fn serve_once(
            mut stream: tokio::io::DuplexStream,
            theirs: VersionVector,
            window: Vec<OplogEntry>,
        ) {
            let _ = read_frame(&mut stream).await;
            let answer = Message::Vectors {
                servable: theirs.clone(),
                witnessed: theirs,
                facts: None,
                facts_gen: None,
                echo: None,
                replay_from: None,
                newest_epochs: Vec::new(),
            };
            write_frame(&mut stream, &answer).await.unwrap();
            let _ = read_frame(&mut stream).await;
            let scanned_to = window.last().unwrap().stamp.hlc;
            let entries = Message::Entries {
                entries: window,
                scanned_to,
                exhausted: false,
                passed_through: None,
            };
            write_frame(&mut stream, &entries).await.unwrap();
            let _ = read_frame(&mut stream).await;
        }
        // B has witnessed everything A wrote; A advertises further, so B asks.
        let mut theirs = theirs;
        theirs.insert(a.origin(), Hlc::new(drop.stamp.hlc.wall_ms + 10_000, 0));
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let mut stalls = PeerStalls::new();
        let mut declined = 0;
        for window in [vec![drop.clone(), broken], vec![drop]] {
            let (ours, peer_end) = tokio::io::duplex(MAX_FRAME);
            let peer = tokio::spawn(serve_once(peer_end, theirs.clone(), window));
            let _ = sync_over_within(
                &b,
                ours,
                addr,
                node(9),
                None,
                &mut stalls,
                Duration::from_secs(5),
            )
            .await;
            let _ = peer.await;
            declined += stalls.take_applied().ddl_declined;
        }
        assert_eq!(declined, 1, "the decline, counted by the batch that declined it");
    }

    // -----------------------------------------------------------------------
    // How a peer connection ends
    // -----------------------------------------------------------------------

    const CLOSING_SECRET: &str = "a-closing-secret";

    /// A node serving over real TLS, with its serve counted
    /// ([`test_serving::serve_counted`]).
    async fn serving_counted() -> (Arc<Engine>, tempfile::TempDir, SocketAddr, test_serving::Counted)
    {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let counted = test_serving::serve_counted(Arc::clone(&engine), listener, CLOSING_SECRET);
        (engine, dir, addr, counted)
    }

    /// A serving side's budgets with the waits a test can sit through.
    fn waits_of(idle: Duration, stall: Duration) -> ServeBudgets {
        let mut budgets = ServeBudgets::serving();
        budgets.waits = crate::protocol::FrameWaits { idle, stall };
        budgets
    }

    async fn serving_one(
        budgets: ServeBudgets,
    ) -> (Arc<Engine>, tempfile::TempDir, SocketAddr, tokio::task::JoinHandle<Vec<ServeFailure>>)
    {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let served = tokio::spawn(test_serving::serve_one_counting(
            Arc::clone(&engine),
            listener,
            CLOSING_SECRET,
            budgets,
        ));
        (engine, dir, addr, served)
    }

    async fn ask_versions(stream: &mut tokio_rustls::client::TlsStream<TcpStream>) {
        write_frame(stream, &Message::AskVersions { facts: None, facts_gen: None, echo: None })
            .await
            .unwrap();
        assert!(matches!(read_frame(stream).await, Ok(Message::Vectors { .. })));
    }

    /// **A peer that goes silent is dropped after the idle timeout**, counted as a
    /// timeout: the connection is alive at TCP and says nothing, which keepalive
    /// cannot tell from a quiet one.
    #[tokio::test]
    async fn a_peer_that_goes_silent_is_dropped_after_the_idle_timeout() {
        let (_a, _dir, addr, served) =
            serving_one(waits_of(Duration::from_secs(1), Duration::from_secs(1))).await;
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        let (mut stream, _) = dial(&b, addr, CLOSING_SECRET, None).await.unwrap();
        ask_versions(&mut stream).await;
        let began = std::time::Instant::now();
        let failures = tokio::time::timeout(Duration::from_secs(10), served)
            .await
            .expect("the server ended the silent connection")
            .unwrap();
        assert_eq!(failures, [ServeFailure::Idle]);
        assert!(began.elapsed() >= Duration::from_millis(900), "not before the timeout");
        drop(stream);
    }

    /// **A slow but legitimate gap survives**: a dialler that works between two
    /// requests for less than the idle timeout (an apply, a wait for the writer)
    /// finds its connection as it left it.
    #[tokio::test]
    async fn a_gap_between_requests_shorter_than_the_idle_timeout_survives() {
        let (_a, _dir, addr, served) =
            serving_one(waits_of(Duration::from_secs(4), Duration::from_secs(1))).await;
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        let (mut stream, _) = dial(&b, addr, CLOSING_SECRET, None).await.unwrap();
        ask_versions(&mut stream).await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        ask_versions(&mut stream).await;
        close(&mut stream).await;
        let failures = served.await.unwrap();
        assert_eq!(failures, [], "a gap inside the bound is not a failure");
    }

    /// A frame that has begun and stops arriving is dropped on the stall bound,
    /// idle timeout notwithstanding.
    #[tokio::test]
    async fn a_frame_that_stops_arriving_is_dropped_on_the_stall_bound() {
        use tokio::io::AsyncWriteExt;
        let (_a, _dir, addr, served) =
            serving_one(waits_of(Duration::from_secs(60), Duration::from_secs(1))).await;
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        let (mut stream, _) = dial(&b, addr, CLOSING_SECRET, None).await.unwrap();
        stream.write_all(&1000u32.to_be_bytes()).await.unwrap();
        stream.write_all(&[0u8; 10]).await.unwrap();
        stream.flush().await.unwrap();
        let failures = tokio::time::timeout(Duration::from_secs(10), served)
            .await
            .expect("the server ended the stalled frame")
            .unwrap();
        assert_eq!(failures, [ServeFailure::Timeout]);
        drop(stream);
    }

    /// Frames still cross the chunked read whole: one that spans several chunks, one
    /// that is exactly a chunk, and a claim of the largest frame that is then cut
    /// short, which is an error and not a 64 MiB allocation.
    #[tokio::test]
    async fn a_frame_body_is_read_in_chunks_and_a_cut_claim_is_an_error() {
        use tokio::io::AsyncWriteExt;
        for size in [0usize, 1, 1024 * 1024 - 1, 1024 * 1024, 1024 * 1024 + 1, 3 * 1024 * 1024 + 5]
        {
            let (mut near, mut far) = tokio::io::duplex(8 * 1024 * 1024);
            let body: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
            near.write_all(&(size as u32).to_be_bytes()).await.unwrap();
            near.write_all(&body).await.unwrap();
            assert_eq!(crate::protocol::read_body_for_test(&mut far).await.unwrap(), body);
        }
        let (mut near, mut far) = tokio::io::duplex(1024);
        near.write_all(&(MAX_FRAME as u32).to_be_bytes()).await.unwrap();
        near.write_all(&[1u8; 100]).await.unwrap();
        drop(near);
        let cut = crate::protocol::read_body_for_test(&mut far).await;
        assert!(matches!(cut, Err(ProtocolError::Io(_))), "{cut:?}");
    }

    /// Keepalive is on for the sockets a node dials, at the intervals stated. Where
    /// socket2 can read the options back.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[tokio::test]
    async fn a_dialled_cluster_socket_has_keepalive() {
        let (_a, _dir, addr, _served) = serving_counted().await;
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        let (stream, _) = dial(&b, addr, CLOSING_SECRET, None).await.unwrap();
        let socket = socket2::SockRef::from(stream.get_ref().0);
        assert!(socket.keepalive().unwrap(), "keepalive is on");
        assert_eq!(socket.tcp_keepalive_time().unwrap(), KEEPALIVE_IDLE);
        assert_eq!(socket.tcp_keepalive_interval().unwrap(), KEEPALIVE_INTERVAL);
        assert_eq!(socket.tcp_keepalive_retries().unwrap(), KEEPALIVE_PROBES);
    }

    /// Keepalive is on for the sockets a node **accepts**, as for those it dials:
    /// read from the kernel's table, where a socket with its keepalive timer
    /// running shows timer kind 2. Linux only.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_accepted_cluster_socket_has_keepalive() {
        let dir = tempfile::tempdir().unwrap();
        let a = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let serving = tokio::spawn(serve(Arc::clone(&a), listener, CLOSING_SECRET.to_string()));
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        let (stream, _) = dial(&b, addr, CLOSING_SECRET, None).await.unwrap();
        let client = stream.get_ref().0.local_addr().unwrap();
        // The kernel's table lists ports in hex; the accepted socket is the one whose
        // local port is the server's and whose remote port is the client's. Its timer
        // is the retransmit timer (1) while a segment is unacknowledged, so it is read
        // until the traffic of the handshake has settled.
        let (server_port, client_port) = (addr.port(), client.port());
        let timer = || {
            let table = std::fs::read_to_string("/proc/net/tcp").unwrap();
            table.lines().skip(1).find_map(|line| {
                let mut fields = line.split_whitespace().skip(1);
                let (l, r) = (fields.next()?, fields.next()?);
                let port = |addr: &str| u16::from_str_radix(addr.rsplit(':').next()?, 16).ok();
                if port(l)? == server_port && port(r)? == client_port {
                    Some(fields.nth(2)?.split(':').next()?.to_string())
                } else {
                    None
                }
            })
        };
        let mut seen = timer();
        for _ in 0..40 {
            if seen.as_deref() == Some("02") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            seen = timer();
        }
        assert_eq!(seen.as_deref(), Some("02"), "the accepted socket's keepalive timer");
        serving.abort();
    }

    /// **A connection that never completes TLS is ended on the handshake bound.**
    /// It connects and says nothing, so the server's TLS accept waits for a
    /// ClientHello that will not come. (Real time: the bound is 10 s.)
    #[tokio::test]
    async fn a_connection_that_never_starts_tls_is_ended_on_the_handshake_bound() {
        use tokio::io::AsyncReadExt;
        let dir = tempfile::tempdir().unwrap();
        let a = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let serving = tokio::spawn(serve(a, listener, CLOSING_SECRET.to_string()));
        let mut silent = TcpStream::connect(addr).await.unwrap();
        let began = Instant::now();
        let mut buf = [0u8; 16];
        let ended =
            tokio::time::timeout(HANDSHAKE_TIMEOUT + Duration::from_secs(5), silent.read(&mut buf))
                .await
                .expect("the server ended the connection that never started TLS");
        assert!(matches!(ended, Ok(0) | Err(_)), "{ended:?}");
        assert!(
            began.elapsed() >= HANDSHAKE_TIMEOUT - Duration::from_millis(500),
            "{:?}",
            began.elapsed()
        );
        serving.abort();
    }

    /// One round against a node holding `docs` documents (0 or 1), with the reuse bound
    /// and the extra apply time a test chooses.
    async fn quiet_round(
        docs: i64,
        reuse_within: Duration,
        apply_takes: Duration,
    ) -> (SyncOutcome, bool) {
        let (a, _a_dir, addr, _served) = serving_counted().await;
        if docs > 0 {
            let orders = a.create_collection("shop", "orders").unwrap();
            a.insert(&orders, bson::doc! { "_id": 1 }).unwrap();
        }
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        let (mut stream, their_node) = dial(&b, addr, CLOSING_SECRET, None).await.unwrap();
        let clock = RoundClock { reuse_within, ..RoundClock::default() };
        test_hooks::APPLY_TAKES.with(|t| t.set(apply_takes));
        let outcome = sync_round(
            &b,
            &mut stream,
            addr,
            their_node,
            None,
            &mut PeerStalls::new(),
            Instant::now() + Duration::from_secs(60),
            &clock,
        )
        .await
        .expect("the round succeeds either way");
        test_hooks::APPLY_TAKES.with(|t| t.set(Duration::ZERO));
        (outcome, b.get_collection("shop", "orders").is_ok())
    }

    /// **A round that has been quiet past the reuse bound sends nothing more on its
    /// connection**, whichever request would come next, and still succeeds: the serving
    /// side may have ended the connection (its idle bound), and a request on it would
    /// fail the round and back a live peer off. All the sites ask one helper
    /// (`RoundClock::quiet_too_long`).
    ///
    /// (1) A long apply ahead of the divergence check that follows a pull: the pull is
    /// made and applied, the check is left to the next round.
    #[tokio::test]
    async fn a_long_apply_leaves_the_divergence_check_to_the_next_round() {
        let (outcome, pulled) =
            quiet_round(1, Duration::from_millis(200), Duration::from_millis(400)).await;
        assert!(pulled, "the pull was made and applied");
        assert!(outcome.divergent.is_none(), "the check was left to the next round");
        let (outcome, pulled) = quiet_round(1, STREAM_REUSE_WITHIN, Duration::ZERO).await;
        assert!(pulled);
        assert!(outcome.divergent.is_some(), "with the connection fresh, the check runs");
    }

    /// (2) A connection already quiet past the bound ahead of the divergence check of a
    /// round with nothing to pull (the check that follows a replay): left alone.
    #[tokio::test]
    async fn a_quiet_connection_leaves_the_check_of_a_converged_round_to_the_next() {
        let (outcome, _) = quiet_round(0, Duration::ZERO, Duration::ZERO).await;
        assert!(outcome.divergent.is_none() && outcome.exhausted);
        let (outcome, _) = quiet_round(0, STREAM_REUSE_WITHIN, Duration::ZERO).await;
        assert!(outcome.divergent.is_some(), "fresh, the check runs");
    }

    /// (3) A quiet connection ahead of the pull's own request (what follows a replay's
    /// long apply): the request is not sent, and nothing is applied.
    #[tokio::test]
    async fn a_quiet_connection_leaves_the_pull_to_the_next_round() {
        let (_, pulled) = quiet_round(1, Duration::ZERO, Duration::ZERO).await;
        assert!(!pulled, "no request was sent, so nothing was pulled");
    }

    /// **A skipped pull is still a contact**: it names the peer, so the replication loop
    /// counts it as skipped (`ran` + `skipped` is every contact), with the real lag.
    #[tokio::test]
    async fn a_pull_left_to_the_next_round_still_names_its_peer() {
        let (outcome, pulled) = quiet_round(1, Duration::ZERO, Duration::ZERO).await;
        assert!(!pulled);
        assert!(outcome.peer.is_some(), "the peer is named, so the contact is counted");
        assert!(outcome.divergent.is_none(), "and it ran no check: a skipped contact");
    }

    /// **A snapshot is not requested on a connection quiet past the bound**, the first
    /// page included: the pull ends with nothing applied, to resume next round.
    #[tokio::test]
    async fn a_snapshot_is_not_requested_on_a_quiet_connection() {
        const SECRET: &str = "a-quiet-snapshot-secret";
        const BINDING: &[u8] = b"a-quiet-snapshot-binding";
        let a_dir = tempfile::tempdir().unwrap();
        let a = Engine::open(&a_dir.path().join("kimmy.redb")).unwrap();
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        let coll = b.create_collection("shop", "orders").unwrap();
        b.insert(&coll, bson::doc! { "_id": 1 }).unwrap();
        let (mut ours, theirs) = tokio::io::duplex(1 << 20);
        let serving = serve_peer(&b, theirs, SECRET, BINDING, None, ServeBudgets::serving(), None);
        let pulling = async {
            open_handshake(&a, &mut ours, SECRET, BINDING).await.unwrap();
            let clock = RoundClock { reuse_within: Duration::ZERO, ..RoundClock::default() };
            let pulled = pull_snapshot(
                &a,
                &mut ours,
                "127.0.0.1:1".parse().unwrap(),
                b.node_id(),
                None,
                kimmy_storage::SnapshotPolicy::All,
                &mut PeerStalls::new(),
                Instant::now() + Duration::from_secs(300),
                &clock,
            )
            .await;
            drop(ours);
            pulled
        };
        let (_, pulled) = tokio::join!(serving, pulling);
        let pulled = pulled.expect("the pull ends without failing");
        assert!(!pulled.complete);
        assert!(a.get_collection("shop", "orders").is_err(), "no page was requested or applied");
    }

    /// A write that makes no progress is ended: a stream whose far end never reads.
    #[tokio::test]
    async fn a_write_that_makes_no_progress_is_ended_on_the_stall_bound() {
        use tokio::io::AsyncWriteExt;
        let (near, _far) = tokio::io::duplex(64);
        let mut stream = WriteProgress::new(near, Duration::from_secs(1));
        let began = Instant::now();
        let written = tokio::time::timeout(
            Duration::from_secs(10),
            stream.write_all(&vec![7u8; 1024 * 1024]),
        )
        .await
        .expect("the write ended on the stall bound and did not hang");
        let e = written.expect_err("nothing reads, so the write cannot finish");
        assert_eq!(e.kind(), io::ErrorKind::TimedOut);
        assert!(began.elapsed() >= Duration::from_millis(900), "{:?}", began.elapsed());
        assert_eq!(ServeFailure::of(&ProtocolError::Io(e)), Some(ServeFailure::Timeout));
        // The kernel's ETIMEDOUT, from keepalive finding the peer gone, is not ours.
        let kernel = io::Error::from_raw_os_error(libc::ETIMEDOUT);
        assert_eq!(kernel.kind(), io::ErrorKind::TimedOut, "premise: same kind");
        assert_eq!(ServeFailure::of(&ProtocolError::Io(kernel)), Some(ServeFailure::Io));
    }

    /// A slow reader is not a stalled one: each chunk it takes restarts the clock.
    #[tokio::test]
    async fn a_slow_reader_that_keeps_reading_is_not_cut_off() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (near, mut far) = tokio::io::duplex(64);
        let mut stream = WriteProgress::new(near, Duration::from_millis(800));
        let reading = tokio::spawn(async move {
            let mut got = 0usize;
            let mut buf = [0u8; 64];
            while got < 512 {
                tokio::time::sleep(Duration::from_millis(300)).await;
                got += far.read(&mut buf).await.unwrap();
            }
            got
        });
        // 512 bytes through a 64-byte pipe at one chunk per 300 ms: about 2.4 s in
        // all, three times the stall bound, with no single wait near it.
        stream.write_all(&[1u8; 512]).await.expect("progress restarts the clock");
        assert!(reading.await.unwrap() >= 512);
    }

    /// **The serving side ends an answer the dialler stops reading.** The dialler asks
    /// for a window much larger than the two sockets' buffers and then reads
    /// nothing; the server's write stops making progress and the connection ends as
    /// a timeout, not held for ever.
    #[tokio::test]
    async fn an_answer_the_dialler_stops_reading_is_ended_on_the_stall_bound() {
        let (_a, _dir, addr, served) =
            serving_one(waits_of(Duration::from_secs(60), Duration::from_secs(1))).await;
        let a = &_a;
        let docs = a.create_collection("shop", "big").unwrap();
        let body = "x".repeat(100 * 1024);
        for id in 0..400i64 {
            a.insert(&docs, bson::doc! { "_id": id, "body": body.clone() }).unwrap();
        }
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        let (mut stream, _) = dial(&b, addr, CLOSING_SECRET, None).await.unwrap();
        socket2::SockRef::from(stream.get_ref().0).set_recv_buffer_size(4096).unwrap();
        ask_versions(&mut stream).await;
        write_frame(
            &mut stream,
            &Message::AskEntries {
                from: kimmy_core::Hlc::ZERO,
                limit: MAX_BATCH,
                held: None,
                marked: Vec::new(),
                partial: false,
            },
        )
        .await
        .unwrap();
        // Read nothing. The answer is some 40 MB.
        let failures = tokio::time::timeout(Duration::from_secs(20), served)
            .await
            .expect("the server ended the connection whose answer nobody reads")
            .unwrap();
        assert_eq!(failures, [ServeFailure::Timeout]);
        drop(stream);
    }

    /// A dialled stream held while the rounds ahead of it ran still carries its
    /// round: the serving side's idle bound (300 s) is far above what a tick holds a
    /// stream for, and this holds one past the longest of the dialler's bounds that
    /// could be mistaken for it (the 10 s of the handshake).
    #[tokio::test]
    async fn a_dialled_stream_held_idle_carries_its_round() {
        let (a, _a_dir, addr, _served) = serving_counted().await;
        let orders = a.create_collection("shop", "orders").unwrap();
        a.insert(&orders, bson::doc! { "_id": 1 }).unwrap();
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        let dialled = dial_for_round_on(&b, addr, CLOSING_SECRET).await.expect("the dial");
        tokio::time::sleep(HANDSHAKE_TIMEOUT + Duration::from_secs(2)).await;
        sync_once_dialled_within(
            &b,
            addr,
            CLOSING_SECRET,
            None,
            &mut PeerStalls::new(),
            dialled,
            Duration::from_secs(3600),
        )
        .await
        .expect("the round over the held stream");
        assert!(b.get_collection("shop", "orders").is_ok(), "the round replicated");
    }

    /// `dial_for_round` for a test that holds an engine and not an `Arc` of one.
    async fn dial_for_round_on(
        engine: &Engine,
        peer: SocketAddr,
        secret: &str,
    ) -> Result<Dialled, ProtocolError> {
        let (stream, their_node, their_epoch) = dial_claimed(engine, peer, secret, None).await?;
        let (at, took) = (Instant::now(), Duration::ZERO);
        Ok(Dialled { stream, their_node, their_epoch, at, took, members: None })
    }

    /// A TCP relay in front of `to`: the address to dial, and the task of each
    /// connection it has relayed (aborting one ends that connection from the far
    /// side, as a peer that went away would).
    async fn relay_to(
        to: SocketAddr,
    ) -> (SocketAddr, Arc<parking_lot::Mutex<Vec<tokio::task::JoinHandle<()>>>>) {
        let relay = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let relay_addr = relay.local_addr().unwrap();
        let relayed: Arc<parking_lot::Mutex<Vec<tokio::task::JoinHandle<()>>>> =
            Arc::new(parking_lot::Mutex::new(Vec::new()));
        let keep = Arc::clone(&relayed);
        tokio::spawn(async move {
            loop {
                let Ok((mut from, _)) = relay.accept().await else { return };
                let link = tokio::spawn(async move {
                    if let Ok(mut to) = TcpStream::connect(to).await {
                        let _ = tokio::io::copy_bidirectional(&mut from, &mut to).await;
                    }
                });
                keep.lock().push(link);
            }
        });
        (relay_addr, relayed)
    }

    /// **A stream held past the bound is dialled again, though nothing ended it.** A
    /// peer that froze after the dial leaves a stream that looks alive, and a round
    /// on it waits out the request timeout where a dial fails at the connect bound.
    #[tokio::test]
    async fn a_stream_held_past_the_bound_is_dialled_again() {
        let (a, _a_dir, addr, _served) = serving_counted().await;
        let orders = a.create_collection("shop", "orders").unwrap();
        a.insert(&orders, bson::doc! { "_id": 1 }).unwrap();
        let (relay_addr, relayed) = relay_to(addr).await;
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        for (held, connections) in [(Duration::from_secs(3600), 1), (Duration::ZERO, 2)] {
            let dialled = dial_for_round_on(&b, relay_addr, CLOSING_SECRET).await.unwrap();
            let before = relayed.lock().len();
            tokio::time::sleep(Duration::from_millis(50)).await;
            sync_once_dialled_within(
                &b,
                relay_addr,
                CLOSING_SECRET,
                None,
                &mut PeerStalls::new(),
                dialled,
                held,
            )
            .await
            .unwrap();
            let made = relayed.lock().len() - before + 1;
            assert_eq!(made, connections, "with a bound of {held:?}");
            relayed.lock().clear();
        }
    }

    /// **A stream the peer ended while it waited is dialled again, and the round
    /// goes on without a failure.** The dialler's connection runs through a relay;
    /// the relay's first connection is dropped after the dial, as a peer that
    /// restarted or went away would, and its second goes through. The held stream
    /// reads as gone, and the round over it succeeds (it would be an I/O error
    /// without the second dial, and the peer would be backed off as failed).
    #[tokio::test]
    async fn a_stream_the_peer_ended_while_it_waited_is_dialled_again() {
        let (a, _a_dir, addr, _served) = serving_counted().await;
        let orders = a.create_collection("shop", "orders").unwrap();
        a.insert(&orders, bson::doc! { "_id": 1 }).unwrap();

        let (relay_addr, relayed) = relay_to(addr).await;

        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        let mut dialled =
            dial_for_round_on(&b, relay_addr, CLOSING_SECRET).await.expect("the dial");
        assert!(
            !held_stream_is_gone(&mut dialled.stream).await,
            "premise: a live stream is not gone"
        );
        let first = relayed.lock().pop().expect("the relay's first connection");
        first.abort();
        let _ = first.await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(held_stream_is_gone(&mut dialled.stream).await, "the ended stream reads as gone");

        sync_once_dialled(&b, relay_addr, CLOSING_SECRET, None, &mut PeerStalls::new(), dialled)
            .await
            .expect("the round, over a second dial");
        assert!(b.get_collection("shop", "orders").is_ok(), "the round replicated");
        assert_eq!(relayed.lock().len(), 1, "one more connection was made, once");
    }

    /// **The ended-stream check holds with the task's co-operative budget spent.**
    /// Tokio answers a socket read `Pending` without looking at the socket once the
    /// task has used its budget, so a stream the peer had closed read as alive
    /// exactly when the previous round had used the last unit.
    #[tokio::test]
    async fn an_ended_stream_reads_as_gone_with_the_coop_budget_spent() {
        let (_a, _a_dir, addr, _served) = serving_counted().await;
        let (relay_addr, relayed) = relay_to(addr).await;
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        let mut dialled = dial_for_round_on(&b, relay_addr, CLOSING_SECRET).await.unwrap();
        let first = relayed.lock().pop().unwrap();
        first.abort();
        let _ = first.await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        // Spend the budget: polled until it answers `Pending`.
        {
            use std::future::Future;
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            let mut units = 0usize;
            loop {
                let mut spend = std::pin::pin!(tokio::task::consume_budget());
                if spend.as_mut().poll(&mut cx).is_pending() || units > 100_000 {
                    break;
                }
                units += 1;
            }
            assert!(units < 100_000, "premise: the budget runs out");
        }
        assert!(
            held_stream_is_gone(&mut dialled.stream).await,
            "an ended stream read as alive because the task's budget was spent"
        );
    }

    /// A dial made beside the loop says how long it took, which the contact's first
    /// pull is charged with (the next pull's estimate counts a dial).
    #[tokio::test]
    async fn a_dial_made_beside_the_loop_reports_how_long_it_took() {
        let (_a, _a_dir, addr, _served) = serving_counted().await;
        let b_dir = tempfile::tempdir().unwrap();
        let b = Arc::new(Engine::open(&b_dir.path().join("kimmy.redb")).unwrap());
        let began = Instant::now();
        let dialled = dial_for_round(b, addr, CLOSING_SECRET.to_string(), None).await.unwrap();
        let took = dialled.dial_took();
        assert!(took > Duration::ZERO && took <= began.elapsed(), "{took:?}");
    }

    /// A node that completes the handshake and then freezes: it accepts, proves itself and
    /// answers nothing, as a process stopped after its connection was made.
    async fn serve_then_freeze(
        engine: Arc<Engine>,
        listener: tokio::net::TcpListener,
        secret: &str,
    ) {
        let (tcp, _) = listener.accept().await.unwrap();
        let tls = crate::tls::ClusterTls::new().unwrap();
        let mut stream = tls.acceptor().accept(tcp).await.unwrap();
        let binding = crate::tls::binding(stream.get_ref().1).unwrap();
        accept_handshake(&engine, &mut stream, secret, &binding, None).await.unwrap();
        std::future::pending::<()>().await;
    }

    /// **A peer frozen after the handshake costs the first-reply bound, not the request
    /// timeout.** The round's first request is answered from the version tables, so a
    /// peer that does not answer it is not slow, it is gone; with the bound at a second
    /// here, the round fails as `the first reply timed out` in about a second and the
    /// 30 s of the round's own timeout is never reached.
    #[tokio::test]
    async fn a_peer_frozen_after_the_handshake_fails_the_round_on_the_first_reply_bound() {
        let dir = tempfile::tempdir().unwrap();
        let a = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let frozen = tokio::spawn(serve_then_freeze(a, listener, CLOSING_SECRET));
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        test_hooks::FIRST_REPLY.with(|t| t.set(Some(Duration::from_secs(1))));
        let began = Instant::now();
        let round = sync_once_with(&b, addr, CLOSING_SECRET, None, &mut PeerStalls::new()).await;
        test_hooks::FIRST_REPLY.with(|t| t.set(None));
        frozen.abort();
        let e = round.expect_err("nothing answers");
        assert!(matches!(&e, ProtocolError::TimedOut(what) if what == "the first reply"), "{e:?}");
        assert!(began.elapsed() < Duration::from_secs(5), "{:?}", began.elapsed());
    }

    /// The bound is the handshake's, and a later request keeps the longer one.
    #[test]
    fn the_first_reply_bound_is_the_handshakes_and_the_rest_keep_the_request_timeout() {
        assert_eq!(first_reply_timeout(), HANDSHAKE_TIMEOUT);
        assert_eq!(first_reply_timeout(), Duration::from_secs(10));
        assert!(REQUEST_TIMEOUT > first_reply_timeout());
    }

    /// **A peer that answers the first request and then freezes costs the silence
    /// bound, not the round's thirty seconds.** The fake peer advertises entries the
    /// member lacks, reads the `AskEntries` of a pull that can take a partial window,
    /// and says nothing more; the round fails as `the reply to a pull` after the
    /// bound's ten seconds, on a paused clock.
    #[tokio::test(start_paused = true)]
    async fn a_peer_frozen_after_the_first_reply_fails_the_pull_on_the_silence_bound() {
        use tokio::io::DuplexStream;
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let mut ahead = VersionVector::new();
        ahead.insert(kimmy_core::Origin::new(node(7), kimmy_core::Epoch::ZERO), Hlc::new(5_000, 0));

        async fn freezing_peer(mut stream: DuplexStream, servable: VersionVector) {
            match read_frame(&mut stream).await.unwrap() {
                Message::AskVersions { .. } => {}
                other => panic!("expected AskVersions, got {other:?}"),
            }
            let answer = Message::Vectors {
                servable: servable.clone(),
                witnessed: servable,
                facts: None,
                facts_gen: None,
                echo: None,
                replay_from: None,
                newest_epochs: Vec::new(),
            };
            write_frame(&mut stream, &answer).await.unwrap();
            match read_frame(&mut stream).await.unwrap() {
                Message::AskEntries { held: Some(_), partial: true, .. } => {}
                other => panic!("expected a pull that can take a partial window, got {other:?}"),
            }
            std::future::pending::<()>().await;
        }

        let (ours, theirs) = tokio::io::duplex(MAX_FRAME);
        let peer = tokio::spawn(freezing_peer(theirs, ahead));
        let began = Instant::now();
        let addr: SocketAddr = "127.0.0.1:3".parse().unwrap();
        let round = sync_over(&engine, ours, addr, node(7), None, &mut PeerStalls::new()).await;
        peer.abort();
        let e = round.expect_err("nothing answers the pull");
        assert!(
            matches!(&e, ProtocolError::TimedOut(what) if what == "the reply to a pull"),
            "{e:?}"
        );
        assert_failed_on_the_silence_bound(began.elapsed());
    }

    /// **A peer that freezes in the middle of the divergence check costs the silence
    /// bound, not the round's thirty seconds.** The fake peer is level with the
    /// member, so there is no pull: it answers the first request, reads the
    /// `AskDivergence` and says nothing more. A lab with frozen peers (2026-10-28)
    /// found this the request every 30 s round timeout was waiting on.
    #[tokio::test(start_paused = true)]
    async fn a_peer_frozen_in_the_divergence_check_fails_the_round_on_the_silence_bound() {
        use tokio::io::DuplexStream;
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();

        async fn freezing_peer(mut stream: DuplexStream) {
            match read_frame(&mut stream).await.unwrap() {
                Message::AskVersions { .. } => {}
                other => panic!("expected AskVersions, got {other:?}"),
            }
            let level = VersionVector::new();
            let answer = Message::Vectors {
                servable: level.clone(),
                witnessed: level,
                facts: None,
                facts_gen: None,
                echo: None,
                replay_from: None,
                newest_epochs: Vec::new(),
            };
            write_frame(&mut stream, &answer).await.unwrap();
            match read_frame(&mut stream).await.unwrap() {
                Message::AskDivergence { .. } => {}
                other => panic!("expected the divergence check, got {other:?}"),
            }
            std::future::pending::<()>().await;
        }

        let (ours, theirs) = tokio::io::duplex(MAX_FRAME);
        let peer = tokio::spawn(freezing_peer(theirs));
        let began = Instant::now();
        let addr: SocketAddr = "127.0.0.1:4".parse().unwrap();
        let round = sync_over(&engine, ours, addr, node(7), None, &mut PeerStalls::new()).await;
        peer.abort();
        let e = round.expect_err("nothing answers the check");
        assert!(
            matches!(&e, ProtocolError::TimedOut(what) if what == "the reply to the divergence check"),
            "{e:?}"
        );
        assert_failed_on_the_silence_bound(began.elapsed());
    }

    /// A round that failed on the silence bound did so after its ten seconds and well
    /// before the round's thirty (a clock paused, so exactly).
    fn assert_failed_on_the_silence_bound(took: Duration) {
        assert!(took >= REPLY_SILENCE_TIMEOUT, "{took:?}");
        assert!(took < REPLY_SILENCE_TIMEOUT + Duration::from_secs(1), "{took:?}");
    }

    /// One empty window, as the bytes a peer would send for it.
    fn frame_bytes() -> Vec<u8> {
        let window = Message::Entries {
            entries: Vec::new(),
            scanned_to: Hlc::ZERO,
            exhausted: true,
            passed_through: None,
        };
        let body = bson::serialize_to_vec(&window).unwrap();
        let mut bytes = (body.len() as u32).to_be_bytes().to_vec();
        bytes.extend_from_slice(&body);
        bytes
    }

    /// A peer that sends `bytes` in `pieces` equal parts, `gap` apart, then goes
    /// quiet for good.
    fn trickling(bytes: Vec<u8>, pieces: usize, gap: Duration) -> tokio::io::DuplexStream {
        use tokio::io::AsyncWriteExt;
        let (ours, mut theirs) = tokio::io::duplex(MAX_FRAME);
        tokio::spawn(async move {
            let size = bytes.len().div_ceil(pieces);
            for (n, piece) in bytes.chunks(size).enumerate() {
                if n > 0 {
                    tokio::time::sleep(gap).await;
                }
                theirs.write_all(piece).await.unwrap();
                theirs.flush().await.unwrap();
            }
            std::future::pending::<()>().await;
        });
        ours
    }

    /// **The bound is on silence, not on the frame.** A reply that trickles in, each
    /// gap inside the bound and the whole frame far past it (and past the round's
    /// thirty seconds), is read whole, for both bounded requests; a replay's reply
    /// (no partial window) keeps no bound of this kind at all. Fails if the bound is
    /// put on the whole frame.
    #[tokio::test(start_paused = true)]
    async fn a_reply_that_keeps_arriving_is_not_cut_by_the_silence_bound() {
        let gap = REPLY_SILENCE_TIMEOUT - Duration::from_secs(3);
        let pieces = 8;
        assert!(
            gap * (pieces as u32 - 1) > REQUEST_TIMEOUT,
            "the frame outlasts the round's limit"
        );
        let began = Instant::now();
        let mut pull = trickling(frame_bytes(), pieces, gap);
        assert!(matches!(read_pull_reply(&mut pull, true).await, Ok(Message::Entries { .. })));
        assert!(began.elapsed() > REPLY_SILENCE_TIMEOUT);
        let mut check = trickling(frame_bytes(), pieces, gap);
        assert!(matches!(read_divergence_reply(&mut check).await, Ok(Message::Entries { .. })));
    }

    /// **A freeze inside a frame is silence too, wherever it lands.** The peer sends
    /// part of the length prefix, or the prefix and part of the body, and stops: each
    /// fails with the reply's own text after the silence bound, not after the round's
    /// thirty. Fails if a frame in progress is given the request timeout.
    #[tokio::test(start_paused = true)]
    async fn a_freeze_inside_the_prefix_or_the_body_fails_on_the_silence_bound() {
        use tokio::io::AsyncWriteExt;
        let whole = frame_bytes();
        for (sent, what_frozen) in [(2, "the length prefix"), (whole.len() / 2, "the body")] {
            for divergence in [false, true] {
                let (mut ours, mut theirs) = tokio::io::duplex(MAX_FRAME);
                theirs.write_all(&whole[..sent]).await.unwrap();
                theirs.flush().await.unwrap();
                let began = Instant::now();
                let (read, what) = if divergence {
                    (read_divergence_reply(&mut ours).await, "the reply to the divergence check")
                } else {
                    (read_pull_reply(&mut ours, true).await, "the reply to a pull")
                };
                let e = read.expect_err(what_frozen);
                assert!(
                    matches!(&e, ProtocolError::TimedOut(w) if w == what),
                    "{what_frozen}, {what}: {e:?}"
                );
                assert_failed_on_the_silence_bound(began.elapsed());
                drop(theirs);
            }
        }
    }

    /// A reply that arrives inside the bound is read, and a request that cannot take a
    /// partial window (a replay) keeps the round's own limit however late its reply is.
    #[tokio::test(start_paused = true)]
    async fn a_replays_reply_keeps_the_round_limit_and_an_early_reply_is_read() {
        let mut early = trickling(frame_bytes(), 1, Duration::ZERO);
        assert!(read_pull_reply(&mut early, true).await.is_ok());
        let late = REPLY_SILENCE_TIMEOUT + Duration::from_secs(5);
        let replay = tokio::spawn(async move {
            let (mut ours, mut theirs) = tokio::io::duplex(MAX_FRAME);
            tokio::spawn(async move {
                tokio::time::sleep(late).await;
                tokio::io::AsyncWriteExt::write_all(&mut theirs, &frame_bytes()).await.unwrap();
                std::future::pending::<()>().await;
            });
            read_pull_reply(&mut ours, false).await
        });
        assert!(replay.await.unwrap().is_ok(), "a replay's reply is waited for");
    }

    /// The bound is the handshake's, shorter than the request timeout it replaces.
    /// That a serving walk's budget fits inside it is the const assert beside
    /// [`REPLY_SILENCE_TIMEOUT`].
    #[test]
    fn the_silence_bound_is_the_handshakes_and_shorter_than_the_request_timeout() {
        assert_eq!(REPLY_SILENCE_TIMEOUT, HANDSHAKE_TIMEOUT);
        assert!(REPLY_SILENCE_TIMEOUT < REQUEST_TIMEOUT);
    }

    /// An idle two-node cluster's rounds end as rounds, not as failures. Each
    /// round used to end with the dialler dropping its TLS stream, which the
    /// serving side read as an end with no `close_notify` and logged at WARN
    /// as `peer connection failed` with reason `io`, every round from every
    /// peer (0.40.0 and 0.40.1, about every five seconds on an idle cluster).
    #[tokio::test]
    async fn a_round_between_two_nodes_ends_without_a_failure() {
        let (a, _a_dir, addr, mut served) = serving_counted().await;
        let orders = a.create_collection("shop", "orders").unwrap();
        a.insert(&orders, bson::doc! { "_id": 1 }).unwrap();
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        let mut stalls = PeerStalls::new();
        for _ in 0..3 {
            sync_once_with(&b, addr, CLOSING_SECRET, None, &mut stalls).await.unwrap();
        }
        served.ended(3).await;
        assert!(b.get_collection("shop", "orders").is_ok(), "premise: the rounds replicated");
        assert_eq!(*served.failures.lock(), [], "a round's end logged as `peer connection failed`");
    }

    /// The dialler's half: a round ends with `close_notify`, so the serving
    /// side reads the end TLS defines, not an error, whatever build it runs.
    #[tokio::test]
    async fn a_round_ends_with_close_notify() {
        let dir = tempfile::tempdir().unwrap();
        let a = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let served = tokio::spawn(test_serving::serve_one_recording(a, listener, CLOSING_SECRET));
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        sync_once_with(&b, addr, CLOSING_SECRET, None, &mut PeerStalls::new()).await.unwrap();
        let ended = served.await.unwrap();
        assert_eq!(ended.as_deref(), Some("close_notify"), "the round ended without it");
    }

    /// The serving side's half: a dialler that drops its connection after a
    /// whole exchange, with no `close_notify`, as every build before 0.41 did
    /// and as any process does when it goes, has closed it, not failed.
    #[tokio::test]
    async fn a_dropped_connection_at_a_frame_boundary_is_a_close() {
        let (a, _a_dir, addr, mut served) = serving_counted().await;
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        let (mut stream, _) = dial(&b, addr, CLOSING_SECRET, None).await.unwrap();
        write_frame(
            &mut stream,
            &Message::AskVersions { facts: None, facts_gen: None, echo: None },
        )
        .await
        .unwrap();
        assert!(read_frame(&mut stream).await.is_ok(), "premise: a whole exchange");
        drop(stream);
        served.ended(1).await;
        assert_eq!(*served.failures.lock(), [], "a close counted as a serve failure");
        drop(a);
    }

    /// And a connection that ends inside a frame still failed, with or
    /// without `close_notify`: the peer went away mid-request.
    #[tokio::test]
    async fn a_connection_that_ends_mid_frame_is_still_a_failure() {
        use tokio::io::AsyncWriteExt;
        let (_a, _a_dir, addr, mut served) = serving_counted().await;
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        for orderly in [false, true] {
            let (mut stream, _) = dial(&b, addr, CLOSING_SECRET, None).await.unwrap();
            // Two of a length prefix's four bytes, then the end.
            stream.write_all(&[0, 0]).await.unwrap();
            stream.flush().await.unwrap();
            if orderly {
                close(&mut stream).await;
            }
            drop(stream);
        }
        served.ended(2).await;
        let failures = served.failures.lock().clone();
        assert_eq!(failures.len(), 2, "{failures:?}");
        assert!(failures.iter().all(|f| matches!(f, ServeFailure::Io)), "{failures:?}");
    }

    /// A round that failed contributes nothing to the catching-up marker, whatever
    /// it read before it failed; one that succeeded contributes what it read.
    #[test]
    fn only_a_round_that_succeeded_contributes_its_contact() {
        let candidate = || crate::catchup::Reached {
            node: NodeId::from_bytes([7; 16]),
            servable: VersionVector::new(),
            witnessed: VersionVector::new(),
            facts: None,
        };
        let mut stalls = PeerStalls::new();
        stalls.reached_candidates.push(candidate());
        let failed: Result<(), ProtocolError> = Err(ProtocolError::Closed);
        assert!(stalls.take_reached_after(&failed).is_empty(), "a failed round is no contact");
        assert!(stalls.reached_candidates.is_empty(), "and it does not linger for the next");

        stalls.reached_candidates.push(candidate());
        let succeeded: Result<(), ProtocolError> = Ok(());
        assert_eq!(stalls.take_reached_after(&succeeded).len(), 1);
    }

    /// A connection from this node to itself is ended by the listener that
    /// receives it, having read the handshake: nothing it would serve is a
    /// statement about the cluster, and the dialler must not count it a peer.
    #[tokio::test]
    async fn a_connection_from_this_node_to_itself_is_ended_by_the_listener() {
        const SECRET: &str = "a-self-contact-secret";
        const BINDING: &[u8] = b"a-self-contact-binding";
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let (mut ours, theirs) = tokio::io::duplex(MAX_FRAME);
        let serving =
            serve_peer(&engine, theirs, SECRET, BINDING, None, ServeBudgets::serving(), None);
        let asking = async {
            let them = open_handshake(&engine, &mut ours, SECRET, BINDING).await.unwrap();
            assert_eq!(them, engine.node_id(), "premise: the peer named is this node");
            read_frame(&mut ours).await
        };
        // Bounded: a listener that did not end the contact would leave both sides
        // waiting on each other.
        let (served, answer) =
            tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serving, asking) })
                .await
                .expect("the listener ended the contact");
        assert!(served.is_ok(), "{served:?}");
        assert!(matches!(answer, Err(ProtocolError::Closed)), "{answer:?}");
    }

    /// A responder whose digest answer meets the node's stop ends the contact at
    /// once and quietly: no error, no half answer, and not the warning-and-answer-
    /// without-digests that any other fault of the digest gets. A stopping node
    /// that went on to write a frame would hold the stop up for a peer's read.
    #[tokio::test]
    async fn a_digest_answer_that_meets_the_stop_ends_the_contact_quietly() {
        const SECRET: &str = "a-digest-stop-secret";
        const BINDING: &[u8] = b"a-digest-stop-binding";
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let orders = engine.create_collection("shop", "orders").unwrap();
        engine.insert(&orders, bson::doc! { "_id": 1 }).unwrap();
        let other_dir = tempfile::tempdir().unwrap();
        let other = Engine::open(&other_dir.path().join("kimmy.redb")).unwrap();
        // One key of the requester's, which the answer subtracts by a point read:
        // the read looks for the stop.
        let ask = kimmy_storage::DigestAsk {
            plain: kimmy_core::VersionVector::default(),
            cut: engine.witnessed_vector().unwrap(),
            uncovered: vec![kimmy_storage::Uncovered {
                collection: orders.id,
                keys: vec![serde_bytes::ByteBuf::from(vec![1u8])],
            }],
            busy: None,
        };
        for stopping in [false, true] {
            let (mut ours, theirs) = tokio::io::duplex(MAX_FRAME);
            let serving =
                serve_peer(&engine, theirs, SECRET, BINDING, None, ServeBudgets::serving(), None);
            let (other, ask) = (&other, &ask);
            // Moved in, so the stream closes when the answer is read and a
            // responder that did answer sees the end of the contact.
            let asking = async move {
                open_handshake(other, &mut ours, SECRET, BINDING).await.unwrap();
                write_frame(
                    &mut ours,
                    &Message::AskDivergence {
                        probe: None,
                        digest: Some(ask.clone()),
                        definitions: None,
                        register: None,
                    },
                )
                .await
                .unwrap();
                read_frame(&mut ours).await
            };
            if stopping {
                engine.stop_walks();
            }
            let (served, answer) = tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(serving, asking)
            })
            .await
            .expect("the contact ended");
            if stopping {
                assert!(served.is_ok(), "the stop is not an error: {served:?}");
                assert!(
                    matches!(answer, Err(ProtocolError::Closed)),
                    "a stopping responder wrote an answer: {answer:?}"
                );
            } else {
                // The requester left after the answer: the end of an ordinary contact.
                assert!(matches!(served, Ok(()) | Err(ProtocolError::Closed)), "{served:?}");
                assert!(
                    matches!(answer, Ok(Message::Divergence { digests: Some(_), .. })),
                    "premise: the same request is answered with digests: {answer:?}"
                );
            }
        }
    }

    /// A digest request whose `cut` is not a version vector (a key that names a node
    /// and no epoch, as a build before epochs wrote it) is answered as a request
    /// for no digest: the count half is answered, the connection goes on, the
    /// failure is counted once as `malformed` and said once for the peer, and the
    /// next request on the same connection with a good cut is answered with
    /// digests (ADR-139: an error inside replication must never wedge it).
    #[tokio::test]
    async fn a_digest_request_with_a_malformed_cut_is_answered_without_digests_and_the_contact_goes_on()
     {
        use tokio::io::AsyncWriteExt;
        const SECRET: &str = "a-malformed-cut-secret";
        const BINDING: &[u8] = b"a-malformed-cut-binding";
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let orders = engine.create_collection("shop", "orders").unwrap();
        engine.insert(&orders, bson::doc! { "_id": 1 }).unwrap();
        let other_dir = tempfile::tempdir().unwrap();
        let other = Engine::open(&other_dir.path().join("kimmy.redb")).unwrap();
        let good = kimmy_storage::DigestAsk {
            plain: kimmy_core::VersionVector::default(),
            cut: engine.witnessed_vector().unwrap(),
            uncovered: Vec::new(),
            busy: None,
        };
        assert!(!good.cut.is_empty(), "premise: the cut names an origin");
        // The same request with its first cut key rewritten to a node alone.
        let mut bad = bson::serialize_to_document(&Message::AskDivergence {
            probe: Some(orders.id),
            digest: Some(good.clone()),
            definitions: None,
            register: None,
        })
        .unwrap();
        let cut = bad
            .get_document_mut("AskDivergence")
            .unwrap()
            .get_document_mut("digest")
            .unwrap()
            .get_document_mut("cut")
            .unwrap();
        let (key, value) = cut.iter().next().map(|(k, v)| (k.clone(), v.clone())).unwrap();
        cut.remove(&key);
        cut.insert(key.split('/').next().unwrap().to_string(), value);
        let bad = bson::serialize_to_vec(&bad).unwrap();

        let failures = Arc::new(std::sync::Mutex::new(Vec::new()));
        let hook: ServeFailHook = {
            let failures = Arc::clone(&failures);
            Arc::new(move |failure| failures.lock().unwrap().push(failure))
        };
        let (mut ours, theirs) = tokio::io::duplex(MAX_FRAME);
        let serving = serve_peer_counting(
            &engine,
            theirs,
            SECRET,
            BINDING,
            None,
            Some(&hook),
            ServeBudgets::serving(),
            None,
            None,
        );
        let (other, good, bad) = (&other, &good, &bad);
        let asking = async move {
            open_handshake(other, &mut ours, SECRET, BINDING).await.unwrap();
            ours.write_all(&(bad.len() as u32).to_be_bytes()).await.unwrap();
            ours.write_all(bad).await.unwrap();
            let first = read_frame(&mut ours).await;
            write_frame(
                &mut ours,
                &Message::AskDivergence {
                    probe: None,
                    digest: Some(good.clone()),
                    definitions: None,
                    register: None,
                },
            )
            .await
            .unwrap();
            let second = read_frame(&mut ours).await;
            (first, second)
        };
        let (served, (first, second)) =
            tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serving, asking) })
                .await
                .expect("the contact ended");
        assert!(matches!(served, Ok(()) | Err(ProtocolError::Closed)), "{served:?}");
        assert!(
            matches!(
                first,
                Ok(Message::Divergence {
                    digests: None,
                    digest_busy: false,
                    probe_count: Some(1),
                    ..
                })
            ),
            "the count half is answered, with no digests: {first:?}"
        );
        assert!(
            matches!(second, Ok(Message::Divergence { digests: Some(_), .. })),
            "and the next request, with a good cut, is answered with digests: {second:?}"
        );
        assert_eq!(*failures.lock().unwrap(), vec![ServeFailure::Malformed], "counted once");
    }

    /// B3 half 2: what a responder says to a divergence request, by raw frames.
    /// The definitions are present iff the request carried them; the digest's
    /// busy flag does not gate them; and a request whose two cuts differ is
    /// answered without them, at neither.
    #[tokio::test]
    async fn the_responder_answers_definitions_iff_asked_and_whatever_the_digest_says() {
        const SECRET: &str = "a-definition-answer-secret";
        const BINDING: &[u8] = b"a-definition-answer-binding";
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let orders = engine.create_collection("shop", "orders").unwrap();
        engine
            .create_index(
                "shop",
                "orders",
                vec![kimmy_core::IndexField::ascending("a")],
                false,
                None,
            )
            .unwrap();
        engine.insert(&orders, bson::doc! { "_id": 1 }).unwrap();
        let other_dir = tempfile::tempdir().unwrap();
        let other = Engine::open(&other_dir.path().join("kimmy.redb")).unwrap();
        let cut = engine.witnessed_vector().unwrap();
        let digest = || kimmy_storage::DigestAsk { cut: cut.clone(), ..Default::default() };
        let definitions = |cut: &VersionVector| kimmy_storage::DefinitionAsk::new(cut.clone(), []);
        let mut other_cut = cut.clone();
        other_cut.insert(
            kimmy_core::Origin::new(
                kimmy_core::NodeId::from_bytes([42; 16]),
                kimmy_core::Epoch::ZERO,
            ),
            kimmy_core::Hlc::new(1, 0),
        );
        let cases: Vec<(&str, Message, bool)> = vec![
            (
                "not asked",
                Message::AskDivergence {
                    probe: None,
                    digest: Some(digest()),
                    definitions: None,
                    register: None,
                },
                false,
            ),
            (
                "asked, digest asked at the same cut",
                Message::AskDivergence {
                    probe: None,
                    digest: Some(digest()),
                    definitions: Some(definitions(&cut)),
                    register: None,
                },
                true,
            ),
            (
                "asked with no digest at all",
                Message::AskDivergence {
                    probe: None,
                    digest: None,
                    definitions: Some(definitions(&cut)),
                    register: None,
                },
                true,
            ),
            (
                "asked at another cut than the digest's",
                Message::AskDivergence {
                    probe: None,
                    digest: Some(digest()),
                    definitions: Some(definitions(&other_cut)),
                    register: None,
                },
                false,
            ),
        ];
        for (what, request, expect_definitions) in cases {
            let busy = engine.hold_digest_probe_for_test();
            let (mut ours, theirs) = tokio::io::duplex(MAX_FRAME);
            let serving =
                serve_peer(&engine, theirs, SECRET, BINDING, None, ServeBudgets::serving(), None);
            let (other, request) = (&other, &request);
            let asking = async move {
                open_handshake(other, &mut ours, SECRET, BINDING).await.unwrap();
                write_frame(&mut ours, request).await.unwrap();
                read_frame(&mut ours).await
            };
            let (served, answer) = tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(serving, asking)
            })
            .await
            .expect("the contact ended");
            drop(busy);
            assert!(matches!(served, Ok(()) | Err(ProtocolError::Closed)), "{what}: {served:?}");
            let Ok(Message::Divergence { definitions, digest_busy, .. }) = answer else {
                panic!("{what}: {answer:?}");
            };
            assert_eq!(definitions.is_some(), expect_definitions, "{what}");
            // The digest's busy flag is the digest's: the definitions came
            // whether or not the digest could be answered.
            if request_has_digest(request) {
                assert!(digest_busy, "{what}: the digest was held busy");
            }
            if let Some(reply) = definitions {
                assert!(reply.entries.iter().any(|e| e.collection == orders.id), "{what}");
            }
        }
    }

    fn request_has_digest(request: &Message) -> bool {
        matches!(request, Message::AskDivergence { digest: Some(_), .. })
    }

    /// The per-peer detail set is pruned with the collections held and with the
    /// members the node still has; a node with no member list prunes by
    /// collection alone.
    #[test]
    fn the_definition_detail_is_pruned_by_collection_and_by_peer() {
        let mut stalls = PeerStalls::new();
        let (p1, p2) = (NodeId::from_bytes([1; 16]), NodeId::from_bytes([2; 16]));
        let (c1, c2, c3) = (CollectionId(1), CollectionId(2), CollectionId(3));
        stalls.set_definition_detail(p1, [c1, c2, c3].into_iter().collect());
        stalls.set_definition_detail(p2, [c1].into_iter().collect());
        stalls.retain_definition_detail(Some(&BTreeSet::from([p1])), &BTreeSet::from([c1, c2]));
        assert_eq!(stalls.definition_detail(&p1), vec![c1, c2], "c3 is gone from p1");
        assert!(stalls.definition_detail(&p2).is_empty(), "p2 left");
        stalls.set_definition_detail(p2, [c1, c2].into_iter().collect());
        stalls.retain_definition_detail(None, &BTreeSet::from([c2]));
        assert_eq!(stalls.definition_detail(&p1), vec![c2]);
        assert_eq!(stalls.definition_detail(&p2), vec![c2], "no member list: by collection alone");
    }

    /// B3 half 2, the requester's side over the wire: asked of every peer at
    /// every checked contact, at the digest's own cut; a peer that answers none
    /// is `Unanswered` and never compared; the answer of a peer whose digest
    /// said busy is compared all the same.
    #[tokio::test]
    async fn a_peer_that_answers_no_definitions_is_unanswered_and_every_contact_asks_at_the_digests_cut()
     {
        use kimmy_storage::DefinitionAnswered::Unanswered;
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        engine.create_collection("shop", "orders").unwrap();
        for capable in [false, true] {
            let (ours, mut peer_end) = tokio::io::duplex(MAX_FRAME);
            let peer = tokio::spawn(async move {
                let Ok(Message::AskVersions { .. }) = read_frame(&mut peer_end).await else {
                    return None;
                };
                let vectors = Message::Vectors {
                    servable: VersionVector::new(),
                    witnessed: VersionVector::new(),
                    facts: None,
                    facts_gen: None,
                    echo: None,
                    replay_from: None,
                    newest_epochs: Vec::new(),
                };
                write_frame(&mut peer_end, &vectors).await.unwrap();
                let Ok(Message::AskDivergence { digest, definitions, .. }) =
                    read_frame(&mut peer_end).await
                else {
                    return None;
                };
                let answer = Message::Divergence {
                    collections: Vec::new(),
                    probe_count: None,
                    incarnations: Vec::new(),
                    digests: None,
                    digest_busy: false,
                    definitions: None,
                    register: None,
                };
                write_frame(&mut peer_end, &answer).await.unwrap();
                Some((digest, definitions))
            });
            let mut stalls = PeerStalls::new();
            let them = kimmy_core::NodeId::from_bytes([9; 16]);
            if capable {
                stalls.digest_capable.insert(them);
            }
            stalls.set_definition_detail(them, [CollectionId(5)].into_iter().collect());
            let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
            let outcome = sync_over_within(
                &engine,
                ours,
                addr,
                them,
                None,
                &mut stalls,
                Duration::from_secs(5),
            )
            .await
            .expect("the round");
            let (digest, definitions) = peer.await.unwrap().expect("a request was made");
            let definitions = definitions.expect("every contact asks, capable or not");
            assert_eq!(
                digest.expect("the digest is asked too").cut,
                definitions.cut,
                "one cut for both halves"
            );
            assert_eq!(definitions.detail, vec![CollectionId(5)], "the detail set is asked for");
            let round = outcome.definitions.expect("asked");
            assert_eq!(round.answered, Unanswered);
            assert!(round.verdicts.is_empty(), "never compared");
        }
    }

    /// A whole-database pull holds the catching-up marker from its begin, with a page
    /// applied or with none, and one that is complete holds nothing, though it is not yet
    /// dropped from the map (applying the last page marks it complete before steps that can
    /// still fail).
    ///
    /// **What a pull with no page holds was changed on purpose** (ADR-202): it held nothing,
    /// so a member whose first page never arrived marked at each ask and was cleared by a
    /// later tick, over and over, and a join that restarted from page one stopped holding
    /// in the middle of its join.
    #[test]
    fn a_whole_pull_holds_with_or_without_a_page_and_not_once_complete() {
        let peer = NodeId::from_bytes([5; 16]);
        let mut stalls = PeerStalls::new();
        stalls.snapshot_progress(peer, None, kimmy_storage::SnapshotPolicy::All);
        assert!(stalls.snapshot_pending(None), "begun, no page yet");

        let a_dir = tempfile::tempdir().unwrap();
        let a = Engine::open(&a_dir.path().join("kimmy.redb")).unwrap();
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        let orders = a.create_collection("shop", "orders").unwrap();
        a.insert(&orders, bson::doc! { "_id": 1 }).unwrap();
        let page = a.snapshot_page(None, None).unwrap();
        let mut progress = kimmy_storage::SnapshotProgress::whole_database();
        b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
        assert!(progress.is_complete(), "premise: the one page was the last");
        stalls.snapshots.insert(peer, progress);
        assert!(!stalls.snapshot_pending(None), "complete");
    }

    /// ADR-212: A replay whose lost entries name a collection this
    /// member cannot take yet (its creation waits for this member's drop purger)
    /// returns from each round with the peer unanswered: past the peer's hold the
    /// member serves as `unknown (owed)`, and the rounds that prove the same lost
    /// entries again neither gate it again nor wake its streams. Once the
    /// collection can be taken, the next round answers and a covering tick clears
    /// the member.
    #[tokio::test]
    async fn a_replay_stuck_on_a_collection_not_here_yet_serves_as_unknown_and_does_not_flap() {
        use crate::catchup::{CatchUp, Decision, Reached, ReplayTick, Tick, UnknownCause};
        use tokio::io::DuplexStream;

        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let me = engine.origin();
        // The collection the lost entries name was dropped here, and its purge is
        // still to run.
        let old = engine.create_collection("shop", "gone").unwrap();
        engine.insert(&old, bson::doc! { "_id": 1 }).unwrap();
        engine.drop_collection("shop", "gone").unwrap();
        let at_open = engine.own_position_at_open();
        // Writes this member made and lost, later than the local drop.
        let base = kimmy_storage::physical_now_ms() + 60_000;
        let create = OplogEntry {
            stamp: kimmy_core::Stamp::new(Hlc::new(base + 3_000, 0), me.node, me.epoch),
            kind: kimmy_core::OpKind::CreateCollection,
            collection: CollectionId::derive("shop", "gone"),
            doc_id: None,
            body: Some(
                bson::serialize_to_vec(&kimmy_core::CollectionCreate {
                    db: "shop".into(),
                    name: "gone".into(),
                    merge_policy: kimmy_core::MergePolicy::Document,
                    validator: None,
                    join_retention_ms: None,
                    loss_limits: None,
                    stage: None,
                    indexes: Vec::new(),
                    validator_changed: None,
                    append_only: false,
                })
                .unwrap(),
            ),
            meta: None,
        };
        let insert = OplogEntry {
            stamp: kimmy_core::Stamp::new(Hlc::new(base + 4_000, 0), me.node, me.epoch),
            kind: kimmy_core::OpKind::Insert,
            collection: CollectionId::derive("shop", "gone"),
            doc_id: Some(kimmy_core::DocId::Int64(7)),
            body: Some(bson::serialize_to_vec(&bson::doc! { "_id": 7_i64 }).unwrap()),
            meta: None,
        };
        let served = std::cell::RefCell::new(vec![create, insert]);
        // This member's own startup write, above the lost ones.
        engine.advance_clock_past(&kimmy_core::Stamp::new(
            Hlc::new(base + 5_000, 0),
            me.node,
            me.epoch,
        ));
        let startup = engine.create_collection("shop", "startup").unwrap();
        engine.insert(&startup, bson::doc! { "_id": "registered" }).unwrap();

        let marker_dir = tempfile::tempdir().unwrap();
        crate::catchup::write_marker(marker_dir.path(), crate::CatchUpReason::Restored).unwrap();
        let catch_up = CatchUp::open(marker_dir.path(), Duration::from_secs(120));
        let t0 = std::time::Instant::now();
        catch_up.arm_replay_at(at_open, None, t0).unwrap();
        let (b, c) = (node(1), node(2));
        catch_up.replay_finished(b);
        let mut theirs = VersionVector::new();
        theirs.insert(me, Hlc::new(base + 4_000, 0));

        async fn holder(mut stream: DuplexStream, window: Vec<OplogEntry>) {
            while let Ok(message) = read_frame(&mut stream).await {
                let Message::AskEntries { .. } = message else { panic!("{message:?}") };
                let scanned_to = window.last().unwrap().stamp.hlc;
                let entries = Message::Entries {
                    entries: window.clone(),
                    scanned_to,
                    exhausted: true,
                    passed_through: None,
                };
                if write_frame(&mut stream, &entries).await.is_err() {
                    return;
                }
            }
        }
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let round = || async {
            let (mut ours, theirs_end) = tokio::io::duplex(MAX_FRAME);
            let peer = tokio::spawn(holder(theirs_end, served.borrow().clone()));
            replay_own_origin(
                &engine,
                &mut ours,
                addr,
                c,
                &theirs,
                &catch_up,
                ample(),
                &RoundClock::default(),
            )
            .await
            .unwrap();
            drop(ours);
            peer.await.unwrap();
        };

        let members = crate::Members::default();
        members.insert_for_test("127.0.0.1:7001".parse().unwrap(), b);
        members.insert_for_test("127.0.0.1:7002".parse().unwrap(), c);
        let live = members.node_ids();
        let judge = |at: std::time::Instant| {
            let reached = [
                Reached {
                    node: b,
                    servable: engine.version_vector().unwrap(),
                    witnessed: VersionVector::new(),
                    facts: None,
                },
                Reached {
                    node: c,
                    servable: theirs.clone(),
                    witnessed: VersionVector::new(),
                    facts: None,
                },
            ];
            catch_up.replay_note_members(&ReplayTick {
                me: me.node,
                members: Some(&members),
                reached: &reached,
                expected_members: None,
                now: at,
            });
            catch_up.replay_settle();
            let mine = engine.witnessed_vector().unwrap();
            let servable = engine.version_vector().unwrap();
            catch_up.evaluate(&Tick {
                me: me.node,
                reached: &reached,
                mine_witnessed: &mine,
                mine_servable: &servable,
                snapshot_pending: false,
                stalled: &[],
                live: Some(&live),
                expected_members: None,
                now: at,
                since: catch_up.marks_seen(),
                level: None,
            })
        };
        let secs = Duration::from_secs;

        round().await;
        assert!(!catch_up.replay_answered(c), "the round is Ok, and C has not answered");
        assert_eq!(judge(t0 + secs(5)), Decision::Kept);
        assert_eq!(judge(t0 + secs(130)), Decision::Kept);
        assert_eq!(catch_up.unknown_because(t0 + secs(130)), Some(UnknownCause::OwedReplay));
        assert_eq!(catch_up.owed_members(), [c]);

        // The collection is still not here: the same entries are proven lost again.
        let mut changes = catch_up.subscribe();
        changes.mark_unchanged();
        for at in [135, 140] {
            round().await;
            assert_eq!(judge(t0 + secs(at)), Decision::Kept);
            assert!(!catch_up.gated(t0 + secs(at)), "{at} s: a repeated proof does not gate");
        }
        assert!(!changes.has_changed().unwrap(), "and wakes no stream");

        // A later round serves the same entries and one more, stamped above every
        // one proven so far: new evidence, so the member gates again, once. The
        // proof's stamp is the highest of the lost entries, not the lowest (which
        // is still the one already proven).
        served.borrow_mut().push(OplogEntry {
            stamp: kimmy_core::Stamp::new(Hlc::new(base + 4_500, 0), me.node, me.epoch),
            kind: kimmy_core::OpKind::Insert,
            collection: CollectionId::derive("shop", "gone"),
            doc_id: Some(kimmy_core::DocId::Int64(8)),
            body: Some(bson::serialize_to_vec(&bson::doc! { "_id": 8_i64 }).unwrap()),
            meta: None,
        });
        let woken = |changes: &mut tokio::sync::watch::Receiver<u64>| *changes.borrow_and_update();
        let before = woken(&mut changes);
        round().await;
        assert_eq!(woken(&mut changes), before + 1, "a higher proof wakes the streams once");
        assert!(catch_up.gated(t0 + secs(141)), "and gates the member again");
        assert_eq!(judge(t0 + secs(142)), Decision::Kept);
        // The same three again: nothing new.
        let before = woken(&mut changes);
        round().await;
        assert_eq!(judge(t0 + secs(145)), Decision::Kept);
        assert_eq!(woken(&mut changes), before, "the same proof again wakes nothing");

        // The purge runs; the next round takes the entries and answers.
        engine.finish_purges_now().unwrap();
        round().await;
        assert!(catch_up.replay_answered(c));
        assert!(engine.get_collection("shop", "gone").is_ok(), "the lost creation is back");
        assert_eq!(judge(t0 + secs(150)), Decision::Cleared("dominance"));
    }

    /// A replay the round cannot finish (its budget is spent after one window)
    /// goes on from where it got, and is finished by the next: the cursor is what
    /// keeps a tail longer than a round from being fetched from its start again.
    #[tokio::test]
    async fn a_replay_the_round_cannot_finish_goes_on_from_where_it_got() {
        const SECRET: &str = "a-replay-test-secret";
        const BINDING: &[u8] = b"a-replay-test-binding";
        let lost = MAX_BATCH as i64 * 2 + 50;

        // The writer, whose backup lacks the tail; a peer that holds all of it.
        let writer_dir = tempfile::tempdir().unwrap();
        let writer = Engine::open(&writer_dir.path().join("kimmy.redb")).unwrap();
        let orders = writer.create_collection("shop", "orders").unwrap();
        writer.insert_many(&orders, (0..2).map(|i| bson::doc! { "_id": i }).collect()).unwrap();
        let mut backup = Vec::new();
        writer.backup_to(&mut backup, kimmy_storage::WalkScope::Request).unwrap();
        writer
            .insert_many(&orders, (2..2 + lost).map(|i| bson::doc! { "_id": i }).collect())
            .unwrap();
        let peer_dir = tempfile::tempdir().unwrap();
        let peer = Engine::open(&peer_dir.path().join("kimmy.redb")).unwrap();
        let mut from = Hlc::ZERO;
        loop {
            let window = writer
                .entries_for_peer(from, MAX_BATCH, kimmy_storage::WalkScope::Background)
                .unwrap();
            peer.apply_batch(&window.entries).unwrap();
            if window.exhausted {
                break;
            }
            from = window.entries.last().unwrap().stamp.hlc;
        }

        // The member: the backup restored, with a write of its own at start.
        let member_dir = tempfile::tempdir().unwrap();
        let path = member_dir.path().join("kimmy.redb");
        kimmy_storage::backup::restore(&path, &mut backup.as_slice()).unwrap();
        let member = Engine::open(&path).unwrap();
        assert_eq!(member.node_id(), writer.node_id());
        member.create_collection("shop", "startup").unwrap();
        let held = member.get_collection("shop", "orders").unwrap();
        let marker_dir = tempfile::tempdir().unwrap();
        let catch_up = crate::catchup::CatchUp::open(marker_dir.path(), Duration::from_secs(120));
        catch_up.arm_replay(member.own_position_at_open(), None).unwrap();
        let theirs = peer.version_vector().unwrap();
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();

        let round = |deadline: Instant| {
            let (member, peer, catch_up, theirs) = (&member, &peer, &catch_up, &theirs);
            async move {
                let (mut ours, served) = tokio::io::duplex(MAX_FRAME);
                let serving =
                    serve_peer(peer, served, SECRET, BINDING, None, ServeBudgets::serving(), None);
                let asking = async {
                    open_handshake(member, &mut ours, SECRET, BINDING).await.unwrap();
                    let done = replay_own_origin(
                        member,
                        &mut ours,
                        addr,
                        peer.node_id(),
                        theirs,
                        catch_up,
                        deadline,
                        &RoundClock::default(),
                    )
                    .await;
                    drop(ours);
                    done
                };
                let (_, done) = tokio::join!(serving, asking);
                done.unwrap();
            }
        };

        // One window, then the budget is spent: the cursor has moved, and the
        // replay is still owed.
        round(spent()).await;
        assert!(!catch_up.replay_answered(peer.node_id()), "one window is not the tail");
        let at_open = member.own_position_at_open();
        assert!(
            catch_up.replay_from(peer.node_id(), member.node_id())
                > crate::catchup::replay_after(at_open, member.node_id()),
            "the cursor moved"
        );
        let first = member.count(&held, kimmy_storage::WalkScope::Request).unwrap();
        assert!(first > 2 && first < 2 + lost as u64, "part of the tail is back: {first}");

        // The next round finishes it.
        round(ample()).await;
        assert!(catch_up.replay_answered(peer.node_id()));
        assert_eq!(
            member.count(&held, kimmy_storage::WalkScope::Request).unwrap(),
            2 + lost as u64
        );
        assert_eq!(catch_up.reason(), Some(crate::CatchUpReason::Restored));
    }

    /// The replay moves the clock past every stamp it reads, whether or not the
    /// entry can be applied yet: a lost write in a collection this member does not
    /// have stops the apply, and the write this member makes before the ordinary
    /// pull brings the collection must still be stamped above it.
    #[tokio::test]
    async fn the_replay_moves_the_clock_past_an_entry_it_could_not_apply() {
        const SECRET: &str = "a-replay-clock-secret";
        const BINDING: &[u8] = b"a-replay-clock-binding";
        let writer_dir = tempfile::tempdir().unwrap();
        let writer = Engine::open(&writer_dir.path().join("kimmy.redb")).unwrap();
        writer.create_collection("shop", "orders").unwrap();
        let mut backup = Vec::new();
        writer.backup_to(&mut backup, kimmy_storage::WalkScope::Request).unwrap();

        // The peer holds a write stamped ahead (inside the clock bound, which holds every replicated
        // stamp) with this member's origin, in a collection this member has never heard of.
        let peer_dir = tempfile::tempdir().unwrap();
        let peer = Engine::open(&peer_dir.path().join("kimmy.redb")).unwrap();
        let elsewhere = peer.create_collection("shop", "peer_only").unwrap();
        let ahead = kimmy_storage::physical_now_ms() + 100_000;
        let lost = kimmy_core::OplogEntry {
            stamp: kimmy_core::Stamp::new(Hlc::new(ahead, 0), writer.node_id(), writer.epoch()),
            kind: kimmy_core::OpKind::Insert,
            collection: elsewhere.id,
            doc_id: Some(kimmy_core::DocId::String("lost".into())),
            body: Some(bson::serialize_to_vec(&bson::doc! { "_id": "lost" }).unwrap()),
            meta: None,
        };
        peer.apply_batch(std::slice::from_ref(&lost)).unwrap();

        let member_dir = tempfile::tempdir().unwrap();
        let path = member_dir.path().join("kimmy.redb");
        kimmy_storage::backup::restore(&path, &mut backup.as_slice()).unwrap();
        let member = Engine::open(&path).unwrap();
        let orders = member.get_collection("shop", "orders").unwrap();
        member.create_collection("shop", "startup").unwrap();
        let marker_dir = tempfile::tempdir().unwrap();
        let catch_up = crate::catchup::CatchUp::open(marker_dir.path(), Duration::from_secs(120));
        catch_up.arm_replay(member.own_position_at_open(), None).unwrap();
        let theirs = peer.version_vector().unwrap();
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();

        let (mut ours, served) = tokio::io::duplex(MAX_FRAME);
        let serving =
            serve_peer(&peer, served, SECRET, BINDING, None, ServeBudgets::serving(), None);
        let asking = async {
            open_handshake(&member, &mut ours, SECRET, BINDING).await.unwrap();
            let done = replay_own_origin(
                &member,
                &mut ours,
                addr,
                peer.node_id(),
                &theirs,
                &catch_up,
                ample(),
                &RoundClock::default(),
            )
            .await;
            drop(ours);
            done
        };
        let (_, done) = tokio::join!(serving, asking);
        done.unwrap();
        assert_eq!(catch_up.reason(), Some(crate::CatchUpReason::Restored));
        assert!(member.get_collection("shop", "peer_only").is_err(), "premise: not applied");

        member.insert(&orders, bson::doc! { "_id": "after" }).unwrap();
        let mine = member.version_vector().unwrap().get(member.origin());
        assert!(mine > lost.stamp.hlc, "stamped above the lost write: {mine:?}");
    }

    /// The framing an array costs a frame beyond its elements' own encodings is a few
    /// bytes each, so the mebibyte `ENTRY_BUDGET` leaves for the envelope and that
    /// framing is far more than a full batch of entries needs (ADR-249). Entries need
    /// no framing term in `how_many_fit`: at the most a frame holds, 1,024 entries of
    /// the smallest size, what the array adds is a small fraction of the slack, and a
    /// frame filled to the budget stays inside `MAX_FRAME`.
    #[test]
    fn a_full_batch_of_entries_leaves_the_budgets_slack_for_the_arrays_framing() {
        let origin = kimmy_core::NodeId::from_bytes([3; 16]);
        let entry = |wall: u64| OplogEntry {
            stamp: kimmy_core::Stamp::new(Hlc::new(wall, 0), origin, Epoch::ZERO),
            kind: kimmy_core::OpKind::Insert,
            collection: kimmy_core::CollectionId(1),
            doc_id: Some(kimmy_core::DocId::Int64(1)),
            body: None,
            meta: None,
        };
        for count in [1usize, 2, 100, MAX_BATCH] {
            let entries: Vec<OplogEntry> = (0..count as u64).map(|i| entry(1 + i)).collect();
            let own: usize = entries.iter().map(|e| bson::serialize_to_vec(e).unwrap().len()).sum();
            let message = Message::Entries {
                entries,
                scanned_to: Hlc::new(1, 0),
                exhausted: false,
                passed_through: None,
            };
            let framed = bson::serialize_to_vec(&message).unwrap().len() + 4;
            let framing = framed - own;
            assert!(
                framing <= 32 * count + 256,
                "{count} entries: {framing} bytes beyond their own encodings"
            );
            assert!(
                ENTRY_BUDGET + framing <= MAX_FRAME,
                "{count} entries filling the budget leave the frame inside MAX_FRAME"
            );
        }
        // And at the most a frame holds, the framing is under 1% of the slack.
        let slack = MAX_FRAME - ENTRY_BUDGET;
        assert!(32 * MAX_BATCH + 256 < slack / 16, "the slack is far more than the framing");
    }

    /// [`how_many_fit`] answers most batches from [`at_most`], so that must be no less than what the entry takes: the
    /// largest numbers an entry holds, every kind of `_id`, and ids whose text is longest.
    #[test]
    fn an_entry_takes_no_more_than_the_size_a_batch_is_judged_by() {
        use kimmy_core::DocId;
        let ids = [
            None,
            Some(DocId::generate()),
            Some(DocId::Int64(i64::MIN)),
            Some(DocId::String(String::new())),
            Some(DocId::String("\u{0}\u{10ffff}".repeat(500))),
            Some(DocId::Binary { subtype: 255, bytes: vec![255; 1_000] }),
            DocId::try_from_bson(&bson::Bson::Decimal128(
                "-1.234567890123456789E-6000".parse().unwrap(),
            ))
            .ok(),
        ];
        assert!(ids[6].is_some());
        for id in ids {
            for (body, meta) in [(0, 0), (5, 0), (100_000, 3), (1, 100_000)] {
                let entry = OplogEntry {
                    stamp: kimmy_core::Stamp::new(
                        Hlc::new(i64::MAX as u64, u16::MAX),
                        kimmy_core::NodeId::from_bytes([255; 16]),
                        Epoch::MAX,
                    ),
                    kind: kimmy_core::OpKind::Insert,
                    collection: kimmy_core::CollectionId(u64::MAX),
                    doc_id: id.clone(),
                    body: Some(vec![255; body]),
                    meta: Some(vec![255; meta]),
                };
                let takes = bson::serialize_to_vec(&entry).unwrap().len();
                assert!(takes <= at_most(&entry), "{id:?}: {takes}");
            }
        }
    }
}

/// **A partial window never skips an entry** (ADR-194; the design note's
/// §4.4). Real stores, driven through the real round against the real serve,
/// with budgets of one to five rows and no time, until the drain ends.
///
/// The sender holds inserts from three or four origins whose walls come from
/// a few milliseconds, so origins tie at window ends, and some collide on a
/// unique index, so it holds violations it withholds (ADR-029). The requester
/// holds a random position on each origin, and on some a modelled snapshot
/// grant: entries up to a point held as state (`Position::Hold`), and its
/// position raised over them without a window, so its pulls name spans
/// (ADR-167, ADR-172). Writes land on the sender between pulls, and between
/// its answer of the vectors and its window, through a relay between the two
/// (P1); each lands above what the sender advertised of its origin at that
/// moment (P2), and some land below where the last window ended.
///
/// After every pull: **(a)** every insert of every origin at or below the
/// requester's position is there, against the sender's oplog as it now
/// stands; **(b)** computed with that pull's advertised vector, the next
/// request's scan start is past this one's, for any pull that did not reach
/// the tail. At the end, **(c)** the requester holds what one that pulled the
/// same sender without a budget holds, and no mark at or below its position:
/// each was served in a span and released.
///
/// Not generated: a collection the requester lacks (which only the ADR-148
/// hole makes, and which stops a window before any budget), and the two
/// exceptions to P2, retention and a snapshot's grant.
#[cfg(test)]
mod partial_windows_never_skip {
    use super::*;
    use bson::doc;
    use kimmy_core::Epoch;
    use kimmy_core::{DocId, IndexField, OpKind, Stamp};
    use proptest::prelude::*;
    use tokio::io::AsyncWriteExt;

    const SECRET: &str = "a-partial-window-secret";
    const BINDING: &[u8] = b"a-partial-window-binding";

    /// Origins to write as, across the byte range node ids sort by.
    const ORIGINS: [u8; 4] = [0x10, 0x60, 0xa0, 0xf0];

    #[derive(Clone, Debug)]
    struct Write {
        origin: usize,
        wall: u64,
        counter: u16,
        /// Takes the unique key of the write before it, so the sender mints
        /// a violation it never ships.
        collides: bool,
    }

    #[derive(Clone, Debug)]
    struct Case {
        origins: usize,
        initial: Vec<Write>,
        /// Per origin, how many of its initial writes the requester holds.
        held: Vec<usize>,
        /// Initial writes the requester holds as state, above its position.
        marks: Vec<usize>,
        /// Writes landing on the sender after pull `n`.
        between: Vec<(usize, Write)>,
        /// Writes landing on the sender inside pull `n`, between its vectors
        /// and its window.
        within: Vec<(usize, Write)>,
        /// Each pull's budget, cycled: rows with no time limit, or 0 for a
        /// pull whose time is spent at once, so it ends at the progress
        /// floor.
        budgets: Vec<u64>,
    }

    fn write() -> impl Strategy<Value = Write> {
        (0..4usize, 0..6u64, 0..3u16, proptest::bool::weighted(0.1))
            .prop_map(|(origin, wall, counter, collides)| Write { origin, wall, counter, collides })
    }

    fn case() -> impl Strategy<Value = Case> {
        (
            3..=4usize,
            proptest::collection::vec(write(), 8..32),
            proptest::collection::vec(0..16usize, 4),
            proptest::collection::vec(0..32usize, 0..4),
            proptest::collection::vec((0..16usize, write()), 0..6),
            proptest::collection::vec((0..16usize, write()), 0..4),
            proptest::collection::vec(0..=40u64, 1..6),
        )
            .prop_map(|(origins, initial, held, marks, between, within, budgets)| Case {
                origins,
                initial,
                held,
                marks,
                between,
                within,
                budgets,
            })
    }

    /// Stamps writes: an origin's walls from a few milliseconds above `base`,
    /// always above what the sender holds of that origin (P2), and unique.
    struct Stamper {
        base: u64,
        origins: usize,
        used: std::collections::BTreeSet<Stamp>,
        next_u: i64,
        last_u: i64,
    }

    impl Stamper {
        fn node(&self, write: &Write) -> kimmy_core::NodeId {
            kimmy_core::NodeId::from_bytes([ORIGINS[write.origin % self.origins]; 16])
        }

        /// Stamp `write` above `floor`, the sender's position on its origin,
        /// and make it an insert of a document of its own.
        fn entry(
            &mut self,
            coll: &kimmy_storage::CollectionMeta,
            write: &Write,
            floor: Hlc,
        ) -> OplogEntry {
            let node = self.node(write);
            let mut hlc = Hlc::new(self.base + write.wall, write.counter);
            while hlc <= floor || self.used.contains(&Stamp::new(hlc, node, Epoch::ZERO)) {
                hlc = hlc.successor();
            }
            self.used.insert(Stamp::new(hlc, node, Epoch::ZERO));
            let u = if write.collides && self.last_u > 0 {
                self.last_u
            } else {
                self.next_u += 1;
                self.next_u
            };
            self.last_u = u;
            let id = format!("{node}-{}-{}", hlc.wall_ms, hlc.counter);
            OplogEntry {
                stamp: Stamp::new(hlc, node, Epoch::ZERO),
                kind: OpKind::Insert,
                collection: coll.id,
                doc_id: Some(DocId::String(id.clone())),
                body: Some(bson::serialize_to_vec(&doc! { "_id": id, "u": u }).unwrap()),
                meta: None,
            }
        }

        /// Land `write` on the sender, above what it holds of the origin.
        fn land(&mut self, sender: &Engine, write: &Write) {
            let coll = sender.get_collection("db", "c").unwrap();
            let floor = sender
                .version_vector()
                .unwrap()
                .get(kimmy_core::Origin::new(self.node(write), Epoch::ZERO));
            let entry = self.entry(&coll, write, floor);
            sender.apply_remote(&coll, &entry).unwrap();
        }
    }

    fn engine() -> (Engine, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
    }

    /// Every entry of the sender's oplog, in stamp order.
    fn oplog(engine: &Engine) -> Vec<OplogEntry> {
        engine.read_oplog_from(Hlc::ZERO, usize::MAX, kimmy_storage::WalkScope::Request).unwrap()
    }

    /// A requester placed as the case says: the sender's own schema, the
    /// case's prefix of each origin in order, and its marks.
    fn placed(case: &Case, sender: &Engine) -> (Engine, tempfile::TempDir) {
        let (requester, dir) = engine();
        let entries = oplog(sender);
        let own: Vec<OplogEntry> =
            entries.iter().filter(|e| e.stamp.node == sender.node_id()).cloned().collect();
        requester.apply_batch(&own[..2]).unwrap();
        let coll = requester.get_collection("db", "c").unwrap();
        for (i, byte) in ORIGINS.iter().take(case.origins).enumerate() {
            let node = kimmy_core::NodeId::from_bytes([*byte; 16]);
            let of: Vec<OplogEntry> = entries
                .iter()
                .filter(|e| e.stamp.node == node && e.kind == OpKind::Insert)
                .cloned()
                .collect();
            let n = case.held[i] % (of.len() + 1);
            if n > 0 {
                requester.apply_batch(&of[..n]).unwrap();
            }
        }
        // A modelled snapshot grant (ADR-167, ADR-172): every insert of an
        // origin up to a picked one arrives as held state, as a snapshot's
        // pages bring it, and the position rises over them without a window,
        // as the grant raises it. So the marks lie at or below the position,
        // where only a span the pull names serves them and releases them.
        let inserts: Vec<&OplogEntry> =
            entries.iter().filter(|e| e.kind == OpKind::Insert).collect();
        for pick in &case.marks {
            let grant = inserts[pick % inserts.len()].stamp;
            let mine = requester.witnessed_vector().unwrap();
            if grant.hlc <= mine.get(grant.origin()) {
                continue;
            }
            for entry in inserts.iter().filter(|e| {
                e.stamp.node == grant.node
                    && e.stamp.hlc > mine.get(grant.origin())
                    && e.stamp <= grant
            }) {
                requester.apply_held_for_test(&coll, entry).unwrap();
            }
            let granted: VersionVector = [(grant.origin(), grant.hlc)].into_iter().collect();
            requester.absorb_witnessed(&granted).unwrap();
        }
        (requester, dir)
    }

    /// The serve budget for a case's `budgets` entry: `rows` examined with
    /// no time limit, or, for 0, a time already spent, which ends a window
    /// at its progress floor whatever the rows.
    fn budget(rows: u64) -> kimmy_storage::ExamineBudget {
        match rows {
            0 => kimmy_storage::ExamineBudget { time: Duration::ZERO, rows: u64::MAX },
            rows => kimmy_storage::ExamineBudget { time: Duration::MAX, rows },
        }
    }

    /// No budget at all: the comparison requester of oracle (c).
    const UNBUDGETED: kimmy_storage::ExamineBudget =
        kimmy_storage::ExamineBudget { time: Duration::MAX, rows: u64::MAX };

    /// One pull as a node makes it, handshake and round, against the
    /// sender's serve with `partial` as the budget a partial window gets;
    /// `within` lands on the sender once it has answered the vectors,
    /// before its window. The outcome, and where the request asked the scan
    /// to start.
    async fn pull(
        requester: &Engine,
        sender: &Engine,
        stalls: &mut PeerStalls,
        partial: kimmy_storage::ExamineBudget,
        within: impl FnOnce(),
    ) -> (Result<kimmy_storage::SyncOutcome, ProtocolError>, Option<Hlc>) {
        let (mut ours, near) = tokio::io::duplex(MAX_FRAME);
        let (far, theirs) = tokio::io::duplex(MAX_FRAME);
        let budgets =
            ServeBudgets { partial, whole: REQUEST_TIMEOUT, waits: ServeBudgets::serving().waits };
        let serving = serve_peer(sender, theirs, SECRET, BINDING, None, budgets, None);
        let asked: std::cell::Cell<Option<Hlc>> = std::cell::Cell::new(None);
        let relaying = async {
            let (mut near_read, mut near_write) = tokio::io::split(near);
            let (mut far_read, mut far_write) = tokio::io::split(far);
            let mut within = Some(within);
            let forward = async {
                while let Ok(message) = read_frame(&mut near_read).await {
                    if let Message::AskEntries { from, marked, .. } = &message {
                        asked.set(Some(marked.iter().map(|s| s.from).fold(*from, Hlc::min)));
                        if let Some(within) = within.take() {
                            within();
                        }
                    }
                    if write_frame(&mut far_write, &message).await.is_err() {
                        break;
                    }
                }
                let _ = far_write.shutdown().await;
            };
            let back = async {
                let _ = tokio::io::copy(&mut far_read, &mut near_write).await;
                let _ = near_write.shutdown().await;
            };
            tokio::join!(forward, back);
        };
        let pulling = async {
            open_handshake(requester, &mut ours, SECRET, BINDING).await.unwrap();
            let peer = "127.0.0.1:9".parse().unwrap();
            let outcome =
                sync_over(requester, &mut ours, peer, sender.node_id(), None, stalls).await;
            drop(ours);
            outcome
        };
        let (_, (), outcome) = tokio::join!(serving, relaying, pulling);
        (outcome, asked.get())
    }

    /// The replay of this member's own origin is asked of a peer once per run: a
    /// later round against a peer that has answered it asks nothing, though the
    /// peer has since learned more of this member's origin (its later writes), and
    /// a peer that has not answered it is asked again.
    #[tokio::test]
    async fn a_peer_is_asked_the_replay_once_per_run() {
        let member_dir = tempfile::tempdir().unwrap();
        let member = Engine::open(&member_dir.path().join("kimmy.redb")).unwrap();
        let peer_dir = tempfile::tempdir().unwrap();
        let peer = Engine::open(&peer_dir.path().join("kimmy.redb")).unwrap();
        let orders = member.create_collection("shop", "orders").unwrap();
        let docs = |from: i64, to: i64| (from..to).map(|i| bson::doc! { "_id": i }).collect();
        member.insert_many(&orders, docs(0, 3)).unwrap();
        let (caught, _) = pull(&peer, &member, &mut PeerStalls::new(), UNBUDGETED, || {}).await;
        caught.unwrap();
        assert_eq!(peer.version_vector().unwrap(), member.version_vector().unwrap());

        let marker_dir = tempfile::tempdir().unwrap();
        let catch_up = crate::catchup::CatchUp::open(marker_dir.path(), Duration::from_secs(120));
        catch_up.arm_replay(Hlc::ZERO, None).unwrap();
        let mut stalls = PeerStalls::new();
        stalls.set_catch_up(Some(Arc::clone(&catch_up)));

        let (first, asked) = pull(&member, &peer, &mut stalls, UNBUDGETED, || {}).await;
        first.unwrap();
        assert!(asked.is_some(), "the first round asks the peer for the replay");
        assert!(catch_up.replay_answered(peer.node_id()));

        // The member writes on and the peer learns of it: its vector for this
        // origin is past where the replay read to, and a round still asks nothing.
        member.insert_many(&orders, docs(3, 5)).unwrap();
        pull(&peer, &member, &mut PeerStalls::new(), UNBUDGETED, || {}).await.0.unwrap();
        for round in 0..2 {
            let (later, asked) = pull(&member, &peer, &mut stalls, UNBUDGETED, || {}).await;
            later.unwrap();
            assert_eq!(asked, None, "round {round}: a peer that has answered is not asked again");
        }

        // A peer that has not answered is asked: a fresh run, the same peer.
        let fresh_dir = tempfile::tempdir().unwrap();
        let fresh = crate::catchup::CatchUp::open(fresh_dir.path(), Duration::from_secs(120));
        fresh.arm_replay(Hlc::ZERO, None).unwrap();
        let mut again = PeerStalls::new();
        again.set_catch_up(Some(fresh));
        let (round, asked) = pull(&member, &peer, &mut again, UNBUDGETED, || {}).await;
        round.unwrap();
        assert!(asked.is_some(), "a peer that has not answered this run is asked");
    }

    /// Where the next request would ask the scan to start, against `theirs`:
    /// as a round computes it, from the requester's position and the spans it
    /// would name, resumed where `stalls` recorded. `None` when there would
    /// be nothing to ask.
    fn next_start(
        requester: &Engine,
        sender: kimmy_core::NodeId,
        stalls: &PeerStalls,
        theirs: &VersionVector,
    ) -> Option<Hlc> {
        let mine = requester.witnessed_figure().unwrap();
        let named: Vec<kimmy_storage::MarkedRange> =
            requester
                .held_marks_covered_by(&mine)
                .unwrap()
                .into_iter()
                .filter_map(|(span, _)| {
                    let through = span.through.min(theirs.get(span.origin));
                    let from = stalls
                        .marks_asked
                        .get(&(sender, span.origin))
                        .map_or(span.from, |asked| asked.resume.max(span.from));
                    (through >= span.from && from <= through)
                        .then_some(kimmy_storage::MarkedRange { from, through, ..span })
                })
                .collect();
        let from = entries_threshold(&mine, theirs, &named)?;
        Some(named.iter().map(|span| span.from).fold(from, Hlc::min))
    }

    /// Oracle (a): every insert the sender holds of an origin, at or below
    /// the requester's position on it, is a document the requester holds.
    fn nothing_skipped(requester: &Engine, sender: &Engine) -> Result<(), String> {
        let mine = requester.witnessed_figure().unwrap();
        let coll = requester.get_collection("db", "c").unwrap();
        for entry in oplog(sender).into_iter().filter(|e| e.kind == OpKind::Insert) {
            if entry.stamp.hlc <= mine.get(entry.stamp.origin()) {
                let id = entry.doc_id.clone().unwrap();
                if requester.get(&coll, &id).unwrap().is_none() {
                    return Err(format!(
                        "{:?} is at or below the position {:?} and was never delivered",
                        entry.stamp,
                        mine.get(entry.stamp.origin())
                    ));
                }
            }
        }
        Ok(())
    }

    /// What a requester ends with, for (c): its documents, and its position
    /// and oplog on every origin but its own.
    fn held(requester: &Engine) -> (Vec<String>, Vec<(kimmy_core::Origin, Hlc)>, Vec<Stamp>) {
        let coll = requester.get_collection("db", "c").unwrap();
        let mut docs = Vec::new();
        requester
            .for_each_doc(&coll, kimmy_storage::WalkScope::Request, |_, doc| {
                docs.push(doc.get_str("_id").unwrap_or_default().to_string());
                Ok(true)
            })
            .unwrap();
        docs.sort();
        let me = requester.node_id();
        let position =
            requester.witnessed_figure().unwrap().iter().filter(|(o, _)| o.node != me).collect();
        let stamps =
            oplog(requester).into_iter().map(|e| e.stamp).filter(|s| s.node != me).collect();
        (docs, position, stamps)
    }

    /// Run `case` against the oracles; whether any pull asked for a window.
    async fn run(case: Case) -> Result<bool, String> {
        let (sender, _sdir) = engine();
        sender.create_collection("db", "c").unwrap();
        let unique = vec![IndexField::ascending("u")];
        sender.create_index("db", "c", unique, true, Some("by_u".into())).unwrap();
        let base =
            sender.version_vector().unwrap().iter().map(|(_, h)| h.wall_ms).max().unwrap() + 1;
        let mut stamper =
            Stamper { base, origins: case.origins, used: Default::default(), next_u: 0, last_u: 0 };
        for write in &case.initial {
            stamper.land(&sender, write);
        }
        let (requester, _rdir) = placed(&case, &sender);
        let (unbudgeted, _udir) = placed(&case, &sender);

        // The drain is over at a pull that reached the tail after every write
        // landed: past the last pull a write lands after or within.
        let last_between = case.between.iter().map(|(n, _)| *n).max();
        let last_within = case.within.iter().map(|(n, _)| *n).max();
        let mut stalls = PeerStalls::new();
        let mut pulls = 0usize;
        // Whether any pull asked the sender for a window: a requester level
        // with the sender, no span to name, asks nothing, and no walk runs.
        let mut asked_any = false;
        loop {
            let theirs = sender.figure_vector().unwrap();
            let rows = budget(case.budgets[pulls % case.budgets.len()]);
            let within: Vec<Write> =
                case.within.iter().filter(|(n, _)| *n == pulls).map(|(_, w)| w.clone()).collect();
            let (outcome, start) = pull(&requester, &sender, &mut stalls, rows, || {
                for write in &within {
                    stamper.land(&sender, write);
                }
            })
            .await;
            let outcome = outcome.map_err(|e| format!("pull {pulls} failed: {e}"))?;
            asked_any |= start.is_some();
            // A pull that asked nothing had no window for `within` to land
            // inside, so it never ran: land those writes now, after the pull,
            // or the case loses them and every later pull asks nothing too.
            if start.is_none() {
                for write in &within {
                    stamper.land(&sender, write);
                }
            }
            nothing_skipped(&requester, &sender)
                .map_err(|e| format!("(a) after pull {pulls}: {e}"))?;
            // A partial window moved the position, however little it carried,
            // so the loop pulls again at once rather than a tick later
            // (ADR-157, ADR-194).
            if outcome.partial && !outcome.truncated {
                return Err(format!("pull {pulls} ended at the budget and was not truncated"));
            }
            if let Some(start) = start
                && !outcome.exhausted
            {
                match next_start(&requester, sender.node_id(), &stalls, &theirs) {
                    Some(next) if next <= start => {
                        return Err(format!(
                            "(b) after pull {pulls}: the next start {next:?} is not past {start:?}"
                        ));
                    }
                    _ => {}
                }
            }
            for (_, write) in case.between.iter().filter(|(n, _)| *n == pulls) {
                stamper.land(&sender, write);
            }
            // A write that landed within this pull came after its vectors, so
            // the window deferred it: it too is still to come.
            let writes_to_come = last_between.is_some_and(|last| pulls <= last)
                || last_within.is_some_and(|last| pulls <= last);
            pulls += 1;
            if outcome.exhausted && !writes_to_come {
                break;
            }
            if pulls > 2_000 {
                return Err("the drain did not end".into());
            }
        }

        // The windows above were read from the arrival index's keys and by no
        // fallback: a silent fall back to the linear walk would pass every
        // oracle here and exercise nothing of the key walk (ADR-197). A case
        // whose requester never asked had no window to read: it was level
        // with the sender throughout, which it must still be.
        if !asked_any {
            let (mine, theirs) =
                (requester.witnessed_figure().unwrap(), sender.figure_vector().unwrap());
            if let Some(behind) = mine.behind(&theirs) {
                return Err(format!("no pull asked, yet the requester is behind at {behind:?}"));
            }
        }
        let paths = sender.serve_cost().paths[kimmy_storage::ServeWalk::Serve.slot()];
        let at = |path: kimmy_storage::WalkPath| paths[path.slot()];
        if (asked_any && at(kimmy_storage::WalkPath::Keys) == 0)
            || at(kimmy_storage::WalkPath::FallbackLength) != 0
            || at(kimmy_storage::WalkPath::FallbackMissingBody) != 0
            || at(kimmy_storage::WalkPath::FallbackError) != 0
        {
            return Err(format!("the windows were not all read by the key walk: {paths:?}"));
        }

        // (c): the same sender, pulled whole by a requester placed the same.
        let mut whole = PeerStalls::new();
        let mut whole_rounds = 0;
        loop {
            let (outcome, _) = pull(&unbudgeted, &sender, &mut whole, UNBUDGETED, || {}).await;
            let outcome = outcome.map_err(|e| format!("an unbudgeted pull failed: {e}"))?;
            if kimmy_storage::test_pull::rounds(&mut whole_rounds, 8, outcome).exhausted {
                break;
            }
        }
        // Every mark at or below where the requester now stands was served
        // in a span and released (ADR-169, ADR-172): a span the walk passed
        // over as held would leave its marks for ever.
        let position = requester.witnessed_figure().unwrap();
        let unreleased = requester.held_marks_covered_by(&position).unwrap();
        if !unreleased.is_empty() {
            return Err(format!(
                "(c) marks at or below the position were never released: {unreleased:?}"
            ));
        }
        let (budgeted, whole) = (held(&requester), held(&unbudgeted));
        if budgeted != whole {
            return Err(format!(
                "(c) the budgeted requester ended with {budgeted:?}, the whole one with {whole:?}"
            ));
        }
        Ok(asked_any)
    }

    /// The writes of a case whose requester holds all of them as placed:
    /// three per origin, origin 3 writing as origin 0.
    fn level_initial() -> Vec<Write> {
        [1, 3, 1, 0, 0, 1, 2, 2, 0, 2]
            .into_iter()
            .map(|origin| Write { origin, wall: 0, counter: 0, collides: false })
            .collect()
    }

    /// A requester placed level with the sender, with no write to come, asks
    /// nothing, so no window is served and the key walk reads none: that is
    /// not a skip, and the case passes, its requester level at the end. The
    /// seed that found this failed it as "the windows were not all read by
    /// the key walk: [0, 0, 0, 0, 0]".
    #[test]
    fn a_requester_level_with_the_sender_asks_nothing_and_passes() {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let case = Case {
            origins: 3,
            initial: level_initial(),
            held: vec![4, 3, 3, 0],
            marks: Vec::new(),
            between: Vec::new(),
            within: Vec::new(),
            budgets: vec![0],
        };
        assert_eq!(runtime.block_on(run(case)), Ok(false));
    }

    /// A write meant to land within a pull that asks nothing lands after it
    /// instead, and the next pull asks for it and is served it by the key
    /// walk: the case keeps its writes rather than dropping them unseen.
    #[test]
    fn a_write_within_a_pull_that_asks_nothing_still_lands_and_is_served() {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let case = Case {
            origins: 3,
            initial: level_initial(),
            held: vec![4, 3, 3, 0],
            marks: vec![30, 4],
            between: Vec::new(),
            within: vec![
                (4, Write { origin: 1, wall: 1, counter: 2, collides: false }),
                (7, Write { origin: 3, wall: 2, counter: 2, collides: false }),
            ],
            budgets: vec![10],
        };
        assert_eq!(runtime.block_on(run(case)), Ok(true));
    }

    /// A span whose marked entries this sender no longer holds, collected
    /// as retention collects them (P2's first exception), among more held
    /// rows than a budget examines: the partial window carries nothing, and
    /// the span must still resume past where it ended, or every pull starts
    /// where the last one did (the design note's mutant 11). A span's own
    /// entries, where the sender holds them, are served and released, and
    /// its next mark is where the next scan starts, so only entries the
    /// sender lacks leave a partial window empty.
    #[test]
    fn a_partial_window_that_carries_nothing_moves_its_span_on() {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(async {
            // Origin 0 writes a little, origin 1 a lot in between.
            let initial: Vec<Write> = (0..40u64)
                .map(|i| Write {
                    origin: usize::from(i % 8 != 0),
                    wall: i / 8,
                    counter: (i % 8) as u16,
                    collides: false,
                })
                .collect();
            let case = Case {
                origins: 3,
                initial,
                // All of origin 1 held; origin 0 only through a grant.
                held: vec![0, 35, 0, 0],
                marks: vec![32],
                between: Vec::new(),
                within: Vec::new(),
                budgets: vec![1],
            };
            let (sender, _sdir) = engine();
            sender.create_collection("db", "c").unwrap();
            let unique = vec![IndexField::ascending("u")];
            sender.create_index("db", "c", unique, true, Some("by_u".into())).unwrap();
            let base =
                sender.version_vector().unwrap().iter().map(|(_, h)| h.wall_ms).max().unwrap() + 1;
            let mut stamper = Stamper {
                base,
                origins: case.origins,
                used: Default::default(),
                next_u: 0,
                last_u: 0,
            };
            for write in &case.initial {
                stamper.land(&sender, write);
            }
            let (requester, _rdir) = placed(&case, &sender);
            let theirs = sender.figure_vector().unwrap();
            let mine = requester.witnessed_figure().unwrap();
            assert!(!requester.held_marks_covered_by(&mine).unwrap().is_empty(), "premise: a span");
            // The sender collects origin 0's entries but its last, which its
            // vector still covers.
            let quiet = kimmy_core::NodeId::from_bytes([ORIGINS[0]; 16]);
            let of_quiet: Vec<Stamp> =
                oplog(&sender).iter().map(|e| e.stamp).filter(|s| s.node == quiet).collect();
            for stamp in &of_quiet[..of_quiet.len() - 1] {
                sender.collect_oplog_entry_for_test(stamp);
            }
            let mut stalls = PeerStalls::new();
            let mut empty_partials = 0;
            for pull_no in 0..200 {
                let (outcome, start) =
                    pull(&requester, &sender, &mut stalls, budget(1), || {}).await;
                let outcome = outcome.unwrap();
                if outcome.exhausted {
                    break;
                }
                empty_partials += usize::from(outcome.partial && outcome.total() == 0);
                let start = start.expect("a request was made");
                let next = next_start(&requester, sender.node_id(), &stalls, &theirs);
                assert!(
                    next.is_none_or(|next| next > start),
                    "pull {pull_no}: {next:?} after {start:?}"
                );
            }
            assert!(empty_partials > 0, "premise: a partial window carried nothing");
        });
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 48, ..ProptestConfig::default() })]

        #[test]
        fn a_partial_window_never_skips_an_entry(case in case()) {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            let result = runtime.block_on(run(case));
            prop_assert!(result.is_ok(), "{}", result.unwrap_err());
        }
    }

    /// B3, the mixed roll over the wire: a peer that answers a digest request
    /// with no digests is `Unanswered` and never compared; one that says it is
    /// already answering one is `Busy`, which is not the same thing; and a peer
    /// not yet known to answer digests is asked with the cut alone.
    #[tokio::test]
    async fn a_peer_that_answers_no_digest_is_unanswered_and_a_busy_one_is_busy() {
        use kimmy_storage::DigestAnswered::{Busy, Unanswered};
        for (busy, expected) in [(false, Unanswered), (true, Busy)] {
            let dir = tempfile::tempdir().unwrap();
            let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
            let (ours, mut peer_end) = tokio::io::duplex(MAX_FRAME);
            let peer = tokio::spawn(async move {
                let Ok(Message::AskVersions { .. }) = read_frame(&mut peer_end).await else {
                    return;
                };
                let vectors = Message::Vectors {
                    servable: VersionVector::new(),
                    witnessed: VersionVector::new(),
                    facts: None,
                    facts_gen: None,
                    echo: None,
                    replay_from: None,
                    newest_epochs: Vec::new(),
                };
                write_frame(&mut peer_end, &vectors).await.unwrap();
                let Ok(Message::AskDivergence { digest, .. }) = read_frame(&mut peer_end).await
                else {
                    return;
                };
                assert!(digest.is_some(), "the request carries the cut");
                let answer = Message::Divergence {
                    collections: Vec::new(),
                    probe_count: None,
                    incarnations: Vec::new(),
                    digests: None,
                    digest_busy: busy,
                    definitions: None,
                    register: None,
                };
                write_frame(&mut peer_end, &answer).await.unwrap();
            });
            let mut stalls = PeerStalls::new();
            if !busy {
                // A peer that answered digests before and now sends none.
                stalls.digest_capable.insert(kimmy_core::NodeId::from_bytes([9; 16]));
            }
            let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
            let outcome = sync_over_within(
                &engine,
                ours,
                addr,
                kimmy_core::NodeId::from_bytes([9; 16]),
                None,
                &mut stalls,
                Duration::from_secs(5),
            )
            .await
            .expect("the round");
            peer.await.unwrap();
            let round = outcome.digest.expect("asked");
            assert_eq!(round.answered, expected);
            assert!(round.verdicts.is_empty(), "never compared");
            assert_eq!(
                stalls.digest_capable.contains(&kimmy_core::NodeId::from_bytes([9; 16])),
                busy,
                "a peer that said it was busy answers digests; one that sent none does not"
            );
        }
    }

    /// What the first `AskDivergence` of a round carried, read by a fake peer
    /// that then answers it as a build before the digest would.
    async fn the_request_of_a_round(
        engine: &Engine,
        theirs: VersionVector,
        window: Vec<OplogEntry>,
        probe: Option<DivergenceProbe>,
        stalls: &mut PeerStalls,
    ) -> Option<kimmy_storage::DigestAsk> {
        let (ours, mut peer_end) = tokio::io::duplex(MAX_FRAME);
        let peer = tokio::spawn(async move {
            let Ok(Message::AskVersions { .. }) = read_frame(&mut peer_end).await else {
                return None;
            };
            let vectors = Message::Vectors {
                servable: theirs.clone(),
                witnessed: theirs,
                facts: None,
                facts_gen: None,
                echo: None,
                replay_from: None,
                newest_epochs: Vec::new(),
            };
            write_frame(&mut peer_end, &vectors).await.unwrap();
            if !window.is_empty() {
                let Ok(Message::AskEntries { .. }) = read_frame(&mut peer_end).await else {
                    return None;
                };
                let scanned_to = window.last().unwrap().stamp.hlc;
                let entries = Message::Entries {
                    entries: window,
                    scanned_to,
                    exhausted: true,
                    passed_through: None,
                };
                write_frame(&mut peer_end, &entries).await.unwrap();
            }
            let Ok(Message::AskDivergence { digest, .. }) = read_frame(&mut peer_end).await else {
                return None;
            };
            let answer = Message::Divergence {
                collections: Vec::new(),
                probe_count: None,
                incarnations: Vec::new(),
                digests: None,
                digest_busy: false,
                definitions: None,
                register: None,
            };
            write_frame(&mut peer_end, &answer).await.unwrap();
            digest
        });
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        sync_over_within(
            engine,
            ours,
            addr,
            kimmy_core::NodeId::from_bytes([9; 16]),
            probe,
            stalls,
            Duration::from_secs(5),
        )
        .await
        .expect("the round");
        peer.await.unwrap()
    }

    /// F3 (N10) and F4 (M7b): the request names the busy collection the rotation
    /// chose, and carries the digest, at both places a round asks: when there is
    /// nothing to pull, and when a pull reached the peer's tail. The count probe
    /// is not in play at the second (no probe is named), so the digest rides
    /// without it.
    #[tokio::test]
    async fn the_request_names_the_busy_collection_and_is_made_without_a_count_probe() {
        let named = kimmy_core::CollectionId(77);
        let origin = kimmy_core::Origin::new(
            kimmy_core::NodeId::from_bytes([3; 16]),
            kimmy_core::Epoch::ZERO,
        );
        let me = kimmy_core::NodeId::from_bytes([9; 16]);
        let probe = || Some(DivergenceProbe { id: named, mine_count: None, mine_at: None });
        for (pulled, capable) in [(false, true), (true, true), (false, false), (true, false)] {
            let dir = tempfile::tempdir().unwrap();
            let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
            let orders = engine.create_collection("shop", "orders").unwrap();
            // Writes of this node's own that the peer's vector does not cover:
            // the collection is busy at the cut, so a full plan carries their
            // keys and a request made with the cut alone carries none.
            for i in 10..12i64 {
                engine.insert(&orders, bson::doc! { "_id": i }).unwrap();
            }
            let mut theirs = VersionVector::new();
            let window = if pulled {
                theirs.insert(origin, Hlc::new(4_000, 0));
                vec![OplogEntry {
                    stamp: kimmy_core::Stamp::new(Hlc::new(4_000, 0), origin.node, origin.epoch),
                    kind: kimmy_core::OpKind::Insert,
                    collection: orders.id,
                    doc_id: Some(kimmy_core::DocId::Int64(1)),
                    body: Some(bson::serialize_to_vec(&bson::doc! { "_id": 1 }).unwrap()),
                    meta: None,
                }]
            } else {
                Vec::new()
            };
            let mut stalls = PeerStalls::new();
            if capable {
                stalls.digest_capable.insert(me);
            }
            let ask = the_request_of_a_round(
                &engine,
                theirs,
                window,
                if pulled { None } else { probe() },
                &mut stalls,
            )
            .await
            .unwrap_or_else(|| panic!("the request carried a digest (pulled: {pulled})"));
            if !pulled {
                assert_eq!(ask.busy, Some(named), "the rotation's collection is named");
            }
            assert_eq!(
                !ask.uncovered.is_empty(),
                capable,
                "a peer known to answer is asked with the plan, any other with the cut alone \
                 (pulled: {pulled}, capable: {capable})"
            );
        }
    }

    #[tokio::test]
    async fn ask_versions_and_sync_do_not_loop_snapshots_after_local_observation_gc() {
        const SECRET: &str = "obs-gc-livelock-secret";
        const BINDING: &[u8] = b"obs-gc-livelock-binding";

        let sender_dir = tempfile::tempdir().unwrap();
        let sender = Engine::open(&sender_dir.path().join("kimmy.redb")).unwrap();
        let orders = sender.create_collection("shop", "orders").unwrap();
        sender.insert(&orders, bson::doc! { "_id": 1, "v": "old" }).unwrap();
        let deadline = Hlc::new(kimmy_storage::physical_now_ms() + 60_000, 0);
        let pending = sender
            .begin_out_stage("shop", "orders", kimmy_core::MergePolicy::Document, deadline, true)
            .unwrap();
        sender.insert(pending.stage_meta(), bson::doc! { "_id": 2, "v": "new" }).unwrap();
        sender.bind_out_stage(pending).unwrap();

        // Another peer writes later so retention collects `sender`'s `CollectionReplaced` entry.
        let other_dir = tempfile::tempdir().unwrap();
        let other = Engine::open(&other_dir.path().join("kimmy.redb")).unwrap();
        let other_coll = other.create_collection("shop", "other").unwrap();
        std::thread::sleep(Duration::from_millis(5));
        other.insert(&other_coll, bson::doc! { "_id": 1 }).unwrap();
        let other_window =
            other.entries_for_peer(Hlc::ZERO, 1_000, kimmy_storage::WalkScope::Request).unwrap();
        let mut applied_other = kimmy_storage::SyncOutcome::default();
        sender
            .apply_peer_window_into(
                &other.figure_vector().unwrap(),
                Some(&sender.witnessed_figure().unwrap()),
                &other_window.entries,
                kimmy_storage::PeerWindow {
                    scanned_to: other_window.scanned_to,
                    exhausted: other_window.exhausted,
                    passed_through: None,
                    asked_partial: false,
                },
                &mut applied_other,
            )
            .unwrap();

        sender
            .collect_garbage_at(
                kimmy_storage::physical_now_ms() + 1_000_000_000,
                kimmy_storage::RetentionPolicy::new(0, u64::MAX),
            )
            .unwrap();
        let sender_fig = sender.figure_vector().unwrap();
        let sender_ver = sender.version_vector().unwrap();
        assert!(
            sender_fig.get(sender.origin()) < sender_ver.get(sender.origin()),
            "premise: OPLOG_FIGURE < OPLOG_VERSIONS"
        );
        assert_eq!(
            sender.oplog_collected().unwrap().get(sender.origin()),
            sender_ver.get(sender.origin()),
            "premise: retention collected the local observation"
        );

        let joiner_dir = tempfile::tempdir().unwrap();
        let joiner = Engine::open(&joiner_dir.path().join("kimmy.redb")).unwrap();

        // 1. `AskVersions` must advertise `figure_vector` and `witnessed_figure`, not raw `OPLOG_VERSIONS`.
        let (mut ours, theirs) = tokio::io::duplex(MAX_FRAME);
        let serving = serve_connection(
            &sender,
            theirs,
            SECRET,
            BINDING,
            None,
            None,
            "joiner",
            ServeBudgets::serving(),
            None,
        );
        let asking = async {
            open_handshake(&joiner, &mut ours, SECRET, BINDING).await.unwrap();
            write_frame(
                &mut ours,
                &Message::AskVersions { facts: None, facts_gen: None, echo: None },
            )
            .await
            .unwrap();
            let reply = read_frame(&mut ours).await.unwrap();
            drop(ours);
            reply
        };
        let ((), reply) = tokio::join!(serving, asking);
        match reply {
            Message::Vectors { servable, witnessed, .. } => {
                assert_eq!(
                    servable, sender_fig,
                    "AskVersions servable must match figure_vector (not raw OPLOG_VERSIONS)"
                );
                assert_eq!(
                    witnessed,
                    sender.witnessed_figure().unwrap(),
                    "AskVersions witnessed must match witnessed_figure"
                );
            }
            other => panic!("expected Vectors, got {other:?}"),
        }

        // 2. Round 1 from empty joiner hits BeyondHorizon once and completes a snapshot.
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let mut stalls = PeerStalls::new();
        async fn run_round(
            sender: &Engine,
            joiner: &Engine,
            addr: SocketAddr,
            stalls: &mut PeerStalls,
        ) -> SyncOutcome {
            let (mut ours, theirs) = tokio::io::duplex(MAX_FRAME);
            let serving = serve_connection(
                sender,
                theirs,
                SECRET,
                BINDING,
                None,
                None,
                "joiner",
                ServeBudgets::serving(),
                None,
            );
            let syncing = async {
                open_handshake(joiner, &mut ours, SECRET, BINDING).await.unwrap();
                sync_over_within(
                    joiner,
                    ours,
                    addr,
                    sender.node_id(),
                    None,
                    stalls,
                    Duration::from_secs(10),
                )
                .await
            };
            let ((), outcome) = tokio::join!(serving, syncing);
            outcome.expect("sync round succeeds")
        }

        let round1 = run_round(&sender, &joiner, addr, &mut stalls).await;
        assert!(round1.applied > 0, "round 1 should apply snapshot documents: {round1:?}");
        assert_eq!(
            joiner.witnessed_figure().unwrap(),
            sender_fig,
            "joiner reaches sender's figure in 1 snapshot"
        );

        // 3. Round 2 right after must pull nothing and NOT re-trigger BeyondHorizon / snapshot.
        let round2 = run_round(&sender, &joiner, addr, &mut stalls).await;
        assert_eq!(round2.applied, 0, "round 2 must not re-snapshot: {round2:?}");
        assert!(round2.exhausted, "round 2 must see nothing to pull: {round2:?}");
        assert_eq!(round2.behind_ms, 0, "round 2 must report zero beyond-horizon lag: {round2:?}");

        // 4. Reverse round from sender to joiner must also report zero beyond-horizon lag
        //    (sender must not falsely flag joiner as stale because of its collected observation).
        let mut sender_stalls = PeerStalls::new();
        let (mut ours, theirs) = tokio::io::duplex(MAX_FRAME);
        let serving = serve_connection(
            &joiner,
            theirs,
            SECRET,
            BINDING,
            None,
            None,
            "sender",
            ServeBudgets::serving(),
            None,
        );
        let syncing = async {
            open_handshake(&sender, &mut ours, SECRET, BINDING).await.unwrap();
            sync_over_within(
                &sender,
                ours,
                addr,
                joiner.node_id(),
                None,
                &mut sender_stalls,
                Duration::from_secs(10),
            )
            .await
        };
        let ((), reverse) = tokio::join!(serving, syncing);
        let reverse = reverse.expect("reverse sync round succeeds");
        assert_eq!(
            reverse.behind_ms, 0,
            "sender must not report beyond-horizon lag for its own collected observation: {reverse:?}"
        );
    }
}

#[cfg(test)]
mod peer_stream_pool_tests;
