//! Per-request resource limits: the deadline and the body ceiling (ADR-099).
//!
//! The third limit in that decision, the per-principal rate limit, is not here
//! — it needs the principal, which only the `Auth` extractor has, so it lives
//! in [`crate::state`]. What this module holds is the two limits that need
//! nothing but the request — and, beside the ceiling, the drain that lets a
//! client see the ceiling's refusal.
//!
//! # What the deadline does and does not bound
//!
//! The timeout wraps the whole service call for a route: extractors, the body
//! read, and the handler. It fires when that future is still *pending* at the
//! deadline, and the two places a request in this server is pending are the
//! request body arriving and an upstream embedding provider answering. Both
//! are bounded honestly: the future is dropped, the connection is answered
//! with `503 timeout`, and whatever was being waited for is no longer waited
//! for.
//!
//! What the future's timeout does **not** interrupt is synchronous work. A
//! storage operation — a scan, a bulk commit, an index backfill, a database
//! drop — runs to completion on the worker thread without yielding, and a
//! future that never yields is never seen to be pending; the timeout cannot
//! fire inside it. ADR-099 deferred cooperative cancellation inside the engine;
//! ADR-266 supersedes that deferral for the work listed below.
//!
//! # Cooperative cancellation (ADR-266)
//!
//! A handler that runs synchronous work reads the time it has left
//! ([`request_time_left`]) and sets it as a thread-local deadline for the
//! duration of the call ([`deadline_scope`]). The loops under it call
//! `kimmy_core::deadline` (a counter decrement per iteration, a clock read about
//! every 1 to 10 ms of work, whatever an iteration costs), and past the deadline they return
//! `kimmy_core::Error::DeadlineExceeded`, which is answered with the same
//! `503 timeout` this module's middleware gives, naming the configured
//! timeout. The worker is freed at the next check instead of at the end of the
//! work.
//!
//! Covered: an aggregation (every stage, the expression iteration operators,
//! `$lookup`, `$graphLookup`, the foreign reads and the pipeline of a
//! `$merge` / `$out`), the reads under `find` and `count`, and an update,
//! delete or find-and-modify. A request that commits more than once is cut
//! only before its first commit (ADR-192); after it, it goes to its end. Not covered, and still answered with
//! its result however late it finishes: an index build, a bulk insert, a
//! backup, a restore and a database drop; ADR-266 gives the reason for each.
//! A scope applies only to the thread that set it, so work moved to another
//! thread sets its own inside that thread's closure.

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::{Body, Bytes, HttpBody};
use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use http_body::{Frame, SizeHint};
use http_body_util::BodyExt;
use kimmy_query::budget::ExpressionMemory;
use tokio::sync::oneshot;
use tracing::debug;

use crate::error::ApiError;

/// The body ceiling axum applies when nothing sets one, which is what every
/// release before this setting existed enforced. The default is this value so
/// that adding the knob changes nothing.
pub const DEFAULT_MAX_BODY_BYTES: usize = 2 * 1024 * 1024;

/// How long a request may take before this node abandons it.
///
/// Generous on purpose: measured request latencies are milliseconds
/// (ADR-046), so a request still waiting after this long is one whose client
/// or provider has stalled, not a slow query.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// How much of a refused body is read past the point of refusal before the
/// `413` is written, in bytes.
///
/// The refusal is written while the client may still be sending. Close the
/// socket then and the bytes still arriving are answered with a reset, and a
/// reset can discard a response the client has not read yet — on macOS it
/// does — so the client reports a connection error instead of the `413` it
/// was sent. Reading the remainder first is what lets the refusal be seen.
///
/// Bounded, because an unbounded read is the attack the ceiling exists to
/// prevent: nothing is kept, but a client that never stops sending would
/// hold the connection and the reader for as long as it liked. A few MiB
/// covers the body a client sends by mistake — the batch that grew past the
/// limit — and a client further over than this is closed on, as before.
pub const MAX_BODY_DRAIN_BYTES: usize = 4 * 1024 * 1024;

/// How long the drain may take before the `413` is written regardless.
///
/// The other axis of the same bound: a client that stops sending without
/// closing would otherwise be waited on for a cap it never fills. On loopback
/// the whole cap drains in milliseconds; a client on a slow link gets as much
/// of the courtesy as fits in this.
pub const BODY_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

/// The limits the router applies to every request.
///
/// Held by value rather than behind the shared state because they are
/// parameters of the middleware stack, fixed when the router is built, and a
/// test that wants a small body ceiling or a short deadline should be able to
/// build a router that has one without touching anything else.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RequestLimits {
    /// Deadline for a request on a timed route. See the module documentation
    /// for what that bounds.
    pub request_timeout: Duration,
    /// Largest request body an extractor will read, in bytes. Over it, the
    /// request is refused with `413 payload_too_large`.
    pub max_body_bytes: usize,
}

impl Default for RequestLimits {
    fn default() -> Self {
        Self { request_timeout: DEFAULT_REQUEST_TIMEOUT, max_body_bytes: DEFAULT_MAX_BODY_BYTES }
    }
}

/// The bytes one aggregation may hold at once in a state nobody has given limits to (tests and
/// embedders): 1 GiB. A member sets the figures `kimmyd` derives from its memory instead.
pub const DEFAULT_AGGREGATE_MEMORY_LIMIT_BYTES: usize =
    kimmy_query::budget::DEFAULT_MEMORY_LIMIT_BYTES;

/// The bytes all aggregations on a node may hold together in a state nobody has given limits
/// to: 2 GiB. A member sets the figures `kimmyd` derives from its memory instead.
pub const DEFAULT_AGGREGATE_MEMORY_POOL_BYTES: usize =
    kimmy_query::budget::DEFAULT_MEMORY_POOL_BYTES;

/// What aggregations may hold in memory (ADR-269): the bytes one request may hold at
/// once (`aggregate.memory_limit_bytes`), and the pool all concurrent aggregations on
/// the node draw on together (`aggregate.memory_pool_bytes`).
///
/// Held by the shared state, because the pool is the node's: a pool each request carried
/// would bound nothing across requests. Each request makes its own budget from it with
/// [`Self::limits`].
#[derive(Clone, Debug)]
pub struct AggregateMemory {
    pool: kimmy_query::budget::MemoryPool,
    limit: usize,
    /// What the expressions of all requests hold while they are evaluated, documents and results
    /// aside (`aggregate.expression_memory_bytes`, ADR-314).
    expressions: ExpressionMemory,
}

impl AggregateMemory {
    /// A request limit of `limit` bytes and a pool of `pool` bytes.
    pub fn new(limit: usize, pool: usize) -> Self {
        let expressions = ExpressionMemory::default();
        Self { pool: kimmy_query::budget::MemoryPool::new(pool), limit, expressions }
    }

    /// With `bytes` for what expressions hold, in place of the fallback of a state nobody has
    /// given a figure.
    #[must_use]
    pub fn with_expressions(self, bytes: usize) -> Self {
        Self { expressions: ExpressionMemory::new(bytes), ..self }
    }

    /// What the expressions of the node draw on.
    pub fn expressions(&self) -> &ExpressionMemory {
        &self.expressions
    }

    /// The limits of one aggregation: a fresh budget of the request limit, reserving what it
    /// holds from the pool, and no ceiling on the number of documents (ADR-315).
    pub fn limits(&self) -> kimmy_query::aggregate::Limits {
        kimmy_query::aggregate::Limits { buffer: self.budget(), ..Default::default() }
    }

    /// A fresh budget of the request limit, reserving what it holds from the pool: the
    /// account of a request that holds memory and is not an aggregation (a `find` holding the
    /// keys of an index range).
    pub fn budget(&self) -> kimmy_query::budget::BufferBudget {
        let buffer = kimmy_query::budget::BufferBudget::pooled(self.limit, &self.pool);
        // A request that waits for the pool (it is older than another that holds bytes)
        // waits no longer than the request has left: at the deadline it is refused, `503`.
        if let Some(left) = request_time_left() {
            buffer.wait_until(std::time::Instant::now() + left);
        }
        buffer
    }

    /// [`Self::budget`] for a request that holds a lock that others wait for, and so must
    /// not wait for the pool: it takes what the pool has and is refused (`503`) at once
    /// when it does not, whoever holds the rest. A write holds the node's single writer
    /// while it gathers the keys of an index range; waiting for bytes there stalls every
    /// other write, a replica's apply and the shutdown, and can wait on an aggregation that
    /// holds those bytes while it waits for the writer.
    pub fn budget_without_wait(&self) -> kimmy_query::budget::BufferBudget {
        let buffer = kimmy_query::budget::BufferBudget::pooled(self.limit, &self.pool);
        buffer.wait_until(std::time::Instant::now());
        buffer
    }

    /// The bytes one request may hold.
    pub fn limit(&self) -> usize {
        self.limit
    }

    /// The pool every aggregation draws on.
    pub fn pool(&self) -> &kimmy_query::budget::MemoryPool {
        &self.pool
    }
}

impl Default for AggregateMemory {
    fn default() -> Self {
        Self::new(DEFAULT_AGGREGATE_MEMORY_LIMIT_BYTES, DEFAULT_AGGREGATE_MEMORY_POOL_BYTES)
    }
}

/// What the pages of documents of all `find`s may hold together, and any one of them (ADR-322): an
/// account of its own, so that neither a page nor an aggregation takes what the other needs.
///
/// A page is held for as long as its client takes to read it, and the write of a very large document
/// can need more than half of what the store leaves. The two must not meet, so such a write takes
/// from this account what it needs more than there is `beside` the pages.
#[derive(Clone, Debug)]
pub struct PageMemory {
    pool: kimmy_query::budget::MemoryPool,
    beside: usize,
    /// Those that are being sent. One that is not read gives its room to who needs it.
    unread: Arc<crate::unread::Unread>,
    /// What waits to be sent and is not counted here, since it is too small for it.
    unsent: crate::unsent::Unsent,
    /// The answers that are too small for that too.
    small: crate::unsent::Small,
}

/// How a page words a refusal.
const PAGE: kimmy_query::budget::Wording = kimmy_query::budget::Wording {
    holder: "one find",
    over_limit: "use a smaller `limit` and go on with `nextCursor`, or ask for fewer fields with \
                 `projection`; a sort that no index serves holds the documents of `skip` too",
    pool_busy: "use a smaller `limit` and go on with `nextCursor`, or ask for fewer fields with \
                `projection`",
};

/// How a write words one.
const LARGE_WRITE: kimmy_query::budget::Wording = kimmy_query::budget::Wording {
    holder: "one write",
    over_limit: LARGE_WRITE_REMEDY,
    pool_busy: LARGE_WRITE_REMEDY,
};
const LARGE_WRITE_REMEDY: &str = "keep the parts of a large document in documents of their own";

impl PageMemory {
    /// `bytes` for all pages, which one page may have while no other needs any, and `beside` them
    /// what a write may take without asking. The pages that are not counted here may have half as much
    /// waiting to be sent, and those of one connection an eighth. Answers of one piece may have a
    /// quarter beside that (ADR-326).
    pub fn new(bytes: usize, beside: usize) -> Self {
        let named = kimmy_query::budget::Named {
            memory: "memory for pages of documents and large writes",
            limit: "a share of the memory of the member",
            size: "a share of the memory of the member",
        };
        let unread = Arc::new(crate::unread::Unread::default());
        let of = Arc::clone(&unread);
        let take_back: kimmy_query::budget::TakeBack = Box::new(move |bytes| of.take_back(bytes));
        let pool = kimmy_query::budget::MemoryPool::named(bytes, named, Some(take_back));
        let unsent = crate::unsent::Unsent::new(bytes / 2, bytes / 8);
        let small = crate::unsent::Small::new(bytes / 4);
        Self { pool, beside, unread, unsent, small }
    }

    /// `body` as one that has `room`, which is of this account, until it has been sent, or until
    /// somebody else needs that and `client` has not read for a while.
    pub(crate) fn send(
        &self,
        body: HeldBody<Option<kimmy_query::budget::Lease>>,
        room: kimmy_query::budget::Lease,
        client: Option<std::net::SocketAddr>,
    ) -> axum::body::Body {
        axum::body::Body::new(self.unread.send(body.in_copies(), room, client))
    }

    /// How many pages lost their room because their clients did not read them.
    pub fn taken_back(&self) -> u64 {
        self.unread.taken_back() + self.unsent.taken_back()
    }

    /// Let a page count as not read `after` this time, and not the usual one: for a test.
    #[doc(hidden)]
    pub fn set_unread_after(&self, after: Duration) {
        self.unread.set_after(after);
        self.unsent.set_unread_after(after);
    }

    /// The answers that wait to be sent and are not counted here.
    pub(crate) fn unsent(&self) -> &crate::unsent::Unsent {
        &self.unsent
    }

    /// Those of one piece, which wait for no larger ones.
    pub(crate) fn small(&self) -> &crate::unsent::Small {
        &self.small
    }

    /// From how many bytes on a page is a large one.
    pub(crate) fn large(&self) -> usize {
        self.pool.cap() / 12
    }

    /// What all of them draw on.
    pub fn pool(&self) -> &kimmy_query::budget::MemoryPool {
        &self.pool
    }

    /// Room for a write of `bytes`, which has the writer and so does not wait
    /// ([`kimmy_storage::Engine::set_room_of_large_writes`]). It takes what it needs more than
    /// there is beside the pages, and most writes nothing.
    pub(crate) fn room_of_a_write(&self, bytes: usize) -> kimmy_core::Result<kimmy_storage::Room> {
        let budget = kimmy_query::budget::BufferBudget::pooled(self.pool.cap(), &self.pool);
        budget.wait_until(std::time::Instant::now());
        let mut room = budget.lease_worded("the write of a large document", LARGE_WRITE);
        room.charge(bytes.saturating_sub(self.beside))?;
        Ok(Box::new(room))
    }

    /// The account of one page. It waits for others no longer than the request has left.
    pub(crate) fn lease(&self) -> kimmy_query::budget::Lease {
        let budget = kimmy_query::budget::BufferBudget::pooled(self.pool.cap(), &self.pool);
        if let Some(left) = request_time_left() {
            budget.wait_until(std::time::Instant::now() + left);
        }
        budget.lease_worded("the page of documents", PAGE)
    }
}

impl Default for PageMemory {
    /// For a state nobody has given a figure (tests and embedders).
    fn default() -> Self {
        Self::new(DEFAULT_AGGREGATE_MEMORY_LIMIT_BYTES, 0)
    }
}

tokio::task_local! {
    /// When the request this task serves must be answered by: set by
    /// [`enforce_timeout`] for the handler it wraps, or by
    /// [`within_request_deadline`] for another transport's.
    static REQUEST_DEADLINE: std::time::Instant;
    /// The deadline's length, `server.request_timeout_secs`: for an answer
    /// that names it, given by a handler that saw the deadline pass itself.
    static REQUEST_TIMEOUT: Duration;
}

/// The configured deadline of the request this task serves, or `None`
/// outside a request with a deadline.
pub fn request_timeout() -> Option<Duration> {
    REQUEST_TIMEOUT.try_with(|timeout| *timeout).ok()
}

/// How long the request this task serves has left before [`enforce_timeout`] (or
/// [`within_request_deadline`]) abandons it, or `None` outside a request with a deadline.
///
/// For a handler with work that can run after its change has committed, the
/// confirmation of a schema change (ADR-140): capped by this, it answers with
/// what it knows rather than being cut off, and a committed change is never
/// reported as an abandoned request.
pub fn request_time_left() -> Option<Duration> {
    REQUEST_DEADLINE
        .try_with(|deadline| deadline.saturating_duration_since(std::time::Instant::now()))
        .ok()
}

/// Set what is left of this request's time as the thread's deadline for the
/// synchronous work that follows, until the returned guard drops (ADR-266).
///
/// A no-op outside a request with a deadline, and inside another scope the earlier
/// deadline holds. The guard belongs to the thread and is not `Send`: do not hold
/// it across an `.await`, which is why a future that does is refused by the compiler.
pub fn deadline_scope() -> kimmy_core::deadline::Deadline {
    kimmy_core::deadline::Deadline::scope(request_time_left())
}

/// What a request puts in force on its thread for the synchronous work it does: its deadline
/// ([`deadline_scope`]), and the node's memory for expressions, which what its filter, its update
/// and its stages have in hand is drawn from (ADR-314).
///
/// As the deadline's guard, it belongs to the thread and cannot be held across an `.await`.
#[must_use = "the deadline and the memory are out of force when the guard drops"]
pub struct Work {
    _deadline: kimmy_core::deadline::Deadline,
    _memory: kimmy_query::budget::ExpressionScope,
}

/// Put the request's [`Work`] in force until the returned guard drops.
pub fn work_scope(state: &crate::state::AppState) -> Work {
    Work { _deadline: deadline_scope(), _memory: state.aggregate_memory().expressions().scope() }
}

/// Run `handler` as [`enforce_timeout`] runs one: under a request deadline of
/// `deadline` and a configured timeout of `timeout`. For tests of a handler's
/// own reading of its deadline.
#[cfg(test)]
pub(crate) async fn as_a_request<F: std::future::Future>(
    deadline: std::time::Instant,
    timeout: Duration,
    handler: F,
) -> F::Output {
    REQUEST_DEADLINE.scope(deadline, REQUEST_TIMEOUT.scope(timeout, handler)).await
}

/// Abandon a request that is still pending at the deadline.
///
/// An `axum::middleware::from_fn_with_state` function rather than
/// `tower_http::timeout::TimeoutLayer`: that layer answers with an empty
/// `408`, and both halves of that are wrong here — the status for the reason
/// [`ApiError::timeout`] gives, and the empty body because every refusal this
/// API makes carries the envelope a client branches on.
pub async fn enforce_timeout(
    State(limits): State<RequestLimits>,
    mut request: Request,
    next: Next,
) -> Response {
    // For the room that a body is given before it is read (ADR-319).
    request.extensions_mut().insert(limits);
    // The same deadline bounds a handler's wait for the storage writer
    // (ADR-151). This timeout alone cannot: a handler blocked waiting for the
    // writer never yields, so the deadline here is only seen once the wait
    // ends — a write that could not get the writer hung for as long as it
    // was held, and the client saw a transport timeout rather than the
    // documented refusal.
    //
    // What the body of the request holds goes back when this ends, whichever way it does (ADR-319).
    let work = crate::request_memory::give_back_after(next.run(request));
    match within_request_deadline(limits.request_timeout, work).await {
        Ok(response) => response,
        Err(_elapsed) => ApiError::timeout(limits.request_timeout).into_response(),
    }
}

/// Run `work` as a request with a deadline of `timeout`: the four things a REST
/// request has around its handler, in one place so that another transport can have
/// exactly them.
///
/// 1. [`tokio::time::timeout`]: `work` is abandoned if it is still pending at the
///    deadline (an embedding provider's answer, a confirmation).
/// 2. The write-wait budget (ADR-151): a write that cannot take the storage writer
///    within `timeout` fails with `WriterBusy` and writes nothing.
/// 3. [`request_time_left`]: what a handler that cannot yield reads to end itself
///    (a filtered vector search's keyed join, ADR-241) or to cap a wait (a
///    schema-change confirmation).
/// 4. [`request_timeout`]: the configured number, for an answer that names it.
///
/// These are task-locals, so they hold for `work` and what it awaits in this task,
/// and **not** for anything it `tokio::spawn`s. A transport that runs its handlers in
/// a task of its own (`/mcp`: rmcp's service loop) must call this inside that task.
pub async fn within_request_deadline<F: std::future::Future>(
    timeout: Duration,
    work: F,
) -> Result<F::Output, tokio::time::error::Elapsed> {
    within_request_deadline_of(timeout, timeout, work).await
}

/// [`within_request_deadline`] for a request that has already spent part of its time
/// (reading its body): `left` is what remains, and bounds the work, the writer wait and
/// what the work reads from [`request_time_left`]; `timeout` is the configured number,
/// the one a message names.
pub async fn within_request_deadline_of<F: std::future::Future>(
    timeout: Duration,
    left: Duration,
    work: F,
) -> Result<F::Output, tokio::time::error::Elapsed> {
    let deadline = std::time::Instant::now() + left;
    let work = REQUEST_DEADLINE.scope(
        deadline,
        REQUEST_TIMEOUT.scope(timeout, kimmy_storage::with_write_wait_budget(left, work)),
    );
    tokio::time::timeout(left, work).await
}

/// Read the rest of a refused body before the `413` is written.
///
/// # Why a layer, and why this shape
///
/// The ceiling is `DefaultBodyLimit`, which does nothing by itself: it leaves
/// a limit in the request extensions, the `Json` extractor wraps the body in
/// `http_body_util::Limited` with it, and the `413` is that wrapper's error
/// surfacing as the extractor's rejection. By the time a response exists the
/// extractor has dropped the body, and a body that has been dropped cannot be
/// drained — unless what it dropped was a wrapper that hands the real body
/// back as it goes. That is [`Retained`]: it forwards every poll and, on
/// drop, sends the inner body and a count of what was read through a channel
/// this layer holds. On a `413` the layer takes the body back and reads on,
/// bounded by the declared `Content-Length`, [`MAX_BODY_DRAIN_BYTES`] and
/// [`BODY_DRAIN_TIMEOUT`]; on any other response it lets go, as before.
///
/// Not a `Content-Length` check up front, although a declared length over the
/// ceiling could be refused without reading a byte. This layer wraps the
/// whole table, `/mcp` included, and rmcp reads its bodies under a ceiling of
/// its own that ADR-099 deliberately left separate; refusing on the header
/// here would make the two one setting by the back door. The declared length
/// bounds the drain instead, so a body that ends soon is read to its end
/// rather than to the cap — and read to its end is what lets the connection
/// close with a FIN rather than a reset.
///
/// The drain is not under the request deadline: this layer sits outside it,
/// beside the ceiling, and wraps the whole table as the ceiling does. It acts
/// only on a `413`, so a route that answers with a connection rather than a
/// document — `/watch`, `/mcp` — passes through it untouched, and a document
/// route's `413` is answered under the drain's own shorter bound rather than
/// under whatever the deadline had left.
pub async fn drain_refused_body(request: Request, next: Next) -> Response {
    // Empty-body requests (including all `GET` point reads) have nothing to
    // drain even if refused, so skip allocating the `Retained` wrapper and its
    // oneshot channel on the hot path (ADR-296).
    if request.body().is_end_stream() {
        return next.run(request).await;
    }
    let declared = request
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<usize>().ok());
    let (parts, body) = request.into_parts();
    let (body, mut returned) = Retained::wrap(body);
    let response = next.run(Request::from_parts(parts, Body::new(body))).await;

    if response.status() == StatusCode::PAYLOAD_TOO_LARGE
        && let Ok((body, read)) = returned.try_recv()
        && !body.is_end_stream()
    {
        let bound = declared
            .map_or(MAX_BODY_DRAIN_BYTES, |length| length.saturating_sub(read))
            .min(MAX_BODY_DRAIN_BYTES);
        drain(body, bound).await;
    }
    response
}

/// Read and discard up to `bound` bytes of `body`, for at most
/// [`BODY_DRAIN_TIMEOUT`], stopping early at its end or on an error.
async fn drain(mut body: Body, bound: usize) {
    let mut drained = 0;
    let finished = tokio::time::timeout(BODY_DRAIN_TIMEOUT, async {
        while drained < bound {
            match body.frame().await {
                Some(Ok(frame)) => drained += frame.data_ref().map_or(0, Bytes::len),
                Some(Err(_)) | None => break,
            }
        }
    })
    .await;
    // Nothing to do about either bound being hit — the refusal goes out and
    // the connection closes, as it did before there was a drain — but a
    // client that ran into one is worth a line when someone asks why it saw a
    // reset rather than the 413.
    if finished.is_err() {
        debug!(drained, bound, "request body drain hit its deadline before the 413 was sent");
    } else if drained >= bound && !body.is_end_stream() {
        debug!(drained, bound, "request body drain hit its cap before the 413 was sent");
    }
}

/// The size of the pieces an answer is handed to hyper in.
pub const ANSWER_CHUNK_BYTES: usize = 64 * 1024;

/// A response body that holds `hold` until the body has been sent or is dropped.
///
/// An aggregation's answer is built, serialised and then written to the client, and the
/// client may be slow: the bytes of the answer are alive until the last of them is sent.
/// The memory lease of the answer (ADR-269) rides in this wrapper, so a big answer still
/// being sent counts against the node's pool, and is given back when the body ends, when
/// the response is dropped unsent, and when the client disconnects (hyper drops the body).
///
/// The answer is handed over in pieces of [`ANSWER_CHUNK_BYTES`], slices of the one
/// buffer (nothing is copied, except [`Self::in_copies`]), and the hold goes back only when
/// the last piece has been taken. A body yielded whole would be taken by hyper at the first
/// poll, and the hold would go back while the bytes still sat in hyper's write queue; hyper
/// polls the next piece only when its write buffer has room, that is when the socket has
/// taken the ones before. What is left uncounted at the end is what hyper holds then: its
/// write buffer (400 KiB by default) and the last piece.
#[derive(Debug)]
pub(crate) struct HeldBody<H> {
    /// What is left to hand over, front first.
    chunks: VecDeque<Bytes>,
    /// Its length, kept so the size hint is exact without a walk.
    left: usize,
    /// Whether a piece of a longer chunk is a copy.
    copies: bool,
    /// Whether the front is what is left of a longer chunk.
    cut: bool,
    hold: Option<H>,
}

impl<H> HeldBody<H> {
    /// `bytes` as a response body that keeps `hold` until it is done with.
    pub(crate) fn new(bytes: Bytes, hold: H) -> Self {
        Self::from_chunks(vec![bytes], hold)
    }

    /// `chunks`, in order, as a response body that keeps `hold` until it is done with. Each
    /// is handed to hyper as it is (a chunk over [`ANSWER_CHUNK_BYTES`] is cut into slices of
    /// that size): nothing is concatenated or copied.
    pub(crate) fn from_chunks(chunks: Vec<Bytes>, hold: H) -> Self {
        let left = chunks.iter().map(Bytes::len).sum();
        Self {
            chunks: chunks.into_iter().filter(|c| !c.is_empty()).collect(),
            left,
            copies: false,
            cut: false,
            hold: Some(hold),
        }
    }

    /// The same with copies for the pieces of a longer chunk. Hyper keeps the whole of that for as
    /// long as it has a slice of it, and here it is to be gone when this is dropped.
    pub(crate) fn in_copies(self) -> Self {
        Self { copies: true, ..self }
    }

    /// The bytes that are left.
    pub(crate) fn len(&self) -> usize {
        self.left
    }
}

impl<H: Unpin> HttpBody for HeldBody<H> {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        let Some(front) = this.chunks.front_mut() else {
            // Everything has been handed over: nothing is held any more.
            this.hold = None;
            return Poll::Ready(None);
        };
        let whole = front.len() <= ANSWER_CHUNK_BYTES;
        let piece = if whole {
            this.chunks.pop_front().unwrap_or_default()
        } else {
            front.split_to(ANSWER_CHUNK_BYTES)
        };
        let of_a_longer = std::mem::replace(&mut this.cut, !whole) || !whole;
        let piece = if this.copies && of_a_longer { Bytes::copy_from_slice(&piece) } else { piece };
        this.left -= piece.len();
        Poll::Ready(Some(Ok(Frame::data(piece))))
    }

    fn is_end_stream(&self) -> bool {
        self.chunks.is_empty()
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.left as u64)
    }
}

/// An answer over HTTP/2 that goes out in pieces of [`ANSWER_CHUNK_BYTES`] at most (ADR-329).
///
/// The answers of one connection take turns, a frame each. A client says how large a frame may be,
/// and some say 1 MiB, so an answer in one piece of that size went out in one turn, and a small one
/// waited for a megabyte of each answer beside it. The pieces are slices: nothing is copied.
struct InPieces {
    body: axum::body::Body,
    /// What is left of the last piece that the body gave.
    rest: Bytes,
}

/// `response` as one that lets others go between its pieces, where it is long enough for that.
pub(crate) fn in_pieces(response: axum::response::Response) -> axum::response::Response {
    let most = response.body().size_hint().upper();
    if most.is_some_and(|bytes| bytes <= ANSWER_CHUNK_BYTES as u64) {
        return response;
    }
    response.map(|body| axum::body::Body::new(InPieces { body, rest: Bytes::new() }))
}

impl HttpBody for InPieces {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        if this.rest.is_empty() {
            match std::task::ready!(Pin::new(&mut this.body).poll_frame(cx)) {
                Some(Ok(frame)) => match frame.into_data() {
                    Ok(data) if data.len() > ANSWER_CHUNK_BYTES => this.rest = data,
                    Ok(data) => return Poll::Ready(Some(Ok(Frame::data(data)))),
                    Err(other) => return Poll::Ready(Some(Ok(other))),
                },
                end => return Poll::Ready(end),
            }
        }
        let piece = this.rest.split_to(this.rest.len().min(ANSWER_CHUNK_BYTES));
        Poll::Ready(Some(Ok(Frame::data(piece))))
    }

    fn is_end_stream(&self) -> bool {
        self.rest.is_empty() && self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        let (mut hint, rest) = (self.body.size_hint(), self.rest.len() as u64);
        if let Some(most) = hint.upper() {
            hint.set_upper(most + rest);
        }
        hint.set_lower(hint.lower() + rest);
        hint
    }
}

/// Room for one more answer to `client` ([`crate::unsent`]), for a read whose answer another crate
/// makes: room of a small one, waited for where there is none, and of a large one if there is some
/// now. Without that ([`RoomToSend::for_large`]) the read is to be made as a small one, and where it
/// is more than that, made again with [`room_for_large`]. The room is to be kept until the answer has
/// been counted ([`count_until_sent`]).
pub async fn room_to_send(
    state: &crate::state::AppState,
    client: Option<std::net::SocketAddr>,
) -> RoomToSend {
    let (small, unsent) = (state.page_memory().small(), state.page_memory().unsent());
    // Who waits for small room has none of the larger answers in hand.
    let small = small.turn(client, ANSWER_CHUNK_BYTES).await;
    let large = unsent.room_now(client, crate::unsent::TURN_BYTES);
    RoomToSend { rooms: crate::unsent::Rooms { small, large }, waited_large: false }
}

/// Room for a large answer to `client`, waited for where there is none. Who calls it has let go of
/// what [`room_to_send`] gave.
pub async fn room_for_large(
    state: &crate::state::AppState,
    client: Option<std::net::SocketAddr>,
) -> RoomToSend {
    let large = state.page_memory().unsent().turn(client, crate::unsent::TURN_BYTES).await;
    RoomToSend {
        rooms: crate::unsent::Rooms { small: None, large: Some(large) },
        waited_large: true,
    }
}

/// What [`room_to_send`] or [`room_for_large`] waited for. Dropped, it goes to who waits.
#[derive(Debug)]
pub struct RoomToSend {
    rooms: crate::unsent::Rooms,
    /// True only when `rooms.large` was waited for in [`room_for_large`], not taken without
    /// waiting in [`room_to_send`].
    waited_large: bool,
}

impl RoomToSend {
    /// Whether there is room for a large answer.
    pub fn for_large(&self) -> bool {
        self.rooms.large.is_some()
    }
}

/// `body`, which is complete already and is held by no lease, as one that is counted among what
/// waits to be sent ([`crate::unsent`]), unless it is small. It does not wait: it is there. `room`
/// is what was had for it before it was made: an answer that waited for large room stays in it,
/// however short it turned out; one that took large room without waiting gives it back and uses its
/// small room.
pub async fn count_until_sent(
    state: &crate::state::AppState,
    body: axum::body::Body,
    client: Option<std::net::SocketAddr>,
    room: Option<RoomToSend>,
) -> Result<axum::body::Body, axum::Error> {
    let Some(length) = HttpBody::size_hint(&body).exact() else { return Ok(body) };
    let (pages, chunks) = (state.page_memory(), chunks_of(body).await?);
    let length = usize::try_from(length).unwrap_or(usize::MAX);
    if crate::unsent::Unsent::counts(length) {
        let large = room.and_then(|room| room.rooms.large);
        return Ok(pages.unsent().send(HeldBody::from_chunks(chunks, None), large, client));
    }
    let answer = ChunkedBody::from_chunks(chunks).into_one();
    let sent = match room {
        Some(RoomToSend {
            rooms: crate::unsent::Rooms { large: Some(large), .. },
            waited_large: true,
        }) => {
            large.resize(length);
            crate::unsent::on_its_way(answer, large)
        }
        Some(RoomToSend { rooms: crate::unsent::Rooms { small, large }, waited_large: false }) => {
            drop(large);
            pages.small().send(answer, small, client)
        }
        _ => pages.small().send(answer, None, client),
    };
    Ok(axum::body::Body::from(sent))
}

async fn chunks_of(mut body: axum::body::Body) -> Result<Vec<Bytes>, axum::Error> {
    let mut chunks = Vec::new();
    while let Some(frame) = http_body_util::BodyExt::frame(&mut body).await {
        if let Ok(data) = frame?.into_data() {
            chunks.push(data);
        }
    }
    Ok(chunks)
}

/// `body`, which is complete already, as one that keeps `hold` until it has been sent or is
/// dropped ([`HeldBody`]): for a response that another crate has made out of what `hold` is
/// charged for, as the MCP service does. A page of documents is one here too, and is ended as one if
/// `client` does not read it ([`PageMemory`]).
pub async fn hold_until_sent(
    state: &crate::state::AppState,
    body: axum::body::Body,
    hold: kimmy_query::budget::Lease,
    client: Option<std::net::SocketAddr>,
) -> Result<axum::body::Body, axum::Error> {
    let chunks = chunks_of(body).await?;
    let pages = state.page_memory();
    Ok(if hold.draws_on(pages.pool()) {
        pages.send(HeldBody::from_chunks(chunks, None), hold, client)
    } else {
        axum::body::Body::new(HeldBody::from_chunks(chunks, hold))
    })
}

/// An answer's body held as chunks of [`ANSWER_CHUNK_BYTES`], each allocated once at its full
/// size, and not as one vector that doubles as it fills: while the answer is written, the
/// memory beyond what has been written (and charged) is at most one chunk, where a vector
/// holds up to as much again, and twice over for the moment it grows. The chunks are handed
/// to hyper as they are ([`HeldBody::from_chunks`]).
#[derive(Debug, Default)]
pub struct ChunkedBody {
    chunks: Vec<Bytes>,
    len: usize,
}

impl ChunkedBody {
    /// The bytes in all.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether it holds nothing.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The chunks, in order: all of [`ANSWER_CHUNK_BYTES`] but the last, which is what is left, and
    /// one before each body that was put in whole ([`ChunkWriter::append`]).
    pub fn chunks(&self) -> &[Bytes] {
        &self.chunks
    }

    /// The whole body in one vector (a copy: for a caller that wants a value, and for tests).
    pub fn to_vec(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.len);
        self.chunks.iter().for_each(|c| out.extend_from_slice(c));
        out
    }

    /// A body of one chunk, `bytes` as they are.
    pub fn from_vec(bytes: Vec<u8>) -> Self {
        let len = bytes.len();
        Self { chunks: vec![Bytes::from(bytes)], len }
    }

    pub(crate) fn from_chunks(chunks: Vec<Bytes>) -> Self {
        let len = chunks.iter().map(Bytes::len).sum();
        Self { chunks, len }
    }

    /// All of it in one piece: for a small one, which is in one as a rule.
    pub(crate) fn into_one(mut self) -> Bytes {
        match self.chunks.len() {
            0 | 1 => self.chunks.pop().unwrap_or_default(),
            _ => self.to_vec().into(),
        }
    }

    pub(crate) fn into_chunks(self) -> Vec<Bytes> {
        self.chunks
    }
}

/// What the first chunk of a body is allocated at. It doubles up to [`ANSWER_CHUNK_BYTES`], so that
/// one document does not cost a whole chunk.
const FIRST_CHUNK_BYTES: usize = 1024;

/// Writes into a [`ChunkedBody`]: a [`std::io::Write`] that fills a chunk allocated at its full
/// size, then starts the next. Only the first grows.
#[derive(Debug, Default)]
pub struct ChunkWriter {
    done: ChunkedBody,
    current: Vec<u8>,
}

impl ChunkWriter {
    pub fn new() -> Self {
        Self::default()
    }

    /// With a first chunk of `bytes`, for who knows about how much there will be.
    pub fn with_room(bytes: usize) -> Self {
        let current = Vec::with_capacity(bytes.min(ANSWER_CHUNK_BYTES));
        Self { current, ..Self::default() }
    }

    /// The bytes written so far.
    pub fn len(&self) -> usize {
        self.done.len + self.current.len()
    }

    /// Whether nothing has been written.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// End the body: the last chunk is cut to what it holds.
    pub fn finish(mut self) -> ChunkedBody {
        self.end_chunk();
        self.done
    }

    fn end_chunk(&mut self) {
        if !self.current.is_empty() {
            self.current.shrink_to_fit();
            self.done.len += self.current.len();
            self.done.chunks.push(Bytes::from(std::mem::take(&mut self.current)));
        }
    }

    /// Put `body` behind what has been written: copied where it is less than a chunk, and else
    /// as its chunks are, so that a large one is not there twice.
    pub fn append(&mut self, body: ChunkedBody) {
        if body.len < ANSWER_CHUNK_BYTES {
            body.chunks.iter().for_each(|chunk| self.put(chunk));
            return;
        }
        self.end_chunk();
        self.done.len += body.len;
        self.done.chunks.extend(body.chunks);
    }

    /// Room for `more` bytes in the chunk that is written, as far as a chunk goes.
    fn grow(&mut self, more: usize) {
        let (len, full) = (self.current.len(), ANSWER_CHUNK_BYTES);
        let first = self.done.chunks.is_empty();
        let twice = if first { (2 * self.current.capacity()).max(FIRST_CHUNK_BYTES) } else { full };
        self.current.reserve_exact(twice.max(len + more).min(full) - len);
    }

    #[inline]
    fn put(&mut self, buf: &[u8]) {
        if !self.put_in_chunk(buf) {
            self.put_over(buf);
        }
    }

    /// Write `buf` if it leaves the chunk as it is, which has room for it. Whether that is so.
    #[inline]
    pub(crate) fn put_in_chunk(&mut self, buf: &[u8]) -> bool {
        // Most of what is written is a name, a comma or a number.
        let room = self.current.capacity().min(ANSWER_CHUNK_BYTES) - self.current.len();
        let fits = buf.len() < room;
        if fits {
            self.current.extend_from_slice(buf);
        }
        fits
    }

    /// Write `buf` where the chunk is full or has to grow.
    pub(crate) fn put_over(&mut self, mut buf: &[u8]) {
        while !buf.is_empty() {
            let take = (ANSWER_CHUNK_BYTES - self.current.len()).min(buf.len());
            // A chunk with no room left is pushed below before the next pass: if it is not, this
            // fails rather than loops for ever.
            assert!(take > 0, "the chunk writer made no progress");
            if self.current.capacity() - self.current.len() < take {
                self.grow(take);
            }
            let (now, later) = buf.split_at(take);
            self.current.extend_from_slice(now);
            buf = later;
            if self.current.len() == ANSWER_CHUNK_BYTES {
                self.end_chunk();
            }
        }
    }
}

impl std::io::Write for ChunkWriter {
    #[inline]
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.put(buf);
        Ok(buf.len())
    }

    #[inline]
    fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
        self.put(buf);
        Ok(())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A request body that comes back to the layer that wrapped it when whoever
/// was reading it lets go.
///
/// Forwards every poll to the body it wraps, counts the data it passed on,
/// and on drop sends both through the channel it was created with. Sending
/// fails only when the receiver is already gone, which is the layer having
/// answered without wanting the body back, and that is fine: the body drops
/// here instead, exactly as it would have with no wrapper at all.
struct Retained {
    inner: Option<Body>,
    read: usize,
    give_back: Option<oneshot::Sender<(Body, usize)>>,
}

impl Retained {
    fn wrap(body: Body) -> (Self, oneshot::Receiver<(Body, usize)>) {
        let (give_back, returned) = oneshot::channel();
        (Self { inner: Some(body), read: 0, give_back: Some(give_back) }, returned)
    }
}

impl HttpBody for Retained {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        let Some(inner) = this.inner.as_mut() else {
            return Poll::Ready(None);
        };
        let polled = Pin::new(inner).poll_frame(cx);
        if let Poll::Ready(Some(Ok(frame))) = &polled
            && let Some(data) = frame.data_ref()
        {
            this.read += data.len();
        }
        polled
    }

    fn is_end_stream(&self) -> bool {
        self.inner.as_ref().is_none_or(HttpBody::is_end_stream)
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.as_ref().map(HttpBody::size_hint).unwrap_or_default()
    }
}

impl Drop for Retained {
    fn drop(&mut self) {
        if let (Some(body), Some(give_back)) = (self.inner.take(), self.give_back.take()) {
            let _ = give_back.send((body, self.read));
        }
    }
}

#[cfg(test)]
mod deadline_tests {
    use super::*;

    /// The four things a request has around its handler are there inside the work, and
    /// gone outside it.
    #[tokio::test(start_paused = true)]
    async fn the_work_sees_the_deadline_the_number_and_the_write_budget() {
        assert!(request_time_left().is_none() && request_timeout().is_none());
        let seen = within_request_deadline(Duration::from_secs(30), async {
            (request_time_left(), request_timeout())
        })
        .await
        .expect("it finishes");
        let (left, number) = seen;
        assert_eq!(number, Some(Duration::from_secs(30)));
        let left = left.expect("a deadline is set");
        assert!(left <= Duration::from_secs(30) && left > Duration::from_secs(29), "{left:?}");
        assert!(request_time_left().is_none(), "and not outside it");
    }

    /// Work still pending at the deadline is abandoned.
    #[tokio::test(start_paused = true)]
    async fn work_pending_at_the_deadline_is_abandoned() {
        let out =
            within_request_deadline(Duration::from_secs(5), std::future::pending::<()>()).await;
        assert!(out.is_err());
    }

    /// A write inside the work waits for the writer no longer than the deadline.
    #[tokio::test]
    async fn a_write_inside_the_work_gets_the_write_wait_budget() {
        let dir = tempfile::tempdir().unwrap();
        let engine = kimmy_storage::Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let hold = engine.hold_writer(kimmy_storage::WriterHolder::Bulk);
        let began = std::time::Instant::now();
        let out = within_request_deadline(Duration::from_millis(300), async {
            engine.create_collection("shop", "orders")
        })
        .await
        .expect("the write ends on its own budget, before the timeout cuts it");
        assert!(matches!(out, Err(kimmy_storage::StorageError::WriterBusy { .. })), "{out:?}");
        assert!(began.elapsed() < Duration::from_secs(5));
        drop(hold);
        assert!(engine.create_collection("shop", "orders").is_ok(), "nothing was written");
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use axum::Router;
    use axum::body::Body;
    use axum::routing::{get, post};
    use futures::StreamExt;
    use tower::ServiceExt;

    fn router(limits: RequestLimits) -> Router {
        Router::new()
            .route("/quick", get(|| async { "done" }))
            .route(
                "/slow",
                get(|| async {
                    tokio::time::sleep(Duration::from_secs(3600)).await;
                    "done"
                }),
            )
            .layer(axum::middleware::from_fn_with_state(limits, enforce_timeout))
    }

    /// The route table as [`crate::routes::router_with_limits`] lays it out:
    /// a route that reads its body under the ceiling, with the drain outside.
    fn draining_router(max_body_bytes: usize) -> Router {
        Router::new()
            .route("/docs", post(|body: Bytes| async move { body.len().to_string() }))
            .layer(axum::extract::DefaultBodyLimit::max(max_body_bytes))
            .layer(axum::middleware::from_fn(drain_refused_body))
    }

    /// A body of `chunks` pieces of `chunk` bytes, counting how many the
    /// server pulled: the count is the only evidence of a drain, since the
    /// response looks the same with or without one.
    fn counted_body(chunks: usize, chunk: usize) -> (Body, Arc<AtomicUsize>) {
        let pulled = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&pulled);
        let stream = futures::stream::iter((0..chunks).map(move |_| {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok::<_, std::convert::Infallible>(Bytes::from(vec![b'x'; chunk]))
        }));
        (Body::from_stream(stream), pulled)
    }

    fn upload(body: Body, content_length: Option<usize>) -> Request {
        let mut request = Request::builder().method("POST").uri("/docs");
        if let Some(length) = content_length {
            request = request.header(header::CONTENT_LENGTH, length);
        }
        request.body(body).unwrap()
    }

    #[tokio::test]
    async fn the_rest_of_a_refused_body_is_read_before_the_413_is_answered() {
        // Sixteen chunks against a ceiling of one and a half: the extractor
        // gives up on the second, and without a drain the other fourteen
        // are never asked for.
        let (body, pulled) = counted_body(16, 1024);
        let response = draining_router(1536).oneshot(upload(body, Some(16 * 1024))).await.unwrap();

        assert_eq!(response.status(), 413);
        assert_eq!(pulled.load(Ordering::SeqCst), 16, "the whole body should have been read");
    }

    #[tokio::test]
    async fn a_body_under_the_ceiling_is_not_touched_by_the_drain() {
        let (body, pulled) = counted_body(4, 1024);
        let response = draining_router(1 << 20).oneshot(upload(body, Some(4096))).await.unwrap();

        assert_eq!(response.status(), 200);
        assert_eq!(pulled.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn an_empty_body_get_bypasses_retained_wrapper() {
        let app = Router::new()
            .route("/ping", get(|| async { "pong" }))
            .layer(axum::extract::DefaultBodyLimit::max(64))
            .layer(axum::middleware::from_fn(drain_refused_body));
        let req = Request::builder().method("GET").uri("/ping").body(Body::empty()).unwrap();
        assert!(req.body().is_end_stream());
        let response = app.oneshot(req).await.unwrap();
        assert_eq!(response.status(), 200);
        let bytes = axum::body::to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(&bytes[..], b"pong");
    }

    #[tokio::test]
    async fn the_drain_stops_at_the_cap_rather_than_reading_a_body_forever() {
        // Far more than the cap, declared and undeclared alike: the cap must
        // hold on its own, since a chunked body declares nothing.
        for declared in [None, Some(usize::MAX / 2)] {
            let chunk = 64 * 1024;
            let (body, pulled) = counted_body(1 << 20, chunk);
            let response = draining_router(1024).oneshot(upload(body, declared)).await.unwrap();

            assert_eq!(response.status(), 413);
            let read = pulled.load(Ordering::SeqCst) * chunk;
            assert!(read >= MAX_BODY_DRAIN_BYTES, "drained {read} bytes, under the cap");
            // One chunk for the extractor, one of slack for the last frame
            // the drain pulled before it saw it was over the cap.
            assert!(read <= MAX_BODY_DRAIN_BYTES + 2 * chunk, "drained {read} bytes, over the cap");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_sender_that_stalls_is_answered_at_the_drain_deadline() {
        // One chunk over the ceiling, then nothing, forever. Paused time
        // makes the deadline fire without waiting for it.
        let stalled =
            futures::stream::iter([Ok::<_, std::convert::Infallible>(Bytes::from(vec![
                b'x';
                2048
            ]))])
            .chain(futures::stream::pending());
        let response = draining_router(1024)
            .oneshot(upload(Body::from_stream(stalled), Some(1 << 20)))
            .await
            .unwrap();

        assert_eq!(response.status(), 413);
    }

    async fn body_json(response: Response) -> serde_json::Value {
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 16).await.unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[tokio::test]
    async fn a_request_pending_at_the_deadline_is_answered_with_the_envelope() {
        let limits = RequestLimits {
            request_timeout: Duration::from_millis(50),
            ..RequestLimits::default()
        };
        let response = router(limits)
            .oneshot(Request::builder().uri("/slow").body(Body::empty()).unwrap())
            .await
            .unwrap();

        assert_eq!(response.status(), 503);
        let body = body_json(response).await;
        assert_eq!(body["error"], "timeout");
        assert_eq!(body["retry"], "wait");
        assert!(
            body["message"].as_str().unwrap().contains("request_timeout_secs"),
            "the message should name the setting an operator would change: {body}"
        );
    }

    #[tokio::test]
    async fn a_request_that_finishes_in_time_is_untouched() {
        let limits = RequestLimits {
            request_timeout: Duration::from_millis(50),
            ..RequestLimits::default()
        };
        let response = router(limits)
            .oneshot(Request::builder().uri("/quick").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
    }

    /// A request that waits for the pool (it is older than another that holds bytes) waits no
    /// longer than the request has left, and is then refused `503` (ADR-269).
    #[tokio::test]
    async fn a_request_waiting_for_the_pool_gives_up_at_its_deadline() {
        let memory = AggregateMemory::new(100, 100);
        let pool = memory.pool().clone();
        let started = std::time::Instant::now();
        let deadline = started + Duration::from_millis(200);
        let err = as_a_request(deadline, Duration::from_millis(200), async {
            let older = memory.limits();
            let mut lease = older.buffer.lease("the source read");
            lease.charge(10).unwrap();
            // A younger request takes most of what is left, and keeps it.
            let younger = memory.limits();
            let mut held = younger.buffer.lease("the source read");
            held.charge(85).unwrap();
            let err = lease.charge(50).unwrap_err();
            (err, held)
        })
        .await;
        let (err, held) = err;
        assert!(matches!(err, kimmy_core::Error::MemoryBusy { .. }), "{err:?}");
        let waited = started.elapsed();
        assert!(
            waited >= Duration::from_millis(150) && waited < Duration::from_secs(3),
            "{waited:?}"
        );
        drop(held);
        assert_eq!((pool.used(), pool.holders()), (0, 0));
    }

    /// The answer's bytes stay in the pool until the body has been sent (ADR-269).
    #[tokio::test]
    async fn a_response_body_keeps_its_hold_until_it_is_sent_or_dropped() {
        let pool = kimmy_query::budget::MemoryPool::new(1_000);
        let held = |bytes: usize| {
            let budget = kimmy_query::budget::BufferBudget::pooled(1_000, &pool);
            let mut lease = budget.lease("the answer");
            lease.charge(bytes).unwrap();
            lease
        };

        // Unread: still charged. Read to the end: given back.
        let body = Body::new(HeldBody::new(Bytes::from_static(b"{\"documents\":[]}"), held(600)));
        assert_eq!(pool.used(), 600);
        assert_eq!(body.size_hint().exact(), Some(16));
        let sent = body.collect().await.unwrap().to_bytes();
        assert_eq!(&sent[..], b"{\"documents\":[]}");
        assert_eq!(pool.used(), 0, "a body that was sent gives its bytes back");

        // Read to its end but still alive (a connection kept open): nothing is held any more.
        let mut body = Body::new(HeldBody::new(Bytes::from_static(b"abc"), held(500)));
        assert_eq!(pool.used(), 500);
        let mut polls = 0;
        while body.frame().await.is_some() {
            polls += 1;
            assert!(polls < 1_000, "a body of one piece does not end");
        }
        assert_eq!(pool.used(), 0, "a body whose last frame went out holds nothing");
        drop(body);

        // Partly read, then abandoned (the client went away): given back on drop.
        let mut body = Body::new(HeldBody::new(Bytes::from_static(b"abc"), held(700)));
        assert_eq!(pool.used(), 700);
        let first = body.frame().await;
        assert!(first.is_some());
        drop(body);
        assert_eq!(pool.used(), 0, "a body dropped before the end gives its bytes back");

        // Never polled at all: a second request is refused meanwhile, and answered after.
        let unsent = Body::new(HeldBody::new(Bytes::from_static(b"abc"), held(600)));
        let other = kimmy_query::budget::BufferBudget::pooled(1_000, &pool);
        assert!(other.lease("another answer").charge(600).is_err());
        drop(unsent);
        other.lease("another answer").charge(600).unwrap();
    }

    /// The answer goes to hyper in pieces of one buffer, and its hold goes back with the
    /// last of them (ADR-269).
    #[tokio::test]
    async fn an_answer_is_handed_over_in_slices_of_one_buffer_and_held_to_the_last() {
        let pool = kimmy_query::budget::MemoryPool::new(1_000);
        let budget = kimmy_query::budget::BufferBudget::pooled(1_000, &pool);
        let mut lease = budget.lease("the answer");
        lease.charge(900).unwrap();

        let whole = Bytes::from(vec![7u8; 3 * ANSWER_CHUNK_BYTES + 10]);
        let start = whole.as_ptr() as usize;
        let mut body = Body::new(HeldBody::new(whole.clone(), lease));
        assert_eq!(body.size_hint().exact(), Some(3 * ANSWER_CHUNK_BYTES as u64 + 10));
        let mut sizes = Vec::new();
        let mut offset = 0usize;
        while let Some(frame) = body.frame().await {
            let data = frame.unwrap().into_data().unwrap();
            // A slice of the answer's own buffer, not a copy of it.
            assert_eq!(data.as_ptr() as usize, start + offset);
            offset += data.len();
            sizes.push(data.len());
            assert!(sizes.len() < 1_000, "a body of four pieces does not end");
            if offset < whole.len() {
                assert_eq!(pool.used(), 900, "held while pieces are still to be taken");
                assert!(!body.is_end_stream());
            }
        }
        assert_eq!(sizes, [ANSWER_CHUNK_BYTES, ANSWER_CHUNK_BYTES, ANSWER_CHUNK_BYTES, 10]);
        assert_eq!(pool.used(), 0);

        // The last piece is taken and the body is dropped (hyper does, at the end of a body
        // it knows to be done): given back, with the pieces still alive in the write queue
        // they were taken into.
        let lease = {
            let mut lease = budget.lease("the answer");
            lease.charge(900).unwrap();
            lease
        };
        let mut body = Body::new(HeldBody::new(whole.clone(), lease));
        let mut taken = Vec::new();
        while !body.is_end_stream() {
            taken.push(body.frame().await.unwrap().unwrap().into_data().unwrap());
            assert!(taken.len() < 1_000, "a body of four pieces does not end");
        }
        assert_eq!(taken.len(), 4);
        drop(body);
        assert_eq!(pool.used(), 0);
        assert_eq!(taken.iter().map(Bytes::len).sum::<usize>(), whole.len());
    }

    /// A body kept as chunks is handed over as they are, in order, with the hold kept to the
    /// last and an exact size hint (ADR-269).
    #[tokio::test]
    async fn a_body_of_chunks_is_handed_over_as_they_are() {
        let pool = kimmy_query::budget::MemoryPool::new(1_000);
        let budget = kimmy_query::budget::BufferBudget::pooled(1_000, &pool);
        let mut lease = budget.lease("the answer");
        lease.charge(700).unwrap();

        let chunks: Vec<Bytes> = vec![
            Bytes::from(vec![1u8; ANSWER_CHUNK_BYTES]),
            Bytes::new(),
            Bytes::from(vec![2u8; ANSWER_CHUNK_BYTES]),
            Bytes::from(vec![3u8; 10]),
        ];
        let pointers: Vec<usize> = chunks.iter().map(|c| c.as_ptr() as usize).collect();
        let mut body = Body::new(HeldBody::from_chunks(chunks, lease));
        assert_eq!(body.size_hint().exact(), Some(2 * ANSWER_CHUNK_BYTES as u64 + 10));
        let mut got = Vec::new();
        while let Some(frame) = body.frame().await {
            let data = frame.unwrap().into_data().unwrap();
            got.push((data.len(), data.as_ptr() as usize, data[0]));
            assert!(got.len() < 1_000, "a body of three chunks does not end");
            if got.len() < 3 {
                assert_eq!(pool.used(), 700, "held until the last chunk is taken");
            }
        }
        // The same memory, not a copy; the empty one is skipped.
        assert_eq!(
            got,
            [
                (ANSWER_CHUNK_BYTES, pointers[0], 1),
                (ANSWER_CHUNK_BYTES, pointers[2], 2),
                (10, pointers[3], 3)
            ]
        );
        assert_eq!(pool.used(), 0);
    }

    #[test]
    fn the_chunk_writer_fills_each_chunk_to_its_size_and_cuts_the_last() {
        use std::io::Write as _;
        let mut writer = ChunkWriter::new();
        assert!(writer.is_empty());
        // Writes that end exactly at, inside and across a boundary.
        let data: Vec<u8> = (0..(3 * ANSWER_CHUNK_BYTES + 77)).map(|i| (i % 251) as u8).collect();
        let mut at = 0;
        for size in [1, ANSWER_CHUNK_BYTES - 1, 5, ANSWER_CHUNK_BYTES, ANSWER_CHUNK_BYTES - 5] {
            writer.write_all(&data[at..at + size]).unwrap();
            at += size;
            assert_eq!(writer.len(), at);
        }
        writer.write_all(&data[at..]).unwrap();
        let body = writer.finish();
        assert_eq!(body.len(), data.len());
        assert_eq!(body.to_vec(), data);
        let sizes: Vec<usize> = body.chunks().iter().map(Bytes::len).collect();
        assert_eq!(sizes, [ANSWER_CHUNK_BYTES, ANSWER_CHUNK_BYTES, ANSWER_CHUNK_BYTES, 77]);
        // A body that ends on a boundary has no empty chunk after it, and an empty one none.
        let mut exact = ChunkWriter::new();
        exact.write_all(&vec![9u8; 2 * ANSWER_CHUNK_BYTES]).unwrap();
        assert_eq!(exact.finish().chunks().len(), 2);
        assert!(ChunkWriter::new().finish().chunks().is_empty());
    }

    #[test]
    fn the_chunk_writer_copies_a_small_body_and_takes_a_large_one_as_it_is() {
        use std::io::Write as _;
        let body = |bytes: usize, with: u8| {
            let mut writer = ChunkWriter::new();
            writer.write_all(&vec![with; bytes]).unwrap();
            writer.finish()
        };
        let mut writer = ChunkWriter::new();
        writer.write_all(b"[").unwrap();
        writer.append(body(300, 1));
        let large = body(ANSWER_CHUNK_BYTES + 5, 2);
        let pointers: Vec<_> = large.chunks().iter().map(|chunk| chunk.as_ptr()).collect();
        writer.append(large);
        writer.append(body(0, 3));
        writer.append(body(ANSWER_CHUNK_BYTES - 1, 4));
        writer.write_all(b"]]").unwrap();
        assert_eq!(writer.len(), 2 * ANSWER_CHUNK_BYTES + 307);
        let whole = writer.finish();
        let sizes: Vec<usize> = whole.chunks().iter().map(Bytes::len).collect();
        assert_eq!(sizes, [301, ANSWER_CHUNK_BYTES, 5, ANSWER_CHUNK_BYTES, 1]);
        assert_eq!(whole.chunks()[1].as_ptr(), pointers[0], "not copied");
        let expected = [
            &b"["[..],
            &[1; 300],
            &[2; ANSWER_CHUNK_BYTES + 5],
            &[4; ANSWER_CHUNK_BYTES - 1],
            b"]]",
        ];
        assert_eq!(whole.to_vec(), expected.concat());
    }

    #[test]
    fn the_defaults_are_what_the_server_enforced_before_the_settings_existed() {
        // Adding a knob must not move anything: axum's own body ceiling is
        // 2 MiB, and the existing 413 test sends a body just over it.
        let limits = RequestLimits::default();
        assert_eq!(limits.max_body_bytes, 2_097_152);
        assert_eq!(limits.request_timeout, Duration::from_secs(30));
    }
}
