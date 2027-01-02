//! Mounting `/mcp`, and carrying the principal across the rmcp boundary.
//!
//! rmcp hands a tool handler a [`RequestContext`], not an HTTP request, so the
//! authenticated principal has to travel between the two. The route is:
//!
//! ```text
//! Authorization: Bearer …
//!        │
//!        ▼  axum middleware, using the API's own `Auth` extractor
//!   Principal  ──▶ request extensions
//!        │
//!        ▼  rmcp injects http::request::Parts into the tool context
//!   ctx.extensions[Parts].extensions[Principal]
//! ```
//!
//! Authentication happens in the middleware, **before** rmcp sees the request,
//! so an unauthenticated caller is rejected by the transport rather than by
//! twelve separate tools that each have to remember to check.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use axum::Router;
use axum::extract::{Request, State};
use axum::middleware::Next;
use axum::response::Response;
use kimmy_api::request_memory::{self, Connection, Door};
use kimmy_api::state::Auth;
use kimmy_api::{RequestLimits, RoomToSend, SharedState};
use kimmy_auth::Principal;
use kimmy_query::budget::Lease;
use rmcp::service::RequestContext;
use rmcp::transport::streamable_http_server::{
    StreamableHttpServerConfig, StreamableHttpService, session::never::NeverSessionManager,
};
use rmcp::{ErrorData, RoleServer};

use crate::tools::KimmyMcp;

/// Build the MCP router, to be merged into the API router.
///
/// `allowed_hosts` restricts the `Host` header rmcp will accept; an empty list
/// disables that check. See [`mcp_router`]'s note on DNS rebinding below.
pub fn mcp_router(state: SharedState, allowed_hosts: Vec<String>, limits: RequestLimits) -> Router {
    // Stateless. A session would pin a conversation to one node's memory, which
    // is exactly the property M4 replication is meant to avoid needing — and it
    // would let a token authenticated once keep working after it expired. Every
    // POST is authenticated on its own.
    let mut config = StreamableHttpServerConfig::default();
    config.legacy_session_mode = false;
    config.json_response = true;
    // rmcp defaults this to loopback only, as DNS-rebinding protection for a
    // locally running server that has no authentication of its own. KimmyDB is
    // neither: it binds to a network address by default, and the middleware
    // below rejects an unauthenticated request *before* rmcp sees it — which a
    // rebinding attack cannot get past, since it cannot forge a bearer token.
    //
    // So the default here is an empty list, meaning no `Host` check. Keeping
    // rmcp's default would reject every client that reached this server by its
    // real hostname, which is the normal case. Operators who want the check can
    // still ask for it by naming their hosts.
    let config = config.with_allowed_hosts(allowed_hosts);
    // The most that rmcp reads of a body.
    let most = config.max_request_body_bytes;

    let service = StreamableHttpService::new(
        {
            let state = Arc::clone(&state);
            move || Ok(KimmyMcp::new(Arc::clone(&state), limits))
        },
        Arc::new(NeverSessionManager::default()),
        config,
    );

    Router::new()
        .route_service("/mcp", service)
        .layer(axum::middleware::from_fn_with_state(
            (Arc::clone(&state), limits, most),
            authenticate,
        ))
        .with_state(state)
}

/// Authenticate, then stash the principal where a tool can find it.
///
/// Deliberately calls the API's `Auth` extractor rather than re-reading the
/// header: token parsing, the `insecure_no_auth` escape hatch, and the shape of
/// a 401 are all decided in one place, and this is not a second one.
async fn authenticate(
    State((state, limits, most)): State<(SharedState, RequestLimits, usize)>,
    request: Request,
    next: Next,
) -> Result<Response, kimmy_api::ApiError> {
    use axum::extract::FromRequestParts;

    // The request's time starts here, as REST's does in `enforce_timeout`, and covers the
    // body and the call together. The call (`tools::within_deadline`) gets what the body
    // left of it, its wait for the writer included.
    let started = std::time::Instant::now();
    let (mut parts, body) = request.into_parts();
    let Auth(principal) = Auth::from_request_parts(&mut parts, &state).await?;
    parts.extensions.insert(principal);
    parts.extensions.insert(ArrivalStart(started));
    let hold = AnswerHold::default();
    parts.extensions.insert(hold.clone());
    let until = started + limits.request_timeout;

    // rmcp reads its own bodies, with no time bound of its own that this server can see
    // (it takes the stream and reads it in its service); a client that sends the headers
    // and then trickles the body would hold the connection, as it could on REST before
    // ADR-099. The body gets `request_timeout_secs` to arrive. This bounds the *reading*
    // only, not the call: once the body is in, the call runs under the deadline its tool
    // handler sets (`tools::within_deadline`).
    let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let body = axum::body::Body::new(TimedBody::new(body, until, Arc::clone(&fired)));
    // What parsing and answering the body takes is taken from the node's account before rmcp has
    // the end of it (ADR-319). A call runs in a task of its own and goes on where the client has
    // left, so the share is with what rmcp gives the call as well as here, and goes back when both
    // are done.
    let from = Connection::of(parts.version, &parts.extensions);
    let (body, share) =
        request_memory::weigh(state.request_memory(), Door::Other, from, body, Some(until), most);
    parts.extensions.insert(share.clone());
    let response = next.run(Request::from_parts(parts, body)).await;
    if let Some(refusal) = share.refusal() {
        return Err(refusal);
    }
    // rmcp answers a body that failed to read with a plain-text 500. A body that did not
    // arrive in time is the request deadline, and is answered as REST answers it: `503`,
    // `timeout`, `retry: wait` (ADR-099).
    if fired.load(std::sync::atomic::Ordering::SeqCst) {
        return Err(kimmy_api::ApiError::timeout(limits.request_timeout));
    }
    let (parts, body) = response.into_parts();
    let failed = |e: axum::Error| {
        kimmy_api::ApiError::new(
            http::StatusCode::INTERNAL_SERVER_ERROR,
            kimmy_api::error::ErrorCode::Internal,
            e.to_string(),
        )
    };
    // Its room goes back when this function is left, unless the answer is counted in it.
    let Kept { lease, room } = std::mem::take(&mut *hold.kept());
    let Some(mut lease) = lease else {
        let sent = kimmy_api::count_until_sent(&state, body, from.client(), room);
        return Ok(Response::from_parts(parts, sent.await.map_err(failed)?));
    };
    // The response has been written: the value and the text it was written from are gone, and what
    // waits for the client is the body.
    if let Some(left) = http_body::Body::size_hint(&body).exact() {
        let left = usize::try_from(left).unwrap_or(usize::MAX);
        lease.release(lease.bytes().saturating_sub(left));
    }
    let sent = kimmy_api::hold_until_sent(&state, body, lease, from.client());
    Ok(Response::from_parts(parts, sent.await.map_err(failed)?))
}

/// The memory a tool's answer is charged to (ADR-269), put here by the tool and kept by the
/// middleware until the response has been sent. rmcp turns the answer into text and sends it when
/// the tool has returned, so a lease the tool dropped would leave an answer that a slow client
/// does not read held by nothing.
#[derive(Clone, Default)]
pub(crate) struct AnswerHold(Arc<Mutex<Kept>>);

/// The lease of an answer, and its room among what waits to be sent until it is counted there.
#[derive(Default)]
struct Kept {
    lease: Option<Lease>,
    room: Option<RoomToSend>,
}

impl AnswerHold {
    fn kept(&self) -> MutexGuard<'_, Kept> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn of(ctx: &RequestContext<RoleServer>) -> Option<&Self> {
        ctx.extensions.get::<http::request::Parts>()?.extensions.get::<Self>()
    }

    /// Keep `lease` until the response to the request of `ctx` has been sent.
    pub(crate) fn keep(ctx: &RequestContext<RoleServer>, lease: Option<Lease>) {
        if let Some(hold) = Self::of(ctx) {
            hold.kept().lease = lease;
        }
    }

    /// Keep `room` until the response to the request of `ctx` is there and is counted itself.
    pub(crate) fn keep_room(ctx: &RequestContext<RoleServer>, room: RoomToSend) {
        if let Some(hold) = Self::of(ctx) {
            hold.kept().room = Some(room);
        }
    }
}

/// The address of the client that made the call.
pub(crate) fn client(ctx: &RequestContext<RoleServer>) -> Option<std::net::SocketAddr> {
    let parts = ctx.extensions.get::<http::request::Parts>()?;
    Connection::of(parts.version, &parts.extensions).client()
}

/// When this request's time began, carried in its extensions to the tool call (rmcp copies
/// the HTTP parts into the call's context): the call runs under what the body left.
#[derive(Clone, Copy)]
pub(crate) struct ArrivalStart(pub(crate) std::time::Instant);

/// A request body that must arrive within a time: the stream ends with an error if it
/// has not been read to its end by then. Unlike a whole-request deadline it says nothing
/// once the body is complete.
struct TimedBody {
    inner: axum::body::Body,
    timer: std::pin::Pin<Box<tokio::time::Sleep>>,
    /// Set when the timer ended the body, for `authenticate` to see.
    fired: Arc<std::sync::atomic::AtomicBool>,
}

impl TimedBody {
    fn new(
        inner: axum::body::Body,
        until: std::time::Instant,
        fired: Arc<std::sync::atomic::AtomicBool>,
    ) -> Self {
        Self {
            inner,
            timer: Box::pin(tokio::time::sleep_until(tokio::time::Instant::from_std(until))),
            fired,
        }
    }
}

#[derive(Debug)]
struct BodyTimedOut;

impl std::fmt::Display for BodyTimedOut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the request body did not arrive within server.request_timeout_secs")
    }
}

impl std::error::Error for BodyTimedOut {}

impl http_body::Body for TimedBody {
    type Data = axum::body::Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        use std::future::Future;
        use std::task::Poll;
        match std::pin::Pin::new(&mut self.inner).poll_frame(cx) {
            Poll::Ready(frame) => Poll::Ready(frame),
            Poll::Pending => {
                if self.timer.as_mut().poll(cx).is_ready() {
                    self.fired.store(true, std::sync::atomic::Ordering::SeqCst);
                    Poll::Ready(Some(Err(axum::Error::new(BodyTimedOut))))
                } else {
                    Poll::Pending
                }
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

/// Recover the principal a tool call is running as.
///
/// A failure here is a wiring bug, not a caller error: the middleware inserts
/// the principal unconditionally, so its absence means `/mcp` was mounted
/// without it. Failing closed is the only safe response — the alternative is a
/// tool that runs with no principal at all.
pub(crate) fn principal(ctx: &RequestContext<RoleServer>) -> Result<Auth, ErrorData> {
    ctx.extensions
        .get::<http::request::Parts>()
        .and_then(|parts| parts.extensions.get::<Principal>())
        .cloned()
        .map(Auth)
        .ok_or_else(|| {
            tracing::error!(
                "MCP tool call carried no principal; /mcp is mounted without its auth layer"
            );
            ErrorData::internal_error("no authenticated principal for this request", None)
        })
}
