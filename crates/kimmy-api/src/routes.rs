//! HTTP routes.

use std::net::SocketAddr;

use axum::extract::{ConnectInfo, Path, State};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, patch, post, put};
use axum::{Json, Router};
use opentelemetry_semantic_conventions::attribute as semconv;
use serde::Deserialize;
use serde_json::{Value, json};
use tracing::{Instrument, error, warn};
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::error::ApiError;
use crate::exec;
use crate::json::{JsonBody, QueryParams};
use crate::limits::RequestLimits;
use crate::ratelimit::{self, Decision};
use crate::state::{Auth, SharedState};
use crate::watch;

pub fn router(state: SharedState) -> Router {
    router_with(state, None)
}

/// [`router_with_limits`] with the defaults, which are what the server
/// enforced before the limits were settings.
pub fn router_with(state: SharedState, extra: Option<Router>) -> Router {
    router_with_limits(state, extra, RequestLimits::default())
}

/// Build the router, optionally merging routes served on the same listener.
///
/// `extra` exists so that anything mounted beside the REST API — `/mcp` is the
/// only caller — is merged **before** [`count_request`] wraps the table, and so
/// ends up inside it. A router merged after the layer keeps its own (empty)
/// middleware stack: `merge` combines route tables, and a layer already applied
/// stays with the routes it was applied to.
///
/// That is not a subtlety worth rediscovering. `/mcp` was merged afterwards, so
/// it answered 401 with no `WWW-Authenticate` — the one case RFC 9728 exists to
/// serve, since an MCP client has no other way to discover its authorization
/// server — and every MCP request was invisible to `/metrics` and to tracing.
///
/// `extra` is merged here after [`routes`] has applied the deadline layer, so that layer
/// does not wrap it, **and that is deliberate**: rmcp runs a tool call in a task of its
/// own, so the deadline's task-locals (`limits::within_request_deadline`) set around the
/// HTTP handler would not reach it, and a timeout there would answer a bare HTTP `503`
/// where an MCP client reads a tool result. `/mcp` takes the deadline another way
/// (ADR-099, amended): `kimmy_mcp::mcp_router` is given the same [`RequestLimits`], runs
/// every tool call inside `within_request_deadline` in the handler's own task, and bounds
/// the time the request body takes to arrive. It is inside the body ceiling, though rmcp
/// reads its own bodies under its own limit, so the ceiling reaches it only in name.
pub fn router_with_limits(
    state: SharedState,
    extra: Option<Router>,
    limits: RequestLimits,
) -> Router {
    let mut app = routes(state.clone(), limits);
    if let Some(extra) = extra {
        app = app.merge(extra);
    }
    app
        // The body ceiling is one layer over the whole table rather than an
        // argument to each `JsonBody`, for the reason the counter below is: a
        // limit set beside a handler is a limit the next route forgets. The
        // default is exactly what axum applied when nothing set one, so an
        // operator who never touches the setting sees no change (ADR-099).
        .layer(axum::extract::DefaultBodyLimit::max(limits.max_body_bytes))
        // A member that is catching up refuses every route but the four an
        // operator or a client's routing needs (ADR-202), over the whole table
        // including `/mcp`, which is merged above. Inside the drain below, so a
        // refusal written while the client is still sending is answered as the
        // ceiling's is, and inside the count, so it is counted and traced.
        .layer(axum::middleware::from_fn_with_state(state.clone(), catching_up_gate))
        // Outside the ceiling, so it sees the ceiling's refusal: a 413 is
        // written while the client may still be sending, and closing on the
        // unread rest answers it with a reset that can take the 413 with it.
        // The drain reads a bounded remainder first. Beside the ceiling
        // rather than beside the deadline for the reason the ceiling is
        // here: it belongs to every route the ceiling reaches.
        .layer(axum::middleware::from_fn(crate::limits::drain_refused_body))
        // Counting happens in one layer rather than in each handler: a counter
        // beside a handler is a counter the next route forgets. It wraps
        // everything including `/metrics` itself, so a scrape is visible as
        // traffic rather than being invisible to the thing it scrapes. It is
        // outermost, so a refusal the deadline or the ceiling makes is counted
        // and traced like any other response.
        .layer(axum::middleware::from_fn_with_state(state, count_request))
}

/// Why a client is refused while the mistaken-restore guard holds a member (ADR-274).
const GUARD_HOLDS_CLIENTS: &str = "this member's mistaken-restore guard has not passed, so it \
    serves nothing yet: it does not join its cluster until the answers to its guard let it in, \
    or it was restored with --replace; another member answers";

/// The routes a member that is catching up still answers: the probes, the scrape
/// and the topology (which marks the member, so a client that routes by it can
/// avoid it). Everything else, `/v1/version`, `/mcp` and a WebSocket upgrade
/// included, is refused: the deploy tooling polls `/v1/version` to decide a
/// rolled member is up, and a gated member must not read as up.
fn catching_up_exempt(path: &str) -> bool {
    matches!(path, "/healthz" | "/readyz" | "/metrics" | "/v1/topology")
}

/// The routes a halted host still answers (ADR-274): the probes and the scrape. The topology is not
/// among them: its registry rows are stale, and the host is down in SWIM within seconds.
fn halted_exempt(path: &str) -> bool {
    matches!(path, "/healthz" | "/readyz" | "/metrics")
}

/// While the catching-up marker is set and the wait has not run out, answer
/// `503 catching_up` (retry elsewhere), and on every response while it is set at
/// all (gated or `unknown`) carry `x-kimmy-catching-up: <state>` (ADR-202). A
/// member its mistaken-restore guard holds is refused the same way, marked or
/// not, with the state `restore_guard` and no wait that opens it (ADR-274).
async fn catching_up_gate(
    State(state): State<SharedState>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    // A halted host (ADR-274) refuses every route but its probes and its scrape, before anything
    // else is asked.
    if let Some(halt) = state.engine.halted()
        && !halted_exempt(request.uri().path())
    {
        return ApiError::halted(&halt.reason()).into_response();
    }
    let Some(catch_up) = state.catch_up() else { return next.run(request).await };
    let now = std::time::Instant::now();
    let mut response = if catch_up.gated(now) && !catching_up_exempt(request.uri().path()) {
        let message = if catch_up.held_by_guard() {
            GUARD_HOLDS_CLIENTS.to_string()
        } else {
            format!(
                "this member is catching up ({}) and serves nothing until it has; another \
                 member answers",
                catch_up.state_label(now)
            )
        };
        ApiError::new(
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            crate::error::ErrorCode::CatchingUp,
            message,
        )
        .into_response()
    } else {
        next.run(request).await
    };
    if let Some(label) = catch_up.refusal_label(now)
        && let Ok(value) = axum::http::HeaderValue::from_str(label)
    {
        response.headers_mut().insert("x-kimmy-catching-up", value);
    }
    response
}

/// The route table, before instrumentation.
///
/// Two groups, because the request deadline is applied per group rather than
/// to the table as a whole (ADR-099): [`timed_routes`] answer a request with a
/// document and take the deadline; [`streaming_routes`] answer with a
/// connection and are exempt. Kept as two functions rather than one table
/// with a per-route layer so the exemption is a place a route is registered,
/// visible in a diff, rather than an attribute on one line of forty.
fn routes(state: SharedState, limits: RequestLimits) -> Router {
    let timed = timed_routes()
        .layer(axum::middleware::from_fn_with_state(limits, crate::limits::enforce_timeout));
    Router::new()
        .merge(timed)
        .merge(streaming_routes())
        // Over the whole REST table, timed and streaming alike, and applied
        // here rather than in `router_with_limits` so that `/mcp` — merged
        // there, afterwards — stays outside it: MCP is a separate transport
        // with query semantics of its own, and rmcp is the one that reads
        // them (ADR-124). A layer applied to a router stays with the routes
        // it was applied to when that router is merged into another, which
        // is the property `router_with_limits` relies on in the other
        // direction.
        .layer(axum::middleware::from_fn(refuse_unread_query_string))
        .with_state(state)
}

/// Routes whose response is a connection or a stream rather than a document,
/// and which therefore carry no request deadline.
///
/// The change-stream upgrade and the backup. `/mcp` is not one of them: it answers in one
/// piece (stateless, JSON responses) and has the deadline by another route — see
/// [`router_with_limits`]. Every other route answers in one piece.
///
/// For the upgrade, the stream itself is outside the handler: axum hands the
/// upgraded socket to a task of its own once the `101` is written. What runs
/// inside the handler future is resolving where the stream starts
/// (`Engine::watch`), before the `101`, and a resume on a member that did not
/// issue the token walks the arrival index to do it: past 30 s on a large store
/// with a cold page cache (round 0420). A deadline would refuse that resume
/// and every retry would walk again, so the resolve runs off the worker and is
/// logged when slow instead (ADR-153).
///
/// For the backup it is the mechanism. The walk runs on a blocking thread and
/// the handler awaits it, so the handler is pending for as long as the store
/// takes to walk — minutes, on a store of a few gigabytes — and the deadline
/// would answer every real backup `503 timeout` at 30 s (ADR-170).
fn streaming_routes() -> Router<SharedState> {
    Router::new()
        .route("/v1/watch", get(watch::watch_cluster))
        .route("/v1/db/{db}/watch", get(watch::watch_database))
        .route("/v1/db/{db}/coll/{coll}/watch", get(watch::watch_collection))
        .route("/v1/admin/backup", get(backup))
}

/// Every route that answers with a document, public and authenticated alike.
fn timed_routes() -> Router<SharedState> {
    Router::new()
        // Health endpoints are unauthenticated on purpose: a load balancer
        // probing them should not need credentials.
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics))
        // Unauthenticated by specification, not by oversight: RFC 9728 §3 is
        // how a client that holds no credentials yet finds out where to get
        // some. Both shapes are registered because §3 inserts the well-known
        // segment *between* the authority and the path, so a resource
        // identifier with a path is served one level down; the handler refuses
        // anything that is not this node's own resource.
        //
        // Written out rather than built from `PROTECTED_RESOURCE_METADATA_PATH`
        // because the documentation contract in `tests/openapi.rs` scans this
        // file for route *literals* — a computed path is a route that silently
        // escapes it. `the_well_known_route_matches_the_shared_constant` holds
        // the two together instead.
        .route("/.well-known/oauth-protected-resource", get(protected_resource_metadata))
        .route(
            "/.well-known/oauth-protected-resource/{*resource_path}",
            get(protected_resource_metadata),
        )
        .route("/v1/auth/login", post(login))
        .route("/v1/auth/refresh", post(refresh))
        // Public for the same reason the health routes are: a client has to be
        // able to ask what a node supports before it holds a token.
        .route("/v1/version", get(crate::version::version))
        // Authenticated, unlike /v1/version: a version is a fact about
        // software, this is a map of where a deployment's data lives.
        .route("/v1/topology", get(crate::topology::topology))
        .route("/v1/auth/whoami", get(crate::users::whoami))
        .route("/v1/users", get(crate::users::list_users).post(crate::users::create_user))
        .route("/v1/users/{name}", get(crate::users::get_user).delete(crate::users::delete_user))
        .route("/v1/users/{name}/password", post(crate::users::set_password))
        .route("/v1/users/{name}/grants", post(crate::users::set_grants))
        .route("/v1/users/{name}/disabled", post(crate::users::set_disabled))
        .route("/v1/users/{name}/roles", post(crate::roles::set_user_roles))
        // Written out as literals, like every route above, because the
        // documentation contract in `tests/openapi.rs` scans this file for
        // route *literals* — a path built from a constant is a route that
        // silently escapes it while the test still passes.
        .route("/v1/roles", get(crate::roles::list_roles).post(crate::roles::create_role))
        .route("/v1/roles/{name}", get(crate::roles::get_role).delete(crate::roles::delete_role))
        .route("/v1/roles/{name}/grants", post(crate::roles::set_role_grants))
        .route("/v1/databases", get(list_databases))
        .route("/v1/db/{db}/collections", get(list_collections).post(create_collection))
        .route("/v1/db/{db}", delete(drop_database))
        .route("/v1/db/{db}/aggregate", post(aggregate_database))
        .route("/v1/db/{db}/coll/{coll}", delete(drop_collection))
        .route("/v1/db/{db}/coll/{coll}/docs", post(insert_doc).get(find_docs))
        .route("/v1/db/{db}/coll/{coll}/bulk", post(bulk_insert_docs))
        .route("/v1/db/{db}/coll/{coll}/find", post(find_docs_post))
        .route("/v1/db/{db}/coll/{coll}/count", post(count_docs))
        .route("/v1/db/{db}/coll/{coll}/aggregate", post(aggregate_docs))
        .route("/v1/db/{db}/coll/{coll}/webhooks", get(list_webhooks).post(register_webhook))
        .route(
            "/v1/db/{db}/coll/{coll}/webhooks/{id}",
            patch(update_webhook).delete(remove_webhook),
        )
        .route("/v1/db/{db}/coll/{coll}/cursors", get(list_durable_cursors))
        .route(
            "/v1/db/{db}/coll/{coll}/cursors/{name}",
            get(get_durable_cursor).put(put_durable_cursor).delete(delete_durable_cursor),
        )
        .route("/v1/db/{db}/coll/{coll}/update", post(update_docs))
        .route("/v1/db/{db}/coll/{coll}/find_and_modify", post(find_and_modify))
        .route("/v1/db/{db}/coll/{coll}/delete", post(delete_docs))
        .route(
            "/v1/db/{db}/coll/{coll}/docs/{id}",
            get(get_doc).put(replace_doc).delete(delete_doc),
        )
        .route("/v1/db/{db}/coll/{coll}/describe", get(describe_collection))
        .route("/v1/db/{db}/coll/{coll}/indexes", get(list_indexes).post(create_index))
        .route("/v1/db/{db}/coll/{coll}/indexes/{name}", delete(drop_index))
        .route("/v1/db/{db}/coll/{coll}/indexes/{name}/unkeyed", get(list_unkeyed))
        .route("/v1/db/{db}/coll/{coll}/violations", get(list_violations))
        .route(
            "/v1/db/{db}/coll/{coll}/validator",
            put(crate::validator::set_validator).delete(crate::validator::remove_validator),
        )
        .route(
            "/v1/db/{db}/coll/{coll}/validator/violations",
            get(crate::validator::validator_violations),
        )
        .route(
            "/v1/db/{db}/coll/{coll}/vector",
            get(crate::vectors::get_vector_config)
                .post(crate::vectors::configure_vectors)
                .delete(crate::vectors::disable_vectors),
        )
        .route(
            "/v1/db/{db}/coll/{coll}/summary",
            get(crate::summaries::get_summary_config)
                .post(crate::summaries::configure_summaries)
                .delete(crate::summaries::disable_summaries),
        )
        .route("/v1/db/{db}/coll/{coll}/summary/status", get(crate::summaries::get_summary_status))
        .route(
            "/v1/db/{db}/coll/{coll}/docs/{id}/vectors",
            get(crate::vectors::get_document_vectors)
                .put(crate::vectors::put_document_vectors)
                .delete(crate::vectors::delete_document_vectors),
        )
        .route("/v1/db/{db}/coll/{coll}/vectors/bulk", post(crate::vectors::put_vectors_bulk))
        .route("/v1/db/{db}/coll/{coll}/vector_search", post(crate::vectors::vector_search))
        .route("/v1/db/{db}/coll/{coll}/hybrid_search", post(crate::vectors::hybrid_search))
}

/// The routes that read their query string, as `(method, route template)`,
/// each template exactly the literal it is registered with above.
///
/// **This table only opens routes; it never closes one.** The guard,
/// [`refuse_unread_query_string`], answers `400` to any query string on a
/// `(method, route)` that is not listed, so a route added above is closed to
/// query strings until someone lists it here — and listing it is only right
/// once its handler takes a `QueryParams<T>` that reads them. That is the
/// direction that makes ADR-121 hold by construction rather than by
/// diligence: forgetting a route produces one that refuses too much, which
/// the first request with a parameter reports by name, instead of one that
/// reads `?if_stamp=…` as nothing and rewrites the document (ADR-124).
///
/// Every handler that takes `QueryParams<T>` is here, and the contract test in
/// `tests/openapi.rs` holds this table equal to the set of operations
/// `docs/openapi.yaml` gives a query parameter, so a parameter documented on a
/// route this table does not open, or opened here and documented nowhere, is
/// a failing test rather than a route that quietly behaves otherwise.
pub const QUERY_STRING_ROUTES: [(&str, &str); 13] = [
    ("GET", "/v1/db/{db}/coll/{coll}/docs"),
    ("GET", "/v1/db/{db}/coll/{coll}/docs/{id}"),
    ("PUT", "/v1/db/{db}/coll/{coll}/docs/{id}"),
    ("DELETE", "/v1/db/{db}/coll/{coll}/docs/{id}"),
    ("GET", "/v1/db/{db}/coll/{coll}/describe"),
    ("GET", "/v1/db/{db}/coll/{coll}/violations"),
    ("GET", "/v1/db/{db}/coll/{coll}/validator/violations"),
    ("GET", "/v1/db/{db}/coll/{coll}/indexes/{name}/unkeyed"),
    ("DELETE", "/v1/db/{db}/coll/{coll}/vector"),
    ("DELETE", "/v1/db/{db}/coll/{coll}/summary"),
    ("GET", "/v1/db/{db}/coll/{coll}/watch"),
    ("GET", "/v1/db/{db}/watch"),
    ("GET", "/v1/watch"),
];

/// Refuse a query string on a route that does not read one.
///
/// ADR-121 closed query strings through `QueryParams<T>`, but an extractor
/// only runs on a handler that takes it, and a handler with no query
/// parameters never looked at its query string at all. So
/// `POST .../update?if_stamp=<stale>` answered `200` and rewrote the document
/// — `if_stamp` is a body field there, the parameter was never read, and the
/// write the caller had made conditional was not — while the same typo on
/// `GET .../docs` was the documented `400`. Found by a test round against a
/// three-member cluster running 0.20.0.
///
/// A `QueryParams<NoParams>` on every handler would have closed the routes
/// that have one today and left the next handler open, which is the failure
/// mode this replaces. One layer over the table, deciding by the matched
/// route against [`QUERY_STRING_ROUTES`], is closed for every route by
/// default and open only for the ones the table names (ADR-124).
///
/// The decision is made on axum's `MatchedPath` — the route *template* —
/// rather than the URI, for the reason `request_span` uses it: the template
/// is what the table holds, and a comparison on the raw path would have to
/// re-implement routing. A request that matched no route carries no
/// `MatchedPath` and passes through to the `404` it is about to get; with
/// `Router::layer` that request never reaches this layer at all, and the
/// check is here so that the property does not depend on it.
///
/// The refusal names the first parameter and says the route takes none,
/// after the shape of the serde message `QueryParams` answers with —
/// `` unknown field `limt`, expected `limit` or `skip` `` — so a client sees
/// the same kind of sentence whichever way its query string was refused. A
/// bare `?` names nothing and is not a query string for this purpose; a
/// parameter with no name, `?=1`, is called malformed rather than named.
///
/// # It answers before authentication
///
/// This is a `Router::layer`, and authentication is the `Auth` extractor a
/// handler takes, so a query string is refused before any token is looked
/// at: `POST /v1/users?zz=1` with no token is `400`, not `401`. That is
/// acceptable because nothing is learned and nothing is touched — the route
/// templates are public in `docs/openapi.yaml`, the message echoes only the
/// caller's own input, and no handler runs. It also means a request the
/// guard refuses never reaches the per-principal budget in
/// [`crate::state`], which is spent inside `Auth`, nor a login limiter,
/// which is spent inside the login handler: harmless, since the guard is
/// cheaper than either and examined no credential, but an ordering fact
/// worth stating, as ADR-099 stated the deadline's. A test in
/// `tests/api.rs` holds the placement.
pub async fn refuse_unread_query_string(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let Some(first) = request.uri().query().and_then(first_query_parameter) else {
        return next.run(request).await;
    };
    let Some(route) = request.extensions().get::<axum::extract::MatchedPath>() else {
        return next.run(request).await;
    };
    let method = request.method().as_str();
    if QUERY_STRING_ROUTES.iter().any(|(m, r)| *m == method && *r == route.as_str()) {
        return next.run(request).await;
    }
    let message = if first.is_empty() {
        "malformed query string: a parameter with no name; this route takes none".to_string()
    } else {
        format!("unknown query parameter `{first}`; this route takes none")
    };
    ApiError::bad_request(message).into_response()
}

/// The name of the first parameter in a query string, percent-decoded, or
/// `None` when the string carries no parameter at all — a bare `?`, or one
/// made only of separators, names nothing. `?a` with no `=` is the parameter
/// `a`; `?=1` is a parameter whose name is empty, and the caller says so.
fn first_query_parameter(query: &str) -> Option<String> {
    let pair = query.split('&').find(|pair| !pair.is_empty())?;
    let name = pair.split('=').next().unwrap_or(pair);
    Some(percent_decode(name))
}

/// Decode a query-string component: `%XX` to its byte, `+` to a space, and
/// anything malformed left as written rather than refused — this is for a
/// message that names the parameter, not for reading it.
fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let escaped = (bytes[i] == b'%' && i + 2 < bytes.len()).then(|| {
            let hi = (bytes[i + 1] as char).to_digit(16)?;
            let lo = (bytes[i + 2] as char).to_digit(16)?;
            u8::try_from((hi << 4) | lo).ok()
        });
        match (bytes[i], escaped.flatten()) {
            (_, Some(byte)) => {
                out.push(byte);
                i += 3;
            }
            (b'+', None) => {
                out.push(b' ');
                i += 1;
            }
            (byte, None) => {
                out.push(byte);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Count every response by status, and time the ones that are real traffic.
///
/// Also where a request's trace span is opened, for the same reason the
/// counting is here: a span beside a handler is a span the next route forgets.
async fn count_request(
    State(state): State<SharedState>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    // Health probes and scrapes are excluded from the *histogram* — every few
    // seconds forever, they would crowd the buckets the real traffic lands in
    // — but still counted as requests, so a scrape stays visible as traffic.
    // The same predicate excludes them from tracing, and the argument is the
    // same one: a trace every few seconds forever, of a request nobody is
    // debugging, is cost and noise in equal measure.
    let timed = !matches!(request.uri().path(), "/healthz" | "/readyz" | "/metrics");
    let started = std::time::Instant::now();

    // Read before the request is consumed, for the challenge below. RFC 6750 §3
    // makes the two cases different, and *whether credentials were offered* is
    // the only thing that tells them apart — which is knowable here and nowhere
    // downstream.
    let offered_credentials = request.headers().contains_key(axum::http::header::AUTHORIZATION);
    // `/v1/auth/login` answers 401 for a bad password, and it is not a
    // bearer-protected resource. Challenging there would tell a client to come
    // back with a token, which is the opposite of what it should do.
    let challengeable = request.uri().path() != "/v1/auth/login";
    // `/v1/auth/refresh` never refuses on grants — it takes no `require` — so
    // a 403 from it can only be `auth.local.login` saying the peer is off the
    // host (ADR-100). An `insufficient_scope` challenge there would describe a
    // refusal that did not happen. Its 401s are still challenged: an expired
    // token is exactly what a challenge is for.
    let is_refresh = request.uri().path() == "/v1/auth/refresh";

    let span = timed.then(|| request_span(&request));
    let mut response = match &span {
        Some(span) => next.run(request).instrument(span.clone()).await,
        None => next.run(request).await,
    };

    let mode_refusal = is_refresh && response.status() == axum::http::StatusCode::FORBIDDEN;
    if challengeable && !mode_refusal {
        add_challenge(&state, offered_credentials, &mut response);
    }

    if let Some(span) = &span {
        // `i64`, not `u16`: `tracing-opentelemetry` has no `record_u64`, so an
        // unsigned value falls through to `record_debug` and arrives at the
        // collector as the *string* "200". The semantic conventions say this
        // attribute is an integer, and a backend filtering on it would match
        // nothing.
        span.record(semconv::HTTP_RESPONSE_STATUS_CODE, i64::from(response.status().as_u16()));
    }
    if timed {
        state.metrics.record_latency(started.elapsed());
    }
    state.metrics.record_request(response.status().as_u16());
    // A refusal this member built is counted by its code where it leaves (`kimmy_api_refused_total`); a response
    // that carries no code, or one relayed from elsewhere, is not.
    if let Some(code) = response.extensions().get::<crate::error::ErrorCode>() {
        state.metrics.record_refused(*code);
    }
    response
}

/// Answer a refusal with the challenge RFC 6750 §3 requires.
///
/// # Why this is a layer and not part of `ApiError`
///
/// A 401 arrives here from two unrelated places: the `Auth` extractor building
/// one directly, and `From<AuthError>` converting whatever a verifier returned.
/// The conversion has no access to state, so it cannot know the resource
/// metadata URL, and threading state into it would mean touching every call
/// site to carry something only this header wants. One layer that already wraps
/// every route, and already holds the request, answers all of it — including
/// the part `ApiError` fundamentally cannot see, which is whether the caller
/// offered credentials at all.
///
/// # The two 401s are deliberately different
///
/// A request with **no** credentials gets a bare challenge and **no** `error`
/// code: RFC 6750 §3 says a client that has not yet tried should not be told it
/// failed. A request with a **bad** one gets `invalid_token`, because that is
/// actionable — it means refresh and retry rather than "you are not welcome".
/// 403 takes `insufficient_scope` (§3.1), which says nothing the body does not
/// already say: it still does not distinguish a collection that is missing from
/// one the caller may not have, and a test holds that.
fn add_challenge(
    state: &SharedState,
    offered_credentials: bool,
    response: &mut axum::response::Response,
) {
    use axum::http::header::WWW_AUTHENTICATE;

    let error = match response.status() {
        axum::http::StatusCode::UNAUTHORIZED if offered_credentials => {
            // A refusal may say more precisely why, through an extension
            // rather than by setting the header itself, so that a specific
            // description never costs the `resource_metadata` pointer below.
            // A federated token refused for its lifetime is the one case
            // (ADR-096); everything else stays deliberately generic.
            let description = response
                .extensions()
                .get::<crate::error::ChallengeDescription>()
                .map(|d| quoted_string(&d.0))
                .unwrap_or_else(|| "the access token is expired, revoked or malformed".to_string());
            Some((r#"error="invalid_token""#, description))
        }
        axum::http::StatusCode::UNAUTHORIZED => None,
        axum::http::StatusCode::FORBIDDEN => Some((
            r#"error="insufficient_scope""#,
            "the authenticated principal holds no grant covering this operation".to_string(),
        )),
        _ => return,
    };
    // Never clobber one a handler set for itself. Nothing does today, and a
    // silent overwrite is the kind of thing that stays invisible until it is
    // the bug.
    if response.headers().contains_key(WWW_AUTHENTICATE) {
        return;
    }

    let mut challenge = String::from(r#"Bearer realm="kimmydb""#);
    if let Some((code, description)) = error {
        challenge.push_str(", ");
        challenge.push_str(code);
        challenge.push_str(&format!(r#", error_description="{description}""#));
    }
    // RFC 9728 §5.1. Absent when the audience is an opaque string, which is a
    // configuration this node supports rather than a gap: there is simply no
    // document to point at.
    if let Some(url) = state.federation().and_then(|f| f.resource_metadata_url()) {
        challenge.push_str(&format!(r#", resource_metadata="{url}""#));
    }

    match axum::http::HeaderValue::from_str(&challenge) {
        Ok(value) => {
            response.headers_mut().insert(WWW_AUTHENTICATE, value);
        }
        // Only reachable through a configured resource identifier containing a
        // character no header may carry. Dropping the header beats panicking on
        // the error path, and the refusal itself is unaffected.
        Err(e) => warn!(error = %e, "could not encode the WWW-Authenticate challenge"),
    }
}

/// A description made safe to carry as an RFC 6750 §3 quoted-string.
///
/// The grammar admits printable ASCII without `"` or `\`. Every description
/// this node writes already satisfies it, so this is a guard rather than a
/// transformation — but the header is assembled by string formatting, and a
/// stray quote in a message would otherwise end the parameter early.
fn quoted_string(text: &str) -> String {
    text.chars()
        .map(|c| match c {
            '"' | '\\' => '\'',
            ' '..='~' => c,
            _ => '?',
        })
        .collect()
}

/// The span for one HTTP request, parented to whatever sent the request.
///
/// **Named from axum's `MatchedPath`, not the URI.** The matched path is the
/// route *template* — `/v1/db/{db}/coll/{coll}/docs` — which is low-cardinality
/// (a trace backend groups by span name, and a name carrying an `_id` produces
/// one group per document) *and* carries no database or collection name, so the
/// default span name is private by construction rather than by redaction. The
/// raw path has the names in it, which is why `url.path` is behind
/// `telemetry.include_names` (ADR-068).
fn request_span(request: &axum::extract::Request) -> tracing::Span {
    let route = request
        .extensions()
        .get::<axum::extract::MatchedPath>()
        .map(|m| m.as_str().to_string())
        // A request that matched no route still gets a span, under a constant
        // rather than under its URI: the 404 path is exactly where an attacker
        // chooses the string, and a span name is a dashboard dimension.
        .unwrap_or_else(|| "unmatched".to_string());

    let span = tracing::info_span!(
        "http.request",
        otel.name = %route,
        otel.kind = "server",
        { semconv::HTTP_REQUEST_METHOD } = %request.method(),
        { semconv::HTTP_ROUTE } = %route,
        { semconv::HTTP_RESPONSE_STATUS_CODE } = tracing::field::Empty,
        { semconv::CLIENT_ADDRESS } = tracing::field::Empty,
        { semconv::URL_PATH } = tracing::field::Empty,
    );

    if let Some(ConnectInfo(peer)) = request.extensions().get::<ConnectInfo<SocketAddr>>() {
        span.record(semconv::CLIENT_ADDRESS, peer.ip().to_string());
    }
    if crate::telemetry::include_names() {
        span.record(semconv::URL_PATH, request.uri().path());
    }

    // Continue the caller's trace rather than starting a new one. Without a
    // propagator installed — which is every build that has not configured a
    // collector — `extract` returns an empty context, and with no OTel layer in
    // the subscriber `set_parent` answers `LayerNotFound`. Both are the ordinary
    // telemetry-off path rather than a failure, which is why the result is
    // dropped: there is nothing to report and nobody to report it to.
    let parent = opentelemetry::global::get_text_map_propagator(|propagator| {
        propagator.extract(&HeaderExtractor(request.headers()))
    });
    let _ = span.set_parent(parent);
    span
}

/// Read `traceparent` and `tracestate` out of a request's headers.
///
/// Hand-written rather than taken from `opentelemetry-http`: that crate exists
/// to carry an HTTP *client*, and pulling it in would put a second `reqwest`
/// major version into this crate's tree for two accessor methods.
struct HeaderExtractor<'a>(&'a axum::http::HeaderMap);

impl opentelemetry::propagation::Extractor for HeaderExtractor<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(|value| value.to_str().ok())
    }

    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(|name| name.as_str()).collect()
    }
}

// ---------------------------------------------------------------------------
// Health
// ---------------------------------------------------------------------------

async fn healthz() -> Json<Value> {
    Json(json!({ "status": "ok" }))
}

/// Prometheus-format metrics.
///
/// Unauthenticated like the health endpoints, and deliberately limited to
/// counts: exposing collection *names* here would leak the schema to anything
/// that can reach the port. One render for the whole page — the engine's
/// readings and the process counters — so the OTLP bridge and its guard see
/// every series a scrape does (ADR-142).
async fn metrics(State(state): State<SharedState>) -> Result<String, ApiError> {
    let readings = state.storage_readings()?;
    Ok(state.metrics.render_with(&readings))
}

/// This node, described as an OAuth 2.0 protected resource (RFC 9728).
///
/// Served only when federation is configured *and* the audience is an https
/// URI, because only then does this node have a name an authorization server
/// knows it by. A bare-string audience gets a 404 — there is nothing truthful
/// to publish, and publishing an identifier no token will ever carry would send
/// every client to ask for a `resource` the provider refuses.
///
/// The payoff is `kimmy login --oidc` with nothing but `--url`: the client
/// reads this document off the node it is about to use and learns both who to
/// authenticate with and what to ask the token to be for. It is also exactly
/// how the MCP authorization specification says an MCP client discovers where
/// to authenticate, which matters here because `/mcp` is on this same listener.
async fn protected_resource_metadata(
    State(state): State<SharedState>,
    uri: axum::http::Uri,
) -> Result<Json<Value>, ApiError> {
    let federation = state.federation().ok_or_else(not_a_protected_resource)?;
    let served_at = federation.resource_metadata_path().ok_or_else(not_a_protected_resource)?;
    // The wildcard route means this handler also sees requests for *another*
    // resource's metadata on the same host. Answering those with this node's
    // document would be a lie, and one a client would act on.
    if uri.path().trim_end_matches('/') != served_at.trim_end_matches('/') {
        return Err(not_a_protected_resource());
    }
    let metadata = federation.protected_resource_metadata().ok_or_else(not_a_protected_resource)?;
    Ok(Json(metadata))
}

fn not_a_protected_resource() -> ApiError {
    ApiError::not_found("this node publishes no protected resource metadata")
}

/// Readiness differs from liveness: it proves the storage engine responds, so
/// a node with a wedged database is taken out of rotation rather than served.
async fn readyz(State(state): State<SharedState>) -> Result<Json<Value>, ApiError> {
    // Before touching the engine, which answers nothing but `PreviousIo` from
    // the first I/O error on (ADR-188). The daemon exits at that error, so this
    // is the answer for the moment in between, and for an embedder that
    // installed no exit.
    if let Some(failed) = state.engine.storage_failed() {
        return Err(ApiError::new(
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            crate::error::ErrorCode::Internal,
            format!(
                "the storage engine hit an I/O error ({} failed: {}) and serves nothing until \
                 the process restarts",
                failed.call, failed.error
            ),
        ));
    }
    // A halted host is not ready, and the reason is here, in the standard envelope, for a probe or
    // an operator to read without parsing a message (ADR-274). Liveness still answers, so an
    // orchestrator does not restart it into a loop.
    if let Some(halt) = state.engine.halted() {
        let reason = halt.reason();
        let mut refusal = ApiError::halted(&reason);
        refusal.extra =
            Some(Box::new(serde_json::Map::from_iter([("reason".to_string(), json!(reason))])));
        return Err(refusal);
    }
    state.engine.list_databases()?;
    // A member that knows it is behind is not ready: a readiness probe keeps it
    // out of the Service while its peers hold what it is still fetching. Past
    // the bound (`unknown`) it is ready, and says why it still is not trusted
    // with owner work (ADR-202).
    let now = std::time::Instant::now();
    // A member its guard holds (ADR-274) is not ready, marked or not, and says it is the guard.
    if state.catch_up().is_some_and(|c| c.held_by_guard()) {
        let mut refusal = ApiError::new(
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            crate::error::ErrorCode::CatchingUp,
            GUARD_HOLDS_CLIENTS.to_string(),
        );
        let mut extra = serde_json::Map::from_iter([(
            "reason".to_string(),
            json!(kimmy_cluster::catchup::GUARD_HOLD_LABEL),
        )]);
        // What its guard's last round waits on, once a round has decided nothing.
        if let Some(waits) = state.catch_up().and_then(|c| c.guard_waits()) {
            let silent: Vec<String> = waits.silent_named.iter().map(ToString::to_string).collect();
            let waiting_on = json!({
                "asked": waits.asked,
                "undecided": waits.undecided,
                "uncounted": waits.uncounted,
                "silent_named": silent,
            });
            extra.insert("waiting_on".to_string(), waiting_on);
        }
        refusal.extra = Some(Box::new(extra));
        return Err(refusal);
    }
    let catching_up = state.catch_up().filter(|c| c.is_set());
    if let Some(catch_up) = catching_up.filter(|c| c.gated(now)) {
        let mut refusal = ApiError::new(
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            crate::error::ErrorCode::CatchingUp,
            format!(
                "this member is catching up ({}) and is not ready until it has; another member \
                 answers",
                catch_up.state_label(now)
            ),
        );
        // Beside `error`, `message` and `retry`, as the opening state's fields are:
        // what a probe or an operator reads without parsing the message. While
        // members owe the replay of this member's own origin, they are named too:
        // the hold is where an operator looks (ADR-212).
        let mut extra =
            serde_json::Map::from_iter([("reason".to_string(), json!(catch_up.state_label(now)))]);
        let owed = owed_members(catch_up);
        if catch_up.replay_armed() && !owed.is_empty() {
            extra.insert("owed_members".to_string(), json!(owed));
        }
        refusal.extra = Some(Box::new(extra));
        return Err(refusal);
    }
    let mut body = json!({
        "status": "ready",
        "node": state.engine.node_id().to_string(),
    });
    if let Some(catch_up) = catching_up {
        // Serving as `unknown`: why, and who owes the replay (ADR-212).
        body["catching_up"] = json!(catch_up.state_label(now));
        let because = catch_up
            .unknown_because(now)
            .unwrap_or(kimmy_cluster::catchup::UnknownCause::NoCountingPeer);
        body["unknown_because"] = json!(because.label());
        body["owed_members"] = json!(owed_members(catch_up));
        // The pulls the state stands on, where a stalled pull is its cause.
        if because == kimmy_cluster::catchup::UnknownCause::StalledSnapshot {
            body["stalled_pulls"] = catch_up
                .stalled_pulls()
                .iter()
                .map(|pull| {
                    json!({
                        "peer": pull.peer.to_string(),
                        "pages": pull.pages,
                        "idle_seconds": pull.idle.as_secs(),
                    })
                })
                .collect();
        }
    }
    Ok(Json(body))
}

/// The members that owe the replay of this member's own origin, as node ids, in
/// the order the tick left them (sorted).
fn owed_members(catch_up: &kimmy_cluster::catchup::CatchUp) -> Vec<String> {
    catch_up.owed_members().iter().map(ToString::to_string).collect()
}

// ---------------------------------------------------------------------------
// Auth
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LoginRequest {
    user: String,
    password: String,
}

/// Exchange credentials for a token.
///
/// Rate-limited, and the limit is checked *before* `authenticate` rather than
/// after: every attempt runs a full Argon2id verification — including for a user
/// that does not exist, which is what stops timing from revealing whether one
/// does — so an unthrottled endpoint hands an anonymous caller ~19 MB and
/// milliseconds of CPU per request. Checking afterwards would return 429 while
/// still doing all the work it was meant to prevent.
///
/// Only *failed* attempts are recorded. A caller with correct credentials is not
/// the thing being defended against, and a fleet re-authenticating on a short
/// `token_ttl_secs` must not be throttled for succeeding.
///
/// `LocalMinting` comes first, before the body is even read: under
/// `auth.local.login = "loopback_only"` a caller off the host is told no
/// before any password crosses into the handler, and a refusal by mode is not
/// a failed attempt for the limiter to count (ADR-100).
async fn login(
    _mint: crate::local_login::LocalMinting,
    State(state): State<SharedState>,
    client: crate::state::ClientAddr,
    JsonBody(body): JsonBody<LoginRequest>,
) -> Result<Json<Value>, ApiError> {
    let limits = &state.limits;
    if let Decision::Limited { retry_after } = limits.login_ip.check(client.as_str()) {
        warn!(client = client.as_str(), "rate-limited a login attempt by source address");
        return Err(ratelimit::too_many_requests(retry_after));
    }
    // Keyed on the name as typed. Normalizing would let `Root` and `root` be
    // told apart by the limiter while the user store treats them as one.
    if let Decision::Limited { retry_after } = limits.login_user.check(&body.user) {
        warn!(user = %body.user, "rate-limited a login attempt by username");
        return Err(ratelimit::too_many_requests(retry_after));
    }

    let principal = match state.users.authenticate(&state.engine, &body.user, &body.password) {
        Ok(principal) => principal,
        Err(e) => {
            limits.login_ip.record(client.as_str());
            limits.login_user.record(&body.user);
            return Err(e.into());
        }
    };

    let token = state.tokens.issue(&principal)?;
    Ok(Json(json!({
        "token": token,
        "user": principal.user,
        "expiresIn": state.tokens.ttl_secs(),
    })))
}

/// Exchange a valid token for a fresh one.
///
/// **Sliding re-issue, not a second credential** (ADR-059). A client that is
/// using the API never has to hold credentials past login; one that has been
/// idle longer than the lifetime logs in again, which is a thing a library may
/// ask of an application where doing it every hour is not.
///
/// # This is not a way back into a revoked session
///
/// The route takes `Auth`, so the presented token goes through the whole check
/// every other route does — signature, expiry, and then the storage read that
/// ADR-052 exists for. A token whose account was deleted, disabled, or had its
/// password or grants changed is refused *before this runs*. Refresh cannot
/// launder any of that, which is the failure this route most needed not to
/// have.
///
/// The new token is built from a **fresh read of the user record**, not from
/// the old token's claims: grants and token version come from storage. Today
/// those cannot have changed — a change bumps the version and the extractor
/// would have refused — but the day that stops being true, this route must not
/// be the place that carries stale authority forward.
///
/// Not rate-limited. The login limiter exists to bound Argon2 work, and there
/// is none here; this route verifies a signature and reads one record.
///
/// Bound by `auth.local.login` exactly as `login` is, because this mints a
/// local token too (ADR-100): a mode that closed login and left refresh open
/// would let a session opened from the host be extended forever from anywhere.
/// `LocalMinting` is declared before `Auth` so that under `disabled` the
/// answer is the mode's 404 for everyone, not a 401 inviting a token fetch.
async fn refresh(
    _mint: crate::local_login::LocalMinting,
    State(state): State<SharedState>,
    auth: Auth,
) -> Result<Json<Value>, ApiError> {
    if auth.principal().unauthenticated {
        return Err(ApiError::bad_request(
            "this node runs with authentication disabled, so there is no token to refresh",
        ));
    }
    // A federated token is the identity provider's to renew, not this node's.
    // Refused explicitly rather than left to fail on the user lookup below,
    // which would report "this token is no longer valid" — true of nothing
    // here, and it would send the caller to log in again by the wrong route.
    // Minting a local token from a federated principal is also the one way an
    // IdP identity could shed its origin flag and outlive the provider's say
    // in it (ADR-065).
    if auth.principal().federated {
        return Err(ApiError::bad_request(
            "this token came from the external identity provider, which is what renews it; \
             this node cannot issue a replacement",
        ));
    }

    let name = &auth.principal().user;
    let user = state
        .users
        .get(&state.engine, name)?
        // Unreachable through the extractor, which checks the same record —
        // but the record is the authority and this is the read that uses it.
        .filter(|u| !u.disabled)
        .ok_or_else(|| ApiError::unauthorized("this token is no longer valid; log in again"))?;

    let principal =
        kimmy_auth::Principal::new(user.name, user.grants).at_version(user.token_version);
    let token = state.tokens.issue(&principal)?;
    Ok(Json(json!({
        "token": token,
        "user": principal.user,
        "expiresIn": state.tokens.ttl_secs(),
    })))
}

// ---------------------------------------------------------------------------
// Backup
// ---------------------------------------------------------------------------

/// Stream a consistent backup of this node.
///
/// Requires `admin` over `*` — the same bar as managing users, and for the same
/// reason: a backup is *every* document on the node, so anything less would let
/// a database-scoped administrator read past their own grants. RBAC is not
/// consulted per collection here; there is no filtered backup, because a partial
/// backup that looks like a whole one is a restore that silently loses data.
///
/// The backup's blocking task ended without an answer: it panicked, or the
/// runtime is shutting down. Logged in full and answered generically, because
/// a panic's text can name paths and internals, and those do not go to a
/// client (ADR-170).
fn backup_task_failed(e: tokio::task::JoinError) -> ApiError {
    error!(event = "backup failed", message = %e);
    ApiError::internal("the backup did not finish")
}

/// Spilled, then streamed (ADR-170, amending ADR-041). The walk runs inside one
/// read transaction and writes to an unlinked temporary file beside the
/// database; the transaction closes when the walk ends, before the first byte
/// is sent, so a slow client pins neither redb's MVCC pages nor a backup's
/// worth of heap. It pins one file's worth of disk until it finishes reading.
///
/// The walk runs on a blocking thread rather than under `block_in_place`: it
/// is the one request measured in minutes, and a blocking thread keeps it off
/// the runtime's workers for the whole of that. It is also why the route is
/// registered in [`streaming_routes`], outside the request deadline.
async fn backup(
    State(state): State<SharedState>,
    auth: Auth,
) -> Result<axum::response::Response, ApiError> {
    use tokio::io::AsyncReadExt;

    auth.require(kimmy_auth::Action::Admin, "*", None)?;

    let engine = std::sync::Arc::clone(&state.engine);
    let dir = crate::backup::spill_dir(&engine);
    // UNSUPERVISED: this request's own work, awaited by this request -- the caller sees the
    // failure, so nothing is left running unwatched.
    let spilled = tokio::task::spawn_blocking(move || crate::backup::spill(&engine, &dir))
        .await
        .map_err(backup_task_failed)?;
    let spilled = match spilled {
        Ok(spilled) => spilled,
        Err(failure) => {
            // The client is told only that the server failed: the path and
            // the storage detail stay out of the response, as for every
            // storage error. The operator gets both, here.
            error!(
                event = "backup failed",
                dir = %failure.dir.display(),
                message = %failure,
                user = %auth.principal().user,
            );
            return Err(failure.error.into());
        }
    };

    // Counted and logged once the backup exists, before it is sent: a client
    // that disconnects part-way through was still served one.
    state.metrics.record_backup(spilled.elapsed);
    warn!(
        records = spilled.info.records,
        bytes = spilled.info.bytes,
        spill_bytes = spilled.len,
        elapsed_ms = spilled.elapsed.as_millis() as u64,
        user = %auth.principal().user,
        "served a backup"
    );

    let filename = format!("kimmy-{}-{}.backup", state.engine.node_id(), spilled.info.created_ms);
    let file = tokio::fs::File::from_std(spilled.file);
    let body = futures::stream::try_unfold(file, |mut file| async move {
        let mut chunk = vec![0u8; 1 << 16];
        let read = file.read(&mut chunk).await?;
        if read == 0 {
            return Ok(None);
        }
        chunk.truncate(read);
        Ok::<_, std::io::Error>(Some((axum::body::Bytes::from(chunk), file)))
    });
    Ok((
        [
            (axum::http::header::CONTENT_TYPE, "application/octet-stream".to_string()),
            (
                axum::http::header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"{filename}\""),
            ),
            (axum::http::header::CONTENT_LENGTH, spilled.len.to_string()),
        ],
        axum::body::Body::from_stream(body),
    )
        .into_response())
}

// ---------------------------------------------------------------------------
// Databases and collections
// ---------------------------------------------------------------------------

async fn list_databases(
    State(state): State<SharedState>,
    auth: Auth,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(exec::list_databases(&state, &auth)?))
}

async fn list_collections(
    State(state): State<SharedState>,
    auth: Auth,
    Path(db): Path<String>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(exec::list_collections(&state, &auth, &db)?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateCollectionRequest {
    name: String,
    /// The collection's validator, `{ "$jsonSchema": <schema> }` (ADR-257).
    #[serde(default)]
    validator: Option<Value>,
    /// `error` (the default) or `warn`.
    #[serde(default, rename = "validationAction")]
    validation_action: Option<String>,
    /// `strict` (the default) or `moderate`.
    #[serde(default, rename = "validationLevel")]
    validation_level: Option<String>,
    /// `document` or `field`. Fixed for the collection's life. Defaults to `document` when
    /// `appendOnly` is `true`, otherwise `field`.
    #[serde(default, rename = "mergePolicy")]
    merge_policy: Option<String>,
    /// When `true`, creates an immutable append-only collection. Fixed for the collection's life.
    #[serde(default, rename = "appendOnly")]
    append_only: bool,
}

async fn create_collection(
    State(state): State<SharedState>,
    auth: Auth,
    Path(db): Path<String>,
    JsonBody(body): JsonBody<CreateCollectionRequest>,
) -> Result<Json<Value>, ApiError> {
    let validator = crate::validator::ValidatorInput {
        validator: body.validator,
        validation_action: body.validation_action,
        validation_level: body.validation_level,
    }
    .into_spec()?;
    let policy = match body.merge_policy.as_deref() {
        None if body.append_only => kimmy_core::MergePolicy::Document,
        None => kimmy_core::MergePolicy::DEFAULT,
        Some(text) => kimmy_core::MergePolicy::parse(text).ok_or_else(|| {
            ApiError::bad_request(format!(
                "`mergePolicy` must be `field` or `document`, not `{text}`"
            ))
        })?,
    };
    Ok(Json(exec::create_collection_with_options(
        &state,
        &auth,
        &db,
        &body.name,
        validator,
        policy,
        body.append_only,
    )?))
}

async fn drop_collection(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(exec::drop_collection(&state, &auth, &db, &coll)?))
}

async fn drop_database(
    State(state): State<SharedState>,
    auth: Auth,
    Path(db): Path<String>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(exec::drop_database(&state, &auth, &db)?))
}

// ---------------------------------------------------------------------------
// Documents
// ---------------------------------------------------------------------------

async fn insert_doc(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
    JsonBody(body): JsonBody<Value>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(exec::insert_async(&state, &auth, &db, &coll, body).await?))
}

/// Insert an array of documents in one commit.
///
/// A sibling of the other multi-document verbs rather than a child of `/docs`,
/// which is already the single-document path — `/docs/bulk` would shadow the
/// document whose `_id` is `"bulk"`.
async fn bulk_insert_docs(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
    // `JsonBody` rather than the `Result<Json<_>, JsonRejection>` this route
    // used to spell out: the envelope now comes from the extractor, so it is
    // not something eighteen other handlers can forget.
    JsonBody(documents): JsonBody<Vec<Value>>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(exec::insert_many_async(&state, &auth, &db, &coll, documents).await?))
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct FindRequest {
    #[serde(deserialize_with = "crate::json::non_null_field")]
    filter: Option<Value>,
    #[serde(deserialize_with = "crate::json::non_null_field")]
    sort: Option<Value>,
    #[serde(deserialize_with = "crate::json::non_null_field")]
    projection: Option<Value>,
    #[serde(deserialize_with = "crate::json::count_field")]
    limit: Option<usize>,
    #[serde(deserialize_with = "crate::json::count_field")]
    skip: Option<usize>,
    /// Report how the query was answered alongside the results.
    explain: bool,
    /// Resume after a previous page, using the `nextCursor` it returned.
    #[serde(deserialize_with = "crate::json::non_null_field")]
    cursor: Option<String>,
    /// Return each document's stamp in a parallel `stamps` array.
    stamps: bool,
    /// With `stamps`: write stamps, comma separated; a parallel `covers` array says, per
    /// document and stamp, whether this member's copy has seen the write.
    #[serde(deserialize_with = "crate::json::non_null_field")]
    covers: Option<String>,
}

impl From<FindRequest> for exec::FindParams {
    fn from(r: FindRequest) -> Self {
        exec::FindParams {
            filter: r.filter,
            sort: r.sort,
            projection: r.projection,
            limit: r.limit,
            skip: r.skip,
            explain: r.explain,
            cursor: r.cursor,
            stamps: r.stamps,
            covers: r.covers,
        }
    }
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct FindQuery {
    #[serde(deserialize_with = "crate::json::count_param")]
    limit: Option<usize>,
    #[serde(deserialize_with = "crate::json::count_param")]
    skip: Option<usize>,
}

async fn find_docs(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
    QueryParams(q): QueryParams<FindQuery>,
) -> Result<Response, ApiError> {
    let params = exec::FindParams { limit: q.limit, skip: q.skip, ..Default::default() };
    exec::find_response(&state, &auth, &db, &coll, params).await
}

async fn find_docs_post(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
    JsonBody(body): JsonBody<FindRequest>,
) -> Result<Response, ApiError> {
    exec::find_response(&state, &auth, &db, &coll, body.into()).await
}

async fn count_docs(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
    JsonBody(body): JsonBody<FindRequest>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(exec::count_async(&state, &auth, &db, &coll, body.into()).await?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AggregateRequest {
    pipeline: Value,
    /// Plan the pipeline and report the plan; run nothing (ADR-221). A
    /// non-boolean, `null` included, is refused as any wrong-typed field is.
    #[serde(default)]
    explain: bool,
}

async fn aggregate_docs(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
    JsonBody(body): JsonBody<AggregateRequest>,
) -> Result<Response, ApiError> {
    if body.explain {
        let plan = crate::explain::aggregate_explain(&state, &auth, &db, &coll, &body.pipeline)?;
        return Ok(Json(plan).into_response());
    }
    // The answer's bytes stay charged to the node's pool until the body has been sent
    // (ADR-269): the lease rides in the response body. The answer is written once, as the body
    // itself, and counted as it was written.
    let (answer, hold) = exec::aggregate_held(&state, &auth, &db, &coll, &body.pipeline).await?;
    aggregate_response(answer, hold)
}

/// A database-level pipeline: no collection, its source the `$documents` that begins it.
async fn aggregate_database(
    State(state): State<SharedState>,
    auth: Auth,
    Path(db): Path<String>,
    JsonBody(body): JsonBody<AggregateRequest>,
) -> Result<Response, ApiError> {
    if body.explain {
        let plan = crate::explain::database_explain(&state, &auth, &db, &body.pipeline)?;
        return Ok(Json(plan).into_response());
    }
    let (answer, hold) = exec::aggregate_database_held(&state, &auth, &db, &body.pipeline).await?;
    aggregate_response(answer, hold)
}

/// An aggregation's answer, its bytes held to the node's pool until the body has been sent.
fn aggregate_response(
    answer: exec::Answer,
    hold: kimmy_query::budget::Lease,
) -> Result<Response, ApiError> {
    // A pipeline that answers documents is already written, once, as the body; a sink's
    // counts are a small value, written here.
    let payload = match answer {
        exec::Answer::Body(chunked) => chunked,
        exec::Answer::Json(value) => crate::limits::ChunkedBody::from_vec(
            serde_json::to_vec(&value)
                .map_err(|e| ApiError::internal(format!("could not write the answer: {e}")))?,
        ),
    };
    let length = payload.len();
    let mut response = Response::new(axum::body::Body::new(crate::limits::HeldBody::from_chunks(
        payload.into_chunks(),
        hold,
    )));
    response.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static("application/json"),
    );
    // The body is sent in pieces; its length is known and said, not chunked.
    response.headers_mut().insert(axum::http::header::CONTENT_LENGTH, length.into());
    Ok(response)
}

// ---------------------------------------------------------------------------
// Webhooks
// ---------------------------------------------------------------------------

async fn register_webhook(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
    JsonBody(body): JsonBody<crate::webhooks::RegisterRequest>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(crate::webhooks::register(&state, &auth, &db, &coll, &body, &state.egress).await?))
}

async fn list_webhooks(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(crate::webhooks::list(&state, &auth, &db, &coll)?))
}

async fn update_webhook(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll, id)): Path<(String, String, String)>,
    JsonBody(body): JsonBody<crate::webhooks::UpdateRequest>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(crate::webhooks::update(&state, &auth, &db, &coll, &id, &body, &state.egress).await?))
}

async fn remove_webhook(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll, id)): Path<(String, String, String)>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(crate::webhooks::remove(&state, &auth, &db, &coll, &id)?))
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct GetDocQuery {
    /// Write stamps, comma separated: for each, whether this member's copy has seen it.
    covers: Option<String>,
}

async fn get_doc(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll, id)): Path<(String, String, String)>,
    QueryParams(q): QueryParams<GetDocQuery>,
) -> Result<impl IntoResponse, ApiError> {
    let asked = q.covers.as_deref().map(exec::parse_covers).transpose()?.unwrap_or_default();
    let (stamp, document, covers) = exec::get_doc_covering(&state, &auth, &db, &coll, &id, &asked)?;
    // The document's version as an entity tag (its stamp, and under `field` the etag), so a read by
    // id pairs with a conditional write by id without a `find`. The body stays the document exactly
    // as stored — a version is not one of its fields (ADR-084). `Kimmy-Covers` answers `covers`,
    // one `true` or `false` per stamp asked, in order, from the same record as the body.
    let mut headers = axum::http::HeaderMap::new();
    headers.insert(
        axum::http::header::ETAG,
        axum::http::HeaderValue::from_str(&format!("\"{stamp}\""))
            .map_err(|_| ApiError::bad_request("the version is not a header value"))?,
    );
    if q.covers.is_some() {
        let answer = covers.iter().map(bool::to_string).collect::<Vec<_>>().join(",");
        headers.insert(
            axum::http::HeaderName::from_static("kimmy-covers"),
            axum::http::HeaderValue::from_str(&answer)
                .map_err(|_| ApiError::bad_request("covers is not a header value"))?,
        );
    }
    Ok((headers, Json(document)))
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct ReplaceQuery {
    upsert: bool,
    /// Replace only if the document is at this stamp.
    if_stamp: Option<String>,
}

async fn replace_doc(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll, id)): Path<(String, String, String)>,
    QueryParams(q): QueryParams<ReplaceQuery>,
    JsonBody(body): JsonBody<Value>,
) -> Result<Json<Value>, ApiError> {
    let params = exec::ReplaceParams { upsert: q.upsert, if_stamp: q.if_stamp };
    Ok(Json(exec::replace(&state, &auth, &db, &coll, &id, &body, params)?))
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct DeleteQuery {
    /// Delete only if the document is at this stamp.
    if_stamp: Option<String>,
}

async fn delete_doc(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll, id)): Path<(String, String, String)>,
    QueryParams(q): QueryParams<DeleteQuery>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(exec::delete_by_id(&state, &auth, &db, &coll, &id, q.if_stamp.as_deref())?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FindAndModifyRequest {
    #[serde(default, deserialize_with = "crate::json::non_null_field")]
    filter: Option<Value>,
    /// Chooses which document when several match. Without it the choice is the
    /// scan's own order, which is unspecified.
    #[serde(default, deserialize_with = "crate::json::non_null_field")]
    sort: Option<Value>,
    /// Operators, or a whole replacement document.
    #[serde(default, deserialize_with = "crate::json::non_null_field")]
    update: Option<Value>,
    #[serde(default)]
    remove: bool,
    #[serde(default)]
    upsert: bool,
    /// `"before"` (default) or `"after"`.
    #[serde(default, rename = "returnDocument", deserialize_with = "crate::json::non_null_field")]
    return_document: Option<String>,
    #[serde(default, deserialize_with = "crate::json::non_null_field")]
    projection: Option<Value>,
    /// Write only if the chosen document is at this stamp.
    #[serde(default, deserialize_with = "crate::json::non_null_field")]
    if_stamp: Option<String>,
    /// Which array elements the update's `$[<identifier>]` segments address.
    #[serde(default, rename = "arrayFilters")]
    array_filters: Vec<Value>,
}

async fn find_and_modify(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
    JsonBody(body): JsonBody<FindAndModifyRequest>,
) -> Result<Json<Value>, ApiError> {
    let return_document = match body.return_document.as_deref() {
        None | Some("before") => exec::ReturnDocument::Before,
        Some("after") => exec::ReturnDocument::After,
        Some(other) => {
            return Err(ApiError::bad_request(format!(
                "unknown returnDocument {other:?}: expected \"before\" or \"after\""
            )));
        }
    };

    let spec = exec::FindAndModifySpec {
        filter: body.filter,
        sort: body.sort,
        update: body.update,
        remove: body.remove,
        upsert: body.upsert,
        return_document,
        projection: body.projection,
        if_stamp: body.if_stamp,
        array_filters: body.array_filters,
    };
    Ok(Json(exec::find_and_modify(&state, &auth, &db, &coll, spec)?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateRequest {
    #[serde(default, deserialize_with = "crate::json::non_null_field")]
    filter: Option<Value>,
    update: Value,
    #[serde(default)]
    multi: bool,
    /// Report how the targets were found, as `find` does.
    #[serde(default)]
    explain: bool,
    /// Write only if the matched document is at this stamp.
    #[serde(default, deserialize_with = "crate::json::non_null_field")]
    if_stamp: Option<String>,
    /// Which array elements the update's `$[<identifier>]` segments address.
    #[serde(default, rename = "arrayFilters")]
    array_filters: Vec<Value>,
}

async fn update_docs(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
    JsonBody(body): JsonBody<UpdateRequest>,
) -> Result<Json<Value>, ApiError> {
    let params = exec::WriteParams {
        filter: body.filter,
        multi: body.multi,
        explain: body.explain,
        if_stamp: body.if_stamp,
        array_filters: body.array_filters,
    };
    Ok(Json(exec::update(&state, &auth, &db, &coll, &body.update, params)?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeleteRequest {
    #[serde(default, deserialize_with = "crate::json::non_null_field")]
    filter: Option<Value>,
    #[serde(default)]
    multi: bool,
    /// Report how the targets were found, as `find` does.
    #[serde(default)]
    explain: bool,
    /// Delete only if the matched document is at this stamp.
    #[serde(default, deserialize_with = "crate::json::non_null_field")]
    if_stamp: Option<String>,
}

async fn delete_docs(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
    JsonBody(body): JsonBody<DeleteRequest>,
) -> Result<Json<Value>, ApiError> {
    let params = exec::WriteParams {
        filter: body.filter,
        multi: body.multi,
        explain: body.explain,
        if_stamp: body.if_stamp,
        array_filters: Vec::new(),
    };
    Ok(Json(exec::delete(&state, &auth, &db, &coll, params)?))
}

// ---------------------------------------------------------------------------
// Schema
// ---------------------------------------------------------------------------

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct DescribeQuery {
    sample: Option<usize>,
    /// Include one example value per field.
    examples: bool,
}

async fn describe_collection(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
    QueryParams(q): QueryParams<DescribeQuery>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(crate::schema::describe_collection(
        &state,
        &auth,
        &db,
        &coll,
        q.sample,
        q.examples,
        crate::schema::Surface::Http,
    )?))
}

// ---------------------------------------------------------------------------
// Indexes
// ---------------------------------------------------------------------------

/// One field of an index definition.
///
/// An *array* rather than a `{field: 1}` object, deliberately: field order
/// decides which queries a compound index can answer, and JSON object key
/// order is not something a client can rely on surviving serialization.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IndexFieldSpec {
    path: String,
    #[serde(default)]
    descending: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateIndexRequest {
    fields: Vec<IndexFieldSpec>,
    #[serde(default)]
    unique: bool,
    #[serde(default, deserialize_with = "crate::json::non_null_field")]
    name: Option<String>,
    /// `"local"` (default) or `"coordinated"`. See the storage docs — a
    /// coordinated unique constraint needs clustering and is refused until M4.
    #[serde(default, deserialize_with = "crate::json::non_null_field")]
    enforcement: Option<String>,
    /// Present makes this a TTL index: documents are deleted this many seconds
    /// after the single indexed date field.
    #[serde(
        default,
        rename = "expireAfterSeconds",
        deserialize_with = "crate::json::non_null_field"
    )]
    expire_after_seconds: Option<i64>,
    /// Present makes this a partial index: only matching documents are held,
    /// and the planner uses it only for queries provably contained by it.
    #[serde(
        default,
        rename = "partialFilterExpression",
        deserialize_with = "crate::json::non_null_field"
    )]
    partial_filter_expression: Option<Value>,
}

async fn create_index(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
    JsonBody(body): JsonBody<CreateIndexRequest>,
) -> Result<Json<Value>, ApiError> {
    let spec = exec::IndexSpec {
        fields: body
            .fields
            .into_iter()
            .map(|f| exec::IndexFieldSpec { path: f.path, descending: f.descending })
            .collect(),
        unique: body.unique,
        name: body.name,
        enforcement: body.enforcement,
        expire_after_seconds: body.expire_after_seconds,
        partial_filter_expression: body.partial_filter_expression,
    };
    Ok(Json(exec::create_index_confirmed(&state, &auth, &db, &coll, spec).await?))
}

async fn list_indexes(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(exec::list_indexes(&state, &auth, &db, &coll)?))
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct ViolationsQuery {
    /// Name the index to get its colliding groups rather than counts.
    index: Option<String>,
}

async fn list_violations(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
    QueryParams(q): QueryParams<ViolationsQuery>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(exec::violations(&state, &auth, &db, &coll, q.index.as_deref())?))
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct UnkeyedQuery {
    limit: Option<usize>,
    cursor: Option<String>,
}

/// `GET .../indexes/{name}/unkeyed`: the documents the index files unkeyed
/// and why, one page at a time (ADR-258).
async fn list_unkeyed(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll, name)): Path<(String, String, String)>,
    QueryParams(q): QueryParams<UnkeyedQuery>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(exec::unkeyed_documents(
        &state,
        &auth,
        &db,
        &coll,
        &name,
        q.limit,
        q.cursor.as_deref(),
    )?))
}

async fn drop_index(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll, name)): Path<(String, String, String)>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(exec::drop_index_confirmed(&state, &auth, &db, &coll, &name).await?))
}

async fn list_durable_cursors(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(crate::durable_cursors::list(&state, &auth, &db, &coll)?))
}

async fn get_durable_cursor(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll, name)): Path<(String, String, String)>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(crate::durable_cursors::get(&state, &auth, &db, &coll, &name)?))
}

async fn put_durable_cursor(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll, name)): Path<(String, String, String)>,
    JsonBody(body): JsonBody<crate::durable_cursors::PutCursorRequest>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(crate::durable_cursors::put(&state, &auth, &db, &coll, &name, &body)?))
}

async fn delete_durable_cursor(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll, name)): Path<(String, String, String)>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(crate::durable_cursors::delete(&state, &auth, &db, &coll, &name)?))
}

// What this file's registrations are checked against lives in
// `tests/openapi.rs`: that every route here appears in `docs/openapi.yaml`,
// that every operation the specification describes is registered here, and
// that every route also appears in the prose reference — one scanner for all
// three. The check that used to sit in this module matched `.route("` at the
// start of a line, which silently skipped the registrations rustfmt breaks
// across lines.

#[cfg(test)]
mod tests {
    use axum::Router;
    use axum::body::Body;
    use axum::http::Request;
    use axum::routing::{get, post};
    use tower::ServiceExt;

    use super::*;

    /// A panic in the spill is the generic `500`: the panic's own text, which
    /// can name a path or an internal, is logged and not sent (ADR-170).
    #[tokio::test]
    async fn a_panicking_backup_task_does_not_send_its_panic_text() {
        let joined = tokio::task::spawn_blocking(|| {
            panic!("panic-text-for-the-log /var/lib/kimmy/kimmy.redb");
        })
        .await;
        let response = backup_task_failed(joined.unwrap_err()).into_response();
        assert_eq!(response.status(), axum::http::StatusCode::INTERNAL_SERVER_ERROR);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let text = String::from_utf8_lossy(&body);
        assert!(text.contains("internal"), "still the documented envelope: {text}");
        assert!(!text.contains("panic-text-for-the-log"), "{text}");
        assert!(!text.contains("/var/lib"), "{text}");
    }

    /// The REST table's shape in miniature: one route the table opens, one it
    /// does not, under the same layer `routes` applies.
    ///
    /// The paths are real registered routes on purpose: the scanner in
    /// `tests/openapi.rs` reads every `.route(` literal in this file, this
    /// module included, and an invented path here would be reported as a
    /// route the specification does not describe.
    fn guarded() -> Router {
        Router::new()
            .route("/v1/db/{db}/coll/{coll}/docs", get(|| async { "listed" }))
            .route("/v1/db/{db}/coll/{coll}/find", post(|| async { "found" }))
            .layer(axum::middleware::from_fn(refuse_unread_query_string))
    }

    async fn send(method: &str, uri: &str) -> (u16, Value) {
        let request = Request::builder().method(method).uri(uri).body(Body::empty()).unwrap();
        let response = guarded().oneshot(request).await.unwrap();
        let status = response.status().as_u16();
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 16).await.unwrap();
        (status, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
    }

    #[tokio::test]
    async fn a_query_string_on_a_route_outside_the_table_is_refused_by_name() {
        let (status, body) = send("POST", "/v1/db/shop/coll/orders/find?bogus=1&limit=2").await;
        assert_eq!(status, 400, "{body}");
        assert_eq!(body["error"], "bad_request");
        assert_eq!(body["retry"], "no");
        let message = body["message"].as_str().unwrap();
        assert!(message.contains("`bogus`"), "the first parameter is named: {message}");
        assert!(message.contains("takes none"), "and the route is said to take none: {message}");
    }

    #[tokio::test]
    async fn a_route_the_table_opens_reads_its_own_query_string() {
        let (status, _) = send("GET", "/v1/db/shop/coll/orders/docs?limit=2").await;
        assert_eq!(status, 200);
        // Opened for its handler to judge, not for this layer to: a parameter
        // the handler does not define is `QueryParams`'s refusal, not ours.
        let (status, _) = send("GET", "/v1/db/shop/coll/orders/docs?limt=2").await;
        assert_eq!(status, 200, "the layer defers to the handler on an opened route");
    }

    #[tokio::test]
    async fn a_bare_question_mark_is_not_a_query_string() {
        for uri in ["/v1/db/shop/coll/orders/find?", "/v1/db/shop/coll/orders/find?&&"] {
            let (status, body) = send("POST", uri).await;
            assert_eq!(status, 200, "{uri}: {body}");
        }
    }

    #[tokio::test]
    async fn a_parameter_without_a_value_is_still_a_parameter() {
        let (status, body) = send("POST", "/v1/db/shop/coll/orders/find?a").await;
        assert_eq!(status, 400, "{body}");
        assert!(body["message"].as_str().unwrap().contains("`a`"), "{body}");
    }

    #[tokio::test]
    async fn a_parameter_without_a_name_is_called_malformed_rather_than_named() {
        let (status, body) = send("POST", "/v1/db/shop/coll/orders/find?=1").await;
        assert_eq!(status, 400, "{body}");
        let message = body["message"].as_str().unwrap();
        assert!(message.contains("malformed"), "{message}");
        assert!(!message.contains("``"), "an empty name is not quoted: {message}");
    }

    #[tokio::test]
    async fn a_wrong_method_with_a_query_string_is_refused_for_the_query_string() {
        // The layer wraps the method router, whose own fallback is the 405,
        // so the query string is judged first. Without one the 405 stands.
        let (status, _) = send("PATCH", "/v1/db/shop/coll/orders/find?zz=1").await;
        assert_eq!(status, 400);
        let (status, _) = send("PATCH", "/v1/db/shop/coll/orders/find").await;
        assert_eq!(status, 405);
    }

    #[tokio::test]
    async fn the_named_parameter_is_percent_decoded() {
        let (_, body) = send("POST", "/v1/db/shop/coll/orders/find?if%5Fstamp+x=1").await;
        let message = body["message"].as_str().unwrap();
        assert!(message.contains("`if_stamp x`"), "{message}");
        // Malformed escapes are left as written rather than refused twice.
        let (_, body) = send("POST", "/v1/db/shop/coll/orders/find?a%zz=1").await;
        assert!(body["message"].as_str().unwrap().contains("`a%zz`"), "{body}");
    }

    #[tokio::test]
    async fn a_request_that_matched_no_route_is_left_to_the_fallback() {
        let (status, _) = send("GET", "/nowhere?zz=1").await;
        assert_eq!(status, 404);
    }
}
