//! HTTP and WebSocket API for KimmyDB.
//!
//! Documents cross this boundary as JSON, using MongoDB's Extended JSON v2
//! conventions for the types JSON cannot express. Everything below this layer
//! speaks BSON.
//!
//! Authorization is an extractor rather than middleware, so a route that needs
//! a principal takes one and a route that does not is visibly public.

#![allow(dead_code)]

pub mod audit;
mod backup;
pub mod dispatch;
pub mod durable_cursors;
/// The address policy for outbound requests, shared with the embedding
/// providers in `kimmy-vector` (ADR-115). Re-exported under the name the
/// webhook code has always used, with the one thing that is this crate's to
/// say: how a webhook refusal reads.
pub mod egress {
    pub use kimmy_egress::*;

    /// The wording of a refused webhook destination.
    pub const WEBHOOKS: Purpose = Purpose::new("webhooks", "webhooks.allowed_hosts");
}
pub mod conflict_event;
pub mod error;
pub mod event_filter;
pub mod exec;
pub mod expiry;
pub mod explain;
pub mod federation;
pub mod filter_memory;
pub mod json;
pub mod limits;
pub mod local_login;
pub mod metrics;
pub mod out_replaced_event;
pub mod ownership;
pub mod ratelimit;
pub mod request_memory;
pub mod roles;
pub mod routes;
pub mod schema;
#[cfg(test)]
mod second_dispatcher;
pub mod semantic;
pub mod sessions;
pub mod state;
pub mod summaries;
pub mod telemetry;
pub mod token_cache;
pub mod topology;
mod unread;
mod unsent;
pub mod users;
pub mod validator;
pub mod vectors;
pub mod version;
pub mod watch;
pub mod webhooks;
pub mod yielding;

use std::sync::Arc;

use axum::Router;
use kimmy_auth::{TokenIssuer, UserStore};
use kimmy_storage::Engine;
use kimmy_vector::IndexCache;

pub use audit::AuditMode;
pub use error::ApiError;
pub use federation::Federation;
pub use limits::{
    AggregateMemory, RequestLimits, RoomToSend, count_until_sent, hold_until_sent, room_for_large,
    room_to_send,
};
pub use local_login::LocalLogin;
pub use metrics::Metrics;
pub use ratelimit::{Limiter, RateLimit, RateLimits};
pub use request_memory::RequestMemory;
pub use sessions::Sessions;
pub use state::{AppState, DdlConfirmation, DdlConfirmer, SharedState};
pub use token_cache::VerifiedTokenCache;

/// Assemble the shared server state.
///
/// Separate from [`build`] because the MCP server mounts onto the same router
/// and must share *this* state — the same engine handle and the same vector
/// index cache. Handing it a second `AppState` would give the two edges
/// different caches and, worse, make it possible for them to differ in what
/// they consider authenticated.
pub fn state(
    engine: Arc<Engine>,
    tokens: TokenIssuer,
    insecure_no_auth: bool,
    limits: RateLimits,
) -> Result<SharedState, kimmy_auth::AuthError> {
    state_with_egress(
        engine,
        tokens,
        insecure_no_auth,
        limits,
        egress::EgressPolicy::public_only(egress::WEBHOOKS),
    )
}

/// As [`state`], with an egress policy for webhooks and the default policy
/// for embedding providers.
pub fn state_with_egress(
    engine: Arc<Engine>,
    tokens: TokenIssuer,
    insecure_no_auth: bool,
    limits: RateLimits,
    egress: egress::EgressPolicy,
) -> Result<SharedState, kimmy_auth::AuthError> {
    state_with_policies(
        engine,
        tokens,
        insecure_no_auth,
        limits,
        egress,
        kimmy_vector::ProviderPolicy::default(),
    )
}

/// As [`state`], with both outbound policies chosen: where a webhook may be
/// pointed, and what an embedding provider may be handed (ADR-115).
pub fn state_with_policies(
    engine: Arc<Engine>,
    tokens: TokenIssuer,
    insecure_no_auth: bool,
    limits: RateLimits,
    egress: egress::EgressPolicy,
    providers: kimmy_vector::ProviderPolicy,
) -> Result<SharedState, kimmy_auth::AuthError> {
    state_with_all_policies(
        engine,
        tokens,
        insecure_no_auth,
        limits,
        egress,
        providers,
        kimmy_summary::SummaryPolicy::default(),
    )
}

/// As [`state_with_policies`], with the summary provider policy also chosen (ADR-290).
pub fn state_with_all_policies(
    engine: Arc<Engine>,
    tokens: TokenIssuer,
    insecure_no_auth: bool,
    limits: RateLimits,
    egress: egress::EgressPolicy,
    providers: kimmy_vector::ProviderPolicy,
    summary_policy: kimmy_summary::SummaryPolicy,
) -> Result<SharedState, kimmy_auth::AuthError> {
    let users = UserStore::open(&engine)?;
    // Its own handle: the cache reads users on a miss, and threading the
    // state's copy back into itself is not expressible.
    let sessions = sessions::Sessions::new(UserStore::open(&engine)?);
    // Snapshots live beside the database file: the graph is state derived
    // from that file, so it belongs on the same volume, in the same backup
    // story (deliberately not *in* the backup — a restore rebuilds, which is
    // always correct), and dies with the same disk.
    let vectors = match engine.path().parent() {
        Some(dir) => IndexCache::with_snapshot_dir(dir.join("hnsw")),
        None => IndexCache::new(),
    };
    Ok(Arc::new(AppState {
        engine,
        users,
        tokens,
        vectors,
        insecure_no_auth,
        limits,
        metrics: Metrics::default(),
        egress,
        providers,
        summary_policy,
        sessions,
        token_cache: token_cache::VerifiedTokenCache::new(),
        members: std::sync::OnceLock::new(),
        ddl_confirm: std::sync::OnceLock::new(),
        catch_up: std::sync::OnceLock::new(),
        federation: std::sync::OnceLock::new(),
        stale_peers: Default::default(),
        webhook_waits: Default::default(),
        webhook_unreachable: Default::default(),
        webhook_drop_holds: Default::default(),
        webhook_read_again_places: Default::default(),
        local_login: std::sync::OnceLock::new(),
        expiry_off: std::sync::OnceLock::new(),
        summaries_off: std::sync::OnceLock::new(),
        summary_require_majority: std::sync::OnceLock::new(),
        expected_members: std::sync::OnceLock::new(),
        webhook_margin_warning: std::sync::OnceLock::new(),
        aggregate_memory: std::sync::OnceLock::new(),
        request_memory: std::sync::OnceLock::new(),
        filter_memory: std::sync::OnceLock::new(),
        webhook_filters_lock: tokio::sync::Mutex::new(()),
        page_memory: std::sync::OnceLock::new(),
        out_stage_budget: parking_lot::Mutex::new(None),
        max_semantic_subscriptions: std::sync::OnceLock::new(),
        semantic_watches: Default::default(),
        semantic_cap_lock: parking_lot::Mutex::new(()),
        walk_permits: Arc::new(tokio::sync::Semaphore::new(
            std::thread::available_parallelism().map(usize::from).unwrap_or(4).max(2),
        )),
    }))
}

/// Build the HTTP router for an existing state.
pub fn router(state: SharedState) -> Router {
    routes::router(state)
}

/// Build the HTTP router, merging routes served on the same listener.
///
/// Use this rather than `router(..).merge(..)` for anything sharing the
/// listener: merging afterwards leaves those routes outside the layer that
/// counts, times, traces and adds the `WWW-Authenticate` challenge. See
/// [`routes::router_with`].
pub fn router_with(state: SharedState, extra: Option<Router>) -> Router {
    routes::router_with(state, extra)
}

/// As [`router_with`], with the request deadline and body ceiling chosen
/// rather than defaulted (ADR-099). The daemon builds its router through this;
/// the other constructors take [`RequestLimits::default`], which is what the
/// server enforced before the settings existed.
pub fn router_with_limits(
    state: SharedState,
    extra: Option<Router>,
    limits: RequestLimits,
) -> Router {
    routes::router_with_limits(state, extra, limits)
}

/// Build the application router.
pub fn build(
    engine: Arc<Engine>,
    tokens: TokenIssuer,
    insecure_no_auth: bool,
    limits: RateLimits,
) -> Result<Router, kimmy_auth::AuthError> {
    Ok(routes::router(state(engine, tokens, insecure_no_auth, limits)?))
}
