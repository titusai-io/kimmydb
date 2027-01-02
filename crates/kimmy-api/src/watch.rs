//! The change-stream WebSocket endpoint.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use axum::Extension;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, State};
use axum::response::Response;
use kimmy_auth::{Action, Principal};
use kimmy_core::deadline::{self, Deadline};
use kimmy_core::{CollectionId, DocId, Hlc, ResumeToken};
use kimmy_query::budget::NoWait;
use kimmy_storage::{ChangeEvent, WatchOptions, WatchScope};
use serde::Deserialize;
use serde_json::{Value, json};
use tracing::{debug, warn};

use crate::error::ApiError;
use crate::event_filter::{EventFilter, EventTarget, WatchOperations, mark_not_evaluated};
use crate::filter_memory::Share;
use crate::json::{QueryParams, document_to_json};
use crate::limits::RequestLimits;
use crate::semantic::{
    BoundedSetCache, ResolvedSemantic, SEMANTIC_MATCH, SemanticInput, SemanticWatchGuard,
    VECTOR_CONFIG_CHANGED, VectorSetKey, decode_vector_entry, render_ws_semantic_match,
    score_chunks,
};
use crate::state::{Auth, SharedState};

/// How many consecutive filtered-out events trigger a `checkpoint` frame on a filtered
/// stream so the client's resume token advances past long skipped stretches without
/// polling any timer.
pub const CHECKPOINT_SKIP_INTERVAL: usize = 100;

/// Maximum elapsed time since the last delivered frame before the next skipped event
/// emits a `checkpoint` frame on a filtered stream (checked passively on event arrival).
const CHECKPOINT_SKIP_MAX_AGE: Duration = Duration::from_secs(60);

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct WatchQuery {
    /// Resume immediately after this token.
    pub resume_after: Option<String>,
    /// Replay from the beginning of the retained oplog.
    pub from_start: bool,
    /// Include the full post-image on every event.
    pub full_document: bool,
    /// Optional JSON-encoded filter predicate evaluated server-side.
    pub filter: Option<String>,
    /// Optional comma-separated list of operation names to deliver.
    pub operations: Option<String>,
    /// Optional JSON-encoded semantic subscription specification (`{ query | vector, minScore }`).
    /// Supported on collection-scoped watch only.
    pub semantic: Option<String>,
}

/// Active semantic subscription state held for the lifetime of one collection WebSocket watch.
struct SemanticWatchContext {
    db: String,
    coll: String,
    parent_meta: kimmy_storage::CollectionMeta,
    shadow_meta: kimmy_storage::CollectionMeta,
    semantic: ResolvedSemantic,
    opened_config_stamp: Option<kimmy_core::Stamp>,
    _guard: SemanticWatchGuard,
}

/// Buffered chunks of a historical vector set encountered during replay after the shadow
/// collection moved on to a newer embedding for the same document.
struct PendingHistorical {
    key: VectorSetKey,
    records: Vec<kimmy_core::VectorRecord>,
    token: ResumeToken,
    cluster_time: Hlc,
}

/// Query parameters for collection-scoped change streams (`/v1/db/{db}/coll/{coll}/watch`).
#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct CollectionWatchQuery {
    /// Resume immediately after this token. Mutually exclusive with `cursor_name`.
    pub resume_after: Option<String>,
    /// Named durable cursor in `__kimmy.__durable_cursors` to resume from if present.
    /// Mutually exclusive with `resume_after`.
    pub cursor_name: Option<String>,
    /// Replay from the beginning of the retained oplog (used when `cursor_name` does not exist yet).
    pub from_start: bool,
    /// Include the full post-image on every event.
    pub full_document: bool,
    /// Optional JSON-encoded filter predicate evaluated server-side.
    pub filter: Option<String>,
    /// Optional comma-separated list of operation names to deliver.
    pub operations: Option<String>,
    /// Optional JSON-encoded semantic subscription specification (`{ query | vector, minScore }`).
    /// Supported on collection-scoped watch only.
    pub semantic: Option<String>,
}

/// How an open change stream attaches namespace metadata and filters system collections.
enum StreamScope {
    /// A single collection stream (`/v1/db/{db}/coll/{coll}/watch`).
    Collection,
    /// A database-wide stream (`/v1/db/{db}/watch`).
    Database,
    /// A cluster-wide stream (`/v1/watch`). System-database events are delivered only
    /// when `principal` is authorized to watch them (ADR-079).
    Cluster { principal: Principal },
}

pub async fn watch_collection(
    State(state): State<SharedState>,
    Extension(limits): Extension<RequestLimits>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
    QueryParams(q): QueryParams<CollectionWatchQuery>,
    // Taken as a `Result` so a request that is not an upgrade is refused with
    // the same envelope as every other route. Left to axum it renders bare
    // text with no `error` code, which made this the one refusal a client
    // could not branch on.
    upgrade: Result<WebSocketUpgrade, axum::extract::ws::rejection::WebSocketUpgradeRejection>,
) -> Result<Response, ApiError> {
    let upgrade = upgrade?;
    // Authorize *before* upgrading. Once the socket is open the client has a
    // connection it can hold, and refusing after the handshake is both harder
    // to report and easy to get wrong.
    auth.require(Action::Watch, &db, Some(&coll))?;
    if q.resume_after.is_some() && q.cursor_name.is_some() {
        return Err(ApiError::bad_request(
            "`resume_after` and `cursor_name` are mutually exclusive",
        ));
    }
    let filter = StreamFilter::parse(&state, q.filter.as_deref(), limits)?;
    let mut operations = match &q.operations {
        Some(raw) => Some(WatchOperations::parse_csv(raw)?),
        None => None,
    };
    let semantic_input = match &q.semantic {
        Some(raw) => {
            auth.require(Action::Search, &db, Some(&coll))?;
            match &operations {
                Some(ops) if !ops.contains(SEMANTIC_MATCH) => {
                    return Err(ApiError::bad_request(
                        "semantic parameter requires operations to include semanticMatch",
                    ));
                }
                None => {
                    operations = Some(WatchOperations::single(SEMANTIC_MATCH));
                }
                Some(_) => {}
            }
            Some(SemanticInput::from_json_str(raw)?)
        }
        None => {
            if operations.as_ref().is_some_and(|ops| ops.contains(SEMANTIC_MATCH)) {
                return Err(ApiError::bad_request(
                    "operations includes semanticMatch, which requires the semantic query parameter",
                ));
            }
            None
        }
    };
    let meta = crate::exec::collection_to_follow(&state, &db, &coll)?;

    let resume_after = match (&q.resume_after, &q.cursor_name) {
        (Some(raw), None) => Some(ResumeToken::decode_client(raw).map_err(|e| match e {
            kimmy_core::Error::MalformedResumeToken => ApiError::malformed_resume_token(raw),
            e => ApiError::from(e),
        })?),
        (None, Some(name)) => {
            match crate::durable_cursors::resolve_for_watch(&state, &meta, &db, &coll, name)? {
                crate::durable_cursors::WatchCursorStart::Missing => None,
                crate::durable_cursors::WatchCursorStart::Resume(token) => Some(*token),
                crate::durable_cursors::WatchCursorStart::InvalidatedRewind { cursor_name } => {
                    return Ok(upgrade.on_upgrade(move |mut socket| async move {
                        let notice = json!({
                            "operationType": "invalidate",
                            "reason": "Rewound",
                            "readAgain": true,
                            "cursorName": cursor_name,
                        });
                        let _ = socket.send(Message::Text(notice.to_string().into())).await;
                        let _ = socket.send(Message::Close(None)).await;
                    }));
                }
            }
        }
        (None, None) => None,
        (Some(_), Some(_)) => unreachable!("checked above"),
    };

    let (scope, semantic_ctx) = if let Some(input) = semantic_input {
        // A configuration that only the newest state has is waited for, as a name is.
        let vec_config = match meta.vector.clone() {
            Some(config) => Some(config),
            None => {
                crate::vectors::shadow_to_follow(&state, &db, &coll)?;
                crate::exec::collection_to_follow(&state, &db, &coll)?.vector
            }
        };
        let Some(vec_config) = vec_config else {
            return Err(ApiError::bad_request(format!(
                "collection {coll:?} has no vector configuration; configure vectors before \
                 creating a semantic subscription"
            )));
        };
        if crate::vectors::shadow_to_follow(&state, &db, &coll)?.is_none() {
            return Err(ApiError::bad_request(format!(
                "collection {coll:?} has no vector shadow collection"
            )));
        }
        // Fast pre-check before awaiting external embedding providers so over-cap requests do not
        // amplify upstream embedding calls.
        crate::semantic::precheck_semantic_cap(&state, &db, &coll)?;
        let resolved = ResolvedSemantic::resolve(&state, &vec_config, input).await?;
        // Re-check live collection metadata after awaiting the embedding provider so a concurrent
        // `ConfigureVectors` or `DELETE /vector` during `.await` cannot open a silent stale stream.
        let fresh_meta = crate::exec::collection_to_follow(&state, &db, &coll)?;
        if fresh_meta.vector.as_ref().map(kimmy_core::VectorConfig::fingerprint)
            != Some(resolved.config_fingerprint)
        {
            return Err(ApiError::bad_request(format!(
                "vector configuration on collection {coll:?} changed while opening semantic \
                 subscription; retry with the current configuration"
            )));
        }
        let Some(fresh_shadow) = crate::vectors::shadow_to_follow(&state, &db, &coll)? else {
            return Err(ApiError::bad_request(format!(
                "collection {coll:?} has no vector shadow collection"
            )));
        };
        let guard = crate::semantic::acquire_ws_slot(&state, &db, &coll).await?;
        let opened_config_stamp = fresh_meta.vector_changed;
        let scope = WatchScope::CollectionWithVectors {
            collection: fresh_meta.id,
            shadow: fresh_shadow.id,
        };
        let ctx = SemanticWatchContext {
            db,
            coll,
            parent_meta: fresh_meta,
            shadow_meta: fresh_shadow,
            semantic: resolved,
            opened_config_stamp,
            _guard: guard,
        };
        (scope, Some(ctx))
    } else {
        (WatchScope::Collection(meta.id), None)
    };

    open_watch_with(
        state,
        upgrade,
        scope,
        resume_after,
        q.from_start,
        q.full_document,
        StreamScope::Collection,
        filter,
        operations,
        semantic_ctx,
    )
}

pub async fn watch_database(
    State(state): State<SharedState>,
    Extension(limits): Extension<RequestLimits>,
    auth: Auth,
    Path(db): Path<String>,
    QueryParams(q): QueryParams<WatchQuery>,
    upgrade: Result<WebSocketUpgrade, axum::extract::ws::rejection::WebSocketUpgradeRejection>,
) -> Result<Response, ApiError> {
    let upgrade = upgrade?;
    // Database-wide watch requires a grant covering `db.*` (`collection: None` in RBAC),
    // and `__kimmy` never matches a wildcard (ADR-079).
    auth.require(Action::Watch, &db, None)?;
    let operations = match &q.operations {
        Some(raw) => Some(WatchOperations::parse_csv(raw)?),
        None => None,
    };
    if q.semantic.is_some() || operations.as_ref().is_some_and(|ops| ops.contains(SEMANTIC_MATCH)) {
        return Err(ApiError::bad_request(
            "semantic subscriptions are only supported at collection scope",
        ));
    }
    // A database that does not exist yet is not refused, deliberately: a stream opened before
    // the database is created delivers its first collection's writes once there are any.
    open_watch(
        state,
        limits,
        upgrade,
        WatchScope::Database(db),
        q,
        StreamScope::Database,
        operations,
        None,
    )
}

pub async fn watch_cluster(
    State(state): State<SharedState>,
    Extension(limits): Extension<RequestLimits>,
    auth: Auth,
    QueryParams(q): QueryParams<WatchQuery>,
    upgrade: Result<WebSocketUpgrade, axum::extract::ws::rejection::WebSocketUpgradeRejection>,
) -> Result<Response, ApiError> {
    let upgrade = upgrade?;
    // Cluster-wide watch requires `watch` over `*.*` (or `admin`). Events from the
    // system database (`__kimmy`) are additionally gated per ADR-079 inside `pump`.
    auth.require(Action::Watch, "*", None)?;
    let operations = match &q.operations {
        Some(raw) => Some(WatchOperations::parse_csv(raw)?),
        None => None,
    };
    if q.semantic.is_some() || operations.as_ref().is_some_and(|ops| ops.contains(SEMANTIC_MATCH)) {
        return Err(ApiError::bad_request(
            "semantic subscriptions are only supported at collection scope",
        ));
    }
    open_watch(
        state,
        limits,
        upgrade,
        WatchScope::Cluster,
        q,
        StreamScope::Cluster { principal: auth.principal().clone() },
        operations,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn open_watch(
    state: SharedState,
    limits: RequestLimits,
    upgrade: WebSocketUpgrade,
    scope: WatchScope,
    q: WatchQuery,
    stream_scope: StreamScope,
    operations: Option<WatchOperations>,
    semantic: Option<SemanticWatchContext>,
) -> Result<Response, ApiError> {
    let filter = StreamFilter::parse(&state, q.filter.as_deref(), limits)?;
    let resume_after = match &q.resume_after {
        Some(raw) => Some(ResumeToken::decode_client(raw).map_err(|e| match e {
            kimmy_core::Error::MalformedResumeToken => ApiError::malformed_resume_token(raw),
            e => ApiError::from(e),
        })?),
        None => None,
    };
    open_watch_with(
        state,
        upgrade,
        scope,
        resume_after,
        q.from_start,
        q.full_document,
        stream_scope,
        filter,
        operations,
        semantic,
    )
}

#[allow(clippy::too_many_arguments)]
fn open_watch_with(
    state: SharedState,
    upgrade: WebSocketUpgrade,
    scope: WatchScope,
    resume_after: Option<ResumeToken>,
    from_start: bool,
    full_document: bool,
    stream_scope: StreamScope,
    filter: Option<StreamFilter>,
    operations: Option<WatchOperations>,
    semantic: Option<SemanticWatchContext>,
) -> Result<Response, ApiError> {
    let options = WatchOptions {
        resume_after,
        start_at: from_start.then_some(Hlc::ZERO),
        ..Default::default()
    };

    // Opening the stream here rather than inside the upgrade callback means an
    // expired resume token is reported as a 410 rather than as an immediate,
    // unexplained socket close.
    let mut stream = state.engine.watch(scope, options).map_err(|e| {
        // "Not yet" names the members it waits for, and whether this member's list has each: a client is
        // told whom it waits for, and an operator can see that one is down. The member itself counts as listed.
        if let kimmy_storage::StorageError::Core(kimmy_core::Error::ResumeNotYet { behind }) = &e {
            let me = state.engine.node_id();
            let listed = state.members().map(|members| members.node_ids());
            return ApiError::resume_not_yet(
                behind,
                |node| listed.as_ref().map(|peers| node == me || peers.contains(&node)),
                e.to_string(),
            );
        }
        ApiError::from(e)
    })?;

    // The pump's task is not waited for at the stop: after its storage step,
    // `ChangeStream::next`'s read, it receives and sends and never polls a
    // timer, so none can outlive the runtime's shutdown (0.40.2).
    let turn = stream.keep_turns();
    Ok(upgrade.on_upgrade(move |socket| {
        // An event is read, rendered and sent in the turn of its stream, which ends when the client is waited for.
        turn.during(pump(
            socket,
            state,
            stream,
            full_document,
            stream_scope,
            filter,
            operations,
            semantic,
        ))
    }))
}

#[allow(clippy::too_many_arguments)]
async fn pump(
    mut socket: WebSocket,
    state: SharedState,
    mut stream: kimmy_storage::ChangeStream,
    full_document: bool,
    stream_scope: StreamScope,
    filter: Option<StreamFilter>,
    operations: Option<WatchOperations>,
    semantic: Option<SemanticWatchContext>,
) {
    let mut namespaces: HashMap<CollectionId, (String, String)> = HashMap::new();
    let mut skipped_since_send = 0usize;
    let mut last_sent = Instant::now();
    let mut emitted_sets = BoundedSetCache::default();
    let mut pending_historical: Option<PendingHistorical> = None;
    // Woken when this member may have started refusing requests (ADR-202): a
    // stream that stayed open would go on delivering from a store that is now
    // known to be behind. No timer: the pump polls none (0.40.2).
    let mut gate = state.catch_up().map(|catch_up| catch_up.subscribe());
    // A receiver treats the value it subscribed at as seen, so a member that became
    // gated between the request's gate check and here would wake nothing: asked
    // once now, after subscribing, no change can fall between the two.
    if state.catch_up().is_some_and(|c| c.gated(std::time::Instant::now())) {
        close_catching_up(&mut socket).await;
        return;
    }
    // The same for a halt (D13 containment, ADR-274): a stream that stayed open on a halted host
    // would go on delivering from a store the rest of the cluster has moved past. The halt is a
    // watch the engine sets, so the pump is woken without a timer, and it looks once after
    // subscribing for the same reason as above.
    let mut halt = state.engine.halt_watch();
    if *halt.borrow_and_update() {
        close_halted(&mut socket).await;
        return;
    }
    // Re-check live `VectorConfig` once after `open_watch` / upgrade so a concurrent change that
    // committed between the pre-upgrade check and `ChangeStream` open invalidates immediately
    // rather than leaving the stream waiting silently.
    if let Some(ctx) = semantic.as_ref()
        && vector_config_changed(&state, ctx)
    {
        let _ = send_vector_config_invalidate(&mut socket).await;
        return;
    }
    loop {
        // Whether the end of the log is of use: the chunks of one set that are gathered are all there then.
        let gathers = pending_historical.is_some();
        tokio::select! {
            biased;
            () = async {
                if halt.changed().await.is_err() {
                    std::future::pending::<()>().await;
                }
            } => {
                if *halt.borrow_and_update() {
                    close_halted(&mut socket).await;
                    break;
                }
            }
            () = async {
                match gate.as_mut() {
                    Some(gate) => {
                        let _ = gate.changed().await;
                    }
                    None => std::future::pending().await,
                }
            } => {
                if state.catch_up().is_some_and(|c| c.gated(std::time::Instant::now())) {
                    close_catching_up(&mut socket).await;
                    break;
                }
            }
            // Watch for the client going away, so a dropped connection does not
            // leave this task holding a stream forever.
            incoming = socket.recv() => {
                match incoming {
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Err(_)) => break,
                    Some(Ok(_)) => continue,
                }
            }
            event = async {
                if gathers {
                    stream.next_or_end(&state.engine).await
                } else {
                    stream.next(&state.engine).await.map(Some)
                }
            } => {
                let Some(event) = event else {
                    if let (Some(ctx), Some(pending)) = (semantic.as_ref(), pending_historical.take()) {
                        let _ = flush_pending_historical(
                            &mut socket,
                            &state,
                            ctx,
                            filter.as_ref(),
                            &mut emitted_sets,
                            &mut skipped_since_send,
                            &mut last_sent,
                            pending,
                        )
                        .await;
                    }
                    break;
                };
                let Some(event) = event else {
                    // The end of the log. Before it, that nothing comes says nothing of the set: a stream waits for its turn.
                    if let (Some(ctx), Some(pending)) = (semantic.as_ref(), pending_historical.take())
                        && !flush_pending_historical(
                            &mut socket,
                            &state,
                            ctx,
                            filter.as_ref(),
                            &mut emitted_sets,
                            &mut skipped_since_send,
                            &mut last_sent,
                            pending,
                        )
                        .await
                    {
                        break;
                    }
                    continue;
                };
                if let Some(ctx) = semantic.as_ref() {
                    match &event {
                        ChangeEvent::Change { entry, .. }
                            if entry.collection == ctx.parent_meta.id
                                && entry.kind == kimmy_core::OpKind::ConfigureVectors =>
                        {
                            if let Some(pending) = pending_historical.take()
                                && !flush_pending_historical(
                                    &mut socket,
                                    &state,
                                    ctx,
                                    filter.as_ref(),
                                    &mut emitted_sets,
                                    &mut skipped_since_send,
                                    &mut last_sent,
                                    pending,
                                )
                                .await
                            {
                                break;
                            }
                            if ctx.opened_config_stamp.is_none_or(|s| entry.stamp > s)
                                && vector_config_changed(&state, ctx)
                            {
                                let _ = send_vector_config_invalidate(&mut socket).await;
                                break;
                            }
                            continue;
                        }
                        ChangeEvent::Change { entry, token, .. }
                            if entry.collection == ctx.shadow_meta.id =>
                        {
                            if vector_config_changed(&state, ctx) {
                                let _ = send_vector_config_invalidate(&mut socket).await;
                                break;
                            }
                            let Some(record) = decode_vector_entry(entry) else {
                                if !record_skipped_or_checkpoint(
                                    &mut socket,
                                    token,
                                    entry.stamp.hlc,
                                    &mut skipped_since_send,
                                    &mut last_sent,
                                )
                                .await
                                {
                                    break;
                                }
                                continue;
                            };
                            let set_key = VectorSetKey::of(&record);
                            if emitted_sets.contains(&set_key) {
                                if !record_skipped_or_checkpoint(
                                    &mut socket,
                                    token,
                                    entry.stamp.hlc,
                                    &mut skipped_since_send,
                                    &mut last_sent,
                                )
                                .await
                                {
                                    break;
                                }
                                continue;
                            }
                            // Prefer the complete set stored in the shadow collection when it
                            // matches `(source_stamp, set)` so multi-chunk documents are scored
                            // across all chunks immediately without buffering.
                            let stored_same_set: Vec<kimmy_core::VectorRecord> = state
                                .engine
                                .flushed_vectors(&ctx.shadow_meta, &record.source)
                                .unwrap_or_default()
                                .into_iter()
                                .filter(|r| VectorSetKey::of(r) == set_key)
                                .collect();
                            if !stored_same_set.is_empty() {
                                if let Some(pending) = pending_historical.take()
                                    && !flush_pending_historical(
                                        &mut socket,
                                        &state,
                                        ctx,
                                        filter.as_ref(),
                                        &mut emitted_sets,
                                        &mut skipped_since_send,
                                        &mut last_sent,
                                        pending,
                                    )
                                    .await
                                {
                                    break;
                                }
                                let mut chunks = stored_same_set;
                                if !chunks.iter().any(|r| r.chunk == record.chunk) {
                                    chunks.push(record);
                                }
                                if !evaluate_and_emit_semantic(
                                    &mut socket,
                                    &state,
                                    ctx,
                                    filter.as_ref(),
                                    &mut emitted_sets,
                                    &mut skipped_since_send,
                                    &mut last_sent,
                                    &set_key,
                                    &chunks,
                                    token,
                                    entry.stamp.hlc,
                                    true,
                                )
                                .await
                                {
                                    break;
                                }
                            } else {
                                // Historical vector set already superseded in storage during
                                // replay: coalesce consecutive chunks of this set before scoring.
                                if let Some(existing) = pending_historical.as_mut()
                                    && existing.key == set_key
                                {
                                    if !existing.records.iter().any(|r| r.chunk == record.chunk) {
                                        existing.records.push(record);
                                    }
                                    existing.token = token.clone();
                                    existing.cluster_time = entry.stamp.hlc;
                                } else {
                                    if let Some(prev) = pending_historical.take()
                                        && !flush_pending_historical(
                                            &mut socket,
                                            &state,
                                            ctx,
                                            filter.as_ref(),
                                            &mut emitted_sets,
                                            &mut skipped_since_send,
                                            &mut last_sent,
                                            prev,
                                        )
                                        .await
                                    {
                                        break;
                                    }
                                    pending_historical = Some(PendingHistorical {
                                        key: set_key,
                                        records: vec![record],
                                        token: token.clone(),
                                        cluster_time: entry.stamp.hlc,
                                    });
                                }
                            }
                            continue;
                        }
                        ChangeEvent::Invalidate { .. } => {
                            if let Some(pending) = pending_historical.take()
                                && !flush_pending_historical(
                                    &mut socket,
                                    &state,
                                    ctx,
                                    filter.as_ref(),
                                    &mut emitted_sets,
                                    &mut skipped_since_send,
                                    &mut last_sent,
                                    pending,
                                )
                                .await
                            {
                                break;
                            }
                        }
                        // Non-shadow parent writes are NOT flushed here: if they are filtered out
                        // (e.g. `operations=semanticMatch`), leaving `pending_historical` intact
                        // avoids splitting a superseded multi-chunk document during replay. If a
                        // parent event passes filtering and is about to be sent, `pending_historical`
                        // is flushed right before sending it below.
                        _ => {}
                    }
                }
                // Name the collection on the scopes that span several, before rendering, and
                // enforce ADR-079 system-database isolation on the cluster scope.
                let namespace = match (&stream_scope, &event) {
                    (StreamScope::Collection, _) | (_, ChangeEvent::Invalidate { .. }) => None,
                    // A write lost to a swap names its collection itself: its identity is buried by the time it is told, so
                    // no register read could name it.
                    (StreamScope::Database, ChangeEvent::Change { entry, .. })
                        if entry.kind == kimmy_core::OpKind::OutReplaced =>
                    {
                        match crate::out_replaced_event::names_of(entry) {
                            Some((db, name)) => Some((db, Some(name))),
                            None => continue,
                        }
                    }
                    (StreamScope::Cluster { principal }, ChangeEvent::Change { entry, .. })
                        if entry.kind == kimmy_core::OpKind::OutReplaced =>
                    {
                        match crate::out_replaced_event::names_of(entry) {
                            Some((db, name)) => {
                                // The system database cannot be the database of a lost write: a swap needs a stage, and creating
                                // a stage validates the database's name, which refuses the `__` prefix, so no loss record names it.
                                // The check is the one the document arm below makes, kept so that a record that ever did would not
                                // leave the principal's scope.
                                if db == kimmy_auth::SYSTEM_DB
                                    && !principal.can(Action::Watch, &db, Some(&name))
                                {
                                    continue;
                                }
                                Some((db, Some(name)))
                            }
                            None => continue,
                        }
                    }
                    // A member-local observation that a replacing `$out` binding became visible on
                    // this member names its logical collection itself.
                    (StreamScope::Database, ChangeEvent::Change { entry, .. })
                        if entry.kind == kimmy_core::OpKind::CollectionReplaced =>
                    {
                        match collection_replaced_detail(entry) {
                            Some(detail) => Some((detail.db, Some(detail.name))),
                            None => continue,
                        }
                    }
                    (StreamScope::Cluster { principal }, ChangeEvent::Change { entry, .. })
                        if entry.kind == kimmy_core::OpKind::CollectionReplaced =>
                    {
                        match collection_replaced_detail(entry) {
                            Some(detail) => {
                                if detail.db == kimmy_auth::SYSTEM_DB
                                    && !principal.can(Action::Watch, &detail.db, Some(&detail.name))
                                {
                                    continue;
                                }
                                Some((detail.db, Some(detail.name)))
                            }
                            None => continue,
                        }
                    }
                    (StreamScope::Database, ChangeEvent::Change { entry, .. }) => {
                        match name_for_stream(&state.engine, &mut namespaces, entry.collection) {
                            Named::As(db, coll) => Some((db, Some(coll))),
                            // A collection no client can name now: storage attributes no
                            // dropped collection to a database either.
                            Named::Hidden | Named::Unknown => continue,
                        }
                    }
                    (StreamScope::Cluster { principal }, ChangeEvent::Change { entry, .. }) => {
                        match name_for_stream(&state.engine, &mut namespaces, entry.collection) {
                            Named::As(db, coll) => {
                                if db == kimmy_auth::SYSTEM_DB
                                    && !principal.can(Action::Watch, &db, Some(&coll))
                                {
                                    continue;
                                }
                                Some((db, Some(coll)))
                            }
                            Named::Hidden => continue,
                            // A collection this member cannot name (one dropped since, say) may be
                            // one of the system database's: it is shown only to a caller who may
                            // watch all of `__kimmy`, so that nothing of it reaches another
                            // caller whatever the lookup answers (ADR-079).
                            Named::Unknown => {
                                if !principal.can(Action::Watch, kimmy_auth::SYSTEM_DB, None) {
                                    continue;
                                }
                                None
                            }
                        }
                    }
                };
                let mut not_evaluated = false;
                if (operations.is_some() || filter.is_some())
                    && let ChangeEvent::Change { entry, token, shown, report } = &event
                {
                    let Some(classified) = classify_change(entry, shown.as_ref(), report.is_some())
                    else {
                        continue;
                    };
                    let op_ok = operations
                        .as_ref()
                        .is_none_or(|ops| ops.contains(classified.operation));
                    let filter_ok = op_ok
                        && match &filter {
                            None => true,
                            Some(filter) => {
                                let target = EventTarget {
                                    operation: classified.operation,
                                    doc_id: classified.doc_id.as_deref(),
                                    document: classified.document,
                                };
                                match filter.judge(&mut socket, &state, target).await {
                                    Judged::Is(matches) => matches,
                                    Judged::NotEvaluated => {
                                        not_evaluated = true;
                                        true
                                    }
                                    Judged::ClientLeft => break,
                                }
                            }
                        };
                    if !filter_ok {
                        skipped_since_send += 1;
                        if skipped_since_send >= CHECKPOINT_SKIP_INTERVAL
                            || last_sent.elapsed() >= CHECKPOINT_SKIP_MAX_AGE
                        {
                            let checkpoint = json!({
                                "operationType": "checkpoint",
                                "resumeToken": token.encode(),
                                "clusterTime": entry.stamp.hlc.to_string(),
                            });
                            if socket
                                .send(Message::Text(checkpoint.to_string().into()))
                                .await
                                .is_err()
                            {
                                break;
                            }
                            skipped_since_send = 0;
                            last_sent = Instant::now();
                        }
                        continue;
                    }
                }
                // A loss entry of this member's own is an event of its own kind: the stream read what it reports with it
                // and the render prints that.
                let rendered = match &event {
                    ChangeEvent::Change { entry, token, report: Some(report), .. }
                        if entry.kind.is_loss_record() =>
                    {
                        crate::conflict_event::render_reported(entry, token, report)
                    }
                    ChangeEvent::Change { entry, .. } if entry.kind.is_loss_record() => None,
                    // This member's own observation that a late write's record entered its state: an event of its own kind
                    ChangeEvent::Change { entry, token, .. }
                        if entry.kind == kimmy_core::OpKind::OutReplaced =>
                    {
                        crate::out_replaced_event::render(entry, token)
                    }
                    _ => render(&event, full_document && !not_evaluated),
                };
                let mut payload = match rendered {
                    Some(p) => p,
                    None => continue,
                };
                if not_evaluated {
                    mark_not_evaluated(&mut payload);
                }
                if let Some((db, coll)) = namespace {
                    payload["database"] = json!(db);
                    if let Some(coll) = coll {
                        payload["collection"] = json!(coll);
                    }
                }
                if let (Some(ctx), Some(pending)) = (semantic.as_ref(), pending_historical.take())
                    && !flush_pending_historical(
                        &mut socket,
                        &state,
                        ctx,
                        filter.as_ref(),
                        &mut emitted_sets,
                        &mut skipped_since_send,
                        &mut last_sent,
                        pending,
                    )
                    .await
                {
                    break;
                }
                let text = payload.to_string();
                let ends = matches!(event, ChangeEvent::Invalidate { .. });
                // The client takes the time it takes. Only what it is sent is held as long, and not the document that it was
                // made of, three times over (ADR-323).
                drop((event, payload));
                if socket.send(Message::Text(text.into())).await.is_err() || ends {
                    break;
                }
                skipped_since_send = 0;
                last_sent = Instant::now();
            }
        }
    }
    debug!("change stream socket closed");
}

fn vector_config_changed(state: &SharedState, ctx: &SemanticWatchContext) -> bool {
    match state.engine.flushed_resolve(&ctx.db, &ctx.coll) {
        Ok(resolved) => {
            resolved.meta.vector.as_ref().map(kimmy_core::VectorConfig::fingerprint)
                != Some(ctx.semantic.config_fingerprint)
        }
        Err(_) => false,
    }
}

async fn send_vector_config_invalidate(socket: &mut WebSocket) -> bool {
    let payload = json!({
        "operationType": "invalidate",
        "reason": VECTOR_CONFIG_CHANGED,
    });
    socket.send(Message::Text(payload.to_string().into())).await.is_ok()
}

async fn record_skipped_or_checkpoint(
    socket: &mut WebSocket,
    token: &ResumeToken,
    cluster_time: Hlc,
    skipped_since_send: &mut usize,
    last_sent: &mut Instant,
) -> bool {
    *skipped_since_send += 1;
    if *skipped_since_send >= CHECKPOINT_SKIP_INTERVAL
        || last_sent.elapsed() >= CHECKPOINT_SKIP_MAX_AGE
    {
        let checkpoint = json!({
            "operationType": "checkpoint",
            "resumeToken": token.encode(),
            "clusterTime": cluster_time.to_string(),
        });
        if socket.send(Message::Text(checkpoint.to_string().into())).await.is_err() {
            return false;
        }
        *skipped_since_send = 0;
        *last_sent = Instant::now();
    }
    true
}

#[allow(clippy::too_many_arguments)]
async fn flush_pending_historical(
    socket: &mut WebSocket,
    state: &SharedState,
    ctx: &SemanticWatchContext,
    filter: Option<&StreamFilter>,
    emitted_sets: &mut BoundedSetCache,
    skipped_since_send: &mut usize,
    last_sent: &mut Instant,
    pending: PendingHistorical,
) -> bool {
    evaluate_and_emit_semantic(
        socket,
        state,
        ctx,
        filter,
        emitted_sets,
        skipped_since_send,
        last_sent,
        &pending.key,
        &pending.records,
        &pending.token,
        pending.cluster_time,
        true,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn evaluate_and_emit_semantic(
    socket: &mut WebSocket,
    state: &SharedState,
    ctx: &SemanticWatchContext,
    filter: Option<&StreamFilter>,
    emitted_sets: &mut BoundedSetCache,
    skipped_since_send: &mut usize,
    last_sent: &mut Instant,
    set_key: &VectorSetKey,
    chunks: &[kimmy_core::VectorRecord],
    token: &ResumeToken,
    cluster_time: Hlc,
    complete_set: bool,
) -> bool {
    let Some(matched) = score_chunks(&ctx.semantic, chunks) else {
        if complete_set {
            emitted_sets.insert(set_key.clone());
        }
        return record_skipped_or_checkpoint(
            socket,
            token,
            cluster_time,
            skipped_since_send,
            last_sent,
        )
        .await;
    };
    let parent_doc = match state.engine.flushed_document(&ctx.parent_meta, &matched.source) {
        Ok(Some(doc)) => doc,
        _ => {
            return record_skipped_or_checkpoint(
                socket,
                token,
                cluster_time,
                skipped_since_send,
                last_sent,
            )
            .await;
        }
    };
    let judged = match filter {
        None => Judged::Is(true),
        Some(filter) => {
            let target = EventTarget {
                operation: SEMANTIC_MATCH,
                doc_id: Some(&matched.source),
                document: Some(&parent_doc),
            };
            filter.judge(socket, state, target).await
        }
    };
    if matches!(judged, Judged::ClientLeft) {
        return false;
    }
    if matches!(judged, Judged::Is(false)) {
        emitted_sets.insert(set_key.clone());
        return record_skipped_or_checkpoint(
            socket,
            token,
            cluster_time,
            skipped_since_send,
            last_sent,
        )
        .await;
    }
    emitted_sets.insert(set_key.clone());
    let mut payload =
        render_ws_semantic_match(&ctx.db, &ctx.coll, &matched, &parent_doc, token, cluster_time);
    if matches!(judged, Judged::NotEvaluated) {
        mark_not_evaluated(&mut payload);
    }
    if socket.send(Message::Text(payload.to_string().into())).await.is_err() {
        return false;
    }
    *skipped_since_send = 0;
    *last_sent = Instant::now();
    true
}

/// The filter of one stream, and how long it may take over one event.
struct StreamFilter {
    kept: Arc<KeptFilter>,
    /// What a request may take (`server.request_timeout_secs`): a `find` that asks the same of the
    /// same document has as long.
    time: Duration,
}

/// The filter, and what it takes of the node's memory until nobody has it: neither the stream nor
/// an evaluation that the stream left behind.
struct KeptFilter {
    filter: EventFilter,
    _share: Share,
}

/// What a filter says of an event.
#[derive(Clone, Copy)]
enum Judged {
    Is(bool),
    /// It took all the time or the memory there is for one evaluation: the event is sent and says
    /// so ([`mark_not_evaluated`]).
    NotEvaluated,
    /// The client went while the filter was being evaluated, which has been told to end.
    ClientLeft,
}

/// How long a filter is evaluated on the worker the stream is served by, which other requests need:
/// the time a loop may take between two looks at the clock. Nearly every filter is done in a
/// thousandth of it; one that is not begins again on a thread of its own.
const JUDGED_ON_THE_WORKER: Duration = kimmy_core::deadline::SLOW;

impl StreamFilter {
    fn parse(
        state: &SharedState,
        raw: Option<&str>,
        limits: RequestLimits,
    ) -> Result<Option<Self>, ApiError> {
        let Some(raw) = raw else { return Ok(None) };
        let filter = EventFilter::from_json_str(raw)?;
        let _share = state.filter_memory().take(&filter)?;
        let kept = Arc::new(KeptFilter { filter, _share });
        Ok(Some(StreamFilter { kept, time: limits.request_timeout }))
    }

    /// Whether the event matches. The client is listened to meanwhile.
    async fn judge(
        &self,
        socket: &mut WebSocket,
        state: &SharedState,
        target: EventTarget<'_>,
    ) -> Judged {
        let at_once = {
            let _deadline = Deadline::scope(Some(JUDGED_ON_THE_WORKER));
            let _memory = state.aggregate_memory().expressions().scope();
            let _no_wait = NoWait::now();
            self.kept.filter.matches_event(&target)
        };
        match at_once {
            Ok(matches) => return Judged::Is(matches),
            Err(kimmy_core::Error::DeadlineExceeded | kimmy_core::Error::MemoryBusy { .. }) => {}
            Err(err) => return not_evaluated(&target, &err),
        }
        // Dropped when the client leaves and when the stream ends, whichever way.
        let unwanted = SetOnDrop(Arc::new(AtomicBool::new(false)));
        let judged = tokio::select! {
            biased;
            judged = self.judge_apart(state, &target, Arc::clone(&unwanted.0)) => judged,
            () = client_leaves(socket) => return Judged::ClientLeft,
        };
        match judged {
            Ok(matches) => Judged::Is(matches),
            Err(err) => not_evaluated(&target, &err),
        }
    }

    /// The evaluation on a blocking thread, one of as many as walk collections at a time, until
    /// `unwanted` is set.
    async fn judge_apart(
        &self,
        state: &SharedState,
        target: &EventTarget<'_>,
        unwanted: Arc<AtomicBool>,
    ) -> kimmy_core::Result<bool> {
        let ended = |what: &str| kimmy_core::Error::Internal(what.to_string());
        let permit = Arc::clone(&state.walk_permits).acquire_owned().await;
        let permit = permit.map_err(|_| ended("the walks of this node are closed"))?;
        let (kept, time, state) = (Arc::clone(&self.kept), self.time, Arc::clone(state));
        let operation = target.operation.to_string();
        let (doc_id, document) = (target.doc_id.cloned(), target.document.cloned());
        // UNSUPERVISED: one event's evaluation, awaited by its stream -- a panic in it is an event that
        // was not evaluated, which the stream says.
        let evaluation = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let _deadline = Deadline::scope(Some(time));
            let _unwanted = deadline::end_when(unwanted);
            let _memory = state.aggregate_memory().expressions().scope();
            kept.filter.matches_event(&EventTarget {
                operation: &operation,
                doc_id: doc_id.as_ref(),
                document: document.as_ref(),
            })
        });
        evaluation.await.unwrap_or_else(|_| Err(ended("the evaluation of a filter ended")))
    }
}

/// Sets its flag when it is dropped.
struct SetOnDrop(Arc<AtomicBool>);

impl Drop for SetOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

fn not_evaluated(target: &EventTarget<'_>, err: &kimmy_core::Error) -> Judged {
    warn!(
        operation = target.operation,
        error = %err,
        "a change stream's filter could not be evaluated for an event; the event is sent without \
         its document"
    );
    Judged::NotEvaluated
}

/// Returns when the client has closed the stream or is gone.
async fn client_leaves(socket: &mut WebSocket) {
    loop {
        match socket.recv().await {
            Some(Ok(Message::Close(_))) | Some(Err(_)) | None => return,
            Some(Ok(_)) => {}
        }
    }
}

/// What a database- or cluster-scoped stream names an event's collection by.
enum Named {
    /// The database and the name a client uses for it.
    As(String, String),
    /// A hidden physical collection (a stage, or a recreated name's physical, ADR-272), or the
    /// vector collection of one, that is not the one its logical name serves: no client can name
    /// it, so it is not shown.
    Hidden,
    /// A collection this member cannot name (one dropped since, say).
    Unknown,
}

/// Name the collection `id` as a listing does (`Engine::list_logical_collections`): by its own
/// name, or for a hidden physical by the logical name, where the register makes it the physical
/// that name serves. A hidden physical's vector shadow (`<physical>.__vectors`) is named as its
/// parent is, and is the shadow of the logical name (`<logical>.__vectors`) where the parent is
/// served, as an ordinary collection's shadow is named by its own name; where the parent is not
/// served the shadow is hidden too. `cache` keeps each collection's database and physical name,
/// which never change; whether a hidden physical is served is asked at every event, because a
/// bind or a recreation can make it so, or end it, while the stream is open.
///
/// A collection met before, under a name a client uses, is named from `cache` and reads nothing;
/// any other id is named from the store, under `kimmy_storage::blocking`.
fn name_for_stream(
    engine: &kimmy_storage::Engine,
    cache: &mut HashMap<CollectionId, (String, String)>,
    id: CollectionId,
) -> Named {
    if let Some((db, physical)) = cache.get(&id)
        && !kimmy_core::is_hidden_name(physical)
    {
        return Named::As(db.clone(), physical.clone());
    }
    kimmy_storage::blocking(|| name_from_store(engine, cache, id))
}

/// [`name_for_stream`] for an id it has not met, or a hidden physical: the collection's
/// definition for the first, and the register for the second. Both are reads of
/// the store, of flushed state as the entry is (ADR-303): a drop or a swap that a crash could
/// take back hides no event it would leave. This is called only under `kimmy_storage::blocking`, which
/// `walks_leave_the_worker.rs` holds it to.
fn name_from_store(
    engine: &kimmy_storage::Engine,
    cache: &mut HashMap<CollectionId, (String, String)>,
    id: CollectionId,
) -> Named {
    let (db, physical) = match cache.get(&id) {
        Some(found) => found.clone(),
        None => {
            let Some(meta) = engine.flushed_collection_by_id(id).ok().flatten() else {
                return Named::Unknown;
            };
            cache.insert(id, (meta.db.clone(), meta.name.clone()));
            (meta.db, meta.name)
        }
    };
    if !kimmy_core::is_hidden_name(&physical) {
        return Named::As(db, physical);
    }
    let base_chain = kimmy_core::summary_meta::parent_chain(&physical);
    let root = base_chain.last().copied().unwrap_or(&physical);
    let logical = kimmy_core::swap::logical_of_stage(root)
        .or_else(|| kimmy_core::logical_of_recreation(root));
    match logical {
        Some(logical)
            if engine.flushed_resolve(&db, logical).is_ok_and(|served| served.physical == root) =>
        {
            let suffix = &physical[root.len()..];
            let named = format!("{logical}{suffix}");
            Named::As(db, named)
        }
        _ => Named::Hidden,
    }
}

/// Going away, and another member serves: the close a client reads as
/// `retry: elsewhere` (`catching_up`, ADR-202).
async fn close_catching_up(socket: &mut WebSocket) {
    close_going_away(socket, "catching_up").await;
}

/// Going away because this host is halted (D13 containment, ADR-274): a client reads `halted` as
/// it reads the error code of the same name, `retry: elsewhere`.
async fn close_halted(socket: &mut WebSocket) {
    close_going_away(socket, "halted").await;
}

async fn close_going_away(socket: &mut WebSocket, reason: &'static str) {
    let _ = socket
        .send(Message::Close(Some(axum::extract::ws::CloseFrame {
            code: 1001,
            reason: reason.into(),
        })))
        .await;
}

/// Render an event as the JSON a client sees.
fn render(event: &ChangeEvent, full_document: bool) -> Option<Value> {
    match event {
        ChangeEvent::Change { entry, token, .. } => {
            // Schema changes carry no document and would appear as malformed
            // document events. They are omitted rather than rendered, which is
            // what collection create/drop already did before schema changes
            // replicated — clients see data, not DDL.
            if !entry.kind.is_document() && !entry.kind.is_local_observation() {
                return None;
            }
            // This member's own telling that a swap's loss record entered its state (ADR-272, decision 8): rendered by `out_replaced_event`.
            if entry.kind == kimmy_core::OpKind::OutReplaced {
                return None;
            }
            // A replacing `$out` binding became visible on this member (ADR-272, decision 10):
            // non-terminal event delivered on database and cluster streams.
            if entry.kind == kimmy_core::OpKind::CollectionReplaced {
                let detail = collection_replaced_detail(entry)?;
                return Some(json!({
                    "operationType": "collectionReplaced",
                    "resumeToken": token.encode(),
                    "clusterTime": entry.stamp.hlc.to_string(),
                    "bindingStamp": crate::out_replaced_event::stamp_text(&detail.binding_stamp),
                }));
            }
            // A document an index could not key, filed unkeyed on this member
            // (ADR-258). The document is in the body: the entry names none.
            if entry.kind == kimmy_core::OpKind::UnkeyedDocument {
                let detail: Option<kimmy_core::UnkeyedDocumentDetail> =
                    entry.body.as_ref().and_then(|b| bson::deserialize_from_slice(b).ok());
                let detail = detail?;
                return Some(json!({
                    "operationType": "unkeyedDocument",
                    "resumeToken": token.encode(),
                    "clusterTime": entry.stamp.hlc.to_string(),
                    "index": detail.index,
                    "documentKey": { "_id": crate::json::bson_to_json(&detail.id.to_bson()) },
                    "reason": detail.reason,
                }));
            }
            // A violation is not a document change and has no documentKey; it
            // reports a constraint that a merge broke. See ADR-020.
            if entry.kind == kimmy_core::OpKind::UniqueViolation {
                let detail: Option<kimmy_core::UniqueViolationDetail> =
                    entry.body.as_ref().and_then(|b| bson::deserialize_from_slice(b).ok());
                let detail = detail?;
                return Some(json!({
                    "operationType": "uniqueViolation",
                    "resumeToken": token.encode(),
                    "clusterTime": entry.stamp.hlc.to_string(),
                    "index": detail.index,
                    "merged": crate::json::bson_to_json(&detail.merged.to_bson()),
                    "documentKeys": detail
                        .ids
                        .iter()
                        .map(|id| json!({ "_id": crate::json::bson_to_json(&id.to_bson()) }))
                        .collect::<Vec<_>>(),
                }));
            }
            // **What the event shows is the stream's** (S2): for a `field` document entry, made from what the
            // member holds when the entry was handed over; for an entry of a life that ended, its own name and no
            // document. Never built here from the entry.
            let shown = event.shown();
            let mut payload = json!({
                "operationType": shown.as_ref().map_or_else(|| operation_name(entry.kind), |shown| shown.operation),
                "resumeToken": token.encode(),
                "clusterTime": entry.stamp.hlc.to_string(),
            });
            if let Some(id) = &entry.doc_id {
                payload["documentKey"] = json!({
                    "_id": crate::json::bson_to_json(&id.to_bson())
                });
            }
            if full_document && let Some(doc) = shown.and_then(|shown| shown.document) {
                payload["fullDocument"] = document_to_json(&doc);
            }
            Some(payload)
        }
        // `as_str`, not `{:?}`. The reason is a value clients branch on, so it
        // needs a chosen representation rather than one inherited from a
        // derive that a rename would silently change (the mistake `NodeId` and
        // `CollectionId` each made at the cost of a replication outage).
        ChangeEvent::Invalidate { reason } => Some(json!({
            "operationType": "invalidate",
            "reason": reason.as_str(),
        })),
    }
}

fn operation_name(kind: kimmy_core::OpKind) -> &'static str {
    match kind {
        kimmy_core::OpKind::Insert => "insert",
        kimmy_core::OpKind::Update => "update",
        kimmy_core::OpKind::Replace => "replace",
        kimmy_core::OpKind::Delete => "delete",
        kimmy_core::OpKind::Collection => "collection",
        kimmy_core::OpKind::CreateCollection => "createCollection",
        kimmy_core::OpKind::DropCollection => "dropCollection",
        kimmy_core::OpKind::CreateIndex => "createIndex",
        kimmy_core::OpKind::DropIndex => "dropIndex",
        kimmy_core::OpKind::ConfigureVectors => "configureVectors",
        kimmy_core::OpKind::ConfigureSummaries => "configureSummaries",
        kimmy_core::OpKind::ConfigureValidator => "configureValidator",
        kimmy_core::OpKind::UniqueViolation => "uniqueViolation",
        kimmy_core::OpKind::UnkeyedDocument => "unkeyedDocument",
        kimmy_core::OpKind::LossRecord => "conflictResolved",
        kimmy_core::OpKind::BindCollection => "bindCollection",
        kimmy_core::OpKind::AbandonStage => "abandonStage",
        kimmy_core::OpKind::OutLossRecord => "outLossRecord",
        kimmy_core::OpKind::OutReplaced => "outReplaced",
        kimmy_core::OpKind::CollectionReplaced => "collectionReplaced",
    }
}

fn collection_replaced_detail(
    entry: &kimmy_core::OplogEntry,
) -> Option<kimmy_core::CollectionReplacedDetail> {
    if entry.kind != kimmy_core::OpKind::CollectionReplaced {
        return None;
    }
    bson::deserialize_from_slice(entry.body.as_deref()?).ok()
}

/// Filterable classification of a client-visible change event, extracted before JSON rendering.
struct Classified<'a> {
    operation: &'a str,
    doc_id: Option<Cow<'a, DocId>>,
    document: Option<&'a bson::Document>,
}

fn classify_change<'a>(
    entry: &'a kimmy_core::OplogEntry,
    shown: Option<&'a kimmy_storage::Shown>,
    has_report: bool,
) -> Option<Classified<'a>> {
    if entry.kind.is_loss_record() {
        return (has_report && crate::conflict_event::is_renderable(entry)).then(|| Classified {
            operation: "conflictResolved",
            doc_id: entry.doc_id.as_ref().map(Cow::Borrowed),
            document: None,
        });
    }
    if entry.kind == kimmy_core::OpKind::OutReplaced {
        return crate::out_replaced_event::is_renderable(entry).then(|| Classified {
            operation: "outReplaced",
            doc_id: entry.doc_id.as_ref().map(Cow::Borrowed),
            document: None,
        });
    }
    if entry.kind == kimmy_core::OpKind::CollectionReplaced {
        return collection_replaced_detail(entry).map(|_| Classified {
            operation: "collectionReplaced",
            doc_id: None,
            document: None,
        });
    }
    if entry.kind == kimmy_core::OpKind::UnkeyedDocument {
        let detail: kimmy_core::UnkeyedDocumentDetail =
            bson::deserialize_from_slice(entry.body.as_deref()?).ok()?;
        return Some(Classified {
            operation: "unkeyedDocument",
            doc_id: Some(Cow::Owned(detail.id)),
            document: None,
        });
    }
    if entry.kind == kimmy_core::OpKind::UniqueViolation {
        let _detail: kimmy_core::UniqueViolationDetail =
            bson::deserialize_from_slice(entry.body.as_deref()?).ok()?;
        return Some(Classified { operation: "uniqueViolation", doc_id: None, document: None });
    }
    if !entry.kind.is_document() {
        return None;
    }
    let operation = shown.map_or_else(|| operation_name(entry.kind), |s| s.operation);
    Some(Classified {
        operation,
        doc_id: entry.doc_id.as_ref().map(Cow::Borrowed),
        document: shown.and_then(|s| s.document.as_ref()),
    })
}

#[cfg(test)]
mod tests {
    use kimmy_core::Epoch;
    use std::sync::Arc;

    use kimmy_core::{DocId, NodeId, OpKind, OplogEntry, Stamp, UniqueViolationDetail};

    use super::*;

    fn binary(subtype: u8) -> DocId {
        DocId::Binary { subtype, bytes: vec![9; 16] }
    }

    fn rendered(entry: OplogEntry) -> Value {
        let token = ResumeToken::from_stamp(entry.stamp);
        render(
            &ChangeEvent::Change { entry: Arc::new(entry), token, shown: None, report: None },
            false,
        )
        .unwrap()
    }

    fn entry(kind: OpKind, id: DocId, body: Option<Vec<u8>>) -> OplogEntry {
        OplogEntry {
            stamp: Stamp::new(Hlc::new(5, 0), NodeId::generate(), Epoch::ZERO),
            kind,
            collection: kimmy_core::ids::CollectionId(1),
            doc_id: Some(id),
            body,
            meta: None,
        }
    }

    /// The `documentKey` of an event names the binary `_id` with its subtype,
    /// and two subtypes of one byte string render as two keys.
    #[test]
    fn a_document_key_carries_the_binary_subtype() {
        let generic = rendered(entry(OpKind::Insert, binary(0x00), None));
        let uuid = rendered(entry(OpKind::Insert, binary(0x04), None));
        assert_eq!(generic["documentKey"]["_id"]["$binary"]["subType"], "00", "{generic}");
        assert_eq!(uuid["documentKey"]["_id"]["$binary"]["subType"], "04", "{uuid}");
        assert_eq!(
            generic["documentKey"]["_id"]["$binary"]["base64"],
            uuid["documentKey"]["_id"]["$binary"]["base64"]
        );
    }

    /// A violation event's `documentKeys` and `merged` carry each holder's
    /// subtype.
    #[test]
    fn a_violation_names_its_binary_holders_with_their_subtypes() {
        let detail = UniqueViolationDetail {
            index: "email_1".into(),
            ids: vec![binary(0x00), binary(0x04)],
            merged: binary(0x04),
        };
        let body = bson::serialize_to_vec(&detail).unwrap();
        let event = rendered(entry(OpKind::UniqueViolation, binary(0x04), Some(body)));
        let keys = event["documentKeys"].as_array().unwrap();
        let subtypes: Vec<&Value> = keys.iter().map(|k| &k["_id"]["$binary"]["subType"]).collect();
        assert_eq!(subtypes, ["00", "04"], "{event}");
        assert_eq!(event["merged"]["$binary"]["subType"], "04", "{event}");
    }

    /// An `unkeyedDocument` event names the index, the document with its binary
    /// subtype, and why, and carries the usual token and time.
    #[test]
    fn an_unkeyed_event_names_the_index_the_document_and_the_reason() {
        let detail = kimmy_core::UnkeyedDocumentDetail {
            index: "tags_1_sizes_1".into(),
            id: binary(0x04),
            reason: "parallel_arrays".into(),
        };
        let body = bson::serialize_to_vec(&detail).unwrap();
        let mut unkeyed = entry(OpKind::UnkeyedDocument, binary(0x04), Some(body));
        unkeyed.doc_id = None;
        let event = rendered(unkeyed);
        assert_eq!(event["operationType"], "unkeyedDocument", "{event}");
        assert_eq!(event["index"], "tags_1_sizes_1", "{event}");
        assert_eq!(event["reason"], "parallel_arrays", "{event}");
        assert_eq!(event["documentKey"]["_id"]["$binary"]["subType"], "04", "{event}");
        assert!(event["resumeToken"].is_string() && event["clusterTime"].is_string(), "{event}");
    }

    /// A swap's entries (ADR-272) are no document change either, and a swap's loss record, which names a document, is
    /// not rendered as a `conflictResolved` (Q7's) or as anything else. This member's own observation that a record entered its
    /// state is told by an event of its own ([`crate::out_replaced_event`]), which the stream route renders and this one does not.
    #[test]
    fn a_swaps_entries_are_not_rendered() {
        let token =
            ResumeToken::from_stamp(Stamp::new(Hlc::new(5, 0), NodeId::generate(), Epoch::ZERO));
        for kind in [OpKind::BindCollection, OpKind::AbandonStage, OpKind::OutLossRecord] {
            let swap = entry(kind, DocId::Int64(1), Some(vec![1, 2, 3]));
            assert!(
                render(
                    &ChangeEvent::Change {
                        entry: Arc::new(swap),
                        token: token.clone(),
                        shown: None,
                        report: None
                    },
                    true
                )
                .is_none(),
                "{kind:?} is rendered as no event"
            );
        }
    }

    #[test]
    fn a_collection_replaced_event_carries_the_binding_stamp() {
        let binding_stamp = Stamp::new(Hlc::new(42, 3), NodeId::generate(), Epoch::ZERO);
        let detail = kimmy_core::CollectionReplacedDetail {
            db: "shop".into(),
            name: "orders".into(),
            binding_stamp,
        };
        let body = bson::serialize_to_vec(&detail).unwrap();
        let mut replaced = entry(OpKind::CollectionReplaced, DocId::Int64(0), Some(body));
        replaced.doc_id = None;
        let event = rendered(replaced);
        assert_eq!(event["operationType"], "collectionReplaced", "{event}");
        assert_eq!(
            event["bindingStamp"],
            crate::out_replaced_event::stamp_text(&binding_stamp),
            "{event}"
        );
        assert!(event["resumeToken"].is_string() && event["clusterTime"].is_string(), "{event}");
        assert!(event.get("documentKey").is_none(), "{event}");
    }

    /// A loss record is replicated history, not a change a client asked for: until the stream has an event for
    /// it, it is not rendered as an ordinary document change.
    #[test]
    fn a_loss_record_is_not_rendered_as_a_document_change() {
        let token =
            ResumeToken::from_stamp(Stamp::new(Hlc::new(5, 0), NodeId::generate(), Epoch::ZERO));
        let loss = entry(OpKind::LossRecord, DocId::Int64(1), Some(vec![1, 2, 3]));
        assert!(
            render(
                &ChangeEvent::Change { entry: Arc::new(loss), token, shown: None, report: None },
                true
            )
            .is_none(),
            "a loss record is not rendered as a document change"
        );
    }

    /// A database or cluster stream names an event's collection as long as it stands.
    #[test]
    fn a_collection_is_named_until_it_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(kimmy_storage::Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let orders = engine.create_collection("shop", "orders").unwrap();
        let named = name_for_stream(&engine, &mut HashMap::new(), orders.id);
        assert!(matches!(&named, Named::As(db, name) if db == "shop" && name == "orders"));
        engine.drop_collection("shop", "orders").unwrap();
        let named = name_for_stream(&engine, &mut HashMap::new(), orders.id);
        assert!(matches!(named, Named::Unknown), "nothing stands under it");
    }

    /// **Whatever follows the log asks the engine for flushed state, or is named here with why it need not** (ADR-303): a
    /// stream, a webhook's pass, a durable cursor. A guard on the source text, as
    /// `every_reader_of_the_log_is_flushed_or_named_here` is for the store: a call these files do not make today is a
    /// finding until it is put in a list.
    #[test]
    fn what_follows_the_log_asks_for_flushed_state_or_is_named_here() {
        const FLUSHED: &[&str] = &[
            "entries_after_arrival_bounded",
            "entries_for_delivery",
            "entries_for_delivery_bounded",
            "entries_for_delivery_passing",
            "flushed_collection_by_id",
            "flushed_document",
            "flushed_resolve",
            "flushed_vector_collection",
            "flushed_vectors",
            "for_each_flushed_doc_or_undecodable",
            "held_stamps_through",
            "is_an_expiry_outlived",
            "made_visible_at",
            "position_and_witnessed",
            "present_retention_pass",
            "resume_verdict",
            "shown_for_delivery",
            "watch",
            "webhook_collection_view",
            "webhook_standing_stages",
            "webhook_state_owed",
            "witnessed_vector",
            "arrival_of",
        ];
        // This member's own records of what it delivered: the progress of a subscription, a stored cursor. A record that a
        // crash takes back is of a delivery it then makes again. A subscription is not one: it is what a client asked for,
        // and a pass reads it by `for_each_flushed_doc_or_undecodable`, and here only whether it still stands.
        const OWN_RECORDS: &[&str] = &[
            "create_system_collection",
            "delete",
            "document_stamp",
            "for_each_doc",
            "for_each_doc_after",
            "get",
            "get_collection",
            "insert",
            "replace",
            "with_body",
            "write_batch",
        ];
        // Ahead of the flushed state, these refuse a token or have a receiver read again.
        const AHEAD_IS_SAFE: &[&str] = &["oplog_collected", "state_held"];
        // What a scrape counts, of the state as it stands.
        const FIGURES: &[&str] = &["for_each_body_or_unreadable"];
        // Requests about subscriptions, which ask of the state as it stands, as any request does. A registration reads the
        // collection, its removal time and the version vector for the seed that it writes, and its commit takes whatever
        // they told of to the disk with it. A change and a listing ask how long a stored registration is, for how much room
        // reading it needs (`stored_len`, `for_each_body`, `for_each_body_or_unreadable`), and a listing, a removal and the
        // counts read of it no more than they answer from or check (`for_each_body`, `with_body`). A record that does not
        // decode is removed by a write that reads it again under the writer (`delete_undecodable`).
        const REQUESTS: &[&str] = &[
            "create_collection",
            "delete_undecodable",
            "for_each_body",
            "for_each_body_or_unreadable",
            "removal_time",
            "stored_len",
            "version_vector",
            "with_body",
        ];
        // Of the process and not of the store.
        const NO_STATE: &[&str] = &[
            "as_ref",
            "halt_watch",
            "node_id",
            "origin",
            "rewind_origin",
            "too_large_with_its_state",
        ];

        for (file, source) in [
            ("watch.rs", include_str!("watch.rs")),
            ("dispatch.rs", include_str!("dispatch.rs")),
            ("durable_cursors.rs", include_str!("durable_cursors.rs")),
            ("webhooks.rs", include_str!("webhooks.rs")),
        ] {
            let requests = file == "webhooks.rs";
            let production = source.split("\nmod tests {").next().unwrap();
            let production = production.split("\npub(crate) mod tests {").next().unwrap();
            let code: String = production
                .lines()
                .filter(|line| !line.trim_start().starts_with("//"))
                .flat_map(|line| line.chars().filter(|c| !c.is_whitespace()))
                .collect();
            let mut asked = 0;
            for (at, _) in code.match_indices("engine.") {
                let rest = &code[at + "engine.".len()..];
                let end = rest.find(|c: char| !c.is_alphanumeric() && c != '_').unwrap();
                if !rest[end..].starts_with('(') {
                    continue;
                }
                asked += 1;
                let name = &rest[..end];
                assert!(
                    [FLUSHED, OWN_RECORDS, AHEAD_IS_SAFE, FIGURES, NO_STATE]
                        .iter()
                        .any(|list| list.contains(&name))
                        || (requests && REQUESTS.contains(&name)),
                    "{file} asks the engine for `{name}`: of flushed state, or why not?"
                );
            }
            assert!(asked > 5, "premise: {file} asks the engine, {asked}");
            assert!(
                requests || !code.contains("exec::collection("),
                "{file} resolves a name in the newest state"
            );
            // The one collection these files find by name in the newest state is their own.
            for (at, _) in code.match_indices("engine.get_collection(") {
                let of = &code[at + "engine.get_collection(".len()..];
                assert!(
                    of.starts_with("WEBHOOKS_DB") || of.starts_with("CURSORS_DB"),
                    "{file} finds a collection in the newest state: {}",
                    &of[..40.min(of.len())]
                );
            }
        }
    }
}
