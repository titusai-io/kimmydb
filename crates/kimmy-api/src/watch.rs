//! The change-stream WebSocket endpoint.

use std::collections::HashMap;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, State};
use axum::response::Response;
use kimmy_auth::{Action, Principal};
use kimmy_core::{CollectionId, Hlc, ResumeToken};
use kimmy_storage::{ChangeEvent, WatchOptions, WatchScope};
use serde::Deserialize;
use serde_json::{Value, json};
use tracing::debug;

use crate::error::ApiError;
use crate::json::{QueryParams, document_to_json};
use crate::state::{Auth, SharedState};

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct WatchQuery {
    /// Resume immediately after this token.
    pub resume_after: Option<String>,
    /// Replay from the beginning of the retained oplog.
    pub from_start: bool,
    /// Include the full post-image on every event.
    pub full_document: bool,
}

/// How an open change stream attaches namespace metadata and filters system collections.
enum StreamScope {
    /// A single collection stream (`/v1/db/{db}/coll/{coll}/watch`).
    Collection,
    /// A database-wide stream (`/v1/db/{db}/watch`).
    Database { db: String },
    /// A cluster-wide stream (`/v1/watch`). System-database events are delivered only
    /// when `principal` is authorized to watch them (ADR-079).
    Cluster { principal: Principal },
}

pub async fn watch_collection(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
    QueryParams(q): QueryParams<WatchQuery>,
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
    let meta = crate::exec::collection(&state, &db, &coll)?;
    open_watch(state, upgrade, WatchScope::Collection(meta.id), q, StreamScope::Collection)
}

pub async fn watch_database(
    State(state): State<SharedState>,
    auth: Auth,
    Path(db): Path<String>,
    QueryParams(q): QueryParams<WatchQuery>,
    upgrade: Result<WebSocketUpgrade, axum::extract::ws::rejection::WebSocketUpgradeRejection>,
) -> Result<Response, ApiError> {
    let upgrade = upgrade?;
    // Database-wide watch requires a grant covering `db.*` (`collection: None` in RBAC),
    // and `__kimmy` never matches a wildcard (ADR-079).
    auth.require(Action::Watch, &db, None)?;
    open_watch(state, upgrade, WatchScope::Database(db.clone()), q, StreamScope::Database { db })
}

pub async fn watch_cluster(
    State(state): State<SharedState>,
    auth: Auth,
    QueryParams(q): QueryParams<WatchQuery>,
    upgrade: Result<WebSocketUpgrade, axum::extract::ws::rejection::WebSocketUpgradeRejection>,
) -> Result<Response, ApiError> {
    let upgrade = upgrade?;
    // Cluster-wide watch requires `watch` over `*.*` (or `admin`). Events from the
    // system database (`__kimmy`) are additionally gated per ADR-079 inside `pump`.
    auth.require(Action::Watch, "*", None)?;
    open_watch(
        state,
        upgrade,
        WatchScope::Cluster,
        q,
        StreamScope::Cluster { principal: auth.principal().clone() },
    )
}

fn open_watch(
    state: SharedState,
    upgrade: WebSocketUpgrade,
    scope: WatchScope,
    q: WatchQuery,
    stream_scope: StreamScope,
) -> Result<Response, ApiError> {
    let options = WatchOptions {
        resume_after: match &q.resume_after {
            Some(raw) => Some(ResumeToken::decode_client(raw).map_err(|e| match e {
                kimmy_core::Error::MalformedResumeToken => ApiError::malformed_resume_token(raw),
                e => ApiError::from(e),
            })?),
            None => None,
        },
        start_at: q.from_start.then_some(Hlc::ZERO),
        ..Default::default()
    };

    // Opening the stream here rather than inside the upgrade callback means an
    // expired resume token is reported as a 410 rather than as an immediate,
    // unexplained socket close.
    let stream = state.engine.watch(scope, options).map_err(|e| {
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
    Ok(upgrade.on_upgrade(move |socket| pump(socket, state, stream, q.full_document, stream_scope)))
}

async fn pump(
    mut socket: WebSocket,
    state: SharedState,
    mut stream: kimmy_storage::ChangeStream,
    full_document: bool,
    stream_scope: StreamScope,
) {
    let mut namespaces: HashMap<CollectionId, (String, String)> = HashMap::new();
    let users_id = CollectionId::derive(kimmy_auth::SYSTEM_DB, kimmy_auth::USERS_COLLECTION);
    let roles_id = CollectionId::derive(kimmy_auth::SYSTEM_DB, kimmy_auth::ROLES_COLLECTION);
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
    loop {
        tokio::select! {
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
            event = stream.next(&state.engine) => {
                let Some(event) = event else { break };
                // Resolve namespace for multi-collection scopes before rendering, and enforce
                // ADR-079 system-database isolation on cluster streams.
                let namespace = match (&stream_scope, &event) {
                    (StreamScope::Collection, _) | (_, ChangeEvent::Invalidate { .. }) => None,
                    (
                        StreamScope::Database { db },
                        ChangeEvent::Change { entry, .. },
                    ) => {
                        let resolved = resolve_namespace(
                            &state.engine,
                            &mut namespaces,
                            entry.collection,
                        );
                        match resolved {
                            Some((resolved_db, coll)) => Some((resolved_db, Some(coll))),
                            None => Some((db.clone(), None)),
                        }
                    }
                    (
                        StreamScope::Cluster { principal },
                        ChangeEvent::Change { entry, .. },
                    ) => {
                        let resolved = resolve_namespace(
                            &state.engine,
                            &mut namespaces,
                            entry.collection,
                        );
                        match resolved {
                            Some((db, coll)) => {
                                if db == kimmy_auth::SYSTEM_DB
                                    && !principal.can(Action::Watch, &db, Some(&coll))
                                {
                                    continue;
                                }
                                Some((db, Some(coll)))
                            }
                            None => {
                                let is_known_system =
                                    entry.collection == users_id || entry.collection == roles_id;
                                if is_known_system
                                    && !principal.can(Action::Watch, kimmy_auth::SYSTEM_DB, None)
                                {
                                    continue;
                                }
                                None
                            }
                        }
                    }
                };
                // A loss entry of this member's own is an event of its own kind: the stream read what it reports with it
                // and the render prints that.
                let rendered = match &event {
                    ChangeEvent::Change { entry, token, report: Some(report), .. }
                        if entry.kind.is_loss_record() =>
                    {
                        crate::conflict_event::render_reported(entry, token, report)
                    }
                    ChangeEvent::Change { entry, .. } if entry.kind.is_loss_record() => None,
                    _ => render(&event, full_document),
                };
                let mut payload = match rendered {
                    Some(p) => p,
                    None => continue,
                };
                if let Some((db, coll)) = namespace {
                    payload["database"] = json!(db);
                    if let Some(coll) = coll {
                        payload["collection"] = json!(coll);
                    }
                }
                if socket.send(Message::Text(payload.to_string().into())).await.is_err() {
                    break;
                }
                if matches!(event, ChangeEvent::Invalidate { .. }) {
                    break;
                }
            }
        }
    }
    debug!("change stream socket closed");
}

fn resolve_namespace(
    engine: &kimmy_storage::Engine,
    cache: &mut HashMap<CollectionId, (String, String)>,
    id: CollectionId,
) -> Option<(String, String)> {
    if let Some(found) = cache.get(&id) {
        return Some(found.clone());
    }
    let meta = engine.collection_by_id(id).ok().flatten()?;
    let pair = (meta.db, meta.name);
    cache.insert(id, pair.clone());
    Some(pair)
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
        kimmy_core::OpKind::ConfigureValidator => "configureValidator",
        kimmy_core::OpKind::UniqueViolation => "uniqueViolation",
        kimmy_core::OpKind::UnkeyedDocument => "unkeyedDocument",
        kimmy_core::OpKind::LossRecord => "conflictResolved",
        kimmy_core::OpKind::BindCollection => "bindCollection",
        kimmy_core::OpKind::AbandonStage => "abandonStage",
        kimmy_core::OpKind::OutLossRecord => "outLossRecord",
    }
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
    /// not rendered as a `conflictResolved` (Q7's) or as anything else.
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
}
