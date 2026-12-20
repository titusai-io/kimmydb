//! Named durable cursors: server-held replicated bookmarks for change streams.
//!
//! A durable cursor is a named bookmark stored in `__kimmy.__durable_cursors`,
//! keyed deterministically by `(database, collection, name)` so it replicates
//! across cluster members alongside user data and survives restarts and
//! failovers.
//!
//! A durable cursor does **not** shard work between consumers: two clients
//! attaching to the same `cursor_name` both receive every event from the stored
//! position.
//!
//! Point-in-time rewind invalidation follows the same replicated-marker pattern
//! as `__kimmy.__webhook_progress`: a rewound store writes `rewind:<origin>`
//! into `__kimmy.__durable_cursors` (when the collection exists) so every member
//! learns of the rewind and surfaces `invalidated: true` / `readAgain: true`
//! until the client re-reads and commits a fresh token.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use bson::{Document, doc};
use kimmy_auth::Action;
use kimmy_core::{CollectionId, DocId, Epoch, Hlc, NodeId, Origin, ResumeToken, VersionVector};
use kimmy_storage::{
    CollectionMeta, Engine, ExamineBudget, ResumeRefusal, WalkScope, WatchOptions, WatchScope,
    WriterHolder,
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::error::ApiError;
use crate::state::{AppState, Auth, SharedState};

/// System database holding durable cursors.
pub const CURSORS_DB: &str = "__kimmy";

/// System collection holding durable cursors and replicated rewind markers.
pub const CURSORS_COLLECTION: &str = "__durable_cursors";

/// Maximum byte length of a durable cursor name.
pub const MAX_CURSOR_NAME_LEN: usize = 128;

const CURSOR_ID_PREFIX: &str = "cursor:";
const REWIND_ID_PREFIX: &str = "rewind:";

/// Cap on pending entries counted for a single cursor `GET` response.
const PENDING_ESTIMATE_CAP: usize = 1_000;

/// Bound on the oplog scan performed when checking `pendingEntries` on `GET`.
const GET_LAG_SCAN_BUDGET: ExamineBudget =
    ExamineBudget { time: Duration::from_millis(250), rows: 32_768 };

/// Bound on the oplog scan performed when proving a collection is quiet on refresh.
const QUIET_CHECK_BUDGET: ExamineBudget =
    ExamineBudget { time: Duration::from_millis(500), rows: 65_536 };

/// Maximum number of durable cursor records scanned during a `/metrics` scrape.
const METRICS_MAX_CURSORS: usize = 256;

/// Bound on the oplog scan performed during a `/metrics` scrape for
/// `kimmy_durable_cursor_lag_seconds`.
const METRICS_LAG_SCAN_BUDGET: ExamineBudget =
    ExamineBudget { time: Duration::from_millis(25), rows: 4_096 };

/// Request body for `PUT /v1/db/{db}/coll/{coll}/cursors/{name}`.
#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct PutCursorRequest {
    /// Issued resume token to commit as the cursor's bookmark.
    #[serde(default, rename = "resumeToken", deserialize_with = "crate::json::non_null_field")]
    pub resume_token: Option<String>,
    /// When `true`, refresh the cursor's watermark to the current quiet oplog tip
    /// if no new events have arrived on the collection since the committed token.
    #[serde(default)]
    pub refresh: bool,
    /// When `true` alongside `resumeToken`, allow resetting an existing cursor
    /// (for example after reading again).
    #[serde(default)]
    pub reset: bool,
}

/// Why a stored durable cursor cannot be resumed directly and requires reading again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CursorInvalidation {
    /// A point-in-time rewind discarded history or started a new epoch not yet
    /// acknowledged by this cursor.
    Rewound,
    /// Retention collected the oplog past this cursor's committed position.
    ResumeTokenExpired,
    /// Snapshot state was applied above this cursor's position.
    StateApplied,
    /// The target collection was dropped or replaced below this cursor's position.
    CollectionDropped,
}

impl CursorInvalidation {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Rewound => "Rewound",
            Self::ResumeTokenExpired => "ResumeTokenExpired",
            Self::StateApplied => "StateApplied",
            Self::CollectionDropped => "CollectionDropped",
        }
    }
}

/// Resolution of a `cursor_name` parameter when opening a collection change stream.
pub enum WatchCursorStart {
    /// Cursor does not exist yet: start per `from_start` or live tail.
    Missing,
    /// Cursor exists and is not invalidated by a rewind: resume after this token.
    Resume(Box<ResumeToken>),
    /// Cursor exists and was invalidated by a point-in-time rewind: upgrade the
    /// stream and emit a clean `invalidate` / `readAgain` notice.
    InvalidatedRewind { cursor_name: String },
}

/// Parsed cursor document from `__kimmy.__durable_cursors`.
#[derive(Clone, Debug)]
struct StoredCursor {
    database: String,
    collection: String,
    name: String,
    raw_token: String,
    token: ResumeToken,
    known_rewinds: Vec<Origin>,
    updated_at_ms: i64,
    updated_by: String,
}

/// Replicated rewind markers collected from `__kimmy.__durable_cursors`, keeping
/// the newest epoch per node.
#[derive(Debug, Default)]
struct RewindMarkers(BTreeMap<NodeId, Epoch>);

impl RewindMarkers {
    fn see(&mut self, id: &str) {
        let Some(key) =
            id.strip_prefix(REWIND_ID_PREFIX).and_then(|raw| raw.parse::<Origin>().ok())
        else {
            return;
        };
        let newest = self.0.entry(key.node).or_insert(key.epoch);
        if key.epoch > *newest {
            *newest = key.epoch;
        }
    }

    fn keys(self, me: NodeId, own: Option<Origin>) -> Vec<Origin> {
        let mut keys: Vec<Origin> = self
            .0
            .into_iter()
            .filter(|(node, _)| *node != me)
            .map(|(node, epoch)| Origin::new(node, epoch))
            .collect();
        keys.extend(own);
        keys.sort();
        keys
    }
}

/// Validate a durable cursor name (`[A-Za-z0-9._-]`, 1..=128 bytes, not `.` or `..`).
pub fn validate_cursor_name(name: &str) -> Result<(), ApiError> {
    if name.is_empty() {
        return Err(ApiError::bad_request("cursor name must not be empty"));
    }
    if name.len() > MAX_CURSOR_NAME_LEN {
        return Err(ApiError::bad_request(format!(
            "cursor name must be at most {MAX_CURSOR_NAME_LEN} bytes"
        )));
    }
    if name == "." || name == ".." {
        return Err(ApiError::bad_request("cursor name must not be '.' or '..'"));
    }
    if !name.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-')) {
        return Err(ApiError::bad_request(
            "cursor name must contain only ASCII letters, digits, '.', '_', or '-'",
        ));
    }
    Ok(())
}

/// Deterministic document `_id` for `(db, coll, name)` in `__kimmy.__durable_cursors`.
pub fn cursor_doc_id(db: &str, coll: &str, name: &str) -> String {
    format!("{CURSOR_ID_PREFIX}{db}/{coll}/{name}")
}

fn rewind_doc_id(origin: Origin) -> String {
    format!("{REWIND_ID_PREFIX}{origin}")
}

fn require_watch(auth: &Auth, db: &str, coll: &str) -> Result<(), ApiError> {
    auth.require(Action::Watch, db, Some(coll))
}

fn cursors_collection_if_any(engine: &Engine) -> kimmy_storage::Result<Option<CollectionMeta>> {
    match engine.get_collection(CURSORS_DB, CURSORS_COLLECTION) {
        Ok(meta) => Ok(Some(meta)),
        Err(kimmy_storage::StorageError::Core(kimmy_core::Error::CollectionNotFound {
            ..
        })) => Ok(None),
        Err(e) => Err(e),
    }
}

fn cursors_collection(engine: &Engine) -> kimmy_storage::Result<CollectionMeta> {
    match cursors_collection_if_any(engine)? {
        Some(meta) => Ok(meta),
        None => engine.create_system_collection(CURSORS_DB, CURSORS_COLLECTION),
    }
}

/// Write this store's rewind origin marker into `__kimmy.__durable_cursors` if
/// the store was rewound and the cursor collection exists. Never creates the
/// collection.
pub fn write_the_rewind(state: &SharedState) -> kimmy_storage::Result<()> {
    let Some(key) = state.engine.rewind_origin()? else {
        return Ok(());
    };
    write_the_rewind_origin(state, key)
}

/// Write a specific rewind origin marker into `__kimmy.__durable_cursors` if
/// the cursor collection exists and does not already hold it.
pub(crate) fn write_the_rewind_origin(
    state: &SharedState,
    key: Origin,
) -> kimmy_storage::Result<()> {
    let Some(meta) = cursors_collection_if_any(&state.engine)? else {
        return Ok(());
    };
    let id = rewind_doc_id(key);
    if state.engine.get(&meta, &DocId::String(id.clone()))?.is_some() {
        return Ok(());
    }
    state.engine.insert(&meta, doc! { "_id": id }).map(|_| ())
}

fn decode_client_token(raw: &str) -> Result<ResumeToken, ApiError> {
    ResumeToken::decode_client(raw).map_err(|e| match e {
        kimmy_core::Error::MalformedResumeToken => ApiError::malformed_resume_token(raw),
        other => ApiError::from(other),
    })
}

fn hlc_binary(hlc: Hlc) -> bson::Binary {
    bson::Binary { subtype: bson::spec::BinarySubtype::Generic, bytes: hlc.to_bytes().to_vec() }
}

fn delivered_document(vector: &VersionVector) -> Document {
    let mut doc = Document::new();
    for (origin, hlc) in vector.iter() {
        doc.insert(origin.to_string(), hlc_binary(hlc));
    }
    doc
}

fn cursor_to_document(
    db: &str,
    coll: &str,
    name: &str,
    token: &ResumeToken,
    known_rewinds: &[Origin],
    updated_at_ms: i64,
    updated_by: &str,
) -> Document {
    let id = cursor_doc_id(db, coll, name);
    let delivered =
        token.issued.as_ref().map(|i| delivered_document(&i.delivered)).unwrap_or_default();
    let rewinds: Vec<String> = known_rewinds.iter().map(Origin::to_string).collect();
    doc! {
        "_id": id,
        "database": db,
        "collection": coll,
        "name": name,
        "resumeToken": token.encode(),
        "tokenHlc": hlc_binary(token.hlc),
        "delivered": delivered,
        "knownRewinds": rewinds,
        "updatedAt": updated_at_ms,
        "updatedBy": updated_by,
    }
}

fn parse_stored_cursor(doc: &Document) -> Option<StoredCursor> {
    let id = doc.get_str("_id").ok()?;
    if !id.starts_with(CURSOR_ID_PREFIX) {
        return None;
    }
    let database = doc.get_str("database").ok()?.to_string();
    let collection = doc.get_str("collection").ok()?.to_string();
    let name = doc.get_str("name").ok()?.to_string();
    let raw_token = doc.get_str("resumeToken").ok()?.to_string();
    let token = ResumeToken::decode_client(&raw_token).ok()?;
    let known_rewinds = doc
        .get_array("knownRewinds")
        .ok()
        .map(|arr| {
            arr.iter().filter_map(|v| v.as_str()).filter_map(|s| s.parse::<Origin>().ok()).collect()
        })
        .unwrap_or_default();
    let updated_at_ms = doc.get_i64("updatedAt").unwrap_or_default();
    let updated_by = doc.get_str("updatedBy").unwrap_or_default().to_string();
    Some(StoredCursor {
        database,
        collection,
        name,
        raw_token,
        token,
        known_rewinds,
        updated_at_ms,
        updated_by,
    })
}

/// Whether an oplog entry is a client-visible collection stream event (never DDL).
fn is_cursor_visible_entry(entry: &kimmy_core::OplogEntry) -> bool {
    entry.kind.is_document()
        || matches!(
            entry.kind,
            kimmy_core::OpKind::UniqueViolation
                | kimmy_core::OpKind::UnkeyedDocument
                | kimmy_core::OpKind::LossRecord
                | kimmy_core::OpKind::OutReplaced
        )
}

/// Effective delivered vector of a `ResumeToken`: its issued delivered vector
/// joined with its own stamp (a `from_start` stream's token issued before
/// reaching the tail carries an empty `delivered` vector while still naming
/// its delivered stamp).
fn effective_delivered(token: &ResumeToken) -> VersionVector {
    let mut delivered = token.issued.as_ref().map(|i| i.delivered.clone()).unwrap_or_default();
    delivered.observe(token.to_stamp());
    delivered
}

/// Whether `incoming` is strictly older than `existing`: every origin in
/// `incoming`'s effective delivered vector is already covered by `existing`'s,
/// and either `incoming.hlc < existing.hlc` or `existing` covers strictly more.
fn is_strictly_older(incoming: &ResumeToken, existing: &ResumeToken) -> bool {
    if incoming.issued.is_none() || existing.issued.is_none() {
        return false;
    }
    let inc = effective_delivered(incoming);
    let ext = effective_delivered(existing);
    ext.covers(&inc) && incoming.hlc <= existing.hlc && (incoming.hlc < existing.hlc || inc != ext)
}

fn active_rewinds(
    engine: &Engine,
    cursors_meta: Option<&CollectionMeta>,
) -> kimmy_storage::Result<Vec<Origin>> {
    let own = engine.rewind_origin()?;
    let Some(meta) = cursors_meta else {
        return Ok(RewindMarkers::default().keys(engine.node_id(), own));
    };
    let mut markers = RewindMarkers::default();
    kimmy_storage::blocking(|| {
        engine.for_each_doc(meta, WalkScope::Request, |id, _doc| {
            if let DocId::String(raw) = id {
                markers.see(&raw);
            }
            Ok(true)
        })
    })?;
    Ok(markers.keys(engine.node_id(), own))
}

fn evaluate_invalidation(
    engine: &Engine,
    collection: &CollectionMeta,
    stored: &StoredCursor,
    rewinds: &[Origin],
) -> kimmy_storage::Result<Option<CursorInvalidation>> {
    if !rewinds.iter().all(|rewind| stored.known_rewinds.contains(rewind)) {
        return Ok(Some(CursorInvalidation::Rewound));
    }
    let verdict = engine.resume_verdict(collection.id, &stored.token, rewinds)?;
    if let Some(refusal) = verdict.refused {
        let reason = match refusal {
            ResumeRefusal::Rewound => CursorInvalidation::Rewound,
            ResumeRefusal::Collected => CursorInvalidation::ResumeTokenExpired,
            ResumeRefusal::HeldSpan => CursorInvalidation::StateApplied,
            ResumeRefusal::BelowTheFloor => CursorInvalidation::CollectionDropped,
        };
        return Ok(Some(reason));
    }
    if let Some(issued) = &stored.token.issued {
        if issued.by == engine.origin() && !engine.has_arrival(&stored.token.to_stamp())? {
            return Ok(Some(CursorInvalidation::ResumeTokenExpired));
        }
        let opened = issued.opened.unwrap_or(stored.token.hlc);
        if collection.mark.latest().is_some_and(|marked| opened <= marked) {
            return Ok(Some(CursorInvalidation::StateApplied));
        }
    }
    Ok(None)
}

struct CursorLagStats {
    lag_seconds: f64,
    pending_entries: u64,
    pending_entries_capped: bool,
}

fn compute_cursor_lag(
    engine: &Engine,
    collection_id: CollectionId,
    token: &ResumeToken,
) -> kimmy_storage::Result<CursorLagStats> {
    if token.issued.is_none() {
        return Ok(CursorLagStats {
            lag_seconds: 0.0,
            pending_entries: 0,
            pending_entries_capped: false,
        });
    }
    let delivered = effective_delivered(token);
    let (_, witnessed) = engine.position_and_witnessed()?;
    let Some(from) = delivered.behind(&witnessed) else {
        return Ok(CursorLagStats {
            lag_seconds: 0.0,
            pending_entries: 0,
            pending_entries_capped: false,
        });
    };
    let window = kimmy_storage::blocking(|| {
        engine.entries_for_delivery_bounded(
            from,
            PENDING_ESTIMATE_CAP,
            WalkScope::Request,
            GET_LAG_SCAN_BUDGET,
            |stamp| delivered.get(stamp.origin()) >= stamp.hlc,
            |entry| entry.collection != collection_id || !is_cursor_visible_entry(entry),
        )
    })?;
    let pending_entries = window.entries.len() as u64;
    let pending_entries_capped = !window.exhausted;
    let lag_seconds = match window.entries.first() {
        Some(oldest) => {
            let now_ms = kimmy_storage::physical_now_ms();
            let lag_ms = now_ms.saturating_sub(oldest.stamp.hlc.wall_ms);
            lag_ms as f64 / 1e3
        }
        None => 0.0,
    };
    Ok(CursorLagStats { lag_seconds, pending_entries, pending_entries_capped })
}

fn validate_resumable_for_refresh(
    state: &SharedState,
    collection_id: CollectionId,
    token: &ResumeToken,
) -> Result<(), ApiError> {
    let options = WatchOptions { resume_after: Some(token.clone()), ..Default::default() };
    state.engine.watch(WatchScope::Collection(collection_id), options).map(|_| ()).map_err(|e| {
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
    })
}

/// Attempt a quiet-topic watermark refresh for `token` on `collection_id`.
///
/// Proves no client-visible entries exist for `collection_id` after `token`'s
/// delivered vector up to the current witnessed tip, then atomically writes a
/// fresh anchor entry in `__kimmy.__durable_cursors` under the single write
/// lock and updates the cursor document to a new issued `ResumeToken` anchored
/// at that entry. Returns `Ok(Some(new_token))` if refreshed, or `Ok(None)` if
/// pending events exist (so no event is ever skipped).
#[allow(clippy::too_many_arguments)]
fn refresh_quiet_cursor(
    state: &SharedState,
    cursors_meta: &CollectionMeta,
    collection_id: CollectionId,
    db: &str,
    coll: &str,
    name: &str,
    current: &ResumeToken,
    rewinds: &[Origin],
    updated_at_ms: i64,
    updated_by: &str,
) -> Result<Option<ResumeToken>, ApiError> {
    let Some(issued) = &current.issued else {
        return Ok(None);
    };
    let delivered = effective_delivered(current);
    // Step 1 (outside the write lock, off the worker): check if the collection is quiet.
    let (_, witnessed_before) = state.engine.position_and_witnessed()?;
    if let Some(from) = delivered.behind(&witnessed_before) {
        let window = kimmy_storage::blocking(|| {
            state.engine.entries_for_delivery_bounded(
                from,
                1,
                WalkScope::Request,
                QUIET_CHECK_BUDGET,
                |stamp| delivered.get(stamp.origin()) >= stamp.hlc,
                |entry| entry.collection != collection_id || !is_cursor_visible_entry(entry),
            )
        })?;
        // Conservative: only refresh when proven quiet (0 pending entries and scan exhausted).
        if !window.entries.is_empty() || !window.exhausted {
            return Ok(None);
        }
    }

    // Step 2 (atomic under the single writer): re-check any tiny window since step 1,
    // mint a fresh anchor entry in `__kimmy.__durable_cursors`, and store the refreshed token.
    let doc_id = DocId::String(cursor_doc_id(db, coll, name));
    let refreshed = kimmy_storage::blocking(|| {
        state.engine.write_batch(WriterHolder::Write, |scope| {
            let witnessed_now = state.engine.witnessed_vector()?;
            if let Some(delta_from) = witnessed_before.behind(&witnessed_now) {
                let delta = state.engine.entries_for_delivery_bounded(
                    delta_from,
                    1,
                    WalkScope::Request,
                    QUIET_CHECK_BUDGET,
                    |stamp| delivered.get(stamp.origin()) >= stamp.hlc,
                    |entry| entry.collection != collection_id || !is_cursor_visible_entry(entry),
                )?;
                if !delta.entries.is_empty() || !delta.exhausted {
                    return Ok(None);
                }
            }
            let present = state.engine.present_retention_pass()?;
            let provisional =
                cursor_to_document(db, coll, name, current, rewinds, updated_at_ms, updated_by);
            scope.replace(cursors_meta, &doc_id, provisional, true)?;
            let anchor_stamp = scope.last_entry_stamp().ok_or_else(|| {
                kimmy_storage::StorageError::Corrupt(
                    "quiet cursor refresh wrote no oplog anchor".into(),
                )
            })?;
            let mut delivered_new = delivered.clone();
            delivered_new.merge(&witnessed_now);
            delivered_new.observe(anchor_stamp);
            let opened = issued.opened.or(Some(anchor_stamp.hlc));
            let refreshed_token =
                ResumeToken::issued(anchor_stamp, state.engine.origin(), delivered_new)
                    .in_pass(present)
                    .in_chain(opened, issued.lowest)
                    .in_h(issued.h.clone());
            let final_doc = cursor_to_document(
                db,
                coll,
                name,
                &refreshed_token,
                rewinds,
                updated_at_ms,
                updated_by,
            );
            scope.replace(cursors_meta, &doc_id, final_doc, true)?;
            Ok(Some(refreshed_token))
        })
    })?;
    Ok(refreshed)
}

/// Create, advance, or quiet-topic refresh a durable cursor
/// (`PUT /v1/db/{db}/coll/{coll}/cursors/{name}`).
pub fn put(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    name: &str,
    request: &PutCursorRequest,
) -> Result<Value, ApiError> {
    require_watch(auth, db, coll)?;
    validate_cursor_name(name)?;
    if db == CURSORS_DB && coll == CURSORS_COLLECTION {
        return Err(ApiError::bad_request(
            "cannot create a durable cursor on the internal cursor registry",
        ));
    }
    let collection = crate::exec::collection(state, db, coll)?;

    if request.resume_token.is_none() && !request.refresh {
        return Err(ApiError::bad_request("must specify `resumeToken` or `refresh: true`"));
    }
    if request.reset && request.resume_token.is_none() {
        return Err(ApiError::bad_request("`reset: true` requires `resumeToken`"));
    }
    let incoming = match &request.resume_token {
        Some(raw) => Some(decode_client_token(raw)?),
        None => None,
    };

    let cursors_meta = cursors_collection(state.engine.as_ref())?;
    write_the_rewind(state)?;
    let rewinds = active_rewinds(&state.engine, Some(&cursors_meta))?;

    let doc_id = DocId::String(cursor_doc_id(db, coll, name));
    let existing = state.engine.get(&cursors_meta, &doc_id)?.and_then(|d| parse_stored_cursor(&d));
    let existing_invalidation = match &existing {
        Some(stored) => evaluate_invalidation(&state.engine, &collection, stored, &rewinds)?,
        None => None,
    };

    let now_ms = kimmy_storage::physical_now_ms() as i64;
    let principal = auth.principal().user.as_str();

    match incoming {
        Some(incoming_token) => {
            let mut advanced = false;
            let mut refreshed = false;
            let mut current_token = match &existing {
                None => {
                    let doc = cursor_to_document(
                        db,
                        coll,
                        name,
                        &incoming_token,
                        &rewinds,
                        now_ms,
                        principal,
                    );
                    state.engine.replace(&cursors_meta, &doc_id, doc, true)?;
                    advanced = true;
                    incoming_token
                }
                Some(stored) => {
                    let allow_replace = existing_invalidation.is_some() || request.reset;
                    if !allow_replace
                        && (is_strictly_older(&incoming_token, &stored.token)
                            || incoming_token == stored.token)
                    {
                        stored.token.clone()
                    } else {
                        let doc = cursor_to_document(
                            db,
                            coll,
                            name,
                            &incoming_token,
                            &rewinds,
                            now_ms,
                            principal,
                        );
                        state.engine.replace(&cursors_meta, &doc_id, doc, true)?;
                        advanced = true;
                        incoming_token
                    }
                }
            };

            if request.refresh {
                validate_resumable_for_refresh(state, collection.id, &current_token)?;
                if let Some(new_token) = refresh_quiet_cursor(
                    state,
                    &cursors_meta,
                    collection.id,
                    db,
                    coll,
                    name,
                    &current_token,
                    &rewinds,
                    now_ms,
                    principal,
                )? {
                    current_token = new_token;
                    advanced = true;
                    refreshed = true;
                }
            }

            let final_updated_at = if advanced {
                now_ms
            } else {
                existing.as_ref().map_or(now_ms, |s| s.updated_at_ms)
            };
            let final_updated_by = if advanced {
                principal.to_string()
            } else {
                existing.as_ref().map_or_else(|| principal.to_string(), |s| s.updated_by.clone())
            };

            Ok(json!({
                "name": name,
                "database": db,
                "collection": coll,
                "resumeToken": current_token.encode(),
                "updatedAt": final_updated_at,
                "updatedBy": final_updated_by,
                "advanced": advanced,
                "refreshed": refreshed,
                "invalidated": false,
                "readAgain": false,
            }))
        }
        None => {
            // `refresh: true` without `resumeToken`.
            let Some(stored) = existing else {
                return Err(ApiError::not_found(format!(
                    "durable cursor {name:?} not found on {db}.{coll}"
                )));
            };
            if let Some(reason) = existing_invalidation {
                return Err(ApiError::new(
                    axum::http::StatusCode::GONE,
                    crate::error::ErrorCode::ResumeTokenExpired,
                    format!(
                        "durable cursor {name:?} on {db}.{coll} was invalidated ({}); read again \
                         and commit a fresh resumeToken",
                        reason.as_str()
                    ),
                ));
            }
            validate_resumable_for_refresh(state, collection.id, &stored.token)?;
            let mut refreshed = false;
            let mut current_token = stored.token.clone();
            let mut updated_at = stored.updated_at_ms;
            let mut updated_by = stored.updated_by.clone();
            if let Some(new_token) = refresh_quiet_cursor(
                state,
                &cursors_meta,
                collection.id,
                db,
                coll,
                name,
                &stored.token,
                &rewinds,
                now_ms,
                principal,
            )? {
                current_token = new_token;
                refreshed = true;
                updated_at = now_ms;
                updated_by = principal.to_string();
            }
            Ok(json!({
                "name": name,
                "database": db,
                "collection": coll,
                "resumeToken": current_token.encode(),
                "updatedAt": updated_at,
                "updatedBy": updated_by,
                "advanced": refreshed,
                "refreshed": refreshed,
                "invalidated": false,
                "readAgain": false,
            }))
        }
    }
}

/// Read a durable cursor's stored token, lag metadata, and invalidation status
/// (`GET /v1/db/{db}/coll/{coll}/cursors/{name}`).
pub fn get(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    name: &str,
) -> Result<Value, ApiError> {
    require_watch(auth, db, coll)?;
    validate_cursor_name(name)?;
    let collection = crate::exec::collection(state, db, coll)?;

    let Some(cursors_meta) = cursors_collection_if_any(&state.engine)? else {
        return Err(ApiError::not_found(format!(
            "durable cursor {name:?} not found on {db}.{coll}"
        )));
    };
    let doc_id = DocId::String(cursor_doc_id(db, coll, name));
    let Some(stored) =
        state.engine.get(&cursors_meta, &doc_id)?.and_then(|d| parse_stored_cursor(&d))
    else {
        return Err(ApiError::not_found(format!(
            "durable cursor {name:?} not found on {db}.{coll}"
        )));
    };
    let rewinds = active_rewinds(&state.engine, Some(&cursors_meta))?;
    let invalidation = evaluate_invalidation(&state.engine, &collection, &stored, &rewinds)?;
    let lag = if invalidation.is_some() {
        CursorLagStats { lag_seconds: 0.0, pending_entries: 0, pending_entries_capped: false }
    } else {
        compute_cursor_lag(&state.engine, collection.id, &stored.token)?
    };

    Ok(render_cursor_status(&stored, invalidation, &lag))
}

/// List durable cursors registered on a collection
/// (`GET /v1/db/{db}/coll/{coll}/cursors`).
pub fn list(state: &SharedState, auth: &Auth, db: &str, coll: &str) -> Result<Value, ApiError> {
    require_watch(auth, db, coll)?;
    let collection = crate::exec::collection(state, db, coll)?;

    let Some(cursors_meta) = cursors_collection_if_any(&state.engine)? else {
        return Ok(json!({ "cursors": [], "count": 0 }));
    };

    let own_rewind = state.engine.rewind_origin()?;
    let mut markers = RewindMarkers::default();
    let mut matching = Vec::new();
    kimmy_storage::blocking(|| {
        state.engine.for_each_doc(&cursors_meta, WalkScope::Request, |id, doc| {
            if let DocId::String(raw) = &id {
                markers.see(raw);
            }
            if let Some(stored) = parse_stored_cursor(&doc)
                && stored.database == db
                && stored.collection == coll
            {
                matching.push(stored);
            }
            Ok(true)
        })
    })?;
    let rewinds = markers.keys(state.engine.node_id(), own_rewind);
    matching.sort_by(|a, b| a.name.cmp(&b.name));

    let mut out = Vec::with_capacity(matching.len());
    for stored in &matching {
        let invalidation = evaluate_invalidation(&state.engine, &collection, stored, &rewinds)?;
        let lag = if invalidation.is_some() {
            CursorLagStats { lag_seconds: 0.0, pending_entries: 0, pending_entries_capped: false }
        } else {
            compute_cursor_lag(&state.engine, collection.id, &stored.token)?
        };
        out.push(render_cursor_status(stored, invalidation, &lag));
    }

    Ok(json!({ "cursors": out, "count": out.len() }))
}

/// Delete a durable cursor (`DELETE /v1/db/{db}/coll/{coll}/cursors/{name}`).
pub fn delete(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    name: &str,
) -> Result<Value, ApiError> {
    require_watch(auth, db, coll)?;
    validate_cursor_name(name)?;
    let _collection = crate::exec::collection(state, db, coll)?;

    let Some(cursors_meta) = cursors_collection_if_any(&state.engine)? else {
        return Err(ApiError::not_found(format!(
            "durable cursor {name:?} not found on {db}.{coll}"
        )));
    };
    let doc_id = DocId::String(cursor_doc_id(db, coll, name));
    if state.engine.get(&cursors_meta, &doc_id)?.is_none() {
        return Err(ApiError::not_found(format!(
            "durable cursor {name:?} not found on {db}.{coll}"
        )));
    }
    let deleted = state.engine.delete(&cursors_meta, &doc_id)?;
    Ok(json!({ "deleted": deleted, "name": name }))
}

/// Resolve a `cursor_name` query parameter for `GET /v1/db/{db}/coll/{coll}/watch`.
pub fn resolve_for_watch(
    state: &SharedState,
    collection: &CollectionMeta,
    db: &str,
    coll: &str,
    name: &str,
) -> Result<WatchCursorStart, ApiError> {
    validate_cursor_name(name)?;
    let Some(cursors_meta) = cursors_collection_if_any(&state.engine)? else {
        return Ok(WatchCursorStart::Missing);
    };
    let doc_id = DocId::String(cursor_doc_id(db, coll, name));
    let Some(stored) =
        state.engine.get(&cursors_meta, &doc_id)?.and_then(|d| parse_stored_cursor(&d))
    else {
        return Ok(WatchCursorStart::Missing);
    };
    let rewinds = active_rewinds(&state.engine, Some(&cursors_meta))?;
    if !rewinds.iter().all(|rewind| stored.known_rewinds.contains(rewind)) {
        return Ok(WatchCursorStart::InvalidatedRewind { cursor_name: name.to_string() });
    }
    let verdict = state.engine.resume_verdict(collection.id, &stored.token, &rewinds)?;
    if verdict.refused == Some(ResumeRefusal::Rewound) {
        return Ok(WatchCursorStart::InvalidatedRewind { cursor_name: name.to_string() });
    }
    Ok(WatchCursorStart::Resume(Box::new(stored.token)))
}

fn render_cursor_status(
    stored: &StoredCursor,
    invalidation: Option<CursorInvalidation>,
    lag: &CursorLagStats,
) -> Value {
    let invalidated = invalidation.is_some();
    let mut out = json!({
        "name": stored.name,
        "database": stored.database,
        "collection": stored.collection,
        "resumeToken": stored.raw_token,
        "updatedAt": stored.updated_at_ms,
        "updatedBy": stored.updated_by,
        "lagSeconds": lag.lag_seconds,
        "pendingEntries": lag.pending_entries,
        "pendingEntriesCapped": lag.pending_entries_capped,
        "invalidated": invalidated,
        "readAgain": invalidated,
    });
    if let Some(reason) = invalidation {
        out["invalidationReason"] = json!(reason.as_str());
    }
    out
}

/// Compute the maximum lag in milliseconds across active (non-invalidated)
/// durable cursors on this member, bounded per scrape for `/metrics` and OTLP.
/// Returns `0` when no durable cursors exist or all are caught up.
pub fn max_cursor_lag_ms(state: &AppState) -> kimmy_storage::Result<u64> {
    let Some(cursors_meta) = cursors_collection_if_any(&state.engine)? else {
        return Ok(0);
    };
    let own_rewind = state.engine.rewind_origin()?;
    let mut markers = RewindMarkers::default();
    let mut cursors = Vec::new();
    kimmy_storage::blocking(|| {
        state.engine.for_each_doc(&cursors_meta, WalkScope::Request, |id, doc| {
            if let DocId::String(raw) = &id {
                markers.see(raw);
            }
            if let Some(stored) = parse_stored_cursor(&doc) {
                cursors.push(stored);
                if cursors.len() >= METRICS_MAX_CURSORS {
                    return Ok(false);
                }
            }
            Ok(true)
        })
    })?;
    if cursors.is_empty() {
        return Ok(0);
    }
    let rewinds = markers.keys(state.engine.node_id(), own_rewind);
    let (_, witnessed) = state.engine.position_and_witnessed()?;

    struct LagCandidate {
        collection_id: CollectionId,
        delivered: VersionVector,
    }

    let mut candidates = Vec::new();
    let mut watched_collections = BTreeSet::new();
    let mut min_from: Option<Hlc> = None;

    for stored in &cursors {
        let Ok(resolved) = state.engine.resolve(&stored.database, &stored.collection) else {
            continue;
        };
        let collection = resolved.meta;
        if evaluate_invalidation(&state.engine, &collection, stored, &rewinds)?.is_some() {
            continue;
        }
        if stored.token.issued.is_none() {
            continue;
        }
        let delivered = effective_delivered(&stored.token);
        let Some(from) = delivered.behind(&witnessed) else {
            continue;
        };
        min_from = Some(match min_from {
            Some(prev) => prev.min(from),
            None => from,
        });
        watched_collections.insert(collection.id);
        candidates.push(LagCandidate { collection_id: collection.id, delivered });
    }

    let Some(from) = min_from else {
        return Ok(0);
    };

    // OPLOG is ordered by (HLC, origin) ascending, so the very first kept entry
    // across all lagging cursors has the smallest HLC (maximum lag).
    let window = kimmy_storage::blocking(|| {
        state.engine.entries_for_delivery_bounded(
            from,
            1,
            WalkScope::Request,
            METRICS_LAG_SCAN_BUDGET,
            |stamp| candidates.iter().all(|c| c.delivered.get(stamp.origin()) >= stamp.hlc),
            |entry| {
                !is_cursor_visible_entry(entry)
                    || !watched_collections.contains(&entry.collection)
                    || !candidates.iter().any(|c| {
                        c.collection_id == entry.collection
                            && c.delivered.get(entry.stamp.origin()) < entry.stamp.hlc
                    })
            },
        )
    })?;
    let Some(oldest) = window.entries.first() else {
        return Ok(0);
    };
    let now_ms = kimmy_storage::physical_now_ms();
    Ok(now_ms.saturating_sub(oldest.stamp.hlc.wall_ms))
}

#[cfg(test)]
mod tests {
    use kimmy_core::Stamp;

    use super::*;

    fn token_at(hlc: Hlc, node: NodeId, delivered: VersionVector) -> ResumeToken {
        let origin = Origin::new(node, Epoch::ZERO);
        ResumeToken::issued(Stamp::new(hlc, node, Epoch::ZERO), origin, delivered)
    }

    #[test]
    fn cursor_name_validation_accepts_safe_names_and_rejects_bad_ones() {
        for good in ["orders-worker", "worker_1", "svc.v2-main", "a", &"x".repeat(128)] {
            assert!(validate_cursor_name(good).is_ok(), "should accept {good:?}");
        }
        for bad in ["", ".", "..", "bad/name", "bad:name", "bad name", "a$b", &"x".repeat(129)] {
            assert!(validate_cursor_name(bad).is_err(), "should reject {bad:?}");
        }
    }

    #[test]
    fn monotonic_order_rejects_strictly_older_tokens_and_allows_advancing_ones() {
        let a = NodeId::generate();
        let b = NodeId::generate();
        let oa = Origin::new(a, Epoch::ZERO);
        let ob = Origin::new(b, Epoch::ZERO);

        let mut d1 = VersionVector::new();
        d1.insert(oa, Hlc::new(10, 0));
        let t1 = token_at(Hlc::new(10, 0), a, d1);

        let mut d2 = VersionVector::new();
        d2.insert(oa, Hlc::new(20, 0));
        let t2 = token_at(Hlc::new(20, 0), a, d2);

        let mut d3 = VersionVector::new();
        d3.insert(oa, Hlc::new(20, 0));
        d3.insert(ob, Hlc::new(15, 0));
        let t3 = token_at(Hlc::new(20, 0), a, d3);

        assert!(is_strictly_older(&t1, &t2), "t1 is strictly older than t2");
        assert!(!is_strictly_older(&t2, &t1), "t2 advances t1");
        assert!(!is_strictly_older(&t2, &t2), "equal token is not strictly older");
        assert!(is_strictly_older(&t2, &t3), "t2 is covered by t3 with extra origin");
        assert!(!is_strictly_older(&t3, &t2), "t3 advances t2 with new origin");
    }

    #[test]
    fn rewind_markers_pick_newest_epoch_per_other_node_and_always_include_own() {
        let me = NodeId::generate();
        let peer = NodeId::generate();
        let mut markers = RewindMarkers::default();
        let peer_e1 = Origin::new(peer, Epoch::new(Hlc::new(10, 0), [1; 8]));
        let peer_e2 = Origin::new(peer, Epoch::new(Hlc::new(20, 0), [2; 8]));
        let stale_me = Origin::new(me, Epoch::new(Hlc::new(5, 0), [1; 8]));
        let own = Origin::new(me, Epoch::new(Hlc::new(30, 0), [3; 8]));
        markers.see(&rewind_doc_id(peer_e1));
        markers.see(&rewind_doc_id(peer_e2));
        markers.see(&rewind_doc_id(stale_me));
        markers.see("cursor:shop/orders/worker");

        let keys = markers.keys(me, Some(own));
        assert_eq!(keys.len(), 2);
        assert!(keys.contains(&peer_e2));
        assert!(keys.contains(&own));
        assert!(!keys.contains(&peer_e1));
        assert!(!keys.contains(&stale_me));
    }
}
