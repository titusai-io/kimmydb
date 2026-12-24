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
use kimmy_core::{
    CollectionId, DocId, Epoch, Hlc, Issued, NodeId, OpKind, OplogEntry, Origin, ResumeToken,
    VersionVector,
};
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

/// Cap on pending entries counted for cursor `GET` / `LIST` responses.
const PENDING_ESTIMATE_CAP: usize = 1_000;

/// Bound on the oplog/arrival scan performed when computing `pendingEntries` on `GET` / `LIST`.
const GET_LAG_SCAN_BUDGET: ExamineBudget =
    ExamineBudget { time: Duration::from_millis(250), rows: 32_768 };

/// Bound on the oplog/arrival scan performed when proving a collection is quiet on refresh.
const QUIET_CHECK_BUDGET: ExamineBudget =
    ExamineBudget { time: Duration::from_millis(500), rows: 65_536 };

/// Maximum number of durable cursor records scanned during a `/metrics` scrape.
const METRICS_MAX_CURSORS: usize = 256;

/// Maximum number of kept arrival entries read in one `/metrics` scrape for same-issuer cursors.
const METRICS_ARRIVAL_LIMIT: usize = 256;

/// Bound on the oplog/arrival scan performed during a `/metrics` scrape for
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
    refresh_seq: i64,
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

/// Write a specific rewind origin marker into `__kimmy.__durable_cursors` if
/// the cursor collection exists and does not already hold it. Atomic and
/// idempotent under concurrent writers; never creates the collection.
pub(crate) fn write_the_rewind_origin(
    state: &SharedState,
    key: Origin,
) -> kimmy_storage::Result<()> {
    let Some(meta) = cursors_collection_if_any(&state.engine)? else {
        return Ok(());
    };
    let id = rewind_doc_id(key);
    let doc_id = DocId::String(id.clone());
    match state.engine.write_batch(WriterHolder::Write, |scope| {
        if scope.get(&meta, &doc_id)?.is_none() {
            scope.insert(&meta, doc! { "_id": id })?;
        }
        Ok(())
    }) {
        Ok(()) | Err(kimmy_storage::StorageError::Core(kimmy_core::Error::DuplicateKey { .. })) => {
            Ok(())
        }
        Err(e) => Err(e),
    }
}

fn decode_client_token(raw: &str) -> Result<ResumeToken, ApiError> {
    ResumeToken::decode_client(raw).map_err(|e| match e {
        kimmy_core::Error::MalformedResumeToken => ApiError::malformed_resume_token(raw),
        other => ApiError::from(other),
    })
}

/// Client-validated resume tokens always carry `issued` (enforced by `ResumeToken::decode_client`).
fn issued_of(token: &ResumeToken) -> &Issued {
    token.issued.as_ref().expect("client-decoded resume token always has issued metadata")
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

#[allow(clippy::too_many_arguments)]
fn cursor_to_document(
    db: &str,
    coll: &str,
    name: &str,
    token: &ResumeToken,
    known_rewinds: &[Origin],
    updated_at_ms: i64,
    updated_by: &str,
    refresh_seq: i64,
) -> Document {
    let id = cursor_doc_id(db, coll, name);
    let delivered = delivered_document(&issued_of(token).delivered);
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
        "refreshSeq": refresh_seq,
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
    let refresh_seq = doc.get_i64("refreshSeq").unwrap_or_default();
    Some(StoredCursor {
        database,
        collection,
        name,
        raw_token,
        token,
        known_rewinds,
        updated_at_ms,
        updated_by,
        refresh_seq,
    })
}

/// Whether an oplog entry is a client-visible collection stream event (never DDL).
fn is_cursor_visible_entry(entry: &OplogEntry) -> bool {
    entry.kind.is_document()
        || matches!(
            entry.kind,
            OpKind::UniqueViolation
                | OpKind::UnkeyedDocument
                | OpKind::LossRecord
                | OpKind::OutReplaced
        )
}

/// Effective delivered vector of a client-decoded `ResumeToken`: its issued
/// delivered vector joined with its own stamp.
fn effective_delivered(token: &ResumeToken) -> VersionVector {
    let mut delivered = issued_of(token).delivered.clone();
    delivered.observe(token.to_stamp());
    delivered
}

/// Pure partial-order regression check used when arrival positions are unavailable
/// (foreign-issued tokens or collected arrivals).
fn is_strictly_older_by_vector(incoming: &ResumeToken, existing: &ResumeToken) -> bool {
    let inc = effective_delivered(incoming);
    let ext = effective_delivered(existing);
    ext.covers(&inc) && incoming.hlc <= existing.hlc && (incoming.hlc < existing.hlc || inc != ext)
}

/// Regression check using arrival-sequence order when both tokens were issued by
/// this member and still have retained arrival positions (handling multi-origin
/// `from_start=true` tokens whose `issued.delivered` is empty), falling back to
/// vector comparison otherwise.
fn is_strictly_older_on_engine(
    engine: &Engine,
    incoming: &ResumeToken,
    existing: &ResumeToken,
) -> kimmy_storage::Result<bool> {
    let me = engine.origin();
    if issued_of(incoming).by == me
        && issued_of(existing).by == me
        && let (Some(inc_seq), Some(ext_seq)) =
            (engine.arrival_of(&incoming.to_stamp())?, engine.arrival_of(&existing.to_stamp())?)
    {
        return Ok(inc_seq < ext_seq);
    }
    Ok(is_strictly_older_by_vector(incoming, existing))
}

/// Whether `token` was provably issued in an epoch superseded by a known rewind
/// on the issuing node (`issued.by.node == r.node && issued.by.epoch < r.epoch`).
fn issued_in_superseded_epoch(token: &ResumeToken, rewinds: &[Origin]) -> bool {
    let issuer = issued_of(token).by;
    rewinds.iter().any(|r| issuer.node == r.node && issuer.epoch < r.epoch)
}

/// Prefix-seek `"rewind:"` markers in `__kimmy.__durable_cursors` in `O(rewinds)`.
fn active_rewinds(
    engine: &Engine,
    cursors_meta: Option<&CollectionMeta>,
) -> kimmy_storage::Result<Vec<Origin>> {
    let own = engine.rewind_origin()?;
    let Some(meta) = cursors_meta else {
        return Ok(RewindMarkers::default().keys(engine.node_id(), own));
    };
    let after = kimmy_core::keyenc::encode(&bson::Bson::String(REWIND_ID_PREFIX.to_string()))?;
    let mut markers = RewindMarkers::default();
    kimmy_storage::blocking(|| {
        engine.for_each_doc_after(meta, Some(&after), WalkScope::Request, |id, _doc| {
            let DocId::String(raw) = id else {
                return Ok(false);
            };
            if !raw.starts_with(REWIND_ID_PREFIX) {
                return Ok(false);
            }
            markers.see(&raw);
            Ok(true)
        })
    })?;
    Ok(markers.keys(engine.node_id(), own))
}

/// Check invalidation for a stored cursor, matching `Engine::watch`'s refusal rules
/// while keeping `stored.known_rewinds` separate from webhook-only `mark_told` so
/// transient foreign replication lag (`503 resume_not_yet`) never falsely reports
/// `Rewound`.
fn evaluate_invalidation(
    engine: &Engine,
    collection: &CollectionMeta,
    stored: &StoredCursor,
    rewinds: &[Origin],
) -> kimmy_storage::Result<Option<CursorInvalidation>> {
    if !rewinds.iter().all(|rewind| stored.known_rewinds.contains(rewind))
        || issued_in_superseded_epoch(&stored.token, rewinds)
    {
        return Ok(Some(CursorInvalidation::Rewound));
    }
    // Pass `&[]` for `rewinds`: `stored.known_rewinds` was already verified above,
    // whereas `ResumeToken::issued.mark_told` is webhook-only and always empty on
    // WebSocket watch tokens. Genuine `rewind.discarded(&stamp)` and
    // `lacks.members.is_empty() && lacks.rewound` are still reported.
    let verdict = engine.resume_verdict(collection.id, &stored.token, &[])?;
    if let Some(refusal) = verdict.refused {
        let reason = match refusal {
            ResumeRefusal::Rewound => CursorInvalidation::Rewound,
            ResumeRefusal::Collected => CursorInvalidation::ResumeTokenExpired,
            ResumeRefusal::BelowTheFloor => CursorInvalidation::CollectionDropped,
            ResumeRefusal::HeldSpan => CursorInvalidation::StateApplied,
        };
        return Ok(Some(reason));
    }

    let issued = issued_of(&stored.token);
    let opened = issued.opened.unwrap_or(stored.token.hlc);
    let lowest = if issued.opened.is_some() { issued.lowest } else { Some(stored.token.hlc) };

    // Match `Engine::resolve_start` replacing `$out` clamp (`made_visible_at`).
    if let Some(bound_at) = engine.made_visible_at(collection)?
        && (stored.token.to_stamp() <= bound_at
            || opened <= bound_at.hlc
            || lowest.is_some_and(|l| l <= bound_at.hlc))
    {
        return Ok(Some(CursorInvalidation::CollectionDropped));
    }

    if issued.by == engine.origin() {
        if engine.arrival_of(&stored.token.to_stamp())?.is_none() {
            return Ok(Some(CursorInvalidation::ResumeTokenExpired));
        }
    } else if engine.state_held()?.iter().any(|(origin, hlc)| hlc > issued.delivered.get(origin)) {
        // Match `Engine::refuses_a_foreign_vector` (`state_held` span above token vector).
        return Ok(Some(CursorInvalidation::StateApplied));
    }

    if collection.mark.latest().is_some_and(|marked| opened <= marked) {
        return Ok(Some(CursorInvalidation::StateApplied));
    }
    Ok(None)
}

#[derive(Clone, Copy, Debug, Default)]
struct CursorLagStats {
    lag_seconds: f64,
    pending_entries: u64,
    pending_entries_capped: bool,
}

/// How a cursor's position is scanned on this member: same-issuer tokens with a
/// retained arrival position follow `OPLOG_ARRIVAL` strictly after `seq` (handling
/// multi-origin `from_start=true` tokens with empty `delivered`); foreign tokens
/// follow HLC order above their delivered vector.
enum CursorScanAnchor {
    SameIssuerArrival { seq: u64, skip: VersionVector },
    ForeignVector { delivered: VersionVector },
}

fn scan_anchor_for(
    engine: &Engine,
    token: &ResumeToken,
) -> kimmy_storage::Result<CursorScanAnchor> {
    let issued = issued_of(token);
    if issued.by == engine.origin()
        && let Some(seq) = engine.arrival_of(&token.to_stamp())?
    {
        return Ok(CursorScanAnchor::SameIssuerArrival { seq, skip: issued.delivered.clone() });
    }
    Ok(CursorScanAnchor::ForeignVector { delivered: effective_delivered(token) })
}

fn compute_cursor_lag(
    engine: &Engine,
    collection_id: CollectionId,
    token: &ResumeToken,
) -> kimmy_storage::Result<CursorLagStats> {
    let (next_pos, witnessed) = engine.position_and_witnessed()?;
    match scan_anchor_for(engine, token)? {
        CursorScanAnchor::SameIssuerArrival { seq, skip } => {
            if seq + 1 >= next_pos {
                return Ok(CursorLagStats::default());
            }
            let window = kimmy_storage::blocking(|| {
                engine.entries_after_arrival_bounded(
                    seq + 1,
                    PENDING_ESTIMATE_CAP,
                    WalkScope::Request,
                    GET_LAG_SCAN_BUDGET,
                    |_seq, entry| {
                        entry.collection == collection_id
                            && is_cursor_visible_entry(entry)
                            && skip.get(entry.stamp.origin()) < entry.stamp.hlc
                    },
                )
            })?;
            let pending_entries = window.entries.len() as u64;
            let pending_entries_capped = !window.exhausted;
            let lag_seconds = match window.entries.iter().map(|(_, e)| e.stamp.hlc.wall_ms).min() {
                Some(oldest_ms) => {
                    let now_ms = kimmy_storage::physical_now_ms();
                    now_ms.saturating_sub(oldest_ms) as f64 / 1e3
                }
                None => 0.0,
            };
            Ok(CursorLagStats { lag_seconds, pending_entries, pending_entries_capped })
        }
        CursorScanAnchor::ForeignVector { delivered } => {
            let Some(from) = delivered.behind(&witnessed) else {
                return Ok(CursorLagStats::default());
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
                    now_ms.saturating_sub(oldest.stamp.hlc.wall_ms) as f64 / 1e3
                }
                None => 0.0,
            };
            Ok(CursorLagStats { lag_seconds, pending_entries, pending_entries_capped })
        }
    }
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

/// Snapshot of a pre-lock quietness proof, re-checked atomically under the write lock.
struct QuietProof {
    token: ResumeToken,
    pos_before: u64,
    witnessed_before: VersionVector,
    proven_quiet: bool,
}

fn check_quiet_before_lock(
    engine: &Engine,
    collection_id: CollectionId,
    token: &ResumeToken,
) -> kimmy_storage::Result<QuietProof> {
    let (pos_before, witnessed_before) = engine.position_and_witnessed()?;
    let proven_quiet = match scan_anchor_for(engine, token)? {
        CursorScanAnchor::SameIssuerArrival { seq, skip } => {
            if seq + 1 >= pos_before {
                true
            } else {
                let window = kimmy_storage::blocking(|| {
                    engine.entries_after_arrival_bounded(
                        seq + 1,
                        1,
                        WalkScope::Request,
                        QUIET_CHECK_BUDGET,
                        |_seq, entry| {
                            entry.collection == collection_id
                                && is_cursor_visible_entry(entry)
                                && skip.get(entry.stamp.origin()) < entry.stamp.hlc
                        },
                    )
                })?;
                window.entries.is_empty() && window.exhausted
            }
        }
        CursorScanAnchor::ForeignVector { delivered } => {
            if let Some(from) = delivered.behind(&witnessed_before) {
                let window = kimmy_storage::blocking(|| {
                    engine.entries_for_delivery_bounded(
                        from,
                        1,
                        WalkScope::Request,
                        QUIET_CHECK_BUDGET,
                        |stamp| delivered.get(stamp.origin()) >= stamp.hlc,
                        |entry| {
                            entry.collection != collection_id || !is_cursor_visible_entry(entry)
                        },
                    )
                })?;
                window.entries.is_empty() && window.exhausted
            } else {
                true
            }
        }
    };
    Ok(QuietProof { token: token.clone(), pos_before, witnessed_before, proven_quiet })
}

/// Re-check whether any visible entry for `collection_id` arrived after `proof`
/// before committing a quiet-topic refresh inside `write_batch`.
fn delta_still_quiet(
    engine: &Engine,
    collection_id: CollectionId,
    proof: &QuietProof,
) -> kimmy_storage::Result<Option<VersionVector>> {
    let (pos_now, witnessed_now) = engine.position_and_witnessed()?;
    if pos_now > proof.pos_before {
        let skip = &issued_of(&proof.token).delivered;
        let delta = kimmy_storage::blocking(|| {
            engine.entries_after_arrival_bounded(
                proof.pos_before,
                1,
                WalkScope::Request,
                QUIET_CHECK_BUDGET,
                |_seq, entry| {
                    entry.collection == collection_id
                        && is_cursor_visible_entry(entry)
                        && skip.get(entry.stamp.origin()) < entry.stamp.hlc
                },
            )
        })?;
        if !delta.entries.is_empty() || !delta.exhausted {
            return Ok(None);
        }
    } else if let Some(delta_from) = proof.witnessed_before.behind(&witnessed_now) {
        let delivered = effective_delivered(&proof.token);
        let delta = kimmy_storage::blocking(|| {
            engine.entries_for_delivery_bounded(
                delta_from,
                1,
                WalkScope::Request,
                QUIET_CHECK_BUDGET,
                |stamp| delivered.get(stamp.origin()) >= stamp.hlc,
                |entry| entry.collection != collection_id || !is_cursor_visible_entry(entry),
            )
        })?;
        if !delta.entries.is_empty() || !delta.exhausted {
            return Ok(None);
        }
    }
    Ok(Some(witnessed_now))
}

/// Outcome of the atomic `PUT` write batch.
enum AtomicPutOutcome {
    Done {
        stored: Box<StoredCursor>,
        advanced: bool,
        refreshed: bool,
        invalidation: Option<CursorInvalidation>,
    },
    NotFound,
    Invalidated(CursorInvalidation),
    CollectionChanged,
}

/// How long a cursor's write begins again for a collection that changes under it.
const COLLECTION_KEEPS_CHANGING: std::time::Duration = std::time::Duration::from_secs(2);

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
    until_the_collection_stands(COLLECTION_KEEPS_CHANGING, || {
        let answer = put_unless_the_collection_changed(state, auth, db, coll, name, request)?;
        if answer.is_none() {
            // What changed it may not be flushed yet, and the collection is looked up in flushed state.
            state.engine.wait_until_what_is_visible_is_flushed()?;
        }
        Ok(answer)
    })
}

/// `attempt` until it answers, and a refusal to be retried once `limit` has passed since the first that did not. So one
/// change is tried again whatever the wait for the writer took.
fn until_the_collection_stands<T>(
    limit: std::time::Duration,
    mut attempt: impl FnMut() -> Result<Option<T>, ApiError>,
) -> Result<T, ApiError> {
    let mut first_missed: Option<std::time::Instant> = None;
    loop {
        if let Some(answer) = attempt()? {
            return Ok(answer);
        }
        if first_missed.get_or_insert_with(std::time::Instant::now).elapsed() >= limit {
            return Err(ApiError::new(
                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                crate::error::ErrorCode::Timeout,
                "the collection kept being changed while the durable cursor was written; nothing was written, retry"
                    .to_string(),
            ));
        }
    }
}

/// [`put`], or `None` with nothing written where the collection the cursor was judged by is not the one that stands
/// when the write has the writer: dropped, made again, or changed in between. A refresh would carry the cursor past a
/// drop that its client was never told of.
fn put_unless_the_collection_changed(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    name: &str,
    request: &PutCursorRequest,
) -> Result<Option<Value>, ApiError> {
    require_watch(auth, db, coll)?;
    validate_cursor_name(name)?;
    if db == CURSORS_DB && coll == CURSORS_COLLECTION {
        return Err(ApiError::bad_request(
            "cannot create a durable cursor on the internal cursor registry",
        ));
    }
    let collection = crate::exec::collection_to_follow(state, db, coll)?;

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

    let doc_id = DocId::String(cursor_doc_id(db, coll, name));

    // Step 1: Validate BEFORE creating `__kimmy.__durable_cursors` or writing anything.
    let existing_meta = cursors_collection_if_any(&state.engine)?;
    let rewinds = active_rewinds(&state.engine, existing_meta.as_ref())?;

    if let Some(ref incoming_token) = incoming
        && issued_in_superseded_epoch(incoming_token, &rewinds)
    {
        return Err(ApiError::new(
            axum::http::StatusCode::GONE,
            crate::error::ErrorCode::ResumeTokenExpired,
            format!(
                "resumeToken for durable cursor {name:?} on {db}.{coll} was issued before a \
                 point-in-time rewind; read again and commit a post-rewind resumeToken"
            ),
        ));
    }

    // For refresh-only PUT, never lazily create `__kimmy.__durable_cursors` on 404.
    let quiet_proof = match (&incoming, request.refresh) {
        (None, true) => {
            let Some(meta) = existing_meta.as_ref() else {
                return Err(ApiError::not_found(format!(
                    "durable cursor {name:?} not found on {db}.{coll}"
                )));
            };
            let Some(stored) =
                state.engine.get(meta, &doc_id)?.and_then(|d| parse_stored_cursor(&d))
            else {
                return Err(ApiError::not_found(format!(
                    "durable cursor {name:?} not found on {db}.{coll}"
                )));
            };
            if let Some(reason) =
                evaluate_invalidation(&state.engine, &collection, &stored, &rewinds)?
            {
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
            Some(check_quiet_before_lock(&state.engine, collection.id, &stored.token)?)
        }
        (Some(incoming_token), true) => {
            // Validate resumability BEFORE any write so 410 / 503 leaves no partial mutation.
            validate_resumable_for_refresh(state, collection.id, incoming_token)?;
            Some(check_quiet_before_lock(&state.engine, collection.id, incoming_token)?)
        }
        (_, false) => None,
    };

    // Ensure the system collection exists before entering `write_batch`.
    let cursors_meta = match existing_meta {
        Some(meta) => meta,
        None => cursors_collection(state.engine.as_ref())?,
    };
    let own_rewind = state.engine.rewind_origin()?;
    let now_ms = kimmy_storage::physical_now_ms() as i64;
    let principal = auth.principal().user.as_str();

    // Step 2: Single atomic read-modify-write inside `write_batch`.
    let outcome = state.engine.write_batch(WriterHolder::Write, |scope| {
        // Under the writer this is answered of the newest state, which the commit takes to the disk with it.
        match state.engine.flushed_resolve(db, coll) {
            Ok(standing) if standing.meta == collection => {}
            Ok(_)
            | Err(kimmy_storage::StorageError::Core(kimmy_core::Error::CollectionNotFound {
                ..
            })) => return Ok(AtomicPutOutcome::CollectionChanged),
            Err(e) => return Err(e),
        }
        if let Some(key) = own_rewind {
            let rid = rewind_doc_id(key);
            if scope.get(&cursors_meta, &DocId::String(rid.clone()))?.is_none() {
                scope.insert(&cursors_meta, doc! { "_id": rid })?;
            }
        }

        let existing = scope.get(&cursors_meta, &doc_id)?.and_then(|d| parse_stored_cursor(&d));
        let existing_invalidation = match &existing {
            Some(stored) => evaluate_invalidation(&state.engine, &collection, stored, &rewinds)?,
            None => None,
        };

        let write_refresh_anchor = |scope: &mut kimmy_storage::WriteScope<'_>,
                                    base_token: &ResumeToken,
                                    base_seq: i64,
                                    witnessed_now: &VersionVector|
         -> kimmy_storage::Result<(StoredCursor, bool)> {
            let present = state.engine.present_retention_pass()?;
            let next_seq = base_seq.saturating_add(1);
            // Bumping `refreshSeq` guarantees the provisional write differs from any
            // previously stored document (even on same-ms back-to-back refreshes or
            // `{ resumeToken, refresh: true }`), so `replace` always mints a real
            // oplog anchor stamp.
            let provisional = cursor_to_document(
                db, coll, name, base_token, &rewinds, now_ms, principal, next_seq,
            );
            scope.replace(&cursors_meta, &doc_id, provisional, true)?;
            let anchor_stamp = scope.last_entry_stamp().ok_or_else(|| {
                kimmy_storage::StorageError::Corrupt(
                    "quiet cursor refresh wrote no oplog anchor".into(),
                )
            })?;
            let issued = issued_of(base_token);
            let mut delivered_new = effective_delivered(base_token);
            delivered_new.merge(witnessed_now);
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
                &rewinds,
                now_ms,
                principal,
                next_seq,
            );
            scope.replace(&cursors_meta, &doc_id, final_doc.clone(), true)?;
            let stored = parse_stored_cursor(&final_doc).ok_or_else(|| {
                kimmy_storage::StorageError::Corrupt("failed to parse written cursor".into())
            })?;
            Ok((stored, true))
        };

        match incoming {
            None => {
                // `refresh: true`-only branch.
                let Some(stored) = existing else {
                    return Ok(AtomicPutOutcome::NotFound);
                };
                if let Some(reason) = existing_invalidation {
                    return Ok(AtomicPutOutcome::Invalidated(reason));
                }
                let proof = quiet_proof.as_ref().expect("refresh-only branch built quiet_proof");
                // Abort refresh if a concurrent PUT changed the token or collection is not quiet.
                if stored.token != proof.token || !proof.proven_quiet {
                    return Ok(AtomicPutOutcome::Done {
                        stored: Box::new(stored),
                        advanced: false,
                        refreshed: false,
                        invalidation: None,
                    });
                }
                if let Some(witnessed_now) = delta_still_quiet(&state.engine, collection.id, proof)?
                {
                    let (updated, refreshed) = write_refresh_anchor(
                        scope,
                        &stored.token,
                        stored.refresh_seq,
                        &witnessed_now,
                    )?;
                    return Ok(AtomicPutOutcome::Done {
                        stored: Box::new(updated),
                        advanced: refreshed,
                        refreshed,
                        invalidation: None,
                    });
                }
                Ok(AtomicPutOutcome::Done {
                    stored: Box::new(stored),
                    advanced: false,
                    refreshed: false,
                    invalidation: None,
                })
            }
            Some(incoming_token) => {
                let should_write_incoming = match &existing {
                    None => true,
                    Some(stored) => {
                        if existing_invalidation == Some(CursorInvalidation::Rewound) {
                            if request.reset {
                                true
                            } else {
                                // Do not let retrying an identical or older pre-rewind token
                                // clear `Rewound` invalidation without `reset: true`.
                                incoming_token != stored.token
                                    && !is_strictly_older_on_engine(
                                        &state.engine,
                                        &incoming_token,
                                        &stored.token,
                                    )?
                            }
                        } else if existing_invalidation.is_some() || request.reset {
                            true
                        } else {
                            incoming_token != stored.token
                                && !is_strictly_older_on_engine(
                                    &state.engine,
                                    &incoming_token,
                                    &stored.token,
                                )?
                        }
                    }
                };

                let base_seq = existing.as_ref().map_or(0, |s| s.refresh_seq);
                let base_token = if should_write_incoming {
                    incoming_token.clone()
                } else {
                    existing.as_ref().expect("existing when not writing").token.clone()
                };

                // If `refresh: true` and the candidate token is the one we proved quiet
                // (and not still Rewound), write the anchor atomically in this batch.
                let can_refresh = request.refresh
                    && !(existing_invalidation == Some(CursorInvalidation::Rewound)
                        && !should_write_incoming)
                    && quiet_proof
                        .as_ref()
                        .is_some_and(|p| p.proven_quiet && p.token == base_token);

                if can_refresh
                    && let Some(proof) = quiet_proof.as_ref()
                    && let Some(witnessed_now) =
                        delta_still_quiet(&state.engine, collection.id, proof)?
                {
                    let (updated, refreshed) =
                        write_refresh_anchor(scope, &base_token, base_seq, &witnessed_now)?;
                    return Ok(AtomicPutOutcome::Done {
                        stored: Box::new(updated),
                        advanced: true,
                        refreshed,
                        invalidation: None,
                    });
                }

                if should_write_incoming {
                    let doc = cursor_to_document(
                        db,
                        coll,
                        name,
                        &incoming_token,
                        &rewinds,
                        now_ms,
                        principal,
                        base_seq,
                    );
                    scope.replace(&cursors_meta, &doc_id, doc.clone(), true)?;
                    let stored = parse_stored_cursor(&doc).ok_or_else(|| {
                        kimmy_storage::StorageError::Corrupt(
                            "failed to parse written cursor".into(),
                        )
                    })?;
                    Ok(AtomicPutOutcome::Done {
                        stored: Box::new(stored),
                        advanced: true,
                        refreshed: false,
                        invalidation: None,
                    })
                } else {
                    let stored = existing.expect("existing when not writing");
                    Ok(AtomicPutOutcome::Done {
                        stored: Box::new(stored),
                        advanced: false,
                        refreshed: false,
                        invalidation: existing_invalidation,
                    })
                }
            }
        }
    })?;

    match outcome {
        AtomicPutOutcome::CollectionChanged => Ok(None),
        AtomicPutOutcome::NotFound => {
            Err(ApiError::not_found(format!("durable cursor {name:?} not found on {db}.{coll}")))
        }
        AtomicPutOutcome::Invalidated(reason) => Err(ApiError::new(
            axum::http::StatusCode::GONE,
            crate::error::ErrorCode::ResumeTokenExpired,
            format!(
                "durable cursor {name:?} on {db}.{coll} was invalidated ({}); read again and \
                 commit a fresh resumeToken",
                reason.as_str()
            ),
        )),
        AtomicPutOutcome::Done { stored, advanced, refreshed, invalidation } => {
            // Evaluate invalidation AFTER `write_batch` commits so newly minted
            // refresh anchors are visible in `OPLOG_ARRIVAL_SEQ`.
            let invalidation = if advanced {
                evaluate_invalidation(&state.engine, &collection, &stored, &rewinds)?
            } else {
                invalidation
            };
            let invalidated = invalidation.is_some();
            let mut out = json!({
                "name": name,
                "database": db,
                "collection": coll,
                "resumeToken": stored.raw_token,
                "updatedAt": stored.updated_at_ms,
                "updatedBy": stored.updated_by,
                "advanced": advanced,
                "refreshed": refreshed,
                "invalidated": invalidated,
                "readAgain": invalidated,
            });
            if let Some(reason) = invalidation {
                out["invalidationReason"] = json!(reason.as_str());
            }
            Ok(Some(out))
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
    let collection = crate::exec::collection_to_follow(state, db, coll)?;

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
        CursorLagStats::default()
    } else {
        compute_cursor_lag(&state.engine, collection.id, &stored.token)?
    };

    Ok(render_cursor_status(&stored, invalidation, &lag))
}

/// List durable cursors registered on a collection
/// (`GET /v1/db/{db}/coll/{coll}/cursors`), using prefix-seek on
/// `cursor:{db}/{coll}/` and shared bounded lag scans across all cursors on the
/// collection.
pub fn list(state: &SharedState, auth: &Auth, db: &str, coll: &str) -> Result<Value, ApiError> {
    require_watch(auth, db, coll)?;
    let collection = crate::exec::collection_to_follow(state, db, coll)?;

    let Some(cursors_meta) = cursors_collection_if_any(&state.engine)? else {
        return Ok(json!({ "cursors": [], "count": 0 }));
    };

    let rewinds = active_rewinds(&state.engine, Some(&cursors_meta))?;
    let prefix = format!("{CURSOR_ID_PREFIX}{db}/{coll}/");
    let after = kimmy_core::keyenc::encode(&bson::Bson::String(prefix.clone()))?;
    let mut matching = Vec::new();
    kimmy_storage::blocking(|| {
        state.engine.for_each_doc_after(
            &cursors_meta,
            Some(&after),
            WalkScope::Request,
            |id, doc| {
                let DocId::String(raw) = &id else {
                    return Ok(false);
                };
                if !raw.starts_with(&prefix) {
                    return Ok(false);
                }
                if let Some(stored) = parse_stored_cursor(&doc) {
                    matching.push(stored);
                }
                Ok(true)
            },
        )
    })?;
    matching.sort_by(|a, b| a.name.cmp(&b.name));

    let mut invalidations = Vec::with_capacity(matching.len());
    let mut lags = vec![CursorLagStats::default(); matching.len()];
    let (next_pos, witnessed) = state.engine.position_and_witnessed()?;

    let mut arrival_jobs: Vec<(usize, u64, VersionVector)> = Vec::new();
    let mut foreign_jobs: Vec<(usize, VersionVector)> = Vec::new();
    let mut min_arrival_seq: Option<u64> = None;
    let mut min_foreign_from: Option<Hlc> = None;

    for (idx, stored) in matching.iter().enumerate() {
        let inv = evaluate_invalidation(&state.engine, &collection, stored, &rewinds)?;
        invalidations.push(inv);
        if inv.is_some() {
            continue;
        }
        match scan_anchor_for(&state.engine, &stored.token)? {
            CursorScanAnchor::SameIssuerArrival { seq, skip } => {
                if seq + 1 < next_pos {
                    min_arrival_seq =
                        Some(min_arrival_seq.map_or(seq + 1, |prev| prev.min(seq + 1)));
                    arrival_jobs.push((idx, seq, skip));
                }
            }
            CursorScanAnchor::ForeignVector { delivered } => {
                if let Some(from) = delivered.behind(&witnessed) {
                    min_foreign_from = Some(min_foreign_from.map_or(from, |prev| prev.min(from)));
                    foreign_jobs.push((idx, delivered));
                }
            }
        }
    }

    let now_ms = kimmy_storage::physical_now_ms();

    // Shared single bounded arrival scan for all same-issuer lagging cursors on this collection.
    if let Some(from_seq) = min_arrival_seq {
        let window = kimmy_storage::blocking(|| {
            state.engine.entries_after_arrival_bounded(
                from_seq,
                PENDING_ESTIMATE_CAP,
                WalkScope::Request,
                GET_LAG_SCAN_BUDGET,
                |seq, entry| {
                    entry.collection == collection.id
                        && is_cursor_visible_entry(entry)
                        && arrival_jobs.iter().any(|(_, c_seq, skip)| {
                            seq > *c_seq && skip.get(entry.stamp.origin()) < entry.stamp.hlc
                        })
                },
            )
        })?;
        for (idx, c_seq, skip) in &arrival_jobs {
            let mut count = 0u64;
            let mut oldest_ms: Option<u64> = None;
            for (seq, entry) in &window.entries {
                if *seq > *c_seq && skip.get(entry.stamp.origin()) < entry.stamp.hlc {
                    count += 1;
                    let ms = entry.stamp.hlc.wall_ms;
                    oldest_ms = Some(oldest_ms.map_or(ms, |prev| prev.min(ms)));
                }
            }
            lags[*idx] = CursorLagStats {
                lag_seconds: oldest_ms.map_or(0.0, |ms| now_ms.saturating_sub(ms) as f64 / 1e3),
                pending_entries: count,
                pending_entries_capped: !window.exhausted,
            };
        }
    }

    // Shared single bounded oplog scan for all foreign-issuer lagging cursors on this collection.
    if let Some(from_hlc) = min_foreign_from {
        let window = kimmy_storage::blocking(|| {
            state.engine.entries_for_delivery_bounded(
                from_hlc,
                PENDING_ESTIMATE_CAP,
                WalkScope::Request,
                GET_LAG_SCAN_BUDGET,
                |stamp| foreign_jobs.iter().all(|(_, d)| d.get(stamp.origin()) >= stamp.hlc),
                |entry| entry.collection != collection.id || !is_cursor_visible_entry(entry),
            )
        })?;
        for (idx, delivered) in &foreign_jobs {
            let mut count = 0u64;
            let mut oldest_ms: Option<u64> = None;
            for entry in &window.entries {
                if delivered.get(entry.stamp.origin()) < entry.stamp.hlc {
                    count += 1;
                    if oldest_ms.is_none() {
                        oldest_ms = Some(entry.stamp.hlc.wall_ms);
                    }
                }
            }
            lags[*idx] = CursorLagStats {
                lag_seconds: oldest_ms.map_or(0.0, |ms| now_ms.saturating_sub(ms) as f64 / 1e3),
                pending_entries: count,
                pending_entries_capped: !window.exhausted,
            };
        }
    }

    let out: Vec<Value> = matching
        .iter()
        .enumerate()
        .map(|(i, stored)| render_cursor_status(stored, invalidations[i], &lags[i]))
        .collect();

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
    let _collection = crate::exec::collection_to_follow(state, db, coll)?;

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
    if !rewinds.iter().all(|rewind| stored.known_rewinds.contains(rewind))
        || issued_in_superseded_epoch(&stored.token, &rewinds)
    {
        return Ok(WatchCursorStart::InvalidatedRewind { cursor_name: name.to_string() });
    }
    // Pass `&[]` for `rewinds`: `stored.known_rewinds` was checked above; passing
    // non-empty `rewinds` into `resume_verdict` would misclassify transient foreign
    // replication lag (`503 resume_not_yet`) as `Rewound` because watch tokens never
    // populate webhook-only `mark_told`.
    let verdict = state.engine.resume_verdict(collection.id, &stored.token, &[])?;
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
    // Always collect all rewind markers via O(rewinds) prefix-seek BEFORE scanning
    // cursors so `>= METRICS_MAX_CURSORS` cursors can never hide peer rewind markers.
    let rewinds = active_rewinds(&state.engine, Some(&cursors_meta))?;

    let cursor_after =
        kimmy_core::keyenc::encode(&bson::Bson::String(CURSOR_ID_PREFIX.to_string()))?;
    let mut cursors = Vec::new();
    kimmy_storage::blocking(|| {
        state.engine.for_each_doc_after(
            &cursors_meta,
            Some(&cursor_after),
            WalkScope::Request,
            |id, doc| {
                let DocId::String(raw) = &id else {
                    return Ok(false);
                };
                if !raw.starts_with(CURSOR_ID_PREFIX) {
                    return Ok(false);
                }
                if let Some(stored) = parse_stored_cursor(&doc) {
                    cursors.push(stored);
                    if cursors.len() >= METRICS_MAX_CURSORS {
                        return Ok(false);
                    }
                }
                Ok(true)
            },
        )
    })?;
    if cursors.is_empty() {
        return Ok(0);
    }

    let (next_pos, witnessed) = state.engine.position_and_witnessed()?;

    struct ArrivalCandidate {
        collection_id: CollectionId,
        seq: u64,
        skip: VersionVector,
    }
    struct ForeignCandidate {
        collection_id: CollectionId,
        delivered: VersionVector,
    }

    let mut arrival_candidates = Vec::new();
    let mut arrival_collections = BTreeSet::new();
    let mut min_arrival_seq: Option<u64> = None;

    let mut foreign_candidates = Vec::new();
    let mut foreign_collections = BTreeSet::new();
    let mut min_foreign_from: Option<Hlc> = None;

    for stored in &cursors {
        let Ok(resolved) = state.engine.flushed_resolve(&stored.database, &stored.collection)
        else {
            continue;
        };
        let collection = resolved.meta;
        if evaluate_invalidation(&state.engine, &collection, stored, &rewinds)?.is_some() {
            continue;
        }
        match scan_anchor_for(&state.engine, &stored.token)? {
            CursorScanAnchor::SameIssuerArrival { seq, skip } => {
                if seq + 1 < next_pos {
                    min_arrival_seq =
                        Some(min_arrival_seq.map_or(seq + 1, |prev| prev.min(seq + 1)));
                    arrival_collections.insert(collection.id);
                    arrival_candidates.push(ArrivalCandidate {
                        collection_id: collection.id,
                        seq,
                        skip,
                    });
                }
            }
            CursorScanAnchor::ForeignVector { delivered } => {
                if let Some(from) = delivered.behind(&witnessed) {
                    min_foreign_from = Some(min_foreign_from.map_or(from, |prev| prev.min(from)));
                    foreign_collections.insert(collection.id);
                    foreign_candidates
                        .push(ForeignCandidate { collection_id: collection.id, delivered });
                }
            }
        }
    }

    let mut oldest_wall_ms: Option<u64> = None;

    if let Some(from_seq) = min_arrival_seq {
        let window = kimmy_storage::blocking(|| {
            state.engine.entries_after_arrival_bounded(
                from_seq,
                METRICS_ARRIVAL_LIMIT,
                WalkScope::Request,
                METRICS_LAG_SCAN_BUDGET,
                |seq, entry| {
                    is_cursor_visible_entry(entry)
                        && arrival_collections.contains(&entry.collection)
                        && arrival_candidates.iter().any(|c| {
                            c.collection_id == entry.collection
                                && seq > c.seq
                                && c.skip.get(entry.stamp.origin()) < entry.stamp.hlc
                        })
                },
            )
        })?;
        if let Some(ms) = window.entries.iter().map(|(_, e)| e.stamp.hlc.wall_ms).min() {
            oldest_wall_ms = Some(oldest_wall_ms.map_or(ms, |prev| prev.min(ms)));
        }
    }

    if let Some(from_hlc) = min_foreign_from {
        // OPLOG is ordered by (HLC, origin) ascending, so the very first kept entry
        // across all lagging foreign cursors has the smallest HLC (maximum lag).
        let window = kimmy_storage::blocking(|| {
            state.engine.entries_for_delivery_bounded(
                from_hlc,
                1,
                WalkScope::Request,
                METRICS_LAG_SCAN_BUDGET,
                |stamp| {
                    foreign_candidates.iter().all(|c| c.delivered.get(stamp.origin()) >= stamp.hlc)
                },
                |entry| {
                    !is_cursor_visible_entry(entry)
                        || !foreign_collections.contains(&entry.collection)
                        || !foreign_candidates.iter().any(|c| {
                            c.collection_id == entry.collection
                                && c.delivered.get(entry.stamp.origin()) < entry.stamp.hlc
                        })
                },
            )
        })?;
        if let Some(oldest) = window.entries.first() {
            let ms = oldest.stamp.hlc.wall_ms;
            oldest_wall_ms = Some(oldest_wall_ms.map_or(ms, |prev| prev.min(ms)));
        }
    }

    let Some(oldest_ms) = oldest_wall_ms else {
        return Ok(0);
    };
    let now_ms = kimmy_storage::physical_now_ms();
    Ok(now_ms.saturating_sub(oldest_ms))
}

#[cfg(test)]
mod tests {
    use kimmy_core::Stamp;

    use super::*;

    #[test]
    fn a_cursor_of_a_collection_that_keeps_changing_is_refused_and_one_that_settles_is_written() {
        let limit = std::time::Duration::from_millis(20);
        let refused = until_the_collection_stands(limit, || Ok(None::<()>)).unwrap_err();
        assert_eq!(refused.status, axum::http::StatusCode::SERVICE_UNAVAILABLE);
        let mut left = 3;
        let written = until_the_collection_stands(limit, || {
            left -= 1;
            Ok((left == 0).then_some("written"))
        });
        assert_eq!(written.unwrap(), "written");
        // An attempt that waited longer than the limit, and met one change.
        let mut first = true;
        let written = until_the_collection_stands(limit, || {
            if std::mem::take(&mut first) {
                std::thread::sleep(limit * 2);
                return Ok(None);
            }
            Ok(Some("written"))
        });
        assert_eq!(written.unwrap(), "written");
    }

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

        assert!(is_strictly_older_by_vector(&t1, &t2), "t1 is strictly older than t2");
        assert!(!is_strictly_older_by_vector(&t2, &t1), "t2 advances t1");
        assert!(!is_strictly_older_by_vector(&t2, &t2), "equal token is not strictly older");
        assert!(is_strictly_older_by_vector(&t2, &t3), "t2 is covered by t3 with extra origin");
        assert!(!is_strictly_older_by_vector(&t3, &t2), "t3 advances t2 with new origin");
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
