//! Webhook subscriptions: the registry and its API.
//!
//! Delivery is not here — this is registration only. A subscription written
//! here is what a dispatcher will later read.
//!
//! # The registry is an ordinary collection
//!
//! `__kimmy.__webhooks`, alongside `__users`. That is not laziness: being a
//! collection means a subscription **replicates** to every node, is included in
//! a **backup**, comes back on **restore**, and is visible to the same
//! tooling as any other document — none of which a bespoke table would get
//! without writing each one again.
//!
//! Replication is also load-bearing rather than incidental: every node needs to
//! see every subscription, because ownership is derived from the live member
//! set and any node may end up delivering this one.
//!
//! # The secret is generated, never supplied
//!
//! Each subscription gets a signing secret so a receiver can tell a genuine
//! delivery from anything else that can reach its URL. It is returned **once**,
//! at registration, and never again — listing subscriptions does not include
//! it. A caller who loses it re-registers. Storing something a caller chose
//! would invite reuse of a password.

use bson::raw::RawBsonRef;
use bson::{Document, RawDocument, RawDocumentBuf, doc};
use kimmy_auth::Action;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::egress::EgressPolicy;
use crate::error::ApiError;
use crate::filter_memory::{LIGHT_BYTES, counted};
use crate::semantic::{ResolvedSemantic, SEMANTIC_MATCH, SemanticInput, VECTOR_CONFIG_CHANGED};
use crate::state::{Auth, SharedState};

/// System database and collection holding subscriptions.
pub const WEBHOOKS_DB: &str = "__kimmy";
pub const WEBHOOKS_COLLECTION: &str = "__webhooks";

/// Which operations a subscription wants.
///
/// Absent means every *document* operation (`insert`, `update`, `replace`, `delete`), which is what a
/// caller who did not think about it almost certainly wants. `conflictResolved` and `outReplaced` are
/// never in that default: a subscription that does not name one is not sent it, so a new event type
/// cannot arrive at a receiver that was registered before it existed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WebhookOperation {
    Insert,
    Update,
    Replace,
    Delete,
    /// A write the merge of a `field` collection lost (Q7). Opt-in only.
    #[serde(rename = "conflictResolved")]
    ConflictResolved,
    /// A write a replacing `$out` made late (ADR-272). Opt-in only.
    #[serde(rename = "outReplaced")]
    OutReplaced,
    /// A document whose embedded vector matched a semantic subscription's threshold. Opt-in only.
    #[serde(rename = "semanticMatch")]
    SemanticMatch,
}

impl WebhookOperation {
    fn parse(name: &str) -> Result<Self, ApiError> {
        match name {
            "insert" => Ok(Self::Insert),
            "update" => Ok(Self::Update),
            "replace" => Ok(Self::Replace),
            "delete" => Ok(Self::Delete),
            "conflictResolved" => Ok(Self::ConflictResolved),
            "outReplaced" => Ok(Self::OutReplaced),
            "semanticMatch" => Ok(Self::SemanticMatch),
            other => Err(ApiError::bad_request(format!(
                "unknown operation {other:?}; expected insert, update, replace, delete, conflictResolved, outReplaced or semanticMatch"
            ))),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Insert => "insert",
            Self::Update => "update",
            Self::Replace => "replace",
            Self::Delete => "delete",
            Self::ConflictResolved => "conflictResolved",
            Self::OutReplaced => "outReplaced",
            Self::SemanticMatch => SEMANTIC_MATCH,
        }
    }
}

/// A registered subscription, as stored.
#[derive(Clone, Debug, PartialEq)]
pub struct Subscription {
    pub id: String,
    pub database: String,
    pub collection: String,
    pub url: String,
    /// Empty means every operation.
    pub operations: Vec<WebhookOperation>,
    /// Optional server-side filter predicate evaluated before delivery.
    pub filter: Option<Document>,
    /// Maximum consecutive delivery failures before giving up (`None` = retry forever).
    pub max_attempts: Option<u32>,
    /// Optional collection in the same database where dead-lettered events are written.
    pub dead_letter_collection: Option<String>,
    /// Optional resolved semantic subscription specification.
    pub semantic: Option<ResolvedSemantic>,
    /// HMAC key for signing deliveries. Never returned after registration.
    pub secret: String,
    /// The receiver keeps a token (`receiverToken: true`): every delivery names where it stands, and it is sent the
    /// documents and the values of a lost write. One that keeps none is sent neither.
    pub receiver_token: bool,
    /// Who registered it, for the audit trail. A subscription outlives the
    /// token that created it, so the record of who asked for it matters.
    pub created_by: String,
    pub created_ms: u64,
}

impl Subscription {
    fn to_document(&self) -> Document {
        let mut doc = doc! {
            "_id": self.id.clone(),
            "database": self.database.clone(),
            "collection": self.collection.clone(),
            "url": self.url.clone(),
            "operations": self.operations.iter().map(|o| o.name()).collect::<Vec<_>>(),
            "secret": self.secret.clone(),
            "receiverToken": self.receiver_token,
            "createdBy": self.created_by.clone(),
            "createdMs": self.created_ms as i64,
        };
        if let Some(filter) = &self.filter {
            doc.insert("filter", filter.clone());
        }
        if let Some(max_attempts) = self.max_attempts {
            doc.insert("maxAttempts", i64::from(max_attempts));
        }
        if let Some(dlq) = &self.dead_letter_collection {
            doc.insert("deadLetterCollection", dlq.clone());
        }
        if let Some(semantic) = &self.semantic {
            doc.insert("semantic", semantic.to_bson_doc());
        }
        doc
    }

    /// The public view: everything except the secret.
    fn to_json(doc: &Document) -> Value {
        let mut out = json!({
            "id": doc.get_str("_id").unwrap_or_default(),
            "database": doc.get_str("database").unwrap_or_default(),
            "collection": doc.get_str("collection").unwrap_or_default(),
            "url": doc.get_str("url").unwrap_or_default(),
            "operations": doc
                .get_array("operations")
                .map(|a| a.iter().filter_map(|v| v.as_str()).collect::<Vec<_>>())
                .unwrap_or_default(),
            // What the dispatcher reads: a subscription stored with no field keeps no token.
            "receiverToken": doc.get_bool("receiverToken").unwrap_or(false),
            "createdBy": doc.get_str("createdBy").unwrap_or_default(),
            "createdMs": doc.get_i64("createdMs").unwrap_or_default(),
        });
        if let Ok(filter) = doc.get_document("filter") {
            out["filter"] = crate::json::document_to_json(filter);
        }
        if let Some(max_attempts) = stored_max_attempts(doc) {
            out["maxAttempts"] = json!(max_attempts);
        }
        if let Ok(dlq) = doc.get_str("deadLetterCollection") {
            out["deadLetterCollection"] = json!(dlq);
        }
        if let Ok(semantic) = doc.get_document("semantic") {
            out["semantic"] = ResolvedSemantic::to_public_json(semantic);
        }
        out
    }
}

/// Read `maxAttempts` from a stored subscription document (`i64` or `i32`, `>= 1`).
pub(crate) fn stored_max_attempts(doc: &Document) -> Option<u32> {
    match doc.get("maxAttempts") {
        Some(bson::Bson::Int64(n)) if *n >= 1 && *n <= i64::from(u32::MAX) => Some(*n as u32),
        Some(bson::Bson::Int32(n)) if *n >= 1 => Some(*n as u32),
        _ => None,
    }
}

/// What a caller sends to register one.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegisterRequest {
    pub url: String,
    #[serde(default, deserialize_with = "crate::json::non_null_field")]
    pub operations: Option<Vec<String>>,
    /// `receiverToken: true` registers a receiver that keeps a token, and is sent documents and the values of a lost
    /// write; without it (or `false`) a receiver is sent neither. `null` is refused, as a missing value is not.
    #[serde(default, rename = "receiverToken")]
    pub receiver_token: bool,
    /// Optional KimmyDB filter predicate evaluated server-side before delivery.
    #[serde(default, deserialize_with = "crate::json::non_null_field")]
    pub filter: Option<Value>,
    /// Maximum consecutive delivery failures before giving up (`>= 1`; absent = retry forever).
    #[serde(default, rename = "maxAttempts", deserialize_with = "crate::json::non_null_field")]
    pub max_attempts: Option<u32>,
    /// Optional collection in the same database where dead-lettered events are written (requires `maxAttempts`).
    #[serde(
        default,
        rename = "deadLetterCollection",
        deserialize_with = "crate::json::non_null_field"
    )]
    pub dead_letter_collection: Option<String>,
    /// Optional semantic subscription specification (`{ query | vector, minScore }`).
    #[serde(default, deserialize_with = "crate::json::non_null_field")]
    pub semantic: Option<Value>,
}

/// A nullable patch field distinguishing absent (keep existing), explicit `null`
/// (clear existing), and a present value (replace existing).
#[derive(Clone, Debug, Default, PartialEq)]
pub enum PatchField<T> {
    #[default]
    Absent,
    Clear,
    Set(T),
}

fn deserialize_patch_field<'de, D, T>(deserializer: D) -> Result<PatchField<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::Deserialize<'de>,
{
    match Option::<T>::deserialize(deserializer)? {
        Some(v) => Ok(PatchField::Set(v)),
        None => Ok(PatchField::Clear),
    }
}

/// What a caller sends to update an existing subscription (`PATCH`).
#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct UpdateRequest {
    #[serde(default, deserialize_with = "crate::json::non_null_field")]
    pub url: Option<String>,
    #[serde(default, deserialize_with = "crate::json::non_null_field")]
    pub operations: Option<Vec<String>>,
    /// Set or replace the server-side filter, or pass `null` to clear it.
    #[serde(default, deserialize_with = "deserialize_patch_field")]
    pub filter: PatchField<Value>,
    /// Set or replace `maxAttempts` (`>= 1`), or pass `null` to clear it.
    #[serde(default, rename = "maxAttempts", deserialize_with = "deserialize_patch_field")]
    pub max_attempts: PatchField<u32>,
    /// Set or replace `deadLetterCollection`, or pass `null` to clear it.
    #[serde(
        default,
        rename = "deadLetterCollection",
        deserialize_with = "deserialize_patch_field"
    )]
    pub dead_letter_collection: PatchField<String>,
    /// Set or replace the semantic subscription specification, or pass `null` to clear it.
    #[serde(default, deserialize_with = "deserialize_patch_field")]
    pub semantic: PatchField<Value>,
}

fn validate_max_attempts(max_attempts: u32) -> Result<(), ApiError> {
    if max_attempts == 0 {
        return Err(ApiError::bad_request("maxAttempts must be at least 1"));
    }
    Ok(())
}

fn validate_dlq_name(db: &str, source_coll: &str, dlq: &str) -> Result<(), ApiError> {
    if db.starts_with("__") {
        return Err(ApiError::bad_request(
            "deadLetterCollection cannot be configured on a system database",
        ));
    }
    kimmy_core::Error::validate_name(dlq)?;
    kimmy_core::Error::refuse_stage_name(dlq)?;
    if kimmy_core::summary_meta::is_any_shadow(dlq) {
        return Err(ApiError::bad_request(format!(
            "deadLetterCollection cannot target shadow collection \"{dlq}\""
        )));
    }
    if dlq == source_coll {
        return Err(ApiError::bad_request(format!(
            "deadLetterCollection cannot be the webhook source collection \"{source_coll}\""
        )));
    }
    Ok(())
}

/// Check RBAC for `deadLetterCollection`, matching `$out`/`$merge`:
/// requires `write` if the collection already exists, or `write` + `ddl` if it does not.
/// Returns `Ok(true)` if the collection currently exists, `Ok(false)` if it must be created.
fn authorize_dlq(state: &SharedState, auth: &Auth, db: &str, dlq: &str) -> Result<bool, ApiError> {
    auth.require(Action::Write, db, Some(dlq))?;
    match crate::exec::collection_for_write(state, db, dlq) {
        Ok(_) => Ok(true),
        Err(err) if err.status == axum::http::StatusCode::NOT_FOUND => {
            auth.require(Action::Ddl, db, Some(dlq))?;
            Ok(false)
        }
        Err(err) => Err(err),
    }
}

/// Ensure `deadLetterCollection` exists in `db`, enforcing `write` + `ddl` if creation is needed.
fn ensure_dlq_collection(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    dlq: &str,
) -> Result<(), ApiError> {
    if !authorize_dlq(state, auth, db, dlq)? {
        match kimmy_storage::blocking(|| state.engine.create_collection(db, dlq)) {
            Ok(_) => {}
            Err(kimmy_storage::StorageError::Core(kimmy_core::Error::CollectionExists {
                ..
            })) => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

/// Look up the registry collection if it exists, without creating it.
fn registry_if_any(state: &SharedState) -> Result<Option<kimmy_storage::CollectionMeta>, ApiError> {
    match state.engine.get_collection(WEBHOOKS_DB, WEBHOOKS_COLLECTION) {
        Ok(meta) => Ok(Some(meta)),
        Err(kimmy_storage::StorageError::Core(kimmy_core::Error::CollectionNotFound {
            ..
        })) => Ok(None),
        Err(e) => Err(ApiError::from(e)),
    }
}

/// Ensure the registry collection exists, and hand back its metadata.
fn registry(state: &SharedState) -> Result<kimmy_storage::CollectionMeta, ApiError> {
    match registry_if_any(state)? {
        Some(meta) => Ok(meta),
        // `create_system_collection`, not `create_collection`: the `__` prefix
        // is reserved and the ordinary path refuses it ([ADR-017]), which is
        // what stops a user creating something that collides with an internal
        // collection. This is the sanctioned way in, the same one the user
        // store uses.
        //
        // Created on first use rather than at startup, so a node that never
        // registers a webhook never grows the collection.
        None => Ok(state.engine.create_system_collection(WEBHOOKS_DB, WEBHOOKS_COLLECTION)?),
    }
}

/// Count registered semantic webhooks on `(db, coll)` for enforcing
/// `vector.max_semantic_subscriptions`. Runs the registry walk under `kimmy_storage::blocking`.
pub(crate) fn count_semantic_webhooks(
    state: &SharedState,
    db: &str,
    coll: &str,
) -> Result<usize, ApiError> {
    let Some(meta) = registry_if_any(state)? else {
        return Ok(0);
    };
    let mut count = 0usize;
    // Three fields of each record: no filter is decoded, which for many requests at one time ended
    // a small member.
    kimmy_storage::blocking(|| {
        state.engine.for_each_body(&meta, kimmy_storage::WalkScope::Request, |body| {
            let matches = RawDocument::from_bytes(body).is_ok_and(|record| {
                record.get_str("database").is_ok_and(|d| d == db)
                    && record.get_str("collection").is_ok_and(|c| c == coll)
                    && record.get_document("semantic").is_ok()
            });
            if matches {
                count += 1;
            }
            Ok(true)
        })
    })?;
    Ok(count)
}

/// A subscription id, unique without coordination.
fn new_id() -> String {
    format!("wh_{}", uuid::Uuid::new_v4().simple())
}

/// A signing secret.
fn new_secret() -> String {
    // Two v4 UUIDs' worth of randomness, hex-encoded: 256 bits from the same
    // CSPRNG the node ids come from, with no new dependency.
    format!("{}{}", uuid::Uuid::new_v4().simple(), uuid::Uuid::new_v4().simple())
}

/// Register a webhook on a collection.
pub async fn register(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    request: &RegisterRequest,
    policy: &EgressPolicy,
) -> Result<Value, ApiError> {
    // The `webhook` action, not `watch`: this hands out an ongoing egress path
    // rather than a stream the caller holds. See `Action::Webhook`.
    auth.require(Action::Webhook, db, Some(coll))?;
    let mut operations = match &request.operations {
        Some(names) => {
            names.iter().map(|n| WebhookOperation::parse(n)).collect::<Result<Vec<_>, _>>()?
        }
        None => Vec::new(),
    };
    let semantic_input = match &request.semantic {
        Some(value) => {
            auth.require(Action::Search, db, Some(coll))?;
            if operations.is_empty() {
                operations.push(WebhookOperation::SemanticMatch);
            } else if !operations.contains(&WebhookOperation::SemanticMatch) {
                return Err(ApiError::bad_request(
                    "semantic subscription requires operations to include semanticMatch",
                ));
            }
            Some(SemanticInput::from_json_value(value)?)
        }
        None => {
            if operations.contains(&WebhookOperation::SemanticMatch) {
                return Err(ApiError::bad_request(
                    "operations includes semanticMatch, which requires the semantic field",
                ));
            }
            None
        }
    };
    // The collection has to exist. Registering against a name that does not
    // would otherwise sit silently, delivering nothing, until someone noticed.
    let collection = crate::exec::collection(state, db, coll)?;
    // `mergePolicy` is fixed at creation, so a `document` collection can never lose a write to a
    // field-level merge and a subscription to the event could only sit silent: refused, as every
    // request the node cannot honour is.
    if operations.contains(&WebhookOperation::ConflictResolved)
        && collection.merge_policy != kimmy_core::MergePolicy::Field
    {
        return Err(ApiError::bad_request(format!(
            "conflictResolved needs a collection whose mergePolicy is \"field\"; \"{db}\".\"{coll}\" \
             is \"document\", so it never loses a write to a merge and the subscription could not deliver"
        )));
    }

    let (filter, filter_bytes) = match &request.filter {
        Some(value) => {
            let (filter_doc, filter) = crate::event_filter::EventFilter::from_json(value)?;
            state.filter_memory().webhook_may_take(filter.held_bytes())?;
            (Some(filter_doc), filter.held_bytes())
        }
        None => (None, 0),
    };

    if let Some(max_attempts) = request.max_attempts {
        validate_max_attempts(max_attempts)?;
    }
    if let Some(dlq) = &request.dead_letter_collection {
        if request.max_attempts.is_none() {
            return Err(ApiError::bad_request(
                "deadLetterCollection requires maxAttempts to be set",
            ));
        }
        validate_dlq_name(db, coll, dlq)?;
        authorize_dlq(state, auth, db, dlq)?;
    }

    let semantic = match semantic_input {
        Some(input) => {
            let Some(vec_config) = collection.vector.clone() else {
                return Err(ApiError::bad_request(format!(
                    "collection {coll:?} has no vector configuration; configure vectors before \
                     creating a semantic webhook"
                )));
            };
            crate::semantic::precheck_semantic_cap(state, db, coll)?;
            Some(ResolvedSemantic::resolve(state, &vec_config, input).await?)
        }
        None => None,
    };

    // Checked here so a bad URL fails while the person who typed it is
    // watching. It is checked again before every delivery, because a name that
    // resolves publicly now can resolve inward later. The lookup runs on the
    // blocking pool, so a resolver that does not answer holds this request,
    // under the request's own deadline, and not the worker serving others.
    policy.check_for_request(&request.url).await.map_err(ApiError::egress)?;

    if let Some(dlq) = &request.dead_letter_collection {
        ensure_dlq_collection(state, auth, db, dlq)?;
    }

    let subscription = Subscription {
        id: new_id(),
        database: db.to_string(),
        collection: coll.to_string(),
        url: request.url.clone(),
        operations,
        filter,
        max_attempts: request.max_attempts,
        dead_letter_collection: request.dead_letter_collection.clone(),
        semantic,
        secret: new_secret(),
        receiver_token: request.receiver_token,
        created_by: auth.principal().user.clone(),
        created_ms: kimmy_storage::physical_now_ms(),
    };

    // Both system collections exist before the transaction: creating one is
    // the node's bookkeeping, not this request's effect.
    let meta = registry(state)?;
    let progress = crate::dispatch::progress_collection(state)?;

    // Both locks are awaited without a thread, in the order of [`room_for_filter`]: room to read,
    // `webhook_filters_lock`, `semantic_cap_lock`, writer.
    // The walk under `webhook_filters_lock` reads each registration whole, one after the other.
    let _room = if filter_bytes >= LIGHT_BYTES {
        room_for_longest(state, &meta, kimmy_storage::WalkScope::Request).await?
    } else {
        None
    };
    let _filters_guard = room_for_filter(state, &meta, filter_bytes, None).await?;

    // Serialize the authoritative semantic cap check with the commit so concurrent `POST`,
    // `PATCH`, and WebSocket semantic subscriptions can never race past the cap.
    let _cap_guard = match subscription.semantic {
        Some(_) => Some(state.semantic_cap_lock.lock().await),
        None => None,
    };
    if subscription.semantic.is_some() {
        crate::semantic::check_webhook_cap_locked(state, db, coll)?;
    }

    // The subscription and its progress in one transaction (ADR-192), and the
    // progress starts from *now*, not from the beginning of the retained
    // oplog.
    //
    // Without the seed a webhook registered on a busy collection is answered
    // with up to `oplog_retention_secs` of history the moment it is created —
    // a surprise flood of events the caller did not ask for and, on a large
    // collection, a stampede at whatever endpoint they just wired up. Change
    // streams behave the same way: you subscribe to hear what happens next.
    //
    // Seeded by recording the current version vector as already-delivered,
    // which needs no special case in the dispatcher: it is simply a
    // subscription that is already caught up. Read under the writer, so no
    // commit lands between the reading and the seed; and in the same commit
    // as the subscription, so the dispatcher never sees one without the
    // other. The seed was its own commit, after the subscription's, and a
    // failure in it was logged and answered `200`, leaving a subscription
    // that replayed history.
    //
    // **The baseline**: the seed also stores `endedThrough`, the removal time T of the collection as this member reads
    // it, where that removal is complete, and nothing where it is pending: the subscription is told of no removal it
    // was registered after, and of every one it was not. A receiver that keeps a token takes it into its first `to`.
    // Off the async worker: cloning and BSON-encoding a large filter inside `write_batch` runs
    // between `begin_write` and `commit`.
    kimmy_storage::blocking(|| {
        state.engine.write_batch(kimmy_storage::WriterHolder::Write, |scope| {
            let now = state.engine.version_vector()?;
            let baseline = match state.engine.removal_time(db, coll)? {
                kimmy_storage::RemovalTime::Complete(t) => Some(t),
                _ => None,
            };
            let (id, seed) =
                crate::dispatch::progress_seed(state, &subscription.id, &now, baseline);
            let (registered_id, registered) =
                crate::dispatch::registered_record(&subscription.id, &now);
            scope.insert(&meta, subscription.to_document())?;
            scope.replace(&progress, &id, seed, true)?;
            scope.replace(&progress, &registered_id, registered, true)?;
            Ok(())
        })
    })?;
    drop((_cap_guard, _filters_guard));

    tracing::warn!(
        target: "kimmy::audit",
        user = %subscription.created_by,
        action = "RegisterWebhook",
        db = %db,
        collection = %coll,
        url = %subscription.url,
        subscription = %subscription.id,
        decision = "allow",
        "webhook registered"
    );

    // The secret appears here and nowhere else, ever.
    Ok(json!({
        "id": subscription.id,
        "url": subscription.url,
        "secret": subscription.secret,
        "note": "the secret is shown once and cannot be retrieved later",
    }))
}

/// Build the public view of a stored subscription document with live delivery status.
///
/// `live_vector_fp` is `Some(meta.vector.map(VectorConfig::fingerprint))` when the target
/// collection exists, or `None` when the collection does not exist (so a dropped collection does
/// not falsely report `semanticInvalidated`).
fn listed_json(
    state: &SharedState,
    document: &Document,
    live_vector_fp: Option<Option<u64>>,
) -> Value {
    let mut listed = Subscription::to_json(document);
    // N1's wait: the nodes this member waits for, since when, and whether the member list holds
    // them. Empty where it waits for nothing.
    listed["waitingOn"] = crate::dispatch::waiting_on(state, &listed["id"]);
    // Why a subscription whose receiver this member cannot reach now is waiting, present only while it is:
    // since when, the last answer, and what it owes.
    if let Some(unreachable) = crate::dispatch::unreachable_of(state, &listed["id"]) {
        listed["unreachable"] = unreachable;
    }
    // Hold (a): why a drop's `invalidate` waits, present only while it does: the change held above this
    // member's cap that it waits for, and since when.
    if let Some(held) = crate::dispatch::drop_notice_held_of(state, &listed["id"]) {
        listed["dropNoticeHeld"] = held;
    }
    if let Some(live_fp) = live_vector_fp
        && let Ok(sem_doc) = document.get_document("semantic")
        && let Ok(fp_bits) = sem_doc.get_i64("configFingerprint")
        && live_fp != Some(fp_bits as u64)
    {
        listed["semanticInvalidated"] = json!({ "reason": VECTOR_CONFIG_CHANGED });
    }
    listed
}

/// Live vector configuration fingerprint of `(db, coll)`, or `None` if the collection does not
/// exist.
fn live_vector_fingerprint(state: &SharedState, db: &str, coll: &str) -> Option<Option<u64>> {
    crate::exec::collection(state, db, coll)
        .ok()
        .map(|meta| meta.vector.as_ref().map(kimmy_core::VectorConfig::fingerprint))
}

/// A stored registration without its filter, and the filter as it is stored. Decoded, a filter
/// takes many times its bytes, and one who lists or removes needs none of it. Where there is one, the
/// document has an empty filter in its place.
fn apart(body: &[u8]) -> Result<(Document, Option<&RawDocument>), ApiError> {
    let unreadable = |e: bson::error::Error| ApiError::internal(format!("webhook record: {e}"));
    let mut rest = RawDocumentBuf::new();
    let mut filter = None;
    for field in RawDocument::from_bytes(body).map_err(unreadable)?.iter_elements() {
        let field = field.map_err(unreadable)?;
        let value = field.value().map_err(unreadable)?;
        match (field.key().as_str(), value) {
            ("filter", RawBsonRef::Document(of)) => {
                filter = Some(of);
                rest.append(field.key(), &*RawDocumentBuf::new());
            }
            (_, value) => rest.append(field.key(), value),
        }
    }
    Ok((kimmy_core::document_of_body(rest.as_bytes()).map_err(unreadable)?, filter))
}

/// One webhook of a listing: `entry`, with the filter written from its stored bytes where it has one.
struct Listed<'a>(&'a Value, Option<&'a RawDocument>);

impl Serialize for Listed<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(None)?;
        for (key, value) in self.0.as_object().into_iter().flatten() {
            match self.1 {
                Some(filter) if key == "filter" => {
                    map.serialize_entry(key, &crate::json::RawDocJson(filter))?;
                }
                _ => map.serialize_entry(key, value)?,
            }
        }
        map.end()
    }
}

/// The answer that lists the subscriptions on a collection, as the text it is sent as. Secrets are
/// never included. A listing of long records waits for the room that the longest of them takes to
/// read, as a change to it does.
pub async fn listing(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
) -> Result<Vec<u8>, ApiError> {
    auth.require(Action::Webhook, db, Some(coll))?;

    let meta = registry(state)?;
    let mut longest = 0;
    each_of(state, &meta, db, coll, |body| {
        longest = longest.max(body.len());
        Ok(())
    })?;
    let _room = state.filter_memory().room_to_read(longest).await;
    write_listing(state, &meta, db, coll)
}

/// Give `f` the stored body of each registration of `db.coll`.
fn each_of(
    state: &SharedState,
    meta: &kimmy_storage::CollectionMeta,
    db: &str,
    coll: &str,
    mut f: impl FnMut(&[u8]) -> Result<(), ApiError>,
) -> Result<(), ApiError> {
    let mut failed = None;
    // The whole registry, every collection's subscriptions, which clients add:
    // off the async worker, as the scrape's count of it is (ADR-199).
    kimmy_storage::blocking(|| {
        state.engine.for_each_body(meta, kimmy_storage::WalkScope::Request, |body| {
            // One that cannot be read at all goes to `f`, which says so.
            let of_it = RawDocument::from_bytes(body).map_or(true, |record| {
                record.get_str("database").is_ok_and(|d| d == db)
                    && record.get_str("collection").is_ok_and(|c| c == coll)
            });
            if of_it {
                failed = f(body).err();
            }
            Ok(failed.is_none())
        })
    })?;
    failed.map_or(Ok(()), Err)
}

/// The text of [`listing`], written record by record: no filter is decoded, and no two records are
/// held.
fn write_listing(
    state: &SharedState,
    meta: &kimmy_storage::CollectionMeta,
    db: &str,
    coll: &str,
) -> Result<Vec<u8>, ApiError> {
    let live_fp = live_vector_fingerprint(state, db, coll);
    let mut out = b"{\"webhooks\":[".to_vec();
    let mut count = 0usize;
    each_of(state, meta, db, coll, |body| {
        let (document, filter) = apart(body)?;
        let entry = listed_json(state, &document, live_fp);
        if count > 0 {
            out.push(b',');
        }
        count += 1;
        serde_json::to_writer(&mut out, &Listed(&entry, filter))
            .map_err(|e| ApiError::internal(format!("webhook listing: {e}")))
    })?;
    out.extend_from_slice(format!("],\"count\":{count}}}").as_bytes());
    Ok(out)
}

/// Refuse a filter of `bytes` for which the filters of the other registered subscriptions, those but
/// `itself`, leave no room ([`crate::filter_memory`]). One that takes no more than that of `itself`
/// does now is not refused for the others: a member can have more of them than fit, and it must be
/// possible to make them smaller. `bytes` is no more than the whole share, which was asked first.
/// The guard is held until it has been committed.
///
/// **The order in which these are waited for**, and none is asked for by one who holds a later one:
/// the room to read ([`crate::filter_memory::FilterMemory::room_to_read`]), this lock, the lock of
/// the semantic cap, the writer. The first three are waited for without a thread: who holds one of
/// the two locks walks the whole registry under it, and as many waiting as the runtime has threads
/// stopped the node from answering anything. The room is asked for once: a second share of it,
/// asked for with one in hand, could be waited for by all who have the first.
async fn room_for_filter<'a>(
    state: &'a SharedState,
    meta: &kimmy_storage::CollectionMeta,
    bytes: usize,
    itself: Option<&kimmy_core::DocId>,
) -> Result<Option<tokio::sync::MutexGuard<'a, ()>>, ApiError> {
    if bytes < LIGHT_BYTES {
        return Ok(None);
    }
    let guard = state.webhook_filters_lock.lock().await;
    let share = state.filter_memory().of_webhooks();
    // A filter that is over the whole share by its values alone is not parsed: what is asked of it
    // is only that it is over, and parsed it would take as much again as its record.
    let takes = |document: &Document| {
        let Ok(raw) = document.get_document("filter") else { return 0 };
        let at_least = kimmy_query::filter::held_at_least(raw);
        if at_least > share {
            return at_least;
        }
        let filter = crate::event_filter::EventFilter::from_document(raw).ok();
        filter.map_or(0, |filter| counted(filter.held_bytes()))
    };
    // The reads and the parsing of what they find are off the async worker.
    kimmy_storage::blocking(|| {
        if let Some(id) = itself
            && state.engine.get(meta, id)?.is_some_and(|document| bytes <= takes(&document))
        {
            return Ok(());
        }
        let itself = itself.map(kimmy_core::DocId::to_bson);
        state.filter_memory().webhook_fits(bytes, || {
            let mut registered = 0usize;
            state.engine.for_each_doc(
                meta,
                kimmy_storage::WalkScope::Request,
                |_id, document| {
                    // One after the other, so that they are not in memory together.
                    if document.get("_id") != itself.as_ref() {
                        registered = registered.saturating_add(takes(&document));
                    }
                    Ok(true)
                },
            )?;
            Ok::<_, kimmy_storage::StorageError>(registered)
        })
    })?;
    Ok(Some(guard))
}

/// [`crate::filter_memory::FilterMemory::room_to_read`] for the registration `key`.
async fn room_to_read(
    state: &SharedState,
    meta: &kimmy_storage::CollectionMeta,
    key: &kimmy_core::DocId,
) -> Result<Option<tokio::sync::OwnedSemaphorePermit>, ApiError> {
    let stored = state.engine.stored_len(meta, key)?.unwrap_or(0);
    Ok(state.filter_memory().room_to_read(stored).await)
}

/// [`crate::filter_memory::FilterMemory::room_to_read`] for one who reads the registrations one
/// after the other: that of the longest of them.
pub(crate) async fn room_for_longest(
    state: &SharedState,
    meta: &kimmy_storage::CollectionMeta,
    scope: kimmy_storage::WalkScope,
) -> kimmy_storage::Result<Option<tokio::sync::OwnedSemaphorePermit>> {
    let mut longest = 0;
    kimmy_storage::blocking(|| {
        state.engine.for_each_body_or_unreadable(meta, scope, |_, body| {
            longest = longest.max(body.map_or(0, <[u8]>::len));
            Ok(true)
        })
    })?;
    Ok(state.filter_memory().room_to_read(longest).await)
}

/// Update an existing subscription's URL, operations, filter, or dead-letter policy.
///
/// Preserves the subscription id, signing secret, `receiverToken`, audit fields, and
/// delivery progress. Secrets are never included in the response.
pub async fn update(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    id: &str,
    request: &UpdateRequest,
    policy: &EgressPolicy,
) -> Result<Value, ApiError> {
    auth.require(Action::Webhook, db, Some(coll))?;

    if request.url.is_none()
        && request.operations.is_none()
        && matches!(request.filter, PatchField::Absent)
        && matches!(request.max_attempts, PatchField::Absent)
        && matches!(request.dead_letter_collection, PatchField::Absent)
        && matches!(request.semantic, PatchField::Absent)
    {
        return Err(ApiError::bad_request(
            "at least one of url, operations, filter, semantic, maxAttempts, or deadLetterCollection must be provided",
        ));
    }

    // Validate operations, filter, and give-up fields upfront, before any outbound DNS check or writer lock.
    let parsed_operations = match &request.operations {
        Some(names) => {
            let operations =
                names.iter().map(|n| WebhookOperation::parse(n)).collect::<Result<Vec<_>, _>>()?;
            if operations.contains(&WebhookOperation::ConflictResolved) {
                let collection = crate::exec::collection(state, db, coll)?;
                if collection.merge_policy != kimmy_core::MergePolicy::Field {
                    return Err(ApiError::bad_request(format!(
                        "conflictResolved needs a collection whose mergePolicy is \"field\"; \
                         \"{db}\".\"{coll}\" is \"document\", so it never loses a write to a merge \
                         and the subscription could not deliver"
                    )));
                }
            }
            Some(operations.iter().map(|o| o.name()).collect::<Vec<_>>())
        }
        None => None,
    };

    let wants_semantic = matches!(request.semantic, PatchField::Set(_))
        || parsed_operations.as_ref().is_some_and(|ops| ops.contains(&SEMANTIC_MATCH));
    if wants_semantic {
        auth.require(Action::Search, db, Some(coll))?;
    }

    let (parsed_filter, filter_bytes) = match &request.filter {
        PatchField::Absent => (PatchField::Absent, 0),
        PatchField::Clear => (PatchField::Clear, 0),
        PatchField::Set(value) => {
            let (filter_doc, filter) = crate::event_filter::EventFilter::from_json(value)?;
            state.filter_memory().webhook_may_take(filter.held_bytes())?;
            (PatchField::Set(filter_doc), filter.held_bytes())
        }
    };

    if let PatchField::Set(max_attempts) = request.max_attempts {
        validate_max_attempts(max_attempts)?;
    }
    if let PatchField::Set(dlq) = &request.dead_letter_collection {
        validate_dlq_name(db, coll, dlq)?;
    }
    let semantic_input = match &request.semantic {
        PatchField::Absent => PatchField::Absent,
        PatchField::Clear => PatchField::Clear,
        PatchField::Set(value) => PatchField::Set(SemanticInput::from_json_value(value)?),
    };

    let meta = registry(state)?;
    let key = kimmy_core::DocId::String(id.to_string());
    let belongs = |d: &Document| {
        d.get_str("database").is_ok_and(|x| x == db)
            && d.get_str("collection").is_ok_and(|x| x == coll)
    };

    // Fast pre-check so unknown or cross-collection ids fail 404 before doing DNS/embed work.
    // Nothing below reads the filter that the webhook has now, and one of an earlier release can
    // take a tenth of a small member. It goes before this request waits for anything, and before
    // another such record is read.
    let existing = {
        let _room = room_to_read(state, &meta, &key).await?;
        kimmy_storage::blocking(|| -> kimmy_storage::Result<_> {
            let mut existing = state.engine.get(&meta, &key)?.filter(belongs);
            if let Some(existing) = &mut existing {
                existing.remove("filter");
            }
            Ok(existing)
        })?
    };
    let Some(existing) = existing else {
        return Err(ApiError::not_found(format!("no webhook {id} on {db}.{coll}")));
    };
    let was_semantic = existing.get_document("semantic").is_ok();
    // A caller lacking `Action::Search` must not redirect `url` or alter `filter` on an existing
    // semantic subscription (only clearing `semantic` removes semantic access). Re-checked inside
    // `write_batch` against the live document to close concurrent `PATCH` races.
    if was_semantic && !matches!(request.semantic, PatchField::Clear) {
        auth.require(Action::Search, db, Some(coll))?;
    }

    let effective_max_attempts = match request.max_attempts {
        PatchField::Absent => stored_max_attempts(&existing),
        PatchField::Clear => None,
        PatchField::Set(n) => Some(n),
    };
    let effective_dlq = match &request.dead_letter_collection {
        PatchField::Absent => existing.get_str("deadLetterCollection").ok().map(str::to_string),
        PatchField::Clear => None,
        PatchField::Set(name) => Some(name.clone()),
    };
    if effective_dlq.is_some() && effective_max_attempts.is_none() {
        return Err(ApiError::bad_request("deadLetterCollection requires maxAttempts to be set"));
    }

    if let PatchField::Set(dlq) = &request.dead_letter_collection {
        authorize_dlq(state, auth, db, dlq)?;
    }

    let resolved_semantic = match semantic_input {
        PatchField::Absent => PatchField::Absent,
        PatchField::Clear => PatchField::Clear,
        PatchField::Set(input) => {
            let collection = crate::exec::collection(state, db, coll)?;
            let Some(vec_config) = collection.vector.clone() else {
                return Err(ApiError::bad_request(format!(
                    "collection {coll:?} has no vector configuration; configure vectors before \
                     creating a semantic webhook"
                )));
            };
            if !was_semantic {
                crate::semantic::precheck_semantic_cap(state, db, coll)?;
            }
            PatchField::Set(ResolvedSemantic::resolve(state, &vec_config, input).await?)
        }
    };

    if let Some(url) = &request.url {
        policy.check_for_request(url).await.map_err(ApiError::egress)?;
    }

    // From here to the commit the record is read again, under locks. Who changes a long one waits
    // for the room here, and no thread with it. With the room, this waits for the two locks below
    // and the writer, whose holders ask for no room (the order: [`room_for_filter`]). With a filter
    // to count, the others are read too, and the longest of them is what the room is for.
    let _room = if filter_bytes >= LIGHT_BYTES {
        room_for_longest(state, &meta, kimmy_storage::WalkScope::Request).await?
    } else {
        room_to_read(state, &meta, &key).await?
    };

    if let PatchField::Set(dlq) = &request.dead_letter_collection {
        // Re-check existence and effective `(maxAttempts, deadLetterCollection)` validity after
        // any `.await` so a concurrent delete or `maxAttempts: null` patch does not leave an
        // orphaned DLQ collection.
        if request.url.is_some() || matches!(resolved_semantic, PatchField::Set(_)) {
            let current = kimmy_storage::blocking(|| state.engine.get(&meta, &key))?;
            let Some(current) = current.filter(belongs) else {
                return Err(ApiError::not_found(format!("no webhook {id} on {db}.{coll}")));
            };
            let current_max = match request.max_attempts {
                PatchField::Absent => stored_max_attempts(&current),
                PatchField::Clear => None,
                PatchField::Set(n) => Some(n),
            };
            if current_max.is_none() {
                return Err(ApiError::bad_request(
                    "deadLetterCollection requires maxAttempts to be set",
                ));
            }
        }
        ensure_dlq_collection(state, auth, db, dlq)?;
    }

    let progress_meta = if !matches!(resolved_semantic, PatchField::Absent) {
        crate::dispatch::progress_collection_if_any(state)?
    } else {
        None
    };

    let _filters_guard = room_for_filter(state, &meta, filter_bytes, Some(&key)).await?;

    // Serialize non-semantic -> semantic transitions with concurrent `POST`/`PATCH`/WS cap checks.
    let _cap_guard = match resolved_semantic {
        PatchField::Set(_) => Some(state.semantic_cap_lock.lock().await),
        _ => None,
    };
    if matches!(resolved_semantic, PatchField::Set(_))
        && state.engine.with_body(&meta, &key, |body| {
            body.and_then(|body| RawDocument::from_bytes(body).ok()).is_some_and(|record| {
                record.get_str("database").is_ok_and(|x| x == db)
                    && record.get_str("collection").is_ok_and(|x| x == coll)
                    && record.get_document("semantic").is_err()
            })
        })?
    {
        crate::semantic::check_webhook_cap_locked(state, db, coll)?;
    }

    enum PatchOutcome {
        NotFound,
        Forbidden,
        Invalid(String),
        Updated(Document),
    }

    // Re-read and replace atomically under the single writer after any `.await` so a concurrent
    // delete returns 404 (never resurrecting or auditing an allow) and concurrent field updates
    // merge cleanly without clobbering each other.
    // Off the async worker: the stored record is decoded, cloned and re-encoded inside the closure,
    // which runs between `begin_write` and `commit` and would else hold the worker for a long one.
    let outcome = kimmy_storage::blocking(|| {
        state.engine.write_batch(kimmy_storage::WriterHolder::Write, |scope| {
            let Some(mut doc) = state.engine.get(&meta, &key)?.filter(belongs) else {
                return Ok(PatchOutcome::NotFound);
            };
            if let Some(url) = &request.url {
                doc.insert("url", url.clone());
            }
            if let Some(ops) = &parsed_operations {
                doc.insert("operations", ops.clone());
            }
            match &parsed_filter {
                PatchField::Absent => {}
                PatchField::Clear => {
                    doc.remove("filter");
                }
                PatchField::Set(filter_doc) => {
                    doc.insert("filter", filter_doc.clone());
                }
            }
            match request.max_attempts {
                PatchField::Absent => {}
                PatchField::Clear => {
                    doc.remove("maxAttempts");
                }
                PatchField::Set(n) => {
                    doc.insert("maxAttempts", i64::from(n));
                }
            }
            match &request.dead_letter_collection {
                PatchField::Absent => {}
                PatchField::Clear => {
                    doc.remove("deadLetterCollection");
                }
                PatchField::Set(dlq) => {
                    doc.insert("deadLetterCollection", dlq.clone());
                }
            }
            match &resolved_semantic {
                PatchField::Absent => {}
                PatchField::Clear => {
                    doc.remove("semantic");
                }
                PatchField::Set(sem) => {
                    doc.insert("semantic", sem.to_bson_doc());
                }
            }
            if doc.contains_key("deadLetterCollection") && stored_max_attempts(&doc).is_none() {
                return Ok(PatchOutcome::Invalid(
                    "deadLetterCollection requires maxAttempts to be set".into(),
                ));
            }
            let has_semantic = doc.get_document("semantic").is_ok();
            let has_semantic_op = doc
                .get_array("operations")
                .map(|a| a.iter().any(|v| v.as_str() == Some(SEMANTIC_MATCH)))
                .unwrap_or(false);
            if (has_semantic || has_semantic_op)
                && !auth.principal().can(Action::Search, db, Some(coll))
            {
                return Ok(PatchOutcome::Forbidden);
            }
            if has_semantic && !has_semantic_op {
                return Ok(PatchOutcome::Invalid(
                    "semantic subscription requires operations to include semanticMatch".into(),
                ));
            }
            if !has_semantic && has_semantic_op {
                return Ok(PatchOutcome::Invalid(
                    "operations includes semanticMatch, which requires the semantic field".into(),
                ));
            }
            let replaced = scope.replace(&meta, &key, doc.clone(), false)?;
            if !replaced.matched {
                return Ok(PatchOutcome::NotFound);
            }
            // Clear any persisted `semantic-invalidated:<id>` record atomically so re-enabling or
            // updating a semantic subscription always re-arms future `vectorConfigChanged` notices.
            if !matches!(resolved_semantic, PatchField::Absent)
                && let Some(progress_meta) = &progress_meta
            {
                let _ =
                    scope.delete(progress_meta, &crate::dispatch::semantic_invalidated_id(id))?;
            }
            Ok(PatchOutcome::Updated(doc))
        })
    })?;
    drop((_cap_guard, _filters_guard));

    let updated = match outcome {
        PatchOutcome::NotFound => {
            return Err(ApiError::not_found(format!("no webhook {id} on {db}.{coll}")));
        }
        PatchOutcome::Forbidden => {
            auth.require(Action::Search, db, Some(coll))?;
            unreachable!("principal failed Search check inside write_batch")
        }
        PatchOutcome::Invalid(msg) => return Err(ApiError::bad_request(msg)),
        PatchOutcome::Updated(doc) => doc,
    };

    tracing::warn!(
        target: "kimmy::audit",
        user = %auth.principal().user,
        action = "UpdateWebhook",
        db = %db,
        collection = %coll,
        subscription = %id,
        decision = "allow",
        "webhook updated"
    );

    let live_fp = live_vector_fingerprint(state, db, coll);
    Ok(listed_json(state, &updated, live_fp))
}

/// Remove a subscription.
pub fn remove(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    id: &str,
) -> Result<Value, ApiError> {
    auth.require(Action::Webhook, db, Some(coll))?;

    let meta = registry(state)?;
    let key = kimmy_core::DocId::String(id.to_string());
    // Read before deleting, so a subscription registered on *another*
    // collection cannot be deleted by guessing its id from a collection the
    // caller happens to hold the grant on.
    // No more of it than that is read: a filter decoded or scanned for each of many removals
    // ended a member or held workers. When `database` and `collection` are readable strings, check
    // them in O(1) — even if a later nested field is corrupt, the owning collection still removes
    // it. Only when the outer BSON is malformed or lacks those fields is the record treated as
    // belonging to no collection and removable by id.
    let removable = kimmy_storage::blocking(|| {
        state.engine.with_body(&meta, &key, |body| {
            body.is_some_and(|body| match RawDocument::from_bytes(body) {
                Ok(d) => match (d.get_str("database"), d.get_str("collection")) {
                    (Ok(d_db), Ok(d_coll)) => d_db == db && d_coll == coll,
                    _ => crate::dispatch::decodable(body).is_none(),
                },
                Err(_) => true,
            })
        })
    })?;
    if !removable {
        return Err(ApiError::not_found(format!("no webhook {id} on {db}.{coll}")));
    }

    // The delete decodes the record, under the writer and so one at a time. Off the async worker,
    // which would else wait for the writer with it.
    let removed = kimmy_storage::blocking(|| {
        state.engine.delete(&meta, &key).or_else(|error| {
            match state.engine.delete_undecodable(&meta, &key) {
                Ok(kimmy_storage::UndecodableDelete::Removed) => Ok(true),
                Ok(kimmy_storage::UndecodableDelete::NotFound) => Ok(false),
                Ok(kimmy_storage::UndecodableDelete::Decodable) | Err(_) => Err(error),
            }
        })
    })?;
    // The delivery progress goes with it. One record per node that ever
    // delivered this subscription would otherwise sit in `__webhook_progress`
    // forever, replicating and being backed up, with nothing left to read it.
    crate::dispatch::forget_progress(state, id);

    tracing::warn!(
        target: "kimmy::audit",
        user = %auth.principal().user,
        action = "RemoveWebhook",
        db = %db,
        collection = %coll,
        subscription = %id,
        decision = "allow",
        "webhook removed"
    );
    Ok(json!({ "removed": removed }))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// [`listing`] as a value. One of short records waits for nothing.
    pub(crate) fn list(
        state: &SharedState,
        auth: &Auth,
        db: &str,
        coll: &str,
    ) -> Result<Value, ApiError> {
        use futures::FutureExt;
        let text = listing(state, auth, db, coll).now_or_never().expect("it waited for room")?;
        Ok(serde_json::from_slice(&text).expect("the listing is JSON"))
    }

    /// A change reads the record it changes, and that of a webhook of an earlier release can take a
    /// tenth of a small member: as many changes at one time ended it. Those to a long record wait
    /// for room, before the first read and again before the reads under the locks, and hold no
    /// thread with them: the runtime here has one. A short one waits for nothing.
    #[tokio::test]
    async fn changes_to_long_records_wait_for_room_and_short_ones_do_not() {
        use std::time::Duration;
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        state.engine.create_collection("shop", "orders").unwrap();
        let auth = Auth(kimmy_auth::Principal::new("root", vec![kimmy_auth::Grant::superuser()]));
        let fast = EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]);
        let request = RegisterRequest {
            url: "http://127.0.0.1:9/hook".into(),
            operations: None,
            receiver_token: false,
            filter: None,
            max_attempts: None,
            dead_letter_collection: None,
            semantic: None,
        };
        let mut ids = Vec::new();
        for _ in 0..2 {
            let created = register(&state, &auth, "shop", "orders", &request, &fast).await.unwrap();
            ids.push(created["id"].as_str().unwrap().to_string());
        }
        // The first as a release without the bound left it.
        let meta = registry(&state).unwrap();
        let key = kimmy_core::DocId::String(ids[0].clone());
        let mut record = state.engine.get(&meta, &key).unwrap().unwrap();
        let list: Vec<i64> = (0..40_000).collect();
        record.insert("filter", bson::doc! { "n": { "$in": list } });
        state.engine.replace(&meta, &key, record, false).unwrap();

        let change = UpdateRequest {
            url: Some("http://slow.example/new".into()),
            operations: None,
            filter: PatchField::Absent,
            max_attempts: PatchField::Absent,
            dead_letter_collection: PatchField::Absent,
            semantic: PatchField::Absent,
        };
        let gated = GatedLookup::new();
        let slow =
            EgressPolicy::new(crate::egress::WEBHOOKS, Vec::new()).with_lookup(gated.lookup());
        let all = || state.filter_memory().room_to_read(usize::MAX);

        let room = all().await;
        let done = std::cell::Cell::new(false);
        let mut long = std::pin::pin!(async {
            let changed = update(&state, &auth, "shop", "orders", &ids[0], &change, &slow).await;
            done.set(true);
            changed
        });
        let waited = tokio::time::timeout(Duration::from_millis(200), &mut long).await;
        assert!(waited.is_err(), "it did not wait at all");
        // The name is looked up after the record has been read.
        let looked_up = gated.entered.load(std::sync::atomic::Ordering::SeqCst);
        assert!(!looked_up, "it read the record without room");
        let short =
            UpdateRequest { url: Some("http://127.0.0.1:9/other".into()), ..Default::default() };
        update(&state, &auth, "shop", "orders", &ids[1], &short, &fast).await.unwrap();
        drop(room);

        let (changed, ()) = tokio::join!(long, async {
            gated.until_entered().await;
            // Nothing is held while the name is looked up.
            let room = tokio::time::timeout(Duration::from_secs(5), all()).await.unwrap();
            gated.release();
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert!(!done.get(), "it read the record under the locks without room");
            drop(room);
        });
        changed.unwrap();
    }

    /// A registration, and a change that sends a filter, wait for one another while the registry is
    /// walked. As many waiting as the runtime has threads held all of them, and the node answered
    /// nothing. The runtime here has one thread: it goes on while both wait.
    #[tokio::test]
    async fn who_waits_for_the_lock_of_the_filters_holds_no_worker() {
        use std::time::Duration;
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        state.engine.create_collection("shop", "orders").unwrap();
        let auth = Auth(kimmy_auth::Principal::new("root", vec![kimmy_auth::Grant::superuser()]));
        let fast = EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]);
        let list: Vec<usize> = (0..1_000).collect();
        let filter = json!({ "n": { "$in": list } });
        let request = RegisterRequest {
            url: "http://127.0.0.1:9/hook".into(),
            operations: None,
            receiver_token: false,
            filter: Some(filter.clone()),
            max_attempts: None,
            dead_letter_collection: None,
            semantic: None,
        };
        let first = register(&state, &auth, "shop", "orders", &request, &fast).await.unwrap();
        let first = first["id"].as_str().unwrap().to_string();
        let change = UpdateRequest { filter: PatchField::Set(filter), ..Default::default() };

        // Another request has the lock, for a second.
        let (held, is_held) = std::sync::mpsc::channel();
        let holder = std::thread::spawn({
            let state = state.clone();
            move || {
                let guard = state.webhook_filters_lock.blocking_lock();
                held.send(()).unwrap();
                std::thread::sleep(Duration::from_secs(1));
                drop(guard);
            }
        });
        is_held.recv().unwrap();
        let done = std::cell::Cell::new(0);
        let (turns, ()) = tokio::join!(
            async {
                let mut turns = 0;
                while done.get() < 2 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    turns += 1;
                }
                turns
            },
            async {
                tokio::join!(
                    async {
                        register(&state, &auth, "shop", "orders", &request, &fast).await.unwrap();
                        done.set(done.get() + 1);
                    },
                    async {
                        update(&state, &auth, "shop", "orders", &first, &change, &fast)
                            .await
                            .unwrap();
                        done.set(done.get() + 1);
                    }
                );
            }
        );
        holder.join().unwrap();
        assert!(turns > 5, "the runtime had {turns} turns while the two waited a second");
    }

    /// A registration or a change that sends a long filter reads every registration whole under the
    /// lock of the filters, and waits for the room of the longest before it. One with a short filter
    /// reads none.
    #[tokio::test]
    async fn who_counts_the_other_filters_waits_for_room_for_the_longest() {
        use std::time::Duration;
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        state.engine.create_collection("shop", "orders").unwrap();
        let auth = Auth(kimmy_auth::Principal::new("root", vec![kimmy_auth::Grant::superuser()]));
        let fast = EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]);
        let mut request = RegisterRequest {
            url: "http://127.0.0.1:9/hook".into(),
            operations: None,
            receiver_token: false,
            filter: None,
            max_attempts: None,
            dead_letter_collection: None,
            semantic: None,
        };
        let short = register(&state, &auth, "shop", "orders", &request, &fast).await.unwrap();
        let short = short["id"].as_str().unwrap().to_string();
        let long = register(&state, &auth, "shop", "orders", &request, &fast).await.unwrap();
        let meta = registry(&state).unwrap();
        let key = kimmy_core::DocId::String(long["id"].as_str().unwrap().to_string());
        let mut record = state.engine.get(&meta, &key).unwrap().unwrap();
        let list: Vec<i64> = (0..40_000).collect();
        record.insert("filter", bson::doc! { "n": { "$in": list } });
        state.engine.replace(&meta, &key, record, false).unwrap();

        let list: Vec<usize> = (0..1_000).collect();
        let filter = json!({ "n": { "$in": list } });
        let change =
            UpdateRequest { filter: PatchField::Set(filter.clone()), ..Default::default() };
        let all = || state.filter_memory().room_to_read(usize::MAX);

        // Nothing of the long one is read for these.
        let room = all().await;
        tokio::time::timeout(Duration::from_secs(5), async {
            register(&state, &auth, "shop", "orders", &request, &fast).await.unwrap();
        })
        .await
        .expect("a registration without a filter waits for nothing");
        drop(room);

        request.filter = Some(filter);
        for name in ["registration", "change"] {
            let room = all().await;
            let mut waiting = std::pin::pin!(async {
                if name == "change" {
                    update(&state, &auth, "shop", "orders", &short, &change, &fast).await.map(drop)
                } else {
                    register(&state, &auth, "shop", "orders", &request, &fast).await.map(drop)
                }
            });
            let waited = tokio::time::timeout(Duration::from_millis(200), &mut waiting).await;
            assert!(waited.is_err(), "the {name} read the long record without room");
            drop(room);
            waiting.await.unwrap();
        }
    }

    /// A change to a webhook with a long stored filter reads, clones and re-encodes the record off
    /// the async worker, both in its pre-read and inside `write_batch`, so the single worker keeps
    /// answering other tasks throughout both phases.
    #[test]
    fn changing_a_long_webhook_holds_no_worker() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::time::{Duration, Instant};

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        state.engine.create_collection("shop", "orders").unwrap();
        let auth = Auth(kimmy_auth::Principal::new("root", vec![kimmy_auth::Grant::superuser()]));
        let fast = EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]);
        let request = RegisterRequest {
            url: "http://127.0.0.1:9/hook".into(),
            operations: None,
            receiver_token: false,
            filter: None,
            max_attempts: None,
            dead_letter_collection: None,
            semantic: None,
        };
        let created =
            runtime.block_on(register(&state, &auth, "shop", "orders", &request, &fast)).unwrap();
        let id = created["id"].as_str().unwrap().to_string();
        let meta = registry(&state).unwrap();
        let key = kimmy_core::DocId::String(id.clone());

        // Size the stored filter so one decode takes at least ~200 ms on this host (and exceeds
        // `SHORT_RECORD` so `room_to_read` gates both phases cleanly).
        let mut count = 80_000usize;
        let decode_time = loop {
            let mut record = state.engine.get(&meta, &key).unwrap().unwrap();
            let list: Vec<bson::Bson> = (0..count).map(|_| bson::bson!([1])).collect();
            record.insert("filter", bson::doc! { "n": { "$in": list } });
            state.engine.replace(&meta, &key, record, false).unwrap();
            let started = Instant::now();
            let mut doc = state.engine.get(&meta, &key).unwrap().unwrap();
            doc.remove("filter");
            drop(doc);
            let elapsed = started.elapsed();
            if elapsed >= Duration::from_millis(200) || count >= 320_000 {
                break elapsed;
            }
            count *= 2;
        };

        let gated = GatedLookup::new();
        let slow =
            EgressPolicy::new(crate::egress::WEBHOOKS, Vec::new()).with_lookup(gated.lookup());
        let change =
            UpdateRequest { url: Some("http://slow.example/new".into()), ..Default::default() };

        let ticks = Arc::new(AtomicUsize::new(0));
        let recording = Arc::new(AtomicBool::new(false));
        let max_gap_us = Arc::new(AtomicUsize::new(0));
        let stop_ticker = Arc::new(AtomicBool::new(false));
        let ticker = runtime.spawn({
            let (ticks, recording, max_gap_us, stop_ticker) = (
                Arc::clone(&ticks),
                Arc::clone(&recording),
                Arc::clone(&max_gap_us),
                Arc::clone(&stop_ticker),
            );
            async move {
                let mut prev: Option<Instant> = None;
                while !stop_ticker.load(Ordering::Relaxed) {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                    let now = Instant::now();
                    if recording.load(Ordering::SeqCst) {
                        ticks.fetch_add(1, Ordering::Relaxed);
                        if let Some(last) = prev {
                            let gap = now.saturating_duration_since(last).as_micros() as usize;
                            max_gap_us.fetch_max(gap, Ordering::Relaxed);
                        }
                        prev = Some(now);
                    } else {
                        prev = None;
                    }
                }
            }
        });

        let (phase1_ticks, phase1_gap, phase2_ticks, phase2_gap) = runtime.block_on(async {
            // Hold `room` so `update` starts parked right before the pre-read.
            let room = state.filter_memory().room_to_read(usize::MAX).await;
            let updater = tokio::spawn({
                let (state, id, change, slow) = (state.clone(), id.clone(), change, slow);
                async move {
                    let auth = Auth(kimmy_auth::Principal::new(
                        "root",
                        vec![kimmy_auth::Grant::superuser()],
                    ));
                    update(&state, &auth, "shop", "orders", &id, &change, &slow).await
                }
            });
            tokio::time::sleep(Duration::from_millis(30)).await;

            // Phase 1: pre-read (`state.engine.get` + `remove("filter")`) until egress lookup.
            ticks.store(0, Ordering::SeqCst);
            max_gap_us.store(0, Ordering::SeqCst);
            recording.store(true, Ordering::SeqCst);
            while ticks.load(Ordering::Relaxed) < 2 {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            ticks.store(0, Ordering::SeqCst);
            max_gap_us.store(0, Ordering::SeqCst);
            drop(room);
            gated.until_entered().await;
            let p1_ticks = ticks.load(Ordering::SeqCst);
            let p1_gap = Duration::from_micros(max_gap_us.load(Ordering::SeqCst) as u64);
            recording.store(false, Ordering::SeqCst);

            // Phase 2: hold `room`, release lookup so `update` parks before the commit phase,
            // then drop `room` and watch `write_batch` (`get` + `clone` + `replace` + `commit`).
            // Briefly occupy the blocking pool across `begin_write`'s microsecond internal
            // `block_in_place` calls so that without an outer `blocking` wrapper Tokio steals the
            // worker core back before the closure runs (as happens on a quiet or busy server).
            let room = state.filter_memory().room_to_read(usize::MAX).await;
            gated.release();
            tokio::time::sleep(Duration::from_millis(30)).await;
            ticks.store(0, Ordering::SeqCst);
            max_gap_us.store(0, Ordering::SeqCst);
            recording.store(true, Ordering::SeqCst);
            while ticks.load(Ordering::Relaxed) < 2 {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            ticks.store(0, Ordering::SeqCst);
            max_gap_us.store(0, Ordering::SeqCst);
            let (busy_tx, busy_rx) = std::sync::mpsc::channel();
            let sleepers: Vec<_> = (0..4)
                .map(|_| {
                    let tx = busy_tx.clone();
                    tokio::task::spawn_blocking(move || {
                        let _ = tx.send(());
                        std::thread::sleep(Duration::from_millis(25));
                    })
                })
                .collect();
            let _ = busy_rx.recv();
            std::thread::sleep(Duration::from_millis(3));
            drop(room);
            updater.await.unwrap().unwrap();
            let p2_ticks = ticks.load(Ordering::SeqCst);
            let p2_gap = Duration::from_micros(max_gap_us.load(Ordering::SeqCst) as u64);
            recording.store(false, Ordering::SeqCst);
            for s in sleepers {
                s.await.unwrap();
            }
            stop_ticker.store(true, Ordering::Relaxed);
            ticker.await.unwrap();
            (p1_ticks, p1_gap, p2_ticks, p2_gap)
        });

        let limit1 = decode_time * 3 / 4;
        let limit2 = decode_time;
        assert!(
            phase1_ticks > 5 && phase1_gap < limit1,
            "pre-read held the worker: ticks={phase1_ticks}, max_gap={phase1_gap:?}, \
             decode_time={decode_time:?}"
        );
        assert!(
            phase2_ticks > 5 && phase2_gap < limit2,
            "write_batch held the worker: ticks={phase2_ticks}, max_gap={phase2_gap:?}, \
             decode_time={decode_time:?}"
        );
    }

    /// A WebSocket watch and a registration of the semantic kind wait for one another while the
    /// registry is walked, and hold no thread with it. The runtime here has one.
    #[tokio::test]
    async fn who_waits_for_the_lock_of_the_semantic_cap_holds_no_worker() {
        use std::time::Duration;
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        let (held, is_held) = std::sync::mpsc::channel();
        let holder = std::thread::spawn({
            let state = state.clone();
            move || {
                let guard = state.semantic_cap_lock.blocking_lock();
                held.send(()).unwrap();
                std::thread::sleep(Duration::from_secs(1));
                drop(guard);
            }
        });
        is_held.recv().unwrap();
        let done = std::cell::Cell::new(false);
        let (turns, slot) = tokio::join!(
            async {
                let mut turns = 0;
                while !done.get() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    turns += 1;
                }
                turns
            },
            async {
                let slot = crate::semantic::acquire_ws_slot(&state, "shop", "orders").await;
                done.set(true);
                slot
            }
        );
        holder.join().unwrap();
        assert!(slot.is_ok());
        assert!(turns > 5, "the runtime had {turns} turns while it waited a second");
    }

    /// A registration whose record does not decode is listed by no collection and could not be
    /// removed. It is removed by its id now, and counted no more.
    #[tokio::test]
    async fn a_registration_that_does_not_decode_can_be_removed() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        state.engine.create_collection("shop", "orders").unwrap();
        let auth = Auth(kimmy_auth::Principal::new("root", vec![kimmy_auth::Grant::superuser()]));
        let fast = EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]);
        let request = RegisterRequest {
            url: "http://127.0.0.1:9/hook".into(),
            operations: None,
            receiver_token: false,
            filter: None,
            max_attempts: None,
            dead_letter_collection: None,
            semantic: None,
        };
        let healthy = register(&state, &auth, "shop", "orders", &request, &fast).await.unwrap();
        let broken = register(&state, &auth, "shop", "orders", &request, &fast).await.unwrap();
        let broken = broken["id"].as_str().unwrap();
        let meta = registry(&state).unwrap();
        let key = kimmy_core::DocId::String(broken.to_string());
        let stamp = kimmy_core::Stamp::new(
            kimmy_core::Hlc::new(1, 0),
            state.engine.node_id(),
            kimmy_core::Epoch::ZERO,
        );
        let record = kimmy_core::DocRecord::live(stamp, b"broken".to_vec());
        state.engine.store_doc_record_for_test(&meta, &key, &record);
        let counts = || crate::dispatch::subscription_counts(&state).unwrap();
        assert_eq!((counts().active, counts().unreadable), (1, 1));

        assert_eq!(remove(&state, &auth, "shop", "orders", broken).unwrap()["removed"], true);
        assert_eq!((counts().active, counts().unreadable), (1, 0));
        let err = remove(&state, &auth, "shop", "orders", broken).unwrap_err();
        assert_eq!(err.status, axum::http::StatusCode::NOT_FOUND);
        let listed = list(&state, &auth, "shop", "orders").unwrap();
        assert_eq!(listed["webhooks"][0]["id"], healthy["id"]);
        assert_eq!(listed["count"], 1);
    }

    /// A body-corrupt registration whose `database` and `collection` fields are still readable
    /// cannot be deleted from another collection, and can still be deleted from its own.
    #[tokio::test]
    async fn corrupt_filter_record_stays_scoped_to_its_collection() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        state.engine.create_collection("tenant_a", "orders").unwrap();
        state.engine.create_collection("tenant_b", "payments").unwrap();
        let root = Auth(kimmy_auth::Principal::new("root", vec![kimmy_auth::Grant::superuser()]));
        let auth_a = Auth(kimmy_auth::Principal::new(
            "alice",
            vec![kimmy_auth::Grant {
                db: "tenant_a".into(),
                collection: "orders".into(),
                actions: vec![Action::Webhook],
            }],
        ));
        let auth_b = Auth(kimmy_auth::Principal::new(
            "bob",
            vec![kimmy_auth::Grant {
                db: "tenant_b".into(),
                collection: "payments".into(),
                actions: vec![Action::Webhook],
            }],
        ));
        let fast = EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]);
        let request = RegisterRequest {
            url: "http://127.0.0.1:9/hook".into(),
            operations: None,
            receiver_token: false,
            filter: Some(json!({ "n": 1 })),
            max_attempts: None,
            dead_letter_collection: None,
            semantic: None,
        };
        let created =
            register(&state, &root, "tenant_b", "payments", &request, &fast).await.unwrap();
        let id = created["id"].as_str().unwrap();
        let meta = registry(&state).unwrap();
        let key = kimmy_core::DocId::String(id.to_string());

        // Encode a valid document naming tenant_b.payments, then corrupt the nested `filter`
        // subdocument so outer `RawDocument::from_bytes` and `database`/`collection` still read
        // cleanly while full BSON decoding fails.
        let doc = bson::doc! {
            "_id": id,
            "database": "tenant_b",
            "collection": "payments",
            "filter": { "n": 1_i32 },
        };
        let mut bytes = bson::serialize_to_vec(&doc).unwrap();
        let pos = bytes.windows(b"filter\0".len()).position(|w| w == b"filter\0").unwrap()
            + b"filter\0".len();
        // Overwrite the nested subdocument's i32 length with an invalid oversized length.
        bytes[pos..pos + 4].copy_from_slice(&999_999_i32.to_le_bytes());
        assert!(RawDocument::from_bytes(&bytes).is_ok());
        assert!(kimmy_core::document_of_body(&bytes).is_err());

        let stamp = kimmy_core::Stamp::new(
            kimmy_core::Hlc::new(2, 0),
            state.engine.node_id(),
            kimmy_core::Epoch::ZERO,
        );
        state.engine.store_doc_record_for_test(
            &meta,
            &key,
            &kimmy_core::DocRecord::live(stamp, bytes),
        );
        let counts = || crate::dispatch::subscription_counts(&state).unwrap();
        assert_eq!((counts().active, counts().unreadable), (0, 1));

        // Cross-collection DELETE is refused with 404 and leaves the record intact.
        let err = remove(&state, &auth_a, "tenant_a", "orders", id).unwrap_err();
        assert_eq!(err.status, axum::http::StatusCode::NOT_FOUND);
        assert_eq!((counts().active, counts().unreadable), (0, 1));

        // Owning collection DELETE removes the corrupt-filter record cleanly.
        assert_eq!(remove(&state, &auth_b, "tenant_b", "payments", id).unwrap()["removed"], true);
        assert_eq!((counts().active, counts().unreadable), (0, 0));
    }

    /// Wrong-collection `DELETE` of a large healthy webhook checks `database`/`collection` in O(1)
    /// without scanning the filter and without holding an async worker.
    #[test]
    fn wrong_collection_delete_of_long_webhook_scans_no_filter_and_holds_no_worker() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::time::{Duration, Instant};

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        state.engine.create_collection("shop", "orders").unwrap();
        state.engine.create_collection("shop", "other").unwrap();
        let auth = Auth(kimmy_auth::Principal::new("root", vec![kimmy_auth::Grant::superuser()]));
        let fast = EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]);
        let request = RegisterRequest {
            url: "http://127.0.0.1:9/hook".into(),
            operations: None,
            receiver_token: false,
            filter: None,
            max_attempts: None,
            dead_letter_collection: None,
            semantic: None,
        };
        let created =
            runtime.block_on(register(&state, &auth, "shop", "orders", &request, &fast)).unwrap();
        let id = created["id"].as_str().unwrap().to_string();
        let meta = registry(&state).unwrap();
        let key = kimmy_core::DocId::String(id.clone());

        let mut count = 80_000usize;
        let scan_time = loop {
            let mut record = state.engine.get(&meta, &key).unwrap().unwrap();
            let list: Vec<bson::Bson> = (0..count).map(|_| bson::bson!([1])).collect();
            record.insert("filter", bson::doc! { "n": { "$in": list } });
            state.engine.replace(&meta, &key, record, false).unwrap();
            let body = state.engine.with_body(&meta, &key, |b| b.unwrap().to_vec()).unwrap();
            let started = Instant::now();
            for _ in 0..8 {
                assert!(crate::dispatch::readable_body(&body).is_some());
            }
            let elapsed = started.elapsed();
            if elapsed >= Duration::from_millis(120) || count >= 320_000 {
                break elapsed;
            }
            count *= 2;
        };

        let stop = Arc::new(AtomicBool::new(false));
        let max_gap_us = Arc::new(AtomicUsize::new(0));
        let ticker = runtime.spawn({
            let (stop, max_gap_us) = (Arc::clone(&stop), Arc::clone(&max_gap_us));
            async move {
                let mut prev = Instant::now();
                while !stop.load(Ordering::Relaxed) {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                    let now = Instant::now();
                    max_gap_us.fetch_max(
                        now.saturating_duration_since(prev).as_micros() as usize,
                        Ordering::Relaxed,
                    );
                    prev = now;
                }
            }
        });

        let delete_elapsed = runtime.block_on(async {
            tokio::time::sleep(Duration::from_millis(10)).await;
            max_gap_us.store(0, Ordering::SeqCst);
            let started = Instant::now();
            let caller = tokio::spawn({
                let (state, id) = (state.clone(), id.clone());
                async move {
                    let auth = Auth(kimmy_auth::Principal::new(
                        "root",
                        vec![kimmy_auth::Grant::superuser()],
                    ));
                    for _ in 0..8 {
                        let err = remove(&state, &auth, "shop", "other", &id).unwrap_err();
                        assert_eq!(err.status, axum::http::StatusCode::NOT_FOUND);
                    }
                }
            });
            caller.await.unwrap();
            let elapsed = started.elapsed();
            stop.store(true, Ordering::Relaxed);
            ticker.await.unwrap();
            elapsed
        });

        let max_gap = Duration::from_micros(max_gap_us.load(Ordering::SeqCst) as u64);
        assert!(
            delete_elapsed < scan_time / 4,
            "wrong-collection DELETE scanned the filter: delete={delete_elapsed:?}, \
             scan={scan_time:?}"
        );
        assert!(
            max_gap < scan_time / 2,
            "wrong-collection DELETE held the worker: max_gap={max_gap:?}, scan={scan_time:?}"
        );
    }

    /// Records with invalid or missing `_id` are counted unreadable and remain removable; racing
    /// `DELETE`s on an undecodable record never fail with 500.
    #[tokio::test]
    async fn malformed_id_and_concurrent_undecodable_deletes() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        state.engine.create_collection("shop", "orders").unwrap();
        let auth = Auth(kimmy_auth::Principal::new("root", vec![kimmy_auth::Grant::superuser()]));
        let fast = EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]);
        let request = RegisterRequest {
            url: "http://127.0.0.1:9/hook".into(),
            operations: None,
            receiver_token: false,
            filter: None,
            max_attempts: None,
            dead_letter_collection: None,
            semantic: None,
        };
        let r1 = register(&state, &auth, "shop", "orders", &request, &fast).await.unwrap();
        let r2 = register(&state, &auth, "shop", "orders", &request, &fast).await.unwrap();
        let r3 = register(&state, &auth, "shop", "orders", &request, &fast).await.unwrap();
        let id1 = r1["id"].as_str().unwrap().to_string();
        let id2 = r2["id"].as_str().unwrap().to_string();
        let id3 = r3["id"].as_str().unwrap().to_string();
        let meta = registry(&state).unwrap();
        let counts = || crate::dispatch::subscription_counts(&state).unwrap();

        // 1. Valid BSON with invalid `_id` type (`null`), matching `DocId::try_from_bson`.
        let null_id_bytes =
            bson::serialize_to_vec(&bson::doc! { "_id": bson::Bson::Null }).unwrap();
        let k1 = kimmy_core::DocId::String(id1.clone());
        let s1 = kimmy_core::Stamp::new(
            kimmy_core::Hlc::new(10, 0),
            state.engine.node_id(),
            kimmy_core::Epoch::ZERO,
        );
        state.engine.store_doc_record_for_test(
            &meta,
            &k1,
            &kimmy_core::DocRecord::live(s1, null_id_bytes),
        );

        // 2. Valid BSON missing `_id` and `database`/`collection`.
        let no_id_bytes = bson::serialize_to_vec(&bson::doc! { "x": 1_i32 }).unwrap();
        let k2 = kimmy_core::DocId::String(id2.clone());
        let s2 = kimmy_core::Stamp::new(
            kimmy_core::Hlc::new(11, 0),
            state.engine.node_id(),
            kimmy_core::Epoch::ZERO,
        );
        state.engine.store_doc_record_for_test(
            &meta,
            &k2,
            &kimmy_core::DocRecord::live(s2, no_id_bytes),
        );
        assert_eq!((counts().active, counts().unreadable), (1, 2));

        assert_eq!(remove(&state, &auth, "shop", "orders", &id1).unwrap()["removed"], true);
        assert_eq!(remove(&state, &auth, "shop", "orders", &id2).unwrap()["removed"], true);
        assert_eq!((counts().active, counts().unreadable), (1, 0));

        // 3. Concurrent DELETE race on an undecodable record: never 500.
        let k3 = kimmy_core::DocId::String(id3.clone());
        let s3 = kimmy_core::Stamp::new(
            kimmy_core::Hlc::new(12, 0),
            state.engine.node_id(),
            kimmy_core::Epoch::ZERO,
        );
        state.engine.store_doc_record_for_test(
            &meta,
            &k3,
            &kimmy_core::DocRecord::live(s3, b"broken".to_vec()),
        );
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(8));
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let (state, id3, barrier) =
                    (state.clone(), id3.clone(), std::sync::Arc::clone(&barrier));
                std::thread::spawn(move || {
                    let auth = Auth(kimmy_auth::Principal::new(
                        "root",
                        vec![kimmy_auth::Grant::superuser()],
                    ));
                    barrier.wait();
                    remove(&state, &auth, "shop", "orders", &id3)
                })
            })
            .collect();
        let mut removed_true = 0;
        for h in handles {
            match h.join().unwrap() {
                Ok(v) if v["removed"] == true => removed_true += 1,
                Ok(v) if v["removed"] == false => {}
                Err(e) if e.status == axum::http::StatusCode::NOT_FOUND => {}
                other => panic!("unexpected concurrent undecodable DELETE result: {other:?}"),
            }
        }
        assert_eq!(removed_true, 1);
        // Already tombstoned: `delete_undecodable` reports `NotFound` rather than `Decodable`.
        assert_eq!(
            state.engine.delete_undecodable(&meta, &k3).unwrap(),
            kimmy_storage::UndecodableDelete::NotFound
        );
    }

    /// A listing of long records waits for room as a change to one does, and gives what the
    /// records have. A removal reads no filter and waits for none.
    #[tokio::test]
    async fn a_listing_of_long_records_waits_for_room_and_a_removal_does_not() {
        use std::time::Duration;
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        state.engine.create_collection("shop", "orders").unwrap();
        let auth = Auth(kimmy_auth::Principal::new("root", vec![kimmy_auth::Grant::superuser()]));
        let fast = EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]);
        let request = RegisterRequest {
            url: "http://127.0.0.1:9/hook".into(),
            operations: None,
            receiver_token: false,
            filter: Some(json!({ "n": 1 })),
            max_attempts: Some(3),
            dead_letter_collection: None,
            semantic: None,
        };
        let created = register(&state, &auth, "shop", "orders", &request, &fast).await.unwrap();
        let id = created["id"].as_str().unwrap().to_string();
        let all = || state.filter_memory().room_to_read(usize::MAX);

        // Short ones ask for nothing.
        let room = all().await;
        let short =
            tokio::time::timeout(Duration::from_secs(5), listing(&state, &auth, "shop", "orders"));
        short.await.expect("a short record waits for nothing").unwrap();
        drop(room);

        // As a release without the bound left it.
        let meta = registry(&state).unwrap();
        let key = kimmy_core::DocId::String(id.clone());
        let mut record = state.engine.get(&meta, &key).unwrap().unwrap();
        let list: Vec<i64> = (0..40_000).collect();
        let filter = bson::doc! { "n": { "$in": list }, "when": bson::DateTime::from_millis(5) };
        record.insert("filter", filter.clone());
        state.engine.replace(&meta, &key, record.clone(), false).unwrap();

        let room = all().await;
        let mut long = std::pin::pin!(listing(&state, &auth, "shop", "orders"));
        let waited = tokio::time::timeout(Duration::from_millis(200), &mut long).await;
        assert!(waited.is_err(), "the listing read the record without room");
        drop(room);
        let text = String::from_utf8(long.await.unwrap()).unwrap();
        // The text that the record decoded would give, with the filter in its place.
        let mut expected = listed_json(&state, &record, None);
        expected["filter"] = crate::json::document_to_json(&filter);
        let expected = json!({ "webhooks": [expected], "count": 1 }).to_string();
        assert!(text == expected, "{} and {}", &text[..200], &expected[..200]);

        let _room = all().await;
        let err = remove(&state, &auth, "shop", "other", &id).unwrap_err();
        assert_eq!(err.status, axum::http::StatusCode::NOT_FOUND);
        assert_eq!(remove(&state, &auth, "shop", "orders", &id).unwrap()["removed"], true);
        let err = remove(&state, &auth, "shop", "orders", &id).unwrap_err();
        assert_eq!(err.status, axum::http::StatusCode::NOT_FOUND);
    }

    /// **Registration resolves the host off the worker.** It used to check
    /// the URL with a blocking lookup on the request's worker, which a
    /// resolver that did not answer held for its own timeout, along with every
    /// other request queued on it. On a runtime of one thread, a probe task
    /// counts the turns it gets while an injected lookup is held: none, if the
    /// lookup holds the thread. The answer, once it comes, is the `400` it was.
    #[tokio::test]
    async fn registration_waits_for_the_lookup_without_holding_the_worker() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        state.engine.create_collection("shop", "orders").unwrap();
        let hung = crate::dispatch::tests::HungLookup::new();
        let policy =
            EgressPolicy::new(crate::egress::WEBHOOKS, Vec::new()).with_lookup(hung.lookup());
        let auth = Auth(kimmy_auth::Principal::new("root", vec![kimmy_auth::Grant::superuser()]));
        let request = RegisterRequest {
            url: "http://hangs.example/hook".into(),
            operations: None,
            receiver_token: false,
            filter: None,
            max_attempts: None,
            dead_letter_collection: None,
            semantic: None,
        };

        let turns_while_held = std::sync::Arc::new(AtomicUsize::new(0));
        let probe = tokio::spawn({
            let (hung, turns) =
                (std::sync::Arc::clone(&hung), std::sync::Arc::clone(&turns_while_held));
            async move {
                loop {
                    if hung.held() {
                        turns.fetch_add(1, SeqCst);
                    }
                    tokio::task::yield_now().await;
                }
            }
        });
        let (registered, ()) =
            tokio::join!(register(&state, &auth, "shop", "orders", &request, &policy), async {
                hung.until_entered().await;
                for _ in 0..100 {
                    tokio::task::yield_now().await;
                }
                assert!(turns_while_held.load(SeqCst) > 0, "the runtime ran nothing meanwhile");
                assert!(hung.held(), "the lookup returned before the runtime ran anything else");
                probe.abort();
                hung.release();
            });
        let err = registered.unwrap_err();
        assert_eq!(err.status, axum::http::StatusCode::BAD_REQUEST);
        assert!(err.message.contains("cannot resolve \"hangs.example\""), "{}", err.message);
    }

    /// **Registration answers `503 resolver_busy` while the request path's
    /// lookups are full**, with `Retry-After`: the host was not looked up,
    /// which is this node's state and not the URL's, so not a `400`.
    #[tokio::test]
    async fn registration_answers_resolver_busy_while_the_requests_lookups_are_full() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        state.engine.create_collection("shop", "orders").unwrap();
        let hung = crate::dispatch::tests::HungLookup::new();
        let policy =
            EgressPolicy::new(crate::egress::WEBHOOKS, Vec::new()).with_lookup(hung.lookup());
        let holders: Vec<_> = (0..crate::egress::MAX_REQUEST_LOOKUPS_IN_FLIGHT)
            .map(|i| {
                let policy = policy.clone();
                tokio::spawn(async move {
                    policy.check_for_request(&format!("http://held{i}.example/")).await
                })
            })
            .collect();
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        let auth = Auth(kimmy_auth::Principal::new("root", vec![kimmy_auth::Grant::superuser()]));
        let request = RegisterRequest {
            url: "http://new.example/hook".into(),
            operations: None,
            receiver_token: false,
            filter: None,
            max_attempts: None,
            dead_letter_collection: None,
            semantic: None,
        };
        let err = register(&state, &auth, "shop", "orders", &request, &policy).await.unwrap_err();
        assert_eq!(err.status, axum::http::StatusCode::SERVICE_UNAVAILABLE, "{}", err.message);
        assert_eq!(err.code, crate::error::ErrorCode::ResolverBusy);
        assert_eq!(err.retry(), crate::error::Retry::Wait);
        let response = axum::response::IntoResponse::into_response(err);
        assert_eq!(response.headers()["retry-after"], "5");
        hung.release();
        for holder in holders {
            let _ = holder.await;
        }
    }

    #[test]
    fn a_stored_subscription_never_shows_its_secret() {
        // The listing view is built by hand rather than by serialising the
        // stored document, precisely so a field added later cannot leak by
        // default. This is the test that keeps that true.
        let subscription = Subscription {
            id: "wh_1".into(),
            database: "shop".into(),
            collection: "orders".into(),
            url: "https://example.com/hook".into(),
            operations: vec![WebhookOperation::Insert],
            filter: Some(doc! { "status": "paid" }),
            max_attempts: Some(3),
            dead_letter_collection: Some("orders_dlq".into()),
            semantic: None,
            secret: "SUPERSECRETVALUE".into(),
            receiver_token: true,
            created_by: "root".into(),
            created_ms: 1,
        };
        let rendered = Subscription::to_json(&subscription.to_document()).to_string();

        assert!(!rendered.contains("SUPERSECRETVALUE"), "the secret leaked: {rendered}");
        assert!(!rendered.contains("secret"), "not even the field name: {rendered}");
        assert!(rendered.contains("wh_1") && rendered.contains("example.com"));
        assert!(rendered.contains("\"filter\""), "filter should be included: {rendered}");
        assert!(
            rendered.contains("\"maxAttempts\":3"),
            "maxAttempts should be included: {rendered}"
        );
        assert!(
            rendered.contains("\"deadLetterCollection\":\"orders_dlq\""),
            "deadLetterCollection should be included: {rendered}"
        );
    }

    #[test]
    fn secrets_do_not_repeat() {
        // A shared signing key would let one subscription's receiver forge
        // deliveries for another's.
        let a = new_secret();
        assert_ne!(a, new_secret());
        assert!(a.len() >= 64, "256 bits of hex, got {} chars", a.len());
    }

    #[test]
    fn an_unknown_operation_lists_the_valid_ones() {
        let err = WebhookOperation::parse("upsert").unwrap_err();
        assert!(err.message.contains("upsert"), "{}", err.message);
        assert!(err.message.contains("insert"), "should list valid ones: {}", err.message);
        assert!(err.message.contains("conflictResolved"), "and the opt-in one: {}", err.message);
        assert!(err.message.contains("outReplaced"), "and the other opt-in one: {}", err.message);
        assert_eq!(WebhookOperation::parse("conflictResolved").unwrap().name(), "conflictResolved");
        assert_eq!(WebhookOperation::parse("outReplaced").unwrap().name(), "outReplaced");
        assert!(
            WebhookOperation::parse("conflictresolved").is_err(),
            "the name is exact, like the others"
        );
    }

    /// A DNS lookup seam that blocks until released, then resolves to a public IP
    /// permitted by `EgressPolicy`, allowing deterministic tests of races across `.await`.
    struct GatedLookup {
        entered: std::sync::atomic::AtomicBool,
        released: std::sync::Mutex<bool>,
        wake: std::sync::Condvar,
    }

    impl GatedLookup {
        fn new() -> std::sync::Arc<Self> {
            std::sync::Arc::new(Self {
                entered: std::sync::atomic::AtomicBool::new(false),
                released: std::sync::Mutex::new(false),
                wake: std::sync::Condvar::new(),
            })
        }

        fn lookup(self: &std::sync::Arc<Self>) -> crate::egress::Lookup {
            let gate = std::sync::Arc::clone(self);
            std::sync::Arc::new(move |_host: &str| {
                gate.entered.store(true, std::sync::atomic::Ordering::SeqCst);
                let guard = gate.released.lock().unwrap();
                let _ = gate
                    .wake
                    .wait_timeout_while(guard, std::time::Duration::from_secs(20), |r| !*r)
                    .unwrap();
                Ok(vec!["93.184.216.34".parse().unwrap()])
            })
        }

        async fn until_entered(&self) {
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
            while !self.entered.load(std::sync::atomic::Ordering::SeqCst) {
                assert!(tokio::time::Instant::now() < deadline, "gated lookup was never entered");
                tokio::task::yield_now().await;
            }
        }

        fn release(&self) {
            *self.released.lock().unwrap() = true;
            self.wake.notify_all();
        }
    }

    /// A concurrent delete while `update` is suspended on DNS must produce `404`,
    /// must not resurrect the deleted subscription, and must not emit an `UpdateWebhook`
    /// allow audit entry.
    #[tokio::test]
    async fn update_returns_not_found_and_does_not_audit_when_deleted_during_dns() {
        use std::sync::{Arc, Mutex};
        use tracing::instrument::WithSubscriber;

        #[derive(Clone, Default)]
        struct Buf(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Buf {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(b);
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        state.engine.create_collection("shop", "orders").unwrap();
        let auth = Auth(kimmy_auth::Principal::new("root", vec![kimmy_auth::Grant::superuser()]));
        let fast_policy = EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]);
        let created = register(
            &state,
            &auth,
            "shop",
            "orders",
            &RegisterRequest {
                url: "http://127.0.0.1:9/hook".into(),
                operations: None,
                receiver_token: false,
                filter: None,
                max_attempts: None,
                dead_letter_collection: None,
                semantic: None,
            },
            &fast_policy,
        )
        .await
        .unwrap();
        let id = created["id"].as_str().unwrap().to_string();

        let gated = GatedLookup::new();
        let gated_policy =
            EgressPolicy::new(crate::egress::WEBHOOKS, Vec::new()).with_lookup(gated.lookup());
        let patch_url = UpdateRequest {
            url: Some("http://slow.example/new".into()),
            operations: None,
            filter: PatchField::Absent,
            max_attempts: PatchField::Absent,
            dead_letter_collection: PatchField::Absent,
            semantic: PatchField::Absent,
        };

        let buf = Buf::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer({
                let b = buf.clone();
                move || b.clone()
            })
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .finish();
        let _not_alone = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());

        let (update_res, ()) = async {
            tokio::join!(
                update(&state, &auth, "shop", "orders", &id, &patch_url, &gated_policy),
                async {
                    gated.until_entered().await;
                    let removed = remove(&state, &auth, "shop", "orders", &id).unwrap();
                    assert_eq!(removed["removed"], true);
                    gated.release();
                }
            )
        }
        .with_subscriber(subscriber)
        .await;

        let err = update_res.unwrap_err();
        assert_eq!(err.status, axum::http::StatusCode::NOT_FOUND, "{}", err.message);

        // Confirm the subscription was not resurrected.
        let listed = list(&state, &auth, "shop", "orders").unwrap();
        assert_eq!(listed["count"], 0, "{listed}");

        // Confirm the capture saw RemoveWebhook (non-vacuous) and did not emit UpdateWebhook.
        let logs = String::from_utf8_lossy(&buf.0.lock().unwrap()).into_owned();
        assert!(logs.contains("RemoveWebhook"), "expected RemoveWebhook in captured logs: {logs}");
        assert!(
            !logs.contains("UpdateWebhook"),
            "must not emit UpdateWebhook audit on 404: {logs}"
        );
    }

    /// A concurrent `PATCH {"filter": ...}` that commits while `PATCH {"url": ...}` is
    /// suspended on DNS must not be clobbered when the URL update commits.
    #[tokio::test]
    async fn concurrent_url_and_filter_updates_preserve_both_fields() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        state.engine.create_collection("shop", "orders").unwrap();
        let auth = Auth(kimmy_auth::Principal::new("root", vec![kimmy_auth::Grant::superuser()]));
        let fast_policy = EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]);
        let created = register(
            &state,
            &auth,
            "shop",
            "orders",
            &RegisterRequest {
                url: "http://127.0.0.1:9/initial".into(),
                operations: None,
                receiver_token: false,
                filter: None,
                max_attempts: None,
                dead_letter_collection: None,
                semantic: None,
            },
            &fast_policy,
        )
        .await
        .unwrap();
        let id = created["id"].as_str().unwrap().to_string();

        let gated = GatedLookup::new();
        let gated_policy =
            EgressPolicy::new(crate::egress::WEBHOOKS, Vec::new()).with_lookup(gated.lookup());
        let patch_url = UpdateRequest {
            url: Some("http://updated.example/hook".into()),
            operations: None,
            filter: PatchField::Absent,
            max_attempts: PatchField::Absent,
            dead_letter_collection: PatchField::Absent,
            semantic: PatchField::Absent,
        };
        let patch_filter = UpdateRequest {
            url: None,
            operations: None,
            filter: PatchField::Set(json!({ "status": "paid" })),
            max_attempts: PatchField::Absent,
            dead_letter_collection: PatchField::Absent,
            semantic: PatchField::Absent,
        };

        let (url_res, filter_res) = tokio::join!(
            update(&state, &auth, "shop", "orders", &id, &patch_url, &gated_policy),
            async {
                gated.until_entered().await;
                let res =
                    update(&state, &auth, "shop", "orders", &id, &patch_filter, &fast_policy).await;
                gated.release();
                res
            }
        );

        let filter_body = filter_res.unwrap();
        assert_eq!(filter_body["filter"], json!({ "status": "paid" }));

        let url_body = url_res.unwrap();
        assert_eq!(url_body["url"], "http://updated.example/hook");
        assert_eq!(url_body["filter"], json!({ "status": "paid" }));

        let listed = list(&state, &auth, "shop", "orders").unwrap();
        let stored = &listed["webhooks"][0];
        assert_eq!(stored["url"], "http://updated.example/hook");
        assert_eq!(stored["filter"], json!({ "status": "paid" }));
    }

    /// A concurrent `PATCH {"maxAttempts": null}` that commits while `PATCH {"url": ...,
    /// "deadLetterCollection": "orphan_dlq"}` is suspended on DNS must fail `400` without
    /// creating `orphan_dlq`.
    #[tokio::test]
    async fn concurrent_clear_max_attempts_during_dns_does_not_create_orphan_dlq() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        state.engine.create_collection("shop", "orders").unwrap();
        let auth = Auth(kimmy_auth::Principal::new("root", vec![kimmy_auth::Grant::superuser()]));
        let fast_policy = EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]);
        let created = register(
            &state,
            &auth,
            "shop",
            "orders",
            &RegisterRequest {
                url: "http://127.0.0.1:9/initial".into(),
                operations: None,
                receiver_token: false,
                filter: None,
                max_attempts: Some(3),
                dead_letter_collection: None,
                semantic: None,
            },
            &fast_policy,
        )
        .await
        .unwrap();
        let id = created["id"].as_str().unwrap().to_string();

        let gated = GatedLookup::new();
        let gated_policy =
            EgressPolicy::new(crate::egress::WEBHOOKS, Vec::new()).with_lookup(gated.lookup());
        let patch_url_and_dlq = UpdateRequest {
            url: Some("http://updated.example/hook".into()),
            operations: None,
            filter: PatchField::Absent,
            max_attempts: PatchField::Absent,
            dead_letter_collection: PatchField::Set("orphan_dlq".into()),
            semantic: PatchField::Absent,
        };
        let clear_max = UpdateRequest {
            url: None,
            operations: None,
            filter: PatchField::Absent,
            max_attempts: PatchField::Clear,
            dead_letter_collection: PatchField::Absent,
            semantic: PatchField::Absent,
        };

        let (dlq_res, clear_res) = tokio::join!(
            update(&state, &auth, "shop", "orders", &id, &patch_url_and_dlq, &gated_policy),
            async {
                gated.until_entered().await;
                let res =
                    update(&state, &auth, "shop", "orders", &id, &clear_max, &fast_policy).await;
                gated.release();
                res
            }
        );

        clear_res.unwrap();
        let err = dlq_res.unwrap_err();
        assert_eq!(err.status, axum::http::StatusCode::BAD_REQUEST, "{}", err.message);
        assert!(
            state.engine.get_collection("shop", "orphan_dlq").is_err(),
            "post-await invariant check must fail before creating orphan_dlq"
        );
    }
}
