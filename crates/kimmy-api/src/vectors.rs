//! Vector configuration and search routes.

use std::borrow::Cow;
use std::collections::HashSet;
use std::sync::Arc;

use axum::extract::{Path, State};
use axum::{Json, http::StatusCode};
use kimmy_auth::Action;
use kimmy_core::{
    ChunkConfig, CollectionId, DocId, Metric, OpKind, ProviderConfig, VectorConfig, vector_meta,
};
use kimmy_vector::Access;
use kimmy_vector::search::{self, Hit, SearchOptions};
use serde::Deserialize;
use serde_json::{Value, json};
use tracing::warn;

use crate::error::{ApiError, ErrorCode, LogLevel};
use crate::exec::QueryStats;
use crate::json::{JsonBody, json_to_document};
use crate::state::{Auth, SharedState};

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/// A request-only mirror of [`VectorConfig`], for the same reason
/// `GrantInput` mirrors `kimmy_auth::Grant`: `VectorConfig` is not only the
/// request body here, it is also the stored and replicated form — carried
/// through `CollectionMeta` on disk (JSON) and through `VectorSet` on the
/// wire (BSON) — and several of its fields have always serialized an unset
/// `None` as an explicit `null` rather than omitting the key, because they
/// predate ADR-128 and were never given `skip_serializing_if`. Applying
/// [`crate::json::non_null_field`] to `VectorConfig` itself would refuse to
/// load or apply exactly the records this field's own absence already
/// produced — turning an upgrade into a node that cannot read its own
/// configuration. So the refusal lives here instead, on a type this route
/// alone deserializes from a fresh HTTP body, and converts into the real
/// type afterwards; the stored and replicated form is untouched.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VectorConfigInput {
    fields: Vec<String>,
    provider: ProviderConfigInput,
    dim: usize,
    #[serde(default)]
    metric: Metric,
    #[serde(default)]
    chunk: ChunkConfigInput,
    #[serde(default, deserialize_with = "crate::json::non_null_field")]
    document_prefix: Option<String>,
    #[serde(default, deserialize_with = "crate::json::non_null_field")]
    query_prefix: Option<String>,
}

impl From<VectorConfigInput> for VectorConfig {
    fn from(input: VectorConfigInput) -> Self {
        VectorConfig {
            fields: input.fields,
            provider: input.provider.into(),
            dim: input.dim,
            metric: input.metric,
            chunk: input.chunk.into(),
            document_prefix: input.document_prefix,
            query_prefix: input.query_prefix,
        }
    }
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ChunkConfigInput {
    max_chars: usize,
    overlap: usize,
    #[serde(deserialize_with = "crate::json::non_null_field")]
    max_tokens: Option<usize>,
}

impl Default for ChunkConfigInput {
    fn default() -> Self {
        let d = ChunkConfig::default();
        Self { max_chars: d.max_chars, overlap: d.overlap, max_tokens: d.max_tokens }
    }
}

impl From<ChunkConfigInput> for ChunkConfig {
    fn from(input: ChunkConfigInput) -> Self {
        ChunkConfig {
            max_chars: input.max_chars,
            overlap: input.overlap,
            max_tokens: input.max_tokens,
        }
    }
}

fn default_openai_key_env() -> String {
    "OPENAI_API_KEY".to_string()
}

fn default_cohere_key_env() -> String {
    "COHERE_API_KEY".to_string()
}

fn default_gemini_key_env() -> String {
    "GEMINI_API_KEY".to_string()
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProviderConfigInput {
    /// An empty body, not a unit variant, for the reason spelled out on
    /// [`ProviderConfig::Byo`]: serde has nowhere to apply `deny_unknown_fields`
    /// on an internally-tagged unit variant, so `{"kind":"byo","nosuch":1}`
    /// reached the handler as a plain `byo` with the typo dropped. Both types
    /// need the fix — this mirror is what the route deserializes, the core
    /// type is what the operator's profile map and the stored form do.
    Byo {},
    OpenAi {
        model: String,
        #[serde(default, deserialize_with = "crate::json::non_null_field")]
        endpoint: Option<String>,
        #[serde(default = "default_openai_key_env")]
        api_key_env: String,
        #[serde(default, deserialize_with = "crate::json::non_null_field")]
        dimensions: Option<usize>,
    },
    Ollama {
        model: String,
        endpoint: String,
    },
    CustomHttp {
        endpoint: String,
        #[serde(default, deserialize_with = "crate::json::non_null_field")]
        api_key_env: Option<String>,
    },
    Cohere {
        model: String,
        #[serde(default, deserialize_with = "crate::json::non_null_field")]
        endpoint: Option<String>,
        #[serde(default = "default_cohere_key_env")]
        api_key_env: String,
    },
    Gemini {
        model: String,
        #[serde(default, deserialize_with = "crate::json::non_null_field")]
        endpoint: Option<String>,
        #[serde(default = "default_gemini_key_env")]
        api_key_env: String,
    },
    Local {
        model: String,
    },
    Profile {
        name: String,
    },
}

impl From<ProviderConfigInput> for ProviderConfig {
    fn from(input: ProviderConfigInput) -> Self {
        match input {
            ProviderConfigInput::Byo {} => ProviderConfig::Byo {},
            ProviderConfigInput::OpenAi { model, endpoint, api_key_env, dimensions } => {
                ProviderConfig::OpenAi { model, endpoint, api_key_env, dimensions }
            }
            ProviderConfigInput::Ollama { model, endpoint } => {
                ProviderConfig::Ollama { model, endpoint }
            }
            ProviderConfigInput::CustomHttp { endpoint, api_key_env } => {
                ProviderConfig::CustomHttp { endpoint, api_key_env }
            }
            ProviderConfigInput::Cohere { model, endpoint, api_key_env } => {
                ProviderConfig::Cohere { model, endpoint, api_key_env }
            }
            ProviderConfigInput::Gemini { model, endpoint, api_key_env } => {
                ProviderConfig::Gemini { model, endpoint, api_key_env }
            }
            ProviderConfigInput::Local { model } => ProviderConfig::Local { model },
            ProviderConfigInput::Profile { name } => ProviderConfig::Profile { name },
        }
    }
}

pub async fn configure_vectors(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
    JsonBody(body): JsonBody<VectorConfigInput>,
) -> Result<Json<Value>, ApiError> {
    auth.require(Action::Ddl, &db, Some(&coll))?;
    let body: VectorConfig = body.into();
    admit_provider(&state, &body.provider).await?;
    // A schema change, off the async worker: it creates the shadow
    // collection, and waits for the single writer to do it.
    let meta = kimmy_storage::blocking(|| state.engine.configure_vectors(&db, &coll, body))?;
    // A changed dimension or metric makes any cached graph meaningless.
    invalidate_index(&state, &db, &coll);
    crate::audit::record_vectors(
        auth.principal(),
        "ConfigureVectors",
        &db,
        &coll,
        meta.vector.as_ref().map(|v| &v.provider),
    );
    Ok(Json(json!({
        "collection": meta.name,
        "vector": meta.vector,
        "shadow": kimmy_core::vector_meta::shadow_name(&meta.name),
    })))
}

/// This node's provider policy, asked before a configuration is stored.
///
/// Asked here, while the person who typed it is watching, and again when the
/// provider is built — the second because a configuration also arrives by
/// replication. A refusal is a `400` naming the variable or the host, never
/// a value: the policy refuses the *name* before anything reads it (ADR-115).
async fn admit_provider(
    state: &SharedState,
    provider: &kimmy_core::ProviderConfig,
) -> Result<(), ApiError> {
    state.providers.check_configure(provider).await.map_err(|e| match &e {
        // The node's lookups were busy: its state, not the configuration's.
        kimmy_vector::PolicyError::Endpoint(refused) if refused.is_lookups_busy() => {
            ApiError::resolver_busy(refused.to_string())
        }
        _ => ApiError::bad_request(e.to_string()),
    })
}

pub async fn get_vector_config(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    auth.require(Action::Read, &db, Some(&coll))?;
    let meta = crate::exec::collection(&state, &db, &coll)?;
    Ok(Json(json!({ "vector": meta.vector })))
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct DisableQuery {
    /// Discard the stored vectors as well as the configuration.
    drop_vectors: bool,
}

pub async fn disable_vectors(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
    crate::json::QueryParams(q): crate::json::QueryParams<DisableQuery>,
) -> Result<Json<Value>, ApiError> {
    auth.require(Action::Ddl, &db, Some(&coll))?;
    // Resolved *before* the call: dropping the vectors also drops the shadow
    // collection, and afterwards there is no id left to forget the graph under.
    let shadow = state.engine.vector_collection(&db, &coll).ok().flatten().map(|s| s.id);
    // With `drop_vectors`, a burial of the shadow collection in the same
    // transaction as the configuration (ADR-192): off the worker.
    let off = kimmy_storage::blocking(|| {
        state.engine.disable_vectors_reporting(&db, &coll, q.drop_vectors)
    })?;
    if let Some(id) = shadow {
        state.vectors.invalidate(id);
    }
    // Recorded whenever this call changed something: turning the
    // configuration off, or dropping vectors a partial disable left behind.
    if off.disabled {
        crate::audit::record_vectors(auth.principal(), "DisableVectors", &db, &coll, None);
    } else if off.dropped_vectors {
        crate::audit::record_vectors(auth.principal(), "DropVectors", &db, &coll, None);
    }
    // What this call did, not what it asked for: a disable sent again finds
    // nothing to turn off, and drops vectors only if some were left.
    Ok(Json(json!({ "disabled": off.disabled, "droppedVectors": off.dropped_vectors })))
}

// ---------------------------------------------------------------------------
// Forgetting a dropped collection's graph
// ---------------------------------------------------------------------------

/// Forget a dropped collection's vector index, however the drop reached this
/// node — and a reconfigured collection's, for the same reason.
///
/// [`crate::exec::drop_collection`], [`crate::exec::drop_database`] and
/// [`disable_vectors`] forget synchronously, which is what makes a single node
/// correct with no wiring at all. This is the other half, and the split is the
/// one ADR-052 draws for token state. A drop that arrives by replication is
/// applied by the sync path on the member that receives it, and that member
/// never runs the route — so without this it holds the graph in memory and the
/// snapshot on disk for a collection that no longer exists, for the life of
/// the process. Seen on a three-member cluster twelve hours after every user
/// collection had been dropped: 353 MiB of resident graphs and 280 MiB of
/// snapshots on the member that had held the vectors, against nothing on its
/// two peers, and stable rather than draining.
///
/// It reads the entry stream the apply path already publishes and touches
/// nothing else. It cannot fail a sync round, change what an apply decides, or
/// change what is witnessed: an entry reaches here only once it is committed
/// and published, and what happens to it afterwards is this task's alone.
///
/// Subscribing happens **here**, not inside the returned future, so the
/// caller's `tokio::spawn` cannot miss an entry published between the call and
/// the task being polled for the first time.
pub fn invalidator(state: &SharedState) -> impl std::future::Future<Output = ()> + use<> {
    let mut events = state.engine.subscribe();
    let mut buried = state.engine.subscribe_buried();
    let state = Arc::clone(state);

    async move {
        loop {
            let received = tokio::select! {
                received = events.recv() => received,
                notice = buried.recv() => {
                    if !forget_buried(&state, notice) {
                        return;
                    }
                    continue;
                }
            };
            match received {
                Ok(entry) if entry.kind == OpKind::DropCollection => {
                    // The entry names what was dropped: the shadow itself when
                    // the vectors were discarded on their own, the parent when
                    // a whole collection went. A parent's drop takes its shadow
                    // in the same transaction and mints no entry for it — but
                    // ids are derived from names, so the shadow's is computable
                    // from the name this entry does carry, and the shadow is
                    // the only one of the two that can hold a graph. So one
                    // id is reconciled, by one point read of the shadow's
                    // name; the parent is never looked up. The fallback, for a
                    // body this node cannot read, is the lookup
                    // by the entry's own id — which then names the parent, and
                    // forgets nothing, on a parent's drop; that is the case
                    // `Lagged` below and the startup sweep still cover.
                    match entry.body.as_deref().and_then(|b| {
                        bson::deserialize_from_slice::<kimmy_core::CollectionRef>(b).ok()
                    }) {
                        Some(target) => forget_dropped(&state, &target.db, &target.name),
                        None => forget_unless_live(
                            &state,
                            entry.collection,
                            kimmy_storage::blocking(|| {
                                state.engine.collection_by_id(entry.collection)
                            })
                            .map(|live| live.map(|meta| meta.created)),
                        ),
                    }
                }
                Ok(entry) if entry.kind == OpKind::ConfigureVectors => {
                    // A reconfiguration keeps its shadow and writes no vector,
                    // so nothing else on this node notices it: the generation
                    // does not move, no drop is minted, and a graph built for
                    // the previous metric or width matches the cache on every
                    // test it has except its shape. The entry names the parent
                    // by database and collection; the shadow's id is derived
                    // from those, as the drop arm derives it.
                    //
                    // A question, not a command — the rule the drop arm
                    // follows, for the same reason: the entry is history. A
                    // pull window starts *at* the requester's last witnessed
                    // stamp, inclusive, on whichever origin it trails most,
                    // and re-scans every origin's entries above it; the sync
                    // path re-applies an already-applied entry idempotently
                    // and publishes it again. So the same `ConfigureVectors`
                    // reaches here once more in the next round with news from
                    // its origin, and on every round while any other origin's
                    // position on the issuer sits below its stamp — under lag,
                    // tens of times. Forgetting on each would discard a graph
                    // already rebuilt for the configuration in force, and the
                    // next search would pay a multi-second build for nothing.
                    // The configuration the entry carries is not consulted
                    // either: it is what was configured *then*, and a later
                    // entry may have moved it since. What the graph must match
                    // is what the store says now, so that is read, by one
                    // point read of the parent, and the cache forgets only a
                    // graph that does not match it. On the member that took
                    // the request the route has already forgotten the old
                    // graph itself, and this finds nothing or the new one.
                    //
                    // Correctness does not rest on this arm at all: the cache
                    // records the shape a graph was built for and declines
                    // one that does not match at the next search
                    // (`IndexCache`), and `HnswIndex::load` refuses a snapshot
                    // of another shape, so an entry read late or lost to
                    // `Lagged` below costs the stale graph its memory until
                    // that search and nothing else.
                    if let Some(body) = &entry.body
                        && let Ok(target) =
                            bson::deserialize_from_slice::<kimmy_core::VectorSet>(body)
                    {
                        forget_reconfigured(&state, &target.db, &target.collection);
                    }
                }
                Ok(_) => {}
                // Missed entries: which collections were dropped is unknown, so
                // the cache is reconciled against what this node actually holds
                // rather than trusted. Clearing it outright, as the token-state
                // consumer does, is not the equivalent here — that would delete
                // every snapshot on the node and charge a rebuild for
                // collections that are perfectly alive.
                Err(tokio::sync::broadcast::error::RecvError::Lagged(missed)) => {
                    reconcile_cache(&state, missed);
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
            }
        }
    }
}

/// Reconcile the vector cache against the collections this node holds, for a
/// consumer that missed notices and so cannot say which collections went.
fn reconcile_cache(state: &SharedState, missed: u64) {
    // One read transaction over the catalogue, on a task that
    // is otherwise only ever waiting: off the worker, like
    // every other storage step. `live_collections`, not
    // `all_collection_ids`: the latter hides every paired
    // shadow (ADR-138), which is every id a graph is keyed by.
    match kimmy_storage::blocking(|| state.engine.live_collections()) {
        Ok(live) => {
            // Resident entries first, then the disk. A snapshot
            // whose entry was evicted under the budget, or that
            // a previous process wrote, has no entry to be
            // forgotten through, so the map walk alone would
            // leave it — and a lost drop is exactly the case
            // where nothing else will ever name it. Staging
            // directories are kept: this is a running node, and
            // a build may be writing one this instant.
            let forgotten = state.vectors.forget_absent(&live);
            let swept = kimmy_storage::blocking(|| {
                state.vectors.sweep_snapshots(&live, kimmy_vector::Staging::Keep)
            });
            warn!(
                missed,
                forgotten,
                swept,
                "vector index consumer fell behind; reconciled the cache \
                 against the collections this node holds"
            );
        }
        Err(e) => warn!(
            missed,
            error = %e,
            "vector index consumer fell behind and could not list this \
             node's collections; a collection dropped in the meantime may \
             keep its index and its snapshot until this node restarts"
        ),
    }
}

/// Forget the graphs of collections buried with no entry to say so (ADR-229): a
/// sweep under a database's tombstone, a snapshot page's drop. A notice names
/// each collection by database and name, which is what [`forget_dropped`] reads
/// the shadow from; one missed is reconciled as an entry missed is. `false`
/// when the channel has closed.
fn forget_buried(
    state: &SharedState,
    notice: std::result::Result<
        Arc<kimmy_storage::Buried>,
        tokio::sync::broadcast::error::RecvError,
    >,
) -> bool {
    match notice {
        Ok(notice) => {
            for collection in &notice.collections {
                forget_dropped(state, &collection.db, &collection.name);
            }
            true
        }
        Err(tokio::sync::broadcast::error::RecvError::Lagged(missed)) => {
            reconcile_cache(state, missed);
            true
        }
        Err(tokio::sync::broadcast::error::RecvError::Closed) => false,
    }
}

/// Forget the graph a drop of `db.name` strands, by one point read.
///
/// The graph is keyed by the **shadow**, so that is the only id worth
/// reconciling: `name` when it is a shadow already (the vectors were
/// discarded on their own), else `shadow_name(name)` (the whole collection
/// went, shadow with it). Its id is derived from that name (ADR-031), and
/// `get_collection` is a keyed read of the one row, so the common path costs
/// one row rather than the two catalogue walks it used to — which matters on
/// this task in particular, since its lateness is what trips `Lagged` on the
/// 1,024-entry ring.
///
/// What the read finds is handed to [`forget_unless_live`], which says why a
/// read of live state, and not the entry, is what decides.
fn forget_dropped(state: &SharedState, db: &str, name: &str) {
    let vector_shadows: Vec<String> = if vector_meta::is_shadow(name) {
        vec![name.to_owned()]
    } else {
        kimmy_core::summary_meta::dependent_shadow_names(name)
            .into_iter()
            .filter(|s| vector_meta::is_shadow(s))
            .collect()
    };
    for shadow in vector_shadows {
        let id = CollectionId::derive(db, &shadow);
        let live = kimmy_storage::blocking(|| match state.engine.get_collection(db, &shadow) {
            Ok(meta) => Ok(Some(meta.created)),
            Err(kimmy_storage::StorageError::Core(kimmy_core::Error::CollectionNotFound {
                ..
            })) => Ok(None),
            Err(e) => Err(e),
        });
        forget_unless_live(state, id, live);
    }
}

/// Forget the graph a reconfiguration of `db.name` strands, by one point
/// read of the parent.
///
/// The shadow holds the graph, and its id is derived from the parent's name
/// (ADR-031); the parent holds the configuration, so it is the row read.
/// What the read finds decides, on the rule [`forget_unless_live`] states
/// for a drop: a configuration in force, and the cache is asked whether the
/// graph it holds matches that shape (`IndexCache::forget_unless_shaped`),
/// which is a no-op for an entry re-delivered after the rebuild. No
/// configuration — a replicated disable, which is what `disable_vectors`
/// does on the member that ran it — or no collection at all, and the graph
/// goes as it would on a drop; either finds nothing resident on a re-delivery
/// and costs nothing. A read that failed outright is logged and the graph
/// left in place, on the trade `forget_unless_live` makes: memory rather
/// than answers, and the shape check in `serve` refuses the graph regardless.
fn forget_reconfigured(state: &SharedState, db: &str, name: &str) {
    let id = CollectionId::derive(db, &vector_meta::shadow_name(name));
    let configured = kimmy_storage::blocking(|| match state.engine.get_collection(db, name) {
        Ok(meta) => Ok(meta.vector.map(|cfg| (cfg.metric, cfg.dim))),
        Err(kimmy_storage::StorageError::Core(kimmy_core::Error::CollectionNotFound {
            ..
        })) => Ok(None),
        Err(e) => Err(e),
    });
    match configured {
        Ok(Some((metric, dim))) => {
            state.vectors.forget_unless_shaped(id, metric, dim);
        }
        Ok(None) => state.vectors.invalidate(id),
        Err(e) => warn!(
            error = %e,
            collection = id.0,
            "could not read a reconfigured collection's configuration; leaving its vector \
             index in place, which costs memory rather than answers"
        ),
    }
}

/// Forget a collection's graph, but **only what the live collection under the
/// id does not account for**.
///
/// A drop entry reaches this task as history, not as news: the feed is a
/// bounded ring, and a burst of writes — five hundred chunks of one document
/// is five hundred entries — can put a drop arbitrarily far behind the writer.
/// By the time it arrives the name may have been created again, and because a
/// collection id is derived from its name the new collection has the same id,
/// the same cache key and the same snapshot path. Acting on the entry alone
/// would then delete a live index that nobody dropped.
///
/// So the entry only says which id to *look at*; what decides is what this
/// node holds under it now — `live`, the `created` stamp of the collection
/// the caller found there, or `None` for none. That is a read of state the
/// drop has already committed, and it makes this task's correctness
/// independent of how far behind it is — and of whether any particular drop
/// is announced at all, which is not this crate's decision to depend on.
///
/// Finding a collection under the id is not the end of it, though. One
/// anti-entropy round can deliver the drop and the recreate together, all
/// committed before this task reads the drop, and then the id *is* live —
/// held by a collection the graph was never built for. The cache compares
/// the incarnation, entry and snapshot each on its own stamp, and forgets
/// what belongs to the previous one.
///
/// Check-then-act, and known to be: the caller read `created` from the store,
/// and a drop and a recreate landing between that read and the reconcile
/// would have the cache compare against a stamp that is already history.
/// That is the class `IndexCache::forget_absent`'s doc names and accepts, and
/// it costs a rebuild, never a wrong answer — `serve`, `HnswIndex::load` and
/// the `created` checks in `forget_unless_created` all refuse the other
/// incarnation regardless, and the next drop entry, or `Lagged`, reconciles
/// again. A read that failed outright is logged and the graph left in place,
/// on the same trade.
fn forget_unless_live(
    state: &SharedState,
    id: CollectionId,
    live: Result<Option<kimmy_core::Hlc>, kimmy_storage::StorageError>,
) {
    match live {
        Ok(live) => {
            state.vectors.forget_unless_created(id, live);
        }
        Err(e) => warn!(
            error = %e,
            collection = id.0,
            "could not tell whether a dropped collection is gone; leaving its vector index \
             in place, which costs memory rather than answers"
        ),
    }
}

// ---------------------------------------------------------------------------
// Client-supplied vectors
// ---------------------------------------------------------------------------

/// One chunk of a document, embedded by the client.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChunkInput {
    /// Chunk number within the document, in split order.
    pub chunk: u32,
    pub vector: Vec<f32>,
    /// The text this vector was produced from. Used by the keyword half of
    /// hybrid search, and shown to explain *why* a chunk matched.
    #[serde(default)]
    pub text: String,
}

/// Maximum number of documents accepted in one bulk vector ingest request.
pub const MAX_BULK_VECTORS: usize = 1_000;

/// One document's chunk set in a `POST .../vectors/bulk` request.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BulkVectorItem {
    #[serde(rename = "_id")]
    pub id: Value,
    pub chunks: Vec<ChunkInput>,
}

/// Validate one document's chunk list against `config.dim`, vector
/// searchability, and chunk-number uniqueness.
fn validate_chunks(chunks: &[ChunkInput], dim: usize) -> Result<(), ApiError> {
    for chunk in chunks {
        if chunk.vector.len() != dim {
            return Err(ApiError::bad_request(format!(
                "chunk {} has {} dimensions, but this collection stores {dim}",
                chunk.chunk,
                chunk.vector.len(),
            )));
        }
        // A component too large to square in a 32-bit float (above about
        // 1.8e19, or one that parsed to infinity) makes every distance to the
        // vector NaN, and the graph's distance asserts against that (ADR-241).
        if !kimmy_vector::search::searchable(&chunk.vector) {
            return Err(ApiError::bad_request(format!(
                "chunk {} has a vector too large to score: its squared length is not a finite \
                 32-bit float",
                chunk.chunk
            )));
        }
    }
    if chunks.len() == 2 && chunks[0].chunk == chunks[1].chunk {
        return Err(ApiError::bad_request(
            "two chunks share a number; each chunk of a document must be numbered once",
        ));
    }
    if chunks.len() > 2 {
        let mut numbers: Vec<u32> = chunks.iter().map(|c| c.chunk).collect();
        numbers.sort_unstable();
        numbers.dedup();
        if numbers.len() != chunks.len() {
            return Err(ApiError::bad_request(
                "two chunks share a number; each chunk of a document must be numbered once",
            ));
        }
    }
    Ok(())
}

/// Build the `VectorRecord` set for one document from its source read metadata and
/// validated client chunks.
#[allow(clippy::too_many_arguments)]
fn build_client_records_parts(
    doc_id: &DocId,
    stamp: kimmy_core::Stamp,
    oldest: Option<kimmy_core::Hlc>,
    lives: &[kimmy_core::Stamp],
    made_under: Option<u64>,
    made_of: Option<[u8; 16]>,
    set: kimmy_core::Hlc,
    chunks: Vec<ChunkInput>,
) -> Vec<kimmy_core::VectorRecord> {
    if chunks.is_empty() {
        vec![kimmy_core::VectorRecord::empty_set(
            doc_id.clone(),
            stamp,
            set,
            None,
            lives.to_vec(),
            None,
            None,
        )]
    } else {
        chunks
            .into_iter()
            .map(|c| kimmy_core::VectorRecord {
                source: doc_id.clone(),
                chunk: c.chunk,
                source_hlc: stamp.hlc,
                source_node: stamp.node,
                source_epoch: stamp.epoch,
                source_lives: lives.to_vec(),
                marker: false,
                set,
                source_oldest: oldest,
                vector: c.vector,
                text: c.text,
                config: made_under,
                text_fp: made_of,
            })
            .collect()
    }
}

/// The set of one document that a client puts.
struct ClientSet {
    document: DocId,
    /// The fingerprint of the text that the document held when the put read it first, where the server embeds the
    /// collection. What the client made its vectors of is not known, and nothing read later says more about it.
    made_of: Option<[u8; 16]>,
    records: Vec<kimmy_core::VectorRecord>,
}

impl ClientSet {
    fn encode(&self) -> kimmy_storage::Result<kimmy_storage::VectorWrite> {
        let source = kimmy_core::ChunkSource::from(&self.document);
        kimmy_storage::VectorWrite::encode(&self.document, &source, &self.records)
    }
}

/// `sets` once more, each of its document as it is stored now and with a new id. Where a document is gone, the answer is
/// `gone` of its place.
///
/// **No set gets the fingerprint of another text (ADR-328).** Where the server embeds the collection and the text has
/// changed since the put read it, the set is left out: stored for the new text it would pass for vectors of it, over the
/// server's own, until the document changed again. So the put comes to what it had come to if it had been stored before
/// the change: the server's vectors of the new text stand, or whatever changed the text brings them.
fn made_again(
    engine: &kimmy_storage::Engine,
    meta: &kimmy_storage::CollectionMeta,
    config: &VectorConfig,
    sets: &mut [ClientSet],
    gone: impl Fn(usize, &DocId) -> ApiError,
) -> Result<Vec<kimmy_storage::VectorWrite>, ApiError> {
    // The headers are enough where no text is compared, as they are for the first time.
    let mut headers = if config.provider.embeds_server_side() {
        None
    } else {
        let ids: Vec<DocId> = sets.iter().map(|set| set.document.clone()).collect();
        Some(engine.read_sources_meta(meta, &ids, &[])?.into_iter())
    };
    let mut writes = Vec::with_capacity(sets.len());
    for (i, of) in sets.iter_mut().enumerate() {
        let (stamp, oldest, lives) = if let Some(headers) = &mut headers {
            let read = headers.next().flatten().filter(|read| read.live);
            let read = read.ok_or_else(|| gone(i, &of.document))?;
            (read.stamp, read.oldest, read.lives)
        } else {
            let read = engine.read_source(meta, &of.document, &[])?;
            let (read, document) = read
                .and_then(|mut read| read.document.take().map(|document| (read, document)))
                .ok_or_else(|| gone(i, &of.document))?;
            let text = kimmy_storage::extract_text(&document, config);
            if of.made_of != Some(kimmy_storage::text_fingerprint(&text)) {
                continue;
            }
            (read.stamp, read.oldest, read.lives)
        };
        let set = engine.new_vector_set();
        for record in &mut of.records {
            record.source_hlc = stamp.hlc;
            record.source_node = stamp.node;
            record.source_epoch = stamp.epoch;
            record.source_lives.clone_from(&lives);
            record.set = set;
            // A client's empty set is of the version alone.
            if !record.is_empty_set() {
                record.source_oldest = oldest;
            }
        }
        writes.push(of.encode()?);
    }
    Ok(writes)
}

/// How often a put that another went past is made again before it holds the writer for that.
const AGAIN_WITHOUT_THE_WRITER: usize = 2;

/// Store the sets of a put that another went past (ADR-328).
///
/// A put reads the document and makes its set before it has the writer. Where another put of the same document is
/// stored in between, the set is lower than the one held, and the storage refuses it with the answer for a document
/// that has not come yet. `make` gives the sets of the documents as they are stored when it is called, which are above
/// what is held then. The last time it is called with the writer held: nothing goes past, and what is refused still is
/// refused for the document. Not at once, because every put that waits for the writer meanwhile would then be passed by
/// this one. A refusal that says that the document has not come (`make_again` is `false`) ends it.
fn put_again(
    state: &SharedState,
    meta: &kimmy_storage::CollectionMeta,
    shadow: &kimmy_storage::CollectionMeta,
    mut make: impl FnMut() -> Result<Vec<kimmy_storage::VectorWrite>, ApiError>,
) -> Result<usize, ApiError> {
    for _ in 0..AGAIN_WITHOUT_THE_WRITER {
        let writes = make()?;
        #[cfg(test)]
        tests::the_puts_document_is_read();
        match state.engine.put_vectors_of_a_client_many(meta, shadow, writes) {
            Err(kimmy_storage::StorageError::DocumentNotHere { make_again: true, .. }) => {}
            stored => return Ok(stored?),
        }
    }
    state.engine.put_vectors_of_a_client_made_under_the_writer(meta, shadow, make)
}

/// Store client-supplied vectors for many documents in one atomic commit
/// (ADR-294).
///
/// Validates all items, checks duplicate `_id`s in the batch, reads all source
/// documents in one read transaction (`404` all-or-nothing if any is missing
/// or tombstoned), pre-encodes all `VectorWrite`s outside the write lock
/// (ADR-149), and commits every document's chunk set in one atomic write
/// transaction.
pub async fn put_vectors_bulk(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
    JsonBody(body): JsonBody<Vec<BulkVectorItem>>,
) -> Result<Json<Value>, ApiError> {
    let meta = authorize_write(&state, &auth, &db, &coll)?;

    let Some(config) = meta.vector.clone() else {
        return Err(ApiError::bad_request(format!(
            "collection {coll:?} has no vector configuration; POST to \
             /v1/db/{db}/coll/{coll}/vector to enable it"
        )));
    };

    if body.len() > MAX_BULK_VECTORS {
        return Err(ApiError::bad_request(format!(
            "a bulk vector put takes at most {MAX_BULK_VECTORS} documents, got {}",
            body.len()
        )));
    }

    if body.is_empty() {
        return Ok(Json(json!({ "documents": 0, "stored": 0 })));
    }

    let mut doc_ids: Vec<DocId> = Vec::with_capacity(body.len());
    let mut seen_ids: HashSet<DocId> = HashSet::with_capacity(body.len());
    let mut chunk_lists: Vec<Vec<ChunkInput>> = Vec::with_capacity(body.len());
    for (i, item) in body.into_iter().enumerate() {
        let bson_id = crate::json::json_to_bson(&item.id)
            .map_err(|e| ApiError { message: format!("item at index {i}: {}", e.message), ..e })?;
        let doc_id = DocId::try_from_bson(&bson_id)
            .map_err(|e| ApiError::bad_request(format!("item at index {i}: invalid `_id`: {e}")))?;
        kimmy_core::limits::check_id(&doc_id)
            .map_err(|e| ApiError::bad_request(format!("item at index {i}: {e}")))?;
        if !seen_ids.insert(doc_id.clone()) {
            return Err(ApiError::bad_request(format!(
                "item at index {i}: duplicate `_id` {doc_id} in bulk vector request"
            )));
        }
        validate_chunks(&item.chunks, config.dim)
            .map_err(|e| ApiError { message: format!("item at index {i}: {}", e.message), ..e })?;
        doc_ids.push(doc_id);
        chunk_lists.push(item.chunks);
    }

    let embeds_server_side = config.provider.embeds_server_side();
    let made_under = (!embeds_server_side).then(|| config.fingerprint());
    let doc_count = doc_ids.len();

    enum BulkReads {
        Meta(Vec<kimmy_storage::SourceMetaRead>),
        Full(Vec<kimmy_storage::SourceRead>),
    }

    // Header-only read fast path when `!embeds_server_side` (`byo`): avoids copying and
    // BSON-deserializing all source documents when only liveness + stamp/meta are needed (ADR-299).
    let bulk_reads = if !embeds_server_side {
        let source_reads =
            kimmy_storage::blocking(|| state.engine.read_sources_meta(&meta, &doc_ids, &[]))?;
        let mut reads = Vec::with_capacity(doc_count);
        for (i, (doc_id, read)) in doc_ids.iter().zip(source_reads).enumerate() {
            let Some(read) = read.filter(|r| r.live) else {
                return Err(ApiError::not_found(format!(
                    "item at index {i}: no document with _id {doc_id}"
                )));
            };
            reads.push(read);
        }
        BulkReads::Meta(reads)
    } else {
        let source_reads =
            kimmy_storage::blocking(|| state.engine.read_sources(&meta, &doc_ids, &[]))?;
        let mut reads = Vec::with_capacity(doc_count);
        for (i, (doc_id, read)) in doc_ids.iter().zip(source_reads).enumerate() {
            let Some(read) = read.filter(|r| r.document.is_some()) else {
                return Err(ApiError::not_found(format!(
                    "item at index {i}: no document with _id {doc_id}"
                )));
            };
            reads.push(read);
        }
        BulkReads::Full(reads)
    };

    let shadow = state
        .engine
        .vector_collection(&db, &coll)?
        .ok_or_else(|| ApiError::not_found("vector collection is missing"))?;

    // Pre-encode all VectorWrites off the async worker and outside the write
    // lock (ADR-149), then commit every document's chunk set in one atomic txn.
    let stored = kimmy_storage::blocking(|| {
        let mut sets = Vec::with_capacity(doc_count);
        let mut writes = Vec::with_capacity(doc_count);
        let mut make = |doc_id: DocId, stamp, oldest, lives: &[_], made_of, chunks| {
            let set = state.engine.new_vector_set();
            let records = build_client_records_parts(
                &doc_id, stamp, oldest, lives, made_under, made_of, set, chunks,
            );
            let set = ClientSet { document: doc_id, made_of, records };
            writes.push(set.encode()?);
            sets.push(set);
            Ok::<(), ApiError>(())
        };
        match bulk_reads {
            BulkReads::Meta(reads) => {
                for ((doc_id, read), chunks) in doc_ids.into_iter().zip(reads).zip(chunk_lists) {
                    make(doc_id, read.stamp, read.oldest, &read.lives, None, chunks)?;
                }
            }
            BulkReads::Full(reads) => {
                for ((doc_id, read), chunks) in doc_ids.into_iter().zip(reads).zip(chunk_lists) {
                    let made_of = read
                        .document
                        .as_ref()
                        .map(|document| kimmy_storage::extract_text(document, &config))
                        .map(|text| kimmy_storage::text_fingerprint(&text));
                    make(doc_id, read.stamp, read.oldest, &read.lives, made_of, chunks)?;
                }
            }
        }
        #[cfg(test)]
        tests::the_puts_document_is_read();
        match state.engine.put_vectors_of_a_client_many(&meta, &shadow, writes) {
            Err(kimmy_storage::StorageError::DocumentNotHere { make_again: true, .. }) => {
                put_again(&state, &meta, &shadow, || {
                    made_again(&state.engine, &meta, &config, &mut sets, |i, doc_id| {
                        ApiError::not_found(format!(
                            "item at index {i}: no document with _id {doc_id}"
                        ))
                    })
                })
            }
            stored => stored.map_err(ApiError::from),
        }
    })?;

    Ok(Json(json!({ "documents": doc_count, "stored": stored })))
}

/// Store vectors a client computed itself.
///
/// This is what makes the `byo` provider usable. `byo` is the default — it is
/// what you get with no external service and no bundled model — but until now
/// there was no way to supply the vectors it expects, so search on such a
/// collection returned nothing, always.
///
/// **Replace-all, per document.** The body is the complete set of chunks for
/// this document; anything previously stored under it and not named here is
/// removed. That mirrors what the embedding worker does, and it is the only
/// semantics that keeps a shortened document from leaving orphan chunks
/// matching text it no longer contains.
///
/// The server supplies `source` and `source_hlc` from the document it already
/// holds, so a client never has to know the internal record shape — and
/// staleness detection keeps working, because the HLC is the document's own
/// rather than something a client could get wrong. It supplies the
/// configuration fingerprint too, for a `byo` collection (below).
pub async fn put_document_vectors(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll, id)): Path<(String, String, String)>,
    JsonBody(body): JsonBody<Vec<ChunkInput>>,
) -> Result<Json<Value>, ApiError> {
    // Writing derived data about a document is a write on that collection, not
    // an administrative act.
    let meta = authorize_write(&state, &auth, &db, &coll)?;

    let Some(config) = meta.vector.clone() else {
        return Err(ApiError::bad_request(format!(
            "collection {coll:?} has no vector configuration; POST to \
             /v1/db/{db}/coll/{coll}/vector to enable it"
        )));
    };

    for chunk in &body {
        if chunk.vector.len() != config.dim {
            return Err(ApiError::bad_request(format!(
                "chunk {} has {} dimensions, but this collection stores {}",
                chunk.chunk,
                chunk.vector.len(),
                config.dim
            )));
        }
        // A component too large to square in a 32-bit float (above about
        // 1.8e19, or one that parsed to infinity) makes every distance to the
        // vector NaN, and the graph's distance asserts against that (ADR-241).
        if !kimmy_vector::search::searchable(&chunk.vector) {
            return Err(ApiError::bad_request(format!(
                "chunk {} has a vector too large to score: its squared length is not a finite \
                 32-bit float",
                chunk.chunk
            )));
        }
    }

    let mut numbers: Vec<u32> = body.iter().map(|c| c.chunk).collect();
    numbers.sort_unstable();
    numbers.dedup();
    if numbers.len() != body.len() {
        return Err(ApiError::bad_request(
            "two chunks share a number; each chunk of a document must be numbered once",
        ));
    }

    // The document has to exist: `source_hlc` comes from it, and without one
    // there is nothing for staleness to compare against. `source_oldest` comes
    // from the same read, over every cell of the document: the server cannot
    // know what the client read to make its vectors (ADR-231).
    let doc_id = crate::exec::parse_id(&id)?;
    let read = state
        .engine
        .read_source(&meta, &doc_id, &[])?
        .filter(|read| read.document.is_some())
        .ok_or_else(|| ApiError::not_found(format!("no document with _id {id}")))?;

    let shadow = state
        .engine
        .vector_collection(&db, &coll)?
        .ok_or_else(|| ApiError::not_found("vector collection is missing"))?;

    // Into a collection the server embeds the records carry the fingerprint of
    // the text the stored document holds, from that same read, as the worker's
    // do: such a record is kept until the document changes, and under merge
    // policy `field` a change of the text can leave the stamp. A `byo`
    // collection has no embedded text, and nothing judges its records by one.
    let made_of = config
        .provider
        .embeds_server_side()
        .then(|| {
            read.document.as_ref().map(|document| kimmy_storage::extract_text(document, &config))
        })
        .flatten()
        .map(|text| kimmy_storage::text_fingerprint(&text));

    // Into a `byo` collection the records carry the configuration's
    // fingerprint, as the worker's do (ADR-203). Nothing judges a `byo`
    // collection's records, but a later switch to a server-side provider does,
    // and then these read as made under another configuration on every member,
    // so an owner that stops part-way through re-embedding them leaves the rest
    // for whoever takes over. Into a collection the server embeds they carry
    // none, and are judged by their version as before: kept until the document
    // changes or a configuration change's backfill forces them.
    let made_under = (!config.provider.embeds_server_side()).then(|| config.fingerprint());
    let of_none = body.is_empty();
    // One id for the whole put, minted here: every record of the set carries it, and a set is ordered by the version of
    // the document it was made from and then by this id.
    let set = state.engine.new_vector_set();
    let records: Vec<kimmy_core::VectorRecord> = if body.is_empty() {
        // A put of no chunks says this version of the document has none: the client's empty set, which carries no
        // fingerprint, so a collection the server embeds makes the vectors again.
        vec![kimmy_core::VectorRecord::empty_set(
            doc_id.clone(),
            read.stamp,
            set,
            None,
            read.lives.clone(),
            None,
            None,
        )]
    } else {
        body.into_iter()
            .map(|c| kimmy_core::VectorRecord {
                source: doc_id.clone(),
                chunk: c.chunk,
                source_hlc: read.stamp.hlc,
                source_node: read.stamp.node,
                source_epoch: read.stamp.epoch,
                source_lives: read.lives.clone(),
                marker: false,
                set,
                source_oldest: read.oldest,
                vector: c.vector,
                text: c.text,
                config: made_under,
                text_fp: made_of,
            })
            .collect()
    };

    // No cache invalidation: `put_vectors` bumps the collection's vector
    // generation, which is what the search path reads to notice a write, and
    // it is all the embedding worker does for the identical write. Forgetting
    // the entry outright also deleted the snapshot on every stored document,
    // which cost a full rebuild on the next search rather than the bounded
    // staleness the index is designed around. The snapshot that stays behind
    // is not trusted past this write: the cache remembers the generation it
    // wrote it at and will not call it fresh again (`IndexCache::try_snapshot`).
    // What was stored, as the write says it: a set made from what a drop of the
    // collection has ended is not stored, and is no error.
    #[cfg(test)]
    tests::the_puts_document_is_read();
    let stored = match state.engine.put_vectors_of_a_client(&meta, &shadow, &doc_id, &records) {
        Err(kimmy_storage::StorageError::DocumentNotHere { make_again: true, .. }) => {
            let mut sets = [ClientSet { document: doc_id, made_of, records }];
            kimmy_storage::blocking(|| {
                put_again(&state, &meta, &shadow, || {
                    made_again(&state.engine, &meta, &config, &mut sets, |_, _| {
                        ApiError::not_found(format!("no document with _id {id}"))
                    })
                })
            })?
        }
        stored => stored?,
    };
    // The client's empty set is not a chunk: a put of none stored none.
    let stored = if of_none { 0 } else { stored };

    Ok(Json(json!({ "stored": stored, "_id": id })))
}

/// Read back the vectors stored for one document.
pub async fn get_document_vectors(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll, id)): Path<(String, String, String)>,
) -> Result<Json<Value>, ApiError> {
    auth.require(Action::Read, &db, Some(&coll))?;
    let doc_id = crate::exec::parse_id(&id)?;
    // The collection, then its shadow's row, then the chunks, in that order, as a search reads them (ADR-231): a
    // request that found the collection reads a row that carries a walk's mark, or reads its chunks after the walk.
    let source = crate::exec::collection(&state, &db, &coll)?;
    let Some(shadow) = state.engine.vector_collection(&db, &coll)? else {
        return Err(ApiError::not_found("vector collection is missing"));
    };
    let records = state.engine.get_vectors(&shadow, &doc_id)?;
    #[cfg(test)]
    tests::the_chunks_are_read();
    // A document that is gone has no chunks to serve, whatever the worker has not removed yet.
    let live = state.engine.document_stamp(&source, &doc_id)?.is_some();

    let chunks: Vec<Value> = records
        .into_iter()
        .filter(|r| live && !made_from_what_a_walk_will_remove(&shadow, r.source_oldest))
        .map(|r| json!({ "chunk": r.chunk, "vector": r.vector, "text": r.text }))
        .collect();
    Ok(Json(json!({ "count": chunks.len(), "chunks": chunks })))
}

/// Delete every vector stored for one document. In a collection the server
/// embeds, the server then makes them again from the stored document: the
/// vectors there are the server's.
pub async fn delete_document_vectors(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll, id)): Path<(String, String, String)>,
) -> Result<Json<Value>, ApiError> {
    let meta = authorize_write(&state, &auth, &db, &coll)?;
    let doc_id = crate::exec::parse_id(&id)?;
    let Some(shadow) = state.engine.vector_collection(&db, &coll)? else {
        return Err(ApiError::not_found("vector collection is missing"));
    };
    // No cache invalidation, for the reason `put_document_vectors` gives: the
    // removal bumps the generation when it removed anything, and the snapshot
    // left behind is not trusted past that.
    let removed = state.engine.delete_vectors_of_a_client(&meta, &shadow, &doc_id)?;
    Ok(Json(json!({ "deleted": removed })))
}

/// Explain an unsearchable collection in terms of what to do about it.
///
/// The remedy differs by provider, and saying which one applies is most of the
/// value: with `byo` nothing will ever populate the collection unless the
/// client does it, whereas with a server-side provider the worker simply has
/// not caught up — or cannot reach its provider.
fn empty_collection_message(db: &str, coll: &str, config: &VectorConfig) -> String {
    if config.provider.embeds_server_side() {
        format!(
            "collection {coll:?} has embeddings configured but none stored yet. The embedding \
             worker fills these in behind writes, so retry shortly; if it stays empty, check \
             the server log for embedding provider errors."
        )
    } else {
        format!(
            "collection {coll:?} uses client-supplied vectors and none have been stored, so \
             search cannot match anything. PUT them to \
             /v1/db/{db}/coll/{coll}/docs/<id>/vectors."
        )
    }
}

/// Authorize a write against the source collection and resolve it.
fn authorize_write(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
) -> Result<kimmy_storage::CollectionMeta, ApiError> {
    crate::exec::authorize(state, auth, Action::Write, db, coll)
}

// ---------------------------------------------------------------------------
// Search
// ---------------------------------------------------------------------------

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct SearchRequest {
    /// Query text. Embedded server-side, so it needs an embedding provider.
    #[serde(deserialize_with = "crate::json::non_null_field")]
    pub query: Option<String>,
    /// A pre-computed query vector. Required when the provider is `byo`.
    #[serde(deserialize_with = "crate::json::non_null_field")]
    pub vector: Option<Vec<f32>>,
    /// Restrict results to documents matching this filter.
    #[serde(deserialize_with = "crate::json::non_null_field")]
    pub filter: Option<Value>,
    #[serde(deserialize_with = "crate::json::non_null_field")]
    pub k: Option<usize>,
    /// Chunks per document allowed into the results.
    #[serde(deserialize_with = "crate::json::non_null_field")]
    pub per_document: Option<usize>,
    /// How much each half of `hybrid_search` counts in fusion (ADR-094).
    /// Ignored by `vector_search`, which has one half.
    #[serde(deserialize_with = "crate::json::non_null_field")]
    pub weights: Option<FusionWeights>,
    /// Distinct query terms a chunk must share with the query to count as
    /// lexical evidence in `hybrid_search` (ADR-094). Ignored by
    /// `vector_search`.
    #[serde(deserialize_with = "crate::json::non_null_field")]
    pub min_overlap: Option<usize>,
}

/// Default weight of the dense (vector) rank in hybrid search fusion (ADR-289).
///
/// Exported so REST (`FusionWeights::default`), MCP (`FusionWeightsArgs`), and
/// OpenAPI tests share one source of truth.
pub const DEFAULT_DENSE_WEIGHT: f64 = 0.85;

/// Default weight of the lexical (BM25) rank in hybrid search fusion (ADR-289).
///
/// Exported so REST (`FusionWeights::default`), MCP (`FusionWeightsArgs`), and
/// OpenAPI tests share one source of truth.
pub const DEFAULT_LEXICAL_WEIGHT: f64 = 0.15;

/// The authority each half of a hybrid search carries in fusion.
///
/// Applied as `dense / (60 + rank_dense) + lexical / (60 + rank_lexical)`.
/// Only the ratio matters to the resulting order. Defaults are
/// [`DEFAULT_DENSE_WEIGHT`] and [`DEFAULT_LEXICAL_WEIGHT`].
#[derive(Deserialize, Clone, Copy, Debug, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct FusionWeights {
    pub dense: f64,
    pub lexical: f64,
}

impl Default for FusionWeights {
    fn default() -> Self {
        Self { dense: DEFAULT_DENSE_WEIGHT, lexical: DEFAULT_LEXICAL_WEIGHT }
    }
}

/// Read the fusion controls off a request and refuse the ones that cannot
/// mean anything.
///
/// A negative weight would *subtract* a half's evidence, both weights at zero
/// leaves nothing to rank by, and a `min_overlap` of zero would admit chunks
/// that share no term with the query as lexical evidence. None of these is a
/// setting anyone wants; each is a mistake worth naming.
fn fusion_controls(body: &SearchRequest) -> Result<(FusionWeights, usize), ApiError> {
    let weights = body.weights.unwrap_or_default();
    for (name, weight) in [("dense", weights.dense), ("lexical", weights.lexical)] {
        if !weight.is_finite() || weight < 0.0 {
            return Err(ApiError::bad_request(format!(
                "weights.{name} must be a finite number of at least 0, got {weight}"
            )));
        }
    }
    if weights.dense == 0.0 && weights.lexical == 0.0 {
        return Err(ApiError::bad_request(
            "weights.dense and weights.lexical cannot both be 0; that leaves nothing to rank by",
        ));
    }
    let min_overlap = body.min_overlap.unwrap_or(1);
    if min_overlap == 0 {
        return Err(ApiError::bad_request(
            "min_overlap must be at least 1: a chunk sharing no term with the query is not \
             lexical evidence",
        ));
    }
    Ok((weights, min_overlap))
}

/// Hits a search returns when the request names no `k`.
///
/// Public because `docs/openapi.yaml` and `docs/vectors.md` state it and the
/// tests hold them to it.
pub const DEFAULT_K: usize = 10;
/// The most hits a search returns. A `k` above it is clamped rather than
/// refused, and so is a `k` of `0` (to `1`): a search has no "window of
/// nothing" the way `find`'s `limit: 0` does. Public for the same reason as
/// [`DEFAULT_K`].
pub const MAX_K: usize = 1_000;

/// The largest admitted set for which a filtered search reads the admitted
/// documents' chunks by key rather than searching everything and discarding.
///
/// The keyed join costs the size of the set and is exact; the discarding join
/// costs the size of the collection and, on the graph, is approximate twice
/// over — widened eightfold for a filter and still short of `k` when the set
/// is small. So the keyed join wins whenever the set is small, and the
/// discarding join when the set is most of the collection, because then the
/// graph's candidates are mostly admitted anyway. A count rather than a
/// fraction, because the keyed join's cost does not depend on the collection
/// — a thousand documents' chunks read by key is the same work over a
/// million documents as over two thousand — and because a fraction would need
/// the collection's size, which is a scan to learn. A thousand is past the
/// widest window a request can ask for (`MAX_K`, and hybrid's halves at
/// `4k`), so an admitted set at or under it is at most a few reads per hit
/// returned. ADR-102.
const SELECTIVE_JOIN_MAX: usize = 1_000;

/// How many admitted ids a filtered search holds before the pool is asked for them: the
/// first 10,000 are not charged (about a megabyte), so the commonest filtered search, a
/// selective one, never touches the pool.
const FREE_IDS: usize = 10_000;

/// How a filtered search words a refusal for the admitted set it holds: what makes it smaller
/// is the filter. (The ids are not paged and cannot be: the join needs the filter's whole
/// answer, and one that dropped some would answer short without saying so.)
const VECTOR_FILTER: kimmy_query::budget::Wording = kimmy_query::budget::Wording {
    holder: "one filtered vector search",
    over_limit: "narrow the filter so that it admits fewer documents, or raise \
                 aggregate.memory_limit_bytes",
    pool_busy: "narrow the filter so that it admits fewer documents",
};

pub async fn vector_search(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
    JsonBody(body): JsonBody<SearchRequest>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(run_vector_search(&state, &auth, &db, &coll, &body).await?))
}

/// Vector search, independent of the wire format that asked for it.
///
/// Shared with the MCP `vector_search` tool so the two cannot diverge — in
/// particular on the `Search`-then-`Read` authorization pair that filtering
/// requires.
pub async fn run_vector_search(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    body: &SearchRequest,
) -> Result<Value, ApiError> {
    let (_, hits) = search_hits(state, auth, db, coll, body, None).await?;
    Ok(render(&hits))
}

/// The request-to-hits step of a vector search: authorize, resolve the query
/// vector, apply the filter, rank, and keep the hits whose document is still
/// there. Shared by the endpoint, the MCP tool and the `$vectorSearch`
/// aggregation stage (ADR-216), so the three cannot diverge on authorization,
/// provider checks or messages.
async fn search_hits(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    body: &SearchRequest,
    budget: Option<&kimmy_query::budget::BufferBudget>,
) -> Result<(kimmy_storage::CollectionMeta, Vec<Hit>), ApiError> {
    let (source, shadow, config, options) = prepare(state, auth, db, coll, body)?;
    let query = resolve_query_vector(state, &config, body).await?;
    let allowed = allowed_ids(state, auth, db, coll, body.filter.as_ref(), budget)?;

    let (hits, liveness_checked) =
        knn_live(state, &source, &shadow, &config, &query, &options, allowed.as_ref()).await?;
    let hits = only_live_checked(state, &source, &shadow, hits, liveness_checked)?;
    Ok((source, hits))
}

/// The documents a `$vectorSearch` stage feeds into the rest of a pipeline
/// (ADR-216): each hit's source document with `_score` and `_chunk` added, in
/// rank order. `k` bounds how many enter, and each is charged to the request's memory as it is
/// read; the charge is given back with the documents, which the first stage charges as its input.
pub(crate) async fn stage_documents(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    spec: &kimmy_query::aggregate::VectorSearch,
    limits: &kimmy_query::aggregate::Limits,
) -> Result<Vec<bson::Document>, ApiError> {
    let body = SearchRequest {
        query: spec.query.clone(),
        vector: spec.vector.clone(),
        filter: spec
            .filter
            .as_ref()
            .map(|f| crate::json::bson_to_json(&bson::Bson::Document(f.clone()))),
        k: spec.k,
        per_document: spec.per_document,
        ..Default::default()
    };
    let (source, hits) = search_hits(state, auth, db, coll, &body, Some(&limits.buffer)).await?;
    kimmy_query::aggregate::check_limit("$vectorSearch", hits.len(), limits)?;
    let mut held = limits.buffer.lease("the source read");
    let mut docs = Vec::with_capacity(hits.len());
    for hit in hits {
        // A document deleted since `only_live` looked is dropped, as there.
        let Some(mut doc) = state.engine.get(&source, &hit.id)? else { continue };
        doc.insert("_score", f64::from(hit.score));
        doc.insert("_chunk", i64::from(hit.chunk));
        held.charge_doc(&doc)?;
        docs.push(doc);
    }
    Ok(docs)
}

/// k-NN by whichever path the index cache selects, joined with the filter's
/// admitted set in whichever direction its size warrants.
///
/// The paths return the same shape and score the same way — the exact scan
/// and the keyed join are exhaustive, the graph walk is approximate — so
/// callers do not branch.
async fn knn(
    state: &SharedState,
    shadow: &kimmy_storage::CollectionMeta,
    config: &VectorConfig,
    query: &[f32],
    options: &SearchOptions,
    allowed: Option<&Allowed>,
) -> Result<Vec<Hit>, ApiError> {
    let (hits, _) = knn_joined_live(
        state,
        None,
        shadow,
        config,
        query,
        options,
        allowed.map(|a| (a, a.join())),
    )
    .await?;
    Ok(hits)
}

/// [`knn`], folding source-document liveness checks into the hydration read
/// transaction on the fresh HNSW and warm packed-vector paths.
async fn knn_live(
    state: &SharedState,
    source: &kimmy_storage::CollectionMeta,
    shadow: &kimmy_storage::CollectionMeta,
    config: &VectorConfig,
    query: &[f32],
    options: &SearchOptions,
    allowed: Option<&Allowed>,
) -> Result<(Vec<Hit>, bool), ApiError> {
    knn_joined_live(
        state,
        Some(source),
        shadow,
        config,
        query,
        options,
        allowed.map(|a| (a, a.join())),
    )
    .await
}

/// [`knn`] with the join direction chosen by the caller, so a test can run
/// both over one fixture and hold them to the same answer.
#[cfg_attr(not(test), allow(dead_code))]
async fn knn_joined(
    state: &SharedState,
    shadow: &kimmy_storage::CollectionMeta,
    config: &VectorConfig,
    query: &[f32],
    options: &SearchOptions,
    allowed: Option<(&Allowed, Join)>,
) -> Result<Vec<Hit>, ApiError> {
    let (hits, _) = knn_joined_live(state, None, shadow, config, query, options, allowed).await?;
    Ok(hits)
}

async fn knn_joined_live(
    state: &SharedState,
    live_source: Option<&kimmy_storage::CollectionMeta>,
    shadow: &kimmy_storage::CollectionMeta,
    config: &VectorConfig,
    query: &[f32],
    options: &SearchOptions,
    allowed: Option<(&Allowed, Join)>,
) -> Result<(Vec<Hit>, bool), ApiError> {
    // The keyed join a filtered graph search can give way to costs its
    // admitted set, whatever the set's size, so it reads the request's
    // deadline itself (ADR-241): the timeout cannot end a thread that does
    // not yield.
    let deadline = crate::limits::request_time_left().map(|left| std::time::Instant::now() + left);
    if let Some((allowed, Join::Keyed)) = allowed {
        let hits = search::vector_search_among_until(
            &state.engine,
            shadow,
            query,
            options,
            &allowed.ids,
            deadline,
        )
        .map_err(vector_error)?;
        return Ok((hits, false));
    }
    let set = allowed.map(|(a, _)| &a.set);
    let (access, known_gen) =
        state.vectors.access_with_generation(&state.engine, shadow, config.metric, config.dim);
    match access {
        Access::Approximate(index) => kimmy_storage::blocking(|| {
            index.search_live_until(
                &state.engine,
                shadow,
                query,
                options,
                set,
                deadline,
                live_source,
                known_gen,
            )
        }),
        // Every stored vector scored: a walk, off the async worker (ADR-199).
        // Uses the generation-pinned PackedVectors cache when warm (ADR-294).
        // The walk's rows tick the request's deadline (ADR-266), which this scope sets.
        Access::Exact => kimmy_storage::blocking(|| {
            let _work = crate::limits::work_scope(state);
            state.vectors.exact_search_live_until(
                &state.engine,
                shadow,
                query,
                options,
                set,
                deadline,
                live_source,
                known_gen,
            )
        }),
        // No graph yet, and one is being built (ADR-245): every stored vector
        // scored, as above, but in a turn of the collection's few at once,
        // awaited, and under the request's deadline.
        Access::Building => {
            state
                .vectors
                .scan_while_building_live(
                    &state.engine,
                    shadow,
                    query,
                    options,
                    set,
                    deadline,
                    live_source,
                    known_gen,
                )
                .await
        }
    }
    .map_err(vector_error)
}

pub async fn hybrid_search(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
    JsonBody(body): JsonBody<SearchRequest>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(run_hybrid_search(&state, &auth, &db, &coll, &body).await?))
}

/// Hybrid search, independent of the wire format that asked for it.
pub async fn run_hybrid_search(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    body: &SearchRequest,
) -> Result<Value, ApiError> {
    let (source, shadow, config, options) = prepare(state, auth, db, coll, body)?;

    // Hybrid needs the *text* for the lexical half; a bare vector cannot
    // produce one, so the ambiguity is refused rather than silently degrading
    // to plain vector search.
    let Some(text) = body.query.clone() else {
        return Err(ApiError::bad_request(
            "hybrid_search needs `query` text for its keyword half; use vector_search \
             to search by a pre-computed vector alone",
        ));
    };

    let (weights, min_overlap) = fusion_controls(body)?;

    let query = resolve_query_vector(state, &config, body).await?;
    let allowed = allowed_ids(state, auth, db, coll, body.filter.as_ref(), None)?;

    // Each half is retrieved wider than k, so fusion has enough to work with:
    // a document ranked modestly by both should be able to beat one ranked
    // first by only one.
    let wide = SearchOptions { k: (options.k * 4).min(MAX_K), ..options.clone() };
    let dense = knn(state, &shadow, &config, &query, &wide, allowed.as_ref()).await?;
    // The overlap gate applies to the lexical half only. A document it drops
    // here is still in `dense` if the dense half ranked it, and keeps that
    // contribution: the gate removes lexical evidence, not documents.
    // The filter restricts this half as it does the dense one.
    // Every stored chunk's text tokenized: a walk, off the async worker
    // (ADR-199).
    let set = allowed.as_ref().map(|a| &a.set);
    // The rows of the walk tick the request's deadline (ADR-266), which this scope sets.
    let lexical = kimmy_storage::blocking(|| {
        let _work = crate::limits::work_scope(state);
        search::keyword_search(&state.engine, &shadow, &text, &wide, min_overlap, set)
    })
    .map_err(vector_error)?;

    let fused = search::weighted_reciprocal_rank_fusion(
        &[(dense.as_slice(), weights.dense as f32), (lexical.as_slice(), weights.lexical as f32)],
        options.k,
    );
    Ok(render(&only_live(state, &source, &shadow, fused)?))
}

/// Shared setup: authorize, resolve the shadow collection, read the options.
fn prepare(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    body: &SearchRequest,
) -> Result<
    (kimmy_storage::CollectionMeta, kimmy_storage::CollectionMeta, VectorConfig, SearchOptions),
    ApiError,
> {
    // `search` is its own action; it is implied by `read` but can be granted
    // alone. See docs/security.md.
    auth.require(Action::Search, db, Some(coll))?;

    let meta = crate::exec::collection(state, db, coll)?;
    let Some(config) = meta.vector.clone() else {
        return Err(ApiError::bad_request(format!(
            "collection {coll:?} has no vector configuration; POST to \
             /v1/db/{db}/coll/{coll}/vector to enable embedding"
        )));
    };
    let (shadow, live_count) = state
        .engine
        .vector_shadow_and_live_count(db, coll)?
        .ok_or_else(|| ApiError::not_found("vector collection is missing"))?;

    // A collection with no vectors at all can only ever return an empty result,
    // and an empty result is indistinguishable from "nothing matched". That is
    // the difference between a caller refining its query forever and a caller
    // learning that ingestion never happened — which is the whole failure mode
    // of `byo` being the default provider.
    // One live vector is enough to know ingestion happened. Read in O(1) from
    // `LIVE_COUNTS` (ADR-174) in the same read transaction as the shadow lookup.
    if live_count == 0 {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::NoVectors,
            empty_collection_message(db, coll, &config),
        ));
    }

    let options = SearchOptions {
        k: body.k.unwrap_or(DEFAULT_K).clamp(1, MAX_K),
        metric: config.metric,
        per_document: body.per_document.unwrap_or(1).max(1),
    };
    Ok((meta, shadow, config, options))
}

/// Keep only the hits whose source document still exists.
///
/// The shadow collection is maintained *after* the write that changes it: a
/// delete commits, and the embedding worker removes the chunks when it reaches
/// that entry in the stream. Between the two, the chunks are still there to be
/// scored — and ADR-022's promise that "a deleted document cannot surface" was
/// only ever kept for a missing chunk record, not a missing document. The
/// search paths score from the shadow alone, so the check belongs here, once,
/// on whatever they ranked: one point read per hit, after ranking, against the
/// collection the caller actually asked about.
///
/// While `shadow`'s row says it still owes a walk over what its vectors were made
/// from, a hit made from what that walk will remove is dropped here too
/// ([`made_from_what_a_walk_will_remove`], ADR-231). **The row is the one read
/// before anything was ranked**, after the collection's: it carries the mark, or
/// the walk had ended and everything ranked was read later still.
///
/// A hit lost here is not replaced, so a result can be shorter than `k` by the
/// number of deletions the worker has not caught up with. That is the honest
/// answer; padding it would mean ranking again.
fn only_live(
    state: &SharedState,
    source: &kimmy_storage::CollectionMeta,
    shadow: &kimmy_storage::CollectionMeta,
    hits: Vec<Hit>,
) -> Result<Vec<Hit>, ApiError> {
    only_live_checked(state, source, shadow, hits, false)
}

fn only_live_checked(
    state: &SharedState,
    source: &kimmy_storage::CollectionMeta,
    shadow: &kimmy_storage::CollectionMeta,
    hits: Vec<Hit>,
    liveness_checked: bool,
) -> Result<Vec<Hit>, ApiError> {
    let surviving: Vec<Hit> = hits
        .into_iter()
        .filter(|hit| !made_from_what_a_walk_will_remove(shadow, hit.source_oldest))
        .collect();
    if surviving.is_empty() || liveness_checked {
        return Ok(surviving);
    }
    let ids: Vec<&DocId> = surviving.iter().map(|hit| &hit.id).collect();
    let live_flags = state.engine.are_documents_live(source, &ids)?;
    Ok(surviving
        .into_iter()
        .zip(live_flags)
        .filter_map(|(hit, is_live)| is_live.then_some(hit))
        .collect())
}

/// Whether a chunk of `shadow` made from cells as old as `oldest` is one the walk the shadow's row says it owes
/// will remove: the walk's own test with the walk's own stamp. No mark, or no cell counted, is never such a one.
///
/// **It is asked of the record whose text is served,** never of the record read again: the walk removes a chunk and
/// the worker stores another under its key, which would pass for the text already in hand.
fn made_from_what_a_walk_will_remove(
    shadow: &kimmy_storage::CollectionMeta,
    oldest: Option<kimmy_core::Hlc>,
) -> bool {
    shadow.source_walk_owed.is_some_and(|walk| oldest.is_some_and(|oldest| oldest <= walk.hlc))
}

/// Turn the request into a query vector.
async fn resolve_query_vector<'a>(
    state: &SharedState,
    config: &VectorConfig,
    body: &'a SearchRequest,
) -> Result<Cow<'a, [f32]>, ApiError> {
    if let Some(vector) = &body.vector {
        // A wrong width would score against nothing and return an empty result
        // that looks like "no matches" rather than "wrong input".
        if vector.len() != config.dim {
            return Err(ApiError::bad_request(format!(
                "query vector has {} dimensions, but this collection stores {}",
                vector.len(),
                config.dim
            )));
        }
        if !kimmy_vector::search::searchable(vector) {
            return Err(ApiError::bad_request(
                "query vector is too large to score: its squared length is not a finite 32-bit \
                 float",
            ));
        }
        return Ok(Cow::Borrowed(vector.as_slice()));
    }

    let Some(text) = &body.query else {
        return Err(ApiError::bad_request("provide either `query` text or a `vector`"));
    };
    Ok(Cow::Owned(embed_query_text(state, config, text).await?))
}

/// Look up a collection's vector shadow metadata (`{coll}.__vectors`) in flushed state, for whoever reads the log
/// under it (ADR-303).
pub(crate) fn shadow_to_follow(
    state: &SharedState,
    db: &str,
    coll: &str,
) -> Result<Option<kimmy_storage::CollectionMeta>, ApiError> {
    Ok(state.engine.flushed_vector_collection(db, coll)?)
}

/// Embed query text once against `config`'s server-side provider, applying `query_prefix` and
/// enforcing provider policy and vector searchability. Shared by vector search and semantic
/// subscriptions.
pub(crate) async fn embed_query_text(
    state: &SharedState,
    config: &VectorConfig,
    text: &str,
) -> Result<Vec<f32>, ApiError> {
    if !config.provider.embeds_server_side() {
        return Err(ApiError::bad_request(
            "this collection uses client-supplied vectors, so the server cannot embed \
             query text; send a `vector` instead",
        ));
    }

    // Under this node's policy, as the worker builds it: the configuration
    // may have arrived by replication and never passed this node's API.
    let provider = kimmy_vector::build(&config.provider, config.dim, &state.providers)
        .map_err(vector_error)?;
    // The query prefix is applied here and nowhere else: a caller-supplied
    // vector was embedded by the caller, prefix and all, or not at all.
    let text = match &config.query_prefix {
        Some(prefix) => format!("{prefix}{text}"),
        None => text.to_string(),
    };
    let mut vectors = provider.embed(std::slice::from_ref(&text)).await.map_err(vector_error)?;
    let vector = vectors.pop().ok_or_else(|| {
        // The upstream's fault like every other `provider_error` — a
        // well-formed answer with the vector missing from it — so it takes
        // that code's level unchanged, and no override belongs here.
        ApiError::new(
            StatusCode::BAD_GATEWAY,
            ErrorCode::ProviderError,
            "the embedding provider returned no vector for the query",
        )
    })?;
    // The same upstream fault: a vector no distance can be computed against.
    if !kimmy_vector::search::searchable(&vector) {
        return Err(ApiError::new(
            StatusCode::BAD_GATEWAY,
            ErrorCode::ProviderError,
            "the embedding provider returned a query vector with no finite squared length",
        ));
    }
    Ok(vector)
}

/// The documents a `filter` admitted, in the two shapes the join needs.
struct Allowed {
    /// Every admitted id, in `_id` order, for the join that reads their chunks by key: kept
    /// only while there are no more than [`SELECTIVE_JOIN_MAX`], since that join is the only
    /// reader and is not chosen for a larger set. Empty beyond that.
    ids: Vec<DocId>,
    /// The same ids as a set, for the join that searches everything and
    /// discards: compared with the document a chunk's record names, as a
    /// `DocId` (ADR-239). Its rendering made every binary `_id` of one length
    /// one document, and a String `"7"` the Int64 `7`.
    set: HashSet<DocId>,
    /// How many documents the filter admitted: what the join is chosen by.
    admitted: usize,
    /// How the filter was answered — which access path, how much it examined
    /// — so a test can hold the planner to having run.
    stats: QueryStats,
    /// What the set is charged on the node's pool, given back when the search is done with
    /// it. None while the set is within [`FREE_IDS`].
    _charged: Option<kimmy_query::budget::Lease>,
}

/// The direction a filtered search joins the admitted set with the chunks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Join {
    /// Read the admitted documents' chunks by key and score exactly those.
    Keyed,
    /// Search as if unfiltered and discard hits outside the set.
    Discard,
}

impl Allowed {
    /// Which way round to join, by the size of the set alone.
    fn join(&self) -> Join {
        join_for(self.admitted)
    }
}

/// The join direction for a set of `admitted` documents. See
/// [`SELECTIVE_JOIN_MAX`].
fn join_for(admitted: usize) -> Join {
    if admitted <= SELECTIVE_JOIN_MAX { Join::Keyed } else { Join::Discard }
}

/// Run the filter, if any, and collect the ids it matched. `budget` is the account of the
/// request the search is a stage of (a `$vectorSearch` in an aggregation), if there is one;
/// otherwise the search has a budget of its own on the node's pool.
///
/// This is what lets vector search compose with the ordinary query language.
fn allowed_ids(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    filter: Option<&Value>,
    budget: Option<&kimmy_query::budget::BufferBudget>,
) -> Result<Option<Allowed>, ApiError> {
    let Some(filter) = filter else {
        return Ok(None);
    };
    // Reading the source documents is a read, distinct from searching.
    auth.require(Action::Read, db, Some(coll))?;

    let parsed = kimmy_query::filter::parse(&json_to_document(filter)?)?;
    let source = crate::exec::collection(state, db, coll)?;
    // Under `blocking`: the walks of the read are, but an `_id` lookup is read inline, and the
    // lease of the admitted set waits for a full pool (see `filter_ids`), which must not hold
    // an async worker for the whole of a request's deadline.
    Ok(Some(kimmy_storage::blocking(|| filter_ids(state, &source, &parsed, budget))?))
}

/// The ids a filter matches, through the executor's planner-backed read.
///
/// `visit_matching_until` is the path `find` takes: the primary key when the filter pins
/// `_id`, a secondary index when one applies, a collection scan otherwise — every candidate
/// rechecked against the full filter, whichever it was. So an index on the filtered field
/// serves a search exactly as it serves a `find`, and `explain` on a `find` with the same
/// filter says what the search will get.
///
/// The filter is read once, in the order the access path finds cheapest, with a visitor that
/// keeps only the id: the order of the ids is not observable (the join ranks by score, then
/// key, whatever order it is offered them in), so an inexact index range is not put in `_id`
/// order, which would hold its keys and read it again for each page, and no page of documents
/// is held. What is kept is the admitted set, and that is charged to the node's pool: the
/// first [`FREE_IDS`] ids are not, the one past them makes the lease for all of them, and a
/// full pool is waited for, as a read's is, since no writer is held.
fn filter_ids(
    state: &SharedState,
    source: &kimmy_storage::CollectionMeta,
    filter: &kimmy_query::filter::Filter,
    budget: Option<&kimmy_query::budget::BufferBudget>,
) -> Result<Allowed, ApiError> {
    let mut ids = Vec::new();
    let mut set = HashSet::new();
    let mut lease: Option<kimmy_query::budget::Lease> = None;
    // What the ids held so far are estimated at, charged when the lease is made.
    let mut held = 0usize;
    let stats = crate::exec::visit_matching_until(
        state,
        source,
        filter,
        crate::exec::Order::Any,
        None,
        |_, doc| {
            // The stamp is the executor's to hand back; admission turns on the
            // filter alone, so it is dropped here.
            let Some(raw) = doc.get(kimmy_storage::ID_FIELD) else {
                return Ok(true);
            };
            let id = DocId::try_from_bson(raw)?;
            let bytes = kimmy_query::budget::held_doc_id(&id);
            // Beyond the keyed join's reach the ids are not kept in order, or at all: the
            // discarding join asks the set.
            let kept = (set.len() < SELECTIVE_JOIN_MAX).then(|| id.clone());
            if !set.insert(id) {
                return Ok(true);
            }
            match kept {
                Some(id) => ids.push(id),
                None if set.len() == SELECTIVE_JOIN_MAX + 1 => ids = Vec::new(),
                None => {}
            }
            held = held.saturating_add(bytes);
            match lease.as_mut() {
                Some(lease) => lease.charge(bytes)?,
                None if set.len() > FREE_IDS => {
                    let account =
                        budget.cloned().unwrap_or_else(|| state.aggregate_memory().budget());
                    let mut made =
                        account.lease_worded("the documents the filter admits", VECTOR_FILTER);
                    made.charge(held)?;
                    lease = Some(made);
                }
                None => {}
            }
            Ok(true)
        },
    )?;
    let admitted = set.len();
    if admitted <= SELECTIVE_JOIN_MAX {
        // `_id` order, as the pages gave it: what a test reads, and a reproducible join.
        let mut keyed = ids
            .into_iter()
            .map(|id| Ok((kimmy_core::keyenc::encode(&id.to_bson())?, id)))
            .collect::<Result<Vec<_>, kimmy_core::Error>>()?;
        keyed.sort_by(|a, b| a.0.cmp(&b.0));
        ids = keyed.into_iter().map(|(_, id)| id).collect();
    }
    Ok(Allowed { ids, set, admitted, stats, _charged: lease })
}

/// Drop a collection's cached graph.
///
/// Best-effort: if the shadow collection cannot be resolved there is nothing
/// cached under it to forget, so a lookup failure is not worth failing the
/// request that triggered it.
fn invalidate_index(state: &SharedState, db: &str, coll: &str) {
    if let Ok(Some(shadow)) = state.engine.vector_collection(db, coll) {
        state.vectors.invalidate(shadow.id);
    }
}

fn render(hits: &[Hit]) -> Value {
    json!({
        "count": hits.len(),
        "matches": hits.iter().map(|h| json!({
            "_id": crate::json::bson_to_json(&h.id.to_bson()),
            "score": h.score,
            "chunk": h.chunk,
            "text": h.text,
        })).collect::<Vec<_>>(),
    })
}

/// Map a vector-pipeline failure onto a status.
///
/// A provider failure is the *upstream's* fault, not the caller's, so it is a
/// 502 rather than a 500 or a 400.
fn vector_error(e: kimmy_vector::VectorError) -> ApiError {
    use kimmy_vector::VectorError as V;
    match e {
        V::NoProvider | V::DimensionMismatch { .. } => ApiError::bad_request(e.to_string()),
        // The one place a `not_implemented` is the operator's, so the one
        // place that overrides the code's level (ADR-136). `not_implemented`
        // defaults to `INFO` for its commoner source — a caller asking for a
        // reserved capability, which no operator can grant — but a node that
        // cannot build local embeddings the rest of the cluster is configured
        // to use is a cluster built inconsistently: some member accepted this
        // vector configuration, and this one was compiled or provisioned
        // without what it needs to honour it. Every search of that collection
        // that lands here fails, and it is invisible behind a load balancer
        // because the other members answer. That should page, so it is raised
        // to `ERROR` here rather than the code being lowered around it.
        V::LocalUnavailable | V::ModelUnavailable { .. } => {
            ApiError::new(StatusCode::NOT_IMPLEMENTED, ErrorCode::NotImplemented, e.to_string())
                .at_level(LogLevel::Error)
        }
        // A stored configuration this node's policy refuses, or a profile it
        // does not define, is the deployment's to fix, not the caller's: the
        // configuration passed some member's API, and this member's policy or
        // profiles differ from that one's.
        V::MissingApiKey { .. } | V::PolicyRefused(_) | V::UnknownProfile { .. } => ApiError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            ErrorCode::Misconfigured,
            e.to_string(),
        ),
        // The node's own lookups were busy: not the provider's failure, and
        // not a `502`.
        V::ResolverBusy { .. } => ApiError::resolver_busy(e.to_string()),
        V::Transport { .. } | V::ProviderRejected { .. } | V::MalformedResponse { .. } => {
            ApiError::new(StatusCode::BAD_GATEWAY, ErrorCode::ProviderError, e.to_string())
        }
        V::Storage(inner) => inner.into(),
        V::Core(inner) => inner.into(),
        // Unreachable from a request path: the cache discards a bad snapshot
        // and rebuilds rather than letting the error escape. Mapped anyway,
        // because a match that must be total should not guess.
        V::Snapshot(_) => {
            ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, ErrorCode::Snapshot, e.to_string())
        }
        // The background worker's own errors; no request hits them. Mapped
        // anyway, as the match must be total.
        V::StoredPositionUnusable { .. } | V::StreamEnded { .. } => {
            ApiError::internal(e.to_string())
        }
        // The answer a request that ran out of time gets: the search saw the
        // deadline pass itself, where the timeout layer would have.
        V::DeadlineExceeded => ApiError::timeout(
            crate::limits::request_timeout().unwrap_or(crate::limits::DEFAULT_REQUEST_TIMEOUT),
        ),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use kimmy_core::{ChunkConfig, Metric, ProviderConfig, VectorRecord, similarity};

    use super::*;

    /// A search that saw the request's deadline pass answers as a request
    /// that ran out of time does: `503`, `timeout`.
    #[test]
    fn a_search_past_its_deadline_answers_as_a_timeout() {
        let e = vector_error(kimmy_vector::VectorError::DeadlineExceeded);
        let timeout = ApiError::timeout(crate::limits::DEFAULT_REQUEST_TIMEOUT);
        assert_eq!(e.status, timeout.status);
        assert_eq!(e.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(e.code, timeout.code);
    }

    /// An embedding endpoint on loopback, in the custom dialect, answering
    /// every request with `answer`.
    async fn embedding_stub(answer: serde_json::Value) -> String {
        let app = axum::Router::new().route(
            "/embed",
            axum::routing::post(move || {
                let answer = answer.clone();
                async move { axum::Json(answer) }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}/embed")
    }

    /// **A provider's query vector too large to square, or missing from its
    /// answer, is the provider's fault: `502` `provider_error`** (ADR-241).
    /// The missing one is refused by the provider's own count of what it
    /// returned, before the query sees it.
    #[tokio::test]
    async fn a_provider_query_vector_too_large_to_score_or_missing_answers_502() {
        let policy = kimmy_vector::ProviderPolicy::new(
            kimmy_vector::policy::default_allowed_key_env(),
            vec!["127.0.0.1".into()],
            false,
            Default::default(),
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let state = live_state_with(&dir, policy);
        let body = SearchRequest { query: Some("hello".into()), ..Default::default() };
        for (answer, says) in [
            (serde_json::json!({ "embeddings": [[3e38, 0.0]] }), "no finite squared length"),
            (serde_json::json!({ "embeddings": [] }), "expected 1 vectors, got 0"),
        ] {
            let mut c = config();
            c.provider = ProviderConfig::CustomHttp {
                endpoint: embedding_stub(answer).await,
                api_key_env: None,
            };
            let err = resolve_query_vector(&state, &c, &body).await.unwrap_err();
            assert_eq!(err.status, StatusCode::BAD_GATEWAY, "{}", err.message);
            assert_eq!(err.code, ErrorCode::ProviderError, "{}", err.message);
            assert!(err.message.contains(says), "{says}: {}", err.message);
        }
        let mut c = config();
        c.provider = ProviderConfig::CustomHttp {
            endpoint: embedding_stub(serde_json::json!({ "embeddings": [[0.6, 0.8]] })).await,
            api_key_env: None,
        };
        assert_eq!(resolve_query_vector(&state, &c, &body).await.unwrap(), vec![0.6, 0.8]);
    }

    /// A graph search is held to the request's deadline (ADR-241). The graph
    /// is built over 300 documents, and the filter admits only the 100
    /// written after it, which no walk can find: the search gives way to the
    /// keyed join, which, run as a request whose deadline has passed, answers
    /// `503` `timeout` naming the configured timeout, and with the deadline a
    /// minute off answers exactly.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_graph_search_past_the_request_deadline_answers_503_timeout() {
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        let (source, shadow) = fixture(&state, 300);
        let config = config();
        let query = [1.0f32, 0.0];
        let options = SearchOptions { k: 10, metric: config.metric, per_document: 1 };
        // The first search is answered by a scan and queues the graph's build
        // (ADR-245), which is let finish.
        let built = knn_joined(&state, &shadow, &config, &query, &options, None).await.unwrap();
        assert_eq!(built.len(), 10);
        state.vectors.settle();
        assert_eq!(state.vectors.len(), 1, "the premise: a graph over the first 300");
        for i in 300..400i64 {
            state
                .engine
                .insert(&source, bson::doc! { "_id": i, "tag": i % 3, "text": format!("d{i}") })
                .unwrap();
            let record = VectorRecord {
                source: DocId::Int64(i),
                chunk: 0,
                source_hlc: kimmy_core::Hlc::new(1, 0),
                source_node: kimmy_core::NodeId::from_bytes([0; 16]),
                source_epoch: kimmy_core::Epoch::ZERO,
                source_lives: Vec::new(),
                marker: false,
                set: kimmy_core::Hlc::new(1, 0),
                source_oldest: None,
                vector: vec![(i as f32 * 0.37).cos(), (i as f32 * 0.37).sin()],
                text: format!("d{i}c0"),
                config: None,
                text_fp: None,
            };
            state.engine.put_vectors(&shadow, &DocId::Int64(i), &[record]).unwrap();
        }
        let mut allowed =
            filter_ids(&state, &source, &parse(bson::doc! { "tag": 0 }), None).unwrap();
        allowed.ids = (300..400i64).map(DocId::Int64).collect();
        allowed.set = allowed.ids.iter().cloned().collect();
        let exact =
            knn_joined(&state, &shadow, &config, &query, &options, Some((&allowed, Join::Keyed)))
                .await
                .unwrap();
        let ids = |hits: &[Hit]| hits.iter().map(|h| h.id.clone()).collect::<Vec<_>>();

        let timeout = std::time::Duration::from_secs(7);
        let late = crate::limits::as_a_request(std::time::Instant::now(), timeout, async {
            knn_joined(&state, &shadow, &config, &query, &options, Some((&allowed, Join::Discard)))
                .await
        })
        .await
        .expect_err("a graph search past the request's deadline must not answer");
        assert_eq!(late.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(late.code, ErrorCode::Timeout);
        assert!(late.message.contains("within 7 seconds"), "{}", late.message);

        let far = std::time::Instant::now() + std::time::Duration::from_secs(60);
        let inside = crate::limits::as_a_request(far, timeout, async {
            knn_joined(&state, &shadow, &config, &query, &options, Some((&allowed, Join::Discard)))
                .await
        })
        .await
        .unwrap();
        assert_eq!(ids(&inside), ids(&exact));
    }

    fn dot_config() -> VectorConfig {
        VectorConfig { metric: Metric::Dot, ..config() }
    }

    fn passed_deadline() -> (std::time::Instant, std::time::Duration) {
        (std::time::Instant::now(), std::time::Duration::from_secs(7))
    }

    /// The exact scan (a metric with no graph) walks every stored vector and reads the
    /// request's deadline: past it, `503 timeout` (ADR-266, review q8d3, m2); with time left,
    /// the exact answer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_exact_scan_past_the_request_deadline_answers_503_timeout() {
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        let (_, shadow) = fixture_with(&state, 20, dot_config());
        let config = dot_config();
        let query = [1.0f32, 0.0];
        let options = SearchOptions { k: 5, metric: config.metric, per_document: 1 };
        assert!(matches!(
            state.vectors.access(&state.engine, &shadow, config.metric, config.dim),
            Access::Exact
        ));
        let (deadline, timeout) = passed_deadline();
        let late = crate::limits::as_a_request(deadline, timeout, async {
            knn_joined(&state, &shadow, &config, &query, &options, None).await
        })
        .await
        .expect_err("an exact scan past the request's deadline must not answer");
        assert_eq!(late.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(late.code, ErrorCode::Timeout);
        assert!(late.message.contains("within 7 seconds"), "{}", late.message);

        let far = std::time::Instant::now() + std::time::Duration::from_secs(60);
        let hits = crate::limits::as_a_request(far, timeout, async {
            knn_joined(&state, &shadow, &config, &query, &options, None).await
        })
        .await
        .unwrap();
        assert_eq!(hits.len(), 5);
        assert!(!kimmy_core::deadline::Deadline::is_set(), "no deadline outlives the search");
    }

    /// A hybrid search past the request's deadline answers `503 timeout`, and its keyword
    /// half is under the deadline itself: the clock is read for the walk of that half as it is
    /// for the dense half's, which a search of the dense half alone does not account for.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_hybrid_search_past_the_request_deadline_answers_503_timeout_and_its_keyword_walk_reads_it()
     {
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        let (_, shadow) = fixture_with(&state, 40, dot_config());
        let config = dot_config();
        let auth = Auth(kimmy_auth::Principal::superuser("test"));
        let body = SearchRequest {
            query: Some("d1 d2 d3".into()),
            vector: Some(vec![1.0, 0.0]),
            k: Some(3),
            ..Default::default()
        };
        let (deadline, timeout) = passed_deadline();
        let late = crate::limits::as_a_request(deadline, timeout, async {
            run_hybrid_search(&state, &auth, "app", "docs", &body).await
        })
        .await
        .expect_err("a hybrid search past the request's deadline must not answer");
        assert_eq!(late.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(late.code, ErrorCode::Timeout);

        // With time left, the reads of the clock the dense half makes alone, and then the whole
        // search's: the keyword half's walk adds its own.
        let far = std::time::Instant::now() + std::time::Duration::from_secs(3600);
        let query = [1.0f32, 0.0];
        let options = SearchOptions { k: 12, metric: config.metric, per_document: 1 };
        let before = kimmy_core::deadline::clock_reads();
        crate::limits::as_a_request(far, timeout, async {
            knn_joined(&state, &shadow, &config, &query, &options, None).await
        })
        .await
        .unwrap();
        let dense = kimmy_core::deadline::clock_reads() - before;
        let before = kimmy_core::deadline::clock_reads();
        let found = crate::limits::as_a_request(far, timeout, async {
            run_hybrid_search(&state, &auth, "app", "docs", &body).await
        })
        .await
        .unwrap();
        let whole = kimmy_core::deadline::clock_reads() - before;
        assert!(!found["matches"].as_array().unwrap().is_empty(), "{found}");
        assert!(dense >= 1, "the dense half reads the clock");
        assert!(whole > dense, "{whole} reads for the whole search, {dense} for the dense half");
    }

    /// A search run to its end from a synchronous test.
    fn ran<T>(search: impl std::future::Future<Output = T>) -> T {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(search)
    }

    fn live_state(dir: &tempfile::TempDir) -> SharedState {
        live_state_with(dir, kimmy_vector::ProviderPolicy::default())
    }

    fn live_state_with(
        dir: &tempfile::TempDir,
        providers: kimmy_vector::ProviderPolicy,
    ) -> SharedState {
        let engine = std::sync::Arc::new(
            kimmy_storage::Engine::open(&dir.path().join("kimmy.redb")).unwrap(),
        );
        let tokens =
            kimmy_auth::TokenIssuer::new("an-adequately-long-test-secret-of-32", 3600).unwrap();
        crate::state_with_policies(
            engine,
            tokens,
            false,
            crate::RateLimits::disabled(),
            crate::egress::EgressPolicy::public_only(crate::egress::WEBHOOKS),
            providers,
        )
        .unwrap()
    }

    fn openai(endpoint: Option<&str>, api_key_env: &str) -> ProviderConfig {
        ProviderConfig::OpenAi {
            model: "text-embedding-3-small".into(),
            endpoint: endpoint.map(Into::into),
            api_key_env: api_key_env.into(),
            dimensions: None,
        }
    }

    #[tokio::test]
    async fn configure_time_refuses_a_node_secret_and_a_private_endpoint_by_name() {
        // The finding, at the door: a `400` that names the variable or the
        // host and the setting that governs it, so the person who typed the
        // configuration learns why while they are still watching.
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);

        for var in [
            "KIMMY_JWT_SECRET",
            "KIMMY_CLUSTER_SECRET",
            "KIMMY_ROOT_PASSWORD",
            "KIMMY_JWT_PREVIOUS_SECRET",
        ] {
            let err = admit_provider(&state, &openai(Some("https://93.184.216.34"), var))
                .await
                .expect_err(var);
            assert_eq!(err.status, StatusCode::BAD_REQUEST);
            assert!(err.message.contains(var), "{var}: {}", err.message);
            assert!(err.message.contains("api_key_env"), "{}", err.message);
        }

        let err = admit_provider(&state, &openai(None, "SOMEBODY_ELSES_KEY")).await.unwrap_err();
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
        assert!(err.message.contains("SOMEBODY_ELSES_KEY"), "{}", err.message);
        assert!(err.message.contains("vector.provider.allowed_key_env"), "{}", err.message);

        let lan =
            ProviderConfig::Ollama { model: "m".into(), endpoint: "http://10.0.0.5:11434".into() };
        let err = admit_provider(&state, &lan).await.unwrap_err();
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
        assert!(err.message.contains("10.0.0.5"), "{}", err.message);
        assert!(err.message.contains("vector.provider.allowed_hosts"), "{}", err.message);

        // The defaults, and the provider namespace, pass with nothing set.
        admit_provider(&state, &openai(None, "OPENAI_API_KEY")).await.unwrap();
        admit_provider(&state, &openai(Some("https://93.184.216.34"), "KIMMY_PROVIDER_ACME"))
            .await
            .unwrap();
        admit_provider(&state, &ProviderConfig::Byo {}).await.unwrap();
    }

    /// Spawn `n` checks that hold lookups of names that never answer, on the
    /// request path's bound or the node's own.
    fn hold_lookups(
        egress: &crate::egress::EgressPolicy,
        n: usize,
        request: bool,
    ) -> Vec<tokio::task::JoinHandle<Result<(), crate::egress::EgressError>>> {
        (0..n)
            .map(|i| {
                let egress = egress.clone();
                tokio::spawn(async move {
                    let url = format!("http://held{i}.example/");
                    if request {
                        egress.check_for_request(&url).await
                    } else {
                        egress.check_async(&url).await
                    }
                })
            })
            .collect()
    }

    /// The `503 resolver_busy` a request gets when the host it must resolve
    /// was not looked up, with its `Retry-After`.
    fn assert_resolver_busy(err: ApiError) {
        assert_eq!(err.status, StatusCode::SERVICE_UNAVAILABLE, "{}", err.message);
        assert_eq!(err.code, ErrorCode::ResolverBusy, "{}", err.message);
        assert_eq!(err.retry(), crate::error::Retry::Wait);
        assert!(err.message.contains("lookups are already waiting"), "{}", err.message);
        let response = axum::response::IntoResponse::into_response(err);
        assert_eq!(response.headers()["retry-after"], "5");
    }

    /// **Configure time answers `503 resolver_busy` while the request path's
    /// lookups are full.** The endpoint's host was not looked up, which is
    /// this node's state and not the configuration's, so not a `400`.
    #[tokio::test]
    async fn configure_time_answers_resolver_busy_while_the_requests_lookups_are_full() {
        let hung = crate::dispatch::tests::HungLookup::new();
        let policy = kimmy_vector::ProviderPolicy::default().with_egress_lookup(hung.lookup());
        let dir = tempfile::tempdir().unwrap();
        let state = live_state_with(&dir, policy);
        let holders = hold_lookups(
            state.providers.egress(),
            crate::egress::MAX_REQUEST_LOOKUPS_IN_FLIGHT,
            true,
        );
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        let err = admit_provider(&state, &openai(Some("https://new.example"), "OPENAI_API_KEY"))
            .await
            .unwrap_err();
        assert_resolver_busy(err);
        hung.release();
        for holder in holders {
            let _ = holder.await;
        }
    }

    /// **A search's query answers `503 resolver_busy`, not `502
    /// provider_error`, while the node's lookups are full.** The provider was
    /// never reached; the bound that refused it is this node's.
    #[tokio::test]
    async fn a_search_answers_resolver_busy_while_the_nodes_lookups_are_full() {
        let hung = crate::dispatch::tests::HungLookup::new();
        let policy = kimmy_vector::ProviderPolicy::default().with_egress_lookup(hung.lookup());
        let dir = tempfile::tempdir().unwrap();
        let state = live_state_with(&dir, policy);
        let holders =
            hold_lookups(state.providers.egress(), crate::egress::MAX_LOOKUPS_IN_FLIGHT, false);
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        let mut c = config();
        c.provider = ProviderConfig::CustomHttp {
            endpoint: "http://new.example/embed".into(),
            api_key_env: None,
        };
        let body = SearchRequest { query: Some("hello".into()), ..Default::default() };
        let err = resolve_query_vector(&state, &c, &body).await.unwrap_err();
        assert_resolver_busy(err);
        hung.release();
        for holder in holders {
            let _ = holder.await;
        }
    }

    #[tokio::test]
    async fn a_locked_node_accepts_only_profiles_byo_and_local() {
        let mut profiles = std::collections::BTreeMap::new();
        profiles.insert(
            "corp".to_string(),
            openai(Some("https://93.184.216.34"), "KIMMY_PROVIDER_CORP"),
        );
        let policy = kimmy_vector::ProviderPolicy::new(
            kimmy_vector::policy::default_allowed_key_env(),
            Vec::new(),
            true,
            profiles,
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let state = live_state_with(&dir, policy);

        let err = admit_provider(&state, &openai(None, "OPENAI_API_KEY")).await.unwrap_err();
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
        assert!(err.message.contains("endpoints_locked"), "{}", err.message);

        admit_provider(&state, &ProviderConfig::Profile { name: "corp".into() }).await.unwrap();
        admit_provider(&state, &ProviderConfig::Byo {}).await.unwrap();
        let err = admit_provider(&state, &ProviderConfig::Profile { name: "nope".into() })
            .await
            .unwrap_err();
        assert!(err.message.contains("vector.providers.nope"), "{}", err.message);

        // The accepted configuration stores the profile's *name* and reads
        // back as it was written; the operator's endpoint stays theirs.
        state.engine.create_collection("app", "docs").unwrap();
        let mut c = config();
        c.provider = ProviderConfig::Profile { name: "corp".into() };
        let meta = state.engine.configure_vectors("app", "docs", c).unwrap();
        let stored = serde_json::to_value(meta.vector.unwrap().provider).unwrap();
        assert_eq!(stored, json!({ "kind": "profile", "name": "corp" }));
    }

    fn config() -> VectorConfig {
        VectorConfig {
            fields: vec!["text".into()],
            provider: ProviderConfig::Byo {},
            dim: 2,
            metric: Metric::Cosine,
            document_prefix: None,
            query_prefix: None,
            chunk: ChunkConfig::default(),
        }
    }

    /// `n` documents `{_id: i, tag: i % 3, text}` with two chunks each,
    /// vectors spread around the unit circle so no two chunks tie.
    fn fixture(
        state: &SharedState,
        n: i64,
    ) -> (kimmy_storage::CollectionMeta, kimmy_storage::CollectionMeta) {
        fixture_with(state, n, config())
    }

    /// [`fixture`] under `config`: the inner product has no graph, so a collection of that
    /// metric is searched by the exact scan whatever its size.
    fn fixture_with(
        state: &SharedState,
        n: i64,
        config: VectorConfig,
    ) -> (kimmy_storage::CollectionMeta, kimmy_storage::CollectionMeta) {
        state.engine.create_collection("app", "docs").unwrap();
        state.engine.configure_vectors("app", "docs", config).unwrap();
        let source = state.engine.get_collection("app", "docs").unwrap();
        let shadow = state.engine.vector_collection("app", "docs").unwrap().unwrap();
        for i in 0..n {
            state
                .engine
                .insert(&source, bson::doc! { "_id": i, "tag": i % 3, "text": format!("d{i}") })
                .unwrap();
            let records: Vec<VectorRecord> = (0..2u32)
                .map(|chunk| {
                    let angle = (i as f32) * 0.37 + (chunk as f32) * 0.11;
                    VectorRecord {
                        source: DocId::Int64(i),
                        chunk,
                        source_hlc: kimmy_core::Hlc::new(1, 0),
                        source_node: kimmy_core::NodeId::from_bytes([0; 16]),
                        source_epoch: kimmy_core::Epoch::ZERO,
                        source_lives: Vec::new(),
                        marker: false,
                        set: kimmy_core::Hlc::new(1, 0),
                        source_oldest: None,
                        vector: vec![angle.cos(), angle.sin()],
                        text: format!("d{i}c{chunk}"),
                        config: None,
                        text_fp: None,
                    }
                })
                .collect();
            state.engine.put_vectors(&shadow, &DocId::Int64(i), &records).unwrap();
        }
        (source, shadow)
    }

    fn parse(filter: bson::Document) -> kimmy_query::filter::Filter {
        kimmy_query::filter::parse(&filter).unwrap()
    }

    fn sorted_ids(allowed: &Allowed) -> Vec<i64> {
        let mut out: Vec<i64> = allowed
            .ids
            .iter()
            .map(|id| match id {
                DocId::Int64(n) => *n,
                other => panic!("unexpected id {other:?}"),
            })
            .collect();
        out.sort_unstable();
        out
    }

    #[test]
    fn a_filter_on_an_indexed_field_goes_through_the_index() {
        // The whole point of routing the filter through the executor: an
        // index on the filtered field is used, and the planner says so. The
        // same filter without the index scans, and finds the same documents.
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        let (source, _shadow) = fixture(&state, 30);

        let scanned = filter_ids(&state, &source, &parse(bson::doc! { "tag": 1 }), None).unwrap();
        assert!(scanned.stats.index.is_none(), "no index exists yet");
        assert_eq!(scanned.stats.examined, 30, "a scan examines everything");
        assert_eq!(sorted_ids(&scanned), (0..30).filter(|i| i % 3 == 1).collect::<Vec<_>>());

        state
            .engine
            .create_index(
                "app",
                "docs",
                vec![kimmy_storage::IndexField::ascending("tag")],
                false,
                None,
            )
            .unwrap();
        let source = state.engine.get_collection("app", "docs").unwrap();
        let indexed = filter_ids(&state, &source, &parse(bson::doc! { "tag": 1 }), None).unwrap();
        assert!(indexed.stats.index.is_some(), "the index must be planned");
        assert_eq!(indexed.stats.examined, 10, "and only its candidates examined");
        assert_eq!(sorted_ids(&indexed), sorted_ids(&scanned));
        assert_eq!(indexed.set, scanned.set);

        // A filter that pins `_id` is a primary-key read, as it is for `find`.
        let by_id =
            filter_ids(&state, &source, &parse(bson::doc! { "_id": { "$in": [3, 4, 99] } }), None)
                .unwrap();
        assert!(by_id.stats.id_lookup);
        assert_eq!(sorted_ids(&by_id), vec![3, 4]);
    }

    /// The ids of a filter as they were collected before the filter was read once: in pages of
    /// `page` documents by encoded key, resuming strictly after the last key of the page before,
    /// every id kept in a `Vec` and a set. Kept as the model the one-pass read is held to: the
    /// same documents admitted, and the same answer to every search that joins with them.
    fn paged_filter_ids(
        state: &SharedState,
        source: &kimmy_storage::CollectionMeta,
        filter: &kimmy_query::filter::Filter,
        page: usize,
    ) -> Allowed {
        let mut ids = Vec::new();
        let mut set = HashSet::new();
        let mut stats: Option<QueryStats> = None;
        let mut after: Option<Vec<u8>> = None;
        loop {
            let (docs, page_stats) = crate::exec::collect_matching_stamped_after(
                state,
                source,
                filter,
                Some(page),
                after.as_deref(),
            )
            .unwrap();
            let more = docs.len() >= page;
            let mut last = None;
            for (_, doc) in docs {
                let Some(raw) = doc.get(kimmy_storage::ID_FIELD) else {
                    continue;
                };
                let id = DocId::try_from_bson(raw).unwrap();
                last = Some(kimmy_core::keyenc::encode(&id.to_bson()).unwrap());
                set.insert(id.clone());
                ids.push(id);
            }
            match stats.as_mut() {
                Some(total) => {
                    total.examined += page_stats.examined;
                    total.matched += page_stats.matched;
                }
                None => stats = Some(page_stats),
            }
            match last {
                Some(key) if more => after = Some(key),
                _ => break,
            }
        }
        let admitted = set.len();
        Allowed { ids, set, admitted, stats: stats.unwrap(), _charged: None }
    }

    #[test]
    fn a_filters_ids_are_the_ones_the_paged_read_collected() {
        // The model pages by key and must see every match once, in `_id` order, including when
        // the last page is exactly full. The one-pass read admits the same documents, counts
        // the same, and keeps them in the same order.
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        let (source, _shadow) = fixture(&state, 30);

        for page in [1, 3, 4, 7, 10, 30, 1_000] {
            let old = paged_filter_ids(&state, &source, &parse(bson::doc! {}), page);
            let all = filter_ids(&state, &source, &parse(bson::doc! {}), None).unwrap();
            let ids: Vec<i64> = all
                .ids
                .iter()
                .map(|id| match id {
                    DocId::Int64(n) => *n,
                    other => panic!("{other:?}"),
                })
                .collect();
            assert_eq!(ids, (0..30).collect::<Vec<_>>(), "page size {page}");
            assert_eq!(all.ids, old.ids, "page size {page}");
            assert_eq!((all.set.clone(), all.admitted), (old.set.clone(), 30));
            assert_eq!(all.stats.matched, old.stats.matched, "page size {page}");
            assert_eq!(all.stats.examined, old.stats.examined, "page size {page}");
        }

        let none = filter_ids(&state, &source, &parse(bson::doc! { "tag": 9 }), None).unwrap();
        assert!(none.ids.is_empty());
        assert_eq!((none.admitted, none.stats.matched), (0, 0));
    }

    /// The model's paging hands the executor its own stored keys, which the executor must take
    /// as they are: a resume after `A` continues at the next id and skips none. The one-pass
    /// read has no resume to get wrong; it must still find every id, through a scan and through
    /// an index, whichever the order, and keep them in key order.
    #[test]
    fn a_filter_over_integer_ids_collects_every_one_through_a_scan_and_an_index() {
        const A: i64 = 0x5000_0081_0180_0000;
        const B: i64 = 0x5000_7F80_8101_8000;
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        let source = state.engine.create_collection("app", "docs").unwrap();
        let ids = [-3i64, 0, 1, 2, A, A + 1, B - 1, B, B + 1, i64::MAX];
        for id in ids {
            state.engine.insert(&source, bson::doc! { "_id": id, "tag": 1 }).unwrap();
        }
        for indexed in [false, true] {
            if indexed {
                state
                    .engine
                    .create_index(
                        "app",
                        "docs",
                        vec![kimmy_storage::IndexField::ascending("tag")],
                        false,
                        None,
                    )
                    .unwrap();
            }
            let source = state.engine.get_collection("app", "docs").unwrap();
            let all = filter_ids(&state, &source, &parse(bson::doc! { "tag": 1 }), None).unwrap();
            assert_eq!(all.stats.index.is_some(), indexed);
            let got: Vec<i64> = all
                .ids
                .iter()
                .map(|id| match id {
                    DocId::Int64(n) => *n,
                    other => panic!("{other:?}"),
                })
                .collect();
            assert_eq!(got, ids, "indexed {indexed}");
            for page in [1, 2, 3, 4, 1_000] {
                let old = paged_filter_ids(&state, &source, &parse(bson::doc! { "tag": 1 }), page);
                assert_eq!(old.set, all.set, "page size {page}, indexed {indexed}");
            }
        }
    }

    /// A vector search the way `run_vector_search` runs it, but over `allowed` handed in: the
    /// ids the model collected, in place of the ones the filter reads now.
    fn vector_search_over(
        state: &SharedState,
        source: &kimmy_storage::CollectionMeta,
        shadow: &kimmy_storage::CollectionMeta,
        body: &SearchRequest,
        allowed: &Allowed,
    ) -> Value {
        let config = dot_config();
        let options = SearchOptions {
            k: body.k.unwrap(),
            metric: config.metric,
            per_document: body.per_document.unwrap_or(1),
        };
        let query = body.vector.clone().unwrap();
        let hits = ran(knn(state, shadow, &config, &query, &options, Some(allowed))).unwrap();
        render(&only_live(state, source, shadow, hits).unwrap())
    }

    /// A hybrid search the way `run_hybrid_search` runs it, over `allowed` handed in.
    fn hybrid_search_over(
        state: &SharedState,
        source: &kimmy_storage::CollectionMeta,
        shadow: &kimmy_storage::CollectionMeta,
        body: &SearchRequest,
        allowed: &Allowed,
    ) -> Value {
        let config = dot_config();
        let options = SearchOptions {
            k: body.k.unwrap(),
            metric: config.metric,
            per_document: body.per_document.unwrap_or(1),
        };
        let query = body.vector.clone().unwrap();
        let (weights, min_overlap) = fusion_controls(body).unwrap();
        let wide = SearchOptions { k: (options.k * 4).min(MAX_K), ..options.clone() };
        let dense = ran(knn(state, shadow, &config, &query, &wide, Some(allowed))).unwrap();
        let text = body.query.clone().unwrap();
        let lexical = search::keyword_search(
            &state.engine,
            shadow,
            &text,
            &wide,
            min_overlap,
            Some(&allowed.set),
        )
        .unwrap();
        let fused = search::weighted_reciprocal_rank_fusion(
            &[
                (dense.as_slice(), weights.dense as f32),
                (lexical.as_slice(), weights.lexical as f32),
            ],
            options.k,
        );
        render(&only_live(state, source, shadow, fused).unwrap())
    }

    #[test]
    fn a_filtered_vector_and_hybrid_search_answers_what_the_paged_read_answered() {
        // 1,500 documents under the exact scan (the inner product has no graph), each with two
        // chunks, a filter read both ways, and the whole answer of both searches compared, hit
        // by hit, in the order of score then key: ids, chunks, scores and texts. The paged read
        // is the model; its answer is also held to a brute-force scoring of its set.
        //
        // The filters: one that rejects nearly every candidate of the range it reads, one that
        // keeps a few of them, one that admits exactly 1,000 (the last the keyed join takes),
        // one that admits 1,500 (the discarding join), and one that admits none.
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        let (_, shadow) = fixture_with(&state, 1_500, dot_config());
        state
            .engine
            .create_index(
                "app",
                "docs",
                vec![kimmy_storage::IndexField::ascending("tag")],
                false,
                None,
            )
            .unwrap();
        let source = state.engine.get_collection("app", "docs").unwrap();
        let auth = Auth(kimmy_auth::Principal::superuser("test"));
        let filters = [
            ("rejects nearly all", json!({ "tag": { "$gte": 0 }, "text": "d17" }), 1),
            (
                "keeps a few",
                json!({ "tag": { "$gte": 0 }, "text": { "$in": ["d3", "d5", "d900", "d1499"] } }),
                4,
            ),
            ("admits 1,000", json!({ "tag": { "$in": [0, 2] } }), 1_000),
            ("admits all", json!({ "tag": { "$gte": 0 } }), 1_500),
            ("admits none", json!({ "tag": { "$gte": 0 }, "text": "nothing" }), 0),
        ];
        let query = vec![0.3f32, -0.9];
        for (name, filter, admits) in filters {
            let parsed = parse(json_to_document(&filter).unwrap());
            let old = paged_filter_ids(&state, &source, &parsed, 700);
            let new = filter_ids(&state, &source, &parsed, None).unwrap();
            assert_eq!(old.set.len(), admits, "{name}");
            assert_eq!(new.set, old.set, "{name}");
            assert_eq!(new.admitted, admits, "{name}");
            assert_eq!(new.join(), join_for(admits), "{name}");
            // The ids are kept for the keyed join and dropped past it.
            if admits <= SELECTIVE_JOIN_MAX {
                assert_eq!(new.ids, old.ids, "{name}");
            } else {
                assert!(new.ids.is_empty(), "{name}: {} ids kept", new.ids.len());
            }
            for (k, per_document) in [(1, 1), (10, 1), (10, 2), (50, 2)] {
                let body = SearchRequest {
                    query: Some("d3 d5 d17 d900 d1499".into()),
                    vector: Some(query.clone()),
                    filter: Some(filter.clone()),
                    k: Some(k),
                    per_document: Some(per_document),
                    ..Default::default()
                };
                let what = format!("{name}, k {k}, per_document {per_document}");

                let expected = vector_search_over(&state, &source, &shadow, &body, &old);
                let answered = ran(run_vector_search(&state, &auth, "app", "docs", &body)).unwrap();
                assert_eq!(answered, expected, "vector search, {what}");
                let options = SearchOptions { k, metric: Metric::Dot, per_document };
                let model = brute_force(&state, &shadow, &query, &options, &old.set);
                let got: Vec<(String, u32, f32, String)> = answered["matches"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|m| {
                        (
                            DocId::try_from_bson(&bson::Bson::Int64(
                                m["_id"].as_i64().expect("an integer id"),
                            ))
                            .unwrap()
                            .to_string(),
                            m["chunk"].as_u64().unwrap() as u32,
                            m["score"].as_f64().unwrap() as f32,
                            m["text"].as_str().unwrap().to_string(),
                        )
                    })
                    .collect();
                assert_eq!(got, model, "vector search against brute force, {what}");
                assert_eq!(answered["count"].as_u64().unwrap() as usize, model.len().min(k));

                let expected = hybrid_search_over(&state, &source, &shadow, &body, &old);
                let answered = ran(run_hybrid_search(&state, &auth, "app", "docs", &body)).unwrap();
                assert_eq!(answered, expected, "hybrid search, {what}");
            }
        }
    }

    /// `n` documents `{_id: i, tag: i % 3}` and no vectors, on a state whose request limit and
    /// pool are `limit` and `pool`: enough for the filter, which is all these tests read.
    fn plain(
        dir: &tempfile::TempDir,
        n: i64,
        limit: usize,
        pool: usize,
    ) -> (SharedState, kimmy_storage::CollectionMeta) {
        let state = live_state(dir);
        state.set_aggregate_memory(crate::limits::AggregateMemory::new(limit, pool));
        let source = state.engine.create_collection("app", "docs").unwrap();
        for start in (0..n).step_by(5_000) {
            let docs: Vec<bson::Document> = (start..(start + 5_000).min(n))
                .map(|i| bson::doc! { "_id": i, "tag": i % 3 })
                .collect();
            state.engine.insert_many(&source, docs).unwrap();
        }
        (state, source)
    }

    /// What the budget counts for the id of each of the documents of `plain`.
    fn id_bytes(n: usize) -> usize {
        n * kimmy_query::budget::held_doc_id(&DocId::Int64(7))
    }

    #[test]
    fn the_admitted_set_is_charged_to_the_pool_by_the_byte_and_given_back() {
        // 10,300 ids, a limit of exactly their bytes: answered, with the lease held until the
        // search is done with the set; a byte under: refused at the last id.
        let n = 10_300;
        let dir = tempfile::tempdir().unwrap();
        let (state, source) = plain(&dir, n, id_bytes(n as usize), 64 << 20);
        let pool = state.aggregate_memory().pool().clone();
        let all = parse(bson::doc! {});
        let allowed = filter_ids(&state, &source, &all, None).unwrap();
        assert_eq!(allowed.admitted, n as usize);
        assert_eq!(pool.used(), id_bytes(n as usize), "the set is charged while it is held");
        drop(allowed);
        assert_eq!((pool.used(), pool.holders()), (0, 0), "and given back with it");

        let dir = tempfile::tempdir().unwrap();
        let (state, source) = plain(&dir, n, id_bytes(n as usize) - 1, 64 << 20);
        let pool = state.aggregate_memory().pool().clone();
        let refused = filter_ids(&state, &source, &all, None).err().expect("over the limit");
        assert_eq!(refused.status, StatusCode::PAYLOAD_TOO_LARGE, "{}", refused.message);
        assert_eq!(refused.code, ErrorCode::AnswerTooLarge);
        let text = format!(
            "the documents the filter admits is {} bytes, over the limit of {} bytes one filtered \
             vector search may hold at once (aggregate.memory_limit_bytes); narrow the filter so \
             that it admits fewer documents, or raise aggregate.memory_limit_bytes",
            id_bytes(n as usize),
            id_bytes(n as usize) - 1,
        );
        assert_eq!(refused.message, text);
        assert_eq!((pool.used(), pool.holders(), pool.limit_refusals()), (0, 0, 1));
    }

    #[test]
    fn the_first_ten_thousand_admitted_ids_are_free_and_the_next_makes_the_lease_for_all() {
        let dir = tempfile::tempdir().unwrap();
        let (state, source) = plain(&dir, 10_001, 0, 0);
        let pool = state.aggregate_memory().pool().clone();
        let all = parse(bson::doc! {});
        let some = parse(bson::doc! { "_id": { "$lt": FREE_IDS as i64 } });
        let within = filter_ids(&state, &source, &some, None).unwrap();
        assert_eq!(within.admitted, FREE_IDS);
        assert_eq!((pool.used(), pool.holders(), pool.limit_refusals()), (0, 0, 0));
        let refused = filter_ids(&state, &source, &all, None).err().expect("past the window");
        assert_eq!(refused.status, StatusCode::PAYLOAD_TOO_LARGE, "{}", refused.message);
        assert!(
            refused.message.starts_with(&format!(
                "the documents the filter admits is {} bytes",
                id_bytes(FREE_IDS + 1)
            )),
            "{}",
            refused.message
        );
    }

    #[test]
    fn a_full_pool_refuses_the_youngest_filter_and_a_stage_shares_its_pipelines_budget() {
        let dir = tempfile::tempdir().unwrap();
        let (state, source) = plain(&dir, 10_300, 64 << 20, id_bytes(10_300));
        let pool = state.aggregate_memory().pool().clone();
        let other = state.aggregate_memory().limits();
        let mut held = other.buffer.lease("another request");
        held.charge(pool.cap()).unwrap();
        let all = parse(bson::doc! {});
        let refused = filter_ids(&state, &source, &all, None).err().expect("the pool is full");
        assert_eq!(refused.status, StatusCode::SERVICE_UNAVAILABLE, "{}", refused.message);
        assert_eq!(refused.code.retry(), crate::error::Retry::Wait);
        assert!(refused.message.starts_with("the documents the filter admits needed "));
        assert!(refused.message.ends_with(
            "retry later, or hold less: narrow the filter so that it admits fewer documents"
        ));
        assert_eq!(pool.used(), pool.cap(), "only the other request's bytes are left");
        drop(held);

        // A `$vectorSearch` stage charges the budget of the pipeline it is in: bytes the
        // pipeline already holds count against the same limit, and there is no second one.
        let dir = tempfile::tempdir().unwrap();
        let (state, source) = plain(&dir, 10_300, id_bytes(10_300), 64 << 20);
        let pool = state.aggregate_memory().pool().clone();
        let budget = state.aggregate_memory().limits().buffer;
        let mut pipeline = budget.lease("the pipeline");
        pipeline.charge(1).unwrap();
        let refused =
            filter_ids(&state, &source, &all, Some(&budget)).err().expect("over its budget");
        assert_eq!(refused.status, StatusCode::PAYLOAD_TOO_LARGE, "{}", refused.message);
        let alone = filter_ids(&state, &source, &all, None).unwrap();
        assert_eq!(
            alone.admitted, 10_300,
            "within the limit when the search has a budget of its own"
        );
        drop((alone, pipeline));
        assert_eq!(pool.used(), 0);
    }

    #[test]
    fn a_vector_search_stage_charges_the_set_to_the_budget_of_its_pipeline() {
        // The stage is given the pipeline's limits: its admitted set is charged to the same
        // budget as the pipeline's documents, so a pipeline that holds more than a second
        // limit's worth with the set is refused, and a search of its own, with the same set, is
        // not.
        let dir = tempfile::tempdir().unwrap();
        let (state, _source) = plain(&dir, 10_300, id_bytes(10_300), 64 << 20);
        state.engine.configure_vectors("app", "docs", dot_config()).unwrap();
        let shadow = state.engine.vector_collection("app", "docs").unwrap().unwrap();
        let record = VectorRecord {
            source: DocId::Int64(0),
            chunk: 0,
            source_hlc: kimmy_core::Hlc::new(1, 0),
            source_node: kimmy_core::NodeId::from_bytes([0; 16]),
            source_epoch: kimmy_core::Epoch::ZERO,
            source_lives: Vec::new(),
            marker: false,
            set: kimmy_core::Hlc::new(1, 0),
            source_oldest: None,
            vector: vec![1.0, 0.0],
            text: "d0".into(),
            config: None,
            text_fp: None,
        };
        state.engine.put_vectors(&shadow, &DocId::Int64(0), &[record]).unwrap();
        let auth = Auth(kimmy_auth::Principal::superuser("test"));
        let spec = kimmy_query::aggregate::VectorSearch {
            query: None,
            vector: Some(vec![1.0, 0.0]),
            k: Some(3),
            per_document: None,
            filter: Some(bson::doc! { "tag": { "$gte": 0 } }),
        };
        let limits = state.aggregate_limits();
        let mut pipeline = limits.buffer.lease("the pipeline");
        pipeline.charge(1).unwrap();
        let refused = ran(stage_documents(&state, &auth, "app", "docs", &spec, &limits))
            .expect_err("the pipeline's budget is over");
        assert_eq!(refused.status, StatusCode::PAYLOAD_TOO_LARGE, "{}", refused.message);
        assert!(refused.message.starts_with("the documents the filter admits is "));
        drop(pipeline);
        let limits = state.aggregate_limits();
        let found = ran(stage_documents(&state, &auth, "app", "docs", &spec, &limits)).unwrap();
        assert_eq!(found.len(), 1, "the one stored vector");
        assert_eq!(state.aggregate_memory().pool().used(), 0);
    }

    #[test]
    fn a_filter_that_rejects_nearly_everything_reads_its_range_once() {
        // The paged read (pages of 10,000, as it was) went back for twice as many documents each
        // time it came up short, and read the whole inexact range again for each pass: over a
        // range of 25,000 entries with a filter that rejects them all it read it twice.
        // The filter is read once, in index order.
        let dir = tempfile::tempdir().unwrap();
        let (state, _) = plain(&dir, 25_000, 64 << 20, 64 << 20);
        state
            .engine
            .create_index(
                "app",
                "docs",
                vec![kimmy_storage::IndexField::ascending("tag")],
                false,
                None,
            )
            .unwrap();
        let source = state.engine.get_collection("app", "docs").unwrap();
        let rejecting = parse(bson::doc! { "tag": { "$gte": 0 }, "nothing": 1 });
        let new = filter_ids(&state, &source, &rejecting, None).unwrap();
        assert_eq!(new.stats.index_entries, Some(25_000), "the range, once");
        assert_eq!((new.stats.examined, new.admitted), (25_000, 0));
        let old = paged_filter_ids(&state, &source, &rejecting, 10_000);
        assert_eq!(old.set, new.set);
        assert!(
            old.stats.index_entries > Some(25_000),
            "the model read the range again for each pass: {:?}",
            old.stats.index_entries
        );
    }

    #[test]
    fn the_ids_are_kept_for_the_keyed_join_up_to_a_thousand_and_not_after() {
        let dir = tempfile::tempdir().unwrap();
        let (state, source) = plain(&dir, 1_001, 64 << 20, 64 << 20);
        let up_to = |n: i64| parse(bson::doc! { "_id": { "$lt": n } });
        let thousand = filter_ids(&state, &source, &up_to(1_000), None).unwrap();
        assert_eq!(
            (thousand.join(), thousand.ids.len(), thousand.set.len()),
            (Join::Keyed, 1_000, 1_000)
        );
        let ids: Vec<i64> = thousand
            .ids
            .iter()
            .map(|id| match id {
                DocId::Int64(n) => *n,
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(ids, (0..1_000).collect::<Vec<_>>(), "in `_id` order");
        let more = filter_ids(&state, &source, &up_to(1_001), None).unwrap();
        assert_eq!((more.join(), more.ids.len(), more.set.len()), (Join::Discard, 0, 1_001));
    }

    #[test]
    fn the_join_direction_turns_on_the_set_size() {
        assert_eq!(join_for(0), Join::Keyed, "an empty set reads nothing");
        assert_eq!(join_for(1), Join::Keyed);
        assert_eq!(join_for(SELECTIVE_JOIN_MAX), Join::Keyed, "the boundary is inclusive");
        assert_eq!(join_for(SELECTIVE_JOIN_MAX + 1), Join::Discard);

        // And the set consults the same rule.
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        let (source, _shadow) = fixture(&state, 3);
        let small = filter_ids(&state, &source, &parse(bson::doc! {}), None).unwrap();
        assert_eq!(small.join(), Join::Keyed);
    }

    /// Every chunk of every admitted document scored by hand, sorted by score
    /// then key, capped per document, cut to `k`.
    fn brute_force(
        state: &SharedState,
        shadow: &kimmy_storage::CollectionMeta,
        query: &[f32],
        options: &SearchOptions,
        allowed: &HashSet<DocId>,
    ) -> Vec<(String, u32, f32, String)> {
        let mut all = Vec::new();
        state
            .engine
            .for_each_vector(shadow, kimmy_storage::WalkScope::Request, |_, r| {
                if allowed.contains(&r.source) {
                    let score = similarity(query, &r.vector, options.metric);
                    all.push((r.source.to_string(), r.chunk, score, r.text));
                }
                Ok(true)
            })
            .unwrap();
        all.sort_by(|a, b| {
            b.2.total_cmp(&a.2).then_with(|| a.0.cmp(&b.0)).then_with(|| a.1.cmp(&b.1))
        });
        let mut per_doc: HashMap<String, usize> = HashMap::new();
        let mut out = Vec::new();
        for row in all {
            let seen = per_doc.entry(row.0.clone()).or_insert(0);
            if *seen >= options.per_document {
                continue;
            }
            *seen += 1;
            out.push(row);
            if out.len() >= options.k {
                break;
            }
        }
        out
    }

    #[test]
    fn both_join_directions_return_the_filtered_top_k() {
        // The keyed join and the discarding join over the same admitted set
        // must both equal brute force — ids, chunks, scores and text — and so
        // each other. The collection is under the graph threshold, so the
        // discarding join is the exact scan and the comparison is exact.
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        let (source, shadow) = fixture(&state, 40);
        let config = config();
        let query = [0.2f32, -0.98];

        let allowed =
            filter_ids(&state, &source, &parse(bson::doc! { "tag": { "$in": [0, 2] } }), None)
                .unwrap();
        assert_eq!(allowed.ids.len(), 27);

        for (k, per_document) in [(1, 1), (5, 1), (5, 2), (10, 2), (200, 2)] {
            let options = SearchOptions { k, metric: config.metric, per_document };
            let expected = brute_force(&state, &shadow, &query, &options, &allowed.set);
            for join in [Join::Keyed, Join::Discard] {
                let hits = ran(knn_joined(
                    &state,
                    &shadow,
                    &config,
                    &query,
                    &options,
                    Some((&allowed, join)),
                ))
                .unwrap();
                let got: Vec<(String, u32, f32, String)> = hits
                    .into_iter()
                    .map(|h| (h.id.to_string(), h.chunk, h.score, h.text))
                    .collect();
                assert_eq!(got, expected, "{join:?}, k {k}, per_document {per_document}");
            }
        }

        // An empty admitted set: nothing, by either direction.
        let none = filter_ids(&state, &source, &parse(bson::doc! { "tag": 7 }), None).unwrap();
        for join in [Join::Keyed, Join::Discard] {
            let options = SearchOptions { k: 5, metric: config.metric, per_document: 1 };
            let hits =
                ran(knn_joined(&state, &shadow, &config, &query, &options, Some((&none, join))))
                    .unwrap();
            assert!(hits.is_empty(), "{join:?}");
        }
    }

    fn request(weights: Option<(f64, f64)>, min_overlap: Option<usize>) -> SearchRequest {
        SearchRequest {
            weights: weights.map(|(dense, lexical)| FusionWeights { dense, lexical }),
            min_overlap,
            ..Default::default()
        }
    }

    #[test]
    fn absent_fusion_controls_use_measured_defaults_and_a_gate_of_one() {
        let (weights, min_overlap) = fusion_controls(&request(None, None)).unwrap();
        assert_eq!(
            weights,
            FusionWeights { dense: DEFAULT_DENSE_WEIGHT, lexical: DEFAULT_LEXICAL_WEIGHT }
        );
        assert_eq!(weights, FusionWeights { dense: 0.85, lexical: 0.15 });
        assert_eq!(min_overlap, 1);
    }

    #[test]
    fn a_missing_weight_inherits_its_default_constant() {
        let body: SearchRequest =
            serde_json::from_value(json!({ "weights": { "lexical": 0.25 } })).unwrap();
        let (weights, _) = fusion_controls(&body).unwrap();
        assert_eq!(weights, FusionWeights { dense: DEFAULT_DENSE_WEIGHT, lexical: 0.25 });

        let body: SearchRequest =
            serde_json::from_value(json!({ "weights": { "dense": 0.4 } })).unwrap();
        let (weights, _) = fusion_controls(&body).unwrap();
        assert_eq!(weights, FusionWeights { dense: 0.4, lexical: DEFAULT_LEXICAL_WEIGHT });
    }

    #[test]
    fn meaningless_fusion_controls_are_refused_by_name() {
        for (body, expected) in [
            (request(Some((-1.0, 1.0)), None), "weights.dense"),
            (request(Some((1.0, -0.5)), None), "weights.lexical"),
            (request(Some((0.0, 0.0)), None), "both be 0"),
            (request(None, Some(0)), "min_overlap"),
        ] {
            let error = fusion_controls(&body).expect_err(expected);
            assert_eq!(error.status, StatusCode::BAD_REQUEST);
            assert!(error.message.contains(expected), "{expected} not named in: {}", error.message);
        }
    }

    #[test]
    fn a_zero_weight_on_one_half_is_allowed() {
        // Switching a half off is a legitimate way to see what the other one
        // contributes; only switching *both* off is meaningless.
        assert!(fusion_controls(&request(Some((1.0, 0.0)), None)).is_ok());
        assert!(fusion_controls(&request(Some((0.0, 1.0)), None)).is_ok());
    }

    #[test]
    fn the_two_sources_of_not_implemented_do_not_log_at_the_same_level() {
        // This is the whole reason the level is a per-instance override and
        // not only a per-code property (ADR-136): both of these answer `501
        // not_implemented`, a client cannot tell them apart and should not
        // have to, and they have opposite owners. A caller asking for a
        // reserved capability is nobody's problem to fix. A node that cannot
        // build the embeddings its cluster's stored configuration calls for
        // is a member provisioned unlike its peers — every search of that
        // collection that lands here fails, and behind a load balancer that
        // is invisible, which is exactly the shape of fault that must page.
        //
        // Reachable from here and only from here: one source is `error.rs`'s
        // `CoreError` mapping, the other is this module's `vector_error`, and
        // this is the one test module that can see both.
        let reserved: ApiError =
            kimmy_core::Error::Unsupported("coordinated unique enforcement".into()).into();
        let no_model = vector_error(kimmy_vector::VectorError::LocalUnavailable);

        assert_eq!(reserved.code, ErrorCode::NotImplemented);
        assert_eq!(no_model.code, ErrorCode::NotImplemented);
        assert_eq!(reserved.status, no_model.status, "the wire answer is deliberately the same");

        assert_eq!(reserved.log_level(), Some(LogLevel::Info));
        assert_eq!(no_model.log_level(), Some(LogLevel::Error));

        // And the unbuilt-model case is raised at construction rather than
        // the code being lowered around it, so a third source added later
        // inherits the documented refusal's level and has to argue its way up.
        assert!(reserved.level_override.is_none());
        assert_eq!(no_model.level_override, Some(LogLevel::Error));

        // The other arm of the same match, which is the same condition
        // reported by a provider that names a model it cannot load.
        let unknown_model = vector_error(kimmy_vector::VectorError::ModelUnavailable {
            model: "a-model-this-build-does-not-have".into(),
            detail: "not present on this node".into(),
        });
        assert_eq!(unknown_model.log_level(), Some(LogLevel::Error));
    }

    // -----------------------------------------------------------------------
    // Document identity in search (ADR-239)
    // -----------------------------------------------------------------------

    /// Write `records` for the document keyed `id` as the embedding worker
    /// does: under the chunk source its id names.
    fn embedded_as_stored(
        state: &SharedState,
        shadow: &kimmy_storage::CollectionMeta,
        id: &DocId,
        records: Vec<VectorRecord>,
    ) {
        let source = kimmy_core::ChunkSource::from(id);
        let write = kimmy_storage::VectorWrite::encode(id, &source, &records).unwrap();
        state
            .engine
            .write_batch(kimmy_storage::WriterHolder::Embedding, |scope| {
                scope.put_vectors(shadow, write)
            })
            .unwrap();
    }

    fn chunk(id: &DocId, angle: f32, text: &str) -> VectorRecord {
        VectorRecord {
            source: id.clone(),
            chunk: 0,
            source_hlc: kimmy_core::Hlc::new(1, 0),
            source_node: kimmy_core::NodeId::from_bytes([0; 16]),
            source_epoch: kimmy_core::Epoch::ZERO,
            source_lives: Vec::new(),
            marker: false,
            set: kimmy_core::Hlc::new(1, 0),
            source_oldest: None,
            vector: vec![angle.cos(), angle.sin()],
            text: text.into(),
            config: None,
            text_fp: None,
        }
    }

    /// The defect page's fixture: four documents with UUID `_id`s, two per
    /// tenant, each with its own chunk, and document 4 nearest the query
    /// `[1, 0]`. Plus debris: a chunk at document 1's id whose record names
    /// document 4, as a 0.50 member's write can leave, nearest of all.
    fn tenants(
        state: &SharedState,
    ) -> (kimmy_storage::CollectionMeta, kimmy_storage::CollectionMeta, Vec<DocId>) {
        state.engine.create_collection("app", "docs").unwrap();
        state.engine.configure_vectors("app", "docs", config()).unwrap();
        let source = state.engine.get_collection("app", "docs").unwrap();
        let shadow = state.engine.vector_collection("app", "docs").unwrap().unwrap();
        let mut ids = Vec::new();
        for (seed, tenant, text, angle) in [
            (0u8, "a", "alpha report", 0.6f32),
            (16, "a", "beta report", 0.8),
            (32, "b", "gamma secret", 0.2),
            (48, "b", "delta secret", 0.1),
        ] {
            let stored = bson::Bson::Binary(bson::Binary {
                subtype: bson::spec::BinarySubtype::Uuid,
                bytes: (seed..seed + 16).collect(),
            });
            let id = state
                .engine
                .insert(
                    &source,
                    bson::doc! { "_id": stored.clone(), "tenant": tenant, "text": text },
                )
                .unwrap();
            embedded_as_stored(state, &shadow, &id, vec![chunk(&id, angle, text)]);
            ids.push(id);
        }
        let debris = bson::serialize_to_document(&chunk(&ids[3], 0.0, "debris of delta")).unwrap();
        let at: String = (0u8..16).map(|b| format!("{b:02x}")).collect();
        state
            .engine
            .replace(&shadow, &DocId::String(format!("~b:{at}.04#1")), debris, true)
            .unwrap();
        (source, shadow, ids)
    }

    /// V2 inverted: an unfiltered search over four UUID documents returns
    /// four documents, each with its own text. It returned one at 0.50.0.
    #[test]
    fn v2_an_unfiltered_search_returns_every_uuid_document() {
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        let (_, shadow, ids) = tenants(&state);
        let options = SearchOptions { k: 10, metric: Metric::Cosine, per_document: 1 };
        let hits = ran(knn(&state, &shadow, &config(), &[1.0, 0.0], &options, None)).unwrap();
        let mut got: Vec<(DocId, String)> = hits.into_iter().map(|h| (h.id, h.text)).collect();
        got.sort();
        // Document 4's nearest chunk is the debris that names it, wherever it
        // is stored: a chunk is scored as the document its record names.
        let texts = ["alpha report", "beta report", "gamma secret", "debris of delta"];
        let mut expected: Vec<(DocId, String)> =
            ids.iter().cloned().zip(texts.map(String::from)).collect();
        expected.sort();
        assert_eq!(got, expected, "four documents, not one per id length");
        assert_eq!(
            render(&ran(knn(&state, &shadow, &config(), &[1.0, 0.0], &options, None)).unwrap())["count"],
            4
        );
    }

    /// V3 inverted (test 16): a filter that admits tenant `a` returns only
    /// tenant `a`'s documents, with their own text, by both join directions:
    /// not the debris at document 1's id, though it is nearest, and not
    /// another tenant's document of the same id length.
    #[test]
    fn v3_a_filtered_search_never_returns_a_document_outside_its_filter() {
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        let (source, shadow, ids) = tenants(&state);
        let allowed =
            filter_ids(&state, &source, &parse(bson::doc! { "tenant": "a" }), None).unwrap();
        assert_eq!(allowed.ids, ids[..2]);
        for join in [Join::Keyed, Join::Discard] {
            for per_document in [1, 3] {
                let options = SearchOptions { k: 10, metric: Metric::Cosine, per_document };
                let hits = ran(knn_joined(
                    &state,
                    &shadow,
                    &config(),
                    &[1.0, 0.0],
                    &options,
                    Some((&allowed, join)),
                ))
                .unwrap();
                let got: Vec<(DocId, String)> = hits.into_iter().map(|h| (h.id, h.text)).collect();
                assert_eq!(
                    got,
                    [
                        (ids[0].clone(), "alpha report".into()),
                        (ids[1].clone(), "beta report".into())
                    ],
                    "{join:?}, per_document {per_document}"
                );
            }
        }
    }

    /// V5 inverted: a filter on the Int64 `7` returns the Int64's document and
    /// never the String `"7"`'s, by both join directions.
    #[test]
    fn v5_a_filter_on_an_int64_does_not_return_the_string_that_prints_as_it() {
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        state.engine.create_collection("app", "docs").unwrap();
        state.engine.configure_vectors("app", "docs", config()).unwrap();
        let source = state.engine.get_collection("app", "docs").unwrap();
        let shadow = state.engine.vector_collection("app", "docs").unwrap().unwrap();
        for (stored, text, angle) in [
            (bson::Bson::Int32(7), "int seven", 0.5f32),
            (bson::Bson::String("7".into()), "string seven", 0.0),
        ] {
            let id = state
                .engine
                .insert(&source, bson::doc! { "_id": stored.clone(), "text": text })
                .unwrap();
            embedded_as_stored(&state, &shadow, &id, vec![chunk(&id, angle, text)]);
        }
        let allowed = filter_ids(&state, &source, &parse(bson::doc! { "_id": 7 }), None).unwrap();
        assert_eq!(allowed.ids, [DocId::Int64(7)]);
        for join in [Join::Keyed, Join::Discard] {
            let options = SearchOptions { k: 10, metric: Metric::Cosine, per_document: 1 };
            let hits = ran(knn_joined(
                &state,
                &shadow,
                &config(),
                &[1.0, 0.0],
                &options,
                Some((&allowed, join)),
            ))
            .unwrap();
            let got: Vec<(DocId, String)> = hits.into_iter().map(|h| (h.id, h.text)).collect();
            assert_eq!(got, [(DocId::Int64(7), "int seven".to_string())], "{join:?}");
        }
    }

    /// Two documents whose ids differ only by subtype are two documents in
    /// search: a filter that admits `BinData(4, X)` returns only it, rendered
    /// with subtype 4, by both join directions and any per-document cap.
    #[test]
    fn a_filter_on_one_binary_subtype_does_not_return_the_other() {
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        state.engine.create_collection("app", "docs").unwrap();
        state.engine.configure_vectors("app", "docs", config()).unwrap();
        let source = state.engine.get_collection("app", "docs").unwrap();
        let shadow = state.engine.vector_collection("app", "docs").unwrap().unwrap();
        let binary =
            |subtype| bson::Bson::Binary(bson::Binary { subtype, bytes: (1u8..=16).collect() });
        for (subtype, text, angle) in [
            (bson::spec::BinarySubtype::Generic, "generic one", 0.0f32),
            (bson::spec::BinarySubtype::Uuid, "uuid one", 0.5),
        ] {
            let id = state
                .engine
                .insert(&source, bson::doc! { "_id": binary(subtype), "text": text })
                .unwrap();
            embedded_as_stored(&state, &shadow, &id, vec![chunk(&id, angle, text)]);
        }
        let allowed = filter_ids(
            &state,
            &source,
            &parse(bson::doc! { "_id": binary(bson::spec::BinarySubtype::Uuid) }),
            None,
        )
        .unwrap();
        let wanted = DocId::try_from_bson(&binary(bson::spec::BinarySubtype::Uuid)).unwrap();
        assert_eq!(allowed.ids, std::slice::from_ref(&wanted));
        for join in [Join::Keyed, Join::Discard] {
            for per_document in [1, 3] {
                let options = SearchOptions { k: 10, metric: Metric::Cosine, per_document };
                let hits = ran(knn_joined(
                    &state,
                    &shadow,
                    &config(),
                    &[1.0, 0.0],
                    &options,
                    Some((&allowed, join)),
                ))
                .unwrap();
                let got: Vec<(DocId, String)> = hits.into_iter().map(|h| (h.id, h.text)).collect();
                assert_eq!(
                    got,
                    [(wanted.clone(), "uuid one".to_string())],
                    "{join:?}, per_document {per_document}"
                );
            }
        }
        let options = SearchOptions { k: 10, metric: Metric::Cosine, per_document: 1 };
        let all = ran(knn(&state, &shadow, &config(), &[1.0, 0.0], &options, None)).unwrap();
        assert_eq!(all.len(), 2, "both documents are found unfiltered");
        let rendered = render(&all);
        let ids: Vec<&Value> =
            rendered["matches"].as_array().unwrap().iter().map(|h| &h["_id"]).collect();
        assert_ne!(ids[0], ids[1], "the subtype is in the rendered id");
        assert!(
            ids.contains(&&crate::json::bson_to_json(&binary(bson::spec::BinarySubtype::Uuid)))
        );
    }

    // -- A walk that runs in the middle of one request (ADR-231) --------------------------------------------------

    thread_local! {
        /// Run once between the read of a document's chunks and what is made of them.
        static AFTER_THE_CHUNKS: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::RefCell::new(None) };
    }

    pub(super) fn the_chunks_are_read() {
        if let Some(hook) = AFTER_THE_CHUNKS.with(|hook| hook.borrow_mut().take()) {
            hook();
        }
    }

    const REMOVED: &str = "OLD CONTENT, DELETED BY THE CLIENT";

    /// A chunk of document `source` under [`config`], made from data as old as `from`.
    fn made_from(source: i64, from: kimmy_core::Hlc, text: &str) -> VectorRecord {
        VectorRecord {
            source: DocId::Int64(source),
            chunk: 0,
            source_hlc: from,
            source_node: kimmy_core::NodeId::from_bytes([0; 16]),
            source_epoch: kimmy_core::Epoch::ZERO,
            source_lives: Vec::new(),
            marker: false,
            set: from,
            source_oldest: Some(from),
            vector: vec![1.0, 0.0],
            text: text.into(),
            config: None,
            text_fp: None,
        }
    }

    fn a_moment_later() {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }

    /// Insert `{_id: id}` into `source` and store one chunk of it, made from that version.
    fn insert_with_a_chunk(
        state: &SharedState,
        source: &kimmy_storage::CollectionMeta,
        shadow: &kimmy_storage::CollectionMeta,
        id: i64,
        text: &str,
    ) {
        state.engine.insert(source, bson::doc! { "_id": id, "text": text }).unwrap();
        let key = DocId::Int64(id);
        let from = state.engine.document_stamp(source, &key).unwrap().expect("premise: held").hlc;
        let record = made_from(id, from, text);
        assert_eq!(state.engine.put_vectors(shadow, &key, &[record]).unwrap(), 1);
    }

    /// `app.docs` made, with the node's walks stopped, over a vector collection held before it, which holds a chunk of
    /// document 1 made from text that another member's drop of `app.docs` removed: the walk over the chunks' sources is
    /// owed. Documents 1 and 2 are of the new life, and document 2 has a chunk of its own. Returns the collection and
    /// its vector collection as they stand so.
    ///
    /// A PLANTED ARRIVAL: the vector collection is made on the engine with no collection; in the product it arrives
    /// ahead of its collection (ADR-178).
    fn a_walk_still_owed(
        state: &SharedState,
    ) -> (kimmy_storage::CollectionMeta, kimmy_storage::CollectionMeta) {
        let engine = &state.engine;
        let other_dir = tempfile::tempdir().unwrap();
        let other = kimmy_storage::Engine::open(&other_dir.path().join("kimmy.redb")).unwrap();
        let first = other.create_collection("app", "docs").unwrap();
        other.insert(&first, bson::doc! { "_id": 1i64, "text": REMOVED }).unwrap();
        let one = DocId::Int64(1);
        let removed_from = other.document_stamp(&first, &one).unwrap().expect("premise: held").hlc;
        a_moment_later();
        assert!(other.drop_collection("app", "docs").unwrap(), "premise: the drop");
        let the_drop: Vec<kimmy_core::OplogEntry> = other
            .entries_for_peer(kimmy_core::Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
            .unwrap()
            .entries
            .into_iter()
            .filter(|entry| entry.kind == kimmy_core::OpKind::DropCollection)
            .collect();
        a_moment_later();
        let name = kimmy_core::vector_meta::shadow_name("docs");
        let held = engine.create_system_collection("app", &name).unwrap();
        let removed = made_from(1, removed_from, REMOVED);
        assert_eq!(engine.put_vectors(&held, &one, &[removed]).unwrap(), 1, "premise: held");
        a_moment_later();
        engine.apply_batch(&the_drop).unwrap();
        engine.stop_walks();
        let made = engine.create_collection("app", "docs");
        assert!(
            matches!(made, Err(kimmy_storage::StorageError::Stopping(_))),
            "premise: what is owed is stopped before it begins: {made:?}"
        );
        engine.configure_vectors("app", "docs", config()).unwrap();
        let source = engine.get_collection("app", "docs").unwrap();
        let shadow = engine.get_collection("app", &name).unwrap();
        engine.insert(&source, bson::doc! { "_id": 1i64, "text": "new" }).unwrap();
        insert_with_a_chunk(state, &source, &shadow, 2, "kept");
        assert!(shadow.source_walk_owed.is_some(), "premise: the walk is owed");
        (source, shadow)
    }

    /// Run what is owed, then store a chunk of document 1 as it is now, **under the key the removed one had.**
    fn the_walk_runs_and_document_1_is_embedded_again(state: &SharedState) {
        let engine = &state.engine;
        engine.lift_stops_for_test();
        engine.reconcile_late_drops().unwrap();
        let name = kimmy_core::vector_meta::shadow_name("docs");
        let shadow = engine.get_collection("app", &name).unwrap();
        assert!(shadow.source_walk_owed.is_none(), "premise: nothing is owed now");
        let source = engine.get_collection("app", "docs").unwrap();
        let one = DocId::Int64(1);
        let from = engine.document_stamp(&source, &one).unwrap().expect("premise: held").hlc;
        assert_eq!(engine.put_vectors(&shadow, &one, &[made_from(1, from, "again")]).unwrap(), 1);
        let stored: Vec<String> =
            engine.get_vectors(&shadow, &one).unwrap().into_iter().map(|r| r.text).collect();
        assert_eq!(stored, ["again"], "premise: the chunk under that key is the new one");
    }

    /// A hit is judged on the record its text was taken from, by the row read before anything was ranked. Between the
    /// ranking and the filter the walk finishes and a new chunk is stored under the same key: the row read again would
    /// carry no mark, and the record read again would pass, with the removed text already in hand.
    #[test]
    fn a_hit_is_judged_on_the_record_its_text_came_from_whatever_is_stored_by_then() {
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        let (source, shadow) = a_walk_still_owed(&state);
        let options = SearchOptions { k: 10, metric: Metric::Cosine, per_document: 1 };
        let hits = ran(knn(&state, &shadow, &config(), &[1.0, 0.0], &options, None)).unwrap();
        let mut ranked: Vec<&str> = hits.iter().map(|hit| hit.text.as_str()).collect();
        ranked.sort_unstable();
        assert_eq!(ranked, [REMOVED, "kept"], "premise: both chunks are ranked");

        the_walk_runs_and_document_1_is_embedded_again(&state);

        let answered: Vec<String> = only_live(&state, &source, &shadow, hits)
            .unwrap()
            .into_iter()
            .map(|hit| hit.text)
            .collect();
        assert_eq!(answered, ["kept"], "CLAIM: the removed text is not answered");
    }

    /// The same for the read of one document's vectors: the walk finishes, and a new chunk is stored under the same
    /// key, between the read of the chunks and what is made of them.
    #[tokio::test]
    async fn the_vectors_read_judges_the_records_it_read_by_the_row_it_read_before_them() {
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        a_walk_still_owed(&state);
        let fired = std::rc::Rc::new(std::cell::Cell::new(false));
        let (seen, seam_state) = (std::rc::Rc::clone(&fired), state.clone());
        AFTER_THE_CHUNKS.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                the_walk_runs_and_document_1_is_embedded_again(&seam_state);
                seen.set(true);
            }));
        });
        let path = ("app".to_string(), "docs".to_string(), "1".to_string());
        let auth = Auth(kimmy_auth::Principal::superuser("test"));
        let Json(answer) =
            get_document_vectors(State(state.clone()), auth, Path(path)).await.unwrap();
        assert!(fired.get(), "premise: the walk ran after the chunks were read");
        assert!(
            !answer.to_string().contains(REMOVED),
            "CLAIM: the removed text is not in the answer: {answer}"
        );
    }

    // -- A client's put and the text it was made against ---------------------------------------------------------

    thread_local! {
        /// Run once between the read of the document a client's put is made against and the write of its set.
        static AFTER_THE_PUTS_READ: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::RefCell::new(None) };
    }

    pub(super) fn the_puts_document_is_read() {
        if let Some(hook) = AFTER_THE_PUTS_READ.with(|hook| hook.borrow_mut().take()) {
            hook();
        }
    }

    /// **A client's put reads the document and writes later.** Between the two, an older edit of the embedded text
    /// arrives: under merge policy `field` the text changes and the stamp stays, and the server's vector of the new text
    /// is stored. The client's set then lands over it, made against the replaced text at the stored stamp. No entry
    /// wakes the embedding worker for a vector's row, and nothing else looks, so the put leaves the mark itself.
    ///
    /// The worker's part is played by hand: it stores a current vector, and no mark is left from before the put.
    #[tokio::test]
    async fn a_clients_put_that_lands_after_the_text_moved_marks_the_collection() {
        const ORIGINAL: &str = "original text";
        const NEW: &str = "NEW TEXT, which replaced the original";
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        let engine = std::sync::Arc::clone(&state.engine);
        let policy = kimmy_core::MergePolicy::Field;
        engine.create_collection_with_policy("app", "docs", policy, None).unwrap();
        let provider =
            ProviderConfig::Ollama { model: "none".into(), endpoint: "http://127.0.0.1:9".into() };
        let embedded = VectorConfig { provider, ..config() };
        engine.configure_vectors("app", "docs", embedded.clone()).unwrap();
        let docs = engine.get_collection("app", "docs").unwrap();
        let one = DocId::Int64(1);
        engine.insert(&docs, bson::doc! { "_id": 1i64, "text": ORIGINAL, "tag": "x" }).unwrap();
        let log = |engine: &kimmy_storage::Engine| -> Vec<kimmy_core::OplogEntry> {
            engine
                .entries_for_peer(
                    kimmy_core::Hlc::ZERO,
                    10_000,
                    kimmy_storage::WalkScope::Background,
                )
                .unwrap()
                .entries
        };
        let other_dir = tempfile::tempdir().unwrap();
        let other = kimmy_storage::Engine::open(&other_dir.path().join("kimmy.redb")).unwrap();
        other.apply_batch(&log(&engine)).unwrap();
        a_moment_later();
        let theirs = other.get_collection("app", "docs").unwrap();
        let edited = bson::doc! { "_id": 1i64, "text": NEW, "tag": "x" };
        other.replace(&theirs, &one, edited, false).unwrap();
        let older: Vec<kimmy_core::OplogEntry> = log(&other)
            .into_iter()
            .filter(|entry| entry.stamp.node == other.node_id() && entry.kind.is_document())
            .collect();
        assert_eq!(older.len(), 1, "premise: one write of the other member's: {older:?}");
        a_moment_later();
        let later = bson::doc! { "_id": 1i64, "text": ORIGINAL, "tag": "y" };
        engine.replace(&docs, &one, later, false).unwrap();
        let record = engine.document_stamp(&docs, &one).unwrap().expect("premise: held").hlc;
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();

        let fired = std::rc::Rc::new(std::cell::Cell::new(false));
        let (seen, within) = (std::rc::Rc::clone(&fired), std::sync::Arc::clone(&engine));
        let (of, held_in, its) = (docs.clone(), shadow.clone(), embedded.clone());
        AFTER_THE_PUTS_READ.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                within.apply_batch(&older).unwrap();
                let one = DocId::Int64(1);
                let read = within.read_source(&of, &one, &[]).unwrap().expect("premise: held");
                let held = read.document.as_ref().expect("premise: held");
                let stamp = read.stamp.hlc;
                assert_eq!(
                    (held.get_str("text").ok(), stamp),
                    (Some(NEW), record),
                    "premise: the older edit changes the text, and the stamp stays"
                );
                let version = kimmy_storage::source_version(stamp, held, &its);
                let of_the_server = VectorRecord {
                    source: one.clone(),
                    chunk: 0,
                    source_hlc: read.stamp.hlc,
                    source_node: read.stamp.node,
                    source_epoch: read.stamp.epoch,
                    source_lives: read.lives,
                    marker: false,
                    set: stamp,
                    source_oldest: read.oldest,
                    vector: vec![1.0, 0.0],
                    text: NEW.into(),
                    config: Some(its.fingerprint()),
                    text_fp: Some(version.text),
                };
                assert_eq!(within.put_vectors(&held_in, &one, &[of_the_server]).unwrap(), 1);
                within.clear_vector_rescan(of.id).unwrap();
                seen.set(true);
            }));
        });
        let path = ("app".to_string(), "docs".to_string(), "1".to_string());
        let auth = Auth(kimmy_auth::Principal::superuser("test"));
        let body =
            vec![ChunkInput { chunk: 0, vector: vec![0.0, 1.0], text: "the client's".into() }];
        let Json(answer) =
            put_document_vectors(State(state.clone()), auth, Path(path), JsonBody(body))
                .await
                .unwrap();
        assert!(fired.get(), "premise: the edit arrived after the put's read");
        assert_eq!(answer["stored"], 1, "premise: the client's set is stored: {answer}");
        let stored: Vec<(String, Option<[u8; 16]>)> = engine
            .get_vectors(&shadow, &one)
            .unwrap()
            .into_iter()
            .map(|chunk| (chunk.text, chunk.text_fp))
            .collect();
        assert_eq!(
            stored,
            [("the client's".to_string(), Some(kimmy_storage::text_fingerprint(ORIGINAL)))],
            "premise: it is made against the replaced text, and replaces the server's"
        );
        assert_eq!(
            engine.vector_rescan(docs.id).unwrap().map(|(forced, _)| forced),
            Some(false),
            "CLAIM: the put marks the collection to be checked"
        );
    }

    /// `app.docs`, embedded by the server, holding document 1 and a current vector of it that stands for the server's,
    /// with no mark left. Returns the state, the collection and its vector collection.
    fn a_document_with_the_servers_vector(
        dir: &tempfile::TempDir,
    ) -> (SharedState, kimmy_storage::CollectionMeta, kimmy_storage::CollectionMeta) {
        let state = live_state(dir);
        let engine = &state.engine;
        let policy = kimmy_core::MergePolicy::Field;
        engine.create_collection_with_policy("app", "docs", policy, None).unwrap();
        let provider =
            ProviderConfig::Ollama { model: "none".into(), endpoint: "http://127.0.0.1:9".into() };
        let embedded = VectorConfig { provider, ..config() };
        engine.configure_vectors("app", "docs", embedded.clone()).unwrap();
        let docs = engine.get_collection("app", "docs").unwrap();
        let one = DocId::Int64(1);
        engine.insert(&docs, bson::doc! { "_id": 1i64, "text": "original text" }).unwrap();
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        let read = engine.read_source(&docs, &one, &[]).unwrap().expect("premise: held");
        let held = read.document.as_ref().expect("premise: held");
        let stamp = read.stamp.hlc;
        let of_the_server = VectorRecord {
            source: one.clone(),
            chunk: 0,
            source_hlc: read.stamp.hlc,
            source_node: read.stamp.node,
            source_epoch: read.stamp.epoch,
            source_lives: read.lives,
            marker: false,
            set: stamp,
            source_oldest: read.oldest,
            vector: vec![1.0, 0.0],
            text: "original text".into(),
            config: Some(embedded.fingerprint()),
            text_fp: Some(kimmy_storage::source_version(stamp, held, &embedded).text),
        };
        assert_eq!(engine.put_vectors(&shadow, &one, &[of_the_server]).unwrap(), 1);
        engine.clear_vector_rescan(docs.id).unwrap();
        (state, docs, shadow)
    }

    /// A client's put of `chunks` for document 1 of `app.docs`, through the route.
    async fn the_client_puts(state: &SharedState, chunks: Vec<ChunkInput>) -> Value {
        let path = ("app".to_string(), "docs".to_string(), "1".to_string());
        let auth = Auth(kimmy_auth::Principal::superuser("test"));
        let Json(answer) =
            put_document_vectors(State(state.clone()), auth, Path(path), JsonBody(chunks))
                .await
                .unwrap();
        answer
    }

    /// What another request does between the read of a put and its write.
    #[derive(Clone, Copy, Debug)]
    enum InBetween {
        /// It puts the vectors of the document.
        Puts,
        /// It changes the text of the document and puts the vectors of the new version, as the worker does.
        ChangesAndPuts,
        /// It changes another field of the document and puts the vectors of the new version.
        ChangesTheRestAndPuts,
        /// It changes the text of documents 1 and 3, whose vectors are not made yet, and puts those of 2.
        ChangesTheOthersAndPuts,
        /// The vectors of a version of the document that has not come yet arrive, each time.
        PutsFromAbove,
        /// It deletes the document, and its vectors go with it.
        Deletes,
        /// Others put the vectors of the document each time.
        PutEachTime,
    }

    /// A hook that sets itself again.
    fn again_and_again(other: impl Fn() + 'static) -> Box<dyn FnOnce()> {
        Box::new(move || {
            other();
            AFTER_THE_PUTS_READ.with(|hook| *hook.borrow_mut() = Some(again_and_again(other)));
        })
    }

    /// Two puts of the vectors of one document at one time: the other one is stored between the read of the first and
    /// its write, so the first has the lower set. Of `app.docs`, embedded by the server where `embedded`, with documents
    /// 1 to 3, the vectors of 2 are written, or of all three where `bulk`. The other's are as the server's own where it
    /// embeds, and no mark is left from before the put. Returns the answer, and the text and the fingerprint of the text
    /// of each chunk that is held of 1, 2 and 3 then. **None passes for vectors of a text that it was not made for.**
    #[allow(clippy::type_complexity)]
    async fn a_put_that_another_goes_past(
        between: InBetween,
        bulk: bool,
        embedded: bool,
        of_none: bool,
    ) -> (Result<Value, ApiError>, [Vec<(String, Option<[u8; 16]>)>; 3]) {
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        let engine = std::sync::Arc::clone(&state.engine);
        engine.create_collection("app", "docs").unwrap();
        let ollama =
            ProviderConfig::Ollama { model: "none".into(), endpoint: "http://127.0.0.1:9".into() };
        let provider = if embedded { ollama } else { ProviderConfig::Byo {} };
        let config = VectorConfig { provider, ..config() };
        engine.configure_vectors("app", "docs", config.clone()).unwrap();
        let docs = engine.get_collection("app", "docs").unwrap();
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        for i in 1..=3i64 {
            engine.insert(&docs, bson::doc! { "_id": i, "text": "original text" }).unwrap();
        }
        let two = DocId::Int64(2);
        let (within, id, by) = (std::sync::Arc::clone(&engine), two.clone(), config.clone());
        let from_above = matches!(between, InBetween::PutsFromAbove);
        let another_puts = move |docs: &_, shadow: &_, above: bool| {
            let mut read = within.read_source(docs, &id, &[]).unwrap().expect("premise: held");
            if above {
                read.stamp = kimmy_core::Stamp { hlc: within.new_vector_set(), ..read.stamp };
            }
            let text = kimmy_storage::extract_text(read.document.as_ref().expect("live"), &by);
            let set = within.new_vector_set();
            let chunk = |n| ChunkInput { chunk: n, vector: vec![1.0, 0.0], text: "another".into() };
            let records = build_client_records_parts(
                &id,
                read.stamp,
                read.oldest,
                &read.lives,
                Some(by.fingerprint()),
                embedded.then(|| kimmy_storage::text_fingerprint(&text)),
                set,
                vec![chunk(0), chunk(1)],
            );
            assert_eq!(within.put_vectors(shadow, &id, &records).unwrap(), 2);
        };
        another_puts(&docs, &shadow, false);
        engine.clear_vector_rescan(docs.id).unwrap();
        let fired = std::rc::Rc::new(std::cell::Cell::new(0));
        let (seen, within) = (std::rc::Rc::clone(&fired), std::sync::Arc::clone(&engine));
        let (of, held_in) = (docs.clone(), shadow.clone());
        let each_time = matches!(between, InBetween::PutEachTime | InBetween::PutsFromAbove);
        AFTER_THE_PUTS_READ.with(|hook| {
            let other = move || {
                let change = |i: i64, text: &str| {
                    let changed = bson::doc! { "_id": i, "text": text, "n": 1 };
                    within.replace(&of, &DocId::Int64(i), changed, false).unwrap();
                };
                match between {
                    InBetween::ChangesAndPuts => change(2, "changed text"),
                    InBetween::ChangesTheRestAndPuts => change(2, "original text"),
                    InBetween::ChangesTheOthersAndPuts => {
                        [1, 3].into_iter().for_each(|i| change(i, "changed text"));
                    }
                    _ => {}
                }
                match between {
                    InBetween::Deletes => {
                        assert!(within.delete(&of, &DocId::Int64(2)).unwrap());
                        let gone = within
                            .delete_vectors_of_a_gone_document(&of, &held_in, &DocId::Int64(2))
                            .unwrap();
                        assert_eq!(gone, 2, "premise: its vectors go, and what ended them stays");
                    }
                    _ => another_puts(&of, &held_in, from_above),
                }
                seen.set(seen.get() + 1);
            };
            *hook.borrow_mut() =
                Some(if each_time { again_and_again(other) } else { Box::new(other) });
        });
        let auth = Auth(kimmy_auth::Principal::superuser("test"));
        let mine = || {
            let mine = ChunkInput { chunk: 0, vector: vec![0.0, 1.0], text: "the client's".into() };
            if of_none { vec![] } else { vec![mine] }
        };
        let answer = if bulk {
            let items = (1..=3).map(|i| BulkVectorItem { id: json!(i), chunks: mine() }).collect();
            let path = ("app".to_string(), "docs".to_string());
            put_vectors_bulk(State(state.clone()), auth, Path(path), JsonBody(items)).await
        } else {
            let path = ("app".to_string(), "docs".to_string(), "2".to_string());
            put_document_vectors(State(state.clone()), auth, Path(path), JsonBody(mine())).await
        };
        AFTER_THE_PUTS_READ.with(|hook| hook.borrow_mut().take());
        let times = match between {
            InBetween::PutEachTime => 1 + AGAIN_WITHOUT_THE_WRITER,
            _ => 1,
        };
        assert_eq!(
            fired.get(),
            times,
            "CLAIM ({between:?}): how often it is tried without the writer: once where it cannot help to try again"
        );
        let held = [1, 2, 3].map(|i| {
            let records = engine.get_vectors(&shadow, &DocId::Int64(i)).unwrap();
            records.into_iter().map(|r| (r.text, r.text_fp)).collect()
        });
        if embedded && !of_none && !from_above {
            // Document 2 always holds vectors here. Those of 1 and 3 are there after a batch.
            let read = engine.read_source(&docs, &two, &[]).unwrap().expect("premise: held");
            let document = read.document.as_ref().expect("premise: live");
            let version = kimmy_storage::source_version(read.stamp.hlc, document, &config);
            let judged = kimmy_core::Unstamped::ByVersion;
            let stale =
                engine.vectors_are_stale(&shadow, &two, version, config.fingerprint(), judged);
            assert_eq!(
                (stale.unwrap(), engine.vector_rescan(docs.id).unwrap().is_some()),
                (false, false),
                "CLAIM ({between:?}, bulk {bulk}): what is held of document 2 is current, and nothing is to be looked at"
            );
        }
        (answer.map(|Json(answer)| answer), held)
    }

    /// What is held of a document, as it is compared: who put each chunk, and the text it passes for a vector of.
    fn shown(held: &[(String, Option<[u8; 16]>)]) -> Vec<(&str, &str)> {
        let of = |fp: &Option<[u8; 16]>| match fp {
            None => "",
            Some(fp) if *fp == kimmy_storage::text_fingerprint("original text") => "original text",
            Some(fp) if *fp == kimmy_storage::text_fingerprint("changed text") => "changed text",
            Some(_) => "neither",
        };
        held.iter().map(|(by, fp)| (by.as_str(), of(fp))).collect()
    }

    /// **The document is there, so the put is not refused as if it were not.** It makes its set again and is the last
    /// of the two, whole: the other had two chunks.
    #[tokio::test]
    async fn a_put_that_another_goes_past_is_stored_after_it() {
        use InBetween::*;
        for between in [Puts, ChangesAndPuts, ChangesTheRestAndPuts, PutEachTime] {
            for (bulk, embedded) in [(false, false), (true, false), (false, true), (true, true)] {
                if embedded && matches!(between, ChangesAndPuts) {
                    // The next test.
                    continue;
                }
                let (answer, held) =
                    a_put_that_another_goes_past(between, bulk, embedded, false).await;
                let answer = answer.unwrap_or_else(|e| {
                    panic!("CLAIM ({between:?}, bulk {bulk}): it is stored: {:?} {e:?}", e.status)
                });
                let mine = vec![("the client's", if embedded { "original text" } else { "" })];
                let beside = if bulk { mine.clone() } else { vec![] };
                assert_eq!(
                    (answer["stored"].as_u64(), held.each_ref().map(|held| shown(held))),
                    (Some(if bulk { 3 } else { 1 }), [beside.clone(), mine, beside]),
                    "CLAIM ({between:?}, bulk {bulk}, embedded {embedded}): one whole set is held of each document"
                );
            }
        }
    }

    /// **Vectors of the old text never pass for vectors of the new one.** The put reads a document that the server
    /// embeds, its text changes, and the server's vectors of the new text are stored. They stand, and the put is
    /// answered as one that was stored before the change. Of a batch, the other documents are stored.
    #[tokio::test]
    async fn a_put_whose_text_changed_meanwhile_leaves_the_servers_vectors() {
        for of_none in [false, true] {
            for bulk in [false, true] {
                let (answer, held) =
                    a_put_that_another_goes_past(InBetween::ChangesAndPuts, bulk, true, of_none)
                        .await;
                let answer = answer.expect("CLAIM: it is no error");
                let beside = match (bulk, of_none) {
                    (true, false) => vec![("the client's", "original text")],
                    _ => vec![],
                };
                assert_eq!(
                    (answer["stored"].as_u64(), held.each_ref().map(|held| shown(held))),
                    (
                        Some(2 * beside.len() as u64),
                        [beside.clone(), vec![("another", "changed text"); 2], beside]
                    ),
                    "CLAIM (bulk {bulk}, of none {of_none}): the server's vectors of the new text stand"
                );
            }
        }
    }

    /// The same for the documents of a batch that nobody went past: the batch is made again for another one of them,
    /// and their text has changed since it was read.
    #[tokio::test]
    async fn a_batch_made_again_says_of_no_document_that_its_vectors_are_of_the_new_text() {
        let between = InBetween::ChangesTheOthersAndPuts;
        let (answer, held) = a_put_that_another_goes_past(between, true, true, false).await;
        assert_eq!(
            (answer.unwrap()["stored"].as_u64(), held.each_ref().map(|held| shown(held))),
            (Some(1), [vec![], vec![("the client's", "original text")], vec![]]),
            "CLAIM: the change of the text brings the server's vectors of 1 and 3, and the client's are not theirs"
        );
    }

    /// **Where the version has not come, trying again cannot help,** and the last time would hold the writer for it. The
    /// helper counts how often it is tried.
    #[tokio::test]
    async fn a_put_whose_document_has_not_come_is_refused_the_first_time() {
        for (bulk, embedded) in [(false, false), (true, false), (false, true), (true, true)] {
            let between = InBetween::PutsFromAbove;
            let (answer, held) = a_put_that_another_goes_past(between, bulk, embedded, false).await;
            let refused = answer.expect_err("CLAIM: it is refused");
            assert_eq!(
                (refused.status, refused.code.as_str(), held.each_ref().map(Vec::len)),
                (StatusCode::SERVICE_UNAVAILABLE, "document_not_here", [0, 2, 0]),
                "CLAIM (bulk {bulk}, embedded {embedded}): the set from above stands, and nothing of the put is stored"
            );
        }
    }

    #[tokio::test]
    async fn a_put_whose_document_is_deleted_meanwhile_says_that_it_is_gone() {
        for bulk in [false, true] {
            let (answer, held) =
                a_put_that_another_goes_past(InBetween::Deletes, bulk, false, false).await;
            let refused = answer.expect_err("CLAIM: nothing is stored for it");
            assert_eq!(
                (refused.status, held),
                (StatusCode::NOT_FOUND, [vec![], vec![], vec![]]),
                "CLAIM (bulk {bulk}): the answer is that of a document that is gone, and nothing is stored: {refused:?}"
            );
        }
    }

    /// The control of the test above: the document has not moved, so the client's set is current and the put leaves no
    /// mark. A put that always marked would cost a scan of the collection each time.
    #[tokio::test]
    async fn a_clients_put_of_a_current_set_leaves_no_mark() {
        let dir = tempfile::tempdir().unwrap();
        let (state, docs, shadow) = a_document_with_the_servers_vector(&dir);
        let marks = state.engine.vector_rescan_sequence().unwrap();
        let chunk = ChunkInput { chunk: 0, vector: vec![0.0, 1.0], text: "the client's".into() };
        let answer = the_client_puts(&state, vec![chunk]).await;
        assert_eq!(answer["stored"], 1, "premise: the client's set is stored: {answer}");
        let held: Vec<String> = state
            .engine
            .get_vectors(&shadow, &DocId::Int64(1))
            .unwrap()
            .into_iter()
            .map(|chunk| chunk.text)
            .collect();
        assert_eq!(held, ["the client's"], "premise: it replaces the server's");
        assert_eq!(
            state.engine.vector_rescan_sequence().unwrap(),
            marks,
            "CLAIM: no mark is stored"
        );
        assert_eq!(state.engine.vector_rescan(docs.id).unwrap(), None);
    }

    /// A put of no chunks takes the server's vector away, and in a collection the server embeds nothing but the mark
    /// brings it back.
    #[tokio::test]
    async fn a_clients_put_of_no_chunks_marks_the_collection() {
        let dir = tempfile::tempdir().unwrap();
        let (state, docs, shadow) = a_document_with_the_servers_vector(&dir);
        let answer = the_client_puts(&state, Vec::new()).await;
        assert_eq!(answer["stored"], 0, "premise: nothing is stored: {answer}");
        let held = state.engine.get_vectors(&shadow, &DocId::Int64(1)).unwrap();
        assert!(held.is_empty(), "premise: the server's vector is gone: {held:?}");
        assert_eq!(
            state.engine.vector_rescan(docs.id).unwrap().map(|(forced, _)| forced),
            Some(false),
            "CLAIM: the put marks the collection to be checked"
        );
    }

    #[tokio::test]
    async fn put_vectors_bulk_stores_validates_and_is_all_or_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        let docs = state.engine.create_collection("app", "docs").unwrap();
        let auth = || Auth(kimmy_auth::Principal::superuser("test"));
        let path = || ("app".to_string(), "docs".to_string());

        // Without vector configuration -> 400 even for an empty batch.
        let err =
            put_vectors_bulk(State(state.clone()), auth(), Path(path()), JsonBody(Vec::new()))
                .await
                .unwrap_err();
        assert_eq!(err.status, StatusCode::BAD_REQUEST);

        let cfg = VectorConfig {
            fields: vec!["body".into()],
            provider: ProviderConfig::Byo {},
            dim: 2,
            metric: Metric::Cosine,
            chunk: ChunkConfig::default(),
            document_prefix: None,
            query_prefix: None,
        };
        state.engine.configure_vectors("app", "docs", cfg).unwrap();
        let shadow = state.engine.vector_collection("app", "docs").unwrap().unwrap();

        // Empty batch returns {documents: 0, stored: 0}.
        let Json(empty_res) =
            put_vectors_bulk(State(state.clone()), auth(), Path(path()), JsonBody(Vec::new()))
                .await
                .unwrap();
        assert_eq!(empty_res, json!({ "documents": 0, "stored": 0 }));

        let oid = bson::oid::ObjectId::new();
        state.engine.insert(&docs, bson::doc! { "_id": "a", "body": "one" }).unwrap();
        state.engine.insert(&docs, bson::doc! { "_id": 2i64, "body": "two" }).unwrap();
        state.engine.insert(&docs, bson::doc! { "_id": oid, "body": "three" }).unwrap();
        state.engine.insert(&docs, bson::doc! { "_id": "deleted", "body": "gone" }).unwrap();
        assert!(state.engine.delete(&docs, &DocId::String("deleted".into())).unwrap());

        // Missing or tombstoned doc -> 404 all-or-nothing (nothing stored for "a").
        let err = put_vectors_bulk(
            State(state.clone()),
            auth(),
            Path(path()),
            JsonBody(vec![
                BulkVectorItem {
                    id: json!("a"),
                    chunks: vec![ChunkInput {
                        chunk: 0,
                        vector: vec![1.0, 0.0],
                        text: "a0".into(),
                    }],
                },
                BulkVectorItem {
                    id: json!("deleted"),
                    chunks: vec![ChunkInput {
                        chunk: 0,
                        vector: vec![0.0, 1.0],
                        text: "d0".into(),
                    }],
                },
            ]),
        )
        .await
        .unwrap_err();
        assert_eq!(err.status, StatusCode::NOT_FOUND);
        assert!(state.engine.get_vectors(&shadow, &DocId::String("a".into())).unwrap().is_empty());

        // Duplicate `_id` in batch -> 400.
        let err = put_vectors_bulk(
            State(state.clone()),
            auth(),
            Path(path()),
            JsonBody(vec![
                BulkVectorItem {
                    id: json!("a"),
                    chunks: vec![ChunkInput {
                        chunk: 0,
                        vector: vec![1.0, 0.0],
                        text: "a0".into(),
                    }],
                },
                BulkVectorItem {
                    id: json!("a"),
                    chunks: vec![ChunkInput {
                        chunk: 0,
                        vector: vec![0.0, 1.0],
                        text: "a1".into(),
                    }],
                },
            ]),
        )
        .await
        .unwrap_err();
        assert_eq!(err.status, StatusCode::BAD_REQUEST);

        // Wrong dim -> 400.
        let err = put_vectors_bulk(
            State(state.clone()),
            auth(),
            Path(path()),
            JsonBody(vec![BulkVectorItem {
                id: json!("a"),
                chunks: vec![ChunkInput {
                    chunk: 0,
                    vector: vec![1.0, 0.0, 0.0],
                    text: "bad".into(),
                }],
            }]),
        )
        .await
        .unwrap_err();
        assert_eq!(err.status, StatusCode::BAD_REQUEST);

        // Happy path: string `_id` (2 chunks), integer `_id` (0 chunks empty-set), Extended JSON ObjectId (1 chunk).
        let Json(ok) = put_vectors_bulk(
            State(state.clone()),
            auth(),
            Path(path()),
            JsonBody(vec![
                BulkVectorItem {
                    id: json!("a"),
                    chunks: vec![
                        ChunkInput { chunk: 0, vector: vec![1.0, 0.0], text: "a0".into() },
                        ChunkInput { chunk: 1, vector: vec![0.0, 1.0], text: "a1".into() },
                    ],
                },
                BulkVectorItem { id: json!(2), chunks: Vec::new() },
                BulkVectorItem {
                    id: json!({ "$oid": oid.to_hex() }),
                    chunks: vec![ChunkInput {
                        chunk: 0,
                        vector: vec![0.6, 0.8],
                        text: "oid0".into(),
                    }],
                },
            ]),
        )
        .await
        .unwrap();
        assert_eq!(ok, json!({ "documents": 3, "stored": 3 }));
        assert_eq!(state.engine.get_vectors(&shadow, &DocId::String("a".into())).unwrap().len(), 2);
        assert!(state.engine.get_vectors(&shadow, &DocId::Int64(2)).unwrap().is_empty());
        assert_eq!(state.engine.get_vectors(&shadow, &DocId::ObjectId(oid)).unwrap().len(), 1);
    }
}
