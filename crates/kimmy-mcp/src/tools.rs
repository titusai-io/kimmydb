//! The tool surface.
//!
//! Each tool is a thin adapter: take typed arguments, hand them to
//! [`kimmy_api::exec`] along with the caller's principal, render the result.
//! There is no authorization logic here — see the crate documentation for why
//! that is load-bearing rather than merely tidy.
//!
//! Tool *descriptions* are written for a reader that has never seen this
//! database. They are the only documentation an agent gets, so they say what a
//! tool is for and which other tool to reach for instead, not just what its
//! arguments are named.

use kimmy_api::error::{ErrorCode, Retry};
use kimmy_api::{ApiError, RequestLimits, SharedState, exec, schema, summaries, vectors};
use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{CallToolResult, Implementation, ServerCapabilities, ServerConfig};
use rmcp::service::RequestContext;
use rmcp::{ErrorData, RoleServer, tool, tool_router};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;

use crate::auth::{AnswerHold, principal};

#[derive(Clone)]
pub struct KimmyMcp {
    pub(crate) state: SharedState,
    /// The request deadline every tool call runs under, `server.request_timeout_secs`
    /// (ADR-099): the same number, and the same four scopes around the call, as a REST
    /// request has.
    pub(crate) limits: RequestLimits,
    pub(crate) tool_router: ToolRouter<Self>,
}

impl KimmyMcp {
    pub fn new(state: SharedState, limits: RequestLimits) -> Self {
        Self { state, limits, tool_router: Self::tool_router() }
    }

    pub(crate) fn server_info() -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().enable_resources().build())
            .with_server_info(Implementation::new("kimmydb", env!("CARGO_PKG_VERSION")))
            .with_instructions(
                "KimmyDB is a document database with vector and hybrid search. \
                 Documents are schemaless BSON, queried with a MongoDB-style filter \
                 language.\n\n\
                 Start with `list_databases`, then `list_collections`, then \
                 `describe_collection` — the last one samples documents and reports the \
                 field paths, their types, and how often each appears. Guessing field \
                 names without it is the usual cause of an empty result.\n\n\
                 Use `find` for exact and range conditions, `vector_search` for \
                 meaning-based retrieval, and `hybrid_search` when the query has both \
                 (a specific term plus a general intent).\n\n\
                 Tools you are not authorized for still appear in this list; calling one \
                 returns an authorization error rather than being hidden. Reading needs \
                 the `read` action, writing `write`, searching `search`, and creating a \
                 collection or an index `ddl` — if `create_collection` is refused, ask an \
                 operator for `ddl` rather than retrying.",
            )
    }
}

// ---------------------------------------------------------------------------
// Argument types
//
// Defined here rather than reused from the HTTP layer because a tool schema is
// a contract an agent reads: every field carries a doc comment, and that
// comment becomes the description the model sees.
//
// Every one of them refuses an argument it does not define, as the HTTP
// request bodies do (ADR-121). rmcp deserializes arguments with serde and
// hands a failure back as the tool's error result with serde's text intact,
// so a misspelt `limt` is reported by name instead of being dropped — the
// same self-correction a rejected filter gets — and schemars turns the
// attribute into `additionalProperties: false`, so the schema the model reads
// says so too. `HybridSearchArgs` spells its search fields out rather than
// flattening `SearchArgs`, because serde cannot refuse unknown fields across
// a flatten.
//
// Every `Option<T>` field among them also carries
// `deserialize_with = "kimmy_api::json::non_null_field"` (ADR-128): an
// explicit `null` is refused rather than read the same as the argument being
// left out, so `{"filter": null, "multi": true}` cannot reach `delete` or
// `update` through this transport any more than it can through the REST
// body. A new optional field here needs the same attribute — the acceptance
// suite in `tests/mcp.rs` drives every field this comment claims and fails
// if one is missing, but only for a field the test table already knows
// about, so add the field there too.
// ---------------------------------------------------------------------------

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DatabaseArgs {
    /// Database name.
    pub database: String,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DescribeArgs {
    /// Database name.
    pub database: String,
    /// Collection name.
    pub collection: String,
    /// How many documents to sample. Defaults to 100.
    #[schemars(required)]
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "kimmy_api::json::non_null_field"
    )]
    pub sample: Option<usize>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SummaryStatusArgs {
    /// Database name.
    pub database: String,
    /// Source collection name (without the `.__summaries` suffix).
    pub collection: String,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FindArgs {
    /// Database name.
    pub database: String,
    /// Collection name.
    pub collection: String,
    /// MongoDB-style query filter, for example
    /// `{"status": "open", "total": {"$gt": 100}}`. Omit to match everything.
    #[schemars(required)]
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "kimmy_api::json::non_null_field"
    )]
    pub filter: Option<Value>,
    /// Sort specification, for example `{"created_at": -1}`.
    #[schemars(required)]
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "kimmy_api::json::non_null_field"
    )]
    pub sort: Option<Value>,
    /// Fields to return, for example `{"name": 1, "total": 1}`. Returning only
    /// what you need keeps large documents from crowding out the rest of the
    /// answer.
    #[schemars(required)]
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "kimmy_api::json::non_null_field"
    )]
    pub projection: Option<Value>,
    /// Maximum documents to return. Defaults to 100 and is clamped to 10,000
    /// rather than refused: a larger value succeeds and answers with 10,000
    /// documents at most.
    #[schemars(required)]
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "kimmy_api::json::non_null_field"
    )]
    pub limit: Option<usize>,
    /// Documents to skip, for paging. With a sort other than `{"_id": 1}`,
    /// `skip + limit` may not exceed 10,000.
    #[schemars(required)]
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "kimmy_api::json::non_null_field"
    )]
    pub skip: Option<usize>,
    /// Also report whether an index was used and how many documents were
    /// examined. Useful when a query is slow.
    #[serde(default)]
    pub explain: bool,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CountArgs {
    /// Database name.
    pub database: String,
    /// Collection name.
    pub collection: String,
    /// MongoDB-style query filter. Omit to count the whole collection.
    #[schemars(required)]
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "kimmy_api::json::non_null_field"
    )]
    pub filter: Option<Value>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AggregateArgs {
    /// Database name.
    pub database: String,
    /// Collection the pipeline reads from.
    pub collection: String,
    /// The pipeline: an array of stage documents, applied in order.
    pub pipeline: Value,
    /// Plan the pipeline and answer with the plan only: nothing runs and no
    /// documents come back.
    #[serde(default)]
    pub explain: bool,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SearchArgs {
    /// Database name.
    pub database: String,
    /// Collection name.
    pub collection: String,
    /// Text to search for. The server embeds it, so this requires the
    /// collection to use a server-side embedding provider.
    #[schemars(required)]
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "kimmy_api::json::non_null_field"
    )]
    pub query: Option<String>,
    /// A pre-computed query vector. Required when the collection's provider is
    /// `byo`, which supplies its own vectors.
    #[schemars(required)]
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "kimmy_api::json::non_null_field"
    )]
    pub vector: Option<Vec<f32>>,
    /// Restrict results to documents matching this filter, so semantic search
    /// composes with ordinary conditions.
    #[schemars(required)]
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "kimmy_api::json::non_null_field"
    )]
    pub filter: Option<Value>,
    /// How many results to return. Defaults to 10 and is clamped to `[1, 1000]`
    /// rather than refused: `0` is read as `1`, and a larger value succeeds and
    /// answers with 1000 hits at most.
    #[schemars(required)]
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "kimmy_api::json::non_null_field"
    )]
    pub k: Option<usize>,
}

/// How much each half of a hybrid search counts when the two rankings are
/// fused. Only the ratio matters. Omitting either weight falls back to the
/// server's default fusion weights (`dense: 0.85`, `lexical: 0.15`).
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FusionWeightsArgs {
    /// Weight of the dense (vector) rank. At least 0; defaults to 0.85.
    #[serde(default = "default_dense_weight")]
    pub dense: f64,
    /// Weight of the lexical (BM25 keyword) rank. At least 0; defaults to 0.15.
    /// Zero switches the keyword half off.
    #[serde(default = "default_lexical_weight")]
    pub lexical: f64,
}

fn default_dense_weight() -> f64 {
    vectors::DEFAULT_DENSE_WEIGHT
}

fn default_lexical_weight() -> f64 {
    vectors::DEFAULT_LEXICAL_WEIGHT
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HybridSearchArgs {
    /// Database name.
    pub database: String,
    /// Collection name.
    pub collection: String,
    /// Text to search for. The server embeds it, and the keyword half needs
    /// the words, so this is required in practice.
    #[schemars(required)]
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "kimmy_api::json::non_null_field"
    )]
    pub query: Option<String>,
    /// A pre-computed query vector, for a collection whose provider is `byo`.
    #[schemars(required)]
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "kimmy_api::json::non_null_field"
    )]
    pub vector: Option<Vec<f32>>,
    /// Restrict results to documents matching this filter.
    #[schemars(required)]
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "kimmy_api::json::non_null_field"
    )]
    pub filter: Option<Value>,
    /// How many results to return. Defaults to 10 and is clamped to `[1, 1000]`
    /// rather than refused: `0` is read as `1`, and a larger value succeeds and
    /// answers with 1000 hits at most.
    #[schemars(required)]
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "kimmy_api::json::non_null_field"
    )]
    pub k: Option<usize>,
    /// How much each half counts in fusion: the score is
    /// `dense / (60 + rank_dense) + lexical / (60 + rank_lexical)`. Each at
    /// least 0, not both zero. Defaults to `{"dense": 0.85, "lexical": 0.15}`.
    #[schemars(required)]
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "kimmy_api::json::non_null_field"
    )]
    pub weights: Option<FusionWeightsArgs>,
    /// How many distinct query terms a chunk must contain to count as keyword
    /// evidence at all (at least 1; defaults to 1). The keyword half ranks by
    /// Okapi BM25; raising this to `2` restricts lexical evidence to chunks
    /// sharing multiple distinct query terms. A document this removes from the
    /// keyword half keeps its vector-search contribution.
    #[schemars(required)]
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "kimmy_api::json::non_null_field"
    )]
    pub min_overlap: Option<usize>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InsertArgs {
    /// Database name.
    pub database: String,
    /// Collection name.
    pub collection: String,
    /// The document to insert. An `_id` is generated if you omit one.
    pub document: Value,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BulkInsertArgs {
    /// Database name.
    pub database: String,
    /// Collection name.
    pub collection: String,
    /// The documents to insert. An `_id` is generated for any that omit one.
    pub documents: Vec<Value>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UpdateArgs {
    /// Database name.
    pub database: String,
    /// Collection name.
    pub collection: String,
    /// Which documents to update. **Omitting this matches every document in
    /// the collection**, so pass one unless that is genuinely what you want.
    #[schemars(required)]
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "kimmy_api::json::non_null_field"
    )]
    pub filter: Option<Value>,
    /// Update operators, for example `{"$set": {"status": "closed"}}`, or an
    /// array of pipeline stages that compute the new document from the old
    /// one, for example `[{"$set": {"total": {"$add": ["$a", "$b"]}}}]`. Only
    /// `$set`/`$addFields`, `$unset`/`$project` and `$replaceWith`/
    /// `$replaceRoot` stages are allowed, and `arrayFilters` cannot be used.
    pub update: Value,
    /// Update every match rather than only the first.
    #[serde(default)]
    pub multi: bool,
    /// Filters for the `$[<identifier>]` segments in update paths, one
    /// document per identifier, for example `[{"line.sku": "b"}]` with
    /// `{"$set": {"items.$[line].shipped": true}}`. `$[]` addresses every
    /// element and needs no filter.
    #[serde(default, rename = "arrayFilters")]
    pub array_filters: Vec<Value>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DeleteArgs {
    /// Database name.
    pub database: String,
    /// Collection name.
    pub collection: String,
    /// Which documents to delete. **Omitting this matches every document in
    /// the collection.**
    #[schemars(required)]
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "kimmy_api::json::non_null_field"
    )]
    pub filter: Option<Value>,
    /// Delete every match rather than only the first.
    #[serde(default)]
    pub multi: bool,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CreateCollectionArgs {
    /// Database name. Created if it does not exist.
    pub database: String,
    /// Name for the new collection.
    pub name: String,
    /// When true, creates an append-only collection (defaults merge policy to `document`).
    #[serde(default)]
    pub append_only: bool,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct IndexFieldArgs {
    /// Dotted field path, for example `customer.id`.
    pub path: String,
    /// Index this field in descending order.
    #[serde(default)]
    pub descending: bool,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CreateIndexArgs {
    /// Database name.
    pub database: String,
    /// Collection name.
    pub collection: String,
    /// Fields to index, in order. Order matters: a compound index can answer a
    /// query on a leading prefix of its fields, not on an arbitrary subset.
    pub fields: Vec<IndexFieldArgs>,
    /// Reject documents that duplicate an existing key.
    #[serde(default)]
    pub unique: bool,
    /// Optional index name. Derived from the fields when omitted.
    #[schemars(required)]
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "kimmy_api::json::non_null_field"
    )]
    pub name: Option<String>,
}

// ---------------------------------------------------------------------------
// Tools
// ---------------------------------------------------------------------------

#[tool_router(router = tool_router)]
impl KimmyMcp {
    /// List the databases on this node.
    #[tool(description = "List the databases this node holds. Only databases you are \
                       authorized to read are returned.")]
    async fn list_databases(
        &self,
        ctx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let auth = principal(&ctx)?;
        render(
            &self.state,
            exec::list_databases(&self.state, &auth).map(|value| {
                omit_internal(value, "databases", crate::resources::is_internal_database)
            }),
        )
    }

    /// List collections in a database.
    #[tool(description = "List the collections in a database. Only collections you are \
                       authorized to read are returned. KimmyDB's own internals -- the \
                       `.__vectors` shadow collections that back vector search -- are \
                       omitted; describe_collection reports whether a collection has \
                       vectors, and the shadow is still reachable by name if you must.")]
    async fn list_collections(
        &self,
        Parameters(args): Parameters<DatabaseArgs>,
        ctx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let auth = principal(&ctx)?;
        render(
            &self.state,
            exec::list_collections(&self.state, &auth, &args.database).map(|value| {
                omit_internal(value, "collections", crate::resources::is_internal_collection)
            }),
        )
    }

    /// Sampled schema of a collection.
    #[tool(description = "Infer a collection's shape by sampling documents: the field \
                       paths that occur, the types found at each, how often each \
                       appears, and an example value. Also reports the indexes and any \
                       vector configuration. Call this before writing a filter — this \
                       database is schemaless, so field names cannot be guessed. \
                       Presence is a fraction of the sample, not a guarantee: a field \
                       missing from the sample may still exist.")]
    async fn describe_collection(
        &self,
        Parameters(args): Parameters<DescribeArgs>,
        ctx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let auth = principal(&ctx)?;
        render(
            &self.state,
            schema::describe_collection(
                &self.state,
                &auth,
                &args.database,
                &args.collection,
                args.sample,
                true,
                schema::Surface::Mcp,
            ),
        )
    }

    /// Inspect a collection's LLM-maintained summary shadow status.
    #[tool(description = "Return the status of a collection's LLM-maintained summary shadow \
                       ({collection}.__summaries): whether summaries are enabled, the shadow \
                       collection name, active config fingerprint, whether this member owns \
                       compaction, whether the majority-visibility spend guard is currently \
                       blocking outbound LLM calls, and counts of materialized groups by \
                       status (total, current, stale, error). Requires read access on the \
                       source collection. To read the summaries themselves, query \
                       {collection}.__summaries with find, count, aggregate, vector_search, \
                       or hybrid_search.")]
    async fn get_summary_status(
        &self,
        Parameters(args): Parameters<SummaryStatusArgs>,
        ctx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let auth = principal(&ctx)?;
        render(
            &self.state,
            summaries::summary_status(&self.state, &auth, &args.database, &args.collection),
        )
    }

    /// Query documents.
    #[tool(description = "Find documents matching a filter. Supports the MongoDB-style \
                       operators $eq $ne $gt $gte $lt $lte $in $nin $exists $type $regex \
                       $all $size $elemMatch $and $or $not $nor, and $expr for an \
                       aggregation expression over the document, e.g. \
                       {\"$expr\": {\"$gt\": [\"$spent\", \"$budget\"]}} to compare two \
                       fields. Use this for exact and range conditions; use \
                       vector_search when the question is about meaning rather than a \
                       value.")]
    async fn find(
        &self,
        Parameters(args): Parameters<FindArgs>,
        ctx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let auth = principal(&ctx)?;
        let params = exec::FindParams {
            filter: args.filter,
            sort: args.sort,
            projection: args.projection,
            limit: args.limit,
            skip: args.skip,
            explain: args.explain,
            // Not offered to an agent. A cursor exists to walk a whole
            // collection cheaply, and walking one into a context window is
            // the thing these tool descriptions already steer away from —
            // `limit` and a narrower filter are the right answers here.
            cursor: None,
            stamps: false,
            covers: None,
        };
        let (db, coll) = (&args.database, &args.collection);
        // A connection with much that is not sent waits before the work, as over REST. Where there
        // is no room for a large answer the find is made as a small one, and made again in its turn
        // if it is more than that. It is authorized once for both.
        let client = crate::auth::client(&ctx);
        let room = kimmy_api::room_to_send(&self.state, client).await;
        let find = match exec::prepare_value_find(&self.state, &auth, db, coll, params) {
            Ok(find) => find,
            Err(refused) => return render(&self.state, Err(refused)),
        };
        if !room.for_large() {
            match find.small(written).await.transpose() {
                None => {}
                Some(Ok(answer)) if !is_small(&answer, &ctx.id) => {}
                Some(answer) => {
                    AnswerHold::keep_room(&ctx, room);
                    return render(&self.state, answer);
                }
            }
        }
        let room = if room.for_large() {
            room
        } else {
            drop(room);
            kimmy_api::room_for_large(&self.state, client).await
        };
        AnswerHold::keep_room(&ctx, room);
        let answer = find.held(written);
        // What the documents take, and what is made of them, is held until the answer has been
        // sent.
        let answer = answer.map(|(answer, lease)| {
            AnswerHold::keep(&ctx, lease);
            answer
        });
        render(&self.state, answer)
    }

    /// Count matching documents.
    #[tool(description = "Count the documents matching a filter, without returning them. \
                       Prefer this over find when you only need the number — it does \
                       not spend context on documents you will discard.")]
    async fn count(
        &self,
        Parameters(args): Parameters<CountArgs>,
        ctx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let auth = principal(&ctx)?;
        let params = exec::FindParams { filter: args.filter, ..Default::default() };
        render(
            &self.state,
            exec::count(&self.state, &auth, &args.database, &args.collection, params),
        )
    }

    /// Group, reshape and summarise.
    #[tool(description = "Run an aggregation pipeline: an array of stages applied in order. \
                       Use this instead of find when you need totals, averages, counts \
                       per group, or documents joined from another collection — it does \
                       the work in the database rather than returning rows for you to \
                       reduce. Stages: $match (filter, put it first so later stages see \
                       less), $group (with $sum, $avg, $min, $max, $first, $last, $push, \
                       $addToSet, $count, $stdDevPop, $stdDevSamp, $top, $bottom, \
                       $topN, $bottomN, $firstN, $lastN, $maxN, $minN, $mergeObjects), \
                       $unwind, $project, $sort, $skip, $limit, $count, \
                       $lookup (join; you need read access to the joined collection too), \
                       $facet (several sub-pipelines over one input, answered as one \
                       document of arrays), $bucket and $bucketAuto (histograms), \
                       $sortByCount, $sample (size N, random), $redact (per-document and \
                       per-embedded-document access control with $$KEEP, $$PRUNE, $$DESCEND), \
                       $unionWith (append another collection, optionally through a \
                       pipeline; you need read access to it), $replaceWith and $unset, \
                       $graphLookup (walk a collection link by link; maxDepth is required, \
                       restrictSearchWithMatch narrows the collection it reads whole; you \
                       need read access to it), $setWindowFields (running totals, moving \
                       averages, ranks and shifts over sorted partitions), $densify (fill \
                       gaps in a number or date field) and $fill (fill null or missing \
                       values), and $vectorSearch (semantic search as the \
                       first stage, with query or vector, k, per_document, filter; needs \
                       read access), and the last-stage writes $merge (into a collection \
                       by _id: whenMatched replace, merge or keepExisting, whenNotMatched \
                       insert or discard; needs write access to the target, and ddl to \
                       create it) and $out (into a new or empty collection). A \
                       pipeline ending in one of them writes, in chunks and not atomically, and answers with counts \
                       instead of documents; it may not write a collection it reads. \
                       Field references are written \"$field\"; computed expressions \
                       ($add, $concat, $cond, $size, $filter, $map and the rest) work \
                       anywhere a value is derived. A pipeline that would hold more \
                       memory than a request may is refused, naming the stage: add an \
                       earlier $match. \
                       Pass explain: true to see the plan instead: how the leading $match \
                       will be read (index or scan) and what each later stage does, with \
                       no documents and nothing run.")]
    async fn aggregate(
        &self,
        Parameters(args): Parameters<AggregateArgs>,
        ctx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let auth = principal(&ctx)?;
        if args.explain {
            return render(
                &self.state,
                kimmy_api::explain::aggregate_explain(
                    &self.state,
                    &auth,
                    &args.database,
                    &args.collection,
                    args.pipeline,
                ),
            );
        }
        let answer = exec::aggregate_value_held(
            &self.state,
            &auth,
            &args.database,
            &args.collection,
            args.pipeline,
            written,
        )
        .await;
        render(
            &self.state,
            answer.map(|(value, lease)| {
                AnswerHold::keep(&ctx, lease);
                value
            }),
        )
    }

    /// Semantic search.
    #[tool(description = "Search a collection by meaning rather than by matching values. \
                       Requires the collection to have vector embeddings configured; \
                       describe_collection reports whether it does. Returns matching \
                       chunks with their source document id and a similarity score. \
                       Pass a filter to combine semantic ranking with ordinary \
                       conditions.")]
    async fn vector_search(
        &self,
        Parameters(args): Parameters<SearchArgs>,
        ctx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let auth = principal(&ctx)?;
        let (db, coll, request) = search_request(args);
        render(
            &self.state,
            vectors::run_vector_search(&self.state, &auth, &db, &coll, &request).await,
        )
    }

    /// Combined semantic and keyword search.
    #[tool(description = "Search by meaning and by keyword at once, fusing the two \
                       rankings. Use this when the query contains a specific term that \
                       must appear — a product code, a name, an error string — as well \
                       as a general intent; pure vector search can rank an exact term \
                       below a paraphrase. Requires `query` text, since the keyword \
                       half scores with Okapi BM25 over stored chunk text. Scores are \
                       weighted rank-fusion values (small numbers, around 0.01–0.02), \
                       not similarities: they order the results and are not comparable \
                       with vector_search scores, so do not threshold them. `weights` \
                       (defaults to `{dense: 0.85, lexical: 0.15}`) and `min_overlap` \
                       (defaults to 1) tune the fusion; setting `min_overlap` to 2 \
                       requires chunks to match multiple distinct query terms to enter \
                       the lexical ranking.")]
    async fn hybrid_search(
        &self,
        Parameters(args): Parameters<HybridSearchArgs>,
        ctx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let auth = principal(&ctx)?;
        let (db, coll, mut request) = search_request(SearchArgs {
            database: args.database,
            collection: args.collection,
            query: args.query,
            vector: args.vector,
            filter: args.filter,
            k: args.k,
        });
        request.weights =
            args.weights.map(|w| vectors::FusionWeights { dense: w.dense, lexical: w.lexical });
        request.min_overlap = args.min_overlap;
        render(
            &self.state,
            vectors::run_hybrid_search(&self.state, &auth, &db, &coll, &request).await,
        )
    }

    /// Insert a document.
    #[tool(description = "Insert one document into a collection.")]
    async fn insert(
        &self,
        Parameters(args): Parameters<InsertArgs>,
        ctx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let auth = principal(&ctx)?;
        render(
            &self.state,
            exec::insert(&self.state, &auth, &args.database, &args.collection, args.document),
        )
    }

    /// Insert many documents at once.
    #[tool(description = "Insert many documents into a collection in one durable commit. \
                       All of them are written or none are: if any document is rejected \
                       the whole batch fails and the error names its position. At most \
                       1000 documents.")]
    async fn insert_many(
        &self,
        Parameters(args): Parameters<BulkInsertArgs>,
        ctx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let auth = principal(&ctx)?;
        render(
            &self.state,
            exec::insert_many(&self.state, &auth, &args.database, &args.collection, args.documents),
        )
    }

    /// Update documents.
    #[tool(description = "Apply update operators ($set, $unset, $inc, $mul, $bit, $min, $max, \
                       $rename, $currentDate, $push, $pull, $pullAll, $addToSet, $pop) to \
                       documents matching a filter. Only the first match is updated \
                       unless `multi` is true. A path may address array elements: \
                       `items.$[].qty` for every element, or `items.$[line].qty` for \
                       the elements an `arrayFilters` entry such as \
                       `{\"line.sku\": \"b\"}` selects. `update` may instead be an array \
                       of stages (`$set`, `$unset`, `$project`, `$replaceWith`) that \
                       compute the new document from the old one.")]
    async fn update(
        &self,
        Parameters(args): Parameters<UpdateArgs>,
        ctx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let auth = principal(&ctx)?;
        // `explain` is not surfaced to an agent: `find` already offers it for
        // working out whether an index applies, and a write is not the place
        // to go looking.
        let params = exec::WriteParams {
            filter: args.filter,
            multi: args.multi,
            explain: false,
            if_stamp: None,
            array_filters: args.array_filters,
        };
        render(
            &self.state,
            exec::update_owned(
                &self.state,
                &auth,
                &args.database,
                &args.collection,
                args.update,
                params,
            )
            .await,
        )
    }

    /// Delete documents.
    #[tool(description = "Delete documents matching a filter. Only the first match is \
                       deleted unless `multi` is true. Deletes are not reversible.")]
    async fn delete(
        &self,
        Parameters(args): Parameters<DeleteArgs>,
        ctx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let auth = principal(&ctx)?;
        let params = exec::WriteParams {
            filter: args.filter,
            multi: args.multi,
            explain: false,
            if_stamp: None,
            array_filters: Vec::new(),
        };
        render(
            &self.state,
            exec::delete(&self.state, &auth, &args.database, &args.collection, params),
        )
    }

    /// Create a collection.
    #[tool(description = "Create a collection, and its database if that does not exist \
                       yet. Call this before inserting: writing to a collection that \
                       does not exist fails rather than creating it. Needs the `ddl` \
                       action on the collection's name; `write` alone is not enough.")]
    async fn create_collection(
        &self,
        Parameters(args): Parameters<CreateCollectionArgs>,
        ctx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let auth = principal(&ctx)?;
        let result = if args.append_only {
            exec::create_collection_with_options(
                &self.state,
                &auth,
                &args.database,
                &args.name,
                None,
                kimmy_core::MergePolicy::Document,
                true,
            )
        } else {
            exec::create_collection(&self.state, &auth, &args.database, &args.name)
        };
        render(&self.state, result)
    }

    /// Create a secondary index.
    #[tool(description = "Create a secondary index. Building one blocks until existing \
                       documents are indexed, so it is not free on a large collection. \
                       Check `find` with explain first: a query that already reports \
                       strategy \"index\" does not need another one. Needs the `ddl` \
                       action on the collection.")]
    async fn create_index(
        &self,
        Parameters(args): Parameters<CreateIndexArgs>,
        ctx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let auth = principal(&ctx)?;
        let spec = exec::IndexSpec {
            fields: args
                .fields
                .into_iter()
                .map(|f| exec::IndexFieldSpec { path: f.path, descending: f.descending })
                .collect(),
            unique: args.unique,
            name: args.name,
            // `coordinated` needs clustering and is refused until M4, so there
            // is nothing for an agent to choose between yet.
            enforcement: None,
            // Deliberately not exposed. A TTL index arms a background pass
            // that *deletes documents*, and this tool is described to an agent
            // as a query-performance aid — an agent reaching for an index to
            // make a query faster must not be able to schedule data loss as a
            // side effect. Creating one stays an administrative act over HTTP.
            expire_after_seconds: None,
            // Same reasoning as the TTL option above: a partial index changes
            // which documents a unique constraint covers, which is an
            // administrative decision rather than a query-tuning one.
            partial_filter_expression: None,
        };
        render(
            &self.state,
            exec::create_index_confirmed(
                &self.state,
                &auth,
                &args.database,
                &args.collection,
                spec,
            )
            .await,
        )
    }
}

// ---------------------------------------------------------------------------
// Result rendering
// ---------------------------------------------------------------------------

fn search_request(args: SearchArgs) -> (String, String, vectors::SearchRequest) {
    let request = vectors::SearchRequest {
        query: args.query,
        vector: args.vector,
        filter: args.filter,
        k: args.k,
        per_document: None,
        weights: None,
        min_overlap: None,
    };
    (args.database, args.collection, request)
}

/// Turn an operation's outcome into a tool result.
///
/// Structured content carries the JSON; the text block carries the same thing
/// serialized, because not every client renders structured content and an
/// answer no client shows is not an answer.
/// Drop KimmyDB's own internals from a listing (ADR-092).
///
/// A listing is an invitation: an agent that sees `orders.__vectors` next to
/// `orders` will open it, and find a collection of float arrays that says
/// nothing the source does not, at a great cost in context. Resources have
/// omitted these since ADR-027 for the same reason; this applies the same
/// default to the two listing tools. It is a default, not a control -- the
/// access decision is unchanged, and `find`, `count` and `describe_collection`
/// reach an internal by name exactly as before.
fn omit_internal(mut value: Value, key: &str, is_internal: fn(&str) -> bool) -> Value {
    if let Some(names) = value.get_mut(key).and_then(Value::as_array_mut) {
        names.retain(|name| name.as_str().is_none_or(|n| !is_internal(n)));
    }
    value
}

/// Render a tool's outcome.
///
/// A failure whose retry class is `verify` is not a JSON-RPC error but a tool
/// result with `isError` set. The write may have happened, and the one safe
/// next step, reading it back, is the model's to take: the MCP specification
/// reports a tool's execution errors in its result so that the model sees them
/// and can act, where a protocol error goes to the client and often stops
/// there. So is one that ran out of time (`ErrorCode::Timeout`: the deadline, a write that
/// could not take the writer): the REST `503` envelope in `structuredContent`, class
/// `wait`. Every other failure stays a protocol error, carrying its code and class in
/// `data`.
pub(crate) fn render(
    state: &SharedState,
    result: Result<Value, ApiError>,
) -> Result<CallToolResult, ErrorData> {
    // The one place an MCP refusal is counted (`kimmy_api_refused_total{code}`): a tool call refused with a
    // counted code leaves here as a tool result or a protocol error, and either way it is counted once. The
    // middleware never counts it, because an MCP refusal is a JSON-RPC error inside an HTTP `200`.
    if let Err(e) = &result {
        state.metrics.record_refused(e.code);
    }
    shape(result)
}

/// [`render`] without the count: the shape of a tool's outcome alone.
fn shape(result: Result<Value, ApiError>) -> Result<CallToolResult, ErrorData> {
    match result {
        Ok(value) => Ok(ok(value)),
        Err(e) if e.retry() == Retry::Verify => Ok(unknown(e)),
        Err(e) if e.code == ErrorCode::Timeout => Ok(timed_out(e)),
        Err(e) => Err(error(e)),
    }
}

/// Run a tool call under the request deadline (ADR-099), and answer a call still
/// pending at it as [`timed_out`] does.
///
/// Called from the handler, inside the task rmcp runs it in: the deadline's scopes are
/// task-locals, and rmcp runs a tool in its service loop's task, not in the HTTP
/// handler's, so a layer around `/mcp` would not reach them. See
/// [`kimmy_api::limits::within_request_deadline`] for what they are.
///
/// `left` is what the request body left of the configured time; the call and its wait for
/// the storage writer are bounded by it, and the answer names the configured number.
pub(crate) async fn within_deadline(
    limits: RequestLimits,
    left: std::time::Duration,
    call: impl std::future::Future<Output = Result<rmcp::model::CallToolResponse, ErrorData>>,
) -> Result<rmcp::model::CallToolResponse, ErrorData> {
    match kimmy_api::limits::within_request_deadline_of(limits.request_timeout, left, call).await {
        Ok(result) => result,
        Err(_elapsed) => Ok(timed_out(ApiError::timeout(limits.request_timeout)).into()),
    }
}

/// A call that ran out of time, as a tool result the model reads, with the code, class
/// and wording REST gives the same condition (the `503 timeout` envelope: ADR-099, and
/// ADR-151 for a write that could not take the writer). The model sees it and can act:
/// the class is `wait`. It says no more than REST does about what was done.
fn timed_out(e: ApiError) -> CallToolResult {
    let envelope = envelope(&e);
    let text = format!("{} ({}, retry: {})", e.message, e.code.as_str(), e.retry().as_str());
    let mut result = CallToolResult::error(vec![rmcp::model::ContentBlock::text(text)]);
    result.structured_content = Some(envelope);
    result
}

/// A write whose outcome is not known, as a tool result the model reads.
fn unknown(e: ApiError) -> CallToolResult {
    let envelope = envelope(&e);
    let text = format!(
        "{} ({}, retry: {}). Do not repeat this write until you have read the target back \
         and found that it was not applied.",
        e.message,
        e.code.as_str(),
        e.retry().as_str(),
    );
    let mut result = CallToolResult::error(vec![rmcp::model::ContentBlock::text(text)]);
    result.structured_content = Some(envelope);
    result
}

/// The REST error envelope (ADR-057), so an MCP caller reads the same code,
/// message and retry class a REST caller does.
fn envelope(e: &ApiError) -> Value {
    let mut body = serde_json::json!({
        "error": e.code.as_str(),
        "message": e.message,
        "retry": e.retry().as_str(),
    });
    // REST sends this as a `Retry-After` header, which MCP has no place for.
    if let Some(secs) = e.retry_after_secs {
        body["retry_after_secs"] = secs.into();
    }
    // The fields a REST envelope carries beside those three, such as what a
    // `partially_applied` request had applied (ADR-192), at the same level.
    if let (Value::Object(fields), Some(extra)) = (&mut body, &e.extra) {
        for (key, value) in extra.iter() {
            fields.entry(key.clone()).or_insert_with(|| value.clone());
        }
    }
    body
}

/// The most levels of a result that is printed with a line for each value.
const PRETTY_LEVELS: usize = 32;

/// Whether `value` is nested deeper than `levels`.
fn deeper_than(value: &Value, levels: usize) -> bool {
    let inside = |v: &Value| deeper_than(v, levels - 1);
    match value {
        Value::Array(items) => levels == 0 || items.iter().any(inside),
        Value::Object(fields) => levels == 0 || fields.values().any(inside),
        _ => false,
    }
}

pub(crate) fn ok(value: Value) -> CallToolResult {
    // A line begins with two spaces for each level it is in, so an array of many numbers 250
    // levels down would be a hundred times its size.
    let pretty =
        (!deeper_than(&value, PRETTY_LEVELS)).then(|| serde_json::to_string_pretty(&value));
    let text = pretty.and_then(Result::ok).unwrap_or_else(|| value.to_string());
    let mut result = CallToolResult::success(vec![rmcp::model::ContentBlock::text(text)]);
    result.structured_content = Some(value);
    result
}

/// The bytes that are made of `doc`, a document of the answer of `aggregate`, to send it: its part
/// of the text [`ok`] makes, and of the response, which holds the answer as structured content and
/// that text once more, as JSON inside of JSON. All three are alive when the response has been
/// written. What stands around the documents, some two hundred bytes, is not counted.
///
/// Counted by writing it, so that a character is as long as it gets: a control character of one
/// byte is six in the text and in the content, and seven in the text once that is JSON.
fn written(doc: &Value) -> usize {
    let content = Written::of(|count| serde_json::to_writer(count, doc));
    // The document is in the array of a field of the answer, two levels down, where [`ok`] begins
    // each of its lines with four spaces more than it has alone.
    let text = if deeper_than(doc, PRETTY_LEVELS - 2) {
        content
    } else {
        let alone = Written::of(|count| serde_json::to_writer_pretty(count, doc));
        // The first of its lines is a new one too.
        let lines = alone.lines + 1;
        Written { bytes: alone.bytes + 1 + 4 * lines, lines, ..alone }
    };
    // And the comma after it, in each of the three.
    3 + content.bytes + 2 * text.bytes + text.lines + text.escaped
}

/// Whether the response of `answer` is a small one: no longer than one piece, with what stands
/// around it: that holds the `id` of the request, which the client chose. It holds the answer as
/// structured content, and once more as a text that is JSON inside of JSON.
fn is_small(answer: &Value, id: &impl serde::Serialize) -> bool {
    const AROUND: usize = 512;
    let content = Written::of(|count| serde_json::to_writer(count, answer));
    let text = if deeper_than(answer, PRETTY_LEVELS) {
        content
    } else {
        Written::of(|count| serde_json::to_writer_pretty(count, answer))
    };
    let id = Written::of(|count| serde_json::to_writer(count, id));
    let response = content.bytes + text.bytes + text.lines + text.escaped + id.bytes;
    response + AROUND <= kimmy_api::limits::ANSWER_CHUNK_BYTES
}

/// A writer that keeps nothing of a JSON text but its length, and how many of its characters take
/// a second byte when the text is a string in another.
#[derive(Clone, Copy, Default)]
struct Written {
    bytes: usize,
    lines: usize,
    escaped: usize,
}

impl Written {
    fn of(write: impl FnOnce(&mut Self) -> serde_json::Result<()>) -> Self {
        let mut count = Self::default();
        // Writing to a counter cannot fail; a value that cannot be written is counted as it got.
        let _ = write(&mut count);
        count
    }
}

impl std::io::Write for Written {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let count = |of: fn(&u8) -> bool| buf.iter().filter(|byte| of(byte)).count();
        self.bytes += buf.len();
        self.lines += count(|byte| *byte == b'\n');
        self.escaped += count(|byte| matches!(byte, b'"' | b'\\'));
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Count an API failure that a resource read refused with, and map it onto an MCP error: the exit of a refusal that
/// is not a tool call (`kimmy_api_refused_total{code}`).
pub(crate) fn refused(state: &SharedState, e: ApiError) -> ErrorData {
    state.metrics.record_refused(e.code);
    error(e)
}

/// Map an API failure onto an MCP error.
///
/// The distinction rmcp draws is *whose problem it is*. A rejected filter or a
/// denied authorization is the caller's, and the caller — an agent that may be
/// able to correct itself — needs to read the message, so those become
/// `invalid_params` with the text intact. A storage fault is ours, and its text
/// has already been reduced to something safe to return.
///
/// `data` carries the REST envelope — the code, the message and the retry
/// class — because the JSON-RPC code alone cannot say whether to wait, go to
/// another node, or stop (ADR-057).
pub(crate) fn error(e: ApiError) -> ErrorData {
    let data = Some(envelope(&e));
    if e.status.is_server_error() {
        ErrorData::internal_error(e.message, data)
    } else {
        ErrorData::invalid_params(e.message, data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_an_answer_is_charged_for_is_what_is_written_of_it() {
        let nested = |levels: usize| {
            (0..levels).fold(serde_json::json!([1, {"a": "\""}]), |inner, at| {
                if at % 2 == 0 {
                    serde_json::json!({ "in": inner })
                } else {
                    Value::from(vec![inner])
                }
            })
        };
        let one_of_each: String = (0..0x80u8).map(char::from).collect();
        let docs = [
            serde_json::json!({}),
            serde_json::json!({"_id": 1, "a": 1.5, "b": -3, "c": null, "d": true, "e": [], "f": {}}),
            serde_json::json!({"_id": "x", "text": "x".repeat(1_000)}),
            serde_json::json!({"_id": "quotes", "text": "\"".repeat(1_000)}),
            serde_json::json!({"_id": "control", "text": "\u{1}\n\t\r\u{1f}".repeat(1_000)}),
            serde_json::json!({"_id": "each", "text": one_of_each, "\"\\\n\u{2}": "\u{e9}\u{1f980}"}),
            serde_json::json!({"rows": [[1, 2], [], [{"a": [1]}, {}]], "n": {"o": {"p": "\\\\"}}}),
            // The last that is printed with a line for each value, and the first that is not.
            nested(28),
            nested(29),
            nested(60),
        ];
        // The three texts as the transport is given them and makes them.
        let made = |documents: &[Value]| {
            let count = documents.len();
            let result = ok(serde_json::json!({ "documents": documents, "count": count }));
            let text = result.content[0].as_text().expect("a text").text.len();
            text + serde_json::to_vec(&result).expect("a result is JSON").len()
        };
        for doc in &docs {
            let one = made(std::slice::from_ref(doc));
            assert_eq!(made(&vec![doc.clone(); 3]) - one, 2 * written(doc), "{doc}");
            // What stands around the documents is all that is not counted.
            assert!(
                (150..250).contains(&(one - written(doc))),
                "{one} for {}: {doc}",
                written(doc)
            );
        }
    }

    #[test]
    fn an_unknown_outcome_is_a_tool_result_the_model_reads() {
        let result = shape(Err(ApiError::outcome_unknown())).expect("a tool result, not an error");
        assert_eq!(result.is_error, Some(true));
        let envelope = result.structured_content.expect("the envelope rides in the result");
        assert_eq!(envelope["error"], "outcome_unknown");
        assert_eq!(envelope["retry"], "verify");
        let text = result.content[0].as_text().expect("the result's content is text");
        assert!(text.text.contains("read the target back"), "{}", text.text);
    }

    #[test]
    fn a_refusal_and_a_server_fault_are_errors_carrying_their_code_and_class() {
        let refused = shape(Err(ApiError::bad_request("no such operator $nope")))
            .expect_err("a refusal stays a protocol error");
        assert_eq!(refused.code, rmcp::model::ErrorCode::INVALID_PARAMS);
        let data = refused.data.expect("the envelope rides in data");
        assert_eq!(data["error"], "bad_request");
        assert_eq!(data["retry"], "no");
        assert_eq!(data["message"], "no such operator $nope");

        // A server fault that is not a timeout is an internal error, the envelope in `data`.
        let fault = shape(Err(ApiError::new(
            http::StatusCode::INTERNAL_SERVER_ERROR,
            ErrorCode::Snapshot,
            "the snapshot could not be read",
        )))
        .expect_err("a server fault stays a protocol error");
        assert_eq!(fault.code, rmcp::model::ErrorCode::INTERNAL_ERROR);
        let data = fault.data.expect("the envelope rides in data");
        assert_eq!(data["error"], "snapshot");
        assert_eq!(data["message"], "the snapshot could not be read");
    }

    /// A deep result is printed on one line, and any other with a line for each value.
    #[test]
    fn a_deep_result_is_not_indented() {
        let within = |levels: usize| {
            (1..levels).fold(serde_json::json!([1, 2]), |inside, _| serde_json::json!([inside]))
        };
        let text = |value: Value| {
            let result = ok(value);
            serde_json::to_value(&result.content[0]).unwrap()["text"].as_str().unwrap().to_string()
        };
        assert!(!deeper_than(&within(PRETTY_LEVELS), PRETTY_LEVELS));
        assert!(text(within(PRETTY_LEVELS)).lines().count() > 2 * PRETTY_LEVELS);
        assert_eq!(text(within(PRETTY_LEVELS + 1)), within(PRETTY_LEVELS + 1).to_string());
        let mut object = serde_json::json!({"a": 1});
        for _ in 1..=PRETTY_LEVELS {
            object = serde_json::json!({"a": object, "b": []});
        }
        assert_eq!(text(object.clone()), object.to_string());
        assert_eq!(text(serde_json::json!({"a": [1]})), "{\n  \"a\": [\n    1\n  ]\n}");
    }

    /// A write that could not take the writer is a tool result the model reads, with REST's
    /// `503 timeout` envelope (ADR-151).
    #[test]
    fn a_busy_writer_is_a_tool_result_carrying_the_timeout_envelope() {
        let mut busy = ApiError::writer_busy(std::time::Duration::from_secs(30));
        busy.retry_after_secs = Some(2);
        let busy = shape(Err(busy)).expect("a busy writer is a tool result the model reads");
        assert_eq!(busy.is_error, Some(true));
        let data = busy.structured_content.expect("the envelope rides in the result");
        assert_eq!(data["error"], "timeout");
        assert_eq!(data["retry"], "wait");
        assert_eq!(data["retry_after_secs"], 2, "Retry-After has no header to ride in here");
    }

    /// The deadline's answer carries REST's wording and class, and a call still pending at
    /// it is abandoned.
    #[tokio::test(start_paused = true)]
    async fn a_call_pending_at_the_deadline_is_a_timeout_result_with_rests_wording() {
        let limits = RequestLimits {
            request_timeout: std::time::Duration::from_secs(7),
            ..Default::default()
        };
        let result = within_deadline(limits, limits.request_timeout, std::future::pending())
            .await
            .expect("a tool result, not a protocol error");
        let rmcp::model::CallToolResponse::Complete(result) = result else {
            panic!("a completed call")
        };
        assert_eq!(result.is_error, Some(true));
        let envelope = result.structured_content.expect("the envelope");
        assert_eq!(envelope["error"], "timeout");
        assert_eq!(envelope["retry"], "wait");
        assert_eq!(envelope["message"], ApiError::timeout(limits.request_timeout).message);
        let text = result.content[0].as_text().expect("text").text.clone();
        assert!(text.contains("7 seconds") && text.contains("retry: wait"), "{text}");
    }

    #[test]
    fn a_partly_applied_request_is_a_tool_result_saying_what_landed() {
        let applied = kimmy_storage::Applied::Modify {
            matched: 1000,
            modified: 1000,
            commits: 1,
            in_doubt: 0,
        };
        let e = ApiError::partially_applied(
            &applied,
            kimmy_storage::StorageError::Stopping(kimmy_storage::StopReason::DrainDeadline),
        );
        let result = shape(Err(e)).expect("a tool result, not an error");
        assert_eq!(result.is_error, Some(true));
        let envelope = result.structured_content.expect("the envelope rides in the result");
        assert_eq!(envelope["error"], "partially_applied");
        assert_eq!(envelope["retry"], "verify");
        assert_eq!(envelope["applied"]["matched"], 1000);
        assert_eq!(envelope["cause"]["code"], "stopping");
    }

    #[test]
    fn a_retry_override_is_the_class_carried() {
        let moved = ApiError::not_found("no collection here").with_retry(Retry::Elsewhere);
        let data = shape(Err(moved)).expect_err("a refusal").data.expect("data");
        assert_eq!(data["retry"], "elsewhere");
    }

    #[test]
    fn fusion_weights_args_defaults_match_api_constants() {
        let parsed: FusionWeightsArgs = serde_json::from_str("{}").unwrap();
        assert_eq!(parsed.dense, vectors::DEFAULT_DENSE_WEIGHT);
        assert_eq!(parsed.lexical, vectors::DEFAULT_LEXICAL_WEIGHT);
        let api_default = vectors::FusionWeights::default();
        assert_eq!(parsed.dense, api_default.dense);
        assert_eq!(parsed.lexical, api_default.lexical);

        let partial: FusionWeightsArgs = serde_json::from_str(r#"{"lexical": 0.25}"#).unwrap();
        assert_eq!(partial.dense, vectors::DEFAULT_DENSE_WEIGHT);
        assert_eq!(partial.lexical, 0.25);
    }
}
