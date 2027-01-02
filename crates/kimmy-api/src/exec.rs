//! Operations shared by the HTTP and MCP edges.
//!
//! Both edges are thin: they parse their own wire format and then call in here.
//! That is deliberate. The MCP server exists in-process precisely so that an
//! agent tool cannot end up more permissive than the REST route beside it, and
//! the cheapest way to guarantee that is to give them one body of code with the
//! authorization check inside it rather than beside it.
//!
//! So every function here takes an [`Auth`] and checks it *first*. A caller
//! cannot reach the engine without passing through one of these.

use std::sync::Arc;

use bson::Document;
use kimmy_auth::Action;
use kimmy_core::DocId;
use kimmy_query::budget::Lease;
use kimmy_query::deadline;
use kimmy_query::expr::Binding;
use kimmy_query::{aggregate, filter, pipeline, plan, shape, update};
use kimmy_storage::CollectionMeta;
use serde_json::{Value, json};

use crate::error::ApiError;
use crate::json::{document_to_json, json_to_bson_owned, json_to_document, json_to_document_owned};
use crate::request_memory::{Room, before_an_update};
use crate::state::{Auth, SharedState};
use crate::unsent::Rooms;

/// Default page size, so an unbounded `find` cannot be used to pull an entire
/// collection into memory by accident.
pub const DEFAULT_LIMIT: usize = 100;
pub const MAX_LIMIT: usize = 10_000;

/// The most documents a sorted `find` may hold: `skip + limit`.
///
/// A sort has to see every match before it knows which come first, and what
/// it keeps while looking is what it will return plus what it will skip. The
/// same number as [`MAX_LIMIT`] because it bounds the same thing — how many
/// documents one request may make the node hold — and a deeper offset was
/// never a good way to page: a cursor costs a page, and a range on the sort
/// field costs a page (ADR-098). Where `limit` is clamped this is refused,
/// because a clamped `skip` would return a different page from the one asked
/// for and say nothing.
pub const MAX_SORT_WINDOW: usize = MAX_LIMIT;

/// Documents accepted by one bulk insert.
///
/// A batch is one transaction, so the whole of it is held in memory and then
/// published as one event per document. The ceiling is well past where the
/// per-commit saving flattens out, and in practice the request body limit binds
/// first for anything but tiny documents.
pub const MAX_BULK_INSERT: usize = 1000;

// ---------------------------------------------------------------------------
// Tracing
// ---------------------------------------------------------------------------

/// Open the span for one executor operation.
///
/// Here rather than at the two edges, for the same reason [`authorize`] is
/// here: the REST route and the MCP tool both call these functions, so a span
/// opened in this file covers both, and one opened beside a handler is a span
/// the next edge forgets. The two lines sit together at the top of each
/// function on purpose — what was asked for, and whether it was allowed.
///
/// **The span name carries no data name.** It is `db.operation.name` — `find`,
/// `insert`, `aggregate` — which is low-cardinality and says nothing about what
/// a deployment stores. `db.namespace` and `db.collection.name` do, so they are
/// recorded only when the operator turned `telemetry.include_names` on
/// (ADR-068); declared `Empty` and filled afterwards, because a field never
/// filled is not exported at all, whereas an empty string would be an attribute
/// asserting the collection is called "".
pub(crate) fn op_span(operation: &'static str, db: &str, coll: Option<&str>) -> tracing::Span {
    use opentelemetry_semantic_conventions::attribute as semconv;

    use crate::telemetry::{DB_SYSTEM, include_names};

    let span = tracing::info_span!(
        "db.operation",
        // The span's real name, set at runtime. The macro bakes a literal into
        // a static callsite, so the name has to arrive as this field instead —
        // `otel.name` is what `tracing-opentelemetry` reads it from.
        otel.name = operation,
        { semconv::DB_SYSTEM_NAME } = DB_SYSTEM,
        { semconv::DB_OPERATION_NAME } = operation,
        { semconv::DB_NAMESPACE } = tracing::field::Empty,
        { semconv::DB_COLLECTION_NAME } = tracing::field::Empty,
    );
    if include_names() {
        span.record(semconv::DB_NAMESPACE, db);
        if let Some(coll) = coll {
            span.record(semconv::DB_COLLECTION_NAME, coll);
        }
    }
    span
}

// ---------------------------------------------------------------------------
// Authorization
// ---------------------------------------------------------------------------

/// Resolve a collection after checking the caller may act on it.
///
/// The authorization check comes first so that a denied request cannot
/// distinguish "forbidden" from "does not exist" by its status code.
pub fn authorize(
    state: &SharedState,
    auth: &Auth,
    action: Action,
    db: &str,
    coll: &str,
) -> Result<CollectionMeta, ApiError> {
    authorize_resolved(state, auth, action, db, coll).map(|resolved| resolved.meta)
}

/// [`authorize`], keeping the full [`kimmy_storage::Resolved`] answer (including the visible
/// register stamp) so paged cursors bind to the visible replacement (ADR-272, decision 10).
pub(crate) fn authorize_resolved(
    state: &SharedState,
    auth: &Auth,
    action: Action,
    db: &str,
    coll: &str,
) -> Result<kimmy_storage::Resolved, ApiError> {
    auth.require(action, db, Some(coll))?;
    if action == Action::Write && kimmy_core::vector_meta::is_shadow(coll) {
        return Err(refuse_a_write_by_the_name_of_a_vector_collection(db, coll));
    }
    if action == Action::Write && kimmy_core::summary_meta::is_shadow(coll) {
        return Err(refuse_a_write_by_the_name_of_a_summary_collection(db, coll));
    }
    // A write is refused while this member knows of a register event that supersedes what the name answers from and has not made
    // a newer one visible (ADR-272, decision 7; D10); a read is not
    collection_via(
        state,
        db,
        coll,
        if action == Action::Write { For::Writing } else { For::Reading },
    )
}

/// Authorize a document deletion (`delete_by_id` or `delete`).
///
/// On an ordinary collection, deletion requires `Action::Write`. On an `append_only` collection,
/// `Action::Write` is insert-only and deletion requires `Action::Ddl` (for operational erasure /
/// GDPR deletion). Checking `Write || Ddl` before resolving preserves non-existence privacy for
/// callers holding neither grant, and resolving through `collection_via(.., For::Writing)` enforces the
/// swap-register write guard uniformly.
fn authorize_delete(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
) -> Result<CollectionMeta, ApiError> {
    if !auth.0.can(Action::Write, db, Some(coll)) && !auth.0.can(Action::Ddl, db, Some(coll)) {
        auth.require(Action::Write, db, Some(coll))?;
    }
    if kimmy_core::vector_meta::is_shadow(coll) {
        return Err(refuse_a_write_by_the_name_of_a_vector_collection(db, coll));
    }
    if kimmy_core::summary_meta::is_shadow(coll) {
        return Err(refuse_a_write_by_the_name_of_a_summary_collection(db, coll));
    }
    let meta = collection_via(state, db, coll, For::Writing)?.meta;
    if meta.append_only {
        if !auth.0.can(Action::Ddl, db, Some(coll)) {
            return Err(ApiError::append_only_collection(format!(
                "collection `{db}`.`{coll}` is append-only; deleting documents requires the `ddl` action"
            )));
        }
    } else {
        auth.require(Action::Write, db, Some(coll))?;
    }
    Ok(meta)
}

/// Refuse a mutating local write targeting an `append_only` collection.
fn refuse_if_append_only(
    meta: &CollectionMeta,
    db: &str,
    coll: &str,
    op: &str,
) -> Result<(), ApiError> {
    if meta.append_only {
        return Err(ApiError::append_only_collection(format!(
            "{op} is not allowed on append-only collection `{db}`.`{coll}`; only insert operations are permitted"
        )));
    }
    Ok(())
}

/// Refuse a paged cursor this member cannot continue (ADR-272, decision 10).
///
/// A cursor issued on a replacement the name is no longer served by is a `400`, like every other
/// token the route cannot continue: the message names the collection and says to restart paging
/// without a cursor. A cursor issued on a replacement this member has not made visible yet is a
/// member that is behind, and is `503 swap_in_progress`: the same request succeeds once it has
/// caught up, and restarting would walk the collection the name was served by before.
pub(crate) fn check_cursor_binding(
    state: &SharedState,
    cursor: &kimmy_core::Cursor,
    resolved: &kimmy_storage::Resolved,
    db: &str,
    coll: &str,
) -> Result<(), ApiError> {
    check_cursor_standing(state, cursor.bound_at(), resolved, db, coll)
}

/// Shared swap-register standing check for both `_id` cursors (`[0xFF, 0x01]` / raw) and sorted
/// cursors (`[0xFF, 0x02]`).
pub(crate) fn check_cursor_standing(
    state: &SharedState,
    bound_at: Option<kimmy_core::Stamp>,
    resolved: &kimmy_storage::Resolved,
    db: &str,
    coll: &str,
) -> Result<(), ApiError> {
    // The register is read only where the answer needs it: a bound cursor on a name that shows no
    // visible replacement.
    let newest = if bound_at.is_some() && resolved.visible.is_none() {
        state.engine.newest_register_event(db, coll)?
    } else {
        None
    };
    let standing =
        kimmy_core::Cursor::from_key_bound(Vec::new(), bound_at).standing(resolved.visible, newest);
    match standing {
        kimmy_core::CursorStanding::Current => Ok(()),
        kimmy_core::CursorStanding::Replaced => Err(ApiError::bad_request(format!(
            "collection \"{db}\".\"{coll}\" was replaced since this cursor was issued; \
             restart paging without a cursor"
        ))),
        kimmy_core::CursorStanding::NotYetVisible => Err(ApiError::swap_in_progress(format!(
            "this member has not yet made visible the replacement of collection \"{db}\".\"{coll}\" \
             this cursor was issued on; retry the same request"
        ))),
    }
}

/// The refusal of a client's write to a vector collection by its name: an insert, a bulk insert, a replace, an update, a
/// delete, a find and modify, and (see [`create_index_stamped`]) a TTL index or a unique one. A vector collection is the server's: a
/// record in it carries the set it belongs to and the version of the document it was made from, which a write by name
/// could set to anything and which no other member would then be able to order. Its vectors are written through the
/// vectors route of their own collection, and the answer says so.
///
/// Asked before the collection is resolved, so it is the answer whatever state the vector collection is in.
fn refuse_a_write_by_the_name_of_a_vector_collection(db: &str, coll: &str) -> ApiError {
    let base = kimmy_core::vector_meta::base_name(coll).unwrap_or(coll);
    ApiError::bad_request(format!(
        "{db}.{coll} is the vector collection of {base} and is written by the server, so it cannot be written by \
         this name. Put or delete a document's vectors with PUT or DELETE /v1/db/{db}/coll/{base}/docs/<id>/vectors. \
         It can still be read, aggregated, watched and dropped by this name"
    ))
}

/// The refusal of a client's direct write, delete, drop, or mutating index (TTL/unique)
/// on a summary shadow collection (`{base}.__summaries`; ADR-290).
fn refuse_a_write_by_the_name_of_a_summary_collection(db: &str, coll: &str) -> ApiError {
    let base = kimmy_core::summary_meta::base_name(coll).unwrap_or(coll);
    ApiError::bad_request(format!(
        "{db}.{coll} is the summary shadow collection of {base} and is maintained by the server, so it cannot be \
         written, deleted from, or dropped directly by this name. Manage it with POST or DELETE \
         /v1/db/{db}/coll/{base}/summary (with ?drop_summaries=true to discard the shadow). It can still be read, \
         counted, aggregated, watched, and server-side vector-indexed by this name"
    ))
}

/// Resolve a collection, with a retry hint that is true for a cluster.
///
/// A collection created through a load balancer lands on one member and
/// reaches the others a sync round later (measured at ~4.5 s on a
/// three-member cluster); a request that arrives on another member in
/// between is a `404` here. Answering `retry: "no"` to that told a client
/// which had just created the collection to give up. On a node with peers
/// the honest hint is `elsewhere`: another member has it, and this one will
/// shortly. A node with no peers keeps `no` — there is nowhere else.
pub fn collection(state: &SharedState, db: &str, coll: &str) -> Result<CollectionMeta, ApiError> {
    collection_via(state, db, coll, For::Reading).map(|resolved| resolved.meta)
}

/// [`collection`] in flushed state (ADR-303): for a request that goes on to read the log under the name, as a stream
/// does, or a durable cursor.
pub(crate) fn collection_to_follow(
    state: &SharedState,
    db: &str,
    coll: &str,
) -> Result<CollectionMeta, ApiError> {
    collection_via(state, db, coll, For::Following).map(|resolved| resolved.meta)
}

/// [`collection`], resolved through the register for a write so a superseded
/// name is refused while a swap is in flight (ADR-272, decision 7).
pub(crate) fn collection_for_write(
    state: &SharedState,
    db: &str,
    coll: &str,
) -> Result<CollectionMeta, ApiError> {
    collection_via(state, db, coll, For::Writing).map(|resolved| resolved.meta)
}

/// Map a storage error from collection resolution with the cluster `Retry::Elsewhere` hint.
fn map_collection_err(
    state: &SharedState,
    db: &str,
    coll: &str,
    err: kimmy_storage::StorageError,
) -> ApiError {
    match err {
        kimmy_storage::StorageError::Core(kimmy_core::Error::CollectionNotFound { .. })
            if state.members().is_some_and(|m| !m.is_empty()) =>
        {
            ApiError::not_found(format!(
                "collection \"{db}\".\"{coll}\" not found on this member; if it was just \
                 created, another member has it and this one will within a sync round"
            ))
            .with_retry(crate::error::Retry::Elsewhere)
        }
        other => other.into(),
    }
}

/// What a name is resolved for.
#[derive(Clone, Copy)]
enum For {
    Reading,
    /// Refused where the name is superseded (ADR-272, decision 7; D10).
    Writing,
    /// In flushed state (ADR-303).
    Following,
}

/// [`collection`], resolved for what `to` says, returning the full [`kimmy_storage::Resolved`] record.
fn collection_via(
    state: &SharedState,
    db: &str,
    coll: &str,
    to: For,
) -> Result<kimmy_storage::Resolved, ApiError> {
    // A stage of a replacing `$out` is never served (ADR-272, decision 15): its name carries the reserved mark, so no collection a client
    // can name is one, and it is answered as an absent collection, whether or not the stage is held on this member.
    if kimmy_core::is_hidden_name(coll) {
        return Err(kimmy_core::Error::CollectionNotFound {
            db: db.to_string(),
            collection: coll.to_string(),
        }
        .into());
    }
    // Through the register (ADR-272, Q6.4 item 0): a name that a swap rebound resolves to the bound physical
    let resolved = match to {
        For::Reading => state.engine.resolve(db, coll),
        For::Writing => state.engine.resolve_for_write(db, coll),
        For::Following => state.engine.flushed_resolve(db, coll),
    };
    match resolved {
        // A vector shadow is not read by its name while the walk over what its vectors were made from is owed, or
        // while its collection does not stand (ADR-231; a late drop's sweep on a standing collection sets neither):
        // this is the one place every client's read, write and subscription by name passes. A search and the
        // document's vectors read reach the shadow past it, and drop such chunks themselves.
        Ok(resolved)
            if state
                .engine
                .vector_shadow_is_unsettled(&resolved.meta.db, &resolved.meta.name)? =>
        {
            Err(ApiError::vectors_settling(db, coll))
        }
        Ok(resolved) => Ok(resolved),
        Err(e) => Err(map_collection_err(state, db, coll, e)),
    }
}

// ---------------------------------------------------------------------------
// Databases and collections
// ---------------------------------------------------------------------------

pub fn list_databases(state: &SharedState, auth: &Auth) -> Result<Value, ApiError> {
    let _span = op_span("list_databases", "*", None).entered();
    let names: Vec<String> = state
        .engine
        .list_databases()?
        .into_iter()
        .map(|d| d.name)
        // Hide databases the caller cannot read, rather than revealing that
        // they exist.
        .filter(|name| auth.principal().can(Action::Read, name, None))
        .collect();
    Ok(json!({ "databases": names }))
}

pub fn list_collections(state: &SharedState, auth: &Auth, db: &str) -> Result<Value, ApiError> {
    let _span = op_span("list_collections", db, None).entered();
    // A database that does not exist is an error, not an empty list: the list
    // is filtered by grant, so `[]` already means "nothing you can see", and
    // a caller that mistyped the name would otherwise read it as exactly
    // that. What stays `[]` is a database that exists and in which the
    // caller can read nothing — zero grants is not a refusal (ADR-066).
    if !state.engine.database_exists(db)? {
        return Err(kimmy_core::Error::DatabaseNotFound(db.to_string()).into());
    }
    // The names clients use (ADR-272, decision 15): a stage or a recreation is never listed as itself, under a wildcard grant or any
    // other, and the name it answers to is listed once the register makes it visible
    let all = state.engine.list_logical_collections(db)?;
    let names: Vec<&str> = auth.principal().visible(
        Action::Read,
        db,
        all.iter().map(|c| c.name.as_str()).filter(|name| !kimmy_core::is_hidden_name(name)),
    );
    Ok(json!({ "collections": names }))
}

pub fn create_collection(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    name: &str,
) -> Result<Value, ApiError> {
    create_collection_validated(state, auth, db, name, None, kimmy_core::MergePolicy::DEFAULT)
}

/// [`create_collection`] with a validator set at creation (ADR-257).
///
/// The validator is parsed before the collection exists, so a bad schema creates
/// nothing. It is written with the collection in one transaction and replicated in
/// the one `CreateCollection` entry, so the collection never stands, here or on a
/// member that applies the entry, without the validator it was created with.
pub fn create_collection_validated(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    name: &str,
    validator: Option<kimmy_core::ValidatorSpec>,
    policy: kimmy_core::MergePolicy,
) -> Result<Value, ApiError> {
    create_collection_with_options(state, auth, db, name, validator, policy, false)
}

/// [`create_collection_validated`] with explicit `append_only` mode.
pub fn create_collection_with_options(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    name: &str,
    validator: Option<kimmy_core::ValidatorSpec>,
    policy: kimmy_core::MergePolicy,
    append_only: bool,
) -> Result<Value, ApiError> {
    let _span = op_span("create_collection", db, Some(name)).entered();
    auth.require(Action::Ddl, db, Some(name))?;
    if let Some(spec) = &validator {
        kimmy_storage::check_validator_spec(spec)?;
    }
    // Off the async worker, as every schema change here is: an index build or
    // drop takes as long as the data under it, and any of them can wait for
    // the single writer for the whole of the request's budget. A handler that
    // holds a worker stalls every task queued on it (ADR-153).
    let meta = kimmy_storage::blocking(|| {
        state.engine.create_collection_with_options(db, name, policy, validator, append_only)
    })?;
    // The name the client asked for: a recreate of a swapped name made a physical collection of another name, which no client sees
    Ok(json!({
        "created": name,
        "id": meta.id.0,
        "mergePolicy": meta.merge_policy.as_str(),
        "appendOnly": meta.append_only,
    }))
}

/// The id a drop of `db.coll` strands a vector index under.
///
/// The index is keyed by the **shadow** collection's id, and the shadow is
/// removed in the same transaction as its parent, so the id has to be in hand
/// before the drop — the reason `vectors::disable_vectors` resolves its own
/// first. It is not looked up, though: a collection id is derived from its
/// name (ADR-031), so the shadow's is `derive(db, shadow_name(coll))`, or
/// `derive(db, coll)` for a shadow named directly, with no read at all. That
/// is also why there is no `Option`: a collection that never had vectors, or
/// had its configuration removed without them, derives an id all the same,
/// and `IndexCache::invalidate` on an id that never held a graph is a no-op.
fn vector_shadows_of(db: &str, coll: &str) -> Vec<kimmy_core::CollectionId> {
    if kimmy_core::vector_meta::is_shadow(coll) {
        vec![kimmy_core::CollectionId::derive(db, coll)]
    } else {
        kimmy_core::summary_meta::dependent_shadow_names(coll)
            .into_iter()
            .filter(|name| kimmy_core::vector_meta::is_shadow(name))
            .map(|name| kimmy_core::CollectionId::derive(db, &name))
            .collect()
    }
}

/// Drop every collection in a database. Each drop is a replicated entry and
/// the last one takes the database with it on every member, so this needs
/// no replication of its own. System databases are refused: the node keeps
/// its own bookkeeping there.
pub fn drop_database(state: &SharedState, auth: &Auth, db: &str) -> Result<Value, ApiError> {
    let _span = op_span("drop_database", db, None).entered();
    if db.starts_with("__") {
        return Err(ApiError::bad_request(format!(
            "{db} is a system database and cannot be dropped"
        )));
    }
    auth.require(Action::Ddl, db, None)?;
    // Every vector-enabled collection in the database, not one: this drops
    // them all, and a graph left behind for any of them is resident memory
    // and disk for data that no longer exists. Listed before the drop for the
    // reason `shadow_of` gives, and every shadow in the database is listed
    // here by name — beside its parent or, for an orphan (ADR-138), without
    // one — so this is the whole set the drop takes.
    //
    // Check-then-act, and known to be: listed, then dropped, then forgotten,
    // with nothing holding the catalogue still in between. A shadow created
    // after the listing is dropped by `drop_database` and not forgotten here;
    // a name recreated after the drop and before the invalidate loses the
    // graph its first search built. Both are the class
    // `IndexCache::forget_absent`'s doc names and accepts, and cost a rebuild,
    // never a wrong answer: `serve`, `HnswIndex::load` and the `created`
    // checks refuse a graph of the other incarnation, and the change-feed
    // consumer (`vectors::invalidator`) reconciles the dropped one again from
    // the entry the drop mints.
    let shadows: Vec<kimmy_core::CollectionId> = state
        .engine
        .list_collections(db)?
        .into_iter()
        .filter(|c| kimmy_core::vector_meta::is_shadow(&c.name))
        .map(|c| c.id)
        .collect();
    let dropped = kimmy_storage::blocking(|| state.engine.drop_database(db));
    // Forgotten whether or not every burial landed: a drop that stopped part
    // way has still taken some of them (ADR-192), and forgetting a graph
    // whose collection still stands costs a rebuild, never a wrong answer.
    for shadow in shadows {
        state.vectors.invalidate(shadow);
    }
    Ok(json!({ "dropped": dropped? }))
}

pub fn drop_collection(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
) -> Result<Value, ApiError> {
    let _span = op_span("drop_collection", db, Some(coll)).entered();
    auth.require(Action::Ddl, db, Some(coll))?;
    if kimmy_core::summary_meta::is_shadow(coll) {
        return Err(refuse_a_write_by_the_name_of_a_summary_collection(db, coll));
    }
    // Derived, then dropped, then forgotten: the same check-then-act window
    // `drop_database` documents, one collection wide. A recreate of the name
    // landing between the drop and the invalidate has the graph its first
    // search built forgotten with its predecessor's — a rebuild, never a wrong
    // answer, for the reasons given there.
    let shadows = vector_shadows_of(db, coll);
    let dropped = kimmy_storage::blocking(|| state.engine.drop_collection(db, coll))?;
    for shadow in shadows {
        state.vectors.invalidate(shadow);
    }
    Ok(json!({ "dropped": dropped }))
}

// ---------------------------------------------------------------------------
// Reads
// ---------------------------------------------------------------------------

/// Everything `find` and `count` can be asked to do.
#[derive(Clone, Default)]
pub struct FindParams {
    pub filter: Option<Value>,
    pub sort: Option<Value>,
    pub projection: Option<Value>,
    pub limit: Option<usize>,
    pub skip: Option<usize>,
    /// Report how the query was answered alongside the results.
    pub explain: bool,
    /// Resume after a previous page. See [`kimmy_core::Cursor`].
    pub cursor: Option<String>,
    /// Return each document's stamp alongside it, for a conditional write
    /// that follows (ADR-084).
    pub stamps: bool,
    /// Write stamps, comma separated: with `stamps`, a parallel `covers` array answers for each
    /// document, per stamp asked, whether this member's copy has seen that write.
    pub covers: Option<String>,
}

/// Parsed and validated state for a `find` execution, shared between [`find`]
/// (returns `serde_json::Value` for MCP and Rust callers) and [`find_response`]
/// (streams JSON bytes directly for HTTP routes).
enum ResumeCursor {
    None,
    Id(kimmy_core::Cursor),
    Sorted(kimmy_core::SortedCursor),
}

struct PreparedFind {
    filter: filter::Filter,
    sort: Vec<shape::SortKey>,
    projection: Option<shape::FindProjection>,
    limit: usize,
    skip: usize,
    asked: Vec<kimmy_core::Stamp>,
    resume_cursor: ResumeCursor,
    sorted: bool,
    window: usize,
    continuable: bool,
}

mod doc_text;
mod find_page;
use find_page::{Behind, Held, Kept, Made, Page};

struct FindOutput {
    /// The answer as far as its documents go, for a page that is a text.
    text: crate::limits::ChunkWriter,
    /// The documents, for a page that is values.
    values: Vec<Value>,
    count: usize,
    page_stamps: Vec<kimmy_storage::Seen>,
    stats: QueryStats,
    next: Option<kimmy_core::CursorToken>,
    /// What the page takes, where that is counted.
    page: Option<Lease>,
    /// What the answers to `covers` take, in the page and in what is made of it.
    covers: Option<Lease>,
}

/// What the answers to `covers` take of one `find` (ADR-320).
///
/// Each document of the page is answered for each stamp asked, so they are as many as the stamps
/// times the documents, which neither the request nor the page is: 30,000 stamps, a request of
/// under 2 MB, against a page of 10,000 documents are 300 million answers. They are charged to
/// the request's memory budget and the node's pool as the answer of an aggregation is
/// (ADR-269), and before the answer is written from them. Below [`COVERS_UNCHARGED`] no lease is
/// made, so an ordinary read never asks the pool.
struct CoversHeld<'a> {
    memory: &'a crate::limits::AggregateMemory,
    stamps: usize,
    /// The bytes one answer takes in what is made of the page.
    written: usize,
    bytes: usize,
    lease: Option<Lease>,
}

/// What the answers to `covers` may take before they are charged: a piece of a body, which is
/// what an answer may be ahead of its charges in any case.
const COVERS_UNCHARGED: usize = crate::limits::ANSWER_CHUNK_BYTES;

/// The bytes of one answer to `covers` in a body: `false` and its comma.
const COVERS_IN_A_BODY: usize = 6;

/// How a `find` words a refusal for its answers to `covers`.
const FIND_COVERS: kimmy_query::budget::Wording = kimmy_query::budget::Wording {
    holder: "one find",
    over_limit: "ask for fewer stamps at a time, or use a smaller `limit`, paging with `cursor`; \
                 or raise aggregate.memory_limit_bytes",
    pool_busy: "ask for fewer stamps at a time, or use a smaller `limit`",
};

/// Whether the answers of `docs` documents for `stamps` stamps are charged, which can wait for
/// the pool: such a read does not run on a worker of the runtime.
fn covers_are_charged(stamps: usize, docs: usize) -> bool {
    stamps.saturating_mul(docs).saturating_mul(1 + COVERS_IN_A_BODY) > COVERS_UNCHARGED
}

impl<'a> CoversHeld<'a> {
    fn new(memory: &'a crate::limits::AggregateMemory, stamps: usize, written: usize) -> Self {
        Self { memory, stamps, written, bytes: 0, lease: None }
    }

    fn take(&mut self, bytes: usize) -> kimmy_core::Result<()> {
        self.bytes = self.bytes.saturating_add(bytes);
        match &mut self.lease {
            Some(lease) => lease.charge(bytes),
            None if self.bytes <= COVERS_UNCHARGED => Ok(()),
            None => {
                let lease = self
                    .memory
                    .budget()
                    .lease_worded("the list of answers to `covers`", FIND_COVERS);
                self.lease.insert(lease).charge(self.bytes)
            }
        }
    }

    /// The answers of one more document are held.
    fn hold(&mut self) -> kimmy_core::Result<()> {
        self.take(self.stamps)
    }

    /// The answers of `docs` documents, which are held, will be written.
    fn write(&mut self, docs: usize) -> kimmy_core::Result<()> {
        self.take(self.stamps.saturating_mul(self.written).saturating_mul(docs))
    }

    /// The answers of `docs` documents are no longer held.
    fn let_go(&mut self, docs: usize) {
        let bytes = self.stamps.saturating_mul(docs);
        self.bytes = self.bytes.saturating_sub(bytes);
        if let Some(lease) = &mut self.lease {
            lease.release(bytes);
        }
    }
}

fn prepare_find(
    state: &SharedState,
    resolved: &kimmy_storage::Resolved,
    db: &str,
    coll: &str,
    filter: Result<(filter::Filter, bool), ApiError>,
    params: &FindParams,
) -> Result<PreparedFind, ApiError> {
    let (filter, one_by_id) = filter?;
    let sort = match &params.sort {
        Some(v) => shape::parse_sort(&json_to_document(v)?)?,
        None => Vec::new(),
    };
    let projection = match &params.projection {
        Some(v) => shape::parse_find_projection(&json_to_document(v)?)?,
        None => None,
    };
    refuse_positional_without_filter(projection.as_ref(), &filter)?;
    let limit = params.limit.unwrap_or(DEFAULT_LIMIT).min(MAX_LIMIT);
    let skip = params.skip.unwrap_or(0);
    // `covers` is answered beside `stamps`, one list per document.
    let asked = match params.covers.as_deref() {
        None => Vec::new(),
        Some(_) if !params.stamps => {
            return Err(ApiError::bad_request(
                "`covers` is answered beside `stamps`: set `stamps: true`",
            ));
        }
        Some(raw) => parse_covers(raw)?,
    };

    let is_id_order = sort.is_empty() || sort_is_id_ascending(&sort);

    // Cursors resume either in `_id` order (raw keyenc or `[0xFF, 0x01]`) or in an index-backed
    // sort order (`[0xFF, 0x02]`). Combining `cursor` with `skip`, or mixing an `_id` cursor with
    // a sorted query (or vice versa), is refused rather than silently honoured in the wrong order.
    let resume_cursor = match &params.cursor {
        Some(raw) => {
            if skip > 0 {
                return Err(ApiError::bad_request(
                    "`cursor` and `skip` cannot be combined: a cursor already says where to \
                     resume",
                ));
            }
            let decoded = kimmy_core::CursorToken::decode(raw)?;
            match (is_id_order, decoded) {
                (true, kimmy_core::CursorToken::Id(id_cursor)) => {
                    check_cursor_binding(state, &id_cursor, resolved, db, coll)?;
                    ResumeCursor::Id(id_cursor)
                }
                (true, kimmy_core::CursorToken::Sorted(_)) => {
                    return Err(ApiError::bad_request(
                        "this cursor was issued for a sorted query and cannot be used without its \
                         matching `sort`; restart paging without a cursor",
                    ));
                }
                (false, kimmy_core::CursorToken::Id(_)) => {
                    return Err(ApiError::bad_request(
                        "this cursor pages in _id order and cannot be used with a `sort` other \
                         than {\"_id\": 1}; restart paging without a cursor",
                    ));
                }
                (false, kimmy_core::CursorToken::Sorted(sorted_cursor)) => {
                    check_cursor_standing(state, sorted_cursor.bound_at(), resolved, db, coll)?;
                    ResumeCursor::Sorted(sorted_cursor)
                }
            }
        }
        None => ResumeCursor::None,
    };

    // `_id` ascending is the order every access path already delivers, so it
    // is not a sort the executor has to perform — and, like no sort at all,
    // the scan can stop once it has `skip + limit` matches.
    // A filter that is exactly one key `_id` with a literal value reads the one document by its
    // key and sorts nothing ([`shape::is_one_by_id`]): a document with parallel arrays among the
    // sort keys is returned (q7s4k 103, q7s4l, q7s4m).
    let one_by_id = !is_id_order && one_by_id;
    let sorted = !is_id_order && (!one_by_id || matches!(resume_cursor, ResumeCursor::Sorted(_)));
    let window = skip.saturating_add(limit);

    // Offered whenever this query *could* be continued, so a caller's first
    // request needs no cursor and no flag — it asks for a page, and the reply
    // says how to get the next one. Requiring a cursor to receive a cursor
    // would leave a client with no way to start except a magic constant.
    //
    // A page reached by a non-zero `skip` carries no `nextCursor`, and an
    // unindexed or multikey/unkeyed sort that falls back to `TopK` emits no
    // `nextCursor` rather than handing back a token that cannot continue in
    // the requested order. Decided here, before the scan, because it says
    // whether the scan has to keep the last key(s) it visited — a projection
    // may drop `_id` or sort fields from the page (ADR-150).
    let continuable = skip == 0 && (is_id_order || sorted);

    Ok(PreparedFind {
        filter,
        sort,
        projection,
        limit,
        skip,
        asked,
        resume_cursor,
        sorted,
        window,
        continuable,
    })
}

fn execute_find(
    state: &SharedState,
    resolved: &kimmy_storage::Resolved,
    prepared: &PreparedFind,
    made: Made,
    covers_written: usize,
    held: Held<'_>,
) -> Result<FindOutput, ApiError> {
    let meta = &resolved.meta;
    let PreparedFind {
        filter,
        sort,
        projection,
        limit,
        skip,
        asked,
        resume_cursor,
        sorted,
        window,
        continuable,
    } = prepared;
    let (limit, skip, sorted, window, continuable) =
        (*limit, *skip, *sorted, *window, *continuable);

    let mut covers = CoversHeld::new(state.aggregate_memory(), asked.len(), covers_written);
    // What a page holds is what it answers: the projection is applied where a document is visited,
    // and what is left of the document is written there too, so that neither a stored document
    // (ADR-150) nor a decoded one (ADR-322) is ever held for the page. How many documents each path
    // shapes to fill it differs, and each branch says which.
    let mut page = Page::new(&held, made, limit);

    // The `_id` of the last document put into an `_id`-ordered page, kept
    // beside it rather than read back out of it (ADR-150).
    let mut last_id: Option<bson::Bson> = None;
    // The sorted cursor for the last document put into an index-ordered page.
    let mut sorted_next: Option<kimmy_core::SortedCursor> = None;

    let stats = if sorted {
        let sorted_cursor = match resume_cursor {
            ResumeCursor::Sorted(c) => Some(c),
            _ => None,
        };
        // A sort has to see every match before it can page, but it need
        // not *hold* every match: the `skip + limit` least are all it can
        // return, so that is all it keeps (ADR-098). The window has a
        // ceiling for the same reason `limit` has one, and it is refused
        // rather than clamped because a clamped `skip` would silently
        // return a different page from the one asked for.
        if window > MAX_SORT_WINDOW {
            return Err(ApiError::bad_request(format!(
                "a sorted find holds `skip + limit` documents while it sorts, which may not \
                     exceed {MAX_SORT_WINDOW} (got {window}). To page deeper, sort by \
                     {{\"_id\": 1}} and follow `nextCursor`, or narrow the filter on the sort \
                     field to where the last page ended"
            )));
        }
        // Stream directly in index order when no primary-key lookup applies and a
        // non-multikey index satisfies the exact sort order (including its `_id`
        // tie-break). The storage scan re-checks `multikey`, index definition, and
        // that the unkeyed run is empty inside its read snapshot; `None` falls
        // through to `TopK` on page 1 (no `nextCursor`) or refuses with `400` when
        // continuing a sorted cursor.
        let index_ordered = plan_sort_access(filter, sort, &meta.indexes);
        let streamed = if let Some((p, sort_order)) = index_ordered {
            let expected_fp =
                meta.index_by_id(p.index_id).zip(plan::normalize_sort(sort)).map(|(idx, norm)| {
                    kimmy_core::sort_fingerprint(
                        idx,
                        &norm,
                        sort_order.reverse,
                        sort_order.tie_descending,
                    )
                });
            if let Some(sc) = sorted_cursor {
                let Some(fp) = expected_fp else {
                    return Err(ApiError::bad_request(
                        "this sorted cursor cannot be continued for the requested `sort`; \
                             restart paging without a cursor",
                    ));
                };
                if sc.sort_fingerprint() != fp {
                    return Err(ApiError::bad_request(
                        "this cursor does not match the requested `sort` or backing index; \
                             restart paging without a cursor",
                    ));
                }
            }
            let _work = crate::limits::work_scope(state);
            crate::request_memory::settle();
            let mut examined = 0usize;
            let mut matched = 0usize;
            let mut seen = 0usize;
            let mut refused: Option<ApiError> = None;
            let mut last_pos: Option<(Vec<u8>, Vec<u8>)> = None;
            let scan = kimmy_storage::IndexScan {
                index_id: p.index_id,
                ranges: &p.ranges,
                both_bounds: p.both_bounds,
                exact: p.exact,
            };
            let delivery = kimmy_storage::CandidateOrder::IndexOrder {
                reverse: sort_order.reverse,
                tie_descending: sort_order.tie_descending,
                after: sorted_cursor.map(|c| (c.index_key(), c.doc_key())),
            };
            let outcome = kimmy_storage::blocking(|| {
                state.engine.visit_index_candidates_keyed_versioned_held(
                    meta,
                    &scan,
                    delivery,
                    kimmy_storage::WalkScope::Request,
                    kimmy_storage::ScanExtras { hold: None, asked },
                    |index_key, doc_key, version, doc| {
                        if matched == window {
                            return Ok(false);
                        }
                        examined += 1;
                        if filter::matches(filter, &doc)? {
                            matched += 1;
                            seen += 1;
                            if seen > skip {
                                if continuable {
                                    last_pos = Some((index_key.to_vec(), doc_key.to_vec()));
                                }
                                let shaped = match projection.as_ref() {
                                    None => Ok(doc),
                                    Some(projection) => projection.project(filter, &doc),
                                };
                                match shaped {
                                    Ok(shaped) => {
                                        covers.hold()?;
                                        covers.write(1)?;
                                        page.put(version, shaped)?;
                                    }
                                    Err(e) => {
                                        refused.get_or_insert(e.into());
                                    }
                                }
                            }
                        }
                        Ok(matched < window)
                    },
                )
            })?;
            if let Some(outcome) = outcome {
                if let Some(e) = refused {
                    return Err(e);
                }
                if continuable && let Some((fp, (index_key, doc_key))) = expected_fp.zip(last_pos) {
                    sorted_next = Some(kimmy_core::SortedCursor::new(
                        fp,
                        resolved.visible,
                        index_key,
                        doc_key,
                    ));
                }
                let stats = QueryStats {
                    index: Some(p.index_name),
                    fields_used: p.fields_used,
                    examined,
                    matched,
                    probes: p.ranges.len(),
                    index_entries: Some(outcome.entries),
                    unkeyed: Some(outcome.unkeyed),
                    id_lookup: false,
                    sort_by_index: true,
                    live_count: false,
                    index_covered: false,
                };
                Some(stats)
            } else if sorted_cursor.is_some() {
                return Err(ApiError::bad_request(
                    "this sorted cursor cannot be continued because the backing index was \
                         changed, became multikey, or contains unkeyed documents; restart paging \
                         without a cursor",
                ));
            } else {
                None
            }
        } else if sorted_cursor.is_some() {
            return Err(ApiError::bad_request(
                "this sorted cursor cannot be continued because no eligible non-multikey \
                     index matches the requested `sort`; restart paging without a cursor",
            ));
        } else {
            None
        };
        if let Some(stats) = streamed {
            stats
        } else {
            // Ties are broken by `_id`, which is the order the scan used to
            // feed a stable sort — so the page is the one the full sort gave,
            // whatever order the matches arrive in.
            let order = with_id_tiebreak(sort);
            let mut top = TopK::new(window, &order, projection.as_ref(), filter);
            // A sort key that reads a position beside a field of that name is refused, with the
            // keys of every match taken before any is compared (the reference's 16746).
            // Under `blocking` also where the documents are read by `_id`: the keys that are
            // held can wait for memory.
            let stats = kimmy_storage::blocking(|| {
                visit_matching_versions_until(
                    state,
                    meta,
                    filter,
                    Order::Any,
                    None,
                    asked,
                    |seen, doc| {
                        let held = top.heap.len();
                        top.offer(seen, doc, |doc, keys| page.keep(doc, keys))?;
                        if top.heap.len() > held {
                            covers.hold()?;
                        }
                        Ok(true)
                    },
                )
                .and_then(|stats| {
                    let (held, dropped) = (top.heap.len(), skip.min(top.heap.len()));
                    covers.let_go(dropped);
                    covers.write(held - dropped)?;
                    Ok(stats)
                })
            })?;
            // The window shaped `skip + limit` documents and `skip` of them
            // are dropped here, with any refusal they hold. Nothing cheaper
            // is available: which matches the offset steps over is not known
            // until the sort is done, and the alternative — holding stored
            // documents and projecting the survivors — is the thing this
            // record is about.
            let sorted: Vec<(_, Kept<'_>)> = top.into_sorted(skip)?;
            kimmy_storage::blocking(|| {
                sorted.into_iter().try_for_each(|(seen, kept)| page.put_kept(seen, kept))
            })?;
            stats
        }
    } else {
        // What is skipped is counted past, not held — and not shaped
        // either: matches arrive in the order they will be returned in,
        // so this path knows a match is skipped before it would project
        // it, and projects exactly the documents the page returns.
        let mut seen = 0usize;
        let mut refused: Option<ApiError> = None;
        // A range that is inexact is read whole to put its documents in `_id` order, and
        // the keys it holds while it does are held to the node's memory pool (ADR-269),
        // under the request's limit: a filter that rejects most candidates makes the walk
        // go on to passes that double, up to the whole range. A pass that stays within
        // the window, as the page of documents does, is not charged, so a `find` that
        // accepts what it reads never asks the pool; the first pass that goes past it
        // makes the lease, and a read that takes another path never does.
        let keys = IndexKeys {
            page: Some(&held),
            ..IndexKeys::of_a_find(state.aggregate_memory(), window)
        };
        let bounds =
            ScanBounds { stop_after: Some(window), want: Some(window), hold: Some(&keys), asked };
        let id_after = match resume_cursor {
            ResumeCursor::Id(c) => Some(c.key()),
            _ => None,
        };
        let stats = visit_matching_bounded(
            state,
            meta,
            filter,
            Order::ById { after: id_after },
            bounds,
            |found, doc| {
                seen += 1;
                if seen > skip {
                    if continuable {
                        last_id = doc.get(kimmy_storage::ID_FIELD).cloned();
                    }
                    // Moved rather than shaped when there is no
                    // projection: `shape::project(None, ..)` is a clone,
                    // and an unprojected page has no reason to copy the
                    // document it was handed.
                    let shaped = match projection.as_ref() {
                        None => Ok(doc),
                        Some(projection) => projection.project(filter, &doc),
                    };
                    match shaped {
                        Ok(shaped) => {
                            covers.hold()?;
                            covers.write(1)?;
                            page.put(found, shaped)?;
                        }
                        Err(e) => {
                            refused.get_or_insert(e.into());
                        }
                    }
                }
                Ok(true)
            },
        )?;
        if let Some(e) = refused {
            return Err(e);
        }
        stats
    };

    let Page { text, values, count, stamps: page_stamps, .. } = page;
    let next = if continuable && count == limit {
        match sorted_next {
            Some(sc) => Some(kimmy_core::CursorToken::Sorted(sc)),
            None => {
                next_cursor(last_id.as_ref(), resolved.visible).map(kimmy_core::CursorToken::Id)
            }
        }
    } else {
        None
    };

    let (page, covers) = (held.into_lease()?, covers.lease);
    Ok(FindOutput { text, values, count, page_stamps, stats, next, page, covers })
}

/// The page of a `find` as a value, for a caller in the process that does not send it: what it
/// takes is held to the account of the pages ([`crate::limits::PageMemory`]) until this returns.
pub fn find(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    params: FindParams,
) -> Result<Value, ApiError> {
    prepare_value_find(state, auth, db, coll, params)?.held(|_| 0).map(|(body, _)| body)
}

/// A `find` for a caller that sends the value: authorized and prepared once, and then made as a
/// small one ([`Self::small`]), with room of the large answers ([`Self::held`]), or both. `written`
/// counts the bytes the caller will make of one document of the answer, all that are alive
/// together: they are charged before the value is handed over.
pub struct ValueFind<'a> {
    state: &'a SharedState,
    resolved: kimmy_storage::Resolved,
    prepared: PreparedFind,
    stamps: bool,
    explain: bool,
    span: tracing::Span,
}

pub fn prepare_value_find<'a>(
    state: &'a SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    mut params: FindParams,
) -> Result<ValueFind<'a>, ApiError> {
    let span = op_span("find", db, Some(coll));
    let (resolved, prepared) = span.in_scope(|| {
        let resolved = authorize_resolved(state, auth, Action::Read, db, coll)?;
        let filter = parse_filter_by_id(params.filter.take());
        let prepared = prepare_find(state, &resolved, db, coll, filter, &params)?;
        Ok::<_, ApiError>((resolved, prepared))
    })?;
    let (stamps, explain) = (params.stamps, params.explain);
    Ok(ValueFind { state, resolved, prepared, stamps, explain, span })
}

impl ValueFind<'_> {
    /// The value, and the lease that holds what it takes, and what is written from it, in the
    /// account of the pages (ADR-322); `None` for a page that is not counted. It is for a caller
    /// that has room of the large answers ([`crate::room_to_send`]) and sends the value
    /// ([`crate::limits::hold_until_sent`]).
    pub fn held(&self, written: fn(&Value) -> usize) -> Result<(Value, Option<Lease>), ApiError> {
        self.make(written, Held::new(self.state.page_memory()))
    }

    /// The same for a caller that has no such room: `None` where the page is more than a small
    /// one, as soon as that is seen. Of a value that is returned the caller is to ask how long the
    /// answer is that it makes. It is made with a permit of the scans, as a scan over REST is,
    /// unless it reads a few `_id`s only, so that no more are made at one time than there are
    /// permits. The permit goes back before the caller waits for anything.
    pub async fn small(&self, written: fn(&Value) -> usize) -> Result<Option<Value>, ApiError> {
        let few = plan::choose_primary_key(&self.prepared.filter).is_some_and(|keys| {
            is_read_inline(&keys, &self.prepared.filter, self.prepared.asked.len())
        });
        let _permit = if few {
            None
        } else {
            let permit = self.state.walk_permits.acquire().await;
            Some(permit.map_err(|_| ApiError::internal("walk permit semaphore closed"))?)
        };
        let over = std::cell::Cell::new(false);
        let held = Held::small_values(self.state.page_memory(), &over);
        match self.make(written, held) {
            _ if over.get() => Ok(None),
            answer => answer.map(|(answer, _)| Some(answer)),
        }
    }

    fn make(
        &self,
        written: fn(&Value) -> usize,
        held: Held<'_>,
    ) -> Result<(Value, Option<Lease>), ApiError> {
        let _span = self.span.enter();
        let Self { state, resolved, prepared, stamps, explain, .. } = self;
        let made = Made::Values(written);
        let covers_written = std::mem::size_of::<Value>();
        let output = execute_find(state, resolved, prepared, made, covers_written, held)?;

        let mut body = json!({ "documents": [], "count": output.count });
        // Moved: `json!` would copy them.
        body["documents"] = Value::Array(output.values);
        if *stamps {
            // Parallel to `documents` rather than a field inside each one: the
            // document is the caller's data and comes back exactly as stored.
            let stamps: Vec<String> =
                output.page_stamps.iter().map(|s| s.version.encode()).collect();
            body["stamps"] = json!(stamps);
            // For each document, per write asked, whether this member's copy has seen it: read
            // from the record the document came from.
            if !prepared.asked.is_empty() {
                body["covers"] =
                    json!(output.page_stamps.iter().map(|s| &s.covers).collect::<Vec<_>>());
            }
        }
        if let Some(next) = output.next {
            body["nextCursor"] = json!(next.encode());
        }
        if *explain {
            body["explain"] = output.stats.to_json();
        }
        Ok((body, output.page))
    }
}

/// A document as a response, counted among what waits to be sent ([`crate::unsent`]). `rooms` is what
/// its read waited for, if it did.
pub(crate) fn json_counted(
    state: &crate::state::AppState,
    text: crate::limits::ChunkedBody,
    rooms: crate::unsent::Rooms,
    client: Option<std::net::SocketAddr>,
) -> axum::response::Response {
    let (length, pages) = (text.len(), state.page_memory());
    if crate::unsent::Unsent::counts(length) {
        let body = pages.unsent().send_document(text.into_one(), rooms.large, client);
        return json_response_of(length, body);
    }
    json_bytes_response(pages.small().send(text.into_one(), rooms.small, client))
}

pub(crate) fn json_bytes_response(body: impl Into<axum::body::Bytes>) -> axum::response::Response {
    let body = body.into();
    let len = body.len();
    let mut response = axum::response::Response::new(axum::body::Body::from(body));
    response.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static("application/json"),
    );
    response.headers_mut().insert(axum::http::header::CONTENT_LENGTH, len.into());
    response
}

/// `payload` as a response, `hold` kept until its last piece has been taken or it is dropped.
pub(crate) fn json_chunks_response(
    payload: crate::limits::ChunkedBody,
    hold: impl Send + Unpin + 'static,
) -> axum::response::Response {
    let length = payload.len();
    let body = crate::limits::HeldBody::from_chunks(payload.into_chunks(), hold);
    json_response_of(length, axum::body::Body::new(body))
}

/// `body` of `length` bytes as a response.
fn json_response_of(length: usize, body: axum::body::Body) -> axum::response::Response {
    let mut response = axum::response::Response::new(body);
    response.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static("application/json"),
    );
    // The body is sent in pieces; its length is known and said, not chunked.
    response.headers_mut().insert(axum::http::header::CONTENT_LENGTH, length.into());
    response
}

/// HTTP `find` handler body with:
/// 1. Bounded single-snapshot inline covered exact-key fast path streaming raw
///    BSON slices directly through [`crate::json::RawDocJson`] (zero
///    `block_in_place`, zero `bson::Document`, zero `serde_json::Value`).
/// 2. Bounded `walk_permits` semaphore for general `blocking(...)` scans (NOT
///    acquired on `IdLookup` or on the inline covered exact-key fast path).
/// 3. Direct [`crate::json::DocJson`] JSON streaming on the general path so
///    non-covered / projected / sorted `find` avoids building a `Vec<Value>` DOM
///    (ADR-293).
///
/// `client` is who a large page is said to be for where it has to be ended (ADR-322).
pub async fn find_response(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    params: FindParams,
    client: Option<std::net::SocketAddr>,
) -> Result<axum::response::Response, ApiError> {
    use tracing::Instrument;
    find_response_inner(state, auth, db, coll, params, client)
        .instrument(op_span("find", db, Some(coll)))
        .await
}

async fn find_response_inner(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    mut params: FindParams,
    client: Option<std::net::SocketAddr>,
) -> Result<axum::response::Response, ApiError> {
    auth.require(Action::Read, db, Some(coll))?;
    if kimmy_core::is_hidden_name(coll) {
        return Err(kimmy_core::Error::CollectionNotFound {
            db: db.to_string(),
            collection: coll.to_string(),
        }
        .into());
    }

    // Attempt the single-snapshot inline covered exact-key fast path when all
    // cheap preconditions hold. Any parse error on query parameters skips the
    // fast path so missing collections still report `404` ahead of `400`.
    let mut pre_resolved: Option<kimmy_storage::Resolved> = None;
    let (small, unsent) = (state.page_memory().small(), state.page_memory().unsent());
    let mut rooms = Rooms::default();
    let mut waited_large = false;
    // It is read once, also where the fast path then does not serve it.
    let filter = parse_filter_by_id(params.filter.take());
    let limit = params.limit.unwrap_or(DEFAULT_LIMIT).min(MAX_LIMIT);
    let skip = params.skip.unwrap_or(0);
    if params.projection.is_none()
        && !params.explain
        && !kimmy_core::vector_meta::is_shadow(coll)
        && skip.saturating_add(limit) <= kimmy_storage::INLINE_COVERED_FIND_CAP
        && let Ok((filter, _)) = &filter
        && let Some((asked, id_cursor)) = try_prepare_inline_covered(filter, &params, skip)
        && !covers_are_charged(asked.len(), limit)
    {
        let continuable = skip == 0;
        // On a worker, so no more pages than there are workers are made past the bound.
        if !small.has_room(client) {
            rooms.small = small.turn(client, crate::limits::ANSWER_CHUNK_BYTES).await;
        }
        // What the page is held in goes before the request waits for anything.
        let made_larger = {
            // Where its connection has no room, only a small page is made here.
            let over = std::cell::Cell::new(false);
            let as_small = !unsent.has_room(client);
            let held = if as_small {
                Held::small(state.page_memory(), &over).with_stamps_behind(params.stamps)
            } else {
                Held::new(state.page_memory())
            };
            let mut page = Page::new(&held, Made::Text, limit);
            let page_params = kimmy_storage::CoveredExactPageParams {
                after: id_cursor.as_ref().map(|c| c.key()),
                cursor_bound_at: id_cursor.as_ref().and_then(|c| c.bound_at()),
                skip,
                limit,
                stamps: params.stamps,
                asked: &asked,
                continuable,
            };
            let outcome = {
                let _work = crate::limits::work_scope(state);
                state.engine.read_covered_exact_page(
                    db,
                    coll,
                    page_params,
                    kimmy_storage::WalkScope::Request,
                    |meta| {
                        plan::plan_covered_exact_find(filter, &meta.indexes).map(|p| {
                            kimmy_storage::CoveredExactKey { index_id: p.index_id, key: p.key }
                        })
                    },
                    |_doc_key, raw_bson, doc_seen| {
                        let raw_doc = bson::RawDocument::from_bytes(raw_bson).map_err(|e| {
                            kimmy_storage::StorageError::Corrupt(format!(
                                "corrupt document bson: {e}"
                            ))
                        })?;
                        page.put_stored(raw_doc).map_err(|e| match e {
                            kimmy_core::Error::Serialization(e) => {
                                kimmy_storage::StorageError::Corrupt(format!(
                                    "json serialization failed: {e}"
                                ))
                            }
                            refused => refused.into(),
                        })?;
                        if let Some(seen) = doc_seen {
                            page.seen(seen)?;
                        }
                        Ok(())
                    },
                )
            };
            let outcome = match outcome {
                // It is made below, in its turn among the large ones: that was the one try as a
                // small one. Nothing of the other room is kept meanwhile.
                Err(_) if over.get() => None,
                outcome => Some(outcome.map_err(|e| map_collection_err(state, db, coll, e))?),
            };

            match outcome {
                None => true,
                Some(kimmy_storage::CoveredExactPageOutcome::Served {
                    resolved,
                    count,
                    last_doc_key,
                }) => {
                    let next = last_doc_key.map(|key| {
                        kimmy_core::CursorToken::Id(kimmy_core::Cursor::from_key_bound(
                            key,
                            resolved.visible,
                        ))
                    });
                    let Page { mut text, stamps, .. } = page;
                    let behind = Behind {
                        count,
                        stamps: params.stamps.then_some(&stamps[..]),
                        covers: !asked.is_empty(),
                        next: next.map(|next| next.encode()),
                        explain: None,
                    };
                    behind.write(&mut text)?;
                    if as_small && text.len() > crate::limits::ANSWER_CHUNK_BYTES {
                        true
                    } else {
                        return Ok(find_text_response(
                            state,
                            text,
                            held.into_lease()?,
                            None,
                            rooms,
                            client,
                        ));
                    }
                }
                Some(kimmy_storage::CoveredExactPageOutcome::Fallback(resolved)) => {
                    if state
                        .engine
                        .vector_shadow_is_unsettled(&resolved.meta.db, &resolved.meta.name)?
                    {
                        return Err(ApiError::vectors_settling(db, coll));
                    }
                    pre_resolved = Some(resolved);
                    false
                }
            }
        };
        if made_larger {
            rooms.small = None;
            rooms.large = Some(unsent.turn(client, crate::unsent::TURN_BYTES).await);
            waited_large = true;
        }
    }

    let resolved = match pre_resolved {
        Some(resolved) => resolved,
        None => collection_via(state, db, coll, For::Reading)?,
    };
    let prepared = prepare_find(state, &resolved, db, coll, filter, &params)?;
    if prepared.sorted && prepared.window > MAX_SORT_WINDOW {
        return Err(ApiError::bad_request(format!(
            "a sorted find holds `skip + limit` documents while it sorts, which may not exceed \
             {MAX_SORT_WINDOW} (got {}). To page deeper, sort by {{\"_id\": 1}} and follow \
             `nextCursor`, or narrow the filter on the sort field to where the last page ended",
            prepared.window
        )));
    }

    // Bound concurrent blocking scans via `walk_permits`. Primary-key lookups
    // (`IdLookup`) bypass the semaphore, and run inline without `blocking(...)`
    // where the filter asks for nothing but a few `_id`s.
    //
    // What waits to be sent has a bound as well (ADR-326), and is asked for with the permit in hand:
    // no more pages are made past it than there are permits. Nobody knows how long the answer will
    // be. So where there is no room of the larger answers the read does not wait for it, but is made
    // as a small one, and only one that turns out larger is let go and stands in line. Who waits for
    // room has no permit, and of the two kinds it does not keep the one while it waits for the other.
    let by_id = plan::choose_primary_key(&prepared.filter);
    let (stamps, explain) = (params.stamps, params.explain);
    // The JSON is not needed any more, and the read may go on for long.
    drop(params);
    // The whole answer, from as many documents as `held` lets it have.
    let find = |held: Held<'_>| -> Result<_, ApiError> {
        let output = execute_find(state, &resolved, &prepared, Made::Text, COVERS_IN_A_BODY, held)?;
        let FindOutput { mut text, count, page_stamps, stats, next, page, mut covers, .. } = output;
        let behind = Behind {
            count,
            stamps: stamps.then_some(&page_stamps[..]),
            covers: !prepared.asked.is_empty(),
            next: next.map(|next| next.encode()),
            explain: explain.then(|| stats.to_json()),
        };
        behind.write(&mut text)?;
        if let Some(covers) = &mut covers {
            let listed = page_stamps.iter().map(|seen| seen.covers.len()).sum();
            drop(page_stamps);
            covers.release(listed);
        }
        Ok((text, page, covers))
    };
    // How often this goes round is bounded, because a room that was waited for is kept: at most
    // one wait for small room, one try as a small one, and one turn in the line for large room
    // (`waited_large`), after which the answer keeps that room. A scan asks for small room before
    // its first try (at most 2 `find` calls); a read by `_id` asks behind its first when small
    // room is short, and does not take large room without waiting again (at most 3 `find` calls).
    // The permit is kept until the answer is there.
    let ((text, page, covers), _permit) = loop {
        let permit = match &by_id {
            Some(keys) => {
                // On a worker there are as many at one time as there are workers.
                if rooms.large.is_none()
                    && rooms.small.is_none()
                    && !is_read_inline(keys, &prepared.filter, prepared.asked.len())
                {
                    rooms.large = unsent.room_now(client, crate::unsent::TURN_BYTES);
                }
                None
            }
            None => {
                let permit = state
                    .walk_permits
                    .acquire()
                    .await
                    .map_err(|_| ApiError::internal("walk permit semaphore closed"))?;
                // Who has room of the large answers needs none of the small ones.
                if rooms.large.is_none() && rooms.small.is_none() && !small.has_room(client) {
                    drop(permit);
                    rooms.small = small.turn(client, crate::limits::ANSWER_CHUNK_BYTES).await;
                    continue;
                }
                Some(permit)
            }
        };
        let over = std::cell::Cell::new(false);
        let as_small = rooms.large.is_none() && !unsent.has_room(client);
        let found = find(if as_small {
            Held::small(state.page_memory(), &over).with_stamps_behind(stamps)
        } else {
            Held::new(state.page_memory())
        });
        // Only the length of the answer says that it is not a small one.
        let more_than_small = over.get()
            || matches!(&found, Ok((text, ..)) if text.len() > crate::limits::ANSWER_CHUNK_BYTES);
        if as_small && more_than_small {
            drop((found, permit));
            rooms.small = None;
            rooms.large = Some(unsent.turn(client, crate::unsent::TURN_BYTES).await);
            waited_large = true;
            continue;
        }
        let found = found?;
        let length = found.0.len();
        // Only a large room that was waited for keeps a small answer; one taken without waiting is
        // given back so unread small answers stay in `Small` and never fill `Unsent`.
        if !waited_large && !crate::unsent::Unsent::counts(length) {
            rooms.large = None;
        }
        let has_its_room = rooms.large.is_some() || rooms.small.is_some();
        // A scan is not done twice for the small room: it asked before.
        if has_its_room || by_id.is_none() || small.has_room_for(client, length) {
            break (found, permit);
        }
        drop((found, permit));
        rooms.small = small.turn(client, length).await;
    };
    Ok(find_text_response(state, text, page, covers, rooms, client))
}

/// The answer of a `find`. It is in pieces, and what it takes is held until it has been sent, as
/// the answer of an aggregation is. `rooms` is what its read waited for ([`crate::unsent`]).
fn find_text_response(
    state: &SharedState,
    text: crate::limits::ChunkWriter,
    page: Option<Lease>,
    covers: Option<Lease>,
    rooms: Rooms,
    client: Option<std::net::SocketAddr>,
) -> axum::response::Response {
    let (body, pages) = (text.finish(), state.page_memory());
    let length = body.len();
    match page {
        Some(room) => {
            let body = crate::limits::HeldBody::from_chunks(body.into_chunks(), covers);
            json_response_of(length, pages.send(body, room, client))
        }
        None if crate::unsent::Unsent::counts(length) => {
            let body = crate::limits::HeldBody::from_chunks(body.into_chunks(), covers);
            json_response_of(length, pages.unsent().send(body, rooms.large, client))
        }
        None => {
            let answer = match rooms.large {
                // Made in the large room, it is counted there until it is sent.
                Some(room) => {
                    room.resize(length);
                    crate::unsent::on_its_way(body.into_one(), room)
                }
                None => pages.small().send(body.into_one(), rooms.small, client),
            };
            json_bytes_response(match covers {
                Some(covers) => crate::unsent::on_its_way(answer, covers),
                None => answer,
            })
        }
    }
}

/// Optimistically parse the fields needed by the inline covered exact-key fast
/// path. Returns `None` on any syntax error or ineligible shape so the caller
/// falls through to the general path (which preserves `404`-before-`400` order).
fn try_prepare_inline_covered(
    filter: &filter::Filter,
    params: &FindParams,
    skip: usize,
) -> Option<(Vec<kimmy_core::Stamp>, Option<kimmy_core::Cursor>)> {
    if let Some(sort_val) = &params.sort {
        let sort_doc = json_to_document(sort_val).ok()?;
        let sort = shape::parse_sort(&sort_doc).ok()?;
        if !sort.is_empty() && !sort_is_id_ascending(&sort) {
            return None;
        }
    }
    if filter.is_unfiltered() || plan::choose_primary_key(filter).is_some() {
        return None;
    }
    let asked = match params.covers.as_deref() {
        None => Vec::new(),
        Some(_) if !params.stamps => return None,
        Some(raw) => parse_covers(raw).ok()?,
    };
    let id_cursor = match &params.cursor {
        None => None,
        Some(_) if skip > 0 => return None,
        Some(raw) => match kimmy_core::CursorToken::decode(raw).ok()? {
            kimmy_core::CursorToken::Id(c) => Some(c),
            kimmy_core::CursorToken::Sorted(_) => return None,
        },
    };
    Some((asked, id_cursor))
}

/// A caller's `if_stamp`, decoded against the collection it is for: a stamp token for a `document`
/// collection, an etag token for a `field` one. The other kind is refused, so a caller is never
/// held to a weaker condition than it asked for (a stamp does not name a merged state).
/// `None` when the write is unconditional.
fn parse_if_version(
    meta: &CollectionMeta,
    raw: Option<&str>,
) -> Result<Option<kimmy_core::DocVersion>, ApiError> {
    let Some(raw) = raw else { return Ok(None) };
    let version =
        kimmy_core::DocVersion::decode(raw).map_err(|_| ApiError::malformed_stamp(raw))?;
    match (meta.merge_policy, &version) {
        (kimmy_core::MergePolicy::Field, kimmy_core::DocVersion::Stamp(_)) => {
            Err(ApiError::bad_request(
                "`if_stamp` is a stamp, and a collection with merge policy `field` takes an etag: \
                 use the `etag` a read or write of it answered",
            ))
        }
        (kimmy_core::MergePolicy::Document, kimmy_core::DocVersion::Etag(..)) => {
            Err(ApiError::bad_request(
                "`if_stamp` is an etag, which names a document of a collection with merge policy \
                 `field`; this collection's versions are stamps",
            ))
        }
        _ => Ok(Some(version)),
    }
}

/// A write's answer carries the version it produced: its `stamp`, and under `field` the `etag`
/// that a conditional write names.
fn put_version(body: &mut Value, version: kimmy_core::DocVersion) {
    body["stamp"] = json!(version.stamp().encode());
    if let kimmy_core::DocVersion::Etag(..) = version {
        body["etag"] = json!(version.encode());
    }
}

/// Whether a sort specification is exactly `_id` ascending.
fn sort_is_id_ascending(sort: &[shape::SortKey]) -> bool {
    matches!(sort, [key] if key.path == kimmy_storage::ID_FIELD && !key.descending)
}

/// The cursor pointing just past a page's last document.
///
/// Takes the `_id` rather than the document, because the page holds projected
/// documents and a projection may have dropped `_id` from them (ADR-150).
/// Reading it back out of the page would have made `{"_id": 0}` a walk that
/// ended after one page, silently and looking like the end of the collection.
///
/// Built from the stored key; the token the client is given is its base64
/// (`kimmy_core::Cursor::encode`).
fn next_cursor(
    last: Option<&bson::Bson>,
    bound_at: Option<kimmy_core::Stamp>,
) -> Option<kimmy_core::Cursor> {
    let id = DocId::try_from_bson(last?).ok()?;
    let key = kimmy_core::keyenc::encode(&id.to_bson()).ok()?;
    Some(kimmy_core::Cursor::from_key_bound(key, bound_at))
}

/// A sort with `_id` ascending as its final key, unless it already sorts by
/// `_id`.
///
/// That makes the order total — `_id` is unique — and it is exactly the order
/// the old path produced: a stable sort over matches that arrived in `_id`
/// order. Stated as a key rather than relied on as a property of the input,
/// so the bounded sort can take its matches in whatever order is cheapest.
fn with_id_tiebreak(sort: &[shape::SortKey]) -> Vec<shape::SortKey> {
    let mut order = sort.to_vec();
    if !order.iter().any(|key| key.path == kimmy_storage::ID_FIELD) {
        order.push(shape::SortKey::new(kimmy_storage::ID_FIELD, false));
    }
    order
}

/// The `n` least of what it is offered, under a total order.
///
/// A sorted `find` used to collect every match and sort the lot, so its
/// memory was the size of the match set. This holds `skip + limit`: the
/// largest held sits at the top of a max-heap, and an offer that would not
/// displace it is dropped on the spot. The key list the caller has made total
/// with [`with_id_tiebreak`] is what orders it — a heap under a partial order
/// would return a page that depended on arrival order.
///
/// **What it holds of a match is its sort keys and its projected document**,
/// never the stored one (ADR-150). The keys are `shape::sort_keys`, which is
/// what `shape::compare` reads out of a document and nothing more, so
/// `shape::compare_keys` over them is the same ordering the document
/// comparison gave. The projection is applied only once a match is being
/// kept: an offer the heap turns away costs the keys and nothing else. What
/// is kept of the projected document is the caller's to say (`D`).
struct TopK<'a, D = bson::Document> {
    n: usize,
    order: &'a [shape::SortKey],
    projection: Option<&'a shape::FindProjection>,
    /// The filter the matches satisfied, which a positional projection reads.
    filter: &'a filter::Filter,
    heap: std::collections::BinaryHeap<Ranked<'a, D>>,
}

/// One held match: what ranks it, and what it will return.
struct Ranked<'a, D> {
    order: &'a [shape::SortKey],
    stamp: kimmy_storage::Seen,
    keys: Vec<bson::Bson>,
    /// The shaped document, or why it cannot be shaped. A refusal is held with
    /// the match it belongs to and raised only if that match is on the page
    /// (`TopK::into_sorted`): a document the window drops, or that `skip`
    /// steps over, is never shown to the caller, so it is not judged.
    doc: Result<D, kimmy_core::Error>,
    /// The keys, counted to what the request's expressions hold: a key can be as large as the
    /// document it was read from.
    _held: kimmy_query::expr::Holding,
}

impl<D> Ord for Ranked<'_, D> {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        shape::compare_keys(self.order, &self.keys, &other.keys)
    }
}

impl<D> PartialOrd for Ranked<'_, D> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl<D> PartialEq for Ranked<'_, D> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == std::cmp::Ordering::Equal
    }
}

impl<D> Eq for Ranked<'_, D> {}

impl<'a, D> TopK<'a, D> {
    fn new(
        n: usize,
        order: &'a [shape::SortKey],
        projection: Option<&'a shape::FindProjection>,
        filter: &'a filter::Filter,
    ) -> Self {
        Self {
            n,
            order,
            projection,
            filter,
            heap: std::collections::BinaryHeap::with_capacity(n.min(MAX_LIMIT) + 1),
        }
    }

    /// Take `doc` if it is among the least, and what `keep` makes of it. One that it displaces is
    /// let go before.
    fn offer(
        &mut self,
        stamp: impl Into<kimmy_storage::Seen>,
        doc: bson::Document,
        keep: impl FnOnce(bson::Document, &[bson::Bson]) -> kimmy_core::Result<D>,
    ) -> kimmy_core::Result<()> {
        let stamp = stamp.into();
        if self.n == 0 {
            return Ok(());
        }
        let keys = shape::sort_keys(self.order, &doc)?;
        if self.heap.len() == self.n {
            // Would not displace the largest held, so it is dropped where it
            // stands — unprojected, and never a document this window holds.
            let displaces = self.heap.peek().is_some_and(|largest| {
                shape::compare_keys(self.order, &keys, &largest.keys).is_lt()
            });
            if !displaces {
                return Ok(());
            }
            self.heap.pop();
        }
        // Moved rather than shaped when there is no projection:
        // `shape::project(None, ..)` is a clone, and the window may as well
        // hold the document it was handed.
        let mut held = kimmy_query::expr::Holding::default();
        held.hold_read(&keys)?;
        let doc = match self.projection {
            None => Ok(doc),
            Some(projection) => projection.project(self.filter, &doc),
        };
        let doc = match doc {
            Ok(doc) => Ok(keep(doc, &keys)?),
            Err(refused) => Err(refused),
        };
        self.heap.push(Ranked { order: self.order, stamp, keys, doc, _held: held });
        Ok(())
    }

    /// The page: everything held, least first, after `skip`. A projection
    /// refused for a document on the page is the request's error; one refused
    /// for a document the page does not hold is not.
    fn into_sorted(self, skip: usize) -> Result<Vec<(kimmy_storage::Seen, D)>, ApiError> {
        self.heap
            .into_sorted_vec()
            .into_iter()
            .skip(skip)
            .map(|r| r.doc.map(|doc| (r.stamp, doc)).map_err(ApiError::from))
            .collect()
    }
}

pub fn count(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    params: FindParams,
) -> Result<Value, ApiError> {
    let _span = op_span("count", db, Some(coll)).entered();
    let meta = authorize(state, auth, Action::Read, db, coll)?;
    let filter = parse_filter(params.filter)?;
    count_resolved(state, &meta, &filter, params.explain)
}

/// Async HTTP `count` handler body: bounds concurrent blocking storage scans
/// via `state.walk_permits`, while O(1) `live_count` and primary-key `IdLookup`
/// bypass the semaphore (ADR-293).
pub async fn count_async(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    params: FindParams,
) -> Result<Value, ApiError> {
    use tracing::Instrument;
    async move {
        let meta = authorize(state, auth, Action::Read, db, coll)?;
        let filter = parse_filter(params.filter)?;
        let _permit = if !filter.is_unfiltered() && plan::choose_primary_key(&filter).is_none() {
            Some(
                state
                    .walk_permits
                    .acquire()
                    .await
                    .map_err(|_| ApiError::internal("walk permit semaphore closed"))?,
            )
        } else {
            None
        };
        count_resolved(state, &meta, &filter, params.explain)
    }
    .instrument(op_span("count", db, Some(coll)))
    .await
}

fn count_resolved(
    state: &SharedState,
    meta: &CollectionMeta,
    filter: &filter::Filter,
    explain: bool,
) -> Result<Value, ApiError> {
    let stats = if filter.is_unfiltered() {
        // O(1) point lookup from the kept `LIVE_COUNTS` table (no collection walk).
        let count = state.engine.live_count(meta)?;
        QueryStats {
            index: None,
            fields_used: 0,
            examined: 0,
            matched: count as usize,
            probes: 0,
            index_entries: None,
            unkeyed: None,
            id_lookup: false,
            sort_by_index: false,
            live_count: true,
            index_covered: false,
        }
    } else if plan::choose_primary_key(filter).is_none()
        && let Some(covered) = plan::plan_covered_count(filter, &meta.indexes)
    {
        let scan =
            kimmy_storage::CoveredIndexScan { index_id: covered.index_id, ranges: &covered.ranges };
        crate::request_memory::settle();
        let counted = kimmy_storage::blocking(|| {
            let _work = crate::limits::work_scope(state);
            state.engine.count_index_covered(meta, &scan, kimmy_storage::WalkScope::Request)
        })?;
        match counted {
            Some(n) => QueryStats {
                index: Some(covered.index_name),
                fields_used: covered.fields_used,
                examined: 0,
                matched: n,
                probes: covered.ranges.len(),
                index_entries: Some(n),
                unkeyed: Some(0),
                id_lookup: false,
                sort_by_index: false,
                live_count: false,
                index_covered: true,
            },
            None => visit_matching(state, meta, filter, Order::Any, None, |_, _| {})?,
        }
    } else {
        // No early exit — a count must see every match — and nothing kept: each
        // match is counted as it passes the recheck and dropped, in whatever
        // order the access path finds cheapest. Counting used to collect every
        // matching document first, so a count over a large collection cost the
        // memory of the collection (ADR-098).
        visit_matching(state, meta, filter, Order::Any, None, |_, _| {})?
    };

    let mut body = json!({ "count": stats.matched });
    if explain {
        body["explain"] = stats.to_json();
    }
    Ok(body)
}

pub fn get_doc(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    id: &str,
) -> Result<Value, ApiError> {
    get_doc_stamped(state, auth, db, coll, id).map(|(_, doc)| doc)
}

/// A read by id's `covers`: stamp tokens, comma separated, each a write the caller wants to know
/// this member's copy of the document has seen.
pub fn parse_covers(raw: &str) -> Result<Vec<kimmy_core::Stamp>, ApiError> {
    raw.split(',')
        .map(|t| kimmy_core::Stamp::decode(t).map_err(|_| ApiError::malformed_stamp(t)))
        .collect()
}

/// HTTP `GET .../docs/{id}` fast path (ADR-296): resolves the collection and
/// reads the document in a single redb read transaction, streaming raw BSON
/// bytes directly into Extended JSON v2 via [`crate::json::RawDocJson`] without
/// decoding a `bson::Document`, `MergeState` (when `asked` is empty), or
/// intermediate `serde_json::Value` DOM.
///
/// Where the connection of `client` has no room for more that waits to be sent, a document of more
/// than one piece is let go and read again in its turn ([`crate::unsent`]).
pub async fn get_doc_response(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    id: &str,
    covers: Option<&[kimmy_core::Stamp]>,
    client: Option<std::net::SocketAddr>,
) -> Result<axum::response::Response, ApiError> {
    use tracing::Instrument;
    get_doc_response_inner(state, auth, db, coll, id, covers, client)
        .instrument(op_span("get_doc", db, Some(coll)))
        .await
}

async fn get_doc_response_inner(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    id: &str,
    covers: Option<&[kimmy_core::Stamp]>,
    client: Option<std::net::SocketAddr>,
) -> Result<axum::response::Response, ApiError> {
    auth.require(Action::Read, db, Some(coll))?;
    if kimmy_core::is_hidden_name(coll) {
        return Err(kimmy_core::Error::CollectionNotFound {
            db: db.to_string(),
            collection: coll.to_string(),
        }
        .into());
    }
    let doc_id = match parse_id(id) {
        Ok(id) => id,
        Err(err) => {
            // Preserve collection-resolution-before-parse_id error ordering
            // (404 / 503 vectors_settling before 400) without re-running
            // `auth.require` and emitting a duplicate `kimmy::audit` record.
            let _ = collection_via(state, db, coll, For::Reading)?;
            return Err(err);
        }
    };

    let asked = covers.unwrap_or_default();
    let (small, unsent) = (state.page_memory().small(), state.page_memory().unsent());
    let mut rooms = Rooms::default();
    loop {
        // What it has goes back before it waits for the other, or for all of it.
        match read_doc(state, db, coll, (id, &doc_id), asked, &mut rooms.large, client)? {
            Read::Made(answer) => {
                let length = answer.1.len();
                if rooms.small.is_some() || small.has_room_for(client, length) {
                    return doc_response(state, answer, covers.is_some(), rooms, client);
                }
                drop((answer, rooms.large.take()));
                rooms.small = small.turn(client, length).await;
            }
            Read::NoRoom(bytes) => {
                drop(std::mem::take(&mut rooms));
                rooms.large = Some(unsent.turn(client, bytes).await);
            }
        }
    }
}

/// The version of a document, its text, and what it answers to `covers`.
type DocAnswer = (String, crate::limits::ChunkedBody, Vec<bool>);

/// What a read of one document came to.
enum Read {
    Made(DocAnswer),
    /// It is of so many bytes, more than one piece, and the connection has no room for it.
    NoRoom(usize),
}

/// The document `id`. One of more than one piece takes `room` for its length before any of its text
/// is made, unless its read has some.
fn read_doc(
    state: &SharedState,
    db: &str,
    coll: &str,
    (id, doc_id): (&str, &kimmy_core::DocId),
    asked: &[kimmy_core::Stamp],
    room: &mut Option<crate::unsent::Room>,
    client: Option<std::net::SocketAddr>,
) -> Result<Read, ApiError> {
    let unsent = state.page_memory().unsent();
    let mut read = None;
    let outcome = state
        .engine
        .read_versioned_covering_raw(db, coll, doc_id, asked, |version, body_bytes, covers| {
            let raw_doc = bson::RawDocument::from_bytes(body_bytes).map_err(|e| {
                kimmy_storage::StorageError::Corrupt(format!("corrupt document bson: {e}"))
            })?;
            let doc = crate::json::RawDocJson(raw_doc);
            let text =
                doc_text::write(&doc, body_bytes.len(), unsent, room, client).map_err(|e| {
                    kimmy_storage::StorageError::Corrupt(format!("json serialization failed: {e}"))
                })?;
            read = Some(text.map(|text| (version.encode(), text, covers)));
            Ok(())
        })
        .map_err(|e| map_collection_err(state, db, coll, e))?;

    let read = match outcome {
        kimmy_storage::RawDocReadOutcome::Found => read,
        kimmy_storage::RawDocReadOutcome::NotFound => None,
        kimmy_storage::RawDocReadOutcome::Fallback(resolved) => {
            if state.engine.vector_shadow_is_unsettled(&resolved.meta.db, &resolved.meta.name)? {
                return Err(ApiError::vectors_settling(db, coll));
            }
            match state.engine.get_versioned_covering(&resolved.meta, doc_id, asked)? {
                Some((version, doc, answers)) => {
                    let (doc, stored) = (crate::json::DocJson(&doc), doc_text::UNKNOWN);
                    let text = doc_text::write(&doc, stored, unsent, room, client);
                    let text = text.map_err(|e| {
                        ApiError::internal(format!("could not write the answer: {e}"))
                    })?;
                    Some(text.map(|text| (version.encode(), text, answers)))
                }
                None => None,
            }
        }
    };
    match read {
        Some(read) => Ok(read.map_or_else(Read::NoRoom, Read::Made)),
        None => Err(ApiError::not_found(format!("no document with _id {id}"))),
    }
}

fn doc_response(
    state: &SharedState,
    (stamp, text, covers): DocAnswer,
    covers_present: bool,
    rooms: Rooms,
    client: Option<std::net::SocketAddr>,
) -> Result<axum::response::Response, ApiError> {
    let mut response = json_counted(state, text, rooms, client);
    response.headers_mut().insert(
        axum::http::header::ETAG,
        axum::http::HeaderValue::from_str(&format!("\"{stamp}\""))
            .map_err(|_| ApiError::bad_request("the version is not a header value"))?,
    );
    if covers_present {
        let answer = covers.iter().map(bool::to_string).collect::<Vec<_>>().join(",");
        response.headers_mut().insert(
            axum::http::HeaderName::from_static("kimmy-covers"),
            axum::http::HeaderValue::from_str(&answer)
                .map_err(|_| ApiError::bad_request("covers is not a header value"))?,
        );
    }
    Ok(response)
}

/// [`get_doc_stamped`] with `covers`: the answer per asked stamp, in order.
pub fn get_doc_covering(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    id: &str,
    covers: &[kimmy_core::Stamp],
) -> Result<(String, Value, Vec<bool>), ApiError> {
    let _span = op_span("get_doc", db, Some(coll)).entered();
    let meta = authorize(state, auth, Action::Read, db, coll)?;
    let doc_id = parse_id(id)?;
    match state.engine.get_versioned_covering(&meta, &doc_id, covers)? {
        Some((version, doc, answers)) => Ok((version.encode(), document_to_json(&doc), answers)),
        None => Err(ApiError::not_found(format!("no document with _id {id}"))),
    }
}

/// [`get_doc`], with the document's stamp — what the HTTP edge serves as
/// `ETag`, so a read by id and a conditional write by id pair up without a
/// `find`.
pub fn get_doc_stamped(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    id: &str,
) -> Result<(String, Value), ApiError> {
    let _span = op_span("get_doc", db, Some(coll)).entered();
    let meta = authorize(state, auth, Action::Read, db, coll)?;
    let doc_id = parse_id(id)?;
    match state.engine.get_versioned(&meta, &doc_id)? {
        Some((version, doc)) => Ok((version.encode(), document_to_json(&doc))),
        None => Err(ApiError::not_found(format!("no document with _id {id}"))),
    }
}

/// How a query was answered, for `explain`.
pub struct QueryStats {
    pub index: Option<String>,
    pub fields_used: usize,
    pub examined: usize,
    pub matched: usize,
    /// Index ranges scanned: 1 for a plain index plan, several for a `$in`
    /// union, 0 for a collection scan.
    pub probes: usize,
    /// Index entries read, when an index was consulted.
    ///
    /// The measure of how much of the index a query touched, as distinct
    /// from how many documents it examined: an exact probe stopped by
    /// `limit` reads as many entries as documents, while a range that had
    /// to be put in `_id` order reads the whole range however few it
    /// returns. `None` for a scan and for a primary-key lookup. `update` and
    /// `delete` read this the same way `find` and `count` do — their
    /// `explain` runs the same read-only scan (ADR-131) — so it appears
    /// there too whenever an index answers.
    pub index_entries: Option<usize>,
    /// Of `index_entries`, the ones read from the index's unkeyed run:
    /// documents the index could not key, which every scan of it reads and
    /// rechecks whatever the filter asked for (ADR-139). Reported whenever
    /// `index_entries` is, so a client can see the cost of leaving such
    /// documents under the index — zero for an index that keys everything
    /// it holds.
    pub unkeyed: Option<usize>,
    // `undecidableCandidates` stood beside `unkeyedCandidates` from ADR-185 to
    // ADR-238: the entries read from a partial index's undecidable run. The
    // run is gone (a filter decides a `Decimal128` by its exact value), and so
    // is the field, rather than a constant 0 a client would go on reading.
    /// Whether the filter pinned `_id` and was answered by primary-key reads.
    ///
    /// Reported separately from `index` because the primary key is not one: no
    /// index was consulted and none needs to exist. A client tuning a query
    /// wants to see that it took the fast path, not to be told an index it
    /// never created was used.
    pub id_lookup: bool,
    /// Whether the query's `sort` was satisfied directly by the index scan,
    /// streaming candidates in sort order and stopping after `skip + limit`.
    pub sort_by_index: bool,
    /// Whether an unfiltered `count` was answered in O(1) from the kept
    /// `LIVE_COUNTS` table without walking the collection.
    pub live_count: bool,
    /// Whether a filtered `count` was answered directly from `INDEX_ENTRIES`
    /// without reading or decoding any documents from `DOCS`.
    pub index_covered: bool,
}

impl QueryStats {
    pub fn to_json(&self) -> Value {
        let strategy = if self.live_count {
            "liveCount"
        } else if self.id_lookup {
            "idLookup"
        } else {
            match (&self.index, self.probes) {
                (None, _) => "collectionScan",
                // A union of equality probes is a different shape of work from
                // one range scan, and the difference is what `$in` planning
                // bought — so it is named rather than folded into "index".
                (Some(_), n) if n > 1 => "indexUnion",
                (Some(_), _) => "index",
            }
        };
        let mut out = json!({
            "strategy": strategy,
            "index": self.index,
            "indexFieldsUsed": self.fields_used,
            "documentsExamined": self.examined,
            "documentsMatched": self.matched,
        });
        if self.probes > 1 {
            out["probes"] = json!(self.probes);
        }
        if let Some(entries) = self.index_entries {
            out["indexEntriesRead"] = json!(entries);
        }
        if let Some(unkeyed) = self.unkeyed {
            out["unkeyedCandidates"] = json!(unkeyed);
        }
        if self.sort_by_index {
            out["sortByIndex"] = json!(true);
        }
        if self.index_covered {
            out["indexCovered"] = json!(true);
        }
        out
    }
}

/// Gather the documents matching a filter, through an index when one applies.
///
/// The index only narrows the candidate set — **every candidate is re-checked
/// against the full filter**, because an index answers "might match" and only
/// the filter decides. Skipping that recheck is how index-backed queries start
/// returning documents that do not match.
///
/// A convenience over [`visit_matching`] for a caller that wants the matches
/// as a list; `find` and `count` do not, and go to the visitor directly.
pub fn collect_matching(
    state: &SharedState,
    meta: &CollectionMeta,
    filter: &filter::Filter,
    stop_after: Option<usize>,
) -> Result<(Vec<bson::Document>, QueryStats), ApiError> {
    let (matched, stats) = collect_matching_stamped_after(state, meta, filter, stop_after, None)?;
    Ok((matched.into_iter().map(|(_, doc)| doc).collect(), stats))
}

/// [`collect_matching`], carrying each document's stamp and resuming strictly
/// after an encoded document key, in `_id` order.
pub fn collect_matching_stamped_after(
    state: &SharedState,
    meta: &CollectionMeta,
    filter: &filter::Filter,
    stop_after: Option<usize>,
    after: Option<&[u8]>,
) -> Result<(Vec<(kimmy_core::Stamp, bson::Document)>, QueryStats), ApiError> {
    let mut matched = Vec::new();
    let stats =
        visit_matching(state, meta, filter, Order::ById { after }, stop_after, |stamp, doc| {
            matched.push((stamp, doc));
        })?;
    Ok((matched, stats))
}

/// The order a read wants its matches in.
#[derive(Clone, Copy, Debug)]
pub enum Order<'a> {
    /// `_id` ascending, resuming strictly after an encoded document key — the
    /// order a page is returned in and a cursor resumes from.
    ///
    /// `after` is a stored key: a client's token is read by
    /// `kimmy_core::Cursor::decode`.
    ById { after: Option<&'a [u8]> },
    /// Whichever order the access path finds cheapest. For a count, which
    /// has no order, or a sort, which imposes its own.
    Any,
}

/// The recheck, the count, and the stop — one place, whichever path feeds it.
struct Recheck<'a, F> {
    filter: &'a filter::Filter,
    stop_after: Option<usize>,
    examined: usize,
    matched: usize,
    visit: F,
}

impl<F: FnMut(kimmy_storage::Seen, bson::Document) -> kimmy_core::Result<bool>> Recheck<'_, F> {
    /// Examine one candidate; whether the scan should go on.
    ///
    /// The bound is checked **before** a candidate is considered, not after
    /// one has already been handed to `visit`. Checked after, a `stop_after`
    /// of zero let the first match through before the bound could ever
    /// refuse it — a `limit: 0` page came back holding one document instead
    /// of none, whenever the very first candidate the scan examined happened
    /// to match.
    ///
    /// `Err` when the filter's `$expr` cannot be evaluated against the
    /// candidate, which ends the scan and fails the read (ADR-206).
    fn take(
        &mut self,
        version: kimmy_storage::Seen,
        doc: bson::Document,
    ) -> kimmy_core::Result<bool> {
        if self.stop_after == Some(self.matched) {
            return Ok(false);
        }
        self.examined += 1;
        if filter::matches(self.filter, &doc)? {
            self.matched += 1;
            // The visitor may end the scan, or fail it (the memory an aggregation's source
            // read holds, ADR-269): the document that passes the limit is the last read.
            if !(self.visit)(version, doc)? {
                return Ok(false);
            }
        }
        Ok(!self.stop_after.is_some_and(|n| self.matched >= n))
    }
}

/// How a filter will be answered, decided from the filter and the collection's
/// index definitions alone: no document and no index entry is read to decide.
///
/// `visit_matching` and an aggregate's `explain` both ask this and nothing else,
/// so what `explain` reports is what the read does, by construction (ADR-221).
#[derive(Debug)]
pub(crate) enum Access {
    /// The filter pins `_id`: these encoded keys are read from the primary key.
    IdLookup(plan::PrimaryKeyPlan),
    /// An index narrows the candidates.
    Index(plan::IndexPlan),
    /// Every document of the collection.
    Scan,
}

/// Choose the access path: the primary key first, then an index, then the
/// collection.
pub(crate) fn plan_access(filter: &filter::Filter, indexes: &[kimmy_storage::IndexMeta]) -> Access {
    if let Some(pk) = plan::choose_primary_key(filter) {
        return Access::IdLookup(pk);
    }
    match plan::choose(filter, indexes) {
        Some(index) => Access::Index(index),
        None => Access::Scan,
    }
}

/// Choose a secondary index whose native entry order satisfies `sort` (including its `_id`
/// tie-break) without gathering or re-sorting matches. Shared between `find`, `scan_pipeline`,
/// and `explain::aggregate_explain_with_limits` (ADR-221) so planning and execution agree.
pub(crate) fn plan_sort_access(
    filter: &filter::Filter,
    sort: &[kimmy_query::SortKey],
    indexes: &[kimmy_storage::IndexMeta],
) -> Option<(plan::IndexPlan, plan::IndexSortOrder)> {
    if sort.is_empty()
        || (sort.len() == 1 && sort[0].path == "_id" && !sort[0].descending)
        || plan::choose_primary_key(filter).is_some()
    {
        return None;
    }
    plan::choose_for_sort(filter, sort, indexes)
        .and_then(|p| p.sort_order.map(|sort_order| (p, sort_order)))
}

impl QueryStats {
    /// The stats of a read that has not run: the plan's own fields and nothing
    /// measured (ADR-221).
    pub(crate) fn planned(access: &Access) -> Self {
        let mut stats = QueryStats {
            index: None,
            fields_used: 0,
            examined: 0,
            matched: 0,
            probes: 0,
            index_entries: None,
            unkeyed: None,
            id_lookup: false,
            sort_by_index: false,
            live_count: false,
            index_covered: false,
        };
        match access {
            Access::IdLookup(pk) => {
                stats.id_lookup = true;
                stats.probes = pk.keys.len();
            }
            Access::Index(p) => {
                stats.index = Some(p.index_name.clone());
                stats.fields_used = p.fields_used;
                stats.probes = p.ranges.len();
            }
            Access::Scan => {}
        }
        stats
    }

    /// The keys of [`Self::to_json`] that say what the plan is, and none of
    /// those that say what a scan found.
    pub(crate) fn plan_json(&self) -> Value {
        let strategy = match (&self.index, self.probes) {
            _ if self.id_lookup => "idLookup",
            (None, _) => "collectionScan",
            (Some(_), n) if n > 1 => "indexUnion",
            (Some(_), _) => "index",
        };
        let mut out = json!({
            "strategy": strategy,
            "index": self.index,
            "indexFieldsUsed": self.fields_used,
        });
        if self.probes > 1 {
            out["probes"] = json!(self.probes);
        }
        if self.sort_by_index {
            out["sortByIndex"] = json!(true);
        }
        out
    }
}

/// The one read scan. Every match is handed to `visit` as it is found and
/// nothing is kept here, so what a read holds is decided by the caller — a
/// page, a bounded sort window, or nothing at all for a count (ADR-098).
///
/// Three access paths, tried in order of how little they touch: the primary
/// key when the filter pins `_id`, an index when one applies, and otherwise
/// the collection. All three deliver `_id` order when asked for it — the
/// documents table by its key, primary-key probes because the planner sorts
/// them, and an index scan by [`kimmy_storage::CandidateOrder::ById`] — so
/// resuming after a cursor is a bound rather than a filter, and a page costs
/// its own size rather than everything before it. `stop_after` ends the scan
/// once that many matches have been visited.
pub fn visit_matching<F>(
    state: &SharedState,
    meta: &CollectionMeta,
    filter: &filter::Filter,
    order: Order<'_>,
    stop_after: Option<usize>,
    mut visit: F,
) -> Result<QueryStats, ApiError>
where
    F: FnMut(kimmy_core::Stamp, bson::Document),
{
    visit_matching_until(state, meta, filter, order, stop_after, |stamp, doc| {
        visit(stamp, doc);
        Ok(true)
    })
}

/// [`visit_matching`] with a visitor that answers whether the scan goes on, or fails it:
/// the read stops at the document the visitor refuses, which is how a read charged to a
/// memory budget ends at the first document over it rather than after collecting them all.
pub(crate) fn visit_matching_until<F>(
    state: &SharedState,
    meta: &CollectionMeta,
    filter: &filter::Filter,
    order: Order<'_>,
    stop_after: Option<usize>,
    visit: F,
) -> Result<QueryStats, ApiError>
where
    F: FnMut(kimmy_core::Stamp, bson::Document) -> kimmy_core::Result<bool>,
{
    let mut visit = visit;
    visit_matching_versions_until(state, meta, filter, order, stop_after, &[], |seen, doc| {
        visit(seen.version.stamp(), doc)
    })
}

/// [`visit_matching_until`] handing the visitor each document's version identity (its stamp, and
/// under `field` the state hash), read from the same record as the document.
pub(crate) fn visit_matching_versions_until<F>(
    state: &SharedState,
    meta: &CollectionMeta,
    filter: &filter::Filter,
    order: Order<'_>,
    stop_after: Option<usize>,
    asked: &[kimmy_core::Stamp],
    visit: F,
) -> Result<QueryStats, ApiError>
where
    F: FnMut(kimmy_storage::Seen, bson::Document) -> kimmy_core::Result<bool>,
{
    let bounds = ScanBounds { stop_after, want: stop_after, hold: None, asked };
    visit_matching_bounded(state, meta, filter, order, bounds, visit)
}

/// The most documents that a read by `_id` takes on the runtime's own worker: a few page reads.
const IDS_READ_INLINE: usize = 16;

/// Whether a read by the `_id`s `keys` stays on the runtime's own worker.
fn is_read_inline(keys: &plan::PrimaryKeyPlan, filter: &filter::Filter, covers: usize) -> bool {
    keys.keys.len() <= IDS_READ_INLINE
        && names_ids_only(filter)
        && !covers_are_charged(covers, keys.keys.len())
}

/// Whether all that `filter` asks of a document is its `_id`: an equality or an `$in`, which is a
/// comparison of keys and no work on the document.
fn names_ids_only(filter: &filter::Filter) -> bool {
    use filter::{Condition, Filter};
    match filter {
        Filter::AlwaysTrue => true,
        Filter::And(branches) => branches.iter().all(names_ids_only),
        Filter::Field { path, conditions } => {
            path == kimmy_storage::ID_FIELD
                && conditions
                    .iter()
                    .all(|asked| matches!(asked, Condition::Eq(_) | Condition::In(_)))
        }
        _ => false,
    }
}

/// What a read of the source is bounded by.
#[derive(Clone, Copy)]
pub(crate) struct ScanBounds<'a> {
    /// The scan ends once this many documents have matched.
    pub(crate) stop_after: Option<usize>,
    /// How many candidates the visitor expects to accept: what sizes the work of an inexact
    /// index range per pass and the keys it holds (`None`: every one, in order). Not a limit,
    /// a scan that wants more goes on.
    pub(crate) want: Option<usize>,
    /// Where the keys an inexact index range holds are charged when `want` does not bound
    /// them (ADR-269).
    pub(crate) hold: Option<&'a dyn kimmy_storage::KeyHold>,
    /// Write stamps a `find` asked whether the copy has seen (`covers`); empty otherwise.
    pub(crate) asked: &'a [kimmy_core::Stamp],
}

/// [`visit_matching_until`], with the bounds of the read given apart: `stop_after` ends the
/// scan, `want` sizes what an index range holds, and `hold` budgets it.
pub(crate) fn visit_matching_bounded<F>(
    state: &SharedState,
    meta: &CollectionMeta,
    filter: &filter::Filter,
    order: Order<'_>,
    bounds: ScanBounds<'_>,
    visit: F,
) -> Result<QueryStats, ApiError>
where
    F: FnMut(kimmy_storage::Seen, bson::Document) -> kimmy_core::Result<bool>,
{
    let ScanBounds { stop_after, want, hold, asked } = bounds;
    // Every read of documents goes through here (find, count, an aggregate's source,
    // the vector filter), so the request's deadline is set once for all of
    // them; the walks below tick it per row (ADR-266).
    let _work = crate::limits::work_scope(state);
    let after = match order {
        Order::ById { after } => after,
        Order::Any => None,
    };
    let mut recheck = Recheck { filter, stop_after, examined: 0, matched: 0, visit };

    // The primary key first: it is the tightest access path there is, needs no
    // index to exist, and beats anything a secondary index could offer for the
    // same predicate. The keys are already document keys, so this produces the
    // same candidate shape an index scan does and the filter is re-applied to
    // each exactly as it is there.
    let access = plan_access(filter, &meta.indexes);
    crate::request_memory::settle();
    if let Access::IdLookup(pk) = &access {
        let mut read = || -> Result<(), ApiError> {
            let mut ticker = deadline::Ticker::new();
            for key in &pk.keys {
                ticker.tick()?;
                if after.is_some_and(|bound| key.as_slice() <= bound) {
                    continue;
                }
                // A key naming no document is an ordinary miss, not an error: the
                // filter asked for an `_id` nothing was stored under.
                let Some((version, doc)) =
                    state.engine.get_version_by_encoded_key(meta, key, asked)?
                else {
                    continue;
                };
                if !recheck.take(version, doc)? {
                    break;
                }
            }
            Ok(())
        };
        // What else a filter asks of the document can take as long as a walk, up to the deadline.
        // One worker waits for the sockets and the timers of the whole runtime. If it is this one,
        // the node answers nobody until the filter is done.
        // Many ids are as many reads, each compared with the list again.
        let short = is_read_inline(pk, filter, asked.len());
        let done = if short { read() } else { kimmy_storage::blocking(read) };
        done?;
        return Ok(QueryStats {
            index: None,
            fields_used: 0,
            examined: recheck.examined,
            matched: recheck.matched,
            probes: pk.keys.len(),
            index_entries: None,
            unkeyed: None,
            id_lookup: true,
            sort_by_index: false,
            live_count: false,
            index_covered: false,
        });
    }

    // From here the read is a walk — of an index range or of the collection —
    // and it runs under `blocking` for the reason a write's wait for the
    // writer does (ADR-153): a walk is as long as the collection, it never
    // yields, and one per worker is every worker gone. Sixty-four `count`
    // clients over 300,000 documents on a two-worker runtime held every
    // scrape of `/metrics`, every `/v1/version` and every one-document `find`
    // past a 5 s timeout; the scan was the only thing running. Under
    // `block_in_place` the runtime hands the worker's queue to another thread
    // and the walk keeps the thread it is on. The primary-key probes above
    // stay inline where the `_id` is all that is asked: each is one page read,
    // and the cost of giving up a worker for it would be paid on the fastest
    // path there is.
    let mut plan = match access {
        Access::Index(index) => Some(index),
        _ => None,
    };
    let mut entries = None;
    let mut unkeyed = None;
    if let Some(p) = &plan {
        // Candidates stream out of the index and are rechecked as they come,
        // so stopping stops the read; nothing proportional to the range is
        // gathered first. A plan that intersected both ends of a range is
        // only sound while the index is not multikey — and it was chosen
        // from a metadata read that is already stale. The engine re-reads
        // the flag in the same snapshot as the scan; `None` means a write
        // flipped it in between, and the honest answer is to fall back to
        // scanning the collection. That can happen at most once per index,
        // ever, since the flag never clears.
        let scan = kimmy_storage::IndexScan {
            index_id: p.index_id,
            ranges: &p.ranges,
            both_bounds: p.both_bounds,
            exact: p.exact,
        };
        let delivery = match order {
            Order::ById { after } => kimmy_storage::CandidateOrder::ById { after, want },
            Order::Any => kimmy_storage::CandidateOrder::Any,
        };
        let outcome = kimmy_storage::blocking(|| {
            state.engine.visit_index_candidates_versioned_held(
                meta,
                &scan,
                delivery,
                kimmy_storage::WalkScope::Request,
                kimmy_storage::ScanExtras { hold, asked },
                |_, version, doc| Ok(recheck.take(version, doc)?),
            )
        })?;
        match outcome {
            Some(outcome) => {
                entries = Some(outcome.entries);
                unkeyed = Some(outcome.unkeyed);
            }
            None => plan = None,
        }
    }
    if plan.is_none() {
        kimmy_storage::blocking(|| {
            state.engine.for_each_version_after(
                meta,
                after,
                kimmy_storage::WalkScope::Request,
                asked,
                |_, version, doc| Ok(recheck.take(version, doc)?),
            )
        })?;
    }

    Ok(QueryStats {
        index: plan.as_ref().map(|p| p.index_name.clone()),
        fields_used: plan.as_ref().map_or(0, |p| p.fields_used),
        examined: recheck.examined,
        matched: recheck.matched,
        probes: plan.as_ref().map_or(0, |p| p.ranges.len()),
        index_entries: entries,
        unkeyed,
        id_lookup: false,
        sort_by_index: false,
        live_count: false,
        index_covered: false,
    })
}

// ---------------------------------------------------------------------------
// Writes
// ---------------------------------------------------------------------------

pub fn insert(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    document: Value,
) -> Result<Value, ApiError> {
    let _span = op_span("insert", db, Some(coll)).entered();
    let meta = authorize(state, auth, Action::Write, db, coll)?;
    let doc = json_to_document_owned(document)?;
    let sent = doc.get(kimmy_storage::ID_FIELD).cloned();
    let (id, version) = state.engine.insert_versioned(&meta, doc)?;
    let mut body = json!({ "insertedId": crate::json::bson_to_json(&inserted_id(sent, &id)) });
    put_version(&mut body, version);
    Ok(body)
}

/// Async HTTP handler entrypoint for single-document inserts (ADR-299): awaits combiner follower
/// completion on `tokio::sync::Notify` instead of blocking an OS thread per concurrent request.
pub async fn insert_async(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    document: Value,
) -> Result<Value, ApiError> {
    use tracing::Instrument as _;
    let span = op_span("insert", db, Some(coll));
    async {
        let meta = authorize(state, auth, Action::Write, db, coll)?;
        let doc = json_to_document_owned(document)?;
        let sent = doc.get(kimmy_storage::ID_FIELD).cloned();
        let (id, version) = state.engine.insert_versioned_async(&meta, doc).await?;
        let mut body = json!({ "insertedId": crate::json::bson_to_json(&inserted_id(sent, &id)) });
        put_version(&mut body, version);
        Ok(body)
    }
    .instrument(span)
    .await
}

/// The `_id` an insert reports: the one the client sent, which the engine
/// stores as sent, or else the ObjectId it generated.
///
/// Not `id.to_bson()` for a sent one: the echo is the value as the client sent
/// it, which for an integral `Decimal128` is not the key's `Int64`.
fn inserted_id(sent: Option<bson::Bson>, id: &DocId) -> bson::Bson {
    sent.unwrap_or_else(|| id.to_bson())
}

/// Insert many documents in one durable commit, or none of them.
///
/// One `authorize` call for the batch, which is one audit record: a bulk load
/// is one thing the principal asked for, not N things.
pub fn insert_many(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    documents: Vec<Value>,
) -> Result<Value, ApiError> {
    let _span = op_span("insert_many", db, Some(coll)).entered();
    let meta = authorize(state, auth, Action::Write, db, coll)?;

    if documents.len() > MAX_BULK_INSERT {
        return Err(ApiError::bad_request(format!(
            "a bulk insert takes at most {MAX_BULK_INSERT} documents, got {}",
            documents.len()
        )));
    }

    // Convert everything before opening a transaction, so a malformed document
    // is a 400 that never touched the engine.
    let docs = documents
        .into_iter()
        .enumerate()
        .map(|(i, value)| json_to_document_owned(value).map_err(|e| at_index(i, e)))
        .collect::<Result<Vec<_>, _>>()?;
    let sent: Vec<_> = docs.iter().map(|doc| doc.get(kimmy_storage::ID_FIELD).cloned()).collect();

    let stamped = state.engine.insert_many_versioned(&meta, docs).map_err(|e| match e.index {
        Some(i) => at_index(i, e.source.into()),
        None => e.source.into(),
    })?;

    // Positionally parallel to `insertedIds`: every document gets its own
    // stamp, and a caller following one up with a conditional write needs
    // the version it landed at, exactly as `insert` reports.
    let mut body = json!({
        "inserted": stamped.len(),
        "insertedIds": stamped
            .iter()
            .zip(sent)
            .map(|((id, _), sent)| crate::json::bson_to_json(&inserted_id(sent, id)))
            .collect::<Vec<_>>(),
        "stamps": stamped.iter().map(|(_, v)| v.stamp().encode()).collect::<Vec<_>>(),
    });
    // Under `field`, the identity a conditional write names, parallel to `stamps`.
    if stamped.iter().any(|(_, v)| matches!(v, kimmy_core::DocVersion::Etag(..))) {
        body["etags"] = json!(stamped.iter().map(|(_, v)| v.encode()).collect::<Vec<_>>());
    }
    Ok(body)
}

/// Async HTTP handler entrypoint for bulk inserts (ADR-299): awaits combiner follower completion
/// on `tokio::sync::Notify` instead of blocking an OS thread per concurrent request.
pub async fn insert_many_async(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    documents: Vec<Value>,
) -> Result<Value, ApiError> {
    use tracing::Instrument as _;
    let span = op_span("insert_many", db, Some(coll));
    async {
        let meta = authorize(state, auth, Action::Write, db, coll)?;

        if documents.len() > MAX_BULK_INSERT {
            return Err(ApiError::bad_request(format!(
                "a bulk insert takes at most {MAX_BULK_INSERT} documents, got {}",
                documents.len()
            )));
        }

        let docs = documents
            .into_iter()
            .enumerate()
            .map(|(i, value)| json_to_document_owned(value).map_err(|e| at_index(i, e)))
            .collect::<Result<Vec<_>, _>>()?;
        let sent: Vec<_> =
            docs.iter().map(|doc| doc.get(kimmy_storage::ID_FIELD).cloned()).collect();

        let stamped = state.engine.insert_many_versioned_async(&meta, docs).await.map_err(|e| {
            match e.index {
                Some(i) => at_index(i, e.source.into()),
                None => e.source.into(),
            }
        })?;

        let mut body = json!({
            "inserted": stamped.len(),
            "insertedIds": stamped
                .iter()
                .zip(sent)
                .map(|((id, _), sent)| crate::json::bson_to_json(&inserted_id(sent, id)))
                .collect::<Vec<_>>(),
            "stamps": stamped.iter().map(|(_, v)| v.stamp().encode()).collect::<Vec<_>>(),
        });
        if stamped.iter().any(|(_, v)| matches!(v, kimmy_core::DocVersion::Etag(..))) {
            body["etags"] = json!(stamped.iter().map(|(_, v)| v.encode()).collect::<Vec<_>>());
        }
        Ok(body)
    }
    .instrument(span)
    .await
}

/// Name the offending document's position without changing the error envelope.
///
/// A batch is all-or-nothing, so there is no partial result to point at — the
/// position is the only thing that tells the caller what to fix.
fn at_index(index: usize, e: ApiError) -> ApiError {
    ApiError { message: format!("document at index {index}: {}", e.message), ..e }
}

/// A replace-by-id's options, mirroring [`WriteParams`].
#[derive(Default)]
pub struct ReplaceParams {
    /// Create the document when none exists.
    pub upsert: bool,
    /// Replace only if the document is at this stamp (ADR-084).
    pub if_stamp: Option<String>,
}

pub fn replace(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    id: &str,
    document: &Value,
    params: ReplaceParams,
) -> Result<Value, ApiError> {
    let _span = op_span("replace", db, Some(coll)).entered();
    let meta = authorize(state, auth, Action::Write, db, coll)?;
    refuse_if_append_only(&meta, db, coll, "replace")?;
    let doc_id = parse_id(id)?;
    let doc = json_to_document(document)?;
    let expected = parse_if_version(&meta, params.if_stamp.as_deref())?;
    let outcome = state.engine.replace_if_state(
        &meta,
        &doc_id,
        doc,
        params.upsert,
        expected.map(|v| v.stamp()),
        expected.and_then(|v| v.state_hash()),
    )?;
    // `modified` is 0 for a body identical to the stored one, which writes
    // nothing and reports no `stamp` (ADR-208).
    //
    // Counts, not booleans, even though a replace touches at most one document.
    //
    // `WriteOutcome` is three bools and this route used to serialize them
    // straight through, so `matched` was `true` here and `3` on `/update` —
    // the same field name carrying two types on one protocol. Nothing stated
    // the type, so nothing disagreed until the specification's contract test
    // drove both routes and compared them (ADR-056). `upserted` stays a
    // boolean because it genuinely is one.
    let mut body = json!({
        "matched": u8::from(outcome.matched),
        "modified": u8::from(outcome.modified),
        "upserted": outcome.upserted,
    });
    if let Some(version) = outcome.version {
        put_version(&mut body, version);
    }
    Ok(body)
}

pub fn delete_by_id(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    id: &str,
    if_stamp: Option<&str>,
) -> Result<Value, ApiError> {
    let _span = op_span("delete_by_id", db, Some(coll)).entered();
    let meta = authorize_delete(state, auth, db, coll)?;
    let doc_id = parse_id(id)?;
    let expected = parse_if_version(&meta, if_stamp)?;
    // The tombstone's stamp, reported as every other write reports the
    // version it produced (ADR-084): `POST .../delete` of one document
    // already did, and a by-id delete that said only `{"deleted": 1}` was the
    // one write a client could not follow with the version it made.
    let version = state.engine.delete_if_state(
        &meta,
        &doc_id,
        expected.map(|v| v.stamp()),
        expected.and_then(|v| v.state_hash()),
    )?;
    let mut body = json!({ "deleted": u8::from(version.is_some()) });
    if let Some(version) = version {
        put_version(&mut body, version);
    }
    Ok(body)
}

/// A filtered write's parameters, mirroring [`FindParams`].
///
/// A struct rather than four positional flags for the same reason `find` has
/// one: `update(state, auth, db, coll, json, true, false)` reads as a puzzle at
/// every call site.
#[derive(Default)]
pub struct WriteParams {
    pub filter: Option<Value>,
    /// Change every match rather than only the first.
    pub multi: bool,
    /// Report how the targets were found, as `find` does.
    pub explain: bool,
    /// Write only if the matched document is at this stamp (ADR-084).
    /// Single-document only: a version names one document.
    pub if_stamp: Option<String>,
    /// The request's `arrayFilters`: which elements the update's
    /// `$[<identifier>]` segments address (ADR-104). Meaningful to `update`
    /// only; a delete has no paths.
    pub array_filters: Vec<Value>,
}

impl WriteParams {
    /// The caller's condition, decoded — and refused alongside `multi`,
    /// because one stamp cannot describe several documents, and alongside
    /// `explain`, because a plan cannot honestly answer "would this write
    /// happen" without checking a version it never reads (ADR-131).
    fn expected(&self, meta: &CollectionMeta) -> Result<Option<kimmy_core::DocVersion>, ApiError> {
        if self.multi && self.if_stamp.is_some() {
            return Err(ApiError::bad_request(
                "`if_stamp` names one document's version, so it cannot be combined with \
                 `multi: true`",
            ));
        }
        if self.explain && self.if_stamp.is_some() {
            return Err(ApiError::bad_request(
                "`if_stamp` makes the write conditional on a version explain does not check, \
                 so it cannot be combined with `explain: true`",
            ));
        }
        parse_if_version(meta, self.if_stamp.as_deref())
    }
}

pub async fn update(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    update_json: &Value,
    params: WriteParams,
) -> Result<Value, ApiError> {
    update_owned(state, auth, db, coll, update_json.clone(), params).await
}

/// [`update`], for a caller that has the JSON for nothing else: it is gone when the update has been
/// made of it.
pub async fn update_owned(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    update_json: Value,
    params: WriteParams,
) -> Result<Value, ApiError> {
    let (span, multi) = (op_span("update", db, Some(coll)), params.multi);
    let planned = span.in_scope(|| plan_update(state, auth, db, coll, update_json, params))?;
    let write = match planned {
        Planned::Write(write) => write,
        Planned::Explained(answer) => return Ok(answer),
    };
    let room = before_an_update(state, &write.meta, &write.candidates).await?;
    span.in_scope(|| {
        // Until its first commit (the engine sets the deadline aside from then on: ADR-266).
        let _work = crate::limits::work_scope(state);
        let outcome = write_matching(state, *write, room)?;
        // The answer is built from counts, but nothing after the engine's commits may be cut.
        let _written = deadline::Deadline::suspend();

        let mut body = json!({
            "matched": outcome.matched,
            "modified": outcome.modified,
            "commits": outcome.commits,
        });
        if let Some(version) = single_version(multi, &outcome) {
            put_version(&mut body, version);
        }
        Ok(body)
    })
}

/// What an update has to do, or its answer where it is only explained.
enum Planned {
    Write(Box<FilteredWrite>),
    Explained(Value),
}

/// A filtered write as it is before it asks for the writer. An update takes its [`Room`] between this
/// and the write, and may wait for that, so the two are not one function (ADR-334).
struct FilteredWrite {
    meta: CollectionMeta,
    candidates: kimmy_storage::Candidates,
    modify: Modify,
    /// How many matches it writes, or all of them.
    stop_after: Option<usize>,
}

fn plan_update(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    update_json: Value,
    mut params: WriteParams,
) -> Result<Planned, ApiError> {
    // One date for every `$$NOW` of the request's filter, update and `arrayFilters`.
    let _clock = kimmy_query::expr::RequestClock::open();
    let _work = crate::limits::work_scope(state);
    let (multi, explain) = (params.multi, params.explain);
    let meta = authorize(state, auth, Action::Write, db, coll)?;
    refuse_if_append_only(&meta, db, coll, "update")?;
    let filter = parse_filter(params.filter.take())?;
    let update = parse_update(update_json, std::mem::take(&mut params.array_filters))?;
    let expected = params.expected(&meta)?;
    let stop_after = if multi { None } else { Some(1) };

    // `explain: true` plans the write and reports it, exactly as `find`
    // reports a read — it does not perform the write (ADR-131). The same
    // read-only scan `find` and `count` use already produces everything
    // `explain` reports, so this goes through it rather than through the
    // engine's write transaction: nothing is written and no commit is
    // spent. `matched`/`modified`/`commits` stay at the values that mean
    // "nothing happened", because nothing did; what the write *would* touch
    // is `explain.documentsMatched`, the same field a real write's `explain`
    // has always carried.
    if explain {
        let stats = visit_matching(state, &meta, &filter, Order::Any, stop_after, |_, _| {})?;
        return Ok(Planned::Explained(json!({
            "matched": 0,
            "modified": 0,
            "commits": 0,
            "explain": stats.to_json(),
        })));
    }

    // Match and write in one transaction. This used to collect the targets
    // in a read transaction and `replace` each in its own write transaction,
    // which applied the operators to an image another writer could have
    // already moved on from: two concurrent `$inc`s both read 5 and both
    // stored 6. The engine now runs the same in-transaction body
    // `find_and_modify` has, over every match.
    let candidates = candidates_for(&filter, &meta);
    let modify = Modify {
        filter: Arc::new(filter),
        sort: Vec::new(),
        update: Some(update),
        upsert: None,
        now: now_millis(),
        expected,
        answer: None,
        failures: Default::default(),
        memory: state.aggregate_memory().expressions().clone(),
    };
    Ok(Planned::Write(Box::new(FilteredWrite { meta, candidates, modify, stop_after })))
}

/// An update body and the request's `arrayFilters`, parsed together: the
/// identifiers the paths use and the filters that define them are checked
/// against each other, so neither is meaningful alone.
fn parse_update(update_json: Value, array_filters: Vec<Value>) -> Result<update::Update, ApiError> {
    let filters =
        array_filters.into_iter().map(json_to_document_owned).collect::<Result<Vec<_>, _>>()?;
    // An array is a pipeline update, a list of aggregation stages (ADR-265); a document
    // is operators or a replacement.
    if let Value::Array(stages) = update_json {
        let stages = stages.into_iter().map(json_to_bson_owned).collect::<Result<Vec<_>, _>>()?;
        return Ok(update::parse_pipeline_owned(stages, &filters)?);
    }
    Ok(update::parse_owned(json_to_document_owned(update_json)?, &filters)?)
}

/// A positional projection names the element a filter matched, so a request
/// with no filter has none to name (ADR-256).
fn refuse_positional_without_filter(
    projection: Option<&shape::FindProjection>,
    filter: &filter::Filter,
) -> Result<(), ApiError> {
    if projection.is_some_and(shape::FindProjection::is_positional)
        && matches!(filter, filter::Filter::AlwaysTrue)
    {
        return Err(ApiError::bad_request(
            "a positional projection (`<array>.$`) needs a filter that matches an element of \
             that array; this request has none",
        ));
    }
    Ok(())
}

/// The stamp a filtered write produced, when there is exactly one to report.
///
/// A single-document write names one version, the one a caller passes back
/// as `if_stamp` next time — the same thing `insert` and `replace` report. A
/// `multi` write has no single version by construction (ADR-084 refuses
/// `if_stamp` alongside it for the same reason), so it reports none rather
/// than the last chunk's last document, which would look like the answer
/// and not be it.
fn single_version(
    multi: bool,
    outcome: &kimmy_storage::ModifyManyOutcome,
) -> Option<kimmy_core::DocVersion> {
    (!multi && outcome.modified == 1).then_some(outcome.version).flatten()
}

/// Where a filtered write looks, in the engine's terms.
///
/// The same planner `find` runs, in the same order — primary key first, then
/// an index, then a scan — so an update is found exactly the way a read is.
/// The engine re-checks a both-bounds index plan inside the transaction that
/// scans, which is stricter than the read path can be.
///
/// `explain` no longer reads this plan back out (ADR-131): a write's
/// `explain` now runs the read-only [`visit_matching`] instead of the write
/// transaction, which plans and reports for itself exactly as `find` does.
fn candidates_for(filter: &filter::Filter, meta: &CollectionMeta) -> kimmy_storage::Candidates {
    if let Some(pk) = plan::choose_primary_key(filter) {
        return kimmy_storage::Candidates::Keys(pk.keys);
    }
    match plan::choose(filter, &meta.indexes) {
        Some(p) => kimmy_storage::Candidates::Index {
            index_id: p.index_id,
            ranges: p.ranges,
            both_bounds: p.both_bounds,
            exact: p.exact,
        },
        None => kimmy_storage::Candidates::Scan,
    }
}

/// The `_id` of a document that came out of storage.
///
/// Every stored document has one — `insert` assigns it when absent — so this
/// failing means the record is corrupt rather than the request being wrong.
fn document_id(doc: &bson::Document) -> Result<DocId, ApiError> {
    let value = doc
        .get(kimmy_storage::ID_FIELD)
        .ok_or_else(|| ApiError::internal("a stored document has no _id".to_string()))?;
    Ok(DocId::try_from_bson(value)?)
}

// ---------------------------------------------------------------------------
// find_and_modify
// ---------------------------------------------------------------------------

/// Which image the caller wants back.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum ReturnDocument {
    #[default]
    Before,
    After,
}

/// A `find_and_modify` request, already parsed.
#[derive(Default)]
pub struct FindAndModifySpec {
    pub filter: Option<Value>,
    pub sort: Option<Value>,
    /// Update operators, or a whole replacement document.
    pub update: Option<Value>,
    pub remove: bool,
    pub upsert: bool,
    pub return_document: ReturnDocument,
    pub projection: Option<Value>,
    /// Write only if the chosen document is at this stamp (ADR-084).
    pub if_stamp: Option<String>,
    /// The request's `arrayFilters`, as on `update` (ADR-104).
    pub array_filters: Vec<Value>,
}

/// The caller's half of [`kimmy_storage::ModifySpec`] — pure functions over
/// documents, evaluated inside the engine's write transaction.
///
/// It owns all it reads: a write of one document may be run by the thread of another request that
/// is committing at the time (ADR-301).
struct Modify {
    filter: Arc<filter::Filter>,
    sort: Vec<shape::SortKey>,
    /// `None` means remove.
    update: Option<update::Update>,
    upsert: Option<std::result::Result<Document, String>>,
    now: i64,
    /// The version the write is conditional on, if any.
    expected: Option<kimmy_core::DocVersion>,
    /// What a `findAndModify` answers with. A positional projection is checked in
    /// `apply`, where a refusal writes nothing.
    answer: Option<ReturnedImage>,
    /// The typed refusals behind the strings `apply` and the seed reported, so a
    /// size limit (`ValueTooLarge`) reaches the client as the `413` it is, as on
    /// an aggregate, and not as the `400` of the string it travelled in.
    failures: std::sync::Mutex<Vec<(String, kimmy_core::Error)>>,
    /// What the filter and the update hold as they are evaluated is drawn from this.
    memory: kimmy_query::budget::ExpressionMemory,
}

/// What a `findAndModify` answers with: one of the two images, in the shape that was asked for.
#[derive(Clone)]
struct ReturnedImage {
    projection: Option<Arc<shape::FindProjection>>,
    image: ReturnDocument,
}

impl ReturnedImage {
    /// The answer as text. Of the two images only the one that is returned is held while it is made.
    fn make(
        &self,
        filter: &filter::Filter,
        outcome: &mut kimmy_storage::ModifyOutcome,
    ) -> kimmy_core::Result<String> {
        // A positional projection reads the element the filter matched in the
        // document it matched, which is the image from before the write. It was
        // checked against the image to return before the write, so it holds here.
        let at = match (&self.projection, &outcome.before) {
            (Some(projection), Some(matched)) => projection.position(filter, matched)?,
            _ => None,
        };
        let returned = match (outcome.before.take(), outcome.after.take(), self.image) {
            (before, _, ReturnDocument::Before) => before,
            (_, after, ReturnDocument::After) => after,
        };
        let shaped = match (returned, &self.projection) {
            (Some(doc), Some(projection)) => Some(projection.project_owned(at.as_ref(), doc)?),
            (returned, _) => returned,
        };
        serde_json::to_string(&shaped.as_ref().map(crate::json::DocJson))
            .map_err(|e| kimmy_core::Error::Serialization(e.to_string()))
    }
}

/// A [`Modify`] whose plan is an index range that gathers its keys: they are charged to the node's
/// pool, by a lease that is given back when this is dropped, whichever way the request ends. Every
/// other plan (a scan, an `_id` lookup, exact index keys) gathers none and never touches the pool.
struct Gathering<'a> {
    modify: &'a Modify,
    keys: IndexKeys<'a>,
}

/// Run a filtered write of every match, or of the first `stop_after` of them.
///
/// A write of one document shares its commit with the writes waiting beside it, where its plan
/// lets it ([`kimmy_storage::Engine::modify_first`]).
fn write_matching(
    state: &SharedState,
    write: FilteredWrite,
    room: Room,
) -> Result<kimmy_storage::ModifyManyOutcome, ApiError> {
    let FilteredWrite { meta, candidates, modify, stop_after } = write;
    room.is_for(modify.update.is_some());
    // A scan's candidates, and a multikey range's fallback, are the whole
    // collection walked in the write transaction: off the async worker
    // (ADR-199).
    kimmy_storage::blocking(|| {
        if let Some(gathering) = Gathering::of(state, &candidates, &modify) {
            return state.engine.modify_where(&meta, &candidates, &gathering, stop_after);
        }
        if stop_after == Some(1) {
            let spec: Arc<dyn kimmy_storage::ModifySpec + Send + Sync> = Arc::new(modify);
            return state.engine.modify_first(&meta, &Arc::new(candidates), &spec);
        }
        state.engine.modify_where(&meta, &candidates, &modify, stop_after)
    })
    .map_err(ApiError::from)
}

impl<'a> Gathering<'a> {
    /// The hold for the keys `candidates` gathers (inexact index ranges only;
    /// exact ranges stream directly without holding keys).
    fn of(
        state: &'a SharedState,
        candidates: &kimmy_storage::Candidates,
        modify: &'a Modify,
    ) -> Option<Self> {
        matches!(candidates, kimmy_storage::Candidates::Index { exact: false, .. })
            .then(|| Gathering { modify, keys: IndexKeys::of_a_write(state.aggregate_memory()) })
    }
}

impl Modify {
    /// What is in force while the update is worked out inside the write transaction: the node's
    /// memory for expressions, on whichever request's thread this is, and no wait for it.
    fn writing(&self) -> (kimmy_query::budget::ExpressionScope, kimmy_query::budget::NoWait) {
        (self.memory.scope(), kimmy_query::budget::NoWait::now())
    }

    /// The string an update's refusal is reported as; a refusal that is a size
    /// limit is also kept, typed, for [`kimmy_storage::ModifySpec::refusal_for`].
    fn reported(
        failures: &std::sync::Mutex<Vec<(String, kimmy_core::Error)>>,
        e: kimmy_core::Error,
    ) -> String {
        match e {
            kimmy_core::Error::InvalidQuery(reason) | kimmy_core::Error::Limit(reason) => reason,
            e @ (kimmy_core::Error::ValueTooLarge { .. }
            | kimmy_core::Error::DocumentTooLarge { .. }
            | kimmy_core::Error::MemoryBusy { .. }
            | kimmy_core::Error::DeadlineExceeded) => {
                let text = e.to_string();
                if let Ok(mut held) = failures.lock() {
                    held.push((text.clone(), e));
                }
                text
            }
            other => other.to_string(),
        }
    }

    /// Refuse a positional projection that cannot name an element of
    /// `answered`, the image the request returns, before anything is written.
    fn check_answer(
        &self,
        matched: &Document,
        answered: &Document,
    ) -> std::result::Result<(), String> {
        if let Some(ReturnedImage { projection: Some(projection), .. }) = &self.answer {
            projection.check_returned(&self.filter, matched, answered).map_err(|e| match e {
                kimmy_core::Error::InvalidQuery(reason) => reason,
                other => other.to_string(),
            })?;
        }
        Ok(())
    }
}

impl kimmy_storage::ModifySpec for Modify {
    fn expected_stamp(&self) -> Option<kimmy_core::Stamp> {
        self.expected.map(|v| v.stamp())
    }

    fn expected_state(&self) -> Option<kimmy_core::StateHash> {
        self.expected.and_then(|v| v.state_hash())
    }

    fn matches(&self, doc: &Document) -> kimmy_core::Result<bool> {
        let _writing = self.writing();
        filter::matches(&self.filter, doc)
    }

    fn compare(&self, a: &Document, b: &Document) -> std::cmp::Ordering {
        shape::compare(&self.sort, a, b)
    }

    fn sorts(&self) -> bool {
        !self.sort.is_empty()
    }

    fn changes_a_copy(&self) -> bool {
        self.update.as_ref().is_some_and(|by| !matches!(by, update::Update::Replace(_)))
    }

    /// The keys of a match, taken before it is compared: refused with the reference's
    /// 16746 when the sort reads a position beside a field of that name.
    fn check_sortable(&self, doc: &Document) -> kimmy_core::Result<()> {
        let _writing = self.writing();
        shape::check_comparable(&self.sort, doc)
    }

    fn apply(&self, doc: &Document) -> std::result::Result<Option<Document>, String> {
        let Some(update) = &self.update else {
            // A removal answers with the document as it was.
            self.check_answer(doc, doc)?;
            return Ok(None);
        };
        let _writing = self.writing();
        // The engine reports this string as an `InvalidQuery`, so a refusal
        // that already is one gives its reason alone, rather than
        // `invalid query: invalid query: …`.
        let next = update::applied(update, &self.filter, doc, self.now)
            .map_err(|e| Self::reported(&self.failures, e))?;
        let answered = match &self.answer {
            Some(ReturnedImage { projection, image: ReturnDocument::After }) => {
                if let Some(projection) = projection {
                    projection.check_update(update).map_err(|e| match e {
                        kimmy_core::Error::InvalidQuery(reason) => reason,
                        other => other.to_string(),
                    })?;
                }
                &next
            }
            _ => doc,
        };
        self.check_answer(doc, answered)?;
        Ok(Some(next))
    }

    /// The update as effects, for a document of a `field` collection. A replacement document (and
    /// so every spec that is a removal) has none and is written as a replace.
    fn effects(
        &self,
        doc: &Document,
        next: &Document,
    ) -> Option<std::result::Result<kimmy_core::effects::Effects, String>> {
        let update = self.update.as_ref()?;
        let _writing = self.writing();
        kimmy_query::update_effects::effects_between(update, Some(&*self.filter), doc, next)
            .map_err(|e| Self::reported(&self.failures, e))
            .transpose()
    }

    fn upsert_effects(
        &self,
        _doc: &Document,
    ) -> Option<std::result::Result<kimmy_core::effects::UpsertEffects, String>> {
        let update = self.update.as_ref()?;
        let _writing = self.writing();
        match kimmy_query::update_effects::plan_upsert(update, &self.filter, self.now) {
            Ok(kimmy_query::update_effects::UpsertPlan::Effects { effects, .. }) => {
                Some(Ok(effects))
            }
            Ok(kimmy_query::update_effects::UpsertPlan::Replace { .. }) => None,
            Err(e) => Some(Err(Self::reported(&self.failures, e))),
        }
    }

    fn answer(&self, outcome: &mut kimmy_storage::ModifyOutcome) -> kimmy_core::Result<()> {
        let _writing = self.writing();
        if let Some(answer) = &self.answer {
            outcome.answer = Some(answer.make(&self.filter, outcome)?);
        }
        Ok(())
    }

    fn upsert(&self) -> Option<std::result::Result<Document, String>> {
        self.upsert.clone()
    }

    fn refusal_for(&self, reported: &str) -> Option<kimmy_core::Error> {
        let mut held = self.failures.lock().ok()?;
        let at = held.iter().position(|(text, _)| text == reported)?;
        Some(held.remove(at).1)
    }
}

impl kimmy_storage::ModifySpec for Gathering<'_> {
    fn key_hold(&self) -> Option<&dyn kimmy_storage::KeyHold> {
        Some(&self.keys)
    }

    fn match_hold(&self) -> Option<&dyn kimmy_storage::MatchHold> {
        Some(&self.keys)
    }

    fn expected_stamp(&self) -> Option<kimmy_core::Stamp> {
        self.modify.expected_stamp()
    }

    fn expected_state(&self) -> Option<kimmy_core::StateHash> {
        self.modify.expected_state()
    }

    fn matches(&self, doc: &Document) -> kimmy_core::Result<bool> {
        self.modify.matches(doc)
    }

    fn compare(&self, a: &Document, b: &Document) -> std::cmp::Ordering {
        self.modify.compare(a, b)
    }

    fn sorts(&self) -> bool {
        self.modify.sorts()
    }

    fn changes_a_copy(&self) -> bool {
        self.modify.changes_a_copy()
    }

    fn check_sortable(&self, doc: &Document) -> kimmy_core::Result<()> {
        self.modify.check_sortable(doc)
    }

    fn apply(&self, doc: &Document) -> std::result::Result<Option<Document>, String> {
        self.modify.apply(doc)
    }

    fn effects(
        &self,
        doc: &Document,
        next: &Document,
    ) -> Option<std::result::Result<kimmy_core::effects::Effects, String>> {
        self.modify.effects(doc, next)
    }

    fn upsert_effects(
        &self,
        doc: &Document,
    ) -> Option<std::result::Result<kimmy_core::effects::UpsertEffects, String>> {
        self.modify.upsert_effects(doc)
    }

    fn answer(&self, outcome: &mut kimmy_storage::ModifyOutcome) -> kimmy_core::Result<()> {
        self.modify.answer(outcome)
    }

    fn upsert(&self) -> Option<std::result::Result<Document, String>> {
        self.modify.upsert()
    }

    fn refusal_for(&self, reported: &str) -> Option<kimmy_core::Error> {
        self.modify.refusal_for(reported)
    }
}

#[cfg(test)]
thread_local! {
    /// A step a test runs between the engine's commit and the answer of `find_and_modify`,
    /// where a deadline passes in the case it pins (ADR-266).
    static AFTER_ENGINE: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
}

pub async fn find_and_modify(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    spec: FindAndModifySpec,
) -> Result<String, ApiError> {
    let span = op_span("find_and_modify", db, Some(coll));
    let write = span.in_scope(|| plan_find_and_modify(state, auth, db, coll, spec))?;
    let room = match write.modify.update {
        Some(_) => before_an_update(state, &write.meta, &write.candidates).await?,
        None => Room::of_a_removal(),
    };
    span.in_scope(|| find_and_write(state, write, room))
}

fn plan_find_and_modify(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    mut spec: FindAndModifySpec,
) -> Result<FilteredWrite, ApiError> {
    // One date for every `$$NOW` of the request's filter, update and `arrayFilters`.
    let _clock = kimmy_query::expr::RequestClock::open();
    let _work = crate::limits::work_scope(state);
    let meta = authorize(state, auth, Action::Write, db, coll)?;
    refuse_if_append_only(&meta, db, coll, "find_and_modify")?;

    // Mutually exclusive rather than silently preferring one: a request that
    // asks to both change and remove a document has no defensible reading.
    if spec.remove && spec.update.is_some() {
        return Err(ApiError::bad_request(
            "find_and_modify takes either `update` or `remove: true`, not both",
        ));
    }
    if !spec.remove && spec.update.is_none() {
        return Err(ApiError::bad_request("find_and_modify needs an `update`, or `remove: true`"));
    }
    if spec.remove && spec.upsert {
        return Err(ApiError::bad_request("`remove` cannot be combined with `upsert`"));
    }
    if spec.remove && spec.return_document == ReturnDocument::After {
        return Err(ApiError::bad_request(
            "`remove` has no document after it; use returnDocument \"before\"",
        ));
    }

    let (filter, one_by_id) = parse_filter_by_id(spec.filter.take())?;
    let filter = Arc::new(filter);
    let sort = match &spec.sort {
        Some(value) => shape::parse_sort(&json_to_document(value)?)?,
        None => Vec::new(),
    };
    // A filter that is exactly one key `_id` with a literal value reads the one document by its
    // key and sorts nothing, for the update, the upsert and the removal alike (q7s4l 36, 37, 52;
    // q7s4m).
    let sort = if one_by_id { Vec::new() } else { sort };
    let projection = match &spec.projection {
        Some(value) => shape::parse_find_projection(&json_to_document(value)?)?.map(Arc::new),
        None => None,
    };
    refuse_positional_without_filter(projection.as_deref(), &filter)?;
    let positional = projection.as_ref().is_some_and(|p| p.is_positional());
    if positional && spec.upsert && spec.return_document == ReturnDocument::After {
        // An upsert may insert, and the inserted document has no element the
        // filter matched. Said for the request, not for the data, so that a
        // request is refused or accepted whatever the collection holds.
        return Err(ApiError::bad_request(
            "a positional projection `<array>.$` cannot be used with `upsert` and returnDocument \
             \"after\": an upsert may insert a document, and an inserted document has no matched \
             element",
        ));
    }
    let update = match spec.update.take() {
        Some(value) => Some(parse_update(value, std::mem::take(&mut spec.array_filters))?),
        None => None,
    };
    if let (true, Some(projection), Some(update), ReturnDocument::After) =
        (positional, &projection, &update, spec.return_document)
    {
        // Said for the request, not for the data: a request that no document
        // matches is refused as the one that some document matches would be.
        projection.check_update(update)?;
    }

    let now = now_millis();

    // The upsert image is built here rather than in the engine, because it
    // needs the filter and the update operators — both query-language things.
    let failures = std::sync::Mutex::new(Vec::new());
    let upsert_doc = if spec.upsert {
        let mut seed = Document::new();
        // Refused like any refusal of the seed: said only if nothing matches.
        let too_deep = match meta.merge_policy {
            kimmy_core::MergePolicy::Field => {
                kimmy_query::update_effects::refuse_deep_seed(&filter).err()
            }
            kimmy_core::MergePolicy::Document => None,
        };
        let seeded = match too_deep {
            Some(e) => Err(Modify::reported(&failures, e)),
            None => kimmy_query::seed::implied_equalities(&filter, &mut seed, &mut Vec::new()),
        }
        .map(|()| {
            // The seed's top-level fields are in name order, `_id` first,
            // whichever order the filter wrote them in and whatever kind of
            // update runs over it: the fields the update adds follow them.
            let mut fields: Vec<(String, bson::Bson)> =
                std::mem::take(&mut seed).into_iter().collect();
            fields.sort_by(|a, b| (a.0 != "_id", &a.0).cmp(&(b.0 != "_id", &b.0)));
            seed.extend(fields);
        });
        match &update {
            _ if seeded.is_err() => seeded.err().map(Err),
            // The seed is run through the update only to be inserted, so a refusal
            // (a `$` with no matched element, a pipeline that cannot read the seed, an
            // `_id` it would change) is said only if nothing matches: a document that
            // does is updated on its own terms.
            Some(update) => {
                // Worded as the same refusal on a matched document is (`apply`'s
                // mapping below), so a client reads one message for both. A stop of the
                // deadline inside the seed's stages is not a refusal to insert, which would
                // be answered `400` and held for a request that is told not to retry: it is
                // the timeout (review q8d3, m1).
                Some(match update::apply_on_insert(update, &mut seed, now) {
                    Ok(()) => Ok(seed),
                    Err(e @ kimmy_core::Error::DeadlineExceeded) => return Err(e.into()),
                    Err(e) => Err(Modify::reported(&failures, e)),
                })
            }
            None => Some(Ok(seed)),
        }
    } else {
        None
    };

    // Planned the way `update` is — which now includes the primary key: a
    // `find_and_modify` on `_id` used to scan the collection under the
    // writer, because only the index planner ran here.
    let candidates = candidates_for(&filter, &meta);

    let expected = parse_if_version(&meta, spec.if_stamp.as_deref())?;
    if expected.is_some() && spec.upsert {
        // An upsert says "create it if it is not there"; a stamp says "it
        // must be there, at this version". Both at once has no reading.
        return Err(ApiError::bad_request("`if_stamp` cannot be combined with `upsert`"));
    }
    let answer = ReturnedImage { projection, image: spec.return_document };
    let modify = Modify {
        filter,
        sort,
        update,
        upsert: upsert_doc,
        now,
        expected,
        answer: Some(answer),
        failures,
        memory: state.aggregate_memory().expressions().clone(),
    };
    Ok(FilteredWrite { meta, candidates, modify, stop_after: Some(1) })
}

/// The write of a [`find_and_modify`], and its answer.
fn find_and_write(
    state: &SharedState,
    write: FilteredWrite,
    room: Room,
) -> Result<String, ApiError> {
    // The match is found, and sorted, in the write transaction before anything is
    // written, so a stop there writes nothing (ADR-266).
    let _work = crate::limits::work_scope(state);
    let FilteredWrite { meta, candidates, modify, .. } = write;
    let remove = modify.update.is_none();
    room.is_for(!remove);
    let (filter, answer) = (Arc::clone(&modify.filter), modify.answer.clone());

    // The last look before the transaction: an upsert on a primary key that is not there
    // examines no document, so nothing in the engine would tick, and a request with no time
    // left would insert (review q8d3, m1, m6). From the engine's first read the scan ticks.
    deadline::check()?;
    // As `update`'s: a scan walks the collection in the write transaction
    // (ADR-199).
    let mut outcome = kimmy_storage::blocking(|| {
        if let Some(gathering) = Gathering::of(state, &candidates, &modify) {
            return state.engine.find_and_modify(&meta, &candidates, &gathering);
        }
        let spec: Arc<dyn kimmy_storage::ModifySpec + Send + Sync> = Arc::new(modify);
        state.engine.find_and_modify_first(&meta, &Arc::new(candidates), &spec)
    })?;
    #[cfg(test)]
    if let Some(hook) = AFTER_ENGINE.take() {
        hook();
    }
    // The write has happened (or there was none): from here nothing may answer `503 timeout`
    // (ADR-192, ADR-266). The answer below re-evaluates the filter for a positional
    // projection, which reads the deadline; it is built whatever the clock says.
    let _written = deadline::Deadline::suspend();

    let stored_id =
        outcome.after.as_ref().and_then(|doc| doc.get(kimmy_storage::ID_FIELD)).cloned();
    let document = match outcome.answer.take() {
        Some(made) => made,
        None => match answer {
            Some(answer) => answer.make(&filter, &mut outcome)?,
            None => "null".into(),
        },
    };

    // `modified` as `/update` counts it (ADR-208): 1 when an existing
    // document was changed or removed, 0 when the update left it byte for
    // byte as it was, which writes nothing and so reports no `stamp`, and 0
    // for a document the upsert created, which `upserted` says, as on `PUT`.
    let mut body = json!({
        "matched": u64::from(outcome.matched),
        "modified": u64::from(outcome.modified),
        "upserted": outcome.upserted.is_some(),
    });
    if let Some(id) = outcome.upserted {
        // The created document's own `_id`, as `insertedId` is (a binary's
        // subtype included): `after` is the image the engine stored.
        body["upsertedId"] = crate::json::bson_to_json(&stored_id.unwrap_or_else(|| id.to_bson()));
    }
    if let Some(version) = outcome.version {
        // The version the write produced — what the next conditional write
        // names. A removal produces a tombstone's stamp, which nothing can
        // be conditional on, so it is reported only for a document that
        // still exists.
        if !remove {
            put_version(&mut body, version);
        }
    }
    Ok(format!("{{\"document\":{document},{}", &body.to_string()[1..]))
}

pub fn delete(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    mut params: WriteParams,
) -> Result<Value, ApiError> {
    let _span = op_span("delete", db, Some(coll)).entered();
    // Until its first commit (the engine sets the deadline aside from then on: ADR-266).
    let _work = crate::limits::work_scope(state);
    let (multi, explain) = (params.multi, params.explain);
    let meta = authorize_delete(state, auth, db, coll)?;
    let filter = parse_filter(params.filter.take())?;
    let expected = params.expected(&meta)?;
    let stop_after = if multi { None } else { Some(1) };

    // Plans without deleting, exactly as `update` does above (ADR-131).
    if explain {
        let stats = visit_matching(state, &meta, &filter, Order::Any, stop_after, |_, _| {})?;
        return Ok(json!({ "deleted": 0, "commits": 0, "explain": stats.to_json() }));
    }

    // The same one-transaction path as `update`, with the spec removing
    // rather than replacing: what the filter matched is exactly what is
    // tombstoned, with no read-then-write gap for another writer.
    let candidates = candidates_for(&filter, &meta);
    let modify = Modify {
        filter: Arc::new(filter),
        sort: Vec::new(),
        update: None,
        upsert: None,
        now: now_millis(),
        expected,
        answer: None,
        failures: Default::default(),
        memory: state.aggregate_memory().expressions().clone(),
    };
    let write = FilteredWrite { meta, candidates, modify, stop_after };
    let outcome = write_matching(state, write, Room::of_a_removal())?;
    // The answer is built from counts, but nothing after the engine's commits may be cut.
    let _written = deadline::Deadline::suspend();

    let mut body = json!({ "deleted": outcome.modified, "commits": outcome.commits });
    if let Some(version) = single_version(multi, &outcome) {
        put_version(&mut body, version);
    }
    Ok(body)
}

// ---------------------------------------------------------------------------
// Indexes
// ---------------------------------------------------------------------------

/// One field of an index definition.
pub struct IndexFieldSpec {
    pub path: String,
    pub descending: bool,
}

/// An index to create.
#[derive(Default)]
pub struct IndexSpec {
    pub fields: Vec<IndexFieldSpec>,
    pub unique: bool,
    pub name: Option<String>,
    /// `"local"` (default) or `"coordinated"`.
    pub enforcement: Option<String>,
    /// Present makes this a TTL index — see [`kimmy_storage::IndexMeta`].
    pub expire_after_seconds: Option<i64>,
    /// Present makes this a partial index, holding only matching documents.
    pub partial_filter_expression: Option<Value>,
}

pub fn create_index(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    spec: IndexSpec,
) -> Result<Value, ApiError> {
    create_index_stamped(state, auth, db, coll, spec).map(|(out, _)| out)
}

/// [`create_index`], then confirmed on every live member before answering
/// (ADR-140): the response carries `confirmation` naming who holds the
/// definition now, who refused it, and who has not answered. A node with no
/// peers to confirm on answers exactly as before.
pub async fn create_index_confirmed(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    spec: IndexSpec,
) -> Result<Value, ApiError> {
    let (mut out, stamp) = create_index_stamped(state, auth, db, coll, spec)?;
    if let Some(stamp) = stamp
        && let Some(confirmation) = confirm_ddl(state, stamp).await?
    {
        out["confirmation"] = confirmation;
    }
    Ok(out)
}

/// The body of [`create_index`], with the creation stamp of the index the
/// response describes — the entry a confirmation pushes.
fn create_index_stamped(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    spec: IndexSpec,
) -> Result<(Value, Option<kimmy_core::Stamp>), ApiError> {
    let _span = op_span("create_index", db, Some(coll)).entered();
    auth.require(Action::Ddl, db, Some(coll))?;
    // A TTL index deletes: on a vector collection it would remove records by their age and by no one's act, which is a
    // write by name. A unique index lets a client fail the server's own vector writes, and where a replicated write is
    // applied it would turn into merges of vector records that nothing traced. An index that is neither is not refused.
    if (spec.expire_after_seconds.is_some() || spec.unique)
        && kimmy_core::vector_meta::is_shadow(coll)
    {
        return Err(refuse_a_write_by_the_name_of_a_vector_collection(db, coll));
    }
    if (spec.expire_after_seconds.is_some() || spec.unique)
        && kimmy_core::summary_meta::is_shadow(coll)
    {
        return Err(refuse_a_write_by_the_name_of_a_summary_collection(db, coll));
    }

    let fields: Vec<kimmy_storage::IndexField> = spec
        .fields
        .into_iter()
        .map(|f| kimmy_storage::IndexField { path: f.path, descending: f.descending })
        .collect();

    let enforcement = match spec.enforcement.as_deref() {
        None | Some("local") => kimmy_storage::Enforcement::Local,
        Some("coordinated") => kimmy_storage::Enforcement::Coordinated,
        Some(other) => {
            return Err(ApiError::bad_request(format!(
                "unknown enforcement {other:?}: expected \"local\" or \"coordinated\""
            )));
        }
    };

    let partial_filter = match &spec.partial_filter_expression {
        Some(value) => Some(json_to_document(value)?),
        None => None,
    };

    // The build files every document of the collection in the transaction
    // that creates the index, so it runs off the async worker.
    let index = kimmy_storage::blocking(|| {
        state.engine.create_index_with(
            db,
            coll,
            fields,
            spec.unique,
            enforcement,
            spec.name,
            spec.expire_after_seconds,
            partial_filter,
        )
    })?;
    // What the backfill could not key, read back from the index it just
    // built: the one number a client creating an index over existing data
    // most wants beside `multikey`, and the listing reports the same field.
    // The count walks its run of the index, which can be every document: off
    // the async worker (ADR-199).
    // Read where the index went: the physical the name answers from, resolved through the register as the door that built it did
    // (Q6.5-1). By its own name the lookup found nothing once the name had been swapped, after the index was built.
    let meta = state.engine.resolve(db, coll)?.meta;
    let unkeyed = kimmy_storage::blocking(|| state.engine.unkeyed_count(&meta, index.id))?;
    Ok((index_to_json(&index, unkeyed), index.created))
}

/// Confirm a schema change this node just minted on every live member
/// (ADR-140), rendered for a response.
///
/// `None` when this node has no confirmer — clustering or membership off —
/// or when no entry stands under `stamp`, which is an index that was already
/// here before this request and whose creation has since aged out of the
/// oplog. The caller then says nothing about the peers rather than
/// something false.
pub async fn confirm_ddl(
    state: &SharedState,
    stamp: kimmy_core::Stamp,
) -> Result<Option<Value>, ApiError> {
    let Some(confirm) = state.ddl_confirmer() else {
        return Ok(None);
    };
    let Some(entry) = state.engine.oplog_entry(&stamp)? else {
        return Ok(None);
    };
    // The change has committed. Whatever the confirmation has not heard when
    // the request's deadline comes is reported as pending, with the margin
    // left to write the answer: cut off by the deadline instead, the request
    // was answered "abandoned" for a change that exists and replicates.
    let cap = crate::limits::request_time_left().map(|left| left.saturating_sub(ANSWER_MARGIN));
    if cap.is_some_and(|cap| cap.is_zero()) {
        // No time left, typically because the change itself took it (an index
        // build over a large collection). Nothing may be awaited now: pending
        // at an `.await`, the handler lets the request's deadline, already
        // passed, answer "abandoned" for a change that exists. So the
        // confirmation is polled once, and a confirmer given no time answers
        // at once (`DdlConfirmer`). One that did not would still not be
        // awaited: the change is answered with no confirmation, which says
        // nothing about the members rather than something false.
        let mut waiting = confirm(entry, cap);
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        return Ok(match std::future::Future::poll(waiting.as_mut(), &mut context) {
            std::task::Poll::Ready(found) => Some(confirmation_to_json(&found)),
            std::task::Poll::Pending => {
                tracing::warn!(
                    "a schema-change confirmation given no time did not answer at once; the \
                     change is answered without one"
                );
                None
            }
        });
    }
    Ok(Some(confirmation_to_json(&confirm(entry, cap).await)))
}

/// What a schema change's confirmation leaves of the request's deadline for
/// writing the answer.
const ANSWER_MARGIN: std::time::Duration = std::time::Duration::from_millis(250);

/// A confirmation as a response carries it: node ids as strings, the way
/// `/v1/topology` names them, and each pending member with its reason.
pub fn confirmation_to_json(found: &crate::state::DdlConfirmation) -> Value {
    let ids = |nodes: &[kimmy_core::NodeId]| -> Vec<String> {
        nodes.iter().map(ToString::to_string).collect()
    };
    json!({
        "confirmed": ids(&found.confirmed),
        "refused": ids(&found.refused),
        "pending": found
            .pending
            .iter()
            .map(|(node, reason)| json!({ "node": node.to_string(), "reason": reason }))
            .collect::<Vec<_>>(),
    })
}

pub fn list_indexes(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
) -> Result<Value, ApiError> {
    let _span = op_span("list_indexes", db, Some(coll)).entered();
    authorize(state, auth, Action::Read, db, coll)?;
    let meta = state.engine.resolve(db, coll)?.meta;
    let mut indexes = Vec::with_capacity(meta.indexes.len());
    // Each count walks its run of the index, which can be every document:
    // off the async worker, once for the listing (ADR-199).
    kimmy_storage::blocking(|| {
        for index in &meta.indexes {
            indexes.push(index_to_json(index, state.engine.unkeyed_count(&meta, index.id)?));
        }
        Ok::<_, kimmy_storage::StorageError>(())
    })?;
    Ok(json!({ "indexes": indexes }))
}

/// Unique violations standing on a collection — the ones a client has to
/// resolve, not the ones that were ever recorded (ADR-087).
///
/// Without `index`: a count per index. With it: the colliding groups on that
/// index, each with its documents, so the caller can decide which to keep.
/// Authorised as `read`: the documents are readable already, and so is the
/// change-stream event that announced the collision. `/metrics` keeps its
/// name-free count.
pub fn violations(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    index: Option<&str>,
) -> Result<Value, ApiError> {
    let _span = op_span("violations", db, Some(coll)).entered();
    let _work = crate::limits::work_scope(state);
    let meta = authorize(state, auth, Action::Read, db, coll)?;
    // A pass over the retained oplog, as long as retention makes it, and so a
    // walk like any other (ADR-153). Skipped by the engine when no unique index
    // could answer, which includes an `index` this collection does not have.
    let live = kimmy_storage::blocking(|| {
        state.engine.live_unique_violations(&meta, index, kimmy_storage::WalkScope::Request)
    })?;

    let Some(name) = index else {
        let mut per_index: std::collections::BTreeMap<&str, u64> = Default::default();
        for v in &live {
            *per_index.entry(v.index.as_str()).or_default() += 1;
        }
        let indexes: Vec<Value> =
            per_index.iter().map(|(name, count)| json!({ "name": name, "count": count })).collect();
        return Ok(json!({ "count": live.len(), "indexes": indexes }));
    };

    let mut groups = Vec::new();
    for v in live.iter().filter(|v| v.index == name).take(MAX_LIMIT) {
        let mut ids = Vec::with_capacity(v.ids.len());
        let mut documents = Vec::with_capacity(v.ids.len());
        for id in &v.ids {
            let (stored, doc) = stored_id(state, &meta, id)?;
            ids.push(crate::json::bson_to_json(&stored));
            documents.extend(doc.as_ref().map(document_to_json));
        }
        // Usually one of the group; read on its own when it has left it.
        let merged = match v.ids.iter().position(|id| *id == v.merged) {
            Some(i) => ids[i].clone(),
            None => crate::json::bson_to_json(&stored_id(state, &meta, &v.merged)?.0),
        };
        groups.push(json!({ "ids": ids, "merged": merged, "documents": documents }));
    }
    Ok(json!({ "index": name, "count": groups.len(), "groups": groups }))
}

/// One page of the documents an index files unkeyed, each with why (ADR-258).
///
/// Read from the unkeyed run the index keeps, so it costs the page and not the
/// collection. An index this collection does not have is a `404`.
pub fn unkeyed_documents(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    index: &str,
    limit: Option<usize>,
    cursor: Option<&str>,
) -> Result<Value, ApiError> {
    let _span = op_span("unkeyed_documents", db, Some(coll)).entered();
    let resolved = authorize_resolved(state, auth, Action::Read, db, coll)?;
    let meta = &resolved.meta;
    let Some(definition) = meta.index(index) else {
        return Err(ApiError::not_found(format!("no index named {index:?} on {db}.{coll}")));
    };
    let limit = crate::validator::violations_limit(limit)?;
    let after = match cursor {
        Some(raw) => {
            let decoded = kimmy_core::Cursor::decode(raw)?;
            check_cursor_binding(state, &decoded, &resolved, db, coll)?;
            Some(decoded)
        }
        None => None,
    };
    let page = kimmy_storage::blocking(|| {
        state.engine.unkeyed_documents(meta, definition, after.as_ref().map(|c| c.key()), limit)
    })?;
    let rows: Vec<Value> = page
        .rows
        .iter()
        .map(|(id, reason)| json!({ "_id": crate::json::bson_to_json(id), "reason": reason }))
        .collect();
    let mut body = json!({ "index": index, "unkeyed": rows, "count": rows.len() });
    if let Some(next) = page.next {
        body["nextCursor"] =
            json!(kimmy_core::Cursor::from_key_bound(next, resolved.visible).encode());
    }
    Ok(body)
}

/// The `_id` the document `id` names is stored under, and the document.
///
/// A violation names its documents by key, so the report reads each one's own
/// `_id` rather than the key's form, which for an integral `Decimal128` is an
/// `Int64`. A document gone since the violation was re-evaluated keeps the
/// key's form.
fn stored_id(
    state: &SharedState,
    meta: &CollectionMeta,
    id: &DocId,
) -> Result<(bson::Bson, Option<Document>), ApiError> {
    let doc = state.engine.get(meta, id)?;
    let stored = doc.as_ref().and_then(|doc| doc.get(kimmy_storage::ID_FIELD)).cloned();
    Ok((stored.unwrap_or_else(|| id.to_bson()), doc))
}

pub fn drop_index(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    name: &str,
) -> Result<Value, ApiError> {
    drop_index_stamped(state, auth, db, coll, name).map(|(out, _)| out)
}

/// [`drop_index`], then confirmed on every live member before answering
/// (ADR-140), as [`create_index_confirmed`] is. A drop that found nothing
/// here mints no entry and confirms nothing: there is no drop to carry.
pub async fn drop_index_confirmed(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    name: &str,
) -> Result<Value, ApiError> {
    let (mut out, stamp) = drop_index_stamped(state, auth, db, coll, name)?;
    if let Some(stamp) = stamp
        && let Some(confirmation) = confirm_ddl(state, stamp).await?
    {
        out["confirmation"] = confirmation;
    }
    Ok(out)
}

fn drop_index_stamped(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    name: &str,
) -> Result<(Value, Option<kimmy_core::Stamp>), ApiError> {
    let _span = op_span("drop_index", db, Some(coll)).entered();
    auth.require(Action::Ddl, db, Some(coll))?;
    // `dropped` says whether this member held the index; the drop is recorded
    // and replicated either way, and its stamp is what the confirmation
    // pushes (ADR-140, ADR-141).
    // One transaction that removes every entry of the index, off the worker.
    let dropped = kimmy_storage::blocking(|| state.engine.drop_index_stamped(db, coll, name))?;
    Ok((json!({ "dropped": dropped.removed }), dropped.stamp))
}

/// `unkeyed` is how many documents the index holds that it could not key, read
/// from the index, since the definition does not carry it.
///
/// **One figure, and only that reason.** From ADR-185 to ADR-238 a second one,
/// `undecidable`, stood beside it for the documents a partial filter could not
/// decide (a `Decimal128` at a filtered path), after a version that folded them
/// into `unkeyed` made it mean something other than what every place it is
/// documented says. A filter decides a decimal by its exact value since
/// ADR-238, so that figure is gone from the listing, `describe` and
/// `createIndex`, and the schema no longer requires it.
pub fn index_to_json(index: &kimmy_storage::IndexMeta, unkeyed: u64) -> Value {
    let mut out = json!({
        "name": index.name,
        "fields": index.fields.iter().map(|f| json!({
            "path": f.path,
            "descending": f.descending,
        })).collect::<Vec<_>>(),
        "unique": index.unique,
        "enforcement": match index.enforcement {
            kimmy_storage::Enforcement::Local => "local",
            kimmy_storage::Enforcement::Coordinated => "coordinated",
        },
        // Surfaced so an operator can see *why* a two-sided range on this
        // index does not stop at its upper bound.
        "multikey": index.multikey,
        // Documents the index holds and could not key: arrays at two of a
        // compound index's paths, or more than 1,000 keys. Every scan of the
        // index rechecks them (ADR-139). Zero is the index doing its whole
        // job; anything else names work for the collection's owner, who can see
        // it here without access to the server's logs.
        "unkeyed": unkeyed,
    });

    // Added only when set, so listing ordinary indexes does not suggest every
    // one of them carries an expiry policy that happens to be null.
    if let Some(secs) = index.expire_after_secs {
        out["expireAfterSeconds"] = json!(secs);
    }
    if let Some(filter) = &index.partial_filter {
        out["partialFilterExpression"] = document_to_json(filter);
    }
    out
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// The filter of a request, made of its JSON, which is gone when the filter is there. The two and
/// the BSON between them were in memory together, and a list of half a million short lists took
/// half a gigabyte.
pub fn parse_filter(value: Option<Value>) -> Result<filter::Filter, ApiError> {
    parse_filter_by_id(value).map(|(filter, _)| filter)
}

/// [`parse_filter`], and whether it asks for one document by its `_id` ([`shape::is_one_by_id`]).
fn parse_filter_by_id(value: Option<Value>) -> Result<(filter::Filter, bool), ApiError> {
    let Some(value) = value else { return Ok((filter::Filter::AlwaysTrue, false)) };
    let filter = json_to_document_owned(value)?;
    let by_id = shape::is_one_by_id(&filter);
    Ok((filter::parse_owned(filter)?, by_id))
}

/// Interpret a path segment as a document id.
///
/// A 24-character hex string is read as an ObjectId and an integer as an
/// integer, matching how ids are most often written; anything else is a string.
pub fn parse_id(raw: &str) -> Result<DocId, ApiError> {
    if raw.len() == 24
        && raw.chars().all(|c| c.is_ascii_hexdigit())
        && let Ok(oid) = raw.parse::<bson::oid::ObjectId>()
    {
        return Ok(DocId::ObjectId(oid));
    }
    if let Ok(n) = raw.parse::<i64>() {
        return Ok(DocId::Int64(n));
    }
    // Measured decoded, as the bytes the id is stored as, not as the escaped path
    // it arrived in; every route that names an `_id` passes here (ADR-250).
    let id = DocId::String(raw.to_string());
    kimmy_core::limits::check_id(&id)?;
    Ok(id)
}

pub fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

// ---------------------------------------------------------------------------
// Aggregation
// ---------------------------------------------------------------------------

/// Run an aggregation pipeline.
///
/// # Authorization
///
/// The source collection is checked like any read. **`$lookup` is checked
/// separately, against the collection it names**, because a join reads a second
/// collection and a caller granted `read` on `orders` must not be able to pull
/// `users` through it. That would be a privilege escalation shaped like a
/// query, and it is exactly the kind of second path around
/// [`authorize`](self::authorize) that ADR-024 exists to prevent.
///
/// A denied `$lookup` returns the same uniform 403 as any other refusal, so the
/// pipeline cannot be used to probe which collections exist.
///
/// # Consistency
///
/// Each stage reads storage when it runs, so a `$lookup` sees the foreign
/// collection as of *its own* execution rather than a snapshot taken when the
/// pipeline began. In a leaderless store with no multi-document transactions
/// there is no cross-collection snapshot to take — see ADR-006 — so this is
/// inherent rather than an omission.
pub async fn aggregate(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    pipeline: impl PipelineJson,
) -> Result<Value, ApiError> {
    aggregate_with_limits(state, auth, db, coll, pipeline, state.aggregate_limits()).await
}

/// [`aggregate`] under explicit limits.
///
/// Split out so a limit can be exercised with a few documents; every caller outside a test
/// runs under the limits of the member.
pub async fn aggregate_with_limits(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    pipeline: impl PipelineJson,
    limits: aggregate::Limits,
) -> Result<Value, ApiError> {
    use tracing::Instrument;
    aggregate_run(state, auth, db, coll, pipeline, limits)
        .instrument(op_span("aggregate", db, Some(coll)))
        .await
}

/// The body of [`aggregate_with_limits`], run inside its span: an entered
/// span guard is not `Send`, and this holds across the `$vectorSearch` await.
async fn aggregate_run(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    pipeline: impl PipelineJson,
    limits: aggregate::Limits,
) -> Result<Value, ApiError> {
    Ok(aggregate_run_held(state, auth, db, coll, pipeline, limits, Shape::Value)
        .await?
        .0
        .into_value())
}

/// What an aggregation answers, in the shape the caller asked for ([`Shape`]).
pub enum Answer {
    /// The answer as a value: a sink's counts, or documents for a caller that wants a value.
    Json(Value),
    /// The documents' answer already written as JSON, `{"documents":[..],"count":N}`, byte for
    /// byte what serialising the value would give: the route sends it as it is, in the chunks
    /// it was written in.
    Body(crate::limits::ChunkedBody),
}

impl Answer {
    /// The answer as a value (parsed back, if it was written as a body: only a caller that
    /// asked for a value is handed anything else, so this is for tests and the like).
    pub fn into_value(self) -> Value {
        match self {
            Answer::Json(value) => value,
            Answer::Body(body) => serde_json::from_slice(&body.to_vec()).unwrap_or(Value::Null),
        }
    }
}

/// The shape an aggregation's answer is built in. A route that writes the answer as it is
/// wants the bytes ([`Shape::Body`]): the documents are written once, as JSON, and counted
/// as they are written, with no value of the whole answer built beside them. A caller that
/// needs a value asks for [`Shape::Value`], and one that keeps the lease until it has sent what
/// it writes from the value (the MCP tool, which renders it its own way) for
/// [`Shape::ValueSent`].
#[derive(Clone, Copy, Debug)]
enum Shape {
    /// The value, charged as the body it would make.
    Value,
    /// The value, charged at what it holds as a value (every number is a value of its own, so
    /// that is many times its text), and then at what the caller says each document of it takes
    /// in what is written from it.
    ValueSent(fn(&Value) -> usize),
    Body,
}

/// [`aggregate`], also handing back the lease that holds what the value takes, and what is written
/// from it, in the request's memory budget and the node's pool (ADR-269). `None` for a pipeline
/// that ends in a sink, whose answer is a few counts. For a caller that sends the value
/// ([`crate::limits::hold_until_sent`]): dropped on return, the answers of slow clients would be
/// held by nothing. `written` counts the bytes the caller will make of one document of the
/// answer, all that are alive together: they are charged before the value is handed over.
pub async fn aggregate_value_held(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    pipeline: impl PipelineJson,
    written: fn(&Value) -> usize,
) -> Result<(Value, Option<kimmy_query::budget::Lease>), ApiError> {
    use tracing::Instrument;
    let limits = state.aggregate_limits();
    let (answer, _, hold) =
        aggregate_run_held(state, auth, db, coll, pipeline, limits, Shape::ValueSent(written))
            .instrument(op_span("aggregate", db, Some(coll)))
            .await?;
    Ok((answer.into_value(), hold))
}

/// [`aggregate`], also handing back the lease that holds the answer's bytes in the request's
/// memory budget and the node's pool (ADR-269). The route keeps it until the response body has
/// been sent, so an answer still being written counts against the pool; dropping it gives the
/// bytes back. Under [`aggregate`] it is dropped on return.
///
/// The answer is the body to send ([`Answer::Body`]) for a pipeline that answers documents,
/// written once and sized as it was written; a pipeline that ends in a sink answers a small
/// value.
pub async fn aggregate_held(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    pipeline: impl PipelineJson,
) -> Result<(Answer, kimmy_query::budget::Lease), ApiError> {
    use tracing::Instrument;
    let (answer, _, hold) =
        aggregate_run_held(state, auth, db, coll, pipeline, state.aggregate_limits(), Shape::Body)
            .instrument(op_span("aggregate", db, Some(coll)))
            .await?;
    Ok((answer, hold.unwrap_or_else(|| state.aggregate_limits().buffer.lease("the answer"))))
}

/// [`aggregate_run`], also answering how the source read was done, which `explain`
/// is held to by a test that compares the two (ADR-221). `None` for a
/// `$vectorSearch` source, which is not a filtered read.
pub(crate) async fn aggregate_run_stats(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    pipeline: impl PipelineJson,
    limits: aggregate::Limits,
) -> Result<(Value, Option<QueryStats>), ApiError> {
    let (answer, stats, _) =
        aggregate_run_held(state, auth, db, coll, pipeline, limits, Shape::Value).await?;
    Ok((answer.into_value(), stats))
}

/// A database-level pipeline (`POST /v1/db/{db}/aggregate`): it reads no collection, and its source is the
/// `$documents` that begins it. Authorized as a read of the database; a stage that reads a collection is
/// authorized for it, as on the collection route.
pub async fn aggregate_database_held(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    pipeline: impl PipelineJson,
) -> Result<(Answer, kimmy_query::budget::Lease), ApiError> {
    use tracing::Instrument;
    let limits = state.aggregate_limits();
    let (answer, _, hold) = async {
        kimmy_core::Error::validate_name(db)?;
        auth.require(Action::Read, db, None)?;
        let all_stages = parse_database_pipeline(pipeline)?;
        let sink = plan_sink(state, auth, db, "", &all_stages)?;
        if sink.as_ref().is_some_and(|s| s.replacing) {
            state.engine.refuse_ddl_if_own_stamps_would_be_refused()?;
        }
        // Made before the pipeline reads, and abandoned by the request if it fails before the sink takes it (ADR-272, decision 1)
        let stage = sink.as_ref().map(|plan| plan.stage.clone());
        if let Some(plan) = &sink {
            begin_stage_before_the_read(state, plan)?;
        }
        let ran = async {
            let body = all_stages.len() - usize::from(sink.is_some());
            let sink = sink
                .map(|sink| (sink, all_stages.last().expect("a sink is a stage of the pipeline")));
            // The stages are off the worker, as they are for a collection ([`aggregate_run_held`]).
            let outcome = {
                let _memo = resolve_memo::Scope::begin_bare();
                kimmy_storage::blocking(|| {
                    finish_pipeline(
                        state,
                        auth,
                        db,
                        &all_stages[..body],
                        Vec::new(),
                        &limits,
                        sink,
                        None,
                        Shape::Body,
                    )
                })?
            };
            finish_outcome(state, outcome).await
        }
        .await;
        if ran.is_err() {
            abandon_unspent_stage(state, stage.as_ref());
        }
        ran
    }
    .instrument(op_span("aggregate", db, None))
    .await?;
    Ok((answer, hold.unwrap_or_else(|| limits.buffer.lease("the answer"))))
}

/// [`aggregate_run_stats`], also answering the lease that holds the answer, for a pipeline that
/// answers documents (a sink answers counts and holds nothing).
async fn aggregate_run_held(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    pipeline: impl PipelineJson,
    limits: aggregate::Limits,
    shape: Shape,
) -> Result<(Answer, Option<QueryStats>, Option<kimmy_query::budget::Lease>), ApiError> {
    let meta = authorize(state, auth, Action::Read, db, coll)?;

    let all_stages = parse_pipeline(pipeline)?;
    // A trailing `$merge` or `$out` is checked, and its target resolved, before
    // anything is read (ADR-255).
    let sink = plan_sink(state, auth, db, coll, &all_stages)?;
    if sink.as_ref().is_some_and(|s| s.replacing) {
        state.engine.refuse_ddl_if_own_stamps_would_be_refused()?;
    }
    // The stage of a replacing `$out` is made before the pipeline reads, as the target stands now, so that a definition made on the
    // target while the pipeline reads is one the bind meets (ADR-272, decision 1). From here the request abandons the stage if it
    // fails before the sink takes it.
    let stage = sink.as_ref().map(|plan| plan.stage.clone());
    if let Some(plan) = &sink {
        begin_stage_before_the_read(state, plan)?;
    }
    let ran = async {
        let body = all_stages.len() - usize::from(sink.is_some());
        let stages = &all_stages[..body];

        let sink =
            sink.map(|sink| (sink, all_stages.last().expect("a sink is a stage of the pipeline")));

        // A `$vectorSearch` first stage is the source (ADR-216): the hits, as
        // documents, take the collection scan's place. It needs `search` as well
        // as the `read` above, and `k` bounds what enters the pipeline.
        if let Some(aggregate::Stage::VectorSearch(spec)) = stages.first() {
            let docs =
                crate::vectors::stage_documents(state, auth, db, coll, spec, &limits).await?;
            // This request's resolutions, from its source on (ADR-272, decision 11). Begun here, after the last await, and dropped with the
            // synchronous call below: the memo is the thread's, and a future may move threads at an await.
            let outcome = {
                let _memo = resolve_memo::Scope::begin(db, coll, &meta);
                // The rest is synchronous: its own function, so that the guard of the request's
                // deadline (ADR-266) cannot be alive across the `$vectorSearch` await above, which
                // a future may leave on one thread and resume on another.
                kimmy_storage::blocking(|| {
                    finish_pipeline(state, auth, db, &stages[1..], docs, &limits, sink, None, shape)
                })?
            };
            return finish_outcome(state, outcome).await;
        }

        // The source. A pipeline that begins with `$match` is read the way `find`
        // reads: the leading filter goes through `collect_matching`, so an indexed
        // equality or range fetches its candidates rather than the whole
        // collection, and the ceiling applies to what the filter *admits* rather
        // than to what the collection holds. Only the leading run of `$match`
        // stages is taken — `aggregate::leading_match` says why — and every later
        // stage runs exactly as it did, on exactly the input it had. A pipeline
        // with no leading `$match` is the collection, through the same scan.
        let (filter, consumed, what) = match aggregate::leading_match(stages) {
            Some((filter, consumed)) => (filter, consumed, "the leading $match"),
            None => (filter::Filter::AlwaysTrue, 0, "the source collection"),
        };
        // The scan is in the synchronous function with the rest, under the one guard of the
        // request's deadline, and under the request's resolutions (ADR-272, decision 11): no await from here on.
        // All of it is off the worker, and not only the read: the stages that come after a `$group` or a `$sort` run when the
        // read is over, and take as long as they take.
        let outcome = {
            let _memo = resolve_memo::Scope::begin(db, coll, &meta);
            kimmy_storage::blocking(|| {
                scan_pipeline(
                    state,
                    auth,
                    db,
                    (&meta, &filter, what),
                    &stages[consumed..],
                    &limits,
                    sink,
                    shape,
                )
            })?
        };
        finish_outcome(state, outcome).await
    }
    .await;
    if ran.is_err() {
        abandon_unspent_stage(state, stage.as_ref());
    }
    ran
}

/// Result of the synchronous portion of an aggregation: either ready to answer, or a replacing
/// `$out` whose hidden stage has been written and awaits its async confirmation and bind tail.
enum PipelineOutcome {
    Ready {
        answer: Answer,
        stats: Option<QueryStats>,
        hold: Option<kimmy_query::budget::Lease>,
    },
    PendingOut {
        pending: Box<kimmy_storage::PendingBind>,
        inserted: u64,
        commits: u64,
        stats: Option<QueryStats>,
    },
}

#[cfg(test)]
impl PipelineOutcome {
    fn into_ready(self) -> (Answer, Option<QueryStats>, Option<kimmy_query::budget::Lease>) {
        match self {
            Self::Ready { answer, stats, hold } => (answer, stats, hold),
            Self::PendingOut { .. } => {
                panic!("expected ready pipeline outcome, got PendingOut")
            }
        }
    }
}

/// Complete a [`PipelineOutcome`]: passes through an already-built answer, or runs the async
/// confirmation and bind tail of a replacing `$out` once the thread-local resolution memo has been
/// dropped.
async fn finish_outcome(
    state: &SharedState,
    outcome: PipelineOutcome,
) -> Result<(Answer, Option<QueryStats>, Option<kimmy_query::budget::Lease>), ApiError> {
    match outcome {
        PipelineOutcome::Ready { answer, stats, hold } => Ok((answer, stats, hold)),
        PipelineOutcome::PendingOut { pending, inserted, commits, stats } => {
            let pending = *pending;
            let stage_created = pending.stage_created();
            // A request cut here (the client went, the deadline came) drops `pending` at this await: the handle's drop hands the
            // stage to the scan of this member's own stages, which abandons it as soon as this member may mint again.
            if let Err(e) = confirm_ddl(state, stage_created).await {
                abandon_stage_of(state, pending);
                return Err(e);
            }
            let bind_stamp = kimmy_storage::blocking(|| state.engine.bind_out_stage(pending))?;
            let mut body = json!({
                "documents": [],
                "count": 0,
                "out": { "inserted": inserted, "commits": commits },
            });
            // The binding has committed: a confirmation that cannot be read is a body without one, never a failed `$out`.
            match confirm_ddl(state, bind_stamp).await {
                Ok(Some(confirmation)) => body["confirmation"] = confirmation,
                Ok(None) => {}
                Err(e) => tracing::warn!(
                    error = %e.message,
                    "the confirmation of a binding that has committed could not be read; the answer carries none"
                ),
            }
            Ok((Answer::Json(body), stats, None))
        }
    }
}

/// The keys of an index range, held to the request's budget while the scan collects them.
struct IndexKeys<'a> {
    account: std::cell::RefCell<Account<'a>>,
    /// The bytes of the keys held now, charged to the lease or not (see [`Account::Later`]).
    held: std::cell::Cell<usize>,
    /// How many keys are held now.
    keys: std::cell::Cell<usize>,
    /// The bytes of the matched documents a write holds now (see [`kimmy_storage::MatchHold`]);
    /// none for a read.
    documents: std::cell::Cell<usize>,
    /// Whether the lease stays at the most the request has held, and is charged for a
    /// growth past it only, instead of being charged for each key and given back when the
    /// keys are (a write that gathers its range again for each chunk, see
    /// [`IndexKeys::of_a_write`]).
    keep: bool,
    /// The page of a `find`: a small one counts the keys that are not charged here
    /// ([`Held::hold_beside`]).
    page: Option<&'a Held<'a>>,
}

/// The lease the keys are charged to.
enum Account<'a> {
    Open(Lease),
    /// No lease yet: the keys held are not charged until there are more than `free` of them,
    /// and then the lease is made, by `lease` from `memory`, and charged for all of them. A
    /// read whose keys stay within what its page may hold, or that holds none (every path of a
    /// `find` but one), has no lease, no budget and no pool to touch.
    Later {
        memory: &'a crate::limits::AggregateMemory,
        free: usize,
        lease: fn(&crate::limits::AggregateMemory) -> Lease,
    },
}

impl<'a> IndexKeys<'a> {
    /// The bytes held now, keys and documents together: what a lease that is kept is charged
    /// up to.
    fn level(&self) -> usize {
        self.held.get().saturating_add(self.documents.get())
    }

    fn new(lease: Lease) -> Self {
        IndexKeys {
            account: std::cell::RefCell::new(Account::Open(lease)),
            held: 0.into(),
            keys: 0.into(),
            documents: 0.into(),
            keep: false,
            page: None,
        }
    }

    /// Keys of a `find` with a window of `window` documents (`skip + limit`). The first pass
    /// wants that many, a pass holds one more than it wants for the moment a smaller key
    /// replaces the largest, and a page holds at most `MAX_LIMIT` documents unpooled: so the
    /// keys of a pass that fits the window, to that many, are not charged. The one that goes
    /// past it makes the lease on the node's pool, under the request's limit, and is charged
    /// for every key held from then on.
    fn of_a_find(memory: &'a crate::limits::AggregateMemory, window: usize) -> Self {
        fn lease(memory: &crate::limits::AggregateMemory) -> Lease {
            memory.budget().lease_worded("the index range of the filter", FIND_RANGE_KEYS)
        }
        let free = window.min(MAX_LIMIT).saturating_add(1);
        IndexKeys {
            account: std::cell::RefCell::new(Account::Later { memory, free, lease }),
            held: 0.into(),
            keys: 0.into(),
            documents: 0.into(),
            keep: false,
            page: None,
        }
    }

    /// Keys of an `update`, `delete` or `find_and_modify` whose filter an index serves. The
    /// engine gathers every key of the range under the writer before it reads a document,
    /// and gathers it again for each `multi_chunk_docs` documents of a `multi` write. The first `MAX_CHUNK_DOCS` keys
    /// of a gather, as many as the documents a chunk may hold, are not charged, so an ordinary
    /// indexed write never touches the pool; the key past them makes the lease, charged for
    /// every key held then and every one after. The documents the write matches are charged
    /// on the same lease once it is made (see [`kimmy_storage::MatchHold`]).
    ///
    /// The lease never waits for the pool: a write holds the single writer, and a wait there
    /// would stall every other write (see [`crate::limits::AggregateMemory::budget_without_wait`]).
    /// And it is kept at the most the request has held, to the end of the request, since a
    /// chunk after the first that found the pool full would be refused after a commit, which
    /// is `500 partially_applied` (ADR-192): a later chunk asks the pool for what its keys and
    /// documents come to past the most an earlier chunk held, and for nothing when they come
    /// to no more. A chunk ends where the limit or the pool has no room for one more document, and
    /// is refused only if its first finds none: after a commit the answer is `partially_applied`
    /// with the counts.
    fn of_a_write(memory: &'a crate::limits::AggregateMemory) -> Self {
        fn lease(memory: &crate::limits::AggregateMemory) -> Lease {
            memory.budget_without_wait().lease_worded("what the write holds", WRITE_RANGE_KEYS)
        }
        IndexKeys {
            account: std::cell::RefCell::new(Account::Later {
                memory,
                free: kimmy_storage::MAX_CHUNK_DOCS,
                lease,
            }),
            held: 0.into(),
            keys: 0.into(),
            documents: 0.into(),
            keep: true,
            page: None,
        }
    }
}

impl kimmy_storage::KeyHold for IndexKeys<'_> {
    fn take(&self, len: usize) -> kimmy_core::Result<()> {
        let bytes = kimmy_query::budget::held_set_key(len);
        self.held.set(self.held.get().saturating_add(bytes));
        self.keys.set(self.keys.get() + 1);
        let mut account = self.account.borrow_mut();
        let mut charge = bytes;
        if let Account::Later { memory, free, lease } = &*account
            && self.keys.get() > *free
        {
            *account = Account::Open(lease(memory));
            charge = self.level();
            // The lease has them all from here on.
            if let Some(page) = self.page {
                page.give_beside(self.held.get() - bytes);
            }
        }
        let charged = match &mut *account {
            // A lease that is kept has what the request held at the most; what is held now
            // is charged only past that.
            Account::Open(lease) if self.keep => {
                lease.charge(self.level().saturating_sub(lease.bytes()))
            }
            Account::Open(lease) => lease.charge(charge),
            Account::Later { .. } => match self.page {
                Some(page) => page.hold_beside(bytes),
                None => Ok(()),
            },
        };
        #[cfg(test)]
        if charged.is_ok() {
            key_hooks::taken(self.held.get());
        }
        charged
    }

    fn give(&self, len: usize) {
        // A lease that is kept stands at the most the request held; giving back from it would
        // break that. Only a read that replaces its largest key gives one back.
        debug_assert!(!self.keep, "a kept lease is given back only whole, by the request's end");
        let bytes = kimmy_query::budget::held_set_key(len).min(self.held.get());
        self.held.set(self.held.get() - bytes);
        self.keys.set(self.keys.get().saturating_sub(1));
        match &mut *self.account.borrow_mut() {
            Account::Open(lease) => lease.release(bytes),
            Account::Later { .. } => self.page.iter().for_each(|page| page.give_beside(bytes)),
        }
    }

    fn give_all(&self) {
        let bytes = self.held.replace(0);
        self.keys.set(0);
        match &mut *self.account.borrow_mut() {
            Account::Open(lease) if !self.keep => lease.release(bytes),
            Account::Open(_) => {}
            Account::Later { .. } => self.page.iter().for_each(|page| page.give_beside(bytes)),
        }
    }

    fn is_charged(&self) -> bool {
        matches!(&*self.account.borrow(), Account::Open(_))
    }
}

/// What a matched document takes, with `body` bytes of its stored image.
fn held_of_a_match(doc: &Document, body: usize) -> usize {
    kimmy_query::budget::held_bytes(doc).saturating_add(kimmy_query::budget::held_blob(body))
}

impl kimmy_storage::MatchHold for IndexKeys<'_> {
    /// The document and its stored body, charged on the lease if the keys have made one. A
    /// write that has not (its range is within what a write may match unpooled, or it is not an
    /// index range) holds its documents as it always has, uncharged, and the estimate is not
    /// worked out.
    fn take(&self, doc: &Document, body: usize) -> kimmy_core::Result<()> {
        // The documents are charged for their growth past the lease, which only a kept lease
        // has the mark for, and `give_all` below lets them go without releasing anything.
        debug_assert!(self.keep, "the documents of a match are charged on a kept lease only");
        let mut account = self.account.borrow_mut();
        let Account::Open(lease) = &mut *account else {
            return Ok(());
        };
        self.documents.set(self.documents.get().saturating_add(held_of_a_match(doc, body)));
        lease.charge(self.level().saturating_sub(lease.bytes()))
    }

    /// Where the limit of the request or the pool has no room for it, the chunk ends with the documents it has: a write
    /// of many chunks does not need them all at once.
    fn take_another(&self, doc: &Document, body: usize) -> kimmy_core::Result<bool> {
        let mut account = self.account.borrow_mut();
        let Account::Open(lease) = &mut *account else {
            return Ok(true);
        };
        let before = self.documents.get();
        self.documents.set(before.saturating_add(held_of_a_match(doc, body)));
        let has_room = lease.charge_if_room(self.level().saturating_sub(lease.bytes()));
        if !has_room {
            self.documents.set(before);
        }
        Ok(has_room)
    }

    fn give_all(&self) {
        self.documents.set(0);
    }
}

mod resolve_memo;

/// Test-only: what the thread runs after each key its `IndexKeys` holds, with the bytes
/// held then. A test that needs a read to be at a known place (holding some of the pool, and
/// not yet done) stops it here.
#[cfg(test)]
pub(crate) mod key_hooks {
    type Hook = Box<dyn FnMut(usize)>;

    thread_local! {
        static AFTER_KEY: std::cell::RefCell<Option<Hook>> = const { std::cell::RefCell::new(None) };
    }

    pub(crate) fn after_each_key(hook: impl FnMut(usize) + 'static) {
        AFTER_KEY.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
    }

    pub(super) fn taken(held: usize) {
        AFTER_KEY.with(|slot| {
            if let Some(hook) = slot.borrow_mut().as_mut() {
                hook(held);
            }
        });
    }
}

/// How a `find` over an index range words a refusal for the keys it holds. The remedies of an
/// aggregation are not its: the range is read to put the page in `_id` order, and what makes
/// it smaller is the filter; what avoids it is a sort other than `{_id: 1}` (a sorted `find`
/// reads the range in index order and holds only `skip + limit` documents, which it refuses
/// past [`MAX_SORT_WINDOW`], so a sort is not offered to a client that cannot page with it);
/// and a large `skip` is what a `cursor` replaces.
const FIND_RANGE_KEYS: kimmy_query::budget::Wording = kimmy_query::budget::Wording {
    holder: "one find",
    over_limit: "narrow the filter on the indexed field so that its range is smaller; sort by \
                 anything but {_id: 1} ({_id: -1} included) when skip + limit is at most 10000, \
                 which reads the range in index order and holds only the page; use a smaller \
                 skip, paging with `cursor`; or raise aggregate.memory_limit_bytes",
    pool_busy: "narrow the filter on the indexed field, sort by anything but {_id: 1} when \
                skip + limit is at most 10000, or use a smaller skip",
};

/// How an `update`, `delete` or `find_and_modify` over an index range words a refusal for what
/// it holds: the keys it gathers and one document beside them, since a write of many goes on in the
/// next commit where there is no room for more. The write has no `cursor` and no sort to offer: what
/// makes the range smaller is the filter, and one that is too large for one write can be written as
/// several, each over part of it.
const WRITE_RANGE_KEYS: kimmy_query::budget::Wording = kimmy_query::budget::Wording {
    holder: "one write",
    over_limit: "narrow the filter on the indexed field so that its range is smaller, which \
                 can be done in several writes, each over part of the range; or raise \
                 aggregate.memory_limit_bytes",
    pool_busy: "narrow the filter on the indexed field so that its range is smaller",
};

/// An aggregation over a collection, from the read of its source to the answer, under the
/// request's deadline: `source` is the collection, the filter that narrows the read and what
/// the filter is called in a refusal, and `stages` what follows the leading `$match`.
///
/// A pipeline whose first stage streams (ADR-270) pushes each document into the chain of
/// stages as the scan reads it, and the scan ends when the chain is done with its input, so
/// nothing holds the source and a full `$limit` leaves the rest of the collection unread. The
/// ceiling on a source is then not a ceiling on the pipeline: what holds documents (a stage
/// that blocks, the answer) holds them to the request's budget.
/// Any other pipeline reads its source whole, as it always has.
#[allow(clippy::too_many_arguments)]
fn scan_pipeline(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    source: (&CollectionMeta, &filter::Filter, &str),
    stages: &[aggregate::Stage],
    limits: &aggregate::Limits,
    sink: Option<(SinkPlan, &aggregate::Stage)>,
    shape: Shape,
) -> Result<PipelineOutcome, ApiError> {
    let (meta, filter, what) = source;
    // `visit_matching_until` sets the same deadline for its own walk, inside this one: the
    // earlier of two scopes holds, and both are the request's, so they are the one instant.
    let _work = crate::limits::work_scope(state);

    // When a leading `$sort` (directly after any leading `$match`) is satisfied by a
    // non-multikey index's entry order, stream directly in index order and elide `$sort`.
    // The storage scan re-checks `multikey` and that the unkeyed run is empty inside its
    // read snapshot; `Ok(None)` falls through cleanly before pushing any document.
    if let Some(aggregate::Stage::Sort(sort_keys)) = stages.first()
        && let Some((plan, sort_order)) = plan_sort_access(filter, sort_keys, &meta.indexes)
        && let Some(result) = try_index_ordered_pipeline(
            state,
            auth,
            db,
            source,
            &stages[1..],
            limits,
            &plan,
            sort_order,
        )?
    {
        return conclude(state, (result.0, result.1), limits, sink, Some(result.2), shape);
    }

    let (docs, held, stats) = if pipeline::streams_source(stages) {
        let run = |stage: &aggregate::Stage, docs, arrived| {
            run_stage(state, auth, db, stage, docs, arrived, limits, &[])
        };
        let mut chain = pipeline::build(stages, &run, limits, &[]);
        // A chain that is full before it is pushed anything reads nothing: no index walk and no
        // document. The parser refuses `$limit: 0`, but the reordering makes a window that
        // takes nothing of `$limit 3, $skip 5`, so the scan asks.
        let full = chain.is_full();
        // The scan answers `core::Error`s and the chain the executor's, so a failure of the
        // chain ends the scan and is kept to be returned when it is over.
        let mut failed = None;
        // The source has no ceiling, so the keys of an index range taken in `_id` order are
        // bounded by what the pipeline will take when that is known (a `$skip` and a
        // `$limit` at its head), and otherwise held to the request's budget as they are
        // collected: a range is read whole to find its smallest keys.
        let keys = IndexKeys::new(limits.buffer.lease("the index range of $match"));
        let bounds = ScanBounds {
            stop_after: None,
            want: pipeline::source_bound(stages),
            hold: Some(&keys),
            asked: &[],
        };
        // Under `blocking` as a whole: the walks below are, but an `_id` lookup is read inline
        // there, and what the chain and the lease charge there can wait for the pool.
        let stats = if full {
            QueryStats::planned(&plan_access(filter, &meta.indexes))
        } else {
            kimmy_storage::blocking(|| {
                visit_matching_bounded(
                    state,
                    meta,
                    filter,
                    Order::ById { after: None },
                    bounds,
                    |_, doc| match chain.push(doc) {
                        Ok(flow) => Ok(flow == pipeline::Flow::More),
                        Err(e) => {
                            failed = Some(e);
                            Ok(false)
                        }
                    },
                )
            })?
        };
        if let Some(e) = failed {
            return Err(e);
        }
        let (docs, held) = chain.finish_held()?;
        (docs, held, stats)
    } else {
        // The first stage needs the whole of its input, so the source is read whole, and what
        // ends the read is the request's memory limit (ADR-269, ADR-315): each document
        // is charged as it is read, and the read ends at the one that passes the limit,
        // rather than materialising everything the filter admits in order to refuse it. A
        // caller that set a number of documents ends it one past that.
        let mut docs = Vec::new();
        let mut read = limits.buffer.lease("the source read");
        // The keys an inexact index range holds to deliver its documents in `_id` order are
        // charged too.
        let keys = IndexKeys::new(limits.buffer.lease("the index range of $match"));
        let ceiling = limits.max_documents.map(|max| max.saturating_add(1));
        // The keys are taken in passes, so that a range of which the filter leaves little is not
        // refused for the keys of all of it.
        let want = Some(ceiling.unwrap_or_else(|| keys_in_a_pass(limits)));
        let bounds = ScanBounds { stop_after: ceiling, want, hold: Some(&keys), asked: &[] };
        // Under `blocking`, as the streaming read above is: `read` can wait for the pool.
        let stats = kimmy_storage::blocking(|| {
            visit_matching_bounded(
                state,
                meta,
                filter,
                Order::ById { after: None },
                bounds,
                |_, doc| {
                    read.charge_doc(&doc)?;
                    docs.push(doc);
                    Ok(true)
                },
            )
        })?;
        // The first stage charges what it is given as its own input, so the read gives
        // its bytes back as the documents are handed over.
        drop(read);
        check_source(what, docs.len(), limits)?;
        let (docs, held) =
            run_stages_held(state, auth, db, stages, docs, limits, &[], pipeline::OUTPUT)?;
        (docs, held, stats)
    };
    conclude(state, (docs, held), limits, sink, Some(stats), shape)
}

/// How many keys the first pass over an inexact index range takes for a stage that needs its whole
/// input: 100,000, halved until an eighth of the request's memory limit holds them, a key being
/// charged some 80 to 100 bytes. It refuses nothing: a later pass takes twice as many as the one
/// before.
fn keys_in_a_pass(limits: &aggregate::Limits) -> usize {
    let held = limits.buffer.cap() / 800;
    let mut keys = 100_000;
    while keys > held.max(1) {
        keys /= 2;
    }
    keys
}

/// Stream a pipeline whose leading `$sort` was satisfied by `plan` in `sort_order`, eliding
/// `$sort` and running only `rest` (the stages after `$sort`).
///
/// Returns `Ok(None)` without pushing any document when the index became multikey, holds
/// unkeyed documents, or was dropped inside the read snapshot, so the caller falls through to
/// the standard `scan_pipeline` path with the in-memory `$sort` intact.
#[allow(clippy::too_many_arguments, clippy::type_complexity)]
fn try_index_ordered_pipeline(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    source: (&CollectionMeta, &filter::Filter, &str),
    rest: &[aggregate::Stage],
    limits: &aggregate::Limits,
    plan: &plan::IndexPlan,
    sort_order: plan::IndexSortOrder,
) -> Result<Option<(Vec<bson::Document>, Option<Lease>, QueryStats)>, ApiError> {
    let (meta, filter, what) = source;
    let scan = kimmy_storage::IndexScan {
        index_id: plan.index_id,
        ranges: &plan.ranges,
        both_bounds: plan.both_bounds,
        exact: plan.exact,
    };
    let delivery = kimmy_storage::CandidateOrder::IndexOrder {
        reverse: sort_order.reverse,
        tie_descending: sort_order.tie_descending,
        after: None,
    };

    if pipeline::streams_source(rest) {
        let run = |stage: &aggregate::Stage, docs, arrived| {
            run_stage(state, auth, db, stage, docs, arrived, limits, &[])
        };
        let mut chain = pipeline::build(rest, &run, limits, &[]);
        if chain.is_full() {
            let mut stats = QueryStats::planned(&Access::Index(plan.clone()));
            stats.sort_by_index = true;
            let (docs, held) = chain.finish_held()?;
            return Ok(Some((docs, held, stats)));
        }
        let mut failed: Option<ApiError> = None;
        let mut recheck = Recheck {
            filter,
            stop_after: None,
            examined: 0,
            matched: 0,
            visit: |_, doc| match chain.push(doc) {
                Ok(flow) => Ok(flow == pipeline::Flow::More),
                Err(e) => {
                    failed = Some(e);
                    Ok(false)
                }
            },
        };
        let outcome = kimmy_storage::blocking(|| {
            state.engine.visit_index_candidates_versioned_held(
                meta,
                &scan,
                delivery,
                kimmy_storage::WalkScope::Request,
                kimmy_storage::ScanExtras { hold: None, asked: &[] },
                |_, version, doc| Ok(recheck.take(version, doc)?),
            )
        })?;
        let (examined, matched) = (recheck.examined, recheck.matched);
        let Some(outcome) = outcome else {
            return Ok(None);
        };
        if let Some(e) = failed {
            return Err(e);
        }
        let (docs, held) = chain.finish_held()?;
        let stats = QueryStats {
            index: Some(plan.index_name.clone()),
            fields_used: plan.fields_used,
            examined,
            matched,
            probes: plan.ranges.len(),
            index_entries: Some(outcome.entries),
            unkeyed: Some(outcome.unkeyed),
            id_lookup: false,
            sort_by_index: true,
            live_count: false,
            index_covered: false,
        };
        Ok(Some((docs, held, stats)))
    } else {
        let mut docs = Vec::new();
        let mut read = limits.buffer.lease("the source read");
        let mut failed: Option<ApiError> = None;
        let ceiling = limits.max_documents.map(|max| max.saturating_add(1));
        let mut recheck = Recheck {
            filter,
            stop_after: ceiling,
            examined: 0,
            matched: 0,
            visit: |_, doc| {
                if let Err(e) = read.charge_doc(&doc) {
                    failed = Some(e.into());
                    return Ok(false);
                }
                docs.push(doc);
                Ok(true)
            },
        };
        let outcome = kimmy_storage::blocking(|| {
            state.engine.visit_index_candidates_versioned_held(
                meta,
                &scan,
                delivery,
                kimmy_storage::WalkScope::Request,
                kimmy_storage::ScanExtras { hold: None, asked: &[] },
                |_, version, doc| Ok(recheck.take(version, doc)?),
            )
        })?;
        let (examined, matched) = (recheck.examined, recheck.matched);
        let Some(outcome) = outcome else {
            drop(read);
            return Ok(None);
        };
        if let Some(e) = failed {
            return Err(e);
        }
        drop(read);
        check_source(what, docs.len(), limits)?;
        let (docs, held) =
            run_stages_held(state, auth, db, rest, docs, limits, &[], pipeline::OUTPUT)?;
        let stats = QueryStats {
            index: Some(plan.index_name.clone()),
            fields_used: plan.fields_used,
            examined,
            matched,
            probes: plan.ranges.len(),
            index_entries: Some(outcome.entries),
            unkeyed: Some(outcome.unkeyed),
            id_lookup: false,
            sort_by_index: true,
            live_count: false,
            index_covered: false,
        };
        Ok(Some((docs, held, stats)))
    }
}

/// Refuse a source that admitted more documents than [`aggregate::Limits::max_documents`], when
/// the caller set it.
fn check_source(what: &str, read: usize, limits: &aggregate::Limits) -> Result<(), ApiError> {
    match limits.max_documents {
        Some(max) if read > max => Err(ApiError::bad_request(format!(
            "{what} admits more than {max} documents, the pipeline limit. Narrow it with a more \
             selective $match"
        ))),
        _ => Ok(()),
    }
}

/// Everything after the source of an aggregation, under the request's deadline: the
/// stages, then the write of a sink or the answer.
#[allow(clippy::too_many_arguments)]
fn finish_pipeline(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    stages: &[aggregate::Stage],
    docs: Vec<bson::Document>,
    limits: &aggregate::Limits,
    sink: Option<(SinkPlan, &aggregate::Stage)>,
    source_stats: Option<QueryStats>,
    shape: Shape,
) -> Result<PipelineOutcome, ApiError> {
    let _work = crate::limits::work_scope(state);
    let docs = run_stages_held(state, auth, db, stages, docs, limits, &[], pipeline::OUTPUT)?;
    conclude(state, docs, limits, sink, source_stats, shape)
}

/// The end of an aggregation: the write of a sink, or the answer, built from the documents
/// the stages left. `held` is the lease that charged them as they arrived at the end of the
/// chain, if one did: it becomes the lease of what is built from them, under that holder's
/// name, so they are not walked a second time to be charged again (ADR-270).
fn conclude(
    state: &SharedState,
    (docs, held): (Vec<bson::Document>, Option<Lease>),
    limits: &aggregate::Limits,
    sink: Option<(SinkPlan, &aggregate::Stage)>,
    source_stats: Option<QueryStats>,
    shape: Shape,
) -> Result<PipelineOutcome, ApiError> {
    // `held` is trusted to have charged `docs`, and only the end of a chain makes one, charged
    // for every document it holds as it took it ([`pipeline::Chain::finish_held`]).
    debug_assert!(
        held.as_ref()
            .is_none_or(|lease| lease.bytes() >= kimmy_query::budget::held_docs_bytes(&docs)),
        "a lease handed to the answer must have charged its documents"
    );
    if let Some((sink, last)) = sink {
        // The documents are held while the sink writes them, in the engine's chunks.
        let mut writing = match held {
            Some(lease) => lease.renamed("the documents the sink writes"),
            None => {
                let mut lease = limits.buffer.lease("the documents the sink writes");
                lease.charge_docs(&docs)?;
                lease
            }
        };
        // And the `_id` of each beside them: the sink holds the ones it has seen, to refuse an
        // output that names one twice before it writes any (ADR-315).
        let mut ticker = deadline::Ticker::new();
        for id in docs.iter().filter_map(|doc| doc.get(kimmy_storage::ID_FIELD)) {
            ticker.tick()?;
            writing.charge(kimmy_query::budget::held_bytes_bson(id))?;
        }
        return Ok(match write_sink(state, sink, last, docs)? {
            SinkReady::Done(body) => PipelineOutcome::Ready {
                answer: Answer::Json(body),
                stats: source_stats,
                hold: None,
            },
            SinkReady::PendingOut { pending, inserted, commits } => {
                PipelineOutcome::PendingOut { pending, inserted, commits, stats: source_stats }
            }
        });
    }

    // The answer (ADR-269). The output documents are held while it is built beside them,
    // so it is charged for both: the documents, and the JSON each becomes, by its
    // serialised length, document by document, so an answer that would pass the limit is
    // refused before the rest of it is built. The documents are dropped when it is built,
    // before the body is written from it, so the two never coexist with a third copy.
    let mut answer = match held {
        Some(lease) => lease.renamed("the answer"),
        None => {
            let mut lease = limits.buffer.lease("the answer");
            lease.charge_docs(&docs)?;
            lease
        }
    };
    let mut built_bytes = 0usize;
    let mut ticker = deadline::Ticker::new();
    let count = docs.len();
    // What will be written from the value, for a caller that sends it.
    let mut to_write = 0usize;
    let built = match shape {
        Shape::Value | Shape::ValueSent(_) => {
            let mut documents: Vec<Value> = Vec::with_capacity(count);
            for doc in &docs {
                ticker.tick()?;
                let value = document_to_json(doc);
                let len = match shape {
                    Shape::ValueSent(written) => {
                        to_write = to_write.saturating_add(written(&value));
                        json_held(&value)
                    }
                    _ => json_len(&value),
                };
                answer.charge(len)?;
                built_bytes += len;
                documents.push(value);
            }
            Answer::Json(json!({ "documents": documents, "count": count }))
        }
        Shape::Body => {
            // The body is written once: each document straight into it, charged by the
            // bytes it took, so the refusal comes at the same document and the same total
            // as when each was counted apart, and nothing past the document that passes the
            // limit is written. What is not a document's (the framing and the count) is
            // under a hundred bytes and not charged, as it was not.
            use std::io::Write as _;
            let mut body = crate::limits::ChunkWriter::new();
            // Writing to memory cannot fail; a value that could not be written is charged as
            // it got, as `json_len` counts it.
            let _ = body.write_all(b"{\"documents\":[");
            for (at, doc) in docs.iter().enumerate() {
                ticker.tick()?;
                if at > 0 {
                    let _ = body.write_all(b",");
                }
                let start = body.len();
                let _ = serde_json::to_writer(&mut body, &document_to_json(doc));
                let len = body.len() - start;
                answer.charge(len)?;
                built_bytes += len;
            }
            let _ = write!(body, "],\"count\":{count}}}");
            Answer::Body(body.finish())
        }
    };
    drop(docs);
    // The documents are gone; what is left of the answer is its JSON, which is what a body
    // written from it takes, or the value.
    let doc_bytes = answer.bytes() - built_bytes;
    answer.release(doc_bytes);
    // What the caller makes of the value stands beside it, and is charged before any of it is
    // made (ADR-315). Zero for the other shapes.
    answer.charge(to_write)?;
    Ok(PipelineOutcome::Ready { answer: built, stats: source_stats, hold: Some(answer) })
}

/// The bytes `value` takes as JSON, counted as it is written and never held.
fn json_len(value: &Value) -> usize {
    struct Count(usize);
    impl std::io::Write for Count {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 = self.0.saturating_add(buf.len());
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    // Writing to a counter cannot fail; a value that cannot be written is counted as it
    // got.
    let _ = serde_json::to_writer(&mut count, value);
    count.0
}

/// The estimate of the memory `value` holds as a value, its own struct included: the slots of its
/// arrays and the entries of its objects, which grow by doubling, and its texts.
fn json_held(value: &Value) -> usize {
    use kimmy_query::budget::{held_blob, held_entry, held_grown};
    let heap = match value {
        Value::String(s) => held_blob(s.len()),
        Value::Array(items) => {
            items.iter().fold(0usize, |sum, item| sum.saturating_add(json_held(item)))
        }
        Value::Object(fields) => fields.iter().fold(0usize, |sum, (name, value)| {
            sum.saturating_add(held_blob(name.len()))
                .saturating_add(held_entry::<usize>() + held_grown::<(u64, String)>())
                .saturating_add(json_held(value))
        }),
        _ => 0,
    };
    heap.saturating_add(held_grown::<Value>())
}

/// How the end of a `$facet` branch's chain is named in a refusal for the bytes it holds.
const FACET_OUTPUT: &str = "the output of a $facet branch";

/// How the end of the chain of a `$lookup` or `$unionWith` sub-pipeline is named in a refusal for
/// the bytes it holds.
const SUB_OUTPUT: &str = "the output of a sub-pipeline";

/// Run stages in order, as a chain of sinks (ADR-270): the stages that read storage go
/// to the functions here that hold a storage handle, everything else to the pure pipeline,
/// each through [`run_stage`].
///
/// `vars` is what an enclosing `$lookup` `let` bound — empty at the top level,
/// and the reason this is a function rather than a loop in `aggregate`: a
/// sub-pipeline runs through the same dispatch, so a `$lookup` nested inside
/// another's pipeline is authorized and executed exactly as an outer one is.
#[allow(clippy::too_many_arguments)]
fn run_stages(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    stages: &[aggregate::Stage],
    docs: Vec<bson::Document>,
    limits: &aggregate::Limits,
    vars: &[Binding<'_>],
    output: &'static str,
) -> Result<Vec<bson::Document>, ApiError> {
    run_stages_held(state, auth, db, stages, docs, limits, vars, output).map(|(docs, _)| docs)
}

/// [`run_stages`], also handing over the lease that charged the output as it arrived at the
/// end of the chain, if it did (see [`pipeline::Chain::finish_held`]). `output` is how the end
/// of the chain is named in a refusal: [`OUTPUT`] for the request's pipeline, and for a
/// `$facet` branch or a sub-pipeline a name of its own, so that a refusal inside one does not
/// read as the request's answer.
#[allow(clippy::too_many_arguments)]
fn run_stages_held(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    stages: &[aggregate::Stage],
    docs: Vec<bson::Document>,
    limits: &aggregate::Limits,
    vars: &[Binding<'_>],
    output: &'static str,
) -> Result<(Vec<bson::Document>, Option<Lease>), ApiError> {
    let run = |stage: &aggregate::Stage, docs, arrived| {
        run_stage(state, auth, db, stage, docs, arrived, limits, vars)
    };
    let mut chain = pipeline::build_into(stages, &run, limits, vars, output);
    // The input is already in memory, whole (the source, a `$facet` branch's copy, a
    // `$lookup` or `$unionWith` sub-pipeline's documents), and goes in as it is: there is no
    // scan to stop, so the answer of the push is not needed.
    let _more = chain.push_all(docs)?;
    chain.finish_held()
}

/// One stage on all of its input: the stages that hold a storage handle (the two `$lookup`
/// forms, `$graphLookup`, `$unionWith`) and `$facet` go to the functions here, everything
/// else to the pure pipeline. `arrived` is the lease that charged the input as it was
/// collected one document at a time, if it was (ADR-270): the stage takes it as the hold on
/// its input and does not charge the same bytes again.
#[allow(clippy::too_many_arguments)]
fn run_stage(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    stage: &aggregate::Stage,
    docs: Vec<bson::Document>,
    arrived: Option<Lease>,
    limits: &aggregate::Limits,
    vars: &[Binding<'_>],
) -> Result<Vec<bson::Document>, ApiError> {
    Ok(match stage {
        aggregate::Stage::Lookup {
            from,
            as_field,
            join: aggregate::Join::Equality { local_field, foreign_field },
        } => {
            let mut held = aggregate::Held::enter_with(stage, &docs, limits, arrived)?;
            lookup(
                state,
                auth,
                db,
                from,
                local_field,
                foreign_field,
                as_field,
                docs,
                limits,
                &mut held.output,
            )?
        }
        aggregate::Stage::Lookup {
            from,
            as_field,
            join: aggregate::Join::Pipeline { vars: let_vars, stages: sub, lead },
        } => {
            let mut held = aggregate::Held::enter_with(stage, &docs, limits, arrived)?;
            lookup_pipeline(
                state,
                auth,
                db,
                from,
                let_vars,
                sub,
                lead.as_deref(),
                as_field,
                docs,
                limits,
                vars,
                &mut held.output,
            )?
        }
        aggregate::Stage::GraphLookup(spec) => {
            let mut held = aggregate::Held::enter_with(stage, &docs, limits, arrived)?;
            graph_lookup(state, auth, db, spec, docs, limits, vars, &mut held.output)?
        }
        aggregate::Stage::UnionWith(spec) => {
            let mut held = aggregate::Held::enter_with(stage, &docs, limits, arrived)?;
            union_with(state, auth, db, spec, docs, limits, vars, &mut held.output)?
        }
        aggregate::Stage::Facet(facets) => {
            // `$facet` charges its input itself.
            drop(arrived);
            let answer = aggregate::run_facet(facets, docs, limits, |sub, input| {
                run_stages(state, auth, db, sub, input, limits, vars, FACET_OUTPUT)
            })?;
            vec![answer]
        }
        other => aggregate::apply_charged(other, docs, limits, vars, arrived)?,
    })
}

/// Where a trailing `$merge` or `$out` writes, once the request is known to be
/// allowed to write there (ADR-255, ADR-272).
pub(crate) struct SinkPlan {
    db: String,
    coll: String,
    /// The target as it stands: `None` when it does not exist yet, which the
    /// write creates.
    existing: Option<CollectionMeta>,
    /// True for a `$out` whose target already holds at least one live document: it stages into a
    /// hidden collection and swaps the name in one register event (ADR-272).
    replacing: bool,
    /// The hidden stage of a replacing `$out`, made before the pipeline reads (ADR-272, decision 1), until the sink takes it to write
    /// into. Shared with the request, which abandons whatever is still here when the pipeline fails; a request cut off while it
    /// reads drops it, and the handle's drop hands the stage to the scan of this member's own stages.
    stage: StageSlot,
}

/// Where a replacing `$out`'s unspent stage waits: the request's and its sink's, one token between them.
type StageSlot = std::sync::Arc<parking_lot::Mutex<Option<kimmy_storage::PendingBind>>>;

/// Whether `meta` holds at least one live document right now.
fn collection_has_any_doc(state: &SharedState, meta: &CollectionMeta) -> Result<bool, ApiError> {
    let mut holds = false;
    kimmy_storage::blocking(|| {
        state.engine.for_each_doc(meta, kimmy_storage::WalkScope::Request, |_, _| {
            holds = true;
            Ok(false)
        })
    })?;
    Ok(holds)
}

/// Check a pipeline's trailing `$merge` or `$out`, if it has one, and resolve its
/// target. Writes nothing, so `explain` asks it too.
///
/// Refused: a target the pipeline reads (the source or any `$lookup`, `$graphLookup` or
/// `$unionWith` collection at any depth) for `$merge` and for an insert-only `$out` into a
/// missing or empty target. A replacing `$out` (into a populated target) reads the bound physical
/// and writes only a hidden staging copy, so it may write its own source (ADR-272, decision 11).
/// A replacing `$out` into a collection with a vector configuration is refused `400` (ADR-272,
/// decision 12). Then the caller needs `write` on the target, and `ddl` as well when the target
/// does not exist, since the write creates it: an insert never creates a collection, and a
/// `write` grant is not a grant to shape the data.
pub(crate) fn plan_sink(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    stages: &[aggregate::Stage],
) -> Result<Option<SinkPlan>, ApiError> {
    let target = match stages.last() {
        Some(aggregate::Stage::Merge(spec)) => &spec.into,
        Some(aggregate::Stage::Out(target)) => target,
        _ => return Ok(None),
    };
    let is_out = matches!(stages.last(), Some(aggregate::Stage::Out(_)));
    let name = stages.last().map_or("", |s| s.name());
    let (target_db, target_coll) = (target.db.as_deref().unwrap_or(db), target.coll.as_str());
    kimmy_core::Error::validate_name(target_db)?;
    kimmy_core::Error::validate_name(target_coll)?;
    // An `$out` or `$merge` cannot name a stage as its target (ADR-272, decision 15)
    kimmy_core::Error::refuse_stage_name(target_coll)?;
    let reads_it = target_db == db
        && (target_coll == coll || aggregate::foreign_collections(stages).contains(&target_coll));
    let self_read_err = || {
        ApiError::bad_request(format!(
            "{name} cannot write `{target_db}`.`{target_coll}`: the pipeline reads it, as its \
             source or in a $lookup, $graphLookup or $unionWith. Write to a collection the \
             pipeline does not read"
        ))
    };
    if !is_out && reads_it {
        return Err(self_read_err());
    }
    auth.require(Action::Write, target_db, Some(target_coll))?;
    if kimmy_core::vector_meta::is_shadow(target_coll) {
        return Err(refuse_a_write_by_the_name_of_a_vector_collection(target_db, target_coll));
    }
    if kimmy_core::summary_meta::is_shadow(target_coll) {
        return Err(refuse_a_write_by_the_name_of_a_summary_collection(target_db, target_coll));
    }
    // The target is a name a client uses: resolved through the register FOR A WRITE (ADR-272, decision 7; D10), so a `$merge` or
    // `$out` into a name this member knows was superseded is refused like any write to it, and one into a swapped name writes the
    // physical it answers from and never makes a collection named like it
    let existing = match state.engine.resolve_for_write(target_db, target_coll).map(|r| r.meta) {
        Ok(meta) => Some(meta),
        Err(kimmy_storage::StorageError::Core(kimmy_core::Error::CollectionNotFound {
            ..
        })) => {
            if reads_it {
                return Err(self_read_err());
            }
            auth.require(Action::Ddl, target_db, Some(target_coll))?;
            None
        }
        Err(e) => return Err(e.into()),
    };
    if let Some(meta) = &existing {
        refuse_if_append_only(meta, target_db, target_coll, name)?;
    }
    let replacing = match (is_out, &existing) {
        (true, Some(meta)) => collection_has_any_doc(state, meta)?,
        _ => false,
    };
    if is_out && !replacing && reads_it {
        return Err(self_read_err());
    }
    if replacing && existing.as_ref().is_some_and(|meta| meta.vector.is_some()) {
        return Err(kimmy_storage::StorageError::OutTargetHasVectors {
            db: target_db.into(),
            logical: target_coll.into(),
        }
        .into());
    }
    if replacing && existing.as_ref().is_some_and(|meta| meta.summary.is_some()) {
        return Err(kimmy_storage::StorageError::OutTargetHasSummaries {
            db: target_db.into(),
            logical: target_coll.into(),
        }
        .into());
    }
    Ok(Some(SinkPlan {
        db: target_db.into(),
        coll: target_coll.into(),
        existing,
        replacing,
        stage: StageSlot::default(),
    }))
}

/// Make the hidden stage of a replacing `$out` before its pipeline reads, and leave it in the plan for the sink (ADR-272, decision 1).
/// Its deadline is this member's clock now plus what the request has left, never more than the cap every member reads the same.
fn begin_stage_before_the_read(state: &SharedState, plan: &SinkPlan) -> Result<(), ApiError> {
    if !plan.replacing {
        return Ok(());
    }
    let target_meta = plan.existing.as_ref().expect("a replacing $out has a resolved target");
    let given = *state.out_stage_budget.lock();
    let budget = given.unwrap_or_else(|| {
        crate::limits::request_time_left().unwrap_or(crate::limits::DEFAULT_REQUEST_TIMEOUT)
    });
    let budget_ms = u64::try_from(budget.as_millis())
        .unwrap_or(u64::MAX)
        .min(kimmy_core::register_state::MAX_OUT_DEADLINE_MS);
    let now_ms = state.engine.logical_clock_wall_ms().max(state.engine.clock_bound_now_ms());
    let stage_deadline = kimmy_core::Hlc::new(now_ms.saturating_add(budget_ms), 0);
    let pending = kimmy_storage::blocking(|| {
        state.engine.begin_out_stage(
            &plan.db,
            &plan.coll,
            target_meta.merge_policy,
            stage_deadline,
            true,
        )
    })?;
    *plan.stage.lock() = Some(pending);
    Ok(())
}

/// Abandon the stage a failed request still holds, if the sink has not taken it. The request has ended, and its deadline with it, so
/// the abandon is not cut by it.
fn abandon_unspent_stage(state: &SharedState, slot: Option<&StageSlot>) {
    let Some(pending) = slot.and_then(|slot| slot.lock().take()) else {
        return;
    };
    let _suspended = deadline::Deadline::suspend();
    abandon_stage_of(state, pending);
}

/// Abandon the stage of a replacing `$out` that will not be bound, in this request where this member can. Where it cannot (the writer
/// is busy, this member's own stamps are refused, the mint failed) the stage is the scan's, handed over by the handle's drop, and the
/// reason is logged: the request is answered with the error that ended it, never with this one.
fn abandon_stage_of(state: &SharedState, pending: kimmy_storage::PendingBind) {
    let stage = pending.physical().to_string();
    match kimmy_storage::blocking(|| state.engine.abandon_out_stage(pending)) {
        Ok(true) => {}
        Ok(false) => tracing::warn!(
            stage,
            "a replacing $out's stage could not be abandoned by its request; the scan of this member's own stages takes it"
        ),
        Err(error) => tracing::warn!(
            stage,
            %error,
            "a replacing $out's stage could not be abandoned by its request; the scan of this member's own stages takes it"
        ),
    }
}

/// Result of [`write_sink`]: either already answered (`$merge` or insert-only `$out`), or staged
/// and awaiting its async confirmation and bind tail (replacing `$out`).
#[derive(Debug)]
enum SinkReady {
    Done(Value),
    PendingOut { pending: Box<kimmy_storage::PendingBind>, inserted: u64, commits: u64 },
}

#[cfg(test)]
impl SinkReady {
    fn into_done(self) -> Value {
        match self {
            Self::Done(v) => v,
            Self::PendingOut { .. } => panic!("expected synchronous sink answer, got PendingOut"),
        }
    }
}

/// Write a pipeline's output through the sink stage that ends it, and answer with
/// the counts instead of documents (or a pending stage binding for a replacing `$out`): the shape
/// of an aggregate answer, with no documents, and the stage's own counts under its name.
fn write_sink(
    state: &SharedState,
    plan: SinkPlan,
    stage: &aggregate::Stage,
    docs: Vec<bson::Document>,
) -> Result<SinkReady, ApiError> {
    let SinkPlan { db, coll, existing, replacing, stage: slot } = plan;
    let is_out = matches!(stage, aggregate::Stage::Out(_));
    // A refused output creates nothing: its `_id`s are checked before the target
    // is created, as `write_documents` checks them before its first chunk.
    state.engine.check_output_ids(&docs)?;
    if is_out {
        state.engine.check_unique_output_ids(&docs)?;
    }
    // And so are the target's indexes: an output one of them cannot key is `400`
    // with the target as it was. A target that does not exist has none.
    let mode = match stage {
        aggregate::Stage::Merge(spec) => kimmy_storage::SinkMode::Merge {
            when_matched: match spec.when_matched {
                aggregate::WhenMatched::Replace => kimmy_storage::WhenMatched::Replace,
                aggregate::WhenMatched::Merge => kimmy_storage::WhenMatched::Merge,
                aggregate::WhenMatched::KeepExisting => kimmy_storage::WhenMatched::KeepExisting,
            },
            insert_unmatched: spec.insert_unmatched,
        },
        _ => kimmy_storage::SinkMode::Insert,
    };
    if let Some(meta) = &existing {
        kimmy_storage::blocking(|| state.engine.check_output_indexes(meta, &docs, mode))?;
    }
    let not_empty = |meta: &CollectionMeta| -> Result<(), ApiError> {
        if collection_has_any_doc(state, meta)? {
            return Err(ApiError::bad_request(format!(
                "$out writes only into a new or empty collection, and `{db}`.`{coll}` holds \
                 documents. Drop the collection first, or use $merge"
            )));
        }
        Ok(())
    };
    // Checked before the pipeline's output is spent, not when it is written; a
    // writer that slips in between is an ordinary concurrent writer.
    if let (true, false, Some(meta)) = (is_out, replacing, &existing) {
        not_empty(meta)?;
    }
    // After the last read and before the first write: nothing this request read has been buried since it was resolved, or nothing is
    // written and the request is told to retry (ADR-272, decision 11)
    resolve_memo::end_check(state)?;
    // The last look at the request's deadline: from here the target (or hidden stage) is created
    // and written. For `$merge` and insert-only `$out`, a write that has begun goes to its end
    // (ADR-192, ADR-266); for a replacing `$out`, staging writes stay hidden and an interrupted
    // stage is abandoned without touching the live target.
    deadline::check()?;
    if is_out && replacing {
        // Made before the pipeline read (ADR-272, decision 1), and taken here; the request abandons it if anything before this fails
        let pending = slot.lock().take().expect("a replacing $out made its stage before it read");
        return match kimmy_storage::blocking(|| {
            state.engine.write_documents(pending.stage_meta(), docs, mode)
        }) {
            Ok(outcome) => Ok(SinkReady::PendingOut {
                pending: Box::new(pending),
                inserted: outcome.counts.inserted,
                commits: outcome.commits,
            }),
            Err(err) => {
                let _suspended = deadline::Deadline::suspend();
                abandon_stage_of(state, pending);
                let cause = match err {
                    kimmy_storage::StorageError::PartiallyApplied { cause, .. } => *cause,
                    other => other,
                };
                Err(cause.into())
            }
        };
    }
    let _suspended = deadline::Deadline::suspend();
    let meta = match existing {
        Some(_planned) => {
            // Re-resolve before writing so a target that became append_only while the pipeline ran
            // (for example via concurrent creation convergence or drop-and-recreate) is refused
            // before write_documents touches it.
            let current = collection_via(state, &db, &coll, For::Writing)?.meta;
            refuse_if_append_only(&current, &db, &coll, stage.name())?;
            current
        }
        // An implicit target is a collection like any created without a `mergePolicy`: the
        // create default, as over HTTP.
        None => match kimmy_storage::blocking(|| {
            state.engine.create_collection_with_policy(
                &db,
                &coll,
                kimmy_core::MergePolicy::DEFAULT,
                None,
            )
        }) {
            Ok(meta) => meta,
            // Created by someone else since the plan: it is theirs, and for `$out`
            // it is no longer new.
            Err(kimmy_storage::StorageError::Core(kimmy_core::Error::CollectionExists {
                ..
            })) => {
                let meta = collection(state, &db, &coll)?;
                refuse_if_append_only(&meta, &db, &coll, stage.name())?;
                if is_out {
                    not_empty(&meta)?;
                }
                meta
            }
            Err(e) => return Err(e.into()),
        },
    };
    let outcome = kimmy_storage::blocking(|| state.engine.write_documents(&meta, docs, mode))?;
    let counts = outcome.counts;
    let written = if is_out {
        json!({ "inserted": counts.inserted, "commits": outcome.commits })
    } else {
        json!({
            "matched": counts.matched,
            "inserted": counts.inserted,
            "replaced": counts.replaced,
            "merged": counts.merged,
            "kept": counts.kept,
            "discarded": counts.discarded,
            "commits": outcome.commits,
        })
    };
    let mut body = json!({ "documents": [], "count": 0 });
    body[if is_out { "out" } else { "merge" }] = written;
    Ok(SinkReady::Done(body))
}

pub(crate) fn parse_pipeline(
    pipeline: impl PipelineJson,
) -> Result<Vec<aggregate::Stage>, ApiError> {
    Ok(aggregate::parse(&pipeline.into_documents()?)?)
}

/// [`parse_pipeline`] for a database-level pipeline, which begins with `$documents`.
pub(crate) fn parse_database_pipeline(
    pipeline: impl PipelineJson,
) -> Result<Vec<aggregate::Stage>, ApiError> {
    Ok(aggregate::parse_database(&pipeline.into_documents()?)?)
}

/// The JSON of a pipeline: of a caller that has it for nothing else, or lent. The first is gone
/// when the stages have been read from it, which is what a long one costs least by.
pub trait PipelineJson: Send {
    /// Its stages, each a document.
    fn into_documents(self) -> Result<Vec<bson::Document>, ApiError>;
}

impl PipelineJson for Value {
    fn into_documents(self) -> Result<Vec<bson::Document>, ApiError> {
        let Value::Array(stages) = self else {
            return Err(ApiError::bad_request("pipeline must be an array of stages"));
        };
        stages.into_iter().map(json_to_document_owned).collect()
    }
}

impl PipelineJson for &Value {
    fn into_documents(self) -> Result<Vec<bson::Document>, ApiError> {
        self.clone().into_documents()
    }
}

/// The second authorization point of a stage that reads another collection (`$lookup`,
/// `$graphLookup`, `$unionWith`): `read` on it, checked first so a denied caller learns
/// nothing about whether it exists, then the collection.
///
/// **One rule for a collection that is not there.** On a node with peers it is the `404`
/// with the retry hint [`collection`] gives, because the node cannot tell "not arrived
/// yet" from "does not exist"; on a node with none it is `None`, an empty read, as the
/// reference answers.
fn foreign_collection(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    name: &str,
) -> Result<Option<CollectionMeta>, ApiError> {
    auth.require(Action::Read, db, Some(name))?;
    // Resolved once per request (ADR-272, decision 11): a name this request already resolved answers from the memo, so a source and a
    // `$lookup` of it, or two sub-pipelines, read one physical across a swap
    if let Some(meta) = resolve_memo::recall(db, name) {
        return Ok(Some(meta));
    }
    let has_peers = state.members().is_some_and(|m| !m.is_empty());
    match collection(state, db, name) {
        Ok(meta) => {
            resolve_memo::remember(db, name, &meta);
            Ok(Some(meta))
        }
        Err(e) if !has_peers && e.status == axum::http::StatusCode::NOT_FOUND => Ok(None),
        Err(e) => Err(e),
    }
}

/// Documents filed in memory under the keys they join by, as their places in a list: the foreign
/// side of a `$lookup` or a `$graphLookup`. A key and each place under it are charged before they
/// are kept (ADR-315), since one document of a large array is filed under as many keys as it has
/// elements.
#[derive(Default)]
struct Filed(std::collections::HashMap<Vec<u8>, Vec<usize>>);

impl Filed {
    fn new() -> Self {
        Self::default()
    }

    /// File the document at `at` under `key`, charged to `held`.
    fn file(&mut self, key: Vec<u8>, at: usize, held: &mut Lease) -> kimmy_core::Result<()> {
        use kimmy_query::budget::{held_blob, held_entry, held_grown, held_slots};
        if let Some(places) = self.0.get_mut(&key) {
            held.charge(held_grown::<usize>())?;
            places.push(at);
            return Ok(());
        }
        // A key of its own, whose list starts with room for four.
        held.charge(
            held_entry::<(Vec<u8>, Vec<usize>)>() + held_blob(key.len()) + held_slots::<usize>(4),
        )?;
        self.0.insert(key, vec![at]);
        Ok(())
    }

    /// The places filed under `key`, in the order they were.
    fn under(&self, key: &[u8]) -> &[usize] {
        self.0.get(key).map_or(&[], Vec::as_slice)
    }
}

/// What the walk of a `$graphLookup` from one document holds, charged as it grows and let go when
/// its documents are attached (ADR-315). Most walks are a few keys long, so a small charge is kept
/// for the next document: the pool is not asked for each of them.
struct WalkHold {
    lease: Lease,
    used: usize,
}

impl WalkHold {
    /// The most that is kept between two documents.
    const KEPT: usize = 64 * 1024;

    fn new(lease: Lease) -> Self {
        Self { lease, used: 0 }
    }

    fn take(&mut self, bytes: usize) -> kimmy_core::Result<()> {
        self.used = self.used.saturating_add(bytes);
        self.lease.charge(self.used.saturating_sub(self.lease.bytes()))
    }

    fn end(&mut self) {
        self.used = 0;
        if self.lease.bytes() > Self::KEPT {
            self.lease.release(self.lease.bytes());
        }
    }
}

/// Join against another collection, in one pass over it.
///
/// The foreign side is scanned **once** and indexed in memory by the join key,
/// rather than queried per input document. A per-document join is O(n·m), which
/// on any real pair of collections is the difference between a query and an
/// outage.
#[allow(clippy::too_many_arguments)]
fn lookup(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    from: &str,
    local_field: &str,
    foreign_field: &str,
    as_field: &str,
    input: Vec<bson::Document>,
    limits: &aggregate::Limits,
    held: &mut Lease,
) -> Result<Vec<bson::Document>, ApiError> {
    // The second authorization point. See this function's caller.
    let foreign = foreign_collection(state, auth, db, from)?;

    // The foreign walk below ticks the request's deadline per row (ADR-266); the
    // loops over the input in memory take a `Ticker` each.
    deadline::check()?;
    let mut keys_held = limits.buffer.lease("the keys $lookup joins on");
    let wanted = aggregate::lookup_keys(&input, local_field, &mut keys_held)?;

    // Each matching foreign document is held once, in scan order, and filed
    // under every wanted key its `foreignField` yields (ADR-210).
    let mut foreign_docs: Vec<bson::Document> = Vec::new();
    // The request's account of the documents held (ADR-269).
    let mut foreign_held = limits.buffer.lease("the foreign documents $lookup holds");
    let mut buckets = Filed::new();
    // The whole foreign collection, so a walk (ADR-153); one that is not there is empty.
    if let Some(foreign) = &foreign {
        kimmy_storage::blocking(|| {
            state.engine.for_each_doc(foreign, kimmy_storage::WalkScope::Request, |_id, doc| {
                // `foreignField` and `localField` are field paths, not expressions:
                // they name the keys on each side, read the same way here and in
                // `aggregate::lookup_keys`: every value the path yields is a key,
                // so a path that crosses an array joins under each element's.
                let mut keys = join_keys(&doc, foreign_field);
                keys.retain(|key| wanted.contains(key));
                if keys.is_empty() {
                    return Ok(true);
                }
                foreign_held.charge(kimmy_query::budget::held_bytes(&doc))?;
                let at = foreign_docs.len();
                for key in keys {
                    buckets.file(key, at, &mut foreign_held)?;
                }
                foreign_docs.push(doc);
                Ok(true)
            })
        })?;
    }
    aggregate::check_limit("$lookup", foreign_docs.len(), limits)?;

    // Each attachment is a copy: a fan-out can attach one foreign document to every element of
    // every input document, and held once is not attached once. So the places of the documents
    // one input document takes are found, and each is charged before it is copied; the places are
    // not kept for the next, or a few thousand documents on each side would hold a list as long
    // as the one side times the other (ADR-315).
    let mut ticker = deadline::Ticker::new();
    let mut attached = 0usize;
    // The list of them is one, used again for each document and charged at the most it held.
    let mut places = limits.buffer.lease("the matches $lookup finds for one document");
    let mut at: Vec<usize> = Vec::new();
    let mut out = Vec::with_capacity(input.len());
    for mut doc in input {
        ticker.tick()?;
        // The union of the buckets of every key the document yields, each foreign document
        // once however many of its keys met, in scan order.
        at.clear();
        for key in local_join_keys(&doc, local_field) {
            let under = buckets.under(&key);
            let room = kimmy_query::budget::held_grown::<usize>() * (at.len() + under.len());
            places.charge(room.saturating_sub(places.bytes()))?;
            at.extend_from_slice(under);
        }
        at = kimmy_query::shape::sort_by_until_deadline(at, usize::cmp)?;
        at.dedup();
        attached = attached.saturating_add(at.len());
        aggregate::check_attached("$lookup", attached, limits)?;
        // Counted before each copy, so a join whose array would pass 16 MiB is
        // refused at the document that takes it there (a `413`), and charged to the
        // request's budget (ADR-269) as it grows: it is part of what this stage holds.
        let mut joined = aggregate::JoinedArray::new("the array $lookup builds", held);
        for &i in &at {
            ticker.tick()?;
            joined.push_copy(&foreign_docs[i], None)?;
        }
        // Always an array, even when empty: a field whose type depends on
        // whether anything matched forces every caller to handle two shapes.
        doc.insert(as_field.to_string(), joined.finish());
        // The array is held to 16 MiB as a value; the document it makes with the input's
        // fields is held to the limit of a document as a whole.
        aggregate::check_built_document(&doc, limits.max_document_bytes)?;
        out.push(doc);
    }
    Ok(out)
}

/// The `let`/`pipeline` form: the sub-pipeline runs over the foreign collection
/// once **per input document**, with that document's `let` bound.
///
/// That is a nested loop — O(n·m) in the two collection sizes — and inherent to
/// the form: the sub-pipeline may do anything at all with the variables, so
/// there is no single key to index the foreign side by. What keeps it
/// tolerable: the foreign collection is read from storage once and held for
/// the duration, and a leading `$match` is applied once before the loop when it
/// reads no `let` variable and draws no random number, since a filter cannot read
/// `let` (one that draws is decided for each input document, as one that reads a
/// variable is). That is still true now that `$expr` has put
/// variables within a filter's reach (ADR-106 over ADR-105), but the reason is
/// narrower than "the filter language has no variables": `$match` is parsed by
/// `filter::parse`, which parses its `$expr` with no names bound, so the only
/// variables it can name are `$$ROOT` and `$$CURRENT` — and those are the
/// foreign document under consideration whether the stage runs here or inside
/// the loop. A `$$name` from `let` is a parse error, not a wrong answer. If
/// `$match` ever parses with the sub-pipeline's names in scope, this hoist must
/// be conditioned on the filter not using them, as it is already on its not drawing a
/// random number (`Lead::analyze`). A join on one key belongs in
/// the `localField`/`foreignField` form, which is a single pass.
#[allow(clippy::too_many_arguments)]
fn lookup_pipeline(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    from: &str,
    let_vars: &[(String, kimmy_query::Expr)],
    stages: &[aggregate::Stage],
    lead: Option<&aggregate::Lead>,
    as_field: &str,
    input: Vec<bson::Document>,
    limits: &aggregate::Limits,
    outer: &[Binding<'_>],
    held: &mut Lease,
) -> Result<Vec<bson::Document>, ApiError> {
    // The second authorization point, exactly as for the equality form.
    let foreign_meta = foreign_collection(state, auth, db, from)?;
    // Nothing to join, so nothing of the foreign collection is part of the
    // answer: reading it would cost a walk, and its leading `$match` could
    // fail the request over a document no output depends on (ADR-206).
    if input.is_empty() {
        return Ok(input);
    }

    // The whole foreign collection, held for the loop: refused at the document that passes what
    // the request may hold, not after the collection has been read.
    let mut foreign_held = limits.buffer.lease("the foreign documents $lookup holds");
    let foreign = match &foreign_meta {
        Some(meta) => read_foreign(
            state,
            meta,
            limits,
            &mut foreign_held,
            |_| Ok(true),
            |max| {
                format!(
                    "$lookup's pipeline form holds the whole of `{from}`, which has more than \
                     {max} documents, the pipeline limit. Join on a key with localField and \
                     foreignField, which holds only the documents the input names"
                )
            },
        )?,
        None => Vec::new(),
    };

    // A leading `$match` that reads no `let` variable and draws no random number is applied
    // once, before the loop, and its errors are the request's, as they always were. One that
    // does read a variable (ADR-222) or draw is evaluated per input document, and only its
    // independent part may be applied once: an attempt that can only decline.
    let (first, rest) = match stages.split_first() {
        Some((first @ aggregate::Stage::Match(_), rest)) => (Some(first), rest),
        _ => (None, stages),
    };
    let mut plan = LeadPlan::default();
    let base = match (first, lead) {
        (Some(first), None) => {
            // The stage charges what it is given, so the read's charge is handed back for it.
            foreign_held.release(foreign_held.bytes());
            aggregate::apply(first, foreign, limits)?
        }
        (Some(aggregate::Stage::Match(_)), Some(lead)) => {
            // Once over the foreign side, which declines on any error the clauses raise.
            let (hoisted, kept) = hoist_independent(&lead.independent, foreign)?;
            plan.hoisted = hoisted;
            kept
        }
        _ => foreign,
    };

    // What the loop holds, however it was made: the foreign documents, or those the leading
    // `$match` kept.
    foreign_held.release(foreign_held.bytes());
    foreign_held.charge_docs(&base)?;
    // And the keys they are filed under, if the loop makes a table of them.
    let mut table_held = limits.buffer.lease("the keys $lookup joins on");
    let mut joined_count = 0usize;
    let mut out = Vec::with_capacity(input.len());
    let mut ticker = deadline::Ticker::new();
    for (n, mut doc) in input.into_iter().enumerate() {
        // Per input document: each is a pass over the foreign side, the nested loop
        // this form is (and a cut here is a cut between two of those passes).
        ticker.tick()?;
        let bound = aggregate::bind_let(let_vars, &doc, outer)?;
        // Inner bindings after outer ones, so a name rebound here shadows.
        let vars: Vec<Binding<'_>> =
            outer.iter().copied().chain(bound.iter().map(|(n, v)| (n.as_str(), v))).collect();
        let joined = match (first, lead) {
            (Some(aggregate::Stage::Match(whole)), Some(lead)) => {
                let pre = limits.buffer.lease("a copy of the foreign documents $lookup reads");
                let matched = matched_for_input(
                    &mut plan,
                    n,
                    whole,
                    lead,
                    &base,
                    &vars,
                    &mut table_held,
                    pre,
                )?;
                run_stages(state, auth, db, rest, matched, limits, &vars, SUB_OUTPUT)?
            }
            _ => {
                // A copy for this input document, charged before it is made and handed on
                // as the sub-pipeline's first stage charges it for itself.
                let copy = {
                    let mut pre =
                        limits.buffer.lease("a copy of the foreign documents $lookup reads");
                    pre.charge_docs(&base)?;
                    let mut copy = Vec::with_capacity(base.len());
                    for doc in &base {
                        ticker.tick()?;
                        copy.push(doc.clone());
                    }
                    copy
                };
                run_stages(state, auth, db, rest, copy, limits, &vars, SUB_OUTPUT)?
            }
        };
        joined_count += joined.len();
        aggregate::check_limit("$lookup", joined_count, limits)?;
        // And what is attached is part of the output, in bytes: the array is held to
        // 16 MiB as a value, and charged to the request's budget as part of the output.
        let mut array = aggregate::JoinedArray::new("the array $lookup builds", held);
        array.push_all(joined)?;
        doc.insert(as_field.to_string(), array.finish());
        aggregate::check_built_document(&doc, limits.max_document_bytes)?;
        out.push(doc);
    }
    Ok(out)
}

/// `$unionWith`: the input documents, then the other collection's, run through the
/// stage's sub-pipeline (ADR-263).
///
/// The second authorization point is `read` on the named collection, checked first, so a
/// denied caller learns nothing about whether it exists; a collection that does not exist
/// reads as empty on a node with no peers, and on a node with peers is `$lookup`'s `404`
/// with the retry hint (it may be about to arrive from another member). Unlike a join, the stage has something to answer when its input is
/// empty, so it reads either way. The collection is walked once and refused at the first
/// document past what the request may hold (a leading `$match` of the sub-pipeline is
/// applied as it is read, so what it declines is not held); the documents appended are held to
/// the cap `$facet`'s answer is, refused as soon as it is passed.
#[allow(clippy::too_many_arguments)]
fn union_with(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    spec: &aggregate::UnionWith,
    mut input: Vec<bson::Document>,
    limits: &aggregate::Limits,
    vars: &[Binding<'_>],
    held: &mut Lease,
) -> Result<Vec<bson::Document>, ApiError> {
    deadline::check()?;
    let appended = match spec.coll.as_deref() {
        // The sub-pipeline's own `$documents` is its source.
        None => run_stages(state, auth, db, &spec.stages, Vec::new(), limits, vars, SUB_OUTPUT)?,
        Some(name) => {
            kimmy_core::Error::validate_name(name)?;
            // Resolved the way `$lookup` and `$graphLookup` resolve theirs (see
            // [`foreign_collection`]): the `404` with the retry hint on a node with peers, an
            // empty read on one with none.
            let meta = foreign_collection(state, auth, db, name)?;
            let (lead, rest) = match aggregate::leading_match(&spec.stages) {
                Some((filter, consumed)) => (Some(filter), &spec.stages[consumed..]),
                None => (None, &spec.stages[..]),
            };
            // What is read is charged as `$lookup`'s foreign read is.
            let mut foreign_held = limits.buffer.lease("the foreign documents $unionWith reads");
            let foreign = match &meta {
                None => Vec::new(),
                Some(meta) => read_foreign(
                    state,
                    meta,
                    limits,
                    &mut foreign_held,
                    |doc| {
                        // Per document read (ADR-266): the walk ticks per row too, but the
                        // leading `$match` can cost more than the row.
                        deadline::tick()?;
                        match &lead {
                            Some(lead) => Ok(filter::matches_with(lead, doc, vars)?),
                            None => Ok(true),
                        }
                    },
                    |max| {
                        format!(
                            "$unionWith reads `{name}` whole, which has more than {max} documents that \
                             reach the sub-pipeline, the pipeline limit. Narrow it with a leading \
                             $match in the sub-pipeline"
                        )
                    },
                )?,
            };
            // The sub-pipeline's first stage charges what it is given, and what is appended is
            // charged below as part of the output, so the read gives its bytes back as the
            // documents are handed on.
            foreign_held.release(foreign_held.bytes());
            if rest.is_empty() {
                foreign
            } else {
                run_stages(state, auth, db, rest, foreign, limits, vars, SUB_OUTPUT)?
            }
        }
    };
    // What the stage appends is what the pipeline then holds and answers: held to the
    // size a stored document may be, `413` at the document that passes it.
    let cap = kimmy_core::limits::MAX_DOCUMENT_BYTES;
    let mut bytes = 0usize;
    let mut ticker = deadline::Ticker::new();
    for doc in &appended {
        ticker.tick()?;
        let size = bson::serialize_to_vec(doc)
            .map_err(|e| kimmy_core::Error::Internal(format!("$unionWith could not encode: {e}")))?
            .len();
        bytes += size;
        if bytes > cap {
            return Err(ApiError::from(kimmy_core::Error::AnswerTooLarge {
                what: "$unionWith appended documents",
                bytes,
                max: cap,
                remedy: "end the sub-pipeline with a $project that keeps less, or a $limit, so \
                         that what it answers is smaller",
            }));
        }
        // They join the output, and are held as part of it, at the estimate of what they
        // hold parsed (ADR-269); the 16 MiB cap above stays on their BSON size.
        held.charge(kimmy_query::budget::held_bytes(doc))?;
    }
    aggregate::check_limit("$unionWith", input.len() + appended.len(), limits)?;
    // The look before the append, so that a stage cut by the deadline is cut whole.
    deadline::check()?;
    input.extend(appended);
    Ok(input)
}

/// `$graphLookup`: for each input document, the foreign documents reachable from
/// `startWith` by following `connectFromField` into `connectToField`, at most
/// `maxDepth` steps after the first match (ADR-254).
///
/// The foreign side is read **once** (the whole collection, a walk, after the
/// second authorization point), narrowed by `restrictSearchWithMatch`, and filed in
/// memory by `connectToField`, so a walk is a series of lookups in that table, not
/// reads. A document is visited once per walk, so a cycle ends and the work is
/// bounded by the documents reached. What is reached is held with the input, so
/// the total over every input document is held to the pipeline's ceiling and
/// **refused** past it, as `$lookup` does, never cut off; the depth is the one the
/// caller gave, and the only thing that ends a walk early.
///
/// Order: the documents of step 0 first, then step 1, and so on, each step in the
/// order of the foreign scan. A `null`, a missing `startWith` and a start value
/// the key encoding cannot hold begin nothing. The matching rule is the equality
/// join's (numbers of every type by value, an array by its elements).
#[allow(clippy::too_many_arguments)]
fn graph_lookup(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    spec: &aggregate::GraphLookup,
    input: Vec<bson::Document>,
    limits: &aggregate::Limits,
    outer: &[Binding<'_>],
    held_bytes: &mut Lease,
) -> Result<Vec<bson::Document>, ApiError> {
    let foreign_meta = foreign_collection(state, auth, db, &spec.from)?;
    // Nothing to walk from: reading the collection would cost a walk for no answer.
    if input.is_empty() {
        return Ok(input);
    }
    // The foreign side, narrowed by `restrictSearchWithMatch` as it is read, and refused
    // at the first admitted document past what the request may hold: a restriction that would
    // raise further on is never reached.
    let mut foreign_held = limits.buffer.lease("the foreign documents $graphLookup holds");
    let foreign = match &foreign_meta {
        Some(meta) => read_foreign(
            state,
            meta,
            limits,
            &mut foreign_held,
            |doc| match &spec.restrict {
                Some(restrict) => Ok(filter::matches(restrict, doc)?),
                None => Ok(true),
            },
            |max| {
                format!(
                    "$graphLookup reads `{}` whole, and the search can reach more than {max} of \
                     its documents, the pipeline limit. Narrow it with restrictSearchWithMatch",
                    spec.from
                )
            },
        )?,
        None => Vec::new(),
    };
    let mut table = Filed::new();
    let mut ticker = deadline::Ticker::new();
    for (at, doc) in foreign.iter().enumerate() {
        ticker.tick()?;
        for key in link_keys(doc, &spec.connect_to) {
            table.file(key, at, &mut foreign_held)?;
        }
    }

    // What one key takes in the set of those searched, and copied into the next step; and what
    // one document takes in the set of those visited, the list of those reached and the step.
    let key_bytes = |key: &[u8]| {
        2 * kimmy_query::budget::held_set_key(key.len()) + 2 * kimmy_query::budget::held_blob(0)
    };
    let place_bytes = kimmy_query::budget::held_entry::<usize>()
        + kimmy_query::budget::held_grown::<(usize, usize)>();
    let mut walk_held = WalkHold::new(limits.buffer.lease("the walk of $graphLookup"));
    let mut held = 0usize;
    let mut out = Vec::with_capacity(input.len());
    for mut doc in input {
        ticker.tick()?;
        let start =
            spec.start_with.eval_in(&kimmy_query::expr::Scope::with_bindings(&doc, outer))?;
        let mut frontier: Vec<Vec<u8>> = Vec::new();
        if !matches!(start, bson::Bson::Null | bson::Bson::Undefined) {
            let mut values = vec![&start];
            if let bson::Bson::Array(items) = &start {
                values.extend(items.iter());
            }
            // A `null` starts nothing, in an array as alone.
            frontier = values
                .into_iter()
                .filter(|v| !matches!(v, bson::Bson::Null | bson::Bson::Undefined))
                .filter_map(encode_key)
                .collect();
            frontier.sort_unstable();
            frontier.dedup();
        }
        walk_held.take(frontier.iter().map(|key| key_bytes(key)).sum())?;
        let mut searched: std::collections::HashSet<Vec<u8>> = frontier.iter().cloned().collect();
        let mut visited: std::collections::HashSet<usize> = std::collections::HashSet::new();
        let mut reached: Vec<(usize, usize)> = Vec::new();
        let mut depth = 0usize;
        while !frontier.is_empty() {
            // A step of the walk, whose frontier may be the whole collection.
            ticker.tick()?;
            // Each document once, at the first key of the step that finds it, and then in the
            // order of the scan.
            let mut found: Vec<usize> = Vec::new();
            for key in &frontier {
                ticker.tick()?;
                for &at in table.under(key) {
                    ticker.tick()?;
                    if !visited.contains(&at) {
                        walk_held.take(place_bytes)?;
                        visited.insert(at);
                        found.push(at);
                    }
                }
            }
            let found = kimmy_query::shape::sort_by_until_deadline(found, usize::cmp)?;
            let mut next: Vec<Vec<u8>> = Vec::new();
            for &at in &found {
                ticker.tick()?;
                reached.push((at, depth));
                for key in follow_keys(&foreign[at], &spec.connect_from) {
                    if !searched.contains(&key) {
                        walk_held.take(key_bytes(&key))?;
                        searched.insert(key.clone());
                        next.push(key);
                    }
                }
            }
            aggregate::check_limit("$graphLookup", held + reached.len(), limits)?;
            if depth >= spec.max_depth {
                break;
            }
            depth += 1;
            frontier = next;
        }
        held += reached.len();
        // What is attached is part of the output (ADR-269), charged as it is copied; the array
        // itself is held to 16 MiB as a value while it is built.
        let mut joined = aggregate::JoinedArray::new("the array $graphLookup builds", held_bytes);
        for (at, depth) in reached {
            ticker.tick()?;
            // A name of one field (a path is refused when the stage is parsed).
            let depth_field = spec.depth_field.as_deref().map(|field| (field, depth as i64));
            joined.push_copy(&foreign[at], depth_field)?;
        }
        walk_held.end();
        doc.insert(spec.as_field.clone(), joined.finish());
        aggregate::check_built_document(&doc, limits.max_document_bytes)?;
        out.push(doc);
    }
    Ok(out)
}

/// A foreign collection read whole, in one walk, for a join that holds it (ADR-153).
///
/// `admit` narrows it as it is read (a document it declines is not held); the walk **stops at
/// the first admitted document past what the request may hold**, so a collection far over it
/// is not read to its end first, and an `admit` that would raise further on is never
/// reached. A caller that set [`aggregate::Limits::max_documents`] is refused with
/// `refused(max)` at the first past that. An error from `admit` is the request's.
fn read_foreign(
    state: &SharedState,
    meta: &CollectionMeta,
    limits: &aggregate::Limits,
    held: &mut Lease,
    mut admit: impl FnMut(&bson::Document) -> Result<bool, ApiError>,
    refused: impl FnOnce(usize) -> String,
) -> Result<Vec<bson::Document>, ApiError> {
    let max = limits.max_documents;
    let mut foreign: Vec<bson::Document> = Vec::new();
    let mut failure = None;
    let mut over = None;
    kimmy_storage::blocking(|| {
        state.engine.for_each_doc(meta, kimmy_storage::WalkScope::Request, |_id, doc| {
            match admit(&doc) {
                Ok(true) => {}
                Ok(false) => return Ok(true),
                Err(e) => {
                    failure = Some(e);
                    return Ok(false);
                }
            }
            if let Some(max) = max.filter(|max| foreign.len() >= *max) {
                over = Some(max);
                return Ok(false);
            }
            // What is held is charged as it is read (ADR-269), so a collection that does
            // not fit the request's memory is refused at the document that passes it.
            held.charge_doc(&doc)?;
            foreign.push(doc);
            Ok(true)
        })
    })?;
    if let Some(e) = failure {
        return Err(e);
    }
    if let Some(max) = over {
        return Err(kimmy_core::Error::Limit(refused(max)).into());
    }
    Ok(foreign)
}

/// The keys a document links under at `field`, [`join_keys`] without the `null` and
/// undefined ones: a `null` link follows nothing, and nothing is filed under it.
fn link_keys(doc: &bson::Document, field: &str) -> Vec<Vec<u8>> {
    let mut keys: Vec<Vec<u8>> = aggregate::join_values(doc, field)
        .into_iter()
        .filter(|v| !matches!(v, bson::Bson::Null | bson::Bson::Undefined))
        .filter_map(encode_key)
        .collect();
    keys.sort_unstable();
    keys.dedup();
    keys
}

/// [`link_keys`] for the field a `$graphLookup` follows (`connectFromField`), where a position
/// is a run of digits, leading zeros included (q7s4i 343; UNRECORDED beyond that case).
fn follow_keys(doc: &bson::Document, field: &str) -> Vec<Vec<u8>> {
    let mut keys: Vec<Vec<u8>> = aggregate::link_values(doc, field)
        .into_iter()
        .filter(|v| !matches!(v, bson::Bson::Null | bson::Bson::Undefined))
        .filter_map(encode_key)
        .collect();
    keys.sort_unstable();
    keys.dedup();
    keys
}

/// What a `$lookup` execution knows about its variable-reading leading `$match`.
#[derive(Default)]
struct LeadPlan {
    /// The independent part was applied once to the foreign side, without error.
    hoisted: bool,
    /// The hash table, built from the second input document on. `Declined` once
    /// the build raised or met a key it cannot encode: the loop answers from then on.
    table: JoinTable,
}

#[derive(Default)]
enum JoinTable {
    #[default]
    NotBuilt,
    Built(Filed),
    Declined,
}

/// The independent clauses of a mixed leading `$match`, applied once: whether they were, and
/// the foreign documents that are left. They were not, and every document is, when
/// applying them raised anything: the hoist is then abandoned, and the loop
/// evaluates the whole conjunction for each pair as ADR-211 defines it (a false
/// clause decides a pair before a later clause that cannot be evaluated). They were, and every
/// document is left, when there is nothing to apply. The documents are moved, not copied; an
/// error answered here is the stop of the request.
///
/// **Why declining is enough, and what would stop it being.** Splitting a conjunction
/// and evaluating its independent part first can only hide or surface an error that
/// ADR-211 lets a false clause hold back, and such an error is one this attempt
/// declines on (any error is). What the split cannot reproduce is an error that the
/// whole conjunction would return *at once*, before a later clause decides: a
/// non-deferrable one (`Error::is_deferrable`), written before a clause that is false.
/// Every error an expression or a filter raises from the *data* it evaluates is
/// `InvalidQuery` today, which is deferrable. The one non-deferrable error the
/// evaluator has, `Internal` ("variable not bound"), comes only from a caller that
/// bound too few names, never from a document. `an_evaluation_error_is_always_deferrable`
/// classifies every `Error` variant with no catch-all arm, so a new variant does not
/// compile until someone says whether data can raise it; that is the point to rethink
/// this split, not to edit the test.
fn hoist_independent(
    independent: &filter::Filter,
    foreign: Vec<bson::Document>,
) -> Result<(bool, Vec<bson::Document>), ApiError> {
    if matches!(independent, filter::Filter::AlwaysTrue) {
        return Ok((true, foreign));
    }
    #[cfg(test)]
    if join_counters::WHOLE.with(std::cell::Cell::get) {
        return Ok((false, foreign));
    }
    #[cfg(test)]
    join_counters::hoists();
    let mut ticker = deadline::Ticker::new();
    let mut keep = Vec::with_capacity(foreign.len());
    for doc in &foreign {
        ticker.tick()?;
        match filter::matches(independent, doc) {
            Ok(kept) => keep.push(kept),
            Err(_) => return Ok((false, foreign)),
        }
    }
    let kept = foreign.into_iter().zip(keep).filter_map(|(doc, kept)| kept.then_some(doc));
    Ok((true, kept.collect()))
}

/// The foreign documents the leading `$match` keeps for input document `n`.
///
/// The first input document is always the plain loop, so a single-input `$lookup`
/// never builds a table. From the second, a recognised `$eq` is answered from a
/// hash table, **and anything that raises sends that input back to the loop**,
/// which raises exactly what it always did, or nothing (ADR-222).
///
/// The table is charged to `table_held`, which lives as long as it does, and the copies of the
/// documents kept to `held` until they are handed on, each before it is made (ADR-315).
#[allow(clippy::too_many_arguments)]
fn matched_for_input(
    plan: &mut LeadPlan,
    n: usize,
    whole: &filter::Filter,
    lead: &aggregate::Lead,
    base: &[bson::Document],
    vars: &[Binding<'_>],
    table_held: &mut Lease,
    mut held: Lease,
) -> Result<Vec<bson::Document>, ApiError> {
    if n >= 1
        && plan.hoisted
        && !base.is_empty()
        && let Some(key) = lead.key.as_ref()
        && !join_disabled_for_test()
    {
        if matches!(plan.table, JoinTable::NotBuilt) {
            // Once over the foreign side, which declines on any error the key raises.
            plan.table = build_table(key, base, table_held)?;
        }
        if let JoinTable::Built(table) = &plan.table
            && let Some(found) = probe(table, key, &lead.residual, base, vars, &mut held)?
        {
            return Ok(found);
        }
        // What the table gave before it declined is dropped, and its charge with it.
        held.release(held.bytes());
    }
    // The loop. With the independent part already applied, the rest of the
    // conjunction decides a pair; otherwise the whole filter does.
    let deciding = if plan.hoisted { &lead.variable } else { whole };
    let mut kept = Vec::new();
    let mut ticker = deadline::Ticker::new();
    for doc in base {
        ticker.tick()?;
        if filter::matches_with(deciding, doc, vars)? {
            held.charge_doc(doc)?;
            kept.push(doc.clone());
        }
    }
    Ok(kept)
}

/// The foreign side filed by `A(d)`, or `Declined` if evaluating or encoding it
/// failed for any document (an error: every value has a key now). A key is computed, so it may
/// be larger than the document; what the table holds is charged to `held`, and a refusal for
/// it is the request's, as is a stop.
fn build_table(
    key: &aggregate::JoinKey,
    base: &[bson::Document],
    held: &mut Lease,
) -> Result<JoinTable, ApiError> {
    #[cfg(test)]
    join_counters::builds();
    let mut ticker = deadline::Ticker::new();
    let mut table = Filed::new();
    for (at, doc) in base.iter().enumerate() {
        ticker.tick()?;
        let bytes = key.foreign.eval(doc).ok().and_then(|value| encode_key(&value));
        let Some(bytes) = bytes else {
            held.release(held.bytes());
            return Ok(JoinTable::Declined);
        };
        table.file(bytes, at, held)?;
    }
    Ok(JoinTable::Built(table))
}

/// The documents under `B(i)`, passed through the residual clauses in order; `None`
/// when anything raised or `B(i)` cannot be encoded, and the input must take the loop.
/// Declining on any error is what keeps this exact (see [`hoist_independent`] for the one
/// thing that would break it): the loop then decides the input as the whole conjunction
/// does. An error answered here is a refusal of the copies it charges to `held`, or a stop.
fn probe(
    table: &Filed,
    key: &aggregate::JoinKey,
    residual: &filter::Filter,
    base: &[bson::Document],
    vars: &[Binding<'_>],
    held: &mut Lease,
) -> Result<Option<Vec<bson::Document>>, ApiError> {
    #[cfg(test)]
    join_counters::probes();
    let empty = bson::Document::new();
    let scope = kimmy_query::expr::Scope::with_bindings(&empty, vars);
    let bytes = key.local.eval_in(&scope).ok().and_then(|value| encode_key(&value));
    let Some(bytes) = bytes else { return Ok(None) };
    let mut ticker = deadline::Ticker::new();
    let mut kept = Vec::new();
    for &at in table.under(&bytes) {
        ticker.tick()?;
        match filter::matches_with(residual, &base[at], vars) {
            Ok(true) => {
                held.charge_doc(&base[at])?;
                kept.push(base[at].clone());
            }
            Ok(false) => {}
            Err(_) => return Ok(None),
        }
    }
    Ok(Some(kept))
}

#[cfg(test)]
fn join_disabled_for_test() -> bool {
    join_counters::DISABLED.with(std::cell::Cell::get)
}

#[cfg(not(test))]
fn join_disabled_for_test() -> bool {
    false
}

/// Counters and a switch for the tests of the join, on the thread that runs them.
#[cfg(test)]
pub(crate) mod join_counters {
    use std::cell::Cell;
    thread_local! {
        pub static BUILDS: Cell<usize> = const { Cell::new(0) };
        pub static PROBES: Cell<usize> = const { Cell::new(0) };
        /// Times the independent part of a mixed leading `$match` was applied once.
        pub static HOISTS: Cell<usize> = const { Cell::new(0) };
        /// The shape before the split: the whole conjunction evaluated for every
        /// pair, no hoist and no table, as the reference the join is held to.
        pub static WHOLE: Cell<bool> = const { Cell::new(false) };
        /// Recognition switched off: every input takes the loop, for the differential.
        pub static DISABLED: Cell<bool> = const { Cell::new(false) };
    }
    pub fn builds() {
        BUILDS.with(|n| n.set(n.get() + 1));
    }
    pub fn probes() {
        PROBES.with(|n| n.set(n.get() + 1));
    }
    pub fn hoists() {
        HOISTS.with(|n| n.set(n.get() + 1));
    }
}

fn encode_key(value: &bson::Bson) -> Option<Vec<u8>> {
    kimmy_core::keyenc::encode(value).ok()
}

/// The distinct keys a document joins under at `field`: one for every value of
/// [`aggregate::join_values`] (what the path yields, and the elements of any
/// that is an array), the same function the input side's wanted set is built
/// from. A `Decimal128` is keyed by its value, alone or inside an array, so
/// `[Decimal128("5.0"), 5]` joins under the one key, and a document without the
/// field yields no keys at all.
fn join_keys(doc: &bson::Document, field: &str) -> Vec<Vec<u8>> {
    let mut keys: Vec<Vec<u8>> =
        aggregate::foreign_join_values(doc, field).into_iter().filter_map(encode_key).collect();
    keys.sort_unstable();
    keys.dedup();
    keys
}

/// [`join_keys`] for the local side of a `$lookup`: an empty array joins as `null`
/// ([`aggregate::local_join_values`]).
fn local_join_keys(doc: &bson::Document, field: &str) -> Vec<Vec<u8>> {
    let mut keys: Vec<Vec<u8>> =
        aggregate::local_join_values(doc, field).into_iter().filter_map(encode_key).collect();
    keys.sort_unstable();
    keys.dedup();
    keys
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `aggregate` is async because a `$vectorSearch` stage may embed its
    /// query; these tests have no such stage and run it to completion here.
    pub(super) fn agg(
        state: &SharedState,
        auth: &Auth,
        db: &str,
        coll: &str,
        pipeline: &Value,
    ) -> Result<Value, ApiError> {
        agg_limits(state, auth, db, coll, pipeline, aggregate::Limits::default())
    }

    pub(super) fn agg_limits(
        state: &SharedState,
        auth: &Auth,
        db: &str,
        coll: &str,
        pipeline: &Value,
        limits: aggregate::Limits,
    ) -> Result<Value, ApiError> {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(aggregate_with_limits(state, auth, db, coll, pipeline, limits))
    }

    #[test]
    fn ids_are_parsed_by_shape() {
        let oid = bson::oid::ObjectId::new();
        assert_eq!(parse_id(&oid.to_hex()).unwrap(), DocId::ObjectId(oid));
        assert_eq!(parse_id("42").unwrap(), DocId::Int64(42));
        assert_eq!(parse_id("-7").unwrap(), DocId::Int64(-7));
        assert_eq!(parse_id("hello").unwrap(), DocId::String("hello".into()));
        // 24 characters but not hex: a string, not a failed ObjectId.
        assert_eq!(
            parse_id("zzzzzzzzzzzzzzzzzzzzzzzz").unwrap(),
            DocId::String("zzzzzzzzzzzzzzzzzzzzzzzz".into())
        );
    }

    #[test]
    fn an_absent_filter_matches_everything() {
        assert_eq!(parse_filter(None).unwrap(), filter::Filter::AlwaysTrue);
    }

    #[test]
    fn the_shadow_a_drop_strands_is_derived_to_the_id_the_catalogue_holds() {
        // `shadow_of` reads nothing, so the only thing that can make it wrong
        // is deriving from the wrong name: the parent's, or a shadow's name
        // suffixed a second time. Pinned against the id the engine actually
        // filed the shadow under, for a configured collection and for the
        // shadow named directly.
        let dir = tempfile::tempdir().unwrap();
        let engine = kimmy_storage::Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let shadow_name = kimmy_core::vector_meta::shadow_name("docs");
        let docs = engine.create_collection("app", "docs").unwrap();
        let shadow = engine.create_system_collection("app", &shadow_name).unwrap();
        assert_eq!(engine.get_collection("app", &shadow_name).unwrap().id, shadow.id);

        let nested_shadow_name =
            kimmy_core::vector_meta::shadow_name(&kimmy_core::summary_meta::shadow_name("docs"));
        let nested_shadow = engine.create_system_collection("app", &nested_shadow_name).unwrap();
        assert_eq!(
            vector_shadows_of("app", "docs"),
            vec![shadow.id, nested_shadow.id],
            "a parent's drop strands both its own vector shadow and its summary shadow's vectors"
        );
        assert_eq!(
            vector_shadows_of("app", &shadow_name),
            vec![shadow.id],
            "a shadow named directly is itself"
        );
        assert!(
            !vector_shadows_of("app", "docs").contains(&docs.id),
            "never the parent: it holds no graph"
        );
    }

    // -----------------------------------------------------------------------
    // explain rendering — every branch found unwatched by mutation testing
    // -----------------------------------------------------------------------

    fn stats(index: Option<&str>, probes: usize) -> QueryStats {
        QueryStats {
            index: index.map(str::to_string),
            fields_used: usize::from(index.is_some()),
            examined: 0,
            matched: 0,
            probes,
            index_entries: None,
            unkeyed: None,
            id_lookup: false,
            sort_by_index: false,
            live_count: false,
            index_covered: false,
        }
    }

    #[test]
    fn explain_names_the_strategy_by_its_shape() {
        // Found by mutation testing: both guards in `to_json` survived every
        // test, because nothing asserted the rendered JSON.
        assert_eq!(stats(None, 0).to_json()["strategy"], "collectionScan");
        assert_eq!(stats(Some("i"), 1).to_json()["strategy"], "index");
        assert_eq!(stats(Some("i"), 2).to_json()["strategy"], "indexUnion");
        let live = QueryStats { live_count: true, matched: 42, ..stats(None, 0) };
        let live_json = live.to_json();
        assert_eq!(live_json["strategy"], "liveCount");
        assert_eq!(live_json["documentsExamined"], 0);
        assert_eq!(live_json["documentsMatched"], 42);
        assert!(live_json.get("indexCovered").is_none());

        let covered = QueryStats { index_covered: true, matched: 7, ..stats(Some("i"), 1) };
        let covered_json = covered.to_json();
        assert_eq!(covered_json["strategy"], "index");
        assert_eq!(covered_json["indexCovered"], true);
    }

    #[test]
    fn a_primary_key_lookup_is_named_as_one_and_claims_no_index() {
        // `idLookup` wins over every other strategy, including a probe count
        // that would otherwise read as a union — the work is primary-key reads
        // whether there is one key or ten.
        let one = QueryStats { probes: 1, id_lookup: true, ..stats(None, 0) };
        assert_eq!(one.to_json()["strategy"], "idLookup");
        let many = QueryStats { probes: 5, id_lookup: true, ..stats(None, 0) };
        assert_eq!(many.to_json()["strategy"], "idLookup");

        // And it reports no index, because none was consulted and none needs
        // to exist. Naming one would send a reader looking for it.
        assert_eq!(one.to_json()["index"], Value::Null);
        assert_eq!(one.to_json()["indexFieldsUsed"], 0);
    }

    #[test]
    fn explain_reports_a_probe_count_only_for_unions() {
        // One range is not a union: a "probes": 1 on every indexed query
        // would be noise, and a missing count on a union would hide the one
        // number that distinguishes the shape.
        assert!(stats(Some("i"), 1).to_json().get("probes").is_none());
        assert_eq!(stats(Some("i"), 3).to_json()["probes"], 3);
    }

    // -----------------------------------------------------------------------
    // collect_matching routing — the guards that decide which scan runs
    // -----------------------------------------------------------------------

    /// What `work` answers, which does not wait for anything.
    pub(super) fn at_once<F: Future>(work: F) -> F::Output {
        futures::FutureExt::now_or_never(work).expect("it does not wait")
    }

    /// [`super::update`], which does not wait.
    pub(super) fn update(
        state: &SharedState,
        auth: &Auth,
        db: &str,
        coll: &str,
        update_json: &Value,
        params: WriteParams,
    ) -> Result<Value, ApiError> {
        at_once(super::update(state, auth, db, coll, update_json, params))
    }

    pub(super) fn live_state(dir: &tempfile::TempDir) -> SharedState {
        let engine = std::sync::Arc::new(
            kimmy_storage::Engine::open(&dir.path().join("kimmy.redb")).unwrap(),
        );
        let tokens =
            kimmy_auth::TokenIssuer::new("an-adequately-long-test-secret-for-hs256", 3600).unwrap();
        crate::state_with_egress(
            engine,
            tokens,
            false,
            crate::RateLimits::disabled(),
            crate::egress::EgressPolicy::public_only(crate::egress::WEBHOOKS),
        )
        .unwrap()
    }

    #[test]
    fn a_union_scans_every_probe_not_just_the_first() {
        // Found by mutation testing: forcing the `both_bounds` guard to true
        // sent every plan — unions included — down the single-range checked
        // scan, which reads `ranges[0]` alone. A two-probe `$in` silently
        // lost every match under the second probe, and no test noticed,
        // because none ran a union through `collect_matching`.
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        state.engine.create_collection("app", "docs").unwrap();
        state
            .engine
            .create_index(
                "app",
                "docs",
                vec![kimmy_storage::IndexField::ascending("n")],
                false,
                None,
            )
            .unwrap();
        let meta = state.engine.get_collection("app", "docs").unwrap();
        for i in 0..10i64 {
            state.engine.insert(&meta, bson::doc! { "_id": i, "n": i }).unwrap();
        }

        let filter = filter::parse(&bson::doc! { "n": { "$in": [2, 8] } }).unwrap();
        let (matched, stats) = collect_matching(&state, &meta, &filter, None).unwrap();

        assert_eq!(stats.probes, 2, "the union must be planned");
        let mut ids: Vec<i64> = matched.iter().map(|d| d.get_i64("_id").unwrap()).collect();
        ids.sort_unstable();
        assert_eq!(ids, vec![2, 8], "every probe's matches must arrive, not just the first's");
    }

    #[test]
    fn a_stale_both_bounds_plan_falls_back_rather_than_scanning_narrow() {
        // The other half of the same guard: forcing it to false sends a
        // both-bounds plan down the unchecked scan. This test manufactures
        // the exact race the checked scan exists for — metadata fetched
        // while the index was scalar-only, an array arriving before the
        // scan — and the straddling document must still be found.
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        state.engine.create_collection("app", "docs").unwrap();
        state
            .engine
            .create_index(
                "app",
                "docs",
                vec![kimmy_storage::IndexField::ascending("n")],
                false,
                None,
            )
            .unwrap();
        // Fetched while the index is scalar-only: a both-bounds plan.
        let stale = state.engine.get_collection("app", "docs").unwrap();
        state.engine.insert(&stale, bson::doc! { "_id": 1i64, "n": 3 }).unwrap();
        // The flip, after the metadata read: {n: [9, 0]} matches the range
        // below through *different elements*, so a narrow scan loses it.
        state.engine.insert(&stale, bson::doc! { "_id": 2i64, "n": [9, 0] }).unwrap();

        let filter = filter::parse(&bson::doc! { "n": { "$gte": 1, "$lte": 5 } }).unwrap();
        let (matched, stats) = collect_matching(&state, &stale, &filter, None).unwrap();

        let mut ids: Vec<i64> = matched.iter().map(|d| d.get_i64("_id").unwrap()).collect();
        ids.sort_unstable();
        assert_eq!(ids, vec![1, 2], "the straddling document must not be lost to a stale plan");
        assert!(stats.index.is_none(), "the fallback is a collection scan, and explain says so");
    }

    #[test]
    fn the_write_planner_and_the_read_planner_choose_the_same_access_path() {
        // `candidates_for` plans a real `update`/`delete`; `visit_matching`
        // plans a read, and — since ADR-131 — also an `explain` on a write.
        // They are two implementations of one policy, not one shared code
        // path, so nothing else in the repository holds them to the same
        // answer: `candidates_for` reduced to always `Candidates::Scan`
        // compiles, and every existing test still passes, because every
        // other test that touches a write's access path drives it through
        // `explain`, which (correctly, and only) exercises the *read*
        // planner. This is the guard on the write planner itself, and it is
        // the one `update_uses_an_index_when_one_applies` and its siblings
        // used to be before their `explain` case moved to the read path.
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        state.engine.create_collection("app", "docs").unwrap();
        state
            .engine
            .create_index(
                "app",
                "docs",
                vec![kimmy_storage::IndexField::ascending("n")],
                false,
                None,
            )
            .unwrap();
        let meta = state.engine.get_collection("app", "docs").unwrap();
        for i in 0..10i64 {
            state.engine.insert(&meta, bson::doc! { "_id": i, "n": i % 3 }).unwrap();
        }

        let id_lookup = filter::parse(&bson::doc! { "_id": 3 }).unwrap();
        let indexed = filter::parse(&bson::doc! { "n": 1 }).unwrap();
        let indexed_in = filter::parse(&bson::doc! { "n": { "$in": [1, 2] } }).unwrap();
        let scanned = filter::parse(&bson::doc! { "missing": 1 }).unwrap();

        assert!(
            matches!(candidates_for(&id_lookup, &meta), kimmy_storage::Candidates::Keys(_)),
            "an _id filter must plan through the primary key"
        );
        assert!(
            matches!(candidates_for(&indexed, &meta), kimmy_storage::Candidates::Index { .. }),
            "an indexed equality must plan through the index"
        );
        assert!(
            matches!(candidates_for(&indexed_in, &meta), kimmy_storage::Candidates::Index { .. }),
            "an indexed $in must plan through the index"
        );
        assert!(
            matches!(candidates_for(&scanned, &meta), kimmy_storage::Candidates::Scan),
            "a filter on an unindexed field must plan a scan"
        );

        // The read planner `explain` now reports must agree with the choice
        // above, filter for filter — this is what makes a plan a caller
        // reads through `explain` the plan the real write will use.
        for (filter, strategy) in [
            (&id_lookup, "idLookup"),
            (&indexed, "index"),
            (&indexed_in, "indexUnion"),
            (&scanned, "collectionScan"),
        ] {
            let stats = visit_matching(&state, &meta, filter, Order::Any, None, |_, _| {}).unwrap();
            assert_eq!(stats.to_json()["strategy"], strategy, "{filter:?}");
        }
    }

    // -----------------------------------------------------------------------
    // aggregate — the leading $match reads through the planner
    // -----------------------------------------------------------------------

    fn superuser() -> Auth {
        Auth(kimmy_auth::Principal::superuser("test"))
    }

    /// `count` documents `{_id: i, n: i % 5, k: i}` in `app.<coll>`, indexed
    /// on `n` when asked.
    fn seed_pipeline_source(state: &SharedState, coll: &str, count: i64, indexed: bool) {
        state.engine.create_collection("app", coll).unwrap();
        if indexed {
            state
                .engine
                .create_index(
                    "app",
                    coll,
                    vec![kimmy_storage::IndexField::ascending("n")],
                    false,
                    None,
                )
                .unwrap();
        }
        let meta = state.engine.get_collection("app", coll).unwrap();
        for i in 0..count {
            state.engine.insert(&meta, bson::doc! { "_id": i, "n": i % 5, "k": i }).unwrap();
        }
    }

    // -----------------------------------------------------------------------
    // Bounded reads (ADR-098)
    // -----------------------------------------------------------------------

    /// A collection of `n` documents `{_id: i, a: i % 10, b: i % 3}`, some
    /// without `a` — the ties and gaps a sort has to get right.
    fn seeded(n: i64) -> (SharedState, CollectionMeta, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        state.engine.create_collection("app", "docs").unwrap();
        let meta = state.engine.get_collection("app", "docs").unwrap();
        for i in 0..n {
            let doc = if i % 13 == 0 {
                bson::doc! { "_id": i, "b": i % 3 }
            } else {
                bson::doc! { "_id": i, "a": i % 10, "b": i % 3 }
            };
            state.engine.insert(&meta, doc).unwrap();
        }
        (state, meta, dir)
    }

    #[test]
    fn a_count_visits_every_match_and_keeps_none_of_them() {
        // `count` used to be `collect_matching(..).len()`: every matching
        // document decoded into a vector and then counted. The visitor sees
        // each once and holds nothing; the stats are the count.
        let (state, meta, _dir) = seeded(250);
        let filter = filter::parse(&bson::doc! { "b": 1 }).unwrap();

        let mut visited = 0usize;
        let stats = visit_matching(&state, &meta, &filter, Order::Any, None, |_, doc| {
            assert_eq!(doc.get_i64("b").unwrap(), 1, "only matches reach the visitor");
            visited += 1;
        })
        .unwrap();

        let expected = (0..250i64).filter(|i| i % 3 == 1).count();
        assert_eq!(visited, expected);
        assert_eq!(stats.matched, expected, "the count is the stats, not a vector's length");
        assert_eq!(stats.examined, 250, "a scan examines everything");
    }

    #[test]
    fn a_bounded_sort_window_gives_the_page_the_full_sort_gave() {
        // The reference is the old path exactly: every match, in `_id`
        // order, through a stable `sort_by` on the caller's keys, then
        // `skip`/`take`. The heap is fed the same matches in a scrambled
        // order and must produce the same page — which is what the `_id`
        // tie-break exists to guarantee.
        let (state, meta, _dir) = seeded(300);
        let filter = filter::parse(&bson::doc! {}).unwrap();
        let (all, _) = collect_matching_stamped_after(&state, &meta, &filter, None, None).unwrap();

        // A fixed-seed shuffle, so a failure reproduces.
        let mut scrambled = all.clone();
        let mut seed = 0x2545_F491_4F6C_DD1Du64;
        for i in (1..scrambled.len()).rev() {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            scrambled.swap(i, (seed % (i as u64 + 1)) as usize);
        }

        let sorts = [
            bson::doc! { "a": 1 },
            bson::doc! { "a": -1 },
            bson::doc! { "a": 1, "b": -1 },
            bson::doc! { "b": 1 },
            bson::doc! { "_id": -1 },
            bson::doc! { "missing": 1 },
        ];
        let windows = [(0usize, 10usize), (0, 1), (7, 5), (95, 10), (290, 20), (300, 5), (0, 300)];

        for spec in &sorts {
            let sort = shape::parse_sort(spec).unwrap();
            let mut reference = all.clone();
            reference.sort_by(|x, y| shape::compare(&sort, &x.1, &y.1));

            for &(skip, limit) in &windows {
                let expected: Vec<i64> = reference
                    .iter()
                    .skip(skip)
                    .take(limit)
                    .map(|(_, d)| d.get_i64("_id").unwrap())
                    .collect();

                let order = with_id_tiebreak(&sort);
                let all = filter::Filter::AlwaysTrue;
                let mut top = TopK::new(skip + limit, &order, None, &all);
                for (stamp, doc) in scrambled.iter().cloned() {
                    top.offer(stamp, doc, |doc, _| Ok(doc)).unwrap();
                }
                let got: Vec<i64> = top
                    .into_sorted(skip)
                    .unwrap()
                    .into_iter()
                    .map(|(_, d)| d.get_i64("_id").unwrap())
                    .collect();
                assert_eq!(got, expected, "sort {spec:?}, skip {skip}, limit {limit}");
            }
        }
    }

    #[test]
    fn a_leading_match_is_held_to_the_ceiling_not_the_collection() {
        // Thirty documents under a ceiling of ten. Without a leading `$match`
        // the source is the collection and is refused; with one that admits
        // six, the pipeline runs. The same shape at scale is a collection
        // past 100,000 documents with an indexed `$match` in front.
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        seed_pipeline_source(&state, "docs", 30, true);
        let limits = aggregate::Limits { max_documents: Some(10), ..Default::default() };
        let auth = superuser();

        // An unindexed `$sort` first needs the source whole (an indexed `$sort` or a
        // `$count` first streams it).
        let whole = json!([{ "$sort": { "k": 1 } }, { "$count": "c" }]);
        let err = agg_limits(&state, &auth, "app", "docs", &whole, limits.clone())
            .expect_err("the whole collection is over the ceiling");
        assert!(format!("{err:?}").contains("source collection"), "{err:?}");

        let narrowed =
            json!([{ "$match": { "n": 3 } }, { "$sort": { "k": 1 } }, { "$count": "c" }]);
        let out = agg_limits(&state, &auth, "app", "docs", &narrowed, limits.clone()).unwrap();
        assert_eq!(out["documents"][0]["c"], 6);

        // A leading `$match` that admits too many is refused too, and the
        // refusal names it rather than the collection.
        let wide = json!([{ "$match": { "n": { "$gte": 0 } } }, { "$sort": { "k": 1 } }, { "$count": "c" }]);
        let err = agg_limits(&state, &auth, "app", "docs", &wide, limits.clone())
            .expect_err("the match admits thirty");
        assert!(format!("{err:?}").contains("leading $match"), "{err:?}");

        // Sorting by indexed `n` streams directly into `$count` without holding the
        // source, so it answers all 30 documents even under the ceiling of 10.
        let indexed_sort = json!([{ "$sort": { "n": 1 } }, { "$count": "c" }]);
        let streamed = agg_limits(&state, &auth, "app", "docs", &indexed_sort, limits).unwrap();
        assert_eq!(streamed["documents"][0]["c"], 30);
    }

    /// `app.<coll>` holding `docs`, for the join tests.
    pub(super) fn seed_docs(state: &SharedState, coll: &str, docs: Vec<bson::Document>) {
        state.engine.create_collection("app", coll).unwrap();
        let meta = state.engine.get_collection("app", coll).unwrap();
        for doc in docs {
            state.engine.insert(&meta, doc).unwrap();
        }
    }

    fn joined_ids(out: &Value, as_field: &str) -> Vec<Vec<Value>> {
        out["documents"]
            .as_array()
            .unwrap()
            .iter()
            .map(|d| d[as_field].as_array().unwrap().iter().map(|p| p["_id"].clone()).collect())
            .collect()
    }

    /// A join key that crosses an array joins on every element (ADR-210): the
    /// local side attaches the union of each element's matches, a foreign
    /// document met through two elements is attached once, in scan order, and
    /// the foreign side is filed under every value its own path crosses.
    #[test]
    fn a_join_key_that_crosses_an_array_joins_on_every_element() {
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        seed_docs(
            &state,
            "products",
            vec![
                bson::doc! { "_id": "ef-9", "name": "Gasket" },
                bson::doc! { "_id": "gh-3", "name": "Bolt" },
                bson::doc! { "_id": "zz-0", "name": "Never" },
            ],
        );
        seed_docs(
            &state,
            "orders",
            vec![
                bson::doc! { "_id": 1, "items": [{"sku": "ef-9"}, {"sku": "gh-3"}] },
                // Two elements naming one product: attached once.
                bson::doc! { "_id": 2, "items": [{"sku": "gh-3"}, {"sku": "gh-3"}, {"sku": "ef-9"}] },
                bson::doc! { "_id": 3, "items": [{"sku": "nope"}] },
                bson::doc! { "_id": 4 },
            ],
        );
        let pipeline = |local: &str, from: &str, foreign: &str| {
            json!([
                { "$lookup": { "from": from, "localField": local, "foreignField": foreign, "as": "p" } },
                { "$sort": { "_id": 1 } },
            ])
        };
        let out =
            agg(&state, &superuser(), "app", "orders", &pipeline("items.sku", "products", "_id"))
                .unwrap();
        // Scan order is the foreign collection's key order: ef-9 before gh-3,
        // whichever order the elements name them in.
        assert_eq!(
            joined_ids(&out, "p"),
            vec![
                vec![json!("ef-9"), json!("gh-3")],
                vec![json!("ef-9"), json!("gh-3")],
                vec![],
                vec![],
            ]
        );

        // The foreign side crosses an array too: a stock record lists the skus
        // it covers, and is a candidate under each.
        seed_docs(
            &state,
            "stock",
            vec![
                bson::doc! { "_id": "s1", "covers": [{"sku": "ef-9"}, {"sku": "gh-3"}] },
                bson::doc! { "_id": "s2", "covers": [{"sku": "gh-3"}] },
            ],
        );
        let out = agg(
            &state,
            &superuser(),
            "app",
            "orders",
            &pipeline("items.sku", "stock", "covers.sku"),
        )
        .unwrap();
        assert_eq!(
            joined_ids(&out, "p"),
            vec![vec![json!("s1"), json!("s2")], vec![json!("s1"), json!("s2")], vec![], vec![],],
            "s1 is met through two elements and attached once"
        );

        // A field that holds an array joins on the whole array and on each
        // element, as a filter reads it, on both sides: a foreign document whose
        // key is that same array, one whose key is an element, and one whose
        // array holds an element are all found.
        seed_docs(
            &state,
            "tagged",
            vec![
                bson::doc! { "_id": 1, "tags": ["a", "b"] },
                bson::doc! { "_id": 2, "tags": "a" },
                bson::doc! { "_id": 3, "tags": ["c"] },
            ],
        );
        seed_docs(
            &state,
            "tag_sets",
            vec![
                bson::doc! { "_id": "x", "tags": ["a", "b"] },
                bson::doc! { "_id": "y", "tags": "a" },
                bson::doc! { "_id": "z", "tags": ["a", "c"] },
                bson::doc! { "_id": "w", "tags": "q" },
            ],
        );
        let out = agg(&state, &superuser(), "app", "tagged", &pipeline("tags", "tag_sets", "tags"))
            .unwrap();
        assert_eq!(
            joined_ids(&out, "p"),
            vec![
                vec![json!("x"), json!("y"), json!("z")],
                vec![json!("x"), json!("y"), json!("z")],
                vec![json!("z")],
            ]
        );

        // A list of ids joins on each id: an order's `productIds` to products.
        seed_docs(
            &state,
            "baskets",
            vec![
                bson::doc! { "_id": 1, "productIds": [10, 20, 99] },
                bson::doc! { "_id": 2, "productIds": [] },
            ],
        );
        seed_docs(
            &state,
            "catalog",
            vec![
                bson::doc! { "_id": 10, "name": "a" },
                bson::doc! { "_id": 20, "name": "b" },
                bson::doc! { "_id": 30, "name": "c" },
            ],
        );
        let out =
            agg(&state, &superuser(), "app", "baskets", &pipeline("productIds", "catalog", "_id"))
                .unwrap();
        assert_eq!(joined_ids(&out, "p"), vec![vec![json!(10), json!(20)], vec![]]);
    }

    /// Both sides are read the same way, and the union is in the foreign
    /// collection's scan order, not the order the keys are written or sorted
    /// in. A foreign document is reachable through any of its keys, the second
    /// as well as the first; a missing local field joins nothing and an
    /// explicit `null` joins an explicit `null`.
    #[test]
    fn a_fanned_out_join_attaches_in_scan_order_and_reads_every_key_on_each_side() {
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        // `code` orders the other way round from `_id`: "z" is scanned first.
        seed_docs(
            &state,
            "coded",
            vec![
                bson::doc! { "_id": 1, "code": "z" },
                bson::doc! { "_id": 2, "code": "a" },
                bson::doc! { "_id": 3, "code": bson::Bson::Null },
                bson::doc! { "_id": 4, "other": 1 },
                // A null among the elements of an array is a key, as it is to a filter.
                bson::doc! { "_id": 5, "code": [bson::Bson::Null, "w"] },
            ],
        );
        seed_docs(
            &state,
            "carts",
            vec![
                bson::doc! { "_id": 1, "items": [{"sku": "a"}, {"sku": "z"}] },
                bson::doc! { "_id": 2, "items": [{"sku": "z"}, {"sku": "a"}] },
                bson::doc! { "_id": 3, "items": [{"sku": bson::Bson::Null}] },
                bson::doc! { "_id": 4 },
                bson::doc! { "_id": 5, "items": [{"sku": [bson::Bson::Null, "zz"]}] },
            ],
        );
        let join = json!([
            { "$lookup": { "from": "coded", "localField": "items.sku", "foreignField": "code", "as": "p" } },
            { "$sort": { "_id": 1 } },
        ]);
        let out = agg(&state, &superuser(), "app", "carts", &join).unwrap();
        assert_eq!(
            joined_ids(&out, "p"),
            vec![
                vec![json!(1), json!(2)],
                vec![json!(1), json!(2)],
                vec![json!(3), json!(5)],
                vec![],
                vec![json!(3), json!(5)],
            ],
            "scan order, whichever way the keys are written; an explicit null joins a null, and a \
             null among the elements of an array does on either side; a missing field joins \
             nothing, and a foreign document without the field is no candidate"
        );

        // The foreign side crosses an array: a document is a candidate through
        // its second element as well as its first.
        seed_docs(
            &state,
            "covers",
            vec![bson::doc! { "_id": "s1", "covers": [{"sku": "a"}, {"sku": "z"}] }],
        );
        seed_docs(&state, "late", vec![bson::doc! { "_id": 1, "items": [{"sku": "z"}] }]);
        let join = json!([{ "$lookup": { "from": "covers", "localField": "items.sku",
                                        "foreignField": "covers.sku", "as": "p" } }]);
        let out = agg(&state, &superuser(), "app", "late", &join).unwrap();
        assert_eq!(joined_ids(&out, "p"), vec![vec![json!("s1")]], "found through its second key");
    }

    #[test]
    fn a_document_joins_under_each_distinct_key_once() {
        let doc = bson::doc! { "items": [{"sku": "b"}, {"sku": "a"}, {"sku": "b"}], "d": bson::Decimal128::from_bytes([0; 16]) };
        assert_eq!(
            join_keys(&doc, "items.sku"),
            vec![
                encode_key(&bson::Bson::String("a".into())).unwrap(),
                encode_key(&bson::Bson::String("b".into())).unwrap(),
            ]
        );
        assert!(join_keys(&doc, "missing").is_empty());
        // A decimal zero is keyed like the number zero.
        assert_eq!(join_keys(&doc, "d"), vec![encode_key(&bson::Bson::Int32(0)).unwrap()]);
    }

    /// The ceiling counts the foreign documents held, once each: a join that
    /// fans out can hold more than one that read the first element, and is
    /// refused over the ceiling like any other (ADR-210), while a document filed
    /// under several keys is not counted per key.
    #[test]
    fn a_fanned_out_join_is_held_to_the_ceiling_by_the_documents_it_holds() {
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        seed_docs(
            &state,
            "products",
            (0..5).map(|i| bson::doc! { "_id": i, "name": format!("p{i}") }).collect(),
        );
        seed_docs(
            &state,
            "orders",
            vec![
                bson::doc! { "_id": 1, "items": [{"sku": 0}, {"sku": 1}, {"sku": 2}, {"sku": 3}] },
            ],
        );
        let join = json!([{ "$lookup": { "from": "products", "localField": "items.sku",
                                        "foreignField": "_id", "as": "p" } }]);
        let tight = aggregate::Limits { max_documents: Some(3), ..Default::default() };
        let err = agg_limits(&state, &superuser(), "app", "orders", &join, tight)
            .expect_err("four products held under a ceiling of three");
        assert!(format!("{err:?}").contains("$lookup produced 4 documents"), "{err:?}");
        let roomy = aggregate::Limits { max_documents: Some(4), ..Default::default() };
        let out = agg_limits(&state, &superuser(), "app", "orders", &join, roomy).unwrap();
        assert_eq!(out["documents"][0]["p"].as_array().unwrap().len(), 4);

        // One foreign document filed under all four keys is held once.
        seed_docs(
            &state,
            "wide",
            vec![
                bson::doc! { "_id": "w", "covers": [{"sku": 0}, {"sku": 1}, {"sku": 2}, {"sku": 3}] },
            ],
        );
        let wide = json!([{ "$lookup": { "from": "wide", "localField": "items.sku",
                                        "foreignField": "covers.sku", "as": "p" } }]);
        let one = aggregate::Limits { max_documents: Some(1), ..Default::default() };
        let out = agg_limits(&state, &superuser(), "app", "orders", &wide, one).unwrap();
        assert_eq!(out["documents"][0]["p"].as_array().unwrap().len(), 1);
    }

    /// `$$NOW` is one date for a request (ADR-253): an update's filter, its update
    /// and its `arrayFilters` are parsed under one reading of the clock, and so are a
    /// findAndModify's, and an aggregate's.
    #[test]
    fn a_write_reads_the_clock_once_for_everything_it_parses() {
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        seed_docs(&state, "c", vec![bson::doc! { "_id": 1, "items": [{ "k": 1 }], "at": 0 }]);
        let filter = json!({ "$expr": { "$lt": ["$at", "$$NOW"] } });
        let array_filters = vec![
            json!({ "a.k": 1, "$expr": { "$lt": ["$$a", "$$NOW"] } }),
            json!({ "b.k": 2, "$expr": { "$gt": ["$$b", "$$NOW"] } }),
        ];
        let update_body = json!({ "$set": { "items.$[a].x": 1, "items.$[b].y": 1 } });

        let before = kimmy_query::expr::clock_reads();
        update(
            &state,
            &superuser(),
            "app",
            "c",
            &update_body,
            WriteParams {
                filter: Some(filter.clone()),
                array_filters: array_filters.clone(),
                ..WriteParams::default()
            },
        )
        .unwrap();
        assert_eq!(kimmy_query::expr::clock_reads() - before, 1, "update");

        let before = kimmy_query::expr::clock_reads();
        at_once(find_and_modify(
            &state,
            &superuser(),
            "app",
            "c",
            FindAndModifySpec {
                filter: Some(filter.clone()),
                sort: None,
                update: Some(update_body),
                remove: false,
                upsert: false,
                return_document: ReturnDocument::After,
                projection: None,
                if_stamp: None,
                array_filters,
            },
        ))
        .unwrap();
        assert_eq!(kimmy_query::expr::clock_reads() - before, 1, "find_and_modify");

        let pipeline = json!([
            { "$match": filter },
            { "$lookup": { "from": "c", "let": { "t": "$$NOW" },
                           "pipeline": [{ "$addFields": { "n": "$$NOW" } }], "as": "j" } }
        ]);
        let before = kimmy_query::expr::clock_reads();
        agg(&state, &superuser(), "app", "c", &pipeline).unwrap();
        assert_eq!(kimmy_query::expr::clock_reads() - before, 1, "aggregate");
    }

    fn chain(state: &SharedState) {
        // a <- b <- c <- d, each pointing at its manager; e and f form a cycle.
        seed_docs(
            state,
            "emp",
            vec![
                bson::doc! { "_id": "a", "boss": bson::Bson::Null },
                bson::doc! { "_id": "b", "boss": "a" },
                bson::doc! { "_id": "c", "boss": "b" },
                bson::doc! { "_id": "d", "boss": "c" },
                bson::doc! { "_id": "e", "boss": "f" },
                bson::doc! { "_id": "f", "boss": "e" },
            ],
        );
    }

    fn walk(max_depth: i64, extra: Value) -> Value {
        let mut spec = json!({ "from": "emp", "startWith": "$boss", "connectFromField": "boss",
                               "connectToField": "_id", "as": "up", "maxDepth": max_depth });
        for (k, v) in extra.as_object().unwrap() {
            spec[k] = v.clone();
        }
        json!([{ "$match": { "_id": { "$in": ["d", "e", "a"] } } }, { "$sort": { "_id": 1 } },
               { "$graphLookup": spec }])
    }

    fn ids(doc: &Value) -> Vec<String> {
        doc["up"]
            .as_array()
            .unwrap()
            .iter()
            .map(|d| d["_id"].as_str().unwrap().to_string())
            .collect()
    }

    /// A walk follows `connectFromField` into `connectToField` step by step, in
    /// order, and `maxDepth` is the only thing that ends it early.
    #[test]
    fn a_graph_lookup_follows_the_links_to_the_depth_asked() {
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        chain(&state);
        let run = |pipeline: &Value| agg(&state, &superuser(), "app", "emp", pipeline).unwrap();
        let out = run(&walk(10, json!({})));
        let docs = out["documents"].as_array().unwrap();
        assert_eq!(docs.len(), 3);
        assert_eq!(ids(&docs[0]), Vec::<String>::new(), "a has no boss");
        assert_eq!(ids(&docs[1]), vec!["c", "b", "a"], "d: c, then b, then a");
        // A cycle ends: each document is reached once.
        assert_eq!(ids(&docs[2]), vec!["f", "e"]);
        for (depth, want) in [(0, vec!["c"]), (1, vec!["c", "b"]), (2, vec!["c", "b", "a"])] {
            let out = run(&walk(depth, json!({})));
            assert_eq!(ids(&out["documents"][1]), want, "maxDepth {depth}");
        }
        // `depthField`: 0 for the first match.
        let out = run(&walk(10, json!({ "depthField": "step" })));
        let steps: Vec<i64> = out["documents"][1]["up"]
            .as_array()
            .unwrap()
            .iter()
            .map(|d| d["step"].as_i64().unwrap())
            .collect();
        assert_eq!(steps, vec![0, 1, 2]);
    }

    #[test]
    fn a_graph_lookup_restricts_the_search_and_starts_from_arrays_and_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        chain(&state);
        let run = |pipeline: &Value| agg(&state, &superuser(), "app", "emp", pipeline).unwrap();
        // `b` is not reachable, so the walk from `d` stops at `c`.
        let out = run(&walk(10, json!({ "restrictSearchWithMatch": { "_id": { "$ne": "b" } } })));
        assert_eq!(ids(&out["documents"][1]), vec!["c"]);
        // An array of starts walks from each, and a null or missing start walks from none.
        let pipeline = json!([{ "$match": { "_id": "a" } },
            { "$addFields": { "starts": ["c", "e"], "none": null } },
            { "$graphLookup": { "from": "emp", "startWith": "$starts", "connectFromField": "boss",
                                "connectToField": "_id", "as": "up", "maxDepth": 10 } },
            { "$graphLookup": { "from": "emp", "startWith": "$none", "connectFromField": "boss",
                                "connectToField": "_id", "as": "from_null", "maxDepth": 10 } },
            { "$graphLookup": { "from": "emp", "startWith": "$missing", "connectFromField": "boss",
                                "connectToField": "_id", "as": "from_missing", "maxDepth": 10 } }]);
        let out = run(&pipeline);
        let doc = &out["documents"][0];
        assert_eq!(ids(doc), vec!["c", "e", "b", "f", "a"]);
        assert!(doc["from_null"].as_array().unwrap().is_empty());
        assert!(doc["from_missing"].as_array().unwrap().is_empty());
    }

    /// What a walk reaches is held with the input, and over the ceiling it is refused,
    /// naming the stage, never cut off.
    #[test]
    fn a_graph_lookup_is_held_to_the_ceiling_by_what_it_reaches() {
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        chain(&state);
        let from = |ids: Value, max_depth: i64| {
            json!([{ "$match": { "_id": { "$in": ids } } },
                { "$graphLookup": { "from": "emp", "startWith": "$boss", "connectFromField": "boss",
                                    "connectToField": "_id", "as": "up", "maxDepth": max_depth } }])
        };
        // The foreign collection is held whole, six documents, like a `$lookup`'s.
        let small = aggregate::Limits { max_documents: Some(5), ..Default::default() };
        let err = agg_limits(&state, &superuser(), "app", "emp", &from(json!(["d"]), 10), small)
            .expect_err("six foreign documents under a ceiling of five");
        assert!(format!("{err:?}").contains("$graphLookup reads `emp` whole"), "{err:?}");
        // What the walks reach, in all, is held to it too: 3 + 2 + 1 is six, and `e` adds two more.
        let six = aggregate::Limits { max_documents: Some(6), ..Default::default() };
        let out = agg_limits(
            &state,
            &superuser(),
            "app",
            "emp",
            &from(json!(["d", "c", "b"]), 10),
            six.clone(),
        )
        .unwrap();
        assert_eq!(out["documents"].as_array().unwrap().len(), 3);
        let err = agg_limits(
            &state,
            &superuser(),
            "app",
            "emp",
            &from(json!(["d", "c", "b", "e"]), 10),
            six.clone(),
        )
        .expect_err("over six reached in all");
        let text = format!("{err:?}");
        assert!(text.contains("$graphLookup produced") && text.contains("limit of 6"), "{text}");
        // A depth that stops each walk is the caller's own bound, and is not an error.
        let out = agg_limits(
            &state,
            &superuser(),
            "app",
            "emp",
            &from(json!(["d", "c", "b", "e"]), 0),
            six,
        )
        .unwrap();
        assert_eq!(out["documents"].as_array().unwrap().len(), 4);
    }

    /// A document filed under two keys, reached by one and linking to the other, is in the
    /// answer once: a walk visits each document once.
    #[test]
    fn a_graph_lookup_reaches_each_document_once() {
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        seed_docs(
            &state,
            "nodes",
            vec![
                bson::doc! { "_id": 1, "keys": ["a", "b"], "next": "b" },
                bson::doc! { "_id": 2, "keys": ["c"], "next": ["a", "b", "c"] },
                bson::doc! { "_id": 3, "keys": ["start"], "next": "a" },
            ],
        );
        let pipeline = json!([{ "$match": { "_id": 3 } },
            { "$graphLookup": { "from": "nodes", "startWith": "start", "connectFromField": "next",
                                "connectToField": "keys", "as": "up", "maxDepth": 10,
                                "depthField": "d" } }]);
        let out = agg(&state, &superuser(), "app", "nodes", &pipeline).unwrap();
        let reached: Vec<(i64, i64)> = out["documents"][0]["up"]
            .as_array()
            .unwrap()
            .iter()
            .map(|d| (d["_id"].as_i64().unwrap(), d["d"].as_i64().unwrap()))
            .collect();
        // 3 is reached by "start"; its link "a" reaches 1 (also filed under "b", which its
        // own link follows to 1 again); 2 is reached by nothing here.
        assert_eq!(reached, vec![(3, 0), (1, 1)]);
    }

    /// A `null` start, an array holding one, and a `null` link follow nothing.
    #[test]
    fn a_graph_lookup_follows_no_null() {
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        seed_docs(
            &state,
            "n",
            vec![
                bson::doc! { "_id": 1, "key": bson::Bson::Null, "link": bson::Bson::Null },
                bson::doc! { "_id": 2, "key": "x", "link": [bson::Bson::Null, "y"] },
                bson::doc! { "_id": 3, "key": "y" },
                bson::doc! { "_id": 4 },
            ],
        );
        let run = |start: Value| {
            let pipeline = json!([{ "$match": { "_id": 4 } },
                { "$addFields": { "s": start } },
                { "$graphLookup": { "from": "n", "startWith": "$s", "connectFromField": "link",
                                    "connectToField": "key", "as": "up", "maxDepth": 10 } }]);
            let out = agg(&state, &superuser(), "app", "n", &pipeline).unwrap();
            out["documents"][0]["up"]
                .as_array()
                .unwrap()
                .iter()
                .map(|d| d["_id"].as_i64().unwrap())
                .collect::<Vec<_>>()
        };
        assert_eq!(run(json!(null)), Vec::<i64>::new());
        assert_eq!(run(json!([null])), Vec::<i64>::new(), "the null documents are not found by it");
        assert_eq!(run(json!([null, "x"])), vec![2, 3], "and the null link of 2 is not followed");
    }

    /// The foreign side is read up to the ceiling and no further: a `restrictSearchWithMatch`
    /// that would raise on a later document is never reached, in `$graphLookup` and in a
    /// `$lookup` pipeline.
    #[test]
    fn a_foreign_collection_over_the_ceiling_is_not_read_to_its_end() {
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        // Documents in `_id` order; the last holds a string where the filter wants a number.
        let mut docs: Vec<bson::Document> =
            (0..10).map(|i| bson::doc! { "_id": i, "n": i }).collect();
        docs.push(bson::doc! { "_id": 10, "n": "text" });
        seed_docs(&state, "big", docs);
        seed_docs(&state, "one", vec![bson::doc! { "_id": 1, "k": 1 }]);
        let three = aggregate::Limits { max_documents: Some(3), ..Default::default() };
        let graph = json!([{ "$graphLookup": { "from": "big", "startWith": "$k",
            "connectFromField": "n", "connectToField": "n", "as": "up", "maxDepth": 1,
            "restrictSearchWithMatch": { "$expr": { "$gt": [{ "$add": ["$n", 1] }, 0] } } } }]);
        let err = agg_limits(&state, &superuser(), "app", "one", &graph, three.clone())
            .expect_err("eleven documents under a ceiling of three");
        let text = format!("{err:?}");
        assert!(
            text.contains("$graphLookup reads `big` whole")
                && text.contains("restrictSearchWithMatch"),
            "{text}"
        );
        assert!(!text.contains("$add needs numbers"), "the restriction was reached: {text}");
        let lookup = json!([{ "$lookup": { "from": "big", "let": { "k": "$k" },
            "pipeline": [{ "$match": { "$expr": { "$eq": ["$n", "$$k"] } } }], "as": "j" } }]);
        let err = agg_limits(&state, &superuser(), "app", "one", &lookup, three)
            .expect_err("the pipeline form holds the whole collection");
        let text = format!("{err:?}");
        assert!(
            text.contains("$lookup's pipeline form holds the whole of `big`")
                && text.contains("localField and foreignField"),
            "{text}"
        );
        // Under the ceiling both still run.
        let roomy = aggregate::Limits { max_documents: Some(100), ..Default::default() };
        assert!(agg_limits(&state, &superuser(), "app", "one", &lookup, roomy).is_ok());
    }

    /// The ceiling counts what a join attaches, in all, before any is copied
    /// (ADR-210): held once is not attached once. Three orders each naming the
    /// same three products hold three foreign documents and attach nine.
    #[test]
    fn a_join_is_held_to_the_ceiling_by_what_it_attaches() {
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        seed_docs(&state, "products", (0..3).map(|i| bson::doc! { "_id": i }).collect());
        seed_docs(
            &state,
            "orders",
            (0..3)
                .map(|i| bson::doc! { "_id": i, "items": [{"sku": 0}, {"sku": 1}, {"sku": 2}] })
                .collect(),
        );
        let join = json!([{ "$lookup": { "from": "products", "localField": "items.sku",
                                        "foreignField": "_id", "as": "p" } }]);
        let nine = aggregate::Limits { max_documents: Some(9), ..Default::default() };
        let out = agg_limits(&state, &superuser(), "app", "orders", &join, nine).unwrap();
        assert_eq!(out["count"], 3);
        let eight = aggregate::Limits { max_documents: Some(8), ..Default::default() };
        let err = agg_limits(&state, &superuser(), "app", "orders", &join, eight)
            .expect_err("nine attached under a ceiling of eight, three held");
        assert!(format!("{err:?}").contains("$lookup would attach 9 documents in all"), "{err:?}");
    }

    /// A document with no value at the path wants nothing: it adds no key, so
    /// foreign documents holding an explicit `null` are not held on its account,
    /// and a join that attaches nothing is not refused for holding them.
    #[test]
    fn a_missing_local_field_wants_no_key_and_holds_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        seed_docs(&state, "orders", vec![bson::doc! { "_id": 1 }]);
        seed_docs(
            &state,
            "nulls",
            (0..3).map(|i| bson::doc! { "_id": i, "k": bson::Bson::Null }).collect(),
        );
        let join = json!([{ "$lookup": { "from": "nulls", "localField": "k", "foreignField": "k", "as": "p" } }]);
        let two = aggregate::Limits { max_documents: Some(2), ..Default::default() };
        let out = agg_limits(&state, &superuser(), "app", "orders", &join, two).unwrap();
        assert_eq!(out["documents"][0]["p"], json!([]));
    }

    /// A `Decimal128` joins what equals it by value, and inside an array each
    /// element joins on its own.
    #[test]
    fn a_decimal128_key_joins_by_value_and_its_array_on_each_element() {
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        let dec = || bson::Bson::Decimal128(bson::Decimal128::from_bytes([0; 16]));
        seed_docs(
            &state,
            "orders",
            vec![bson::doc! { "_id": 1, "k": dec() }, bson::doc! { "_id": 2, "k": [dec(), 5] }],
        );
        seed_docs(
            &state,
            "targets",
            vec![bson::doc! { "_id": "five", "k": 5 }, bson::doc! { "_id": "dec", "k": dec() }],
        );
        let join = json!([
            { "$lookup": { "from": "targets", "localField": "k", "foreignField": "k", "as": "p" } },
            { "$sort": { "_id": 1 } },
        ]);
        let out = agg(&state, &superuser(), "app", "orders", &join).unwrap();
        assert_eq!(
            joined_ids(&out, "p"),
            vec![vec![json!("dec")], vec![json!("dec"), json!("five")]]
        );
    }

    #[test]
    fn a_match_after_another_stage_is_not_pushed_down() {
        // `$project` then `$match` must mean what it says: the filter reads
        // the projected document, and the source is still the collection.
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        seed_pipeline_source(&state, "docs", 30, true);
        let limits = aggregate::Limits { max_documents: Some(10), ..Default::default() };

        // After a stage that blocks, the source is the whole collection and is refused
        // under the ceiling exactly as before. The `$match` follows a `$project`, not the
        // `$sort`, so it stays where it is.
        let pipeline = json!([{ "$sort": { "_id": 1 } }, { "$project": { "n": 1 } }, { "$match": { "n": 3 } }]);
        let err = agg_limits(&state, &superuser(), "app", "docs", &pipeline, limits.clone())
            .expect_err("the source is the whole collection");
        assert!(format!("{err:?}").contains("source collection"), "{err:?}");

        // A `$match` right after a `$sort` is the exception: it is applied before the sort
        // (q7s4l 32), so it is the first stage, is pushed down to the source, and the pipeline
        // answers under the same ceiling: the six documents with `n` 3, sorted by `_id`.
        let pipeline = json!([{ "$sort": { "_id": 1 } }, { "$match": { "n": 3 } }]);
        let (out, stats) = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(aggregate_run_stats(
                &state,
                &superuser(),
                "app",
                "docs",
                &pipeline,
                limits.clone(),
            ))
            .unwrap();
        assert_eq!(out["count"], 6);
        let ids: Vec<i64> = out["documents"]
            .as_array()
            .unwrap()
            .iter()
            .map(|d| d["_id"].as_i64().unwrap())
            .collect();
        assert_eq!(ids, [3, 8, 13, 18, 23, 28]);
        let stats = stats.expect("a filtered source");
        assert_eq!((stats.examined, stats.matched), (6, 6));
        assert!(stats.index.is_some(), "the match is narrowed by the index on n");

        // After a stage that streams, the source is streamed and has no ceiling (ADR-270):
        // the pipeline is answered, and what it read is the whole collection, not the
        // documents the match admits, which an index would have narrowed it to.
        let pipeline = json!([{ "$project": { "n": 1 } }, { "$match": { "n": 3 } }]);
        let (out, stats) = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(aggregate_run_stats(&state, &superuser(), "app", "docs", &pipeline, limits))
            .unwrap();
        assert_eq!(out["count"], 6);
        let stats = stats.expect("a filtered source");
        assert_eq!((stats.examined, stats.matched, stats.index), (30, 30, None));

        // And with room to run, the projection is what the match sees:
        // `k` is gone, so a match on it finds nothing.
        let roomy = aggregate::Limits::default();
        let on_projected_away = json!([{ "$project": { "n": 1 } }, { "$match": { "k": 3 } }]);
        let out =
            agg_limits(&state, &superuser(), "app", "docs", &on_projected_away, roomy).unwrap();
        assert_eq!(out["count"], 0);
    }

    #[test]
    fn an_indexed_and_an_unindexed_source_give_the_same_answer() {
        // The index only narrows the candidates; the filter decides. The
        // two access paths must agree document for document, including on a
        // range and on consecutive leading matches merged into one.
        let dir = tempfile::tempdir().unwrap();
        let state = live_state(&dir);
        seed_pipeline_source(&state, "indexed", 40, true);
        seed_pipeline_source(&state, "plain", 40, false);
        let auth = superuser();

        for pipeline in [
            json!([{ "$match": { "n": 2 } }, { "$sort": { "_id": 1 } }]),
            json!([{ "$match": { "n": { "$gte": 3 } } }, { "$sort": { "_id": 1 } }]),
            json!([
                { "$match": { "n": 1 } },
                { "$match": { "k": { "$gt": 10 } } },
                { "$group": { "_id": Value::Null, "total": { "$sum": "$k" } } }
            ]),
        ] {
            let indexed = agg(&state, &auth, "app", "indexed", &pipeline).unwrap();
            let plain = agg(&state, &auth, "app", "plain", &pipeline).unwrap();
            assert_eq!(indexed, plain, "{pipeline}");
            assert!(indexed["count"].as_u64().unwrap() > 0, "the pipeline must find something");
        }
    }

    #[test]
    fn the_tiebreak_is_only_added_when_id_is_not_already_a_key() {
        let by_a = shape::parse_sort(&bson::doc! { "a": 1 }).unwrap();
        let order = with_id_tiebreak(&by_a);
        assert_eq!(order.len(), 2);
        assert_eq!(order[1].path, "_id");
        assert!(!order[1].descending);

        // A sort that already decides by `_id` is total as it stands, and
        // appending an ascending `_id` behind a descending one would be
        // harmless but wrong in spirit.
        let by_id_desc = shape::parse_sort(&bson::doc! { "_id": -1 }).unwrap();
        assert_eq!(with_id_tiebreak(&by_id_desc), by_id_desc);
        let mixed = shape::parse_sort(&bson::doc! { "a": 1, "_id": -1 }).unwrap();
        assert_eq!(with_id_tiebreak(&mixed), mixed);
    }

    #[test]
    fn a_window_of_zero_holds_nothing() {
        // `limit: 0` is a legal request for an empty page; the heap must not
        // treat a capacity of zero as unbounded.
        let (state, meta, _dir) = seeded(3);
        let filter = filter::parse(&bson::doc! {}).unwrap();
        let (all, _) = collect_matching_stamped_after(&state, &meta, &filter, None, None).unwrap();

        let order = with_id_tiebreak(&[]);
        let mut top = TopK::new(0, &order, None, &filter);
        for (stamp, doc) in all {
            top.offer(stamp, doc, |doc, _| Ok(doc)).unwrap();
        }
        assert!(top.into_sorted(0).unwrap().is_empty());
    }

    #[test]
    fn a_stop_after_of_zero_visits_nothing() {
        // The unsorted twin of `a_window_of_zero_holds_nothing`: `Recheck`
        // used to hand the first match to its visitor before checking
        // `stop_after`, so a `stop_after` of zero still let one document
        // through. Seeded so `_id: 0`'s document is the very first candidate
        // the scan examines and matches an empty filter — the exact case
        // that leaked.
        let (state, meta, _dir) = seeded(3);
        let filter = filter::parse(&bson::doc! {}).unwrap();

        let mut visited = 0usize;
        let stats = visit_matching(&state, &meta, &filter, Order::Any, Some(0), |_, _| {
            visited += 1;
        })
        .unwrap();

        assert_eq!(visited, 0, "a stop_after of zero must visit nothing");
        assert_eq!(stats.matched, 0, "{:?}", stats.matched);
    }
}

#[cfg(test)]
mod decimal128_at_the_edge {
    //! The member that accepts a write files a Decimal128 document exactly as
    //! the backfill and the replicated apply do, because the JSON edge now
    //! reads `$numberDecimal` (ADR-139). Storage-level, over the document the
    //! edge produces rather than one built with a Decimal128 in hand.

    use super::*;
    use crate::json::json_to_document;
    use kimmy_storage::IndexField;
    use serde_json::json;

    fn engine() -> (std::sync::Arc<kimmy_storage::Engine>, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let engine = kimmy_storage::Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        engine.create_collection("app", "docs").unwrap();
        (std::sync::Arc::new(engine), dir)
    }

    /// A compound index over `a` and `v`, so a `{a: 1}` range reads every
    /// entry filed for the document under `a = 1` — whatever `v` was keyed
    /// as, a Decimal128's nested-document form included.
    fn index(engine: &kimmy_storage::Engine) -> kimmy_storage::CollectionMeta {
        engine
            .create_index(
                "app",
                "docs",
                vec![IndexField::ascending("a"), IndexField::ascending("v")],
                false,
                Some("av".into()),
            )
            .unwrap();
        engine.get_collection("app", "docs").unwrap()
    }

    fn decimal_document() -> Document {
        json_to_document(&json!({ "_id": 1, "a": 1, "v": { "$numberDecimal": "1.5" } })).unwrap()
    }

    #[test]
    fn the_two_orders_a_definition_and_a_document_can_meet_land_in_one_state() {
        // Insert-then-createIndex files through the backfill, which re-decodes
        // the stored bytes; createIndex-then-insert files the document the
        // edge produced. The count used to differ — 1 and 0 — because the
        // edge left `$numberDecimal` a nested document the index could key.
        // Both now key the `Decimal128` as a number, and the two agree.
        let (first, _d1) = engine();
        let coll = first.get_collection("app", "docs").unwrap();
        first.insert(&coll, decimal_document()).unwrap();
        let coll = index(&first);
        let backfilled = first.unkeyed_count(&coll, coll.index("av").unwrap().id).unwrap();

        let (second, _d2) = engine();
        let coll = index(&second);
        second.insert(&coll, decimal_document()).unwrap();
        let written = second.unkeyed_count(&coll, coll.index("av").unwrap().id).unwrap();

        assert_eq!(backfilled, 0, "the backfill keys the Decimal128");
        assert_eq!(written, backfilled, "and so does the write path, on the same member");
        assert_eq!(second.unkeyed_writes(), 0, "nothing was filed unkeyed");
    }

    #[test]
    fn reshaping_the_document_leaves_no_entry_behind() {
        // The old image is re-decoded from its bytes when it is replaced, and
        // classified unkeyed; the acceptor used to have filed it keyed, so the
        // unfiling missed and a document-typed key leaked. A full range over
        // the document's `a` now reads exactly the one entry the new image
        // made.
        let dir = tempfile::tempdir().unwrap();
        let state = live_state_for(&dir);
        let coll = index(&state.engine);
        state.engine.insert(&coll, decimal_document()).unwrap();
        state
            .engine
            .replace(&coll, &kimmy_core::DocId::Int64(1), bson::doc! { "a": 1, "v": 1 }, false)
            .unwrap();
        let coll = state.engine.get_collection("app", "docs").unwrap();
        assert_eq!(state.engine.unkeyed_count(&coll, coll.index("av").unwrap().id).unwrap(), 0);

        let filter = filter::parse(&bson::doc! { "a": 1 }).unwrap();
        let (matched, stats) = collect_matching(&state, &coll, &filter, None).unwrap();
        assert_eq!(stats.index.as_deref(), Some("av"), "read through the index");
        assert_eq!(matched.len(), 1);
        assert_eq!(stats.index_entries, Some(1), "one document, one entry, nothing leaked");
        assert_eq!(stats.unkeyed, Some(0));
    }

    #[test]
    fn an_entry_filed_before_the_fix_goes_with_the_next_write() {
        // Through 0.24.0 the edge handed storage a nested document where a
        // Decimal128 was meant, and the index keyed it. Unfiling recomputes
        // the old image's keys from its bytes. Through 0.74.0 those were read
        // back as a Decimal128, whose key is another one, so every later write
        // left the entry behind. They are read back as what was stored now, so
        // the next write removes the entry it was filed under.
        let dir = tempfile::tempdir().unwrap();
        let state = live_state_for(&dir);
        let coll = index(&state.engine);
        // The document as the pre-fix edge produced it: the wrapper, unread.
        state
            .engine
            .insert(&coll, bson::doc! { "_id": 1i64, "a": 1, "v": { "$numberDecimal": "1.5" } })
            .unwrap();
        state
            .engine
            .replace(&coll, &kimmy_core::DocId::Int64(1), bson::doc! { "a": 1, "v": 1 }, false)
            .unwrap();

        let filter = filter::parse(&bson::doc! { "a": 1 }).unwrap();
        let coll = state.engine.get_collection("app", "docs").unwrap();
        let (matched, stats) = collect_matching(&state, &coll, &filter, None).unwrap();
        assert_eq!(matched.len(), 1, "the document itself is unaffected");
        assert_eq!(stats.index_entries, Some(1), "the pre-fix entry went with the write");
    }

    fn live_state_for(dir: &tempfile::TempDir) -> SharedState {
        let engine = std::sync::Arc::new(
            kimmy_storage::Engine::open(&dir.path().join("kimmy.redb")).unwrap(),
        );
        engine.create_collection("app", "docs").unwrap();
        let tokens =
            kimmy_auth::TokenIssuer::new("an-adequately-long-test-secret-for-hs256", 3600).unwrap();
        crate::state_with_egress(
            engine,
            tokens,
            false,
            crate::RateLimits::disabled(),
            crate::egress::EgressPolicy::public_only(crate::egress::WEBHOOKS),
        )
        .unwrap()
    }
}

/// A join against a naive reference over generated documents (ADR-210): two
/// documents join when a value of one, and the elements of it when it is an
/// array, equals a value of the other read the same way; a missing field joins
/// nothing and a `Decimal128` is equal to the number of its value. Scan order is ascending `_id`.
#[cfg(test)]
mod join_differential {
    use super::*;
    use bson::{Bson, Document, doc};
    use serde_json::json;
    use std::cmp::Ordering;

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    fn scalar(r: &mut Rng) -> Bson {
        match r.below(16) {
            0 => Bson::Int32(1),
            1 => Bson::Double(1.0),
            2 => Bson::Int64(2),
            3 => Bson::Double(2.0),
            4 => Bson::Double(0.0),
            5 => Bson::Double(-0.0),
            6 => Bson::Int32(0),
            7 => Bson::Double(f64::NAN),
            8 => Bson::String("a".into()),
            9 => Bson::String("b".into()),
            10 => Bson::Null,
            11 => Bson::Decimal128(bson::Decimal128::from_bytes([0; 16])),
            12 => Bson::Document(doc! {"x": 1, "y": 2}),
            13 => Bson::Document(doc! {"y": 2, "x": 1}),
            14 => Bson::Document(doc! {"x": 1.0, "y": 2i64}),
            _ => Bson::Boolean(true),
        }
    }

    /// A scalar, or an array of values two deep, with nulls over-represented
    /// among the elements: the one level a join opens must be told from none and
    /// from two.
    fn value(r: &mut Rng, depth: u32) -> Bson {
        if depth < 2 && r.below(3) == 0 {
            let n = r.below(4);
            Bson::Array(
                (0..n)
                    .map(|_| if r.below(3) == 0 { Bson::Null } else { value(r, depth + 1) })
                    .collect(),
            )
        } else {
            scalar(r)
        }
    }

    /// Something at `top.k` or `k` in `d`: absent, a scalar, a document, an
    /// array of documents some of which lack `k`, or arrays in arrays.
    fn place(r: &mut Rng, d: &mut Document, top: &str) {
        match r.below(6) {
            0 => {}
            1 => {
                d.insert(top, doc! {"k": value(r, 0)});
            }
            2 | 3 => {
                let elems: Vec<Bson> = (0..r.below(4))
                    .map(|_| {
                        if r.below(5) == 0 {
                            Bson::Document(doc! {"z": 1})
                        } else {
                            Bson::Document(doc! {"k": value(r, 0)})
                        }
                    })
                    .collect();
                d.insert(top, elems);
            }
            4 => {
                d.insert(top, value(r, 0));
            }
            _ => {
                let inner = Bson::Array(vec![Bson::Document(doc! {"k": value(r, 0)})]);
                d.insert(top, Bson::Array(vec![inner]));
            }
        }
        if r.below(2) == 0 {
            d.insert("k", value(r, 0));
        }
    }

    fn equal(a: &Bson, b: &Bson) -> bool {
        kimmy_core::cmp::canonical_cmp(a, b) == Ordering::Equal
    }

    /// The reference's values: each resolved value, then its elements.
    fn expanded(values: Vec<&Bson>) -> Vec<Bson> {
        let mut out = Vec::new();
        for v in values {
            out.push(v.clone());
            if let Bson::Array(a) = v {
                out.extend(a.iter().cloned());
            }
        }
        out
    }

    /// The local side's values: as [`expanded`], except that a value that is an empty array is
    /// not itself a key and joins as `null` (q7s4g0627: a local `k: []` meets the foreign `null`
    /// and `[null]`). A missing local field still contributes nothing: the documented difference.
    fn expanded_local(values: Vec<&Bson>) -> Vec<Bson> {
        let mut out = Vec::new();
        for v in values {
            match v {
                Bson::Array(a) if a.is_empty() => out.push(Bson::Null),
                _ => out.extend(expanded(vec![v])),
            }
        }
        out
    }

    #[test]
    fn a_join_agrees_with_a_naive_reference_over_generated_documents() {
        let dir = tempfile::tempdir().unwrap();
        let engine = std::sync::Arc::new(
            kimmy_storage::Engine::open(&dir.path().join("kimmy.redb")).unwrap(),
        );
        let tokens =
            kimmy_auth::TokenIssuer::new("an-adequately-long-test-secret-for-hs256", 3600).unwrap();
        let state = crate::state_with_egress(
            engine,
            tokens,
            false,
            crate::RateLimits::disabled(),
            crate::egress::EgressPolicy::public_only(crate::egress::WEBHOOKS),
        )
        .unwrap();
        let auth = Auth(kimmy_auth::Principal::superuser("test"));

        let mut attached_in_all = 0;
        // The seeds in which a local document holds an empty array at the local path, which the
        // join reads as `null`.
        let mut empty_local = 0;
        for seed in 1..=120u64 {
            let mut r = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
            let (local_name, foreign_name) = (format!("l{seed}"), format!("f{seed}"));
            let local_path = if r.below(2) == 0 { "a.k" } else { "k" };
            let foreign_path = if r.below(2) == 0 { "c.k" } else { "k" };
            let locals: Vec<Document> = (0..1 + r.below(6))
                .map(|i| {
                    let mut d = doc! {"_id": i as i32};
                    place(&mut r, &mut d, "a");
                    d
                })
                .collect();
            let foreigns: Vec<Document> = (0..1 + r.below(8))
                .map(|i| {
                    let mut d = doc! {"_id": i as i32};
                    place(&mut r, &mut d, "c");
                    d
                })
                .collect();
            for (name, docs) in [(&local_name, &locals), (&foreign_name, &foreigns)] {
                state.engine.create_collection("app", name).unwrap();
                let meta = state.engine.get_collection("app", name).unwrap();
                for d in docs {
                    state.engine.insert(&meta, d.clone()).unwrap();
                }
            }
            let pipeline = json!([
                {"$lookup": {"from": foreign_name, "localField": local_path,
                             "foreignField": foreign_path, "as": "p"}},
                {"$sort": {"_id": 1}},
                {"$project": {"_id": 1, "p": 1}},
            ]);
            let out = crate::exec::tests::agg(&state, &auth, "app", &local_name, &pipeline)
                .unwrap_or_else(|e| panic!("seed {seed}: {e:?}"));
            let got: Vec<Vec<i64>> = out["documents"]
                .as_array()
                .unwrap()
                .iter()
                .map(|d| {
                    d["p"].as_array().unwrap().iter().map(|p| p["_id"].as_i64().unwrap()).collect()
                })
                .collect();
            let want: Vec<Vec<i64>> = locals
                .iter()
                .map(|l| {
                    let lv = expanded_local(kimmy_core::path::resolve(l, local_path));
                    foreigns
                        .iter()
                        .filter(|f| {
                            let fv = expanded(kimmy_core::path::resolve(f, foreign_path));
                            lv.iter().any(|a| fv.iter().any(|b| equal(a, b)))
                        })
                        .map(|f| i64::from(f.get_i32("_id").unwrap()))
                        .collect()
                })
                .collect();
            assert_eq!(
                got, want,
                "seed {seed}\nlocal {local_path} {locals:?}\nforeign {foreign_path} {foreigns:?}"
            );
            attached_in_all += got.iter().map(Vec::len).sum::<usize>();
            empty_local += usize::from(locals.iter().any(|l| {
                kimmy_core::path::resolve(l, local_path)
                    .iter()
                    .any(|v| matches!(v, Bson::Array(a) if a.is_empty()))
            }));
        }
        // Not vacuous: most generated pairs join something.
        assert!(attached_in_all > 30, "{attached_in_all} attachments over 120 generated joins");
        // The count is printed (`--nocapture` shows it): "above 5" holding is not the number.
        println!("{empty_local} of 120 seeds draw a local empty array");
        assert!(
            empty_local > 5,
            "{empty_local} of 120 generated joins have a local empty array: the rule is not exercised"
        );
    }
}

#[cfg(test)]
mod join_tests;

#[cfg(test)]
mod definition_api_tests;

#[cfg(test)]
mod refused_metrics_tests;

#[cfg(test)]
mod resolve_memo_tests;

#[cfg(test)]
mod memory_tests;

#[cfg(test)]
mod stream_tests;

#[cfg(test)]
mod find_hold_tests;

#[cfg(test)]
mod covers_hold_tests;

#[cfg(test)]
mod find_page_tests;

#[cfg(test)]
mod write_hold_tests;

#[cfg(test)]
mod deadline_tests;
#[cfg(test)]
mod union_tests;

#[cfg(test)]
mod positional_answer {
    //! `Modify::apply` under a positional projection (ADR-256): the update is
    //! refused before it is returned unless it is confined to the matched
    //! element or to unrelated fields, and a refusal returns no document to
    //! write.

    use super::*;
    use bson::doc;
    use kimmy_storage::ModifySpec;

    fn modify(filter: Document, update: Document, image: ReturnDocument) -> Modify {
        let filter = filter::parse(&filter).unwrap();
        let update = update::parse(&update).unwrap();
        let projection = shape::parse_find_projection(&doc! { "items.$": 1 }).unwrap().unwrap();
        Modify {
            filter: Arc::new(filter),
            sort: Vec::new(),
            update: Some(update),
            upsert: None,
            now: 0,
            expected: None,
            answer: Some(ReturnedImage { projection: Some(Arc::new(projection)), image }),
            failures: Default::default(),
            memory: Default::default(),
        }
    }

    fn apply(
        filter: Document,
        update: Document,
        image: ReturnDocument,
        stored: &Document,
    ) -> std::result::Result<Option<Document>, String> {
        modify(filter, update, image).apply(stored)
    }

    fn stored() -> Document {
        doc! { "_id": 1, "n": 0, "items": [ { "sku": "a", "qty": 1 }, { "sku": "b", "qty": 2 } ] }
    }

    /// In the writer's turn the answer is made as text, and neither image is kept for later.
    #[test]
    fn an_answer_is_made_of_the_images_and_keeps_none() {
        for (image, qty) in [(ReturnDocument::Before, 2), (ReturnDocument::After, 9)] {
            let modify =
                modify(doc! { "items.sku": "b" }, doc! { "$set": { "items.$.qty": 9 } }, image);
            let after = modify.apply(&stored()).unwrap();
            let mut outcome = kimmy_storage::ModifyOutcome {
                before: Some(stored()),
                after,
                ..Default::default()
            };
            modify.answer(&mut outcome).unwrap();
            let made = format!(r#"{{"_id":1,"items":[{{"sku":"b","qty":{qty}}}]}}"#);
            assert_eq!(outcome.answer, Some(made));
            assert_eq!((outcome.before, outcome.after), (None, None));
        }
    }

    #[test]
    fn an_update_that_writes_the_array_or_a_parent_is_refused_for_after() {
        let f = doc! { "items.sku": "b" };
        for update in [
            doc! { "$set": { "items": [ { "sku": "b" }, { "sku": "a" } ] } },
            doc! { "$push": { "items": { "$each": [], "$sort": { "sku": -1 } } } },
            doc! { "$pull": { "items": { "sku": "a" } } },
            doc! { "$push": { "items": { "sku": "c" } } },
            doc! { "$set": { "items.0.sku": "z" } },
            doc! { "$set": { "items.$[].qty": 0 } },
        ] {
            let err = apply(f.clone(), update.clone(), ReturnDocument::After, &stored())
                .expect_err(&format!("{update}"));
            assert!(err.contains("cannot name an element"), "{update}: {err}");
            // The same update answers with the image from before.
            assert!(
                apply(f.clone(), update.clone(), ReturnDocument::Before, &stored()).is_ok(),
                "{update}"
            );
        }
    }

    #[test]
    fn an_update_confined_to_the_matched_element_or_other_fields_is_applied() {
        let f = doc! { "items.sku": "b" };
        for update in [
            doc! { "$inc": { "items.$.qty": 5 } },
            doc! { "$set": { "n": 1 } },
            doc! { "$inc": { "items.$.qty": 5 }, "$set": { "n": 1 } },
        ] {
            let next = apply(f.clone(), update.clone(), ReturnDocument::After, &stored())
                .unwrap_or_else(|e| panic!("{update}: {e}"))
                .expect("a document");
            assert_ne!(next, stored(), "{update}");
        }
    }

    #[test]
    fn write_sink_refuses_when_target_becomes_append_only_after_plan() {
        let dir = tempfile::tempdir().unwrap();
        let engine = std::sync::Arc::new(
            kimmy_storage::Engine::open(&dir.path().join("kimmy.redb")).unwrap(),
        );
        let tokens =
            kimmy_auth::TokenIssuer::new("a-test-secret-of-adequate-length", 3600).unwrap();
        let state = crate::state_with_egress(
            std::sync::Arc::clone(&engine),
            tokens,
            true,
            crate::RateLimits::disabled(),
            crate::egress::EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]),
        )
        .unwrap();
        let auth = Auth(kimmy_auth::Principal::insecure_root());

        engine
            .create_collection_with_options(
                "shop",
                "src",
                kimmy_core::MergePolicy::Document,
                None,
                false,
            )
            .unwrap();
        let target = engine
            .create_collection_with_options(
                "shop",
                "events",
                kimmy_core::MergePolicy::Document,
                None,
                false,
            )
            .unwrap();
        engine.insert(&target, doc! { "_id": "e0", "v": 0 }).unwrap();

        let stages = parse_pipeline(json!([{
            "$merge": {
                "into": "events",
                "whenMatched": "replace",
                "whenNotMatched": "insert"
            }
        }]))
        .unwrap();
        let plan = plan_sink(&state, &auth, "shop", "src", &stages).unwrap().expect("sink plan");

        // Target becomes append_only between plan_sink and write_sink via concurrent creation convergence.
        let later_create = kimmy_core::OplogEntry {
            stamp: kimmy_core::Stamp::new(
                kimmy_core::Hlc::new(target.created.wall_ms + 50, 0),
                kimmy_core::NodeId::generate(),
                kimmy_core::Epoch::ZERO,
            ),
            kind: kimmy_core::OpKind::CreateCollection,
            collection: target.id,
            doc_id: None,
            body: Some(
                bson::serialize_to_vec(&kimmy_core::CollectionCreate {
                    db: "shop".into(),
                    name: "events".into(),
                    merge_policy: kimmy_core::MergePolicy::Document,
                    validator: None,
                    join_retention_ms: None,
                    loss_limits: None,
                    stage: None,
                    indexes: Vec::new(),
                    validator_changed: None,
                    append_only: true,
                })
                .unwrap(),
            ),
            meta: None,
        };
        engine.apply_batch(&[later_create]).unwrap();
        assert!(engine.get_collection("shop", "events").unwrap().append_only);

        let err = write_sink(
            &state,
            plan,
            stages.last().unwrap(),
            vec![doc! { "_id": "e0", "v": 99 }, doc! { "_id": "e1", "v": 1 }],
        )
        .unwrap_err();
        assert_eq!(err.code, crate::error::ErrorCode::AppendOnlyCollection);
        assert_eq!(err.status, axum::http::StatusCode::BAD_REQUEST);

        // Neither overwrite nor insert landed.
        let held = engine.get_collection("shop", "events").unwrap();
        assert_eq!(
            engine.get(&held, &DocId::String("e0".into())).unwrap().unwrap().get_i32("v").unwrap(),
            0
        );
        assert!(engine.get(&held, &DocId::String("e1".into())).unwrap().is_none());

        // StorageError::OutTargetAppendOnly also maps to 400 append_only_collection.
        let mapped: ApiError = kimmy_storage::StorageError::OutTargetAppendOnly {
            db: "shop".into(),
            logical: "events".into(),
        }
        .into();
        assert_eq!(mapped.code, crate::error::ErrorCode::AppendOnlyCollection);
        assert_eq!(mapped.status, axum::http::StatusCode::BAD_REQUEST);
    }
}
