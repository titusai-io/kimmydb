//! Sampled schema inference.
//!
//! A schemaless store is hostile to an agent that has never seen the data: it
//! can list collections but has no idea what is *in* one, so it guesses field
//! names and gets empty results. Sampling a few documents and reporting the
//! paths, their BSON types, and how often each appears turns that guessing into
//! a lookup.
//!
//! This is **inference, not a schema**. Nothing here is enforced, and a field
//! absent from the sample may still exist — which is why presence is reported
//! as a fraction of the sample rather than asserted as "optional".

use std::collections::{BTreeMap, BTreeSet};

use bson::{Bson, Document};
use kimmy_auth::Action;
use serde_json::{Value, json};

use crate::error::ApiError;
use crate::exec::{authorize, index_to_json};
use crate::json::document_to_json;
use crate::state::{Auth, SharedState};

/// How many documents to look at by default.
///
/// Large enough to catch optional fields that appear in a minority of
/// documents, small enough that describing a collection is not itself a scan
/// worth worrying about.
pub const DEFAULT_SAMPLE: usize = 100;
/// The most documents one `describe` will read. A larger `sample` is clamped
/// here rather than refused, as `find` clamps `limit`: the caller asked for
/// "as many as you will give me", and this is the answer.
pub const MAX_SAMPLE: usize = 1_000;

/// Nesting depth beyond which paths are not expanded.
///
/// Without a bound, one deeply nested document would produce a field list
/// longer than the documents it describes — and an agent reading it would spend
/// its context on structure it will never query.
const MAX_DEPTH: usize = 6;

/// How many documents to read for a requested `sample`.
///
/// `0` is refused rather than clamped to one: a sample of nothing cannot
/// describe anything, and answering `{"sampled": 1}` to `sample=0` — which a
/// build before this did — silently substituted a request the caller never
/// made. The specification declares `minimum: 1`, and the rule for a query
/// parameter the route cannot honour is `400` naming it. Above `MAX_SAMPLE`
/// is clamped, as documented.
fn sample_limit(requested: Option<usize>) -> Result<usize, ApiError> {
    match requested {
        None => Ok(DEFAULT_SAMPLE),
        Some(0) => Err(ApiError::bad_request(
            "query parameter `sample` must be at least 1: a sample of no documents describes nothing",
        )),
        Some(n) => Ok(n.min(MAX_SAMPLE)),
    }
}

/// A field observed in the sample.
struct FieldStats {
    /// BSON type names seen at this path, in a stable order.
    types: BTreeMap<&'static str, usize>,
    /// Documents in which the path was present.
    present: usize,
    /// One example value, for a path whose name does not explain itself.
    example: Option<Bson>,
}

/// The key of a describe answer that names the physical collection the name is served from on this member: the id of that
/// collection, as 16 lowercase hex digits (ADR-272, decision 15). The id is opaque and names no stage; it is the same on every
/// member that serves the same physical, and it changes on every swap and on every recreation of the name, so a client that
/// reads it before and after a step knows whether the name is now served from another physical.
pub const PHYSICAL_ID_FIELD: &str = "physicalId";

/// The key of a describe answer that lists this member's unbound stages of the collection (ADR-272, decision 15).
pub const UNBOUND_STAGES_FIELD: &str = "unboundStages";

/// Who asked for a description. A stage is not in MCP (ADR-272, decision 15), so the answer an MCP tool or resource embeds carries
/// no `unboundStages` and no `physicalId`, and the member reads no stage for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Surface {
    /// The HTTP route `GET /v1/db/{db}/coll/{coll}/describe`.
    Http,
    /// An MCP tool or resource.
    Mcp,
}

pub fn describe_collection(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    sample_size: Option<usize>,
    include_examples: bool,
    surface: Surface,
) -> Result<Value, ApiError> {
    let meta = authorize(state, auth, Action::Read, db, coll)?;
    let limit = sample_limit(sample_size)?;

    let mut fields: BTreeMap<String, FieldStats> = BTreeMap::new();
    let mut sampled = 0usize;

    // The sample stops at `limit`, but the total is every document decoded,
    // so the two run as one walk off the worker (ADR-153).
    let total = kimmy_storage::blocking(|| {
        // Both walks tick the request's deadline (ADR-266), which this scope sets.
        let _deadline = crate::limits::deadline_scope();
        state.engine.for_each_doc(&meta, kimmy_storage::WalkScope::Request, |_, doc| {
            observe_document(&doc, &mut fields);
            sampled += 1;
            Ok(sampled < limit)
        })?;
        state.engine.count(&meta, kimmy_storage::WalkScope::Request)
    })?;

    let described: Vec<Value> = fields
        .iter()
        .map(|(path, stats)| {
            let mut types: Vec<&str> = stats.types.keys().copied().collect();
            // Most-common type first: an agent scanning the list should see the
            // usual shape before the exception.
            types.sort_by_key(|t| std::cmp::Reverse(stats.types[t]));

            let mut field = json!({
                "path": path,
                "types": types,
                // Fraction of *sampled* documents, not of the collection.
                "presence": presence(stats.present, sampled),
            });
            if include_examples && let Some(example) = &stats.example {
                field["example"] = crate::json::bson_to_json(example);
            }
            field
        })
        .collect();

    let mut indexes = Vec::with_capacity(meta.indexes.len());
    // Each count walks its run of the index, which can be every document
    // (ADR-199). The unbound stages of the name are found by a prefix of its stage names and a point read of each, with no
    // document read (ADR-272, decision 15); an MCP answer reads none.
    let unbound_stages = kimmy_storage::blocking(|| {
        let _deadline = crate::limits::deadline_scope();
        for index in &meta.indexes {
            indexes.push(index_to_json(index, state.engine.unkeyed_count(&meta, index.id)?));
        }
        match surface {
            Surface::Http => {
                state.engine.unbound_stages_for(db, coll, kimmy_storage::WalkScope::Request)
            }
            Surface::Mcp => Ok(Vec::new()),
        }
    })?;

    let mut body = json!({
        "database": db,
        "collection": coll,
        "documentCount": total,
        "sampled": sampled,
        "fields": described,
        "indexes": indexes,
        "vector": meta.vector,
        "summary": meta.summary.as_ref().map(crate::summaries::redact_summary_config),
        // A fact about the node that answered, not about the collection —
        // named so, because a client that read it as a per-collection setting
        // would look for a way to change it here. The same value, from the
        // same source, as `/v1/version` reports (ADR-088); repeated here so
        // that the one call a client makes before writing already says
        // what an acknowledged write means on this node.
        "nodeDurability": state.engine.durability().as_str(),
        // Fixed at creation; with the guidance for choosing one, in the words the documentation
        // uses (`kimmy_core::merge_policy_steering`).
        "mergePolicy": meta.merge_policy.as_str(),
        "mergePolicyGuidance": kimmy_core::merge_policy_steering(),
        // Fixed at creation: when `true`, local mutations are refused and only `ddl` holders may delete.
        "appendOnly": meta.append_only,
    });
    // What a `field` collection keeps of the conflicts its merge settled (Step 4), all fixed at its creation and the same
    // on every member: how long a loss is reported after the losing write (`R`), how many records a document keeps (the
    // newest by the loser's stamp), and how many bytes of a lost value a record keeps. A `document` collection has none.
    if let (Some(retention), Some(limits)) = (meta.join_retention_ms, meta.loss_limits) {
        body["conflicts"] = json!({
            "retentionMs": retention,
            "recordsPerDocument": limits.cap,
            "valueCutBytes": limits.cut_bytes,
        });
    }
    // The validator, and its two policies when there is one (ADR-257).
    if let Value::Object(validator) = crate::validator::describe_json(&meta) {
        body.as_object_mut().expect("an object").extend(validator);
    }
    if surface == Surface::Http {
        // The physical the name is served from, as its id (never its name, which a stage's would leak).
        body[PHYSICAL_ID_FIELD] = Value::String(format!("{:016x}", meta.id.0));
    }
    // Alive, unbound staging copies for this logical name on this member (ADR-272, decision 15).
    if !unbound_stages.is_empty() {
        let now_ms = kimmy_storage::physical_now_ms();
        let stages: Vec<Value> = unbound_stages
            .iter()
            .map(|stage| {
                let age_past_deadline_secs = now_ms.saturating_sub(stage.deadline.wall_ms) / 1000;
                let deadline = stage.deadline.to_string();
                json!({
                    "physical": stage.physical,
                    "node": stage.created.node.to_string(),
                    "epoch": stage.created.epoch.to_hex(),
                    "created": stage.created.hlc.to_string(),
                    "deadline": deadline,
                    "agePastDeadlineSeconds": age_past_deadline_secs,
                    "documents": stage.documents,
                    "bytes": stage.bytes,
                    "removal": kimmy_core::swap::stage_removal_text(coll, &format!("`{deadline}`")),
                })
            })
            .collect();
        body[UNBOUND_STAGES_FIELD] = Value::Array(stages);
    }
    Ok(body)
}

/// Round presence to three decimals.
///
/// The raw ratio carries false precision — `0.9900000000000001` invites an
/// agent to treat sampling noise as signal.
fn presence(present: usize, sampled: usize) -> f64 {
    if sampled == 0 {
        return 0.0;
    }
    ((present as f64 / sampled as f64) * 1000.0).round() / 1000.0
}

/// Fold one document into the running statistics.
///
/// Presence counts *documents*, not occurrences, so the paths seen in this
/// document are collected first and counted once each. Incrementing as we walk
/// would count an array of three elements as three occurrences of `tags[]` and
/// report a presence above 1.0 — which happened, and is meaningless.
fn observe_document(doc: &Document, fields: &mut BTreeMap<String, FieldStats>) {
    let mut seen = BTreeSet::new();
    observe(doc, "", fields, 0, &mut seen);
    for path in seen {
        if let Some(stats) = fields.get_mut(&path) {
            stats.present += 1;
        }
    }
}

/// Walk a document, recording every path it contains.
fn observe(
    doc: &Document,
    prefix: &str,
    fields: &mut BTreeMap<String, FieldStats>,
    depth: usize,
    seen: &mut BTreeSet<String>,
) {
    for (key, value) in doc {
        let path = if prefix.is_empty() { key.clone() } else { format!("{prefix}.{key}") };
        record(&path, value, fields, seen);

        if depth >= MAX_DEPTH {
            continue;
        }
        match value {
            Bson::Document(sub) => observe(sub, &path, fields, depth + 1, seen),
            // Array elements are recorded under `path[]`, mirroring how a
            // multikey index treats them: a query on `tags` matches an element
            // of the array, not the array itself, so the element type is what a
            // caller actually needs to know.
            Bson::Array(items) => {
                let element_path = format!("{path}[]");
                for item in items {
                    record(&element_path, item, fields, seen);
                    if let Bson::Document(sub) = item {
                        observe(sub, &element_path, fields, depth + 1, seen);
                    }
                }
            }
            _ => {}
        }
    }
}

fn record(
    path: &str,
    value: &Bson,
    fields: &mut BTreeMap<String, FieldStats>,
    seen: &mut BTreeSet<String>,
) {
    let entry = fields.entry(path.to_string()).or_insert_with(|| FieldStats {
        types: BTreeMap::new(),
        present: 0,
        example: None,
    });
    *entry.types.entry(type_name(value)).or_insert(0) += 1;
    if entry.example.is_none() && is_illustrative(value) {
        entry.example = Some(value.clone());
    }
    seen.insert(path.to_string());
}

/// Whether a value is worth showing as an example.
///
/// A nested document or array would duplicate what the field list already says,
/// and a long string is mostly context cost — the point of an example is to
/// show the *format* of a value, which a truncated one still does.
fn is_illustrative(value: &Bson) -> bool {
    match value {
        Bson::Document(_) | Bson::Array(_) | Bson::Null => false,
        Bson::String(s) => s.len() <= 120,
        _ => true,
    }
}

/// The name a caller would write in a `$type` query.
fn type_name(value: &Bson) -> &'static str {
    match value {
        Bson::Double(_) => "double",
        Bson::String(_) => "string",
        Bson::Document(_) => "object",
        Bson::Array(_) => "array",
        Bson::Binary(_) => "binData",
        Bson::ObjectId(_) => "objectId",
        Bson::Boolean(_) => "bool",
        Bson::DateTime(_) => "date",
        Bson::Null => "null",
        Bson::RegularExpression(_) => "regex",
        Bson::Int32(_) => "int",
        Bson::Int64(_) => "long",
        Bson::Timestamp(_) => "timestamp",
        Bson::Decimal128(_) => "decimal",
        Bson::MinKey => "minKey",
        Bson::MaxKey => "maxKey",
        _ => "unknown",
    }
}

/// Render a few whole documents alongside the inferred schema.
///
/// Types tell an agent what to filter on; examples tell it what the values look
/// like. Both are cheap here and expensive to obtain by trial and error.
pub fn sample_documents(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    limit: usize,
) -> Result<Vec<Value>, ApiError> {
    let meta = authorize(state, auth, Action::Read, db, coll)?;
    let mut out = Vec::new();
    state.engine.for_each_doc(&meta, kimmy_storage::WalkScope::Request, |_, doc| {
        out.push(document_to_json(&doc));
        Ok(out.len() < limit)
    })?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::doc;

    fn observed(docs: &[Document]) -> BTreeMap<String, FieldStats> {
        let mut fields = BTreeMap::new();
        for doc in docs {
            observe_document(doc, &mut fields);
        }
        fields
    }

    #[test]
    fn nested_documents_become_dotted_paths() {
        let fields = observed(&[doc! { "customer": { "name": "ada", "id": 7 } }]);
        assert!(fields.contains_key("customer"));
        assert!(fields.contains_key("customer.name"));
        assert!(fields.contains_key("customer.id"));
        assert_eq!(fields["customer.name"].types.keys().collect::<Vec<_>>(), vec![&"string"]);
        assert_eq!(fields["customer.id"].types.keys().collect::<Vec<_>>(), vec![&"int"]);
    }

    #[test]
    fn array_elements_are_reported_under_a_bracket_path() {
        // A query on `tags` matches an *element*, so the element type is the
        // one a caller needs; reporting only "array" would be useless.
        let fields = observed(&[doc! { "tags": ["a", "b"] }]);
        assert_eq!(fields["tags"].types.keys().collect::<Vec<_>>(), vec![&"array"]);
        assert_eq!(fields["tags[]"].types.keys().collect::<Vec<_>>(), vec![&"string"]);
    }

    #[test]
    fn documents_inside_arrays_are_expanded() {
        let fields = observed(&[doc! { "items": [{ "sku": "x", "qty": 2 }] }]);
        assert!(fields.contains_key("items[].sku"));
        assert!(fields.contains_key("items[].qty"));
    }

    #[test]
    fn a_field_with_mixed_types_reports_all_of_them() {
        let fields = observed(&[doc! { "v": 1 }, doc! { "v": "one" }]);
        assert_eq!(fields["v"].types.len(), 2);
        assert_eq!(fields["v"].present, 2);
    }

    #[test]
    fn presence_counts_only_the_documents_that_had_the_field() {
        let fields = observed(&[doc! { "a": 1 }, doc! { "a": 2, "b": 3 }]);
        assert_eq!(presence(fields["a"].present, 2), 1.0);
        assert_eq!(presence(fields["b"].present, 2), 0.5);
    }

    #[test]
    fn presence_counts_documents_not_array_elements() {
        // Counting per element made `tags[]` report a presence of 2.0 across
        // three documents — a fraction above 1.0, which means nothing. A
        // document either contains the path or does not.
        let docs =
            [doc! { "tags": ["a", "b"] }, doc! { "tags": ["c", "d"] }, doc! { "tags": ["e", "f"] }];
        let fields = observed(&docs);
        assert_eq!(fields["tags[]"].present, 3);
        assert_eq!(presence(fields["tags[]"].present, 3), 1.0);
    }

    #[test]
    fn a_path_present_in_some_documents_stays_a_fraction() {
        let docs = [doc! { "tags": ["a", "b", "c"] }, doc! { "other": 1 }];
        let fields = observed(&docs);
        assert_eq!(presence(fields["tags[]"].present, 2), 0.5);
    }

    #[test]
    fn type_counts_still_see_every_occurrence() {
        // Presence is per document, but the *type* histogram must keep counting
        // occurrences — it is what orders the reported types by how usual they
        // are, and one document with nine strings and one integer is not a
        // fifty-fifty split.
        let fields = observed(&[doc! { "v": ["a", "b", 1] }]);
        assert_eq!(fields["v[]"].types["string"], 2);
        assert_eq!(fields["v[]"].types["int"], 1);
        assert_eq!(fields["v[]"].present, 1);
    }

    #[test]
    fn a_zero_sample_is_refused_and_a_large_one_is_clamped() {
        assert_eq!(sample_limit(None).unwrap(), DEFAULT_SAMPLE);
        assert_eq!(sample_limit(Some(1)).unwrap(), 1);
        assert_eq!(sample_limit(Some(MAX_SAMPLE + 1)).unwrap(), MAX_SAMPLE);
        let err = sample_limit(Some(0)).unwrap_err();
        assert_eq!(err.status, axum::http::StatusCode::BAD_REQUEST);
        assert!(err.message.contains("`sample`"), "names the parameter: {}", err.message);
        assert!(err.message.contains("at least 1"), "states the minimum: {}", err.message);
    }

    #[test]
    fn recursion_is_bounded() {
        // A self-similar document must not produce an unbounded field list.
        let mut doc = doc! { "leaf": 1 };
        for _ in 0..50 {
            doc = doc! { "n": doc };
        }
        let fields = observed(&[doc]);
        let deepest = fields.keys().map(|k| k.matches('.').count()).max().unwrap();
        // Exactly `MAX_DEPTH` dots: the top-level field plus six levels below
        // it, seven components, which is what the reference promises. A
        // looser bound would let an eighth level through unnoticed.
        assert_eq!(deepest, MAX_DEPTH, "depth {deepest} is not the documented bound");
    }

    #[test]
    fn examples_skip_containers_and_long_strings() {
        assert!(!is_illustrative(&Bson::Document(doc! {})));
        assert!(!is_illustrative(&Bson::Array(vec![])));
        assert!(!is_illustrative(&Bson::Null));
        assert!(is_illustrative(&Bson::String("short".into())));
        assert!(!is_illustrative(&Bson::String("x".repeat(200))));
        assert!(is_illustrative(&Bson::Int32(1)));
    }

    #[test]
    fn presence_is_not_falsely_precise() {
        // 99/100 must not read as 0.9900000000000001.
        assert_eq!(presence(99, 100), 0.99);
        assert_eq!(presence(1, 3), 0.333);
        assert_eq!(presence(0, 0), 0.0);
    }
}
