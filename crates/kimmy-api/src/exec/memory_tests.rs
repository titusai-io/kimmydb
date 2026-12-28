//! What the stages that read another collection, the source read, the sink and the answer
//! charge to the request's memory budget (ADR-269), and the settings that size it.

use bson::{Document, doc};
use serde_json::{Value, json};

use super::tests::{agg_limits, live_state, seed_docs};
use super::*;
use crate::limits::AggregateMemory;
use kimmy_query::budget::{BufferBudget, held_docs_bytes};

fn root() -> Auth {
    Auth(kimmy_auth::Principal::superuser("test"))
}

fn capped(cap: usize) -> aggregate::Limits {
    aggregate::Limits { buffer: BufferBudget::new(cap), ..Default::default() }
}

/// `n` documents of about `pad` bytes each, all joinable on `k: 1`.
fn padded(n: i32, pad: usize) -> Vec<Document> {
    (0..n).map(|i| doc! {"_id": i, "k": 1, "pad": "x".repeat(pad)}).collect()
}

fn state_with(
    dir: &tempfile::TempDir,
    local: Vec<Document>,
    foreign: Vec<Document>,
) -> SharedState {
    let state = live_state(dir);
    seed_docs(&state, "orders", local);
    seed_docs(&state, "users", foreign);
    state
}

fn refusal(result: Result<Value, ApiError>) -> ApiError {
    result.expect_err("must be refused")
}

fn names(err: &ApiError, holder: &str) {
    assert_eq!(err.status, axum::http::StatusCode::PAYLOAD_TOO_LARGE, "{}", err.message);
    assert!(err.message.contains(holder), "{holder:?} not named in {}", err.message);
    assert!(err.message.contains("aggregate.memory_limit_bytes"), "{}", err.message);
}

fn run(state: &SharedState, pipeline: Value, limits: aggregate::Limits) -> Result<Value, ApiError> {
    agg_limits(state, &root(), "app", "orders", &pipeline, limits)
}

#[test]
fn the_source_read_is_charged_and_ends_at_the_document_that_passes_the_limit() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_with(&dir, padded(40, 10_000), vec![]);
    // 40 documents are about 400 KB; the read is refused a few documents past 50 KB.
    let err = refusal(run(&state, json!([]), capped(50_000)));
    names(&err, "the source read");
    let held: usize =
        err.message.split(" is ").nth(1).unwrap().split(' ').next().unwrap().parse().unwrap();
    assert!((50_000..70_000).contains(&held), "stopped at {held}, not after the whole 400 KB");
    // The same limit, a leading $match that admits one document: the read is of what the
    // filter admits, not of the collection.
    let one =
        run(&state, json!([{"$match": {"_id": 3}}, {"$count": "n"}]), capped(50_000)).unwrap();
    assert_eq!(one["documents"], json!([{"n": 1}]));
}

#[test]
fn the_answer_is_charged_as_documents_and_their_json() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_with(&dir, padded(10, 10_000), vec![]);
    // Read: ~100 KB. Answer: the documents again and ~100 KB of JSON, built beside them.
    let err = refusal(run(&state, json!([]), capped(150_000)));
    names(&err, "the answer");
    let ok = run(&state, json!([]), capped(250_000)).unwrap();
    assert_eq!(ok["count"], 10);
    // A pipeline that reduces what it answers is not charged for what it read.
    let counted = run(&state, json!([{"$count": "n"}]), capped(150_000)).unwrap();
    assert_eq!(counted["documents"], json!([{"n": 10}]));
}

#[test]
fn every_account_is_empty_when_a_request_ends_by_answer_or_by_refusal() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_with(&dir, padded(10, 10_000), padded(5, 10_000));
    let pipelines = [
        json!([]),
        json!([{"$addFields": {"c": "$pad"}}]),
        json!([{"$lookup": {"from": "users", "localField": "k", "foreignField": "k", "as": "u"}}]),
        json!([{"$group": {"_id": "$k", "all": {"$push": "$pad"}}}]),
        json!([{"$unionWith": "users"}]),
        json!([{"$facet": {"a": [{"$count": "n"}], "b": [{"$limit": 2}]}}]),
    ];
    for cap in [20_000usize, 120_000, 300_000, 5_000_000] {
        for pipeline in &pipelines {
            let limits = capped(cap);
            let _ = run(&state, pipeline.clone(), limits.clone());
            assert_eq!(limits.buffer.used(), 0, "cap {cap}: {pipeline}");
        }
    }
}

#[test]
fn a_lookup_charges_the_foreign_documents_it_holds_and_the_arrays_it_attaches() {
    let dir = tempfile::tempdir().unwrap();
    // 4 local documents, each joined to all 5 foreign ones (about 50 KB), so the output
    // holds 4 copies of them.
    let state = state_with(&dir, padded(4, 100), padded(5, 10_000));
    let lookup =
        json!([{"$lookup": {"from": "users", "localField": "k", "foreignField": "k", "as": "u"}}]);
    let input = held_docs_bytes(&padded(4, 100));
    let foreign = held_docs_bytes(&padded(5, 10_000));
    // Refused while the foreign side is read.
    let err = refusal(run(&state, lookup.clone(), capped(input + foreign / 2)));
    names(&err, "the foreign documents $lookup holds");
    // Refused while the arrays are attached: the foreign side and the input fit, the copies do not.
    let err = refusal(run(&state, lookup.clone(), capped(input + foreign + foreign)));
    names(&err, "the output of $lookup");
    // Room for the foreign side, the input and the four copies, and the lookup runs.
    let mut counted = lookup.as_array().unwrap().clone();
    counted.push(json!({"$count": "n"}));
    let ok = run(&state, json!(counted), capped(input + foreign + 4 * foreign + 10_000)).unwrap();
    assert_eq!(ok["documents"], json!([{"n": 4}]));
    // And one byte fewer is refused at the last attached array.
    let err = refusal(run(&state, lookup, capped(input + foreign + 4 * foreign - 1)));
    names(&err, "the output of $lookup");
}

/// What `pipeline`, which answers one document, is refused for as its limit rises by `step` until
/// it is answered: each holder once, in turn.
fn refusals_as_the_limit_rises(state: &SharedState, pipeline: &Value, step: usize) -> Vec<String> {
    let mut refused_for = Vec::new();
    for limit in (step..20_000_000).step_by(step) {
        match run(state, pipeline.clone(), capped(limit)) {
            Err(err) => refused_for.push(err.message.split(" is ").next().unwrap().to_string()),
            Ok(ok) => {
                assert_eq!(ok["count"], 1);
                refused_for.dedup();
                return refused_for;
            }
        }
    }
    panic!("never answered: {refused_for:?}");
}

#[test]
fn the_copies_a_lookup_hands_its_sub_pipeline_are_charged_before_they_are_made() {
    // The foreign documents are copied for each input document: all of them, those a loop over
    // them keeps, and those a table of them gives. The table answers from the second input
    // document on, so the first of two joins with nothing.
    let foreign = || (0..2_000).map(|i| doc! {"_id": i, "k": 1}).collect::<Vec<_>>();
    let one = vec![doc! {"_id": 0, "k": 1}];
    let two = vec![doc! {"_id": 0, "k": 0}, doc! {"_id": 1, "k": 1}];
    let joined = json!({"$match": {"$expr": {"$eq": ["$k", "$$k"]}}});
    for (case, input, first) in [
        ("all", one.clone(), json!({"$skip": 1})),
        ("loop", one, joined.clone()),
        ("table", two, joined),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let state = state_with(&dir, input, foreign());
        let pipeline = json!([
            {"$lookup": {"from": "users", "let": {"k": "$k"}, "as": "got",
                         "pipeline": [first, {"$count": "n"}]}},
            {"$count": "n"},
        ]);
        let refused_for = refusals_as_the_limit_rises(&state, &pipeline, 20_000);
        let at = |what: &str| refused_for.iter().position(|named| named.contains(what));
        let held = at("the foreign documents $lookup holds").expect("the foreign side");
        let copied = at("a copy of the foreign documents $lookup reads");
        assert!(copied.is_some_and(|copied| held < copied), "{case}: {refused_for:?}");
    }
}

#[test]
fn a_graph_lookup_charges_the_documents_and_the_keys_its_walk_visits() {
    // One document that reaches a thousand: all in one step, which is a thousand places and one
    // key, and along a chain, which is a key a step as well. The walk is held beside the foreign
    // side and before anything is attached.
    let dir = tempfile::tempdir().unwrap();
    let foreign = (0..1_000).map(|i| doc! {"_id": i, "k": 1, "next": i + 1}).collect();
    let state = state_with(&dir, vec![doc! {"_id": 0, "k": 1}], foreign);
    let walk = |start: &str, from: &str, to: &str| {
        json!([
            {"$graphLookup": {"from": "users", "startWith": start, "connectFromField": from,
                              "connectToField": to, "as": "got", "maxDepth": 1_000}},
            {"$count": "n"},
        ])
    };
    for pipeline in [walk("$k", "none", "k"), walk("$_id", "next", "_id")] {
        let refused_for = refusals_as_the_limit_rises(&state, &pipeline, 10_000);
        let at = |what: &str| refused_for.iter().position(|named| named.contains(what));
        let (held, walked, attached) = (
            at("the foreign documents $graphLookup holds").expect("the foreign side"),
            at("the walk of $graphLookup").expect("the walk"),
            at("the output of $graphLookup").expect("the output"),
        );
        assert!(held < walked && walked < attached, "{refused_for:?}");
    }
}

#[test]
fn a_lookup_charges_the_matches_it_finds_for_one_document() {
    // One document whose array joins by 200 keys to 50 foreign documents that hold all of them:
    // 10,000 matches are gathered to attach 50 documents. Under a limit that is raised step by
    // step, the list of them is what is refused after the foreign side fits.
    let keys = || (0..200).collect::<Vec<i32>>();
    let dir = tempfile::tempdir().unwrap();
    let foreign = (0..50).map(|i| doc! {"_id": i, "k": keys()}).collect();
    let state = state_with(&dir, vec![doc! {"_id": 1, "k": keys()}], foreign);
    let lookup = json!([
        {"$lookup": {"from": "users", "localField": "k", "foreignField": "k", "as": "u"}},
        {"$count": "n"},
    ]);
    let refused_for = refusals_as_the_limit_rises(&state, &lookup, 50_000);
    let at = |what: &str| refused_for.iter().position(|named| named.contains(what));
    let (held, matches, attached) = (
        at("the foreign documents $lookup holds").expect("the foreign side"),
        at("the matches $lookup finds for one document").expect("the matches"),
        at("the output of $lookup").expect("the output"),
    );
    assert!(held < matches && matches < attached, "{refused_for:?}");
}

#[test]
fn a_lookup_with_a_pipeline_charges_its_foreign_read_its_copies_and_what_it_attaches() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_with(&dir, padded(3, 100), padded(4, 10_000));
    let lookup = json!([{"$lookup": {"from": "users", "pipeline": [{"$match": {}}], "as": "u"}}]);
    let input = held_docs_bytes(&padded(3, 100));
    let foreign = held_docs_bytes(&padded(4, 10_000));
    let err = refusal(run(&state, lookup.clone(), capped(input + foreign / 2)));
    names(&err, "the foreign documents $lookup holds");
    // Each input document runs the sub-pipeline over a copy of the foreign side: the input,
    // the foreign documents and the copy are held at once.
    let err = refusal(run(&state, lookup.clone(), capped(input + foreign + foreign / 2)));
    assert_eq!(err.status, axum::http::StatusCode::PAYLOAD_TOO_LARGE, "{}", err.message);
    assert!(err.message.contains("a copy of the foreign documents"), "{}", err.message);
    let mut counted = lookup.as_array().unwrap().clone();
    counted.push(json!({"$count": "n"}));
    let ok = run(&state, json!(counted), capped(input + 12 * foreign)).unwrap();
    assert_eq!(ok["documents"], json!([{"n": 3}]));
}

#[test]
fn a_union_charges_what_it_reads_and_what_it_appends() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_with(&dir, padded(3, 100), padded(5, 10_000));
    let union = json!([{"$unionWith": "users"}]);
    let input = held_docs_bytes(&padded(3, 100));
    let foreign = held_docs_bytes(&padded(5, 10_000));
    let err = refusal(run(&state, union.clone(), capped(input + foreign / 2)));
    names(&err, "the foreign documents $unionWith reads");
    // The input is held beside what is read, and what is read is then what is appended: the
    // stage holds both and no more.
    let err = refusal(run(&state, union.clone(), capped(input + foreign - 1)));
    names(&err, "the foreign documents $unionWith reads");
    let mut counted = union.as_array().unwrap().clone();
    counted.push(json!({"$count": "n"}));
    let ok = run(&state, json!(counted), capped(input + foreign)).unwrap();
    assert_eq!(ok["documents"], json!([{"n": 8}]));
    // The answer holds both and their JSON.
    let ok = run(&state, union, capped(3 * (input + foreign))).unwrap();
    assert_eq!(ok["count"], 8);
}

#[test]
fn a_graph_lookup_charges_the_copies_it_attaches() {
    let dir = tempfile::tempdir().unwrap();
    let nodes: Vec<Document> =
        (0..5).map(|i| doc! {"_id": i, "next": i + 1, "pad": "y".repeat(10_000)}).collect();
    let state = state_with(&dir, vec![doc! {"_id": 1, "start": 0}], nodes);
    let walk = json!([{"$graphLookup": {
        "from": "users", "startWith": "$start", "connectFromField": "next", "connectToField": "_id", "as": "reached", "maxDepth": 10,
    }}]);
    let ok = run(&state, walk.clone(), capped(10_000_000)).unwrap();
    assert_eq!(ok["documents"][0]["reached"].as_array().unwrap().len(), 5);
    let foreign = held_docs_bytes(
        &(0..5)
            .map(|i| doc! {"_id": i, "next": i + 1, "pad": "y".repeat(10_000)})
            .collect::<Vec<_>>(),
    );
    // The foreign side fits and the five copies beside it do not.
    let err = refusal(run(&state, walk, capped(foreign + foreign / 2)));
    names(&err, "the output of $graphLookup");
}

#[test]
fn a_key_and_a_place_under_it_are_charged_before_they_are_kept() {
    let limits = capped(1_000_000);
    let mut held = limits.buffer.lease("the foreign documents $lookup holds");
    let mut filed = Filed::new();
    let (one, two) = (vec![1u8; 100], vec![2u8; 100]);
    filed.file(one.clone(), 0, &mut held).unwrap();
    let key = held.bytes();
    assert!(key > 100 + 6 * std::mem::size_of::<usize>(), "{key} for a key of 100 bytes");
    filed.file(one.clone(), 1, &mut held).unwrap();
    // A place in a list that grows by doubling takes two.
    assert_eq!(held.bytes(), key + 2 * std::mem::size_of::<usize>());
    filed.file(two.clone(), 1, &mut held).unwrap();
    assert_eq!(held.bytes(), 2 * key + 2 * std::mem::size_of::<usize>());

    // Refused, neither is kept.
    let tight = capped(1);
    let mut held = tight.buffer.lease("the foreign documents $lookup holds");
    assert!(filed.file(one.clone(), 2, &mut held).is_err());
    assert!(filed.file(vec![3u8; 100], 2, &mut held).is_err());
    assert_eq!((filed.under(&one), filed.under(&two)), (&[0, 1][..], &[1][..]));
    assert!(filed.under(&[3u8; 100]).is_empty());
}

#[test]
fn the_keys_a_lookup_wants_are_charged_once_each() {
    let input = |docs: i32| -> Vec<Document> {
        (0..docs).map(|i| doc! {"_id": i, "k": (0..100).collect::<Vec<i32>>()}).collect()
    };
    let charged = |docs: i32| {
        let limits = capped(1_000_000);
        let mut held = limits.buffer.lease("the keys $lookup joins on");
        let keys = aggregate::lookup_keys(&input(docs), "k", &mut held).unwrap();
        (keys.len(), held.bytes())
    };
    let (keys, bytes) = charged(1);
    assert!(keys >= 100, "{keys}");
    assert!(bytes > keys * 2 * std::mem::size_of::<Vec<u8>>(), "{bytes} for {keys} keys");
    assert_eq!(charged(3), (keys, bytes), "the same keys again take nothing");
    let tight = capped(bytes - 1);
    let mut held = tight.buffer.lease("the keys $lookup joins on");
    assert!(aggregate::lookup_keys(&input(1), "k", &mut held).is_err());
}

#[test]
fn the_walk_of_a_graph_lookup_is_charged_to_the_byte_and_a_small_charge_is_kept() {
    let limits = capped(1_000_000);
    let mut walk = WalkHold::new(limits.buffer.lease("the walk of $graphLookup"));
    walk.take(1_000).unwrap();
    walk.take(500).unwrap();
    assert_eq!(limits.buffer.used(), 1_500);
    // The next document's walk asks for nothing until it has passed what is kept.
    walk.end();
    walk.take(1_400).unwrap();
    assert_eq!(limits.buffer.used(), 1_500);
    walk.take(200).unwrap();
    assert_eq!(limits.buffer.used(), 1_600);
    // A long walk is given back.
    walk.take(WalkHold::KEPT).unwrap();
    assert_eq!(limits.buffer.used(), 1_600 + WalkHold::KEPT);
    walk.end();
    assert_eq!(limits.buffer.used(), 0);
    let err = ApiError::from(walk.take(1_000_001).unwrap_err());
    names(&err, "the walk of $graphLookup");
}

#[test]
fn a_sink_is_charged_for_the_documents_it_writes() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_with(&dir, padded(10, 10_000), vec![]);
    // The read holds ~100 KB and is handed on; the sink holds the output while writing, and
    // the `_id`s it has seen beside it.
    let ids = 10 * kimmy_query::budget::held_bytes_bson(&bson::Bson::Int32(1));
    let docs = held_docs_bytes(&padded(10, 10_000)) + ids;
    let ok = run(&state, json!([{"$out": "copy"}]), capped(docs)).unwrap();
    assert_eq!(ok["out"]["inserted"], 10);
    let err = refusal(run(&state, json!([{"$out": "copy1"}]), capped(docs - 1)));
    names(&err, "the documents the sink writes");
    let err = refusal(run(
        &state,
        json!([{"$addFields": {"c": "$pad"}}, {"$out": "copy2"}]),
        capped(docs + 1_000),
    ));
    // `$addFields` streams: nothing holds its output but the answer's collector, which is
    // what is full, and it is named instead of the stage (ADR-270).
    names(&err, "the output of the pipeline is ");
}

#[test]
fn a_request_draws_on_the_nodes_pool_and_gives_it_back() {
    let dir = tempfile::tempdir().unwrap();
    // About 1 MB of documents, a request limit of 3 MB (documents and JSON) and a pool of 3.5
    // MB: an explicit pool under twice the limit, so one other request can fill what is left.
    // (At the derived ratio, a pool of twice the limit, it takes two others: the HTTP test
    // `with_the_derived_ratio_a_third_request_is_the_first_the_pool_refuses`.)
    let state = state_with(&dir, padded(10, 100_000), vec![]);
    state.set_aggregate_memory(AggregateMemory::new(3_000_000, 3_500_000));
    let pool = state.aggregate_memory().pool().clone();
    let ok = agg_limits(&state, &root(), "app", "orders", &json!([]), state.aggregate_limits());
    assert_eq!(ok.unwrap()["count"], 10);
    assert_eq!(pool.used(), 0);

    // Another request holds 3 MB of the pool: this one reads 1 MB and is within its own
    // limit, and is answered 503 with the hint to wait and a Retry-After.
    let other = state.aggregate_limits();
    let mut held = other.buffer.lease("another request");
    held.charge(3_000_000).unwrap();
    assert_eq!(pool.used(), 3_000_000);
    let err = agg_limits(&state, &root(), "app", "orders", &json!([]), state.aggregate_limits())
        .unwrap_err();
    assert_eq!(err.status, axum::http::StatusCode::SERVICE_UNAVAILABLE, "{}", err.message);
    assert_eq!(err.code, crate::error::ErrorCode::Timeout);
    assert_eq!(err.code.retry(), crate::error::Retry::Wait);
    assert_eq!(err.retry_after_secs, Some(crate::error::AGGREGATE_POOL_RETRY_AFTER_SECS));
    assert!(err.message.contains("aggregate.memory_pool_bytes"), "{}", err.message);
    assert!(err.message.contains("the source read"), "{}", err.message);
    // The refused request reserved nothing, and gives back what it had when it ends.
    assert_eq!(pool.used(), 3_000_000);
    assert_eq!((pool.pool_refusals(), pool.limit_refusals()), (1, 0));
    // When the other ends, the same request is answered.
    drop(held);
    assert_eq!(pool.used(), 0);
    let ok = agg_limits(&state, &root(), "app", "orders", &json!([]), state.aggregate_limits());
    assert_eq!(ok.unwrap()["count"], 10);
    assert_eq!(pool.used(), 0);
}

#[test]
fn the_defaults_are_the_documented_ones_and_each_request_gets_its_own_budget() {
    let memory = AggregateMemory::default();
    assert_eq!(memory.limit(), 1 << 30);
    assert_eq!(memory.pool().cap(), 2 << 30);
    let (a, b) = (memory.limits(), memory.limits());
    assert_eq!(a.buffer.cap(), 1 << 30);
    a.buffer.lease("x").charge(100).unwrap();
    assert_eq!(a.buffer.used(), 0, "a lease that is dropped gives its bytes back");
    let mut held = a.buffer.lease("x");
    held.charge(100).unwrap();
    assert_eq!((a.buffer.used(), b.buffer.used()), (100, 0), "budgets are per request");
    assert_eq!(memory.pool().used(), 100, "and the pool is shared");
}

#[test]
fn a_facet_does_not_keep_every_lookup_runs_bytes_charged_until_it_ends() {
    // The sub-pipeline of this `$lookup` runs once for each of 8 input documents, over the 4
    // foreign documents of about 10 KB each, and its window stage buffers them each time. Each
    // run gives its bytes back when it ends, in a `$facet` as outside one; if they were kept
    // until the facet was done the 8 runs would hold 8 times what one does.
    let dir = tempfile::tempdir().unwrap();
    let state = state_with(&dir, padded(8, 100), padded(4, 10_000));
    let lookup = json!({"$lookup": {"from": "users", "pipeline": [
        {"$setWindowFields": {"sortBy": {"_id": 1}, "output": {"n": {"$documentNumber": {}}}}},
        {"$project": {"_id": 1}},
    ], "as": "u"}});
    let foreign = held_docs_bytes(&padded(4, 10_000));
    let cap = 5 * foreign;
    let outside = run(&state, json!([lookup.clone(), {"$count": "n"}]), capped(cap)).unwrap();
    assert_eq!(outside["documents"], json!([{"n": 8}]));
    let facet = json!([{"$facet": {"a": [lookup.clone(), {"$count": "n"}]}}]);
    let limits = capped(cap);
    let inside = run(&state, facet.clone(), limits.clone()).unwrap();
    assert_eq!(inside["documents"], json!([{"a": [{"n": 8}]}]));
    assert_eq!(limits.buffer.used(), 0);
}

#[test]
fn a_request_the_deadline_drops_gives_its_bytes_back_to_the_pool() {
    // The request deadline (ADR-266) cuts a request by dropping its future where it waits.
    // Every holder owns a lease, so a dropped future returns what it held to the pool.
    let pool = kimmy_query::budget::MemoryPool::new(1_000_000);
    let limits =
        aggregate::Limits { buffer: BufferBudget::pooled(500_000, &pool), ..Default::default() };
    let runtime = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
    let cut = runtime.block_on(async {
        tokio::time::timeout(std::time::Duration::from_millis(20), async {
            let mut source = limits.buffer.lease("the source read");
            let mut stage = limits.buffer.lease("the output of $addFields (with its input)");
            source.charge(200_000).unwrap();
            stage.charge(100_000).unwrap();
            assert_eq!(pool.used(), 300_000);
            std::future::pending::<()>().await;
        })
        .await
    });
    assert!(cut.is_err(), "the deadline fired");
    assert_eq!(pool.used(), 0);
    assert_eq!(limits.buffer.used(), 0);
}

// ---------------------------------------------------------------------------
// The answer is written once (the review's m2)
// ---------------------------------------------------------------------------

/// Documents of every kind of value the JSON conversion treats apart.
fn mixed(n: i32) -> Vec<Document> {
    (0..n)
        .map(|i| {
            doc! {
                "_id": i,
                "long": i64::MAX - i64::from(i),
                "double": 0.1 + f64::from(i),
                "nan": f64::NAN,
                "date": bson::DateTime::from_millis(1_700_000_000_000 + i64::from(i)),
                "oid": bson::oid::ObjectId::from_bytes([i as u8; 12]),
                "bin": bson::Binary { subtype: bson::spec::BinarySubtype::Generic, bytes: vec![i as u8; 5] },
                "dec": bson::Decimal128::from_bytes([i as u8; 16]),
                "ts": bson::Timestamp { time: 7, increment: i as u32 },
                "text": format!("caf\u{e9} \"quoted\" \\ \n {}", "x".repeat(40)),
                "nested": { "a": [1, 2.5, "three", { "deep": [true, bson::Bson::Null] }], "b": {} },
                "empty": [],
                "re": bson::Regex {
                    pattern: bson::raw::CString::try_from("^a.b$".to_string()).unwrap(),
                    options: bson::raw::CString::try_from("i".to_string()).unwrap(),
                },
            }
        })
        .collect()
}

fn block_on<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(future)
}

#[test]
fn the_body_the_route_sends_is_the_bytes_serde_json_gives_for_the_value() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_with(&dir, mixed(12), vec![]);
    for pipeline in [
        json!([]),
        json!([{"$match": {"_id": {"$lt": 5}}}, {"$project": {"long": 1, "nested": 1}}]),
        json!([{"$match": {"_id": 999}}]),
        json!([{"$count": "n"}]),
        json!([{"$group": {"_id": null, "all": {"$push": "$date"}}}]),
    ] {
        let value = block_on(aggregate(&state, &root(), "app", "orders", &pipeline)).unwrap();
        let (answer, hold) =
            block_on(aggregate_held(&state, &root(), "app", "orders", &pipeline)).unwrap();
        let Answer::Body(body) = answer else { panic!("{pipeline}: documents are a body") };
        assert_eq!(
            String::from_utf8(body.to_vec()).unwrap(),
            serde_json::to_string(&value).unwrap(),
            "{pipeline}"
        );
        // The chunks are the body, in order, none empty and none over 64 KiB, and all but the
        // last full (they are what is handed to hyper as they are).
        let chunks = body.chunks();
        assert_eq!(chunks.concat(), body.to_vec(), "{pipeline}");
        assert_eq!(chunks.iter().map(|c| c.len()).sum::<usize>(), body.len(), "{pipeline}");
        assert!(chunks.iter().all(|c| !c.is_empty()), "{pipeline}");
        for chunk in chunks.iter().take(chunks.len().saturating_sub(1)) {
            assert_eq!(chunk.len(), crate::limits::ANSWER_CHUNK_BYTES, "{pipeline}");
        }
        assert!(chunks.last().is_none_or(|c| c.len() <= crate::limits::ANSWER_CHUNK_BYTES));
        // The hold is the JSON of the documents alone, not the framing around them: the body
        // less `{"documents":[`, a comma between documents and `],"count":N}`.
        let count = value["count"].as_u64().unwrap() as usize;
        let framing = r#"{"documents":["#.len()
            + count.saturating_sub(1)
            + format!(r#"],"count":{count}}}"#).len();
        assert_eq!(hold.bytes(), body.len() - framing, "{pipeline}");
    }
}

#[test]
fn an_index_range_of_which_the_filter_leaves_little_is_read_in_passes_and_not_refused_whole() {
    // 12,000 keys, of which the filter leaves six documents, before a stage that needs its whole
    // input. A limit that all the keys at once would pass takes them a part at a time.
    let dir = tempfile::tempdir().unwrap();
    let state = state_with(&dir, vec![], vec![]);
    let by_t = vec![kimmy_storage::IndexField::ascending("t")];
    state.engine.create_index("app", "orders", by_t, false, None).unwrap();
    let meta = state.engine.get_collection("app", "orders").unwrap();
    let rare = |i: &i32| i % 2_000 == 7;
    let docs = (0..12_000).map(|i| doc! {"_id": i, "t": i, "rare": rare(&i)}).collect();
    state.engine.insert_many(&meta, docs).unwrap();
    let limit = 800_000;
    assert!(12_000 * kimmy_query::budget::held_set_key(5) > limit, "all of them do not fit");
    let few = json!({"$match": {"t": {"$gte": 0}, "rare": true}});
    let pipeline = json!([few, {"$facet": {"ids": [{"$project": {"_id": 1}}]}}]);
    let limits = capped(limit);
    let (answer, stats) =
        block_on(aggregate_run_stats(&state, &root(), "app", "orders", &pipeline, limits.clone()))
            .unwrap();
    let ids: Vec<Value> = (0..12_000).filter(rare).map(|i| json!({ "_id": i })).collect();
    assert_eq!(answer["documents"][0]["ids"], json!(ids), "all, once each and in order");
    let stats = stats.unwrap();
    assert_eq!((stats.index.as_deref(), stats.matched), (Some("t_1"), 6));
    assert!(stats.index_entries > Some(12_000), "in more passes than one");
    assert_eq!(limits.buffer.used(), 0);
}

#[test]
fn a_value_that_is_sent_is_charged_what_it_holds_and_then_what_is_written_from_it() {
    // 20,000 documents of one number each: 10 bytes of JSON or so, and a value of many times
    // that. What the lease holds once the documents are gone is the value, not its JSON.
    let dir = tempfile::tempdir().unwrap();
    let state = state_with(&dir, vec![], vec![]);
    let small: Vec<Document> = (0..20_000).map(|i| doc! {"_id": i}).collect();
    let held = |docs: Vec<Document>, shape: Shape| {
        let limits = capped(64 << 20);
        let (answer, _, hold) =
            conclude(&state, (docs, None), &limits, None, None, shape).unwrap().into_ready();
        (answer.into_value(), hold.unwrap().bytes())
    };
    let (value, sent) = held(small.clone(), Shape::ValueSent(|_| 0));
    let (same, json) = held(small.clone(), Shape::Value);
    assert_eq!(value, same);
    let slot = std::mem::size_of::<Value>();
    assert!(json < 20_000 * 20, "{json}");
    assert!(sent > 20_000 * 3 * slot, "{sent}: a value for the document, one for its field");

    // What the caller writes from each document is charged beside the value, to the byte.
    let (_, written) = held(small, Shape::ValueSent(|doc| 100 + json_len(doc)));
    assert_eq!(written, sent + 20_000 * 100 + json);

    // A text is held once in the value.
    let (_, sent) = held(padded(10, 100_000), Shape::ValueSent(|_| 0));
    let texts = 10 * kimmy_query::budget::held_blob(100_000);
    assert!((texts..texts + 20_000).contains(&sent), "{sent} for {texts}");
}

#[test]
fn an_answer_that_is_sent_is_refused_for_what_would_be_written_from_it() {
    // The value fits a limit that what is written from it does not: refused before the caller
    // has the value to write it from.
    let dir = tempfile::tempdir().unwrap();
    let state = state_with(&dir, padded(10, 1_000), vec![]);
    state.set_aggregate_memory(AggregateMemory::new(200_000, 64 << 20));
    let run = |written: fn(&Value) -> usize| {
        block_on(aggregate_value_held(&state, &root(), "app", "orders", &json!([]), written))
    };
    let (value, lease) = run(|_| 1_000).unwrap();
    assert_eq!(value["count"], 10);
    assert!(lease.unwrap().bytes() > 10 * 2_000);
    let err = run(|_| 20_000).unwrap_err();
    assert_eq!(err.status, axum::http::StatusCode::PAYLOAD_TOO_LARGE, "{}", err.message);
    names(&err, "the answer");
    assert_eq!(state.aggregate_memory().pool().used(), 0);
}

#[test]
fn the_body_is_charged_the_same_bytes_and_refused_at_the_same_one_as_the_value() {
    // Over a sweep of limits around where the answer stops fitting, the body and the value
    // agree on whether it is answered, and when it is not, on every word of the refusal
    // (which includes the total held when it was refused). A state's limits are set once, so
    // each limit is a state of its own.
    let both = |limit: usize| {
        let dir = tempfile::tempdir().unwrap();
        let state = state_with(&dir, mixed(12), vec![]);
        state.set_aggregate_memory(AggregateMemory::new(limit, 64 << 20));
        let pipeline = json!([]);
        let value = block_on(aggregate(&state, &root(), "app", "orders", &pipeline));
        let body = block_on(aggregate_held(&state, &root(), "app", "orders", &pipeline));
        (value, body)
    };
    // Where the answer stops fitting, found by halving.
    let (mut lo, mut hi) = (1_000usize, 1_000_000usize);
    assert!(both(lo).0.is_err() && both(hi).0.is_ok());
    while lo + 1 < hi {
        let mid = lo + (hi - lo) / 2;
        if both(mid).0.is_ok() {
            hi = mid;
        } else {
            lo = mid;
        }
    }
    let (mut refused, mut answered) = (0, 0);
    for limit in (hi - 600..hi + 600).step_by(50) {
        let (value, body) = both(limit);
        match (value, body) {
            (Ok(value), Ok((Answer::Body(body), hold))) => {
                answered += 1;
                assert_eq!(
                    String::from_utf8(body.to_vec()).unwrap(),
                    serde_json::to_string(&value).unwrap()
                );
                drop(hold);
            }
            (Err(a), Err(b)) => {
                refused += 1;
                assert_eq!((a.status, &a.message), (b.status, &b.message), "limit {limit}");
            }
            (a, b) => panic!("limit {limit}: {:?} vs {:?}", a.is_ok(), b.is_ok()),
        }
    }
    assert!(refused > 3 && answered > 3, "the sweep crosses the limit: {refused}/{answered}");
    // And the exact boundary is the same for both: the smallest limit that answers.
    let (value, body) = both(hi);
    assert!(value.is_ok() && body.is_ok());
    let (value, body) = both(hi - 1);
    assert!(value.is_err() && body.is_err());
}

#[test]
fn a_sink_answers_its_counts_as_a_value_and_documents_as_a_body() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_with(&dir, padded(3, 10), vec![]);
    let (answer, _) =
        block_on(aggregate_held(&state, &root(), "app", "orders", &json!([{"$out": "copy"}])))
            .unwrap();
    let Answer::Json(counts) = answer else { panic!("a sink answers a value") };
    assert_eq!(counts["out"]["inserted"], 3);
}

#[test]
fn a_joined_document_is_held_to_the_limit_of_a_document_as_a_whole() {
    // Local documents of 2 KB, each joined to three foreign documents of 1.5 KB: the array
    // is 4.6 KB and fits a 5,000-byte document limit on its own (the array bound is 16 MiB),
    // the document it makes with the local fields is 6.6 KB and does not.
    let dir = tempfile::tempdir().unwrap();
    let state = state_with(&dir, padded(2, 2_000), padded(3, 1_500));
    let limits =
        |max_document_bytes: usize| aggregate::Limits { max_document_bytes, ..Default::default() };
    for pipeline in [
        json!([{"$lookup": {"from": "users", "localField": "k", "foreignField": "k", "as": "u"}}]),
        json!([{"$lookup": {"from": "users", "let": {"k": "$k"},
        "pipeline": [{"$match": {"$expr": {"$eq": ["$k", "$$k"]}}}], "as": "u"}}]),
        json!([{"$graphLookup": {"from": "users", "startWith": "$k", "connectFromField": "k",
        "connectToField": "k", "maxDepth": 0, "as": "u"}}]),
    ] {
        let err = run(&state, pipeline.clone(), limits(5_000)).expect_err("a 6.6 KB document");
        assert_eq!(err.status, axum::http::StatusCode::PAYLOAD_TOO_LARGE, "{pipeline}");
        assert!(
            err.message.contains("the document the stage builds"),
            "{pipeline}: {}",
            err.message
        );
        assert!(err.message.contains("limit"), "{}", err.message);
        // Under a limit the document fits, the same stage answers.
        let ok = run(&state, pipeline.clone(), limits(8_000)).unwrap();
        assert_eq!(ok["count"], 2, "{pipeline}");
        assert_eq!(state.aggregate_memory().pool().used(), 0);
    }
}

/// `n` documents of 400 integer fields: 3.9 KB of BSON and about 92 KB parsed each.
fn wide(n: i32) -> Vec<Document> {
    (0..n)
        .map(|i| {
            let mut d = doc! {"_id": i, "k": 1};
            for f in 0..400 {
                d.insert(format!("f{f}"), f);
            }
            d
        })
        .collect()
}

#[test]
fn the_answer_charges_its_documents_at_the_parsed_estimate_beside_their_json() {
    // 12 documents of 400 integer fields: 47 KB of BSON, 1.1 MB parsed. A limit that holds
    // the source read (at the estimate) and not the answer (the documents again and their
    // JSON) refuses the answer; the BSON bytes of the documents and the JSON together would
    // have fitted a tenth of it.
    let dir = tempfile::tempdir().unwrap();
    let state = state_with(&dir, wide(12), vec![]);
    let parsed = held_docs_bytes(&wide(12));
    let err = refusal(run(&state, json!([]), capped(parsed + 1_000)));
    names(&err, "the answer");
    let ok = run(&state, json!([]), capped(parsed + 500_000)).unwrap();
    assert_eq!(ok["count"], 12);
    // The documents and their JSON (about 53 KB of it) are what the answer holds at its peak.
    let err = refusal(run(&state, json!([]), capped(parsed + 20_000)));
    names(&err, "the answer");
}

#[test]
fn a_lookup_charges_the_attached_documents_at_the_parsed_estimate() {
    // Two local documents each joined to three wide foreign ones (3.9 KB of BSON, 92 KB
    // parsed each): the read holds the three, the output holds two arrays of copies.
    let dir = tempfile::tempdir().unwrap();
    let state = state_with(&dir, padded(2, 10), wide(3));
    let lookup =
        json!([{"$lookup": {"from": "users", "localField": "k", "foreignField": "k", "as": "u"}}]);
    let input = held_docs_bytes(&padded(2, 10));
    let foreign = held_docs_bytes(&wide(3));
    // The input, the foreign documents and one array of copies fit; two arrays do not.
    let err = refusal(run(&state, lookup.clone(), capped(input + foreign + foreign + foreign / 2)));
    names(&err, "the output of $lookup");
    let mut counted = lookup.as_array().unwrap().clone();
    counted.push(json!({"$count": "n"}));
    let ok = run(&state, json!(counted), capped(input + foreign + 2 * foreign + 20_000)).unwrap();
    assert_eq!(ok["documents"], json!([{"n": 2}]));
}

#[test]
fn a_big_answer_is_written_in_full_chunks_that_concatenate_to_the_value() {
    // About 3 MB of JSON: forty-odd chunks of 64 KiB, the last one what is left.
    let dir = tempfile::tempdir().unwrap();
    let state = state_with(&dir, padded(300, 10_000), vec![]);
    let pipeline = json!([]);
    let value = block_on(aggregate(&state, &root(), "app", "orders", &pipeline)).unwrap();
    let (answer, hold) =
        block_on(aggregate_held(&state, &root(), "app", "orders", &pipeline)).unwrap();
    let Answer::Body(body) = answer else { panic!("documents are a body") };
    let expected = serde_json::to_string(&value).unwrap();
    assert!(expected.len() > 40 * crate::limits::ANSWER_CHUNK_BYTES);
    assert_eq!(body.len(), expected.len());
    assert_eq!(String::from_utf8(body.to_vec()).unwrap(), expected);
    let chunks = body.chunks();
    assert_eq!(chunks.len(), expected.len().div_ceil(crate::limits::ANSWER_CHUNK_BYTES));
    for chunk in &chunks[..chunks.len() - 1] {
        assert_eq!(chunk.len(), crate::limits::ANSWER_CHUNK_BYTES);
    }
    assert_eq!(
        chunks.last().unwrap().len(),
        expected.len() - (chunks.len() - 1) * crate::limits::ANSWER_CHUNK_BYTES
    );
    drop(hold);
}

#[test]
fn a_refusal_inside_a_facet_branch_or_a_sub_pipeline_does_not_name_the_answer() {
    let dir = tempfile::tempdir().unwrap();
    // The branch or the sub-pipeline doubles its documents as it streams them to the end of its
    // chain, which holds them, and is refused there. The request's answer is not what is full.
    let state = state_with(&dir, padded(10, 10_000), padded(10, 10_000));
    let small = tempfile::tempdir().unwrap();
    let joined = state_with(&small, padded(1, 100), padded(10, 10_000));
    let double = json!({"$addFields": {"c": "$pad"}});
    let unnamed = |err: &ApiError| {
        assert!(!err.message.contains("the output of the pipeline"), "{}", err.message);
    };

    let facet = json!([{"$facet": {"a": [double.clone()]}}]);
    let err = refusal(run(&state, facet, capped(150_000)));
    names(&err, "the output of a $facet branch is ");
    unnamed(&err);

    let lookup = json!([{"$lookup": {"from": "users", "let": {}, "as": "u",
        "pipeline": [double.clone()]}}]);
    let err = refusal(run(&joined, lookup, capped(300_000)));
    names(&err, "the output of a sub-pipeline is ");
    unnamed(&err);

    let union = json!([{"$unionWith": {"coll": "users", "pipeline": [double.clone()]}}]);
    let err = refusal(run(&joined, union, capped(150_000)));
    names(&err, "the output of a sub-pipeline is ");
    unnamed(&err);

    // The request's own pipeline is still named for the answer it builds.
    let err = refusal(run(&state, json!([double]), capped(150_000)));
    names(&err, "the output of the pipeline is ");
}

#[test]
fn the_answer_takes_over_the_lease_that_charged_the_output() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_with(&dir, vec![], vec![]);
    let docs = padded(5, 1000);
    // The documents and the JSON built from them fit, the documents twice do not: an answer
    // built from the lease that charged the output holds the documents once.
    let docs_bytes = held_docs_bytes(&docs);
    let limits = capped(docs_bytes + docs_bytes * 2 / 3);
    let mut handed = limits.buffer.lease("the output of the pipeline");
    handed.charge_docs(&docs).unwrap();
    let (answer, _, hold) =
        conclude(&state, (docs.clone(), Some(handed)), &limits, None, None, Shape::Value)
            .expect("the output was charged by the lease handed over")
            .into_ready();
    assert_eq!(answer.into_value()["count"], 5);
    let hold = hold.expect("the answer's lease is held until it is sent");
    assert!(hold.bytes() > 0 && limits.buffer.used() == hold.bytes());
    drop(hold);
    assert_eq!(limits.buffer.used(), 0);

    // With no lease the documents are charged now, as `the answer`, and the same limit
    // admits them.
    let (answer, _, hold) =
        conclude(&state, (docs.clone(), None), &limits, None, None, Shape::Value)
            .unwrap()
            .into_ready();
    assert_eq!(answer.into_value()["count"], 5);
    drop(hold);
    assert_eq!(limits.buffer.used(), 0);

    // And past the limit they are refused at the documents, named for the answer.
    let tight = capped(docs_bytes - 1);
    let err = conclude(&state, (docs, None), &tight, None, None, Shape::Value)
        .map(|_| ())
        .expect_err("charged afresh, they pass the limit");
    names(&err, "the answer is ");
    assert_eq!(tight.buffer.used(), 0);
}

/// A lease that did not charge the documents is not one the end of a chain made: the answer
/// would be built uncharged for them.
#[cfg(debug_assertions)]
#[test]
#[should_panic(expected = "a lease handed to the answer must have charged its documents")]
fn the_answer_refuses_a_lease_that_did_not_charge_the_documents() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_with(&dir, vec![], vec![]);
    let limits = capped(1_000_000);
    let empty = limits.buffer.lease("the output of the pipeline");
    let _ = conclude(&state, (padded(5, 1000), Some(empty)), &limits, None, None, Shape::Value);
}
