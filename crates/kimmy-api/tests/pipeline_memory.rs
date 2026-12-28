//! What the stages that read another collection really hold, measured with a counting allocator,
//! against the memory budget the request is given (ADR-315).
//!
//! The counterpart of `kimmy-query`'s `pipeline_memory.rs`, for `$lookup`, `$graphLookup`,
//! `$unionWith` and what is run around them. Nothing bounds the documents a join reads, files or
//! attaches but that budget, so each case is a join of small documents that would hold many times
//! the budget, and must be refused by it without having held more than [`TIMES`] of it.
//!
//! One test function, so nothing else allocates while a pipeline is measured.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicIsize, Ordering};
use std::time::Instant;

use bson::{Bson, Document, doc};
use kimmy_api::exec;
use kimmy_api::state::Auth;
use kimmy_query::aggregate::Limits;
use kimmy_query::budget::BufferBudget;
use kimmy_storage::Engine;
use serde_json::{Value, json};

struct Counting;

static LIVE: AtomicIsize = AtomicIsize::new(0);
static PEAK: AtomicIsize = AtomicIsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            // What a block takes beside its contents: a small one is a multiple of 16 bytes.
            let size = (layout.size().next_multiple_of(16) + 8) as isize;
            let now = LIVE.fetch_add(size, Ordering::Relaxed) + size;
            PEAK.fetch_max(now, Ordering::Relaxed);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        LIVE.fetch_sub((layout.size().next_multiple_of(16) + 8) as isize, Ordering::Relaxed);
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

/// The budget each pipeline is given.
const BUDGET: usize = 8 * 1024 * 1024;

/// The most real memory a pipeline may take, in budgets.
const TIMES: f64 = 2.5;

/// Documents of the large collection, and elements of the large array.
const MANY: i64 = 60_000;

/// Documents of the collections whose join with each other is their product.
const SOME: i64 = 2_000;

fn fixture(dir: &tempfile::TempDir) -> kimmy_api::SharedState {
    // A small page cache, since it is the node's and is counted with everything else.
    let engine =
        Engine::open_with_cache(&dir.path().join("kimmy.redb"), Some(1024 * 1024)).unwrap();
    let tokens =
        kimmy_auth::TokenIssuer::new("an-adequately-long-test-secret-for-hs256", 3600).unwrap();
    let state = kimmy_api::state(
        std::sync::Arc::new(engine),
        tokens,
        false,
        kimmy_api::RateLimits::disabled(),
    )
    .unwrap();
    let fill = |name: &str, docs: &mut dyn Iterator<Item = Document>| {
        state.engine.create_collection("app", name).unwrap();
        let meta = state.engine.get_collection("app", name).unwrap();
        loop {
            let batch: Vec<Document> = docs.take(5_000).collect();
            if batch.is_empty() {
                break;
            }
            state.engine.insert_many(&meta, batch).unwrap();
        }
    };
    fill("many", &mut (0..MANY).map(|i| doc! {"_id": i}));
    fill("some", &mut (0..SOME).map(|i| doc! {"_id": i, "k": 1, "next": i + 1}));
    let all: Vec<Bson> = (0..MANY).map(Bson::Int64).collect();
    let some = all[..SOME as usize].to_vec();
    fill("wide", &mut std::iter::once(doc! {"_id": 1, "ks": all}));
    fill("broad", &mut std::iter::once(doc! {"_id": 1, "ks": some}));
    state
}

struct Outcome {
    ended: Result<usize, String>,
    held: isize,
    ms: u128,
}

fn run(state: &kimmy_api::SharedState, coll: &str, pipeline: &Value) -> Outcome {
    let limits = Limits { buffer: BufferBudget::new(BUDGET), ..Default::default() };
    let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let auth = Auth(kimmy_auth::Principal::insecure_root());
    let before = LIVE.load(Ordering::Relaxed);
    PEAK.store(before, Ordering::Relaxed);
    let started = Instant::now();
    let ended = runtime
        .block_on(exec::aggregate_with_limits(state, &auth, "app", coll, pipeline, limits))
        .map(|answer| answer["documents"].as_array().unwrap().len())
        .map_err(|e| e.message);
    let held = PEAK.load(Ordering::Relaxed) - before;
    Outcome { ended, held, ms: started.elapsed().as_millis() }
}

/// `(name, collection, pipeline, what must be refused, if anything)`.
fn cases() -> Vec<(&'static str, &'static str, Value, Option<&'static str>)> {
    let lookup = |from: &str, local: &str, foreign: &str| json!({"$lookup": {"from": from, "localField": local, "foreignField": foreign, "as": "got"}});
    let walk = |from: &str, start: &str, to: &str, connect: &str, depth: usize| {
        json!({"$graphLookup": {
            "from": from, "startWith": start, "connectFromField": to, "connectToField": connect,
            "as": "got", "maxDepth": depth,
        }})
    };
    vec![
        ("the source read", "many", json!([{"$sort": {"x": 1}}]), Some("the source read")),
        (
            "the answer",
            "many",
            json!([{"$project": {"_id": 1}}]),
            Some("the output of the pipeline"),
        ),
        (
            "$lookup, all with all",
            "some",
            json!([lookup("some", "k", "k")]),
            Some("the output of $lookup"),
        ),
        (
            "$lookup, the wanted keys",
            "wide",
            json!([lookup("many", "ks", "_id")]),
            Some("the keys $lookup joins on"),
        ),
        (
            "$lookup, a document under many keys",
            "some",
            json!([lookup("broad", "_id", "ks")]),
            Some("the output of $lookup"),
        ),
        (
            "$lookup, the foreign documents",
            "many",
            json!([lookup("many", "_id", "_id")]),
            Some("the source read"),
        ),
        (
            "$lookup, nothing joined",
            "many",
            json!([
                {"$limit": 10_000}, lookup("some", "none", "none"), {"$count": "n"}
            ]),
            None,
        ),
        (
            "$lookup with a pipeline, all with all",
            "some",
            json!([
                {"$lookup": {"from": "some", "pipeline": [], "as": "got"}},
            ]),
            Some("the output of $lookup"),
        ),
        (
            "$lookup with a pipeline, a join of all with all",
            "some",
            json!([
                {"$lookup": {"from": "some", "let": {"k": "$k"}, "as": "got", "pipeline": [
                    {"$match": {"$expr": {"$eq": ["$k", "$$k"]}}},
                ]}},
            ]),
            Some("the output of $lookup"),
        ),
        (
            "$lookup with a pipeline, the table of the join",
            "some",
            json!([
                {"$lookup": {"from": "many", "let": {"k": "$_id"}, "as": "got", "pipeline": [
                    {"$match": {"$expr": {"$eq": ["$_id", "$$k"]}}},
                ]}},
            ]),
            Some("the foreign documents $lookup holds"),
        ),
        (
            "$lookup with a pipeline that makes documents",
            "some",
            json!([
                {"$lookup": {"from": "wide", "as": "got", "pipeline": [
                    {"$unwind": "$ks"}, {"$unwind": "$ks"}, {"$sort": {"ks": 1}},
                ]}},
            ]),
            Some("the foreign documents $lookup holds"),
        ),
        (
            "$lookup within $facet",
            "some",
            json!([
                {"$facet": {"a": [lookup("some", "k", "k")], "b": [lookup("some", "k", "k")]}},
            ]),
            Some("the output of $lookup"),
        ),
        (
            "$graphLookup, all from all",
            "some",
            json!([walk("some", "$k", "k", "k", 0)]),
            Some("the output of $graphLookup"),
        ),
        (
            "$graphLookup, a long chain from each",
            "some",
            json!([walk("some", "$_id", "next", "_id", 1_000),]),
            Some("the output of $graphLookup"),
        ),
        (
            "$graphLookup, many starts",
            "wide",
            json!([walk("many", "$ks", "x", "_id", 1)]),
            Some("the foreign documents $graphLookup holds"),
        ),
        (
            "$graphLookup, a document under many keys",
            "wide",
            json!([walk("wide", "$_id", "ks", "ks", 2),]),
            Some("the foreign documents $graphLookup holds"),
        ),
        (
            "$unionWith",
            "some",
            json!([{"$unionWith": "many"}, {"$sort": {"_id": 1}}]),
            Some("the foreign documents $unionWith reads"),
        ),
        (
            "$unionWith of what a sub-pipeline makes",
            "some",
            json!([
                {"$limit": 1},
                {"$unionWith": {"coll": "some", "pipeline": [
                    {"$limit": 1}, {"$set": {"x": {"$range": [0, 1_000]}, "y": {"$range": [0, 1_000]}}},
                    {"$unwind": "$x"}, {"$unwind": "$y"},
                ]}},
            ]),
            Some("the output of a sub-pipeline"),
        ),
    ]
}

#[test]
fn no_join_holds_many_times_the_memory_it_is_given() {
    let dir = tempfile::tempdir().unwrap();
    let state = fixture(&dir);
    // Fill the page cache, and whatever else is made once.
    for coll in ["many", "some", "wide"] {
        run(&state, coll, &json!([{"$count": "n"}])).ended.unwrap();
    }
    let only = std::env::var("CASE").ok();
    let mut wrong = Vec::new();
    for (name, coll, pipeline, refused) in cases() {
        if only.as_ref().is_some_and(|only| !name.contains(only.as_str())) {
            continue;
        }
        let outcome = run(&state, coll, &pipeline);
        let times = outcome.held as f64 / BUDGET as f64;
        let ended = match &outcome.ended {
            Ok(n) => format!("answered {n} documents"),
            Err(message) => message.chars().take(110).collect(),
        };
        println!("{name:<52} {times:6.2} x {:>7} ms  {ended}", outcome.ms);
        if times > TIMES {
            wrong.push(format!("{name}: held {times:.2} times its budget ({ended})"));
        }
        let as_wanted = match (refused, &outcome.ended) {
            (None, Ok(_)) => true,
            (Some(what), Err(m)) => {
                m.starts_with(what) && m.contains("aggregate.memory_limit_bytes")
            }
            _ => false,
        };
        if !as_wanted {
            wrong.push(format!("{name}: {ended}, where the refusal is of {refused:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}
