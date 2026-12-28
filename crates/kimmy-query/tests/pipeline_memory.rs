//! What a pipeline really holds, measured with a counting allocator, against the memory budget it
//! is given (ADR-315).
//!
//! No count of documents bounds a pipeline: the budget is what does. So for each kind of stage
//! that holds something, a pipeline is fed more small documents than its budget can hold (or
//! asked to make them), and must
//!
//! - end with the refusal of the budget, and not go on until something else ends it, and
//! - never have held more than [`TIMES`] the budget in real memory, on the way there or as it
//!   ends.
//!
//! Small documents are the shapes that a budget which counts only the contents of documents
//! misses: a list of positions, a column of empty slots, a key per document. A thing a stage
//! holds that is not charged shows here as a peak that is many times the budget.
//!
//! One test function, so nothing else allocates while a pipeline is measured.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicIsize, Ordering};
use std::time::{Duration, Instant};

use bson::{Document, doc};
use kimmy_core::Error;
use kimmy_query::aggregate::{self, Limits, Stage};
use kimmy_query::budget::{BufferBudget, Lease};
use kimmy_query::pipeline::{self, Flow};

struct Counting;

static LIVE: AtomicIsize = AtomicIsize::new(0);
static PEAK: AtomicIsize = AtomicIsize::new(0);

fn grew(by: isize) {
    let now = LIVE.fetch_add(by, Ordering::Relaxed) + by;
    PEAK.fetch_max(now, Ordering::Relaxed);
}

fn block(ptr: *mut u8) -> isize {
    // SAFETY: `ptr` came from the system allocator and is live.
    (unsafe { libc::malloc_usable_size(ptr.cast()) } + 8) as isize
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            grew(block(ptr));
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(block(ptr), Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) };
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            grew(block(ptr));
        }
        ptr
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let before = block(ptr);
        let new = unsafe { System.realloc(ptr, layout, new_size) };
        if !new.is_null() {
            grew(block(new) - before);
        }
        new
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

/// The budget each pipeline is given.
const BUDGET: usize = 24 * 1024 * 1024;

/// The most real memory a pipeline may take, in budgets. The budget is an estimate of what is
/// held; a list that grows holds its old block and its new one while it moves, and a sort its
/// input and its output, which is what the factor leaves room for.
const TIMES: f64 = 2.5;

/// The documents a source gives before it is found to be endless: many times what [`BUDGET`] holds
/// of the smallest document there is.
const ENDLESS: usize = 1_500_000;

struct Case {
    name: &'static str,
    /// The documents of the source, one for each index.
    source: fn(usize) -> Document,
    /// How many of them.
    count: usize,
    pipeline: Vec<Document>,
}

fn tiny(i: usize) -> Document {
    doc! {"_id": i as i64}
}

fn empty(_: usize) -> Document {
    Document::new()
}

fn stage(pipeline: impl IntoIterator<Item = Document>) -> Vec<Document> {
    pipeline.into_iter().collect()
}

struct Outcome {
    ended: Result<usize, Error>,
    held: isize,
    took: Duration,
    pushed: usize,
}

fn run(case: &Case) -> Outcome {
    let stages: Vec<Stage> = aggregate::parse(&case.pipeline)
        .unwrap_or_else(|e| panic!("{}: the pipeline does not parse: {e}", case.name));
    let limits = Limits { buffer: BufferBudget::new(BUDGET), ..Default::default() };
    let runner = |stage: &Stage, input: Vec<Document>, arrived: Option<Lease>| {
        aggregate::apply_charged(stage, input, &limits, &[], arrived)
    };
    let before = LIVE.load(Ordering::Relaxed);
    PEAK.store(before, Ordering::Relaxed);
    let started = Instant::now();
    let mut pushed = 0;
    let ended = (|| {
        let mut chain = pipeline::build(&stages, &runner, &limits, &[]);
        for i in 0..case.count {
            pushed = i;
            if chain.push((case.source)(i))? == Flow::Done {
                break;
            }
        }
        chain.finish().map(|out| out.len())
    })();
    let held = PEAK.load(Ordering::Relaxed) - before;
    Outcome { ended, held, took: started.elapsed(), pushed }
}

fn cases() -> Vec<Case> {
    let case = |name, source: fn(usize) -> Document, count, pipeline: Vec<Document>| Case {
        name,
        source,
        count,
        pipeline,
    };
    vec![
        case("the answer", tiny, ENDLESS, vec![]),
        case("the answer, of empty documents", empty, ENDLESS, vec![]),
        case("$project", tiny, ENDLESS, stage([doc! {"$project": {"_id": 0, "x": 1}}])),
        case("$sort", tiny, ENDLESS, stage([doc! {"$sort": {"_id": -1}}])),
        case("$sort of empty documents", empty, ENDLESS, stage([doc! {"$sort": {"a": 1, "b": 1}}])),
        case(
            "$sort and $limit",
            |i| tiny(ENDLESS - i),
            ENDLESS,
            stage([doc! {"$sort": {"_id": 1}}, doc! {"$limit": 100_000_000}]),
        ),
        case("$sample", empty, ENDLESS, stage([doc! {"$sample": {"size": 100_000_000}}])),
        case("$group by _id", tiny, ENDLESS, stage([doc! {"$group": {"_id": "$_id"}}])),
        case(
            "$group by _id, every small accumulator",
            tiny,
            ENDLESS,
            stage([doc! {"$group": {
                "_id": "$_id", "a": {"$sum": "$_id"}, "b": {"$avg": "$_id"}, "c": {"$min": "$_id"},
                "d": {"$max": "$_id"}, "e": {"$stdDevPop": "$_id"}, "f": {"$first": "$_id"},
                "g": {"$last": "$_id"}, "h": {"$count": {}},
            }}]),
        ),
        case(
            "$group by _id, sums of decimals",
            |i| doc! {"_id": i as i64, "d": bson::Decimal128::from_bytes([3; 16])},
            ENDLESS,
            stage([doc! {"$group": {
                "_id": "$_id", "a": {"$sum": "$d"}, "b": {"$avg": "$d"}, "c": {"$sum": 1.5},
            }}]),
        ),
        case(
            "$group by _id, every accumulator that keeps values",
            tiny,
            ENDLESS,
            stage([doc! {"$group": {
                "_id": "$_id", "a": {"$push": "$_id"}, "b": {"$addToSet": "$_id"},
                "c": {"$mergeObjects": "$$ROOT"}, "d": {"$firstN": {"input": "$_id", "n": 3}},
                "e": {"$lastN": {"input": "$_id", "n": 3}}, "f": {"$maxN": {"input": "$_id", "n": 3}},
                "g": {"$topN": {"output": "$_id", "sortBy": {"_id": 1}, "n": 3}},
            }}]),
        ),
        case("$sortByCount", tiny, ENDLESS, stage([doc! {"$sortByCount": "$_id"}])),
        case(
            "$bucketAuto, a bucket each",
            tiny,
            ENDLESS,
            stage([doc! {"$bucketAuto": {"groupBy": "$_id", "buckets": 100_000_000}}]),
        ),
        case(
            "$bucketAuto, one bucket",
            tiny,
            15_000,
            stage([doc! {"$bucketAuto": {
                "groupBy": "$_id", "buckets": 1, "output": {"all": {"$push": "$$ROOT"}},
            }}]),
        ),
        case(
            "$facet, eight branches of the input",
            empty,
            60_000,
            stage([doc! {"$facet": {
                "a": [{"$skip": 0}], "b": [{"$skip": 0}], "c": [{"$skip": 0}], "d": [{"$skip": 0}],
                "e": [{"$skip": 0}], "f": [{"$skip": 0}], "g": [{"$skip": 0}], "h": [{"$skip": 0}],
            }}]),
        ),
        case(
            "$unwind and $sort",
            |_| doc! {"a": vec![1; 1000]},
            ENDLESS,
            stage([doc! {"$unwind": "$a"}, doc! {"$sort": {"a": 1}}]),
        ),
        case(
            "$unwind of $unwind, held",
            |_| doc! {"a": vec![1; 2000], "b": vec![1; 2000]},
            ENDLESS,
            stage([doc! {"$unwind": "$a"}, doc! {"$unwind": "$b"}, doc! {"$sort": {"a": 1}}]),
        ),
        case(
            "$densify of two documents to a billion",
            |i| doc! {"x": (i * 1_000_000_000) as i64},
            2,
            stage([doc! {"$densify": {"field": "x", "range": {"step": 1, "bounds": "full"}}}]),
        ),
        case(
            "$densify, a partition each",
            |i| doc! {"p": i as i64, "x": 0},
            6_000,
            stage([doc! {"$densify": {
                "field": "x", "partitionByFields": ["p"], "range": {"step": 1, "bounds": [0, 10]},
            }}]),
        ),
        case(
            "$densify that adds nothing",
            |i| doc! {"x": i as i64},
            ENDLESS,
            stage([doc! {"$densify": {"field": "x", "range": {"step": 1, "bounds": "full"}}}]),
        ),
        case(
            "$densify, a partition each and nothing to add",
            |i| doc! {"p": i as i64, "x": 0},
            16_000,
            stage([doc! {"$densify": {
                "field": "x", "partitionByFields": ["p"], "range": {"step": 1, "bounds": "partition"},
            }}]),
        ),
        case(
            "$fill",
            empty,
            200_000,
            stage([doc! {"$fill": {"sortBy": {"t": 1}, "output": {
                "a": {"value": 1}, "b": {"value": 2}, "c": {"value": 3}, "d": {"value": 4},
            }}}]),
        ),
        case(
            "$fill, a partition each",
            tiny,
            12_000,
            stage([doc! {"$fill": {
                "partitionByFields": ["_id"], "sortBy": {"t": 1},
                "output": {"a": {"method": "locf"}},
            }}]),
        ),
        case(
            "a wide document through the stages that stream",
            tiny,
            1,
            stage([
                doc! {"$project": {"a": {"$range": [0, 100_000]}, "b": {"$range": [0, 100_000]}}},
                doc! {"$addFields": {"z": 1}},
                doc! {"$addFields": {"y": 1}},
                doc! {"$project": {"n": {"$size": "$a"}}},
            ]),
        ),
        case(
            "$redact after a stage that blocks",
            tiny,
            ENDLESS,
            stage([doc! {"$redact": "$$KEEP"}, doc! {"$sort": {"_id": 1}}]),
        ),
    ]
}

#[test]
fn no_stage_holds_many_times_the_memory_it_is_given() {
    let only = std::env::var("CASE").ok();
    let mut wrong = Vec::new();
    for case in cases() {
        if only.as_ref().is_some_and(|only| !case.name.contains(only.as_str())) {
            continue;
        }
        let outcome = run(&case);
        let times = outcome.held as f64 / BUDGET as f64;
        let ended = match &outcome.ended {
            Ok(n) => format!("answered {n} documents"),
            Err(e) => e.to_string().chars().take(110).collect(),
        };
        println!(
            "{:<60} {times:6.2} x {:>8} docs {:>7} ms  {ended}",
            case.name,
            outcome.pushed + 1,
            outcome.took.as_millis()
        );
        if times > TIMES {
            wrong.push(format!("{}: held {times:.2} times its budget ({ended})", case.name));
        }
        // What `$densify` would make is charged before the first of it is made.
        if case.name.contains("to a billion") && times > 0.1 {
            wrong.push(format!("{}: held {times:.2} times its budget", case.name));
        }
        let must_be = case.count == ENDLESS || case.name.starts_with("a wide document");
        if must_be && !matches!(outcome.ended, Err(Error::ValueTooLarge { .. })) {
            wrong.push(format!("{}: was not refused ({ended})", case.name));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}
