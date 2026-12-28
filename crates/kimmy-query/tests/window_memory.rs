//! What `$setWindowFields` and `$fill` really hold, measured with a counting allocator, against
//! the memory budget they are given (ADR-314).
//!
//! The columns, lists and tables of a window are as long as its input, whatever the documents
//! hold, so for many small documents they are most of what the stage takes. Each case is fed small
//! documents and must never have held more than [`TIMES`] its budget in real memory, whether it
//! is answered or refused. A list that is not charged shows here as a peak of many times the
//! budget.
//!
//! One test function, so nothing else allocates while a stage is measured.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicIsize, Ordering};

use bson::{Bson, Document, doc};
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
/// held, and a list that grows holds its old block and its new one while it moves, which is what
/// the factor leaves room for.
const TIMES: f64 = 1.5;

/// The documents of a case: as many as a pipeline may be given.
const DOCS: usize = 100_000;

struct Case {
    name: String,
    /// The documents of the source, one for each index.
    source: fn(usize) -> Document,
    count: usize,
    stage: Document,
}

fn tiny(i: usize) -> Document {
    doc! {"_id": i as i64}
}

fn empty(_: usize) -> Document {
    Document::new()
}

/// A document of a date, which the last to come is the first of.
fn dated(i: usize) -> Document {
    doc! {"t": bson::DateTime::from_millis((DOCS - i) as i64 * 1000)}
}

fn run(case: &Case) -> (Result<usize, Error>, isize) {
    let stages: Vec<Stage> = aggregate::parse(std::slice::from_ref(&case.stage))
        .unwrap_or_else(|e| panic!("{}: the pipeline does not parse: {e}", case.name));
    let limits = Limits { buffer: BufferBudget::new(BUDGET), ..Default::default() };
    let runner = |stage: &Stage, input: Vec<Document>, arrived: Option<Lease>| {
        aggregate::apply_charged(stage, input, &limits, &[], arrived)
    };
    let before = LIVE.load(Ordering::Relaxed);
    PEAK.store(before, Ordering::Relaxed);
    let ended = (|| {
        let mut chain = pipeline::build(&stages, &runner, &limits, &[]);
        for i in 0..case.count {
            if chain.push((case.source)(i))? == Flow::Done {
                break;
            }
        }
        chain.finish().map(|out| out.len())
    })();
    let held = PEAK.load(Ordering::Relaxed) - before;
    assert_eq!(limits.buffer.used(), 0, "{}: what was charged is given back", case.name);
    (ended, held)
}

fn cases() -> Vec<Case> {
    let mut cases = Vec::new();
    let mut case = |name: &str, source: fn(usize) -> Document, count: usize, stage: Document| {
        cases.push(Case { name: name.to_string(), source, count, stage });
    };
    case(
        "$fill of values",
        empty,
        DOCS,
        doc! {"$fill": {"sortBy": {"t": 1}, "output": {
            "a": {"value": 1}, "b": {"value": 2}, "c": {"value": 3}, "d": {"value": 4},
        }}},
    );
    let lines = |method: &str| {
        let output: Document =
            (0..8).map(|i| (format!("f{i}"), Bson::from(doc! {"method": method}))).collect();
        doc! {"$fill": {"sortBy": {"_id": 1}, "output": output}}
    };
    case("$fill, the last value", tiny, 40_000, lines("locf"));
    case("$fill, a line", tiny, 40_000, lines("linear"));
    case(
        "$fill, a partition each",
        tiny,
        DOCS,
        doc! {"$fill": {
            "partitionByFields": ["_id"], "sortBy": {"t": 1}, "output": {"a": {"method": "locf"}},
        }},
    );
    case(
        "$setWindowFields, a partition each",
        empty,
        DOCS,
        doc! {"$setWindowFields": {
            "partitionBy": {"$rand": {}}, "sortBy": {"_id": 1}, "output": {"r": {"$rank": {}}},
        }},
    );
    let keys: Document = (0..32).map(|i| (format!("k{i}"), Bson::from(1))).collect();
    case(
        "$setWindowFields, keys to sort by that no document has",
        empty,
        DOCS,
        doc! {"$setWindowFields": {"sortBy": keys, "output": {"n": {"$push": "$none"}}}},
    );
    let ranks: Document = (0..16)
        .map(|i| {
            let op = ["$documentNumber", "$rank", "$denseRank"][i % 3];
            (format!("f{i}"), Bson::from(doc! {op: {}}))
        })
        .collect();
    case(
        "$setWindowFields, ranks",
        empty,
        DOCS,
        doc! {"$setWindowFields": {"sortBy": {"t": 1}, "output": ranks}},
    );
    // Outputs that leave their field out, so that the column is all there is of them.
    let gone: Document = (0..16)
        .map(|i| {
            let expr = "$none";
            let of = match i % 3 {
                0 => doc! {"$shift": {"output": expr, "by": 0}},
                1 => doc! {"$first": expr, "window": {"documents": [-1, "current"]}},
                _ => doc! {"$last": expr, "window": {"documents": [-1, "current"]}},
            };
            (format!("f{i}"), Bson::from(of))
        })
        .collect();
    case(
        "$setWindowFields, columns of values that are missing",
        empty,
        // Few enough that their sort keys fit.
        40_000,
        doc! {"$setWindowFields": {"sortBy": {"t": 1}, "output": gone}},
    );
    case(
        "$setWindowFields, an area over dates",
        dated,
        40_000,
        doc! {"$setWindowFields": {"sortBy": {"t": 1}, "output": {
            "a": {"$integral": {"input": 1, "unit": "second"},
                  "window": {"range": [-10, "current"], "unit": "second"}},
            "b": {"$derivative": {"input": 1, "unit": "second"},
                  "window": {"range": [-10, "current"], "unit": "second"}},
        }}},
    );
    // Values that no document holds, of 1 KiB each and one for each document, so that no two are
    // one member of a set.
    let value = || {
        let mut parts: Vec<Bson> = (0..64).map(|_| Bson::from("0123456789abcdef")).collect();
        parts.push(Bson::from(doc! {"$toString": "$_id"}));
        doc! {"$concat": parts}
    };
    let whole = || doc! {"documents": ["unbounded", "unbounded"]};
    let sliding = || doc! {"documents": [-40_000, 40_000]};
    let window = |of: Document| {
        doc! {"$setWindowFields": {"sortBy": {"_id": 1}, "output": {"o": of}}}
    };
    for op in ["$push", "$addToSet", "$min", "$max", "$first", "$last", "$sum", "$stdDevPop"] {
        for (bounds, spec) in [("whole", whole()), ("sliding", sliding())] {
            // An array of all that is in the window, for each document.
            let count = if spec == sliding() && ["$push", "$addToSet"].contains(&op) {
                20_000
            } else {
                60_000
            };
            let of = doc! {op: value(), "window": spec};
            case(&format!("window {op}, {bounds}"), tiny, count, window(of));
        }
    }
    for op in ["$firstN", "$lastN", "$maxN", "$minN"] {
        let of = doc! {op: {"input": value(), "n": 2}, "window": sliding()};
        case(&format!("window {op}"), tiny, 60_000, window(of));
    }
    for op in ["$topN", "$bottomN"] {
        let of = doc! {
            op: {"output": value(), "sortBy": {"_id": 1}, "n": 2}, "window": sliding(),
        };
        case(&format!("window {op}"), tiny, 60_000, window(of));
    }
    cases
}

#[test]
fn a_window_holds_no_more_memory_than_it_is_given() {
    let only = std::env::var("CASE").ok();
    let mut wrong = Vec::new();
    for case in cases() {
        if only.as_ref().is_some_and(|only| !case.name.contains(only.as_str())) {
            continue;
        }
        let (ended, held) = run(&case);
        let times = held as f64 / BUDGET as f64;
        let ended: String = match &ended {
            Ok(n) => format!("answered {n} documents"),
            Err(Error::ValueTooLarge { .. }) => "refused for its memory".to_string(),
            Err(e) => panic!("{}: {e}", case.name),
        };
        println!("{:<60} {times:6.2} times its budget, {ended}", case.name);
        if times > TIMES {
            wrong.push(format!("{}: held {times:.2} times its budget ({ended})", case.name));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}
