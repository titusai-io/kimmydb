//! The memory a search takes for the groups of its pattern, measured.
//!
//! To find where the groups are, the engine has two tables with a place for each end of each group
//! in each state of the pattern. A group has states of its own, so they are the square of the
//! groups: a pattern of eight kilobytes with four thousand of them takes a gigabyte, for each thread
//! that searches, whatever the text is.
//!
//! - A pattern that a text is only tested with has no such tables: a filter, `$regexMatch`,
//!   `$jsonSchema`.
//! - Where the groups are asked for, the tables are counted before they are made, in what the
//!   expression has in hand, and are given back after the search.
//!
//! The heap is counted through the global allocator, for the thread that asks alone.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use bson::{Bson, Document, doc};
use kimmy_core::Error;
use kimmy_core::regex::RegexPattern;
use kimmy_query::budget::ExpressionMemory;
use kimmy_query::{aggregate, filter};

struct Counting;

thread_local! {
    static LIVE: Cell<isize> = const { Cell::new(0) };
    static MOST: Cell<isize> = const { Cell::new(0) };
}

fn count(bytes: isize) {
    // Nothing is counted while the thread ends.
    let _ = LIVE.try_with(|live| {
        live.set(live.get() + bytes);
        let _ = MOST.try_with(|most| most.set(most.get().max(live.get())));
    });
}

// SAFETY: every call is forwarded to `System`, unchanged; the counters only
// observe the sizes.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count(layout.size() as isize);
        // SAFETY: the caller's contract for `alloc` is passed on as is.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
        // SAFETY: as above.
        unsafe { System.dealloc(p, layout) };
        count(-(layout.size() as isize));
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

const MIB: isize = 1 << 20;

/// What expressions may hold where a test has them refused.
const MEMORY: usize = 64 << 20;

/// What `work` gives, the most it had on the heap at once and what it left there.
fn measured<T>(work: impl FnOnce() -> T) -> (T, isize, isize) {
    let before = LIVE.get();
    MOST.set(before);
    let out = work();
    (out, MOST.get() - before, LIVE.get() - before)
}

/// A pattern of `n` groups that the engine's quicker ways do not take: it has too many states for
/// one, and more ways through it than the other goes.
fn of_groups(n: usize) -> String {
    format!("{}(?:a|b)*a(?:a|b){{150}}[^ab]", "()".repeat(n))
}

fn text() -> String {
    let mut seed = 7_u64;
    let mut next = || {
        seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        if seed >> 63 == 0 { 'a' } else { 'b' }
    };
    (0..5_000).map(|_| next()).chain(['c']).collect()
}

fn run(stage: Document, doc: &Document) -> kimmy_core::Result<Vec<Document>> {
    let stage = aggregate::parse(&[stage])?.remove(0);
    aggregate::apply(&stage, vec![doc.clone()], &Default::default())
}

#[test]
fn a_pattern_that_is_only_tested_takes_no_memory_for_its_groups() {
    let doc = doc! { "_id": 1, "s": text(), "p": of_groups(3_000) };
    let pattern = of_groups(3_000);
    let filters = [
        doc! { "s": { "$regex": &pattern } },
        doc! { "s": { "$in": [regex(&pattern)] } },
        doc! { "s": { "$not": { "$not": { "$regex": &pattern } } } },
        doc! { "$jsonSchema": { "properties": { "s": { "pattern": &pattern } } } },
        doc! { "$expr": { "$regexMatch": { "input": "$s", "regex": &pattern } } },
        doc! { "$expr": { "$regexMatch": { "input": "$s", "regex": "$p" } } },
    ];
    for f in filters {
        let name: String = format!("{f:?}").chars().take(60).collect();
        let (held, most, _) = measured(|| {
            let f = filter::parse(&f).unwrap();
            filter::matches(&f, &doc).unwrap()
        });
        assert!(held, "{name}");
        // It was half a gigabyte.
        assert!(most < 8 * MIB, "{name}: {most} bytes");
    }
}

fn regex(pattern: &str) -> Bson {
    let pattern = pattern.try_into().unwrap();
    Bson::RegularExpression(bson::Regex { pattern, options: "".try_into().unwrap() })
}

/// The tables are what [`RegexPattern::search_bytes`] says, and they are gone after the search,
/// though the thread keeps the last pattern it computed.
#[test]
fn the_tables_for_the_groups_are_counted_and_given_back() {
    let doc = doc! { "_id": 1, "s": text(), "p": of_groups(500) };
    let counted = RegexPattern::with_groups(&of_groups(500), "").unwrap().search_bytes() as isize;
    assert!(counted > 16 * MIB, "{counted}");
    for (op, regex) in [("$regexFind", "$p"), ("$regexFindAll", "$p")] {
        let stage = doc! { "$project": { "r": { op: { "input": "$s", "regex": regex } } } };
        let (out, most, left) = measured(|| run(stage, &doc).unwrap());
        assert!(!matches!(out[0].get("r"), None | Some(Bson::Null)), "{op}");
        assert!((counted..counted + 6 * MIB).contains(&most), "{op}: {most} of {counted}");
        assert!(left < 6 * MIB, "{op} left {left}");
    }
}

fn too_much_in_hand(refused: &Error) -> bool {
    matches!(refused, Error::ValueTooLarge { what: "the values in hand", max: MEMORY, .. })
}

/// Refused for what it would take, before it takes it.
#[test]
fn more_groups_than_there_is_memory_for_are_refused_before_the_search() {
    let doc = doc! { "_id": 1, "s": text() };
    let memory = ExpressionMemory::new(MEMORY);
    let _memory = memory.scope();
    for op in ["$regexFind", "$regexFindAll"] {
        let find = doc! { op: { "input": "$s", "regex": of_groups(4_000) } };
        let (refused, most, _) = measured(|| run(doc! { "$project": { "r": find } }, &doc));
        let refused = refused.unwrap_err();
        assert!(too_much_in_hand(&refused), "{op}: {refused:?}");
        assert!(most < 8 * MIB, "{op}: {most} bytes");
    }
}

/// Each group can match all of the text, and each is a copy of it in the answer.
#[test]
fn what_a_find_answers_is_counted_before_it_is_copied() {
    let text = "a".repeat(1 << 20);
    let doc = doc! { "_id": 1, "s": text };
    let memory = ExpressionMemory::new(MEMORY);
    let _memory = memory.scope();
    let nested = |n: usize| format!("{}a*{}", "(".repeat(n), ")".repeat(n));
    let find = |n: usize| {
        let find = doc! { "$size": { "$ifNull": [
        { "$getField": { "field": "captures",
            "input": { "$regexFind": { "input": "$s", "regex": nested(n) } } } }, []] } };
        measured(|| run(doc! { "$project": { "r": find } }, &doc))
    };
    let (out, ..) = find(10);
    assert_eq!(out.unwrap()[0].get_i32("r").unwrap(), 10);
    let (refused, most, _) = find(80);
    let refused = refused.unwrap_err();
    assert!(too_much_in_hand(&refused), "{refused:?}");
    assert!(most < 16 * MIB, "{most} bytes");
}
