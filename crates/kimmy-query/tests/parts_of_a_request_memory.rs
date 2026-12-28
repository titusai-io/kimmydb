//! The memory a request takes to be parsed and planned, measured: it goes with what the request
//! holds, and not with one part of it times another (ADR-320).
//!
//! - One condition inside another (`$not`, `$elemMatch`, `$all`), and one pipeline inside another
//!   (`$lookup`, `$unionWith`, `$facet`): the innermost list is not copied at each level.
//! - `arrayFilters`: a filter is held once, however many paths name it.
//! - A `$in` behind an equality: the equality's value is held once, however many values are listed.
//!
//! The heap is counted through the global allocator, for the thread that asks alone.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use bson::{Bson, Document, doc};
use kimmy_core::{IndexField, IndexMeta};
use kimmy_query::{aggregate, filter, plan, update};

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

/// The most `work` had on the heap at once, what it gives included.
fn most<T>(work: impl FnOnce() -> T) -> isize {
    let before = LIVE.get();
    MOST.set(before);
    let out = work();
    let most = MOST.get() - before;
    drop(out);
    most
}

/// `n` numbers, to be a list in a request.
fn numbers(n: i32) -> Bson {
    Bson::Array((0..n).map(Bson::Int32).collect())
}

const VALUES: i32 = 5_000;

/// What `parse` has at once for `levels` conditions or pipelines one inside the other is what it
/// has for one of them: the levels themselves are a few bytes each beside the innermost list.
fn is_the_same_at_every_depth(
    name: &str,
    levels: usize,
    wrap: impl Fn(Document) -> Document,
    innermost: Document,
    parse: impl Fn(&Document),
) {
    let of = |levels: usize| {
        let request = (0..levels).fold(innermost.clone(), |inner, _| wrap(inner));
        most(|| parse(&request))
    };
    let (one, many) = (of(1), of(levels));
    let list = VALUES as isize * size_of::<Bson>() as isize;
    assert!(one >= list, "{name}: the list is held at least once: {one} bytes");
    assert!(
        many < one + list,
        "{name}: {levels} levels take {many} bytes where one takes {one}, and the list is {list}"
    );
}

#[test]
fn a_condition_inside_others_is_not_copied_at_each_level() {
    let listed = doc! { "$in": numbers(VALUES) };
    let parse = |condition: &Document| {
        filter::parse(&doc! { "a": condition.clone() }).unwrap();
    };
    // `parse` holds the request a second time, at every depth alike.
    let not = |inner: Document| doc! { "$not": inner };
    is_the_same_at_every_depth("$not", 60, not, listed.clone(), parse);
    let element = |inner: Document| doc! { "$elemMatch": inner };
    is_the_same_at_every_depth("$elemMatch", 60, element, listed.clone(), parse);
    let all = |inner: Document| doc! { "$all": [{ "$elemMatch": inner }] };
    is_the_same_at_every_depth("$all", 30, all, listed.clone(), parse);

    // The same filter through the stage that has one of its own.
    is_the_same_at_every_depth("$graphLookup", 60, not, listed, |condition| {
        let stage = doc! { "$graphLookup": {
            "from": "c", "startWith": "$a", "connectFromField": "a", "connectToField": "b",
            "as": "x", "maxDepth": 3, "restrictSearchWithMatch": { "a": condition.clone() },
        } };
        aggregate::parse(&[stage]).unwrap();
    });
}

#[test]
fn a_pipeline_inside_others_is_not_copied_at_each_level() {
    let listed = doc! { "$match": { "a": { "$in": numbers(VALUES) } } };
    let parse = |stage: &Document| {
        aggregate::parse(std::slice::from_ref(stage)).unwrap();
    };
    let lookup =
        |inner: Document| doc! { "$lookup": { "from": "c", "as": "x", "pipeline": [inner] } };
    is_the_same_at_every_depth("$lookup", 30, lookup, listed.clone(), parse);
    let union = |inner: Document| doc! { "$unionWith": { "coll": "c", "pipeline": [inner] } };
    is_the_same_at_every_depth("$unionWith", 30, union, listed.clone(), parse);
    // A facet holds no facet, so what is inside it is a pipeline of the others.
    let facet = |inner: Document| doc! { "$facet": { "f": [inner] } };
    is_the_same_at_every_depth("$facet", 30, lookup, facet(listed.clone()), |stage| {
        // Refused inside a sub-pipeline of a facet only, and so parsed to the end here.
        parse(stage);
    });

    // The names of an outer `let` are in scope at every level, and are held once.
    let names: Document = (0..VALUES).map(|i| (format!("name{i}"), Bson::Int32(i))).collect();
    let outer = |levels: usize| {
        let bind = |inner: Document| {
            doc! { "$lookup": { "from": "c", "as": "x", "let": { "v": 1 }, "pipeline": [inner] } }
        };
        let inner = (0..levels).fold(doc! { "$limit": 1 }, |inner, _| bind(inner));
        let stage = doc! { "$lookup": {
            "from": "c", "as": "x", "let": names.clone(), "pipeline": [inner],
        } };
        most(|| parse(&stage))
    };
    let (one, many) = (outer(1), outer(30));
    assert!(many < 2 * one, "30 levels take {many} bytes where one takes {one}");
}

#[test]
fn an_array_filter_is_held_once_for_all_the_paths_that_name_it() {
    let filters = [doc! { "x": { "$in": numbers(VALUES) } }];
    let of = |paths: usize| {
        let set: Document = (0..paths).map(|i| (format!("f{i}.$[x]"), Bson::Int32(1))).collect();
        let update = doc! { "$set": set };
        most(|| update::parse_with_filters(&update, &filters).unwrap())
    };
    let list = VALUES as isize * size_of::<Bson>() as isize;
    let (one, many) = (of(1), of(500));
    assert!(one >= list, "the filter is held at least once: {one} bytes");
    // A path is a few hundred bytes of its own, whatever its filter is.
    assert!(many < one + 500 * 2_000, "500 paths take {many} bytes where one takes {one}");
}

#[test]
fn the_equality_before_an_in_is_held_once_for_all_the_values() {
    const LONG: usize = 100_000;
    let fields = vec![IndexField::ascending("t"), IndexField::ascending("a")];
    let index = IndexMeta {
        id: 1,
        name: "t_a".into(),
        fields,
        unique: false,
        enforcement: Default::default(),
        multikey: false,
        expire_after_secs: None,
        partial_filter: None,
        created: None,
    };
    let of = |values: i32| {
        let request = doc! { "t": "x".repeat(LONG), "a": { "$in": numbers(values) } };
        let parsed = filter::parse(&request).unwrap();
        let indexes = std::slice::from_ref(&index);
        let planned = most(|| {
            let plan = plan::choose(&parsed, indexes).unwrap();
            assert_eq!(plan.ranges.len(), values as usize);
            plan
        });
        let counted = most(|| {
            let plan = plan::plan_covered_count(&parsed, indexes).unwrap();
            assert_eq!(plan.ranges.len(), values as usize);
            plan
        });
        (planned, counted)
    };
    let (planned, counted) = of(1_000);
    // The string a dozen times at the most, and a few hundred bytes for each value.
    let bound = (12 * LONG + 1_000 * 1_000) as isize;
    assert!(planned < bound, "a plan of 1,000 values takes {planned} bytes, over {bound}");
    assert!(counted < bound, "a covered count of 1,000 values takes {counted} bytes, over {bound}");
}
