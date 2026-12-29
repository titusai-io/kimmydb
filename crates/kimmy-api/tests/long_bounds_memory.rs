//! A `$in` behind a long equality, over an index that holds entries (ADR-320): the scan does not
//! hold the equality once for each value.
//!
//! The heap is counted through the global allocator, for the thread that asks alone. One test, so
//! that it can say what its process checks.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use bson::doc;
use serde_json::json;

mod long_bounds_requests;
use long_bounds_requests::{ALL, ask, collection, state, text_and_number};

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

#[test]
fn a_scan_does_not_hold_the_equality_for_each_value_behind_it() {
    const LONG: usize = 100_000;
    const VALUES: usize = 1_000;
    // The check of what each commit records has a second store in memory, which is no part of what
    // a write takes. CI turns it on for every engine of a test build; here only what the server
    // does is counted.
    // SAFETY: this is the one test of the process, and no other thread is there yet to read the
    // environment.
    unsafe { std::env::set_var("KIMMY_TEST_CAPTURE_CHECK", "0") };
    let dir = tempfile::tempdir().unwrap();
    let state = state(&dir);
    let text = "x".repeat(LONG);
    let docs = (0..500).map(|i| doc! { "_id": i, "t": "x", "a": i, "b": 0 });
    let long = (500..510).map(|i| doc! { "_id": i, "t": &text, "a": i, "b": 0 });
    collection(&state, "c", &text_and_number(false), docs.chain(long).collect());

    // The numbers of the documents and of none of them.
    let filter = json!({ "t": text, "a": { "$in": (500..500 + VALUES).collect::<Vec<_>>() } });
    let taken = ALL.map(|what| {
        MOST.set(LIVE.get());
        let before = LIVE.get();
        let answer = ask(&state, "c", what, &filter);
        let found = answer["count"].as_u64().or(answer["matched"].as_u64());
        let found = found.or(answer["deleted"].as_u64());
        assert!(found > Some(0), "{what:?} finds documents: {answer}");
        (what, (MOST.get() - before) / LONG as isize)
    });
    // The request, the plan, a page of the documents and what a write makes of them: a few dozen
    // copies of the text, whatever the number of the values.
    assert!(
        taken.iter().all(|(_, copies)| *copies < VALUES as isize / 5),
        "the most copies of the text at once, of {VALUES} values: {taken:?}"
    );
}
