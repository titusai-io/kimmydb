//! What reading a document back from its body allocates, however deep the document is nested.
//!
//! Its own binary, with a counting `#[global_allocator]`: the most that was held at once is what ends a node with too little
//! memory, and no other test may allocate beside it. There is one test in here for the same reason.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use bson::{Bson, Document, doc};

struct Counting;

static HELD: AtomicUsize = AtomicUsize::new(0);
static MOST: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let held = HELD.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
        MOST.fetch_max(held, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        HELD.fetch_sub(layout.size(), Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) };
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// The most bytes that `f` held at once beyond what was held before it.
fn most_held_by<T>(f: impl FnOnce() -> T) -> (usize, T) {
    let before = HELD.load(Ordering::Relaxed);
    MOST.store(before, Ordering::Relaxed);
    let out = f();
    (MOST.load(Ordering::Relaxed) - before, out)
}

const LARGE: usize = 1024 * 1024;
const DEEP: usize = 99;

/// A string of 1 MiB below `DEEP` levels, each made by `level`.
fn nested(level: impl Fn(Bson) -> Bson) -> Document {
    let value = (0..DEEP).fold(Bson::String("x".repeat(LARGE)), |inner, _| level(inner));
    doc! { "_id": 1, "a": value }
}

#[test]
fn a_large_value_is_copied_once_however_deep_it_is_nested() {
    let documents = nested(|inner| Bson::Document(doc! { "a": inner }));
    let arrays = nested(|inner| Bson::Array(vec![inner]));
    let scopes = nested(|inner| {
        Bson::JavaScriptCodeWithScope(bson::JavaScriptCodeWithScope {
            code: "f()".into(),
            scope: doc! { "a": inner },
        })
    });
    for (what, document) in [("documents", documents), ("arrays", arrays), ("scopes", scopes)] {
        let body = bson::serialize_to_vec(&document).unwrap();
        let (most, read) = most_held_by(|| kimmy_core::document_of_body(&body).unwrap());
        assert_eq!(read, document, "{what}");
        assert!(most < 2 * LARGE, "{DEEP} nested {what} around {LARGE} bytes held {most} bytes");
    }
}
