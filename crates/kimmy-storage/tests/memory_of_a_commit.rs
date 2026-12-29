//! What a request that writes many large documents takes in memory, against what the documents of one commit may take
//! (`state_memory.rs`, ADR-086's addendum of 0.76.0): it is held to that, however many documents there are.
//!
//! Its own binary, with a counting `#[global_allocator]`: the most that was held at once is what ends a member with too
//! little memory, and no other test may allocate beside it. There is one test in here for the same reason. Run it with
//! `--nocapture` to see the figures.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cmp::Ordering as Order;
use std::sync::atomic::{AtomicIsize, Ordering};

use bson::{Document, doc};
use kimmy_core::MergePolicy;
use kimmy_storage::{Candidates, Engine, ModifySpec, SinkMode, WhenMatched};

struct Counting;

static LIVE: AtomicIsize = AtomicIsize::new(0);
static PEAK: AtomicIsize = AtomicIsize::new(0);

/// A block as the allocator really sizes it, and its header.
fn block(ptr: *mut u8) -> isize {
    // SAFETY: `ptr` came from the system allocator and is live.
    (unsafe { libc::malloc_usable_size(ptr.cast()) } + 8) as isize
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            let by = block(ptr);
            PEAK.fetch_max(LIVE.fetch_add(by, Ordering::Relaxed) + by, Ordering::Relaxed);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(block(ptr), Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) };
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// The most bytes that `f` held at once beyond what was held before it.
fn peak_of<T>(f: impl FnOnce() -> T) -> (usize, T) {
    let before = LIVE.load(Ordering::Relaxed);
    PEAK.store(before, Ordering::Relaxed);
    let out = f();
    (usize::try_from(PEAK.load(Ordering::Relaxed) - before).unwrap_or(0), out)
}

/// `{$set: {name: value}}` in every document, or none of them left.
struct SetOrRemove(Option<(&'static str, bson::Bson)>);

impl ModifySpec for SetOrRemove {
    fn matches(&self, _: &Document) -> kimmy_core::Result<bool> {
        Ok(true)
    }
    fn compare(&self, _: &Document, _: &Document) -> Order {
        Order::Equal
    }
    fn apply(&self, doc: &Document) -> Result<Option<Document>, String> {
        Ok(self.0.as_ref().map(|(name, value)| {
            let mut next = doc.clone();
            next.insert(*name, value.clone());
            next
        }))
    }
    fn upsert(&self) -> Option<Result<Document, String>> {
        None
    }
}

#[test]
fn a_request_over_many_large_documents_takes_no_more_than_one_write_may() {
    const DOCS: i64 = 32;
    const KIB: usize = 1024;
    const SHARE: usize = 5 * 1024 * KIB;
    // SAFETY: this is the one test of the process, and no other thread is there yet to read the environment. The check
    // of what each commit records has a second store in memory, which is no part of what a write takes.
    unsafe { std::env::set_var("KIMMY_TEST_CAPTURE_CHECK", "0") };
    let line = |i: i32| doc! { "sku": "x".repeat(20), "qty": i, "price": 1.5, "t": "y".repeat(40) };
    let lines = doc! { "lines": (0..500).map(line).collect::<Vec<_>>() };
    let text = "z".repeat(64 * KIB);
    let set = |name, value: bson::Bson| SetOrRemove(Some((name, value)));
    type Write<'a> = Box<dyn Fn(&Engine, &kimmy_storage::CollectionMeta) -> (u64, u64) + 'a>;
    let modify = |spec: SetOrRemove| -> Write<'_> {
        Box::new(move |e, c| {
            let out = e.modify_where(c, &Candidates::Scan, &spec, None).unwrap();
            (out.modified, out.commits)
        })
    };
    let merge: Write<'_> = Box::new(|e, c| {
        let small = (0..DOCS).map(|i| doc! { "_id": i, "one": 2 }).collect();
        let mode = SinkMode::Merge { when_matched: WhenMatched::Merge, insert_unmatched: false };
        let out = e.write_documents(c, small, mode).unwrap();
        (out.counts.merged, out.commits)
    });
    let writes: Vec<(&str, Document, Write<'_>)> = vec![
        ("an update of lists of documents", lines.clone(), modify(set("one", 2.into()))),
        ("a delete of them", lines.clone(), modify(SetOrRemove(None))),
        ("$merge into them", lines, merge),
        ("an update of long strings", doc! { "s": &text }, modify(set("one", 2.into()))),
        ("an update that makes small ones long", doc! {}, modify(set("s", text.into()))),
    ];
    for (what, shape, write) in writes {
        for policy in [MergePolicy::Document, MergePolicy::Field] {
            let mut took = Vec::new();
            for share in [SHARE, usize::MAX] {
                let dir = tempfile::tempdir().unwrap();
                // With next to no page cache, which has its own part of the memory.
                let e = Engine::open_with_cache(&dir.path().join("a.redb"), Some(1 << 16)).unwrap();
                let c = e.create_collection_with_policy("shop", "c", policy, None).unwrap();
                for i in 0..DOCS {
                    let mut document = doc! { "_id": i, "one": 0 };
                    document.extend(shape.clone());
                    e.insert(&c, document).unwrap();
                }
                e.set_merge_state_memory(share);
                let (peak, (written, commits)) = peak_of(|| write(&e, &c));
                assert_eq!(written, DOCS as u64, "{what}");
                took.push((peak, commits));
            }
            let [(held, commits), (free, one)] = took[..] else { unreachable!() };
            eprintln!(
                "{what}, {policy:?}: {:.1} MiB in {commits} commits, {:.1} in {one}",
                held as f64 / (KIB * KIB) as f64,
                free as f64 / (KIB * KIB) as f64,
            );
            assert_eq!(one, 1, "{what}: the premise, nothing else ends a commit");
            assert!(held <= SHARE, "{what}, {policy:?}: {held} of {SHARE} in {commits} commits");
            assert!(free > SHARE, "{what}, {policy:?}: the premise, {free}");
        }
    }
}
