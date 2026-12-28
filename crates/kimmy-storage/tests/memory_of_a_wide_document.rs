//! What writing a document of a `field` collection takes in memory, against what it is said to take before its merge state
//! is decoded (`state_memory.rs`, ADR-318), and what the rest of a member takes for such a document.
//!
//! Its own binary, with a counting `#[global_allocator]`: the most that was held at once is what ends a member with too
//! little memory, and no other test may allocate beside it. There is one test in here for the same reason. Run it with
//! `--nocapture` to see the figures.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cmp::Ordering as Order;
use std::sync::atomic::{AtomicIsize, Ordering};

use bson::{Bson, Document, doc};
use kimmy_core::effects::Effects;
use kimmy_core::merge_state::{Path, Value};
use kimmy_core::{DocId, Error as CoreError, MergePolicy};
use kimmy_storage::{Candidates, CollectionMeta, Engine, ModifySpec, StorageError, WalkScope};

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

/// `{$set: {one: ..}}` of the one document, as a client's update makes it.
struct SetOne(i32);

impl ModifySpec for SetOne {
    fn matches(&self, _: &Document) -> kimmy_core::Result<bool> {
        Ok(true)
    }
    fn compare(&self, _: &Document, _: &Document) -> Order {
        Order::Equal
    }
    fn apply(&self, doc: &Document) -> Result<Option<Document>, String> {
        let mut next = doc.clone();
        next.insert("one", self.0);
        Ok(Some(next))
    }
    fn effects(&self, _: &Document) -> Option<Result<Effects, String>> {
        let mut effects = Effects::new();
        effects.set(Path::flat("one").unwrap(), Value::Int32(self.0));
        Some(Ok(effects))
    }
    fn upsert(&self) -> Option<Result<Document, String>> {
        None
    }
}

/// A store with next to no page cache: what that may take is no part of the figure, because it is taken off the memory of
/// the member before a write is given its share of the rest.
fn open(dir: &std::path::Path, name: &str) -> Engine {
    Engine::open_with_cache(&dir.join(name), Some(1 << 16)).unwrap()
}

fn fields<T: Into<Bson>>(n: usize, value: impl Fn(usize) -> T) -> Document {
    (0..n).map(|i| (format!("f{i}"), value(i).into())).collect()
}

fn numbers(n: usize) -> Document {
    fields(n, |_| 1)
}

/// A field under `levels` names.
fn chain(levels: usize) -> Document {
    (0..levels).fold(doc! { "v": 1 }, |inner, _| doc! { "level": inner })
}

/// An element that is `levels` times a document in an array of one.
fn nest(levels: usize) -> Bson {
    (0..levels).fold(Bson::Int32(1), |inner, _| Bson::Array(vec![doc! { "k": inner }.into()]))
}

/// A field under `levels` names of `length` bytes that no other has.
fn named(levels: usize, length: usize, i: usize) -> Document {
    (0..levels).fold(doc! { "v": 1 }, |inner, _| doc! { format!("{i:0length$}"): inner })
}

fn regex() -> Bson {
    let (pattern, options) = ("x".try_into().unwrap(), "i".try_into().unwrap());
    Bson::RegularExpression(bson::Regex { pattern, options })
}

/// The document as it is read from a request or from the store: its arrays have grown to what they hold.
fn read(document: &Document) -> Document {
    kimmy_core::document_of_body(&bson::serialize_to_vec(document).unwrap()).unwrap()
}

/// What a write of the document 1 is said to take: the figure of the refusal where it may take next to nothing.
fn said_to_take(e: &Engine, c: &CollectionMeta) -> usize {
    e.set_merge_state_memory(1);
    let refused = e.modify_where(c, &Candidates::Scan, &SetOne(-1), None);
    e.set_merge_state_memory(usize::MAX);
    match refused {
        Err(StorageError::Core(CoreError::MergeStateMemory { memory, max: 1 })) => memory,
        other => panic!("not refused for its memory: {other:?}"),
    }
}

#[test]
fn a_write_takes_what_it_is_said_to_and_the_rest_takes_little() {
    const MB: usize = 1_000_000;
    // The check of what each commit records (`capture/equivalence.rs`) has a second store in memory, which is no part of
    // what a write takes. CI turns it on for every engine of a test build; here only what the server does is counted.
    // SAFETY: this is the one test of the process, and no other thread is there yet to read the environment.
    unsafe { std::env::set_var("KIMMY_TEST_CAPTURE_CHECK", "0") };
    let shapes: Vec<(&str, Document)> = vec![
        ("5,000 numbers", numbers(5_000)),
        ("5,000 numbers in a map", doc! { "map": numbers(5_000) }),
        ("5,000 short strings", fields(5_000, |i| format!("a value {i}"))),
        ("500 documents of 9 fields", fields(500, |_| numbers(9))),
        ("2,500 documents of one field", fields(2_500, |_| numbers(1))),
        ("50 fields under 60 names", fields(50, |_| chain(59))),
        ("an array of 50,000", doc! { "a": vec![1; 50_000] }),
        ("an array of 5,000 documents", doc! { "a": vec![doc! { "x": 1, "y": "z" }; 5_000] }),
        ("an array of 1,000 documents of 20 fields", doc! { "a": vec![numbers(20); 1_000] }),
        ("an array of 5,000 arrays", doc! { "a": vec![vec![1; 3]; 5_000] }),
        ("an array of 10,000 arrays of one", doc! { "a": vec![vec![1]; 10_000] }),
        ("1,000 arrays and documents in each other", doc! { "a": vec![nest(8); 1_000] }),
        ("300 documents 40 deep in an array", doc! { "a": vec![chain(40); 300] }),
        ("200 fields under 9 names of 100 bytes", fields(200, |i| named(9, 100, i))),
        ("5,000 regular expressions", fields(5_000, |_| regex())),
        ("a string of 4 MB", doc! { "s": "x".repeat(4 * MB) }),
    ];
    for (what, shape) in shapes {
        let dir = tempfile::tempdir().unwrap();
        let e = open(dir.path(), "a.redb");
        let c = e.create_collection_with_policy("shop", "c", MergePolicy::Field, None).unwrap();
        let mut document = doc! { "_id": 1i64, "one": 0 };
        document.extend(shape);
        e.insert(&c, document.clone()).unwrap();
        e.modify_where(&c, &Candidates::Scan, &SetOne(1), None).unwrap();

        let (refusal, said) = peak_of(|| said_to_take(&e, &c));
        let (update, out) =
            peak_of(|| e.modify_where(&c, &Candidates::Scan, &SetOne(2), None).unwrap());
        assert_eq!(out.modified, 1);
        document.insert("one", 3);
        let id = DocId::Int64(1);
        let (replace, out) = peak_of(|| e.replace(&c, &id, read(&document), false).unwrap());
        assert!(out.modified);

        // A peer that takes the document in, one that joins a write into it, and a look at it.
        let peer = open(dir.path(), "b.redb");
        let entries = || e.entries_for_peer(kimmy_core::Hlc::ZERO, 100, WalkScope::Request);
        let mut entries = entries().unwrap().entries;
        let last = entries.pop().unwrap();
        peer.apply_batch(&entries).unwrap();
        let (join, _) = peak_of(|| peer.apply_batch(std::slice::from_ref(&last)).unwrap());
        assert_eq!(peer.get(&c, &id).unwrap(), Some(document.clone()));
        let (covers, _) =
            peak_of(|| e.get_versioned_covering(&c, &id, &[last.stamp]).unwrap().unwrap());
        let (delete, gone) = peak_of(|| e.delete(&c, &id).unwrap());
        assert!(gone);
        // Over the deleted one the state is built twice.
        let (insert, ()) = peak_of(|| drop(e.insert(&c, read(&document)).unwrap()));

        eprintln!(
            "{what}: said {:.2} MB, $set {:.2}, replace {:.2}, insert {:.2}, refusal {:.1}, join {:.1}, covers {:.1}, delete {:.1}",
            said as f64 / 1e6,
            update as f64 / 1e6,
            replace as f64 / 1e6,
            insert as f64 / 1e6,
            refusal as f64 / 1e6,
            join as f64 / 1e6,
            covers as f64 / 1e6,
            delete as f64 / 1e6,
        );
        for (write, took) in [("$set", update), ("replace", replace), ("insert", insert)] {
            assert!(took <= said, "{what}: a {write} took {took}, and was said to take {said}");
        }
        assert!(2 * said <= 5 * update.max(replace), "{what}: {said} for {update} and {replace}");
        // A join has two states. Of a long string the store has the most, in pages that differ from run to run.
        let states = if what.starts_with("a string") { 4 } else { 2 };
        assert!(join <= states * said, "{what}: a join took {join}, a write {said}");
        // What needs none of the fields does not decode them.
        assert!(refusal <= said, "{what}: a refusal took {refusal}, a write {said}");
        for (other, took) in [("look at what it covers", covers), ("delete", delete)] {
            assert!(took <= said / 2, "{what}: a {other} took {took}, a write {said}");
        }
    }
}
