//! Early visibility and its guard (ADR-303): a small window of a peer's documents is readable before it is flushed,
//! nothing that reads the oplog sees it until then, and nothing else is made visible early.
//!
//! The moment between is reached with `barrier_hooks`: a hook on the committing thread, after the writer is let go and
//! before the flush. A crash there is a copy of the store's file, opened: what was not flushed is not in it.

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bson::doc;
use kimmy_core::{DocId, Hlc, IndexField, MergePolicy};
use redb::ReadableTable;

use crate::engine::{DurabilityClass, Engine, WriterHolder, barrier_hooks};
use crate::meta::CollectionMeta;
use crate::watch::{ChangeEvent, ChangeStream, InvalidateReason, WatchOptions, WatchScope};
use crate::{WalkScope, tables};

#[derive(Clone)]
struct Member {
    engine: Arc<Engine>,
    dir: Arc<tempfile::TempDir>,
}

fn member() -> Member {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    engine.set_durability(DurabilityClass::Coalesced, Duration::from_millis(5));
    Member { engine: Arc::new(engine), dir: Arc::new(dir) }
}

impl Member {
    /// The store as a crash at this moment would leave it.
    fn crashed(&self) -> (Engine, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let to = dir.path().join("kimmy.redb");
        std::fs::copy(self.dir.path().join("kimmy.redb"), &to).unwrap();
        (Engine::open(&to).unwrap(), dir)
    }
}

/// `a` writes, `b` is a peer of it that holds everything so far.
fn pair(policy: MergePolicy) -> (Member, Member) {
    let (a, b) = (member(), member());
    a.engine.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    pull(&b.engine, &a.engine);
    (a, b)
}

fn orders(e: &Engine) -> CollectionMeta {
    e.get_collection("shop", "orders").unwrap()
}

fn pull(into: &Engine, from: &Engine) {
    let from_here = into.version_vector().unwrap().behind(&from.version_vector().unwrap());
    let entries = from
        .entries_for_peer(from_here.unwrap_or(Hlc::ZERO), 10_000, WalkScope::Background)
        .unwrap()
        .entries;
    into.apply_batch(&entries).unwrap();
}

fn held(e: &Engine, id: i64) -> bool {
    e.get(&orders(e), &DocId::Int64(id)).unwrap().is_some()
}

fn insert(e: &Engine, id: i64) {
    e.insert(&orders(e), doc! {"_id": id, "v": id}).unwrap();
}

/// Commits so far that were visible before they were flushed.
fn early(e: &Engine) -> u64 {
    e.flushed_reads.landed_for_test()
}

/// Run `f` between the landing of the next commit on this thread and its flush.
fn before_the_flush<T: 'static>(f: impl FnOnce() -> T + 'static) -> Rc<RefCell<Option<T>>> {
    let answer = Rc::new(RefCell::new(None));
    let to = Rc::clone(&answer);
    barrier_hooks::at(barrier_hooks::Point::Released, move || {
        *to.borrow_mut() = Some(f());
    });
    answer
}

fn ids(events: &[ChangeEvent]) -> Vec<i64> {
    events
        .iter()
        .filter_map(|event| match event {
            ChangeEvent::Change { entry, .. } if entry.kind.is_document() => match entry.doc_id {
                Some(DocId::Int64(id)) => Some(id),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

/// Everything the stream hands over without waiting for more.
fn drain(engine: &Engine, stream: &mut ChangeStream) -> Vec<ChangeEvent> {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
    runtime.block_on(async {
        let mut out = Vec::new();
        while let Ok(Some(event)) =
            tokio::time::timeout(Duration::from_millis(100), stream.next(engine)).await
        {
            out.push(event);
        }
        out
    })
}

fn from_start() -> WatchOptions {
    WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() }
}

/// Make a consumer meet an unflushed commit, so that `b` keeps a snapshot at each flush from here on.
fn a_consumer_has_asked(a: &Engine, b: &Arc<Engine>) {
    insert(a, 1);
    let asked = before_the_flush({
        let b = Arc::clone(b);
        move || b.position_and_witnessed().unwrap()
    });
    pull(b, a);
    assert!(asked.borrow().is_some(), "premise: a consumer read before the flush");
}

#[test]
fn a_small_window_is_readable_before_its_flush_and_no_consumer_sees_it() {
    for policy in [MergePolicy::Document, MergePolicy::Field] {
        let (a, b) = pair(policy);
        a_consumer_has_asked(&a.engine, &b.engine);
        let before = b.engine.position_and_witnessed().unwrap();
        let vectors = (b.engine.version_vector().unwrap(), b.engine.witnessed_figure().unwrap());
        insert(&a.engine, 2);
        let landed = early(&b.engine);
        let seen = before_the_flush({
            let b = Arc::clone(&b.engine);
            move || {
                let mut stream = b.watch(WatchScope::Cluster, from_start()).unwrap();
                (
                    held(&b, 2),
                    b.position_and_witnessed().unwrap(),
                    (b.version_vector().unwrap(), b.witnessed_figure().unwrap()),
                    ids(&drain(&b, &mut stream)),
                    b.entries_for_delivery(Hlc::ZERO, 100, WalkScope::Background)
                        .unwrap()
                        .entries
                        .iter()
                        .filter(|e| e.kind.is_document())
                        .count(),
                )
            }
        });
        let fsyncs = b.engine.fsyncs();
        pull(&b.engine, &a.engine);
        assert_eq!(early(&b.engine), landed + 1, "the window landed before its flush");
        assert_eq!(b.engine.fsyncs(), fsyncs + 1, "and no consumer had to flush for itself");
        let (readable, position, told, streamed, delivered) = seen.take().unwrap();
        assert!(readable, "a document read shows the write before the flush");
        assert_eq!(position, before, "a tail and what it claims are the flushed ones");
        assert_eq!(told, vectors, "and so is what this member tells another");
        assert_eq!(streamed, vec![1], "a stream from the start stops at the flushed tail");
        assert_eq!(delivered, 1, "and so does a webhook's window");
        assert_ne!(b.engine.position_and_witnessed().unwrap(), before, "flushed, it is shown");
    }
}

#[test]
fn what_a_stream_delivered_is_there_after_a_crash_before_the_flush() {
    for policy in [MergePolicy::Document, MergePolicy::Field] {
        let (a, b) = pair(policy);
        let mut steady = b.engine.watch(WatchScope::Cluster, from_start()).unwrap();
        let mut delivered = Vec::new();
        let mut lost = 0;
        for id in 1..=6 {
            insert(&a.engine, id);
            let at_the_crash = before_the_flush({
                let b = b.clone();
                move || {
                    // The crash first, and then a client that opens at that very moment.
                    let crash = b.crashed();
                    let mut opened = b.engine.watch(WatchScope::Cluster, from_start()).unwrap();
                    (crash, ids(&drain(&b.engine, &mut opened)))
                }
            });
            pull(&b.engine, &a.engine);
            let ((crash, _dir), streamed) = at_the_crash.take().unwrap();
            lost += usize::from(!held(&crash, id));
            // The first finds no snapshot kept and waits for the flush, so what it is shown the crash never took.
            if id > 1 {
                for id in streamed {
                    assert!(held(&crash, id), "a stream delivered {id}, and the crash took it");
                }
            }
            delivered.extend(ids(&drain(&b.engine, &mut steady)));
        }
        assert_eq!(delivered, vec![1, 2, 3, 4, 5, 6], "each once, in order, once flushed");
        assert_eq!(lost, 6, "premise: every crash came before the flush, and took the write");
    }
}

#[test]
fn a_consumer_with_nothing_kept_waits_for_the_flush_and_is_shown_the_write() {
    let (a, b) = pair(MergePolicy::Document);
    insert(&a.engine, 1);
    let seen = before_the_flush({
        let b = b.clone();
        move || {
            let shown = b.engine.position_and_witnessed().unwrap();
            // Nothing else could have flushed it: the committer is in this hook.
            (shown, held(&b.crashed().0, 1))
        }
    });
    pull(&b.engine, &a.engine);
    let (shown, on_the_disk) = seen.take().unwrap();
    assert_eq!(shown, b.engine.position_and_witnessed().unwrap(), "it is shown the write");
    assert!(on_the_disk, "and only once the write was on the disk");
}

#[test]
fn a_consumer_that_holds_the_writer_never_waits_for_a_flush() {
    let (a, b) = pair(MergePolicy::Document);
    insert(&a.engine, 1);
    let seen = before_the_flush({
        let b = Arc::clone(&b.engine);
        move || {
            let txn = b.begin_write(WriterHolder::Write).unwrap();
            // Under the writer a flush could not run. Its own commit takes the write to the disk with it.
            let shown = b.position_and_witnessed().unwrap();
            txn.abort().unwrap();
            shown
        }
    });
    pull(&b.engine, &a.engine);
    assert_eq!(seen.take().unwrap(), b.engine.position_and_witnessed().unwrap());
}

#[test]
fn only_small_windows_of_documents_land_early() {
    let (a, b) = pair(MergePolicy::Document);
    let count = |what: &str, expected: u64, write: &dyn Fn()| {
        let before = early(&b.engine);
        write();
        pull(&b.engine, &a.engine);
        assert_eq!(early(&b.engine) - before, expected, "{what}");
    };
    let coll = orders(&a.engine);
    count("an insert", 1, &|| insert(&a.engine, 1));
    count("a replace", 1, &|| {
        a.engine.replace(&coll, &DocId::Int64(1), doc! {"_id": 1i64, "v": 9i64}, false).unwrap();
    });
    count("a delete", 1, &|| {
        a.engine.delete(&coll, &DocId::Int64(1)).unwrap();
    });
    let many = |from: i64, n: i64| (from..from + n).map(|i| doc! {"_id": i}).collect::<Vec<_>>();
    count("64 documents", 1, &|| {
        a.engine.insert_many(&coll, many(100, 64)).unwrap();
    });
    count("65 documents", 0, &|| {
        a.engine.insert_many(&coll, many(300, 65)).unwrap();
    });
    count("a creation", 0, &|| {
        a.engine.create_collection("shop", "other").unwrap();
    });
    count("a creation and a document in one window", 1, &|| {
        // The creation commits in a transaction of its own, and only the document's lands early.
        let made = a.engine.create_collection("shop", "third").unwrap();
        a.engine.insert(&made, doc! {"_id": 1i64}).unwrap();
    });
    count("a drop", 0, &|| {
        a.engine.drop_collection("shop", "other").unwrap();
    });
    count("nothing new", 0, &|| {});
}

#[test]
fn a_window_that_makes_this_member_write_of_its_own_does_not_land_early() {
    let (a, b) = pair(MergePolicy::Document);
    let email = || vec![IndexField::ascending("email")];
    a.engine.create_index("shop", "orders", email(), true, None).unwrap();
    pull(&b.engine, &a.engine);
    // The same address on both, neither having seen the other's: the merge finds the violation.
    b.engine.insert(&orders(&b.engine), doc! {"_id": 1i64, "email": "x@example.org"}).unwrap();
    a.engine.insert(&orders(&a.engine), doc! {"_id": 2i64, "email": "x@example.org"}).unwrap();
    let before = early(&b.engine);
    pull(&b.engine, &a.engine);
    assert_eq!(early(&b.engine), before, "the window reported a violation");
    let before_seven = b.crashed();
    before_seven.0.set_durability(DurabilityClass::Coalesced, Duration::from_millis(5));
    // This member's own writes, given back by a peer after a loss: not another member's document.
    insert(&b.engine, 7);
    pull(&a.engine, &b.engine);
    let own = b.engine.origin();
    let (older, _dir) = before_seven;
    let entries = a.engine.entries_for_peer(Hlc::ZERO, 100, WalkScope::Background).unwrap().entries;
    assert!(entries.iter().any(|e| e.stamp.origin() == own), "premise: its own writes come back");
    let before = early(&older);
    older.apply_batch(&entries).unwrap();
    assert!(held(&older, 7), "premise: given back");
    assert_eq!(early(&older), before);
}

#[test]
fn the_durable_class_shows_nothing_early() {
    let (a, b) = pair(MergePolicy::Document);
    b.engine.set_durability(DurabilityClass::Durable, Duration::ZERO);
    insert(&a.engine, 1);
    let seen = before_the_flush({
        let b = b.clone();
        move || b.engine.position_and_witnessed().unwrap()
    });
    pull(&b.engine, &a.engine);
    assert_eq!(early(&b.engine), 0);
    assert_eq!(seen.take().unwrap(), b.engine.position_and_witnessed().unwrap());
}

#[test]
fn a_failed_flush_shows_a_consumer_nothing_it_covered() {
    let (a, b) = pair(MergePolicy::Document);
    a_consumer_has_asked(&a.engine, &b.engine);
    let before = b.engine.position_and_witnessed().unwrap();
    insert(&a.engine, 2);
    let armed = before_the_flush({
        let b = Arc::clone(&b.engine);
        move || b.arm_test_storage_failure("sync_data")
    });
    let entries = a.engine.entries_for_peer(Hlc::ZERO, 100, WalkScope::Background).unwrap().entries;
    b.engine.apply_batch(&entries).expect_err("the flush failed");
    assert_eq!(armed.take(), Some(true));
    match b.engine.position_and_witnessed() {
        Ok(shown) => assert_eq!(shown, before, "the last flushed state, for good"),
        Err(_) => assert!(b.engine.storage_failed().is_some()),
    }
}

#[test]
fn a_mark_raised_before_the_flush_still_ends_an_open_stream() {
    // The stream is woken to read the mark. Woken before the flush it would find the flushed row, without the mark,
    // and wait again with nothing left to wake it.
    let (_a, b) = pair(MergePolicy::Field);
    b.engine.set_durability_fixed_window(Duration::from_millis(60));
    let coll = orders(&b.engine);
    let mut stream =
        b.engine.watch(WatchScope::Collection(coll.id), WatchOptions::default()).unwrap();
    // A consumer asks at every landing, so that a snapshot is kept: the wait is not what saves the stream.
    let engine = Arc::clone(&b.engine);
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let asking = std::thread::spawn({
        let stop = Arc::clone(&stop);
        move || {
            while !stop.load(Ordering::SeqCst) {
                engine.position_and_witnessed().unwrap();
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    });
    let raised = std::thread::spawn({
        let engine = Arc::clone(&b.engine);
        move || {
            std::thread::sleep(Duration::from_millis(50));
            for i in 0..3 {
                let txn = engine.begin_write(WriterHolder::Write).unwrap();
                txn.open_table(tables::META).unwrap().insert("test", [i].as_slice()).unwrap();
                if i == 2 {
                    txn.note_state_applied("shop", "orders");
                }
                txn.commit().unwrap();
            }
        }
    });
    let runtime = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
    let event = runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(10), stream.next(&b.engine)).await
    });
    raised.join().unwrap();
    stop.store(true, Ordering::SeqCst);
    asking.join().unwrap();
    match event.expect("the stream was never woken for the mark") {
        Some(ChangeEvent::Invalidate { reason }) => {
            assert_ne!(reason, InvalidateReason::ConsumerLagged);
        }
        other => panic!("expected the mark to end the stream, got {other:?}"),
    }
}

#[test]
fn a_snapshot_is_let_go_once_no_consumer_asks() {
    let (a, b) = pair(MergePolicy::Document);
    a_consumer_has_asked(&a.engine, &b.engine);
    assert!(b.engine.flushed_reads.keeps_one_for_test(), "premise: kept at the flush");
    std::thread::sleep(Duration::from_millis(1_100));
    insert(&b.engine, 50);
    assert!(!b.engine.flushed_reads.keeps_one_for_test());
}

/// A drop that has landed and is not flushed has taken the collection's name away, and the state a consumer reads still
/// holds the collection: it is looked up by the count that state was kept with, and found.
#[test]
fn a_collection_dropped_since_the_flushed_state_is_found_in_it() {
    let (a, b) = pair(MergePolicy::Document);
    b.engine.set_durability_fixed_window(Duration::from_millis(50));
    a_consumer_has_asked(&a.engine, &b.engine);
    let id = orders(&b.engine).id;
    let found = before_the_flush({
        let b = Arc::clone(&b.engine);
        move || {
            let read = b.consumer_read().unwrap();
            let rows = read.open_table(tables::COLLECTIONS).unwrap();
            let stands = rows.get(("shop", "orders")).unwrap().is_some();
            let by_id = b.row_by_id_in(&rows, read.seen(), id).unwrap();
            (stands, by_id.map(|row| row.id), b.collection_by_id(id).unwrap().is_some())
        }
    });
    b.engine.drop_collection("shop", "orders").unwrap();
    let (stands, by_id, newest) = found.take().expect("premise: the drop waited for its flush");
    assert!(stands && !newest, "premise: dropped, and not in the flushed state yet");
    assert_eq!(by_id, Some(id), "CLAIM: the lookup answers for the snapshot it is asked in");
}
