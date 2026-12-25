//! Early visibility and its guard (ADR-303): a small window of a peer's documents is readable before it is flushed,
//! no stream, webhook or cursor sees it until then, and nothing else is made visible early.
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

/// Document 1, written by `a` and flushed on `b`.
fn a_flushed_write(a: &Engine, b: &Arc<Engine>) {
    insert(a, 1);
    pull(b, a);
    assert!(!b.flushed_reads.keeps_one_for_test(), "premise: flushed");
}

#[test]
fn a_small_window_is_readable_before_its_flush_and_no_consumer_sees_it() {
    for policy in [MergePolicy::Document, MergePolicy::Field] {
        let (a, b) = pair(policy);
        a_flushed_write(&a.engine, &b.engine);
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
            for id in streamed {
                assert!(held(&crash, id), "a stream delivered {id}, and the crash took it");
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
            b.engine.flushed_reads.keep_none_for_test();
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

/// A commit that goes to the disk itself takes every earlier one with it, and the flushed state moves with it: what had
/// landed is shown to consumers with no flush after it, which may never come.
#[test]
fn a_commit_that_is_flushed_itself_carries_what_had_landed() {
    type Commit = (&'static str, fn(&Engine));
    let commits: [Commit; 3] = [
        ("one writer alone", |b| {
            let txn = b.begin_write(WriterHolder::Write).unwrap();
            txn.open_table(tables::META).unwrap().insert("test", [1].as_slice()).unwrap();
            txn.commit().unwrap();
        }),
        ("one that asks to be flushed on its own", |b| {
            let mut txn = b.begin_write(WriterHolder::Ddl).unwrap();
            txn.commits_flushed();
            txn.open_table(tables::META).unwrap().insert("test", [2].as_slice()).unwrap();
            txn.commit().unwrap();
        }),
        ("a client's write", |b| insert(b, 50)),
    ];
    for (what, commit) in commits {
        let (a, b) = pair(MergePolicy::Document);
        insert(&a.engine, 1);
        let seen = before_the_flush({
            let b = Arc::clone(&b.engine);
            move || {
                assert!(b.flushed_reads.keeps_one_for_test(), "premise: one has landed");
                let fsyncs = b.fsyncs();
                commit(&b);
                let mut stream = b.watch(WatchScope::Cluster, from_start()).unwrap();
                let shown = ids(&drain(&b, &mut stream));
                (b.fsyncs() - fsyncs, shown.contains(&1), b.flushed_reads.keeps_one_for_test())
            }
        });
        pull(&b.engine, &a.engine);
        assert_eq!(seen.take(), Some((1, true, false)), "{what}");
    }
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
    a_flushed_write(&a.engine, &b.engine);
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
    // Consumers ask all the while, as on any busy member.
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

/// It is there from the first commit that is not flushed, whether or not a consumer ever asked, and let go by the flush.
#[test]
fn the_flushed_state_is_kept_until_the_flush_and_no_longer() {
    let (a, b) = pair(MergePolicy::Document);
    insert(&a.engine, 1);
    let kept = before_the_flush({
        let b = Arc::clone(&b.engine);
        move || b.flushed_reads.keeps_one_for_test()
    });
    pull(&b.engine, &a.engine);
    assert_eq!(kept.take(), Some(true));
    assert!(!b.engine.flushed_reads.keeps_one_for_test(), "let go at the flush");
}

/// The snapshot goes when the disk has answered, before the commit frees the pages the last state used, and nothing is
/// called flushed for it: a consumer that comes then waits for the commit to return. Until the answer none waits.
#[test]
fn the_flushed_state_is_let_go_by_the_disks_answer_and_nothing_is_shown_for_it() {
    type Flush = (&'static str, fn(&Engine));
    let flushes: [Flush; 2] =
        [("the flush at the barrier", |_| ()), ("a write of its own", |b| insert(b, 50))];
    for (what, flush) in flushes {
        let (a, b) = pair(MergePolicy::Document);
        a_flushed_write(&a.engine, &b.engine);
        let before = b.engine.position_and_witnessed().unwrap();
        insert(&a.engine, 2);
        let seen = Rc::new(RefCell::new(None));
        let _armed = before_the_flush({
            let (b, seen) = (Arc::clone(&b.engine), Rc::clone(&seen));
            move || {
                let syncing = Rc::new(RefCell::new(None));
                barrier_hooks::at(barrier_hooks::Point::Syncing, {
                    let (b, syncing) = (Arc::clone(&b), Rc::clone(&syncing));
                    move || {
                        let shown = std::thread::scope(|scope| {
                            scope.spawn(|| b.position_and_witnessed().unwrap()).join().unwrap()
                        });
                        *syncing.borrow_mut() = Some((b.flushed_reads.keeps_one_for_test(), shown));
                    }
                });
                barrier_hooks::at(barrier_hooks::Point::Synced, {
                    let b = Arc::clone(&b);
                    move || {
                        let kept = b.flushed_reads.keeps_one_for_test();
                        let asks = std::thread::spawn({
                            let b = Arc::clone(&b);
                            move || b.position_and_witnessed().unwrap()
                        });
                        std::thread::sleep(Duration::from_millis(50));
                        let waits = !asks.is_finished();
                        *seen.borrow_mut() = Some((syncing.take(), kept, waits, asks));
                    }
                });
                flush(&b);
            }
        });
        pull(&b.engine, &a.engine);
        let (syncing, kept, waits, asks) = seen.take().expect("premise: it was synced");
        assert_eq!(
            syncing,
            Some((true, before.clone())),
            "{what}: until then it is the state shown"
        );
        assert!(!kept, "{what}: let go");
        assert!(waits, "{what}: what landed is not called flushed before the commit has returned");
        let shown = asks.join().unwrap();
        assert_ne!(shown, before, "{what}: and is shown then");
    }
}

/// A commit that grows the file syncs it first, with redb's page state locked: a snapshot dropped at that sync waits for a
/// reader that waits for the same lock, for good. Readers all the while, and commits that grow the file each.
#[test]
fn a_file_that_grows_in_a_flush_stops_neither_the_flush_nor_a_reader() {
    // It has a time limit, and writes more than the check reads back in it.
    crate::capture::equivalence::not_in_this_test();
    let (a, b) = pair(MergePolicy::Document);
    let (done, over) = std::sync::mpsc::channel();
    let grown = std::thread::spawn({
        let (a, b) = (a.clone(), b.clone());
        move || {
            let stop = std::sync::atomic::AtomicBool::new(false);
            std::thread::scope(|scope| {
                for _ in 0..4 {
                    scope.spawn(|| {
                        while !stop.load(Ordering::SeqCst) {
                            b.engine.version_vector().unwrap();
                        }
                    });
                }
                let filler = "x".repeat(20_000);
                for id in 0..400 {
                    let doc = doc! {"_id": id, "v": format!("{id}{filler}")};
                    a.engine.insert(&orders(&a.engine), doc).unwrap();
                    pull(&b.engine, &a.engine);
                }
                stop.store(true, Ordering::SeqCst);
            });
            done.send(()).unwrap();
        }
    });
    over.recv_timeout(Duration::from_secs(120)).expect("a flush and a reader wait for each other");
    grown.join().unwrap();
}

/// The pages a landed commit replaced are free when the flush after it ends, as they are where no snapshot is kept. Freed
/// one flush later, every flush would write to space the file has not used.
#[test]
fn what_a_landed_commit_replaced_is_free_when_its_flush_ends() {
    let (a, b) = pair(MergePolicy::Document);
    let filler = "x".repeat(4_000);
    for id in 0..60 {
        a.engine.insert(&orders(&a.engine), doc! {"_id": id, "v": &filler}).unwrap();
    }
    pull(&b.engine, &a.engine);
    let flush = || {
        let mut txn = b.engine.begin_write(WriterHolder::Ddl).unwrap();
        txn.commits_flushed();
        txn.open_table(tables::META).unwrap().insert("test", [1].as_slice()).unwrap();
        txn.commit().unwrap();
    };
    for _ in 0..4 {
        flush();
    }
    for id in 0..60 {
        let replaced = doc! {"_id": id, "v": filler.replace('x', "y")};
        a.engine.replace(&orders(&a.engine), &DocId::Int64(id), replaced, false).unwrap();
    }
    let landed = early(&b.engine);
    pull(&b.engine, &a.engine);
    assert_eq!(early(&b.engine), landed + 1, "premise: it landed first");
    let after = b.engine.allocated_pages_for_test();
    flush();
    let later = b.engine.allocated_pages_for_test();
    assert!(after <= later + 8, "{} pages were left for the next flush to free", after - later);
}

/// The state kept is the one of before the first commit that waits, whatever lands beside it until the flush.
#[test]
fn a_second_landing_does_not_move_the_flushed_state() {
    let (a, b) = pair(MergePolicy::Document);
    a_flushed_write(&a.engine, &b.engine);
    b.engine.set_durability_fixed_window(Duration::from_millis(300));
    let before = b.engine.position_and_witnessed().unwrap();
    insert(&a.engine, 2);
    let landed = early(&b.engine);
    let seen = before_the_flush({
        let b = Arc::clone(&b.engine);
        move || {
            let second = std::thread::spawn({
                let b = Arc::clone(&b);
                move || {
                    let txn = b.begin_write(WriterHolder::Write).unwrap();
                    txn.open_table(tables::META).unwrap().insert("test", [1].as_slice()).unwrap();
                    txn.commit().unwrap();
                }
            });
            while early(&b) < landed + 2 {
                std::thread::sleep(Duration::from_millis(1));
            }
            let shown = b.position_and_witnessed().unwrap();
            let waits = !second.is_finished();
            (shown, waits, second)
        }
    });
    pull(&b.engine, &a.engine);
    let (shown, waits, second) = seen.take().unwrap();
    second.join().unwrap();
    assert!(waits, "premise: neither was flushed");
    assert_eq!(shown, before);
}

/// A peer is served no entry above the vector it was told: it would pass over it, and ask for it again.
#[test]
fn a_peer_is_served_nothing_that_is_not_flushed() {
    let (a, b) = pair(MergePolicy::Document);
    a_flushed_write(&a.engine, &b.engine);
    insert(&a.engine, 2);
    let seen = before_the_flush({
        let b = Arc::clone(&b.engine);
        move || {
            let told = b.version_vector().unwrap();
            let served = |held: Option<&kimmy_core::VersionVector>| {
                b.entries_for_peer_holding(Hlc::ZERO, 100, held, WalkScope::Background).unwrap()
            };
            let above = |entries: &[kimmy_core::OplogEntry]| {
                entries.iter().filter(|e| e.stamp.hlc > told.get(e.stamp.origin())).count()
            };
            let none = kimmy_core::VersionVector::new();
            // As a peer's pull is served, by the listener.
            let pulled = |held: Option<&kimmy_core::VersionVector>| {
                b.serve_entries_to_peer(Hlc::ZERO, 100, held, &[], None).unwrap()
            };
            let windows = [served(None), served(Some(&none)), pulled(None), pulled(Some(&none))];
            // A replay of a peer's own writes is of the newest state, and says so by its own name.
            let budget = crate::ExamineBudget::time(Duration::from_secs(60));
            let replayed = b.serve_replay_to_peer(Hlc::ZERO, 100, &none, budget).unwrap();
            (held(&b, 2), windows.map(|w| above(&w.entries)), above(&replayed.entries))
        }
    });
    pull(&b.engine, &a.engine);
    assert_eq!(seen.take(), Some((true, [0; 4], 1)), "readable, and in no window but a replay's");
    let after = b.engine.entries_for_peer(Hlc::ZERO, 100, WalkScope::Background).unwrap();
    assert_eq!(after.entries.iter().filter(|e| e.kind.is_document()).count(), 2, "flushed");
}

/// A handshake, a vector asked for by a peer and `/metrics` read the vector: none may wait for whoever holds the writer.
#[test]
fn a_consumer_never_waits_for_a_writer() {
    let (a, b) = pair(MergePolicy::Document);
    insert(&a.engine, 1);
    let seen = before_the_flush({
        let b = Arc::clone(&b.engine);
        move || {
            let (holds, held) = std::sync::mpsc::channel();
            let (answered, answer) = std::sync::mpsc::channel::<()>();
            let holder = std::thread::spawn({
                let b = Arc::clone(&b);
                move || {
                    let txn = b.begin_write(WriterHolder::Write).unwrap();
                    holds.send(()).unwrap();
                    // Until the vector was read, or for as long as says it never will be.
                    let in_time = answer.recv_timeout(Duration::from_secs(5)).is_ok();
                    txn.abort().unwrap();
                    in_time
                }
            });
            held.recv().unwrap();
            b.version_vector().unwrap();
            let _ = answered.send(());
            holder.join().unwrap()
        }
    });
    pull(&b.engine, &a.engine);
    assert_eq!(seen.take(), Some(true), "the vector was read only once the writer was let go");
}

/// What a row of the log says of its window ([`crate::engine::append_row`]), each asked for by itself: a transaction that
/// asks to be shown early is not where it holds an entry that is no document's, one of this member's own, or one held
/// for the entries before it.
#[test]
fn one_entry_of_another_kind_keeps_a_window_from_landing_early() {
    use crate::engine::{Position, append_oplog_at};
    let (a, b) = pair(MergePolicy::Document);
    insert(&a.engine, 1);
    let document = a
        .engine
        .entries_for_peer(Hlc::ZERO, 100, WalkScope::Background)
        .unwrap()
        .entries
        .pop()
        .unwrap();
    assert!(document.kind.is_document(), "premise");
    let lands_early = |what: &str, change: &dyn Fn(&mut kimmy_core::OplogEntry), position| {
        let mut entry = document.clone();
        change(&mut entry);
        let before = early(&b.engine);
        let mut txn = b.engine.begin_write(WriterHolder::Replication).unwrap();
        append_oplog_at(&txn, &entry, position).unwrap();
        txn.show_early();
        txn.commit().unwrap();
        let landed = early(&b.engine) - before;
        assert!(landed <= 1, "{what}");
        landed == 1
    };
    let own = b.engine.node_id();
    assert!(lands_early("a document", &|_| {}, Position::Raise));
    assert!(!lands_early("held", &|_| {}, Position::Hold));
    assert!(!lands_early("its own", &|e| e.stamp.node = own, Position::Raise));
    assert!(!lands_early(
        "a schema change",
        &|e| {
            e.kind = kimmy_core::OpKind::DropIndex;
            e.doc_id = None;
        },
        Position::Raise
    ));
}

/// A drop that has landed and is not flushed has taken the collection's name away, and the state a consumer reads still
/// holds the collection: it is looked up by the count that state was kept with, and found.
#[test]
fn a_collection_dropped_since_the_flushed_state_is_found_in_it() {
    let (a, b) = pair(MergePolicy::Document);
    b.engine.set_durability_fixed_window(Duration::from_millis(50));
    a_flushed_write(&a.engine, &b.engine);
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

/// The figures and the lookups a consumer judges by, each asked between a landing and its flush: what it answers is the
/// flushed state's.
#[test]
fn what_a_consumer_judges_by_is_of_the_flushed_state() {
    let (a, b) = pair(MergePolicy::Document);
    a_flushed_write(&a.engine, &b.engine);
    let facts = |b: &Engine| {
        (
            b.figure_vector().unwrap(),
            b.witnessed_vector().unwrap(),
            b.present_retention_pass().unwrap(),
            b.webhook_state_owed("shop", "orders").unwrap(),
        )
    };
    let before = facts(&b.engine);
    insert(&a.engine, 2);
    let stamp = a
        .engine
        .entries_for_peer(Hlc::ZERO, 100, WalkScope::Background)
        .unwrap()
        .entries
        .pop()
        .unwrap()
        .stamp;
    let seen = before_the_flush({
        let b = Arc::clone(&b.engine);
        move || (facts(&b), b.has_arrival(&stamp).unwrap(), b.has_oplog_entry(&stamp).unwrap())
    });
    pull(&b.engine, &a.engine);
    let (then, arrived, logged) = seen.take().unwrap();
    assert!(logged, "premise: the entry has landed");
    assert_eq!(then, before);
    assert!(!arrived, "it has no arrival position a consumer can hold");
    assert!(b.engine.has_arrival(&stamp).unwrap(), "until it is flushed");
}

/// What a semantic match is judged by: the collection of a name, the definition of its vectors and the vectors themselves,
/// each asked between the landing of a change of it and its flush.
#[test]
fn what_a_semantic_match_is_judged_by_is_of_the_flushed_state() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    let orders = engine.create_collection("shop", "orders").unwrap();
    let config = kimmy_core::VectorConfig {
        fields: vec!["text".into()],
        provider: kimmy_core::ProviderConfig::Byo {},
        dim: 2,
        metric: Default::default(),
        document_prefix: None,
        query_prefix: None,
        chunk: Default::default(),
    };
    engine.configure_vectors("shop", "orders", config).unwrap();
    engine.insert(&orders, bson::doc! { "_id": 1i64, "text": "x" }).unwrap();
    let shadow = engine.vector_collection("shop", "orders").unwrap().unwrap();
    let id = DocId::Int64(1);
    let put = |text: &str| {
        let read = engine.read_source(&orders, &id, &[]).unwrap().unwrap();
        let record = kimmy_core::VectorRecord {
            source: id.clone(),
            chunk: 0,
            source_hlc: read.stamp.hlc,
            source_node: read.stamp.node,
            source_epoch: read.stamp.epoch,
            source_lives: read.lives.clone(),
            marker: false,
            set: engine.new_vector_set(),
            vector: vec![1.0, 0.0],
            text: text.into(),
            config: None,
            source_oldest: read.oldest,
            text_fp: None,
        };
        engine.put_vectors_of_a_client(&orders, &shadow, &id, &[record]).unwrap();
    };
    let texts = |of: Vec<kimmy_core::VectorRecord>| -> Vec<String> {
        of.into_iter().map(|record| record.text).collect()
    };
    put("first");
    engine.set_durability(DurabilityClass::Coalesced, std::time::Duration::from_millis(5));

    let queued = engine.enter_active_writer();
    let seen = before_the_flush({
        let (engine, shadow, id) = (Arc::clone(&engine), shadow.clone(), id.clone());
        move || {
            let newest = engine.get_vectors(&shadow, &id).unwrap();
            (texts(newest), texts(engine.flushed_vectors(&shadow, &id).unwrap()))
        }
    });
    put("second");
    let (newest, flushed) = seen.take().expect("premise: the vectors shared a flush");
    assert_eq!(newest, ["second"], "premise: they have landed");
    assert_eq!(flushed, ["first"], "CLAIM: the flushed ones");
    assert_eq!(texts(engine.flushed_vectors(&shadow, &id).unwrap()), ["second"], "then those");

    let seen = before_the_flush({
        let engine = Arc::clone(&engine);
        move || {
            assert!(engine.resolve("shop", "orders").is_err(), "premise: the drop has landed");
            let of_the_name = engine.flushed_resolve("shop", "orders").map(|r| r.meta.id);
            let its_vectors = engine.flushed_vector_collection("shop", "orders").unwrap();
            (of_the_name.ok(), its_vectors.map(|meta| meta.id))
        }
    });
    engine.drop_collection("shop", "orders").unwrap();
    drop(queued);
    let found = seen.take().expect("premise: the drop shared a flush");
    assert_eq!(found, (Some(orders.id), Some(shadow.id)), "CLAIM: both stand in flushed state");
    assert!(engine.flushed_resolve("shop", "orders").is_err(), "and then neither");
}

/// **Every reader of the log takes flushed state, or is named here with why it need not** (ADR-303). A function of this
/// crate that opens the newest state itself and reads the log, its positions or its vectors is a finding until it is put
/// in one of these lists; so is one, in a file a stream or a webhook reads through, that opens it for anything, or asks
/// the catalogue or the register by a function that does ([`ASKS_THE_NEWEST`]). It sees no further than a function's own
/// text: a transaction or a database handed to it is its caller's to answer for.
#[test]
fn every_reader_of_the_log_is_flushed_or_named_here() {
    // Under the writer, or judged again under it, so that what they decide goes into a commit that carries every earlier
    // one to the disk; or at open, where nothing is unflushed.
    const FOR_A_COMMIT: &[(&str, &str)] = &[
        ("database_tombstone.rs", "sweep_collection"),
        ("engine.rs", "open_cleared_forced"),
        ("engine.rs", "rebuild_arrival_index_if_stale"),
        ("engine.rs", "rebuild_version_vector_if_stale"),
        ("engine.rs", "seed_collected_if_untracked"),
        ("engine.rs", "verify_version_vector_at_open"),
        ("gc.rs", "collect_oplog"),
        ("gc.rs", "keep_tombstones_the_log_holds"),
        ("gc.rs", "oplog_tail"),
        ("gc.rs", "trim_violation_rows"),
        ("live_walk.rs", "run"),
        ("loss_pending.rs", "rebuild_loss_pending_if_needed"),
        ("rewind.rs", "plan_field_documents"),
        ("rewind.rs", "rewind_to_with"),
        ("sync.rs", "append_replicated_ddl_recording"),
        ("sync.rs", "apply_out_loss_entry"),
        ("sync.rs", "apply_positioned_database_drop"),
        ("sync.rs", "apply_unpositioned_database_drop"),
        ("sync.rs", "release_ddl_mark_if_held"),
        ("violations_table.rs", "advance_violations_through"),
        ("violations_table.rs", "violations_backfill_scan"),
    ];
    // Between members. The digests and register states compared are of the newest state: a comparison that differs is asked
    // again. The vector a member is known by, its figure, and the window a pull is served are not among them: they are flushed.
    // A replay of a peer's own writes is: it is told once that this is all, and keeps what it is served.
    const BETWEEN_MEMBERS: &[(&str, &str)] = &[
        ("digest_probe.rs", "digest_answer"),
        ("digest_probe.rs", "digest_marks"),
        ("digest_probe.rs", "digest_plan"),
        ("register_detector.rs", "register_detector_answer_facts"),
        ("register_detector.rs", "register_detector_ask"),
        ("register_detector.rs", "register_detector_finding"),
        ("register_detector.rs", "register_detector_reply_with_state"),
        ("engine.rs", "count_probe_reading"),
        ("engine.rs", "newest_figure_vector"),
        ("sync.rs", "entries_for_peer_counting"),
        ("sync.rs", "held_marks_covered_by"),
        ("watch.rs", "read_oplog_budgeted"),
    ];
    // Beside a consumer's flushed state, where being ahead of it is safe.
    const AHEAD_IS_SAFE: &[(&str, &str)] = &[
        // What retention took, and what is held as state alone: ahead, they refuse a token or have a receiver read again
        // where the log could still have served it.
        ("engine.rs", "read_versions"),
        ("engine.rs", "state_held"),
    ];
    // What a client asks of this member as it stands (its violations, the entry of its own schema change), figures for
    // people, backups (whose copy is a store of its own), and what only tests and tools call.
    const REQUESTS_AND_TOOLS: &[(&str, &str)] = &[
        ("backup.rs", "backup_to"),
        ("conflict_winner.rs", "conflict_winner"),
        ("docs.rs", "live_unique_violations_from_oplog"),
        ("docs.rs", "live_unique_violations_from_table"),
        ("engine.rs", "has_oplog_entry"),
        ("engine.rs", "held_len"),
        ("engine.rs", "held_marks"),
        ("engine.rs", "held_orphans"),
        ("engine.rs", "last_oplog_hlc"),
        ("engine.rs", "oldest_retained"),
        ("engine.rs", "oplog_collected_figure"),
        ("engine.rs", "oplog_entries"),
        ("engine.rs", "oplog_entry"),
        ("faults.rs", "collect_the_oplog_of_for_test"),
        ("register_detector.rs", "register_state_hash_ignoring_sweep_for_test"),
        ("watch.rs", "arrival_tail_start"),
        ("watch.rs", "check_resume_point"),
        ("watch.rs", "current_tail"),
        ("watch.rs", "read_arrival_from"),
    ];
    const READ_THROUGH: &[&str] = &["watch.rs", "late_drop.rs", "conflict_winner.rs"];
    const ASKS_THE_NEWEST: &[&str] = &[
        ".collection_by_id(",
        ".get_collection(",
        ".resolve(",
        ".get(coll",
        "self.ended_at(",
        "self.database_dropped_at(",
    ];
    const READS_THE_LOG: &[&str] = &[
        "tables::OPLOG",
        "read_versions",
        "_vector_in(",
        "_figure_in(",
        "state_held_in(",
        "digest_marks_in(",
        "read_store_snapshot(",
        "_linear_in(",
    ];
    fn fn_name(line: &str) -> Option<&str> {
        let line = line.trim_start();
        let before = line.find("fn ")?;
        let header = &line[..before];
        let words = ["pub", "async", "const", "unsafe"];
        header
            .split_whitespace()
            .all(|word| word.starts_with("pub(") || words.contains(&word))
            .then(|| line[before + 3..].split(|c: char| !c.is_alphanumeric() && c != '_').next())?
    }
    let mut found = Vec::new();
    for path in crate::source_files::all() {
        let name = path.file_name().unwrap().to_string_lossy().to_string();
        if !name.ends_with(".rs") || name.ends_with("_tests.rs") || name.ends_with("_bench.rs") {
            continue;
        }
        let source = std::fs::read_to_string(&path).unwrap();
        let mut functions: Vec<(String, String)> = Vec::new();
        for line in source.lines() {
            if line.contains("mod ") && line.contains("tests {") && !line.starts_with(' ') {
                break;
            }
            if line.trim_start().starts_with("//") {
                continue;
            }
            if let Some(function) = fn_name(line) {
                functions.push((function.to_string(), String::new()));
            }
            if let Some((_, body)) = functions.last_mut() {
                body.push_str(line);
                body.push('\n');
            }
        }
        for (function, body) in functions {
            let newest = body.contains("begin_read()") || body.contains("newest_read()");
            let of_the_log = READS_THE_LOG.iter().any(|read| body.contains(read));
            let of_a_stream = READ_THROUGH.contains(&name.as_str());
            let asks = name == "watch.rs" && ASKS_THE_NEWEST.iter().any(|ask| body.contains(ask));
            if (newest && (of_the_log || of_a_stream)) || asks {
                found.push((name.clone(), function));
            }
        }
    }
    let named: std::collections::BTreeSet<(String, String)> =
        [FOR_A_COMMIT, BETWEEN_MEMBERS, AHEAD_IS_SAFE, REQUESTS_AND_TOOLS]
            .concat()
            .into_iter()
            .map(|(file, function)| (file.to_string(), function.to_string()))
            .collect();
    let found: std::collections::BTreeSet<_> = found.into_iter().collect();
    assert_eq!(
        found.difference(&named).collect::<Vec<_>>(),
        Vec::<&(String, String)>::new(),
        "these read the newest state: take `Engine::consumer_read`, or name them here with why not"
    );
    assert_eq!(
        named.difference(&found).collect::<Vec<_>>(),
        Vec::<&(String, String)>::new(),
        "named here, and no longer a reader of the newest state"
    );
}
