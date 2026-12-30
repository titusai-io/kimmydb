//! When checkpoints are made, by the thread that makes them, and who waits for one.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::time::{Duration, Instant};

use bson::doc;

use super::checkpoint::{CROWDED, DIRTY_BYTES, IDLE, pause};
use super::hooks::SMALL;
use super::in_a_test::{Hooks, with};
use crate::engine::WriterHolder;
use crate::error::StorageError;
use crate::faults::copy_a_live_store;
use crate::meta::CollectionMeta;
use crate::tables::META;
use crate::wal::Shape;
use crate::{Engine, OpenOptions};

fn file(dir: &Path) -> PathBuf {
    dir.join("kimmy.redb")
}

fn until(what: &str, limit: Duration, is: impl Fn() -> bool) {
    let from = Instant::now();
    while !is() {
        assert!(from.elapsed() < limit, "{what}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn insert(e: &Engine, coll: &CollectionMeta, id: i64, bytes: usize) {
    e.insert(coll, doc! { "_id": id, "pad": "x".repeat(bytes) }).unwrap();
}

/// Run `f` on an engine whose checkpoints are made by a thread, as a node's are, and stop that thread after it.
fn scheduled(hooks: Hooks, f: impl FnOnce(&Arc<Engine>, &CollectionMeta)) {
    scheduled_with(hooks, &OpenOptions::new(), f);
}

/// [`scheduled`], with what the open is asked for.
fn scheduled_with(
    hooks: Hooks,
    options: &OpenOptions,
    f: impl FnOnce(&Arc<Engine>, &CollectionMeta),
) {
    let dir = tempfile::tempdir().unwrap();
    let e = Arc::new(with(hooks, || Engine::open_with(&file(dir.path()), options).unwrap()));
    let coll = e.create_collection("shop", "orders").unwrap();
    let keeps = std::thread::spawn({
        let e = Arc::clone(&e);
        move || e.keep_checkpoints()
    });
    until("the thread starts", Duration::from_secs(20), || e.log.checkpoints().scheduled());
    f(&e, &coll);
    e.stop_walks();
    keeps.join().unwrap().unwrap();
    assert_eq!(e.log.load().uncovered().commits, 0, "the last one is made at the stop");
    assert_eq!(e.log.load().log_use(), 0, "and lets the log go");
}

/// A build that is refused writes many pages, which are no commit's. If they counted as the commits' own, every one after it
/// would be charged a multiple of what it changes.
#[test]
fn what_an_aborted_transaction_wrote_is_not_charged_to_the_commits_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let hooks = Hooks { shape: Some(Shape::default()), ..Default::default() };
    let e = with(hooks, || Engine::open_with_cache(&file(dir.path()), Some(4 << 20)).unwrap());
    let coll = e.create_collection("shop", "orders").unwrap();
    let load = |from: i64| {
        for from in (from..from + 2_000).step_by(100) {
            let docs = (from..from + 100).map(|n| {
                doc! { "_id": n.wrapping_mul(0x9E37_79B9_7F4A_7C15_u64 as i64), "pad": "x".repeat(300) }
            });
            e.insert_many(&coll, docs.collect()).unwrap();
        }
        assert!(e.log.load().uncovered().dirty > 8 << 20, "premise: enough to measure");
        e.checkpoint().unwrap();
        e.log.load().changed(1000)
    };
    let before = load(0);
    for by_a_drop in [true, false] {
        let written = e.log.written();
        let txn = e.begin_write(WriterHolder::IndexBuild).unwrap();
        txn.hold_as_barrier(crate::capture::Barrier::IndexBuild);
        {
            let mut table = txn.open_table(META).unwrap();
            for n in 0..4_000 {
                table.insert(format!("test-{n}").as_str(), [7; 8 << 10].as_slice()).unwrap();
            }
        }
        assert!(e.log.written() - written > 16 << 20, "premise: its pages did not fit in memory");
        if by_a_drop {
            drop(txn)
        } else {
            txn.abort().unwrap()
        }
        let after = load(if by_a_drop { 2_000 } else { 4_000 });
        assert!(after <= 2 * before.max(1000), "{before} thousandths before, and {after} after it");
    }
}

/// Writers wait for the disk only while somebody has it do something: from where they let time pass a checkpoint is due,
/// whatever the estimate of the pages says.
#[test]
fn a_checkpoint_is_due_whenever_writers_let_time_pass() {
    for (thousandths, holds) in [(100_000, true), (1_000, true), (10, false)] {
        let dir = tempfile::tempdir().unwrap();
        let hooks = Hooks { held: Some(16 << 20), ..Default::default() };
        let hooks = Hooks { shape: Some(Shape::default()), ..hooks };
        let e = with(hooks, || Engine::open(&file(dir.path())).unwrap());
        let coll = e.create_collection("shop", "orders").unwrap();
        e.checkpoint().unwrap();
        let load = e.log.load();
        for _ in 0..40 {
            load.measured(8 << 20, (8 << 20) * thousandths / 1000);
        }
        let mut waits = false;
        for from in 0..40 {
            let docs = (0..100).map(|n| doc! { "_id": from * 100 + n, "v": 1 });
            e.insert_many(&coll, docs.collect()).unwrap();
            let used = e.log.checkpoints().used(load);
            waits |= used > CROWDED;
            assert!(used < CROWDED || e.log.checkpoints().is_due(load), "{thousandths}: {used}");
        }
        assert!(load.uncovered().dirty > 16 << 20, "premise: by the rows alone it is full");
        // A purge changes few pages for many rows, and is charged for the pages.
        assert_eq!(waits, holds, "{thousandths} thousandths");
        assert!(e.checkpoint().unwrap());
        assert!(!e.log.checkpoints().is_due(load), "nothing is left to write");
    }
}

/// An estimate that is far too high slows nobody down for long: it is measured again by every checkpoint.
#[test]
fn an_estimate_that_is_far_too_high_does_not_last() {
    let hooks = Hooks { held: Some(16 << 20), ..Default::default() };
    scheduled(Hooks { shape: Some(Shape::default()), ..hooks }, |e, coll| {
        until("a quiet store", 4 * IDLE, || e.log.load().uncovered().commits == 0);
        let load = e.log.load();
        load.measured(8 << 20, 800 << 20);
        assert_eq!(load.changed(1000), 100_000);
        let begun = Instant::now();
        let (mut id, mut disk) = (0, Duration::ZERO);
        while load.changed(1000) > 5_000 {
            let before = Instant::now();
            insert(e, coll, id, 300);
            id += 1;
            let took = before.elapsed();
            // A writer is charged what the disk was seen to take, up to `OWED`, so with a slow one a long wait is right. The
            // first one finds nothing to wait for but the disk.
            disk = disk.max(e.log.checkpoints().file().time_for(16 << 20));
            let slow = disk > IDLE / 10;
            // The wait for a store to be quiet is what they would need if none were due.
            assert!(
                slow || id == 1 || took < IDLE / 2,
                "document {id} took {took:?}, 16 MiB {disk:?}"
            );
            let most = if slow { 12 } else { 6 } * IDLE;
            assert!(begun.elapsed() < most, "after {id} documents: {}", load.changed(1000));
        }
    });
}

/// An index build waits for the disk for a part of the time that its request has, and then takes the writer all the same. What
/// it waits is no step of the class that asks.
#[test]
fn a_barrier_leaves_its_request_time_for_the_writer() {
    use crate::class_step::{ClassCell, Phase, StepClock, scope};
    let stuck = Arc::new(AtomicBool::new(false));
    scheduled(Hooks { stuck: Some(Arc::clone(&stuck)), ..Default::default() }, |e, coll| {
        a_checkpoint_gets_stuck(e, coll, &stuck);
        let cell = ClassCell::leak(
            Arc::new(crate::class_step::MonotonicClock::new()) as Arc<dyn StepClock>
        );
        cell.set_phase(Phase::Local);
        let budget = Duration::from_secs(6);
        let begun = Instant::now();
        std::thread::scope(|threads| {
            let asks = threads.spawn(|| {
                let asks = crate::engine::with_write_wait_budget(budget, async {
                    e.begin_write_of_a_barrier(WriterHolder::IndexBuild).map(drop)
                });
                tokio::runtime::Builder::new_current_thread()
                    .build()
                    .unwrap()
                    .block_on(scope(cell, asks))
            });
            until("the class waits at the writer", budget / 2, || {
                cell.phase() == Phase::WriterGate
            });
            asks.join().unwrap().unwrap();
        });
        let took = begun.elapsed();
        assert!(took >= budget / 2, "premise: it waited for the disk: {took:?}");
        assert!(took < budget * 7 / 8, "it left its request no time: {took:?} of {budget:?}");
        assert_eq!(cell.phase(), Phase::Local);
        stuck.store(false, SeqCst);
    });
}

/// Have a checkpoint of one small write on its way to a disk that does not end it while `stuck` is set. The write comes before
/// that: the first one after a checkpoint can make the file longer, and with no checkpoint on its way it syncs that itself.
fn a_checkpoint_gets_stuck(e: &Engine, coll: &CollectionMeta, stuck: &AtomicBool) {
    until("a quiet store", 4 * IDLE, || {
        e.log.load().log_use() == 0 && !e.log.checkpoints().file().backlog().flushing
    });
    insert(e, coll, -1, 10);
    stuck.store(true, SeqCst);
    until("a checkpoint begins", 4 * IDLE, || e.log.checkpoints().file().backlog().flushing);
}

#[test]
fn a_checkpoint_is_made_once_enough_of_the_log_was_written() {
    scheduled(Hooks::default(), |e, coll| {
        let begun = Instant::now();
        let checkpoints = e.fsyncs() - e.commits();
        // An eighth of the ring of a test build, and more.
        for id in 0..6 {
            insert(e, coll, id, 100_000);
        }
        until("a checkpoint", IDLE / 2, || e.fsyncs() - e.commits() > checkpoints);
        until("the log is let go", IDLE / 2, || e.log.load().log_use() < 50);
        assert!(begun.elapsed() < IDLE, "and not because the store was quiet");
    });
}

#[test]
fn a_quiet_store_gets_its_checkpoint_after_a_while_and_no_second_one() {
    scheduled(Hooks::default(), |e, coll| {
        insert(e, coll, 1, 10);
        assert!(e.log.load().uncovered().commits > 0, "premise: one write is no reason by itself");
        until("a checkpoint", 4 * IDLE, || e.log.load().uncovered().commits == 0);
        until("its end", IDLE, || e.log.load().log_use() == 0);
        let fsyncs = e.fsyncs();
        std::thread::sleep(IDLE + IDLE / 5);
        assert_eq!(e.fsyncs(), fsyncs, "nothing was committed since, and nothing is written");
    });
}

/// The disk takes very long for a checkpoint: clients write on, no other one is begun, and the log keeps what it holds.
#[test]
fn no_client_waits_for_a_checkpoint_and_none_is_begun_beside_one() {
    let stuck = Arc::new(AtomicBool::new(false));
    scheduled(Hooks { stuck: Some(Arc::clone(&stuck)), ..Default::default() }, |e, coll| {
        a_checkpoint_gets_stuck(e, coll, &stuck);
        for id in 0..6 {
            insert(e, coll, id, 100_000);
        }
        let flushing = || e.log.checkpoints().file().backlog().flushing;
        let used = e.log.load().log_use();
        let begun = Instant::now();
        for id in 10..60 {
            insert(e, coll, id, 100);
        }
        let took = begun.elapsed();
        let (made, asked) = (e.checkpoint().unwrap(), begun.elapsed() - took);
        assert!(flushing(), "premise: it was on its way all the while");
        assert!(!made && asked < IDLE, "another is refused, and at once");
        assert!(
            e.log.load().log_use() >= used,
            "nothing of the log is let go before it is durable"
        );
        stuck.store(false, SeqCst);
        until("the log is let go", 2 * IDLE, || e.log.load().log_use() < used);
    });
}

/// Much to write is no reason to wait as long as there is room for it, whoever wants the writer.
#[test]
fn nobody_waits_for_a_checkpoint_while_there_is_room() {
    let stuck = Arc::new(AtomicBool::new(false));
    let hooks = Hooks {
        stuck: Some(Arc::clone(&stuck)),
        shape: Some(Shape::default()),
        ..Default::default()
    };
    scheduled(hooks, |e, coll| {
        a_checkpoint_gets_stuck(e, coll, &stuck);
        // The first of these are in the checkpoint that is stuck, and enough of them come after it.
        let mut id = 0;
        while !e.log.checkpoints().file().backlog().flushing
            || e.log.load().uncovered().dirty < DIRTY_BYTES
        {
            let docs = (0..300).map(|i| doc! { "_id": id * 1000 + i, "v": i }).collect();
            e.insert_many(coll, docs).unwrap();
            id += 1;
            assert!(id < 1_000, "premise: there is much to write");
        }
        for holder in [
            WriterHolder::Write,
            WriterHolder::Bulk,
            WriterHolder::Replication,
            WriterHolder::Drop,
            WriterHolder::Retention,
            WriterHolder::IndexBuild,
        ] {
            let begun = Instant::now();
            drop(e.begin_write(holder).unwrap());
            assert!(begun.elapsed() < Duration::from_secs(1), "{holder:?} waits for nothing");
        }
        stuck.store(false, SeqCst);
    });
}

/// Where there is no room, a request gives up when its time is over, and the writer is free all that while. A stop ends the wait.
#[test]
fn a_write_that_finds_no_room_waits_without_the_writer_and_gives_up_in_time() {
    let stuck = Arc::new(AtomicBool::new(false));
    scheduled(Hooks { stuck: Some(Arc::clone(&stuck)), ..Default::default() }, |e, coll| {
        a_checkpoint_gets_stuck(e, coll, &stuck);
        let mut id = 0;
        while e.log.load().log_use() < 750 {
            insert(e, coll, id, 100_000);
            id += 1;
            assert!(id < 100, "premise: the ring is full but for a segment");
        }
        let held = e.writer_gate_acquisitions();
        let budget = Duration::from_millis(300);
        let begun = Instant::now();
        let refused = tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(
            crate::engine::with_write_wait_budget(budget, async {
                e.begin_write(WriterHolder::Write).err()
            }),
        );
        assert!(matches!(refused, Some(StorageError::WriterBusy { .. })), "{refused:?}");
        assert!(begun.elapsed() >= budget && begun.elapsed() < 10 * budget);
        assert_eq!(
            e.writer_gate_acquisitions(),
            held,
            "it did not take the writer to wait with it"
        );

        let begun = Instant::now();
        assert!(!e.log.make_way(None, &|| true));
        assert!(begun.elapsed() < budget, "a stop ends the wait");
        stuck.store(false, SeqCst);
        assert!(e.log.make_way(None, &|| false), "there is room once the checkpoint is durable");
        insert(e, coll, id, 100);
    });
}

/// Writers that are faster than the disk wait for it, and not with the writer. If they did, one of them would hold it for as
/// long as the disk takes for all that is held in memory, or for what the ring has.
#[test]
fn a_disk_that_is_slower_than_the_writers_does_not_make_anybody_hold_the_writer() {
    // The 16 MiB that may be held take it 6 s.
    let hooks = Hooks {
        seeks: Some(Duration::from_micros(1500)),
        held: Some(16 << 20),
        shape: Some(Shape { segment_bytes: 4 << 20, ..SMALL }),
        ..Default::default()
    };
    scheduled(hooks, |e, coll| {
        let ends = Instant::now() + Duration::from_secs(12);
        let written = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for writer in 0..4i64 {
                let written = &written;
                scope.spawn(move || {
                    let mut n = writer;
                    while Instant::now() < ends {
                        let docs = (0..200).map(|_| {
                            n += 4;
                            // Every document is on a page of its own.
                            doc! { "_id": n.wrapping_mul(0x9E37_79B9_7F4A_7C15_u64 as i64), "pad": "x".repeat(300) }
                        });
                        e.insert_many(coll, docs.collect()).unwrap();
                        written.fetch_add(200, SeqCst);
                    }
                });
            }
        });
        let longest = e.writer_hold_max();
        println!("{} documents, and the longest hold was {longest:?}", written.load(SeqCst));
        assert!(e.log.checkpoints().file().written() > 16 << 20, "premise: more than may be held");
        // Half of what the disk takes for all that may be held. A busy machine alone has made it a second.
        assert!(longest < Duration::from_secs(3), "the writer was held for {longest:?}");
    });
}

/// A small member asks for less than a large one, and on a disk that is slower than its writers it never holds much more than
/// that: what one write adds, and no more.
#[test]
fn a_member_holds_no_more_for_the_file_than_its_open_asked_for() {
    const MAY: usize = 8 << 20;
    let hooks = || Hooks {
        seeks: Some(Duration::from_micros(500)),
        shape: Some(Shape::default()),
        ..Default::default()
    };
    let most_held = |options: &OpenOptions, may: usize| {
        let most = AtomicUsize::new(0);
        scheduled_with(hooks(), options, |e, coll| {
            assert_eq!(e.may_hold_for_the_file(), may);
            let ends = Instant::now() + Duration::from_secs(5);
            std::thread::scope(|scope| {
                for writer in 0..4i64 {
                    // UNSUPERVISED: joined at the end of the scope, in this test.
                    scope.spawn(move || {
                        let mut n = writer;
                        while Instant::now() < ends {
                            let docs = (0..20).map(|_| {
                                n += 4;
                                doc! { "_id": n.wrapping_mul(0x9E37_79B9_7F4A_7C15_u64 as i64), "pad": "x".repeat(20_000) }
                            });
                            e.insert_many(coll, docs.collect()).unwrap();
                        }
                    });
                }
                while Instant::now() < ends {
                    most.fetch_max(e.commit_log_reading().held_bytes as usize, SeqCst);
                    std::thread::sleep(Duration::from_millis(1));
                }
            });
        });
        most.into_inner()
    };
    let small = most_held(&OpenOptions::new().held_for_the_file(MAY), MAY);
    assert!(small > MAY / 4, "premise: the disk is behind, {small}");
    assert!(small <= MAY + (1 << 20), "{small} bytes were held where {MAY} may be");
    let large = most_held(&OpenOptions::new(), 256 << 20);
    assert!(large > 2 * MAY, "premise: without being asked it holds more, {large}");
}

/// An index drop is a durable commit of the database file, which has to wait for everything before it.
#[test]
fn a_commit_that_waits_for_the_disk_waits_without_the_writer_first() {
    let hooks = Hooks { seeks: Some(Duration::from_millis(5)), ..Default::default() };
    scheduled(Hooks { shape: Some(Shape::default()), ..hooks }, |e, coll| {
        e.create_collection("shop", "empty").unwrap();
        let by_v = vec![kimmy_core::IndexField::ascending("v")];
        e.create_index("shop", "empty", by_v, false, Some("by_v".into())).unwrap();
        let flushing = || e.log.checkpoints().file().backlog().flushing;
        for from in (0i64..).step_by(200).take_while(|_| !flushing()) {
            let docs = (from..from + 200)
                .map(|n| doc! { "_id": n.wrapping_mul(0x9E37_79B9_7F4A_7C15_u64 as i64), "pad": "x".repeat(300) });
            e.insert_many(coll, docs.collect()).unwrap();
        }
        let before = e.writer_hold_max();
        let begun = Instant::now();
        assert!(e.drop_index("shop", "empty", "by_v").unwrap());
        let (took, longest) = (begun.elapsed(), e.writer_hold_max());
        println!("the drop took {took:?}, the longest hold {longest:?}, and {before:?} before it");
        assert!(took > Duration::from_secs(1), "premise: it waited for the disk: {took:?}");
        assert!(longest < took / 4, "the writer was held for {longest:?} of {took:?}");
    });
}

/// What the next checkpoint has to write slows writers down before it could fill the memory that may be held for the file,
/// and what makes one due does not.
#[test]
fn writers_let_time_pass_before_the_next_checkpoint_fills_what_may_be_held() {
    scheduled(Hooks::default(), |e, _| {
        until("a quiet store", 4 * IDLE, || e.log.load().uncovered().commits == 0);
        let checkpoints = e.log.checkpoints();
        let limit = checkpoints.file().backlog().limit as u64;
        let waits = |dirty| pause(checkpoints.held_use(dirty));
        assert_eq!(waits(0), Duration::ZERO);
        assert_eq!(waits(2 * DIRTY_BYTES), Duration::ZERO);
        assert!(waits(limit * 4 / 5) > Duration::ZERO);
        assert!(waits(limit) > waits(limit * 4 / 5));
    });
}

/// What is committed while a checkpoint is on its way is not in it: that part of the log is kept when it is durable, however
/// much is written after.
#[test]
fn a_checkpoint_lets_go_of_no_commit_made_while_it_was_on_its_way() {
    let (dir, copy) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let stuck = Arc::new(AtomicBool::new(false));
    let hooks = Hooks { stuck: Some(Arc::clone(&stuck)), ..Default::default() };
    let e = with(hooks, || Engine::open(&file(dir.path())).unwrap());
    let coll = e.create_collection("shop", "orders").unwrap();
    e.checkpoint().unwrap();
    insert(&e, &coll, 0, 10);
    stuck.store(true, SeqCst);
    let mut next = 1;
    std::thread::scope(|scope| {
        let checkpoint = scope.spawn(|| e.checkpoint().unwrap());
        until("the checkpoint is on its way", IDLE, || {
            e.log.checkpoints().file().backlog().flushing && e.log.load().uncovered().commits == 0
        });
        // More than a segment of a test build's ring.
        while e.log.load().log_use() < 450 {
            insert(&e, &coll, next, 100_000);
            next += 1;
        }
        stuck.store(false, SeqCst);
        assert!(checkpoint.join().unwrap(), "premise: it was made");
    });
    // Round the ring. A log that kept what it has to is full before that, and a commit is a barrier then.
    while e.log.load().uncovered().commits > 0 && e.log.load().log_use() < 1100 {
        insert(&e, &coll, next, 100_000);
        next += 1;
    }
    copy_a_live_store(&file(dir.path()), &file(copy.path()));
    let again = Engine::open(&file(copy.path())).unwrap();
    let coll = again.get_collection("shop", "orders").unwrap();
    for id in 0..next {
        let held = again.get(&coll, &kimmy_core::DocId::Int64(id)).unwrap();
        assert!(held.is_some(), "document {id} was acknowledged");
    }
}
