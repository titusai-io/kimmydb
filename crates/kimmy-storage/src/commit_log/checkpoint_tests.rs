//! When checkpoints are made, by the thread that makes them, and who waits for one.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::time::{Duration, Instant};

use bson::doc;

use super::checkpoint::{BACKGROUND, DIRTY_BYTES, IDLE, pause};
use super::in_a_test::{Hooks, with};
use crate::Engine;
use crate::engine::WriterHolder;
use crate::faults::copy_a_live_store;
use crate::meta::CollectionMeta;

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
    let dir = tempfile::tempdir().unwrap();
    let e = Arc::new(with(hooks, || Engine::open(&file(dir.path())).unwrap()));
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
        until("a quiet store", 4 * IDLE, || e.log.load().uncovered().commits == 0);
        stuck.store(true, SeqCst);
        for id in 0..6 {
            insert(e, coll, id, 100_000);
        }
        let flushing = || e.log.checkpoints().file().backlog().flushing;
        until("a checkpoint begins", IDLE, flushing);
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

/// What has no client behind it waits while there is much to write, until a checkpoint is made or the node stops.
#[test]
fn retention_a_purge_and_an_index_build_wait_for_a_checkpoint_and_a_client_does_not() {
    let stuck = Arc::new(AtomicBool::new(false));
    scheduled(Hooks { stuck: Some(Arc::clone(&stuck)), ..Default::default() }, |e, coll| {
        until("a quiet store", 4 * IDLE, || e.log.load().uncovered().commits == 0);
        stuck.store(true, SeqCst);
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
        for holder in [WriterHolder::Write, WriterHolder::Bulk, WriterHolder::Replication] {
            let begun = Instant::now();
            e.log.make_way(holder, &|| false);
            assert!(begun.elapsed() < Duration::from_secs(1), "{holder:?} waits for nothing");
        }
        let background = [WriterHolder::Drop, WriterHolder::Retention, WriterHolder::IndexBuild];
        let went_on = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for holder in background {
                let went_on = &went_on;
                scope.spawn(move || {
                    e.log.make_way(holder, &|| false);
                    went_on.fetch_add(1, SeqCst);
                });
            }
            // One that is told to stop goes on by itself.
            let begun = Instant::now();
            scope.spawn(move || {
                e.log.make_way(WriterHolder::Drop, &|| true);
                assert!(begun.elapsed() < BACKGROUND / 2, "a stop ends the wait");
            });
            std::thread::sleep(Duration::from_millis(300));
            assert_eq!(went_on.load(SeqCst), 0, "each of {background:?} waits");
            stuck.store(false, SeqCst);
            until("they go on", BACKGROUND - Duration::from_secs(2), || went_on.load(SeqCst) == 3);
        });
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
