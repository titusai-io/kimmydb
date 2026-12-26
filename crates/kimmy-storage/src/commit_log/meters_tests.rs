//! What the readings of the commit log say, on a store that does what they are for.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::time::{Duration, Instant};

use bson::doc;
use kimmy_core::DocId;

use super::in_a_test::{Hooks, with};
use super::meters::{CommitLogReading, LogWait};
use crate::Engine;
use crate::engine::WriterHolder;
use crate::faults::copy_a_live_store;
use crate::log_capture::logged;
use crate::meta::CollectionMeta;
use crate::wal::tests::disk::{Call, Disk};

fn file(dir: &Path) -> PathBuf {
    dir.join("kimmy.redb")
}

fn open(dir: &Path) -> (Engine, CollectionMeta) {
    let e = Engine::open(&file(dir)).unwrap();
    let coll = e.create_collection("shop", "orders").unwrap();
    (e, coll)
}

fn insert(e: &Engine, coll: &CollectionMeta, id: i64, bytes: usize) {
    e.insert(coll, doc! { "_id": id, "pad": "x".repeat(bytes) }).unwrap();
}

fn until(what: &str, is: impl Fn() -> bool) {
    let from = Instant::now();
    while !is() {
        assert!(from.elapsed() < Duration::from_secs(30), "{what}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// A disk that takes no sync until this goes, on a panic too: or a thread that waits for the disk would never end.
struct Stuck<'a>(&'a AtomicBool);

impl<'a> Stuck<'a> {
    fn on(stuck: &'a AtomicBool) -> Self {
        stuck.store(true, SeqCst);
        Self(stuck)
    }
}

impl Drop for Stuck<'_> {
    fn drop(&mut self) {
        self.0.store(false, SeqCst);
    }
}

/// Ends the thread that makes the checkpoints, on a panic too.
struct Stops<'a>(&'a Engine);

impl Drop for Stops<'_> {
    fn drop(&mut self) {
        self.0.stop_walks();
    }
}

fn waited(read: &CommitLogReading, why: LogWait) -> u64 {
    read.waited_us[why.slot()]
}

#[test]
fn a_commit_adds_to_the_log_and_a_checkpoint_takes_it_off_once_it_is_durable() {
    let dir = tempfile::tempdir().unwrap();
    let stuck = Arc::new(AtomicBool::new(false));
    let hooks = Hooks { stuck: Some(Arc::clone(&stuck)), ..Default::default() };
    let (e, coll) = with(hooks, || open(dir.path()));
    e.checkpoint().unwrap();
    let before = e.commit_log_reading();
    assert_eq!((before.uncovered_bytes, before.size_bytes), (0, 4 << 20), "a test's ring");
    assert_eq!(before.applied_at_open, 0);
    assert!(!before.blocks_missing);

    insert(&e, &coll, 1, 100_000);
    let one = e.commit_log_reading();
    assert!((100_000..200_000).contains(&one.uncovered_bytes), "{}", one.uncovered_bytes);
    assert_eq!(one.appends.count, before.appends.count + 1);
    assert!(one.appends.sum_us > before.appends.sum_us);
    assert_eq!(one.checkpoints, before.checkpoints);

    // It is begun and not durable: the log is as full as before, and it has taken no time that is known.
    std::thread::scope(|s| {
        let disk = Stuck::on(&stuck);
        // UNSUPERVISED: joined below, in this test.
        let made = s.spawn(|| e.checkpoint());
        until("a checkpoint begins", || e.log.load().uncovered().commits == 0);
        until("its pages are held", || e.commit_log_reading().held_bytes > 0);
        let begun = e.commit_log_reading();
        assert_eq!(begun.uncovered_bytes, one.uncovered_bytes, "a crash now needs all of it");
        assert_eq!(begun.checkpoints, before.checkpoints);
        std::thread::sleep(Duration::from_millis(60));
        drop(disk);
        assert!(made.join().unwrap().unwrap());
    });
    let after = e.commit_log_reading();
    assert_eq!((after.uncovered_bytes, after.held_bytes), (0, 0));
    assert_eq!(after.checkpoints.count, before.checkpoints.count + 1);
    let took = after.checkpoints.sum_us - before.checkpoints.sum_us;
    assert!(took >= 60_000, "its time ends when it is durable: {took} us");
    assert_eq!(after.waited_us, [0; LogWait::COUNT], "nobody waited");
    assert_eq!(after.checkpoint_failures, 0);
}

#[test]
fn a_commit_that_finds_the_ring_full_is_no_append_and_its_time_is_counted() {
    let dir = tempfile::tempdir().unwrap();
    let (e, coll) = open(dir.path());
    e.checkpoint().unwrap();
    // One that is too large for a frame has not been kept waiting for room.
    insert(&e, &coll, -1, 600 << 10);
    let before = e.commit_log_reading();
    assert_eq!(waited(&before, LogWait::NoRoom), 0);
    // No thread makes checkpoints here, so the ring fills.
    let mut id = 0;
    while waited(&e.commit_log_reading(), LogWait::NoRoom) == 0 {
        assert_eq!(e.commit_log_reading().appends.count, before.appends.count + id as u64);
        insert(&e, &coll, id, 200_000);
        id += 1;
        assert!(id < 100, "premise: the ring gets full");
    }
    let full = e.commit_log_reading();
    assert_eq!(full.appends.count, before.appends.count + id as u64 - 1);
    assert_eq!(full.uncovered_bytes, 0, "that commit made everything durable");
}

#[test]
fn a_write_held_back_says_for_what() {
    let dir = tempfile::tempdir().unwrap();
    let stuck = Arc::new(AtomicBool::new(false));
    let hooks = Hooks { stuck: Some(Arc::clone(&stuck)), ..Default::default() };
    let (e, coll) = with(hooks, || open(dir.path()));
    // Room in the file for what comes, or a write waits for the sync of a file that grows.
    for id in 100..140 {
        insert(&e, &coll, id, 200_000);
    }
    for id in 100..140 {
        e.delete(&coll, &DocId::Int64(id)).unwrap();
    }
    let e = &e;
    let before = e.commit_log_reading();
    std::thread::scope(|s| {
        // UNSUPERVISED: joined below, in this test.
        let keeps = s.spawn(|| e.keep_checkpoints());
        let _stops = Stops(e);
        until("the thread starts", || e.log.checkpoints().scheduled());
        until("a quiet store", || e.commit_log_reading().uncovered_bytes == 0);
        let disk = Stuck::on(&stuck);
        for id in 0..16 {
            insert(e, &coll, id, 200_000);
        }
        let begun = e.commit_log_reading();
        assert!(begun.uncovered_bytes > 3 << 20, "premise: over three quarters of the ring");
        assert_eq!(waited(&begun, LogWait::Background), 0, "a client's write");
        assert_eq!(waited(&begun, LogWait::NoRoom), waited(&before, LogWait::NoRoom));
        let crowded = waited(&begun, LogWait::Crowded);
        e.log.make_way(WriterHolder::Write, &|| false);
        let read = e.commit_log_reading();
        assert!(waited(&read, LogWait::Crowded) > crowded);

        // Rows enough for the next checkpoint: the retention pass waits for it, and until the node stops.
        let mut id = 0;
        while e.log.load().uncovered().dirty < super::checkpoint::DIRTY_BYTES {
            e.log.load().add(&crate::capture::Payload { bytes: vec![0; 64], items: 1_000 });
            id += 1;
            assert!(id < 1_000);
        }
        let begun = Instant::now();
        // UNSUPERVISED: it ends by itself, and the scope waits for it.
        s.spawn(|| {
            std::thread::sleep(Duration::from_millis(50));
            e.log.wake();
        });
        e.log.make_way(WriterHolder::Retention, &|| begun.elapsed() > Duration::from_millis(40));
        let read = e.commit_log_reading();
        assert!(waited(&read, LogWait::Background) >= 40_000, "{read:?}");
        drop(disk);
        e.stop_walks();
        keeps.join().unwrap().unwrap();
    });
}

/// What makes a write wait for memory, and that its time is counted, is tested where the memory is (`held_tests`).
#[test]
fn the_time_that_writes_waited_for_memory_is_read_from_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let (e, _) = open(dir.path());
    let before = e.commit_log_reading();
    e.log.checkpoints().file().pretend_a_wait_for_memory(Duration::from_millis(1_500));
    let after = e.commit_log_reading();
    for why in LogWait::ALL {
        let more = if why == LogWait::Memory { 1_500_000 } else { 0 };
        assert_eq!(waited(&after, why), waited(&before, why) + more, "{why:?}");
    }
}

#[test]
fn a_start_says_how_many_commits_it_applied() {
    let (dir, copy) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (e, coll) = open(dir.path());
    e.checkpoint().unwrap();
    for id in 0..7 {
        insert(&e, &coll, id, 100);
    }
    copy_a_live_store(&file(dir.path()), &file(copy.path()));
    let crashed = Engine::open(&file(copy.path())).unwrap();
    assert_eq!(crashed.commit_log_reading().applied_at_open, 7);
    drop(crashed);
    let closed = Engine::open(&file(copy.path())).unwrap();
    assert_eq!(closed.commit_log_reading().applied_at_open, 0, "it was closed before");
}

#[test]
fn a_disk_without_room_for_the_file_shows_and_so_does_one_that_has_it_again() {
    let dir = tempfile::tempdir().unwrap();
    let room = Arc::new(AtomicU64::new(u64::MAX));
    let hooks = Hooks { room: Some(Arc::clone(&room)), ..Default::default() };
    let (e, coll) = with(hooks, || open(dir.path()));
    e.checkpoint().unwrap();
    let mut ids = 0..5_000;
    let mut until_missing_is = |missing: bool| {
        while e.commit_log_reading().blocks_missing != missing {
            insert(&e, &coll, ids.next().expect("premise: the file grows"), 6_000);
        }
    };
    // What there is now, and a little of the next step.
    room.store(std::fs::metadata(file(dir.path())).unwrap().len() + (256 << 10), SeqCst);
    until_missing_is(true);
    let before = waited(&e.commit_log_reading(), LogWait::NoRoom);
    insert(&e, &coll, -1, 100);
    let after = waited(&e.commit_log_reading(), LogWait::NoRoom);
    assert!(after > before, "a commit is durable in the file by itself");

    // A later step gets all of it.
    room.store(u64::MAX, SeqCst);
    until_missing_is(false);
}

#[test]
fn a_checkpoint_the_disk_refuses_is_a_failure_and_none_that_was_made() {
    let dir = tempfile::tempdir().unwrap();
    let room = Arc::new(AtomicU64::new(u64::MAX));
    let hooks = Hooks { room: Some(Arc::clone(&room)), ..Default::default() };
    let (e, coll) = with(hooks, || open(dir.path()));
    insert(&e, &coll, 1, 100);
    let before = e.commit_log_reading();
    room.store(0, SeqCst);
    e.checkpoint().unwrap_err();
    let after = e.commit_log_reading();
    assert_eq!(after.checkpoint_failures, 1);
    assert_eq!(after.checkpoints, before.checkpoints);
    assert_eq!(after.uncovered_bytes, before.uncovered_bytes, "the log keeps what it had");
}

#[test]
fn whether_appends_are_direct_is_what_the_disk_took() {
    for refuses in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let disk = Disk::default();
        if refuses {
            disk.fail(Call::DirectOpen, 0, libc::EINVAL);
        }
        let hooks = Hooks { disk: Some(disk), ..Default::default() };
        let ((e, _), logs) = logged(|| with(hooks, || open(dir.path())));
        assert_eq!(e.commit_log_reading().direct, !refuses);
        let how = if refuses { "a write and a data sync" } else { "direct synchronous writes" };
        let line = logs.lines().find(|l| l.contains("the commit log is ready"));
        assert!(line.is_some_and(|l| l.contains(how)), "the start says how: {logs}");
    }
}
