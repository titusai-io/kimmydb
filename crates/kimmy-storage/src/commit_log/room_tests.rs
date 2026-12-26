//! A disk without room for the database file: what was acknowledged is never lost for it, and a start that cannot apply the
//! log says how much space it wants (ADR-305, point 23).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

use bson::doc;
use kimmy_core::DocId;

use super::in_a_test::{Hooks, with};
use crate::Engine;
use crate::error::StorageError;
use crate::faults::copy_a_live_store;
use crate::meta::CollectionMeta;

fn file(dir: &Path) -> PathBuf {
    dir.join("kimmy.redb")
}

fn with_room<T>(room: &Arc<AtomicU64>, f: impl FnOnce() -> T) -> T {
    with(Hooks { room: Some(Arc::clone(room)), ..Default::default() }, f)
}

fn insert(e: &Engine, coll: &CollectionMeta, id: i64, bytes: usize) -> crate::Result<DocId> {
    // Not all alike, so that no part of it is worth less than another.
    e.insert(coll, doc! { "_id": id, "pad": format!("{id:06}").repeat(bytes / 6) })
}

fn has(e: &Engine, id: i64) -> bool {
    let coll = e.get_collection("shop", "orders").unwrap();
    e.get(&coll, &DocId::Int64(id)).unwrap().is_some()
}

/// Writes until the disk is full: each that was acknowledged is there at a start that finds room, and one whose failure was
/// answered took nothing with it.
#[test]
fn a_write_that_finds_no_room_fails_before_it_is_acknowledged() {
    let dir = tempfile::tempdir().unwrap();
    let room = Arc::new(AtomicU64::new(u64::MAX));
    let (acknowledged, barriers) = with_room(&room, || {
        let e = Engine::open(&file(dir.path())).unwrap();
        let coll = e.create_collection("shop", "orders").unwrap();
        e.checkpoint().unwrap();
        // What there is now, and a little of the next step.
        let len = std::fs::metadata(file(dir.path())).unwrap().len();
        room.store(len + (256 << 10), SeqCst);
        let allocated = || e.log.checkpoints().file().fully_allocated();
        assert!(allocated(), "premise: what there is has its blocks");
        let (mut id, mut barriers) = (0, 0);
        while insert(&e, &coll, id, 6_000).is_ok() {
            id += 1;
            if !allocated() {
                barriers += 1;
                let only_in_the_log = e.log.load().uncovered().commits;
                assert_eq!(only_in_the_log, 0, "document {id} wants no room at the next start");
            }
            assert!(id < 5_000, "premise: the disk fills");
            if id % 50 == 0 && allocated() {
                e.checkpoint().unwrap();
            }
        }
        assert!(!allocated(), "the file grew past what there is room for");
        assert!(e.storage_failed().is_some(), "a full disk stops the process, as before");
        (id, barriers)
    });
    assert!(barriers > 0, "premise: commits were durable in the file once it lacked blocks");
    room.store(u64::MAX, SeqCst);
    let e = Engine::open(&file(dir.path())).unwrap();
    for id in 0..acknowledged {
        assert!(has(&e, id), "document {id} was acknowledged");
    }
}

#[test]
fn a_start_with_no_room_to_apply_the_log_says_so_and_loses_nothing() {
    let (dir, copy) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let e = Engine::open(&file(dir.path())).unwrap();
    let coll = e.create_collection("shop", "orders").unwrap();
    e.checkpoint().unwrap();
    let len = || std::fs::metadata(file(dir.path())).unwrap().len();
    // The file grows while the commits are in the log alone, and the disk has no blocks for that.
    let room = Arc::new(AtomicU64::new(len()));
    for id in 0..70 {
        insert(&e, &coll, id, 45_000).unwrap();
    }
    assert!(len() > room.load(SeqCst), "premise: the file grew");
    copy_a_live_store(&file(dir.path()), &file(copy.path()));
    for attempt in 0..2 {
        let opened = with_room(&room, || Engine::open(&file(copy.path())));
        let Err(StorageError::RefusedStore { why, .. }) = &opened else {
            panic!("{:?}", opened.map(drop))
        };
        assert!(why.contains("no room to apply the commit log"), "attempt {attempt}: {why}");
        assert!(why.contains("70 commits or more"), "attempt {attempt}: {why}");
        assert!(why.contains("MiB free on the volume"), "attempt {attempt}: {why}");
    }
    room.store(u64::MAX, SeqCst);
    let again = with_room(&room, || Engine::open(&file(copy.path()))).unwrap();
    assert!((0..70).all(|id| has(&again, id)), "with room, all of it is there");
}
