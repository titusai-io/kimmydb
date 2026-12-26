//! The `redb_damage` example reads the log that this build writes, and what it damages is what a start answers as the
//! operations manual says.

use std::path::{Path, PathBuf};

use bson::doc;

use crate::Engine;
use crate::error::StorageError;
use crate::faults::copy_a_live_store;

mod tool {
    include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/redb_damage/log_damage.rs"));
}

fn file(dir: &Path) -> PathBuf {
    dir.join("kimmy.redb")
}

/// A copy of a store in use, whose log goes over more than one segment.
fn killed() -> tempfile::TempDir {
    let (live, copy) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let e = Engine::open(&file(live.path())).unwrap();
    let coll = e.create_collection("shop", "orders").unwrap();
    e.checkpoint().unwrap();
    for id in 0..12i64 {
        e.insert(&coll, doc! { "_id": id, "pad": "x".repeat(150_000) }).unwrap();
    }
    copy_a_live_store(&file(live.path()), &file(copy.path()));
    copy
}

fn log(dir: &Path) -> PathBuf {
    super::directory(&file(dir))
}

fn refused(dir: &Path) -> String {
    match Engine::open(&file(dir)) {
        Err(StorageError::RefusedStore { why, .. }) => why,
        other => panic!("{:?}", other.map(drop)),
    }
}

#[test]
fn it_reads_every_frame_of_a_log_that_the_engine_wrote() {
    let dir = killed();
    let segments = tool::read_log(&log(dir.path())).unwrap();
    assert_eq!(segments.len(), 4);
    assert!(segments.iter().all(|s| s.header_valid), "{segments:?}");
    let numbers: Vec<u64> = segments.iter().map(|s| s.number).collect();
    assert_eq!(numbers, [1, 2, 3, 4]);
    assert!(segments[1].first_lsn > 1 && segments[3].first_lsn == 0, "{segments:?}");
    let frames: Vec<_> = segments.iter().flat_map(|s| &s.frames).collect();
    assert!(frames.iter().all(|f| f.valid), "{frames:?}");
    assert!(frames.is_sorted_by(|a, b| a.lsn + 1 == b.lsn), "{frames:?}");
    assert_eq!(frames.iter().filter(|f| f.length > 150_000).count(), 12);
    assert_eq!(segments[1].frames[0].lsn, segments[1].first_lsn);
}

#[test]
fn a_damaged_newest_frame_is_left_out_and_any_other_is_refused() {
    let dir = killed();
    let segments = tool::read_log(&log(dir.path())).unwrap();
    let (path, newest) = tool::frame_of(&segments, None).unwrap();
    tool::damage_frame(path, newest).unwrap();
    let again = tool::read_log(&log(dir.path())).unwrap();
    assert!(!tool::frame_of(&again, None).unwrap().1.valid);
    let e = Engine::open(&file(dir.path())).unwrap();
    assert_eq!(e.repairs_at_open().rolled_back, 1);
    let coll = e.get_collection("shop", "orders").unwrap();
    let has = |id| e.get(&coll, &kimmy_core::DocId::Int64(id)).unwrap().is_some();
    assert!(has(10) && !has(11), "the newest commit alone is gone");

    let dir = killed();
    let segments = tool::read_log(&log(dir.path())).unwrap();
    let (path, frame) = tool::frame_of(&segments, Some(newest.lsn - 1)).unwrap();
    tool::damage_frame(path, frame).unwrap();
    let why = refused(dir.path());
    assert!(why.contains(&format!("commit {} cannot be read", frame.lsn)), "{why}");
}

#[test]
fn a_damaged_header_and_a_file_that_is_gone_are_refused() {
    let dir = killed();
    let segments = tool::read_log(&log(dir.path())).unwrap();
    tool::flip(&segments[1].path, 48).unwrap();
    let again = tool::read_log(&log(dir.path())).unwrap();
    assert_eq!(again.iter().filter(|s| !s.header_valid).count(), 1);
    let why = refused(dir.path());
    assert!(why.contains("001.wal cannot be read"), "{why}");

    let dir = killed();
    std::fs::remove_file(log(dir.path()).join("001.wal")).unwrap();
    let why = refused(dir.path());
    assert!(why.contains("001.wal is missing"), "{why}");
}
