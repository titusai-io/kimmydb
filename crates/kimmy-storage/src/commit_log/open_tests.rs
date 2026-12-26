//! What an open does with a log that says something it cannot be true to, and with a store whose last run ended in a failure.

use std::io;

use bson::doc;
use kimmy_core::DocId;

use crate::Engine;
use crate::error::StorageError;
use crate::faults::copy_a_live_store;

/// A frame can be whole and be written wrong. What it holds is then not what it says, and nothing of it is applied.
#[test]
fn a_frame_with_other_rows_than_it_says_is_refused() {
    let (dir, copy) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (live, copy) = (dir.path().join("kimmy.redb"), copy.path().join("kimmy.redb"));
    let e = Engine::open(&live).unwrap();
    e.create_collection("shop", "orders").unwrap();
    let txn = redb::ReadableDatabase::begin_read(e.db()).unwrap();
    let last = super::open::applied_in(&txn.open_table(crate::tables::META).unwrap()).unwrap();
    e.log.append_as_told(last + 1, 3, &[]);
    copy_a_live_store(&live, &copy);
    for attempt in 0..2 {
        let opened = Engine::open(&copy);
        let Err(StorageError::RefusedStore { why, .. }) = &opened else {
            panic!("attempt {attempt}: {:?}", opened.map(drop))
        };
        let says = format!("holds commit {} with other rows than it says", last + 1);
        assert!(why.contains(&says), "attempt {attempt}: {why}");
    }
}

/// A close after the storage has failed says nothing in the database file: the next start reads the log.
#[test]
fn a_store_closed_after_a_failure_still_needs_its_log() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    let e = Engine::open(&path).unwrap();
    let coll = e.create_collection("shop", "orders").unwrap();
    e.insert(&coll, doc! { "_id": 1i64 }).unwrap();
    e.health.record("commit", &io::Error::other("a failure a test made"));
    drop(e);
    let e = Engine::open(&path).unwrap();
    assert_eq!(e.repairs_at_open().kept, 1, "it was not closed, and its log was applied");
    let coll = e.get_collection("shop", "orders").unwrap();
    assert!(e.get(&coll, &DocId::Int64(1)).unwrap().is_some());
}
