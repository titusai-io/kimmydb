//! What an open does with a log that says something it cannot be true to, and with a store whose last run ended in a failure.

use std::collections::BTreeMap;
use std::io;
use std::path::Path;

use bson::doc;
use kimmy_core::DocId;

use super::in_a_test::{Hooks, with};
use crate::check::{CheckOptions, Verdict, check_store};
use crate::error::{RefusedKind, StorageError};
use crate::faults::copy_a_live_store;
use crate::{Engine, format::sidecar_path};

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

fn insert(e: &Engine, id: i64) -> crate::error::Result<()> {
    let orders = e.get_collection("shop", "orders")?;
    e.insert(&orders, doc! { "_id": id }).map(drop)
}

fn holds(e: &Engine, id: i64) -> bool {
    let orders = e.get_collection("shop", "orders").unwrap();
    e.get(&orders, &DocId::Int64(id)).unwrap().is_some()
}

/// The commit is in the log and the database file does not take it. Whether it is kept is not known to the client, nothing
/// is written after it, and the next start has it.
#[test]
fn a_commit_that_fails_after_its_append_ends_the_storage_and_is_there_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    let e = Engine::open(&path).unwrap();
    e.create_collection("shop", "orders").unwrap();
    let by_v = || vec![kimmy_core::IndexField::ascending("v")];
    e.create_index("shop", "orders", by_v(), false, Some("by_v".into())).unwrap();
    insert(&e, 1).unwrap();
    let failed = with(Hooks { refused: true, ..Default::default() }, || insert(&e, 2)).unwrap_err();
    assert!(matches!(failed, StorageError::OutcomeUnknown(_)), "{failed:?}");
    assert!(!holds(&e, 2), "nobody is shown it");
    assert_eq!(e.health.failed().expect("the storage has failed").call, "commit");
    // Neither one that would be appended nor one that is a barrier.
    for _ in 0..2 {
        assert!(insert(&e, 3).is_err(), "no write is taken");
        assert!(e.drop_index("shop", "orders", "by_v").is_err(), "and no index is dropped");
    }
    assert!(!holds(&e, 2) && !holds(&e, 3), "and nothing more is shown");
    drop(e);
    let e = Engine::open(&path).unwrap();
    assert!(holds(&e, 1) && holds(&e, 2) && !holds(&e, 3));
    assert_eq!(e.repairs_at_open().rolled_back, 0);
    assert_eq!(e.get_collection("shop", "orders").unwrap().indexes.len(), 1);
    insert(&e, 3).unwrap();
}

/// Take from a closed store what it says of a log, as a release without one leaves it.
fn forget_the_log(path: &Path) {
    #[allow(clippy::disallowed_methods)]
    let db = redb::Database::open(path).unwrap();
    let txn = db.begin_write().unwrap();
    for key in crate::tables::META_WAL {
        txn.open_table(crate::tables::META).unwrap().remove(key).unwrap();
    }
    txn.commit().unwrap();
    std::fs::remove_dir_all(super::directory(path)).unwrap();
}

fn files(of: &Path) -> BTreeMap<std::path::PathBuf, Vec<u8>> {
    let paths = std::fs::read_dir(of).unwrap().map(|file| file.unwrap().path());
    paths.map(|path| (path.clone(), std::fs::read(path).unwrap())).collect()
}

/// The way back from an upgrade: the database file and its format file are copied aside, and put back after the store was
/// used. The log that is there then belongs to the file that was replaced. The start names it, changes nothing, and goes on
/// once it was moved. The same with a copy of a store that had a log and was closed.
#[test]
fn an_older_copy_of_the_store_is_refused_until_the_log_beside_it_is_moved_away() {
    for had_a_log in [false, true] {
        // Closed, so that the later writes are in both files, or not, so that they are in the log alone.
        for closed in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("kimmy.redb");
            let e = Engine::open(&path).unwrap();
            e.create_collection("shop", "orders").unwrap();
            insert(&e, 1).unwrap();
            drop(e);
            if !had_a_log {
                forget_the_log(&path);
            }
            let copy = [&path, &sidecar_path(&path)].map(|file| std::fs::read(file).unwrap());
            let e = Engine::open(&path).unwrap();
            insert(&e, 2).unwrap();
            if !closed {
                e.health.record("commit", &io::Error::other("a failure a test made"));
            }
            drop(e);
            std::fs::write(&path, &copy[0]).unwrap();
            std::fs::write(sidecar_path(&path), &copy[1]).unwrap();

            let log = super::directory(&path);
            let before = files(&log);
            let says = format!("move {} aside, do not delete it, and start again", log.display());
            let what = format!("had a log: {had_a_log}, closed: {closed}");
            let report = check_store(&path, &CheckOptions::default());
            assert_eq!(report.verdict, Verdict::NotChecked, "{what}: {report:?}");
            assert!(report.detail.contains(&says), "{what}: {report:?}");
            for _ in 0..2 {
                match Engine::open(&path).map(drop) {
                    Err(StorageError::RefusedStore { kind: RefusedKind::Other, why }) => {
                        assert!(why.contains(&says) && why.contains("kimmy.format"), "{why}");
                    }
                    other => panic!("{what}: {other:?}"),
                }
                assert!(files(&log) == before, "{what}: the log is as it was");
                assert!(std::fs::read(&path).unwrap() == copy[0], "{what}: and the store");
                assert_eq!(std::fs::read(sidecar_path(&path)).unwrap(), copy[1], "{what}");
            }
            std::fs::rename(&log, dir.path().join("aside")).unwrap();
            assert_eq!(check_store(&path, &CheckOptions::default()).verdict, Verdict::Clean);
            let e = Engine::open(&path).unwrap();
            assert!(holds(&e, 1) && !holds(&e, 2), "{what}: it is the copy");
        }
    }
}

/// A store that was killed needs its log, and somebody puts another database file beside that log: of another store, or a copy
/// of the same one that was used since. That one was closed and has the higher number of commits, which says nothing of whose
/// commits they are. It does not start and changes nothing, and with its log back the killed store has every commit.
#[test]
fn a_log_is_never_overwritten_by_a_database_file_that_it_was_not_used_with() {
    for of_the_same_store in [false, true] {
        let (one, two) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (killed, other) = (one.path().join("kimmy.redb"), two.path().join("kimmy.redb"));
        for path in [&killed, &other] {
            if of_the_same_store && *path == other {
                std::fs::copy(&killed, &other).unwrap();
                std::fs::copy(sidecar_path(&killed), sidecar_path(&other)).unwrap();
                continue;
            }
            let e = Engine::open(path).unwrap();
            e.create_collection("shop", "orders").unwrap();
            insert(&e, 0).unwrap();
        }
        let e = Engine::open(&other).unwrap();
        (100..120).for_each(|id| insert(&e, id).unwrap());
        drop(e);
        let e = Engine::open(&killed).unwrap();
        (1..5).for_each(|id| insert(&e, id).unwrap());
        e.health.record("commit", &io::Error::other("a failure a test made"));
        drop(e);

        let (its_log, log) = (super::directory(&killed), super::directory(&other));
        std::fs::rename(&log, two.path().join("aside")).unwrap();
        std::fs::rename(&its_log, &log).unwrap();
        let stores = |of: &Path| [of.to_path_buf(), sidecar_path(of)].map(std::fs::read);
        let before = (files(&log), stores(&other).map(Result::unwrap));
        let says = format!("move {} aside, do not delete it, and start again", log.display());
        let report = check_store(&other, &CheckOptions::default());
        assert_eq!(report.verdict, Verdict::NotChecked, "{report:?}");
        assert!(report.detail.contains(&says), "{report:?}");
        for _ in 0..2 {
            match Engine::open(&other).map(drop) {
                Err(StorageError::RefusedStore { kind: RefusedKind::Other, why }) => {
                    assert!(why.contains(&says) && why.contains("another store"), "{why}");
                }
                started => panic!("the same store: {of_the_same_store}: {started:?}"),
            }
            assert!(files(&log) == before.0, "the log is as it was");
            assert!(stores(&other).map(Result::unwrap) == before.1, "and the store");
        }

        std::fs::rename(&log, &its_log).unwrap();
        let e = Engine::open(&killed).unwrap();
        assert!((0..5).all(|id| holds(&e, id)), "every commit of the killed store");
        std::fs::rename(two.path().join("aside"), &log).unwrap();
        let e = Engine::open(&other).unwrap();
        assert!((100..120).all(|id| holds(&e, id)), "and of the other one");
        drop(e);

        // A directory that was wiped without its log is given no new database file.
        let (wiped, before) = (two.path().join("wiped"), files(&log));
        std::fs::create_dir(&wiped).unwrap();
        for file in [&other, &sidecar_path(&other)] {
            std::fs::rename(file, wiped.join(file.file_name().unwrap())).unwrap();
        }
        let refused = Engine::open(&other).map(drop).unwrap_err();
        assert!(refused.to_string().contains(&says), "{refused}");
        assert!(!other.exists() && !sidecar_path(&other).exists() && files(&log) == before);
    }
}
