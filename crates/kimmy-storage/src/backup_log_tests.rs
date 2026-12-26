//! A backup and a restore beside a commit log (ADR-305).

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering::SeqCst};

use bson::doc;
use kimmy_core::DocId;

use crate::backup::restore;
use crate::commit_log::directory;
use crate::error::StorageError;
use crate::meta::CollectionMeta;
use crate::{Engine, WalkScope};

const WRITERS: i64 = 4;

fn file(dir: &Path) -> PathBuf {
    dir.join("kimmy.redb")
}

fn orders(e: &Engine) -> CollectionMeta {
    e.get_collection("shop", "orders").unwrap()
}

fn has(e: &Engine, id: i64) -> bool {
    e.get(&orders(e), &DocId::Int64(id)).unwrap().is_some()
}

fn backup(e: &Engine) -> Vec<u8> {
    let mut out = Vec::new();
    e.backup_to(&mut out, WalkScope::Request).unwrap();
    out
}

/// Ends the writers and the checkpoints, on a panic too.
struct Ends<'a>(&'a Engine, &'a AtomicBool);

impl Drop for Ends<'_> {
    fn drop(&mut self) {
        self.1.store(true, SeqCst);
        self.0.stop_walks();
    }
}

/// Writers write on while each backup is made, and the checkpoints and the ring go round beside them. Whatever was
/// acknowledged before a backup began is in the store restored from it, whether a checkpoint had covered it or not.
#[test]
fn a_backup_taken_under_load_holds_everything_acknowledged_before_it() {
    let dir = tempfile::tempdir().unwrap();
    let e = Engine::open(&file(dir.path())).unwrap();
    let coll = e.create_collection("shop", "orders").unwrap();
    let done = AtomicBool::new(false);
    // The last document of each writer that was acknowledged; it writes them in order.
    let acknowledged: [AtomicI64; WRITERS as usize] = Default::default();
    let (e, coll, done, acknowledged) = (&e, &coll, &done, &acknowledged);
    let mut only_in_the_log = 0;
    std::thread::scope(|s| {
        let _ends = Ends(e, done);
        // UNSUPERVISED: a test's, ended and joined by the scope.
        s.spawn(|| e.keep_checkpoints().unwrap());
        for writer in 0..WRITERS {
            // UNSUPERVISED: a test's, ended and joined by the scope.
            s.spawn(move || {
                let pad = "x".repeat(4_000);
                for n in 1.. {
                    if done.load(SeqCst) {
                        break;
                    }
                    e.insert(coll, doc! { "_id": n * WRITERS + writer, "pad": &pad }).unwrap();
                    acknowledged[writer as usize].store(n, SeqCst);
                }
            });
        }
        for round in 0..6 {
            // Something new for every backup.
            let from: Vec<i64> = acknowledged.iter().map(|n| n.load(SeqCst)).collect();
            while (0..WRITERS as usize).any(|w| acknowledged[w].load(SeqCst) < from[w] + 40) {
                std::thread::yield_now();
            }
            let before: Vec<i64> = acknowledged.iter().map(|n| n.load(SeqCst)).collect();
            only_in_the_log += u64::from(e.commit_log_reading().uncovered_bytes > 0);
            let stream = backup(e);
            let fresh = tempfile::tempdir().unwrap();
            restore(&file(fresh.path()), &mut stream.as_slice()).unwrap();
            assert!(!directory(&file(fresh.path())).exists(), "a restore makes no log");
            let restored = Engine::open(&file(fresh.path())).unwrap();
            for writer in 0..WRITERS {
                for n in 1..=before[writer as usize] {
                    let id = n * WRITERS + writer;
                    assert!(
                        has(&restored, id),
                        "backup {round} lacks {id}, acknowledged before it"
                    );
                }
            }
        }
    });
    assert!(only_in_the_log > 0, "premise: a backup began while the log had what the file had not");
    let read = e.commit_log_reading();
    assert!(read.checkpoints.count > 1, "premise: checkpoints were made meanwhile: {read:?}");
}

/// A restored store starts, is written to, and starts again after a crash.
#[test]
fn a_restored_store_has_a_log_of_its_own_from_its_first_start() {
    let (dir, fresh, copy) =
        (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let e = Engine::open(&file(dir.path())).unwrap();
    let coll = e.create_collection("shop", "orders").unwrap();
    e.insert(&coll, doc! { "_id": 1i64 }).unwrap();
    restore(&file(fresh.path()), &mut backup(&e).as_slice()).unwrap();
    let restored = Engine::open(&file(fresh.path())).unwrap();
    restored.insert(&orders(&restored), doc! { "_id": 2i64 }).unwrap();
    crate::faults::copy_a_live_store(&file(fresh.path()), &file(copy.path()));
    let crashed = Engine::open(&file(copy.path())).unwrap();
    assert!(has(&crashed, 1) && has(&crashed, 2));
    assert!(!has(&e, 2), "the store that the backup is from is another one");
}

/// The log of the store that was there can hold what is nowhere else, so nothing is restored over it.
#[test]
fn a_restore_beside_the_log_of_another_store_is_refused_until_the_log_is_moved_away() {
    let (dir, target) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let e = Engine::open(&file(dir.path())).unwrap();
    let coll = e.create_collection("shop", "orders").unwrap();
    e.insert(&coll, doc! { "_id": 1i64 }).unwrap();
    let stream = backup(&e);
    // A store that was killed, and whose database file somebody removed.
    crate::faults::copy_a_live_store(&file(dir.path()), &file(target.path()));
    std::fs::remove_file(file(target.path())).unwrap();
    std::fs::remove_file(crate::format::sidecar_path(&file(target.path()))).unwrap();
    let log = directory(&file(target.path()));
    let segment = std::fs::read(log.join("000.wal")).unwrap();

    let refused = restore(&file(target.path()), &mut stream.as_slice()).unwrap_err().to_string();
    assert!(refused.contains("kimmy.wal already exists"), "{refused}");
    assert!(
        refused.contains("restore into an empty directory, or move it away first"),
        "{refused}"
    );
    assert!(!file(target.path()).exists(), "nothing was restored");
    assert!(std::fs::read(log.join("000.wal")).unwrap() == segment, "and the log is as it was");

    std::fs::rename(&log, target.path().join("kimmy.wal.before")).unwrap();
    restore(&file(target.path()), &mut stream.as_slice()).unwrap();
    assert!(has(&Engine::open(&file(target.path())).unwrap(), 1));
}

/// A database file that got beside another store's log in some other way is refused at the start, and so is an empty data
/// directory that was wiped without its log.
#[test]
fn a_start_beside_the_log_of_another_store_is_refused() {
    let (dir, fresh) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let e = Engine::open(&file(dir.path())).unwrap();
    let coll = e.create_collection("shop", "orders").unwrap();
    e.insert(&coll, doc! { "_id": 1i64 }).unwrap();
    restore(&file(fresh.path()), &mut backup(&e).as_slice()).unwrap();
    // The restored store has not been opened, and has never named a run.
    let says = "holds commits that the database file does not have, from commit";
    for wiped in [false, true] {
        let target = tempfile::tempdir().unwrap();
        crate::faults::copy_a_live_store(&file(dir.path()), &file(target.path()));
        let sidecar = crate::format::sidecar_path(&file(target.path()));
        std::fs::remove_file(file(target.path())).unwrap();
        std::fs::remove_file(&sidecar).unwrap();
        if !wiped {
            std::fs::copy(file(fresh.path()), file(target.path())).unwrap();
            std::fs::copy(crate::format::sidecar_path(&file(fresh.path())), &sidecar).unwrap();
        }
        for attempt in 0..2 {
            let opened = Engine::open(&file(target.path()));
            let Err(StorageError::RefusedStore { why, .. }) = &opened else {
                panic!("wiped: {wiped}, attempt {attempt}: {:?}", opened.map(drop))
            };
            assert!(why.contains(says), "wiped: {wiped}: {why}");
        }
    }
}
