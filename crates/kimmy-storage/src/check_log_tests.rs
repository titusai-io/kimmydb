//! What `kimmyd check-store` says of a store's commit log (ADR-305), and that it leaves the log as it was.

use std::path::{Path, PathBuf};

use bson::doc;

use crate::Engine;
use crate::check::{CheckOptions, CheckReport, PreviousRun, Verdict, check_store};
use crate::commit_log::directory;
use crate::faults::copy_a_live_store;
use crate::format::BuildVersions;
use crate::migrate::UPGRADES_FROM;

fn file(dir: &Path) -> PathBuf {
    dir.join("kimmy.redb")
}

/// Every file of the store: its path, its bytes and its modification time.
fn listing(dir: &Path) -> Vec<(PathBuf, Vec<u8>, std::time::SystemTime)> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(listing(&path));
        } else {
            let modified = std::fs::metadata(&path).unwrap().modified().unwrap();
            files.push((path.clone(), std::fs::read(&path).unwrap(), modified));
        }
    }
    files.sort();
    files
}

/// Check the store in `dir`, twice, because the first check must not change what the second one finds.
fn check(dir: &Path) -> CheckReport {
    let before = listing(dir);
    let options = CheckOptions { previous_run: |_| PreviousRun::NotClean, ..Default::default() };
    let report = check_store(&file(dir), &options);
    let again = check_store(&file(dir), &options);
    assert!(listing(dir) == before, "the check changed the data directory: {report:?}");
    assert_eq!(report.file_writes, 0);
    assert_eq!((again.verdict, &again.detail), (report.verdict, &report.detail));
    report
}

/// A copy of a store that was in use, whose log alone holds the last `commits` commits.
fn killed(commits: i64) -> tempfile::TempDir {
    let (live, copy) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let e = Engine::open(&file(live.path())).unwrap();
    let coll = e.create_collection("shop", "orders").unwrap();
    e.insert(&coll, doc! { "_id": -1i64 }).unwrap();
    assert!(e.checkpoint().unwrap());
    for id in 0..commits {
        e.insert(&coll, doc! { "_id": id }).unwrap();
    }
    copy_a_live_store(&file(live.path()), &file(copy.path()));
    copy
}

fn count(dir: &Path) -> usize {
    let e = Engine::open(&file(dir)).unwrap();
    let coll = e.get_collection("shop", "orders").unwrap();
    (-1..100).filter(|id| e.get(&coll, &kimmy_core::DocId::Int64(*id)).unwrap().is_some()).count()
}

/// The segment that is in use, the first of these stores' rings, and where its last frame begins.
fn last_frame(dir: &Path) -> (PathBuf, usize) {
    let segment = directory(&file(dir)).join("000.wal");
    let bytes = std::fs::read(&segment).unwrap();
    let last = (4096..bytes.len()).step_by(4096).rfind(|at| bytes[*at..].starts_with(b"KWLF"));
    (segment, last.expect("a frame"))
}

fn flip(file: &Path, at: usize) {
    let mut bytes = std::fs::read(file).unwrap();
    bytes[at] ^= 1;
    std::fs::write(file, bytes).unwrap();
}

#[test]
fn the_commits_that_only_the_log_has_are_counted_and_not_applied() {
    let dir = killed(3);
    let report = check(dir.path());
    assert_eq!(report.log_only_commits, Some(3), "{report:?}");
    assert_eq!(report.exit_code(), 0, "{report:?}");
    assert!(report.detail.contains("a start applies the 3 commits"), "{report:?}");
    let json: serde_json::Value = serde_json::from_str(&report.json_line()).unwrap();
    assert_eq!(json["log_only_commits"], 3);
    assert_eq!(count(dir.path()), 4, "and that is what a start applies");
    // It is closed now, and needs no log.
    let report = check(dir.path());
    assert_eq!((report.verdict, report.log_only_commits), (Verdict::Clean, None), "{report:?}");
    assert!(report.json_line().contains("\"log_only_commits\":null"), "{}", report.json_line());

    let dir = killed(0);
    let report = check(dir.path());
    assert_eq!(report.log_only_commits, Some(0), "it was read, and holds none: {report:?}");
}

#[test]
fn a_log_that_ends_in_a_torn_frame_says_so_and_verifies() {
    let dir = killed(3);
    let (segment, at) = last_frame(dir.path());
    flip(&segment, at + 60);
    let report = check(dir.path());
    assert_eq!((report.exit_code(), report.log_only_commits), (0, Some(2)), "{report:?}");
    assert!(report.detail.contains("in a frame that is not whole"), "{report:?}");
    assert_eq!(count(dir.path()), 3);
}

/// What a start refuses for its log, the check refuses with the same words, and says that the database file is whole.
#[test]
fn a_log_that_a_start_refuses_is_reported_as_that_start_would() {
    type Break = fn(&Path);
    let breaks: [(&str, Break, Verdict); 4] = [
        (
            "its log was not copied",
            |dir| std::fs::remove_dir_all(directory(&file(dir))).unwrap(),
            Verdict::NotChecked,
        ),
        (
            "one of its segments was not copied",
            |dir| std::fs::remove_file(directory(&file(dir)).join("002.wal")).unwrap(),
            Verdict::NotChecked,
        ),
        (
            "a frame before the last one is damaged",
            |dir| {
                let (segment, at) = last_frame(dir);
                flip(&segment, at - 4096 + 60);
            },
            Verdict::Damaged,
        ),
        (
            "a segment is cut short",
            |dir| {
                let segment = directory(&file(dir)).join("001.wal");
                std::fs::OpenOptions::new()
                    .write(true)
                    .open(segment)
                    .unwrap()
                    .set_len(8192)
                    .unwrap();
            },
            Verdict::Damaged,
        ),
    ];
    for (what, broken, verdict) in breaks {
        let dir = killed(3);
        broken(dir.path());
        let report = check(dir.path());
        assert_eq!(
            (report.verdict, report.log_only_commits),
            (verdict, None),
            "{what}: {report:?}"
        );
        let Err(refused) = Engine::open(&file(dir.path())) else { panic!("{what}: it starts") };
        assert!(report.detail.contains(&refused.to_string()), "{what}: {report:?}, and {refused}");
        assert!(report.detail.starts_with("the database file verified"), "{what}: {report:?}");
    }
}

/// An older copy of the database file beside the log that was used after it was made.
#[test]
fn a_closed_database_file_beside_a_log_with_later_commits_is_no_clean_store() {
    let (dir, old) = (killed(3), tempfile::tempdir().unwrap());
    assert_eq!(count(dir.path()), 4);
    std::fs::copy(file(dir.path()), file(old.path())).unwrap();
    assert_eq!(check(dir.path()).verdict, Verdict::Clean, "premise: it was closed");
    let e = Engine::open(&file(dir.path())).unwrap();
    let coll = e.get_collection("shop", "orders").unwrap();
    for id in 10..14 {
        e.insert(&coll, doc! { "_id": id as i64 }).unwrap();
    }
    drop(e);
    std::fs::copy(file(old.path()), file(dir.path())).unwrap();
    let report = check(dir.path());
    assert_eq!(
        (report.verdict, report.log_only_commits),
        (Verdict::NotChecked, None),
        "{report:?}"
    );
    let Err(refused) = Engine::open(&file(dir.path())) else { panic!("it starts") };
    assert!(report.detail.contains(&refused.to_string()), "{report:?}, and {refused}");
    let why = "holds commits that the database file does not have, from commit";
    assert!(report.detail.contains(why), "{report:?}");
}

/// The database file of one store beside the log of another, both closed cleanly: the numbers of their commits say nothing.
#[test]
fn a_closed_database_file_beside_the_log_of_another_store_is_no_clean_store() {
    let (dir, other) = (killed(5), killed(1));
    assert_eq!((count(dir.path()), count(other.path())), (6, 2));
    let log = directory(&file(dir.path()));
    std::fs::remove_dir_all(&log).unwrap();
    std::fs::rename(directory(&file(other.path())), &log).unwrap();
    let report = check(dir.path());
    assert_eq!(
        (report.verdict, report.log_only_commits),
        (Verdict::NotChecked, None),
        "{report:?}"
    );
    let why = "is not the one that this database file was used with";
    assert!(report.detail.contains(why), "{report:?}");
    let Err(refused) = Engine::open(&file(dir.path())) else { panic!("it starts") };
    assert!(report.detail.contains(&refused.to_string()), "{report:?}, and {refused}");
}

/// A store of the release before, which has no log, is checked as it was.
#[test]
fn a_store_from_before_the_log_needs_none() {
    let before = BuildVersions {
        schema: UPGRADES_FROM,
        upgrades_from: UPGRADES_FROM,
        written_by: kimmy_core::build::UPGRADES_FROM_RELEASE.into(),
        ..BuildVersions::ours()
    };
    let dir = tempfile::tempdir().unwrap();
    {
        let e = Engine::open_as(&file(dir.path()), None, &before).unwrap();
        let coll = e.create_collection("shop", "orders").unwrap();
        e.insert(&coll, doc! { "_id": 1i64 }).unwrap();
    }
    std::fs::remove_dir_all(directory(&file(dir.path()))).unwrap();
    let report = check(dir.path());
    assert_eq!((report.verdict, report.log_only_commits), (Verdict::Clean, None), "{report:?}");
    assert!(!directory(&file(dir.path())).exists(), "and is given none");
}
