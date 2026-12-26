//! A disk that fails, and one that does not take direct writes.

use std::time::{Duration, Instant};

use super::*;

fn log_with(disk: &Disk) -> Result<(Log, Arc<StorageHealth>), WalError> {
    let health = health();
    let base = NoLogNeeded::never_had_one();
    let prepared = prepare(Arc::new(disk.clone()), Arc::clone(&health), SMALL, STORE, base)?;
    Ok((prepared.committed(), health))
}

fn synced(disk: &Disk) {
    disk.fail(Call::DirectOpen, 0, libc::EINVAL);
}

/// After one failed call no other is made, though the disk is healthy again, and the storage's
/// health has the first error.
#[test]
fn a_failed_append_or_sync_ends_the_log() {
    let cases = [
        (true, Call::DirectWrite, "wal_write"),
        (false, Call::Write, "wal_write"),
        (false, Call::Sync, "wal_sync"),
    ];
    for (direct, call, name) in cases {
        // The fifth append takes the next segment into use, which is two calls of each kind.
        for appends_before in [0, 1, 4] {
            for skipped in 0..=usize::from(appends_before == 4) {
                let disk = Disk::default();
                if !direct {
                    synced(&disk);
                }
                let (log, health) = log_with(&disk).unwrap();
                for lsn in 1..=appends_before {
                    log.push(1, &payload(lsn, 50)).unwrap();
                }
                disk.fail(call, skipped, libc::EIO);
                let failed = log.push(1, b"fails").unwrap_err();
                assert!(matches!(failed, WalError::AppendFailed(_)), "{failed}");
                assert!(failed.to_string().contains(name), "{failed}");
                assert_eq!(health.failed().unwrap().call, name);
                assert_eq!(log.state().durable, appends_before, "it is not called durable");

                disk.heal();
                let calls = disk.calls().len();
                for _ in 0..2 {
                    let refused = log.push(1, b"later").unwrap_err();
                    assert!(matches!(refused, WalError::Poisoned(_)), "{refused}");
                    assert!(refused.to_string().contains(name), "{refused}");
                }
                // Its commit is in the database file, so it is not said that nothing was written.
                assert!(matches!(log.barrier(appends_before + 1), Err(WalError::AppendFailed(_))));
                assert!(matches!(log.wait_for_room(8, Instant::now()), Err(WalError::Poisoned(_))));
                assert_eq!(disk.calls().len(), calls, "nothing was asked of the disk again");
            }
        }
    }
}

/// A checkpoint that will not come: who waits for room is told, and does not wait on.
#[test]
fn a_failure_ends_a_wait_for_room() {
    let (log, _) = log_with(&Disk::default()).unwrap();
    for lsn in 1..=12 {
        log.push(1, &payload(lsn, 50)).unwrap();
    }
    std::thread::scope(|s| {
        // UNSUPERVISED: a test's own thread, joined by the scope, so a panic in it fails the test.
        let waiter = s.spawn(|| log.wait_for_room(50, Instant::now() + Duration::from_secs(60)));
        std::thread::sleep(Duration::from_millis(20));
        assert!(!waiter.is_finished());
        let _ = log.barrier(99);
        assert!(matches!(waiter.join().unwrap(), Err(WalError::Poisoned(_))));
    });
}

/// Refused when the file is opened, or at the first write: both choose the other way of writing,
/// and neither is a failure of the storage.
#[test]
fn a_filesystem_without_direct_writes_gets_a_write_and_a_sync() {
    let (log, _) = log_with(&Disk::default()).unwrap();
    assert_eq!(log.mode(), WriteMode::Direct);
    for (call, errno) in [
        (Call::DirectOpen, libc::EINVAL),
        (Call::DirectOpen, libc::EOPNOTSUPP),
        (Call::DirectWrite, libc::EINVAL),
    ] {
        let disk = Disk::default();
        disk.fail(call, 0, errno);
        let (log, health) = log_with(&disk).unwrap();
        assert_eq!(log.mode(), WriteMode::Synced);
        assert_eq!(health.failed(), None);
        let before = disk.calls().len();
        log.push(1, b"x").unwrap();
        assert_eq!(disk.calls()[before..], [Call::Write, Call::Sync]);
    }
}

#[test]
fn an_error_that_is_no_refusal_of_direct_writes_fails_the_start() {
    for call in [Call::DirectOpen, Call::DirectWrite, Call::Allocate, Call::Sync] {
        for skip in 0..3 {
            let disk = Disk::default();
            disk.fail(call, skip, libc::EIO);
            let error = log_with(&disk).err().expect("the start fails");
            assert!(matches!(error, WalError::Io { .. }), "{error}");
        }
    }
}

#[test]
fn a_full_disk_fails_the_start_and_says_what_is_needed() {
    let disk = Disk::default();
    disk.fail(Call::Allocate, 1, libc::ENOSPC);
    let health = health();
    let shape = Shape { segment_bytes: 1 << 20, ..SMALL };
    let error =
        prepare(Arc::new(disk), Arc::clone(&health), shape, STORE, NoLogNeeded::never_had_one())
            .err()
            .unwrap();
    assert!(matches!(error, WalError::NoSpace { needed, .. } if needed == 3 << 20), "{error}");
    assert!(error.to_string().contains("needs 3 MiB"), "{error}");
    assert_eq!(health.failed().unwrap().call, "wal_allocate");
}

/// The disk is asked first, and a start that finds too little room writes nothing at all. It is no
/// failure of the storage, and the start succeeds once there is room.
#[test]
fn a_disk_without_room_for_the_ring_is_left_as_it_was() {
    let disk = Disk::default();
    disk.has_free(Some(SMALL.bytes() - 1));
    for _ in 0..2 {
        let health = health();
        let base = NoLogNeeded::never_had_one();
        let error = prepare(Arc::new(disk.clone()), Arc::clone(&health), SMALL, STORE, base).err();
        let error = error.expect("there is no room");
        assert!(
            matches!(error, WalError::NoSpace { needed, free: Some(free) }
                if needed == SMALL.bytes() && free == needed - 1),
            "{error}"
        );
        assert!(disk.now().is_empty() && disk.calls().is_empty(), "nothing is written");
        assert_eq!(health.failed(), None);
    }
    disk.has_free(Some(SMALL.bytes()));
    log_with(&disk).unwrap();
    // The ring that is there needs no more.
    disk.has_free(Some(0));
    log_with(&disk).unwrap();
}

/// The space went to somebody else on the way, or the disk fails: the files that were made go
/// again, each time a start tries, and a later one succeeds.
#[test]
fn a_ring_that_cannot_be_made_whole_leaves_no_file() {
    for errno in [libc::ENOSPC, libc::EDQUOT, libc::EIO] {
        for (call, files) in [(Call::Allocate, 0..3), (Call::Sync, 0..3)] {
            for whole in files {
                let disk = Disk::default();
                for _ in 0..2 {
                    disk.fail(call, whole, errno);
                    let error = log_with(&disk).err().expect("the start fails");
                    let full = call == Call::Allocate && errno != libc::EIO;
                    assert_eq!(matches!(error, WalError::NoSpace { .. }), full, "{error}");
                    assert!(disk.now().is_empty(), "{call:?} {whole}: files are left");
                    let kept = disk.images(disk.cuts() - 1, 8, 0);
                    assert!(kept.iter().all(|i| i.is_empty()), "nor after a power cut");
                }
                disk.heal();
                log_with(&disk).unwrap();
            }
        }
    }
}
