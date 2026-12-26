use std::time::{Duration, Instant};

use super::super::frame::{HEADER, encode, padded};
use super::*;

/// Many laps with frames of every size, and after each append the log is read as a crash would
/// leave it: old frames of the same run stand behind the end of it all the time.
#[test]
fn a_ring_goes_around_and_old_frames_behind_its_end_are_not_read() {
    let disk = Disk::default();
    let (log, run) = new_log(&disk, SMALL);
    let sizes = [50, 5000, 0, 4032, 9000, 4033, 700];
    let mut stale_after_end = 0;
    for lsn in 1..=120u64 {
        let size = |lsn: u64| sizes[(lsn % 7) as usize];
        assert_eq!(log.push(2, &payload(lsn, size(lsn))).unwrap(), lsn);
        let applied = log.state().released;
        let (read, torn) = read(&disk, &run, applied).unwrap();
        assert_eq!(torn, None, "after {lsn}");
        let expected: Vec<_> = (applied + 1..=lsn).map(|l| (l, payload(l, size(l)))).collect();
        assert_eq!(read, expected, "after {lsn}");
        // A checkpoint now and then, well before the ring is full.
        if lsn % 3 == 0 {
            log.release(lsn - 1);
        }
        let written = disk
            .now()
            .values()
            .flat_map(|f| f.chunks(BLOCK).skip(1))
            .filter(|b| {
                b.starts_with(b"KWLF")
                    && u64::from_le_bytes(b[24..32].try_into().unwrap()) <= applied
            })
            .count();
        stale_after_end += written;
    }
    assert!(stale_after_end > 0);
}

/// Every write starts on a block and is whole blocks long; the disk checks that of each direct
/// write. Here: the frames stand without a gap, and the state says what is held.
#[test]
fn the_state_says_what_a_checkpoint_would_free() {
    let disk = Disk::default();
    let (log, _) = new_log(&disk, SMALL);
    let block = BLOCK as u64;
    let empty = LogState { next_lsn: 1, durable: 0, released: 0, held: 0, capacity: 15 * block };
    assert_eq!(log.state(), empty);
    log.push(1, &payload(1, 5000)).unwrap();
    log.push(1, &payload(2, 50)).unwrap();
    assert_eq!(log.state().held, 4 * block);
    log.push(1, &payload(3, 5000)).unwrap();
    assert_eq!(log.state().held, 7 * block);
    log.release(1);
    assert_eq!(log.state().held, 7 * block, "commit 2 is in the first segment");
    log.release(2);
    assert_eq!(log.state().held, 3 * block);
    // Older news changes nothing, and nothing past the log's end is taken for released.
    log.release(1);
    assert_eq!(log.state().released, 2);
    log.release(99);
    assert_eq!(log.state().released, 3);
    assert_eq!((log.state().held, log.state().next_lsn), (0, 4));
}

/// A segment with a commit that no checkpoint covers is never used again. The append is refused
/// and nothing is written; the same append is taken after the release.
#[test]
fn a_full_log_takes_nothing_until_a_release() {
    let disk = Disk::default();
    let (log, run) = new_log(&disk, SMALL);
    for lsn in 1..=12 {
        log.push(1, &payload(lsn, 50)).unwrap();
    }
    let full = disk.now();
    log.release(3);
    for _ in 0..2 {
        assert!(matches!(log.push(1, b"one more"), Err(WalError::Full)));
    }
    assert!(!log.wait_for_room(8, Instant::now()).unwrap());
    assert_eq!(disk.now(), full);
    assert_eq!(log.state().next_lsn, 13);
    log.release(4);
    assert!(log.wait_for_room(8, Instant::now()).unwrap());
    assert_eq!(log.push(1, b"one more").unwrap(), 13);
    let (read, _) = read(&disk, &run, 4).unwrap();
    assert_eq!(read.iter().map(|f| f.0).collect::<Vec<_>>(), (5..=13).collect::<Vec<_>>());
}

/// Whoever finds the log full holds the writer that a checkpoint needs. It commits as a barrier,
/// and that is the checkpoint.
#[test]
fn a_barrier_takes_a_number_and_empties_the_log() {
    let disk = Disk::default();
    let (log, run) = new_log(&disk, SMALL);
    for lsn in 1..=12 {
        log.push(1, &payload(lsn, 50)).unwrap();
    }
    assert!(matches!(log.push(1, b"x"), Err(WalError::Full)));
    assert_eq!(log.state().next_lsn, 13);
    log.barrier(13).unwrap();
    assert_eq!((log.state().held, log.state().durable, log.state().released), (0, 13, 13));
    assert_eq!(log.push(1, b"x").unwrap(), 14);
    assert_eq!(read(&disk, &run, 13).unwrap().0, vec![(14, b"x".to_vec())]);
}

/// The log was not told of a barrier, or was given a number of its own making. A frame under a
/// number that is taken would be left out by replay, so nothing is written; and since nothing can
/// be written from now on, the process is told to stop.
#[test]
fn a_commit_under_another_number_is_refused_before_it_is_written() {
    for given in [1, 3] {
        let disk = Disk::default();
        let health = health();
        let base = NoLogNeeded::never_had_one();
        let dir = Arc::new(disk.clone());
        let log = prepare(dir, Arc::clone(&health), SMALL, STORE, base).unwrap().committed();
        log.append(1, 1, b"x").unwrap();
        let before = disk.now();
        let wrong = log.append(given, 1, b"x").unwrap_err();
        assert!(matches!(wrong, WalError::WrongNumber { expected: 2, .. }), "{wrong}");
        assert!(matches!(crate::StorageError::from(wrong), crate::StorageError::Transaction(_)));
        assert_eq!(disk.now(), before);
        assert_eq!(health.failed().unwrap().call, "wal_number");
        assert!(matches!(log.append(2, 1, b"x"), Err(WalError::Poisoned(_))));
    }
}

/// The same of a barrier. Its commit is in the database file by then, so the client is told that
/// the outcome is unknown and not that it failed.
#[test]
fn a_barrier_of_another_number_stops_the_process() {
    let health = health();
    let base = NoLogNeeded::never_had_one();
    let dir = Arc::new(Disk::default());
    let log = prepare(dir, Arc::clone(&health), SMALL, STORE, base).unwrap().committed();
    log.append(1, 1, b"x").unwrap();
    let wrong = log.barrier(3).unwrap_err();
    assert!(wrong.to_string().contains("expects commit 2, and was given commit 3"), "{wrong}");
    let answer = crate::StorageError::from(wrong);
    assert!(matches!(answer, crate::StorageError::OutcomeUnknown(_)), "{answer:?}");
    assert_eq!(health.failed().unwrap().call, "wal_number");
    assert!(matches!(log.append(2, 1, b"x"), Err(WalError::Poisoned(_))));
}

#[test]
fn a_wait_for_room_ends_at_the_release() {
    let (log, _) = new_log(&Disk::default(), SMALL);
    for lsn in 1..=12 {
        log.push(1, &payload(lsn, 50)).unwrap();
    }
    std::thread::scope(|s| {
        // UNSUPERVISED: a test's own thread, joined by the scope, so a panic in it fails the test.
        let waiter = s.spawn(|| log.wait_for_room(50, Instant::now() + Duration::from_secs(60)));
        std::thread::sleep(Duration::from_millis(20));
        assert!(!waiter.is_finished());
        // Not enough: the first segment holds commit 4.
        log.release(3);
        std::thread::sleep(Duration::from_millis(20));
        assert!(!waiter.is_finished());
        log.release(4);
        assert!(waiter.join().unwrap().unwrap());
    });
}

#[test]
fn a_payload_over_the_limit_is_refused_and_the_longest_one_fits_an_empty_segment() {
    let shape = Shape { max_payload: 4 * BLOCK - 64, ..SMALL };
    let disk = Disk::default();
    let (log, run) = new_log(&disk, shape);
    let longest = payload(1, 4 * BLOCK - 64);
    assert_eq!(log.push(1, &longest).unwrap(), 1);
    let refused = log.push(1, &payload(2, longest.len() + 1)).unwrap_err();
    assert!(matches!(refused, WalError::TooLarge { .. }), "{refused}");
    assert_eq!(log.push(1, b"").unwrap(), 2);
    assert_eq!(read(&disk, &run, 0).unwrap().0, vec![(1, longest), (2, vec![])]);
}

/// A run that no ring in here is of.
const OTHER: RunId = RunId([9; 16]);

/// The next run on this disk, which starts after commit `last` of `run`.
fn next_run(disk: &Disk, shape: Shape, last: u64, run: &RunId) -> (Log, RunId) {
    let base = marked(last, run);
    let prepared = prepare(Arc::new(disk.clone()), health(), shape, STORE, base).unwrap();
    let run = *prepared.run();
    (prepared.committed(), run)
}

/// A run writes over the ring of the one before it. That one's frames stay where they are, whole
/// and with numbers that follow, and are no part of the new log.
#[test]
fn a_ring_is_used_again_by_the_next_run() {
    let disk = Disk::default();
    let (log, mut old) = new_log(&disk, SMALL);
    for lsn in 1..=11 {
        log.push(1, &payload(lsn, 50)).unwrap();
    }
    let made = disk.calls().iter().filter(|c| **c == Call::Allocate).count();
    for last in [11, 17, 23] {
        let (log, run) = next_run(&disk, SMALL, last, &old);
        assert_ne!(run, old);
        // The start leaves no frame whose number follows. These would, so that nothing but the
        // run tells them from the new log's.
        for (slot, name) in ["000.wal", "001.wal", "002.wal"].into_iter().enumerate() {
            disk.edit(name, |f| {
                for block in 1..5 {
                    let lsn = last + (slot * 4 + block) as u64;
                    let out = &mut f[block * BLOCK..][..padded(50) as usize];
                    encode(&old, lsn, lsn - 1, 1, &payload(lsn, 50), out);
                }
            });
        }
        assert!(matches!(read(&disk, &old, 0), Err(WalError::OtherRun)));
        assert_eq!(read(&disk, &run, last).unwrap(), (vec![], None));
        for lsn in last + 1..=last + 6 {
            assert_eq!(log.push(1, &payload(lsn + 100, 60)).unwrap(), lsn);
            let (read, torn) = read(&disk, &run, last).unwrap();
            assert_eq!(torn, None);
            assert_eq!(read.last(), Some(&(lsn, payload(lsn + 100, 60))));
            assert_eq!(read.len() as u64, lsn - last);
        }
        old = run;
    }
    assert_eq!(disk.calls().iter().filter(|c| **c == Call::Allocate).count(), made);
}

/// The commit that named the run is lost, so the database file is back at the mark that no log is
/// needed, and the log holds commits that were acknowledged. It is not touched, whichever block of
/// it is damaged besides, and also where another shape would replace it.
#[test]
fn a_log_with_commits_after_the_mark_is_not_overwritten() {
    let other = Shape { segments: 2, ..SMALL };
    let names = ["000.wal", "001.wal", "002.wal"];
    for used_before in [false, true] {
        // A barrier as the first commit leaves the first frame under a later number.
        for barrier in [false, true] {
            let disk = Disk::default();
            let (mut last, mut named) = (0, OTHER);
            if used_before {
                let (log, run) = new_log(&disk, SMALL);
                (last, named) = (11, run);
                (1..=last).for_each(|lsn| log.append(lsn, 1, &payload(lsn, 50)).unwrap());
            }
            let (log, _) = next_run(&disk, SMALL, last, &named);
            if barrier {
                log.barrier(last + 1).unwrap();
            }
            for commits in 1..=14 {
                log.push(1, &payload(commits, 50)).unwrap();
                log.release(log.state().durable - 1);
                let whole = disk.now();
                let refuses = |disk: &Disk, shape: Shape, what: &str| {
                    let what = format!("{what}, used {used_before}, {commits} commits");
                    let before = disk.now();
                    let base = marked(last, &named);
                    match prepare(Arc::new(disk.clone()), health(), shape, STORE, base).err() {
                        Some(WalError::NotItsLog { lsn, .. }) => assert_eq!(lsn, last + 1),
                        e => panic!("{what}: {e:?}"),
                    }
                    assert_eq!(disk.now(), before, "{what}");
                };
                refuses(&disk, SMALL, "whole");
                refuses(&disk, other, "another shape");
                for name in names {
                    let disk = Disk::holding(&whole);
                    disk.wear_out(name, 0);
                    refuses(&disk, SMALL, "a header that cannot be read");
                    for damage in [0, 30, 50] {
                        let disk = Disk::holding(&whole);
                        disk.edit(name, |f| f[damage] ^= 1);
                        refuses(&disk, SMALL, "a damaged header");
                    }
                }
            }
        }
    }
}

/// What a crash leaves of the first commit is no reason to refuse, and neither is a header that
/// cannot be read on a ring without a later commit. Where the disk cannot say whether there is
/// one, the start ends and nothing is overwritten.
#[test]
fn a_log_without_a_whole_commit_after_the_mark_is_used_or_replaced() {
    let first = "000.wal";
    let disk = Disk::default();
    let (log, named) = new_log(&disk, SMALL);
    let prepared = |disk: &Disk| {
        prepare(Arc::new(disk.clone()), health(), SMALL, STORE, marked(1, &named)).map(drop)
    };
    log.push(1, &payload(1, 50)).unwrap();
    let ended = disk.now();
    next_run(&disk, SMALL, 1, &named).0.push(1, &payload(2, 5000)).unwrap();
    let whole = disk.now();
    for cut in 0..=HEADER + 5000 + 8 {
        let disk = Disk::holding(&whole);
        disk.edit(first, |f| f[BLOCK + cut..].fill(0));
        // The last bytes of the checksum can be zeros.
        let is_whole = disk.now() == whole;
        assert_eq!(prepared(&disk).is_err(), is_whole, "cut at {cut}");
    }
    for name in ["000.wal", "001.wal", "002.wal"] {
        let disk = Disk::holding(&ended);
        disk.wear_out(name, 0);
        prepared(&disk).unwrap();
        assert!(disk.calls().contains(&Call::Allocate), "{name}: the ring is replaced");
    }
    let disk = Disk::holding(&whole);
    disk.wear_out(first, 1);
    assert!(matches!(prepared(&disk), Err(WalError::Io { .. })));
    assert_eq!(disk.now(), whole);
}

/// A database file that never had a log, and a ring with anything in it that is not zeros: a copy
/// from before an upgrade was put back. It is refused also where a file that had a log would take
/// the ring, as after a frame that is not whole. A start that got no further than its ring leaves
/// headers and zeros, or less, and is no reason to refuse.
#[test]
fn a_store_that_never_had_a_log_takes_only_a_ring_that_was_never_used() {
    let start = |disk: &Disk| {
        prepare(Arc::new(disk.clone()), health(), SMALL, STORE, NoLogNeeded::never_had_one())
    };
    let disk = Disk::default();
    let unused = start(&disk).unwrap();
    for cut in 0..disk.cuts() {
        for image in disk.images(cut, 6, 1) {
            drop(start(&Disk::holding(&image)).unwrap());
        }
    }
    let never_used = disk.now();
    unused.committed().push(1, &payload(1, 5000)).unwrap();
    let used = disk.now();
    for name in ["000.wal", "001.wal", "002.wal"] {
        // Each sector, as what is left of a frame.
        for at in (BLOCK..5 * BLOCK).step_by(512) {
            let disk = Disk::holding(&never_used);
            disk.edit(name, |f| f[at] = 1);
            let before = disk.now();
            let refused = start(&disk).err().expect("something is there");
            assert!(matches!(refused, WalError::NotItsLog { lsn: 1, .. }), "{refused}");
            assert_eq!(disk.now(), before);
        }
    }
    let disk = Disk::holding(&used);
    disk.edit("000.wal", |f| f[BLOCK + 70] ^= 1);
    assert!(matches!(start(&disk), Err(WalError::NotItsLog { .. })), "its frame is not whole");
    disk.wear_out("000.wal", 3);
    disk.edit("000.wal", |f| f[BLOCK..3 * BLOCK].fill(0));
    assert!(matches!(start(&disk), Err(WalError::Io { .. })), "the disk cannot say");
}

/// Two stores, or two copies of one that were both used: the numbers of the one say nothing of the
/// other's, so a ring that this database file was not used with is refused however few commits it
/// holds, whatever is damaged in it, and it is not touched. One that was never used is taken.
#[test]
fn a_ring_that_another_file_was_used_with_is_refused_by_whose_it_is_and_not_by_its_numbers() {
    let theirs = StoreId(*b"another's store.");
    for (what, store) in [("another store", theirs), ("another copy", STORE)] {
        let disk = Disk::default();
        let start = |disk: &Disk, last: u64, store: StoreId, base: NoLogNeeded| {
            let prepared = prepare(Arc::new(disk.clone()), health(), SMALL, store, base)?;
            assert_eq!(prepared.committed().state().next_lsn, last + 1);
            Ok::<_, WalError>(())
        };
        let prepared =
            prepare(Arc::new(disk.clone()), health(), SMALL, store, NoLogNeeded::never_had_one());
        let log = prepared.unwrap().committed();
        let never_used = disk.now();
        for lsn in 1..=11 {
            log.push(1, &payload(lsn, 50)).unwrap();
            log.release(lsn - 1);
            let used = disk.now();
            // More than the log holds, as many, and fewer.
            for last in [1, lsn, lsn + 1, 1000] {
                let refuses = |disk: &Disk, damage: &str| {
                    let what = format!("{what}, {lsn} commits beside {last}, {damage}");
                    let before = disk.now();
                    let refused = start(disk, last, STORE, marked(last, &OTHER)).err();
                    match refused.unwrap_or_else(|| panic!("{what}: it started")) {
                        WalError::NotThisCopysLog { .. } => {}
                        // By its numbers, of a segment that begins with this file's next commit.
                        WalError::NotItsLog { .. } if last < lsn && store == STORE => {}
                        e => panic!("{what}: {e}"),
                    }
                    assert_eq!(disk.now(), before, "{what}");
                };
                refuses(&disk, "whole");
                let spoilt = Disk::holding(&used);
                for name in ["000.wal", "001.wal", "002.wal"] {
                    spoilt.edit(name, |f| f[30] ^= 1);
                }
                refuses(&spoilt, "no header can be read");
            }
        }
        start(&Disk::holding(&never_used), 1000, STORE, marked(1000, &OTHER)).unwrap();
    }
}

/// A ring that is not whole, or not of this shape, is removed before another is made.
#[test]
fn a_ring_that_cannot_be_used_again_is_replaced() {
    let (one, two) = ("001.wal", "002.wal");
    type Spoil = fn(&Disk);
    let spoilt: [(&str, Spoil); 6] = [
        ("a file is gone", |d| d.remove("001.wal").unwrap()),
        ("a header is damaged", |d| d.edit("001.wal", |f| f[30] ^= 1)),
        ("a file is shorter", |d| d.edit("001.wal", |f| f.truncate(4 * BLOCK))),
        ("a file is longer", |d| d.edit("001.wal", |f| f.resize(6 * BLOCK, 0))),
        ("a file is empty", |d| d.edit("001.wal", Vec::clear)),
        ("there is a file too many", |d| drop(d.create("003.wal").unwrap())),
    ];
    for (what, spoil) in spoilt {
        let disk = Disk::default();
        let (log, named) = new_log(&disk, SMALL);
        log.push(1, &payload(1, 50)).unwrap();
        spoil(&disk);
        // The old one is gone before the first byte of the new one is written.
        disk.fail(Call::Allocate, 0, libc::ENOSPC);
        let base = marked(1, &named);
        let failed = prepare(Arc::new(disk.clone()), health(), SMALL, STORE, base).err();
        assert!(matches!(failed, Some(WalError::NoSpace { .. })), "{what}");
        assert!(disk.now().values().all(Vec::is_empty), "{what}");
        disk.heal();
        let (log, run) = next_run(&disk, SMALL, 1, &named);
        let now = disk.now();
        assert_eq!(now.len(), 3, "{what}");
        assert!(now[one][BLOCK..].iter().chain(&now[two][BLOCK..]).all(|b| *b == 0), "{what}");
        log.push(1, b"x").unwrap();
        assert_eq!(read(&disk, &run, 1).unwrap().0, vec![(2, b"x".to_vec())], "{what}");
    }
    for shape in
        [Shape { segments: 2, ..SMALL }, Shape { segment_bytes: 6 * BLOCK as u64, ..SMALL }]
    {
        let disk = Disk::default();
        let (_, named) = new_log(&disk, SMALL);
        let (log, run) = next_run(&disk, shape, 0, &named);
        assert_eq!(disk.now().len(), shape.segments as usize);
        assert!(disk.now().values().all(|f| f.len() as u64 == shape.segment_bytes));
        log.push(1, b"x").unwrap();
        assert_eq!(read(&disk, &run, 0).unwrap().0.len(), 1);
    }
}

/// The shape is read from the log, so a build with other constants reads it.
#[test]
fn a_log_of_another_shape_is_read() {
    let disk = Disk::default();
    let shape = Shape { segment_bytes: 3 * BLOCK as u64, segments: 5, max_payload: 100 };
    let (log, run) = new_log(&disk, shape);
    for lsn in 1..=9 {
        log.push(1, &payload(lsn, 50)).unwrap();
    }
    assert_eq!(read(&disk, &run, 0).unwrap().0.len(), 9);
}

/// A ring of this store's is replaced though the header of a segment cannot be read, and so it is by the start after one that
/// was cut off while it removed the segments.
#[test]
fn a_ring_with_an_unreadable_header_stays_this_stores_while_it_is_removed() {
    for unreadable in ["000.wal", "001.wal", "002.wal"] {
        let disk = Disk::default();
        let (log, named) = new_log(&disk, SMALL);
        for lsn in 1..=11 {
            log.push(1, &payload(lsn, 5000)).unwrap();
            log.release(lsn);
        }
        disk.edit(unreadable, |f| f[30] ^= 1);
        let before = disk.now();
        let disk = Disk::holding(&before);
        next_run(&disk, SMALL, 11, &named);
        for cut in 0..disk.cuts() {
            for image in disk.images(cut, 6, 1) {
                let again = Disk::holding(&image);
                let started =
                    prepare(Arc::new(again), health(), SMALL, STORE, marked(11, &named)).map(drop);
                assert!(started.is_ok(), "{unreadable}, cut {cut}: {:?}", started.err());
            }
        }
    }
}
