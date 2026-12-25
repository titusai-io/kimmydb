use std::time::{Duration, Instant};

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
        assert_eq!(log.append(2, &payload(lsn, size(lsn))).unwrap(), lsn);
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
    log.append(1, &payload(1, 5000)).unwrap();
    log.append(1, &payload(2, 50)).unwrap();
    assert_eq!(log.state().held, 4 * block);
    log.append(1, &payload(3, 5000)).unwrap();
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
        log.append(1, &payload(lsn, 50)).unwrap();
    }
    let full = disk.now();
    log.release(3);
    for _ in 0..2 {
        assert!(matches!(log.append(1, b"one more"), Err(WalError::Full)));
    }
    assert!(!log.wait_for_room(8, Instant::now()).unwrap());
    assert_eq!(disk.now(), full);
    assert_eq!(log.next_lsn(), 13);
    log.release(4);
    assert!(log.wait_for_room(8, Instant::now()).unwrap());
    assert_eq!(log.append(1, b"one more").unwrap(), 13);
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
        log.append(1, &payload(lsn, 50)).unwrap();
    }
    assert!(matches!(log.append(1, b"x"), Err(WalError::Full)));
    assert_eq!(log.next_lsn(), 13);
    log.barrier(13).unwrap();
    assert_eq!((log.state().held, log.state().durable, log.state().released), (0, 13, 13));
    assert_eq!(log.append(1, b"x").unwrap(), 14);
    assert_eq!(read(&disk, &run, 13).unwrap().0, vec![(14, b"x".to_vec())]);
}

/// The database file holds a number that is not the log's. Nothing can be trusted after that.
#[test]
fn a_barrier_of_another_number_ends_the_log() {
    let (log, _) = new_log(&Disk::default(), SMALL);
    log.append(1, b"x").unwrap();
    let wrong = log.barrier(3).unwrap_err();
    assert!(matches!(wrong, WalError::WrongNumber { expected: 2, given: 3 }), "{wrong}");
    assert!(matches!(log.append(1, b"x"), Err(WalError::Poisoned(_))));
}

#[test]
fn a_wait_for_room_ends_at_the_release() {
    let (log, _) = new_log(&Disk::default(), SMALL);
    for lsn in 1..=12 {
        log.append(1, &payload(lsn, 50)).unwrap();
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
    assert_eq!(log.append(1, &longest).unwrap(), 1);
    let refused = log.append(1, &payload(2, longest.len() + 1)).unwrap_err();
    assert!(matches!(refused, WalError::TooLarge { .. }), "{refused}");
    assert_eq!(log.append(1, b"").unwrap(), 2);
    assert_eq!(read(&disk, &run, 0).unwrap().0, vec![(1, longest), (2, vec![])]);
}

/// A run that follows another starts after its last commit, in segments of its own, and the old
/// ones stay until the caller has committed the new run.
#[test]
fn the_old_run_stays_until_the_new_one_is_committed() {
    let disk = Disk::default();
    let (log, old) = new_log(&disk, SMALL);
    for lsn in 1..=5 {
        log.append(1, &payload(lsn, 50)).unwrap();
    }
    let dir: Arc<dyn WalDir> = Arc::new(disk.clone());
    let next = |current: &RunId| {
        prepare(Arc::clone(&dir), health(), SMALL, STORE, Some(current), 5).unwrap()
    };
    // Two starts that failed before the commit leave one spare ring, and not two.
    let _failed = next(&old);
    let _failed = next(&old);
    assert_eq!(disk.now().len(), 6);
    assert_eq!(read(&disk, &old, 0).unwrap().0.len(), 5);
    let prepared = next(&old);
    let new = *prepared.run();
    assert_ne!(new, old);
    assert_eq!(read(&disk, &new, 5).unwrap(), (vec![], None));
    let log = prepared.committed().unwrap();
    assert_eq!(disk.now().len(), 3);
    assert!(matches!(read(&disk, &old, 0), Err(WalError::OtherRun)));
    assert_eq!(log.append(1, b"six").unwrap(), 6);
    assert_eq!(read(&disk, &new, 5).unwrap().0, vec![(6, b"six".to_vec())]);
}

/// The shape is read from the log, so a build with other constants reads it.
#[test]
fn a_log_of_another_shape_is_read() {
    let disk = Disk::default();
    let shape = Shape { segment_bytes: 3 * BLOCK as u64, segments: 5, max_payload: 100 };
    let (log, run) = new_log(&disk, shape);
    for lsn in 1..=9 {
        log.append(1, &payload(lsn, 50)).unwrap();
    }
    assert_eq!(read(&disk, &run, 0).unwrap().0.len(), 9);
}
