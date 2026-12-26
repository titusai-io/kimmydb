//! Logs that are cut, damaged, mixed up or incomplete.

use xxhash_rust::xxh3::xxh3_64;

use super::super::frame::{HEADER, encode};
use super::*;

const FIRST: &str = "000.wal";

/// A log of these payloads, all in the first segment, and its run.
fn log_of(sizes: &[usize]) -> (Disk, Log, RunId) {
    let disk = Disk::default();
    let (log, run) = new_log(&disk, SMALL);
    for (i, size) in sizes.iter().enumerate() {
        assert_eq!(log.push(1, &payload(i as u64 + 1, *size)).unwrap(), i as u64 + 1);
    }
    (disk, log, run)
}

fn frames(sizes: &[usize]) -> Vec<(u64, Vec<u8>)> {
    sizes.iter().zip(1..).map(|(size, lsn)| (lsn, payload(lsn, *size))).collect()
}

/// Everything after the cut reads as zeros, as a segment does that was never written there. The
/// frames that end before it are read, whatever part of the next one is left.
#[test]
fn a_log_cut_at_every_byte_gives_the_frames_before_the_cut() {
    let sizes = [100, 5000, 0];
    let (disk, _log, run) = log_of(&sizes);
    let whole = disk.now()[FIRST].clone();
    // Where the last byte of each frame that is not padding ends.
    let ends = [BLOCK + 164, 2 * BLOCK + 5064, 4 * BLOCK + 64];
    for cut in BLOCK..=4 * BLOCK + 100 {
        disk.edit(FIRST, |f| {
            f.copy_from_slice(&whole);
            f[cut..].fill(0);
        });
        let kept = ends.iter().filter(|end| **end <= cut).count();
        let (read, torn) = read(&disk, &run, 0).unwrap_or_else(|e| panic!("cut at {cut}: {e}"));
        assert_eq!(read.len(), kept, "cut at {cut}");
        assert_eq!(read, frames(&sizes[..kept]), "cut at {cut}");
        // What is left of a frame is said, once enough is left to know it for one.
        if let Some(torn) = &torn {
            assert_eq!((torn.after, torn.file.as_str()), (kept as u64, FIRST));
        }
        let start = [BLOCK, 2 * BLOCK, 4 * BLOCK, 5 * BLOCK][kept];
        if kept == 3 || cut <= start {
            assert_eq!(torn, None, "cut at {cut}");
        } else if cut >= start + 24 {
            assert!(torn.is_some(), "cut at {cut}");
        }
    }
}

/// A file that is shorter than it was made is not one a crash leaves.
#[test]
fn a_file_of_any_shorter_length_is_refused() {
    let (disk, _log, run) = log_of(&[100]);
    let length = 5 * BLOCK;
    for short in (0..length).rev() {
        disk.edit(FIRST, |f| f.truncate(short));
        match read(&disk, &run, 0) {
            Err(WalError::SegmentLength { found, expected, .. }) if short >= BLOCK => {
                assert_eq!((found, expected), (short as u64, length as u64));
            }
            Err(WalError::SegmentUnreadable { .. }) if short < BLOCK => {}
            other => panic!("{short} bytes: {other:?}"),
        }
    }
}

/// A later frame says that the one with the flipped bit was durable, so the log is refused. The
/// newest frame has nothing after it, and is left out as if a crash had interrupted it.
#[test]
fn a_flipped_bit_is_damage_except_in_the_newest_frame() {
    let sizes = [40, 40, 40];
    let (disk, _log, run) = log_of(&sizes);
    let whole = disk.now()[FIRST].clone();
    for (index, start) in [BLOCK, 2 * BLOCK, 3 * BLOCK].into_iter().enumerate() {
        for bit in 0..104 * 8 {
            disk.edit(FIRST, |f| {
                f.copy_from_slice(&whole);
                f[start + bit / 8] ^= 1 << (bit % 8);
            });
            match read(&disk, &run, 0) {
                Err(WalError::Damaged { lsn, file, offset }) if index < 2 => {
                    assert_eq!(lsn, index as u64 + 1, "bit {bit}");
                    assert_eq!((file.as_str(), offset), (FIRST, start as u64));
                }
                Ok((read, Some(torn))) if index == 2 => {
                    assert_eq!(read, frames(&sizes[..2]), "bit {bit}");
                    assert_eq!((torn.after, torn.offset), (2, start as u64));
                }
                other => panic!("frame {index}, bit {bit}: {other:?}"),
            }
        }
    }
    // Damage to what the database file holds already costs nothing.
    disk.edit(FIRST, |f| {
        f.copy_from_slice(&whole);
        f[BLOCK + 70] ^= 1;
    });
    assert_eq!(read(&disk, &run, 1).unwrap(), (frames(&sizes)[1..].to_vec(), None));
}

/// The payload of the newest frame is damaged too, but not its header, which says that the one
/// before it was durable: at most one commit can be lost to damage without its being seen.
#[test]
fn a_damaged_frame_still_says_what_was_durable_before_it() {
    let (disk, _log, run) = log_of(&[40, 40, 40]);
    disk.edit(FIRST, |f| {
        f[2 * BLOCK + 70] ^= 1;
        f[3 * BLOCK + 70] ^= 1;
    });
    let damaged = read(&disk, &run, 0).unwrap_err();
    assert!(matches!(damaged, WalError::Damaged { lsn: 2, .. }), "{damaged}");
    // Its header gone as well, nothing says it.
    disk.edit(FIRST, |f| f[3 * BLOCK + 30] ^= 1);
    let (read, torn) = read(&disk, &run, 0).unwrap();
    assert_eq!((read.len(), torn.unwrap().after), (1, 1));
}

/// The last frame of a segment is damaged, and the next segment was taken into use without a
/// frame in it: only its header says that everything before it was durable.
#[test]
fn a_segments_header_says_that_what_is_before_it_was_durable() {
    let (disk, log, run) = log_of(&[100, 100, 100, 100]);
    log.push(1, b"in the next segment").unwrap();
    let second = "001.wal";
    disk.edit(second, |f| f[BLOCK..].fill(0));
    assert_eq!(read(&disk, &run, 0).unwrap().0.len(), 4);
    disk.edit(FIRST, |f| f[4 * BLOCK + 70] ^= 1);
    let damaged = read(&disk, &run, 0).unwrap_err();
    assert!(matches!(damaged, WalError::Damaged { lsn: 4, .. }), "{damaged}");
}

/// Two frames on their way at once: a cut can keep the second and lose the first. Neither was
/// acknowledged, so the log ends before them and the node starts.
#[test]
fn a_later_frame_without_the_one_before_it_is_no_damage() {
    let disk = Disk::default();
    disk.fail(Call::DirectOpen, 0, libc::EINVAL);
    let (log, run) = new_log(&disk, SMALL);
    log.push(1, &payload(1, 50)).unwrap();
    log.write_only(1, &payload(2, 50)).unwrap();
    log.write_only(1, &payload(3, 50)).unwrap();
    let mut seen = std::collections::BTreeSet::new();
    for image in disk.images(disk.cuts() - 1, 7, 0) {
        let (read, _) = read(&Disk::holding(&image), &run, 0).unwrap();
        assert_eq!(read, frames(&[50; 3])[..read.len()]);
        let second_alone = image[FIRST][3 * BLOCK] != 0 && image[FIRST][2 * BLOCK] == 0;
        seen.insert((read.len(), second_alone));
    }
    assert!(seen.contains(&(1, true)), "no image kept the second alone: {seen:?}");
    assert!(seen.contains(&(3, false)), "{seen:?}");

    // Once they are durable, the next frame says so.
    log.sync_only().unwrap();
    log.push(1, &payload(4, 50)).unwrap();
    disk.edit(FIRST, |f| f[2 * BLOCK..3 * BLOCK].fill(0));
    let missing = read(&disk, &run, 0).unwrap_err();
    assert!(matches!(missing, WalError::MissingCommit { lsn: 2 }), "{missing}");
}

/// The same across the end of a segment. The header of the next one says that what is before it
/// was durable, so that has to be true when it is written.
#[test]
fn frames_on_their_way_across_two_segments_are_no_damage() {
    let disk = Disk::default();
    disk.fail(Call::DirectOpen, 0, libc::EINVAL);
    let (log, run) = new_log(&disk, SMALL);
    let from = disk.cuts();
    for lsn in 1..=6 {
        log.write_only(1, &payload(lsn, 50)).unwrap();
    }
    for cut in from..disk.cuts() {
        for image in disk.images(cut, 7, 0) {
            let (read, _) = read(&Disk::holding(&image), &run, 0)
                .unwrap_or_else(|e| panic!("cut at {cut}: {e}"));
            assert_eq!(read, frames(&[50; 6])[..read.len()]);
        }
    }
}

/// A client can store the bytes of a frame, and once the frame around them is damaged the reader
/// comes upon them at the start of a block. It cannot store the run.
#[test]
fn bytes_of_a_frame_in_a_payload_are_not_read_as_one() {
    let mut forged = vec![0; 2 * BLOCK - HEADER];
    let guess = RunId(*b"a client's guess");
    encode(&guess, 2, 1, 1, b"never committed", &mut forged[BLOCK - HEADER..]);
    let disk = Disk::default();
    let (log, run) = new_log(&disk, SMALL);
    log.push(1, &payload(1, 50)).unwrap();
    log.push(1, &forged).unwrap();
    assert!(disk.now()[FIRST][3 * BLOCK..].starts_with(b"KWLF"), "it starts a block");
    assert_eq!(read(&disk, &run, 0).unwrap().0.len(), 2);
    disk.edit(FIRST, |f| f[2 * BLOCK + 100] ^= 1);
    let (read, torn) = read(&disk, &run, 0).unwrap();
    assert_eq!(read, vec![(1, payload(1, 50))]);
    assert_eq!(torn.unwrap().offset, 2 * BLOCK as u64);
}

/// A barrier leaves a hole in the numbers. A database file that has lost it is refused.
#[test]
fn a_commit_in_neither_the_log_nor_the_database_file_is_refused() {
    let (disk, log, run) = log_of(&[50, 50]);
    log.barrier(3).unwrap();
    log.push(1, &payload(4, 50)).unwrap();
    assert_eq!(read(&disk, &run, 3).unwrap().0, vec![(4, payload(4, 50))]);
    let missing = read(&disk, &run, 2).unwrap_err();
    assert!(matches!(missing, WalError::MissingCommit { lsn: 3 }), "{missing}");
    let missing = read(&disk, &run, 0).unwrap_err();
    assert!(matches!(missing, WalError::MissingCommit { lsn: 3 }), "{missing}");
}

/// A ring that has gone around: segments 4, 5 and 3 in the three files, and the disk after each
/// segment was taken into use.
fn laps() -> (Disk, RunId, Vec<disk::Image>) {
    let disk = Disk::default();
    let (log, run) = new_log(&disk, SMALL);
    let mut images = vec![disk.now()];
    for lsn in 1..=18 {
        log.push(1, &payload(lsn, 50)).unwrap();
        log.release(lsn - 1);
        if lsn % 4 == 1 {
            images.push(disk.now());
        }
    }
    (disk, run, images)
}

/// Each file replaced by itself as it was at any earlier time of the run: it is refused, or it
/// changes nothing. The exception is the newest segment, which then looks like one that was
/// never reached; that is the damage to the end of the log no reader can see.
#[test]
fn a_segment_from_an_earlier_lap_is_refused_under_every_number() {
    let (disk, run, images) = laps();
    let now = disk.now();
    let good = read(&disk, &run, 9).unwrap().0;
    assert_eq!(good.last().unwrap().0, 18);
    let mut refused = 0;
    for (name, newest) in now.iter().zip([false, true, false]).map(|((name, _), n)| (name, n)) {
        for image in &images {
            let mut mixed = now.clone();
            mixed.insert(name.clone(), image[name].clone());
            match read(&Disk::holding(&mixed), &run, 9) {
                Err(WalError::SegmentStale { file } | WalError::Damaged { file, .. }) => {
                    assert_eq!(&file, name);
                    refused += 1;
                }
                Err(WalError::MissingCommit { .. }) => refused += 1,
                Ok((read, _)) if newest => assert!(good.starts_with(&read)),
                Ok((read, _)) => assert_eq!(read, good, "{name}"),
                Err(e) => panic!("{e}"),
            }
        }
    }
    assert!(refused >= 6, "{refused}");
}

/// Each file replaced by any file of the run before, or gone, or changed with another.
#[test]
fn a_segment_of_another_run_or_none_is_refused_under_every_number() {
    let (disk, run, _) = laps();
    let now = disk.now();
    let (other, _, _) = laps();
    let names: Vec<_> = now.keys().cloned().collect();
    for name in &names {
        for strange in other.now().values() {
            let mut mixed = now.clone();
            mixed.insert(name.clone(), strange.clone());
            let refused = read(&Disk::holding(&mixed), &run, 0).unwrap_err();
            assert!(matches!(refused, WalError::OtherRun), "{refused}");
        }
        let mut less = now.clone();
        less.remove(name);
        match read(&Disk::holding(&less), &run, 0).unwrap_err() {
            // The newest gone, the others are of a ring that must have had a third file.
            WalError::SegmentMissing { file } => assert_eq!(&file, name),
            WalError::SegmentStale { .. } => {}
            e => panic!("{e}"),
        }
        for with in names.iter().filter(|n| *n != name) {
            let mut mixed = now.clone();
            mixed.insert(name.clone(), now[with].clone());
            mixed.insert(with.clone(), now[name].clone());
            let refused = read(&Disk::holding(&mixed), &run, 0).unwrap_err();
            assert!(matches!(refused, WalError::SegmentStale { .. }), "{refused}");
        }
    }
}

#[test]
fn a_log_that_is_missing_or_anothers_is_refused_and_each_is_named() {
    let (disk, _log, run) = log_of(&[50]);
    let another = RunId(*b"another-run-here");
    let health = health();
    let refusal = |disk: &Disk, store: &StoreId, run: &RunId| {
        recover(disk, &health, store, run, 0).err().expect("refused")
    };
    assert!(matches!(refusal(&Disk::default(), &STORE, &run), WalError::Missing));
    assert!(matches!(refusal(&disk, &STORE, &another), WalError::OtherRun));
    let strange = StoreId(*b"some other store");
    assert!(matches!(refusal(&disk, &strange, &run), WalError::OtherStore));

    disk.edit(FIRST, |f| f[41] ^= 1);
    let refused = refusal(&disk, &STORE, &run);
    assert!(matches!(&refused, WalError::SegmentUnreadable { file } if file == FIRST));

    // A segment of a newer build.
    disk.edit(FIRST, |f| {
        f[41] ^= 1;
        f[4] = 9;
        let sum = xxh3_64(&f[..68]);
        f[68..76].copy_from_slice(&sum.to_le_bytes());
    });
    let refused = refusal(&disk, &STORE, &run);
    assert!(matches!(refused, WalError::UnknownFormat { found: 9, .. }), "{refused}");
}

/// What a refusal says is all an operator has. None of them names the run.
#[test]
fn every_refusal_says_what_happened_and_what_to_do() {
    let file = || FIRST.to_string();
    let all = [
        (WalError::Missing, "commit log is missing"),
        (WalError::OtherRun, "another run"),
        (WalError::OtherStore, "another store"),
        (WalError::SegmentMissing { file: file() }, "is missing"),
        (WalError::SegmentUnreadable { file: file() }, "damaged"),
        (WalError::SegmentLength { file: file(), found: 1, expected: 2 }, "damaged"),
        (WalError::SegmentStale { file: file() }, "another point in time"),
        (WalError::Damaged { lsn: 7, file: file(), offset: 4096 }, "commit 7 cannot be read"),
        (WalError::MissingCommit { lsn: 7 }, "neither in the commit log nor in the database"),
        (
            WalError::NotItsLog { dir: "/data/kimmy.wal".into(), lsn: 7 },
            "move /data/kimmy.wal aside",
        ),
    ];
    for (error, says) in all {
        let text = error.to_string();
        assert!(text.contains(says), "{text}");
        assert!(text.contains("empty data directory"), "{text}");
        let refused = crate::StorageError::from(error);
        assert!(matches!(refused, crate::StorageError::RefusedStore { .. }), "{refused:?}");
    }
    for newer in [
        WalError::UnknownFormat { file: file(), found: 2 },
        WalError::UnknownFlags { file: file(), found: 2 },
    ] {
        assert!(newer.to_string().contains("newer build"), "{newer}");
    }
    // Whose log it is, and not which commits: those numbers are of two stores.
    let theirs = WalError::NotThisCopysLog { dir: "/data/kimmy.wal".into() };
    for says in ["another store", "another copy", "move /data/kimmy.wal aside", "hnsw"] {
        assert!(theirs.to_string().contains(says), "{theirs}");
    }
    let unknown = crate::StorageError::from(WalError::AppendFailed("wal_sync".into()));
    assert!(matches!(unknown, crate::StorageError::OutcomeUnknown(_)));
}

/// Frames of a later format and with a flag, whose checksums are right, wherever they stand.
#[test]
fn a_frame_a_newer_build_wrote_is_refused() {
    for (at, value) in [(4, 2), (6, 1)] {
        let (disk, _log, run) = log_of(&[50, 50]);
        disk.edit(FIRST, |f| {
            let frame = &mut f[2 * BLOCK..];
            frame[at] = value;
            let sum = xxh3_64(&frame[..48]);
            frame[48..56].copy_from_slice(&sum.to_le_bytes());
        });
        match read(&disk, &run, 0).unwrap_err() {
            WalError::UnknownFormat { found: 2, .. } if at == 4 => {}
            WalError::UnknownFlags { found: 1, .. } if at == 6 => {}
            e => panic!("{e}"),
        }
    }
}

/// Lengths that a right checksum vouches for and that the segment has no room for.
#[test]
fn a_length_past_the_segment_is_not_read_or_allocated() {
    for length in [4 * BLOCK as u32, u32::MAX - 64, u32::MAX] {
        let (disk, _log, run) = log_of(&[50, 50]);
        disk.edit(FIRST, |f| {
            let frame = &mut f[2 * BLOCK..];
            frame[44..48].copy_from_slice(&length.to_le_bytes());
            let sum = xxh3_64(&frame[..48]);
            frame[48..56].copy_from_slice(&sum.to_le_bytes());
        });
        let (read, torn) = read(&disk, &run, 0).unwrap();
        assert_eq!(read.len(), 1);
        assert_eq!(torn.unwrap().offset, 2 * BLOCK as u64);
    }
}

/// Reading changes nothing.
#[test]
fn a_log_can_be_read_again() {
    let (disk, _, run) = log_of(&[50, 5000]);
    let before = disk.now();
    assert_eq!(read(&disk, &run, 0).unwrap(), read(&disk, &run, 0).unwrap());
    assert_eq!(disk.now(), before);
}

/// The disk said that it wrote the header that took a segment into use, and did not. The frames
/// behind it are whole and were acknowledged, so they cannot be passed over. In a new ring, and
/// in one that an earlier run has filled.
#[test]
fn a_segment_whose_header_was_not_written_is_refused_in_every_lap() {
    let disk = Disk::default();
    let mut run = new_log(&disk, SMALL).1;
    for (ring_of_run, last) in [(1, 0), (2, 26)] {
        let base = marked(last, &run);
        let prepared = prepare(Arc::new(disk.clone()), health(), SMALL, STORE, base).unwrap();
        assert_ne!(run, *prepared.run());
        run = *prepared.run();
        let log = prepared.committed();
        let mut before = disk.now();
        for commit in 1..=26 {
            let lsn = last + commit;
            log.append(lsn, 1, &payload(lsn, 50)).unwrap();
            log.release(lsn - 1);
            let now = disk.now();
            if commit > 1 && commit % 4 == 1 {
                let name = now.keys().find(|n| now[*n][..BLOCK] != before[*n][..BLOCK]).unwrap();
                let mut lost = now.clone();
                lost.get_mut(name).unwrap()[..BLOCK].copy_from_slice(&before[name][..BLOCK]);
                let refused = read(&Disk::holding(&lost), &run, lsn - 1);
                assert!(refused.is_err(), "ring {ring_of_run}: commit {lsn} is dropped");
                if commit < 12 {
                    let stale =
                        matches!(&refused, Err(WalError::SegmentStale { file }) if file == name);
                    assert!(stale, "{refused:?}");
                }
            }
            before = now;
        }
    }
}

/// A segment that the run has not used still begins with a frame of the run before. Damage to that
/// costs nothing.
#[test]
fn a_flipped_bit_in_a_frame_of_an_earlier_run_is_no_damage() {
    let disk = Disk::default();
    let (log, run) = new_log(&disk, SMALL);
    (1..=11).for_each(|lsn| log.append(lsn, 1, &payload(lsn, 50)).unwrap());
    let base = marked(11, &run);
    let prepared = prepare(Arc::new(disk.clone()), health(), SMALL, STORE, base).unwrap();
    let run = *prepared.run();
    prepared.committed().append(12, 1, b"x").unwrap();
    let whole = disk.now();
    for name in ["001.wal", "002.wal"] {
        assert!(whole[name][BLOCK..].starts_with(b"KWLF"), "premise");
        for bit in 0..(HEADER + 50 + 8) * 8 {
            let disk = Disk::holding(&whole);
            disk.edit(name, |f| f[BLOCK + bit / 8] ^= 1 << (bit % 8));
            let found = read(&disk, &run, 11).unwrap_or_else(|e| panic!("{name}, bit {bit}: {e}"));
            assert_eq!(found, (vec![(12, b"x".to_vec())], None));
        }
    }
}

/// Only what can be the commit after the last one is said to be torn: not a damaged frame that
/// the database file holds already, nor what an earlier lap left behind the end, though a client
/// chose it to begin as a frame does.
#[test]
fn what_cannot_be_the_next_commit_is_not_called_torn() {
    let (disk, _log, run) = log_of(&[40, 40]);
    let whole = disk.now()[FIRST].clone();
    for bit in 0..104 * 8 {
        disk.edit(FIRST, |f| {
            f.copy_from_slice(&whole);
            f[2 * BLOCK + bit / 8] ^= 1 << (bit % 8);
        });
        let (frames, torn) = read(&disk, &run, 2).unwrap();
        assert!(frames.is_empty());
        // A number that was made into the next one by the damage cannot be told from it.
        if !(24..32).contains(&(bit / 8)) {
            assert_eq!(torn, None, "bit {bit}");
        }
        let (frames, torn) = read(&disk, &run, 1).unwrap();
        assert!(frames.is_empty());
        assert_eq!(torn.map(|t| t.after), Some(1), "bit {bit}");
    }

    let disk = Disk::default();
    let (log, run) = new_log(&disk, SMALL);
    let mut bait = vec![0; 2 * BLOCK - HEADER];
    bait[BLOCK - HEADER..][..4].copy_from_slice(b"KWLF");
    for lsn in 1..=3 {
        log.push(1, &bait).unwrap();
        log.release(lsn);
        log.push(1, &payload(lsn, 0)).unwrap();
        log.release(log.state().durable);
    }
    let end = log.push(1, b"x").unwrap();
    let left = disk.now()[FIRST][2 * BLOCK..].starts_with(b"KWLF");
    assert!(left, "premise: what the client chose stands behind the end");
    assert_eq!(read(&disk, &run, end - 1).unwrap(), (vec![(end, b"x".to_vec())], None));
}
