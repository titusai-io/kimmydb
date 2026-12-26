//! On the filesystem of the temporary directory, with whatever way of writing it takes.

use std::os::unix::fs::MetadataExt;

use super::*;

#[test]
fn a_log_on_a_real_filesystem_is_read_back() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wal");
    let real: Arc<dyn WalDir> = Arc::new(RealDir::new(&path));
    let health = health();
    let shape = Shape { segment_bytes: 3 << 20, segments: 2, max_payload: 2 << 20 };
    assert!(real.list().unwrap().is_empty(), "a directory that is not there");
    let prepared =
        prepare(Arc::clone(&real), Arc::clone(&health), shape, STORE, NoLogNeeded::never_had_one())
            .unwrap();
    let run = *prepared.run();
    let log = prepared.committed();
    println!("this filesystem gets {}", log.mode());
    for file in std::fs::read_dir(&path).unwrap() {
        let meta = file.unwrap().metadata().unwrap();
        assert_eq!(meta.len(), 3 << 20);
        assert!(meta.blocks() * 512 >= meta.len(), "its blocks are there before they are used");
    }
    // Frames on both sides of what the reader holds in memory, and one longer than it.
    let sizes = [100, 1_000_000, 0, 60_000, 1_500_000, 5];
    for (size, lsn) in sizes.iter().zip(1..) {
        log.push(1, &payload(lsn, *size)).unwrap();
    }
    let recovered = recover(&*real, &health, &STORE, &run, 1).unwrap();
    let frames: Vec<_> = recovered.frames().map(Result::unwrap).collect();
    assert_eq!(frames.len(), 5);
    for (frame, lsn) in frames.iter().zip(2..) {
        assert_eq!((frame.lsn, frame.items), (lsn, 1));
        assert_eq!(frame.payload, payload(lsn, sizes[lsn as usize - 1]));
    }
    assert_eq!(recovered.last_lsn(), 6);

    let first = std::fs::metadata(path.join("000.wal")).unwrap().ino();
    let base = recovered.applied();
    let next = prepare(Arc::clone(&real), Arc::clone(&health), shape, STORE, base).unwrap();
    assert_eq!(real.list().unwrap().len(), 2);
    let again = std::fs::metadata(path.join("000.wal")).unwrap().ino();
    assert_eq!(first, again, "the same file is used again");
    let log = next.committed();
    assert_eq!(log.push(1, b"x").unwrap(), 7);
    assert_eq!(health.failed(), None);
}

/// More than any disk has: the system is asked, and says so before a byte is written.
#[test]
fn a_real_filesystem_says_what_is_free() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wal");
    let shape = Shape { segment_bytes: 1 << 60, segments: 2, max_payload: 100 };
    let real = Arc::new(RealDir::new(&path));
    let error = prepare(real, health(), shape, STORE, NoLogNeeded::never_had_one()).err().unwrap();
    assert!(matches!(error, WalError::NoSpace { free: Some(1..), .. }), "{error}");
    assert_eq!(std::fs::read_dir(&path).unwrap().count(), 0);
}

#[test]
fn the_default_shape_is_the_one_the_decision_names() {
    let shape = Shape::default();
    assert_eq!(shape.bytes(), 256 << 20);
    assert_eq!((shape.segment_bytes, shape.max_payload), (64 << 20, 16 << 20));
}
