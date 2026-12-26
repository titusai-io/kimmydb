//! The calls to the real file.

use std::fs::File;

use super::super::{Blocks, Disk as _, RealFile};

fn real_file() -> (File, RealFile) {
    let file = tempfile::tempfile().unwrap();
    let real = RealFile::new(
        redb::backends::FileBackend::new(file.try_clone().unwrap()),
        file.try_clone().unwrap(),
    );
    (file, real)
}

fn allocated(file: &File) -> u64 {
    use std::os::unix::fs::MetadataExt as _;
    file.metadata().unwrap().blocks() * 512
}

const MIB: u64 = 1 << 20;

/// On a filesystem that has the call, which the one of the temporary directory is taken to be.
#[cfg(target_os = "linux")]
#[test]
fn a_file_is_given_blocks_past_its_end_and_in_its_holes() {
    let (file, real) = real_file();
    assert_eq!(real.allocate(0, MIB).unwrap(), Blocks::All);
    assert_eq!((real.len().unwrap(), allocated(&file)), (0, MIB));
    real.set_len(MIB).unwrap();
    real.write(MIB - 1, &[7]).unwrap();

    // The blocks are there first, and then the length.
    assert_eq!(real.allocate(MIB, 3 * MIB).unwrap(), Blocks::All);
    assert_eq!((real.len().unwrap(), allocated(&file)), (MIB, 3 * MIB));
    real.set_len(3 * MIB).unwrap();
    assert_eq!((real.len().unwrap(), allocated(&file)), (3 * MIB, 3 * MIB));
    let mut end = [1; 5];
    real.read(MIB - 1, &mut end).unwrap();
    assert_eq!(end, [7, 0, 0, 0, 0]);

    // A shorter file gives back what is past its end, and one that grew without blocks has holes.
    real.set_len(2 * MIB).unwrap();
    assert_eq!(allocated(&file), 2 * MIB);
    real.set_len(8 * MIB).unwrap();
    real.write(6 * MIB, &[9; 4096]).unwrap();
    assert!(allocated(&file) < 3 * MIB);
    assert_eq!(real.allocate(0, 8 * MIB).unwrap(), Blocks::All);
    assert_eq!(allocated(&file), 8 * MIB);
    let mut found = vec![1; 8 << 20];
    real.read(0, &mut found).unwrap();
    let mut expected = vec![0; 8 << 20];
    expected[(1 << 20) - 1] = 7;
    expected[6 << 20..][..4096].fill(9);
    assert!(found == expected, "the content changed");

    real.write_out(0, 2 * MIB).unwrap();
    real.sync().unwrap();
    real.close().unwrap();
}

/// No disk has room for this, and it is not filled to find that out.
#[cfg(target_os = "linux")]
#[test]
fn a_step_that_does_not_fit_takes_nothing() {
    let (file, real) = real_file();
    real.set_len(MIB).unwrap();
    let Blocks::Missing { short } = real.allocate(MIB, 1 << 60).unwrap() else { panic!() };
    assert!(short > 1 << 59, "{short}");
    assert_eq!((real.len().unwrap(), allocated(&file)), (MIB, 0));
}

/// As an earlier build and a restore leave it.
#[cfg(target_os = "linux")]
#[test]
fn a_store_with_holes_is_given_its_blocks_at_the_open() {
    use std::os::unix::fs::FileExt as _;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    let body = "x".repeat(2_000);
    {
        let engine = crate::Engine::open(&path).unwrap();
        let coll = engine.create_collection("shop", "orders").unwrap();
        let docs = (0..500).map(|n| bson::doc! { "n": n, "body": &body }).collect();
        engine.insert_many(&coll, docs).unwrap();
    }
    let whole = std::fs::read(&path).unwrap();
    let sparse = File::create(&path).unwrap();
    sparse.set_len(whole.len() as u64).unwrap();
    for (n, block) in whole.chunks(4096).enumerate() {
        if block.iter().any(|b| *b != 0) {
            sparse.write_all_at(block, n as u64 * 4096).unwrap();
        }
    }
    let len = whole.len() as u64;
    assert!(allocated(&sparse) < len, "no hole");
    let engine = crate::Engine::open(&path).unwrap();
    assert!(allocated(&sparse) >= sparse.metadata().unwrap().len());
    let coll = engine.get_collection("shop", "orders").unwrap();
    assert_eq!(engine.count(&coll, crate::WalkScope::Request).unwrap(), 500);
}

#[cfg(target_os = "linux")]
#[test]
fn a_store_that_grew_has_its_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    let engine = crate::Engine::open(&path).unwrap();
    let coll = engine.create_collection("shop", "orders").unwrap();
    let docs = (0..500).map(|n| bson::doc! { "n": n, "body": "x".repeat(2_000) }).collect();
    engine.insert_many(&coll, docs).unwrap();
    let file = File::open(&path).unwrap();
    let len = file.metadata().unwrap().len();
    assert!(len > 1 << 20 && allocated(&file) >= len, "{} of {len} bytes", allocated(&file));
}
