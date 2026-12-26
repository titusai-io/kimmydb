//! The calls to the real file.

use std::fs::File;

use super::super::{Disk as _, RealFile};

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

/// On a filesystem that has the call, which the one of the temporary directory is taken to be.
#[cfg(target_os = "linux")]
#[test]
fn a_file_that_grows_has_its_blocks() {
    const MIB: u64 = 1 << 20;
    let (file, real) = real_file();
    real.set_len(MIB).unwrap();
    assert_eq!((real.len().unwrap(), allocated(&file)), (MIB, MIB));

    // Reserved, the blocks are there and the length is as it was.
    real.reserve(3 * MIB).unwrap();
    assert_eq!((real.len().unwrap(), allocated(&file)), (MIB, 3 * MIB));
    real.write(MIB - 1, &[7]).unwrap();
    real.set_len(3 * MIB).unwrap();
    assert_eq!((real.len().unwrap(), allocated(&file)), (3 * MIB, 3 * MIB));
    let mut end = [1; 5];
    real.read(MIB - 1, &mut end).unwrap();
    assert_eq!(end, [7, 0, 0, 0, 0]);

    real.reserve(2 * MIB).unwrap();
    real.set_len(2 * MIB).unwrap();
    assert_eq!((real.len().unwrap(), allocated(&file)), (2 * MIB, 2 * MIB));
    real.write_out(0, 2 * MIB).unwrap();
    real.sync().unwrap();
    real.close().unwrap();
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
