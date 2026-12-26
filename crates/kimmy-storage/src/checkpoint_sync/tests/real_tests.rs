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

/// The bytes of the blocks the file has. The filesystem can count some of its own among them, so a
/// test asks for no exact number.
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
    assert_eq!(real.len().unwrap(), 0);
    assert!(allocated(&file) >= MIB);
    real.set_len(MIB).unwrap();
    real.write(MIB - 1, &[7]).unwrap();

    // The blocks are there first, and then the length.
    assert_eq!(real.allocate(MIB, 3 * MIB).unwrap(), Blocks::All);
    assert_eq!(real.len().unwrap(), MIB);
    assert!(allocated(&file) >= 3 * MIB);
    real.set_len(3 * MIB).unwrap();
    assert_eq!(real.len().unwrap(), 3 * MIB);
    assert!(allocated(&file) >= 3 * MIB);
    let mut end = [1; 5];
    real.read(MIB - 1, &mut end).unwrap();
    assert_eq!(end, [7, 0, 0, 0, 0]);

    // A shorter file gives back what is past its end, and one that grew without blocks has holes.
    real.set_len(2 * MIB).unwrap();
    assert!((2 * MIB..3 * MIB).contains(&allocated(&file)));
    real.set_len(8 * MIB).unwrap();
    real.write(6 * MIB, &[9; 4096]).unwrap();
    assert!(allocated(&file) < 3 * MIB);
    assert_eq!(real.allocate(0, 8 * MIB).unwrap(), Blocks::All);
    assert!(allocated(&file) >= 8 * MIB);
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
    real.write(0, &[1; 320]).unwrap();
    real.sync().unwrap();
    let before = allocated(&file);
    let Blocks::Missing { short } = real.allocate(MIB, 1 << 60).unwrap() else { panic!() };
    assert!(short > 1 << 59, "{short}");
    assert_eq!((real.len().unwrap(), allocated(&file)), (MIB, before));
}

/// The filesystem of a memory file has no count of its free space. One that is sealed against
/// growing refuses the call as well, as a filesystem without it does.
#[cfg(target_os = "linux")]
#[test]
fn a_refusal_is_told_from_a_full_disk_where_no_space_is_free() {
    use std::os::fd::{AsRawFd as _, FromRawFd as _};
    // SAFETY: a plain system call with a string that ends, whose descriptor is this one's to own.
    let file = unsafe {
        let descriptor = libc::memfd_create(c"no-count".as_ptr(), libc::MFD_ALLOW_SEALING);
        assert!(descriptor >= 0, "{}", std::io::Error::last_os_error());
        File::from_raw_fd(descriptor)
    };
    let real = RealFile::new(
        redb::backends::FileBackend::new(file.try_clone().unwrap()),
        file.try_clone().unwrap(),
    );
    assert_eq!(real.allocate(0, MIB).unwrap(), Blocks::Missing { short: MIB });
    // SAFETY: a plain system call on a descriptor this owns.
    let sealed = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_ADD_SEALS, libc::F_SEAL_GROW) };
    assert_eq!(sealed, 0, "{}", std::io::Error::last_os_error());
    assert_eq!(real.allocate(0, MIB).unwrap(), Blocks::CannotAllocate);
}

/// An error of a write is reported once, whatever its number, and is not passed over because a
/// missing call answers with the same one.
#[cfg(target_os = "linux")]
#[test]
fn an_error_of_a_write_that_is_waited_for_is_kept_where_the_call_is_there() {
    use super::super::file::write_out_answer;
    let error = std::io::Error::from_raw_os_error;
    for errno in [libc::EIO, libc::EINVAL, libc::EPERM, libc::EOPNOTSUPP, libc::ENOSYS] {
        let kept = write_out_answer(error(errno), Ok(())).unwrap_err();
        assert_eq!(kept.raw_os_error(), Some(errno));
    }
    // Without the call the pieces are not waited for, and the sync does it all.
    for errno in [libc::ENOSYS, libc::EPERM, libc::EINVAL, libc::EOPNOTSUPP] {
        write_out_answer(error(errno), Err(error(errno))).unwrap();
    }
}

/// An error of the disk is never taken for a call that is not there.
#[cfg(target_os = "linux")]
#[test]
fn only_a_missing_call_is_a_refusal() {
    let refused = |errno| super::super::file::refused(&std::io::Error::from_raw_os_error(errno));
    assert!([libc::EPERM, libc::EINVAL, libc::ENOSYS, libc::EOPNOTSUPP].into_iter().all(refused));
    assert!(![libc::EIO, libc::ENOSPC, libc::EDQUOT, libc::EINTR].into_iter().any(refused));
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
