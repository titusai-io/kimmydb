//! Where a test puts its hand: the disk an engine's files are on, the size of the ring, and what happens at a few moments
//! of the open and of a commit.

use std::path::Path;
use std::sync::Arc;

use crate::checkpoint_sync::{LIMITS, Limits};
use crate::wal::{RealDir, Shape, WalDir};

/// The ring of a build for tests, small enough that a test goes round it. [`FULL_SIZE`] gives it the size of a build that
/// ships.
#[cfg(any(test, feature = "test-hooks"))]
pub(super) const SMALL: Shape =
    Shape { segment_bytes: 1 << 20, segments: 4, max_payload: 512 << 10 };

/// Set to `1` to give the engines of a test build the ring of a build that ships: for a measurement.
#[cfg(any(test, feature = "test-hooks"))]
const FULL_SIZE: &str = "KIMMY_TEST_FULL_SIZE_LOG";

#[cfg(not(any(test, feature = "test-hooks")))]
pub(super) fn shape() -> Shape {
    Shape::default()
}

#[cfg(any(test, feature = "test-hooks"))]
pub(super) fn shape() -> Shape {
    #[cfg(test)]
    if let Some(shape) = in_a_test::now().shape {
        return shape;
    }
    match std::env::var_os(FULL_SIZE) {
        Some(set) if set == "1" => Shape::default(),
        _ => SMALL,
    }
}

pub(super) fn directory(database: &Path) -> Arc<dyn WalDir> {
    #[cfg(test)]
    if let Some(disk) = in_a_test::now().disk {
        return Arc::new(disk);
    }
    Arc::new(RealDir::new(super::directory(database)))
}

/// The sizes of what is held for the database file, of which `held` is what the open asked for.
pub(crate) fn limits(held: Option<usize>) -> Limits {
    #[cfg(test)]
    if let Some(held) = in_a_test::now().held {
        return Limits { held, ..LIMITS };
    }
    Limits { held: held.unwrap_or(LIMITS.held), ..LIMITS }
}

/// A rule that a test breaks to see that it is needed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Broken {
    /// A commit is made in the database file, where it is seen, before the log has it.
    ShownFirst,
    /// The log lets go of what a checkpoint covers before the checkpoint is durable.
    ReleasedFirst,
    /// A barrier does not count itself.
    BarrierWithoutItsNumber,
    /// The replay does not say that the log is no longer needed.
    ReplayWithoutTheMark,
}

/// Whether a test breaks `rule`. Never in a build that ships.
#[cfg_attr(not(test), expect(unused_variables))]
pub(super) fn breaks(rule: Broken) -> bool {
    #[cfg(test)]
    return in_a_test::now().broken == Some(rule);
    #[cfg(not(test))]
    false
}

/// What a test sets for the engines that its thread opens and commits to.
#[cfg(test)]
pub(crate) mod in_a_test {
    use std::cell::RefCell;
    use std::rc::Rc;

    use std::io;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::SeqCst};
    use std::time::Duration;

    use redb::Database;

    use super::Broken;
    use crate::checkpoint_sync::{Blocks, RealFile};
    use crate::wal::Shape;
    use crate::wal::tests::disk::Disk;

    #[derive(Clone, Default)]
    pub(crate) struct Hooks {
        pub(crate) shape: Option<Shape>,
        /// The disk that the commit log is on, and that is told of every call to the database file.
        pub(crate) disk: Option<Disk>,
        /// How much of the database file the disk has room for, in bytes.
        pub(crate) room: Option<Arc<AtomicU64>>,
        /// While it is set, a sync of the database file does not return.
        pub(crate) stuck: Option<Arc<AtomicBool>>,
        /// The disk of the database file is one that seeks: every write to it takes this long, once it is sent to the disk.
        pub(crate) seeks: Option<Duration>,
        /// How much is held in memory for the database file, instead of what a build that ships holds.
        pub(crate) held: Option<usize>,
        /// While it is set, a sync of the database file does nothing and says that it was done.
        pub(crate) lying: Option<Arc<AtomicBool>>,
        /// A commit whose append was made is refused by the database file.
        pub(crate) refused: bool,
        pub(crate) broken: Option<Broken>,
        pub(crate) watch: Option<Rc<dyn Watch>>,
    }

    /// What a test is told.
    pub(crate) trait Watch {
        /// redb has opened the database file, and nothing of the log was looked at.
        fn opened(&self) {}
        /// Every row of the log is written, and the commit that holds them is not made. An error is the disk's.
        fn before_the_mark(&self) -> std::io::Result<()> {
            Ok(())
        }
        /// The database file holds every commit there is, durably.
        fn recovered(&self, _db: &Database) {}
        /// The writer is held, and a commit is about to be appended to the log.
        fn appending(&self) {}
        /// A reader can see this commit.
        fn visible(&self, _lsn: u64) {}
        /// A commit was made, by its number and the store it left.
        fn landed(&self, _db: &Database) {}
    }

    /// The database file of an engine that a test opens: the real one, with its calls told to a disk that can lose its power,
    /// and no more room than the test gives it.
    #[derive(Debug)]
    pub(crate) struct OnDisk {
        real: RealFile,
        journal: Option<Disk>,
        room: Option<Arc<AtomicU64>>,
        stuck: Option<Arc<AtomicBool>>,
        seeks: Option<Duration>,
        /// The writes that were not sent to the disk yet.
        unsent: AtomicU32,
        lying: Option<Arc<AtomicBool>>,
    }

    impl OnDisk {
        pub(crate) fn new(real: RealFile) -> Self {
            let Hooks { disk, room, stuck, seeks, lying, .. } = now();
            Self { real, journal: disk, room, stuck, seeks, unsent: AtomicU32::new(0), lying }
        }

        fn seek(&self) {
            if let Some(seek) = self.seeks {
                std::thread::sleep(seek * self.unsent.swap(0, SeqCst));
            }
        }

        fn short_of(&self, to: u64) -> u64 {
            self.room.as_ref().map_or(0, |room| to.saturating_sub(room.load(SeqCst)))
        }

        fn tell(&self, tell: impl FnOnce(&Disk)) {
            if let Some(journal) = &self.journal {
                tell(journal);
            }
        }
    }

    impl crate::checkpoint_sync::Disk for OnDisk {
        fn len(&self) -> io::Result<u64> {
            self.real.len()
        }

        fn read(&self, offset: u64, out: &mut [u8]) -> io::Result<()> {
            self.real.read(offset, out)
        }

        fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
            if self.short_of(offset + data.len() as u64) > 0 {
                return Err(io::Error::from_raw_os_error(libc::ENOSPC));
            }
            self.unsent.fetch_add(1, SeqCst);
            self.tell(|disk| disk.write_the_store(offset, data));
            self.real.write(offset, data)
        }

        fn set_len(&self, len: u64) -> io::Result<()> {
            self.tell(|disk| disk.set_len_of_the_store(len));
            self.real.set_len(len)
        }

        fn allocate(&self, from: u64, to: u64) -> io::Result<Blocks> {
            match self.short_of(to) {
                0 => self.real.allocate(from, to),
                short => Ok(Blocks::Missing { short }),
            }
        }

        fn sync(&self) -> io::Result<()> {
            while self.stuck.as_ref().is_some_and(|stuck| stuck.load(SeqCst)) {
                std::thread::sleep(Duration::from_millis(1));
            }
            if self.lying.as_ref().is_some_and(|lying| lying.load(SeqCst)) {
                return Ok(());
            }
            self.seek();
            self.real.sync()?;
            self.tell(Disk::sync_the_store);
            Ok(())
        }

        fn write_out(&self, offset: u64, len: u64) -> io::Result<()> {
            self.seek();
            self.real.write_out(offset, len)
        }

        fn will_need(&self, offset: u64, len: u64) {
            self.real.will_need(offset, len);
        }

        fn close(&self) -> io::Result<()> {
            self.real.close()
        }
    }

    thread_local! {
        static NOW: RefCell<Hooks> = RefCell::new(Hooks::default());
    }

    pub(crate) fn now() -> Hooks {
        NOW.with_borrow(Clone::clone)
    }

    /// Run `f` with these hooks on this thread.
    pub(crate) fn with<T>(hooks: Hooks, f: impl FnOnce() -> T) -> T {
        struct Before(Hooks);
        impl Drop for Before {
            fn drop(&mut self) {
                NOW.set(std::mem::take(&mut self.0));
            }
        }
        let _before = Before(NOW.replace(hooks));
        f()
    }

    /// The commit to the database file of what the log has.
    pub(crate) fn land(txn: crate::capture::Txn) -> Result<(), redb::CommitError> {
        if now().refused {
            let refused = redb::StorageError::Io(io::Error::other("refused by a test"));
            return Err(redb::CommitError::Storage(refused));
        }
        txn.commit()
    }

    pub(crate) fn watch(tell: impl FnOnce(&dyn Watch)) {
        if let Some(watch) = now().watch {
            tell(&*watch);
        }
    }
}
