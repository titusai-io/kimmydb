//! Reading a disk that seeks a megabyte at a time (ADR-304).
//!
//! The drop purger reads the pages of the rows it is about to remove before it
//! takes the writer (`Engine::warm_purge_chunk`). It reads them in key order,
//! one page at a time, and an index's key order is not the order its pages have
//! in the file: with the file cache too small to hold them, every page is a
//! seek. The pages of one collection do lie close together, though, because
//! they were written together. So a page that took as long as a seek is
//! followed by a read of the whole megabyte around it, which costs about one
//! seek more and leaves in the operating system's file cache what the purger
//! would have come back for, tens of pages at a time.
//!
//! **The time of the read decides**, and nothing else: no setting, and no guess
//! at the kind of disk. A page from the file cache, or from an SSD with little
//! else to do, comes back far below [`SEEK`], and then nothing here does
//! anything. An SSD whose queue is full can take as long as a seek too.
//!
//! **Only where a caller asks** ([`ReadAround::here`]): a request that reads
//! one document has no use for the pages around it.

use std::cell::Cell;
use std::time::{Duration, Instant};

use redb::StorageBackend;

/// How long a page read takes when it had to seek. The file cache answers in
/// microseconds, and so does an SSD that is not kept waiting; a seek alone takes
/// several milliseconds.
pub(crate) const SEEK: Duration = Duration::from_millis(4);

/// How much is read around a page that took a seek: one window of the file, at a
/// multiple of its size.
pub(crate) const WINDOW: u64 = 1024 * 1024;

thread_local! {
    static HERE: Cell<bool> = const { Cell::new(false) };
    /// Windows read by this thread, for the tests.
    #[cfg(test)]
    pub(crate) static WINDOWS: Cell<u64> = const { Cell::new(0) };
    /// Fail this thread's window reads, for the tests.
    #[cfg(test)]
    pub(crate) static FAIL: Cell<bool> = const { Cell::new(false) };
}

/// While it lives, the page reads of this thread that take a seek read the
/// window around the page too.
pub(crate) struct ReadAround {
    outer: bool,
    /// The thread that made it is the one it must be dropped on.
    _not_send: std::marker::PhantomData<*const ()>,
}

impl ReadAround {
    pub(crate) fn here() -> Self {
        Self { outer: HERE.replace(true), _not_send: std::marker::PhantomData }
    }
}

impl Drop for ReadAround {
    fn drop(&mut self) {
        HERE.set(self.outer);
    }
}

/// When a page read starts, on a thread that reads around; `None` on any other,
/// which is every read outside [`ReadAround`].
pub(crate) fn started() -> Option<Instant> {
    HERE.get().then(Instant::now)
}

/// After the page at `offset` was read: read the window around it, if the read
/// took a seek.
///
/// What it reads is dropped, and so is its error. The purpose is only that the
/// pages are in the file cache, and a page the caller needs is read, checked and
/// its error recorded when the caller comes to it. The file may shrink between
/// the two calls, which is such an error. After one, this thread reads around no
/// more until the next [`ReadAround::here`]: a sector the disk cannot read costs
/// its retries once and not again for every page near it.
pub(crate) fn after(backend: &impl StorageBackend, offset: u64, started: Option<Instant>) {
    if started.is_none_or(|started| started.elapsed() < SEEK) {
        return;
    }
    let Ok(len) = backend.len() else { return };
    let from = offset - offset % WINDOW;
    let Ok(size) = usize::try_from(len.saturating_sub(from).min(WINDOW)) else { return };
    #[cfg(test)]
    WINDOWS.set(WINDOWS.get() + 1);
    let read = backend.read(from, &mut vec![0; size]);
    #[cfg(test)]
    let read = if FAIL.get() {
        Err(redb::BackendError::Io(std::io::Error::other("a window that cannot be read")))
    } else {
        read
    };
    if read.is_err() {
        HERE.set(false);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A file of `len` bytes that notes each read.
    #[derive(Debug)]
    struct Noted {
        len: u64,
        reads: std::sync::Mutex<Vec<(u64, usize)>>,
    }

    impl StorageBackend for Noted {
        fn len(&self) -> Result<u64, redb::BackendError> {
            Ok(self.len)
        }
        fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), redb::BackendError> {
            self.reads.lock().unwrap().push((offset, out.len()));
            Ok(())
        }
        fn set_len(&self, _: u64) -> Result<(), redb::BackendError> {
            unreachable!()
        }
        fn sync_data(&self) -> Result<(), redb::BackendError> {
            unreachable!()
        }
        fn write(&self, _: u64, _: &[u8]) -> Result<(), redb::BackendError> {
            unreachable!()
        }
    }

    fn windows_read(len: u64, offset: u64, started: Option<Instant>) -> Vec<(u64, usize)> {
        let file = Noted { len, reads: Default::default() };
        after(&file, offset, started);
        file.reads.into_inner().unwrap()
    }

    /// An instant a seek ago.
    fn a_seek_ago() -> Option<Instant> {
        Some(Instant::now().checked_sub(SEEK).unwrap())
    }

    #[test]
    fn a_read_that_took_a_seek_reads_its_window_and_no_more() {
        let whole = WINDOW as usize;
        assert_eq!(windows_read(10 * WINDOW, 0, a_seek_ago()), [(0, whole)]);
        assert_eq!(windows_read(10 * WINDOW, WINDOW - 1, a_seek_ago()), [(0, whole)]);
        assert_eq!(windows_read(10 * WINDOW, WINDOW, a_seek_ago()), [(WINDOW, whole)]);
        // The file's last window ends where the file does.
        assert_eq!(windows_read(3 * WINDOW + 5, 3 * WINDOW, a_seek_ago()), [(3 * WINDOW, 5)]);
        // A page past the end, of a file that has shrunk: nothing to read there.
        assert!(windows_read(WINDOW, 3 * WINDOW, a_seek_ago()).iter().all(|r| r.1 == 0));
    }

    #[test]
    fn a_read_the_file_cache_answers_reads_nothing_more() {
        // An instant to come: no stall of the test's host makes it a slow read.
        let to_come = Instant::now() + Duration::from_secs(3600);
        assert!(windows_read(10 * WINDOW, 0, Some(to_come)).is_empty());
        assert!(windows_read(10 * WINDOW, 0, None).is_empty(), "nobody asked");
    }

    #[test]
    fn a_window_that_cannot_be_read_ends_the_reading_around_until_it_is_asked_for_again() {
        let _outer = ReadAround::here();
        {
            let _inner = ReadAround::here();
            FAIL.set(true);
            assert_eq!(windows_read(WINDOW, 0, a_seek_ago()).len(), 1);
            FAIL.set(false);
            assert!(started().is_none(), "it reads around after an error");
        }
        assert!(started().is_some(), "the next one starts afresh");
    }

    #[test]
    fn only_a_thread_that_asked_reads_around_and_only_until_it_is_done() {
        assert!(started().is_none());
        {
            let _outer = ReadAround::here();
            assert!(started().is_some());
            drop(ReadAround::here());
            assert!(started().is_some(), "the inner one ended the outer one");
            std::thread::spawn(|| assert!(started().is_none())).join().unwrap();
        }
        assert!(started().is_none());
    }
}
