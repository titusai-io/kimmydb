//! What is asked of the database file, and the real file behind it. A test puts a disk there
//! that journals the calls and answers what a power cut would have left of them.

use std::fmt::Debug;
use std::fs::File;
use std::io;

use redb::{BackendError, StorageBackend as _};

/// Whether a part of the file has blocks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Blocks {
    /// It has all of them.
    All,
    /// The disk has no room for them, by `short` bytes.
    Missing { short: u64 },
    /// The filesystem has no call that allocates any.
    CannotAllocate,
}

/// The database file.
pub(crate) trait Disk: Debug + Send + Sync + 'static {
    fn len(&self) -> io::Result<u64>;
    /// Fill `out` from `offset`; an error if the file ends before.
    fn read(&self, offset: u64, out: &mut [u8]) -> io::Result<()>;
    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()>;
    /// Make the file `len` bytes long. A shorter one keeps no block past its end.
    fn set_len(&self, len: u64) -> io::Result<()>;
    /// Have blocks for the bytes from `from` to `to`, which may lie past the end, and leave the
    /// file's length and content as they are. No room is an answer and not an error. A step that
    /// plainly does not fit takes none of what is left.
    fn allocate(&self, from: u64, to: u64) -> io::Result<Blocks>;
    /// Make every write and length before this call durable.
    fn sync(&self) -> io::Result<()>;
    /// Send what was written of `len` bytes from `offset` to the disk and wait for that. It makes
    /// nothing durable: it bounds how much the next [`Self::sync`] sends at once.
    fn write_out(&self, offset: u64, len: u64) -> io::Result<()>;
    /// Ask for `len` bytes from `offset` to be brought into the file cache, without waiting. It is
    /// advice, and nothing says whether it was taken.
    fn will_need(&self, _offset: u64, _len: u64) {}
    fn close(&self) -> io::Result<()>;
    /// Somebody waits for the flusher from now on, or no longer.
    #[cfg(test)]
    fn waited_for(&self, _waits: bool) {}
}

/// The file as redb's own backend reads and writes it.
#[derive(Debug)]
pub(crate) struct RealFile {
    backend: redb::backends::FileBackend,
    /// Shares the backend's open file, for the calls the backend has no name for.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    file: File,
}

fn io_error(error: BackendError) -> io::Error {
    match error {
        BackendError::Io(error) => error,
        other => io::Error::other(other.to_string()),
    }
}

/// Whether the system said that there is no such call here, which is an answer and not a failure of
/// the storage: the filesystem has none (`EINVAL` from some), or a filter forbids it (`EPERM`).
/// What is asked is well formed, so `EINVAL` can mean nothing else.
///
/// Only for calls that write no data. One that waits for a write hands on whatever error the disk
/// gave, these among them: see [`write_out_answer`].
#[cfg(target_os = "linux")]
pub(super) fn refused(error: &io::Error) -> bool {
    matches!(
        error.raw_os_error(),
        Some(libc::EOPNOTSUPP | libc::ENOSYS | libc::EINVAL | libc::EPERM)
    )
}

/// What an error of `sync_file_range` comes to, given what the same call answered afterwards with no
/// flags, with which it does nothing. If the call is there, the error was the disk's. It is
/// reported once, and the sync that follows would say that all is well, so it counts as that
/// sync's failure, whatever its number.
#[cfg(target_os = "linux")]
pub(super) fn write_out_answer(error: io::Error, with_no_flags: io::Result<()>) -> io::Result<()> {
    if with_no_flags.is_ok() { Err(error) } else { Ok(()) }
}

impl RealFile {
    /// `file` shares its open file with the one `backend` was built on.
    pub(crate) fn new(backend: redb::backends::FileBackend, file: File) -> Self {
        Self { backend, file }
    }

    /// Allocate `len` bytes from `at`. What it answers as `short` is all of them.
    #[cfg(target_os = "linux")]
    fn fallocate(&self, at: u64, len: u64) -> io::Result<Blocks> {
        use std::os::fd::AsRawFd;
        let offset = |at: u64| {
            libc::off_t::try_from(at).map_err(|_| io::Error::from_raw_os_error(libc::EFBIG))
        };
        let (from, bytes) = (offset(at)?, offset(len)?);
        loop {
            let (file, mode) = (self.file.as_raw_fd(), libc::FALLOC_FL_KEEP_SIZE);
            // SAFETY: a plain system call on a descriptor this owns.
            if unsafe { libc::fallocate(file, mode, from, bytes) } == 0 {
                return Ok(Blocks::All);
            }
            let error = io::Error::last_os_error();
            match error.raw_os_error() {
                _ if refused(&error) => return Ok(Blocks::CannotAllocate),
                // The space went to somebody else meanwhile, or a quota ends before the disk does.
                Some(libc::ENOSPC | libc::EDQUOT) => return Ok(Blocks::Missing { short: len }),
                // A signal came in between: nothing was refused and nothing failed.
                Some(libc::EINTR) => {}
                _ => return Err(error),
            }
        }
    }

    /// How many bytes the disk is short of for the file to have a block for each of its first `to`,
    /// or 0 if it has room for them.
    ///
    /// What the file has already is not known exactly. The system's count of its blocks is too low
    /// where the filesystem compresses, and the holes it lists include blocks that were allocated
    /// and never written. Either way too much seems to be missing, so the smaller answer is taken.
    /// The list can be long, and is only read if the count says that there is no room.
    ///
    /// The count includes what the filesystem needs to find the blocks, so a little less can seem
    /// to be missing than is. Then the call for the blocks finds the disk full, and keeps those it
    /// has found.
    #[cfg(target_os = "linux")]
    fn short_of(&self, to: u64) -> io::Result<u64> {
        use std::os::fd::AsRawFd;
        use std::os::unix::fs::MetadataExt;
        // SAFETY: `fstatvfs` writes only into the struct handed to it, on a descriptor this owns.
        let mut disk: libc::statvfs = unsafe { std::mem::zeroed() };
        if unsafe { libc::fstatvfs(self.file.as_raw_fd(), &mut disk) } != 0 {
            let error = io::Error::last_os_error();
            return if refused(&error) { Ok(0) } else { Err(error) };
        }
        // The widths differ by platform.
        #[allow(clippy::useless_conversion)]
        let free = u64::from(disk.f_bavail).saturating_mul(u64::from(disk.f_frsize));
        let missing = to.saturating_sub(self.file.metadata()?.blocks().saturating_mul(512));
        if missing <= free {
            return Ok(0);
        }
        Ok(missing.min(self.holes(to)?).saturating_sub(free))
    }

    /// The bytes before `to` that no data was written to.
    #[cfg(target_os = "linux")]
    fn holes(&self, to: u64) -> io::Result<u64> {
        use std::os::fd::AsRawFd;
        let len = self.len()?;
        let end = to.min(len);
        // SAFETY: a plain system call on a descriptor this owns. It moves the file's position,
        // which nothing here reads or writes by.
        let seek = |at: u64, whence| unsafe {
            libc::lseek(self.file.as_raw_fd(), at as libc::off_t, whence)
        };
        let (mut at, mut holes) = (0, to - end);
        while at < end {
            // An error says that there is no more data, or no such call: a hole up to the end.
            let data = u64::try_from(seek(at, libc::SEEK_DATA)).map_or(end, |data| data.min(end));
            holes += data - at;
            if data == end {
                break;
            }
            at = u64::try_from(seek(data, libc::SEEK_HOLE)).unwrap_or(end);
        }
        Ok(holes)
    }
}

impl Disk for RealFile {
    fn len(&self) -> io::Result<u64> {
        self.backend.len().map_err(io_error)
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> io::Result<()> {
        self.backend.read(offset, out).map_err(io_error)
    }

    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.backend.write(offset, data).map_err(io_error)
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        self.backend.set_len(len).map_err(io_error)
    }

    #[cfg(target_os = "linux")]
    fn allocate(&self, from: u64, to: u64) -> io::Result<Blocks> {
        if from >= to {
            return Ok(Blocks::All);
        }
        // Asked first, because a call that fails halfway keeps what it found, and the disk would be
        // full of blocks that are of no use to anybody else.
        let short = self.short_of(to)?;
        if short > 0 {
            // A filesystem without the call may have no count of its free space either. The first
            // byte is where the header is, so this takes no block, but for a file that is empty:
            // then it is that one, which the file needs first.
            return Ok(match self.fallocate(0, 1)? {
                Blocks::CannotAllocate => Blocks::CannotAllocate,
                Blocks::All | Blocks::Missing { .. } => Blocks::Missing { short },
            });
        }
        self.fallocate(from, to - from)
    }

    #[cfg(not(target_os = "linux"))]
    fn allocate(&self, _: u64, _: u64) -> io::Result<Blocks> {
        Ok(Blocks::CannotAllocate)
    }

    fn sync(&self) -> io::Result<()> {
        self.backend.sync_data().map_err(io_error)
    }

    fn write_out(&self, offset: u64, len: u64) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd;
            let flags = libc::SYNC_FILE_RANGE_WAIT_BEFORE
                | libc::SYNC_FILE_RANGE_WRITE
                | libc::SYNC_FILE_RANGE_WAIT_AFTER;
            let call = |flags| {
                let file = self.file.as_raw_fd();
                // SAFETY: a plain system call on a descriptor this owns.
                match unsafe { libc::sync_file_range(file, offset as i64, len as i64, flags) } {
                    0 => Ok(()),
                    _ => Err(io::Error::last_os_error()),
                }
            };
            if let Err(error) = call(flags) {
                return write_out_answer(error, call(0));
            }
        }
        #[cfg(not(target_os = "linux"))]
        let _ = (offset, len);
        Ok(())
    }

    #[cfg(target_os = "linux")]
    fn will_need(&self, offset: u64, len: u64) {
        use std::os::fd::AsRawFd;
        let (Ok(offset), Ok(len)) = (offset.try_into(), len.try_into()) else { return };
        // SAFETY: a plain system call on a descriptor this owns, and it changes no data.
        unsafe {
            libc::posix_fadvise(self.file.as_raw_fd(), offset, len, libc::POSIX_FADV_WILLNEED);
        }
    }

    fn close(&self) -> io::Result<()> {
        self.backend.close().map_err(io_error)
    }
}
