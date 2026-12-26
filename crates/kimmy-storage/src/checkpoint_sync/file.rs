//! What is asked of the database file, and the real file behind it. A test puts a disk there
//! that journals the calls and answers what a power cut would have left of them.

use std::fmt::Debug;
use std::fs::File;
use std::io;

use redb::{BackendError, StorageBackend as _};

/// The database file.
pub(crate) trait Disk: Debug + Send + Sync + 'static {
    fn len(&self) -> io::Result<u64>;
    /// Fill `out` from `offset`; an error if the file ends before.
    fn read(&self, offset: u64, out: &mut [u8]) -> io::Result<()>;
    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()>;
    /// Make the file `len` bytes long. Where that is longer, it has blocks for them afterwards
    /// (where the filesystem can say so), and an error for want of space changes nothing.
    fn set_len(&self, len: u64) -> io::Result<()>;
    /// Have blocks for the file to be `len` bytes long, and leave its length as it is.
    fn reserve(&self, len: u64) -> io::Result<()>;
    /// Make every write and length before this call durable.
    fn sync(&self) -> io::Result<()>;
    /// Send what was written of `len` bytes from `offset` to the disk and wait for that. It makes
    /// nothing durable: it bounds how much the next [`Self::sync`] sends at once.
    fn write_out(&self, offset: u64, len: u64) -> io::Result<()>;
    fn close(&self) -> io::Result<()>;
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

/// Whether the filesystem said that it has no such call, which is an answer and not a failure of
/// the storage.
#[cfg(target_os = "linux")]
fn refused(error: &io::Error) -> bool {
    matches!(error.raw_os_error(), Some(libc::EOPNOTSUPP | libc::ENOSYS))
}

impl RealFile {
    /// `file` shares its open file with the one `backend` was built on.
    pub(crate) fn new(backend: redb::backends::FileBackend, file: File) -> Self {
        Self { backend, file }
    }

    /// Allocate the blocks from `from` to `to`. `false` where the filesystem cannot.
    #[cfg(target_os = "linux")]
    fn allocate(&self, mode: libc::c_int, from: u64, to: u64) -> io::Result<bool> {
        use std::os::fd::AsRawFd;
        let offset = |at: u64| {
            libc::off_t::try_from(at).map_err(|_| io::Error::from_raw_os_error(libc::EFBIG))
        };
        let (from, len) = (offset(from)?, offset(to - from)?);
        loop {
            // SAFETY: a plain system call on a descriptor this owns.
            if unsafe { libc::fallocate(self.file.as_raw_fd(), mode, from, len) } == 0 {
                return Ok(true);
            }
            let error = io::Error::last_os_error();
            if refused(&error) {
                return Ok(false);
            }
            // A signal came in between: nothing was refused and nothing failed.
            if error.kind() != io::ErrorKind::Interrupted {
                return Err(error);
            }
        }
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
        #[cfg(target_os = "linux")]
        {
            let old = self.len()?;
            if len > old {
                match self.allocate(0, old, len) {
                    Ok(true) => return Ok(()),
                    Ok(false) => {}
                    Err(error) => {
                        // Some of the blocks may have been found, and the disk is now full of them.
                        let _ = self.backend.set_len(old);
                        return Err(error);
                    }
                }
            }
        }
        self.backend.set_len(len).map_err(io_error)
    }

    fn reserve(&self, len: u64) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        {
            let old = self.len()?;
            if len > old {
                self.allocate(libc::FALLOC_FL_KEEP_SIZE, old, len)?;
            }
        }
        #[cfg(not(target_os = "linux"))]
        let _ = len;
        Ok(())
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
            // SAFETY: a plain system call on a descriptor this owns.
            let done = unsafe {
                libc::sync_file_range(self.file.as_raw_fd(), offset as i64, len as i64, flags)
            };
            if done != 0 {
                let error = io::Error::last_os_error();
                // An error of the disk is reported once, and it is reported here: the sync that
                // follows would say that all is well. So it counts as that sync's failure.
                if !refused(&error) && error.kind() != io::ErrorKind::Interrupted {
                    return Err(error);
                }
            }
        }
        #[cfg(not(target_os = "linux"))]
        let _ = (offset, len);
        Ok(())
    }

    fn close(&self) -> io::Result<()> {
        self.backend.close().map_err(io_error)
    }
}
