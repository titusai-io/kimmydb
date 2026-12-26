//! What the log asks of the filesystem, and the real one behind it. A test puts one there that
//! journals the calls and answers what a power cut would have left of them.

use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;

use super::{BLOCK, WriteMode};

/// The log's directory. Names are the names of files in it.
pub(crate) trait WalDir: Send + Sync {
    /// Make the directory if it is not there.
    fn make(&self) -> io::Result<()>;
    /// Sync the directory it is in, without which a power cut can take it away with all its files.
    fn sync_parent(&self) -> io::Result<()>;
    /// The files in it; none if it is not there.
    fn list(&self) -> io::Result<Vec<String>>;
    /// A new, empty file.
    fn create(&self, name: &str) -> io::Result<Box<dyn WalFile>>;
    /// An existing file, for reading and for writes of `mode`.
    fn open(&self, name: &str, mode: WriteMode) -> io::Result<Box<dyn WalFile>>;
    fn remove(&self, name: &str) -> io::Result<()>;
    fn sync(&self) -> io::Result<()>;
    /// The bytes that can be written on its disk, or `None` where the system does not say.
    fn free(&self) -> Option<u64>;
    /// Where it is, for whoever has to move it.
    fn place(&self) -> String;
}

/// One file of it.
pub(crate) trait WalFile: Send + Sync {
    fn len(&self) -> io::Result<u64>;
    /// Fill `out` from `offset`; an error if the file ends before.
    fn read(&self, out: &mut [u8], offset: u64) -> io::Result<()>;
    /// Write all of `data`. On a file opened for direct writes it is durable when this returns,
    /// and `data` and `offset` have to be aligned to a block.
    fn write(&self, data: &[u8], offset: u64) -> io::Result<()>;
    /// Make the file `bytes` long by writing zeros, so that its blocks are there and a write into
    /// them changes nothing else.
    fn allocate(&self, bytes: u64) -> io::Result<()>;
    /// Sync the data, and the length if it changed.
    fn sync(&self) -> io::Result<()>;
}

/// Whether the filesystem said that it does not do direct writes, which is an answer and not a
/// failure of the storage.
pub(super) fn refuses_direct(error: &io::Error) -> bool {
    matches!(error.kind(), io::ErrorKind::InvalidInput | io::ErrorKind::Unsupported)
        || matches!(error.raw_os_error(), Some(libc::EINVAL | libc::EOPNOTSUPP))
}

pub(crate) struct RealDir {
    path: PathBuf,
}

impl RealDir {
    pub(crate) fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }
}

impl WalDir for RealDir {
    fn make(&self) -> io::Result<()> {
        match std::fs::create_dir(&self.path) {
            Err(e) if e.kind() != io::ErrorKind::AlreadyExists => Err(e),
            _ => Ok(()),
        }
    }

    fn sync_parent(&self) -> io::Result<()> {
        // `parent` of a relative one-part path is empty, which names no directory.
        match self.path.parent().filter(|p| !p.as_os_str().is_empty()) {
            Some(parent) => File::open(parent)?.sync_all(),
            None => File::open(".")?.sync_all(),
        }
    }

    fn list(&self) -> io::Result<Vec<String>> {
        let entries = match std::fs::read_dir(&self.path) {
            Ok(entries) => entries,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e),
        };
        let mut names = Vec::new();
        for entry in entries {
            // A name that is not text is none of the log's.
            if let Ok(name) = entry?.file_name().into_string() {
                names.push(name);
            }
        }
        Ok(names)
    }

    fn create(&self, name: &str) -> io::Result<Box<dyn WalFile>> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(self.path.join(name))?;
        Ok(Box::new(RealFile(file)))
    }

    fn open(&self, name: &str, mode: WriteMode) -> io::Result<Box<dyn WalFile>> {
        let mut options = OpenOptions::new();
        options.read(true).write(true);
        if mode == WriteMode::Direct {
            direct(&mut options)?;
        }
        Ok(Box::new(RealFile(options.open(self.path.join(name))?)))
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        std::fs::remove_file(self.path.join(name))
    }

    fn sync(&self) -> io::Result<()> {
        File::open(&self.path)?.sync_all()
    }

    fn free(&self) -> Option<u64> {
        // Of a file in it: the directory can be on another disk than the one it is in.
        crate::migrate::available_bytes(&self.path.join("free"))
    }

    fn place(&self) -> String {
        self.path.display().to_string()
    }
}

#[cfg(target_os = "linux")]
fn direct(options: &mut OpenOptions) -> io::Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    options.custom_flags(libc::O_DIRECT | libc::O_DSYNC);
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn direct(_: &mut OpenOptions) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}

struct RealFile(File);

impl WalFile for RealFile {
    fn len(&self) -> io::Result<u64> {
        Ok(self.0.metadata()?.len())
    }

    fn read(&self, out: &mut [u8], offset: u64) -> io::Result<()> {
        self.0.read_exact_at(out, offset)
    }

    fn write(&self, data: &[u8], offset: u64) -> io::Result<()> {
        self.0.write_all_at(data, offset)
    }

    fn allocate(&self, bytes: u64) -> io::Result<()> {
        let zeros = vec![0u8; 1 << 20];
        let mut at = 0;
        while at < bytes {
            let n = zeros.len().min(usize::try_from(bytes - at).unwrap_or(usize::MAX));
            self.0.write_all_at(&zeros[..n], at)?;
            at += n as u64;
        }
        Ok(())
    }

    fn sync(&self) -> io::Result<()> {
        self.0.sync_data()
    }
}

/// Memory that starts on a block boundary, as a direct write needs it.
#[derive(Default)]
pub(super) struct AlignedBuffer(Vec<u8>);

impl AlignedBuffer {
    /// What is kept from one frame to the next. A longer frame's memory is given back.
    const KEPT: usize = 1 << 20;

    /// `bytes` bytes, with whatever they held.
    pub(super) fn get(&mut self, bytes: usize) -> &mut [u8] {
        if self.0.len() < bytes + BLOCK {
            self.0 = vec![0; bytes + BLOCK];
        }
        let skew = self.0.as_ptr().align_offset(BLOCK);
        &mut self.0[skew..skew + bytes]
    }

    pub(super) fn trim(&mut self) {
        if self.0.len() > Self::KEPT + BLOCK {
            self.0 = Vec::new();
        }
    }
}
