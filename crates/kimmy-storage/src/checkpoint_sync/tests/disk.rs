//! A disk that journals what is asked of it and gives the images a power cut could leave.
//!
//! What a cut keeps for certain is what was written before a sync began that returned. Of every
//! later write each sector is there or not, and of every later change of the length the same.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::{Condvar, Mutex};

use super::super::Disk;
use super::Rng;

const SECTOR: usize = 512;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Op {
    Write {
        at: u64,
        data: Arc<[u8]>,
    },
    SetLen(u64),
    Reserve(u64),
    WriteOut(u64, u64),
    /// A sync that returned, and how many entries the journal had when it began.
    Sync {
        covers: usize,
    },
    /// A call that answered an error, and whether it was the flusher's.
    Failed(&'static str, bool),
    /// The test was told that everything up to this commit is durable.
    Durable(u64),
}

impl Op {
    fn failed(call: &'static str) -> Self {
        Self::Failed(call, std::thread::current().name() == Some(super::super::FLUSHER))
    }
}

#[derive(Debug, Default)]
struct Inner {
    before: Vec<u8>,
    now: Vec<u8>,
    journal: Vec<Op>,
    calls: usize,
    /// The number of the call to fail, and the error.
    fail: Option<(usize, i32)>,
    /// The longest a sync takes, and where its length comes from.
    slow: Option<(Duration, Rng)>,
    /// No sync returns while this is set.
    stuck: bool,
    /// No write returns, and none is seen, while this is set.
    writes_stuck: bool,
    /// Syncs that have begun.
    begun: usize,
    /// The next sync panics.
    panics: bool,
    /// How long the file may become.
    room: Option<u64>,
}

#[derive(Clone, Debug, Default)]
pub(super) struct SimDisk(Arc<(Mutex<Inner>, Condvar)>);

fn put(file: &mut Vec<u8>, at: usize, data: &[u8]) {
    if file.len() < at + data.len() {
        file.resize(at + data.len(), 0);
    }
    file[at..at + data.len()].copy_from_slice(data);
}

impl Inner {
    fn call(&mut self, name: &'static str) -> io::Result<()> {
        self.calls += 1;
        match self.fail {
            Some((call, errno)) if call == self.calls => {
                self.journal.push(Op::failed(name));
                Err(io::Error::from_raw_os_error(errno))
            }
            _ => Ok(()),
        }
    }

    fn has_room(&mut self, name: &'static str, len: u64) -> io::Result<()> {
        match self.room {
            Some(room) if len > room => {
                self.journal.push(Op::failed(name));
                Err(io::Error::from_raw_os_error(libc::ENOSPC))
            }
            _ => Ok(()),
        }
    }
}

impl SimDisk {
    pub(super) fn holding(image: Vec<u8>) -> Self {
        let disk = Self::default();
        disk.with(|d| {
            d.now = image.clone();
            d.before = image;
        });
        disk
    }

    fn with<T>(&self, f: impl FnOnce(&mut Inner) -> T) -> T {
        let out = f(&mut self.0.0.lock());
        self.0.1.notify_all();
        out
    }

    pub(super) fn slow(&self, longest: Duration, seed: u64) {
        self.with(|d| d.slow = Some((longest, Rng(seed))));
    }

    pub(super) fn stick(&self, stuck: bool) {
        self.with(|d| d.stuck = stuck);
    }

    pub(super) fn stick_writes(&self, stuck: bool) {
        self.with(|d| d.writes_stuck = stuck);
    }

    pub(super) fn panic_at_the_next_sync(&self) {
        self.with(|d| d.panics = true);
    }

    pub(super) fn room(&self, len: u64) {
        self.with(|d| d.room = Some(len));
    }

    /// Fail the call after `after` others from now, of any kind.
    pub(super) fn fail(&self, after: usize, errno: i32) {
        self.with(|d| d.fail = Some((d.calls + after + 1, errno)));
    }

    /// Return when `n` syncs have begun since the disk was made.
    pub(super) fn wait_for_sync_to_begin(&self, n: usize) {
        let mut inner = self.0.0.lock();
        while inner.begun < n {
            self.0.1.wait(&mut inner);
        }
    }

    pub(super) fn syncs_begun(&self) -> usize {
        self.with(|d| d.begun)
    }

    pub(super) fn now(&self) -> Vec<u8> {
        self.with(|d| d.now.clone())
    }

    pub(super) fn journal(&self) -> Vec<Op> {
        self.with(|d| d.journal.clone())
    }

    pub(super) fn reported_durable(&self, commit: u64) {
        self.with(|d| d.journal.push(Op::Durable(commit)));
    }

    /// How many entries the journal has: the last point to cut the power at.
    pub(super) fn calls(&self) -> usize {
        self.with(|d| d.journal.len())
    }

    /// The last commit that was reported durable before the cut.
    pub(super) fn reported(&self, cut: usize) -> u64 {
        let durable = |op: &Op| if let Op::Durable(n) = op { Some(*n) } else { None };
        self.with(|d| d.journal[..cut].iter().filter_map(durable).max().unwrap_or(0))
    }

    /// One image that a power cut after the first `cut` entries can leave.
    pub(super) fn image(&self, cut: usize, rng: &mut Rng) -> Vec<u8> {
        self.with(|d| {
            let journal = &d.journal[..cut];
            let syncs = journal.iter().filter_map(|op| match op {
                Op::Sync { covers } => Some(*covers),
                _ => None,
            });
            let certain = syncs.max().unwrap_or(0);
            // None of it, all of it, and something in between.
            let keep = [0, 10, 50, 90, 100][rng.below(5) as usize];
            let mut image = d.before.clone();
            for (i, op) in journal.iter().enumerate() {
                let mut kept = || i < certain || rng.below(100) < keep;
                match op {
                    Op::SetLen(len) if kept() => image.resize(*len as usize, 0),
                    Op::Write { at, data } => {
                        for (n, sector) in data.chunks(SECTOR).enumerate() {
                            let at = *at as usize + n * SECTOR;
                            // Past the end nothing is found again, whatever reached the disk.
                            if kept() && at < image.len() {
                                let fits = sector.len().min(image.len() - at);
                                put(&mut image, at, &sector[..fits]);
                            }
                        }
                    }
                    _ => {}
                }
            }
            image
        })
    }

    /// The disk as the next process finds it when this one was killed after the first `cut`
    /// entries: everything written is there, and what was not synced is still not durable.
    pub(super) fn after_a_kill(&self, cut: usize) -> Self {
        let disk = self.with(|d| {
            let mut now = d.before.clone();
            for op in &d.journal[..cut] {
                match op {
                    Op::Write { at, data } => put(&mut now, *at as usize, data),
                    Op::SetLen(len) => now.resize(*len as usize, 0),
                    _ => {}
                }
            }
            let journal = d.journal[..cut].to_vec();
            Inner { before: d.before.clone(), now, journal, ..Inner::default() }
        });
        Self(Arc::new((Mutex::new(disk), Condvar::new())))
    }
}

impl Disk for SimDisk {
    fn len(&self) -> io::Result<u64> {
        self.with(|d| {
            d.call("len")?;
            Ok(d.now.len() as u64)
        })
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> io::Result<()> {
        self.with(|d| {
            d.call("read")?;
            let at = offset as usize;
            let found = d.now.get(at..at + out.len()).ok_or(io::ErrorKind::UnexpectedEof)?;
            out.copy_from_slice(found);
            Ok(())
        })
    }

    fn write(&self, at: u64, data: &[u8]) -> io::Result<()> {
        let mut inner = self.0.0.lock();
        while inner.writes_stuck {
            self.0.1.wait(&mut inner);
        }
        drop(inner);
        self.with(|d| {
            let called = d.call("write");
            // A write that fails can have written some of it.
            let data = if called.is_ok() { data } else { &data[..data.len() / 2] };
            put(&mut d.now, at as usize, data);
            d.journal.push(Op::Write { at, data: data.into() });
            called
        })
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        self.with(|d| {
            d.call("set_len")?;
            d.has_room("set_len", len)?;
            d.now.resize(len as usize, 0);
            d.journal.push(Op::SetLen(len));
            Ok(())
        })
    }

    fn reserve(&self, len: u64) -> io::Result<()> {
        self.with(|d| {
            d.call("reserve")?;
            d.has_room("reserve", len)?;
            d.journal.push(Op::Reserve(len));
            Ok(())
        })
    }

    fn sync(&self) -> io::Result<()> {
        let (covers, takes) = self.with(|d| {
            d.begun += 1;
            assert!(!std::mem::take(&mut d.panics), "a sync that panics, for the test");
            let takes = d.slow.as_mut().map(|(longest, rng)| {
                Duration::from_micros(rng.below(longest.as_micros() as u64 + 1))
            });
            (d.journal.len(), takes)
        });
        if let Some(takes) = takes {
            std::thread::sleep(takes);
        }
        let mut inner = self.0.0.lock();
        while inner.stuck {
            self.0.1.wait(&mut inner);
        }
        inner.call("sync")?;
        inner.journal.push(Op::Sync { covers });
        Ok(())
    }

    fn write_out(&self, offset: u64, len: u64) -> io::Result<()> {
        self.with(|d| {
            d.call("write_out")?;
            d.journal.push(Op::WriteOut(offset, len));
            Ok(())
        })
    }

    fn close(&self) -> io::Result<()> {
        Ok(())
    }
}
