//! A disk that journals what is asked of it and gives the images a power cut could leave.
//!
//! What a cut keeps for certain is what was written before a sync began that returned. Of every
//! later write each sector is there or not, and of every later change of the length the same.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::{Condvar, Mutex};

use super::super::{Blocks, Disk};
use super::Rng;

const SECTOR: usize = 512;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Op {
    Write {
        at: u64,
        data: Arc<[u8]>,
    },
    SetLen(u64),
    /// Blocks for the bytes between these two, and whether there was room.
    Allocate(u64, u64, bool),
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
        Self::Failed(call, on_the_flusher())
    }
}

fn on_the_flusher() -> bool {
    std::thread::current().name() == Some(super::super::FLUSHER)
}

#[derive(Debug, Default)]
struct Inner {
    before: Vec<u8>,
    now: Vec<u8>,
    journal: Vec<Op>,
    /// Of each entry, whether the flusher made the call.
    by_the_flusher: Vec<bool>,
    calls: usize,
    /// The number of the call to fail, and the error.
    fail: Option<(usize, i32)>,
    /// The longest a sync takes, and where its length comes from.
    slow: Option<(Duration, Rng)>,
    /// The most steps of the store's that a sync of the flusher takes, and where the number comes
    /// from. How many steps there were, and who waits for the flusher: a store that waits makes no
    /// step, and the sync ends then.
    paced: Option<(u64, Rng)>,
    steps: u64,
    waiting: usize,
    /// No sync returns while this is set.
    stuck: bool,
    /// No write returns, and none is seen, while this is set.
    writes_stuck: bool,
    /// No call for blocks returns, and none is seen, while this is set.
    allocations_stuck: bool,
    /// Syncs that have begun.
    begun: usize,
    /// The next sync panics.
    panics: bool,
    /// How many bytes from the first one on there are blocks for, and for how many there can be.
    /// `None` is a disk that is never full.
    blocks: u64,
    room: Option<u64>,
    /// The filesystem has no call that allocates.
    cannot_allocate: bool,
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
    fn note(&mut self, op: Op) {
        self.journal.push(op);
        self.by_the_flusher.push(on_the_flusher());
    }

    fn call(&mut self, name: &'static str) -> io::Result<()> {
        self.calls += 1;
        match self.fail {
            Some((call, errno)) if call == self.calls => {
                self.note(Op::failed(name));
                Err(io::Error::from_raw_os_error(errno))
            }
            _ => Ok(()),
        }
    }

    /// A write needs a block where the file has none yet.
    fn has_room(&mut self, end: u64) -> io::Result<()> {
        match self.room {
            Some(room) if end > room && end > self.blocks => {
                self.note(Op::failed("write"));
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

    /// Let each sync of the flusher take up to `longest` steps of the store's, by [`Self::step`].
    /// What overlaps with a sync then does not depend on how fast the machine is.
    pub(super) fn pace(&self, longest: u64, seed: u64) {
        self.with(|d| d.paced = Some((longest, Rng(seed))));
    }

    /// The store has done something.
    pub(super) fn step(&self) {
        self.with(|d| d.steps += 1);
    }

    pub(super) fn stick(&self, stuck: bool) {
        self.with(|d| d.stuck = stuck);
    }

    pub(super) fn stick_writes(&self, stuck: bool) {
        self.with(|d| d.writes_stuck = stuck);
    }

    pub(super) fn stick_allocations(&self, stuck: bool) {
        self.with(|d| d.allocations_stuck = stuck);
    }

    pub(super) fn panic_at_the_next_sync(&self) {
        self.with(|d| d.panics = true);
    }

    pub(super) fn room(&self, room: Option<u64>) {
        self.with(|d| d.room = room);
    }

    pub(super) fn cannot_allocate(&self) {
        self.with(|d| d.cannot_allocate = true);
    }

    /// Whether there is a block for every byte of the file.
    pub(super) fn has_its_blocks(&self) -> bool {
        self.with(|d| d.blocks >= d.now.len() as u64)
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

    /// Of each entry of the journal, whether the flusher made the call.
    pub(super) fn by_the_flusher(&self) -> Vec<bool> {
        self.with(|d| d.by_the_flusher.clone())
    }

    pub(super) fn reported_durable(&self, commit: u64) {
        self.with(|d| d.note(Op::Durable(commit)));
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
            let by_the_flusher = d.by_the_flusher[..cut].to_vec();
            Inner { before: d.before.clone(), now, journal, by_the_flusher, ..Inner::default() }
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
            d.has_room(at + data.len() as u64)?;
            let called = d.call("write");
            // A write that fails can have written some of it.
            let data = if called.is_ok() { data } else { &data[..data.len() / 2] };
            put(&mut d.now, at as usize, data);
            d.note(Op::Write { at, data: data.into() });
            called
        })
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        self.with(|d| {
            d.call("set_len")?;
            // What is past the end of a shorter file is given back.
            if len < d.now.len() as u64 {
                d.blocks = d.blocks.min(len);
            }
            d.now.resize(len as usize, 0);
            d.note(Op::SetLen(len));
            Ok(())
        })
    }

    fn allocate(&self, from: u64, to: u64) -> io::Result<Blocks> {
        let mut inner = self.0.0.lock();
        while inner.allocations_stuck {
            self.0.1.wait(&mut inner);
        }
        drop(inner);
        self.with(|d| {
            d.call("allocate")?;
            if d.cannot_allocate {
                return Ok(Blocks::CannotAllocate);
            }
            let short = d.room.map_or(0, |room| to.saturating_sub(room.max(d.blocks)));
            d.note(Op::Allocate(from, to, short == 0));
            if short > 0 {
                return Ok(Blocks::Missing { short });
            }
            // Blocks that begin past those there are leave a hole, which counts as none.
            if from <= d.blocks {
                d.blocks = d.blocks.max(to);
            }
            Ok(Blocks::All)
        })
    }

    fn sync(&self) -> io::Result<()> {
        let (covers, takes, until) = self.with(|d| {
            d.begun += 1;
            assert!(!std::mem::take(&mut d.panics), "a sync that panics, for the test");
            let takes = d.slow.as_mut().map(|(longest, rng)| {
                Duration::from_micros(rng.below(longest.as_micros() as u64 + 1))
            });
            let steps = d.paced.as_mut().map(|(longest, rng)| rng.below(*longest + 1));
            let until = steps.filter(|_| on_the_flusher()).map_or(0, |steps| d.steps + steps);
            (d.journal.len(), takes, until)
        });
        if let Some(takes) = takes {
            std::thread::sleep(takes);
        }
        let mut inner = self.0.0.lock();
        while inner.stuck || (inner.steps < until && inner.waiting == 0) {
            self.0.1.wait(&mut inner);
        }
        inner.call("sync")?;
        inner.note(Op::Sync { covers });
        Ok(())
    }

    fn write_out(&self, offset: u64, len: u64) -> io::Result<()> {
        self.with(|d| {
            d.call("write_out")?;
            d.note(Op::WriteOut(offset, len));
            Ok(())
        })
    }

    fn close(&self) -> io::Result<()> {
        Ok(())
    }

    fn waited_for(&self, waits: bool) {
        self.with(|d| if waits { d.waiting += 1 } else { d.waiting -= 1 });
    }
}
