//! The log of the run in progress: append, barrier, release.

use std::sync::Arc;
use std::time::Instant;

use parking_lot::{Condvar, Mutex};

use super::error::{Result, WalError};
use super::file::{AlignedBuffer, WalFile};
use super::segment::{RunId, SegmentHeader};
use super::{BLOCK, Shape, WriteMode, frame};
use crate::health::StorageHealth;

/// The log. Appends and barriers are made by whoever holds the storage writer, one at a time;
/// [`Log::release`], [`Log::wait_for_room`] and [`Log::state`] by anyone.
pub(crate) struct Log {
    shape: Shape,
    mode: WriteMode,
    health: Arc<StorageHealth>,
    ring: Mutex<Ring>,
    /// Told when a release or a failure changes what [`Log::wait_for_room`] waits for.
    changed: Condvar,
}

struct Ring {
    slots: Vec<Slot>,
    /// The header of the segment in use.
    header: SegmentHeader,
    /// Where in it the next frame goes.
    offset: u64,
    next_lsn: u64,
    /// Every commit up to here is on the disk, in the log or in the database file.
    durable: u64,
    /// Every commit up to here is in the database file, durably.
    released: u64,
    /// The first write or sync that failed. No other is made after it: the kernel may have
    /// dropped the data and report success the next time.
    failed: Option<String>,
    buffer: AlignedBuffer,
}

/// A segment's file, and what of the log it holds.
pub(super) struct Slot {
    pub(super) name: String,
    pub(super) file: Box<dyn WalFile>,
    pub(super) last_lsn: u64,
    pub(super) used: u64,
}

/// Where the log stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LogState {
    /// The number of the next commit.
    pub(crate) next_lsn: u64,
    /// The last commit known to be durable.
    pub(crate) durable: u64,
    /// The last commit a checkpoint has covered.
    pub(crate) released: u64,
    /// The bytes of the segments that hold a commit no checkpoint has covered.
    pub(crate) held: u64,
    /// The bytes of the ring.
    pub(crate) capacity: u64,
}

impl Ring {
    fn at(&self) -> usize {
        ((self.header.number - 1) % self.slots.len() as u64) as usize
    }

    /// The slot after the one in use, if a checkpoint covers everything in it.
    fn next_free(&self) -> Option<usize> {
        let next = (self.at() + 1) % self.slots.len();
        (self.slots[next].last_lsn <= self.released).then_some(next)
    }

    fn fits(&self, shape: &Shape, bytes: u64) -> bool {
        self.offset + bytes <= shape.segment_bytes || self.next_free().is_some()
    }

    fn usable(&self) -> Result<()> {
        match &self.failed {
            Some(first) => Err(WalError::Poisoned(first.clone())),
            None => Ok(()),
        }
    }
}

impl Log {
    pub(super) fn new(
        shape: Shape,
        mode: WriteMode,
        health: Arc<StorageHealth>,
        header: SegmentHeader,
        slots: Vec<Slot>,
    ) -> Self {
        let last = header.first_lsn - 1;
        Self {
            shape,
            mode,
            health,
            ring: Mutex::new(Ring {
                slots,
                header,
                offset: BLOCK as u64,
                next_lsn: header.first_lsn,
                durable: last,
                released: last,
                failed: None,
                buffer: AlignedBuffer::default(),
            }),
            changed: Condvar::new(),
        }
    }

    /// How this log's appends reach the disk.
    pub(crate) fn mode(&self) -> WriteMode {
        self.mode
    }

    /// Append the frame of commit `lsn`. It is durable when this returns.
    ///
    /// `lsn` is the caller's own count, one more than the last commit that its transaction finds
    /// in the database file, and is not asked of the log: a barrier that the log was not told of
    /// shows in the difference, and would otherwise leave two commits with one number, of which
    /// replay leaves out the second.
    ///
    /// [`WalError::Full`] and [`WalError::TooLarge`] say that nothing was written and that the
    /// transaction can commit as a barrier; [`WalError::Poisoned`] and [`WalError::WrongNumber`]
    /// that nothing was written and nothing will be. After [`WalError::AppendFailed`] the frame
    /// may be on the disk, and the log takes no other.
    pub(crate) fn append(&self, lsn: u64, items: u32, payload: &[u8]) -> Result<()> {
        let mut ring = self.ring.lock();
        self.is_next(&mut ring, lsn)?;
        self.write(&mut ring, items, payload)?;
        self.sync(&mut ring)
    }

    /// Write a frame without syncing it. Every frame says how far the log was durable when it was
    /// written, so more than one can be on its way.
    fn write(&self, ring: &mut Ring, items: u32, payload: &[u8]) -> Result<u64> {
        ring.usable()?;
        if payload.len() > self.shape.max_payload {
            return Err(WalError::TooLarge { bytes: payload.len(), limit: self.shape.max_payload });
        }
        let bytes = frame::padded(payload.len() as u64);
        if ring.offset + bytes > self.shape.segment_bytes {
            self.next_segment(ring)?;
        }
        let lsn = ring.next_lsn;
        let run: RunId = ring.header.run;
        let (at, offset, durable) = (ring.at(), ring.offset, ring.durable);
        let out = ring.buffer.get(bytes as usize);
        frame::encode(&run, lsn, durable, items, payload, out);
        let written = match self.health.injected("wal_write") {
            Some(error) => Err(error),
            None => ring.slots[at].file.write(out, offset),
        };
        self.appended(ring, "wal_write", at, written)?;
        ring.buffer.trim();
        ring.slots[at].last_lsn = lsn;
        ring.slots[at].used += bytes;
        ring.offset += bytes;
        ring.next_lsn += 1;
        if self.mode == WriteMode::Direct {
            ring.durable = lsn;
        }
        Ok(lsn)
    }

    /// Make every frame written so far durable.
    fn sync(&self, ring: &mut Ring) -> Result<()> {
        ring.usable()?;
        if ring.durable + 1 == ring.next_lsn {
            return Ok(());
        }
        let at = ring.at();
        let synced = match self.health.injected("wal_sync") {
            Some(error) => Err(error),
            None => ring.slots[at].file.sync(),
        };
        self.appended(ring, "wal_sync", at, synced)?;
        ring.durable = ring.next_lsn - 1;
        Ok(())
    }

    /// Take the next segment into use. Its header says that every commit before it was durable,
    /// so they are made so first.
    fn next_segment(&self, ring: &mut Ring) -> Result<()> {
        let next = ring.next_free().ok_or(WalError::Full)?;
        self.sync(ring)?;
        let header = ring.header.numbered(ring.header.number + 1, ring.next_lsn);
        let out = ring.buffer.get(BLOCK);
        header.encode(out);
        let written = ring.slots[next].file.write(out, 0);
        self.appended(ring, "wal_write", next, written)?;
        if self.mode == WriteMode::Synced {
            let synced = ring.slots[next].file.sync();
            self.appended(ring, "wal_sync", next, synced)?;
        }
        ring.header = header;
        ring.offset = BLOCK as u64;
        ring.slots[next].used = BLOCK as u64;
        Ok(())
    }

    /// The first error of a write or a sync ends the log.
    fn appended(
        &self,
        ring: &mut Ring,
        call: &'static str,
        slot: usize,
        result: std::io::Result<()>,
    ) -> Result<()> {
        // Kept before it is recorded: the reaction to a failure can end the process, or run on.
        let Err(source) = result else { return Ok(()) };
        let first = format!("{call} of {}: {source}", ring.slots[slot].name);
        ring.failed = Some(first.clone());
        self.changed.notify_all();
        self.health.record(call, &source);
        Err(WalError::AppendFailed(first))
    }

    /// The log and the database file count differently, which a restart puts right and nothing
    /// else. It is the storage's failure like one of the disk, so that the process stops instead
    /// of refusing every write from now on.
    fn lost_count(&self, ring: &mut Ring, what: String) {
        ring.failed = Some(what.clone());
        self.changed.notify_all();
        self.health.record("wal_number", &std::io::Error::other(what));
    }

    /// Whether the next commit is `lsn`, for a barrier before it commits. An error says that it must not: the log has failed, or
    /// has a commit of that number.
    pub(crate) fn expects(&self, lsn: u64) -> Result<()> {
        self.is_next(&mut self.ring.lock(), lsn)
    }

    fn is_next(&self, ring: &mut Ring, lsn: u64) -> Result<()> {
        ring.usable()?;
        if lsn != ring.next_lsn {
            let wrong = WalError::WrongNumber { expected: ring.next_lsn, given: lsn };
            self.lost_count(ring, wrong.to_string());
            return Err(wrong);
        }
        Ok(())
    }

    /// A barrier has committed durably to the database file as `lsn`, the caller's count as for
    /// [`Log::append`]. It takes that number, leaves no frame, and is a checkpoint.
    ///
    /// The commit is made by then, so an error does not say that it was not.
    pub(crate) fn barrier(&self, lsn: u64) -> Result<()> {
        let mut ring = self.ring.lock();
        if let Some(first) = &ring.failed {
            return Err(WalError::AppendFailed(first.clone()));
        }
        if lsn != ring.next_lsn {
            let wrong = WalError::WrongNumber { expected: ring.next_lsn, given: lsn }.to_string();
            self.lost_count(&mut ring, wrong.clone());
            return Err(WalError::AppendFailed(wrong));
        }
        ring.next_lsn += 1;
        ring.durable = lsn;
        ring.released = lsn;
        self.changed.notify_all();
        Ok(())
    }

    /// The database file holds every commit up to `through`, and **the sync of the checkpoint
    /// that wrote it has returned**. Segments with nothing later in them can be used again.
    pub(crate) fn release(&self, through: u64) {
        let mut ring = self.ring.lock();
        ring.released = ring.released.max(through.min(ring.durable));
        self.changed.notify_all();
    }

    /// Wait until the log has room for a payload of `bytes`, at most until `deadline`; whether it
    /// has.
    ///
    /// For a caller **without** the storage writer: only a checkpoint makes room, and a checkpoint
    /// takes the writer. The room is not kept for the caller, whose append can still find the log
    /// full.
    pub(crate) fn wait_for_room(&self, bytes: usize, deadline: Instant) -> Result<bool> {
        let bytes = frame::padded(bytes.min(self.shape.max_payload) as u64);
        let mut ring = self.ring.lock();
        loop {
            ring.usable()?;
            if ring.fits(&self.shape, bytes) {
                return Ok(true);
            }
            if self.changed.wait_until(&mut ring, deadline).timed_out() {
                ring.usable()?;
                return Ok(ring.fits(&self.shape, bytes));
            }
        }
    }

    pub(crate) fn state(&self) -> LogState {
        let ring = self.ring.lock();
        LogState {
            next_lsn: ring.next_lsn,
            durable: ring.durable,
            released: ring.released,
            held: ring.slots.iter().filter(|s| s.last_lsn > ring.released).map(|s| s.used).sum(),
            capacity: self.shape.bytes(),
        }
    }

    /// Tests: frames written and not synced, as if several were on their way at once.
    #[cfg(test)]
    pub(super) fn write_only(&self, items: u32, payload: &[u8]) -> Result<u64> {
        self.write(&mut self.ring.lock(), items, payload)
    }

    #[cfg(test)]
    pub(super) fn sync_only(&self) -> Result<()> {
        self.sync(&mut self.ring.lock())
    }
}

/// What a slot of a new ring holds: the first is in use, the others are prepared.
pub(super) fn slot(name: String, file: Box<dyn WalFile>, first: bool) -> Slot {
    Slot { name, file, last_lsn: 0, used: if first { BLOCK as u64 } else { 0 } }
}
