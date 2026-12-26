//! Reading a log back: which commits it holds after the ones in the database file, and whether
//! that is all of them.
//!
//! Every segment is read whole and every frame in it that checks out is noted, whatever stands
//! between them; frames start on block boundaries and the run id is in their checksum, so
//! nothing else is taken for one. Then the numbers decide:
//!
//! - The commits after the database file's last one, as far as they follow without a gap, are
//!   what the log holds.
//! - Every frame says how far the log was durable when it was issued, and every segment that
//!   everything before it was. If that reaches past the end found, a commit that was durable is
//!   not here: the log is refused, as damaged, or for the commit that is missing.
//! - Otherwise what follows the end is what a power cut interrupted. It was never acknowledged,
//!   and it is left out.
//!
//! **What this cannot see:** if the newest frame is damaged, nothing after it says that it was
//! durable. It is left out like an interrupted one, though it may have been acknowledged. So are
//! several, if the headers of all but the first are damaged too. [`Recovered::torn`] names what is
//! left out, if it can still be known for a frame. And if the file of the newest segment is put
//! back whole as it was before that segment was used, the log ends with the segment before it.

use std::collections::BTreeMap;

use super::BLOCK;
use super::error::{Result, WalError, checked};
use super::file::{WalDir, WalFile};
use super::frame::{self, FrameHeader, HEADER, Header};
use super::segment::{First, RunId, SegmentHeader, StoreId, file_name, read_first, slot_of};
use crate::health::StorageHealth;

/// What a log holds after the last commit of the database file.
pub(crate) struct Recovered<'a> {
    health: &'a StorageHealth,
    owner: (StoreId, RunId),
    segments: Vec<Segment>,
    frames: Vec<Found>,
    last_lsn: u64,
    torn: Option<Torn>,
}

/// One commit read back.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Replayed {
    pub(crate) lsn: u64,
    pub(crate) items: u32,
    pub(crate) payload: Vec<u8>,
}

/// Where the log ends in something that is not a whole frame: a commit that a crash interrupted,
/// or the newest one, damaged.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Torn {
    pub(crate) after: u64,
    pub(crate) file: String,
    pub(crate) offset: u64,
}

impl std::fmt::Display for Torn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the commit log ends after commit {} in a frame that is not whole, in its file {} at \
             byte {}. A crash while a commit was being written leaves this, and that commit was \
             not acknowledged. If the disk is damaged there instead, the newest commit is lost",
            self.after, self.file, self.offset
        )
    }
}

struct Segment {
    name: String,
    file: Box<dyn WalFile>,
    header: SegmentHeader,
}

/// A frame that checked out. `segment` is an index into the segments in the order of the log.
#[derive(Clone, Copy)]
struct Found {
    segment: usize,
    offset: u64,
    header: FrameHeader,
}

impl Found {
    fn end(&self) -> (usize, u64) {
        (self.segment, self.offset + frame::padded(u64::from(self.header.length)))
    }
}

/// Bytes that name a commit of this run and do not check out.
struct Broken {
    segment: usize,
    offset: u64,
    lsn: u64,
    /// Whether it names this run. If not, it only has the magic of a frame.
    of_run: bool,
    /// How far it says the log was durable, if its header checks out and only its payload does
    /// not; otherwise 0.
    durable_through: u64,
}

/// Read the log of `run`, of which the database file holds every commit up to `applied`. Nothing
/// is changed.
///
/// A store that was closed cleanly holds every commit, and its log need not be read.
pub(crate) fn recover<'a>(
    dir: &dyn WalDir,
    health: &'a StorageHealth,
    store: &StoreId,
    run: &RunId,
    applied: u64,
) -> Result<Recovered<'a>> {
    let segments = ring_of(dir, health, store, run)?;
    let mut frames = Vec::new();
    let mut broken = Vec::new();
    for (i, segment) in segments.iter().enumerate() {
        scan(health, i, segment, &mut frames, &mut broken)?;
    }

    // Numbers rise along the log.
    let mut newest = 0;
    for f in &frames {
        if f.header.lsn <= newest {
            return Err(damaged(&segments, f.header.lsn, f.segment, f.offset));
        }
        newest = f.header.lsn;
    }

    let durable = (frames.iter().map(|f| f.header.durable_through))
        .chain(broken.iter().map(|b| b.durable_through))
        .chain(segments.iter().map(|s| s.header.first_lsn - 1))
        .max()
        .unwrap_or(0);
    let mut last_lsn = applied;
    frames.retain(|f| {
        // A frame's number is over the one it says is durable, so it is not 0.
        let next = f.header.lsn - 1 == last_lsn;
        last_lsn += u64::from(next);
        next || f.header.lsn <= applied
    });
    // What the log ends with, or its beginning.
    let last = frames.iter().rfind(|f| f.header.lsn <= last_lsn);
    let end = last.map_or((0, BLOCK as u64), Found::end);
    if durable > last_lsn {
        // The number a broken frame claims may be what is broken, so its place counts too.
        let culprit = broken.iter().find(|b| {
            let at = (b.segment, b.offset);
            at == end || (at > end && b.lsn > last_lsn)
        });
        return Err(match culprit {
            Some(b) => damaged(&segments, last_lsn + 1, b.segment, b.offset),
            None => WalError::MissingCommit { lsn: last_lsn + 1 },
        });
    }
    // Only what can be the next commit is said to be torn. What an earlier lap left can look
    // broken too, and so can a commit that the database file holds already.
    let ends_with_last = last.is_some_and(|f| f.header.lsn == last_lsn);
    let is_next = |b: &&Broken| {
        let at = (b.segment, b.offset);
        let its_place = (at == end && ends_with_last)
            || (b.offset == BLOCK as u64 && segments[b.segment].header.first_lsn - 1 == last_lsn);
        let its_number = b.lsn.checked_sub(1) == Some(last_lsn);
        (its_place && (b.of_run || its_number)) || (at >= end && b.of_run && its_number)
    };
    let torn = broken.iter().find(is_next).map(|b| Torn {
        after: last_lsn,
        file: segments[b.segment].name.clone(),
        offset: b.offset,
    });
    frames.retain(|f| f.header.lsn > applied);
    Ok(Recovered { health, owner: (*store, *run), segments, frames, last_lsn, torn })
}

impl Recovered<'_> {
    /// The last commit of the store, once the frames are applied.
    pub(crate) fn last_lsn(&self) -> u64 {
        self.last_lsn
    }

    /// The store and the run of this log.
    pub(super) fn owner(&self) -> (StoreId, RunId) {
        self.owner
    }

    /// How many frames there are to apply.
    pub(crate) fn len(&self) -> usize {
        self.frames.len()
    }

    pub(crate) fn torn(&self) -> Option<&Torn> {
        self.torn.as_ref()
    }

    /// The frames in order, each read when it is asked for and checked again.
    pub(crate) fn frames(&self) -> impl Iterator<Item = Result<Replayed>> + '_ {
        self.frames.iter().map(|f| {
            let segment = &self.segments[f.segment];
            let mut bytes = vec![0; frame::encoded(u64::from(f.header.length)) as usize];
            let read = segment.file.read(&mut bytes, f.offset);
            checked(self.health, "wal_read", &segment.name, read)?;
            match frame::read_payload(&f.header, &bytes) {
                Some(payload) => Ok(Replayed {
                    lsn: f.header.lsn,
                    items: f.header.items,
                    payload: payload.to_vec(),
                }),
                None => Err(damaged(&self.segments, f.header.lsn, f.segment, f.offset)),
            }
        })
    }
}

fn damaged(segments: &[Segment], lsn: u64, segment: usize, offset: u64) -> WalError {
    WalError::Damaged { lsn, file: segments[segment].name.clone(), offset }
}

/// The segments of `run` that are in use, in the order of the log. Every header of the ring was on
/// the disk before the database file named the run, and is written in one sector, so no crash
/// leaves one missing, unreadable or of another run.
fn ring_of(
    dir: &dyn WalDir,
    health: &StorageHealth,
    store: &StoreId,
    run: &RunId,
) -> Result<Vec<Segment>> {
    let mut slots = BTreeMap::new();
    for slot in checked(health, "wal_list", "", dir.list())?.iter().filter_map(|f| slot_of(f)) {
        let name = file_name(slot);
        slots.insert(slot, checked(health, "wal_read", &name, read_first(dir, &name))?);
    }
    if slots.is_empty() {
        return Err(WalError::Missing);
    }
    // A log that is not this one is said to be another, and only then what is wrong with this one.
    let headers = || slots.values().filter_map(|(first, ..)| first.header());
    let of_run = headers().any(|h| h.store == *store && h.run == *run);
    if !of_run && headers().next().is_some() {
        return Err(match headers().any(|h| h.store == *store) {
            true => WalError::OtherRun,
            false => WalError::OtherStore,
        });
    }
    let mut whole = BTreeMap::new();
    for (slot, (first, file, length)) in slots {
        let name = file_name(slot);
        let header = match first {
            First::Header(h) if h.store != *store || h.run != *run => {
                return Err(WalError::OtherRun);
            }
            First::Header(h) => h,
            First::Unreadable => return Err(WalError::SegmentUnreadable { file: name }),
            First::UnknownFormat(found) => {
                return Err(WalError::UnknownFormat { file: name, found });
            }
        };
        if length != header.bytes {
            let (found, expected) = (length, header.bytes);
            return Err(WalError::SegmentLength { file: name, found, expected });
        }
        whole.insert(slot, (header, file));
    }
    // The newest in use says what every other has to be.
    let newest =
        whole.values().map(|(h, _)| *h).filter(|h| h.first_lsn > 0).max_by_key(|h| h.number);
    let Some(newest) = newest else {
        return Err(WalError::SegmentMissing { file: file_name(0) });
    };
    let mut in_use = Vec::new();
    for slot in 0..newest.segments {
        let name = file_name(slot);
        let Some((header, file)) = whole.remove(&slot) else {
            return Err(WalError::SegmentMissing { file: name });
        };
        let expected = number_in(slot, newest.number, newest.segments);
        let used = expected <= newest.number;
        if header.number != expected || (header.first_lsn > 0) != used {
            return Err(WalError::SegmentStale { file: name });
        }
        let segment = Segment { name, file, header };
        if used {
            in_use.push(segment);
        } else if holds_a_frame(health, &segment)? {
            return Err(WalError::SegmentStale { file: segment.name });
        }
    }
    in_use.sort_unstable_by_key(|s| s.header.number);
    Ok(in_use)
}

/// Whether something of this run stands where the first frame of a segment goes. The header that
/// takes a segment into use is on the disk before that, so where the header says that the segment
/// was not used, the disk has lost a write that it had confirmed.
///
/// In a segment used by an earlier run, a frame of that run stands there. It is no part of this
/// log, so damage to it is none to the log: what does not name this run is not counted.
fn holds_a_frame(health: &StorageHealth, segment: &Segment) -> Result<bool> {
    let mut start = [0; HEADER];
    let read = segment.file.read(&mut start, BLOCK as u64);
    checked(health, "wal_read", &segment.name, read)?;
    let found = frame::read_header(&start, &segment.header.run);
    Ok(!matches!(found, Header::Nothing | Header::Broken { of_run: false, .. }))
}

/// The number the segment in `slot` has when `newest` is the newest in a ring of `segments`: the
/// last one not after it, or in the first lap the one it was prepared with.
fn number_in(slot: u32, newest: u64, segments: u32) -> u64 {
    let (first, segments) = (u64::from(slot) + 1, u64::from(segments));
    match newest.checked_sub(first) {
        Some(since) => first + since / segments * segments,
        None => first,
    }
}

/// Note every frame of the segment that checks out, and what names itself one and does not.
fn scan(
    health: &StorageHealth,
    index: usize,
    segment: &Segment,
    frames: &mut Vec<Found>,
    broken: &mut Vec<Broken>,
) -> Result<()> {
    let Segment { name, header, .. } = segment;
    let mut window = Window { segment, health, start: 0, bytes: Vec::new() };
    let mut offset = BLOCK as u64;
    while offset < header.bytes {
        let mut step = BLOCK as u64;
        match frame::read_header(window.at(offset, HEADER as u64)?, &header.run) {
            Header::Frame(h) => {
                let length = u64::from(h.length);
                // Its length is believed only as far as the segment goes.
                let whole = frame::padded(length) <= header.bytes - offset
                    && frame::read_payload(&h, window.at(offset, frame::encoded(length))?)
                        .is_some();
                if whole {
                    step = frame::padded(length);
                }
                // One from before the segment was used again is no part of the log.
                if h.lsn >= header.first_lsn {
                    if whole {
                        frames.push(Found { segment: index, offset, header: h });
                    } else {
                        let (lsn, durable_through) = (h.lsn, h.durable_through);
                        broken.push(Broken {
                            segment: index,
                            offset,
                            lsn,
                            of_run: true,
                            durable_through,
                        });
                    }
                }
            }
            Header::Broken { lsn, of_run } => {
                broken.push(Broken { segment: index, offset, lsn, of_run, durable_through: 0 });
            }
            Header::Nothing => {}
            Header::UnknownFormat(found) => {
                return Err(WalError::UnknownFormat { file: name.clone(), found });
            }
            Header::UnknownFlags(found) => {
                return Err(WalError::UnknownFlags { file: name.clone(), found });
            }
        }
        offset += step;
    }
    Ok(())
}

/// A part of a segment held in memory while it is read from front to back.
struct Window<'a> {
    segment: &'a Segment,
    health: &'a StorageHealth,
    start: u64,
    bytes: Vec<u8>,
}

impl Window<'_> {
    const READ: u64 = 1 << 20;

    /// `length` bytes from `offset`, which the caller knows to be inside the segment.
    fn at(&mut self, offset: u64, length: u64) -> Result<&[u8]> {
        let held = self.start + self.bytes.len() as u64;
        if offset < self.start || offset + length > held {
            let read = length.max(Self::READ).min(self.segment.header.bytes - offset);
            self.bytes.resize(read as usize, 0);
            self.start = offset;
            let read = self.segment.file.read(&mut self.bytes, offset);
            checked(self.health, "wal_read", &self.segment.name, read)?;
        }
        let from = (offset - self.start) as usize;
        Ok(&self.bytes[from..from + length as usize])
    }
}
