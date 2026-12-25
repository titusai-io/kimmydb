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
//! several, if the headers of all but the first are damaged too.
//! [`Recovered::torn`] names it, so that a start can say so.

use std::collections::BTreeMap;

use super::error::{Result, WalError, checked};
use super::file::{WalDir, WalFile};
use super::frame::{self, FrameHeader, HEADER, Header};
use super::segment::{First, RunId, SegmentHeader, SegmentName, StoreId};
use super::{BLOCK, WriteMode};
use crate::health::StorageHealth;

/// What a log holds after the last commit of the database file.
pub(crate) struct Recovered<'a> {
    health: &'a StorageHealth,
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
    let end =
        frames.iter().rfind(|f| f.header.lsn <= last_lsn).map_or((0, BLOCK as u64), Found::end);
    // The number a broken frame claims may be what is broken, so its place counts too.
    let first_broken = broken.iter().find(|b| {
        let at = (b.segment, b.offset);
        at == end || (at > end && b.lsn > last_lsn)
    });
    if durable > last_lsn {
        return Err(match first_broken {
            Some(b) => damaged(&segments, last_lsn + 1, b.segment, b.offset),
            None => WalError::MissingCommit { lsn: last_lsn + 1 },
        });
    }
    let torn = first_broken.map(|b| Torn {
        after: last_lsn,
        file: segments[b.segment].name.clone(),
        offset: b.offset,
    });
    frames.retain(|f| f.header.lsn > applied);
    Ok(Recovered { health, segments, frames, last_lsn, torn })
}

impl Recovered<'_> {
    /// The last commit of the store, once the frames are applied.
    pub(crate) fn last_lsn(&self) -> u64 {
        self.last_lsn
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

/// The finished segments in the directory, by ring.
pub(super) fn rings(
    dir: &dyn WalDir,
    health: &StorageHealth,
) -> Result<BTreeMap<u32, Vec<SegmentName>>> {
    let mut rings: BTreeMap<u32, Vec<SegmentName>> = BTreeMap::new();
    for file in checked(health, "wal_list", "", dir.list())? {
        if let Some((name, true)) = SegmentName::parse(&file) {
            rings.entry(name.ring).or_default().push(name);
        }
    }
    rings.values_mut().for_each(|ring| ring.sort_unstable());
    Ok(rings)
}

/// The first block of a segment, and its file.
pub(super) fn first_block(
    dir: &dyn WalDir,
    health: &StorageHealth,
    name: &str,
) -> Result<(First, Box<dyn WalFile>, u64)> {
    let file = checked(health, "wal_open", name, dir.open(name, WriteMode::Synced))?;
    let length = checked(health, "wal_len", name, file.len())?;
    if length < BLOCK as u64 {
        return Ok((First::Unreadable, file, length));
    }
    let mut block = vec![0; BLOCK];
    checked(health, "wal_read", name, file.read(&mut block, 0))?;
    Ok((SegmentHeader::decode(&block), file, length))
}

/// The segments of `run` that are in use, in the order of the log. Every segment of the ring was
/// on the disk before the database file named the run, and a header is written in one sector, so
/// no crash leaves one missing or unreadable.
fn ring_of(
    dir: &dyn WalDir,
    health: &StorageHealth,
    store: &StoreId,
    run: &RunId,
) -> Result<Vec<Segment>> {
    let rings = rings(dir, health)?;
    if rings.is_empty() {
        return Err(WalError::Missing);
    }
    let mut unreadable = None;
    let mut unknown = None;
    let mut other_store = false;
    let mut other_run = false;
    for (&ring, names) in &rings {
        let mut firsts = Vec::new();
        for name in names {
            let first = first_block(dir, health, &name.file())?;
            match first.0 {
                First::Header(h) if h.store != *store => other_store = true,
                First::Header(h) if h.run != *run => other_run = true,
                First::Header(_) => {}
                First::Unreadable => unreadable = unreadable.or(Some(name.file())),
                First::UnknownFormat(found) => unknown = unknown.or(Some((name.file(), found))),
            }
            firsts.push((*name, first));
        }
        let of_run =
            |first: &First| matches!(first, First::Header(h) if h.store == *store && h.run == *run);
        if firsts.iter().any(|(_, (first, ..))| of_run(first)) {
            return whole_ring(ring, firsts, store, run);
        }
    }
    // None of them is of the run. The first thing that could explain it is said.
    Err(match (unknown, unreadable) {
        (Some((file, found)), _) => WalError::UnknownFormat { file, found },
        (None, Some(file)) if !other_run && !other_store => WalError::SegmentUnreadable { file },
        _ if other_store && !other_run => WalError::OtherStore,
        _ => WalError::OtherRun,
    })
}

type ReadSegment = (SegmentName, (First, Box<dyn WalFile>, u64));

/// Check that the ring is all there and from one point in time.
fn whole_ring(
    ring: u32,
    read: Vec<ReadSegment>,
    store: &StoreId,
    run: &RunId,
) -> Result<Vec<Segment>> {
    let mut slots = BTreeMap::new();
    for (name, (first, file, length)) in read {
        let header = match first {
            First::Header(h) if h.store != *store => return Err(WalError::OtherStore),
            First::Header(h) if h.run != *run => return Err(WalError::OtherRun),
            First::Header(h) => h,
            First::Unreadable => return Err(WalError::SegmentUnreadable { file: name.file() }),
            First::UnknownFormat(found) => {
                return Err(WalError::UnknownFormat { file: name.file(), found });
            }
        };
        if length != header.bytes {
            let (found, expected) = (length, header.bytes);
            return Err(WalError::SegmentLength { file: name.file(), found, expected });
        }
        slots.insert(name.slot, (header, file));
    }
    // The newest in use says what every other has to be.
    let newest =
        slots.values().map(|(h, _)| *h).filter(|h| h.first_lsn > 0).max_by_key(|h| h.number);
    let Some(newest) = newest else {
        return Err(WalError::SegmentMissing { file: SegmentName { ring, slot: 0 }.file() });
    };
    let mut in_use = Vec::new();
    for slot in 0..newest.segments {
        let name = SegmentName { ring, slot }.file();
        let Some((header, file)) = slots.remove(&slot) else {
            return Err(WalError::SegmentMissing { file: name });
        };
        let expected = number_in(slot, newest.number, newest.segments);
        let used = expected <= newest.number;
        if header.number != expected || (header.first_lsn > 0) != used {
            return Err(WalError::SegmentStale { file: name, found: header.number, expected });
        }
        if used {
            in_use.push(Segment { name, file, header });
        }
    }
    in_use.sort_unstable_by_key(|s| s.header.number);
    Ok(in_use)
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
                        broken.push(Broken { segment: index, offset, lsn, durable_through });
                    }
                }
            }
            Header::Broken { lsn } => {
                broken.push(Broken { segment: index, offset, lsn, durable_through: 0 });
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
