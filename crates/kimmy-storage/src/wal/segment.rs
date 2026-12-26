//! A segment: a file of the ring. Its first block says whose it is, and frames fill the rest.
//!
//! Little endian: magic 4, format 2, flags 2, store 16, run 16, number 8, first LSN 8, bytes of
//! the segment 8, segments in the ring 4, XXH3 of all that 8; then zeros to the end of the block.
//!
//! A segment gets a new number at each lap of its run, so the file of slot *s* in a ring of *n*
//! holds the numbers *s* + 1, *s* + 1 + *n*, and so on. A segment prepared and not used yet has
//! first LSN 0.
//!
//! The header is shorter than a sector. The write of a sector of 512 bytes is taken to be atomic,
//! so that a power cut leaves the old header or the new one.

use xxhash_rust::xxh3::xxh3_64;

use super::file::{WalDir, WalFile};
use super::frame::{u16_at, u32_at, u64_at};
use super::{BLOCK, Shape, WriteMode};

const MAGIC: [u8; 4] = *b"KWLS";
const FORMAT: u16 = 1;
const CHECKED: usize = 68;
const HEADER: usize = CHECKED + 8;

/// The random id of a run. It keeps bytes a client stored from being taken for a frame, so it is
/// never logged or shown, and it has no text form to log by accident.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct RunId(pub(crate) [u8; 16]);

impl RunId {
    pub(super) fn random() -> Self {
        Self(uuid::Uuid::new_v4().into_bytes())
    }
}

impl std::fmt::Debug for RunId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RunId(..)")
    }
}

/// The store a log belongs to, so that a log copied to another store is told from its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct StoreId(pub(crate) [u8; 16]);

impl StoreId {
    pub(crate) fn random() -> Self {
        Self(uuid::Uuid::new_v4().into_bytes())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct SegmentHeader {
    pub(super) store: StoreId,
    pub(super) run: RunId,
    pub(super) number: u64,
    /// The first LSN that can be in it, and so a statement that every one before it was durable
    /// when the segment was taken into use. 0 while it is not in use.
    pub(super) first_lsn: u64,
    pub(super) bytes: u64,
    pub(super) segments: u32,
}

/// What the first block of a segment's file is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum First {
    Header(SegmentHeader),
    Unreadable,
    UnknownFormat(u16),
}

impl First {
    pub(super) fn header(&self) -> Option<&SegmentHeader> {
        if let Self::Header(header) = self { Some(header) } else { None }
    }
}

impl SegmentHeader {
    pub(super) fn encode(&self, out: &mut [u8]) {
        out.fill(0);
        out[0..4].copy_from_slice(&MAGIC);
        out[4..6].copy_from_slice(&FORMAT.to_le_bytes());
        out[8..24].copy_from_slice(&self.store.0);
        out[24..40].copy_from_slice(&self.run.0);
        out[40..48].copy_from_slice(&self.number.to_le_bytes());
        out[48..56].copy_from_slice(&self.first_lsn.to_le_bytes());
        out[56..64].copy_from_slice(&self.bytes.to_le_bytes());
        out[64..68].copy_from_slice(&self.segments.to_le_bytes());
        let sum = xxh3_64(&out[..CHECKED]);
        out[CHECKED..HEADER].copy_from_slice(&sum.to_le_bytes());
    }

    pub(super) fn decode(bytes: &[u8]) -> First {
        if bytes.len() < HEADER
            || bytes[0..4] != MAGIC
            || xxh3_64(&bytes[..CHECKED]) != u64_at(bytes, CHECKED)
        {
            return First::Unreadable;
        }
        let (format, flags) = (u16_at(bytes, 4), u16_at(bytes, 6));
        if format != FORMAT || flags != 0 {
            return First::UnknownFormat(format);
        }
        let id = |at: usize| {
            let mut id = [0; 16];
            id.copy_from_slice(&bytes[at..at + 16]);
            id
        };
        let header = Self {
            store: StoreId(id(8)),
            run: RunId(id(24)),
            number: u64_at(bytes, 40),
            first_lsn: u64_at(bytes, 48),
            bytes: u64_at(bytes, 56),
            segments: u32_at(bytes, 64),
        };
        let possible = header.number > 0
            && header.segments >= 2
            && header.bytes >= 2 * BLOCK as u64
            && header.bytes.is_multiple_of(BLOCK as u64);
        if possible { First::Header(header) } else { First::Unreadable }
    }

    /// The header of `number` in the same ring.
    pub(super) fn numbered(&self, number: u64, first_lsn: u64) -> Self {
        Self { number, first_lsn, ..*self }
    }

    pub(super) fn first_of_run(store: StoreId, run: RunId, first_lsn: u64, shape: &Shape) -> Self {
        Self {
            store,
            run,
            number: 1,
            first_lsn,
            bytes: shape.segment_bytes,
            segments: shape.segments,
        }
    }
}

/// The name of the file in a slot of the ring.
pub(super) fn file_name(slot: u32) -> String {
    format!("{slot:03}.wal")
}

/// The slot a file is of. `None` for a file that is not the log's.
pub(super) fn slot_of(file: &str) -> Option<u32> {
    let slot = file.strip_suffix(".wal")?.parse().ok()?;
    (file_name(slot) == file).then_some(slot)
}

/// What the first block of a segment's file is, the file, and its length.
pub(super) fn read_first(
    dir: &dyn WalDir,
    name: &str,
) -> std::io::Result<(First, Box<dyn WalFile>, u64)> {
    let file = dir.open(name, WriteMode::Synced)?;
    let length = file.len()?;
    if length < BLOCK as u64 {
        return Ok((First::Unreadable, file, length));
    }
    let mut block = vec![0; BLOCK];
    file.read(&mut block, 0)?;
    Ok((SegmentHeader::decode(&block), file, length))
}
