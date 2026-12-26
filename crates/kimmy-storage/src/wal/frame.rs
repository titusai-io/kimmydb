//! One frame: what a transaction wrote, with what a reader needs to know that it is whole, that
//! it is of this run, and which commits were durable when it was issued.
//!
//! Little endian throughout:
//!
//! | Offset | Field |
//! |---|---|
//! | 0 | magic, 4 |
//! | 4 | format, 2 |
//! | 6 | flags, 2 |
//! | 8 | run, 16 |
//! | 24 | LSN, 8 |
//! | 32 | durable through, 8 |
//! | 40 | items, 4 |
//! | 44 | length of the payload, 4 |
//! | 48 | XXH3 of bytes 0..48, 8 |
//! | 56 | payload |
//! | 56 + length | XXH3 of everything before it, 8 |
//!
//! Then zeros up to a block boundary. A reader does not look at those: a commit whose last bytes
//! are intact is not given up for its padding.
//!
//! **Every format keeps the first 56 bytes as they are**, so that a build can tell a frame it
//! does not know from bytes that are no frame.

use xxhash_rust::xxh3::xxh3_64;

use super::BLOCK;
use super::segment::RunId;

const MAGIC: [u8; 4] = *b"KWLF";
/// The format this build writes. A reader accepts it and the one before it; it is the first.
const FORMAT: u16 = 1;
pub(super) const HEADER: usize = 56;
const HEADER_CHECKED: usize = 48;
const CHECKSUM: usize = 8;

/// The bytes of a frame before its padding.
pub(super) const fn encoded(payload: u64) -> u64 {
    HEADER as u64 + payload + CHECKSUM as u64
}

/// The bytes of a frame in the log.
pub(super) const fn padded(payload: u64) -> u64 {
    encoded(payload).next_multiple_of(BLOCK as u64)
}

/// The header of a frame that checked out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct FrameHeader {
    pub(super) lsn: u64,
    pub(super) durable_through: u64,
    pub(super) items: u32,
    pub(super) length: u32,
}

/// What the bytes at a block boundary are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Header {
    /// The header of a frame of this run. Its payload is not checked yet.
    Frame(FrameHeader),
    /// Bytes that begin as a frame of this run does and do not check out: the commit they claim,
    /// and whether they name the run, which nothing but the log can.
    Broken { lsn: u64, of_run: bool },
    /// No frame of this run: zeros, the middle of a frame, or a frame of another run.
    Nothing,
    /// A frame of this run in a format this build does not read.
    UnknownFormat(u16),
    /// A frame of this run with a flag this build does not know.
    UnknownFlags(u16),
}

pub(super) fn u16_at(bytes: &[u8], at: usize) -> u16 {
    u16::from_le_bytes([bytes[at], bytes[at + 1]])
}

pub(super) fn u32_at(bytes: &[u8], at: usize) -> u32 {
    let mut n = [0; 4];
    n.copy_from_slice(&bytes[at..at + 4]);
    u32::from_le_bytes(n)
}

pub(super) fn u64_at(bytes: &[u8], at: usize) -> u64 {
    let mut n = [0; 8];
    n.copy_from_slice(&bytes[at..at + 8]);
    u64::from_le_bytes(n)
}

/// Write a frame into `out`, which is exactly as long as the frame is in the log.
pub(super) fn encode(
    run: &RunId,
    lsn: u64,
    durable_through: u64,
    items: u32,
    payload: &[u8],
    out: &mut [u8],
) {
    out[0..4].copy_from_slice(&MAGIC);
    out[4..6].copy_from_slice(&FORMAT.to_le_bytes());
    out[6..8].copy_from_slice(&0u16.to_le_bytes());
    out[8..24].copy_from_slice(&run.0);
    out[24..32].copy_from_slice(&lsn.to_le_bytes());
    out[32..40].copy_from_slice(&durable_through.to_le_bytes());
    out[40..44].copy_from_slice(&items.to_le_bytes());
    out[44..48].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    let sum = xxh3_64(&out[..HEADER_CHECKED]);
    out[HEADER_CHECKED..HEADER].copy_from_slice(&sum.to_le_bytes());
    let end = HEADER + payload.len();
    out[HEADER..end].copy_from_slice(payload);
    let sum = xxh3_64(&out[..end]);
    out[end..end + CHECKSUM].copy_from_slice(&sum.to_le_bytes());
    out[end + CHECKSUM..].fill(0);
}

/// The run and the number that a frame's header claims, for a reader who does not know the run.
/// [`read_header`] with that run says whether it checks out.
pub(super) fn claims(header: &[u8; HEADER]) -> (RunId, u64) {
    let mut run = [0; 16];
    run.copy_from_slice(&header[8..24]);
    (RunId(run), u64_at(header, 24))
}

/// What the header at the start of `bytes` says. Nothing in it is believed, its length above
/// all, before its checksum and its run are right.
pub(super) fn read_header(bytes: &[u8], run: &RunId) -> Header {
    if bytes.len() < HEADER {
        return Header::Nothing;
    }
    let (magic, of_run) = (bytes[0..4] == MAGIC, bytes[8..24] == run.0);
    let lsn = u64_at(bytes, 24);
    // Either of the two is enough to call it broken, so that damage to one does not hide it.
    if !magic && !of_run {
        return Header::Nothing;
    }
    if !magic || xxh3_64(&bytes[..HEADER_CHECKED]) != u64_at(bytes, HEADER_CHECKED) {
        return Header::Broken { lsn, of_run };
    }
    if !of_run {
        return Header::Nothing;
    }
    match (u16_at(bytes, 4), u16_at(bytes, 6)) {
        (FORMAT, 0) => {}
        (FORMAT, flags) => return Header::UnknownFlags(flags),
        (format, _) => return Header::UnknownFormat(format),
    }
    let durable_through = u64_at(bytes, 32);
    if durable_through >= lsn {
        return Header::Broken { lsn, of_run };
    }
    Header::Frame(FrameHeader {
        lsn,
        durable_through,
        items: u32_at(bytes, 40),
        length: u32_at(bytes, 44),
    })
}

/// The payload of the frame `bytes` starts with, or `None` if it does not check out.
pub(super) fn read_payload<'a>(header: &FrameHeader, bytes: &'a [u8]) -> Option<&'a [u8]> {
    let end = HEADER.checked_add(usize::try_from(header.length).ok()?)?;
    let sum = bytes.get(end..end.checked_add(CHECKSUM)?)?;
    (xxh3_64(&bytes[..end]) == u64_at(sum, 0)).then(|| &bytes[HEADER..end])
}
