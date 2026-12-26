//! The commit log (ADR-305): a ring of preallocated segments that takes one frame a commit.
//!
//! The payload of a frame is opaque here. What this module promises is about frames:
//!
//! - an append that returned is on the disk, and is found again after a power cut;
//! - after a crash, what is read back is every commit up to some point, without a hole, and that
//!   point is not before the last append that returned;
//! - a log that cannot promise that is refused, with an error that says what is wrong with it.
//!
//! The one exception is damage to the very last frame, which looks like an append that a power
//! cut interrupted (see [`recover`]).
//!
//! The order of a start, which the types hold a caller to where they can:
//!
//! 1. The database file is opened **and synced**. A process that was killed can have left it
//!    holding what a power cut would still take back, and what is decided here rests on it.
//! 2. If it names a run, [`recover`] reads that log after the last commit it holds. The frames
//!    are applied, and one durable commit holds them all and says that no log is needed:
//!    [`Recovered::applied`]. The last checkpoint of a clean stop says the same:
//!    [`NoLogNeeded::marked`]. A store that never had a log names no run either. It also keeps
//!    the last run that was named, to know the log it was used with from another's.
//! 3. Only with that, [`prepare`] makes the ring of a new run, out of the one that is there if it
//!    can be used. It is on the disk when this returns.
//! 4. The caller commits [`Prepared::run`] durably to the database file, which from then on needs
//!    the log.
//! 5. [`Prepared::committed`] gives the [`Log`]. There is no other way to one, so nothing is
//!    appended to a run the database file does not name.

mod error;
mod file;
mod frame;
mod log;
mod prepare;
mod recover;
mod segment;
#[cfg(test)]
pub(crate) mod tests;

pub(crate) use self::{
    error::WalError,
    file::{RealDir, WalDir},
    log::Log,
    prepare::{NoLogNeeded, Prepared, prepare},
    recover::{Recovered, recover},
    segment::{RunId, StoreId},
};

/// Every frame and every segment's header starts on a multiple of this, and every write is a
/// multiple of it long: the alignment a direct write needs.
pub(crate) const BLOCK: usize = 4096;

/// The size of a segment.
pub(crate) const SEGMENT_BYTES: u64 = 64 << 20;

/// How many segments the ring has.
pub(crate) const SEGMENTS: u32 = 4;

/// The longest payload of a frame. A transaction that recorded more commits as a barrier.
pub(crate) const MAX_PAYLOAD: usize = 16 << 20;

/// The size of the ring and of what goes into it. A log is read back in the shape it was written
/// in, which its segments name, so a build can change these.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Shape {
    pub(crate) segment_bytes: u64,
    pub(crate) segments: u32,
    pub(crate) max_payload: usize,
}

impl Default for Shape {
    fn default() -> Self {
        Self { segment_bytes: SEGMENT_BYTES, segments: SEGMENTS, max_payload: MAX_PAYLOAD }
    }
}

impl Shape {
    /// What the ring takes on the disk.
    pub(crate) fn bytes(&self) -> u64 {
        self.segment_bytes * u64::from(self.segments)
    }
}

// The longest frame fits a segment behind its header, whatever the constants are set to.
const _: () = assert!(
    SEGMENT_BYTES.is_multiple_of(BLOCK as u64)
        && SEGMENTS >= 2
        && BLOCK as u64 + frame::padded(MAX_PAYLOAD as u64) <= SEGMENT_BYTES
);

/// What a frame of `payload` bytes takes in the log.
pub(crate) const fn frame_bytes(payload: u64) -> u64 {
    frame::padded(payload)
}

/// How an append reaches the disk. Chosen once, by whether the filesystem takes direct writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WriteMode {
    /// One direct, synchronous write: it is durable when it returns.
    Direct,
    /// A write, then a sync of the file's data.
    Synced,
}

impl std::fmt::Display for WriteMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Direct => "direct synchronous writes",
            Self::Synced => "a write and a data sync",
        })
    }
}
