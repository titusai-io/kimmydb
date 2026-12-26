//! What can be wrong with a log, each said so that an operator knows what happened.

use std::io;

use thiserror::Error;

use crate::error::{RefusedKind, StopReason, StorageError};
use crate::health::StorageHealth;

pub(crate) type Result<T, E = WalError> = std::result::Result<T, E>;

/// What an operator can do about a log that lacks acknowledged writes.
macro_rules! remedy {
    () => {
        "Nothing was changed. Put the directory back as it was, or start this member on an empty \
         data directory and let it take the data from its peers, or restore a backup"
    };
}

#[derive(Debug, Error)]
pub(crate) enum WalError {
    /// A call to the filesystem failed while the log was read or prepared.
    #[error("the commit log's file {file}: {call} failed: {source}")]
    Io { call: &'static str, file: String, source: io::Error },

    #[error(
        "there is no room for the commit log: it needs {} MiB in the data directory",
        needed.div_ceil(1 << 20)
    )]
    NoSpace { needed: u64 },

    /// The frame may be on the disk or not, and the next start may apply it.
    #[error("the commit log failed, so it is not known whether this commit is kept: {0}")]
    AppendFailed(String),

    /// An earlier write of the log failed. Nothing of this one was written.
    #[error("the commit log takes no more commits, because it has failed: {0}")]
    Poisoned(String),

    /// The ring has no room before a checkpoint gives some back. Nothing was written, and the log
    /// is as good as before: the caller, who holds the writer a checkpoint needs, commits its
    /// transaction as a barrier, which is a checkpoint.
    #[error("the commit log is full until a checkpoint")]
    Full,

    /// More than a frame takes. Nothing was written; the transaction commits as a barrier.
    #[error("a frame of {bytes} bytes is over the commit log's limit of {limit}")]
    TooLarge { bytes: usize, limit: usize },

    /// The database file and the log do not agree on how many commits there are. Nothing of this
    /// one was written, and the log takes no other.
    #[error("the commit log expects commit {expected}, and was given commit {given}")]
    WrongNumber { expected: u64, given: u64 },

    #[error(
        "the store was not closed cleanly and its commit log is missing. Acknowledged writes may \
         be in that log only. {}", remedy!()
    )]
    Missing,

    #[error(
        "the commit log in the data directory was written by another run of this store than the \
         one the database file is from. Acknowledged writes may be missing. {}", remedy!()
    )]
    OtherRun,

    #[error("the commit log in the data directory belongs to another store. {}", remedy!())]
    OtherStore,

    #[error("the commit log's file {file} is missing. {}", remedy!())]
    SegmentMissing { file: String },

    #[error(
        "the commit log is damaged: the first block of its file {file} cannot be read. {}", remedy!()
    )]
    SegmentUnreadable { file: String },

    #[error(
        "the commit log is damaged: its file {file} is {found} bytes long and was made \
         {expected} bytes long. {}", remedy!()
    )]
    SegmentLength { file: String, found: u64, expected: u64 },

    #[error(
        "the commit log's file {file} is from another point in time than the files beside it, or \
         its first block was not written when the disk said that it was. {}", remedy!()
    )]
    SegmentStale { file: String },

    #[error(
        "the commit log's file {file} is in format {found}, which this build does not read: it \
         was written by a newer build. Start the store with that build"
    )]
    UnknownFormat { file: String, found: u16 },

    #[error(
        "the commit log's file {file} uses a feature this build does not know (flags {found:#06x}): \
         it was written by a newer build. Start the store with that build"
    )]
    UnknownFlags { file: String, found: u16 },

    /// Frames that do not check out where the log itself says that a commit was durable.
    #[error(
        "the commit log is damaged: commit {lsn} cannot be read in its file {file} at byte \
         {offset}, and what was written after it says that it was on the disk. Acknowledged \
         writes are missing from the log. {}", remedy!()
    )]
    Damaged { lsn: u64, file: String, offset: u64 },

    /// No frame and no damaged one: a barrier's number, or a frame damaged past recognition. Or the
    /// database file names no run, and the log holds commits after the ones in it.
    #[error(
        "commit {lsn} was on the disk and is neither in the commit log nor in the database file, \
         or only in a log that the database file does not name. Either the database file has lost its last commits, or is an older copy, or the log is \
         damaged. {}", remedy!()
    )]
    MissingCommit { lsn: u64 },
}

impl From<WalError> for StorageError {
    fn from(e: WalError) -> Self {
        let refused = |kind| StorageError::RefusedStore { kind, why: e.to_string() };
        match &e {
            WalError::AppendFailed(_) => StorageError::OutcomeUnknown(e.to_string()),
            WalError::Poisoned(_) => StorageError::Stopping(StopReason::StorageFailed),
            WalError::Io { .. } => StorageError::Io(io::Error::other(e.to_string())),
            WalError::Full | WalError::TooLarge { .. } | WalError::WrongNumber { .. } => {
                StorageError::Transaction(e.to_string())
            }
            WalError::UnknownFormat { .. } | WalError::UnknownFlags { .. } => {
                refused(RefusedKind::Newer)
            }
            WalError::SegmentUnreadable { .. }
            | WalError::SegmentLength { .. }
            | WalError::Damaged { .. }
            | WalError::MissingCommit { .. } => refused(RefusedKind::Damaged),
            WalError::NoSpace { .. }
            | WalError::Missing
            | WalError::OtherRun
            | WalError::OtherStore
            | WalError::SegmentMissing { .. }
            | WalError::SegmentStale { .. } => refused(RefusedKind::Other),
        }
    }
}

/// The result of a filesystem call, its error recorded as the storage's first if it is (ADR-188).
pub(super) fn checked<T>(
    health: &StorageHealth,
    call: &'static str,
    file: &str,
    result: io::Result<T>,
) -> Result<T> {
    result.map_err(|source| {
        health.record(call, &source);
        WalError::Io { call, file: file.to_string(), source }
    })
}
