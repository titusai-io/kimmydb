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

/// What else a log that is not this store's can have beside it. A graph is known by how many vectors
/// it holds, and not by which.
macro_rules! graphs {
    () => {
        "An hnsw directory that is left from the store of that log has to be moved with it, or \
         vector searches can be wrong."
    };
}

#[derive(Debug, Error)]
pub(crate) enum WalError {
    /// A call to the filesystem failed while the log was read or prepared.
    #[error("the commit log's file {file}: {call} failed: {source}")]
    Io { call: &'static str, file: String, source: io::Error },

    /// Asked before anything is written where the system says how much is free, or met on the way.
    #[error(
        "there is no room for the commit log: it needs {} MiB in the data directory{}. Nothing of \
         it was left behind and no data was changed. Free the space and start again",
        needed.div_ceil(1 << 20),
        free.map(|free| format!(", and {} MiB are free", free >> 20)).unwrap_or_default()
    )]
    NoSpace { needed: u64, free: Option<u64> },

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

    /// No frame and no damaged one: a barrier's number, or a frame damaged past recognition.
    #[error(
        "commit {lsn} was on the disk and is neither in the commit log nor in the database file. \
         Either the database file has lost its last commits, or is an older copy, or the log is \
         damaged. {}", remedy!()
    )]
    MissingCommit { lsn: u64 },

    /// The database file names no run, and the log in `dir` holds more than such a file leaves.
    /// Mostly somebody put an older copy of the file back, and then the log is in the way. But it
    /// can be the only place of what was written after the copy was made, so whether to go on
    /// without it is not decided here.
    #[error(
        "the database file says that it needs no commit log, and the one beside it, {dir}, holds \
         commits that the database file does not have, from commit {lsn} on. Nothing was changed. \
         If the database file is an older copy that was put back, this log belongs to the one that \
         was here before, and can be the only place of writes that were acknowledged since the \
         copy was made: move {dir} aside, do not delete it, and start again. {} The older \
         copy needs its own kimmy.format beside it. If no copy was put back, the database file has lost \
         its last commits: start this member on an empty data directory and let it take the data \
         from its peers, or restore a backup", graphs!()
    )]
    NotItsLog { dir: String, lsn: u64 },

    /// The database file names no run and was not used with the log in `dir`. Which commits that one
    /// has cannot be compared: each store counts its own, and each copy of a store from where it
    /// was copied.
    #[error(
        "the commit log beside the database file, {dir}, is not the one that this database file \
         was used with. It is of another store, or of another copy of this one, and can be the \
         only place of writes that were acknowledged there. Nothing was changed: move {dir} aside, \
         do not delete it, and start again. It belongs beside the database file that it was \
         written with. {}", graphs!()
    )]
    NotThisCopysLog { dir: String },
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
            | WalError::NotItsLog { .. }
            | WalError::NotThisCopysLog { .. }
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
