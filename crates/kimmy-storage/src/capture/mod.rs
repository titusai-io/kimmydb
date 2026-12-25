//! The write transaction and the tables every write goes through.
//!
//! [`Txn`] owns redb's write transaction and does not give it out. A table is opened through it as a [`Table`], which
//! has the reads of redb's own table and only three ways to write: [`Table::insert`], [`Table::remove`] and
//! [`txn::Cursor::insert_before`]. What a transaction wrote can therefore be known in one place: a write that goes
//! round it does not compile.
//!
//! The work of `Engine::open` before the store is served (a migration, the repair of a table) and a restore into a
//! new file write through [`Unlogged`]: the same helpers take it, and it alone gives out redb's transaction.
//!
//! **What a transaction wrote is recorded** where [`Engine::records_commits`] says so: every row, as the bytes that redb
//! stores, by the table that wrote it ([`recorder`]). The commit takes the record as one [`Payload`] ([`payload`] has
//! its format), and [`replay::replay`] writes the rows of a payload into a store. Nothing reads a payload yet, so no engine of
//! a build that ships records one. A test build can check that every payload is all of its transaction:
//! `equivalence`.
//!
//! [`Engine::records_commits`]: crate::Engine::records_commits

// Used by the tests alone until commits are written to a log.
#![cfg_attr(not(any(test, feature = "test-hooks")), allow(dead_code))]

#[cfg(any(test, feature = "test-hooks"))]
pub(crate) mod equivalence;
#[cfg(test)]
mod equivalence_tests;
#[cfg(test)]
mod item_tests;
pub(crate) mod numbers;
#[cfg(test)]
mod path_tests;
pub(crate) mod payload;
pub(crate) mod recorder;
#[cfg(test)]
mod recorder_tests;
pub(crate) mod replay;
#[cfg(test)]
mod replay_tests;
mod txn;

pub(crate) use txn::{Table, Txn, Unlogged};

/// What a transaction gives the commit to make durable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Captured {
    /// Every row it wrote.
    Frame(Payload),
    /// Its rows are not recorded: it has to be a durable commit of the database file.
    Barrier(Barrier),
}

impl Captured {
    /// The log took no frame of it, having no room: the transaction, which is not committed yet, commits as a barrier.
    /// A cause it already had stays.
    pub(crate) fn no_room(&mut self) {
        if let Self::Frame(_) = self {
            *self = Self::Barrier(Barrier::NoRoom);
        }
    }
}

/// The rows of one transaction, as [`payload`] writes them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Payload {
    pub(crate) bytes: Vec<u8>,
    /// How many items the bytes hold.
    pub(crate) items: u32,
}

/// Why the rows of a transaction are not recorded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Barrier {
    /// It wrote more than [`payload::FRAME_LIMIT`].
    OverTheLimit,
    /// It builds an index: one row for every key of the collection.
    IndexBuild,
    /// It removes every row of an index.
    IndexDrop,
    /// An offline rewind, one transaction over the whole store.
    Rewind,
    /// It wrote to a table that has no number ([`numbers`]). No table of the store is without one.
    UnnumberedTable,
    /// The log had no room for its frame ([`Captured::no_room`]).
    NoRoom,
}
