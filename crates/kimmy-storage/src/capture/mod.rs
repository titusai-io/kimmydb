//! The write transaction and the tables every write goes through.
//!
//! [`Txn`] owns redb's write transaction and does not give it out. A table is opened through it as a [`Table`], which
//! has the reads of redb's own table and only three ways to write: [`Table::insert`], [`Table::remove`] and
//! [`Cursor::insert_before`]. What a transaction wrote can therefore be known in one place: a write that goes
//! round it does not compile.
//!
//! The work of `Engine::open` before the store is served (a migration, the repair of a table) and a restore into a
//! new file write through [`Unlogged`]: the same helpers take it, and it alone gives out redb's transaction.

mod txn;

pub(crate) use txn::{Table, Txn, Unlogged};
