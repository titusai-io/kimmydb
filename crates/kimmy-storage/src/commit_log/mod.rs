//! The engine's side of the commit log (ADR-305): which log belongs to a database file, what an open does with it, and
//! how a transaction commits through it.

use std::path::{Path, PathBuf};

mod checkpoint;
mod commit;
mod hooks;
mod load;
mod open;

#[cfg(test)]
mod checkpoint_tests;
#[cfg(test)]
mod crash_tests;
#[cfg(test)]
mod open_tests;
#[cfg(test)]
mod room_tests;
#[cfg(test)]
mod shown_tests;

pub(crate) use commit::{CommitLog, number};
#[cfg(test)]
pub(crate) use hooks::in_a_test;
pub(crate) use hooks::limits;
pub(crate) use open::{awaiting, refuse_beside, take_over};

/// The directory of the commit log of the store at `database`, beside it like its format file.
pub(crate) fn directory(database: &Path) -> PathBuf {
    database.with_extension("wal")
}
