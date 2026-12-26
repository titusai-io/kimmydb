//! What an open does with the commit log (ADR-305, point 18).
//!
//! 1. [`take_over`], right after redb has opened and repaired the database file and its schema is known: the file is
//!    synced, the log it names is applied to it, and the ring for a new run is made. From here to step 2 the database
//!    file says that it needs no log, so what the open commits in between (an upgrade, the repair of a table) is a
//!    durable commit without a number.
//! 2. [`TakenOver::name`], after the last of those: the database file names the new run, and every commit from then on
//!    goes through the log.

use std::path::Path;
use std::sync::Arc;

use redb::{Database, ReadableDatabase, ReadableTable};
use tracing::{info, warn};

use super::hooks::{Broken, breaks};
use crate::capture::{Unlogged, replay::replay};
use crate::checkpoint_sync::OrderedFile;
use crate::error::{RefusedKind, Result, StorageError};
use crate::health::StorageHealth;
use crate::tables::{META, META_WAL_APPLIED, META_WAL_LAST_RUN, META_WAL_RUN, META_WAL_STORE};
use crate::wal::{self, Log, NoLogNeeded, Prepared, Recovered, RunId, StoreId};

/// The database file holds every commit there is, and the ring of a new run is on the disk.
#[must_use = "the store names the new run before it is served"]
pub(crate) struct TakenOver {
    prepared: Prepared,
    store: StoreId,
    applied: u64,
    pub(crate) recovery: Recovery,
}

/// What a start found in the log.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Recovery {
    /// Whether the store had not been closed, and so needed its log.
    pub(crate) needed: bool,
    pub(crate) commits: usize,
    /// Whether the log ended in a frame that was not whole.
    pub(crate) torn: bool,
}

/// What `META` says of the log.
struct Stored {
    applied: u64,
    run: Option<RunId>,
    /// The last run that was named, whether its log is needed or not.
    last_run: Option<RunId>,
    store: Option<StoreId>,
}

impl Stored {
    fn read(db: &impl ReadableDatabase) -> Result<Self> {
        let txn = db.begin_read()?;
        let meta = match txn.open_table(META) {
            Ok(meta) => meta,
            // A fresh store.
            Err(redb::TableError::TableDoesNotExist(_)) => {
                return Ok(Self { applied: 0, run: None, last_run: None, store: None });
            }
            Err(e) => return Err(e.into()),
        };
        let id = |key: &str| -> Result<Option<[u8; 16]>> {
            let Some(row) = meta.get(key)? else { return Ok(None) };
            row.value().try_into().map(Some).map_err(|_| unreadable(key))
        };
        Ok(Self {
            applied: applied_in(&meta)?,
            run: id(META_WAL_RUN)?.map(RunId),
            last_run: id(META_WAL_LAST_RUN)?.map(RunId),
            store: id(META_WAL_STORE)?.map(StoreId),
        })
    }

    /// The id that the log has to name. The store has one once it has named a run.
    fn id(&self) -> StoreId {
        self.store.unwrap_or_else(StoreId::random)
    }

    /// What a database file that names no run says of the log.
    fn needs_none(&self) -> NoLogNeeded {
        NoLogNeeded::marked(self.applied, self.store.zip(self.last_run))
    }
}

/// How many commits the database file holds: the number of its last one.
pub(super) fn applied_in(meta: &impl ReadableTable<&'static str, &'static [u8]>) -> Result<u64> {
    match meta.get(META_WAL_APPLIED)? {
        Some(row) => Ok(u64::from_be_bytes(
            row.value().try_into().map_err(|_| unreadable(META_WAL_APPLIED))?,
        )),
        None => Ok(0),
    }
}

fn unreadable(key: &str) -> StorageError {
    StorageError::RefusedStore {
        kind: RefusedKind::Damaged,
        why: format!("the store's record {key} is not one this build writes"),
    }
}

/// Bring the database file up to the last commit of its log, and make the ring of a new run. `file` is the database file,
/// open; it is synced first, because what a killed process wrote to it can be read before it is on the disk. redb syncs it
/// as it opens it, for a reason of its own (it marks the header), and what is overwritten here does not rest on that.
pub(crate) fn take_over(
    db: &Database,
    file: &OrderedFile,
    path: &Path,
    health: &Arc<StorageHealth>,
) -> Result<TakenOver> {
    #[cfg(test)]
    super::in_a_test::watch(|watch| watch.opened());
    file.sync().inspect_err(|e| health.record("sync_data", e))?;
    let dir = super::hooks::directory(path);
    let stored = Stored::read(db)?;
    let store = stored.id();
    let (applied, recovery, no_log_needed) = match stored.run {
        Some(run) => {
            let recovered = wal::recover(&*dir, health, &store, &run, stored.applied)?;
            let recovery = apply(db, path, &recovered, stored.applied, health)?;
            (recovered.last_lsn(), recovery, recovered.applied())
        }
        None => (stored.applied, Recovery::default(), stored.needs_none()),
    };
    #[cfg(test)]
    super::in_a_test::watch(|watch| watch.recovered(db));
    let prepared =
        wal::prepare(dir, Arc::clone(health), super::hooks::shape(), store, no_log_needed)?;
    Ok(TakenOver { prepared, store, applied, recovery })
}

/// What a start would find in the log of a store.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Awaiting {
    /// How many commits only the log holds, or `None` where the database file says that it needs no log.
    pub(crate) commits: Option<u64>,
    /// The end of the log, if that is no whole frame.
    pub(crate) torn: Option<String>,
}

/// What a start would find in the log of the store at `path`, whose database file is `db`; an error is that start's refusal.
/// The log is read as a start reads it, and nothing is changed.
pub(crate) fn awaiting(db: &Database, path: &Path) -> Result<Awaiting> {
    let stored = Stored::read(db)?;
    let (dir, health) = (super::hooks::directory(path), StorageHealth::default());
    let Some(run) = stored.run else {
        stored.needs_none().holds_beside(&*dir, &health)?;
        return Ok(Awaiting::default());
    };
    let recovered = wal::recover(&*dir, &health, &stored.id(), &run, stored.applied)?;
    Ok(Awaiting {
        commits: Some(recovered.len() as u64),
        torn: recovered.torn().map(ToString::to_string),
    })
}

/// Refuse the store at `path`, not open yet, for the log beside it as [`take_over`] would, while every byte of it is as it was:
/// opening it for writing changes its files, though none of its rows. Only of a store that was closed cleanly or is not there
/// yet, and only a refusal is an answer: whatever else is wrong is for the open to say.
pub(crate) fn refuse_beside(path: &Path) -> Result<()> {
    let (dir, health) = (super::hooks::directory(path), StorageHealth::default());
    if !dir.list().is_ok_and(|files| !files.is_empty()) {
        return Ok(());
    }
    // redb can panic on a damaged file (`format::read_only_fallback_unless_it_panics`).
    let stored = std::panic::catch_unwind(|| {
        if std::fs::metadata(path).map_or(true, |file| file.len() == 0) {
            return Some(Stored { applied: 0, run: None, last_run: None, store: None });
        }
        crate::format::closed_cleanly(path).ok().filter(|clean| *clean)?;
        Stored::read(&redb::Builder::new().open_read_only(path).ok()?).ok()
    });
    match stored {
        Ok(Some(stored)) if stored.run.is_none() => {
            Ok(stored.needs_none().holds_beside(&*dir, &health)?)
        }
        _ => Ok(()),
    }
}

/// Write the rows of every frame, and say that no log is needed, in one durable commit.
fn apply(
    db: &Database,
    path: &Path,
    recovered: &Recovered<'_>,
    applied: u64,
    health: &StorageHealth,
) -> Result<Recovery> {
    let commits = recovered.len();
    if commits > 0 {
        info!(commits, "applying the commits that only the commit log holds");
    }
    let begun = std::time::Instant::now();
    let mut bytes = 0;
    let result = (|| {
        let txn = Unlogged::new(db.begin_write()?);
        for frame in recovered.frames() {
            let frame = frame?;
            bytes += frame.payload.len() as u64;
            let written = replay(&txn, &frame.payload)?;
            if written.items != frame.items as usize
                || applied_in(&txn.open_table(META)?)? != frame.lsn
            {
                return Err(StorageError::RefusedStore {
                    kind: RefusedKind::Damaged,
                    why: format!(
                        "the commit log holds commit {} with other rows than it says",
                        frame.lsn
                    ),
                });
            }
        }
        if !breaks(Broken::ReplayWithoutTheMark) {
            txn.open_table(META)?.remove(META_WAL_RUN)?;
        }
        #[cfg(test)]
        if let Some(watch) = super::in_a_test::now().watch {
            watch.before_the_mark().inspect_err(|e| health.record("write", e))?;
        }
        txn.commit()?;
        Ok(())
    })();
    if let Err(error) = result {
        return Err(match health.failed() {
            Some(f) if f.kind == std::io::ErrorKind::StorageFull => no_room(path, commits, bytes),
            _ => error,
        });
    }
    if commits > 0 {
        info!(
            commits,
            bytes,
            after = applied,
            elapsed_ms = begun.elapsed().as_millis() as u64,
            "applied the commit log"
        );
    }
    if let Some(torn) = recovered.torn() {
        warn!("{torn}");
    }
    Ok(Recovery { needed: true, commits, torn: recovered.torn().is_some() })
}

/// The disk filled while the log was applied. Nothing is lost: the commit that was to hold it was not made, and the log is
/// as it was. The rows take their own bytes and the pages that lead to them, and redb keeps the pages it replaces.
fn no_room(path: &Path, commits: usize, bytes: u64) -> StorageError {
    let needed = (3 * bytes).max(16 << 20).div_ceil(1 << 20);
    StorageError::RefusedStore {
        kind: RefusedKind::Other,
        why: format!(
            "there is no room to apply the commit log of {}: {commits} commits or more are only in the log, and applying \
             them needs about {needed} MiB free on the volume. Nothing was lost and nothing was changed: free the space \
             and start again",
            path.display()
        ),
    }
}

impl TakenOver {
    /// Name the new run in the database file, durably, and give out its log.
    pub(crate) fn name(self, db: &Database) -> Result<Log> {
        let txn = Unlogged::new(db.begin_write()?);
        {
            let mut meta = txn.open_table(META)?;
            meta.insert(META_WAL_STORE, self.store.0.as_slice())?;
            meta.insert(META_WAL_RUN, self.prepared.run().0.as_slice())?;
            meta.insert(META_WAL_LAST_RUN, self.prepared.run().0.as_slice())?;
            meta.insert(META_WAL_APPLIED, self.applied.to_be_bytes().as_slice())?;
        }
        txn.commit()?;
        Ok(self.prepared.committed())
    }
}
