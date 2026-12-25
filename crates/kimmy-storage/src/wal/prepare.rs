//! The segments of a new run, made beside the ones of the run before it.

use std::sync::Arc;

use super::error::{Result, WalError, checked};
use super::file::{AlignedBuffer, WalDir, WalFile, refuses_direct};
use super::log::{Log, slot};
use super::recover::{first_block, rings};
use super::segment::{First, RunId, SegmentHeader, SegmentName, StoreId};
use super::{BLOCK, Shape, WriteMode, frame};
use crate::health::StorageHealth;

/// A new run whose segments are on the disk and which no store names yet.
#[must_use = "the segments of the run before are kept until the new run is committed"]
pub(crate) struct Prepared {
    dir: Arc<dyn WalDir>,
    health: Arc<StorageHealth>,
    run: RunId,
    log: Log,
    old: Vec<String>,
}

/// Make the ring of a new run, whose first commit is the one after `last_lsn`.
///
/// `current` is the run the database file names, or `None` if it names none. Its segments stay,
/// since a crash before the new run is committed needs them again; what an earlier start left
/// unfinished goes, so that starts that fail one after another do not fill the disk.
pub(crate) fn prepare(
    dir: Arc<dyn WalDir>,
    health: Arc<StorageHealth>,
    shape: Shape,
    store: StoreId,
    current: Option<&RunId>,
    last_lsn: u64,
) -> Result<Prepared> {
    assert!(
        shape.segments >= 2
            && shape.segment_bytes.is_multiple_of(BLOCK as u64)
            && BLOCK as u64 + frame::padded(shape.max_payload as u64) <= shape.segment_bytes,
        "a commit log of this shape cannot hold its longest frame"
    );
    checked(&health, "wal_make_dir", "", dir.make())?;
    let (ring, old) = clear(&*dir, &health, current)?;

    let run = RunId::random();
    let first = SegmentHeader::first_of_run(store, run, last_lsn + 1, &shape);
    let mut mode = WriteMode::Direct;
    let mut slots = Vec::new();
    let mut block = AlignedBuffer::default();
    for i in 0..shape.segments {
        let name = SegmentName { ring, slot: i };
        let unfinished = name.unfinished();
        let file = checked(&health, "wal_create", &unfinished, dir.create(&unfinished))?;
        let allocated = file.allocate(shape.segment_bytes);
        let full = matches!(&allocated, Err(e) if e.kind() == std::io::ErrorKind::StorageFull);
        checked(&health, "wal_allocate", &unfinished, allocated).map_err(|e| match full {
            true => WalError::NoSpace { needed: shape.bytes() },
            false => e,
        })?;
        checked(&health, "wal_sync", &unfinished, file.sync())?;
        let header = if i == 0 { first } else { first.numbered(u64::from(i) + 1, 0) };
        let out = block.get(BLOCK);
        header.encode(out);
        // The first header tries out whether the filesystem takes direct writes.
        let mut opened = None;
        if mode == WriteMode::Direct {
            match direct(&*dir, &unfinished, out) {
                Err(e) if i == 0 && refuses_direct(&e) => mode = WriteMode::Synced,
                result => opened = Some(checked(&health, "wal_write", &unfinished, result)?),
            }
        }
        let file = match opened {
            Some(file) => file,
            None => {
                checked(&health, "wal_write", &unfinished, file.write(out, 0))?;
                checked(&health, "wal_sync", &unfinished, file.sync())?;
                file
            }
        };
        let finished = name.file();
        checked(&health, "wal_rename", &unfinished, dir.rename(&unfinished, &finished))?;
        slots.push(slot(finished, file, i == 0));
    }
    checked(&health, "wal_sync_dir", "", dir.sync())?;
    let log = Log::new(shape, mode, Arc::clone(&health), first, slots);
    Ok(Prepared { dir, health, run, log, old })
}

fn direct(dir: &dyn WalDir, name: &str, header: &[u8]) -> std::io::Result<Box<dyn WalFile>> {
    let file = dir.open(name, WriteMode::Direct)?;
    file.write(header, 0)?;
    Ok(file)
}

/// Remove everything of the log but the ring of `current`. The number of the next ring, and the
/// files of that one.
fn clear(
    dir: &dyn WalDir,
    health: &StorageHealth,
    current: Option<&RunId>,
) -> Result<(u32, Vec<String>)> {
    let mut old = Vec::new();
    let mut next = 1;
    for (ring, names) in rings(dir, health)? {
        next = next.max(ring.wrapping_add(1));
        let mut is_current = false;
        for name in &names {
            let first = first_block(dir, health, &name.file())?.0;
            is_current |= matches!(first, First::Header(h) if Some(&h.run) == current);
        }
        if is_current {
            old.extend(names.iter().map(SegmentName::file));
        }
    }
    let mut removed = false;
    for file in checked(health, "wal_list", "", dir.list())? {
        if SegmentName::parse(&file).is_some() && !old.contains(&file) {
            checked(health, "wal_remove", &file, dir.remove(&file))?;
            removed = true;
        }
    }
    if removed {
        checked(health, "wal_sync_dir", "", dir.sync())?;
    }
    Ok((next, old))
}

impl Prepared {
    /// The id of the new run. The caller commits it **durably** to the database file, and only
    /// then calls [`Prepared::committed`].
    pub(crate) fn run(&self) -> &RunId {
        &self.run
    }

    /// The database file names the new run: the old segments go, and the log can be used.
    pub(crate) fn committed(self) -> Result<Log> {
        for file in &self.old {
            checked(&self.health, "wal_remove", file, self.dir.remove(file))?;
        }
        if !self.old.is_empty() {
            checked(&self.health, "wal_sync_dir", "", self.dir.sync())?;
        }
        Ok(self.log)
    }
}
