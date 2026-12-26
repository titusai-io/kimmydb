//! The ring of a new run.
//!
//! It is only made once the database file says that it needs no log, so a ring that is there is
//! not needed either: it is used again if it can be, and is otherwise removed before another is
//! made. Two rings are never on the disk, and a crash anywhere in here leaves a store that still
//! needs no log.
//!
//! The database file can say so beside a log that is needed after all: if the commit that named a run
//! is lost, the file is back at what it said before, and if an older copy of the file is put back, so
//! is that. Or somebody put the file beside the log of another store, or of another copy of this
//! one. The log then has commits that were acknowledged. So the ring is looked at before anything
//! in it is changed ([`NoLogNeeded::holds_beside`]).

use std::collections::BTreeSet;
use std::io;
use std::sync::Arc;

use super::error::{Result, WalError, checked};
use super::file::{AlignedBuffer, WalDir, WalFile, refuses_direct};
use super::frame::{HEADER, Header};
use super::log::{Log, slot};
use super::recover::Recovered;
use super::segment::{First, RunId, SegmentHeader, StoreId, file_name, read_first, slot_of};
use super::{BLOCK, Shape, WriteMode, frame};
use crate::health::StorageHealth;

/// That the database file holds every commit and says **durably** that it needs no log.
pub(crate) struct NoLogNeeded {
    last_lsn: u64,
    /// The store, and the last run that the file named. `None`: it has never named one, so no
    /// commit was ever appended for it.
    owner: Option<(StoreId, RunId)>,
}

impl NoLogNeeded {
    /// The database file names no run, because it was closed cleanly, or was marked by a start
    /// that got no further. `last_lsn` is its last commit, and `owner` the store and the last run
    /// it named.
    ///
    /// **It has to be synced since it was opened.** What a process that was killed wrote to it
    /// can be read before it is on the disk, and a power cut would bring back a database file
    /// that needs the log which is about to be overwritten.
    ///
    /// Not after a failure of the log: a frame whose append failed can be whole, and only a start
    /// that reads the log finds out.
    pub(crate) fn marked(last_lsn: u64, owner: Option<(StoreId, RunId)>) -> Self {
        Self { last_lsn, owner }
    }

    /// The database file is new, or from a release without a log, and has no trace of one. It has to
    /// be synced as for [`Self::marked`].
    #[cfg(test)]
    pub(crate) fn never_had_one() -> Self {
        Self::marked(0, None)
    }

    /// Refuse a log in `dir` that is not this file's or holds more than this file does. Nothing is
    /// changed.
    ///
    /// **Whose it is comes before what it holds.** The numbers of two stores have nothing to do
    /// with each other, and neither do those of two copies of one that were both used, so a log
    /// that is not this file's is refused for **anything at all** that is in it. The first commit
    /// that names a run comes after the ring is made and before a frame is appended, so a start
    /// that got no further leaves headers and zeros, and they are nobody's loss. That nothing
    /// else in it is needed cannot be told here, whatever state it is in.
    pub(crate) fn holds_beside(&self, dir: &dyn WalDir, health: &StorageHealth) -> Result<()> {
        let slots = slots_in(dir, health)?;
        if !self.is_owner_of(dir, &slots) {
            for slot in slots {
                if holds_a_byte(dir, health, &file_name(slot))? {
                    let dir = dir.place();
                    return Err(match self.owner {
                        Some(_) => WalError::NotThisCopysLog { dir },
                        None => WalError::NotItsLog { dir, lsn: self.last_lsn + 1 },
                    });
                }
            }
            return Ok(());
        }
        for slot in slots {
            if holds_a_later_commit(dir, health, &file_name(slot), self.last_lsn)? {
                return Err(WalError::NotItsLog { dir: dir.place(), lsn: self.last_lsn + 1 });
            }
        }
        Ok(())
    }

    /// Whether the ring is the one that this file was used with: no segment is of another store or
    /// of a run that this file has not named, but for one that begins with the next commit. A start
    /// that was not able to name its run leaves that, and so does the loss of the commit that
    /// named it.
    ///
    /// Of a header that cannot be read this is not known, and the others decide.
    fn is_owner_of(&self, dir: &dyn WalDir, slots: &BTreeSet<u32>) -> bool {
        let Some((store, run)) = self.owner else { return false };
        let headers: Vec<SegmentHeader> = (slots.iter())
            .filter_map(|slot| read_first(dir, &file_name(*slot)).ok()?.0.header().copied())
            .collect();
        !headers.is_empty()
            && headers.iter().all(|h| {
                h.store == store
                    && (h.run == run || h.first_lsn == 0 || h.first_lsn > self.last_lsn)
            })
    }
}

fn slots_in(dir: &dyn WalDir, health: &StorageHealth) -> Result<BTreeSet<u32>> {
    let files = checked(health, "wal_list", "", dir.list())?;
    Ok(files.iter().filter_map(|f| slot_of(f)).collect())
}

impl Recovered<'_> {
    /// Every frame is applied, and one durable commit of the database file holds them all and
    /// says that it needs no log.
    pub(crate) fn applied(self) -> NoLogNeeded {
        NoLogNeeded::marked(self.last_lsn(), Some(self.owner()))
    }
}

/// A new run whose segments are on the disk and which no store names yet.
#[must_use = "the log is not used before the new run is committed"]
pub(crate) struct Prepared {
    run: RunId,
    log: Log,
}

/// Make the ring of a new run, whose first commit is the one after the last of the store.
pub(crate) fn prepare(
    dir: Arc<dyn WalDir>,
    health: Arc<StorageHealth>,
    shape: Shape,
    store: StoreId,
    store_is: NoLogNeeded,
) -> Result<Prepared> {
    assert!(
        shape.segments >= 2
            && shape.segment_bytes.is_multiple_of(BLOCK as u64)
            && BLOCK as u64 + frame::padded(shape.max_payload as u64) <= shape.segment_bytes,
        "a commit log of this shape cannot hold its longest frame"
    );
    checked(&health, "wal_make_dir", "", dir.make())?;
    // Also when the directory was there: who made it may not have got to its sync.
    checked(&health, "wal_sync_dir", "", dir.sync_parent())?;
    store_is.holds_beside(&*dir, &health)?;
    let slots = slots_in(&*dir, &health)?;
    if !reusable(&*dir, &shape, &slots) {
        // Those first that do not say whose they are. The others say it for them, and without one of these a start after a
        // crash in here would take them for another store's.
        let (says, silent): (Vec<_>, Vec<_>) = (slots.iter().map(|slot| file_name(*slot)))
            .partition(|name| matches!(read_first(&*dir, name), Ok((First::Header(_), ..))));
        for names in [silent, says] {
            for name in names {
                checked(&health, "wal_remove", &name, dir.remove(&name))?;
            }
            checked(&health, "wal_sync_dir", "", dir.sync())?;
        }
        allocate(&*dir, &health, &shape)?;
    }

    let run = RunId::random();
    let first = SegmentHeader::first_of_run(store, run, store_is.last_lsn + 1, &shape);
    let (mode, slots) = take(&*dir, &health, &first)?;
    // Of a ring used again too: who made it may not have got to this.
    checked(&health, "wal_sync_dir", "", dir.sync())?;
    Ok(Prepared { run, log: Log::new(shape, mode, health, first, slots) })
}

/// Whether a segment holds a commit after `last_lsn`, the last one of the database file.
///
/// A start that is right to need no log finds none: it has applied every whole frame, or the last
/// checkpoint of a clean stop has covered them, and every segment was taken into use by a commit
/// up to the next one. A run that was named and used after that has the next commit, or if that
/// was a barrier a later one, as the first frame of its first segment, and a later commit yet in
/// the header of every other segment it has used. Of that next commit, a crash can leave a part.
///
/// **A header that cannot be read does not hide this**, be it damaged, of another build or a
/// sector that the disk has lost: the first frame of that segment is looked at instead. It does
/// not need the header, because the block after the header is always the start of a frame, which
/// names its run and has its checksum. If the disk cannot read that block, the start ends with
/// its error. What is not seen is damage to the first frame itself while the run is still in its
/// first segment: it looks like the part of a commit that a crash leaves.
fn holds_a_later_commit(
    dir: &dyn WalDir,
    health: &StorageHealth,
    name: &str,
    last_lsn: u64,
) -> Result<bool> {
    let next = last_lsn + 1;
    let first_lsn = match read_first(dir, name) {
        Ok((First::Header(h), ..)) => Some(h.first_lsn),
        _ => None,
    };
    match first_lsn {
        Some(first) if first != next => Ok(first > next),
        _ => first_frame_is_after(dir, health, name, last_lsn),
    }
}

/// Whether there is anything but zeros behind a segment's header.
fn holds_a_byte(dir: &dyn WalDir, health: &StorageHealth, name: &str) -> Result<bool> {
    let file = checked(health, "wal_open", name, dir.open(name, WriteMode::Synced))?;
    let length = checked(health, "wal_read", name, file.len())?;
    let zeros = vec![0; 1 << 20];
    let mut read = vec![0; zeros.len()];
    let mut at = BLOCK as u64;
    while at < length {
        let piece = (length - at).min(zeros.len() as u64) as usize;
        checked(health, "wal_read", name, file.read(&mut read[..piece], at))?;
        if read[..piece] != zeros[..piece] {
            return Ok(true);
        }
        at += piece as u64;
    }
    Ok(false)
}

/// Whether a segment's first frame is whole, whatever its run, and of a commit after `last_lsn`.
fn first_frame_is_after(
    dir: &dyn WalDir,
    health: &StorageHealth,
    name: &str,
    last_lsn: u64,
) -> Result<bool> {
    let file = checked(health, "wal_open", name, dir.open(name, WriteMode::Synced))?;
    let length = checked(health, "wal_read", name, file.len())?;
    // A file as short as this is one that a crash kept from being made.
    let Some(room) = length.checked_sub((BLOCK + HEADER) as u64) else { return Ok(false) };
    let mut start = [0; HEADER];
    checked(health, "wal_read", name, file.read(&mut start, BLOCK as u64))?;
    let (run, lsn) = frame::claims(&start);
    match frame::read_header(&start, &run) {
        _ if lsn <= last_lsn => Ok(false),
        Header::Frame(h) => {
            let bytes = frame::encoded(u64::from(h.length));
            if bytes - HEADER as u64 > room {
                return Ok(false);
            }
            let mut whole = vec![0; bytes as usize];
            checked(health, "wal_read", name, file.read(&mut whole, BLOCK as u64))?;
            Ok(frame::read_payload(&h, &whole).is_some())
        }
        Header::UnknownFormat(found) => {
            Err(WalError::UnknownFormat { file: name.to_string(), found })
        }
        Header::UnknownFlags(found) => {
            Err(WalError::UnknownFlags { file: name.to_string(), found })
        }
        Header::Broken { .. } | Header::Nothing => Ok(false),
    }
}

/// Whether the files are one whole ring of this shape, with every header readable. Of which run
/// each is does not matter. An error of the disk is an answer too: these files are not needed.
fn reusable(dir: &dyn WalDir, shape: &Shape, slots: &BTreeSet<u32>) -> bool {
    slots.iter().copied().eq(0..shape.segments)
        && slots.iter().all(|slot| match read_first(dir, &file_name(*slot)) {
            Ok((First::Header(h), _, length)) => {
                length == shape.segment_bytes
                    && h.bytes == shape.segment_bytes
                    && h.segments == shape.segments
            }
            _ => false,
        })
}

/// Make the files of a ring, full of zeros. No header is written before all of them are on the
/// disk, so a file with a header has its blocks.
///
/// **What fails leaves nothing.** A disk that is too full for the ring is one that the database file
/// needs the rest of, in the release before too, if that is what is started next.
fn allocate(dir: &dyn WalDir, health: &StorageHealth, shape: &Shape) -> Result<()> {
    let (needed, free) = (shape.bytes(), dir.free());
    if free.is_some_and(|free| free < needed) {
        return Err(WalError::NoSpace { needed, free });
    }
    tracing::info!(
        size_bytes = needed,
        "writing the commit log's files in full, which a slow disk takes a while for"
    );
    let made = (0..shape.segments).try_for_each(|slot| allocate_one(dir, health, shape, slot));
    if made.is_err() {
        // The error is what is told, and what cannot be removed is removed by the next start.
        (0..shape.segments).for_each(|slot| _ = dir.remove(&file_name(slot)));
        let _ = dir.sync();
    }
    made
}

fn allocate_one(dir: &dyn WalDir, health: &StorageHealth, shape: &Shape, slot: u32) -> Result<()> {
    let name = file_name(slot);
    let file = checked(health, "wal_create", &name, dir.create(&name))?;
    let allocated = file.allocate(shape.segment_bytes);
    // Somebody else took the space meanwhile, or a quota ends before the disk does.
    let full = matches!(&allocated, Err(e) if matches!(
        e.kind(),
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded
    ));
    checked(health, "wal_allocate", &name, allocated).map_err(|e| match full {
        true => WalError::NoSpace { needed: shape.bytes(), free: None },
        false => e,
    })?;
    checked(health, "wal_sync", &name, file.sync())
}

/// Write the headers of the new run over the ones there. Nothing written before in the segments
/// is of this run, so nothing of it is read as part of the log.
fn take(
    dir: &dyn WalDir,
    health: &StorageHealth,
    first: &SegmentHeader,
) -> Result<(WriteMode, Vec<super::log::Slot>)> {
    let mut mode = WriteMode::Direct;
    let mut slots = Vec::new();
    let mut block = AlignedBuffer::default();
    for i in 0..first.segments {
        let name = file_name(i);
        let header = if i == 0 { *first } else { first.numbered(u64::from(i) + 1, 0) };
        let out = block.get(BLOCK);
        header.encode(out);
        // The first header tries out whether the filesystem takes direct writes.
        let mut file = None;
        if mode == WriteMode::Direct {
            match direct(dir, &name, out) {
                Err(e) if i == 0 && refuses_direct(&e) => mode = WriteMode::Synced,
                result => file = Some(checked(health, "wal_write", &name, result)?),
            }
        }
        let file = match file {
            Some(file) => file,
            None => {
                let opened = dir.open(&name, WriteMode::Synced);
                let file = checked(health, "wal_open", &name, opened)?;
                checked(health, "wal_write", &name, file.write(out, 0))?;
                checked(health, "wal_sync", &name, file.sync())?;
                file
            }
        };
        slots.push(slot(name, file, i == 0));
    }
    Ok((mode, slots))
}

fn direct(dir: &dyn WalDir, name: &str, header: &[u8]) -> io::Result<Box<dyn WalFile>> {
    let file = dir.open(name, WriteMode::Direct)?;
    file.write(header, 0)?;
    Ok(file)
}

impl Prepared {
    /// The id of the new run. The caller commits it **durably** to the database file, and only
    /// then calls [`Prepared::committed`].
    pub(crate) fn run(&self) -> &RunId {
        &self.run
    }

    /// The database file names the new run, so the log can be used.
    pub(crate) fn committed(self) -> Log {
        self.log
    }
}
