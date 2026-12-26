//! The store is checked before anything opens it for writing (ADR-190).
//!
//! An older build refusing a newer store used to write to it first: redb's
//! read-write open repairs a dirty file and rewrites the header even on a clean
//! one, and the engine committed its ensure-tables transaction, all before
//! `migrate` read the format version and refused. Round 0380 saw the file change
//! on a killed store and on a cleanly stopped one.
//!
//! So a start now reads, and only reads, before it opens:
//!
//! 1. **The header**, 320 bytes: redb's magic and each commit slot's
//!    file-format byte. A format this build does not write is refused before
//!    any redb call.
//! 2. **The sidecar**, `kimmy.format` beside the database: the schema the
//!    store may hold, and the redb major.minor and file format that last
//!    opened it for writing. It is readable whether or not the store is dirty,
//!    which is the one thing redb's read-only open cannot do. Newer anywhere is
//!    refused; unreadable is refused and never guessed past.
//! 3. **With no sidecar**, redb's read-only open, which cannot write: the
//!    schema and the redb version recorded in META. A dirty store answers
//!    `RepairAborted`, and only that answer proceeds without a verdict: such a
//!    store was last written by a build before this one, whose versions are no
//!    newer than ours. Any other error refuses.
//!
//! Then the file is opened and locked, the header and sidecar are read again
//! through the lock and must be unchanged, and only then is anything written.
//! [`Cleared`] is what the check returns, and the read-write open requires it,
//! so no path reaches `create_with_backend` without the check.
//!
//! **A redb patch release is not a boundary.** redb keeps a patch within the
//! same file format and the same allocator and system-table rules; a change to
//! either comes in a major or minor release, and a format change also moves the
//! header byte, which is checked on its own. Dependabot bumps redb patches, and
//! each would otherwise be a rollback boundary for nothing.
//!
//! **Protection starts with the build that has this.** A build before it does
//! not read the sidecar, so rolling back to one still opens the store for
//! writing before it refuses.

use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use redb::{ReadableDatabase, ReadableTable};
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use crate::error::{RefusedKind, Result, StorageError};
use crate::tables;

/// The redb major.minor this build is compiled against. `Cargo.toml` pins redb
/// to `~5.0`, so a patch release is the only kind that can arrive unnoticed; a
/// test holds this constant to `Cargo.lock`.
pub const REDB_MAJOR_MINOR: (u64, u64) = (5, 0);

/// The file-format byte redb 5.0 writes in each commit slot, the same as 4.1's.
/// A test creates a store and reads it back.
pub const REDB_FILE_FORMAT: u8 = 3;

/// META key holding the redb major.minor that last opened the store for
/// writing, so the read-only fallback catches a newer redb on a clean store
/// with no sidecar.
pub(crate) const META_REDB_VERSION: &str = "redb_version";

pub(crate) const HEADER_LEN: usize = 320;
const MAGIC: [u8; 9] = [b'r', b'e', b'd', b'b', 0x1A, 0x0A, 0xA9, 0x0D, 0x0A];
const SLOT_OFFSETS: [usize; 2] = [64, 192];
/// The god byte, whose bit 0 names the primary slot, and the region geometry
/// after it (redb 4.3, `header.rs:13-63`).
const GOD_BYTE: usize = MAGIC.len();
const PRIMARY_BIT: u8 = 1;
const TWO_PHASE_COMMIT: u8 = 4;
/// Set by redb when it opens a store for writing, and cleared only by a
/// close that recorded the allocator state (redb 4.3,
/// `page_manager.rs:begin_writable`, `flush_shutdown_header`).
const RECOVERY_REQUIRED: u8 = 2;
const PAGE_SIZE_OFFSET: usize = 12;
const REGION_HEADER_PAGES_OFFSET: usize = 16;
const REGION_MAX_DATA_PAGES_OFFSET: usize = 20;
/// A commit slot's two B-tree roots, as (non-null flag, page number) offsets
/// within the slot: the user root, then the system root (`header.rs:65-73`).
/// The slot's other page number, formerly the freed tree's root, is unused and
/// never read.
const SLOT_ROOTS: [(usize, usize); 2] = [(1, 8), (2, 40)];
/// A commit slot ends with the checksum of what comes before it in the slot.
const SLOT_CHECKSUM: usize = 112;
/// How the way out of a damaged store is put, in every refusal of one.
const DAMAGED_WAY_OUT: &str = "Restore it from a backup, or on a cluster member wipe the data \
     directory and let it catch up from its peers (see operations.md, \"A damaged store\")";

/// The versions a build writes, and so the newest it may open. Injectable, so a
/// test can be an older build.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BuildVersions {
    pub schema: u8,
    /// The oldest schema the build upgrades at an open or a restore: the previous release's.
    pub upgrades_from: u8,
    pub redb: (u64, u64),
    pub file_format: u8,
    pub written_by: String,
}

impl BuildVersions {
    /// This build's.
    pub fn ours() -> Self {
        BuildVersions {
            schema: crate::migrate::SCHEMA_VERSION,
            upgrades_from: crate::migrate::UPGRADES_FROM,
            redb: REDB_MAJOR_MINOR,
            file_format: REDB_FILE_FORMAT,
            written_by: kimmy_core::build::VERSION.to_string(),
        }
    }
}

/// The sidecar's contents. Unknown fields are ignored, so a later build may add
/// one; a missing field refuses the store.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sidecar {
    pub schema: u8,
    /// `major.minor`; a `major.minor.patch` is read, and its patch ignored.
    pub redb_version: String,
    pub redb_file_format: u8,
    pub written_by: String,
}

/// Where the sidecar of the store at `database` lives.
pub fn sidecar_path(database: &Path) -> PathBuf {
    database.with_extension("format")
}

/// What `written_by` says in a sidecar written before the open for a store that had none:
/// no build is called this, so a start that finds it resets the tombstone horizon.
const UNKNOWN_BUILD: &str = "unknown";

/// What was read before the open, and what it said.
#[derive(Debug)]
enum Prior {
    /// No database, or an empty file.
    Fresh,
    /// A sidecar of this build's schema, and no newer redb.
    Sidecar(Sidecar),
    /// No sidecar, a clean store of this build's schema or none; its META schema.
    CleanNoSidecar { schema: Option<u8> },
    /// No sidecar, a dirty store: last written by a build before this one.
    DirtyNoSidecar,
}

/// The check passed. Only [`check_before_open_with`] makes one, and the engine's
/// read-write open takes it by value: there is no other way to that open.
#[derive(Debug)]
pub struct Cleared {
    prior: Prior,
    header: Option<Vec<u8>>,
    /// The database's length when it was checked.
    len: u64,
    sidecar: Option<Vec<u8>>,
    /// The sidecar's modification time, so a sidecar put back is as it was.
    sidecar_modified: Option<std::time::SystemTime>,
    pub(crate) build: BuildVersions,
}

/// [`check_before_open_with`], as this build.
pub fn check_before_open(database: &Path) -> Result<Cleared> {
    check_before_open_with(database, &BuildVersions::ours())
}

/// Read the store at `database` without writing to it, and refuse it if a newer
/// build wrote it (see the module docs).
pub fn check_before_open_with(database: &Path, build: &BuildVersions) -> Result<Cleared> {
    // A temporary sidecar left by a crash mid-write is never read: the rename
    // either happened or it did not.
    remove_stale_temporaries(&sidecar_path(database));
    check_reading_only(database, build)
}

/// The same check, removing nothing: what `kimmyd check-store` runs, since a
/// check of a stopped member's store writes nothing in its data directory
/// (ADR-204). A temporary sidecar is never read, so leaving one changes no
/// verdict.
pub(crate) fn check_reading_only(database: &Path, build: &BuildVersions) -> Result<Cleared> {
    let sidecar_file = sidecar_path(database);
    let len = match std::fs::metadata(database) {
        Ok(meta) => meta.len(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
        Err(e) => return Err(e.into()),
    };
    // A zero-length file is what a start that died before redb laid the file
    // out leaves: fresh. A sidecar beside no database is overwritten later.
    if len == 0 {
        return Ok(Cleared {
            prior: Prior::Fresh,
            header: None,
            len,
            sidecar: None,
            sidecar_modified: None,
            build: build.clone(),
        });
    }
    if (len as usize) < HEADER_LEN {
        return Err(refused(
            database,
            RefusedKind::Damaged,
            format!("the file is {len} bytes, shorter than a header"),
        ));
    }
    let header = read_header(&mut std::fs::File::open(database)?)?;
    check_header(database, &header, build)?;
    check_roots(database, &header, len)?;

    let sidecar_bytes = match std::fs::read(&sidecar_file) {
        Ok(bytes) => Some(bytes),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e.into()),
    };
    let prior = match &sidecar_bytes {
        Some(bytes) => {
            let sidecar = parse_sidecar(&sidecar_file, bytes)?;
            check_sidecar(database, &sidecar, build)?;
            // A schema-0 sidecar is accepted only beside a store that records no
            // schema, which META says: read it now, before the open, so a refusal
            // writes nothing. A dirty store cannot be read without repair; the check
            // after the open decides it.
            if sidecar.schema == 0 {
                read_only_fallback_unless_it_panics(database, build, true)?;
            }
            Prior::Sidecar(sidecar)
        }
        None => read_only_fallback_unless_it_panics(database, build, false)?,
    };
    let sidecar_modified = match sidecar_bytes {
        Some(_) => std::fs::metadata(&sidecar_file).and_then(|m| m.modified()).ok(),
        None => None,
    };
    Ok(Cleared {
        prior,
        header: Some(header),
        len,
        sidecar: sidecar_bytes,
        sidecar_modified,
        build: build.clone(),
    })
}

/// Whether the store at `database`, closed, was closed cleanly: its header's
/// recovery-required flag is clear, so the next open does not repair it.
/// Read from the file, so only meaningful once no handle has it open.
pub fn closed_cleanly(database: &Path) -> std::io::Result<bool> {
    let mut header = [0u8; HEADER_LEN];
    std::fs::File::open(database)?.read_exact(&mut header)?;
    if header[..MAGIC.len()] != MAGIC {
        return Err(std::io::Error::other("not a redb file: its magic number is wrong"));
    }
    Ok(header[GOD_BYTE] & RECOVERY_REQUIRED == 0)
}

fn read_header(file: &mut std::fs::File) -> Result<Vec<u8>> {
    let mut header = vec![0u8; HEADER_LEN];
    file.seek(SeekFrom::Start(0))?;
    file.read_exact(&mut header)?;
    Ok(header)
}

fn check_header(database: &Path, header: &[u8], build: &BuildVersions) -> Result<()> {
    if header[..MAGIC.len()] != MAGIC {
        return Err(refused(
            database,
            RefusedKind::Damaged,
            "the file does not begin with redb's magic".into(),
        ));
    }
    for offset in SLOT_OFFSETS {
        let format = header[offset];
        if format > build.file_format {
            return Err(refused(
                database,
                RefusedKind::Newer,
                format!(
                    "redb file format {format} is newer than this build writes ({}); a build \
                     with a newer redb wrote it",
                    build.file_format
                ),
            ));
        }
    }
    Ok(())
}

/// The byte ranges of the roots in the slot at `slot`, with each page's order,
/// computed as redb 4.3 computes them, or `None` for a file format whose slot
/// layout this build does not know.
///
/// redb 4.3 decodes a page number in `PageNumber::from_le_bytes`
/// (`base.rs:97-108`): the order is the top five bits, the region the 20 bits
/// above bit 20, and the index the low bits under a mask shrunk by the order.
/// `TransactionalMemory::get_page` (`page_manager.rs:1905-1913`) reads it at
/// `PageNumber::address_range` (`base.rs:142-161`), called with the page size
/// as the data section's offset, the full region's length, and its header's
/// length (`page_manager.rs:1216-1217`, `layout.rs:48-72`). The sums are in
/// `u128`, so a damaged header cannot overflow them.
fn root_ranges(header: &[u8], slot: usize) -> Option<Vec<(std::ops::Range<u128>, u32)>> {
    if SLOT_OFFSETS.iter().any(|&o| header[o] != REDB_FILE_FORMAT) {
        return None;
    }
    let u32_at =
        |o: usize| u128::from(u32::from_le_bytes(header[o..o + 4].try_into().expect("4 bytes")));
    let page_size = u32_at(PAGE_SIZE_OFFSET);
    let region_header = u32_at(REGION_HEADER_PAGES_OFFSET) * page_size;
    let region_len = region_header + u32_at(REGION_MAX_DATA_PAGES_OFFSET) * page_size;
    let mut ranges = Vec::new();
    for (non_null, at) in SLOT_ROOTS {
        if header[slot + non_null] == 0 {
            continue;
        }
        let raw = u64::from_le_bytes(header[slot + at..slot + at + 8].try_into().expect("8 bytes"));
        let order = (raw >> 59) as u32;
        let index = u128::from(raw & (0x000F_FFFF >> order));
        let region = u128::from((raw >> 20) & 0x000F_FFFF);
        let page_bytes = (1u128 << order) * page_size;
        let start = page_size + region * region_len + region_header + index * page_bytes;
        ranges.push((start..start + page_bytes, order));
    }
    Some(ranges)
}

/// Where the pages of a file lie, as [`root_ranges`] has it, and its length.
#[derive(Clone, Copy, Debug)]
pub(crate) struct FileLayout {
    page_size: u64,
    region_header: u64,
    region_len: u64,
    len: u64,
}

impl FileLayout {
    /// The offset and the length of the page numbered `raw`, if it is one of the file's.
    pub(crate) fn page(self, raw: u64) -> Option<(u64, u64)> {
        let order = u32::try_from(raw >> 59).ok().filter(|order| *order <= 20)?;
        let index = raw & (0x000F_FFFF >> order);
        let region = (raw >> 20) & 0x000F_FFFF;
        let len = self.page_size.checked_mul(1 << order)?;
        let at = region
            .checked_mul(self.region_len)?
            .checked_add(index.checked_mul(len)?)?
            .checked_add(self.page_size.checked_add(self.region_header)?)?;
        (at.checked_add(len)? <= self.len).then_some((at, len))
    }
}

/// The layout of a file of `len` bytes that begins with `header`, and the root of its tree of tables:
/// the page number and the checksum in the slot that the last durable commit wrote. `None` where the
/// header does not add up, as one that is just being written may not.
pub(crate) fn data_root(header: &[u8; HEADER_LEN], len: u64) -> Option<(FileLayout, (u64, u128))> {
    let slot = SLOT_OFFSETS[usize::from(header[GOD_BYTE] & PRIMARY_BIT)];
    let (non_null, root) = SLOT_ROOTS[0];
    let u128_at = |o: usize| u128::from_le_bytes(header[o..o + 16].try_into().expect("16 bytes"));
    let holds = xxhash_rust::xxh3::xxh3_128(&header[slot..slot + SLOT_CHECKSUM]);
    if !header.starts_with(&MAGIC)
        || header[slot] != REDB_FILE_FORMAT
        || header[slot + non_null] == 0
        || holds != u128_at(slot + SLOT_CHECKSUM)
    {
        return None;
    }
    let u32_at =
        |o: usize| u64::from(u32::from_le_bytes(header[o..o + 4].try_into().expect("4 bytes")));
    let page_size = u32_at(PAGE_SIZE_OFFSET);
    if !page_size.is_power_of_two() || !(512..=1 << 16).contains(&page_size) {
        return None;
    }
    let region_header = u32_at(REGION_HEADER_PAGES_OFFSET) * page_size;
    let region_len = region_header + u32_at(REGION_MAX_DATA_PAGES_OFFSET) * page_size;
    let at = slot + root;
    let raw = u64::from_le_bytes(header[at..at + 8].try_into().expect("8 bytes"));
    let layout = FileLayout { page_size, region_header, region_len, len };
    Some((layout, (raw, u128_at(at + 8))))
}

/// The first root in the slot at `slot` that ends past `len`.
fn root_past_end(header: &[u8], slot: usize, len: u64) -> Option<(std::ops::Range<u128>, u32)> {
    root_ranges(header, slot)?.into_iter().find(|(range, _)| range.end > u128::from(len))
}

/// Refuse a store whose commit slot names a root page that ends past the
/// file, where redb would read it.
///
/// **Reported upstream and declined, so this is kimmydb's own permanent
/// check, not a stopgap.** redb 4.3 refuses a root of order above 20 before
/// reading it, but one of order 20 or less it reads into a zero-filled
/// buffer of the page's length first, up to 4 GiB, and only then fails at
/// the file's end. Under a 2 GiB memory limit that start is OOM-killed
/// rather than refused. A canary test watches redb's side:
/// `format::tests::redb_itself_still_allocates_for_a_root_page_past_eof`
/// fails if a redb release stops allocating the page, and the check,
/// `root_ranges`, their tests and this paragraph can then go together.
///
/// Which slot redb reads decides what is checked, as redb 4.3 decides it
/// (`header.rs`, `select_primary_slot`). With the two-phase bit, which every
/// clean close sets, redb reads the primary slot or refuses the store, so the
/// primary's roots must fit. Without it, redb picks between the slots by their
/// checksums, which this does not compute; the store is refused only when
/// both slots name a root past the end, since then whichever redb picks would
/// allocate. A torn primary slot on a store that crashed is redb's to repair
/// from the secondary.
fn check_roots(database: &Path, header: &[u8], len: u64) -> Result<()> {
    let primary = SLOT_OFFSETS[usize::from(header[GOD_BYTE] & PRIMARY_BIT)];
    let Some((range, order)) = root_past_end(header, primary, len) else { return Ok(()) };
    let two_phase = header[GOD_BYTE] & TWO_PHASE_COMMIT != 0;
    let secondary = SLOT_OFFSETS[usize::from(header[GOD_BYTE] & PRIMARY_BIT) ^ 1];
    if !two_phase && root_past_end(header, secondary, len).is_none() {
        return Ok(());
    }
    // The check reads the slot's bytes without verifying its checksum, so
    // what it knows is only that they name a page past the end: a slot that
    // verifies and does, or a damaged one whose bytes decode that way, which
    // raw damage almost always does. The message says both, not one.
    let which = if two_phase {
        "primary commit slot is damaged or names"
    } else {
        "commit slots are both damaged or name"
    };
    Err(refused(
        database,
        RefusedKind::Damaged,
        format!(
            "its {which} a root page past the file's end (read as order {order}, bytes \
             {}..{}, file {len} bytes), so it is damaged. {DAMAGED_WAY_OUT}",
            range.start, range.end
        ),
    ))
}

fn parse_sidecar(path: &Path, bytes: &[u8]) -> Result<Sidecar> {
    let unreadable = |why: String| StorageError::RefusedStore {
        kind: RefusedKind::Other,
        why: format!(
            "{} is unreadable ({why}). It records which builds may open this store: restore \
                 it from the source directory or the backup, or see operations.md; do not delete \
                 it",
            path.display()
        ),
    };
    let text = std::str::from_utf8(bytes).map_err(|e| unreadable(e.to_string()))?;
    let sidecar: Sidecar = toml::from_str(text).map_err(|e| unreadable(e.to_string()))?;
    major_minor(&sidecar.redb_version).ok_or_else(|| {
        unreadable(format!("redb_version {:?} is not major.minor", sidecar.redb_version))
    })?;
    Ok(sidecar)
}

/// `major.minor` from `major.minor` or `major.minor.patch`.
pub(crate) fn major_minor(version: &str) -> Option<(u64, u64)> {
    let mut parts = version.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    match parts.next() {
        None => Some((major, minor)),
        Some(patch) if patch.parse::<u64>().is_ok() && parts.next().is_none() => {
            Some((major, minor))
        }
        Some(_) => None,
    }
}

/// The collections of the store in `txn` whose names this build reserves (a stage's or a recreation's, ADR-272), as `db.name`, for the
/// refusal of a store of an older schema to list. Best effort: a table that cannot be read gives none.
pub(crate) fn reserved_names_in(txn: &redb::ReadTransaction) -> Vec<String> {
    use redb::ReadableTable;
    let Ok(collections) = txn.open_table(tables::COLLECTIONS) else { return Vec::new() };
    let Ok(rows) = collections.iter() else { return Vec::new() };
    rows.filter_map(|row| row.ok())
        .filter_map(|(key, _)| {
            let (db, name) = key.value();
            kimmy_core::is_hidden_name(name).then(|| format!("{db}.{name}"))
        })
        .collect()
}

/// [`reserved_names_in`] for the store at `database`, opened read-only and not written: none if it cannot be opened that way (a store
/// that needs repair, or one another process holds).
fn reserved_names_of_file(database: &Path) -> Vec<String> {
    let Ok(db) = redb::Builder::new().open_read_only(database) else { return Vec::new() };
    let Ok(txn) = db.begin_read() else { return Vec::new() };
    reserved_names_in(&txn)
}

fn check_sidecar(database: &Path, sidecar: &Sidecar, build: &BuildVersions) -> Result<()> {
    // Schema 0 is what a first open writes before any schema exists
    // (`stamp(0)`, ahead of redb laying the file out): a stop between that and
    // the schema's own commit leaves it beside a store with no schema in META,
    // which the next open finishes. It is no older build's: the oldest schema
    // that was ever written is 1, and `refuse_other_schema` reads META's. A
    // schema the build upgrades is opened, and upgraded after the open.
    if sidecar.schema < build.schema
        && sidecar.schema != 0
        && !crate::migrate::upgrades(sidecar.schema, build)
    {
        return Err(refused(
            database,
            RefusedKind::Older,
            format!(
                "it was written by {} with storage schema {} (this build: {}). {}",
                sidecar.written_by,
                sidecar.schema,
                build.schema,
                crate::migrate::no_upgrade_for(sidecar.schema, &reserved_names_of_file(database))
            ),
        ));
    }
    let redb = major_minor(&sidecar.redb_version).expect("parsed");
    let newer = if sidecar.schema > build.schema {
        Some(format!("storage schema {} (this build: {})", sidecar.schema, build.schema))
    } else if redb > build.redb {
        Some(format!("redb {}.{} (this build: {}.{})", redb.0, redb.1, build.redb.0, build.redb.1))
    } else if sidecar.redb_file_format > build.file_format {
        Some(format!(
            "redb file format {} (this build: {})",
            sidecar.redb_file_format, build.file_format
        ))
    } else {
        None
    };
    match newer {
        Some(what) => Err(refused(
            database,
            RefusedKind::Newer,
            format!("it was written by {} with {what}", sidecar.written_by),
        )),
        // The same schema under an older redb: the build's redb does not open
        // a store another redb minor wrote, in either direction.
        None if redb < build.redb => Err(refused(
            database,
            RefusedKind::Older,
            format!(
                "it was written by {} with redb {}.{} (this build: {}.{}). {}",
                sidecar.written_by,
                redb.0,
                redb.1,
                build.redb.0,
                build.redb.1,
                redb_no_upgrade(build)
            ),
        )),
        None => Ok(()),
    }
}

/// What to do about a store another redb minor wrote: the refusal's way out,
/// in the words the schema refusal uses.
pub(crate) fn redb_no_upgrade(build: &BuildVersions) -> String {
    format!(
        "A redb minor is a format event, so this build (redb {}.{}) does not open a store \
         another minor wrote: stop every member, wipe this data directory, start on an empty \
         one and reseed.",
        build.redb.0, build.redb.1
    )
}

/// Who the older-schema refusal says wrote the store: a build that left no
/// sidecar, or the one whose sidecar records no schema yet. The refusal goes on
/// with " with storage schema N", so neither ends in "with" itself.
fn who_wrote(zero_sidecar: bool) -> &'static str {
    if zero_sidecar {
        "its kimmy.format records no storage schema, and the store was written by a build"
    } else {
        "it was written by a build that left no kimmy.format,"
    }
}

/// [`read_only_fallback`], with a panic in redb refused as damage.
///
/// **Reported upstream and declined, so this is kimmydb's own permanent
/// catch, not a stopgap.** A primary slot that verifies but names a root of
/// the wrong order, one that still lies inside the file, makes redb 4.3
/// panic in its first tree read (`btree.rs:1112`, `types.rs:721`) rather
/// than return `Corrupted`. A read-only open never writes, and no sidecar
/// has been written yet. The same holds for the read-write open
/// ([`Cleared::after_panicked_open`]). A canary test watches redb's side:
/// `format::tests::redb_itself_still_panics_on_a_verified_root_of_the_wrong_order`
/// fails if a redb release stops panicking, and both catches and that test
/// can then go together.
fn read_only_fallback_unless_it_panics(
    database: &Path,
    build: &BuildVersions,
    zero_sidecar: bool,
) -> Result<Prior> {
    #[cfg(test)]
    let started = std::time::Instant::now();
    let read = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        read_only_fallback(database, build, zero_sidecar)
    }));
    #[cfg(test)]
    redb_time::add(started.elapsed());
    match read {
        Ok(read) => read,
        Err(panic) => Err(refused(database, RefusedKind::Damaged, redb_panicked(&*panic))),
    }
}

/// How long redb's opens took on this thread: the tests bound a refusal by
/// redb's own time, not by the check's reads and fsyncs around it.
#[cfg(test)]
pub(crate) mod redb_time {
    use std::cell::Cell;
    use std::time::Duration;

    thread_local! {
        static SPENT: Cell<Duration> = const { Cell::new(Duration::ZERO) };
    }

    pub fn add(spent: Duration) {
        SPENT.with(|s| s.set(s.get() + spent));
    }

    pub fn take() -> Duration {
        SPENT.with(|s| s.replace(Duration::ZERO))
    }
}

/// Why a store redb panicked on is refused.
pub(crate) fn redb_panicked(panic: &(dyn std::any::Any + Send)) -> String {
    let message = panic
        .downcast_ref::<&str>()
        .map(|m| m.to_string())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "no message".into());
    format!("redb panicked reading it ({message}), so it is damaged. {DAMAGED_WAY_OUT}")
}

fn read_only_fallback(database: &Path, build: &BuildVersions, zero_sidecar: bool) -> Result<Prior> {
    match redb::Builder::new().open_read_only(database) {
        Ok(db) => {
            let (schema, redb, reserved) = {
                let txn = db.begin_read()?;
                let (schema, redb) = match txn.open_table(tables::META) {
                    Ok(meta) => {
                        let schema = meta
                            .get(tables::META_FORMAT_VERSION)?
                            .and_then(|v| v.value().first().copied());
                        let redb = meta
                            .get(META_REDB_VERSION)?
                            .and_then(|v| std::str::from_utf8(v.value()).ok().map(str::to_string));
                        (schema, redb)
                    }
                    Err(redb::TableError::TableDoesNotExist(_)) => (None, None),
                    Err(e) => return Err(e.into()),
                };
                // an older store is read for the names it holds that this build reserves, for its refusal to list (nothing is written)
                let not_upgraded =
                    |found: u8| found < build.schema && !crate::migrate::upgrades(found, build);
                let reserved = if schema.is_some_and(not_upgraded) {
                    reserved_names_in(&txn)
                } else {
                    Vec::new()
                };
                (schema, redb, reserved)
            };
            drop(db);
            if let Some(schema) = schema
                && schema < build.schema
                && !crate::migrate::upgrades(schema, build)
            {
                return Err(refused(
                    database,
                    RefusedKind::Older,
                    format!(
                        "{} with storage schema {schema} (this build: {}). {}",
                        who_wrote(zero_sidecar),
                        build.schema,
                        crate::migrate::no_upgrade_for(schema, &reserved)
                    ),
                ));
            }
            if let Some(schema) = schema
                && schema > build.schema
            {
                return Err(refused(
                    database,
                    RefusedKind::Newer,
                    format!("storage schema {schema} (this build: {})", build.schema),
                ));
            }
            // A sidecar at schema 0 is a first open's mark before any schema: it is
            // accepted only beside a store whose META records none.
            if zero_sidecar && schema.is_some() {
                return Err(refused(
                    database,
                    RefusedKind::Other,
                    format!(
                        "its kimmy.format records no storage schema, and the store records \
                         schema {} (this build: {})",
                        schema.unwrap_or(0),
                        build.schema
                    ),
                ));
            }
            match redb.as_deref().map(|v| (v, major_minor(v))) {
                Some((version, Some(v))) if v > build.redb => {
                    return Err(refused(
                        database,
                        RefusedKind::Newer,
                        format!(
                            "redb {version} last wrote it (this build: {}.{})",
                            build.redb.0, build.redb.1
                        ),
                    ));
                }
                Some((version, Some(v))) if v < build.redb => {
                    return Err(refused(
                        database,
                        RefusedKind::Older,
                        format!(
                            "redb {version} last wrote it (this build: {}.{}). {}",
                            build.redb.0,
                            build.redb.1,
                            redb_no_upgrade(build)
                        ),
                    ));
                }
                Some((version, None)) => {
                    return Err(refused(
                        database,
                        RefusedKind::Damaged,
                        format!("the redb version it records, {version:?}, is not major.minor"),
                    ));
                }
                // A store with a schema and no redb version was not written by
                // this build, which records it on every open.
                None if schema.is_some() => {
                    return Err(refused(
                        database,
                        RefusedKind::Damaged,
                        "it records a storage schema and no redb version".into(),
                    ));
                }
                _ => {}
            }
            Ok(Prior::CleanNoSidecar { schema })
        }
        Err(redb::DatabaseError::RepairAborted) => Ok(Prior::DirtyNoSidecar),
        Err(redb::DatabaseError::DatabaseAlreadyOpen) => Err(in_use(database)),
        Err(e) => {
            let (kind, why) = header_refusal(&e).unwrap_or_else(|| {
                (
                    RefusedKind::Other,
                    format!("it could not be read before opening it for writing: {e}"),
                )
            });
            Err(refused(database, kind, why))
        }
    }
}

/// Why redb refused a store as damaged (`Corrupted`), or as an older file
/// format it would upgrade by writing (`UpgradeRequired`).
///
/// In redb 4.3 the header's refusals come from
/// `TransactionalMemory::read_header`, which runs after the open's lock and
/// before anything is written: `Corrupted` from
/// `UnrepairedDatabaseHeader::from_bytes` (page size, region counts, the slot
/// format byte) and `finalize` (the file length against the layout, the
/// primary slot's checksum), `UpgradeRequired` from
/// `TransactionHeader::from_bytes`. The header is written back only after
/// `finalize` returns. On a clean store, the page-order check that refuses a
/// slot naming too large a root page (`TransactionalMemory::get_page`) runs in
/// the first tree read, before `begin_writable` writes. A `Corrupted` from a
/// tree walk during a repair can follow a write, which is why
/// [`Cleared::after_failed_open`] also looks at the file.
fn header_refusal(error: &redb::DatabaseError) -> Option<(RefusedKind, String)> {
    match error {
        redb::DatabaseError::Storage(redb::StorageError::Corrupted(why)) => Some((
            RefusedKind::Damaged,
            format!("redb refused it as damaged ({why}). {DAMAGED_WAY_OUT}"),
        )),
        redb::DatabaseError::UpgradeRequired(format) => Some((
            RefusedKind::Other,
            format!(
                "it is in redb file format {format}, which redb would upgrade by writing to it. \
                 Start the build that wrote it, or restore a backup (see operations.md, \"Rolling \
                 back, and kimmy.format\")"
            ),
        )),
        _ => None,
    }
}

/// What a start is told when another process has the store open.
pub(crate) fn in_use(database: &Path) -> StorageError {
    StorageError::StoreInUse(format!(
        "{} is open in another process, so this one does not open it and nothing in it was \
         changed",
        database.display()
    ))
}

fn refused(database: &Path, kind: RefusedKind, why: String) -> StorageError {
    StorageError::RefusedStore {
        kind,
        why: format!(
            "{} is not opened by this build, and nothing in it was changed: {why}",
            database.display()
        ),
    }
}

impl Cleared {
    /// What a failed read-write open returns, and whether the sidecar written
    /// before it is put back.
    ///
    /// The sidecar goes on disk before redb's open on purpose: if redb writes
    /// to the store and the process dies, an older build must refuse it. So it
    /// is put back only when redb wrote nothing: a refusal at the header
    /// ([`header_refusal`]), with the header and the length still what the
    /// check read. Any other failure keeps it.
    pub(crate) fn after_failed_open(
        &self,
        database: &Path,
        error: redb::DatabaseError,
        sidecar_written: bool,
    ) -> StorageError {
        let Some((kind, why)) = header_refusal(&error) else { return error.into() };
        self.refuse_unwritten(database, kind, why, sidecar_written).unwrap_or_else(|| error.into())
    }

    /// What a read-write open that panicked in redb returns, by the same rule
    /// as [`Self::after_failed_open`]. In redb 4.3 the panics a damaged slot
    /// causes come from `Database::get_allocator_state_table` (`db.rs:1643`),
    /// which reads, after `TransactionalMemory::new` (`db.rs:1631`), which
    /// writes the header back only for a store that needs recovery, and before
    /// `begin_writable` (`db.rs:1672`), the first write on a clean store. So a
    /// clean store is unwritten; one that needed recovery may not be, and the
    /// file says which.
    pub(crate) fn after_panicked_open(
        &self,
        database: &Path,
        panic: &(dyn std::any::Any + Send),
        sidecar_written: bool,
    ) -> StorageError {
        let why = redb_panicked(panic);
        self.refuse_unwritten(database, RefusedKind::Damaged, why.clone(), sidecar_written)
            .unwrap_or_else(|| StorageError::Database(format!("{}: {why}", database.display())))
    }

    /// The refusal of a store redb wrote nothing to, with the sidecar written
    /// before its open put back; `None` if the store is no longer as the check
    /// read it, and the sidecar stays.
    ///
    /// redb's failed open has closed its backend, and with it the store's
    /// lock, so the lock is taken again for the look at the file and the
    /// put-back, and let go after. If it cannot be, another process has the
    /// store, this build's sidecar stays, which is the safe direction, and the
    /// store is refused as damaged all the same.
    fn refuse_unwritten(
        &self,
        database: &Path,
        kind: RefusedKind,
        why: String,
        sidecar_written: bool,
    ) -> Option<StorageError> {
        if !sidecar_written {
            return self.store_unchanged(database).then(|| refused(database, kind, why));
        }
        #[cfg(test)]
        crate::store_lock::test_hooks::before_put_back(database);
        // Unlocked, the file cannot be looked at for what redb wrote, so this
        // refusal claims nothing about it, unlike [`refused`].
        let Some(relocked) = crate::store_lock::StoreLock::relock(database) else {
            return Some(StorageError::RefusedStore {
                kind,
                why: format!(
                    "{} is not opened by this build: {why}. It could not be locked again to check \
                     it, so {} keeps this build's",
                    database.display(),
                    sidecar_path(database).display()
                ),
            });
        };
        if !self.store_unchanged(database) {
            return None;
        }
        {
            let path = sidecar_path(database);
            let put_back = match &self.sidecar {
                Some(bytes) => write_sidecar_bytes(database, bytes, self.sidecar_modified),
                None => std::fs::remove_file(&path).map_err(Into::into),
            };
            if let Err(e) = put_back {
                drop(relocked);
                return Some(StorageError::RefusedStore {
                    kind,
                    why: format!(
                        "{} is not opened by this build: {why}. Nothing in it was written, but \
                         the sidecar written before redb's open could not be put back ({e}); \
                         restore {} from the backup",
                        database.display(),
                        path.display()
                    ),
                });
            }
        }
        drop(relocked);
        Some(refused(database, kind, why))
    }

    /// Whether the check found no store, or an empty file: the read-write open
    /// would lay a new one out.
    pub(crate) fn fresh(&self) -> bool {
        matches!(self.prior, Prior::Fresh)
    }

    /// Whether the database's header and length are still what the check read.
    fn store_unchanged(&self, database: &Path) -> bool {
        let Some(checked) = &self.header else { return false };
        let Ok(mut file) = std::fs::File::open(database) else { return false };
        let len = file.metadata().map(|m| m.len()).ok();
        len == Some(self.len) && read_header(&mut file).ok().as_ref() == Some(checked)
    }

    /// Read the header and the sidecar again through the locked handle, and
    /// refuse if either changed since the check: another process got there in
    /// between.
    pub(crate) fn confirm_under_lock(&self, database: &Path, locked: &std::fs::File) -> Result<()> {
        let mut file = locked.try_clone()?;
        let len = file.metadata()?.len();
        let header = if self.header.is_some() {
            Some(read_header(&mut file)?)
        } else if len == 0 {
            None
        } else {
            return Err(refused(
                database,
                RefusedKind::Other,
                "it was created while it was being checked".into(),
            ));
        };
        let sidecar = match std::fs::read(sidecar_path(database)) {
            Ok(bytes) => Some(bytes),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(e.into()),
        };
        let sidecar_matters = !matches!(self.prior, Prior::Fresh);
        if header != self.header || (sidecar_matters && sidecar != self.sidecar) {
            return Err(refused(
                database,
                RefusedKind::Other,
                "it changed while it was being checked".into(),
            ));
        }
        // The same header, against the file's length now.
        if let Some(header) = &header {
            check_roots(database, header, len)?;
        }
        Ok(())
    }

    /// What to write before the read-write open, if anything: the schema is
    /// never raised here, only the redb fields brought to this build's; and a
    /// dirty store with no sidecar gets one only after it has opened.
    pub(crate) fn sidecar_before_open(&self) -> Option<Sidecar> {
        let schema = match &self.prior {
            // Nothing is protected yet, and a sidecar lying beside no database
            // is overwritten: the migration raises the schema from here.
            Prior::Fresh => return Some(self.stamp(0)),
            Prior::DirtyNoSidecar => return None,
            Prior::Sidecar(sidecar) => sidecar.schema,
            Prior::CleanNoSidecar { schema } => schema.unwrap_or(0),
        };
        // **`written_by` keeps the prior value** until the open's first commit has landed
        // (`reconcile_after_open` names this build): it is the evidence the tombstone
        // horizon's reset is decided from, and a kill between this write and that commit
        // must leave it for the next start. A store with no prior sidecar is written as
        // `unknown`, which no build is, so the next start also resets.
        let mut wanted = self.stamp(schema);
        wanted.written_by = match &self.prior {
            Prior::Sidecar(sidecar) => sidecar.written_by.clone(),
            _ => UNKNOWN_BUILD.to_string(),
        };
        match &self.prior {
            Prior::Sidecar(sidecar) if *sidecar == wanted => None,
            _ => Some(wanted),
        }
    }

    /// Whether the tombstone horizon this store carries cannot be trusted: it was last
    /// written by another build (whose retention passes may have collected tombstones
    /// without raising it), or by none that left a sidecar. Decided from the **prior**
    /// sidecar, read before the open overwrites it (design 13.1).
    pub(crate) fn horizon_is_untrusted(&self) -> bool {
        match &self.prior {
            // Another build's evidence, or a build whose retention passes do not raise the key
            // whatever it calls itself: the 0.49 line writes the same `written_by` as a
            // development build of the next release until the version is bumped, and a store
            // that line collected from would otherwise read as this build's own.
            Prior::Sidecar(sidecar) => {
                sidecar.written_by != self.build.written_by
                    || !keeps_the_tombstone_horizon(&sidecar.written_by)
            }
            Prior::Fresh | Prior::CleanNoSidecar { .. } | Prior::DirtyNoSidecar => true,
        }
    }

    fn stamp(&self, schema: u8) -> Sidecar {
        Sidecar {
            schema,
            redb_version: format!("{}.{}", self.build.redb.0, self.build.redb.1),
            redb_file_format: self.build.file_format,
            written_by: self.build.written_by.clone(),
        }
    }
}

/// Whether a build that wrote a store (its `written_by`, the workspace version) maintains the
/// collected-through horizon: 0.50 and later do, the 0.49 line and everything before it does
/// not, and a string that is not a version is not trusted. The pre-release suffix is ignored:
/// `0.50.0-dev` is a build of the release that introduced the key.
pub(crate) fn keeps_the_tombstone_horizon(written_by: &str) -> bool {
    let core = written_by.split(['-', '+']).next().unwrap_or(written_by);
    let mut parts = core.split('.').map(str::parse::<u64>);
    match (parts.next(), parts.next()) {
        (Some(Ok(major)), Some(Ok(minor))) => (major, minor) >= (0, 50),
        _ => false,
    }
}

/// Write the sidecar atomically: a temporary file, synced, renamed, and the
/// directory synced.
pub(crate) fn write_sidecar(database: &Path, sidecar: &Sidecar) -> Result<()> {
    let body = toml::to_string(sidecar)
        .map_err(|e| StorageError::Database(format!("encoding the store's sidecar: {e}")))?;
    write_sidecar_bytes(database, body.as_bytes(), None)
}

/// [`write_sidecar`], of bytes already encoded: the same temporary, sync and
/// rename, and the modification time `modified` if one is given.
fn write_sidecar_bytes(
    database: &Path,
    body: &[u8],
    modified: Option<std::time::SystemTime>,
) -> Result<()> {
    use std::io::Write;
    let path = sidecar_path(database);
    // Named for the sidecar and this process: no other file's temporary, and
    // no concurrent writer, shares it.
    let temp = temporary(&path);
    {
        let mut file = std::fs::File::create(&temp)?;
        file.write_all(body)?;
        if let Some(modified) = modified {
            file.set_modified(modified)?;
        }
        file.sync_all()?;
    }
    std::fs::rename(&temp, &path)?;
    if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
        std::fs::File::open(dir)?.sync_all()?;
    }
    Ok(())
}

fn temporary(sidecar: &Path) -> PathBuf {
    let name = sidecar.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    sidecar.with_file_name(format!("{name}.tmp.{}", std::process::id()))
}

/// Remove the temporary files a writer that is gone left behind. A temporary
/// whose process is still running is kept: a second start on a live data
/// directory must not delete the live node's file between its create and its
/// rename.
///
/// In a container, every run is pid 1, so a temporary an earlier run left as
/// `.tmp.1` reads as this process's and is kept. That is harmless: nothing
/// reads a temporary, and this process's own next write uses the same name,
/// truncating it and renaming it over the sidecar.
fn remove_stale_temporaries(sidecar: &Path) {
    let (Some(dir), Some(name)) = (sidecar.parent(), sidecar.file_name()) else { return };
    let prefix = format!("{}.tmp.", name.to_string_lossy());
    let dir = if dir.as_os_str().is_empty() { Path::new(".") } else { dir };
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries.flatten() {
            let file_name = entry.file_name();
            let Some(pid) = file_name.to_string_lossy().strip_prefix(&prefix).map(str::to_owned)
            else {
                continue;
            };
            if !pid.parse().is_ok_and(process_is_running) {
                let _ = std::fs::remove_file(entry.path());
            }
        }
    }
}

/// Whether a process with this id exists. One that exists but belongs to
/// another user counts: its file is not ours to judge. Public for the
/// lifecycle marker's temporaries, which follow the same rule.
#[cfg(unix)]
pub fn process_is_running(pid: i32) -> bool {
    if pid <= 0 {
        return false;
    }
    // SAFETY: signal 0 sends nothing; it only asks whether `pid` exists.
    let rc = unsafe { libc::kill(pid, 0) };
    rc == 0 || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

/// Where the question cannot be asked, every writer is taken as running, so
/// a temporary is left rather than deleted under a live writer.
#[cfg(not(unix))]
pub fn process_is_running(_pid: i32) -> bool {
    true
}

/// The sidecar this build writes for a store holding `schema`.
pub(crate) fn stamp(schema: u8, build: &BuildVersions) -> Sidecar {
    Sidecar {
        schema,
        redb_version: format!("{}.{}", build.redb.0, build.redb.1),
        redb_file_format: build.file_format,
        written_by: build.written_by.clone(),
    }
}

/// Read the sidecar, if there is one and it parses.
pub(crate) fn read_sidecar(database: &Path) -> Option<Sidecar> {
    let bytes = std::fs::read(sidecar_path(database)).ok()?;
    parse_sidecar(&sidecar_path(database), &bytes).ok()
}

/// Raise the sidecar's schema to `schema`, never lowering it: `migrate` calls
/// this immediately before the first write of a migration, so an older build
/// refuses a store whose migration has begun (ADR-190).
///
/// **`written_by` keeps the value it had**, as [`Cleared::sidecar_before_open`]
/// keeps it, and is `unknown` where there was no sidecar: the raise comes before
/// the open's first commit, and the tombstone horizon's reset is decided from it
/// at the next start if a stop falls between the two. [`reconcile_after_open`]
/// names this build once the open is done.
pub(crate) fn raise_schema(database: &Path, schema: u8, build: &BuildVersions) -> Result<()> {
    let current = read_sidecar(database);
    if current.as_ref().is_some_and(|s| s.schema >= schema) {
        return Ok(());
    }
    info!(schema, path = %sidecar_path(database).display(), "the store's sidecar records the migration");
    write_sidecar(
        database,
        &Sidecar {
            schema,
            redb_version: format!("{}.{}", build.redb.0, build.redb.1),
            redb_file_format: build.file_format,
            written_by: current.map_or_else(|| UNKNOWN_BUILD.to_string(), |s| s.written_by),
        },
    )
}

/// After a successful open and migration: the sidecar agrees with META, never
/// lower, and names this build's redb. Best effort after the open has
/// succeeded: a sidecar that cannot be written is a warning, and the next start
/// reads the store through the fallback.
pub(crate) fn reconcile_after_open(
    database: &Path,
    meta_schema: Option<u8>,
    build: &BuildVersions,
) {
    let current = read_sidecar(database);
    let schema = current.as_ref().map_or(0, |s| s.schema).max(meta_schema.unwrap_or(0));
    let wanted = Sidecar {
        schema,
        redb_version: format!("{}.{}", build.redb.0, build.redb.1),
        redb_file_format: build.file_format,
        written_by: build.written_by.clone(),
    };
    if current.as_ref() == Some(&wanted) {
        return;
    }
    if let Err(e) = write_sidecar(database, &wanted) {
        warn!(error = %e, path = %sidecar_path(database).display(), "could not write the store's sidecar");
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::Engine;

    fn a_store() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        {
            let engine = Engine::open(&path).unwrap();
            let c = engine.create_collection("shop", "orders").unwrap();
            engine.insert(&c, bson::doc! { "_id": 1 }).unwrap();
        }
        (dir, path)
    }

    /// The store and its sidecar, byte for byte.
    fn snapshot(path: &Path) -> (Vec<u8>, Option<Vec<u8>>) {
        (std::fs::read(path).unwrap(), std::fs::read(sidecar_path(path)).ok())
    }

    fn assert_refused_untouched(path: &Path, build: &BuildVersions, what: &str) {
        let before = snapshot(path);
        match Engine::open_as(path, None, build) {
            Err(StorageError::RefusedStore { why, .. }) => {
                assert!(
                    why.contains("nothing in it was changed") || why.contains("unreadable"),
                    "{what}: {why}"
                )
            }
            Err(other) => panic!("{what}: refused with the wrong error: {other}"),
            Ok(_) => panic!("{what}: opened a store it must refuse"),
        }
        assert!(snapshot(path) == before, "{what}: the store or its sidecar changed");
    }

    fn with_sidecar(path: &Path, edit: impl FnOnce(&mut Sidecar)) {
        let mut sidecar = read_sidecar(path).expect("a sidecar");
        edit(&mut sidecar);
        write_sidecar(path, &sidecar).unwrap();
    }

    /// A copy of a store taken while it is open: a file that needs repair. The
    /// control is that this build does repair it.
    fn a_dirty_copy() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let live = dir.path().join("live.redb");
        let copy = dir.path().join("kimmy.redb");
        let engine = Engine::open(&live).unwrap();
        let c = engine.create_collection("shop", "orders").unwrap();
        engine.insert(&c, bson::doc! { "_id": 1 }).unwrap();
        // So that both of the file's commits are of this run, and the commit log goes on from either.
        assert!(engine.checkpoint().unwrap());
        crate::faults::copy_a_live_store(&live, &copy);
        drop(engine);
        (dir, copy)
    }

    fn older() -> BuildVersions {
        BuildVersions { schema: crate::migrate::SCHEMA_VERSION - 1, ..BuildVersions::ours() }
    }

    #[test]
    fn an_open_store_has_a_sidecar_naming_this_build() {
        let (_dir, path) = a_store();
        let sidecar = read_sidecar(&path).expect("written on open");
        assert_eq!(sidecar.schema, crate::migrate::SCHEMA_VERSION);
        assert_eq!(major_minor(&sidecar.redb_version), Some(REDB_MAJOR_MINOR));
        assert_eq!(sidecar.redb_file_format, REDB_FILE_FORMAT);
    }

    #[test]
    fn a_newer_schema_in_the_sidecar_is_refused_untouched_clean_and_dirty() {
        let (_dir, path) = a_store();
        with_sidecar(&path, |s| s.schema += 1);
        assert_refused_untouched(&path, &BuildVersions::ours(), "clean");

        let (_d, dirty) = a_dirty_copy();
        with_sidecar(&dirty, |s| s.schema += 1);
        assert_refused_untouched(&dirty, &BuildVersions::ours(), "dirty");
    }

    #[test]
    fn the_dirty_fixture_is_one_this_build_repairs() {
        let (_d, dirty) = a_dirty_copy();
        assert!(
            matches!(
                redb::Builder::new().open_read_only(&dirty),
                Err(redb::DatabaseError::RepairAborted)
            ),
            "the fixture is a file redb must repair"
        );
        let before = std::fs::read(&dirty).unwrap();
        drop(Engine::open(&dirty).unwrap());
        assert_ne!(std::fs::read(&dirty).unwrap(), before, "the open wrote: it repaired");
        assert!(redb::Builder::new().open_read_only(&dirty).is_ok(), "and it is clean after");
    }

    /// A dirty store with no sidecar cannot be read before redb repairs it, so
    /// the check lets it through (the gap ADR-190 documents). If META then
    /// says a newer redb wrote it, the open stops before the ensure-tables
    /// commit, and META keeps saying so: the next start refuses it read-only.
    #[test]
    fn a_dirty_store_a_newer_redb_wrote_with_no_sidecar_stops_and_keeps_the_evidence() {
        let (dir, live) = a_store();
        std::fs::remove_file(sidecar_path(&live)).unwrap();
        let newer = format!("{}.{}", REDB_MAJOR_MINOR.0, REDB_MAJOR_MINOR.1 + 1);
        let copy = dir.path().join("copy.redb");
        {
            let db = redb::Database::create(&live).unwrap();
            let txn = db.begin_write().unwrap();
            txn.open_table(tables::META)
                .unwrap()
                .insert(META_REDB_VERSION, newer.as_bytes())
                .unwrap();
            txn.commit().unwrap();
            std::fs::copy(&live, &copy).unwrap();
        }
        assert!(matches!(
            redb::Builder::new().open_read_only(&copy),
            Err(redb::DatabaseError::RepairAborted)
        ));
        match Engine::open(&copy) {
            Err(StorageError::RefusedStore { why, .. }) => assert!(why.contains(&newer), "{why}"),
            Err(other) => panic!("refused with the wrong error: {other}"),
            Ok(_) => panic!("opened a store a newer redb wrote"),
        }
        assert!(!sidecar_path(&copy).exists(), "no sidecar claims this build wrote it");
        {
            let db = redb::Builder::new().open_read_only(&copy).unwrap();
            let txn = db.begin_read().unwrap();
            let meta = txn.open_table(tables::META).unwrap();
            let recorded = meta.get(META_REDB_VERSION).unwrap().unwrap().value().to_vec();
            assert_eq!(recorded, newer.as_bytes(), "META still names the newer redb");
        }
        assert_refused_untouched(&copy, &BuildVersions::ours(), "the next start");
    }

    /// An older redb major.minor than this build's (stepping down to the
    /// previous major when this build sits on `.0`).
    fn older_redb_minor() -> (u64, u64) {
        if REDB_MAJOR_MINOR.1 > 0 {
            (REDB_MAJOR_MINOR.0, REDB_MAJOR_MINOR.1 - 1)
        } else {
            (REDB_MAJOR_MINOR.0 - 1, 9)
        }
    }

    fn older_redb_string() -> String {
        let (major, minor) = older_redb_minor();
        format!("{major}.{minor}")
    }

    /// The mirror of the newer-redb tests: this build's redb does not open a
    /// store another minor wrote, in either direction (the 0.54.0 move from
    /// redb 4.3 to 4.4 is a wipe release). Refused by name, before anything is
    /// written, with the way out.
    #[test]
    fn an_older_redb_minor_in_the_sidecar_is_refused_untouched_with_the_way_out() {
        let (_dir, path) = a_store();
        let older = older_redb_string();
        with_sidecar(&path, |s| s.redb_version = older.clone());
        assert_refused_untouched(&path, &BuildVersions::ours(), "redb minor");
        match Engine::open(&path) {
            Err(StorageError::RefusedStore { kind, why }) => {
                assert_eq!(kind, RefusedKind::Older, "{why}");
                assert!(why.contains(&format!("redb {older}")), "{why}");
                assert!(why.contains("stop every member, wipe this data directory"), "{why}");
            }
            other => panic!("not refused as older: {:?}", other.err()),
        }
        // An older major is the same boundary.
        let (_dir, path) = a_store();
        with_sidecar(&path, |s| s.redb_version = format!("{}.{}", REDB_MAJOR_MINOR.0 - 1, 9));
        assert_refused_untouched(&path, &BuildVersions::ours(), "redb major");
    }

    /// With no sidecar, an older redb recorded in META is refused on a clean
    /// store, and so is a schema with no redb recorded at all (this build
    /// records it on every open): damaged, never stamped.
    #[test]
    fn with_no_sidecar_an_older_or_missing_redb_in_meta_is_refused_untouched() {
        let older = older_redb_string();
        for (what, edit) in [
            ("older redb", Some(older.as_bytes().to_vec())),
            ("unreadable redb", Some(b"four".to_vec())),
            ("no redb", None),
        ] {
            let (_dir, path) = a_store();
            std::fs::remove_file(sidecar_path(&path)).unwrap();
            {
                let db = redb::Database::create(&path).unwrap();
                let txn = db.begin_write().unwrap();
                {
                    let mut meta = txn.open_table(tables::META).unwrap();
                    match &edit {
                        Some(value) => {
                            meta.insert(META_REDB_VERSION, value.as_slice()).unwrap();
                        }
                        None => {
                            meta.remove(META_REDB_VERSION).unwrap();
                        }
                    }
                }
                txn.commit().unwrap();
            }
            assert_refused_untouched(&path, &BuildVersions::ours(), what);
        }
    }

    /// A dirty store with no sidecar that an older redb wrote: the open stops
    /// before the ensure-tables commit, and META is not restamped as this
    /// build's, so the next start still refuses it.
    #[test]
    fn a_dirty_store_an_older_redb_wrote_with_no_sidecar_stops_and_is_not_restamped() {
        let (dir, live) = a_store();
        std::fs::remove_file(sidecar_path(&live)).unwrap();
        let older = older_redb_string();
        let copy = dir.path().join("copy.redb");
        {
            let db = redb::Database::create(&live).unwrap();
            let txn = db.begin_write().unwrap();
            txn.open_table(tables::META)
                .unwrap()
                .insert(META_REDB_VERSION, older.as_bytes())
                .unwrap();
            txn.commit().unwrap();
            std::fs::copy(&live, &copy).unwrap();
        }
        assert!(matches!(
            redb::Builder::new().open_read_only(&copy),
            Err(redb::DatabaseError::RepairAborted)
        ));
        match Engine::open(&copy) {
            Err(StorageError::RefusedStore { kind, why }) => {
                assert_eq!(kind, RefusedKind::Older, "{why}");
                assert!(why.contains(&older) && why.contains("stop every member"), "{why}");
            }
            other => panic!("not refused as older: {:?}", other.err()),
        }
        assert!(!sidecar_path(&copy).exists(), "no sidecar claims this build wrote it");
        {
            let db = redb::Builder::new().open_read_only(&copy).unwrap();
            let txn = db.begin_read().unwrap();
            let meta = txn.open_table(tables::META).unwrap();
            let recorded = meta.get(META_REDB_VERSION).unwrap().unwrap().value().to_vec();
            assert_eq!(recorded, older.as_bytes(), "META still names the older redb");
        }
        assert_refused_untouched(&copy, &BuildVersions::ours(), "the next start");
    }

    /// The check before the ensure-tables commit reads META alone: another
    /// minor recorded, either way, a record that is not major.minor, and a
    /// schema with no redb recorded are each refused there, by name, with
    /// nothing written; this build's minor, and a patch of it, pass.
    #[test]
    fn the_check_before_the_ensure_tables_commit_refuses_another_redb_minor_either_way() {
        let build = BuildVersions::ours();
        let record = |db: &redb::Database, value: Option<&str>| {
            let txn = db.begin_write().unwrap();
            {
                let mut meta = txn.open_table(tables::META).unwrap();
                match value {
                    Some(v) => {
                        meta.insert(META_REDB_VERSION, v.as_bytes()).unwrap();
                    }
                    None => {
                        meta.remove(META_REDB_VERSION).unwrap();
                    }
                }
            }
            txn.commit().unwrap();
        };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let db = redb::Database::create(&path).unwrap();
        // A schema is recorded, as in every store this build wrote.
        let txn = db.begin_write().unwrap();
        txn.open_table(tables::META)
            .unwrap()
            .insert(tables::META_FORMAT_VERSION, [crate::migrate::SCHEMA_VERSION].as_slice())
            .unwrap();
        txn.commit().unwrap();
        let (major, minor) = REDB_MAJOR_MINOR;
        let check = |db: &redb::Database| crate::migrate::refuse_other_schema(db, &path, &build);

        record(&db, None);
        assert!(
            matches!(
                check(&db),
                Err(StorageError::RefusedStore { kind: RefusedKind::Damaged, .. })
            ),
            "a schema and no redb version"
        );
        record(&db, Some("four"));
        assert!(matches!(
            check(&db),
            Err(StorageError::RefusedStore { kind: RefusedKind::Damaged, .. })
        ));
        record(&db, Some(&older_redb_string()));
        match check(&db) {
            Err(StorageError::RefusedStore { kind: RefusedKind::Older, why }) => {
                assert!(why.contains("stop every member"), "{why}")
            }
            other => panic!("older minor: {other:?}"),
        }
        record(&db, Some(&format!("{major}.{}", minor + 1)));
        assert!(matches!(
            check(&db),
            Err(StorageError::RefusedStore { kind: RefusedKind::Newer, .. })
        ));
        record(&db, Some(&format!("{major}.{minor}.7")));
        check(&db).expect("a patch is not a boundary");
        record(&db, Some(&format!("{major}.{minor}")));
        check(&db).expect("this build's minor");
    }

    /// `record_redb_version` stamps a store that records none and leaves one
    /// that records this build's alone; it never rewrites another minor, which
    /// used to turn an older store into one this build wrote.
    #[test]
    fn recording_the_redb_version_never_restamps_another_minor() {
        let build = BuildVersions::ours();
        let ours = format!("{}.{}", build.redb.0, build.redb.1);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let db = redb::Database::create(&path).unwrap();
        // None recorded: stamped.
        crate::migrate::record_redb_version(&db, &build, &path).unwrap();
        let recorded = |db: &redb::Database| {
            let txn = db.begin_read().unwrap();
            let meta = txn.open_table(tables::META).unwrap();
            let value = meta.get(META_REDB_VERSION).unwrap().unwrap().value().to_vec();
            String::from_utf8(value).unwrap()
        };
        assert_eq!(recorded(&db), ours);
        // This build's: untouched. A patch is not a boundary, and is not rewritten.
        crate::migrate::record_redb_version(&db, &build, &path).unwrap();
        for other in [older_redb_string(), format!("{}.{}", build.redb.0, build.redb.1 + 1)] {
            let txn = db.begin_write().unwrap();
            txn.open_table(tables::META)
                .unwrap()
                .insert(META_REDB_VERSION, other.as_bytes())
                .unwrap();
            txn.commit().unwrap();
            let err = crate::migrate::record_redb_version(&db, &build, &path).unwrap_err();
            assert!(matches!(err, StorageError::RefusedStore { .. }), "{other}: {err}");
            assert_eq!(recorded(&db), other, "not restamped");
        }
    }

    /// Remove the schema from META: the state of a first open stopped after the
    /// ensure-tables commit and before the schema's.
    fn without_a_schema(path: &Path) {
        let db = redb::Database::create(path).unwrap();
        let txn = db.begin_write().unwrap();
        txn.open_table(tables::META).unwrap().remove(tables::META_FORMAT_VERSION).unwrap();
        txn.commit().unwrap();
    }

    /// **A store this build wrote always opens.** The first open commits in
    /// order the tables (with the redb version), the schema in the sidecar, then
    /// the schema in META. A stop after any of them leaves a store the next start
    /// opens and finishes: it used to be refused as written by "storage schema 0",
    /// and, between the schema and the redb version, as damaged.
    #[test]
    fn a_first_open_stopped_after_any_of_its_commits_leaves_a_store_that_opens() {
        // After the tables: no schema in META, the sidecar still at schema 0.
        // After the sidecar's schema: no schema in META, the sidecar at the current schema.
        // And with no sidecar at all, for a store copied without it.
        for (what, sidecar_schema) in [
            ("tables only", Some(0u8)),
            ("sidecar raised", Some(crate::migrate::SCHEMA_VERSION)),
            ("no sidecar", None),
        ] {
            let (_dir, path) = a_store();
            without_a_schema(&path);
            match sidecar_schema {
                Some(schema) => with_sidecar(&path, |s| s.schema = schema),
                None => std::fs::remove_file(sidecar_path(&path)).unwrap(),
            }
            let engine = Engine::open(&path).unwrap_or_else(|e| panic!("{what}: {e}"));
            drop(engine);
            let sidecar = read_sidecar(&path).expect("a sidecar after the open");
            assert_eq!(sidecar.schema, crate::migrate::SCHEMA_VERSION, "{what}");
            let db = redb::Builder::new().open_read_only(&path).unwrap();
            let txn = db.begin_read().unwrap();
            let meta = txn.open_table(tables::META).unwrap();
            assert!(meta.get(tables::META_FORMAT_VERSION).unwrap().is_some(), "{what}: a schema");
            assert!(meta.get(META_REDB_VERSION).unwrap().is_some(), "{what}: a redb version");
        }
    }

    /// The first open of a fresh store, stopped as a kill would after each of its
    /// commits. Every stop leaves a store the next start opens and finishes, and
    /// none leaves a schema without the redb that wrote it (which is refused as
    /// damaged): the redb version is recorded in the first commit, ahead of the
    /// schema.
    #[test]
    fn a_fresh_open_stopped_after_a_commit_leaves_a_store_that_opens() {
        for stage in ["tables", "schema"] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("kimmy.redb");
            crate::hold_meter::test_hooks::STOP_OPEN_AFTER.with(|s| s.set(Some(stage)));
            let stopped = Engine::open(&path);
            crate::hold_meter::test_hooks::STOP_OPEN_AFTER.with(|s| s.set(None));
            assert!(matches!(stopped, Err(StorageError::Database(_))), "{stage}: stopped");
            {
                let db = redb::Builder::new().open_read_only(&path).unwrap();
                let txn = db.begin_read().unwrap();
                let meta = txn.open_table(tables::META).unwrap();
                let recorded = meta.get(META_REDB_VERSION).unwrap().expect("redb recorded first");
                let recorded = std::str::from_utf8(recorded.value()).unwrap().to_string();
                assert_eq!(major_minor(&recorded), Some(REDB_MAJOR_MINOR), "{stage}");
                let schema = meta.get(tables::META_FORMAT_VERSION).unwrap().is_some();
                assert_eq!(schema, stage == "schema", "{stage}: the schema is the second commit");
            }
            crate::format::check_before_open(&path).unwrap_or_else(|e| panic!("{stage}: {e}"));
            Engine::open(&path).unwrap_or_else(|e| panic!("{stage}: the next start: {e}"));
            assert_eq!(
                read_sidecar(&path).unwrap().schema,
                crate::migrate::SCHEMA_VERSION,
                "{stage}"
            );
        }
    }

    /// A patch recorded in META is not a boundary at any point of the open: the
    /// check before the ensure-tables commit let it through, and the recorder
    /// refused it as older after the open had written.
    #[test]
    fn a_patch_recorded_in_meta_opens() {
        let (_dir, path) = a_store();
        std::fs::remove_file(sidecar_path(&path)).unwrap();
        {
            let db = redb::Database::create(&path).unwrap();
            let txn = db.begin_write().unwrap();
            let patched = format!("{}.{}.9", REDB_MAJOR_MINOR.0, REDB_MAJOR_MINOR.1);
            txn.open_table(tables::META)
                .unwrap()
                .insert(META_REDB_VERSION, patched.as_bytes())
                .unwrap();
            txn.commit().unwrap();
        }
        Engine::open(&path).expect("a recorded patch is not a boundary");
    }

    /// A sidecar at schema 0 is a first open's mark before any schema exists. Beside
    /// a store that records a schema it is refused before the open, so the files
    /// are as they were, and the message does not say there was no sidecar.
    #[test]
    fn a_schema_zero_sidecar_beside_a_store_with_a_schema_is_refused_untouched() {
        for (what, meta_schema) in [
            ("this build's schema", Some(crate::migrate::SCHEMA_VERSION)),
            ("an older schema", Some(crate::migrate::SCHEMA_VERSION - 1)),
            ("a newer schema", Some(crate::migrate::SCHEMA_VERSION + 1)),
        ] {
            let (_dir, path) = a_store();
            with_sidecar(&path, |s| s.schema = 0);
            if let Some(schema) = meta_schema {
                let db = redb::Database::create(&path).unwrap();
                let txn = db.begin_write().unwrap();
                txn.open_table(tables::META)
                    .unwrap()
                    .insert(tables::META_FORMAT_VERSION, [schema].as_slice())
                    .unwrap();
                txn.commit().unwrap();
            }
            assert_refused_untouched(&path, &BuildVersions::ours(), what);
            match Engine::open(&path) {
                Err(StorageError::RefusedStore { why, .. }) => {
                    // A newer schema is refused as newer, in the words of any newer store.
                    if meta_schema != Some(crate::migrate::SCHEMA_VERSION + 1) {
                        assert!(
                            why.contains("kimmy.format records no storage schema"),
                            "{what}: {why}"
                        );
                    }
                    assert!(!why.contains("left no kimmy.format"), "{what}: {why}");
                }
                other => panic!("{what}: not refused: {:?}", other.err()),
            }
        }
    }

    /// The whole message of an older minor, as operations.md quotes its way out.
    #[test]
    fn the_older_minor_message_is_the_one_the_documentation_quotes() {
        let (_dir, path) = a_store();
        let older = older_redb_string();
        with_sidecar(&path, |s| s.redb_version = older.clone());
        let written_by = read_sidecar(&path).unwrap().written_by;
        let expected = format!(
            "{} is not opened by this build, and nothing in it was changed: it was written by \
             {written_by} with redb {older} (this build: {}.{}). A redb minor is a format event, \
             so this build (redb {}.{}) does not open a store another minor wrote: stop every \
             member, wipe this data directory, start on an empty one and reseed.",
            path.display(),
            REDB_MAJOR_MINOR.0,
            REDB_MAJOR_MINOR.1,
            REDB_MAJOR_MINOR.0,
            REDB_MAJOR_MINOR.1,
        );
        match Engine::open(&path) {
            Err(StorageError::RefusedStore { why, .. }) => assert_eq!(why, expected),
            other => panic!("not refused: {:?}", other.err()),
        }
    }

    #[test]
    fn an_open_records_its_redb_in_meta() {
        let (_dir, path) = a_store();
        let db = redb::Builder::new().open_read_only(&path).unwrap();
        let txn = db.begin_read().unwrap();
        let meta = txn.open_table(tables::META).unwrap();
        let recorded = meta.get(META_REDB_VERSION).unwrap().expect("recorded on open");
        let recorded = std::str::from_utf8(recorded.value()).unwrap().to_string();
        assert_eq!(major_minor(&recorded), Some(REDB_MAJOR_MINOR));
    }

    /// With no sidecar, any read-only error other than "needs repair" refuses:
    /// here, an older file format that redb would upgrade by writing.
    #[test]
    fn with_no_sidecar_a_store_redb_would_upgrade_is_refused_untouched() {
        let (_dir, path) = a_store();
        std::fs::remove_file(sidecar_path(&path)).unwrap();
        let mut bytes = std::fs::read(&path).unwrap();
        for offset in SLOT_OFFSETS {
            bytes[offset] = REDB_FILE_FORMAT - 1;
        }
        std::fs::write(&path, &bytes).unwrap();
        assert!(matches!(
            redb::Builder::new().open_read_only(&path),
            Err(redb::DatabaseError::UpgradeRequired(_))
        ));
        assert_refused_untouched(&path, &BuildVersions::ours(), "an older format byte");
    }

    /// What the check read is read again under the lock: a sidecar or header
    /// that changed in between refuses the open, and nothing is written.
    #[test]
    fn a_store_that_changes_after_the_check_is_refused_under_the_lock() {
        for what in ["sidecar", "header"] {
            let (_dir, path) = a_store();
            let cleared = check_before_open(&path).unwrap();
            if what == "sidecar" {
                with_sidecar(&path, |s| s.schema = crate::migrate::SCHEMA_VERSION + 1);
            } else {
                let mut bytes = std::fs::read(&path).unwrap();
                for offset in SLOT_OFFSETS {
                    bytes[offset] = REDB_FILE_FORMAT + 1;
                }
                std::fs::write(&path, &bytes).unwrap();
            }
            let before = snapshot(&path);
            match Engine::open_cleared(&path, None, cleared) {
                Err(StorageError::RefusedStore { why, .. }) => {
                    assert!(why.contains("changed while it was being checked"), "{what}: {why}")
                }
                Err(other) => panic!("{what}: refused with the wrong error: {other}"),
                Ok(_) => panic!("{what}: opened a store that changed under the check"),
            }
            assert!(snapshot(&path) == before, "{what}: nothing is written");
        }
    }

    /// A backup of a newer schema is refused before the restore creates a file.
    #[test]
    fn a_restore_refuses_a_backup_of_a_newer_schema_before_writing() {
        let (_dir, path) = a_store();
        let engine = Engine::open(&path).unwrap();
        let mut backup = Vec::new();
        engine.backup_to(&mut backup, crate::WalkScope::Request).unwrap();
        drop(engine);
        let dir = tempfile::tempdir().unwrap();
        let restored = dir.path().join("kimmy.redb");
        match crate::backup::restore_with(&restored, &mut backup.as_slice(), &older()) {
            Err(StorageError::UnsupportedFormat { found, expected }) => {
                assert_eq!((found, expected), (crate::migrate::SCHEMA_VERSION, older().schema))
            }
            Err(other) => panic!("refused with the wrong error: {other}"),
            Ok(_) => panic!("restored a newer schema"),
        }
        assert!(!restored.exists(), "no file is created");
        assert!(!sidecar_path(&restored).exists());
    }

    /// A backup of an older schema is refused by name before the restore
    /// creates a file: the restoring build is one schema ahead of the backup.
    #[test]
    fn a_restore_refuses_a_backup_of_an_older_schema_before_writing() {
        let (_dir, path) = a_store();
        let engine = Engine::open(&path).unwrap();
        let mut backup = Vec::new();
        engine.backup_to(&mut backup, crate::WalkScope::Request).unwrap();
        drop(engine);
        let dir = tempfile::tempdir().unwrap();
        let restored = dir.path().join("kimmy.redb");
        let ahead = BuildVersions {
            schema: crate::migrate::SCHEMA_VERSION + 1,
            upgrades_from: crate::migrate::SCHEMA_VERSION + 1,
            ..BuildVersions::ours()
        };
        match crate::backup::restore_with(&restored, &mut backup.as_slice(), &ahead) {
            Err(StorageError::RefusedStore { kind: RefusedKind::Older, why }) => {
                assert!(
                    why.contains(&format!("schema {}", crate::migrate::SCHEMA_VERSION)),
                    "{why}"
                );
                assert!(why.contains(&crate::migrate::no_upgrade()), "{why}");
            }
            Err(other) => panic!("refused with the wrong error: {other}"),
            Ok(_) => panic!("restored an older schema"),
        }
        assert!(!restored.exists(), "no file is created");
        assert!(!sidecar_path(&restored).exists());
    }

    /// The whole refusal text of a store an older schema wrote, in each of the forms its writer is named in: the one text an operator reads
    /// (operations.md quotes its shape). Each is pinned whole, so a joining word cannot be doubled or dropped by a change to one half.
    fn older_refusal(path: &Path, what: &str, build: &BuildVersions) -> String {
        match Engine::open_as(path, None, build) {
            Err(StorageError::RefusedStore { kind: RefusedKind::Older, why }) => {
                assert!(!why.contains("with with"), "{what}: a doubled word in the refusal: {why}");
                why
            }
            Err(other) => panic!("{what}: refused with the wrong error: {other}"),
            Ok(_) => panic!("{what}: opened an older store"),
        }
    }

    #[test]
    fn the_refusal_of_an_older_store_with_no_sidecar_reads_whole() {
        let (_dir, path) = a_store();
        std::fs::remove_file(sidecar_path(&path)).unwrap();
        let schema = crate::migrate::SCHEMA_VERSION;
        let ahead = BuildVersions {
            schema: schema + 1,
            upgrades_from: schema + 1,
            ..BuildVersions::ours()
        };
        assert_eq!(
            older_refusal(&path, "no sidecar", &ahead),
            format!(
                "{} is not opened by this build, and nothing in it was changed: it was written by a build that left no kimmy.format, \
                 with storage schema {schema} (this build: {}). {}",
                path.display(),
                schema + 1,
                crate::migrate::no_upgrade()
            )
        );
    }

    #[test]
    fn the_refusal_of_an_older_store_with_a_schema_zero_sidecar_reads_whole() {
        let (_dir, path) = a_store();
        with_sidecar(&path, |s| s.schema = 0);
        let schema = crate::migrate::SCHEMA_VERSION;
        let ahead = BuildVersions {
            schema: schema + 1,
            upgrades_from: schema + 1,
            ..BuildVersions::ours()
        };
        assert_eq!(
            older_refusal(&path, "schema 0 sidecar", &ahead),
            format!(
                "{} is not opened by this build, and nothing in it was changed: its kimmy.format records no storage schema, \
                 and the store was written by a build with storage schema {schema} (this build: {}). {}",
                path.display(),
                schema + 1,
                crate::migrate::no_upgrade()
            )
        );
    }

    #[test]
    fn the_refusal_of_an_older_store_whose_sidecar_names_its_build_reads_whole() {
        let (_dir, path) = a_store();
        let schema = crate::migrate::SCHEMA_VERSION;
        with_sidecar(&path, |s| {
            s.schema = crate::migrate::UPGRADES_FROM - 2;
            s.written_by = "0.61.0".into();
        });
        assert_eq!(
            older_refusal(&path, "sidecar", &BuildVersions::ours()),
            format!(
                "{} is not opened by this build, and nothing in it was changed: it was written by 0.61.0 with storage schema {} \
                 (this build: {schema}). {}",
                path.display(),
                crate::migrate::UPGRADES_FROM - 2,
                crate::migrate::no_upgrade()
            )
        );
    }

    /// A closed store that holds a stage of `orders`: a collection whose name this build reserves (ADR-272).
    fn a_store_with_a_stage() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        {
            let engine = Engine::open(&path).unwrap();
            engine.create_collection("shop", "orders").unwrap();
            engine
                .create_stage(
                    "shop",
                    "orders.__stg.q1",
                    kimmy_core::MergePolicy::Document,
                    kimmy_core::Hlc::new(crate::physical_now_ms() + 60_000, 0),
                )
                .unwrap();
        }
        (dir, path)
    }

    /// What the refusal of an older store says of the collections it holds under reserved names.
    fn assert_it_lists_the_reserved_names(why: &str, what: &str) {
        assert!(
            why.contains(&crate::migrate::no_upgrade()),
            "{what}: the wipe advice stays: {why}"
        );
        assert!(why.contains("shop.orders.__stg.q1"), "{what}: the reserved name is listed: {why}");
        assert!(why.contains("0.61.0 has no rename"), "{what}: it says there is no rename: {why}");
        assert!(
            why.contains(
                "copy each collection to a new name and drop the original on 0.61.0 before you wipe"
            ),
            "{what}: it says what to do on 0.61.0: {why}"
        );
    }

    #[test]
    fn an_older_store_with_no_sidecar_is_refused_naming_the_collections_held_under_reserved_names()
    {
        let (_dir, path) = a_store_with_a_stage();
        std::fs::remove_file(sidecar_path(&path)).unwrap();
        let ahead = BuildVersions {
            schema: crate::migrate::SCHEMA_VERSION + 1,
            upgrades_from: crate::migrate::SCHEMA_VERSION + 1,
            ..BuildVersions::ours()
        };
        let before = snapshot(&path);
        let why = older_refusal(&path, "no sidecar", &ahead);
        assert_it_lists_the_reserved_names(&why, "no sidecar");
        assert!(snapshot(&path) == before, "the scan wrote nothing");
    }

    #[test]
    fn an_older_store_with_a_sidecar_is_refused_naming_the_collections_held_under_reserved_names() {
        let (_dir, path) = a_store_with_a_stage();
        with_sidecar(&path, |s| {
            s.schema = crate::migrate::UPGRADES_FROM - 2;
            s.written_by = "0.61.0".into();
        });
        let before = snapshot(&path);
        let why = older_refusal(&path, "sidecar", &BuildVersions::ours());
        assert_it_lists_the_reserved_names(&why, "sidecar");
        assert!(snapshot(&path) == before, "the scan wrote nothing");
    }

    #[test]
    fn a_store_of_this_schema_that_holds_a_stage_is_not_refused() {
        // A 0.62 store holds hidden collections of its own (a stage, a recreation): the names are reserved for them, and a store of this
        // schema is never scanned or refused for them.
        let (_dir, path) = a_store_with_a_stage();
        let engine = Engine::open(&path).expect("a store of this schema opens with its stage");
        assert!(engine.get_collection("shop", "orders.__stg.q1").is_ok(), "and holds it");
    }

    #[test]
    fn the_names_a_refusal_lists_are_capped_and_counted() {
        let names: Vec<String> = (0..25).map(|i| format!("shop.c{i:02}.__stg.x")).collect();
        let note = crate::migrate::no_upgrade_for(11, &names);
        assert!(note.contains("25 collection"), "it counts them all: {note}");
        assert!(
            note.contains("shop.c00.__stg.x") && note.contains("shop.c19.__stg.x"),
            "it lists the first twenty: {note}"
        );
        assert!(!note.contains("shop.c20.__stg.x"), "and stops there: {note}");
        assert!(note.contains("and 5 more"), "and says how many it left out: {note}");
        assert!(
            crate::migrate::no_upgrade_for(11, &[]) == crate::migrate::no_upgrade(),
            "a store with none is told what it always was"
        );
    }

    #[test]
    fn the_refusal_of_an_older_backup_reads_whole() {
        let (_dir, path) = a_store();
        let engine = Engine::open(&path).unwrap();
        let mut backup = Vec::new();
        engine.backup_to(&mut backup, crate::WalkScope::Request).unwrap();
        drop(engine);
        let dir = tempfile::tempdir().unwrap();
        let schema = crate::migrate::SCHEMA_VERSION;
        let ahead = BuildVersions {
            schema: schema + 1,
            upgrades_from: schema + 1,
            ..BuildVersions::ours()
        };
        match crate::backup::restore_with(
            &dir.path().join("kimmy.redb"),
            &mut backup.as_slice(),
            &ahead,
        ) {
            Err(StorageError::RefusedStore { kind: RefusedKind::Older, why }) => assert_eq!(
                why,
                format!(
                    "the backup was written under storage schema {schema} (this build: {}), and nothing was restored. {}",
                    schema + 1,
                    crate::migrate::no_upgrade()
                )
            ),
            Err(other) => panic!("refused with the wrong error: {other}"),
            Ok(_) => panic!("restored an older schema"),
        }
    }

    #[test]
    fn a_newer_redb_minor_or_file_format_in_the_sidecar_is_refused_untouched() {
        let (_dir, path) = a_store();
        with_sidecar(&path, |s| {
            s.redb_version = format!("{}.{}", REDB_MAJOR_MINOR.0, REDB_MAJOR_MINOR.1 + 1)
        });
        assert_refused_untouched(&path, &BuildVersions::ours(), "redb minor");
        let (_dir, path) = a_store();
        with_sidecar(&path, |s| s.redb_file_format = REDB_FILE_FORMAT + 1);
        assert_refused_untouched(&path, &BuildVersions::ours(), "file format");
    }

    #[test]
    fn a_newer_redb_patch_alone_is_not_a_boundary() {
        let (_dir, path) = a_store();
        with_sidecar(&path, |s| {
            s.redb_version = format!("{}.{}.99", REDB_MAJOR_MINOR.0, REDB_MAJOR_MINOR.1)
        });
        drop(Engine::open(&path).expect("a patch release is not a boundary"));
    }

    #[test]
    fn a_newer_format_byte_in_the_header_is_refused_before_redb_is_asked() {
        let (_dir, path) = a_store();
        std::fs::remove_file(sidecar_path(&path)).unwrap();
        let mut bytes = std::fs::read(&path).unwrap();
        for offset in SLOT_OFFSETS {
            bytes[offset] = REDB_FILE_FORMAT + 1;
        }
        std::fs::write(&path, &bytes).unwrap();
        assert_refused_untouched(&path, &BuildVersions::ours(), "header");
    }

    /// With no sidecar, the read-only open reads META: a newer schema, or a
    /// newer redb recorded there, is refused on a clean store.
    #[test]
    fn with_no_sidecar_a_newer_schema_or_redb_in_meta_is_refused_untouched() {
        for (key, value) in [
            (tables::META_FORMAT_VERSION, vec![crate::migrate::SCHEMA_VERSION + 1]),
            (
                META_REDB_VERSION,
                format!("{}.{}", REDB_MAJOR_MINOR.0, REDB_MAJOR_MINOR.1 + 1).into_bytes(),
            ),
        ] {
            let (_dir, path) = a_store();
            std::fs::remove_file(sidecar_path(&path)).unwrap();
            {
                let db = redb::Database::create(&path).unwrap();
                let txn = db.begin_write().unwrap();
                txn.open_table(tables::META).unwrap().insert(key, value.as_slice()).unwrap();
                txn.commit().unwrap();
            }
            assert_refused_untouched(&path, &BuildVersions::ours(), key);
        }
    }

    #[test]
    fn an_unreadable_sidecar_is_refused_untouched_and_an_unknown_field_is_not() {
        for (what, body) in [
            ("unparseable", "schema = ".to_string()),
            ("a missing field", "schema = 4\nredb_version = \"4.1\"\n".to_string()),
            ("a wrong type", "schema = \"four\"\nredb_version = \"4.1\"\nredb_file_format = 3\nwritten_by = \"x\"\n".to_string()),
            ("a bad version", "schema = 4\nredb_version = \"four\"\nredb_file_format = 3\nwritten_by = \"x\"\n".to_string()),
        ] {
            let (_dir, path) = a_store();
            std::fs::write(sidecar_path(&path), body).unwrap();
            assert_refused_untouched(&path, &BuildVersions::ours(), what);
        }
        let (_dir, path) = a_store();
        let mut body = std::fs::read_to_string(sidecar_path(&path)).unwrap();
        body.push_str("from_a_later_build = true\n");
        std::fs::write(sidecar_path(&path), body).unwrap();
        drop(
            Engine::open(&path)
                .expect("an unknown field is a later build's, not a reason to refuse"),
        );
    }

    #[test]
    fn a_dirty_store_with_no_sidecar_is_repaired_and_gains_one() {
        let (_d, dirty) = a_dirty_copy();
        std::fs::remove_file(sidecar_path(&dirty)).unwrap();
        drop(Engine::open(&dirty).expect("a store from before the sidecar opens as before"));
        assert_eq!(read_sidecar(&dirty).map(|s| s.schema), Some(crate::migrate::SCHEMA_VERSION));
    }

    #[test]
    fn an_older_build_refuses_this_builds_store_untouched() {
        let (_dir, path) = a_store();
        assert_refused_untouched(&path, &older(), "the rollback");
    }

    #[test]
    fn a_zero_length_file_is_fresh_and_a_short_one_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        std::fs::write(&path, b"").unwrap();
        drop(Engine::open(&path).expect("an empty file is a fresh store"));

        let short = dir.path().join("short.redb");
        std::fs::write(&short, vec![0u8; 100]).unwrap();
        assert_refused_untouched(&short, &BuildVersions::ours(), "short");
    }

    #[test]
    fn a_sidecar_with_no_database_is_overwritten_and_a_stale_temporary_is_removed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        std::fs::write(
            sidecar_path(&path),
            "schema = 99\nredb_version = \"99.0\"\nredb_file_format = 99\nwritten_by = \"x\"\n",
        )
        .unwrap();
        // No process has this id, so its writer is gone.
        let stale = dir.path().join(format!("kimmy.format.tmp.{}", i32::MAX));
        std::fs::write(&stale, "garbage").unwrap();
        drop(Engine::open(&path).expect("nothing to protect"));
        assert_eq!(read_sidecar(&path).map(|s| s.schema), Some(crate::migrate::SCHEMA_VERSION));
        assert!(!stale.exists(), "a stale temporary is removed");
    }

    /// A second start on a live data directory keeps the live writer's
    /// temporary: deleting it between its create and its rename would fail the
    /// live node's sidecar write.
    #[test]
    fn a_temporary_whose_writer_is_running_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let parent = std::os::unix::process::parent_id();
        let live = dir.path().join(format!("kimmy.format.tmp.{parent}"));
        std::fs::write(&live, "in flight").unwrap();
        remove_stale_temporaries(&sidecar_path(&path));
        assert!(live.exists(), "the running writer's temporary is kept");
    }

    /// A store another process holds is refused by the read before the lock,
    /// and nothing is written, the sidecar included.
    #[test]
    fn a_store_another_holder_has_open_is_refused_and_its_sidecar_untouched() {
        let _gate = lock_sensitive();
        let (_dir, path) = a_store();
        let holder = Engine::open(&path).unwrap();
        let sidecar = std::fs::read(sidecar_path(&path)).unwrap();
        assert!(matches!(
            Engine::open_as(&path, None, &older()),
            Err(StorageError::RefusedStore { .. }) | Err(StorageError::UnsupportedFormat { .. })
        ));
        assert!(
            matches!(Engine::open(&path), Err(StorageError::StoreInUse(_))),
            "and this build too, while it is held"
        );
        assert_eq!(std::fs::read(sidecar_path(&path)).unwrap(), sidecar);
        // With no sidecar, the read-only fallback is what meets the holder.
        std::fs::remove_file(sidecar_path(&path)).unwrap();
        assert!(matches!(Engine::open(&path), Err(StorageError::StoreInUse(_))));
        assert!(!sidecar_path(&path).exists(), "no sidecar is written for a held store");
        drop(holder);
    }

    #[test]
    fn the_redb_constants_are_what_this_build_is_on() {
        let lock =
            std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../Cargo.lock"))
                .unwrap();
        let version = lock
            .split("[[package]]")
            .find(|p| p.contains("name = \"redb\"\n"))
            .and_then(|p| p.lines().find_map(|l| l.strip_prefix("version = \"")))
            .map(|v| v.trim_end_matches('"').to_string())
            .expect("redb in Cargo.lock");
        assert_eq!(major_minor(&version), Some(REDB_MAJOR_MINOR), "Cargo.lock has redb {version}");

        let (_dir, path) = a_store();
        let header = read_header(&mut std::fs::File::open(&path).unwrap()).unwrap();
        assert!(
            SLOT_OFFSETS.iter().any(|&o| header[o] == REDB_FILE_FORMAT),
            "a store this build writes carries file format {REDB_FILE_FORMAT}"
        );
    }

    /// A backup is logical, so a restore regenerates the sidecar from the
    /// restoring build, and a build on an older redb opens what it restored.
    #[test]
    fn a_restore_regenerates_the_sidecar_for_the_build_that_restores() {
        let (_dir, path) = a_store();
        let engine = Engine::open(&path).unwrap();
        let mut backup = Vec::new();
        engine.backup_to(&mut backup, crate::WalkScope::Request).unwrap();
        drop(engine);

        let older_redb = BuildVersions { redb: older_redb_minor(), ..BuildVersions::ours() };
        let dir = tempfile::tempdir().unwrap();
        let restored = dir.path().join("kimmy.redb");
        crate::backup::restore_with(&restored, &mut backup.as_slice(), &older_redb).unwrap();
        let sidecar = read_sidecar(&restored).expect("regenerated");
        assert_eq!(major_minor(&sidecar.redb_version), Some(older_redb.redb));
        drop(Engine::open_as(&restored, None, &older_redb).expect("the restoring build opens it"));
    }

    // A damaged header, and the store's lock (redb 4.3).

    /// The damage the `redb_damage` example does to a real store, so a test
    /// round's fixture and these cannot diverge.
    mod damage {
        #![allow(dead_code)]
        include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/redb_damage/damage.rs"));
    }
    use damage::{GOD_BYTE, PRIMARY_BIT, RECOVERY_REQUIRED, TWO_PHASE_COMMIT};

    /// What redb 4.3 answers a clean store whose primary slot fails its
    /// checksum: a clean close commits with two-phase commit, and such a
    /// primary is never passed over for the secondary.
    const PRIMARY_CORRUPTED: &str = "Primary is corrupted despite 2-phase commit";
    /// What this build answers a primary slot naming a root page past the
    /// file's end, before redb reads it ([`check_roots`]).
    const ROOT_PAST_END: &str = "past the file's end";
    /// What this build answers a store redb panicked on.
    const REDB_PANICKED: &str = "redb panicked reading it";
    /// The most a refused open may make the child's resident set: an open
    /// that allocates the page it was pointed at blows through it.
    const REFUSAL_MAX_RSS_KIB: u64 = 256 * 1024;
    /// How long a child is given to open a store before it is killed. The
    /// open itself must answer within a second; the rest is a debug test
    /// binary starting.
    const CHILD_LIMIT: std::time::Duration = std::time::Duration::from_secs(15);
    const PROBE_OPEN: &str = "KIMMY_FORMAT_PROBE_OPEN";
    const PROBE_HOLD: &str = "KIMMY_FORMAT_PROBE_HOLD";
    const PROBE_PLAIN_REDB: &str = "KIMMY_FORMAT_PROBE_PLAIN_REDB";

    fn edit_store(path: &Path, edit: impl FnOnce(&mut Vec<u8>)) {
        let mut bytes = std::fs::read(path).unwrap();
        edit(&mut bytes);
        std::fs::write(path, &bytes).unwrap();
    }

    /// Both commit slots' bytes 1..128 set to 0xFF, the format byte left at 3:
    /// the store that made redb 4.1 allocate 8 TiB and fill it.
    fn damage_both_slots(path: &Path) {
        edit_store(path, |b| {
            for slot in SLOT_OFFSETS {
                b[slot + 1..slot + 128].fill(0xFF);
            }
        });
    }

    /// The primary slot's system-root page order set to `order`, a page of 2^order pages. The slot's checksum no longer matches. For an
    /// order of 0 or 1 the page's index is also lowered where the layout needs it, see [`set_root_order_inside_the_file`].
    fn damage_page_order(path: &Path, order: u8) {
        edit_store(path, |b| {
            set_root_order_inside_the_file(b, order, false);
        });
    }

    /// The same byte, with the slot's checksum recomputed: only a check of the
    /// page order itself can refuse it.
    fn damage_page_order_validly(path: &Path, order: u8) {
        edit_store(path, |b| {
            let offset = set_root_order_inside_the_file(b, order, true);
            assert!(damage::slot_checksum_valid(b, offset));
        });
    }

    /// The primary slot's system root raised to `order`; and for an order of 1, moved to a page that ends inside the file. That is the
    /// order the tests expect REDB to refuse (`reason_for`): a root that still fits, which this build's own check (`check_roots`) lets
    /// through. Whether the page, twice the size and so at twice the distance from the first page, fits at the store's own index, and
    /// what is there, depends on the layout (which pages the store's commits took before its root), so the fixture does not depend on
    /// it: it is the last page of that size the file holds that does not begin as a node does, and redb panics reading it (the case these
    /// tests are about). A node would be read as a root without the tables redb looks for, which it answers with an error. The file is
    /// NOT padded instead: redb adjusts a file longer than its layout when it opens it, changing the store before it reads the root, and
    /// a refusal can then no longer say that nothing in it was changed. Orders of two or more are the ones this build refuses for lying
    /// past the end, and are left as they are. Returns the slot's offset.
    fn set_root_order_inside_the_file(b: &mut [u8], order: u8, valid_checksum: bool) -> usize {
        let primary = SLOT_OFFSETS[usize::from(b[GOD_BYTE] & PRIMARY_BIT)];
        let at = primary + SLOT_ROOTS[1].1;
        let page_number = u64::from_le_bytes(b[at..at + 8].try_into().unwrap());
        let len = b.len() as u64;
        if order != 1 {
            return damage::set_primary_page_order(b, order, valid_checksum).unwrap().offset;
        }
        for index in (0..len / (2 * 4096)).rev() {
            let moved = (page_number & !0x000F_FFFF) | index;
            b[at..at + 8].copy_from_slice(&moved.to_le_bytes());
            let change = damage::set_primary_page_order(b, order, valid_checksum).unwrap();
            let ranges = root_ranges(b, primary).expect("format 3");
            let page = &ranges.last().expect("a system root").0;
            if page.end <= u128::from(len) && !matches!(b[page.start as usize], 1 | 2) {
                return change.offset;
            }
        }
        panic!("every page of the file is a node's");
    }

    /// A clean store's close commits with two-phase commit, which is what makes
    /// redb refuse a damaged primary rather than open the secondary. A redb
    /// that stops doing so fails here, not in a refusal that went missing.
    fn assert_two_phase(path: &Path, what: &str) {
        let god = std::fs::read(path).unwrap()[GOD_BYTE];
        assert!(god & TWO_PHASE_COMMIT != 0, "{what}: god byte {god:#04x} has no two-phase bit");
    }

    fn damage_secondary_slot(path: &Path) {
        edit_store(path, |b| {
            let secondary = SLOT_OFFSETS[usize::from(b[GOD_BYTE] & PRIMARY_BIT) ^ 1];
            b[secondary + 1..secondary + 128].fill(0xFF);
        });
    }

    /// A file's digest, length and modification time.
    #[derive(Debug, PartialEq, Eq)]
    struct Fingerprint {
        sha256: Vec<u8>,
        len: u64,
        modified: std::time::SystemTime,
    }

    fn fingerprint(path: &Path) -> Option<Fingerprint> {
        use sha2::Digest;
        let bytes = std::fs::read(path).ok()?;
        let meta = std::fs::metadata(path).ok()?;
        Some(Fingerprint {
            sha256: sha2::Sha256::digest(&bytes).to_vec(),
            len: meta.len(),
            modified: meta.modified().unwrap(),
        })
    }

    /// The store's and its sidecar's.
    fn fingerprints(path: &Path) -> (Option<Fingerprint>, Option<Fingerprint>) {
        (fingerprint(path), fingerprint(&sidecar_path(path)))
    }

    /// The sidecars a damaged store is tried with: none, and this build's,
    /// which the open does not rewrite. (A sidecar another redb stamped is
    /// refused before redb is asked, and has tests of its own: since 0.54.0 the
    /// open no longer rewrites it.)
    #[derive(Clone, Copy, Debug)]
    enum SidecarCase {
        None,
        Ours,
    }

    const SIDECAR_CASES: [SidecarCase; 2] = [SidecarCase::None, SidecarCase::Ours];

    fn with_sidecar_case(path: &Path, case: SidecarCase) {
        match case {
            SidecarCase::None => std::fs::remove_file(sidecar_path(path)).unwrap(),
            SidecarCase::Ours => {}
        }
    }

    struct ChildOpen {
        /// How long redb's opens took in the child ([`redb_time`]).
        redb_ms: u64,
        max_rss_kib: u64,
        outcome: String,
    }

    /// Every spawn of a child process in this binary holds this for writing,
    /// and every test that asserts a store's lock was let go, or is held,
    /// holds it for reading ([`lock_sensitive`]).
    ///
    /// Between the fork and the exec a child's descriptor table still refers to
    /// every open file description the parent has, whichever thread opened it,
    /// and the locks on a store (`flock` and redb's byte-range locks) belong to
    /// the description, not to the descriptor. A child forked while a test
    /// holds a store's descriptor keeps its lock after the test drops it, for
    /// as long as the exec takes, and the test's next open is refused as in
    /// use. Reading holds the spawns off for the whole of such a test.
    static SPAWN_GATE: std::sync::RwLock<()> = std::sync::RwLock::new(());

    /// For a test that asserts a lock released or held: no child is forked
    /// while the returned guard lives. Never held by a test that spawns one
    /// itself, which takes the gate for writing inside [`spawn_gated`].
    fn lock_sensitive() -> std::sync::RwLockReadGuard<'static, ()> {
        SPAWN_GATE.read().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// `command.spawn()` with no [`lock_sensitive`] test running. `spawn`
    /// returns once the child has exec'd, which closes the descriptors it
    /// inherited, so the gate is released when nothing is left to inherit.
    pub(crate) fn spawn_gated(
        command: &mut std::process::Command,
    ) -> std::io::Result<std::process::Child> {
        let _gate = SPAWN_GATE.write().unwrap_or_else(std::sync::PoisonError::into_inner);
        command.spawn()
    }

    /// Run this test binary again, as a child running [`child_probe`] with
    /// `var` set to `path`, and return what it printed. A child still running
    /// after `limit` is killed, and the test fails: a regression to the hang
    /// neither hangs the suite nor keeps allocating.
    fn run_child(var: &str, path: &Path, limit: std::time::Duration) -> String {
        use std::io::Read as _;
        let mut child = spawn_gated(
            std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "format::tests::child_probe", "--nocapture", "--test-threads=1"])
                .env(var, path)
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped()),
        )
        .unwrap();
        let deadline = std::time::Instant::now() + limit;
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if std::time::Instant::now() > deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!(
                    "opening {} did not finish within {limit:?}, so it was killed",
                    path.display()
                );
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        };
        let (mut out, mut err) = (String::new(), String::new());
        child.stdout.take().unwrap().read_to_string(&mut out).unwrap();
        child.stderr.take().unwrap().read_to_string(&mut err).unwrap();
        match out.lines().find_map(|l| l.split_once("PROBE ").map(|(_, rest)| rest)) {
            Some(line) => line.to_string(),
            None => panic!(
                "the child opening {} ended {status} without a result\nstdout: {out}\nstderr: {err}",
                path.display()
            ),
        }
    }

    fn open_in_child(path: &Path) -> ChildOpen {
        let line = run_child(PROBE_OPEN, path, CHILD_LIMIT);
        let mut parts = line.splitn(3, ' ');
        let mut number = || parts.next().unwrap().parse().unwrap();
        let (redb_ms, max_rss_kib) = (number(), number());
        ChildOpen { redb_ms, max_rss_kib, outcome: parts.next().unwrap().to_string() }
    }

    /// This process's peak resident set, in KiB.
    ///
    /// On Linux the peak is read from the process's own `VmHWM`: a child
    /// started from a large parent (the whole test run) inherits the parent's
    /// `ru_maxrss` across exec, so `getrusage` would report the parent's peak.
    fn max_rss_kib() -> u64 {
        #[cfg(target_os = "linux")]
        if let Some(kib) = std::fs::read_to_string("/proc/self/status").ok().and_then(|status| {
            status
                .lines()
                .find_map(|line| line.strip_prefix("VmHWM:"))
                .and_then(|rest| rest.trim().trim_end_matches("kB").trim().parse().ok())
        }) {
            return kib;
        }
        // SAFETY: `getrusage` fills the struct it is given and reads nothing.
        let usage = unsafe {
            let mut usage: libc::rusage = std::mem::zeroed();
            libc::getrusage(libc::RUSAGE_SELF, &mut usage);
            usage
        };
        let max = usage.ru_maxrss as u64;
        if cfg!(target_vendor = "apple") { max / 1024 } else { max }
    }

    /// The child side of [`run_child`]. Does nothing unless one of its
    /// variables is set.
    #[test]
    fn child_probe() {
        use std::io::Write as _;
        if let Ok(path) = std::env::var(PROBE_OPEN) {
            let outcome = match Engine::open(Path::new(&path)) {
                Ok(engine) => {
                    let found = engine
                        .get_collection("shop", "orders")
                        .ok()
                        .and_then(|c| engine.get(&c, &kimmy_core::DocId::String("a".into())).ok())
                        .flatten()
                        .is_some();
                    format!("opened found={found}")
                }
                Err(StorageError::RefusedStore { why, .. }) => format!("refused {why}"),
                Err(StorageError::StoreInUse(why)) => format!("in_use {why}"),
                Err(other) => format!("error {other}"),
            };
            // On a line of its own: libtest has already printed the test's name.
            // One line: redb's panic text for a failed `assert_eq!` spans several, and the
            // parent reads the first line of the probe.
            let outcome = outcome.replace('\n', " ");
            println!("\nPROBE {} {} {outcome}", redb_time::take().as_millis(), max_rss_kib());
        } else if let Ok(path) = std::env::var(PROBE_PLAIN_REDB) {
            // Plain redb, nothing of this build's in front of it.
            let opened = redb::Builder::new().open_read_only(&path).map(drop);
            let outcome = match opened {
                Ok(()) => "opened".to_string(),
                Err(e) => format!("error {e:?}"),
            };
            println!("\nPROBE 0 {} {outcome}", max_rss_kib());
        } else if let Ok(path) = std::env::var(PROBE_HOLD) {
            let engine = Engine::open(Path::new(&path)).unwrap();
            let c = engine.create_collection("shop", "orders").unwrap();
            engine.insert(&c, bson::doc! { "_id": "a" }).unwrap();
            println!("\nPROBE ready");
            std::io::stdout().flush().unwrap();
            std::thread::sleep(std::time::Duration::from_secs(120));
            drop(engine);
        }
    }

    /// Opened in a child, refused as damaged for `reason` within a second, and
    /// the store and its sidecar unchanged: digest, length and modification
    /// time.
    fn assert_refused_as_damaged_untouched(path: &Path, what: &str, reason: &str) {
        let before = fingerprints(path);
        let opened = open_in_child(path);
        // The bounds first: an open that allocated the page and then failed
        // some other way is the regression these tests exist for.
        assert!(
            opened.max_rss_kib < REFUSAL_MAX_RSS_KIB,
            "{what}: the open peaked at {} KiB resident: {}",
            opened.max_rss_kib,
            opened.outcome
        );
        // redb's own time: the sidecar's write and put-back are fsyncs this
        // build makes around it, and on a loaded machine they alone can take
        // a second. The whole open is bounded by the child's kill.
        assert!(opened.redb_ms < 1_000, "{what}: redb answered after {} ms", opened.redb_ms);
        assert!(opened.outcome.starts_with("refused "), "{what}: {}", opened.outcome);
        assert!(
            opened.outcome.contains("nothing in it was changed")
                && opened.outcome.contains("damaged")
                && opened.outcome.contains(reason)
                && opened.outcome.contains(&path.display().to_string()),
            "{what}: {}",
            opened.outcome
        );
        assert!(fingerprints(path) == before, "{what}: the store or its sidecar changed");
    }

    #[test]
    fn a_store_with_both_commit_slots_damaged_is_refused_within_a_second_untouched() {
        for case in SIDECAR_CASES {
            let (_dir, path) = a_store();
            with_sidecar_case(&path, case);
            damage_both_slots(&path);
            let what = format!("both slots, sidecar {case:?}");
            assert_two_phase(&path, &what);
            assert_refused_as_damaged_untouched(&path, &what, ROOT_PAST_END);
        }
    }

    #[test]
    fn one_byte_of_page_order_in_the_primary_slot_is_refused_within_a_second_untouched() {
        for order in [31, 24] {
            for case in SIDECAR_CASES {
                let (_dir, path) = a_store();
                with_sidecar_case(&path, case);
                damage_page_order(&path, order);
                let what = format!("page order {order}, sidecar {case:?}");
                assert_two_phase(&path, &what);
                assert_refused_as_damaged_untouched(&path, &what, reason_for(order));
            }
        }
    }

    /// Which check refuses a primary slot whose root's order was changed and
    /// whose checksum was not: a root that ends past the file is this build's
    /// to refuse, before redb reads anything; one that still fits is redb's,
    /// for the checksum.
    fn reason_for(order: u8) -> &'static str {
        if order >= 2 { ROOT_PAST_END } else { PRIMARY_CORRUPTED }
    }

    /// 4 GiB and 8 GiB pages, which redb 4.1 allocated and then failed to read,
    /// and a page of two, which made it panic.
    #[test]
    fn smaller_page_orders_in_the_primary_slot_are_refused_too() {
        for order in [21, 20, 1] {
            for case in SIDECAR_CASES {
                let (_dir, path) = a_store();
                with_sidecar_case(&path, case);
                damage_page_order(&path, order);
                let what = format!("page order {order}, sidecar {case:?}");
                assert_two_phase(&path, &what);
                assert_refused_as_damaged_untouched(&path, &what, reason_for(order));
            }
        }
    }

    /// A primary slot that verifies, naming a root page past the file's end.
    /// Order 31 is the 8 TiB page redb 4.1 allocated and filled; order 21 is
    /// past the largest redb 4.3 reads. Order 20, 4 GiB, redb 4.3 still
    /// allocates and fills before its read fails at the file's end, which a
    /// start under a smaller memory limit does not survive; only this build's
    /// check stands between the open and that allocation, and the child's peak
    /// resident set is what shows it did.
    #[test]
    fn a_valid_primary_slot_naming_a_root_page_past_the_file_is_refused_untouched() {
        for order in [20, 21, 31] {
            for case in SIDECAR_CASES {
                let (_dir, path) = a_store();
                with_sidecar_case(&path, case);
                damage_page_order_validly(&path, order);
                let what = format!("valid slot, page order {order}, sidecar {case:?}");
                assert_two_phase(&path, &what);
                assert_refused_as_damaged_untouched(&path, &what, ROOT_PAST_END);
            }
        }
    }

    /// [`root_ranges`] mirrors redb's page arithmetic, so on stores redb
    /// wrote, every root it computes lies inside the file, in both slots, and
    /// at the first byte of each primary root is a B-tree page: redb's leaf
    /// (1) or branch (2) type byte. A
    /// redb that lays pages out differently fails this rather than letting the
    /// check refuse good stores. Covered: a small store, one whose table tree's
    /// root is a branch, one whose root leaf is a page of order above 0, and a
    /// dirty store. A store of more than one region needs a file over 4 GiB,
    /// and redb's region size is settable only inside redb's own tests.
    #[test]
    fn every_root_page_of_a_valid_store_lies_inside_it_where_redb_reads_it() {
        let dir = tempfile::tempdir().unwrap();
        let (_small_dir, small) = a_store();
        let (_dirty_dir, dirty) = a_dirty_copy();
        let branch = dir.path().join("branch.redb");
        {
            let db = redb::Database::create(&branch).unwrap();
            let txn = db.begin_write().unwrap();
            for i in 0..2_000 {
                let name = format!("table-{i:05}");
                txn.open_table(redb::TableDefinition::<u64, u64>::new(&name)).unwrap();
            }
            txn.commit().unwrap();
        }
        let big_leaf = dir.path().join("big_leaf.redb");
        {
            let db = redb::Database::create(&big_leaf).unwrap();
            let txn = db.begin_write().unwrap();
            let name = "n".repeat(40_000);
            txn.open_table(redb::TableDefinition::<u64, u64>::new(&name)).unwrap();
            txn.commit().unwrap();
        }
        let mut orders = Vec::new();
        let mut types = Vec::new();
        for path in [&small, &dirty, &branch, &big_leaf] {
            let bytes = std::fs::read(path).unwrap();
            let primary = SLOT_OFFSETS[usize::from(bytes[GOD_BYTE] & PRIMARY_BIT)];
            let secondary = SLOT_OFFSETS[usize::from(bytes[GOD_BYTE] & PRIMARY_BIT) ^ 1];
            for (range, _) in root_ranges(&bytes[..HEADER_LEN], secondary).expect("format 3") {
                assert!(
                    range.end <= bytes.len() as u128,
                    "{}: secondary {range:?}",
                    path.display()
                );
            }
            let ranges = root_ranges(&bytes[..HEADER_LEN], primary).expect("format 3");
            assert!(!ranges.is_empty(), "{}: no root", path.display());
            for (range, order) in ranges {
                assert!(range.end <= bytes.len() as u128, "{}: {range:?}", path.display());
                let first = bytes[range.start as usize];
                assert!(
                    first == 1 || first == 2,
                    "{}: page type {first} at {range:?}",
                    path.display()
                );
                orders.push(order);
                types.push(first);
            }
            drop(Engine::open(path).ok());
        }
        assert!(orders.iter().any(|&o| o > 0), "no root of order above 0: {orders:?}");
        assert!(types.contains(&2), "no branch root: {types:?}");
    }

    /// The refusal says what the check knows, for each kind of slot it meets:
    /// a primary damaged in place (the raw byte damage of rounds' H1–H5a and
    /// H7, whose bytes decode to a page past the end), a primary that verifies
    /// and names one (H3c20, order 20, which redb 4.3 would allocate), and a
    /// dirty store's two slots. Each is refused within the bound, and none
    /// is described as something the check did not establish.
    #[test]
    fn the_past_the_end_refusal_says_what_it_knows_for_each_kind_of_slot() {
        const PRIMARY: &str = "its primary commit slot is damaged or names a root page past the \
                               file's end (read as order";
        let (_raw_dir, raw) = a_store();
        damage_page_order(&raw, 20);
        assert_two_phase(&raw, "raw damage, order 20");
        assert_refused_as_damaged_untouched(&raw, "raw damage, order 20", PRIMARY);

        let (_valid_dir, valid) = a_store();
        damage_page_order_validly(&valid, 20);
        assert_two_phase(&valid, "valid slot, order 20");
        assert_refused_as_damaged_untouched(&valid, "valid slot, order 20", PRIMARY);

        let (_dirty_dir, dirty) = a_dirty_copy();
        edit_store(&dirty, |b| {
            for slot in SLOT_OFFSETS {
                b[slot + 47] = (b[slot + 47] & 0x07) | (20 << 3);
            }
        });
        assert_refused_as_damaged_untouched(
            &dirty,
            "both slots, dirty",
            "its commit slots are both damaged or name a root page past the file's end (read as \
             order",
        );
    }

    /// A store without the two-phase bit, whose two slots both name a root
    /// past the file's end: whichever redb picks, it would allocate the page,
    /// so it is refused.
    #[test]
    fn a_dirty_store_whose_slots_both_name_a_root_past_the_end_is_refused_untouched() {
        let (_d, path) = a_dirty_copy();
        edit_store(&path, |b| {
            for slot in SLOT_OFFSETS {
                // The system root's page order, in the slot's top byte of it.
                b[slot + 47] = (b[slot + 47] & 0x07) | (20 << 3);
            }
        });
        let god = std::fs::read(&path).unwrap()[GOD_BYTE];
        assert!(god & TWO_PHASE_COMMIT == 0, "god byte {god:#04x}");
        assert_refused_as_damaged_untouched(&path, "both slots, dirty", ROOT_PAST_END);
    }

    /// A primary slot that verifies and names a root inside the file, but of
    /// the wrong order, makes redb 4.3 panic in its first tree read. The panic
    /// is caught and the store refused as damaged, whichever open meets it: the
    /// read-only fallback with no sidecar, the read-write open with one.
    #[test]
    fn a_verified_primary_root_of_the_wrong_order_is_refused_untouched() {
        // It damages the root pages of a file laid out one way.
        crate::capture::equivalence::not_in_this_test();
        for case in SIDECAR_CASES {
            let (_dir, path) = a_store();
            with_sidecar_case(&path, case);
            damage_page_order_validly(&path, 1);
            let what = format!("valid slot, page order 1, sidecar {case:?}");
            assert_two_phase(&path, &what);
            assert_refused_as_damaged_untouched(&path, &what, REDB_PANICKED);
        }
    }

    /// The sidecar is put back under the store's lock, taken again after redb's
    /// failed open let it go. With another process holding the store at that
    /// moment, this build's sidecar stays and the store is still refused as
    /// damaged; with nothing holding it, the put-back lets the lock go after.
    #[test]
    fn the_sidecar_is_put_back_only_under_the_stores_lock() {
        put_back_under_the_stores_lock(false);
    }

    /// The same, with a child forked while the probe holds the store, and kept
    /// from exec for longer than the test takes to drop the probe. A child
    /// that got that far would hold the probe's lock past the drop (see
    /// [`SPAWN_GATE`]) and the open after it would be refused as in use; the
    /// spawn waits for the test instead.
    #[test]
    fn a_spawn_waits_while_a_test_holds_a_store_so_no_child_keeps_its_lock() {
        put_back_under_the_stores_lock(true);
    }

    fn put_back_under_the_stores_lock(spawn_while_held: bool) {
        use std::os::unix::process::CommandExt as _;
        let gate = lock_sensitive();
        let (_dir, path) = a_store();
        with_sidecar(&path, |s| s.redb_file_format = REDB_FILE_FORMAT - 1);
        damage_page_order(&path, 1);
        let holder = std::rc::Rc::new(std::cell::RefCell::new(None));
        let hold = std::rc::Rc::clone(&holder);
        let spawner = std::rc::Rc::new(std::cell::RefCell::new(None));
        let spawning = std::rc::Rc::clone(&spawner);
        crate::store_lock::test_hooks::BEFORE_PUT_BACK.with(|p| {
            *p.borrow_mut() = Some(Box::new(move |path: &Path| {
                let other = std::fs::OpenOptions::new().read(true).write(true).open(path).unwrap();
                other.try_lock().unwrap();
                *hold.borrow_mut() = Some(other);
                if spawn_while_held {
                    *spawning.borrow_mut() = Some(std::thread::spawn(|| {
                        let mut command = std::process::Command::new("true");
                        // SAFETY: the closure only sleeps, and runs between the fork and the exec.
                        unsafe {
                            command.pre_exec(|| {
                                std::thread::sleep(std::time::Duration::from_millis(500));
                                Ok(())
                            })
                        };
                        spawn_gated(&mut command).unwrap().wait().unwrap();
                    }));
                    // Long enough for an ungated spawn to have forked.
                    std::thread::sleep(std::time::Duration::from_millis(150));
                }
            }));
        });
        let result = Engine::open(&path);
        crate::store_lock::test_hooks::BEFORE_PUT_BACK.with(|p| p.borrow_mut().take());
        assert!(holder.borrow().is_some(), "the probe ran");
        match result {
            Err(StorageError::RefusedStore { why, .. }) => assert!(
                why.contains("damaged")
                    && why.contains("could not be locked again to check it")
                    && !why.contains("nothing in it was changed"),
                "{why}"
            ),
            Err(other) => panic!("refused with the wrong error: {other}"),
            Ok(_) => panic!("opened"),
        }
        let kept = read_sidecar(&path).unwrap();
        assert_eq!(major_minor(&kept.redb_version), Some(REDB_MAJOR_MINOR), "this build's stays");
        drop(holder.borrow_mut().take());

        // Nothing holding it: put back, and the lock let go after.
        with_sidecar(&path, |s| s.redb_file_format = REDB_FILE_FORMAT - 1);
        assert!(matches!(Engine::open(&path), Err(StorageError::RefusedStore { .. })));
        assert_eq!(read_sidecar(&path).unwrap().redb_file_format, REDB_FILE_FORMAT - 1, "put back");
        std::fs::File::open(&path).unwrap().try_lock().expect("the put-back let the lock go");
        drop(gate);
        if let Some(spawned) = spawner.borrow_mut().take() {
            spawned.join().unwrap();
        }
    }

    /// After redb's read-write open panicked, the store's lock is gone: the
    /// next open meets the damage again rather than a holder, and another
    /// descriptor can lock the file.
    #[test]
    fn a_panic_in_redbs_open_releases_the_store() {
        // It damages the root pages of a file laid out one way.
        crate::capture::equivalence::not_in_this_test();
        let _gate = lock_sensitive();
        let (_dir, path) = a_store();
        damage_page_order_validly(&path, 1);
        for attempt in ["first", "second"] {
            match Engine::open(&path) {
                Err(StorageError::RefusedStore { why, .. }) => {
                    assert!(why.contains(REDB_PANICKED), "{attempt}: {why}")
                }
                Err(other) => panic!("{attempt}: refused with the wrong error: {other}"),
                Ok(_) => panic!("{attempt}: opened"),
            }
        }
        std::fs::File::open(&path).unwrap().try_lock().expect("nothing holds the store");
    }

    /// Why the catches around redb's opens exist, kept honest: redb 4.4
    /// itself, with nothing in front of it, panics on a commit slot that
    /// verifies and names a root of the wrong order inside the file, where it
    /// should return an error. The store is a plain redb file of 500 rows.
    /// Reported upstream and declined, so the catches are permanent, and
    /// this test is the canary: if a redb bump ever makes it fail, because
    /// both opens now return an error, that is the moment to delete
    /// `read_only_fallback_unless_it_panics`, `Cleared::after_panicked_open`,
    /// the catch in `Engine::open_cleared`, this test and the tests of the
    /// catch together, and the paragraph in ADR-190's addendum that names
    /// them.
    #[test]
    fn redb_itself_still_panics_on_a_verified_root_of_the_wrong_order() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("plain.redb");
        {
            let db = redb::Database::create(&path).unwrap();
            let txn = db.begin_write().unwrap();
            {
                let mut table =
                    txn.open_table(redb::TableDefinition::<&str, &str>::new("t")).unwrap();
                for i in 0..500 {
                    table.insert(format!("key-{i}").as_str(), "value").unwrap();
                }
            }
            txn.commit().unwrap();
        }
        damage_page_order_validly(&path, 1);
        let len = std::fs::metadata(&path).unwrap().len();
        let header = std::fs::read(&path).unwrap()[..HEADER_LEN].to_vec();
        let primary = SLOT_OFFSETS[usize::from(header[GOD_BYTE] & PRIMARY_BIT)];
        assert!(root_past_end(&header, primary, len).is_none(), "the root lies inside the file");
        let read_only =
            std::panic::catch_unwind(|| redb::Builder::new().open_read_only(&path).map(drop));
        let read_write = std::panic::catch_unwind(|| redb::Builder::new().open(&path).map(drop));
        assert!(
            read_only.is_err() && read_write.is_err(),
            "redb no longer panics on a verified root of the wrong order: retire the catches \
             around its opens (see this test's doc comment); read-only {read_only:?}, \
             read-write {read_write:?}"
        );
    }

    /// The roots are checked again under the lock, against the file's length
    /// then: a store cut short after the check is refused before redb reads it.
    #[test]
    fn a_store_cut_short_after_the_check_is_refused_under_the_lock() {
        let (_d, path) = a_dirty_copy();
        let cleared = check_before_open(&path).unwrap();
        let bytes = std::fs::read(&path).unwrap();
        std::fs::write(&path, &bytes[..8192]).unwrap();
        let before = fingerprints(&path);
        match Engine::open_cleared(&path, None, cleared) {
            Err(StorageError::RefusedStore { why, .. }) => {
                assert!(why.contains(ROOT_PAST_END), "{why}")
            }
            Err(other) => panic!("refused with the wrong error: {other}"),
            Ok(_) => panic!("opened a store cut short"),
        }
        assert!(fingerprints(&path) == before, "the store or its sidecar changed");
    }

    /// Why [`check_roots`] exists, kept honest: redb 4.4 itself, with nothing
    /// in front of it, still allocates a root page that lies past the file's
    /// end before it fails, rather than refusing it without allocating. Each
    /// open runs plain redb in a child. The damaged file's root is of order
    /// 12, 16 MiB, which keeps this test's own allocation small; order 20
    /// takes the same path at 4 GiB. The child's peak resident set must rise
    /// by at least half the page's size over the same child opening the file
    /// undamaged. That is the allocation itself, whatever error follows it.
    /// Half, not all: the undamaged open reads pages the failing one never
    /// does, so the rise measured is a little under the page (16,240 KiB for
    /// the 16,384 KiB page on macOS), while a redb that refused the page
    /// without allocating it would rise by close to nothing.
    ///
    /// Reported upstream and declined, so [`check_roots`] is permanent, and
    /// this test is the canary: if a redb bump ever makes it fail, because
    /// redb no longer allocates such a page, that is the moment to delete
    /// `check_roots`, `root_ranges`, this test and the tests of the check
    /// together, and the paragraph in ADR-190's addendum that names them.
    #[test]
    fn redb_itself_still_allocates_for_a_root_page_past_eof() {
        const ORDER: u8 = 12;
        let page_kib = (4096u64 << ORDER) / 1024;
        let dir = tempfile::tempdir().unwrap();
        let plain = |name: &str| {
            let path = dir.path().join(name);
            let db = redb::Database::create(&path).unwrap();
            let txn = db.begin_write().unwrap();
            txn.open_table(redb::TableDefinition::<u64, u64>::new("t"))
                .unwrap()
                .insert(1, 1)
                .unwrap();
            txn.commit().unwrap();
            path
        };
        let undamaged = plain("undamaged.redb");
        let damaged = plain("damaged.redb");
        damage_page_order_validly(&damaged, ORDER);
        let len = std::fs::metadata(&damaged).unwrap().len();
        let header = std::fs::read(&damaged).unwrap()[..HEADER_LEN].to_vec();
        let primary = SLOT_OFFSETS[usize::from(header[GOD_BYTE] & PRIMARY_BIT)];
        assert!(root_past_end(&header, primary, len).is_some(), "the fixture's root fits");

        let rss = |path: &Path| {
            let line = run_child(PROBE_PLAIN_REDB, path, CHILD_LIMIT);
            let mut parts = line.splitn(3, ' ');
            parts.next();
            let kib: u64 = parts.next().unwrap().parse().unwrap();
            (kib, parts.next().unwrap().to_string())
        };
        let (baseline, opened) = rss(&undamaged);
        assert_eq!(opened, "opened", "the undamaged file opens");
        let (allocated, outcome) = rss(&damaged);
        assert!(
            allocated >= baseline + page_kib / 2,
            "redb no longer allocates a root page past the file's end: the damaged open peaked \
             at {allocated} KiB against {baseline} KiB undamaged, with a {page_kib} KiB page \
             ({outcome}). Retire check_roots (see this test's doc comment)"
        );
    }

    /// A store without the two-phase bit, one not shut down cleanly, is
    /// repaired from its secondary slot when its primary fails its checksum.
    #[test]
    fn a_dirty_store_whose_primary_slot_is_damaged_opens_from_the_secondary() {
        let (_d, path) = a_dirty_copy();
        let god = std::fs::read(&path).unwrap()[GOD_BYTE];
        assert!(god & TWO_PHASE_COMMIT == 0 && god & RECOVERY_REQUIRED != 0, "god byte {god:#04x}");
        damage_page_order(&path, 31);
        let opened = open_in_child(&path);
        assert!(opened.outcome.starts_with("opened"), "{}", opened.outcome);
    }

    /// redb reads only the primary slot of a clean store, so damage to the
    /// other one is no reason to refuse it.
    #[test]
    fn a_store_with_only_its_secondary_slot_damaged_still_opens() {
        for case in SIDECAR_CASES {
            let (_dir, path) = a_store();
            with_sidecar_case(&path, case);
            damage_secondary_slot(&path);
            let opened = open_in_child(&path);
            assert!(opened.outcome.starts_with("opened"), "sidecar {case:?}: {}", opened.outcome);
        }
    }

    #[test]
    fn a_clean_store_opens() {
        let (_dir, path) = a_store();
        let opened = open_in_child(&path);
        assert!(opened.outcome.starts_with("opened"), "{}", opened.outcome);
    }

    /// A store whose process was killed with SIGKILL is dirty, is repaired,
    /// and keeps what was committed.
    #[test]
    fn a_store_killed_mid_run_is_repaired_and_opens_with_its_data() {
        use std::io::BufRead as _;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let mut holder = spawn_gated(
            std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "format::tests::child_probe", "--nocapture", "--test-threads=1"])
                .env(PROBE_HOLD, &path)
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::null()),
        )
        .unwrap();
        let ready = std::io::BufReader::new(holder.stdout.take().unwrap())
            .lines()
            .map_while(|l| l.ok())
            .any(|l| l.ends_with("PROBE ready"));
        holder.kill().unwrap();
        holder.wait().unwrap();
        assert!(ready, "the holder never said it was ready");
        let header = std::fs::read(&path).unwrap();
        assert!(header[GOD_BYTE] & RECOVERY_REQUIRED != 0, "the killed store is dirty");

        let opened = open_in_child(&path);
        assert_eq!(opened.outcome, "opened found=true");
    }

    /// The branch that keeps this build's sidecar: redb's open failed after
    /// it wrote, so the store may already be one an older build must refuse.
    #[test]
    fn an_open_that_fails_after_redb_wrote_keeps_this_builds_sidecar() {
        let (_dir, path) = a_store();
        with_sidecar(&path, |s| s.redb_file_format = REDB_FILE_FORMAT - 1);
        let header = std::fs::read(&path).unwrap()[..HEADER_LEN].to_vec();
        crate::hold_meter::test_hooks::ARM_AT_OPEN.with(|a| a.set(Some("sync_data")));
        let result = Engine::open(&path);
        crate::hold_meter::test_hooks::ARM_AT_OPEN.with(|a| a.set(None));
        match result {
            Err(StorageError::RefusedStore { why, .. }) => {
                panic!("refused, as if nothing was written: {why}")
            }
            Err(_) => {}
            Ok(_) => panic!("the injected fsync failure did not fail the open"),
        }
        assert_ne!(std::fs::read(&path).unwrap()[..HEADER_LEN], header[..], "redb wrote");
        let sidecar = read_sidecar(&path).unwrap();
        assert_eq!(major_minor(&sidecar.redb_version), Some(REDB_MAJOR_MINOR));
    }

    /// A header refusal puts the sidecar back only if the store is as the check
    /// read it; one that changed keeps this build's sidecar.
    #[test]
    fn a_header_refusal_puts_the_sidecar_back_only_if_the_store_is_unchanged() {
        let corrupted =
            || redb::DatabaseError::Storage(redb::StorageError::Corrupted("damaged".into()));
        for (what, error) in
            [("damaged", corrupted()), ("an older format", redb::DatabaseError::UpgradeRequired(2))]
        {
            for changed in [false, true] {
                let (_dir, path) = a_store();
                with_sidecar(&path, |s| s.redb_file_format = REDB_FILE_FORMAT - 1);
                let older = std::fs::read(sidecar_path(&path)).unwrap();
                let cleared = check_before_open(&path).unwrap();
                write_sidecar(&path, &cleared.sidecar_before_open().unwrap()).unwrap();
                if changed {
                    damage_secondary_slot(&path);
                }
                let returned = cleared.after_failed_open(&path, error_clone(&error), true);
                let sidecar = std::fs::read(sidecar_path(&path)).unwrap();
                if changed {
                    assert!(
                        !matches!(returned, StorageError::RefusedStore { .. }),
                        "{what}, changed: {returned}"
                    );
                    assert_ne!(
                        sidecar, older,
                        "{what}: a changed store keeps this build's sidecar"
                    );
                } else {
                    assert!(
                        matches!(&returned, StorageError::RefusedStore { why, .. } if why.contains("nothing in it was changed")),
                        "{what}: {returned}"
                    );
                    assert_eq!(sidecar, older, "{what}: the older sidecar is put back");
                }
            }
        }
        // Any other error keeps it, however unchanged the store.
        let (_dir, path) = a_store();
        with_sidecar(&path, |s| s.redb_file_format = REDB_FILE_FORMAT - 1);
        let cleared = check_before_open(&path).unwrap();
        let written = cleared.sidecar_before_open().unwrap();
        write_sidecar(&path, &written).unwrap();
        let returned = cleared.after_failed_open(
            &path,
            redb::DatabaseError::Storage(redb::StorageError::Io(std::io::Error::other("eio"))),
            true,
        );
        assert!(!matches!(returned, StorageError::RefusedStore { .. }), "{returned}");
        assert_eq!(read_sidecar(&path), Some(written));
    }

    fn error_clone(error: &redb::DatabaseError) -> redb::DatabaseError {
        match error {
            redb::DatabaseError::UpgradeRequired(v) => redb::DatabaseError::UpgradeRequired(*v),
            redb::DatabaseError::Storage(redb::StorageError::Corrupted(why)) => {
                redb::DatabaseError::Storage(redb::StorageError::Corrupted(why.clone()))
            }
            _ => unreachable!(),
        }
    }

    /// A `flock` held on the store by another descriptor, which is how a
    /// 0.36.x node (redb 4.1) holds it, refuses the open before the sidecar an
    /// older redb stamped is rewritten. On Linux this is the engine's own
    /// `flock`; on macOS, where `flock` and range locks are one namespace, the
    /// range lock alone.
    #[test]
    fn a_flock_held_by_another_descriptor_refuses_the_open_before_anything_is_written() {
        let _gate = lock_sensitive();
        let (_dir, path) = a_store();
        with_sidecar(&path, |s| s.redb_file_format = REDB_FILE_FORMAT - 1);
        let holder = std::fs::File::open(&path).unwrap();
        holder.try_lock().unwrap();
        let before = fingerprints(&path);
        assert!(matches!(Engine::open(&path), Err(StorageError::StoreInUse(_))));
        assert!(fingerprints(&path) == before, "the store or its sidecar changed");
        drop(holder);
        drop(Engine::open(&path).expect("and it opens once the holder lets go"));
    }

    /// The reverse: while an engine holds the store, a 0.36.x node's `flock`
    /// is refused.
    #[test]
    fn while_an_engine_holds_the_store_a_flock_from_another_descriptor_is_refused() {
        let _gate = lock_sensitive();
        let (_dir, path) = a_store();
        let engine = Engine::open(&path).unwrap();
        let other = std::fs::File::open(&path).unwrap();
        assert!(matches!(other.try_lock(), Err(std::fs::TryLockError::WouldBlock)));
        drop(engine);
        other.try_lock().expect("the engine's close releases it");
    }

    /// While an engine holds the store, redb 4.3's own locks are refused: a
    /// whole-storage range lock from another descriptor, and redb's read-write
    /// and read-only opens.
    #[test]
    fn while_an_engine_holds_the_store_redbs_own_locks_are_refused() {
        let _gate = lock_sensitive();
        use redb::StorageBackend as _;
        let (_dir, path) = a_store();
        let engine = Engine::open(&path).unwrap();
        let other = std::fs::OpenOptions::new().read(true).write(true).open(&path).unwrap();
        let backend = redb::backends::FileBackend::new(other);
        assert!(matches!(
            backend.try_lock_range(std::ops::Bound::Unbounded, std::ops::Bound::Unbounded),
            Ok(false)
        ));
        assert!(matches!(
            redb::Builder::new().open(&path),
            Err(redb::DatabaseError::DatabaseAlreadyOpen)
        ));
        assert!(matches!(
            redb::Builder::new().open_read_only(&path),
            Err(redb::DatabaseError::DatabaseAlreadyOpen)
        ));
        drop(engine);
        assert!(matches!(
            backend.try_lock_range(std::ops::Bound::Unbounded, std::ops::Bound::Unbounded),
            Ok(true)
        ));
    }

    /// The lock is held before the check confirms what it read, so a second
    /// engine on a held store is refused before it rewrites a sidecar an
    /// older redb stamped.
    #[test]
    fn a_second_engine_on_a_held_store_is_refused_before_it_writes_the_sidecar() {
        let _gate = lock_sensitive();
        let (_dir, path) = a_store();
        let engine = Engine::open(&path).unwrap();
        with_sidecar(&path, |s| s.redb_file_format = REDB_FILE_FORMAT - 1);
        let sidecar = fingerprint(&sidecar_path(&path));
        assert!(matches!(Engine::open(&path), Err(StorageError::StoreInUse(_))));
        assert!(fingerprint(&sidecar_path(&path)) == sidecar, "the sidecar was rewritten");
        drop(engine);
    }

    /// The lock is held from before the check's confirmation to redb's open:
    /// just before the sidecar is written, another descriptor can take
    /// neither lock.
    #[test]
    fn the_lock_is_held_while_the_sidecar_is_written() {
        let _gate = lock_sensitive();
        use redb::StorageBackend as _;
        let (_dir, path) = a_store();
        with_sidecar(&path, |s| s.redb_file_format = REDB_FILE_FORMAT - 1);
        let seen = std::rc::Rc::new(std::cell::RefCell::new(None));
        let record = std::rc::Rc::clone(&seen);
        crate::store_lock::test_hooks::BEFORE_SIDECAR_WRITE.with(|p| {
            *p.borrow_mut() = Some(Box::new(move |path: &Path| {
                let other = std::fs::OpenOptions::new().read(true).write(true).open(path).unwrap();
                let flock = other.try_lock();
                let backend = redb::backends::FileBackend::new(other);
                let range =
                    backend.try_lock_range(std::ops::Bound::Unbounded, std::ops::Bound::Unbounded);
                *record.borrow_mut() = Some((
                    matches!(flock, Err(std::fs::TryLockError::WouldBlock)),
                    matches!(range, Ok(false)),
                ));
            }));
        });
        let opened = Engine::open(&path);
        crate::store_lock::test_hooks::BEFORE_SIDECAR_WRITE.with(|p| p.borrow_mut().take());
        drop(opened.unwrap());
        assert_eq!(
            *seen.borrow(),
            Some((true, true)),
            "(flock refused, range lock refused) just before the sidecar write"
        );
    }

    /// What redb 4.3 asks the backend for when it opens: one range of its own,
    /// refused as unsupported, then the whole storage. A redb that asks for
    /// something else has changed how it locks, and fails this before it can
    /// open a store unlocked.
    #[test]
    fn redb_asks_for_the_whole_storage_lock_after_its_own_ranges() {
        use std::ops::Bound;
        let dir = tempfile::tempdir().unwrap();
        crate::store_lock::test_hooks::take();
        drop(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let requests = crate::store_lock::test_hooks::take();
        assert_eq!(requests.len(), 2, "{requests:?}");
        let ((own, _), own_shared) = requests[0];
        assert!(!own_shared && own != Bound::Unbounded, "{requests:?}");
        assert_eq!(requests[1], ((Bound::Unbounded, Bound::Unbounded), false), "{requests:?}");
    }

    /// An open redb made without asking for the lock is refused.
    #[test]
    fn a_store_redb_opened_without_asking_for_the_lock_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        crate::store_lock::test_hooks::PRETEND_NOT_GRANTED.with(|p| p.set(true));
        let result = Engine::open(&dir.path().join("kimmy.redb"));
        crate::store_lock::test_hooks::PRETEND_NOT_GRANTED.with(|p| p.set(false));
        match result {
            Err(StorageError::Database(why)) => assert!(why.contains("without asking"), "{why}"),
            Err(other) => panic!("refused with the wrong error: {other}"),
            Ok(_) => panic!("opened"),
        }
    }

    #[test]
    fn only_a_0_50_build_or_later_keeps_the_tombstone_horizon() {
        for version in ["0.49.0", "0.49.7", "0.48.0", "0.1.0", "unknown", "", "x.y.z", "0.x"] {
            assert!(!keeps_the_tombstone_horizon(version), "{version:?}");
        }
        for version in ["0.50.0", "0.50.0-dev", "0.50.1", "0.51.0", "1.0.0", "0.50", "0.50.0+abc"] {
            assert!(keeps_the_tombstone_horizon(version), "{version:?}");
        }
    }

    /// The reset reads the version string as evidence, so the build that ships the key must
    /// not call itself by the name of the release that does not keep it.
    #[test]
    fn this_build_is_not_called_by_the_name_of_a_release_that_does_not_keep_the_horizon() {
        assert!(
            keeps_the_tombstone_horizon(kimmy_core::build::VERSION),
            "{} is a version of the line that does not maintain the collected-through horizon",
            kimmy_core::build::VERSION
        );
    }

    /// The reset must not trust a store a 0.49-line build wrote even when this build calls
    /// itself by the same string (a development build before the version is bumped): that
    /// line does not maintain the key, so equal strings prove nothing (review revA M1).
    #[test]
    fn a_store_written_by_the_0_49_line_is_untrusted_even_under_a_build_of_the_same_name() {
        let (_dir, path) = a_store();
        let mut sidecar = read_sidecar(&path).expect("a sidecar");
        sidecar.written_by = "0.49.0".into();
        write_sidecar(&path, &sidecar).unwrap();
        let same_name = BuildVersions { written_by: "0.49.0".into(), ..BuildVersions::ours() };
        let cleared = check_before_open_with(&path, &same_name).unwrap();
        assert!(cleared.horizon_is_untrusted(), "a 0.49.0 store was trusted by a 0.49.0 build");
        // The control: a build of the line that keeps the key trusts its own store.
        sidecar.written_by = "0.50.0".into();
        write_sidecar(&path, &sidecar).unwrap();
        let ours = BuildVersions { written_by: "0.50.0".into(), ..BuildVersions::ours() };
        let cleared = check_before_open_with(&path, &ours).unwrap();
        assert!(!cleared.horizon_is_untrusted(), "a 0.50.0 store was not trusted by 0.50.0");
    }
}
