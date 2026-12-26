//! Online backup, and offline restore.
//!
//! # Why not "copy the file"
//!
//! Copying `kimmy.redb` while a node is running copies a torn file: redb is
//! writing pages underneath the copy, and what lands on the other end is not any
//! state the database was ever in. The only safe cold copy is one taken with the
//! node stopped, which is what the operations guide had to recommend before this
//! existed.
//!
//! A backup taken here runs inside a **read transaction**, so redb's MVCC gives
//! it one consistent snapshot for the whole walk — every table is read as of the
//! same instant, and concurrent writers are unaffected and unblocked.
//!
//! # What a backup contains
//!
//! Eleven tables, the ones a restored node cannot rebuild for itself, including
//! secondary index entries: `META`, `DATABASES`, `COLLECTIONS`, `DOCS`,
//! `INDEX_ENTRIES`, `OPLOG`, `OPLOG_ARRIVAL`, `OPLOG_ARRIVAL_SEQ`,
//! `DROP_FACTS`, `ENDED_MARKS`, `REGISTER_DROPS`, `OPLOG_VERSIONS`, `OPLOG_FIGURE` and `INDEXES_DROPPED`. The other ten
//! are node-local or derived and are left out: the live counts and digests and
//! the marks they are current through, `UNIQUE_VIOLATIONS`, `VECTOR_VERIFIED`
//! and `SNAPSHOT_PROGRESS`, which the first open rebuilds or a restore must not
//! carry, `OPLOG_WITNESSED` and `OPLOG_COLLECTED`, which the first open derives,
//! and `OPLOG_HELD` (ADR-160), which [`restore`] derives itself from the backup's
//! own vector (ADR-244). `every_table_is_either_carried_by_a_backup_or_named_as_not`
//! makes a new table in `tables.rs` say which it is. The tag list below is
//! hand-written in both directions, so a table added to it makes every backup
//! this build writes unrestorable by an older one.
//!
//! With the log goes `OPLOG_UNAPPLIED`, the marks of the entries it keeps that
//! the source never applied: a restored member that lost them would hand every
//! one to its change streams.
//!
//! Index entries are derivable
//! from documents, so omitting them would make backups smaller — and would make
//! a restore's correctness depend on replaying index maintenance exactly, which
//! is the part most likely to change between versions. Copying them keeps a
//! restore a *transcription* rather than a re-derivation.
//!
//! It also carries the node identity. That is deliberate and has a sharp edge —
//! see [`restore`].
//!
//! # Format
//!
//! An explicit byte layout with a leading version, for the reason ADR-003 gives
//! for the on-disk records: a backup that a future version cannot read is a
//! backup that does not exist, and a format defined by a serde derive changes
//! when a dependency does.
//!
//! ```text
//!   magic "KIMMYBK1"     8 bytes
//!   format version       u8
//!   node id              16 bytes
//!   created (ms)         u64 big-endian
//!   records              (tag u8, key len u32, key, value len u32, value)*
//!   end                  tag 0xFF
//! ```
//!
//! Keys are written as their raw component bytes and reassembled on restore, so
//! the format does not depend on redb's key encoding staying stable either.

use std::io::{Read, Write};
use std::path::Path;

use kimmy_core::NodeId;
use redb::{Database, ReadableDatabase};
use tracing::info;

use crate::engine::Engine;
use crate::error::{Result, StorageError};
use crate::tables;
use crate::walk::{WalkScope, open_walk_table_if_exists};

const MAGIC: &[u8; 8] = b"KIMMYBK1";
const FORMAT: u8 = 1;
const END: u8 = 0xFF;

// One tag per table. Never reuse a number for a different table: a backup
// written by an older version has to keep meaning what it meant.
const T_META: u8 = 1;
const T_DATABASES: u8 = 2;
const T_COLLECTIONS: u8 = 3;
const T_DOCS: u8 = 4;
const T_INDEX_ENTRIES: u8 = 5;
const T_OPLOG: u8 = 6;
const T_OPLOG_ARRIVAL: u8 = 7;
const T_OPLOG_ARRIVAL_SEQ: u8 = 8;
const T_OPLOG_VERSIONS: u8 = 10;
const T_INDEXES_DROPPED: u8 = 11;
const T_MISSING_THROUGH: u8 = 12;
// The register: the events in effect and the ones ahead of their position, the stage rows and the post-drop rows, copied as
// stored and checked together at the restore.
const T_REGISTER: u8 = 13;
const T_REGISTER_INFO: u8 = 14;
const T_REGISTER_STAGES: u8 = 15;
const T_REGISTER_POST: u8 = 16;
// The names table and the base options (ADR-272), copied as stored and checked at the restore: the names of every physical the
// register has a row for, and the options a creation fixed for every collection.
const T_REGISTER_NAMES: u8 = 17;
const T_COLLECTION_BASE_OPTIONS: u8 = 18;
// The entries of the log the source never applied: without it, a restored member would hand its consumers every one.
const T_OPLOG_UNAPPLIED: u8 = 19;
// The figure (ADR-282): what a shown event with no record standing adds to H, kept where it
// differs from the version vector. It cannot be worked out again from the log, whose entries retention removes while
// the vector keeps their stamps, so a restored member reads it here. It changes the backup's format; 0.62.0 is a wipe
// release, so no older backup is read.
const T_OPLOG_FIGURE: u8 = 20;
// What ended a collection (the drop facts, the ended marks and the register's drop rows), copied as stored and checked together at the
// restore: the register's mark is recomputed from the rows the backup carries and compared, and no other mark is.
const T_DROP_FACTS: u8 = 21;
const T_ENDED_MARKS: u8 = 22;
const T_REGISTER_DROPS: u8 = 23;
// The removal records of the vector collections: what this member removed of each document's vectors, which a rewind
// to a time before the removal reads to put the rows back. Tags 21 to 23 belong to another unit of the release.
const T_VECTOR_REMOVALS: u8 = 24;
// Durable pending register repair records created at confirmation of a register finding or door stop.
const T_REGISTER_REPAIR_RECORDS: u8 = 25;
// The vector records held aside and the documents they are of (`vector_aside`): their entries are covered by this member's
// vectors, so no member sends them again, and a restore that dropped them would lose them for good.
const T_VECTOR_ASIDE: u8 = 26;
const T_VECTOR_ASIDE_DOCS: u8 = 27;
// A swap's loss records (ADR-272, decision 8): the ones in effect and the ones held in position until their physical is buried here,
// each judged at the restore. A restored member reports what this one reported, and no more.
const T_OUT_LOSS_RECORDS: u8 = 28;
const T_OUT_LOSS_PENDING: u8 = 29;
const T_OUT_RETAINED_VERSIONS: u8 = 30;
const T_OUT_LATE_FROM: u8 = 31;

/// What a backup or restore moved.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BackupInfo {
    pub node: Option<NodeId>,
    pub created_ms: u64,
    pub records: usize,
    pub bytes: usize,
}

fn write_record(out: &mut impl Write, tag: u8, key: &[u8], value: &[u8]) -> Result<usize> {
    let io = |e: std::io::Error| StorageError::Database(format!("writing a backup: {e}"));
    out.write_all(&[tag]).map_err(io)?;
    out.write_all(&(key.len() as u32).to_be_bytes()).map_err(io)?;
    out.write_all(key).map_err(io)?;
    out.write_all(&(value.len() as u32).to_be_bytes()).map_err(io)?;
    out.write_all(value).map_err(io)?;
    Ok(1 + 4 + key.len() + 4 + value.len())
}

/// Length-prefix a component so a composite key can be split again.
fn push_part(out: &mut Vec<u8>, part: &[u8]) {
    out.extend_from_slice(&(part.len() as u32).to_be_bytes());
    out.extend_from_slice(part);
}

fn take_part<'a>(input: &mut &'a [u8]) -> Result<&'a [u8]> {
    if input.len() < 4 {
        return Err(StorageError::Database("truncated key in backup".into()));
    }
    let (len, rest) = input.split_at(4);
    let len = u32::from_be_bytes(len.try_into().expect("4 bytes")) as usize;
    if rest.len() < len {
        return Err(StorageError::Database("truncated key component in backup".into()));
    }
    let (part, rest) = rest.split_at(len);
    *input = rest;
    Ok(part)
}

/// Refuse `backup_to` while this member holds any parked register event at or below its
/// witnessed vector (a backup taken in that state would be refused on restore).
fn check_no_covered_parked_event(txn: &redb::ReadTransaction) -> Result<()> {
    let witnessed = Engine::read_versions_in(txn, tables::OPLOG_WITNESSED)?;
    if let Some(stamp) = crate::register::first_parked_at_or_below(txn, &witnessed)? {
        return Err(StorageError::ParkedRegisterEventCovered { stamp });
    }
    Ok(())
}

impl Engine {
    /// Stream a consistent backup.
    ///
    /// Runs in a read transaction, so writers keep working and every table is
    /// read as of the same instant. Ends at the stop `scope` names with
    /// [`StorageError::Stopping`], before its `END` marker, so what it wrote
    /// reads as a truncated backup and is never restored as a whole one.
    pub fn backup_to(&self, out: &mut impl Write, scope: WalkScope) -> Result<BackupInfo> {
        let io = |e: std::io::Error| StorageError::Database(format!("writing a backup: {e}"));
        let created_ms = crate::engine::physical_now_ms();
        let node = self.node_id();

        // One read transaction for the whole walk. Opened before writing any header bytes so
        // a refused backup (e.g. a parked register event at or below the witnessed vector) leaves
        // `out` untouched.
        let txn = self.db().begin_read()?;
        check_no_covered_parked_event(&txn)?;
        let walk = self.walk(scope);

        out.write_all(MAGIC).map_err(io)?;
        out.write_all(&[FORMAT]).map_err(io)?;
        out.write_all(&node.to_bytes()).map_err(io)?;
        out.write_all(&created_ms.to_be_bytes()).map_err(io)?;
        let mut bytes = 8 + 1 + 16 + 8;
        let mut records = 0usize;

        macro_rules! simple {
            ($tag:expr, $table:expr, $keybytes:expr) => {
                simple!($tag, $table, $keybytes, |_: &[u8]| true)
            };
            ($tag:expr, $table:expr, $keybytes:expr, $carried:expr) => {{
                // A table absent from a database that never used it is not an
                // error; a fresh node has never written some of these.
                if let Some(t) = open_walk_table_if_exists(&txn, $table, walk)? {
                    for entry in t.iter()? {
                        let (k, v) = entry?;
                        #[allow(clippy::redundant_closure_call)]
                        let key = ($keybytes)(k.value());
                        #[allow(clippy::redundant_closure_call)]
                        if !($carried)(&key) {
                            continue;
                        }
                        bytes += write_record(out, $tag, &key, v.value())?;
                        records += 1;
                    }
                }
            }};
        }

        // META first, always: a restore reads the leading META records before
        // it creates a file, to refuse a newer schema with nothing written
        // (ADR-190). `meta_leads_the_backup_stream` pins the order.
        // Without what it says of the commit log, which is this store's own and in no backup (ADR-305).
        simple!(T_META, tables::META, |k: &str| k.as_bytes().to_vec(), |key: &[u8]| {
            !tables::META_WAL.iter().any(|wal| wal.as_bytes() == key)
        });
        simple!(T_DATABASES, tables::DATABASES, |k: &str| k.as_bytes().to_vec());
        simple!(T_COLLECTIONS, tables::COLLECTIONS, |k: (&str, &str)| {
            let mut out = Vec::new();
            push_part(&mut out, k.0.as_bytes());
            push_part(&mut out, k.1.as_bytes());
            out
        });
        simple!(T_DOCS, tables::DOCS, |k: (u64, &[u8])| {
            let mut out = k.0.to_be_bytes().to_vec();
            out.extend_from_slice(k.1);
            out
        });
        // What a document no longer holds as an entry: a restored member must not forget what its oplog collected,
        // or a rewind would take a document with a collected prefix for complete (`missing.rs`).
        simple!(T_MISSING_THROUGH, tables::MISSING_THROUGH, |k: (u64, &[u8])| {
            let mut out = k.0.to_be_bytes().to_vec();
            out.extend_from_slice(k.1);
            out
        });
        simple!(T_OPLOG, tables::OPLOG, <[u8]>::to_vec);
        simple!(T_OPLOG_ARRIVAL, tables::OPLOG_ARRIVAL, |k: u64| k.to_be_bytes().to_vec());
        simple!(T_OPLOG_VERSIONS, tables::OPLOG_VERSIONS, <[u8]>::to_vec);
        simple!(T_OPLOG_FIGURE, tables::OPLOG_FIGURE, <[u8]>::to_vec);
        simple!(T_VECTOR_REMOVALS, tables::VECTOR_REMOVALS, <[u8]>::to_vec);
        simple!(T_REGISTER_REPAIR_RECORDS, tables::REGISTER_REPAIR_RECORDS, |k: u64| {
            k.to_be_bytes().to_vec()
        });
        simple!(T_VECTOR_ASIDE, tables::VECTOR_ASIDE, |k: (u64, &[u8])| {
            let mut out = k.0.to_be_bytes().to_vec();
            out.extend_from_slice(k.1);
            out
        });
        simple!(T_VECTOR_ASIDE_DOCS, tables::VECTOR_ASIDE_DOCS, |k: (u64, &[u8])| {
            let mut out = k.0.to_be_bytes().to_vec();
            out.extend_from_slice(k.1);
            out
        });
        // An index tombstone travels for the reason a collection's does: a
        // restore that forgot it would rebuild the index on the next replay
        // of its creation (ADR-123).
        simple!(T_INDEXES_DROPPED, tables::INDEXES_DROPPED, |k: (u64, u32)| {
            let mut out = k.0.to_be_bytes().to_vec();
            out.extend_from_slice(&k.1.to_be_bytes());
            out
        });

        // The register, by the one module that opens its tables: a restored member answers for a swapped name as this one did.
        for (tag, which) in [
            (T_REGISTER, crate::register::Carried::Register),
            (T_REGISTER_INFO, crate::register::Carried::Info),
            (T_REGISTER_STAGES, crate::register::Carried::Stages),
            (T_REGISTER_POST, crate::register::Carried::Post),
            (T_REGISTER_NAMES, crate::register::Carried::Names),
            (T_COLLECTION_BASE_OPTIONS, crate::register::Carried::Options),
        ] {
            for (key, value) in crate::register::carried_rows(&txn, which)? {
                bytes += write_record(out, tag, &key, &value)?;
                records += 1;
            }
        }

        for (tag, which) in [
            (T_OUT_LOSS_RECORDS, crate::out_loss::Carried::Records),
            (T_OUT_LOSS_PENDING, crate::out_loss::Carried::Pending),
        ] {
            for (key, value) in crate::out_loss::carried_rows(&txn, which)? {
                bytes += write_record(out, tag, &key, &value)?;
                records += 1;
            }
        }

        for (key, value) in crate::out_retained::carried_rows(&txn)? {
            bytes += write_record(out, T_OUT_RETAINED_VERSIONS, &key, &value)?;
            records += 1;
        }

        for (key, value) in crate::out_loss::backup_late_from_rows(&txn)? {
            bytes += write_record(out, T_OUT_LATE_FROM, &key, &value)?;
            records += 1;
        }

        for (tag, which) in [
            (T_DROP_FACTS, crate::ended_marks::Carried::Facts),
            (T_ENDED_MARKS, crate::ended_marks::Carried::Marks),
            (T_REGISTER_DROPS, crate::ended_marks::Carried::RegisterDrops),
        ] {
            for (key, value) in crate::ended_marks::carried_rows(&txn, which)? {
                bytes += write_record(out, tag, &key, &value)?;
                records += 1;
            }
        }

        // Value types that are not `&[u8]` need their own arm.
        if let Some(t) = open_walk_table_if_exists(&txn, tables::OPLOG_ARRIVAL_SEQ, walk)? {
            for entry in t.iter()? {
                let (k, v) = entry?;
                bytes +=
                    write_record(out, T_OPLOG_ARRIVAL_SEQ, k.value(), &v.value().to_be_bytes())?;
                records += 1;
            }
        }

        if let Some(t) = open_walk_table_if_exists(&txn, tables::OPLOG_UNAPPLIED, walk)? {
            for entry in t.iter()? {
                let (k, _) = entry?;
                bytes += write_record(out, T_OPLOG_UNAPPLIED, k.value(), &[])?;
                records += 1;
            }
        }

        if let Some(t) = open_walk_table_if_exists(&txn, tables::INDEX_ENTRIES, walk)? {
            for entry in t.iter()? {
                let (k, _) = entry?;
                let (coll, index, key, id) = k.value();
                let mut composed = Vec::new();
                composed.extend_from_slice(&coll.to_be_bytes());
                composed.extend_from_slice(&index.to_be_bytes());
                push_part(&mut composed, key);
                push_part(&mut composed, id);
                bytes += write_record(out, T_INDEX_ENTRIES, &composed, &[])?;
                records += 1;
            }
        }

        out.write_all(&[END]).map_err(io)?;
        out.flush().map_err(io)?;
        bytes += 1;

        info!(records, bytes, %node, "wrote a backup");
        Ok(BackupInfo { node: Some(node), created_ms, records, bytes })
    }
}

/// Restore a backup into a **new** database file.
///
/// # Offline, and into a fresh path
///
/// redb allows one process to hold a database, so a restore cannot run against
/// a live node. Requiring a path that does not exist is deliberate on top of
/// that: a restore that overwrites in place turns a mistyped filename into data
/// loss, and the operator who wanted an overwrite can remove the file
/// themselves, having thought about it.
///
/// # The node identity comes back with it
///
/// The identity is the tiebreak half of every write's stamp, so a node that
/// restores under a *new* identity becomes a stranger to its own history:
/// last-writer-wins comparisons against its old writes change meaning. The
/// backup therefore carries it and a restore keeps it.
///
/// The sharp edge is that restoring one backup onto **two** nodes puts the same
/// identity on both, and the cluster then has two members it cannot tell apart
/// — which breaks the tiebreak that makes convergence deterministic. Restore is
/// for replacing a node, not for cloning one. Cloning needs a fresh identity,
/// and there is deliberately no flag for it here: it would be one keystroke
/// between "recover" and "corrupt the cluster's identity space".
///
/// # What the restored member claims
///
/// Its servable vector is the backup's, and the first open raises it over
/// nothing: every oplog entry above that vector for its origin is marked held
/// (`OPLOG_HELD`), in the restore's own transaction, as the member the backup
/// came from held it. Those are the entries a snapshot page or a repair wrote
/// as state, and the member takes the history around them again, by entries or
/// by a snapshot (ADR-244).
pub fn restore(path: &Path, input: &mut impl Read) -> Result<BackupInfo> {
    restore_with(path, input, &crate::format::BuildVersions::ours())
}

/// [`restore`], as a build with `build`'s versions. A backup is logical, so the
/// restored file is this build's redb writing it, whatever wrote the store the
/// backup came from; the sidecar says so (ADR-190).
pub fn restore_with(
    path: &Path,
    input: &mut impl Read,
    build: &crate::format::BuildVersions,
) -> Result<BackupInfo> {
    if path.exists() {
        return Err(StorageError::Database(format!(
            "{} already exists; restore writes a new database rather than overwriting one",
            path.display()
        )));
    }
    // A store that starts beside another one's commit log is refused, or takes it for its own to overwrite.
    let log = crate::commit_log::directory(path);
    if log.exists() {
        return Err(StorageError::Database(format!(
            "{} already exists, the commit log of a store that was here. It may hold acknowledged writes that are nowhere \
             else; restore into an empty directory, or move it away first",
            log.display()
        )));
    }
    // Written to a temporary path beside the target and published at it (a hard link, which never replaces an existing target) after every
    // check has passed: on any error, a stream cut mid-way or a backup a check refuses, the temporary file is removed and the target never
    // exists half-written.
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(".restoring");
    let temp = path.with_file_name(name);
    let _ = std::fs::remove_file(&temp);
    let outcome = restore_to_temp(path, &temp, input, build);
    if outcome.is_err() {
        let _ = std::fs::remove_file(&temp);
    }
    outcome
}

/// Publish the restored store at `path`: a hard link of the temporary file, which fails if `path` exists (a rename would replace it), so a
/// target that appeared since the check at the top of the restore, a concurrent restore's, is never overwritten. The temporary name is
/// removed once the link is made. On a link failure the error is returned and the caller removes the temporary file. A file system that
/// cannot make a hard link in the data directory cannot publish a restore: the error says where.
fn publish(temp: &Path, path: &Path) -> Result<()> {
    #[cfg(test)]
    {
        let hook = BEFORE_PUBLISH.with(|hook| hook.borrow_mut().take());
        if let Some(hook) = hook {
            hook();
        }
    }
    std::fs::hard_link(temp, path).map_err(|e| {
        StorageError::Database(format!(
            "publishing the restored store at {}: {e}; nothing was restored",
            path.display()
        ))
    })?;
    // the temporary name has done its work; a leftover link is removed by the next restore's start and is never the store
    let _ = std::fs::remove_file(temp);
    Ok(())
}

// A test hook: runs once, on this thread, after every check has passed and before the store is published.
#[cfg(test)]
thread_local! {
    static BEFORE_PUBLISH: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn before_publish_for_tests(hook: impl FnOnce() + 'static) {
    BEFORE_PUBLISH.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
}

fn restore_to_temp(
    path: &Path,
    temp: &Path,
    input: &mut impl Read,
    build: &crate::format::BuildVersions,
) -> Result<BackupInfo> {
    let io = |e: std::io::Error| StorageError::Database(format!("reading a backup: {e}"));

    // The magic is checked before anything else is read, and separately, so
    // that a file which is simply *not a backup* says so. Reading the whole
    // header first meant a short file failed with "failed to fill whole
    // buffer" — accurate, useless, and the likeliest mistake here is pointing
    // at the wrong file rather than a corrupt one.
    let mut magic = [0u8; 8];
    input.read_exact(&mut magic).map_err(|_| {
        StorageError::Database(
            "not a KimmyDB backup: the file is too short to have a header".into(),
        )
    })?;
    if &magic != MAGIC {
        return Err(StorageError::Database(
            "not a KimmyDB backup (bad magic); check the file is the one you meant".into(),
        ));
    }

    let mut header = [0u8; 1 + 16 + 8];
    input.read_exact(&mut header).map_err(io)?;
    let header = {
        let mut full = [0u8; 8 + 1 + 16 + 8];
        full[..8].copy_from_slice(&magic);
        full[8..].copy_from_slice(&header);
        full
    };
    if header[8] != FORMAT {
        return Err(StorageError::Database(format!(
            "backup format version {} is not supported by this build (expected {FORMAT})",
            header[8]
        )));
    }
    let node = NodeId::from_bytes(header[9..25].try_into().expect("16 bytes"));
    let created_ms = u64::from_be_bytes(header[25..33].try_into().expect("8 bytes"));

    // META comes first in every backup, so its records are read before the
    // file is created: a backup of a newer schema is refused with nothing
    // written (ADR-190). They are buffered and restored with the rest.
    let mut pending = std::collections::VecDeque::new();
    let mut ended = false;
    loop {
        let mut tag = [0u8; 1];
        input.read_exact(&mut tag).map_err(io)?;
        if tag[0] == END {
            ended = true;
            break;
        }
        let key = read_chunk(input)?;
        let value = read_chunk(input)?;
        let is_meta = tag[0] == T_META;
        pending.push_back((tag[0], key, value));
        if !is_meta {
            break;
        }
    }
    let schema = pending
        .iter()
        .find(|(tag, key, _)| {
            *tag == T_META && key.as_slice() == tables::META_FORMAT_VERSION.as_bytes()
        })
        .and_then(|(_, _, value)| value.first().copied());
    // Every backup a build writes records its schema, and one with none is damaged or was not made by a build: nothing would
    // say which steps it needs.
    let Some(schema) = schema else {
        return Err(StorageError::Database(
            "the backup records no storage schema, so it was not written by a KimmyDB build or is damaged; \
             nothing was restored"
                .into(),
        ));
    };
    if schema > build.schema {
        return Err(StorageError::UnsupportedFormat { found: schema, expected: build.schema });
    }
    if schema < build.schema && !crate::migrate::upgrades(schema, build) {
        return Err(StorageError::RefusedStore {
            kind: crate::error::RefusedKind::Older,
            why: format!(
                "the backup was written under storage schema {schema} (this build: {}), and \
                 nothing was restored. {}",
                build.schema,
                crate::migrate::no_upgrade_of(schema)
            ),
        });
    }

    // A new file, which no check before it could read (ADR-190).
    #[allow(clippy::disallowed_methods)]
    let db = Database::create(temp)?;
    let mut records = 0usize;
    let mut bytes = header.len();
    let mut marked = 0usize;

    {
        let txn = crate::capture::Unlogged::new(db.begin_write()?);
        // Opened up front so that an empty backup still produces a database
        // with the shape a node expects, rather than one missing tables.
        {
            let mut meta = txn.open_table(tables::META)?;
            let mut databases = txn.open_table(tables::DATABASES)?;
            let mut collections = txn.open_table(tables::COLLECTIONS)?;
            let mut docs = txn.open_table(tables::DOCS)?;
            let mut index_entries = txn.open_table(tables::INDEX_ENTRIES)?;
            let mut oplog = txn.open_table(tables::OPLOG)?;
            let mut arrival = txn.open_table(tables::OPLOG_ARRIVAL)?;
            let mut arrival_seq = txn.open_table(tables::OPLOG_ARRIVAL_SEQ)?;
            let mut versions = txn.open_table(tables::OPLOG_VERSIONS)?;
            let mut figure = txn.open_table(tables::OPLOG_FIGURE)?;
            let mut indexes_dropped = txn.open_table(tables::INDEXES_DROPPED)?;
            let mut missing = txn.open_table(tables::MISSING_THROUGH)?;
            let mut unapplied = txn.open_table(tables::OPLOG_UNAPPLIED)?;
            let mut removals = txn.open_table(tables::VECTOR_REMOVALS)?;
            let mut repair_records = txn.open_table(tables::REGISTER_REPAIR_RECORDS)?;
            let mut aside = txn.open_table(tables::VECTOR_ASIDE)?;
            let mut documents_aside = txn.open_table(tables::VECTOR_ASIDE_DOCS)?;
            crate::register::open_tables(&txn)?;
            crate::ended_marks::open_tables(&txn)?;

            loop {
                let (tag, key, value) = match pending.pop_front() {
                    Some(record) => record,
                    None if ended => break,
                    None => {
                        let mut tag = [0u8; 1];
                        input.read_exact(&mut tag).map_err(io)?;
                        if tag[0] == END {
                            break;
                        }
                        (tag[0], read_chunk(input)?, read_chunk(input)?)
                    }
                };
                bytes += 1 + 8 + key.len() + value.len();
                records += 1;

                match tag {
                    // The redb that wrote the source file says nothing about
                    // this one, which this build's redb writes; it is recorded
                    // below as this build's (ADR-190).
                    T_META if key.as_slice() == crate::format::META_REDB_VERSION.as_bytes() => {}
                    // And the tombstone horizon of the source: the restoring build writes
                    // the sidecar, so a stale key would look current. The restored store
                    // starts with none, which the first open reads as its own start time
                    // (design 13.1). The restored identity has forgotten every delete it
                    // applied after the backup, and nothing else covers one no peer holds.
                    T_META
                        if key.as_slice() == crate::tables::META_TOMBSTONE_HORIZON.as_bytes() => {}
                    // The source's epoch: a restored store is a new incarnation. Its first open
                    // finds no row and mints one, so what the restore threw away stays owed
                    // under the old epoch and the new writes cannot be mistaken for it.
                    T_META if key.as_slice() == crate::tables::META_EPOCH.as_bytes() => {}
                    // And the epoch the source was founded with: the restored store was founded
                    // by nobody, so the mistaken-restore guard runs on it (ADR-274).
                    T_META if key.as_slice() == crate::tables::META_FOUNDING_EPOCH.as_bytes() => {}
                    // The marker that `LOSS_PENDING` was built from the oplog: the table is not carried, so
                    // the restored store must build it again at its first open.
                    T_META
                        if key.as_slice() == crate::tables::META_LOSS_PENDING_BUILT.as_bytes() => {}
                    // What a source said of its commit log. No build writes these into a backup.
                    T_META
                        if tables::META_WAL.iter().any(|wal| wal.as_bytes() == key.as_slice()) => {}
                    T_META => {
                        meta.insert(as_str(&key)?, value.as_slice())?;
                    }
                    T_DATABASES => {
                        databases.insert(as_str(&key)?, value.as_slice())?;
                    }
                    T_COLLECTIONS => {
                        let mut rest = key.as_slice();
                        let db_name = take_part(&mut rest)?.to_vec();
                        let coll = take_part(&mut rest)?.to_vec();
                        collections
                            .insert((as_str(&db_name)?, as_str(&coll)?), value.as_slice())?;
                    }
                    T_DOCS => {
                        let (id, rest) = split_u64(&key)?;
                        docs.insert((id, rest), value.as_slice())?;
                    }
                    T_MISSING_THROUGH => {
                        let (id, rest) = split_u64(&key)?;
                        missing.insert((id, rest), value.as_slice())?;
                    }
                    T_VECTOR_ASIDE => {
                        let (id, rest) = split_u64(&key)?;
                        let row =
                            crate::vector_aside::restored_row(&value, crate::physical_now_ms())?;
                        aside.insert((id, rest), row.as_slice())?;
                    }
                    T_VECTOR_ASIDE_DOCS => {
                        let (id, rest) = split_u64(&key)?;
                        documents_aside.insert((id, rest), value.as_slice())?;
                    }
                    T_INDEX_ENTRIES => {
                        let (coll, rest) = split_u64(&key)?;
                        if rest.len() < 4 {
                            return Err(StorageError::Database("truncated index key".into()));
                        }
                        let (idx, mut rest) = rest.split_at(4);
                        let index_id = u32::from_be_bytes(idx.try_into().expect("4 bytes"));
                        let entry_key = take_part(&mut rest)?;
                        let doc_id = take_part(&mut rest)?;
                        index_entries.insert((coll, index_id, entry_key, doc_id), ())?;
                    }
                    T_OPLOG => {
                        oplog.insert(key.as_slice(), value.as_slice())?;
                    }
                    T_OPLOG_ARRIVAL => {
                        let (seq, _) = split_u64(&key)?;
                        arrival.insert(seq, value.as_slice())?;
                    }
                    T_OPLOG_ARRIVAL_SEQ => {
                        if value.len() != 8 {
                            return Err(StorageError::Database("bad arrival sequence".into()));
                        }
                        let seq = u64::from_be_bytes(value.as_slice().try_into().expect("8 bytes"));
                        arrival_seq.insert(key.as_slice(), seq)?;
                    }
                    T_OPLOG_UNAPPLIED => {
                        unapplied.insert(key.as_slice(), ())?;
                    }
                    T_OPLOG_VERSIONS => {
                        versions.insert(key.as_slice(), value.as_slice())?;
                    }
                    T_OPLOG_FIGURE => {
                        figure.insert(key.as_slice(), value.as_slice())?;
                    }
                    T_VECTOR_REMOVALS => {
                        removals.insert(key.as_slice(), value.as_slice())?;
                    }
                    T_INDEXES_DROPPED => {
                        let (coll, rest) = split_u64(&key)?;
                        if rest.len() != 4 {
                            return Err(StorageError::Database("bad index tombstone key".into()));
                        }
                        let index_id = u32::from_be_bytes(rest.try_into().expect("4 bytes"));
                        indexes_dropped.insert((coll, index_id), value.as_slice())?;
                    }
                    T_REGISTER => crate::register::restore_row(
                        &txn,
                        crate::register::Carried::Register,
                        &key,
                        &value,
                    )?,
                    T_REGISTER_INFO => crate::register::restore_row(
                        &txn,
                        crate::register::Carried::Info,
                        &key,
                        &value,
                    )?,
                    T_REGISTER_STAGES => crate::register::restore_row(
                        &txn,
                        crate::register::Carried::Stages,
                        &key,
                        &value,
                    )?,
                    T_REGISTER_POST => crate::register::restore_row(
                        &txn,
                        crate::register::Carried::Post,
                        &key,
                        &value,
                    )?,
                    T_REGISTER_NAMES => crate::register::restore_row(
                        &txn,
                        crate::register::Carried::Names,
                        &key,
                        &value,
                    )?,
                    T_DROP_FACTS => crate::ended_marks::restore_row(
                        &txn,
                        crate::ended_marks::Carried::Facts,
                        &key,
                        &value,
                    )?,
                    T_ENDED_MARKS => crate::ended_marks::restore_row(
                        &txn,
                        crate::ended_marks::Carried::Marks,
                        &key,
                        &value,
                    )?,
                    T_REGISTER_DROPS => crate::ended_marks::restore_row(
                        &txn,
                        crate::ended_marks::Carried::RegisterDrops,
                        &key,
                        &value,
                    )?,
                    T_COLLECTION_BASE_OPTIONS => crate::register::restore_row(
                        &txn,
                        crate::register::Carried::Options,
                        &key,
                        &value,
                    )?,
                    T_OUT_LOSS_RECORDS => crate::out_loss::restore_row(
                        &txn,
                        crate::out_loss::Carried::Records,
                        &key,
                        &value,
                    )?,
                    T_OUT_LOSS_PENDING => crate::out_loss::restore_row(
                        &txn,
                        crate::out_loss::Carried::Pending,
                        &key,
                        &value,
                    )?,
                    T_OUT_RETAINED_VERSIONS => {
                        crate::out_retained::restore_row(&txn, &key, &value)?
                    }
                    T_OUT_LATE_FROM => crate::out_loss::restore_late_from_row(&txn, &key, &value)?,
                    T_REGISTER_REPAIR_RECORDS => crate::register_repair::restore_repair_record_row(
                        &mut repair_records,
                        &mut meta,
                        &key,
                        &value,
                    )?,
                    // A tag this build does not know means the backup came from
                    // a newer version. Skipping it would restore a database
                    // missing whatever that table held, silently.
                    other => {
                        return Err(StorageError::Database(format!(
                            "backup contains table {other}, which this build does not know; \
                             restore with the version that wrote it"
                        )));
                    }
                }
            }
        }
        // A backup of the previous release's schema is upgraded here, by the steps an open of its store runs, in the same
        // transaction and before anything below decodes a row, so the held marks and the checks read the rows this build reads,
        // and the store is published at this build's schema (ADR-286). The row handlers above run before it, on the previous
        // release's rows, and accept them as they are. A step meets a store that holds only the carried tables, and treats an
        // uncarried table it finds missing or empty as normal.
        crate::migrate::upgrade_in(&txn, schema, build)?;
        {
            let versions = txn.open_table(tables::OPLOG_VERSIONS)?;
            let oplog = txn.open_table(tables::OPLOG)?;
            let mut meta = txn.open_table(tables::META)?;
            // The held marks, re-derived from the backup's own vector (ADR-244).
            // A backup does not carry `OPLOG_HELD`, and the open's walk raises
            // both vectors over every unmarked entry, so without this a row the
            // source held as state (a snapshot page's, a repair's) became
            // coverage: the restored member's pulls started past whatever the
            // origin wrote below it, and never took it. The backup was read in
            // one transaction of a member whose writers keep invariant I, so
            // every entry above its servable vector for its origin was marked
            // there; marking exactly those keeps I on the restored store, and its
            // first open raises nothing. A mark the source kept on an entry at or
            // below its vector withheld nothing, and is not carried.
            let vector = {
                let mut vector = kimmy_core::VersionVector::new();
                for row in redb::ReadableTable::iter(&versions)? {
                    let (node, hlc) = row?;
                    let origin: [u8; kimmy_core::Origin::LEN] =
                        node.value().try_into().map_err(|_| {
                            StorageError::Database(
                                "a version vector key in the backup is not an origin".into(),
                            )
                        })?;
                    let hlc: [u8; kimmy_core::HLC_ENCODED_LEN] =
                        hlc.value().try_into().map_err(|_| {
                            StorageError::Database(
                                "a version vector value in the backup is not a stamp".into(),
                            )
                        })?;
                    vector.insert(
                        kimmy_core::Origin::from_bytes(origin),
                        kimmy_core::Hlc::from_bytes(hlc),
                    );
                }
                vector
            };
            let mut held = txn.open_table(tables::OPLOG_HELD)?;
            for row in redb::ReadableTable::iter(&oplog)? {
                let (key, _) = row?;
                let stamp = crate::codec::decode_oplog_key(key.value())?;
                if stamp.hlc > vector.get(stamp.origin()) {
                    held.insert(key.value(), ())?;
                    marked += 1;
                }
            }
            // The redb version, in the same commit as the schema the data holds
            // (the source's own record was skipped above): a stop after this
            // commit leaves a store that opens, never a schema without it.
            meta.insert(
                crate::format::META_REDB_VERSION,
                format!("{}.{}", build.redb.0, build.redb.1).as_bytes(),
            )?;
        }
        // Judged whole, after every record is in and before anything is committed: a damaged or hand-made backup is refused by the check's
        // own message, and the temporary file the caller removes is the only thing that was written. The restore itself runs
        // no settle pass and sets no purge deferral: it transcribes.
        crate::register::check_restored(&txn)?;
        crate::ended_marks::check_restored(&txn)?;
        txn.commit()?;
    }
    // The sidecar is regenerated, never carried: this build's redb wrote the
    // file, and the schema is what the restored META says (ADR-190). The
    // backup format does not change. META already records this build's redb,
    // written in the data commit above.
    let schema = crate::migrate::stored_version(&db)?.unwrap_or(0);
    // Closed, and only then published: the target never exists half-written
    drop(db);
    publish(temp, path)?;
    // The sidecar is written AFTER the store is published, and by the sidecar's own temporary and rename. If this write fails the store at
    // the target is complete and the restore reports the error: the next open finds a clean store with no sidecar, checks it by the schema
    // and the redb version its META records (this build's, written above), and writes the sidecar then, with `written_by` unknown, as it does
    // for any store without one (which also resets the tombstone horizon, and a restore carries none). A second restore into the same path is
    // refused, because the target exists. It is written after and not before because a sidecar written for the target before it is ours
    // could overwrite the sidecar of a store another restore published there.
    crate::format::write_sidecar(path, &crate::format::stamp(schema, build))?;

    info!(records, bytes, held = marked, %node, path = %path.display(), "restored a backup");
    Ok(BackupInfo { node: Some(node), created_ms, records, bytes })
}

fn read_chunk(input: &mut impl Read) -> Result<Vec<u8>> {
    let mut len = [0u8; 4];
    input
        .read_exact(&mut len)
        .map_err(|e| StorageError::Database(format!("reading a backup: {e}")))?;
    let len = u32::from_be_bytes(len) as usize;
    let mut buf = vec![0u8; len];
    input
        .read_exact(&mut buf)
        .map_err(|e| StorageError::Database(format!("truncated backup: {e}")))?;
    Ok(buf)
}

fn as_str(bytes: &[u8]) -> Result<&str> {
    std::str::from_utf8(bytes)
        .map_err(|_| StorageError::Database("a name in the backup is not valid UTF-8".into()))
}

fn split_u64(key: &[u8]) -> Result<(u64, &[u8])> {
    if key.len() < 8 {
        return Err(StorageError::Database("truncated composite key in backup".into()));
    }
    let (head, rest) = key.split_at(8);
    Ok((u64::from_be_bytes(head.try_into().expect("8 bytes")), rest))
}

#[cfg(test)]
mod tests {
    use bson::doc;
    use kimmy_core::{DocId, MergePolicy, index_meta::IndexField};

    use super::*;

    fn field(path: &str) -> IndexField {
        IndexField { path: path.to_string(), descending: false }
    }

    /// A restore refuses a newer schema from the META records it reads before
    /// creating a file, so every META record must come before any other.
    #[test]
    fn meta_leads_the_backup_stream() {
        let (engine, _dir) = populated();
        let mut out = Vec::new();
        engine.backup_to(&mut out, crate::WalkScope::Request).unwrap();
        let mut rest = &out[8 + 1 + 16 + 8..];
        let mut tags = Vec::new();
        loop {
            let tag = rest[0];
            rest = &rest[1..];
            if tag == END {
                break;
            }
            tags.push(tag);
            read_chunk(&mut rest).unwrap();
            read_chunk(&mut rest).unwrap();
        }
        let metas = tags.iter().take_while(|&&t| t == T_META).count();
        assert!(metas > 0, "the backup carries META");
        assert!(tags[metas..].iter().all(|&t| t != T_META), "every META record leads: {tags:?}");
        assert!(metas < tags.len(), "and other tables follow it");
    }

    /// The tables a backup carries, by their name in `tables.rs`.
    const CARRIED: &[&str] = &[
        "META",
        "DATABASES",
        "COLLECTIONS",
        "DOCS",
        "INDEX_ENTRIES",
        "OPLOG",
        "OPLOG_ARRIVAL",
        "OPLOG_ARRIVAL_SEQ",
        "OPLOG_VERSIONS",
        "INDEXES_DROPPED",
        "MISSING_THROUGH",
        "REGISTER",
        "REGISTER_INFO",
        "REGISTER_STAGES",
        "REGISTER_POST",
        "REGISTER_NAMES",
        "COLLECTION_BASE_OPTIONS",
        "OPLOG_UNAPPLIED",
        "OPLOG_FIGURE",
        "DROP_FACTS",
        "ENDED_MARKS",
        "REGISTER_DROPS",
        "VECTOR_REMOVALS",
        "REGISTER_REPAIR_RECORDS",
        "VECTOR_ASIDE",
        "VECTOR_ASIDE_DOCS",
        "OUT_LOSS_RECORDS",
        "OUT_LOSS_PENDING",
        "OUT_RETAINED_VERSIONS",
        "OUT_LATE_FROM",
    ];

    /// The tables it does not, and why. Each is node-local or derived; the doc
    /// comment of each in `tables.rs` says which.
    const NOT_CARRIED: &[(&str, &str)] = &[
        ("LIVE_COUNTS", "a node-local count, rebuilt by the first open"),
        ("LIVE_COUNTS_THROUGH", "the position LIVE_COUNTS is current through"),
        ("LIVE_DIGESTS", "a node-local digest, rebuilt by the first open"),
        ("LIVE_DIGESTS_THROUGH", "the position LIVE_DIGESTS is current through"),
        ("OPLOG_WITNESSED", "derived from the oplog by the first open"),
        ("OPLOG_COLLECTED", "derived by the first open"),
        ("OPLOG_HELD", "re-derived by `restore` from the backup's vector (ADR-244)"),
        (
            "EPOCH_NEWEST",
            "learned from verified handshakes, never carried (D13, finding 9): another cluster's \
             newest epochs must not enter one that shares node ids",
        ),
        (
            "LOSS_PENDING",
            "node-local and short-lived: the loss entries a backup carries park again at open",
        ),
        ("UNIQUE_VIOLATIONS", "derived from the oplog"),
        (
            "REGISTER_VISIBLE",
            "derived from the register by the settle pass (ADR-272, the resolve row): a restored member answers by the computation until a pass writes it again",
        ),
        (
            "PURGE_NOT_BEFORE",
            "this member's own clock and requests (ADR-272, decision 5): a restore starts with no request in flight, so there is nothing to defer for",
        ),
        (
            "VECTOR_CLEANUP_DUE",
            "node-local pending vector cleanups for late chunks that arrived over a tombstone on this member",
        ),
        (
            "VECTOR_VERIFIED",
            "the record that the vector covers the oplog, which a restore can break",
        ),
        (
            "SNAPSHOT_PROGRESS",
            "the resume cursor of a pull in flight, which must not outlive its records",
        ),
        (
            "SNAPSHOT_CARRY_STAGE",
            "the rows a pull in flight has received and not yet merged, which live and die with its resume cursor",
        ),
    ];

    /// The names `source` declares as `pub const NAME: TableDefinition<..>`.
    fn declared_tables(source: &str) -> Vec<&str> {
        source
            .lines()
            .filter_map(|line| {
                let rest = line.strip_prefix("pub const ")?;
                let (name, ty) = rest.split_once(':')?;
                ty.trim_start().starts_with("TableDefinition").then_some(name)
            })
            .collect()
    }

    /// A table added to `tables.rs` is a decision about backups: carried, or
    /// named here as not and why. Without this, a new table silently stays out
    /// of every backup, and two documents said otherwise for months.
    #[test]
    fn every_table_is_either_carried_by_a_backup_or_named_as_not() {
        let declared = declared_tables(include_str!("tables.rs"));
        assert!(declared.len() >= 20, "premise: tables.rs declares its tables: {declared:?}");
        let classified: Vec<&str> =
            CARRIED.iter().copied().chain(NOT_CARRIED.iter().map(|(name, _)| *name)).collect();
        for name in &declared {
            assert!(
                classified.contains(name),
                "{name} is in tables.rs and neither carried by a backup nor listed as not: add \
                 it to CARRIED (with a tag and a read arm) or to NOT_CARRIED with the reason"
            );
        }
        for name in &classified {
            assert!(declared.contains(name), "{name} is classified here and not in tables.rs");
        }
        let mut sorted = classified.clone();
        sorted.sort();
        sorted.dedup();
        assert_eq!(sorted.len(), classified.len(), "a table is classified twice");
    }

    /// The write side reads exactly the carried tables, and the stream has a
    /// record for each of them, so CARRIED is neither stale nor aspirational.
    #[test]
    fn the_carried_tables_are_the_ones_the_backup_reads_and_writes() {
        let source = include_str!("backup.rs");
        let write_side = &source
            [source.find("pub fn backup_to").unwrap()..source.find("pub fn restore(").unwrap()];
        // The four register tables are read by `register::carried_rows`, the one module that opens them, through `Carried::table`: the
        // write side must name each of its variants, and the tables that function maps them to are counted as read.
        let registers = include_str!("register.rs");
        let from = registers.find("impl Carried {").unwrap();
        let carried_reads = &registers[from..from + registers[from..].find("\n}\n").unwrap()];
        for variant in ["Register", "Info", "Stages", "Post", "Names", "Options"] {
            assert!(
                write_side.contains(&format!("Carried::{variant}),")),
                "backup_to does not write the register's Carried::{variant}"
            );
        }
        // The three tables of what ended a collection are read by `ended_marks::carried_rows`, the one module that opens them: the write side
        // must name each of its variants, and the tables that function opens are counted as read.
        let ended = include_str!("ended_marks.rs");
        let from = ended.find("pub(crate) fn carried_rows(").unwrap();
        let ended_reads =
            &ended[from..from + ended[from..].find("/// One row of a backup").unwrap()];
        for variant in ["Facts", "Marks", "RegisterDrops"] {
            assert!(
                write_side.contains(&format!("ended_marks::Carried::{variant}),")),
                "backup_to does not write the ended marks' Carried::{variant}"
            );
        }
        // The two tables of a swap's loss records are read by `out_loss::carried_rows` through its own `Carried::table`, the same way.
        let losses = include_str!("out_loss.rs");
        let from = losses.find("impl Carried {").unwrap();
        let loss_reads = &losses[from..from + losses[from..].find("\n}\n").unwrap()];
        for variant in ["Records", "Pending"] {
            assert!(
                write_side.contains(&format!("out_loss::Carried::{variant}),")),
                "backup_to does not write the loss records' Carried::{variant}"
            );
        }
        let late_from_start = losses.find("pub(crate) fn backup_late_from_rows(").unwrap();
        let late_from_reads = &losses[late_from_start
            ..late_from_start + losses[late_from_start..].find("fn judge_late_from_row(").unwrap()];
        assert!(
            write_side.contains("out_loss::backup_late_from_rows("),
            "backup_to does not write OUT_LATE_FROM"
        );
        // The table of page versions kept for a buried collection is read by `out_retained::carried_rows`, the one module that opens it:
        // the write side must call it, and the table that function opens is counted as read.
        let retained = include_str!("out_retained.rs");
        let from = retained.find("pub(crate) fn carried_rows(").unwrap();
        let retained_reads =
            &retained[from..from + retained[from..].find("pub(crate) fn restore_row(").unwrap()];
        assert!(
            write_side.contains("out_retained::carried_rows("),
            "backup_to does not write the kept page versions"
        );
        let opened = |text: &str, name: &str| {
            text.match_indices(&format!("tables::{name}")).any(|(at, found)| {
                !text[at + found.len()..]
                    .starts_with(|c: char| c.is_ascii_alphanumeric() || c == '_')
            })
        };
        let mut read: Vec<&str> = declared_tables(include_str!("tables.rs"))
            .into_iter()
            .filter(|name| {
                write_side.contains(&format!("tables::{name},"))
                    || carried_reads.contains(&format!("tables::{name},"))
                    || loss_reads.contains(&format!("tables::{name},"))
                    || opened(late_from_reads, name)
                    || opened(ended_reads, name)
                    || opened(retained_reads, name)
            })
            .collect();
        read.sort();
        let mut carried = CARRIED.to_vec();
        carried.sort();
        assert_eq!(read, carried, "backup_to reads a different set than CARRIED");

        let (engine, _dir) = populated();
        // And an entry it keeps and never applied, so the marks have a row: an older write of a document it holds.
        let orders = engine.get_collection("shop", "orders").unwrap();
        let mut older = engine
            .entries_for_peer(kimmy_core::Hlc::ZERO, 1_000, crate::WalkScope::Request)
            .unwrap()
            .entries
            .into_iter()
            .find(|e| e.kind == kimmy_core::OpKind::Insert && e.collection == orders.id)
            .unwrap();
        older.stamp = kimmy_core::Stamp::new(
            kimmy_core::Hlc::new(1, 0),
            kimmy_core::NodeId::from_bytes([7; 16]),
            older.stamp.epoch,
        );
        assert!(!engine.apply_remote(&orders, &older).unwrap(), "premise: it lost");
        // And an observation of its own, so the figure has a row: a peer's insert under a
        // unique value this member already holds, which it takes and reports.
        let peer_dir = tempfile::tempdir().unwrap();
        let peer = Engine::open(&peer_dir.path().join("kimmy.redb")).unwrap();
        peer.create_collection("shop", "orders").unwrap();
        peer.create_index("shop", "orders", vec![field("sku")], true, None).unwrap();
        let theirs = peer.get_collection("shop", "orders").unwrap();
        peer.insert(&theirs, doc! { "_id": 100i64, "sku": "SKU-1" }).unwrap();
        let clash = peer
            .entries_for_peer(kimmy_core::Hlc::ZERO, 1_000, crate::WalkScope::Request)
            .unwrap()
            .entries
            .into_iter()
            .rfind(|e| e.kind == kimmy_core::OpKind::Insert)
            .unwrap();
        engine.apply_remote(&orders, &clash).unwrap();
        assert!(
            engine.figure_vector().unwrap().get(engine.origin())
                < engine.version_vector().unwrap().get(engine.origin()),
            "premise: an observation of its own left the figure below the version vector"
        );
        let mut out = Vec::new();
        engine.backup_to(&mut out, crate::WalkScope::Request).unwrap();
        let mut rest = &out[8 + 1 + 16 + 8..];
        let mut tags = std::collections::BTreeSet::new();
        while rest[0] != END {
            tags.insert(rest[0]);
            rest = &rest[1..];
            read_chunk(&mut rest).unwrap();
            read_chunk(&mut rest).unwrap();
        }
        // The register's five tags (its four tables and the names table) are written only for a member that holds register rows, which
        // this engine does not: the register tests (`backup_register_tests`) read each of them from the backup of a swapped name. The
        // base options are different: every creation writes one, so a populated engine's backup carries that tag; and the figure's
        // row, which the observation above gives. The drop facts and the ended marks are written by every drop, which this engine made;
        // the register's drop rows only for a swapped name.
        let register_tags = T_REGISTER..=T_REGISTER_NAMES;
        // The removal records' tag (24) is written only for a member that removed vector rows, which this engine did not:
        // `vector_removals.rs` and `tests/vector_removals.rs` read it from a backup of one that did.
        let expected: Vec<u8> = (1..=T_REGISTER_REPAIR_RECORDS)
            .filter(|tag| {
                *tag != 9
                    && !register_tags.contains(tag)
                    && *tag != T_REGISTER_DROPS
                    && *tag != T_VECTOR_REMOVALS
                    && *tag != T_REGISTER_REPAIR_RECORDS
            })
            .collect();
        assert_eq!(
            tags.into_iter().collect::<Vec<u8>>(),
            expected,
            "a populated engine's backup carries one tag per carried table but the register's and its drop rows'"
        );
        // And the restore reads the figure's rows back: the restored member's figure is the source's.
        let restored_dir = tempfile::tempdir().unwrap();
        let path = restored_dir.path().join("kimmy.redb");
        restore(&path, &mut out.as_slice()).unwrap();
        let restored = Engine::open(&path).unwrap();
        assert_eq!(
            restored.figure_vector().unwrap(),
            engine.figure_vector().unwrap(),
            "the restore reads the figure the backup carried"
        );
    }

    /// Every tag is declared once and read by `restore_to_temp` (what `restore` writes through), which
    /// refuses an unknown one: a tag with no arm writes a backup nothing can restore.
    #[test]
    fn every_tag_is_unique_and_has_a_read_arm() {
        let source = include_str!("backup.rs");
        let production = &source[..source.find("#[cfg(test)]\nmod tests").unwrap()];
        let restore = &production[production.find("fn restore_to_temp(").unwrap()..];
        let tags: Vec<(&str, u8)> = production
            .lines()
            .filter_map(|line| {
                let rest = line.strip_prefix("const T_")?;
                let (name, value) = rest.split_once(": u8 = ")?;
                Some((name, value.trim_end_matches(';').parse().ok()?))
            })
            .collect();
        assert_eq!(tags.len(), CARRIED.len(), "one tag per carried table: {tags:?}");
        let mut values: Vec<u8> = tags.iter().map(|(_, v)| *v).collect();
        values.sort();
        values.dedup();
        assert_eq!(values.len(), tags.len(), "a tag value is used twice: {tags:?}");
        for (name, _) in &tags {
            assert!(
                restore.contains(&format!("T_{name} =>")),
                "T_{name} has no read arm in restore_to_temp"
            );
        }
    }

    /// An engine holding a bit of everything a backup has to carry.
    fn populated() -> (Engine, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        engine.create_collection("shop", "orders").unwrap();
        engine.create_index("shop", "orders", vec![field("sku")], true, None).unwrap();
        let coll = engine.get_collection("shop", "orders").unwrap();
        for i in 0..25i64 {
            engine.insert(&coll, doc! { "_id": i, "sku": format!("SKU-{i}"), "qty": i }).unwrap();
        }
        // A delete, so a tombstone is in the backup too.
        engine.delete(&coll, &DocId::Int64(3)).unwrap();
        // A dropped collection, so its tombstone is as well.
        engine.create_collection("shop", "scratch").unwrap();
        engine.drop_collection("shop", "scratch").unwrap();
        // And a dropped index, so its tombstone is too.
        engine.create_index("shop", "orders", vec![field("qty")], false, None).unwrap();
        engine.drop_index("shop", "orders", "qty_1").unwrap();
        // And a `field` document this member holds only as state, which a snapshot page installed and no entry
        // backs, so the missing-through vector has a row (`missing.rs`): the way it is written in production.
        let donor_dir = tempfile::tempdir().unwrap();
        let donor = Engine::open(&donor_dir.path().join("kimmy.redb")).unwrap();
        let notes =
            donor.create_collection_with_policy("shop", "notes", MergePolicy::Field, None).unwrap();
        donor.insert(&notes, doc! { "_id": 1i64, "text": "a" }).unwrap();
        let page = donor.snapshot_page(None, None).unwrap();
        engine
            .apply_snapshot_page(
                donor.node_id(),
                &mut crate::SnapshotProgress::whole_database(),
                &page,
            )
            .unwrap();
        (engine, dir)
    }

    /// The restore commits the data with the redb version in the same
    /// transaction, so a stop before the sidecar is written leaves a store that
    /// opens (a schema with no redb version is refused as damaged, and used to be
    /// reachable here: the version was recorded in a commit of its own).
    #[test]
    fn a_restore_stopped_before_its_sidecar_leaves_a_store_that_opens() {
        let (engine, _dir) = populated();
        let mut buf = Vec::new();
        engine.backup_to(&mut buf, crate::WalkScope::Request).unwrap();
        let dest = tempfile::tempdir().unwrap();
        let path = dest.path().join("restored.redb");
        restore(&path, &mut buf.as_slice()).unwrap();
        // The state after the data commit and before the sidecar: no sidecar.
        std::fs::remove_file(crate::format::sidecar_path(&path)).unwrap();
        {
            use redb::ReadableTable as _;
            let db = redb::Builder::new().open_read_only(&path).unwrap();
            let txn = db.begin_read().unwrap();
            let meta = txn.open_table(tables::META).unwrap();
            assert!(meta.get(tables::META_FORMAT_VERSION).unwrap().is_some(), "a schema");
            assert!(
                meta.get(crate::format::META_REDB_VERSION).unwrap().is_some(),
                "and the redb that wrote it"
            );
        }
        crate::format::check_before_open(&path).expect("the check passes");
        Engine::open(&path).expect("the store opens");
    }

    #[test]
    fn a_backup_round_trips_documents_indexes_and_identity() {
        let (engine, _dir) = populated();
        let coll = engine.get_collection("shop", "orders").unwrap();
        let before_count = engine.count(&coll, crate::WalkScope::Request).unwrap();
        let before_node = engine.node_id();
        let before_versions = engine.version_vector().unwrap();

        let mut buf = Vec::new();
        let info = engine.backup_to(&mut buf, crate::WalkScope::Request).unwrap();
        assert!(info.records > 0);
        assert_eq!(info.node, Some(before_node));

        let dest = tempfile::tempdir().unwrap();
        let path = dest.path().join("restored.redb");
        let restored_info = restore(&path, &mut buf.as_slice()).unwrap();
        assert_eq!(restored_info.records, info.records, "every record must come back");

        let restored = Engine::open(&path).unwrap();
        let rcoll = restored.get_collection("shop", "orders").expect("the collection must restore");

        assert_eq!(
            restored.count(&rcoll, crate::WalkScope::Request).unwrap(),
            before_count,
            "document count"
        );
        assert_eq!(
            restored.node_id(),
            before_node,
            "identity is the tiebreak half of every stamp; a restored node that forgets it \
             becomes a stranger to its own writes"
        );
        assert_eq!(
            restored.version_vector().unwrap(),
            before_versions,
            "the version vector must survive, or the node re-requests history it already has"
        );

        // What the oplog no longer holds of a document comes back too, or a rewind would take a document
        // with a collected prefix for complete.
        let notes = engine.get_collection("shop", "notes").unwrap();
        let rnotes =
            restored.get_collection("shop", "notes").expect("the field collection restores");
        let missing = engine.missing_through(&notes, &DocId::Int64(1)).unwrap();
        assert!(!missing.is_empty(), "premise: the fixture's document is held as state alone");
        assert_eq!(
            restored.missing_through(&rnotes, &DocId::Int64(1)).unwrap(),
            missing,
            "the missing-through row survives a restore"
        );

        // The index has to be usable, not merely present.
        let index = rcoll.indexes.iter().find(|i| i.name == "sku_1").expect("index restored");
        assert!(index.unique, "uniqueness must survive");
        let candidates =
            restored.index_candidates(&rcoll, index.id, &[], &[0xff, 0xff, 0xff, 0xff]).unwrap();
        assert!(!candidates.is_empty(), "index entries must be restored, not just the definition");
    }

    #[test]
    fn a_deleted_document_stays_deleted_after_a_restore() {
        // Tombstones are the thing whose absence is invisible until a
        // partitioned peer resurrects the document. A restore that dropped them
        // would look perfectly healthy.
        let (engine, _dir) = populated();
        let mut buf = Vec::new();
        engine.backup_to(&mut buf, crate::WalkScope::Request).unwrap();

        let dest = tempfile::tempdir().unwrap();
        let path = dest.path().join("restored.redb");
        restore(&path, &mut buf.as_slice()).unwrap();

        let restored = Engine::open(&path).unwrap();
        let rcoll = restored.get_collection("shop", "orders").unwrap();
        assert!(
            restored.get(&rcoll, &DocId::Int64(3)).unwrap().is_none(),
            "a deleted document must not come back"
        );
        assert!(
            restored.get_collection("shop", "scratch").is_err(),
            "a dropped collection must not come back"
        );
    }

    #[test]
    fn a_dropped_index_stays_dropped_after_a_restore() {
        // The tombstone is the only thing standing between a restored node
        // and a replayed `CreateIndex` rebuilding the index over documents
        // the definition can no longer be built on (ADR-123).
        let (engine, _dir) = populated();
        let coll = engine.get_collection("shop", "orders").unwrap();
        let index_id = kimmy_core::IndexMeta::derive_id("qty_1");
        let dropped_at = engine.index_dropped_at(coll.id, index_id).unwrap().expect("recorded");
        let mut buf = Vec::new();
        engine.backup_to(&mut buf, crate::WalkScope::Request).unwrap();

        let dest = tempfile::tempdir().unwrap();
        let path = dest.path().join("restored.redb");
        restore(&path, &mut buf.as_slice()).unwrap();

        let restored = Engine::open(&path).unwrap();
        let rcoll = restored.get_collection("shop", "orders").unwrap();
        assert!(rcoll.index("qty_1").is_none(), "the index itself must stay dropped");
        assert_eq!(
            restored.index_dropped_at(rcoll.id, index_id).unwrap(),
            Some(dropped_at),
            "the index tombstone must survive a restore, stamp and all"
        );
    }

    #[test]
    fn a_backup_is_consistent_while_writes_continue() {
        // The point of taking it in a read transaction. Without one, a backup
        // taken under load is a mix of states the database was never in.
        let dir = tempfile::tempdir().unwrap();
        let engine = std::sync::Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        engine.create_collection("shop", "orders").unwrap();
        let coll = engine.get_collection("shop", "orders").unwrap();
        for i in 0..50i64 {
            engine.insert(&coll, doc! { "_id": i }).unwrap();
        }

        let writer = {
            let engine = std::sync::Arc::clone(&engine);
            std::thread::spawn(move || {
                let coll = engine.get_collection("shop", "orders").unwrap();
                for i in 1_000..1_200i64 {
                    engine.insert(&coll, doc! { "_id": i }).unwrap();
                }
            })
        };

        let mut buf = Vec::new();
        engine.backup_to(&mut buf, crate::WalkScope::Request).unwrap();
        writer.join().unwrap();

        let dest = tempfile::tempdir().unwrap();
        let path = dest.path().join("restored.redb");
        restore(&path, &mut buf.as_slice()).unwrap();
        let restored = Engine::open(&path).unwrap();
        let rcoll = restored.get_collection("shop", "orders").unwrap();

        // The snapshot may contain some, all or none of the concurrent writes —
        // what it must never be is internally inconsistent. Every document it
        // holds must be readable, and the original 50 must all be present.
        for i in 0..50i64 {
            assert!(
                restored.get(&rcoll, &DocId::Int64(i)).unwrap().is_some(),
                "document {i} was committed before the backup began"
            );
        }
        let count = restored.count(&rcoll, crate::WalkScope::Request).unwrap();
        assert!((50..=250).contains(&count), "implausible count {count}");
    }

    #[test]
    fn restore_refuses_to_overwrite() {
        // A restore that overwrites in place turns a mistyped path into data
        // loss, and the operator who wants one can remove the file themselves.
        let (engine, _dir) = populated();
        let mut buf = Vec::new();
        engine.backup_to(&mut buf, crate::WalkScope::Request).unwrap();

        let dest = tempfile::tempdir().unwrap();
        let path = dest.path().join("restored.redb");
        std::fs::write(&path, b"something already here").unwrap();

        let err = restore(&path, &mut buf.as_slice()).unwrap_err().to_string();
        assert!(err.contains("already exists"), "unhelpful error: {err}");
    }

    #[test]
    fn a_file_that_is_not_a_backup_is_refused_by_name() {
        let dest = tempfile::tempdir().unwrap();
        let err = restore(&dest.path().join("x.redb"), &mut b"not a backup at all".as_slice())
            .unwrap_err()
            .to_string();
        assert!(err.contains("not a KimmyDB backup"), "unhelpful error: {err}");
    }

    #[test]
    fn a_truncated_backup_is_refused_rather_than_half_restored() {
        // The worst outcome would be a database that opens and is quietly
        // missing whatever came after the truncation.
        let (engine, _dir) = populated();
        let mut buf = Vec::new();
        engine.backup_to(&mut buf, crate::WalkScope::Request).unwrap();
        buf.truncate(buf.len() / 2);

        let dest = tempfile::tempdir().unwrap();
        let path = dest.path().join("restored.redb");
        assert!(
            restore(&path, &mut buf.as_slice()).is_err(),
            "a truncated backup must not restore"
        );
    }

    /// The keys `OPLOG_HELD` holds.
    fn held_keys(engine: &Engine) -> std::collections::BTreeSet<Vec<u8>> {
        use redb::ReadableTable;
        let txn = engine.db().begin_read().unwrap();
        let held = txn.open_table(tables::OPLOG_HELD).unwrap();
        held.iter().unwrap().map(|row| row.unwrap().0.value().to_vec()).collect()
    }

    /// The keys of the oplog entries above the servable vector for their origin.
    fn above_the_vector(engine: &Engine) -> std::collections::BTreeSet<Vec<u8>> {
        use redb::ReadableTable;
        let vector = engine.version_vector().unwrap();
        let txn = engine.db().begin_read().unwrap();
        let oplog = txn.open_table(tables::OPLOG).unwrap();
        oplog
            .iter()
            .unwrap()
            .map(|row| row.unwrap().0.value().to_vec())
            .filter(|key| {
                let stamp = crate::codec::decode_oplog_key(key).unwrap();
                stamp.hlc > vector.get(stamp.origin())
            })
            .collect()
    }

    /// A restore marks exactly the entries above the backup's servable vector for
    /// their origin (ADR-244): the marks the member it came from held over them, and
    /// no mark on an entry that vector already covers, which withheld nothing. A
    /// backup of a member that holds nothing as state restores no mark.
    #[test]
    fn a_restore_marks_exactly_the_entries_above_the_backups_vector() {
        let dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&dir.path().join("b.redb")).unwrap();
        let d = Engine::open(&dir.path().join("d.redb")).unwrap();
        let orders = b.create_collection("shop", "orders").unwrap();
        let items = b.create_collection("shop", "items").unwrap();
        b.insert(&orders, doc! { "_id": 0i64 }).unwrap();
        let window =
            b.entries_for_peer(kimmy_core::Hlc::ZERO, 1_000, crate::WalkScope::Request).unwrap();
        d.apply_batch(&window.entries).unwrap();
        b.insert(&orders, doc! { "_id": 1i64 }).unwrap();
        b.insert(&items, doc! { "_id": 101i64 }).unwrap();
        // D takes `items` by a scoped page: its row is held as state.
        let mut progress = crate::snapshot::SnapshotProgress::of_collection(items.id);
        let mut pages_applied = 0;
        while !progress.is_complete() {
            let page = b.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
            crate::test_pull::counted(
                &mut pages_applied,
                8,
                d.apply_snapshot_page(b.node_id(), &mut progress, &page).unwrap(),
            );
        }
        let held = held_keys(&d);
        assert_eq!(held.len(), 1, "the page's row");
        assert_eq!(held, above_the_vector(&d));
        // A stale mark, on the entry at D's vector of B, which withholds nothing.
        {
            let covered = window.entries.last().unwrap().stamp;
            assert!(covered.hlc <= d.version_vector().unwrap().get(b.origin()));
            let txn = d.db().begin_write().unwrap();
            txn.open_table(tables::OPLOG_HELD)
                .unwrap()
                .insert(crate::codec::oplog_key(&covered).as_slice(), ())
                .unwrap();
            txn.commit().unwrap();
        }
        assert_eq!(held_keys(&d).len(), 2);

        for (engine, expected) in [(&d, held), (&b, Default::default())] {
            let mut buf = Vec::new();
            engine.backup_to(&mut buf, crate::WalkScope::Request).unwrap();
            let dest = tempfile::tempdir().unwrap();
            let path = dest.path().join("restored.redb");
            restore(&path, &mut buf.as_slice()).unwrap();
            let restored = Engine::open(&path).unwrap();
            assert_eq!(held_keys(&restored), expected, "the restored marks");
            assert_eq!(held_keys(&restored), above_the_vector(&restored));
            assert_eq!(restored.version_vector().unwrap(), engine.version_vector().unwrap());
        }
    }

    #[test]
    fn a_backup_from_a_newer_format_is_refused() {
        // Skipping an unknown table would restore a database silently missing
        // whatever it held.
        let (engine, _dir) = populated();
        let mut buf = Vec::new();
        engine.backup_to(&mut buf, crate::WalkScope::Request).unwrap();
        buf[8] = FORMAT + 1;

        let dest = tempfile::tempdir().unwrap();
        let err =
            restore(&dest.path().join("r.redb"), &mut buf.as_slice()).unwrap_err().to_string();
        assert!(err.contains("format version"), "unhelpful error: {err}");
    }

    /// A backup of the schema before the previous release's is refused, sent to the previous release's line to be restored and
    /// upgraded there, and neither the target nor its temporary file is left.
    #[test]
    fn a_backup_one_release_too_old_is_refused_naming_the_release_that_upgrades_it_and_nothing_is_restored()
     {
        let one_back = crate::migrate::UPGRADES_FROM - 1;
        let dir = tempfile::tempdir().unwrap();
        let build = crate::format::BuildVersions {
            schema: one_back,
            upgrades_from: one_back,
            written_by: kimmy_core::build::SCHEMA_16_RELEASE.into(),
            ..crate::format::BuildVersions::ours()
        };
        let engine = Engine::open_as(&dir.path().join("kimmy.redb"), None, &build).unwrap();
        let c = engine.create_collection("shop", "orders").unwrap();
        engine.insert(&c, doc! { "_id": 1 }).unwrap();
        let mut buf = Vec::new();
        engine.backup_to(&mut buf, crate::WalkScope::Request).unwrap();
        drop(engine);

        let dest = tempfile::tempdir().unwrap();
        let target = dest.path().join("r.redb");
        match restore(&target, &mut buf.as_slice()) {
            Err(StorageError::RefusedStore { kind: crate::error::RefusedKind::Older, why }) => {
                assert!(why.contains(&format!("storage schema {one_back}")), "{why}");
                assert!(why.contains(&crate::migrate::no_upgrade_of(one_back)), "{why}");
                assert!(why.contains("nothing was restored"), "{why}");
            }
            other => panic!("expected an older-backup refusal, got {other:?}"),
        }
        let left: Vec<_> =
            std::fs::read_dir(dest.path()).unwrap().map(|e| e.unwrap().path()).collect();
        assert!(left.is_empty(), "the restore left {left:?}");
    }
}
