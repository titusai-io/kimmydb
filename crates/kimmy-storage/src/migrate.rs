//! The storage schema.
//!
//! The record encoding ([`crate::codec::FORMAT_VERSION`]) and the database
//! *layout* are separate concerns and version separately. A record whose bytes
//! still decode does not need rewriting because the meaning of a key changed
//! around it, which is the situation schema 6 marks.
//!
//! This build writes one schema, [`SCHEMA_VERSION`], and opens a store of that
//! schema or of the previous release's, [`UPGRADES_FROM`]. A store of the previous
//! release's schema is upgraded at its open, and a backup of it at its restore, by
//! the steps in [`STEPS`], each in the one transaction that records the new schema.
//! A store of any other schema is refused by name, with nothing written: an older
//! one because only the previous release's is upgraded, a newer one because a
//! newer build wrote it.
//!
//! # Adding a step
//!
//! A change that changes what is stored, or what a stored row means, raises
//! [`SCHEMA_VERSION`] by one and appends a [`Step`] to that number, which brings the
//! rows of the schema before it to the new form. [`UPGRADES_FROM`] stays the previous
//! release's schema, so every step of a release runs, in order, on the store that
//! release upgrades. A step runs inside one write transaction, the one that records
//! the new schema, and is a function of what the store holds: a crash before that
//! commit leaves the store at its old schema, and the next start runs every step
//! again. The upgrade test (`crates/kimmyd/tests/upgrade.rs`) seeds a store with
//! the previous release's binary; a step adds the rows it changes to that seed and
//! checks them after the upgrade. When a release is cut, [`UPGRADES_FROM`] becomes
//! its schema and its steps are removed: a build upgrades one release back.
//!
//! **What applying an entry produces is stored data too.** Members are stopped
//! for an upgrade at different points of the log, and one applies under the new
//! build an entry another applied under the old one. A change to what applying a
//! stored or arriving entry produces is therefore a data-changing change: it
//! raises the schema, and its step brings a store that applied the entry under
//! the old rule to what the new rule produces. A change whose step cannot do that
//! needs a design, not a step. A step that changes the form of an entry rewrites
//! `OPLOG` too: the log is what members serve each other, for as long as it
//! keeps an entry.
//!
//! **What a step never does.** It writes no identity row and no row a restore
//! skips (the epoch, the founding epoch, the peers met, the halt, the redb
//! version, the tombstone horizon), and appends no entry to the log: a step has
//! no clock and no origin. It runs on two shapes of store: at the open every
//! table exists, and at a restore only the tables a backup carries do, so it
//! treats an uncarried table it finds missing or empty as normal. The restore's
//! row handlers run before it, on the previous release's rows, and keep
//! accepting their form. A step that rewrites rows sets [`Step::rewrites`], and
//! the open then checks that the volume has room for a second copy of the store.
//!
//! **Each upgrade also forgets every snapshot pull a member had in flight**
//! (`SNAPSHOT_PROGRESS` and the carry it staged): a pull resumed across the
//! upgrade would go on from a cursor the sender's previous build wrote. The
//! member starts the pull again at its first page.
//!
//! **A redb minor bump is not a step: it is its own copy-out/copy-in upgrade.** A
//! build opens only a store its own redb minor wrote, so the upgrade copies every
//! table out of the old file into a new one, as a restore writes a store. A change
//! that cannot run in one transaction is the same: it copies out and in, and is not
//! chunked in place.
//!
//! **At the next release's cut**, [`no_upgrade`] tells a store of this release's
//! previous release (one release too old, but upgradable) to start this release
//! on it first, and only a store older than that to be wiped.

use redb::{Database, ReadableDatabase, ReadableTable};
use tracing::info;

use crate::error::{RefusedKind, Result, StorageError};
use crate::tables;

/// The database layout this build writes and understands.
///
/// **6 (ADR-251) changes what a binary `_id`'s key means.** The key was always
/// `0x60 || length || subtype || bytes`, but the subtype byte was always 0; it
/// is now the id's own. An older store's binary keys mean something else, and
/// nothing rewrites them: this build refuses an older store by name and the
/// operator wipes and reseeds.
///
/// **7 (ADR-259) changes how a compound index counts the arrays its paths go
/// through.** A schema-6 store holds index entries for documents the new rule
/// files unkeyed, and a later write to one would leave them behind. Nothing
/// rewrites them: this build refuses a schema-6 store and backup by name.
///
/// **8 (Q7 step 1) puts the epoch in the stamp.** A stamp is `(hlc, node, epoch)`, 44 bytes in
/// every key and value that held 26, and the version vectors, the tables behind them, the
/// digest rows, the resume tokens and the rewind record are keyed by origin (node and epoch).
/// The `OPLOG` value no longer carries its stamp, and a new `epoch` META row holds the member's
/// current epoch. Nothing rewrites an older store: this build refuses a schema-7 store and
/// backup by name.
///
/// **9 was written only by builds that never shipped.** The series that changed the keys of an
/// index and of a document value took 8 and 9 before Q7 step 1 took 8 for the epoch; it was
/// renumbered at the merge (10 and 11). This build refuses a schema-9 store and backup by name.
///
/// **10 changes the keys an index derives from a path through arrays, and, with the
/// document order of the same series, the key a document value encodes to.** An
/// element lacking the field, a scalar element and an empty array on the path key
/// `null`; a position inside the array keys that element only; `00` and `01` are
/// field names; and a document value orders by value type, then name, then value. A
/// store of an older schema holds entries the new rule would not write, and nothing
/// rewrites them: this build refuses it and its backup by name.
///
/// **11 changes the key of a document value**: a field is its type tag, its name, then its value
/// without the tag, so documents order by the type of their values first. An index over documents
/// (and a key that holds one, an array of them included, and a JavaScript value with a scope)
/// written under schema 10 orders otherwise; this build refuses a schema-10 store and backup by
/// name. The commits of the series between schema 10 and 11 are not deployable.
///
/// **12 (ADR-272) adds the atomic `$out` swap's stored forms**: the oplog kinds `BindCollection` (15),
/// `AbandonStage` (16) and `OutLossRecord` (17), the stage's deadline in a collection's definition, and the register of
/// a logical name and what hangs on it (the bound-out list, the retained late entries, the snapshot deletes that carry
/// their `_id`), which later commits of the same release add under this number. An older store holds none of them, and
/// nothing builds them from it: this build refuses a schema-11 store and backup by name. 0.62.0 is a wipe release.
///
/// **13 makes a document's vectors one set at a time.** Every stored vector row carries `set`, the id of the write it
/// belongs to, and a row without it does not decode. A set is judged by the version of the document it was made from
/// and then by its id, so a member holds one set of a document and takes a row by that order, not by the row's own
/// stamp. A document that has no vectors holds an empty set, a live row with an empty vector at chunk 0's key, and a
/// removal of rows leaves no tombstone. An older store holds none of it, and nothing builds it from one: this build
/// refuses a schema-12 store and backup by name. 0.63.0 is a wipe release.
///
/// The same schema holds the stored forms of what ended a collection: the drop facts, the ended marks and the register's drop rows
/// (`drop_facts`, `ended_marks` and `register_drops`). They are written beside the tombstones and carried by a backup, and no
/// schema number of their own follows.
///
/// The removal records of the vector collections (`vector_removal`, the table `VECTOR_REMOVALS`, backup tag 24) are of the same schema:
/// what a member removed of each document's vectors, with the time of what caused each removal, kept so that a rewind can put the
/// rows back. A member of this release holds none for a removal made before it, and no schema number of their own follows.
///
/// Durable pending register repair records (`register_repair_records`, the table `REGISTER_REPAIR_RECORDS`, backup tag 25) are of the
/// same schema: created at confirmation of a register finding or hidden-physical stop, carried by backups, and cleared at the grant
/// of a whole-database pull that brings every named fact.
///
/// **14 (ADR-286) is the first schema a build reaches by upgrading a store.** Its step changes no row: it records that a build of
/// 0.64.0 opened the store, so that 0.63.x refuses it from then on as a store a newer build wrote. A store and a backup of schema 13
/// are upgraded at the open and at the restore.
///
/// The vector records held aside (ADR-287: the tables `VECTOR_ASIDE` and `VECTOR_ASIDE_DOCS`, backup tags 26 and 27) are of the
/// same schema. A store or backup of schema 13 holds none, and the upgrade leaves both empty, the state of a member with nothing
/// aside: no row changes. A set a 0.63.x member refused or lost before the upgrade is not judged again; a client re-putting the
/// document's vectors heals it, as it did on 0.63.x.
///
/// **15 (ADR-272, decision 9) lets a stage's row hold the abandon of the stage that took effect on the member.** The row keeps the
/// abandon's stamp after a zero byte, which no collection name holds, and a row without one reads as before: a store of schema 14 holds
/// nothing the new form changes, and the step to 15 changes no row. 0.64.x would read a row that holds an abandon as a longer name, so
/// the step records that a build of 0.65.0 opened the store, and 0.64.x refuses it, and a backup taken of it, from then on as a newer
/// build's. The vector records held aside (backup tags 26 and 27) are kept as they are, like every other row. This build upgrades a
/// store or backup of schema 14 only: one of schema 13 is upgraded by starting 0.64.x on it first.
///
/// The same schema holds a swap's loss records (ADR-272, decision 8): the records in effect (`OUT_LOSS_RECORDS`, backup tag 28), the
/// ones held until their physical is buried (`OUT_LOSS_PENDING`, tag 29) and how far this member has judged its late writes
/// (`OUT_LATE_FROM`, not carried, made at open). The two record tables are made by their first row. A store of schema 14 holds no loss
/// record a member reported, since nothing before 0.65.0 mints one, so the step leaves them absent, which reads as empty, and the open
/// that makes `OUT_LATE_FROM` finds no swapped name's write to judge: no row changes. A record that
/// enters a member's state is told by an oplog entry of a kind of its own, `OutReplaced` (tag 18), a member's own observation that no
/// store of schema 14 holds, and a binding that becomes visible on this member is told to database and cluster change streams by
/// `CollectionReplaced` (tag 19), another member's own observation that no store of schema 14 holds and that never crosses the wire. The versions a snapshot page brought of a physical a swap buried (`OUT_RETAINED_VERSIONS`, tag 30) are
/// the same: made by their first row, none in a store of schema 14. A tombstone keeps the `_id` of its document, whatever its
/// collection's merge policy, from this release on: the one a store of schema 14 holds for a `document` collection's deleted document
/// has an empty body, keeps no `_id`, and is read as it always was; no row changes.
/// **16 lets a collection carry an optional `append_only` flag in its definition and base options.** Existing collections
/// from a store or backup of schema 15 omit the field and default to `append_only: false`, so the step to 16 changes no
/// row. 0.66.x does not know about `append_only` and would allow local mutations on an append-only collection, so the step
/// records that a build of 0.67.0 opened the store and 0.66.x refuses it, and a backup taken of it, as a newer build's.
/// This build upgrades a store or backup of schema 15 only: one of schema 14 (0.64.x) is upgraded by starting 0.66.x on it
/// first.
/// **17 (ADR-290) adds LLM-maintained summary shadows (`{coll}.__summaries`), oplog kind
/// `ConfigureSummaries` (tag 20), and read-only enforcement / name reservation on `*.__summaries`
/// and `*.__summaries.*`.** Existing collections from a store or backup of schema 16 omit `summary`
/// and `summary_changed` (defaulting to `None`), so the step to 17 rewrites no rows. Any pre-existing
/// collection whose name matches `*.__summaries` or `*.__summaries.*` is refused so no user collection
/// is silently turned read-only, undroppable, and hidden. 0.68.x does not know tag 20 or read-only
/// summary shadow rules, so the step records that a build of 0.69.0 opened the store and 0.68.x
/// refuses it, and a backup taken of it, as a newer build's.
pub const SCHEMA_VERSION: u8 = 17;

/// The oldest schema this build upgrades: the schema of the previous release, 0.68.x (every patch of it, and 0.67.x which
/// wrote the same schema). A store or backup of this schema, or of any between it and [`SCHEMA_VERSION`], is brought to
/// [`SCHEMA_VERSION`] by [`STEPS`]; an older one is refused.
pub const UPGRADES_FROM: u8 = 16;

// A build upgrades a schema older than its own.
const _: () = assert!(UPGRADES_FROM < SCHEMA_VERSION);

/// One step of an upgrade: what brings a store of schema `to - 1` to schema `to`.
pub(crate) struct Step {
    /// The schema the step brings the store to.
    pub(crate) to: u8,
    /// What the step changes, for the line the open logs.
    pub(crate) what: &'static str,
    /// Whether the step rewrites rows: the open checks first that the volume has room for a second copy of the store, since
    /// redb keeps every page the transaction replaces until it commits.
    pub(crate) rewrites: bool,
    /// The step, inside the transaction that records the new schema.
    pub(crate) run: fn(&crate::capture::Unlogged) -> Result<()>,
}

/// The steps from [`UPGRADES_FROM`] to [`SCHEMA_VERSION`], one for each schema above the first, in order.
pub(crate) const STEPS: &[Step] = &[Step {
    to: 17,
    what: "records that 0.69.0 opened the store, adding summary shadow configuration and reserving `.__summaries` names; \
           no row changes",
    rewrites: false,
    run: refuse_reserved_summary_names_in_txn,
}];

fn format_reserved_summary_names_refusal(reserved: &[String]) -> StorageError {
    let listed =
        reserved.iter().take(RESERVED_LISTED).map(String::as_str).collect::<Vec<_>>().join(", ");
    let more = match reserved.len().checked_sub(RESERVED_LISTED) {
        Some(left) if left > 0 => format!(", and {left} more"),
        _ => String::new(),
    };
    StorageError::RefusedStore {
        kind: RefusedKind::Other,
        why: format!(
            "this store holds {} collection(s) whose names KimmyDB {} reserves for summary shadows \
             ({listed}{more}): a name ending in `.__summaries` or containing `.__summaries.` is reserved \
             for read-only summary shadows. Nothing was changed; start on 0.68.x, copy each collection \
             to a new name, drop the original, and upgrade again",
            reserved.len(),
            kimmy_core::build::SCHEMA_17_RELEASE
        ),
    }
}

fn collect_reserved_summary_names(
    collections: &impl ReadableTable<(&'static str, &'static str), &'static [u8]>,
) -> Result<Vec<String>> {
    let mut reserved = Vec::new();
    for entry in collections.iter()? {
        let (key, _) = entry?;
        let (db, name) = key.value();
        if kimmy_core::summary_meta::is_reserved_name(name) {
            reserved.push(format!("{db}.{name}"));
        }
    }
    Ok(reserved)
}

fn refuse_reserved_summary_names_before_upgrade(db: &Database) -> Result<()> {
    let txn = db.begin_read()?;
    let collections = match txn.open_table(tables::COLLECTIONS) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    let reserved = collect_reserved_summary_names(&collections)?;
    if !reserved.is_empty() {
        return Err(format_reserved_summary_names_refusal(&reserved));
    }
    Ok(())
}

fn refuse_reserved_summary_names_in_txn(txn: &crate::capture::Unlogged) -> Result<()> {
    let collections = txn.open_table(tables::COLLECTIONS)?;
    let reserved = collect_reserved_summary_names(&collections)?;
    if !reserved.is_empty() {
        return Err(format_reserved_summary_names_refusal(&reserved));
    }
    Ok(())
}

/// Whether a build of `build`'s versions upgrades a store or backup of schema `found`.
pub(crate) fn upgrades(found: u8, build: &crate::format::BuildVersions) -> bool {
    (build.upgrades_from..build.schema).contains(&found)
}

/// The steps from `found` to `build`'s schema, in order; a gap is refused.
fn steps_from(found: u8, build: &crate::format::BuildVersions) -> Result<Vec<&'static Step>> {
    (found + 1..=build.schema)
        .map(|to| {
            STEPS.iter().find(|step| step.to == to).ok_or_else(|| {
                StorageError::Database(format!(
                    "this build has no step to storage schema {to}, so a store of schema {found} is not upgraded"
                ))
            })
        })
        .collect()
}

/// Run every step above `found`, up to `build`'s schema, in `txn`, forget every snapshot pull the store had in flight, and record
/// the new schema there. A store of `build`'s schema is left alone. A schema this build does not upgrade, and a gap in the steps, are
/// refused, and the transaction is the caller's to drop.
pub(crate) fn upgrade_in(
    txn: &crate::capture::Unlogged,
    found: u8,
    build: &crate::format::BuildVersions,
) -> Result<()> {
    if found == build.schema {
        return Ok(());
    }
    if !upgrades(found, build) {
        return Err(StorageError::Database(format!(
            "storage schema {found} is not one this build upgrades (from {} to {})",
            build.upgrades_from, build.schema
        )));
    }
    for step in steps_from(found, build)? {
        info!(from = step.to - 1, to = step.to, what = step.what, "upgrading the store");
        (step.run)(txn)?;
    }
    // A pull in flight starts again at its first page: its stored cursor is the meaning the sender's previous build gave it, and the
    // carry it staged goes with it, as every forgetting of a pull takes it. A purge the pull's carry holds is released by the grant of
    // the pull that starts again, as after any pull that is forgotten. A restored store holds neither table.
    txn.raw().delete_table(tables::SNAPSHOT_PROGRESS)?;
    txn.raw().delete_table(tables::SNAPSHOT_CARRY_STAGE)?;
    txn.open_table(tables::META)?.insert(tables::META_FORMAT_VERSION, [build.schema].as_slice())?;
    Ok(())
}

/// Refuse to begin an upgrade whose steps rewrite rows on a volume without room for a second copy of the store: redb keeps every
/// page the transaction replaces until it commits. `available` is what the volume has free, `None` where it cannot be read, which
/// is not refused.
fn refuse_without_room(path: &std::path::Path, stored: u64, available: Option<u64>) -> Result<()> {
    match available {
        Some(available) if available < stored => Err(StorageError::RefusedStore {
            kind: RefusedKind::Other,
            why: format!(
                "upgrading {} rewrites rows, and redb keeps the pages it replaces until the upgrade commits: it needs about \
                 {stored} bytes free on the volume and {available} are. Nothing was changed; free the space and start again",
                path.display()
            ),
        }),
        _ => Ok(()),
    }
}

/// Bytes available to an unprivileged writer on the volume that holds `path`, `None` where they cannot be read.
fn available_bytes(path: &std::path::Path) -> Option<u64> {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        let dir = path
            .parent()
            .filter(|d| !d.as_os_str().is_empty())
            .unwrap_or(std::path::Path::new("."));
        let dir = std::ffi::CString::new(dir.as_os_str().as_bytes()).ok()?;
        // SAFETY: `statvfs` writes only into the struct handed to it, which is zeroed and lives for the call, and `dir` is a
        // NUL-terminated string.
        let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
        if unsafe { libc::statvfs(dir.as_ptr(), &mut stat) } != 0 {
            return None;
        }
        // The widths differ by platform.
        #[allow(clippy::useless_conversion)]
        Some(u64::from(stat.f_bavail).saturating_mul(u64::from(stat.f_frsize)))
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        None
    }
}

/// Upgrade a store of an older schema this build upgrades, at its open: `raise` records the new schema in the store's sidecar first,
/// so the build that wrote the store refuses it from here on, and then one transaction runs every step and records the schema. A crash
/// before its commit leaves the store's rows as they were, under a sidecar that says the new schema, and the next start runs the
/// steps again. Returns the schema the store was upgraded from, if it was.
pub(crate) fn upgrade(
    db: &Database,
    path: &std::path::Path,
    build: &crate::format::BuildVersions,
    raise: &dyn Fn(u8) -> Result<()>,
) -> Result<Option<u8>> {
    let Some(found) = stored_version(db)? else { return Ok(None) };
    if !upgrades(found, build) {
        return Ok(None);
    }
    // Refused before anything is written, the sidecar included.
    let steps = steps_from(found, build)?;
    if steps.iter().any(|step| step.to == 17) {
        refuse_reserved_summary_names_before_upgrade(db)?;
    }
    if steps.iter().any(|step| step.rewrites) {
        refuse_without_room(path, std::fs::metadata(path)?.len(), available_bytes(path))?;
    }
    crate::open_progress::set_open_phase(crate::open_progress::OpenPhase::Upgrading);
    info!(from = found, to = build.schema, "upgrading the store to this build's storage schema");
    raise(build.schema)?;
    #[cfg(test)]
    if hooks::STOP_AFTER_RAISE.with(|s| s.get()) {
        return Err(StorageError::Database("stopped after the sidecar's raise".into()));
    }
    let txn = crate::capture::Unlogged::new(db.begin_write()?);
    upgrade_in(&txn, found, build)?;
    txn.commit()?;
    crate::open_progress::set_open_phase(crate::open_progress::OpenPhase::Opening);
    info!(from = found, to = build.schema, "upgraded the store");
    Ok(Some(found))
}

/// What a refusal of a store or backup of an older schema tells the operator. It names the previous release's line (`0.64.x`): every
/// patch of it writes [`UPGRADES_FROM`], and its first, `UPGRADES_FROM_RELEASE`, is the floor.
pub(crate) fn no_upgrade() -> String {
    let release = kimmy_core::build::UPGRADES_FROM_RELEASE;
    let line = release.rsplit_once('.').map_or(release, |(line, _)| line);
    format!(
        "This build upgrades a store or backup that {line}.x wrote (storage schema {UPGRADES_FROM}), and none older: stop every \
         member, wipe this data directory, start on an empty one and reseed."
    )
}

/// What a refusal of a store or backup of schema `found`, older than this build upgrades, tells the operator. A store of the schema
/// before the previous release's is the release before's, which the previous release upgrades: it is started there first, and
/// nothing is wiped. Any older one is told [`no_upgrade`].
pub(crate) fn no_upgrade_of(found: u8) -> String {
    if found.checked_add(1) != Some(UPGRADES_FROM) {
        return no_upgrade();
    }
    let line = |release: &'static str| release.rsplit_once('.').map_or(release, |(line, _)| line);
    let previous = line(kimmy_core::build::UPGRADES_FROM_RELEASE);
    let before = line(kimmy_core::build::SCHEMA_15_RELEASE);
    format!(
        "This build upgrades a store or backup that {previous}.x wrote (storage schema {UPGRADES_FROM}), and none older. This one is \
         {before}.x's (storage schema {found}), which {previous}.x upgrades: stop every member, start each on {previous}.x until it \
         logs `upgraded the store` (restore a backup with {previous}.x and start it there), then start every member on this build. \
         Nothing is wiped."
    )
}

// The release that wrote the schema before the previous release's, named by `no_upgrade_of`.
const _: () = assert!(UPGRADES_FROM - 1 == 15);

/// How many reserved names a refusal lists before it says how many more there are.
const RESERVED_LISTED: usize = 20;

/// What a refusal of a store of an older schema tells the operator, with the collections the store holds under names this build reserves
/// (ADR-272): a name that carries `.__stg.` or `.__rc.` is the hidden collection of a replacing `$out`, no client can make one here, and
/// the reseed would refuse it. 0.61.0 has no rename, so what to do about each is done there, before the wipe. A store with none is told
/// what it always was.
pub(crate) fn no_upgrade_for(found: u8, reserved: &[String]) -> String {
    if reserved.is_empty() || found.checked_add(1) == Some(UPGRADES_FROM) {
        return no_upgrade_of(found);
    }
    let listed =
        reserved.iter().take(RESERVED_LISTED).map(String::as_str).collect::<Vec<_>>().join(", ");
    let more = match reserved.len().checked_sub(RESERVED_LISTED) {
        Some(left) if left > 0 => format!(", and {left} more"),
        _ => String::new(),
    };
    format!(
        "{} This store also holds {} collection(s) whose names this build reserves ({listed}{more}): a name that contains `.__stg.` or \
         `.__rc.` is reserved in {} for a hidden collection the server makes, and a client cannot make one, so the reseed would refuse it. 0.61.0 \
         has no rename: copy each collection to a new name and drop the original on 0.61.0 before you wipe.",
        no_upgrade(),
        reserved.len(),
        kimmy_core::build::SCHEMA_13_RELEASE
    )
}

/// Stamp a fresh database with `schema`, the build's, or refuse one of another schema. `raise` records in
/// the store's sidecar that its schema is about to be written (ADR-190),
/// before a fresh store's version is written. `path` is the store's file.
pub(crate) fn run(
    db: &Database,
    path: &std::path::Path,
    schema: u8,
    raise: &dyn Fn(u8) -> Result<()>,
) -> Result<()> {
    match stored_version(db)? {
        // A fresh database: nothing to migrate, just stamp it.
        None => {
            raise(schema)?;
            write_version(db, schema)
        }
        Some(found) if found == schema => Ok(()),
        // Unreachable through `Engine::open`, which refuses any other schema in
        // `refuse_other_schema` and upgrades an older one it upgrades first; kept
        // as a guard for a caller that does not.
        Some(found) => Err(refuse_schema(found, schema, path, &[])),
    }
}

/// The refusal of a store whose schema is `found`, not the build's `schema` nor one it upgrades, read from
/// its META: the sidecar that names the writing build is not there to read.
fn refuse_schema(
    found: u8,
    schema: u8,
    path: &std::path::Path,
    reserved: &[String],
) -> StorageError {
    if found > schema {
        return StorageError::UnsupportedFormat { found, expected: schema };
    }
    StorageError::RefusedStore {
        kind: RefusedKind::Older,
        why: format!(
            "{} was written by a build that left no kimmy.format, with storage schema {found} \
             (this build: {schema}). {}",
            path.display(),
            no_upgrade_for(found, reserved)
        ),
    }
}

/// Record the redb major.minor in META of a store that has none (ADR-190): run
/// on the raw database during `Engine::open`, so the read-only check can refuse
/// a clean store with no sidecar that another redb wrote.
///
/// **Never restamped.** A fresh store, and a restored one (which carries none of
/// its source's), records this build's. A store that records another minor,
/// older or newer, is refused here as it was before the open: the build's redb
/// does not open a store another minor wrote, and rewriting the record would
/// hide that from the next build to look.
pub(crate) fn record_redb_version(
    db: &Database,
    build: &crate::format::BuildVersions,
    path: &std::path::Path,
) -> Result<()> {
    let ours = format!("{}.{}", build.redb.0, build.redb.1);
    match stored_redb_version(db)? {
        // This build's minor, a patch of it included: not a boundary.
        Some(stored) if crate::format::major_minor(&stored) == Some(build.redb) => return Ok(()),
        Some(stored) => return Err(refuse_redb(&stored, path, build)),
        None => {}
    }
    let txn = crate::capture::Unlogged::new(db.begin_write()?);
    txn.open_table(tables::META)?.insert(crate::format::META_REDB_VERSION, ours.as_bytes())?;
    txn.commit()?;
    Ok(())
}

/// The refusal of a store whose recorded redb is not this build's minor.
fn refuse_redb(
    recorded: &str,
    path: &std::path::Path,
    build: &crate::format::BuildVersions,
) -> StorageError {
    match crate::format::major_minor(recorded) {
        Some(v) if v > build.redb => StorageError::RefusedStore {
            kind: RefusedKind::Newer,
            why: format!(
                "{} was last written by redb {recorded}, newer than this build's {}.{}. It had no \
                 kimmy.format and was not shut down cleanly, so redb repaired it before that \
                 could be read; nothing but redb's own repair and close was written. Start the \
                 build that wrote it, or restore a backup",
                path.display(),
                build.redb.0,
                build.redb.1
            ),
        },
        Some(_) => StorageError::RefusedStore {
            kind: RefusedKind::Older,
            why: format!(
                "{} was last written by redb {recorded}, older than this build's {}.{}. {}",
                path.display(),
                build.redb.0,
                build.redb.1,
                crate::format::redb_no_upgrade(build)
            ),
        },
        None => StorageError::RefusedStore {
            kind: RefusedKind::Damaged,
            why: format!(
                "{} records the redb version {recorded:?}, which is not major.minor",
                path.display()
            ),
        },
    }
}

/// The schema META records, `None` for a store with no META yet.
pub(crate) fn stored_version(db: &Database) -> Result<Option<u8>> {
    let txn = db.begin_read()?;
    let meta = match txn.open_table(tables::META) {
        Ok(meta) => meta,
        // A fresh store, before the tables exist.
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    Ok(meta.get(tables::META_FORMAT_VERSION)?.and_then(|v| v.value().first().copied()))
}

/// Refuse a store of another schema, reading only, before the ensure-tables
/// commit (ADR-190): a newer schema, an older one this build does not upgrade, or
/// another redb minor recorded in META. The check before the open already refused every store it could read.
/// What reaches here is a dirty store with no sidecar, which redb has just
/// repaired: the repair wrote, which is the gap ADR-190 documents, but the
/// session stops here, and META still says which schema and redb wrote the store.
pub(crate) fn refuse_other_schema(
    db: &Database,
    path: &std::path::Path,
    build: &crate::format::BuildVersions,
) -> Result<()> {
    match stored_version(db)? {
        Some(found) if found != build.schema && !upgrades(found, build) => {
            // an older store is read for the names it holds that this build reserves, in a read transaction: nothing is written
            let reserved = match db.begin_read() {
                Ok(txn) if found < build.schema => crate::format::reserved_names_in(&txn),
                _ => Vec::new(),
            };
            return Err(refuse_schema(found, build.schema, path, &reserved));
        }
        _ => {}
    }
    match stored_redb_version(db)? {
        Some(recorded) if recorded != format!("{}.{}", build.redb.0, build.redb.1) => {
            // A patch recorded is not a boundary: compare major.minor.
            if crate::format::major_minor(&recorded) != Some(build.redb) {
                return Err(refuse_redb(&recorded, path, build));
            }
        }
        // A store with a schema and no redb version was not written by this
        // build, which records it on every open: damaged, not stamped.
        None if stored_version(db)?.is_some() => {
            return Err(StorageError::RefusedStore {
                kind: RefusedKind::Damaged,
                why: format!("{} records a storage schema and no redb version", path.display()),
            });
        }
        _ => {}
    }
    Ok(())
}

/// The redb major.minor META records, tolerating a missing META.
fn stored_redb_version(db: &Database) -> Result<Option<String>> {
    let txn = db.begin_read()?;
    let meta = match txn.open_table(tables::META) {
        Ok(meta) => meta,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    Ok(meta
        .get(crate::format::META_REDB_VERSION)?
        .and_then(|v| std::str::from_utf8(v.value()).ok().map(str::to_string)))
}

/// Test hooks for the upgrade at the open.
#[cfg(test)]
pub(crate) mod hooks {
    thread_local! {
        /// Stop the open after the sidecar's raise and before the upgrade's transaction: a crash between the two.
        pub(crate) static STOP_AFTER_RAISE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }
}

fn write_version(db: &Database, version: u8) -> Result<()> {
    let txn = crate::capture::Unlogged::new(db.begin_write()?);
    {
        let mut meta = txn.open_table(tables::META)?;
        meta.insert(tables::META_FORMAT_VERSION, [version].as_slice())?;
    }
    txn.commit()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use redb::Database;

    use super::*;
    use crate::Engine;
    use crate::format::{BuildVersions, read_sidecar, sidecar_path, write_sidecar};

    /// A closed store left as a build of schema 5 leaves it: META and the
    /// sidecar at 5, the sidecar naming 0.52.0.
    // A closed store rewritten by a test, on purpose, outside the check
    // `Engine::open` makes.
    #[allow(clippy::disallowed_methods)]
    fn a_schema_5_store() -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        {
            let engine = Engine::open(&path).unwrap();
            let c = engine.create_collection("shop", "orders").unwrap();
            engine.insert(&c, bson::doc! { "_id": 1 }).unwrap();
        }
        {
            let db = Database::create(&path).unwrap();
            write_version(&db, 5).unwrap();
        }
        let mut sidecar = read_sidecar(&path).expect("a sidecar");
        sidecar.schema = 5;
        sidecar.written_by = "0.52.0".into();
        write_sidecar(&path, &sidecar).unwrap();
        (dir, path)
    }

    fn snapshot(path: &std::path::Path) -> (Vec<u8>, Option<Vec<u8>>) {
        (std::fs::read(path).unwrap(), std::fs::read(sidecar_path(path)).ok())
    }

    #[test]
    fn a_newer_schema_is_refused_rather_than_guessed_at() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        {
            let _ = Engine::open(&path).unwrap();
        }
        {
            let db = Database::create(&path).unwrap();
            write_version(&db, SCHEMA_VERSION + 1).unwrap();
        }

        let err = Engine::open(&path).err().expect("a future layout must not be opened");
        assert!(
            matches!(err, StorageError::UnsupportedFormat { .. }),
            "expected an unsupported-format refusal, got {err:?}"
        );
    }

    /// The check before the open, on the sidecar: refused by name, and nothing
    /// is written.
    #[test]
    fn a_schema_5_store_is_refused_by_name_before_the_open_and_nothing_is_written() {
        let (_dir, path) = a_schema_5_store();
        let before = snapshot(&path);
        match Engine::open(&path) {
            Err(StorageError::RefusedStore { kind: RefusedKind::Older, why }) => {
                assert!(why.contains("0.52.0"), "{why}");
                assert!(why.contains("storage schema 5"), "{why}");
                assert!(why.contains(&no_upgrade()), "{why}");
                assert!(why.contains("nothing in it was changed"), "{why}");
            }
            Err(other) => panic!("refused with the wrong error: {other}"),
            Ok(_) => panic!("opened a schema 5 store"),
        }
        assert!(snapshot(&path) == before, "the store or its sidecar changed");
    }

    /// The refusal that follows redb's open (a dirty store with no sidecar) lists the collections the store holds under reserved names too.
    #[test]
    #[allow(clippy::disallowed_methods)]
    fn the_refusal_after_the_open_names_the_collections_held_under_reserved_names() {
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
        let db = Database::create(&path).unwrap();
        write_version(&db, UPGRADES_FROM - 2).unwrap();
        match refuse_other_schema(&db, &path, &crate::format::BuildVersions::ours()) {
            Err(StorageError::RefusedStore { kind: RefusedKind::Older, why }) => {
                assert!(why.contains(&no_upgrade()), "{why}");
                assert!(why.contains("shop.orders.__stg.q1"), "{why}");
                assert!(why.contains("0.61.0 has no rename"), "{why}");
            }
            other => panic!("refused with the wrong answer: {other:?}"),
        }
    }

    /// The store 0.57.0 wrote (schema 6) holds index entries derived under the
    /// old array rule (ADR-259): this build refuses it by name and writes nothing.
    #[test]
    fn a_schema_6_store_is_refused_by_name_and_nothing_is_written() {
        let (_dir, path) = a_schema_5_store();
        {
            let db = Database::create(&path).unwrap();
            write_version(&db, 6).unwrap();
        }
        let mut sidecar = read_sidecar(&path).expect("a sidecar");
        sidecar.schema = 6;
        sidecar.written_by = "0.57.0".into();
        write_sidecar(&path, &sidecar).unwrap();
        let before = snapshot(&path);
        match Engine::open(&path) {
            Err(StorageError::RefusedStore { kind: RefusedKind::Older, why }) => {
                assert!(why.contains("0.57.0"), "{why}");
                assert!(why.contains("storage schema 6"), "{why}");
                assert!(why.contains(&no_upgrade()), "{why}");
            }
            Err(other) => panic!("refused with the wrong error: {other}"),
            Ok(_) => panic!("opened a schema 6 store"),
        }
        assert!(snapshot(&path) == before, "the store or its sidecar changed");
    }

    /// The store 0.60.0 wrote (schema 7) holds index entries keyed under the old path rule
    /// and document order: this build refuses it by name and writes nothing.
    #[test]
    fn a_schema_7_store_is_refused_by_name_and_nothing_is_written() {
        let (_dir, path) = a_schema_5_store();
        {
            let db = Database::create(&path).unwrap();
            write_version(&db, 7).unwrap();
        }
        let mut sidecar = read_sidecar(&path).expect("a sidecar");
        sidecar.schema = 7;
        sidecar.written_by = "0.60.0".into();
        write_sidecar(&path, &sidecar).unwrap();
        let before = snapshot(&path);
        match Engine::open(&path) {
            Err(StorageError::RefusedStore { kind: RefusedKind::Older, why }) => {
                assert!(why.contains("0.60.0"), "{why}");
                assert!(why.contains("storage schema 7"), "{why}");
                assert!(why.contains(&no_upgrade()), "{why}");
            }
            Err(other) => panic!("refused with the wrong error: {other}"),
            Ok(_) => panic!("opened a schema 7 store"),
        }
        assert!(snapshot(&path) == before, "the store or its sidecar changed");
    }

    /// A store a build of this release wrote under schema `n` (a build between the changes of
    /// the stamp, the index keys and the document keys): this build refuses it by name and
    /// writes nothing.
    fn assert_a_release_build_schema_is_refused(n: u8) {
        let (_dir, path) = a_schema_5_store();
        {
            let db = Database::create(&path).unwrap();
            write_version(&db, n).unwrap();
        }
        let mut sidecar = read_sidecar(&path).expect("a sidecar");
        sidecar.schema = n;
        sidecar.written_by = "0.61.0".into();
        write_sidecar(&path, &sidecar).unwrap();
        let before = snapshot(&path);
        match Engine::open(&path) {
            Err(StorageError::RefusedStore { kind: RefusedKind::Older, why }) => {
                assert!(why.contains("0.61.0"), "{why}");
                assert!(why.contains(&format!("storage schema {n}")), "{why}");
                assert!(why.contains(&no_upgrade()), "{why}");
            }
            Err(other) => panic!("refused with the wrong error: {other}"),
            Ok(_) => panic!("opened a schema {n} store"),
        }
        assert!(snapshot(&path) == before, "the store or its sidecar changed");
    }

    /// Schema 8 (the epoch in the stamp, Q7 step 1): the stamps are 26 bytes wide in the older
    /// layout, 44 in this one.
    #[test]
    fn a_schema_8_store_is_refused_by_name_and_nothing_is_written() {
        assert_a_release_build_schema_is_refused(8);
    }

    /// Schema 9 was written only by builds that never shipped.
    #[test]
    fn a_schema_9_store_is_refused_by_name_and_nothing_is_written() {
        assert_a_release_build_schema_is_refused(9);
    }

    /// Schema 10 holds document keys of the old order (the index keys changed, the document
    /// value's key did not yet).
    #[test]
    fn a_schema_10_store_is_refused_by_name_and_nothing_is_written() {
        assert_a_release_build_schema_is_refused(10);
    }

    /// Schema 11 is 0.61.0's: it holds none of the swap's stored forms (ADR-272), and nothing builds them
    /// from it, so this build refuses it by name and the upgrade is a wipe.
    #[test]
    fn a_schema_11_store_is_refused_by_name_and_nothing_is_written() {
        assert_a_release_build_schema_is_refused(11);
    }

    /// Schema 12 is 0.62.0's, one release before the release this build upgrades.
    #[test]
    fn a_schema_12_store_is_refused_by_name_and_nothing_is_written() {
        assert_a_release_build_schema_is_refused(12);
    }

    /// With no sidecar the read-only fallback reads META: the same refusal.
    #[test]
    fn a_schema_5_store_with_no_sidecar_is_refused_by_name_and_nothing_is_written() {
        let (_dir, path) = a_schema_5_store();
        std::fs::remove_file(sidecar_path(&path)).unwrap();
        let before = snapshot(&path);
        match Engine::open(&path) {
            Err(StorageError::RefusedStore { kind: RefusedKind::Older, why }) => {
                assert!(why.contains("storage schema 5"), "{why}");
                assert!(why.contains(&no_upgrade()), "{why}");
            }
            Err(other) => panic!("refused with the wrong error: {other}"),
            Ok(_) => panic!("opened a schema 5 store"),
        }
        assert!(snapshot(&path) == before, "the store or its sidecar changed");
    }

    /// The check after the open, which a dirty store with no sidecar reaches:
    /// it reads META only.
    #[test]
    #[allow(clippy::disallowed_methods)]
    fn the_check_after_the_open_refuses_a_schema_5_store_by_name_and_writes_nothing() {
        let (_dir, path) = a_schema_5_store();
        {
            let db = Database::create(&path).unwrap();
            match refuse_other_schema(&db, &path, &BuildVersions::ours()) {
                Err(StorageError::RefusedStore { kind: RefusedKind::Older, why }) => {
                    assert!(why.contains("storage schema 5"), "{why}");
                    assert!(why.contains(&no_upgrade()), "{why}");
                }
                other => panic!("expected an older-store refusal, got {other:?}"),
            }
            // Writes nothing: the version a build of schema 5 left is still there.
            assert_eq!(stored_version(&db).unwrap(), Some(5));
        }
    }

    #[test]
    #[allow(clippy::disallowed_methods)]
    fn a_fresh_store_is_stamped_with_this_schema() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        drop(Engine::open(&path).unwrap());
        assert_eq!(SCHEMA_VERSION, 17);
        let db = Database::create(&path).unwrap();
        assert_eq!(stored_version(&db).unwrap(), Some(SCHEMA_VERSION));
    }

    // --- the upgrade from the previous release (ADR-286) ---

    /// The versions of a build of the previous release: its schema, and no upgrade of its own.
    fn previous() -> BuildVersions {
        BuildVersions {
            schema: UPGRADES_FROM,
            upgrades_from: UPGRADES_FROM,
            written_by: kimmy_core::build::UPGRADES_FROM_RELEASE.into(),
            ..BuildVersions::ours()
        }
    }

    /// A closed store a build of the previous release wrote, holding one document.
    fn a_previous_release_store() -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        {
            let engine = Engine::open_as(&path, None, &previous()).unwrap();
            let c = engine.create_collection("shop", "orders").unwrap();
            engine.insert(&c, bson::doc! { "_id": 1, "kept": true }).unwrap();
        }
        let sidecar = read_sidecar(&path).expect("a sidecar");
        assert_eq!(sidecar.schema, UPGRADES_FROM, "premise: the store is the previous release's");
        assert_eq!(sidecar.written_by, kimmy_core::build::UPGRADES_FROM_RELEASE, "premise");
        (dir, path)
    }

    #[allow(clippy::disallowed_methods)]
    fn meta_schema(path: &std::path::Path) -> Option<u8> {
        let db = Database::create(path).unwrap();
        stored_version(&db).unwrap()
    }

    #[test]
    fn the_steps_run_from_the_previous_release_to_this_schema_one_at_a_time() {
        let to: Vec<u8> = STEPS.iter().map(|step| step.to).collect();
        let want: Vec<u8> = (UPGRADES_FROM + 1..=SCHEMA_VERSION).collect();
        assert_eq!(to, want, "one step to each schema above the previous release's, in order");
    }

    #[test]
    fn a_store_of_the_previous_release_is_upgraded_at_the_open_and_keeps_its_documents() {
        let (_dir, path) = a_previous_release_store();
        {
            let engine = Engine::open(&path).expect("the previous release's store opens");
            let c = engine.get_collection("shop", "orders").unwrap();
            let kept = engine.get(&c, &kimmy_core::DocId::Int64(1)).unwrap();
            assert_eq!(
                kept.map(|d| d.get_bool("kept").unwrap()),
                Some(true),
                "the document is kept"
            );
        }
        assert_eq!(meta_schema(&path), Some(SCHEMA_VERSION), "META records this build's schema");
        let sidecar = read_sidecar(&path).unwrap();
        assert_eq!(sidecar.schema, SCHEMA_VERSION, "and so does the sidecar");
        assert_eq!(sidecar.written_by, kimmy_core::build::VERSION, "naming this build");
        // A second open finds nothing to do.
        drop(Engine::open(&path).unwrap());
        assert_eq!(meta_schema(&path), Some(SCHEMA_VERSION));
    }

    /// No downgrade: the previous release refuses an upgraded store as a newer build's, and writes nothing to it.
    #[test]
    fn the_previous_release_refuses_an_upgraded_store_and_writes_nothing() {
        let (_dir, path) = a_previous_release_store();
        drop(Engine::open(&path).unwrap());
        let before = snapshot(&path);
        match Engine::open_as(&path, None, &previous()) {
            Err(StorageError::RefusedStore { kind: RefusedKind::Newer, why }) => {
                assert!(why.contains(&format!("storage schema {SCHEMA_VERSION}")), "{why}");
            }
            Err(other) => panic!("refused with the wrong error: {other}"),
            Ok(_) => panic!("the previous release opened an upgraded store"),
        }
        assert!(snapshot(&path) == before, "the store or its sidecar changed");
    }

    /// A stop between the sidecar's raise and the upgrade's commit leaves the rows of the old schema under a sidecar of the new one:
    /// the previous release refuses it, the writer it names is still the previous release (the tombstone horizon's evidence), and the
    /// next start upgrades it.
    #[test]
    fn a_stop_after_the_raise_is_refused_by_the_previous_release_and_finished_by_the_next_start() {
        let (_dir, path) = a_previous_release_store();
        hooks::STOP_AFTER_RAISE.with(|s| s.set(true));
        let stopped = Engine::open(&path);
        hooks::STOP_AFTER_RAISE.with(|s| s.set(false));
        assert!(stopped.is_err(), "the hook stops the open");
        drop(stopped);
        assert_eq!(meta_schema(&path), Some(UPGRADES_FROM), "no step committed");
        let sidecar = read_sidecar(&path).unwrap();
        assert_eq!(sidecar.schema, SCHEMA_VERSION, "the sidecar was raised first");
        assert_eq!(
            sidecar.written_by,
            kimmy_core::build::UPGRADES_FROM_RELEASE,
            "the raise keeps the writer the horizon's reset is decided from"
        );
        assert!(
            matches!(
                Engine::open_as(&path, None, &previous()),
                Err(StorageError::RefusedStore { kind: RefusedKind::Newer, .. })
            ),
            "the previous release refuses a store whose upgrade has begun"
        );
        let engine = Engine::open(&path).expect("the next start finishes the upgrade");
        let c = engine.get_collection("shop", "orders").unwrap();
        assert!(engine.get(&c, &kimmy_core::DocId::Int64(1)).unwrap().is_some());
        drop(engine);
        assert_eq!(meta_schema(&path), Some(SCHEMA_VERSION));
    }

    /// A store of the schema before the previous release's is told to start on the previous release first, and nothing is wiped; an
    /// older one, and one of that schema that holds reserved names, keeps the wipe's message or the wipe's message with its list.
    #[test]
    fn a_store_one_release_too_old_is_sent_to_the_previous_release_and_an_older_one_to_the_wipe() {
        let one_back = no_upgrade_of(UPGRADES_FROM - 1);
        assert!(one_back.contains(&format!("storage schema {}", UPGRADES_FROM - 1)), "{one_back}");
        assert!(one_back.contains("start each on 0.68.x"), "{one_back}");
        assert!(one_back.contains("Nothing is wiped"), "{one_back}");
        assert!(!one_back.contains("wipe this data directory"), "{one_back}");
        assert_eq!(
            no_upgrade_for(UPGRADES_FROM - 1, &["shop.a.__stg.x".into()]),
            one_back,
            "its stages are its own"
        );
        assert_eq!(no_upgrade_of(UPGRADES_FROM - 2), no_upgrade(), "two releases back is wiped");
        assert!(no_upgrade().contains("wipe this data directory"));
    }

    /// A closed store a build of the schema before the previous release's leaves: META and the sidecar at that schema, the sidecar
    /// naming the release that wrote it.
    fn a_store_one_release_too_old() -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let one_back = BuildVersions {
            schema: UPGRADES_FROM - 1,
            upgrades_from: UPGRADES_FROM - 1,
            written_by: kimmy_core::build::SCHEMA_15_RELEASE.into(),
            ..BuildVersions::ours()
        };
        {
            let engine = Engine::open_as(&path, None, &one_back).unwrap();
            let c = engine.create_collection("shop", "orders").unwrap();
            engine.insert(&c, bson::doc! { "_id": 1 }).unwrap();
        }
        (dir, path)
    }

    /// A store of the schema before the previous release's is refused at the open, naming the release that upgrades it, and nothing is
    /// written.
    #[test]
    fn a_store_one_release_too_old_is_refused_at_the_open_naming_the_release_that_upgrades_it() {
        let (_dir, path) = a_store_one_release_too_old();
        let before = snapshot(&path);
        match Engine::open(&path) {
            Err(StorageError::RefusedStore { kind: RefusedKind::Older, why }) => {
                assert!(why.contains(&no_upgrade_of(UPGRADES_FROM - 1)), "{why}");
            }
            Err(other) => panic!("refused with the wrong error: {other}"),
            Ok(_) => panic!("a store of schema {} opened", UPGRADES_FROM - 1),
        }
        assert!(snapshot(&path) == before, "the store or its sidecar changed");
    }

    /// With no sidecar the read-only fallback reads META: the same refusal, and nothing is written.
    #[test]
    fn a_store_one_release_too_old_with_no_sidecar_is_refused_naming_the_release_that_upgrades_it()
    {
        let (_dir, path) = a_store_one_release_too_old();
        std::fs::remove_file(sidecar_path(&path)).unwrap();
        let before = snapshot(&path);
        match Engine::open(&path) {
            Err(StorageError::RefusedStore { kind: RefusedKind::Older, why }) => {
                assert!(why.contains(&format!("storage schema {}", UPGRADES_FROM - 1)), "{why}");
                assert!(why.contains(&no_upgrade_of(UPGRADES_FROM - 1)), "{why}");
            }
            Err(other) => panic!("refused with the wrong error: {other}"),
            Ok(_) => panic!("a store of schema {} opened", UPGRADES_FROM - 1),
        }
        assert!(snapshot(&path) == before, "the store or its sidecar changed");
    }

    /// The check after the open, which a dirty store with no sidecar reaches: it reads META only, refuses the same way, and writes
    /// nothing (redb's own open, before it, is the write ADR-190 documents).
    #[test]
    #[allow(clippy::disallowed_methods)]
    fn the_check_after_the_open_refuses_a_store_one_release_too_old_naming_the_release_that_upgrades_it()
     {
        let (_dir, path) = a_store_one_release_too_old();
        std::fs::remove_file(sidecar_path(&path)).unwrap();
        let db = Database::create(&path).unwrap();
        let before = snapshot(&path);
        match refuse_other_schema(&db, &path, &BuildVersions::ours()) {
            Err(StorageError::RefusedStore { kind: RefusedKind::Older, why }) => {
                assert!(why.contains("left no kimmy.format"), "{why}");
                assert!(why.contains(&no_upgrade_of(UPGRADES_FROM - 1)), "{why}");
            }
            other => panic!("expected an older-store refusal, got {other:?}"),
        }
        assert!(snapshot(&path) == before, "the refusal changed the store or wrote a sidecar");
        assert_eq!(stored_version(&db).unwrap(), Some(UPGRADES_FROM - 1));
    }

    // --- schema 15: a stage's row can hold its abandon ---

    const STAGE: &str = "orders.__stg.s15";

    /// The stage's row as `engine` keeps it: `None` with no row, else the abandon it holds.
    fn the_stage_row(engine: &Engine) -> Option<Option<kimmy_core::Stamp>> {
        let txn = engine.db().begin_read().unwrap();
        crate::register::stage_row_named_read(&txn, kimmy_core::CollectionId::derive("shop", STAGE))
            .unwrap()
            .map(|row| row.abandoned)
    }

    fn with_a_stage(engine: &Engine) {
        engine.create_collection("shop", "orders").unwrap();
        let deadline = kimmy_core::Hlc::new(crate::physical_now_ms() + 60_000, 0);
        engine.create_stage("shop", STAGE, kimmy_core::MergePolicy::Document, deadline).unwrap();
    }

    /// A store of schema 14 holding a stage's row is upgraded with the row as it was, and the stage's abandon is kept in it after.
    #[test]
    fn a_schema_14_store_holding_a_stage_is_upgraded_with_its_row_as_it_was_and_keeps_an_abandon_after()
     {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        {
            let engine = Engine::open_as(&path, None, &previous()).unwrap();
            with_a_stage(&engine);
            assert_eq!(
                the_stage_row(&engine),
                Some(None),
                "premise: the stage's row, holding no abandon"
            );
        }
        assert_eq!(meta_schema(&path), Some(UPGRADES_FROM), "premise: a store of schema 15");
        let engine = Engine::open(&path).expect("a store of schema 15 is upgraded");
        assert_eq!(
            stored_version(engine.db()).unwrap(),
            Some(SCHEMA_VERSION),
            "to this build's schema"
        );
        assert_eq!(
            the_stage_row(&engine),
            Some(None),
            "the step changes no row: the stage's row reads as it did"
        );
        assert!(
            engine.abandon_stage_of_this_origin("shop", STAGE, &|| true).unwrap(),
            "the stage is abandoned after"
        );
        assert!(the_stage_row(&engine).flatten().is_some(), "and its row holds the abandon");
    }

    /// A build of schema 14 never opens a store whose stage rows can hold an abandon: it refuses one this build wrote, holding one, as a
    /// newer build's, and writes nothing to it.
    #[test]
    fn a_schema_14_build_refuses_a_store_holding_an_abandoned_stage_and_writes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        {
            let engine = Engine::open(&path).unwrap();
            with_a_stage(&engine);
            assert!(engine.abandon_stage_of_this_origin("shop", STAGE, &|| true).unwrap());
            assert!(
                the_stage_row(&engine).flatten().is_some(),
                "premise: the stage's row holds its abandon"
            );
        }
        let before = snapshot(&path);
        match Engine::open_as(&path, None, &previous()) {
            Err(StorageError::RefusedStore { kind: RefusedKind::Newer, why }) => {
                assert!(why.contains(&format!("storage schema {SCHEMA_VERSION}")), "{why}");
            }
            Err(other) => panic!("refused with the wrong error: {other}"),
            Ok(_) => panic!("a build of schema 15 opened a store of schema 16"),
        }
        assert!(snapshot(&path) == before, "the store or its sidecar changed");
    }

    /// With no sidecar, the store's META says the previous release's schema, and the store is upgraded all the same.
    #[test]
    fn a_previous_release_store_with_no_sidecar_is_upgraded() {
        let (_dir, path) = a_previous_release_store();
        std::fs::remove_file(sidecar_path(&path)).unwrap();
        drop(Engine::open(&path).expect("opened through the read-only check"));
        assert_eq!(meta_schema(&path), Some(SCHEMA_VERSION));
        assert_eq!(read_sidecar(&path).unwrap().schema, SCHEMA_VERSION);
    }

    /// A backup the previous release wrote is restored by this build at this build's schema, through the same steps.
    #[test]
    fn a_backup_of_the_previous_release_restores_at_this_schema() {
        let (_dir, path) = a_previous_release_store();
        let mut backup = Vec::new();
        {
            let engine = Engine::open_as(&path, None, &previous()).unwrap();
            engine.backup_to(&mut backup, crate::WalkScope::Request).unwrap();
        }
        let dir = tempfile::tempdir().unwrap();
        let restored = dir.path().join("kimmy.redb");
        crate::backup::restore(&restored, &mut backup.as_slice()).expect("restored");
        assert_eq!(
            meta_schema(&restored),
            Some(SCHEMA_VERSION),
            "META records this build's schema"
        );
        assert_eq!(
            read_sidecar(&restored).unwrap().schema,
            SCHEMA_VERSION,
            "and so does the sidecar"
        );
        let engine = Engine::open(&restored).unwrap();
        let c = engine.get_collection("shop", "orders").unwrap();
        assert!(
            engine.get(&c, &kimmy_core::DocId::Int64(1)).unwrap().is_some(),
            "the document is kept"
        );
    }

    /// A schema with no step to it is refused, and nothing is committed: the store keeps its schema.
    #[test]
    #[allow(clippy::disallowed_methods)]
    fn an_upgrade_with_no_step_to_a_schema_is_refused_and_commits_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        drop(Engine::open(&path).unwrap());
        let ahead = BuildVersions {
            schema: SCHEMA_VERSION + 1,
            upgrades_from: SCHEMA_VERSION,
            ..BuildVersions::ours()
        };
        let db = Database::create(&path).unwrap();
        let refused = upgrade(&db, &path, &ahead, &|_| Ok(()));
        assert!(
            matches!(&refused, Err(StorageError::Database(why)) if why.contains(&format!("no step to storage schema {}", SCHEMA_VERSION + 1))),
            "{refused:?}"
        );
        assert_eq!(stored_version(&db).unwrap(), Some(SCHEMA_VERSION), "nothing committed");
    }

    /// A previous-release store with no sidecar, stopped between the raise and the upgrade's commit: the raise names no build, so
    /// the next start still reads the store's writer as unknown and resets the tombstone horizon.
    #[test]
    fn a_raise_over_no_sidecar_names_no_build() {
        let (_dir, path) = a_previous_release_store();
        std::fs::remove_file(sidecar_path(&path)).unwrap();
        hooks::STOP_AFTER_RAISE.with(|s| s.set(true));
        let stopped = Engine::open(&path);
        hooks::STOP_AFTER_RAISE.with(|s| s.set(false));
        assert!(stopped.is_err(), "the hook stops the open");
        drop(stopped);
        let sidecar = read_sidecar(&path).unwrap();
        assert_eq!((sidecar.schema, sidecar.written_by.as_str()), (SCHEMA_VERSION, "unknown"));
        drop(Engine::open(&path).expect("the next start finishes the upgrade"));
        assert_eq!(meta_schema(&path), Some(SCHEMA_VERSION));
    }

    /// The upgrade forgets every snapshot pull the store had in flight, with the carry it staged: the pull starts again at its first
    /// page under this build.
    #[test]
    #[allow(clippy::disallowed_methods)]
    fn the_upgrade_forgets_every_snapshot_pull_in_flight() {
        let (_dir, path) = a_previous_release_store();
        let peer = kimmy_core::NodeId::generate();
        {
            let db = Database::create(&path).unwrap();
            let txn = db.begin_write().unwrap();
            {
                let mut progress = txn.open_table(tables::SNAPSHOT_PROGRESS).unwrap();
                progress.insert(peer.to_bytes().as_slice(), b"a cursor".as_slice()).unwrap();
                let mut staged = txn.open_table(tables::SNAPSHOT_CARRY_STAGE).unwrap();
                staged
                    .insert(
                        [peer.to_bytes().as_slice(), &[0, 1, 2]].concat().as_slice(),
                        b"row".as_slice(),
                    )
                    .unwrap();
            }
            txn.commit().unwrap();
        }
        let engine = Engine::open(&path).unwrap();
        assert!(!engine.snapshot_progress_recorded(peer, None).unwrap(), "no pull is resumed");
        drop(engine);
        let db = Database::create(&path).unwrap();
        let txn = db.begin_read().unwrap();
        for (name, table) in [
            ("progress", tables::SNAPSHOT_PROGRESS),
            ("staged carry", tables::SNAPSHOT_CARRY_STAGE),
        ] {
            match txn.open_table(table) {
                Ok(rows) => assert!(rows.first().unwrap().is_none(), "the {name} is forgotten"),
                Err(redb::TableError::TableDoesNotExist(_)) => {}
                Err(e) => panic!("{name}: {e}"),
            }
        }
    }

    /// A step that rewrites rows is refused, before anything is written, on a volume without room for a second copy of the store;
    /// a volume whose free space cannot be read is not refused.
    #[test]
    fn an_upgrade_that_rewrites_needs_room_for_a_second_copy() {
        let path = std::path::Path::new("/data/kimmy.redb");
        match refuse_without_room(path, 1_000, Some(999)) {
            Err(StorageError::RefusedStore { kind: RefusedKind::Other, why }) => {
                assert!(why.contains("1000 bytes free") && why.contains("999 are"), "{why}");
                assert!(why.contains("Nothing was changed"), "{why}");
            }
            other => panic!("not refused: {other:?}"),
        }
        assert!(refuse_without_room(path, 1_000, Some(1_000)).is_ok());
        assert!(refuse_without_room(path, 1_000, None).is_ok());
        assert!(available_bytes(&std::env::temp_dir().join("x")).is_some_and(|n| n > 0));
    }

    /// A backup that records no schema is refused, and nothing is written: nothing would say which steps it needs.
    #[test]
    fn a_backup_that_records_no_schema_is_refused() {
        let (_dir, path) = a_previous_release_store();
        let mut backup = Vec::new();
        {
            let engine = Engine::open(&path).unwrap();
            engine.backup_to(&mut backup, crate::WalkScope::Request).unwrap();
        }
        // magic (8), format (1), node (16), time (8); then records of a tag and two length-prefixed chunks, META first. The schema's
        // record is renamed, so the backup holds no schema and is otherwise whole.
        let mut at = 8 + 1 + 16 + 8;
        let chunk = |bytes: &[u8], at: usize| {
            (at + 4, u32::from_be_bytes(bytes[at..at + 4].try_into().unwrap()) as usize)
        };
        loop {
            let (key, key_len) = chunk(&backup, at + 1);
            let (value, value_len) = chunk(&backup, key + key_len);
            if &backup[key..key + key_len] == tables::META_FORMAT_VERSION.as_bytes() {
                backup[key] = b'F';
                break;
            }
            at = value + value_len;
        }
        let dir = tempfile::tempdir().unwrap();
        let restored = dir.path().join("kimmy.redb");
        match crate::backup::restore(&restored, &mut backup.as_slice()) {
            Err(StorageError::Database(why)) => {
                assert!(why.contains("records no storage schema"), "{why}")
            }
            other => panic!("not refused: {other:?}"),
        }
        let left: Vec<_> =
            std::fs::read_dir(dir.path()).unwrap().map(|e| e.unwrap().file_name()).collect();
        assert!(left.is_empty(), "nothing is written: {left:?}");
    }

    /// Schema 16 -> 17 refuses a store containing pre-existing collections matching
    /// `*.__summaries` or `*.__summaries.*`, before touching the sidecar or store, so 0.68.x
    /// can still open it and rename/drop them.
    #[test]
    #[allow(clippy::disallowed_methods)]
    fn schema_16_to_17_refuses_preexisting_reserved_summary_names_without_touching_store() {
        let (_dir, path) = a_previous_release_store();
        // Inject a pre-existing user collection named `chats.__summaries` and `logs.__summaries.v1`
        // directly into the schema-16 store's COLLECTIONS table (which 0.68.x allowed).
        {
            let db = Database::create(&path).unwrap();
            let txn = db.begin_write().unwrap();
            {
                let mut colls = txn.open_table(tables::COLLECTIONS).unwrap();
                for name in ["chats.__summaries", "logs.__summaries.v1"] {
                    let meta = crate::meta::CollectionMeta::new(
                        kimmy_core::CollectionId::derive("shop", name),
                        "shop",
                        name,
                        kimmy_core::Hlc::new(100, 0),
                        None,
                    );
                    colls
                        .insert(("shop", name), serde_json::to_vec(&meta).unwrap().as_slice())
                        .unwrap();
                }
            }
            txn.commit().unwrap();
        }

        // Capture store + sidecar before attempting upgrade.
        let before = snapshot(&path);
        match Engine::open(&path) {
            Err(StorageError::RefusedStore { kind: RefusedKind::Other, why }) => {
                assert!(why.contains("shop.chats.__summaries"), "{why}");
                assert!(why.contains("shop.logs.__summaries.v1"), "{why}");
                assert!(why.contains("0.68.x"), "{why}");
                assert!(why.contains("Nothing was changed"), "{why}");
            }
            Err(other) => panic!("expected RefusedStore, got {other}"),
            Ok(_) => panic!("schema 16 store with pre-existing .__summaries must be refused"),
        }
        assert_eq!(
            snapshot(&path).1,
            before.1,
            "refused upgrade must leave the sidecar completely untouched"
        );
        assert_eq!(meta_schema(&path), Some(UPGRADES_FROM));
        assert_eq!(read_sidecar(&path).unwrap().schema, UPGRADES_FROM);

        // And a backup taken of that schema-16 store is also refused at restore time.
        let mut backup = Vec::new();
        {
            let engine = Engine::open_as(&path, None, &previous()).unwrap();
            engine.backup_to(&mut backup, crate::WalkScope::Request).unwrap();
        }
        let restore_dir = tempfile::tempdir().unwrap();
        let restored = restore_dir.path().join("kimmy.redb");
        match crate::backup::restore(&restored, &mut backup.as_slice()) {
            Err(StorageError::RefusedStore { kind: RefusedKind::Other, why }) => {
                assert!(why.contains("shop.chats.__summaries"), "{why}");
            }
            other => panic!("expected RefusedStore on backup restore, got {other:?}"),
        }
    }
}
