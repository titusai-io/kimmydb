//! The record that the version vector covers the oplog, so an open need not
//! walk the oplog to check it (ADR-173's addendum of 2026-09-26).
//!
//! `Engine::open` used to walk every oplog entry, keys and values, on every
//! start, to raise `OPLOG_VERSIONS` over whatever it did not cover. On a store
//! where invariant I holds -- every entry at or below the vector for its
//! origin, or held (`OPLOG_HELD`) -- that walk raises nothing, and on a cold
//! page cache it cost about 30 s per GB of oplog read (round 0420, on the lab
//! host). The record says a walk, or a rewind's lowering, has left I holding;
//! every writer of every build that can open the store keeps it; so an open
//! that finds the record skips the walk.
//!
//! The record is its own table, [`tables::VECTOR_VERIFIED`], and not a key in
//! `META`, because a backup copies `META` and lists its tables by hand: no
//! build's backup carries a table it does not list, so a restore -- which
//! does not carry `OPLOG_HELD`, and before ADR-244 left I broken, as an older
//! build's restore still does -- never carries the record, whichever build
//! restores it.

use redb::{ReadTransaction, ReadableDatabase, ReadableTable};

use tracing::warn;

use crate::error::Result;
use crate::tables;

/// What the record claims, versioned. The record counts only under this
/// exact epoch.
///
/// **The rule for changing it** (ADR-173's addendum): a change that only
/// *weakens* what the vector must cover may keep it. A change that
/// *strengthens* invariant I must bump it **and** ship with a rollback
/// boundary, a schema bump under ADR-190, that excludes every build that does
/// not keep the new I. Otherwise an older build could write under the old I
/// while a record written by the new one claims the new.
pub(crate) const I_EPOCH: u8 = 1;

/// The one key the table holds.
const KEY: &str = "verified";

/// Epoch, schema, rows, logical bytes, elapsed milliseconds.
const LEN: usize = 1 + 1 + 8 + 8 + 8;

/// What the walk that verified the vector found. Kept in the record so that
/// the open which skips the walk, and `/metrics`, can say what it would have
/// cost.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VerifiedWalk {
    /// Oplog entries the walk read.
    pub rows: u64,
    /// Their keys' and values' lengths, summed: logical bytes, not the bytes
    /// of the file, which redb's pages and free space make larger.
    pub logical_bytes: u64,
    /// How long the walk took.
    pub elapsed_ms: u64,
}

fn encode(schema: u8, walk: &VerifiedWalk) -> [u8; LEN] {
    let mut out = [0u8; LEN];
    out[0] = I_EPOCH;
    out[1] = schema;
    out[2..10].copy_from_slice(&walk.rows.to_be_bytes());
    out[10..18].copy_from_slice(&walk.logical_bytes.to_be_bytes());
    out[18..26].copy_from_slice(&walk.elapsed_ms.to_be_bytes());
    out
}

/// The record's walk, when it is one this build and this store's schema
/// count: exactly the right length, this build's epoch, the store's schema.
/// Anything else is no record, and the open walks.
fn decode(raw: &[u8], schema: u8) -> Option<VerifiedWalk> {
    if raw.len() != LEN || raw[0] != I_EPOCH || raw[1] != schema {
        return None;
    }
    let u64_at = |at: usize| u64::from_be_bytes(raw[at..at + 8].try_into().expect("8 bytes"));
    Some(VerifiedWalk { rows: u64_at(2), logical_bytes: u64_at(10), elapsed_ms: u64_at(18) })
}

/// The record, read inside `txn`, if it counts for `schema`.
///
/// **Never fails.** A missing table is no record: the table is created with the
/// others at open, and a store an older build wrote has none until then. Any
/// other error reading it is no record too, logged: the record only ever lets
/// an open skip work, so an open that cannot read it walks, which is always
/// correct, rather than refusing to start over a table that exists to save
/// time.
pub(crate) fn read(txn: &ReadTransaction, schema: u8) -> Result<Option<VerifiedWalk>> {
    let unreadable = |error: &dyn std::fmt::Display| {
        warn!(
            %error,
            "could not read the record that the version vector is verified; the open walks \
             the oplog instead"
        );
    };
    let table = match txn.open_table(tables::VECTOR_VERIFIED) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(e) => {
            unreadable(&e);
            return Ok(None);
        }
    };
    match table.get(KEY) {
        Ok(raw) => Ok(raw.and_then(|raw| decode(raw.value(), schema))),
        Err(e) => {
            unreadable(&e);
            Ok(None)
        }
    }
}

/// [`read`] on a database, in a transaction of its own.
pub(crate) fn read_db(db: &redb::Database, schema: u8) -> Result<Option<VerifiedWalk>> {
    read(&db.begin_read()?, schema)
}

/// Record that the vector covers the oplog, as `walk` found it. Only ever
/// called in the transaction that leaves invariant I holding: the open's
/// walk, and a rewind's lowering of the vectors.
pub(crate) fn write(txn: &crate::capture::Txn, schema: u8, walk: &VerifiedWalk) -> Result<()> {
    txn.open_table(tables::VECTOR_VERIFIED)?.insert(KEY, encode(schema, walk).as_slice())?;
    Ok(())
}

/// The variable that makes an open walk even with a record, as
/// `docs/operations.md` names it.
const FORCE_VARIABLE: &str = "KIMMY_VERIFY_OPLOG_AT_OPEN";

/// Whether an open should walk even with a record: [`FORCE_VARIABLE`] set to
/// `1`. The walk then rewrites the record. Read once per open.
pub(crate) fn forced() -> bool {
    #[cfg(test)]
    if test_support::forced_on_this_thread() {
        return true;
    }
    forced_by(std::env::var_os(FORCE_VARIABLE).as_deref())
}

/// Whether [`FORCE_VARIABLE`]'s value, if set, forces the walk: exactly `1`.
fn forced_by(value: Option<&std::ffi::OsStr>) -> bool {
    value.is_some_and(|v| v == "1")
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::cell::Cell;

    thread_local! {
        static FAIL_BEFORE_THE_RAISE_COMMITS: Cell<bool> = const { Cell::new(false) };
        static FORCED: Cell<bool> = const { Cell::new(false) };
        static FAIL_AFTER_THE_ARRIVAL_REPAIR: Cell<bool> = const { Cell::new(false) };
    }

    /// Fail the next open on this thread just after the arrival index's repair
    /// commits and before the record is written.
    pub(crate) fn fail_after_the_arrival_repair() {
        FAIL_AFTER_THE_ARRIVAL_REPAIR.with(|f| f.set(true));
    }

    pub(crate) fn fails_after_the_arrival_repair() -> bool {
        FAIL_AFTER_THE_ARRIVAL_REPAIR.with(|f| f.replace(false))
    }

    /// Run `f` with the opens on this thread walking, as
    /// `KIMMY_VERIFY_OPLOG_AT_OPEN=1` makes every open do. On this thread
    /// only, not through the environment: `cargo test` runs the tests as
    /// threads of one process, and a variable set by one made another's open
    /// walk where it was meant to skip.
    ///
    /// **Only an open on the calling thread is forced.** One that `f` spawns
    /// onto another thread skips as usual. Nested, the inner call leaves the
    /// outer one's forcing as it found it.
    pub(crate) fn forcing<T>(f: impl FnOnce() -> T) -> T {
        struct Restore(bool);
        impl Drop for Restore {
            fn drop(&mut self) {
                FORCED.with(|f| f.set(self.0));
            }
        }
        let _restore = Restore(FORCED.with(|f| f.replace(true)));
        f()
    }

    pub(crate) fn forced_on_this_thread() -> bool {
        FORCED.with(Cell::get)
    }

    /// Fail the next open's walk on this thread just before the transaction
    /// carrying its raise commits.
    pub(crate) fn fail_before_the_raise_commits() {
        FAIL_BEFORE_THE_RAISE_COMMITS.with(|f| f.set(true));
    }

    pub(crate) fn fails_before_the_raise_commits() -> bool {
        FAIL_BEFORE_THE_RAISE_COMMITS.with(|f| f.replace(false))
    }

    /// Write raw bytes as the record, for the tests of what does not count.
    pub(crate) fn write_raw(db: &redb::Database, raw: &[u8]) {
        let txn = db.begin_write().unwrap();
        txn.open_table(crate::tables::VECTOR_VERIFIED).unwrap().insert(super::KEY, raw).unwrap();
        txn.commit().unwrap();
    }

    pub(crate) fn encode(schema: u8, walk: &super::VerifiedWalk) -> Vec<u8> {
        super::encode(schema, walk).to_vec()
    }
}

#[cfg(test)]
mod tests {
    use kimmy_core::Epoch;
    use std::path::{Path, PathBuf};

    use bson::doc;
    use kimmy_core::{Hlc, NodeId, OpKind, OplogEntry, Stamp, VersionVector};
    use proptest::prelude::*;
    use redb::{ReadableDatabase, ReadableTable, ReadableTableMetadata};

    use super::test_support::forcing;
    use super::*;
    use crate::codec;
    use crate::engine::{Engine, Position, WriterHolder};
    use crate::log_capture::logs_of;
    use crate::meta::CollectionMeta;

    // --- helpers ---

    /// Change the raw store under a closed engine.
    fn raw(path: &Path, f: impl FnOnce(&crate::capture::Txn)) {
        let db = redb::Database::create(path).unwrap();
        let txn = db.begin_write().unwrap();
        let txn = crate::capture::Unlogged::new(txn);
        f(&txn);
        txn.commit().unwrap();
    }

    fn record_of(path: &Path) -> Option<Vec<u8>> {
        let db = redb::Database::create(path).unwrap();
        let txn = db.begin_read().unwrap();
        let table = match txn.open_table(tables::VECTOR_VERIFIED) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => return None,
            Err(e) => panic!("{e}"),
        };
        table.get(KEY).unwrap().map(|v| v.value().to_vec())
    }

    fn wipe_vector(txn: &crate::capture::Txn) {
        txn.open_table(tables::OPLOG_VERSIONS).unwrap().retain(|_, _| false).unwrap();
    }

    /// A store with some local history, closed.
    fn store(docs: i64) -> (tempfile::TempDir, PathBuf, VersionVector) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let vector = {
            let engine = Engine::open(&path).unwrap();
            let coll = engine.create_collection("app", "docs").unwrap();
            for i in 0..docs {
                engine.insert(&coll, doc! { "_id": i, "pad": "x".repeat(1_000) }).unwrap();
            }
            engine.version_vector().unwrap()
        };
        (dir, path, vector)
    }

    /// Invariant I on the tables, and witnessed at or above servable: what a
    /// forced walk would find nothing to raise over.
    fn a_walk_would_raise_nothing(engine: &Engine) -> std::result::Result<(), String> {
        let txn = engine.db().begin_read().unwrap();
        let oplog = txn.open_table(tables::OPLOG).unwrap();
        let held = txn.open_table(tables::OPLOG_HELD).unwrap();
        let servable = Engine::read_versions_in(&txn, tables::OPLOG_VERSIONS).unwrap();
        let witnessed = Engine::read_versions_in(&txn, tables::OPLOG_WITNESSED).unwrap();
        for row in oplog.iter().unwrap() {
            let (key, _) = row.unwrap();
            let stamp = codec::decode_oplog_key(key.value()).unwrap();
            if stamp.hlc > servable.get(stamp.origin()) && held.get(key.value()).unwrap().is_none()
            {
                return Err(format!("{stamp:?} is above the vector and not held"));
            }
        }
        for (node, hlc) in servable.iter() {
            if witnessed.get(node) < hlc {
                return Err(format!("witnessed is below servable for {node:?}"));
            }
        }
        Ok(())
    }

    // --- (a) the record: what counts, and what does not ---

    /// Whatever is wrong with the record, the open walks, and leaves a record
    /// that counts. The vector is wiped under each, so only a walk puts it back.
    #[test]
    fn anything_but_an_exact_record_walks_and_is_rewritten() {
        let schema = crate::migrate::SCHEMA_VERSION;
        let walk = VerifiedWalk { rows: 1, logical_bytes: 2, elapsed_ms: 3 };
        let good = test_support::encode(schema, &walk);
        let mut other_epoch = good.clone();
        other_epoch[0] = I_EPOCH + 1;
        let mut other_schema = good.clone();
        other_schema[1] = schema - 1;
        type Spoil = Box<dyn Fn(&crate::capture::Txn)>;
        let cases: [(&str, Spoil); 5] = [
            (
                "no table",
                Box::new(|txn| {
                    txn.delete_table(tables::VECTOR_VERIFIED).unwrap();
                }),
            ),
            (
                "no key",
                Box::new(|txn| {
                    txn.open_table(tables::VECTOR_VERIFIED).unwrap().remove(KEY).unwrap();
                }),
            ),
            (
                "a short value",
                Box::new(move |txn| {
                    txn.open_table(tables::VECTOR_VERIFIED)
                        .unwrap()
                        .insert(KEY, &good[..25])
                        .unwrap();
                }),
            ),
            (
                "another epoch",
                Box::new(move |txn| {
                    txn.open_table(tables::VECTOR_VERIFIED)
                        .unwrap()
                        .insert(KEY, other_epoch.as_slice())
                        .unwrap();
                }),
            ),
            (
                "another schema",
                Box::new(move |txn| {
                    txn.open_table(tables::VECTOR_VERIFIED)
                        .unwrap()
                        .insert(KEY, other_schema.as_slice())
                        .unwrap();
                }),
            ),
        ];
        for (what, spoil) in cases {
            let (_dir, path, vector) = store(3);
            raw(&path, |txn| {
                wipe_vector(txn);
                spoil(txn);
            });
            let engine = Engine::open(&path).unwrap();
            assert_eq!(engine.version_vector().unwrap(), vector, "{what}: the open walked");
            let walk = engine.version_vector_verified().unwrap().expect("a record that counts");
            assert!(walk.rows > 0, "{what}: the record carries the walk's rows");
        }
    }

    /// A record that counts is trusted: with it, the open does not walk. The
    /// vector wiped under it stays wiped, which is the proof the walk was
    /// skipped -- and why only a writer that keeps I may leave the record.
    #[test]
    fn an_exact_record_is_trusted_and_the_escape_hatch_walks_anyway() {
        let (_dir, path, vector) = store(3);
        drop(Engine::open(&path).unwrap());
        raw(&path, wipe_vector);
        {
            let engine = Engine::open(&path).unwrap();
            assert!(engine.version_vector().unwrap().is_empty(), "skipped: nothing raised");
        }
        let engine = forcing(|| Engine::open(&path).unwrap());
        assert_eq!(engine.version_vector().unwrap(), vector, "forced: the walk raised it back");
    }

    // --- (b) what a skipping open reads ---

    /// An open that skips reads a fixed amount, whatever the oplog's size; an
    /// open that walks reads the oplog. Metered at the storage backend, so no
    /// page cache can hide a read.
    ///
    /// Release builds only, and run in CI's release job: in a debug build
    /// redb's own open reads every allocated page (its
    /// `mark_allocated_page_for_debug`, under `debug_assertions`), so every
    /// open there reads the whole file whatever this code does. Measured in
    /// release: the skipping open read 69,961 bytes at 500, 3,000 and 6,000
    /// documents, and the walking one 0.76, 4.2 and 8.4 MB.
    #[test]
    #[cfg_attr(
        debug_assertions,
        ignore = "redb reads every allocated page at open in a debug build; run with --release"
    )]
    fn a_skipping_open_reads_a_fixed_amount_and_a_walking_one_reads_the_oplog() {
        let read = |docs: i64| {
            let (_dir, path, _) = store(docs);
            drop(Engine::open(&path).unwrap());
            let metered = |force: bool| {
                let scope = crate::hold_meter::Scope::walk();
                let engine = if force {
                    forcing(|| Engine::open(&path).unwrap())
                } else {
                    Engine::open(&path).unwrap()
                };
                let (meter, _) = scope.finish();
                // The forced walk rewrote the record with the oplog's size.
                (meter.read_bytes, engine.version_vector_verified().unwrap().unwrap().logical_bytes)
            };
            let (skipped, _) = metered(false);
            let (walked, logical) = metered(true);
            (skipped, walked, logical)
        };
        let (small_skip, small_walk, _) = read(500);
        let (large_skip, large_walk, large_logical) = read(6_000);
        assert!(large_logical > 6_000_000, "the large oplog holds some 6 MB: {large_logical}");
        assert!(large_walk >= large_logical, "the walk read the oplog: {large_walk}");
        assert!(large_walk > small_walk * 5, "the walk grows with the oplog");
        assert_eq!(large_skip, small_skip, "the skipping open reads the same at either size");
        assert!(large_skip < 256 * 1024, "the skipping open read {large_skip} bytes");
    }

    // --- (d) restore, and restore --until ---

    /// A restore carries no record, whichever build restores it; the first
    /// open walks. A rewind after it (`restore --until`) leaves a record that
    /// is true, and the open after that skips with the vector a walk gives.
    #[test]
    fn restore_carries_no_record_and_restore_until_leaves_a_true_one() {
        let (_dir, path, _) = store(10);
        let mut backup = Vec::new();
        let until = {
            let engine = Engine::open(&path).unwrap();
            let coll = engine.get_collection("app", "docs").unwrap();
            let until = engine
                .read_oplog_from(Hlc::ZERO, usize::MAX, crate::WalkScope::Background)
                .unwrap()[5]
                .stamp
                .hlc;
            engine.insert(&coll, doc! { "_id": "late" }).unwrap();
            engine.backup_to(&mut backup, crate::WalkScope::Request).unwrap();
            until
        };
        let restored_dir = tempfile::tempdir().unwrap();
        let restored = restored_dir.path().join("kimmy.redb");
        crate::backup::restore(&restored, &mut backup.as_slice()).unwrap();
        assert_eq!(record_of(&restored), None, "a restored store carries no record");

        // As `kimmyd restore --until` does: open, rewind, close.
        let (before, after, recorded) = {
            let engine = Engine::open(&restored).unwrap();
            let before = engine.oplog_entries().unwrap();
            engine.rewind_to(until).unwrap();
            let recorded = engine.version_vector_verified().unwrap().expect("a record");
            (before, engine.oplog_entries().unwrap(), recorded)
        };
        assert!(after < before, "the rewind removed entries: {before} -> {after}");
        assert_eq!(recorded.rows, after, "the rewind rewrote the record with what it walked");
        let logged = logs_of(|| drop(Engine::open(&restored).unwrap()));
        assert!(logged.contains("skipped the oplog walk"), "{logged}");
        let skipped = Engine::open(&restored).unwrap().version_vector().unwrap();
        let walked = forcing(|| Engine::open(&restored).unwrap()).version_vector().unwrap();
        assert_eq!(skipped, walked);
    }

    // --- the variable ---

    /// The variable's name is the one the operations guide gives, and only
    /// `1` forces the walk.
    #[test]
    fn the_variable_forces_the_walk_only_when_it_is_one() {
        use std::ffi::OsStr;
        assert_eq!(FORCE_VARIABLE, "KIMMY_VERIFY_OPLOG_AT_OPEN");
        assert!(forced_by(Some(OsStr::new("1"))));
        for value in ["0", "", "true", "yes", " 1", "1 ", "01"] {
            assert!(!forced_by(Some(OsStr::new(value))), "{value:?} forces the walk");
        }
        assert!(!forced_by(None));
    }

    /// Nested, the inner forcing leaves the outer's as it was, and the
    /// forcing reaches no other thread.
    #[test]
    fn forcing_nests_and_stays_on_its_thread() {
        assert!(!test_support::forced_on_this_thread());
        forcing(|| {
            forcing(|| assert!(forced()));
            assert!(forced(), "the inner forcing ended the outer's");
            let elsewhere = std::thread::spawn(test_support::forced_on_this_thread).join().unwrap();
            assert!(!elsewhere, "a spawned thread is forced");
        });
        assert!(!test_support::forced_on_this_thread());
    }

    // --- (f) the two lines ---

    #[test]
    fn an_open_says_whether_it_walked_and_what_the_walk_found() {
        let (_dir, path, _) = store(4);
        raw(&path, |txn| {
            txn.delete_table(tables::VECTOR_VERIFIED).unwrap();
        });
        let walked = logs_of(|| drop(Engine::open(&path).unwrap()));
        assert!(walked.contains("checked the version vector against the oplog"), "{walked}");
        for field in ["elapsed_ms=", "rows=", "logical_bytes=", "raised=false"] {
            assert!(walked.contains(field), "{field}: {walked}");
        }
        let skipped = logs_of(|| drop(Engine::open(&path).unwrap()));
        assert!(
            skipped.contains("skipped the oplog walk: the version vector is verified"),
            "{skipped}"
        );
        for field in ["rows=", "logical_bytes=", "walk_ms=", "oplog_entries="] {
            assert!(skipped.contains(field), "{field}: {skipped}");
        }
        assert!(!skipped.contains("checked the version vector"), "{skipped}");
    }

    /// A skip says what the last walk read and what the oplog holds now,
    /// which differ once the store has been written since: a store verified
    /// empty and then loaded skipped with `rows=0` and nothing to say how
    /// much it held (round 0430).
    #[test]
    fn a_skip_says_what_the_oplog_holds_now_beside_what_the_walk_read() {
        let (_dir, path, _) = store(0);
        {
            let engine = Engine::open(&path).unwrap();
            let coll = engine.get_collection("app", "docs").unwrap();
            for i in 0..5 {
                engine.insert(&coll, doc! { "_id": 100 + i }).unwrap();
            }
        }
        let now = Engine::open(&path).unwrap().oplog_entries().unwrap();
        let skipped = logs_of(|| drop(Engine::open(&path).unwrap()));
        let recorded = record_of(&path).unwrap();
        let rows = decode(&recorded, crate::migrate::SCHEMA_VERSION).unwrap().rows;
        assert!(rows < now, "premise: written since the walk: {rows} then, {now} now");
        assert!(skipped.contains(&format!("rows={rows}")), "{skipped}");
        assert!(skipped.contains(&format!("oplog_entries={now}")), "{skipped}");
    }

    /// A record that cannot be read is no record, not a failed open: here a
    /// table of the name with other types, read directly, since the open's
    /// ensure-tables step would refuse it first (and is why the types must
    /// never change, `tables::VECTOR_VERIFIED`).
    #[test]
    fn an_unreadable_record_is_no_record() {
        let dir = tempfile::tempdir().unwrap();
        let db = redb::Database::create(dir.path().join("raw.redb")).unwrap();
        {
            let txn = db.begin_write().unwrap();
            let other: redb::TableDefinition<u64, u64> =
                redb::TableDefinition::new("vector_verified");
            txn.open_table(other).unwrap().insert(1, 2).unwrap();
            txn.commit().unwrap();
        }
        let logged = logs_of(|| {
            assert_eq!(read_db(&db, crate::migrate::SCHEMA_VERSION).unwrap(), None);
        });
        assert!(logged.contains("could not read the record"), "{logged}");
    }

    /// The record and the raise it describes land together or not at all: a
    /// record committed ahead of its raise would stand over a vector the walk
    /// had not yet raised, and a crash between the two would leave it there.
    #[test]
    fn the_record_cannot_land_without_its_raise() {
        let (_dir, path, vector) = store(3);
        raw(&path, |txn| {
            wipe_vector(txn);
            txn.delete_table(tables::VECTOR_VERIFIED).unwrap();
        });
        test_support::fail_before_the_raise_commits();
        assert!(Engine::open(&path).is_err(), "the injected failure fails the open");
        assert_eq!(record_of(&path), None, "no record landed");
        {
            let db = redb::Database::create(&path).unwrap();
            let txn = db.begin_read().unwrap();
            assert!(
                txn.open_table(tables::OPLOG_VERSIONS).unwrap().is_empty().unwrap(),
                "no raise landed"
            );
        }
        let engine = Engine::open(&path).unwrap();
        assert_eq!(engine.version_vector().unwrap(), vector, "the next open walks and raises");
        assert!(engine.version_vector_verified().unwrap().is_some());
    }

    // --- the break: a writer that does not keep I, with the record present ---

    /// An entry appended without raising the vector or marking it held, as a
    /// build that did not keep I would. With the record present the open
    /// trusts the vector and does not raise over it: what the check below
    /// catches, and what the guard and the epoch rule exist to prevent.
    #[test]
    fn a_writer_that_breaks_i_under_the_record_is_what_the_check_catches() {
        let (_dir, path, _) = store(2);
        let engine = Engine::open(&path).unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();
        let stranger = remote(&coll, NodeId::generate(), 5, "stray");
        append_without_raising(&engine, &coll, &stranger);
        assert!(engine.version_vector_verified().unwrap().is_some());
        assert!(a_walk_would_raise_nothing(&engine).is_err(), "the check sees I broken");
    }

    fn remote(coll: &CollectionMeta, origin: NodeId, wall: u64, id: &str) -> OplogEntry {
        OplogEntry {
            stamp: Stamp::new(Hlc::new(wall, 0), origin, Epoch::ZERO),
            kind: OpKind::Insert,
            collection: coll.id,
            doc_id: Some(kimmy_core::DocId::String(id.into())),
            body: Some(bson::serialize_to_vec(&doc! { "_id": id }).unwrap()),
            meta: None,
        }
    }

    fn apply(engine: &Engine, coll: &CollectionMeta, entry: &OplogEntry, position: Position) {
        let txn = engine.begin_write(WriterHolder::Replication).unwrap();
        engine.apply_remote_in_txn(&txn, coll, entry, position).unwrap();
        txn.commit().unwrap();
    }

    /// A held append with its mark taken away: in the oplog and the index,
    /// above the vector, and not held.
    fn append_without_raising(engine: &Engine, coll: &CollectionMeta, entry: &OplogEntry) {
        apply(engine, coll, entry, Position::Hold);
        let db = engine.db();
        let txn = db.begin_write().unwrap();
        txn.open_table(tables::OPLOG_HELD)
            .unwrap()
            .remove(codec::oplog_key(&entry.stamp).as_slice())
            .unwrap();
        txn.commit().unwrap();
    }

    // --- the property: skip against walk ---

    #[derive(Clone, Debug)]
    enum Op {
        Local(u8),
        Remote {
            origin: usize,
            wall: u64,
            position: u8,
        },
        Release(usize),
        Absorb {
            mask: u8,
            wall: u64,
        },
        Orphan {
            origin: usize,
            wall: u64,
        },
        Collect(u64),
        Rewind(usize),
        Restore,
        /// A record from before a schema raise: the next open must walk.
        StaleSchema,
        /// A record under another `I_EPOCH`: the next open must walk.
        OtherEpoch,
        /// A store from before the vector was kept: no record, and an entry
        /// above the vector, unmarked.
        PreVector {
            origin: usize,
            wall: u64,
        },
        Reopen,
    }

    fn op() -> impl Strategy<Value = Op> {
        prop_oneof![
            4 => (1u8..4).prop_map(Op::Local),
            8 => (0usize..3, 1u64..60, 0u8..3)
                .prop_map(|(origin, wall, position)| Op::Remote { origin, wall, position }),
            2 => any::<usize>().prop_map(Op::Release),
            2 => (1u8..8, 1u64..60).prop_map(|(mask, wall)| Op::Absorb { mask, wall }),
            1 => (0usize..3, 1u64..60).prop_map(|(origin, wall)| Op::Orphan { origin, wall }),
            1 => (1u64..60).prop_map(Op::Collect),
            1 => any::<usize>().prop_map(Op::Rewind),
            1 => Just(Op::Restore),
            1 => Just(Op::StaleSchema),
            1 => Just(Op::OtherEpoch),
            1 => (0usize..3, 1u64..60).prop_map(|(origin, wall)| Op::PreVector { origin, wall }),
            2 => Just(Op::Reopen),
        ]
    }

    /// The keys of `OPLOG` and of `OPLOG_ARRIVAL_SEQ`, compared in order.
    fn arrival_index_keys_match_the_oplog(engine: &Engine) -> Result<(), String> {
        use redb::{ReadableDatabase, ReadableTable};
        let txn = engine.db().begin_read().map_err(|e| e.to_string())?;
        let oplog = txn.open_table(crate::tables::OPLOG).map_err(|e| e.to_string())?;
        let by_stamp =
            txn.open_table(crate::tables::OPLOG_ARRIVAL_SEQ).map_err(|e| e.to_string())?;
        let keys = |t: &dyn Fn() -> Vec<Vec<u8>>| t();
        let a = keys(&|| oplog.iter().unwrap().map(|r| r.unwrap().0.value().to_vec()).collect());
        let b = keys(&|| by_stamp.iter().unwrap().map(|r| r.unwrap().0.value().to_vec()).collect());
        if a == b {
            Ok(())
        } else {
            Err(format!(
                "the arrival index's keys differ from the oplog's: {} against {}",
                b.len(),
                a.len()
            ))
        }
    }

    struct Store {
        dirs: Vec<tempfile::TempDir>,
        path: PathBuf,
        engine: Option<Engine>,
        coll: CollectionMeta,
        origins: [NodeId; 3],
        applied: Vec<OplogEntry>,
        next: u64,
    }

    impl Store {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("kimmy.redb");
            let engine = Engine::open(&path).unwrap();
            let coll = engine.create_collection("app", "docs").unwrap();
            let origins = [NodeId::generate(), NodeId::generate(), NodeId::generate()];
            Self {
                dirs: vec![dir],
                path,
                engine: Some(engine),
                coll,
                origins,
                applied: Vec::new(),
                next: 0,
            }
        }

        fn engine(&self) -> &Engine {
            self.engine.as_ref().unwrap()
        }

        fn id(&mut self) -> String {
            self.next += 1;
            format!("d{}", self.next)
        }

        fn close(&mut self) {
            drop(self.engine.take());
        }

        fn open(&mut self) {
            self.engine = Some(Engine::open(&self.path).unwrap());
            self.coll = self.engine().get_collection("app", "docs").unwrap();
        }

        fn run(&mut self, op: &Op) {
            match *op {
                Op::Local(n) => {
                    for _ in 0..n {
                        let id = self.id();
                        self.engine().insert(&self.coll, doc! { "_id": id }).unwrap();
                    }
                }
                Op::Remote { origin, wall, position } => {
                    let id = self.id();
                    let entry = remote(&self.coll, self.origins[origin], wall, &id);
                    let position = match position {
                        0 => Position::Raise,
                        1 => Position::pushed(self.engine().origin()),
                        _ => Position::Hold,
                    };
                    apply(self.engine(), &self.coll, &entry, position);
                    self.applied.push(entry);
                }
                Op::Release(pick) => {
                    if !self.applied.is_empty() {
                        let entry = self.applied[pick % self.applied.len()].clone();
                        apply(
                            self.engine(),
                            &self.coll,
                            &entry,
                            Position::pushed(self.engine().origin()),
                        );
                    }
                }
                Op::Absorb { mask, wall } => {
                    let mut granted = VersionVector::new();
                    for (i, origin) in self.origins.iter().enumerate() {
                        if mask & (1 << i) != 0 {
                            granted.insert(
                                kimmy_core::Origin::new(*origin, kimmy_core::Epoch::ZERO),
                                Hlc::new(wall, 0),
                            );
                        }
                    }
                    self.engine().absorb_version_vector(&granted).unwrap();
                }
                Op::Orphan { origin, wall } => {
                    let stamp = Stamp::new(Hlc::new(wall, 7), self.origins[origin], Epoch::ZERO);
                    let db = self.engine().db();
                    let txn = db.begin_write().unwrap();
                    txn.open_table(tables::OPLOG_HELD)
                        .unwrap()
                        .insert(codec::oplog_key(&stamp).as_slice(), ())
                        .unwrap();
                    txn.commit().unwrap();
                }
                Op::Collect(wall) => {
                    self.engine()
                        .collect_garbage_at(wall, crate::gc::RetentionPolicy::new(0, 0))
                        .unwrap();
                }
                Op::Rewind(pick) => {
                    let local = self.engine().node_id();
                    let stamps: Vec<Hlc> = self
                        .engine()
                        .read_oplog_from(Hlc::ZERO, usize::MAX, crate::WalkScope::Background)
                        .unwrap()
                        .into_iter()
                        .filter(|e| e.stamp.node == local)
                        .map(|e| e.stamp.hlc)
                        .collect();
                    if self.engine().rewind_to(stamps[pick % stamps.len()]).is_ok() {
                        let verified = self.engine().version_vector_verified().unwrap();
                        assert!(verified.is_some(), "a rewind leaves a record");
                    }
                }
                Op::Restore => {
                    let servable = self.engine().version_vector().unwrap();
                    let mut backup = Vec::new();
                    self.engine().backup_to(&mut backup, crate::WalkScope::Request).unwrap();
                    self.close();
                    let dir = tempfile::tempdir().unwrap();
                    self.path = dir.path().join("kimmy.redb");
                    crate::backup::restore(&self.path, &mut backup.as_slice()).unwrap();
                    self.dirs.push(dir);
                    assert_eq!(record_of(&self.path), None, "a restore carries no record");
                    self.open();
                    // The restore re-derives the held marks, so its open raises
                    // nothing: the member claims the backup's servable vector, for
                    // both vectors, and not an entry it held as state (ADR-244).
                    assert_eq!(self.engine().version_vector().unwrap(), servable);
                    assert_eq!(self.engine().witnessed_vector().unwrap(), servable);
                }
                Op::StaleSchema => {
                    self.close();
                    let schema = crate::migrate::SCHEMA_VERSION;
                    let stale = test_support::encode(schema - 1, &VerifiedWalk::default());
                    let db = redb::Database::create(&self.path).unwrap();
                    test_support::write_raw(&db, &stale);
                    drop(db);
                    self.open();
                }
                Op::OtherEpoch => {
                    self.close();
                    let mut other = test_support::encode(
                        crate::migrate::SCHEMA_VERSION,
                        &VerifiedWalk::default(),
                    );
                    other[0] = I_EPOCH.wrapping_add(1);
                    let db = redb::Database::create(&self.path).unwrap();
                    test_support::write_raw(&db, &other);
                    drop(db);
                    self.open();
                    // It walked and rewrote the record: a record counts only
                    // under this build's epoch.
                    assert!(self.engine().version_vector_verified().unwrap().is_some());
                }
                Op::PreVector { origin, wall } => {
                    // A store from before the vector was kept has no record.
                    self.close();
                    raw(&self.path, |txn| {
                        txn.delete_table(tables::VECTOR_VERIFIED).unwrap();
                    });
                    self.open();
                    let id = self.id();
                    let entry = remote(&self.coll, self.origins[origin], wall, &id);
                    let coll = self.coll.clone();
                    append_without_raising(self.engine(), &coll, &entry);
                    self.close();
                    raw(&self.path, |txn| {
                        txn.delete_table(tables::VECTOR_VERIFIED).unwrap();
                    });
                    self.open();
                }
                Op::Reopen => {
                    self.close();
                    self.open();
                }
            }
        }

        /// After every step, closed and reopened: the record is present only
        /// where a walk would raise nothing, and the vector a skipping open
        /// ends with is the one a walking open ends with.
        fn check(&mut self, after: &Op) {
            self.close();
            self.open();
            // Whatever wrote the store, the oplog and the arrival index hold
            // the same keys, which the key walk of served windows leans on
            // (ADR-197): a row in one and not the other, made up for by a
            // stray in the other, keeps their counts equal and is caught only
            // here.
            arrival_index_keys_match_the_oplog(self.engine())
                .unwrap_or_else(|e| panic!("{e}, after {after:?}"));
            if self.engine().version_vector_verified().unwrap().is_some() {
                a_walk_would_raise_nothing(self.engine())
                    .unwrap_or_else(|e| panic!("a record stands over {e}, after {after:?}"));
            }
            let skipped = self.engine().version_vector().unwrap();
            let skipped_seen = self.engine().witnessed_vector().unwrap();
            self.close();
            self.engine = Some(forcing(|| Engine::open(&self.path).unwrap()));
            assert_eq!(self.engine().version_vector().unwrap(), skipped, "after {after:?}");
            assert_eq!(self.engine().witnessed_vector().unwrap(), skipped_seen, "after {after:?}");
            self.coll = self.engine().get_collection("app", "docs").unwrap();
        }
    }

    proptest! {
        // Each case builds a real store through up to 20 operations, reopening
        // it twice after every one.
        #![proptest_config(ProptestConfig::with_cases(32))]

        /// Whatever wrote the store, an open that skips the walk ends with the
        /// vector an open that walks does, and the record never stands over a
        /// vector a walk would raise.
        #[test]
        fn skipping_the_walk_gives_the_vector_walking_gives(
            ops in prop::collection::vec(op(), 1..20),
        ) {
            let mut store = Store::new();
            for op in &ops {
                store.run(op);
                store.check(op);
            }
        }
    }

    // --- (e) the guard ---

    /// Tables whose writers invariant I depends on.
    const WATCHED: [&str; 5] = [
        "tables::OPLOG",
        "tables::OPLOG_VERSIONS",
        "tables::OPLOG_HELD",
        "tables::OPLOG_WITNESSED",
        // The violations table (ADR-200) is written wherever an oplog row that
        // it describes is: the same functions are audited for it. Two waivers:
        // `migrate.rs`'s `rewrite_oplog` rewrites values only and keeps every
        // key, so no row of the table changes; and a backup restore writes a
        // fresh file, which has no table and no sentinel, so it backfills.
        "tables::UNIQUE_VIOLATIONS",
    ];

    /// What may be called on a watched table without changing it.
    const READERS: [&str; 7] = ["get", "iter", "range", "len", "is_empty", "first", "last"];

    /// The writers audited for I, as (file, function), the file by its path below `src`. `faults.rs` is test
    /// and `test-hooks` code as a whole. `key_walk_tests.rs` is test code that
    /// damages the store on purpose to show what the key walk does about it, and
    /// `violations_table_tests.rs` writes the violations table to build the stores
    /// its tests read, so all three are exempt as files.
    const AUDITED_FILES: [&str; 3] =
        ["faults.rs", "key_walk_tests.rs", "violations_table_tests.rs"];
    const AUDITED_FNS: [(&str, &str); 29] = [
        ("engine.rs", "append_row_of"),
        // batched local oplog append: writes OPLOG and clears OPLOG_HELD under Position::Raise,
        // flushing OPLOG_VERSIONS and OPLOG_WITNESSED once in `BulkWriteTables::finish` so I holds
        ("engine.rs", "append_local_oplog"),
        // what `append_local_oplog` does with a row that is encoded as its caller says, under the same position
        ("engine.rs", "append_local_row"),
        // bulk-spliced local oplog append: same invariant as `append_local_oplog`, falling back to
        // it whenever OPLOG_HELD/OPLOG_UNAPPLIED are non-empty or keys do not append past `last()`
        ("engine.rs", "store_wave"),
        ("engine.rs", "decide_violations_ready"),
        ("violations_table.rs", "record_violations_backfill"),
        ("violations_table.rs", "advance_violations_through"),
        ("engine.rs", "raise_version"),
        ("engine.rs", "raise_origin_version"),
        // over the tables of a run, whose accessors hand a table out for writing (ADR-302)
        ("engine.rs", "release_held"),
        // hand a watched table out to those two and to `append_row`, and write nothing themselves
        ("replicated_tables.rs", "oplog"),
        ("replicated_tables.rs", "held"),
        // reads the last row of the oplog, for the mark of the live counts
        ("replicated_tables.rs", "close"),
        ("engine.rs", "release_held_under"),
        // removes a mark only where the servable vector already covers its entry: I holds before and after
        ("engine.rs", "drop_superseded_covered_marks"),
        ("engine.rs", "rebuild_version_vector_if_stale"),
        ("engine.rs", "lower_vectors_in"),
        ("gc.rs", "remove_oplog_entries"),
        ("gc.rs", "trim_violation_rows"),
        ("rewind.rs", "rewind_to_with"),
        ("backup.rs", "restore_to_temp"),
        ("migrate.rs", "rewrite_oplog"),
        // the register's one door (ADR-272): `store` writes a row of REGISTER or REGISTER_INFO, the table passed in as a parameter;
        // neither is the oplog, a version vector or a held mark, and the entry that carries a swap's event is appended by `append_oplog_at`
        ("register.rs", "store"),
        // test code: takes a mark off and raises the vectors over its entry in the same transaction, as a grant's release does
        ("out_loss_record_tests.rs", "release_without_entering"),
        // test code: holds an entry as information under a mark, as an entry ahead of its position is
        ("out_loss_record_tests.rs", "hold_as_information"),
        // test code: builds a store whose expiry entry was already collected, or holds an entry under OPLOG_HELD
        (
            "expired_versions_tests.rs",
            "what_a_member_tells_for_a_page_is_kept_where_the_page_changes_nothing",
        ),
        (
            "expiry_reader_tests.rs",
            "the_vectors_of_a_newer_version_stand_above_the_marker_of_an_expiry",
        ),
        ("expiry_reader_tests.rs", "a_held_write_is_asked_for_though_a_later_expiry_stands"),
        // a test build's second store, in memory: every row of the store of an engine, as it is, in one transaction
        ("capture/equivalence.rs", "table"),
    ];

    /// `body` with its `#[cfg(test)]` modules blanked, line for line, so the
    /// line numbers reported are the file's.
    fn without_test_modules(body: &str) -> String {
        let lines: Vec<&str> = body.lines().collect();
        let mut out = String::new();
        let mut i = 0;
        while i < lines.len() {
            let next = lines.get(i + 1).map(|l| l.trim()).unwrap_or("");
            let opens_a_module = (next.starts_with("mod ") || next.starts_with("pub(crate) mod "))
                && next.ends_with('{');
            if lines[i].trim() == "#[cfg(test)]" && opens_a_module {
                let mut depth = 0i64;
                out.push('\n');
                i += 1;
                loop {
                    depth += lines[i].matches('{').count() as i64;
                    depth -= lines[i].matches('}').count() as i64;
                    out.push('\n');
                    i += 1;
                    if depth <= 0 || i >= lines.len() {
                        break;
                    }
                }
                continue;
            }
            out.push_str(lines[i]);
            out.push('\n');
            i += 1;
        }
        out
    }

    /// The name a function declaration on this line gives, for any
    /// visibility (`pub`, `pub(crate)`, `pub(super)`, `pub(in …)`) and any of
    /// `const`, `async`, `unsafe` and `extern "…"` before `fn`.
    fn fn_name(line: &str) -> Option<String> {
        let mut rest = line.trim_start();
        if let Some(after) = rest.strip_prefix("pub") {
            rest = after.trim_start();
            if rest.starts_with('(') {
                rest = rest[rest.find(')')? + 1..].trim_start();
            }
        }
        loop {
            let before = rest;
            for qualifier in ["const ", "async ", "unsafe ", "default "] {
                if let Some(after) = rest.strip_prefix(qualifier) {
                    rest = after.trim_start();
                }
            }
            if let Some(after) = rest.strip_prefix("extern ") {
                rest = after.trim_start();
                if rest.starts_with('"') {
                    rest = rest[1..][rest[1..].find('"')? + 1..].trim_start();
                }
            }
            if rest == before {
                break;
            }
        }
        let name: String = rest
            .strip_prefix("fn ")?
            .trim_start()
            .chars()
            .take_while(|c| c.is_alphanumeric() || *c == '_')
            .collect();
        (!name.is_empty()).then_some(name)
    }

    /// The statements of `body`, each with the line it starts on: lines
    /// joined until one ends a statement or opens or closes a block, so a
    /// call rustfmt wrapped across lines is read whole.
    fn statements(body: &str) -> Vec<(usize, String)> {
        let mut out = Vec::new();
        let mut current = String::new();
        let mut first = 0;
        for (n, line) in body.lines().enumerate() {
            let code = line.split("//").next().unwrap_or("").trim();
            if code.is_empty() {
                continue;
            }
            // An attribute is a statement of its own, so the declaration it
            // sits on is read from its own first line.
            if code.starts_with("#[") && current.is_empty() {
                out.push((n + 1, code.to_string()));
                continue;
            }
            if current.is_empty() {
                first = n + 1;
            }
            current.push_str(code);
            current.push(' ');
            if code.ends_with(';') || code.ends_with('{') || code.ends_with('}') {
                out.push((first, std::mem::take(&mut current)));
            }
        }
        if !current.is_empty() {
            out.push((first, current));
        }
        out
    }

    /// The first method called on a table, past `?`, `.unwrap()` and
    /// `.expect(…)`, in what follows the call that gave it; empty where none is.
    fn first_method(after: &str) -> String {
        let mut tail = after.trim_start();
        loop {
            if let Some(rest) = tail.strip_prefix('?') {
                tail = rest.trim_start();
            } else if let Some(rest) = tail.strip_prefix(".unwrap()") {
                tail = rest.trim_start();
            } else if tail.starts_with(".expect(") {
                tail = tail[tail.find(')').map_or(tail.len(), |i| i + 1)..].trim_start();
            } else {
                break;
            }
        }
        tail.strip_prefix('.')
            .map(|m| m.chars().take_while(|c| c.is_alphanumeric() || *c == '_').collect())
            .unwrap_or_default()
    }

    /// Whether `statement` can change a watched table: `delete_table` of
    /// one, a mutable binding, a borrow `&mut`, or any method but a reader
    /// called on one; and the same for a table opened through a variable
    /// (a helper handed the definition under any name), since that can be
    /// any of them.
    fn changes_a_watched_table(statement: &str) -> bool {
        let compact: String = statement.split_whitespace().collect::<Vec<_>>().join(" ");
        if WATCHED.iter().any(|t| compact.contains(&format!("delete_table({t})")))
            || (compact.contains("delete_table(") && compact.contains("::OPLOG"))
        {
            return true;
        }
        if compact.contains(".insert_reserve(") {
            return true;
        }
        // A run's set of open tables (`ReplicatedTables`) opens one by its slot and hands it out for writing by an
        // accessor: any use of one that is not a read there and then can change it.
        let names_a_table = |t: &&str| {
            compact.contains(&format!(", {t})")) || compact.contains(&format!(", {t}, )"))
        };
        if WATCHED.iter().any(names_a_table) && compact.contains("opened(") {
            return true;
        }
        // The slot itself, and an accessor called by its path.
        if ["open.oplog", "open.held", "::oplog(", "::held("].iter().any(|w| compact.contains(w)) {
            return true;
        }
        for accessor in [".oplog()", ".held()"] {
            let mut from = 0;
            while let Some(found) = compact[from..].find(accessor) {
                from += found + accessor.len();
                if !READERS.contains(&first_method(&compact[from..]).as_str()) {
                    return true;
                }
            }
        }
        let mut at = 0;
        while let Some(found) = compact[at..].find("open_table(") {
            let open = at + found;
            let arg_start = open + "open_table(".len();
            let Some(close) = compact[arg_start..].find(')') else { break };
            let arg = compact[arg_start..arg_start + close].trim();
            at = arg_start + close + 1;
            // A watched table under any path (`tables::OPLOG`,
            // `crate::tables::OPLOG`), or a variable: a parameter or a local,
            // lowercase, which can be any of them. A constant is uppercase.
            let last = arg.rsplit("::").next().unwrap_or(arg);
            let named = WATCHED.iter().any(|t| t.rsplit("::").next() == Some(last));
            let variable = last.chars().next().is_some_and(|c| c.is_ascii_lowercase());
            if !(named || variable) {
                continue;
            }
            let before = &compact[..open];
            let bound_mut = before
                .rfind("let ")
                .is_some_and(|l| before[l..].starts_with("let mut ") && !before[l..].contains(';'));
            let borrowed_mut = before.trim_end().ends_with("&mut txn.")
                || before.trim_end().ends_with("&mut self.")
                || before.trim_end().ends_with("&mut");
            let method = first_method(&compact[at..]);
            let mutates = !method.is_empty() && !READERS.contains(&method.as_str());
            if bound_mut || borrowed_mut || mutates {
                return true;
            }
        }
        false
    }

    /// Statements outside the audited writers that can change a watched
    /// table.
    fn offenders_in(dir: &Path) -> Vec<String> {
        let mut found = Vec::new();
        for path in crate::source_files::under(dir) {
            // From `dir`, so a file below it is not taken for one of its name at the top.
            let name = path.strip_prefix(dir).unwrap().to_string_lossy().to_string();
            if AUDITED_FILES.contains(&name.as_str()) {
                continue;
            }
            let body = without_test_modules(&std::fs::read_to_string(&path).unwrap());
            let mut current = String::new();
            for (line, statement) in statements(&body) {
                if let Some(f) = fn_name(&statement) {
                    current = f;
                }
                if !changes_a_watched_table(&statement) {
                    continue;
                }
                let audited = AUDITED_FNS.iter().any(|(f, func)| *f == name && *func == current);
                if !audited {
                    found.push(format!("{name}:{line} in {current}: {}", statement.trim()));
                }
            }
        }
        found
    }

    /// Every writer of the oplog, the vectors or the marks is one audited for
    /// invariant I. A new one is a finding until it is audited here.
    #[test]
    fn every_writer_of_the_invariants_tables_is_an_audited_one() {
        let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let found = offenders_in(&src);
        assert!(
            found.is_empty(),
            "these change the oplog, the version vectors or the held marks outside the writers \
             audited for invariant I. Keep invariant I (ADR-173) or bump I_EPOCH with a rollback \
             boundary, then add the writer here:\n  {}",
            found.join("\n  ")
        );
    }

    /// The guard's own mutants, each a shape a new writer could take, and one
    /// shape that is not a writer.
    #[test]
    fn the_guard_finds_a_new_writer() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("mutant.rs"),
            r#"fn sneak(txn: &WriteTxn) -> Result<()> {
    let mut versions = txn.open_table(tables::OPLOG_VERSIONS)?;
    versions.remove(key)?;
    Ok(())
}

fn append_row(txn: &WriteTxn) {
    txn.open_table(tables::OPLOG_HELD).unwrap().insert(k, ()).unwrap();
}

pub(super) fn after_the_release(txn: &WriteTxn) {
    txn.open_table(tables::OPLOG_WITNESSED)?.retain(|_, _| false)?;
}

#[allow(dead_code)]
pub(crate) async fn wrapped(txn: &WriteTxn) -> Result<()> {
    let mut oplog =
        txn.open_table(tables::OPLOG)?;
    oplog.insert(k, v)?;
    Ok(())
}

fn helper(txn: &WriteTxn, def: TableDefinition<&[u8], &[u8]>) {
    txn.open_table(def)
        .unwrap()
        .pop_first()
        .unwrap();
}

fn by_the_run(tables: &mut ReplicatedTables<'_, '_>) -> Result<()> {
    tables.held()?.remove(key)?;
    Ok(())
}

fn bound_from_the_run(tables: &mut ReplicatedTables<'_, '_>) -> Result<()> {
    let log = tables
        .oplog()?;
    log.remove(key)?;
    Ok(())
}

fn a_new_accessor(&mut self) -> Result<&mut Table<'t, &'static [u8], ()>> {
    opened(self.txn, &mut self.open.held, tables::OPLOG_HELD)
}

fn by_its_path(tables: &mut ReplicatedTables<'_, '_>) -> Result<()> {
    ReplicatedTables::held(tables)?.remove(key)?;
    Ok(())
}

fn by_the_slot(&mut self) -> Result<()> {
    self.open.held.insert(self.txn.open_table(tables::OPLOG_HELD)?);
    Ok(())
}

fn a_wrapped_accessor(&mut self) -> Result<&mut Table<'t, &'static [u8], &'static [u8]>> {
    opened(
        self.txn,
        slot,
        tables::OPLOG,
    )
}

fn reader_of_the_run(tables: &mut ReplicatedTables<'_, '_>) -> Result<bool> {
    Ok(tables.oplog()?.get(key)?.is_some())
}

fn reader(txn: &ReadTxn) -> Result<u64> {
    let oplog = txn.open_table(tables::OPLOG)?;
    Ok(txn.open_table(tables::OPLOG_HELD)?.len()?)
}

#[cfg(test)]
mod tests {
    fn t() {
        let mut oplog = txn.open_table(tables::OPLOG).unwrap();
    }
}
"#,
        )
        .unwrap();
        std::fs::create_dir(dir.path().join("below")).unwrap();
        std::fs::write(
            dir.path().join("below/engine.rs"),
            "fn append_row(txn: &WriteTxn) {\n    txn.open_table(tables::OPLOG)?.insert(k, v)?;\n}\n",
        )
        .unwrap();
        let found = offenders_in(dir.path());
        let in_ = |f: &str| found.iter().any(|o| o.contains(&format!(" in {f}:")));
        assert!(in_("sneak"), "a mutable binding: {found:?}");
        assert!(in_("append_row"), "an audited name, but not in engine.rs: {found:?}");
        assert!(in_("after_the_release"), "a pub(super) fn (g1): {found:?}");
        assert!(
            in_("wrapped"),
            "a `let mut` rustfmt wrapped (g2), in a pub(crate) async fn: {found:?}"
        );
        assert!(in_("helper"), "a table handed in under another name: {found:?}");
        assert!(in_("by_the_run"), "a write to a table a run holds open: {found:?}");
        assert!(in_("bound_from_the_run"), "a table of a run under a name: {found:?}");
        assert!(in_("a_new_accessor"), "another way to a table of a run: {found:?}");
        assert!(in_("by_its_path"), "an accessor called by its path: {found:?}");
        assert!(in_("by_the_slot"), "the slot without its accessor: {found:?}");
        assert!(in_("a_wrapped_accessor"), "one rustfmt wrapped: {found:?}");
        assert!(!in_("reader_of_the_run"), "a read of one is not a write: {found:?}");
        assert!(!in_("reader"), "readers are not writers: {found:?}");
        assert!(!in_("t"), "a test module is not read: {found:?}");
        assert!(
            found.iter().any(|o| o.starts_with("below/engine.rs:2 in append_row")),
            "a file in a directory, of an audited name: {found:?}"
        );
        assert_eq!(found.len(), 12, "{found:?}");
        // Reported at the file's own line numbers.
        assert!(found.iter().any(|o| o.starts_with("mutant.rs:2 in sneak")), "{found:?}");
    }

    #[test]
    fn the_guard_reads_every_kind_of_function_header() {
        for (line, name) in [
            ("fn a() {", "a"),
            ("    pub fn b(x: u8) {", "b"),
            ("pub(crate) fn c<T>() {", "c"),
            ("pub(super) fn d() {", "d"),
            ("pub(in crate::x) async fn e() {", "e"),
            ("const fn f() -> u8 {", "f"),
            ("pub unsafe fn g() {", "g"),
            ("pub(crate) const unsafe fn h() {", "h"),
            ("extern \"C\" fn i() {", "i"),
        ] {
            assert_eq!(fn_name(line).as_deref(), Some(name), "{line}");
        }
        assert_eq!(fn_name("let f = fn_pointer;"), None);
    }

    /// No backup carries the record: the tables a backup writes are the ones
    /// it lists, and this is not one of them.
    #[test]
    fn no_backup_lists_the_record() {
        // The code of the backup module and not its comments or its tests: the
        // module doc names the table as not carried, and
        // `backup::tests::every_table_is_either_carried_by_a_backup_or_named_as_not`
        // holds that classification.
        let source = include_str!("backup.rs");
        let named = source[..source.find("#[cfg(test)]\nmod tests").expect("the tests")]
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .any(|line| line.contains("VECTOR_VERIFIED"));
        assert!(!named, "backup.rs's code names the record's table");
        let (_dir, path, _) = store(2);
        let mut backup = Vec::new();
        Engine::open(&path).unwrap().backup_to(&mut backup, crate::WalkScope::Request).unwrap();
        let restored_dir = tempfile::tempdir().unwrap();
        let restored = restored_dir.path().join("kimmy.redb");
        crate::backup::restore(&restored, &mut backup.as_slice()).unwrap();
        assert_eq!(record_of(&restored), None);
        let db = redb::Database::create(&restored).unwrap();
        let txn = db.begin_read().unwrap();
        assert!(
            txn.open_table(tables::VECTOR_VERIFIED).map(|t| t.len().unwrap() == 0).unwrap_or(true)
        );
    }
}
