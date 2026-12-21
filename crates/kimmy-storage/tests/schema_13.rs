//! A store and a backup written at storage schema 12 (0.62.0) are refused by a build that upgrades only the previous release's schema
//! (15 since 0.67.0) and none older.
//!
//! A schema-12 store is refused at the open and a schema-12 backup at the restore, each naming the release whose stores the
//! build upgrades and the way out ("stop every member, wipe this data directory, start on an empty one and reseed"), and
//! nothing is written: the store's file and its sidecar are the same bytes after the refusal, and a refused restore leaves
//! no file in the directory.
//!
//! The fixtures say "schema 12" themselves (the META record and the sidecar, or the backup's META record), so they stay
//! a schema-12 store and backup whatever schema the build under test writes.
//!
//! Public API only.

use std::path::Path;

use bson::doc;
use kimmy_storage::format::{Sidecar, sidecar_path};
use kimmy_storage::{Engine, RefusedKind, StorageError, WalkScope};

/// What a refusal of an older schema must tell the operator, by the release that refuses it.
const REFUSAL: &str =
    "This build upgrades a store or backup that 0.68.x wrote (storage schema 16), and none older";

/// The bytes of the store and of its sidecar.
fn bytes_of(path: &Path) -> (Vec<u8>, Vec<u8>) {
    (std::fs::read(path).unwrap(), std::fs::read(sidecar_path(path)).unwrap())
}

fn a_populated_engine(path: &Path) -> Engine {
    let engine = Engine::open(path).unwrap();
    engine.create_collection("shop", "orders").unwrap();
    let orders = engine.get_collection("shop", "orders").unwrap();
    engine.insert(&orders, doc! { "_id": 1_i64, "text": "a document" }).unwrap();
    engine
}

/// A store as 0.62.0 left it: a clean close, schema 12 in META, and a sidecar that says so.
#[allow(clippy::disallowed_methods)]
fn a_schema_12_store(path: &Path) {
    drop(a_populated_engine(path));
    {
        let db = redb::Database::create(path).unwrap();
        let txn = db.begin_write().unwrap();
        {
            let mut meta = txn.open_table(kimmy_storage::tables::META).unwrap();
            meta.insert(kimmy_storage::tables::META_FORMAT_VERSION, [12u8].as_slice()).unwrap();
        }
        txn.commit().unwrap();
    }
    let text = std::fs::read_to_string(sidecar_path(path)).unwrap();
    let mut sidecar: Sidecar = toml::from_str(&text).unwrap();
    sidecar.schema = 12;
    sidecar.written_by = "0.62.0".into();
    std::fs::write(sidecar_path(path), toml::to_string(&sidecar).unwrap()).unwrap();
}

/// A backup as 0.62.0 wrote it: this build's backup, with schema 12 in its META record.
fn a_schema_12_backup() -> Vec<u8> {
    let dir = tempfile::tempdir().unwrap();
    let engine = a_populated_engine(&dir.path().join("kimmy.redb"));
    let mut out = Vec::new();
    engine.backup_to(&mut out, WalkScope::Request).unwrap();

    // magic (8), format (1), node (16), time (8); then records of a tag and two length-prefixed chunks, META first
    let chunk = |at: usize| {
        let len = u32::from_be_bytes(out[at..at + 4].try_into().unwrap()) as usize;
        (at + 4, len)
    };
    let mut at = 8 + 1 + 16 + 8;
    while at < out.len() {
        let (key, key_len) = chunk(at + 1);
        let (value, value_len) = chunk(key + key_len);
        if &out[key..key + key_len] == kimmy_storage::tables::META_FORMAT_VERSION.as_bytes() {
            assert_eq!(value_len, 1, "the schema is one byte");
            out[value] = 12;
            return out;
        }
        at = value + value_len;
    }
    panic!("the backup carries no schema in its META records");
}

#[test]
fn a_store_written_at_schema_12_is_refused_at_the_open_by_the_release_that_wipes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    a_schema_12_store(&path);
    let before = bytes_of(&path);

    let opened = Engine::open(&path);
    match opened {
        Err(StorageError::RefusedStore { kind: RefusedKind::Older, why }) => {
            assert!(
                why.contains(REFUSAL),
                "CLAIM: the refusal names the release it upgrades: {why}"
            );
        }
        Err(other) => panic!("CLAIM: refused as an older store, by name: {other:?}"),
        Ok(_) => {
            panic!("CLAIM: a store written at schema 12 is refused at the open, and it was opened")
        }
    }
    assert!(
        bytes_of(&path) == before,
        "CLAIM: the store and its sidecar are the same bytes after the refusal"
    );
}

#[test]
fn a_backup_written_at_schema_12_is_refused_at_the_restore_and_nothing_is_written() {
    let backup = a_schema_12_backup();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");

    let restored = kimmy_storage::backup::restore(&path, &mut backup.as_slice());
    match restored {
        Err(StorageError::RefusedStore { kind: RefusedKind::Older, why }) => {
            assert!(
                why.contains(REFUSAL),
                "CLAIM: the refusal names the release it upgrades: {why}"
            );
        }
        Err(other) => panic!("CLAIM: refused as an older backup, by name: {other:?}"),
        Ok(info) => {
            panic!("CLAIM: a backup written at schema 12 is refused at the restore: {info:?}")
        }
    }
    let left: Vec<_> =
        std::fs::read_dir(dir.path()).unwrap().map(|e| e.unwrap().file_name()).collect();
    assert!(left.is_empty(), "CLAIM: the refused restore left nothing in the directory: {left:?}");
}
