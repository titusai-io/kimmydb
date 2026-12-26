//! Tests of the commit log. `disk` is a disk that can lose its power, and `store` the smallest
//! store that uses the log as the engine has to.

pub(crate) mod disk;
mod failure_tests;
mod frame_tests;
mod power_tests;
mod real_tests;
mod recover_tests;
mod ring_tests;
mod store;

use std::sync::Arc;

use super::log::LogState;
use super::recover::Torn;
use super::*;
use crate::health::StorageHealth;
use disk::{Call, Disk};

const STORE: StoreId = StoreId(*b"the test's store");

/// Three segments of a header and four blocks.
const SMALL: Shape = Shape { segment_bytes: 5 * BLOCK as u64, segments: 3, max_payload: 9000 };

fn health() -> Arc<StorageHealth> {
    Arc::new(StorageHealth::default())
}

/// A database file of the test's store that holds every commit up to `last` and was used with `run`.
fn marked(last: u64, run: &RunId) -> NoLogNeeded {
    NoLogNeeded::marked(last, Some((STORE, *run)))
}

/// A log on an empty disk, and its run.
fn new_log(disk: &Disk, shape: Shape) -> (Log, RunId) {
    let base = NoLogNeeded::never_had_one();
    let prepared = prepare(Arc::new(disk.clone()), health(), shape, STORE, base).unwrap();
    let run = *prepared.run();
    (prepared.committed(), run)
}

/// An append under the number the log expects, for a test that has no store to count by.
trait Push {
    fn push(&self, items: u32, payload: &[u8]) -> Result<u64, WalError>;
}

impl Push for Log {
    fn push(&self, items: u32, payload: &[u8]) -> Result<u64, WalError> {
        let lsn = self.state().next_lsn;
        self.append(lsn, items, payload).map(|()| lsn)
    }
}

/// The payload of commit `lsn`, `bytes` long and unlike any other.
fn payload(lsn: u64, bytes: usize) -> Vec<u8> {
    (0..bytes).map(|i| (lsn as usize * 31 + i * 7 + i / 251) as u8).collect()
}

type Read = (Vec<(u64, Vec<u8>)>, Option<Torn>);

/// Every frame after `applied`, and what the log ends in.
fn read(disk: &Disk, run: &RunId, applied: u64) -> Result<Read, WalError> {
    let health = health();
    let log = recover(disk, &health, &STORE, run, applied)?;
    let frames: Vec<_> =
        log.frames().map(|f| f.map(|f| (f.lsn, f.payload))).collect::<Result<_, _>>()?;
    assert_eq!(frames.len(), log.len());
    assert_eq!(frames.last().map_or(applied, |f| f.0), log.last_lsn());
    Ok((frames, log.torn().cloned()))
}

/// The guards over this crate's writers and readers of tables read the files directly under `src`
/// and not the ones in here. That is sound as long as nothing in here opens a table.
#[test]
fn the_log_opens_no_table_of_the_store() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/wal");
    let mut files = 0;
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            assert!(path.ends_with("tests"), "{path:?} is not read here");
            continue;
        }
        files += 1;
        let source = std::fs::read_to_string(&path).unwrap();
        for word in ["redb", "tables::", "open_table", "WriteTxn", "ReadTxn"] {
            assert!(!source.contains(word), "{path:?} names {word}");
        }
    }
    assert_eq!(files, 8, "the files of the log were found");
}
