//! What retention removed, told to the readers by arrival (fault 18, ADR-275).
//!
//! Retention removes by stamp, and a late, older write lies after newer ones in arrival order, so a pass can remove a
//! position a reader has not reached while keeping the ones around it. A reader that read on would pass over it in
//! silence. Each pass that removes an entry a reader could have been handed records, in its own commit, its number and
//! the highest such position it removed. A reader has a pass number of its own, and is refused or ended
//! (`ConsumerLagged`) where a pass after that number removed a position at or ahead of the next one it reads: never
//! passed over in silence. A reader that chooses its start (the tail, the start, a time, another member's token) takes
//! the member's present number, so what was removed before it began is history it may read over (K1-A).
//!
//! **A marked entry is left out** (ADR-275): no reader is ever handed one, so its removal tells no reader anything.
//!
//! The rows live in `META`, one per pass, keyed by the pass number. A row that a later pass equals or exceeds is
//! dropped, so the rows' positions fall as their numbers rise, and the first row after a reader's number holds the
//! highest position removed since.

use redb::ReadableTable;

use crate::error::{Result, StorageError};
use crate::tables;

/// The key of pass `pass`'s row: the prefix and the number, zero-padded so that keys sort as numbers do.
fn row_key(pass: u64) -> String {
    format!("{}{pass:020}", tables::META_RETENTION_REMOVED_PREFIX)
}

fn decode_u64(raw: &[u8], what: &str) -> Result<u64> {
    let bytes = <[u8; 8]>::try_from(raw)
        .map_err(|_| StorageError::Corrupt(format!("{what} is not a number")))?;
    Ok(u64::from_be_bytes(bytes))
}

/// The number of the last pass that recorded a removal, 0 before the first.
pub(crate) fn present_pass(meta: &impl ReadableTable<&'static str, &'static [u8]>) -> Result<u64> {
    match meta.get(tables::META_RETENTION_PASS)? {
        Some(raw) => decode_u64(raw.value(), "the retention pass"),
        None => Ok(0),
    }
}

/// The highest position removed by a pass after `since`, if any was.
pub(crate) fn removed_since(
    meta: &impl ReadableTable<&'static str, &'static [u8]>,
    since: u64,
) -> Result<Option<u64>> {
    let Some(after) = since.checked_add(1) else { return Ok(None) };
    let from = row_key(after);
    // The first row only: it holds the highest of every row after it.
    match meta.range(from.as_str()..tables::META_RETENTION_REMOVED_END)?.next() {
        Some(row) => Ok(Some(decode_u64(row?.1.value(), "a retention pass's removal")?)),
        None => Ok(None),
    }
}

/// Whether a reader of pass `since` whose next position is `from` has something removed at or ahead of it that it
/// was not allowed to read over, read in `txn`: the transaction of the batch it is about to read.
pub(crate) fn lagged_in(txn: &redb::ReadTransaction, since: u64, from: u64) -> Result<bool> {
    let meta = txn.open_table(tables::META)?;
    Ok(removed_since(&meta, since)?.is_some_and(|highest| highest >= from))
}

/// The present pass, read in `txn`.
pub(crate) fn present_pass_in(txn: &redb::ReadTransaction) -> Result<u64> {
    present_pass(&txn.open_table(tables::META)?)
}

/// Record, in `txn`, a pass that removed `highest` as its highest position a reader could have been handed. Answers
/// the pass's number. The caller holds no `META` table open.
pub(crate) fn record(txn: &redb::WriteTransaction, highest: u64) -> Result<u64> {
    let mut meta = txn.open_table(tables::META)?;
    let pass = present_pass(&meta)? + 1;
    // The rows this one equals or exceeds: the latest ones, as the positions fall as the numbers rise.
    let mut dropped = Vec::new();
    for row in
        meta.range(tables::META_RETENTION_REMOVED_PREFIX..tables::META_RETENTION_REMOVED_END)?.rev()
    {
        let (key, value) = row?;
        if decode_u64(value.value(), "a retention pass's removal")? > highest {
            break;
        }
        dropped.push(key.value().to_string());
    }
    for key in &dropped {
        meta.remove(key.as_str())?;
    }
    meta.insert(row_key(pass).as_str(), highest.to_be_bytes().as_slice())?;
    meta.insert(tables::META_RETENTION_PASS, pass.to_be_bytes().as_slice())?;
    Ok(pass)
}

/// The present pass, read in a transaction of its own: where a reader that chooses its start begins, read before any
/// refusal of its open.
pub(crate) fn present_pass_of(db: &redb::Database) -> Result<u64> {
    use redb::ReadableDatabase;
    present_pass_in(&db.begin_read()?)
}
