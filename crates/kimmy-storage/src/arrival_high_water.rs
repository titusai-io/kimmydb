//! An arrival position is never given out again (fault 18).
//!
//! A change stream's token names an arrival position, and a reader resumes past it. The next position was the last
//! row of the index plus one, so a removal of the last rows (retention removes by stamp, and a late older write can
//! hold the last row; a rewind removes everything above its target) handed their positions out again: a reader
//! already past them was never sent what took them. `tables::META_ARRIVAL_HIGH_WATER` keeps the highest position
//! ever removed. Every remover raises it in the transaction of its removal, and the next position is past it and past
//! the last row alike. It is carried by a backup with the rest of `META`.

use redb::ReadableTable;

use crate::error::{Result, StorageError};
use crate::tables;

/// The highest arrival position ever removed from this store's index, if any was.
pub(crate) fn high_water(
    meta: &impl ReadableTable<&'static str, &'static [u8]>,
) -> Result<Option<u64>> {
    let Some(raw) = meta.get(tables::META_ARRIVAL_HIGH_WATER)? else {
        return Ok(None);
    };
    let bytes = <[u8; 8]>::try_from(raw.value())
        .map_err(|_| StorageError::Corrupt("the arrival high-water is not a position".into()))?;
    Ok(Some(u64::from_be_bytes(bytes)))
}

/// **The one answer to "which position does the next entry take".** `last` is the index's last position, read in the
/// caller's transaction, and `meta` is `META` in that same transaction. Past both, so no position is given twice.
pub(crate) fn next_position(
    last: Option<u64>,
    meta: &impl ReadableTable<&'static str, &'static [u8]>,
) -> Result<u64> {
    Ok(last.max(high_water(meta)?).map_or(0, |at| at + 1))
}

/// [`next_position`], reading `META` in the read transaction `txn` itself: for a stop-aware walk, which opens every table
/// of its own with `open_walk_table` and so asks for the position through this.
///
/// **One `META` key, no walk.** It must never iterate a table: the walks that call it are held stop-aware by
/// `tests/walks_stop.rs`, and a walk read through here would escape that guard. (It is not listed in the guard's
/// `BOUNDED_READS`, which holds only functions that iterate.)
pub(crate) fn next_position_in(txn: &redb::ReadTransaction, last: Option<u64>) -> Result<u64> {
    next_position(last, &txn.open_table(tables::META)?)
}

/// Raise the high-water to `removed`, the highest position removed in `txn`, in that transaction. Never lowers it.
/// The caller holds no `META` table open.
pub(crate) fn raise(txn: &redb::WriteTransaction, removed: u64) -> Result<()> {
    let mut meta = txn.open_table(tables::META)?;
    if high_water(&meta)?.is_none_or(|at| removed > at) {
        meta.insert(tables::META_ARRIVAL_HIGH_WATER, removed.to_be_bytes().as_slice())?;
    }
    Ok(())
}
