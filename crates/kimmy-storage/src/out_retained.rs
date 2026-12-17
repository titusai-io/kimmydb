//! The versions of a buried physical's documents that a snapshot page brought and that were history on arrival (ADR-272, decision 8).
//!
//! A write addressed to a physical a register event superseded is late, and the member that finds it reports it. A page version of
//! such a physical is history: it is not stored, and it is not an entry of this member's oplog, so the walks that find late writes
//! (the oplog scan an event makes, and the walk of the physical's rows) would never see it. It is kept here instead, as the entry it
//! would have been, for as long as the oplog keeps what it holds, and judged when it arrives and again at each later event, which
//! can lower the stamp above which a write is late. Retention collects it with the oplog entries of its stamp.
//!
//! A row is keyed by the physical's id and the version's stamp, and holds the entry as the oplog stores it. A page carries the
//! rows, and with them the entries the sender holds as never applied (its own history of a once-swapped name), by the two tags
//! below; the receiver judges each when the grant covers it and keeps those of a physical it has buried itself.

use std::ops::Bound;

use kimmy_core::{CollectionId, OplogEntry, Stamp, VersionVector};
use redb::ReadableTable;

use crate::engine::WriteTxn;
use crate::error::{Result, StorageError};
use crate::tables;

/// The length of a row's key: the physical's id, then the version's stamp.
pub(crate) const RETAINED_KEY_LEN: usize = 8 + Stamp::KEY_LEN;

/// How many rows of the sender's never-applied entries a page's carry reads, wanted or not, before it stops and names where it
/// stopped: the walk is over what the oplog holds as history, of which the entries of a buried physical are few.
const KEPT_ENTRIES_READ_PER_PAGE: usize = 4096;

fn damaged(what: &str) -> StorageError {
    StorageError::Corrupt(format!("a retained page version: {what}"))
}

/// The key of the version stamped `stamp` of a write to `physical`.
pub(crate) fn key_of(physical: CollectionId, stamp: &Stamp) -> [u8; RETAINED_KEY_LEN] {
    let mut key = [0u8; RETAINED_KEY_LEN];
    key[..8].copy_from_slice(&physical.0.to_be_bytes());
    key[8..].copy_from_slice(&crate::codec::oplog_key(stamp));
    key
}

/// Judge a retained version as it crossed or was stored: the entry of a document write that names its document, which the key
/// derives from.
fn judge_entry(stamp_key: &[u8], value: &[u8], physical: Option<[u8; 8]>) -> Result<OplogEntry> {
    let entry = crate::codec::decode_oplog_entry(stamp_key, value)
        .map_err(|_| damaged("a version that does not decode"))?;
    if !entry.kind.is_document() || entry.doc_id.is_none() {
        return Err(damaged("a version that is no write of a document"));
    }
    if let Some(physical) = physical
        && entry.collection.0.to_be_bytes() != physical
    {
        return Err(damaged("a key of another physical than its entry's"));
    }
    Ok(entry)
}

/// Judge a row of [`tables::OUT_RETAINED_VERSIONS`], or one the carry names by [`crate::snapshot::CARRY_OUT_RETAINED`].
pub(crate) fn judge_row(key: &[u8], value: &[u8]) -> Result<OplogEntry> {
    if key.len() != RETAINED_KEY_LEN {
        return Err(damaged("a key of the wrong length"));
    }
    let physical: [u8; 8] = key[..8].try_into().expect("8 bytes");
    judge_entry(&key[8..], value, Some(physical))
}

/// Judge a never-applied entry the carry names by [`crate::snapshot::CARRY_OUT_KEPT_ENTRY`]: the oplog's own key and value.
pub(crate) fn judge_kept_entry(key: &[u8], value: &[u8]) -> Result<OplogEntry> {
    judge_entry(key, value, None)
}

fn has_table(txn: &redb::WriteTransaction) -> Result<bool> {
    use redb::TableHandle as _;
    let name = tables::OUT_RETAINED_VERSIONS.name();
    Ok(txn.list_tables()?.any(|held| held.name() == name))
}

/// Keep `entry`, a history version of a buried physical, as the oplog would have: `true` when it was not kept already. An entry the
/// oplog holds is not kept again.
pub(crate) fn retain_in(txn: &WriteTxn<'_>, entry: &OplogEntry) -> Result<bool> {
    let stamp_key = crate::codec::oplog_key(&entry.stamp);
    if txn.open_table(tables::OPLOG)?.get(stamp_key.as_slice())?.is_some() {
        return Ok(false);
    }
    let key = key_of(entry.collection, &entry.stamp);
    let mut table = txn.open_table(tables::OUT_RETAINED_VERSIONS)?;
    if table.get(key.as_slice())?.is_some() {
        return Ok(false);
    }
    table.insert(key.as_slice(), crate::codec::encode_oplog_entry(entry).as_slice())?;
    Ok(true)
}

/// The versions kept for `physical` stamped above `from` and, when given, at or below `through`.
pub(crate) fn read_in(
    txn: &WriteTxn<'_>,
    physical: CollectionId,
    from: &Stamp,
    through: Option<&Stamp>,
) -> Result<Vec<OplogEntry>> {
    if !has_table(txn)? {
        return Ok(Vec::new());
    }
    let table = txn.open_table(tables::OUT_RETAINED_VERSIONS)?;
    let start = key_of(physical, from);
    let end = through.map(|through| key_of(physical, through));
    let mut found = Vec::new();
    for row in table.range((Bound::Excluded(start.as_slice()), Bound::Unbounded))? {
        let (key, value) = row?;
        let key = key.value();
        if key[..8] != physical.0.to_be_bytes()
            || end.as_ref().is_some_and(|end| key > end.as_slice())
        {
            break;
        }
        found.push(judge_row(key, value.value())?);
    }
    Ok(found)
}

/// Collect the versions retention has collected the oplog's entries of: every one stamped at or below `through`. Returns how many.
///
/// It reads the whole table under the retention writer, as the other tables kept beside the oplog are pruned: a row is keyed by its
/// physical and then its stamp, so no range of the keys is the rows below a stamp. The table holds the late writes of the names a swap
/// replaced, which are few, and the rows go with the oplog entries of their stamps.
pub(crate) fn prune_through(txn: &WriteTxn<'_>, through: kimmy_core::Hlc) -> Result<usize> {
    if !has_table(txn)? {
        return Ok(0);
    }
    let mut table = txn.open_table(tables::OUT_RETAINED_VERSIONS)?;
    let mut collected: Vec<[u8; RETAINED_KEY_LEN]> = Vec::new();
    for row in table.iter()? {
        let (key, _) = row?;
        let key: [u8; RETAINED_KEY_LEN] =
            key.value().try_into().map_err(|_| damaged("a key of the wrong length"))?;
        if crate::codec::decode_oplog_key(&key[8..])?.hlc <= through {
            collected.push(key);
        }
    }
    for key in &collected {
        table.remove(key.as_slice())?;
    }
    Ok(collected.len())
}

/// Every row of the table, as it stores it (a backup's, and a page's carry reads them in key order). A table that is not there holds none.
pub(crate) fn carried_rows(txn: &redb::ReadTransaction) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let table = match txn.open_table(tables::OUT_RETAINED_VERSIONS) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
        Err(e) => return Err(e.into()),
    };
    let mut rows = Vec::new();
    for row in table.iter()? {
        let (key, value) = row?;
        rows.push((key.value().to_vec(), value.value().to_vec()));
    }
    Ok(rows)
}

/// Restore a row from a backup, judged first: a row that does not judge is a damaged backup, refused whole.
pub(crate) fn restore_row(txn: &redb::WriteTransaction, key: &[u8], value: &[u8]) -> Result<()> {
    judge_row(key, value).map_err(|e| {
        StorageError::Database(format!(
            "the backup is refused as damaged: {e}; nothing was restored"
        ))
    })?;
    txn.open_table(tables::OUT_RETAINED_VERSIONS)?.insert(key, value)?;
    Ok(())
}

/// The rows a page's carry holds from the table (`CARRY_OUT_RETAINED`), in key order from strictly after `from`, as many as `room`
/// takes (one at least), each charged its size and `longer_cursor` for the cursor that would cut the carry after it.
pub(crate) fn carry_retained(
    txn: &redb::ReadTransaction,
    from: Option<&[u8]>,
    room: usize,
    rows: &mut Vec<(u8, Vec<u8>, Vec<u8>)>,
    used: &mut usize,
    longer_cursor: usize,
) -> Result<Option<(u8, Vec<u8>)>> {
    let table = match txn.open_table(tables::OUT_RETAINED_VERSIONS) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let start = from.map_or(Bound::Unbounded, Bound::Excluded);
    for row in table.range((start, Bound::Unbounded))? {
        let (key, value) = row?;
        let cost = key.value().len() + value.value().len() + crate::snapshot::CARRIED_ROW_FRAME;
        if !rows.is_empty() && *used + cost + longer_cursor > room {
            let last = rows.last().map(|(tag, key, _)| (*tag, key.clone()));
            return Ok(last);
        }
        *used += cost;
        rows.push((
            crate::snapshot::CARRY_OUT_RETAINED,
            key.value().to_vec(),
            value.value().to_vec(),
        ));
    }
    Ok(None)
}

/// The rows a page's carry holds of the entries this member keeps as never applied (`CARRY_OUT_KEPT_ENTRY`) that are writes to a
/// physical a register event superseded here: its history of a once-swapped name, which a joiner that buries the physical too needs to
/// judge what it never held. Read in the oplog's key order from strictly after `from`; at most [`KEPT_ENTRIES_READ_PER_PAGE`] rows of the
/// table are read, and the cursor names the last one read, wanted or not.
pub(crate) fn carry_kept_entries(
    txn: &redb::ReadTransaction,
    from: Option<&[u8]>,
    room: usize,
    rows: &mut Vec<(u8, Vec<u8>, Vec<u8>)>,
    used: &mut usize,
    longer_cursor: usize,
) -> Result<Option<(u8, Vec<u8>)>> {
    let buried = match txn.open_table(tables::OUT_LATE_FROM) {
        Ok(table) => {
            let mut ids = std::collections::BTreeSet::new();
            for row in table.iter()? {
                ids.insert(row?.0.value());
            }
            ids
        }
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    if buried.is_empty() {
        return Ok(None);
    }
    let unapplied = match txn.open_table(tables::OPLOG_UNAPPLIED) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let oplog = txn.open_table(tables::OPLOG)?;
    let start = from.map_or(Bound::Unbounded, Bound::Excluded);
    let mut read = 0usize;
    for row in unapplied.range((start, Bound::Unbounded))? {
        let (key, _) = row?;
        read += 1;
        let Some(raw) = oplog.get(key.value())? else { continue };
        if let Ok((kind, collection)) = crate::codec::decode_oplog_kind_and_collection(raw.value())
            && kind.is_document()
            && buried.contains(&collection.0)
        {
            let cost = key.value().len() + raw.value().len() + crate::snapshot::CARRIED_ROW_FRAME;
            if !rows.is_empty() && *used + cost + longer_cursor > room {
                return Ok(rows.last().map(|(tag, key, _)| (*tag, key.clone())));
            }
            *used += cost;
            rows.push((
                crate::snapshot::CARRY_OUT_KEPT_ENTRY,
                key.value().to_vec(),
                raw.value().to_vec(),
            ));
        }
        if read >= KEPT_ENTRIES_READ_PER_PAGE {
            return Ok(Some((crate::snapshot::CARRY_OUT_KEPT_ENTRY, key.value().to_vec())));
        }
    }
    Ok(None)
}

/// Merge the versions a whole-database pull carried, at its grant: each one the grant covers, of a physical this member has buried,
/// is kept and judged as a page version is. A version the grant does not cover is not this pull's to bring: its write reaches this
/// member on its own route.
pub(crate) fn merge_granted(
    engine: &crate::Engine,
    txn: &WriteTxn<'_>,
    versions: &[OplogEntry],
    granted: &VersionVector,
) -> Result<bool> {
    let mut wrote = false;
    for entry in versions {
        if entry.stamp.hlc > granted.get(entry.stamp.origin()) {
            continue;
        }
        wrote |= engine.retain_page_version_in(txn, entry)?;
    }
    Ok(wrote)
}
