//! The cutoff of the empty sets of vector collections.
//!
//! An empty set is the record a delete leaves where a document's vectors were: one live row with no vector, of set id
//! `D`, collected by its own collector once the tombstone horizon is past `D`. A member that collected one has
//! forgotten what it ended, and a late copy of it would end nothing and stand for ever, so **no door of this member
//! stores an empty set that ends nothing here and whose set id is at or below the highest id its collector has
//! removed**: it is refused and named ([`kimmy_core::RefusalCause::EmptySetPastTheCutoff`]). An empty set past the
//! cutoff that ends a held set at this door (the set door removed something) is **stored**, as the end of that set,
//! whatever its id: it is what every member that never collected holds, and a set lower than it that arrives later is
//! refused as lower, which a member that stored nothing could not do. The collector removes that empty set on a later
//! pass, by its set id.
//!
//! Kept in `META`, one optional key ([`tables::META_EMPTY_SETS_COLLECTED_THROUGH`]). Raised by the collector only, and
//! to the highest id it removed in that transaction, never to the pass's cutoff: a cutoff is a time, and a member that
//! removed none below it has nothing to refuse. **No open resets it** (the tombstone horizon's reset at open is the
//! opposite choice: it errs towards storing fewer rows, and this errs towards refusing more of what a late copy would
//! leave standing), and **a join does not adopt it** from a sender: it says what this member collected, which no sender
//! knows. A backup carries it, as it carries the rest of `META`, and a restore keeps it.

use kimmy_core::Hlc;
use redb::{ReadableDatabase, ReadableTable};

use crate::engine::{Engine, WriteTxn};
use crate::error::Result;
use crate::tables;

fn decode(raw: &[u8]) -> Option<Hlc> {
    let bytes: [u8; kimmy_core::HLC_ENCODED_LEN] = raw.try_into().ok()?;
    Some(Hlc::from_bytes(bytes))
}

/// The cutoff, read through the write transaction the caller holds: a door judges in its own transaction, beside the
/// row it stores, so a collection that commits between a plan and the page cannot leave it judging with a cutoff that
/// has not moved while the empty set is gone.
pub(crate) fn read_in_txn(txn: &WriteTxn<'_>) -> Result<Option<Hlc>> {
    let meta = txn.open_table(tables::META)?;
    let held = meta.get(tables::META_EMPTY_SETS_COLLECTED_THROUGH)?;
    Ok(held.and_then(|raw| decode(raw.value())))
}

/// Store `max(stored, at)`, the highest id a collector removed, in the transaction that removed it. Written only where it
/// raises the stored value.
pub(crate) fn raise_in_txn(txn: &WriteTxn<'_>, at: Hlc) -> Result<()> {
    let mut meta = txn.open_table(tables::META)?;
    let stored = {
        let held = meta.get(tables::META_EMPTY_SETS_COLLECTED_THROUGH)?;
        held.and_then(|raw| decode(raw.value()))
    };
    if stored.is_none_or(|stored| at > stored) {
        meta.insert(tables::META_EMPTY_SETS_COLLECTED_THROUGH, at.to_bytes().as_slice())?;
    }
    Ok(())
}

impl Engine {
    /// The highest set id of an empty set this member's collector has removed, or `None` where it has collected none.
    pub fn empty_sets_collected_through(&self) -> Result<Option<Hlc>> {
        let txn = self.db().begin_read()?;
        let meta = txn.open_table(tables::META)?;
        let held = meta.get(tables::META_EMPTY_SETS_COLLECTED_THROUGH)?;
        Ok(held.and_then(|raw| decode(raw.value())))
    }
}

#[cfg(test)]
impl Engine {
    /// Say, as a collector that removed an empty set of id `at` would, that this member has collected through `at`.
    pub(crate) fn test_raise_empty_sets_collected_through(&self, at: Hlc) -> Result<()> {
        let txn = self.begin_write(crate::engine::WriterHolder::Ddl)?;
        raise_in_txn(&txn, at)?;
        txn.commit()
    }
}
