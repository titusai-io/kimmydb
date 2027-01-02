//! The tables a replicated write reads and writes, held open from one entry to the next (ADR-302).
//!
//! Applying one entry touches about ten tables, and redb charges for each open. A run of a peer's entries is one
//! transaction already (ADR-119), so the open tables, and what is written once per origin or once per run, are kept here
//! for its length: a table is opened at its first use and stays open until [`ReplicatedTables::close`].
//!
//! **redb refuses a second open of a table in one transaction**, so whatever opens one of these tables from the
//! transaction itself must run with this set closed, and nothing may read from the transaction what this set still owes
//! it. [`ReplicatedTables::close`] answers both: it writes what is owed and lets every table go, and the next entry opens
//! them again. What is owed until then: the two version vectors with the figure, the mark of the live counts, and the
//! indexes found multikey.
//!
//! The one path of an entry's append and of a replicated document, for a run of a thousand and for a single entry:
//! [`ReplicatedTables::within`] is the set opened for one call.

use kimmy_core::{CollectionId, OplogEntry, Stamp};
use redb::{ReadableTable, ReadableTableMetadata, TableDefinition};

use crate::capture::Table;
use crate::codec;
use crate::ended_marks::Floor;
use crate::engine::{WriteTxn, note_figure, raise_version};
use crate::error::Result;
use crate::live_count::Docs;
use crate::meta::{CollectionMeta, IndexMeta};
use crate::tables;
use crate::walk::{WalkStop, WalkTable, open_walk_table_in};

/// What a replicated write did to the indexes of its collection: the unique constraints it broke, and the indexes that
/// have begun to file the document unkeyed.
pub(crate) type Maintained = (Vec<crate::index::UniqueViolation>, Vec<crate::index::UnkeyedFiling>);

/// See the module.
pub(crate) struct ReplicatedTables<'t, 'e> {
    txn: &'t WriteTxn<'e>,
    open: Open<'t>,
    owed: Owed,
    known: Known,
}

/// `INDEX_ENTRIES`, open for writing.
type IndexEntries<'t> = WalkTable<'static, Table<'t, tables::IndexKey<'static>, ()>>;

/// The tables, each open from its first use.
#[derive(Default)]
struct Open<'t> {
    docs: Option<Docs<'t>>,
    oplog: Option<Table<'t, &'static [u8], &'static [u8]>>,
    arrival: Option<Table<'t, u64, &'static [u8]>>,
    by_stamp: Option<Table<'t, &'static [u8], u64>>,
    held: Option<Table<'t, &'static [u8], ()>>,
    unapplied: Option<Table<'t, &'static [u8], ()>>,
    collected: Option<Table<'t, &'static [u8], &'static [u8]>>,
    index_entries: Option<IndexEntries<'t>>,
}

/// What the transaction is owed by the entries this set took, written by [`ReplicatedTables::close`].
#[derive(Default)]
struct Owed {
    /// The highest stamp appended in position, of each origin.
    raised: Vec<Stamp>,
    /// Whether an entry was appended, which moves the mark of the live counts.
    appended: bool,
    /// The indexes found multikey, by collection.
    multikey: Vec<(CollectionMeta, Vec<u32>)>,
}

/// What this set has read and nothing but itself can change while it is open.
#[derive(Default)]
struct Known {
    /// The next arrival position.
    next_position: Option<u64>,
    /// The definitions of each collection's indexes, a multikey flag this set found included.
    indexes: Vec<(CollectionId, Vec<IndexMeta>)>,
    /// The floor of each `field` collection.
    floors: Vec<(CollectionId, Option<Floor>)>,
    /// Whether no loss record is parked for any document.
    nothing_parked: Option<bool>,
    /// Whether a register event has superseded each collection here ([`crate::out_loss::is_judged_late_in`]).
    judged_late: Vec<(CollectionId, bool)>,
}

/// The table of `slot`, opened if it is not open.
fn opened<'a, 't, K: redb::Key + 'static, V: redb::Value + 'static>(
    txn: &'t WriteTxn<'_>,
    slot: &'a mut Option<Table<'t, K, V>>,
    table: TableDefinition<K, V>,
) -> Result<&'a mut Table<'t, K, V>> {
    match slot {
        Some(open) => Ok(open),
        None => Ok(slot.insert(txn.open_table(table)?)),
    }
}

/// `INDEX_ENTRIES` of a write, whose unique checks no stop interrupts (ADR-192).
fn open_index_entries<'t>(txn: &'t WriteTxn<'_>) -> Result<IndexEntries<'t>> {
    open_walk_table_in(txn, tables::INDEX_ENTRIES, WalkStop::in_write())
}

impl<'t, 'e> ReplicatedTables<'t, 'e> {
    /// A set over `txn` with no table open.
    pub(crate) fn new(txn: &'t WriteTxn<'e>) -> Self {
        Self { txn, open: Open::default(), owed: Owed::default(), known: Known::default() }
    }

    /// `f` over a set of its own, closed after it. An error leaves the set unwritten: what fails here fails its
    /// transaction.
    pub(crate) fn within<T>(
        txn: &'t WriteTxn<'e>,
        f: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        let mut tables = Self::new(txn);
        let out = f(&mut tables)?;
        tables.close()?;
        Ok(out)
    }

    /// The transaction, for what this set does not hold. A caller that opens one of its tables closes the set first.
    pub(crate) fn txn(&self) -> &'t WriteTxn<'e> {
        self.txn
    }

    /// Write what is owed, let every table go and forget what was read. The set can be used again.
    ///
    /// **Called before the transaction commits**, and before anything opens one of these tables from the transaction.
    pub(crate) fn close(&mut self) -> Result<()> {
        self.settle_raised()?;
        if std::mem::take(&mut self.owed.appended) {
            // As the last append left the store (`live_count::Pending::appended`).
            #[cfg(not(kimmy_bench_no_live_counts))]
            {
                let arrival = opened(self.txn, &mut self.open.arrival, tables::OPLOG_ARRIVAL)?;
                let oplog = opened(self.txn, &mut self.open.oplog, tables::OPLOG)?;
                let mark = crate::live_count::mark_of(arrival, oplog)?;
                self.txn.live_counts().lock().appended(mark);
            }
        }
        self.open = Open::default();
        self.known = Known::default();
        for (coll, ids) in std::mem::take(&mut self.owed.multikey) {
            crate::index::mark_multikey(self.txn, &coll.db, &coll.name, &ids)?;
        }
        Ok(())
    }

    /// Raise both version vectors to every stamp owed them, the figure first ([`note_figure`]).
    ///
    /// Only the highest stamp of an origin is owed: the vectors and the figure each keep a maximum, and none of these
    /// entries is an observation ([`Self::raise`]).
    fn settle_raised(&mut self) -> Result<()> {
        for stamp in std::mem::take(&mut self.owed.raised) {
            note_figure(self.txn, &stamp, false)?;
            raise_version(self.txn, tables::OPLOG_VERSIONS, &stamp)?;
            raise_version(self.txn, tables::OPLOG_WITNESSED, &stamp)?;
        }
        Ok(())
    }

    /// Both version vectors are to stand at `stamp` or above. `observation`: the entry is this member's own observation,
    /// which leaves the figure where the vector stood before it, so the vectors are settled first and raised at once.
    pub(crate) fn raise(&mut self, stamp: &Stamp, observation: bool) -> Result<()> {
        if observation {
            self.settle_raised()?;
            note_figure(self.txn, stamp, true)?;
            raise_version(self.txn, tables::OPLOG_VERSIONS, stamp)?;
            raise_version(self.txn, tables::OPLOG_WITNESSED, stamp)?;
            return Ok(());
        }
        match self.owed.raised.iter_mut().find(|owed| owed.origin() == stamp.origin()) {
            Some(owed) if stamp.hlc > owed.hlc => *owed = *stamp,
            Some(_) => {}
            None => self.owed.raised.push(*stamp),
        }
        Ok(())
    }

    pub(crate) fn docs(&mut self) -> Result<&mut Docs<'t>> {
        opened(self.txn, &mut self.open.docs, tables::DOCS)
    }

    pub(crate) fn oplog(&mut self) -> Result<&mut Table<'t, &'static [u8], &'static [u8]>> {
        opened(self.txn, &mut self.open.oplog, tables::OPLOG)
    }

    /// The entry at `stamp`, if the log holds it.
    pub(crate) fn entry(&mut self, stamp: &Stamp) -> Result<Option<OplogEntry>> {
        let key = codec::oplog_key(stamp);
        let found = self.oplog()?.get(key.as_slice())?;
        found.map(|raw| codec::decode_oplog_entry(&key, raw.value())).transpose()
    }

    /// `OPLOG_HELD`.
    pub(crate) fn held(&mut self) -> Result<&mut Table<'t, &'static [u8], ()>> {
        opened(self.txn, &mut self.open.held, tables::OPLOG_HELD)
    }

    /// `OPLOG_UNAPPLIED`.
    pub(crate) fn unapplied(&mut self) -> Result<&mut Table<'t, &'static [u8], ()>> {
        opened(self.txn, &mut self.open.unapplied, tables::OPLOG_UNAPPLIED)
    }

    /// `OPLOG_COLLECTED`.
    pub(crate) fn collected(&mut self) -> Result<&mut Table<'t, &'static [u8], &'static [u8]>> {
        opened(self.txn, &mut self.open.collected, tables::OPLOG_COLLECTED)
    }

    /// Give the entry under `key`, just written into the oplog, the next arrival position; the one it had goes.
    pub(crate) fn arrive(&mut self, key: &[u8]) -> Result<()> {
        let arrival = opened(self.txn, &mut self.open.arrival, tables::OPLOG_ARRIVAL)?;
        let by_stamp = opened(self.txn, &mut self.open.by_stamp, tables::OPLOG_ARRIVAL_SEQ)?;
        // Past the index's last row and past every position ever removed: a
        // removal of the last rows does not hand their positions out again, to an
        // entry a reader already past them would never be sent (fault 18).
        let next = match self.known.next_position {
            Some(next) => next,
            None => crate::arrival_high_water::next_position(
                arrival.last()?.map(|(seq, _)| seq.value()),
                &self.txn.open_table(tables::META)?,
            )?,
        };
        arrival.insert(next, key)?;
        self.known.next_position = Some(next + 1);
        // The old row of an entry that moved goes after the new position is taken,
        // so that it cannot be handed out again when it was the last one.
        let old = by_stamp.insert(key, next)?.map(|old| old.value());
        if let Some(old) = old {
            arrival.remove(old)?;
        }
        // Every document write appends, so this is where a build that keeps the live counts says so; a mark that no
        // longer matches at open means the store was written behind the counts (ADR-174). Read when the set closes, while
        // both tables are open, and written once at the commit.
        self.owed.appended = true;
        Ok(())
    }

    /// Bring the indexes of `coll` in line with a replicated write of the document at `key`
    /// ([`crate::index::maintain_remote`]). An index the write made multikey is owed its flag, and is read as multikey
    /// from here on.
    pub(crate) fn maintain_indexes(
        &mut self,
        engine: &crate::Engine,
        coll: &CollectionMeta,
        old: Option<&bson::Document>,
        new: Option<&bson::Document>,
        key: &[u8],
    ) -> Result<Maintained> {
        let at = self.indexes_at(coll)?;
        let indexes = &mut self.known.indexes[at].1;
        if indexes.is_empty() {
            return Ok(Maintained::default());
        }
        let table = match &mut self.open.index_entries {
            Some(open) => open,
            None => self.open.index_entries.insert(open_index_entries(self.txn)?),
        };
        let (violations, newly_multikey, filings) =
            crate::index::maintain_remote_in(engine, table, coll, indexes, old, new, key)?;
        if !newly_multikey.is_empty() {
            for index in indexes.iter_mut().filter(|index| newly_multikey.contains(&index.id)) {
                index.multikey = true;
            }
            self.owed.multikey.push((coll.clone(), newly_multikey));
        }
        Ok((violations, filings))
    }

    /// Where `known` holds the index definitions of `coll`, read as this transaction sees them at the first ask.
    fn indexes_at(&mut self, coll: &CollectionMeta) -> Result<usize> {
        if let Some(at) = self.known.indexes.iter().position(|(id, _)| *id == coll.id) {
            return Ok(at);
        }
        let indexes = crate::index::current_indexes(self.txn, coll)?;
        self.known.indexes.push((coll.id, indexes));
        Ok(self.known.indexes.len() - 1)
    }

    /// [`crate::Engine::floor_of`], read once for each collection: only a schema change moves it.
    pub(crate) fn floor_of(&mut self, coll: &CollectionMeta) -> Result<Option<Floor>> {
        if let Some((_, floor)) = self.known.floors.iter().find(|(id, _)| *id == coll.id) {
            return Ok(*floor);
        }
        let floor = crate::Engine::floor_of(self.txn, coll)?;
        self.known.floors.push((coll.id, floor));
        Ok(floor)
    }

    /// Whether a loss record is parked for the document at `key` ([`crate::loss_pending::any`]).
    pub(crate) fn has_parked_losses(&mut self, coll: CollectionId, key: &[u8]) -> Result<bool> {
        let nothing = match self.known.nothing_parked {
            Some(nothing) => nothing,
            None => {
                let nothing = self.txn.open_table(tables::LOSS_PENDING)?.is_empty()?;
                *self.known.nothing_parked.insert(nothing)
            }
        };
        Ok(!nothing && crate::loss_pending::any(self.txn, coll.0, key)?)
    }

    /// A loss record was parked in this transaction: what was read of the parked ones no longer holds.
    pub(crate) fn note_loss_parked(&mut self) {
        self.known.nothing_parked = None;
    }

    /// Whether a write to `physical` is judged late here, read once for each collection: only a register event moves it.
    pub(crate) fn is_judged_late(&mut self, physical: CollectionId) -> Result<bool> {
        if let Some((_, late)) = self.known.judged_late.iter().find(|(id, _)| *id == physical) {
            return Ok(*late);
        }
        let late = crate::out_loss::is_judged_late_in(self.txn, physical)?;
        self.known.judged_late.push((physical, late));
        Ok(late)
    }
}
