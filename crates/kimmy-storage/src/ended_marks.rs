//! What ended a collection, kept where it can be read and compared: the drop facts, the ended marks and the register's own drop rows.
//!
//! Three tables, opened by nothing outside this module (a source guard holds that):
//!
//! - [`tables::DROP_FACTS`], one row for each drop this member has seen, under the id the drop was recorded under;
//! - [`tables::ENDED_MARKS`], for an id the newest stamp of each cause that ended it ([`Marks`]), every cause under its own value;
//! - [`tables::REGISTER_DROPS`], the drops the function over a swapped name's register names as events, written by the pass that
//!   settles the name and never collected.
//!
//! **One writer takes a cause** ([`Cause`]): the drop of a collection, of its database, a floor a page carried, a parent's drop that
//! reached a vector shadow, and the register's own burial, which writes nothing here because the pass writes what the register says.
//! The register's mark (`by_register`) is written by the pass alone ([`run_pass`]), at the commit of a transaction that touched a
//! swapped name, as an overwrite: it is the function's answer for the name, and is never raised by a drop.
//!
//! **What the readers ask** (the derived answers, read here and by nothing else):
//!
//! - [`register_mark_present`]: whether the register has put a mark under an id. **Presence decides**; the mark's value is never what a
//!   reader of "is this write history" asks, because two members that met the same drops in different orders may hold different values.
//! - [`ended_through`]: when an id was ended. For an id the register owns (its mark is present) it is the register's value alone: the drop
//!   facts and the other marks under such an id are where and when THIS member recorded a drop, so they are not read. For every other id it
//!   is the newest over its facts and its marks.
//! - [`floor_at`] and [`floor_for`]: what a reader of history is told, as a [`Floor`]: a stamp at or below which a write is history, or
//!   `Ended` for an id the register has buried (every write to it is history, whatever its stamp). `Ended` is never a stamp: it has no
//!   `hlc`, and the type has no way to store or report one.
//! - [`removal_floor_at`] and [`removal_floor_for`]: the FINITE time an id's life ended, as a removal's time T is told and stored (a
//!   webhook's baseline) of one id: the newest of the register's burial stamp and its drop rows for the name, or [`drops_floor_at`] where
//!   no mark is present. A swapped name's T is read from the register's timeline instead (`Engine::webhook_collection_view`).
//! - [`drops_floor_at`] and [`definition_floor_at`]: the floors that are persisted (a sweep's owed time, a definition's floor), which only
//!   ever hold a drop's time; the second leaves the drop facts of an owned id out because a definition floor rides a page.
//!
//! Every reader of "is this ended" and "what is its floor" asks this module directly. The reads
//! ([`marks_of`], [`drop_facts_of`], [`ended_through`], [`drops_floor`]) are also what a test and the restore's check compare.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

use kimmy_core::register_function::{FoldEvent, FoldFact, FoldKind, fold};
use kimmy_core::{CollectionId, RegisterEvent, Stamp, database_drop_id};
use redb::ReadableTable;

use crate::error::{Result, StorageError};
use crate::tables;

const KEY_LEN: usize = 8 + Stamp::KEY_LEN;

/// The kind byte of a register drop row: a drop of the collection.
pub(crate) const KIND_DROP: u8 = 1;
/// The kind byte of a register drop row: a drop of the collection's database.
pub(crate) const KIND_DATABASE_DROP: u8 = 2;

fn corrupt(what: &str) -> StorageError {
    StorageError::Corrupt(what.to_string())
}

fn damaged(what: &str) -> StorageError {
    StorageError::Database(format!(
        "the backup is refused as damaged: {what}; nothing was restored"
    ))
}

/// Why a drop is being recorded: which mark it writes, and whether it is a fact.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Cause {
    /// A drop of the collection itself, a local drop or a replicated one: a fact under the collection's id, and the collection's
    /// vector shadow's `by_parent`.
    Drop,
    /// A drop of the collection's database reached the collection (a creation it refused, a life its sweep buried or spared): the
    /// `by_database` of the collection and of its shadow. The database's own drop is the fact, recorded by
    /// [`record_database_drop_in`].
    Database,
    /// The floor a snapshot page carried for a life that began above a drop, where the page's life stands and the member holds the
    /// collection: a fact under the collection's id and its `by_floor`.
    Floor,
    /// A parent's drop (or its database's) that made a vector shadow's creation history: the shadow's `by_parent`, and not a fact of
    /// the shadow.
    Parent,
    /// The register's own burial of a physical: nothing is written here, because the pass writes the register's answer.
    Register,
}

/// What ended an id, each cause under its own value.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Marks {
    pub by_register: Option<Stamp>,
    pub by_database: Option<Stamp>,
    pub by_parent: Option<Stamp>,
    pub by_floor: Option<Stamp>,
}

impl Marks {
    fn is_empty(&self) -> bool {
        self.by_register.is_none()
            && self.by_database.is_none()
            && self.by_parent.is_none()
            && self.by_floor.is_none()
    }

    fn slots(&self) -> [&Option<Stamp>; 4] {
        [&self.by_register, &self.by_database, &self.by_parent, &self.by_floor]
    }

    fn encode(&self) -> Vec<u8> {
        let mut flags = 0u8;
        let mut out = vec![0u8];
        for (bit, slot) in self.slots().into_iter().enumerate() {
            if let Some(stamp) = slot {
                flags |= 1 << bit;
                out.extend_from_slice(&stamp.to_key_bytes());
            }
        }
        out[0] = flags;
        out
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        let Some((&flags, mut rest)) = bytes.split_first() else {
            return Err(corrupt("an ended mark row with no flags"));
        };
        if flags == 0 || flags >> 4 != 0 {
            return Err(corrupt("an ended mark row with flags that name no cause"));
        }
        let mut marks = Marks::default();
        for bit in 0..4 {
            if flags & (1 << bit) == 0 {
                continue;
            }
            if rest.len() < Stamp::KEY_LEN {
                return Err(corrupt("an ended mark row shorter than its flags say"));
            }
            let (stamp, tail) = rest.split_at(Stamp::KEY_LEN);
            rest = tail;
            let stamp = crate::codec::decode_oplog_key(stamp)?;
            match bit {
                0 => marks.by_register = Some(stamp),
                1 => marks.by_database = Some(stamp),
                2 => marks.by_parent = Some(stamp),
                _ => marks.by_floor = Some(stamp),
            }
        }
        if !rest.is_empty() {
            return Err(corrupt("an ended mark row longer than its flags say"));
        }
        Ok(marks)
    }

    /// The newest of the marks.
    fn newest(&self) -> Option<Stamp> {
        self.slots().into_iter().flatten().copied().max()
    }
}

/// Create the three tables, so that a read of one finds it.
pub(crate) fn open_tables(txn: &redb::WriteTransaction) -> Result<()> {
    txn.open_table(tables::DROP_FACTS)?;
    txn.open_table(tables::ENDED_MARKS)?;
    txn.open_table(tables::REGISTER_DROPS)?;
    Ok(())
}

// -- Drop facts --------------------------------------------------------------------------------------------------------------

fn fact_key(scope: CollectionId, stamp: &Stamp) -> [u8; KEY_LEN] {
    let mut key = [0u8; KEY_LEN];
    key[..8].copy_from_slice(&scope.0.to_be_bytes());
    key[8..].copy_from_slice(&stamp.to_key_bytes());
    key
}

fn fact_value(names: Option<(&str, &str)>) -> Vec<u8> {
    let Some((db, name)) = names else { return Vec::new() };
    let mut value = Vec::with_capacity(2 + db.len() + name.len());
    value.extend_from_slice(&(db.len() as u16).to_be_bytes());
    value.extend_from_slice(db.as_bytes());
    value.extend_from_slice(name.as_bytes());
    value
}

/// The database and collection a fact's value names, `None` for a fact that came by an id alone.
fn fact_names(value: &[u8]) -> Result<Option<(String, String)>> {
    if value.is_empty() {
        return Ok(None);
    }
    if value.len() < 2 {
        return Err(corrupt("a drop fact of the wrong length"));
    }
    let db_len = u16::from_be_bytes([value[0], value[1]]) as usize;
    if value.len() < 2 + db_len {
        return Err(corrupt("a drop fact of the wrong length"));
    }
    let text = |bytes: &[u8]| {
        std::str::from_utf8(bytes)
            .map(str::to_string)
            .map_err(|_| corrupt("a drop fact with a name that is not text"))
    };
    Ok(Some((text(&value[2..2 + db_len])?, text(&value[2 + db_len..])?)))
}

/// A drop this member has seen: the id it was recorded under, its stamp, and the names it carried when it carried any.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DropFact {
    pub scope: CollectionId,
    pub stamp: Stamp,
    pub names: Option<(String, String)>,
}

fn write_fact(
    txn: &redb::WriteTransaction,
    scope: CollectionId,
    stamp: &Stamp,
    names: Option<(&str, &str)>,
) -> Result<bool> {
    let mut table = txn.open_table(tables::DROP_FACTS)?;
    let key = fact_key(scope, stamp);
    // a fact that came by an id alone never overwrites the same fact that came with its names
    if names.is_none() && table.get(key.as_slice())?.is_some() {
        return Ok(false);
    }
    let value = fact_value(names);
    if table.get(key.as_slice())?.is_some_and(|held| held.value() == value.as_slice()) {
        return Ok(false);
    }
    table.insert(key.as_slice(), value.as_slice())?;
    Ok(true)
}

/// Every fact recorded under `scope`, oldest first.
fn facts_in(
    table: &impl ReadableTable<&'static [u8], &'static [u8]>,
    scope: CollectionId,
) -> Result<Vec<DropFact>> {
    let lo = fact_key(scope, &Stamp::from_key_bytes([0; Stamp::KEY_LEN]));
    let hi = fact_key(scope, &Stamp::from_key_bytes([0xFF; Stamp::KEY_LEN]));
    let mut out = Vec::new();
    for row in table.range(lo.as_slice()..=hi.as_slice())? {
        let (key, value) = row?;
        out.push(DropFact {
            scope,
            stamp: crate::codec::decode_oplog_key(&key.value()[8..])?,
            names: fact_names(value.value())?,
        });
    }
    Ok(out)
}

/// The facts recorded under `scope`, in a read transaction.
pub(crate) fn drop_facts_of(
    txn: &redb::ReadTransaction,
    scope: CollectionId,
) -> Result<Vec<DropFact>> {
    match txn.open_table(tables::DROP_FACTS) {
        Ok(table) => facts_in(&table, scope),
        Err(redb::TableError::TableDoesNotExist(_)) => Ok(Vec::new()),
        Err(e) => Err(e.into()),
    }
}

// -- Marks -------------------------------------------------------------------------------------------------------------------

fn marks_in(table: &impl ReadableTable<u64, &'static [u8]>, id: CollectionId) -> Result<Marks> {
    match table.get(id.0)? {
        Some(raw) => Marks::decode(raw.value()),
        None => Ok(Marks::default()),
    }
}

/// The marks of `id`, in a read transaction.
pub(crate) fn marks_of(txn: &redb::ReadTransaction, id: CollectionId) -> Result<Marks> {
    match txn.open_table(tables::ENDED_MARKS) {
        Ok(table) => marks_in(&table, id),
        Err(redb::TableError::TableDoesNotExist(_)) => Ok(Marks::default()),
        Err(e) => Err(e.into()),
    }
}

fn store_marks(
    table: &mut redb::Table<'_, u64, &'static [u8]>,
    id: CollectionId,
    marks: &Marks,
) -> Result<()> {
    if marks.is_empty() {
        table.remove(id.0)?;
    } else {
        table.insert(id.0, marks.encode().as_slice())?;
    }
    Ok(())
}

/// Raise one cause's mark of `id` to `stamp` where it holds nothing newer. Returns `true` if raised.
fn raise(
    txn: &redb::WriteTransaction,
    id: CollectionId,
    stamp: &Stamp,
    slot: fn(&mut Marks) -> &mut Option<Stamp>,
) -> Result<bool> {
    let mut table = txn.open_table(tables::ENDED_MARKS)?;
    let mut marks = marks_in(&table, id)?;
    let held = slot(&mut marks);
    if held.is_some_and(|held| held >= *stamp) {
        return Ok(false);
    }
    *held = Some(*stamp);
    store_marks(&mut table, id, &marks)?;
    Ok(true)
}

fn shadow_ids(db: &str, name: &str) -> Vec<CollectionId> {
    // a database's drop is filed under a name of its own, which has no shadow
    if name == kimmy_core::DATABASE_DROP_NAME {
        return Vec::new();
    }
    kimmy_core::summary_meta::dependent_shadow_names(name)
        .into_iter()
        .map(|shadow| CollectionId::derive(db, &shadow))
        .collect()
}

/// The names of the id `id` where the caller knows the names of a collection and its shadow: the collection's own, or the shadow's
/// derived from them.
pub(crate) fn names_of_id<'a>(
    id: CollectionId,
    names: Option<(&'a str, &'a str)>,
) -> Option<(&'a str, &'a str)> {
    let (db, name) = names?;
    (id == CollectionId::derive(db, name)).then_some((db, name))
}

/// The cause for `id` where the caller records a batch for a collection named `names` (and its shadow): the cause as it is for the
/// collection, and as [`cause_for_the_shadow`] says for any other id of the batch.
pub(crate) fn cause_of_id(cause: Cause, id: CollectionId, names: Option<(&str, &str)>) -> Cause {
    match names {
        Some(names) if names_of_id(id, Some(names)).is_none() => cause_for_the_shadow(cause),
        _ => cause,
    }
}

/// What a drop of a collection is for the collection's vector shadow, whose row is written beside the collection's in one batch: a
/// drop is the shadow's `by_parent` and never a fact of its own, a database's drop reaches it as it reaches the collection, and a floor
/// is the collection's alone in a batch (the shadow takes its floor from its parent's bound). The one route that writes a floor under the
/// shadow's own id is the refusal of a shadow with a stamp built from the parent's floor (`vector_source.rs`): it records the shadow's id
/// alone, and so writes a fact and `by_floor` under it.
pub(crate) fn cause_for_the_shadow(cause: Cause) -> Cause {
    match cause {
        Cause::Drop => Cause::Parent,
        Cause::Floor => Cause::Register,
        other => other,
    }
}

/// Record a drop of the collection `id` (named `names` when the caller knows them) at `stamp`, for `cause`.
/// Returns `true` if any drop fact or ended mark was newly written or raised.
pub(crate) fn record_collection_drop_in(
    txn: &redb::WriteTransaction,
    cause: Cause,
    id: CollectionId,
    names: Option<(&str, &str)>,
    stamp: &Stamp,
) -> Result<bool> {
    let mut wrote = false;
    match cause {
        Cause::Register => return Ok(false),
        Cause::Drop => {
            wrote |= write_fact(txn, id, stamp, names)?;
            if let Some((db, name)) = names {
                for shadow in shadow_ids(db, name) {
                    wrote |= raise(txn, shadow, stamp, |marks| &mut marks.by_parent)?;
                }
            }
        }
        Cause::Database => wrote |= raise(txn, id, stamp, |marks| &mut marks.by_database)?,
        Cause::Floor => {
            wrote |= write_fact(txn, id, stamp, names)?;
            wrote |= raise(txn, id, stamp, |marks| &mut marks.by_floor)?;
        }
        Cause::Parent => wrote |= raise(txn, id, stamp, |marks| &mut marks.by_parent)?,
    }
    if wrote {
        match names {
            Some((db, name)) => note_name(db, name),
            None => note_id(id),
        }
    }
    Ok(wrote)
}

/// Raise `by_register` under `id` (and its shadow, when `names` are known) to `stamp`.
pub(crate) fn record_register_mark_in(
    txn: &redb::WriteTransaction,
    id: CollectionId,
    names: Option<(&str, &str)>,
    stamp: &Stamp,
) -> Result<bool> {
    let mut wrote = raise(txn, id, stamp, |marks| &mut marks.by_register)?;
    if let Some((db, name)) = names {
        for shadow in shadow_ids(db, name) {
            wrote |= raise(txn, shadow, stamp, |marks| &mut marks.by_register)?;
        }
    }
    Ok(wrote)
}

/// Whether `DROP_FACTS` already holds a fact under `scope` at `stamp`.
pub(crate) fn has_fact_read(
    txn: &redb::ReadTransaction,
    scope: CollectionId,
    stamp: &Stamp,
) -> Result<bool> {
    match txn.open_table(tables::DROP_FACTS) {
        Ok(table) => Ok(table.get(fact_key(scope, stamp).as_slice())?.is_some()),
        Err(redb::TableError::TableDoesNotExist(_)) => Ok(false),
        Err(e) => Err(e.into()),
    }
}

/// Record a drop fact under `id` at `stamp` without touching `by_parent`: used when a plain drop arrives
/// below a higher mark already held (for example, a binding's burial stamp on a swapped name's identity) so the register
/// function still sees the drop fact. Returns `true` if the fact was newly inserted.
pub(crate) fn record_drop_fact_only_in(
    txn: &redb::WriteTransaction,
    id: CollectionId,
    names: Option<(&str, &str)>,
    stamp: &Stamp,
) -> Result<bool> {
    let key = fact_key(id, stamp);
    let value = fact_value(names);
    let inserted = {
        let mut table = txn.open_table(tables::DROP_FACTS)?;
        let already =
            table.get(key.as_slice())?.is_some_and(|held| held.value() == value.as_slice());
        if !already {
            table.insert(key.as_slice(), value.as_slice())?;
            true
        } else {
            false
        }
    };
    if inserted {
        match names {
            Some((db, name)) => note_name(db, name),
            None => note_id(id),
        }
    }
    Ok(inserted)
}

/// Record a drop of the database whose drop is filed under `id` at `stamp`: the fact under the database's id (with the database's name
/// where the caller has it), and the `by_database` marks that carried the previous drop of the database, which move on with the
/// tombstones that follow it.
pub(crate) fn record_database_drop_in(
    txn: &redb::WriteTransaction,
    id: CollectionId,
    db: Option<&str>,
    previous: Option<&Stamp>,
    stamp: &Stamp,
) -> Result<()> {
    write_fact(txn, id, stamp, db.map(|db| (db, kimmy_core::DATABASE_DROP_NAME)))?;
    if let Some(previous) = previous
        && previous < stamp
    {
        move_database_marks(txn, previous, stamp)?;
    }
    note_id(id);
    Ok(())
}

/// `by_database` of the collections a database's tombstone follows to a newer stamp, for every id whose own tombstone was at the
/// previous drop's stamp: the same expansion the tombstone itself makes. Only marks whose effective tombstone is still `*previous`
/// move — an id that holds a newer collection-own drop fact, another newer mark, or a register mark does not move.
pub(crate) fn move_database_marks(
    txn: &redb::WriteTransaction,
    previous: &Stamp,
    stamp: &Stamp,
) -> Result<()> {
    let facts_table = txn.open_table(tables::DROP_FACTS)?;
    let mut table = txn.open_table(tables::ENDED_MARKS)?;
    let mut moved = Vec::new();
    for row in table.iter()? {
        let (id, raw) = row?;
        let marks = Marks::decode(raw.value())?;
        if marks.by_database == Some(*previous) && marks.by_register.is_none() {
            let cid = CollectionId(id.value());
            let other_newer =
                [marks.by_parent, marks.by_floor].into_iter().flatten().any(|s| s > *previous);
            let fact_newer =
                facts_in(&facts_table, cid)?.into_iter().any(|fact| fact.stamp > *previous);
            if !other_newer && !fact_newer {
                moved.push((cid, marks));
            }
        }
    }
    drop(facts_table);
    for (id, mut marks) in moved {
        marks.by_database = Some(*stamp);
        store_marks(&mut table, id, &marks)?;
    }
    Ok(())
}

/// Whether `DROP_FACTS` already records `id` as a database drop (`DATABASE_DROP_NAME`).
pub(crate) fn is_recorded_database_drop_id(
    txn: &redb::ReadTransaction,
    id: CollectionId,
) -> Result<bool> {
    Ok(drop_facts_of(txn, id)?.into_iter().any(|fact| {
        fact.names.as_ref().is_some_and(|(_, name)| name == kimmy_core::DATABASE_DROP_NAME)
    }))
}

// -- What a reader asks ------------------------------------------------------------------------------------------------------

/// Read access to what ended an id, from a read transaction or from the transaction of a writer. The derived answers below are
/// functions of it.
pub(crate) trait EndedReads {
    /// The facts recorded under `id`, oldest first.
    fn facts_under(&self, id: CollectionId) -> Result<Vec<DropFact>>;
    /// The marks of `id`.
    fn marks_under(&self, id: CollectionId) -> Result<Marks>;
    /// The register's drop rows of the name whose identity has `id`, with their kind byte, oldest first.
    fn register_drop_rows(&self, id: CollectionId) -> Result<Vec<(Stamp, u8)>>;
}

fn register_drops_in(
    table: &impl ReadableTable<&'static [u8], &'static [u8]>,
    id: CollectionId,
) -> Result<Vec<(Stamp, u8)>> {
    let lo = fact_key(id, &Stamp::from_key_bytes([0; Stamp::KEY_LEN]));
    let hi = fact_key(id, &Stamp::from_key_bytes([0xFF; Stamp::KEY_LEN]));
    let mut out = Vec::new();
    for row in table.range(lo.as_slice()..=hi.as_slice())? {
        let (key, value) = row?;
        let stamp = crate::codec::decode_oplog_key(&key.value()[8..])?;
        out.push((stamp, value.value().first().copied().unwrap_or(0)));
    }
    Ok(out)
}

impl EndedReads for redb::ReadTransaction {
    fn facts_under(&self, id: CollectionId) -> Result<Vec<DropFact>> {
        drop_facts_of(self, id)
    }

    fn marks_under(&self, id: CollectionId) -> Result<Marks> {
        marks_of(self, id)
    }

    fn register_drop_rows(&self, id: CollectionId) -> Result<Vec<(Stamp, u8)>> {
        register_drops_of(self, id)
    }
}

impl EndedReads for redb::WriteTransaction {
    fn facts_under(&self, id: CollectionId) -> Result<Vec<DropFact>> {
        facts_in(&self.open_table(tables::DROP_FACTS)?, id)
    }

    fn marks_under(&self, id: CollectionId) -> Result<Marks> {
        marks_in(&self.open_table(tables::ENDED_MARKS)?, id)
    }

    fn register_drop_rows(&self, id: CollectionId) -> Result<Vec<(Stamp, u8)>> {
        register_drops_in(&self.open_table(tables::REGISTER_DROPS)?, id)
    }
}

impl EndedReads for crate::engine::WriteTxn<'_> {
    fn facts_under(&self, id: CollectionId) -> Result<Vec<DropFact>> {
        EndedReads::facts_under(&**self, id)
    }

    fn marks_under(&self, id: CollectionId) -> Result<Marks> {
        EndedReads::marks_under(&**self, id)
    }

    fn register_drop_rows(&self, id: CollectionId) -> Result<Vec<(Stamp, u8)>> {
        EndedReads::register_drop_rows(&**self, id)
    }
}

// -- The derived answers ----------------------------------------------------------------------------------------------------------

/// The newest stamp that ended `id`. **For an id the register owns (its mark is present) it is the register's value, and nothing else:**
/// the drop facts and the other marks under such an id are where and when THIS member recorded a drop (a member that made a drop before
/// the swap holds a fact, one that took it after holds none, and no entry carries a fact), so reading them would give two answers for one
/// ended id. For every other id: the newest over its own drop facts and every one of its marks. A MAX: a lower fact a member never held
/// cannot move it, which is what makes two members that met the same drops in different orders answer alike.
pub(crate) fn ended_through(txn: &impl EndedReads, id: CollectionId) -> Result<Option<Stamp>> {
    let marks = txn.marks_under(id)?;
    if let Some(by_register) = marks.by_register {
        return Ok(Some(by_register));
    }
    let facts = txn.facts_under(id)?.into_iter().map(|fact| fact.stamp).max();
    Ok(facts.into_iter().chain(marks.newest()).max())
}

/// What a reader of "is this write history" is told of an id: a floor to compare against, or that the id is ended for all time. A
/// two-case type and not a stamp: "ended for all time" has no `hlc`, and a stamp that stood for it (a maximum) could be stored or reported
/// by a caller that took it for a time. There is no conversion to a stamp but [`Floor::cut`], which the readers that only COMPARE or TRIM
/// call (a source guard names them), and [`Floor::at`], which says nothing for `Ended`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Floor {
    /// What is stamped at or below this `hlc` is history.
    At(kimmy_core::Hlc),
    /// The register has put a mark under the id: it is buried, and every write to it is history, whatever its stamp.
    Ended,
}

impl Floor {
    /// Whether a write stamped `hlc` is history under this floor.
    pub(crate) fn covers(self, hlc: kimmy_core::Hlc) -> bool {
        match self {
            Floor::At(floor) => hlc <= floor,
            Floor::Ended => true,
        }
    }

    /// The later of two floors: `Ended` is later than any stamp.
    pub(crate) fn later(self, other: Floor) -> Floor {
        match (self, other) {
            (Floor::At(a), Floor::At(b)) => Floor::At(a.max(b)),
            _ => Floor::Ended,
        }
    }

    /// The stamp of a floor that is one; none for `Ended`. For a reader that takes the LOWEST of several starting points, which an
    /// ended id never is.
    pub(crate) fn at(self) -> Option<kimmy_core::Hlc> {
        match self {
            Floor::At(floor) => Some(floor),
            Floor::Ended => None,
        }
    }

    /// The cut an API that takes a stamp is called with, where the API only compares or discards (a state trimmed in memory, a record
    /// refused, a parked record deleted): `Ended` cuts at everything. **Never stored, never reported**: a source guard lists the
    /// call sites, and each hands the cut to a comparison.
    pub(crate) fn cut(self) -> kimmy_core::Hlc {
        match self {
            Floor::At(floor) => floor,
            Floor::Ended => kimmy_core::Hlc::MAX,
        }
    }
}

impl From<kimmy_core::Hlc> for Floor {
    fn from(hlc: kimmy_core::Hlc) -> Self {
        Floor::At(hlc)
    }
}

/// The later of two optional floors.
pub(crate) fn later_floor(a: Option<Floor>, b: Option<Floor>) -> Option<Floor> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.later(b)),
        (a, None) => a,
        (None, b) => b,
    }
}

/// The floor of `id`: the newest `hlc` over its drop facts, the register's drop rows, and the drops that reached it as a parent's
/// (`by_parent`) or a database's (`by_database`). A floor is only ever the `hlc` of a drop, never of a write, so `by_register` (a
/// burial's stamp, which may be a binding's) and `by_floor` (a page's floor, which is carried with a fact) do not count.
pub(crate) fn drops_floor(
    txn: &impl EndedReads,
    id: CollectionId,
) -> Result<Option<kimmy_core::Hlc>> {
    let facts = txn.facts_under(id)?.into_iter().map(|fact| fact.stamp);
    let register = txn.register_drop_rows(id)?.into_iter().map(|(stamp, _)| stamp);
    let marks = txn.marks_under(id)?;
    Ok(facts
        .chain(register)
        .chain(marks.by_parent)
        .chain(marks.by_database)
        .map(|stamp| stamp.hlc)
        .max())
}

/// Whether the register has put a mark under `id`. **Presence, never the value:** the value is the function's answer for the name as
/// THIS member's facts give it, and two members that met drops in different orders may hold different values under one identity.
pub(crate) fn register_mark_present(txn: &impl EndedReads, id: CollectionId) -> Result<bool> {
    Ok(txn.marks_under(id)?.by_register.is_some())
}

/// When `id` was ended, as a reader asks it: the derived answer ([`ended_through`]) over `DROP_FACTS` and `ENDED_MARKS`.
pub(crate) fn ended_at(txn: &impl EndedReads, id: CollectionId) -> Result<Option<Stamp>> {
    ended_through(txn, id)
}

/// The floor of `id` as a READER of "is this write history" asks it, **decided by presence**: where the register has put a mark under `id`
/// ([`register_mark_present`]) the id is ended by the register and the answer is [`Floor::Ended`], whatever the mark's value or the
/// facts the member holds; [`drops_floor`] is never consulted. Where no mark is present: [`drops_floor`] for an id the register decides,
/// and the tombstone's `hlc` for every other.
pub(crate) fn floor_at(txn: &impl EndedReads, id: CollectionId) -> Result<Option<Floor>> {
    if register_mark_present(txn, id)? {
        return Ok(Some(Floor::Ended));
    }
    Ok(drops_floor_at(txn, id)?.map(Floor::At))
}

/// The FINITE floor of `id`, for what is compared between members and for no reader of history: [`removal_floor_at`] where the register has
/// put a mark under `id`, and [`drops_floor`] where it has not.
pub(crate) fn derived_floor(
    txn: &impl EndedReads,
    id: CollectionId,
) -> Result<Option<kimmy_core::Hlc>> {
    if register_mark_present(txn, id)? {
        return removal_floor_at(txn, id);
    }
    drops_floor(txn, id)
}

/// When the life of `id` ended, as a removal's time T is told: where the register has put a mark under `id`, **the newest time the
/// identity's life ended: its burial or a later drop of the name** (the later of the mark's own stamp and the newest of the register's drop
/// rows for the name). A finite stamp, never [`Floor::Ended`]: it is stored as a webhook's baseline and told in tokens, and a time that
/// stopped at the burial would never be above what a receiver was told, so a later drop would never be told again. It does not read the
/// facts under the id (a fact is where THIS member recorded a drop), so it is the same on every member that holds the mark and the rows.
/// Where the register has put no mark: [`drops_floor_at`].
pub(crate) fn removal_floor_at(
    txn: &impl EndedReads,
    id: CollectionId,
) -> Result<Option<kimmy_core::Hlc>> {
    if let Some(by_register) = txn.marks_under(id)?.by_register {
        let rows = txn.register_drop_rows(id)?.into_iter().map(|(stamp, _)| stamp.hlc).max();
        return Ok(Some(rows.map_or(by_register.hlc, |rows| rows.max(by_register.hlc))));
    }
    drops_floor_at(txn, id)
}

/// [`floor_at`] without the presence test: the newest DROP's `hlc` over `DROP_FACTS`, `REGISTER_DROPS`, `by_parent`,
/// and `by_database` ([`drops_floor`]). For the writers that persist a floor (a definition's floor, a sweep's owed time),
/// which only ever hold a drop's time and never a burial's.
pub(crate) fn drops_floor_at(
    txn: &impl EndedReads,
    id: CollectionId,
) -> Result<Option<kimmy_core::Hlc>> {
    drops_floor(txn, id)
}

/// The drop floor that feeds a definition floor ([`crate::meta::CollectionMeta::definition_floor`], which rides a page and decides which
/// definitions a physical takes): for an id the register has put a mark under, the newest `hlc` over the register's drop rows and the drops that reached
/// it as a parent's or a database's, **without the drop facts** (a fact is where THIS member recorded a drop: one that made the drop before
/// the swap holds it and one that took it after holds none, so the floor, which every member must give alike, cannot count it). The
/// register's burial stamp is not counted either: it is a binding's as often as a drop's, and not a boundary of the life. For every other
/// id, and for one the register decides but has not yet marked: [`drops_floor_at`].
pub(crate) fn definition_floor_at(
    txn: &impl EndedReads,
    id: CollectionId,
) -> Result<Option<kimmy_core::Hlc>> {
    // the register's mark is present: before it is (a definition floor read at the burial, when the member still holds what it recorded
    // for the id) the drops this member holds count, as they always did
    if !register_mark_present(txn, id)? {
        return drops_floor_at(txn, id);
    }
    let marks = txn.marks_under(id)?;
    Ok(txn
        .register_drop_rows(id)?
        .into_iter()
        .map(|(stamp, _)| stamp)
        .chain(marks.by_parent)
        .chain(marks.by_database)
        .map(|stamp| stamp.hlc)
        .max())
}

/// The floor a state taken into `coll` is held to: the later of the collection's incarnation floor and what ended its id and its
/// database, by [`floor_at`] (`Ended` where the register has buried the id). The rule of `Engine::floor_in`, read from the derived answers.
pub(crate) fn floor_for(
    txn: &impl EndedReads,
    coll: &crate::meta::CollectionMeta,
) -> Result<Option<Floor>> {
    // S-floor: a read a test armed for this collection fails here, as a full disk would.
    #[cfg(any(test, feature = "test-hooks"))]
    crate::drop_seams::fail_the_floor_read_if_armed(coll.id)?;
    let mut floor = coll.floor_in_force().map(Floor::At);
    for id in [coll.id, database_drop_id(&coll.db)] {
        floor = later_floor(floor, floor_at(txn, id)?);
    }
    Ok(floor)
}

/// The time the life of the standing collection `coll` ended, for a removal's time T that is told for a name the register has not
/// swapped ([`crate::Engine::removal_time`]): the later of the collection's incarnation floor and [`removal_floor_at`] of its id and of
/// its database. A finite stamp, never [`Floor::Ended`]. The T of a swapped name is not this: it is the time of the newest visible
/// binding or drop in the register's timeline (`webhook_collection_view`), so a buried identity's own burial time does not stand for it.
pub(crate) fn removal_floor_for(
    txn: &impl EndedReads,
    coll: &crate::meta::CollectionMeta,
) -> Result<Option<kimmy_core::Hlc>> {
    #[cfg(any(test, feature = "test-hooks"))]
    crate::drop_seams::fail_the_floor_read_if_armed(coll.id)?;
    let mut floor = coll.floor_in_force();
    for id in [coll.id, database_drop_id(&coll.db)] {
        if let Some(at) = removal_floor_at(txn, id)? {
            floor = Some(floor.map_or(at, |floor| floor.max(at)));
        }
    }
    Ok(floor)
}

/// Every distinct id present in `DROP_FACTS` or `ENDED_MARKS`.
pub(crate) fn all_ended_ids(txn: &redb::ReadTransaction) -> Result<BTreeSet<CollectionId>> {
    let mut ids = BTreeSet::new();
    if let Ok(table) = txn.open_table(tables::DROP_FACTS) {
        for row in table.iter()? {
            let (key, _) = row?;
            let key = key.value();
            if key.len() != KEY_LEN {
                tracing::warn!("undecodable drop fact key skipped");
                continue;
            }
            let scope = u64::from_be_bytes(key[..8].try_into().expect("8 bytes"));
            ids.insert(CollectionId(scope));
        }
    }
    if let Ok(table) = txn.open_table(tables::ENDED_MARKS) {
        for row in table.iter()? {
            let (id, _) = row?;
            ids.insert(CollectionId(id.value()));
        }
    }
    Ok(ids)
}

/// Every distinct id present in `DROP_FACTS` or `ENDED_MARKS` (write transaction).
pub(crate) fn all_ended_ids_in_write(
    txn: &redb::WriteTransaction,
) -> Result<BTreeSet<CollectionId>> {
    let mut ids = BTreeSet::new();
    {
        let table = txn.open_table(tables::DROP_FACTS)?;
        for row in table.iter()? {
            let (key, _) = row?;
            let key = key.value();
            if key.len() != KEY_LEN {
                tracing::warn!("undecodable drop fact key skipped");
                continue;
            }
            let scope = u64::from_be_bytes(key[..8].try_into().expect("8 bytes"));
            ids.insert(CollectionId(scope));
        }
    }
    {
        let table = txn.open_table(tables::ENDED_MARKS)?;
        for row in table.iter()? {
            let (id, _) = row?;
            ids.insert(CollectionId(id.value()));
        }
    }
    Ok(ids)
}

/// Every id this member holds an end for, and when it was ended: derived from `DROP_FACTS` and `ENDED_MARKS`.
pub(crate) fn ended_ids(txn: &redb::ReadTransaction) -> Result<Vec<(CollectionId, Stamp)>> {
    let mut ids = all_ended_ids(txn)?;
    ids.extend(crate::register::owned_ids(txn)?);
    let mut out = BTreeMap::new();
    for id in ids {
        if let Some(stamp) = ended_through(txn, id)? {
            out.insert(id, stamp);
        }
    }
    Ok(out.into_iter().collect())
}

/// Highest `Hlc` recorded across `DROP_FACTS`, `ENDED_MARKS`, and `REGISTER_DROPS`, used at open to resume the clock.
pub(crate) fn high_water(txn: &redb::ReadTransaction) -> Result<kimmy_core::Hlc> {
    let mut high = kimmy_core::Hlc::ZERO;
    if let Ok(table) = txn.open_table(tables::DROP_FACTS) {
        for row in table.iter()? {
            let (key, _) = row?;
            let key = key.value();
            if key.len() == KEY_LEN
                && let Ok(stamp) = crate::codec::decode_oplog_key(&key[8..])
            {
                high = high.max(stamp.hlc);
            }
        }
    }
    if let Ok(table) = txn.open_table(tables::ENDED_MARKS) {
        for row in table.iter()? {
            let (_, raw) = row?;
            if let Ok(marks) = Marks::decode(raw.value())
                && let Some(stamp) = marks.newest()
            {
                high = high.max(stamp.hlc);
            }
        }
    }
    if let Ok(table) = txn.open_table(tables::REGISTER_DROPS) {
        for row in table.iter()? {
            let (key, _) = row?;
            let key = key.value();
            if key.len() == KEY_LEN
                && let Ok(stamp) = crate::codec::decode_oplog_key(&key[8..])
            {
                high = high.max(stamp.hlc);
            }
        }
    }
    Ok(high)
}

/// Scan `DROP_FACTS` and `ENDED_MARKS` for ids that hold at least one collectible fact or mark (`by_database`,
/// `by_parent`, `by_floor` — never `by_register` or `REGISTER_DROPS`) older than `cutoff`.
///
/// Returns `(id, newest_collectible_stamp_bytes)` so the writer pass can re-check that no newer collectible drop
/// arrived for `id` between scan and removal.
pub(crate) fn scan_expired_drops(
    txn: &redb::ReadTransaction,
    cutoff: kimmy_core::Hlc,
) -> Result<Vec<(u64, Vec<u8>)>> {
    let mut by_id: BTreeMap<u64, (bool, Option<Stamp>)> = BTreeMap::new();
    let mut observe = |id: u64, stamp: Stamp| {
        let entry = by_id.entry(id).or_insert((false, None));
        if stamp.hlc < cutoff {
            entry.0 = true;
        }
        if entry.1.is_none_or(|cur| stamp > cur) {
            entry.1 = Some(stamp);
        }
    };
    if let Ok(table) = txn.open_table(tables::DROP_FACTS) {
        for row in table.iter()? {
            let (key, _) = row?;
            let key = key.value();
            if key.len() != KEY_LEN {
                tracing::warn!("undecodable drop fact retained");
                continue;
            }
            let Ok(stamp) = crate::codec::decode_oplog_key(&key[8..]) else {
                tracing::warn!("undecodable drop fact retained");
                continue;
            };
            let scope = u64::from_be_bytes(key[..8].try_into().expect("8 bytes"));
            observe(scope, stamp);
        }
    }
    if let Ok(table) = txn.open_table(tables::ENDED_MARKS) {
        for row in table.iter()? {
            let (id, raw) = row?;
            let Ok(marks) = Marks::decode(raw.value()) else {
                tracing::warn!("undecodable ended mark retained");
                continue;
            };
            for stamp in [marks.by_database, marks.by_parent, marks.by_floor].into_iter().flatten()
            {
                observe(id.value(), stamp);
            }
        }
    }
    let mut expired = Vec::new();
    for (id, (has_below, newest)) in by_id {
        if has_below && let Some(stamp) = newest {
            expired.push((id, crate::codec::oplog_key(&stamp).to_vec()));
        }
    }
    Ok(expired)
}

/// Re-check under the writer that no newer collectible drop fact or mark arrived for `id` since the scan saw
/// `seen`, then collect facts and collectible marks strictly below `cutoff`. Returns `true` if any row was removed.
pub(crate) fn collect_expired_id(
    txn: &redb::WriteTransaction,
    id: CollectionId,
    seen: &[u8],
    cutoff: kimmy_core::Hlc,
) -> Result<bool> {
    let Ok(seen_stamp) = crate::codec::decode_oplog_key(seen) else {
        return Ok(false);
    };
    let facts_max =
        facts_in(&txn.open_table(tables::DROP_FACTS)?, id)?.into_iter().map(|f| f.stamp).max();
    let marks = marks_in(&txn.open_table(tables::ENDED_MARKS)?, id)?;
    let marks_max =
        [marks.by_database, marks.by_parent, marks.by_floor].into_iter().flatten().max();
    let current = [facts_max, marks_max].into_iter().flatten().max();
    if current != Some(seen_stamp) {
        return Ok(false);
    }
    collect_id(txn, id, Some(cutoff))
}

/// Every drop fact held in `DROP_FACTS` for scopes the sender's register reads as never swapped
/// (reading a vector shadow by its parent's name), newest stamp per scope. No mark in `ENDED_MARKS`
/// is ever served here.
pub(crate) fn never_swapped_drop_facts(
    txn: &redb::ReadTransaction,
) -> Result<Vec<(CollectionId, Stamp)>> {
    let table = match txn.open_table(tables::DROP_FACTS) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
        Err(e) => return Err(e.into()),
    };
    let owned = crate::register::owned_ids_with_shadows(txn)?;
    let mut by_scope: BTreeMap<CollectionId, Stamp> = BTreeMap::new();
    for row in table.iter()? {
        let (key, value) = row?;
        let key = key.value();
        if key.len() != KEY_LEN {
            continue;
        }
        let scope = CollectionId(u64::from_be_bytes(key[..8].try_into().expect("8 bytes")));
        if owned.contains(&scope)
            || register_mark_present(txn, scope)?
            || crate::out_loss::has_late_from_read(txn, scope)?
        {
            continue;
        }
        if let Ok(Some((db, name))) = fact_names(value.value()) {
            let mut ancestor_held = false;
            for parent in kimmy_core::summary_meta::parent_chain(&name) {
                let parent_id = CollectionId::derive(&db, parent);
                if owned.contains(&parent_id)
                    || register_mark_present(txn, parent_id)?
                    || crate::out_loss::has_late_from_read(txn, parent_id)?
                {
                    ancestor_held = true;
                    break;
                }
            }
            if ancestor_held {
                continue;
            }
        }
        let Ok(stamp) = crate::codec::decode_oplog_key(&key[8..]) else {
            continue;
        };
        by_scope
            .entry(scope)
            .and_modify(|existing| {
                if stamp > *existing {
                    *existing = stamp;
                }
            })
            .or_insert(stamp);
    }
    Ok(by_scope.into_iter().collect())
}

/// Walk `DROP_FACTS` or `REGISTER_DROPS` for the paged snapshot carry, appending rows within
/// `room` bytes. Returns `Some((tag, last_key))` when more rows remain.
pub(crate) fn carry_table_rows(
    txn: &redb::ReadTransaction,
    tag: u8,
    from: Option<&[u8]>,
    room: usize,
    rows: &mut Vec<(u8, Vec<u8>, Vec<u8>)>,
    used: &mut usize,
) -> Result<Option<(u8, Vec<u8>)>> {
    use std::ops::Bound;
    let definition = match tag {
        crate::snapshot::CARRY_DROP_FACTS => tables::DROP_FACTS,
        crate::snapshot::CARRY_REGISTER_DROPS => tables::REGISTER_DROPS,
        _ => return Ok(None),
    };
    let table = match txn.open_table(definition) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let start = from.map_or(Bound::Unbounded, Bound::Excluded);
    for row in table.range((start, Bound::Unbounded))? {
        let (key, value) = row?;
        let cost = key.value().len() + value.value().len() + crate::snapshot::CARRIED_ROW_FRAME;
        if !rows.is_empty() && *used + cost > room {
            let last = rows.last().map(|(t, k, _)| (*t, k.clone()));
            return Ok(last);
        }
        *used += cost;
        rows.push((tag, key.value().to_vec(), value.value().to_vec()));
    }
    Ok(None)
}

/// Validate a carried `DROP_FACTS` row on arrival.
pub(crate) fn judge_carried_drop_fact(key: &[u8], value: &[u8]) -> Result<DropFact> {
    if key.len() != KEY_LEN {
        return Err(corrupt("a carried drop fact key of the wrong length"));
    }
    let scope = CollectionId(u64::from_be_bytes(key[..8].try_into().expect("8 bytes")));
    let stamp = crate::codec::decode_oplog_key(&key[8..])?;
    let names = fact_names(value)?;
    if let Some((db, name)) = &names
        && CollectionId::derive(db, name) != scope
    {
        return Err(corrupt("a carried drop fact whose names derive another scope"));
    }
    Ok(DropFact { scope, stamp, names })
}

/// Validate a carried `REGISTER_DROPS` row on arrival.
pub(crate) fn judge_carried_register_drop(
    key: &[u8],
    value: &[u8],
) -> Result<(CollectionId, Stamp, u8)> {
    if key.len() != KEY_LEN {
        return Err(corrupt("a carried register drop row key of the wrong length"));
    }
    let id = CollectionId(u64::from_be_bytes(key[..8].try_into().expect("8 bytes")));
    let stamp = crate::codec::decode_oplog_key(&key[8..])?;
    let kind = match value {
        [KIND_DROP] => KIND_DROP,
        [KIND_DATABASE_DROP] => KIND_DATABASE_DROP,
        _ => return Err(corrupt("a carried register drop row of an unknown kind")),
    };
    Ok((id, stamp, kind))
}

/// Whether storing `fact` in `DROP_FACTS` would add or enrich a row.
pub(crate) fn drop_fact_is_news(txn: &redb::WriteTransaction, fact: &DropFact) -> Result<bool> {
    use redb::TableHandle as _;
    if !txn.list_tables()?.any(|t| t.name() == tables::DROP_FACTS.name()) {
        return Ok(true);
    }
    let table = txn.open_table(tables::DROP_FACTS)?;
    let key = fact_key(fact.scope, &fact.stamp);
    let Some(held) = table.get(key.as_slice())? else {
        return Ok(true);
    };
    Ok(held.value().is_empty() && fact.names.is_some())
}

/// Whether storing `(id, stamp, kind)` in `REGISTER_DROPS` would change the table.
pub(crate) fn register_drop_is_news(
    txn: &redb::WriteTransaction,
    id: CollectionId,
    stamp: &Stamp,
    kind: u8,
) -> Result<bool> {
    use redb::TableHandle as _;
    if !txn.list_tables()?.any(|t| t.name() == tables::REGISTER_DROPS.name()) {
        return Ok(true);
    }
    let table = txn.open_table(tables::REGISTER_DROPS)?;
    let key = fact_key(id, stamp);
    Ok(table.get(key.as_slice())?.is_none_or(|held| held.value() != [kind]))
}

/// Record a carried drop fact into `DROP_FACTS` (idempotent; a nameless fact never overwrites a
/// named one). When the fact names a non-shadow collection, raises `by_parent` on its vector
/// shadow too so a whole-page join matches the entries route. Notes the scope so any swapped name
/// depending on it settles at commit.
pub(crate) fn record_carried_drop_fact_in(
    txn: &redb::WriteTransaction,
    fact: &DropFact,
) -> Result<bool> {
    let mut wrote = false;
    {
        let mut table = txn.open_table(tables::DROP_FACTS)?;
        let key = fact_key(fact.scope, &fact.stamp);
        let value = fact_value(fact.names.as_ref().map(|(db, name)| (db.as_str(), name.as_str())));
        let held = table.get(key.as_slice())?.map(|raw| raw.value().to_vec());
        let skip = match held {
            Some(existing) if existing == value => true,
            Some(existing) if !existing.is_empty() && fact.names.is_none() => true,
            _ => false,
        };
        if !skip {
            table.insert(key.as_slice(), value.as_slice())?;
            wrote = true;
        }
    }
    if let Some((db, name)) = &fact.names {
        for shadow in shadow_ids(db, name) {
            let before = marks_in(&txn.open_table(tables::ENDED_MARKS)?, shadow)?;
            raise(txn, shadow, &fact.stamp, |marks| &mut marks.by_parent)?;
            let after = marks_in(&txn.open_table(tables::ENDED_MARKS)?, shadow)?;
            if after != before {
                wrote = true;
            }
        }
        if wrote {
            note_name(db, name);
        }
    }
    if wrote {
        note_id(fact.scope);
    }
    Ok(wrote)
}

/// Record a carried register drop row into `REGISTER_DROPS` (idempotent). Notes the logical id so
/// the name settles at commit.
pub(crate) fn record_carried_register_drop_in(
    txn: &redb::WriteTransaction,
    id: CollectionId,
    stamp: &Stamp,
    kind: u8,
) -> Result<bool> {
    let mut table = txn.open_table(tables::REGISTER_DROPS)?;
    let key = fact_key(id, stamp);
    if table.get(key.as_slice())?.is_some_and(|held| held.value() == [kind]) {
        return Ok(false);
    }
    table.insert(key.as_slice(), [kind].as_slice())?;
    note_id(id);
    Ok(true)
}

/// The drops the register named as events of the name whose identity has `id`, with their kind byte, oldest first.
pub(crate) fn register_drops_of(
    txn: &redb::ReadTransaction,
    id: CollectionId,
) -> Result<Vec<(Stamp, u8)>> {
    match txn.open_table(tables::REGISTER_DROPS) {
        Ok(table) => register_drops_in(&table, id),
        Err(redb::TableError::TableDoesNotExist(_)) => Ok(Vec::new()),
        Err(e) => Err(e.into()),
    }
}

// -- The pass that settles a touched name ------------------------------------------------------------------------------------

/// What the writers noted since the transaction began: the swapped names whose register inputs may have changed, and the ids a drop was
/// recorded under that a name may be behind (a database's id stands for every swapped name of the database).
#[derive(Default)]
struct Noted {
    names: BTreeSet<(String, String)>,
    ids: BTreeSet<u64>,
}

thread_local! {
    static NOTED: RefCell<Noted> = RefCell::new(Noted::default());
}

/// Note that the register's answer for `name` (logical, stage, or recreation) in `db` may have changed.
pub(crate) fn note_name(db: &str, name: &str) {
    let logical = kimmy_core::swap::logical_of_stage(name)
        .or_else(|| kimmy_core::logical_of_recreation(name))
        .unwrap_or(name);
    NOTED.with(|noted| {
        noted.borrow_mut().names.insert((db.to_string(), logical.to_string()));
    });
}

/// Note that a drop was recorded under `id`, which may be a swapped name's identity or a database's drop id.
pub(crate) fn note_id(id: CollectionId) {
    NOTED.with(|noted| {
        noted.borrow_mut().ids.insert(id.0);
    });
}

/// Forget what was noted: a writer begins with nothing noted.
pub(crate) fn forget_noted() {
    NOTED.with(|noted| *noted.borrow_mut() = Noted::default());
}

fn take_noted() -> Noted {
    NOTED.with(|noted| std::mem::take(&mut *noted.borrow_mut()))
}

/// The swapped names the writers noted since the transaction began, resolved to `(database, logical)`.
pub(crate) fn take_names_to_settle(
    txn: &redb::WriteTransaction,
) -> Result<BTreeSet<(String, String)>> {
    let noted = take_noted();
    names_to_settle(txn, noted)
}

/// The swapped names the noted names and ids stand for, as (database, logical).
fn names_to_settle(
    txn: &redb::WriteTransaction,
    noted: Noted,
) -> Result<BTreeSet<(String, String)>> {
    let mut names = BTreeSet::new();
    let wanted_ids: BTreeSet<u64> = noted.ids;
    let by_name: BTreeSet<(String, String)> = noted.names;
    if wanted_ids.is_empty() && by_name.is_empty() {
        return Ok(names);
    }
    let known = crate::register::identity_names(txn)?;
    for (db, logical) in known {
        let id = CollectionId::derive(&db, &logical).0;
        let database_id = database_drop_id(&db).0;
        if by_name.contains(&(db.clone(), logical.clone()))
            || wanted_ids.contains(&id)
            || wanted_ids.contains(&database_id)
        {
            names.insert((db, logical));
        }
    }
    Ok(names)
}

/// What the function over a name's register answers for it, as the stamp each id it names is ended by: the identity's `superseded`,
/// each stage's and recreation's `dead`, and every one's vector shadow under the same stamp. A physical the function leaves alive is
/// listed with `None`. Also the register's drops, as the function names them, and the definition floor `L*` bounded to drops below
/// the visible event.
pub(crate) struct Settled {
    pub ids: BTreeMap<CollectionId, Option<Stamp>>,
    pub drops: Vec<(Stamp, FoldEvent)>,
    pub serves: kimmy_core::register_function::Serves,
    pub definition_floor: Option<kimmy_core::Hlc>,
}

/// `L*`: the newest drop of the name or its database strictly below the visible event (or any drop when nothing is served).
fn definition_floor_from_fold(
    answer: &kimmy_core::register_function::Answer,
    facts: &[FoldFact],
) -> Option<kimmy_core::Hlc> {
    use kimmy_core::register_function::Serves;
    let vis: Option<Stamp> = match &answer.serves {
        Serves::Stage(p) | Serves::Recreation(p) => answer
            .register
            .iter()
            .filter_map(|(stamp, event)| match event {
                FoldEvent::Bind { physical } | FoldEvent::Recreate { physical }
                    if physical == p =>
                {
                    Some(*stamp)
                }
                _ => None,
            })
            .max(),
        Serves::Absent | Serves::Identity => None,
    };
    facts
        .iter()
        .filter(|fact| {
            matches!(fact.kind, FoldKind::Drop { database_drop: None } | FoldKind::DatabaseDrop)
        })
        .filter(|fact| vis.is_none_or(|v| fact.stamp < v))
        .map(|fact| fact.stamp.hlc)
        .max()
}

/// The function's answer for the swapped name `logical` of `db`, from what this member holds: the stage rows, the register's events and
/// the drops it has seen (the drop facts under the identity's id and the database's).
pub(crate) fn settle(txn: &redb::WriteTransaction, db: &str, logical: &str) -> Result<Settled> {
    let (answer, physicals, definition_floor) = fold_of_what_is_held(txn, db, logical)?;
    let mut ids = BTreeMap::new();
    for physical in &physicals {
        let stamp = if physical == logical {
            answer.superseded.get(physical).copied().flatten()
        } else {
            answer.dead.get(physical).copied()
        };
        ids.insert(CollectionId::derive(db, physical), stamp);
        for shadow in shadow_ids(db, physical) {
            ids.insert(shadow, stamp);
        }
    }
    Ok(Settled { ids, drops: answer.register, serves: answer.serves, definition_floor })
}

/// The whole answer of the function over what this member holds of the name, the physicals the facts name, and the
/// bounded definition floor `L*`. [`settle`] keeps what it writes of it: `superseded`, `dead`, `register`, `serves`, and `L*`.
///
/// Facts are merged in precedence order so a database drop already stored in `REGISTER` as `LogicalDrop` keeps its
/// `DatabaseDrop` kind, and a database drop parked ahead of its position in `REGISTER_INFO` or still held in
/// `OPLOG_HELD` is withheld until its release.
pub(crate) fn fold_of_what_is_held(
    txn: &redb::WriteTransaction,
    db: &str,
    logical: &str,
) -> Result<(kimmy_core::register_function::Answer, BTreeSet<String>, Option<kimmy_core::Hlc>)> {
    let inputs = crate::register::name_inputs(txn, db, logical)?;
    let parked_drops = crate::register::parked_drops_of(txn, db, logical)?;
    let held_oplog = txn.open_table(tables::OPLOG_HELD)?;
    let is_held = |stamp: &Stamp| -> Result<bool> {
        Ok(held_oplog.get(crate::codec::oplog_key(stamp).as_slice())?.is_some())
    };
    let mut facts: BTreeMap<Stamp, FoldKind> = BTreeMap::new();
    let mut physicals: BTreeSet<String> = BTreeSet::new();
    physicals.insert(logical.to_string());
    {
        let drops = txn.open_table(tables::DROP_FACTS)?;
        for fact in facts_in(&drops, database_drop_id(db))? {
            if !parked_drops.contains(&fact.stamp) && !is_held(&fact.stamp)? {
                facts.insert(fact.stamp, FoldKind::DatabaseDrop);
            }
        }
    }
    {
        // the register's own drop rows are what the function named before: they stand for a drop fact that was collected
        let rows = txn.open_table(tables::REGISTER_DROPS)?;
        let id = CollectionId::derive(db, logical);
        let lo = fact_key(id, &Stamp::from_key_bytes([0; Stamp::KEY_LEN]));
        let hi = fact_key(id, &Stamp::from_key_bytes([0xFF; Stamp::KEY_LEN]));
        for row in rows.range(lo.as_slice()..=hi.as_slice())? {
            let (key, value) = row?;
            let stamp = crate::codec::decode_oplog_key(&key.value()[8..])?;
            if parked_drops.contains(&stamp) {
                continue;
            }
            let kind = match value.value().first() {
                Some(&KIND_DROP) => FoldKind::Drop { database_drop: None },
                Some(&KIND_DATABASE_DROP) => {
                    if is_held(&stamp)? {
                        continue;
                    }
                    FoldKind::DatabaseDrop
                }
                _ => return Err(corrupt("a register drop row of a kind that is not one")),
            };
            facts.entry(stamp).or_insert(kind);
        }
    }
    {
        let drops = txn.open_table(tables::DROP_FACTS)?;
        for fact in facts_in(&drops, CollectionId::derive(db, logical))? {
            facts.entry(fact.stamp).or_insert(FoldKind::Drop { database_drop: None });
        }
    }
    for stage in &inputs.stages {
        physicals.insert(stage.physical.clone());
        facts.insert(
            stage.meta.created,
            FoldKind::StageCreate { physical: stage.physical.clone(), stage: stage.meta.info },
        );
        // the stage's withdrawal by its creator, as the row keeps it (the earliest met in position)
        if let Some(abandoned) = stage.abandoned {
            facts.insert(abandoned, FoldKind::Abandon { physical: stage.physical.clone() });
        }
    }
    for (stamp, event) in &inputs.events {
        match event {
            RegisterEvent::Bind { physical } => {
                physicals.insert(physical.clone());
                facts.insert(*stamp, FoldKind::Bind { physical: physical.clone() });
            }
            RegisterEvent::Create { physical } => {
                physicals.insert(physical.clone());
                facts.insert(*stamp, FoldKind::Recreate { physical: physical.clone() });
            }
            RegisterEvent::LogicalDrop => {
                facts.entry(*stamp).or_insert(FoldKind::Drop { database_drop: None });
            }
        }
    }
    let facts: Vec<FoldFact> =
        facts.into_iter().map(|(stamp, kind)| FoldFact { stamp, kind }).collect();
    let answer = fold(logical, &facts);
    let floor = definition_floor_from_fold(&answer, &facts);
    Ok((answer, physicals, floor))
}

/// Remove a drop fact and any derived register drop row at one exact `(id, stamp)` when a non-drop
/// register event (`Bind` or `Create`) arrives at that exact stamp (proving the earlier tombstone at that
/// stamp was the event's own burial carried as a bare tombstone, not a collection drop).
pub(crate) fn clear_drop_fact_and_register_drop_at(
    txn: &redb::WriteTransaction,
    id: CollectionId,
    stamp: &Stamp,
) -> Result<()> {
    let key = fact_key(id, stamp);
    txn.open_table(tables::DROP_FACTS)?.remove(key.as_slice())?;
    txn.open_table(tables::REGISTER_DROPS)?.remove(key.as_slice())?;
    Ok(())
}

/// Remove a compacted `LogicalDrop` row `(logical, stamp)` from `REGISTER_DROPS`.
pub(crate) fn remove_register_drop_in(
    txn: &redb::WriteTransaction,
    logical: CollectionId,
    stamp: &Stamp,
) -> Result<bool> {
    let key = fact_key(logical, stamp);
    Ok(txn.open_table(tables::REGISTER_DROPS)?.remove(key.as_slice())?.is_some())
}

/// Clear `by_register` in `ENDED_MARKS` for a compacted physical (or its shadow), removing the
/// marks row if no other mark remains.
pub(crate) fn clear_register_mark_in(
    txn: &redb::WriteTransaction,
    id: CollectionId,
) -> Result<bool> {
    set_register_mark_in(txn, id, None)
}

/// The current `by_register` mark for `id` inside a write transaction.
pub(crate) fn register_mark_in_write(
    txn: &redb::WriteTransaction,
    id: CollectionId,
) -> Result<Option<Stamp>> {
    let table = txn.open_table(tables::ENDED_MARKS)?;
    Ok(marks_in(&table, id)?.by_register)
}

/// Update `by_register` in `ENDED_MARKS` for `id` to `stamp`, removing the row if all marks are
/// now `None`. Returns `true` when the row changed.
pub(crate) fn set_register_mark_in(
    txn: &redb::WriteTransaction,
    id: CollectionId,
    stamp: Option<Stamp>,
) -> Result<bool> {
    let mut table = txn.open_table(tables::ENDED_MARKS)?;
    let mut marks = marks_in(&table, id)?;
    if marks.by_register == stamp {
        return Ok(false);
    }
    marks.by_register = stamp;
    store_marks(&mut table, id, &marks)?;
    Ok(true)
}

/// All `(logical_id, stamp)` keys currently in `REGISTER_DROPS` (write transaction).
pub(crate) fn register_drop_keys(
    txn: &redb::WriteTransaction,
) -> Result<Vec<(CollectionId, Stamp)>> {
    let table = txn.open_table(tables::REGISTER_DROPS)?;
    let mut out = Vec::new();
    for row in table.iter()? {
        let (key, _) = row?;
        let key = key.value();
        if key.len() != KEY_LEN {
            return Err(corrupt("a register drop row key of the wrong length"));
        }
        let logical = CollectionId(u64::from_be_bytes(key[..8].try_into().expect("8 bytes")));
        let stamp = crate::codec::decode_oplog_key(&key[8..])?;
        out.push((logical, stamp));
    }
    Ok(out)
}

/// All `(logical_id, stamp)` keys currently in `REGISTER_DROPS` (read transaction).
pub(crate) fn register_drop_keys_read(
    txn: &redb::ReadTransaction,
) -> Result<Vec<(CollectionId, Stamp)>> {
    let table = match txn.open_table(tables::REGISTER_DROPS) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
        Err(e) => return Err(e.into()),
    };
    let mut out = Vec::new();
    for row in table.iter()? {
        let (key, _) = row?;
        let key = key.value();
        if key.len() != KEY_LEN {
            return Err(corrupt("a register drop row key of the wrong length"));
        }
        let logical = CollectionId(u64::from_be_bytes(key[..8].try_into().expect("8 bytes")));
        let stamp = crate::codec::decode_oplog_key(&key[8..])?;
        out.push((logical, stamp));
    }
    Ok(out)
}

/// Write the register's `by_register` marks (for every physical and its shadow) and `REGISTER_DROPS` rows
/// derived from `answer` in `txn`.
pub(crate) fn write_settled_marks_and_drops(
    txn: &redb::WriteTransaction,
    db: &str,
    logical: &str,
    answer: &kimmy_core::register_function::Answer,
    physicals: &BTreeSet<String>,
) -> Result<()> {
    let mut ids = BTreeMap::new();
    // The abandon each stage's row keeps, by the ids of the stage and its shadow. A row keeps an abandon of the stage's creator met in
    // position whether or not it took effect: one above a binding is history and buried nothing. Only a stage row's id can be here,
    // so the identity's never is.
    let mut abandoned_at = BTreeMap::new();
    for physical in physicals {
        let stamp = if physical == logical {
            answer.superseded.get(physical).copied().flatten()
        } else {
            answer.dead.get(physical).copied()
        };
        let id = CollectionId::derive(db, physical);
        ids.insert(id, stamp);
        let abandoned = crate::register::stage_row_named(txn, id)?.and_then(|row| row.abandoned);
        if let Some(at) = abandoned {
            abandoned_at.insert(id, at);
        }
        for shadow in shadow_ids(db, physical) {
            ids.insert(shadow, stamp);
            if let Some(at) = abandoned {
                abandoned_at.insert(shadow, at);
            }
        }
    }
    {
        let mut table = txn.open_table(tables::ENDED_MARKS)?;
        for (id, stamp) in &ids {
            let mut marks = marks_in(&table, *id)?;
            // A stage this member buried at its abandon stays buried: its mark is the abandon its row keeps. A binding below the
            // abandon that reaches it later makes the abandon history in the function, which then says the stage stands, but the
            // abandon is final here and does not bring back what this member buried (ADR-272, decision 9). Any other mark follows the
            // function, a stage's whose row keeps an abandon that was history when it came included.
            if marks.by_register == *stamp
                || (stamp.is_none()
                    && marks.by_register.is_some_and(|mark| abandoned_at.get(id) == Some(&mark)))
            {
                continue;
            }
            marks.by_register = *stamp;
            store_marks(&mut table, *id, &marks)?;
        }
    }
    {
        let mut rows = txn.open_table(tables::REGISTER_DROPS)?;
        let id = CollectionId::derive(db, logical);
        for (stamp, event) in &answer.register {
            let kind = match event {
                FoldEvent::Drop => KIND_DROP,
                FoldEvent::DatabaseDrop => KIND_DATABASE_DROP,
                _ => continue,
            };
            let key = fact_key(id, stamp);
            if rows.get(key.as_slice())?.is_none_or(|held| held.value() != [kind]) {
                rows.insert(key.as_slice(), [kind].as_slice())?;
            }
        }
    }
    Ok(())
}

// -- Retention ---------------------------------------------------------------------------------------------------------------

/// A tombstone of `id` collected at `cutoff`: the id's drop facts below it go, and so do its `by_database`, `by_parent` and `by_floor`
/// marks below it. `by_register` and the register's drop rows are never collected: the register's answer does not depend on how long a
/// fact outlives its retention. The id is noted, so that the pass reruns for the name behind it and (changing nothing) shows the answer
/// stands. `None` collects every age, for a hook that forgets a tombstone whole.
pub(crate) fn collect_id(
    txn: &redb::WriteTransaction,
    id: CollectionId,
    cutoff: Option<kimmy_core::Hlc>,
) -> Result<bool> {
    let below = |stamp: &Stamp| cutoff.is_none_or(|cutoff| stamp.hlc < cutoff);
    let mut removed = false;
    {
        let mut table = txn.open_table(tables::DROP_FACTS)?;
        let lo = fact_key(id, &Stamp::from_key_bytes([0; Stamp::KEY_LEN]));
        let hi = fact_key(id, &Stamp::from_key_bytes([0xFF; Stamp::KEY_LEN]));
        let mut doomed: Vec<Vec<u8>> = Vec::new();
        for row in table.range(lo.as_slice()..=hi.as_slice())? {
            let (key, _) = row?;
            let stamp = crate::codec::decode_oplog_key(&key.value()[8..])?;
            if below(&stamp) {
                doomed.push(key.value().to_vec());
            }
        }
        for key in doomed {
            if table.remove(key.as_slice())?.is_some() {
                removed = true;
            }
        }
    }
    {
        let mut table = txn.open_table(tables::ENDED_MARKS)?;
        let before = marks_in(&table, id)?;
        let mut marks = before;
        for slot in [&mut marks.by_database, &mut marks.by_parent, &mut marks.by_floor] {
            if slot.as_ref().is_some_and(&below) {
                *slot = None;
            }
        }
        if marks != before {
            store_marks(&mut table, id, &marks)?;
            removed = true;
        }
    }
    note_id(id);
    Ok(removed)
}

/// Forget every drop fact and every mark but the register's of `id`, whatever its age: a test hook that forgets a collection's tombstone
/// forgets what the tombstone was kept beside.
#[cfg(any(test, feature = "test-hooks"))]
pub(crate) fn forget_id_for_test(txn: &redb::WriteTransaction, id: CollectionId) -> Result<()> {
    let _ = collect_id(txn, id, None)?;
    Ok(())
}

// -- The backup --------------------------------------------------------------------------------------------------------------

/// The tables a backup carries from this module.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Carried {
    Facts,
    Marks,
    RegisterDrops,
}

/// The rows of a carried table as stored (key and value): a backup copies them whole.
pub(crate) fn carried_rows(
    txn: &redb::ReadTransaction,
    which: Carried,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let mut out = Vec::new();
    match which {
        Carried::Facts | Carried::RegisterDrops => {
            let def =
                if which == Carried::Facts { tables::DROP_FACTS } else { tables::REGISTER_DROPS };
            let table = match txn.open_table(def) {
                Ok(table) => table,
                Err(redb::TableError::TableDoesNotExist(_)) => return Ok(out),
                Err(e) => return Err(e.into()),
            };
            for row in table.iter()? {
                let (key, value) = row?;
                out.push((key.value().to_vec(), value.value().to_vec()));
            }
        }
        Carried::Marks => {
            let table = match txn.open_table(tables::ENDED_MARKS) {
                Ok(table) => table,
                Err(redb::TableError::TableDoesNotExist(_)) => return Ok(out),
                Err(e) => return Err(e.into()),
            };
            for row in table.iter()? {
                let (key, value) = row?;
                out.push((key.value().to_be_bytes().to_vec(), value.value().to_vec()));
            }
        }
    }
    Ok(out)
}

/// One row of a backup, written as it was read. The restore transcribes and never judges: [`check_restored`] judges the whole.
pub(crate) fn restore_row(
    txn: &redb::WriteTransaction,
    which: Carried,
    key: &[u8],
    value: &[u8],
) -> Result<()> {
    match which {
        Carried::Facts => {
            txn.open_table(tables::DROP_FACTS)?.insert(key, value)?;
        }
        Carried::RegisterDrops => {
            txn.open_table(tables::REGISTER_DROPS)?.insert(key, value)?;
        }
        Carried::Marks => {
            let key: [u8; 8] = key
                .try_into()
                .map_err(|_| damaged("an ended mark row with a key of the wrong length"))?;
            txn.open_table(tables::ENDED_MARKS)?.insert(u64::from_be_bytes(key), value)?;
        }
    }
    Ok(())
}

/// The consistency check of a restore for what this module holds, in the restore's own transaction. It refuses, by its own message: a row
/// that does not decode; a fact whose names, where it carries any, do not derive its scope; a register drop row of a kind that is
/// not one; a `by_floor` that has no fact of its stamp under its id; a mark above its id's tombstone (every cause is written beside the
/// tombstone it is a part of); and a `by_register` under an id that no name the backup carries explains. The register's mark is then
/// written, for every id the register names, from the rows the backup carries: it is derived data, so what the backup held of it is
/// replaced and not judged.
pub(crate) fn check_restored(txn: &redb::WriteTransaction) -> Result<()> {
    {
        let facts = txn.open_table(tables::DROP_FACTS)?;
        for row in facts.iter()? {
            let (key, value) = row?;
            let key = key.value();
            if key.len() != KEY_LEN {
                return Err(damaged("a drop fact does not decode: its key is the wrong length"));
            }
            crate::codec::decode_oplog_key(&key[8..])
                .map_err(|_| damaged("a drop fact does not decode: its stamp"))?;
            let scope = u64::from_be_bytes(key[..8].try_into().expect("8 bytes"));
            match fact_names(value.value()) {
                Ok(Some((db, name))) => {
                    if CollectionId::derive(&db, &name).0 != scope {
                        return Err(damaged(
                            "a drop fact whose names derive another scope than its own",
                        ));
                    }
                }
                Ok(None) => {}
                Err(_) => return Err(damaged("a drop fact does not decode: its names")),
            }
        }
    }
    {
        let rows = txn.open_table(tables::REGISTER_DROPS)?;
        for row in rows.iter()? {
            let (key, value) = row?;
            if key.value().len() != KEY_LEN {
                return Err(damaged(
                    "a register drop row does not decode: its key is the wrong length",
                ));
            }
            crate::codec::decode_oplog_key(&key.value()[8..])
                .map_err(|_| damaged("a register drop row does not decode: its stamp"))?;
            if !matches!(value.value(), [KIND_DROP] | [KIND_DATABASE_DROP]) {
                return Err(damaged("a register drop row does not decode: its kind"));
            }
        }
    }
    let mut held: BTreeMap<u64, Marks> = BTreeMap::new();
    {
        let table = txn.open_table(tables::ENDED_MARKS)?;
        for row in table.iter()? {
            let (id, raw) = row?;
            let marks = Marks::decode(raw.value())
                .map_err(|_| damaged("an ended mark row does not decode"))?;
            held.insert(id.value(), marks);
        }
    }
    {
        let facts = txn.open_table(tables::DROP_FACTS)?;
        for (id, marks) in &held {
            if let Some(floor) = marks.by_floor
                && !facts_in(&facts, CollectionId(*id))?
                    .iter()
                    .any(|fact| fact.stamp.hlc == floor.hlc)
            {
                return Err(damaged("a floor mark with no drop fact of its stamp"));
            }
        }
    }
    // the register's mark is under an id the register explains: a physical the backup's rows name, the identity, or the shadow of either
    let mut answered: BTreeMap<CollectionId, Option<Stamp>> = BTreeMap::new();
    for (db, logical) in crate::register::identity_names(txn)? {
        answered.extend(settle(txn, &db, &logical)?.ids);
    }
    for (id, marks) in &held {
        let cid = CollectionId(*id);
        if marks.by_register.is_some()
            && !answered.contains_key(&cid)
            && !crate::out_loss::has_late_from_write(txn, cid)?
        {
            return Err(damaged("a register mark with no name in the register to explain it"));
        }
    }
    // the register's mark is derived from the rows the backup carries, and the carried mark is the one witness of a row the backup lost:
    // a carried mark that differs from the derived one refuses the restore, and where none was carried the derived one is written. A
    // restore runs no settle pass, and nothing repairs a register mark later
    let mut table = txn.open_table(tables::ENDED_MARKS)?;
    for (id, stamp) in &answered {
        let mut marks = marks_in(&table, *id)?;
        match marks.by_register {
            Some(carried) if Some(carried) != *stamp => {
                return Err(damaged("a register mark that differs from the one its rows derive"));
            }
            Some(_) => {}
            None => {
                if stamp.is_some() {
                    marks.by_register = *stamp;
                    store_marks(&mut table, *id, &marks)?;
                }
            }
        }
    }
    Ok(())
}

/// Every drop fact currently recorded in `DROP_FACTS`, read in the caller's read transaction.
/// Never reads `ENDED_MARKS`.
pub(crate) fn all_drop_facts_read(txn: &redb::ReadTransaction) -> Result<Vec<DropFact>> {
    let table = match txn.open_table(tables::DROP_FACTS) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
        Err(e) => return Err(e.into()),
    };
    let mut out = Vec::new();
    for row in table.iter()? {
        let (key, value) = row?;
        let key = key.value();
        if key.len() != KEY_LEN {
            return Err(corrupt("a drop fact key of the wrong length"));
        }
        let scope = CollectionId(u64::from_be_bytes(key[..8].try_into().expect("8 bytes")));
        let stamp = crate::codec::decode_oplog_key(&key[8..])?;
        let names = fact_names(value.value())?;
        out.push(DropFact { scope, stamp, names });
    }
    Ok(out)
}

/// Every register drop row currently recorded in `REGISTER_DROPS`, read in the caller's read
/// transaction as `(logical_id, stamp, kind_byte)`. Never reads `ENDED_MARKS`.
pub(crate) fn all_register_drops_read(
    txn: &redb::ReadTransaction,
) -> Result<Vec<(CollectionId, Stamp, u8)>> {
    let table = match txn.open_table(tables::REGISTER_DROPS) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
        Err(e) => return Err(e.into()),
    };
    let mut out = Vec::new();
    for row in table.iter()? {
        let (key, value) = row?;
        let key = key.value();
        if key.len() != KEY_LEN {
            return Err(corrupt("a register drop row key of the wrong length"));
        }
        let logical = CollectionId(u64::from_be_bytes(key[..8].try_into().expect("8 bytes")));
        let stamp = crate::codec::decode_oplog_key(&key[8..])?;
        let Some(&kind) = value.value().first() else {
            return Err(corrupt("a register drop row with no kind byte"));
        };
        if kind != KIND_DROP && kind != KIND_DATABASE_DROP {
            return Err(corrupt("a register drop row of a kind that is not one"));
        }
        out.push((logical, stamp, kind));
    }
    Ok(out)
}

/// Whether `DROP_FACTS` holds `(scope, stamp)` inside the caller's write transaction.
/// Never reads `ENDED_MARKS`.
pub(crate) fn has_fact_in_write_txn(
    txn: &redb::WriteTransaction,
    scope: CollectionId,
    stamp: &Stamp,
) -> Result<bool> {
    Ok(txn.open_table(tables::DROP_FACTS)?.get(fact_key(scope, stamp).as_slice())?.is_some())
}

/// Whether `REGISTER_DROPS` holds `(logical, stamp)` with kind byte `kind` inside the caller's
/// write transaction. Never reads `ENDED_MARKS`.
pub(crate) fn has_register_drop_in_write_txn(
    txn: &redb::WriteTransaction,
    logical: CollectionId,
    stamp: &Stamp,
    kind: u8,
) -> Result<bool> {
    let table = txn.open_table(tables::REGISTER_DROPS)?;
    Ok(table
        .get(fact_key(logical, stamp).as_slice())?
        .is_some_and(|raw| raw.value().first() == Some(&kind)))
}

// -- What a test sets by hand --------------------------------------------------------------------------------------------------

/// Change the marks of `id` as `f` says, with nothing noted: a test's way to hold a store another build, or damage, could leave.
#[cfg(test)]
pub(crate) fn set_marks_for_test(
    txn: &redb::WriteTransaction,
    id: CollectionId,
    f: impl FnOnce(&mut Marks),
) -> Result<()> {
    let mut table = txn.open_table(tables::ENDED_MARKS)?;
    let mut marks = marks_in(&table, id)?;
    f(&mut marks);
    store_marks(&mut table, id, &marks)
}

/// Write a drop fact as it is, with nothing noted and no mark.
#[cfg(test)]
pub(crate) fn set_fact_for_test(
    txn: &redb::WriteTransaction,
    scope: CollectionId,
    stamp: &Stamp,
    names: Option<(&str, &str)>,
) -> Result<()> {
    txn.open_table(tables::DROP_FACTS)?
        .insert(fact_key(scope, stamp).as_slice(), fact_value(names).as_slice())?;
    Ok(())
}

/// Write a register drop row as it is, with nothing noted: the row the pass would write for a drop the function names.
#[cfg(test)]
pub(crate) fn set_register_drop_for_test(
    txn: &redb::WriteTransaction,
    logical: CollectionId,
    stamp: &Stamp,
    database_drop: bool,
) -> Result<()> {
    let kind = if database_drop { KIND_DATABASE_DROP } else { KIND_DROP };
    txn.open_table(tables::REGISTER_DROPS)?
        .insert(fact_key(logical, stamp).as_slice(), [kind].as_slice())?;
    Ok(())
}

/// The marks of `id` as the writer's own transaction sees them.
#[cfg(test)]
pub(crate) fn marks_in_txn(txn: &redb::WriteTransaction, id: CollectionId) -> Result<Marks> {
    marks_in(&txn.open_table(tables::ENDED_MARKS)?, id)
}

/// Remove a single `REGISTER_DROPS` row by hand, simulating a member missing a register drop row.
#[cfg(test)]
pub(crate) fn remove_register_drop_for_test(
    txn: &redb::WriteTransaction,
    logical: CollectionId,
    stamp: &Stamp,
) -> Result<bool> {
    Ok(txn
        .open_table(tables::REGISTER_DROPS)?
        .remove(fact_key(logical, stamp).as_slice())?
        .is_some())
}
