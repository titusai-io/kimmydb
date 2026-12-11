//! What ended a collection, kept where it can be read and compared: the drop facts, the ended marks and the register's own drop rows.
//!
//! Three tables, written beside `COLLECTIONS_DROPPED` and opened by nothing else (a source guard holds that):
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
//! Nothing reads these tables yet to decide anything: `COLLECTIONS_DROPPED` still does. The reads here ([`marks_of`], [`drop_facts_of`],
//! [`ended_through`], [`drops_floor`]) are what a test and the restore's check compare.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

use kimmy_core::register_function::{FoldEvent, FoldFact, FoldKind, fold};
use kimmy_core::{CollectionId, RegisterEvent, Stamp, database_drop_id, vector_meta};
use redb::ReadableTable;

use crate::error::{Result, StorageError};
use crate::tables;

const KEY_LEN: usize = 8 + Stamp::KEY_LEN;

/// The kind byte of a register drop row: a drop of the collection.
const KIND_DROP: u8 = 1;
/// The kind byte of a register drop row: a drop of the collection's database.
const KIND_DATABASE_DROP: u8 = 2;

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
) -> Result<()> {
    let mut table = txn.open_table(tables::DROP_FACTS)?;
    let key = fact_key(scope, stamp);
    // a fact that came by an id alone never overwrites the same fact that came with its names
    if names.is_none() && table.get(key.as_slice())?.is_some() {
        return Ok(());
    }
    table.insert(key.as_slice(), fact_value(names).as_slice())?;
    Ok(())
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

/// Raise one cause's mark of `id` to `stamp` where it holds nothing newer.
fn raise(
    txn: &redb::WriteTransaction,
    id: CollectionId,
    stamp: &Stamp,
    slot: fn(&mut Marks) -> &mut Option<Stamp>,
) -> Result<()> {
    let mut table = txn.open_table(tables::ENDED_MARKS)?;
    let mut marks = marks_in(&table, id)?;
    let held = slot(&mut marks);
    if held.is_some_and(|held| held >= *stamp) {
        return Ok(());
    }
    *held = Some(*stamp);
    store_marks(&mut table, id, &marks)
}

fn shadow_id(db: &str, name: &str) -> Option<CollectionId> {
    // a database's drop is filed under a name of its own, which has no shadow
    (!vector_meta::is_shadow(name) && name != kimmy_core::DATABASE_DROP_NAME)
        .then(|| CollectionId::derive(db, &vector_meta::shadow_name(name)))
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

/// Record a drop of the collection `id` (named `names` when the caller knows them) at `stamp`, for `cause`. Called wherever the
/// collection's tombstone rises, and only there: a drop older than the tombstone held is not recorded, as a fact or as a mark.
pub(crate) fn record_collection_drop_in(
    txn: &redb::WriteTransaction,
    cause: Cause,
    id: CollectionId,
    names: Option<(&str, &str)>,
    stamp: &Stamp,
) -> Result<()> {
    match cause {
        Cause::Register => return Ok(()),
        Cause::Drop => {
            write_fact(txn, id, stamp, names)?;
            if let Some((db, name)) = names
                && let Some(shadow) = shadow_id(db, name)
            {
                raise(txn, shadow, stamp, |marks| &mut marks.by_parent)?;
            }
        }
        Cause::Database => raise(txn, id, stamp, |marks| &mut marks.by_database)?,
        Cause::Floor => {
            write_fact(txn, id, stamp, names)?;
            raise(txn, id, stamp, |marks| &mut marks.by_floor)?;
        }
        Cause::Parent => raise(txn, id, stamp, |marks| &mut marks.by_parent)?,
    }
    match names {
        Some((db, name)) => note_name(db, name),
        None => note_id(id),
    }
    Ok(())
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
/// previous drop's stamp: the same expansion the tombstone itself makes. Only the marks that already carry the previous drop move.
pub(crate) fn move_database_marks(
    txn: &redb::WriteTransaction,
    previous: &Stamp,
    stamp: &Stamp,
) -> Result<()> {
    let mut table = txn.open_table(tables::ENDED_MARKS)?;
    let mut moved = Vec::new();
    for row in table.iter()? {
        let (id, raw) = row?;
        let marks = Marks::decode(raw.value())?;
        if marks.by_database == Some(*previous) {
            moved.push((CollectionId(id.value()), marks));
        }
    }
    for (id, mut marks) in moved {
        marks.by_database = Some(*stamp);
        store_marks(&mut table, id, &marks)?;
    }
    Ok(())
}

// -- The newest stamp that ended an id ---------------------------------------------------------------------------------------

/// The newest stamp that ended `id`: the newest of its own drop facts and its four marks.
pub(crate) fn ended_through(
    txn: &redb::ReadTransaction,
    id: CollectionId,
) -> Result<Option<Stamp>> {
    let facts = drop_facts_of(txn, id)?.into_iter().map(|fact| fact.stamp).max();
    Ok(facts.into_iter().chain(marks_of(txn, id)?.newest()).max())
}

/// The floor of `id`: the newest drop that reaches it, the facts and the register's drop rows together. A floor is only ever the
/// `hlc` of a drop, never of a write.
pub(crate) fn drops_floor(
    txn: &redb::ReadTransaction,
    id: CollectionId,
) -> Result<Option<kimmy_core::Hlc>> {
    let facts = drop_facts_of(txn, id)?.into_iter().map(|fact| fact.stamp);
    let register = register_drops_of(txn, id)?.into_iter().map(|(stamp, _)| stamp);
    Ok(facts.chain(register).map(|stamp| stamp.hlc).max())
}

/// The drops the register named as events of the name whose identity has `id`, with their kind byte, oldest first.
pub(crate) fn register_drops_of(
    txn: &redb::ReadTransaction,
    id: CollectionId,
) -> Result<Vec<(Stamp, u8)>> {
    let table = match txn.open_table(tables::REGISTER_DROPS) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
        Err(e) => return Err(e.into()),
    };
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

/// Note that the register's answer for `logical` in `db` may have changed.
pub(crate) fn note_name(db: &str, logical: &str) {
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
/// listed with `None`. Also the register's drops, as the function names them.
pub(crate) struct Settled {
    pub ids: BTreeMap<CollectionId, Option<Stamp>>,
    pub drops: Vec<(Stamp, FoldEvent)>,
}

/// The function's answer for the swapped name `logical` of `db`, from what this member holds: the stage rows, the register's events and
/// the drops it has seen (the drop facts under the identity's id and the database's).
pub(crate) fn settle(txn: &redb::WriteTransaction, db: &str, logical: &str) -> Result<Settled> {
    let inputs = crate::register::name_inputs(txn, db, logical)?;
    let mut facts: BTreeMap<Stamp, FoldKind> = BTreeMap::new();
    let mut physicals: BTreeSet<String> = BTreeSet::new();
    physicals.insert(logical.to_string());
    for stage in &inputs.stages {
        physicals.insert(stage.physical.clone());
        facts.insert(
            stage.meta.created,
            FoldKind::StageCreate { physical: stage.physical.clone(), stage: stage.meta.info },
        );
    }
    for (stamp, event) in &inputs.events {
        let kind = match event {
            RegisterEvent::Bind { physical } => {
                physicals.insert(physical.clone());
                FoldKind::Bind { physical: physical.clone() }
            }
            RegisterEvent::Create { physical } => {
                physicals.insert(physical.clone());
                FoldKind::Recreate { physical: physical.clone() }
            }
            RegisterEvent::LogicalDrop => FoldKind::Drop { database_drop: None },
        };
        facts.insert(*stamp, kind);
    }
    {
        let drops = txn.open_table(tables::DROP_FACTS)?;
        for fact in facts_in(&drops, CollectionId::derive(db, logical))? {
            facts.entry(fact.stamp).or_insert(FoldKind::Drop { database_drop: None });
        }
        for fact in facts_in(&drops, database_drop_id(db))? {
            facts.entry(fact.stamp).or_insert(FoldKind::DatabaseDrop);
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
            let kind = match value.value().first() {
                Some(&KIND_DROP) => FoldKind::Drop { database_drop: None },
                Some(&KIND_DATABASE_DROP) => FoldKind::DatabaseDrop,
                _ => return Err(corrupt("a register drop row of a kind that is not one")),
            };
            facts.entry(stamp).or_insert(kind);
        }
    }
    let facts: Vec<FoldFact> =
        facts.into_iter().map(|(stamp, kind)| FoldFact { stamp, kind }).collect();
    let answer = fold(logical, &facts);

    let mut ids = BTreeMap::new();
    for physical in &physicals {
        let stamp = if physical == logical {
            answer.superseded.get(physical).copied().flatten()
        } else {
            answer.dead.get(physical).copied()
        };
        ids.insert(CollectionId::derive(db, physical), stamp);
        if let Some(shadow) = shadow_id(db, physical) {
            ids.insert(shadow, stamp);
        }
    }
    Ok(Settled { ids, drops: answer.register })
}

/// Settle every swapped name the writers noted since the transaction began: write the register's mark under every id it names (an
/// overwrite, and a clear where the function ends nothing) and the register's drop rows. Runs at the commit of a writer, in its
/// transaction, so a mark and the rows it was settled from reach disk together.
pub(crate) fn run_pass(txn: &redb::WriteTransaction) -> Result<()> {
    let noted = take_noted();
    for (db, logical) in names_to_settle(txn, noted)? {
        let settled = settle(txn, &db, &logical)?;
        {
            let mut table = txn.open_table(tables::ENDED_MARKS)?;
            for (id, stamp) in &settled.ids {
                let mut marks = marks_in(&table, *id)?;
                if marks.by_register == *stamp {
                    continue;
                }
                marks.by_register = *stamp;
                store_marks(&mut table, *id, &marks)?;
            }
        }
        let mut rows = txn.open_table(tables::REGISTER_DROPS)?;
        let id = CollectionId::derive(&db, &logical);
        for (stamp, event) in &settled.drops {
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
) -> Result<()> {
    let below = |stamp: &Stamp| cutoff.is_none_or(|cutoff| stamp.hlc < cutoff);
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
            table.remove(key.as_slice())?;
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
        }
    }
    note_id(id);
    Ok(())
}

/// Forget every drop fact and every mark but the register's of `id`, whatever its age: a test hook that forgets a collection's tombstone
/// forgets what the tombstone was kept beside.
#[cfg(any(test, feature = "test-hooks"))]
pub(crate) fn forget_id_for_test(txn: &redb::WriteTransaction, id: CollectionId) -> Result<()> {
    collect_id(txn, id, None)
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
    let mut tombstones: BTreeMap<u64, Stamp> = BTreeMap::new();
    {
        let table = txn.open_table(tables::COLLECTIONS_DROPPED)?;
        for row in table.iter()? {
            let (id, raw) = row?;
            tombstones.insert(id.value(), crate::codec::decode_oplog_key(raw.value())?);
        }
    }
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
            let ceiling = tombstones.get(id);
            for stamp in [marks.by_database, marks.by_parent, marks.by_floor].into_iter().flatten()
            {
                if !ceiling.is_some_and(|tombstone| *tombstone >= stamp) {
                    return Err(damaged(
                        "an ended mark that its collection's tombstone does not reach",
                    ));
                }
            }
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
        if marks.by_register.is_some() && !answered.contains_key(&CollectionId(*id)) {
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

/// The marks of `id` as the writer's own transaction sees them.
#[cfg(test)]
pub(crate) fn marks_in_txn(txn: &redb::WriteTransaction, id: CollectionId) -> Result<Marks> {
    marks_in(&txn.open_table(tables::ENDED_MARKS)?, id)
}
