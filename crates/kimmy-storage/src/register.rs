//! The register of a logical name, in storage (ADR-272, decisions 3, 5 and 7).
//!
//! `kimmy_core::register_state` decides, as a pure function, what a name serves and which events are valid; this module is
//! where a member keeps the events it applies it to. Three tables: [`tables::REGISTER`] holds the events in effect,
//! [`tables::REGISTER_INFO`] those known ahead of their position (rule B), and [`tables::REGISTER_STAGES`] the creation of
//! every stage, which outlives the stage's collection because a later binding's validity reads it.
//!
//! **There is one door.** Every event reaches a table through [`put`] or [`park`], which build the name's
//! [`Timeline`] and call `Timeline::insert` with the stage the event names: a binding from another origin than its stage's
//! creation or above its stage's deadline, or of a stage whose creation is not known, is never stored, so no route can make
//! one visible by forgetting the check. This module is the only code that opens the three tables
//! (`only_this_module_opens_the_register_tables`).

use kimmy_core::register_state::{Put, Refusal, Timeline};
use kimmy_core::{CollectionId, HLC_ENCODED_LEN, Hlc, OplogEntry, RegisterEvent, StageMeta, Stamp};
use redb::ReadableTable;

use crate::error::{Result, StorageError};
use crate::tables;

/// `logical id (8) || stamp key (44)`.
const ROW_KEY_LEN: usize = 8 + Stamp::KEY_LEN;

fn row_key(logical: CollectionId, stamp: &Stamp) -> [u8; ROW_KEY_LEN] {
    let mut key = [0u8; ROW_KEY_LEN];
    key[..8].copy_from_slice(&logical.0.to_be_bytes());
    key[8..].copy_from_slice(&stamp.to_key_bytes());
    key
}

fn corrupt(what: &str) -> StorageError {
    StorageError::Corrupt(format!("the register: {what}"))
}

/// What the settle pass decided for a name, as the stored visibility row keeps it (ADR-272; Q6.6, the resolve row): which kind of answer, the
/// stamp of the event that is visible, the physical it names, the newest logical drop in effect (what rule 4 needs), and the newest event
/// stored for the name when the pass decided (what a reader checks the row is still current against).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum VisibleKind {
    Identity,
    Bound,
    Created,
    Dropped,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct VisibleRow {
    pub(crate) kind: VisibleKind,
    pub(crate) event: Option<Stamp>,
    pub(crate) physical: String,
    pub(crate) newest_drop: Option<Stamp>,
    pub(crate) newest_event: Option<Stamp>,
}

impl VisibleRow {
    /// The row for what the pass decided: `visible` over the name's events, `newest_drop` in effect and `newest_event` stored.
    pub(crate) fn decided(
        visible: &kimmy_core::register_state::Visible,
        newest_drop: Option<Stamp>,
        newest_event: Option<Stamp>,
    ) -> Self {
        use kimmy_core::register_state::Visible;
        let (kind, event, physical) = match visible {
            Visible::Identity => (VisibleKind::Identity, None, String::new()),
            Visible::Bound { physical, stamp } => {
                (VisibleKind::Bound, Some(*stamp), physical.clone())
            }
            Visible::Created { physical, stamp } => {
                (VisibleKind::Created, Some(*stamp), physical.clone())
            }
            Visible::Dropped { stamp } => (VisibleKind::Dropped, Some(*stamp), String::new()),
        };
        Self { kind, event, physical, newest_drop, newest_event }
    }

    fn encode(&self) -> Vec<u8> {
        let kind = match self.kind {
            VisibleKind::Identity => 0u8,
            VisibleKind::Bound => 1,
            VisibleKind::Created => 2,
            VisibleKind::Dropped => 3,
        };
        let flags = u8::from(self.event.is_some())
            | (u8::from(self.newest_drop.is_some()) << 1)
            | (u8::from(self.newest_event.is_some()) << 2);
        let mut out = vec![kind, flags];
        for stamp in [self.event, self.newest_drop, self.newest_event].into_iter().flatten() {
            out.extend_from_slice(&stamp.to_key_bytes());
        }
        out.extend_from_slice(self.physical.as_bytes());
        out
    }

    /// `None` for bytes that are not a row: a derived row that does not decode is a row that is not there.
    fn decode(bytes: &[u8]) -> Option<Self> {
        let (&kind, rest) = bytes.split_first()?;
        let (&flags, mut rest) = rest.split_first()?;
        let kind = match kind {
            0 => VisibleKind::Identity,
            1 => VisibleKind::Bound,
            2 => VisibleKind::Created,
            3 => VisibleKind::Dropped,
            _ => return None,
        };
        let mut stamp = |present: bool| -> Option<Option<Stamp>> {
            if !present {
                return Some(None);
            }
            let (head, tail) = rest.split_at_checked(Stamp::KEY_LEN)?;
            rest = tail;
            Some(Some(Stamp::from_key_bytes(head.try_into().ok()?)))
        };
        let event = stamp(flags & 1 != 0)?;
        let newest_drop = stamp(flags & 2 != 0)?;
        let newest_event = stamp(flags & 4 != 0)?;
        let physical = String::from_utf8(rest.to_vec()).ok()?;
        Some(Self { kind, event, physical, newest_drop, newest_event })
    }
}

fn visible_key(db: &str, logical: &str) -> [u8; 8] {
    CollectionId::derive(db, logical).0.to_be_bytes()
}

/// The stored visibility row of `logical`, if there is one that decodes.
pub(crate) fn visible_row_read(
    txn: &redb::ReadTransaction,
    db: &str,
    logical: &str,
) -> Result<Option<VisibleRow>> {
    let table = txn.open_table(tables::REGISTER_VISIBLE)?;
    let found = table.get(visible_key(db, logical).as_slice())?;
    Ok(found.and_then(|raw| VisibleRow::decode(raw.value())))
}

/// The stamp of the newest event stored for `logical` in `REGISTER`, by one reverse range read: what a stored row is checked current against.
pub(crate) fn newest_stored_event_read(
    txn: &redb::ReadTransaction,
    db: &str,
    logical: &str,
) -> Result<Option<Stamp>> {
    #[cfg(test)]
    REGISTER_OPENED.with(|n| n.set(n.get() + 1));
    newest_event_of(&txn.open_table(tables::REGISTER)?, CollectionId::derive(db, logical))
}

/// [`newest_stored_event_read`] inside a write transaction (the pass).
pub(crate) fn newest_stored_event(
    txn: &redb::WriteTransaction,
    db: &str,
    logical: &str,
) -> Result<Option<Stamp>> {
    newest_event_of(&txn.open_table(tables::REGISTER)?, CollectionId::derive(db, logical))
}

fn newest_event_of(
    rows: &impl ReadableTable<&'static [u8], &'static [u8]>,
    id: CollectionId,
) -> Result<Option<Stamp>> {
    let lo = row_key(id, &Stamp::from_key_bytes([0; Stamp::KEY_LEN]));
    let hi = row_key(id, &Stamp::from_key_bytes([0xFF; Stamp::KEY_LEN]));
    match rows.range(lo.as_slice()..=hi.as_slice())?.next_back() {
        Some(row) => Ok(Some(crate::codec::decode_oplog_key(&row?.0.value()[8..])?)),
        None => Ok(None),
    }
}

/// Keep what was decided for `logical` (the settle pass in its own transaction, a restore from what it computes). A row that is already
/// what was decided is not written again, so a pass that decides nothing new dirties no page. **A name with no stored event has no row**:
/// a row whose `newest_event` is `None` is not written and removes any row there, so every writer obeys the rule and none can leave a
/// row for a name that has nothing to cache (a stage's creation runs the pass with no event; a restore names every nameable name).
pub(crate) fn write_visible_row(
    txn: &redb::WriteTransaction,
    db: &str,
    logical: &str,
    row: &VisibleRow,
) -> Result<()> {
    let mut table = txn.open_table(tables::REGISTER_VISIBLE)?;
    let key = visible_key(db, logical);
    if row.newest_event.is_none() {
        table.remove(key.as_slice())?;
        return Ok(());
    }
    let bytes = row.encode();
    let same = table.get(key.as_slice())?.is_some_and(|held| held.value() == bytes.as_slice());
    if !same {
        table.insert(key.as_slice(), bytes.as_slice())?;
    }
    Ok(())
}

/// Delete the visibility row of the name a collection named `physical` belongs to (the name itself, or the logical name of a stage or a
/// recreation), in the transaction that makes the collection arrive or leave: a row that may be stale is never left. A missing row is a
/// counted fallback to the computation, which is always right; the pass, where it runs, writes the row again.
pub(crate) fn forget_visible_row(
    txn: &redb::WriteTransaction,
    db: &str,
    physical: &str,
) -> Result<()> {
    let logical = kimmy_core::swap::logical_of_stage(physical)
        .or_else(|| kimmy_core::logical_of_recreation(physical))
        .unwrap_or(physical);
    txn.open_table(tables::REGISTER_VISIBLE)?.remove(visible_key(db, logical).as_slice())?;
    Ok(())
}

/// The stored visibility row of `logical`, read outside any write transaction. Test builds only.
#[cfg(test)]
pub(crate) fn visible_row_for_tests(
    engine: &crate::Engine,
    db: &str,
    logical: &str,
) -> Result<Option<VisibleRow>> {
    use redb::ReadableDatabase;
    let txn = engine.db().begin_read()?;
    visible_row_read(&txn, db, logical)
}

#[cfg(test)]
thread_local! {
    static ROWS_READ: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// How many `REGISTER` rows this thread has read through [`rows_in`], for a test of what a resolution costs.
#[cfg(test)]
pub(crate) fn rows_read_for_tests() -> usize {
    ROWS_READ.with(std::cell::Cell::get)
}

#[cfg(test)]
thread_local! {
    static REGISTER_OPENED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// How many times this thread has opened `REGISTER` to read one name's events (the newest-event probe and the timeline), for a test of what
/// a resolution costs.
#[cfg(test)]
pub(crate) fn register_opened_for_tests() -> usize {
    REGISTER_OPENED.with(std::cell::Cell::get)
}

/// Create the register's tables that exist from the open, so a read of them never meets a missing table.
pub(crate) fn open_tables(txn: &redb::WriteTransaction) -> Result<()> {
    let _ = txn.open_table(tables::REGISTER)?;
    let _ = txn.open_table(tables::REGISTER_INFO)?;
    let _ = txn.open_table(tables::REGISTER_STAGES)?;
    let _ = txn.open_table(tables::REGISTER_POST)?;
    let _ = txn.open_table(tables::REGISTER_VISIBLE)?;
    // REGISTER_NAMES and COLLECTION_BASE_OPTIONS are not created here: a table is created by its first write, never at the open, so a
    // store that has not written a row to them has the file layout it had before they existed (see `Engine::load_newest_epochs`).
    // Every reader of them meets a missing table as an empty one.
    Ok(())
}

/// The post-drop row of a logical name (ADR-272, decision 6; Q6.5-2): the definitions stamped above the name's newest logical drop, kept
/// while the name is absent. Merged by stamp (the higher wins, a tie goes to the drop), joined into the next physical that becomes visible
/// and deleted in that transaction.
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct PostRow {
    /// The indexes, each with its creation stamp.
    pub(crate) indexes: Vec<kimmy_core::IndexMeta>,
    /// The index tombstones: `(index id, stamp of the drop)`.
    pub(crate) tombstones: Vec<(u32, Stamp)>,
    /// The validator and the stamp of its latest change.
    pub(crate) validator: Option<kimmy_core::ValidatorSpec>,
    pub(crate) validator_changed: Option<Stamp>,
    /// The definition floor of the physicals the drop buried, the greatest of them: the next physical takes it
    /// ([`crate::meta::CollectionMeta::definition_floor`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) definition_floor: Option<Hlc>,
}

fn post_key(db: &str, logical: &str) -> [u8; 8] {
    CollectionId::derive(db, logical).0.to_be_bytes()
}

impl PostRow {
    /// Whether the row holds nothing: no index, no tombstone, no validator, no definition floor.
    pub(crate) fn is_empty(&self) -> bool {
        self.indexes.is_empty()
            && self.tombstones.is_empty()
            && self.validator.is_none()
            && self.validator_changed.is_none()
            && self.definition_floor.is_none()
    }

    /// Remove what is stamped at or below `floor` (a logical drop's hlc): the dropped life's.
    pub(crate) fn floor(&mut self, floor: Hlc) {
        self.indexes.retain(|i| i.created.is_some_and(|c| c.hlc > floor));
        self.tombstones.retain(|(_, s)| s.hlc > floor);
        if self.validator_changed.is_none_or(|s| s.hlc <= floor) {
            self.validator = None;
            self.validator_changed = None;
        }
    }

    /// Merge definitions into the row by stamp, carrying only what is stamped above `floor`: per index name the higher stamp wins and a tie
    /// goes to the drop; two definitions that differ go to the later creation stamp; the validator goes by its stamp. REPLACES per name and
    /// stamp and never appends, so delivering the same definition twice leaves the row as after one delivery.
    pub(crate) fn merge(
        &mut self,
        indexes: &[kimmy_core::IndexMeta],
        tombstones: &[(u32, Stamp)],
        validator: Option<(&Option<kimmy_core::ValidatorSpec>, Stamp)>,
        floor: Option<Hlc>,
    ) {
        let above = |s: &Stamp| floor.is_none_or(|f| s.hlc > f);
        let mut ids: Vec<u32> = indexes.iter().map(|i| i.id).collect();
        ids.extend(self.indexes.iter().map(|i| i.id));
        ids.extend(tombstones.iter().map(|(i, _)| *i));
        ids.extend(self.tombstones.iter().map(|(i, _)| *i));
        ids.sort_unstable();
        ids.dedup();
        let tomb =
            |tombs: &[(u32, Stamp)], id: u32| tombs.iter().find(|(i, _)| *i == id).map(|(_, s)| *s);
        let mut next_indexes = Vec::new();
        let mut next_tombs = Vec::new();
        for id in ids {
            let src_def = indexes
                .iter()
                .find(|i| i.id == id)
                .filter(|i| i.created.as_ref().is_none_or(&above));
            let dst_def = self.indexes.iter().find(|i| i.id == id);
            let drop = [tomb(tombstones, id).filter(|s| above(s)), tomb(&self.tombstones, id)]
                .into_iter()
                .flatten()
                .max();
            let winner = match (src_def, dst_def) {
                (Some(s), Some(d)) if s.differences(d).is_empty() => {
                    let mut kept = d.clone();
                    if let (Some(sc), Some(dc)) = (s.created, d.created)
                        && sc > dc
                    {
                        kept.created = Some(sc);
                    }
                    Some(kept)
                }
                (Some(s), Some(d)) => match (s.created, d.created) {
                    (Some(sc), Some(dc)) if sc > dc => Some(s.clone()),
                    _ => Some(d.clone()),
                },
                (Some(s), None) => Some(s.clone()),
                (None, Some(d)) => Some(d.clone()),
                (None, None) => None,
            };
            let ended = match (&winner, drop) {
                (Some(w), Some(d)) => w.created.is_none_or(|c| d >= c),
                (None, Some(_)) => true,
                (_, None) => false,
            };
            if let Some(d) = drop {
                next_tombs.push((id, d));
            }
            if !ended && let Some(w) = winner {
                next_indexes.push(w);
            }
        }
        self.indexes = next_indexes;
        self.tombstones = next_tombs;
        if let Some((spec, changed)) = validator
            && above(&changed)
            && self.validator_changed.is_none_or(|c| changed > c)
        {
            self.validator = spec.clone();
            self.validator_changed = Some(changed);
        }
    }
}

/// Write the post-drop row of `logical`, or delete it when it holds nothing.
pub(crate) fn write_post_row(
    txn: &redb::WriteTransaction,
    db: &str,
    logical: &str,
    row: &PostRow,
) -> Result<()> {
    let mut table = txn.open_table(tables::REGISTER_POST)?;
    if row.is_empty() {
        table.remove(post_key(db, logical).as_slice())?;
    } else {
        table.insert(post_key(db, logical).as_slice(), serde_json::to_vec(row)?.as_slice())?;
    }
    Ok(())
}

/// Delete the post-drop row of `logical`, in the transaction that joins it into the next physical.
pub(crate) fn delete_post_row(txn: &redb::WriteTransaction, db: &str, logical: &str) -> Result<()> {
    txn.open_table(tables::REGISTER_POST)?.remove(post_key(db, logical).as_slice())?;
    Ok(())
}

/// The post-drop row of `logical`, if it has one.
pub(crate) fn post_row(
    txn: &redb::WriteTransaction,
    db: &str,
    logical: &str,
) -> Result<Option<PostRow>> {
    let table = txn.open_table(tables::REGISTER_POST)?;
    match table.get(post_key(db, logical).as_slice())? {
        Some(raw) => Ok(Some(serde_json::from_slice(raw.value())?)),
        None => Ok(None),
    }
}

/// The post-drop row of `logical`, read outside any write transaction. Test builds only: the one-module guard lets nothing but this file
/// open the table, so a test reads it through here.
#[cfg(test)]
pub(crate) fn post_row_for_tests(
    engine: &crate::Engine,
    db: &str,
    logical: &str,
) -> Result<Option<PostRow>> {
    use redb::ReadableDatabase;
    let txn = engine.db().begin_read()?;
    let table = txn.open_table(tables::REGISTER_POST)?;
    match table.get(post_key(db, logical).as_slice())? {
        Some(raw) => Ok(Some(serde_json::from_slice(raw.value())?)),
        None => Ok(None),
    }
}

/// What the register keeps of a stage's creation: the creation's stamp and deadline ([`StageMeta`]) and the names of the stage's
/// collection. The names are part of the row so that a stage the register knows and this member holds no collection for can still be
/// addressed by them, and the logical name it belongs to follows from the physical.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StageRow {
    pub meta: StageMeta,
    pub db: String,
    pub physical: String,
    /// The stamp of the abandon of the stage that took effect on this member (`AbandonStage`, ADR-272 decision 9): from the stage's
    /// creator, met in position, the earliest kept. The register function reads it as the stage's withdrawal.
    pub abandoned: Option<Stamp>,
}

/// Bytes of a stage row before its names: the creation's stamp key and the deadline.
const STAGE_ROW_FIXED: usize = Stamp::KEY_LEN + HLC_ENCODED_LEN;

/// The byte between a stage row's physical name and the stamp key of the abandon that took effect here, when one did. No collection's
/// name holds it (`CoreError::validate_name` refuses it, and a stage's name is the swap's own), so the physical ends at the first one; a
/// row without it is a stage no abandon has withdrawn here, which is every row a store before the abandon holds.
const STAGE_ROW_ABANDONED: u8 = 0;

/// A stage row's physical name and abandon, from the row's bytes after its database name.
fn physical_and_abandon(rest: &[u8]) -> std::result::Result<(&[u8], Option<Stamp>), &'static str> {
    match rest.iter().position(|&byte| byte == STAGE_ROW_ABANDONED) {
        None => Ok((rest, None)),
        Some(at) => {
            let stamp: [u8; Stamp::KEY_LEN] = rest[at + 1..]
                .try_into()
                .map_err(|_| "a stage row whose abandon is of the wrong length")?;
            Ok((&rest[..at], Some(Stamp::from_key_bytes(stamp))))
        }
    }
}

/// The bytes of a stage row: the creation, the names, and the abandon that took effect here, if one did.
fn stage_row_bytes(
    db: &str,
    physical: &str,
    stage: &StageMeta,
    abandoned: Option<Stamp>,
) -> Vec<u8> {
    let mut value =
        Vec::with_capacity(STAGE_ROW_FIXED + 3 + db.len() + physical.len() + Stamp::KEY_LEN);
    value.extend_from_slice(&stage.created.to_key_bytes());
    value.extend_from_slice(&stage.info.deadline.to_bytes());
    // `db` is length-prefixed; `physical` runs to the abandon's mark or to the end
    value.extend_from_slice(&(db.len() as u16).to_be_bytes());
    value.extend_from_slice(db.as_bytes());
    value.extend_from_slice(physical.as_bytes());
    if let Some(abandoned) = abandoned {
        value.push(STAGE_ROW_ABANDONED);
        value.extend_from_slice(&abandoned.to_key_bytes());
    }
    value
}

/// Keep a stage's creation. Written in the transaction of the creation itself and never removed. Whatever rebuilds a stage's row from
/// its creation entry rebuilds the names with it: they are the entry's own `db` and `name`.
pub(crate) fn write_stage_row(
    txn: &redb::WriteTransaction,
    db: &str,
    physical: &str,
    stage: &StageMeta,
) -> Result<()> {
    let id = CollectionId::derive(db, physical);
    // a repeat of the creation keeps the abandon the row holds
    let abandoned =
        named_in(&txn.open_table(tables::REGISTER_STAGES)?, id)?.and_then(|row| row.abandoned);
    let value = stage_row_bytes(db, physical, stage, abandoned);
    txn.open_table(tables::REGISTER_STAGES)?
        .insert(id.0.to_be_bytes().as_slice(), value.as_slice())?;
    // the stage's physical and the name it belongs to are nameable from its creation on
    if let Some(logical) = kimmy_core::swap::logical_of_stage(physical) {
        note_names(txn, db, logical, physical)?;
        note_names(txn, db, logical, logical)?;
        crate::ended_marks::note_name(db, logical);
    }
    Ok(())
}

/// What the register keeps of the creation of the stage `physical`, if it ever held one.
pub(crate) fn stage_row(
    txn: &redb::WriteTransaction,
    physical: CollectionId,
) -> Result<Option<StageMeta>> {
    stage_in(&txn.open_table(tables::REGISTER_STAGES)?, physical)
}

/// [`stage_row`] with the names of the stage: the row a staging write for a stage this member holds no collection of is judged by.
pub(crate) fn stage_row_named(
    txn: &redb::WriteTransaction,
    physical: CollectionId,
) -> Result<Option<StageRow>> {
    named_in(&txn.open_table(tables::REGISTER_STAGES)?, physical)
}

/// An abandon of the stage `physical` of `db` stamped `stamp`, met in position (ADR-272, decision 9): its stage's row keeps it when it is
/// the stage creator's and the earliest met, and the name is noted for the commit's settle pass, which buries the stage unless a binding
/// of it sorts below the abandon. Answers whether the row now holds it. A stage this member never met keeps nothing: its creation is
/// of the abandon's origin and sorts below it, so in position it is met first.
pub(crate) fn note_abandon(
    txn: &redb::WriteTransaction,
    db: &str,
    physical: &str,
    stamp: Stamp,
) -> Result<bool> {
    let id = CollectionId::derive(db, physical);
    let Some(row) = named_in(&txn.open_table(tables::REGISTER_STAGES)?, id)? else {
        return Ok(false);
    };
    if row.meta.created.origin() != stamp.origin() {
        return Ok(false);
    }
    if row.abandoned.is_some_and(|held| held <= stamp) {
        return Ok(true);
    }
    let value = stage_row_bytes(&row.db, &row.physical, &row.meta, Some(stamp));
    txn.open_table(tables::REGISTER_STAGES)?
        .insert(id.0.to_be_bytes().as_slice(), value.as_slice())?;
    if let Some(logical) = kimmy_core::swap::logical_of_stage(physical) {
        crate::ended_marks::note_name(db, logical);
    }
    Ok(true)
}

/// [`stage_row_named`] in a read transaction: what the register keeps of a stage, by one point read.
pub(crate) fn stage_row_named_read(
    txn: &redb::ReadTransaction,
    physical: CollectionId,
) -> Result<Option<StageRow>> {
    named_in(&txn.open_table(tables::REGISTER_STAGES)?, physical)
}

fn named_in(
    table: &impl ReadableTable<&'static [u8], &'static [u8]>,
    physical: CollectionId,
) -> Result<Option<StageRow>> {
    let Some(meta) = stage_in(table, physical)? else { return Ok(None) };
    let raw = table.get(physical.0.to_be_bytes().as_slice())?.expect("read just above");
    let rest = &raw.value()[STAGE_ROW_FIXED..];
    let db_len = u16::from_be_bytes([rest[0], rest[1]]) as usize;
    let text = |bytes: &[u8]| {
        std::str::from_utf8(bytes)
            .map(str::to_string)
            .map_err(|_| corrupt("a stage row with a name that is not text"))
    };
    let (physical, abandoned) = physical_and_abandon(&rest[2 + db_len..]).map_err(corrupt)?;
    Ok(Some(StageRow {
        meta,
        db: text(&rest[2..2 + db_len])?,
        physical: text(physical)?,
        abandoned,
    }))
}

/// [`stage_row`] over any readable table (a write or a read transaction's).
fn stage_in(
    table: &impl ReadableTable<&'static [u8], &'static [u8]>,
    physical: CollectionId,
) -> Result<Option<StageMeta>> {
    let Some(raw) = table.get(physical.0.to_be_bytes().as_slice())? else {
        return Ok(None);
    };
    let bytes = raw.value();
    // The fixed part, the length of the database name, and the names (a database name is never empty, and neither is a physical's). A row of
    // exactly the fixed part is the form before the row named its stage: a development store of schema 12 written by an earlier build, which
    // 0.62.0 does not upgrade (the schema 12 rule for development stores), refused by name and not read as damage of unknown cause.
    if bytes.len() == STAGE_ROW_FIXED {
        return Err(StorageError::Corrupt(format!(
            "the register holds a stage row of the form before it named its stage: this store was written by a development build of storage schema 12. {}",
            crate::migrate::no_upgrade()
        )));
    }
    if bytes.len() < STAGE_ROW_FIXED + 2 {
        return Err(corrupt("a stage row of the wrong length"));
    }
    let db_len = u16::from_be_bytes([bytes[STAGE_ROW_FIXED], bytes[STAGE_ROW_FIXED + 1]]) as usize;
    if bytes.len() < STAGE_ROW_FIXED + 2 + db_len {
        return Err(corrupt("a stage row of the wrong length"));
    }
    let created: [u8; Stamp::KEY_LEN] = bytes[..Stamp::KEY_LEN].try_into().expect("checked length");
    let deadline: [u8; HLC_ENCODED_LEN] =
        bytes[Stamp::KEY_LEN..STAGE_ROW_FIXED].try_into().expect("checked length");
    Ok(Some(StageMeta {
        created: Stamp::from_key_bytes(created),
        info: kimmy_core::StageInfo { deadline: Hlc::from_bytes(deadline) },
    }))
}

/// The events of `logical` held in `table`, as a [`Timeline`]. Each stored binding is judged again by the same door; one that
/// no longer passes means the table was written around it, which is corruption.
fn timeline_of(
    txn: &redb::WriteTransaction,
    table: redb::TableDefinition<&'static [u8], &'static [u8]>,
    db: &str,
    logical: &str,
) -> Result<Timeline> {
    let held = rows_in(&txn.open_table(table)?, CollectionId::derive(db, logical))?;
    timeline_from(held, logical, |event| stage_of(txn, db, event))
}

/// The events of one name held in a register table, oldest first.
fn rows_in(
    rows: &impl ReadableTable<&'static [u8], &'static [u8]>,
    id: CollectionId,
) -> Result<Vec<(Stamp, RegisterEvent)>> {
    let lo = row_key(id, &Stamp::from_key_bytes([0; Stamp::KEY_LEN]));
    let hi = row_key(id, &Stamp::from_key_bytes([0xFF; Stamp::KEY_LEN]));
    let mut held = Vec::new();
    for row in rows.range(lo.as_slice()..=hi.as_slice())? {
        let (key, value) = row?;
        let stamp = crate::codec::decode_oplog_key(&key.value()[8..])?;
        let event = RegisterEvent::decode(value.value()).map_err(|e| corrupt(&e.to_string()))?;
        held.push((stamp, event));
    }
    #[cfg(test)]
    ROWS_READ.with(|n| n.set(n.get() + held.len()));
    Ok(held)
}

/// The timeline of `held`, each stored binding judged again by the one door with the stage `stage_for` finds for it.
fn timeline_from(
    held: Vec<(Stamp, RegisterEvent)>,
    logical: &str,
    stage_for: impl Fn(&RegisterEvent) -> Result<Option<StageMeta>>,
) -> Result<Timeline> {
    let mut timeline = Timeline::new(logical);
    for (stamp, event) in held {
        let stage = stage_for(&event)?;
        match timeline.insert(stamp, event, stage.as_ref().map(|s| (&s.created, &s.info))) {
            Put::Stored => {}
            // a store written before the single-binding-per-stage rule may hold a second binding of a stage as a row: it is history, and
            // not an event. The rows are read oldest first, so an earlier one is never displaced; a binding that is, is no event either.
            Put::History | Put::Displaced(_) => {}
            other => return Err(corrupt(&format!("a stored event is now {other:?}"))),
        }
    }
    Ok(timeline)
}

/// The register events of `logical` in effect on this member, read in a read transaction (the resolution of a name, Q6.4 item 0).
pub(crate) fn timeline_read(
    txn: &redb::ReadTransaction,
    db: &str,
    logical: &str,
) -> Result<Timeline> {
    #[cfg(test)]
    REGISTER_OPENED.with(|n| n.set(n.get() + 1));
    timeline_read_of(txn, tables::REGISTER, db, logical)
}

/// The stamp of the newest logical drop of `logical` in effect on this member (a logical drop names no physical): the boundary a
/// definition of the name must be stamped above to belong to its present life, whichever physical stands (ADR-272, decision 6, rule 4).
///
/// Read from the name's stored visibility row when it is current, that is when the newest event of the name is the one the row was decided
/// against (ADR-272; Q6.6, the resolve row), and computed from the events when it is not. The second answer says whether the row was stale
/// (the name has events and the row is missing or not current), so the caller counts it; the answer is right either way. A name with no
/// event has no drop.
pub(crate) fn newest_logical_drop_read(
    txn: &redb::ReadTransaction,
    db: &str,
    logical: &str,
) -> Result<(Option<Stamp>, bool)> {
    let Some(newest) = newest_stored_event_read(txn, db, logical)? else {
        return Ok((None, false));
    };
    if let Some(row) = visible_row_read(txn, db, logical)?
        && row.newest_event == Some(newest)
    {
        return Ok((row.newest_drop, false));
    }
    let computed = timeline_read(txn, db, logical)?
        .events()
        .iter()
        .filter(|(_, event)| event.physical().is_none())
        .map(|(stamp, _)| *stamp)
        .max();
    Ok((computed, true))
}

/// Whether a binding of the stage `physical` under `logical` is known here, in effect (the register) or parked (its information
/// table), read in a read transaction.
pub(crate) fn binding_of_stage_known_read(
    txn: &redb::ReadTransaction,
    db: &str,
    logical: &str,
    physical: &str,
    stage: &StageMeta,
) -> Result<bool> {
    for table in [tables::REGISTER, tables::REGISTER_INFO] {
        if binding_of_stage_stored_read(txn, table, db, logical, physical, stage)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether `table` (the register or its information table) holds a binding of the stage `physical` under `logical`, read in a read
/// transaction by the range of the name's rows that only a binding of this stage can fall in: from the stage's creation, which its own
/// origin cannot bind before, to its effective deadline, above which a binding is invalid and is never stored
/// ([`kimmy_core::register_state::valid_binding`]). So it reads the name's events of the stage's own hour, never its history, however
/// many replacing `$out`s the name has had.
fn binding_of_stage_stored_read(
    txn: &redb::ReadTransaction,
    table: redb::TableDefinition<&'static [u8], &'static [u8]>,
    db: &str,
    logical: &str,
    physical: &str,
    stage: &StageMeta,
) -> Result<bool> {
    let id = CollectionId::derive(db, logical);
    let deadline = stage.info.effective_deadline(&stage.created);
    let lo = row_key(id, &stage.created);
    let mut top = [0xFFu8; Stamp::KEY_LEN];
    top[..kimmy_core::HLC_ENCODED_LEN].copy_from_slice(&deadline.to_bytes());
    let hi = row_key(id, &Stamp::from_key_bytes(top));
    let rows = txn.open_table(table)?;
    for row in rows.range(lo.as_slice()..=hi.as_slice())? {
        let (_, value) = row?;
        let event = RegisterEvent::decode(value.value()).map_err(|e| corrupt(&e.to_string()))?;
        if matches!(&event, RegisterEvent::Bind { physical: held } if held == physical) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The register events of `logical` known ahead of their position, read in a read transaction.
pub(crate) fn parked_read(
    txn: &redb::ReadTransaction,
    db: &str,
    logical: &str,
) -> Result<Timeline> {
    timeline_read_of(txn, tables::REGISTER_INFO, db, logical)
}

/// Why a member serving `served` refuses writes to `logical` (decision 7), read in a read transaction: the in-effect events,
/// then those known ahead of their position, exactly as [`refusal`] judges them under the writer.
pub(crate) fn refusal_read(
    txn: &redb::ReadTransaction,
    db: &str,
    logical: &str,
    served: &str,
) -> Result<Option<Refusal>> {
    let in_effect = timeline_read(txn, db, logical)?;
    let ahead = parked_read(txn, db, logical)?;
    Ok(in_effect.refusal(&ahead, served))
}

fn timeline_read_of(
    txn: &redb::ReadTransaction,
    table: redb::TableDefinition<&'static [u8], &'static [u8]>,
    db: &str,
    logical: &str,
) -> Result<Timeline> {
    let held = rows_in(&txn.open_table(table)?, CollectionId::derive(db, logical))?;
    let stages = txn.open_table(tables::REGISTER_STAGES)?;
    timeline_from(held, logical, |event| match event {
        RegisterEvent::Bind { physical } => stage_in(&stages, CollectionId::derive(db, physical)),
        RegisterEvent::Create { .. } | RegisterEvent::LogicalDrop => Ok(None),
    })
}

fn stage_of(
    txn: &redb::WriteTransaction,
    db: &str,
    event: &RegisterEvent,
) -> Result<Option<StageMeta>> {
    match event {
        RegisterEvent::Bind { physical } => stage_row(txn, CollectionId::derive(db, physical)),
        RegisterEvent::Create { .. } | RegisterEvent::LogicalDrop => Ok(None),
    }
}

/// The register events of `logical` in effect on this member.
pub(crate) fn timeline(txn: &redb::WriteTransaction, db: &str, logical: &str) -> Result<Timeline> {
    timeline_of(txn, tables::REGISTER, db, logical)
}

/// The register events of `logical` this member knows and that are not yet in effect (ahead of their position).
pub(crate) fn parked(txn: &redb::WriteTransaction, db: &str, logical: &str) -> Result<Timeline> {
    timeline_of(txn, tables::REGISTER_INFO, db, logical)
}

/// Put an event in effect, through the one door: [`Timeline::insert`] with the stage the event names.
pub(crate) fn put(
    txn: &redb::WriteTransaction,
    db: &str,
    logical: &str,
    stamp: Stamp,
    event: RegisterEvent,
) -> Result<Put> {
    store(txn, tables::REGISTER, db, logical, stamp, event)
}

/// Record an event that arrived ahead of its position: known, not in effect. The same door, so a binding that could never
/// take effect is not parked either.
pub(crate) fn park(
    txn: &redb::WriteTransaction,
    db: &str,
    logical: &str,
    stamp: Stamp,
    event: RegisterEvent,
) -> Result<Put> {
    let in_effect = timeline(txn, db, logical)?;
    if in_effect.events().iter().any(|(held, _)| *held == stamp) {
        return Ok(Put::Duplicate);
    }
    // a binding of a stage that an earlier binding already names in effect is history, and is not parked either
    if let RegisterEvent::Bind { physical } = &event
        && in_effect.earliest_binding_of(physical).is_some_and(|earliest| earliest < stamp)
    {
        return Ok(Put::History);
    }
    store(txn, tables::REGISTER_INFO, db, logical, stamp, event)
}

fn clear_burial_drop_at_same_stamp(
    txn: &redb::WriteTransaction,
    id: CollectionId,
    stamp: &Stamp,
    event: &RegisterEvent,
) -> Result<bool> {
    if matches!(event, RegisterEvent::LogicalDrop) {
        return Ok(false);
    }
    let key = row_key(id, stamp);
    let mut table = txn.open_table(tables::REGISTER)?;
    let is_drop = match table.get(key.as_slice())? {
        Some(raw) => matches!(
            RegisterEvent::decode(raw.value()).map_err(|e| corrupt(&e.to_string()))?,
            RegisterEvent::LogicalDrop
        ),
        None => false,
    };
    if !is_drop {
        return Ok(false);
    }
    table.remove(key.as_slice())?;
    drop(table);
    crate::ended_marks::clear_drop_fact_and_register_drop_at(txn, id, stamp)?;
    Ok(true)
}

fn store(
    txn: &redb::WriteTransaction,
    table: redb::TableDefinition<&'static [u8], &'static [u8]>,
    db: &str,
    logical: &str,
    stamp: Stamp,
    event: RegisterEvent,
) -> Result<Put> {
    if let RegisterEvent::Bind { physical } = &event
        && kimmy_core::swap::logical_of_stage(physical) != Some(logical)
    {
        return Ok(Put::InvalidBinding);
    }
    let id = CollectionId::derive(db, logical);
    {
        use redb::TableHandle as _;
        if table.name() == tables::REGISTER.name() {
            let _ = clear_burial_drop_at_same_stamp(txn, id, &stamp, &event)?;
        }
    }
    let mut timeline = timeline_of(txn, table, db, logical)?;
    let stage = stage_of(txn, db, &event)?;
    let put = timeline.insert(stamp, event.clone(), stage.as_ref().map(|s| (&s.created, &s.info)));
    if put.took_effect() {
        let id = CollectionId::derive(db, logical);
        let key = row_key(id, &stamp);
        let mut rows = txn.open_table(table)?;
        // an earlier binding of a stage that a later one named takes the event from it: the later binding's row goes
        if let Put::Displaced(displaced) = put {
            rows.remove(row_key(id, &displaced).as_slice())?;
        }
        rows.insert(key.as_slice(), event.encode().as_slice())?;
        drop(rows);
        // the name's first register row of any kind, in effect or parked, names its identity and a recreation's physical
        note_event_names(txn, db, logical, &event)?;
        // what the function answers for the name may have changed: its marks are settled when the transaction commits
        crate::ended_marks::note_name(db, logical);
    }
    Ok(put)
}

/// An event ahead of its position is now covered: it leaves the information table and takes effect. `None` if no such
/// event is parked.
pub(crate) fn release(
    txn: &redb::WriteTransaction,
    db: &str,
    logical: &str,
    stamp: &Stamp,
) -> Result<Option<Put>> {
    let key = row_key(CollectionId::derive(db, logical), stamp);
    let event = {
        let mut info = txn.open_table(tables::REGISTER_INFO)?;
        let removed = info.remove(key.as_slice())?;
        let Some(raw) = removed else { return Ok(None) };
        RegisterEvent::decode(raw.value()).map_err(|e| corrupt(&e.to_string()))?
    };
    let is_a_drop = matches!(event, RegisterEvent::LogicalDrop);
    // Removing a parked row from REGISTER_INFO can change whether a stage is bound even if `store` below is a no-op,
    // so note the logical name unconditionally.
    crate::ended_marks::note_name(db, logical);
    let put = store(txn, tables::REGISTER, db, logical, *stamp, event)?;
    // A drop that was only information takes effect: over a life made after it, it buries it, and that is the loss of the decision
    if is_a_drop && put == Put::Stored {
        note_drop_burial(txn, db, logical, *stamp)?;
    }
    Ok(Some(put))
}

/// The stamps of `LogicalDrop` events currently parked in `REGISTER_INFO` for `(db, logical)`.
pub(crate) fn parked_drops_of(
    txn: &redb::WriteTransaction,
    db: &str,
    logical: &str,
) -> Result<std::collections::BTreeSet<Stamp>> {
    let id = CollectionId::derive(db, logical);
    let mut drops = std::collections::BTreeSet::new();
    for (stamp, event) in rows_in(&txn.open_table(tables::REGISTER_INFO)?, id)? {
        if matches!(event, RegisterEvent::LogicalDrop) {
            drops.insert(stamp);
        }
    }
    Ok(drops)
}

/// Whether `REGISTER_INFO` holds a parked `LogicalDrop` at `stamp` for `(db, logical)` (read-only).
pub(crate) fn has_parked_drop_read(
    txn: &redb::ReadTransaction,
    db: &str,
    logical: &str,
    stamp: &Stamp,
) -> Result<bool> {
    let key = row_key(CollectionId::derive(db, logical), stamp);
    Ok(txn.open_table(tables::REGISTER_INFO)?.get(key.as_slice())?.is_some())
}

/// Park a database drop at `stamp` in `REGISTER_INFO` for every swapped name in `db` that has a stage created at or below
/// `stamp.hlc` or already holds a register event (in effect or parked). Returns `true` if at least one swapped name parked it.
pub(crate) fn park_database_drop_in(
    txn: &redb::WriteTransaction,
    db: &str,
    stamp: Stamp,
) -> Result<bool> {
    let mut targets: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    for (known_db, logical) in identity_names(txn)? {
        if known_db != db {
            continue;
        }
        let inputs = name_inputs(txn, db, &logical)?;
        let stage_below = inputs.stages.iter().any(|s| s.meta.created.hlc <= stamp.hlc);
        if stage_below || has_events_in(txn, db, &logical)? {
            targets.insert(logical);
        }
    }
    if targets.is_empty() {
        return Ok(false);
    }
    for logical in targets {
        let _ = park(txn, db, &logical, stamp, RegisterEvent::LogicalDrop)?;
    }
    Ok(true)
}

/// Release a parked database drop at `stamp` across every swapped name in `db` that parked it in `REGISTER_INFO`, noting each
/// name so the commit's settle pass applies the database drop to all of them.
pub(crate) fn release_database_drop_in(
    txn: &redb::WriteTransaction,
    db: &str,
    stamp: &Stamp,
) -> Result<Vec<String>> {
    let mut released = Vec::new();
    let stamp_bytes = crate::codec::oplog_key(stamp);
    let mut matching_ids: Vec<CollectionId> = Vec::new();
    {
        let info = txn.open_table(tables::REGISTER_INFO)?;
        for row in info.iter()? {
            let (key, _) = row?;
            let key = key.value();
            if key.len() == 8 + stamp_bytes.len() && &key[8..] == stamp_bytes.as_slice() {
                let id = CollectionId(u64::from_be_bytes(key[..8].try_into().expect("8 bytes")));
                matching_ids.push(id);
            }
        }
    }
    for id in matching_ids {
        let Some((known_db, logical)) = identity_named_by(txn, id)? else { continue };
        if known_db != db {
            continue;
        }
        let key = row_key(id, stamp);
        if txn.open_table(tables::REGISTER_INFO)?.remove(key.as_slice())?.is_some() {
            crate::ended_marks::note_name(db, &logical);
            released.push(logical);
        }
    }
    // Always note the database drop id so any swapped name in `db` whose stage arrived while the database drop was
    // held (and therefore had no `REGISTER_INFO` row of its own) settles atomically on release.
    crate::ended_marks::note_id(kimmy_core::database_drop_id(db));
    Ok(released)
}

/// Sync the `LogicalDrop` rows in `tables::REGISTER` for `(db, logical)` with the `Drop` and `DatabaseDrop` events
/// computed by the register function (`answer.register`). Does not re-note the name (called from inside the settle pass).
/// If a newly derived drop buries a standing identity created after it, notes the life burial for the commit's counter.
pub(crate) fn sync_logical_drops_from_fold(
    txn: &redb::WriteTransaction,
    db: &str,
    logical: &str,
    register_events: &[(Stamp, kimmy_core::register_function::FoldEvent)],
) -> Result<()> {
    use kimmy_core::register_function::FoldEvent;
    let id = CollectionId::derive(db, logical);
    let wanted: std::collections::BTreeMap<Stamp, FoldEvent> = register_events
        .iter()
        .filter_map(|(stamp, event)| match event {
            FoldEvent::Drop | FoldEvent::DatabaseDrop => Some((*stamp, event.clone())),
            _ => None,
        })
        .collect();
    let held = rows_in(&txn.open_table(tables::REGISTER)?, id)?;
    let held_drops: std::collections::BTreeSet<Stamp> = held
        .iter()
        .filter(|(_, event)| matches!(event, RegisterEvent::LogicalDrop))
        .map(|(stamp, _)| *stamp)
        .collect();
    let mut added_drop: Option<Stamp> = None;
    {
        let mut table = txn.open_table(tables::REGISTER)?;
        let encoded = RegisterEvent::LogicalDrop.encode();
        for (stamp, kind) in &wanted {
            if !held_drops.contains(stamp) {
                table.insert(row_key(id, stamp).as_slice(), encoded.as_slice())?;
                if matches!(kind, FoldEvent::Drop) {
                    added_drop = Some(added_drop.map_or(*stamp, |prev| prev.max(*stamp)));
                }
            }
        }
    }
    if let Some(dropped) = added_drop {
        let standing = txn
            .open_table(tables::COLLECTIONS)?
            .get((db, logical))?
            .map(|raw| serde_json::from_slice::<crate::meta::CollectionMeta>(raw.value()))
            .transpose()?;
        if let Some(meta) = standing
            && meta.created > dropped.hlc
        {
            note_life_burial(LifeBurial {
                by: LifeBurialBy::Seed,
                asker: "stage_creation",
                db: db.to_string(),
                logical: logical.to_string(),
                dropped,
                life_created: meta.created,
            });
        }
    }
    Ok(())
}

/// Whether some event held parked, by its stamp, answers `wanted`: the one walk an apply with no window reads the parked events by
/// (ADR-148, amended). It ends at the first row that answers.
fn any_parked(txn: &redb::ReadTransaction, wanted: impl Fn(&Stamp) -> bool) -> Result<bool> {
    let info = txn.open_table(tables::REGISTER_INFO)?;
    for row in info.iter()? {
        let (key, _) = row?;
        if wanted(&crate::codec::decode_oplog_key(&key.value()[8..])?) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// What is held parked about one entry, as a release asks it.
pub(crate) struct ParkedAround {
    /// An event of the entry's origin is held parked strictly below it ([`parked_below`]).
    pub(crate) below: bool,
    /// The entry's own event is held parked.
    pub(crate) itself: bool,
}

/// [`parked_below`] and [`is_parked`] in one read under the writer, where a release asks both.
pub(crate) fn parked_around_under_writer(
    txn: &redb::WriteTransaction,
    stamp: &Stamp,
) -> Result<ParkedAround> {
    let info = txn.open_table(tables::REGISTER_INFO)?;
    let mut around = ParkedAround { below: false, itself: false };
    for row in info.iter()? {
        let (key, _) = row?;
        let held = crate::codec::decode_oplog_key(&key.value()[8..])?;
        around.below |= held.origin() == stamp.origin() && held < *stamp;
        around.itself |= held == *stamp;
    }
    Ok(around)
}

/// The oplog keys of the events held parked: the entries a release will read, which retention does not collect while the row is there
/// (`gc.rs`). A row's key is its name's id and then its stamp, and the stamp's bytes are the entry's key.
pub(crate) fn parked_oplog_keys(
    txn: &redb::ReadTransaction,
) -> Result<std::collections::HashSet<Vec<u8>>> {
    oplog_keys_of(&txn.open_table(tables::REGISTER_INFO)?)
}

/// [`parked_oplog_keys`] under the writer, for a caller that removes entries in the transaction it asks in.
pub(crate) fn parked_oplog_keys_under_writer(
    txn: &redb::WriteTransaction,
) -> Result<std::collections::HashSet<Vec<u8>>> {
    oplog_keys_of(&txn.open_table(tables::REGISTER_INFO)?)
}

fn oplog_keys_of(
    info: &impl ReadableTable<&'static [u8], &'static [u8]>,
) -> Result<std::collections::HashSet<Vec<u8>>> {
    let mut keys = std::collections::HashSet::new();
    for row in info.iter()? {
        let (key, _) = row?;
        // a key too short to hold a stamp names no entry
        if let Some(stamp) = key.value().get(8..) {
            keys.insert(stamp.to_vec());
        }
    }
    Ok(keys)
}

/// The stamps of the events of `origin` this member holds parked, in stamp order.
pub(crate) fn parked_stamps_of(
    txn: &redb::ReadTransaction,
    origin: kimmy_core::Origin,
) -> Result<Vec<Stamp>> {
    let info = txn.open_table(tables::REGISTER_INFO)?;
    let mut found = Vec::new();
    for row in info.iter()? {
        let (key, _) = row?;
        let stamp = crate::codec::decode_oplog_key(&key.value()[8..])?;
        if stamp.origin() == origin {
            found.push(stamp);
        }
    }
    found.sort_unstable();
    Ok(found)
}

/// Whether this member holds any event parked.
pub(crate) fn anything_parked(txn: &redb::ReadTransaction) -> Result<bool> {
    any_parked(txn, |_| true)
}

/// Whether this member holds parked an event of `stamp`'s origin `(node, epoch)` stamped strictly below it: the entry stamped
/// `stamp` stands behind that event (ADR-148, amended). Strictly: a parked event's own entry does not stand behind itself.
pub(crate) fn parked_below(txn: &redb::ReadTransaction, stamp: &Stamp) -> Result<bool> {
    any_parked(txn, |held| held.origin() == stamp.origin() && held < stamp)
}

/// Whether the event stamped `stamp` is itself held parked.
pub(crate) fn is_parked(txn: &redb::ReadTransaction, stamp: &Stamp) -> Result<bool> {
    any_parked(txn, |held| held == stamp)
}

/// The stamps of the information rows (events known ahead of their position) that are among `stamps`.
fn parked_among(txn: &redb::WriteTransaction, stamps: &[Stamp]) -> Result<Vec<Stamp>> {
    let info = txn.open_table(tables::REGISTER_INFO)?;
    let mut found = Vec::new();
    for row in info.iter()? {
        let (key, _) = row?;
        let stamp = crate::codec::decode_oplog_key(&key.value()[8..])?;
        if stamps.contains(&stamp) {
            found.push(stamp);
        }
    }
    Ok(found)
}

/// Marks of held entries were just released at `released` (a grant covered them): every binding among them that was only
/// information takes effect now, in the same transaction (build item (a)). The table holds only the events ahead of their
/// position, so with none parked this reads one empty table. Returns the `(db, logical)` of each that took effect, for the caller
/// to settle (the bound-out burial, Q6.4 item 1).
pub(crate) fn release_covered(
    txn: &redb::WriteTransaction,
    released: &[Stamp],
) -> Result<Vec<(String, String, Stamp)>> {
    if released.is_empty() {
        return Ok(Vec::new());
    }
    let waiting = parked_among(txn, released)?;
    let mut took_effect = Vec::new();
    for stamp in &waiting {
        let key = crate::codec::oplog_key(stamp);
        let entry = {
            let oplog = txn.open_table(tables::OPLOG)?;
            let Some(raw) = oplog.get(key.as_slice())? else {
                return Err(corrupt(
                    "an event known ahead of its position whose entry is not held",
                ));
            };
            crate::codec::decode_oplog_entry(key.as_slice(), raw.value())?
        };
        let Some(body) = &entry.body else {
            return Err(corrupt("a register entry without a body"));
        };
        let Some((db, logical)) = event_target(&entry.kind, body)? else {
            return Err(corrupt(
                "an event known ahead of its position whose entry is no register event",
            ));
        };
        if entry.kind == kimmy_core::OpKind::DropCollection
            && logical == kimmy_core::DATABASE_DROP_NAME
        {
            for name in release_database_drop_in(txn, &db, stamp)? {
                took_effect.push((db.clone(), name, *stamp));
            }
        } else if release(txn, &db, &logical, stamp)?.is_some_and(|put| put.took_effect()) {
            took_effect.push((db, logical, *stamp));
        }
    }
    Ok(took_effect)
}

/// Build item (a), FIX-4: once the mark of the entry at `stamp` is released, no register event of that stamp is still only
/// information. A release that raised the coverage and left the event parked would serve a window the member does not act on.
pub(crate) fn check_released_took_effect(
    txn: &redb::WriteTransaction,
    stamp: &Stamp,
) -> Result<()> {
    if parked_among(txn, std::slice::from_ref(stamp))?.is_empty() {
        Ok(())
    } else {
        Err(corrupt("a released register event is still only information"))
    }
}

/// Why a member serving `served` refuses writes to `logical` (decision 7): an event in effect supersedes it or, failing
/// that, one known ahead of its position would.
pub(crate) fn refusal(
    txn: &redb::WriteTransaction,
    db: &str,
    logical: &str,
    served: &str,
) -> Result<Option<Refusal>> {
    let in_effect = timeline(txn, db, logical)?;
    let ahead = parked(txn, db, logical)?;
    Ok(in_effect.refusal(&ahead, served))
}

/// The name a register entry is addressed to: a binding's `(db, logical)`, a drop's, or the logical name a recreation's physical
/// was made from. `None` for a creation that is not a recreate (an ordinary creation is no register event).
pub(crate) fn event_target(
    kind: &kimmy_core::OpKind,
    body: &[u8],
) -> Result<Option<(String, String)>> {
    match kind {
        kimmy_core::OpKind::BindCollection => {
            let bind: kimmy_core::CollectionBind = bson::deserialize_from_slice(body)?;
            Ok(Some((bind.db, bind.name)))
        }
        kimmy_core::OpKind::DropCollection => {
            let target: kimmy_core::CollectionRef = bson::deserialize_from_slice(body)?;
            Ok(Some((target.db, target.name)))
        }
        kimmy_core::OpKind::CreateCollection => {
            // a recreate: the creation of a physical named by its own event, addressed to the logical name it was made from
            let target: kimmy_core::CollectionCreate = bson::deserialize_from_slice(body)?;
            Ok(kimmy_core::logical_of_recreation(&target.name)
                .map(|logical| (target.db.clone(), logical.to_string())))
        }
        other => Err(corrupt(&format!("a {other:?} entry is not a register event"))),
    }
}

/// The route by which the register buried a standing life (ADR-272, decision 6), the slot of its label in
/// [`crate::LIFE_BURIAL_LABELS`]: a held drop turned logical by a stage created below it, or a replicated drop that took effect as a
/// logical drop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LifeBurialBy {
    Seed = 0,
    Drop = 1,
}

/// A standing life the register buried (ADR-272, decision 6): the route, the drop it was buried by, and the life.
pub(crate) struct LifeBurial {
    pub(crate) by: LifeBurialBy,
    /// Who asked for the drop that buried it, for the warning: the seed's asker (a stage's creation, a binding), or `drop` for a logical
    /// drop taking effect. An ordinary `$out` replacement reads as the first; the loss of a life made without knowing of one, as either.
    pub(crate) asker: &'static str,
    pub(crate) db: String,
    pub(crate) logical: String,
    /// The drop's stamp: the tombstone the seed put in the register, or the replicated drop that took effect.
    pub(crate) dropped: Stamp,
    /// When the life that stood was created.
    pub(crate) life_created: Hlc,
}

thread_local! {
    /// The standing lives the register has buried in this thread's open transaction, until the transaction commits (and counts them) or ends
    /// (and forgets them). The seed and the register's door are functions of the register, which holds no engine, so what they buried is
    /// noted here and the transaction that commits is the one that counts it, as it counts the swaps its passes saw.
    static LIFE_BURIALS: std::cell::RefCell<Vec<LifeBurial>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Note a standing life the register buried, for the commit of the transaction that buried it.
fn note_life_burial(burial: LifeBurial) {
    LIFE_BURIALS.with(|noted| noted.borrow_mut().push(burial));
}

/// A replicated drop took effect as a logical drop at `dropped` (ADR-272, decision 6): if a life of the name stands that was made AFTER
/// it, the drop is about to bury it, and that is the loss the decision names. Noted for the commit, with no write. A life made before the
/// drop is the drop's to end as any drop ends it, and is no loss of this kind; a name with no life standing has none to bury. A newer event of
/// the name that the pass finds above the drop buries the life all the same.
pub(crate) fn note_drop_burial(
    txn: &redb::WriteTransaction,
    db: &str,
    logical: &str,
    dropped: Stamp,
) -> Result<()> {
    let standing = match txn.open_table(tables::COLLECTIONS)?.get((db, logical))? {
        Some(raw) => serde_json::from_slice::<crate::meta::CollectionMeta>(raw.value())?,
        None => return Ok(()),
    };
    if standing.created > dropped.hlc {
        note_life_burial(LifeBurial {
            by: LifeBurialBy::Drop,
            asker: "drop",
            db: db.to_string(),
            logical: logical.to_string(),
            dropped,
            life_created: standing.created,
        });
    }
    Ok(())
}

/// What the register buried in this thread's transaction, taken by its commit. Nothing else takes them.
pub(crate) fn take_life_burials() -> Vec<LifeBurial> {
    LIFE_BURIALS.with(|noted| std::mem::take(&mut *noted.borrow_mut()))
}

/// Forget what a transaction that did not commit noted: every writer begins with none.
pub(crate) fn forget_life_burials() {
    LIFE_BURIALS.with(|noted| noted.borrow_mut().clear());
}

/// Whether the register owns the collection id `id`: a stage row is kept under it (a stage this member has the creation of, whether or
/// not it still holds the collection), or register rows are kept under it (the identity of a name this member has events of, in effect
/// or ahead of their position). By id and never by name, because a register row does not carry its name. A stage this member has no
/// creation row for is not recognised by id; the snapshot's stage rows cover it.
pub(crate) fn owns_id(txn: &redb::ReadTransaction, id: CollectionId) -> Result<bool> {
    if txn.open_table(tables::REGISTER_STAGES)?.get(id.0.to_be_bytes().as_slice())?.is_some() {
        return Ok(true);
    }
    let events = rows_in(&txn.open_table(tables::REGISTER)?, id)?;
    let parked = rows_in(&txn.open_table(tables::REGISTER_INFO)?, id)?;
    Ok(!(events.is_empty() && parked.is_empty()))
}

/// [`owns_id`] in a write transaction: a reader that runs inside a writer's transaction asks the same question of the same rows.
pub(crate) fn owns_id_in_write(txn: &redb::WriteTransaction, id: CollectionId) -> Result<bool> {
    if txn.open_table(tables::REGISTER_STAGES)?.get(id.0.to_be_bytes().as_slice())?.is_some() {
        return Ok(true);
    }
    let events = rows_in(&txn.open_table(tables::REGISTER)?, id)?;
    let parked = rows_in(&txn.open_table(tables::REGISTER_INFO)?, id)?;
    Ok(!(events.is_empty() && parked.is_empty()))
}

/// The collection ids the register owns (identities, stages, and recreations — never vector shadows; see
/// `no_shadow_id_is_a_register_identity_or_a_stage`): the id of every stage row, the identity's id of every name that has a
/// row in REGISTER, and the id of each recreation a `Create` event names.
pub(crate) fn owned_ids(
    txn: &redb::ReadTransaction,
) -> Result<std::collections::HashSet<CollectionId>> {
    collect_owned_ids(txn, false, false)
}

/// [`owned_ids`], also including the vector shadow id of every owned physical: the sender-side filter for whole-database
/// page `dropped_collections` (never includes parked-only `REGISTER_INFO` events).
pub(crate) fn owned_ids_with_shadows(
    txn: &redb::ReadTransaction,
) -> Result<std::collections::HashSet<CollectionId>> {
    collect_owned_ids(txn, false, true)
}

/// [`owned_ids_with_shadows`], also including events parked ahead of their position (`REGISTER_INFO`) and their vector
/// shadows: the receiver-side deferral set for carried burials (`defers_a_carried_burial_the_register_owns`), computed once
/// per page.
pub(crate) fn deferred_owned_ids(
    txn: &redb::ReadTransaction,
) -> Result<std::collections::HashSet<CollectionId>> {
    collect_owned_ids(txn, true, true)
}

fn collect_owned_ids(
    txn: &redb::ReadTransaction,
    include_parked: bool,
    include_shadows: bool,
) -> Result<std::collections::HashSet<CollectionId>> {
    let mut owned = std::collections::HashSet::new();
    let mut names_by_id: std::collections::HashMap<CollectionId, (String, String)> =
        Default::default();
    let insert_physical = |owned: &mut std::collections::HashSet<CollectionId>,
                           db: &str,
                           physical: &str| {
        owned.insert(CollectionId::derive(db, physical));
        if include_shadows && !kimmy_core::vector_meta::is_shadow(physical) {
            owned.insert(CollectionId::derive(db, &kimmy_core::vector_meta::shadow_name(physical)));
        }
    };
    let stages = txn.open_table(tables::REGISTER_STAGES)?;
    for row in stages.iter()? {
        let (key, _) = row?;
        let key: [u8; 8] =
            key.value().try_into().map_err(|_| corrupt("a stage row key is not eight bytes"))?;
        let id = CollectionId(u64::from_be_bytes(key));
        owned.insert(id);
        if let Some(named) = named_in(&stages, id)? {
            insert_physical(&mut owned, &named.db, &named.physical);
            if let Some(logical) = kimmy_core::swap::logical_of_stage(&named.physical) {
                names_by_id.insert(
                    CollectionId::derive(&named.db, logical),
                    (named.db.clone(), logical.to_string()),
                );
            }
        }
    }
    let names_table = match txn.open_table(tables::REGISTER_NAMES) {
        Ok(table) => Some(table),
        Err(redb::TableError::TableDoesNotExist(_)) => None,
        Err(e) => return Err(e.into()),
    };
    let mut visit_events =
        |table: &redb::ReadOnlyTable<&'static [u8], &'static [u8]>| -> Result<()> {
            for row in table.iter()? {
                let (key, value) = row?;
                let key = key.value();
                if key.len() != ROW_KEY_LEN {
                    return Err(corrupt("a register row key is the wrong length"));
                }
                let logical_id =
                    CollectionId(u64::from_be_bytes(key[..8].try_into().expect("8 bytes")));
                owned.insert(logical_id);
                let named = if let Some(pair) = names_by_id.get(&logical_id) {
                    Some(pair.clone())
                } else if let Some(names) = &names_table {
                    let key_bytes = logical_id.0.to_be_bytes();
                    match names.get(key_bytes.as_slice())? {
                        Some(raw) => match names_of(&key_bytes, raw.value()) {
                            Ok((db, logical, _)) => {
                                names_by_id.insert(logical_id, (db.clone(), logical.clone()));
                                Some((db, logical))
                            }
                            Err(_) => None,
                        },
                        None => None,
                    }
                } else {
                    None
                };
                if let Some((db, logical)) = &named {
                    insert_physical(&mut owned, db, logical);
                }
                let event =
                    RegisterEvent::decode(value.value()).map_err(|e| corrupt(&e.to_string()))?;
                if let RegisterEvent::Create { physical } = event
                    && let Some((db, _)) = &named
                {
                    insert_physical(&mut owned, db, &physical);
                }
            }
            Ok(())
        };
    visit_events(&txn.open_table(tables::REGISTER)?)?;
    if include_parked {
        visit_events(&txn.open_table(tables::REGISTER_INFO)?)?;
    }
    Ok(owned)
}

/// What a snapshot's register carry did: the names it touched, and whether it wrote
/// anything at all. A page this member already holds writes nothing, and the page's transaction
/// then commits nothing.
pub(crate) struct CarryApplied {
    pub(crate) names: Vec<CarriedName>,
    pub(crate) wrote: bool,
}

/// An event of a carry, held to the grant: its stamp, the decoded event, and the raw row it came in (key and value).
type CarriedEvent<'a> = (Stamp, RegisterEvent, &'a [u8], &'a [u8]);

/// What a snapshot's register carry did for one name it could name: the names, and the stamps of the events it put in
/// effect, which the settle pass is told.
pub(crate) struct CarriedName {
    pub(crate) db: String,
    pub(crate) logical: String,
    pub(crate) stored: Vec<Stamp>,
}

/// The names and the key of a stage row as a page carries it: the same shape check a restore makes, so a damaged carry is refused by name.
pub(crate) fn stage_row_names(
    key: &[u8],
    value: &[u8],
) -> std::result::Result<(String, String), &'static str> {
    if key.len() != 8 || value.len() < STAGE_ROW_FIXED + 2 {
        return Err("a stage row of the wrong shape");
    }
    let db_len = u16::from_be_bytes([value[STAGE_ROW_FIXED], value[STAGE_ROW_FIXED + 1]]) as usize;
    if value.len() < STAGE_ROW_FIXED + 2 + db_len {
        return Err("a stage row of the wrong shape");
    }
    let text = |bytes: &[u8]| {
        std::str::from_utf8(bytes)
            .map(str::to_string)
            .map_err(|_| "a stage row with a name that is not text")
    };
    let db = text(&value[STAGE_ROW_FIXED + 2..STAGE_ROW_FIXED + 2 + db_len])?;
    let physical = text(physical_and_abandon(&value[STAGE_ROW_FIXED + 2 + db_len..])?.0)?;
    if CollectionId::derive(&db, &physical).0.to_be_bytes().as_slice() != key {
        return Err("a stage row whose names derive another key than its own");
    }
    Ok((db, physical))
}

/// Decode a stage row's full metadata and names as a page carries it.
pub(crate) fn stage_row_meta(
    key: &[u8],
    value: &[u8],
) -> std::result::Result<StageRow, &'static str> {
    let (db, physical) = stage_row_names(key, value)?;
    let db_len = u16::from_be_bytes([value[STAGE_ROW_FIXED], value[STAGE_ROW_FIXED + 1]]) as usize;
    let abandoned = physical_and_abandon(&value[STAGE_ROW_FIXED + 2 + db_len..])?.1;
    let created: [u8; Stamp::KEY_LEN] = value[..Stamp::KEY_LEN].try_into().expect("checked length");
    let deadline: [u8; HLC_ENCODED_LEN] =
        value[Stamp::KEY_LEN..STAGE_ROW_FIXED].try_into().expect("checked length");
    Ok(StageRow {
        meta: StageMeta {
            created: Stamp::from_key_bytes(created),
            info: kimmy_core::StageInfo { deadline: Hlc::from_bytes(deadline) },
        },
        db,
        physical,
        abandoned,
    })
}

/// On a scoped snapshot request for `id`, classify whether the sender's register owns `id`:
/// a stage physical (from `REGISTER_STAGES` or a standing stage), a recreation physical (from
/// `REGISTER_NAMES` / `REGISTER` / `REGISTER_INFO` or a standing recreation), or a swapped
/// identity (`REGISTER` / `REGISTER_INFO` / `ENDED_MARKS.by_register`). Returns `None` for
/// ordinary never-swapped collections.
pub(crate) fn scoped_register_answer(
    txn: &redb::ReadTransaction,
    id: CollectionId,
    standing: Option<&crate::meta::CollectionMeta>,
) -> Result<Option<crate::snapshot::ScopedRegisterAnswer>> {
    use crate::snapshot::ScopedRegisterAnswer;
    // 1. Stage physical in REGISTER_STAGES (never parked).
    if let Ok(stages) = txn.open_table(tables::REGISTER_STAGES)
        && let Some(meta) = stage_in(&stages, id)?
    {
        return Ok(Some(ScopedRegisterAnswer::Physical {
            created: meta.created,
            parked: false,
            recreation_logical: None,
        }));
    }
    // 2. Standing stage collection (defence in case the stage row is absent).
    if let Some(meta) = standing
        && let Some(stage) = meta.stage
    {
        return Ok(Some(ScopedRegisterAnswer::Physical {
            created: stage.created,
            parked: false,
            recreation_logical: None,
        }));
    }
    // 3. Recreation physical named in REGISTER_NAMES or standing in COLLECTIONS.
    let recreation_lookup =
        |db: &str, logical: &str, physical: &str| -> Result<Option<ScopedRegisterAnswer>> {
            let logical_id = CollectionId::derive(db, logical);
            if let Ok(table) = txn.open_table(tables::REGISTER) {
                for (stamp, event) in rows_in(&table, logical_id)? {
                    if matches!(&event, RegisterEvent::Create { physical: p } if p == physical) {
                        return Ok(Some(ScopedRegisterAnswer::Physical {
                            created: stamp,
                            parked: false,
                            recreation_logical: Some(logical_id),
                        }));
                    }
                }
            }
            if let Ok(table) = txn.open_table(tables::REGISTER_INFO) {
                for (stamp, event) in rows_in(&table, logical_id)? {
                    if matches!(&event, RegisterEvent::Create { physical: p } if p == physical) {
                        return Ok(Some(ScopedRegisterAnswer::Physical {
                            created: stamp,
                            parked: true,
                            recreation_logical: Some(logical_id),
                        }));
                    }
                }
            }
            Ok(None)
        };
    if let Ok(names) = txn.open_table(tables::REGISTER_NAMES) {
        let key = id.0.to_be_bytes();
        if let Some(raw) = names.get(key.as_slice())?
            && let Ok((db, logical, physical)) = names_of(&key, raw.value())
            && kimmy_core::logical_of_recreation(&physical).is_some()
            && let Some(answer) = recreation_lookup(&db, &logical, &physical)?
        {
            return Ok(Some(answer));
        }
    }
    if let Some(meta) = standing
        && let Some(logical) = kimmy_core::logical_of_recreation(&meta.name)
    {
        if let Some(answer) = recreation_lookup(&meta.db, logical, &meta.name)? {
            return Ok(Some(answer));
        }
        let logical_id = CollectionId::derive(&meta.db, logical);
        let created = kimmy_core::recreation_stamp(&meta.name).unwrap_or_else(|| {
            Stamp::new(
                meta.created,
                kimmy_core::NodeId::from_bytes([0u8; 16]),
                kimmy_core::Epoch::ZERO,
            )
        });
        return Ok(Some(ScopedRegisterAnswer::Physical {
            created,
            parked: false,
            recreation_logical: Some(logical_id),
        }));
    }
    // 4. Swapped identity: has events in REGISTER or REGISTER_INFO, or a by_register mark.
    if owns_id(txn, id)? || crate::ended_marks::register_mark_present(txn, id)? {
        return Ok(Some(ScopedRegisterAnswer::Identity));
    }
    Ok(None)
}

/// For each stage id in `not_alive`, find the newest `REGISTER` event stamp of its logical name
/// so the receiver can still detect a stage buried by an event above page 1's grant after the
/// carry walk has moved on.
pub(crate) fn not_alive_stage_newest_events(
    txn: &redb::ReadTransaction,
    not_alive: &[Vec<u8>],
) -> Result<Vec<(CollectionId, Stamp)>> {
    let stages = txn.open_table(tables::REGISTER_STAGES)?;
    let register = txn.open_table(tables::REGISTER)?;
    let mut logicals: std::collections::BTreeSet<CollectionId> = Default::default();
    for raw in not_alive {
        let Ok(bytes) = <[u8; 8]>::try_from(raw.as_slice()) else { continue };
        let id = CollectionId(u64::from_be_bytes(bytes));
        if let Some(named) = named_in(&stages, id)?
            && let Some(logical) = kimmy_core::swap::logical_of_stage(&named.physical)
        {
            logicals.insert(CollectionId::derive(&named.db, logical));
        }
    }
    let mut out = Vec::new();
    for logical_id in logicals {
        if let Some((newest, _)) = rows_in(&register, logical_id)?.last() {
            out.push((logical_id, *newest));
        }
    }
    Ok(out)
}

// -- The names table and the base options (ADR-272) -----------------------------------------------------------------------------

/// The value of a names row: the database, the logical name and the physical, the first two length-prefixed.
fn names_value(db: &str, logical: &str, physical: &str) -> Vec<u8> {
    let mut value = Vec::with_capacity(4 + db.len() + logical.len() + physical.len());
    value.extend_from_slice(&(db.len() as u16).to_be_bytes());
    value.extend_from_slice(db.as_bytes());
    value.extend_from_slice(&(logical.len() as u16).to_be_bytes());
    value.extend_from_slice(logical.as_bytes());
    value.extend_from_slice(physical.as_bytes());
    value
}

/// Look up `(db, logical, physical)` for `id` in `REGISTER_NAMES` inside a read transaction.
/// Returns `Ok(None)` if the table does not exist or no row is stored for `id`. A table that
/// cannot be opened, or a row that cannot be decoded, is an error: a damaged names row is not
/// the absence of one.
pub(crate) fn names_for_id_read(
    txn: &redb::ReadTransaction,
    id: CollectionId,
) -> Result<Option<(String, String, String)>> {
    let names = match txn.open_table(tables::REGISTER_NAMES) {
        Ok(names) => names,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let key = id.0.to_be_bytes();
    let Some(raw) = names.get(key.as_slice())? else {
        return Ok(None);
    };
    names_of(&key, raw.value()).map(Some).map_err(corrupt)
}

/// The database, logical name and physical a names row holds, or why the row is damaged: of the wrong shape, a name that is not text, or
/// names that derive another key than the row's own.
pub(crate) fn names_of(
    key: &[u8],
    value: &[u8],
) -> std::result::Result<(String, String, String), &'static str> {
    let shape = "a names row of the wrong shape";
    let text = |bytes: &[u8]| {
        std::str::from_utf8(bytes)
            .map(str::to_string)
            .map_err(|_| "a names row with a name that is not text")
    };
    if key.len() != 8 || value.len() < 2 {
        return Err(shape);
    }
    let db_len = u16::from_be_bytes([value[0], value[1]]) as usize;
    let logical_at = 2 + db_len;
    if value.len() < logical_at + 2 {
        return Err(shape);
    }
    let logical_len = u16::from_be_bytes([value[logical_at], value[logical_at + 1]]) as usize;
    let physical_at = logical_at + 2 + logical_len;
    if value.len() < physical_at {
        return Err(shape);
    }
    let db = text(&value[2..logical_at])?;
    let logical = text(&value[logical_at + 2..physical_at])?;
    let physical = text(&value[physical_at..])?;
    if CollectionId::derive(&db, &physical).0.to_be_bytes().as_slice() != key {
        return Err("a names row whose names derive another key than its own");
    }
    // the physical is the identity itself, or a stage or a recreation of the logical name: a row wrong only in its logical name would name
    // the events of another name, and nothing else refuses it (a row under an id no other row holds is simply inserted)
    let of_it = kimmy_core::swap::logical_of_stage(&physical)
        .or_else(|| kimmy_core::swap::logical_of_recreation(&physical));
    if physical != logical && of_it != Some(logical.as_str()) {
        return Err("a names row whose logical name is not its physical's");
    }
    Ok((db, logical, physical))
}

/// Keep the names of `physical`, a physical of the name `logical` in `db` (the identity's physical is the logical name itself). The row is
/// a function of its names, so one already held is left as it is, and one held under the same id for other names (a hash collision) is
/// corrupt. Returns whether a row was written.
pub(crate) fn note_names(
    txn: &redb::WriteTransaction,
    db: &str,
    logical: &str,
    physical: &str,
) -> Result<bool> {
    let key = CollectionId::derive(db, physical).0.to_be_bytes();
    let value = names_value(db, logical, physical);
    let mut table = txn.open_table(tables::REGISTER_NAMES)?;
    let held = table.get(key.as_slice())?.map(|raw| raw.value().to_vec());
    match held {
        None => {
            table.insert(key.as_slice(), value.as_slice())?;
            Ok(true)
        }
        Some(held) if held == value => Ok(false),
        Some(_) => Err(corrupt("a names row is held under an id that other names derive")),
    }
}

/// The names a register event brings: its logical name's identity, and for a recreation the new physical it names.
fn note_event_names(
    txn: &redb::WriteTransaction,
    db: &str,
    logical: &str,
    event: &RegisterEvent,
) -> Result<()> {
    note_names(txn, db, logical, logical)?;
    if let RegisterEvent::Create { physical } = event {
        note_names(txn, db, logical, physical)?;
    }
    Ok(())
}

/// The base options a creation fixes for a collection, with the database and name of the creation entry: what a later fact that names the
/// collection by id needs to make it again when it is gone. `at` is the creation's own `Hlc`, which orders two creations of one
/// name together with the policy's text ([`crate::meta::CollectionMeta::policy_key`]).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct BaseOptions {
    pub(crate) db: String,
    pub(crate) name: String,
    pub(crate) at: Hlc,
    pub(crate) merge_policy: kimmy_core::MergePolicy,
    pub(crate) join_retention_ms: Option<u64>,
    pub(crate) loss_limits: Option<kimmy_core::LossLimits>,
    pub(crate) stage: Option<kimmy_core::StageInfo>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) append_only: bool,
}

impl BaseOptions {
    /// The `Hlc` a collection's row carries: the creation's own, and for a vector shadow a CONSTANT, `Hlc::ZERO`. A shadow has no facts of
    /// its own (it follows its parent's configuration), and whichever member makes it, by its own configuration, by the shadow's creation
    /// entry, by a configuration entry or by a page, the options are the same: with a constant here every member holds the byte-identical
    /// row by any route, and a peer's row never rises above the owner's.
    fn row_at(name: &str, at: Hlc) -> Hlc {
        if kimmy_core::vector_meta::is_shadow(name) { Hlc::ZERO } else { at }
    }

    /// What a creation fixed, read from the collection it made.
    pub(crate) fn of_meta(meta: &crate::meta::CollectionMeta) -> Self {
        BaseOptions {
            db: meta.db.clone(),
            name: meta.name.clone(),
            at: Self::row_at(&meta.name, meta.merge_policy_at.unwrap_or(meta.created)),
            merge_policy: meta.merge_policy,
            join_retention_ms: meta.join_retention_ms,
            loss_limits: meta.loss_limits,
            stage: meta.stage.map(|kept| kept.info),
            append_only: kimmy_core::append_only_fixed_for(meta.append_only, &meta.name),
        }
    }

    /// Whether the row is of the normal form: exactly what [`Self::of_creation`] makes of its own fields (the policy forced for a shadow and a
    /// system name, `R` and `K` kept for a `field` collection only, a shadow's `at` the constant zero). No creation route writes any other
    /// shape, so a row that is not of it comes from a member whose own check was bypassed: held, it would rise over the honest row
    /// (`options_rise` orders by `(at, policy text)`) and be served on to every joiner for good (PF4).
    pub(crate) fn is_of_normal_form(&self) -> bool {
        let normal = Self::of_creation(
            &self.db,
            &self.name,
            self.at,
            self.merge_policy,
            self.join_retention_ms,
            self.loss_limits,
            self.stage,
            self.append_only,
        );
        *self == normal
    }

    /// Warn when what a creation ASKED for is not what [`Self::of_creation`] keeps: a shadow and a system name are `document` collections
    /// (and never append-only) whatever is asked, and `R` and `K` belong to a `field` collection only. Called at the route tops that call `of_creation` (the entries
    /// route and the page route), with what the creation's body asked. It reads the body alone, so every member says the same, and it
    /// counts nothing and changes no state.
    pub(crate) fn warn_if_asked_options_are_not_kept(
        &self,
        route: &str,
        asked_policy: kimmy_core::MergePolicy,
        asked_join_retention_ms: Option<u64>,
        asked_loss_limits: Option<kimmy_core::LossLimits>,
        asked_append_only: bool,
    ) {
        if asked_policy != self.merge_policy
            || asked_join_retention_ms != self.join_retention_ms
            || asked_loss_limits != self.loss_limits
            || asked_append_only != self.append_only
        {
            tracing::warn!(
                route,
                db = %self.db,
                collection = %self.name,
                asked_policy = %asked_policy,
                asked_join_retention_ms = ?asked_join_retention_ms,
                asked_loss_limits = ?asked_loss_limits,
                asked_append_only,
                kept_policy = %self.merge_policy,
                kept_append_only = self.append_only,
                "a creation asks for options its options row does not keep (a shadow or a system name is a non-append-only document collection, and R and K belong to a field \
                 collection only); the kept ones stand"
            );
        }
    }

    /// What a creation names that never became a collection here (judged history, or one that found the collection standing): the same
    /// options [`Self::of_meta`] reads from the collection a creation makes, with `R` and `K` kept only for a `field` collection.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn of_creation(
        db: &str,
        name: &str,
        at: Hlc,
        policy: kimmy_core::MergePolicy,
        join_retention_ms: Option<u64>,
        loss_limits: Option<kimmy_core::LossLimits>,
        stage: Option<kimmy_core::StageInfo>,
        append_only: bool,
    ) -> Self {
        let policy = policy.fixed_for(name);
        let field = policy == kimmy_core::MergePolicy::Field;
        let append_only = kimmy_core::append_only_fixed_for(append_only, name);
        BaseOptions {
            db: db.to_string(),
            name: name.to_string(),
            at: Self::row_at(name, at),
            merge_policy: policy,
            join_retention_ms: join_retention_ms.filter(|_| field),
            loss_limits: loss_limits.filter(|_| field),
            stage,
            append_only,
        }
    }
}

/// Whether `new` takes the place of `held` in the options table: the later creation by `(Hlc, policy text)`, and when those are equal and
/// the rest differs (`R`, `K` or the stage), the greater encoding of the whole row. A total order, so the outcome does not depend on
/// the order the creations were seen in. **The encoding is JSON, so numbers compare as TEXT** (an `R` of 9 is greater than one of 10).
/// That is deliberate: every member compares the same bytes, and the order only has to be total and the same everywhere, not numeric.
/// It must not be "fixed" to a numeric comparison.
fn options_rise(
    held: &BaseOptions,
    held_bytes: &[u8],
    new: &BaseOptions,
    new_bytes: &[u8],
) -> bool {
    let held_key = (held.at, held.merge_policy.as_str());
    let new_key = (new.at, new.merge_policy.as_str());
    new_key > held_key || (new_key == held_key && new_bytes > held_bytes)
}

/// Keep the base options of a creation seen on any route, applied or judged history, when they rise ([`options_rise`]). The row's key is
/// the collection's id and derives from the names it holds. Returns whether a row was written.
pub(crate) fn note_base_options(
    txn: &redb::WriteTransaction,
    options: &BaseOptions,
) -> Result<bool> {
    let key = CollectionId::derive(&options.db, &options.name).0.to_be_bytes();
    let value = serde_json::to_vec(options)?;
    let mut table = txn.open_table(tables::COLLECTION_BASE_OPTIONS)?;
    let held = table.get(key.as_slice())?.map(|raw| raw.value().to_vec());
    if let Some(held) = held {
        let held_options: BaseOptions = serde_json::from_slice(&held)?;
        if !options_rise(&held_options, &held, options, &value) {
            return Ok(false);
        }
    }
    table.insert(key.as_slice(), value.as_slice())?;
    Ok(true)
}

/// The options row of `id`, read in a read transaction: `None` when the table or the row is absent (the table is created by its first write).
pub(crate) fn base_options_of(
    txn: &redb::ReadTransaction,
    id: CollectionId,
) -> Result<Option<BaseOptions>> {
    let key = id.0.to_be_bytes();
    let held = match txn.open_table(tables::COLLECTION_BASE_OPTIONS) {
        Ok(table) => table.get(key.as_slice())?.map(|raw| raw.value().to_vec()),
        Err(redb::TableError::TableDoesNotExist(_)) => None,
        Err(e) => return Err(e.into()),
    };
    match held {
        Some(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
        None => Ok(None),
    }
}

/// The options row of `id` as the writer `txn` sees it (the remake reads it under the writer, after a carry's merge wrote it in the
/// same transaction): `None` when the row is absent.
pub(crate) fn base_options_in(
    txn: &redb::WriteTransaction,
    id: CollectionId,
) -> Result<Option<BaseOptions>> {
    let key = id.0.to_be_bytes();
    let held = {
        let table = txn.open_table(tables::COLLECTION_BASE_OPTIONS)?;
        table.get(key.as_slice())?.map(|raw| raw.value().to_vec())
    };
    match held {
        Some(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
        None => Ok(None),
    }
}

/// Whether a pull has left a stored progress record on this member, which a pull leaves from its first page that wrote anything until its completion
/// (or its forgetting) removes it. The collector of the options rows and swap register compaction leave every row alone while one exists (insurance:
/// the pulls in flight of this process are registered in memory, and the pass reads that too, `Engine::pulls_in_flight`).
fn a_pull_is_in_flight(
    progress: &impl ReadableTable<&'static [u8], &'static [u8]>,
) -> Result<bool> {
    Ok(progress.iter()?.next().is_some())
}

/// Whether `SNAPSHOT_PROGRESS` currently records an inbound pull in flight (read transaction).
pub(crate) fn a_pull_is_in_flight_read(txn: &redb::ReadTransaction) -> Result<bool> {
    match txn.open_table(tables::SNAPSHOT_PROGRESS) {
        Ok(table) => a_pull_is_in_flight(&table),
        Err(redb::TableError::TableDoesNotExist(_)) => Ok(false),
        Err(e) => Err(e.into()),
    }
}

/// Whether `SNAPSHOT_PROGRESS` currently records an inbound pull in flight (write transaction),
/// without creating the table if absent.
pub(crate) fn a_pull_is_in_flight_write(txn: &redb::WriteTransaction) -> Result<bool> {
    use redb::TableHandle as _;
    let name = tables::SNAPSHOT_PROGRESS.name();
    if !txn.list_tables()?.any(|held| held.name() == name) {
        return Ok(false);
    }
    a_pull_is_in_flight(&txn.open_table(tables::SNAPSHOT_PROGRESS)?)
}

/// Whether anything still holds an options row: a collection stands under its id (by name: the key derives from the names the row
/// holds), a tombstone of the collection's own or of its database is held (the id is covered: a remake from the row, a fetch's answer and the
/// restore's clauses all read it), the id has a NAMES row, or the id is a `field` physical still recorded in `OUT_LATE_FROM` (whose
/// `loss_limits` are needed to judge post-compaction late writes).
fn an_options_row_is_held(
    txn: &impl crate::ended_marks::EndedReads,
    key: &[u8],
    row: &BaseOptions,
    collections: &impl ReadableTable<(&'static str, &'static str), &'static [u8]>,
    names_row_held: bool,
    late_from_held: bool,
) -> Result<bool> {
    if collections.get((row.db.as_str(), row.name.as_str()))?.is_some() {
        return Ok(true);
    }
    let Ok(own) = <[u8; 8]>::try_from(key) else { return Ok(true) };
    if crate::ended_marks::ended_at(txn, CollectionId(u64::from_be_bytes(own)))?.is_some() {
        return Ok(true);
    }
    if crate::ended_marks::ended_at(txn, kimmy_core::database_drop_id(&row.db))?.is_some() {
        return Ok(true);
    }
    if row.merge_policy == kimmy_core::MergePolicy::Field && late_from_held {
        return Ok(true);
    }
    Ok(names_row_held)
}

/// The options rows nothing holds, as (key, value) pairs the writer re-checks: none while a pull is in flight, and a row is listed only when no
/// collection stands under its id, neither its own tombstone nor its database's is held, the id has no names row, and (for a `field`
/// physical) no `OUT_LATE_FROM` row needs its loss limits. Read in a read transaction: a pass with nothing to collect takes no writer.
/// A row that does not decode is kept.
pub(crate) fn options_rows_nothing_holds(
    txn: &redb::ReadTransaction,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    if a_pull_is_in_flight_read(txn)? {
        return Ok(Vec::new());
    }
    let options = match txn.open_table(tables::COLLECTION_BASE_OPTIONS) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
        Err(e) => return Err(e.into()),
    };
    let names = match txn.open_table(tables::REGISTER_NAMES) {
        Ok(table) => Some(table),
        Err(redb::TableError::TableDoesNotExist(_)) => None,
        Err(e) => return Err(e.into()),
    };
    let collections = txn.open_table(tables::COLLECTIONS)?;
    let mut free = Vec::new();
    for row in options.iter()? {
        let (key, value) = row?;
        let Ok(parsed) = serde_json::from_slice::<BaseOptions>(value.value()) else { continue };
        let names_row_held = match &names {
            Some(names) => names.get(key.value())?.is_some(),
            None => false,
        };
        let late_from_held = <[u8; 8]>::try_from(key.value())
            .ok()
            .map(|b| crate::out_loss::has_late_from_read(txn, CollectionId(u64::from_be_bytes(b))))
            .transpose()?
            .unwrap_or(false);
        if !an_options_row_is_held(
            txn,
            key.value(),
            &parsed,
            &collections,
            names_row_held,
            late_from_held,
        )? {
            free.push((key.value().to_vec(), value.value().to_vec()));
        }
    }
    Ok(free)
}

/// Remove the options rows a scan found, each re-checked under the writer: the row is still the one the scan saw, no pull is in flight, and nothing
/// holds it (a creation, a drop or a pull since the scan keeps it). Returns how many went. Names rows are never collected here.
pub(crate) fn remove_options_rows(
    txn: &redb::WriteTransaction,
    seen: &[(Vec<u8>, Vec<u8>)],
) -> Result<usize> {
    if a_pull_is_in_flight_write(txn)? {
        return Ok(0);
    }
    let collections = txn.open_table(tables::COLLECTIONS)?;
    let names =
        if names_table_exists(txn)? { Some(txn.open_table(tables::REGISTER_NAMES)?) } else { None };
    let mut options = txn.open_table(tables::COLLECTION_BASE_OPTIONS)?;
    let mut removed = 0usize;
    for (key, value) in seen {
        let unchanged =
            options.get(key.as_slice())?.is_some_and(|held| held.value() == value.as_slice());
        if !unchanged {
            continue;
        }
        let Ok(parsed) = serde_json::from_slice::<BaseOptions>(value) else { continue };
        let names_row_held = match &names {
            Some(names) => names.get(key.as_slice())?.is_some(),
            None => false,
        };
        let late_from_held = <[u8; 8]>::try_from(key.as_slice())
            .ok()
            .map(|b| crate::out_loss::has_late_from_write(txn, CollectionId(u64::from_be_bytes(b))))
            .transpose()?
            .unwrap_or(false);
        if an_options_row_is_held(txn, key, &parsed, &collections, names_row_held, late_from_held)?
        {
            continue;
        }
        if options.remove(key.as_slice())?.is_some() {
            removed += 1;
        }
    }
    Ok(removed)
}

/// Test only: lower the `at` of the options row of `id` to `at`, to make a world whose row agrees with a creation the test dates by hand (the row
/// rises and never falls, so a fixture that moves a collection's `created` below a drop by hand leaves a row above it that no route would make).
#[cfg(test)]
pub(crate) fn lower_the_options_row_for_test(engine: &crate::Engine, id: CollectionId, at: Hlc) {
    let txn = engine.begin_write(crate::WriterHolder::Ddl).unwrap();
    {
        let mut table = txn.open_table(tables::COLLECTION_BASE_OPTIONS).unwrap();
        let key = id.0.to_be_bytes();
        let held = table.get(key.as_slice()).unwrap().map(|raw| raw.value().to_vec());
        let mut row: BaseOptions =
            serde_json::from_slice(&held.expect("the collection has an options row")).unwrap();
        row.at = at;
        table.insert(key.as_slice(), serde_json::to_vec(&row).unwrap().as_slice()).unwrap();
    }
    txn.commit().unwrap();
}

/// Whether [`note_base_options`] would write `options`: read in a read transaction, so a creation judged history, which holds no
/// transaction of its own, takes the writer only when its options rise.
pub(crate) fn base_options_would_rise(
    txn: &redb::ReadTransaction,
    options: &BaseOptions,
) -> Result<bool> {
    let key = CollectionId::derive(&options.db, &options.name).0.to_be_bytes();
    let value = serde_json::to_vec(options)?;
    let held = match txn.open_table(tables::COLLECTION_BASE_OPTIONS) {
        Ok(table) => table.get(key.as_slice())?.map(|raw| raw.value().to_vec()),
        Err(redb::TableError::TableDoesNotExist(_)) => None,
        Err(e) => return Err(e.into()),
    };
    match held {
        None => Ok(true),
        Some(held) => {
            let held_options: BaseOptions = serde_json::from_slice(&held)?;
            Ok(options_rise(&held_options, &held, options, &value))
        }
    }
}

/// A row of the carry, judged: what it names.
pub(crate) enum CarriedRowKind {
    Stage {
        row: StageRow,
        raw_key: Vec<u8>,
        raw_value: Vec<u8>,
    },
    Event {
        logical_id: CollectionId,
        stamp: Stamp,
        event: RegisterEvent,
        parked: bool,
        raw_key: Vec<u8>,
        raw_value: Vec<u8>,
    },
    DropFact(crate::ended_marks::DropFact),
    RegisterDrop {
        id: CollectionId,
        stamp: Stamp,
        kind: u8,
    },
    Names {
        db: String,
        logical: String,
        physical: String,
    },
    Options(BaseOptions),
    /// A swap's loss record the sender holds waiting for its physical's burial (`OUT_LOSS_PENDING`) or in effect (`OUT_LOSS_RECORDS`),
    /// merged at the grant when the grant covers its entry, by where its physical stands on the receiver.
    OutLoss(Box<crate::out_loss::Record>),
    /// A write to a physical the sender holds as history, which this member judges and keeps at the grant when it has buried the physical.
    Version(Box<OplogEntry>),
}

/// Judge one row of the carry as its table's own door would: `table` is the snapshot's wire tag, and the key must derive from the names the
/// value holds. A row that does not is a damaged page, and is judged here before anything of it is held.
pub(crate) fn judge_carried_row(table: u8, key: &[u8], value: &[u8]) -> Result<CarriedRowKind> {
    match table {
        crate::snapshot::CARRY_REGISTER_STAGES => {
            let row = stage_row_meta(key, value).map_err(corrupt)?;
            Ok(CarriedRowKind::Stage { row, raw_key: key.to_vec(), raw_value: value.to_vec() })
        }
        crate::snapshot::CARRY_REGISTER_EVENTS | crate::snapshot::CARRY_REGISTER_PARKED => {
            if key.len() != ROW_KEY_LEN {
                return Err(corrupt("a carried register row key of the wrong length"));
            }
            let logical_id =
                CollectionId(u64::from_be_bytes(key[..8].try_into().expect("8 bytes")));
            let stamp = crate::codec::decode_oplog_key(&key[8..])?;
            let event = RegisterEvent::decode(value).map_err(|e| corrupt(&e.to_string()))?;
            Ok(CarriedRowKind::Event {
                logical_id,
                stamp,
                event,
                parked: table == crate::snapshot::CARRY_REGISTER_PARKED,
                raw_key: key.to_vec(),
                raw_value: value.to_vec(),
            })
        }
        crate::snapshot::CARRY_DROP_FACTS => {
            Ok(CarriedRowKind::DropFact(crate::ended_marks::judge_carried_drop_fact(key, value)?))
        }
        crate::snapshot::CARRY_REGISTER_DROPS => {
            let (id, stamp, kind) = crate::ended_marks::judge_carried_register_drop(key, value)?;
            Ok(CarriedRowKind::RegisterDrop { id, stamp, kind })
        }
        crate::snapshot::CARRY_NAMES => {
            let (db, logical, physical) = names_of(key, value).map_err(corrupt)?;
            Ok(CarriedRowKind::Names { db, logical, physical })
        }
        crate::snapshot::CARRY_OPTIONS => {
            let options: BaseOptions = serde_json::from_slice(value)
                .map_err(|_| corrupt("a carried options row that does not decode"))?;
            if CollectionId::derive(&options.db, &options.name).0.to_be_bytes().as_slice() != key {
                return Err(corrupt("a carried options row whose names derive another key"));
            }
            if !options.is_of_normal_form() {
                return Err(corrupt(
                    "a carried options row that is not of the normal form of its own fields",
                ));
            }
            Ok(CarriedRowKind::Options(options))
        }
        crate::snapshot::CARRY_OUT_LOSS_PENDING => {
            Ok(CarriedRowKind::OutLoss(Box::new(crate::out_loss::judge_pending_row(key, value)?)))
        }
        crate::snapshot::CARRY_OUT_LOSS_RECORDS => {
            Ok(CarriedRowKind::OutLoss(Box::new(crate::out_loss::judge_row(key, value)?)))
        }
        crate::snapshot::CARRY_OUT_RETAINED => {
            Ok(CarriedRowKind::Version(Box::new(crate::out_retained::judge_row(key, value)?)))
        }
        crate::snapshot::CARRY_OUT_KEPT_ENTRY => Ok(CarriedRowKind::Version(Box::new(
            crate::out_retained::judge_kept_entry(key, value)?,
        ))),
        _ => Err(corrupt("a carried row of a table the carry does not name")),
    }
}

/// Merge a judged names/options row of the carry into its table: a names row is kept if absent (it is a function of its names), an options row rises by
/// the rule that orders them. Returns whether a row was written.
pub(crate) fn merge_carried_row(
    txn: &redb::WriteTransaction,
    row: &CarriedRowKind,
) -> Result<bool> {
    match row {
        CarriedRowKind::Names { db, logical, physical } => note_names(txn, db, logical, physical),
        CarriedRowKind::Options(options) => note_base_options(txn, options),
        _ => Ok(false),
    }
}

/// The carried tables, opened ONCE for the rows of a page, to ask of each whether holding it would change its table. A
/// table that is not there yet holds nothing, and is not opened (opening a table in a write transaction creates it, and a table is created
/// by its first row).
pub(crate) struct CarryTables<'txn> {
    txn: &'txn redb::WriteTransaction,
    stages: Option<redb::Table<'txn, &'static [u8], &'static [u8]>>,
    register: Option<redb::Table<'txn, &'static [u8], &'static [u8]>>,
    names: Option<redb::Table<'txn, &'static [u8], &'static [u8]>>,
    options: Option<redb::Table<'txn, &'static [u8], &'static [u8]>>,
}

impl<'txn> CarryTables<'txn> {
    pub(crate) fn open(txn: &'txn redb::WriteTransaction) -> Result<Self> {
        use redb::TableHandle as _;
        let held: Vec<String> = txn.list_tables()?.map(|table| table.name().to_string()).collect();
        let open = |definition: redb::TableDefinition<'static, &'static [u8], &'static [u8]>| {
            if held.iter().any(|name| name == definition.name()) {
                Ok::<_, StorageError>(Some(txn.open_table(definition)?))
            } else {
                Ok(None)
            }
        };
        Ok(CarryTables {
            txn,
            stages: open(tables::REGISTER_STAGES)?,
            register: open(tables::REGISTER)?,
            names: open(tables::REGISTER_NAMES)?,
            options: open(tables::COLLECTION_BASE_OPTIONS)?,
        })
    }

    /// Whether holding a judged row of the carry would change its table. A names row whose id is held with other names is damage, refused where it arrives and not at the merge of the last page.
    pub(crate) fn is_news(&self, row: &CarriedRowKind) -> Result<bool> {
        match row {
            CarriedRowKind::Stage { raw_key, .. } => {
                let Some(table) = &self.stages else { return Ok(true) };
                Ok(table.get(raw_key.as_slice())?.is_none())
            }
            CarriedRowKind::Event { parked: true, .. } => {
                // Sender-parked facts are always staged/noted so the pull's per-page hook sees them.
                Ok(true)
            }
            CarriedRowKind::Event { parked: false, raw_key, raw_value, .. } => {
                let Some(table) = &self.register else { return Ok(true) };
                Ok(table
                    .get(raw_key.as_slice())?
                    .is_none_or(|held| held.value() != raw_value.as_slice()))
            }
            CarriedRowKind::DropFact(fact) => crate::ended_marks::drop_fact_is_news(self.txn, fact),
            CarriedRowKind::RegisterDrop { id, stamp, kind } => {
                crate::ended_marks::register_drop_is_news(self.txn, *id, stamp, *kind)
            }
            CarriedRowKind::Names { db, logical, physical } => {
                let Some(table) = &self.names else { return Ok(true) };
                let key = CollectionId::derive(db, physical).0.to_be_bytes();
                let value = names_value(db, logical, physical);
                let held = table.get(key.as_slice())?.map(|raw| raw.value().to_vec());
                match held {
                    None => Ok(true),
                    Some(held) if held == value => Ok(false),
                    Some(_) => Err(corrupt("a names row is held under an id other names derive")),
                }
            }
            // a record this member holds in effect or waiting for its physical's burial is not entered again
            CarriedRowKind::OutLoss(record) => {
                Ok(!crate::out_loss::holds(self.txn, &record.key, record.loss.physical)?)
            }
            // a version is judged at the grant, when this member knows whether it has buried the physical
            CarriedRowKind::Version(_) => Ok(true),
            CarriedRowKind::Options(options) => {
                let Some(table) = &self.options else { return Ok(true) };
                let key = CollectionId::derive(&options.db, &options.name).0.to_be_bytes();
                let value = serde_json::to_vec(options)?;
                let held = table.get(key.as_slice())?.map(|raw| raw.value().to_vec());
                match held {
                    None => Ok(true),
                    Some(held) => {
                        let held_options: BaseOptions = serde_json::from_slice(&held)?;
                        Ok(options_rise(&held_options, &held, options, &value))
                    }
                }
            }
        }
    }
}

/// The rows of the carry that belong to one collection id: its names row and its options row, as the tables store them (wire tag, key,
/// value). A scoped snapshot carries them on its first page; a table that is not there holds none.
pub(crate) fn rows_of(txn: &redb::ReadTransaction, id: CollectionId) -> Result<Vec<WireRow>> {
    let key = id.0.to_be_bytes();
    let mut rows = Vec::new();
    for (tag, definition) in [
        (crate::snapshot::CARRY_NAMES, tables::REGISTER_NAMES),
        (crate::snapshot::CARRY_OPTIONS, tables::COLLECTION_BASE_OPTIONS),
    ] {
        let table = match txn.open_table(definition) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => continue,
            Err(e) => return Err(e.into()),
        };
        if let Some(held) = table.get(key.as_slice())? {
            rows.push((tag, key.to_vec(), held.value().to_vec()));
        }
    }
    Ok(rows)
}

/// The names rows a register unit's events need on the page that carries it: the identity's row of each distinct id the events are
/// keyed by, and, for a recreation's `Create`, the row of the recreation's physical too (the database from the identity's row). As the
/// table stores them (wire tag, key, value), in the transaction the events were read in.
pub(crate) fn names_rows_of_events<'a>(
    txn: &redb::ReadTransaction,
    events: impl IntoIterator<Item = (&'a [u8], &'a [u8])>,
) -> Result<Vec<WireRow>> {
    let mut rows = Vec::new();
    let mut seen: std::collections::BTreeSet<u64> = Default::default();
    let mut databases: std::collections::BTreeMap<u64, Option<String>> = Default::default();
    for (key, value) in events {
        if key.len() < 8 {
            continue;
        }
        let id = u64::from_be_bytes(key[..8].try_into().expect("8 bytes"));
        if let std::collections::btree_map::Entry::Vacant(slot) = databases.entry(id) {
            let row = names_row_of(txn, id)?;
            let db = row
                .as_ref()
                .and_then(|(_, key, value)| names_of(key, value).ok())
                .map(|(db, _, _)| db);
            if let Some(row) = row
                && seen.insert(id)
            {
                rows.push(row);
            }
            slot.insert(db);
        }
        if let Ok(RegisterEvent::Create { physical }) = RegisterEvent::decode(value)
            && let Some(Some(db)) = databases.get(&id)
        {
            let physical_id = CollectionId::derive(db, &physical).0;
            if seen.insert(physical_id)
                && let Some(row) = names_row_of(txn, physical_id)?
            {
                rows.push(row);
            }
        }
    }
    Ok(rows)
}

/// The names row held under `id`, as the table stores it (wire tag, key, value), if there is one.
fn names_row_of(txn: &redb::ReadTransaction, id: u64) -> Result<Option<WireRow>> {
    let table = match txn.open_table(tables::REGISTER_NAMES) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let key = id.to_be_bytes();
    Ok(table
        .get(key.as_slice())?
        .map(|held| (crate::snapshot::CARRY_NAMES, key.to_vec(), held.value().to_vec())))
}

/// The database and the name of the collection the rows of a scoped carry are of: the options row names both, and a names row names the
/// database and the collection's own physical. A row that does not judge names nothing. `None` when the rows name no collection.
pub(crate) fn database_and_name_of<'a>(
    rows: impl IntoIterator<Item = (u8, &'a [u8], &'a [u8])>,
) -> Option<(String, String)> {
    let mut named = None;
    for (tag, key, value) in rows {
        match judge_carried_row(tag, key, value) {
            Ok(CarriedRowKind::Options(options)) => return Some((options.db, options.name)),
            Ok(CarriedRowKind::Names { db, physical, .. }) => {
                named = named.or(Some((db, physical)));
            }
            _ => {}
        }
    }
    named
}

/// The length of the longest key of the carry but a swap's loss record's: a register or drop-fact row key (`id || stamp`). The page
/// reserves room for a cursor of this length; a loss record's longer key is charged the difference on each of its rows
/// ([`carry_rows`]).
pub(crate) const CARRY_KEY_LEN: usize = ROW_KEY_LEN;

/// One row of the carry as a table stores it: the wire tag, the key and the value.
pub(crate) type WireRow = (u8, Vec<u8>, Vec<u8>);

/// What [`carry_rows`] returns: the rows (wire tag, key, value), the bytes they used, and where the next page resumes.
pub(crate) type CarryRows = (Vec<(u8, Vec<u8>, Vec<u8>)>, usize, Option<(u8, Vec<u8>)>);

/// The rows of the carry a page holds, in the order of the carry: register stages, register events,
/// parked register events, drop facts, register drop rows, then the names table and base options,
/// then a swap's loss records waiting and in effect, each in key order, strictly after the row `after` names and
/// within `room` bytes.
pub(crate) fn carry_rows(
    txn: &redb::ReadTransaction,
    after: Option<(u8, &[u8])>,
    room: usize,
) -> Result<CarryRows> {
    use std::ops::Bound;
    let mut rows: Vec<(u8, Vec<u8>, Vec<u8>)> = Vec::new();
    let mut used = 0usize;
    type RawBytesTable = redb::TableDefinition<'static, &'static [u8], &'static [u8]>;
    let table_order: [(u8, Option<RawBytesTable>); 11] = [
        (crate::snapshot::CARRY_REGISTER_STAGES, Some(tables::REGISTER_STAGES)),
        (crate::snapshot::CARRY_REGISTER_EVENTS, Some(tables::REGISTER)),
        (crate::snapshot::CARRY_REGISTER_PARKED, Some(tables::REGISTER_INFO)),
        (crate::snapshot::CARRY_DROP_FACTS, None),
        (crate::snapshot::CARRY_REGISTER_DROPS, None),
        (crate::snapshot::CARRY_NAMES, Some(tables::REGISTER_NAMES)),
        (crate::snapshot::CARRY_OPTIONS, Some(tables::COLLECTION_BASE_OPTIONS)),
        (crate::snapshot::CARRY_OUT_LOSS_PENDING, Some(tables::OUT_LOSS_PENDING)),
        (crate::snapshot::CARRY_OUT_LOSS_RECORDS, Some(tables::OUT_LOSS_RECORDS)),
        (crate::snapshot::CARRY_OUT_RETAINED, Some(tables::OUT_RETAINED_VERSIONS)),
        (crate::snapshot::CARRY_OUT_KEPT_ENTRY, None),
    ];
    for (tag, definition) in table_order {
        let from: Option<&[u8]> = match after {
            Some((held, _)) if held > tag => continue,
            Some((held, key)) if held == tag && !key.is_empty() => Some(key),
            _ => None,
        };
        let Some(definition) = definition else {
            let last = if tag == crate::snapshot::CARRY_OUT_KEPT_ENTRY {
                let longer_cursor = crate::snapshot::cursor_reserve(crate::codec::STAMP_LEN, 0)
                    .saturating_sub(crate::snapshot::cursor_reserve(CARRY_KEY_LEN, 0));
                crate::out_retained::carry_kept_entries(
                    txn,
                    from,
                    room,
                    &mut rows,
                    &mut used,
                    longer_cursor,
                )?
            } else {
                crate::ended_marks::carry_table_rows(txn, tag, from, room, &mut rows, &mut used)?
            };
            if let Some(last) = last {
                return Ok((rows, used, Some(last)));
            }
            continue;
        };
        let table = match txn.open_table(definition) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => continue,
            Err(e) => return Err(e.into()),
        };
        // a cursor that cuts the carry at a loss record names its longer key: the room the page reserved for a cursor is short of it by this
        let longer_key = match tag {
            crate::snapshot::CARRY_OUT_LOSS_PENDING => crate::out_loss::PENDING_KEY_LEN,
            crate::snapshot::CARRY_OUT_LOSS_RECORDS => crate::out_loss::RECORD_KEY_LEN,
            crate::snapshot::CARRY_OUT_RETAINED => crate::out_retained::RETAINED_KEY_LEN,
            _ => CARRY_KEY_LEN,
        };
        let longer_cursor = crate::snapshot::cursor_reserve(longer_key, 0)
            .saturating_sub(crate::snapshot::cursor_reserve(CARRY_KEY_LEN, 0));
        let start = from.map_or(Bound::Unbounded, Bound::Excluded);
        for row in table.range((start, Bound::Unbounded))? {
            let (key, value) = row?;
            let cost = key.value().len() + value.value().len() + crate::snapshot::CARRIED_ROW_FRAME;
            if !rows.is_empty() && used + cost + longer_cursor > room {
                let last = rows.last().map(|(tag, key, _)| (*tag, key.clone()));
                return Ok((rows, used, last));
            }
            used += cost;
            rows.push((tag, key.value().to_vec(), value.value().to_vec()));
        }
    }
    Ok((rows, used, None))
}

/// The ids of the stage rows this member holds whose collection is NOT alive here (a stage it doomed or buried, or never held): what a
/// whole-database snapshot's last page lists (ADR-272, decision 9). Read in the same read transaction as the carry's tables, so
/// that a stage buried between two reads is not listed with its row and flagged alive.
pub(crate) fn not_alive_stage_ids(txn: &redb::ReadTransaction) -> Result<Vec<Vec<u8>>> {
    let stages = txn.open_table(tables::REGISTER_STAGES)?;
    let collections = txn.open_table(tables::COLLECTIONS)?;
    let mut out = Vec::new();
    for row in stages.iter()? {
        let (key, value) = row?;
        let (db, physical) = stage_row_names(key.value(), value.value()).map_err(corrupt)?;
        if collections.get((db.as_str(), physical.as_str()))?.is_none() {
            out.push(key.value().to_vec());
        }
    }
    Ok(out)
}

/// Name the ids in `unnamed` (the ids of logical names, which a register event is keyed by) from the names table: a row held under the id
/// whose physical is the logical name itself names the identity. An id with no such row stays unnamed. The table is looked for before it is
/// opened, since opening a table in a write transaction creates it.
fn name_from_names_table(
    txn: &redb::WriteTransaction,
    unnamed: &std::collections::BTreeSet<u64>,
    names: &mut std::collections::BTreeMap<u64, (String, String)>,
) -> Result<()> {
    use redb::TableHandle as _;
    let held = tables::REGISTER_NAMES.name();
    if !txn.list_tables()?.any(|table| table.name() == held) {
        return Ok(());
    }
    let table = txn.open_table(tables::REGISTER_NAMES)?;
    for id in unnamed {
        let key = id.to_be_bytes();
        let Some(raw) = table.get(key.as_slice())? else { continue };
        let (db, logical, physical) = names_of(key.as_slice(), raw.value()).map_err(corrupt)?;
        if logical == physical {
            names.insert(*id, (db, logical));
        }
    }
    Ok(())
}

/// Name the ids in `unnamed` that a collection this member holds belongs to: a hidden collection (a stage, a recreation), whose logical
/// name is the part of its physical name before the mark, or the collection itself, which IS the name (the identity of a swapped name that
/// a stale member still holds). The id derives from the database and the name (a register row does not carry its name).
fn name_from_held_collections(
    txn: &redb::WriteTransaction,
    unnamed: &std::collections::BTreeSet<u64>,
    names: &mut std::collections::BTreeMap<u64, (String, String)>,
) -> Result<()> {
    let collections = txn.open_table(tables::COLLECTIONS)?;
    for row in collections.iter()? {
        let (key, _) = row?;
        let (db, physical) = key.value();
        // the collection IS the name: the identity of a swapped name, which a stale member still holds
        let plain = CollectionId::derive(db, physical).0;
        if unnamed.contains(&plain) {
            names.insert(plain, (db.to_string(), physical.to_string()));
        }
        let Some(logical) = kimmy_core::swap::logical_of_stage(physical)
            .or_else(|| kimmy_core::logical_of_recreation(physical))
        else {
            continue;
        };
        let id = CollectionId::derive(db, logical).0;
        if unnamed.contains(&id) {
            names.insert(id, (db.to_string(), logical.to_string()));
        }
    }
    Ok(())
}

/// Staged register rows collected from the paged carry and the last page's register carry,
/// ready to be validated and applied in bounded chunks.
pub(crate) struct StagedRegisterWork {
    pub(crate) stages: Vec<(Vec<u8>, Vec<u8>)>,
    pub(crate) events: Vec<(Vec<u8>, Vec<u8>)>,
    pub(crate) drop_facts: Vec<crate::ended_marks::DropFact>,
    pub(crate) register_drops: Vec<(CollectionId, Stamp, u8)>,
    pub(crate) posts: Vec<(Vec<u8>, Vec<u8>)>,
    /// The swap's loss records the pull carried, merged in the grant's transaction once its register work is settled.
    pub(crate) out_loss: Vec<crate::out_loss::Record>,
    /// The writes to buried physicals the pull carried, judged and kept at the grant after the records.
    pub(crate) versions: Vec<OplogEntry>,
}

/// Apply one chunk of carried stage rows (held to `granted`), recording names and returning
/// `(wrote, fresh_logical_ids, names)`.
pub(crate) fn apply_carried_stages_in(
    txn: &redb::WriteTransaction,
    stage_rows: &[(Vec<u8>, Vec<u8>)],
    granted: &kimmy_core::VersionVector,
    fresh: &mut std::collections::BTreeSet<u64>,
    names: &mut std::collections::BTreeMap<u64, (String, String)>,
) -> Result<bool> {
    let damaged = |what: &str| {
        StorageError::Corrupt(format!("a snapshot page's register is damaged: {what}"))
    };
    let mut wrote = false;
    let mut stages = txn.open_table(tables::REGISTER_STAGES)?;
    for (key, value) in stage_rows {
        let parsed = stage_row_meta(key, value).map_err(damaged)?;
        // C3: a stage row is held to the grant as an event is.
        if parsed.meta.created.hlc > granted.get(parsed.meta.created.origin()) {
            continue;
        }
        let held = stages.get(key.as_slice())?.map(|raw| raw.value().to_vec());
        // an abandon is held to the grant as the row is; of the carried abandon and the one held here, the earliest is kept
        let carried = parsed.abandoned.filter(|at| at.hlc <= granted.get(at.origin()));
        match &held {
            None => {
                let value = stage_row_bytes(&parsed.db, &parsed.physical, &parsed.meta, carried);
                stages.insert(key.as_slice(), value.as_slice())?;
                wrote = true;
            }
            Some(raw) => {
                let mine = stage_row_meta(key, raw).map_err(damaged)?;
                let earliest = [mine.abandoned, carried].into_iter().flatten().min();
                if earliest != mine.abandoned {
                    let value = stage_row_bytes(&mine.db, &mine.physical, &mine.meta, earliest);
                    stages.insert(key.as_slice(), value.as_slice())?;
                    wrote = true;
                }
            }
        }
        if let Some(logical) = kimmy_core::swap::logical_of_stage(&parsed.physical) {
            let id = CollectionId::derive(&parsed.db, logical).0;
            if held.is_none() {
                fresh.insert(id);
            }
            wrote |= note_names(txn, &parsed.db, logical, &parsed.physical)?;
            wrote |= note_names(txn, &parsed.db, logical, logical)?;
            crate::ended_marks::note_name(&parsed.db, logical);
            names.insert(id, (parsed.db, logical.to_string()));
        }
    }
    Ok(wrote)
}

/// Apply one chunk of carried drop facts and register drop rows (held to `granted`).
pub(crate) fn apply_carried_drops_in(
    txn: &redb::WriteTransaction,
    drop_facts: &[crate::ended_marks::DropFact],
    register_drops: &[(CollectionId, Stamp, u8)],
    granted: &kimmy_core::VersionVector,
) -> Result<bool> {
    let mut wrote = false;
    for fact in drop_facts {
        if fact.stamp.hlc > granted.get(fact.stamp.origin()) {
            continue;
        }
        wrote |= crate::ended_marks::record_carried_drop_fact_in(txn, fact)?;
    }
    for (id, stamp, kind) in register_drops {
        if stamp.hlc > granted.get(stamp.origin()) {
            continue;
        }
        wrote |= crate::ended_marks::record_carried_register_drop_in(txn, *id, stamp, *kind)?;
    }
    Ok(wrote)
}

/// Apply one chunk of carried register event rows (held to `granted`), returning the touched
/// logical names to settle in this transaction.
pub(crate) fn apply_carried_events_in(
    txn: &redb::WriteTransaction,
    event_rows: &[(Vec<u8>, Vec<u8>)],
    granted: &kimmy_core::VersionVector,
    fresh: &std::collections::BTreeSet<u64>,
    names: &mut std::collections::BTreeMap<u64, (String, String)>,
) -> Result<CarryApplied> {
    let damaged = |what: &str| {
        StorageError::Corrupt(format!("a snapshot page's register is damaged: {what}"))
    };
    let mut wrote = false;
    let mut events: std::collections::BTreeMap<u64, Vec<CarriedEvent<'_>>> = Default::default();
    for (key, value) in event_rows {
        if key.len() != ROW_KEY_LEN {
            return Err(damaged("a register row key of the wrong length"));
        }
        let id = u64::from_be_bytes(key[..8].try_into().expect("8 bytes"));
        let stamp = crate::codec::decode_oplog_key(&key[8..])?;
        let event = RegisterEvent::decode(value).map_err(|e| damaged(&e.to_string()))?;
        if stamp.hlc > granted.get(stamp.origin()) {
            continue;
        }
        events.entry(id).or_default().push((stamp, event, key.as_slice(), value.as_slice()));
    }
    let unnamed: std::collections::BTreeSet<u64> =
        events.keys().filter(|id| !names.contains_key(id)).copied().collect();
    if !unnamed.is_empty() {
        name_from_names_table(txn, &unnamed, names)?;
    }
    let unnamed: std::collections::BTreeSet<u64> =
        events.keys().filter(|id| !names.contains_key(id)).copied().collect();
    if !unnamed.is_empty() {
        name_from_held_collections(txn, &unnamed, names)?;
    }
    let mut named = Vec::new();
    for (id, mut group) in events {
        group.sort_by_key(|(stamp, ..)| *stamp);
        let Some((db, logical)) = names.get(&id).cloned() else {
            // an unnamed group cannot validate a binding against its stage's logical name: refuse any carried Bind
            if group.iter().any(|(_, event, ..)| matches!(event, RegisterEvent::Bind { .. })) {
                return Err(damaged("a carried binding for an unnamed collection id"));
            }
            let mut table = txn.open_table(tables::REGISTER)?;
            for (_, _, key, value) in &group {
                if table.insert(*key, *value)?.is_none_or(|old| old.value() != *value) {
                    wrote = true;
                }
            }
            crate::ended_marks::note_id(CollectionId(id));
            continue;
        };
        // the name is known here, so its identity is nameable from now on
        wrote |= note_names(txn, &db, &logical, &logical)?;
        crate::ended_marks::note_name(&db, &logical);
        for (stamp, event, ..) in &group {
            if clear_burial_drop_at_same_stamp(txn, CollectionId(id), stamp, event)? {
                wrote = true;
            }
        }
        let mut timeline = timeline_of(txn, tables::REGISTER, &db, &logical)?;
        let mut stored = Vec::new();
        let mut table = txn.open_table(tables::REGISTER)?;
        for (stamp, event, key, value) in &group {
            if let RegisterEvent::Bind { physical } = event
                && kimmy_core::swap::logical_of_stage(physical) != Some(logical.as_str())
            {
                let what = format!("a binding whose stage does not belong to {logical}: {event:?}");
                return Err(damaged(&what));
            }
            let stage = stage_of(txn, &db, event)?;
            let stage = stage.as_ref().map(|s| (&s.created, &s.info));
            match timeline.insert(*stamp, event.clone(), stage) {
                put @ (Put::Stored | Put::Displaced(_)) => {
                    if let Put::Displaced(displaced) = put {
                        table.remove(row_key(CollectionId(id), &displaced).as_slice())?;
                    }
                    table.insert(*key, *value)?;
                    stored.push(*stamp);
                    wrote = true;
                    if matches!(event, RegisterEvent::LogicalDrop) {
                        note_drop_burial(txn, &db, &logical, *stamp)?;
                    }
                    if let RegisterEvent::Create { physical } = event {
                        wrote |= note_names(txn, &db, &logical, physical)?;
                    }
                }
                Put::Duplicate | Put::History => {}
                Put::UnknownStage => {
                    let what = format!("a binding of a stage with no row: {event:?}");
                    return Err(damaged(&what));
                }
                Put::InvalidBinding => {
                    let what = format!(
                        "a binding from another origin than its stage's creation or above its stage's deadline: {event:?}"
                    );
                    return Err(damaged(&what));
                }
            }
        }
        drop(table);
        // a name the carry changed nothing of needs no pass: a page this member holds commits nothing
        if !stored.is_empty() || fresh.contains(&id) {
            named.push(CarriedName { db, logical, stored });
        }
    }
    Ok(CarryApplied { names: named, wrote })
}

/// Apply post-drop rows on the grant page (held to `granted`), only for names that read dropped.
pub(crate) fn apply_carried_posts_in(
    txn: &redb::WriteTransaction,
    posts: &[(Vec<u8>, Vec<u8>)],
    granted: &kimmy_core::VersionVector,
) -> Result<bool> {
    let damaged = |what: &str| {
        StorageError::Corrupt(format!("a snapshot page's register is damaged: {what}"))
    };
    let mut wrote = false;
    for (key, value) in posts {
        if key.len() != 8 {
            return Err(damaged("a post-drop row key of the wrong length"));
        }
        let id = CollectionId(u64::from_be_bytes(key[..8].try_into().expect("8 bytes")));
        let held_events = rows_in(&txn.open_table(tables::REGISTER)?, id)?;
        let Some((drop_at, RegisterEvent::LogicalDrop)) = held_events.last().cloned() else {
            continue;
        };
        let mut row: PostRow = serde_json::from_slice(value)
            .map_err(|_| damaged("a post-drop row that does not decode"))?;
        row.indexes.retain(|i| i.created.is_none_or(|c| c.hlc <= granted.get(c.origin())));
        row.tombstones.retain(|(_, s)| s.hlc <= granted.get(s.origin()));
        if row.validator_changed.is_some_and(|c| c.hlc > granted.get(c.origin())) {
            row.validator = None;
            row.validator_changed = None;
        }
        let mut table = txn.open_table(tables::REGISTER_POST)?;
        let held = table.get(key.as_slice())?.map(|raw| raw.value().to_vec());
        let before = held.clone();
        let merged = match held {
            Some(held) => {
                let mut held: PostRow = serde_json::from_slice(&held)?;
                let floor = Some(drop_at.hlc);
                held.merge(
                    &row.indexes,
                    &row.tombstones,
                    row.validator_changed.map(|changed| (&row.validator, changed)),
                    floor,
                );
                held.definition_floor =
                    [held.definition_floor, row.definition_floor].into_iter().flatten().max();
                held
            }
            None => row,
        };
        let bytes = serde_json::to_vec(&merged)?;
        if before.as_deref() != Some(bytes.as_slice()) {
            table.insert(key.as_slice(), bytes.as_slice())?;
            wrote = true;
        }
    }
    Ok(wrote)
}

/// Put a single-unit register carry into effect in one write transaction.
pub(crate) fn apply_carried(
    txn: &redb::WriteTransaction,
    work: &StagedRegisterWork,
    granted: &kimmy_core::VersionVector,
) -> Result<CarryApplied> {
    let mut fresh: std::collections::BTreeSet<u64> = Default::default();
    let mut names: std::collections::BTreeMap<u64, (String, String)> = Default::default();
    let mut wrote = apply_carried_stages_in(txn, &work.stages, granted, &mut fresh, &mut names)?;
    wrote |= apply_carried_drops_in(txn, &work.drop_facts, &work.register_drops, granted)?;
    let mut applied = apply_carried_events_in(txn, &work.events, granted, &fresh, &mut names)?;
    wrote |= applied.wrote;
    wrote |= apply_carried_posts_in(txn, &work.posts, granted)?;
    // Any fresh stage name whose event group was empty still needs a settle pass.
    let mut seen: std::collections::BTreeSet<(String, String)> =
        applied.names.iter().map(|n| (n.db.clone(), n.logical.clone())).collect();
    for id in &fresh {
        if let Some((db, logical)) = names.get(id)
            && seen.insert((db.clone(), logical.clone()))
        {
            applied.names.push(CarriedName {
                db: db.clone(),
                logical: logical.clone(),
                stored: Vec::new(),
            });
        }
    }
    applied.wrote = wrote;
    Ok(applied)
}

/// Whether `id` has a row among the register's events (in effect) or among its information (an event known ahead of its position). The ONE
/// definition of "the name has a register event", read through the caller's two tables, for the read-only predicate and the writer's alike.
fn id_has_an_event(
    events: &impl ReadableTable<&'static [u8], &'static [u8]>,
    information: &impl ReadableTable<&'static [u8], &'static [u8]>,
    id: CollectionId,
) -> Result<bool> {
    Ok(!rows_in(events, id)?.is_empty() || !rows_in(information, id)?.is_empty())
}

/// Whether the name has a register event on this member, in effect or ahead of its position.
pub(crate) fn has_events(txn: &redb::ReadTransaction, db: &str, logical: &str) -> Result<bool> {
    let id = CollectionId::derive(db, logical);
    id_has_an_event(&txn.open_table(tables::REGISTER)?, &txn.open_table(tables::REGISTER_INFO)?, id)
}

/// Whether this member holds a stage of the name.
pub(crate) fn stage_is_held(txn: &redb::ReadTransaction, db: &str, logical: &str) -> Result<bool> {
    stage_of_the_name_is_held(&txn.open_table(tables::COLLECTIONS)?, db, logical)
}

/// Whether the name has a stage created below `stamp`: one this member holds, or one that a binding known ahead of its position names.
/// An event known ahead of its position that names no stage (a recreation, a drop) counts as well: it is the swap's history, and
/// what it is judged against is a drop it was stamped before. A stage whose creation row is missing counts: the member cannot say it
/// is not older, and takes the drop as it always did.
///
/// The test of a replicated drop of a name (ADR-272, decision 6): **a past drop of a name is a logical drop only if a stage of the
/// name was created below it.** A stage created above the drop is one the drop never concerned, whatever order the two arrived in.
pub(crate) fn a_stage_is_older_than(
    txn: &redb::ReadTransaction,
    db: &str,
    logical: &str,
    stamp: &Stamp,
) -> Result<bool> {
    let stages = txn.open_table(tables::REGISTER_STAGES)?;
    let older = |physical: &str| -> Result<bool> {
        Ok(stage_in(&stages, CollectionId::derive(db, physical))?
            .is_none_or(|stage| stage.created < *stamp))
    };
    let collections = txn.open_table(tables::COLLECTIONS)?;
    let prefix = format!("{logical}{}", kimmy_core::swap::STAGE_NAME_MARK);
    for row in collections.range((db, prefix.as_str())..=(db, "\u{10FFFF}"))? {
        let physical = row?.0.value().1.to_string();
        if !physical.starts_with(&prefix) {
            break;
        }
        if older(&physical)? {
            return Ok(true);
        }
    }
    let parked =
        rows_in(&txn.open_table(tables::REGISTER_INFO)?, CollectionId::derive(db, logical))?;
    for (parked_stamp, event) in parked {
        match event {
            RegisterEvent::Bind { physical } => {
                if older(&physical)? {
                    return Ok(true);
                }
            }
            RegisterEvent::Create { .. } | RegisterEvent::LogicalDrop => {
                if parked_stamp < *stamp {
                    return Ok(true);
                }
            }
        }
    }
    Ok(false)
}

/// The latest effective deadline among the stages of the name this member holds, if one has not passed on this member's clock
/// (`now_ms`): the name is mid-`$out` here (ADR-272, decision 12; Q6.5-1). A stage past its deadline is an orphan whose writer vanished,
/// held until a later event of the name removes it, and it is not asked.
pub(crate) fn held_stage_deadline_inside(
    txn: &redb::ReadTransaction,
    db: &str,
    logical: &str,
    now_ms: u64,
) -> Result<Option<Hlc>> {
    let stages = txn.open_table(tables::REGISTER_STAGES)?;
    let collections = txn.open_table(tables::COLLECTIONS)?;
    let prefix = format!("{logical}{}", kimmy_core::swap::STAGE_NAME_MARK);
    let mut latest: Option<Hlc> = None;
    for row in collections.range((db, prefix.as_str())..=(db, "\u{10FFFF}"))? {
        let physical = row?.0.value().1.to_string();
        if !physical.starts_with(&prefix) {
            break;
        }
        // A held stage whose creation row is missing (a restore) has no deadline to read: it is not asked.
        let Some(stage) = stage_in(&stages, CollectionId::derive(db, &physical))? else { continue };
        let deadline = stage.info.effective_deadline(&stage.created);
        if deadline.wall_ms > now_ms && latest.is_none_or(|held| deadline > held) {
            latest = Some(deadline);
        }
    }
    Ok(latest)
}

/// What the function over a name's register is fed from the register's own tables: the creation of every stage of the name this
/// member has met, and the events in effect.
pub(crate) struct NameInputs {
    pub(crate) stages: Vec<StageRow>,
    pub(crate) events: Vec<(Stamp, RegisterEvent)>,
}

/// The register's inputs for `logical` in `db`, read in the writer's transaction. The stage rows are the creations of the stages whose
/// name (`{logical}.__stg.…`) is the logical name's, in `db`: a scan of the stage table, which holds a row for each stage a swapped
/// name has ever made and nothing for any other collection.
pub(crate) fn name_inputs(
    txn: &redb::WriteTransaction,
    db: &str,
    logical: &str,
) -> Result<NameInputs> {
    let mut stages = Vec::new();
    {
        let table = txn.open_table(tables::REGISTER_STAGES)?;
        for row in table.iter()? {
            let (key, _) = row?;
            let id = CollectionId(u64::from_be_bytes(
                key.value()
                    .try_into()
                    .map_err(|_| corrupt("a stage row key of the wrong length"))?,
            ));
            let Some(named) = named_in(&table, id)? else { continue };
            if named.db == db
                && kimmy_core::swap::logical_of_stage(&named.physical) == Some(logical)
            {
                stages.push(named);
            }
        }
    }
    let events = rows_in(&txn.open_table(tables::REGISTER)?, CollectionId::derive(db, logical))?;
    Ok(NameInputs { stages, events })
}

/// The physical the names row under `id` holds, if that row names it a physical of `logical` in `db`. Asked without making the table.
pub(crate) fn physical_named(
    txn: &redb::WriteTransaction,
    id: CollectionId,
    db: &str,
    logical: &str,
) -> Result<Option<String>> {
    if !names_table_exists(txn)? {
        return Ok(None);
    }
    let key = id.0.to_be_bytes();
    let row = txn
        .open_table(tables::REGISTER_NAMES)?
        .get(key.as_slice())?
        .map(|held| held.value().to_vec());
    let Some(value) = row else { return Ok(None) };
    let (held_db, held_logical, physical) = names_of(&key, &value).map_err(corrupt)?;
    Ok((held_db == db && held_logical == logical).then_some(physical))
}

/// Whether the names table exists in this transaction: it is created by its first write, and a read must not create it.
fn names_table_exists(txn: &redb::WriteTransaction) -> Result<bool> {
    use redb::TableHandle as _;
    let name = tables::REGISTER_NAMES.name();
    Ok(txn.list_tables()?.any(|held| held.name() == name))
}

/// The (database, logical) of the swapped name whose identity has the id `id`, if the names table says so.
pub(crate) fn identity_named_by(
    txn: &redb::WriteTransaction,
    id: CollectionId,
) -> Result<Option<(String, String)>> {
    if !names_table_exists(txn)? {
        return Ok(None);
    }
    let table = txn.open_table(tables::REGISTER_NAMES)?;
    let key = id.0.to_be_bytes();
    let Some(raw) = table.get(key.as_slice())? else { return Ok(None) };
    match names_of(&key, raw.value()) {
        Ok((db, logical, physical)) if physical == logical => Ok(Some((db, logical))),
        _ => Ok(None),
    }
}

/// Every swapped name this member can name, as (database, logical): the identity rows of the names table.
pub(crate) fn identity_names(txn: &redb::WriteTransaction) -> Result<Vec<(String, String)>> {
    let mut out = Vec::new();
    for (key, value) in raw_rows(txn, Carried::Names)? {
        if let Ok((db, logical, physical)) = names_of(&key, &value)
            && physical == logical
        {
            out.push((db, logical));
        }
    }
    Ok(out)
}

/// Whether the name has a register event in effect on this member: not the events known ahead of their position.
pub(crate) fn has_events_in_effect(
    txn: &redb::ReadTransaction,
    db: &str,
    logical: &str,
) -> Result<bool> {
    Ok(!rows_in(&txn.open_table(tables::REGISTER)?, CollectionId::derive(db, logical))?.is_empty())
}

/// Whether the name has been swapped as far as this member can tell: it has a register event, in effect or ahead of its
/// position, or it holds a stage of the name (Q6.4 item 1b). The drop of such a name is a logical drop.
pub(crate) fn is_swapped(txn: &redb::ReadTransaction, db: &str, logical: &str) -> Result<bool> {
    Ok(has_events(txn, db, logical)? || stage_is_held(txn, db, logical)?)
}

/// Whether a drop of the name stamped `stamp` is a **logical drop** here: an event in effect lies strictly below `stamp`,
/// or a stage of the name was created strictly below `stamp` (in `REGISTER_STAGES`, held in `COLLECTIONS`, or named by a
/// parked event below `stamp`). A drop strictly below the name's earliest stage and earliest event is NOT logical, even when a
/// later binding or recreation is already in effect.
pub(crate) fn a_drop_is_logical(
    txn: &redb::ReadTransaction,
    db: &str,
    logical: &str,
    stamp: &Stamp,
) -> Result<bool> {
    let id = CollectionId::derive(db, logical);
    if rows_in(&txn.open_table(tables::REGISTER)?, id)?
        .iter()
        .any(|(event_stamp, _)| event_stamp < stamp)
    {
        return Ok(true);
    }
    {
        let stages = txn.open_table(tables::REGISTER_STAGES)?;
        for row in stages.iter()? {
            let (key, _) = row?;
            let Ok(raw) = <[u8; 8]>::try_from(key.value()) else { continue };
            let Some(named) = named_in(&stages, CollectionId(u64::from_be_bytes(raw)))? else {
                continue;
            };
            if named.db == db
                && kimmy_core::swap::logical_of_stage(&named.physical) == Some(logical)
                && named.meta.created < *stamp
            {
                return Ok(true);
            }
        }
    }
    if !is_swapped(txn, db, logical)? {
        return Ok(false);
    }
    a_stage_is_older_than(txn, db, logical, stamp)
}

/// [`is_swapped`] under the writer.
pub(crate) fn is_swapped_in(txn: &redb::WriteTransaction, db: &str, logical: &str) -> Result<bool> {
    is_swapped_with(txn, &txn.open_table(tables::COLLECTIONS)?, db, logical)
}

/// [`is_swapped_in`] with the collections table the caller already holds open: a table opened twice in one write transaction is an error
/// in redb, and the creation path holds the catalogue open while it judges a vector shadow by its parent's name.
pub(crate) fn is_swapped_with(
    txn: &redb::WriteTransaction,
    collections: &impl ReadableTable<(&'static str, &'static str), &'static [u8]>,
    db: &str,
    logical: &str,
) -> Result<bool> {
    let id = CollectionId::derive(db, logical);
    if !rows_in(&txn.open_table(tables::REGISTER)?, id)?.is_empty()
        || !rows_in(&txn.open_table(tables::REGISTER_INFO)?, id)?.is_empty()
    {
        return Ok(true);
    }
    stage_of_the_name_is_held(collections, db, logical)
}

fn stage_of_the_name_is_held(
    collections: &impl ReadableTable<(&'static str, &'static str), &'static [u8]>,
    db: &str,
    logical: &str,
) -> Result<bool> {
    let prefix = format!("{logical}{}", kimmy_core::swap::STAGE_NAME_MARK);
    let mut rows = collections.range((db, prefix.as_str())..=(db, "\u{10FFFF}"))?;
    Ok(match rows.next() {
        Some(row) => row?.0.value().1.starts_with(&prefix),
        None => false,
    })
}

/// The name of a register entry that is held ahead of its position here (its event is only information), or `None`: a drop
/// entry that is held for any other reason, and the old rule's, is not a register event.
pub(crate) fn parked_target(
    txn: &redb::WriteTransaction,
    stamp: &Stamp,
    kind: &kimmy_core::OpKind,
    body: &[u8],
) -> Result<Option<(String, String)>> {
    let Some((db, logical)) = event_target(kind, body)? else { return Ok(None) };
    // A bind is always a register event; a drop or a recreate is one only if its event is parked
    if *kind != kimmy_core::OpKind::BindCollection
        && parked_among(txn, std::slice::from_ref(stamp))?.is_empty()
    {
        return Ok(None);
    }
    Ok(Some((db, logical)))
}

/// [`has_events`] under the writer.
pub(crate) fn has_events_in(txn: &redb::WriteTransaction, db: &str, logical: &str) -> Result<bool> {
    let id = CollectionId::derive(db, logical);
    id_has_an_event(&txn.open_table(tables::REGISTER)?, &txn.open_table(tables::REGISTER_INFO)?, id)
}

/// Test only: remove a stage's creation row, to make a member that holds a stage's collection, or a name's events, with no row for it.
/// A backup carries all four register tables and a page carries the stage rows beside the events,
/// so neither makes this state. The hook makes a stage's collection with no stage row; a member
/// whose store went back to before the stage's creation makes the events with no stage row too: it
/// reads its own lost writes back (a drop, a recreation and a second drop of the name) with
/// `apply_batch` before its pull, parks a recreation and seeds a drop in effect, and holds no stage
/// row until the stage's creation arrives (and a third member that lacks the stage's creation and
/// pulls a window from it can then take the events with no stage row).
#[cfg(test)]
pub(crate) fn remove_stage_row_for_test(engine: &crate::Engine, physical: CollectionId) {
    let txn = engine.begin_write(crate::WriterHolder::Ddl).unwrap();
    txn.open_table(tables::REGISTER_STAGES)
        .unwrap()
        .remove(physical.0.to_be_bytes().as_slice())
        .unwrap();
    txn.commit().unwrap();
}

/// Test only: store `value` as the names row of `id`, whatever shape it has, as a damaged store would hold it.
#[cfg(test)]
pub(crate) fn write_names_row_for_test(engine: &crate::Engine, id: CollectionId, value: &[u8]) {
    let txn = engine.begin_write(crate::WriterHolder::Ddl).unwrap();
    txn.open_table(tables::REGISTER_NAMES)
        .unwrap()
        .insert(id.0.to_be_bytes().as_slice(), value)
        .unwrap();
    txn.commit().unwrap();
}

/// Test only: remove every event row of `REGISTER` whose stored value is `value`, as a backup that lost a row would hold the register; how
/// many went.
#[cfg(test)]
pub(crate) fn remove_event_rows_valued_for_test(engine: &crate::Engine, value: &[u8]) -> usize {
    let txn = engine.begin_write(crate::WriterHolder::Ddl).unwrap();
    let doomed = {
        let table = txn.open_table(tables::REGISTER).unwrap();
        let mut doomed = Vec::new();
        for row in table.iter().unwrap() {
            let (key, held) = row.unwrap();
            if held.value() == value {
                doomed.push(key.value().to_vec());
            }
        }
        doomed
    };
    {
        let mut table = txn.open_table(tables::REGISTER).unwrap();
        for key in &doomed {
            table.remove(key.as_slice()).unwrap();
        }
    }
    txn.commit().unwrap();
    doomed.len()
}

/// Test only: the stamps of the raw rows of `REGISTER` under the name `logical`, as a store holds them, whatever the door would have said of
/// them now.
#[cfg(test)]
pub(crate) fn event_row_stamps_for_test(
    engine: &crate::Engine,
    db: &str,
    logical: &str,
) -> Vec<Stamp> {
    use redb::ReadableDatabase as _;
    let txn = engine.db().begin_read().unwrap();
    let table = txn.open_table(tables::REGISTER).unwrap();
    rows_in(&table, CollectionId::derive(db, logical))
        .unwrap()
        .into_iter()
        .map(|(stamp, _)| stamp)
        .collect()
}

/// Test only: write an event row into `REGISTER` with no door, as a store written by a build that stored a second binding of a stage holds
/// it, and note the name so that the pass that settles it runs at the commit.
#[cfg(test)]
pub(crate) fn write_event_row_for_test(
    engine: &crate::Engine,
    db: &str,
    logical: &str,
    stamp: Stamp,
    event: &RegisterEvent,
) {
    let txn = engine.begin_write(crate::WriterHolder::Ddl).unwrap();
    {
        let key = row_key(CollectionId::derive(db, logical), &stamp);
        txn.open_table(tables::REGISTER)
            .unwrap()
            .insert(key.as_slice(), event.encode().as_slice())
            .unwrap();
    }
    crate::ended_marks::note_name(db, logical);
    txn.commit().unwrap();
}

/// Test only: write a stage row in the form before the row named its stage (the creation's stamp key and the deadline only), as a development store of
/// schema 12 written by an earlier build holds it.
#[cfg(test)]
pub(crate) fn write_old_form_stage_row_for_test(engine: &crate::Engine, physical: CollectionId) {
    let txn = engine.begin_write(crate::WriterHolder::Ddl).unwrap();
    txn.open_table(tables::REGISTER_STAGES)
        .unwrap()
        .insert(
            physical.0.to_be_bytes().as_slice(),
            [0u8; Stamp::KEY_LEN + HLC_ENCODED_LEN].as_slice(),
        )
        .unwrap();
    txn.commit().unwrap();
}

// -- The backup (ADR-272, decisions 4 and 13) -------------------------------------------------------------------------------

/// The tables a backup carries from this module (the four register tables, the names table and the base options): no other module opens
/// them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Carried {
    Register,
    Info,
    Stages,
    Post,
    Names,
    Options,
}

impl Carried {
    fn table(self) -> redb::TableDefinition<'static, &'static [u8], &'static [u8]> {
        match self {
            Carried::Register => tables::REGISTER,
            Carried::Info => tables::REGISTER_INFO,
            Carried::Stages => tables::REGISTER_STAGES,
            Carried::Post => tables::REGISTER_POST,
            Carried::Names => tables::REGISTER_NAMES,
            Carried::Options => tables::COLLECTION_BASE_OPTIONS,
        }
    }
}

/// The rows of one carried table, as stored (key and value): a backup copies them whole. The tables are small (a row for each event of a
/// swapped name, and a stage row for each stage the member has met).
pub(crate) fn carried_rows(
    txn: &redb::ReadTransaction,
    which: Carried,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let table = match txn.open_table(which.table()) {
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

/// The stored bytes of the row of `which` that is keyed by the collection id alone (the names table and the base options), `None` where the
/// table or the row is absent: a test compares such a row between members byte for byte. Test builds only.
#[cfg(test)]
pub(crate) fn stored_row_for_tests(
    txn: &redb::ReadTransaction,
    which: Carried,
    id: CollectionId,
) -> Result<Option<Vec<u8>>> {
    let table = match txn.open_table(which.table()) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    Ok(table.get(id.0.to_be_bytes().as_slice())?.map(|row| row.value().to_vec()))
}

/// How many rows `which` holds, none where the table is absent. Test builds only.
#[cfg(test)]
pub(crate) fn stored_row_count_for_tests(
    txn: &redb::ReadTransaction,
    which: Carried,
) -> Result<u64> {
    use redb::ReadableTableMetadata;
    match txn.open_table(which.table()) {
        Ok(table) => Ok(table.len()?),
        Err(redb::TableError::TableDoesNotExist(_)) => Ok(0),
        Err(e) => Err(e.into()),
    }
}

/// One row of a backup, written as it was read. The restore transcribes and never judges: [`check_restored`] judges the whole.
pub(crate) fn restore_row(
    txn: &redb::WriteTransaction,
    which: Carried,
    key: &[u8],
    value: &[u8],
) -> Result<()> {
    txn.open_table(which.table())?.insert(key, value)?;
    Ok(())
}

fn damaged(what: &str) -> StorageError {
    StorageError::Database(format!(
        "the backup is refused as damaged: {what}; nothing was restored"
    ))
}

fn raw_rows(txn: &redb::WriteTransaction, which: Carried) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    // Opening a table in a write transaction creates it, so the two tables that are created by their first write are looked for first:
    // a backup that carries no row of them restores a store that holds neither.
    if matches!(which, Carried::Names | Carried::Options) {
        use redb::TableHandle as _;
        let table = which.table();
        let name = table.name();
        if !txn.list_tables()?.any(|held| held.name() == name) {
            return Ok(Vec::new());
        }
    }
    let table = txn.open_table(which.table())?;
    let mut rows = Vec::new();
    for row in table.iter()? {
        let (key, value) = row?;
        rows.push((key.value().to_vec(), value.value().to_vec()));
    }
    Ok(rows)
}

/// The consistency check of a restore, in the restore's own transaction and by id (a register row does not carry its name). A backup is one
/// read transaction, so its register and its collections agree by construction: this is for a damaged or hand-made backup, and a future
/// build's mistake. It refuses by the check's own message, in this order: every row decodes; a stage row's names derive its own key; every
/// binding has its stage row; every hidden collection is known to the register (a recreation with no `Create` event is known when its
/// stamp, which its name carries, is above the carried vector); no row of REGISTER is above the carried vector; no row of
/// REGISTER_INFO is at or below it, and each has its entry; and what a flip leaves cannot be below its own floor (check 4).
/// It also writes the visibility row of every name it can name, from what check 4 computes (the row is derived and not carried).
pub(crate) fn check_restored(txn: &redb::WriteTransaction) -> Result<()> {
    use kimmy_core::register_state::{Ready, Visible};

    // the vector the backup carries
    let vector = {
        let mut vector = kimmy_core::VersionVector::new();
        let versions = txn.open_table(tables::OPLOG_VERSIONS)?;
        for row in versions.iter()? {
            let (node, hlc) = row?;
            let origin: [u8; kimmy_core::Origin::LEN] = node
                .value()
                .try_into()
                .map_err(|_| damaged("a version vector key is not an origin"))?;
            let hlc: [u8; HLC_ENCODED_LEN] = hlc
                .value()
                .try_into()
                .map_err(|_| damaged("a version vector value is not a stamp"))?;
            vector.insert(kimmy_core::Origin::from_bytes(origin), Hlc::from_bytes(hlc));
        }
        vector
    };

    // every row decodes
    let mut events: Vec<(bool, CollectionId, Stamp, RegisterEvent)> = Vec::new();
    for (parked, which) in [(false, Carried::Register), (true, Carried::Info)] {
        for (key, value) in raw_rows(txn, which)? {
            if key.len() != ROW_KEY_LEN {
                return Err(damaged("a register row does not decode: its key is the wrong length"));
            }
            let id = CollectionId(u64::from_be_bytes(key[..8].try_into().expect("8 bytes")));
            let stamp = crate::codec::decode_oplog_key(&key[8..])
                .map_err(|_| damaged("a register row does not decode: its stamp"))?;
            let event = RegisterEvent::decode(&value)
                .map_err(|e| damaged(&format!("a register row does not decode: {e}")))?;
            events.push((parked, id, stamp, event));
        }
    }

    // a stage row's database and name derive its own key (and a row of the wrong shape does not decode)
    let mut stages: Vec<(String, String)> = Vec::new();
    for (key, value) in raw_rows(txn, Carried::Stages)? {
        if key.len() != 8 || value.len() < STAGE_ROW_FIXED + 2 {
            return Err(damaged("a stage row does not decode"));
        }
        let db_len =
            u16::from_be_bytes([value[STAGE_ROW_FIXED], value[STAGE_ROW_FIXED + 1]]) as usize;
        if value.len() < STAGE_ROW_FIXED + 2 + db_len {
            return Err(damaged("a stage row does not decode"));
        }
        let text = |bytes: &[u8]| {
            std::str::from_utf8(bytes)
                .map(str::to_string)
                .map_err(|_| damaged("a stage row does not decode: a name that is not text"))
        };
        let db = text(&value[STAGE_ROW_FIXED + 2..STAGE_ROW_FIXED + 2 + db_len])?;
        let (physical, _) = physical_and_abandon(&value[STAGE_ROW_FIXED + 2 + db_len..])
            .map_err(|why| damaged(&format!("a stage row does not decode: {why}")))?;
        let physical = text(physical)?;
        if CollectionId::derive(&db, &physical).0.to_be_bytes().as_slice() != key.as_slice() {
            return Err(damaged(&format!(
                "a stage row whose names derive another key than its own: {db}.{physical}"
            )));
        }
        stages.push((db, physical));
    }

    // a names row's key derives from the names it holds, and so does a base-options row's; what the rows name is kept for the two
    // clauses below
    let mut named: std::collections::BTreeMap<u64, (String, String, String)> = Default::default();
    for (key, value) in raw_rows(txn, Carried::Names)? {
        let names = names_of(&key, &value).map_err(damaged)?;
        named.insert(u64::from_be_bytes(key[..8].try_into().expect("8 bytes")), names);
    }
    let mut with_options: std::collections::BTreeMap<u64, (String, String)> = Default::default();
    for (key, value) in raw_rows(txn, Carried::Options)? {
        let options: BaseOptions = serde_json::from_slice(&value)
            .map_err(|_| damaged("a base-options row does not decode"))?;
        if CollectionId::derive(&options.db, &options.name).0.to_be_bytes().as_slice()
            != key.as_slice()
        {
            return Err(damaged(&format!(
                "a base-options row whose names derive another key than its own: {}.{}",
                options.db, options.name
            )));
        }
        if !options.is_of_normal_form() {
            return Err(damaged(&format!(
                "a base-options row that is not of the normal form of its own fields: {}.{}",
                options.db, options.name
            )));
        }
        with_options.insert(
            u64::from_be_bytes(key[..8].try_into().expect("8 bytes")),
            (options.db, options.name),
        );
    }

    // every binding has its stage row: found by the physical's name, and its names must derive the binding's own logical id
    for (_, id, _, event) in &events {
        if let RegisterEvent::Bind { physical } = event {
            let found = stages.iter().any(|(db, name)| {
                name == physical
                    && kimmy_core::swap::logical_of_stage(name)
                        .is_some_and(|logical| CollectionId::derive(db, logical) == *id)
            });
            if !found {
                return Err(damaged(&format!("a binding without its stage row: {physical}")));
            }
        }
    }

    // every hidden collection alive in the backup is known to the register; the names of the swapped names are collected on the way
    let mut names: std::collections::BTreeSet<(String, String)> = std::collections::BTreeSet::new();
    for (db, physical) in &stages {
        if let Some(logical) = kimmy_core::swap::logical_of_stage(physical) {
            names.insert((db.clone(), logical.to_string()));
        }
    }
    {
        let collections = txn.open_table(tables::COLLECTIONS)?;
        for row in collections.iter()? {
            let (key, _) = row?;
            let (db, name) = key.value();
            if !kimmy_core::is_hidden_name(name) {
                continue;
            }
            let known = if kimmy_core::swap::is_stage_name(name) {
                stages.iter().any(|(d, p)| d == db && p == name)
            } else {
                // a recreation is known by its `Create` event, or by a stamp above the carried vector:
                // made after it, its event arrives by a window (a backup taken mid-way, a join).
                // One the vector covers has its event, or it is damaged.
                let has_its_event = events.iter().any(|(_, _, _, event)| {
                    matches!(event, RegisterEvent::Create { physical } if physical == name)
                });
                let made_after_the_vector = kimmy_core::recreation_stamp(name)
                    .is_some_and(|stamp| stamp.hlc > vector.get(stamp.origin()));
                has_its_event || made_after_the_vector
            };
            if !known {
                return Err(damaged(&format!(
                    "a hidden collection unknown to the register: {db}.{name}"
                )));
            }
            if let Some(logical) = kimmy_core::logical_of_recreation(name) {
                names.insert((db.to_string(), logical.to_string()));
            }
        }
    }

    // against the vector the backup carries, then against its oplog
    {
        let oplog = txn.open_table(tables::OPLOG)?;
        for (parked, _, stamp, _) in &events {
            let covered = stamp.hlc <= vector.get(stamp.origin());
            if !*parked && !covered {
                return Err(damaged(&format!(
                    "a REGISTER row above the carried vector: {stamp:?}"
                )));
            }
            if *parked {
                if covered {
                    return Err(damaged(&format!(
                        "a REGISTER_INFO row at or below the carried vector, which nothing would release: {stamp:?}"
                    )));
                }
                if oplog.get(crate::codec::oplog_key(stamp).as_slice())?.is_none() {
                    return Err(damaged(&format!(
                        "a REGISTER_INFO row has no entry in the carried oplog: {stamp:?}"
                    )));
                }
            }
        }
    }

    // check 4: what a flip leaves cannot be below its own floor, and a post-drop row does not stay beside a visible physical
    let post = raw_rows(txn, Carried::Post)?;
    for (db, logical) in &names {
        let timeline = timeline_of(txn, tables::REGISTER, db, logical)?;
        let visible = {
            let collections = txn.open_table(tables::COLLECTIONS)?;
            let mut ready: std::collections::HashMap<String, Ready> = Default::default();
            for (_, event) in timeline.events() {
                if let Some(physical) = event.physical() {
                    let alive = collections.get((db.as_str(), physical))?.is_some();
                    ready.insert(
                        physical.to_string(),
                        if alive { Ready::Alive } else { Ready::Buried },
                    );
                }
            }
            timeline.visible(|physical| ready.get(physical).copied().unwrap_or(Ready::Buried))
        };
        // The name's visibility row is derived and not carried, so it is written here, from what has just been computed: a restored
        // member answers a swapped name from the row, as the member it came from did (ADR-272; Q6.6, the resolve row)
        let newest_drop = timeline
            .events()
            .iter()
            .filter(|(_, event)| event.physical().is_none())
            .map(|(stamp, _)| *stamp)
            .max();
        let newest_event = newest_stored_event(txn, db, logical)?;
        let row = VisibleRow::decided(&visible, newest_drop, newest_event);
        write_visible_row(txn, db, logical, &row)?;
        let physical = match &visible {
            Visible::Bound { physical, .. } | Visible::Created { physical, .. } => physical,
            Visible::Identity | Visible::Dropped { .. } => continue,
        };
        let meta = {
            let collections = txn.open_table(tables::COLLECTIONS)?;
            let raw = collections.get((db.as_str(), physical.as_str()))?;
            match raw {
                Some(raw) => {
                    Some(serde_json::from_slice::<crate::meta::CollectionMeta>(raw.value())?)
                }
                None => None,
            }
        };
        if let Some(meta) = meta
            && let Some(floor) = meta.definition_floor
        {
            if meta.indexes.iter().any(|i| i.created.is_none_or(|c| c.hlc <= floor)) {
                return Err(damaged(&format!(
                    "a visible physical holds a definition at or below its own floor: {db}.{physical}"
                )));
            }
            if meta.validator.is_some() && meta.validator_changed.is_none_or(|c| c.hlc <= floor) {
                return Err(damaged(&format!(
                    "a visible physical holds a validator changed at or below its own floor: {db}.{physical}"
                )));
            }
        }
        if post.iter().any(|(key, _)| key.as_slice() == post_key(db, logical).as_slice()) {
            return Err(damaged(&format!(
                "a post-drop row left while a newer physical is visible: {db}.{logical}"
            )));
        }
    }

    // The invariants of the names table and the base options, last, so that every older check names its own damage first. Every
    // register event, in effect or parked, is of a name some names row holds (the identity's, under the id the events are keyed by), and
    // every stage row's physical is held by a names row of its own; and every collection has an options row with its own names, because
    // every creation path writes one. The restore invents no row to satisfy them: a backup that breaks one is damaged.
    for (_, id, _, _) in &events {
        if !named.get(&id.0).is_some_and(|(_, logical, physical)| logical == physical) {
            return Err(damaged(&format!(
                "a register event of a name with no names row: {}",
                id.0
            )));
        }
    }
    for (db, physical) in &stages {
        let held = named.get(&CollectionId::derive(db, physical).0);
        let of_it = kimmy_core::swap::logical_of_stage(physical);
        if !held.is_some_and(|(held_db, logical, held_physical)| {
            held_db == db && held_physical == physical && Some(logical.as_str()) == of_it
        }) {
            return Err(damaged(&format!("a stage row with no names row: {db}.{physical}")));
        }
    }
    {
        let collections = txn.open_table(tables::COLLECTIONS)?;
        for row in collections.iter()? {
            let (key, _) = row?;
            let (db, name) = key.value();
            let held = with_options.get(&CollectionId::derive(db, name).0);
            if !held.is_some_and(|(held_db, held_name)| held_db == db && held_name == name) {
                return Err(damaged(&format!("a collection with no options row: {db}.{name}")));
            }
        }
    }
    Ok(())
}

/// Read-only snapshot of the register tables for the register divergence detector, read inside
/// the caller's single [`redb::ReadTransaction`].
pub(crate) struct DetectorRegisterSnapshot {
    /// Every stage creation row in `REGISTER_STAGES`.
    pub(crate) stages: Vec<StageRow>,
    /// Every register event in `REGISTER` (`parked = false`) and `REGISTER_INFO` (`parked = true`).
    pub(crate) events: Vec<(CollectionId, Stamp, RegisterEvent, bool)>,
    /// Every `(id, db, logical)` mapping in `REGISTER_NAMES`.
    pub(crate) names: Vec<(CollectionId, String, String)>,
    /// Every `(id, db)` mapping in `COLLECTION_BASE_OPTIONS`.
    pub(crate) options_dbs: Vec<(CollectionId, String)>,
}

/// Read all register tables needed by the register detector in the caller's single read transaction.
pub(crate) fn detector_read_snapshot(
    txn: &redb::ReadTransaction,
) -> Result<DetectorRegisterSnapshot> {
    let mut stages = Vec::new();
    match txn.open_table(tables::REGISTER_STAGES) {
        Ok(table) => {
            for row in table.iter()? {
                let (key, value) = row?;
                stages.push(stage_row_meta(key.value(), value.value()).map_err(corrupt)?);
            }
        }
        Err(redb::TableError::TableDoesNotExist(_)) => {}
        Err(e) => return Err(e.into()),
    }

    let mut events = Vec::new();
    for (definition, parked) in [(tables::REGISTER, false), (tables::REGISTER_INFO, true)] {
        match txn.open_table(definition) {
            Ok(table) => {
                for row in table.iter()? {
                    let (key, value) = row?;
                    let key = key.value();
                    if key.len() != ROW_KEY_LEN {
                        return Err(corrupt("a register row key of the wrong length"));
                    }
                    let id =
                        CollectionId(u64::from_be_bytes(key[..8].try_into().expect("8 bytes")));
                    let stamp = crate::codec::decode_oplog_key(&key[8..])?;
                    let event = RegisterEvent::decode(value.value())
                        .map_err(|e| corrupt(&e.to_string()))?;
                    events.push((id, stamp, event, parked));
                }
            }
            Err(redb::TableError::TableDoesNotExist(_)) => {}
            Err(e) => return Err(e.into()),
        }
    }

    let mut names = Vec::new();
    match txn.open_table(tables::REGISTER_NAMES) {
        Ok(table) => {
            for row in table.iter()? {
                let (key, value) = row?;
                let (db, logical, _) = names_of(key.value(), value.value()).map_err(corrupt)?;
                let id =
                    CollectionId(u64::from_be_bytes(key.value()[..8].try_into().expect("8 bytes")));
                names.push((id, db, logical));
            }
        }
        Err(redb::TableError::TableDoesNotExist(_)) => {}
        Err(e) => return Err(e.into()),
    }

    let mut options_dbs = Vec::new();
    match txn.open_table(tables::COLLECTION_BASE_OPTIONS) {
        Ok(table) => {
            for row in table.iter()? {
                let (key, value) = row?;
                let key = key.value();
                if key.len() != 8 {
                    continue;
                }
                let id = CollectionId(u64::from_be_bytes(key.try_into().expect("8 bytes")));
                if let Ok(opts) = serde_json::from_slice::<BaseOptions>(value.value()) {
                    options_dbs.push((id, opts.db));
                }
            }
        }
        Err(redb::TableError::TableDoesNotExist(_)) => {}
        Err(e) => return Err(e.into()),
    }

    Ok(DetectorRegisterSnapshot { stages, events, names, options_dbs })
}

/// First parked register event in `REGISTER_INFO` whose stamp is at or below `witnessed`, or
/// `None` if every parked event sits strictly above `witnessed` (or none is parked).
/// Used by `backup_to` to refuse backups that restore would refuse.
pub(crate) fn first_parked_at_or_below(
    txn: &redb::ReadTransaction,
    witnessed: &kimmy_core::VersionVector,
) -> Result<Option<Stamp>> {
    let info = match txn.open_table(tables::REGISTER_INFO) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let mut found: Option<Stamp> = None;
    for row in info.iter()? {
        let (key, _) = row?;
        let key = key.value();
        if key.len() != ROW_KEY_LEN {
            return Err(corrupt("a parked register row key of the wrong length"));
        }
        let stamp = crate::codec::decode_oplog_key(&key[8..])?;
        if stamp.hlc <= witnessed.get(stamp.origin())
            && found.is_none_or(|existing| stamp < existing)
        {
            found = Some(stamp);
        }
    }
    Ok(found)
}

/// Whether this member records `fact` unparked in `REGISTER` or `REGISTER_STAGES` inside the
/// caller's write transaction (used at a whole-database pull's grant to judge discharge).
pub(crate) fn detector_has_fact_in_write_txn(
    txn: &redb::WriteTransaction,
    fact: &crate::register_detector::RegisterFact,
) -> Result<bool> {
    use crate::register_detector::RegisterFactKind;
    match fact.kind {
        RegisterFactKind::Binding => {
            let key = row_key(fact.name_id, &fact.stamp);
            let table = txn.open_table(tables::REGISTER)?;
            match table.get(key.as_slice())? {
                Some(raw) => Ok(matches!(
                    RegisterEvent::decode(raw.value()).map_err(|e| corrupt(&e.to_string()))?,
                    RegisterEvent::Bind { .. }
                )),
                None => Ok(false),
            }
        }
        RegisterFactKind::Recreation => {
            let key = row_key(fact.name_id, &fact.stamp);
            let table = txn.open_table(tables::REGISTER)?;
            match table.get(key.as_slice())? {
                Some(raw) => Ok(matches!(
                    RegisterEvent::decode(raw.value()).map_err(|e| corrupt(&e.to_string()))?,
                    RegisterEvent::Create { .. }
                )),
                None => Ok(false),
            }
        }
        RegisterFactKind::StageCreation => {
            Ok(stage_row(txn, fact.name_id)?.is_some_and(|meta| meta.created == fact.stamp))
        }
        RegisterFactKind::RegisterDrop(_) | RegisterFactKind::CollectionDrop => Ok(false),
    }
}

// -- Swap register compaction --------------------------------------------------------------------------------------------

/// Rows removed by one swap register compaction pass.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct CompactOutcome {
    pub(crate) events_removed: usize,
    pub(crate) stages_removed: usize,
    pub(crate) names_removed: usize,
    pub(crate) register_drops_removed: usize,
}

impl CompactOutcome {
    pub(crate) fn is_empty(&self) -> bool {
        self.events_removed == 0
            && self.stages_removed == 0
            && self.names_removed == 0
            && self.register_drops_removed == 0
    }
}

struct CompactionSnapshot {
    live_collections: std::collections::HashSet<(String, String)>,
    stages: Vec<(CollectionId, StageRow)>,
    register_rows: std::collections::BTreeMap<CollectionId, Vec<(Stamp, RegisterEvent)>>,
    parked_rows: std::collections::BTreeMap<CollectionId, Vec<(Stamp, RegisterEvent)>>,
    names_map: std::collections::HashMap<CollectionId, (String, String, String)>,
    register_drops: Vec<(CollectionId, Stamp)>,
    post_ids: std::collections::HashSet<CollectionId>,
}

struct CompactionPlan {
    events_to_delete: Vec<(CollectionId, Stamp)>,
    drops_to_delete: Vec<(CollectionId, Stamp)>,
    late_from_to_ensure: Vec<(CollectionId, Stamp, String, String)>,
    stages_to_delete: Vec<CollectionId>,
    names_to_delete: Vec<CollectionId>,
    compacted_physicals: Vec<(String, String)>,
    affected_logicals: Vec<(String, String)>,
    drop_compacted_logicals: Vec<(String, String)>,
}

impl CompactionPlan {
    fn is_empty(&self) -> bool {
        self.events_to_delete.is_empty()
            && self.stages_to_delete.is_empty()
            && self.names_to_delete.is_empty()
    }
}

fn read_register_table_grouped(
    table: &impl ReadableTable<&'static [u8], &'static [u8]>,
) -> Result<std::collections::BTreeMap<CollectionId, Vec<(Stamp, RegisterEvent)>>> {
    let mut grouped: std::collections::BTreeMap<CollectionId, Vec<(Stamp, RegisterEvent)>> =
        Default::default();
    for row in table.iter()? {
        let (key, value) = row?;
        let key = key.value();
        if key.len() != ROW_KEY_LEN {
            return Err(corrupt("a register row key of the wrong length"));
        }
        let id = CollectionId(u64::from_be_bytes(key[..8].try_into().expect("8 bytes")));
        let stamp = crate::codec::decode_oplog_key(&key[8..])?;
        let event = RegisterEvent::decode(value.value()).map_err(|e| corrupt(&e.to_string()))?;
        grouped.entry(id).or_default().push((stamp, event));
    }
    Ok(grouped)
}

fn read_stages_all(
    table: &impl ReadableTable<&'static [u8], &'static [u8]>,
) -> Result<Vec<(CollectionId, StageRow)>> {
    let mut out = Vec::new();
    for row in table.iter()? {
        let (key, value) = row?;
        let key = key.value();
        let stage = stage_row_meta(key, value.value()).map_err(corrupt)?;
        let id = CollectionId(u64::from_be_bytes(key.try_into().expect("8 bytes")));
        out.push((id, stage));
    }
    Ok(out)
}

fn read_names_all(
    table: &impl ReadableTable<&'static [u8], &'static [u8]>,
) -> Result<std::collections::HashMap<CollectionId, (String, String, String)>> {
    let mut out = std::collections::HashMap::new();
    for row in table.iter()? {
        let (key, value) = row?;
        let key = key.value();
        let (db, logical, physical) = names_of(key, value.value()).map_err(corrupt)?;
        let id = CollectionId(u64::from_be_bytes(key.try_into().expect("8 bytes")));
        out.insert(id, (db, logical, physical));
    }
    Ok(out)
}

fn read_post_ids(
    table: &impl ReadableTable<&'static [u8], &'static [u8]>,
) -> Result<std::collections::HashSet<CollectionId>> {
    let mut out = std::collections::HashSet::new();
    for row in table.iter()? {
        let (key, _) = row?;
        if let Ok(bytes) = <[u8; 8]>::try_from(key.value()) {
            out.insert(CollectionId(u64::from_be_bytes(bytes)));
        }
    }
    Ok(out)
}

fn read_live_collections(
    table: &impl ReadableTable<(&'static str, &'static str), &'static [u8]>,
) -> Result<std::collections::HashSet<(String, String)>> {
    let mut out = std::collections::HashSet::new();
    for row in table.iter()? {
        let (key, _) = row?;
        let (db, name) = key.value();
        out.insert((db.to_string(), name.to_string()));
    }
    Ok(out)
}

fn snapshot_for_compaction_read(txn: &redb::ReadTransaction) -> Result<CompactionSnapshot> {
    let live_collections = read_live_collections(&txn.open_table(tables::COLLECTIONS)?)?;
    let stages = match txn.open_table(tables::REGISTER_STAGES) {
        Ok(table) => read_stages_all(&table)?,
        Err(redb::TableError::TableDoesNotExist(_)) => Vec::new(),
        Err(e) => return Err(e.into()),
    };
    let register_rows = match txn.open_table(tables::REGISTER) {
        Ok(table) => read_register_table_grouped(&table)?,
        Err(redb::TableError::TableDoesNotExist(_)) => Default::default(),
        Err(e) => return Err(e.into()),
    };
    let parked_rows = match txn.open_table(tables::REGISTER_INFO) {
        Ok(table) => read_register_table_grouped(&table)?,
        Err(redb::TableError::TableDoesNotExist(_)) => Default::default(),
        Err(e) => return Err(e.into()),
    };
    let names_map = match txn.open_table(tables::REGISTER_NAMES) {
        Ok(table) => read_names_all(&table)?,
        Err(redb::TableError::TableDoesNotExist(_)) => Default::default(),
        Err(e) => return Err(e.into()),
    };
    let register_drops = crate::ended_marks::register_drop_keys_read(txn)?;
    let post_ids = match txn.open_table(tables::REGISTER_POST) {
        Ok(table) => read_post_ids(&table)?,
        Err(redb::TableError::TableDoesNotExist(_)) => Default::default(),
        Err(e) => return Err(e.into()),
    };
    Ok(CompactionSnapshot {
        live_collections,
        stages,
        register_rows,
        parked_rows,
        names_map,
        register_drops,
        post_ids,
    })
}

fn snapshot_for_compaction_write(txn: &redb::WriteTransaction) -> Result<CompactionSnapshot> {
    let live_collections = read_live_collections(&txn.open_table(tables::COLLECTIONS)?)?;
    let stages = read_stages_all(&txn.open_table(tables::REGISTER_STAGES)?)?;
    let register_rows = read_register_table_grouped(&txn.open_table(tables::REGISTER)?)?;
    let parked_rows = read_register_table_grouped(&txn.open_table(tables::REGISTER_INFO)?)?;
    let names_map = if names_table_exists(txn)? {
        read_names_all(&txn.open_table(tables::REGISTER_NAMES)?)?
    } else {
        Default::default()
    };
    let register_drops = crate::ended_marks::register_drop_keys(txn)?;
    let post_ids = read_post_ids(&txn.open_table(tables::REGISTER_POST)?)?;
    Ok(CompactionSnapshot {
        live_collections,
        stages,
        register_rows,
        parked_rows,
        names_map,
        register_drops,
        post_ids,
    })
}

fn plan_compaction(
    snap: &CompactionSnapshot,
    tombstone_cutoff: Hlc,
    max_clock_skew_ms: u64,
    owed_ids: &std::collections::HashSet<CollectionId>,
    pending_loss_ids: &std::collections::HashSet<CollectionId>,
    has_drop_fact: impl Fn(CollectionId, &Stamp) -> Result<bool>,
) -> Result<CompactionPlan> {
    use kimmy_core::register_state::Ready;

    let mut stage_meta_by_db_phys: std::collections::HashMap<(&str, &str), StageMeta> =
        Default::default();
    let mut logical_names_by_id: std::collections::HashMap<CollectionId, (String, String)> =
        Default::default();

    for (id, (db, logical, physical)) in &snap.names_map {
        if logical == physical {
            logical_names_by_id.insert(*id, (db.clone(), logical.clone()));
        }
    }
    for (_, stage) in &snap.stages {
        stage_meta_by_db_phys.insert((stage.db.as_str(), stage.physical.as_str()), stage.meta);
        if let Some(logical) = kimmy_core::swap::logical_of_stage(&stage.physical) {
            logical_names_by_id
                .entry(CollectionId::derive(&stage.db, logical))
                .or_insert_with(|| (stage.db.clone(), logical.to_string()));
        }
    }
    for (db, name) in &snap.live_collections {
        logical_names_by_id
            .entry(CollectionId::derive(db, name))
            .or_insert_with(|| (db.clone(), name.clone()));
        if let Some(logical) = kimmy_core::swap::logical_of_stage(name)
            .or_else(|| kimmy_core::logical_of_recreation(name))
        {
            logical_names_by_id
                .entry(CollectionId::derive(db, logical))
                .or_insert_with(|| (db.clone(), logical.to_string()));
        }
    }

    let mut events_to_delete: Vec<(CollectionId, Stamp)> = Vec::new();
    let mut drops_to_delete: Vec<(CollectionId, Stamp)> = Vec::new();
    let mut late_from_to_ensure: Vec<(CollectionId, Stamp, String, String)> = Vec::new();
    let mut compacted_physicals: Vec<(String, String)> = Vec::new();
    let mut affected_logicals: Vec<(String, String)> = Vec::new();
    let mut drop_compacted_logicals: Vec<(String, String)> = Vec::new();

    for (logical_id, raw_events) in &snap.register_rows {
        let Some((db, logical)) = logical_names_by_id.get(logical_id).cloned() else {
            continue;
        };
        let timeline = timeline_from(raw_events.clone(), &logical, |event| match event {
            RegisterEvent::Bind { physical } => {
                Ok(stage_meta_by_db_phys.get(&(db.as_str(), physical.as_str())).copied())
            }
            RegisterEvent::Create { .. } | RegisterEvent::LogicalDrop => Ok(None),
        })?;
        let visible = timeline.visible(|physical| {
            if snap.live_collections.contains(&(db.clone(), physical.to_string())) {
                Ready::Alive
            } else {
                Ready::Buried
            }
        });
        let Some(cur_stamp) = visible.stamp().copied() else {
            continue;
        };
        let events = timeline.events();
        let Some(k) = events.iter().position(|(stamp, _)| *stamp == cur_stamp) else {
            continue;
        };
        let mut compacted_any = false;
        let mut compacted_drop = false;
        for i in 0..k {
            let (stamp_i, event_i) = &events[i];
            let (stamp_next, _) = &events[i + 1];
            if !(stamp_i.hlc < tombstone_cutoff && stamp_next.hlc < tombstone_cutoff) {
                break;
            }
            if i == 0 {
                let id_shadow = kimmy_core::vector_meta::shadow_name(&logical);
                let id_shadow_id = CollectionId::derive(&db, &id_shadow);
                if snap.live_collections.contains(&(db.clone(), logical.clone()))
                    || snap.live_collections.contains(&(db.clone(), id_shadow))
                    || owed_ids.contains(logical_id)
                    || owed_ids.contains(&id_shadow_id)
                    || pending_loss_ids.contains(logical_id)
                {
                    break;
                }
            }
            if let Some(physical) = event_i.physical() {
                let phys_id = CollectionId::derive(&db, physical);
                let shadow_name = kimmy_core::vector_meta::shadow_name(physical);
                let shadow_id = CollectionId::derive(&db, &shadow_name);
                if snap.live_collections.contains(&(db.clone(), physical.to_string()))
                    || snap.live_collections.contains(&(db.clone(), shadow_name))
                    || owed_ids.contains(&phys_id)
                    || owed_ids.contains(&shadow_id)
                    || pending_loss_ids.contains(&phys_id)
                {
                    break;
                }
                let superseded = timeline.superseded_at(physical).unwrap_or(*stamp_next);
                late_from_to_ensure.push((phys_id, superseded, db.clone(), logical.clone()));
                compacted_physicals.push((db.clone(), physical.to_string()));
            } else {
                // Do not compact a `LogicalDrop` while `DROP_FACTS` still holds it (either under
                // `logical_id` or `database_drop_id(db)`): the next settle pass reads `DROP_FACTS`
                // and would re-insert the compacted drop back into `REGISTER` and `REGISTER_DROPS`.
                if has_drop_fact(*logical_id, stamp_i)?
                    || has_drop_fact(kimmy_core::database_drop_id(&db), stamp_i)?
                {
                    break;
                }
                drops_to_delete.push((*logical_id, *stamp_i));
                compacted_drop = true;
            }
            if i == 0 {
                late_from_to_ensure.push((*logical_id, *stamp_i, db.clone(), logical.clone()));
            }
            events_to_delete.push((*logical_id, *stamp_i));
            compacted_any = true;
        }
        if compacted_any {
            affected_logicals.push((db.clone(), logical.clone()));
        }
        if compacted_drop {
            drop_compacted_logicals.push((db, logical));
        }
    }

    let deleted_events: std::collections::HashSet<(CollectionId, Stamp)> =
        events_to_delete.iter().copied().collect();
    let deleted_drops: std::collections::HashSet<(CollectionId, Stamp)> =
        drops_to_delete.iter().copied().collect();

    let mut kept_event_stages: std::collections::HashSet<(String, String)> = Default::default();
    let mut kept_event_recreations: std::collections::HashSet<(String, String)> =
        Default::default();
    let mut referenced_names: std::collections::HashSet<CollectionId> = Default::default();

    for (logical_id, rows) in &snap.register_rows {
        let db = logical_names_by_id.get(logical_id).map(|(db, _)| db.as_str());
        for (stamp, event) in rows {
            if deleted_events.contains(&(*logical_id, *stamp)) {
                continue;
            }
            referenced_names.insert(*logical_id);
            if let Some(db) = db {
                match event {
                    RegisterEvent::Bind { physical } => {
                        kept_event_stages.insert((db.to_string(), physical.clone()));
                        referenced_names.insert(CollectionId::derive(db, physical));
                    }
                    RegisterEvent::Create { physical } => {
                        kept_event_recreations.insert((db.to_string(), physical.clone()));
                        referenced_names.insert(CollectionId::derive(db, physical));
                    }
                    RegisterEvent::LogicalDrop => {}
                }
            }
        }
    }
    for (logical_id, rows) in &snap.parked_rows {
        let db = logical_names_by_id.get(logical_id).map(|(db, _)| db.as_str());
        for (_, event) in rows {
            referenced_names.insert(*logical_id);
            if let Some(db) = db {
                match event {
                    RegisterEvent::Bind { physical } => {
                        kept_event_stages.insert((db.to_string(), physical.clone()));
                        referenced_names.insert(CollectionId::derive(db, physical));
                    }
                    RegisterEvent::Create { physical } => {
                        kept_event_recreations.insert((db.to_string(), physical.clone()));
                        referenced_names.insert(CollectionId::derive(db, physical));
                    }
                    RegisterEvent::LogicalDrop => {}
                }
            }
        }
    }

    let mut stages_to_delete: Vec<CollectionId> = Vec::new();
    let mut kept_stage_ids: std::collections::HashSet<CollectionId> = Default::default();
    for (stage_id, stage_row) in &snap.stages {
        let deadline = stage_row.meta.info.effective_deadline(&stage_row.meta.created);
        let safe_after =
            Hlc::new(deadline.wall_ms.saturating_add(max_clock_skew_ms), deadline.counter);
        let shadow_name = kimmy_core::vector_meta::shadow_name(&stage_row.physical);
        let shadow_id = CollectionId::derive(&stage_row.db, &shadow_name);
        let compactable =
            !snap.live_collections.contains(&(stage_row.db.clone(), stage_row.physical.clone()))
                && !snap.live_collections.contains(&(stage_row.db.clone(), shadow_name))
                && !owed_ids.contains(stage_id)
                && !owed_ids.contains(&shadow_id)
                && !pending_loss_ids.contains(stage_id)
                && !kept_event_stages.contains(&(stage_row.db.clone(), stage_row.physical.clone()))
                && safe_after < tombstone_cutoff;
        if compactable {
            stages_to_delete.push(*stage_id);
            compacted_physicals.push((stage_row.db.clone(), stage_row.physical.clone()));
        } else {
            kept_stage_ids.insert(*stage_id);
            referenced_names.insert(*stage_id);
            if let Some(logical) = kimmy_core::swap::logical_of_stage(&stage_row.physical) {
                referenced_names.insert(CollectionId::derive(&stage_row.db, logical));
            }
        }
    }

    for (db, name) in &snap.live_collections {
        referenced_names.insert(CollectionId::derive(db, name));
        if let Some(logical) = kimmy_core::swap::logical_of_stage(name)
            .or_else(|| kimmy_core::logical_of_recreation(name))
        {
            referenced_names.insert(CollectionId::derive(db, logical));
        }
    }
    for (logical_id, stamp) in &snap.register_drops {
        if !deleted_drops.contains(&(*logical_id, *stamp)) {
            referenced_names.insert(*logical_id);
        }
    }
    for post_id in &snap.post_ids {
        referenced_names.insert(*post_id);
    }

    let mut names_to_delete: Vec<CollectionId> =
        snap.names_map.keys().copied().filter(|id| !referenced_names.contains(id)).collect();
    names_to_delete.sort_unstable_by_key(|id| id.0);

    compacted_physicals.retain(|(db, phys)| {
        let id = CollectionId::derive(db, phys);
        !kept_stage_ids.contains(&id)
            && !kept_event_stages.contains(&(db.clone(), phys.clone()))
            && !kept_event_recreations.contains(&(db.clone(), phys.clone()))
            && !snap.live_collections.contains(&(db.clone(), phys.clone()))
    });
    compacted_physicals.sort();
    compacted_physicals.dedup();

    Ok(CompactionPlan {
        events_to_delete,
        drops_to_delete,
        late_from_to_ensure,
        stages_to_delete,
        names_to_delete,
        compacted_physicals,
        affected_logicals,
        drop_compacted_logicals,
    })
}

/// Read-only cache over `tables::REGISTER` for filtering `OUT_LATE_FROM` rows during snapshot
/// carry and carry measurement: opens `tables::REGISTER` once and caches each logical name's
/// rows per `logical_id`.
pub(crate) struct DerivedLateFromCache {
    table: Option<redb::ReadOnlyTable<&'static [u8], &'static [u8]>>,
    rows_by_logical: std::collections::HashMap<CollectionId, Vec<(Stamp, RegisterEvent)>>,
}

impl DerivedLateFromCache {
    pub(crate) fn open(txn: &redb::ReadTransaction) -> Result<Self> {
        let table = match txn.open_table(tables::REGISTER) {
            Ok(table) => Some(table),
            Err(redb::TableError::TableDoesNotExist(_)) => None,
            Err(e) => return Err(e.into()),
        };
        Ok(Self { table, rows_by_logical: Default::default() })
    }

    /// Whether `tables::REGISTER` for `(db, logical)` already derives `OUT_LATE_FROM[physical]` at
    /// or below `superseded` (so a whole-database snapshot carrying `REGISTER` does not need to
    /// repeat this row in `RegisterCarry::late_from`). Returns `false` once compaction has removed
    /// the birth or superseding event from `REGISTER`.
    pub(crate) fn is_derived(
        &mut self,
        physical: CollectionId,
        db: &str,
        logical: &str,
        superseded: &Stamp,
    ) -> Result<bool> {
        let Some(table) = &self.table else {
            return Ok(false);
        };
        let logical_id = CollectionId::derive(db, logical);
        if let std::collections::hash_map::Entry::Vacant(slot) =
            self.rows_by_logical.entry(logical_id)
        {
            slot.insert(rows_in(table, logical_id)?);
        }
        let rows = &self.rows_by_logical[&logical_id];
        if physical == logical_id {
            return Ok(rows.first().is_some_and(|(stamp, _)| stamp <= superseded));
        }
        let Some(birth_idx) = rows.iter().position(|(_, event)| {
            event.physical().is_some_and(|p| CollectionId::derive(db, p) == physical)
        }) else {
            return Ok(false);
        };
        Ok(rows[birth_idx + 1..].iter().any(|(stamp, event)| {
            event.physical().is_none_or(|p| CollectionId::derive(db, p) != physical)
                && stamp <= superseded
        }))
    }
}

/// Fast read-only check for whether swap register compaction has any rows eligible to remove below
/// `tombstone_cutoff`, so an idle retention pass never takes the writer lock.
pub(crate) fn has_compactable_register_rows(
    txn: &redb::ReadTransaction,
    tombstone_cutoff: Hlc,
    max_clock_skew_ms: u64,
    owed_ids: &std::collections::HashSet<CollectionId>,
    pending_loss_ids: &std::collections::HashSet<CollectionId>,
) -> Result<bool> {
    if a_pull_is_in_flight_read(txn)? {
        return Ok(false);
    }
    let snap = snapshot_for_compaction_read(txn)?;
    let plan = plan_compaction(
        &snap,
        tombstone_cutoff,
        max_clock_skew_ms,
        owed_ids,
        pending_loss_ids,
        |scope, stamp| crate::ended_marks::has_fact_read(txn, scope, stamp),
    )?;
    Ok(!plan.is_empty())
}

/// Compact buried, superseded swap register history strictly below `tombstone_cutoff` inside the
/// caller's retention write transaction. Preserves `cur`, parked events, the floor event below
/// `tombstone_cutoff`, `OUT_LATE_FROM` for every compacted physical, alive/owed/pending physicals,
/// stage rows within `effective_deadline + max_clock_skew_ms`, and referenced `REGISTER_NAMES`.
pub(crate) fn compact_register_below(
    txn: &redb::WriteTransaction,
    tombstone_cutoff: Hlc,
    max_clock_skew_ms: u64,
    owed_ids: &std::collections::HashSet<CollectionId>,
    pending_loss_ids: &std::collections::HashSet<CollectionId>,
) -> Result<CompactOutcome> {
    if a_pull_is_in_flight_write(txn)? {
        return Ok(CompactOutcome::default());
    }
    let snap = snapshot_for_compaction_write(txn)?;
    let plan = plan_compaction(
        &snap,
        tombstone_cutoff,
        max_clock_skew_ms,
        owed_ids,
        pending_loss_ids,
        |scope, stamp| crate::ended_marks::has_fact_in_write_txn(txn, scope, stamp),
    )?;
    if plan.is_empty() {
        return Ok(CompactOutcome::default());
    }

    for (phys_id, superseded, db, logical) in &plan.late_from_to_ensure {
        crate::out_loss::ensure_late_from_in(txn, *phys_id, superseded, db, logical)?;
    }

    let mut outcome = CompactOutcome::default();
    if !plan.events_to_delete.is_empty() {
        let mut table = txn.open_table(tables::REGISTER)?;
        for (logical_id, stamp) in &plan.events_to_delete {
            if table.remove(row_key(*logical_id, stamp).as_slice())?.is_some() {
                outcome.events_removed += 1;
            }
        }
    }
    for (logical_id, stamp) in &plan.drops_to_delete {
        if crate::ended_marks::remove_register_drop_in(txn, *logical_id, stamp)? {
            outcome.register_drops_removed += 1;
        }
    }
    if !plan.stages_to_delete.is_empty() {
        let mut table = txn.open_table(tables::REGISTER_STAGES)?;
        for stage_id in &plan.stages_to_delete {
            if table.remove(stage_id.0.to_be_bytes().as_slice())?.is_some() {
                outcome.stages_removed += 1;
            }
        }
    }
    if !plan.names_to_delete.is_empty() && names_table_exists(txn)? {
        let mut table = txn.open_table(tables::REGISTER_NAMES)?;
        for id in &plan.names_to_delete {
            if table.remove(id.0.to_be_bytes().as_slice())?.is_some() {
                outcome.names_removed += 1;
            }
        }
    }
    for (db, physical) in &plan.compacted_physicals {
        let id = CollectionId::derive(db, physical);
        crate::ended_marks::clear_register_mark_in(txn, id)?;
        if !kimmy_core::vector_meta::is_shadow(physical) {
            let shadow = CollectionId::derive(db, &kimmy_core::vector_meta::shadow_name(physical));
            crate::ended_marks::clear_register_mark_in(txn, shadow)?;
        }
    }
    for (db, logical) in &plan.affected_logicals {
        let settled = crate::ended_marks::settle(txn, db, logical)?;
        for (id, stamp) in settled.ids {
            let abandoned = stage_row_named(txn, id)?.and_then(|row| row.abandoned);
            if stamp.is_none()
                && abandoned.is_some()
                && crate::ended_marks::register_mark_in_write(txn, id)? == abandoned
            {
                continue;
            }
            crate::ended_marks::set_register_mark_in(txn, id, stamp)?;
        }
    }
    for (db, logical) in &plan.drop_compacted_logicals {
        let tl = timeline(txn, db, logical)?;
        let visible = {
            let collections = txn.open_table(tables::COLLECTIONS)?;
            tl.visible(|p| {
                if collections.get((db.as_str(), p)).ok().flatten().is_some() {
                    kimmy_core::register_state::Ready::Alive
                } else {
                    kimmy_core::register_state::Ready::Buried
                }
            })
        };
        let newest_drop = tl
            .events()
            .iter()
            .filter(|(_, event)| event.physical().is_none())
            .map(|(stamp, _)| *stamp)
            .max();
        let newest_event = newest_stored_event(txn, db, logical)?;
        let row = VisibleRow::decided(&visible, newest_drop, newest_event);
        write_visible_row(txn, db, logical, &row)?;
    }

    Ok(outcome)
}
