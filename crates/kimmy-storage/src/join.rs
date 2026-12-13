//! The join of a physical's definitions into the physical that becomes visible (ADR-272, decision 6, rule 3; Q6.5-2).
//!
//! When the register's pass makes a physical `N` visible, by a binding or by a recreation, every physical it buries as bound out that is the
//! identity, or has its own binding or recreation in effect, held definitions that must not be lost with it: its indexes, the tombstones of
//! the indexes it dropped, and its validator. They are merged into `N` in the transaction of the flip, with their ORIGINAL stamps, by the one
//! rule a definition entry is judged by everywhere (the higher full stamp wins; a tie goes to the drop):
//!
//! - an index `N` lacks and the merge says is present is built over `N`'s documents by the one backfill a client's or a peer's creation runs;
//! - an index `N` holds and the merge says is dropped has its entries and its definition removed, and the tombstone is written under `N`'s id;
//! - an index both hold under one name with different definitions goes to the later creation stamp, as ADR-132 rules for a replicated create;
//! - every tombstone of the buried physical is written under `N`'s id (an index's id is derived from its name, so only the collection half of
//!   the key changes), and the validator goes by its stamp.
//!
//! What the buried physical held is READ BEFORE its burial: the burial removes the definition and leaves the tombstones, so a join that read
//! after it would still carry tombstones and lose every present definition. The merge is commutative, so the order in which one pass buries
//! two physicals does not matter. A flip never fails on a definition: a unique index the documents violate is built in full and the
//! violations are reported once the commit has landed, never minted inside a transaction that can still abort.

use kimmy_core::{CollectionId, Hlc, OplogEntry, Stamp};
use redb::ReadableTable;

use crate::WalkScope;
use crate::engine::{Engine, WriteTxn};
use crate::error::Result;
use crate::index::{self, UniqueViolation};
use crate::meta::{CollectionMeta, IndexMeta};
use crate::tables;
use crate::walk::open_walk_table_in;

/// What [`Engine::adopt_definition_floor`] did when adopting a higher `definition_floor`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FloorAdopted {
    /// Whether the collection's `definition_floor` rose (`false` when the collection was absent
    /// or already held a floor at or above the offered one).
    pub raised: bool,
    /// Names of indexes removed because they were stamped at or below the adopted floor.
    pub indexes_removed: Vec<String>,
    /// Whether a validator was removed because it was changed at or below the adopted floor.
    pub validator_removed: bool,
}

/// What a flip's joins leave for after the commit: the violations their builds found, the `unkeyedDocument` entries they appended (durable
/// with the flip, published once it is), and how many documents they filed unkeyed.
#[derive(Default)]
pub(crate) struct JoinedPost {
    pub(crate) violations: Vec<(CollectionMeta, Vec<UniqueViolation>)>,
    pub(crate) unkeyed: Vec<OplogEntry>,
    pub(crate) unkeyed_count: u64,
}

/// What a join takes from: the definitions of a physical as read before it is buried, or the post-drop row of a name (Q6.5-2, B2). Plain
/// data, so the one join serves both.
pub(crate) struct Held {
    /// The database the definitions belong to.
    pub(crate) db: String,
    /// The collection they were held by, which the join never merges into itself; `None` for the post-drop row.
    pub(crate) id: Option<CollectionId>,
    /// The indexes, each with its creation stamp.
    pub(crate) indexes: Vec<IndexMeta>,
    /// The index tombstones: `(index id, stamp of the drop)`.
    pub(crate) tombstones: Vec<(u32, Stamp)>,
    /// The validator and the stamp of its latest change.
    pub(crate) validator: Option<kimmy_core::ValidatorSpec>,
    pub(crate) validator_changed: Option<Stamp>,
    /// The definition floor the physical that takes this passes on: the greatest of the old physical's incarnation floor, its own
    /// definition floor and the `hlc` of the tombstone its id held (`None` when it had none of them).
    pub(crate) definition_floor: Option<Hlc>,
}

impl Engine {
    /// The index tombstones recorded under the collection `id`, as `(index id, stamp of the drop)`.
    pub(crate) fn tombstones_of(txn: &WriteTxn<'_>, id: CollectionId) -> Result<Vec<(u32, Stamp)>> {
        let dropped = txn.open_table(tables::INDEXES_DROPPED)?;
        let mut out = Vec::new();
        for row in dropped.range((id.0, 0u32)..=(id.0, u32::MAX))? {
            let (key, value) = row?;
            out.push((key.value().1, crate::codec::decode_oplog_key(value.value())?));
        }
        Ok(out)
    }

    /// Read what `meta`'s physical holds, before it is buried.
    pub(crate) fn read_held(txn: &WriteTxn<'_>, meta: CollectionMeta) -> Result<Held> {
        let tombstones = Self::tombstones_of(txn, meta.id)?;
        // The tombstone the id holds NOW: the burial that follows moves it to the binding's stamp, which is not a boundary of the life
        let dropped = crate::ended_marks::definition_floor_at(txn, meta.id)?;
        let definition_floor =
            [meta.floor_in_force(), meta.definition_floor, dropped].into_iter().flatten().max();
        Ok(Held {
            db: meta.db,
            id: Some(meta.id),
            indexes: meta.indexes,
            tombstones,
            validator: meta.validator,
            validator_changed: meta.validator_changed,
            definition_floor,
        })
    }

    /// Merge what `held` held into the physical named `into` (the one that just became visible), in `txn`. `floor` is the newest logical drop
    /// in effect, if any: a definition stamped at or below its `hlc` belongs to the dropped life and is not carried.
    pub(crate) fn join_definitions_in_txn(
        &self,
        txn: &WriteTxn<'_>,
        into: &str,
        held: &Held,
        floor: Option<Hlc>,
    ) -> Result<()> {
        let db = held.db.as_str();
        let mut n: CollectionMeta = {
            let collections = txn.open_table(tables::COLLECTIONS)?;
            let Some(row) = collections.get((db, into))? else { return Ok(()) };
            serde_json::from_slice(row.value())?
        };
        if held.id == Some(n.id) {
            return Ok(());
        }
        // what is carried is above the logical drop in effect and above the boundary of the life the definitions come from
        let floor = [floor, held.definition_floor].into_iter().flatten().max();
        let above = |stamp: &Stamp| floor.is_none_or(|f| stamp.hlc > f);
        let n_tombs = Self::tombstones_of(txn, n.id)?;
        let tomb_of =
            |tombs: &[(u32, Stamp)], id: u32| tombs.iter().find(|(i, _)| *i == id).map(|(_, s)| *s);

        // every index id either physical holds or has a tombstone for
        let mut ids: Vec<u32> = held.indexes.iter().map(|i| i.id).collect();
        ids.extend(n.indexes.iter().map(|i| i.id));
        ids.extend(held.tombstones.iter().map(|(i, _)| *i));
        ids.extend(n_tombs.iter().map(|(i, _)| *i));
        ids.sort_unstable();
        ids.dedup();

        let fill = self.walk(WalkScope::Background);
        let mut post = JoinedPost::default();
        let mut built: Vec<(IndexMeta, Vec<UniqueViolation>)> = Vec::new();
        for id in ids {
            let q_def = held
                .indexes
                .iter()
                .find(|i| i.id == id)
                .filter(|i| i.created.as_ref().is_none_or(&above))
                .cloned();
            let q_tomb = tomb_of(&held.tombstones, id).filter(|s| above(s));
            let n_def = n.index_by_id(id).cloned();
            let n_tomb = tomb_of(&n_tombs, id);
            let drop = match (q_tomb, n_tomb) {
                (Some(a), Some(b)) => Some(a.max(b)),
                (a, b) => a.or(b),
            };
            // which definition stands, if any: the same definition keeps the later stamp; two that differ go to the later creation
            // stamp; one with no stamp cannot arbitrate, and the physical's own is kept
            let winner: Option<(IndexMeta, bool)> = match (&q_def, &n_def) {
                (Some(q), Some(n_def)) if q.differences(n_def).is_empty() => {
                    let mut kept = n_def.clone();
                    if let (Some(qc), Some(nc)) = (q.created, n_def.created)
                        && qc > nc
                    {
                        kept.created = Some(qc);
                    }
                    Some((kept, false))
                }
                (Some(q), Some(n_def)) => match (q.created, n_def.created) {
                    (Some(qc), Some(nc)) if qc > nc => Some((q.clone(), true)),
                    _ => Some((n_def.clone(), false)),
                },
                (Some(q), None) => Some((q.clone(), true)),
                (None, Some(n_def)) => Some((n_def.clone(), false)),
                (None, None) => None,
            };
            // a drop at or above the winning creation, or one that meets a creation with no stamp, ends it
            let ended = match (&winner, drop) {
                (Some((w, _)), Some(d)) => w.created.is_none_or(|c| d >= c),
                (None, Some(_)) => true,
                (_, None) => false,
            };
            if ended {
                if n_def.is_some() {
                    {
                        let mut entries = open_walk_table_in(txn, tables::INDEX_ENTRIES, fill)?;
                        index::clear_index_entries(&mut entries, index::index_id_range(n.id, id))?;
                    }
                    n.indexes.retain(|i| i.id != id);
                }
                if let Some(d) = drop {
                    Self::record_index_drop_in_txn(txn, n.id, id, d)?;
                }
                continue;
            }
            // the tombstones below the standing creation are carried all the same: the merge keeps the newer under `N`'s id
            if let Some(t) = q_tomb {
                Self::record_index_drop_in_txn(txn, n.id, id, t)?;
            }
            let Some((winning, needs_build)) = winner else { continue };
            if !needs_build {
                if let Some(slot) = n.indexes.iter_mut().find(|i| i.id == id) {
                    slot.created = winning.created;
                }
                continue;
            }
            if n_def.is_some() {
                {
                    let mut entries = open_walk_table_in(txn, tables::INDEX_ENTRIES, fill)?;
                    index::clear_index_entries(&mut entries, index::index_id_range(n.id, id))?;
                }
                n.indexes.retain(|i| i.id != id);
            }
            let mut index = winning;
            let (observed, violations, unkeyed) =
                self.backfill_index_in_txn(txn, fill, n.id, &index, false)?;
            index.multikey = observed;
            if !unkeyed.is_empty() {
                post.unkeyed_count += unkeyed.len() as u64;
                post.unkeyed.extend(
                    self.append_unkeyed(
                        txn,
                        unkeyed
                            .iter()
                            .map(|(doc, cause)| {
                                let detail = kimmy_core::UnkeyedDocumentDetail {
                                    index: index.name.clone(),
                                    id: doc.clone(),
                                    reason: cause.as_str().to_string(),
                                };
                                (n.id, detail)
                            })
                            .collect(),
                    )?,
                );
            }
            Self::clear_refusal_hints_for_in(
                txn,
                n.id,
                &crate::definition_digest::DefinitionKey::index(&index.name),
            )?;
            n.indexes.push(index.clone());
            if !violations.is_empty() {
                built.push((index, violations));
            }
        }

        // the validator goes by the later stamp, a removal included
        if let Some(q_changed) = held.validator_changed.filter(|s| above(s))
            && n.validator_changed.is_none_or(|c| q_changed > c)
        {
            n.validator = held.validator.clone();
            n.validator_changed = Some(q_changed);
        }

        // the boundary goes with the definitions: `N` judges a definition of the life it replaces as that life's physical did
        n.definition_floor =
            [n.definition_floor, held.definition_floor].into_iter().flatten().max();
        Self::put_collection_meta(txn, &n)?;
        for (_, violations) in built {
            post.violations.push((n.clone(), violations));
        }
        let mut joined = txn.joined.lock();
        joined.violations.extend(post.violations);
        joined.unkeyed.extend(post.unkeyed);
        joined.unkeyed_count += post.unkeyed_count;
        Ok(())
    }
}

impl crate::register::PostRow {
    /// The row as the data a join takes from.
    pub(crate) fn into_held(self, db: &str) -> Held {
        Held {
            db: db.to_string(),
            id: None,
            indexes: self.indexes,
            tombstones: self.tombstones,
            validator: self.validator,
            validator_changed: self.validator_changed,
            definition_floor: self.definition_floor,
        }
    }
}

/// A definition entry, as the post-drop row takes it.
pub(crate) enum Definition<'a> {
    /// A creation of an index (its stamp is the entry's).
    Index(&'a IndexMeta),
    /// A drop of the index of this name.
    DropIndex(&'a str),
    /// A validator change, its removal included.
    Validator(&'a Option<kimmy_core::ValidatorSpec>),
}

/// What became of a definition entry for a name that has no collection to apply to.
pub(crate) enum Absent {
    /// The name is not a swapped name with a logical drop in effect: today's answer, an unknown collection, stands.
    NotSwapped,
    /// Stamped at or below the logical drop: the dropped life's, history.
    History,
    /// Merged into the name's post-drop row.
    Written,
}

impl Engine {
    /// A definition made to a swapped name that a logical drop in effect has made absent (ADR-272, decision 6; Q6.5-2): stamped above the drop
    /// it merges into the name's post-drop row, in a transaction of its own as every definition arm applies (the merge replaces per name and
    /// stamp, so an apply delivered again leaves the row as after one delivery); at or below it, it is history. A name that is not a swapped
    /// name with a drop in effect (no register event, or the newest drop only parked, so that the name still answers) is
    /// [`Absent::NotSwapped`] and the caller does what it did before.
    pub(crate) fn definition_for_an_absent_swapped_name(
        &self,
        db: &str,
        logical: &str,
        definition: Definition<'_>,
        stamp: Stamp,
    ) -> Result<Absent> {
        use kimmy_core::register_state::Visible;
        let txn = self.begin_write(crate::engine::WriterHolder::Ddl)?;
        let (timeline, ready) = Self::register_view_in_txn(&txn, db, logical)?;
        let visible = timeline.visible(|p| {
            ready.get(p).copied().unwrap_or(kimmy_core::register_state::Ready::Buried)
        });
        let Visible::Dropped { stamp: dropped } = visible else {
            txn.abort()?;
            return Ok(Absent::NotSwapped);
        };
        if stamp.hlc <= dropped.hlc {
            txn.abort()?;
            return Ok(Absent::History);
        }
        let mut row = crate::register::post_row(&txn, db, logical)?.unwrap_or_default();
        let floor = Some(dropped.hlc);
        match definition {
            Definition::Index(index) => {
                let mut index = index.clone();
                index.created = Some(stamp);
                row.merge(std::slice::from_ref(&index), &[], None, floor);
            }
            Definition::DropIndex(name) => {
                row.merge(&[], &[(IndexMeta::derive_id(name), stamp)], None, floor);
            }
            Definition::Validator(spec) => row.merge(&[], &[], Some((spec, stamp)), floor),
        }
        crate::register::write_post_row(&txn, db, logical, &row)?;
        txn.commit()?;
        Ok(Absent::Written)
    }

    /// Adopt the definition floor `floor` carried by a snapshot page or definition probe, which the
    /// caller has held to what the sender's coverage or cut names (ADR-163). The clock passes it
    /// first, as it passes an incarnation floor: a definition this member minted below an adopted
    /// floor would be history here and on no other member. Then, in one transaction, the physical's
    /// definition floor is raised to it if it is higher than the one held (never lowered, never the
    /// incarnation floor), and what the physical already holds at or below it is floored as the flip
    /// floors a new physical: the index definitions, with their entry rows, and a validator. No
    /// index tombstone is written: the floor itself makes an entry at or below it history
    /// (`definition_of_an_ended_life`). Nothing is done for a physical this member does not hold or
    /// one whose floor is already at or above `floor`.
    pub fn adopt_definition_floor(
        &self,
        db: &str,
        physical: &str,
        floor: Hlc,
    ) -> Result<FloorAdopted> {
        self.witness_hlc(floor);
        let txn = self.begin_write(crate::engine::WriterHolder::Ddl)?;
        let held: Option<CollectionMeta> = {
            let collections = txn.open_table(tables::COLLECTIONS)?;
            collections
                .get((db, physical))?
                .map(|row| serde_json::from_slice(row.value()))
                .transpose()?
        };
        let Some(mut meta) = held else {
            txn.abort()?;
            return Ok(FloorAdopted::default());
        };
        if meta.definition_floor.is_some_and(|own| own >= floor) {
            txn.abort()?;
            return Ok(FloorAdopted::default());
        }
        meta.definition_floor = Some(floor);
        Self::put_collection_meta(&txn, &meta)?;
        let (indexes_removed, validator_removed) =
            self.floor_definitions_in_txn(&txn, db, physical, floor)?;
        txn.commit()?;
        Ok(FloorAdopted { raised: true, indexes_removed, validator_removed })
    }

    /// Raise the definition floor of every swapped name settled in `txn` to the fold's `L*` (raise-only, never lowers),
    /// flooring held definitions at or below `L*` in the SAME transaction (`floor_definitions_in_txn`).
    ///
    /// - When the name serves a stage or recreation, raises that physical's `definition_floor` and floors its held
    ///   definitions.
    /// - When the name serves nothing (reads dropped, with no standing bound/recreated physical or identity), raises the
    ///   post-drop row's `definition_floor` and floors definitions held in that row.
    ///
    /// Returns `true` if any collection's metadata row was updated (so the commit bumps `collections_generation`).
    pub(crate) fn raise_definition_floors_in_txn(
        &self,
        txn: &WriteTxn<'_>,
        floors: &[crate::ended_marks::SettledFloor],
    ) -> Result<bool> {
        use kimmy_core::register_function::Serves;
        use kimmy_core::register_state::{Ready, Visible};
        let mut changed_collections = false;
        for settled in floors {
            match &settled.serves {
                Serves::Stage(physical) | Serves::Recreation(physical) => {
                    let held: Option<CollectionMeta> = {
                        let collections = txn.open_table(tables::COLLECTIONS)?;
                        collections
                            .get((settled.db.as_str(), physical.as_str()))?
                            .map(|row| serde_json::from_slice(row.value()))
                            .transpose()?
                    };
                    let Some(mut meta) = held else { continue };
                    if meta.definition_floor.is_some_and(|own| own >= settled.floor) {
                        continue;
                    }
                    self.witness_hlc(settled.floor);
                    meta.definition_floor = Some(settled.floor);
                    Self::put_collection_meta(txn, &meta)?;
                    let _ =
                        self.floor_definitions_in_txn(txn, &settled.db, physical, settled.floor)?;
                    changed_collections = true;
                }
                Serves::Absent => {
                    // Check actual visibility in this transaction:
                    // - `fold_of_what_is_held` does not feed plain `Create` facts, so an identity standing with an
                    //   unbound stage still folds to `Serves::Absent`; do not write a post-drop row while the identity
                    //   stands.
                    // - During `record_database_tombstone` (before `bury_under_database_tombstones` buries the ended
                    //   physical in the next commit), a `Bound`/`Created` physical may transiently still stand in
                    //   `COLLECTIONS`; `check_restored` forbids a post-drop row beside a standing visible physical, and
                    //   the burial commit notes the name and writes the post-drop row once it is gone.
                    let (timeline, ready) =
                        Self::register_view_in_txn(txn, &settled.db, &settled.logical)?;
                    let visible =
                        timeline.visible(|p| ready.get(p).copied().unwrap_or(Ready::Buried));
                    let standing = match &visible {
                        Visible::Bound { .. } | Visible::Created { .. } => true,
                        Visible::Dropped { .. } => false,
                        Visible::Identity => {
                            let collections = txn.open_table(tables::COLLECTIONS)?;
                            collections
                                .get((settled.db.as_str(), settled.logical.as_str()))?
                                .is_some()
                        }
                    };
                    if standing {
                        continue;
                    }
                    let mut row = crate::register::post_row(txn, &settled.db, &settled.logical)?
                        .unwrap_or_default();
                    if row.definition_floor.is_some_and(|own| own >= settled.floor) {
                        continue;
                    }
                    row.floor(settled.floor);
                    row.definition_floor = Some(settled.floor);
                    crate::register::write_post_row(txn, &settled.db, &settled.logical, &row)?;
                }
                Serves::Identity => {}
            }
        }
        Ok(changed_collections)
    }

    /// Remove from `physical` every index (with its entries) and validator stamped at or below `floor`.
    ///
    /// No index tombstone is written to `INDEXES_DROPPED` on any route (flip, late drop commit, or snapshot page adoption):
    /// `definition_floor` itself makes every definition stamped at or below it history (`definition_of_an_ended_life`), no
    /// change stream or oplog consumer reads `INDEXES_DROPPED`, and keeping `INDEXES_DROPPED` free of synthetic tombstones
    /// ensures members that met a drop before a flip, after a flip, or via a snapshot page hold identical index tombstones.
    pub(crate) fn floor_definitions_in_txn(
        &self,
        txn: &WriteTxn<'_>,
        db: &str,
        physical: &str,
        floor: Hlc,
    ) -> Result<(Vec<String>, bool)> {
        let mut n: CollectionMeta = {
            let collections = txn.open_table(tables::COLLECTIONS)?;
            let Some(row) = collections.get((db, physical))? else {
                return Ok((Vec::new(), false));
            };
            serde_json::from_slice(row.value())?
        };
        let fill = self.walk(WalkScope::Background);
        let mut ended_ids: Vec<u32> = Vec::new();
        let mut ended_names: Vec<String> = Vec::new();
        for index in &n.indexes {
            if index.created.is_none_or(|c| c.hlc <= floor) {
                ended_ids.push(index.id);
                ended_names.push(index.name.clone());
            }
        }
        let validator_ended =
            n.validator_changed.is_none_or(|c| c.hlc <= floor) && n.validator.is_some();
        if ended_ids.is_empty() && !validator_ended {
            return Ok((Vec::new(), false));
        }
        for id in &ended_ids {
            let mut entries = open_walk_table_in(txn, tables::INDEX_ENTRIES, fill)?;
            index::clear_index_entries(&mut entries, index::index_id_range(n.id, *id))?;
        }
        n.indexes.retain(|i| !ended_ids.contains(&i.id));
        if validator_ended {
            n.validator = None;
            n.validator_changed = None;
        }
        Self::put_collection_meta(txn, &n)?;
        Ok((ended_names, validator_ended))
    }
}
