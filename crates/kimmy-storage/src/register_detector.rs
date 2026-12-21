//! Storage-layer read-only register divergence detector.
//!
//! Computes the covered register fact sets and per-database hashes at a cut and drop bound,
//! answers per-fact status queries (with the serving-vector coverage gate for drops), and
//! classifies what the asker lacks given a responder's reply and per-peer passed-mark state.
//!
//! Every public read entry point runs inside a single [`redb::ReadTransaction`] and never reads
//! ended marks (`by_register`, `by_database`, `by_parent`, `by_floor`): ended marks are derived
//! member-local state, never recorded facts.

use std::collections::{BTreeMap, BTreeSet};

use kimmy_core::{CollectionId, Hlc, RegisterEvent, Stamp, VersionVector, database_drop_id};
use redb::{ReadableDatabase, ReadableTable};
use serde::{Deserialize, Serialize};

use crate::ended_marks::{self, DropFact};
use crate::engine::Engine;
use crate::error::{Result, StorageError};
use crate::meta::CollectionMeta;
use crate::register::{self, DetectorRegisterSnapshot};
use crate::tables;

/// The empty-set hash for a database's uncollected or drops part.
pub const EMPTY_FACT_HASH: [u8; 16] = [
    0x6b, 0x69, 0x6d, 0x6d, 0x79, 0x2d, 0x65, 0x6d, 0x70, 0x74, 0x79, 0x2d, 0x66, 0x61, 0x63, 0x74,
];

const HASH_DOMAIN_UNCOLLECTED: &[u8] = b"kimmy-register-facts-v1\0uncollected\0";
const HASH_DOMAIN_DROPS: &[u8] = b"kimmy-register-facts-v1\0drops\0";
const HASH_DOMAIN_STATE: &[u8] = b"kimmy-register-state-v1\0";

/// Which kind of drop a register drop row represents.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum RegisterDropKind {
    /// A collection drop that is a register event for a swapped name.
    Drop,
    /// A database drop that is a register event for a swapped name.
    DatabaseDrop,
}

/// The kind of a covered register fact, chosen strictly by the fact's own kind as written
/// (never by what the register function made of it).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum RegisterFactKind {
    /// A stage binding (`RegisterEvent::Bind`) under its logical collection id.
    Binding,
    /// A recreation (`RegisterEvent::Create`) under its logical collection id.
    Recreation,
    /// A stage creation (`REGISTER_STAGES`) under the stage physical's collection id.
    StageCreation,
    /// A register drop row (`REGISTER_DROPS`, uncollected) under its logical collection id.
    RegisterDrop(RegisterDropKind),
    /// A collected drop fact (`DROP_FACTS` or a logical collection drop) under the collection
    /// or database-drop id.
    CollectionDrop,
}

impl RegisterFactKind {
    /// Whether this kind is subject to the tombstone-horizon drop bound.
    pub fn is_collected(self) -> bool {
        matches!(self, Self::CollectionDrop)
    }

    /// Whether this kind is uncollected (compared at any age regardless of the drop bound).
    pub fn is_uncollected(self) -> bool {
        !self.is_collected()
    }

    fn hash_tag(self) -> u8 {
        match self {
            Self::Binding => 1,
            Self::Recreation => 2,
            Self::StageCreation => 3,
            Self::RegisterDrop(RegisterDropKind::Drop) => 4,
            Self::RegisterDrop(RegisterDropKind::DatabaseDrop) => 5,
            Self::CollectionDrop => 6,
        }
    }
}

/// Canonical identity of one covered register fact.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RegisterFact {
    /// Logical collection id (for `Binding`, `Recreation`, `RegisterDrop`), stage physical id
    /// (for `StageCreation`), or collection / database-drop id (for `CollectionDrop`).
    pub name_id: CollectionId,
    /// The fact's stamp as written.
    pub stamp: Stamp,
    /// The fact's own kind as written.
    pub kind: RegisterFactKind,
}

/// One fact returned in a responder's differing-database list.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ListedRegisterFact {
    /// Canonical identity of the fact.
    pub fact: RegisterFact,
    /// True when the responder holds this fact parked in `REGISTER_INFO`.
    pub parked: bool,
    /// For a `Binding`, the bound stage's creation stamp when the responder holds its stage row.
    pub stage_created: Option<Stamp>,
}

/// Per-fact status answered by a peer in the same read transaction as its fact hashes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RegisterFactAnswer {
    /// Recorded unparked on the peer (and, for a `CollectionDrop`, covered by the peer's serving
    /// vector so its pages can bring it).
    RecordedUnparked,
    /// Recorded parked in `REGISTER_INFO` on the peer.
    RecordedParked,
    /// Not recorded on the peer, or (for a `CollectionDrop`) not covered by its serving vector.
    NotRecorded,
}

/// Two fact hashes per database: uncollected kinds and collected drops.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DbFactHashes {
    /// Hash of all uncollected facts (`Binding`, `Recreation`, `StageCreation`, `RegisterDrop`)
    /// at or below the cut.
    pub uncollected: [u8; 16],
    /// Hash of all collected drop facts (`CollectionDrop`) strictly above the drop bound and
    /// at or below the cut.
    pub drops: [u8; 16],
}

impl Default for DbFactHashes {
    fn default() -> Self {
        Self { uncollected: EMPTY_FACT_HASH, drops: EMPTY_FACT_HASH }
    }
}

/// Per-database applied state hash for the observe-only state detector.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RegisterStateDbHash {
    /// Every standing collection in this database owes no sweep; 16-byte hash of the database's
    /// seat-independent applied name answers.
    Hash([u8; 16]),
    /// At least one standing collection in this database currently owes a sweep (`sweep_owed`,
    /// `source_walk_owed`, or `owes_a_sweep`), or still awaits the burial its database's drop owes
    /// it; this database is not compared.
    OwedSweep,
}

/// Summary of a peer-to-peer observe-only applied state comparison when both sides are at `cut`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegisterStateComparison {
    /// Number of databases whose applied state hashes were compared (both sides settled).
    pub compared: u64,
    /// Number of databases skipped because at least one side owed a sweep.
    pub skipped_owed_sweep: u64,
    /// Databases whose applied state hashes differed (observe-only; plans no repair).
    pub differs: Vec<String>,
}

/// Result of comparing applied state hashes on the responder.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum RegisterStateReply {
    /// Either the asker or the responder was not exactly at `cut`; no state comparison ran.
    #[default]
    NotAtCut,
    /// Both sides were exactly at `cut`; state hashes were compared per settled database.
    Compared(RegisterStateComparison),
}

/// Snapshot produced by the asker in one read transaction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegisterDetectorAsk {
    /// Per-origin minimum of asker's and peer's witnessed vectors.
    pub cut: VersionVector,
    /// Drop comparison bound: `max(asker_horizon, known_peer_horizon)`.
    pub drop_bound: Option<Hlc>,
    /// True when the asker's own witnessed vector read in this transaction equals `cut`.
    pub witnessed_equals_cut: bool,
    /// Per-database hashes for every database holding at least one fact in range.
    pub hashes: BTreeMap<String, DbFactHashes>,
    /// Per-database applied state hashes (or `OwedSweep`), populated only when
    /// `witnessed_equals_cut` is true.
    pub state_by_db: Option<BTreeMap<String, RegisterStateDbHash>>,
}

/// Combined reply carrying both the fact-hash comparison / per-fact answers and the observe-only
/// applied state comparison, all read from a single read transaction.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegisterDetectorReplyWithState {
    /// Fact-hash comparison and per-fact answers.
    pub facts: RegisterDetectorReply,
    /// Observe-only applied state comparison (computed only when both sides are exactly at `cut`).
    pub state: RegisterStateReply,
}

/// Drop-part outcome of a responder's comparison (answered separately from the uncollected part).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DropCompareReply {
    /// Responder's horizon was at or below `drop_bound`; drops were compared.
    Compared {
        /// Differing databases and their drop facts (strictly above `drop_bound` and `<= cut`),
        /// in deterministic sorted order for paging.
        differing: BTreeMap<String, Vec<ListedRegisterFact>>,
    },
    /// Responder's horizon was strictly above `drop_bound`; drop part was not compared.
    NotCompared {
        /// Responder's tombstone horizon read in the same transaction.
        peer_horizon: Hlc,
    },
}

/// Complete reply produced by the responder in one read transaction.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegisterDetectorReply {
    /// Uncollected part (always compared): differing databases and their uncollected facts at `cut`,
    /// sorted deterministically for paging.
    pub uncollected_differing: BTreeMap<String, Vec<ListedRegisterFact>>,
    /// Drop part (answered separately so a moved horizon never blocks uncollected comparison).
    pub drops: DropCompareReply,
    /// Per-fact answers for every asked fact, in the exact order of `asked_facts`.
    pub fact_answers: Vec<RegisterFactAnswer>,
}

/// Per-peer passed-mark state handed by the transport to the asker's finding read.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PassedMarks {
    /// Per-origin HLC through which the asker's mark ask has walked past at this peer.
    pub walked_past: VersionVector,
    /// Exact stamps withheld from this peer for want of a vouch or whose release was declined
    /// at apply for want of a vouch.
    pub withheld_or_declined: BTreeSet<Stamp>,
}

impl PassedMarks {
    /// Whether the bounded parked excuse has ended for `stamp` at this peer.
    pub fn excuse_ended(&self, stamp: &Stamp) -> bool {
        stamp.hlc <= self.walked_past.get(stamp.origin())
            || self.withheld_or_declined.contains(stamp)
    }
}

/// One fact the peer holds that this member lacks (or holds only parked past `PassedMarks`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct MissingRegisterFact {
    /// Canonical identity of the missing fact.
    pub fact: RegisterFact,
    /// True when the peer holds the fact parked (cannot be pulled from this peer, still confirms
    /// state-held rows).
    pub parked_on_peer: bool,
    /// For a `Binding`, the bound stage's creation stamp when the peer reported it.
    pub stage_created: Option<Stamp>,
    /// True when the asker actually holds the fact parked and counted it missing only because
    /// the bounded parked excuse ended at this peer.
    pub parked_excuse_ended: bool,
}

/// Classification produced by the asker in one read transaction from a responder's reply.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RegisterDetectorFinding {
    /// Facts the asker lacks (drops counted lacking only strictly above `drop_bound`; uncollected
    /// kinds counted lacking at any stamp).
    pub asker_lacks: Vec<MissingRegisterFact>,
    /// True when uncollected hashes differed yet the asker lacks no uncollected fact.
    pub peer_lacks_uncollected: bool,
    /// True when drop hashes differed (while drops were compared) yet the asker lacks no drop fact.
    pub peer_lacks_drops: bool,
    /// Set when the peer answered `DropCompareReply::NotCompared`.
    pub peer_horizon_not_compared: Option<Hlc>,
}

/// Whether `serving` (a peer's servable figure vector `figure_vector()`, carried as
/// `page.versions`) names `stamp`.
///
/// One shared coverage-gate predicate used by the register detector's per-fact drop answer,
/// peer repair-record eligibility check, and snapshot page drop gate.
pub fn drop_covered_by_serving_vector(stamp: &Stamp, serving: &VersionVector) -> bool {
    stamp.hlc <= serving.get(stamp.origin())
}

/// Whether a fact answered or listed by a peer is eligible to be placed in a repair record
/// against that peer.
///
/// Requires the peer to hold the fact recorded and unparked, and for `CollectionDrop`, requires
/// the peer's servable figure vector (`figure_vector()`) to cover the drop's stamp.
pub fn fact_eligible_for_peer_record(
    fact: &RegisterFact,
    parked: bool,
    peer_serving_vector: &VersionVector,
) -> bool {
    if parked {
        return false;
    }
    if fact.kind == RegisterFactKind::CollectionDrop {
        return drop_covered_by_serving_vector(&fact.stamp, peer_serving_vector);
    }
    true
}

/// Whether `stamp` falls at or below `cut`.
fn covered_by_cut(stamp: &Stamp, cut: &VersionVector) -> bool {
    stamp.hlc <= cut.get(stamp.origin())
}

/// Canonical 128-bit hash of a sorted, deduplicated slice of facts for one part.
fn hash_fact_set(domain: &[u8], facts: &[ListedRegisterFact]) -> [u8; 16] {
    if facts.is_empty() {
        return EMPTY_FACT_HASH;
    }
    let mut hasher = xxhash_rust::xxh3::Xxh3::new();
    hasher.update(domain);
    for item in facts {
        hasher.update(&[item.fact.kind.hash_tag()]);
        hasher.update(&item.fact.name_id.0.to_be_bytes());
        hasher.update(&item.fact.stamp.to_key_bytes());
    }
    hasher.digest128().to_be_bytes()
}

/// Everything the detector reads from one `redb::ReadTransaction`.
struct StoreSnapshot {
    witnessed: VersionVector,
    serving: VersionVector,
    horizon: Option<Hlc>,
    register: DetectorRegisterSnapshot,
    drop_facts: Vec<DropFact>,
    register_drops: Vec<(CollectionId, Stamp, u8)>,
    id_to_db: BTreeMap<CollectionId, String>,
    db_drop_fact_stamps: BTreeSet<(CollectionId, Stamp)>,
    stages_by_logical: BTreeMap<CollectionId, Vec<Stamp>>,
    stage_created_by_db_physical: BTreeMap<(String, String), Stamp>,
}

/// Read the tombstone horizon inside a read transaction.
fn read_horizon_in(txn: &redb::ReadTransaction) -> Result<Option<Hlc>> {
    let meta = match txn.open_table(tables::META) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let Some(raw) = meta.get(tables::META_TOMBSTONE_HORIZON)? else {
        return Ok(None);
    };
    let Ok(bytes) = <[u8; kimmy_core::HLC_ENCODED_LEN]>::try_from(raw.value()) else {
        return Ok(None);
    };
    Ok(Some(Hlc::from_bytes(bytes)))
}

/// Read all tables needed by the register detector in one `redb::ReadTransaction`.
/// Never opens `ENDED_MARKS`.
fn read_store_snapshot(txn: &redb::ReadTransaction) -> Result<StoreSnapshot> {
    let witnessed = Engine::witnessed_figure_in(txn)?;
    let serving = Engine::figure_vector_in(txn)?;
    let horizon = read_horizon_in(txn)?;
    let register = register::detector_read_snapshot(txn)?;
    let drop_facts = ended_marks::all_drop_facts_read(txn)?;
    let register_drops = ended_marks::all_register_drops_read(txn)?;

    let mut id_to_db: BTreeMap<CollectionId, String> = BTreeMap::new();
    let mut record_db = |id: CollectionId, db: &str| {
        id_to_db.entry(id).or_insert_with(|| db.to_string());
        id_to_db.entry(database_drop_id(db)).or_insert_with(|| db.to_string());
    };

    if let Ok(collections) = txn.open_table(tables::COLLECTIONS) {
        for row in collections.iter()? {
            let (key, _) = row?;
            let (db, name) = key.value();
            record_db(CollectionId::derive(db, name), db);
        }
    }
    for (id, db, logical) in &register.names {
        record_db(*id, db);
        record_db(CollectionId::derive(db, logical), db);
    }
    for (id, db) in &register.options_dbs {
        record_db(*id, db);
    }

    let mut stages_by_logical: BTreeMap<CollectionId, Vec<Stamp>> = BTreeMap::new();
    let mut stage_created_by_db_physical: BTreeMap<(String, String), Stamp> = BTreeMap::new();
    for stage in &register.stages {
        let stage_id = CollectionId::derive(&stage.db, &stage.physical);
        record_db(stage_id, &stage.db);
        stage_created_by_db_physical
            .insert((stage.db.clone(), stage.physical.clone()), stage.meta.created);
        if let Some(logical) = kimmy_core::swap::logical_of_stage(&stage.physical) {
            let logical_id = CollectionId::derive(&stage.db, logical);
            record_db(logical_id, &stage.db);
            stages_by_logical.entry(logical_id).or_default().push(stage.meta.created);
        }
    }
    for stamps in stages_by_logical.values_mut() {
        stamps.sort_unstable();
        stamps.dedup();
    }

    let mut db_drop_fact_stamps: BTreeSet<(CollectionId, Stamp)> = BTreeSet::new();
    for fact in &drop_facts {
        if let Some((db, name)) = &fact.names {
            record_db(fact.scope, db);
            if name == kimmy_core::DATABASE_DROP_NAME {
                db_drop_fact_stamps.insert((fact.scope, fact.stamp));
            }
        }
    }
    // Also record any bare database-drop fact whose scope matches a known `database_drop_id(db)`.
    let known_db_drop_ids: BTreeSet<CollectionId> =
        id_to_db.values().map(|db| database_drop_id(db)).collect();
    for fact in &drop_facts {
        if known_db_drop_ids.contains(&fact.scope) {
            db_drop_fact_stamps.insert((fact.scope, fact.stamp));
        }
    }

    Ok(StoreSnapshot {
        witnessed,
        serving,
        horizon,
        register,
        drop_facts,
        register_drops,
        id_to_db,
        db_drop_fact_stamps,
        stages_by_logical,
        stage_created_by_db_physical,
    })
}

/// Local recording state of a single fact (independent of `cut`, `drop_bound`, or serving vector).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LocalRecorded {
    Unparked,
    Parked,
    Absent,
}

impl StoreSnapshot {
    fn db_for(&self, id: CollectionId) -> String {
        self.id_to_db.get(&id).cloned().unwrap_or_default()
    }

    /// Whether `(db_drop_id, stamp)` is recorded in `DROP_FACTS` for `logical_id`'s database.
    fn is_database_drop_for(&self, logical_id: CollectionId, stamp: Stamp) -> bool {
        let Some(db) = self.id_to_db.get(&logical_id) else {
            return false;
        };
        self.db_drop_fact_stamps.contains(&(database_drop_id(db), stamp))
    }

    /// Collect all compactable register facts strictly above `drop_bound` and at or below `cut`,
    /// grouped by database and sorted.
    ///
    /// When `passed_marks` is `Some` (asker side), parked-only facts whose bounded parked excuse
    /// has ended (`pm.excuse_ended(&stamp)`) are omitted so the asker's hash differs from a peer
    /// that holds the fact unparked or parked. When `None` (responder side), all parked facts are
    /// kept in the hash and reply.
    fn uncollected_at_cut(
        &self,
        cut: &VersionVector,
        drop_bound: Option<Hlc>,
        passed_marks: Option<&PassedMarks>,
    ) -> BTreeMap<String, Vec<ListedRegisterFact>> {
        let in_range =
            |stamp: &Stamp| covered_by_cut(stamp, cut) && drop_bound.is_none_or(|b| stamp.hlc > b);
        // Keyed by `(db, fact)` -> `(parked, stage_created)` so unparked wins over parked.
        let mut by_key: BTreeMap<(String, RegisterFact), (bool, Option<Stamp>)> = BTreeMap::new();
        let mut insert_fact =
            |db: String, fact: RegisterFact, parked: bool, stage_created: Option<Stamp>| {
                by_key
                    .entry((db, fact))
                    .and_modify(|(existing_parked, existing_stage)| {
                        if !parked {
                            *existing_parked = false;
                        }
                        if existing_stage.is_none() {
                            *existing_stage = stage_created;
                        }
                    })
                    .or_insert((parked, stage_created));
            };

        // 1. Stage creations (`REGISTER_STAGES`, never parked). A stage is hashed by its creation alone, never by the abandon its row
        //    keeps (`AbandonStage`, ADR-272 decision 9), by design. What a row keeps depends on the route the abandon took, not on the
        //    facts held: only an abandon met in window is kept, and one that comes back to its writer with no window behind it is
        //    appended with no effect. So a writer whose own abandon came back that way mints another and keeps that one while the
        //    others keep the first, and a writer whose binding came back keeps none while the others keep the abandon as history
        //    above the binding. Each pair has the same effect, and hashing the kept stamp would make each a finding that never
        //    clears. A stage buried on one member and served on another is the effect that matters; the applied-state hash counts
        //    it (`kimmy_register_state_differs_total`).
        for stage in &self.register.stages {
            if !in_range(&stage.meta.created) {
                continue;
            }
            let fact = RegisterFact {
                name_id: CollectionId::derive(&stage.db, &stage.physical),
                stamp: stage.meta.created,
                kind: RegisterFactKind::StageCreation,
            };
            insert_fact(stage.db.clone(), fact, false, None);
        }

        // 2. Bindings and recreations (`REGISTER` unparked + `REGISTER_INFO` parked).
        //    Also gather parked `LogicalDrop` rows as parked `RegisterDrop` candidates and
        //    track in-effect event stamps per logical id so compacted stages below `drop_bound`
        //    do not mask a qualifying `RegisterDrop` above `drop_bound`.
        let mut reg_drops: BTreeMap<(CollectionId, Stamp, RegisterDropKind), (String, bool)> =
            BTreeMap::new();
        let mut in_effect_stamps_by_logical: BTreeMap<CollectionId, Vec<Stamp>> = BTreeMap::new();
        for (logical_id, stamp, event, parked) in &self.register.events {
            if !*parked
                && !matches!(event, RegisterEvent::LogicalDrop)
                && covered_by_cut(stamp, cut)
            {
                in_effect_stamps_by_logical.entry(*logical_id).or_default().push(*stamp);
            }
            let db = self.db_for(*logical_id);
            match event {
                RegisterEvent::Bind { physical } => {
                    if !in_range(stamp) {
                        continue;
                    }
                    let stage_created = self
                        .stage_created_by_db_physical
                        .get(&(db.clone(), physical.clone()))
                        .copied();
                    let fact = RegisterFact {
                        name_id: *logical_id,
                        stamp: *stamp,
                        kind: RegisterFactKind::Binding,
                    };
                    insert_fact(db, fact, *parked, stage_created);
                }
                RegisterEvent::Create { .. } => {
                    if !in_range(stamp) {
                        continue;
                    }
                    let fact = RegisterFact {
                        name_id: *logical_id,
                        stamp: *stamp,
                        kind: RegisterFactKind::Recreation,
                    };
                    insert_fact(db, fact, *parked, None);
                }
                RegisterEvent::LogicalDrop => {
                    if *parked {
                        let drop_kind = if self.is_database_drop_for(*logical_id, *stamp) {
                            RegisterDropKind::DatabaseDrop
                        } else {
                            RegisterDropKind::Drop
                        };
                        reg_drops.entry((*logical_id, *stamp, drop_kind)).or_insert((db, true));
                    }
                }
            }
        }

        // 3. Unparked register drop rows (`REGISTER_DROPS`). Unparked overrides parked.
        for (logical_id, stamp, kind_byte) in &self.register_drops {
            let drop_kind = match *kind_byte {
                ended_marks::KIND_DROP => RegisterDropKind::Drop,
                ended_marks::KIND_DATABASE_DROP => RegisterDropKind::DatabaseDrop,
                _ => continue,
            };
            let db = self.db_for(*logical_id);
            reg_drops.insert((*logical_id, *stamp, drop_kind), (db, false));
        }

        // 4. Filter register drop rows strictly above `drop_bound` and at or below `cut`:
        //    - `DatabaseDrop` at `d`: `in_range(d)` AND either some stage of `logical_id` has
        //      `stage.created <= cut && stage.created.hlc <= d.hlc`, OR an earlier in-effect
        //      non-drop register event exists `<= cut`, OR (`!parked` and `drop_bound.is_some()`
        //      and no stage of `logical_id` sitting above `cut` has `stage.created.hlc <= d.hlc`,
        //      covering stages already compacted below `drop_bound`).
        //    - `Drop` at `d`: `in_range(d)` AND EITHER:
        //      (a) some stage of `logical_id` has `stage.created <= cut && stage.created < d`,
        //      (b) a qualifying `DatabaseDrop` of `logical_id` at `db_d` has `db_d < d`,
        //      (c) an earlier in-effect non-drop register event exists `< d` and `<= cut`, OR
        //      (d) `!parked` and `drop_bound.is_some()` and no stage of `logical_id` sitting above
        //          `cut` could explain `d` (either `stage.created < d` or `stage.created.hlc <= db_d.hlc`
        //          for a `DatabaseDrop` at `db_d < d`), covering stages already compacted below
        //          `drop_bound`.
        let mut all_db_drops_by_logical: BTreeMap<CollectionId, Vec<Stamp>> = BTreeMap::new();
        for (logical_id, stamp, drop_kind) in reg_drops.keys() {
            if *drop_kind == RegisterDropKind::DatabaseDrop {
                all_db_drops_by_logical.entry(*logical_id).or_default().push(*stamp);
            }
        }
        let has_stage_above_cut_for_db_drop = |logical_id: &CollectionId, stamp: &Stamp| -> bool {
            self.stages_by_logical.get(logical_id).is_some_and(|stamps| {
                stamps.iter().any(|s| !covered_by_cut(s, cut) && s.hlc <= stamp.hlc)
            })
        };
        let has_stage_above_cut_for_drop = |logical_id: &CollectionId, stamp: &Stamp| -> bool {
            self.stages_by_logical.get(logical_id).is_some_and(|stamps| {
                stamps.iter().any(|s| {
                    if covered_by_cut(s, cut) {
                        return false;
                    }
                    if *s < *stamp {
                        return true;
                    }
                    // Same-HLC tie case: a stage above `cut` with `s.hlc <= db_d.hlc` for an
                    // earlier `DatabaseDrop` at `db_d < stamp` can still explain `stamp`.
                    all_db_drops_by_logical.get(logical_id).is_some_and(|db_drops| {
                        db_drops.iter().any(|db_d| *db_d < *stamp && s.hlc <= db_d.hlc)
                    })
                })
            })
        };
        let mut qualified_db_drops: BTreeMap<CollectionId, Vec<Stamp>> = BTreeMap::new();
        for ((logical_id, stamp, drop_kind), (_, parked)) in &reg_drops {
            if *drop_kind != RegisterDropKind::DatabaseDrop || !in_range(stamp) {
                continue;
            }
            let has_stage = self.stages_by_logical.get(logical_id).is_some_and(|stamps| {
                stamps.iter().any(|s| covered_by_cut(s, cut) && s.hlc <= stamp.hlc)
            });
            let has_earlier_event = in_effect_stamps_by_logical
                .get(logical_id)
                .is_some_and(|stamps| stamps.iter().any(|e| *e < *stamp));
            let compacted_stage = !*parked
                && drop_bound.is_some()
                && !has_stage_above_cut_for_db_drop(logical_id, stamp);
            if has_stage || has_earlier_event || compacted_stage {
                qualified_db_drops.entry(*logical_id).or_default().push(*stamp);
            }
        }

        for ((logical_id, stamp, drop_kind), (db, parked)) in reg_drops {
            if !in_range(&stamp) {
                continue;
            }
            let qualifies = match drop_kind {
                RegisterDropKind::DatabaseDrop => {
                    qualified_db_drops.get(&logical_id).is_some_and(|list| list.contains(&stamp))
                }
                RegisterDropKind::Drop => {
                    let by_stage = self.stages_by_logical.get(&logical_id).is_some_and(|stamps| {
                        stamps.iter().any(|s| covered_by_cut(s, cut) && *s < stamp)
                    });
                    let by_tie = qualified_db_drops
                        .get(&logical_id)
                        .is_some_and(|list| list.iter().any(|db_d| *db_d < stamp));
                    let by_event = in_effect_stamps_by_logical
                        .get(&logical_id)
                        .is_some_and(|stamps| stamps.iter().any(|e| *e < stamp));
                    let compacted_stage = !parked
                        && drop_bound.is_some()
                        && !has_stage_above_cut_for_drop(&logical_id, &stamp);
                    by_stage || by_tie || by_event || compacted_stage
                }
            };
            if qualifies {
                let fact = RegisterFact {
                    name_id: logical_id,
                    stamp,
                    kind: RegisterFactKind::RegisterDrop(drop_kind),
                };
                insert_fact(db, fact, parked, None);
            }
        }

        let mut by_db: BTreeMap<String, Vec<ListedRegisterFact>> = BTreeMap::new();
        for ((db, fact), (parked, stage_created)) in by_key {
            if parked && passed_marks.is_some_and(|pm| pm.excuse_ended(&fact.stamp)) {
                continue;
            }
            by_db.entry(db).or_default().push(ListedRegisterFact { fact, parked, stage_created });
        }
        by_db
    }

    /// Collect all drop facts strictly above `drop_bound` and at or below `cut`, grouped by
    /// database and sorted.
    ///
    /// Includes plain/database drops in `DROP_FACTS`, logical collection drops in
    /// `REGISTER_DROPS` (`KIND_DROP`), and parked logical collection drops in `REGISTER_INFO`
    /// so a drop that arrived as logical on one member and plain on another produces the same
    /// drop hash regardless of whether the stage creation has arrived. When `passed_marks` is
    /// `Some` (asker side), parked-only drops whose excuse has ended are omitted.
    fn drops_in_range(
        &self,
        cut: &VersionVector,
        drop_bound: Option<Hlc>,
        passed_marks: Option<&PassedMarks>,
    ) -> BTreeMap<String, Vec<ListedRegisterFact>> {
        let in_range =
            |stamp: &Stamp| covered_by_cut(stamp, cut) && drop_bound.is_none_or(|b| stamp.hlc > b);
        // Keyed by `(db, scope, stamp)` -> `parked` (unparked `false` wins over parked `true`).
        let mut by_key: BTreeMap<(String, CollectionId, Stamp), bool> = BTreeMap::new();
        let mut insert_drop = |db: String, scope: CollectionId, stamp: Stamp, parked: bool| {
            by_key
                .entry((db, scope, stamp))
                .and_modify(|existing_parked| {
                    if !parked {
                        *existing_parked = false;
                    }
                })
                .or_insert(parked);
        };

        // 1. All recorded drop facts (`DROP_FACTS`, never parked).
        for fact in &self.drop_facts {
            if !in_range(&fact.stamp) {
                continue;
            }
            let db = fact
                .names
                .as_ref()
                .map(|(db, _)| db.clone())
                .unwrap_or_else(|| self.db_for(fact.scope));
            insert_drop(db, fact.scope, fact.stamp, false);
        }

        // 2. Logical collection drops recorded in `REGISTER_DROPS` (`KIND_DROP`, never parked).
        //    Database drops (`KIND_DATABASE_DROP`) already have their drop fact under
        //    `database_drop_id(db)` in `DROP_FACTS`.
        for (logical_id, stamp, kind_byte) in &self.register_drops {
            if *kind_byte != ended_marks::KIND_DROP || !in_range(stamp) {
                continue;
            }
            let db = self.db_for(*logical_id);
            insert_drop(db, *logical_id, *stamp, false);
        }

        // 3. Parked logical collection drops in `REGISTER_INFO` (excluding parked database drops,
        //    whose drop fact is already recorded under `database_drop_id(db)` in `DROP_FACTS`).
        for (logical_id, stamp, event, parked) in &self.register.events {
            if !*parked || !matches!(event, RegisterEvent::LogicalDrop) || !in_range(stamp) {
                continue;
            }
            if self.is_database_drop_for(*logical_id, *stamp) {
                continue;
            }
            let db = self.db_for(*logical_id);
            insert_drop(db, *logical_id, *stamp, true);
        }

        let mut by_db: BTreeMap<String, Vec<ListedRegisterFact>> = BTreeMap::new();
        for ((db, scope, stamp), parked) in by_key {
            if parked && passed_marks.is_some_and(|pm| pm.excuse_ended(&stamp)) {
                continue;
            }
            let fact =
                RegisterFact { name_id: scope, stamp, kind: RegisterFactKind::CollectionDrop };
            by_db.entry(db).or_default().push(ListedRegisterFact {
                fact,
                parked,
                stage_created: None,
            });
        }
        by_db
    }

    /// Whether this member locally records `fact` (unparked, parked, or absent), independent of
    /// `cut`, `drop_bound`, and the serving-vector coverage gate. Never reads `ENDED_MARKS`.
    fn local_recorded(&self, fact: &RegisterFact) -> LocalRecorded {
        match fact.kind {
            RegisterFactKind::Binding => {
                let mut saw_parked = false;
                for (id, stamp, event, parked) in &self.register.events {
                    if *id == fact.name_id
                        && *stamp == fact.stamp
                        && matches!(event, RegisterEvent::Bind { .. })
                    {
                        if !*parked {
                            return LocalRecorded::Unparked;
                        }
                        saw_parked = true;
                    }
                }
                if saw_parked { LocalRecorded::Parked } else { LocalRecorded::Absent }
            }
            RegisterFactKind::Recreation => {
                let mut saw_parked = false;
                for (id, stamp, event, parked) in &self.register.events {
                    if *id == fact.name_id
                        && *stamp == fact.stamp
                        && matches!(event, RegisterEvent::Create { .. })
                    {
                        if !*parked {
                            return LocalRecorded::Unparked;
                        }
                        saw_parked = true;
                    }
                }
                if saw_parked { LocalRecorded::Parked } else { LocalRecorded::Absent }
            }
            RegisterFactKind::StageCreation => {
                let found = self.register.stages.iter().any(|stage| {
                    CollectionId::derive(&stage.db, &stage.physical) == fact.name_id
                        && stage.meta.created == fact.stamp
                });
                if found { LocalRecorded::Unparked } else { LocalRecorded::Absent }
            }
            RegisterFactKind::RegisterDrop(want_kind) => {
                let want_byte = match want_kind {
                    RegisterDropKind::Drop => ended_marks::KIND_DROP,
                    RegisterDropKind::DatabaseDrop => ended_marks::KIND_DATABASE_DROP,
                };
                if self.register_drops.iter().any(|(id, stamp, kind)| {
                    *id == fact.name_id && *stamp == fact.stamp && *kind == want_byte
                }) {
                    return LocalRecorded::Unparked;
                }
                let parked_match = self.register.events.iter().any(|(id, stamp, event, parked)| {
                    if !*parked
                        || *id != fact.name_id
                        || *stamp != fact.stamp
                        || !matches!(event, RegisterEvent::LogicalDrop)
                    {
                        return false;
                    }
                    let actual_kind = if self.is_database_drop_for(*id, *stamp) {
                        RegisterDropKind::DatabaseDrop
                    } else {
                        RegisterDropKind::Drop
                    };
                    actual_kind == want_kind
                });
                if parked_match { LocalRecorded::Parked } else { LocalRecorded::Absent }
            }
            RegisterFactKind::CollectionDrop => {
                if self
                    .drop_facts
                    .iter()
                    .any(|df| df.scope == fact.name_id && df.stamp == fact.stamp)
                {
                    return LocalRecorded::Unparked;
                }
                if self.register_drops.iter().any(|(id, stamp, kind)| {
                    *id == fact.name_id && *stamp == fact.stamp && *kind == ended_marks::KIND_DROP
                }) {
                    return LocalRecorded::Unparked;
                }
                let parked_drop = self.register.events.iter().any(|(id, stamp, event, parked)| {
                    *parked
                        && *id == fact.name_id
                        && *stamp == fact.stamp
                        && matches!(event, RegisterEvent::LogicalDrop)
                        && !self.is_database_drop_for(*id, *stamp)
                });
                if parked_drop { LocalRecorded::Parked } else { LocalRecorded::Absent }
            }
        }
    }

    /// Answer a peer's per-fact query from this snapshot.
    ///
    /// For a `CollectionDrop`, answers `RecordedUnparked` only when recorded unparked AND named
    /// by this member's servable figure vector (`figure_vector()`, read in the same transaction);
    /// otherwise `NotRecorded`.
    fn answer_fact(&self, fact: &RegisterFact) -> RegisterFactAnswer {
        match self.local_recorded(fact) {
            LocalRecorded::Absent => RegisterFactAnswer::NotRecorded,
            LocalRecorded::Parked => RegisterFactAnswer::RecordedParked,
            LocalRecorded::Unparked => {
                if fact.kind == RegisterFactKind::CollectionDrop
                    && !drop_covered_by_serving_vector(&fact.stamp, &self.serving)
                {
                    RegisterFactAnswer::NotRecorded
                } else {
                    RegisterFactAnswer::RecordedUnparked
                }
            }
        }
    }

    /// Build per-database `(uncollected_hash, drops_hash)` maps for every database with at least
    /// one fact in range.
    fn hashes_for(
        uncollected: &BTreeMap<String, Vec<ListedRegisterFact>>,
        drops: &BTreeMap<String, Vec<ListedRegisterFact>>,
    ) -> BTreeMap<String, DbFactHashes> {
        let mut dbs: BTreeSet<&String> = BTreeSet::new();
        dbs.extend(uncollected.keys());
        dbs.extend(drops.keys());
        let mut out = BTreeMap::new();
        for db in dbs {
            let u_facts = uncollected.get(db).map(Vec::as_slice).unwrap_or(&[]);
            let d_facts = drops.get(db).map(Vec::as_slice).unwrap_or(&[]);
            if u_facts.is_empty() && d_facts.is_empty() {
                continue;
            }
            out.insert(
                db.clone(),
                DbFactHashes {
                    uncollected: hash_fact_set(HASH_DOMAIN_UNCOLLECTED, u_facts),
                    drops: hash_fact_set(HASH_DOMAIN_DROPS, d_facts),
                },
            );
        }
        out
    }
}

/// Read all standing collections grouped by database inside `txn`.
fn read_standing_collections_by_db(
    txn: &redb::ReadTransaction,
) -> Result<BTreeMap<String, BTreeMap<String, CollectionMeta>>> {
    let mut by_db: BTreeMap<String, BTreeMap<String, CollectionMeta>> = BTreeMap::new();
    let Ok(collections) = txn.open_table(tables::COLLECTIONS) else {
        return Ok(by_db);
    };
    for row in collections.iter()? {
        let (_, value) = row?;
        let meta: CollectionMeta = serde_json::from_slice(value.value())?;
        by_db.entry(meta.db.clone()).or_default().insert(meta.name.clone(), meta);
    }
    Ok(by_db)
}

/// Whether `collection` currently owes a sweep inside `txn`:
/// - `collection.sweep_owed.is_some()` or `collection.source_walk_owed.is_some()`, OR
/// - any finite drop floor (`drops_floor_at`, never `by_register` or raw `by_floor`) for
///   `collection.id`, `database_drop_id(&collection.db)`, or (for a vector shadow) its parent
///   satisfies `late_drop::owes_a_sweep(collection, dropped)`.
fn collection_owes_sweep_read(
    txn: &redb::ReadTransaction,
    collection: &CollectionMeta,
) -> Result<bool> {
    if collection.sweep_owed.is_some() || collection.source_walk_owed.is_some() {
        return Ok(true);
    }
    let mut ids = vec![collection.id, database_drop_id(&collection.db)];
    for parent in kimmy_core::summary_meta::parent_chain(&collection.name) {
        ids.push(CollectionId::derive(&collection.db, parent));
    }
    for id in ids {
        if let Some(dropped) = ended_marks::drops_floor_at(txn, id)?
            && crate::late_drop::owes_a_sweep(collection, dropped)
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn hash_str(hasher: &mut xxhash_rust::xxh3::Xxh3, s: &str) {
    hasher.update(&(s.len() as u32).to_be_bytes());
    hasher.update(s.as_bytes());
}

fn hash_opt_hlc(hasher: &mut xxhash_rust::xxh3::Xxh3, hlc: Option<Hlc>) {
    match hlc {
        Some(h) => {
            hasher.update(&[1]);
            hasher.update(&h.to_bytes());
        }
        None => hasher.update(&[0]),
    }
}

/// Hash the seat-independent, uncollected, clock-independent applied name answers of one
/// database `db` inside `txn`.
///
/// Never reads member-local fields (`created`, `redated`, `sweep_owed`, `source_walk_owed`,
/// `incarnation_floor`, `mark`, `index_id_counter`), retention-collected drop state
/// (`DROP_FACTS`, `by_database`, `by_parent`), raw `by_floor`, or `by_register`'s value.
fn hash_db_state(
    engine: &Engine,
    txn: &redb::ReadTransaction,
    snap: &StoreSnapshot,
    db: &str,
    standing: Option<&BTreeMap<String, CollectionMeta>>,
) -> Result<[u8; 16]> {
    let mut hasher = xxhash_rust::xxh3::Xxh3::new();
    hasher.update(HASH_DOMAIN_STATE);
    hash_str(&mut hasher, db);

    // 1. Standing collections and vector shadows (seat-independent fields only, using canonical
    //    `definition_digest` for indexes, vector config, and validator).
    hasher.update(&[0x01]);
    if let Some(colls) = standing {
        hasher.update(&(colls.len() as u32).to_be_bytes());
        for (name, meta) in colls {
            hash_str(&mut hasher, name);
            match meta.stage {
                Some(stage) => {
                    hasher.update(&[1]);
                    hasher.update(&stage.created.to_key_bytes());
                    hasher.update(&stage.info.deadline.to_bytes());
                }
                None => hasher.update(&[0]),
            }
            hash_str(&mut hasher, meta.merge_policy.as_str());
            hasher.update(&[u8::from(meta.append_only)]);
            hash_opt_hlc(&mut hasher, meta.definition_floor);
            hasher.update(&crate::definition_digest::definition_digest(meta).to_be_bytes());
        }
    } else {
        hasher.update(&0u32.to_be_bytes());
    }

    // 2. Active logical names in `db` from compaction-invariant state: standing collections in
    //    `COLLECTIONS` and logical names with at least one in-effect `REGISTER` event (the
    //    visible head `cur` is never compacted). Never reads superseded historical events, buried
    //    compacted stages, or `REGISTER_DROPS`, so a compacted peer and an uncompacted peer at
    //    equal coverage always produce identical applied state hashes while still catching any
    //    visible-head divergence at any age.
    let mut logical_names: BTreeSet<String> = BTreeSet::new();
    let is_plain_logical = |name: &str| {
        !name.is_empty()
            && name != kimmy_core::DATABASE_DROP_NAME
            && !kimmy_core::swap::is_stage_name(name)
            && !kimmy_core::swap::is_recreation_name(name)
            && !kimmy_core::summary_meta::is_any_shadow(name)
    };
    if let Some(colls) = standing {
        for name in colls.keys() {
            if is_plain_logical(name) {
                logical_names.insert(name.clone());
            } else if let Some(logical) = kimmy_core::swap::logical_of_stage(name) {
                logical_names.insert(logical.to_string());
            } else if let Some(logical) = kimmy_core::swap::logical_of_recreation(name) {
                logical_names.insert(logical.to_string());
            }
        }
    }
    let in_effect_ids: BTreeSet<CollectionId> = snap
        .register
        .events
        .iter()
        .filter(|(_, _, _, parked)| !*parked)
        .map(|(id, _, _, _)| *id)
        .collect();
    for (id, name_db, logical) in &snap.register.names {
        if name_db == db && in_effect_ids.contains(id) && is_plain_logical(logical) {
            logical_names.insert(logical.clone());
        }
    }
    for stage in &snap.register.stages {
        if stage.db == db
            && let Some(logical) = kimmy_core::swap::logical_of_stage(&stage.physical)
            && in_effect_ids.contains(&CollectionId::derive(&stage.db, logical))
        {
            logical_names.insert(logical.to_string());
        }
    }

    hasher.update(&[0x02]);
    hasher.update(&(logical_names.len() as u32).to_be_bytes());
    for logical in &logical_names {
        hash_str(&mut hasher, logical);

        let timeline = register::timeline_read(txn, db, logical)?;
        match engine.resolve_in(txn, db, logical) {
            Err(StorageError::Core(kimmy_core::Error::CollectionNotFound { .. })) => {
                hasher.update(&[0]);
            }
            Err(e) => return Err(e),
            Ok(resolved) => {
                if resolved.physical == *logical {
                    hasher.update(&[1]);
                } else {
                    let by = timeline.events().iter().find(|(s, _)| Some(*s) == resolved.visible);
                    match by {
                        Some((_, RegisterEvent::Create { .. })) => hasher.update(&[2]),
                        _ => hasher.update(&[3]),
                    }
                    hash_str(&mut hasher, &resolved.physical);
                }
            }
        }

        // Visible head event (`cur`) only — never superseded history that compaction may remove.
        let visible = timeline.visible(|physical| {
            if standing.is_some_and(|colls| colls.contains_key(physical)) {
                kimmy_core::register_state::Ready::Alive
            } else {
                kimmy_core::register_state::Ready::Buried
            }
        });
        match visible {
            kimmy_core::register_state::Visible::Identity => hasher.update(&[0]),
            kimmy_core::register_state::Visible::Bound { physical, stamp } => {
                hasher.update(&[1]);
                hasher.update(&stamp.to_key_bytes());
                hash_str(&mut hasher, &physical);
            }
            kimmy_core::register_state::Visible::Created { physical, stamp } => {
                hasher.update(&[2]);
                hasher.update(&stamp.to_key_bytes());
                hash_str(&mut hasher, &physical);
            }
            kimmy_core::register_state::Visible::Dropped { stamp } => {
                hasher.update(&[3]);
                hasher.update(&stamp.to_key_bytes());
            }
        }
    }

    Ok(hasher.digest128().to_be_bytes())
}

/// Whether `collection` still stands only because the burials its database's drop (`dropped`, the
/// database's tombstone, read inside the same transaction) owes it have not all landed: the drop
/// is witnessed in the commit that records the tombstone, and the collections it covers are
/// buried after that commit, one commit each, on the member that drops the database and on every
/// member that applies the drop. Between two of those commits this member is at the witnessed
/// vector of a member that has finished and still holds collections that member no longer holds.
/// The rule is the burial's own: a life the drop does not aim at a previous incarnation of.
fn awaits_database_burial(collection: &CollectionMeta, dropped: Option<Stamp>) -> bool {
    dropped.is_some_and(|dropped| {
        !crate::sync::aims_at_a_previous_incarnation(collection, dropped.hlc)
    })
}

/// Compute per-database applied state hashes (or `OwedSweep` for any database holding a standing
/// collection that owes a sweep, or that its database's drop has still to bury) inside `txn`.
fn compute_state_by_db(
    engine: &Engine,
    txn: &redb::ReadTransaction,
    snap: &StoreSnapshot,
) -> Result<BTreeMap<String, RegisterStateDbHash>> {
    let standing_by_db = read_standing_collections_by_db(txn)?;
    let mut all_dbs: BTreeSet<String> = BTreeSet::new();
    all_dbs.extend(standing_by_db.keys().cloned());
    let in_effect_ids: BTreeSet<CollectionId> = snap
        .register
        .events
        .iter()
        .filter(|(_, _, _, parked)| !*parked)
        .map(|(id, _, _, _)| *id)
        .collect();
    for (id, db, _) in &snap.register.names {
        if !db.is_empty() && in_effect_ids.contains(id) {
            all_dbs.insert(db.clone());
        }
    }
    for stage in &snap.register.stages {
        if !stage.db.is_empty()
            && let Some(logical) = kimmy_core::swap::logical_of_stage(&stage.physical)
            && in_effect_ids.contains(&CollectionId::derive(&stage.db, logical))
        {
            all_dbs.insert(stage.db.clone());
        }
    }

    let mut out = BTreeMap::new();
    for db in all_dbs {
        let standing = standing_by_db.get(&db);
        let mut owes = false;
        if let Some(colls) = standing {
            let dropped = ended_marks::ended_at(txn, database_drop_id(&db))?;
            for meta in colls.values() {
                if awaits_database_burial(meta, dropped) || collection_owes_sweep_read(txn, meta)? {
                    owes = true;
                    break;
                }
            }
        }
        if owes {
            out.insert(db, RegisterStateDbHash::OwedSweep);
        } else {
            let digest = hash_db_state(engine, txn, snap, &db, standing)?;
            out.insert(db, RegisterStateDbHash::Hash(digest));
        }
    }
    #[cfg(test)]
    crate::sync::race_hooks::reach(crate::sync::race_hooks::Race::StateHashed);
    Ok(out)
}

/// Whether a snapshot pull has written a page here and not its last, read in `txn`: each page
/// that writes records the pull's progress in `SNAPSHOT_PROGRESS` in its own commit, and the page
/// that completes the pull removes the row in its commit, so a row with a page applied marks
/// restored state above the witnessed vector. The row outlives a restart, which the in-memory
/// pulls in flight do not, and stays while a pull is abandoned or held. A row that does not parse
/// counts as one.
fn snapshot_pull_part_applied(txn: &redb::ReadTransaction) -> Result<bool> {
    let Ok(table) = txn.open_table(tables::SNAPSHOT_PROGRESS) else { return Ok(false) };
    for row in table.iter()? {
        let (_, raw) = row?;
        match serde_json::from_slice::<crate::snapshot::SnapshotProgress>(raw.value()) {
            Ok(progress) if progress.pages() == 0 => {}
            _ => return Ok(true),
        }
    }
    Ok(false)
}

/// Compare two per-database applied state maps when both sides are at exact `cut`.
///
/// Any database where either side reports [`RegisterStateDbHash::OwedSweep`] is skipped (neither
/// counted in `compared` nor reported in `differs`).
pub fn compare_state_hashes(
    asker: &BTreeMap<String, RegisterStateDbHash>,
    responder: &BTreeMap<String, RegisterStateDbHash>,
) -> RegisterStateComparison {
    let mut all_dbs: BTreeSet<&String> = BTreeSet::new();
    all_dbs.extend(asker.keys());
    all_dbs.extend(responder.keys());

    let mut result = RegisterStateComparison::default();
    for db in all_dbs {
        match (asker.get(db), responder.get(db)) {
            (Some(RegisterStateDbHash::OwedSweep), _)
            | (_, Some(RegisterStateDbHash::OwedSweep)) => {
                result.skipped_owed_sweep += 1;
            }
            (Some(RegisterStateDbHash::Hash(a)), Some(RegisterStateDbHash::Hash(b))) => {
                result.compared += 1;
                if a != b {
                    result.differs.push(db.clone());
                }
            }
            (Some(RegisterStateDbHash::Hash(_)), None)
            | (None, Some(RegisterStateDbHash::Hash(_))) => {
                result.compared += 1;
                result.differs.push(db.clone());
            }
            (None, None) => {}
        }
    }
    result
}

/// The applies in flight on this member that can change the applied register state the
/// observe-only state check hashes, over more than one commit.
///
/// A replicated schema change commits its effect before the commit that appends its entry and
/// raises the witnessed vector (`apply_ddl`, then `append_replicated_ddl_recording`), and a
/// database's drop raises the witnessed vector before its burials. Between those commits a member
/// sits at the witnessed vector of one that has finished, or of one that has not begun, while
/// holding a different applied state. Whatever the kind of change, every such apply runs inside
/// a window or batch that holds a schema change, a snapshot page, or a local database drop, and
/// each of those holds a guard of this fence for as long as it runs; a window of document writes
/// alone holds none, since a document write changes nothing hashed. The check hashes only when
/// no guard was held from before its read transaction opened until it finished.
#[derive(Debug, Default)]
pub(crate) struct ApplyFence {
    in_flight: std::sync::atomic::AtomicU64,
    /// Bumped as each guard is taken and again as it is let go.
    seq: std::sync::atomic::AtomicU64,
    /// A test's: the check hashes whatever is in flight, to look at the layer behind the fence.
    #[cfg(any(test, feature = "test-hooks"))]
    ignored: std::sync::atomic::AtomicBool,
}

/// A test's hook run after every commit a thread lands, to look at a member between the commits
/// of one apply.
#[cfg(any(test, feature = "test-hooks"))]
pub mod commit_hooks {
    use std::cell::RefCell;

    type Hook = Box<dyn FnMut()>;

    thread_local! {
        static HOOK: RefCell<Option<Hook>> = const { RefCell::new(None) };
    }

    /// Run `hook` after every commit this thread lands until [`clear`]. Not inside itself: a
    /// commit the hook makes runs nothing.
    pub fn after_each_commit(hook: impl FnMut() + 'static) {
        HOOK.with(|h| *h.borrow_mut() = Some(Box::new(hook)));
    }

    pub fn clear() {
        HOOK.with(|h| *h.borrow_mut() = None);
    }

    pub(crate) fn after_commit() {
        let Some(mut hook) = HOOK.with(|h| h.borrow_mut().take()) else {
            return;
        };
        hook();
        HOOK.with(|h| {
            let mut h = h.borrow_mut();
            if h.is_none() {
                *h = Some(hook);
            }
        });
    }
}

/// One apply in flight, held for as long as it runs: see [`ApplyFence`].
#[derive(Debug)]
pub(crate) struct ApplyFenceGuard<'a>(&'a ApplyFence);

/// What the fence read before a state check's read transaction opened.
#[derive(Clone, Copy, Debug)]
pub(crate) struct FenceReading {
    seq: u64,
    in_flight: u64,
    /// A snapshot pull was in flight: its pages restore state whose coverage is granted only when
    /// the last one lands, so between two pages the member holds state above its witnessed vector.
    pulling: bool,
}

impl ApplyFence {
    pub(crate) fn enter(&self) -> ApplyFenceGuard<'_> {
        use std::sync::atomic::Ordering::SeqCst;
        self.in_flight.fetch_add(1, SeqCst);
        self.seq.fetch_add(1, SeqCst);
        ApplyFenceGuard(self)
    }

    /// Read before the read transaction opens: the sequence first, so a guard taken between the
    /// two reads shows as in flight, and one taken after both moves the sequence.
    pub(crate) fn read(&self) -> FenceReading {
        use std::sync::atomic::Ordering::SeqCst;
        let seq = self.seq.load(SeqCst);
        let in_flight = self.in_flight.load(SeqCst);
        FenceReading { seq, in_flight, pulling: false }
    }

    /// Whether nothing was in flight at `before` and no guard was taken or let go since.
    pub(crate) fn quiet_since(&self, before: FenceReading) -> bool {
        before.in_flight == 0 && self.seq.load(std::sync::atomic::Ordering::SeqCst) == before.seq
    }
}

impl Drop for ApplyFenceGuard<'_> {
    fn drop(&mut self) {
        use std::sync::atomic::Ordering::SeqCst;
        self.0.seq.fetch_add(1, SeqCst);
        self.0.in_flight.fetch_sub(1, SeqCst);
    }
}

impl Engine {
    /// Build the asker's register-detector ask in **one** read transaction.
    ///
    /// Reads this member's witnessed vector, tombstone horizon, and covered facts from a single
    /// snapshot, computing:
    /// - `cut = witnessed.meet(peer_witnessed)`
    /// - `drop_bound = max(own_horizon, known_peer_horizon)`
    /// - `witnessed_equals_cut`
    /// - per-database `(uncollected_hash, drops_hash)` (omitting parked-only facts whose bounded
    ///   parked excuse has ended in `passed_marks` so a holder's hash differs)
    pub fn register_detector_ask(
        &self,
        peer_witnessed: &VersionVector,
        known_peer_horizon: Option<Hlc>,
        passed_marks: &PassedMarks,
    ) -> Result<RegisterDetectorAsk> {
        let fence = self.state_fence_read();
        let txn = self.db().begin_read()?;
        let snap = read_store_snapshot(&txn)?;
        let cut = snap.witnessed.meet(peer_witnessed);
        let witnessed_equals_cut = snap.witnessed.covers(&cut) && cut.covers(&snap.witnessed);
        let drop_bound = match (snap.horizon, known_peer_horizon) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
        let uncollected = snap.uncollected_at_cut(&cut, drop_bound, Some(passed_marks));
        let drops = snap.drops_in_range(&cut, drop_bound, Some(passed_marks));
        let hashes = StoreSnapshot::hashes_for(&uncollected, &drops);
        let state_by_db = if witnessed_equals_cut {
            let state = compute_state_by_db(self, &txn, &snap)?;
            // Hashed while an apply was in flight here: no state goes with the ask, and the peer
            // answers `NotAtCut`.
            self.state_if_quiet(fence, &txn, state)?
        } else {
            None
        };
        Ok(RegisterDetectorAsk { cut, drop_bound, witnessed_equals_cut, hashes, state_by_db })
    }

    /// Answer a peer's register-detector ask in **one** read transaction (facts only).
    pub fn register_detector_reply(
        &self,
        cut: &VersionVector,
        drop_bound: Option<Hlc>,
        asker_hashes: &BTreeMap<String, DbFactHashes>,
        asked_facts: &[RegisterFact],
    ) -> Result<RegisterDetectorReply> {
        Ok(self
            .register_detector_reply_with_state(
                cut,
                drop_bound,
                asker_hashes,
                asked_facts,
                false,
                None,
            )?
            .facts)
    }

    /// Answer a peer's register-detector ask in **one** read transaction, including the
    /// observe-only applied state comparison when BOTH sides are exactly at `cut`.
    ///
    /// - Always compares the uncollected part at `cut`.
    /// - Compares the drop part at `(cut, drop_bound)` only when this member's own horizon (read
    ///   in the same transaction) is at or below `drop_bound`; otherwise answers
    ///   [`DropCompareReply::NotCompared`] with this member's horizon while still answering the
    ///   uncollected part.
    /// - Answers every fact in `asked_facts` from the same read transaction, ignoring `cut` and
    ///   `drop_bound` and gating `CollectionDrop` by this member's servable figure vector
    ///   (`figure_vector()`).
    /// - Compares applied state hashes only when `asker_witnessed_equals_cut` is true AND this
    ///   member's own witnessed vector read in the same transaction equals `cut`; any database
    ///   where either side owes a sweep answers `OwedSweep` and is skipped. Not compared at all
    ///   (`NotAtCut`) when an apply that can change the hashed state was in flight here while it
    ///   was hashed ([`ApplyFence`]), counted in `kimmy_register_state_skipped_busy_total`.
    pub fn register_detector_reply_with_state(
        &self,
        cut: &VersionVector,
        drop_bound: Option<Hlc>,
        asker_hashes: &BTreeMap<String, DbFactHashes>,
        asked_facts: &[RegisterFact],
        asker_witnessed_equals_cut: bool,
        asker_state_by_db: Option<&BTreeMap<String, RegisterStateDbHash>>,
    ) -> Result<RegisterDetectorReplyWithState> {
        let fence = self.state_fence_read();
        let txn = self.db().begin_read()?;
        let snap = read_store_snapshot(&txn)?;

        // 1 & 2. Both compactable register facts (`uncollected`) and `drops` are gated strictly
        // above `drop_bound = max(asker_horizon, peer_horizon)`. When this responder's own
        // tombstone horizon lies strictly above the asker's `drop_bound`, skip both comparisons
        // (returning empty `uncollected_differing` and `DropCompareReply::NotCompared`) so the
        // asker learns our horizon and compares cleanly on the next contact with zero false diffs.
        let horizon_above_bound = match (snap.horizon, drop_bound) {
            (Some(peer_h), Some(bound)) => peer_h > bound,
            (Some(_), None) => true,
            (None, _) => false,
        };
        let (uncollected_differing, drops) = if horizon_above_bound {
            (
                BTreeMap::new(),
                DropCompareReply::NotCompared {
                    peer_horizon: snap.horizon.expect("checked Some above"),
                },
            )
        } else {
            let own_uncollected = snap.uncollected_at_cut(cut, drop_bound, None);
            let mut all_dbs: BTreeSet<String> = BTreeSet::new();
            all_dbs.extend(asker_hashes.keys().cloned());
            all_dbs.extend(own_uncollected.keys().cloned());

            let mut uncollected_differing: BTreeMap<String, Vec<ListedRegisterFact>> =
                BTreeMap::new();
            for db in &all_dbs {
                let asker_hash = asker_hashes.get(db).map_or(EMPTY_FACT_HASH, |h| h.uncollected);
                let own_facts = own_uncollected.get(db).map(Vec::as_slice).unwrap_or(&[]);
                let own_hash = hash_fact_set(HASH_DOMAIN_UNCOLLECTED, own_facts);
                if own_hash != asker_hash {
                    uncollected_differing.insert(db.clone(), own_facts.to_vec());
                }
            }

            let own_drops = snap.drops_in_range(cut, drop_bound, None);
            let mut drop_dbs: BTreeSet<String> = BTreeSet::new();
            drop_dbs.extend(asker_hashes.keys().cloned());
            drop_dbs.extend(own_drops.keys().cloned());
            let mut differing: BTreeMap<String, Vec<ListedRegisterFact>> = BTreeMap::new();
            for db in &drop_dbs {
                let asker_hash = asker_hashes.get(db).map_or(EMPTY_FACT_HASH, |h| h.drops);
                let own_facts = own_drops.get(db).map(Vec::as_slice).unwrap_or(&[]);
                let own_hash = hash_fact_set(HASH_DOMAIN_DROPS, own_facts);
                if own_hash != asker_hash {
                    differing.insert(db.clone(), own_facts.to_vec());
                }
            }
            (uncollected_differing, DropCompareReply::Compared { differing })
        };

        // 3. Per-fact answers from the same read transaction.
        let fact_answers = asked_facts.iter().map(|fact| snap.answer_fact(fact)).collect();

        // 4. Observe-only applied state hash comparison: gated strictly on BOTH sides being at
        //    exact `cut` (equal coverage, read in this same transaction).
        let peer_witnessed_equals_cut = snap.witnessed.covers(cut) && cut.covers(&snap.witnessed);
        let state = if asker_witnessed_equals_cut && peer_witnessed_equals_cut {
            if let Some(asker_state) = asker_state_by_db {
                let own_state = compute_state_by_db(self, &txn, &snap)?;
                match self.state_if_quiet(fence, &txn, own_state)? {
                    Some(own_state) => {
                        RegisterStateReply::Compared(compare_state_hashes(asker_state, &own_state))
                    }
                    None => RegisterStateReply::NotAtCut,
                }
            } else {
                RegisterStateReply::NotAtCut
            }
        } else {
            RegisterStateReply::NotAtCut
        };

        Ok(RegisterDetectorReplyWithState {
            facts: RegisterDetectorReply { uncollected_differing, drops, fact_answers },
            state,
        })
    }

    /// Classify a responder's reply into what this member lacks vs what the peer lacks, in
    /// **one** read transaction.
    ///
    /// - A parked fact on this member is excused unless `passed_marks.excuse_ended(&stamp)` is true.
    /// - A drop fact is counted lacking only strictly above `drop_bound`.
    /// - Uncollected facts (`Binding`, `Recreation`, `StageCreation`, `RegisterDrop`) are counted
    ///   lacking at any stamp.
    /// - `peer_lacks_uncollected` and `peer_lacks_drops` are computed by set difference across the
    ///   differing databases (matching by canonical `(kind, name_id, stamp)` regardless of DB
    ///   bucket so a nameless drop fact bucketed under `""` never produces a false `peer_lacks`).
    pub fn register_detector_finding(
        &self,
        cut: &VersionVector,
        drop_bound: Option<Hlc>,
        reply: &RegisterDetectorReply,
        passed_marks: &PassedMarks,
    ) -> Result<RegisterDetectorFinding> {
        let txn = self.db().begin_read()?;
        let snap = read_store_snapshot(&txn)?;

        let mut finding = RegisterDetectorFinding::default();

        // 1. Uncollected differing DBs (gated strictly above `drop_bound`).
        if !reply.uncollected_differing.is_empty() {
            let mut peer_uncollected: BTreeSet<RegisterFact> = BTreeSet::new();
            for peer_facts in reply.uncollected_differing.values() {
                for listed in peer_facts {
                    if !listed.fact.kind.is_uncollected() {
                        continue;
                    }
                    peer_uncollected.insert(listed.fact);
                    if drop_bound.is_some_and(|b| listed.fact.stamp.hlc <= b) {
                        continue;
                    }
                    match snap.local_recorded(&listed.fact) {
                        LocalRecorded::Unparked => {}
                        LocalRecorded::Parked => {
                            if passed_marks.excuse_ended(&listed.fact.stamp) {
                                finding.asker_lacks.push(MissingRegisterFact {
                                    fact: listed.fact,
                                    parked_on_peer: listed.parked,
                                    stage_created: listed.stage_created,
                                    parked_excuse_ended: true,
                                });
                            }
                        }
                        LocalRecorded::Absent => {
                            finding.asker_lacks.push(MissingRegisterFact {
                                fact: listed.fact,
                                parked_on_peer: listed.parked,
                                stage_created: listed.stage_created,
                                parked_excuse_ended: false,
                            });
                        }
                    }
                }
            }
            let own_uncollected = snap.uncollected_at_cut(cut, drop_bound, Some(passed_marks));
            finding.peer_lacks_uncollected = reply.uncollected_differing.keys().any(|db| {
                own_uncollected.get(db).is_some_and(|list| {
                    list.iter().any(|item| !peer_uncollected.contains(&item.fact))
                })
            });
        }

        // 2. Drops part.
        match &reply.drops {
            DropCompareReply::NotCompared { peer_horizon } => {
                finding.peer_horizon_not_compared = Some(*peer_horizon);
            }
            DropCompareReply::Compared { differing } => {
                if !differing.is_empty() {
                    let mut peer_drops: BTreeSet<RegisterFact> = BTreeSet::new();
                    for peer_facts in differing.values() {
                        for listed in peer_facts {
                            if listed.fact.kind != RegisterFactKind::CollectionDrop {
                                continue;
                            }
                            peer_drops.insert(listed.fact);
                            if drop_bound.is_some_and(|b| listed.fact.stamp.hlc <= b) {
                                continue;
                            }
                            match snap.local_recorded(&listed.fact) {
                                LocalRecorded::Unparked => {}
                                LocalRecorded::Parked => {
                                    if passed_marks.excuse_ended(&listed.fact.stamp) {
                                        finding.asker_lacks.push(MissingRegisterFact {
                                            fact: listed.fact,
                                            parked_on_peer: listed.parked,
                                            stage_created: None,
                                            parked_excuse_ended: true,
                                        });
                                    }
                                }
                                LocalRecorded::Absent => {
                                    finding.asker_lacks.push(MissingRegisterFact {
                                        fact: listed.fact,
                                        parked_on_peer: listed.parked,
                                        stage_created: None,
                                        parked_excuse_ended: false,
                                    });
                                }
                            }
                        }
                    }
                    let own_drops = snap.drops_in_range(cut, drop_bound, Some(passed_marks));
                    finding.peer_lacks_drops = differing.keys().any(|db| {
                        own_drops.get(db).is_some_and(|list| {
                            list.iter().any(|item| !peer_drops.contains(&item.fact))
                        })
                    });
                }
            }
        }

        finding.asker_lacks.sort();
        finding.asker_lacks.dedup();
        Ok(finding)
    }

    /// Answer per-fact queries alone in **one** read transaction (convenience entry point for
    /// tests and callers that do not need hash comparison).
    pub fn register_detector_answer_facts(
        &self,
        asked_facts: &[RegisterFact],
    ) -> Result<Vec<RegisterFactAnswer>> {
        let txn = self.db().begin_read()?;
        let snap = read_store_snapshot(&txn)?;
        Ok(asked_facts.iter().map(|fact| snap.answer_fact(fact)).collect())
    }

    /// [`ApplyFence::read`], and whether a snapshot pull is in flight, read before a state
    /// check's read transaction opens.
    fn state_fence_read(&self) -> FenceReading {
        let reading = self.register_apply_fence().read();
        FenceReading { pulling: !self.pulls_in_flight.lock().is_empty(), ..reading }
    }

    /// `state`, hashed in `txn`, when no apply that can change it was in flight from `before`
    /// until now, no snapshot pull then or now, and no pull's pages part applied in `txn`;
    /// otherwise `None`, counted as a comparison skipped busy.
    fn state_if_quiet(
        &self,
        before: FenceReading,
        txn: &redb::ReadTransaction,
        state: BTreeMap<String, RegisterStateDbHash>,
    ) -> Result<Option<BTreeMap<String, RegisterStateDbHash>>> {
        #[cfg(any(test, feature = "test-hooks"))]
        if self.register_apply_fence().ignored.load(std::sync::atomic::Ordering::SeqCst) {
            return Ok(Some(state));
        }
        if !before.pulling
            && self.register_apply_fence().quiet_since(before)
            && self.pulls_in_flight.lock().is_empty()
            && !snapshot_pull_part_applied(txn)?
        {
            Ok(Some(state))
        } else {
            self.record_state_skipped_busy();
            Ok(None)
        }
    }

    /// A test's: take a guard of the state check's fence and let it go, as an apply that begins
    /// and ends while a check hashes.
    #[cfg(test)]
    pub(crate) fn pass_through_the_state_check_fence_for_test(&self) {
        drop(self.register_apply_fence().enter());
    }

    /// A test's: whether the state check on this member hashes whatever apply is in flight, to look
    /// at what the fence keeps from it.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn ignore_state_check_fence_for_test(&self, ignore: bool) {
        self.register_apply_fence().ignored.store(ignore, std::sync::atomic::Ordering::SeqCst);
    }

    /// A test's: set the definition floor of the standing row of `db.name` here alone, a field the
    /// state check hashes, with no entry and no change to the witnessed vector: a difference that
    /// lasts.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn set_definition_floor_for_test(
        &self,
        db: &str,
        name: &str,
        floor: Option<Hlc>,
    ) -> Result<()> {
        let txn = self.begin_write(crate::engine::WriterHolder::Ddl)?;
        {
            let mut collections = txn.open_table(tables::COLLECTIONS)?;
            let raw = collections
                .get((db, name))?
                .map(|row| row.value().to_vec())
                .ok_or_else(|| StorageError::Corrupt(format!("no collection {db}.{name}")))?;
            let mut meta: CollectionMeta = serde_json::from_slice(&raw)?;
            meta.definition_floor = floor;
            collections.insert((db, name), serde_json::to_vec(&meta)?.as_slice())?;
        }
        txn.commit()
    }

    /// Compute the raw applied state hash for `db` ignoring the owed-sweep gate (test-only helper
    /// used to assert the premise that two members with a stopped sweep differ in a hashed field).
    #[cfg(test)]
    pub(crate) fn register_state_hash_ignoring_sweep_for_test(&self, db: &str) -> Result<[u8; 16]> {
        let txn = self.db().begin_read()?;
        let snap = read_store_snapshot(&txn)?;
        let standing_by_db = read_standing_collections_by_db(&txn)?;
        hash_db_state(self, &txn, &snap, db, standing_by_db.get(db))
    }
}
