//! Durable storage state for register divergence repair: confirmation writes (state-held rows +
//! pending repair records in one write transaction), per-pull discharge evaluation at the grant,
//! and backup/restore validation.

use std::collections::{BTreeMap, BTreeSet};

use kimmy_core::{Hlc, NodeId, Origin, VersionVector};
use redb::{ReadableDatabase, ReadableTable};
use serde::{Deserialize, Serialize};

use crate::ended_marks;
use crate::engine::{Engine, WriterHolder};
use crate::error::{Result, StorageError};
use crate::register;
use crate::register_detector::{RegisterDropKind, RegisterFact, RegisterFactKind};
use crate::snapshot::CarriedFactNote;
use crate::tables;

/// Protocol and storage bound: maximum number of facts named by one pending repair record (and by
/// one divergence ask). Tests may lower this bound via [`Engine::confirm_register_finding_with_bound`].
pub const MAX_ASK_FACTS: usize = 256;

/// One durable pending register repair record stored in [`tables::REGISTER_REPAIR_RECORDS`].
///
/// Created at confirmation of a register finding (or hidden-physical stop), carried by backups,
/// never retired by the tombstone horizon, and cleared only inside a completed whole-database
/// pull's grant transaction once that pull carries every named fact unparked and this member
/// records every named fact after carry apply.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingRegisterRepairRecord {
    /// Monotonic record identifier (never reused).
    pub id: u64,
    /// Peer whose answer confirmed the recordable facts (where the repair pull starts).
    pub peer: NodeId,
    /// Canonical sorted, deduplicated facts that a single whole pull must bring to discharge this
    /// record (`1 <= facts.len() <= max_facts_per_record`).
    pub facts: Vec<RegisterFact>,
    /// Canonical sorted, deduplicated origins (`Origin`) named by `facts`.
    pub origins: Vec<Origin>,
}

/// Outcome of one confirmation transaction ([`Engine::confirm_register_finding`]).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RegisterConfirmationOutcome {
    /// IDs of pending records newly created by this confirmation.
    pub created_record_ids: Vec<u64>,
    /// State-held rows raised by this confirmation: `(origin, hlc)`.
    pub state_held_raised: Vec<(Origin, Hlc)>,
}

/// Outcome of evaluating pending register repair records inside a completed whole-database pull's
/// grant transaction.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RegisterGrantDischarge {
    /// Pending repair record IDs cleared by this grant.
    pub discharged_record_ids: Vec<u64>,
    /// True if an own-origin state-held row was raised to the pull's grant in this transaction.
    pub own_origin_row_raised: bool,
    /// Number of stored cursor rows in `SNAPSHOT_PROGRESS` updated to drop discharged record IDs.
    pub cursor_rows_updated: usize,
}

fn read_witnessed_in_write(txn: &crate::capture::Txn) -> Result<VersionVector> {
    let table = txn.open_table(tables::OPLOG_WITNESSED)?;
    let mut vv = VersionVector::new();
    for row in table.iter()? {
        let (key, value) = row?;
        let origin_bytes: [u8; Origin::LEN] = key
            .value()
            .try_into()
            .map_err(|_| StorageError::Corrupt("witnessed vector key is not an origin".into()))?;
        let hlc_bytes: [u8; kimmy_core::HLC_ENCODED_LEN] = value
            .value()
            .try_into()
            .map_err(|_| StorageError::Corrupt("witnessed vector value is not an HLC".into()))?;
        vv.insert(Origin::from_bytes(origin_bytes), Hlc::from_bytes(hlc_bytes));
    }
    Ok(vv)
}

fn next_record_id_in_txn(txn: &crate::capture::Txn, max_existing: u64) -> Result<u64> {
    let mut meta = txn.open_table(tables::META)?;
    let stored = match meta.get(tables::META_REGISTER_REPAIR_NEXT_ID)? {
        Some(raw) => {
            let bytes: [u8; 8] = raw.value().try_into().map_err(|_| {
                StorageError::Corrupt("register_repair_next_id meta value is not a u64".into())
            })?;
            u64::from_be_bytes(bytes)
        }
        None => 1,
    };
    let next = stored.max(max_existing.saturating_add(1)).max(1);
    meta.insert(
        tables::META_REGISTER_REPAIR_NEXT_ID,
        next.saturating_add(1).to_be_bytes().as_slice(),
    )?;
    Ok(next)
}

fn raise_next_record_id_in_table(
    meta: &mut crate::capture::Table<'_, &str, &[u8]>,
    restored_id: u64,
) -> Result<()> {
    let stored = match meta.get(tables::META_REGISTER_REPAIR_NEXT_ID)? {
        Some(raw) if raw.value().len() == 8 => {
            u64::from_be_bytes(raw.value().try_into().expect("8 bytes"))
        }
        _ => 1,
    };
    let want = restored_id.saturating_add(1);
    if want > stored {
        meta.insert(tables::META_REGISTER_REPAIR_NEXT_ID, want.to_be_bytes().as_slice())?;
    }
    Ok(())
}

/// Whether this member currently records `fact` unparked inside `txn` (after carry apply and
/// settle in the grant transaction). Never reads `ENDED_MARKS`.
fn fact_recorded_in_write_txn(txn: &crate::capture::Txn, fact: &RegisterFact) -> Result<bool> {
    match fact.kind {
        RegisterFactKind::Binding
        | RegisterFactKind::Recreation
        | RegisterFactKind::StageCreation => register::detector_has_fact_in_write_txn(txn, fact),
        RegisterFactKind::RegisterDrop(drop_kind) => {
            let byte = match drop_kind {
                RegisterDropKind::Drop => ended_marks::KIND_DROP,
                RegisterDropKind::DatabaseDrop => ended_marks::KIND_DATABASE_DROP,
            };
            ended_marks::has_register_drop_in_write_txn(txn, fact.name_id, &fact.stamp, byte)
        }
        RegisterFactKind::CollectionDrop => {
            if ended_marks::has_fact_in_write_txn(txn, fact.name_id, &fact.stamp)? {
                return Ok(true);
            }
            ended_marks::has_register_drop_in_write_txn(
                txn,
                fact.name_id,
                &fact.stamp,
                ended_marks::KIND_DROP,
            )
        }
    }
}

/// Evaluate all pending register repair records inside a completed whole-database pull's grant
/// transaction (after carry apply and settle).
///
/// 1. If any pending record names an origin of `self_node`, raises the own-origin state-held row
///    to `granted.get(origin)` unconditionally (whether or not any record discharges).
/// 2. Discharges every pending record whose EVERY named fact was carried unparked by this pull
///    (`pull_notes`) AND is recorded unparked by this member in `txn`.
/// 3. Removes every discharged record ID from every stored cursor row in `SNAPSHOT_PROGRESS` in
///    this same transaction.
pub(crate) fn evaluate_register_repair_grant_in_txn(
    txn: &crate::capture::Txn,
    self_node: NodeId,
    granted: &VersionVector,
    pull_notes: &[CarriedFactNote],
) -> Result<RegisterGrantDischarge> {
    let pending: Vec<PendingRegisterRepairRecord> = {
        let table = txn.open_table(tables::REGISTER_REPAIR_RECORDS)?;
        let mut out = Vec::new();
        for row in table.iter()? {
            let (_, value) = row?;
            let rec: PendingRegisterRepairRecord = serde_json::from_slice(value.value())?;
            out.push(rec);
        }
        out
    };
    if pending.is_empty() {
        return Ok(RegisterGrantDischarge::default());
    }

    let mut outcome = RegisterGrantDischarge::default();

    // 1. Own-origin grant row: written for EVERY completed whole pull while any pending record
    //    names an origin of this member's own node, whether or not any record discharges.
    let mut own_origins: BTreeSet<Origin> = BTreeSet::new();
    for rec in &pending {
        for origin in &rec.origins {
            if origin.node == self_node {
                own_origins.insert(*origin);
            }
        }
    }
    for origin in own_origins {
        let grant_hlc = granted.get(origin);
        if grant_hlc > Hlc::ZERO && Engine::record_state_held_at_in_txn(txn, origin, grant_hlc)? {
            outcome.own_origin_row_raised = true;
        }
    }

    // 2. Discharge evaluation: a pull BRINGS a fact iff its carry notes hold it unparked AND
    //    this member records it in `txn` after carry apply.
    let unparked_carried: BTreeSet<RegisterFact> =
        pull_notes.iter().filter(|n| !n.parked).map(|n| n.fact).collect();
    let mut to_remove: Vec<u64> = Vec::new();
    for rec in &pending {
        let mut all_brought = !rec.facts.is_empty();
        for fact in &rec.facts {
            if !unparked_carried.contains(fact) || !fact_recorded_in_write_txn(txn, fact)? {
                all_brought = false;
                break;
            }
        }
        if all_brought {
            to_remove.push(rec.id);
        }
    }

    if !to_remove.is_empty() {
        let mut table = txn.open_table(tables::REGISTER_REPAIR_RECORDS)?;
        for id in &to_remove {
            let _ = table.remove(*id)?;
        }
        drop(table);
        outcome.cursor_rows_updated =
            Engine::remove_discharged_records_from_cursors_in_txn(txn, &to_remove)?;
        outcome.discharged_record_ids = to_remove;
    }

    Ok(outcome)
}

/// Restore and validate one `T_REGISTER_REPAIR_RECORDS` backup record inside the restore write
/// transaction.
pub(crate) fn restore_repair_record_row(
    repair_records: &mut crate::capture::Table<'_, u64, &[u8]>,
    meta: &mut crate::capture::Table<'_, &str, &[u8]>,
    key: &[u8],
    value: &[u8],
) -> Result<()> {
    let damaged = |what: &str| {
        StorageError::Database(format!(
            "the backup is refused as damaged: {what}; nothing was restored"
        ))
    };
    let id_bytes: [u8; 8] =
        key.try_into().map_err(|_| damaged("a register repair record key of the wrong length"))?;
    let id = u64::from_be_bytes(id_bytes);
    let rec: PendingRegisterRepairRecord = serde_json::from_slice(value)
        .map_err(|_| damaged("a register repair record that does not decode"))?;
    if rec.id != id {
        return Err(damaged("a register repair record whose id disagrees with its key"));
    }
    if rec.facts.is_empty() {
        return Err(damaged("a register repair record naming no facts"));
    }
    repair_records.insert(id, value)?;
    raise_next_record_id_in_table(meta, id)?;
    Ok(())
}

impl Engine {
    /// Confirm a register finding (or hidden-physical stop) in **one** write transaction using
    /// [`MAX_ASK_FACTS`] as the per-record bound.
    pub fn confirm_register_finding(
        &self,
        peer: NodeId,
        confirmed_facts: &[RegisterFact],
        recordable_facts: &[RegisterFact],
    ) -> Result<RegisterConfirmationOutcome> {
        self.confirm_register_finding_with_bound(
            peer,
            confirmed_facts,
            recordable_facts,
            MAX_ASK_FACTS,
        )
    }

    /// Confirm a register finding (or hidden-physical stop) in **one** write transaction:
    ///
    /// 1. Raises state-held rows for every origin named by `confirmed_facts` (including facts
    ///    held only parked on the peer):
    ///    - Foreign origin (`origin.node != self.node_id()`): at THIS member's own witnessed
    ///      position for that origin (read in this transaction).
    ///    - Own origin (`origin.node == self.node_id()`): at the highest `hlc` among
    ///      `confirmed_facts` of that origin (never at this member's own witnessed position).
    /// 2. Creates durable pending repair records for `recordable_facts` (canonicalized by
    ///    sorting + deduplicating, then sliced into chunks of at most `max_facts_per_record`):
    ///    - An existing pending record for `peer` with the exact same fact set adds nothing.
    ///    - Any other set (including a subset or superset) adds a new record; nothing is ever
    ///      replaced or merged.
    pub fn confirm_register_finding_with_bound(
        &self,
        peer: NodeId,
        confirmed_facts: &[RegisterFact],
        recordable_facts: &[RegisterFact],
        max_facts_per_record: usize,
    ) -> Result<RegisterConfirmationOutcome> {
        let bound = max_facts_per_record.max(1);
        let txn = self.begin_write(WriterHolder::Repair)?;
        let mut outcome = RegisterConfirmationOutcome::default();
        let mut wrote = false;

        // 1. State-held rows for ALL confirmed facts' origins.
        if !confirmed_facts.is_empty() {
            let witnessed = read_witnessed_in_write(&txn)?;
            let mut max_confirmed_by_origin: BTreeMap<Origin, Hlc> = BTreeMap::new();
            for fact in confirmed_facts {
                let origin = fact.stamp.origin();
                max_confirmed_by_origin
                    .entry(origin)
                    .and_modify(|h| {
                        if fact.stamp.hlc > *h {
                            *h = fact.stamp.hlc;
                        }
                    })
                    .or_insert(fact.stamp.hlc);
            }
            let self_node = self.node_id();
            for (origin, highest_confirmed) in max_confirmed_by_origin {
                let target = if origin.node == self_node {
                    // Own origin: NEVER at own witnessed position — strictly at the highest
                    // confirmed lost fact stamp of this origin.
                    highest_confirmed
                } else {
                    // Foreign origin: at this member's own witnessed position for that origin.
                    witnessed.get(origin).max(highest_confirmed)
                };
                if target > Hlc::ZERO && Self::record_state_held_at_in_txn(&txn, origin, target)? {
                    outcome.state_held_raised.push((origin, target));
                    wrote = true;
                }
            }
        }

        // 2. Durable pending repair records for `recordable_facts` (canonical order, exact-set
        //    dedup per peer, never replacing or merging subsets/supersets).
        let mut canonical: Vec<RegisterFact> = recordable_facts.to_vec();
        canonical.sort_unstable();
        canonical.dedup();

        if !canonical.is_empty() {
            let (existing_for_peer, max_id) = {
                let table = txn.open_table(tables::REGISTER_REPAIR_RECORDS)?;
                let mut sets: Vec<Vec<RegisterFact>> = Vec::new();
                let mut max_id = 0u64;
                for row in table.iter()? {
                    let (id, value) = row?;
                    let id = id.value();
                    if id > max_id {
                        max_id = id;
                    }
                    let rec: PendingRegisterRepairRecord = serde_json::from_slice(value.value())?;
                    if rec.peer == peer {
                        sets.push(rec.facts);
                    }
                }
                (sets, max_id)
            };

            let mut current_max = max_id;
            for chunk in canonical.chunks(bound) {
                if existing_for_peer.iter().any(|existing| existing.as_slice() == chunk) {
                    continue;
                }
                let id = next_record_id_in_txn(&txn, current_max)?;
                current_max = id;
                let mut origins: Vec<Origin> = chunk.iter().map(|f| f.stamp.origin()).collect();
                origins.sort_unstable();
                origins.dedup();
                let rec = PendingRegisterRepairRecord { id, peer, facts: chunk.to_vec(), origins };
                let encoded = serde_json::to_vec(&rec)?;
                txn.open_table(tables::REGISTER_REPAIR_RECORDS)?.insert(id, encoded.as_slice())?;
                outcome.created_record_ids.push(id);
                wrote = true;
            }
        }

        if wrote {
            txn.commit()?;
        } else {
            txn.abort()?;
        }
        Ok(outcome)
    }

    /// All currently pending register repair records, in ascending `id` order.
    pub fn pending_register_repair_records(&self) -> Result<Vec<PendingRegisterRepairRecord>> {
        let txn = self.db().begin_read()?;
        let table = match txn.open_table(tables::REGISTER_REPAIR_RECORDS) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
            Err(e) => return Err(e.into()),
        };
        let mut out = Vec::new();
        for row in table.iter()? {
            let (_, value) = row?;
            out.push(serde_json::from_slice(value.value())?);
        }
        Ok(out)
    }

    /// Look up one pending register repair record by its `id`.
    pub fn pending_register_repair_record(
        &self,
        id: u64,
    ) -> Result<Option<PendingRegisterRepairRecord>> {
        let txn = self.db().begin_read()?;
        let table = match txn.open_table(tables::REGISTER_REPAIR_RECORDS) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        match table.get(id)? {
            Some(value) => Ok(Some(serde_json::from_slice(value.value())?)),
            None => Ok(None),
        }
    }
}
