//! Swap register carry sizing and growth warnings (ADR-272).
//!
//! Every member computes `kimmy_snapshot_register_carry_bytes` directly from its
//! own swap register tables without copying row bytes, rather than waiting until
//! it serves a snapshot page. When the measured carry reaches a quarter or half
//! of [`register_limit()`], the member logs a warning with an independent hourly
//! rate limit per threshold.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use kimmy_core::{CollectionId, RegisterEvent};
use redb::{ReadableTable, ReadableTableMetadata};
use tracing::warn;

use crate::error::{Result, StorageError};
use crate::snapshot::{CARRIED_ROW_FRAME, CARRY_FRAME, CARRY_ROW_FRAME, SNAPSHOT_PAGE_BYTES};
use crate::tables;

/// How often each threshold warning may be logged: once an hour.
pub(crate) const REGISTER_CARRY_WARN_EVERY_MS: u64 = 60 * 60 * 1000;

/// Sentinel stored in `*_warned_ms` before any warning has fired for that threshold.
const NEVER_WARNED: u64 = u64::MAX;

/// The budget the swap register's carry is warned against, in bytes: the size
/// whose part of a join takes five minutes on the reference hardware.
///
/// Returns [`SNAPSHOT_PAGE_BYTES`] (63 MiB) until the large-join measurement
/// sets the five-minute constant.
pub const fn register_limit() -> usize {
    SNAPSHOT_PAGE_BYTES
}

/// Which warning band a measured carry size falls into.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WarningBand {
    Quarter,
    Half,
}

/// Format the operator warning for `band` and `bytes`.
pub(crate) fn warning_message(band: WarningBand, bytes: usize) -> String {
    let fraction = match band {
        WarningBand::Quarter => "a quarter",
        WarningBand::Half => "half",
    };
    format!(
        "the swap register is {bytes} bytes, {fraction} of what a joining member takes in five \
         minutes; a join still works and takes longer; retention compacts superseded history past \
         tombstone_retention_secs"
    )
}

/// Measured register carry size and row counts from a single read transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RegisterCarryMeasure {
    pub(crate) bytes: usize,
    pub(crate) stage_rows: usize,
    pub(crate) events: usize,
}

/// Per-engine gauge and independent hourly warning trackers for the swap register carry.
#[derive(Debug)]
pub(crate) struct RegisterCarryState {
    bytes: AtomicU64,
    /// Full measurements of the register tables taken since start.
    measurements: AtomicU64,
    warnings_total: AtomicU64,
    quarter_warnings: AtomicU64,
    half_warnings: AtomicU64,
    quarter_warned_ms: AtomicU64,
    half_warned_ms: AtomicU64,
}

impl Default for RegisterCarryState {
    fn default() -> Self {
        Self::new()
    }
}

impl RegisterCarryState {
    pub(crate) const fn new() -> Self {
        Self {
            bytes: AtomicU64::new(0),
            measurements: AtomicU64::new(0),
            warnings_total: AtomicU64::new(0),
            quarter_warnings: AtomicU64::new(0),
            half_warnings: AtomicU64::new(0),
            quarter_warned_ms: AtomicU64::new(NEVER_WARNED),
            half_warned_ms: AtomicU64::new(NEVER_WARNED),
        }
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.bytes.load(Relaxed)
    }

    pub(crate) fn measurements(&self) -> u64 {
        self.measurements.load(Relaxed)
    }

    pub(crate) fn note_measured(&self) {
        self.measurements.fetch_add(1, Relaxed);
    }

    pub(crate) fn warnings_total(&self) -> u64 {
        self.warnings_total.load(Relaxed)
    }

    pub(crate) fn quarter_warnings(&self) -> u64 {
        self.quarter_warnings.load(Relaxed)
    }

    pub(crate) fn half_warnings(&self) -> u64 {
        self.half_warnings.load(Relaxed)
    }

    /// Store the latest carry size and emit a quarter or half warning if due.
    ///
    /// Each band keeps its own hourly rate limit, so crossing from the quarter
    /// band into the half band warns immediately without waiting for the
    /// quarter timer to expire. When the carry is already at or above half, only
    /// the half band is evaluated.
    pub(crate) fn record(
        &self,
        bytes: usize,
        stage_rows: usize,
        events: usize,
        limit: usize,
        now_ms: u64,
    ) {
        self.bytes.store(bytes as u64, Relaxed);
        if limit == 0 {
            return;
        }
        let band = if bytes.saturating_mul(2) >= limit {
            WarningBand::Half
        } else if bytes.saturating_mul(4) >= limit {
            WarningBand::Quarter
        } else {
            return;
        };

        let (timer, counter) = match band {
            WarningBand::Quarter => (&self.quarter_warned_ms, &self.quarter_warnings),
            WarningBand::Half => (&self.half_warned_ms, &self.half_warnings),
        };
        if !try_claim_warn(timer, now_ms) {
            return;
        }
        counter.fetch_add(1, Relaxed);
        self.warnings_total.fetch_add(1, Relaxed);
        let message = warning_message(band, bytes);
        warn!(bytes, limit, stage_rows, events, "{message}");
    }
}

/// Atomically claim the hourly warning slot for one threshold at `now_ms`.
fn try_claim_warn(last_warned_ms: &AtomicU64, now_ms: u64) -> bool {
    let mut current = last_warned_ms.load(Relaxed);
    loop {
        if current != NEVER_WARNED && now_ms.saturating_sub(current) < REGISTER_CARRY_WARN_EVERY_MS
        {
            return false;
        }
        match last_warned_ms.compare_exchange_weak(current, now_ms, Relaxed, Relaxed) {
            Ok(_) => return true,
            Err(observed) => current = observed,
        }
    }
}

/// Measure what a snapshot carry of this member's swap register weighs in bytes,
/// without copying row keys or values.
///
/// Matches `RegisterCarry::encoded_len() + names_bytes` from
/// `Engine::snapshot_register_carry` byte for byte:
/// - `CARRY_FRAME` for the carry wrapper;
/// - every row of `REGISTER`, `REGISTER_STAGES`, and `REGISTER_POST` (`key + value + CARRY_ROW_FRAME`);
/// - every stage in `REGISTER_STAGES` whose physical collection is no longer in `COLLECTIONS`
///   (`key + CARRY_ROW_FRAME`, i.e. `not_alive`);
/// - every unique `REGISTER_NAMES` row referenced by an event in `REGISTER` (and by a
///   recreation `RegisterEvent::Create`'s physical id), counted as `key + value + CARRIED_ROW_FRAME`.
pub(crate) fn measure_register_carry_in(
    txn: &redb::ReadTransaction,
) -> Result<RegisterCarryMeasure> {
    let register = open_optional(txn, tables::REGISTER)?;
    let stages = open_optional(txn, tables::REGISTER_STAGES)?;
    let posts = open_optional(txn, tables::REGISTER_POST)?;

    let register_empty = match &register {
        Some(t) => t.is_empty()?,
        None => true,
    };
    let stages_empty = match &stages {
        Some(t) => t.is_empty()?,
        None => true,
    };
    let posts_empty = match &posts {
        Some(t) => t.is_empty()?,
        None => true,
    };
    if register_empty && stages_empty && posts_empty {
        return Ok(RegisterCarryMeasure { bytes: CARRY_FRAME, stage_rows: 0, events: 0 });
    }

    let mut bytes = CARRY_FRAME;
    let mut events = 0_usize;
    let mut stage_rows = 0_usize;

    if let Some(table) = &register {
        let names_table = open_optional(txn, tables::REGISTER_NAMES)?;
        let mut seen_names: BTreeSet<u64> = BTreeSet::new();
        let mut databases: BTreeMap<u64, Option<String>> = BTreeMap::new();

        for row in table.iter()? {
            let (key, value) = row?;
            let k = key.value();
            let v = value.value();
            events += 1;
            bytes += k.len() + v.len() + CARRY_ROW_FRAME;

            if k.len() < 8 {
                continue;
            }
            let Some(names) = &names_table else {
                continue;
            };
            let id = u64::from_be_bytes(k[..8].try_into().expect("8 bytes"));
            if let std::collections::btree_map::Entry::Vacant(slot) = databases.entry(id) {
                let id_key = id.to_be_bytes();
                let db = match names.get(id_key.as_slice())? {
                    Some(held) => {
                        let raw = held.value();
                        if seen_names.insert(id) {
                            bytes += id_key.len() + raw.len() + CARRIED_ROW_FRAME;
                        }
                        crate::register::names_of(&id_key, raw).ok().map(|(db, _, _)| db)
                    }
                    None => None,
                };
                slot.insert(db);
            }
            if let Ok(RegisterEvent::Create { physical }) = RegisterEvent::decode(v)
                && let Some(Some(db)) = databases.get(&id)
            {
                let physical_id = CollectionId::derive(db, &physical).0;
                if seen_names.insert(physical_id) {
                    let phys_key = physical_id.to_be_bytes();
                    if let Some(held) = names.get(phys_key.as_slice())? {
                        bytes += phys_key.len() + held.value().len() + CARRIED_ROW_FRAME;
                    }
                }
            }
        }
    }

    if let Some(table) = &stages {
        let collections = open_optional(txn, tables::COLLECTIONS)?;
        let mut not_alive_ids: Vec<Vec<u8>> = Vec::new();
        for row in table.iter()? {
            let (key, value) = row?;
            let k = key.value();
            let v = value.value();
            stage_rows += 1;
            bytes += k.len() + v.len() + CARRY_ROW_FRAME;

            let (db, physical) = crate::register::stage_row_names(k, v)
                .map_err(|reason| StorageError::Corrupt(reason.into()))?;
            let alive = match &collections {
                Some(colls) => colls.get((db.as_str(), physical.as_str()))?.is_some(),
                None => false,
            };
            if !alive {
                bytes += k.len() + CARRY_ROW_FRAME;
                not_alive_ids.push(k.to_vec());
            }
        }
        if !not_alive_ids.is_empty() {
            let newest = crate::register::not_alive_stage_newest_events(txn, &not_alive_ids)?;
            bytes += newest.len() * (8 + kimmy_core::Stamp::KEY_LEN + CARRY_ROW_FRAME);
        }
    }

    if let Some(table) = &posts {
        for row in table.iter()? {
            let (key, value) = row?;
            bytes += key.value().len() + value.value().len() + CARRY_ROW_FRAME;
        }
    }

    for (key, value) in crate::out_loss::carry_late_from_rows(txn)? {
        bytes += key.len() + value.len() + CARRY_ROW_FRAME;
    }

    Ok(RegisterCarryMeasure { bytes, stage_rows, events })
}

fn open_optional<K: redb::Key + 'static, V: redb::Value + 'static>(
    txn: &redb::ReadTransaction,
    def: redb::TableDefinition<'_, K, V>,
) -> Result<Option<redb::ReadOnlyTable<K, V>>> {
    match txn.open_table(def) {
        Ok(table) => Ok(Some(table)),
        Err(redb::TableError::TableDoesNotExist(_)) => Ok(None),
        Err(e) => Err(e.into()),
    }
}
