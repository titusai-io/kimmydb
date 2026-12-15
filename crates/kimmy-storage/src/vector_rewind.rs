//! Document-scoped point-in-time rewind for vector shadow collections (RW1–RW8).
//!
//! Ordinary collections rewind per document key; vector shadow collections rewind **per source
//! document** (RW1). A document is planned whenever an applied row stamped above `T` or a removal
//! record minted above `T` names it (RW2). Its set at `T` is chosen from three lists of rows
//! stamped at or below `T` after striking history (RW3):
//! - `held`: currently held rows and rows removed after `T` whose cause is above `T`;
//! - `refused`: unapplied oplog entries and rows named as refused in `VECTOR_REMOVALS` of any time;
//! - `guard`: every removed row in `VECTOR_REMOVALS` of any time (blocks lower refused rows, never
//!   a candidate itself).
//!
//! Where any row of the chosen set cannot be had (neither held, nor in the oplog, nor kept whole
//! as an empty set), RW4 decides by the parent document **as the rewind leaves it**:
//! - (a) tombstone at or above the lost set's version -> leave nothing, not listed, nothing owed;
//! - (b) server embeds the collection -> give up (RW8) and go on;
//! - (c) otherwise -> stop and name every such document (writing nothing), or with
//!   `allow_missing_vectors` give each up (RW8) and go on.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};

use kimmy_core::{
    DocId, DocRecord, Epoch, Hlc, NodeId, OplogEntry, RemovalRecord, RemovedRow, SetHead, Stamp,
    VectorRecord,
};
use redb::ReadableDatabase;

use crate::codec;
use crate::engine::{Engine, WriteTxn};
use crate::error::{Result, StorageError};
use crate::index;
use crate::meta::CollectionMeta;
use crate::rewind::{MissingVectorDoc, RewindOptions, RewindOutcome};
use crate::tables;
use crate::vectors_owed::OwedVector;

/// A vector collection oplog entry stamped at or below `T` (history already struck).
pub(crate) struct LoggedVectorRow {
    pub entry: OplogEntry,
    pub record: VectorRecord,
    pub never_applied: bool,
}

/// The state of a parent document **as the rewind leaves it**.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ParentAtTarget {
    Absent,
    Live(Stamp),
    Tombstone(Stamp),
}

/// One currently held row of a planned document's run in a vector shadow.
pub(crate) struct HeldShadowRow {
    pub key: Vec<u8>,
    pub id: DocId,
    pub stamp: Stamp,
    pub document: bson::Document,
    pub record: VectorRecord,
    /// Whether this row is struck as history by the shadow's or parent's bound.
    pub history: bool,
}

/// Where the body of a chosen row comes from.
pub(crate) enum RowSource {
    /// Already stored in `DOCS` at this key and stamp: stays untouched.
    AlreadyHeld,
    /// Retained in `OPLOG` (applied or unapplied): restore from `entry.body` and unmark unapplied.
    InLog(OplogEntry),
    /// Kept whole in a `RemovedRow` or `RefusedRow` empty-set payload (fingerprints preserved).
    KeptEmptySet(VectorRecord),
    /// Neither held, nor in the oplog, nor kept whole: triggers RW4 if this set is chosen.
    Missing,
}

impl RowSource {
    /// Preference rank when the same `(key, stamp)` appears in multiple sources.
    fn priority(&self) -> u8 {
        match self {
            Self::AlreadyHeld => 3,
            Self::InLog(_) => 2,
            Self::KeptEmptySet(_) => 1,
            Self::Missing => 0,
        }
    }
}

struct Candidate {
    id: DocId,
    key: Vec<u8>,
    stamp: Stamp,
    rank: SetHead,
    is_empty_set: bool,
    source: RowSource,
}

/// One row of the winning set at `T` that can be had.
pub(crate) struct ChosenRow {
    pub id: DocId,
    pub key: Vec<u8>,
    pub stamp: Stamp,
    pub source: RowSource,
}

/// What the rewind will do to one planned document in a vector shadow collection.
pub(crate) enum VectorDocAction {
    /// Leave the exact rows of the chosen set, removing any other currently held rows.
    Restore(Vec<ChosenRow>),
    /// Remove all currently held rows; nothing put back and nothing owed (no set stood at `T`,
    /// empty set past cutoff, or RW4 case (a) tombstone >= lost version).
    Clear,
    /// RW8: remove all currently held rows (RW7(a) for rows `<= T`), put nothing back, and record
    /// the document on `vectors_owed`.
    GiveUp(OwedVector),
}

/// Planned change for one `(shadow, source)` document.
pub(crate) struct PlannedVectorDoc {
    pub shadow_id: u64,
    pub source: DocId,
    pub source_key: Vec<u8>,
    pub held_now: Vec<HeldShadowRow>,
    pub action: VectorDocAction,
}

/// Output of planning all vector shadow documents for a rewind.
pub(crate) struct VectorRewindPlan {
    pub docs: Vec<PlannedVectorDoc>,
    /// Case (b) documents given up on a server-embedded collection.
    pub given_up_server: Vec<MissingVectorDoc>,
    /// Case (c) documents given up when `allow_missing_vectors` is set.
    pub given_up_client: Vec<MissingVectorDoc>,
    /// Case (c) documents that stop the rewind when `allow_missing_vectors` is not set.
    pub missing_vectors: Vec<MissingVectorDoc>,
}

/// Extract `(source, decoded_record)` from a vector shadow oplog entry, falling back to parsing
/// `entry.doc_id` when the entry carries no body (e.g., a delete).
pub(crate) fn entry_source(entry: &OplogEntry) -> Option<(DocId, Option<VectorRecord>)> {
    if let Some(body) = &entry.body
        && let Ok(record) = bson::deserialize_from_slice::<VectorRecord>(body)
    {
        return Some((record.source.clone(), Some(record)));
    }
    let id = entry.doc_id.as_ref()?;
    let (chunk_source, _) = VectorRecord::parse_id(id)?;
    let source = chunk_source.document()?;
    Some((source, None))
}

/// An applied entry above `T` for one chunk key of a planned document: its `kind` tells whether a
/// prior row stood at that key at `T` (anything other than `OpKind::Insert`) when that row's own
/// entry was collected by retention and replaced in place (so no removal record was written).
pub(crate) struct VectorAfterEntry {
    pub row_key: Vec<u8>,
    /// True when this entry above `T` is a non-`Insert` (`Replace`, `Update`, `Delete`), proving
    /// a prior row stood at `row_key` at `T`.
    pub non_insert: bool,
    /// True when this entry above `T` is a cleanup marker (`marker: true`), which is only written
    /// after removing at least one held chunk.
    pub is_cleanup_marker: bool,
    /// Set when the entry above `T` is a cleanup marker whose own delete happened at or before `T`
    /// (`record.marker && record.set <= until`): rows ended by that marker were already ended at `T`.
    pub ended_at_or_before_t: Option<SetHead>,
}

/// Plan every document of every standing vector shadow collection that RW2 names.
#[allow(clippy::too_many_arguments)]
pub(crate) fn plan_vector_documents(
    engine: &Engine,
    until: Hlc,
    horizon: Hlc,
    options: RewindOptions,
    collections: &HashMap<u64, CollectionMeta>,
    vector_log: &HashMap<(u64, Vec<u8>), Vec<LoggedVectorRow>>,
    planned_from_oplog: BTreeMap<(u64, Vec<u8>), DocId>,
    earliest_after_by_doc: &HashMap<(u64, Vec<u8>), Vec<VectorAfterEntry>>,
    memo: &mut crate::sync::Memo,
    parent_state: impl Fn(&CollectionMeta, &DocId, &[u8]) -> Result<ParentAtTarget>,
    unheard_at_target: impl Fn(&CollectionMeta, &[u8], &VectorRecord) -> Result<bool>,
    unrecoverable: &mut Vec<(u64, String)>,
) -> Result<VectorRewindPlan> {
    let collections_by_name: HashMap<(&str, &str), &CollectionMeta> =
        collections.values().map(|m| ((m.db.as_str(), m.name.as_str()), m)).collect();
    let empty_cutoff = engine.empty_sets_collected_through()?;

    let read_txn = engine.db().begin_read()?;
    let all_removals = crate::vector_removal::all_records(&read_txn)?;

    // RW2: add every document named by a removal record minted strictly above `until`.
    let mut planned: BTreeMap<(u64, Vec<u8>), DocId> = planned_from_oplog;
    let mut removals_by_doc: HashMap<(u64, Vec<u8>), Vec<RemovalRecord>> = HashMap::new();
    for record in all_removals {
        if !collections
            .get(&record.collection.0)
            .is_some_and(|meta| kimmy_core::vector_meta::is_shadow(&meta.name))
        {
            continue;
        }
        let Ok(source_key) = crate::docs::doc_key(&record.removal.source) else {
            continue;
        };
        if record.time > until {
            planned
                .entry((record.collection.0, source_key.clone()))
                .or_insert_with(|| record.removal.source.clone());
        }
        removals_by_doc.entry((record.collection.0, source_key)).or_default().push(record);
    }

    if planned.is_empty() {
        return Ok(VectorRewindPlan {
            docs: Vec::new(),
            given_up_server: Vec::new(),
            given_up_client: Vec::new(),
            missing_vectors: Vec::new(),
        });
    }

    let docs_table = read_txn.open_table(tables::DOCS)?;
    let collections_table = read_txn.open_table(tables::COLLECTIONS)?;

    // Cache parent drop/incarnation bounds per shadow collection.
    let mut parent_bounds: HashMap<u64, Option<crate::ended_marks::Floor>> = HashMap::new();

    let mut out_docs = Vec::with_capacity(planned.len());
    let mut given_up_server = Vec::new();
    let mut given_up_client = Vec::new();
    let mut missing_vectors = Vec::new();

    for ((shadow_id, source_key), source) in planned {
        let Some(shadow) = collections.get(&shadow_id) else {
            continue;
        };
        let base_name = kimmy_core::vector_meta::base_name(&shadow.name);
        let parent = base_name
            .and_then(|base| collections_by_name.get(&(shadow.db.as_str(), base)).copied());

        let bound = match parent_bounds.get(&shadow_id) {
            Some(bound) => *bound,
            None => {
                let computed = match base_name {
                    Some(base) => crate::vector_source::bound_in(
                        &read_txn,
                        &collections_table,
                        &shadow.db,
                        base,
                    )?,
                    None => None,
                };
                parent_bounds.insert(shadow_id, computed);
                computed
            }
        };

        // Read currently held rows of `source` in `shadow`.
        let mut held_now: Vec<HeldShadowRow> = Vec::new();
        crate::vector_source::visit_run_records_stamped(
            &docs_table,
            shadow.id,
            &source,
            |key, _, stamp, document| {
                let Some(id) = document.get("_id").and_then(|v| DocId::try_from_bson(v).ok())
                else {
                    return true;
                };
                let of_this =
                    VectorRecord::parse_id(&id).is_some_and(|(named, _)| named.is_of(&source));
                if !of_this {
                    return true;
                }
                let Ok(record) = bson::deserialize_from_document::<VectorRecord>(document.clone())
                else {
                    return true;
                };
                if record.source != source {
                    return true;
                }
                held_now.push(HeldShadowRow {
                    key: key.to_vec(),
                    id,
                    stamp,
                    document,
                    record,
                    history: false,
                });
                true
            },
        )?;

        // Check history on every currently held row.
        for row in &mut held_now {
            let shadow_hist = engine.is_history(memo, Some(shadow), shadow.id, row.stamp)?;
            let source_hist = !row.record.is_empty_set()
                && crate::vector_source::source_is_history(row.record.source_oldest, bound);
            row.history = shadow_hist || source_hist;
        }

        // Lookup tables for resolving whether a named row can be had.
        let held_by_key_stamp: HashSet<(Vec<u8>, Stamp)> = held_now
            .iter()
            .filter(|r| !r.history && r.stamp.hlc <= until)
            .map(|r| (r.key.clone(), r.stamp))
            .collect();

        let doc_log = vector_log.get(&(shadow_id, source_key.clone()));
        let mut log_by_key_stamp: HashMap<(Vec<u8>, Stamp), &LoggedVectorRow> = HashMap::new();
        if let Some(entries) = doc_log {
            for item in entries {
                if let Some(id) = &item.entry.doc_id
                    && let Ok(key) = crate::docs::doc_key(id)
                {
                    log_by_key_stamp.insert((key, item.entry.stamp), item);
                }
            }
        }

        let resolve_source =
            |key: &[u8], stamp: Stamp, empty_set: Option<&VectorRecord>| -> RowSource {
                if held_by_key_stamp.contains(&(key.to_vec(), stamp)) {
                    return RowSource::AlreadyHeld;
                }
                if let Some(logged) = log_by_key_stamp.get(&(key.to_vec(), stamp)) {
                    return RowSource::InLog(logged.entry.clone());
                }
                if let Some(record) = empty_set {
                    return RowSource::KeptEmptySet(record.clone());
                }
                RowSource::Missing
            };

        // Collect keys removed at or before `T` so an applied oplog entry `<= T` for a key
        // that was later removed before `T` is not resurrected.
        let mut removed_at_or_before_t: HashSet<(Vec<u8>, Stamp)> = HashSet::new();
        if let Some(records) = removals_by_doc.get(&(shadow_id, source_key.clone())) {
            for rec in records {
                for row in &rec.removal.rows {
                    if (rec.time <= until || row.cause.is_some_and(|c| c <= until))
                        && let Ok(key) = crate::docs::doc_key(&row.id)
                    {
                        removed_at_or_before_t.insert((key, row.stamp));
                    }
                }
            }
        }

        // RW3 list 1: `held` (currently held rows <= T + applied oplog rows <= T for keys
        // overwritten or deleted in place after T + removed rows from records > T with cause > T).
        let mut held_list: Vec<Candidate> = Vec::new();
        for row in &held_now {
            if row.stamp.hlc <= until && !row.history {
                held_list.push(Candidate {
                    id: row.id.clone(),
                    key: row.key.clone(),
                    stamp: row.stamp,
                    rank: row.record.set_head(),
                    is_empty_set: row.record.is_empty_set(),
                    source: RowSource::AlreadyHeld,
                });
            }
        }
        // Include every applied oplog entry `<= T` of this planned document that was not already
        // removed or ended at or before `T` (covers in-place rewrites, deletes by name, and a
        // second rewind after a giving up cleared `DOCS` and discarded later entries).
        if let Some(entries) = doc_log {
            let after_by_key: HashMap<&[u8], &VectorAfterEntry> = earliest_after_by_doc
                .get(&(shadow_id, source_key.clone()))
                .map(|afters| afters.iter().map(|a| (a.row_key.as_slice(), a)).collect())
                .unwrap_or_default();
            let mut latest_by_key: HashMap<Vec<u8>, &LoggedVectorRow> = HashMap::new();
            for item in entries {
                if item.never_applied {
                    continue;
                }
                let Some(id) = &item.entry.doc_id else { continue };
                let Ok(key) = crate::docs::doc_key(id) else { continue };
                match latest_by_key.get(&key) {
                    Some(prev) if prev.entry.stamp >= item.entry.stamp => {}
                    _ => {
                        latest_by_key.insert(key, item);
                    }
                }
            }
            for (key, item) in latest_by_key {
                if let Some(after) = after_by_key.get(key.as_slice())
                    && let Some(marker) = &after.ended_at_or_before_t
                    && marker.cmp_set(&item.record.set_head()) != Ordering::Less
                {
                    continue;
                }
                if removed_at_or_before_t.contains(&(key.clone(), item.entry.stamp)) {
                    continue;
                }
                if held_by_key_stamp.contains(&(key.clone(), item.entry.stamp)) {
                    continue;
                }
                let Some(id) = &item.entry.doc_id else { continue };
                held_list.push(Candidate {
                    id: id.clone(),
                    key,
                    stamp: item.entry.stamp,
                    rank: item.record.set_head(),
                    is_empty_set: item.record.is_empty_set(),
                    source: RowSource::InLog(item.entry.clone()),
                });
            }
        }

        // RW3 list 2 (`refused`) and list 3 (`guard`).
        let mut refused_list: Vec<Candidate> = Vec::new();
        let mut guard_list: Vec<SetHead> = Vec::new();

        // A record of a life the parent, as the rewind leaves it, has not heard of is never a candidate: this member
        // held it aside (`crate::vector_aside`), and a set of such a life is never stored.
        let aside_at_target = |record: &VectorRecord| -> Result<bool> {
            match parent {
                Some(parent) if !record.marker && !record.source_lives.is_empty() => {
                    unheard_at_target(parent, &source_key, record)
                }
                _ => Ok(false),
            }
        };

        // Unapplied oplog entries <= T (history already struck during oplog scan).
        if let Some(entries) = doc_log {
            for item in entries {
                if !item.never_applied || aside_at_target(&item.record)? {
                    continue;
                }
                let Some(id) = &item.entry.doc_id else { continue };
                let Ok(key) = crate::docs::doc_key(id) else { continue };
                refused_list.push(Candidate {
                    id: id.clone(),
                    key,
                    stamp: item.entry.stamp,
                    rank: item.record.set_head(),
                    is_empty_set: item.record.is_empty_set(),
                    source: RowSource::InLog(item.entry.clone()),
                });
            }
        }

        // Records in `VECTOR_REMOVALS` of ANY time for this `(shadow, source)`.
        if let Some(records) = removals_by_doc.get(&(shadow_id, source_key.clone())) {
            for rec in records {
                // Removed rows: guard (any time) + held (record.time > T && cause > T).
                for row in &rec.removal.rows {
                    if row.stamp.hlc > until {
                        continue;
                    }
                    if engine.is_history(memo, Some(shadow), shadow.id, row.stamp)? {
                        continue;
                    }
                    if row.empty_set.is_none()
                        && crate::vector_source::source_is_history(row.oldest, bound)
                    {
                        continue;
                    }
                    guard_list.push(row.rank.head());
                    if rec.time > until {
                        match row.cause {
                            None => {
                                unrecoverable.push((shadow_id, format!("{:?}", row.id)));
                                continue;
                            }
                            Some(cause) if cause <= until => continue,
                            Some(_) => {}
                        }
                        let Ok(key) = crate::docs::doc_key(&row.id) else { continue };
                        let row_source = resolve_source(&key, row.stamp, row.empty_set.as_ref());
                        let is_empty_set = row.empty_set.is_some()
                            || log_by_key_stamp
                                .get(&(key.clone(), row.stamp))
                                .is_some_and(|l| l.record.is_empty_set());
                        held_list.push(Candidate {
                            id: row.id.clone(),
                            key,
                            stamp: row.stamp,
                            rank: row.rank.head(),
                            is_empty_set,
                            source: row_source,
                        });
                    }
                }

                // Refused rows (any time): candidates only, never guards.
                for row in &rec.removal.refused {
                    if row.stamp.hlc > until {
                        continue;
                    }
                    if engine.is_history(memo, Some(shadow), shadow.id, row.stamp)? {
                        continue;
                    }
                    if row.empty_set.is_none()
                        && crate::vector_source::source_is_history(row.oldest, bound)
                    {
                        continue;
                    }
                    let Ok(key) = crate::docs::doc_key(&row.id) else { continue };
                    if let Some(logged) = log_by_key_stamp.get(&(key.clone(), row.stamp))
                        && aside_at_target(&logged.record)?
                    {
                        continue;
                    }
                    let row_source = resolve_source(&key, row.stamp, row.empty_set.as_ref());
                    let is_empty_set = row.empty_set.is_some()
                        || log_by_key_stamp
                            .get(&(key.clone(), row.stamp))
                            .is_some_and(|l| l.record.is_empty_set());
                    refused_list.push(Candidate {
                        id: row.id.clone(),
                        key,
                        stamp: row.stamp,
                        rank: row.rank.head(),
                        is_empty_set,
                        source: row_source,
                    });
                }
            }
        }

        // RW3: a refused row counts only where no held row and no guard row is above it.
        let mut candidates: Vec<Candidate> =
            Vec::with_capacity(held_list.len() + refused_list.len());
        let counting_refused: Vec<Candidate> = refused_list
            .into_iter()
            .filter(|r| {
                !held_list.iter().any(|h| h.rank.cmp_set(&r.rank) == Ordering::Greater)
                    && !guard_list.iter().any(|g| g.cmp_set(&r.rank) == Ordering::Greater)
            })
            .collect();
        candidates.extend(held_list);
        candidates.extend(counting_refused);

        // Check whether any chunk key of this document had an applied non-Insert entry strictly
        // above `T` (e.g. a local `Replace` overwriting a chunk whose earlier entry retention
        // collected, so no removal record was written because the key stayed live) while no row at
        // or below `T` is held or logged for that key; or a cleanup marker above `T` (always
        // written at chunk 0 after removing at least one held chunk) when `candidates` is empty
        // (meaning the only chunk it removed was chunk 0, whose entry was collected).
        let keys_at_or_below_t: HashSet<&[u8]> =
            candidates.iter().map(|c| c.key.as_slice()).collect();
        let replaced_collected_key =
            earliest_after_by_doc.get(&(shadow_id, source_key.clone())).is_some_and(|afters| {
                afters.iter().any(|after| {
                    after.ended_at_or_before_t.is_none()
                        && ((after.non_insert
                            && !keys_at_or_below_t.contains(after.row_key.as_slice()))
                            || (after.is_cleanup_marker && candidates.is_empty()))
                })
            });

        // Helper for RW4 (a)/(b)/(c) once we know a row of the chosen set cannot be had.
        let mut decide_missing = |lost_version: Stamp| -> Result<VectorDocAction> {
            let at_target = match parent {
                Some(parent) => parent_state(parent, &source, &source_key)?,
                None => ParentAtTarget::Absent,
            };
            if matches!(at_target, ParentAtTarget::Tombstone(ts) if ts >= lost_version) {
                // RW4 (a): tombstone at or above the lost set's version -> leave nothing.
                return Ok(VectorDocAction::Clear);
            }
            let server_embeds = parent.is_some_and(|p| {
                p.vector.as_ref().is_some_and(|cfg| cfg.provider.embeds_server_side())
            });
            let missing_doc = MissingVectorDoc {
                db: shadow.db.clone(),
                collection: parent.map_or_else(|| shadow.name.clone(), |p| p.name.clone()),
                shadow: shadow.id,
                id: source.clone(),
            };
            let owed = OwedVector {
                shadow: shadow.id,
                source: source.clone(),
                lost_version,
                rewind_target: until,
            };
            if server_embeds {
                // RW4 (b): server embeds -> give up and go on.
                given_up_server.push(missing_doc);
                Ok(VectorDocAction::GiveUp(owed))
            } else if options.allow_missing_vectors {
                // RW4 (c) with `--allow-missing-vectors`: give up and go on.
                given_up_client.push(missing_doc);
                Ok(VectorDocAction::GiveUp(owed))
            } else {
                // RW4 (c) without flag: stop and name EVERY such document.
                missing_vectors.push(missing_doc);
                Ok(VectorDocAction::Clear)
            }
        };

        let action = if candidates.is_empty() {
            if replaced_collected_key {
                // A prior row at this document stood at `T`, was collected by retention (so its
                // stamp is below `horizon`), and was replaced in place after `T`.
                let collected_version =
                    Stamp::new(horizon, NodeId::from_bytes([0; 16]), Epoch::ZERO);
                decide_missing(collected_version)?
            } else {
                VectorDocAction::Clear
            }
        } else {
            let chosen_rank = candidates
                .iter()
                .map(|c| &c.rank)
                .max_by(|a, b| a.cmp_set(b))
                .expect("non-empty candidates")
                .clone();

            // Collect all rows of the chosen set; at each key pick the greatest row stamp <= T.
            let mut by_key: BTreeMap<Vec<u8>, Candidate> = BTreeMap::new();
            for cand in candidates {
                if cand.rank.cmp_set(&chosen_rank) != Ordering::Equal {
                    continue;
                }
                match by_key.get(&cand.key) {
                    Some(existing)
                        if existing.stamp > cand.stamp
                            || (existing.stamp == cand.stamp
                                && existing.source.priority() >= cand.source.priority()) => {}
                    _ => {
                        by_key.insert(cand.key.clone(), cand);
                    }
                }
            }

            // An empty set past the empty-set collection cutoff leaves nothing, and is not refused.
            let chosen_is_empty_set = !by_key.is_empty() && by_key.values().all(|c| c.is_empty_set);
            if chosen_is_empty_set && empty_cutoff.is_some_and(|cut| chosen_rank.set <= cut) {
                VectorDocAction::Clear
            } else if by_key.values().any(|c| matches!(c.source, RowSource::Missing))
                || replaced_collected_key
            {
                // RW4: at least one row of the chosen set cannot be had. Judge by the parent
                // document AS THE REWIND LEAVES IT.
                decide_missing(chosen_rank.source_stamp)?
            } else {
                let rows = by_key
                    .into_values()
                    .map(|c| ChosenRow { id: c.id, key: c.key, stamp: c.stamp, source: c.source })
                    .collect();
                VectorDocAction::Restore(rows)
            }
        };

        out_docs.push(PlannedVectorDoc { shadow_id, source, source_key, held_now, action });
    }

    Ok(VectorRewindPlan { docs: out_docs, given_up_server, given_up_client, missing_vectors })
}

/// One vector shadow row standing in `DOCS` after the rewind: `(shadow_id, row_key, stamp)`.
pub(crate) type RestoredVectorRow = (u64, Vec<u8>, Stamp);

/// Apply all planned vector shadow document changes inside the rewind's write transaction.
///
/// Returns `(restored_rows, restored_floor)`:
/// - `restored_rows`: every `(shadow_id, row_key, stamp)` standing in `DOCS` after the rewind
///   (used by RW7(b) `trim_above` so undone removals that are now held again are dropped).
/// - `restored_floor`: the lowest stamp of any row restored from the log or kept empty set.
#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_vector_plan(
    engine: &Engine,
    txn: &WriteTxn<'_>,
    until: Hlc,
    collections: &HashMap<u64, CollectionMeta>,
    plan: Vec<PlannedVectorDoc>,
    outcome: &mut RewindOutcome,
    unkeyed: &mut Vec<(kimmy_core::CollectionId, kimmy_core::UnkeyedDocumentDetail)>,
) -> Result<(HashSet<RestoredVectorRow>, Option<Hlc>)> {
    let mut restored_rows: HashSet<(u64, Vec<u8>, Stamp)> = HashSet::new();
    let mut restored_floor: Option<Hlc> = None;

    for doc_plan in plan {
        let Some(shadow) = collections.get(&doc_plan.shadow_id) else {
            continue;
        };

        // Second rewind before pay (RW-45): strike every planned document from `vectors_owed`
        // before deciding it again. Unplanned documents stay on the list.
        crate::vectors_owed::strike_in(txn, shadow.id, &doc_plan.source_key)?;

        // Decide which keys stay/are written and which currently held rows must be removed.
        let (rows_to_keep_or_write, give_up_owed) = match doc_plan.action {
            VectorDocAction::Restore(rows) => (rows, None),
            VectorDocAction::Clear => (Vec::new(), None),
            VectorDocAction::GiveUp(owed) => (Vec::new(), Some(owed)),
        };

        let keep_already_held: HashSet<(Vec<u8>, Stamp)> = rows_to_keep_or_write
            .iter()
            .filter(|r| matches!(r.source, RowSource::AlreadyHeld))
            .map(|r| (r.key.clone(), r.stamp))
            .collect();
        let written_keys: HashSet<Vec<u8>> = rows_to_keep_or_write
            .iter()
            .filter(|r| !matches!(r.source, RowSource::AlreadyHeld))
            .map(|r| r.key.clone())
            .collect();

        // Remove currently held rows that do not stay untouched.
        for held in &doc_plan.held_now {
            if keep_already_held.contains(&(held.key.clone(), held.stamp)) {
                restored_rows.insert((doc_plan.shadow_id, held.key.clone(), held.stamp));
                continue;
            }
            {
                let mut docs = txn.open_table(tables::DOCS)?;
                crate::live_count::remove_record(
                    txn,
                    &mut docs,
                    doc_plan.shadow_id,
                    &held.key,
                    rewind_removal_case(held, until, shadow, &doc_plan.source),
                )?;
            }
            if !written_keys.contains(&held.key) {
                outcome.removed += 1;
                let (newly_multikey, _) = index::maintain_rewound(
                    engine,
                    txn,
                    shadow,
                    Some(&held.document),
                    None,
                    &held.key,
                )?;
                index::mark_multikey(txn, &shadow.db, &shadow.name, &newly_multikey)?;
            }
        }

        // Write restored rows (`InLog` or `KeptEmptySet`).
        let held_docs_by_key: HashMap<&[u8], &bson::Document> =
            doc_plan.held_now.iter().map(|h| (h.key.as_slice(), &h.document)).collect();
        for chosen in rows_to_keep_or_write {
            let (body, after_doc) = match chosen.source {
                RowSource::AlreadyHeld => continue,
                RowSource::InLog(entry) => {
                    let Some(body) = entry.body else {
                        return Err(StorageError::Database(format!(
                            "oplog entry {:?} has no body; the rewind has been abandoned",
                            entry.stamp
                        )));
                    };
                    let after_doc =
                        bson::deserialize_from_slice::<bson::Document>(&body).map_err(|e| {
                            StorageError::Database(format!("decoding a restored vector row: {e}"))
                        })?;
                    (body, after_doc)
                }
                RowSource::KeptEmptySet(record) => {
                    let mut doc = bson::serialize_to_document(&record).map_err(|e| {
                        StorageError::Corrupt(format!("encoding a restored empty set: {e}"))
                    })?;
                    doc.insert("_id", chosen.id.to_bson());
                    let body = bson::serialize_to_vec(&doc)?;
                    (body, doc)
                }
                RowSource::Missing => {
                    unreachable!("Missing rows are resolved by RW4 during planning")
                }
            };

            restored_floor = Some(match restored_floor {
                Some(floor) => floor.min(chosen.stamp.hlc),
                None => chosen.stamp.hlc,
            });
            txn.open_table(tables::OPLOG_UNAPPLIED)?
                .remove(codec::oplog_key(&chosen.stamp).as_slice())?;
            {
                let mut docs = txn.open_table(tables::DOCS)?;
                crate::live_count::put_record(
                    txn,
                    &mut docs,
                    doc_plan.shadow_id,
                    &chosen.key,
                    &codec::encode_doc_record(&DocRecord::live(chosen.stamp, body)),
                )?;
            }
            outcome.reverted += 1;
            restored_rows.insert((doc_plan.shadow_id, chosen.key.clone(), chosen.stamp));

            let before = held_docs_by_key.get(chosen.key.as_slice()).copied();
            let (newly_multikey, filings) = index::maintain_rewound(
                engine,
                txn,
                shadow,
                before,
                Some(&after_doc),
                &chosen.key,
            )?;
            index::mark_multikey(txn, &shadow.db, &shadow.name, &newly_multikey)?;
            if !filings.is_empty() {
                unkeyed.extend(crate::docs::unkeyed_details(shadow.id, &chosen.id, &filings));
            }
        }

        // RW8: record the given-up document on `vectors_owed` in the rewind's transaction.
        if let Some(owed) = give_up_owed {
            crate::vectors_owed::put_in(txn, &owed)?;
        }
    }

    Ok((restored_rows, restored_floor))
}

/// Choose the `vector_removal::Case` for a currently held shadow row removed during rewind.
fn rewind_removal_case<'a>(
    held: &'a HeldShadowRow,
    until: Hlc,
    shadow: &'a CollectionMeta,
    source: &'a DocId,
) -> crate::vector_removal::Case<'a> {
    if held.stamp.hlc > until {
        // RW7 (a): a row above T is discarded and named nowhere.
        crate::vector_removal::Case::NoRecord(crate::vector_removal::Why::Rewound)
    } else if held.history {
        // Struck as history: removed with no record.
        crate::vector_removal::Case::NoRecord(crate::vector_removal::Why::Dropped)
    } else {
        // RW7 (a): a held row stamped at or below T that the rewind takes away is named
        // in a removal record minted in this transaction.
        crate::vector_removal::Case::Recorded(Box::new(crate::vector_removal::Note {
            shadow,
            source,
            row: RemovedRow {
                id: held.id.clone(),
                stamp: held.stamp,
                rank: held.record.set_head().into(),
                oldest: held.record.source_oldest,
                empty_set: held.record.is_empty_set().then(|| held.record.clone()),
                cause: None,
            },
            cause: crate::vector_removal::Cause::ThisWrite,
        }))
    }
}
