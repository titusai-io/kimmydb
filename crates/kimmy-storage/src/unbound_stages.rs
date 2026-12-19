//! The stages of this member's own origin that no binding names: what the restart scan abandons (ADR-272, decision 9).
//!
//! A writer that stopped or crashed between a stage's creation and its binding finds the stage here at its next start. Only a stage
//! of its **current** origin (node and epoch) is listed: a stage an earlier epoch of this node made is another origin's, which this
//! member can neither bind nor abandon. A binding known ahead of its position (parked) counts as a binding: between a replay that
//! brought it back and the window that puts it in effect, the stage is bound, not orphaned. The list is a question and changes
//! nothing; the caller asks it again under the writer before it mints an abandon, since a binding can arrive between the two.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use kimmy_core::{CollectionId, Hlc, Stamp};
use redb::ReadableDatabase;
use tracing::warn;

use crate::engine::Engine;
use crate::error::Result;
use crate::register::StageRow;
use crate::tables;
use crate::walk::{WalkScope, open_walk_table};

/// A stage this member made under its current origin, alive here, that no binding known here names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnboundStage {
    pub db: String,
    /// The logical name the stage was made for.
    pub logical: String,
    /// The stage's physical name.
    pub physical: String,
    /// The stamp of the stage's creation.
    pub created: Stamp,
}

/// One alive, unbound stage held on this member, with its clamped deadline and its live document count and stored bytes (ADR-272,
/// decision 15).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnboundStageInfo {
    pub db: String,
    /// The logical collection name the stage was made for.
    pub logical: String,
    /// The stage's hidden physical name.
    pub physical: String,
    /// The stamp of the stage's creation (carries the creating node, epoch, and HLC).
    pub created: Stamp,
    /// The clamped deadline after which a later `$out`, drop or creation of `logical` buries the stage.
    pub deadline: Hlc,
    /// Live documents currently stored in the stage (the kept live count, read by one point read).
    pub documents: u64,
    /// Stored bytes held by the stage's rows in `DOCS`, as this member last measured them: once in the background after start
    /// and in each retention pass, and never synchronously at open, by a commit, a scrape or a describe. 0 for a stage that has
    /// not been measured yet.
    pub bytes: u64,
}

/// Per-member summary of alive, unbound stages backing the three operator gauges
/// (`kimmy_out_unbound_stages`, `kimmy_out_oldest_unbound_stage_age_seconds`,
/// `kimmy_out_unbound_stage_bytes`; ADR-272, decision 15).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UnboundStagesSummary {
    /// Count of alive stages on this member that no valid binding known here names.
    pub count: u64,
    /// Age, in whole seconds, of the oldest alive unbound stage past its clamped deadline, as of the read: the member's clock
    /// minus the earliest deadline held, saturating at 0 while every stage is within its deadline, and 0 when none is held.
    pub oldest_age_secs: u64,
    /// Total stored bytes held across all alive unbound stages on this member, as last measured; 0 when none is held.
    pub total_bytes: u64,
}

/// An alive, unbound stage as the member last measured it.
#[derive(Clone, Debug)]
struct Member {
    id: CollectionId,
    db: String,
    logical: String,
    deadline: Hlc,
}

/// What the member last measured of its unbound stages: who they are, and the bytes each was last found to hold. A scrape reads
/// this and measures nothing, since a measurement reads the collections table and, for the bytes, every stage's rows; the stages
/// stand for as long as their `$out` runs.
#[derive(Debug, Default)]
pub(crate) struct UnboundStagesState {
    stored: parking_lot::Mutex<Stored>,
    /// Measures of who the unbound stages are, since start: at open, in each retention pass and after a commit that touched a
    /// swapped name or a stage. Never moved by a scrape or a describe.
    measurements: AtomicU64,
    #[cfg(test)]
    full_scans: AtomicU64,
    #[cfg(test)]
    scanned_names: parking_lot::Mutex<Vec<(String, String)>>,
}

#[derive(Debug, Default)]
struct Stored {
    /// The engine's `register_generation` of the most recent full-catalogue measure, read before the read: a full measure or a
    /// per-name refresh that began earlier than it is not stored.
    full_generation: u64,
    /// Per `(db, logical)` generation of the most recent per-name refresh above `full_generation`, so concurrent commits on
    /// disjoint names never drop each other while an older refresh on the same name never overwrites a newer one.
    name_generations: HashMap<(String, String), u64>,
    members: Arc<Vec<Member>>,
    bytes: HashMap<CollectionId, u64>,
}

impl UnboundStagesState {
    fn install_full(&self, generation: u64, members: Vec<Member>) {
        let mut held = self.stored.lock();
        if generation < held.full_generation {
            return;
        }
        held.full_generation = generation;
        // Preserve any logical name that already received a strictly newer per-name refresh, and take everything else from this
        // full scan.
        let mut next: Vec<Member> = held
            .members
            .iter()
            .filter(|member| {
                held.name_generations
                    .get(&(member.db.clone(), member.logical.clone()))
                    .is_some_and(|&g| g > generation)
            })
            .cloned()
            .collect();
        for member in members {
            let fresher = held
                .name_generations
                .get(&(member.db.clone(), member.logical.clone()))
                .is_some_and(|&g| g > generation);
            if !fresher {
                next.push(member);
            }
        }
        held.name_generations.retain(|_, g| *g > generation);
        held.bytes.retain(|id, _| next.iter().any(|member| member.id == *id));
        held.members = Arc::new(next);
    }

    fn install_for_names(&self, generation: u64, updates: Vec<((String, String), Vec<Member>)>) {
        let mut held = self.stored.lock();
        if generation < held.full_generation {
            return;
        }
        let mut applied_names: HashSet<(String, String)> = HashSet::new();
        let mut added: Vec<Member> = Vec::new();
        for (key, members) in updates {
            let current = held.name_generations.get(&key).copied().unwrap_or(0);
            if generation < current {
                continue;
            }
            held.name_generations.insert(key.clone(), generation);
            applied_names.insert(key);
            added.extend(members);
        }
        if applied_names.is_empty() {
            return;
        }
        let mut next: Vec<Member> = held
            .members
            .iter()
            .filter(|member| !applied_names.contains(&(member.db.clone(), member.logical.clone())))
            .cloned()
            .collect();
        next.extend(added);
        held.bytes.retain(|id, _| next.iter().any(|member| member.id == *id));
        held.members = Arc::new(next);
    }

    fn set_bytes(&self, id: CollectionId, bytes: u64) {
        let mut held = self.stored.lock();
        if held.members.iter().any(|member| member.id == id) {
            held.bytes.insert(id, bytes);
        }
    }

    fn members(&self) -> Arc<Vec<Member>> {
        Arc::clone(&self.stored.lock().members)
    }

    fn bytes_of(&self, id: CollectionId) -> u64 {
        self.stored.lock().bytes.get(&id).copied().unwrap_or(0)
    }

    fn summary_at(&self, now_ms: u64) -> UnboundStagesSummary {
        let held = self.stored.lock();
        let oldest_deadline = held.members.iter().map(|member| member.deadline.wall_ms).min();
        UnboundStagesSummary {
            count: held.members.len() as u64,
            oldest_age_secs: oldest_deadline
                .map_or(0, |deadline| now_ms.saturating_sub(deadline) / 1000),
            total_bytes: held.members.iter().fold(0u64, |sum, member| {
                sum.saturating_add(held.bytes.get(&member.id).copied().unwrap_or(0))
            }),
        }
    }
}

/// Whether a binding of `stage` is known here, in effect (the register) or parked (its information table): the one predicate that
/// the gauges, the describe and the restart scan share. It reads the name's events of the stage's own hour and no more, so a name
/// that has been swapped a hundred thousand times costs what one swapped once does, and a stage a name is served from, which is
/// bound, is found bound by the same read.
fn names_a_binding(txn: &redb::ReadTransaction, logical: &str, stage: &StageRow) -> Result<bool> {
    crate::register::binding_of_stage_known_read(
        txn,
        &stage.db,
        logical,
        &stage.physical,
        &stage.meta,
    )
}

/// The `(db, physical)` of every collection standing here whose name is a stage's, read from the collections table. The stage
/// rows of the register are never removed, so a walk of them grows with every `$out` ever run; this one grows with the catalogue.
fn stage_physicals_in(
    txn: &redb::ReadTransaction,
    walk: crate::walk::WalkStop<'_>,
) -> Result<Vec<(String, String)>> {
    let collections = open_walk_table(txn, tables::COLLECTIONS, walk)?;
    let mut found = Vec::new();
    for row in collections.iter()? {
        let (key, _) = row?;
        let (db, physical) = key.value();
        if kimmy_core::swap::logical_of_stage(physical).is_some() {
            found.push((db.to_string(), physical.to_string()));
        }
    }
    Ok(found)
}

/// The `(db, physical)` of every collection standing here whose name is a stage of `logical`, by a prefix range of the collections
/// table: the register's stage rows are never read for it.
fn stages_of_the_name_in(
    txn: &redb::ReadTransaction,
    db: &str,
    logical: &str,
) -> Result<Vec<(String, String)>> {
    use redb::ReadableTable;
    let prefix = format!("{logical}{}", kimmy_core::swap::STAGE_NAME_MARK);
    let collections = txn.open_table(tables::COLLECTIONS)?;
    let mut found = Vec::new();
    for row in collections.range((db, prefix.as_str())..=(db, "\u{10FFFF}"))? {
        let (key, _) = row?;
        let physical = key.value().1;
        if !physical.starts_with(&prefix) {
            break;
        }
        found.push((db.to_string(), physical.to_string()));
    }
    Ok(found)
}

/// The alive stages among `named` that no binding known here names, with their logical names, ordered by `(created, physical)`. A
/// name under the stage mark with no stage row (the vector shadow of a stage) is no stage.
fn unbound_among(
    txn: &redb::ReadTransaction,
    named: Vec<(String, String)>,
) -> Result<Vec<(String, StageRow)>> {
    let mut out = Vec::new();
    for (db, physical) in named {
        let Some(logical) = kimmy_core::swap::logical_of_stage(&physical) else { continue };
        let Some(stage) =
            crate::register::stage_row_named_read(txn, CollectionId::derive(&db, &physical))?
        else {
            continue;
        };
        if stage.db != db || stage.physical != physical || names_a_binding(txn, logical, &stage)? {
            continue;
        }
        out.push((logical.to_string(), stage));
    }
    out.sort_by(|(_, a), (_, b)| {
        a.meta.created.cmp(&b.meta.created).then_with(|| a.physical.cmp(&b.physical))
    });
    Ok(out)
}

impl Engine {
    /// The stages of this member's current origin that are alive here and that no binding known here names, in effect or parked.
    pub fn unbound_stages_of_this_origin(&self) -> Result<Vec<UnboundStage>> {
        let txn = self.db().begin_read()?;
        let origin = self.origin();
        let named = stage_physicals_in(&txn, self.walk(WalkScope::Background))?;
        Ok(unbound_among(&txn, named)?
            .into_iter()
            .filter(|(_, stage)| stage.meta.created.origin() == origin)
            .map(|(logical, stage)| UnboundStage {
                db: stage.db,
                logical,
                physical: stage.physical,
                created: stage.meta.created,
            })
            .collect())
    }

    /// Alive stages on this member for `(db, logical)` that have no binding known here (in effect or parked), ordered by
    /// `(created, physical)`, with their clamped deadlines, live document counts and stored bytes.
    ///
    /// Bounded by the name, and by no history: the stages of the name are found by a prefix range of the collections table and one
    /// point read of each stage's row, a document count is one point read of the kept live count, and the bytes are those the
    /// member last measured. It reads no document row.
    pub fn unbound_stages_for(
        &self,
        db: &str,
        logical: &str,
        scope: WalkScope,
    ) -> Result<Vec<UnboundStageInfo>> {
        self.check_walk(scope)?;
        let txn = self.db().begin_read()?;
        let named = stages_of_the_name_in(&txn, db, logical)?;
        let mut out = Vec::with_capacity(named.len());
        for (logical_name, stage) in unbound_among(&txn, named)? {
            if logical_name != logical {
                continue;
            }
            let id = CollectionId::derive(&stage.db, &stage.physical);
            out.push(UnboundStageInfo {
                db: stage.db,
                logical: logical_name,
                physical: stage.physical,
                created: stage.meta.created,
                deadline: stage.meta.info.effective_deadline(&stage.meta.created),
                documents: crate::live_count::live_count(&txn, id)?,
                bytes: self.unbound_stages.bytes_of(id),
            });
        }
        Ok(out)
    }

    /// Measure who the alive unbound stages of this member are (the whole catalogue's, with every origin's), and store it for the
    /// gauges. With `with_bytes`, also measure the bytes each holds, which reads every row of each stage: the retention pass asks it,
    /// while open does not (the startup background task measures persisted stage bytes once after open, and a commit refreshes only
    /// the touched logical names without reading `DOCS`).
    ///
    /// Reads the generation of the register first, so a measure that a later commit has overtaken does not overwrite it.
    pub(crate) fn refresh_unbound_stages(&self, scope: WalkScope, with_bytes: bool) -> Result<()> {
        let generation = self.register_generation.load(Ordering::SeqCst);
        self.check_walk(scope)?;
        let txn = self.db().begin_read()?;
        let named = stage_physicals_in(&txn, self.walk(scope))?;
        let members: Vec<Member> = unbound_among(&txn, named)?
            .into_iter()
            .map(|(logical, stage)| Member {
                id: CollectionId::derive(&stage.db, &stage.physical),
                db: stage.db,
                logical,
                deadline: stage.meta.info.effective_deadline(&stage.meta.created),
            })
            .collect();
        let ids_for_bytes: Vec<CollectionId> =
            if with_bytes { members.iter().map(|member| member.id).collect() } else { Vec::new() };
        self.unbound_stages.measurements.fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        self.unbound_stages.full_scans.fetch_add(1, Ordering::Relaxed);
        self.unbound_stages.install_full(generation, members);
        if with_bytes {
            for id in ids_for_bytes {
                let bytes = self.collection_doc_bytes_in(&txn, id, scope)?;
                self.unbound_stages.set_bytes(id, bytes);
            }
        }
        Ok(())
    }

    /// Refresh the stored unbound-stage membership only for the logical names `names` that a commit touched, using each name's
    /// bounded `{logical}.__stg.` prefix range rather than scanning the whole catalogue. Keeps previously measured bytes for
    /// untouched names and for stages that remain unbound.
    pub(crate) fn refresh_unbound_stages_for_names(
        &self,
        names: &BTreeSet<(String, String)>,
        scope: WalkScope,
    ) -> Result<()> {
        if names.is_empty() {
            return Ok(());
        }
        let generation = self.register_generation.load(Ordering::SeqCst);
        self.check_walk(scope)?;
        let txn = self.db().begin_read()?;
        let mut updates = Vec::with_capacity(names.len());
        for (db, logical) in names {
            let named = stages_of_the_name_in(&txn, db, logical)?;
            let members: Vec<Member> = unbound_among(&txn, named)?
                .into_iter()
                .filter(|(logical_name, _)| logical_name == logical)
                .map(|(logical_name, stage)| Member {
                    id: CollectionId::derive(&stage.db, &stage.physical),
                    db: stage.db,
                    logical: logical_name,
                    deadline: stage.meta.info.effective_deadline(&stage.meta.created),
                })
                .collect();
            #[cfg(test)]
            self.unbound_stages.scanned_names.lock().push((db.clone(), logical.clone()));
            updates.push(((db.clone(), logical.clone()), members));
        }
        self.unbound_stages.measurements.fetch_add(1, Ordering::Relaxed);
        self.unbound_stages.install_for_names(generation, updates);
        Ok(())
    }

    /// [`Self::refresh_unbound_stages_for_names`] for a caller that cannot fail on it: logs any non-stopping error and keeps
    /// the last stored reading.
    pub(crate) fn refresh_unbound_stages_for_names_or_warn(
        &self,
        names: &BTreeSet<(String, String)>,
        scope: WalkScope,
        when: &str,
    ) {
        match self.refresh_unbound_stages_for_names(names, scope) {
            Ok(()) | Err(crate::error::StorageError::Stopping(_)) => {}
            Err(error) => {
                warn!(%error, "could not measure the unbound stages {when}; the gauges keep their last reading");
            }
        }
    }

    /// Measure stored `DOCS` bytes for every currently known unbound stage under `scope`. Returns immediately without opening a
    /// read transaction when no unbound stage is held. Intended for the one-time background pass right after node start so
    /// persisted unbound stages report their bytes promptly without blocking [`Engine::open`] or `/readyz`.
    pub fn measure_unbound_stage_bytes(&self, scope: WalkScope) -> Result<()> {
        let members = self.unbound_stages.members();
        if members.is_empty() {
            return Ok(());
        }
        self.check_walk(scope)?;
        let txn = self.db().begin_read()?;
        for member in members.iter() {
            let bytes = self.collection_doc_bytes_in(&txn, member.id, scope)?;
            self.unbound_stages.set_bytes(member.id, bytes);
        }
        Ok(())
    }

    /// [`Self::refresh_unbound_stages`] for a caller that cannot fail on it: a store that cannot be measured keeps what it last
    /// measured, and says so.
    pub(crate) fn refresh_unbound_stages_or_warn(
        &self,
        scope: WalkScope,
        with_bytes: bool,
        when: &str,
    ) {
        let _ = self.refresh_unbound_stages_stopping_or_warn(scope, with_bytes, when);
    }

    /// [`Self::refresh_unbound_stages`] for a stop-aware pass: propagates
    /// [`StorageError::Stopping`](crate::error::StorageError::Stopping) when a walk stops, and logs
    /// any other error without failing the pass.
    pub(crate) fn refresh_unbound_stages_stopping_or_warn(
        &self,
        scope: WalkScope,
        with_bytes: bool,
        when: &str,
    ) -> Result<()> {
        match self.refresh_unbound_stages(scope, with_bytes) {
            Ok(()) => Ok(()),
            Err(err @ crate::error::StorageError::Stopping(_)) => Err(err),
            Err(error) => {
                warn!(%error, "could not measure the unbound stages {when}; the gauges keep their last reading");
                Ok(())
            }
        }
    }

    /// The summary of all alive unbound stages as of `now_ms`, as last measured. Reads the stored measure and walks nothing, so a
    /// scrape and an export can ask it as often as they like.
    pub fn unbound_stages_summary_at(&self, now_ms: u64) -> UnboundStagesSummary {
        self.unbound_stages.summary_at(now_ms)
    }

    /// [`Self::unbound_stages_summary_at`] at the member's current physical clock.
    pub fn unbound_stages_summary(&self) -> UnboundStagesSummary {
        self.unbound_stages_summary_at(crate::physical_now_ms())
    }

    /// Measure the unbound stages in full now (who they are and the bytes each holds), as each retention pass does.
    /// For a caller that needs a reading that is current at a moment it chooses.
    pub fn measure_unbound_stages(&self) -> Result<()> {
        self.refresh_unbound_stages(WalkScope::Background, true)
    }

    /// How many times the unbound stages have been measured since start: at open, in each retention pass and after a commit that
    /// touched a swapped name or a stage, never on a scrape or a describe.
    pub fn unbound_stages_measurements(&self) -> u64 {
        self.unbound_stages.measurements.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn unbound_stages_full_scans_for_test(&self) -> u64 {
        self.unbound_stages.full_scans.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn take_unbound_stages_scanned_names_for_test(&self) -> Vec<(String, String)> {
        std::mem::take(&mut *self.unbound_stages.scanned_names.lock())
    }
}

#[cfg(test)]
mod state_unit_tests {
    use super::*;

    fn member(db: &str, logical: &str, physical: &str, deadline_ms: u64) -> Member {
        Member {
            id: CollectionId::derive(db, physical),
            db: db.to_string(),
            logical: logical.to_string(),
            deadline: Hlc::new(deadline_ms, 0),
        }
    }

    #[test]
    fn per_name_and_full_installs_respect_generations_and_preserve_disjoint_names() {
        let state = UnboundStagesState::default();
        let o1 = member("app", "orders", "orders.__stg.1", 10_000);
        let i1 = member("app", "items", "items.__stg.1", 20_000);

        // Concurrent commits on disjoint names arriving out of generation order: both stick.
        state.install_for_names(2, vec![(("app".into(), "items".into()), vec![i1.clone()])]);
        state.install_for_names(1, vec![(("app".into(), "orders".into()), vec![o1.clone()])]);
        state.set_bytes(o1.id, 111);
        state.set_bytes(i1.id, 222);
        let s = state.summary_at(30_000);
        assert_eq!(s.count, 2);
        assert_eq!(s.oldest_age_secs, 20);
        assert_eq!(s.total_bytes, 333);

        // Stale update on `orders` (gen 1) after newer update on `orders` (gen 3) is rejected.
        state.install_for_names(3, vec![(("app".into(), "orders".into()), vec![])]);
        state.install_for_names(1, vec![(("app".into(), "orders".into()), vec![o1.clone()])]);
        let s = state.summary_at(30_000);
        assert_eq!(s.count, 1);
        assert_eq!(s.total_bytes, 222);
        assert_eq!(state.bytes_of(o1.id), 0);

        // An older full scan (gen 2) preserves `orders` (gen 3 > 2) while replacing other names.
        let s2 = member("app", "shipments", "shipments.__stg.1", 15_000);
        state.install_full(2, vec![o1.clone(), s2.clone()]);
        let s = state.summary_at(30_000);
        assert_eq!(
            s.count, 1,
            "orders stays cleared at gen 3, items replaced by shipments at gen 2"
        );
        assert_eq!(s.oldest_age_secs, 15);
        assert_eq!(state.bytes_of(i1.id), 0);
    }
}
