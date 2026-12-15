//! Register divergence exchange, confirmation, candidate selection, hidden-physical door,
//! dead-cursor tick sweep, and held whole-pull age readings.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::time::{Duration, Instant};

use kimmy_core::{CollectionId, Hlc, NodeId, Stamp, VersionVector};
use kimmy_storage::Engine;
use kimmy_storage::register_detector::{
    DropCompareReply, ListedRegisterFact, MissingRegisterFact, PassedMarks, RegisterDetectorAsk,
    RegisterDetectorFinding, RegisterDetectorReply, RegisterFact, RegisterFactAnswer,
    RegisterFactKind, RegisterStateComparison, RegisterStateDbHash, RegisterStateReply,
    fact_eligible_for_peer_record,
};
use kimmy_storage::register_repair::PendingRegisterRepairRecord;
use tracing::{debug, info, warn};

use crate::protocol::{
    MAX_REGISTER_ASK_FACTS, RegisterAsk, RegisterDropsReply, RegisterFactCursor, RegisterFactPage,
    RegisterReply,
};
use crate::transport::{MEMBER_GRACE, PeerStalls};
use crate::whole_pull_gate::{PlannedPullKind, WholePullGate};

/// Maximum continuation pages an asker will read in one register divergence exchange.
pub(crate) const MAX_REGISTER_REPLY_PAGES: usize = 1024;

/// Counters accumulated by the register divergence detector and repair planner.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RegisterDetectorCounts {
    /// Confirmed register divergence findings (including door confirmations).
    pub findings: usize,
    /// Completed or stalled register/hidden-physical whole-database repairs that did not heal.
    pub repair_failed: usize,
    /// Checked contacts where differing hashes showed the peer lacked facts this member holds.
    pub peer_lacks: usize,
    /// Checked contacts where the peer's drop part answered `NotCompared` (horizon above bound).
    pub not_compared: usize,
    /// Databases whose applied register state hashes were compared at exact equal cut.
    pub state_compared: usize,
    /// Databases whose applied register state hashes differed at exact equal cut on two
    /// comparisons in a row with one peer (observe-only).
    pub state_differs: usize,
}

impl RegisterDetectorCounts {
    pub fn add(&mut self, other: &Self) {
        self.findings += other.findings;
        self.repair_failed += other.repair_failed;
        self.peer_lacks += other.peer_lacks;
        self.not_compared += other.not_compared;
        self.state_compared += other.state_compared;
        self.state_differs += other.state_differs;
    }
}

/// One remembered `ScopedRegisterAnswer::Physical` from a peer's scoped snapshot response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RememberedPhysical {
    pub created: Stamp,
    pub parked: bool,
    pub recreation_logical: Option<CollectionId>,
    pub received_at: Instant,
}

/// Action returned by the hidden-physical door when a window stops at an unknown collection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DoorStopAction {
    /// Plan a scoped snapshot fetch (first stop, expired parked answer, or new stopping entry).
    PlanScopedFetch,
    /// Confirmed on the third round (`!parked`): state-held row and repair record written,
    /// whole-database pull queued.
    ConfirmedAndQueued,
    /// Confirmed on the third round (`parked`): state-held row written with no repair record.
    ConfirmedParkedOnly,
    /// Standing stop with a valid remembered answer (inside parked cooldown or already queued);
    /// do not send a second scoped fetch.
    AlreadyWaiting,
}

/// Build the canonical [`RegisterFact`] for a hidden physical identified by `physical_id`,
/// `created`, and optional `recreation_logical`.
pub(crate) fn physical_register_fact(
    physical_id: CollectionId,
    created: Stamp,
    recreation_logical: Option<CollectionId>,
) -> RegisterFact {
    match recreation_logical {
        Some(logical_id) => {
            RegisterFact { name_id: logical_id, stamp: created, kind: RegisterFactKind::Recreation }
        }
        None => RegisterFact {
            name_id: physical_id,
            stamp: created,
            kind: RegisterFactKind::StageCreation,
        },
    }
}

/// Slice one page of differing-database register facts strictly after `after`, capped at `limit`
/// facts total.
///
/// Databases whose fact list is empty (meaning the asker held facts the responder does not) are
/// included on the first page (`after.is_none()`) at zero fact-slot cost so the asker can detect
/// `peer_lacks`.
pub fn paginate_fact_map(
    full: &BTreeMap<String, Vec<ListedRegisterFact>>,
    after: Option<&RegisterFactCursor>,
    limit: usize,
) -> RegisterFactPage {
    let limit = limit.max(1);
    let mut page = RegisterFactPage::default();
    let mut taken = 0usize;
    let mut last_cursor: Option<RegisterFactCursor> = None;
    let mut has_more = false;

    'outer: for (db, list) in full {
        if let Some(cursor) = after
            && db.as_str() < cursor.db.as_str()
        {
            continue;
        }
        if list.is_empty() {
            if after.is_none() {
                page.differing.insert(db.clone(), Vec::new());
            }
            continue;
        }
        for listed in list {
            if let Some(cursor) = after
                && db.as_str() == cursor.db.as_str()
                && listed.fact <= cursor.fact
            {
                continue;
            }
            if taken < limit {
                page.differing.entry(db.clone()).or_default().push(*listed);
                last_cursor = Some(RegisterFactCursor { db: db.clone(), fact: listed.fact });
                taken += 1;
            } else {
                has_more = true;
                break 'outer;
            }
        }
    }

    if has_more {
        page.next = last_cursor;
    }
    page
}

/// Merge a received [`RegisterFactPage`] into an accumulating differing-database map.
pub fn merge_fact_page(
    dest: &mut BTreeMap<String, Vec<ListedRegisterFact>>,
    page: RegisterFactPage,
) {
    for (db, facts) in page.differing {
        let entry = dest.entry(db).or_default();
        entry.extend(facts);
        entry.sort();
        entry.dedup();
    }
}

/// Select up to `max_facts` distinct facts from `records` for one peer using its per-peer turn
/// cursor `cursor`.
///
/// Whole records only: a record is either included with all of its facts or deferred whole to the
/// next ask. Facts shared across multiple included records are counted once toward `max_facts`.
pub fn select_asked_facts(
    cursor: &mut u64,
    records: &[PendingRegisterRepairRecord],
    max_facts: usize,
) -> Vec<RegisterFact> {
    if records.is_empty() || max_facts == 0 {
        *cursor = 0;
        return Vec::new();
    }
    let mut sorted: Vec<&PendingRegisterRepairRecord> = records.iter().collect();
    sorted.sort_by_key(|rec| rec.id);

    let start = {
        let pos = sorted.partition_point(|rec| rec.id <= *cursor);
        if pos >= sorted.len() { 0 } else { pos }
    };

    let mut selected: Vec<RegisterFact> = Vec::new();
    let mut seen: BTreeSet<RegisterFact> = BTreeSet::new();
    let mut last_included: Option<u64> = None;
    let mut included_count = 0usize;

    for offset in 0..sorted.len() {
        let rec = sorted[(start + offset) % sorted.len()];
        let distinct_in_rec: BTreeSet<RegisterFact> = rec.facts.iter().copied().collect();
        if distinct_in_rec.len() > max_facts {
            continue;
        }
        let new_count = distinct_in_rec.iter().filter(|f| !seen.contains(f)).count();
        if selected.len() + new_count <= max_facts {
            for fact in &rec.facts {
                if seen.insert(*fact) {
                    selected.push(*fact);
                }
            }
            last_included = Some(rec.id);
            included_count += 1;
        } else {
            break;
        }
    }

    if included_count == sorted.len() {
        *cursor = 0;
    } else if let Some(last) = last_included {
        *cursor = last;
    }
    selected
}

/// How long a state suspect waits for the comparison that confirms it, from the last comparison
/// that saw the database differ: a suspect kept through a long stretch of comparisons that do not
/// compare the database confirms nothing found far later.
pub(crate) const STATE_SUSPECT_MAX_AGE: Duration = Duration::from_secs(3600);

/// One database whose applied state hash differed from a peer's: when it last differed, and the
/// incarnation of the database here then (its drop's stamp, if it was ever dropped).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct StateSuspect {
    pub(crate) seen: Instant,
    pub(crate) incarnation: Option<Stamp>,
}

/// In-memory per-peer state for register divergence detection, confirmation, candidate
/// selection, and hidden-physical door confirmations.
#[derive(Debug)]
pub(crate) struct RegisterDivergenceState {
    known_peer_horizon: HashMap<NodeId, Hlc>,
    record_turn_cursor: HashMap<NodeId, u64>,
    seen_prev: HashMap<NodeId, BTreeSet<RegisterFact>>,
    findings_counted: HashMap<NodeId, BTreeSet<RegisterFact>>,
    latest_answers: HashMap<(NodeId, RegisterFact), RegisterFactAnswer>,
    planned_records_by_peer: HashMap<NodeId, BTreeSet<u64>>,
    active_records_by_peer: HashMap<NodeId, BTreeSet<u64>>,
    door_first_stop: HashMap<(NodeId, CollectionId), Stamp>,
    door_remembered: HashMap<(NodeId, CollectionId), RememberedPhysical>,
    door_findings_counted: HashSet<(NodeId, RegisterFact)>,
    existence_records: HashMap<(NodeId, CollectionId), u64>,
    hidden_count_before: HashMap<(NodeId, CollectionId), u64>,
    hidden_count_awaiting_judge: HashSet<(NodeId, CollectionId)>,
    /// Databases whose applied state hash differed from a peer's at the last comparison with that
    /// peer that compared them: counted when the next comparison still differs.
    state_suspects: HashMap<NodeId, BTreeMap<String, StateSuspect>>,
    /// When each peer holding suspects was first seen absent from a live member list that is not
    /// empty, until it is listed again: its suspects go after [`MEMBER_GRACE`].
    state_suspects_absent_since: HashMap<NodeId, Instant>,
    counts: RegisterDetectorCounts,
    max_ask_facts: usize,
    max_reply_page_facts: usize,
    max_facts_per_record: usize,
}

impl Default for RegisterDivergenceState {
    fn default() -> Self {
        Self {
            known_peer_horizon: HashMap::new(),
            record_turn_cursor: HashMap::new(),
            seen_prev: HashMap::new(),
            findings_counted: HashMap::new(),
            latest_answers: HashMap::new(),
            planned_records_by_peer: HashMap::new(),
            active_records_by_peer: HashMap::new(),
            door_first_stop: HashMap::new(),
            door_remembered: HashMap::new(),
            door_findings_counted: HashSet::new(),
            existence_records: HashMap::new(),
            hidden_count_before: HashMap::new(),
            hidden_count_awaiting_judge: HashSet::new(),
            state_suspects: HashMap::new(),
            state_suspects_absent_since: HashMap::new(),
            counts: RegisterDetectorCounts::default(),
            max_ask_facts: MAX_REGISTER_ASK_FACTS,
            max_reply_page_facts: MAX_REGISTER_ASK_FACTS,
            max_facts_per_record: MAX_REGISTER_ASK_FACTS,
        }
    }
}

impl RegisterDivergenceState {
    pub(crate) fn counts(&self) -> RegisterDetectorCounts {
        self.counts
    }

    pub(crate) fn take_counts(&mut self) -> RegisterDetectorCounts {
        std::mem::take(&mut self.counts)
    }

    pub(crate) fn max_reply_page_facts(&self) -> usize {
        self.max_reply_page_facts
    }

    #[cfg(test)]
    pub(crate) fn set_max_ask_facts_for_test(&mut self, max: usize) {
        self.max_ask_facts = max.max(1);
    }

    #[cfg(test)]
    pub(crate) fn set_max_reply_page_facts_for_test(&mut self, max: usize) {
        self.max_reply_page_facts = max.max(1);
    }

    #[cfg(test)]
    pub(crate) fn set_max_facts_per_record_for_test(&mut self, max: usize) {
        self.max_facts_per_record = max.max(1);
    }

    #[cfg(test)]
    pub(crate) fn record_answer_for_test(
        &mut self,
        peer: NodeId,
        fact: RegisterFact,
        answer: RegisterFactAnswer,
    ) {
        self.latest_answers.insert((peer, fact), answer);
    }

    #[cfg(test)]
    pub(crate) fn known_peer_horizon_for_test(&self, peer: NodeId) -> Option<Hlc> {
        self.known_peer_horizon.get(&peer).copied()
    }

    /// Fold one state comparison with `peer` into the suspects, and answer the databases it
    /// confirms: those that differed at the comparison before it with this peer and differ again.
    ///
    /// A difference at an equal cut can be a member met between the commits of one apply, and a
    /// later comparison meets it with that apply done; a difference that holds is a divergence. So
    /// a first difference only makes the database a suspect. A comparison that does not name it
    /// differing clears it only when both members hashed it. Not when this member did not
    /// (`OwedSweep`), nor when the peer skipped databases this member hashed: the comparison counts
    /// the peer's skips without naming them, and skipped is not equal. A comparison that did not
    /// run (`NotAtCut`) leaves every suspect. A database this member no longer holds and the peer
    /// does not hold differently goes with the comparison that shows it. A suspect goes when the
    /// database here is dropped (another incarnation), and when no comparison has seen it differ
    /// for [`STATE_SUSPECT_MAX_AGE`].
    fn confirm_state_differs(
        &mut self,
        engine: &Engine,
        peer: NodeId,
        asked: Option<&BTreeMap<String, RegisterStateDbHash>>,
        cmp: &RegisterStateComparison,
        now: Instant,
    ) -> kimmy_storage::Result<Vec<String>> {
        let differs = &cmp.differs;
        let mut incarnations = BTreeMap::new();
        let held = self.state_suspects.get(&peer).into_iter().flat_map(BTreeMap::keys);
        for db in held.chain(differs.iter()) {
            if !incarnations.contains_key(db) {
                incarnations.insert(db.clone(), engine.database_dropped_at(db)?);
            }
        }
        let owed_here = asked.map_or(0, |state| {
            state.values().filter(|hash| matches!(hash, RegisterStateDbHash::OwedSweep)).count()
        });
        let peer_skipped = cmp.skipped_owed_sweep as usize > owed_here;

        let suspects = self.state_suspects.entry(peer).or_default();
        suspects.retain(|db, suspect| {
            now.saturating_duration_since(suspect.seen) < STATE_SUSPECT_MAX_AGE
                && incarnations.get(db) == Some(&suspect.incarnation)
        });
        let mut confirmed = Vec::new();
        for db in differs {
            if suspects.contains_key(db) {
                confirmed.push(db.clone());
            } else {
                debug!(
                    %peer,
                    db,
                    "register applied state hash differs at equal cut once; counted only if the next comparison with this peer \
                     still differs"
                );
            }
        }
        suspects.retain(|db, _| {
            peer_skipped
                || differs.contains(db)
                || matches!(
                    asked.and_then(|state| state.get(db)),
                    Some(RegisterStateDbHash::OwedSweep)
                )
        });
        for db in differs {
            let incarnation = incarnations.get(db).copied().flatten();
            suspects.insert(db.clone(), StateSuspect { seen: now, incarnation });
        }
        if suspects.is_empty() {
            self.state_suspects.remove(&peer);
        }
        Ok(confirmed)
    }

    /// Drop the suspects of peers absent from the live member list `live` for [`MEMBER_GRACE`]
    /// without a break, never `processed`'s, whose comparison is the one being folded. `None`, or
    /// an EMPTY list, drops nothing and keeps no clock, as for the pulls of unlisted peers: a node
    /// that has just started has no list, and an empty one says nothing of who has left.
    fn prune_state_suspects(
        &mut self,
        processed: NodeId,
        live: Option<&BTreeSet<NodeId>>,
        now: Instant,
    ) {
        let Some(live) = live.filter(|live| !live.is_empty()) else {
            self.state_suspects_absent_since.clear();
            return;
        };
        let absent_since = &mut self.state_suspects_absent_since;
        absent_since.retain(|peer, _| !live.contains(peer));
        self.state_suspects.retain(|peer, _| {
            if *peer == processed || live.contains(peer) {
                return true;
            }
            let since = *absent_since.entry(*peer).or_insert(now);
            now.saturating_duration_since(since) < MEMBER_GRACE
        });
        absent_since.retain(|peer, _| self.state_suspects.contains_key(peer));
    }

    #[cfg(test)]
    pub(crate) fn state_suspects_for_test(&self) -> HashMap<NodeId, BTreeSet<String>> {
        self.state_suspects
            .iter()
            .map(|(peer, suspects)| (*peer, suspects.keys().cloned().collect()))
            .collect()
    }

    /// Build the initial [`RegisterAsk`] for a settled contact with `peer`.
    pub(crate) fn build_ask(
        &mut self,
        engine: &Engine,
        peer: NodeId,
        peer_witnessed: &VersionVector,
        passed_marks: &PassedMarks,
    ) -> kimmy_storage::Result<(RegisterDetectorAsk, RegisterAsk)> {
        let known_horizon = self.known_peer_horizon.get(&peer).copied();
        let detector_ask =
            engine.register_detector_ask(peer_witnessed, known_horizon, passed_marks)?;
        let pending = engine.pending_register_repair_records()?;
        let cursor = self.record_turn_cursor.entry(peer).or_insert(0);
        let asked_facts = select_asked_facts(cursor, &pending, self.max_ask_facts);
        let wire_ask = RegisterAsk {
            cut: detector_ask.cut.clone(),
            drop_bound: detector_ask.drop_bound,
            witnessed_equals_cut: detector_ask.witnessed_equals_cut,
            hashes: detector_ask.hashes.clone(),
            state_by_db: detector_ask.state_by_db.clone(),
            asked_facts,
            uncollected_after: None,
            drops_after: None,
        };
        Ok((detector_ask, wire_ask))
    }

    /// Fold one peer's complete (post-paging) [`RegisterDetectorReply`]: update known peer
    /// horizon, store per-fact answers, confirm two-term findings, write state-held rows and
    /// pending records, and refresh candidate planning in `gate`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn process_reply(
        &mut self,
        engine: &Engine,
        gate: &mut WholePullGate,
        peer: NodeId,
        peer_serving_vector: &VersionVector,
        ask: &RegisterDetectorAsk,
        reply: &RegisterDetectorReply,
        state_reply: Option<&RegisterStateReply>,
        asked_facts: &[RegisterFact],
        passed_marks: &PassedMarks,
        listed_live: Option<&BTreeSet<NodeId>>,
        now: Instant,
    ) -> kimmy_storage::Result<RegisterDetectorFinding> {
        gate.record_peer_answered(peer);

        // Observe-only applied state hash counts (never plans a repair).
        if let Some(RegisterStateReply::Compared(cmp)) = state_reply {
            self.counts.state_compared += cmp.compared as usize;
            let confirmed =
                self.confirm_state_differs(engine, peer, ask.state_by_db.as_ref(), cmp, now)?;
            self.counts.state_differs += confirmed.len();
            if !confirmed.is_empty() {
                warn!(
                    %peer,
                    databases = ?confirmed,
                    compared = cmp.compared,
                    "register applied state hash differs at equal cut, on this comparison and the one before it with this peer \
                     (observe-only; no repair planned)"
                );
            }
        }
        self.prune_state_suspects(peer, listed_live, now);

        let mut explicitly_answered: HashSet<RegisterFact> = HashSet::new();
        for (fact, answer) in asked_facts.iter().zip(reply.fact_answers.iter()) {
            explicitly_answered.insert(*fact);
            self.latest_answers.insert((peer, *fact), *answer);
            match answer {
                RegisterFactAnswer::RecordedParked => {
                    gate.record_parked_answer(peer, *fact, now);
                }
                RegisterFactAnswer::RecordedUnparked => {
                    gate.clear_parked_answer(peer, *fact);
                }
                RegisterFactAnswer::NotRecorded => {}
            }
        }

        let drops_compared = match &reply.drops {
            DropCompareReply::Compared { .. } => true,
            DropCompareReply::NotCompared { peer_horizon } => {
                self.known_peer_horizon
                    .entry(peer)
                    .and_modify(|h| *h = (*h).max(*peer_horizon))
                    .or_insert(*peer_horizon);
                self.counts.not_compared += 1;
                false
            }
        };

        let finding =
            engine.register_detector_finding(&ask.cut, ask.drop_bound, reply, passed_marks)?;
        if finding.peer_lacks_uncollected || finding.peer_lacks_drops {
            self.counts.peer_lacks += 1;
        }

        let mut current_missing: BTreeMap<RegisterFact, MissingRegisterFact> = BTreeMap::new();
        for missing in &finding.asker_lacks {
            current_missing.insert(missing.fact, *missing);
            if !explicitly_answered.contains(&missing.fact) {
                let inferred = if missing.parked_on_peer {
                    gate.record_parked_answer(peer, missing.fact, now);
                    RegisterFactAnswer::RecordedParked
                } else if fact_eligible_for_peer_record(&missing.fact, false, peer_serving_vector) {
                    gate.clear_parked_answer(peer, missing.fact);
                    RegisterFactAnswer::RecordedUnparked
                } else {
                    RegisterFactAnswer::NotRecorded
                };
                self.latest_answers.insert((peer, missing.fact), inferred);
            }
        }

        let prev_set = self.seen_prev.get(&peer);
        let mut confirmed: Vec<MissingRegisterFact> = Vec::new();
        for missing in current_missing.values() {
            if prev_set.is_some_and(|set| set.contains(&missing.fact)) {
                confirmed.push(*missing);
            }
        }

        // Update previous-contact sighting set; if drops were not compared this round, keep prior
        // drop sightings intact so a moved horizon does not reset drop confirmation tracking.
        let prev = self.seen_prev.entry(peer).or_default();
        if drops_compared {
            *prev = current_missing.keys().copied().collect();
        } else {
            prev.retain(|fact| fact.kind.is_collected());
            prev.extend(current_missing.keys().copied());
        }

        // Prune counted findings that cleared so a reappearing divergence is counted again.
        if let Some(counted) = self.findings_counted.get_mut(&peer) {
            counted.retain(|fact| {
                current_missing.contains_key(fact) || (!drops_compared && fact.kind.is_collected())
            });
        }

        if !confirmed.is_empty() {
            let confirmed_facts: Vec<RegisterFact> = confirmed.iter().map(|m| m.fact).collect();
            let recordable_facts: Vec<RegisterFact> = confirmed
                .iter()
                .filter(|m| {
                    fact_eligible_for_peer_record(&m.fact, m.parked_on_peer, peer_serving_vector)
                })
                .map(|m| m.fact)
                .collect();
            let outcome = engine.confirm_register_finding_with_bound(
                peer,
                &confirmed_facts,
                &recordable_facts,
                self.max_facts_per_record,
            )?;

            let counted = self.findings_counted.entry(peer).or_default();
            for m in &confirmed {
                if m.parked_on_peer {
                    gate.record_parked_answer(peer, m.fact, now);
                }
                if counted.insert(m.fact) {
                    self.counts.findings += 1;
                    if m.parked_on_peer {
                        warn!(
                            %peer,
                            fact = ?m.fact,
                            "confirmed register divergence without repair: peer holds fact parked; \
                             wrote state-held row only"
                        );
                    } else if !fact_eligible_for_peer_record(
                        &m.fact,
                        m.parked_on_peer,
                        peer_serving_vector,
                    ) {
                        warn!(
                            %peer,
                            fact = ?m.fact,
                            "confirmed register divergence without repair: peer serving vector \
                             does not cover drop; wrote state-held row only"
                        );
                    } else {
                        warn!(
                            %peer,
                            fact = ?m.fact,
                            created_records = ?outcome.created_record_ids,
                            "confirmed register divergence; wrote state-held row and pending \
                             repair record"
                        );
                    }
                }
            }
        }

        self.plan_pending_records(engine, gate, listed_live, now)?;
        Ok(finding)
    }

    /// Reconcile durable pending repair records in storage with `gate`'s planned `Register`
    /// pulls, respecting stored-peer silence grace, immediate fallback on `NotRecorded` or
    /// `RecordedParked`, and per-`(peer, fact)` R-2 cooldowns.
    pub(crate) fn plan_pending_records(
        &mut self,
        engine: &Engine,
        gate: &mut WholePullGate,
        listed_live: Option<&BTreeSet<NodeId>>,
        now: Instant,
    ) -> kimmy_storage::Result<()> {
        let records = engine.pending_register_repair_records()?;
        let pending_ids: BTreeSet<u64> = records.iter().map(|r| r.id).collect();

        // Drop discharged records from active/planned tracking; if an active Register pull's
        // records all discharged (e.g. via another pull), cancel it immediately.
        self.active_records_by_peer.retain(|peer, ids| {
            ids.retain(|id| pending_ids.contains(id));
            if ids.is_empty()
                && gate
                    .active()
                    .is_some_and(|a| a.peer == *peer && a.kind == PlannedPullKind::Register)
            {
                gate.cancel(*peer, PlannedPullKind::Register);
            }
            !ids.is_empty()
        });
        self.existence_records.retain(|_, id| pending_ids.contains(id));

        if records.is_empty() {
            for peer in gate.planned_register_peers() {
                gate.cancel(peer, PlannedPullKind::Register);
            }
            self.planned_records_by_peer.clear();
            return Ok(());
        }

        // Collect all peers that have ever given a per-fact answer, in deterministic order.
        let mut known_peers: BTreeSet<NodeId> =
            self.latest_answers.keys().map(|(peer, _)| *peer).collect();
        if let Some(live) = listed_live {
            known_peers.extend(live.iter().copied());
        }

        let is_listed =
            |peer: NodeId| listed_live.is_none_or(|live| live.is_empty() || live.contains(&peer));

        let is_cooling_for_rec =
            |gate: &WholePullGate, peer: NodeId, rec: &PendingRegisterRepairRecord| {
                rec.facts.iter().any(|fact| gate.is_register_fact_cooling(peer, fact, now))
            };

        let answered_no_or_parked =
            |latest: &HashMap<(NodeId, RegisterFact), RegisterFactAnswer>,
             gate: &WholePullGate,
             peer: NodeId,
             rec: &PendingRegisterRepairRecord| {
                rec.facts.iter().any(|fact| {
                    matches!(
                        latest.get(&(peer, *fact)),
                        Some(RegisterFactAnswer::NotRecorded | RegisterFactAnswer::RecordedParked)
                    ) || gate.is_parked_answer_cooling(peer, fact, now)
                })
            };

        let answered_yes_all = |latest: &HashMap<(NodeId, RegisterFact), RegisterFactAnswer>,
                                gate: &WholePullGate,
                                peer: NodeId,
                                rec: &PendingRegisterRepairRecord| {
            !rec.facts.is_empty()
                && rec.facts.iter().all(|fact| {
                    latest.get(&(peer, *fact)) == Some(&RegisterFactAnswer::RecordedUnparked)
                        && !gate.is_parked_answer_cooling(peer, fact, now)
                        && !gate.is_register_fact_cooling(peer, fact, now)
                })
        };

        let mut desired: BTreeMap<NodeId, (BTreeSet<RegisterFact>, BTreeSet<u64>)> =
            BTreeMap::new();

        for rec in &records {
            let stored = rec.peer;
            let stored_rejected = answered_no_or_parked(&self.latest_answers, gate, stored, rec)
                || is_cooling_for_rec(gate, stored, rec);

            let chosen = if stored_rejected {
                // Immediate fallback without waiting for silence grace.
                known_peers.iter().copied().find(|&cand| {
                    cand != stored
                        && is_listed(cand)
                        && answered_yes_all(&self.latest_answers, gate, cand, rec)
                })
            } else {
                let stored_listed = is_listed(stored);
                let stored_silent = !stored_listed
                    || !gate.last_dial_succeeded(stored)
                    || !answered_yes_all(&self.latest_answers, gate, stored, rec);
                if stored_silent {
                    gate.note_candidate_silent(stored, now);
                }
                if gate.is_candidate_silent_past_grace(stored, now) {
                    // Past silence grace (listed or unlisted): fall back to a peer answering yes.
                    known_peers
                        .iter()
                        .copied()
                        .find(|&cand| {
                            cand != stored
                                && is_listed(cand)
                                && answered_yes_all(&self.latest_answers, gate, cand, rec)
                        })
                        .or_else(|| {
                            // If no fallback can serve it yet and stored is listed & answered yes,
                            // keep stored; otherwise wait cleanly.
                            (stored_listed
                                && answered_yes_all(&self.latest_answers, gate, stored, rec))
                            .then_some(stored)
                        })
                } else if stored_listed && answered_yes_all(&self.latest_answers, gate, stored, rec)
                {
                    Some(stored)
                } else {
                    // Stored peer (listed or unlisted) still within silence grace holds its place
                    // without launching a blind pull before a settled contact answers yes.
                    None
                }
            };

            if let Some(target) = chosen {
                let entry = desired.entry(target).or_default();
                entry.0.extend(rec.facts.iter().copied());
                entry.1.insert(rec.id);
            }
        }

        for peer in gate.planned_register_peers() {
            if !desired.contains_key(&peer) {
                let keep_active = gate
                    .active()
                    .is_some_and(|a| a.peer == peer && a.kind == PlannedPullKind::Register)
                    && self.active_records_by_peer.get(&peer).is_some_and(|ids| !ids.is_empty());
                if !keep_active {
                    gate.cancel(peer, PlannedPullKind::Register);
                    self.planned_records_by_peer.remove(&peer);
                }
            }
        }

        for (peer, (facts, rec_ids)) in desired {
            gate.set_register_facts(peer, facts);
            self.planned_records_by_peer.insert(peer, rec_ids);
        }

        Ok(())
    }

    /// Record IDs currently planned or active for `peer`'s Register pull.
    pub(crate) fn planned_record_ids_for(&self, peer: NodeId) -> Vec<u64> {
        let mut ids: BTreeSet<u64> =
            self.planned_records_by_peer.get(&peer).cloned().unwrap_or_default();
        if let Some(active) = self.active_records_by_peer.get(&peer) {
            ids.extend(active.iter().copied());
        }
        ids.into_iter().collect()
    }

    /// Snapshot the pending record IDs attached to `peer`'s Register pull as it begins or
    /// resumes, returning the sorted list to persist on `SNAPSHOT_PROGRESS`.
    pub(crate) fn note_register_pull_active(&mut self, peer: NodeId) -> Vec<u64> {
        let planned = self.planned_records_by_peer.get(&peer).cloned().unwrap_or_default();
        let entry = self.active_records_by_peer.entry(peer).or_default();
        entry.extend(planned);
        entry.iter().copied().collect()
    }

    /// Judge a completed `Repair::Register` pull against `peer` after its grant transaction has
    /// committed.
    ///
    /// Every record that the pull was tasked with is checked in storage: any record still pending
    /// was NOT discharged by the grant (judged strictly by storage's carry + recorded check,
    /// never by what this member already held). Counts `register_repair_failed` once for the
    /// pull, warns, cools the failed `(peer, fact)` pairs under R-2, and re-plans.
    pub(crate) fn on_register_pull_completed(
        &mut self,
        engine: &Engine,
        gate: &mut WholePullGate,
        peer: NodeId,
        listed_live: Option<&BTreeSet<NodeId>>,
        now: Instant,
    ) -> kimmy_storage::Result<bool> {
        let tracked = match self.active_records_by_peer.remove(&peer) {
            Some(active) if !active.is_empty() => active,
            _ => self.planned_records_by_peer.get(&peer).cloned().unwrap_or_default(),
        };

        let mut failed_facts: BTreeSet<RegisterFact> = BTreeSet::new();
        let mut failed_record_ids: Vec<u64> = Vec::new();
        for rec_id in &tracked {
            if let Some(still_pending) = engine.pending_register_repair_record(*rec_id)? {
                failed_record_ids.push(*rec_id);
                failed_facts.extend(still_pending.facts.iter().copied());
            }
        }

        if failed_record_ids.is_empty() {
            gate.complete_active(peer);
            self.planned_records_by_peer.remove(&peer);
            info!(
                %peer,
                records = ?tracked,
                "register repair whole-database pull completed and discharged all named records"
            );
            self.plan_pending_records(engine, gate, listed_live, now)?;
            return Ok(true);
        }

        // Failed heal: free gate, cool only the failed `(peer, fact)` pairs under R-2, count once,
        // and warn.
        gate.complete_active(peer);
        gate.cool_register_facts(peer, failed_facts.iter().copied(), now);
        self.counts.repair_failed += 1;
        warn!(
            %peer,
            failed_records = ?failed_record_ids,
            failed_facts = ?failed_facts,
            "register repair whole-database pull completed without discharging named records; \
             cooling failed (peer, fact) pairs"
        );
        self.plan_pending_records(engine, gate, listed_live, now)?;
        Ok(false)
    }

    /// Record a planned pull released by R-1 (stalled): counts `register_repair_failed` and logs
    /// WARN for Register and HiddenPhysicalCount pulls.
    pub(crate) fn on_planned_pull_released(&mut self, peer: NodeId, kind: PlannedPullKind) {
        match kind {
            PlannedPullKind::Register => {
                let records = self.active_records_by_peer.remove(&peer).unwrap_or_default();
                self.counts.repair_failed += 1;
                warn!(
                    %peer,
                    records = ?records,
                    "register repair whole-database pull released after stalling past wait"
                );
            }
            PlannedPullKind::HiddenPhysicalCount(collection) => {
                self.hidden_count_before.remove(&(peer, collection));
                self.hidden_count_awaiting_judge.remove(&(peer, collection));
                self.counts.repair_failed += 1;
                warn!(
                    %peer,
                    collection = %collection,
                    "hidden-physical count whole-database pull released after stalling past wait"
                );
            }
            PlannedPullKind::ReplayBeyondHorizon => {}
        }
    }

    // -- Hidden-physical door (route (b)) & route (a) escalation ---------------------------------

    /// Record the peer's `ScopedRegisterAnswer::Physical` received on round 2 of an unknown-stop
    /// fetch. Does NOT write a state-held row or repair record yet (round 3 confirms).
    pub(crate) fn remember_door_physical(
        &mut self,
        peer: NodeId,
        id: CollectionId,
        created: Stamp,
        parked: bool,
        recreation_logical: Option<CollectionId>,
        now: Instant,
    ) {
        self.door_remembered.insert(
            (peer, id),
            RememberedPhysical { created, parked, recreation_logical, received_at: now },
        );
    }

    /// Clear remembered first-stop state for `peer` (every collection except `keep_id`, if any)
    /// once a window gets past without stopping or stops at a different collection.
    pub(crate) fn clear_door_stops_for_peer(
        &mut self,
        peer: NodeId,
        keep_id: Option<CollectionId>,
    ) {
        self.door_first_stop.retain(|&(p, id), _| p != peer || keep_id == Some(id));
        self.door_remembered.retain(|&(p, id), _| p != peer || keep_id == Some(id));
    }

    /// Handle a window stop at an unknown collection `(peer, id, entry_stamp)` for the
    /// hidden-physical door.
    ///
    /// - Round 1: remembers `entry_stamp` and asks for a scoped snapshot fetch.
    /// - Round 2 (handled by `remember_door_physical`): stores `Physical { created, parked }`.
    /// - Round 3 (same `entry_stamp`, remembered answer standing): re-checks local
    ///   "no record held" and `created <= witnessed`, then confirms in one write transaction.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn on_unknown_collection_stop(
        &mut self,
        engine: &Engine,
        gate: &mut WholePullGate,
        peer: NodeId,
        id: CollectionId,
        entry_stamp: Stamp,
        is_loss_record: bool,
        listed_live: Option<&BTreeSet<NodeId>>,
        now: Instant,
    ) -> DoorStopAction {
        let Some(&remembered) = self.door_remembered.get(&(peer, id)) else {
            // Round 1 (or first stop after restart / cleared state): remember stopping entry and
            // plan the scoped fetch.
            self.door_first_stop.insert((peer, id), entry_stamp);
            return DoorStopAction::PlanScopedFetch;
        };

        // A parked answer lapses after `register_repair_cooldown` from when it was received:
        // forget it and ask again so a peer that released the parked event can now heal.
        if remembered.parked
            && now.saturating_duration_since(remembered.received_at) >= gate.cooldown()
        {
            self.door_remembered.remove(&(peer, id));
            self.door_first_stop.insert((peer, id), entry_stamp);
            return DoorStopAction::PlanScopedFetch;
        }

        // Two stops at different entries do NOT confirm: clear stale remembered answer and restart
        // the count at the new entry so round 2 must re-answer before round 3 can confirm.
        if self.door_first_stop.get(&(peer, id)).copied() != Some(entry_stamp) {
            self.door_remembered.remove(&(peer, id));
            self.door_first_stop.insert((peer, id), entry_stamp);
            return DoorStopAction::PlanScopedFetch;
        }

        // Re-check both local preconditions before confirming.
        if engine
            .has_record_of_physical_for_stop(id, remembered.created, is_loss_record)
            .unwrap_or(false)
        {
            self.door_first_stop.remove(&(peer, id));
            self.door_remembered.remove(&(peer, id));
            return DoorStopAction::AlreadyWaiting;
        }
        let Ok(witnessed) = engine.witnessed_vector() else {
            return DoorStopAction::AlreadyWaiting;
        };
        if remembered.created.hlc > witnessed.get(remembered.created.origin()) {
            return DoorStopAction::AlreadyWaiting;
        }

        let fact = physical_register_fact(id, remembered.created, remembered.recreation_logical);
        // Repeat stops for an already-confirmed parked answer still inside its cooldown from
        // `received_at`: do not re-confirm, open redundant write txns, or slide the cooldown.
        if remembered.parked && self.door_findings_counted.contains(&(peer, fact)) {
            return DoorStopAction::AlreadyWaiting;
        }
        let recordable: &[RegisterFact] = if remembered.parked { &[] } else { &[fact] };
        let Ok(outcome) = engine.confirm_register_finding_with_bound(
            peer,
            &[fact],
            recordable,
            self.max_facts_per_record,
        ) else {
            return DoorStopAction::AlreadyWaiting;
        };

        if self.door_findings_counted.insert((peer, fact)) {
            self.counts.findings += 1;
            if remembered.parked {
                warn!(
                    %peer,
                    collection = %id,
                    fact = ?fact,
                    "hidden-physical door confirmed parked physical without repair: wrote \
                     state-held row only; parked answer lapses after cooldown"
                );
            } else {
                warn!(
                    %peer,
                    collection = %id,
                    fact = ?fact,
                    created_records = ?outcome.created_record_ids,
                    "hidden-physical door confirmed missing physical; wrote state-held row and \
                     pending repair record"
                );
            }
        }

        if remembered.parked {
            gate.record_parked_answer(peer, fact, now);
            DoorStopAction::ConfirmedParkedOnly
        } else {
            self.latest_answers.insert((peer, fact), RegisterFactAnswer::RecordedUnparked);
            let _ = self.plan_pending_records(engine, gate, listed_live, now);
            DoorStopAction::ConfirmedAndQueued
        }
    }

    /// Route (a) escalation: a confirmed existence finding answered `Physical` for a collection
    /// this member holds no record of whose creation is covered by its witnessed vector.
    ///
    /// Writes the state-held row (and a durable pending repair record when `!parked`) in one
    /// transaction, and queues a whole-database Register pull through `gate`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn confirm_existence_physical(
        &mut self,
        engine: &Engine,
        gate: &mut WholePullGate,
        peer: NodeId,
        id: CollectionId,
        created: Stamp,
        parked: bool,
        recreation_logical: Option<CollectionId>,
        listed_live: Option<&BTreeSet<NodeId>>,
        now: Instant,
    ) -> bool {
        if engine.has_record_of_physical(id, created).unwrap_or(false) {
            return false;
        }
        let Ok(witnessed) = engine.witnessed_vector() else {
            return false;
        };
        if created.hlc > witnessed.get(created.origin()) {
            return false;
        }
        let fact = physical_register_fact(id, created, recreation_logical);
        let recordable: &[RegisterFact] = if parked { &[] } else { &[fact] };
        let Ok(outcome) = engine.confirm_register_finding_with_bound(
            peer,
            &[fact],
            recordable,
            self.max_facts_per_record,
        ) else {
            return false;
        };
        if let Some(&rec_id) = outcome.created_record_ids.first() {
            self.existence_records.insert((peer, id), rec_id);
        }
        if self.door_findings_counted.insert((peer, fact)) {
            self.counts.findings += 1;
            if parked {
                warn!(
                    %peer,
                    collection = %id,
                    fact = ?fact,
                    "existence repair confirmed parked register physical without repair; wrote \
                     state-held row only"
                );
            } else {
                warn!(
                    %peer,
                    collection = %id,
                    fact = ?fact,
                    created_records = ?outcome.created_record_ids,
                    "existence repair escalated missing register physical to whole-database \
                     register repair"
                );
            }
        }
        if parked {
            gate.record_parked_answer(peer, fact, now);
        } else {
            self.latest_answers.insert((peer, fact), RegisterFactAnswer::RecordedUnparked);
            let _ = self.plan_pending_records(engine, gate, listed_live, now);
        }
        true
    }

    // -- Route (c) hidden-physical count whole-database pull -------------------------------------

    /// Queue a whole-database pull through `gate` for a confirmed count divergence on a held
    /// hidden physical past replay.
    pub(crate) fn plan_hidden_physical_count_whole_pull(
        &mut self,
        engine: &Engine,
        gate: &mut WholePullGate,
        peer: NodeId,
        collection: CollectionId,
        now: Instant,
    ) -> bool {
        let kind = PlannedPullKind::HiddenPhysicalCount(collection);
        if gate.is_cooling(peer, kind, now) {
            return false;
        }
        if gate.has_planned_or_active(peer, kind) {
            return false;
        }
        let before = engine.count_by_id(collection).ok().flatten().unwrap_or(0);
        self.hidden_count_before.insert((peer, collection), before);
        gate.enqueue(peer, kind, std::iter::empty());
        true
    }

    /// Record the completion of a `HiddenPhysicalWhole` pull for `(peer, collection)`.
    ///
    /// If `still_short` is true (either because the collection's count did not rise at all or a
    /// count comparison confirmed it is still short), counts `register_repair_failed`, warns, and
    /// cools `(peer, collection)` under R-2.
    pub(crate) fn on_hidden_physical_count_completed(
        &mut self,
        engine: &Engine,
        gate: &mut WholePullGate,
        peer: NodeId,
        collection: CollectionId,
        now: Instant,
    ) -> bool {
        gate.complete_active(peer);
        let before = self.hidden_count_before.remove(&(peer, collection));
        let after = engine.count_by_id(collection).ok().flatten().unwrap_or(0);
        if before.is_some_and(|b| after <= b) {
            self.hidden_count_awaiting_judge.remove(&(peer, collection));
            gate.cool_hidden_physical_count(peer, collection, now);
            self.counts.repair_failed += 1;
            warn!(
                %peer,
                collection = %collection,
                before = before.unwrap_or(0),
                after,
                "hidden-physical count whole-database pull completed without raising the \
                 collection count; cooling (peer, collection)"
            );
            return false;
        }
        self.hidden_count_awaiting_judge.insert((peer, collection));
        true
    }

    /// Judge a completed hidden-physical count pull on the next count comparison for `(peer,
    /// collection)`: if still divergent, mark failed and cool `(peer, collection)`.
    pub(crate) fn judge_hidden_physical_count_finding(
        &mut self,
        gate: &mut WholePullGate,
        peer: NodeId,
        collection: CollectionId,
        still_divergent: bool,
        now: Instant,
    ) {
        if !self.hidden_count_awaiting_judge.remove(&(peer, collection)) {
            return;
        }
        if still_divergent {
            gate.cool_hidden_physical_count(peer, collection, now);
            self.counts.repair_failed += 1;
            warn!(
                %peer,
                collection = %collection,
                "hidden-physical count divergence persisted after whole-database pull; cooling \
                 (peer, collection)"
            );
        }
    }
}

/// Answer one wire [`RegisterAsk`] page against `engine` using `page_limit` facts per page.
pub(crate) fn answer_register_ask(
    engine: &Engine,
    ask: &RegisterAsk,
    page_limit: usize,
) -> kimmy_storage::Result<Option<RegisterReply>> {
    if ask.asked_facts.len() > MAX_REGISTER_ASK_FACTS {
        warn!(
            asked = ask.asked_facts.len(),
            max = MAX_REGISTER_ASK_FACTS,
            "peer register divergence ask exceeded MAX_REGISTER_ASK_FACTS; answering without register"
        );
        return Ok(None);
    }
    let is_first_page = ask.uncollected_after.is_none() && ask.drops_after.is_none();
    let full_with_state = engine.register_detector_reply_with_state(
        &ask.cut,
        ask.drop_bound,
        &ask.hashes,
        &ask.asked_facts,
        is_first_page && ask.witnessed_equals_cut,
        if is_first_page { ask.state_by_db.as_ref() } else { None },
    )?;
    let full = full_with_state.facts;
    let uncollected =
        paginate_fact_map(&full.uncollected_differing, ask.uncollected_after.as_ref(), page_limit);
    let drops = match full.drops {
        DropCompareReply::Compared { differing } => RegisterDropsReply::Compared(
            paginate_fact_map(&differing, ask.drops_after.as_ref(), page_limit),
        ),
        DropCompareReply::NotCompared { peer_horizon } => {
            RegisterDropsReply::NotCompared { peer_horizon }
        }
    };
    let fact_answers = ask.asked_facts.iter().copied().zip(full.fact_answers).collect();
    let state_reply = is_first_page.then_some(full_with_state.state);
    Ok(Some(RegisterReply { uncollected, drops, fact_answers, state_reply }))
}

/// Tick sweep of stored whole-database snapshot cursors: forgets every stored whole-database
/// cursor whose live reasons have all ended (stored row first, then in-memory hold/progress).
///
/// Must NEVER forget any cursor when `owing_set_loaded` is `false` (before `arm_replay` loads the
/// persisted owing set).
pub fn forget_dead_whole_cursors(
    engine: &Engine,
    stalls: &mut PeerStalls,
    owing_peers: Option<&BTreeSet<NodeId>>,
    owing_set_loaded: bool,
) -> Vec<NodeId> {
    if !owing_set_loaded {
        return Vec::new();
    }
    let stored = match kimmy_storage::blocking(|| engine.snapshots_to_resume()) {
        Ok(stored) => stored,
        Err(error) => {
            warn!(%error, "could not list stored snapshot cursors for live-reason check");
            return Vec::new();
        }
    };
    let pending_ids: BTreeSet<u64> =
        match kimmy_storage::blocking(|| engine.pending_register_repair_records()) {
            Ok(records) => records.into_iter().map(|r| r.id).collect(),
            Err(error) => {
                warn!(%error, "could not read pending register repair records for cursor check");
                return Vec::new();
            }
        };

    let mut forgotten = Vec::new();
    for (peer, progress) in stored {
        if progress.scope().is_some() {
            continue;
        }
        let reasons = progress.live_reasons();
        let has_refusal = reasons.by_refusal;
        let has_pending_record =
            reasons.register_record_ids.iter().any(|id| pending_ids.contains(id));
        let has_hidden_count = reasons
            .count_repair_hidden_collection
            .is_some_and(|coll| stalls.is_hidden_physical_count_planned_or_active(peer, coll));
        let is_owing = owing_peers.is_some_and(|owing| owing.contains(&peer));

        if has_refusal || has_pending_record || has_hidden_count || is_owing {
            continue;
        }

        // Stored row FIRST, then in-memory snapshot progress and hold state.
        match kimmy_storage::blocking(|| engine.forget_snapshot_progress(peer, None)) {
            Ok(_) => {
                stalls.forget_whole_pull_in_memory(peer);
                forgotten.push(peer);
                info!(
                    %peer,
                    "forgot whole-database snapshot cursor whose live reasons all ended"
                );
            }
            Err(error) => {
                warn!(
                    %peer,
                    %error,
                    "could not clear stored row of dead whole-database snapshot cursor"
                );
            }
        }
    }
    forgotten
}

/// Age in seconds since `begin_ms` for every held (in-progress, non-complete) whole-database
/// snapshot pull recorded in `SNAPSHOT_PROGRESS` — planned or ordinary.
///
/// Absent from the map when no held whole pull exists; survives restarts via persisted `begin_ms`.
pub fn held_whole_pull_ages_secs(
    engine: &Engine,
    now_ms: u64,
) -> kimmy_storage::Result<BTreeMap<NodeId, f64>> {
    let mut ages = BTreeMap::new();
    for (peer, progress) in engine.snapshots_to_resume()? {
        if progress.scope().is_some() || progress.is_complete() || progress.pages() == 0 {
            continue;
        }
        if let Some(begin_ms) = progress.begin_ms() {
            let secs = now_ms.saturating_sub(begin_ms) as f64 / 1000.0;
            ages.insert(peer, secs);
        }
    }
    Ok(ages)
}
