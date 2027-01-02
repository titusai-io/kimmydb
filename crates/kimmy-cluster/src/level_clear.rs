//! The level clear (ADR-202, amended by ADR-335): a member marked `snapshot` clears its mark when no member that it knows is
//! ahead of it, each of them was reached lately, and none of them was restored or began empty. Without it members that were all
//! marked by pulls wait for each other for good, since no rule of [`crate::catchup`] judges a member against one that is
//! catching up.
//!
//! It asks in one direction only. A member that is behind this one sees that itself.
//!
//! An absent member holds the mark. It stops counting only if its last write is older than the retention of tombstones, if it
//! was neither listed nor reached for that long (counted from this process's first judgement at the earliest), and if this
//! member held all that it last served, with no whole-database pull from it unfinished.
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::{Duration, Instant};

use kimmy_core::{NodeId, VersionVector};

use crate::catchup::{Marker, Reached, Tick};
use crate::facts::{CatchUpReason, Facts};

/// What a tick gives this rule beside what the others read.
#[derive(Clone, Copy)]
pub struct Level<'a> {
    /// Every member can read which version an expiry ended.
    pub in_force: bool,
    /// The members a whole-database pull from which has begun and is not complete, whether they are listed or not.
    pub unfinished: &'a BTreeSet<NodeId>,
    /// The time by the clock on the wall, in milliseconds: what the stamps of writes are held to.
    pub wall_ms: u64,
}

/// How often coverage that is new is written to the marker file. Coverage that is lost is written at once.
const WRITE_EVERY: Duration = Duration::from_secs(60);
/// How many ticks the longest is taken from.
const TICKS: usize = 16;

/// What this process has seen of the members since the mark it holds.
#[derive(Default)]
pub(crate) struct Sights {
    fanout: usize,
    /// How long a member that is away counts at the least. Zero: for good.
    retention: Duration,
    /// The first judgement of this mark in this process, and the last time each member was listed or reached since.
    since: Option<Instant>,
    last: BTreeMap<NodeId, Instant>,
    judged: Option<Instant>,
    apart: VecDeque<Duration>,
    covered: BTreeSet<NodeId>,
    written: Option<Instant>,
}

impl Sights {
    pub(crate) fn configure(&mut self, fanout: usize, retention: Duration) {
        self.fanout = fanout;
        self.retention = retention;
    }

    pub(crate) fn retention(&self) -> Duration {
        self.retention
    }

    /// The mark is gone, and with it all that was seen under it.
    pub(crate) fn end(&mut self) {
        *self = Self { fanout: self.fanout, retention: self.retention, ..Self::default() };
    }

    /// The marker was written.
    pub(crate) fn wrote(&mut self, now: Instant) {
        self.written = Some(now);
    }

    /// A whole-database pull from `peer` began: this member no longer covers what `peer` serves.
    pub(crate) fn uncover(&mut self, peer: &NodeId) {
        self.covered.remove(peer);
    }

    /// Take in what a tick shows, and give what the marker is to say of whom this member covers.
    pub(crate) fn take(&mut self, marker: &Marker, tick: &Tick<'_>) -> BTreeSet<NodeId> {
        let Some(level) = &tick.level else { return marker.covered.clone() };
        if self.since.is_none() {
            self.since = Some(tick.now);
            self.covered.clone_from(&marker.covered);
        }
        if let Some(before) = self.judged.replace(tick.now) {
            self.apart.push_back(tick.now.saturating_duration_since(before));
            if self.apart.len() > TICKS {
                self.apart.pop_front();
            }
        }
        let listed = tick.live.into_iter().flatten().copied();
        for id in listed.chain(tick.reached.iter().map(|peer| peer.node)) {
            if marker.seen.contains(&id) {
                self.last.insert(id, tick.now);
            }
        }
        for peer in tick.reached.iter().filter(|peer| marker.seen.contains(&peer.node)) {
            let whole = !level.unfinished.contains(&peer.node);
            if whole && tick.mine_witnessed.covers(&peer.servable) {
                self.covered.insert(peer.node);
            } else {
                self.covered.remove(&peer.node);
            }
        }
        // Any peer with an unfinished whole-database pull is uncovered whether or not it was
        // reached on this tick, so the loss of coverage persists at once.
        for id in level.unfinished {
            self.covered.remove(id);
        }
        let due =
            self.written.is_none_or(|at| tick.now.saturating_duration_since(at) >= WRITE_EVERY);
        if due { self.covered.clone() } else { &self.covered & &marker.covered }
    }

    /// How long a contact stands: the wait, or a full turn of the loop through `members` where that is longer, capped at ten
    /// waits.
    pub(crate) fn within(&self, wait: Duration, members: usize) -> Duration {
        let ticks = members.div_ceil(self.fanout.max(1)).saturating_add(1);
        let longest = self.apart.iter().max().copied().unwrap_or_default();
        wait.max(longest.saturating_mul(u32::try_from(ticks).unwrap_or(u32::MAX)))
            .min(wait.saturating_mul(10))
    }

    /// The members that a clear by this rule stands on; `None` where it does not hold.
    pub(crate) fn level_with(
        &self,
        marker: &Marker,
        reached: &BTreeMap<NodeId, (Instant, Reached)>,
        tick: &Tick<'_>,
        wait: Duration,
    ) -> Option<Vec<NodeId>> {
        let level = tick.level.as_ref().filter(|level| level.in_force)?;
        if marker.reason != CatchUpReason::Snapshot
            || marker.overflowed
            || tick.reached.is_empty()
            || tick.snapshot_pending
        {
            return None;
        }
        // Whom it knows of, and the newest write of each that anybody holds.
        let mut newest: BTreeMap<NodeId, u64> = marker.seen.iter().map(|id| (*id, 0)).collect();
        newest.extend(tick.live.into_iter().flatten().map(|id| (*id, 0)));
        let vectors = reached.values().flat_map(|(_, peer)| [&peer.servable, &peer.witnessed]);
        for (origin, hlc) in vectors.chain([tick.mine_witnessed]).flat_map(VersionVector::iter) {
            let at = newest.entry(origin.node).or_default();
            *at = hlc.wall_ms.max(*at);
        }
        newest.remove(&tick.me);
        let counting: Vec<NodeId> = newest
            .into_iter()
            .filter(|(id, at)| !self.counts_no_more(id, *at, level, tick.now))
            .map(|(id, _)| id)
            .collect();
        let within = self.within(wait, counting.len());
        let no_own_loss = |peer: &Reached| {
            tick.mine_witnessed.iter().filter(|(origin, _)| origin.node == peer.node).all(
                |(origin, hlc)| hlc <= peer.servable.get(origin).max(peer.witnessed.get(origin)),
            )
        };
        let is_level = |id: &NodeId| {
            let last =
                reached.get(id).filter(|(at, _)| tick.now.saturating_duration_since(*at) <= within);
            last.is_some_and(|(_, peer)| {
                tick.live.is_none_or(|live| live.contains(id))
                    && peer.facts.as_deref().is_some_and(can_be_level)
                    && no_own_loss(peer)
                    && tick.mine_witnessed.covers(&peer.servable)
            })
        };
        let holds = !counting.is_empty()
            && tick.expected_members.is_none_or(|expected| counting.len() + 1 >= expected)
            && counting.iter().all(is_level);
        #[cfg(test)]
        if holds {
            crate::marks_model::note_level(within, reached, tick.mine_witnessed);
        }
        holds.then_some(counting)
    }

    /// Whether the member `id`, which wrote last at `newest`, has been away for so long that nothing waits for it.
    fn counts_no_more(&self, id: &NodeId, newest: u64, level: &Level<'_>, now: Instant) -> bool {
        let retention = u64::try_from(self.retention.as_millis()).unwrap_or(u64::MAX);
        let unseen_since = self.last.get(id).copied().or(self.since);
        retention > 0
            && self.covered.contains(id)
            && !level.unfinished.contains(id)
            && newest.saturating_add(retention) < level.wall_ms
            && unseen_since.is_some_and(|at| now.saturating_duration_since(at) > self.retention)
    }
}

/// A member that says `catching_up` without a reason holds the rule, and one that has said nothing of itself does too.
fn can_be_level(facts: &Facts) -> bool {
    matches!(
        (facts.catching_up, facts.catching_up_reason),
        (false, None) | (true, Some(CatchUpReason::Snapshot))
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use kimmy_core::{Epoch, Hlc, Origin};

    use super::*;
    use crate::catchup::{CatchUp, Decision, FILE, write_marker};

    const RETENTION: Duration = Duration::from_secs(60);
    const WALL: u64 = 1_000_000_000;

    fn node(n: u8) -> NodeId {
        NodeId::from_bytes([n; 16])
    }

    /// The newest write of each member named, by its time on the wall.
    fn vv(of: &[(u8, u64)]) -> VersionVector {
        let mut out = VersionVector::new();
        for (n, wall_ms) in of {
            out.insert(Origin::new(node(*n), Epoch::from_u64(0)), Hlc::new(*wall_ms, 0));
        }
        out
    }

    fn says(n: u8, servable: &VersionVector, reason: Option<CatchUpReason>) -> Reached {
        let facts =
            Facts { catching_up: reason.is_some(), catching_up_reason: reason, ..Facts::default() };
        Reached {
            node: node(n),
            servable: servable.clone(),
            witnessed: servable.clone(),
            facts: Some(Arc::new(facts)),
        }
    }

    fn marked(n: u8, servable: &VersionVector) -> Reached {
        says(n, servable, Some(CatchUpReason::Snapshot))
    }

    /// The member 9, which judges: what it holds, what stands in the way, and the clock.
    struct Judge {
        dir: tempfile::TempDir,
        catch_up: Arc<CatchUp>,
        start: Instant,
        retention: Duration,
        mine: VersionVector,
        unfinished: BTreeSet<NodeId>,
        in_force: bool,
        expected: Option<usize>,
    }

    impl Judge {
        fn open(dir: tempfile::TempDir, retention: Duration) -> Self {
            let catch_up = CatchUp::open(dir.path(), Duration::from_secs(5));
            catch_up.configure(3, retention);
            Self {
                dir,
                catch_up,
                start: Instant::now(),
                retention,
                mine: VersionVector::new(),
                unfinished: BTreeSet::new(),
                in_force: true,
                expected: None,
            }
        }

        fn new(reason: Option<CatchUpReason>) -> Self {
            let dir = tempfile::tempdir().unwrap();
            if let Some(reason) = reason {
                write_marker(dir.path(), reason).unwrap();
            }
            Self::open(dir, RETENTION)
        }

        fn restarted(self) -> Self {
            let Self { dir, retention, mine, .. } = self;
            Self { mine, ..Self::open(dir, retention) }
        }

        /// One tick, `at` seconds after the start, which reaches `reached` and lists `live`.
        fn at_with_live(&self, at: u64, reached: &[Reached], live: &BTreeSet<NodeId>) -> Decision {
            let now = self.start + Duration::from_secs(at);
            self.catch_up.evaluate(&Tick {
                me: node(9),
                reached,
                mine_witnessed: &self.mine,
                mine_servable: &self.mine,
                snapshot_pending: false,
                stalled: &[],
                live: Some(live),
                expected_members: self.expected,
                now,
                since: self.catch_up.marks_seen(),
                level: Some(Level {
                    in_force: self.in_force,
                    unfinished: &self.unfinished,
                    wall_ms: WALL + at * 1_000,
                }),
            })
        }

        /// One tick, `at` seconds after the start, which reaches `reached` and lists them and nobody else.
        fn at(&self, at: u64, reached: &[Reached]) -> Decision {
            let live: BTreeSet<NodeId> = reached.iter().map(|peer| peer.node).collect();
            self.at_with_live(at, reached, &live)
        }
    }

    #[test]
    fn members_that_are_level_clear_though_all_of_them_are_marked() {
        let all = vv(&[(1, WALL), (2, WALL)]);
        let judge = || {
            let mut judge = Judge::new(Some(CatchUpReason::Snapshot));
            judge.mine = all.clone();
            judge
        };
        let both = [marked(1, &all), marked(2, &all)];
        assert_eq!(judge().at(0, &both), Decision::Cleared("level"));
        // One that holds less of another's origin does not hold the clear: it sees that itself.
        let behind = [marked(1, &vv(&[(1, WALL), (2, WALL - 1)])), marked(2, &all)];
        assert_eq!(judge().at(0, &behind), Decision::Cleared("level"));

        let ahead = [marked(1, &vv(&[(1, WALL + 1)])), marked(2, &all)];
        assert_eq!(judge().at(0, &ahead), Decision::Kept, "one is ahead");
        for reason in [CatchUpReason::Restored, CatchUpReason::SeededEmpty] {
            let other = [marked(1, &all), says(2, &all, Some(reason))];
            assert_eq!(judge().at(0, &other), Decision::Kept, "{reason:?}");
        }
        let mute = [
            marked(1, &all),
            Reached {
                facts: Some(Arc::new(Facts { catching_up: true, ..Facts::default() })),
                ..marked(2, &all)
            },
        ];
        assert_eq!(judge().at(0, &mute), Decision::Kept, "one says catching_up with no reason");
        // One that sent no facts block is held out of the level clear as well (reached on an earlier tick
        // while ahead, so dominance does not clear then).
        let mut no_facts = Judge::new(Some(CatchUpReason::Snapshot));
        no_facts.mine = vv(&[(1, WALL)]);
        let live_both = BTreeSet::from([node(1), node(2)]);
        let first = [marked(1, &all), Reached { facts: None, ..marked(2, &all) }];
        assert_eq!(no_facts.at_with_live(0, &first, &live_both), Decision::Kept);
        no_facts.mine = all.clone();
        assert_eq!(
            no_facts.at_with_live(1, &[marked(1, &all)], &live_both),
            Decision::Kept,
            "one says nothing of itself"
        );
        assert_eq!(judge().at(0, &[marked(1, &all)]), Decision::Kept, "one is not reached");

        let mut shut = judge();
        shut.in_force = false;
        assert_eq!(shut.at(0, &both), Decision::Kept, "the gate is shut");
        let mut short = judge();
        short.expected = Some(4);
        assert_eq!(short.at(0, &both), Decision::Kept, "fewer than expected");
        for reason in [CatchUpReason::Restored, CatchUpReason::SeededEmpty] {
            let mut own = Judge::new(Some(reason));
            own.mine = all.clone();
            assert_eq!(own.at(0, &both), Decision::Kept, "its own mark is {reason:?}");
        }
    }

    /// The member 9 marked, and level with 1 and 3, which wrote last at `newest`. It reaches both once, where 3 serves
    /// `served`, and then 1 only.
    fn beside_one_that_leaves(newest: u64, served: &VersionVector) -> Judge {
        let mut judge = Judge::new(Some(CatchUpReason::Snapshot));
        judge.mine = vv(&[(3, newest)]);
        let first = [marked(1, &judge.mine), marked(3, served)];
        // (1 is not ready to be level with at the first tick, so that nothing clears then)
        let first = [says(1, &judge.mine, Some(CatchUpReason::Restored)), first[1].clone()];
        assert_eq!(judge.at(0, &first), Decision::Kept);
        judge
    }

    fn one(judge: &Judge) -> [Reached; 1] {
        [marked(1, &judge.mine)]
    }

    #[test]
    fn a_member_that_is_away_holds_the_mark_until_every_condition_writes_it_off() {
        let old = WALL - 1_000_000;
        let away = beside_one_that_leaves(old, &vv(&[(3, old)]));
        assert_eq!(away.at(30, &one(&away)), Decision::Kept, "not yet away for the retention");
        assert_eq!(away.at(61, &one(&away)), Decision::Cleared("level"));

        let young = beside_one_that_leaves(WALL, &vv(&[(3, WALL)]));
        assert_eq!(young.at(30, &one(&young)), Decision::Kept);
        assert_eq!(young.at(61, &one(&young)), Decision::Cleared("level"), "its write is old now");
        let written_now = beside_one_that_leaves(WALL + 40_000, &vv(&[(3, WALL + 40_000)]));
        assert_eq!(written_now.at(30, &one(&written_now)), Decision::Kept);
        assert_eq!(written_now.at(61, &one(&written_now)), Decision::Kept, "a write that is young");

        let uncovered = beside_one_that_leaves(old, &vv(&[(3, old + 1)]));
        assert_eq!(uncovered.at(30, &one(&uncovered)), Decision::Kept);
        assert_eq!(uncovered.at(600, &one(&uncovered)), Decision::Kept, "it was ahead");

        // An unfinished pull clears coverage of that peer even if it is not reached again: if the
        // pull later disappears (e.g. forgotten after MEMBER_GRACE or skipped on restart), the
        // peer still holds the mark until it is reached and covered again.
        let mut pulling = beside_one_that_leaves(old, &vv(&[(3, old)]));
        pulling.unfinished.insert(node(3));
        assert_eq!(pulling.at(30, &one(&pulling)), Decision::Kept);
        assert_eq!(pulling.at(600, &one(&pulling)), Decision::Kept, "an open pull");
        assert!(
            !pulling.catch_up.marker().unwrap().covered.contains(&node(3)),
            "uncovered on disk"
        );
        pulling.unfinished.clear();
        assert_eq!(
            pulling.at(630, &one(&pulling)),
            Decision::Kept,
            "forgotten unfinished pull must not clear without reaching the peer again"
        );
        // Once the peer is reached and covered again, it can age out after retention.
        let met = [says(1, &pulling.mine, Some(CatchUpReason::Restored)), marked(3, &pulling.mine)];
        assert_eq!(pulling.at(640, &met), Decision::Kept);
        assert_eq!(pulling.at(701, &one(&pulling)), Decision::Cleared("level"));

        let mut for_good = Judge::new(Some(CatchUpReason::Snapshot));
        for_good.catch_up.configure(3, Duration::ZERO);
        for_good.mine = vv(&[(3, old)]);
        let first = [says(1, &for_good.mine, Some(CatchUpReason::Restored))];
        let first = [first[0].clone(), marked(3, &for_good.mine)];
        assert_eq!(for_good.at(0, &first), Decision::Kept);
        assert_eq!(for_good.at(30, &one(&for_good)), Decision::Kept);
        assert_eq!(for_good.at(600, &one(&for_good)), Decision::Kept, "no retention");
    }

    #[test]
    fn a_restart_counts_the_absence_from_its_own_start() {
        let old = WALL - 1_000_000;
        let first = beside_one_that_leaves(old, &vv(&[(3, old)]));
        assert_eq!(first.at(30, &one(&first)), Decision::Kept);
        let again = first.restarted();
        assert!(again.catch_up.marker().unwrap().covered.contains(&node(3)), "premise");
        assert_eq!(again.at(45, &one(&again)), Decision::Kept);
        assert_eq!(again.at(90, &one(&again)), Decision::Kept, "45 s of this process");
        assert_eq!(again.at(106, &one(&again)), Decision::Cleared("level"));
    }

    #[test]
    fn a_member_replaced_long_ago_is_covered_at_the_mark_of_one_that_held_none() {
        let old = WALL - 1_000_000;
        let held = vv(&[(1, old), (7, old), (6, WALL)]);
        let there = BTreeSet::from([node(1), node(9)]);
        let mark = |judge: &Judge| {
            judge
                .catch_up
                .pull_begins_holding(judge.start, node(1), Some(&held), &there, WALL)
                .unwrap();
            judge.catch_up.marker().unwrap().covered
        };
        for reason in [CatchUpReason::SeededEmpty, CatchUpReason::Restored] {
            assert!(mark(&Judge::new(Some(reason))).is_empty(), "{reason:?}");
        }
        let mut judge = Judge::new(None);
        assert_eq!(mark(&judge), BTreeSet::from([node(7)]), "old, and not there");
        let file = std::fs::read_to_string(judge.dir.path().join(FILE)).unwrap();
        assert!(file.contains(&format!("covered = {}\n", node(7))), "{file}");

        judge.mine = vv(&[(1, old), (7, old)]);
        assert_eq!(judge.at(0, &one(&judge)), Decision::Kept, "not yet away for the retention");
        assert_eq!(judge.at(30, &one(&judge)), Decision::Kept);
        assert_eq!(judge.at(61, &one(&judge)), Decision::Cleared("level"));
    }

    /// Starting a whole-database pull from `peer` must never mark `peer` as covered (even when `peer` is absent from
    /// `there`), and must immediately strip `peer` from `covered` on disk when a `snapshot` mark is already held.
    #[test]
    fn pull_begins_holding_strips_its_peer_from_covered_on_disk() {
        let old = WALL - 1_000_000;
        // Peer 7 is NOT in `there` and wrote before retention: it must still not be covered.
        let held = vv(&[(7, old), (8, old)]);
        let there = BTreeSet::from([node(9)]);
        let judge = Judge::new(None);
        judge
            .catch_up
            .pull_begins_holding(judge.start, node(7), Some(&held), &there, WALL)
            .unwrap();
        assert_eq!(judge.catch_up.marker().unwrap().covered, BTreeSet::from([node(8)]));

        // Already marked `snapshot` with `covered = {3}` on disk: a new pull from 3 must remove
        // 3 from disk immediately so a restart before `evaluate` cannot reload stale coverage.
        let existing = beside_one_that_leaves(old, &vv(&[(3, old)]));
        assert_eq!(existing.at(30, &one(&existing)), Decision::Kept);
        assert!(existing.catch_up.marker().unwrap().covered.contains(&node(3)), "premise");
        existing
            .catch_up
            .pull_begins_holding(
                existing.start + Duration::from_secs(31),
                node(3),
                None,
                &there,
                WALL,
            )
            .unwrap();
        assert!(!existing.catch_up.marker().unwrap().covered.contains(&node(3)));
        let file = std::fs::read_to_string(existing.dir.path().join(FILE)).unwrap();
        assert!(!file.contains(&format!("covered = {}", node(3))), "{file}");
        let again = existing.restarted();
        assert!(!again.catch_up.marker().unwrap().covered.contains(&node(3)));
        assert_eq!(again.at(120, &one(&again)), Decision::Kept);
    }

    /// Two members whose volumes were wiped, with the third one gone, have not got the data back between them: what they
    /// pulled from each other must not clear them after the retention.
    #[test]
    fn two_wiped_members_with_the_third_gone_do_not_clear() {
        let old = WALL - 1_000_000;
        let mut judge = Judge::new(Some(CatchUpReason::SeededEmpty));
        // What the other wiped member gave it names the third one, whose writes neither holds all of.
        judge.mine = vv(&[(3, old)]);
        let there = BTreeSet::from([node(1), node(9)]);
        judge
            .catch_up
            .pull_begins_holding(judge.start, node(1), Some(&judge.mine), &there, WALL)
            .unwrap();
        assert_eq!(judge.catch_up.reason(), Some(CatchUpReason::Snapshot), "premise: a pull");
        for at in [0, 30, 61, 600, 6_000] {
            assert_eq!(judge.at(at, &one(&judge)), Decision::Kept, "at {at} s");
        }
    }

    /// An unmarked peer that holds less of its own origin than this member does has lost data and must not be counted as
    /// level.
    #[test]
    fn a_peer_that_lost_its_own_origin_holds_the_level_clear() {
        let all = vv(&[(1, WALL), (2, WALL)]);
        let mut judge = Judge::new(Some(CatchUpReason::Snapshot));
        judge.mine = all.clone();
        // Peer 1 is unmarked, serves less of its own origin (WALL - 1 < WALL), and peer 2 is marked and level.
        let rolled_back = [says(1, &vv(&[(1, WALL - 1), (2, WALL)]), None), marked(2, &all)];
        assert_eq!(judge.at(0, &rolled_back), Decision::Kept);
    }

    /// `within` scales only with counting members (not historical dead origins) and is capped at ten waits.
    #[test]
    fn within_uses_counting_members_and_is_capped_at_ten_waits() {
        let wait = Duration::from_secs(5);
        let mut sights = Sights::default();
        sights.configure(3, RETENTION);
        // Simulate a stalled 200 s tick gap.
        let judge = Judge::new(Some(CatchUpReason::Snapshot));
        let marker = judge.catch_up.marker().unwrap();
        let since = judge.catch_up.marks_seen();
        let t0 = Instant::now();
        let empty = VersionVector::new();
        let unfinished = BTreeSet::new();
        let tick = |at: u64| Tick {
            me: node(9),
            reached: &[],
            mine_witnessed: &empty,
            mine_servable: &empty,
            snapshot_pending: false,
            stalled: &[],
            live: None,
            expected_members: None,
            now: t0 + Duration::from_secs(at),
            since,
            level: Some(Level { in_force: true, unfinished: &unfinished, wall_ms: WALL }),
        };
        sights.take(&marker, &tick(0));
        sights.take(&marker, &tick(200));
        assert_eq!(sights.within(wait, 2), Duration::from_secs(50), "capped at 10 * wait");
        assert_eq!(sights.within(wait, 500), Duration::from_secs(50), "capped at 10 * wait");
    }

    /// The level clear respects every catch-up guard in `CatchUp::evaluate`: owed replay, stalled pulls, parked own
    /// writes, active replay applies, new mark evidence mid-tick, and marker overflow.
    #[test]
    fn level_clear_respects_all_catchup_guards() {
        use crate::catchup::{MAX_SEEN, ReplayTick, StalledPull};
        let all = vv(&[(1, WALL), (2, WALL)]);
        let both = [marked(1, &all), marked(2, &all)];
        let live_both = BTreeSet::from([node(1), node(2)]);
        let make = || {
            let mut j = Judge::new(Some(CatchUpReason::Snapshot));
            j.mine = all.clone();
            j
        };

        // 1. Owed replay holds the clear.
        let owed = make();
        owed.catch_up.arm_replay_at(Hlc::new(WALL, 0), None, owed.start).unwrap();
        owed.catch_up.replay_note_members(&ReplayTick {
            me: node(9),
            members: None,
            reached: &both,
            expected_members: None,
            now: owed.start,
        });
        assert_eq!(owed.at(0, &both), Decision::Kept, "owed replay");

        // 2. Stalled pull opens the stall latch instead of clearing.
        let stalled_j = make();
        let stalled = [StalledPull { peer: node(1), pages: 1, idle: Duration::from_secs(60) }];
        let decision = stalled_j.catch_up.evaluate(&Tick {
            me: node(9),
            reached: &both,
            mine_witnessed: &stalled_j.mine,
            mine_servable: &stalled_j.mine,
            snapshot_pending: false,
            stalled: &stalled,
            live: Some(&live_both),
            expected_members: None,
            now: stalled_j.start,
            since: stalled_j.catch_up.marks_seen(),
            level: Some(Level { in_force: true, unfinished: &stalled_j.unfinished, wall_ms: WALL }),
        });
        assert_eq!(decision, Decision::Kept, "stalled pull");

        // 3. Parked own write (`own_flag`) holds the clear.
        let own = make();
        own.catch_up.park_made(own.start).unwrap();
        assert!(own.catch_up.own_flag_raised(), "premise: own_flag");
        assert_eq!(own.at(0, &both), Decision::Kept, "own_flag");

        // 4. Active replay apply (`applies > 0`) holds the clear; once dropped, it clears by level.
        let applying = make();
        let guard = applying.catch_up.replay_applying(false).unwrap();
        assert_eq!(applying.at(0, &both), Decision::Kept, "applies > 0");
        drop(guard);
        assert_eq!(applying.at(0, &both), Decision::Cleared("level"));

        // 5. Stale `since` (evidence arrived after `since` was read) holds the clear; a fresh `since` clears.
        let stale_since = make();
        let before = stale_since.catch_up.marks_seen();
        stale_since.catch_up.mark_at(CatchUpReason::Snapshot, stale_since.start).unwrap();
        let decision = stale_since.catch_up.evaluate(&Tick {
            me: node(9),
            reached: &both,
            mine_witnessed: &stale_since.mine,
            mine_servable: &stale_since.mine,
            snapshot_pending: false,
            stalled: &[],
            live: Some(&live_both),
            expected_members: None,
            now: stale_since.start,
            since: before,
            level: Some(Level {
                in_force: true,
                unfinished: &stale_since.unfinished,
                wall_ms: WALL,
            }),
        });
        assert_eq!(decision, Decision::Kept, "marks != tick.since");
        assert_eq!(stale_since.at(0, &both), Decision::Cleared("level"));

        // 6. Marker overflow (`seen` > MAX_SEEN) refuses the level clear.
        let overflow = make();
        let mut live_many = live_both.clone();
        for i in 0..=MAX_SEEN {
            let mut bytes = [0u8; 16];
            bytes[..8].copy_from_slice(&(i as u64 + 100).to_le_bytes());
            live_many.insert(NodeId::from_bytes(bytes));
        }
        assert_eq!(overflow.at_with_live(0, &both, &live_many), Decision::Kept, "overflowed");
        assert!(overflow.catch_up.marker().unwrap().overflowed, "premise: overflowed");
    }
}
