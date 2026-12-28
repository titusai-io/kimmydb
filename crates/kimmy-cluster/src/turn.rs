//! Which member may send which other to a snapshot of the whole database in place of entries that no frame holds
//! (ADR-311).
//!
//! A member that lacks history (retention has removed the entries, or the peer has them only as state) is sent to a
//! snapshot at once, as before ADR-311: it is behind, and may lack what others have deleted. Nothing here is about that.
//! One that lacks an entry only because no frame holds it is not behind. But it answers no client either until it has the
//! snapshot ([`crate::catchup`]), and two members that each hold such an entry could send each other at the same moment,
//! and then no member answers. So:
//!
//! 1. A member that is marked sends only a peer that is marked as well. One that is not is the peer it needs.
//! 2. A member that sent a peer during a contact of its own does not act on being sent in that contact. It asks again.
//!
//! **While no history is lacking and none of them is stopped, at least one member is not marked.** Suppose that all are,
//! and go from each to the one that sent it. X sent P when X was not marked (1). So X was marked later, and in a contact
//! that began later (2), and what marked X was answered in that contact. So each answer on this way is later than the one
//! before it, and a way through finitely many members comes back to where it began.
//!
//! **Every member gets what the others hold.** Each answer that is acted on brings a member something it lacked, so
//! there are finitely many. Between them members could go on giving way to each other, so one that gave way sends no
//! member with a lower id during its contacts until it has been sent. The highest of such members is then sent next.
//! Nobody is needed to judge a member that is marked for this alone: it has what it was sent for
//! ([`CatchUp::evaluate`]), so all can be marked, if the last that was not is stopped, and that ends as well.
//!
//! **A member that was sent and has not taken the snapshot yet knows that it lacks something.** It does no owner work, and
//! says so to its peers, which do not judge themselves by it. That ends when it has the snapshot, or the entries, or when
//! the peer has not sent it for the wait: what a peer that is gone held is not waited for, as before ADR-311.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use kimmy_core::NodeId;
use parking_lot::Mutex;
use tracing::info;

use crate::catchup::{CatchUp, Tick};
use crate::health::{DEFAULT_FANOUT, NOT_YET};

/// The contact of this member's own that is under way.
struct Contact {
    peer: NodeId,
    /// It sent somebody to a snapshot since the contact began.
    sends: bool,
    /// The peer sent it to one.
    sent: bool,
}

#[derive(Default)]
pub(crate) struct Turn(Mutex<State>);

#[derive(Default)]
struct State {
    contact: Option<Contact>,
    /// The peer that sent this member to a snapshot when it had just sent another.
    gave_way_to: Option<NodeId>,
    /// The peers that sent this member to a snapshot that it has not had since.
    told: BTreeMap<NodeId, Told>,
}

/// A peer sent this member to a snapshot.
struct Told {
    /// When it last did.
    at: Instant,
    /// How many more ticks may end before it is asked again, however long a tick is.
    ticks: usize,
}

/// A contact of this member's own, until it is dropped.
pub(crate) struct UnderWay(Arc<CatchUp>);

impl Drop for UnderWay {
    fn drop(&mut self) {
        let mut turn = self.0.turn.0.lock();
        if let Some(ended) = turn.contact.take()
            && !ended.sent
            && turn.gave_way_to == Some(ended.peer)
        {
            turn.gave_way_to = None;
        }
    }
}

impl CatchUp {
    /// A contact of this member's own with `peer` begins, in which `peer` may send it to a snapshot.
    pub(crate) fn contact_begins(self: &Arc<Self>, peer: NodeId) -> UnderWay {
        self.turn.0.lock().contact = Some(Contact { peer, sends: false, sent: false });
        UnderWay(Arc::clone(self))
    }

    /// Whether this member, `me`, sends `peer` to a snapshot in place of entries. `marked` is what the peer said of itself
    /// in the contact it asks in.
    pub(crate) fn sends_in_place_of_entries(&self, me: NodeId, peer: NodeId, marked: bool) -> bool {
        if marked {
            return true;
        }
        let mut turn = self.turn.0.lock();
        if self.is_set() {
            return false;
        }
        let gave_way = turn.gave_way_to.is_some();
        if let Some(contact) = &mut turn.contact {
            if gave_way && peer < me {
                return false;
            }
            contact.sends = true;
        }
        true
    }

    /// `peer` sent this member to a snapshot, for whatever reason, and the answer waits for the tick's other contacts
    /// (ADR-224).
    pub(crate) fn answer_set_aside(&self, peer: NodeId, now: Instant) {
        self.sent_by(&mut self.turn.0.lock(), peer, now);
    }

    /// `peer` sent this member to a snapshot in place of entries: mark it and say so, or leave the snapshot for a later
    /// contact.
    pub(crate) fn sent_in_place_of_entries(
        &self,
        peer: NodeId,
        now: Instant,
    ) -> std::io::Result<bool> {
        let mut turn = self.turn.0.lock();
        self.sent_by(&mut turn, peer, now);
        if !self.is_set() && turn.contact.as_ref().is_some_and(|contact| contact.sends) {
            turn.gave_way_to = Some(peer);
            return Ok(false);
        }
        turn.gave_way_to = None;
        self.pull_begins(true, now)?;
        Ok(true)
    }

    fn sent_by(&self, turn: &mut State, peer: NodeId, now: Instant) {
        if let Some(contact) = &mut turn.contact {
            contact.sent = true;
        }
        if !self.is_set() && !turn.told.values().any(|told| self.stands(told, now)) {
            info!(
                %peer,
                "a peer has something for this member that it can give only by a snapshot of the whole database; until \
                 the member has it, it expires, embeds and delivers nothing"
            );
        }
        turn.told.insert(peer, Told { at: now, ticks: usize::MAX });
    }

    /// `peer` has given this member its snapshot to the last page, or answered it with entries.
    pub(crate) fn has_what_was_left(&self, peer: NodeId) {
        let mut turn = self.turn.0.lock();
        if turn.told.remove(&peer).is_some() {
            self.lacks_nothing_more(&turn);
        }
    }

    fn lacks_nothing_more(&self, turn: &State) {
        if turn.told.is_empty() && !self.is_set() {
            info!(
                "no peer has more for this member that it can give only by a snapshot; it expires, embeds and delivers again"
            );
        }
    }

    /// Whether this member was sent to a snapshot that it has not had since.
    pub(crate) fn lacks_what_was_left(&self, now: Instant) -> bool {
        self.turn.0.lock().told.values().any(|told| self.stands(told, now))
    }

    /// Whether a tick has to say what of that this member still lacks ([`Self::still_lacks_what_was_left`]).
    pub(crate) fn has_been_told(&self) -> bool {
        !self.turn.0.lock().told.is_empty()
    }

    /// [`Self::lacks_what_was_left`], once it has forgotten the peers that hold nothing more which this member lacks.
    pub(crate) fn still_lacks_what_was_left(&self, tick: &Tick<'_>) -> bool {
        let mut turn = self.turn.0.lock();
        if turn.told.is_empty() {
            return false;
        }
        for peer in tick.reached.iter().filter(|peer| tick.mine_witnessed.covers(&peer.servable)) {
            turn.told.remove(&peer.node);
        }
        // A tick contacts so many peers, and the others in the next ones.
        let round = tick.live.map_or(1, |live| live.len().div_ceil(DEFAULT_FANOUT).max(1));
        for told in turn.told.values_mut() {
            told.ticks = told.ticks.min(2 * round).saturating_sub(1);
        }
        turn.told.retain(|_, told| self.stands(told, tick.now));
        self.lacks_nothing_more(&turn);
        !turn.told.is_empty()
    }

    /// A peer that is up and has something for this member is asked again within [`NOT_YET`], or when the ticks come to it,
    /// and says so again.
    fn stands(&self, told: &Told, now: Instant) -> bool {
        told.ticks > 0 || now.saturating_duration_since(told.at) < self.wait().max(2 * NOT_YET)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::time::Duration;

    use kimmy_core::{Epoch, Hlc, Origin, VersionVector};

    use super::*;
    use crate::catchup::{Decision, MarksSeen, Reached};
    use crate::facts::{CatchUpReason, Facts};

    const WAIT: Duration = Duration::from_secs(120);

    fn node(n: u8) -> NodeId {
        NodeId::from_bytes([n; 16])
    }

    fn catch_up() -> (tempfile::TempDir, Arc<CatchUp>) {
        let dir = tempfile::tempdir().unwrap();
        let catch_up = CatchUp::open(dir.path(), WAIT);
        (dir, catch_up)
    }

    /// What `x` says of itself in its block.
    fn block(x: &CatchUp) -> Option<Arc<Facts>> {
        let standing = x.standing();
        Some(Arc::new(Facts {
            catching_up: standing.catching_up,
            catching_up_reason: standing.reason,
            in_place: Some(standing.in_place),
            ..Facts::default()
        }))
    }

    /// One tick of `x`, which reached `peer` and holds what `servable` says or not.
    fn tick(x: &CatchUp, peer: NodeId, servable: u64, holds: u64, now: Instant) -> Decision {
        let vector = |millis| {
            let mut vector = VersionVector::new();
            vector.insert(Origin::new(node(7), Epoch::ZERO), Hlc::new(millis, 0));
            vector
        };
        let (theirs, mine) = (vector(servable), vector(holds));
        let reached = [Reached {
            node: peer,
            servable: theirs.clone(),
            witnessed: theirs,
            facts: Some(Arc::new(Facts::default())),
        }];
        x.evaluate(&Tick {
            me: node(2),
            reached: &reached,
            mine_witnessed: &mine,
            mine_servable: &mine,
            snapshot_pending: false,
            stalled: &[],
            live: None,
            expected_members: None,
            now,
            since: x.marks_seen(),
        })
    }

    #[test]
    fn a_marked_member_sends_only_a_peer_that_is_marked() {
        use CatchUpReason::{Restored, SeededEmpty, Snapshot};
        for reason in [None, Some(Snapshot), Some(Restored), Some(SeededEmpty)] {
            let (_dir, x) = catch_up();
            if let Some(reason) = reason {
                x.mark(reason).unwrap();
            }
            for peer in [node(1), node(3)] {
                assert!(x.sends_in_place_of_entries(node(2), peer, true), "{reason:?}");
                assert_eq!(
                    x.sends_in_place_of_entries(node(2), peer, false),
                    reason.is_none(),
                    "{reason:?}"
                );
            }
        }
    }

    /// A member that was sent to a snapshot and is not marked knows that it lacks something: it does no owner work, and its
    /// block says so.
    #[test]
    fn a_member_that_leaves_a_snapshot_does_no_owner_work_and_says_so() {
        let t0 = Instant::now();
        let at = |secs| t0 + Duration::from_secs(secs);
        let leaves = |how: &str| {
            let (dir, x) = catch_up();
            assert!(!x.holds_owner_work() && !x.standing().catching_up, "premise");
            let contact = x.contact_begins(node(1));
            match how {
                "gives way" => {
                    assert!(x.sends_in_place_of_entries(node(2), node(3), false));
                    assert!(!x.sent_in_place_of_entries(node(1), t0).unwrap());
                }
                _ => x.answer_set_aside(node(1), t0),
            }
            drop(contact);
            assert!(x.holds_owner_work() && !x.is_set(), "{how}");
            let standing = x.standing();
            assert!(standing.catching_up && standing.reason.is_none(), "{how}: {standing:?}");
            assert!(!standing.in_place, "{how}: that is for one that is marked");
            (dir, x)
        };
        for how in ["gives way", "sets it aside"] {
            // Until it has the snapshot, or the peer has answered with entries.
            let (_dir, x) = leaves(how);
            x.has_what_was_left(node(9));
            assert!(x.lacks_what_was_left(t0), "another peer");
            x.has_what_was_left(node(1));
            assert!(!x.holds_owner_work(), "{how}");

            // Or it has all that the peer holds, from whomever.
            let (_dir, x) = leaves(how);
            tick(&x, node(1), 5, 4, t0);
            tick(&x, node(9), 5, 5, t0);
            assert!(x.lacks_what_was_left(t0), "{how}: it does not have it from that peer");
            assert_eq!(tick(&x, node(1), 5, 5, t0), Decision::NotSet);
            assert!(!x.holds_owner_work(), "{how}");

            // Or the peer has not said so for the wait. One that does is waited for.
            let (_dir, x) = leaves(how);
            x.answer_set_aside(node(1), at(100));
            tick(&x, node(1), 5, 4, at(210));
            tick(&x, node(1), 5, 4, at(219));
            assert!(x.lacks_what_was_left(at(219)), "{how}");
            assert!(!x.lacks_what_was_left(at(220)), "{how}");
        }
    }

    /// With a wait that is shorter than the time between two contacts, one that is told in each of them goes on lacking it.
    #[test]
    fn a_short_wait_does_not_end_before_the_peer_is_asked_again() {
        let dir = tempfile::tempdir().unwrap();
        let x = CatchUp::open(dir.path(), Duration::from_secs(5));
        let t0 = Instant::now();
        x.answer_set_aside(node(1), t0);
        for tick_of in 1..4 {
            tick(&x, node(3), 5, 4, t0 + Duration::from_secs(5 * tick_of));
        }
        assert!(x.lacks_what_was_left(t0 + NOT_YET + Duration::from_secs(5)));
    }

    /// Nor with a sync interval that is longer than the wait, in a cluster of which a tick reaches only a part.
    #[test]
    fn a_long_sync_interval_does_not_end_before_the_peer_is_asked_again() {
        for (members, ticks) in [(1u8, 2u64), (3, 2), (4, 4), (9, 6)] {
            let (_dir, x) = catch_up();
            let live: BTreeSet<NodeId> = (10..10 + members).map(node).collect();
            let t0 = Instant::now();
            x.answer_set_aside(node(1), t0);
            for n in 0..ticks {
                assert!(x.lacks_what_was_left(t0 + 10 * WAIT * n as u32), "{members}: {n}");
                let nothing = VersionVector::new();
                x.evaluate(&Tick {
                    me: node(2),
                    reached: &[],
                    mine_witnessed: &nothing,
                    mine_servable: &nothing,
                    snapshot_pending: false,
                    stalled: &[],
                    live: Some(&live),
                    expected_members: None,
                    now: t0 + 10 * WAIT * n as u32,
                    since: x.marks_seen(),
                });
            }
            assert!(!x.lacks_what_was_left(t0 + 10 * WAIT * ticks as u32), "{members}");
        }
    }

    /// The members ask in a ring, all at the same moment, again and again.
    #[test]
    fn members_that_give_way_to_each_other_do_not_do_so_for_ever() {
        let (_dirs, members): (Vec<_>, Vec<_>) =
            (1..=3u8).map(|n| (catch_up(), node(n))).map(|((dir, x), id)| (dir, (id, x))).unzip();
        let now = Instant::now();
        let mut rounds = 0;
        while !members.iter().any(|(_, m)| m.is_set()) {
            rounds += 1;
            assert!(rounds <= 2, "nobody is sent");
            let contacts: Vec<_> =
                (0..3).map(|i| members[i].1.contact_begins(members[(i + 1) % 3].0)).collect();
            let answers: Vec<_> = (0..3)
                .map(|i| {
                    let (me, x) = &members[(i + 1) % 3];
                    x.sends_in_place_of_entries(*me, members[i].0, false)
                })
                .collect();
            for (i, _) in answers.iter().enumerate().filter(|(_, sent)| **sent) {
                members[i].1.sent_in_place_of_entries(members[(i + 1) % 3].0, now).unwrap();
            }
            drop(contacts);
        }
        let marked: Vec<_> = members.iter().map(|(_, m)| m.is_set()).collect();
        assert_eq!(marked, [false, false, true], "the highest");
    }

    /// Once the peer a member gave way to has nothing more for it, it sends as before.
    #[test]
    fn giving_way_ends_with_a_contact_in_which_nobody_is_sent() {
        let (_dir, x) = catch_up();
        let sends = |x: &Arc<CatchUp>| x.sends_in_place_of_entries(node(2), node(1), false);
        let contact = x.contact_begins(node(3));
        assert!(sends(&x));
        assert!(!x.sent_in_place_of_entries(node(3), Instant::now()).unwrap());
        assert!(!sends(&x));
        drop(contact);
        assert!(sends(&x), "between its contacts it sends anyone");
        drop(x.contact_begins(node(1)));
        let contact = x.contact_begins(node(3));
        assert!(!sends(&x), "another peer had nothing for it");
        drop(contact);
        let _contact = x.contact_begins(node(3));
        assert!(sends(&x));
    }

    /// The note of having given way ends with the snapshot that the member is sent to at last.
    #[test]
    fn a_member_that_was_sent_sends_as_before() {
        let (_dir, x) = catch_up();
        let now = Instant::now();
        let sends_lower = || x.sends_in_place_of_entries(node(2), node(1), false);
        let contact = x.contact_begins(node(3));
        assert!(sends_lower());
        assert!(!x.sent_in_place_of_entries(node(3), now).unwrap(), "premise: it gives way");
        drop(contact);
        let contact = x.contact_begins(node(3));
        assert!(!sends_lower(), "premise: it waits to be sent");
        assert!(x.sent_in_place_of_entries(node(3), now).unwrap());
        drop(contact);
        x.clear("test");
        let _contact = x.contact_begins(node(4));
        assert!(sends_lower());
    }

    /// Where a member is with what it lacks.
    enum Doing {
        Nothing,
        /// It said whether it is marked, and waits for the peer's vectors.
        Asks(usize, UnderWay, bool, MarksSeen),
        /// It read those and what the peer says of itself, and waits for the peer's answer.
        Pulls(usize, UnderWay, bool, MarksSeen, VersionVector, Option<Arc<Facts>>),
        Sent(usize, UnderWay),
        Takes(usize, VersionVector),
    }

    struct Member {
        id: NodeId,
        catch_up: Arc<CatchUp>,
        _dir: tempfile::TempDir,
        holds: VersionVector,
        doing: Doing,
    }

    /// Every member begins with a write that no other can have but by a snapshot. One step of one member at a time, in any
    /// order: at every moment one is not marked, and it ends with all of them equal and none marked.
    #[test]
    fn in_any_order_one_member_is_not_catching_up_and_all_get_everything() {
        in_any_order(false);
    }

    /// The same where each member begins with a snapshot that another sent it to, as the end of the last one that was not
    /// marked can leave it: every mark is cleared, and nobody deletes a file.
    #[test]
    fn members_that_are_all_catching_up_end_by_themselves() {
        in_any_order(true);
    }

    fn in_any_order(all_marked: bool) {
        let origin = |n: usize| Origin::new(node(n as u8 + 1), Epoch::ZERO);
        let at = Hlc::new(5, 0);
        for seed in 0..240u64 {
            let n = 2 + (seed % 4) as usize;
            let mut random = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            let mut pick = |of: usize| {
                random ^= random << 13;
                random ^= random >> 7;
                random ^= random << 17;
                (random % of as u64) as usize
            };
            let mut members: Vec<Member> = (0..n)
                .map(|i| {
                    let (dir, catch_up) = catch_up();
                    let mut holds = VersionVector::new();
                    holds.insert(origin(i), at);
                    let id = origin(i).node;
                    Member { id, catch_up, _dir: dir, holds, doing: Doing::Nothing }
                })
                .collect();
            let now = Instant::now();
            let ids: BTreeSet<NodeId> = members.iter().map(|m| m.id).collect();
            if all_marked {
                for i in 0..n {
                    let p = (i + 1 + pick(n - 1)) % n;
                    assert!(
                        members[i].catch_up.sent_in_place_of_entries(members[p].id, now).unwrap()
                    );
                    members[i].doing = Doing::Takes(p, members[p].holds.clone());
                }
            }
            let mut steps = 0;
            while members.iter().any(|m| m.catch_up.is_set() || m.holds.iter().count() < n) {
                steps += 1;
                assert!(steps < 5_000, "seed {seed}: it does not end");
                let i = pick(n);
                let doing = std::mem::replace(&mut members[i].doing, Doing::Nothing);
                let me = &members[i];
                let next = match doing {
                    Doing::Nothing => {
                        let p = (i + 1 + pick(n - 1)) % n;
                        let (says, since) = (me.catch_up.is_set(), me.catch_up.marks_seen());
                        Doing::Asks(p, me.catch_up.contact_begins(members[p].id), says, since)
                    }
                    Doing::Asks(p, contact, says, since) => {
                        let peer = &members[p];
                        let theirs = peer.holds.clone();
                        Doing::Pulls(p, contact, says, since, theirs, block(&peer.catch_up))
                    }
                    Doing::Pulls(p, contact, says, since, theirs, facts) => {
                        let peer = &members[p];
                        if me.holds.covers(&peer.holds) {
                            drop(contact);
                            let reached = [Reached {
                                node: peer.id,
                                servable: theirs.clone(),
                                witnessed: theirs,
                                facts,
                            }];
                            me.catch_up.evaluate(&Tick {
                                me: me.id,
                                reached: &reached,
                                mine_witnessed: &me.holds,
                                mine_servable: &me.holds,
                                snapshot_pending: false,
                                stalled: &[],
                                live: Some(&ids),
                                expected_members: None,
                                now,
                                since,
                            });
                            Doing::Nothing
                        } else {
                            match peer.catch_up.sends_in_place_of_entries(peer.id, me.id, says) {
                                true => Doing::Sent(p, contact),
                                false => Doing::Nothing,
                            }
                        }
                    }
                    Doing::Sent(p, contact) => {
                        let peer = &members[p];
                        let takes = me.catch_up.sent_in_place_of_entries(peer.id, now).unwrap();
                        drop(contact);
                        match takes {
                            true => Doing::Takes(p, peer.holds.clone()),
                            false => Doing::Nothing,
                        }
                    }
                    Doing::Takes(p, brought) => {
                        for (origin, hlc) in brought.iter() {
                            members[i].holds.insert(origin, hlc);
                        }
                        members[i].catch_up.has_what_was_left(members[p].id);
                        Doing::Nothing
                    }
                };
                members[i].doing = next;
                assert!(
                    all_marked || members.iter().any(|m| !m.catch_up.is_set()),
                    "seed {seed}, step {steps}: every member is catching up"
                );
            }
        }
    }
}
