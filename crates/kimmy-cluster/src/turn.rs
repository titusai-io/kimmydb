//! Which member may send which other to a snapshot of the whole database (ADR-311).
//!
//! A member that takes one is catching up until it has it ([`crate::catchup`]): it answers no client. Two members that
//! each lack what the other can give only by a snapshot could send each other at the same moment, and then no member
//! answers. So:
//!
//! 1. A member that is catching up sends only a peer that is catching up as well. One that is not is the peer it needs.
//!    For history alone, one that cannot count on that peer (it was restored, began empty, or serves as `unknown`) sends
//!    every peer.
//! 2. A member that sent a peer during a contact of its own does not act on being sent in that contact. It asks again.
//! 3. A member that is not catching up leaves the snapshot of a peer that is for a later contact, for twice the wait at
//!    most. It does no owner work meanwhile, since it knows that it lacks something.
//!
//! **While nobody goes the ways that 1 and 3 leave open, at least one member is not catching up.** Suppose that all are,
//! and go from each to the one that sent it. X sent P when X was not catching up (1). So X was marked later, and in a
//! contact that began later (2), and what marked X was answered in that contact. So each answer on this way is later than
//! the one before it, and a way through finitely many members comes back to where it began.
//!
//! **Where they do, or the last one that is not is stopped, all can be marked, and that ends too.** They all send each
//! other then, so each gets what the others hold, and one that was not catching up when it was sent clears by its own
//! standing ([`CatchUp::evaluate`]). It is the peer that the others clear by.
//!
//! **Every member gets what the others hold.** Each answer that is acted on brings a member something it lacked, so
//! there are finitely many. Between them members could go on giving way to each other, so one that gave way sends no
//! member with a lower id during its contacts until it has been sent. The highest of such members is then sent next.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use kimmy_core::NodeId;
use parking_lot::Mutex;

use crate::catchup::CatchUp;
use crate::facts::CatchUpReason;
use crate::health::NOT_YET;

/// What a peer lacks that this member can give it only by a snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Lacks {
    /// An entry that no frame holds.
    AnEntryTooLarge,
    /// Entries that retention has removed here, or that this member never held as entries.
    History,
}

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
    /// The peers that sent this member to a snapshot while they were catching up themselves: when they first did, and last.
    put_off: BTreeMap<NodeId, (Instant, Instant)>,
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

    /// Whether this member, `me`, sends `peer` to a snapshot for what it lacks. `catching_up` is what the peer said of
    /// itself in the contact it asks in.
    pub(crate) fn sends_to_a_snapshot(
        &self,
        me: NodeId,
        peer: NodeId,
        catching_up: bool,
        lacks: Lacks,
        now: Instant,
    ) -> bool {
        if catching_up {
            return true;
        }
        let mut turn = self.turn.0.lock();
        if self.is_set() {
            // For history, only while this member's own pull goes on: that ends, or the member serves as `unknown`.
            return lacks == Lacks::History
                && (self.reason() != Some(CatchUpReason::Snapshot) || self.unknown(now));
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

    /// The peer of this member's contact sent it to a snapshot, and the answer waits for the tick's other contacts (ADR-224).
    /// It was sent all the same: what it knows of having given way to that peer stands.
    pub(crate) fn answer_set_aside(&self) {
        if let Some(contact) = &mut self.turn.0.lock().contact {
            contact.sent = true;
        }
    }

    /// `peer` sent this member to a snapshot: mark it and say so, or leave the snapshot for a later contact.
    /// `catching_up` is whether the peer said that it is catching up itself, for whatever reason.
    ///
    /// One that is not catching up puts such a peer off for twice [`Self::wait`] at most, in case that peer cannot end.
    /// Twice, so that the peers' hold for members that are away, a wait from their first contact, is over before.
    pub(crate) fn sent_to_a_snapshot(
        &self,
        peer: NodeId,
        catching_up: bool,
        now: Instant,
    ) -> std::io::Result<bool> {
        let mut turn = self.turn.0.lock();
        let turn = &mut *turn;
        if !self.is_set() {
            let sends = turn.contact.as_mut().is_some_and(|contact| {
                contact.sent = true;
                contact.sends
            });
            if sends {
                turn.gave_way_to = Some(peer);
                self.note_a_snapshot_left(Some(now));
                return Ok(false);
            }
            if catching_up {
                let (first, last) = turn.put_off.entry(peer).or_insert((now, now));
                // Not told for longer than the longest time between two contacts: this is another time.
                if now.saturating_duration_since(*last) > self.wait().max(2 * NOT_YET) {
                    *first = now;
                }
                *last = now;
                if now.saturating_duration_since(*first) < 2 * self.wait() {
                    self.note_a_snapshot_left(Some(now));
                    return Ok(false);
                }
            }
        }
        turn.gave_way_to = None;
        turn.put_off.remove(&peer);
        self.pull_begins(peer, now)?;
        self.note_a_snapshot_left(None);
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::time::Duration;

    use kimmy_core::{Epoch, Hlc, Origin, VersionVector};

    use super::*;
    use crate::catchup::{MarksSeen, Reached, Tick};
    use crate::facts::Facts;

    const WAIT: Duration = Duration::from_secs(120);

    fn node(n: u8) -> NodeId {
        NodeId::from_bytes([n; 16])
    }

    fn catch_up() -> (tempfile::TempDir, Arc<CatchUp>) {
        let dir = tempfile::tempdir().unwrap();
        let catch_up = CatchUp::open(dir.path(), WAIT);
        (dir, catch_up)
    }

    #[test]
    fn a_member_that_catches_up_sends_only_a_peer_that_does() {
        use CatchUpReason::{Restored, SeededEmpty, Snapshot};
        let t0 = Instant::now();
        let late = t0 + WAIT + Duration::from_secs(1);
        for (reason, now, history) in [
            (None, t0, true),
            (Some(Snapshot), t0, false),
            // No peer that is not catching up was reached for the wait.
            (Some(Snapshot), late, true),
            (Some(Restored), t0, true),
            (Some(SeededEmpty), t0, true),
        ] {
            let (_dir, x) = catch_up();
            x.first_tick(t0);
            if let Some(reason) = reason {
                x.mark_at(reason, t0).unwrap();
            }
            for peer in [node(1), node(3)] {
                let sends = |of, lacks| x.sends_to_a_snapshot(node(2), peer, of, lacks, now);
                for lacks in [Lacks::AnEntryTooLarge, Lacks::History] {
                    assert!(sends(true, lacks), "{reason:?}: one that catches up, for {lacks:?}");
                }
                assert_eq!(sends(false, Lacks::AnEntryTooLarge), reason.is_none(), "{reason:?}");
                assert_eq!(sends(false, Lacks::History), history, "{reason:?}");
            }
        }
    }

    #[test]
    fn a_member_puts_off_a_peer_that_is_catching_up_for_twice_the_wait() {
        let (_dir, x) = catch_up();
        let t0 = Instant::now();
        let secs = |n| t0 + Duration::from_secs(n);
        let sent = |catching_up, at| x.sent_to_a_snapshot(node(1), catching_up, secs(at)).unwrap();
        assert!(!sent(true, 0) && !x.is_set());
        assert!(!sent(true, 119));
        // Longer than the wait that the peer's hold for members that are away can take.
        assert!(!sent(true, 239));
        // An hour later it is another time.
        assert!(!sent(true, 3_600));
        assert!(!sent(true, 3_700));
        assert!(!sent(true, 3_820));
        assert!(sent(true, 3_840) && x.is_set(), "the peer has not ended in twice the wait");
        assert!(sent(true, 3_841), "and one that is marked puts nobody off");

        let (_dir, x) = catch_up();
        assert!(!x.sent_to_a_snapshot(node(1), true, t0).unwrap());
        assert!(x.sent_to_a_snapshot(node(1), false, t0).unwrap() && x.is_set());
    }

    /// With a wait that is shorter than the time between two contacts, one that is told in each of them gives in as well.
    #[test]
    fn a_short_wait_does_not_put_a_peer_off_for_ever() {
        let dir = tempfile::tempdir().unwrap();
        let x = CatchUp::open(dir.path(), Duration::from_secs(5));
        let t0 = Instant::now();
        let sent = |at| x.sent_to_a_snapshot(node(1), true, t0 + at).unwrap();
        assert!(!sent(Duration::ZERO));
        assert!(sent(NOT_YET + Duration::from_secs(5)));
    }

    /// A member that was sent to a snapshot and is not marked yet knows that it lacks something: it does no owner work, until
    /// it has not been sent for the wait.
    #[test]
    fn a_member_that_leaves_a_snapshot_does_no_owner_work() {
        let wait = Duration::from_millis(300);
        let one = || {
            let dir = tempfile::tempdir().unwrap();
            let x = CatchUp::open(dir.path(), wait);
            assert!(!x.holds_owner_work(), "premise");
            (dir, x)
        };
        let (_dir, x) = one();
        assert!(!x.sent_to_a_snapshot(node(1), true, Instant::now()).unwrap());
        assert!(x.holds_owner_work() && !x.is_set(), "the peer is catching up");
        std::thread::sleep(2 * wait);
        assert!(!x.holds_owner_work(), "it is not sent any more");

        let (_dir, x) = one();
        let _contact = x.contact_begins(node(1));
        assert!(x.sends_to_a_snapshot(node(2), node(3), false, Lacks::History, Instant::now()));
        assert!(!x.sent_to_a_snapshot(node(1), false, Instant::now()).unwrap());
        assert!(x.holds_owner_work() && !x.is_set(), "it had just sent another");

        // Once it takes one, its marker says so, and nothing is left when that is cleared.
        let (_dir, x) = one();
        assert!(!x.sent_to_a_snapshot(node(1), true, Instant::now()).unwrap());
        assert!(x.sent_to_a_snapshot(node(1), false, Instant::now()).unwrap() && x.is_set());
        x.clear("test");
        assert!(!x.holds_owner_work());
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
                    x.sends_to_a_snapshot(*me, members[i].0, false, Lacks::History, now)
                })
                .collect();
            for (i, _) in answers.iter().enumerate().filter(|(_, sent)| **sent) {
                members[i].1.sent_to_a_snapshot(members[(i + 1) % 3].0, false, now).unwrap();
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
        let now = Instant::now();
        let sends = |x: &Arc<CatchUp>| {
            x.sends_to_a_snapshot(node(2), node(1), false, Lacks::AnEntryTooLarge, now)
        };
        let contact = x.contact_begins(node(3));
        assert!(sends(&x));
        assert!(!x.sent_to_a_snapshot(node(3), false, now).unwrap());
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
        let sends_lower =
            || x.sends_to_a_snapshot(node(2), node(1), false, Lacks::AnEntryTooLarge, now);
        let contact = x.contact_begins(node(3));
        assert!(sends_lower());
        assert!(!x.sent_to_a_snapshot(node(3), false, now).unwrap(), "premise: it gives way");
        drop(contact);
        let contact = x.contact_begins(node(3));
        assert!(!sends_lower(), "premise: it waits to be sent");
        assert!(x.sent_to_a_snapshot(node(3), false, now).unwrap());
        drop(contact);
        x.clear("test");
        let _contact = x.contact_begins(node(4));
        assert!(sends_lower());
    }

    /// Where a member is with what it lacks.
    enum Doing {
        Nothing,
        /// It said whether it is catching up, and waits for the peer's vectors.
        Asks(usize, UnderWay, bool, MarksSeen),
        /// It read those, and whether the peer is catching up, and waits for the peer's answer.
        Pulls(usize, UnderWay, bool, MarksSeen, VersionVector, bool),
        Sent(usize, UnderWay, bool),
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
    /// order: at every moment one is not catching up, and it ends with all of them equal and none marked.
    #[test]
    fn in_any_order_one_member_is_not_catching_up_and_all_get_everything() {
        in_any_order(false);
    }

    /// The same where each member begins with a snapshot that another sent it to, as members of 0.75.0 among them, or the
    /// end of the last one that was not catching up, can leave it: every mark is cleared, and nobody deletes a file.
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
                    members[i].catch_up.pull_begins(members[p].id, now).unwrap();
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
                        Doing::Pulls(p, contact, says, since, theirs, peer.catch_up.is_set())
                    }
                    Doing::Pulls(p, contact, says, since, theirs, catching_up) => {
                        let peer = &members[p];
                        if me.holds.covers(&peer.holds) {
                            drop(contact);
                            let facts = Facts { catching_up, ..Facts::default() };
                            let reached = [Reached {
                                node: peer.id,
                                servable: theirs.clone(),
                                witnessed: theirs,
                                facts: Some(Arc::new(facts)),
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
                            let lacks = match me.holds.covers(&{
                                let mut own = VersionVector::new();
                                own.insert(origin(p), at);
                                own
                            }) {
                                true => Lacks::History,
                                false => Lacks::AnEntryTooLarge,
                            };
                            let x = &peer.catch_up;
                            match x.sends_to_a_snapshot(peer.id, me.id, says, lacks, now) {
                                true => Doing::Sent(p, contact, catching_up),
                                false => Doing::Nothing,
                            }
                        }
                    }
                    Doing::Sent(p, contact, catching_up) => {
                        let peer = &members[p];
                        let takes =
                            me.catch_up.sent_to_a_snapshot(peer.id, catching_up, now).unwrap();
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
                        members[i].catch_up.pull_ended(members[p].id);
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
