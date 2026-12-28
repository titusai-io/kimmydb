//! Which member may send which other to a snapshot of the whole database (ADR-311).
//!
//! A member that takes one is catching up until it has it ([`crate::catchup`]): it answers no client, and its marker
//! clears only by a peer that is not catching up. Two members that each lack what the other can give only by a snapshot
//! could send each other at the same moment. Then no member answers, and no marker ever clears. So:
//!
//! 1. A member that is catching up sends only a peer that is catching up as well. One that is not is the peer it needs.
//! 2. A member that sent a peer during a contact of its own does not act on being sent in that contact. It asks again.
//!
//! **At least one member is therefore not catching up.** Suppose that all are, and go from each to the one that sent it.
//! X sent P when X was not catching up (1). So X was marked later, and in a contact that began later (2), and what marked
//! X was answered in that contact. So each answer on this way is later than the one before it, and a way through finitely
//! many members comes back to where it began.
//!
//! **And every member gets what the others hold.** Each answer that is acted on brings a member something it lacked, so
//! there are finitely many. Between them members could go on giving way to each other, so one that gave way sends no
//! member with a lower id during its contacts until it has been sent. The highest of such members is then sent next.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use kimmy_core::NodeId;
use parking_lot::Mutex;

use crate::catchup::CatchUp;
use crate::facts::CatchUpReason;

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

    /// `peer` sent this member to a snapshot: mark it and say so, or leave the snapshot for a later contact.
    /// `catching_up` is whether the peer said that it is taking one itself.
    ///
    /// One that is not catching up puts such a peer off for [`Self::wait`] at most, in case that peer cannot end.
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
                return Ok(false);
            }
            if catching_up {
                let (first, last) = turn.put_off.entry(peer).or_insert((now, now));
                if now.saturating_duration_since(*last) > self.wait() {
                    *first = now;
                }
                *last = now;
                if now.saturating_duration_since(*first) < self.wait() {
                    return Ok(false);
                }
            }
        }
        turn.gave_way_to = None;
        turn.put_off.remove(&peer);
        self.pull_begins(now)?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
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
    fn a_member_puts_off_a_peer_that_is_catching_up_for_the_wait() {
        let (_dir, x) = catch_up();
        let t0 = Instant::now();
        let secs = |n| t0 + Duration::from_secs(n);
        let sent = |catching_up, at| x.sent_to_a_snapshot(node(1), catching_up, secs(at)).unwrap();
        assert!(!sent(true, 0) && !x.is_set());
        assert!(!sent(true, 119));
        // An hour later it is another time.
        assert!(!sent(true, 3_600));
        assert!(!sent(true, 3_700));
        assert!(sent(true, 3_720) && x.is_set(), "the peer has not ended in the wait");
        assert!(sent(true, 3_721), "and one that is marked puts nobody off");

        let (_dir, x) = catch_up();
        assert!(!x.sent_to_a_snapshot(node(1), true, t0).unwrap());
        assert!(x.sent_to_a_snapshot(node(1), false, t0).unwrap() && x.is_set());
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

    /// Where a member is with what it lacks.
    enum Doing {
        Nothing,
        /// It said whether it is catching up, and waits for the peer's vectors.
        Asks(usize, UnderWay, bool, MarksSeen),
        /// It read those, and whether the peer is catching up, and waits for the peer's answer.
        Pulls(usize, UnderWay, bool, MarksSeen, VersionVector, bool),
        Sent(usize, UnderWay, bool),
        Takes(VersionVector),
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
                                live: None,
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
                            true => Doing::Takes(peer.holds.clone()),
                            false => Doing::Nothing,
                        }
                    }
                    Doing::Takes(brought) => {
                        for (origin, hlc) in brought.iter() {
                            members[i].holds.insert(origin, hlc);
                        }
                        Doing::Nothing
                    }
                };
                members[i].doing = next;
                assert!(
                    members.iter().any(|m| !m.catch_up.is_set()),
                    "seed {seed}, step {steps}: every member is catching up"
                );
            }
        }
    }
}
