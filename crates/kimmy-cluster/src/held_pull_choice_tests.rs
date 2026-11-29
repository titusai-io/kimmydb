//! The choice of a tick's contact for a held whole pull, driven as a function: the order of the turns
//! ([`PeerStalls::pull_turns`]), what counts for it ([`PeerStalls::round_ended`]) and the contacts chosen
//! ([`choose_contacts`]). The loop's own rows are in `held_pull_turn_tests`.

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use kimmy_core::NodeId;
use kimmy_storage::{Engine, SyncOutcome};

use crate::Members;
use crate::health::PeerHealth;
use crate::peers::{TickContacts, choose_contacts};
use crate::protocol::ProtocolError;
use crate::transport::{PeerStalls, PullTurn};

const FANOUT: usize = 3;
const BASE: Duration = Duration::from_secs(5);

/// The address of position `at`: a higher position is a higher address.
fn at(at: u16) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 7_000 + at))
}

/// Node `n`: a higher number is a higher id.
fn node(n: u8) -> NodeId {
    NodeId::from_bytes([n; 16])
}

fn set(of: &[u16]) -> BTreeSet<SocketAddr> {
    of.iter().map(|&p| at(p)).collect()
}

/// A held pull of node `n`, last reached at `dialled`.
fn turn(n: u8, dialled: Option<u16>) -> PullTurn {
    PullTurn { node: node(n), dialled: dialled.map(at), held: true }
}

/// [`PeerStalls`] with the hold's clock held, and a step to move it on: every stamp is distinct.
struct Clocked {
    stalls: PeerStalls,
    now: Instant,
}

impl Clocked {
    fn new() -> Clocked {
        let now = Instant::now();
        let mut stalls = PeerStalls::new();
        stalls.set_hold_clock_for_test(Some(now));
        Clocked { stalls, now }
    }

    fn tick(&mut self) {
        self.now += Duration::from_secs(1);
        self.stalls.set_hold_clock_for_test(Some(self.now));
    }

    fn hold(&mut self, n: u8) {
        self.stalls.hold_a_pull_for_test(node(n), None);
    }

    /// A round dialled at `dialled` that reached `reached` ends as `pulled`, a second after the last stamp.
    fn round(
        &mut self,
        dialled: u16,
        reached: Option<u8>,
        asked: bool,
        members: Option<&Members>,
        pulled: Result<SyncOutcome, ProtocolError>,
    ) {
        self.tick();
        self.stalls.note_a_round_for_test(reached.map(node), asked);
        self.stalls.round_ended(at(dialled), members, &pulled);
    }

    fn order(&self) -> Vec<NodeId> {
        self.stalls.pull_turns(None).iter().map(|t| t.node).collect()
    }

    fn stamp(&self, n: u8) -> Option<Instant> {
        self.stalls.turn_record_for_test(node(n)).0
    }
}

fn answered() -> Result<SyncOutcome, ProtocolError> {
    Ok(SyncOutcome::default())
}

fn refused_dial() -> Result<SyncOutcome, ProtocolError> {
    Err(ProtocolError::Io(std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "refused")))
}

// -- The order of the turns, and what counts for it -----------------------------------------------------------------

#[test]
fn the_turns_go_to_a_pull_with_no_round_first_then_to_the_oldest_round_then_by_node_id() {
    let mut c = Clocked::new();
    for n in [4, 1, 3, 2] {
        c.hold(n);
    }
    assert_eq!(c.order(), [node(1), node(2), node(3), node(4)], "none has had a round: by id");
    c.round(1, Some(1), true, None, answered());
    assert_eq!(c.order(), [node(2), node(3), node(4), node(1)], "ahead of age, no round at all");
    c.round(4, Some(4), true, None, answered());
    c.round(2, Some(2), true, None, answered());
    c.round(3, Some(3), true, None, answered());
    assert_eq!(
        c.order(),
        [node(1), node(4), node(2), node(3)],
        "the oldest round first, not the id"
    );
}

#[test]
fn a_complete_pull_and_a_repairs_pull_of_one_collection_have_no_turn() {
    let mut c = Clocked::new();
    c.hold(1);
    c.stalls
        .hold_a_pull_for_test(node(2), Some(kimmy_core::CollectionId::derive("shop", "orders")));
    // a whole pull that has taken its last page
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    let from = tempfile::tempdir().unwrap();
    let sender = Engine::open(&from.path().join("kimmy.redb")).unwrap();
    let page = sender.snapshot_page(None, None).unwrap();
    let progress = c.stalls.hold_a_pull_for_test(node(3), None);
    engine.apply_snapshot_page(sender.node_id(), progress, &page).unwrap();
    assert!(progress.is_complete(), "premise: the pull of node 3 is complete");
    assert_eq!(c.order(), [node(1)]);
}

#[test]
fn a_pull_the_judge_does_not_hold_is_walked_and_marked_not_held() {
    let mut c = Clocked::new();
    c.hold(1);
    c.hold(2);
    let listed = BTreeSet::from([node(2)]);
    let turns = c.stalls.pull_turns(Some(&listed));
    let held: Vec<(NodeId, bool)> = turns.iter().map(|t| (t.node, t.held)).collect();
    assert_eq!(held, [(node(1), false), (node(2), true)]);
}

/// Two held pulls, the first's round older than the second's.
fn two_with_the_first_older() -> Clocked {
    let mut c = Clocked::new();
    c.hold(1);
    c.hold(2);
    c.round(1, Some(1), true, None, answered());
    c.round(2, Some(2), true, None, answered());
    assert_eq!(c.order(), [node(1), node(2)], "premise: the first's turn");
    assert_ne!(c.stamp(1), c.stamp(2), "premise: two stamps");
    c
}

#[test]
fn the_turn_counts_a_round_that_asked_for_no_page_and_so_counts_for_nothing_else() {
    let mut c = two_with_the_first_older();
    c.round(1, Some(1), false, None, answered());
    assert_eq!(c.order(), [node(2), node(1)], "the order flips");
}

#[test]
fn the_turn_counts_a_refused_dial_of_a_listed_peer_that_reached_nobody() {
    let mut c = two_with_the_first_older();
    let members = Members::default();
    // listed at an address no round of its has reached it at
    members.insert_for_test(at(11), node(1));
    c.round(11, None, false, Some(&members), refused_dial());
    assert_eq!(c.order(), [node(2), node(1)], "the order flips");
    let kept = c.stalls.pull_turns(None).iter().find(|t| t.node == node(1)).and_then(|t| t.dialled);
    assert_eq!(kept, Some(at(1)), "a refused dial does not rewrite the kept address");
}

#[test]
fn with_no_member_list_the_turn_counts_a_refused_dial_by_the_address_last_reached_at() {
    let mut c = two_with_the_first_older();
    c.round(1, None, false, None, refused_dial());
    assert_eq!(c.order(), [node(2), node(1)], "the order flips");
}

// -- The contacts of a tick -----------------------------------------------------------------------------------------

fn choose(
    peers: &BTreeSet<SocketAddr>,
    carried: &BTreeSet<SocketAddr>,
    turns: &[PullTurn],
    listed: &[(u16, u8)],
    health: &mut PeerHealth,
    now: Instant,
) -> TickContacts {
    let listed: Vec<(SocketAddr, NodeId)> = listed.iter().map(|&(p, n)| (at(p), node(n))).collect();
    choose_contacts(peers, carried, turns, &listed, health, now)
}

/// **The rotation is today's.** Over every starting cursor, what the rotation hands out each tick is what it hands out
/// with no pull held, but for the pull's own peer.
#[test]
fn the_rotation_hands_every_other_peer_what_it_hands_with_no_pull_held() {
    struct Case {
        peers: u16,
        carried: &'static [u16],
        held: &'static [u16],
        cursors: u16,
    }
    const TICKS: usize = 24;
    // Positions are in address order, and a position's node id is in the same order.
    let cases = [
        Case { peers: 5, carried: &[0, 1], held: &[2, 4], cursors: 8 },
        Case { peers: 7, carried: &[], held: &[1, 2, 6], cursors: 10 },
    ];
    for case in cases {
        let peers: BTreeSet<SocketAddr> = (0..case.peers).map(at).collect();
        let carried = set(case.carried);
        let listed: Vec<(u16, u8)> = (0..case.peers).map(|p| (p, p as u8)).collect();
        for cursor in 0..case.cursors {
            let at_cursor = || {
                let mut health = PeerHealth::new(FANOUT, BASE);
                let many: BTreeSet<SocketAddr> = (100..100 + case.peers.max(11)).map(at).collect();
                for _ in 0..cursor {
                    health.select_excluding(&many, &BTreeSet::new(), Instant::now(), FANOUT - 1);
                }
                health
            };
            let (mut control, mut with_pulls) = (at_cursor(), at_cursor());
            let mut c = Clocked::new();
            for &p in case.held {
                c.hold(p as u8);
            }
            let mut first_difference = None;
            let mut ticks_of_the_fourth = Vec::new();
            for tick in 0..TICKS {
                let now = Instant::now();
                let today = choose(&peers, &carried, &[], &listed, &mut control, now);
                let turns = c.stalls.pull_turns(None);
                let got = choose(&peers, &carried, &turns, &listed, &mut with_pulls, now);
                let wanted: Vec<SocketAddr> =
                    today.queue.iter().copied().filter(|p| Some(*p) != got.pull).collect();
                if got.queue != wanted && first_difference.is_none() {
                    first_difference = Some((tick, got.queue.clone(), wanted));
                }
                let contacts: Vec<SocketAddr> = got.queue.iter().copied().chain(got.pull).collect();
                if contacts.contains(&at(3)) {
                    ticks_of_the_fourth.push(tick);
                }
                // every contact of the tick has its round, in the order the loop would run them
                for contact in contacts {
                    let p = contact.port() - 7_000;
                    if case.held.contains(&p) {
                        c.round(p, Some(p as u8), true, None, answered());
                    }
                }
            }
            assert!(
                first_difference.is_none(),
                "{} peers, cursor {cursor}: first differing tick (its queue, the queue wanted): {first_difference:?}; \
                 the peer at position 3 was contacted in ticks {ticks_of_the_fourth:?}",
                case.peers
            );
        }
    }
}

/// Three carried peers: the rotation hands out nobody, so a pull's contact is one ADDED.
const THREE: &[u16] = &[0, 1, 2];

#[test]
fn an_added_contact_takes_the_kept_address_where_it_can_be_dialled_and_else_the_lowest_that_can() {
    let carried = set(THREE);
    let two = [(5, 9), (6, 9)];
    let peers = set(&[0, 1, 2, 5, 6]);
    let now = Instant::now();
    let pull =
        |peers: &BTreeSet<SocketAddr>, kept: u16, listed: &[(u16, u8)], health: &mut PeerHealth| {
            let chosen = choose(peers, &carried, &[turn(9, Some(kept))], listed, health, now);
            assert_eq!(chosen.queue, carried.iter().copied().collect::<Vec<_>>(), "premise: added");
            assert_eq!(chosen.added, chosen.pull.is_some(), "and said to be");
            (chosen.pull, chosen.missed)
        };
    // (a) the kept one can be dialled and is not the lowest
    let mut health = PeerHealth::new(FANOUT, BASE);
    assert!(health.ready(at(6), now), "premise: not backing off");
    assert_eq!(pull(&peers, 6, &two, &mut health), (Some(at(6)), vec![]), "(a)");
    // (b) the kept one is no longer listed
    assert_eq!(pull(&peers, 4, &two, &mut health), (Some(at(5)), vec![]), "(b)");
    // (c) the lowest cannot be dialled: backing off, then not among the tick's peers
    health.failed(at(5), now);
    assert_eq!(pull(&peers, 4, &two, &mut health), (Some(at(6)), vec![]), "(c) backing off");
    let without = set(&[0, 1, 2, 6]);
    let mut health = PeerHealth::new(FANOUT, BASE);
    assert_eq!(pull(&without, 4, &two, &mut health), (Some(at(6)), vec![]), "(c) not a peer");
    // (d) the kept one is listed and backing off from its own refused dial, the other ready
    health.failed(at(6), now);
    assert_eq!(pull(&peers, 6, &two, &mut health), (Some(at(5)), vec![]), "(d)");
}

#[test]
fn a_loaded_pulls_kept_address_gives_way_to_the_one_its_node_is_listed_at() {
    let carried = set(THREE);
    let mut health = PeerHealth::new(FANOUT, BASE);
    // the kept address, still a peer of the tick, is no longer listed for the node
    let chosen = choose(
        &set(&[0, 1, 2, 4, 5]),
        &carried,
        &[turn(9, Some(4))],
        &[(5, 9)],
        &mut health,
        Instant::now(),
    );
    assert_eq!(chosen.pull, Some(at(5)));
}

#[test]
fn a_pick_of_the_pulls_node_is_its_contact_and_none_is_added() {
    // Two carried and one slot: the rotation picks the lowest ready peer from a fresh cursor.
    let carried = set(&[0, 1]);
    let peers = set(&[0, 1, 5, 6]);
    let two = [(5, 9), (6, 9)];
    let now = Instant::now();
    let control = choose(&peers, &carried, &[], &two, &mut PeerHealth::new(FANOUT, BASE), now);
    assert_eq!(
        control.queue,
        [at(0), at(1), at(5)],
        "premise: the rotation picks the lower address"
    );
    let chosen = choose(
        &peers,
        &carried,
        &[turn(9, Some(6))],
        &two,
        &mut PeerHealth::new(FANOUT, BASE),
        now,
    );
    assert_eq!(chosen.pull, Some(at(5)), "the pick, though an added contact would take the other");
    assert_eq!(chosen.queue, [at(0), at(1)], "and no second contact, nor a refilled slot");
    assert!(!chosen.added, "a pick, not an added contact");
}

#[test]
fn a_node_carried_at_any_of_its_addresses_has_its_contact() {
    let two = [(5, 9), (6, 9)];
    // carried at the address an added contact would not take
    let carried = set(&[0, 5]);
    let chosen = choose(
        &set(&[0, 3, 5, 6]),
        &carried,
        &[turn(9, Some(6))],
        &two,
        &mut PeerHealth::new(FANOUT, BASE),
        Instant::now(),
    );
    assert_eq!((chosen.pull, chosen.missed), (None, vec![]));
}

#[test]
fn where_the_rotation_picks_both_addresses_one_is_the_pulls_and_the_other_stays_ordinary() {
    let carried = set(&[0]);
    let peers = set(&[0, 5, 6]);
    let two = [(5, 9), (6, 9)];
    let now = Instant::now();
    let control = choose(&peers, &carried, &[], &two, &mut PeerHealth::new(FANOUT, BASE), now);
    assert_eq!(control.queue, [at(0), at(5), at(6)], "premise: both picked");
    let chosen = choose(
        &peers,
        &carried,
        &[turn(9, Some(6))],
        &two,
        &mut PeerHealth::new(FANOUT, BASE),
        now,
    );
    assert_eq!(chosen.pull, Some(at(6)), "the one an added contact would take");
    assert_eq!(chosen.queue, [at(0), at(5)]);
}

#[test]
fn with_no_member_list_the_nodes_one_address_is_the_one_kept() {
    let now = Instant::now();
    // carried at the kept address: nothing added
    let carried = set(&[0, 1, 4]);
    let chosen = choose(
        &set(&[0, 1, 4]),
        &carried,
        &[turn(9, Some(4))],
        &[],
        &mut PeerHealth::new(FANOUT, BASE),
        now,
    );
    assert_eq!((chosen.pull, chosen.missed), (None, vec![]), "carried");
    // nothing carried there: it is contacted once, at the kept address
    let carried = set(THREE);
    let chosen = choose(
        &set(&[0, 1, 2, 4]),
        &carried,
        &[turn(9, Some(4))],
        &[],
        &mut PeerHealth::new(FANOUT, BASE),
        now,
    );
    assert_eq!(chosen.pull, Some(at(4)), "added");
    assert!(!chosen.queue.contains(&at(4)));
}

#[test]
fn a_turn_that_can_be_given_no_contact_is_missed_and_the_one_behind_it_waits() {
    let carried = set(THREE);
    let peers = set(&[0, 1, 2, 4, 5, 6]);
    let listed = [(4, 1), (5, 2), (6, 3)];
    let now = Instant::now();
    let turns = [turn(1, Some(4)), turn(2, Some(5)), turn(3, Some(6))];
    // none filtered: the first has the contact, and neither of those behind it is recorded
    let mut health = PeerHealth::new(FANOUT, BASE);
    let chosen = choose(&peers, &carried, &turns, &listed, &mut health, now);
    assert_eq!((chosen.pull, chosen.missed), (Some(at(4)), vec![]), "waiting is not missing");
    // the first's node is carried: it has its contact, and no record
    let with_the_first = set(&[0, 1, 4]);
    let chosen = choose(&peers, &with_the_first, &turns, &listed, &mut health, now);
    assert_eq!((chosen.pull, chosen.missed), (Some(at(5)), vec![]), "carried");
    // one not held is walked and recorded
    let mut unheld = turns;
    unheld[0].held = false;
    let chosen = choose(&peers, &carried, &unheld, &listed, &mut health, now);
    assert_eq!((chosen.pull, chosen.missed), (Some(at(5)), vec![node(1)]), "not held");
}

/// A missed turn is not spent: when its peer can be dialled again the pull has the very next turn, ahead of one that
/// waited while it missed. Three pulls: with two, a stamp wrongly written at the miss would still be the older.
#[test]
fn a_missed_turn_keeps_its_place() {
    let carried = set(THREE);
    let peers = set(&[0, 1, 2, 4, 5, 6]);
    let listed = [(4, 1), (5, 2), (6, 3)];
    let mut c = Clocked::new();
    for n in [1, 2, 3] {
        c.hold(n);
    }
    for (dialled, n) in [(4, 1), (5, 2), (6, 3)] {
        c.round(dialled, Some(n), true, None, answered());
    }
    let mut health = PeerHealth::new(FANOUT, BASE);
    let began = Instant::now();
    health.failed(at(4), began);
    c.tick();
    let chosen = choose(&peers, &carried, &c.stalls.pull_turns(None), &listed, &mut health, began);
    assert_eq!((chosen.pull, chosen.missed.clone()), (Some(at(5)), vec![node(1)]));
    let round_before = c.stamp(1);
    for missed in chosen.missed {
        c.stalls.turn_missed(missed);
    }
    assert_eq!(c.stamp(1), round_before, "the miss leaves the pull's round stamp unchanged");
    assert_eq!(
        c.stalls.turn_record_for_test(node(1)).1,
        Some(c.now),
        "written by the hold's clock"
    );
    c.round(5, Some(2), true, None, answered());
    assert!(
        c.stamp(1) < c.stamp(3) && c.stamp(3) < c.stamp(2),
        "premise: the first's stamp is still the oldest, then the third's, then the second's"
    );
    // its back-off over
    let later = began + BASE * 2;
    let chosen = choose(&peers, &carried, &c.stalls.pull_turns(None), &listed, &mut health, later);
    assert_eq!((chosen.pull, chosen.missed), (Some(at(4)), vec![]), "the very next turn");
}
