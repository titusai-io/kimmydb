//! Tests for the planned whole-database pull gate, R-1 active-hold bound and release
//! attribution, R-2 time-based cooldown, R-3 reservation and carried-peer displacement,
//! SP pull-contact exclusions, silence clock, and test hold switch.

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use kimmy_core::{CollectionId, Epoch, Hlc, NodeId, Stamp};
use kimmy_storage::register_detector::{RegisterFact, RegisterFactKind};
use kimmy_storage::{Engine, SyncOutcome};

use crate::Members;
use crate::health::PeerHealth;
use crate::peers::{choose_contacts_with_reservation, restore_displaced_victim};
use crate::protocol::{MAX_FRAME, ProtocolError};
use crate::transport::{HorizonDecision, PeerStalls, accept_handshake, open_handshake, test_hooks};
use crate::whole_pull_gate::{CarriedTracker, PlannedPullKind};

const FANOUT: usize = 3;
const SYNC_INTERVAL: Duration = Duration::from_secs(5);
const WAIT: Duration = Duration::from_secs(120);
const COOLDOWN: Duration = Duration::from_secs(600);

fn at(port: u16) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 7_100 + port))
}

fn node(n: u8) -> NodeId {
    NodeId::from_bytes([n; 16])
}

fn addrs(ports: &[u16]) -> BTreeSet<SocketAddr> {
    ports.iter().map(|&p| at(p)).collect()
}

fn fact(wall: u64, n: u8) -> RegisterFact {
    RegisterFact {
        name_id: CollectionId::derive("shop", "orders"),
        stamp: Stamp::new(Hlc::new(wall, 0), node(n), Epoch::ZERO),
        kind: RegisterFactKind::Binding,
    }
}

fn members_of(pairs: &[(u16, u8)]) -> (Members, Vec<(SocketAddr, NodeId)>) {
    let members = Members::default();
    for &(p, n) in pairs {
        members.insert_for_test(at(p), node(n));
    }
    let entries = members.entries();
    (members, entries)
}

fn ok_round() -> Result<SyncOutcome, ProtocolError> {
    Ok(SyncOutcome::default())
}

fn refused_dial() -> Result<SyncOutcome, ProtocolError> {
    Err(ProtocolError::Io(std::io::Error::new(
        std::io::ErrorKind::ConnectionRefused,
        "connection refused",
    )))
}

fn local_failure() -> Result<SyncOutcome, ProtocolError> {
    Err(ProtocolError::Local("storage write failed".into()))
}

/// Start an active planned pull for `peer` on `stalls` at `now` with a clean reached
/// first round on record (the exact precondition of an active planned pull).
fn start_active_pull(
    stalls: &mut PeerStalls,
    peer: NodeId,
    dialled: SocketAddr,
    kind: PlannedPullKind,
    members: Option<&Members>,
    now: Instant,
) {
    stalls.set_hold_clock_for_test(Some(now));
    stalls.whole_pull_gate_mut().enqueue(peer, kind, [fact(10, 9)]);
    assert!(
        stalls.whole_pull_gate_mut().take_gate_for_first_page(peer, kind, now),
        "premise: pull claimed the free gate"
    );
    stalls.hold_a_pull_for_test(peer, None);
    stalls.note_a_round_for_test(Some(peer), true);
    stalls.move_pull_for_test(peer);
    stalls.round_ended(dialled, members, &ok_round());
}

// ---------------------------------------------------------------------------
// D43: R-1 active-hold exclusions (page apply, drop-purger wait, near-clock wait)
// ---------------------------------------------------------------------------

#[test]
fn r1_excludes_page_apply_drop_purger_wait_and_near_clock_wait() {
    let t0 = Instant::now();
    let (members, _) = members_of(&[(1, 1)]);

    // (a) A page whose APPLY takes longer than `WAIT`: gate is NOT released.
    let mut stalls = PeerStalls::new();
    stalls.set_register_repair_cooldown(COOLDOWN);
    start_active_pull(&mut stalls, node(1), at(1), PlannedPullKind::Register, Some(&members), t0);
    // Slow apply took WAIT + 30s and did not move the pull (e.g., failed after long apply).
    let apply_time = WAIT + Duration::from_secs(30);
    let t1 = t0 + apply_time + Duration::from_secs(10);
    stalls.set_hold_clock_for_test(Some(t1));
    stalls.record_pull_apply_time(node(1), apply_time);
    stalls.note_a_round_for_test(Some(node(1)), true);
    stalls.round_ended(at(1), Some(&members), &refused_dial());
    assert!(t1.saturating_duration_since(t0) > WAIT, "premise: wall time since move exceeds wait");
    assert!(
        stalls.check_r1_release(WAIT).is_none(),
        "D43(a): gate must not release when elapsed time was spent applying a page"
    );
    assert!(stalls.whole_pull_gate().active().is_some(), "D43(a): pull stays active");

    // (b) A wait on this node's drop purger past `WAIT`: gate is NOT released.
    let mut stalls = PeerStalls::new();
    stalls.set_register_repair_cooldown(COOLDOWN);
    start_active_pull(&mut stalls, node(1), at(1), PlannedPullKind::Register, Some(&members), t0);
    stalls.set_hold_clock_for_test(Some(t0 + Duration::from_secs(1)));
    stalls.note_pull_purge_wait(node(1));
    let t2 = t0 + WAIT + Duration::from_secs(60);
    stalls.set_hold_clock_for_test(Some(t2));
    stalls.note_a_round_for_test(Some(node(1)), true);
    stalls.round_ended(at(1), Some(&members), &refused_dial());
    assert!(
        stalls.check_r1_release(WAIT).is_none(),
        "D43(b): gate must not release while waiting on local drop purger"
    );
    assert!(stalls.whole_pull_gate().active().is_some(), "D43(b): pull stays active");

    // (c) A near-clock wait past `WAIT`: gate is NOT released.
    let mut stalls = PeerStalls::new();
    stalls.set_register_repair_cooldown(COOLDOWN);
    start_active_pull(&mut stalls, node(1), at(1), PlannedPullKind::Register, Some(&members), t0);
    stalls.set_hold_clock_for_test(Some(t0 + Duration::from_secs(1)));
    stalls.note_pull_near_clock_wait(node(1));
    let t3 = t0 + WAIT + Duration::from_secs(60);
    stalls.set_hold_clock_for_test(Some(t3));
    stalls.note_a_round_for_test(Some(node(1)), true);
    stalls.round_ended(at(1), Some(&members), &refused_dial());
    assert!(
        stalls.check_r1_release(WAIT).is_none(),
        "D43(c): gate must not release while in a near-clock wait"
    );
    assert!(stalls.whole_pull_gate().active().is_some(), "D43(c): pull stays active");
}

#[test]
fn r1_closes_purge_and_near_clock_waits_when_subsequent_round_fails_so_gate_does_not_wedge() {
    let t0 = Instant::now();
    let (members, _) = members_of(&[(1, 1)]);

    // Leg 1: brief purge wait, then peer becomes unreachable and fails dials past `WAIT`:
    // the purge wait closes on the non-waiting failed round so R-1 releases the gate.
    let mut stalls = PeerStalls::new();
    stalls.set_register_repair_cooldown(COOLDOWN);
    start_active_pull(&mut stalls, node(1), at(1), PlannedPullKind::Register, Some(&members), t0);
    let t_wait = t0 + Duration::from_secs(1);
    stalls.set_hold_clock_for_test(Some(t_wait));
    stalls.note_a_round_for_test(Some(node(1)), true);
    stalls.note_pull_purge_wait(node(1));
    stalls.round_ended(at(1), Some(&members), &ok_round());
    assert!(
        stalls.pull_hold_snapshot(node(1)).unwrap().purge_waiting_since.is_some(),
        "premise: purge wait stays open across the round that observed it"
    );
    // Ten seconds later, peer dies (refused dial, no purge wait): closes `purge_waiting_since`
    // into `purge_wait_excluded` (9s).
    let t_die = t_wait + Duration::from_secs(9);
    stalls.set_hold_clock_for_test(Some(t_die));
    stalls.note_a_round_for_test(None, false);
    stalls.round_ended(at(1), Some(&members), &refused_dial());
    let snap = stalls.pull_hold_snapshot(node(1)).unwrap();
    assert_eq!(snap.purge_waiting_since, None, "purge wait must close on non-waiting round");
    assert_eq!(snap.purge_wait_excluded, Duration::from_secs(9));
    // Past `WAIT` after the peer died, R-1 releases the gate cleanly.
    let t_release = t_die + WAIT + Duration::from_secs(5);
    stalls.set_hold_clock_for_test(Some(t_release));
    assert!(
        stalls.check_r1_release(WAIT).is_some(),
        "R-1 must release the gate once a peer dies after a brief purge wait"
    );
    assert!(stalls.whole_pull_gate().active().is_none());

    // Leg 2: brief near-clock wait, then peer becomes unreachable and fails dials past `WAIT`:
    // the near-clock wait closes on the non-waiting failed round so R-1 releases the gate.
    let mut stalls = PeerStalls::new();
    stalls.set_register_repair_cooldown(COOLDOWN);
    start_active_pull(&mut stalls, node(1), at(1), PlannedPullKind::Register, Some(&members), t0);
    stalls.set_hold_clock_for_test(Some(t_wait));
    stalls.note_a_round_for_test(Some(node(1)), true);
    stalls.note_pull_near_clock_wait(node(1));
    stalls.round_ended(at(1), Some(&members), &ok_round());
    assert!(
        stalls.pull_hold_snapshot(node(1)).unwrap().near_clock_waiting_since.is_some(),
        "premise: near-clock wait stays open across the round that observed it"
    );
    stalls.set_hold_clock_for_test(Some(t_die));
    stalls.note_a_round_for_test(None, false);
    stalls.round_ended(at(1), Some(&members), &refused_dial());
    let snap = stalls.pull_hold_snapshot(node(1)).unwrap();
    assert_eq!(
        snap.near_clock_waiting_since, None,
        "near-clock wait must close on non-waiting round"
    );
    assert_eq!(snap.near_clock_excluded, Duration::from_secs(9));
    stalls.set_hold_clock_for_test(Some(t_release));
    assert!(
        stalls.check_r1_release(WAIT).is_some(),
        "R-1 must release the gate once a peer dies after a brief near-clock wait"
    );
    assert!(stalls.whole_pull_gate().active().is_none());
}

// ---------------------------------------------------------------------------
// D46, D47, D48, D49, D53, D54: R-3 reservation, displacement, and restore
// ---------------------------------------------------------------------------

#[test]
fn r3_reservation_displaces_carried_peer_holds_gate_and_restores_carry() {
    // 5 listed peers: C1..C3 (carried drains), P1 (older due pull), P2 (younger due pull on C1).
    let (members, listed) = members_of(&[(1, 1), (2, 2), (3, 3), (4, 4), (5, 5)]);
    let all_peers = addrs(&[1, 2, 3, 4, 5]);
    let mut health = PeerHealth::new(FANOUT, SYNC_INTERVAL);
    let mut stalls = PeerStalls::new();
    stalls.set_register_repair_cooldown(COOLDOWN);
    let mut tracker = CarriedTracker::default();
    let t0 = Instant::now();
    let period = SYNC_INTERVAL * 5;

    // P1 (node 4, not carried) is older; P2 (node 1, carried as C1) is younger.
    stalls.whole_pull_gate_mut().enqueue(node(4), PlannedPullKind::Register, [fact(10, 4)]);
    stalls.whole_pull_gate_mut().enqueue(node(1), PlannedPullKind::Register, [fact(20, 1)]);

    let draining = addrs(&[1, 2, 3]);
    let deferred = BTreeSet::new();

    // Tick 0: all 3 slots carried; P1 gets the reservation; no displacement yet.
    let res0 = choose_contacts_with_reservation(
        &all_peers,
        &draining,
        &deferred,
        &mut tracker,
        &mut stalls,
        Some(&members.node_ids()),
        &listed,
        &mut health,
        FANOUT,
        SYNC_INTERVAL,
        t0,
    );
    assert_eq!(res0.displacement, None, "premise: no displacement inside the period");
    assert_eq!(res0.contacts.queue, vec![at(1), at(2), at(3)], "premise: all slots carried");
    assert!(!stalls.whole_pull_gate().may_start(node(1), PlannedPullKind::Register, t0));

    // At the lapse (`t0 + period`): gate stays held for P1, P2 (carried peer C1) is still
    // refused BEFORE P1's round, and P1 displaces one carried peer (C1, lowest addr tie).
    let at_lapse = t0 + period;
    let res1 = choose_contacts_with_reservation(
        &all_peers,
        &draining,
        &deferred,
        &mut tracker,
        &mut stalls,
        Some(&members.node_ids()),
        &listed,
        &mut health,
        FANOUT,
        SYNC_INTERVAL,
        at_lapse,
    );
    let choice = res1.displacement.expect("D46: older pull must displace a carried peer at lapse");
    assert_eq!(choice.peer, node(4), "D46: older pull takes the displaced slot");
    assert_eq!(choice.addr, at(4));
    assert_eq!(choice.displaced_victim, Some(at(1)), "D46: longest-carried victim displaced");
    assert!(choice.victim_was_draining);
    assert!(res1.contacts.queue.contains(&at(4)), "D46: P1 contacted in the tick");
    assert!(!res1.contacts.queue.contains(&at(1)), "D46: victim left out for one tick");
    // Younger pull P2 is STILL refused the gate from the lapse through P1's round.
    assert!(
        !stalls.whole_pull_gate().may_start(node(1), PlannedPullKind::Register, at_lapse),
        "D46: gate must stay held through the displaced round"
    );
    assert!(
        stalls.whole_pull_gate().may_start(node(4), PlannedPullKind::Register, at_lapse),
        "D46: older pull starts at its displaced round"
    );

    // D53 restore (a): draining victim restored into `resume_next_tick`, NOT `carry_forward`
    // directly, so another peer ending on budget does not overwrite it.
    let mut resume_next_tick = BTreeSet::new();
    let mut carry_deferred = BTreeSet::new();
    restore_displaced_victim(
        choice,
        &mut resume_next_tick,
        &mut carry_deferred,
        &mut stalls,
        &listed,
    );
    // Simulate another carried peer (at(2)) also ending on budget in this tick.
    resume_next_tick.insert(at(2));
    // Tick end assigns `carry_forward = resume_next_tick`: victim at(1) survives!
    let next_carry_forward = resume_next_tick;
    assert!(
        next_carry_forward.contains(&at(1)),
        "D53: displaced draining peer survives into next tick's carry_forward via resume_next_tick"
    );

    // Guard leg: when the carry ends inside the period, rotation reaches P1 with no displacement.
    let mut stalls_guard = PeerStalls::new();
    let mut tracker_guard = CarriedTracker::default();
    let mut health_guard = PeerHealth::new(FANOUT, SYNC_INTERVAL);
    stalls_guard.whole_pull_gate_mut().enqueue(node(4), PlannedPullKind::Register, [fact(10, 4)]);
    let _ = choose_contacts_with_reservation(
        &all_peers,
        &draining,
        &deferred,
        &mut tracker_guard,
        &mut stalls_guard,
        Some(&members.node_ids()),
        &listed,
        &mut health_guard,
        FANOUT,
        SYNC_INTERVAL,
        t0,
    );
    // Carry ends inside the period (empty draining set): rotation reaches P1 with no displacement.
    let mid = t0 + SYNC_INTERVAL;
    let res_free = choose_contacts_with_reservation(
        &all_peers,
        &BTreeSet::new(),
        &BTreeSet::new(),
        &mut tracker_guard,
        &mut stalls_guard,
        Some(&members.node_ids()),
        &listed,
        &mut health_guard,
        FANOUT,
        SYNC_INTERVAL,
        mid,
    );
    assert_eq!(res_free.displacement, None, "D46 guard: no displacement when carry ends early");
}

#[test]
fn r3_displaces_longest_carried_at_most_once_per_period_across_three_periods() {
    let (members, listed) = members_of(&[(1, 1), (2, 2), (3, 3), (4, 4), (5, 5)]);
    let all_peers = addrs(&[1, 2, 3, 4, 5]);
    let draining = addrs(&[1, 2, 3]);
    let deferred = BTreeSet::new();
    let mut health = PeerHealth::new(FANOUT, SYNC_INTERVAL);
    let mut stalls = PeerStalls::new();
    let mut tracker = CarriedTracker::default();
    let t0 = Instant::now();
    let period = SYNC_INTERVAL * 5;

    // Two due pulls waiting (P1 = node 4, P2 = node 5).
    stalls.whole_pull_gate_mut().enqueue(node(4), PlannedPullKind::Register, [fact(1, 4)]);
    stalls.whole_pull_gate_mut().enqueue(node(5), PlannedPullKind::Register, [fact(2, 5)]);

    // Start period 1 at t0.
    let r0 = choose_contacts_with_reservation(
        &all_peers,
        &draining,
        &deferred,
        &mut tracker,
        &mut stalls,
        Some(&members.node_ids()),
        &listed,
        &mut health,
        FANOUT,
        SYNC_INTERVAL,
        t0,
    );
    assert_eq!(r0.displacement, None);

    let mut victims = Vec::new();
    // Period 1 lapse: displaces victim 1; P1 completes in its round (gate free again).
    let t1 = t0 + period;
    let r1 = choose_contacts_with_reservation(
        &all_peers,
        &draining,
        &deferred,
        &mut tracker,
        &mut stalls,
        Some(&members.node_ids()),
        &listed,
        &mut health,
        FANOUT,
        SYNC_INTERVAL,
        t1,
    );
    let c1 = r1.displacement.expect("D47: period 1 displacement");
    victims.push(c1.displaced_victim.unwrap());
    assert!(stalls.whole_pull_gate_mut().take_gate_for_first_page(c1.peer, c1.kind, t1));
    stalls.whole_pull_gate_mut().complete_active(c1.peer);

    // Mid-period tick right after P1 finishes: P2 is now reserved, NO second displacement inside period.
    let r1_mid = choose_contacts_with_reservation(
        &all_peers,
        &draining,
        &deferred,
        &mut tracker,
        &mut stalls,
        Some(&members.node_ids()),
        &listed,
        &mut health,
        FANOUT,
        SYNC_INTERVAL,
        t1 + Duration::from_secs(1),
    );
    assert_eq!(r1_mid.displacement, None, "D47: at most one displacement per period");

    // Period 2 lapse: displaces victim 2 (different from victim 1); P2 completes; re-enqueue P1 for period 3.
    let t2 = t1 + Duration::from_secs(1) + period;
    let r2 = choose_contacts_with_reservation(
        &all_peers,
        &draining,
        &deferred,
        &mut tracker,
        &mut stalls,
        Some(&members.node_ids()),
        &listed,
        &mut health,
        FANOUT,
        SYNC_INTERVAL,
        t2,
    );
    let c2 = r2.displacement.expect("D47: period 2 displacement");
    victims.push(c2.displaced_victim.unwrap());
    assert!(stalls.whole_pull_gate_mut().take_gate_for_first_page(c2.peer, c2.kind, t2));
    stalls.whole_pull_gate_mut().complete_active(c2.peer);

    stalls.whole_pull_gate_mut().enqueue(node(4), PlannedPullKind::Register, [fact(3, 4)]);
    let _ = choose_contacts_with_reservation(
        &all_peers,
        &draining,
        &deferred,
        &mut tracker,
        &mut stalls,
        Some(&members.node_ids()),
        &listed,
        &mut health,
        FANOUT,
        SYNC_INTERVAL,
        t2 + Duration::from_secs(1),
    );

    // Period 3 lapse: displaces victim 3 (different from both earlier victims).
    let t3 = t2 + Duration::from_secs(1) + period;
    let r3 = choose_contacts_with_reservation(
        &all_peers,
        &draining,
        &deferred,
        &mut tracker,
        &mut stalls,
        Some(&members.node_ids()),
        &listed,
        &mut health,
        FANOUT,
        SYNC_INTERVAL,
        t3,
    );
    let c3 = r3.displacement.expect("D47: period 3 displacement");
    victims.push(c3.displaced_victim.unwrap());

    assert_eq!(
        victims,
        vec![at(1), at(2), at(3)],
        "D47: three periods must displace three distinct carried peers in longest-carried order"
    );
}

#[test]
fn r3_mostly_carried_mix_uses_free_slot_at_lapse_without_displacing_and_holds_gate() {
    let (members, listed) = members_of(&[(1, 1), (2, 2), (3, 3), (4, 4), (5, 5)]);
    let all_peers = addrs(&[1, 2, 3, 4, 5]);
    let mut health = PeerHealth::new(FANOUT, SYNC_INTERVAL);
    let mut stalls = PeerStalls::new();
    let mut tracker = CarriedTracker::default();
    let t0 = Instant::now();
    let period = SYNC_INTERVAL * 5;

    // P1 (node 4) is older; P2 (node 1, carried) is younger.
    stalls.whole_pull_gate_mut().enqueue(node(4), PlannedPullKind::Register, [fact(1, 4)]);
    stalls.whole_pull_gate_mut().enqueue(node(1), PlannedPullKind::Register, [fact(2, 1)]);

    // Most ticks have all 3 slots carried so rotation never reaches node 4 inside the period.
    let _ = choose_contacts_with_reservation(
        &all_peers,
        &addrs(&[1, 2, 3]),
        &BTreeSet::new(),
        &mut tracker,
        &mut stalls,
        Some(&members.node_ids()),
        &listed,
        &mut health,
        FANOUT,
        SYNC_INTERVAL,
        t0,
    );
    assert!(
        stalls.whole_pull_gate().active().is_none(),
        "premise: no first page of P1 asked inside period"
    );

    // At the lapse, only 2 peers are carried (1 free slot!): P1 takes the free slot,
    // nobody is displaced, and younger pull P2 is still refused the gate.
    let at_lapse = t0 + period;
    let res = choose_contacts_with_reservation(
        &all_peers,
        &addrs(&[1, 2]),
        &BTreeSet::new(),
        &mut tracker,
        &mut stalls,
        Some(&members.node_ids()),
        &listed,
        &mut health,
        FANOUT,
        SYNC_INTERVAL,
        at_lapse,
    );
    let choice = res.displacement.expect("D48: older pull scheduled at lapse");
    assert_eq!(choice.peer, node(4));
    assert_eq!(choice.displaced_victim, None, "D48: free slot exists so no carried peer displaced");
    assert_eq!(
        res.contacts.queue,
        vec![at(1), at(2), at(4)],
        "D48: both carried peers stay and older pull takes the free slot"
    );
    assert!(
        !stalls.whole_pull_gate().may_start(node(1), PlannedPullKind::Register, at_lapse),
        "D48: younger pull refused the gate"
    );
}

#[test]
fn r3_transient_displaced_dial_failure_rotates_to_back_and_retries_next_period() {
    let (members, listed) = members_of(&[(1, 1), (2, 2), (3, 3), (4, 4), (5, 5)]);
    let all_peers = addrs(&[1, 2, 3, 4, 5]);
    let draining = addrs(&[1, 2, 3]);
    let deferred = BTreeSet::new();
    let mut health = PeerHealth::new(FANOUT, SYNC_INTERVAL);
    let mut stalls = PeerStalls::new();
    let mut tracker = CarriedTracker::default();
    let t0 = Instant::now();
    let period = SYNC_INTERVAL * 5;

    // Two due pulls: P1 (node 4, older) and P2 (node 5, younger).
    stalls.whole_pull_gate_mut().enqueue(node(4), PlannedPullKind::Register, [fact(1, 4)]);
    stalls.whole_pull_gate_mut().enqueue(node(5), PlannedPullKind::Register, [fact(2, 5)]);

    let _ = choose_contacts_with_reservation(
        &all_peers,
        &draining,
        &deferred,
        &mut tracker,
        &mut stalls,
        Some(&members.node_ids()),
        &listed,
        &mut health,
        FANOUT,
        SYNC_INTERVAL,
        t0,
    );

    // Period 1 lapse: P1 gets displaced slot, its dial fails once.
    let t1 = t0 + period;
    let r1 = choose_contacts_with_reservation(
        &all_peers,
        &draining,
        &deferred,
        &mut tracker,
        &mut stalls,
        Some(&members.node_ids()),
        &listed,
        &mut health,
        FANOUT,
        SYNC_INTERVAL,
        t1,
    );
    assert_eq!(r1.displacement.unwrap().peer, node(4));
    stalls.set_hold_clock_for_test(Some(t1));
    stalls.round_ended(at(4), Some(&members), &refused_dial());
    assert!(
        !stalls.whole_pull_gate().last_dial_succeeded(node(4)),
        "premise: P1 last dial recorded failed"
    );

    // Next tick: P2 (whose last dial succeeded) gets the reservation.
    let t1b = t1 + Duration::from_secs(1);
    let _ = choose_contacts_with_reservation(
        &all_peers,
        &draining,
        &deferred,
        &mut tracker,
        &mut stalls,
        Some(&members.node_ids()),
        &listed,
        &mut health,
        FANOUT,
        SYNC_INTERVAL,
        t1b,
    );
    assert_eq!(
        stalls.whole_pull_gate().reservation().map(|r| r.peer),
        Some(node(5)),
        "D49: next period's reservation goes to next waiting pull P2"
    );

    // Period 2 lapse: P2 takes displaced slot and completes!
    let t2 = t1b + period;
    let r2 = choose_contacts_with_reservation(
        &all_peers,
        &draining,
        &deferred,
        &mut tracker,
        &mut stalls,
        Some(&members.node_ids()),
        &listed,
        &mut health,
        FANOUT,
        SYNC_INTERVAL,
        t2,
    );
    assert_eq!(r2.displacement.unwrap().peer, node(5), "D49: period 2 goes to P2");
    assert!(stalls.whole_pull_gate_mut().take_gate_for_first_page(
        node(5),
        PlannedPullKind::Register,
        t2
    ));
    stalls.whole_pull_gate_mut().complete_active(node(5));

    // Now P1 is ALONE waiting with `last_dial_succeeded == false` (out of dial back-off):
    // period 3 MUST still give P1 the displaced slot so it can retry and start!
    let t2b = t2 + Duration::from_secs(1);
    let _ = choose_contacts_with_reservation(
        &all_peers,
        &draining,
        &deferred,
        &mut tracker,
        &mut stalls,
        Some(&members.node_ids()),
        &listed,
        &mut health,
        FANOUT,
        SYNC_INTERVAL,
        t2b,
    );
    let t3 = t2b + period;
    let r3 = choose_contacts_with_reservation(
        &all_peers,
        &draining,
        &deferred,
        &mut tracker,
        &mut stalls,
        Some(&members.node_ids()),
        &listed,
        &mut health,
        FANOUT,
        SYNC_INTERVAL,
        t3,
    );
    assert_eq!(
        r3.displacement.expect("D49: failed pull retried on next period").peer,
        node(4),
        "D49: displaced slot must not require last_dial_succeeded"
    );
    assert!(
        stalls.whole_pull_gate_mut().take_gate_for_first_page(
            node(4),
            PlannedPullKind::Register,
            t3
        ),
        "D49: P1 starts on retry"
    );
}

#[test]
fn r3_displaced_set_aside_peer_is_restamped_so_its_next_refusal_is_a_snapshot() {
    let (members, listed) = members_of(&[(1, 1), (2, 2), (3, 3), (4, 4)]);
    let all_peers = addrs(&[1, 2, 3, 4]);
    let mut health = PeerHealth::new(FANOUT, SYNC_INTERVAL);
    let mut stalls = PeerStalls::new();
    let mut tracker = CarriedTracker::default();
    let t0 = Instant::now();
    let period = SYNC_INTERVAL * 4;

    // Tick 1: peer 1 is set aside on its first BeyondHorizon refusal.
    stalls.begin_tick(1);
    stalls.allow_horizon_deferral(true);
    assert_eq!(
        stalls.horizon_decision(node(1)),
        HorizonDecision::Defer,
        "premise: first refusal sets peer 1 aside at tick 1"
    );

    // Queue older pull on node 4; start reservation at t0.
    stalls.whole_pull_gate_mut().enqueue(node(4), PlannedPullKind::Register, [fact(1, 4)]);
    let deferred = addrs(&[1]);
    let draining = addrs(&[2, 3]);
    let _ = choose_contacts_with_reservation(
        &all_peers,
        &draining,
        &deferred,
        &mut tracker,
        &mut stalls,
        Some(&members.node_ids()),
        &listed,
        &mut health,
        FANOUT,
        SYNC_INTERVAL,
        t0,
    );

    // Tick 2 (at lapse): peer 1 (set-aside) is displaced by node 4.
    stalls.begin_tick(2);
    let res = choose_contacts_with_reservation(
        &all_peers,
        &draining,
        &deferred,
        &mut tracker,
        &mut stalls,
        Some(&members.node_ids()),
        &listed,
        &mut health,
        FANOUT,
        SYNC_INTERVAL,
        t0 + period,
    );
    let choice = res.displacement.expect("D54: displacement occurs");
    assert_eq!(choice.displaced_victim, Some(at(1)));
    assert!(choice.victim_was_deferred, "premise: victim was set aside");

    let mut resume_next_tick = BTreeSet::new();
    let mut carry_deferred = BTreeSet::new();
    restore_displaced_victim(
        choice,
        &mut resume_next_tick,
        &mut carry_deferred,
        &mut stalls,
        &listed,
    );
    assert!(carry_deferred.contains(&at(1)), "D54: put back into carry_deferred");

    // Tick 3: peer 1 is contacted on the next tick (`3 <= restamped(2) + 1` is live, whereas
    // without re-stamping `3 <= 1 + 1` would have expired and deferred it again!).
    stalls.begin_tick(3);
    stalls.allow_horizon_deferral(true);
    assert_eq!(
        stalls.horizon_decision(node(1)),
        HorizonDecision::Snapshot,
        "D54: second refusal on next tick must take a snapshot, not defer again"
    );
}

// ---------------------------------------------------------------------------
// D57: Reservation ends on accept-no-reply, unlisted, out-of-step Ok, discharged
// ---------------------------------------------------------------------------

#[test]
fn r3_reservation_ends_on_timeout_unlisted_out_of_step_ok_and_discharged() {
    let (members, listed) = members_of(&[(1, 1), (2, 2)]);
    let peers = addrs(&[1, 2]);
    let mut health = PeerHealth::new(FANOUT, SYNC_INTERVAL);
    let t0 = Instant::now();

    // Leg 1: dial accepts and sends no first reply (TimedOut) -> reservation ends (b),
    // younger pull takes reservation.
    let mut stalls = PeerStalls::new();
    stalls.whole_pull_gate_mut().enqueue(node(1), PlannedPullKind::Register, [fact(1, 1)]);
    stalls.whole_pull_gate_mut().enqueue(node(2), PlannedPullKind::Register, [fact(2, 2)]);
    stalls.whole_pull_gate_mut().update_reservation(
        t0,
        &members.node_ids(),
        &listed,
        &peers,
        &health,
        SYNC_INTERVAL,
    );
    assert_eq!(stalls.whole_pull_gate().reservation().map(|r| r.peer), Some(node(1)));
    stalls.note_a_round_for_test(Some(node(1)), false);
    stalls.round_ended(at(1), Some(&members), &Err(ProtocolError::TimedOut("no reply".into())));
    assert_eq!(stalls.whole_pull_gate().reservation(), None, "D57(b): timeout ends reservation");
    stalls.whole_pull_gate_mut().update_reservation(
        t0 + Duration::from_secs(1),
        &members.node_ids(),
        &listed,
        &peers,
        &health,
        SYNC_INTERVAL,
    );
    assert_eq!(
        stalls.whole_pull_gate().reservation().map(|r| r.peer),
        Some(node(2)),
        "D57: younger pull gets the gate"
    );

    // Leg 2: reserved peer leaves the member list -> reservation ends immediately (c).
    let mut stalls = PeerStalls::new();
    stalls.whole_pull_gate_mut().enqueue(node(1), PlannedPullKind::Register, [fact(1, 1)]);
    stalls.whole_pull_gate_mut().enqueue(node(2), PlannedPullKind::Register, [fact(2, 2)]);
    stalls.whole_pull_gate_mut().update_reservation(
        t0,
        &members.node_ids(),
        &listed,
        &peers,
        &health,
        SYNC_INTERVAL,
    );
    assert_eq!(stalls.whole_pull_gate().reservation().map(|r| r.peer), Some(node(1)));
    let (only_two, listed_two) = members_of(&[(2, 2)]);
    stalls.whole_pull_gate_mut().update_reservation(
        t0 + Duration::from_secs(1),
        &only_two.node_ids(),
        &listed_two,
        &addrs(&[2]),
        &health,
        SYNC_INTERVAL,
    );
    assert_eq!(
        stalls.whole_pull_gate().reservation().map(|r| r.peer),
        Some(node(2)),
        "D57(c): unlisted peer drops reservation at once"
    );

    // Leg 3 (pins ending (b) apart from (c)): round returns `Ok` out of step (e.g., served
    // replay left out of step without asking first page); peer is STILL listed and in NO
    // back-off -> reservation MUST end and send node 1 to the back so node 2 gets it.
    let mut stalls = PeerStalls::new();
    stalls.whole_pull_gate_mut().enqueue(node(1), PlannedPullKind::Register, [fact(1, 1)]);
    stalls.whole_pull_gate_mut().enqueue(node(2), PlannedPullKind::Register, [fact(2, 2)]);
    stalls.whole_pull_gate_mut().update_reservation(
        t0,
        &members.node_ids(),
        &listed,
        &peers,
        &health,
        SYNC_INTERVAL,
    );
    assert_eq!(stalls.whole_pull_gate().reservation().map(|r| r.peer), Some(node(1)));
    assert!(health.ready(at(1), t0), "premise: peer 1 in no back-off");
    stalls.note_a_round_for_test(Some(node(1)), false);
    stalls.round_ended(at(1), Some(&members), &ok_round());
    assert!(
        stalls.whole_pull_gate().last_dial_succeeded(node(1)),
        "premise: round returned Ok (no back-off)"
    );
    assert_eq!(
        stalls.whole_pull_gate().reservation(),
        None,
        "D57(b): Ok round that asked no first page must end the reservation"
    );
    stalls.whole_pull_gate_mut().update_reservation(
        t0 + Duration::from_secs(1),
        &members.node_ids(),
        &listed,
        &peers,
        &health,
        SYNC_INTERVAL,
    );
    assert_eq!(
        stalls.whole_pull_gate().reservation().map(|r| r.peer),
        Some(node(2)),
        "D57(b): older pull sent to back so younger pull takes reservation"
    );

    // Leg 4: reserved pull's facts discharged by another pull -> gate free at once (c).
    let mut stalls = PeerStalls::new();
    let f1 = fact(1, 1);
    stalls.whole_pull_gate_mut().enqueue(node(1), PlannedPullKind::Register, [f1]);
    stalls.whole_pull_gate_mut().update_reservation(
        t0,
        &members.node_ids(),
        &listed,
        &peers,
        &health,
        SYNC_INTERVAL,
    );
    assert_eq!(stalls.whole_pull_gate().reservation().map(|r| r.peer), Some(node(1)));
    stalls.whole_pull_gate_mut().discharge_facts(node(1), &BTreeSet::from([f1]));
    assert_eq!(
        stalls.whole_pull_gate().reservation(),
        None,
        "D57(c): discharging all facts frees reservation at once"
    );
    // Keep `health` mutable reference verified unused warnings free.
    let _ = &mut health;
}

// ---------------------------------------------------------------------------
// D52, D58, D64: SP added contact for active pull & exclusions for inactive D pulls
// ---------------------------------------------------------------------------

#[test]
fn sp_gives_active_planned_pull_a_round_every_tick_without_displacing_carried_peers() {
    let (members, listed) = members_of(&[(1, 1), (2, 2), (3, 3), (4, 4), (5, 5)]);
    let all_peers = addrs(&[1, 2, 3, 4, 5]);
    let draining = addrs(&[1, 2, 3]);
    let deferred = BTreeSet::new();
    let mut health = PeerHealth::new(FANOUT, SYNC_INTERVAL);
    let mut tracker = CarriedTracker::default();
    let t0 = Instant::now();

    for kind in [PlannedPullKind::Register, PlannedPullKind::ReplayBeyondHorizon] {
        let mut stalls = PeerStalls::new();
        start_active_pull(&mut stalls, node(4), at(4), kind, Some(&members), t0);
        // Three ticks in a row with every fanout slot carried: the active planned pull
        // gets SP's added contact on every tick and NO carried peer is displaced.
        for tick in 1..=3u64 {
            let now = t0 + Duration::from_secs(tick);
            stalls.set_hold_clock_for_test(Some(now));
            let res = choose_contacts_with_reservation(
                &all_peers,
                &draining,
                &deferred,
                &mut tracker,
                &mut stalls,
                Some(&members.node_ids()),
                &listed,
                &mut health,
                FANOUT,
                SYNC_INTERVAL,
                now,
            );
            assert_eq!(res.displacement, None, "D52: no displacement while pull is active");
            assert_eq!(
                res.contacts.queue,
                vec![at(1), at(2), at(3)],
                "D52: every carried peer stays in the tick's queue"
            );
            assert_eq!(
                res.contacts.pull,
                Some(at(4)),
                "D52 ({kind:?}): active planned pull gets SP's added contact at tick {tick}"
            );
            assert!(res.contacts.added, "D52: added beyond the carried fanout");
            stalls.note_a_round_for_test(Some(node(4)), true);
            stalls.move_pull_for_test(node(4));
            stalls.round_ended(at(4), Some(&members), &ok_round());
        }
    }
}

#[test]
fn cooling_and_waiting_d_pulls_are_excluded_from_sp_and_release_counts_for_h() {
    let (members, listed) = members_of(&[(1, 1), (2, 2), (3, 3), (4, 4), (5, 5)]);
    let all_peers = addrs(&[1, 2, 3, 4, 5]);
    let draining = addrs(&[1, 2, 3]);
    let deferred = BTreeSet::new();
    let mut health = PeerHealth::new(FANOUT, SYNC_INTERVAL);
    let mut stalls = PeerStalls::new();
    stalls.set_register_repair_cooldown(COOLDOWN);
    let mut tracker = CarriedTracker::default();
    let t0 = Instant::now();

    // Node 4 is active; node 5 has a cursor held and a planned pull WAITING behind node 4's gate.
    start_active_pull(&mut stalls, node(4), at(4), PlannedPullKind::Register, Some(&members), t0);
    stalls.hold_a_pull_for_test(node(5), None);
    stalls.whole_pull_gate_mut().enqueue(node(5), PlannedPullKind::Register, [fact(2, 5)]);

    // Leg 1: node 5 is due and waiting behind node 4's gate -> excluded from SP (no contact,
    // no missed_turn_at written).
    let res_wait = choose_contacts_with_reservation(
        &all_peers,
        &draining,
        &deferred,
        &mut tracker,
        &mut stalls,
        Some(&members.node_ids()),
        &listed,
        &mut health,
        FANOUT,
        SYNC_INTERVAL,
        t0 + Duration::from_secs(1),
    );
    assert_eq!(res_wait.contacts.pull, Some(at(4)), "D58: active pull gets the pull contact");
    assert!(
        !res_wait.contacts.missed.contains(&node(5)),
        "D58: waiting D pull skipped with no missed-turn record"
    );
    assert_eq!(stalls.turn_record_for_test(node(5)).1, None);

    // Now node 4 lands a page AND its round fails on the peer (so `counted == false`,
    // `own_fault == false`, peer enters back-off), then a missed turn occurs past `WAIT`:
    // R-1 releases node 4 and counts the release for H!
    let t_move = t0 + Duration::from_secs(2);
    stalls.set_hold_clock_for_test(Some(t_move));
    stalls.note_a_round_for_test(Some(node(4)), true);
    stalls.move_pull_for_test(node(4));
    stalls.round_ended(at(4), Some(&members), &refused_dial());
    assert_eq!(
        stalls.hold_flags_for_test(node(4)),
        Some((false, false)),
        "D58 premise: counted is false and no own_fault just before release"
    );
    let t_rel = t_move + WAIT + Duration::from_secs(5);
    stalls.set_hold_clock_for_test(Some(t_rel));
    stalls.turn_missed(node(4));
    let rel = stalls.check_r1_release(WAIT).expect("D58: R-1 releases node 4");
    assert_eq!(rel.peer, node(4));
    assert!(rel.count_for_h, "D58: release counts for H");

    // H reads the released pull as STALLED at once!
    let (_moving, stalled) = stalls.held_pulls(Some(&members.node_ids()), WAIT, t_rel);
    assert!(
        stalled.iter().any(|s| s.peer == node(4)),
        "D58: H must read the released pull as stalled at once"
    );

    // Leg 2: node 4 is now COOLING (still held in `snapshots`): with every fanout slot carried,
    // SP gives node 4 NO contact at all during cooldown!
    let res_cool = choose_contacts_with_reservation(
        &all_peers,
        &draining,
        &deferred,
        &mut tracker,
        &mut stalls,
        Some(&members.node_ids()),
        &listed,
        &mut health,
        FANOUT,
        SYNC_INTERVAL,
        t_rel + Duration::from_secs(1),
    );
    assert_ne!(res_cool.contacts.pull, Some(at(4)), "D58: cooling pull excluded from SP");
    assert!(
        !res_cool.contacts.queue.contains(&at(4)),
        "D58: no contact with cooling peer while fanout is carried"
    );
    assert!(
        !res_cool.contacts.missed.contains(&node(4)),
        "D58: cooling pull gets no missed-turn record"
    );

    // Leg 3: once node 5 becomes the planner's active pull, SP gives node 5 its pull contact.
    assert!(stalls.whole_pull_gate_mut().take_gate_for_first_page(
        node(5),
        PlannedPullKind::Register,
        t_rel + Duration::from_secs(2)
    ));
    let res_active5 = choose_contacts_with_reservation(
        &all_peers,
        &draining,
        &deferred,
        &mut tracker,
        &mut stalls,
        Some(&members.node_ids()),
        &listed,
        &mut health,
        FANOUT,
        SYNC_INTERVAL,
        t_rel + Duration::from_secs(2),
    );
    assert_eq!(
        res_active5.contacts.pull,
        Some(at(5)),
        "D58: once active, node 5 gets SP's added contact"
    );
}

#[test]
fn rotation_pick_of_an_excluded_pull_stays_ordinary_and_active_pull_is_last() {
    // 5 peers, fanout = 3, 0 carried (free slots).
    // Node 4 is the active planned pull; node 1 is a waiting (excluded) D pull whose cursor
    // is held. Rotation picks peers 1, 2, 3 (picking excluded node 1, NOT active node 4).
    let (members, listed) = members_of(&[(1, 1), (2, 2), (3, 3), (4, 4), (5, 5)]);
    let all_peers = addrs(&[1, 2, 3, 4, 5]);
    let mut health = PeerHealth::new(FANOUT, SYNC_INTERVAL);
    let mut stalls = PeerStalls::new();
    let mut tracker = CarriedTracker::default();
    let t0 = Instant::now();

    start_active_pull(&mut stalls, node(4), at(4), PlannedPullKind::Register, Some(&members), t0);
    stalls.hold_a_pull_for_test(node(1), None);
    stalls.whole_pull_gate_mut().enqueue(node(1), PlannedPullKind::Register, [fact(9, 1)]);

    let res = choose_contacts_with_reservation(
        &all_peers,
        &BTreeSet::new(),
        &BTreeSet::new(),
        &mut tracker,
        &mut stalls,
        Some(&members.node_ids()),
        &listed,
        &mut health,
        FANOUT,
        SYNC_INTERVAL,
        t0 + Duration::from_secs(1),
    );
    assert!(
        res.contacts.queue.contains(&at(1)),
        "D64 premise: rotation picked excluded pull's peer 1"
    );
    assert!(
        !res.contacts.queue.contains(&at(4)),
        "D64 premise: rotation did not pick active pull's peer 4"
    );
    assert_eq!(
        res.contacts.pull,
        Some(at(4)),
        "D64: active pull gets the tick's pull contact (run LAST, after ordinary queue)"
    );
    assert!(res.contacts.added, "D64: active pull added beyond rotation");
    // Excluded peer 1 is in `queue` (ordinary contact -> deferral open, run ahead of `pull`)!
    assert_ne!(res.contacts.pull, Some(at(1)), "D64: excluded peer's rotation pick stays ordinary");
}

// ---------------------------------------------------------------------------
// D59 & D60: R-1 needs an attempt (not clock alone); missed turn counts, stale records do not
// ---------------------------------------------------------------------------

#[test]
fn r1_needs_an_attempt_not_the_clock_alone() {
    let (members, _) = members_of(&[(1, 1)]);
    let t0 = Instant::now();
    let mut stalls = PeerStalls::new();
    start_active_pull(&mut stalls, node(1), at(1), PlannedPullKind::Register, Some(&members), t0);

    // Advance past `WAIT` with NO round without move and NO missed turn (waiting for its turn
    // behind other held pulls): MUST NOT release!
    let late = t0 + WAIT + Duration::from_secs(30);
    stalls.set_hold_clock_for_test(Some(late));
    assert!(
        stalls.check_r1_release(WAIT).is_none(),
        "D59: waiting for a turn past the wait must not release without an attempt"
    );
    assert!(stalls.whole_pull_gate().active().is_some());
}

#[test]
fn r1_counts_a_missed_turn_as_an_attempt_and_ignores_stale_attempts_before_last_move() {
    let (members, _) = members_of(&[(1, 1)]);
    let t0 = Instant::now();

    // Leg 1: last round landed a page and then failed on peer (`counted == false`, no round
    // ended without moving it since `moved_at`); peer is in back-off -> SP records `turn_missed`
    // past `WAIT` -> R-1 releases!
    let mut stalls = PeerStalls::new();
    start_active_pull(&mut stalls, node(1), at(1), PlannedPullKind::Register, Some(&members), t0);
    let t_move = t0 + Duration::from_secs(1);
    stalls.set_hold_clock_for_test(Some(t_move));
    stalls.note_a_round_for_test(Some(node(1)), true);
    stalls.move_pull_for_test(node(1));
    stalls.round_ended(at(1), Some(&members), &refused_dial());
    let snap = stalls.pull_hold_snapshot(node(1)).unwrap();
    assert!(
        !snap.had_attempt_since_move(),
        "D60 premise: no round ended without moving it since last move"
    );
    let t_miss = t_move + WAIT + Duration::from_secs(5);
    stalls.set_hold_clock_for_test(Some(t_miss));
    stalls.turn_missed(node(1));
    assert!(
        stalls.check_r1_release(WAIT).is_some(),
        "D60: missed turn in back-off counts as an attempt and releases"
    );

    // Leg 2: pull gets a missed-turn record, THEN lands a page (moves), then is
    // past `WAIT` with NO new turn: MUST NOT release!
    let mut stalls = PeerStalls::new();
    start_active_pull(&mut stalls, node(1), at(1), PlannedPullKind::Register, Some(&members), t0);
    stalls.set_hold_clock_for_test(Some(t0 + Duration::from_secs(10)));
    stalls.turn_missed(node(1));
    let t_land = t0 + Duration::from_secs(20);
    stalls.set_hold_clock_for_test(Some(t_land));
    stalls.move_pull_for_test(node(1));
    stalls.set_hold_clock_for_test(Some(t_land + WAIT + Duration::from_secs(30)));
    assert!(
        stalls.check_r1_release(WAIT).is_none(),
        "D60 leg 4: missed turn older than last movement must not trigger release"
    );

    // Leg 3 (twin on D's round record): pull gets an old failed round, THEN lands a page,
    // then is past `WAIT` with no new attempt: MUST NOT release!
    let mut stalls = PeerStalls::new();
    start_active_pull(&mut stalls, node(1), at(1), PlannedPullKind::Register, Some(&members), t0);
    stalls.set_hold_clock_for_test(Some(t0 + Duration::from_secs(10)));
    stalls.note_a_round_for_test(Some(node(1)), true);
    stalls.round_ended(at(1), Some(&members), &refused_dial());
    let t_land = t0 + Duration::from_secs(20);
    stalls.set_hold_clock_for_test(Some(t_land));
    stalls.move_pull_for_test(node(1));
    stalls.set_hold_clock_for_test(Some(t_land + WAIT + Duration::from_secs(30)));
    assert!(
        stalls.check_r1_release(WAIT).is_none(),
        "D60 leg 5: failed round older than last movement must not trigger release"
    );
}

// ---------------------------------------------------------------------------
// D61 (legs a–f), D62 (dial newest_epoch seam), D63 (no member list)
// ---------------------------------------------------------------------------

#[test]
fn r1_release_for_h_reads_newest_h_attributed_round_across_all_d61_legs() {
    let (members, _) = members_of(&[(1, 1)]);
    let live = members.node_ids();
    let t0 = Instant::now();

    // (a) Reached own-storage failure -> release does NOT count for H (peer NOT stalled).
    let mut stalls = PeerStalls::new();
    start_active_pull(&mut stalls, node(1), at(1), PlannedPullKind::Register, Some(&members), t0);
    let t1 = t0 + WAIT + Duration::from_secs(5);
    stalls.set_hold_clock_for_test(Some(t1));
    stalls.note_a_round_for_test(Some(node(1)), true);
    stalls.round_ended(at(1), Some(&members), &local_failure());
    assert_eq!(stalls.hold_flags_for_test(node(1)), Some((false, true)), "D61(a) premise");
    let rel = stalls.check_r1_release(WAIT).expect("D61(a): gate released");
    assert!(!rel.count_for_h, "D61(a): reached own failure must not count for H");
    let (moving, stalled) = stalls.held_pulls(Some(&live), WAIT, t1);
    assert!(moving && stalled.is_empty(), "D61(a): H reads pull as moving");

    // (b) Reached own failure, then missed turn in back-off -> release STILL does NOT count
    // (newest ROUND is own failure, missed turn is not a round).
    let mut stalls = PeerStalls::new();
    start_active_pull(&mut stalls, node(1), at(1), PlannedPullKind::Register, Some(&members), t0);
    stalls.set_hold_clock_for_test(Some(t0 + Duration::from_secs(5)));
    stalls.note_a_round_for_test(Some(node(1)), true);
    stalls.round_ended(at(1), Some(&members), &local_failure());
    let t_miss = t0 + WAIT + Duration::from_secs(10);
    stalls.set_hold_clock_for_test(Some(t_miss));
    stalls.turn_missed(node(1));
    assert_eq!(stalls.hold_flags_for_test(node(1)), Some((false, true)), "D61(b) premise");
    let rel = stalls.check_r1_release(WAIT).expect("D61(b): gate released at missed turn");
    assert!(!rel.count_for_h, "D61(b): missed turn does not override own-failure round");
    let (moving, stalled) = stalls.held_pulls(Some(&live), WAIT, t_miss);
    assert!(moving && stalled.is_empty(), "D61(b): H reads pull as moving");

    // (c) Peer failure counted, THEN reached own-failure round (clears counted), then release:
    // NOT counted.
    let mut stalls = PeerStalls::new();
    start_active_pull(&mut stalls, node(1), at(1), PlannedPullKind::Register, Some(&members), t0);
    stalls.set_hold_clock_for_test(Some(t0 + Duration::from_secs(5)));
    stalls.note_a_round_for_test(Some(node(1)), true);
    stalls.round_ended(at(1), Some(&members), &refused_dial());
    assert_eq!(stalls.hold_flags_for_test(node(1)), Some((true, false)), "D61(c) peer counted");
    let t_own = t0 + WAIT + Duration::from_secs(5);
    stalls.set_hold_clock_for_test(Some(t_own));
    stalls.note_a_round_for_test(Some(node(1)), true);
    stalls.round_ended(at(1), Some(&members), &local_failure());
    assert_eq!(stalls.hold_flags_for_test(node(1)), Some((false, true)), "D61(c) premise");
    let rel = stalls.check_r1_release(WAIT).expect("D61(c): gate released");
    assert!(!rel.count_for_h);
    let (moving, stalled) = stalls.held_pulls(Some(&live), WAIT, t_own);
    assert!(moving && stalled.is_empty(), "D61(c): H reads pull as moving");

    // (d) Reached own failure, THEN a round that reaches peer and ends `Ok` having asked no
    // page (out-of-step round): `own_fault` empty and `counted` false just before release ->
    // release COUNTS and peer IS stalled!
    let mut stalls = PeerStalls::new();
    start_active_pull(&mut stalls, node(1), at(1), PlannedPullKind::Register, Some(&members), t0);
    stalls.set_hold_clock_for_test(Some(t0 + Duration::from_secs(5)));
    stalls.note_a_round_for_test(Some(node(1)), true);
    stalls.round_ended(at(1), Some(&members), &local_failure());
    let t_ok = t0 + WAIT + Duration::from_secs(5);
    stalls.set_hold_clock_for_test(Some(t_ok));
    stalls.note_a_round_for_test(Some(node(1)), false);
    stalls.round_ended(at(1), Some(&members), &ok_round());
    assert_eq!(
        stalls.hold_flags_for_test(node(1)),
        Some((false, false)),
        "D61(d) premise: own_fault empty and counted false just before release"
    );
    let rel = stalls.check_r1_release(WAIT).expect("D61(d): gate released");
    assert!(rel.count_for_h, "D61(d): clean round after own failure lets release count");
    let (_moving, stalled) = stalls.held_pulls(Some(&live), WAIT, t_ok);
    assert_eq!(stalled.len(), 1, "D61(d): released peer is stalled");

    // (e) Own failure, then refused dial to LISTED peer -> stalled.
    let mut stalls = PeerStalls::new();
    start_active_pull(&mut stalls, node(1), at(1), PlannedPullKind::Register, Some(&members), t0);
    stalls.set_hold_clock_for_test(Some(t0 + Duration::from_secs(5)));
    stalls.note_a_round_for_test(Some(node(1)), true);
    stalls.round_ended(at(1), Some(&members), &local_failure());
    let t_ref = t0 + WAIT + Duration::from_secs(5);
    stalls.set_hold_clock_for_test(Some(t_ref));
    stalls.note_a_round_for_test(None, false);
    stalls.round_ended(at(1), Some(&members), &refused_dial());
    let rel = stalls.check_r1_release(WAIT).expect("D61(e): gate released");
    assert!(rel.count_for_h);
    let (_moving, stalled) = stalls.held_pulls(Some(&live), WAIT, t_ref);
    assert_eq!(stalled.len(), 1, "D61(e): stalled");

    // (f) No own failure, refused dial to LISTED peer -> stalled.
    let mut stalls = PeerStalls::new();
    start_active_pull(&mut stalls, node(1), at(1), PlannedPullKind::Register, Some(&members), t0);
    let t_ref = t0 + WAIT + Duration::from_secs(5);
    stalls.set_hold_clock_for_test(Some(t_ref));
    stalls.note_a_round_for_test(None, false);
    stalls.round_ended(at(1), Some(&members), &refused_dial());
    let rel = stalls.check_r1_release(WAIT).expect("D61(f): gate released");
    assert!(rel.count_for_h);
    let (_moving, stalled) = stalls.held_pulls(Some(&live), WAIT, t_ref);
    assert_eq!(stalled.len(), 1, "D61(f): stalled");
}

#[tokio::test]
async fn r1_release_after_own_failure_before_reach_on_dial_newest_epoch_keeps_pull_moving() {
    // D62: real handshake through `open_handshake` with `fail_dial_newest_epoch` armed fails
    // locally BEFORE reaching the peer (`round.reached == None`, `own_fault == false`,
    // `counted == false`): R-1 releases the gate and H reads the pull as MOVING!
    let d1 = tempfile::tempdir().unwrap();
    let d2 = tempfile::tempdir().unwrap();
    let dialler = Engine::open(&d1.path().join("kimmy.redb")).unwrap();
    let responder = Engine::open(&d2.path().join("kimmy.redb")).unwrap();
    let peer = responder.node_id();
    let members = Members::default();
    members.insert_for_test(at(1), peer);
    let live = members.node_ids();

    let t0 = Instant::now();
    let mut stalls = PeerStalls::new();
    start_active_pull(&mut stalls, peer, at(1), PlannedPullKind::Register, Some(&members), t0);

    // Arm the test-only seam that fails the dial's `newest_epoch` read alone!
    let _fault = test_hooks::fail_dial_newest_epoch(peer);
    let (mut client, mut server) = tokio::io::duplex(MAX_FRAME);
    let secret = "shared-secret";
    let binding = b"tls-exporter";
    let srv = tokio::spawn(async move {
        let _ = accept_handshake(&responder, &mut server, secret, binding, None).await;
    });
    let dial_res = open_handshake(&dialler, &mut client, secret, binding).await;
    let _ = srv.await;
    let err = dial_res.expect_err("D62 premise: dial newest_epoch seam fails locally");
    assert!(matches!(err, ProtocolError::Local(_)), "D62 premise: dial fault is Local: {err:?}");

    // Feed the failed dial into `round_ended` with `reached == None` (failed before reach!).
    let t_fail = t0 + WAIT + Duration::from_secs(5);
    stalls.set_hold_clock_for_test(Some(t_fail));
    stalls.note_a_round_for_test(None, false);
    stalls.round_ended(at(1), Some(&members), &Err(err));
    assert_eq!(
        stalls.hold_flags_for_test(peer),
        Some((false, false)),
        "D62 premise: own_fault is empty (never reached) and counted is false just before release"
    );

    let rel = stalls.check_r1_release(WAIT).expect("D62: gate released");
    assert!(
        !rel.count_for_h,
        "D62: own failure before reach must NOT count release for H (even with own_fault empty)"
    );
    let (moving, stalled) = stalls.held_pulls(Some(&live), WAIT, t_fail);
    assert!(moving && stalled.is_empty(), "D62: H reads released pull as moving");
}

#[test]
fn r1_release_without_member_list_does_not_attribute_refused_dial_to_h() {
    // D63: NO member list (`members == None`). Pull has a reached own failure (`own_fault`
    // stands, `counted == false`), then a refused dial to its kept address `at(1)`:
    // R-1 attributes the refused dial via `hold.dialled` (releases the gate), while H does
    // NOT attribute a refused dial to `hold.dialled` without a member list -> H reads the
    // released pull as MOVING!
    let t0 = Instant::now();
    let mut stalls = PeerStalls::new();
    start_active_pull(&mut stalls, node(1), at(1), PlannedPullKind::Register, None, t0);

    stalls.set_hold_clock_for_test(Some(t0 + Duration::from_secs(5)));
    stalls.note_a_round_for_test(Some(node(1)), true);
    stalls.round_ended(at(1), None, &local_failure());

    let t_ref = t0 + WAIT + Duration::from_secs(10);
    stalls.set_hold_clock_for_test(Some(t_ref));
    stalls.note_a_round_for_test(None, false);
    stalls.round_ended(at(1), None, &refused_dial());
    assert_eq!(
        stalls.hold_flags_for_test(node(1)),
        Some((false, true)),
        "D63 premise: own_fault stands and counted is false just before release"
    );

    let rel = stalls.check_r1_release(WAIT).expect("D63: R-1 releases via kept dialled address");
    assert!(
        !rel.count_for_h,
        "D63: refused dial without member list is not H-attributed, so own failure still withholds"
    );
    let (moving, stalled) = stalls.held_pulls(None, WAIT, t_ref);
    assert!(moving && stalled.is_empty(), "D63: H reads pull as moving");
}

// ---------------------------------------------------------------------------
// Q-D silence clock & test hold switch
// ---------------------------------------------------------------------------

#[test]
fn silence_clock_lapses_for_listed_or_unlisted_and_test_hold_blocks_starts() {
    let t0 = Instant::now();
    let mut stalls = PeerStalls::new();
    let gate = stalls.whole_pull_gate_mut();
    gate.set_silence_grace_for_test(Duration::from_secs(30));

    // Q-D silence clock runs in time whether peer is listed or unlisted, cleared on answer.
    gate.note_candidate_silent(node(1), t0);
    assert!(!gate.is_candidate_silent_past_grace(node(1), t0 + Duration::from_secs(29)));
    assert!(gate.is_candidate_silent_past_grace(node(1), t0 + Duration::from_secs(30)));
    gate.record_peer_answered(node(1));
    assert!(!gate.is_candidate_silent_past_grace(node(1), t0 + Duration::from_secs(60)));

    // Test hold switch blocks Register and ReplayBeyondHorizon starts cleanly.
    gate.enqueue(node(2), PlannedPullKind::Register, [fact(1, 2)]);
    gate.enqueue(node(3), PlannedPullKind::ReplayBeyondHorizon, []);
    gate.set_hold_planned_pulls_for_test(true);
    assert!(gate.planned_pulls_held_for_test());
    assert!(!gate.may_start(node(2), PlannedPullKind::Register, t0));
    assert!(!gate.may_start(node(3), PlannedPullKind::ReplayBeyondHorizon, t0));
    gate.set_hold_planned_pulls_for_test(false);
    assert!(gate.may_start(node(2), PlannedPullKind::Register, t0));
    assert!(gate.may_start(node(3), PlannedPullKind::ReplayBeyondHorizon, t0));
}
