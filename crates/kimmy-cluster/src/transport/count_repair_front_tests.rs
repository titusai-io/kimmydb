//! What a peer writes while a count repair against it goes on (ADR-324): it arrives beside the repair, the repair ends
//! though the peer never stops writing, and neither claims an entry this member does not have.

use super::*;
use kimmy_core::DocId;

const SECRET: &str = "a-count-repair-front-secret";
/// The document that is missing here and that no pull brings.
const LOST: i64 = 1_000_000;

/// Two members on a listener. `a` has written `before` documents and all of them are here; then [`LOST`], which this
/// member counts as had and does not have; then nothing.
struct Pair {
    a: Arc<Engine>,
    b: Option<Engine>,
    addr: SocketAddr,
    collection: CollectionId,
    created: Hlc,
    stalls: PeerStalls,
    _a_dir: tempfile::TempDir,
    b_dir: tempfile::TempDir,
}

impl Pair {
    fn b(&self) -> &Engine {
        self.b.as_ref().unwrap()
    }

    fn write(&self, ids: std::ops::Range<i64>) {
        write(&self.a, ids);
    }

    async fn round(&mut self, probe: Option<DivergenceProbe>) -> SyncOutcome {
        self.try_round(probe).await.unwrap()
    }

    async fn try_round(
        &mut self,
        probe: Option<DivergenceProbe>,
    ) -> Result<SyncOutcome, ProtocolError> {
        self.stalls.tick_opened();
        let b = self.b.as_ref().unwrap();
        sync_once_with(b, self.addr, SECRET, probe, &mut self.stalls).await
    }

    /// What the peer writes to a collection this member counts as had and has no record of: every pull stops there.
    fn write_to_a_collection_that_is_not_here(&self) {
        let other = self.a.create_collection("shop", "other").unwrap();
        self.b().absorb_witnessed(&self.a.witnessed_vector().unwrap()).unwrap();
        self.a.insert(&other, bson::doc! { "_id": 1 }).unwrap();
        assert!(self.b().get_collection("shop", "other").is_err(), "premise");
    }

    fn repairs(&mut self) -> &mut Repairs {
        self.stalls.repairs.get_mut(&self.a.node_id()).unwrap()
    }

    /// Where the replay under way asks from next.
    fn replays_from(&mut self) -> Hlc {
        match self.repairs().active {
            Some((_, Repair::Replay { from })) => from,
            other => panic!("premise: a replay is under way: {other:?}"),
        }
    }

    /// Pull until this member has processed all `a` had.
    async fn level(&mut self) {
        let all = self.a.witnessed_vector().unwrap();
        for _ in 0..32 {
            self.round(None).await;
            if self.b().witnessed_vector().unwrap().behind(&all).is_none() {
                return;
            }
        }
        panic!("premise: the pull does not end");
    }

    fn plan_replay(&mut self) {
        let repair = Repair::Replay { from: self.created };
        assert!(self.stalls.plan_repair(self.a.node_id(), self.collection, repair));
    }

    fn plan(&mut self, snapshot: bool) {
        if snapshot {
            let peer = self.a.node_id();
            assert!(self.stalls.plan_repair(peer, self.collection, Repair::Snapshot));
        } else {
            self.plan_replay();
        }
    }

    fn repairing(&self) -> bool {
        self.stalls.repairing(self.a.node_id())
    }

    fn holds(&self, id: i64) -> bool {
        holds(self.b(), id)
    }

    /// The entries of `a` this member counts as had and has no document of.
    fn claimed_and_not_held(&self) -> Vec<i64> {
        let had = self.b().witnessed_vector().unwrap();
        let mut from = Hlc::ZERO;
        let mut lacks = std::collections::BTreeSet::new();
        loop {
            let scope = kimmy_storage::WalkScope::Background;
            let window = self.a.entries_for_peer(from, MAX_BATCH, scope).unwrap();
            for entry in &window.entries {
                if let Some(DocId::Int64(id)) = &entry.doc_id
                    && entry.stamp.hlc <= had.get(entry.stamp.origin())
                    && !self.holds(*id)
                {
                    lacks.insert(*id);
                }
            }
            if window.exhausted {
                return lacks.into_iter().collect();
            }
            from = window.entries.last().unwrap().stamp.hlc;
        }
    }
}

fn write(engine: &Engine, ids: std::ops::Range<i64>) {
    let orders = engine.get_collection("shop", "orders").unwrap();
    for chunk in ids.collect::<Vec<_>>().chunks(512) {
        engine
            .insert_many(&orders, chunk.iter().map(|i| bson::doc! { "_id": *i }).collect())
            .unwrap();
    }
}

fn holds(engine: &Engine, id: i64) -> bool {
    let orders = engine.get_collection("shop", "orders").unwrap();
    engine.get(&orders, &DocId::Int64(id)).unwrap().is_some()
}

async fn a_member_that_lost_a_document(before: i64) -> Pair {
    let (a_dir, b_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = Arc::new(Engine::open(&a_dir.path().join("kimmy.redb")).unwrap());
    let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(serve(Arc::clone(&a), listener, SECRET.into()));
    let orders = a.create_collection("shop", "orders").unwrap();
    let mut pair = Pair {
        a,
        b: Some(b),
        addr,
        collection: orders.id,
        created: orders.created,
        stalls: PeerStalls::new(),
        _a_dir: a_dir,
        b_dir,
    };
    pair.write(0..before);
    pair.level().await;
    pair.write(LOST..LOST + 1);
    pair.b().absorb_witnessed(&pair.a.witnessed_vector().unwrap()).unwrap();
    pair.round(None).await;
    assert_eq!(pair.claimed_and_not_held(), [LOST], "premise: lost, and no pull brings it");
    pair
}

/// The case of the unit: a replay over five windows, and one new document of the peer for each round.
#[tokio::test]
async fn what_the_peer_writes_during_a_replay_arrives_with_the_next_round() {
    let mut pair = a_member_that_lost_a_document(4 * MAX_BATCH as i64 + 100).await;
    pair.plan_replay();
    let mut rounds = 0;
    while pair.repairing() {
        rounds += 1;
        assert!(rounds <= 8, "the replay does not end");
        let new = 2_000_000 + rounds;
        pair.write(new..new + 1);
        let outcome = pair.round(None).await;
        assert!(outcome.repairing && outcome.count_repair, "round {rounds}: {outcome:?}");
        assert!(pair.holds(new), "round {rounds}: the peer's new document waits for the replay");
        assert_eq!(outcome.truncated, pair.repairing(), "round {rounds}: {outcome:?}");
    }
    assert!(rounds >= 5, "premise: the replay took more than a round: {rounds}");
    assert!(pair.holds(LOST), "and the replay brought what was lost");
    assert_eq!(pair.claimed_and_not_held(), Vec::<i64>::new());
}

/// The other way round: a peer that writes more than a window for each round does not keep the replay from its end, and
/// in no round does this member count as had what it does not have, the lost document apart.
#[tokio::test]
async fn a_replay_ends_though_the_peer_writes_more_than_a_window_a_round() {
    let mut pair = a_member_that_lost_a_document(3 * MAX_BATCH as i64).await;
    pair.plan_replay();
    let mut rounds = 0;
    while pair.repairing() {
        rounds += 1;
        assert!(rounds <= 6, "the replay does not end while the peer writes");
        let new = 2_000_000 + rounds * 10_000;
        pair.write(new..new + MAX_BATCH as i64 + 100);
        pair.round(None).await;
        assert!(pair.holds(new), "round {rounds}: what the peer wrote first is not here");
        let lacks = pair.claimed_and_not_held();
        assert!(lacks.is_empty() || lacks == [LOST], "round {rounds}: counted as had: {lacks:?}");
    }
    assert!(pair.holds(LOST), "and it brought what was lost");
    pair.level().await;
    assert_eq!(pair.claimed_and_not_held(), Vec::<i64>::new());
}

/// The peer takes in another member's older writes while the replay is past their stamps, more than one window of them.
/// The replay's window ends far above them; it must not count them as had. With a restart of this member in the middle.
#[tokio::test]
async fn a_replay_claims_none_of_the_older_writes_its_peer_takes_in_meanwhile() {
    let mut pair = a_member_that_lost_a_document(10).await;
    let c_dir = tempfile::tempdir().unwrap();
    let c = Engine::open(&c_dir.path().join("kimmy.redb")).unwrap();
    sync_once_with(&c, pair.addr, SECRET, None, &mut PeerStalls::new()).await.unwrap();
    write(&c, 3_000_000..3_000_000 + 3 * MAX_BATCH as i64);
    std::thread::sleep(Duration::from_millis(5));
    pair.write(10..5 * MAX_BATCH as i64);
    pair.level().await;
    assert_eq!(pair.claimed_and_not_held(), [LOST], "premise");
    pair.b().absorb_witnessed(&pair.a.witnessed_vector().unwrap()).unwrap();

    // From above the lost document, so that it stays lost until the replay is planned again.
    let first = pair.a.entries_for_peer(Hlc::ZERO, 200, kimmy_storage::WalkScope::Background);
    let from = first.unwrap().entries.last().unwrap().stamp.hlc;
    let repair = Repair::Replay { from };
    assert!(pair.stalls.plan_repair(pair.a.node_id(), pair.collection, repair));
    for _ in 0..2 {
        pair.round(None).await;
    }
    assert!(pair.repairing(), "premise: the replay is in the middle");
    loop {
        let window =
            c.entries_for_peer(Hlc::ZERO, usize::MAX, kimmy_storage::WalkScope::Background);
        pair.a.apply_batch(&window.unwrap().entries).unwrap();
        if holds(&pair.a, 3_000_000 + 3 * MAX_BATCH as i64 - 1) {
            break;
        }
    }
    pair.round(None).await;
    assert_eq!(pair.claimed_and_not_held(), [LOST], "after a round beside the replay");

    // A restart in the middle: the position is on disk, the replay is forgotten.
    drop(pair.b.take());
    pair.b = Some(Engine::open(&pair.b_dir.path().join("kimmy.redb")).unwrap());
    pair.stalls = PeerStalls::new();
    assert_eq!(pair.claimed_and_not_held(), [LOST], "after a restart");
    pair.level().await;
    assert_eq!(pair.claimed_and_not_held(), [LOST], "and what else was new is here");

    // The finding still stands, and is repaired from the start of the collection.
    pair.plan_replay();
    for _ in 0..12 {
        pair.round(None).await;
    }
    assert!(!pair.repairing(), "the replay ends");
    assert_eq!(pair.claimed_and_not_held(), Vec::<i64>::new());
}

/// A refused replay, or a collection taken as a snapshot, goes on over rounds of one page here. What the peer writes
/// arrives beside it all the same.
#[tokio::test]
async fn what_the_peer_writes_during_a_scoped_snapshot_arrives_with_the_next_round() {
    new_documents_arrive_beside_a_snapshot(false).await;
}

/// The same for a collection the peer lists and this member does not: the first ask is a round of its own, and the
/// pages after it go beside the pull.
#[tokio::test]
async fn what_the_peer_writes_during_the_snapshot_of_an_unheld_collection_arrives_with_the_next_round()
 {
    new_documents_arrive_beside_a_snapshot(true).await;
}

async fn new_documents_arrive_beside_a_snapshot(unheld: bool) {
    let mut pair = a_member_that_lost_a_document(4 * MAX_BATCH as i64).await;
    let (peer, collection) = (pair.a.node_id(), pair.collection);
    assert!(if unheld {
        pair.stalls.plan_existence_repair(peer, collection)
    } else {
        pair.stalls.plan_repair(peer, collection, Repair::Snapshot)
    });
    let mut rounds = 0;
    while rounds == 0 || pair.repairing() {
        rounds += 1;
        assert!(rounds <= 64, "the snapshot does not end");
        let new = 2_000_000 + rounds;
        pair.write(new..new + 1);
        pair.stalls.tick_opened();
        let (mut stream, node, _) = dial_claimed(pair.b(), pair.addr, SECRET, None).await.unwrap();
        // No time for more than the page that is in hand.
        let limit = SNAPSHOT_PAGE_RESERVE;
        let b = pair.b.as_ref().unwrap();
        sync_over_within(b, &mut stream, pair.addr, node, None, &mut pair.stalls, limit)
            .await
            .unwrap();
        let first_ask = unheld && rounds == 1;
        assert!(
            first_ask || pair.holds(new),
            "round {rounds}: the peer's new document waits for the snapshot"
        );
    }
    assert!(rounds >= 5, "premise: the snapshot took more than a round: {rounds}");
    assert!(pair.holds(LOST), "and it brought what was lost");
}

fn probe_of(engine: &Engine, id: CollectionId) -> Option<DivergenceProbe> {
    let (vector, mine_count) = engine.count_probe_reading(id).unwrap();
    Some(DivergenceProbe { id, mine_count, mine_at: Some(vector) })
}

/// A replay planned for a member that was only behind: nothing is lost here, and the check of the first round says so.
#[tokio::test]
async fn a_replay_that_is_not_needed_ends_with_the_first_check_that_finds_the_two_the_same() {
    let mut pair = a_member_that_lost_a_document(4 * MAX_BATCH as i64).await;
    pair.stalls.digest_capable.insert(pair.a.node_id());
    // The loss is real at first: the check runs, and does not end the replay.
    pair.plan_replay();
    let probe = probe_of(pair.b(), pair.collection);
    let outcome = pair.round(probe).await;
    assert!(outcome.digest.is_some(), "premise: checked beside the replay: {outcome:?}");
    assert!(pair.repairing(), "the two differ and the replay goes on");
    // The document comes by another way.
    let lost = pair.a.entries_for_peer(Hlc::ZERO, usize::MAX, kimmy_storage::WalkScope::Background);
    let lost: Vec<_> = lost
        .unwrap()
        .entries
        .into_iter()
        .filter(|entry| entry.doc_id == Some(DocId::Int64(LOST)))
        .collect();
    pair.b().apply_batch(&lost).unwrap();
    assert_eq!(pair.claimed_and_not_held(), Vec::<i64>::new(), "premise");
    pair.write(2_000_000..2_000_001);
    let probe = probe_of(pair.b(), pair.collection);
    let outcome = pair.round(probe).await;
    assert!(!pair.repairing(), "the two hold the same, and the replay goes on: {outcome:?}");
    assert!(pair.holds(2_000_000));
}

/// A member that is behind what its peer still has in its log takes the peer's whole state with the pull. What the repair
/// was for is in it, and the repair ends with the round.
#[tokio::test]
async fn a_repair_ends_where_the_pull_before_it_took_the_peers_whole_state() {
    let mut pair = a_member_that_lost_a_document(100).await;
    pair.write(2_000_000..2_000_100);
    let later = kimmy_storage::physical_now_ms() + 1_000_000_000;
    let nothing = kimmy_storage::RetentionPolicy::new(0, u64::MAX);
    pair.a.collect_garbage_at(later, nothing).unwrap();
    pair.plan_replay();
    // The peer's state is one page. A second ask, for the repair, would be answered with a fault.
    let _one_page = crate::loop_seam::PagesThenFaults::of(pair.a.node_id(), 1);
    let outcome = pair.round(None).await;
    assert!(outcome.repairing, "premise: a round of the repair: {outcome:?}");
    assert!(pair.holds(LOST) && pair.holds(2_000_099), "the peer's state is here");
    assert!(!pair.repairing(), "and the repair is not made again on top of it");
}

/// The collection under a replay is the one that every second tick compares, whichever the rotation has got to, and the
/// rotation goes on from where it was.
#[test]
fn every_second_tick_of_a_replay_compares_its_collection() {
    let (p, q) = (NodeId::from_bytes([1; 16]), NodeId::from_bytes([2; 16]));
    let mut stalls = PeerStalls::new();
    assert_eq!(stalls.probe_of_a_replay(), None, "no replay");
    for (peer, collection) in [(p, 5), (q, 7)] {
        let repair = Repair::Replay { from: Hlc::ZERO };
        assert!(stalls.plan_repair(peer, CollectionId(collection), repair));
        assert_eq!(stalls.repair_due(peer, false), Some((CollectionId(collection), repair)));
    }
    let named: Vec<_> = (0..4).map(|_| stalls.probe_of_a_replay().map(|c| c.0)).collect();
    assert_eq!(named, [Some(5), None, Some(7), None]);

    let mut tracker = kimmy_storage::DivergenceTracker::new();
    let held: BTreeSet<_> = (1..=3).map(CollectionId).collect();
    let mut probed = |named: Option<u64>| {
        tracker.name_probe(named.map(CollectionId));
        tracker.advance_probe(&held).map(|c| c.0)
    };
    let of = [probed(None), probed(Some(3)), probed(None), probed(Some(9)), probed(None)];
    assert_eq!(of, [Some(1), Some(3), Some(2), Some(3), Some(1)], "9 is not held here");
}

/// In the loop, a contact that does two windows of a replay and ends in the middle of it. The check came with the first
/// pull, the last one makes none, and the contact is still one with a check.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_contact_that_ends_in_the_middle_of_a_replay_reports_the_check_of_its_first_pull() {
    let mut pair = a_member_that_lost_a_document(5 * MAX_BATCH as i64).await;
    let b = Arc::new(pair.b.take().unwrap());
    let watch = crate::loop_seam::Watch::of(b.node_id(), None);
    watch.set_drain_pulls(Some(2));
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<crate::RoundReport>();
    let mut config = crate::ReplicationConfig::new(
        vec![crate::SeedSource::Static(vec![pair.addr])],
        SECRET.into(),
        "127.0.0.1:1".parse().unwrap(),
    );
    config.sync_interval = Duration::from_millis(100);
    config.discovery_interval = Duration::from_millis(100);
    config.divergence_repair = false;
    config.on_round = Some(Arc::new(move |report| {
        let _ = tx.send(report);
    }));
    let looping = tokio::spawn(crate::replicate(Arc::clone(&b), config));
    let middle = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let report = rx.recv().await.expect("the loop goes on");
            if report.repair_rounds > 0 {
                break report;
            }
        }
    });
    let report = middle.await.expect("no replay");
    looping.abort();
    let budget = report.pulls.contacts[crate::ContactEnd::Budget.slot()];
    assert_eq!((report.repair_rounds, budget), (2, 1), "premise: {report:?}");
    let checks = (report.divergence_checks, report.divergence_skips);
    assert_eq!(checks, (1, 0), "checks and skips: {report:?}");
}

/// A pull that stops at a collection this member has no record of stops there until that is fetched, and with it all the
/// peer wrote after it. A replay of nine rounds does not keep the fetch waiting, and is no longer for it than the rounds
/// of the fetch.
#[tokio::test]
async fn the_fetch_of_a_collection_that_a_pull_stopped_at_does_not_wait_for_the_replay() {
    let mut pair = a_member_that_lost_a_document(9 * MAX_BATCH as i64).await;
    pair.plan_replay();
    pair.write_to_a_collection_that_is_not_here();
    pair.write(2_000_000..2_000_001);
    // It stops, it fetches, it gets past.
    for _ in 0..3 {
        assert!(!pair.holds(2_000_000), "premise: the pull stops before it");
        pair.round(None).await;
    }
    assert!(pair.holds(2_000_000), "the new document waits for the replay");
    assert!(pair.b().get_collection("shop", "other").is_ok());
    assert!(pair.repairing() && !pair.holds(LOST), "premise: the replay is not over");
    let mut rounds = 3;
    while pair.repairing() {
        rounds += 1;
        assert!(rounds <= 11, "the replay did not go on from where it was");
        pair.round(None).await;
    }
    assert!(pair.holds(LOST), "and it brought what was lost");
}

/// The replay that is set aside goes on from where it was, to the end it had, with the failed rounds it had. Its fetch is
/// handed out though the peer is catching up, as with no replay before it.
#[test]
fn a_replay_set_aside_for_a_fetch_keeps_its_place_its_end_and_its_failures() {
    for peer_catching_up in [false, true] {
        let peer = NodeId::from_bytes([1; 16]);
        let (lost, unknown) = (CollectionId(1), CollectionId(2));
        let at = |wall_ms| Hlc::new(wall_ms, 0);
        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(peer, lost, Repair::Replay { from: at(1) }));
        assert!(stalls.repair_due(peer, false).is_some());
        assert_eq!(stalls.replay_until(peer, at(9)), at(9));
        stalls.repair_continues(peer, Repair::Replay { from: at(5) });
        let replay = Some((lost, Repair::Replay { from: at(5) }));
        assert_eq!(stalls.repair_due(peer, false), replay);
        // That round failed, and a pull has stopped.
        assert!(stalls.plan_unknown_collection_fetch(peer, unknown));
        assert_eq!(
            stalls.repair_due(peer, peer_catching_up),
            Some((unknown, Repair::Snapshot)),
            "the fetch goes first, catching up: {peer_catching_up}"
        );
        assert!(!stalls.goes_beside_the_pull(peer), "in place of a pull that would stop again");
        stalls.repair_finished(peer);
        assert_eq!(stalls.repair_due(peer, true), None, "the replay waits for the peer");
        assert_eq!(stalls.repair_due(peer, false), replay, "from where it was");
        assert_eq!(stalls.repairs[&peer].stalled, 1, "with the round that failed");
        assert_eq!(stalls.replay_until(peer, at(100)), at(9), "to the end it had");
        // A new repair of the collection has nothing of it.
        assert!(stalls.plan_unknown_collection_fetch(peer, unknown));
        assert_eq!(stalls.repair_due(peer, false), Some((unknown, Repair::Snapshot)));
        assert_eq!(stalls.repairs_cancelled(lost), 1);
        assert!(stalls.plan_repair(peer, lost, Repair::Replay { from: at(1) }));
        stalls.repair_finished(peer);
        assert!(stalls.repair_due(peer, false).is_some());
        assert_eq!(stalls.repairs[&peer].stalled, 0);
        assert_eq!(stalls.replay_until(peer, at(100)), at(100));
    }
}

/// A fetch that fails every time is planned again by every pull. The replay ends all the same: each of those pulls has a
/// window of it in its round.
#[tokio::test]
async fn a_replay_ends_though_the_fetch_that_goes_before_it_never_comes() {
    let mut pair = a_member_that_lost_a_document(3 * MAX_BATCH as i64).await;
    pair.plan_replay();
    pair.write_to_a_collection_that_is_not_here();
    let _no_page = crate::loop_seam::PagesThenFaults::of(pair.a.node_id(), 0);
    let (mut rounds, mut failed) = (0, 0);
    while !pair.holds(LOST) {
        rounds += 1;
        assert!(rounds <= 5 * (1 + REPAIR_ATTEMPTS), "the replay does not end");
        assert!(pair.b().get_collection("shop", "other").is_err(), "premise: it does not come");
        failed += usize::from(pair.try_round(None).await.is_err());
    }
    assert!(failed > 0, "premise: the fetch goes first and fails");
}

/// Where the link is so slow that the round has no time left for a window behind the pull, the two take turns: neither
/// fails for the other, and neither keeps it from its end.
#[tokio::test]
async fn a_window_that_does_not_fit_behind_the_pull_has_the_next_round_to_itself() {
    let mut pair = a_member_that_lost_a_document(5 * MAX_BATCH as i64).await;
    pair.plan_replay();
    pair.round(None).await;
    let at = pair.replays_from();
    // Longer than a round.
    pair.repairs().window_took = Duration::from_secs(3_600);
    pair.write(2_000_000..2_000_001);
    pair.round(None).await;
    assert!(pair.holds(2_000_000), "the pull has its round");
    assert_eq!(pair.replays_from(), at, "and no window is asked for behind it");
    pair.write(2_000_001..2_000_002);
    pair.round(None).await;
    assert!(pair.replays_from() > at, "then the window has one");
    assert!(!pair.holds(2_000_001), "without a pull before it");
    let at = pair.replays_from();
    pair.round(None).await;
    assert!(pair.holds(2_000_001) && pair.replays_from() > at, "it was quick: both in one round");
}

/// A window that fails behind the pull, as one that runs out of the round's time does, has the next round to itself. If it
/// fails there too, the pull has the round after: what is new waits for one round and not for the repair to be given up.
#[tokio::test]
async fn a_window_that_fails_takes_one_round_from_the_pull_and_no_more() {
    let mut pair = a_member_that_lost_a_document(2 * MAX_BATCH as i64).await;
    assert!(pair.stalls.plan_repair(pair.a.node_id(), pair.collection, Repair::Snapshot));
    let _no_page = crate::loop_seam::PagesThenFaults::of(pair.a.node_id(), 0);
    for (round, comes) in [(0, true), (1, false), (2, true)] {
        let new = 2_000_000 + round;
        pair.write(new..new + 1);
        assert!(pair.try_round(None).await.is_err(), "premise: the page is not served");
        assert_eq!(pair.holds(new), comes, "round {round}");
    }
    assert!(pair.holds(2_000_001));
}

/// A window that has a round to itself comes with no pull, so this member may be behind its peer. The check is not made
/// then, also where that window is the repair's last: it would report as missing what the peer has just made.
#[tokio::test]
async fn a_window_with_a_round_to_itself_makes_no_check() {
    for snapshot in [false, true] {
        let mut pair = a_member_that_lost_a_document(MAX_BATCH as i64 + 100).await;
        pair.stalls.set_pages_for(Duration::ZERO);
        pair.plan(snapshot);
        pair.round(None).await;
        let mut rounds = 0;
        while pair.repairing() {
            rounds += 1;
            assert!(rounds <= 8, "the repair does not end, a snapshot: {snapshot}");
            let new = format!("new{rounds}");
            pair.a.create_collection("shop", &new).unwrap();
            pair.repairs().window_owed = true;
            let outcome = pair.round(None).await;
            assert!(pair.b().get_collection("shop", &new).is_err(), "premise: nothing is pulled");
            assert_eq!(outcome.divergent, None, "a snapshot: {snapshot}, round {rounds}");
        }
        assert!(rounds > 0 && pair.holds(LOST), "premise: its last window had a round to itself");
        let outcome = pair.round(None).await;
        assert_eq!(outcome.divergent, Some(BTreeSet::new()), "the check comes with the next pull");
    }
}

/// A pull that is set aside is asked for again in the next tick at the latest, and refused again it brings the peer's
/// whole state (ADR-224). A window of the repair behind it is no answer to that pull, and one that did not fit behind it
/// does not take its next round.
#[tokio::test]
async fn a_repair_does_not_put_off_the_second_ask_of_a_pull_that_was_set_aside() {
    for (snapshot, fits) in [(false, true), (false, false), (true, true), (true, false)] {
        let case = format!("a snapshot: {snapshot}, the window fits behind the pull: {fits}");
        // Another member's writes, from before the collection of the repair was made.
        let dir = tempfile::tempdir().unwrap();
        let third = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let first = third.create_collection("shop", "first").unwrap();
        third.insert(&first, bson::doc! { "_id": 1 }).unwrap();
        std::thread::sleep(Duration::from_millis(5));
        let mut pair = a_member_that_lost_a_document(3 * MAX_BATCH as i64).await;
        pair.stalls.set_pages_for(Duration::ZERO);
        pair.plan(snapshot);
        pair.round(None).await;
        // The peer takes them in and collects them, and nothing of its own: it can serve the replay and not the pull.
        let scope = kimmy_storage::WalkScope::Background;
        let window = third.entries_for_peer(Hlc::ZERO, usize::MAX, scope).unwrap();
        pair.a.apply_batch(&window.entries).unwrap();
        let nothing = kimmy_storage::RetentionPolicy::new(0, u64::MAX);
        pair.a.collect_garbage_at(pair.created.wall_ms, nothing).unwrap();
        if !fits {
            pair.repairs().window_took = Duration::from_secs(3_600);
        }

        pair.stalls.allow_horizon_deferral(true);
        pair.stalls.begin_tick(1);
        let outcome = pair.round(None).await;
        let aside = (outcome.pull_set_aside, outcome.horizon_deferred);
        assert_eq!(aside, (fits, !fits), "premise: set aside: {case}: {outcome:?}");
        let replays = matches!(pair.repairs().active, Some((_, Repair::Replay { .. })));
        assert!(pair.repairing() && replays != snapshot, "premise: the repair goes on: {case}");
        assert!(pair.b().state_held().unwrap().is_empty(), "premise: {case}");

        pair.stalls.begin_tick(2);
        let outcome = pair.round(None).await;
        let whole = !pair.b().state_held().unwrap().is_empty();
        assert!(whole, "the peer's whole state is late: {case}: {outcome:?}");
        assert!(pair.b().get_collection("shop", "first").is_ok(), "{case}");
        assert!(!pair.repairing() && pair.holds(LOST), "and the repair ends with it: {case}");
        assert_eq!(pair.claimed_and_not_held(), Vec::<i64>::new(), "{case}");
    }
}

/// What the pull in front of a repair's window can be answered. (One that stops behind a parked event is not among them:
/// only a batch without a window stops so.)
#[derive(Clone, Copy, Debug, PartialEq)]
enum Answer {
    NothingNew,
    All,
    APart,
    /// Beyond the peer's horizon, with another member to ask first (ADR-224).
    SetAside,
    /// Beyond the peer's horizon, with nobody else to ask.
    WholeState,
    UnknownCollection,
    /// A creation that waits for the drop purger.
    PurgeOwed,
    ClockNotDue,
    RefusedChange,
    Failure,
    /// An apply so long that the connection is not used again.
    QuietTooLong,
}

impl Answer {
    const EACH: [Self; 11] = [
        Self::NothingNew,
        Self::All,
        Self::APart,
        Self::SetAside,
        Self::WholeState,
        Self::UnknownCollection,
        Self::PurgeOwed,
        Self::ClockNotDue,
        Self::RefusedChange,
        Self::Failure,
        Self::QuietTooLong,
    ];

    /// What makes the answer come, once.
    async fn arrange(self, pair: &mut Pair) {
        match self {
            Self::UnknownCollection => pair.write_to_a_collection_that_is_not_here(),
            Self::PurgeOwed => {
                let other = pair.a.create_collection("shop", "other").unwrap();
                pair.a.insert(&other, bson::doc! { "_id": 1 }).unwrap();
                pair.level().await;
                assert!(pair.a.drop_collection("shop", "other").unwrap());
                pair.level().await;
                pair.a.finish_purges_now().unwrap();
                pair.a.create_collection("shop", "other").unwrap();
            }
            Self::ClockNotDue => {
                pair.a.create_collection("shop", "other").unwrap();
                pair.level().await;
                let ahead = Hlc::new(kimmy_storage::physical_now_ms() + 3_600_000, 0);
                pair.a.advance_clock_past(&kimmy_core::Stamp::new(
                    ahead,
                    pair.a.node_id(),
                    pair.a.epoch(),
                ));
            }
            Self::RefusedChange => {
                // This member holds an index of the name with nothing to compare its peer's by.
                let index = |of: &Engine, unique| {
                    of.create_collection("shop", "other").unwrap();
                    let email = vec![kimmy_core::IndexField::ascending("email")];
                    of.create_index("shop", "other", email, unique, Some("by_email".into()))
                        .unwrap();
                };
                let dir = tempfile::tempdir().unwrap();
                let third = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
                index(&third, false);
                let mut page = third.snapshot_page(None, None).unwrap();
                for of in &mut page.collections {
                    of.indexes.iter_mut().for_each(|index| index.created = None);
                }
                page.versions = VersionVector::default();
                let mut progress = kimmy_storage::SnapshotProgress::whole_database();
                let b = pair.b();
                b.apply_snapshot_page(pair.a.node_id(), &mut progress, &page).unwrap();
                index(&pair.a, true);
            }
            Self::Failure => test_hooks::AFTER_A_PULL.set(test_hooks::AfterAPull::Fails),
            Self::QuietTooLong => {
                test_hooks::AFTER_A_PULL.set(test_hooks::AfterAPull::IsQuietTooLong);
            }
            Self::NothingNew | Self::All | Self::APart | Self::SetAside | Self::WholeState => {}
        }
    }

    /// The new documents of a round. It is answered so in every round, for as long as such an answer can last.
    fn before_a_round(self, pair: &mut Pair, round: i64) -> std::ops::Range<i64> {
        let first = 2_000_000 + round * 10_000;
        let new = match self {
            Self::NothingNew | Self::PurgeOwed | Self::ClockNotDue => first..first,
            Self::APart => first..first + MAX_BATCH as i64 + 100,
            // The newest entry of a log is not collected.
            Self::SetAside | Self::WholeState => first..first + 2,
            _ => first..first + 1,
        };
        pair.write(new.clone());
        if matches!(self, Self::SetAside | Self::WholeState) {
            let later = kimmy_storage::physical_now_ms() + 1_000_000_000;
            let nothing = kimmy_storage::RetentionPolicy::new(0, u64::MAX);
            pair.a.collect_garbage_at(later, nothing).unwrap();
        }
        if self == Self::ClockNotDue {
            // Not in the collection of the repair, whose snapshot would wait for it too.
            let other = pair.a.get_collection("shop", "other").unwrap();
            pair.a.insert(&other, bson::doc! { "_id": first }).unwrap();
        }
        if self == Self::PurgeOwed && round == 3 {
            // A replay waits there too, at what the peer's log has left of the life that was dropped. It is past what it is
            // for by then, and ends once the purger is through.
            assert!(pair.holds(LOST), "while the purge is owed");
            pair.b().finish_purges_now().unwrap();
        }
        // Each time a refusal like the first: the one before was too long ago.
        pair.stalls.begin_tick(3 * round as u64);
        pair.stalls.allow_horizon_deferral(self == Self::SetAside);
        new
    }

    fn is(self, outcome: &Result<SyncOutcome, ProtocolError>, pair: &Pair, new: i64) -> bool {
        let outcome = match (self, outcome) {
            (Self::Failure, outcome) => return outcome.is_err(),
            (_, outcome) => outcome.as_ref().unwrap(),
        };
        match self {
            Self::NothingNew => outcome.exhausted,
            Self::All => pair.holds(new),
            Self::WholeState => pair.holds(new) && !pair.b().state_held().unwrap().is_empty(),
            Self::APart => pair.holds(new) && outcome.truncated,
            Self::SetAside => outcome.pull_set_aside && !outcome.horizon_deferred,
            Self::UnknownCollection => outcome.unknown.is_some(),
            Self::PurgeOwed => outcome.purge_pending > 0,
            Self::ClockNotDue => outcome.clock_refused > 0,
            Self::RefusedChange => outcome.ddl_refused > 0,
            // The window waits for the next round.
            Self::QuietTooLong => pair.holds(new) && !outcome.repairing,
            Self::Failure => unreachable!(),
        }
    }
}

/// Whatever the pull in front of it is answered, and however often, a repair of either kind goes on to its end: that pull is
/// not the repair's, and what becomes of it is not either.
#[tokio::test]
async fn a_repair_comes_to_its_end_whatever_the_pull_before_it_is_answered() {
    let mut wrong = Vec::new();
    for (answer, snapshot) in Answer::EACH.into_iter().flat_map(|a| [(a, false), (a, true)]) {
        let mut pair = a_member_that_lost_a_document(MAX_BATCH as i64 + 100).await;
        answer.arrange(&mut pair).await;
        pair.plan(snapshot);
        let (mut rounds, mut came) = (Vec::new(), false);
        while pair.repairing() && rounds.len() < 5 {
            let new = answer.before_a_round(&mut pair, rounds.len() as i64 + 1);
            let active = pair.repairs().active;
            let outcome = pair.try_round(None).await;
            came |= answer.is(&outcome, &pair, new.start);
            rounds.push((active, outcome));
        }
        test_hooks::AFTER_A_PULL.set(test_hooks::AfterAPull::GoesOn);
        let whole = !pair.b().state_held().unwrap().is_empty();
        for (what, holds) in [
            ("premise: the pull is answered so", came),
            ("the repair ends", !pair.repairing()),
            ("and is not given up: what was lost is here", pair.holds(LOST)),
            ("nothing is counted as had that is not here", pair.claimed_and_not_held().is_empty()),
            ("the whole state is not asked for", answer != Answer::SetAside || !whole),
        ] {
            if !holds {
                wrong.push(format!(
                    "{answer:?}, a snapshot: {snapshot}: not so: {what}: {rounds:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// In the loop, a pull that is set aside beside a repair is owed its second ask as any (ADR-224): after the tick's other
/// contacts, and where the tick has no time left, first in the next. The repair does not put it off.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pull_set_aside_beside_a_repair_is_asked_again_as_any() {
    for in_time in [true, false] {
        let mut pair = a_member_that_lost_a_document(100).await;
        let b = Arc::new(pair.b.take().unwrap());
        let watch = crate::loop_seam::Watch::of(b.node_id(), None);
        if in_time {
            watch.set_aside_again();
        }
        // Somebody else to ask, who has nothing.
        let dir = tempfile::tempdir().unwrap();
        let other = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let there = listener.local_addr().unwrap();
        tokio::spawn(serve(other, listener, SECRET.into()));

        let (tx, mut rx) =
            tokio::sync::mpsc::unbounded_channel::<(crate::RoundReport, bool, bool)>();
        let mut config = crate::ReplicationConfig::new(
            vec![crate::SeedSource::Static(vec![pair.addr, there])],
            SECRET.into(),
            "127.0.0.1:1".parse().unwrap(),
        );
        // No contact is over in a millisecond.
        config.sync_interval = Duration::from_millis(if in_time { 50 } else { 1 });
        config.discovery_interval = Duration::from_millis(50);
        config.fanout = 1;
        config.divergence_repair = false;
        config.record_rounds_for_tests = true;
        let (peer, member) = (Arc::clone(&pair.a), Arc::clone(&b));
        let aged = std::sync::atomic::AtomicBool::new(false);
        // Between two ticks: once the replay is planned, the peer writes, and has nothing left in its log.
        config.on_round = Some(Arc::new(move |report: crate::RoundReport| {
            if !report.repairs_planned.is_empty()
                && !aged.swap(true, std::sync::atomic::Ordering::SeqCst)
            {
                write(&peer, 2_000_000..2_000_002);
                let later = kimmy_storage::physical_now_ms() + 1_000_000_000;
                let nothing = kimmy_storage::RetentionPolicy::new(0, u64::MAX);
                peer.collect_garbage_at(later, nothing).unwrap();
            }
            // The peer's whole state, and not that of the collection alone, leaves this.
            let whole = !member.state_held().unwrap().is_empty();
            let _ = tx.send((report, holds(&member, LOST), whole));
        }));
        let looping = tokio::spawn(crate::replicate(Arc::clone(&b), config));
        let ticks = tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                let tick = rx.recv().await.expect("the loop goes on");
                if tick.0.repair_rounds > 0 {
                    break (tick, rx.recv().await.expect("the loop goes on"));
                }
            }
        });
        let ((report, lost, whole), next) = ticks.await.expect("no repair");
        looping.abort();
        let aside = watch.seen().iter().any(|seen| {
            matches!(seen, crate::loop_seam::Seen::Round(round)
                if round.peer == pair.addr && round.ended == crate::loop_seam::Ended::SetAside)
        });
        assert!(aside, "premise, in time: {in_time}: {report:?}");
        assert!(lost, "in time: {in_time}: the repair's window came all the same: {report:?}");
        assert_eq!((whole, next.2), (in_time, true), "the second ask, in time: {in_time}");
        let contacts = report.divergence_checks + report.divergence_skips;
        assert_eq!(contacts, 2, "in time: {in_time}: a check or a skip for each: {report:?}");
    }
}
