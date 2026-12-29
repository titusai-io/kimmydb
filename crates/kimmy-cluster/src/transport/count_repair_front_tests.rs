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
        self.stalls.tick_opened();
        let b = self.b.as_ref().unwrap();
        sync_once_with(b, self.addr, SECRET, probe, &mut self.stalls).await.unwrap()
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
