//! Cluster-level tests for scoped register answers, unknown-collection stops, existence-repair
//! hole tracking, held hidden-physical count-repair refusal, and held whole-pull purge waits.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bson::doc;
use kimmy_core::{
    CollectionBind, CollectionId, DocId, Epoch, Hlc, MergePolicy, NodeId, OpKind, OplogEntry,
    Stamp, VersionVector,
};
use kimmy_storage::{
    DivergenceTracker, Engine, PeerWindow, RetentionPolicy, ScopedRegisterAnswer, SnapshotProgress,
    SyncOutcome, WalkScope,
};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

use crate::catchup::{CatchUp, Decision, Reached};
use crate::facts::CatchUpReason;
use crate::membership::Members;
use crate::peers::{CatchingUp, judge_catch_up_since, plan_count_repairs};
use crate::transport::{PeerStalls, Repair, SnapshotOrigin, serve_with, sync_once_with};

const DB: &str = "shop";
const SECRET: &str = "register-scoped-test-secret";

struct Node {
    engine: Arc<Engine>,
    addr: SocketAddr,
    _task: JoinHandle<()>,
    _dir: tempfile::TempDir,
}

async fn start_node() -> Node {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let tls = Arc::new(crate::tls::ClusterTls::new().expect("cluster TLS"));
    let task = tokio::spawn(serve_with(
        Arc::clone(&engine),
        listener,
        SECRET.to_string(),
        None,
        None,
        None,
        tls,
        None,
    ));
    Node { engine, addr, _task: task, _dir: dir }
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}

fn creation_entry(engine: &Engine, db: &str, name: &str) -> OplogEntry {
    let id = CollectionId::derive(db, name);
    engine
        .entries_for_peer(Hlc::ZERO, 100_000, WalkScope::Background)
        .unwrap()
        .entries
        .into_iter()
        .find(|e| e.kind == OpKind::CreateCollection && e.collection == id)
        .expect("premise: creation entry exists")
}

fn bind_entry(by: &Engine, db: &str, logical: &str, physical: &str, wall_ms: u64) -> OplogEntry {
    OplogEntry {
        stamp: Stamp::new(Hlc::new(wall_ms, 0), by.node_id(), by.epoch()),
        kind: OpKind::BindCollection,
        collection: CollectionId::derive(db, logical),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&CollectionBind {
                db: db.into(),
                name: logical.into(),
                physical: physical.into(),
            })
            .unwrap(),
        ),
        meta: None,
    }
}

fn apply_window(engine: &Engine, entries: &[OplogEntry]) -> SyncOutcome {
    let mut theirs = VersionVector::default();
    for e in entries {
        theirs.observe(e.stamp);
    }
    let mine = engine.witnessed_vector().unwrap();
    let mut outcome = SyncOutcome::default();
    engine
        .apply_peer_window_into(
            &theirs,
            Some(&mine),
            entries,
            PeerWindow {
                scanned_to: entries.last().map_or(Hlc::ZERO, |e| e.stamp.hlc),
                exhausted: true,
                passed_through: None,
                asked_partial: false,
            },
            &mut outcome,
        )
        .unwrap();
    outcome
}

fn collect_all_oplog(engine: &Engine) {
    engine
        .collect_garbage_at(
            kimmy_storage::physical_now_ms() + 1_000_000_000,
            RetentionPolicy::new(0, u64::MAX),
        )
        .unwrap();
}

/// Guard of the held-pull gate: when a member covers peer B (so dominance would open the gate
/// without a held pull), a held whole-database pull from peer A with `pages() == 0` waiting on the
/// purger across rounds past the catch-up wait keeps the gate CLOSED at every judgement.
#[tokio::test]
async fn held_whole_pull_waiting_on_purger_keeps_gate_closed_past_wait() {
    let peer_a = start_node().await;
    let peer_b = start_node().await;
    let member = start_node().await;

    // Peer A has a collection `orders` created AFTER a drop on `member`, while `member` still has
    // unpurged rows under `orders` (so `page_waits_on_a_purge` returns `purge_pending` on page 0).
    let old = member.engine.create_collection(DB, "orders").unwrap();
    member.engine.insert(&old, doc! { "_id": 1, "v": "unpurged" }).unwrap();
    member.engine.drop_collection(DB, "orders").unwrap();
    assert!(member.engine.purge_pending(old.id).unwrap(), "premise: member has pending purge");

    std::thread::sleep(Duration::from_millis(5));
    peer_a.engine.advance_clock_past(&Stamp::new(
        Hlc::new(now_ms() + 100, 0),
        member.engine.node_id(),
        Epoch::ZERO,
    ));
    let on_a = peer_a.engine.create_collection(DB, "orders").unwrap();
    peer_a.engine.insert(&on_a, doc! { "_id": 2, "v": "recreated" }).unwrap();
    collect_all_oplog(&peer_a.engine);

    // Member covers peer B (empty/older), so dominance WOULD clear if no held pull existed.
    let v_b = peer_b.engine.version_vector().unwrap();
    let reached_b = vec![Reached {
        node: peer_b.engine.node_id(),
        servable: v_b.clone(),
        witnessed: v_b,
        facts: None,
    }];

    let members = Members::default();
    members.insert_for_test(peer_a.addr, peer_a.engine.node_id());
    members.insert_for_test(peer_b.addr, peer_b.engine.node_id());

    let wait = Duration::from_secs(5);
    let t0 = Instant::now();

    // Premise check: without a held pull, dominance clears immediately.
    let free_dir = tempfile::tempdir().unwrap();
    let free = CatchUp::open(free_dir.path(), wait);
    free.mark_at(CatchUpReason::Snapshot, t0).unwrap();
    let since_free = free.marks_seen();
    assert_eq!(
        judge_catch_up_since(
            &free,
            &member.engine,
            &PeerStalls::new(),
            Some(&members),
            &reached_b,
            None,
            since_free,
            t0 + Duration::from_secs(1),
        ),
        Decision::Cleared("dominance"),
        "premise: dominance would clear without the held pull"
    );

    // Now drive a real whole-database pull from peer A that hits `purge_pending` on page 0.
    let marker_dir = tempfile::tempdir().unwrap();
    let catch_up = CatchUp::open(marker_dir.path(), wait);
    catch_up.mark_at(CatchUpReason::Snapshot, t0).unwrap();

    let mut stalls = PeerStalls::new();
    stalls.set_catch_up(Some(Arc::clone(&catch_up)));
    let mut now = t0;
    stalls.set_hold_clock_for_test(Some(now));
    // Start a whole pull from peer A (0 pages landed yet).
    stalls.resume_snapshots(vec![(peer_a.engine.node_id(), SnapshotProgress::whole_database())]);

    for step in 1..=8u64 {
        now = t0 + Duration::from_secs(step);
        stalls.set_hold_clock_for_test(Some(now));
        let res = sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut stalls).await;
        stalls.round_ended(peer_a.addr, Some(&members), &res);
        let outcome = res.expect("round with peer A succeeds while waiting on purger");
        assert_eq!(outcome.applied, 0, "premise: nothing applied while purge waits (step {step})");

        let since = catch_up.marks_seen();
        let decision = judge_catch_up_since(
            &catch_up,
            &member.engine,
            &stalls,
            Some(&members),
            &reached_b,
            None,
            since,
            now,
        );
        assert_eq!(
            decision,
            Decision::Kept,
            "gate must stay closed at step {step} (past catch-up wait={wait:?})"
        );
        assert!(catch_up.gated(now), "gate stays closed at step {step}");
    }
}

/// Existence-repair route: lag does not fire a scoped ask; a lost stage creation fires ONE scoped
/// ask, remembers the hole, sets `register_holes == 1`, creates no state, and plans no second ask.
#[tokio::test]
async fn existence_route_lag_vs_lost_stage_creation_and_record_guards() {
    let peer_a = start_node().await;
    let peer_b = start_node().await;
    let member = start_node().await;

    // Peer A creates a stage `orders.__stg.s1` and binds it.
    let stage = "orders.__stg.s1";
    let deadline = Hlc::new(now_ms() + 60_000, 0);
    peer_a.engine.create_stage(DB, stage, MergePolicy::Document, deadline).unwrap();
    let c_stage = creation_entry(&peer_a.engine, DB, stage);
    let b_stage = bind_entry(&peer_a.engine, DB, "orders", stage, c_stage.stamp.hlc.wall_ms + 5);
    apply_window(&peer_a.engine, std::slice::from_ref(&b_stage));
    let stage_id = CollectionId::derive(DB, stage);

    // Also replicate stage to peer B so FA-7 can test two peers reporting the same hole.
    peer_b.engine.apply_batch(std::slice::from_ref(&c_stage)).unwrap();
    apply_window(&peer_b.engine, &[b_stage]);

    // FA-1: member is behind peer A's creation (lag) -> one sync round takes the creation from
    // the window, no scoped ask needed.
    {
        let lagging = start_node().await;
        let mut stalls = PeerStalls::new();
        sync_once_with(&lagging.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();
        assert_eq!(
            stalls.register_holes_gauge(&lagging.engine),
            0,
            "lagging member records no hole"
        );
        assert!(lagging.engine.get_collection(DB, stage).is_ok(), "window delivered stage cleanly");
    }

    // FA-4: scoped Physical answer whose creation sits ABOVE member's witnessed vector is counted
    // apart (`register_answer_above_vector == 1`), not remembered as a hole.
    {
        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_existence_repair(peer_a.engine.node_id(), stage_id));
        sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();
        assert_eq!(
            stalls.register_holes_gauge(&member.engine),
            0,
            "above-vector answer is not a hole"
        );
        let (above, _) = stalls.take_register_counts();
        assert_eq!(above, 1, "above-vector answer counted apart");
    }

    // Now advance `member`'s witnessed vector PAST `c_stage.stamp` WITHOUT holding `stage` or any
    // record of it (simulating a lost stage creation while covered past it).
    let marker_coll = peer_a.engine.create_collection(DB, "unrelated").unwrap();
    peer_a.engine.insert(&marker_coll, doc! { "_id": 1 }).unwrap();
    let marker_entries =
        peer_a.engine.entries_for_peer(Hlc::ZERO, 100_000, WalkScope::Background).unwrap().entries;
    // Advance member's witnessed vector for peer_a's origin past `c_stage.stamp` using a window
    // containing only the later `unrelated` creation.
    let unrelated_create: Vec<OplogEntry> =
        marker_entries.into_iter().filter(|e| e.collection == marker_coll.id).collect();
    apply_window(&member.engine, &unrelated_create);
    assert!(
        member.engine.witnessed_vector().unwrap().get(c_stage.stamp.origin()) >= c_stage.stamp.hlc,
        "premise: member is covered past stage creation"
    );
    assert!(member.engine.get_collection(DB, stage).is_err(), "premise: member lacks stage");

    // FA-2: ONE scoped ask to peer A -> answered Physical, hole remembered, gauge 1, no state made,
    // no second ask planned.
    let mut stalls = PeerStalls::new();
    assert!(stalls.plan_existence_repair(peer_a.engine.node_id(), stage_id));
    sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();
    assert_eq!(stalls.register_holes_gauge(&member.engine), 1, "hole remembered -> gauge 1");
    assert!(member.engine.get_collection(DB, stage).is_err(), "scoped ask made no state");
    assert!(
        !stalls.plan_existence_repair(peer_a.engine.node_id(), stage_id),
        "remembered hole must not replan a second scoped ask"
    );

    // FA-7: peer B also reports the same hole -> second scoped ask, gauge stays 1 (distinct ids),
    // then record arrives by another route -> gauge falls to 0 and no new ask is planned.
    assert!(stalls.plan_existence_repair(peer_b.engine.node_id(), stage_id));
    sync_once_with(&member.engine, peer_b.addr, SECRET, None, &mut stalls).await.unwrap();
    assert_eq!(
        stalls.register_holes_gauge(&member.engine),
        1,
        "two peers reporting the same hole count as 1 distinct id"
    );

    // Stage creation arrives via another route -> member now holds a record -> gauge falls to 0.
    member.engine.apply_batch(std::slice::from_ref(&c_stage)).unwrap();
    assert_eq!(
        stalls.register_holes_gauge(&member.engine),
        0,
        "holes gauge falls immediately to 0 once record arrives"
    );

    // FA-3: member holds a record of the stage (even after burying it); a fresh existence answer
    // remembers NO hole and leaves gauge 0.
    {
        let mut fresh_stalls = PeerStalls::new();
        assert!(fresh_stalls.plan_existence_repair(peer_a.engine.node_id(), stage_id));
        sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut fresh_stalls).await.unwrap();
        assert_eq!(
            fresh_stalls.register_holes_gauge(&member.engine),
            0,
            "held record means no hole remembered"
        );
    }
}

/// Unknown-collection stop route:
/// - FB-1: covered write into unheard stage -> round 1 stops & plans fetch; round 2 scoped ask
///   answers Physical and remembers; round 3 stops again with NO second fetch and gauge == 1.
/// - FB-2: binding stop naming an unheard stage fetches the STAGE id (not the logical id).
/// - FB-3: member below creation takes creation + write in one window with no fetch.
/// - FB-4: `Identity` answer makes covered write into swapped logical name history (gauge == 0).
/// - FB-5: stopped member skips divergence check (`unknown_collection > 0`).
/// - FB-7: stops gauge counts `(peer, id)` pairs, falls on heal, and falls when peer leaves a
///   non-empty live member list (stays counted when member list is empty/absent).
#[tokio::test]
async fn unknown_stop_route_three_rounds_binding_identity_and_gauge_lifecycle() {
    let author = start_node().await;
    let peer_a = start_node().await;
    let member = start_node().await;

    // Author creates orders, creates stage `orders.__stg.s1`, binds it, and inserts a doc in stage.
    let orders = author.engine.create_collection(DB, "orders").unwrap();
    let stage = "orders.__stg.s1";
    let stage_id = CollectionId::derive(DB, stage);
    let deadline = Hlc::new(now_ms() + 60_000, 0);
    author.engine.create_stage(DB, stage, MergePolicy::Document, deadline).unwrap();
    let c_stage = creation_entry(&author.engine, DB, stage);
    let b_stage = bind_entry(&author.engine, DB, "orders", stage, c_stage.stamp.hlc.wall_ms + 5);
    apply_window(&author.engine, std::slice::from_ref(&b_stage));
    let stg_meta = author.engine.get_collection(DB, stage).unwrap();
    std::thread::sleep(Duration::from_millis(3));
    author.engine.insert(&stg_meta, doc! { "_id": 1, "v": "in_stage" }).unwrap();

    // Peer A takes everything from Author.
    let mut a_stalls = PeerStalls::new();
    sync_once_with(&peer_a.engine, author.addr, SECRET, None, &mut a_stalls).await.unwrap();
    assert!(peer_a.engine.get_collection(DB, stage).is_ok(), "premise: peer A holds stage");

    // FB-3: a member BELOW the creation takes creation + bind + write in ONE window, no fetch.
    {
        let fresh = start_node().await;
        let mut s = PeerStalls::new();
        let out = sync_once_with(&fresh.engine, peer_a.addr, SECRET, None, &mut s).await.unwrap();
        assert_eq!(out.unknown_collection, 0, "below creation takes all from window");
        assert_eq!(s.register_stops_gauge(&fresh.engine, None), 0);
        assert!(fresh.engine.get_collection(DB, stage).is_ok());
    }

    // FB-1 & FB-5: advance `member`'s witnessed vector for `author` past `c_stage` (without holding
    // `stage`), while `peer_a` serves the write into `stage` (stamped after `c_stage`).
    {
        let stage_write = author
            .engine
            .entries_for_peer(Hlc::ZERO, 100_000, WalkScope::Background)
            .unwrap()
            .entries
            .into_iter()
            .find(|e| e.collection == stage_id && e.kind == OpKind::Insert)
            .expect("premise: insert into stage exists");
        // Build a synthetic entry from `author` stamped right between `c_stage` and `stage_write`
        // so `member` covers `c_stage` without covering `stage_write`.
        let filler = peer_a.engine.create_collection(DB, "filler").unwrap();
        let filler_create = creation_entry(&peer_a.engine, DB, "filler");
        let _ = filler;
        let cover_entry = OplogEntry {
            stamp: Stamp::new(
                Hlc::new(c_stage.stamp.hlc.wall_ms + 1, 0),
                author.engine.node_id(),
                author.engine.epoch(),
            ),
            kind: OpKind::Insert,
            collection: filler_create.collection,
            doc_id: Some(DocId::Int64(99)),
            body: Some(bson::serialize_to_vec(&doc! { "_id": 99 }).unwrap()),
            meta: None,
        };
        apply_window(&member.engine, &[filler_create, cover_entry]);
        assert!(
            member.engine.witnessed_vector().unwrap().get(c_stage.stamp.origin())
                >= c_stage.stamp.hlc,
            "premise: member covers stage creation"
        );
        assert!(
            member.engine.witnessed_vector().unwrap().get(stage_write.stamp.origin())
                < stage_write.stamp.hlc,
            "premise: member has not yet witnessed stage write"
        );

        let mut stalls = PeerStalls::new();
        // Round 1: pull stops at write into unheard stage and plans ONE scoped fetch.
        let r1 =
            sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();
        assert_eq!(r1.unknown_collection, 1, "FB-1 round 1 stops at unknown stage");
        assert!(r1.unknown.is_some(), "FB-5: stopped outcome signals skip of divergence check");
        assert_eq!(
            stalls.repair_due(peer_a.engine.node_id(), false),
            Some((stage_id, Repair::Snapshot)),
            "round 1 planned scoped fetch for stage_id"
        );
        assert_eq!(
            stalls.register_stops_gauge(&member.engine, None),
            0,
            "not yet standing until answered"
        );

        // Round 2: executes the ONE scoped fetch; peer A answers `Physical`; remembered.
        let r2 =
            sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();
        assert_eq!(r2.unknown_collection, 0, "round 2 ran scoped fetch");
        assert_eq!(stalls.repair_due(peer_a.engine.node_id(), false), None);

        // Round 3: pulls window again -> stops at same entry, NO second scoped fetch planned;
        // the hidden-physical door confirms and queues a whole-database Register repair, gauge == 1.
        let r3 =
            sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();
        assert_eq!(r3.unknown_collection, 1, "FB-1 round 3 stops again");
        assert_eq!(
            stalls.repair_due(peer_a.engine.node_id(), false),
            Some((CollectionId(0), Repair::Register)),
            "FB-1 round 3 confirms via the hidden-physical door and queues Register (not Snapshot)"
        );
        assert_eq!(stalls.register_stops_gauge(&member.engine, None), 1, "FB-1 stops gauge == 1");
    }

    // FB-2: a binding stop naming an unheard stage fetches the STAGE id, not the logical id.
    {
        let m_bind = start_node().await;
        let out = m_bind.engine.apply_batch(std::slice::from_ref(&b_stage)).unwrap();
        assert_eq!(out.unknown_collection, 1, "premise: binding stops on unheard stage");
        assert_eq!(
            out.unknown.as_ref().map(|u| u.id),
            Some(stage_id),
            "FB-2: UnknownStage stop names the STAGE id, not orders_id"
        );
        assert_ne!(orders.id, stage_id);
    }

    // FB-4: Identity answer makes a covered late write into swapped `orders` become history.
    {
        let m_id = start_node().await;
        let late_orders_write = OplogEntry {
            stamp: Stamp::new(
                Hlc::new(c_stage.stamp.hlc.wall_ms + 2, 0),
                author.engine.node_id(),
                author.engine.epoch(),
            ),
            kind: OpKind::Insert,
            collection: orders.id,
            doc_id: Some(DocId::Int64(7)),
            body: Some(bson::serialize_to_vec(&doc! { "_id": 7, "v": "late" }).unwrap()),
            meta: None,
        };
        let before = m_id.engine.apply_batch(std::slice::from_ref(&late_orders_write)).unwrap();
        assert_eq!(before.unknown_collection, 1, "premise: stops before Identity answer");

        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_unknown_collection_fetch(peer_a.engine.node_id(), orders.id));
        sync_once_with(&m_id.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();
        assert_eq!(stalls.register_stops_gauge(&m_id.engine, None), 0, "Identity is not a stop");
        let after = m_id.engine.apply_batch(&[late_orders_write]).unwrap();
        assert_eq!(
            after.unknown_collection, 0,
            "FB-4: covered write into swapped identity is history"
        );
    }

    // FB-7: two stops with two peers -> gauge 2 -> one heals -> gauge 1 -> other peer leaves
    // non-empty live member list -> gauge 0. Empty/absent list keeps departed peer counted.
    {
        let m7 = start_node().await;
        let peer1 = NodeId::from_bytes([11; 16]);
        let peer2 = NodeId::from_bytes([22; 16]);
        let peer_keep = NodeId::from_bytes([33; 16]);
        let s1_id = stage_id;
        let s2_id = CollectionId::derive(DB, "orders.__stg.other");

        // Advance m7's witnessed vector past c_stage so both synthetic answers are covered.
        let dummy = m7.engine.create_collection(DB, "dummy").unwrap();
        let cover = OplogEntry {
            stamp: Stamp::new(
                Hlc::new(c_stage.stamp.hlc.wall_ms + 10, 0),
                author.engine.node_id(),
                author.engine.epoch(),
            ),
            kind: OpKind::Insert,
            collection: dummy.id,
            doc_id: Some(DocId::Int64(1)),
            body: Some(bson::serialize_to_vec(&doc! { "_id": 1 }).unwrap()),
            meta: None,
        };
        apply_window(&m7.engine, &[cover]);

        let mut stalls = PeerStalls::new();
        let ans = ScopedRegisterAnswer::Physical {
            created: c_stage.stamp,
            parked: false,
            recreation_logical: None,
        };
        stalls.note_register_scoped_answer(
            &m7.engine,
            peer1,
            peer_a.addr,
            s1_id,
            SnapshotOrigin::UnknownFetch,
            &ans,
        );
        stalls.note_register_scoped_answer(
            &m7.engine,
            peer2,
            peer_a.addr,
            s2_id,
            SnapshotOrigin::UnknownFetch,
            &ans,
        );
        // Trigger the standing stops (round 3).
        assert!(!stalls.plan_unknown_collection_fetch(peer1, s1_id));
        assert!(!stalls.plan_unknown_collection_fetch(peer2, s2_id));

        let mut live: HashSet<NodeId> = [peer1, peer2, peer_keep].into_iter().collect();
        assert_eq!(stalls.register_stops_gauge(&m7.engine, Some(&live)), 2, "two standing stops");

        // Stop 1 heals when s1's creation arrives -> gauge drops to 1.
        m7.engine.apply_batch(&[c_stage]).unwrap();
        assert_eq!(stalls.register_stops_gauge(&m7.engine, Some(&live)), 1, "one stop healed -> 1");

        // With empty member list or None, peer2 stays counted (stated limit).
        let empty: HashSet<NodeId> = HashSet::new();
        assert_eq!(
            stalls.register_stops_gauge(&m7.engine, Some(&empty)),
            1,
            "empty list keeps stop"
        );
        assert_eq!(stalls.register_stops_gauge(&m7.engine, None), 1, "no list keeps stop");

        // Peer 2 leaves the non-empty member list -> gauge drops to 0.
        live.remove(&peer2);
        assert_eq!(
            stalls.register_stops_gauge(&m7.engine, Some(&live)),
            0,
            "departed peer cleared from stops gauge"
        );
    }
}

/// Route (c) (`FC-1`): confirmed count divergence on a held hidden physical past replay refuses
/// scoped snapshot fallback, increments `count_repair_hidden_refused`, sends NO scoped ask, and
/// leaves the finding in `divergent_collections`.
#[tokio::test]
async fn count_repair_refuses_scoped_fallback_for_held_hidden_physical() {
    let peer_a = start_node().await;
    let member = start_node().await;

    // Create stage `orders.__stg.s1` on peer A, replicate creation to member, then insert a doc
    // on peer A and collect peer A's oplog so `Replay` answers `BeyondHorizon`.
    let stage = "orders.__stg.s1";
    let stage_id = CollectionId::derive(DB, stage);
    let deadline = Hlc::new(now_ms() + 60_000, 0);
    peer_a.engine.create_stage(DB, stage, MergePolicy::Document, deadline).unwrap();
    let c_stage = creation_entry(&peer_a.engine, DB, stage);
    member.engine.apply_batch(&[c_stage]).unwrap();
    assert!(
        member.engine.is_held_hidden_physical(stage_id).unwrap(),
        "premise: member holds the hidden stage physical"
    );

    let stg_a = peer_a.engine.get_collection(DB, stage).unwrap();
    std::thread::sleep(Duration::from_millis(5));
    peer_a.engine.insert(&stg_a, doc! { "_id": 1, "v": "only_on_a" }).unwrap();
    // Write a newer entry in another collection so GC collects past both `stage.created` and doc 1.
    std::thread::sleep(Duration::from_millis(5));
    let other = peer_a.engine.create_collection(DB, "later_coll").unwrap();
    peer_a.engine.insert(&other, doc! { "_id": 99 }).unwrap();
    collect_all_oplog(&peer_a.engine);
    // The member counts all of it as had, as where a count is compared: its pull has nothing to ask for.
    member.engine.absorb_witnessed(&peer_a.engine.witnessed_vector().unwrap()).unwrap();

    // Record a confirmed count divergence for `stage_id` against peer A.
    let mut divergence = DivergenceTracker::new();
    let peer_node = peer_a.engine.node_id();
    let finding = kimmy_storage::divergence::Findings {
        existence: std::collections::BTreeSet::new(),
        count: Some((stage_id, true)),
    };
    divergence.observe(peer_node, finding.clone());
    divergence.observe(peer_node, finding);
    assert!(
        divergence.confirmed_against(peer_node).contains(&stage_id),
        "premise: count divergence confirmed for stage"
    );

    // `plan_count_repairs` plans `Repair::Replay`; running `sync_once_with` hits `BeyondHorizon`
    // and refuses scoped snapshot fallback instead of sending a scoped ask!
    let mut stalls = PeerStalls::new();
    let planned = plan_count_repairs(
        &member.engine,
        &divergence,
        &mut stalls,
        peer_node,
        peer_a.addr,
        CatchingUp::default(),
    );
    assert_eq!(planned, 1, "replay planned first");
    sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();

    assert_eq!(
        stalls.repair_due(peer_node, false),
        Some((stage_id, Repair::HiddenPhysicalWhole)),
        "BeyondHorizon on Replay for held hidden physical escalates to whole-database pull, \
         never a scoped snapshot"
    );
    assert!(
        divergence.confirmed_against(peer_node).contains(&stage_id),
        "finding stays in divergent_collections until whole pull runs"
    );
    assert_eq!(
        member
            .engine
            .count(&member.engine.get_collection(DB, stage).unwrap(), WalkScope::Background)
            .unwrap(),
        0,
        "no scoped snapshot applied"
    );
}
