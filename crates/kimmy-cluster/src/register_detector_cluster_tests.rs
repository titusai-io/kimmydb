//! Cluster tests for the register divergence exchange, confirmation, candidate selection,
//! repair planner integration, hidden-physical door, dead-cursor tick sweep, and held pull age.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bson::doc;
use kimmy_core::{
    CollectionBind, CollectionId, Epoch, Hlc, MergePolicy, NodeId, OpKind, OplogEntry, Stamp,
    VersionVector,
};
use kimmy_storage::register_detector::{
    ListedRegisterFact, PassedMarks, RegisterFact, RegisterFactAnswer, RegisterFactKind,
};
use kimmy_storage::register_repair::PendingRegisterRepairRecord;
use kimmy_storage::{
    DivergenceTracker, Engine, PeerWindow, RetentionPolicy, SnapshotProgress, SyncOutcome,
    WalkScope,
};
use tokio::net::TcpListener;

use crate::catchup::CatchUp;
use crate::membership::Members;
use crate::peers::{CatchingUp, plan_count_repairs};
use crate::protocol::{MAX_REGISTER_ASK_FACTS, Message, read_frame, write_frame};
use crate::register_repair::{
    forget_dead_whole_cursors, held_whole_pull_ages_secs, paginate_fact_map, select_asked_facts,
};
use crate::transport::{PeerStalls, Repair, serve_with, sync_once_with, test_hooks};
use crate::whole_pull_gate::PlannedPullKind;

const SECRET: &str = "register-detector-cluster-test-secret";
const DB: &str = "shop";

struct Node {
    engine: Arc<Engine>,
    addr: SocketAddr,
    _dir: tempfile::TempDir,
    _server: tokio::task::JoinHandle<()>,
}

impl Drop for Node {
    fn drop(&mut self) {
        self._server.abort();
        test_hooks::set_register_reply_page_limit(self.engine.node_id(), None);
        test_hooks::set_omit_collection_from_whole_page(self.engine.node_id(), None);
    }
}

async fn start_node() -> Node {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    start_node_with(engine, dir).await
}

async fn start_node_with(engine: Arc<Engine>, dir: tempfile::TempDir) -> Node {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let tls = Arc::new(crate::tls::ClusterTls::new().expect("cluster TLS"));
    let server = tokio::spawn(serve_with(
        Arc::clone(&engine),
        listener,
        SECRET.to_string(),
        None,
        None,
        None,
        tls,
        None,
    ));
    Node { engine, addr, _dir: dir, _server: server }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64
}

fn full_oplog(engine: &Engine) -> Vec<OplogEntry> {
    engine.entries_for_peer(Hlc::ZERO, 100_000, WalkScope::Background).unwrap().entries
}

fn creation_entry(engine: &Engine, db: &str, name: &str) -> OplogEntry {
    let id = CollectionId::derive(db, name);
    full_oplog(engine)
        .into_iter()
        .find(|e| e.kind == OpKind::CreateCollection && e.collection == id)
        .expect("creation entry in oplog")
}

fn make_bind_entry(
    by: &Engine,
    db: &str,
    logical: &str,
    physical: &str,
    wall_ms: u64,
) -> OplogEntry {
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

fn bind_entry(engine: &Engine, db: &str, logical: &str, stage: &str) -> OplogEntry {
    let id = CollectionId::derive(db, logical);
    full_oplog(engine)
        .into_iter()
        .find(|e| {
            e.kind == OpKind::BindCollection
                && e.collection == id
                && e.body
                    .as_deref()
                    .and_then(|b| bson::deserialize_from_slice::<CollectionBind>(b).ok())
                    .is_some_and(|bind| bind.physical == stage)
        })
        .expect("bind entry in oplog")
}

fn drop_entry(engine: &Engine, id: CollectionId) -> OplogEntry {
    full_oplog(engine)
        .into_iter()
        .find(|e| e.kind == OpKind::DropCollection && e.collection == id)
        .expect("drop entry in oplog")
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
    let mut max_ms = now_ms();
    for e in full_oplog(engine) {
        max_ms = max_ms.max(e.stamp.hlc.wall_ms);
    }
    engine.collect_garbage_at(max_ms + 10_000, RetentionPolicy::new(0, u64::MAX)).unwrap();
}

/// Set up a lost-binding divergence: `sender` creates `orders`, creates stage `orders.__stg.s1`,
/// binds `orders` -> `orders.__stg.s1`, and writes a newer entry on a plain collection `marker`.
/// `member` takes `orders`, the stage creation, and the `marker` write (so its witnessed vector
/// covers `sender`'s bind stamp), WITHOUT taking the `Bind` entry itself.
fn setup_lost_binding(sender: &Engine, member: &Engine, tag: &str) -> (RegisterFact, CollectionId) {
    let logical = format!("orders_{tag}");
    let stage = format!("{logical}.__stg.s1");
    let logical_id = CollectionId::derive(DB, &logical);
    let deadline = Hlc::new(now_ms() + 120_000, 0);

    sender.create_collection(DB, &logical).unwrap();
    let c_orders = creation_entry(sender, DB, &logical);
    member.apply_batch(&[c_orders]).unwrap();

    sender.create_stage(DB, &stage, MergePolicy::Document, deadline).unwrap();
    let c_stage = creation_entry(sender, DB, &stage);
    member.apply_batch(std::slice::from_ref(&c_stage)).unwrap();

    let stage_meta = sender.get_collection(DB, &stage).unwrap();
    sender.insert(&stage_meta, doc! { "_id": 1, "from": "stage" }).unwrap();

    // Apply the bind via `apply_peer_window_into` (Position::Raise) stamped strictly above
    // `sender`'s current clock so `sender` holds it UNPARKED in `REGISTER`.
    let bind_ms = sender.version_vector().unwrap().get(sender.origin()).wall_ms.max(now_ms()) + 10;
    let b = make_bind_entry(sender, DB, &logical, &stage, bind_ms);
    apply_window(sender, std::slice::from_ref(&b));

    // A later write from `sender`'s own origin advances `member`'s witnessed vector past `b.stamp`
    // without delivering `b` itself.
    std::thread::sleep(Duration::from_millis(20));
    let marker_name = format!("marker_{tag}");
    let marker = sender.create_collection(DB, &marker_name).unwrap();
    sender.insert(&marker, doc! { "_id": 99 }).unwrap();
    let c_marker = creation_entry(sender, DB, &marker_name);
    let m_write = full_oplog(sender)
        .into_iter()
        .find(|e| e.collection == marker.id && e.kind == OpKind::Insert)
        .unwrap();
    member.apply_batch(&[c_marker, m_write]).unwrap();

    let mv = member.witnessed_vector().unwrap();
    assert!(
        mv.get(b.stamp.origin()) >= b.stamp.hlc,
        "premise: member witnessed vector covers the lost bind stamp"
    );
    let fact =
        RegisterFact { name_id: logical_id, stamp: b.stamp, kind: RegisterFactKind::Binding };
    assert_eq!(
        sender.register_detector_answer_facts(&[fact]).unwrap(),
        vec![RegisterFactAnswer::RecordedUnparked],
        "premise: sender holds the bind fact unparked"
    );
    (fact, logical_id)
}

/// D10 + D3 + D19 + D25 + D5/D6/D17/D18 (cluster halves):
/// - First settled contact sees the lost binding (no confirmation, no state-held row, no record).
/// - Second settled contact confirms it in one transaction (state-held row + durable pending
///   record, `register_findings == 1`), queuing `Repair::Register` (scope `None`, NOT gated by
///   `divergence_repair`).
/// - Third contact runs the whole-database pull outright, brings the binding and its stage data,
///   discharges the record, and leaves `register_repair_failed == 0`.
#[tokio::test]
async fn d10_d3_d19_d25_two_term_confirmation_outright_whole_pull_and_discharge() {
    let sender = start_node().await;
    let member = start_node().await;
    let (bind_fact, _logical_id) = setup_lost_binding(&sender.engine, &member.engine, "d10");

    let mut stalls = PeerStalls::new();
    let sender_id = sender.engine.node_id();

    // Contact 1: first sighting only — must NOT confirm, write a record, or plan a repair.
    let o1 = sync_once_with(&member.engine, sender.addr, SECRET, None, &mut stalls).await.unwrap();
    assert!(o1.exhausted, "premise: contact 1 reached tail");
    assert_eq!(
        stalls.register_detector_counts().findings,
        0,
        "D10: single sighting does not confirm"
    );
    assert!(
        member.engine.pending_register_repair_records().unwrap().is_empty(),
        "D10: no pending record after single sighting"
    );
    assert_eq!(
        stalls.repair_due(sender_id, false),
        None,
        "D10: no repair planned after 1st contact"
    );

    // Contact 2: second sighting confirms -> state-held row + durable record + Register repair.
    let o2 = sync_once_with(&member.engine, sender.addr, SECRET, None, &mut stalls).await.unwrap();
    assert!(o2.exhausted, "premise: contact 2 reached tail");
    assert_eq!(stalls.register_detector_counts().findings, 1, "confirmed on 2nd settled contact");
    let records = member.engine.pending_register_repair_records().unwrap();
    assert_eq!(records.len(), 1, "one pending register repair record created");
    assert_eq!(records[0].peer, sender_id);
    assert_eq!(records[0].facts, vec![bind_fact]);
    // D5/D6: state-held row raised for sender's origin at member's witnessed position.
    let state_held = member.engine.state_held().unwrap();
    assert!(
        state_held.get(bind_fact.stamp.origin()) >= bind_fact.stamp.hlc,
        "D5/D6: confirmation wrote state-held row covering the lost fact's origin"
    );
    // D3/D19/D25: repair_due returns Repair::Register without any divergence_repair switch.
    assert_eq!(
        stalls.repair_due(sender_id, false),
        Some((CollectionId(0), Repair::Register)),
        "D3/D19/D25: Register repair planned outright"
    );

    // Contact 3: runs whole-database Register pull outright, heals binding, discharges record!
    let o3 = sync_once_with(&member.engine, sender.addr, SECRET, None, &mut stalls).await.unwrap();
    assert!(o3.repairing, "contact 3 ran the Register repair");
    assert!(
        member.engine.pending_register_repair_records().unwrap().is_empty(),
        "D3: completed Register whole pull discharged the pending record"
    );
    assert_eq!(stalls.register_detector_counts().repair_failed, 0, "no repair failure");
    // Member now serves the bound stage's document through logical name `orders_d10`.
    let orders_m = member.engine.resolve(DB, "orders_d10").unwrap().meta;
    assert_eq!(orders_m.name, "orders_d10.__stg.s1", "logical name resolves to bound stage");
    assert_eq!(
        member.engine.count(&orders_m, WalkScope::Background).unwrap(),
        1,
        "bound stage document is now served on member"
    );
}

/// D24: multi-page differing fact replies over the wire. Lowering the responder's page limit to 1
/// forces multiple continuation pages on one settled contact; all facts are merged and confirmed.
#[tokio::test]
async fn d24_multi_page_register_divergence_reply_merges_all_facts() {
    let sender = start_node().await;
    let member = start_node().await;

    let (f1, _) = setup_lost_binding(&sender.engine, &member.engine, "p1");
    let (f2, _) = setup_lost_binding(&sender.engine, &member.engine, "p2");
    let (f3, _) = setup_lost_binding(&sender.engine, &member.engine, "p3");

    // Force 1 fact per page on `sender`, so 3 differing facts span 3 wire pages!
    test_hooks::set_register_reply_page_limit(sender.engine.node_id(), Some(1));

    let mut stalls = PeerStalls::new();
    stalls.whole_pull_gate_mut().set_hold_planned_pulls_for_test(true);

    sync_once_with(&member.engine, sender.addr, SECRET, None, &mut stalls).await.unwrap();
    assert!(member.engine.pending_register_repair_records().unwrap().is_empty());

    sync_once_with(&member.engine, sender.addr, SECRET, None, &mut stalls).await.unwrap();
    let records = member.engine.pending_register_repair_records().unwrap();
    assert_eq!(records.len(), 1, "all 3 facts merged across 3 pages into one record");
    let got: BTreeSet<RegisterFact> = records[0].facts.iter().copied().collect();
    assert_eq!(got, BTreeSet::from([f1, f2, f3]), "D24: every paged fact confirmed");

    // Unit check of `paginate_fact_map` preserving empty-vec differing DBs on page 1 only.
    let mut full: BTreeMap<String, Vec<ListedRegisterFact>> = BTreeMap::new();
    full.insert("empty_db".into(), Vec::new());
    let mut shop_list = vec![
        ListedRegisterFact { fact: f1, parked: false, stage_created: None },
        ListedRegisterFact { fact: f2, parked: false, stage_created: None },
        ListedRegisterFact { fact: f3, parked: false, stage_created: None },
    ];
    shop_list.sort();
    full.insert(DB.into(), shop_list);
    let p1 = paginate_fact_map(&full, None, 2);
    assert!(p1.differing.contains_key("empty_db"), "page 1 includes empty differing DB");
    assert_eq!(p1.differing[DB].len(), 2);
    let cursor1 = p1.next.expect("more facts remain");
    let p2 = paginate_fact_map(&full, Some(&cursor1), 2);
    assert!(!p2.differing.contains_key("empty_db"), "page 2 omits already-sent empty DB");
    assert_eq!(p2.differing[DB].len(), 1);
    assert!(p2.next.is_none(), "no more pages after page 2");
}

/// D24b: per-peer turn cursor names whole records without splitting, counts shared facts once,
/// advances independently per peer, and starves no record.
#[test]
fn d24b_per_peer_turn_cursor_whole_records_shared_facts_and_independent_peers() {
    let peer_a = NodeId::from_bytes([1; 16]);
    let make_fact = |n: u64| RegisterFact {
        name_id: CollectionId(n),
        stamp: Stamp::new(Hlc::new(100 + n, 0), peer_a, Epoch::ZERO),
        kind: RegisterFactKind::Binding,
    };
    let (f1, f2, f3, f4, f5) =
        (make_fact(1), make_fact(2), make_fact(3), make_fact(4), make_fact(5));

    // R1 = {f1, f2}, R2 = {f2, f3} (shares f2 -> union size 3!), R3 = {f4, f5}.
    let records = vec![
        PendingRegisterRepairRecord { id: 1, peer: peer_a, facts: vec![f1, f2], origins: vec![] },
        PendingRegisterRepairRecord { id: 2, peer: peer_a, facts: vec![f2, f3], origins: vec![] },
        PendingRegisterRepairRecord { id: 3, peer: peer_a, facts: vec![f4, f5], origins: vec![] },
    ];

    let mut cursor_p1 = 0u64;
    let mut cursor_p2 = 0u64;

    // With bound = 3: R1 (2 facts) + R2 (only 1 new fact because f2 is shared!) fit whole; R3 waits.
    let ask1 = select_asked_facts(&mut cursor_p1, &records, 3);
    assert_eq!(ask1, vec![f1, f2, f3], "R1 and R2 fit whole with shared f2 counted once");
    assert_eq!(cursor_p1, 2, "cursor stops after R2");

    // Asking P2 uses P2's own cursor (still 0 -> gets R1+R2, NOT R3!).
    assert_eq!(cursor_p2, 0, "P1's turn did not move P2's cursor");
    let ask_p2 = select_asked_facts(&mut cursor_p2, &records, 3);
    assert_eq!(ask_p2, vec![f1, f2, f3], "P2 starts from its own independent cursor");

    // P1's next turn starts right at R3 (whole record, no starvation!).
    let ask2 = select_asked_facts(&mut cursor_p1, &records, 3);
    assert_eq!(ask2, vec![f4, f5], "P1's 2nd turn serves R3 whole without splitting R1");
    assert_eq!(cursor_p1, 3);

    // P1's 3rd turn wraps cleanly back to R1 + R2.
    let ask3 = select_asked_facts(&mut cursor_p1, &records, 3);
    assert_eq!(ask3, vec![f1, f2, f3], "wraps back cleanly");

    // Verify bound >= total distinct facts fits all records and resets cursor.
    let mut cursor_all = 0u64;
    let all = select_asked_facts(&mut cursor_all, &records, MAX_REGISTER_ASK_FACTS);
    assert_eq!(all.len(), 5);
    assert_eq!(cursor_all, 0);

    // End-to-end through `PeerStalls::prepare_register_ask` on a real `Engine` holding three
    // pending records across two distinct peers (`peer_a`, `peer_b`): advancing `peer_a`'s turn
    // cursor must NOT advance `peer_b`'s cursor!
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    let peer_b = NodeId::from_bytes([2; 16]);
    engine.confirm_register_finding_with_bound(peer_a, &[f1, f2], &[f1, f2], 2).unwrap();
    engine.confirm_register_finding_with_bound(peer_a, &[f2, f3], &[f2, f3], 2).unwrap();
    engine.confirm_register_finding_with_bound(peer_a, &[f4, f5], &[f4, f5], 2).unwrap();
    assert_eq!(engine.pending_register_repair_records().unwrap().len(), 3);

    let mut stalls = PeerStalls::new();
    stalls.set_max_register_ask_facts_for_test(3);
    let vv = VersionVector::new();

    // Peer A's first ask takes R1 + R2 = [f1, f2, f3] (shared f2 counted once; R3 waits).
    let (_, wire_a1) = stalls.prepare_register_ask(&engine, peer_a, &vv).unwrap();
    assert_eq!(
        wire_a1.asked_facts,
        vec![f1, f2, f3],
        "D24b: peer_a ask 1 takes R1+R2 whole with shared f2 counted once"
    );

    // Peer B's first ask MUST start from its own independent cursor (R1+R2, NOT R3!).
    let (_, wire_b1) = stalls.prepare_register_ask(&engine, peer_b, &vv).unwrap();
    assert_eq!(
        wire_b1.asked_facts,
        vec![f1, f2, f3],
        "D24b: peer_b keeps its own turn cursor independent of peer_a"
    );

    // Peer A's second ask continues from its cursor at R3 = [f4, f5].
    let (_, wire_a2) = stalls.prepare_register_ask(&engine, peer_a, &vv).unwrap();
    assert_eq!(
        wire_a2.asked_facts,
        vec![f4, f5],
        "D24b: peer_a ask 2 takes R3 whole without starving it"
    );
}

/// D36 + D21 (R1 contract):
/// - When the responder's tombstone horizon is strictly above the asker's `drop_bound`, Contact 1
///   answers `NotCompared { peer_horizon }` (`not_compared == 1`, raising `known_peer_horizon`),
///   and skips fact comparison (zero false diffs across mismatched bounds); subsequent contacts
///   with the raised `drop_bound` compare, confirm, and heal a lost binding stamped above it!
/// - When the asker holds a fact the responder lacks, `peer_lacks` increments with zero findings.
#[tokio::test]
async fn d36_and_d21_horizon_not_compared_still_heals_uncollected_and_counts_peer_lacks() {
    let sender = start_node().await;
    let member = start_node().await;

    // Advance sender's tombstone horizon BEFORE the lost binding is stamped (creating + dropping a
    // dummy collection and collecting tombstones ONLY with `oplog_retention_secs = u64::MAX`,
    // `tombstone_retention_secs = 0`), so `member.horizon < sender.horizon < bind_stamp`.
    sender.engine.create_collection(DB, "ephemeral_drop").unwrap();
    sender.engine.drop_collection(DB, "ephemeral_drop").unwrap();
    let c_ephem = creation_entry(&sender.engine, DB, "ephemeral_drop");
    let d_ephem = drop_entry(&sender.engine, CollectionId::derive(DB, "ephemeral_drop"));
    member.engine.apply_batch(&[c_ephem, d_ephem]).unwrap();
    let horizon_now = now_ms() + 10;
    sender.engine.collect_garbage_at(horizon_now, RetentionPolicy::new(u64::MAX, 0)).unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let (_bind_fact, _) = setup_lost_binding(&sender.engine, &member.engine, "d36");
    assert!(
        sender.engine.tombstone_horizon().unwrap() > member.engine.tombstone_horizon().unwrap(),
        "premise: sender's tombstone horizon is strictly above member's horizon"
    );

    let mut stalls = PeerStalls::new();
    let sender_id = sender.engine.node_id();

    // Contact 1: drops NotCompared (not_compared == 1), known_peer_horizon raised, uncollected skipped.
    let o1 = sync_once_with(&member.engine, sender.addr, SECRET, None, &mut stalls).await.unwrap();
    assert!(o1.exhausted && o1.applied == 0, "premise: contact 1 settled without snapshot heal");
    assert_eq!(stalls.register_detector_counts().not_compared, 1, "D36: drop part NotCompared");
    assert!(
        stalls.known_peer_horizon_for_test(sender_id).is_some(),
        "D36: known_peer_horizon updated from NotCompared"
    );
    assert_eq!(stalls.register_detector_counts().findings, 0, "no finding on NotCompared contact");

    // Contact 2: drops and uncollected both compared at raised bound -> 1st sighting.
    sync_once_with(&member.engine, sender.addr, SECRET, None, &mut stalls).await.unwrap();
    assert_eq!(stalls.register_detector_counts().findings, 0, "1st sighting only");

    // Contact 3: 2nd sighting confirms and plans Register repair!
    sync_once_with(&member.engine, sender.addr, SECRET, None, &mut stalls).await.unwrap();
    assert_eq!(stalls.register_detector_counts().findings, 1, "D36: uncollected confirmed");
    assert_eq!(
        stalls.repair_due(sender_id, false),
        Some((CollectionId(0), Repair::Register)),
        "D36: Register repair planned"
    );

    // Contact 4: heals!
    sync_once_with(&member.engine, sender.addr, SECRET, None, &mut stalls).await.unwrap();
    assert!(member.engine.pending_register_repair_records().unwrap().is_empty());

    // D21: Now swap roles — member creates & binds a new swapped collection that sender does NOT
    // hold (advancing sender's witnessed vector past it), then member checks sender -> peer_lacks!
    let (_extra, _) = setup_lost_binding(&member.engine, &sender.engine, "d21");
    let before = stalls.register_detector_counts();
    sync_once_with(&member.engine, sender.addr, SECRET, None, &mut stalls).await.unwrap();
    let after = stalls.register_detector_counts();
    assert_eq!(after.peer_lacks, before.peer_lacks + 1, "D21: peer_lacks counted");
    assert_eq!(after.findings, before.findings, "D21: no asker finding when only peer lacks");
}

/// D9 + D9c + D26 + D28 + D29b:
/// - Member confirms a lost binding from P1 while held, then receives the binding via replay
///   (so member holds it and hashes are equal!).
/// - A Register pull from P2 whose pages omit the binding (simulated by P2 never holding it)
///   leaves the record pending and counts `register_repair_failed == 1` (judged by carry discharge,
///   NOT by what member holds: D9c/D26/D29b) and cools `(P2, fact)` under R-2 (D9).
/// - Restarting member (`D28`: new `PeerStalls`) preserves the durable pending record in storage,
///   and a Register pull from P1 discharges it cleanly!
#[tokio::test]
async fn d9_d9c_d26_d28_d29b_carry_judged_discharge_per_fact_cooldown_and_restart() {
    let p1 = start_node().await;
    let p2 = start_node().await;
    let member = start_node().await;

    let (f1, _) = setup_lost_binding(&p1.engine, &member.engine, "d9_f1");
    let (f2, _) = setup_lost_binding(&p1.engine, &member.engine, "d9_f2");

    let mut stalls = PeerStalls::new();
    let t0 = Instant::now();
    stalls.set_hold_clock_for_test(Some(t0));
    stalls.set_register_repair_cooldown(Duration::from_secs(600));
    stalls.whole_pull_gate_mut().set_hold_planned_pulls_for_test(true);

    // Confirm f1 and f2 via two settled contacts with P1 (as separate records via bound=1).
    stalls.set_max_register_facts_per_record_for_test(1);
    sync_once_with(&member.engine, p1.addr, SECRET, None, &mut stalls).await.unwrap();
    sync_once_with(&member.engine, p1.addr, SECRET, None, &mut stalls).await.unwrap();
    let recs = member.engine.pending_register_repair_records().unwrap();
    assert_eq!(recs.len(), 2, "two distinct pending records for f1 and f2");

    // D26 / D28: replay brings BOTH bindings onto `member` before the Register pull runs.
    let b1 = bind_entry(&p1.engine, DB, "orders_d9_f1", "orders_d9_f1.__stg.s1");
    let b2 = bind_entry(&p1.engine, DB, "orders_d9_f2", "orders_d9_f2.__stg.s1");
    member.engine.apply_batch(&[b1, b2]).unwrap();

    // D9c / D29b: P2 does NOT hold f1, yet we create a record pinned to P2 for f1 and run a
    // Register pull against P2: even though `member` holds f1, P2's pages did NOT carry f1, so
    // the record MUST STAY, `register_repair_failed == 1`, and `(P2, f1)` cools for 600s!
    let p2_id = p2.engine.node_id();
    let p2_rec_ids = member
        .engine
        .confirm_register_finding_with_bound(p2_id, &[f1], &[f1], 1)
        .unwrap()
        .created_record_ids;
    assert_eq!(p2_rec_ids.len(), 1);
    let p2_rec_id = p2_rec_ids[0];

    let mut stalls_p2 = PeerStalls::new();
    stalls_p2.set_hold_clock_for_test(Some(t0));
    stalls_p2.set_register_repair_cooldown(Duration::from_secs(600));
    // Force P2 to answer `RecordedUnparked` for `f1` even on the post-pull divergence check, so
    // only `(P2, f1)`'s R-2 cooldown blocks a second pull inside 600s!
    test_hooks::set_force_fact_answer_unparked(p2_id, f1, true);
    stalls_p2.record_register_answer_for_test(p2_id, f1, RegisterFactAnswer::RecordedUnparked);
    stalls_p2.plan_pending_register_repairs(&member.engine, None).unwrap();
    assert_eq!(
        stalls_p2.repair_due(p2_id, false),
        Some((CollectionId(0), Repair::Register)),
        "premise: Register pull planned against P2"
    );
    sync_once_with(&member.engine, p2.addr, SECRET, None, &mut stalls_p2).await.unwrap();
    assert!(
        member.engine.pending_register_repair_record(p2_rec_id).unwrap().is_some(),
        "D9c/D26/D29b: record MUST STAY when pull did not carry fact even though member holds it"
    );
    assert_eq!(stalls_p2.register_detector_counts().repair_failed, 1, "D9c: counted failed");

    // D9: `(P2, f1)` is cooling -> NO second pull for f1 inside cooldown even though P2 still
    // answers RecordedUnparked!
    stalls_p2.plan_pending_register_repairs(&member.engine, None).unwrap();
    assert_eq!(
        stalls_p2.repair_due(p2_id, false),
        None,
        "D9: (P2, f1) cooled inside 600s cooldown"
    );
    test_hooks::set_force_fact_answer_unparked(p2_id, f1, false);
    // D9: Cooldown is per (peer, fact) — a DIFFERENT fact f2 on P2 is NOT blocked!
    member.engine.confirm_register_finding_with_bound(p2_id, &[f2], &[f2], 1).unwrap();
    stalls_p2.record_register_answer_for_test(p2_id, f2, RegisterFactAnswer::RecordedUnparked);
    stalls_p2.plan_pending_register_repairs(&member.engine, None).unwrap();
    assert_eq!(
        stalls_p2.repair_due(p2_id, false),
        Some((CollectionId(0), Repair::Register)),
        "D9: (P2, f2) is NOT blocked by (P2, f1)'s cooldown"
    );

    // D28: Simulate restart (brand-new `PeerStalls`) with member ALREADY holding f1 & f2:
    // durable records survive. No blind pull launches before a settled contact answers yes; the
    // first settled contact with P1 asks `f1` and `f2` (despite equal hashes!), receives
    // `RecordedUnparked`, queues `Repair::Register`, and the next contact pulls & discharges all!
    let mut after_restart = PeerStalls::new();
    after_restart.plan_pending_register_repairs(&member.engine, None).unwrap();
    assert_eq!(
        after_restart.repair_due(p1.engine.node_id(), false),
        None,
        "D28/D31: no blind pull before a settled contact answers RecordedUnparked"
    );
    sync_once_with(&member.engine, p1.addr, SECRET, None, &mut after_restart).await.unwrap();
    assert_eq!(
        after_restart.repair_due(p1.engine.node_id(), false),
        Some((CollectionId(0), Repair::Register)),
        "D28: after settled contact answers RecordedUnparked (despite equal hashes), pull is planned"
    );
    sync_once_with(&member.engine, p1.addr, SECRET, None, &mut after_restart).await.unwrap();
    assert!(
        member.engine.pending_register_repair_records().unwrap().is_empty(),
        "D28/D29: P1's whole pull carried f1 & f2 and discharged EVERY pending record (including P2's)"
    );
    assert_eq!(after_restart.register_detector_counts().repair_failed, 0);
}

/// D30 + D30b + D30c + D30d + D30e + D31:
/// Candidate selection, stored-peer silence clock (listed & unlisted), immediate fallback on
/// `NotRecorded` / `RecordedParked`, parked release clearing cached parked answer, and
/// unmeetable record leaving no pull / no failure.
#[test]
fn d30_to_d31_candidate_selection_silence_grace_immediate_fallback_and_unmeetable_record() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    let p_stored = NodeId::from_bytes([1; 16]);
    let p_fallback = NodeId::from_bytes([2; 16]);
    let p_behind = NodeId::from_bytes([3; 16]);

    let fact = RegisterFact {
        name_id: CollectionId::derive(DB, "orders"),
        stamp: Stamp::new(Hlc::new(500, 0), p_stored, Epoch::ZERO),
        kind: RegisterFactKind::Binding,
    };
    engine.confirm_register_finding(p_stored, &[fact], &[fact]).unwrap();

    let t0 = Instant::now();
    let grace = Duration::from_secs(60);

    // --- D30d (listed) + D30e: listed silent stored peer keeps its place inside grace,
    // falls back to p_fallback past grace!
    {
        let mut stalls = PeerStalls::new();
        stalls.set_hold_clock_for_test(Some(t0));
        stalls.whole_pull_gate_mut().set_silence_grace_for_test(grace);
        let live = BTreeSet::from([p_stored, p_fallback, p_behind]);
        stalls.record_register_answer_for_test(
            p_fallback,
            fact,
            RegisterFactAnswer::RecordedUnparked,
        );
        stalls.record_register_answer_for_test(p_behind, fact, RegisterFactAnswer::NotRecorded);

        // Before grace: stored peer holds its place without launching a blind pull before a
        // settled contact answers RecordedUnparked; fallback is NOT planned either.
        stalls.plan_pending_register_repairs(&engine, Some(&live)).unwrap();
        assert_eq!(
            stalls.repair_due(p_fallback, false),
            None,
            "D30d (listed): fallback must not run before silence grace"
        );
        assert_eq!(
            stalls.repair_due(p_stored, false),
            None,
            "D31: listed stored peer does not launch a blind pull before answering RecordedUnparked"
        );

        // Past grace: listed silent stored peer loses its place -> p_fallback chosen (not p_behind).
        stalls.set_hold_clock_for_test(Some(t0 + grace + Duration::from_secs(1)));
        stalls.plan_pending_register_repairs(&engine, Some(&live)).unwrap();
        assert_eq!(
            stalls.repair_due(p_behind, false),
            None,
            "D30: peer answering NotRecorded is never chosen"
        );
        assert_eq!(
            stalls.repair_due(p_fallback, false),
            Some((CollectionId(0), Repair::Register)),
            "D30e: listed silent stored peer falls back past silence grace"
        );
    }

    // --- D31 listed-peer restart leg: after restart with `p_stored` STILL in `live`, `p_stored`
    // no longer holds the fact -> NO blind pull before settled contact, NO pull after NotRecorded,
    // `repair_failed == 0`, record and state-held row stay!
    {
        let mut stalls = PeerStalls::new();
        stalls.set_hold_clock_for_test(Some(t0));
        stalls.whole_pull_gate_mut().set_silence_grace_for_test(grace);
        let live_with_stored = BTreeSet::from([p_stored, p_behind]);

        // Tick 1 after restart (before any settled contact): MUST NOT launch a blind pull!
        stalls.plan_pending_register_repairs(&engine, Some(&live_with_stored)).unwrap();
        assert_eq!(
            stalls.repair_due(p_stored, false),
            None,
            "D31: no blind pull against listed stored peer before settled contact answers yes"
        );
        assert_eq!(stalls.register_detector_counts().repair_failed, 0);

        // Settled contacts return NotRecorded from every peer (including listed p_stored):
        stalls.record_register_answer_for_test(p_stored, fact, RegisterFactAnswer::NotRecorded);
        stalls.record_register_answer_for_test(p_behind, fact, RegisterFactAnswer::NotRecorded);
        stalls.plan_pending_register_repairs(&engine, Some(&live_with_stored)).unwrap();
        assert_eq!(stalls.repair_due(p_stored, false), None, "D31: no pull after NotRecorded");
        assert_eq!(stalls.repair_due(p_behind, false), None, "D31: no pull from other NotRecorded");
        assert_eq!(stalls.register_detector_counts().repair_failed, 0, "D31: failed stays 0");
        assert_eq!(engine.pending_register_repair_records().unwrap().len(), 1, "D31: record stays");
        assert!(
            engine.state_held().unwrap().get(fact.stamp.origin()) >= fact.stamp.hlc,
            "D31: state-held row stays"
        );
    }

    // --- D30 + D30d (unlisted): unlisted stored peer waits out grace, then falls back!
    {
        let mut stalls = PeerStalls::new();
        stalls.set_hold_clock_for_test(Some(t0));
        stalls.whole_pull_gate_mut().set_silence_grace_for_test(grace);
        let live_without_stored = BTreeSet::from([p_fallback, p_behind]);
        stalls.record_register_answer_for_test(
            p_fallback,
            fact,
            RegisterFactAnswer::RecordedUnparked,
        );

        stalls.plan_pending_register_repairs(&engine, Some(&live_without_stored)).unwrap();
        assert_eq!(
            stalls.repair_due(p_fallback, false),
            None,
            "D30d (unlisted): unlisted stored peer holds its place inside grace"
        );

        stalls.set_hold_clock_for_test(Some(t0 + grace + Duration::from_secs(1)));
        stalls.plan_pending_register_repairs(&engine, Some(&live_without_stored)).unwrap();
        assert_eq!(
            stalls.repair_due(p_fallback, false),
            Some((CollectionId(0), Repair::Register)),
            "D30: unlisted stored peer falls back past grace"
        );
    }

    // --- D30c: stored peer answers NotRecorded -> immediate fallback BEFORE grace!
    {
        let mut stalls = PeerStalls::new();
        stalls.set_hold_clock_for_test(Some(t0));
        stalls.whole_pull_gate_mut().set_silence_grace_for_test(grace);
        let live = BTreeSet::from([p_stored, p_fallback]);
        stalls.record_register_answer_for_test(p_stored, fact, RegisterFactAnswer::NotRecorded);
        stalls.record_register_answer_for_test(
            p_fallback,
            fact,
            RegisterFactAnswer::RecordedUnparked,
        );
        stalls.plan_pending_register_repairs(&engine, Some(&live)).unwrap();
        assert_eq!(
            stalls.repair_due(p_fallback, false),
            Some((CollectionId(0), Repair::Register)),
            "D30c: NotRecorded from stored peer falls back immediately before grace"
        );
    }

    // --- D30b + D31: every peer answers Parked or NotRecorded -> no pull, failed = 0; then
    // peer releases parked -> RecordedUnparked -> immediately planned!
    {
        let mut stalls = PeerStalls::new();
        stalls.set_hold_clock_for_test(Some(t0));
        stalls.whole_pull_gate_mut().set_silence_grace_for_test(grace);
        let live = BTreeSet::from([p_fallback, p_behind]);
        stalls.record_register_answer_for_test(
            p_fallback,
            fact,
            RegisterFactAnswer::RecordedParked,
        );
        stalls.record_register_answer_for_test(p_behind, fact, RegisterFactAnswer::NotRecorded);
        stalls.plan_pending_register_repairs(&engine, Some(&live)).unwrap();
        stalls.set_hold_clock_for_test(Some(t0 + grace + Duration::from_secs(1)));
        stalls.plan_pending_register_repairs(&engine, Some(&live)).unwrap();
        assert_eq!(
            stalls.repair_due(p_fallback, false),
            None,
            "D30b/D31: parked holder not pulled"
        );
        assert_eq!(stalls.repair_due(p_behind, false), None, "D31: NotRecorded peer not pulled");
        assert_eq!(stalls.register_detector_counts().repair_failed, 0, "D31: failed == 0");
        assert_eq!(engine.pending_register_repair_records().unwrap().len(), 1, "D31: record stays");

        // Now p_fallback releases the parked fact and answers RecordedUnparked!
        stalls.record_register_answer_for_test(
            p_fallback,
            fact,
            RegisterFactAnswer::RecordedUnparked,
        );
        stalls.plan_pending_register_repairs(&engine, Some(&live)).unwrap();
        assert_eq!(
            stalls.repair_due(p_fallback, false),
            Some((CollectionId(0), Repair::Register)),
            "D30b: once parked holder releases and answers unparked, repair is planned immediately"
        );
    }
}

/// D30f (legs 1, 2, 3) + D37 (cluster half):
/// - Candidate whose serving vector does NOT cover a recorded drop answers `NotRecorded` (even if
///   its witnessed vector covers it) and is NOT pulled from (legs 1–2).
/// - Forced `RecordedUnparked` (leg 3): pull completes without bringing the drop, record stays,
///   `register_repair_failed == 1`, and `(peer, drop)` cools!
/// - D37: confirmed drop record whose sender's horizon later rises above the drop still carries
///   the drop on a Register pull and clears the record with `register_repair_failed == 0`.
#[tokio::test]
async fn d30f_serving_vector_coverage_and_d37_recorded_drop_travels_above_horizon() {
    let origin = start_node().await;
    let sender = start_node().await;
    let member = start_node().await;

    // Create + drop a plain collection `plain_d37` on `origin`, replicate to `sender`.
    let plain = origin.engine.create_collection(DB, "plain_d37").unwrap();
    origin.engine.drop_collection(DB, "plain_d37").unwrap();
    let c_plain = creation_entry(&origin.engine, DB, "plain_d37");
    let d_plain = drop_entry(&origin.engine, plain.id);
    sender.engine.apply_batch(&[c_plain.clone(), d_plain.clone()]).unwrap();
    // Member sees `c_plain` and a later entry from `origin` so its witnessed vector covers `d_plain`
    // without holding `d_plain`.
    std::thread::sleep(Duration::from_millis(5));
    let tail = origin.engine.create_collection(DB, "tail_d37").unwrap();
    origin.engine.insert(&tail, doc! { "_id": 1 }).unwrap();
    let c_tail = creation_entry(&origin.engine, DB, "tail_d37");
    let w_tail = full_oplog(&origin.engine)
        .into_iter()
        .find(|e| e.collection == tail.id && e.kind == OpKind::Insert)
        .unwrap();
    sender.engine.apply_batch(&[c_tail.clone(), w_tail.clone()]).unwrap();
    member.engine.apply_batch(&[c_plain, c_tail, w_tail]).unwrap();

    let drop_fact = RegisterFact {
        name_id: plain.id,
        stamp: d_plain.stamp,
        kind: RegisterFactKind::CollectionDrop,
    };

    // D37: confirm the drop record against `sender` while held, THEN raise `sender`'s tombstone
    // horizon above `d_plain` while `sender` still records the drop fact!
    let mut stalls = PeerStalls::new();
    stalls.whole_pull_gate_mut().set_hold_planned_pulls_for_test(true);
    sync_once_with(&member.engine, sender.addr, SECRET, None, &mut stalls).await.unwrap();
    sync_once_with(&member.engine, sender.addr, SECRET, None, &mut stalls).await.unwrap();
    let recs = member.engine.pending_register_repair_records().unwrap();
    assert_eq!(recs.len(), 1, "D37 premise: drop record confirmed while held");
    assert_eq!(recs[0].facts, vec![drop_fact]);

    // Raise sender's horizon strictly above `d_plain` without removing `d_plain`'s drop fact.
    let newcomer = start_node().await;
    std::thread::sleep(Duration::from_millis(10));
    newcomer.engine.create_collection(DB, "bump_h").unwrap();
    newcomer.engine.drop_collection(DB, "bump_h").unwrap();
    std::thread::sleep(Duration::from_millis(5));
    let k = newcomer.engine.create_collection(DB, "keep_h").unwrap();
    newcomer.engine.insert(&k, doc! { "_id": 1 }).unwrap();
    collect_all_oplog(&newcomer.engine);
    let mut prog = SnapshotProgress::whole_database();
    while !prog.is_complete() {
        let page = newcomer.engine.snapshot_page(prog.after().cloned(), None).unwrap();
        sender.engine.apply_snapshot_page(newcomer.engine.node_id(), &mut prog, &page).unwrap();
    }
    assert!(
        sender.engine.tombstone_horizon().unwrap().is_some_and(|h| h > d_plain.stamp.hlc),
        "D37 premise: sender horizon is now strictly above the recorded drop"
    );

    // Release hold: Register pull from `sender` carries the drop and discharges the record!
    stalls.whole_pull_gate_mut().set_hold_planned_pulls_for_test(false);
    assert_eq!(
        stalls.repair_due(sender.engine.node_id(), false),
        Some((CollectionId(0), Repair::Register))
    );
    sync_once_with(&member.engine, sender.addr, SECRET, None, &mut stalls).await.unwrap();
    assert!(
        member.engine.pending_register_repair_records().unwrap().is_empty(),
        "D37: recorded drop above raised horizon still travelled and discharged record"
    );
    assert_eq!(stalls.register_detector_counts().repair_failed, 0);

    // D30f (legs 1, 2, 3): a candidate `cand` records a drop X (and even covers X in its witnessed
    // vector) while its serving vector does NOT cover X -> answers NotRecorded (not pulled), and
    // under forced RecordedUnparked its pull fails to discharge -> record stays & failed == 1!
    let d_origin = start_node().await;
    let cand = start_node().await;
    let m2 = start_node().await;
    let ghost = d_origin.engine.create_collection(DB, "ghost_d30f").unwrap();
    d_origin.engine.drop_collection(DB, "ghost_d30f").unwrap();
    let d_ghost = drop_entry(&d_origin.engine, ghost.id);
    let drop_stamp = d_ghost.stamp;
    // Feed `cand` a snapshot page carrying `d_ghost`'s drop fact with `page.versions` empty so
    // `cand` records the drop fact in `DROP_FACTS` while its serving vector does NOT cover it.
    let mut page = d_origin.engine.snapshot_page(None, None).unwrap();
    page.versions = VersionVector::new();
    let mut p_cand = SnapshotProgress::whole_database();
    cand.engine.apply_snapshot_page(d_origin.engine.node_id(), &mut p_cand, &page).unwrap();
    // Witnessed covers drop_stamp on `cand` and `m2`, serving vector on `cand` does NOT.
    cand.engine.claim_witnessed_for_test(&drop_stamp);
    m2.engine.claim_witnessed_for_test(&drop_stamp);
    assert!(
        cand.engine.version_vector().unwrap().get(drop_stamp.origin()) < drop_stamp.hlc,
        "D30f premise: cand serving vector does NOT cover drop_stamp"
    );
    assert!(
        cand.engine.witnessed_vector().unwrap().get(drop_stamp.origin()) >= drop_stamp.hlc,
        "D30f leg 2 premise: cand witnessed vector DOES cover drop_stamp"
    );

    let drop_x = RegisterFact {
        name_id: ghost.id,
        stamp: drop_stamp,
        kind: RegisterFactKind::CollectionDrop,
    };
    let ans = cand.engine.register_detector_answer_facts(&[drop_x]).unwrap();
    assert_eq!(
        ans,
        vec![RegisterFactAnswer::NotRecorded],
        "D30f legs 1-2: candidate whose serving vector lacks drop X answers NotRecorded"
    );

    // Leg 3: confirm record pointing to `cand` and force `cand` to answer RecordedUnparked ->
    // pull completes without `m2` recording X -> record STAYS, repair_failed == 1, cooled!
    let cand_id = cand.engine.node_id();
    let rec_id = m2
        .engine
        .confirm_register_finding(cand_id, &[drop_x], &[drop_x])
        .unwrap()
        .created_record_ids[0];
    test_hooks::set_force_fact_answer_unparked(cand_id, drop_x, true);
    let mut m2_stalls = PeerStalls::new();
    let t0 = Instant::now();
    m2_stalls.set_hold_clock_for_test(Some(t0));
    m2_stalls.set_register_repair_cooldown(Duration::from_secs(600));
    m2_stalls.record_register_answer_for_test(
        cand_id,
        drop_x,
        RegisterFactAnswer::RecordedUnparked,
    );
    m2_stalls.plan_pending_register_repairs(&m2.engine, None).unwrap();
    assert_eq!(m2_stalls.repair_due(cand_id, false), Some((CollectionId(0), Repair::Register)));
    sync_once_with(&m2.engine, cand.addr, SECRET, None, &mut m2_stalls).await.unwrap();
    test_hooks::set_force_fact_answer_unparked(cand_id, drop_x, false);
    assert!(
        m2.engine.pending_register_repair_record(rec_id).unwrap().is_some(),
        "D30f leg 3: record MUST STAY when candidate's pages could not bring the drop"
    );
    assert_eq!(m2_stalls.register_detector_counts().repair_failed, 1, "D30f leg 3: failed == 1");
    assert_eq!(
        m2_stalls.repair_due(cand_id, false),
        None,
        "D30f leg 3: no second pull inside cooldown"
    );
}

/// D14a + D14b + D38: `PassedMarks` hooks (`marks_asked`, `without_what_is_not_vouched`, and
/// `marks_ask_again` on declined release) populate `PassedMarks` and end the bounded parked excuse.
#[test]
fn d14a_d14b_d38_passed_marks_from_walked_withheld_and_declined() {
    let mut stalls = PeerStalls::new();
    let peer = NodeId::from_bytes([9; 16]);
    let own_origin = kimmy_core::Origin { node: NodeId::from_bytes([1; 16]), epoch: Epoch::ZERO };
    let s1 = Stamp::new(Hlc::new(100, 0), own_origin.node, own_origin.epoch);
    let s2 = Stamp::new(Hlc::new(200, 0), own_origin.node, own_origin.epoch);
    let s3 = Stamp::new(Hlc::new(300, 0), own_origin.node, own_origin.epoch);

    // Initially nothing passed.
    let pm0 = stalls.passed_marks_for(peer);
    assert!(!pm0.excuse_ended(&s1) && !pm0.excuse_ended(&s2) && !pm0.excuse_ended(&s3));

    // D14a: `marks_to_ask` + `marks_served` walks past `s1` -> `walked_past` ends excuse for `s1`.
    let span = kimmy_storage::MarkedRange { origin: own_origin, from: s1.hlc, through: s1.hlc };
    let _ = stalls.marks_to_ask(peer, vec![(span, vec![s1.hlc])], Instant::now());
    stalls.marks_served(peer, Some(s1), true, Instant::now());
    let pm1 = stalls.passed_marks_for(peer);
    assert!(pm1.excuse_ended(&s1), "D14a: walked span ends excuse for s1");
    assert!(!pm1.excuse_ended(&s2), "s2 above walked span is still excused");

    // D14b: `without_what_is_not_vouched` records `s2` as withheld -> excuse ended for `s2`.
    stalls.set_marks_withheld(peer, &[s2]);
    let pm2 = stalls.passed_marks_for(peer);
    assert!(pm2.excuse_ended(&s2), "D14b: withheld unvouched stamp ends parked excuse");

    // D38: `marks_ask_again` + `record_marks_declined` keeps `s3` in `withheld_or_declined` even
    // after `marks_asked` is dropped!
    stalls.record_marks_declined(peer, &[s3]);
    let pm3 = stalls.passed_marks_for(peer);
    assert!(pm3.excuse_ended(&s3), "D38: declined release stamp ends parked excuse");

    // Once vouched (`set_marks_withheld` empty), withheld/declined clears cleanly.
    stalls.set_marks_withheld(peer, &[]);
    let pm4 = stalls.passed_marks_for(peer);
    assert!(!pm4.excuse_ended(&s2) && !pm4.excuse_ended(&s3));
    let _ = PassedMarks::default();
}

/// D50 + D51 + D27:
/// - D50(a): active count `Replay` shelved back to `queued` at its floor with `stalled == 0` when
///   `Register` takes the round; resumes after Register completes without counting missed rounds!
/// - D50(b): active count scoped `Snapshot` re-queued and its scoped cursor forgotten so it starts
///   again at page 1 after Register completes!
/// - D50(c): active `Converge` abandoned with its cooldown via `whole_database_takes_over`!
/// - D51: Register pull released by R-1 with a whole-DB cursor still held is exempt from the
///   `whole_pending` promotion filter and `repair_due` hands it out to resume its cursor!
#[test]
fn d50_d51_repair_due_priority_shelving_and_resume_own_cursor() {
    let peer = NodeId::from_bytes([4; 16]);
    let coll = CollectionId::derive(DB, "orders");
    let fact = RegisterFact {
        name_id: coll,
        stamp: Stamp::new(Hlc::new(100, 0), peer, Epoch::ZERO),
        kind: RegisterFactKind::Binding,
    };

    // D50(a): active Replay shelved at its floor.
    {
        let mut stalls = PeerStalls::new();
        let floor = Hlc::new(42, 0);
        assert!(stalls.plan_repair(peer, coll, Repair::Replay { from: floor }));
        assert_eq!(stalls.repair_due(peer, false), Some((coll, Repair::Replay { from: floor })));

        // Enqueue Register pull -> repair_due hands out Register and shelves Replay at `floor`.
        stalls.whole_pull_gate_mut().enqueue(peer, PlannedPullKind::Register, [fact]);
        assert_eq!(stalls.repair_due(peer, false), Some((CollectionId(0), Repair::Register)));
        // Several rounds pass while Register runs: Replay must NOT be abandoned!
        for _ in 0..5 {
            assert_eq!(stalls.repair_due(peer, false), Some((CollectionId(0), Repair::Register)));
        }
        // Cancel/complete Register -> Replay resumes from exact same `floor`!
        stalls.whole_pull_gate_mut().cancel(peer, PlannedPullKind::Register);
        assert_eq!(
            stalls.repair_due(peer, false),
            Some((coll, Repair::Replay { from: floor })),
            "D50(a): Replay resumed at its floor with zero missed rounds counted"
        );
    }

    // D50(b): active scoped Snapshot re-queued and scoped cursor forgotten.
    {
        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_repair(peer, coll, Repair::Snapshot));
        assert_eq!(stalls.repair_due(peer, false), Some((coll, Repair::Snapshot)));
        let _ = stalls.hold_a_pull_for_test(peer, Some(coll));
        stalls.whole_pull_gate_mut().enqueue(peer, PlannedPullKind::Register, [fact]);
        assert_eq!(stalls.repair_due(peer, false), Some((CollectionId(0), Repair::Register)));
        assert!(
            !stalls.pulls_held_for_test().contains(&peer),
            "D50(b): scoped cursor forgotten so Snapshot restarts at page 1"
        );
        stalls.whole_pull_gate_mut().cancel(peer, PlannedPullKind::Register);
        assert_eq!(
            stalls.repair_due(peer, false),
            Some((coll, Repair::Snapshot)),
            "D50(b): scoped Snapshot re-queued, not abandoned"
        );
    }

    // D50(c): active Converge abandoned with cooldown.
    {
        let mut stalls = PeerStalls::new();
        assert_eq!(
            stalls.plan_digest_repair(peer, coll, VersionVector::new()),
            crate::transport::DigestPlan::Planned
        );
        assert_eq!(stalls.repair_due(peer, false), Some((coll, Repair::Converge)));
        stalls.whole_pull_gate_mut().enqueue(peer, PlannedPullKind::Register, [fact]);
        assert_eq!(stalls.repair_due(peer, false), Some((CollectionId(0), Repair::Register)));
        stalls.whole_pull_gate_mut().cancel(peer, PlannedPullKind::Register);
        assert_eq!(
            stalls.repair_due(peer, false),
            None,
            "D50(c): active Converge abandoned on whole-pull takeover"
        );
    }

    // D51: Register pull with whole-DB cursor held (pages > 0) is handed out by repair_due!
    {
        let mut stalls = PeerStalls::new();
        let _ = stalls.hold_a_pull_for_test(peer, None);
        stalls.whole_pull_gate_mut().enqueue(peer, PlannedPullKind::Register, [fact]);
        assert_eq!(
            stalls.repair_due(peer, false),
            Some((CollectionId(0), Repair::Register)),
            "D51: Register repair exempt from whole_pending promotion filter and resumes its cursor"
        );
    }
}

/// D39 + D39c(e,f) + D39d + D39e + D39g:
/// Hidden-physical door 3-round confirmation, guards, ordinary-pull discharge, failed-heal guard +
/// cooldown, and parked-answer cooldown lapse.
#[tokio::test]
async fn d39_hidden_physical_door_three_rounds_guards_discharge_failed_heal_and_parked_lapse() {
    let peer_a = start_node().await;
    let peer_id = peer_a.engine.node_id();
    let stage = "orders.__stg.door1";
    let stage_id = CollectionId::derive(DB, stage);
    let deadline = Hlc::new(now_ms() + 120_000, 0);

    peer_a.engine.create_collection(DB, "orders").unwrap();
    peer_a.engine.create_stage(DB, stage, MergePolicy::Document, deadline).unwrap();
    let stg_a = peer_a.engine.get_collection(DB, stage).unwrap();
    let c_orders = creation_entry(&peer_a.engine, DB, "orders");
    let c_stage = creation_entry(&peer_a.engine, DB, stage);
    peer_a.engine.insert(&stg_a, doc! { "_id": 1, "v": "door_doc" }).unwrap();
    let w_stage = full_oplog(&peer_a.engine)
        .into_iter()
        .find(|e| e.collection == stage_id && e.kind == OpKind::Insert)
        .unwrap();

    // Helper: make a holed member covered past `c_stage.stamp` without holding `stage` or any
    // record of it, while still behind `w_stage`.
    let make_holed_member = || async {
        let m = start_node().await;
        m.engine.apply_batch(std::slice::from_ref(&c_orders)).unwrap();
        m.engine.claim_witnessed_for_test(&c_stage.stamp);
        assert!(
            m.engine.get_collection(DB, stage).is_err()
                && !m.engine.has_record_of_physical(stage_id, c_stage.stamp).unwrap(),
            "premise: member has no record of stage"
        );
        m
    };

    // --- D39: 3 rounds to confirm, NO row & NO record after rounds 1 & 2, confirmed on round 3,
    // healed on round 4, with ZERO divergence checks run against peer_a!
    {
        let member = make_holed_member().await;
        let mut stalls = PeerStalls::new();

        // Round 1: stops at w_stage, plans scoped fetch. NO state-held row, NO pending record.
        let r1 =
            sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();
        assert_eq!(r1.unknown_collection, 1, "D39 round 1 stopped");
        assert!(r1.divergent.is_none(), "D39 premise: no divergence check ran on round 1");
        assert!(
            member.engine.pending_register_repair_records().unwrap().is_empty(),
            "D39: NO record after round 1"
        );
        assert_eq!(
            member.engine.state_held().unwrap().get(c_stage.stamp.origin()),
            Hlc::ZERO,
            "D39: NO state-held row after round 1"
        );

        // Round 2: runs scoped fetch, answers Physical, remembers. STILL no row & no record!
        let r2 =
            sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();
        assert_eq!(r2.unknown_collection, 0);
        assert!(
            member.engine.pending_register_repair_records().unwrap().is_empty(),
            "D39: NO record after round 2"
        );
        assert_eq!(
            member.engine.state_held().unwrap().get(c_stage.stamp.origin()),
            Hlc::ZERO,
            "D39: NO state-held row after round 2"
        );

        // Round 3: stops again at SAME entry -> confirms! State-held row + record written,
        // whole-database Register repair queued!
        let r3 =
            sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();
        assert_eq!(r3.unknown_collection, 1, "D39 round 3 stopped at same entry");
        assert!(r3.divergent.is_none(), "D39 premise: still no divergence check ran");
        assert_eq!(stalls.register_detector_counts().findings, 1, "D39: finding counted at door");
        assert_eq!(
            member.engine.pending_register_repair_records().unwrap().len(),
            1,
            "D39: durable record written at round 3"
        );
        assert!(
            member.engine.state_held().unwrap().get(c_stage.stamp.origin()) >= c_stage.stamp.hlc,
            "D39: state-held row written at round 3"
        );
        assert_eq!(
            stalls.repair_due(peer_id, false),
            Some((CollectionId(0), Repair::Register)),
            "D39: Register pull queued at round 3"
        );

        // Round 4: Register whole pull completes, stage & write are now held, record cleared!
        sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();
        assert!(
            member.engine.pending_register_repair_records().unwrap().is_empty(),
            "D39: record discharged by whole pull"
        );
        let m_stage = member.engine.get_collection(DB, stage).unwrap();
        assert_eq!(
            member.engine.count(&m_stage, WalkScope::Background).unwrap(),
            1,
            "D39: stage and its write are held on member"
        );
    }

    // --- D39d: door record with test hold on -> ordinary whole pull bringing stage row discharges
    // the record and no door pull follows!
    {
        let member = make_holed_member().await;
        let mut stalls = PeerStalls::new();
        stalls.whole_pull_gate_mut().set_hold_planned_pulls_for_test(true);
        for _ in 0..3 {
            sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();
        }
        assert_eq!(member.engine.pending_register_repair_records().unwrap().len(), 1);

        // Feed an ordinary whole pull from peer_a directly.
        let mut prog = SnapshotProgress::whole_database();
        while !prog.is_complete() {
            let page = peer_a.engine.snapshot_page(prog.after().cloned(), None).unwrap();
            member.engine.apply_snapshot_page(peer_id, &mut prog, &page).unwrap();
        }
        assert!(
            member.engine.pending_register_repair_records().unwrap().is_empty(),
            "D39d: ordinary whole pull carrying stage row discharged the door record"
        );
        stalls.whole_pull_gate_mut().set_hold_planned_pulls_for_test(false);
        stalls.plan_pending_register_repairs(&member.engine, None).unwrap();
        assert_eq!(stalls.repair_due(peer_id, false), None, "D39d: no door pull follows");
    }

    // --- D39e: peer's whole pages omit stage by BOTH routes -> 1 pull, repair_failed == 1,
    // record stays, cooled inside cooldown, re-planned after cooldown with NO new stop!
    {
        let member = make_holed_member().await;
        let mut stalls = PeerStalls::new();
        let t0 = Instant::now();
        stalls.set_hold_clock_for_test(Some(t0));
        stalls.set_register_repair_cooldown(Duration::from_secs(600));
        for _ in 0..3 {
            sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();
        }
        assert_eq!(member.engine.pending_register_repair_records().unwrap().len(), 1);

        test_hooks::set_omit_collection_from_whole_page(peer_id, Some(stage_id));
        sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();
        test_hooks::set_omit_collection_from_whole_page(peer_id, None);

        assert_eq!(stalls.register_detector_counts().repair_failed, 1, "D39e: failed heal counted");
        assert_eq!(
            member.engine.pending_register_repair_records().unwrap().len(),
            1,
            "D39e: record stays after failed heal"
        );
        assert_eq!(stalls.repair_due(peer_id, false), None, "D39e: cooled inside 600s cooldown");

        // Past cooldown: record is planned again with NO new stop needed!
        stalls.set_hold_clock_for_test(Some(t0 + Duration::from_secs(601)));
        stalls.plan_pending_register_repairs(&member.engine, None).unwrap();
        assert_eq!(
            stalls.repair_due(peer_id, false),
            Some((CollectionId(0), Repair::Register)),
            "D39e: re-planned from record after cooldown without needing a new stop"
        );
    }

    // --- D39c(e): two stops at DIFFERENT entries do NOT confirm!
    {
        let member = make_holed_member().await;
        let mut stalls = PeerStalls::new();
        let stop1 = kimmy_storage::sync::UnknownCollection {
            id: stage_id,
            name: None,
            stamp: w_stage.stamp,
            is_loss_record: false,
        };
        let stop2 = kimmy_storage::sync::UnknownCollection {
            id: stage_id,
            name: None,
            stamp: Stamp::new(
                w_stage.stamp.hlc.successor(),
                w_stage.stamp.node,
                w_stage.stamp.epoch,
            ),
            is_loss_record: false,
        };
        // Round 1 at stop1 -> plans fetch.
        assert!(stalls.plan_unknown_collection_fetch_for_stop(&member.engine, peer_id, &stop1));
        // Round 2 answers Physical.
        let answer = kimmy_storage::ScopedRegisterAnswer::Physical {
            created: c_stage.stamp,
            parked: false,
            recreation_logical: None,
        };
        stalls.note_register_scoped_answer(
            &member.engine,
            peer_id,
            peer_a.addr,
            stage_id,
            crate::transport::SnapshotOrigin::UnknownFetch,
            &answer,
        );
        // Round 3 at a DIFFERENT entry `stop2` -> must NOT confirm!
        let _ = stalls.plan_unknown_collection_fetch_for_stop(&member.engine, peer_id, &stop2);
        assert!(
            member.engine.pending_register_repair_records().unwrap().is_empty(),
            "D39c(e): stops at two different entries must NOT confirm"
        );
    }

    // --- D39g: parked answer at the door writes state-held row & NO record; inside cooldown no
    // scoped ask is sent; past cooldown from answer time, next stop plans a fresh scoped ask!
    {
        let member = make_holed_member().await;
        let mut stalls = PeerStalls::new();
        let t0 = Instant::now();
        stalls.set_hold_clock_for_test(Some(t0));
        stalls.set_register_repair_cooldown(Duration::from_secs(600));
        let stop = kimmy_storage::sync::UnknownCollection {
            id: stage_id,
            name: None,
            stamp: w_stage.stamp,
            is_loss_record: false,
        };
        // Round 1: plans scoped fetch.
        assert!(stalls.plan_unknown_collection_fetch_for_stop(&member.engine, peer_id, &stop));
        let _ = stalls.repair_due(peer_id, false);
        stalls.repair_finished(peer_id);
        // Round 2: peer answers Physical { parked: true } at t0.
        let parked_answer = kimmy_storage::ScopedRegisterAnswer::Physical {
            created: c_stage.stamp,
            parked: true,
            recreation_logical: None,
        };
        stalls.note_register_scoped_answer(
            &member.engine,
            peer_id,
            peer_a.addr,
            stage_id,
            crate::transport::SnapshotOrigin::UnknownFetch,
            &parked_answer,
        );
        // Round 3 at t0 + 10s: confirms parked -> state-held row written, NO record, NO scoped ask!
        stalls.set_hold_clock_for_test(Some(t0 + Duration::from_secs(10)));
        assert!(
            !stalls.plan_unknown_collection_fetch_for_stop(&member.engine, peer_id, &stop),
            "D39g: inside cooldown no scoped ask is sent"
        );
        assert!(
            member.engine.state_held().unwrap().get(c_stage.stamp.origin()) >= c_stage.stamp.hlc,
            "D39g: state-held row written for parked confirmation"
        );
        assert!(
            member.engine.pending_register_repair_records().unwrap().is_empty(),
            "D39g: NO repair record written for parked answer"
        );
        assert_eq!(stalls.repair_due(peer_id, false), None, "D39g: no pull planned");
        // Another stop still inside cooldown (t0 + 500s): still NO scoped ask, and findings stays 1!
        stalls.set_hold_clock_for_test(Some(t0 + Duration::from_secs(500)));
        assert!(
            !stalls.plan_unknown_collection_fetch_for_stop(&member.engine, peer_id, &stop),
            "D39g: still inside cooldown from answer time -> no scoped ask"
        );
        assert_eq!(
            stalls.register_detector_counts().findings,
            1,
            "D39g: repeat stop inside cooldown does not double-count finding"
        );
        // Past cooldown from answer time (t0 + 601s): parked answer lapses -> fresh scoped ask!
        stalls.set_hold_clock_for_test(Some(t0 + Duration::from_secs(601)));
        assert!(
            stalls.plan_unknown_collection_fetch_for_stop(&member.engine, peer_id, &stop),
            "D39g: past cooldown from answer time, parked answer lapses and asks again"
        );
    }

    // --- Door reset legs (a) passing round between stops resets the 3-round count; (b) stopping
    // at a different entry clears stale `door_remembered` so round 2 must re-answer first!
    {
        // Leg (a): round 1 stops, round 2 answers Physical, then a passing round with peer_a
        // (`mine` covers `theirs`, no stop) clears the door state -> next stop restarts at round 1!
        let member = make_holed_member().await;
        let mut stalls = PeerStalls::new();
        // Round 1 stops & plans scoped fetch.
        let r1 =
            sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();
        assert_eq!(r1.unknown_collection, 1);
        // Round 2 answers Physical and remembers.
        let r2 =
            sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();
        assert_eq!(r2.unknown_collection, 0);
        // Passing round: advance member's witnessed vector past `w_stage` (without applying
        // `stage`), so a settled round with `peer_a` gets past without stopping -> resets door!
        member.engine.claim_witnessed_for_test(&w_stage.stamp);
        let pass =
            sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();
        assert_eq!(pass.unknown_collection, 0, "premise: passing round did not stop");
        // Next stop at the same entry MUST restart at round 1 (plans a fresh scoped fetch and
        // does NOT confirm through the door)!
        let findings_before = stalls.register_detector_counts().findings;
        let stop = kimmy_storage::sync::UnknownCollection {
            id: stage_id,
            name: None,
            stamp: w_stage.stamp,
            is_loss_record: false,
        };
        assert!(
            stalls.plan_unknown_collection_fetch_for_stop(&member.engine, peer_id, &stop),
            "door reset leg (a): passing round reset the 3-round count back to round 1"
        );
        assert_eq!(
            stalls.register_detector_counts().findings,
            findings_before,
            "door reset leg (a): no door confirmation after passing round"
        );
    }
    {
        // Leg (b): stopping at a different entry clears stale `door_remembered` so a second stop
        // at that new entry WITHOUT a fresh round 2 answer cannot confirm immediately!
        let member = make_holed_member().await;
        let mut stalls = PeerStalls::new();
        let stop1 = kimmy_storage::sync::UnknownCollection {
            id: stage_id,
            name: None,
            stamp: w_stage.stamp,
            is_loss_record: false,
        };
        let stop2 = kimmy_storage::sync::UnknownCollection {
            id: stage_id,
            name: None,
            stamp: Stamp::new(
                w_stage.stamp.hlc.successor(),
                w_stage.stamp.node,
                w_stage.stamp.epoch,
            ),
            is_loss_record: false,
        };
        // Round 1 at stop1 + Round 2 answer Physical.
        assert!(stalls.plan_unknown_collection_fetch_for_stop(&member.engine, peer_id, &stop1));
        let _ = stalls.repair_due(peer_id, false);
        stalls.repair_finished(peer_id);
        let answer = kimmy_storage::ScopedRegisterAnswer::Physical {
            created: c_stage.stamp,
            parked: false,
            recreation_logical: None,
        };
        stalls.note_register_scoped_answer(
            &member.engine,
            peer_id,
            peer_a.addr,
            stage_id,
            crate::transport::SnapshotOrigin::UnknownFetch,
            &answer,
        );
        // Stop at a DIFFERENT entry `stop2` -> clears stale `door_remembered` and plans fetch.
        assert!(stalls.plan_unknown_collection_fetch_for_stop(&member.engine, peer_id, &stop2));
        let _ = stalls.repair_due(peer_id, false);
        stalls.repair_finished(peer_id);
        // A second stop at `stop2` BEFORE round 2 re-answers MUST still plan fetch (NOT confirm)!
        assert!(
            stalls.plan_unknown_collection_fetch_for_stop(&member.engine, peer_id, &stop2),
            "door reset leg (b): stale door_remembered was cleared so stop2 needs a fresh round 2"
        );
        assert!(
            member.engine.pending_register_repair_records().unwrap().is_empty(),
            "door reset leg (b): must not confirm without a fresh round 2 answer"
        );
    }
}

/// D39f + FA-2D + FA-5:
/// Confirmed existence finding on a covered missing stage -> scoped fetch answers `Physical` ->
/// writes state-held row + durable record BEFORE the whole pull -> whole pull heals stage!
/// Leg FA-5: whole pull omitting stage -> `register_repair_failed == 1` & cooled; AND stalled
/// (R-1 release) leg -> `register_repair_failed == 1` & cooled!
#[tokio::test]
async fn d39f_fa2d_fa5_existence_escalation_whole_pull_and_failed_or_stalled_heal() {
    let peer_a = start_node().await;
    let peer_id = peer_a.engine.node_id();
    let stage = "orders.__stg.fa2d";
    let stage_id = CollectionId::derive(DB, stage);
    let deadline = Hlc::new(now_ms() + 120_000, 0);

    peer_a.engine.create_collection(DB, "orders").unwrap();
    peer_a.engine.create_stage(DB, stage, MergePolicy::Document, deadline).unwrap();
    let c_orders = creation_entry(&peer_a.engine, DB, "orders");
    let c_stage = creation_entry(&peer_a.engine, DB, stage);

    let make_member = || async {
        let m = start_node().await;
        m.engine.apply_batch(std::slice::from_ref(&c_orders)).unwrap();
        m.engine.claim_witnessed_for_test(&c_stage.stamp);
        m
    };

    // FA-2D / D39f: happy path heals via ONE whole pull after scoped confirmation.
    {
        let member = make_member().await;
        let mut stalls = PeerStalls::new();
        assert!(stalls.plan_existence_repair(peer_id, stage_id));
        // Round 1: scoped snapshot answers Physical -> confirms state-held row + record + queues Register!
        sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();
        assert!(
            member.engine.state_held().unwrap().get(c_stage.stamp.origin()) >= c_stage.stamp.hlc,
            "D39f: state-held row written before whole pull"
        );
        assert_eq!(
            member.engine.pending_register_repair_records().unwrap().len(),
            1,
            "D39f: durable record written before whole pull"
        );
        assert_eq!(
            stalls.repair_due(peer_id, false),
            Some((CollectionId(0), Repair::Register)),
            "FA-2D: Register whole pull queued"
        );
        // Round 2: whole pull heals the stage and discharges the record!
        sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();
        assert!(member.engine.get_collection(DB, stage).is_ok(), "FA-2D: stage now held");
        assert!(member.engine.pending_register_repair_records().unwrap().is_empty());
        assert_eq!(stalls.register_detector_counts().repair_failed, 0);
    }

    // FA-5 leg 1 (completed whole pull omits stage) + leg 2 (stalled via R-1 release).
    {
        let member = make_member().await;
        let mut stalls = PeerStalls::new();
        let t0 = Instant::now();
        stalls.set_hold_clock_for_test(Some(t0));
        stalls.set_register_repair_cooldown(Duration::from_secs(600));
        assert!(stalls.plan_existence_repair(peer_id, stage_id));
        sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();

        test_hooks::set_omit_collection_from_whole_page(peer_id, Some(stage_id));
        sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();
        test_hooks::set_omit_collection_from_whole_page(peer_id, None);
        let members = Members::default();
        members.insert_for_test(peer_a.addr, peer_id);
        stalls.round_ended(peer_a.addr, Some(&members), &Ok(SyncOutcome::default()));
        assert_eq!(
            stalls.register_detector_counts().repair_failed,
            1,
            "FA-5 completion leg: failed heal counted"
        );
        assert_eq!(stalls.repair_due(peer_id, false), None, "FA-5: cooled inside cooldown");

        // Leg 2: after cooldown, pull starts and stalls past wait -> R-1 releases and counts failed!
        let t1 = t0 + Duration::from_secs(601);
        stalls.set_hold_clock_for_test(Some(t1));
        stalls.plan_pending_register_repairs(&member.engine, None).unwrap();
        assert!(stalls.claim_gate_for_planned_pull(peer_id, PlannedPullKind::Register));
        stalls.hold_a_pull_for_test(peer_id, None).test_mark_paged();
        stalls.set_hold_clock_for_test(Some(t1 + Duration::from_secs(10)));
        stalls.round_ended(
            peer_a.addr,
            Some(&members),
            &Err(crate::protocol::ProtocolError::Io(std::io::Error::new(
                std::io::ErrorKind::ConnectionRefused,
                "refused",
            ))),
        );
        stalls.set_hold_clock_for_test(Some(t1 + Duration::from_secs(200)));
        let released = stalls.check_r1_release(Duration::from_secs(120));
        assert!(released.is_some(), "FA-5 stalled leg: R-1 released stalled pull");
        assert_eq!(
            stalls.register_detector_counts().repair_failed,
            2,
            "FA-5 stalled leg: stalled Register pull also increments register_repair_failed"
        );
    }
}

/// D44 + FB-6:
/// - Confirmed count divergence on a held hidden physical past replay plans a whole-database pull
///   (`Repair::HiddenPhysicalWhole`, scope `None` through `WholePullGate`), persists
///   `count_repair_hidden_collection` on `SNAPSHOT_PROGRESS` so a tick check (`forget_dead_whole_cursors`)
///   between multi-round pages keeps the cursor alive, resumes, and completes!
/// - Leg: completed pull leaving count short counts `register_repair_failed == 1` and cools
///   `(peer, collection)` under R-2.
/// - FB-6: with another pull active in `WholePullGate`, hidden-physical count pull does not start
///   beside it.
#[tokio::test]
async fn d44_and_fb6_hidden_physical_count_whole_pull_multi_round_cooldown_and_gate() {
    let peer_a = start_node().await;
    let member = start_node().await;
    let peer_id = peer_a.engine.node_id();

    let stage = "orders.__stg.d44";
    let stage_id = CollectionId::derive(DB, stage);
    let deadline = Hlc::new(now_ms() + 120_000, 0);
    peer_a.engine.create_stage(DB, stage, MergePolicy::Document, deadline).unwrap();
    let c_stage = creation_entry(&peer_a.engine, DB, stage);
    member.engine.apply_batch(std::slice::from_ref(&c_stage)).unwrap();
    assert!(member.engine.is_held_hidden_physical(stage_id).unwrap());

    // Insert enough documents so the whole snapshot spans at least 2 pages!
    let stg_a = peer_a.engine.get_collection(DB, stage).unwrap();
    let docs: Vec<_> = (0..(kimmy_storage::SNAPSHOT_PAGE as i64 + 15))
        .map(|i| doc! { "_id": i, "v": "d44" })
        .collect();
    peer_a.engine.insert_many(&stg_a, docs).unwrap();
    std::thread::sleep(Duration::from_millis(5));
    let other = peer_a.engine.create_collection(DB, "later_d44").unwrap();
    peer_a.engine.insert(&other, doc! { "_id": 1 }).unwrap();
    collect_all_oplog(&peer_a.engine);

    let mut divergence = DivergenceTracker::new();
    let f = kimmy_storage::divergence::Findings {
        existence: BTreeSet::new(),
        count: Some((stage_id, true)),
    };
    divergence.observe(peer_id, f.clone());
    divergence.observe(peer_id, f);

    let mut stalls = PeerStalls::new();
    let planned = plan_count_repairs(
        &member.engine,
        &divergence,
        &mut stalls,
        peer_id,
        peer_a.addr,
        CatchingUp::default(),
    );
    assert_eq!(planned, 1, "D44: replay planned first");
    // The premise of a count finding: this member's position covers the peer's, so no pull brings what is missing.
    member.engine.absorb_witnessed(&peer_a.engine.witnessed_vector().unwrap()).unwrap();
    // Round 1: Replay hits BeyondHorizon -> escalates to HiddenPhysicalWhole (NOT scoped Snapshot!).
    sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();
    assert_eq!(
        stalls.repair_due(peer_id, false),
        Some((stage_id, Repair::HiddenPhysicalWhole)),
        "D44: escalated to whole-database pull through WholePullGate"
    );

    // FB-6: while another peer holds the gate active, HiddenPhysicalWhole does NOT start beside it!
    let other_peer = NodeId::from_bytes([88; 16]);
    let other_fact = RegisterFact {
        name_id: CollectionId::derive(DB, "other"),
        stamp: Stamp::new(Hlc::new(10, 0), other_peer, Epoch::ZERO),
        kind: RegisterFactKind::Binding,
    };
    stalls.whole_pull_gate_mut().enqueue(other_peer, PlannedPullKind::Register, [other_fact]);
    assert!(stalls.claim_gate_for_planned_pull(other_peer, PlannedPullKind::Register));
    assert_eq!(
        stalls.repair_due(peer_id, false),
        None,
        "FB-6: hidden-physical count pull waits while another pull holds the gate"
    );
    stalls.whole_pull_gate_mut().cancel(other_peer, PlannedPullKind::Register);
    assert_eq!(
        stalls.repair_due(peer_id, false),
        Some((stage_id, Repair::HiddenPhysicalWhole)),
        "FB-6: once gate is free, hidden-physical count pull can start"
    );

    // D44 multi-round premise: cap to 1 page in round 2, run `forget_dead_whole_cursors` between
    // rounds, verify cursor is KEPT by `count_repair_hidden_collection`, then resume & complete!
    let _cap = crate::loop_seam::Watch::of(member.engine.node_id(), Some(1));
    sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();
    drop(_cap);

    let stored_mid = member.engine.snapshot_progress_for(peer_id).unwrap().expect("cursor stored");
    assert!(
        !stored_mid.is_complete() && stored_mid.pages() == 1,
        "D44 premise: mid-pull after round 2"
    );
    assert_eq!(
        stored_mid.live_reasons().count_repair_hidden_collection,
        Some(stage_id),
        "D44: count_repair_hidden_collection persisted on cursor"
    );
    assert!(
        !stored_mid.live_reasons().by_refusal,
        "QE-4 guard: planned repair must NOT set by_refusal"
    );

    let forgotten = forget_dead_whole_cursors(&member.engine, &mut stalls, None, true);
    assert!(
        forgotten.is_empty(),
        "D44/FB-6: tick check keeps cursor alive while count_repair_hidden_collection stands"
    );

    // Round 3: resumes from page 1 and completes, bringing all missing documents!
    sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();
    assert!(
        member.engine.snapshot_progress_for(peer_id).unwrap().is_none(),
        "D44: completed pull cleared cursor"
    );
    assert_eq!(
        member
            .engine
            .count(&member.engine.get_collection(DB, stage).unwrap(), WalkScope::Background)
            .unwrap(),
        kimmy_storage::SNAPSHOT_PAGE as u64 + 15,
        "D44: all hidden-physical documents healed"
    );
    assert_eq!(stalls.register_detector_counts().repair_failed, 0);

    // D44 short-count leg: whole pull completes leaving count short -> repair_failed == 1 & cooled!
    let m_short = start_node().await;
    m_short.engine.apply_batch(std::slice::from_ref(&c_stage)).unwrap();
    let mut s_short = PeerStalls::new();
    let t0 = Instant::now();
    s_short.set_hold_clock_for_test(Some(t0));
    s_short.set_register_repair_cooldown(Duration::from_secs(600));
    s_short.plan_hidden_physical_count_whole_pull(&m_short.engine, peer_id, peer_a.addr, stage_id);
    test_hooks::set_omit_collection_from_whole_page(peer_id, Some(stage_id));
    sync_once_with(&m_short.engine, peer_a.addr, SECRET, None, &mut s_short).await.unwrap();
    test_hooks::set_omit_collection_from_whole_page(peer_id, None);
    assert_eq!(
        s_short.register_detector_counts().repair_failed,
        1,
        "D44 short leg: failed heal counted"
    );
    assert!(
        !s_short.plan_hidden_physical_count_whole_pull(
            &m_short.engine,
            peer_id,
            peer_a.addr,
            stage_id,
        ),
        "D44 short leg: (peer, collection) cooled inside 600s cooldown"
    );
}

/// D55: recreation physical IDs are omitted from the sender's `Divergence.collections` existence
/// list (while plain collections and stages stay listed), so a member lacking a recreation gets no
/// existence hole and heals via D's register facts.
#[tokio::test]
async fn d55_recreation_ids_omitted_from_existence_list_while_stage_and_plain_stay() {
    let sender = start_node().await;
    let member = start_node().await;

    let plain = sender.engine.create_collection(DB, "plain_d55").unwrap();
    sender.engine.create_collection(DB, "swapped_d55").unwrap();
    let stg = "swapped_d55.__stg.s1";
    let deadline = Hlc::new(now_ms() + 120_000, 0);
    let stg_meta = sender.engine.create_stage(DB, stg, MergePolicy::Document, deadline).unwrap();
    let c_stg = creation_entry(&sender.engine, DB, stg);
    let b_stg =
        make_bind_entry(&sender.engine, DB, "swapped_d55", stg, c_stg.stamp.hlc.wall_ms + 5);
    sender.engine.apply_batch(&[b_stg]).unwrap();
    sender.engine.drop_collection(DB, "swapped_d55").unwrap();
    let rec = sender.engine.create_collection(DB, "swapped_d55").unwrap();
    assert!(
        kimmy_core::is_recreation_name(&rec.name),
        "premise: recreating swapped name produced a recreation physical ({})",
        rec.name
    );

    // Send raw `AskDivergence` to `sender` and inspect `Divergence.collections`.
    let (mut stream, _) =
        crate::transport::dial(&member.engine, sender.addr, SECRET, None).await.unwrap();
    write_frame(
        &mut stream,
        &Message::AskDivergence { probe: None, digest: None, definitions: None, register: None },
    )
    .await
    .unwrap();
    let listed: BTreeSet<CollectionId> = match read_frame(&mut stream).await.unwrap() {
        Message::Divergence { collections, .. } => collections.into_iter().collect(),
        other => panic!("expected Divergence, got {other:?}"),
    };
    assert!(listed.contains(&plain.id), "plain collection stays in existence list");
    assert!(
        !listed.contains(&rec.id),
        "D55: recreation physical id MUST NOT appear in sender's existence list"
    );
    // A second unburied stage stays in existence list for route (a).
    let live_stage = "other_d55.__stg.live";
    let live_stg_meta =
        sender.engine.create_stage(DB, live_stage, MergePolicy::Document, deadline).unwrap();
    write_frame(
        &mut stream,
        &Message::AskDivergence { probe: None, digest: None, definitions: None, register: None },
    )
    .await
    .unwrap();
    let listed2: BTreeSet<CollectionId> = match read_frame(&mut stream).await.unwrap() {
        Message::Divergence { collections, .. } => collections.into_iter().collect(),
        other => panic!("expected Divergence, got {other:?}"),
    };
    assert!(listed2.contains(&live_stg_meta.id), "stage physical stays in existence list");
    assert!(!listed2.contains(&rec.id), "recreation stays absent");
    let _ = stg_meta;
}

/// QE-1, QE-2, QE-3, QE-4, QE-6, QE-7, QE-8, QE-9, and D41:
/// - QE-1/QE-2/QE-9: dead-cursor tick check forgets cursor once its own record IDs all discharge
///   (even if unrelated records still pend: QE-9), and keeps cursor while any own record pends (QE-2).
/// - QE-3/QE-4: wire `BeyondHorizon` persists `by_refusal = true` BEFORE page 1 (survives restart
///   before any page writes!), keeping cursor alive across another pull's completion (QE-3).
/// - QE-7 (all 3 legs) + QE-8: owing peer keeps cursor; `owing_set_loaded == false` keeps cursor
///   (leg 3); leaving owing set forgets cursor (QE-8).
/// - D41: `held_whole_pull_ages_secs` reports age from persisted `begin_ms` across pages and
///   restarts for both planned and ordinary pulls, and is empty when no pull is held.
#[tokio::test]
async fn qe1_to_qe9_dead_cursor_tick_check_and_d41_pull_age() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("kimmy.redb");
    let sender = start_node().await;
    let sender_id = sender.engine.node_id();
    let other_peer = NodeId::from_bytes([55; 16]);

    // Populate sender with enough docs for a 2-page snapshot.
    let coll = sender.engine.create_collection(DB, "big_qe").unwrap();
    let docs: Vec<_> = (0..(kimmy_storage::SNAPSHOT_PAGE as i64 + 10))
        .map(|i| doc! { "_id": i, "v": "qe" })
        .collect();
    sender.engine.insert_many(&coll, docs).unwrap();
    let page1 = sender.engine.snapshot_page(None, None).unwrap();

    // --- QE-4 (restart before page 1) + QE-3 (by_refusal keeps cursor alive) + D41 (ordinary pull):
    {
        let engine = Engine::open(&db_path).unwrap();
        assert!(
            held_whole_pull_ages_secs(&engine, now_ms()).unwrap().is_empty(),
            "D41: no held pull -> no age series"
        );

        // Ordinary wire refusal marks `by_refusal` BEFORE any page writes.
        engine.mark_snapshot_progress_by_refusal(sender_id).unwrap();
        drop(engine);

        // Restart before any page writes -> `by_refusal` and `begin_ms` survive!
        let reopened = Engine::open(&db_path).unwrap();
        let stored = reopened.snapshot_progress_for(sender_id).unwrap().expect("row survived");
        assert!(
            stored.live_reasons().by_refusal,
            "QE-4: by_refusal survived restart before page 1"
        );
        let original_begin = stored.begin_ms().expect("begin_ms persisted");

        // Now apply page 1 while preserving `live_reasons` & `begin_ms`.
        let mut stalls = PeerStalls::new();
        stalls.sync_whole_progress_metadata_from_store(&reopened, sender_id);
        let mut progress = stored;
        reopened.apply_snapshot_page(sender_id, &mut progress, &page1).unwrap();
        assert_eq!(progress.pages(), 1);
        assert_eq!(
            progress.begin_ms(),
            Some(original_begin),
            "D41: begin_ms unchanged across pages"
        );

        // D41: ordinary pull has an age series growing strictly from `original_begin`!
        let ages1 = held_whole_pull_ages_secs(&reopened, original_begin + 15_000).unwrap();
        assert_eq!(ages1.get(&sender_id).copied(), Some(15.0), "D41: age from begin_ms (15s)");
        let ages2 = held_whole_pull_ages_secs(&reopened, original_begin + 45_000).unwrap();
        assert_eq!(
            ages2.get(&sender_id).copied(),
            Some(45.0),
            "D41: age grows from begin_ms (45s)"
        );

        // QE-3: dead-cursor check keeps `by_refusal` cursor alive!
        let forgotten = forget_dead_whole_cursors(&reopened, &mut stalls, None, true);
        assert!(forgotten.is_empty(), "QE-3: by_refusal keeps cursor alive");
        assert!(reopened.snapshot_progress_for(sender_id).unwrap().is_some());
        reopened.forget_snapshot_progress(sender_id, None).unwrap();
    }

    // --- QE-1 + QE-2 + QE-9: real discharge via completed whole pulls!
    {
        let dir2 = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir2.path().join("kimmy.redb")).unwrap();
        let holder_a = start_node().await;
        let holder_b = start_node().await;
        let (f_a, _) = setup_lost_binding(&holder_a.engine, &engine, "qe_a");
        let (f_b, _) = setup_lost_binding(&holder_b.engine, &engine, "qe_b");
        let f_other = RegisterFact {
            name_id: CollectionId::derive(DB, "unrelated_qe"),
            stamp: Stamp::new(Hlc::new(30, 0), other_peer, Epoch::ZERO),
            kind: RegisterFactKind::Binding,
        };
        let r_a = engine
            .confirm_register_finding_with_bound(sender_id, &[f_a], &[f_a], 1)
            .unwrap()
            .created_record_ids[0];
        let r_b = engine
            .confirm_register_finding_with_bound(sender_id, &[f_b], &[f_b], 1)
            .unwrap()
            .created_record_ids[0];
        let _r_other = engine
            .confirm_register_finding_with_bound(other_peer, &[f_other], &[f_other], 1)
            .unwrap()
            .created_record_ids[0];

        let mut progress = SnapshotProgress::whole_database();
        progress.set_begin_ms(1_000);
        progress.live_reasons_mut().register_record_ids = vec![r_a, r_b];
        engine.apply_snapshot_page(sender_id, &mut progress, &page1).unwrap();
        assert!(!progress.is_complete() && progress.pages() == 1, "premise: mid-pull stored");

        let mut stalls = PeerStalls::new();
        stalls.resume_snapshots(engine.snapshots_to_resume().unwrap());
        // Both r_a and r_b pending -> cursor stays.
        assert!(forget_dead_whole_cursors(&engine, &mut stalls, None, true).is_empty());

        // QE-2: complete a whole pull from `holder_a` bringing `f_a` -> discharges `r_a` in its
        // grant transaction, while `r_b` still pends -> `sender_id`'s cursor MUST STAY!
        let mut pa = SnapshotProgress::whole_database();
        while !pa.is_complete() {
            let page = holder_a.engine.snapshot_page(pa.after().cloned(), None).unwrap();
            engine.apply_snapshot_page(holder_a.engine.node_id(), &mut pa, &page).unwrap();
        }
        assert!(
            engine.pending_register_repair_record(r_a).unwrap().is_none(),
            "premise: r_a discharged"
        );
        assert!(
            engine.pending_register_repair_record(r_b).unwrap().is_some(),
            "premise: r_b still pending"
        );
        assert!(
            forget_dead_whole_cursors(&engine, &mut stalls, None, true).is_empty(),
            "QE-2: cursor stays while one of its own records still pends"
        );

        // QE-1 & QE-9: complete a whole pull from `holder_b` bringing `f_b` -> discharges `r_b`!
        // `_r_other` STILL pends globally, yet `sender_id`'s cursor has NO pending records left
        // -> cursor IS FORGOTTEN (stored row + in-memory)!
        let mut pb = SnapshotProgress::whole_database();
        while !pb.is_complete() {
            let page = holder_b.engine.snapshot_page(pb.after().cloned(), None).unwrap();
            engine.apply_snapshot_page(holder_b.engine.node_id(), &mut pb, &page).unwrap();
        }
        assert!(
            engine.pending_register_repair_record(r_b).unwrap().is_none(),
            "premise: r_b discharged"
        );
        assert!(
            !engine.pending_register_repair_records().unwrap().is_empty(),
            "QE-9 premise: an unrelated record still pends globally"
        );
        let forgotten = forget_dead_whole_cursors(&engine, &mut stalls, None, true);
        assert_eq!(forgotten, vec![sender_id], "QE-1/QE-9: dead cursor forgotten");
        assert!(
            engine.snapshot_progress_for(sender_id).unwrap().is_none(),
            "QE-1/QE-6: stored cursor row cleared"
        );
        assert!(!stalls.pulls_held_for_test().contains(&sender_id), "QE-1: in-memory pull cleared");
    }

    // --- QE-7 (all 3 legs) + QE-8: owing peer keeps cursor; unloaded owing set keeps cursor!
    {
        let dir3 = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir3.path().join("kimmy.redb")).unwrap();
        let mut progress = SnapshotProgress::whole_database();
        progress.set_begin_ms(2_000);
        engine.apply_snapshot_page(sender_id, &mut progress, &page1).unwrap();
        let mut stalls = PeerStalls::new();

        // QE-7 leg 3: `owing_set_loaded == false` (before `arm_replay`) keeps cursor even when
        // `owing_peers` is None!
        assert!(
            forget_dead_whole_cursors(&engine, &mut stalls, None, false).is_empty(),
            "QE-7 leg 3: check before owing set loaded MUST NOT forget cursor"
        );
        assert!(engine.snapshot_progress_for(sender_id).unwrap().is_some());

        // QE-7: `CatchUp` with an unloaded floor file on disk returns `replay_owing_peers() == None`!
        let cu_dir = tempfile::tempdir().unwrap();
        let cu1 = CatchUp::open(cu_dir.path(), Duration::from_secs(60));
        cu1.arm_replay(Hlc::new(50, 0), None).unwrap();
        drop(cu1);
        let cu2 = CatchUp::open(cu_dir.path(), Duration::from_secs(60));
        assert!(
            cu2.replay_owing_peers().is_none(),
            "QE-7 leg 3: CatchUp with unloaded replay floor file returns None before arm_replay"
        );

        // QE-7 leg 1: peer in owing set keeps cursor alive.
        let owing = BTreeSet::from([sender_id]);
        assert!(
            forget_dead_whole_cursors(&engine, &mut stalls, Some(&owing), true).is_empty(),
            "QE-7: owing peer keeps cursor"
        );

        // QE-8: peer leaves owing set (empty) with no other live reason -> cursor forgotten!
        let empty = BTreeSet::new();
        let forgotten = forget_dead_whole_cursors(&engine, &mut stalls, Some(&empty), true);
        assert_eq!(forgotten, vec![sender_id], "QE-8: cursor forgotten once peer stops owing");
        assert!(engine.snapshot_progress_for(sender_id).unwrap().is_none());
    }
}

/// D1b + D22b: when the peer holds the missing register fact PARKED in `REGISTER_INFO`, two
/// settled contacts confirm the finding (`register_findings == 1`) and write the state-held row,
/// while creating NO pending repair record, planning NO pull, and keeping `repair_failed == 0`.
#[tokio::test]
async fn d1b_d22b_parked_fact_on_peer_writes_state_held_row_only_without_record() {
    let sender = start_node().await;
    let member = start_node().await;

    let logical = "orders_d1b";
    let stage = "orders_d1b.__stg.s1";
    let deadline = Hlc::new(now_ms() + 120_000, 0);
    sender.engine.create_collection(DB, logical).unwrap();
    let c_orders = creation_entry(&sender.engine, DB, logical);
    member.engine.apply_batch(&[c_orders]).unwrap();
    sender.engine.create_stage(DB, stage, MergePolicy::Document, deadline).unwrap();
    let c_stage = creation_entry(&sender.engine, DB, stage);
    member.engine.apply_batch(std::slice::from_ref(&c_stage)).unwrap();

    // Advance sender's clock past `c_stage.stamp.hlc + 1`, then apply a bind stamped BELOW
    // sender's witnessed vector so `sender` holds it PARKED in `REGISTER_INFO`!
    std::thread::sleep(Duration::from_millis(20));
    let marker = sender.engine.create_collection(DB, "marker_d1b").unwrap();
    sender.engine.insert(&marker, doc! { "_id": 1 }).unwrap();
    let c_marker = creation_entry(&sender.engine, DB, "marker_d1b");
    let w_marker = full_oplog(&sender.engine)
        .into_iter()
        .find(|e| e.collection == marker.id && e.kind == OpKind::Insert)
        .unwrap();
    member.engine.apply_batch(&[c_marker, w_marker]).unwrap();

    let parked_bind =
        make_bind_entry(&sender.engine, DB, logical, stage, c_stage.stamp.hlc.wall_ms + 2);
    sender.engine.apply_batch(std::slice::from_ref(&parked_bind)).unwrap();

    let fact = RegisterFact {
        name_id: CollectionId::derive(DB, logical),
        stamp: parked_bind.stamp,
        kind: RegisterFactKind::Binding,
    };
    assert_eq!(
        sender.engine.register_detector_answer_facts(&[fact]).unwrap(),
        vec![RegisterFactAnswer::RecordedParked],
        "premise: sender holds the bind fact PARKED in REGISTER_INFO"
    );

    let mut stalls = PeerStalls::new();
    let sender_id = sender.engine.node_id();
    sync_once_with(&member.engine, sender.addr, SECRET, None, &mut stalls).await.unwrap();
    assert_eq!(stalls.register_detector_counts().findings, 0, "1st sighting does not confirm");

    sync_once_with(&member.engine, sender.addr, SECRET, None, &mut stalls).await.unwrap();
    assert_eq!(stalls.register_detector_counts().findings, 1, "D1b/D22b: confirmed on 2nd contact");
    assert!(
        member.engine.state_held().unwrap().get(fact.stamp.origin()) >= fact.stamp.hlc,
        "D22b: state-held row written even for parked-only fact"
    );
    assert!(
        member.engine.pending_register_repair_records().unwrap().is_empty(),
        "D1b/D22b: NO pending repair record created for parked fact on peer"
    );
    assert_eq!(
        stalls.repair_due(sender_id, false),
        None,
        "D1b: no pull planned against parked holder"
    );
    assert_eq!(stalls.register_detector_counts().repair_failed, 0);
}

/// D39b(b) + D39c(g):
/// - D39b(b): stopping at a write into a lost recreation physical learns `recreation_logical` from
///   `ScopedRegisterAnswer::Physical`, confirms a `RegisterFactKind::Recreation` fact keyed by the
///   logical name id on round 3, and discharges it cleanly on the round-4 whole-database pull.
/// - D39c(g): a stop on a loss record (`is_loss_record: true`) above a bare lower tombstone with
///   no `COLLECTION_BASE_OPTIONS` row is NOT exempted by the tombstone and confirms at the door,
///   whereas an ordinary document write (`is_loss_record: false`) against the same bare tombstone
///   IS exempted.
#[tokio::test]
async fn d39b_recreation_door_and_d39c_g_loss_record_stop() {
    // --- Leg 1 (D39b(b)): door stop on write into lost recreation constructs Recreation fact.
    {
        let peer_a = start_node().await;
        let logical = "orders_d39b";
        let stage = "orders_d39b.__stg.s1";
        let orders_id = CollectionId::derive(DB, logical);
        let deadline = Hlc::new(now_ms() + 120_000, 0);

        peer_a.engine.create_collection(DB, logical).unwrap();
        let c_orders = creation_entry(&peer_a.engine, DB, logical);
        peer_a.engine.create_stage(DB, stage, MergePolicy::Document, deadline).unwrap();
        let c_stage = creation_entry(&peer_a.engine, DB, stage);
        let bind_wall = peer_a
            .engine
            .witnessed_vector()
            .unwrap()
            .get(c_stage.stamp.origin())
            .wall_ms
            .max(now_ms())
            + 10;
        let bind = make_bind_entry(&peer_a.engine, DB, logical, stage, bind_wall);
        apply_window(&peer_a.engine, std::slice::from_ref(&bind));
        peer_a.engine.drop_collection(DB, logical).unwrap();
        let d_orders = drop_entry(&peer_a.engine, orders_id);
        let rec = peer_a.engine.create_collection(DB, logical).unwrap();
        assert!(
            kimmy_core::is_recreation_name(&rec.name),
            "premise: recreate after swapped drop creates a recreation physical"
        );
        let c_rec = creation_entry(&peer_a.engine, DB, &rec.name);
        std::thread::sleep(Duration::from_millis(5));
        peer_a.engine.insert(&rec, doc! { "_id": "r1", "v": 42 }).unwrap();

        // Holed member holds pre-recreation state and has witnessed past `c_rec.stamp` (without
        // holding `rec`'s creation or recreation register row), behind the doc insert into `rec`.
        let member = start_node().await;
        member.engine.apply_batch(&[c_orders, c_stage, bind, d_orders]).unwrap();
        member.engine.claim_witnessed_for_test(&c_rec.stamp);
        assert!(
            !member.engine.has_record_of_physical_for_stop(rec.id, c_rec.stamp, false).unwrap(),
            "premise: holed member holds no record of recreation physical"
        );

        let mut stalls = PeerStalls::new();
        let peer_id = peer_a.engine.node_id();
        // Round 1: stops at doc write into unknown recreation physical -> plans scoped fetch.
        let r1 =
            sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();
        assert_eq!(r1.unknown_collection, 1, "D39b(b) round 1 stopped at recreation write");
        assert!(member.engine.pending_register_repair_records().unwrap().is_empty());

        // Round 2: scoped fetch returns Physical { recreation_logical: Some(orders_id), .. }.
        let r2 =
            sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();
        assert_eq!(r2.unknown_collection, 0);
        assert!(member.engine.pending_register_repair_records().unwrap().is_empty());

        // Round 3: stops again at same entry -> confirms with RegisterFactKind::Recreation keyed
        // by the logical collection id (`orders_id`), NOT StageCreation keyed by `rec.id`!
        let r3 =
            sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();
        assert_eq!(r3.unknown_collection, 1, "D39b(b) round 3 stopped at same entry");
        let pending = member.engine.pending_register_repair_records().unwrap();
        assert_eq!(pending.len(), 1, "D39b(b): durable repair record written at round 3");
        assert_eq!(
            pending[0].facts,
            vec![RegisterFact {
                name_id: orders_id,
                stamp: c_rec.stamp,
                kind: RegisterFactKind::Recreation,
            }],
            "D39b(b): door record names RegisterFactKind::Recreation under logical name_id"
        );
        assert_eq!(
            stalls.repair_due(peer_id, false),
            Some((CollectionId(0), Repair::Register)),
            "D39b(b): Register pull queued at round 3"
        );

        // Round 4: whole-database Register pull discharges the Recreation record & serves the doc!
        sync_once_with(&member.engine, peer_a.addr, SECRET, None, &mut stalls).await.unwrap();
        assert!(
            member.engine.pending_register_repair_records().unwrap().is_empty(),
            "D39b(b): Recreation record discharged by whole pull"
        );
        assert_eq!(stalls.register_detector_counts().repair_failed, 0);
        let resolved = member.engine.resolve(DB, logical).unwrap();
        assert_eq!(resolved.meta.id, rec.id, "D39b(b): logical name resolves to the recreation");
        assert_eq!(
            member.engine.count(&resolved.meta, WalkScope::Background).unwrap(),
            1,
            "D39b(b): recreation document is present on member"
        );
    }

    // --- Leg 2 (D39c(g)): loss record above a bare lower tombstone (no COLLECTION_BASE_OPTIONS)
    // is NOT exempted, while an ordinary document write IS exempted.
    {
        let origin = start_node().await;
        let stage = "orders_d39cg.__stg.loss1";
        let stage_id = CollectionId::derive(DB, stage);
        let deadline = Hlc::new(now_ms() + 120_000, 0);
        origin.engine.create_stage(DB, stage, MergePolicy::Document, deadline).unwrap();
        let c_stage = creation_entry(&origin.engine, DB, stage);
        let d_stage = OplogEntry {
            stamp: Stamp::new(
                Hlc::new(c_stage.stamp.hlc.wall_ms + 5, 0),
                origin.engine.node_id(),
                origin.engine.epoch(),
            ),
            kind: OpKind::DropCollection,
            collection: stage_id,
            doc_id: None,
            body: Some(bson::serialize_to_vec(&kimmy_core::CollectionRef::new(DB, stage)).unwrap()),
            meta: None,
        };
        let peer_id = origin.engine.node_id();
        let stop_stamp =
            Stamp::new(d_stage.stamp.hlc.successor(), d_stage.stamp.node, d_stage.stamp.epoch);

        let make_bare_tombstone_member = || async {
            let m = start_node().await;
            // Apply ONLY the drop entry so `m` holds a bare lower tombstone in `DROP_FACTS` with
            // NO `COLLECTION_BASE_OPTIONS` row and NO `REGISTER_STAGES` row!
            m.engine.apply_batch(std::slice::from_ref(&d_stage)).unwrap();
            m.engine.claim_witnessed_for_test(&c_stage.stamp);
            assert!(
                m.engine.has_record_of_physical_for_stop(stage_id, c_stage.stamp, false).unwrap(),
                "D39c(g) premise: bare tombstone exempts non-loss-record stops"
            );
            assert!(
                !m.engine.has_record_of_physical_for_stop(stage_id, c_stage.stamp, true).unwrap(),
                "D39c(g) premise: bare tombstone does NOT exempt loss-record stops"
            );
            m
        };

        // Control: `is_loss_record: false` -> exempted by bare tombstone, does NOT confirm!
        {
            let member = make_bare_tombstone_member().await;
            let mut stalls = PeerStalls::new();
            let stop = kimmy_storage::sync::UnknownCollection {
                id: stage_id,
                name: None,
                stamp: stop_stamp,
                is_loss_record: false,
            };
            assert!(stalls.plan_unknown_collection_fetch_for_stop(&member.engine, peer_id, &stop));
            let _ = stalls.repair_due(peer_id, false);
            stalls.repair_finished(peer_id);
            let answer = kimmy_storage::ScopedRegisterAnswer::Physical {
                created: c_stage.stamp,
                parked: false,
                recreation_logical: None,
            };
            stalls.note_register_scoped_answer(
                &member.engine,
                peer_id,
                origin.addr,
                stage_id,
                crate::transport::SnapshotOrigin::UnknownFetch,
                &answer,
            );
            let _ = stalls.plan_unknown_collection_fetch_for_stop(&member.engine, peer_id, &stop);
            assert_eq!(
                stalls.register_detector_counts().findings,
                0,
                "D39c(g) control: non-loss-record stop is exempted by bare tombstone"
            );
            assert!(member.engine.pending_register_repair_records().unwrap().is_empty());
        }

        // Active: `is_loss_record: true` -> NOT exempted by bare tombstone, confirms & queues!
        {
            let member = make_bare_tombstone_member().await;
            let mut stalls = PeerStalls::new();
            let stop = kimmy_storage::sync::UnknownCollection {
                id: stage_id,
                name: None,
                stamp: stop_stamp,
                is_loss_record: true,
            };
            assert!(stalls.plan_unknown_collection_fetch_for_stop(&member.engine, peer_id, &stop));
            let _ = stalls.repair_due(peer_id, false);
            stalls.repair_finished(peer_id);
            let answer = kimmy_storage::ScopedRegisterAnswer::Physical {
                created: c_stage.stamp,
                parked: false,
                recreation_logical: None,
            };
            stalls.note_register_scoped_answer(
                &member.engine,
                peer_id,
                origin.addr,
                stage_id,
                crate::transport::SnapshotOrigin::UnknownFetch,
                &answer,
            );
            assert!(
                !stalls.plan_unknown_collection_fetch_for_stop(&member.engine, peer_id, &stop),
                "D39c(g): round 3 confirms instead of planning another scoped fetch"
            );
            assert_eq!(
                stalls.register_detector_counts().findings,
                1,
                "D39c(g): loss-record stop above bare tombstone confirms finding"
            );
            let pending = member.engine.pending_register_repair_records().unwrap();
            assert_eq!(pending.len(), 1, "D39c(g): repair record written for loss-record stop");
            assert_eq!(
                pending[0].facts,
                vec![RegisterFact {
                    name_id: stage_id,
                    stamp: c_stage.stamp,
                    kind: RegisterFactKind::StageCreation,
                }]
            );
            assert_eq!(
                stalls.repair_due(peer_id, false),
                Some((CollectionId(0), Repair::Register)),
                "D39c(g): Register pull queued for loss-record stop"
            );
        }
    }
}

/// D16 (cluster wire end-to-end):
/// - Healthy equal-cut contact via `sync_once_with` increments `state_compared > 0` and leaves
///   `state_differs == 0` with zero repairs planned.
/// - Contact when asker is ahead of cut (`witnessed_equals_cut == false`) leaves `state_compared`
///   unchanged (`NotAtCut`).
/// - Differing applied state at exact cut over the wire (`AskDivergence` -> `Divergence`) returns
///   `RegisterStateReply::Compared { compared > 0, differs: [DB] }`, increments `state_compared`,
///   and `state_differs` once the next comparison confirms it, and is strictly observe-only (zero findings, zero pending records, zero
///   repairs planned).
#[tokio::test]
async fn d16_cluster_wire_state_hash_observe_only_counts_and_plans_nothing() {
    let sender = start_node().await;
    let member = start_node().await;
    let sender_id = sender.engine.node_id();

    let orders = sender.engine.create_collection(DB, "d16_orders").unwrap();
    sender.engine.insert(&orders, doc! { "_id": 1 }).unwrap();

    let mut stalls = PeerStalls::new();
    // Round 1 brings `member` level with `sender` (`witnessed == cut`) and runs divergence check.
    let o1 = sync_once_with(&member.engine, sender.addr, SECRET, None, &mut stalls).await.unwrap();
    assert!(o1.exhausted, "D16 premise: member caught up to tail");
    let c1 = stalls.register_detector_counts();
    assert!(
        c1.state_compared >= 1,
        "D16: healthy equal-cut wire contact must increment state_compared (got {c1:?})"
    );
    assert_eq!(c1.state_differs, 0, "D16: healthy equal-cut contact must have 0 state_differs");
    assert_eq!(c1.findings, 0);
    assert!(member.engine.pending_register_repair_records().unwrap().is_empty());
    assert_eq!(stalls.repair_due(sender_id, false), None);

    // Differing applied state at exact cut over TCP wire -> observe-only: counts state_differs,
    // plans NOTHING!
    let peer_vv = sender.engine.witnessed_vector().unwrap();
    let (detector_ask, mut wire_ask) =
        stalls.prepare_register_ask(&member.engine, sender_id, &peer_vv).unwrap();
    assert!(wire_ask.witnessed_equals_cut, "D16 premise: both at exact cut");
    let mut bad_state = wire_ask.state_by_db.clone().expect("state_by_db populated at cut");
    bad_state.insert(
        DB.to_string(),
        kimmy_storage::register_detector::RegisterStateDbHash::Hash([0xEE; 16]),
    );
    wire_ask.state_by_db = Some(bad_state);

    let (mut stream, _) =
        crate::transport::dial(&member.engine, sender.addr, SECRET, None).await.unwrap();
    write_frame(
        &mut stream,
        &Message::AskDivergence {
            probe: None,
            digest: None,
            definitions: None,
            register: Some(wire_ask.clone()),
        },
    )
    .await
    .unwrap();
    let reg_reply = match read_frame(&mut stream).await.unwrap() {
        Message::Divergence { register: Some(r), .. } => r,
        other => panic!("expected Divergence with register reply, got {other:?}"),
    };
    assert!(
        matches!(
            &reg_reply.state_reply,
            Some(kimmy_storage::register_detector::RegisterStateReply::Compared(cmp))
                if cmp.compared >= 1 && cmp.differs == vec![DB.to_string()]
        ),
        "D16: wire responder must report differing state hash at exact cut, got {:?}",
        reg_reply.state_reply
    );

    let facts_reply = kimmy_storage::register_detector::RegisterDetectorReply {
        uncollected_differing: BTreeMap::new(),
        drops: kimmy_storage::register_detector::DropCompareReply::Compared {
            differing: BTreeMap::new(),
        },
        fact_answers: Vec::new(),
    };
    stalls.process_register_reply(
        &member.engine,
        sender_id,
        &peer_vv,
        &detector_ask,
        &facts_reply,
        reg_reply.state_reply.as_ref(),
        &wire_ask.asked_facts,
    );
    let first = stalls.register_detector_counts();
    assert_eq!(first.state_differs, 0, "D16: a first difference is only a suspect");
    // The next comparison with this peer still differs: confirmed and counted.
    stalls.process_register_reply(
        &member.engine,
        sender_id,
        &peer_vv,
        &detector_ask,
        &facts_reply,
        reg_reply.state_reply.as_ref(),
        &wire_ask.asked_facts,
    );
    let c2 = stalls.register_detector_counts();
    assert!(c2.state_compared > c1.state_compared, "D16: state_compared incremented");
    assert_eq!(c2.state_differs, 1, "D16: state_differs incremented for differing DB");
    assert_eq!(c2.findings, 0, "D16: observe-only state diff must not confirm a finding");
    assert!(
        member.engine.pending_register_repair_records().unwrap().is_empty(),
        "D16: observe-only state diff must not write any pending repair record"
    );
    assert_eq!(
        stalls.repair_due(sender_id, false),
        None,
        "D16: observe-only state diff must plan no repair"
    );

    // Asker ahead of cut -> `state_compared` must NOT increment.
    let _local_only = member.engine.create_collection(DB, "local_ahead_d16").unwrap();
    let o_ahead =
        sync_once_with(&member.engine, sender.addr, SECRET, None, &mut stalls).await.unwrap();
    assert!(o_ahead.exhausted);
    let c3 = stalls.register_detector_counts();
    assert_eq!(
        c3.state_compared, c2.state_compared,
        "D16: asker ahead of cut must not compare state hashes"
    );
    assert_eq!(c3.state_differs, c2.state_differs);
}

// The state check's count: a difference at an equal cut counts only when the next comparison with
// the same peer confirms it, and no comparison runs on a member between the commits of an apply.

fn state_ask(
    engine: &Engine,
    state: &[(&str, kimmy_storage::register_detector::RegisterStateDbHash)],
) -> kimmy_storage::register_detector::RegisterDetectorAsk {
    let mut ask = engine
        .register_detector_ask(&engine.witnessed_vector().unwrap(), None, &PassedMarks::default())
        .unwrap();
    ask.state_by_db = Some(state.iter().map(|(db, hash)| (db.to_string(), *hash)).collect());
    ask
}

fn state_compared(dbs: &[&str]) -> Option<kimmy_storage::register_detector::RegisterStateReply> {
    state_compared_skipping(dbs, 0)
}

/// A comparison that names `dbs` differing and skipped `skipped` databases for an owed sweep.
fn state_compared_skipping(
    dbs: &[&str],
    skipped: u64,
) -> Option<kimmy_storage::register_detector::RegisterStateReply> {
    Some(kimmy_storage::register_detector::RegisterStateReply::Compared(
        kimmy_storage::register_detector::RegisterStateComparison {
            compared: 1,
            skipped_owed_sweep: skipped,
            differs: dbs.iter().map(|db| db.to_string()).collect(),
        },
    ))
}

/// Fold one state reply from `peer` into `state`, as a settled contact does.
fn fold_state(
    state: &mut crate::register_repair::RegisterDivergenceState,
    engine: &Engine,
    peer: NodeId,
    ask: &kimmy_storage::register_detector::RegisterDetectorAsk,
    reply: Option<kimmy_storage::register_detector::RegisterStateReply>,
    live: Option<&BTreeSet<NodeId>>,
) {
    fold_state_at(state, engine, peer, ask, reply, live, Instant::now());
}

/// [`fold_state`] at `now`.
fn fold_state_at(
    state: &mut crate::register_repair::RegisterDivergenceState,
    engine: &Engine,
    peer: NodeId,
    ask: &kimmy_storage::register_detector::RegisterDetectorAsk,
    reply: Option<kimmy_storage::register_detector::RegisterStateReply>,
    live: Option<&BTreeSet<NodeId>>,
    now: Instant,
) {
    let mut gate = crate::whole_pull_gate::WholePullGate::new(Duration::from_secs(600));
    let facts = kimmy_storage::register_detector::RegisterDetectorReply {
        uncollected_differing: BTreeMap::new(),
        drops: kimmy_storage::register_detector::DropCompareReply::Compared {
            differing: BTreeMap::new(),
        },
        fact_answers: Vec::new(),
    };
    state
        .process_reply(
            engine,
            &mut gate,
            peer,
            &engine.version_vector().unwrap(),
            ask,
            &facts,
            reply.as_ref(),
            &[],
            &PassedMarks::default(),
            live,
            now,
        )
        .unwrap();
}

fn peer_id(n: u8) -> NodeId {
    NodeId::from_bytes([n; 16])
}

const HASHED: kimmy_storage::register_detector::RegisterStateDbHash =
    kimmy_storage::register_detector::RegisterStateDbHash::Hash([7; 16]);

#[test]
fn state_difference_is_counted_only_when_the_next_comparison_with_the_peer_confirms_it() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    let mut state = crate::register_repair::RegisterDivergenceState::default();
    let peer = peer_id(1);
    let ask = state_ask(&engine, &[("a", HASHED), ("b", HASHED)]);

    fold_state(&mut state, &engine, peer, &ask, state_compared(&["a"]), None);
    assert_eq!(state.counts().state_differs, 0, "a first difference is a suspect");
    assert_eq!(state.counts().state_compared, 1);
    fold_state(&mut state, &engine, peer, &ask, state_compared(&["a"]), None);
    assert_eq!(state.counts().state_differs, 1, "the next comparison confirms it");
    fold_state(&mut state, &engine, peer, &ask, state_compared(&["a"]), None);
    assert_eq!(state.counts().state_differs, 2, "a lasting difference counts at each comparison");

    // An equal comparison clears the suspect: a difference after it starts again.
    fold_state(&mut state, &engine, peer, &ask, state_compared(&[]), None);
    fold_state(&mut state, &engine, peer, &ask, state_compared(&["a"]), None);
    assert_eq!(state.counts().state_differs, 2, "cleared by the equal comparison");
    // One database's suspect is not another's.
    fold_state(&mut state, &engine, peer, &ask, state_compared(&["b"]), None);
    assert_eq!(state.counts().state_differs, 2, "b is a first difference");
    assert_eq!(
        state.state_suspects_for_test().get(&peer),
        Some(&BTreeSet::from(["b".to_string()])),
        "a, compared equal here, is cleared"
    );
}

#[test]
fn a_comparison_that_did_not_run_or_skipped_the_database_leaves_its_suspect() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    let mut state = crate::register_repair::RegisterDivergenceState::default();
    let peer = peer_id(1);
    let hashed = state_ask(&engine, &[("a", HASHED)]);
    let owed = state_ask(
        &engine,
        &[("a", kimmy_storage::register_detector::RegisterStateDbHash::OwedSweep)],
    );
    let not_at_cut = Some(kimmy_storage::register_detector::RegisterStateReply::NotAtCut);

    fold_state(&mut state, &engine, peer, &hashed, state_compared(&["a"]), None);
    fold_state(&mut state, &engine, peer, &hashed, not_at_cut, None);
    fold_state(&mut state, &engine, peer, &hashed, None, None);
    fold_state(&mut state, &engine, peer, &owed, state_compared_skipping(&[], 1), None);
    assert_eq!(state.counts().state_differs, 0);
    fold_state(&mut state, &engine, peer, &hashed, state_compared(&["a"]), None);
    assert_eq!(
        state.counts().state_differs,
        1,
        "the suspect stood through what did not compare it"
    );
}

#[test]
fn state_suspects_are_per_peer_and_bounded_by_the_topology_and_the_databases() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    let mut state = crate::register_repair::RegisterDivergenceState::default();
    let (one, two) = (peer_id(1), peer_id(2));
    let ask = state_ask(&engine, &[("a", HASHED)]);

    fold_state(&mut state, &engine, one, &ask, state_compared(&["a"]), None);
    fold_state(&mut state, &engine, two, &ask, state_compared(&["a"]), None);
    assert_eq!(state.counts().state_differs, 0, "one peer's suspect is not another's confirmation");

    // A peer that leaves the topology takes its suspects with it after the member grace: one
    // absence, broken by a listing, is a flap, and an empty list says nothing of who left.
    let start = Instant::now();
    let live = BTreeSet::from([two]);
    let both = BTreeSet::from([one, two]);
    let empty = BTreeSet::new();
    let has_one = |state: &crate::register_repair::RegisterDivergenceState| {
        state.state_suspects_for_test().contains_key(&one)
    };
    fold_state_at(&mut state, &engine, two, &ask, None, Some(&live), start);
    assert!(has_one(&state), "absent for less than the grace");
    fold_state_at(
        &mut state,
        &engine,
        two,
        &ask,
        None,
        Some(&both),
        start + Duration::from_secs(1),
    );
    let flap_over = start + crate::transport::MEMBER_GRACE;
    fold_state_at(&mut state, &engine, two, &ask, None, Some(&live), flap_over);
    assert!(has_one(&state), "listed again in between: the grace begins again");
    fold_state_at(&mut state, &engine, two, &ask, None, Some(&empty), flap_over);
    let grace_over = flap_over + crate::transport::MEMBER_GRACE;
    fold_state_at(&mut state, &engine, two, &ask, None, Some(&empty), grace_over);
    assert!(has_one(&state), "an empty list drops nothing and keeps no clock");
    fold_state_at(&mut state, &engine, two, &ask, None, Some(&live), grace_over);
    assert!(has_one(&state), "the clock began again after the empty list");
    let gone = grace_over + crate::transport::MEMBER_GRACE;
    fold_state_at(&mut state, &engine, one, &ask, None, Some(&live), gone);
    assert!(has_one(&state), "the peer whose comparison is folded keeps its suspects");
    fold_state_at(&mut state, &engine, two, &ask, None, Some(&live), gone);
    assert!(!has_one(&state), "a peer absent for the grace loses its suspects");
    fold_state(&mut state, &engine, one, &ask, state_compared(&["a"]), None);
    assert_eq!(state.counts().state_differs, 0, "begun again");

    // A database this member no longer holds, which the peer does not hold differently, goes.
    let dropped = state_ask(&engine, &[]);
    fold_state(&mut state, &engine, two, &dropped, state_compared(&[]), None);
    assert!(
        !state.state_suspects_for_test().contains_key(&two),
        "a dropped database's suspect goes"
    );
}

#[test]
fn a_peer_that_skipped_a_database_this_member_hashed_clears_no_suspect() {
    use kimmy_storage::register_detector::RegisterStateDbHash::OwedSweep;
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    let mut state = crate::register_repair::RegisterDivergenceState::default();
    let peer = peer_id(1);
    let hashed = state_ask(&engine, &[("a", HASHED), ("b", HASHED)]);
    let owed_b = state_ask(&engine, &[("a", HASHED), ("b", OwedSweep)]);

    fold_state(&mut state, &engine, peer, &hashed, state_compared(&["a"]), None);
    // The peer owes a sweep of `a`: skipped, not named, and not equal.
    fold_state(&mut state, &engine, peer, &hashed, state_compared_skipping(&[], 1), None);
    assert_eq!(state.state_suspects_for_test().len(), 1, "a skip by the peer leaves the suspect");
    fold_state(&mut state, &engine, peer, &hashed, state_compared(&["a"]), None);
    assert_eq!(state.counts().state_differs, 1, "confirmed after the peer's skip");

    // Skips this member's own map accounts for say nothing of the peer: an equal `a` clears.
    fold_state(&mut state, &engine, peer, &owed_b, state_compared_skipping(&[], 1), None);
    assert!(state.state_suspects_for_test().is_empty(), "compared equal by both: cleared");
    fold_state(&mut state, &engine, peer, &hashed, state_compared(&["a"]), None);
    assert_eq!(state.counts().state_differs, 1, "a first difference again");
}

#[test]
fn a_state_suspect_goes_with_its_database_incarnation_and_its_age() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    let mut state = crate::register_repair::RegisterDivergenceState::default();
    let peer = peer_id(1);
    let ask = state_ask(&engine, &[("a", HASHED)]);

    // Dropped here between the two comparisons: the second is of another incarnation.
    fold_state(&mut state, &engine, peer, &ask, state_compared(&["a"]), None);
    engine.create_collection("a", "c").unwrap();
    assert!(engine.drop_database("a").unwrap());
    assert!(engine.database_dropped_at("a").unwrap().is_some(), "premise: a drop's stamp");
    fold_state(&mut state, &engine, peer, &ask, state_compared(&["a"]), None);
    assert_eq!(state.counts().state_differs, 0, "a suspect of another incarnation goes");
    fold_state(&mut state, &engine, peer, &ask, state_compared(&["a"]), None);
    assert_eq!(state.counts().state_differs, 1, "confirmed within one incarnation");

    // Not seen differing for the bound: a later difference starts again.
    let start = Instant::now();
    let max_age = crate::register_repair::STATE_SUSPECT_MAX_AGE;
    let owed = state_ask(
        &engine,
        &[("a", kimmy_storage::register_detector::RegisterStateDbHash::OwedSweep)],
    );
    fold_state_at(&mut state, &engine, peer, &ask, state_compared(&["a"]), None, start);
    assert_eq!(state.counts().state_differs, 2);
    let later = start + max_age - Duration::from_secs(1);
    fold_state_at(&mut state, &engine, peer, &owed, state_compared_skipping(&[], 1), None, later);
    let aged = start + max_age;
    fold_state_at(&mut state, &engine, peer, &ask, state_compared(&["a"]), None, aged);
    assert_eq!(state.counts().state_differs, 2, "aged out through the skips");
    let next = aged + Duration::from_secs(1);
    fold_state_at(&mut state, &engine, peer, &ask, state_compared(&["a"]), None, next);
    assert_eq!(state.counts().state_differs, 3, "a difference seen again is confirmed again");
}

/// The class, end to end. A scripted mix of schema changes on `author`: creations, an index
/// build and drop, a vector configuration with its shadow, a validator, a stage and its binding
/// (a swap), a collection's drop and a whole database's drop. `mid` applies them one window per
/// entry, and after EVERY commit it lands the state check runs between it and `peer`, brought to
/// `mid`'s witnessed vector, both ways, through the count a contact keeps. Nothing is counted,
/// though with the fence set aside `mid` differs from `peer` between commits on several paths.
/// Between windows the check compares. Then one difference that lasts is counted, on the
/// comparison after the one that first sees it.
#[test]
fn the_state_check_counts_nothing_through_a_schema_change_mix_and_counts_a_lasting_difference() {
    use std::cell::RefCell;
    use std::rc::Rc;

    let open = || {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        (engine, dir)
    };
    let (author, _da) = open();
    let (mid, _dm) = open();
    let (peer, _dp) = open();

    let plain = author.create_collection(DB, "plain").unwrap();
    author.insert(&plain, doc! { "_id": 1, "k": 1, "title": "t" }).unwrap();
    author
        .create_index(
            DB,
            "plain",
            vec![kimmy_core::IndexField::ascending("k")],
            false,
            Some("by_k".into()),
        )
        .unwrap();
    author
        .configure_vectors(
            DB,
            "plain",
            kimmy_core::VectorConfig {
                fields: vec!["title".into()],
                provider: kimmy_core::ProviderConfig::Byo {},
                dim: 4,
                metric: Default::default(),
                document_prefix: None,
                query_prefix: None,
                chunk: Default::default(),
            },
        )
        .unwrap();
    author
        .set_validator(
            DB,
            "plain",
            Some(kimmy_core::ValidatorSpec {
                schema: doc! { "bsonType": "object" },
                action: Default::default(),
                level: Default::default(),
            }),
        )
        .unwrap();
    author.drop_index(DB, "plain", "by_k").unwrap();
    let scratch = author.create_collection(DB, "scratch").unwrap();
    author.insert(&scratch, doc! { "_id": 1 }).unwrap();
    assert!(author.drop_collection(DB, "scratch").unwrap());
    author.create_collection(DB, "orders").unwrap();
    author
        .create_stage(DB, "orders.__stg.s1", MergePolicy::Document, Hlc::new(now_ms() + 120_000, 0))
        .unwrap();
    let bind_ms = author.version_vector().unwrap().get(author.origin()).wall_ms.max(now_ms()) + 10;
    apply_window(&author, &[make_bind_entry(&author, DB, "orders", "orders.__stg.s1", bind_ms)]);
    std::thread::sleep(Duration::from_millis(20));
    for name in ["x", "y", "z"] {
        let coll = author.create_collection("gone", name).unwrap();
        author.insert(&coll, doc! { "_id": 1 }).unwrap();
    }
    assert!(author.drop_database("gone").unwrap());
    let entries = full_oplog(&author);
    for kind in [
        OpKind::CreateCollection,
        OpKind::CreateIndex,
        OpKind::DropIndex,
        OpKind::ConfigureVectors,
        OpKind::ConfigureValidator,
        OpKind::DropCollection,
        OpKind::BindCollection,
    ] {
        assert!(entries.iter().any(|e| e.kind == kind), "premise: the mix holds a {kind:?}");
    }

    struct Seen {
        mid_view: crate::register_repair::RegisterDivergenceState,
        peer_view: crate::register_repair::RegisterDivergenceState,
        applied_to_peer: usize,
        applying: Option<OpKind>,
        unfenced_differs: BTreeSet<String>,
        checks_inside: usize,
    }
    let mid = Rc::new(mid);
    let peer = Rc::new(peer);
    let entries = Rc::new(entries);
    let seen = Rc::new(RefCell::new(Seen {
        mid_view: Default::default(),
        peer_view: Default::default(),
        applied_to_peer: 0,
        applying: None,
        unfenced_differs: BTreeSet::new(),
        checks_inside: 0,
    }));
    // Bring `peer` to `mid`'s witnessed vector, then run the check both ways and fold it in.
    let sync_empty_from = |to: &Engine, from: &Engine| {
        let mine = to.witnessed_figure().unwrap();
        let theirs = from.figure_vector().unwrap();
        let window = from
            .entries_for_peer_holding(Hlc::ZERO, 100_000, Some(&mine), WalkScope::Background)
            .unwrap();
        to.apply_peer_window_into(
            &theirs,
            Some(&mine),
            &window.entries,
            PeerWindow {
                scanned_to: window.scanned_to,
                exhausted: window.exhausted,
                passed_through: None,
                asked_partial: false,
            },
            &mut SyncOutcome::default(),
        )
        .unwrap();
    };
    let check = {
        let (mid, peer, entries, seen) = (mid.clone(), peer.clone(), entries.clone(), seen.clone());
        move |inside: bool| {
            let mut s = seen.borrow_mut();
            let witnessed = mid.witnessed_vector().unwrap();
            let upto = entries
                .iter()
                .take_while(|e| e.stamp.hlc <= witnessed.get(e.stamp.origin()))
                .count();
            if upto > s.applied_to_peer {
                apply_window(&peer, &entries[s.applied_to_peer..upto]);
                s.applied_to_peer = upto;
            }
            // Between windows, exchange empty peer-sync windows so member-local observations
            // (such as `CollectionReplaced` appended on `BindCollection`) enter both witnessed
            // vectors, matching how peers advertise their version vectors in a real cluster.
            if !inside {
                sync_empty_from(&mid, &peer);
                sync_empty_from(&peer, &mid);
            }
            if inside {
                s.checks_inside += 1;
                mid.ignore_state_check_fence_for_test(true);
                let ask = mid
                    .register_detector_ask(
                        &peer.witnessed_figure().unwrap(),
                        None,
                        &PassedMarks::default(),
                    )
                    .unwrap();
                let reply = peer
                    .register_detector_reply_with_state(
                        &ask.cut,
                        ask.drop_bound,
                        &ask.hashes,
                        &[],
                        ask.witnessed_equals_cut,
                        ask.state_by_db.as_ref(),
                    )
                    .unwrap();
                mid.ignore_state_check_fence_for_test(false);
                if let kimmy_storage::register_detector::RegisterStateReply::Compared(cmp) =
                    reply.state
                    && !cmp.differs.is_empty()
                {
                    let kind = s.applying.map(|k| format!("{k:?}")).unwrap_or_default();
                    s.unfenced_differs.insert(kind);
                }
            }
            for (asker, answerer, mine) in [(&*mid, &*peer, true), (&*peer, &*mid, false)] {
                let ask = asker
                    .register_detector_ask(
                        &answerer.witnessed_figure().unwrap(),
                        None,
                        &PassedMarks::default(),
                    )
                    .unwrap();
                let reply = answerer
                    .register_detector_reply_with_state(
                        &ask.cut,
                        ask.drop_bound,
                        &ask.hashes,
                        &[],
                        ask.witnessed_equals_cut,
                        ask.state_by_db.as_ref(),
                    )
                    .unwrap();
                let (view, other) = if mine {
                    (&mut s.mid_view, answerer.node_id())
                } else {
                    (&mut s.peer_view, answerer.node_id())
                };
                fold_state(view, asker, other, &ask, Some(reply.state), None);
            }
        }
    };
    let check = Rc::new(check);

    let mut compared_between = 0;
    for entry in entries.iter() {
        seen.borrow_mut().applying = Some(entry.kind);
        {
            let check = check.clone();
            kimmy_storage::register_detector::commit_hooks::after_each_commit(move || check(true));
        }
        apply_window(&mid, std::slice::from_ref(entry));
        kimmy_storage::register_detector::commit_hooks::clear();
        seen.borrow_mut().applying = None;
        let before = seen.borrow().mid_view.counts().state_compared;
        check(false);
        compared_between += seen.borrow().mid_view.counts().state_compared - before;
        let s = seen.borrow();
        assert_eq!(
            (s.mid_view.counts().state_differs, s.peer_view.counts().state_differs),
            (0, 0),
            "counted a difference applying {:?}",
            entry.kind
        );
    }
    {
        let s = seen.borrow();
        assert!(s.checks_inside > entries.len(), "premise: the check ran between commits");
        for kind in ["CreateCollection", "ConfigureVectors", "ConfigureValidator"] {
            assert!(
                s.unfenced_differs.contains(kind),
                "premise: applying a {kind} differs between its commits with the fence set aside \
                 (seen: {:?})",
                s.unfenced_differs
            );
        }
    }
    assert!(
        compared_between >= entries.len(),
        "the check compares between windows: {compared_between} for {} windows",
        entries.len()
    );

    // One difference that lasts: counted on the comparison after the one that first sees it.
    mid.set_definition_floor_for_test(DB, "plain", Some(Hlc::new(777_777, 0))).unwrap();
    check(false);
    assert_eq!(seen.borrow().mid_view.counts().state_differs, 0, "a first difference is a suspect");
    check(false);
    let s = seen.borrow();
    assert_eq!(s.mid_view.counts().state_differs, 1, "a lasting difference is counted");
    assert_eq!(s.peer_view.counts().state_differs, 1, "and by the peer as well");
}
