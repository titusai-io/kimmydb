//! Cluster tests for replay-beyond-horizon state recovery:
//! - `D40` (heals lost writes past wait; peer stays owing between pages; unbegun G pull dropped
//!   when peer serves a replay page)
//! - `D40b` (kept floor with nothing lost takes one pull, 503, then answered, no second pull)
//! - `D40c` (all 5 guards: (a) short refusal then serves; (b) clean restart; (c) failed pull
//!   cools and retries up to 3rd strike; (d) two refusing peers one at a time; (e) whole pull
//!   begun before wait ran out does NOT answer)
//! - `D40d` (pair refusing each other while both catching up: each pulls once while gated)
//! - `D40e` & `D40f(b)` (inbound-only unstarted fallback: no further refusal ticked past two
//!   waits; waiting behind another pull does NOT accumulate; dialable until failure then
//!   undialable re-arms clock after cooldown; clock accumulates across two pauses)
//! - `D40g` & `QE-5` (3 H-counted strikes give up with WARN & dead cursor drop; 3 own failures
//!   no give-up; restart after 2 resets strikes; 3 each of R-1 release, join restart, moot drop,
//!   served-page drop -> no give-up)
//! - `D56` (`cluster.divergence_repair = false` does NOT gate replay-beyond-horizon recovery).

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bson::doc;
use kimmy_core::{CollectionId, DocId, Hlc, NodeId, Stamp, VersionVector};
use kimmy_storage::{Engine, SnapshotProgress, WalkScope};
use tokio::net::TcpListener;
use tracing::Level;
use tracing_subscriber::layer::{Context, SubscriberExt};

use crate::catchup::{CatchUp, Horizon, REPLAY_FLOOR_FILE, Reached, ReplayTick};
use crate::facts::{CatchUpReason, Facts};
use crate::loop_seam::{PagesThenFaults, Watch};
use crate::membership::Members;
use crate::peers::{ReplicationConfig, judge_catch_up_since, tick_third_door_g_for_config};
use crate::protocol::ProtocolError;
use crate::register_repair::forget_dead_whole_cursors;
use crate::second_dispatcher::a_second_dispatcher;
use crate::transport::{PeerStalls, Repair, serve_with, sync_once_with};
use crate::whole_pull_gate::PlannedPullKind;

const SECRET: &str = "third-door-g-test-secret";
const DB: &str = "shop";

struct Node {
    engine: Arc<Engine>,
    addr: SocketAddr,
    members: Option<Members>,
    _dir: tempfile::TempDir,
    _server: tokio::task::JoinHandle<()>,
}

impl Drop for Node {
    fn drop(&mut self) {
        self._server.abort();
    }
}

async fn start_node() -> Node {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    start_node_with(engine, dir, None).await
}

async fn start_node_with(
    engine: Arc<Engine>,
    dir: tempfile::TempDir,
    members: Option<Members>,
) -> Node {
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
        members.clone(),
    ));
    Node { engine, addr, members, _dir: dir, _server: server }
}

/// Apply a complete whole-database snapshot directly from `from` into `to` so `to` holds
/// `from`'s state with state-held rows covering `from`'s version vector.
fn take_whole_state(to: &Engine, from: &Engine) {
    let mut progress = SnapshotProgress::whole_database();
    let from_id = from.node_id();
    while !progress.is_complete() {
        let page = from.snapshot_page(progress.after().cloned(), None).unwrap();
        to.apply_snapshot_page(from_id, &mut progress, &page).unwrap();
    }
}

/// Recording tracing subscriber capturing `(Level, message)` pairs for WARN assertions.
#[derive(Clone, Default)]
struct WarnCapture(Arc<Mutex<Vec<(Level, String)>>>);

struct MsgVisitor(String);

impl tracing::field::Visit for MsgVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if !self.0.is_empty() {
            self.0.push(' ');
        }
        self.0.push_str(&format!("{}={:?}", field.name(), value));
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if !self.0.is_empty() {
            self.0.push(' ');
        }
        self.0.push_str(&format!("{}={value}", field.name()));
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for WarnCapture {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        let mut visitor = MsgVisitor(String::new());
        event.record(&mut visitor);
        self.0.lock().unwrap().push((*event.metadata().level(), visitor.0));
    }
}

fn with_warn_capture<T>(f: impl FnOnce(&Arc<Mutex<Vec<(Level, String)>>>) -> T) -> T {
    let _not_alone = a_second_dispatcher();
    let capture = WarnCapture::default();
    let lines = Arc::clone(&capture.0);
    let sub = tracing_subscriber::registry().with(capture);
    tracing::subscriber::with_default(sub, || f(&lines))
}

/// Build a restored member `m` that lost `lost_docs` under a kept epoch (new writes above the
/// lost writes so no ordinary window carries them), plus a refusing peer `holder` holding
/// `m`'s lost writes only via state-held rows (and enough documents to span at least 2 snapshot
/// pages when `extra_pages` is true).
struct LostRefusingWorld {
    member: Node,
    holder: Node,
    seed: Node,
    catch_up: Arc<CatchUp>,
    marker_dir: tempfile::TempDir,
    lost_ids: Vec<String>,
}

async fn make_lost_refusing_world(wait: Duration, extra_docs: usize) -> LostRefusingWorld {
    let orig_dir = tempfile::tempdir().unwrap();
    let orig_path = orig_dir.path().join("kimmy.redb");
    let m_dir = tempfile::tempdir().unwrap();
    let m_path = m_dir.path().join("kimmy.redb");

    // Copy the raw store file BEFORE the lost writes so the restored member keeps the exact
    // same `(NodeId, Epoch)` (kept-epoch loss).
    {
        let orig = Engine::open(&orig_path).unwrap();
        let orders = orig.create_collection(DB, "orders").unwrap();
        orig.insert(&orders, doc! { "_id": "base", "v": 0 }).unwrap();
    }
    std::fs::copy(&orig_path, &m_path).unwrap();

    // Write lost documents under the same epoch.
    let orig = Engine::open(&orig_path).unwrap();
    let orders = orig.get_collection(DB, "orders").unwrap();
    std::thread::sleep(Duration::from_millis(5));
    let mut lost_ids = Vec::new();
    for i in 0..3 {
        let id = format!("lost_{i}");
        orig.insert(&orders, doc! { "_id": &id, "v": i + 1 }).unwrap();
        lost_ids.push(id);
    }
    // Optional extra docs (> SNAPSHOT_PAGE = 512) to guarantee a multi-page snapshot.
    for i in 0..extra_docs {
        orig.insert(&orders, doc! { "_id": format!("pad_{i}"), "i": i as i32 }).unwrap();
    }

    // Seed receives all writes via oplog; holder takes a whole snapshot from seed so holder
    // has state-held rows covering member's origin and refuses member's replay.
    let seed = start_node().await;
    let seed_entries =
        orig.entries_for_peer(Hlc::ZERO, 100_000, WalkScope::Background).unwrap().entries;
    seed.engine.apply_batch(&seed_entries).unwrap();

    let holder = start_node().await;
    take_whole_state(&holder.engine, &seed.engine);
    drop(orig);

    // Open restored member keeping the same epoch, then write a startup doc above the lost
    // writes so member's witnessed vector is above them (no ordinary window carries them).
    let m_engine = Arc::new(Engine::open(&m_path).unwrap());
    let floor = m_engine.own_position_at_open();
    std::thread::sleep(Duration::from_millis(10));
    let m_orders = m_engine.get_collection(DB, "orders").unwrap();
    m_engine.insert(&m_orders, doc! { "_id": "after_restore", "v": 99 }).unwrap();

    let marker_dir = tempfile::tempdir().unwrap();
    let catch_up = CatchUp::open(marker_dir.path(), wait);
    catch_up.mark(CatchUpReason::Restored).unwrap();
    catch_up.arm_replay(floor, None).unwrap();

    let members = Members::default();
    members.set_catch_up(Arc::clone(&catch_up));
    let member = start_node_with(m_engine, m_dir, Some(members)).await;

    // Premise: holder holds the lost docs, member does NOT, and member's witnessed vector covers
    // holder's state-held row on member's origin so no ordinary window carries the lost docs.
    let h_orders = holder.engine.get_collection(DB, "orders").unwrap();
    assert!(holder.engine.get(&h_orders, &DocId::String("lost_0".into())).unwrap().is_some());
    assert!(member.engine.get(&m_orders, &DocId::String("lost_0".into())).unwrap().is_none());
    assert!(
        member.engine.witnessed_vector().unwrap().get(member.engine.origin())
            >= holder.engine.state_held().unwrap().get(member.engine.origin()),
        "premise: member's witnessed vector covers the lost writes so no ordinary window carries them"
    );

    LostRefusingWorld { member, holder, seed, catch_up, marker_dir, lost_ids }
}

/// Run one sync round from `member` to `peer`, recording `round_ended` just as `peers.rs` does.
async fn run_round(
    member: &Node,
    peer: &Node,
    members: Option<&Members>,
    stalls: &mut PeerStalls,
) -> Result<kimmy_storage::SyncOutcome, ProtocolError> {
    let res = sync_once_with(&member.engine, peer.addr, SECRET, None, stalls).await;
    stalls.round_ended(peer.addr, members, &res);
    res
}

/// D40:
/// - Inside wait: no pull.
/// - Past wait: exactly one whole pull from refusing peer, 503 while reading, peer still owes
///   between two pages (marker kept, floor file present), then writes held, peer answered, floor
///   removed, marker clears.
/// - Leg: an unbegun planned G pull is DROPPED (not a strike) when the peer serves a replay page.
#[tokio::test]
async fn d40_g_heals_lost_writes_and_drops_unbegun_pull_when_peer_serves_replay_page() {
    let wait = Duration::from_secs(120);
    // Enough docs so snapshot spans at least 2 pages (each page is capped at ~1 MiB; 300 * 4 KiB > 1 MiB).
    let w = make_lost_refusing_world(wait, 600).await;
    let m_id = w.member.engine.node_id();
    let h_id = w.holder.engine.node_id();

    let members = Members::default();
    members.insert_for_test(w.holder.addr, h_id);

    let t0 = Instant::now();
    w.catch_up.first_tick(t0);
    let mut stalls = PeerStalls::new();
    stalls.set_catch_up(Some(Arc::clone(&w.catch_up)));
    stalls.set_members(Some(members.clone()));
    stalls.set_hold_clock_for_test(Some(t0));

    // Inside wait (t0 and t0 + wait/2): NO pull starts, lost_0 still absent, holder still owes.
    run_round(&w.member, &w.holder, Some(&members), &mut stalls).await.unwrap();
    assert!(!w.catch_up.replay_answered(h_id), "D40: inside wait holder still owes");
    assert!(w.member.engine.snapshots_to_resume().unwrap().is_empty(), "D40: no pull at t0");

    stalls.set_hold_clock_for_test(Some(t0 + wait / 2));
    run_round(&w.member, &w.holder, Some(&members), &mut stalls).await.unwrap();
    assert!(!w.catch_up.replay_answered(h_id), "D40: still inside wait");
    assert!(w.member.engine.snapshots_to_resume().unwrap().is_empty(), "D40: no pull inside wait");
    let m_orders = w.member.engine.get_collection(DB, "orders").unwrap();
    assert!(
        w.member.engine.get(&m_orders, &DocId::String("lost_0".into())).unwrap().is_none(),
        "D40 premise: no window carried lost_0"
    );

    // Cap snapshot rounds to 1 page per round so we inspect state BETWEEN two pages!
    let _watch = Watch::of(m_id, Some(1));
    let t_due = t0 + wait;
    stalls.set_hold_clock_for_test(Some(t_due));

    // Round past wait: plans G pull and takes page 1 (not yet complete).
    run_round(&w.member, &w.holder, Some(&members), &mut stalls).await.unwrap();
    assert!(
        !w.catch_up.replay_answered(h_id),
        "D40: between pages, holder STILL owes (not answered at planning)"
    );
    assert!(w.catch_up.is_set(), "D40: marker kept between pages");
    assert!(w.catch_up.gated(t_due), "D40: 503 gated while pull moves");
    assert!(
        w.marker_dir.path().join(REPLAY_FLOOR_FILE).exists(),
        "D40: floor file kept between pages"
    );
    assert!(
        w.member.engine.snapshot_progress_for(h_id).unwrap().is_some(),
        "D40 premise: cursor persisted between pages (multi-page pull)"
    );
    assert_eq!(
        stalls.repair_due(h_id, false),
        Some((CollectionId(0), Repair::ReplayBeyondHorizon)),
        "D40: G pull remains active across rounds"
    );

    // Drain remaining pages until the pull completes.
    let mut rounds = 1usize;
    while !w.catch_up.replay_answered(h_id) {
        rounds += 1;
        assert!(rounds < 20, "D40: G pull should finish in a few pages");
        run_round(&w.member, &w.holder, Some(&members), &mut stalls).await.unwrap();
    }
    assert!(rounds >= 2, "D40 premise: pull spanned multiple rounds ({rounds})");

    // All lost writes are now held!
    for id in &w.lost_ids {
        assert!(
            w.member.engine.get(&m_orders, &DocId::String(id.clone())).unwrap().is_some(),
            "D40: lost write {id} recovered by whole pull"
        );
    }

    // Judge tick clears marker and removes floor file.
    let reached = [Reached {
        node: h_id,
        servable: w.holder.engine.version_vector().unwrap(),
        witnessed: w.holder.engine.witnessed_vector().unwrap(),
        facts: None,
    }];
    let marks = w.catch_up.marks_seen();
    let decision = judge_catch_up_since(
        &w.catch_up,
        &w.member.engine,
        &stalls,
        Some(&members),
        &reached,
        None,
        marks,
        t_due + Duration::from_secs(1),
    );
    assert_eq!(decision, crate::catchup::Decision::Cleared("dominance"));
    assert!(!w.catch_up.replay_armed(), "D40: replay settled");
    assert!(
        !w.marker_dir.path().join(REPLAY_FLOOR_FILE).exists(),
        "D40: floor file removed once answered"
    );

    // --- D40 leg: an unbegun planned G pull is DROPPED when the peer serves a replay page!
    {
        let marker_dir2 = tempfile::tempdir().unwrap();
        let cu2 = CatchUp::open(marker_dir2.path(), wait);
        cu2.arm_replay(Hlc::new(10, 0), None).unwrap();
        let peer_x = NodeId::generate();
        let me_x = NodeId::generate();
        let t_a = Instant::now();
        assert_eq!(cu2.replay_beyond_horizon(peer_x, t_a), Horizon::First);
        assert_eq!(cu2.replay_beyond_horizon(peer_x, t_a + wait), Horizon::PlanStatePull);
        let mut stalls2 = PeerStalls::new();
        stalls2.set_catch_up(Some(Arc::clone(&cu2)));
        stalls2.set_hold_clock_for_test(Some(t_a + wait));
        stalls2.sync_replay_beyond_horizon_plans(&cu2);
        assert_eq!(
            stalls2.repair_due(peer_x, false),
            Some((CollectionId(0), Repair::ReplayBeyondHorizon)),
            "D40 leg premise: unbegun G pull is planned"
        );
        // Peer serves a replay page advancing its cursor -> unbegun G pull MUST be dropped!
        cu2.replay_advanced(peer_x, Stamp::new(Hlc::new(20, 0), me_x, kimmy_core::Epoch::ZERO));
        stalls2.sync_replay_beyond_horizon_plans(&cu2);
        assert_eq!(
            stalls2.repair_due(peer_x, false),
            None,
            "D40 leg: unbegun planned G pull dropped once peer served a replay page"
        );
        assert_eq!(
            cu2.horizon_strikes_for_test(peer_x),
            0,
            "D40g(d): served-page drop is NOT a strike"
        );
    }
}

/// D40b: a floor kept from an unsettled run with NOTHING lost; refusing peer triggers one pull
/// (503 while moving), then is answered, and NO second pull occurs in the run.
#[tokio::test]
async fn d40b_g_cost_kept_floor_with_nothing_lost_takes_one_pull_and_no_second() {
    let wait = Duration::from_secs(60);
    let m = start_node().await;
    let seed = start_node().await;
    let c = m.engine.create_collection(DB, "items").unwrap();
    let old_floor = m.engine.own_position_at_open();
    std::thread::sleep(Duration::from_millis(5));
    m.engine.insert(&c, doc! { "_id": "ok1", "v": 1 }).unwrap();

    // Seed receives all of m's entries; holder takes whole snapshot from seed (state-held row
    // above old_floor, NOTHING lost on m!).
    let entries =
        m.engine.entries_for_peer(Hlc::ZERO, 100_000, WalkScope::Background).unwrap().entries;
    seed.engine.apply_batch(&entries).unwrap();
    let holder = start_node().await;
    take_whole_state(&holder.engine, &seed.engine);

    let marker_dir = tempfile::tempdir().unwrap();
    let catch_up = CatchUp::open(marker_dir.path(), wait);
    catch_up.arm_replay(old_floor, None).unwrap();

    let h_id = holder.engine.node_id();
    let members = Members::default();
    members.insert_for_test(holder.addr, h_id);

    let t0 = Instant::now();
    let mut stalls = PeerStalls::new();
    stalls.set_catch_up(Some(Arc::clone(&catch_up)));
    stalls.set_members(Some(members.clone()));
    stalls.set_hold_clock_for_test(Some(t0));

    // Refusal at t0 -> no pull yet.
    run_round(&m, &holder, Some(&members), &mut stalls).await.unwrap();
    assert!(!catch_up.replay_answered(h_id));
    assert!(!catch_up.is_set(), "D40b premise: nothing lost, unmarked before pull");

    // Past wait -> one pull runs, marks catching-up (503) during pull, completes & answers peer!
    stalls.set_hold_clock_for_test(Some(t0 + wait));
    let r = run_round(&m, &holder, Some(&members), &mut stalls).await.unwrap();
    assert!(r.repairing, "D40b: exactly one G pull ran past wait");
    assert!(catch_up.is_set(), "D40b: pull marked catching-up (503)");
    assert!(catch_up.replay_answered(h_id), "D40b: completed pull answered holder");

    // Next round takes NO second pull.
    stalls.set_hold_clock_for_test(Some(t0 + wait + Duration::from_secs(10)));
    let r2 = run_round(&m, &holder, Some(&members), &mut stalls).await.unwrap();
    assert!(!r2.repairing, "D40b: no second pull after holder answered");
}

/// D40c (all 5 legs):
/// (a) peer refuses for < wait then serves -> no pull;
/// (b) clean restart (floor is member's own position) -> no pull;
/// (c) failed pull -> counted, cooled, peer still owes, no 2nd pull inside cooldown, planned again
///     after cooldown;
/// (d) two refusing peers -> one pull at a time through gate, each answered by its OWN pull;
/// (e) whole pull begun BEFORE wait ran out completes -> does NOT answer; fresh pull begun after
///     wait ran out DOES answer.
#[tokio::test]
async fn d40c_g_guards_all_five_legs() {
    let wait = Duration::from_secs(60);

    // --- Leg (a): refuses < wait then serves -> no pull.
    {
        let w = make_lost_refusing_world(wait, 0).await;
        let s_id = w.seed.engine.node_id();
        let t0 = Instant::now();
        let mut stalls = PeerStalls::new();
        stalls.set_catch_up(Some(Arc::clone(&w.catch_up)));
        stalls.set_hold_clock_for_test(Some(t0));
        // Record a short refusal for seed (< wait), then let seed serve the replay!
        assert_eq!(w.catch_up.replay_beyond_horizon(s_id, t0), Horizon::First);
        stalls.set_hold_clock_for_test(Some(t0 + wait / 2));
        let r = run_round(&w.member, &w.seed, None, &mut stalls).await.unwrap();
        assert!(!r.repairing, "D40c(a): no G pull when peer serves inside wait");
        assert!(w.catch_up.replay_answered(s_id), "D40c(a): replay answered by entries");
    }

    // --- Leg (b): clean restart (floor == own_position_at_open, peer holds nothing after) -> no pull.
    {
        let m = start_node().await;
        let p = start_node().await;
        let c = m.engine.create_collection(DB, "clean").unwrap();
        m.engine.insert(&c, doc! { "_id": "c1" }).unwrap();
        take_whole_state(&p.engine, &m.engine);
        let floor = m.engine.version_vector().unwrap().get(m.engine.origin());
        let marker_dir = tempfile::tempdir().unwrap();
        let cu = CatchUp::open(marker_dir.path(), wait);
        cu.arm_replay(floor, None).unwrap();
        let mut stalls = PeerStalls::new();
        stalls.set_catch_up(Some(Arc::clone(&cu)));
        let r = run_round(&m, &p, None, &mut stalls).await.unwrap();
        assert!(!r.repairing, "D40c(b): clean restart takes no pull");
        assert!(cu.replay_answered(p.engine.node_id()), "D40c(b): peer holds nothing after floor");
    }

    // --- Leg (c): failed pull -> counted, cooled, still owes, planned again after cooldown.
    {
        let w = make_lost_refusing_world(wait, 0).await;
        let h_id = w.holder.engine.node_id();
        let members = Members::default();
        members.insert_for_test(w.holder.addr, h_id);
        let t0 = Instant::now();
        let cd = Duration::from_secs(600);
        let mut stalls = PeerStalls::new();
        stalls.set_catch_up(Some(Arc::clone(&w.catch_up)));
        stalls.set_members(Some(members.clone()));
        stalls.set_register_repair_cooldown(cd);
        stalls.set_hold_clock_for_test(Some(t0));

        run_round(&w.member, &w.holder, Some(&members), &mut stalls).await.unwrap();
        // Fault page 1 on holder -> pull fails!
        let _fault = PagesThenFaults::of(h_id, 0);
        let t_fail = t0 + wait;
        stalls.set_hold_clock_for_test(Some(t_fail));
        let err = run_round(&w.member, &w.holder, Some(&members), &mut stalls).await;
        assert!(err.is_err(), "D40c(c) premise: G pull failed on faulted page");
        assert_eq!(w.catch_up.horizon_strikes_for_test(h_id), 1, "D40c(c): 1 strike counted");
        assert!(!w.catch_up.replay_answered(h_id), "D40c(c): peer STILL owes after failure");
        assert_eq!(
            stalls.repair_due(h_id, false),
            None,
            "D40c(c): cooled — no second pull inside cooldown"
        );
        // Inside cooldown (t_fail + 599s): still None.
        stalls.set_hold_clock_for_test(Some(t_fail + cd - Duration::from_secs(1)));
        assert_eq!(stalls.repair_due(h_id, false), None, "D40c(c): still inside cooldown");
        // After cooldown (t_fail + 600s): planned again!
        stalls.set_hold_clock_for_test(Some(t_fail + cd));
        assert_eq!(
            stalls.repair_due(h_id, false),
            Some((CollectionId(0), Repair::ReplayBeyondHorizon)),
            "D40c(c): planned again after cooldown"
        );
        drop(_fault);
        run_round(&w.member, &w.holder, Some(&members), &mut stalls).await.unwrap();
        assert!(
            w.catch_up.replay_answered(h_id),
            "D40c(c): retry after cooldown heals and answers"
        );
    }

    // --- Leg (d): two refusing peers -> one at a time through gate, each answered by its OWN pull.
    {
        let w = make_lost_refusing_world(wait, 600).await;
        let holder2 = start_node().await;
        take_whole_state(&holder2.engine, &w.seed.engine);
        let h1 = w.holder.engine.node_id();
        let h2 = holder2.engine.node_id();
        let m_id = w.member.engine.node_id();

        let t0 = Instant::now();
        let mut stalls = PeerStalls::new();
        stalls.set_catch_up(Some(Arc::clone(&w.catch_up)));
        stalls.set_hold_clock_for_test(Some(t0));

        // Both refuse at t0.
        run_round(&w.member, &w.holder, None, &mut stalls).await.unwrap();
        run_round(&w.member, &holder2, None, &mut stalls).await.unwrap();

        // Cap to 1 page/round so h1 holds the gate while h2 also becomes due!
        let _watch = Watch::of(m_id, Some(1));
        stalls.set_hold_clock_for_test(Some(t0 + wait));
        run_round(&w.member, &w.holder, None, &mut stalls).await.unwrap();
        assert!(
            stalls.whole_pull_gate().active().is_some_and(|a| a.peer == h1),
            "D40c(d) premise: h1 holds the one-at-a-time gate"
        );
        // h2 also hits wait while h1 holds the gate -> h2 MUST NOT start!
        let r_h2 = run_round(&w.member, &holder2, None, &mut stalls).await.unwrap();
        assert!(!r_h2.repairing, "D40c(d): h2 cannot start while h1 holds gate");
        assert!(
            w.member.engine.snapshot_progress_for(h2).unwrap().is_none(),
            "D40c(d): no pull begun from h2 while h1 is active"
        );

        // Complete h1 -> ONLY h1 is answered, NOT h2!
        while !w.catch_up.replay_answered(h1) {
            run_round(&w.member, &w.holder, None, &mut stalls).await.unwrap();
        }
        assert!(w.catch_up.replay_answered(h1), "D40c(d): h1 answered by its own pull");
        assert!(!w.catch_up.replay_answered(h2), "D40c(d): h1's pull did NOT answer h2");

        // Now h2 takes the free gate and its own pull answers h2!
        assert_eq!(
            stalls.repair_due(h2, false),
            Some((CollectionId(0), Repair::ReplayBeyondHorizon)),
            "D40c(d): h2 can now start"
        );
        while !w.catch_up.replay_answered(h2) {
            run_round(&w.member, &holder2, None, &mut stalls).await.unwrap();
        }
        assert!(w.catch_up.replay_answered(h2), "D40c(d): h2 answered by its own pull");
    }

    // --- Leg (e): whole pull begun BEFORE wait ran out completes -> does NOT answer!
    {
        let w = make_lost_refusing_world(wait, 600).await;
        let h_id = w.holder.engine.node_id();
        let m_id = w.member.engine.node_id();

        let t0 = Instant::now();
        let mut stalls = PeerStalls::new();
        stalls.set_catch_up(Some(Arc::clone(&w.catch_up)));
        stalls.set_hold_clock_for_test(Some(t0));

        // Holder refuses replay at t0.
        run_round(&w.member, &w.holder, None, &mut stalls).await.unwrap();
        assert!(!w.catch_up.replay_answered(h_id));

        // At t0 + 10s (BEFORE wait ran out at t0 + 60s), begin a multi-page whole pull from
        // holder (e.g. a Register pull or ordinary whole pull) that lands page 1 at t0 + 10s.
        let t_early = t0 + Duration::from_secs(10);
        stalls.set_hold_clock_for_test(Some(t_early));
        stalls.whole_pull_gate_mut().enqueue(h_id, PlannedPullKind::Register, []);
        let _watch = Watch::of(m_id, Some(1));
        run_round(&w.member, &w.holder, None, &mut stalls).await.unwrap();
        assert!(
            w.member.engine.snapshot_progress_for(h_id).unwrap().is_some(),
            "D40c(e) premise: earlier pull landed page 1 at t0 + 10s (< t0 + wait)"
        );

        // Now advance past wait (t0 + 65s) and let the EARLIER pull finish!
        drop(_watch);
        stalls.set_hold_clock_for_test(Some(t0 + wait + Duration::from_secs(5)));
        // Finish the earlier pull whose page 1 was asked at t0 + 10s.
        run_round(&w.member, &w.holder, None, &mut stalls).await.unwrap();
        assert!(
            !w.catch_up.replay_answered(h_id),
            "D40c(e): whole pull begun BEFORE wait ran out MUST NOT answer the replay"
        );

        // Now a fresh G pull begins AFTER wait ran out (page 1 asked at t0 + 66s >= t0 + wait)
        // and completes -> DOES answer h_id!
        stalls.set_hold_clock_for_test(Some(t0 + wait + Duration::from_secs(6)));
        run_round(&w.member, &w.holder, None, &mut stalls).await.unwrap();
        assert!(
            w.catch_up.replay_answered(h_id),
            "D40c(e): fresh pull begun AFTER wait ran out answers the replay"
        );
    }
}

/// D40d: pair refusing each other, BOTH marked catching up: each pulls the other once BEFORE any
/// fallback is due, both gated via `Q-F` while moving, both replays answered, both floor files
/// removed; neither marker clears by dominance (no counting peer).
#[tokio::test]
async fn d40d_pair_refusing_each_other_both_catching_up_each_pulls_once_gated() {
    let wait = Duration::from_secs(120);
    // Build member A and member B that each hold a state-held row above the other's replay floor.
    let seed = start_node().await;
    let a_dir = tempfile::tempdir().unwrap();
    let a_engine = Arc::new(Engine::open(&a_dir.path().join("kimmy.redb")).unwrap());
    let b_dir = tempfile::tempdir().unwrap();
    let b_engine = Arc::new(Engine::open(&b_dir.path().join("kimmy.redb")).unwrap());

    let ca = a_engine.create_collection(DB, "a_docs").unwrap();
    let a_floor = a_engine.own_position_at_open();
    let cb = b_engine.create_collection(DB, "b_docs").unwrap();
    let b_floor = b_engine.own_position_at_open();
    std::thread::sleep(Duration::from_millis(5));
    a_engine.insert(&ca, doc! { "_id": "a1", "v": 1 }).unwrap();
    b_engine.insert(&cb, doc! { "_id": "b1", "v": 2 }).unwrap();

    // Seed receives both, then A and B take seed's whole state so each holds a state-held row
    // above the other's floor!
    let a_entries =
        a_engine.entries_for_peer(Hlc::ZERO, 100_000, WalkScope::Background).unwrap().entries;
    let b_entries =
        b_engine.entries_for_peer(Hlc::ZERO, 100_000, WalkScope::Background).unwrap().entries;
    seed.engine.apply_batch(&a_entries).unwrap();
    seed.engine.apply_batch(&b_entries).unwrap();
    take_whole_state(&a_engine, &seed.engine);
    take_whole_state(&b_engine, &seed.engine);

    let a_marker = tempfile::tempdir().unwrap();
    let a_cu = CatchUp::open(a_marker.path(), wait);
    a_cu.mark(CatchUpReason::Restored).unwrap();
    a_cu.arm_replay(a_floor, None).unwrap();

    let b_marker = tempfile::tempdir().unwrap();
    let b_cu = CatchUp::open(b_marker.path(), wait);
    b_cu.mark(CatchUpReason::Restored).unwrap();
    b_cu.arm_replay(b_floor, None).unwrap();

    let a_members = Members::default();
    a_members.set_catch_up(Arc::clone(&a_cu));
    let b_members = Members::default();
    b_members.set_catch_up(Arc::clone(&b_cu));

    let a = start_node_with(a_engine, a_dir, Some(a_members.clone())).await;
    let b = start_node_with(b_engine, b_dir, Some(b_members.clone())).await;
    let (a_id, b_id) = (a.engine.node_id(), b.engine.node_id());
    a_members.insert_for_test(b.addr, b_id);
    b_members.insert_for_test(a.addr, a_id);

    // Publish catching-up Facts on both A and B (both server-side via `Members::set_facts_source`
    // and client-side) so each genuinely sees `peer_catching_up == true` on the wire!
    let a_facts = Arc::new(Facts {
        catching_up: true,
        catching_up_reason: Some(CatchUpReason::Restored),
        ..Facts::default()
    });
    let b_facts = Arc::new(Facts {
        catching_up: true,
        catching_up_reason: Some(CatchUpReason::Restored),
        ..Facts::default()
    });
    let a_facts_srv = Arc::clone(&a_facts);
    a_members.set_facts_source(Arc::new(move || (*a_facts_srv).clone()));
    let b_facts_srv = Arc::clone(&b_facts);
    b_members.set_facts_source(Arc::new(move || (*b_facts_srv).clone()));

    let t0 = Instant::now();
    a_cu.first_tick(t0);
    b_cu.first_tick(t0);

    let mut a_stalls = PeerStalls::new();
    a_stalls.set_catch_up(Some(Arc::clone(&a_cu)));
    a_stalls.set_members(Some(a_members.clone()));
    a_stalls.set_local_facts(Some(Arc::clone(&a_facts)), Some(1));
    a_stalls.set_hold_clock_for_test(Some(t0));

    let mut b_stalls = PeerStalls::new();
    b_stalls.set_catch_up(Some(Arc::clone(&b_cu)));
    b_stalls.set_members(Some(b_members.clone()));
    b_stalls.set_local_facts(Some(Arc::clone(&b_facts)), Some(1));
    b_stalls.set_hold_clock_for_test(Some(t0));

    // At t0: each refuses the other's replay; verify BOTH see peer_catching_up on the wire!
    let ra0 = run_round(&a, &b, Some(&a_members), &mut a_stalls).await.unwrap();
    let rb0 = run_round(&b, &a, Some(&b_members), &mut b_stalls).await.unwrap();
    assert!(
        ra0.peer_catching_up && rb0.peer_catching_up,
        "D40d premise: both peers advertise catching_up == true on the wire"
    );
    assert!(!a_cu.replay_answered(b_id) && !b_cu.replay_answered(a_id));

    // At t0 + wait + 1s (past wait for both outbound and inbound refusals, still far before any
    // fallback at t0 + 2*wait!): each pulls the other once even while `peer_catching_up == true`!
    let t_due = t0 + wait + Duration::from_secs(1);
    a_stalls.set_hold_clock_for_test(Some(t_due));
    b_stalls.set_hold_clock_for_test(Some(t_due));

    // Confirm repair_due hands out ReplayBeyondHorizon EVEN with peer_catching_up == true.
    a_stalls.sync_replay_beyond_horizon_plans(&a_cu);
    b_stalls.sync_replay_beyond_horizon_plans(&b_cu);
    assert!(ra0.peer == Some(b_id) && rb0.peer == Some(a_id));

    // Both A and B pull each other; both are gated while pulling, and both replays are answered!
    let ra1 = run_round(&a, &b, Some(&a_members), &mut a_stalls).await.unwrap();
    assert!(ra1.repairing, "D40d: A pulled B while B was catching up");
    assert!(a_cu.replay_answered(b_id), "D40d: B answered on A by whole pull (before fallback)");

    let rb1 = run_round(&b, &a, Some(&b_members), &mut b_stalls).await.unwrap();
    assert!(rb1.repairing, "D40d: B pulled A while A was catching up");
    assert!(b_cu.replay_answered(a_id), "D40d: A answered on B by whole pull (before fallback)");

    // Tick both: floor files are removed, while neither marker clears by dominance (no counting peer)!
    let a_reached = [Reached {
        node: b_id,
        servable: b.engine.version_vector().unwrap(),
        witnessed: b.engine.witnessed_vector().unwrap(),
        facts: Some(Arc::clone(&b_facts)),
    }];
    let b_reached = [Reached {
        node: a_id,
        servable: a.engine.version_vector().unwrap(),
        witnessed: a.engine.witnessed_vector().unwrap(),
        facts: Some(Arc::clone(&a_facts)),
    }];
    let a_marks = a_cu.marks_seen();
    let da = judge_catch_up_since(
        &a_cu,
        &a.engine,
        &a_stalls,
        Some(&a_members),
        &a_reached,
        None,
        a_marks,
        t_due + Duration::from_secs(1),
    );
    let b_marks = b_cu.marks_seen();
    let db = judge_catch_up_since(
        &b_cu,
        &b.engine,
        &b_stalls,
        Some(&b_members),
        &b_reached,
        None,
        b_marks,
        t_due + Duration::from_secs(1),
    );
    assert_eq!(da, crate::catchup::Decision::Kept, "D40d: A marker kept (no counting peer)");
    assert_eq!(db, crate::catchup::Decision::Kept, "D40d: B marker kept (no counting peer)");
    assert!(!a_cu.replay_armed() && !b_cu.replay_armed(), "D40d: both replays settled");
    assert!(
        !a_marker.path().join(REPLAY_FLOOR_FILE).exists()
            && !b_marker.path().join(REPLAY_FLOOR_FILE).exists(),
        "D40d: both floor files removed"
    );
}

/// D40e (all 4 legs) + D40f(b):
/// - Leg 1: inbound-only peer, NO further refusal arrives after the first -> ticked past wait +
///   wait -> given up with WARN naming peer & residual, settle removes floor.
/// - Leg 2: dialable peer whose G pull waits behind another peer's pull longer than a wait ->
///   NOT given up, and starts once the other pull finishes.
/// - Leg 3 (+ D40f(b)): dialable until pull fails, then never contacted/dialled again -> cools
///   by time, re-arms clock after cooldown, then gives up after one more wait with WARN.
/// - Leg 4: clock ACCUMULATES across two pauses of another peer's pull (each stretch < wait,
///   total >= wait -> given up).
#[tokio::test]
async fn d40e_and_d40f_b_inbound_unstarted_fallback_all_four_legs() {
    let wait = Duration::from_secs(120);
    let cd = Duration::from_secs(600);

    // --- Leg 1: inbound-only, NO further refusal arrives -> deadline read on tick!
    with_warn_capture(|lines| {
        let dir = tempfile::tempdir().unwrap();
        let cu = CatchUp::open(dir.path(), wait);
        cu.arm_replay(Hlc::new(10, 0), None).unwrap();
        let peer_in = NodeId::generate();
        let t0 = Instant::now();
        // Single inbound refusal at t0; NO further refusal ever arrives!
        assert_eq!(cu.replay_beyond_horizon(peer_in, t0), Horizon::First);
        let mut stalls = PeerStalls::new();
        stalls.set_catch_up(Some(Arc::clone(&cu)));

        // Ticked inside wait: still owes.
        assert!(stalls.tick_third_door_g(&cu, t0 + wait / 2).is_empty());
        assert!(!cu.replay_answered(peer_in));

        // Ticked at t0 + wait: becomes due, still owes (needs one more wait).
        assert!(stalls.tick_third_door_g(&cu, t0 + wait).is_empty());
        assert!(!cu.replay_answered(peer_in), "D40e leg 1: still owes through second wait");

        // Ticked just before 2*wait: still owes.
        assert!(stalls.tick_third_door_g(&cu, t0 + wait * 2 - Duration::from_secs(1)).is_empty());
        assert!(!cu.replay_answered(peer_in));

        // Ticked at 2*wait: given up on with WARN naming peer and residual!
        let given_up = stalls.tick_third_door_g(&cu, t0 + wait * 2);
        assert_eq!(given_up, vec![peer_in], "D40e leg 1: fallback gave up at 2*wait");
        assert!(cu.replay_answered(peer_in));

        let p_str = peer_in.to_string();
        let warned = lines.lock().unwrap().iter().any(|(lvl, msg)| {
            *lvl == Level::WARN && msg.contains(&p_str) && msg.contains("will not be read back")
        });
        assert!(warned, "D40e leg 1: WARN names peer and residual");

        // Settle removes floor file once no other peer owes.
        cu.replay_note_members(&ReplayTick {
            me: NodeId::generate(),
            members: None,
            reached: &[Reached {
                node: peer_in,
                servable: VersionVector::new(),
                witnessed: VersionVector::new(),
                facts: None,
            }],
            expected_members: None,
            now: t0 + wait * 2,
        });
        cu.replay_settle();
        assert!(!cu.replay_armed() && !dir.path().join(REPLAY_FLOOR_FILE).exists());
    });

    // --- Leg 2: dialable peer waiting behind another peer's active pull > wait -> NOT given up!
    {
        let dir = tempfile::tempdir().unwrap();
        let cu = CatchUp::open(dir.path(), wait);
        cu.arm_replay(Hlc::new(10, 0), None).unwrap();
        let peer_other = NodeId::generate();
        let peer_g = NodeId::generate();
        let t0 = Instant::now();
        let mut stalls = PeerStalls::new();
        stalls.set_catch_up(Some(Arc::clone(&cu)));

        // Another peer holds the active gate from t0 through t0 + 3*wait!
        stalls.whole_pull_gate_mut().enqueue(peer_other, PlannedPullKind::Register, []);
        assert!(stalls.whole_pull_gate_mut().take_gate_for_first_page(
            peer_other,
            PlannedPullKind::Register,
            t0
        ));
        assert_eq!(cu.replay_beyond_horizon(peer_g, t0), Horizon::First);

        // Tick at t0 + wait, t0 + 2*wait, t0 + 3*wait while peer_other holds the gate -> NEVER given up!
        for mult in [1u32, 2, 3] {
            let now = t0 + wait * mult;
            assert!(
                stalls.tick_third_door_g(&cu, now).is_empty(),
                "D40e leg 2: waiting behind another pull must NOT accumulate clock (mult={mult})"
            );
            assert!(!cu.replay_answered(peer_g));
        }

        // Once peer_other finishes at t0 + 3*wait, peer_g can start immediately!
        let t_free = t0 + wait * 3;
        stalls.whole_pull_gate_mut().complete_active_at(peer_other, t_free);
        stalls.set_hold_clock_for_test(Some(t_free));
        assert_eq!(
            stalls.repair_due(peer_g, false),
            Some((CollectionId(0), Repair::ReplayBeyondHorizon)),
            "D40e leg 2: peer_g starts once other pull ends"
        );
    }

    // --- Leg 3 (+ D40f(b)): dialable until pull fails -> cools by time -> undialable -> given up!
    with_warn_capture(|lines| {
        let dir = tempfile::tempdir().unwrap();
        let cu = CatchUp::open(dir.path(), wait);
        cu.arm_replay(Hlc::new(10, 0), None).unwrap();
        let peer_g = NodeId::generate();
        let t0 = Instant::now();
        let mut stalls = PeerStalls::new();
        stalls.set_catch_up(Some(Arc::clone(&cu)));
        stalls.set_register_repair_cooldown(cd);

        assert_eq!(cu.replay_beyond_horizon(peer_g, t0), Horizon::First);
        assert!(stalls.tick_third_door_g(&cu, t0 + wait).is_empty());
        // Peer IS dialable on attempt 1: takes the gate and fails at t_fail!
        let t_fail = t0 + wait + Duration::from_secs(5);
        assert!(stalls.whole_pull_gate_mut().take_gate_for_first_page(
            peer_g,
            PlannedPullKind::ReplayBeyondHorizon,
            t_fail
        ));
        stalls.whole_pull_gate_mut().fail_active(peer_g, t_fail);
        assert!(!cu.record_horizon_strike(peer_g, "fault"));

        // Inside cooldown (no contact at all): NOT given up!
        assert!(stalls.tick_third_door_g(&cu, t_fail + cd - Duration::from_secs(1)).is_empty());
        assert!(!cu.replay_answered(peer_g));

        // Cooldown ends by time at t_fail + cd; still under one wait -> NOT given up yet!
        assert!(
            stalls.tick_third_door_g(&cu, t_fail + cd + wait - Duration::from_secs(1)).is_empty()
        );
        assert!(!cu.replay_answered(peer_g));

        // One wait past cooldown end (still undialed, no contact): given up!
        let given_up = stalls.tick_third_door_g(&cu, t_fail + cd + wait);
        assert_eq!(given_up, vec![peer_g], "D40e leg 3 / D40f(b): re-armed clock gave up");
        assert!(cu.replay_answered(peer_g));
        let p_str = peer_g.to_string();
        assert!(lines.lock().unwrap().iter().any(|(l, m)| *l == Level::WARN && m.contains(&p_str)));
    });

    // --- Leg 4: clock ACCUMULATES across two pauses (each stretch < wait, sum >= wait)!
    {
        let dir = tempfile::tempdir().unwrap();
        let cu = CatchUp::open(dir.path(), wait);
        cu.arm_replay(Hlc::new(10, 0), None).unwrap();
        let peer_g = NodeId::generate();
        let other1 = NodeId::generate();
        let other2 = NodeId::generate();
        let t0 = Instant::now();
        let mut stalls = PeerStalls::new();
        stalls.set_catch_up(Some(Arc::clone(&cu)));

        assert_eq!(cu.replay_beyond_horizon(peer_g, t0), Horizon::First);
        // Becomes due at t1 = t0 + 120s.
        let t1 = t0 + wait;
        assert!(stalls.tick_third_door_g(&cu, t1).is_empty());

        // Stretch 1: 50s (< 120s) guard-allowed, then pause 1 by other1 for 300s.
        let t2 = t1 + Duration::from_secs(50);
        stalls.whole_pull_gate_mut().enqueue(other1, PlannedPullKind::Register, []);
        assert!(stalls.whole_pull_gate_mut().take_gate_for_first_page(
            other1,
            PlannedPullKind::Register,
            t2
        ));
        let t3 = t2 + Duration::from_secs(300);
        assert!(stalls.tick_third_door_g(&cu, t3).is_empty(), "paused during other1");
        stalls.whole_pull_gate_mut().complete_active_at(other1, t3);

        // Stretch 2: 50s (< 120s, cumulative 100s < 120s), then pause 2 by other2 for 300s.
        let t4 = t3 + Duration::from_secs(50);
        assert!(stalls.tick_third_door_g(&cu, t4).is_empty(), "cumulative 100s < 120s");
        stalls.whole_pull_gate_mut().enqueue(other2, PlannedPullKind::Register, []);
        assert!(stalls.whole_pull_gate_mut().take_gate_for_first_page(
            other2,
            PlannedPullKind::Register,
            t4
        ));
        let t5 = t4 + Duration::from_secs(300);
        assert!(stalls.tick_third_door_g(&cu, t5).is_empty(), "paused during other2");
        stalls.whole_pull_gate_mut().complete_active_at(other2, t5);

        // Stretch 3: 25s (< 120s, cumulative 125s >= 120s) -> GIVEN UP!
        let t6 = t5 + Duration::from_secs(25);
        let given_up = stalls.tick_third_door_g(&cu, t6);
        assert_eq!(
            given_up,
            vec![peer_g],
            "D40e leg 4: accumulated guard-allowed time (50 + 50 + 25 = 125s >= 120s) gave up"
        );
        assert!(cu.replay_answered(peer_g));
    }
}

/// D40g (all legs) + QE-5:
/// - (a) + QE-5: 3 H-counted failures with pages stored and replay refused again meanwhile ->
///   gives up on 3rd strike, ONE WARN naming peer and last cause, dead cursor dropped on next
///   `forget_dead_whole_cursors` check, `by_refusal` never turned!
/// - (b) 3 own failures (`Local` / `Stopping`) -> 0 strikes, NO give-up.
/// - (c) Restart after 2 strikes resets strike count to 0.
/// - (d) 3 each of R-1 release, join restart, moot drop, served-page drop -> 0 strikes, NO give-up.
#[tokio::test]
async fn d40g_and_qe5_three_strikes_own_failures_and_non_strikes() {
    let wait = Duration::from_secs(60);
    let cd = Duration::from_secs(600);

    // --- Leg (a) + QE-5: 3 H-counted failures with pages stored -> give up + WARN + cursor gone!
    {
        let w = make_lost_refusing_world(wait, 600).await;
        let h_id = w.holder.engine.node_id();
        let members = Members::default();
        members.insert_for_test(w.holder.addr, h_id);

        let t0 = Instant::now();
        let mut stalls = PeerStalls::new();
        stalls.set_catch_up(Some(Arc::clone(&w.catch_up)));
        stalls.set_members(Some(members.clone()));
        stalls.set_register_repair_cooldown(cd);
        stalls.set_hold_clock_for_test(Some(t0));

        // Initial refusal at t0.
        run_round(&w.member, &w.holder, Some(&members), &mut stalls).await.unwrap();

        let _not_alone = a_second_dispatcher();
        let capture = WarnCapture::default();
        let lines = Arc::clone(&capture.0);
        let sub = tracing_subscriber::registry().with(capture);
        let _disp = tracing::subscriber::set_default(sub);

        let mut now = t0 + wait;
        for strike in 1..=3u32 {
            stalls.set_hold_clock_for_test(Some(now));
            // On strike 1, serve 1 page then fault page 2 so a cursor IS stored on disk (QE-5!).
            // On strikes 2 & 3, fault immediately on resume (after replay refuses again meanwhile!).
            let pages_ok = if strike == 1 { 1 } else { 0 };
            let _fault = PagesThenFaults::of(h_id, pages_ok);
            let res = run_round(&w.member, &w.holder, Some(&members), &mut stalls).await;
            assert!(res.is_err(), "D40g(a) premise: strike {strike} failed on faulted page");
            drop(_fault);
            if strike < 3 {
                assert_eq!(w.catch_up.horizon_strikes_for_test(h_id), strike);
                assert!(!w.catch_up.replay_answered(h_id), "still owes at strike {strike}");
                now += cd;
            }
        }

        assert!(w.catch_up.replay_answered(h_id), "D40g(a): 3rd strike gave up on holder");
        assert!(
            w.member.engine.snapshot_progress_for(h_id).unwrap().is_some(),
            "QE-5 premise: cursor was stored on disk from strike 1's page"
        );
        assert!(
            !w.member
                .engine
                .snapshot_progress_for(h_id)
                .unwrap()
                .unwrap()
                .live_reasons()
                .by_refusal,
            "QE-5: replay refusals during G pull never turned by_refusal"
        );

        let h_str = h_id.to_string();
        let warn_count = lines
            .lock()
            .unwrap()
            .iter()
            .filter(|(lvl, msg)| {
                *lvl == Level::WARN
                    && msg.contains(&h_str)
                    && msg.contains("three whole-database pulls")
                    && msg.contains("test's seam faults")
            })
            .count();
        assert_eq!(warn_count, 1, "D40g(a): exactly ONE WARN naming peer and last cause");

        // Next Q-E tick check drops the dead cursor!
        let owing = w.catch_up.replay_owing_peers().unwrap();
        assert!(!owing.contains(&h_id), "QE-5 premise: h_id no longer owes after 3rd strike");
        let forgotten =
            forget_dead_whole_cursors(&w.member.engine, &mut stalls, Some(&owing), true);
        assert_eq!(forgotten, vec![h_id], "QE-5: cursor dropped on next tick check");
        assert!(w.member.engine.snapshot_progress_for(h_id).unwrap().is_none());
    }

    // --- Leg (b): 3 own failures (Local / Stopping) -> 0 strikes, NO give-up!
    {
        let dir = tempfile::tempdir().unwrap();
        let cu = CatchUp::open(dir.path(), wait);
        cu.arm_replay(Hlc::new(10, 0), None).unwrap();
        let peer = NodeId::generate();
        let peer_addr: SocketAddr = "127.0.0.1:41001".parse().unwrap();
        let t0 = Instant::now();
        assert_eq!(cu.replay_beyond_horizon(peer, t0), Horizon::First);
        assert_eq!(cu.replay_beyond_horizon(peer, t0 + wait), Horizon::PlanStatePull);

        let mut stalls = PeerStalls::new();
        stalls.set_catch_up(Some(Arc::clone(&cu)));
        stalls.set_hold_clock_for_test(Some(t0 + wait));
        stalls.sync_replay_beyond_horizon_plans(&cu);
        assert!(stalls.whole_pull_gate_mut().take_gate_for_first_page(
            peer,
            PlannedPullKind::ReplayBeyondHorizon,
            t0 + wait
        ));
        stalls.hold_a_pull_for_test(peer, None);

        for err in [
            ProtocolError::Local("disk full".into()),
            ProtocolError::Stopping("shutdown".into()),
            ProtocolError::Local("io error here".into()),
        ] {
            stalls.note_a_round_for_test(Some(peer), true);
            stalls.round_ended(peer_addr, None, &Err(err));
        }
        assert_eq!(cu.horizon_strikes_for_test(peer), 0, "D40g(b): own failures are NOT strikes");
        assert!(!cu.replay_answered(peer), "D40g(b): no give-up on own failures");
    }

    // --- Leg (c): restart after 2 strikes resets strike count to 0 (stated limit).
    {
        let dir = tempfile::tempdir().unwrap();
        let cu1 = CatchUp::open(dir.path(), wait);
        cu1.arm_replay(Hlc::new(10, 0), None).unwrap();
        let peer = NodeId::generate();
        let t0 = Instant::now();
        cu1.replay_beyond_horizon(peer, t0);
        cu1.replay_beyond_horizon(peer, t0 + wait);
        assert!(!cu1.record_horizon_strike(peer, "fault 1"));
        assert!(!cu1.record_horizon_strike(peer, "fault 2"));
        assert_eq!(cu1.horizon_strikes_for_test(peer), 2);
        drop(cu1);

        let cu2 = CatchUp::open(dir.path(), wait);
        cu2.arm_replay(Hlc::new(10, 0), None).unwrap();
        assert_eq!(
            cu2.horizon_strikes_for_test(peer),
            0,
            "D40g(c): strike count resets on restart"
        );
    }

    // --- Leg (d): 3 each of R-1 release, join restart, moot drop, served-page drop -> 0 strikes!
    {
        let dir = tempfile::tempdir().unwrap();
        let cu = CatchUp::open(dir.path(), wait);
        cu.arm_replay(Hlc::new(10, 0), None).unwrap();
        let peer = NodeId::generate();
        let peer_addr: SocketAddr = "127.0.0.1:41002".parse().unwrap();
        let mut now = Instant::now();
        cu.replay_beyond_horizon(peer, now);
        now += wait;
        cu.replay_beyond_horizon(peer, now);

        let mut stalls = PeerStalls::new();
        stalls.set_catch_up(Some(Arc::clone(&cu)));
        stalls.set_register_repair_cooldown(cd);
        stalls.set_hold_clock_for_test(Some(now));
        stalls.sync_replay_beyond_horizon_plans(&cu);

        // (i) 3 R-1 releases -> 0 strikes!
        for _ in 0..3 {
            stalls.set_hold_clock_for_test(Some(now));
            assert!(stalls.whole_pull_gate_mut().take_gate_for_first_page(
                peer,
                PlannedPullKind::ReplayBeyondHorizon,
                now
            ));
            stalls.hold_a_pull_for_test(peer, None);
            // Record a clean H-attributed round so R-1's debug_assert holds, then idle past wait!
            now += Duration::from_secs(1);
            stalls.set_hold_clock_for_test(Some(now));
            stalls.note_a_round_for_test(Some(peer), false);
            stalls.round_ended(peer_addr, None, &Ok(kimmy_storage::SyncOutcome::default()));
            now += wait + Duration::from_secs(2);
            stalls.set_hold_clock_for_test(Some(now));
            let released = stalls.check_r1_release(wait);
            assert!(released.is_some(), "D40g(d)(i) premise: R-1 released active G pull");
            now += cd;
        }
        assert_eq!(cu.horizon_strikes_for_test(peer), 0, "D40g(d)(i): R-1 release is NOT a strike");
        assert!(!cu.replay_answered(peer));

        // (ii) 3 join restarts (cursor moved without failure) -> 0 strikes!
        stalls.set_hold_clock_for_test(Some(now));
        assert!(stalls.whole_pull_gate_mut().take_gate_for_first_page(
            peer,
            PlannedPullKind::ReplayBeyondHorizon,
            now
        ));
        stalls.hold_a_pull_for_test(peer, None);
        for _ in 0..3 {
            now += Duration::from_secs(1);
            stalls.set_hold_clock_for_test(Some(now));
            stalls.move_pull_for_test(peer);
            stalls.note_a_round_for_test(Some(peer), true);
            stalls.round_ended(peer_addr, None, &Ok(kimmy_storage::SyncOutcome::default()));
        }
        assert_eq!(
            cu.horizon_strikes_for_test(peer),
            0,
            "D40g(d)(ii): join restart is NOT a strike"
        );
        assert!(!cu.replay_answered(peer));

        // (iii) 3 moot cursor drops -> 0 strikes!
        for _ in 0..3 {
            stalls.hold_a_pull_for_test(peer, None);
            stalls.forget_whole_pull_in_memory(peer);
        }
        assert_eq!(cu.horizon_strikes_for_test(peer), 0, "D40g(d)(iii): moot drop is NOT a strike");
        assert!(!cu.replay_answered(peer));

        // (iv) 3 unbegun served-page drops -> 0 strikes!
        // Free `peer`'s active hold from (ii) so `peer2` can be planned on the free gate.
        stalls.whole_pull_gate_mut().complete_active_at(peer, now);
        let me = NodeId::generate();
        let peer2 = NodeId::generate();
        for i in 1..=3u64 {
            cu.replay_beyond_horizon(peer2, now);
            now += wait;
            cu.replay_beyond_horizon(peer2, now);
            stalls.set_hold_clock_for_test(Some(now));
            stalls.sync_replay_beyond_horizon_plans(&cu);
            assert_eq!(
                stalls.repair_due(peer2, false),
                Some((CollectionId(0), Repair::ReplayBeyondHorizon))
            );
            cu.replay_advanced(
                peer2,
                Stamp::new(Hlc::new(100 + i, 0), me, kimmy_core::Epoch::ZERO),
            );
            stalls.sync_replay_beyond_horizon_plans(&cu);
            assert_eq!(stalls.repair_due(peer2, false), None);
        }
        assert_eq!(
            cu.horizon_strikes_for_test(peer2),
            0,
            "D40g(d)(iv): served-page drop is NOT a strike"
        );
        assert!(!cu.replay_answered(peer2));
    }
}

/// D56: `cluster.divergence_repair = false` does NOT gate replay-beyond-horizon recovery — a peer refusing the
/// replay past the catch-up wait still triggers G's whole-database pull and heals!
#[tokio::test]
async fn d56_g_not_gated_by_divergence_repair_switch() {
    let wait = Duration::from_secs(60);
    let w = make_lost_refusing_world(wait, 0).await;
    let h_id = w.holder.engine.node_id();
    let mut cfg = ReplicationConfig::new(Vec::new(), SECRET.to_string(), w.member.addr);
    cfg.divergence_repair = false;
    cfg.catch_up = Some(Arc::clone(&w.catch_up));
    assert!(!cfg.divergence_repair, "D56 premise: cluster.divergence_repair is OFF");

    let t0 = Instant::now();
    let mut stalls = PeerStalls::new();
    stalls.set_catch_up(Some(Arc::clone(&w.catch_up)));
    stalls.set_hold_clock_for_test(Some(t0));

    // Initial refusal at t0.
    run_round(&w.member, &w.holder, None, &mut stalls).await.unwrap();
    assert!(!w.catch_up.replay_answered(h_id));

    // Past wait with divergence_repair = false: tick plans G and G pull STILL runs!
    stalls.set_hold_clock_for_test(Some(t0 + wait));
    assert!(tick_third_door_g_for_config(&mut stalls, &cfg, t0 + wait).is_empty());
    assert_eq!(
        stalls.repair_due(h_id, false),
        Some((CollectionId(0), Repair::ReplayBeyondHorizon)),
        "D56: G pull planned even with cluster.divergence_repair = false"
    );
    let r = run_round(&w.member, &w.holder, None, &mut stalls).await.unwrap();
    assert!(r.repairing, "D56: G pull ran despite divergence_repair = false");
    assert!(w.catch_up.replay_answered(h_id), "D56: holder answered");
    let m_orders = w.member.engine.get_collection(DB, "orders").unwrap();
    assert!(
        w.member.engine.get(&m_orders, &DocId::String("lost_0".into())).unwrap().is_some(),
        "D56: lost write recovered with divergence_repair = false"
    );
}
