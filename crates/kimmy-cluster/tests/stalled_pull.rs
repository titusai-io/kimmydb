//! The marker a stalled whole-database pull holds (ADR-202), over the real replication loop.
//!
//! Real SWIM over UDP, the real loop, real cluster listeners. A advertises a TCP proxy as its
//! cluster address; the proxy cuts the first connection after a number of bytes from A, and then
//! refuses, or cuts every later connection before a page can arrive. SWIM goes on listing A.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bson::doc;
use kimmy_cluster::catchup::{CatchUp, UnknownCause};
use kimmy_cluster::transport::{PeerStalls, serve_with, sync_once_with};
use kimmy_cluster::{Members, ReplicationConfig, RoundReport, SeedFeed, SeedSource, replicate};
use kimmy_core::NodeId;
use kimmy_storage::Engine;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::task::JoinHandle;

const SECRET: &str = "a-shared-test-secret";
const DOCS: i64 = 3000;
const WAIT: Duration = Duration::from_secs(2);
/// Above everything a round says before a snapshot, and between one page of 512 documents and two.
const FIRST_LIMIT: usize = 900_000;
/// Below one page: no later page arrives whole.
const LATER_LIMIT: usize = 200_000;

struct Store {
    engine: Arc<Engine>,
    _dir: tempfile::TempDir,
}

fn store() -> Store {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    Store { engine, _dir: dir }
}

/// A TCP listener and a UDP socket on one port number.
async fn both_on_one_port() -> (TcpListener, UdpSocket, SocketAddr) {
    for _ in 0..50 {
        let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = tcp.local_addr().unwrap();
        if let Ok(udp) = UdpSocket::bind(addr).await {
            return (tcp, udp, addr);
        }
    }
    panic!("no port free for both");
}

struct Swim {
    members: Members,
    announce: tokio::sync::mpsc::Sender<SocketAddr>,
    _task: JoinHandle<()>,
    _dir: tempfile::TempDir,
}

fn swim(udp: UdpSocket, cluster: SocketAddr, node: NodeId) -> Swim {
    swim_in(udp, cluster, node, tempfile::tempdir().unwrap())
}

/// [`swim`] with its incarnation kept in `dir`, as a node's is in its data directory.
fn swim_in(udp: UdpSocket, cluster: SocketAddr, node: NodeId, dir: tempfile::TempDir) -> Swim {
    let members = Members::default();
    let (announce, feed) = SeedFeed::channel();
    let incarnation = kimmy_cluster::membership::IncarnationFile::begin(dir.path());
    let task = tokio::spawn(kimmy_cluster::membership::run(
        udp,
        cluster,
        node,
        incarnation,
        SECRET.to_string(),
        members.clone(),
        feed,
        kimmy_task::Shutdown::new(),
    ));
    Swim { members, announce, _task: task, _dir: dir }
}

fn serving(engine: &Arc<Engine>, listener: TcpListener, members: Members) -> JoinHandle<()> {
    let tls = Arc::new(kimmy_cluster::tls::ClusterTls::new().expect("cluster TLS"));
    tokio::spawn(serve_with(
        Arc::clone(engine),
        listener,
        SECRET.to_string(),
        None,
        None,
        None,
        tls,
        Some(members),
    ))
}

#[derive(Clone, Copy, Debug)]
enum Cut {
    /// Cut the first connection A says more than [`FIRST_LIMIT`] bytes on, then stop listening.
    ThenRefuse,
    /// Cut the first such connection, and every later one at [`LATER_LIMIT`]; keep listening.
    EveryLater,
}

#[derive(Default)]
struct ProxyCount {
    cut: AtomicUsize,
}

fn proxy(listener: TcpListener, to: SocketAddr, cut: Cut) -> (Arc<ProxyCount>, JoinHandle<()>) {
    let count: Arc<ProxyCount> = Arc::default();
    let shared = Arc::clone(&count);
    let stop = Arc::new(tokio::sync::Notify::new());
    let task = tokio::spawn(async move {
        loop {
            let accepted = tokio::select! {
                accepted = listener.accept() => Some(accepted.unwrap()),
                () = stop.notified() => None,
            };
            let Some((mut near, _)) = accepted else {
                // The listener drops here: the cluster port refuses from now.
                drop(listener);
                return;
            };
            let count = Arc::clone(&shared);
            let stop = Arc::clone(&stop);
            tokio::spawn(async move {
                let Ok(mut far) = TcpStream::connect(to).await else { return };
                let limit = match (cut, count.cut.load(Ordering::SeqCst)) {
                    (_, 0) => Some(FIRST_LIMIT),
                    (Cut::EveryLater, _) => Some(LATER_LIMIT),
                    (Cut::ThenRefuse, _) => Some(0),
                };
                let (mut near_read, mut near_write) = near.split();
                let (mut far_read, mut far_write) = far.split();
                let up = tokio::io::copy(&mut near_read, &mut far_write);
                let down = async {
                    let mut said = 0usize;
                    let mut buffer = vec![0u8; 16 * 1024];
                    loop {
                        let n = far_read.read(&mut buffer).await.unwrap_or(0);
                        if n == 0 {
                            return false;
                        }
                        said += n;
                        if limit.is_some_and(|limit| said > limit) {
                            return true;
                        }
                        if near_write.write_all(&buffer[..n]).await.is_err() {
                            return false;
                        }
                    }
                };
                let was_cut = tokio::select! {
                    _ = up => false,
                    was_cut = down => was_cut,
                };
                if was_cut {
                    count.cut.fetch_add(1, Ordering::SeqCst);
                    if matches!(cut, Cut::ThenRefuse) {
                        stop.notify_one();
                    }
                }
            });
        }
    });
    (count, task)
}

fn pad() -> String {
    "x".repeat(1000)
}

async fn count_docs(engine: &Engine) -> u64 {
    match engine.get_collection("shop", "orders") {
        Ok(meta) => engine.count(&meta, kimmy_storage::WalkScope::Request).unwrap(),
        Err(_) => 0,
    }
}

/// A's stored pull as the store has it: (pages, complete, whole-database).
fn stored_pull(m: &Engine, a: NodeId) -> Option<(usize, bool, bool)> {
    m.snapshots_to_resume()
        .unwrap()
        .into_iter()
        .find(|(peer, _)| *peer == a)
        .map(|(_, p)| (p.pages(), p.is_complete(), p.scope().is_none()))
}

async fn until(what: &str, mut check: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !check() {
        assert!(Instant::now() < deadline, "timed out waiting for: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

struct World {
    a: Store,
    b: Store,
    m: Store,
    _a_swim: Swim,
    _b_swim: Option<Swim>,
    m_swim: Swim,
    proxy: Arc<ProxyCount>,
    a_cluster: SocketAddr,
    m_cluster: SocketAddr,
    marker_dir: tempfile::TempDir,
    _m_serving: JoinHandle<()>,
    _tasks: Vec<JoinHandle<()>>,
}

/// The replication loop, with every failed round counted. B serves whole and A alone fails, so
/// the count is of A's rounds.
fn replication(
    world: &World,
    catch_up: &Arc<CatchUp>,
    failed: &Arc<AtomicUsize>,
) -> JoinHandle<()> {
    let mut config = ReplicationConfig::new(
        vec![SeedSource::Static(vec![world.a_cluster])],
        SECRET.into(),
        world.m_cluster,
    );
    config.sync_interval = Duration::from_millis(100);
    config.discovery_interval = Duration::from_millis(100);
    config.members = Some(world.m_swim.members.clone());
    config.catch_up = Some(Arc::clone(catch_up));
    let failed = Arc::clone(failed);
    config.on_round = Some(Arc::new(move |report: RoundReport| {
        failed.fetch_add(report.failed, Ordering::SeqCst);
    }));
    tokio::spawn(replicate(Arc::clone(&world.m.engine), config))
}

/// A holds the documents and has collected its oplog; B took them all by entries before that, so it can
/// serve them by entries. M is empty. `a_writes_late`: A writes one more document after B has them and
/// collects again, so that A can serve no window to a member that has only what B has.
async fn world(cut: Cut, a_writes_late: bool) -> World {
    let a = store();
    let b = store();
    let m = store();
    a.engine.create_collection("shop", "orders").unwrap();
    let orders = a.engine.get_collection("shop", "orders").unwrap();
    let docs: Vec<_> = (0..DOCS).map(|i| doc! { "_id": i, "pad": pad() }).collect();
    a.engine.insert_many(&orders, docs).unwrap();

    let (a_proxy_listener, a_udp, a_cluster) = both_on_one_port().await;
    let a_real = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a_real_addr = a_real.local_addr().unwrap();

    let a_swim = swim(a_udp, a_cluster, a.engine.node_id());
    let mut tasks = vec![serving(&a.engine, a_real, a_swim.members.clone())];

    // B takes everything from A by entries, over A's real port, before A collects.
    let mut stalls = PeerStalls::new();
    for _ in 0..200 {
        sync_once_with(&b.engine, a_real_addr, SECRET, None, &mut stalls).await.unwrap();
        if count_docs(&b.engine).await == DOCS as u64 {
            break;
        }
    }
    assert_eq!(count_docs(&b.engine).await, DOCS as u64, "premise: B has A's documents");
    let collect = |engine: &Engine| {
        engine
            .collect_garbage_at(
                kimmy_storage::physical_now_ms() + 1_000_000_000,
                kimmy_storage::RetentionPolicy::new(0, u64::MAX),
            )
            .unwrap();
    };
    if a_writes_late {
        a.engine.insert(&orders, doc! { "_id": DOCS, "pad": "late" }).unwrap();
        // two, so that the late one is not the newest entry, which retention keeps
        a.engine.insert(&orders, doc! { "_id": DOCS + 1, "pad": "later" }).unwrap();
    }
    collect(&a.engine);

    let (proxy_count, proxy_task) = proxy(a_proxy_listener, a_real_addr, cut);
    tasks.push(proxy_task);

    let (m_listener, m_udp, m_cluster) = both_on_one_port().await;
    let m_swim = swim(m_udp, m_cluster, m.engine.node_id());
    let m_serving = serving(&m.engine, m_listener, m_swim.members.clone());
    m_swim.announce.send(a_cluster).await.unwrap();
    let a_node = a.engine.node_id();
    until("M's SWIM lists A", || m_swim.members.node_ids().contains(&a_node)).await;

    World {
        a,
        b,
        m,
        _a_swim: a_swim,
        _b_swim: None,
        m_swim,
        proxy: proxy_count,
        a_cluster,
        m_cluster,
        marker_dir: tempfile::tempdir().unwrap(),
        _m_serving: m_serving,
        _tasks: tasks,
    }
}

/// B starts serving and joins SWIM.
async fn start_b(world: &mut World) {
    let (listener, udp, cluster) = both_on_one_port().await;
    let b_swim = swim(udp, cluster, world.b.engine.node_id());
    world._tasks.push(serving(&world.b.engine, listener, b_swim.members.clone()));
    b_swim.announce.send(world.a_cluster).await.unwrap();
    world._b_swim = Some(b_swim);
    let b_node = world.b.engine.node_id();
    let members = world.m_swim.members.clone();
    until("M's SWIM lists B", || members.node_ids().contains(&b_node)).await;
}

/// To the point where M, part-way through A's whole pull, has everything B serves.
async fn caught_up_beside_a_pull_that_cannot_finish(
    cut: Cut,
    a_writes_late: bool,
) -> (World, Arc<CatchUp>, Arc<AtomicUsize>, JoinHandle<()>) {
    let mut world = world(cut, a_writes_late).await;
    let a_node = world.a.engine.node_id();
    let catch_up = CatchUp::open(world.marker_dir.path(), WAIT);
    let failed = Arc::new(AtomicUsize::new(0));
    let looping = replication(&world, &catch_up, &failed);
    {
        let proxy = Arc::clone(&world.proxy);
        let engine = Arc::clone(&world.m.engine);
        until("premise: a cut, with a stored pull of A that has a page", || {
            proxy.cut.load(Ordering::SeqCst) >= 1
                && stored_pull(&engine, a_node).is_some_and(|(pages, ..)| pages >= 1)
        })
        .await;
    }
    start_b(&mut world).await;
    let b_count = count_docs(&world.b.engine).await;
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let covers = world
            .m
            .engine
            .witnessed_vector()
            .unwrap()
            .covers(&world.b.engine.version_vector().unwrap());
        if covers && count_docs(&world.m.engine).await >= b_count {
            break;
        }
        assert!(Instant::now() < deadline, "premise: M catches up with B");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(catch_up.is_set(), "premise: marked");
    assert!(world.m_swim.members.node_ids().contains(&a_node), "premise: A is listed");
    (world, catch_up, failed, looping)
}

fn stalled(catch_up: &CatchUp) -> bool {
    catch_up.unknown_because(Instant::now()) == Some(UnknownCause::StalledSnapshot)
}

/// Wait for M to serve as `unknown (stalled_snapshot)`, which is the claim.
async fn serves_as_stalled(catch_up: &CatchUp) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !stalled(catch_up) {
        assert!(
            Instant::now() < deadline,
            "claim: M serves as unknown (stalled_snapshot); it reads set={} gated={}",
            catch_up.is_set(),
            catch_up.gated(Instant::now())
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A's cluster port refuses: the dials are the failed rounds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_whose_pull_peer_refuses_its_port_serves_as_unknown_stalled() {
    let (_world, catch_up, failed, looping) =
        caught_up_beside_a_pull_that_cannot_finish(Cut::ThenRefuse, false).await;
    serves_as_stalled(&catch_up).await;
    assert!(failed.load(Ordering::SeqCst) >= 1, "claim: a refused dial was a failed round");
    assert!(catch_up.is_set() && catch_up.holds_owner_work(), "claim: still marked");
    looping.abort();
}

/// A answers rounds and can serve M no window, and no later page arrives whole: once stalled,
/// M is not gated again by the attempts that follow.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_whose_later_pages_never_arrive_serves_as_unknown_and_stays_so() {
    let (_world, catch_up, failed, looping) =
        caught_up_beside_a_pull_that_cannot_finish(Cut::EveryLater, true).await;
    serves_as_stalled(&catch_up).await;
    let at_the_lapse = failed.load(Ordering::SeqCst);
    // Two more attempts, however far the back-off has put them.
    let deadline = Instant::now() + Duration::from_secs(150);
    while failed.load(Ordering::SeqCst) < at_the_lapse + 2 {
        assert!(Instant::now() < deadline, "premise: two more attempts are made");
        assert!(!catch_up.gated(Instant::now()), "claim: not gated again by an attempt");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(stalled(&catch_up), "claim: stalled still");
    looping.abort();
}
