//! Clusters in which every member holds an oplog entry that no frame can hold (ADR-311), over the real replication loop:
//! each of them can give the others what it holds only by a snapshot of the whole database, and a member that takes one
//! answers no client. At every moment one member still does, and in the end all have everything and none is marked.

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use bson::{Document, doc};
use kimmy_cluster::catchup::CatchUp;
use kimmy_cluster::transport::serve_with;
use kimmy_cluster::{Facts, Members, ReplicationConfig, SeedSource, replicate};
use kimmy_core::{DocId, MergePolicy};
use kimmy_storage::{Engine, WalkScope};
use tokio::net::TcpListener;

const SECRET: &str = "a-shared-cluster-secret";
const SMALL: i64 = 2_000;

struct Member {
    engine: Arc<Engine>,
    catch_up: Arc<CatchUp>,
    members: Members,
    addr: SocketAddr,
    listener: Option<TcpListener>,
    _dir: tempfile::TempDir,
}

/// A member's store as it was before a client's write was held to what can be sent: a document of 72 MB of state, and
/// small ones from before and after it. With `deleted`, that document is gone already.
async fn a_holder(n: usize, deleted: bool) -> Member {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    let engine = Engine::open(&path).unwrap();
    let small = engine.create_collection("shop", &format!("small{n}")).unwrap();
    let documents = |from: i64| (from..from + SMALL / 2).map(|i| doc! { "_id": i }).collect();
    engine.insert_many(&small, documents(0)).unwrap();
    let big = engine
        .create_collection_with_policy("shop", &format!("big{n}"), MergePolicy::Field, None)
        .unwrap();
    let numbers: Document = (0..99).map(|i| (format!("f{i}"), 1i32.into())).collect();
    engine.lift_admission_caps_for_test();
    engine.insert(&big, doc! { "_id": 1i64, "n".repeat(240_000): numbers }).unwrap();
    engine.insert(&big, doc! { "_id": 2i64 }).unwrap();
    engine.insert_many(&small, documents(SMALL / 2)).unwrap();
    if deleted {
        assert!(engine.delete(&big, &DocId::Int64(1)).unwrap());
    }
    drop(engine);

    let engine = Arc::new(Engine::open(&path).unwrap());
    let catch_up = CatchUp::open(dir.path(), Duration::from_secs(120));
    let members = Members::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let block = Arc::clone(&catch_up);
    members.set_facts_source(Arc::new(move || {
        let standing = block.standing();
        Facts {
            boot: vec![n as u8 + 1; 16],
            catching_up: standing.catching_up,
            catching_up_reason: standing.reason,
            in_place: Some(standing.in_place),
            ..Facts::default()
        }
    }));
    members.set_catch_up(Arc::clone(&catch_up));
    Member { engine, catch_up, members, addr, listener: Some(listener), _dir: dir }
}

impl Member {
    /// It serves its peers and pulls from them, and each of `all` knows it and is known to it.
    fn start(&mut self, all: &[(SocketAddr, kimmy_core::NodeId, Members)]) {
        for (addr, node, members) in all.iter().filter(|(addr, ..)| *addr != self.addr) {
            self.members.insert_for_test(*addr, *node);
            members.insert_for_test(self.addr, self.engine.node_id());
        }
        let tls = Arc::new(kimmy_cluster::tls::ClusterTls::new().unwrap());
        tokio::spawn(serve_with(
            Arc::clone(&self.engine),
            self.listener.take().unwrap(),
            SECRET.into(),
            None,
            None,
            None,
            tls,
            Some(self.members.clone()),
        ));
        let mut config =
            ReplicationConfig::new(vec![SeedSource::Static(Vec::new())], SECRET.into(), self.addr);
        config.sync_interval = Duration::from_millis(100);
        config.members = Some(self.members.clone());
        config.catch_up = Some(Arc::clone(&self.catch_up));
        tokio::spawn(replicate(Arc::clone(&self.engine), config));
    }

    /// Whether it holds every document of `n` members, and not those that were deleted.
    fn has_everything(&self, n: usize) -> bool {
        (0..n).all(|of| {
            let small = self.engine.get_collection("shop", &format!("small{of}"));
            let big = self.engine.get_collection("shop", &format!("big{of}"));
            let (Ok(small), Ok(big)) = (small, big) else { return false };
            self.engine.count(&small, WalkScope::Request).unwrap() == SMALL as u64
                && self.engine.count(&big, WalkScope::Request).unwrap() == 1
        })
    }
}

/// Whether every member was catching up at one moment, looked at all the time until this is dropped.
struct Watch(Arc<AtomicBool>, Arc<AtomicBool>);

impl Watch {
    fn over(members: &[Member]) -> Self {
        let marks: Vec<_> = members.iter().map(|m| Arc::clone(&m.catch_up)).collect();
        let (seen, stop) = <(Arc<AtomicBool>, Arc<AtomicBool>)>::default();
        let watch = Watch(Arc::clone(&seen), Arc::clone(&stop));
        std::thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                // Twice, so that all were at the moment between.
                if (0..2).all(|_| marks.iter().all(|mark| mark.is_set())) {
                    seen.store(true, Ordering::SeqCst);
                }
                std::thread::sleep(Duration::from_micros(200));
            }
        });
        watch
    }

    fn saw_all_catching_up(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        self.1.store(true, Ordering::SeqCst);
    }
}

/// Until every member has everything and none is catching up. Returns how many of them ever were.
async fn all_agree(members: &[Member], watch: &Watch) -> usize {
    let deadline = Instant::now() + Duration::from_secs(150);
    let mut marked = BTreeSet::new();
    loop {
        assert!(!watch.saw_all_catching_up(), "no member answered a client");
        marked.extend((0..members.len()).filter(|m| members[*m].catch_up.is_set()));
        let done = |m: &Member| !m.catch_up.is_set() && m.has_everything(members.len());
        if members.iter().all(done) {
            return marked.len();
        }
        assert!(
            Instant::now() < deadline,
            "marked {:?}, with everything {:?}",
            members.iter().map(|m| m.catch_up.is_set()).collect::<Vec<_>>(),
            members.iter().map(|m| m.has_everything(members.len())).collect::<Vec<_>>()
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn cluster(n: usize, deleted: bool) -> Vec<Member> {
    let mut members = Vec::new();
    for i in 0..n {
        members.push(a_holder(i, deleted).await);
    }
    members
}

fn known(members: &[Member]) -> Vec<(SocketAddr, kimmy_core::NodeId, Members)> {
    members.iter().map(|m| (m.addr, m.engine.node_id(), m.members.clone())).collect()
}

/// The documents are deleted while the members run, and nobody has anything of the others until then.
async fn each_holds_one(n: usize) {
    let mut members = cluster(n, false).await;
    let all = known(&members);
    for member in &mut members {
        member.start(&all);
    }
    let watch = Watch::over(&members);
    while members.iter().any(|m| m.engine.unsendable() == 0) {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(members.iter().all(|m| !m.catch_up.is_set()), "nothing to take a snapshot for yet");
    for (i, member) in members.iter().enumerate() {
        let big = member.engine.get_collection("shop", &format!("big{i}")).unwrap();
        assert!(member.engine.delete(&big, &DocId::Int64(1)).unwrap());
    }
    assert_eq!(all_agree(&members, &watch).await, n, "each of them took a snapshot");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_members_that_each_hold_an_entry_no_frame_holds_get_everything_and_one_always_answers()
{
    each_holds_one(2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_members_that_each_hold_an_entry_no_frame_holds_get_everything_and_one_always_answers()
 {
    each_holds_one(3).await;
}

/// The documents were deleted before, and the members start one after the other. One writes all the time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn members_whose_documents_are_deleted_already_get_everything_as_they_start() {
    let mut members = cluster(3, true).await;
    let watch = Watch::over(&members);
    let all = known(&members);
    let stop = Arc::new(AtomicBool::new(false));
    let writer = std::thread::spawn({
        let (engine, stop) = (Arc::clone(&members[0].engine), Arc::clone(&stop));
        move || {
            let c = engine.create_collection("shop", "later").unwrap();
            let mut i = 0i64;
            while !stop.load(Ordering::SeqCst) {
                engine.insert(&c, doc! { "_id": i }).unwrap();
                i += 1;
                std::thread::sleep(Duration::from_millis(2));
            }
            i as u64
        }
    });
    for i in 0..members.len() {
        members[i].start(&all[..=i]);
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    all_agree(&members, &watch).await;
    stop.store(true, Ordering::SeqCst);
    let written = writer.join().unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    let later = |m: &Member| {
        let c = m.engine.get_collection("shop", "later");
        c.map_or(0, |c| m.engine.count(&c, WalkScope::Request).unwrap())
    };
    while members.iter().any(|m| later(m) < written || m.catch_up.is_set()) {
        assert!(!watch.saw_all_catching_up() && Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
