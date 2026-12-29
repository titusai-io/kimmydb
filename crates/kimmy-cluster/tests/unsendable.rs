//! A member that holds an oplog entry no frame can hold (ADR-311): what it holds up, and that every member agrees again
//! once its document is deleted and retention has removed the entry.
//!
//! Such an entry is from before the limit on a client's write, so each test makes it with the limit lifted and then
//! opens the store again, where the limit holds.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bson::{Document, doc};
use kimmy_cluster::transport::{PeerStalls, serve_with, sync_once_with};
use kimmy_core::limits::MAX_SENT_BYTES;
use kimmy_core::{CollectionId, DocId, Error, Hlc, MergePolicy, OplogEntry};
use kimmy_storage::{CollectionMeta, Engine, StorageError, WalkScope};
use tokio::net::TcpListener;

const SECRET: &str = "a-shared-cluster-secret";

struct Node {
    engine: Arc<Engine>,
    addr: SocketAddr,
    serving: tokio::task::JoinHandle<()>,
    dir: tempfile::TempDir,
}

async fn node() -> Node {
    node_in(tempfile::tempdir().unwrap()).await
}

async fn node_in(dir: tempfile::TempDir) -> Node {
    let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let tls = Arc::new(kimmy_cluster::tls::ClusterTls::new().unwrap());
    let served = Arc::clone(&engine);
    let secret = SECRET.to_string();
    let serving = tokio::spawn(serve_with(served, listener, secret, None, None, None, tls, None));
    Node { engine, addr, serving, dir }
}

impl Node {
    /// The same store opened again: with the limits of a client's write, whatever was lifted before.
    async fn reopened(self) -> Node {
        let Node { engine, serving, dir, .. } = self;
        serving.abort();
        let _ = serving.await;
        while Arc::strong_count(&engine) > 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        drop(engine);
        node_in(dir).await
    }

    fn field_collection(&self, name: &str) -> CollectionMeta {
        self.engine.create_collection_with_policy("shop", name, MergePolicy::Field, None).unwrap()
    }

    fn collection(&self, name: &str) -> CollectionMeta {
        self.engine.get_collection("shop", name).unwrap()
    }

    fn holds(&self, name: &str, id: i64) -> bool {
        self.engine
            .get_collection("shop", name)
            .is_ok_and(|c| self.engine.get(&c, &DocId::Int64(id)).unwrap().is_some())
    }

    /// The bytes that the state and the body of the last write take in its oplog entry.
    fn last_sent(&self) -> usize {
        let last = self.entries().into_iter().next_back().unwrap();
        last.body.map_or(0, |b| b.len()) + last.meta.map_or(0, |m| m.len())
    }

    /// The whole log: a window for a peer ends by its bytes before the last of several large entries.
    fn entries(&self) -> Vec<OplogEntry> {
        self.engine.read_oplog_from(Hlc::ZERO, usize::MAX, WalkScope::Background).unwrap()
    }
}

/// `fields` numbers under one name of `name` bytes, and a string of `pad`. Its merge state has the name three times for
/// each of them, and the string once.
fn wide(id: i64, name: usize, fields: usize, pad: usize) -> Document {
    let numbers: Document = (0..fields).map(|i| (format!("f{i}"), 1i32.into())).collect();
    doc! { "_id": id, "n".repeat(name): numbers, "pad": "x".repeat(pad) }
}

/// 72 MB of state.
fn too_large(id: i64) -> Document {
    wide(id, 240_000, 99, 10)
}

async fn pull(into: &Node, from: &Node) -> Result<kimmy_storage::SyncOutcome, String> {
    let mut stalls = PeerStalls::new();
    let round = sync_once_with(&into.engine, from.addr, SECRET, None, &mut stalls).await;
    round.map_err(|e| e.to_string())
}

/// Whether `into` finds what `from` holds of `collection` equal, by the digest each has.
async fn equal(into: &Node, from: &Node, collection: CollectionId) -> bool {
    let mut stalls = PeerStalls::new();
    // The first contact only asks whether the peer answers digests.
    sync_once_with(&into.engine, from.addr, SECRET, None, &mut stalls).await.unwrap();
    let round = sync_once_with(&into.engine, from.addr, SECRET, None, &mut stalls).await.unwrap();
    let digest = round.digest.expect("asked in full");
    let verdict = digest.verdicts.iter().find(|v| v.collection == collection).expect("asked about");
    match verdict.outcome {
        kimmy_storage::DigestOutcome::Compared { equal, .. } => equal,
        ref other => panic!("not compared: {other:?}"),
    }
}

/// A member with a document in each of two collections, and in `big` one more that no frame holds, written before the
/// document 2 of `orders`.
async fn a_stuck_member(big: Document) -> Node {
    let a = node().await;
    let c = a.field_collection("big");
    let orders = a.field_collection("orders");
    a.engine.insert(&c, doc! { "_id": 7i64, "v": 1 }).unwrap();
    a.engine.insert(&orders, doc! { "_id": 1i64 }).unwrap();
    a.engine.lift_admission_caps_for_test();
    a.engine.insert(&c, big).unwrap();
    assert!(a.last_sent() > 63 * 1024 * 1024, "premise: {} bytes", a.last_sent());
    a.engine.insert(&orders, doc! { "_id": 2i64 }).unwrap();
    a.reopened().await
}

/// Nothing that the member wrote after the entry reaches another, and a delete of the document alone changes nothing. Once
/// retention has removed the entry the other takes a snapshot, and both hold the same, also what the other wrote.
#[tokio::test]
async fn a_delete_and_retention_let_a_member_with_an_entry_no_frame_holds_replicate_again() {
    let a = a_stuck_member(too_large(1)).await;
    let b = node().await;
    let mut blocked = 0;
    let mut assert_blocked = async || {
        let why = loop {
            match pull(&b, &a).await {
                Ok(brought) => assert!(brought.applied > 0, "{brought:?}"),
                Err(why) => break why,
            }
        };
        blocked += 1;
        assert!(why.contains("cannot replicate"), "{why}");
        assert_eq!(a.engine.unsendable(), blocked, "counted");
        assert!(b.holds("orders", 1) && !b.holds("orders", 2));
    };
    assert_blocked().await;
    b.engine.insert(&b.collection("orders"), doc! { "_id": 3i64 }).unwrap();
    pull(&a, &b).await.unwrap();
    assert!(a.holds("orders", 3), "the other way goes on");
    assert!(a.engine.delete(&a.collection("big"), &DocId::Int64(1)).unwrap());
    assert_blocked().await;

    let later = kimmy_storage::physical_now_ms() + 1_000_000_000;
    let policy = kimmy_storage::RetentionPolicy::new(0, u64::MAX);
    a.engine.collect_garbage_at(later, policy).unwrap();
    pull(&b, &a).await.unwrap();
    pull(&a, &b).await.unwrap();
    for n in [&a, &b] {
        assert!((1..=3).all(|id| n.holds("orders", id)));
        assert!(n.holds("big", 7) && !n.holds("big", 1));
    }
    for name in ["big", "orders"] {
        assert!(equal(&b, &a, a.collection(name).id).await, "{name}");
    }
    assert_eq!(a.engine.unsendable(), 2);
}

/// Two writes that are each sent, of one document, joined to a state that is over the limit and over a frame: the join
/// is not refused, nothing after it waits, and only a member that needs a snapshot waits for the document's delete.
#[tokio::test]
async fn two_writes_joined_above_the_limit_are_kept_and_hold_up_only_a_snapshot() {
    let a = node().await;
    let c = a.field_collection("big");
    a.engine.insert(&c, doc! { "_id": 1i64 }).unwrap();
    let b = node().await;
    pull(&b, &a).await.unwrap();
    let mut first = wide(1, 180_000, 99, 0);
    let mut second = wide(1, 180_001, 99, 0);
    first.insert("a", 1);
    second.insert("b", 1);
    let id = DocId::Int64(1);
    a.engine.replace(&c, &id, first, false).unwrap();
    b.engine.replace(&b.collection("big"), &id, second, false).unwrap();
    for n in [&a, &b] {
        assert!(n.last_sent() < MAX_SENT_BYTES, "premise: {}", n.last_sent());
    }
    pull(&a, &b).await.unwrap();
    pull(&b, &a).await.unwrap();
    assert!(equal(&b, &a, c.id).await);
    let joined = a.engine.get(&c, &id).unwrap().unwrap();
    assert!(joined.contains_key("a") && joined.contains_key("b"), "both writes are in it");

    // Its next version could not be sent, so a client's write of it is refused. Nothing else is.
    let mut next = joined;
    next.insert("c", 1);
    let refused = a.engine.replace(&c, &id, next, false).unwrap_err();
    assert!(
        matches!(&refused, StorageError::Core(Error::MergeStateTooLarge { state, .. }) if *state > 64 * 1024 * 1024),
        "{refused}"
    );
    a.engine.insert(&c, doc! { "_id": 2i64 }).unwrap();
    pull(&b, &a).await.unwrap();
    assert!(b.holds("big", 2));
    // A new member has it by the entries of the two writes, each large enough to end a window.
    let by_entries = node().await;
    while !by_entries.holds("big", 2) {
        let brought = pull(&by_entries, &a).await.unwrap();
        assert!(brought.applied > 0, "{brought:?}");
    }
    assert!(equal(&by_entries, &a, c.id).await);
    assert_eq!(a.engine.unsendable(), 0);

    // Once the entries are collected only a snapshot is left, and no page holds the document.
    let later = kimmy_storage::physical_now_ms() + 1_000_000_000;
    let policy = kimmy_storage::RetentionPolicy::new(0, u64::MAX);
    a.engine.collect_garbage_at(later, policy).unwrap();
    let by_snapshot = node().await;
    let why = pull(&by_snapshot, &a).await.unwrap_err();
    assert!(why.contains("_id Int64(1)"), "{why}");
    assert_eq!(a.engine.unsendable(), 1);
    assert!(a.engine.delete(&c, &id).unwrap());
    assert!(a.last_sent() < MAX_SENT_BYTES, "the delete is sent: {}", a.last_sent());
    pull(&by_snapshot, &a).await.unwrap();
    pull(&b, &a).await.unwrap();
    for n in [&b, &by_snapshot] {
        assert!(n.holds("big", 2) && !n.holds("big", 1));
        assert!(equal(n, &a, c.id).await);
    }
}
