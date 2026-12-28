//! A member that holds an oplog entry no frame can hold (ADR-311): what its peers get in place of it, and that every
//! member agrees again once the document is small enough to be sent as it is now.
//!
//! Such an entry is from before the limit on a client's write, so each test makes it with the limit lifted and then
//! opens the store again, where the limit holds.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bson::{Document, doc};
use kimmy_cluster::transport::{PeerStalls, serve_with, sync_once_with};
use kimmy_cluster::{Facts, Members};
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

/// What each member says of itself: that its release tells what stands in place of entries from history, or no snapshot
/// would be given in their place.
fn says() -> Facts {
    Facts { in_place: Some(false), ..Facts::default() }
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
    let members = Members::default();
    members.set_facts_source(Arc::new(says));
    let serving =
        tokio::spawn(serve_with(served, listener, secret, None, None, None, tls, Some(members)));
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

    fn entries(&self) -> Vec<OplogEntry> {
        self.engine.entries_for_peer(Hlc::ZERO, 5_000, WalkScope::Background).unwrap().entries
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
    stalls.set_local_facts(Some(Arc::new(says())), Some(1));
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

/// `b` and, through it alone, `c` get what `a` holds, and what it writes later comes by its entries.
async fn assert_every_member_agrees(a: &Node, b: &Node) {
    let ids = [a.collection("orders").id, CollectionId::derive("shop", "big")];
    pull(b, a).await.unwrap();
    assert!(b.holds("orders", 2), "what was written after the entry is there");
    let c = node().await;
    pull(&c, b).await.unwrap();
    assert!(c.holds("orders", 2), "a member that only knows b has it from b");

    a.engine.insert(&a.collection("orders"), doc! { "_id": 3i64 }).unwrap();
    b.engine.insert(&b.collection("orders"), doc! { "_id": 4i64 }).unwrap();
    c.engine.insert(&c.collection("orders"), doc! { "_id": 5i64 }).unwrap();
    let (held_b, held_c) = (b.engine.state_held().unwrap(), c.engine.state_held().unwrap());
    let brought = pull(b, a).await.unwrap();
    assert_eq!(brought.applied, 1, "by its entry: {brought:?}");
    for (into, from) in [(&c, b), (b, &c), (a, b)] {
        pull(into, from).await.unwrap();
    }
    assert_eq!(b.engine.state_held().unwrap(), held_b, "no second snapshot");
    assert_eq!(c.engine.state_held().unwrap(), held_c, "no second snapshot");
    for n in [a, b, &c] {
        assert_eq!(n.engine.version_vector().unwrap(), a.engine.version_vector().unwrap());
        for id in 1..=5 {
            assert!(n.holds("orders", id), "{id}");
        }
        assert_eq!(n.holds("big", 1), a.holds("big", 1));
        assert_eq!(n.holds("big", 7), a.holds("big", 7));
    }
    for id in ids.into_iter().filter(|id| a.engine.collection_by_id(*id).unwrap().is_some()) {
        for (into, from) in [(b, a), (&c, b), (a, &c), (a, b)] {
            assert!(equal(into, from, id).await, "{id}");
        }
    }
}

/// While the document is as large as its entry there is nothing to give a peer beyond what comes before the entry: it
/// hears so at once, holds what it held, and does not begin a snapshot that would never end.
async fn assert_blocked(a: &Node, b: &Node) {
    let before = a.engine.unsendable();
    let why = loop {
        match pull(b, a).await {
            Ok(brought) => assert!(brought.applied > 0, "{brought:?}"),
            Err(why) => break why,
        }
    };
    assert!(why.contains("cannot replicate"), "{why}");
    assert_eq!(a.engine.unsendable(), before + 1, "counted");
    assert!(!b.holds("orders", 2));
    assert!(b.engine.state_held().unwrap().is_empty(), "b took no snapshot");
}

#[tokio::test]
async fn a_delete_lets_a_member_with_an_entry_no_frame_holds_replicate_again() {
    let a = a_stuck_member(too_large(1)).await;
    let b = node().await;
    assert_blocked(&a, &b).await;
    assert!(a.engine.delete(&a.collection("big"), &DocId::Int64(1)).unwrap());
    assert_every_member_agrees(&a, &b).await;
    assert!(!b.holds("big", 1) && b.holds("big", 7));
}

#[tokio::test]
async fn a_drop_lets_a_member_with_an_entry_no_frame_holds_replicate_again() {
    let a = a_stuck_member(too_large(1)).await;
    let b = node().await;
    assert_blocked(&a, &b).await;
    a.engine.drop_collection("shop", "big").unwrap();
    assert_every_member_agrees(&a, &b).await;
    assert!(b.engine.get_collection("shop", "big").is_err());
}

/// A replace makes a document smaller by its values. The names it had stay in its state for as long as it lives.
#[tokio::test]
async fn a_shrinking_replace_lets_a_member_with_an_entry_no_frame_holds_replicate_again() {
    let large = wide(1, 120_000, 99, 16_500_000);
    let a = a_stuck_member(large.clone()).await;
    let b = node().await;
    assert_blocked(&a, &b).await;
    let mut small = large;
    small.insert("pad", "");
    let big = a.collection("big");
    assert!(a.engine.replace(&big, &DocId::Int64(1), small.clone(), false).unwrap().modified);
    assert_every_member_agrees(&a, &b).await;
    assert_eq!(b.engine.get(&b.collection("big"), &DocId::Int64(1)).unwrap().unwrap(), small);
}

/// A member that held an earlier version of the document gets the delete as well, with what it wrote itself.
#[tokio::test]
async fn a_member_that_holds_the_document_from_before_gets_its_delete() {
    let a = node().await;
    let c = a.field_collection("big");
    a.field_collection("orders");
    a.engine.insert(&c, doc! { "_id": 1i64, "v": 1 }).unwrap();
    let b = node().await;
    pull(&b, &a).await.unwrap();
    assert!(b.holds("big", 1));
    a.engine.lift_admission_caps_for_test();
    // A field that comes later is named twice, and not a third time by the document's life.
    a.engine.replace(&c, &DocId::Int64(1), wide(1, 240_000, 150, 10), false).unwrap();
    assert!(a.last_sent() > 63 * 1024 * 1024, "premise: {} bytes", a.last_sent());
    a.engine.insert(&a.collection("orders"), doc! { "_id": 2i64 }).unwrap();
    let a = a.reopened().await;
    b.engine.insert(&b.collection("big"), doc! { "_id": 8i64 }).unwrap();
    assert_blocked(&a, &b).await;
    a.engine.delete(&a.collection("big"), &DocId::Int64(1)).unwrap();
    pull(&b, &a).await.unwrap();
    assert!(!b.holds("big", 1) && b.holds("orders", 2));
    pull(&a, &b).await.unwrap();
    assert!(a.holds("big", 8), "what b wrote meanwhile");
    assert!(equal(&b, &a, c.id).await);
}

/// Another document that fits on no page keeps the snapshot from being offered, however far from the entry it was
/// written: a member that began one would answer no client until the other was gone.
#[tokio::test]
async fn no_member_is_told_to_take_a_snapshot_that_another_document_would_keep_from_ending() {
    let a = a_stuck_member(too_large(1)).await;
    a.engine.lift_admission_caps_for_test();
    let orders = a.collection("orders");
    // Past the 1,024 entries of the window that the first one begins.
    a.engine.insert_many(&orders, (100..1_300i64).map(|i| doc! { "_id": i }).collect()).unwrap();
    let other = a.field_collection("other");
    a.engine.insert(&other, too_large(1)).unwrap();
    let a = a.reopened().await;
    let b = node().await;
    assert!(a.engine.delete(&a.collection("big"), &DocId::Int64(1)).unwrap());
    assert_blocked(&a, &b).await;
    // Asked again, from what the first ask found.
    assert_blocked(&a, &b).await;
    a.engine.drop_collection("shop", "other").unwrap();
    pull(&b, &a).await.unwrap();
    assert!(b.holds("orders", 2) && b.holds("orders", 1_299));
    assert!(equal(&b, &a, orders.id).await);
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
    // A new member has it by the entries of the two writes.
    let by_entries = node().await;
    pull(&by_entries, &a).await.unwrap();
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

/// A schema change waits for no member that needs a snapshot first, and says so.
#[tokio::test]
async fn a_confirmation_behind_the_entry_is_left_to_the_snapshot() {
    let a = a_stuck_member(too_large(1)).await;
    let b = node().await;
    // What comes before the entry, so that `b` is near enough for a change to be pushed to it.
    assert_blocked(&a, &b).await;
    a.field_collection("later");
    let entry = a.entries().into_iter().next_back().unwrap();
    let members = Members::default();
    members.insert_for_test(b.addr, b.engine.node_id());
    let confirmer = kimmy_cluster::Confirmer::new(
        Arc::clone(&a.engine),
        SECRET.into(),
        members,
        kimmy_cluster::ConfirmConfig::new(Duration::from_secs(1)),
    );
    let confirm =
        || confirmer.confirm(b.addr, b.engine.node_id(), entry.clone(), Duration::from_secs(20));
    let pending = format!("{:?}", confirm().await);
    assert!(pending.contains("cannot replicate"), "{pending}");
    a.engine.delete(&a.collection("big"), &DocId::Int64(1)).unwrap();
    let pending = format!("{:?}", confirm().await);
    assert!(
        pending.contains("Pending") && pending.contains("a snapshot in its place"),
        "{pending}"
    );
    pull(&b, &a).await.unwrap();
    assert_eq!(confirm().await, kimmy_cluster::Resolution::Confirmed);
}
