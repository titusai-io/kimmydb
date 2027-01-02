//! Replication over real TCP sockets.
//!
//! The convergence rules are already tested between engines in one process
//! (`kimmy-storage/src/sync.rs`). These tests exist for what that could not
//! reach: that the wire carries the types faithfully, that the handshake
//! actually gates access, and that a listener survives a peer misbehaving.

use kimmy_core::Epoch;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use std::collections::BTreeSet;

use bson::doc;
use kimmy_cluster::protocol::{Message, ProtocolError, read_frame, write_frame};
use kimmy_cluster::transport::{
    DivergenceProbe, PeerStalls, entries_threshold, serve_with, sync_once, sync_once_with,
};
use kimmy_core::{DocId, Hlc};
use kimmy_storage::Engine;
use tokio::net::{TcpListener, TcpStream};

const SECRET: &str = "a-shared-cluster-secret";

struct Node {
    engine: Arc<Engine>,
    addr: std::net::SocketAddr,
    serving: tokio::task::JoinHandle<()>,
    /// What each window pushed to this node became here, in order: what its
    /// push hook was handed.
    pushed: Pushed,
    path: std::path::PathBuf,
    _dir: tempfile::TempDir,
}

/// Start a node serving replication on an ephemeral port.
async fn node() -> Node {
    node_with_secret(SECRET).await
}

async fn node_with_secret(secret: &str) -> Node {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    let engine = Arc::new(Engine::open(&path).unwrap());
    let (addr, serving, pushed) = listen(&engine, secret).await;
    Node { engine, addr, serving, pushed, path, _dir: dir }
}

type Pushed = Arc<std::sync::Mutex<Vec<kimmy_storage::SyncOutcome>>>;

/// Bind an ephemeral port and serve `engine` on it.
///
/// Port 0: the OS picks, so parallel tests never collide.
async fn listen(
    engine: &Arc<Engine>,
    secret: &str,
) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>, Pushed) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let pushed: Pushed = Arc::default();
    let hook: kimmy_cluster::PushHook = Arc::new({
        let pushed = Arc::clone(&pushed);
        move |outcome: &kimmy_storage::SyncOutcome| pushed.lock().unwrap().push(outcome.clone())
    });
    let tls = Arc::new(kimmy_cluster::tls::ClusterTls::new().expect("cluster TLS"));
    let serving = tokio::spawn(serve_with(
        Arc::clone(engine),
        listener,
        secret.to_string(),
        Some(hook),
        None,
        None,
        tls,
        None,
    ));
    (addr, serving, pushed)
}

/// [`listen`], with the member set a daemon gives its listener: the catching-up state
/// among it, so a restored member's listener asks a contact for the replay of its own
/// origin.
async fn listen_with_members(
    engine: &Arc<Engine>,
    secret: &str,
    members: kimmy_cluster::Members,
) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let tls = Arc::new(kimmy_cluster::tls::ClusterTls::new().expect("cluster TLS"));
    let serving = tokio::spawn(serve_with(
        Arc::clone(engine),
        listener,
        secret.to_string(),
        None,
        None,
        None,
        tls,
        Some(members),
    ));
    (addr, serving)
}

/// Confirm `entry` from `from` on the member at `addr`, known as `node`, the
/// way the node does: through a [`kimmy_cluster::Confirmer`] (ADR-191).
async fn confirm_at(
    from: &Node,
    addr: std::net::SocketAddr,
    node: kimmy_core::NodeId,
    entry: &kimmy_core::OplogEntry,
) -> kimmy_cluster::Resolution {
    let members = kimmy_cluster::Members::default();
    members.insert_for_test(addr, node);
    let confirmer = kimmy_cluster::Confirmer::new(
        Arc::clone(&from.engine),
        SECRET.into(),
        members,
        kimmy_cluster::ConfirmConfig::new(Duration::from_secs(1)),
    );
    confirmer.confirm(addr, node, entry.clone(), Duration::from_secs(10)).await
}

/// [`confirm_at`] on `to`, with what each window pushed to it became there.
async fn confirm(
    from: &Node,
    to: &Node,
    entry: &kimmy_core::OplogEntry,
) -> (kimmy_cluster::Resolution, Vec<kimmy_storage::SyncOutcome>) {
    let before = to.pushed.lock().unwrap().len();
    let resolution = confirm_at(from, to.addr, to.engine.node_id(), entry).await;
    let windows = to.pushed.lock().unwrap()[before..].to_vec();
    (resolution, windows)
}

impl Node {
    /// Stop serving, close the engine, and reopen the same database under the
    /// same identity — a member restarting, in process.
    ///
    /// The address changes, because the old listener is gone; what a restart
    /// preserves is the data directory and the node id, and those are what the
    /// tests using this are about.
    async fn restart(self) -> Node {
        let Node { engine, serving, path, _dir, .. } = self;
        serving.abort();
        let _ = serving.await;
        // Per-connection tasks hold their own handle and end when the peer
        // hangs up, which is moments after a round returns. redb allows one
        // open handle per process, so wait for the last one.
        while Arc::strong_count(&engine) > 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        drop(engine);

        let engine = Arc::new(Engine::open(&path).unwrap());
        let (addr, serving, pushed) = listen(&engine, SECRET).await;
        Node { engine, addr, serving, pushed, path, _dir }
    }
}

/// Pull into `into` from `from`, both directions making a full round.
async fn sync(a: &Node, b: &Node) {
    sync_once(&a.engine, b.addr, SECRET, None).await.expect("a should pull from b");
    sync_once(&b.engine, a.addr, SECRET, None).await.expect("b should pull from a");
}

/// What each member of a loop test holds and where it stands, for the panic of
/// one that timed out: a test that only says "did not converge" cannot say
/// whether the members disagree, agree on the wrong thing, or stopped talking.
fn describe_loop(
    members: &[(&str, &Node)],
    id: kimmy_core::CollectionId,
    gauge: &[usize],
    last: &[Option<kimmy_cluster::RoundReport>],
    repairs: &[usize],
) -> String {
    let mut out = String::new();
    for (i, (name, node)) in members.iter().enumerate() {
        let engine = &node.engine;
        let meta = engine.get_collection("shop", "orders").ok();
        let held: Vec<i64> = meta
            .as_ref()
            .map(|c| {
                (1..=9)
                    .filter(|k| engine.get(c, &kimmy_core::DocId::Int64(*k)).unwrap().is_some())
                    .collect()
            })
            .unwrap_or_default();
        out.push_str(&format!(
            "  {name}: holds {held:?}; collection {}; tombstone {:?}; gauge {}; repair rounds {}; \
             last round {:?}\n",
            match &meta {
                Some(c) => format!(
                    "created {:?}, floor {:?}, re-dated {:?}",
                    c.created, c.incarnation_floor, c.redated
                ),
                None => "absent".to_string(),
            },
            engine.collection_dropped_at(id).ok().flatten(),
            gauge.get(i).copied().unwrap_or(usize::MAX),
            repairs.get(i).copied().unwrap_or(0),
            last.get(i).and_then(|r| r.as_ref()),
        ));
    }
    out
}

#[tokio::test]
async fn two_nodes_converge_over_the_network() {
    let a = node().await;
    let b = node().await;

    let ca = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": "from-a", "v": 1 }).unwrap();

    let cb = b.engine.create_collection("shop", "orders").unwrap();
    b.engine.insert(&cb, doc! { "_id": "from-b", "v": 2 }).unwrap();

    sync(&a, &b).await;

    for (node, coll) in [(&a, &ca), (&b, &cb)] {
        assert!(node.engine.get(coll, &DocId::String("from-a".into())).unwrap().is_some());
        assert!(node.engine.get(coll, &DocId::String("from-b".into())).unwrap().is_some());
    }
}

/// An update that changes nothing sends nothing (ADR-208): no oplog entry is
/// written for it, so a peer's next pull receives nothing, and the document
/// keeps the version both members already agree on.
#[tokio::test]
async fn a_peer_receives_nothing_for_an_update_that_changed_nothing() {
    struct SetStatus(&'static str);
    impl kimmy_storage::ModifySpec for SetStatus {
        fn matches(&self, _: &bson::Document) -> kimmy_core::Result<bool> {
            Ok(true)
        }
        fn compare(&self, _: &bson::Document, _: &bson::Document) -> std::cmp::Ordering {
            std::cmp::Ordering::Equal
        }
        fn apply(&self, doc: &bson::Document) -> Result<Option<bson::Document>, String> {
            let mut next = doc.clone();
            next.insert("status", self.0);
            Ok(Some(next))
        }
        fn upsert(&self) -> Option<Result<bson::Document, String>> {
            None
        }
    }

    let a = node().await;
    let b = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    let id = DocId::String("o".into());
    a.engine.insert(&ca, doc! { "_id": "o", "status": "paid" }).unwrap();
    sync(&a, &b).await;
    let cb = b.engine.get_collection("shop", "orders").unwrap();
    let stamp = a.engine.document_stamp(&ca, &id).unwrap();
    assert_eq!(b.engine.document_stamp(&cb, &id).unwrap(), stamp, "converged");
    let vector = a.engine.version_vector().unwrap();

    let all = kimmy_storage::Candidates::Scan;
    let out = a.engine.modify_where(&ca, &all, &SetStatus("paid"), None).unwrap();
    assert_eq!((out.matched, out.modified, out.commits), (1, 0, 0));
    let out = a.engine.replace(&ca, &id, doc! { "status": "paid" }, false).unwrap();
    assert!(out.matched && !out.modified, "{out:?}");
    assert_eq!(a.engine.version_vector().unwrap(), vector, "nothing advanced on the writer");

    let pulled = sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    assert_eq!((pulled.applied, pulled.superseded), (0, 0), "nothing to send: {pulled:?}");
    assert_eq!(b.engine.document_stamp(&cb, &id).unwrap(), stamp);

    // A real change still travels, so the pull above was not simply idle.
    let out = a.engine.modify_where(&ca, &all, &SetStatus("shipped"), None).unwrap();
    assert_eq!((out.matched, out.modified), (1, 1));
    let pulled = sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    assert_eq!(pulled.applied, 1, "{pulled:?}");
    assert_eq!(b.engine.get(&cb, &id).unwrap().unwrap().get_str("status").unwrap(), "shipped");
}

/// A replicated document costs about its own size on the wire, not twelve times it.
///
/// Serde encodes a bare `Vec<u8>` as a BSON array of int32s — one element, with its own
/// index key, per byte. `OplogEntry::body` and `SnapshotDoc::body` therefore inflated every
/// replicated document roughly twelvefold: a 1 MiB document became a 12.5 MiB entry, and a
/// batch hit the 64 MiB frame limit at around 5 MiB of real data. `serde_bytes` makes them
/// binary.
///
/// Bounded from **both** sides on purpose. An upper bound alone passes just as happily when
/// the body is dropped altogether — the first version of this test did exactly that, and
/// went green while measuring a 27-byte schema entry it had picked by mistake.
#[tokio::test]
async fn a_replicated_document_costs_about_its_own_size_on_the_wire() {
    let a = node().await;

    let ca = a.engine.create_collection("shop", "wide").unwrap();
    let payload = "x".repeat(1024 * 1024);
    a.engine.insert(&ca, doc! { "_id": "d0", "blob": payload.clone() }).unwrap();

    let entries = a
        .engine
        .entries_for_peer(kimmy_core::Hlc::ZERO, 10, kimmy_storage::WalkScope::Background)
        .unwrap()
        .entries;
    let insert =
        entries.iter().find(|e| e.kind == kimmy_core::OpKind::Insert).expect("the insert entry");

    let body = insert.body.as_ref().expect("the insert carries its post-image").len();
    assert!(body > payload.len(), "the body should hold the document, got {body} bytes");

    let encoded = bson::serialize_to_vec(insert).unwrap().len();
    assert!(encoded >= body, "the encoding cannot be smaller than the body it carries");
    assert!(
        encoded < body + (64 * 1024),
        "a {body}-byte body should cost about that on the wire, not {encoded} bytes"
    );

    // And it must still come back, which is the half an encoding change can quietly break.
    let round_tripped: kimmy_core::OplogEntry =
        bson::deserialize_from_slice(&bson::serialize_to_vec(insert).unwrap()).unwrap();
    assert_eq!(round_tripped.body.as_deref(), insert.body.as_deref());
}

/// A batch of large entries must not exceed the frame limit and wedge the cluster.
///
/// `MAX_BATCH` bounds a response by *entry count* while `MAX_FRAME` bounds it by *bytes*,
/// so entries big enough to average over 64 KiB make a full batch exceed the frame. The
/// serving side then fails to write it and drops the connection — and because the same
/// oversized batch is the next thing to send, it does so on every round, for ever. Nothing
/// converges and nothing recovers.
///
/// Seen on a three-node 0.13.0 cluster carrying 1024-dimension vectors:
/// `frame of 67789268 bytes exceeds the 67108864 byte limit`, every five seconds,
/// indefinitely.
#[tokio::test]
async fn a_batch_of_large_entries_still_replicates() {
    let a = node().await;
    let b = node().await;

    // Enough to exceed the 64 MiB frame in far fewer than the 1024 entries a batch is
    // allowed. It has to be this much real data now: bodies travel as binary, so a
    // document costs about its own size rather than twelve times it. When they were
    // arrays of int32s a tenth of this was plenty — which is exactly the sort of
    // quiet slackening that leaves a regression test measuring nothing.
    let ca = a.engine.create_collection("shop", "big").unwrap();
    let payload = "x".repeat(1024 * 1024);
    // A window ends by its bytes long before a frame is full, but with a whole entry. So one of
    // them is what makes the first window too large for a frame. It is from before the limit on what
    // a client may write (ADR-311): its merge state has the long name three times for each of the
    // numbers under it, 58 MB.
    a.engine.lift_admission_caps_for_test();
    let policy = kimmy_core::MergePolicy::Field;
    let wide = a.engine.create_collection_with_policy("shop", "wide", policy, None).unwrap();
    for i in 0..70 {
        if i == 12 {
            let numbers: bson::Document = (0..80).map(|i| (format!("f{i}"), 1i32.into())).collect();
            a.engine.insert(&wide, doc! { "_id": 7i64, "n".repeat(240_000): numbers }).unwrap();
        }
        a.engine.insert(&ca, doc! { "_id": format!("d{i}"), "blob": &payload }).unwrap();
    }
    let first = a.engine.entries_for_peer(Hlc::ZERO, 1024, kimmy_storage::WalkScope::Background);
    let held = first.unwrap().entries.into_iter().flat_map(|e| [e.body, e.meta]).flatten();
    let held: usize = held.map(|bytes| bytes.len()).sum();
    assert!(held > 64 << 20, "the premise: the first window, of {held} bytes, does not fit");

    // Several rounds, because a batch this heavy is deliberately not served in one.
    // The point is that it converges at all, rather than the peer refusing the same
    // oversized frame for ever. Ten is generous and still bounded, so a regression
    // fails rather than hangs.
    for _ in 0..10 {
        sync_once(&b.engine, a.addr, SECRET, None).await.expect("b should pull from a");
    }

    let cb = b.engine.get_collection("shop", "big").expect("the collection should have replicated");
    let missing: Vec<usize> = (0..70)
        .filter(|i| b.engine.get(&cb, &DocId::String(format!("d{i}"))).unwrap().is_none())
        .collect();
    assert!(missing.is_empty(), "these never replicated: {missing:?}");
    let wide = b.engine.get_collection("shop", "wide").unwrap();
    assert!(b.engine.get(&wide, &DocId::Int64(7)).unwrap().is_some());
}

#[tokio::test]
async fn a_collection_whose_id_is_above_i64_max_replicates() {
    // Every other test in this file uses "shop"."orders", whose derived id
    // happens to land in the low half of the u64 range. Roughly half of all
    // collection names do not — and BSON has no unsigned 64-bit type, so those
    // ids could not be encoded at all. The collection and every document in it
    // silently never replicated: the write succeeded locally, and the peer
    // logged one "malformed frame" warning per round.
    //
    // Found by running three containers, not by this suite, which passed
    // throughout because of the name it happened to pick.
    let id = kimmy_core::ids::CollectionId::derive("c", "t");
    assert!(
        id.0 > i64::MAX as u64,
        "this test is only meaningful while c.t derives a high id; it derives {}",
        id.0
    );

    let a = node().await;
    let b = node().await;

    let ca = a.engine.create_collection("c", "t").unwrap();
    a.engine.insert(&ca, doc! { "_id": "high-id", "v": 1 }).unwrap();

    sync(&a, &b).await;

    let cb = b.engine.get_collection("c", "t").expect("the collection must replicate");
    assert!(
        b.engine.get(&cb, &DocId::String("high-id".into())).unwrap().is_some(),
        "a document in a collection whose id exceeds i64::MAX must replicate like any other"
    );
}

#[tokio::test]
async fn a_collection_and_its_index_replicate_over_the_network() {
    // Schema changes carry BSON payloads, so this is the test that the wire
    // round-trips them rather than only documents.
    let a = node().await;
    let b = node().await;

    a.engine.create_collection("shop", "orders").unwrap();
    a.engine.create_index("shop", "orders", vec![field("email")], true, None).unwrap();
    let ca = a.engine.get_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": 1, "email": "x@y" }).unwrap();

    sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();

    let cb = b.engine.get_collection("shop", "orders").expect("the collection must replicate");
    let index = cb.indexes.iter().find(|i| i.name == "email_1").expect("the index must replicate");
    assert!(index.unique, "uniqueness must survive the wire");
    assert!(b.engine.get(&cb, &DocId::Int64(1)).unwrap().is_some());
}

#[tokio::test]
async fn a_node_joining_an_existing_cluster_catches_up() {
    let a = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    for i in 0..200i64 {
        a.engine.insert(&ca, doc! { "_id": i }).unwrap();
    }

    // b starts empty and knows nothing.
    let b = node().await;
    sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();

    let cb = b.engine.get_collection("shop", "orders").unwrap();
    assert_eq!(b.engine.count(&cb, kimmy_storage::WalkScope::Request).unwrap(), 200);
}

#[tokio::test]
async fn a_converged_round_transfers_nothing() {
    let a = node().await;
    let b = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": 1 }).unwrap();

    sync(&a, &b).await;
    let second = sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();

    assert_eq!(second.total(), 0, "a converged pair must exchange nothing: {second:?}");
}

// ---------------------------------------------------------------------------
// The handshake
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_peer_with_the_wrong_secret_is_refused() {
    // Without this, anything that can reach the port joins the cluster and
    // merges its data in.
    let a = node().await;
    let intruder = node_with_secret("not-the-cluster-secret").await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": "secret" }).unwrap();

    let err = sync_once(&intruder.engine, a.addr, "not-the-cluster-secret", None)
        .await
        .expect_err("a wrong secret must be refused");

    assert!(matches!(err, ProtocolError::Unauthenticated | ProtocolError::Fault(_)), "got {err:?}");
    assert!(
        intruder.engine.get_collection("shop", "orders").is_err(),
        "nothing may be transferred to an unauthenticated peer"
    );
}

#[tokio::test]
async fn a_peer_that_never_proves_itself_learns_nothing() {
    // The authentication has to gate *reads*, not just writes: an intruder that
    // simply asks for the oplog must not receive it.
    //
    // Since replication moved onto TLS this is refused one layer earlier — the
    // plaintext frame below is not a valid ClientHello, so the connection dies
    // before the protocol sees it. The property is unchanged and the test still
    // holds it; what proves the *handshake* gates reads is now
    // `a_peer_with_the_wrong_secret_is_refused`, which completes TLS and fails
    // on the HMAC.
    let a = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": "secret" }).unwrap();

    let mut stream = TcpStream::connect(a.addr).await.unwrap();
    // Skip the handshake entirely and ask straight out.
    write_frame(&mut stream, &Message::AskVersions { facts: None, facts_gen: None, echo: None })
        .await
        .unwrap();

    let response = tokio::time::timeout(Duration::from_secs(5), read_frame(&mut stream)).await;
    match response {
        // Either a refusal or a dropped connection is fine; handing over a
        // version vector is not.
        Ok(Ok(Message::Fault(_))) | Ok(Err(_)) | Err(_) => {}
        Ok(Ok(other)) => panic!("an unauthenticated peer received {other:?}"),
    }
}

#[tokio::test]
async fn one_bad_connection_does_not_stop_the_listener() {
    // A peer that connects and says nonsense must not take replication down
    // for everyone else.
    let a = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": 1 }).unwrap();

    // Garbage: a valid length prefix followed by bytes that are not BSON. With
    // TLS in front it is now rejected as a malformed ClientHello rather than as
    // a malformed frame; either way the listener must survive it, which is what
    // this test is for.
    let mut rude = TcpStream::connect(a.addr).await.unwrap();
    use tokio::io::AsyncWriteExt;
    rude.write_all(&8u32.to_be_bytes()).await.unwrap();
    rude.write_all(b"notabson").await.unwrap();
    drop(rude);

    // A well-behaved peer still works.
    let b = node().await;
    sync_once(&b.engine, a.addr, SECRET, None).await.expect("the listener must still be serving");
    let cb = b.engine.get_collection("shop", "orders").unwrap();
    assert_eq!(b.engine.count(&cb, kimmy_storage::WalkScope::Request).unwrap(), 1);
}

#[tokio::test]
async fn a_peer_that_hangs_up_mid_handshake_is_survivable() {
    let a = node().await;
    let stream = TcpStream::connect(a.addr).await.unwrap();
    drop(stream);

    let b = node().await;
    b.engine.create_collection("shop", "orders").unwrap();
    sync_once(&b.engine, a.addr, SECRET, None).await.expect("the listener must still be serving");
}

#[tokio::test]
async fn connecting_to_a_dead_peer_is_an_error_not_a_hang() {
    // Discovery hands out addresses that may be stale; a node must not stall
    // on one that has gone away.
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();

    // Bind and immediately release, so the port is almost certainly unused.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead = listener.local_addr().unwrap();
    drop(listener);

    let result =
        tokio::time::timeout(Duration::from_secs(10), sync_once(&engine, dead, SECRET, None))
            .await
            .expect("must not hang");
    assert!(result.is_err());
}

#[tokio::test]
async fn a_node_joining_a_cluster_past_its_retention_horizon_still_catches_up() {
    // The failure this exists for. Without snapshot fallback, a node added to a
    // cluster older than oplog_retention_secs receives nothing it can apply,
    // never advances its version vector, and retries forever.
    let a = node().await;
    a.engine.create_collection("shop", "orders").unwrap();
    a.engine.create_index("shop", "orders", vec![field("item")], true, None).unwrap();
    let ca = a.engine.get_collection("shop", "orders").unwrap();
    for i in 0..50i64 {
        a.engine.insert(&ca, doc! { "_id": i, "item": format!("item-{i}") }).unwrap();
    }

    // A has been running long enough that its history is gone.
    a.engine
        .collect_garbage_at(
            kimmy_storage::physical_now_ms() + 1_000_000_000,
            kimmy_storage::RetentionPolicy::new(0, u64::MAX),
        )
        .unwrap();

    // B joins knowing nothing.
    let b = node().await;
    sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();

    let cb = b.engine.get_collection("shop", "orders").expect("the collection must arrive");
    assert_eq!(
        b.engine.count(&cb, kimmy_storage::WalkScope::Request).unwrap(),
        50,
        "every document must arrive"
    );
    assert!(
        cb.indexes.iter().any(|i| i.name == "item_1" && i.unique),
        "the index must arrive with its uniqueness"
    );

    // And it must stop asking for history that no longer exists.
    let second = sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    assert_eq!(second.total(), 0, "a caught-up node must not keep resyncing: {second:?}");
}

/// Step 3, item (3.1): the snapshot leg of a field collection. A member brought up past its peer's
/// retention horizon takes a field document written in two steps by snapshot, and reads the merged
/// document with the donor's version identity (the stamp and the hash of the merged state). It holds
/// no oplog entry for the document's writes (state, not history) and a second round moves nothing.
#[tokio::test]
async fn a_member_past_the_retention_horizon_takes_a_field_document_by_snapshot_with_the_donors_version()
 {
    let a = node().await;
    let ca = a
        .engine
        .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    let x = a.engine.insert(&ca, doc! { "_id": 1 }).unwrap();
    std::thread::sleep(Duration::from_millis(5));
    a.engine.replace(&ca, &x, doc! { "_id": 1, "a": 1 }, false).unwrap();
    std::thread::sleep(Duration::from_millis(5));
    a.engine.replace(&ca, &x, doc! { "_id": 1, "a": 1, "b": 2 }, false).unwrap();

    // A's history is gone, so B can only be caught up by snapshot.
    a.engine
        .collect_garbage_at(
            kimmy_storage::physical_now_ms() + 1_000_000_000,
            kimmy_storage::RetentionPolicy::new(0, u64::MAX),
        )
        .unwrap();

    let b = node().await;
    sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();

    let cb = b.engine.get_collection("shop", "orders").expect("the collection must arrive");
    assert_eq!(cb.merge_policy, kimmy_core::MergePolicy::Field, "the policy travels with it");
    let (vb, db) =
        b.engine.get_versioned(&cb, &x).unwrap().expect("B holds the document by snapshot");
    let (va, _) = a.engine.get_versioned(&ca, &x).unwrap().unwrap();
    assert_eq!(db, doc! { "_id": 1, "a": 1, "b": 2 }, "the merged document, both fields");
    assert_eq!(vb, va, "the donor's version identity: the stamp and the hash of the merged state");
    let document_entries = b
        .engine
        .entries_for_peer(kimmy_core::Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
        .unwrap()
        .entries
        .into_iter()
        .filter(|e| e.kind.is_document())
        .count();
    assert_eq!(document_entries, 0, "B holds the state of X, no entry of its writes");

    let second = sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    assert_eq!(second.total(), 0, "a caught-up member does not keep resyncing: {second:?}");
}

/// Step 3, item (3.2): the delete of a field document crosses the wire in a snapshot with the state its
/// tombstone keeps, and the receiver joins it. B holds X; A inserts Y, then deletes X; B, which has not
/// seen the delete, writes X.b above it. A's collection of garbage purges the insert of Y, which B's
/// position is below, so B cannot be served by pull and is caught up by snapshot (a delete alone would
/// not force it: A keeps a field delete). The delete kills the life B wrote into, though B's record is
/// stamped above it.
#[tokio::test]
async fn a_field_delete_crosses_the_wire_in_a_snapshot_and_kills_the_life_the_receiver_wrote_into()
{
    let a = node().await;
    let ca = a
        .engine
        .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    let x = a.engine.insert(&ca, doc! { "_id": 1 }).unwrap();
    let b = node().await;
    sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    let cb = b.engine.get_collection("shop", "orders").expect("the collection arrives");
    assert!(b.engine.get(&cb, &x).unwrap().is_some(), "premise: B holds X");

    // Y is the entry B's position is below and that A's collection of garbage purges.
    let y = a.engine.insert(&ca, doc! { "_id": 2 }).unwrap();
    std::thread::sleep(Duration::from_millis(5));
    a.engine.delete(&ca, &x).unwrap();
    std::thread::sleep(Duration::from_millis(5));
    b.engine.replace(&cb, &x, doc! { "_id": 1, "b": 2 }, false).unwrap();
    a.engine
        .collect_garbage_at(
            kimmy_storage::physical_now_ms() + 1_000_000_000,
            kimmy_storage::RetentionPolicy::new(0, u64::MAX),
        )
        .unwrap();

    // Premises: the delete is kept on A and Y is purged, so B is behind A's horizon and a pull cannot
    // serve it; and B's record of X is stamped above the delete.
    let a_entries = a
        .engine
        .entries_for_peer(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
        .unwrap()
        .entries;
    let delete_stamp = a_entries
        .iter()
        .find(|e| e.kind == kimmy_core::OpKind::Delete && e.doc_id.as_ref() == Some(&x))
        .expect("premise: A keeps the delete of X")
        .stamp;
    assert!(
        !a_entries.iter().any(|e| e.doc_id.as_ref() == Some(&y)),
        "premise: the insert of Y is purged, so B's pull has a gap and a snapshot serves it"
    );
    let (version, _) =
        b.engine.get_versioned(&cb, &x).unwrap().expect("premise: B holds its write");
    let kimmy_core::DocVersion::Etag(b_stamp, _) = version else {
        panic!("premise: a field document's version is an etag");
    };
    assert!(b_stamp.hlc > delete_stamp.hlc, "premise: B's record is stamped above the delete");

    sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    assert_eq!(
        b.engine.get(&cb, &x).unwrap(),
        None,
        "the delete crossed in the snapshot and killed the life B wrote into"
    );
    assert!(
        b.engine.get(&cb, &y).unwrap().is_some(),
        "premise: Y, whose entry no longer exists on A, reached B, and only a snapshot carries that"
    );
}

/// Step 3, fix 32f: the document repair of a collection a member has swept applies at a member that holds the
/// collection and has not taken the drop. A holds X; B and C take it; A drops the collection; B, which writes Y
/// after the drop, takes the drop and its sweep buries X with a tombstone. C is made to believe it has witnessed
/// all of B without applying the drop (as the count-divergence test does for its hole), so it holds X, no floor
/// and no drop tombstone, and its digest of the collection differs from B's. The repair pulls B's page as a
/// Converge page, which does not carry the floor: the burial tombstone is a carried delete of a field document
/// for C, and C refused one with no state as corrupt, on every round, until the repair was abandoned.
/// the page names B's floor, a drop C has not taken at or after its life's creation, so the
/// Converge pull ENDS at its first page (nothing applied, no Converge row written) and the count kind's snapshot of the
/// collection is planned: only a snapshot's page applies the drop first. The snapshot buries C's life (nothing of it is
/// above the drop) and takes B's, so C ends holding what B holds: Y, not X, with B's floor.
#[tokio::test]
async fn the_repair_of_a_collection_a_member_has_swept_applies_at_a_member_that_has_not_taken_the_drop()
 {
    use kimmy_cluster::{DigestRepairOutcome, RowResult};
    let a = node().await;
    let ca = a
        .engine
        .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    let x = a.engine.insert(&ca, doc! { "_id": 1, "a": 1 }).unwrap();
    let b = node().await;
    let c = node().await;
    sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    sync_once(&c.engine, a.addr, SECRET, None).await.unwrap();
    let cb = b.engine.get_collection("shop", "orders").expect("the collection arrives");

    std::thread::sleep(Duration::from_millis(5));
    assert!(a.engine.drop_collection("shop", "orders").unwrap());
    std::thread::sleep(Duration::from_millis(5));
    let y = b.engine.insert(&cb, doc! { "_id": 2 }).unwrap();
    sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    let cb =
        b.engine.get_collection("shop", "orders").expect("the write after the drop keeps the life");
    assert!(b.engine.get(&cb, &x).unwrap().is_none(), "premise: the sweep removed X on B");
    assert!(b.engine.get(&cb, &y).unwrap().is_some(), "premise: Y, written after the drop, stays");
    let page = b.engine.snapshot_page(None, Some(cb.id)).unwrap();
    assert_eq!(page.deleted_documents.len(), 1, "premise: B's page carries X's burial tombstone");

    let theirs = b.engine.version_vector().unwrap();
    c.engine.apply_peer_batch(&theirs, &[], Hlc::ZERO, true).unwrap();
    // Advance C's tombstone horizon above A's drop so the register detector's drop comparison is
    // bounded above the drop (the case where ADR-235's Converge -> FloorBelow -> scoped snapshot
    // route heals the missed drop rather than a whole-database register repair).
    {
        let scratch = c.engine.create_collection("shop", "horizon_tick").unwrap();
        let tmp = c.engine.insert(&scratch, doc! { "_id": "tick" }).unwrap();
        std::thread::sleep(Duration::from_millis(5));
        assert!(c.engine.delete(&scratch, &tmp).unwrap());
        c.engine
            .collect_garbage_at(
                kimmy_storage::physical_now_ms() + 10_000,
                kimmy_storage::RetentionPolicy::new(u64::MAX, 0),
            )
            .unwrap();
        assert!(
            c.engine.tombstone_horizon().unwrap().is_some_and(|h| {
                h >= b.engine.get_collection("shop", "orders").unwrap().incarnation_floor.unwrap()
            }),
            "premise: C's tombstone horizon stands above A's drop"
        );
    }
    let cc = c.engine.get_collection("shop", "orders").expect("C holds the collection");
    assert!(c.engine.get(&cc, &x).unwrap().is_some(), "premise: C still holds X");
    assert!(cc.incarnation_floor.is_none(), "premise: C has no floor");
    assert!(
        c.engine.collection_dropped_at(cc.id).unwrap().is_none(),
        "premise: C holds no drop tombstone"
    );

    // The loop runs until C holds what B holds: the digest repair ends at its first page and plans the snapshot, which takes the drop and B's life.
    // The snapshot's page buries C's life (nothing of it is above the drop) and leaves X's rows to the drop purger before it can make B's life
    // (ADR-189); `node()` starts no purger (kimmyd's daemon runs `run_drop_purger`), so the closure runs it, as the daemon would.
    let (totals, _) = repair_loop(
        &b,
        &c,
        |_| {},
        |_, _| {
            let _ = c.engine.finish_purges_now();
            c.engine.get_collection("shop", "orders").is_ok_and(|meta| {
                c.engine.get(&meta, &y).unwrap().is_some()
                    && c.engine.get(&meta, &x).unwrap().is_none()
            })
        },
    )
    .await;
    assert!(
        totals.digest_repairs[DigestRepairOutcome::Applied.index()] >= 1,
        "the repair of the swept member's collection ran to its end: {totals:?}"
    );
    assert_eq!(
        totals.digest_repairs[DigestRepairOutcome::Abandoned.index()],
        0,
        "the repair is not abandoned: {totals:?}"
    );
    // The Converge pull ended at its first page: no row of it was written. The snapshot that followed did the work.
    assert_eq!(
        totals.digest_rows[RowResult::Created.index()],
        0,
        "the Converge page applied nothing: {totals:?}"
    );
    let on_c = c.engine.get_collection("shop", "orders").unwrap();
    // The route the ruling relies on, pinned: C's tombstone is the floor the snapshot's page carried, stamped at the ZERO node (a scoped page names
    // the drop's time and not its maker), and not the real drop's entry, which C, believing it had witnessed B, was never served.
    let tombstone = c.engine.collection_dropped_at(on_c.id).unwrap().expect("C took the drop");
    assert_eq!(
        tombstone.node,
        kimmy_core::NodeId::from_bytes([0; 16]),
        "the drop reached C by a snapshot's carried floor, not by entries"
    );
    assert_eq!(
        on_c.incarnation_floor,
        b.engine.get_collection("shop", "orders").unwrap().incarnation_floor,
        "C ends with the drop as its floor, as B holds it"
    );
    assert!(c.engine.get(&on_c, &y).unwrap().is_some(), "C holds Y after the repair");
    assert!(c.engine.get(&on_c, &x).unwrap().is_none(), "and not X, which the drop ended");
}

/// Step 3, item (3.5): the repair of a member that has collected the tombstone of a field document does not bring
/// the document back from a member that holds a life the delete killed. A makes X = {a}; B and C take it. C deletes
/// it and collects the tombstone, so its horizon stands above the delete. B, which has not heard of the delete,
/// writes X.b after it: the row B would send carries a stamp above C's horizon, but the life under it was made
/// before. C holds a document W that B lacks, so that the two collections hold one document each (a difference in
/// count is the count half's business, and a repair by digest needs the counts equal), and each is made to believe
/// it has witnessed the other without applying anything: only the repair loop can move a document, and it must
/// leave X.
#[tokio::test]
async fn the_repair_of_a_member_that_collected_a_delete_does_not_bring_back_the_life_the_delete_killed()
 {
    use kimmy_cluster::RowResult;
    let a = node().await;
    let ca = a
        .engine
        .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    let x = a.engine.insert(&ca, doc! { "_id": 1, "a": 1 }).unwrap();
    let b = node().await;
    let c = node().await;
    sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    sync_once(&c.engine, a.addr, SECRET, None).await.unwrap();
    let cb = b.engine.get_collection("shop", "orders").expect("the collection arrives");
    let cc = c.engine.get_collection("shop", "orders").expect("the collection arrives");

    std::thread::sleep(Duration::from_millis(5));
    assert!(c.engine.delete(&cc, &x).unwrap(), "premise: C deleted X");
    std::thread::sleep(Duration::from_millis(5));
    c.engine
        .collect_garbage_at(
            kimmy_storage::physical_now_ms(),
            kimmy_storage::RetentionPolicy::new(u64::MAX, 0),
        )
        .unwrap();
    let horizon = c.engine.tombstone_horizon().unwrap().expect("premise: C has a horizon");
    std::thread::sleep(Duration::from_millis(5));
    b.engine.replace(&cb, &x, doc! { "_id": 1, "a": 1, "b": 2 }, false).unwrap();
    let page = b.engine.snapshot_page(None, Some(cb.id)).unwrap();
    assert!(page.documents[0].stamp.hlc > horizon, "premise: B's write is above C's horizon");
    c.engine.insert(&cc, doc! { "_id": 2 }).unwrap();
    assert!(c.engine.get(&cc, &x).unwrap().is_none(), "premise: C holds nothing of X");
    let count = |n: &Node, meta: &kimmy_storage::CollectionMeta| {
        n.engine.count(meta, kimmy_storage::WalkScope::Request).unwrap()
    };
    assert_eq!((count(&b, &cb), count(&c, &cc)), (1, 1), "premise: one document each");

    let theirs = b.engine.version_vector().unwrap();
    c.engine.apply_peer_batch(&theirs, &[], Hlc::ZERO, true).unwrap();
    let ours = c.engine.version_vector().unwrap();
    b.engine.apply_peer_batch(&ours, &[], Hlc::ZERO, true).unwrap();
    let (totals, _) =
        repair_loop(&b, &c, |_| {}, |_, totals| totals.digest_repairs.iter().sum::<usize>() >= 1)
            .await;
    assert!(
        totals.digest_rows[RowResult::Created.index()]
            + totals.digest_rows[RowResult::Left.index()]
            >= 1,
        "premise: a Converge page for X reached C: {totals:?}"
    );
    assert_eq!(
        totals.digest_rows[RowResult::Created.index()],
        0,
        "the repair did not create the row of a life the delete killed: {totals:?}"
    );
    assert!(
        c.engine.get(&cc, &x).unwrap().is_none(),
        "the life the collected delete killed is not back on C"
    );
}

/// Step 3, item (3.4a): a member that stands over an incarnation floor takes a field document by snapshot
/// from a member that has not heard of the drop, and gets the cells stamped above the floor and none of
/// the life before. A holds X = {a}; B takes it; A drops the collection and creates it again; B, which has
/// not heard, inserts Y and writes X.b above the floor. B's collection of garbage purges the entry of Y,
/// which A's position is below, so A is caught up by snapshot: a page whose state of X is stamped above the
/// floor and carries X.a, a cell below it.
#[tokio::test]
async fn a_snapshot_over_a_floor_brings_the_cells_above_it_and_none_of_the_life_before() {
    let a = node().await;
    let ca = a
        .engine
        .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    let x = a.engine.insert(&ca, doc! { "_id": 1, "a": 1 }).unwrap();
    let b = node().await;
    sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    let cb = b.engine.get_collection("shop", "orders").expect("the collection arrives");
    assert!(b.engine.get(&cb, &x).unwrap().is_some(), "premise: B holds X");

    std::thread::sleep(Duration::from_millis(5));
    assert!(a.engine.drop_collection("shop", "orders").unwrap());
    a.engine.finish_purges_now().unwrap();
    std::thread::sleep(Duration::from_millis(5));
    let ca = a
        .engine
        .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    assert!(ca.incarnation_floor.is_some(), "premise: A stands over a floor");
    std::thread::sleep(Duration::from_millis(5));
    let y = b.engine.insert(&cb, doc! { "_id": 2 }).unwrap();
    std::thread::sleep(Duration::from_millis(5));
    b.engine.replace(&cb, &x, doc! { "_id": 1, "a": 1, "b": 2 }, false).unwrap();
    b.engine
        .collect_garbage_at(
            kimmy_storage::physical_now_ms() + 1_000_000_000,
            kimmy_storage::RetentionPolicy::new(0, u64::MAX),
        )
        .unwrap();
    let b_entries = b
        .engine
        .entries_for_peer(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
        .unwrap()
        .entries;
    assert!(
        !b_entries.iter().any(|e| e.doc_id.as_ref() == Some(&y)),
        "premise: the entry of Y is purged on B, so A's pull has a gap and a snapshot serves it"
    );

    sync_once(&a.engine, b.addr, SECRET, None).await.unwrap();
    assert!(
        a.engine.get(&ca, &y).unwrap().is_some(),
        "premise: Y, whose entry no longer exists on B, reached A, and only a snapshot carries that"
    );
    assert_eq!(
        a.engine.get(&ca, &x).unwrap(),
        Some(doc! { "_id": 1, "b": 2 }),
        "the cell of the life before the drop did not come back with the write after it"
    );
}

/// Step 3, item (3.4b): a member that wrote into a field document after a drop it had not heard of sheds the
/// cells of the life before when it takes the drop. A holds X = {a}; B takes it; A drops the collection and
/// creates it again; B, which has not heard, writes X.b above the drop, so its record holds both. B then takes
/// the drop: the record is stamped after it and stays, with only what is stamped after the drop.
#[tokio::test]
async fn a_member_that_wrote_after_a_drop_sheds_the_life_before_when_it_takes_the_drop() {
    let a = node().await;
    let ca = a
        .engine
        .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    let x = a.engine.insert(&ca, doc! { "_id": 1, "a": 1 }).unwrap();
    let b = node().await;
    sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    let cb = b.engine.get_collection("shop", "orders").expect("the collection arrives");
    assert!(b.engine.get(&cb, &x).unwrap().is_some(), "premise: B holds X");

    std::thread::sleep(Duration::from_millis(5));
    assert!(a.engine.drop_collection("shop", "orders").unwrap());
    a.engine.finish_purges_now().unwrap();
    std::thread::sleep(Duration::from_millis(5));
    a.engine
        .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    std::thread::sleep(Duration::from_millis(5));
    b.engine.replace(&cb, &x, doc! { "_id": 1, "a": 1, "b": 2 }, false).unwrap();
    assert_eq!(
        b.engine.get(&cb, &x).unwrap(),
        Some(doc! { "_id": 1, "a": 1, "b": 2 }),
        "premise: B holds the cell of the life before and the write after the drop"
    );

    sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    let cb = b.engine.get_collection("shop", "orders").expect("the life stands on B");
    assert!(cb.incarnation_floor.is_some(), "premise: B took the drop and its sweep finished");
    assert_eq!(
        b.engine.get(&cb, &x).unwrap(),
        Some(doc! { "_id": 1, "b": 2 }),
        "the cell of the life before the drop did not stay in the record the member wrote after it"
    );
}

#[tokio::test]
async fn a_snapshot_of_a_high_bit_collection_crosses_the_wire() {
    // The test above passes for a collection whose derived id happens to sit
    // below i64::MAX. Half of them do not, and BSON has no unsigned 64-bit
    // integer: with the snapshot types carrying a bare u64, every page naming
    // such a collection failed to encode, the serving side logged "cannot fit
    // into BSON", and a member past its peers' retention horizon — the only
    // case a snapshot serves — never caught up. Observed on a three-member
    // cluster whose every pair went dark 24 h after birth.
    let name = (0u32..)
        .map(|i| format!("orders-{i}"))
        .find(|n| kimmy_core::CollectionId::derive("shop", n).0 > i64::MAX as u64)
        .unwrap();

    let a = node().await;
    let ca = a.engine.create_collection("shop", &name).unwrap();
    assert!(ca.id.0 > i64::MAX as u64);
    for i in 0..50i64 {
        a.engine.insert(&ca, doc! { "_id": i }).unwrap();
    }
    a.engine
        .collect_garbage_at(
            kimmy_storage::physical_now_ms() + 1_000_000_000,
            kimmy_storage::RetentionPolicy::new(0, u64::MAX),
        )
        .unwrap();

    let b = node().await;
    let first = sync_once(&b.engine, a.addr, SECRET, None).await.expect("the snapshot must encode");
    assert_eq!(first.applied, 50);
    let cb = b.engine.get_collection("shop", &name).expect("the collection must arrive");
    assert_eq!(b.engine.count(&cb, kimmy_storage::WalkScope::Request).unwrap(), 50);

    let second = sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    assert_eq!(second.total(), 0, "a caught-up node must not keep resyncing: {second:?}");
}

#[tokio::test]
async fn a_snapshot_is_only_used_when_the_oplog_cannot_serve() {
    // Snapshots transfer everything, so they must be the fallback rather than
    // the ordinary path.
    let a = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    for i in 0..10i64 {
        a.engine.insert(&ca, doc! { "_id": i }).unwrap();
    }

    let b = node().await;
    let outcome = sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();

    // An incremental round reports DDL separately; a snapshot reports only
    // applied documents, so a non-zero ddl count means the oplog served it.
    assert!(outcome.ddl > 0, "nothing was collected, so history should have served: {outcome:?}");
}

#[tokio::test]
async fn a_dead_peer_is_backed_off_rather_than_retried_every_round() {
    // Nothing breaks without this — anti-entropy is idempotent and a failed
    // round costs a refused connection — but every round pays for a node that
    // is not coming back, and the log fills with the same failure.
    use kimmy_cluster::PeerHealth;
    use std::collections::BTreeSet;
    use std::time::Instant;

    // A port nothing is listening on.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead = listener.local_addr().unwrap();
    drop(listener);

    let node = node().await;
    let mut health = PeerHealth::new(3, Duration::from_secs(5));
    let peers: BTreeSet<_> = BTreeSet::from([dead]);

    // First round: contacted, and it really does fail.
    let now = Instant::now();
    assert_eq!(health.select(&peers, now), vec![dead]);
    assert!(sync_once(&node.engine, dead, SECRET, None).await.is_err());
    health.failed(dead, now);

    // A single failure is forgiven promptly — a blip should not cost a peer
    // several intervals of isolation.
    let next = now + Duration::from_secs(5);
    assert_eq!(health.select(&peers, next), vec![dead], "one failure should retry soon");
    assert!(sync_once(&node.engine, dead, SECRET, None).await.is_err());
    health.failed(dead, next);

    // Repeated failure is what earns the backoff.
    assert!(
        health.select(&peers, next + Duration::from_secs(5)).is_empty(),
        "a peer failing repeatedly must stop costing a connection every round"
    );
    assert_eq!(health.failures(dead), 2);
}

fn field(path: &str) -> kimmy_storage::IndexField {
    kimmy_storage::IndexField { path: path.into(), descending: false }
}

// ---------------------------------------------------------------------------
// Channel binding
// ---------------------------------------------------------------------------

/// A man-in-the-middle that terminates TLS on both sides.
///
/// Nodes do not verify each other's certificates, so both handshakes succeed
/// and this relay can read every frame — which is the point. It is what makes
/// unverified TLS on its own insufficient, and therefore what the channel
/// binding exists to defeat.
///
/// Returns the address to dial and a handle that reports how many bytes it
/// managed to relay before the connection died.
async fn man_in_the_middle(
    target: std::net::SocketAddr,
) -> (std::net::SocketAddr, Arc<AtomicUsize>) {
    let relayed = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let counted = Arc::clone(&relayed);
    tokio::spawn(async move {
        // Its own certificate, exactly as a real attacker would present.
        let attacker = kimmy_cluster::tls::ClusterTls::new().expect("attacker TLS");
        while let Ok((victim_tcp, _)) = listener.accept().await {
            let acceptor = attacker.acceptor();
            let connector = attacker.connector();
            let counted = Arc::clone(&counted);
            tokio::spawn(async move {
                let Ok(mut victim) = acceptor.accept(victim_tcp).await else {
                    return;
                };
                let Ok(upstream_tcp) = TcpStream::connect(target).await else {
                    return;
                };
                let Ok(mut upstream) = connector
                    .connect(kimmy_cluster::tls::ClusterTls::server_name(), upstream_tcp)
                    .await
                else {
                    return;
                };
                // Plain byte relay between two decrypted sessions.
                let (mut vr, mut vw) = tokio::io::split(&mut victim);
                let (mut ur, mut uw) = tokio::io::split(&mut upstream);
                let up = async {
                    let n = tokio::io::copy(&mut vr, &mut uw).await.unwrap_or(0);
                    counted.fetch_add(n as usize, Ordering::Relaxed);
                };
                let down = async {
                    let n = tokio::io::copy(&mut ur, &mut vw).await.unwrap_or(0);
                    counted.fetch_add(n as usize, Ordering::Relaxed);
                };
                tokio::join!(up, down);
            });
        }
    });

    (addr, relayed)
}

#[tokio::test]
async fn a_man_in_the_middle_cannot_relay_the_handshake() {
    // The single property the cluster's TLS rests on.
    //
    // Certificates are not verified, so an attacker who can intercept the
    // connection completes TLS with both sides and reads everything. What stops
    // it is that the handshake proof is computed over the TLS session's
    // exporter: the attacker holds two sessions with different exporters, so
    // the proof it forwards is over the wrong value and cannot be recomputed
    // without `cluster_secret`.
    //
    // If this test ever passes without the binding, replication is confidential
    // against a passive listener and nothing more — and it would still look
    // like it was working, which is why this is asserted rather than argued.
    let a = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": "confidential" }).unwrap();

    let (mitm_addr, _relayed) = man_in_the_middle(a.addr).await;

    let b = node().await;
    let err = sync_once(&b.engine, mitm_addr, SECRET, None)
        .await
        .expect_err("a relayed handshake must be refused");

    assert!(
        matches!(
            err,
            ProtocolError::Unauthenticated
                | ProtocolError::Malformed(_)
                | ProtocolError::Io(_)
                | ProtocolError::Closed
        ),
        "expected the handshake to fail, got {err:?}"
    );
    assert!(
        b.engine.get_collection("shop", "orders").is_err(),
        "nothing may reach a peer whose handshake was relayed"
    );
}

#[tokio::test]
async fn the_same_two_nodes_converge_when_nobody_is_in_the_middle() {
    // The control for the test above. Without it, a bug that broke *all*
    // replication would make the man-in-the-middle test pass for the wrong
    // reason — which is the trap this suite has fallen into before.
    let a = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": "confidential" }).unwrap();

    let b = node().await;
    sync_once(&b.engine, a.addr, SECRET, None).await.expect("a direct round must succeed");

    let cb = b.engine.get_collection("shop", "orders").expect("the collection must replicate");
    assert!(b.engine.get(&cb, &DocId::String("confidential".into())).unwrap().is_some());
}

/// A peer that completes the TCP handshake and then says nothing at all.
///
/// Accepted connections are held rather than dropped, because dropping them
/// would make the dial fail immediately and prove nothing.
async fn silent_peer() -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            held.push(stream);
        }
    });
    addr
}

#[tokio::test]
async fn a_silent_peer_cannot_stall_a_sync_round() {
    // The bug this pins: neither the TCP connect nor the TLS handshake that
    // follows it was bounded, and a sync round awaits its peers one at a time.
    // So a peer that accepts a connection and then never speaks did not merely
    // fail to sync — it held the round open indefinitely, and every healthy
    // peer scheduled behind it in that round waited too. Measured against a
    // running three-node cluster, one unreachable node took convergence between
    // the two healthy ones from about six seconds to about four minutes.
    //
    // The assertion is therefore about *time*, not about the error: any error
    // is fine, taking forever is not.
    let addr = silent_peer().await;
    let b = node().await;

    let started = std::time::Instant::now();
    let result =
        tokio::time::timeout(Duration::from_secs(30), sync_once(&b.engine, addr, SECRET, None))
            .await
            .expect("the dial must give up on its own rather than hang");
    let elapsed = started.elapsed();

    result.expect_err("a peer that never speaks cannot produce a successful round");
    assert!(
        elapsed < Duration::from_secs(15),
        "the dial must be bounded by CONNECT_TIMEOUT, took {elapsed:?}"
    );
}

/// Ignored: it spends the connect timeout waiting on a deliberately
/// unroutable address, and its result depends on how the host treats
/// TEST-NET-1 — a sandbox with no network at all fails instantly and proves
/// nothing. Run it on a real network with
/// `cargo test -p kimmy-cluster --test replication -- --ignored`.
/// See docs/testing.md.
#[tokio::test]
#[ignore = "waits on a real connect timeout; needs a network that drops rather than refuses"]
async fn an_unroutable_peer_cannot_stall_a_sync_round() {
    // The other half of the same bug. `silent_peer` covers the TLS handshake;
    // this covers the TCP connect, which is the one that actually bit — a
    // stopped container's address drops packets instead of refusing them, so
    // the kernel spent its full SYN retry budget before returning.
    let addr: std::net::SocketAddr = "192.0.2.1:7900".parse().unwrap();
    let b = node().await;

    let started = std::time::Instant::now();
    let result =
        tokio::time::timeout(Duration::from_secs(60), sync_once(&b.engine, addr, SECRET, None))
            .await
            .expect("the connect must give up on its own rather than hang");
    let elapsed = started.elapsed();

    result.expect_err("an unroutable address cannot produce a successful round");
    assert!(
        elapsed < Duration::from_secs(15),
        "the connect must be bounded by CONNECT_TIMEOUT, took {elapsed:?}"
    );
}

fn vector_config() -> kimmy_core::VectorConfig {
    kimmy_core::VectorConfig {
        fields: vec!["body".into()],
        provider: kimmy_core::ProviderConfig::Byo {},
        dim: 8,
        metric: kimmy_core::Metric::Cosine,
        document_prefix: None,
        query_prefix: None,
        chunk: Default::default(),
    }
}

/// Two nodes where the *receiver* has dropped a collection the sender still
/// holds a schema change for.
///
/// The order is the whole point. Replaying a whole history in stamp order never
/// hits this: the collection is created before the change that names it and
/// dropped after. The failure needs the drop to be applied *first*, which is
/// what happens when the drop originates on the receiving node while an earlier
/// change is still only on the sender.
async fn sender_and_a_receiver_that_dropped_it() -> (Node, Node) {
    let a = node().await;
    let b = node().await;

    a.engine.create_collection("shelf", "doomed").unwrap();
    sync_once(&b.engine, a.addr, SECRET, None).await.expect("the create must replicate");

    // Recorded on the sender only -- the receiver has not seen it yet.
    a.engine.configure_vectors("shelf", "doomed", vector_config()).unwrap();

    // ...and meanwhile the receiver drops the collection.
    b.engine.drop_collection("shelf", "doomed").unwrap();

    (a, b)
}

#[tokio::test]
async fn a_dropped_collection_does_not_wedge_replication() {
    // The bug this pins. A schema change names its collection by name, so
    // replaying one the receiver has already dropped raised
    // `CollectionNotFound` -- which failed the *whole* round, not just that
    // entry. The entry never leaves the sender's oplog, so the position never
    // advanced and every later round died on the same entry. Measured on a real
    // three-node cluster: one dropped collection permanently stopped
    // replication, a node sat at four documents while its peer held six, new
    // writes never arrived, and nothing in the log said so.
    let (a, b) = sender_and_a_receiver_that_dropped_it().await;

    // Unrelated work recorded after all of that. This is what must still
    // arrive: the round has to get past the poisoned entry to reach it.
    let live = a.engine.create_collection("shelf", "survivor").unwrap();
    a.engine.insert(&live, doc! { "_id": "must-replicate" }).unwrap();

    sync_once(&b.engine, a.addr, SECRET, None)
        .await
        .expect("the round must not fail on a schema change for a dropped collection");

    let coll = b
        .engine
        .get_collection("shelf", "survivor")
        .expect("work recorded after the drop must replicate");
    assert!(
        b.engine.get(&coll, &DocId::String("must-replicate".into())).unwrap().is_some(),
        "a dropped collection must not block the entries behind it"
    );
}

#[tokio::test]
async fn a_dropped_collection_does_not_come_back_through_replication() {
    // The control. Skipping the entry must not turn into recreating the
    // collection it names -- resurrecting a drop would be a worse bug than the
    // one being fixed.
    let (a, b) = sender_and_a_receiver_that_dropped_it().await;
    sync_once(&b.engine, a.addr, SECRET, None).await.expect("the round must succeed");

    assert!(
        b.engine.get_collection("shelf", "doomed").is_err(),
        "a collection dropped on the receiver must not be recreated by replication"
    );
}

/// A sender holding an index definition over two paths, and a receiver
/// holding a document with arrays at both — a document that definition
/// cannot key.
///
/// A created the index while no document held arrays at both paths. B holds
/// one of its own, written while it had not heard of the definition, which
/// is the state a partition, a lagging member, or the seconds after a
/// `createIndex` leave behind.
async fn sender_with_an_index_over_a_document_the_receiver_cannot_key() -> (Node, Node) {
    let a = node().await;
    let b = node().await;

    a.engine.create_collection("shop", "orders").unwrap();
    a.engine
        .create_index(
            "shop",
            "orders",
            vec![
                kimmy_core::IndexField::ascending("tags"),
                kimmy_core::IndexField::ascending("cats"),
            ],
            false,
            None,
        )
        .expect("accepted: no document holds arrays at both paths yet");
    let ca = a.engine.get_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": "fine", "tags": ["x", "y"], "cats": "p" }).unwrap();

    let cb = b.engine.create_collection("shop", "orders").unwrap();
    b.engine.insert(&cb, doc! { "_id": "both-b", "tags": ["x"], "cats": ["p"] }).unwrap();

    (a, b)
}

/// Whether `engine` holds `name` on `shop.orders`, and how many of its
/// documents that index could not key.
fn index_state(engine: &kimmy_storage::Engine, name: &str) -> Option<u64> {
    let coll = engine.get_collection("shop", "orders").unwrap();
    let index = coll.index(name)?;
    Some(engine.unkeyed_count(&coll, index.id).unwrap())
}

#[tokio::test]
async fn a_replayed_index_over_a_document_the_receiver_cannot_key_builds_and_does_not_wedge() {
    // The order ADR-123 answered by refusing the definition, over the wire.
    // Under ADR-139 the receiver builds it, files its own document unkeyed
    // under it, counts nothing as refused, and reaches everything behind it.
    let (a, b) = sender_with_an_index_over_a_document_the_receiver_cannot_key().await;

    // Unrelated work recorded after all of that, which the round has to get
    // past the definition to reach.
    let live = a.engine.create_collection("shelf", "survivor").unwrap();
    a.engine.insert(&live, doc! { "_id": "must-replicate" }).unwrap();

    let outcome = sync_once(&b.engine, a.addr, SECRET, None)
        .await
        .expect("the round must not fail on an index over a document this node cannot key");
    assert_eq!(outcome.ddl_refused, 0, "built, not refused: {outcome:?}");
    assert_eq!(
        index_state(&b.engine, "tags_1_cats_1"),
        Some(1),
        "the receiver holds the index, with its own document filed unkeyed"
    );

    let coll = b
        .engine
        .get_collection("shelf", "survivor")
        .expect("work recorded after the definition must replicate");
    assert!(
        b.engine.get(&coll, &DocId::String("must-replicate".into())).unwrap().is_some(),
        "a schema change must not block the entries behind it"
    );
    let second = sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    assert_eq!(second.total(), 0, "witnessed, so the window is not re-served: {second:?}");
}

#[tokio::test]
async fn a_document_an_index_here_cannot_key_does_not_wedge_replication() {
    // The wedge, over the wire: the member holding the index pulls a
    // document a member without it legally accepted. Before ADR-139 the
    // batch failed as a malformed frame, the witnessed vector was discarded,
    // and the same window was re-requested with backoff to 300 s for the
    // life of the process — observed on a three-member cluster running
    // 0.23.2, twice in one hour, with four collections diverging behind it.
    // Now it is a round like any other.
    let (a, b) = sender_with_an_index_over_a_document_the_receiver_cannot_key().await;
    let cb = b.engine.get_collection("shop", "orders").unwrap();
    b.engine.insert(&cb, doc! { "_id": "later" }).unwrap();

    let outcome = sync_once(&a.engine, b.addr, SECRET, None)
        .await
        .expect("the round must not fail on a document this node's index cannot key");
    assert_eq!(outcome.applied, 2, "both of B's documents apply: {outcome:?}");
    assert_eq!(outcome.ddl_refused, 0, "{outcome:?}");
    let ca = a.engine.get_collection("shop", "orders").unwrap();
    assert!(a.engine.get(&ca, &DocId::String("both-b".into())).unwrap().is_some(), "stored");
    assert_eq!(
        index_state(&a.engine, "tags_1_cats_1"),
        Some(1),
        "the holder keeps its index, with the document filed unkeyed under it"
    );
    let second = sync_once(&a.engine, b.addr, SECRET, None).await.unwrap();
    assert_eq!(second.total(), 0, "witnessed, so the window is not re-served: {second:?}");

    // And the two members converge on one state, whichever order the pair
    // met in on each of them.
    sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    assert_eq!(index_state(&b.engine, "tags_1_cats_1"), Some(1));
    assert_eq!(a.engine.count(&ca, kimmy_storage::WalkScope::Request).unwrap(), 3);
    assert_eq!(b.engine.count(&cb, kimmy_storage::WalkScope::Request).unwrap(), 3);
}

#[tokio::test]
async fn a_dropped_index_never_comes_back_through_replication() {
    // The control, and the reason the index tombstone exists. B took A's
    // create and drop in one round, then wrote a two-array document. A later
    // round re-serves the window holding the create — here because A has
    // since taken an entry from a third member C that B has never seen, so
    // B's threshold against A falls to the beginning — and the create must
    // read as history against the tombstone, not rebuild the index, and not
    // fail the round trying.
    let c = node().await;
    let cc = c.engine.create_collection("shop", "orders").unwrap();
    c.engine.insert(&cc, doc! { "_id": "c-early" }).unwrap();

    let a = node().await;
    let b = node().await;
    a.engine.create_collection("shop", "orders").unwrap();
    a.engine
        .create_index(
            "shop",
            "orders",
            vec![
                kimmy_core::IndexField::ascending("tags"),
                kimmy_core::IndexField::ascending("cats"),
            ],
            false,
            None,
        )
        .unwrap();
    a.engine.drop_index("shop", "orders", "tags_1_cats_1").unwrap();
    sync_once(&b.engine, a.addr, SECRET, None).await.expect("the create and the drop replicate");
    let cb = b.engine.get_collection("shop", "orders").unwrap();
    assert!(cb.index("tags_1_cats_1").is_none());
    b.engine.insert(&cb, doc! { "_id": "both", "tags": ["x", "y"], "cats": ["p", "q"] }).unwrap();

    // A learns of C; B has never heard of C, so its next round with A is
    // served from the beginning of everything A holds.
    sync_once(&a.engine, c.addr, SECRET, None).await.unwrap();
    let outcome = sync_once(&b.engine, a.addr, SECRET, None)
        .await
        .expect("a re-served create older than its drop must not fail the round");
    assert_eq!(outcome.ddl_refused, 0, "history, not a refusal: {outcome:?}");
    assert!(
        b.engine.get_collection("shop", "orders").unwrap().index("tags_1_cats_1").is_none(),
        "a dropped index must not come back through replication"
    );
    assert!(
        b.engine.get(&cb, &DocId::String("c-early".into())).unwrap().is_some(),
        "and the entry that widened the window arrived"
    );
}

/// A sender holding a definition the receiver refuses: the receiver holds
/// the same name with **no creation stamp** — what a definition written
/// before ADR-132 looks like on disk — and a rival it cannot arbitrate is
/// refused and counted rather than resolved (ADR-123). Under ADR-139 no
/// document can make a non-unique definition unbuildable, so this is the
/// refusal a wire test reaches for.
async fn sender_with_a_definition_the_receiver_cannot_arbitrate() -> (Node, Node) {
    let a = node().await;
    let b = node().await;
    let source = node().await;

    source.engine.create_collection("shop", "orders").unwrap();
    source
        .engine
        .create_index(
            "shop",
            "orders",
            vec![kimmy_core::IndexField::ascending("email")],
            false,
            Some("by_email".into()),
        )
        .unwrap();
    let mut page = source.engine.snapshot_page(None, None).unwrap();
    for state in &mut page.collections {
        for index in &mut state.indexes {
            index.created = None;
        }
    }
    page.documents.clear();
    page.versions = kimmy_core::VersionVector::default();
    b.engine
        .apply_snapshot_page(
            a.engine.node_id(),
            &mut kimmy_storage::SnapshotProgress::whole_database(),
            &page,
        )
        .unwrap();

    a.engine.create_collection("shop", "orders").unwrap();
    a.engine
        .create_index(
            "shop",
            "orders",
            vec![kimmy_core::IndexField::ascending("email")],
            true,
            Some("by_email".into()),
        )
        .unwrap();
    (a, b)
}

#[tokio::test]
async fn the_round_report_reaches_the_hook() {
    // What the replication loop tells the caller after each tick, beyond
    // lag: rounds that failed, peers it is backing off from, schema changes
    // it refused. Each one exists because the lag gauge said nothing while a
    // cluster was wedged (ADR-123). One peer that will refuse a connection,
    // one whose history holds a definition this node cannot arbitrate.
    use kimmy_cluster::{ReplicationConfig, RoundReport, SeedSource, replicate};

    let (a, b) = sender_with_a_definition_the_receiver_cannot_arbitrate().await;
    // Bound and released: a port with nothing listening refuses at once.
    let dead = {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.local_addr().unwrap()
    };

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(vec![a.addr, dead])], SECRET.into(), b.addr);
    config.sync_interval = Duration::from_millis(100);
    config.discovery_interval = Duration::from_millis(100);
    config.on_round = Some(Arc::new(move |report| {
        let _ = tx.send(report);
    }));
    let looping = tokio::spawn(replicate(Arc::clone(&b.engine), config));

    let mut seen = RoundReport::default();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while seen.failed == 0 || seen.backing_off == 0 || seen.ddl_refused == 0 {
        let report = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| panic!("no report carried every signal in time; saw {seen:?}"))
            .expect("the loop must keep reporting");
        seen.failed += report.failed;
        seen.ddl_refused += report.ddl_refused;
        seen.backing_off = seen.backing_off.max(report.backing_off);
    }
    looping.abort();

    assert!(seen.failed >= 1, "the dead peer's rounds fail: {seen:?}");
    assert!(seen.backing_off >= 1, "and it is backed off: {seen:?}");
    assert_eq!(seen.ddl_refused, 1, "the refused create is counted exactly once: {seen:?}");
}

#[tokio::test]
async fn a_peer_that_keeps_failing_is_reported_more_than_once() {
    // The wedge above was invisible as well as permanent: only the first
    // failure was reported, and every one after it went to `debug`, below the
    // default level. A peer that never recovers has to keep saying so.
    use kimmy_cluster::{PeerHealth, WARN_INTERVAL};
    let dead: std::net::SocketAddr = "127.0.0.1:9".parse().unwrap();
    let mut health = PeerHealth::new(3, Duration::from_secs(5));

    let start = std::time::Instant::now();
    assert!(health.failed(dead, start), "the first failure must be reported");
    assert!(
        !health.failed(dead, start + Duration::from_secs(1)),
        "a failure moments later must not be reported again"
    );
    assert!(
        health.failed(dead, start + WARN_INTERVAL),
        "a peer still failing a full interval later must be reported again"
    );
}

const HOUR_MS: u64 = 60 * 60 * 1000;
const DAY_SECS: u64 = 24 * 60 * 60;

/// Converge three nodes: every pair, both ways, twice, so a write reaches the
/// third member through the middle one as well as directly.
async fn converge(a: &Node, b: &Node, c: &Node) {
    for _ in 0..2 {
        sync(a, b).await;
        sync(b, c).await;
        sync(a, c).await;
    }
}

/// An entry from an origin nobody is, stamped `wall_ms`: applied to a node, it
/// moves that node's logical clock there, and once replicated it is the oplog
/// tail every member resumes its clock from after a restart. How a test makes
/// 36 hours pass without waiting for them.
fn entry_stamped(collection: kimmy_core::CollectionId, wall_ms: u64) -> kimmy_core::OplogEntry {
    kimmy_core::OplogEntry {
        stamp: kimmy_core::Stamp::new(
            kimmy_core::Hlc::new(wall_ms, 0),
            kimmy_core::NodeId::generate(),
            Epoch::ZERO,
        ),
        kind: kimmy_core::OpKind::Insert,
        collection,
        doc_id: Some(DocId::String("clock".into())),
        body: Some(bson::serialize_to_vec(&doc! { "_id": "clock" }).unwrap()),
        meta: None,
    }
}

/// Run a retention pass on every node as though it were `now_ms`, with the
/// default day of retention for both the oplog and tombstones.
/// Thirty-six hours pass for these members: their clocks, as the clock bound reads them, are where a write stamped 36 hours
/// ahead is, so it is inside the bound and applies. (A peer far ahead of a member is what the bound refuses, and is not what
/// these tests are about.)
fn move_clocks_36_hours(nodes: &[&Node]) {
    for node in nodes {
        node.engine.set_clock_offset_for_tests((37 * HOUR_MS) as i64);
    }
}

fn age_out(nodes: [&Node; 3], now_ms: u64) {
    for node in nodes {
        node.engine
            .collect_garbage_at(now_ms, kimmy_storage::RetentionPolicy::new(DAY_SECS, DAY_SECS))
            .unwrap();
    }
}

/// The rolling-restart shape (ADR-097): a three-member cluster, converged, in
/// which A last wrote 36 hours ago and everything from back then except the
/// tail has been collected on every member. Returns the nodes and the stamp of
/// A's last write before the silence — which is every peer's coverage of A.
///
/// A restart of A then writes once, the way a member re-registers itself in
/// the topology when its build or endpoint changed, and the tests below look
/// at A's first round afterwards from both sides.
async fn converged_after_a_long_silence() -> (Node, Node, Node, kimmy_core::Hlc) {
    let a = node().await;
    let b = node().await;
    let c = node().await;

    let ca = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": "a-before" }).unwrap();
    converge(&a, &b, &c).await;
    // B and C both write after A, so the coarse horizon on every member ends
    // up above A's last write once all of it is collected.
    let cb = b.engine.get_collection("shop", "orders").unwrap();
    b.engine.insert(&cb, doc! { "_id": "b-before" }).unwrap();
    let cc = c.engine.get_collection("shop", "orders").unwrap();
    c.engine.insert(&cc, doc! { "_id": "c-before" }).unwrap();
    converge(&a, &b, &c).await;
    let a_last = b.engine.witnessed_vector().unwrap().get(a.engine.origin());
    assert!(a_last > kimmy_core::Hlc::ZERO);

    // 36 hours pass. Every member's clock moves, and the entry that moved it
    // becomes the tail each of them keeps through collection.
    let later = kimmy_storage::physical_now_ms() + 36 * HOUR_MS;
    move_clocks_36_hours(&[&a, &b, &c]);
    b.engine.apply_batch(&[entry_stamped(ca.id, later)]).unwrap();
    converge(&a, &b, &c).await;
    age_out([&a, &b, &c], later + HOUR_MS);

    assert!(
        a.engine.oplog_collected_through().unwrap() > a_last,
        "A's last write was collected, and so was something after it"
    );
    (a, b, c, a_last)
}

#[tokio::test]
async fn a_restarted_member_does_not_name_its_converged_peers_stale_on_its_first_round() {
    // The first finding from the roll (ADR-097). Half a second after A came
    // back, its first round named both peers stale: behind by the time since
    // the *previous* restart, with the message that tells an operator to reset
    // them. Both were converged; neither had been away a minute.
    let (a, b, c, a_last) = converged_after_a_long_silence().await;

    let a = a.restart().await;
    let ca = a.engine.get_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": "a-after-restart" }).unwrap();

    for peer in [&b, &c] {
        // The bare span is the incident's number: A's new write against the
        // peer's coverage of A, which is A's write from before the silence.
        let a_id = a.engine.origin();
        let raw = a
            .engine
            .witnessed_vector()
            .unwrap()
            .get(a_id)
            .wall_ms
            .saturating_sub(peer.engine.version_vector().unwrap().get(a_id).wall_ms);
        assert!(raw > DAY_SECS * 1_000, "the scenario must reproduce the raw gap: {raw} ms");
        assert_eq!(peer.engine.version_vector().unwrap().get(a_id), a_last);

        let outcome = sync_once(&a.engine, peer.addr, SECRET, None).await.unwrap();
        assert_eq!(
            outcome.behind_ms, 0,
            "a peer that can still be served everything it lacks is not a stale rejoiner: {outcome:?}"
        );
    }
}

/// What the requester logs when a peer answers `BeyondHorizon` and the round
/// falls back to a snapshot.
const SNAPSHOT_FALLBACK: &str = "falling back to a snapshot";

/// A second registered dispatcher, held while a scoped capture records: with only one
/// registered, the thread that first hits a callsite is asked which events it wants, for
/// every thread (`second_dispatcher.rs` in the library says why).
fn a_second_dispatcher() -> tracing::Dispatch {
    tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default())
}

/// `round`'s result, and every event message logged while it ran, from its
/// own task.
///
/// The cluster wire is TLS under the cluster secret, so a test cannot watch
/// which messages a round sent. The requester's own log line is what says it
/// asked for a snapshot.
async fn logged_during<T>(round: impl std::future::Future<Output = T>) -> (T, Vec<String>) {
    use tracing::instrument::WithSubscriber;
    let lines = Arc::new(std::sync::Mutex::new(Vec::new()));
    let _not_alone = a_second_dispatcher();
    let out = round.with_subscriber(Recorder(Arc::clone(&lines))).await;
    let lines = lines.lock().unwrap().clone();
    (out, lines)
}

/// A subscriber that keeps each event's message and nothing else.
struct Recorder(Arc<std::sync::Mutex<Vec<String>>>);

impl tracing::Subscriber for Recorder {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Message(String);
        impl tracing::field::Visit for Message {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0 = format!("{value:?}");
                }
            }
        }
        let mut message = Message(String::new());
        event.record(&mut message);
        self.0.lock().unwrap().push(message.0);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

#[tokio::test]
async fn a_restarted_member_serves_its_first_puller_from_the_oplog() {
    // The second finding. The first peer to pull from a restarted member was
    // told it was beyond the horizon and fell back to a snapshot — of a store
    // it already held in full but for one entry. The threshold it asked from
    // is A's write before the silence, which A collected along with everything
    // around it; per origin, nothing B lacks is gone.
    let (a, b, _c, a_last) = converged_after_a_long_silence().await;

    let a = a.restart().await;
    let ca = a.engine.get_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": "a-after-restart" }).unwrap();

    let held = b.engine.witnessed_vector().unwrap();
    let from = held.behind(&a.engine.version_vector().unwrap()).expect("B trails A by one write");
    assert_eq!(from, a_last);
    assert!(
        !a.engine.can_serve_from_oplog(from).unwrap(),
        "by the threshold alone B is beyond A's horizon — the snapshot the roll paid for"
    );

    // The round itself says which way it was served. This used to be read off
    // a re-served tail reported superseded; since ADR-171 an oplog round and a
    // snapshot of this store both apply one document and supersede nothing.
    // What differs is that the requester logs its fallback when the peer
    // answers `BeyondHorizon`, and asks for a snapshot next.
    let (outcome, logged) = logged_during(sync_once(&b.engine, a.addr, SECRET, None)).await;
    let outcome = outcome.unwrap();
    assert!(
        !logged.iter().any(|line| line.contains(SNAPSHOT_FALLBACK)),
        "the round must be served from the oplog, not a snapshot: {logged:?}"
    );
    assert_eq!(outcome.applied, 1, "{outcome:?}");
    assert_eq!(outcome.superseded, 0, "and nothing B holds is served again: {outcome:?}");
    let cb = b.engine.get_collection("shop", "orders").unwrap();
    assert!(b.engine.get(&cb, &DocId::String("a-after-restart".into())).unwrap().is_some());

    let second = sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    assert_eq!(second.total(), 0, "and B is then caught up: {second:?}");
}

// -----------------------------------------------------------------------
// A caught-up member is not re-served what it holds (ADR-171)

/// Pull into `into` from `from` until a pull reaches the peer's tail, the way
/// one tick's contact drains a peer (ADR-157). Each pull's outcome, in order.
async fn drain(into: &Node, from: &Node) -> Vec<kimmy_storage::SyncOutcome> {
    let mut pulls = Vec::new();
    loop {
        let outcome = sync_once(&into.engine, from.addr, SECRET, None).await.expect("pull");
        let truncated = outcome.truncated;
        pulls.push(outcome);
        if !truncated {
            return pulls;
        }
        assert!(pulls.len() < 1_000, "a drain that does not end");
    }
}

/// Entries a busy member writes after a quiet member's last write: more than
/// four full windows, so a peer re-served them needs at least five pulls.
const BUSY: usize = 4 * kimmy_cluster::protocol::MAX_BATCH + 100;

fn busy_documents(prefix: &str) -> Vec<bson::Document> {
    (0..BUSY).map(|i| doc! { "_id": format!("{prefix}-{i}") }).collect()
}

/// Three converged members: B wrote once and then went quiet, and A then wrote
/// [`BUSY`] entries that B and C both hold. C's position on B is B's quiet
/// write, below every one of A's.
async fn a_quiet_member_among_caught_up_peers() -> (Node, Node, Node) {
    let a = node().await;
    let b = node().await;
    let c = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": "a-first" }).unwrap();
    converge(&a, &b, &c).await;
    let cb = b.engine.get_collection("shop", "orders").unwrap();
    b.engine.insert(&cb, doc! { "_id": "b-quiet" }).unwrap();
    converge(&a, &b, &c).await;

    a.engine.insert_many(&ca, busy_documents("busy")).unwrap();
    drain(&b, &a).await;
    drain(&c, &a).await;
    (a, b, c)
}

#[tokio::test]
async fn one_write_on_a_quiet_member_is_one_pull_for_a_caught_up_peer() {
    // The finding: one document written on a member whose previous local write
    // was forty minutes old made each peer re-read the oplog above that write,
    // about 300 back-to-back pulls applying nothing. The threshold is the
    // peer's position on the quiet member, and the range read from it carried
    // every other origin's entries above it, which the peer already held.
    let (a, b, c) = a_quiet_member_among_caught_up_peers().await;
    let cb = b.engine.get_collection("shop", "orders").unwrap();
    b.engine.insert(&cb, doc! { "_id": "b-after-quiet" }).unwrap();

    let held = c.engine.witnessed_vector().unwrap();
    let from = held.behind(&b.engine.version_vector().unwrap()).expect("C trails B by one write");
    let above = b
        .engine
        .read_oplog_from(from, usize::MAX, kimmy_storage::WalkScope::Background)
        .unwrap()
        .len();
    assert!(above > BUSY, "the fixture must put A's writes above C's position on B: {above}");
    assert!(held.get(a.engine.origin()) > from, "and C must already hold them");

    let started = std::time::Instant::now();
    let pulls = drain(&c, &b).await;
    let superseded: usize = pulls.iter().map(|p| p.superseded).sum();
    eprintln!(
        "one write after {above} entries: {} pulls, {} superseded, {:?}",
        pulls.len(),
        superseded,
        started.elapsed()
    );
    assert_eq!(
        pulls.len(),
        1,
        "one write is one pull, not a pass over the {above} entries C holds: {pulls:?}"
    );
    assert_eq!(pulls[0].applied, 1, "{:?}", pulls[0]);
    assert_eq!(superseded, 0, "nothing C had processed is served to it again");
    let cc = c.engine.get_collection("shop", "orders").unwrap();
    assert!(c.engine.get(&cc, &DocId::String("b-after-quiet".into())).unwrap().is_some());
}

#[tokio::test]
async fn a_peer_partway_through_an_origin_is_served_everything_it_lacks_of_it() {
    // The guard on the other side: passing over what a peer has processed must
    // be judged per origin. C has pulled one window of A's writes and has then
    // written past all of them itself, so its vector's newest stamp is above
    // everything of A's it still lacks. B serves C, and C must end holding all
    // of A's writes.
    let a = node().await;
    let b = node().await;
    let c = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    converge(&a, &b, &c).await;
    a.engine.insert_many(&ca, busy_documents("busy")).unwrap();
    drain(&b, &a).await;
    let first = sync_once(&c.engine, a.addr, SECRET, None).await.unwrap();
    assert!(first.truncated, "C must stop partway through A: {first:?}");
    let cc = c.engine.get_collection("shop", "orders").unwrap();
    c.engine.insert(&cc, doc! { "_id": "c-later" }).unwrap();
    let held = c.engine.witnessed_vector().unwrap();
    let c_own = held.get(c.engine.origin());
    let a_part = held.get(a.engine.origin());
    assert!(
        c_own > a.engine.version_vector().unwrap().get(a.engine.origin()) && a_part < c_own,
        "the fixture must put C's newest stamp above everything of A's it lacks"
    );

    drain(&c, &b).await;
    assert_eq!(
        c.engine.count(&cc, kimmy_storage::WalkScope::Request).unwrap(),
        BUSY as u64 + 1,
        "every write of A's C lacked arrives from B"
    );
    assert_eq!(
        c.engine.witnessed_vector().unwrap().get(a.engine.origin()),
        b.engine.version_vector().unwrap().get(a.engine.origin())
    );
}

#[tokio::test]
async fn a_push_to_a_caught_up_member_carries_the_change_and_not_what_it_holds() {
    // The push of ADR-143 serves the window a pull from the member's position
    // would. Before ADR-171 that window, read from C's position on B, was a
    // full batch of A's writes C already held and stopped short of B's schema
    // change, so the push named C unreached and left the change to
    // anti-entropy.
    let (_a, b, c) = a_quiet_member_among_caught_up_peers().await;
    b.engine.create_index("shop", "orders", vec![field("n")], false, None).unwrap();
    // B's newest write of its own, read by its stamp: `newest` scans the first
    // two batches of the oplog, and A's writes sit between them and this.
    let b_id = b.engine.origin();
    let stamp =
        kimmy_core::Stamp::new(b.engine.version_vector().unwrap().get(b_id), b_id.node, b_id.epoch);
    let entry = b.engine.oplog_entry(&stamp).unwrap().expect("B's schema change");
    assert_eq!(entry.kind, kimmy_core::OpKind::CreateIndex);

    let (resolution, windows) = confirm(&b, &c, &entry).await;
    assert_eq!(resolution, kimmy_cluster::Resolution::Confirmed, "{windows:?}");
    assert_eq!(windows.len(), 1, "{windows:?}");
    assert_eq!(windows[0].ddl, 1, "the change is applied at once: {windows:?}");
    assert_eq!(windows[0].superseded, 0, "and nothing C holds is sent: {windows:?}");
}

// -----------------------------------------------------------------------
// An entry held as state below the member's position is released (ADR-172)

/// What the requester logs when it names spans it holds as state below its
/// own position.
const ASKING_MARKED: &str = "asking the peer to serve entries this node holds as state";

/// Two members, where R holds A's last write S only as state below its own
/// position: R's witnessed vector covered S through a window that never
/// carried it, and a scoped repair then brought S under `Hold`. R is behind A
/// on nothing. The nodes, the collection, and S's stamp.
async fn a_member_holding_a_repaired_entry_below_its_position()
-> (Node, Node, kimmy_storage::CollectionMeta, Hlc) {
    let a = node().await;
    let r = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": "a0" }).unwrap();
    a.engine.insert(&ca, doc! { "_id": "s" }).unwrap();
    let a_id = a.engine.origin();
    let s = a.engine.version_vector().unwrap().get(a_id);

    let history = a
        .engine
        .entries_for_peer(Hlc::ZERO, usize::MAX, kimmy_storage::WalkScope::Background)
        .unwrap();
    let holed: Vec<kimmy_core::OplogEntry> = history
        .entries
        .iter()
        .filter(|e| !(e.stamp.origin() == a_id && e.stamp.hlc == s))
        .cloned()
        .collect();
    assert_eq!(holed.len() + 1, history.entries.len());
    r.engine
        .apply_peer_batch(&a.engine.version_vector().unwrap(), &holed, history.scanned_to, true)
        .unwrap();
    let mut progress = kimmy_storage::SnapshotProgress::of_collection(ca.id);
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = a.engine.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        kimmy_storage::test_pull::counted(
            &mut pages_applied,
            8,
            r.engine.apply_snapshot_page(a_id.node, &mut progress, &page).unwrap(),
        );
    }

    let cr = r.engine.get_collection("shop", "orders").unwrap();
    assert!(r.engine.get(&cr, &DocId::String("s".into())).unwrap().is_some(), "repaired");
    assert!(r.engine.version_vector().unwrap().get(a_id) < s, "held: R does not advertise S");
    assert!(
        r.engine.witnessed_vector().unwrap().covers(&a.engine.version_vector().unwrap()),
        "and R is behind A on nothing"
    );
    (a, r, ca, s)
}

#[tokio::test]
async fn a_held_entry_below_the_members_position_is_released_by_its_next_pull() {
    // ADR-171's residual, closed. R's witnessed vector covers S, so a window
    // passes over it, and R is behind on nothing, so before ADR-172 no round
    // would ever ask. R names its span and the next pull releases it, without
    // a snapshot.
    let (a, r, _ca, s) = a_member_holding_a_repaired_entry_below_its_position().await;

    let (outcome, logged) = logged_during(sync_once(&r.engine, a.addr, SECRET, None)).await;
    let outcome = outcome.unwrap();
    assert!(logged.iter().any(|l| l.contains(ASKING_MARKED)), "R names the span: {logged:?}");
    assert!(!logged.iter().any(|l| l.contains(SNAPSHOT_FALLBACK)), "and no snapshot: {logged:?}");
    assert!(outcome.exhausted && !outcome.truncated, "one pull: {outcome:?}");
    assert_eq!(outcome.superseded, 1, "S alone is served: {outcome:?}");
    assert_eq!(
        r.engine.version_vector().unwrap().get(a.engine.origin()),
        s,
        "released: R advertises S"
    );

    let (again, logged) = logged_during(sync_once(&r.engine, a.addr, SECRET, None)).await;
    assert!(!logged.iter().any(|l| l.contains(ASKING_MARKED)), "nothing left: {logged:?}");
    assert_eq!(again.unwrap().total(), 0);
}

/// Three members for ADR-172's spans. O writes `writes` documents `d0..`. A
/// takes them with the documents in `a_holes` missing from its window, and R
/// with those in `r_holes` missing, and both windows' exhaustion covers the
/// holes anyway. R then repairs from O by a scoped snapshot, which brings its
/// holes under `Hold`: marks at or below R's position.
async fn holed_members(writes: usize, a_holes: &[usize], r_holes: &[usize]) -> (Node, Node, Node) {
    let o = node().await;
    let a = node().await;
    let r = node().await;
    let co = o.engine.create_collection("shop", "orders").unwrap();
    o.engine
        .insert_many(&co, (0..writes).map(|i| doc! { "_id": format!("d{i}") }).collect())
        .unwrap();
    let history = o
        .engine
        .entries_for_peer(Hlc::ZERO, usize::MAX, kimmy_storage::WalkScope::Background)
        .unwrap();
    let theirs = o.engine.version_vector().unwrap();
    for (member, holes) in [(&a, a_holes), (&r, r_holes)] {
        let missing: BTreeSet<DocId> =
            holes.iter().map(|i| DocId::String(format!("d{i}"))).collect();
        let window: Vec<kimmy_core::OplogEntry> = history
            .entries
            .iter()
            .filter(|e| e.doc_id.as_ref().is_none_or(|id| !missing.contains(id)))
            .cloned()
            .collect();
        assert_eq!(window.len() + holes.len(), history.entries.len());
        member.engine.apply_peer_batch(&theirs, &window, history.scanned_to, true).unwrap();
    }
    let mut progress = kimmy_storage::SnapshotProgress::of_collection(co.id);
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = o.engine.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        // 40 = 4 x 10, the most measured
        kimmy_storage::test_pull::counted(
            &mut pages_applied,
            40,
            r.engine.apply_snapshot_page(o.engine.node_id(), &mut progress, &page).unwrap(),
        );
    }
    let spans = r.engine.held_ranges_covered_by(&r.engine.witnessed_vector().unwrap()).unwrap();
    assert_eq!(spans.len(), 1, "R holds one origin's span: {spans:?}");
    (o, a, r)
}

#[tokio::test]
async fn a_span_whose_bottom_the_peer_cannot_serve_does_not_stop_replication_from_it() {
    // The second way a span's bottom is not served, the ADR-148 shape: A
    // witnessed past d10 without applying it, and R was repaired from O.
    // Found by review of ADR-172's first form. R's span runs from d10 to d2900.
    // A lacks d10, the same hole, but holds 2,890 of the span's entries. The
    // first form asked from the span's bottom on every pull and served the
    // same 1,024 superseded entries every time, truncated, so nothing above
    // the span ever arrived from A. Each span now resumes past what A served.
    let (o, a, r) = holed_members(3_000, &[10], &[10, 2_900]).await;
    let co = o.engine.get_collection("shop", "orders").unwrap();
    o.engine.insert(&co, doc! { "_id": "late" }).unwrap();
    sync_once(&a.engine, o.addr, SECRET, None).await.unwrap();
    let ca = a.engine.get_collection("shop", "orders").unwrap();
    assert!(a.engine.get(&ca, &DocId::String("late".into())).unwrap().is_some());

    let mut stalls = PeerStalls::new();
    let mut pulls = Vec::new();
    loop {
        let outcome =
            sync_once_with(&r.engine, a.addr, SECRET, None, &mut stalls).await.expect("pull");
        let truncated = outcome.truncated;
        pulls.push(outcome);
        if !truncated || pulls.len() >= 10 {
            break;
        }
    }
    let superseded: Vec<usize> = pulls.iter().map(|p| p.superseded).collect();
    eprintln!("span walk: {} pulls, superseded per pull {superseded:?}", pulls.len());
    let cr = r.engine.get_collection("shop", "orders").unwrap();
    assert!(
        r.engine.get(&cr, &DocId::String("late".into())).unwrap().is_some(),
        "the write above the span arrives from A: {pulls:?}"
    );
    assert_eq!(
        pulls.len(),
        3,
        "the 2,890 entries A holds inside the span, a window at a time: {superseded:?}"
    );
}

#[tokio::test]
async fn a_peer_moving_on_the_origin_in_the_middle_of_a_walk_does_not_restart_it() {
    // Found on review: re-asking from the bottom whenever the peer moved on the
    // span's origin reset the walk between two pulls of one contact. R's span
    // is d10 to d2900 and A lacks d10; O writes one document before each of R's
    // pulls and A takes it. Every pull then came back 1,024 superseded and
    // truncated, and `late` never arrived, for a span of 2,890 entries. The
    // resume point is not reset by the peer moving, so the walk finishes.
    const CEILING: usize = 12;
    let (o, a, r) = holed_members(3_000, &[10], &[10, 2_900]).await;
    let co = o.engine.get_collection("shop", "orders").unwrap();
    let cr = r.engine.get_collection("shop", "orders").unwrap();
    o.engine.insert(&co, doc! { "_id": "late" }).unwrap();
    sync_once(&a.engine, o.addr, SECRET, None).await.unwrap();

    let mut stalls = PeerStalls::new();
    let mut superseded = Vec::new();
    let mut arrived_after = None;
    for pull in 0..CEILING {
        o.engine.insert(&co, doc! { "_id": format!("w{pull}") }).unwrap();
        sync_once(&a.engine, o.addr, SECRET, None).await.unwrap();
        let outcome = sync_once_with(&r.engine, a.addr, SECRET, None, &mut stalls).await.unwrap();
        superseded.push(outcome.superseded);
        if r.engine.get(&cr, &DocId::String("late".into())).unwrap().is_some() {
            arrived_after = Some(pull + 1);
            break;
        }
    }
    let bound = 2_890usize.div_ceil(1024) + 1;
    assert!(
        arrived_after.is_some_and(|pulls| pulls <= bound),
        "late arrives within {bound} pulls while A moves on the origin: {superseded:?}"
    );
    assert!(
        !superseded.windows(2).any(|w| w[0] == 1024 && w[1] == 1024 && superseded.len() > bound),
        "no run of full superseded windows: {superseded:?}"
    );
}

#[tokio::test]
async fn a_mark_added_below_a_spans_resume_point_reopens_the_span_from_its_new_bottom() {
    // R's span on O runs from d100 to d2900, and A lacks d100. One pull walks
    // the span partway and the resume point moves past d1124. A second scoped
    // repair then brings e50, an earlier entry of the same origin in another
    // collection, under a mark below that resume point. No window from A has
    // walked e50, so the next round names the span from e50 and A releases it.
    let o = node().await;
    let a = node().await;
    let r = node().await;
    let ce = o.engine.create_collection("shop", "early").unwrap();
    o.engine.insert_many(&ce, (0..100).map(|i| doc! { "_id": format!("e{i}") }).collect()).unwrap();
    let cd = o.engine.create_collection("shop", "orders").unwrap();
    o.engine
        .insert_many(&cd, (0..3_000).map(|i| doc! { "_id": format!("d{i}") }).collect())
        .unwrap();
    let history = o
        .engine
        .entries_for_peer(Hlc::ZERO, usize::MAX, kimmy_storage::WalkScope::Background)
        .unwrap();
    let theirs = o.engine.version_vector().unwrap();
    let stamp_of = |id: &str| {
        history
            .entries
            .iter()
            .find(|e| e.doc_id == Some(DocId::String(id.into())))
            .unwrap()
            .stamp
            .hlc
    };
    let e50 = stamp_of("e50");
    assert!(e50 < stamp_of("d100"), "e50 must sort below the span's bottom");
    for (member, holes) in [(&a, vec!["d100"]), (&r, vec!["d100", "d2900", "e50"])] {
        let missing: BTreeSet<DocId> = holes.iter().map(|h| DocId::String((*h).into())).collect();
        let window: Vec<kimmy_core::OplogEntry> = history
            .entries
            .iter()
            .filter(|e| e.doc_id.as_ref().is_none_or(|id| !missing.contains(id)))
            .cloned()
            .collect();
        member.engine.apply_peer_batch(&theirs, &window, history.scanned_to, true).unwrap();
    }
    let repair = |collection: kimmy_core::CollectionId| {
        let mut progress = kimmy_storage::SnapshotProgress::of_collection(collection);
        let mut pages_applied = 0;
        while !progress.is_complete() {
            let page = o.engine.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
            // 24 = 4 x 6, the most measured
            kimmy_storage::test_pull::counted(
                &mut pages_applied,
                24,
                r.engine.apply_snapshot_page(o.engine.node_id(), &mut progress, &page).unwrap(),
            );
        }
    };
    let lowest = |r: &Node| {
        r.engine.held_ranges_covered_by(&r.engine.witnessed_vector().unwrap()).unwrap()[0].from
    };
    repair(cd.id);
    assert_eq!(lowest(&r), stamp_of("d100"));

    let mut stalls = PeerStalls::new();
    let first = sync_once_with(&r.engine, a.addr, SECRET, None, &mut stalls).await.unwrap();
    assert!(first.truncated && first.superseded == 1024, "walked partway: {first:?}");

    repair(ce.id);
    assert_eq!(lowest(&r), e50, "e50 held as state, below the resume point");

    let mut pulls = Vec::new();
    loop {
        let outcome = sync_once_with(&r.engine, a.addr, SECRET, None, &mut stalls).await.unwrap();
        let truncated = outcome.truncated;
        pulls.push(outcome);
        if !truncated || pulls.len() >= 6 {
            break;
        }
    }
    assert_eq!(
        lowest(&r),
        stamp_of("d100"),
        "e50 was named from the span's new bottom and released; d100, which A lacks, stays: {pulls:?}"
    );
}

#[tokio::test]
async fn a_window_ending_on_a_stamp_the_spans_origin_shares_resumes_at_that_stamp() {
    // The tie at a window's end. L sorts before O, and L's entry and R's marked
    // O entry share one timestamp, H. The first window is truncated on L's
    // entry, so O's entry at H was not examined. The span must resume at H, not
    // past it, or that entry is never served and its mark waits for the expiry.
    let a = node().await;
    let r = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    sync(&a, &r).await;
    let l =
        kimmy_core::Origin::new(kimmy_core::NodeId::from_bytes([1; 16]), kimmy_core::Epoch::ZERO);
    let o =
        kimmy_core::Origin::new(kimmy_core::NodeId::from_bytes([2; 16]), kimmy_core::Epoch::ZERO);
    let base = kimmy_storage::physical_now_ms() + 1_000;
    let entry = |origin: kimmy_core::Origin, wall: u64, id: String| kimmy_core::OplogEntry {
        stamp: kimmy_core::Stamp::new(Hlc::new(wall, 0), origin.node, origin.epoch),
        kind: kimmy_core::OpKind::Insert,
        collection: ca.id,
        doc_id: Some(DocId::String(id.clone())),
        body: Some(bson::serialize_to_vec(&doc! { "_id": id }).unwrap()),
        meta: None,
    };
    let h = base + 1_024;
    let mut history: Vec<kimmy_core::OplogEntry> =
        (1..=1_024u64).map(|i| entry(o, base + i, format!("o{i}"))).collect();
    history.push(entry(l, h, "l".into()));
    history.sort_by_key(|e| e.stamp);
    let mut theirs = kimmy_core::VersionVector::new();
    for e in &history {
        theirs.observe(e.stamp);
    }
    a.engine.apply_peer_batch(&theirs, &history, Hlc::new(h, 0), true).unwrap();

    let mut r_vector = kimmy_core::VersionVector::new();
    r_vector.insert(o, Hlc::new(h, 0));
    let holes = [DocId::String("o1".into()), DocId::String("o1024".into())];
    let r_window: Vec<kimmy_core::OplogEntry> = history
        .iter()
        .filter(|e| {
            e.stamp.origin() == o && !e.doc_id.as_ref().is_some_and(|id| holes.contains(id))
        })
        .cloned()
        .collect();
    r.engine.apply_peer_batch(&r_vector, &r_window, Hlc::new(h, 0), true).unwrap();
    let mut progress = kimmy_storage::SnapshotProgress::of_collection(ca.id);
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = a.engine.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        // 12 = 4 x 3, the most measured
        kimmy_storage::test_pull::counted(
            &mut pages_applied,
            12,
            r.engine.apply_snapshot_page(a.engine.node_id(), &mut progress, &page).unwrap(),
        );
    }
    let covered =
        |r: &Node| r.engine.held_ranges_covered_by(&r.engine.witnessed_vector().unwrap()).unwrap();
    assert_eq!(
        covered(&r),
        vec![kimmy_storage::MarkedRange {
            origin: o,
            from: Hlc::new(base + 1, 0),
            through: Hlc::new(h, 0)
        }],
        "R holds o1 and o1024 as state below its position"
    );

    let mut stalls = PeerStalls::new();
    let first = sync_once_with(&r.engine, a.addr, SECRET, None, &mut stalls).await.unwrap();
    assert!(first.truncated, "the first window is cut on L's entry at H: {first:?}");
    for _ in 0..4 {
        let outcome = sync_once_with(&r.engine, a.addr, SECRET, None, &mut stalls).await.unwrap();
        if !outcome.truncated {
            break;
        }
    }
    assert!(
        covered(&r).is_empty(),
        "o1024, at the tied stamp, is served and released: {:?}",
        covered(&r)
    );
}

#[tokio::test]
async fn a_span_whose_lowest_entry_the_peer_collected_does_not_stop_replication_from_it() {
    // The first of the two ways a span's bottom is not served: the peer has
    // collected it. R holds x10 and x2900 of origin X as state; A collected
    // x0..x10 and holds the rest, then writes. The first form of ADR-172 asked
    // from x10 on every pull and was served the same 1,024 superseded entries,
    // truncated, until R's own retention collected the mark. The span now
    // resumes past what A served, the write arrives in three pulls, and a
    // later round names nothing: A provably lacks x10.
    let a = node().await;
    let r = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    sync(&a, &r).await;
    let x = kimmy_core::NodeId::generate();
    let now = kimmy_storage::physical_now_ms();
    let entry = |i: u64| {
        let wall = if i <= 10 { now - 2 * DAY_SECS * 1_000 + i } else { now + i };
        kimmy_core::OplogEntry {
            stamp: kimmy_core::Stamp::new(Hlc::new(wall, 0), x, Epoch::ZERO),
            kind: kimmy_core::OpKind::Insert,
            collection: ca.id,
            doc_id: Some(DocId::String(format!("x{i}"))),
            body: Some(bson::serialize_to_vec(&doc! { "_id": format!("x{i}") }).unwrap()),
            meta: None,
        }
    };
    let history: Vec<kimmy_core::OplogEntry> = (0..3_000).map(entry).collect();
    let end = history.last().unwrap().stamp;
    let mut theirs = kimmy_core::VersionVector::new();
    theirs.observe(end);
    a.engine.apply_peer_batch(&theirs, &history, end.hlc, true).unwrap();
    let holes = [DocId::String("x10".into()), DocId::String("x2900".into())];
    let holed: Vec<kimmy_core::OplogEntry> = history
        .iter()
        .filter(|e| !e.doc_id.as_ref().is_some_and(|id| holes.contains(id)))
        .cloned()
        .collect();
    r.engine.apply_peer_batch(&theirs, &holed, end.hlc, true).unwrap();
    let mut progress = kimmy_storage::SnapshotProgress::of_collection(ca.id);
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = a.engine.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        // 24 = 4 x 6, the most measured
        kimmy_storage::test_pull::counted(
            &mut pages_applied,
            24,
            r.engine.apply_snapshot_page(a.engine.node_id(), &mut progress, &page).unwrap(),
        );
    }
    assert_eq!(
        r.engine.held_ranges_covered_by(&r.engine.witnessed_vector().unwrap()).unwrap(),
        vec![kimmy_storage::MarkedRange {
            origin: kimmy_core::Origin::new(x, kimmy_core::Epoch::ZERO),
            from: history[10].stamp.hlc,
            through: history[2_900].stamp.hlc
        }],
        "R holds x10 and x2900 as state"
    );

    a.engine
        .collect_garbage_at(now, kimmy_storage::RetentionPolicy::new(DAY_SECS, DAY_SECS))
        .unwrap();
    assert!(
        a.engine.oplog_collected_through().unwrap() >= history[10].stamp.hlc,
        "A collected x10"
    );
    a.engine.insert(&ca, doc! { "_id": "late" }).unwrap();

    let mut stalls = PeerStalls::new();
    let mut pulls = Vec::new();
    loop {
        let outcome =
            sync_once_with(&r.engine, a.addr, SECRET, None, &mut stalls).await.expect("pull");
        let truncated = outcome.truncated;
        pulls.push(outcome);
        if !truncated || pulls.len() >= 10 {
            break;
        }
    }
    let superseded: Vec<usize> = pulls.iter().map(|p| p.superseded).collect();
    eprintln!(
        "collected-lowest span walk: {} pulls, superseded per pull {superseded:?}",
        pulls.len()
    );
    let cr = r.engine.get_collection("shop", "orders").unwrap();
    assert!(
        r.engine.get(&cr, &DocId::String("late".into())).unwrap().is_some(),
        "the later write arrives from A: {superseded:?}"
    );
    assert_eq!(pulls.len(), 3, "the 2,890 entries A holds inside the span, a window at a time");
    assert_eq!(
        r.engine.held_ranges_covered_by(&r.engine.witnessed_vector().unwrap()).unwrap().len(),
        1,
        "x2900 was released and x10 is still held"
    );

    let again = sync_once_with(&r.engine, a.addr, SECRET, None, &mut stalls).await.unwrap();
    assert_eq!(again.total(), 0, "A provably lacks x10, so the span is not named again: {again:?}");
}

#[tokio::test]
async fn a_peer_moving_on_the_origin_does_not_re_walk_an_answered_span() {
    // A answered R's span without d10 or d20, so the span is left out. A then
    // takes d10 below the resume point and moves on O's origin. Entries below
    // the resume point were walked and did not carry d10, and a move re-walking
    // from the bottom costs the whole span on every tick of a busy origin, so
    // the round does not name the span again: it pulls d30 alone. d10 waits for
    // the record's expiry (`MARKS_REASK_AFTER`), which the resume points' unit
    // test pins.
    let (o, a, r) = holed_members(30, &[10, 20], &[10, 20]).await;
    let mut stalls = PeerStalls::new();
    let first = sync_once_with(&r.engine, a.addr, SECRET, None, &mut stalls).await.unwrap();
    assert_eq!(first.superseded, 9, "{first:?}");
    let second = sync_once_with(&r.engine, a.addr, SECRET, None, &mut stalls).await.unwrap();
    assert_eq!(second.total(), 0, "{second:?}");

    let d10 = o
        .engine
        .entries_for_peer(Hlc::ZERO, usize::MAX, kimmy_storage::WalkScope::Background)
        .unwrap()
        .entries
        .into_iter()
        .find(|e| e.doc_id == Some(DocId::String("d10".into())))
        .unwrap();
    a.engine.apply_batch(&[d10]).unwrap();
    let co = o.engine.get_collection("shop", "orders").unwrap();
    o.engine.insert(&co, doc! { "_id": "d30" }).unwrap();
    sync_once(&a.engine, o.addr, SECRET, None).await.unwrap();

    let third = sync_once_with(&r.engine, a.addr, SECRET, None, &mut stalls).await.unwrap();
    assert_eq!((third.applied, third.superseded), (1, 0), "d30 alone: {third:?}");
    let spans = r.engine.held_ranges_covered_by(&r.engine.witnessed_vector().unwrap()).unwrap();
    assert!(
        spans.len() == 1 && spans[0].from < spans[0].through,
        "d10 and d20 still held: {spans:?}"
    );
}

#[tokio::test]
async fn continuous_writes_on_a_span_origin_do_not_re_walk_the_span_every_tick() {
    // The livelock a re-ask from the bottom brings back under continuous
    // writes. R's span, d10 to d4990, is wider than the scaled-down ceiling
    // below: 4,979 entries A holds, five windows. A lacks both ends, so
    // nothing in the span is ever released and it stays that wide, and O keeps
    // writing. Once the span has been walked, each tick must bring R the new
    // writes in one pull, never re-walking the span.
    const CEILING: usize = 4; // a tick's pull ceiling, scaled down from MAX_PULLS_PER_CONTACT
    const PER_TICK: usize = 10;
    let (o, a, r) = holed_members(5_000, &[10, 4_990], &[10, 4_990]).await;
    let co = o.engine.get_collection("shop", "orders").unwrap();
    let cr = r.engine.get_collection("shop", "orders").unwrap();
    let mut stalls = PeerStalls::new();

    let mut walk = 0;
    loop {
        walk += 1;
        let outcome = sync_once_with(&r.engine, a.addr, SECRET, None, &mut stalls).await.unwrap();
        if !outcome.truncated {
            break;
        }
        assert!(walk < 20, "the first walk must end");
    }
    assert!(walk > CEILING, "the span must be wider than the ceiling: {walk} pulls");

    for tick in 0..3 {
        let docs = (0..PER_TICK).map(|i| doc! { "_id": format!("t{tick}-{i}") }).collect();
        o.engine.insert_many(&co, docs).unwrap();
        drain(&a, &o).await;

        let mut pulls = Vec::new();
        loop {
            let outcome =
                sync_once_with(&r.engine, a.addr, SECRET, None, &mut stalls).await.unwrap();
            let truncated = outcome.truncated;
            pulls.push(outcome);
            if !truncated || pulls.len() >= CEILING {
                break;
            }
        }
        let superseded: Vec<usize> = pulls.iter().map(|p| p.superseded).collect();
        assert!(
            pulls.len() < CEILING && !pulls.last().unwrap().truncated,
            "tick {tick} hit the ceiling: {superseded:?}"
        );
        assert!(
            pulls.len() <= PER_TICK.div_ceil(1024) + 1,
            "tick {tick}: {} pulls for {PER_TICK} new entries: {superseded:?}",
            pulls.len()
        );
        for i in 0..PER_TICK {
            let id = DocId::String(format!("t{tick}-{i}"));
            assert!(r.engine.get(&cr, &id).unwrap().is_some(), "tick {tick}'s writes arrive");
        }
    }
}

#[tokio::test]
async fn a_span_the_peer_answered_is_not_named_again_on_the_next_round() {
    // The resume points' wiring through the round. R and A share the holes at
    // d10 and d20, so A serves the nine entries between and can release
    // neither mark. With one `PeerStalls` across two rounds, the second names
    // nothing and pulls nothing.
    let (_o, a, r) = holed_members(30, &[10, 20], &[10, 20]).await;
    let mut stalls = PeerStalls::new();

    let (first, logged) =
        logged_during(sync_once_with(&r.engine, a.addr, SECRET, None, &mut stalls)).await;
    let first = first.unwrap();
    assert!(logged.iter().any(|l| l.contains(ASKING_MARKED)), "R names the span: {logged:?}");
    assert_eq!(first.superseded, 9, "A serves the span's entries it holds, d11..d19: {first:?}");

    let second = sync_once_with(&r.engine, a.addr, SECRET, None, &mut stalls).await.unwrap();
    assert_eq!(second.total(), 0, "a span answered to the tail is not named again: {second:?}");
}

#[tokio::test]
async fn a_requester_naming_spans_asks_a_sender_that_ignores_them_for_no_more_than_before() {
    // A sender that predates ADR-172 ignores `marked`, and one that predates
    // ADR-171 does not skip either. Neither can be run here, so each is what
    // it serves a request with: `entries_for_peer` for the release before
    // ADR-171, `entries_for_peer_holding` for ADR-171's. What they are asked
    // is what this build asks.
    let (o, a, r) = holed_members(30, &[10, 20], &[10, 20]).await;
    let held = r.engine.witnessed_vector().unwrap();
    let theirs = a.engine.version_vector().unwrap();
    let spans = r.engine.held_ranges_covered_by(&held).unwrap();
    assert!(held.behind(&theirs).is_none(), "R is behind A on nothing");

    // Behind on nothing, a requester before ADR-172 sends no request. This one
    // asks from A's newest stamp, never from the span's bottom.
    let from = entries_threshold(&held, &theirs, &spans).expect("a member holding spans asks");
    let before_171 =
        a.engine.entries_for_peer(from, 1024, kimmy_storage::WalkScope::Background).unwrap();
    assert!(
        before_171.exhausted && before_171.entries.len() <= 1,
        "served from A's newest stamp, not the span's bottom: {:?}",
        before_171.entries
    );
    let adr_171 = a
        .engine
        .entries_for_peer_holding(from, 1024, Some(&held), kimmy_storage::WalkScope::Background)
        .unwrap();
    assert!(adr_171.exhausted && adr_171.entries.is_empty(), "{:?}", adr_171.entries);

    // Behind, the request is the one a requester before ADR-172 sends.
    let co = o.engine.get_collection("shop", "orders").unwrap();
    o.engine.insert_many(&co, (0..100).map(|i| doc! { "_id": format!("e{i}") }).collect()).unwrap();
    sync_once(&a.engine, o.addr, SECRET, None).await.unwrap();
    let theirs = a.engine.version_vector().unwrap();
    assert!(held.behind(&theirs).is_some());
    assert_eq!(entries_threshold(&held, &theirs, &spans), held.behind(&theirs));
}

#[tokio::test]
async fn a_span_the_peer_has_collected_is_served_what_remains_and_never_a_snapshot() {
    // The horizon is judged on `held`, never on a span (ADR-172). A has
    // collected S; a span below A's horizon must not make the pull a
    // snapshot. R takes what A still has, and S's mark waits for R's own
    // retention.
    let (a, r, ca, s) = a_member_holding_a_repaired_entry_below_its_position().await;
    let later = kimmy_storage::physical_now_ms() + 36 * HOUR_MS;
    move_clocks_36_hours(&[&a, &r]);
    a.engine.apply_batch(&[entry_stamped(ca.id, later)]).unwrap();
    a.engine
        .collect_garbage_at(
            later + HOUR_MS,
            kimmy_storage::RetentionPolicy::new(DAY_SECS, DAY_SECS),
        )
        .unwrap();
    assert!(a.engine.oplog_collected_through().unwrap() >= s, "A collected S");

    let (outcome, logged) = logged_during(sync_once(&r.engine, a.addr, SECRET, None)).await;
    let outcome = outcome.unwrap();
    assert!(logged.iter().any(|l| l.contains(ASKING_MARKED)), "R names the span: {logged:?}");
    assert!(
        !logged.iter().any(|l| l.contains(SNAPSHOT_FALLBACK)),
        "a span below the peer's horizon is never a snapshot: {logged:?}"
    );
    assert_eq!(outcome.applied, 1, "R takes the later write: {outcome:?}");
    assert!(
        r.engine.version_vector().unwrap().get(a.engine.origin()) < s,
        "S is gone from A, so R's mark stays for R's own retention"
    );
}

#[tokio::test]
async fn a_peer_that_missed_collected_history_is_still_named_and_still_snapshots() {
    // The control for both. B holds A's first write but never received the
    // second, and A has since collected it. B lacks something gone: A names
    // it on the first round that sees it, and serves it a snapshot rather
    // than a silent gap.
    let a = node().await;
    let b = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": "a-1" }).unwrap();
    sync(&a, &b).await;
    a.engine.insert(&ca, doc! { "_id": "a-missed" }).unwrap();
    let cb = b.engine.get_collection("shop", "orders").unwrap();
    b.engine.insert(&cb, doc! { "_id": "b-1" }).unwrap();
    b.engine.insert(&cb, doc! { "_id": "b-2" }).unwrap();
    sync_once(&a.engine, b.addr, SECRET, None).await.unwrap();

    let later = kimmy_storage::physical_now_ms() + 36 * HOUR_MS;
    // Thirty-six hours pass for both members: their clocks, as the clock bound reads them, are where the write
    // is. (A peer far ahead of a member is what the bound refuses and clamps, and is not what this tests.)
    for member in [&a, &b] {
        member.engine.set_clock_offset_for_tests((37 * HOUR_MS) as i64);
    }
    a.engine.apply_batch(&[entry_stamped(ca.id, later)]).unwrap();
    a.engine
        .collect_garbage_at(
            later + HOUR_MS,
            kimmy_storage::RetentionPolicy::new(DAY_SECS, DAY_SECS),
        )
        .unwrap();
    a.engine.insert(&ca, doc! { "_id": "a-after" }).unwrap();

    let outcome = sync_once(&a.engine, b.addr, SECRET, None).await.unwrap();
    assert!(
        outcome.behind_ms > DAY_SECS * 1_000,
        "B lacks a collected write of A's, 36 hours behind: it is stale: {outcome:?}"
    );

    let (pulled, logged) = logged_during(sync_once(&b.engine, a.addr, SECRET, None)).await;
    let pulled = pulled.unwrap();
    assert!(
        logged.iter().any(|line| line.contains(SNAPSHOT_FALLBACK)),
        "served as a snapshot, and the recorder sees the line that says so: {logged:?}"
    );
    assert_eq!(pulled.superseded, 0, "served as a snapshot, not from the oplog: {pulled:?}");
    for id in ["a-missed", "a-after"] {
        assert!(
            b.engine.get(&cb, &DocId::String(id.into())).unwrap().is_some(),
            "{id} must arrive"
        );
    }
    let second = sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    assert_eq!(second.total(), 0, "{second:?}");
}

// -----------------------------------------------------------------------
// The cross-member divergence check (ADR-133)
// -----------------------------------------------------------------------

/// Reproduce the outside-visible shape of finding 14 directly, without
/// depending on its now-fixed cause: a witnessed vector that claims to cover
/// a peer's advertised one while a collection that peer holds is simply
/// missing here.
///
/// This checks the mechanism at `sync_once`'s level — that `outcome.divergent`
/// actually names the stranded collection. It is deliberately *not* offered
/// as proof that every other signal stays quiet: on this code path
/// `SyncOutcome`'s other fields (`lag_ms`, `applied`, `superseded`, `ddl`,
/// `ddl_refused`, `unknown_collection`) are `Default::default()` by
/// construction, whether or not anything is wrong, so asserting them here
/// would pass for any input and prove nothing. The real proof that the rest
/// of the signal surface stays healthy while this one moves is
/// `the_replication_loop_reports_a_stranded_collection_while_every_other_signal_stays_healthy`
/// below, which drives the actual hooks `kimmy-api`'s metrics are pushed
/// through.
#[tokio::test]
async fn the_divergence_check_finds_a_collection_the_witness_wrongly_claims_to_cover() {
    let a = node().await;
    let b = node().await;

    let ca = a.engine.create_collection("shop", "stranded").unwrap();
    a.engine.insert(&ca, doc! { "_id": "1" }).unwrap();

    // B is made to believe it has witnessed everything A has advertised,
    // without ever applying the entries that created the collection or its
    // document — exactly what a truncated window's absorbed vector looked
    // like from outside.
    let theirs = a.engine.version_vector().unwrap();
    b.engine.apply_peer_batch(&theirs, &[], Hlc::ZERO, true).unwrap();
    assert!(b.engine.witnessed_vector().unwrap().behind(&theirs).is_none(), "the false belief");
    assert!(b.engine.get_collection("shop", "stranded").is_err(), "and yet B does not have it");

    let probe = Some(DivergenceProbe { id: ca.id, mine_count: None, mine_at: None });
    let outcome = sync_once(&b.engine, a.addr, SECRET, probe).await.unwrap();

    assert_eq!(
        outcome.divergent,
        Some(BTreeSet::from([ca.id])),
        "the check must catch what the witnessed vector hides: {outcome:?}"
    );
}

/// A genuinely converged pair reports nothing divergent — the gauge's
/// resting state. `mine_count` comes from a real `count_by_id`, the way
/// `kimmy-cluster::peers` actually builds a probe, not a hardcoded value —
/// hardcoding it here would exercise the existence half only and never the
/// count comparison against genuine engine state.
#[tokio::test]
async fn a_converged_cluster_has_no_divergence() {
    let a = node().await;
    let b = node().await;

    let ca = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": "from-a" }).unwrap();
    sync(&a, &b).await;
    sync(&a, &b).await; // both directions witness the other's tail

    let mine_count = b.engine.count_by_id(ca.id).unwrap();
    let probe = Some(DivergenceProbe { id: ca.id, mine_count, mine_at: None });
    let outcome = sync_once(&b.engine, a.addr, SECRET, probe).await.unwrap();
    assert_eq!(outcome.divergent, Some(BTreeSet::new()), "{outcome:?}");
}

/// A round whose pull does not reach the peer's true tail — the backlog
/// exceeds the batch cap — must not spend a message on the check at all:
/// `exhausted` is exactly the fact that a truncated window can fake, so the
/// check must not run on the strength of a batch that was itself truncated.
#[tokio::test]
async fn a_round_that_does_not_reach_the_peers_tail_skips_the_check_entirely() {
    use kimmy_cluster::protocol::MAX_BATCH;

    let a = node().await;
    let b = node().await;

    let ca = a.engine.create_collection("shop", "orders").unwrap();
    // Comfortably over the batch cap, so the first pull is truncated and
    // `exhausted` reads `false`.
    for i in 0..(MAX_BATCH + 200) {
        a.engine.insert(&ca, doc! { "_id": format!("d{i}") }).unwrap();
    }

    let probe = Some(DivergenceProbe { id: ca.id, mine_count: None, mine_at: None });
    let first = sync_once(&b.engine, a.addr, SECRET, probe).await.unwrap();
    assert!(first.applied > 0, "a genuine catch-up round: {first:?}");
    assert!(!first.exhausted, "the batch cap truncated this round's window: {first:?}");
    assert_eq!(first.divergent, None, "not checked, not found clean: {first:?}");
}

/// A round whose pull *does* reach the peer's true tail — the whole backlog
/// fits under the batch cap — runs the check too, on the same round, and it
/// correctly finds nothing wrong. This is what closes the gap a
/// nothing-to-pull-only gate leaves open on a busy cluster: a round that is
/// still pulling something is not automatically exempt, only a round whose
/// pull was itself truncated is.
#[tokio::test]
async fn a_round_that_reaches_the_peers_tail_runs_the_check_and_finds_nothing_wrong() {
    let a = node().await;
    let b = node().await;

    let ca = a.engine.create_collection("shop", "orders").unwrap();
    for i in 0..40 {
        a.engine.insert(&ca, doc! { "_id": format!("d{i}") }).unwrap();
    }

    let probe = Some(DivergenceProbe { id: ca.id, mine_count: None, mine_at: None });
    let first = sync_once(&b.engine, a.addr, SECRET, probe).await.unwrap();
    assert!(first.applied > 0, "a genuine catch-up round: {first:?}");
    assert!(first.exhausted, "40 entries fit comfortably under the batch cap: {first:?}");
    assert_eq!(first.divergent, Some(BTreeSet::new()), "checked, and correctly clean: {first:?}");
}

/// The probed collection's count is the only document read this exchange
/// performs — the bound `Engine::count_by_id` and `next_probe` exist to
/// keep. A second, unprobed collection with a *real* count mismatch costs
/// nothing this round: its existence is compared by id, never by walking
/// it, and its count is simply not asked for.
///
/// The mismatch on "big" is manufactured with `apply_peer_batch` rather than
/// a local write on B, deliberately: a local write on B would itself trip
/// the peer-staleness guard (`divergence_probe_for`) and suppress the probe
/// for an unrelated reason, which would not test the bound this case exists
/// to pin.
#[tokio::test]
async fn only_the_probed_collection_is_ever_counted() {
    let a = node().await;
    let b = node().await;

    let ca = a.engine.create_collection("shop", "small").unwrap();
    a.engine.insert(&ca, doc! { "_id": "1" }).unwrap();
    let big = a.engine.create_collection("shop", "big").unwrap();
    for i in 0..500 {
        a.engine.insert(&big, doc! { "_id": format!("d{i}") }).unwrap();
    }
    sync(&a, &b).await;
    sync(&a, &b).await;

    // A's "big" grows further; B is made to believe it has already
    // witnessed the growth without ever applying it — a real, genuine count
    // mismatch B does not know about, on a collection neither side is
    // probing this round.
    a.engine.insert(&big, doc! { "_id": "extra-on-a" }).unwrap();
    let theirs = a.engine.version_vector().unwrap();
    b.engine.apply_peer_batch(&theirs, &[], Hlc::ZERO, true).unwrap();

    let mine_count = b.engine.count_by_id(ca.id).unwrap();
    let probe = Some(DivergenceProbe { id: ca.id, mine_count, mine_at: None });
    let outcome = sync_once(&b.engine, a.addr, SECRET, probe).await.unwrap();
    assert_eq!(
        outcome.divergent,
        Some(BTreeSet::new()),
        "the unprobed collection's real count divergence is out of scope this round: {outcome:?}"
    );
}

/// A peer that has simply not pulled this node's own recent writes yet must
/// not be flagged divergent on their strength — that is ordinary
/// replication lag, indistinguishable from real divergence by a symmetric
/// count comparison alone, which is exactly why `divergence_probe_for` is
/// asymmetric. A is the requester and is *ahead* of B on A's own writes; B
/// has not pulled them, so B's answer would report a stale, lower count for
/// the same collection if asked.
#[tokio::test]
async fn a_peer_that_has_not_pulled_this_nodes_own_writes_is_not_flagged_divergent() {
    let a = node().await;
    let b = node().await;

    let ca = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": "0" }).unwrap();
    sync(&a, &b).await;
    sync(&a, &b).await; // converged: both hold one document

    // A writes more; B never pulls. From A's side there is nothing new to
    // pull *from B*, so A's own gate reads "nothing to pull" — but B is the
    // one behind here, not A.
    for i in 1..=500 {
        a.engine.insert(&ca, doc! { "_id": i.to_string() }).unwrap();
    }

    let mine_count = a.engine.count_by_id(ca.id).unwrap();
    let probe = Some(DivergenceProbe { id: ca.id, mine_count, mine_at: None });
    let outcome = sync_once(&a.engine, b.addr, SECRET, probe).await.unwrap();
    assert_eq!(
        outcome.divergent,
        Some(BTreeSet::new()),
        "B merely trails A; the guard must suppress the stale count, not report it: {outcome:?}"
    );
}

/// The real proof that the silence claim holds: run the actual replication
/// loop, with `on_round`, the hook `kimmyd` wires straight into
/// `kimmy-api`'s metrics, and watch it while a stranded collection sits
/// undetected on the level below `sync_once`'s reported fields (which the
/// mechanism-level test above cannot use as evidence — see its own
/// comment). `on_round` is what `kimmy_sync_failures_total`,
/// `kimmy_sync_peers_backing_off`, `kimmy_sync_ddl_refused_total` and
/// `kimmy_sync_divergent_collections` are pushed from. `on_lag` is a
/// second, independent check on the same run: `kimmy_replication_lag_seconds`
/// is not pushed from it in production — `kimmyd` wires `on_lag: None`
/// (`node.rs`) and computes the gauge from `lag_vectors` when it is read
/// instead — but the hook still exists on `ReplicationConfig`, and this
/// test installs it anyway to confirm the loop never once saw a nonzero
/// lag while the divergence stayed silent, on the same run `on_round`
/// checked.
#[tokio::test]
async fn the_replication_loop_reports_a_stranded_collection_while_every_other_signal_stays_healthy()
{
    use kimmy_cluster::{ReplicationConfig, RoundReport, SeedSource, replicate};

    let a = node().await;
    let b = node().await;

    let ca = a.engine.create_collection("shop", "stranded").unwrap();
    a.engine.insert(&ca, doc! { "_id": "1" }).unwrap();

    let theirs = a.engine.version_vector().unwrap();
    b.engine.apply_peer_batch(&theirs, &[], Hlc::ZERO, true).unwrap();
    assert!(b.engine.get_collection("shop", "stranded").is_err());

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
    let (lag_tx, mut lag_rx) = tokio::sync::mpsc::unbounded_channel::<u64>();
    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(vec![a.addr])], SECRET.into(), b.addr);
    config.sync_interval = Duration::from_millis(100);
    config.discovery_interval = Duration::from_millis(100);
    config.on_round = Some(Arc::new(move |report| {
        let _ = tx.send(report);
    }));
    config.on_lag = Some(Arc::new(move |lag| {
        let _ = lag_tx.send(lag);
    }));
    let looping = tokio::spawn(replicate(Arc::clone(&b.engine), config));

    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let mut confirmed = 0usize;
    while confirmed == 0 {
        let report = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| panic!("the gauge-feeding report never confirmed the divergence"))
            .expect("the loop must keep reporting");
        assert_eq!(report.failed, 0, "nothing about this failed a round: {report:?}");
        assert_eq!(report.backing_off, 0, "the peer answered every round: {report:?}");
        assert_eq!(report.ddl_refused, 0, "nothing was refused: {report:?}");
        confirmed = report.divergent_collections;
    }
    // The report only counts, so this is `stranded` by construction and not by
    // name: the node holds no other collection, and A takes no write once the
    // loop starts, so nothing else can differ for the count half to confirm.
    // Adding a collection here, or a writer, makes `1` mean nothing.
    assert_eq!(confirmed, 1, "exactly the one stranded collection");
    looping.abort();

    // Drain what `on_lag` saw across the whole run: it must never have
    // reported anything but 0 — the exact reading finding 14 left on every
    // member throughout.
    let mut lags = Vec::new();
    while let Ok(lag) = lag_rx.try_recv() {
        lags.push(lag);
    }
    assert!(!lags.is_empty(), "on_lag must have fired at least once");
    assert!(lags.iter().all(|&l| l == 0), "lag must read 0 throughout: {lags:?}");
}

/// Finding 14's own precondition was a member more than one batch behind —
/// the shape of a modest, continuously busy cluster, not an idle one. A gate
/// on "nothing left to pull" alone would never fire here, because there is
/// always something new to pull. The check must also run whenever a round's
/// own pull reaches the peer's tail, batch cap or not, so detection does not
/// go dark for the whole duration of ordinary write traffic.
#[tokio::test]
async fn the_check_still_runs_while_a_round_keeps_finding_new_entries_to_pull() {
    use kimmy_cluster::{ReplicationConfig, RoundReport, SeedSource, replicate};

    // How busy the cluster is, and how it is busy. Three documents rewritten
    // between rounds is a handful of entries per round, well under the batch
    // cap, so a round pulling them still reaches the peer's tail.
    //
    // They are *rewritten*, never added to. That is what lets the assertion
    // below name a collection the report only ever counts: `busy` holds
    // exactly `BUSY_DOCS` live documents on A from before the hole is
    // induced until the end of the run, so the count half can never report
    // it, and the one collection this check can ever confirm is `stranded`.
    // Growing the collection instead — as this test used to — makes B
    // legitimately behind on `busy`'s count at every probe: the loop reads
    // B's own count once per tick, before the round pulls anything
    // (`peers.rs`), while A answers the probe with a live count a round trip
    // later, and nothing defers that probe, because the count half's gate
    // drops one only for a peer that trails *this* node and is still
    // advancing (ADR-145, ADR-146) — which A, the node B pulls from, never
    // does. `busy` then confirms beside `stranded`, correctly, and the gauge
    // reads 2 or 1 depending on nothing but how the writer's bursts fall
    // against the rounds.
    const BUSY_DOCS: usize = 3;

    let a = node().await;
    let b = node().await;

    // B converges on `busy` the ordinary way, before the hole exists. That
    // is not tidiness: it is what keeps the *divergence check* the only
    // thing that can find the stranded collection. A round whose batch stops
    // at an entry for a collection this node does not hold plans a snapshot
    // from that peer on the strength of the stop alone (ADR-148), and that
    // snapshot brings every collection — including `stranded`. Leaving B
    // without `busy` at the start makes the writer's very first rewrite such
    // an entry, so the hole is closed by the repair path before the check
    // has reported anything, and this test passes with the check switched
    // off entirely. With `busy` already here, every entry B ever pulls is
    // for a collection B holds, and nothing but the check can name
    // `stranded`.
    let busy = a.engine.create_collection("shop", "busy").unwrap();
    for i in 0..BUSY_DOCS {
        a.engine.insert(&busy, doc! { "_id": format!("h{i}"), "seq": 0i64 }).unwrap();
    }
    sync(&a, &b).await;
    let busy_here = b.engine.get_collection("shop", "busy").expect("B holds the busy collection");
    assert_eq!(
        b.engine.count(&busy_here, kimmy_storage::WalkScope::Request).unwrap(),
        BUSY_DOCS as u64,
        "and all of its documents"
    );

    // Only now the collection that gets stranded, and the induced hole: B's
    // witness claims to cover the creation it never applied.
    let stranded = a.engine.create_collection("shop", "stranded").unwrap();
    a.engine.insert(&stranded, doc! { "_id": "1" }).unwrap();

    // One more `busy` entry on top, and the reason is the same one as
    // above. `VersionVector::behind` is an inclusive threshold and
    // `entries_for_peer` serves the window *at or after* it, so the newest
    // entry the hole covers is re-served on B's very first pull. If that
    // entry is one of `stranded`'s, B stops at a collection it does not
    // hold and takes the ADR-148 snapshot instead of waiting for the check.
    // Whatever sits at the top of the covered window must therefore belong
    // to a collection B already holds — the assertion in the loop below
    // guards this, and will fail loudly if these lines are ever reordered.
    a.engine
        .replace(&busy, &DocId::String("h0".into()), doc! { "_id": "h0", "seq": 0i64 }, true)
        .unwrap();

    let theirs0 = a.engine.version_vector().unwrap();
    b.engine.apply_peer_batch(&theirs0, &[], Hlc::ZERO, true).unwrap();
    assert!(b.engine.get_collection("shop", "stranded").is_err());

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(vec![a.addr])], SECRET.into(), b.addr);
    config.sync_interval = Duration::from_millis(100);
    config.discovery_interval = Duration::from_millis(100);
    config.on_round = Some(Arc::new(move |report| {
        let _ = tx.send(report);
    }));
    let looping = tokio::spawn(replicate(Arc::clone(&b.engine), config));

    // The writer runs until it is told to stop rather than a fixed number of
    // times, so that on a slow or contended machine this cannot quietly
    // become a test of an idle cluster — the one shape it exists to rule
    // out. It yields between writes because `#[tokio::test]` is a
    // *current-thread* runtime: both nodes' listeners, B's replication loop
    // and this writer share one thread, and an unbroken burst of writes is a
    // blocking section on it. Each write costs milliseconds, so a burst that
    // does not yield starves the very loop this test is waiting on, and on a
    // two-core runner it starves it for longer than the burst interval.
    let writing = Arc::new(AtomicBool::new(true));
    let a_engine = Arc::clone(&a.engine);
    let keep_writing = Arc::clone(&writing);
    let writer = tokio::spawn(async move {
        let mut seq = 0i64;
        while keep_writing.load(Ordering::Relaxed) {
            seq += 1;
            for i in 0..BUSY_DOCS {
                let id = DocId::String(format!("h{i}"));
                let doc = doc! { "_id": format!("h{i}"), "seq": seq };
                a_engine.replace(&busy, &id, doc, true).unwrap();
                tokio::task::yield_now().await;
            }
            tokio::time::sleep(Duration::from_millis(60)).await;
        }
    });

    // How far B has followed the rewrites. Every rise is a round that found
    // new entries and pulled them.
    let seq_on_b = || {
        b.engine
            .get(&busy_here, &DocId::String("h0".into()))
            .unwrap()
            .and_then(|d| d.get_i64("seq").ok())
            .unwrap_or(-1)
    };

    // Two conditions, one wait: the check confirms the stranded collection,
    // and rounds go on finding new entries to pull after it has. The second
    // is what keeps this a test of a busy cluster rather than of an idle
    // one; the doc comment above says why an idle cluster would exercise
    // none of it.
    //
    // The budget is not sized from what this needs when nothing goes wrong —
    // three checked contacts to confirm and one more for the rewrites to
    // reach B, four ticks, some 400 ms. It is sized so that a round which
    // hangs and burns `REQUEST_TIMEOUT` (30 s, `transport.rs`), plus the
    // peer backoff behind it, still leaves room for those contacts. On a
    // two-core runner with the rest of the suite in parallel that is the
    // shape this deadline must not mistake for a check that never ran.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    let mut confirmed = 0usize;
    let mut at_confirmation = -1i64;
    let (mut checked, mut skipped, mut failed) = (0usize, 0usize, 0usize);
    while confirmed == 0 || seq_on_b() <= at_confirmation {
        let report = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "the check did not confirm and keep running under sustained write load: \
                     confirmed={confirmed} checks={checked} skips={skipped} failed={failed} \
                     seq on B={} (at confirmation {at_confirmation})",
                    seq_on_b()
                )
            })
            .expect("the loop must keep reporting");
        // The check must be the only thing that can find `stranded`. A
        // batch that stops at a collection this node lacks plans a snapshot
        // from the peer on the strength of the stop alone (ADR-148), and
        // that snapshot closes the hole — leaving this test green with the
        // check switched off entirely. See the setup above for what keeps
        // it from happening.
        assert_eq!(
            report.entries_skipped_unknown_collection, 0,
            "no batch may stop at the collection B lacks, or the repair path closes the hole \
             before the check reports it: {report:?}"
        );
        checked += report.divergence_checks;
        skipped += report.divergence_skips;
        failed += report.failed;
        // Latched at the first non-zero reading: the confirmed finding is a
        // level, and the repair a confirmation plans against the peer
        // (ADR-148) may close it again while this loop is still running.
        if confirmed == 0 && report.divergent_collections > 0 {
            confirmed = report.divergent_collections;
            at_confirmation = seq_on_b();
        }
    }
    assert_eq!(confirmed, 1, "the stranded collection, and only it, despite the concurrent writes");
    assert!(checked > 0, "confirmed from rounds that ran the check: checks={checked}");

    writing.store(false, Ordering::Relaxed);
    looping.abort();
    writer.abort();
}

/// P6's own reproduction, at the network level: finding 14's more serious
/// half was 500 and 517 documents missing from collections that existed,
/// correctly named, on every member — the case a names-only check would
/// have missed entirely, and the stated reason the count half of this check
/// exists at all. It must confirm through the real `replicate()` loop even
/// when this node holds several collections, so the probe rotation
/// naturally cycles away from the divergent one between contacts — the
/// exact shape that left the gauge structurally unable to move before this
/// was fixed (see `DivergenceTracker::observe`'s own documentation).
#[tokio::test]
async fn a_count_divergence_confirms_through_the_real_loop_despite_other_collections() {
    use kimmy_cluster::{ReplicationConfig, RoundReport, SeedSource, replicate};

    let a = node().await;
    let b = node().await;

    let mut collections = Vec::new();
    for name in ["alpha", "beta", "gamma", "delta"] {
        let c = a.engine.create_collection("shop", name).unwrap();
        a.engine.insert(&c, doc! { "_id": "0" }).unwrap();
        collections.push(c);
    }
    sync(&a, &b).await;
    sync(&a, &b).await; // converged: every collection holds one document on both

    // "gamma" grows further on A; B is made to believe it has already
    // witnessed the growth without ever applying it -- a real count
    // divergence B does not know about, on a collection whose name and
    // existence agree everywhere.
    let gamma = &collections[2];
    for i in 1..=20 {
        a.engine.insert(gamma, doc! { "_id": i.to_string() }).unwrap();
    }
    let theirs = a.engine.version_vector().unwrap();
    b.engine.apply_peer_batch(&theirs, &[], Hlc::ZERO, true).unwrap();

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(vec![a.addr])], SECRET.into(), b.addr);
    config.sync_interval = Duration::from_millis(50);
    config.discovery_interval = Duration::from_millis(50);
    config.on_round = Some(Arc::new(move |report| {
        let _ = tx.send(report);
    }));
    let looping = tokio::spawn(replicate(Arc::clone(&b.engine), config));

    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let mut confirmed = 0usize;
    while confirmed == 0 {
        let report = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| {
                panic!("the count divergence never confirmed through the real loop")
            })
            .expect("the loop must keep reporting");
        confirmed = report.divergent_collections;
    }
    assert_eq!(confirmed, 1, "gamma's count divergence, despite alpha/beta/delta rotating through");
    looping.abort();
}

/// **The positive control.** Until a test drives
/// `kimmy_sync_divergent_collections` off `0` and back to `0`, a dead gauge
/// and a working one are indistinguishable, and no cluster round may cite a
/// `0` reading as evidence of anything: the reading a broken gauge produces
/// is the reading a healthy cluster produces.
///
/// Both directions matter, and each fails for a different reason. Off `0`
/// catches a gauge that never moves — a tracker that never confirms, a
/// finding never folded in, a hook never called. Back to `0` catches a gauge
/// that sticks, which is worse than one that never fires: an alert an
/// operator cannot clear by fixing the thing it reported is the one they
/// disable, which lands the cluster in exactly the state this gauge exists
/// to prevent.
///
/// The confirmation gate is asserted at the moment the gauge moves rather
/// than separately: `divergence_checks` counts contacts in which the check
/// actually ran, so requiring at least two of them before the gauge leaves
/// `0` is the existence half's "two consecutive contacts with the same peer"
/// rule, measured through the real loop (ADR-133, ADR-135).
#[tokio::test]
async fn the_divergence_gauge_leaves_zero_and_returns_to_zero_through_the_real_loop() {
    use kimmy_cluster::{ReplicationConfig, RoundReport, SeedSource, replicate};

    let a = node().await;
    let b = node().await;

    // A holds a collection B does not, and B believes it has already
    // witnessed everything A holds — so nothing about this fails a round,
    // no counter moves, and the lag gauge reads 0. The state the check
    // exists for.
    let ca = a.engine.create_collection("shop", "stranded").unwrap();
    a.engine.insert(&ca, doc! { "_id": "1" }).unwrap();
    let theirs = a.engine.version_vector().unwrap();
    b.engine.apply_peer_batch(&theirs, &[], Hlc::ZERO, true).unwrap();
    assert!(b.engine.get_collection("shop", "stranded").is_err());

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(vec![a.addr])], SECRET.into(), b.addr);
    config.sync_interval = Duration::from_millis(100);
    config.discovery_interval = Duration::from_millis(100);
    config.on_round = Some(Arc::new(move |report| {
        let _ = tx.send(report);
    }));
    let looping = tokio::spawn(replicate(Arc::clone(&b.engine), config));

    // Off 0.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let mut checks = 0usize;
    let mut skips = 0usize;
    let mut confirmed = 0usize;
    while confirmed == 0 {
        let report = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| panic!("the gauge never left 0: a dead gauge reads exactly this"))
            .expect("the loop must keep reporting");
        assert_eq!(report.failed, 0, "nothing about this failed a round: {report:?}");
        checks += report.divergence_checks;
        skips += report.divergence_skips;
        confirmed = report.divergent_collections;
        if confirmed > 0 {
            assert!(
                checks >= 2,
                "the existence half confirms across two consecutive contacts, never one: \
                 the gauge moved after {checks} checked contact(s)"
            );
        }
    }
    assert_eq!(confirmed, 1, "exactly the one stranded collection");
    assert_eq!(skips, 0, "nothing here has a backlog to truncate a round: {skips}");

    // Back to 0, on the repair `operations.md` tells an operator to make:
    // B now holds the collection it lacked, so the next contact with the
    // same peer no longer finds it and the level falls.
    b.engine.create_collection("shop", "stranded").unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let mut cleared = confirmed;
    while cleared != 0 {
        let report = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| panic!("a resolved divergence left a permanent scar on the gauge"))
            .expect("the loop must keep reporting");
        cleared = report.divergent_collections;
    }
    looping.abort();
}

/// The same control at the level the loop composes, without the timers: one
/// checked contact is a *pending* finding and the gauge stays at 0; the
/// second consecutive contact with the same peer confirms it; the contact
/// after the repair clears it. `sync_once` and `DivergenceTracker` are the
/// two real pieces `replicate()` puts together, so this pins the boundary
/// exactly rather than waiting for a tick to land on the right side of it.
#[tokio::test]
async fn one_checked_contact_is_pending_and_the_second_moves_the_gauge() {
    let a = node().await;
    let b = node().await;

    let ca = a.engine.create_collection("shop", "stranded").unwrap();
    a.engine.insert(&ca, doc! { "_id": "1" }).unwrap();
    let theirs = a.engine.version_vector().unwrap();
    b.engine.apply_peer_batch(&theirs, &[], Hlc::ZERO, true).unwrap();

    let mut tracker = kimmy_storage::DivergenceTracker::new();
    let mut contact = |outcome: kimmy_storage::SyncOutcome| {
        let peer = outcome.peer.expect("the handshake introduces the peer");
        let existence = outcome.divergent.expect("the round reached the tail, so it checked");
        let found = existence.len();
        tracker.observe(peer, kimmy_storage::DivergenceFindings { existence, count: None });
        (found, tracker.confirmed_count())
    };

    // Found on the first contact, and deliberately not reported: a race
    // between the peer's version vector and its collection list, read a
    // message apart, produces exactly this and does not recur.
    let first = sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    assert_eq!(contact(first), (1, 0), "one contact is a pending finding, not a gauge reading");

    // Two consecutive contacts with the same peer: confirmed, and the gauge
    // leaves 0.
    let second = sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    assert_eq!(contact(second), (1, 1), "the gauge must be able to leave 0");

    // And falls again once the divergence is gone, rather than holding a
    // value nothing an operator does can clear.
    b.engine.create_collection("shop", "stranded").unwrap();
    let third = sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    assert_eq!(contact(third), (0, 0), "a resolved finding clears on its own next check");
}

/// What tells a quiet cluster from a blind one (ADR-135). ADR-133's skip is
/// correct and stays — a round whose pull the batch cap truncated cannot
/// distinguish "the peer genuinely holds a collection I lack" from "I have
/// not applied the entry that creates it here yet" — but while it applies,
/// `kimmy_sync_divergent_collections` reading 0 means *not checked*, and the
/// gauge alone cannot say so.
///
/// So the skipped count must rise for exactly the rounds the check did not
/// run on, and the checked count must not: an operator's alert rule turns on
/// the checked count still moving, and a checked count that ticked up for a
/// round nobody checked would make the blind state read as the healthy one.
#[tokio::test]
async fn a_cap_truncated_round_counts_a_skip_and_never_a_check() {
    use kimmy_cluster::protocol::MAX_BATCH;
    use kimmy_cluster::{ReplicationConfig, RoundReport, SeedSource, replicate};

    let a = node().await;
    let b = node().await;

    // Comfortably over the batch cap, so B's first pull is truncated and
    // its round cannot reach A's tail.
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    for i in 0..(MAX_BATCH + 200) {
        a.engine.insert(&ca, doc! { "_id": format!("d{i}") }).unwrap();
    }

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(vec![a.addr])], SECRET.into(), b.addr);
    config.sync_interval = Duration::from_millis(100);
    config.discovery_interval = Duration::from_millis(100);
    config.on_round = Some(Arc::new(move |report| {
        let _ = tx.send(report);
    }));
    let looping = tokio::spawn(replicate(Arc::clone(&b.engine), config));

    // A live loop on a loaded machine can have a round of its own fail now and
    // then, or a transient skip, so no *count* of either is asserted flat across
    // it. What is asserted is the ordering the claim is about, which a transient
    // cannot fake: a skip before the first check, never a check without one,
    // and then a run of checked rounds with no further skip.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let mut checks = 0usize;
    let mut skips = 0usize;
    while checks == 0 {
        let report = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| panic!("the check never ran once the backlog drained"))
            .expect("the loop must keep reporting");
        assert_eq!(report.failed, 0, "the backlog is not a failure: {report:?}");
        if report.divergence_checks > 0 {
            assert!(
                skips >= 1,
                "the truncated round must have been counted as a skip before any check was: \
                 skips={skips}"
            );
        }
        checks += report.divergence_checks;
        // A failed round is counted as a skip too (ADR-145); what is asserted
        // is skips that are not failures, so a truncated round counted as a
        // failure instead of a skip still fails the test.
        skips += report.divergence_skips.saturating_sub(report.failed);
    }
    // The backlog drained: the check ran because B holds everything A does.
    let cb = b.engine.get_collection("shop", "orders").expect("B holds the collection");
    assert_eq!(
        b.engine.count(&cb, kimmy_storage::WalkScope::Request).unwrap(),
        (MAX_BATCH + 200) as u64,
        "the check ran while B was still behind"
    );

    // And the blindness belongs to the backlog, not to the node: once the
    // pull reaches the tail, rounds are checked and none is skipped. Three
    // checked rounds in a row with no skip, the run restarting at any round
    // that skips or is not checked; a drained cluster that went on skipping
    // never completes it.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let mut streak = 0usize;
    while streak < 3 {
        let report = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| {
                panic!("a drained cluster stopped being checked: a streak of {streak}")
            })
            .expect("the loop must keep reporting");
        streak = if report.divergence_checks > 0 && report.divergence_skips == 0 {
            streak + 1
        } else {
            0
        };
    }
    looping.abort();
}

/// Seed `count` documents into `collection` on `node` as one commit — one
/// oplog entry each, which is what the tests below want, without paying an
/// fsync per document to get them.
fn seed(node: &Node, collection: &kimmy_storage::CollectionMeta, count: usize) {
    let docs = (0..count).map(|i| doc! { "_id": format!("d{i}") }).collect();
    node.engine.insert_many(collection, docs).unwrap();
}

/// Start `replicate` against one peer and report every tick, at `interval`.
/// Discovery is left far shorter than the sync interval so the peer is
/// resolved before the tick that matters, whichever arm of the loop wins the
/// first race.
fn drain_loop(
    from: &Node,
    peer: std::net::SocketAddr,
    interval: Duration,
) -> (tokio::task::JoinHandle<()>, tokio::sync::mpsc::UnboundedReceiver<kimmy_cluster::RoundReport>)
{
    use kimmy_cluster::{ReplicationConfig, RoundReport, SeedSource, replicate};

    let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(vec![peer])], SECRET.into(), from.addr);
    config.sync_interval = interval;
    config.discovery_interval = Duration::from_millis(10);
    config.on_round = Some(Arc::new(move |report| {
        let _ = tx.send(report);
    }));
    (tokio::spawn(replicate(Arc::clone(&from.engine), config)), rx)
}

/// [`drain_loop`], with `peer` already a member, so the loop's first tick
/// contacts it whichever arm of the loop wins the first race, and a long
/// interval needs no second tick to find it.
fn drain_loop_knowing(
    from: &Node,
    peer: &Node,
    interval: Duration,
) -> (tokio::task::JoinHandle<()>, tokio::sync::mpsc::UnboundedReceiver<kimmy_cluster::RoundReport>)
{
    use kimmy_cluster::{Members, ReplicationConfig, RoundReport, SeedSource, replicate};

    let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
    let members = Members::default();
    members.insert_for_test(peer.addr, peer.engine.node_id());
    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(vec![peer.addr])], SECRET.into(), from.addr);
    config.sync_interval = interval;
    config.discovery_interval = Duration::from_millis(10);
    config.members = Some(members);
    config.on_round = Some(Arc::new(move |report| {
        let _ = tx.send(report);
    }));
    (tokio::spawn(replicate(Arc::clone(&from.engine), config)), rx)
}

/// ADR-157's own measure. A member five batches behind catches up inside one
/// tick, rather than one batch per tick with the member idle in between: a
/// tick keeps pulling from a peer while the pull before it came back at the
/// cap. Before this, 5,000 entries were five ticks — twenty-five seconds at
/// the default interval, and the same arithmetic is the seventy minutes a
/// quarter-million-entry backlog took to drain.
///
/// Counted in *contacts* rather than in seconds: a contact is a peer per
/// tick, and `divergence_checks + divergence_skips` is exactly one per
/// contact (ADR-145), so the report says how many ticks the peer was
/// contacted on without the test timing anything. Removing the arm that sends
/// a truncated peer round the queue again (`AfterPull::Again` in `peers.rs`)
/// puts it back at one batch per contact, and this reads five contacts.
/// Deleting only its `draining.push_back(contact)` drops the unfinished
/// contact instead, which counts no check and no skip, so the ticks are
/// counted too, and that reads five ticks.
///
/// The claim is contacts, so the runner's speed is kept out of it. The tick's
/// budget is its interval (ADR-157), and at 2 s a slow runner spent it before
/// the fifth pull and took a second contact. At 20 s no runner does, and the
/// peer is a member before the first tick, so that tick drains the backlog: one
/// contact. Reverted, a tick every 20 s reads five inside the deadline.
#[tokio::test]
async fn a_peer_five_batches_behind_is_drained_inside_one_tick() {
    use kimmy_cluster::protocol::MAX_BATCH;

    let a = node().await;
    let b = node().await;

    let entries = MAX_BATCH * 4 + 904; // 5,000, and five pulls to carry them
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    seed(&a, &ca, entries);

    let (looping, mut rx) = drain_loop_knowing(&b, &a, Duration::from_secs(20));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(150);
    let (mut contacts, mut ticks) = (0usize, 0usize);
    while b.engine.count_by_id(ca.id).unwrap() != Some(entries as u64) {
        let report = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| panic!("the backlog never drained"))
            .expect("the loop must keep reporting");
        assert_eq!(report.failed, 0, "a backlog is not a failure: {report:?}");
        contacts += report.divergence_checks + report.divergence_skips;
        ticks += 1;
    }
    looping.abort();

    // Both, because the two ways back to one batch per tick read differently:
    // a truncated contact that ends counts a skip, one that is dropped
    // unfinished counts nothing and only the tick count sees it.
    assert_eq!(
        (contacts, ticks),
        (1, 1),
        "five batches must drain in one tick's contact; took {contacts} contacts over {ticks} ticks"
    );
}

/// The other side of the drain, and the one that matters most: the budget is
/// the tick's own interval, so a backlog deeper than a tick can drain leaves
/// the rest for the next tick rather than overrunning the period the loop's
/// timing and ADR-154's overrun warning hang off.
///
/// At an interval of one millisecond the budget is spent by the time the
/// first pull of any tick returns, so every tick makes exactly one pull and
/// three batches take three contacts. The two contacts that end on a
/// truncated pull are counted as exactly one skip each and never as a check:
/// ADR-133's cap-truncation skip is per contact, whatever a contact pulled,
/// and a tick that gave up mid-drain has not earned the check any more than
/// a single truncated round had. Reverting the `Instant::now() < deadline`
/// half of that branch in `peers.rs` drains all three batches inside the
/// first tick, which leaves one contact that ran the check and no truncated
/// contact at all.
#[tokio::test]
async fn a_tick_stops_pulling_when_its_budget_is_spent_and_counts_one_skip() {
    use kimmy_cluster::protocol::MAX_BATCH;

    let a = node().await;
    let b = node().await;

    let ca = a.engine.create_collection("shop", "orders").unwrap();
    seed(&a, &ca, MAX_BATCH * 2 + 100);

    let (looping, mut rx) = drain_loop(&b, a.addr, Duration::from_millis(1));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut truncated = 0usize;
    loop {
        let report = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| panic!("the check never ran once the backlog drained"))
            .expect("the loop must keep reporting");
        assert_eq!(report.failed, 0, "a backlog is not a failure: {report:?}");
        if report.divergence_checks > 0 {
            assert_eq!(report.divergence_skips, 0, "the tick that drained it: {report:?}");
            break;
        }
        if report.divergence_skips > 0 {
            assert_eq!(
                report.divergence_skips, 1,
                "one contact, one skip, however many pulls it made: {report:?}"
            );
            truncated += 1;
        }
    }
    looping.abort();

    assert!(
        truncated >= 2,
        "a budget of a millisecond leaves a batch per tick, so two batches must have ended a \
         tick still truncated; {truncated} did"
    );
}

/// A drain that gets through the backlog ends on a pull short of the cap,
/// and that pull reached the peer's tail: the tick's *last* contact with the
/// peer decides, so the contact counts one check and no skip, where the same
/// backlog was a skip on every tick until it drained before ADR-157. The
/// pulls before the last one are not checked and not counted — a truncated
/// pull earns the check no more inside a drain than it did on its own.
///
/// Reverting `outcome.truncated = window_truncated;` in `transport.rs`
/// leaves the loop nothing to drain on, and the first contact is a skip.
///
/// **The tick's budget is out of the question.** A tick's budget is its interval
/// (ADR-157), so at 2 s a host stall (a loaded runner, a paused process) of the
/// first pull's apply spent it before the second pull, the contact ended
/// truncated by the budget, and the report read one skip and no check: the
/// failure this test is meant to catch, for a reason that is not the one under
/// test. The interval is an hour here, which no stall spends, and the peer is
/// already a member so the first tick contacts it. That a *budget* that is spent
/// ends a contact as a skip is
/// `a_tick_stops_pulling_when_its_budget_is_spent_and_counts_one_skip`'s claim, at
/// an interval of a millisecond.
#[tokio::test]
async fn a_drain_that_ends_short_of_the_cap_is_checked_on_its_last_pull() {
    use kimmy_cluster::protocol::MAX_BATCH;

    let a = node().await;
    let b = node().await;

    let ca = a.engine.create_collection("shop", "orders").unwrap();
    let entries = MAX_BATCH + 200;
    seed(&a, &ca, entries);

    let (looping, mut rx) = drain_loop_knowing(&b, &a, Duration::from_secs(3600));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let report = loop {
        let report = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| panic!("the peer was never contacted"))
            .expect("the loop must keep reporting");
        if report.divergence_checks + report.divergence_skips > 0 {
            break report;
        }
    };
    looping.abort();

    assert_eq!(report.failed, 0, "{report:?}");
    assert_eq!(report.divergence_checks, 1, "the last pull reached the tail: {report:?}");
    assert_eq!(report.divergence_skips, 0, "and nothing before it was a skip: {report:?}");
    assert_eq!(
        b.engine.count_by_id(ca.id).unwrap(),
        Some(entries as u64),
        "both pulls landed inside the one tick"
    );
}

/// A tick that spends its whole budget draining must not overrun the interval
/// it owns *as a matter of course*, because ADR-154's overrun warning means
/// "this member's sync tick was stuck" and is written to be one line per
/// stall. The budget is therefore spent against a margin: another pull is
/// started only when the pull before it would have fitted in what is left
/// (`Contact::fits_before`, ADR-157).
///
/// **Read from what the loop reports, and from a floor the test fixes, not
/// from a price it measures.** The test used to count ticks that overran the
/// interval against ticks the budget cut short, at an interval priced from one
/// pull. A host stall (a loaded runner, a paused process) inflated the price so
/// no tick was cut short, or made the ticks overrun for its own reasons, and
/// the test failed identically with and without the margin. It then read each
/// tick's report (how many pulls it made, `pulls.serve.count`, and how its
/// contacts ended, `pulls.contacts`) but still priced a pull by the cheapest
/// of five and set the interval at 3.6 times it, and so still assumed that no
/// later pull cost less than 0.9 of that price. A host that was slow while the
/// five were priced and faster after, or stalled through all of them, broke the
/// assumption (one stalled run priced a pull at 1.1 s and made five pulls in a
/// 4 s tick).
///
/// Every pull is now held for a fixed floor: the relay injects `FLOOR / 2` on
/// each of a pull's two sequential request-reply turns (`AskVersions -> Vectors`
/// and `AskEntries -> Entries`), even when pulls reuse a persistent pooled
/// stream (ADR-297), so **no pull takes less than `FLOOR`, whatever the host
/// does**: a stall only adds to it. The interval is 3.9 floors. With a margin, a fourth pull would need
/// the first three, which took at least three floors, to leave more than the
/// slowest of them, at least one, so that four pulls fit in 3.9 floors, which
/// they cannot: **no tick makes more than three pulls.** That is a fact about
/// the margin and the floor and not about how fast the host is. Without the
/// margin (`Instant::now() < deadline`) a fourth pull starts whenever the third
/// ended with any time left, which three pulls of up to 1.3 floors each leave;
/// on a host that is not that quick the mutation goes unseen by this test, and
/// is never reported as a failure of the margin. Two assertions:
///
/// 1. **The budget cut a drain short**, at least once: a precondition. With
///    24 batches behind a tick of three pulls and no more it holds unless the
///    host made every pull of every tick fit alone in the interval, which a
///    floor of 3.9 does not allow.
/// 2. **No tick made more than three pulls.** This is the claim. Reverting
///    `fits_before` to `Instant::now() < deadline` lets a tick whose pulls ran
///    at near the floor make a fourth, and this is what fails.
///
/// **That a tick drains several batches is not asserted here**, because no
/// interval makes it a fact about the margin and not about the host. A second
/// pull is started only when the first left more than its own duration of the
/// interval, so a runner on which a pull takes longer than half of 3.9 floors
/// makes one pull per tick, correctly, and the test, which used to require two,
/// failed with "25 pulls in 25 contacts, at most 1 in a tick" (reproduced in
/// Docker on 2 CPUs with eight busy loops competing, three runs in three). The
/// interval cannot be widened to leave room for the host without the bound in
/// assertion 2 going with it. The drain arm is held by
/// `a_peer_five_batches_behind_is_drained_inside_one_tick`, whose interval is
/// 20 s: with that arm reverted it reads five contacts where it expects one.
#[tokio::test]
async fn a_tick_that_spends_its_budget_draining_does_not_overrun_its_interval() {
    use kimmy_cluster::ContactEnd;
    use kimmy_cluster::protocol::MAX_BATCH;

    let a = node().await;
    let b = node().await;

    const BATCHES: usize = 24;
    let entries = MAX_BATCH * BATCHES;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    seed(&a, &ca, entries);
    // The relay adds `FLOOR / 2` on each of a pull's two sequential request-reply
    // turns (`AskVersions -> Vectors` and `AskEntries -> Entries`), even when
    // pulls reuse a persistent pooled stream (ADR-297), so no pull is cheaper
    // than the floor.
    const FLOOR: Duration = Duration::from_millis(500);
    let relay = delayed_relay(a.addr, FLOOR).await;
    let interval = FLOOR.mul_f64(3.9);

    let (looping, mut rx) = drain_loop(&b, relay, interval);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(180);
    let (mut budget_ends, mut most_pulls, mut ticks) = (0u64, 0u64, 0usize);
    while b.engine.count_by_id(ca.id).unwrap() != Some(entries as u64) {
        let report = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| panic!("the backlog never drained"))
            .expect("the loop must keep reporting");
        assert_eq!(report.failed, 0, "a backlog is not a failure: {report:?}");
        ticks += 1;
        budget_ends += report.pulls.contacts[ContactEnd::Budget.slot()];
        most_pulls = most_pulls.max(report.pulls.serve.count);
    }
    looping.abort();

    assert!(
        budget_ends >= 1,
        "the budget must have cut a drain short, or this run says nothing: {budget_ends} \
         contacts ended on it in {ticks} ticks, at an interval of {interval:?} for a floor of \
         {FLOOR:?}"
    );
    assert!(
        most_pulls <= 3,
        "a tick must not start a pull the budget's margin says will not fit: one made \
         {most_pulls} pulls, at an interval of {interval:?} for a floor of {FLOOR:?}"
    );
}

/// Captures the tick-overrun warning's fields, not just whether it fired
/// (contrast the drain-budget test above): where the tick's time went, summed across
/// its pulls, and the peer its pulls summed to the most wall time against.
/// A hand-written `Subscriber` rather than a subscriber crate: one line is the
/// whole question, and it is not worth a test-only logging dependency.
#[derive(Clone, Default)]
struct OverrunCapture(Arc<std::sync::Mutex<Option<OverrunFields>>>);

#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct OverrunFields {
    serve_ms: u64,
    wait_ms: u64,
    apply_ms: u64,
    slowest_peer: String,
    slowest_peer_ms: u64,
}

impl tracing::Subscriber for OverrunCapture {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::Id {
        tracing::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::Id, _: &tracing::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut visitor = OverrunVisitor::default();
        event.record(&mut visitor);
        if visitor.is_overrun {
            *self.0.lock().unwrap() = Some(visitor.fields);
        }
    }

    fn enter(&self, _: &tracing::Id) {}

    fn exit(&self, _: &tracing::Id) {}
}

#[derive(Default)]
struct OverrunVisitor {
    is_overrun: bool,
    fields: OverrunFields,
}

impl tracing::field::Visit for OverrunVisitor {
    /// Every field of a `warn!` call reaches a `Subscriber` through this one
    /// method unless a `record_i64`/`record_u64`/etc. override intercepts it
    /// first, and none does here (as a one-line message check relies on for
    /// `message`) — so `elapsed_secs`, `serve_ms` and the rest, though they
    /// are `u64` values at the call site, arrive as their plain `{:?}`
    /// rendering, and a `String` field arrives quoted.
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        let rendered = format!("{value:?}");
        match field.name() {
            "message" if rendered.contains("a sync tick took longer") => self.is_overrun = true,
            "serve_ms" => self.fields.serve_ms = rendered.parse().unwrap_or(0),
            "wait_ms" => self.fields.wait_ms = rendered.parse().unwrap_or(0),
            "apply_ms" => self.fields.apply_ms = rendered.parse().unwrap_or(0),
            "slowest_peer_ms" => self.fields.slowest_peer_ms = rendered.parse().unwrap_or(0),
            "slowest_peer" => self.fields.slowest_peer = rendered.trim_matches('"').to_string(),
            _ => {}
        }
    }
}

/// The tick-overrun warning names why it ran long, so an operator reads the
/// cause from the log line alone rather than needing a sampler — round
/// 0440's teardown could only be explained by reading one: ~13 s waiting for
/// the writer behind a replicated drop's purge, ~10 s apply, 0.1 s serve.
///
/// Unlike the drain-budget test above, this test wants an overrun on the
/// very first tick, not a calibrated one that sometimes avoids it — so the
/// interval is a millisecond, far under any real pull's cost, rather than
/// priced against the machine.
#[tokio::test]
async fn the_tick_overrun_warning_names_its_phase_split_and_slowest_peer() {
    use kimmy_cluster::protocol::MAX_BATCH;

    let a = node().await;
    let b = node().await;

    const BATCHES: usize = 4;
    let entries = MAX_BATCH * BATCHES;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    seed(&a, &ca, entries);

    let capture = OverrunCapture::default();
    let captured = Arc::clone(&capture.0);
    let _not_alone = a_second_dispatcher();
    let _recording = tracing::subscriber::set_default(capture);

    let (looping, mut rx) = drain_loop(&b, a.addr, Duration::from_millis(1));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while b.engine.count_by_id(ca.id).unwrap() != Some(entries as u64) {
        tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| panic!("the backlog never drained"))
            .expect("the loop must keep reporting");
        if captured.lock().unwrap().is_some() {
            break;
        }
    }
    looping.abort();

    let fields = captured.lock().unwrap().clone().expect("a tick overran and was captured");
    assert!(
        fields.serve_ms + fields.wait_ms + fields.apply_ms > 0,
        "the phase split must account for some of the tick's time: {fields:?}"
    );
    assert_eq!(
        fields.slowest_peer,
        a.addr.to_string(),
        "the only peer this tick could have contacted: {fields:?}"
    );
    assert!(
        fields.slowest_peer_ms > 0,
        "the slowest peer's own pulls must have taken measurable time: {fields:?}"
    );
}

/// A tick's contact with a peer at the pull ceiling, run against a fake peer,
/// and what the tick said about it.
///
/// The peer gets the handshake right and advertises an origin far ahead of
/// this member. Every pull is answered unexhausted with one entry of that
/// origin, below the advertised vector so it is never deferred. `fresh` picks
/// the entry: a new document each pull, which a real drain deeper than the
/// ceiling looks like, or the one document this member already applied, which
/// moves nothing — ADR-157's residual.
///
/// **The interval is priced, not chosen**, for the reason the drain-budget
/// test above gives: a pull's cost belongs to the machine. Here the budget
/// must never be what ends the contact, so the price is the slowest of
/// `PRICED_PULLS` pulls against the fake, and the interval `margin`
/// ceilings' worth of it. No margin survives every change of load between
/// the pricing and the tick: one pull priced at three ceilings, on a machine
/// that got busier, saw the tick's pulls come to 3.6 times the one timed,
/// and the budget ended the contact at 107 pulls. So [`held_to_the_ceiling`]
/// checks the premise and prices again when it failed.
struct CeilingTick {
    pulls: usize,
    failed: usize,
    ceiling_infos: usize,
    ceiling_warns: usize,
}

/// The tick at the ceiling, with the budget out of the way: a tick that
/// ended short of the ceiling with no ceiling line was ended by its budget,
/// so it tested nothing, and the fixture runs again at twice the margin. A
/// tick past the ceiling is returned as it is: that is what a missing
/// ceiling looks like.
async fn held_to_the_ceiling(fresh: bool) -> CeilingTick {
    let mut margin = 6;
    for _ in 0..4 {
        let tick = a_tick_at_the_pull_ceiling(fresh, margin).await;
        let lines = tick.ceiling_infos + tick.ceiling_warns;
        if tick.pulls >= kimmy_cluster::MAX_PULLS_PER_CONTACT || lines > 0 || tick.failed > 0 {
            return tick;
        }
        margin *= 2;
    }
    panic!("every tick's budget ran out before the ceiling, up to {} ceilings' worth", margin / 2);
}

async fn a_tick_at_the_pull_ceiling(fresh: bool, margin: u32) -> CeilingTick {
    use kimmy_cluster::protocol::prove;
    use kimmy_cluster::{
        MAX_PULLS_PER_CONTACT, ReplicationConfig, RoundReport, SeedSource, replicate,
    };

    let b = node().await;
    let coll = b.engine.create_collection("shop", "orders").unwrap();
    let origin = kimmy_core::Origin::new(kimmy_core::NodeId::generate(), kimmy_core::Epoch::ZERO);
    let collection = coll.id;
    let entry = move |n: u64| kimmy_core::OplogEntry {
        stamp: kimmy_core::Stamp::new(Hlc::new(1_000 + n, 0), origin.node, origin.epoch),
        kind: kimmy_core::OpKind::Insert,
        collection,
        doc_id: Some(DocId::String(format!("d{n}"))),
        body: Some(bson::serialize_to_vec(&doc! { "_id": format!("d{n}") }).unwrap()),
        meta: None,
    };
    if !fresh {
        b.engine.apply_remote(&coll, &entry(0)).unwrap();
    }
    let mut theirs = kimmy_core::VersionVector::new();
    theirs.insert(origin, Hlc::new(1_000_000, 0));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fake = listener.local_addr().unwrap();
    let pulls = Arc::new(AtomicUsize::new(0));
    tokio::spawn({
        let pulls = Arc::clone(&pulls);
        async move {
            let tls = kimmy_cluster::tls::ClusterTls::new().unwrap();
            while let Ok((tcp, _)) = listener.accept().await {
                let acceptor = tls.acceptor();
                let (theirs, pulls) = (theirs.clone(), Arc::clone(&pulls));
                tokio::spawn(async move {
                    let Ok(mut stream) = acceptor.accept(tcp).await else { return };
                    let binding = kimmy_cluster::tls::binding(stream.get_ref().1).unwrap();
                    let Ok(Message::Hello { nonce, .. }) = read_frame(&mut stream).await else {
                        return;
                    };
                    let welcome = Message::Welcome {
                        node: origin.node,
                        nonce: vec![7; 32],
                        proof: prove(SECRET, &nonce, &binding),
                        protocol: Some(kimmy_cluster::protocol::PROTOCOL),
                        schema: Some(kimmy_cluster::protocol::SCHEMA),
                        epoch: Some(kimmy_core::Epoch::from_u64(1)),
                        guard: None,
                    };
                    if write_frame(&mut stream, &welcome).await.is_err() {
                        return;
                    }
                    let Ok(Message::Confirm { .. }) = read_frame(&mut stream).await else {
                        return;
                    };
                    while let Ok(message) = read_frame(&mut stream).await {
                        let answer = match message {
                            Message::AskVersions { .. } => Message::Vectors {
                                servable: theirs.clone(),
                                witnessed: theirs.clone(),
                                facts: None,
                                facts_gen: None,
                                echo: None,
                                replay_from: None,
                                newest_epochs: Vec::new(),
                            },
                            Message::AskEntries { .. } => {
                                let n = pulls.fetch_add(1, Ordering::SeqCst) as u64;
                                let served = entry(if fresh { n } else { 0 });
                                let scanned_to = served.stamp.hlc;
                                Message::Entries {
                                    entries: vec![served],
                                    scanned_to,
                                    exhausted: false,
                                    passed_through: None,
                                }
                            }
                            _ => return,
                        };
                        if write_frame(&mut stream, &answer).await.is_err() {
                            return;
                        }
                    }
                });
            }
        }
    });

    const PRICED_PULLS: usize = 8;
    let mut slowest = Duration::ZERO;
    for _ in 0..PRICED_PULLS {
        let priced = std::time::Instant::now();
        let one = sync_once(&b.engine, fake, SECRET, None).await.expect("a pull to price");
        slowest = slowest.max(priced.elapsed());
        assert!(one.truncated, "the fake must read as truncated, or this tests nothing: {one:?}");
    }
    let interval = slowest * (margin * MAX_PULLS_PER_CONTACT as u32);
    let priced_pulls = pulls.load(Ordering::SeqCst);

    let lines = CeilingLines::default();
    let (infos, warns) = (Arc::clone(&lines.info), Arc::clone(&lines.warn));
    let _not_alone = a_second_dispatcher();
    let _recording = tracing::subscriber::set_default(lines);

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(vec![fake])], SECRET.into(), b.addr);
    config.sync_interval = interval;
    config.discovery_interval = Duration::from_millis(10);
    config.on_round = Some(Arc::new(move |report| {
        let _ = tx.send(report);
    }));
    let looping = tokio::spawn(replicate(Arc::clone(&b.engine), config));

    // The first tick that reached the peer. Nothing else pulls until the next
    // tick, a whole interval later, so what is read at its report is that
    // tick's alone.
    let deadline = tokio::time::Instant::now() + interval * 4 + Duration::from_secs(10);
    let tick = loop {
        let report = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| panic!("no tick reached the peer"))
            .expect("the loop must keep reporting");
        let seen = pulls.load(Ordering::SeqCst) - priced_pulls;
        if seen > 0 {
            break CeilingTick {
                pulls: seen,
                failed: report.failed,
                ceiling_infos: infos.load(Ordering::SeqCst),
                ceiling_warns: warns.load(Ordering::SeqCst),
            };
        }
    };
    looping.abort();
    tick
}

/// The ceiling lines, by level, counted on this test's thread only.
#[derive(Clone, Default)]
struct CeilingLines {
    info: Arc<AtomicUsize>,
    warn: Arc<AtomicUsize>,
}

impl tracing::Subscriber for CeilingLines {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::Id {
        tracing::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::Id, _: &tracing::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut line = CeilingLine(false);
        event.record(&mut line);
        if line.0 {
            match *event.metadata().level() {
                tracing::Level::WARN => self.warn.fetch_add(1, Ordering::SeqCst),
                tracing::Level::INFO => self.info.fetch_add(1, Ordering::SeqCst),
                _ => 0,
            };
        }
    }

    fn enter(&self, _: &tracing::Id) {}

    fn exit(&self, _: &tracing::Id) {}
}

/// Whether an event is the pull-ceiling line, by its message.
struct CeilingLine(bool);

impl tracing::field::Visit for CeilingLine {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" && format!("{value:?}").contains("pull ceiling reached") {
            self.0 = true;
        }
    }
}

/// ADR-157's residual, closed by its addendum. A peer answering every pull
/// with a window this member already holds, unexhausted, moves nothing and
/// still reads as truncated, so the drain would pull again until the tick's
/// deadline. The ceiling ends the contact at `MAX_PULLS_PER_CONTACT`, and
/// because nothing was applied in any of those pulls the line is a warning.
/// Reverting the ceiling in `peers.rs` lets the tick pull until its deadline:
/// several times the ceiling.
#[tokio::test]
async fn a_peer_serving_windows_that_move_nothing_is_held_to_the_pull_ceiling() {
    let tick = held_to_the_ceiling(false).await;
    assert_eq!(tick.failed, 0, "a ceiling is not a failure");
    assert_eq!(
        tick.pulls,
        kimmy_cluster::MAX_PULLS_PER_CONTACT,
        "one contact, held to the ceiling, with budget left for about twice as many more"
    );
    assert_eq!((tick.ceiling_warns, tick.ceiling_infos), (1, 0), "nothing applied: one warning");
}

/// The same ceiling reached by a real drain: every pull applied a new
/// document. The contact still ends at the ceiling — the spill ADR-157's
/// addendum prices — but a drain that is making progress is not a peer to
/// suspect, so the line is at info, not a warning.
#[tokio::test]
async fn a_drain_deeper_than_the_ceiling_spills_to_the_next_tick_without_a_warning() {
    let tick = held_to_the_ceiling(true).await;
    assert_eq!(tick.failed, 0, "a ceiling is not a failure");
    assert_eq!(tick.pulls, kimmy_cluster::MAX_PULLS_PER_CONTACT, "held to the ceiling as well");
    assert_eq!((tick.ceiling_warns, tick.ceiling_infos), (0, 1), "entries applied: one info line");
}

/// A pull that fails ends the tick's contact with that peer. The round goes
/// through the health backoff it always did, and the tick does not spend the
/// rest of its budget dialling a member that has just refused it — a
/// failure is not a truncation, and nothing about it says another pull would
/// do better.
///
/// The relay hands exactly one connection through, so the tick's first pull
/// is a real, cap-truncated round and the pull the drain wants next cannot
/// connect at all. Exactly one failure, and the contact it ends is one skip
/// (ADR-145). Reverting the `contact.finish()` in the `Err` arm of
/// `peers.rs` to a `draining.push_back(contact)` retries the failure until
/// the budget runs out, and this reads a tick of them.
#[tokio::test]
async fn a_pull_that_fails_ends_the_contact_rather_than_being_retried_inside_the_tick() {
    use kimmy_cluster::protocol::MAX_BATCH;

    let a = node().await;
    let b = node().await;

    let ca = a.engine.create_collection("shop", "orders").unwrap();
    seed(&a, &ca, MAX_BATCH + 200);
    // Cut the relay as soon as pull #1's batch commits on `b` (after pull #1
    // has already read its truncated `Entries` frame, before pull #2 runs in
    // the same tick) so the persistent pooled stream and every fresh redial
    // both fail on pull #2.
    let mut b_events = b.engine.subscribe();
    let (cut_tx, cut_rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let _ = b_events.recv().await;
        let _ = cut_tx.send(());
    });
    let relay = relay_one_connection_until_cut(a.addr, cut_rx).await;

    let (looping, mut rx) = drain_loop(&b, relay, Duration::from_secs(2));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let report = loop {
        let report = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| panic!("the second pull never failed"))
            .expect("the loop must keep reporting");
        if report.failed > 0 {
            break report;
        }
    };
    looping.abort();

    assert_eq!(report.failed, 1, "the failure ends the contact, it is not retried: {report:?}");
    assert_eq!(report.divergence_checks, 0, "a failed round has not checked: {report:?}");
    assert_eq!(report.divergence_skips, 1, "and is the contact's one skip: {report:?}");
    assert_eq!(
        report.pulls.contacts[kimmy_cluster::ContactEnd::Failed.slot()],
        1,
        "and is the one contact counted as ended by a failure (ADR-175): {report:?}"
    );
}

/// A byte relay to `target` that hands the first connection through until
/// `cut` fires, then tears down the relayed connection and closes every later
/// one: a member whose inbound replication completes until the test freezes it
/// and then never again (even when the client reuses a persistent stream per
/// ADR-297). TLS runs end to end through it, so the channel binding holds and
/// the relayed exchange is a real round — a relay that terminated TLS could
/// not do this (see `man_in_the_middle`). The listener stays bound for the
/// life of the test — dropping it would free the port for another test in the
/// same process to bind — and every connection after the first is accepted and
/// dropped at once, so each later dial fails on a socket the peer closed
/// rather than on anything with a timer in it.
async fn relay_one_connection_until_cut(
    target: std::net::SocketAddr,
    cut: tokio::sync::oneshot::Receiver<()>,
) -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let Ok((mut inbound, _)) = listener.accept().await else { return };
        let relay = async {
            let Ok(mut upstream) = TcpStream::connect(target).await else { return };
            tokio::select! {
                _ = tokio::io::copy_bidirectional(&mut inbound, &mut upstream) => {}
                _ = cut => {}
            }
            drop(inbound);
            drop(upstream);
        };
        let close_the_rest = async {
            while let Ok((later, _)) = listener.accept().await {
                drop(later);
            }
        };
        tokio::join!(relay, close_the_rest);
    });
    addr
}

/// The live finding ADR-145 answers, end to end through two real loops.
/// One member's inbound replication freezes after a single good round;
/// the other keeps writing into a collection both hold by name. Every
/// member holds the same collections, so the existence half agrees
/// everywhere; the frozen member is behind and never advances, so under
/// ADR-133's gate alone the count half would be deferred against it on
/// every contact for as long as the freeze lasts — which on the cluster
/// that found this was some 250 checks reporting clean.
///
/// Two claims, one per side. On the healthy member: the count half defers
/// while the peer's position is unproven, compares once it has stood still
/// for `FROZEN_CONTACTS` checked contacts, and the gauge then names the
/// count-only divergence. On the frozen member: its one check leaves a
/// reading, every round after fails and is counted as a skip, `ran` never
/// moves again, and the age of that reading rises — the number that says
/// the gauge it is holding is old.
#[tokio::test]
async fn a_count_divergence_on_a_frozen_peer_is_found_and_the_frozen_member_reports_its_age() {
    use kimmy_cluster::{FROZEN_CONTACTS, ReplicationConfig, RoundReport, SeedSource, replicate};

    let healthy = node().await;
    let frozen = node().await;

    let orders = healthy.engine.create_collection("shop", "orders").unwrap();
    for i in 0..20 {
        healthy.engine.insert(&orders, doc! { "_id": format!("d{i}") }).unwrap();
    }
    sync(&healthy, &frozen).await;
    sync(&healthy, &frozen).await; // converged: same collection, same count, both ways

    // The member that will freeze pulls through a relay that lets exactly
    // one round through. That round runs the check, so there is a reading
    // to grow old; once it finishes we cut the relay so the pooled stream and
    // every round after it fail at once, on a connection the relay drops.
    let (cut_tx, cut_rx) = tokio::sync::oneshot::channel();
    let relay = relay_one_connection_until_cut(healthy.addr, cut_rx).await;
    let (frozen_tx, mut frozen_rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(vec![relay])], SECRET.into(), frozen.addr);
    config.sync_interval = Duration::from_millis(100);
    config.discovery_interval = Duration::from_millis(100);
    config.on_round = Some(Arc::new(move |report| {
        let _ = frozen_tx.send(report);
    }));
    let frozen_loop = tokio::spawn(replicate(Arc::clone(&frozen.engine), config));

    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let report = tokio::time::timeout_at(deadline, frozen_rx.recv())
            .await
            .unwrap_or_else(|_| panic!("the one relayed round never ran the check"))
            .expect("the loop must keep reporting");
        if report.divergence_checks > 0 {
            // The report carries the instant of the check, not an age
            // (ADR-154); the age is the reader's subtraction.
            let checked =
                report.divergence_last_check.unwrap_or_else(|| panic!("just checked: {report:?}"));
            assert!(checked.elapsed() < Duration::from_secs(1), "just checked: {report:?}");
            break;
        }
        assert_eq!(report.divergence_last_check, None, "nothing has run yet: {report:?}");
    }
    // Freeze the member's inbound path now that its first round has checked.
    let _ = cut_tx.send(());

    // The healthy member keeps writing into the collection both hold. The
    // frozen one will never see these: a count-only divergence on a
    // collection whose name and existence agree on every member.
    for i in 20..40 {
        healthy.engine.insert(&orders, doc! { "_id": format!("d{i}") }).unwrap();
    }

    let (healthy_tx, mut healthy_rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
    let mut config = ReplicationConfig::new(
        vec![SeedSource::Static(vec![frozen.addr])],
        SECRET.into(),
        healthy.addr,
    );
    // The contacts alone, or the test would take a minute.
    config.frozen_after = Duration::ZERO;
    config.sync_interval = Duration::from_millis(100);
    config.discovery_interval = Duration::from_millis(100);
    config.on_round = Some(Arc::new(move |report| {
        let _ = healthy_tx.send(report);
    }));
    let healthy_loop = tokio::spawn(replicate(Arc::clone(&healthy.engine), config));

    // The healthy side: deferred while the peer's stillness is unproven,
    // compared once it is, confirmed on the second compared probe.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let (mut checks, mut compared, mut deferred, mut confirmed) = (0usize, 0usize, 0usize, 0usize);
    while confirmed == 0 {
        let report = tokio::time::timeout_at(deadline, healthy_rx.recv())
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "the count divergence never confirmed against the frozen peer: \
                     checks={checks} compared={compared} deferred={deferred}"
                )
            })
            .expect("the loop must keep reporting");
        assert_eq!(report.failed, 0, "the frozen peer answers every pull: {report:?}");
        assert_eq!(report.divergence_skips, 0, "nothing truncates a converged pull: {report:?}");
        if compared == 0 && report.divergence_count_compared > 0 {
            assert!(
                deferred >= FROZEN_CONTACTS as usize,
                "a peer that is behind is compared only after standing still for \
                 {FROZEN_CONTACTS} checked contacts, never sooner: deferred={deferred}"
            );
        }
        checks += report.divergence_checks;
        compared += report.divergence_count_compared;
        deferred += report.divergence_count_deferred;
        confirmed = report.divergent_collections;
    }
    assert_eq!(confirmed, 1, "the count-only divergence, on a collection held everywhere by name");
    assert!(compared >= 2, "confirmed on two consecutive probes, never one: compared={compared}");
    assert_eq!(
        checks,
        compared + deferred,
        "one collection in rotation: every checked contact either compared it or deferred it"
    );
    healthy_loop.abort();

    // The frozen side: `ran` stays where its one good round left it, every
    // failed round is a skip, and the age of the reading rises.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let (mut later_checks, mut failed, mut skips) = (0usize, 0usize, 0usize);
    let mut age = 0u64;
    let mut last_check: Option<std::time::Instant> = None;
    while age < 1 {
        let report = tokio::time::timeout_at(deadline, frozen_rx.recv())
            .await
            .unwrap_or_else(|_| panic!("the frozen member's check age never rose"))
            .expect("the loop must keep reporting");
        let checked =
            report.divergence_last_check.unwrap_or_else(|| panic!("a reading exists: {report:?}"));
        if let Some(previous) = last_check {
            assert_eq!(checked, previous, "no check ran, so the instant stands: {report:?}");
        }
        assert_eq!(report.divergent_collections, 0, "the reading it is holding: {report:?}");
        later_checks += report.divergence_checks;
        failed += report.failed;
        skips += report.divergence_skips;
        // The age is computed where it is read (ADR-154): here, from the
        // instant the report carries, as `/metrics` does on a scrape.
        age = checked.elapsed().as_secs();
        last_check = Some(checked);
    }
    assert_eq!(later_checks, 0, "no round completed after the freeze, so nothing re-examined");
    assert!(failed >= 1, "the freeze is a run of failed rounds");
    assert_eq!(skips, failed, "every failed round is counted as a skip, and only those");
    frozen_loop.abort();
}

/// A document that is really missing, through the loop (ADR-324): the count finds it, a replay of ten windows brings it, and
/// what the peer writes while that goes on is here with the next round of the repair. Each contact of the repair still
/// counts one check or one skip.
///
/// The loop itself writes and looks, in its report of each tick, so between two rounds and never beside one: how late
/// this test's own task reads the reports is no part of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_count_repair_in_the_loop_brings_what_is_lost_and_what_is_new_meanwhile() {
    use kimmy_cluster::{ReplicationConfig, RoundReport, SeedSource, replicate};
    const LOST: i64 = 1_000_000;
    let (a, b) = (node().await, node().await);
    let orders = a.engine.create_collection("shop", "orders").unwrap();
    for chunk in (0..10 * 1024).collect::<Vec<i64>>().chunks(512) {
        let documents = chunk.iter().map(|i| doc! { "_id": *i }).collect();
        a.engine.insert_many(&orders, documents).unwrap();
    }
    let all = a.engine.witnessed_vector().unwrap();
    while b.engine.witnessed_vector().unwrap().behind(&all).is_some() {
        sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    }
    a.engine.insert(&orders, doc! { "_id": LOST }).unwrap();
    b.engine.absorb_witnessed(&a.engine.witnessed_vector().unwrap()).unwrap();
    let holds = |engine: &Engine, id: i64| {
        let here = engine.get_collection("shop", "orders").unwrap();
        engine.get(&here, &kimmy_core::DocId::Int64(id)).unwrap().is_some()
    };
    assert!(!holds(&b.engine, LOST), "premise");

    // For each tick: whether what was written after an earlier one is here, once a round of the repair has come back since,
    // and whether what was lost is.
    let (tx, mut rx) =
        tokio::sync::mpsc::unbounded_channel::<(Option<(i64, bool)>, bool, RoundReport)>();
    let (peer, member) = (Arc::clone(&a.engine), Arc::clone(&b.engine));
    // Whether the repair is planned, the document that is waited for, and the last one written.
    let state = std::sync::Mutex::new((false, None::<i64>, 2_000_000i64));
    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(vec![a.addr])], SECRET.into(), b.addr);
    config.sync_interval = Duration::from_millis(20);
    config.discovery_interval = Duration::from_millis(20);
    config.record_rounds_for_tests = true;
    config.divergence_repair = false;
    config.on_round = Some(Arc::new(move |report: RoundReport| {
        let mut state = state.lock().unwrap();
        let (planned, waited_for, last) = &mut *state;
        *planned |= !report.repairs_planned.is_empty();
        let came = (report.repair_rounds > 0).then(|| waited_for.take()).flatten();
        let came = came.map(|id| (id, holds(&member, id)));
        if *planned && waited_for.is_none() {
            *last += 1;
            peer.insert(&orders, doc! { "_id": *last }).unwrap();
            *waited_for = Some(*last);
        }
        let _ = tx.send((came, holds(&member, LOST), report));
    }));
    let looping = tokio::spawn(replicate(Arc::clone(&b.engine), config));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let (mut repairing, mut checked, mut came_before) = (0usize, 0usize, 0usize);
    loop {
        let (came, lost_is_here, report) = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| panic!("not repaired: rounds={repairing}"))
            .expect("the loop must keep reporting");
        if report.repair_rounds > 0 {
            repairing += 1;
            checked += report.divergence_checks;
            assert_eq!(report.divergence_checks + report.divergence_skips, 1, "{report:?}");
        }
        if let Some((id, here)) = came {
            assert!(here, "{id} was written before a round of the repair and is not here after it");
            came_before += usize::from(!lost_is_here);
        }
        if repairing > 0
            && report.repair_rounds == 0
            && report.divergent_collections == 0
            && lost_is_here
        {
            break;
        }
    }
    looping.abort();
    assert!(repairing >= 3, "premise: the repair took more than a tick or two: {repairing}");
    assert!(came_before > 0, "what was written during the replay is here before the replay's end");
    assert!(checked >= repairing / 2, "checked beside the repair: {checked} of {repairing}");
}

/// The pre-existing defect ADR-146 corrects, end to end through two real
/// loops on a cluster with nothing to do. The gate that decides whether a
/// peer is "behind" compared the peer's *servable* vector against this
/// node's *witnessed* vector. A peer that processed this node's latest entry
/// from some origin without ever appending it has a servable position on
/// that origin below this node's witnessed position, for ever: under the old
/// gate it read as behind indefinitely, and under ADR-145 as
/// behind-and-still, so the count half deferred against it for
/// `FROZEN_CONTACTS` contacts before comparing — a steady `deferred` trickle
/// on an idle cluster, and the right count for the wrong reason. Gated on
/// what the peer has *processed*, a converged idle cluster defers nothing:
/// `deferred` stays at 0 and `compared` rises on both members.
///
/// **The entry processed and never appended is a replicated `CreateIndex` judged
/// history (`RemoteIndex::History`).** Each member creates an index under its own
/// origin, a third helper member drops both indexes at newer stamps and replicates
/// those drops to both members, and then `a` and `b` sync with each other. Each
/// witnesses the other's older index creation as history without appending it to its
/// oplog, leaving `servable < witnessed` on **both** members for the other's origin
/// while both hold identical converged state.
#[tokio::test]
async fn a_converged_idle_cluster_defers_no_count_probe() {
    use kimmy_cluster::{ReplicationConfig, RoundReport, SeedSource, replicate};

    let a = node().await;
    let b = node().await;
    let helper = node().await;

    let orders = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&orders, doc! { "_id": 1, "email": "one" }).unwrap();
    a.engine.insert(&orders, doc! { "_id": 2, "email": "two" }).unwrap();
    sync(&a, &b).await;
    sync(&a, &helper).await;

    // Each member creates a distinct index under its own origin.
    a.engine
        .create_index("shop", "orders", vec![field("email")], false, Some("idx_a".into()))
        .unwrap();
    b.engine
        .create_index("shop", "orders", vec![field("note")], false, Some("idx_b".into()))
        .unwrap();

    // `helper` creates and drops both indexes at strictly newer stamps and replicates
    // those drops to both `a` and `b`, so each holds drop tombstones newer than the
    // other's index creation without advancing `a` or `b`'s own origins.
    tokio::time::sleep(Duration::from_millis(5)).await;
    for (name, f) in [("idx_a", "email"), ("idx_b", "note")] {
        helper
            .engine
            .create_index("shop", "orders", vec![field(f)], false, Some(name.into()))
            .unwrap();
        helper.engine.drop_index("shop", "orders", name).unwrap();
    }
    sync(&helper, &a).await;
    sync(&helper, &b).await;

    // Now `a` and `b` exchange their older index creations: each judges the other's
    // creation as history (`RemoteIndex::History`), witnessing it without appending it.
    sync(&a, &b).await;
    sync(&a, &b).await; // converged, and nothing else is ever written
    for (name, member) in [("a", &a), ("b", &b)] {
        let orders = member.engine.get_collection("shop", "orders").unwrap();
        assert_eq!(
            member.engine.count(&orders, kimmy_storage::WalkScope::Request).unwrap(),
            2,
            "{name}: both documents stand"
        );
        assert_ne!(
            member.engine.witnessed_figure().unwrap(),
            member.engine.figure_vector().unwrap(),
            "{name}: the other member's history-judged DDL must leave this member's servable \
             figure below its witnessed figure"
        );
        assert_ne!(
            member.engine.witnessed_vector().unwrap(),
            member.engine.version_vector().unwrap(),
            "{name}: the other member's history-judged DDL must leave this member's servable \
             vector below its witnessed one"
        );
    }

    let start = |from: &Node, to: &Node| {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
        let mut config = ReplicationConfig::new(
            vec![SeedSource::Static(vec![to.addr])],
            SECRET.into(),
            from.addr,
        );
        config.sync_interval = Duration::from_millis(100);
        config.discovery_interval = Duration::from_millis(100);
        config.on_round = Some(Arc::new(move |report| {
            let _ = tx.send(report);
        }));
        (tokio::spawn(replicate(Arc::clone(&from.engine), config)), rx)
    };
    let (a_loop, mut a_rx) = start(&a, &b);
    let (b_loop, mut b_rx) = start(&b, &a);

    // Several sync intervals on each member: every checked contact compares
    // the one collection in rotation, and not one defers it. `deferred` and a
    // divergence are asserted of every round, because they are the claim. A
    // round that failed or skipped on a loaded machine is not, and is not
    // counted: eight clean rounds are needed, and a cluster that never settles
    // to them fails for want of them, within a bound on the rounds it may waste.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    for (name, rx) in [("a", &mut a_rx), ("b", &mut b_rx)] {
        let (mut clean, mut compared, mut wasted) = (0usize, 0usize, 0usize);
        while clean < 8 {
            let report = tokio::time::timeout_at(deadline, rx.recv())
                .await
                .unwrap_or_else(|_| panic!("member {name} never ran eight clean checks"))
                .expect("the loop must keep reporting");
            assert_eq!(
                report.divergence_count_deferred, 0,
                "{name}: a converged idle cluster has nothing to defer: {report:?}"
            );
            assert_eq!(report.divergent_collections, 0, "{name}: {report:?}");
            // A tick that reached no peer (the first, before one is known, or
            // the one after a back-off) is not a round to be wasted.
            if report.divergence_checks + report.divergence_skips == 0 {
                continue;
            }
            if report.failed > 0 || report.divergence_skips > 0 || report.divergence_checks == 0 {
                wasted += 1;
                assert!(
                    wasted <= 3,
                    "{name}: a converged idle cluster keeps wasting rounds: {report:?}"
                );
                continue;
            }
            clean += report.divergence_checks;
            compared += report.divergence_count_compared;
        }
        assert_eq!(compared, clean, "{name}: every checked contact compared the one collection");
    }
    a_loop.abort();
    b_loop.abort();
}

/// One of ADR-132's two remaining rises of `kimmy_sync_ddl_refused_total`,
/// over the wire: a rival definition arrives under a name this node holds
/// with **no creation stamp**, so there is nothing to arbitrate with, and the
/// arrival is skipped and counted exactly as ADR-123 left it. The 0.22.0
/// round read `0` on this counter on every member in every sample, and
/// nothing anywhere drove either of the two cases that still move it.
///
/// The unstamped definition is built the only way a node can genuinely
/// acquire one — restored from a snapshot page carrying no stamp, which is
/// what a definition written before ADR-132 looks like on the wire and on
/// disk.
#[tokio::test]
async fn an_unstamped_rival_definition_is_refused_and_counted_over_the_wire() {
    let a = node().await;
    let b = node().await;
    let source = node().await;

    // A definition with its creation stamp stripped, restored onto B.
    source.engine.create_collection("shop", "orders").unwrap();
    source
        .engine
        .create_index(
            "shop",
            "orders",
            vec![kimmy_core::IndexField::ascending("email")],
            false,
            Some("by_email".into()),
        )
        .unwrap();
    let mut page = source.engine.snapshot_page(None, None).unwrap();
    for state in &mut page.collections {
        for index in &mut state.indexes {
            index.created = None;
        }
    }
    page.documents.clear();
    // Granting B no coverage of another node's history: this fixture is
    // about the stored shape of the definition, nothing else.
    page.versions = kimmy_core::VersionVector::default();
    b.engine
        .apply_snapshot_page(
            a.engine.node_id(),
            &mut kimmy_storage::SnapshotProgress::whole_database(),
            &page,
        )
        .unwrap();
    assert!(
        b.engine
            .get_collection("shop", "orders")
            .unwrap()
            .index("by_email")
            .unwrap()
            .created
            .is_none(),
        "the fixture must leave B holding a definition with no creation stamp"
    );

    // A holds a rival definition under the same name, stamped.
    a.engine.create_collection("shop", "orders").unwrap();
    a.engine
        .create_index(
            "shop",
            "orders",
            vec![kimmy_core::IndexField::ascending("email")],
            true,
            Some("by_email".into()),
        )
        .unwrap();
    let ca = a.engine.get_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": "after" }).unwrap();

    let outcome = sync_once(&b.engine, a.addr, SECRET, None)
        .await
        .expect("a rival it cannot arbitrate must not fail the round");
    assert_eq!(outcome.ddl_refused, 1, "skipped and counted: {outcome:?}");
    assert!(
        !b.engine.get_collection("shop", "orders").unwrap().index("by_email").unwrap().unique,
        "B keeps the definition it cannot arbitrate away"
    );
    let cb = b.engine.get_collection("shop", "orders").unwrap();
    assert!(
        b.engine.get(&cb, &DocId::String("after".into())).unwrap().is_some(),
        "and the refusal does not stop the entries behind it"
    );
}

/// ADR-132's other rise, over the wire, under ADR-139: the arriving definition
/// *wins* the creation-stamp comparison over a document this node holds that
/// the definition cannot key. Before ADR-139 the replacement aborted whole
/// and was counted; now the winner builds, the document is filed unkeyed
/// under it, and the members agree on the later definition. A definition
/// this build cannot *apply* still aborts whole — that case is pinned at the
/// storage level, where an entry no member can mint can be built by hand.
#[tokio::test]
async fn a_winning_definition_builds_over_a_document_it_cannot_key_over_the_wire() {
    let a = node().await;
    let b = node().await;
    let source = node().await;

    // B's definition, stamped older than anything A can mint — pinned to a
    // fixed stamp rather than left to the clock, so which side wins is a
    // fact of the fixture and not of how fast the test ran.
    let ancient = kimmy_core::Stamp::new(
        Hlc::new(1, 0),
        kimmy_core::NodeId::from_bytes([0; 16]),
        Epoch::ZERO,
    );
    source.engine.create_collection("shop", "orders").unwrap();
    source
        .engine
        .create_index(
            "shop",
            "orders",
            vec![kimmy_core::IndexField::ascending("tags")],
            false,
            Some("probe".into()),
        )
        .unwrap();
    let mut page = source.engine.snapshot_page(None, None).unwrap();
    for state in &mut page.collections {
        for index in &mut state.indexes {
            index.created = Some(ancient);
        }
    }
    page.documents.clear();
    page.versions = kimmy_core::VersionVector::default();
    b.engine
        .apply_snapshot_page(
            a.engine.node_id(),
            &mut kimmy_storage::SnapshotProgress::whole_database(),
            &page,
        )
        .unwrap();
    assert_eq!(
        b.engine.get_collection("shop", "orders").unwrap().index("probe").unwrap().created,
        Some(ancient),
        "the fixture must leave B holding the older definition, or A's does not win \
         the comparison and this test proves something else"
    );

    // The document A's compound definition cannot key: two indexed paths
    // both holding arrays.
    let cb = b.engine.get_collection("shop", "orders").unwrap();
    b.engine.insert(&cb, doc! { "_id": "both", "tags": ["x", "y"], "cats": ["p", "q"] }).unwrap();

    // A's rival, which builds there because A holds no such document.
    a.engine.create_collection("shop", "orders").unwrap();
    a.engine
        .create_index(
            "shop",
            "orders",
            vec![
                kimmy_core::IndexField::ascending("tags"),
                kimmy_core::IndexField::ascending("cats"),
            ],
            false,
            Some("probe".into()),
        )
        .expect("accepted on A: no document there holds arrays at both paths");
    let ca = a.engine.get_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": "after" }).unwrap();

    let outcome = sync_once(&b.engine, a.addr, SECRET, None)
        .await
        .expect("a definition over a document it cannot key must not wedge the round");
    assert_eq!(outcome.ddl_refused, 0, "built, not refused: {outcome:?}");
    let cb = b.engine.get_collection("shop", "orders").unwrap();
    let index = cb.index("probe").cloned().unwrap();
    assert_eq!(index.fields.len(), 2, "the later definition stands on B, as on A");
    assert_eq!(
        b.engine.unkeyed_count(&cb, index.id).unwrap(),
        1,
        "B's own document, filed unkeyed under the winner"
    );
    assert!(
        b.engine.get(&cb, &DocId::String("after".into())).unwrap().is_some(),
        "and the entries behind it arrive"
    );
}

// ---------------------------------------------------------------------------
// A schema change confirms itself on its peers (ADR-140)
// ---------------------------------------------------------------------------

/// Bind an ephemeral port and serve `engine` on it, with a push hook.
async fn listen_with(
    engine: &Arc<Engine>,
    hook: kimmy_cluster::PushHook,
) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let tls = std::sync::Arc::new(
        kimmy_cluster::tls::ClusterTls::new().expect("cluster TLS for the test listener"),
    );
    let serving = tokio::spawn(serve_with(
        Arc::clone(engine),
        listener,
        SECRET.to_string(),
        Some(hook),
        None,
        None,
        tls,
        None,
    ));
    (addr, serving)
}

#[tokio::test]
async fn a_pushed_schema_change_is_applied_at_once_and_reported() {
    // What the confirmation rides on: the member holds the definition when
    // the push answers, not a sync interval later, and the window is
    // witnessed so anti-entropy does not fetch it again.
    let a = node().await;
    let b = node().await;
    a.engine.create_collection("shop", "orders").unwrap();
    a.engine
        .create_index("shop", "orders", vec![field("email")], false, Some("by_email".into()))
        .unwrap();
    let entry = newest(&a.engine, kimmy_core::OpKind::CreateIndex);

    let (resolution, windows) = confirm(&a, &b, &entry).await;
    assert_eq!(resolution, kimmy_cluster::Resolution::Confirmed, "{windows:?}");
    assert_eq!(windows.len(), 1, "one window: {windows:?}");
    assert_eq!(windows[0].ddl, 2, "the collection the member lacked, then the index: {windows:?}");
    assert_eq!(windows[0].ddl_refused, 0, "{windows:?}");
    assert!(
        b.engine.get_collection("shop", "orders").unwrap().index("by_email").is_some(),
        "held now, not after the next sync interval"
    );
    let second = sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    assert_eq!(second.total(), 0, "witnessed by the push, so nothing is re-requested: {second:?}");
}

/// The newest entry of `kind` this node holds — the one a confirmation
/// pushes a moment after minting it.
fn newest(engine: &Engine, kind: kimmy_core::OpKind) -> kimmy_core::OplogEntry {
    engine
        .entries_for_peer(
            Hlc::ZERO,
            kimmy_cluster::protocol::MAX_BATCH * 2,
            kimmy_storage::WalkScope::Background,
        )
        .unwrap()
        .entries
        .into_iter()
        .rev()
        .find(|e| e.kind == kind)
        .expect("an entry of that kind")
}

#[tokio::test]
async fn a_push_carries_everything_the_member_lacks_before_the_change() {
    // The hole the first push opened, closed (ADR-143). A creates a
    // collection, writes to it and adds an index within one sync interval;
    // B has pulled nothing yet. Pushing the index alone raised B's witnessed
    // vector past the collection and the document, so B skipped the index as
    // an unknown collection and was never sent the collection again — a
    // member with a hole in its history for the life of the cluster, which
    // the cluster harness met as a TTL owner that never expired anything.
    // The window a push carries now starts where B's history ends.
    let a = node().await;
    let b = node().await;
    let ca = a.engine.create_collection("shop", "sessions").unwrap();
    a.engine.insert(&ca, doc! { "_id": "s1", "seen": 0 }).unwrap();
    a.engine
        .create_index("shop", "sessions", vec![field("seen")], false, Some("ttl_seen".into()))
        .unwrap();
    let entry = newest(&a.engine, kimmy_core::OpKind::CreateIndex);

    let (resolution, windows) = confirm(&a, &b, &entry).await;
    assert_eq!(resolution, kimmy_cluster::Resolution::Confirmed, "{windows:?}");
    assert_eq!(windows.len(), 1, "{windows:?}");
    assert_eq!(windows[0].unknown_collection, 0, "the collection arrived first: {windows:?}");
    assert_eq!((windows[0].ddl, windows[0].applied), (2, 1), "{windows:?}");
    let cb = b.engine.get_collection("shop", "sessions").expect("the collection, not a hole");
    assert!(cb.index("ttl_seen").is_some(), "and the index over it");
    assert!(
        b.engine.get(&cb, &DocId::String("s1".into())).unwrap().is_some(),
        "and the document written before it"
    );
    let second = sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    assert_eq!(second.total(), 0, "nothing left to pull and nothing re-requested: {second:?}");
}

#[tokio::test]
async fn a_member_that_already_holds_the_change_is_confirmed_without_a_window() {
    // A sync round got there first: the member's witnessed position is past
    // the entry, so the push sends nothing and reports it held.
    let a = node().await;
    let b = node().await;
    a.engine.create_collection("shop", "orders").unwrap();
    a.engine
        .create_index("shop", "orders", vec![field("email")], false, Some("by_email".into()))
        .unwrap();
    sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    let entry = newest(&a.engine, kimmy_core::OpKind::CreateIndex);

    let (resolution, windows) = confirm(&a, &b, &entry).await;
    assert_eq!(resolution, kimmy_cluster::Resolution::Confirmed, "held: confirmed");
    assert!(windows.is_empty(), "and no window was sent: {windows:?}");
}

#[tokio::test]
async fn a_member_more_than_a_batch_behind_is_reported_unreached_and_sent_nothing() {
    // The window is derived exactly as a pull's and capped the same way, so
    // a member this far behind cannot be reached in one exchange. It is told
    // nothing — a window that stops short of the entry would only do a sync
    // round's work on a request's clock — and named, and the sync loop
    // brings it up at its own pace, in order, with no hole.
    let a = node().await;
    let b = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    let batch: Vec<_> =
        (0..kimmy_cluster::protocol::MAX_BATCH as i64 + 1).map(|n| doc! { "_id": n }).collect();
    a.engine.insert_many(&ca, batch).unwrap();
    a.engine
        .create_index("shop", "orders", vec![field("email")], false, Some("by_email".into()))
        .unwrap();
    let entry = newest(&a.engine, kimmy_core::OpKind::CreateIndex);

    let (resolution, windows) = confirm(&a, &b, &entry).await;
    let kimmy_cluster::Resolution::Pending { outcome, reason } = resolution else {
        panic!("named pending: {resolution:?}")
    };
    assert_eq!(outcome, kimmy_cluster::ConfirmOutcome::Unreached);
    assert!(reason.contains("entries behind"), "{reason}");
    assert!(windows.is_empty(), "nothing was sent: {windows:?}");
    assert!(b.engine.get_collection("shop", "orders").is_err(), "nothing was applied");

    sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    let cb = b.engine.get_collection("shop", "orders").unwrap();
    assert_eq!(
        b.engine.count(&cb, kimmy_storage::WalkScope::Request).unwrap(),
        kimmy_cluster::protocol::MAX_BATCH as u64 + 1
    );
    assert!(cb.index("by_email").is_some(), "anti-entropy carried it");
}

#[tokio::test]
async fn a_member_below_the_retention_horizon_is_reported_unreached() {
    // The same horizon check a served pull makes: a member whose gap has
    // been collected is not handed what is left of it (ADR-097). It is named
    // unreached, and the snapshot fallback brings it up on its next round.
    let a = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    for i in 0..50i64 {
        a.engine.insert(&ca, doc! { "_id": i }).unwrap();
    }
    a.engine
        .collect_garbage_at(
            kimmy_storage::physical_now_ms() + 1_000_000_000,
            kimmy_storage::RetentionPolicy::new(0, u64::MAX),
        )
        .unwrap();
    a.engine
        .create_index("shop", "orders", vec![field("email")], false, Some("by_email".into()))
        .unwrap();
    let b = node().await;
    let entry = newest(&a.engine, kimmy_core::OpKind::CreateIndex);

    let (resolution, windows) = confirm(&a, &b, &entry).await;
    assert!(
        matches!(
            &resolution,
            kimmy_cluster::Resolution::Pending {
                outcome: kimmy_cluster::ConfirmOutcome::Unreached,
                reason
            } if reason.contains("retention horizon")
        ),
        "{resolution:?}"
    );
    assert!(windows.is_empty(), "{windows:?}");
    assert!(b.engine.get_collection("shop", "orders").is_err(), "nothing was applied");

    sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    let cb = b.engine.get_collection("shop", "orders").unwrap();
    assert_eq!(
        b.engine.count(&cb, kimmy_storage::WalkScope::Request).unwrap(),
        50,
        "the snapshot brought it up"
    );
    assert!(cb.index("by_email").is_some(), "index included");
}

#[tokio::test]
async fn a_pushed_schema_change_the_receiver_cannot_apply_is_reported_as_refused() {
    // The answer a confirmation acts on: the member could not apply the
    // definition, skipped it, and counted it — and says so, rather than
    // failing the exchange.
    let (a, b) = sender_with_a_definition_the_receiver_cannot_arbitrate().await;
    let entry = newest(&a.engine, kimmy_core::OpKind::CreateIndex);

    let (resolution, windows) = confirm(&a, &b, &entry).await;
    assert_eq!(resolution, kimmy_cluster::Resolution::Refused, "{windows:?}");
    assert_eq!(windows.iter().map(|w| w.ddl_refused).sum::<usize>(), 1, "{windows:?}");
    assert!(
        !b.engine.get_collection("shop", "orders").unwrap().index("by_email").unwrap().unique,
        "B keeps the definition it cannot arbitrate away"
    );
}

#[tokio::test]
async fn the_push_hook_sees_what_the_receiver_refused() {
    // The receiver's own counter must not depend on which way a refusal
    // arrived: the hook is what carries a pushed refusal to it.
    let a = node().await;
    let refused = Arc::new(AtomicUsize::new(0));
    let hook: kimmy_cluster::PushHook = Arc::new({
        let refused = Arc::clone(&refused);
        move |outcome: &kimmy_storage::SyncOutcome| {
            refused.fetch_add(outcome.ddl_refused, Ordering::SeqCst);
        }
    });
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    let (addr, _serving) = listen_with(&engine, hook).await;

    // B holds an unstamped definition under the name A's rival carries.
    let source = node().await;
    source.engine.create_collection("shop", "orders").unwrap();
    source
        .engine
        .create_index("shop", "orders", vec![field("email")], false, Some("by_email".into()))
        .unwrap();
    let mut page = source.engine.snapshot_page(None, None).unwrap();
    for state in &mut page.collections {
        for index in &mut state.indexes {
            index.created = None;
        }
    }
    page.documents.clear();
    page.versions = kimmy_core::VersionVector::default();
    engine
        .apply_snapshot_page(
            a.engine.node_id(),
            &mut kimmy_storage::SnapshotProgress::whole_database(),
            &page,
        )
        .unwrap();
    a.engine.create_collection("shop", "orders").unwrap();
    a.engine
        .create_index("shop", "orders", vec![field("email")], true, Some("by_email".into()))
        .unwrap();
    let entry = newest(&a.engine, kimmy_core::OpKind::CreateIndex);

    let resolution = confirm_at(&a, addr, engine.node_id(), &entry).await;
    assert_eq!(resolution, kimmy_cluster::Resolution::Refused);
    assert_eq!(refused.load(Ordering::SeqCst), 1, "the hook saw the refusal");
}

// ---------------------------------------------------------------------------
// A drop mints its entry wherever it lands (ADR-141)
// ---------------------------------------------------------------------------

/// A holds an index; B holds the collection and has never heard of the
/// index — the member a front happened to route a drop to.
async fn holder_and_a_member_without_the_index() -> (Node, Node) {
    let a = node().await;
    let b = node().await;
    a.engine.create_collection("shop", "orders").unwrap();
    a.engine
        .create_index("shop", "orders", vec![field("email")], false, Some("by_email".into()))
        .unwrap();
    b.engine.create_collection("shop", "orders").unwrap();
    // Strictly later wall time than A's create, so B's drop sorts after the
    // creation it removes (ADR-132).
    tokio::time::sleep(Duration::from_millis(2)).await;
    (a, b)
}

#[tokio::test]
async fn a_drop_issued_on_a_member_without_the_index_reaches_the_holder() {
    // The finding, over the wire: the drop is recorded on the non-holder,
    // replicates to the holder on the next round, and removes it there.
    let (a, b) = holder_and_a_member_without_the_index().await;
    let dropped = b.engine.drop_index_stamped("shop", "orders", "by_email").unwrap();
    assert!(!dropped.removed, "B held nothing to remove");

    let outcome = sync_once(&a.engine, b.addr, SECRET, None).await.unwrap();
    assert_eq!(outcome.ddl_refused + outcome.ddl_declined, 0, "{outcome:?}");
    assert!(
        a.engine.get_collection("shop", "orders").unwrap().index("by_email").is_none(),
        "the holder dropped it on B's instruction"
    );
    let outcome = sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    assert_eq!(outcome.ddl_refused + outcome.ddl_declined, 0, "{outcome:?}");
    assert!(
        b.engine.get_collection("shop", "orders").unwrap().index("by_email").is_none(),
        "A's create is older than B's tombstone and reads as history"
    );
}

#[tokio::test]
async fn a_drop_pushed_from_a_member_without_the_index_is_applied_by_the_holder() {
    // With ADR-140's confirmation: the drop is pushed to the holder within
    // the request that issued it, so a DELETE through a front removes the
    // index before its response.
    let (a, b) = holder_and_a_member_without_the_index().await;
    let dropped = b.engine.drop_index_stamped("shop", "orders", "by_email").unwrap();
    let entry = b.engine.oplog_entry(&dropped.stamp.unwrap()).unwrap().expect("the drop entry");

    let (resolution, windows) = confirm(&b, &a, &entry).await;
    assert_eq!(resolution, kimmy_cluster::Resolution::Confirmed, "{windows:?}");
    assert!(
        windows.iter().map(|w| w.ddl).sum::<usize>() >= 1,
        "applied on the holder: {windows:?}"
    );
    assert_eq!(windows.iter().map(|w| w.ddl_declined).sum::<usize>(), 0, "{windows:?}");
    assert!(a.engine.get_collection("shop", "orders").unwrap().index("by_email").is_none());
}

#[tokio::test]
async fn a_pushed_drop_older_than_the_holders_index_is_reported_as_declined() {
    // The residual, reported: the holder's index was created after the
    // drop, so the holder keeps it and says why, which a confirmation reads
    // as a member that did not apply the change.
    let a = node().await;
    let b = node().await;
    a.engine.create_collection("shop", "orders").unwrap();
    b.engine.create_collection("shop", "orders").unwrap();
    let dropped = b.engine.drop_index_stamped("shop", "orders", "by_email").unwrap();
    tokio::time::sleep(Duration::from_millis(2)).await;
    a.engine
        .create_index("shop", "orders", vec![field("email")], false, Some("by_email".into()))
        .unwrap();
    let entry = b.engine.oplog_entry(&dropped.stamp.unwrap()).unwrap().expect("the drop entry");

    // The window carries B's collection creation and its drop, two changes:
    // only the declined stamp on the wire lets the drop be named refused
    // rather than the whole window (ADR-191).
    let (resolution, windows) = confirm(&b, &a, &entry).await;
    assert_eq!(resolution, kimmy_cluster::Resolution::Refused, "{windows:?}");
    assert_eq!(windows.len(), 1, "{windows:?}");
    assert_eq!(windows[0].ddl_declined, 1, "declined and reported: {windows:?}");
    assert_eq!(windows[0].refused_at, vec![entry.stamp], "by its stamp: {windows:?}");
    assert!(a.engine.get_collection("shop", "orders").unwrap().index("by_email").is_some());
}

/// Detection to repair (ADR-148), through the real loop. B's witnessed
/// position on A already sits above twenty documents it never applied —
/// the state an upgrade finds a member in after a hole of the kind this
/// ADR closes, and the state `apply_peer_batch` on an exhausted empty
/// window puts it in here. Anti-entropy alone never asks for them again:
/// the position says B has them, and the lag gauge reads 0. The count half
/// of the divergence check confirms the collection against A, the loop
/// plans a replay from the collection's creation on the next round with A,
/// the replay re-serves A's oplog from there, the documents land, and the
/// gauge returns to 0 on the probe after that.
#[tokio::test]
async fn a_confirmed_count_divergence_is_repaired_through_the_real_loop() {
    use kimmy_cluster::{ReplicationConfig, RoundReport, SeedSource, replicate};

    let a = node().await;
    let b = node().await;

    let mut collections = Vec::new();
    for name in ["alpha", "beta", "gamma"] {
        let c = a.engine.create_collection("shop", name).unwrap();
        a.engine.insert(&c, doc! { "_id": "0" }).unwrap();
        collections.push(c);
    }
    sync(&a, &b).await;
    sync(&a, &b).await;

    let gamma = &collections[2];
    for i in 1..=20 {
        a.engine.insert(gamma, doc! { "_id": i.to_string() }).unwrap();
    }
    let theirs = a.engine.version_vector().unwrap();
    b.engine.apply_peer_batch(&theirs, &[], Hlc::ZERO, true).unwrap();
    let gamma_on_b = b.engine.get_collection("shop", "gamma").unwrap();
    assert_eq!(
        b.engine.count(&gamma_on_b, kimmy_storage::WalkScope::Request).unwrap(),
        1,
        "the hole: witnessed, never applied"
    );
    assert!(
        b.engine.witnessed_vector().unwrap().covers(&theirs),
        "and nothing about the position says so"
    );

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(vec![a.addr])], SECRET.into(), b.addr);
    config.sync_interval = Duration::from_millis(50);
    config.discovery_interval = Duration::from_millis(50);
    // The count half's repair is what this test is about; the document repair would
    // converge the same hole first.
    config.divergence_repair = false;
    config.on_round = Some(Arc::new(move |report| {
        let _ = tx.send(report);
    }));
    let looping = tokio::spawn(replicate(Arc::clone(&b.engine), config));

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut confirmed_once = false;
    let mut repair_rounds = 0usize;
    let mut cleared = false;
    while !cleared {
        let report = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "the divergence was not confirmed and repaired in time: confirmed={confirmed_once} \
                     repair_rounds={repair_rounds} gamma on b={}",
                    b.engine.count(&gamma_on_b, kimmy_storage::WalkScope::Request).unwrap()
                )
            })
            .expect("the loop must keep reporting");
        confirmed_once |= report.divergent_collections > 0;
        repair_rounds += report.repair_rounds;
        cleared = confirmed_once && repair_rounds > 0 && report.divergent_collections == 0;
    }
    looping.abort();

    assert_eq!(
        b.engine.count(&gamma_on_b, kimmy_storage::WalkScope::Request).unwrap(),
        21,
        "the replay re-served the documents the position had claimed"
    );
    assert!(repair_rounds >= 1, "at least one round was spent repairing: {repair_rounds}");
}

/// A member missing a collection its peer holds — the creation witnessed
/// away, the documents for it arriving every round — stops its batches at
/// the first such document, plans a snapshot from that peer, and holds the
/// collection with every document after the next round (ADR-148). Nothing
/// fails, and nothing past the stop is witnessed until then.
#[tokio::test]
async fn a_member_lacking_a_collection_stops_plans_a_snapshot_and_catches_up() {
    use kimmy_cluster::{ReplicationConfig, RoundReport, SeedSource, replicate};

    let a = node().await;
    let b = node().await;
    let base = a.engine.create_collection("shop", "base").unwrap();
    a.engine.insert(&base, doc! { "_id": "0" }).unwrap();
    sync(&a, &b).await;

    // Created on A, and B's position on A moved *past* the creation without
    // it: the shape a lost creation leaves behind. Past, not at — a window
    // is inclusive at the stamp it is asked from, so a position level with
    // the creation would simply be served it again.
    let late = a.engine.create_collection("shop", "late").unwrap();
    a.engine.insert(&base, doc! { "_id": "past-the-create" }).unwrap();
    let past = a.engine.version_vector().unwrap();
    b.engine.apply_peer_batch(&past, &[], Hlc::ZERO, true).unwrap();
    assert!(b.engine.get_collection("shop", "late").is_err(), "B never applied the creation");

    // The documents written into it afterwards are what every window from
    // A now carries, and B cannot place any of them.
    for i in 0..5 {
        a.engine.insert(&late, doc! { "_id": i }).unwrap();
    }
    a.engine.insert(&base, doc! { "_id": "after" }).unwrap();

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(vec![a.addr])], SECRET.into(), b.addr);
    config.sync_interval = Duration::from_millis(50);
    config.discovery_interval = Duration::from_millis(50);
    config.on_round = Some(Arc::new(move |report| {
        let _ = tx.send(report);
    }));
    let looping = tokio::spawn(replicate(Arc::clone(&b.engine), config));

    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let mut stopped = 0usize;
    let mut repair_rounds = 0usize;
    let mut failed = 0usize;
    loop {
        let report = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| {
                panic!("never caught up: stopped={stopped} repair_rounds={repair_rounds}")
            })
            .expect("the loop must keep reporting");
        stopped += report.entries_skipped_unknown_collection;
        repair_rounds += report.repair_rounds;
        failed += report.failed;
        if let Ok(on_b) = b.engine.get_collection("shop", "late")
            && b.engine.count(&on_b, kimmy_storage::WalkScope::Request).unwrap() == 5
            && b.engine.witnessed_vector().unwrap().covers(&a.engine.version_vector().unwrap())
        {
            break;
        }
    }
    looping.abort();

    assert!(stopped >= 1, "the batch stopped at the collection B lacks: {stopped}");
    assert!(repair_rounds >= 1, "and a snapshot was pulled for it: {repair_rounds}");
    assert_eq!(failed, 0, "without a round failing");
    let base_on_b = b.engine.get_collection("shop", "base").unwrap();
    assert!(
        b.engine.get(&base_on_b, &DocId::String("after".into())).unwrap().is_some(),
        "the document behind the stop landed too"
    );
}

/// The finding, reduced to two members: a collection dropped here stays
/// dropped while the peer has not applied the drop yet.
///
/// A and B hold the same three thousand documents. A drops the collection;
/// B is not syncing, so it goes on holding — and serving — the incarnation
/// A buried. Every round A runs against B from then on sees a collection
/// the peer holds and this node does not, which is character for character
/// what the existence half of the check reports for a member that has lost
/// one. A must read it as the life it ended rather than as a hole in
/// itself: nothing reported, nothing confirmed, no repair planned, no
/// snapshot pulled. On the cluster this came from, `DELETE /v1/db/shop/coll/bench`
/// answered `200 {"dropped": true}` and 48,128 documents came back on all
/// three members, minutes later, twice.
///
/// The controls are asserted alongside, because a check that had simply
/// stopped running would satisfy the negative half on its own: the check
/// runs on every round of the watch, no round fails, and B still holds all
/// three thousand documents at the end of it — there was something to pull
/// back for the whole time. Then the drop reaches B by the ordinary route
/// and the two members agree about a collection neither of them has.
#[tokio::test]
async fn a_collection_dropped_here_is_not_pulled_back_from_a_peer_that_has_not_applied_the_drop() {
    use kimmy_cluster::{ReplicationConfig, RoundReport, SeedSource, replicate};

    /// Checked rounds watched before the drop is called safe. A confirmed
    /// existence finding takes two, and the repair it plans runs on the
    /// third, so this is comfortably past the point the unfixed code has
    /// already pulled the collection back.
    const CHECKS_WATCHED: usize = 8;
    const DOCUMENTS: u64 = 3_000;

    let a = node().await;
    let b = node().await;

    let ca = a.engine.create_collection("shop", "bench").unwrap();
    let batch: Vec<_> = (0..DOCUMENTS as i64).map(|n| doc! { "_id": n }).collect();
    a.engine.insert_many(&ca, batch).unwrap();
    // Several times the batch cap, so converging takes a handful of rounds.
    let mut rounds = 0;
    let cb = loop {
        sync(&a, &b).await;
        rounds += 1;
        match b.engine.get_collection("shop", "bench") {
            Ok(cb)
                if b.engine.count(&cb, kimmy_storage::WalkScope::Request).unwrap() == DOCUMENTS =>
            {
                break cb;
            }
            _ => assert!(rounds < 10, "B never caught up with A's {DOCUMENTS} documents"),
        }
    };

    assert!(a.engine.drop_collection("shop", "bench").unwrap(), "dropped here");
    let dropped = a.engine.collection_dropped_at(ca.id).unwrap().expect("a tombstone records it");
    assert!(a.engine.get_collection("shop", "bench").is_err());

    // One round on its own first, so the failure is legible before the loop
    // is involved at all: the check ran, and it found nothing.
    let outcome = sync_once(&a.engine, b.addr, SECRET, None).await.unwrap();
    assert_eq!(
        outcome.divergent,
        Some(BTreeSet::new()),
        "B holds the incarnation A dropped, which is not a divergence: {outcome:?}"
    );
    assert_eq!(outcome.applied, 0, "and nothing was pulled: {outcome:?}");

    // And through the real loop, which is what plans a repair.
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(vec![b.addr])], SECRET.into(), a.addr);
    config.sync_interval = Duration::from_millis(50);
    config.discovery_interval = Duration::from_millis(50);
    config.on_round = Some(Arc::new(move |report| {
        let _ = tx.send(report);
    }));
    let looping = tokio::spawn(replicate(Arc::clone(&a.engine), config));

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut checks = 0usize;
    let mut repair_rounds = 0usize;
    while checks < CHECKS_WATCHED {
        let report = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| panic!("the loop stopped reporting after {checks} checked rounds"))
            .expect("the loop must keep reporting");
        checks += report.divergence_checks;
        repair_rounds += report.repair_rounds;
        assert_eq!(
            report.divergent_collections, 0,
            "confirmed divergent after {checks} checks, against a peer that is merely \
             holding what A dropped"
        );
        assert_eq!(repair_rounds, 0, "a repair was planned for a collection A dropped on purpose");
        assert_eq!(report.failed, 0, "{report:?}");
    }
    looping.abort();

    if let Ok(back) = a.engine.get_collection("shop", "bench") {
        panic!(
            "the drop was undone: {} documents are back on A, pulled from a peer that had \
             not applied the drop",
            a.engine.count(&back, kimmy_storage::WalkScope::Request).unwrap()
        );
    }
    assert_eq!(
        b.engine.count(&cb, kimmy_storage::WalkScope::Request).unwrap(),
        DOCUMENTS,
        "B held every document throughout, so there was something to pull back all along"
    );

    // The drop reaches B by the ordinary route, and the two members agree
    // about a collection neither of them now has.
    sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    assert!(b.engine.get_collection("shop", "bench").is_err(), "B applied A's drop");
    assert_eq!(
        b.engine.collection_dropped_at(ca.id).unwrap(),
        Some(dropped),
        "at A's stamp, which is what makes the two tombstones the same fact"
    );
    for (from, to) in [(&a, &b), (&b, &a)] {
        let outcome = sync_once(&from.engine, to.addr, SECRET, None).await.unwrap();
        assert_eq!(outcome.divergent, Some(BTreeSet::new()), "nothing left to find: {outcome:?}");
    }
}

/// A repair whose sender drops the collection brings the drop back instead,
/// and the copy standing here goes with it.
///
/// B holds half of A's copy — the shape a repair exists to complete — when A
/// drops the collection. The snapshot A then serves for it carries no
/// definition and no documents, because there are none left to carry, but it
/// does carry the stamp of the drop. B must apply that drop rather than keep
/// what it had accumulated: a member left advertising a collection the
/// cluster has agreed is deleted re-seeds it onto every member that applied
/// the drop, which is the resurrection the tombstone exists to stop.
///
/// The tombstone lands at *A's* stamp rather than B's clock, and mints no
/// entry here — the pair a replicated `DropCollection` writes — so B does
/// not go on to re-broadcast the drop under a later stamp than it has.
///
/// This is the drop as it stands when the repair opens, which rides the
/// snapshot's first page. The drop that lands *between* two pages of a
/// repair already under way is the test that follows this one.
#[tokio::test]
async fn a_snapshot_repair_whose_sender_has_dropped_the_collection_drops_it_here_too() {
    use kimmy_cluster::{PeerStalls, Repair};

    let a = node().await;
    let b = node().await;

    let ca = a.engine.create_collection("shop", "bench").unwrap();
    let first: Vec<_> = (0..600i64).map(|n| doc! { "_id": n }).collect();
    a.engine.insert_many(&ca, first).unwrap();
    sync(&a, &b).await;
    let cb = b.engine.get_collection("shop", "bench").unwrap();
    assert_eq!(b.engine.count(&cb, kimmy_storage::WalkScope::Request).unwrap(), 600);

    // A writes on, and B's position moves past those writes without them:
    // half a copy, and nothing in the position saying so.
    let second: Vec<_> = (600..1_200i64).map(|n| doc! { "_id": n }).collect();
    a.engine.insert_many(&ca, second).unwrap();
    let past = a.engine.version_vector().unwrap();
    b.engine.apply_peer_batch(&past, &[], Hlc::ZERO, true).unwrap();
    assert_eq!(
        b.engine.count(&cb, kimmy_storage::WalkScope::Request).unwrap(),
        600,
        "the partial copy the repair is planned for"
    );

    // A drops it while B is repairing from A.
    assert!(a.engine.drop_collection("shop", "bench").unwrap());
    let dropped = a.engine.collection_dropped_at(ca.id).unwrap().expect("A's tombstone");
    let minted = b.engine.version_vector().unwrap().get(b.engine.origin());

    let mut stalls = PeerStalls::new();
    assert!(stalls.plan_repair(a.engine.node_id(), ca.id, Repair::Snapshot));
    let outcome = sync_once_with(&b.engine, a.addr, SECRET, None, &mut stalls).await.unwrap();
    assert!(outcome.repairing, "the round ran the repair: {outcome:?}");
    assert!(!stalls.repairing(a.engine.node_id()), "and finished it: the sender had nothing left");

    if let Ok(kept) = b.engine.get_collection("shop", "bench") {
        panic!(
            "B kept {} documents of a collection A has dropped, and goes on advertising it",
            b.engine.count(&kept, kimmy_storage::WalkScope::Request).unwrap()
        );
    }
    assert_eq!(
        b.engine.collection_dropped_at(ca.id).unwrap(),
        Some(dropped),
        "the tombstone is at A's stamp, not B's clock"
    );
    assert_eq!(
        b.engine.version_vector().unwrap().get(b.engine.origin()),
        minted,
        "a replicated drop mints no entry here"
    );
}

/// A byte relay to `target` that closes the connection it is carrying the
/// moment `cut` is signalled — a peer that goes away mid-round. TLS runs end
/// to end through it, so the round it carries is a real round, for the reason
/// `relay_one_connection` gives. The listener stays bound for the life of the
/// test.
///
/// One signal, one connection: a `Notify` with nothing parked on it keeps the
/// permit, so a connection opened after the signal would take it and be cut
/// at once. The round that resumes the pull dials the peer directly, so
/// nothing here needs otherwise.
async fn relay_until_cut(
    target: std::net::SocketAddr,
    cut: Arc<tokio::sync::Notify>,
) -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut inbound, _)) = listener.accept().await {
            let cut = Arc::clone(&cut);
            tokio::spawn(async move {
                let Ok(mut upstream) = TcpStream::connect(target).await else { return };
                tokio::select! {
                    _ = tokio::io::copy_bidirectional(&mut inbound, &mut upstream) => {}
                    _ = cut.notified() => {}
                }
            });
        }
    });
    addr
}

/// The sender dropping the collection **between two pages** of a repair, over
/// two members and the wire.
///
/// B is pulling a scoped snapshot of a collection it does not hold; the round
/// is cut with part of the copy applied and its cursor kept, and A drops the
/// collection before the round that resumes the pull. The page that comes
/// back carries the drop, so B ends with the collection absent, the partial
/// copy it had accumulated gone, and the tombstone at A's stamp.
///
/// Until every page of a scoped snapshot carried the sender's drop, that
/// resumed page came back with no definition, no documents, no drop and no
/// cursor — the same thing a snapshot that had simply run out looks like — so
/// B called the pull complete and went on advertising a partial copy of an
/// incarnation the cluster had agreed to delete, with no tombstone of its own
/// to stop it being served or re-seeded onto the members that applied the
/// drop. That is the window this test defends, and the one nothing else here
/// reaches: the test above it exercises the drop as it stands on the
/// snapshot's *first* page. The resumed page has a test of its own in
/// `kimmy-storage`; this is the same window through the round that pulls it.
#[tokio::test]
async fn a_repair_whose_sender_drops_the_collection_between_pages_discards_the_partial_copy() {
    use kimmy_cluster::{PeerStalls, Repair};
    use kimmy_storage::SNAPSHOT_PAGE;

    // Wide enough that a page lands long before the last one does, so the
    // cut below always finds the pull part-way through.
    const DOCUMENTS: usize = SNAPSHOT_PAGE * 20;

    let a = node().await;
    let b = node().await;
    let ca = a.engine.create_collection("shop", "bench").unwrap();
    let batch: Vec<_> = (0..DOCUMENTS as i64).map(|n| doc! { "_id": n }).collect();
    a.engine.insert_many(&ca, batch).unwrap();

    // B holds none of it, which is what a snapshot repair is for. Nothing of
    // A's oplog reaches B on either round: a repair asks for the snapshot
    // outright rather than for a window.
    let cut = Arc::new(tokio::sync::Notify::new());
    let relayed = relay_until_cut(a.addr, Arc::clone(&cut)).await;
    let mut stalls = PeerStalls::new();
    assert!(stalls.plan_repair(a.engine.node_id(), ca.id, Repair::Snapshot));

    let engine = Arc::clone(&b.engine);
    let round = tokio::spawn(async move {
        let outcome = sync_once_with(&engine, relayed, SECRET, None, &mut stalls).await;
        (outcome, stalls)
    });

    // Cut the round once a page has landed: the pages applied and the cursor
    // saying where they stopped are what the next round resumes from.
    let mut waited = 0;
    while b.engine.count_by_id(ca.id).unwrap().unwrap_or(0) < SNAPSHOT_PAGE as u64 {
        waited += 1;
        assert!(waited < 30_000, "the snapshot's first page never landed on B");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    cut.notify_one();
    let (outcome, mut stalls) = round.await.unwrap();
    assert!(outcome.is_err(), "the round was cut, not completed: {outcome:?}");
    let held = b.engine.count_by_id(ca.id).unwrap().expect("a partial copy stands here");
    assert!(
        held >= SNAPSHOT_PAGE as u64 && held < DOCUMENTS as u64,
        "part of A's copy and not all of it, so there is a pull to resume: {held}"
    );
    assert!(stalls.repairing(a.engine.node_id()), "and the repair is still under way");

    // Between the pages. The round that resumes the pull is the one that
    // finds out.
    assert!(a.engine.drop_collection("shop", "bench").unwrap());
    let dropped = a.engine.collection_dropped_at(ca.id).unwrap().expect("A's tombstone");
    let minted = b.engine.version_vector().unwrap().get(b.engine.origin());

    let outcome = sync_once_with(&b.engine, a.addr, SECRET, None, &mut stalls).await.unwrap();
    assert!(outcome.repairing, "the resumed round is the repair: {outcome:?}");
    assert!(!stalls.repairing(a.engine.node_id()), "which ended with the drop");

    if let Ok(kept) = b.engine.get_collection("shop", "bench") {
        panic!(
            "B kept {} documents of the incarnation A dropped between pages, and goes on \
             advertising it",
            b.engine.count(&kept, kimmy_storage::WalkScope::Request).unwrap()
        );
    }
    assert_eq!(b.engine.count_by_id(ca.id).unwrap(), None, "the partial copy went with the drop");
    assert_eq!(
        b.engine.collection_dropped_at(ca.id).unwrap(),
        Some(dropped),
        "the tombstone is at A's stamp, not B's clock"
    );
    assert_eq!(
        b.engine.version_vector().unwrap().get(b.engine.origin()),
        minted,
        "a replicated drop mints no entry here"
    );
}

/// A collection genuinely recreated on the peer after the drop is still
/// pulled — the tombstone rule subtracts one incarnation, not the name.
///
/// A drops the collection and B applies the drop; B then creates it again,
/// under a stamp later than the drop, and writes into the new life. The
/// entry that carried that creation is gone — collected on B, and A's
/// position has already moved past it — so the only thing that can find the
/// new collection is the check, and the only thing that can bring it is a
/// snapshot. Both must happen: A's tombstone is older than the incarnation
/// B names, so the id is reported, confirmed, and repaired.
///
/// What arrives is the new life and nothing of the old one: the collection
/// stands at *B's* creation stamp rather than A's apply clock — the
/// incarnation A then advertises, and what a replayed drop is judged
/// against — and its documents are the ones written since, with none of the
/// buried life's coming back with them.
#[tokio::test]
async fn a_collection_recreated_on_the_peer_after_the_drop_is_still_pulled() {
    use kimmy_cluster::{ReplicationConfig, RoundReport, SeedSource, replicate};

    let a = node().await;
    let b = node().await;

    let ca = a.engine.create_collection("shop", "bench").unwrap();
    let old: Vec<_> = (0..10).map(|n| doc! { "_id": format!("old-{n}") }).collect();
    a.engine.insert_many(&ca, old).unwrap();
    sync(&a, &b).await;
    assert_eq!(
        b.engine
            .count(
                &b.engine.get_collection("shop", "bench").unwrap(),
                kimmy_storage::WalkScope::Request
            )
            .unwrap(),
        10
    );

    // The drop, applied on both members.
    assert!(a.engine.drop_collection("shop", "bench").unwrap());
    let dropped = a.engine.collection_dropped_at(ca.id).unwrap().expect("A's tombstone");
    sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    assert!(b.engine.get_collection("shop", "bench").is_err(), "B applied the drop");

    // And a new life for the name, on B, once B's drop purger has removed what
    // the first one held (ADR-189).
    b.engine.finish_purges_now().unwrap();
    // A's too, or A's pull of the recreation waits for it at the creation.
    a.engine.finish_purges_now().unwrap();
    let recreated = b.engine.create_collection("shop", "bench").unwrap();
    assert!(recreated.created > dropped.hlc, "the recreation is later than the drop it follows");
    let new: Vec<_> = (0..10).map(|n| doc! { "_id": format!("new-{n}") }).collect();
    b.engine.insert_many(&recreated, new).unwrap();

    // A's position has moved past the creation without it, and B has since
    // collected the history that carried it: the entries path can never
    // bring this collection, whichever member asks.
    let past = b.engine.version_vector().unwrap();
    a.engine.apply_peer_batch(&past, &[], Hlc::ZERO, true).unwrap();
    b.engine
        .collect_garbage_at(
            kimmy_storage::physical_now_ms() + 1_000_000_000,
            kimmy_storage::RetentionPolicy::new(0, u64::MAX),
        )
        .unwrap();
    assert!(a.engine.get_collection("shop", "bench").is_err(), "A knows nothing of the new life");

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(vec![b.addr])], SECRET.into(), a.addr);
    config.sync_interval = Duration::from_millis(50);
    config.discovery_interval = Duration::from_millis(50);
    config.on_round = Some(Arc::new(move |report| {
        let _ = tx.send(report);
    }));
    let looping = tokio::spawn(replicate(Arc::clone(&a.engine), config));

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut reported = false;
    let mut repair_rounds = 0usize;
    let restored = loop {
        let report = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "the recreation was never pulled: reported={reported} \
                     repair_rounds={repair_rounds}"
                )
            })
            .expect("the loop must keep reporting");
        reported |= report.divergent_collections > 0;
        repair_rounds += report.repair_rounds;
        if let Ok(on_a) = a.engine.get_collection("shop", "bench")
            && a.engine.count(&on_a, kimmy_storage::WalkScope::Request).unwrap() == 10
        {
            break on_a;
        }
    };
    looping.abort();

    assert!(reported, "the check reported the id A holds a tombstone for");
    assert!(repair_rounds >= 1, "and a round was spent repairing it: {repair_rounds}");
    assert_eq!(
        restored.created, recreated.created,
        "restored under B's creation stamp, not A's apply clock"
    );
    for n in 0..10 {
        let id = DocId::String(format!("new-{n}"));
        assert!(a.engine.get(&restored, &id).unwrap().is_some(), "the new life's documents");
        let buried = DocId::String(format!("old-{n}"));
        assert!(a.engine.get(&restored, &buried).unwrap().is_none(), "and none of the old one's");
    }
}

#[tokio::test]
async fn a_delete_crosses_the_wire_in_a_snapshot_to_a_member_that_held_the_document() {
    // ADR-167 over the real protocol: a page's deletes must survive BSON and
    // the transport. C holds the document, A deletes it and collects its
    // oplog, so C -- below A's horizon -- is served a snapshot, and the delete
    // must reach it there.
    let a = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": 1 }).unwrap();
    a.engine.insert(&ca, doc! { "_id": 2 }).unwrap();

    let c = node().await;
    sync_once(&c.engine, a.addr, SECRET, None).await.unwrap();
    let cc = c.engine.get_collection("shop", "orders").unwrap();
    assert_eq!(
        c.engine.count(&cc, kimmy_storage::WalkScope::Request).unwrap(),
        2,
        "C must hold the document first"
    );

    assert!(a.engine.delete(&ca, &DocId::Int64(2)).unwrap());
    // Retention keeps an origin's newest entry, so a later write stands in
    // front of the delete before A collects a day behind it.
    let later = kimmy_storage::physical_now_ms() + 36 * HOUR_MS;
    move_clocks_36_hours(&[&a, &c]);
    a.engine.apply_batch(&[entry_stamped(ca.id, later)]).unwrap();
    a.engine
        .collect_garbage_at(
            later + HOUR_MS,
            kimmy_storage::RetentionPolicy::new(DAY_SECS, u64::MAX),
        )
        .unwrap();
    assert!(
        !a.engine.can_serve_peer_holding(&c.engine.version_vector().unwrap()).unwrap(),
        "the fixture must put C below A's horizon, or this is the entries route"
    );

    sync_once(&c.engine, a.addr, SECRET, None).await.expect("C catches up from A by snapshot");
    assert!(c.engine.get(&cc, &DocId::Int64(2)).unwrap().is_none(), "the delete must travel");
    assert!(c.engine.get(&cc, &DocId::Int64(1)).unwrap().is_some());
    assert!(
        c.engine.get(&cc, &DocId::String("clock".into())).unwrap().is_some(),
        "the snapshot served"
    );
}

#[tokio::test]
async fn a_delete_reaches_a_member_through_one_that_never_held_the_document() {
    // C holds the document; A deletes it; B, which never held it, catches up from A by
    // snapshot and records the tombstone (ADR-228); C then catches up from B by
    // snapshot, and B's walk carries it, so C loses the document.
    //
    // Both catch-ups are snapshots, which takes arranging: a member is served
    // one only when its peer has collected an entry it lacks.
    let a = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": 1 }).unwrap();
    a.engine.insert(&ca, doc! { "_id": 2 }).unwrap();

    let c = node().await;
    sync_once(&c.engine, a.addr, SECRET, None).await.unwrap();
    let cc = c.engine.get_collection("shop", "orders").unwrap();

    assert!(a.engine.delete(&ca, &DocId::Int64(2)).unwrap());
    a.engine
        .collect_garbage_at(
            kimmy_storage::physical_now_ms() + 1_000_000_000,
            kimmy_storage::RetentionPolicy::new(0, u64::MAX),
        )
        .unwrap();

    let b = node().await;
    sync_once(&b.engine, a.addr, SECRET, None).await.expect("B catches up from A by snapshot");
    let cb = b.engine.get_collection("shop", "orders").unwrap();
    assert!(b.engine.get(&cb, &DocId::Int64(2)).unwrap().is_none());

    b.engine.insert(&cb, doc! { "_id": 3 }).unwrap();
    let later = kimmy_storage::physical_now_ms() + 36 * HOUR_MS;
    move_clocks_36_hours(&[&a, &b, &c]);
    b.engine.apply_batch(&[entry_stamped(cb.id, later)]).unwrap();
    b.engine
        .collect_garbage_at(
            later + HOUR_MS,
            kimmy_storage::RetentionPolicy::new(DAY_SECS, u64::MAX),
        )
        .unwrap();
    assert!(
        !b.engine.can_serve_peer_holding(&c.engine.version_vector().unwrap()).unwrap(),
        "the fixture must put C below B's horizon, or this is the entries route"
    );

    sync_once(&c.engine, b.addr, SECRET, None).await.expect("C catches up from B by snapshot");
    assert!(
        c.engine.get(&cc, &DocId::Int64(3)).unwrap().is_some(),
        "the snapshot must have served"
    );
    assert!(
        c.engine.get(&cc, &DocId::Int64(2)).unwrap().is_none(),
        "the delete travelled through the member that never held the document"
    );
}

#[tokio::test]
async fn a_delete_arriving_by_entries_in_an_interrupted_multi_page_pull_still_reaches_a_downstream_member()
 {
    // The shape the review reproduced for ADR-167's cut mechanism. B takes the first page
    // of A's snapshot, which carries the delete of a document B never held as a bare
    // tombstone, and the pull is then interrupted: no grant, no hole. The `Delete` entry
    // reaches B by entries. C holds the document and pulls from B by entries. The entry
    // must be appended when it meets the tombstone (ADR-228): otherwise B has nothing to
    // serve C for the delete, and C keeps the document.
    let a = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    let docs = kimmy_storage::SNAPSHOT_PAGE as i64 + 1;
    for i in 0..docs {
        a.engine.insert(&ca, doc! { "_id": i }).unwrap();
    }
    let c = node().await;
    for _ in 0..8 {
        sync_once(&c.engine, a.addr, SECRET, None).await.unwrap();
    }
    let cc = c.engine.get_collection("shop", "orders").unwrap();
    assert!(c.engine.get(&cc, &DocId::Int64(0)).unwrap().is_some(), "premise: C holds it");

    assert!(a.engine.delete(&ca, &DocId::Int64(0)).unwrap());
    let entries = a
        .engine
        .read_oplog_from(kimmy_core::Hlc::ZERO, 100_000, kimmy_storage::WalkScope::Background)
        .unwrap();

    let b = node().await;
    let mut progress = kimmy_storage::SnapshotProgress::whole_database();
    let first = a.engine.snapshot_page(None, None).unwrap();
    assert!(first.next.is_some() && !first.deleted_documents.is_empty(), "premise: a first page");
    b.engine.apply_snapshot_page(a.engine.node_id(), &mut progress, &first).unwrap();
    assert!(!progress.is_complete(), "premise: the pull is interrupted");
    // The entries arrive after page 1.
    b.engine.apply_batch(&entries).unwrap();

    for _ in 0..4 {
        sync_once(&c.engine, b.addr, SECRET, None).await.unwrap();
    }
    assert!(
        c.engine.get(&cc, &DocId::Int64(0)).unwrap().is_none(),
        "C, which held the document, ends without it"
    );
}

// -----------------------------------------------------------------------
// The count half on both sides (ADR-168)
// -----------------------------------------------------------------------

/// A probe built the way `kimmy-cluster::peers` builds one: this node's
/// witnessed vector first, then its count.
fn probe_of(engine: &Engine, id: kimmy_core::CollectionId) -> Option<DivergenceProbe> {
    let mine_at = Some(engine.witnessed_vector().unwrap());
    let mine_count = engine.count_by_id(id).unwrap();
    Some(DivergenceProbe { id, mine_count, mine_at })
}

#[tokio::test]
async fn a_member_draining_its_peers_writes_does_not_compare_a_count_it_read_before_its_pull() {
    // The defect: a member's count is read once per tick, before its pulls,
    // and the peer's when the probe reaches it, after them. A replica taking
    // in an origin's steady writes compared the two, found its own lag, and
    // after two such contacts confirmed a divergence and ran a repair for
    // it. The gate deferred only when the PEER trailed.
    let a = node().await;
    let b = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": 0 }).unwrap();
    sync(&a, &b).await;
    sync(&a, &b).await;

    let mut stalls = kimmy_cluster::transport::PeerStalls::new();
    for round in 1..=6i64 {
        for i in 0..20 {
            a.engine.insert(&ca, doc! { "_id": round * 100 + i }).unwrap();
        }
        let probe = probe_of(&b.engine, ca.id);
        let outcome = sync_once_with(&b.engine, a.addr, SECRET, probe, &mut stalls).await.unwrap();
        assert!(outcome.divergent.is_some(), "round {round}: the check must have run: {outcome:?}");
        assert_eq!(outcome.count_probe, None, "round {round}: nothing compared: {outcome:?}");
        assert!(outcome.count_probe_deferred, "round {round}: deferred, and counted as such");
    }

    // The writes stop and the replica catches up: its next count is compared,
    // and agrees.
    let probe = probe_of(&b.engine, ca.id);
    let outcome = sync_once_with(&b.engine, a.addr, SECRET, probe, &mut stalls).await.unwrap();
    assert_eq!(outcome.count_probe, Some((ca.id, false)), "compared, and equal: {outcome:?}");
}

#[tokio::test]
async fn a_self_side_held_still_is_compared_and_its_real_difference_found() {
    // The self side's standing-still rule, which is defensive: the sync loop
    // re-reads this node's vector every tick and a checked contact leaves it
    // covering the peer, so the loop never presents the same trailing position
    // twice -- a wedged member is caught by its PEERS' side (ADR-145). This
    // test holds the probe's vector and count still across contacts itself,
    // the one way to reach the rule, and asserts it compares rather than
    // defers for ever: after FROZEN_CONTACTS deferred contacts the count is
    // compared and the difference found.
    let a = node().await;
    let b = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": 1 }).unwrap();
    sync(&a, &b).await;
    sync(&a, &b).await;

    let stuck = probe_of(&b.engine, ca.id);
    a.engine.insert(&ca, doc! { "_id": 2 }).unwrap();

    let mut stalls = kimmy_cluster::transport::PeerStalls::new();
    // The contacts of this test take no time.
    stalls.set_frozen_after(Duration::ZERO);
    for contact in 1..=kimmy_cluster::FROZEN_CONTACTS {
        stalls.tick_opened();
        let outcome =
            sync_once_with(&b.engine, a.addr, SECRET, stuck.clone(), &mut stalls).await.unwrap();
        assert!(outcome.count_probe_deferred, "contact {contact}: not yet still: {outcome:?}");
    }
    for contact in 0..2 {
        stalls.tick_opened();
        let outcome =
            sync_once_with(&b.engine, a.addr, SECRET, stuck.clone(), &mut stalls).await.unwrap();
        assert_eq!(
            outcome.count_probe,
            Some((ca.id, true)),
            "still for FROZEN_CONTACTS: compared, and the difference found ({contact}): {outcome:?}"
        );
    }
}

#[tokio::test]
async fn while_one_member_keeps_writing_the_count_half_against_it_stays_quiet() {
    // Pinned, because it is deliberate and must not be discovered: it takes no
    // bulk load. One document a round on one member keeps every contact against
    // it deferred -- this node trails it on its origin and moves -- so no count
    // is compared against that member while it writes. The gate before ADR-168
    // compared here, and found a mismatch, on the first round: this is the
    // consequence of the change, not behaviour it inherited.
    let a = node().await;
    let b = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    sync(&a, &b).await;
    sync(&a, &b).await;

    let mut stalls = kimmy_cluster::transport::PeerStalls::new();
    for round in 0..12i64 {
        a.engine.insert(&ca, doc! { "_id": round }).unwrap();
        let probe = probe_of(&b.engine, ca.id);
        let outcome = sync_once_with(&b.engine, a.addr, SECRET, probe, &mut stalls).await.unwrap();
        assert_eq!(outcome.count_probe, None, "round {round}: {outcome:?}");
        assert!(outcome.count_probe_deferred, "round {round}: deferred, not skipped");
    }
}

// Where a pull's time goes (ADR-175)
//
// Each series is proven by making the one thing it measures slow and seeing
// that series, and not its neighbours, move. A timing that reads small is the
// failure this guards against: it is indistinguishable from a healthy one.

/// How long a slowed phase must read, and how long the others may: far
/// enough apart that a loaded machine does not blur them.
const SLOW: Duration = Duration::from_millis(400);
const FLOOR: Duration = Duration::from_millis(350);

/// [`SLOW`] and [`FLOOR`], widened for the three phase tests below
/// (`a_pull_that_waits_for_the_writer_says_so_apart_from_applying`,
/// `a_pull_whose_commit_is_slow_says_so_in_apply`,
/// `a_pull_from_a_slow_peer_says_so_in_serve`). Each injects one delay,
/// `PHASE_SLOW`, and asserts that the phase it lands in reads at least
/// `PHASE_FLOOR`: a lower bound the delay itself guarantees. The phases it
/// does not land in are not held to a fixed floor, which a slow fsync on a
/// loaded, shared disk (one CI run measured `apply` at 371.80 ms against a
/// 350 ms floor, on a batch whose apply commits twice) or a stalled host
/// crosses on its own. Each is read against the phase that was slowed
/// instead ([`assert_not_counted_in`]), and all three against the wall time
/// of the pull that measured them: the phases are disjoint, so they cannot add
/// up to more than that.
const PHASE_SLOW: Duration = Duration::from_millis(1_500);
const PHASE_FLOOR: Duration = Duration::from_secs(1);

/// A plain TCP relay to `target` that holds every chunk the far side sends
/// back for `delay` before passing it on. The TLS inside is untouched: it is
/// a slow wire, not a party to the conversation.
async fn slow_relay(target: std::net::SocketAddr, delay: Duration) -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            tokio::spawn(async move {
                let Ok(server) = TcpStream::connect(target).await else { return };
                let (mut cr, mut cw) = client.into_split();
                let (mut sr, mut sw) = server.into_split();
                let up = async { tokio::io::copy(&mut cr, &mut sw).await.map(drop) };
                let down = async {
                    use tokio::io::{AsyncReadExt, AsyncWriteExt};
                    let mut buf = vec![0u8; 64 * 1024];
                    loop {
                        let n = sr.read(&mut buf).await?;
                        if n == 0 {
                            return Ok::<(), std::io::Error>(());
                        }
                        tokio::time::sleep(delay).await;
                        cw.write_all(&buf[..n]).await?;
                    }
                };
                let _ = tokio::join!(up, down);
            });
        }
    });
    addr
}

/// A plain TCP relay to `target` that injects `delay / 2` once on the first
/// server-to-client chunk after each client-to-server turn (and relays any
/// remaining chunks of that reply at wire speed). Each truncated drain pull
/// performs two sequential turns on the wire (`AskVersions -> Vectors` and
/// `AskEntries -> Entries`), so whether a pull opens a fresh connection or
/// reuses a persistent pooled stream (ADR-297), it spends at least `delay` on
/// the wire and nothing the host does can make it spend less.
async fn delayed_relay(target: std::net::SocketAddr, delay: Duration) -> std::net::SocketAddr {
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let turn_delay = delay / 2;
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            tokio::spawn(async move {
                let Ok(server) = TcpStream::connect(target).await else { return };
                let (mut cr, mut cw) = client.into_split();
                let (mut sr, mut sw) = server.into_split();
                let armed = Arc::new(AtomicBool::new(false));
                let armed_up = Arc::clone(&armed);
                let up = async move {
                    let mut buf = [0u8; 16 * 1024];
                    loop {
                        let n = cr.read(&mut buf).await?;
                        if n == 0 {
                            let _ = sw.shutdown().await;
                            return Ok::<(), std::io::Error>(());
                        }
                        // Arm before forwarding so the server cannot emit its reply
                        // before `down` observes `armed == true`.
                        armed_up.store(true, Ordering::Release);
                        sw.write_all(&buf[..n]).await?;
                    }
                };
                let down = async move {
                    let mut buf = [0u8; 16 * 1024];
                    loop {
                        let n = sr.read(&mut buf).await?;
                        if n == 0 {
                            let _ = cw.shutdown().await;
                            return Ok::<(), std::io::Error>(());
                        }
                        if armed.swap(false, Ordering::AcqRel) {
                            tokio::time::sleep(turn_delay).await;
                        }
                        cw.write_all(&buf[..n]).await?;
                    }
                };
                let _ = tokio::join!(up, down);
            });
        }
    });
    addr
}

/// A source with `n` documents written, and an empty member to pull them.
async fn a_source_holding(n: usize) -> (Node, Node) {
    let a = node().await;
    let b = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert_many(&ca, (0..n).map(|i| doc! { "_id": i as i64 }).collect()).unwrap();
    (a, b)
}

/// One pull into `into` from `peer`, and its timing as the replication loop
/// reads it: from the `PeerStalls` the round left it on, the only place a
/// pull's timing is carried (ADR-175).
async fn pull_timed(
    into: &Engine,
    peer: std::net::SocketAddr,
) -> (kimmy_storage::SyncOutcome, kimmy_storage::PullTiming) {
    let (outcome, pull, _) = pull_measured(into, peer).await;
    (outcome, pull)
}

/// [`pull_timed`], and the wall time of the whole pull as the caller saw it.
async fn pull_measured(
    into: &Engine,
    peer: std::net::SocketAddr,
) -> (kimmy_storage::SyncOutcome, kimmy_storage::PullTiming, Duration) {
    let mut stalls = PeerStalls::new();
    let started = std::time::Instant::now();
    let outcome = sync_once_with(into, peer, SECRET, None, &mut stalls).await.expect("pull");
    let took = started.elapsed();
    let pull = stalls.take_pull().expect("a window was pulled");
    (outcome, pull, took)
}

/// A pull's phases are disjoint and measured inside the pull, so together
/// they fit in its wall time, however long a stalled host made any of them.
/// A check on double counting, not a tight one: where the slowed thing sits
/// outside the phases (the slow relay of the serve test delays the handshake
/// and the version exchange, which no phase counts), the sum has seconds of
/// slack, and the per-phase bounds beside it carry the test.
/// That the delay in the `slowed` phase is not also counted in `other`.
///
/// A delay counted in the wrong phase either moves there, and the slowed
/// phase then misses its floor, or is counted in both, and `other` then reads
/// at least as long as `slowed`. So `other` is held to half of `slowed`, and
/// no tighter: a tighter bound catches nothing more of that, and only shrinks
/// what a stall may add to an unslowed phase. A quarter failed on a loaded
/// runner (`apply` 433.76 ms against `serve` 1.503 s) and under a driver that
/// stops the test process for 200 to 600 ms at a time (`apply` 928.87 ms
/// against `serve` 3.185 s); half lets a stall in `other` reach half the
/// slowed phase, 750 ms at the least, and a stall that also lengthens the
/// slowed phase widens it.
fn assert_not_counted_in(
    slowed: (&str, Duration),
    other: (&str, Duration),
    pull: &kimmy_storage::PullTiming,
) {
    assert!(
        other.1 < slowed.1 / 2,
        "the {} delay is not also counted in {}: {pull:?}",
        slowed.0,
        other.0
    );
}

fn assert_phases_fit_in(pull: &kimmy_storage::PullTiming, took: Duration) {
    assert!(
        pull.serve + pull.wait + pull.apply <= took,
        "serve, wait and apply are disjoint phases of one pull: {pull:?} in {took:?}"
    );
}

#[tokio::test]
async fn a_pull_that_waits_for_the_writer_says_so_apart_from_applying() {
    let (a, b) = a_source_holding(50).await;

    // Something else holds the puller's writer for twice `PHASE_SLOW` from
    // before the pull starts, so whatever the handshake costs, the batch
    // still queues for well past the floor.
    let (held_tx, held_rx) = std::sync::mpsc::channel();
    let engine = Arc::clone(&b.engine);
    let holder = std::thread::spawn(move || {
        let _hold = engine.hold_writer(kimmy_storage::WriterHolder::Bulk);
        held_tx.send(()).unwrap();
        std::thread::sleep(2 * PHASE_SLOW);
    });
    held_rx.recv().unwrap();

    let (_, pull, took) = pull_measured(&b.engine, a.addr).await;
    holder.join().unwrap();

    assert!(pull.wait >= PHASE_FLOOR, "the wait behind the writer is the wait phase: {pull:?}");
    // Against the wait itself, not a fixed floor: a wait counted as applying
    // or serving would make that phase as long as the wait, and a stall in
    // either phase on a loaded host can cross a fixed floor on its own. The
    // same reading holds for the unslowed phases of the two tests below.
    assert_not_counted_in(("wait", pull.wait), ("apply", pull.apply), &pull);
    assert_not_counted_in(("wait", pull.wait), ("serve", pull.serve), &pull);
    // Nor counted twice, or in part: the wait is a slice of this pull's own
    // time, and the other phases are the rest.
    assert_phases_fit_in(&pull, took);
    assert_eq!(pull.entries, 51, "the creation and the fifty documents: {pull:?}");
}

#[tokio::test]
async fn a_pull_whose_commit_is_slow_says_so_in_apply() {
    let (a, b) = a_source_holding(50).await;
    // Every commit on the puller waits `PHASE_SLOW` for its append to the log:
    // work the batch does after taking the writer, not a wait for it.
    b.engine.slow_appends_for_test(PHASE_SLOW);

    let (_, pull, took) = pull_measured(&b.engine, a.addr).await;

    assert!(pull.apply >= PHASE_FLOOR, "a slow commit is the apply phase: {pull:?}");
    assert_not_counted_in(("apply", pull.apply), ("wait", pull.wait), &pull);
    assert_not_counted_in(("apply", pull.apply), ("serve", pull.serve), &pull);
    assert_phases_fit_in(&pull, took);
}

/// How many pulls [`a_pull_from_a_slow_peer_says_so_in_serve`] may make to see
/// the slow answer counted in serve alone.
const SERVE_PULLS: usize = 3;

/// The slow answer is counted in serve, on every pull, and not also in wait or
/// apply. Those two are the puller's own commit and its wait for the writer,
/// timed in real time: a loaded disk's fsync or a stalled host can stretch
/// either past half of serve on any one pull, with nothing misattributed. A
/// delay counted in the wrong phase is counted there on every pull, so the
/// test asks for one pull of [`SERVE_PULLS`], each into an empty member, in
/// which neither reads half of serve; and every pull, whatever else, still
/// reads serve at the floor and fits its phases in its wall time.
#[tokio::test]
async fn a_pull_from_a_slow_peer_says_so_in_serve() {
    let (a, b) = a_source_holding(50).await;
    let slow = slow_relay(a.addr, PHASE_SLOW).await;

    let mut pulls = Vec::new();
    let mut into = b;
    for attempt in 1..=SERVE_PULLS {
        if attempt > 1 {
            into = node().await;
        }
        let (_, pull, took) = pull_measured(&into.engine, slow).await;
        assert!(pull.serve >= PHASE_FLOOR, "a slow answer is the serve phase: {pull:?}");
        assert_phases_fit_in(&pull, took);
        let apart = pull.wait < pull.serve / 2 && pull.apply < pull.serve / 2;
        pulls.push(pull);
        if apart {
            return;
        }
    }
    panic!(
        "the serve delay is not also counted in wait or apply: on each of {SERVE_PULLS} pulls one \
         of them read at least half of serve: {pulls:#?}"
    );
}

#[tokio::test]
async fn a_pull_says_how_long_the_oldest_entry_it_lacked_had_waited() {
    let (a, b) = a_source_holding(10).await;
    tokio::time::sleep(SLOW).await;

    let (_, pull) = pull_timed(&b.engine, a.addr).await;
    match pull.oldest_lacked {
        Some(kimmy_storage::EntryWait::Waited(waited)) => {
            assert!(waited >= FLOOR, "written {SLOW:?} before the pull: {pull:?}")
        }
        other => panic!("the oldest lacked entry's wait was not taken: {other:?}"),
    }

    // A fresh write, pulled at once, reads no longer than it has existed: the
    // reading is the entry's age, not something the round always adds. Bound
    // by the time measured around the write and the pull rather than by a
    // fixed floor, which a loaded runner's slow round crossed on its own. The
    // stamp and the clock read are whole milliseconds, hence the grain.
    let ca = a.engine.get_collection("shop", "orders").unwrap();
    let written = std::time::Instant::now();
    a.engine.insert(&ca, doc! { "_id": "fresh" }).unwrap();
    let (_, pull) = pull_timed(&b.engine, a.addr).await;
    let existed = written.elapsed();
    match pull.oldest_lacked {
        Some(kimmy_storage::EntryWait::Waited(waited)) => assert!(
            waited <= existed + Duration::from_millis(2),
            "written {existed:?} before the pull returned: {pull:?}"
        ),
        other => panic!("the fresh entry's wait was not taken: {other:?}"),
    }
    assert_eq!(pull.entries, 1, "only what it lacked was served: {pull:?}");
}

/// Run the replication loop on `into` against `peer` until a tick reports
/// what `done` is waiting for, and return every report and lag it saw.
async fn loop_until(
    into: &Node,
    peer: std::net::SocketAddr,
    interval: Duration,
    done: impl Fn(&kimmy_cluster::PullReport) -> bool,
) -> (kimmy_cluster::PullReport, Vec<u64>) {
    use kimmy_cluster::{ReplicationConfig, RoundReport, SeedSource, replicate};

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
    let (lag_tx, mut lag_rx) = tokio::sync::mpsc::unbounded_channel::<u64>();
    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(vec![peer])], SECRET.into(), into.addr);
    config.sync_interval = interval;
    config.discovery_interval = Duration::from_millis(50);
    config.on_round = Some(Arc::new(move |report| {
        let _ = tx.send(report);
    }));
    config.on_lag = Some(Arc::new(move |lag| {
        let _ = lag_tx.send(lag);
    }));
    let looping = tokio::spawn(replicate(Arc::clone(&into.engine), config));

    let mut seen = kimmy_cluster::PullReport::default();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while !done(&seen) {
        let report = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| panic!("no tick reported it in time; saw {seen:?}"))
            .expect("the loop must keep reporting");
        seen.add(&report.pulls);
    }
    looping.abort();
    let mut lags = Vec::new();
    while let Ok(lag) = lag_rx.try_recv() {
        lags.push(lag);
    }
    (seen, lags)
}

#[tokio::test]
async fn a_drain_the_tick_cannot_finish_is_counted_as_ended_by_the_budget() {
    use kimmy_cluster::ContactEnd;

    // Three full windows behind a peer whose every answer takes `SLOW`: the
    // first pull alone outlasts a one-second tick, so the contact ends with
    // the window truncated and the next pull not started.
    let (a, b) = a_source_holding(3 * kimmy_cluster::protocol::MAX_BATCH).await;
    let slow = slow_relay(a.addr, SLOW).await;

    let (seen, lags) = loop_until(&b, slow, Duration::from_secs(1), |seen| {
        seen.contacts[ContactEnd::Budget.slot()] >= 1
    })
    .await;

    assert_eq!(seen.contacts[ContactEnd::Ceiling.slot()], 0, "{seen:?}");
    assert_eq!(seen.contacts[ContactEnd::Failed.slot()], 0, "{seen:?}");
    assert!(seen.serve.sum_us >= FLOOR.as_micros() as u64, "the tick went to serving: {seen:?}");
    // The lag the budget left, in milliseconds: the entries were written
    // before a pull that took longer than a second, so it is past a
    // thousand, which a reading in whole seconds could not be.
    assert!(
        lags.iter().any(|&lag| (1_000..600_000).contains(&lag)),
        "a truncated contact leaves a lag, reported in milliseconds: {lags:?}"
    );
}

#[tokio::test]
async fn a_drain_the_tick_finishes_is_counted_as_caught_up() {
    use kimmy_cluster::ContactEnd;

    // The same backlog from a peer that answers at once is drained inside a
    // generous tick, and no contact ends any other way. The tick's budget is
    // its interval, read on the wall clock (a paused tokio clock does not
    // hold it), and the next pull is made only while more time is left than
    // the slowest pull took: a five-second tick was ended by the budget
    // whenever a stalled or loaded host's pull took more than what was left.
    // An hour is past anything this test survives, its own sixty-second wait
    // included, so only the drain can end the contact.
    let (a, b) = a_source_holding(3 * kimmy_cluster::protocol::MAX_BATCH).await;

    let (seen, _) = loop_until(&b, a.addr, Duration::from_secs(3_600), |seen| {
        seen.contacts[ContactEnd::CaughtUp.slot()] >= 1
    })
    .await;

    assert_eq!(seen.contacts[ContactEnd::Budget.slot()], 0, "{seen:?}");
    assert_eq!(seen.contacts[ContactEnd::Ceiling.slot()], 0, "{seen:?}");
    assert_eq!(seen.contacts[ContactEnd::Failed.slot()], 0, "{seen:?}");
    assert!(seen.serve.count >= 3, "three windows, each a pull: {seen:?}");
    assert_eq!(seen.entries, 3 * kimmy_cluster::protocol::MAX_BATCH as u64 + 1, "{seen:?}");
}

#[tokio::test]
async fn an_entry_served_below_the_members_position_is_not_read_as_a_wait() {
    // A span held as state is served below the member's position (ADR-172):
    // an entry it already covers, however old, is not one it was waiting for,
    // and reading its age as a wait would put a repair's history into the
    // series meant for the time entries queue.
    let (a, r, _ca, _s) = a_member_holding_a_repaired_entry_below_its_position().await;

    let (outcome, pull) = pull_timed(&r.engine, a.addr).await;
    assert_eq!(outcome.superseded, 1, "the held entry alone is served: {outcome:?}");
    assert_eq!(pull.entries, 1, "{pull:?}");
    assert_eq!(pull.oldest_lacked, None, "nothing served was lacked: {pull:?}");
}

/// A plain TCP relay to `target` that passes one round through until the peer
/// has sent back `served` bytes — a window — and then closes the connection
/// at this member's next request. The round applies the window and fails on
/// what comes after it, the divergence check.
async fn relay_cut_after_a_window(
    target: std::net::SocketAddr,
    served: usize,
) -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            tokio::spawn(async move {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let Ok(server) = TcpStream::connect(target).await else { return };
                let (mut cr, mut cw) = client.into_split();
                let (mut sr, mut sw) = server.into_split();
                let sent_back = Arc::new(AtomicUsize::new(0));
                let up = {
                    let sent_back = Arc::clone(&sent_back);
                    async move {
                        let mut buf = vec![0u8; 64 * 1024];
                        loop {
                            let n = cr.read(&mut buf).await.unwrap_or(0);
                            if n == 0 || sent_back.load(Ordering::SeqCst) >= served {
                                return;
                            }
                            if sw.write_all(&buf[..n]).await.is_err() {
                                return;
                            }
                        }
                    }
                };
                let down = async {
                    let mut buf = vec![0u8; 64 * 1024];
                    loop {
                        let n = sr.read(&mut buf).await.unwrap_or(0);
                        if n == 0 || cw.write_all(&buf[..n]).await.is_err() {
                            return;
                        }
                        sent_back.fetch_add(n, Ordering::SeqCst);
                    }
                };
                // Whichever side stops first ends the connection both ways.
                tokio::select! { _ = up => {}, _ = down => {} }
            });
        }
    });
    addr
}

#[tokio::test]
async fn a_window_applied_before_its_round_fails_is_still_a_pull() {
    use kimmy_cluster::ContactEnd;

    // Fifty documents of 4 KiB each, so the window is far past the handshake
    // in size and the cut lands after it. The round commits the window, then
    // fails asking the peer for the divergence check.
    let a = node().await;
    let b = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    let body = "x".repeat(4 * 1024);
    a.engine
        .insert_many(&ca, (0..50).map(|i| doc! { "_id": i as i64, "body": body.clone() }).collect())
        .unwrap();
    let cut = relay_cut_after_a_window(a.addr, 64 * 1024).await;

    let (seen, _) = loop_until(&b, cut, Duration::from_secs(5), |seen| {
        seen.contacts[ContactEnd::Failed.slot()] >= 1
    })
    .await;

    let cb = b.engine.get_collection("shop", "orders").expect("the window was applied");
    assert_eq!(
        b.engine.count(&cb, kimmy_storage::WalkScope::Request).unwrap(),
        50,
        "and committed before the round failed"
    );
    assert!(seen.serve.count >= 1, "the applied window is a pull: {seen:?}");
    assert!(seen.entries >= 51, "carrying what it applied: {seen:?}");
}

// ---------------------------------------------------------------------------
// ADR-180: a member that caught up by snapshot serves onward the index
// definitions it restored. `m` holds a prefix of `a`'s history and is behind
// the change; `a`'s oplog is then aged out entirely, so `p` joining afresh can
// only catch up by snapshot -- state, with no entry behind it until this
// record. `m` then syncs from `p` alone, through real rounds.
// ---------------------------------------------------------------------------

/// Age `engine`'s oplog out completely, so a peer behind it must snapshot.
fn age_out_fully(engine: &Engine) {
    engine
        .collect_garbage_at(
            kimmy_storage::physical_now_ms() + 1_000_000_000,
            kimmy_storage::RetentionPolicy::new(0, u64::MAX),
        )
        .unwrap();
}

/// `a` with `shop.orders` and a document `m` has already pulled; then the
/// index `by_x` and a second document, which `m` has not.
/// Whether `engine` still holds the entry for `a`'s index `by_x`: without
/// it, a member that lacks the index can only have it from `engine` by
/// snapshot.
fn holds_the_index_entry(engine: &Engine, a: &Engine) -> bool {
    let stamp = a.get_collection("shop", "orders").unwrap().index("by_x").unwrap().created;
    engine.oplog_entry(&stamp.unwrap()).unwrap().is_some()
}

async fn origin_ahead_of_m_by_an_index() -> (Node, Node) {
    let a = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": 1, "x": 1 }).unwrap();
    let m = node().await;
    sync_once(&m.engine, a.addr, SECRET, None).await.unwrap();

    a.engine.create_index("shop", "orders", vec![field("x")], false, Some("by_x".into())).unwrap();
    a.engine.insert(&ca, doc! { "_id": 2, "x": 2 }).unwrap();
    (a, m)
}

#[tokio::test]
async fn an_index_restored_by_snapshot_relays_to_a_member_that_holds_the_collection() {
    // The reproduction. Before ADR-180 `p` served `m` a window with the
    // document after the index and not the index, `m` witnessed past it, and
    // nothing ever served it again.
    let (a, m) = origin_ahead_of_m_by_an_index().await;
    age_out_fully(&a.engine);
    assert!(
        !holds_the_index_entry(&a.engine, &a.engine),
        "premise: p can only have it by snapshot"
    );

    let p = node().await;
    sync_once(&p.engine, a.addr, SECRET, None).await.unwrap();
    sync_once(&m.engine, p.addr, SECRET, None).await.unwrap();

    let held = m.engine.get_collection("shop", "orders").unwrap();
    assert_eq!(
        m.engine.count(&held, kimmy_storage::WalkScope::Request).unwrap(),
        2,
        "m took the window: {:?}",
        held.indexes
    );
    assert!(held.index("by_x").is_some(), "and the index in it: {:?}", held.indexes);
    assert_eq!(p.engine.ddl_relogged(), 1, "counted where p re-logged it");
}

#[tokio::test]
async fn control_the_same_relay_without_the_snapshot_hop() {
    // Same topology, `a`'s oplog left intact, so `p` catches up by entries.
    // Passing on main as well: the relay is sound, and the hop is the whole
    // difference.
    let (a, m) = origin_ahead_of_m_by_an_index().await;

    assert!(holds_the_index_entry(&a.engine, &a.engine), "premise: p can have it by entries");
    let p = node().await;
    sync_once(&p.engine, a.addr, SECRET, None).await.unwrap();
    sync_once(&m.engine, p.addr, SECRET, None).await.unwrap();

    let held = m.engine.get_collection("shop", "orders").unwrap();
    assert!(held.index("by_x").is_some(), "control: {:?}", held.indexes);
}

#[tokio::test]
async fn an_index_relays_through_two_snapshot_hops() {
    // `q` catches up from `p` by snapshot too, so what `q` serves `m` is a
    // re-log of a re-log -- at `a`'s stamp, never at `p`'s.
    let (a, m) = origin_ahead_of_m_by_an_index().await;
    let stamp = a.engine.get_collection("shop", "orders").unwrap().index("by_x").unwrap().created;
    age_out_fully(&a.engine);

    let p = node().await;
    sync_once(&p.engine, a.addr, SECRET, None).await.unwrap();
    age_out_fully(&p.engine);
    assert!(
        !holds_the_index_entry(&p.engine, &a.engine),
        "premise: q can only have it by snapshot"
    );
    let q = node().await;
    sync_once(&q.engine, p.addr, SECRET, None).await.unwrap();

    sync_once(&m.engine, q.addr, SECRET, None).await.unwrap();
    let held = m.engine.get_collection("shop", "orders").unwrap();
    assert!(held.index("by_x").is_some(), "m learned the index from q: {:?}", held.indexes);
    let entry = q.engine.oplog_entry(&stamp.unwrap()).unwrap().expect("q holds the entry");
    assert_eq!(entry.stamp.node, a.engine.node_id(), "at a's stamp, not p's");
}

// ---------------------------------------------------------------------------
// The rest of ADR-180's sweep: every other change a whole-database snapshot
// grants as state, relayed through the member that took the snapshot.
//
// The topology is the index case's. `m` holds a prefix of `a`'s history and
// is behind one change; `a` then writes a trailing document into a
// collection `m` holds, so `p`'s window to `m` is not empty; `a`'s oplog is
// aged out entirely, so `p` joining afresh can only catch up by snapshot; `m`
// then talks to `p` alone, in four bare rounds (`Pull::Rounds`) and again in
// the member's own replication loop (`Pull::Loop`), which adds the divergence
// check and its repairs. A control for each shows the same change reaching
// `m` by entries, so a red here is the snapshot hop and not the harness.
//
// On main: vector configuration on and off, an index drop, a collection drop
// and a document delete fail both ways. An empty collection's creation fails
// the bare rounds only; the loop heals it. The settled definition (ADR-132)
// and a delete through a member that held the document pass: ADR-180 and
// ADR-167 cover them.
// ---------------------------------------------------------------------------

/// `a` with `shop.orders` and document 1, `m` having pulled all of it, and
/// `setup` run on `a` before `m` pulls (what `m` is to hold already).
async fn origin_and_a_member_that_holds_it(
    setup: impl FnOnce(&Engine, &kimmy_storage::CollectionMeta),
) -> (Node, Node, kimmy_storage::CollectionMeta) {
    let a = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": 1, "x": 1 }).unwrap();
    setup(&a.engine, &ca);
    let m = node().await;
    sync_once(&m.engine, a.addr, SECRET, None).await.unwrap();
    (a, m, ca)
}

/// How `m` pulls from `p`: four bare rounds, or the member's own replication
/// loop (discovery, the divergence check, repairs) for a dozen rounds.
#[derive(Clone, Copy)]
enum Pull {
    Rounds,
    Loop,
}

/// Have `p` take `a`'s state by snapshot (`age_out` first, so it can only be
/// that) or by entries. Returns `p`.
async fn p_catches_up_from(a: &Node, by_snapshot: bool) -> Node {
    if by_snapshot {
        age_out_fully(&a.engine);
    }
    let p = node().await;
    sync_once(&p.engine, a.addr, SECRET, None).await.unwrap();
    p
}

/// Let `m` pull from `p` alone.
async fn m_pulls_from(m: &Node, p: &Node, how: Pull) {
    match how {
        Pull::Rounds => {
            for _ in 0..4 {
                sync_once(&m.engine, p.addr, SECRET, None).await.unwrap();
            }
        }
        Pull::Loop => {
            use kimmy_cluster::{ReplicationConfig, RoundReport, SeedSource, replicate};
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
            let mut config = ReplicationConfig::new(
                vec![SeedSource::Static(vec![p.addr])],
                SECRET.into(),
                m.addr,
            );
            config.sync_interval = Duration::from_millis(50);
            config.discovery_interval = Duration::from_millis(50);
            config.on_round = Some(Arc::new(move |report| {
                let _ = tx.send(report);
            }));
            let looping = tokio::spawn(replicate(Arc::clone(&m.engine), config));
            let (mut repairs, mut divergent) = (0, 0);
            for _ in 0..24 {
                let report = tokio::time::timeout(Duration::from_secs(20), rx.recv())
                    .await
                    .expect("the loop reports")
                    .expect("the loop keeps reporting");
                repairs += report.repair_rounds;
                divergent = divergent.max(report.divergent_collections);
            }
            looping.abort();
            eprintln!(
                "loop: repair rounds {repairs}, most collections divergent at once {divergent}"
            );
        }
    }
}

fn documents_of(engine: &Engine, db: &str, name: &str) -> i64 {
    let held = engine.get_collection(db, name).unwrap();
    engine.count(&held, kimmy_storage::WalkScope::Request).unwrap() as i64
}

// -- CreateCollection --------------------------------------------------------

async fn a_collection_created_after_m_pulled(
    by_snapshot: bool,
    with_document: bool,
    how: Pull,
) -> (Node, Node) {
    let (a, m, ca) = origin_and_a_member_that_holds_it(|_, _| {}).await;
    let audit = a.engine.create_collection("shop", "audit").unwrap();
    if with_document {
        a.engine.insert(&audit, doc! { "_id": "a" }).unwrap();
    }
    a.engine.insert(&ca, doc! { "_id": 2, "x": 2 }).unwrap();
    let p = p_catches_up_from(&a, by_snapshot).await;
    m_pulls_from(&m, &p, how).await;
    (a, m)
}

/// Red on main for a bare round, which is the skip. The member's own loop
/// heals it (existence half of the divergence check, then a scoped snapshot),
/// which `..._in_the_loop` pins green: a lag, not a permanent gap.
#[tokio::test]
async fn relay_an_empty_collection_created_after_m_pulled() {
    let (_a, m) = a_collection_created_after_m_pulled(true, false, Pull::Rounds).await;
    assert_eq!(documents_of(&m.engine, "shop", "orders"), 2, "m took p's window");
    assert!(
        m.engine.get_collection("shop", "audit").is_ok(),
        "m learned the collection it was relayed past"
    );
}

#[tokio::test]
async fn control_relay_an_empty_collection_without_the_snapshot_hop() {
    let (_a, m) = a_collection_created_after_m_pulled(false, false, Pull::Rounds).await;
    assert!(m.engine.get_collection("shop", "audit").is_ok(), "control");
}

// -- ConfigureVectors (on) ---------------------------------------------------

async fn vectors_configured_after_m_pulled(by_snapshot: bool, how: Pull) -> (Node, Node) {
    let (a, m, ca) = origin_and_a_member_that_holds_it(|_, _| {}).await;
    a.engine.configure_vectors("shop", "orders", vector_config()).unwrap();
    a.engine.insert(&ca, doc! { "_id": 2, "x": 2 }).unwrap();
    let p = p_catches_up_from(&a, by_snapshot).await;
    m_pulls_from(&m, &p, how).await;
    (a, m)
}

#[tokio::test]
async fn relay_a_vector_configuration_turned_on_after_m_pulled() {
    let (_a, m) = vectors_configured_after_m_pulled(true, Pull::Rounds).await;
    assert_eq!(documents_of(&m.engine, "shop", "orders"), 2, "m took p's window");
    let held = m.engine.get_collection("shop", "orders").unwrap();
    assert!(held.vector.is_some(), "and the configuration in it: {:?}", held.vector);
}

#[tokio::test]
async fn control_relay_a_vector_configuration_without_the_snapshot_hop() {
    let (_a, m) = vectors_configured_after_m_pulled(false, Pull::Rounds).await;
    let held = m.engine.get_collection("shop", "orders").unwrap();
    assert!(held.vector.is_some(), "control: {:?}", held.vector);
}

// -- ConfigureVectors (off) --------------------------------------------------

async fn vectors_disabled_after_m_pulled(by_snapshot: bool, how: Pull) -> (Node, Node) {
    let (a, m, ca) = origin_and_a_member_that_holds_it(|engine, _| {
        engine.configure_vectors("shop", "orders", vector_config()).unwrap();
    })
    .await;
    assert!(
        m.engine.get_collection("shop", "orders").unwrap().vector.is_some(),
        "premise: m holds the configuration"
    );
    a.engine.disable_vectors("shop", "orders", false).unwrap();
    a.engine.insert(&ca, doc! { "_id": 2, "x": 2 }).unwrap();
    let p = p_catches_up_from(&a, by_snapshot).await;
    m_pulls_from(&m, &p, how).await;
    (a, m)
}

#[tokio::test]
async fn control_relay_a_vector_configuration_turned_off_without_the_snapshot_hop() {
    let (_a, m) = vectors_disabled_after_m_pulled(false, Pull::Rounds).await;
    let held = m.engine.get_collection("shop", "orders").unwrap();
    assert!(held.vector.is_none(), "control: {:?}", held.vector);
}

// -- DropIndex ---------------------------------------------------------------

async fn index_dropped_after_m_pulled(by_snapshot: bool, how: Pull) -> (Node, Node) {
    let (a, m, ca) = origin_and_a_member_that_holds_it(|engine, _| {
        engine.create_index("shop", "orders", vec![field("x")], true, Some("by_x".into())).unwrap();
    })
    .await;
    assert!(
        m.engine.get_collection("shop", "orders").unwrap().index("by_x").is_some(),
        "premise: m holds the index"
    );
    assert!(a.engine.drop_index("shop", "orders", "by_x").unwrap());
    a.engine.insert(&ca, doc! { "_id": 2, "x": 2 }).unwrap();
    let p = p_catches_up_from(&a, by_snapshot).await;
    m_pulls_from(&m, &p, how).await;
    (a, m)
}

#[tokio::test]
async fn control_relay_an_index_drop_without_the_snapshot_hop() {
    let (_a, m) = index_dropped_after_m_pulled(false, Pull::Rounds).await;
    let held = m.engine.get_collection("shop", "orders").unwrap();
    assert!(held.index("by_x").is_none(), "control: {:?}", held.indexes);
}

// -- DropCollection ----------------------------------------------------------

async fn collection_dropped_after_m_pulled(by_snapshot: bool, how: Pull) -> (Node, Node) {
    let a = node().await;
    let doomed = a.engine.create_collection("shop", "doomed").unwrap();
    a.engine.insert(&doomed, doc! { "_id": 1 }).unwrap();
    let kept = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&kept, doc! { "_id": 1 }).unwrap();
    let m = node().await;
    sync_once(&m.engine, a.addr, SECRET, None).await.unwrap();
    assert!(m.engine.get_collection("shop", "doomed").is_ok(), "premise: m holds it");

    assert!(a.engine.drop_collection("shop", "doomed").unwrap());
    a.engine.insert(&kept, doc! { "_id": 2 }).unwrap();
    let p = p_catches_up_from(&a, by_snapshot).await;
    m_pulls_from(&m, &p, how).await;
    (a, m)
}

#[tokio::test]
async fn relay_a_collection_dropped_after_m_pulled() {
    let (_a, m) = collection_dropped_after_m_pulled(true, Pull::Rounds).await;
    assert_eq!(documents_of(&m.engine, "shop", "orders"), 2, "m took p's window");
    assert!(m.engine.get_collection("shop", "doomed").is_err(), "and the drop it was relayed past");
}

#[tokio::test]
async fn control_relay_a_collection_drop_without_the_snapshot_hop() {
    let (_a, m) = collection_dropped_after_m_pulled(false, Pull::Rounds).await;
    assert!(m.engine.get_collection("shop", "doomed").is_err(), "control");
}

// -- Document delete ---------------------------------------------------------

async fn document_deleted_after_m_pulled(
    by_snapshot: bool,
    p_held_it: bool,
    how: Pull,
) -> (Node, Node) {
    let (a, m, ca) = origin_and_a_member_that_holds_it(|engine, ca| {
        engine.insert(ca, doc! { "_id": 2, "x": 2 }).unwrap();
    })
    .await;
    // `p` that held the document before the delete is ADR-167's case.
    let held_before = node().await;
    if p_held_it {
        sync_once(&held_before.engine, a.addr, SECRET, None).await.unwrap();
    }
    assert!(a.engine.delete(&ca, &DocId::Int64(2)).unwrap());
    a.engine.insert(&ca, doc! { "_id": 3, "x": 3 }).unwrap();
    if by_snapshot {
        age_out_fully(&a.engine);
    }
    let p = if p_held_it { held_before } else { node().await };
    sync_once(&p.engine, a.addr, SECRET, None).await.unwrap();
    m_pulls_from(&m, &p, how).await;
    (a, m)
}

#[tokio::test]
async fn relay_a_delete_through_a_member_that_never_held_the_document() {
    let (_a, m) = document_deleted_after_m_pulled(true, false, Pull::Rounds).await;
    let held = m.engine.get_collection("shop", "orders").unwrap();
    assert!(m.engine.get(&held, &DocId::Int64(3)).unwrap().is_some(), "m took p's window");
    assert!(
        m.engine.get(&held, &DocId::Int64(2)).unwrap().is_none(),
        "and the delete it was relayed past"
    );
}

#[tokio::test]
async fn control_relay_a_delete_without_the_snapshot_hop() {
    let (_a, m) = document_deleted_after_m_pulled(false, false, Pull::Rounds).await;
    let held = m.engine.get_collection("shop", "orders").unwrap();
    assert!(m.engine.get(&held, &DocId::Int64(2)).unwrap().is_none(), "control");
}

#[tokio::test]
async fn lookalike_relay_a_delete_through_a_member_that_held_the_document() {
    // ADR-167: `p` held the document, so its restore builds the Delete entry.
    // Passes on main.
    let (_a, m) = document_deleted_after_m_pulled(true, true, Pull::Rounds).await;
    let held = m.engine.get_collection("shop", "orders").unwrap();
    assert!(m.engine.get(&held, &DocId::Int64(2)).unwrap().is_none());
}

// -- Settling rival index definitions (ADR-132) ------------------------------

async fn rival_definitions_settled_by_the_restore(by_snapshot: bool, how: Pull) -> (Node, Node) {
    let (a, m, ca) = origin_and_a_member_that_holds_it(|_, _| {}).await;
    // `p` holds the collection, and its own `by_x` over y, made before a's
    // over x -- the later stamp wins when p restores a's.
    let p = node().await;
    sync_once(&p.engine, a.addr, SECRET, None).await.unwrap();
    p.engine.create_index("shop", "orders", vec![field("y")], false, Some("by_x".into())).unwrap();
    a.engine.create_index("shop", "orders", vec![field("x")], false, Some("by_x".into())).unwrap();
    a.engine.insert(&ca, doc! { "_id": 2, "x": 2 }).unwrap();
    if by_snapshot {
        age_out_fully(&a.engine);
    }
    sync_once(&p.engine, a.addr, SECRET, None).await.unwrap();
    let winner = a.engine.get_collection("shop", "orders").unwrap().index("by_x").unwrap().clone();
    assert_eq!(
        p.engine.get_collection("shop", "orders").unwrap().index("by_x").unwrap().fields,
        winner.fields,
        "premise: p settled on a's definition"
    );
    m_pulls_from(&m, &p, how).await;
    (a, m)
}

#[tokio::test]
async fn relay_a_definition_settled_by_the_restore() {
    let (a, m) = rival_definitions_settled_by_the_restore(true, Pull::Rounds).await;
    let winner = a.engine.get_collection("shop", "orders").unwrap().index("by_x").unwrap().clone();
    let held = m.engine.get_collection("shop", "orders").unwrap();
    assert_eq!(
        held.index("by_x").map(|i| i.fields.clone()),
        Some(winner.fields),
        "{:?}",
        held.indexes
    );
}

#[tokio::test]
async fn control_relay_a_settled_definition_without_the_snapshot_hop() {
    let (a, m) = rival_definitions_settled_by_the_restore(false, Pull::Rounds).await;
    let winner = a.engine.get_collection("shop", "orders").unwrap().index("by_x").unwrap().clone();
    let held = m.engine.get_collection("shop", "orders").unwrap();
    assert_eq!(held.index("by_x").map(|i| i.fields.clone()), Some(winner.fields), "control");
}

// -- The same, through the member's own replication loop -----------------
// The loop adds discovery, the divergence check (existence and count) and the
// repairs they plan, which a bare round does not.

#[tokio::test]
async fn relay_an_empty_collection_created_after_m_pulled_in_the_loop() {
    let (_a, m) = a_collection_created_after_m_pulled(true, false, Pull::Loop).await;
    assert_eq!(documents_of(&m.engine, "shop", "orders"), 2, "m took p's window");
    assert!(
        m.engine.get_collection("shop", "audit").is_ok(),
        "m learned the collection it was relayed past"
    );
}

#[tokio::test]
async fn lookalike_relay_a_collection_holding_a_document_heals_on_the_unknown_collection_stop_in_the_loop()
 {
    // `m` is beyond `p`'s horizon (`p` took `a`'s state by snapshot, whose
    // restore logs no creation), so `m` takes the whole-database snapshot,
    // which carries `audit`. The loop's existence check would plan the repair
    // anyway, so this test does NOT exercise the unknown-collection stop;
    // `a_second_stop_on_an_unknown_collection_inside_the_cooldown_is_fetched_at_once`
    // (w4d) drives the stop arm itself.
    let (_a, m) = a_collection_created_after_m_pulled(true, true, Pull::Loop).await;
    assert!(
        m.engine.get_collection("shop", "audit").is_ok(),
        "healed by the whole-database snapshot"
    );
}

/// w4d: a SECOND stop on an unknown collection, inside the cooldown a finished fetch leaves, is fetched at once. `w4`, `w4b` and `w4c` test the PLANNER (`PeerStalls`); this drives the stop arm of a real round (transport.rs, the
/// `(None, Some(unknown))` arm), which is the behaviour change: if the arm called `plan_repair` again every planner test would stay green.
///
/// The cooldown is counted in CONTACTS, not time: `repair_due` ages a finished repair's entry by one per contact (and `PeerStalls::tick_opened` re-arms the count), and `sync_once_with` never calls `tick_opened`, so one `PeerStalls`
/// kept across calls holds the cooldown for as long as the test runs; `REPAIR_COOLDOWN_ROUNDS` (60) is never reached. `sync_once` builds a fresh `PeerStalls` each call and so cannot see the plan or the cooldown.
///
/// The stop: `m` is made to lose `audit` with no tombstone (`forget_collection_leaving_rows`, then the rows purged), while its position still covers `audit`'s creation; `a` then writes into `audit`, and the next window names a
/// collection `m` cannot make. The same member loses it and stops a second time after the first fetch (one member, one `PeerStalls`). A stop on a collection WITH a tombstone is history today, so only this state stops.
///
/// Rounds: 1 (m stops at the write), 2 (m's planned fetch makes `audit`), 3 (m, having lost `audit` again, stops inside the cooldown the fetch left), 4 (the fetch that stop planned, at once). RED if the arm refuses to plan while
/// cooling: `m` then holds no `audit` after round 4.
#[tokio::test]
async fn a_second_stop_on_an_unknown_collection_inside_the_cooldown_is_fetched_at_once() {
    let (a, m, _ca) = origin_and_a_member_that_holds_it(|_, _| {}).await;
    // `a` makes `audit` with a document and `m` takes it by entries: `m`'s position covers audit's creation
    let audit = a.engine.create_collection("shop", "audit").unwrap();
    a.engine.insert(&audit, doc! { "_id": "a" }).unwrap();
    sync_once(&m.engine, a.addr, SECRET, None).await.unwrap();
    assert!(m.engine.get_collection("shop", "audit").is_ok(), "premise: m took audit by entries");
    // `m` loses `audit`: its definition, with no tombstone, and its rows
    let lose = || {
        m.engine.forget_collection_leaving_rows("shop", "audit").unwrap();
        m.engine.purge_dropped_collection(audit.id).unwrap();
        assert!(m.engine.get_collection("shop", "audit").is_err(), "premise: m lacks audit");
        assert!(
            m.engine.collection_dropped_at(audit.id).unwrap().is_none(),
            "premise: and holds no tombstone of it, so a write of it is unknown and not history"
        );
        assert_eq!(m.engine.rows_under(audit.id).unwrap(), 0, "premise: and none of its rows");
    };
    let mut stalls = PeerStalls::new();

    // round 1: `m` lacks `audit`; `a` writes into it; the window names a collection `m` cannot make, and the stop plans the fetch
    lose();
    a.engine.insert(&audit, doc! { "_id": "b" }).unwrap();
    let first = sync_once_with(&m.engine, a.addr, SECRET, None, &mut stalls).await.unwrap();
    assert!(first.unknown_collection > 0, "premise (round 1): m stops at audit's write: {first:?}");
    assert!(
        m.engine.get_collection("shop", "audit").is_err(),
        "premise (round 1): the stop made nothing"
    );
    // round 2: the planned fetch runs, `audit` is made, and the repair finishes: the cooldown entry is now held in `stalls`
    sync_once_with(&m.engine, a.addr, SECRET, None, &mut stalls).await.unwrap();
    assert!(
        m.engine.get_collection("shop", "audit").is_ok(),
        "premise (round 2): the first fetch made audit"
    );

    // round 3: `m` loses `audit` again and `a` writes again: the same member stops at the same collection, from the same peer, inside the cooldown
    lose();
    a.engine.insert(&audit, doc! { "_id": "c" }).unwrap();
    let second = sync_once_with(&m.engine, a.addr, SECRET, None, &mut stalls).await.unwrap();
    assert!(
        second.unknown_collection > 0,
        "premise (round 3): m stops at audit's write again: {second:?}"
    );
    assert!(
        m.engine.get_collection("shop", "audit").is_err(),
        "premise (round 3): the stop made nothing"
    );
    // round 4: the fetch the second stop planned runs at once
    sync_once_with(&m.engine, a.addr, SECRET, None, &mut stalls).await.unwrap();
    assert!(
        m.engine.get_collection("shop", "audit").is_ok(),
        "w4d: the second stop, inside the cooldown, was fetched at once: m holds audit after one further round"
    );
}

#[tokio::test]
async fn relay_a_vector_configuration_turned_on_after_m_pulled_in_the_loop() {
    let (_a, m) = vectors_configured_after_m_pulled(true, Pull::Loop).await;
    assert_eq!(documents_of(&m.engine, "shop", "orders"), 2, "m took p's window");
    let held = m.engine.get_collection("shop", "orders").unwrap();
    assert!(held.vector.is_some(), "and the configuration in it: {:?}", held.vector);
}

#[tokio::test]
async fn relay_a_collection_dropped_after_m_pulled_in_the_loop() {
    let (_a, m) = collection_dropped_after_m_pulled(true, Pull::Loop).await;
    assert_eq!(documents_of(&m.engine, "shop", "orders"), 2, "m took p's window");
    assert!(m.engine.get_collection("shop", "doomed").is_err(), "and the drop it was relayed past");
}

#[tokio::test]
async fn relay_a_delete_through_a_member_that_never_held_the_document_in_the_loop() {
    let (_a, m) = document_deleted_after_m_pulled(true, false, Pull::Loop).await;
    let held = m.engine.get_collection("shop", "orders").unwrap();
    assert!(m.engine.get(&held, &DocId::Int64(3)).unwrap().is_some(), "m took p's window");
    assert!(
        m.engine.get(&held, &DocId::Int64(2)).unwrap().is_none(),
        "and the delete it was relayed past"
    );
}

#[tokio::test]
async fn lookalike_relay_a_delete_through_a_member_that_held_the_document_in_the_loop() {
    // ADR-167: `p` held the document, so its restore builds the Delete entry.
    // Passes on main.
    let (_a, m) = document_deleted_after_m_pulled(true, true, Pull::Loop).await;
    let held = m.engine.get_collection("shop", "orders").unwrap();
    assert!(m.engine.get(&held, &DocId::Int64(2)).unwrap().is_none());
}

#[tokio::test]
async fn relay_a_definition_settled_by_the_restore_in_the_loop() {
    let (a, m) = rival_definitions_settled_by_the_restore(true, Pull::Loop).await;
    let winner = a.engine.get_collection("shop", "orders").unwrap().index("by_x").unwrap().clone();
    let held = m.engine.get_collection("shop", "orders").unwrap();
    assert_eq!(
        held.index("by_x").map(|i| i.fields.clone()),
        Some(winner.fields),
        "{:?}",
        held.indexes
    );
}

// ---------------------------------------------------------------------------
// ADR-225: a snapshot carries an index drop, to the member taking it and, through
// a member that took it, to the next.
// ---------------------------------------------------------------------------

/// `m` below `a`'s horizon takes `a`'s whole-database snapshot, three rounds.
async fn m_takes_the_origins_snapshot(a: &Node, m: &Node) {
    age_out_fully(&a.engine);
    for _ in 0..3 {
        sync_once(&m.engine, a.addr, SECRET, None).await.unwrap();
    }
}

#[tokio::test]
async fn relay_an_index_dropped_after_m_pulled() {
    let (_a, m) = index_dropped_after_m_pulled(true, Pull::Rounds).await;
    assert_eq!(documents_of(&m.engine, "shop", "orders"), 2, "m took p's window");
    let held = m.engine.get_collection("shop", "orders").unwrap();
    assert!(held.index("by_x").is_none(), "and the drop in it: {:?}", held.indexes);
}

#[tokio::test]
async fn relay_an_index_dropped_after_m_pulled_in_the_loop() {
    let (_a, m) = index_dropped_after_m_pulled(true, Pull::Loop).await;
    assert_eq!(documents_of(&m.engine, "shop", "orders"), 2, "m took p's window");
    let held = m.engine.get_collection("shop", "orders").unwrap();
    assert!(held.index("by_x").is_none(), "and the drop in it: {:?}", held.indexes);
}

#[tokio::test]
async fn a_snapshot_carries_an_index_drop_to_the_member_taking_it() {
    let (a, m, ca) = origin_and_a_member_that_holds_it(|engine, _| {
        engine.create_index("shop", "orders", vec![field("x")], true, Some("by_x".into())).unwrap();
    })
    .await;
    assert!(a.engine.drop_index("shop", "orders", "by_x").unwrap());
    a.engine.insert(&ca, doc! { "_id": 2, "x": 2 }).unwrap();
    m_takes_the_origins_snapshot(&a, &m).await;

    assert_eq!(documents_of(&m.engine, "shop", "orders"), 2, "m took the snapshot");
    let held = m.engine.get_collection("shop", "orders").unwrap();
    assert!(held.index("by_x").is_none(), "and the drop in it: {:?}", held.indexes);
}

#[tokio::test]
async fn an_index_drop_reaches_a_member_through_two_snapshot_hops() {
    // `a` drops the index; `p` snapshots from `a`; `q` snapshots from `p`; `m`, which
    // holds the index and is behind, talks to `q` ALONE -- with the origin in reach it
    // would be served by entries and the test would pass for the wrong reason. `q`
    // holds a hole (ADR-224) so refuses `m`, `m` takes `q`'s snapshot, and `q`'s page
    // carries the tombstone it recorded from `p`'s, which recorded it from `a`'s.
    let (a, m, ca) = origin_and_a_member_that_holds_it(|engine, _| {
        engine.create_index("shop", "orders", vec![field("x")], true, Some("by_x".into())).unwrap();
    })
    .await;
    assert!(m.engine.get_collection("shop", "orders").unwrap().index("by_x").is_some(), "premise");
    assert!(a.engine.drop_index("shop", "orders", "by_x").unwrap());
    a.engine.insert(&ca, doc! { "_id": 2, "x": 2 }).unwrap();
    age_out_fully(&a.engine);
    let p = node().await;
    sync_once(&p.engine, a.addr, SECRET, None).await.unwrap();
    age_out_fully(&p.engine);
    let q = node().await;
    sync_once(&q.engine, p.addr, SECRET, None).await.unwrap();
    assert!(q.engine.get_collection("shop", "orders").unwrap().index("by_x").is_none());

    sync_once(&m.engine, q.addr, SECRET, None).await.unwrap();

    let held = m.engine.get_collection("shop", "orders").unwrap();
    assert!(held.index("by_x").is_none(), "m took q's snapshot: {:?}", held.indexes);
}

// ---------------------------------------------------------------------------
// ADR-226: a snapshot carries a vector configuration turned off, to the member
// taking it and, through a member that took it, to the next.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn relay_a_vector_configuration_turned_off_after_m_pulled() {
    let (_a, m) = vectors_disabled_after_m_pulled(true, Pull::Rounds).await;
    assert_eq!(documents_of(&m.engine, "shop", "orders"), 2, "m took p's window");
    let held = m.engine.get_collection("shop", "orders").unwrap();
    assert!(held.vector.is_none(), "and the configuration it was relayed past: {:?}", held.vector);
}

#[tokio::test]
async fn relay_a_vector_configuration_turned_off_after_m_pulled_in_the_loop() {
    let (_a, m) = vectors_disabled_after_m_pulled(true, Pull::Loop).await;
    assert_eq!(documents_of(&m.engine, "shop", "orders"), 2, "m took p's window");
    let held = m.engine.get_collection("shop", "orders").unwrap();
    assert!(held.vector.is_none(), "and the configuration it was relayed past: {:?}", held.vector);
}

#[tokio::test]
async fn a_snapshot_carries_a_vector_configuration_turned_off_to_the_member_taking_it() {
    let (a, m, ca) = origin_and_a_member_that_holds_it(|engine, _| {
        engine.configure_vectors("shop", "orders", vector_config()).unwrap();
    })
    .await;
    a.engine.disable_vectors("shop", "orders", false).unwrap();
    a.engine.insert(&ca, doc! { "_id": 2, "x": 2 }).unwrap();
    m_takes_the_origins_snapshot(&a, &m).await;

    assert_eq!(documents_of(&m.engine, "shop", "orders"), 2, "m took the snapshot");
    let held = m.engine.get_collection("shop", "orders").unwrap();
    assert!(held.vector.is_none(), "and the configuration it turned off: {:?}", held.vector);
}

/// A member holding a client-supplied width of 8 that the origin turned off and on again
/// at 16, with the origin's oplog aged out so the member can only take its snapshot. Run
/// in the member's own loop with the catching-up marker, which a snapshot sets when it
/// starts and clears when it completes.
///
/// Before 0.46 the page's width was refused ("cannot change in place") in every round: the
/// snapshot never completed, the marker stayed, and the member refused requests until the
/// origin changed back or its store was wiped.
#[tokio::test]
async fn a_member_whose_snapshot_changes_a_client_supplied_width_completes_it_in_its_loop() {
    use kimmy_cluster::{ReplicationConfig, SeedSource};
    let (a, m, ca) = origin_and_a_member_that_holds_it(|engine, _| {
        engine.configure_vectors("shop", "orders", vector_config()).unwrap();
    })
    .await;
    let shadow = m.engine.get_collection("shop", "orders.__vectors").unwrap();
    m.engine
        .put_vectors(
            &shadow,
            &kimmy_core::DocId::Int64(1),
            &[kimmy_core::VectorRecord {
                source: kimmy_core::DocId::Int64(1),
                chunk: 0,
                source_hlc: kimmy_core::Hlc::new(1, 0),
                source_node: kimmy_core::NodeId::from_bytes([0; 16]),
                source_epoch: kimmy_core::Epoch::ZERO,
                source_lives: Vec::new(),
                marker: false,
                set: kimmy_core::Hlc::new(1, 0),
                source_oldest: None,
                vector: vec![0.5; 8],
                text: "eight".into(),
                config: None,
                text_fp: None,
            }],
        )
        .unwrap();
    assert!(a.engine.disable_vectors("shop", "orders", false).unwrap());
    a.engine
        .configure_vectors(
            "shop",
            "orders",
            kimmy_core::VectorConfig { dim: 16, ..vector_config() },
        )
        .unwrap();
    a.engine.insert(&ca, doc! { "_id": 2, "x": 2 }).unwrap();
    age_out_fully(&a.engine);

    let marker_dir = tempfile::tempdir().unwrap();
    let catch_up = marker_in(&marker_dir);
    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(vec![a.addr])], SECRET.into(), m.addr);
    config.sync_interval = Duration::from_millis(300);
    config.discovery_interval = Duration::from_millis(100);
    config.catch_up = Some(Arc::clone(&catch_up));
    let looping = tokio::spawn(kimmy_cluster::replicate(Arc::clone(&m.engine), config));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut width = None;
    while tokio::time::Instant::now() < deadline {
        width = m.engine.get_collection("shop", "orders").unwrap().vector.map(|v| v.dim);
        if width == Some(16) && catch_up.reason().is_none() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    looping.abort();

    assert_eq!(width, Some(16), "the page's width");
    assert_eq!(catch_up.reason(), None, "the snapshot completed and the marker cleared");
    assert_eq!(documents_of(&m.engine, "shop", "orders"), 2, "m took the snapshot");
    let shadow = m.engine.get_collection("shop", "orders.__vectors").unwrap();
    let kept = m.engine.get_vectors(&shadow, &kimmy_core::DocId::Int64(1)).unwrap();
    assert_eq!(kept.len(), 1, "the width-8 record is kept");
    assert_eq!(kept[0].vector.len(), 8);
}

#[tokio::test]
async fn a_vector_configuration_turned_off_reaches_a_member_through_two_snapshot_hops() {
    // `a` turns the configuration off; `p` snapshots from `a`; `q` snapshots from `p`;
    // `m`, which holds the configuration and is behind, talks to `q` ALONE (with the
    // origin in reach it would be served by entries and the test would pass for the
    // wrong reason). `q` holds a hole (ADR-224), refuses `m`, and `q`'s page carries
    // the off with the stamp it took from `p`'s, which took it from `a`'s.
    let (a, m, ca) = origin_and_a_member_that_holds_it(|engine, _| {
        engine.configure_vectors("shop", "orders", vector_config()).unwrap();
    })
    .await;
    assert!(m.engine.get_collection("shop", "orders").unwrap().vector.is_some(), "premise");
    a.engine.disable_vectors("shop", "orders", false).unwrap();
    a.engine.insert(&ca, doc! { "_id": 2, "x": 2 }).unwrap();
    age_out_fully(&a.engine);
    let p = node().await;
    sync_once(&p.engine, a.addr, SECRET, None).await.unwrap();
    age_out_fully(&p.engine);
    let q = node().await;
    sync_once(&q.engine, p.addr, SECRET, None).await.unwrap();
    assert!(q.engine.get_collection("shop", "orders").unwrap().vector.is_none());

    sync_once(&m.engine, q.addr, SECRET, None).await.unwrap();

    let held = m.engine.get_collection("shop", "orders").unwrap();
    assert!(held.vector.is_none(), "m took q's snapshot: {:?}", held.vector);
    assert_eq!(
        held.vector_changed,
        a.engine.get_collection("shop", "orders").unwrap().vector_changed,
        "at the origin's stamp"
    );
}

// ---------------------------------------------------------------------------
// ADR-224: a member refused for a hole asks the others first, snapshots only
// when none can serve it, and is bounded in how long it waits to.
// ---------------------------------------------------------------------------

/// Run `m`'s replication loop against `seeds` (with `fanout`) until `done` holds of
/// `m`, or `within` passes. Returns whether it held.
async fn m_replicates_until(
    m: &Node,
    seeds: Vec<std::net::SocketAddr>,
    fanout: usize,
    within: Duration,
    done: impl Fn(&Engine) -> bool,
) -> bool {
    m_replicates_every(m, seeds, fanout, Duration::from_millis(300), within, done).await
}

/// [`m_replicates_until`], with a tick every `interval`.
async fn m_replicates_every(
    m: &Node,
    seeds: Vec<std::net::SocketAddr>,
    fanout: usize,
    interval: Duration,
    within: Duration,
    done: impl Fn(&Engine) -> bool,
) -> bool {
    m_replicates_counting_ticks(m, seeds, fanout, interval, within, done).await.0
}

/// [`m_replicates_every`], also saying how many ticks had been reported when `done` held.
async fn m_replicates_counting_ticks(
    m: &Node,
    seeds: Vec<std::net::SocketAddr>,
    fanout: usize,
    interval: Duration,
    within: Duration,
    done: impl Fn(&Engine) -> bool,
) -> (bool, usize) {
    use kimmy_cluster::{ReplicationConfig, SeedSource, replicate};
    let ticks = Arc::new(AtomicUsize::new(0));
    let mut config = ReplicationConfig::new(vec![SeedSource::Static(seeds)], SECRET.into(), m.addr);
    config.sync_interval = interval;
    config.discovery_interval = Duration::from_millis(100);
    config.fanout = fanout;
    config.on_round = Some(Arc::new({
        let ticks = Arc::clone(&ticks);
        move |report| {
            // A tick that found nobody is an early retry's, not a sync tick of this
            // member's cluster.
            if report.peers_known > 0 {
                ticks.fetch_add(1, Ordering::SeqCst);
            }
        }
    }));
    let looping = tokio::spawn(replicate(Arc::clone(&m.engine), config));
    let deadline = tokio::time::Instant::now() + within;
    let mut held = false;
    while tokio::time::Instant::now() < deadline {
        if done(&m.engine) {
            held = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    looping.abort();
    (held, ticks.load(Ordering::SeqCst))
}

/// `a`, an origin whose oldest entry retention has collected and whose newer ones
/// it still holds; `m`, which holds that oldest entry's document; and `p`, which
/// joined afresh and so took a snapshot from `a`, and holds a hole.
///
/// So `a` can serve `m` by entries (`m` is not below `a`'s horizon) and `p` cannot
/// (`p` is below `a`'s horizon, and so is below its own hole to anyone who asks it
/// from `m`'s position). `p`'s address is below `a`'s, so a one-contact tick that
/// selects in address order asks `p` first.
async fn an_origin_that_can_serve_m_and_a_member_with_a_hole() -> (Node, Node, Node) {
    // Two fresh nodes until `p`'s address is the lower, so that a tick selecting in
    // address order asks `p` first (ports rise on some systems and are random on
    // others; a node is only a bound port and an empty store).
    let (p, a) = loop {
        let p = node().await;
        let a = node().await;
        if p.addr < a.addr {
            break (p, a);
        }
    };
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": 1 }).unwrap();
    let m = node().await;
    sync_once(&m.engine, a.addr, SECRET, None).await.unwrap();
    let first = m.engine.version_vector().unwrap().get(a.engine.origin());

    tokio::time::sleep(Duration::from_millis(30)).await;
    a.engine.insert(&ca, doc! { "_id": 2 }).unwrap();
    a.engine.insert(&ca, doc! { "_id": 3 }).unwrap();
    // Retention takes the first write and nothing newer: `m` holds it, `a` can still
    // serve everything `m` lacks, and a member holding nothing cannot be served.
    a.engine
        .collect_garbage_at(first.wall_ms + 1, kimmy_storage::RetentionPolicy::new(0, u64::MAX))
        .unwrap();

    sync_once(&p.engine, a.addr, SECRET, None).await.unwrap();
    assert!(
        !p.engine.state_held().unwrap().is_empty(),
        "premise: p took a snapshot, so it holds a hole"
    );
    a.engine.insert(&ca, doc! { "_id": 4 }).unwrap();
    assert!(
        a.engine.can_serve_peer_holding(&m.engine.version_vector().unwrap()).unwrap(),
        "premise: a can serve m by entries"
    );
    assert!(
        !p.engine.can_serve_peer_holding(&m.engine.version_vector().unwrap()).unwrap(),
        "premise: p cannot, for its hole and not for retention"
    );
    (a, m, p)
}

#[tokio::test]
async fn a_member_refused_for_a_hole_is_served_by_the_origin_and_takes_no_snapshot() {
    // The rolling-restart shape: a member comes back below another's hole while the
    // origin can serve it. With one contact a tick, `p` is asked first. Before the
    // set-aside that is a whole-database snapshot from `p`; now `a` serves `m`, `p`
    // is asked again, serves it nothing it lacks, and no snapshot is taken.
    let (a, m, p) = an_origin_that_can_serve_m_and_a_member_with_a_hole().await;
    let caught_up = m_replicates_until(&m, vec![p.addr, a.addr], 1, Duration::from_secs(20), |m| {
        m.get_collection("shop", "orders")
            .and_then(|c| m.count(&c, kimmy_storage::WalkScope::Request))
            .is_ok_and(|n| n == 4)
    })
    .await;
    assert!(caught_up, "m caught up");
    assert!(
        m.engine.state_held().unwrap().is_empty(),
        "by entries from the origin: m took no whole-database snapshot, which would have \
         left it a hole of its own"
    );
    assert!(
        p.engine.state_held_refusals() >= 1,
        "and p was asked first and refused it for its hole: the case the set-aside is for"
    );
}

#[tokio::test]
async fn a_round_that_sets_a_refusal_aside_does_nothing_but_say_so() {
    // The round with no tick of its own (a bare `sync_once` has deferral shut) takes the
    // snapshot at once. With deferral open it answers that it set the peer aside, and
    // that is all it did: no snapshot, no divergence check, the peer not reached.
    let (_a, m, p) = an_origin_that_can_serve_m_and_a_member_with_a_hole().await;
    let mut stalls = kimmy_cluster::transport::PeerStalls::new();
    stalls.begin_tick(1);
    stalls.allow_horizon_deferral(true);
    let outcome =
        kimmy_cluster::transport::sync_once_with(&m.engine, p.addr, SECRET, None, &mut stalls)
            .await
            .unwrap();
    assert!(outcome.horizon_deferred, "{outcome:?}");
    assert!(!outcome.exhausted && outcome.divergent.is_none() && !outcome.repairing, "{outcome:?}");
    assert!(m.engine.state_held().unwrap().is_empty(), "no snapshot yet");
    assert!(
        stalls.take_reached_after(&Ok::<(), ()>(())).is_empty(),
        "the peer is not a contact reached for the catching-up marker"
    );

    // Asked again in the same tick, it is a snapshot at once: a second refusal.
    let again =
        kimmy_cluster::transport::sync_once_with(&m.engine, p.addr, SECRET, None, &mut stalls)
            .await
            .unwrap();
    assert!(!again.horizon_deferred);
    assert!(!m.engine.state_held().unwrap().is_empty(), "the snapshot was taken");
}

#[tokio::test]
async fn a_peer_set_aside_in_an_earlier_tick_is_snapshotted_at_its_next_refusal() {
    let (_a, m, p) = an_origin_that_can_serve_m_and_a_member_with_a_hole().await;
    let mut stalls = kimmy_cluster::transport::PeerStalls::new();
    stalls.begin_tick(1);
    stalls.allow_horizon_deferral(true);
    let first =
        kimmy_cluster::transport::sync_once_with(&m.engine, p.addr, SECRET, None, &mut stalls)
            .await
            .unwrap();
    assert!(first.horizon_deferred);

    // The next tick: deferral is open again (other contacts exist) and the peer is
    // still refusing. The bound is one tick: it is not set aside twice.
    stalls.begin_tick(2);
    stalls.allow_horizon_deferral(true);
    let second =
        kimmy_cluster::transport::sync_once_with(&m.engine, p.addr, SECRET, None, &mut stalls)
            .await
            .unwrap();
    assert!(!second.horizon_deferred);
    assert!(!m.engine.state_held().unwrap().is_empty(), "snapshotted unconditionally");
}

/// [`an_origin_that_can_serve_m_and_a_member_with_a_hole`] and one more listener, made by
/// `make`, whose address is above `p`'s, so that a tick selecting in address order asks `p`
/// first and the other after it.
///
/// `p` is held fixed while `make` is tried a bounded number of times: ports rise on some
/// systems and wrap at the top of the range, so a `p` near the top has nothing above it
/// but a wrap away, and retrying only the other side would climb through thousands of
/// listeners. When none of the tries lands above `p`, the whole fixture is built again, so
/// `p` is fresh too. The builds are counted as rounds: past the bound, a premise failure.
async fn a_hole_fixture_and_a_listener_above_its_member_with_a_hole<T, Fut>(
    make: impl Fn() -> Fut,
    address_of: impl Fn(&T) -> std::net::SocketAddr,
) -> ((Node, Node, Node), T)
where
    Fut: std::future::Future<Output = T>,
{
    const TRIES: usize = 8;
    let mut built = 0;
    loop {
        let fixture = an_origin_that_can_serve_m_and_a_member_with_a_hole().await;
        kimmy_storage::test_pull::rounds(
            &mut built,
            8,
            ("the fixture built, its member with a hole at", fixture.2.addr),
        );
        for _ in 0..TRIES {
            let above = make().await;
            if address_of(&above) > fixture.2.addr {
                return (fixture, above);
            }
        }
    }
}

#[tokio::test]
async fn a_member_past_every_peers_horizon_still_snapshots() {
    // Nothing can serve `m` by entries: it holds nothing, `a` has collected, and `p`
    // holds a hole. Set aside once, then the snapshot -- in the same tick.
    let (a, _m, p) = an_origin_that_can_serve_m_and_a_member_with_a_hole().await;
    age_out_fully(&a.engine);
    let fresh = node().await;
    let caught_up =
        m_replicates_until(&fresh, vec![p.addr, a.addr], 1, Duration::from_secs(20), |m| {
            !m.state_held().unwrap().is_empty()
        })
        .await;
    assert!(caught_up, "a member nobody can serve by entries takes the snapshot");
    let c = fresh.engine.get_collection("shop", "orders").unwrap();
    assert_eq!(fresh.engine.count(&c, kimmy_storage::WalkScope::Request).unwrap(), 4);
}

#[tokio::test]
async fn a_refusing_peer_is_asked_again_after_the_other_contacts_in_the_same_tick() {
    // `x` is as far along as `m` and can serve it nothing, so asking it first does not
    // help; `p` is asked again once `x` has had its turn, still refuses, and the
    // snapshot is taken in that tick. The interval is a minute, so a second tick is
    // not what does it: a set-aside that waited for the next tick would still be waiting.
    let ((_a, m, p), x) =
        a_hole_fixture_and_a_listener_above_its_member_with_a_hole(node, |x| x.addr).await;
    sync_once(&x.engine, m.addr, SECRET, None).await.unwrap();
    let caught_up = m_replicates_every(
        &m,
        vec![p.addr, x.addr],
        1,
        Duration::from_secs(60),
        Duration::from_secs(10),
        |m| !m.state_held().unwrap().is_empty(),
    )
    .await;
    assert!(caught_up, "snapshotted within the first tick, after x had its turn");
    // The premise: `p` was asked first, set aside, and asked again after `x`. Asked last,
    // with nobody left to wait for, it would have been snapshotted on its first refusal.
    assert_eq!(p.engine.state_held_refusals(), 2, "p was refused, set aside, then asked again");
}

#[tokio::test]
async fn a_repair_snapshot_is_never_set_aside() {
    // A repair asked for the snapshot of one collection: that is what it is for.
    let (_a, m, p) = an_origin_that_can_serve_m_and_a_member_with_a_hole().await;
    let id = m.engine.get_collection("shop", "orders").unwrap().id;
    let mut stalls = kimmy_cluster::transport::PeerStalls::new();
    stalls.begin_tick(1);
    stalls.allow_horizon_deferral(true);
    assert!(stalls.plan_repair(p.engine.node_id(), id, kimmy_cluster::transport::Repair::Snapshot));

    let outcome =
        kimmy_cluster::transport::sync_once_with(&m.engine, p.addr, SECRET, None, &mut stalls)
            .await
            .unwrap();

    assert!(!outcome.horizon_deferred, "{outcome:?}");
    assert_eq!(documents_of(&m.engine, "shop", "orders"), 3, "the collection came from p");
    assert!(m.engine.state_held().unwrap().is_empty(), "a scoped snapshot grants nothing");
}

#[tokio::test]
async fn a_new_refusal_after_a_settled_one_is_set_aside_again() {
    // The first episode: refused, set aside, then answered by a window. The second,
    // later: `p` snapshots again and `m` falls behind its new hole. Whatever was
    // remembered of the first must not make the second a snapshot at once.
    let (a, m, p) = an_origin_that_can_serve_m_and_a_member_with_a_hole().await;
    let mut stalls = kimmy_cluster::transport::PeerStalls::new();
    stalls.begin_tick(1);
    stalls.allow_horizon_deferral(true);
    let first =
        kimmy_cluster::transport::sync_once_with(&m.engine, p.addr, SECRET, None, &mut stalls)
            .await
            .unwrap();
    assert!(first.horizon_deferred);
    // The origin serves `m`, and `p` is answered with a window (nothing to give).
    sync_once(&m.engine, a.addr, SECRET, None).await.unwrap();
    stalls.begin_tick(2);
    let settled =
        kimmy_cluster::transport::sync_once_with(&m.engine, p.addr, SECRET, None, &mut stalls)
            .await
            .unwrap();
    assert!(!settled.horizon_deferred && m.engine.state_held().unwrap().is_empty());

    // `a` writes, ages out, and `p` takes another snapshot: a new hole over writes `m`
    // lacks. Then `a` writes once more so that `p`'s window is not empty.
    let ca = a.engine.get_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": 5 }).unwrap();
    age_out_fully(&a.engine);
    sync_once(&p.engine, a.addr, SECRET, None).await.unwrap();
    a.engine.insert(&ca, doc! { "_id": 6 }).unwrap();
    sync_once(&p.engine, a.addr, SECRET, None).await.unwrap();

    // Still tick 2: a deferral from tick 1 that nothing settled would still be owed its
    // second ask here, and this refusal would be a snapshot at once.
    stalls.allow_horizon_deferral(true);
    let second =
        kimmy_cluster::transport::sync_once_with(&m.engine, p.addr, SECRET, None, &mut stalls)
            .await
            .unwrap();
    assert!(second.horizon_deferred, "a new episode is set aside again: {second:?}");
    assert!(m.engine.state_held().unwrap().is_empty());
}

#[tokio::test]
async fn a_member_with_one_peer_snapshots_at_once() {
    // Nobody to ask first: the set-aside would only delay it. The peer is asked once,
    // and the answer is the snapshot; a set-aside with nobody to wait for would ask it
    // twice (refused, set aside, asked again).
    let (_a, _m, p) = an_origin_that_can_serve_m_and_a_member_with_a_hole().await;
    let fresh = node().await;
    let caught_up = m_replicates_until(&fresh, vec![p.addr], 1, Duration::from_secs(20), |m| {
        !m.state_held().unwrap().is_empty()
    })
    .await;
    assert!(caught_up);
    assert_eq!(
        p.engine.state_held_refusals(),
        1,
        "asked once, refused once, and then the snapshot"
    );
}

#[tokio::test]
async fn a_peer_set_aside_is_snapshotted_within_two_ticks_whatever_the_others_do() {
    // The other contact answers the TCP connect and nothing after it, so every tick
    // spends its whole budget on it before the set-aside peer can be asked again.
    // The bound: the peer is carried to the next tick, where its second refusal is a
    // snapshot. Within two ticks of the first refusal, counted in ticks and not in
    // seconds: not "when the other recovers".
    let ((_a, _m, p), silent) = a_hole_fixture_and_a_listener_above_its_member_with_a_hole(
        || async { std::net::TcpListener::bind("127.0.0.1:0").unwrap() },
        |silent| silent.local_addr().unwrap(),
    )
    .await;
    let silent_at = silent.local_addr().unwrap();
    let fresh = node().await;
    let (caught_up, ticks) = m_replicates_counting_ticks(
        &fresh,
        vec![p.addr, silent_at],
        2,
        Duration::from_millis(300),
        Duration::from_secs(60),
        |m| !m.state_held().unwrap().is_empty(),
    )
    .await;
    assert!(caught_up, "the snapshot happened though the other contact never answered");
    // The first tick spent its budget on the silent contact; the second asked the
    // carried peer first, and the snapshot was taken in it. Counted in ticks reported
    // when it was seen, the second included if it had already reported.
    assert!(ticks <= 2, "the snapshot came within two ticks: {ticks} reported");
    drop(silent);
}

#[tokio::test]
async fn a_peer_set_aside_when_the_tick_runs_out_is_contacted_first_in_the_next() {
    // The other contact is slow but answers, so it is not backed off, and with one
    // contact a tick the rotation would go to it again. The carried peer takes the
    // slot instead: the other contact is dialled once before the snapshot, not twice.
    let x = node().await;
    let dialled = Arc::new(AtomicUsize::new(0));
    let ((_a, _m, p), relay) = a_hole_fixture_and_a_listener_above_its_member_with_a_hole(
        || async { TcpListener::bind("127.0.0.1:0").await.unwrap() },
        |listener| listener.local_addr().unwrap(),
    )
    .await;
    let relay_at = relay.local_addr().unwrap();
    let target = x.addr;
    tokio::spawn({
        let dialled = Arc::clone(&dialled);
        async move {
            while let Ok((mut client, _)) = relay.accept().await {
                dialled.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(700)).await;
                    let Ok(mut server) = TcpStream::connect(target).await else { return };
                    let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
                });
            }
        }
    });
    let fresh = node().await;
    let caught_up =
        m_replicates_until(&fresh, vec![p.addr, relay_at], 1, Duration::from_secs(30), |m| {
            !m.state_held().unwrap().is_empty()
        })
        .await;
    assert!(caught_up);
    assert_eq!(
        dialled.load(Ordering::SeqCst),
        1,
        "the slow contact had its one turn, and the carried peer had the next tick"
    );
}

#[tokio::test]
async fn a_replay_a_member_cannot_serve_for_a_hole_is_counted_as_the_holes() {
    // A restored member's listener asks the contact that dialled it for the replay of
    // its own origin. The contact holds that origin only as a snapshot's state, so it
    // cannot serve it: it answers a horizon, and it says (and counts) it was a hole.
    let scenario = lost_tail(2, 3, true).await;
    let hole = a_peer_with_a_hole_at_the_restored_members_origin(&scenario).await;
    let marker_dir = tempfile::tempdir().unwrap();
    let catch_up = marker_in(&marker_dir);
    catch_up.arm_replay(scenario.restored.engine.own_position_at_open(), None).unwrap();
    let members = kimmy_cluster::Members::default();
    members.set_catch_up(Arc::clone(&catch_up));
    scenario.restored.serving.abort();
    let (addr, _serving) = listen_with_members(&scenario.restored.engine, SECRET, members).await;
    let before = hole.engine.state_held_refusals();

    // The hole-holder dials the restored member, which asks it for the replay.
    sync_once(&hole.engine, addr, SECRET, None).await.unwrap();

    assert!(
        hole.engine.state_held_refusals() > before,
        "the replay it could not serve was counted: {} -> {}",
        before,
        hole.engine.state_held_refusals()
    );
    assert!(!catch_up.replay_answered(hole.engine.node_id()), "and it did not answer the replay");
}

#[tokio::test]
async fn a_confirmation_push_refused_for_a_hole_is_counted_as_the_holes() {
    // A member with a hole confirms a schema change it made on a member that is behind
    // the hole: the push cannot serve it a window across the hole, leaves it to
    // anti-entropy, and says (and counts) why.
    let (_a, m, p) = an_origin_that_can_serve_m_and_a_member_with_a_hole().await;
    let index = p
        .engine
        .create_index("shop", "orders", vec![field("x")], false, Some("by_x".into()))
        .unwrap();
    let entry = p.engine.oplog_entry(&index.created.unwrap()).unwrap().unwrap();
    let before = p.engine.state_held_refusals();

    let (_resolution, windows) = confirm(&p, &m, &entry).await;

    assert!(windows.is_empty(), "nothing was pushed across the hole");
    assert!(
        p.engine.state_held_refusals() > before,
        "and the push said it was the hole: {} -> {}",
        before,
        p.engine.state_held_refusals()
    );
}

#[tokio::test]
async fn a_deferral_nobody_settled_expires() {
    // The first refusal is set aside. The contact then failed (nothing settled it), and
    // ticks went by. A refusal several ticks later is a new episode and is set aside
    // again; the stale entry must not turn it into a snapshot at once.
    let (_a, m, p) = an_origin_that_can_serve_m_and_a_member_with_a_hole().await;
    let mut stalls = kimmy_cluster::transport::PeerStalls::new();
    stalls.begin_tick(1);
    stalls.allow_horizon_deferral(true);
    let first =
        kimmy_cluster::transport::sync_once_with(&m.engine, p.addr, SECRET, None, &mut stalls)
            .await
            .unwrap();
    assert!(first.horizon_deferred);

    stalls.begin_tick(5);
    stalls.allow_horizon_deferral(true);
    let later =
        kimmy_cluster::transport::sync_once_with(&m.engine, p.addr, SECRET, None, &mut stalls)
            .await
            .unwrap();
    assert!(later.horizon_deferred, "a stale entry is not an owed second ask: {later:?}");
    assert!(m.engine.state_held().unwrap().is_empty());
}

#[tokio::test]
async fn a_window_answer_settles_a_deferral_and_the_next_refusal_is_set_aside() {
    // Settled by a WINDOW (not by the member being level, which another branch
    // settles): `p` serves `m` entries after the refusal, and a refusal again in the
    // same tick is a new episode.
    let (a, m, p) = an_origin_that_can_serve_m_and_a_member_with_a_hole().await;
    let ca = a.engine.get_collection("shop", "orders").unwrap();
    let mut stalls = kimmy_cluster::transport::PeerStalls::new();
    stalls.begin_tick(1);
    stalls.allow_horizon_deferral(true);
    let first =
        kimmy_cluster::transport::sync_once_with(&m.engine, p.addr, SECRET, None, &mut stalls)
            .await
            .unwrap();
    assert!(first.horizon_deferred, "premise");

    // The origin serves `m` up to what `p` took in its snapshot, and then writes one
    // more document that `p` pulls (by entries, in position) and `m` has not.
    sync_once(&m.engine, a.addr, SECRET, None).await.unwrap();
    a.engine.insert(&ca, doc! { "_id": 9 }).unwrap();
    sync_once(&p.engine, a.addr, SECRET, None).await.unwrap();
    stalls.begin_tick(2);
    let window =
        kimmy_cluster::transport::sync_once_with(&m.engine, p.addr, SECRET, None, &mut stalls)
            .await
            .unwrap();
    assert!(!window.horizon_deferred && window.applied >= 1, "a window with the new document");

    // `p` falls behind `a`'s horizon again (two writes, the older collected), takes
    // another snapshot -- a new hole over writes `m` lacks -- and refuses again.
    a.engine.insert(&ca, doc! { "_id": 10 }).unwrap();
    a.engine.insert(&ca, doc! { "_id": 11 }).unwrap();
    age_out_fully(&a.engine);
    let holes_before = p.engine.state_held().unwrap();
    sync_once(&p.engine, a.addr, SECRET, None).await.unwrap();
    assert_ne!(p.engine.state_held().unwrap(), holes_before, "premise: p's hole moved up");
    a.engine.insert(&ca, doc! { "_id": 12 }).unwrap();
    sync_once(&p.engine, a.addr, SECRET, None).await.unwrap();
    stalls.allow_horizon_deferral(true);
    let second =
        kimmy_cluster::transport::sync_once_with(&m.engine, p.addr, SECRET, None, &mut stalls)
            .await
            .unwrap();
    assert!(second.horizon_deferred, "a new episode after a window answer: {second:?}");
    assert!(m.engine.state_held().unwrap().is_empty());
}

#[tokio::test]
async fn a_snapshot_already_resuming_is_not_set_aside() {
    // `m` has applied the first page of `p`'s snapshot and holds the cursor for the
    // rest. `p` refuses its pull again (it is still behind `p`'s hole); setting that
    // aside would stall a transfer part-way through. It goes on.
    let a = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    let docs = (kimmy_storage::SNAPSHOT_PAGE + 100) as i64;
    a.engine.insert_many(&ca, (0..docs).map(|i| doc! { "_id": i }).collect()).unwrap();
    age_out_fully(&a.engine);
    let p = node().await;
    sync_once(&p.engine, a.addr, SECRET, None).await.unwrap();
    assert!(!p.engine.state_held().unwrap().is_empty(), "premise: p holds a hole");

    let m = node().await;
    let mut progress = kimmy_storage::SnapshotProgress::whole_database();
    let first = p.engine.snapshot_page(None, None).unwrap();
    assert!(first.next.is_some(), "premise: more than one page");
    m.engine.apply_snapshot_page(p.engine.node_id(), &mut progress, &first).unwrap();
    assert!(progress.pages() > 0 && !progress.is_complete(), "premise: part-way");
    let mut stalls = kimmy_cluster::transport::PeerStalls::new();
    stalls.resume_snapshots(vec![(p.engine.node_id(), progress)]);
    stalls.begin_tick(1);
    stalls.allow_horizon_deferral(true);

    let outcome =
        kimmy_cluster::transport::sync_once_with(&m.engine, p.addr, SECRET, None, &mut stalls)
            .await
            .unwrap();

    assert!(!outcome.horizon_deferred, "a transfer under way is not set aside: {outcome:?}");
    assert_eq!(documents_of(&m.engine, "shop", "orders"), docs, "and it went on to the end");
}

#[tokio::test]
async fn a_hole_is_refused_through_two_snapshot_hops() {
    // `a` drops the collection; `p` snapshots from `a`; `q` snapshots from `p`; `m`,
    // which holds the collection and is behind, talks to `q` alone. `q`'s hole
    // includes `p`'s, so it is refused, takes `q`'s snapshot, and loses the collection.
    let a = node().await;
    let doomed = a.engine.create_collection("shop", "doomed").unwrap();
    a.engine.insert(&doomed, doc! { "_id": 1 }).unwrap();
    let kept = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&kept, doc! { "_id": 1 }).unwrap();
    let m = node().await;
    sync_once(&m.engine, a.addr, SECRET, None).await.unwrap();
    assert!(m.engine.get_collection("shop", "doomed").is_ok(), "premise");

    assert!(a.engine.drop_collection("shop", "doomed").unwrap());
    a.engine.insert(&kept, doc! { "_id": 2 }).unwrap();
    age_out_fully(&a.engine);
    let p = node().await;
    sync_once(&p.engine, a.addr, SECRET, None).await.unwrap();
    age_out_fully(&p.engine);
    let q = node().await;
    sync_once(&q.engine, p.addr, SECRET, None).await.unwrap();
    assert!(!q.engine.state_held().unwrap().is_empty(), "premise: q holds a hole");

    sync_once(&m.engine, q.addr, SECRET, None).await.unwrap();
    assert!(m.engine.get_collection("shop", "doomed").is_err(), "m took q's snapshot");
}

// -----------------------------------------------------------------------
// A large collection drop does not stop a member's replication (ADR-189)

/// Poll `done` every 10 ms for up to ten seconds; one that never holds fails
/// the test rather than hanging it.
async fn within_ten_seconds(what: &str, done: impl Fn() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(std::time::Instant::now() < deadline, "{what} did not happen within ten seconds");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A member applying a peer's drop of a collection larger than a chunk goes
/// on pulling the peer's other databases while the rows are removed. The
/// member's purge is held at its gate for the whole round, so the round can
/// only return if applying the drop does not wait for the purge. Before
/// ADR-189 the apply ran the purge, the round blocked at the gate, and every
/// database waited with it.
///
/// The round runs on a thread of its own, joined with a timeout: an apply
/// that never yields cannot be timed out from inside, so a regression fails
/// here at ten seconds rather than hanging the suite.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_members_pulls_of_another_database_go_on_while_a_large_replicated_drop_is_purged() {
    let a = node().await;
    let b = node().await;
    let big = a.engine.create_collection("big", "c").unwrap();
    let rows = kimmy_storage::engine::DROP_PURGE_CHUNK * 2 + 7;
    a.engine.insert_many(&big, (0..rows).map(|i| doc! { "_id": i as i64 }).collect()).unwrap();
    let other = a.engine.create_collection("other", "c").unwrap();
    a.engine.insert(&other, doc! { "_id": "before" }).unwrap();
    // A round carries a capped window, so B catches up over several.
    for _ in 0..100 {
        if sync_once(&b.engine, a.addr, SECRET, None).await.unwrap().exhausted {
            break;
        }
    }
    assert!(b.engine.rows_under(big.id).unwrap() >= rows, "B holds the big collection");

    b.engine.close_purge_gate();
    assert!(a.engine.drop_collection("big", "c").unwrap());
    a.engine.insert(&other, doc! { "_id": "after" }).unwrap();

    let (answered, answer) = std::sync::mpsc::channel();
    let (engine, peer) = (Arc::clone(&b.engine), a.addr);
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let _ = answered.send(runtime.block_on(sync_once(&engine, peer, SECRET, None)));
    });
    let round = answer
        .recv_timeout(Duration::from_secs(10))
        .expect("the round returned while B's purge was held");
    round.expect("the round succeeds");

    let other_here = b.engine.get_collection("other", "c").unwrap();
    assert!(
        b.engine.get(&other_here, &DocId::String("after".into())).unwrap().is_some(),
        "the other database's write arrived in the same round"
    );
    assert!(b.engine.get_collection("big", "c").is_err(), "the drop applied");
    assert!(b.engine.rows_under(big.id).unwrap() > 0, "and its rows wait for the purger");

    b.engine.open_purge_gate();
    let purger = tokio::spawn(Arc::clone(&b.engine).run_drop_purger());
    within_ten_seconds("B's purge", || b.engine.rows_under(big.id).unwrap() == 0).await;
    purger.abort();
}

/// A pushed creation of a name whose earlier collection the receiver is
/// still purging is not applied, and the receiver says so in its reply
/// (`Pushed::purge_pending`, ADR-189), so the pusher reports the member as
/// pending rather than as refusing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_push_stops_at_a_creation_waiting_for_the_receivers_purge_and_says_so() {
    let a = node().await;
    let b = node().await;
    let first = a.engine.create_collection("shop", "orders").unwrap();
    for i in 0..5i64 {
        a.engine.insert(&first, doc! { "_id": i }).unwrap();
    }
    assert!(a.engine.drop_collection("shop", "orders").unwrap());
    // B takes the first life and its drop; with no purger running on B, the
    // rows stay owed.
    sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    assert!(b.engine.get_collection("shop", "orders").is_err());
    assert!(b.engine.rows_under(first.id).unwrap() > 0, "B still owes the first life's rows");

    a.engine.finish_purges_now().unwrap();
    // A change before the stop, in the same window as the recreation: what
    // the member's answer must place the stop against, by stamp.
    a.engine.create_collection("shop", "before").unwrap();
    a.engine.create_collection("shop", "orders").unwrap();
    let mut entries = a
        .engine
        .entries_for_peer(Hlc::ZERO, 1_024, kimmy_storage::WalkScope::Background)
        .unwrap()
        .entries;
    let entry = entries.pop().expect("the recreation's entry");
    let before = entries.pop().expect("the change before it");
    assert_eq!(entry.kind, kimmy_core::OpKind::CreateCollection);
    assert_eq!(before.kind, kimmy_core::OpKind::CreateCollection);

    // Both queued on one confirmer before its first push: one window.
    let members = kimmy_cluster::Members::default();
    members.insert_for_test(b.addr, b.engine.node_id());
    let confirmer = kimmy_cluster::Confirmer::new(
        Arc::clone(&a.engine),
        SECRET.into(),
        members,
        kimmy_cluster::ConfirmConfig::new(Duration::from_secs(1)),
    );
    let node = b.engine.node_id();
    let deadline = Duration::from_secs(10);
    let (first, recreated) = tokio::join!(
        confirmer.confirm(b.addr, node, before.clone(), deadline),
        confirmer.confirm(b.addr, node, entry.clone(), deadline),
    );
    let windows = b.pushed.lock().unwrap().clone();
    assert_eq!(windows.len(), 1, "one window for both: {windows:?}");
    assert_eq!(windows[0].purge_pending, 1, "{windows:?}");
    assert_eq!(windows[0].ddl, 1, "only the change before the stop: {windows:?}");
    assert_eq!(windows[0].unknown_collection, 0, "nor is anything missing: {windows:?}");
    assert_eq!(windows[0].stopped_at(), Some(entry.stamp), "the stop, by its stamp");
    // Placed by the stamp on the wire: without it, a window of two changes
    // cannot be attributed, and neither would read as it does here.
    assert_eq!(first, kimmy_cluster::Resolution::Confirmed);
    assert_eq!(recreated.outcome(), kimmy_cluster::ConfirmOutcome::Purging, "{recreated:?}");
    assert!(b.engine.get_collection("shop", "orders").is_err());

    b.engine.finish_purges_now().unwrap();
    let (again, windows) = confirm(&a, &b, &entry).await;
    assert_eq!(again, kimmy_cluster::Resolution::Confirmed, "{windows:?}");
    assert!(b.engine.get_collection("shop", "orders").is_ok(), "created once the purge is done");
}

/// U1: a pushed window that meets an entry of a field collection whose clock is past the receiver's bound
/// is not taken from that entry on, and the receiver says so in its normal `Pushed` reply (`clock_refused`
/// and `stopped_at`), never in a fault. The pusher's confirmation for a change behind the stop is "not yet":
/// neither confirmed (the member did not take it) nor refused (the member did not decline it).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_push_stopped_by_the_receivers_clock_bound_is_not_yet_for_the_confirm_waiter() {
    let a = node().await;
    let b = node().await;
    let orders = a
        .engine
        .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    // B takes the creation first: a schema change is not bounded.
    sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    assert!(b.engine.get_collection("shop", "orders").is_ok(), "premise: B holds the collection");
    // From here B's clock, as the bound reads it, is behind A's by more than the bound: what A writes now is
    // far-future to B.
    b.engine.set_clock_offset_for_tests(-310_000);
    a.engine.insert(&orders, doc! { "_id": 1 }).unwrap();
    a.engine.create_collection("shop", "later").unwrap();
    let entries = a
        .engine
        .entries_for_peer(Hlc::ZERO, 1_024, kimmy_storage::WalkScope::Background)
        .unwrap()
        .entries;
    let creation = entries.last().expect("the creation of `later`");
    assert_eq!(creation.kind, kimmy_core::OpKind::CreateCollection);

    let (resolution, windows) = confirm(&a, &b, creation).await;

    assert_eq!(windows.len(), 1, "one window: {windows:?}");
    assert_eq!(
        windows[0].clock_refused, 1,
        "the reply is a Pushed frame, not a Fault: the stop is said in it: {windows:?}"
    );
    assert!(windows[0].stopped_at().is_some(), "and names the entry it stopped at: {windows:?}");
    assert!(b.engine.get_collection("shop", "later").is_err(), "nothing behind the stop was taken");
    let outcome = resolution.outcome();
    assert!(
        !matches!(
            outcome,
            kimmy_cluster::ConfirmOutcome::Confirmed | kimmy_cluster::ConfirmOutcome::Refused
        ),
        "not yet: never confirmed and never refused: {resolution:?}"
    );
    assert_eq!(
        outcome.label(),
        "clock_refused",
        "not yet: the outcome is clock_refused: {resolution:?}"
    );
}

/// The other side of the same gate: a window that genuinely brings the
/// *first-ever* entry from an origin this node has never witnessed anything
/// from must read as advanced. This is the case a naive per-origin exclusion
/// of `mine`'s entries (rather than `after`'s) would miss: an origin absent
/// from `mine`'s map entirely has nothing for `mine.iter()` to find.
#[tokio::test]
async fn a_windows_first_ever_entry_from_a_new_origin_reads_as_advanced() {
    let a = node().await;
    let b = node().await;

    let ca = a.engine.create_collection("shop", "orders").unwrap();
    // Nothing pulled from A yet, so A's origin is one B has never witnessed
    // anything from at all — absent from B's vector, not merely at Hlc::ZERO
    // in it.
    a.engine.insert(&ca, doc! { "_id": "a-first-write" }).unwrap();

    let outcome = sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    assert_eq!(outcome.applied, 1, "{outcome:?}");
    assert!(outcome.advanced, "a brand-new origin's first entry is progress: {outcome:?}");
}

/// A pull that applies only a schema change moved the position: a
/// replicated DDL entry raises its own origin's witnessed marker the
/// moment it applies (`Engine::append_replicated_ddl`), same as a document
/// does, so `coverage_raised`'s answer must come from comparing this
/// batch's own coverage against `mine`, not from whether raising the
/// origin again at the end of the batch found anything left to do.
#[tokio::test]
async fn a_ddl_only_pull_reads_as_advanced() {
    let a = node().await;
    let b = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": "x" }).unwrap();
    sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    a.engine.create_collection("shop", "second").unwrap();
    let before = b.engine.witnessed_vector().unwrap();
    let outcome = sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    let after = b.engine.witnessed_vector().unwrap();
    assert_ne!(before, after, "the premise: the position moved");
    assert_eq!((outcome.applied, outcome.ddl), (0, 1), "{outcome:?}");
    assert!(outcome.advanced, "a DDL-only pull moved the position: {outcome:?}");
}

/// A pull whose only entry is superseded (LWW loss) still moved the
/// position: nothing appends it, so this is the one case where the batch's
/// final coverage merge is the *only* raise of that origin -- the shape the
/// old, return-value-based `coverage_raised` happened to get right, and the
/// one the broad rewrite must not get wrong on the way to fixing the rest.
#[tokio::test]
async fn a_superseded_only_pull_reads_as_advanced() {
    let a = node().await;
    let b = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": "seed" }).unwrap();
    sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    a.engine.insert(&ca, doc! { "_id": "x", "v": 1 }).unwrap();
    std::thread::sleep(Duration::from_millis(5));
    let cb = b.engine.get_collection("shop", "orders").unwrap();
    b.engine.insert(&cb, doc! { "_id": "x", "v": 2 }).unwrap();
    let before = b.engine.witnessed_vector().unwrap();
    let outcome = sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    let after = b.engine.witnessed_vector().unwrap();
    assert_ne!(before, after, "the premise: the position moved");
    assert_eq!((outcome.applied, outcome.superseded), (0, 1), "{outcome:?}");
    assert!(outcome.coverage_raised, "{outcome:?}");
    assert!(outcome.advanced, "{outcome:?}");
}

/// A fake peer that serves, unexhausted, one entry B already holds: a
/// wedged contact whose every pull moves nothing. Used in place of a real,
/// quickly-caught-up node for the two tests below: `sync_once` against a
/// caught-up peer takes the early return in `sync_round` before it ever
/// reaches the `advanced` gate (nothing to pull means nothing to judge), so
/// a test built that way passes whether or not the gate itself is correct.
/// A wedged peer is never caught up, so every pull genuinely reaches it.
async fn wedged_fake(b: &Node) -> std::net::SocketAddr {
    use kimmy_cluster::protocol::prove;
    let coll = b
        .engine
        .get_collection("shop", "orders")
        .unwrap_or_else(|_| b.engine.create_collection("shop", "orders").unwrap());
    let origin = kimmy_core::Origin::new(kimmy_core::NodeId::generate(), kimmy_core::Epoch::ZERO);
    let collection = coll.id;
    let entry = kimmy_core::OplogEntry {
        stamp: kimmy_core::Stamp::new(Hlc::new(1_000, 0), origin.node, origin.epoch),
        kind: kimmy_core::OpKind::Insert,
        collection,
        doc_id: Some(DocId::String("d0".into())),
        body: Some(bson::serialize_to_vec(&doc! { "_id": "d0" }).unwrap()),
        meta: None,
    };
    b.engine.apply_remote(&coll, &entry).unwrap();
    let mut theirs = kimmy_core::VersionVector::new();
    theirs.insert(origin, Hlc::new(1_000_000, 0));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fake = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let tls = kimmy_cluster::tls::ClusterTls::new().unwrap();
        while let Ok((tcp, _)) = listener.accept().await {
            let acceptor = tls.acceptor();
            let (theirs, entry) = (theirs.clone(), entry.clone());
            tokio::spawn(async move {
                let Ok(mut stream) = acceptor.accept(tcp).await else { return };
                let binding = kimmy_cluster::tls::binding(stream.get_ref().1).unwrap();
                let Ok(Message::Hello { nonce, .. }) = read_frame(&mut stream).await else {
                    return;
                };
                let welcome = Message::Welcome {
                    node: origin.node,
                    nonce: vec![7; 32],
                    proof: prove(SECRET, &nonce, &binding),
                    protocol: Some(kimmy_cluster::protocol::PROTOCOL),
                    schema: Some(kimmy_cluster::protocol::SCHEMA),
                    epoch: Some(kimmy_core::Epoch::from_u64(1)),
                    guard: None,
                };
                if write_frame(&mut stream, &welcome).await.is_err() {
                    return;
                }
                let Ok(Message::Confirm { .. }) = read_frame(&mut stream).await else { return };
                while let Ok(message) = read_frame(&mut stream).await {
                    let answer = match message {
                        Message::AskVersions { .. } => Message::Vectors {
                            servable: theirs.clone(),
                            witnessed: theirs.clone(),
                            facts: None,
                            facts_gen: None,
                            echo: None,
                            replay_from: None,
                            newest_epochs: Vec::new(),
                        },
                        Message::AskEntries { .. } => Message::Entries {
                            entries: vec![entry.clone()],
                            scanned_to: entry.stamp.hlc,
                            exhausted: false,
                            passed_through: None,
                        },
                        _ => return,
                    };
                    if write_frame(&mut stream, &answer).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    fake
}

/// A wedged pull, with a local write landing inside its (slowed) apply,
/// between `mine` and `after`: `advanced` must read this as no progress,
/// since nothing here is from the peer.
#[tokio::test]
async fn a_wedged_pull_with_a_local_write_mid_apply_is_not_advanced() {
    let b = node().await;
    let fake = wedged_fake(&b).await;
    let quiet = sync_once(&b.engine, fake, SECRET, None).await.unwrap();
    assert!(quiet.truncated && !quiet.advanced, "premise: wedged: {quiet:?}");
    let scratch = b.engine.create_collection("shop", "scratch").unwrap();
    b.engine.slow_peer_applies(Duration::from_millis(400));
    let writer = tokio::task::spawn_blocking({
        let engine = Arc::clone(&b.engine);
        move || {
            std::thread::sleep(Duration::from_millis(150));
            engine.insert(&scratch, doc! { "_id": "local-mid-pull" }).unwrap();
        }
    });
    let outcome = sync_once(&b.engine, fake, SECRET, None).await.unwrap();
    writer.await.unwrap();
    assert!(outcome.truncated, "{outcome:?}");
    assert!(!outcome.advanced, "a local write mid-pull is not the pull's progress: {outcome:?}");
}

/// The same with another origin's entries (as a confirm push) landing
/// mid-apply.
#[tokio::test]
async fn a_wedged_pull_with_a_foreign_push_mid_apply_is_not_advanced() {
    let b = node().await;
    let c = node().await;
    let fake = wedged_fake(&b).await;
    let cc = c.engine.create_collection("shop", "fromc").unwrap();
    c.engine.insert(&cc, doc! { "_id": "from-c" }).unwrap();
    let from_c = c
        .engine
        .entries_for_peer(Hlc::ZERO, usize::MAX, kimmy_storage::WalkScope::Background)
        .unwrap()
        .entries;
    b.engine.slow_peer_applies(Duration::from_millis(400));
    let pusher = tokio::task::spawn_blocking({
        let engine = Arc::clone(&b.engine);
        move || {
            std::thread::sleep(Duration::from_millis(150));
            engine.apply_batch(&from_c).unwrap()
        }
    });
    let outcome = sync_once(&b.engine, fake, SECRET, None).await.unwrap();
    assert!(pusher.await.unwrap().applied > 0);
    assert!(outcome.truncated, "{outcome:?}");
    assert!(!outcome.advanced, "a push mid-pull is not the pull's progress: {outcome:?}");
}

/// A fake peer, never caught up: pull 1 serves a fresh entry, every later
/// pull re-serves that same entry, unexhausted.
async fn advance_then_wedge(b: &Node) -> std::net::SocketAddr {
    use kimmy_cluster::protocol::prove;
    let coll = b.engine.create_collection("shop", "orders").unwrap();
    let origin = kimmy_core::Origin::new(kimmy_core::NodeId::generate(), kimmy_core::Epoch::ZERO);
    let collection = coll.id;
    let entry = kimmy_core::OplogEntry {
        stamp: kimmy_core::Stamp::new(Hlc::new(1_000, 0), origin.node, origin.epoch),
        kind: kimmy_core::OpKind::Insert,
        collection,
        doc_id: Some(DocId::String("d0".into())),
        body: Some(bson::serialize_to_vec(&doc! { "_id": "d0" }).unwrap()),
        meta: None,
    };
    let mut theirs = kimmy_core::VersionVector::new();
    theirs.insert(origin, Hlc::new(1_000_000, 0));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fake = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let tls = kimmy_cluster::tls::ClusterTls::new().unwrap();
        while let Ok((tcp, _)) = listener.accept().await {
            let acceptor = tls.acceptor();
            let (theirs, entry) = (theirs.clone(), entry.clone());
            tokio::spawn(async move {
                let Ok(mut stream) = acceptor.accept(tcp).await else { return };
                let binding = kimmy_cluster::tls::binding(stream.get_ref().1).unwrap();
                let Ok(Message::Hello { nonce, .. }) = read_frame(&mut stream).await else {
                    return;
                };
                let welcome = Message::Welcome {
                    node: origin.node,
                    nonce: vec![7; 32],
                    proof: prove(SECRET, &nonce, &binding),
                    protocol: Some(kimmy_cluster::protocol::PROTOCOL),
                    schema: Some(kimmy_cluster::protocol::SCHEMA),
                    epoch: Some(kimmy_core::Epoch::from_u64(1)),
                    guard: None,
                };
                if write_frame(&mut stream, &welcome).await.is_err() {
                    return;
                }
                let Ok(Message::Confirm { .. }) = read_frame(&mut stream).await else { return };
                while let Ok(message) = read_frame(&mut stream).await {
                    let answer = match message {
                        Message::AskVersions { .. } => Message::Vectors {
                            servable: theirs.clone(),
                            witnessed: theirs.clone(),
                            facts: None,
                            facts_gen: None,
                            echo: None,
                            replay_from: None,
                            newest_epochs: Vec::new(),
                        },
                        Message::AskEntries { .. } => Message::Entries {
                            entries: vec![entry.clone()],
                            scanned_to: entry.stamp.hlc,
                            exhausted: false,
                            passed_through: None,
                        },
                        _ => return,
                    };
                    if write_frame(&mut stream, &answer).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    fake
}

/// Pull 1 advances, pull 2 (same stalls, as within one contact) moves
/// nothing: pull 2 must read advanced=false against its own `held`.
#[tokio::test]
async fn a_second_pull_of_a_contact_is_judged_against_its_own_held() {
    let b = node().await;
    let fake = advance_then_wedge(&b).await;
    let mut stalls = PeerStalls::new();
    let first = sync_once_with(&b.engine, fake, SECRET, None, &mut stalls).await.unwrap();
    assert!(first.truncated && first.applied == 1 && first.advanced, "{first:?}");
    for i in 0..3 {
        let next = sync_once_with(&b.engine, fake, SECRET, None, &mut stalls).await.unwrap();
        assert!(next.truncated, "{next:?}");
        assert!(!next.coverage_raised && !next.advanced, "pull {} moved nothing: {next:?}", i + 2);
    }
}

/// Only this node's own origin rises in a window's coverage: not progress.
#[tokio::test]
async fn only_self_coverage_is_not_coverage_raised() {
    let b = node().await;
    let local = b.engine.origin();
    let other = kimmy_core::Origin::new(kimmy_core::NodeId::generate(), kimmy_core::Epoch::ZERO);
    let mine = b.engine.witnessed_vector().unwrap();
    let mut theirs = kimmy_core::VersionVector::new();
    theirs.insert(local, Hlc::new(u64::MAX / 4, 0));
    let mut outcome = kimmy_storage::SyncOutcome::default();
    let window = kimmy_storage::PeerWindow {
        scanned_to: Hlc::ZERO,
        exhausted: true,
        passed_through: None,
        asked_partial: false,
    };
    b.engine.apply_peer_window_into(&theirs, Some(&mine), &[], window, &mut outcome).unwrap();
    assert!(!outcome.coverage_raised, "only self rose: {outcome:?}");
    theirs.insert(other, Hlc::new(5, 0));
    let mine = b.engine.witnessed_vector().unwrap();
    let mut outcome = kimmy_storage::SyncOutcome::default();
    b.engine.apply_peer_window_into(&theirs, Some(&mine), &[], window, &mut outcome).unwrap();
    assert!(outcome.coverage_raised, "another origin rose: {outcome:?}");
}

/// An earlier epoch of this node is not its own origin: after a restore, what a peer serves of
/// it is the tail this node lost, and a window that raises it is progress like any other origin's
/// (ADR-157's ceiling). Only the current epoch, the one this node writes under, is excluded.
#[tokio::test]
async fn an_earlier_epoch_of_this_node_rising_is_coverage_raised() {
    let b = node().await;
    let local = b.engine.origin();
    let earlier = kimmy_core::Origin::new(local.node, kimmy_core::Epoch::ZERO);
    assert_ne!(earlier, local);
    let mine = b.engine.witnessed_vector().unwrap();
    let mut theirs = kimmy_core::VersionVector::new();
    theirs.insert(earlier, Hlc::new(5, 0));
    let mut outcome = kimmy_storage::SyncOutcome::default();
    let window = kimmy_storage::PeerWindow {
        scanned_to: Hlc::ZERO,
        exhausted: true,
        passed_through: None,
        asked_partial: false,
    };
    b.engine.apply_peer_window_into(&theirs, Some(&mine), &[], window, &mut outcome).unwrap();
    assert!(outcome.coverage_raised, "this node's earlier epoch rose: {outcome:?}");
}

/// When a fake peer was asked for entries.
type AskedAt = Arc<std::sync::Mutex<Vec<std::time::Instant>>>;

/// [`wedged_fake`], with every `AskEntries` answer delayed: a wedged peer
/// whose own cost, against a short sync interval, is large enough that
/// `Contact::fits_before` (ADR-157) refuses a second pull well short of
/// [`kimmy_cluster::MAX_PULLS_PER_CONTACT`] -- so the contact ends `Budget`
/// on every tick, never `Ceiling`. That is exactly the shape ADR-195's gate
/// has to get right: `ended == Budget` alone is not enough to reset and
/// carry a peer forward, `outcome.advanced` has to hold too, and a wedged
/// peer's `advanced` never does.
///
/// The second value has the instant of each `AskEntries` as it came in.
async fn wedged_fake_slow(b: &Node, delay: Duration) -> (std::net::SocketAddr, AskedAt) {
    use kimmy_cluster::protocol::prove;
    let coll = b
        .engine
        .get_collection("shop", "orders")
        .unwrap_or_else(|_| b.engine.create_collection("shop", "orders").unwrap());
    let origin = kimmy_core::Origin::new(kimmy_core::NodeId::generate(), kimmy_core::Epoch::ZERO);
    let collection = coll.id;
    let entry = kimmy_core::OplogEntry {
        stamp: kimmy_core::Stamp::new(Hlc::new(1_000, 0), origin.node, origin.epoch),
        kind: kimmy_core::OpKind::Insert,
        collection,
        doc_id: Some(DocId::String("d0".into())),
        body: Some(bson::serialize_to_vec(&doc! { "_id": "d0" }).unwrap()),
        meta: None,
    };
    b.engine.apply_remote(&coll, &entry).unwrap();
    let mut theirs = kimmy_core::VersionVector::new();
    theirs.insert(origin, Hlc::new(1_000_000, 0));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fake = listener.local_addr().unwrap();
    let asked = AskedAt::default();
    let asks = Arc::clone(&asked);
    tokio::spawn(async move {
        let tls = kimmy_cluster::tls::ClusterTls::new().unwrap();
        while let Ok((tcp, _)) = listener.accept().await {
            let acceptor = tls.acceptor();
            let (theirs, entry, asks) = (theirs.clone(), entry.clone(), Arc::clone(&asks));
            tokio::spawn(async move {
                let Ok(mut stream) = acceptor.accept(tcp).await else { return };
                let binding = kimmy_cluster::tls::binding(stream.get_ref().1).unwrap();
                let Ok(Message::Hello { nonce, .. }) = read_frame(&mut stream).await else {
                    return;
                };
                let welcome = Message::Welcome {
                    node: origin.node,
                    nonce: vec![7; 32],
                    proof: prove(SECRET, &nonce, &binding),
                    protocol: Some(kimmy_cluster::protocol::PROTOCOL),
                    schema: Some(kimmy_cluster::protocol::SCHEMA),
                    epoch: Some(kimmy_core::Epoch::from_u64(1)),
                    guard: None,
                };
                if write_frame(&mut stream, &welcome).await.is_err() {
                    return;
                }
                let Ok(Message::Confirm { .. }) = read_frame(&mut stream).await else { return };
                while let Ok(message) = read_frame(&mut stream).await {
                    let answer = match message {
                        Message::AskVersions { .. } => Message::Vectors {
                            servable: theirs.clone(),
                            witnessed: theirs.clone(),
                            facts: None,
                            facts_gen: None,
                            echo: None,
                            replay_from: None,
                            newest_epochs: Vec::new(),
                        },
                        Message::AskEntries { .. } => {
                            asks.lock().unwrap().push(std::time::Instant::now());
                            tokio::time::sleep(delay).await;
                            Message::Entries {
                                entries: vec![entry.clone()],
                                scanned_to: entry.stamp.hlc,
                                exhausted: false,
                                passed_through: None,
                            }
                        }
                        _ => return,
                    };
                    if write_frame(&mut stream, &answer).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    (fake, asked)
}

/// ADR-195's carry-forward gate needs `advanced`, not `ContactEnd::Budget`
/// alone: a contact that spends a tick's whole budget without moving
/// anything must never be reset or carried into the next tick, or a peer
/// that is merely slow -- never a peer whose pulls apply nothing new --
/// would spin the loop back-to-back on it forever. A wedged peer answers
/// slowly enough that every tick ends `Budget`, and if the gate carried it
/// forward anyway, the next tick would be a reset and say so in its report.
/// A loop that rescheduled without saying so would show only in the timing,
/// contacts beginning back-to-back instead of one sync interval apart, so
/// that is read too, from when the peer is asked. A contact begins with its
/// tick, at least an interval after the one before it, however long either
/// of them takes. The end of a round moves with what its contact cost: on a
/// loaded host whose contacts get quicker, the ends come close together with
/// no spin. What is left is how long a contact takes to get to its question,
/// which shortens a gap or two. A spin has every gap short, so most of the
/// gaps decide: up to three short ones of the seven are a loaded host. A spin
/// shows more. Its contacts begin as soon as the one before is answered, 280 ms
/// after that began, so for a gap of it to pass as an interval the host has to
/// lose 140 ms in that contact, and for the test to pass in four of the seven:
/// with 200 ms lost in the first contact and 90 in the second, six were short.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wedged_contact_ending_budget_is_never_reset_or_carried_forward() {
    let b = node().await;
    // Just over half the interval below: one pull's own cost already rules
    // out a second before the tick's own deadline (`fits_before`,
    // ADR-157), so every tick ends `Budget`, comfortably short of the
    // ceiling, exactly the case ADR-195's addendum has to be judged
    // against.
    let (fake, asked) = wedged_fake_slow(&b, Duration::from_millis(280)).await;

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<kimmy_cluster::RoundReport>();
    let mut config = kimmy_cluster::ReplicationConfig::new(
        vec![kimmy_cluster::SeedSource::Static(vec![fake])],
        SECRET.into(),
        "127.0.0.1:1".parse().unwrap(),
    );
    config.sync_interval = Duration::from_millis(500);
    config.discovery_interval = Duration::from_millis(500);
    config.on_round = Some(Arc::new(move |report| {
        let _ = tx.send(report);
    }));
    let looping = tokio::spawn(kimmy_cluster::replicate(Arc::clone(&b.engine), config));

    let mut seen: Vec<kimmy_cluster::RoundReport> = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while asked.lock().unwrap().len() < 8 {
        let Ok(Some(report)) = tokio::time::timeout_at(deadline, rx.recv()).await else {
            looping.abort();
            panic!("the loop stalled; only {} rounds seen", seen.len());
        };
        seen.push(report);
    }
    looping.abort();

    let budget_ends: u64 =
        seen.iter().map(|r| r.pulls.contacts[kimmy_cluster::ContactEnd::Budget.slot()]).sum();
    assert!(budget_ends > 0, "premise: the wedged peer must actually end on Budget");
    let ceiling_ends: u64 =
        seen.iter().map(|r| r.pulls.contacts[kimmy_cluster::ContactEnd::Ceiling.slot()]).sum();
    assert_eq!(
        ceiling_ends, 0,
        "premise: the delay must keep every tick well short of the ceiling"
    );

    // A contact carried forward schedules the next tick as a reset, and the
    // report for that tick says so. Not read from the gap between rounds: a
    // tick that overran its interval on a loaded host makes the ticker fire
    // the next one at once (`MissedTickBehavior::Delay`, ADR-154), a gap of
    // one pull's own cost with no reset anywhere in it.
    for report in &seen {
        assert!(
            !report.reset,
            "a round was a reset tick against a peer that never advances, so its contact was \
             carried forward despite never moving anything: {report:?}"
        );
    }

    // Comfortably above the wedged peer's own 280 ms and comfortably below
    // the 500 ms interval a spinning loop would skip.
    let threshold = Duration::from_millis(420);
    let asked = asked.lock().unwrap().clone();
    let gaps: Vec<Duration> =
        asked.windows(2).map(|pair| pair[1].duration_since(pair[0])).collect();
    let short = gaps.iter().filter(|gap| **gap < threshold).count();
    assert!(
        2 * short < gaps.len(),
        "{short} of {} contacts began less than a sync interval after the one before ({gaps:?}) \
         against a peer that never advances: the loop is spinning on it",
        gaps.len()
    );
}

/// ADR-195's addendum: carried peers take `fanout`'s slots first
/// (`PeerHealth::select_excluding`, already proven pure in `health.rs`'s
/// `carried_peers_at_or_above_fanout_leave_nothing_to_select`), but that
/// only holds if `peers.rs`'s own loop hands `select_excluding` the right
/// `slots` -- `carried.len()`, not e.g. a stale or zero count. With more
/// draining peers than `fanout`, this proves the wiring: a tick whose
/// carried set already spends the whole fanout must not reach for a fresh
/// peer on top of it.
///
/// Three peers, each seeded past several `MAX_BATCH`-sized pulls, with
/// `fanout` at 2: the first tick can only afford two of them (fanout caps a
/// fresh selection the same as a carried one), and a short interval ends
/// both of those two contacts on `Budget` while still advancing -- both
/// carried into the reset tick. If the wiring passed the wrong slot count,
/// the reset tick would have room left to reach for the third, untouched
/// peer; correctly wired, it has none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reset_tick_never_reaches_past_carried_peers_for_a_fresh_one_beyond_fanout() {
    use kimmy_cluster::protocol::MAX_BATCH;
    use kimmy_cluster::{Members, ReplicationConfig, RoundReport, SeedSource, replicate};

    let d = node().await;
    let mut peers = Vec::new();
    for _ in 0..3 {
        let p = node().await;
        let coll = p.engine.create_collection("shop", "orders").unwrap();
        seed(&p, &coll, MAX_BATCH * 6);
        peers.push(p);
    }
    let peer_ids: BTreeSet<kimmy_core::NodeId> = peers.iter().map(|p| p.engine.node_id()).collect();

    let members = Members::default();
    for p in &peers {
        members.insert_for_test(p.addr, p.engine.node_id());
    }

    let contacted_this_tick: Arc<std::sync::Mutex<Vec<kimmy_core::NodeId>>> = Arc::default();
    let (tx, mut rx) =
        tokio::sync::mpsc::unbounded_channel::<(RoundReport, Vec<kimmy_core::NodeId>)>();
    let mut config = ReplicationConfig::new(
        vec![SeedSource::Static(peers.iter().map(|p| p.addr).collect())],
        SECRET.into(),
        d.addr,
    );
    config.fanout = 2;
    config.sync_interval = Duration::from_millis(120);
    config.discovery_interval = Duration::from_millis(120);
    config.members = Some(members);
    config.on_peer_staleness = Some(Arc::new({
        let contacted = Arc::clone(&contacted_this_tick);
        move |node, _| contacted.lock().unwrap().push(node)
    }));
    config.on_round = Some(Arc::new({
        let contacted = Arc::clone(&contacted_this_tick);
        move |report| {
            let this_tick = std::mem::take(&mut *contacted.lock().unwrap());
            let _ = tx.send((report, this_tick));
        }
    }));
    let looping = tokio::spawn(replicate(Arc::clone(&d.engine), config));

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut ticks: Vec<Vec<kimmy_core::NodeId>> = Vec::new();
    loop {
        let Ok(Some((report, this_tick))) = tokio::time::timeout_at(deadline, rx.recv()).await
        else {
            looping.abort();
            panic!(
                "the loop stalled before two carried peers ever appeared; ticks so far: {ticks:?}"
            );
        };
        assert!(
            this_tick.iter().all(|id| peer_ids.contains(id)),
            "only ever this test's own three peers, never a stray one: {this_tick:?}"
        );
        let budget_and_advanced = report.pulls.contacts[kimmy_cluster::ContactEnd::Budget.slot()];
        ticks.push(this_tick.clone());
        // The first tick that carries two forward: fanout is 2, so a tick
        // contacting two peers that both end Budget while advancing is
        // exactly the shape whose *next* tick this test is about -- and
        // with fanout at 2, no tick can carry more than two regardless of
        // the bug this guards against, so seeing two here is this fixture's
        // own premise, not yet the property under test.
        if this_tick.len() == 2 && budget_and_advanced == 2 {
            let carried: BTreeSet<kimmy_core::NodeId> = this_tick.into_iter().collect();
            let (report, next_tick) = tokio::time::timeout_at(deadline, rx.recv())
                .await
                .expect("the reset tick must fire")
                .expect("the loop is running");
            looping.abort();
            let next: BTreeSet<kimmy_core::NodeId> = next_tick.into_iter().collect();
            assert_eq!(
                next, carried,
                "the reset tick contacted {next:?}, but only {carried:?} was carried forward -- \
                 fanout is 2, already spent by the carried set, so nothing was left to reach a \
                 fresh peer with"
            );
            assert!(
                report.pulls.contacts[kimmy_cluster::ContactEnd::Budget.slot()] > 0
                    || report.pulls.contacts[kimmy_cluster::ContactEnd::CaughtUp.slot()] > 0,
                "premise: the reset tick actually ran against the carried peers: {report:?}"
            );
            return;
        }
    }
}

/// ADR-195: the carried set is filtered against the tick's live `peers`
/// before use, so a peer SWIM has since marked down must not be dialled
/// from stale carried state, and must not reappear in `LagVectors` after
/// `lag.retain(&peers)` already dropped it that tick.
///
/// Membership is dropped from inside `on_round`, synchronously between the
/// tick that carries the peer forward and the reset tick's own read of
/// membership -- the same race the filter exists for, made deterministic
/// rather than timed. `peers.rs`'s loop calls `on_round` after it has
/// already set `carry_forward` for the next tick but before it loops back
/// to read membership again, so a removal made here is exactly the "SWIM
/// marked it down in between" case.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_carried_peer_dropped_from_membership_is_not_dialled_by_the_reset_tick() {
    use kimmy_cluster::protocol::MAX_BATCH;
    use kimmy_cluster::{
        LagVectors, Members, ReplicationConfig, RoundReport, SeedSource, replicate,
    };
    use std::sync::atomic::{AtomicBool, Ordering};

    let d = node().await;
    let a = node().await;
    // A second, data-free member: without it, dropping `a` empties
    // membership, and the loop's own membership-or-discovery fallback
    // (`Some(members) if !members.is_empty()`) would fall through to
    // discovery, which still resolves `a` from its static seed -- a gap in
    // *this fixture*, not the mechanism under test. A real cluster losing
    // its only other member has the same gap; this test is about a peer
    // SWIM drops out of a membership that stays non-empty.
    let b = node().await;
    let coll = a.engine.create_collection("shop", "orders").unwrap();
    seed(&a, &coll, MAX_BATCH * 6);

    let members = Members::default();
    members.insert_for_test(a.addr, a.engine.node_id());
    members.insert_for_test(b.addr, b.engine.node_id());
    let lag = Arc::new(LagVectors::default());
    let dropped = Arc::new(AtomicBool::new(false));
    let a_id = a.engine.node_id();

    // Which node ids this tick actually contacted -- fanout is 1, so it is
    // at most one, but its identity is exactly what the reset tick right
    // after the drop must get right: `b` is a legitimate fresh pick once
    // nothing is carried (the drop leaves `carry_forward` empty), `a` is
    // not, however carried state a bug left behind.
    let contacted_this_tick: Arc<std::sync::Mutex<Vec<kimmy_core::NodeId>>> = Arc::default();
    let (tx, mut rx) =
        tokio::sync::mpsc::unbounded_channel::<(RoundReport, Vec<kimmy_core::NodeId>, bool)>();
    let mut config = ReplicationConfig::new(
        vec![SeedSource::Static(vec![a.addr, b.addr])],
        SECRET.into(),
        d.addr,
    );
    config.fanout = 1;
    config.sync_interval = Duration::from_millis(120);
    config.discovery_interval = Duration::from_millis(120);
    config.members = Some(members.clone());
    config.lag_vectors = Some(Arc::clone(&lag));
    config.on_peer_staleness = Some(Arc::new({
        let contacted = Arc::clone(&contacted_this_tick);
        move |node, _| contacted.lock().unwrap().push(node)
    }));
    config.on_round = Some(Arc::new({
        let members = members.clone();
        let dropped = Arc::clone(&dropped);
        let contacted = Arc::clone(&contacted_this_tick);
        move |report: RoundReport| {
            let this_tick = std::mem::take(&mut *contacted.lock().unwrap());
            let mut is_the_drop_tick = false;
            if !dropped.load(Ordering::SeqCst)
                && report.pulls.contacts[kimmy_cluster::ContactEnd::Budget.slot()] > 0
            {
                members.remove_for_test(&a.addr);
                dropped.store(true, Ordering::SeqCst);
                is_the_drop_tick = true;
            }
            let _ = tx.send((report, this_tick, is_the_drop_tick));
        }
    }));
    let looping = tokio::spawn(replicate(Arc::clone(&d.engine), config));

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut seen_after_drop = 0usize;
    loop {
        let Ok(Some((_report, this_tick, is_the_drop_tick))) =
            tokio::time::timeout_at(deadline, rx.recv()).await
        else {
            looping.abort();
            panic!("the loop stalled before a Budget-ending tick ever appeared");
        };
        // The drop tick itself legitimately contacted `a` -- that contact
        // is what triggered the drop, at the end of processing it, so it
        // says nothing about the reset tick this test is actually about.
        // Only the ticks after it must never see `a` again.
        if dropped.load(Ordering::SeqCst) && !is_the_drop_tick {
            seen_after_drop += 1;
            assert!(
                !this_tick.contains(&a_id),
                "a tick after membership dropped the carried peer must not dial it, \
                 whatever carried state a bug left behind: {this_tick:?}"
            );
            if seen_after_drop >= 3 {
                break;
            }
        }
    }
    looping.abort();
    assert_eq!(
        lag.lag_ms(&kimmy_core::VersionVector::new(), u64::MAX),
        0,
        "the dropped peer's vector must not linger in LagVectors either"
    );
}

/// ADR-195: a reset chain opens about once `sync_interval_secs`, whatever
/// mix of ordinary and reset ticks fills that interval -- never once a
/// tick. A chain that opened every reset tick would let
/// `REPAIR_COOLDOWN_ROUNDS` and the not-moved-sighting throttle behind
/// `FROZEN_CONTACTS` both advance in far less wall-clock time than either
/// constant's own reasoning assumes; a chain deep enough to run several
/// intervals, most of its ticks resets, is what tells the two apart.
///
/// The chain's length is fixed by the fixture, not measured off the machine:
/// the peer is a fake that holds every pull for exactly `PULL_HOLD` and
/// serves `PULLS` of them, each advancing and truncated. A pull can only
/// take longer than its hold, never less, and a tick stops pulling once
/// what is left of the interval is under its slowest pull, so a tick fits
/// at most two pulls whatever the load -- the chain is at least
/// `PULLS / 2` ticks, and a loaded machine only lengthens it. Pricing the
/// interval off a few timed real pulls instead let a load change between
/// the pricing and the run shrink the chain below the premise.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reset_chain_opens_about_once_an_interval_not_once_a_tick() {
    use kimmy_cluster::protocol::prove;
    use kimmy_cluster::{ReplicationConfig, RoundReport, SeedSource, replicate};

    const PULL_HOLD: Duration = Duration::from_millis(180);
    // Two holds fit under this with less than one hold to spare, so a tick
    // stops after two pulls: about 72% of the interval, which is the slack
    // an every-reset-tick open would not have.
    const INTERVAL: Duration = Duration::from_millis(500);
    const PULLS: usize = 48;

    let d = node().await;
    let coll = d.engine.create_collection("shop", "orders").unwrap();
    let origin = kimmy_core::Origin::new(kimmy_core::NodeId::generate(), kimmy_core::Epoch::ZERO);
    let collection = coll.id;
    let entry = move |n: u64| kimmy_core::OplogEntry {
        stamp: kimmy_core::Stamp::new(Hlc::new(1_000 + n, 0), origin.node, origin.epoch),
        kind: kimmy_core::OpKind::Insert,
        collection,
        doc_id: Some(DocId::String(format!("d{n}"))),
        body: Some(bson::serialize_to_vec(&doc! { "_id": format!("d{n}") }).unwrap()),
        meta: None,
    };
    let mut theirs = kimmy_core::VersionVector::new();
    theirs.insert(origin, Hlc::new(1_000_000, 0));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fake = listener.local_addr().unwrap();
    let pulls = Arc::new(AtomicUsize::new(0));
    tokio::spawn({
        let pulls = Arc::clone(&pulls);
        async move {
            let tls = kimmy_cluster::tls::ClusterTls::new().unwrap();
            while let Ok((tcp, _)) = listener.accept().await {
                let acceptor = tls.acceptor();
                let (theirs, pulls) = (theirs.clone(), Arc::clone(&pulls));
                tokio::spawn(async move {
                    let Ok(mut stream) = acceptor.accept(tcp).await else { return };
                    let binding = kimmy_cluster::tls::binding(stream.get_ref().1).unwrap();
                    let Ok(Message::Hello { nonce, .. }) = read_frame(&mut stream).await else {
                        return;
                    };
                    let welcome = Message::Welcome {
                        node: origin.node,
                        nonce: vec![7; 32],
                        proof: prove(SECRET, &nonce, &binding),
                        protocol: Some(kimmy_cluster::protocol::PROTOCOL),
                        schema: Some(kimmy_cluster::protocol::SCHEMA),
                        epoch: Some(kimmy_core::Epoch::from_u64(1)),
                        guard: None,
                    };
                    if write_frame(&mut stream, &welcome).await.is_err() {
                        return;
                    }
                    let Ok(Message::Confirm { .. }) = read_frame(&mut stream).await else { return };
                    while let Ok(message) = read_frame(&mut stream).await {
                        let answer = match message {
                            Message::AskVersions { .. } => Message::Vectors {
                                servable: theirs.clone(),
                                witnessed: theirs.clone(),
                                facts: None,
                                facts_gen: None,
                                echo: None,
                                replay_from: None,
                                newest_epochs: Vec::new(),
                            },
                            Message::AskEntries { .. } => {
                                tokio::time::sleep(PULL_HOLD).await;
                                let n = pulls.fetch_add(1, Ordering::SeqCst);
                                if n < PULLS {
                                    let served = entry(n as u64);
                                    let scanned_to = served.stamp.hlc;
                                    Message::Entries {
                                        entries: vec![served],
                                        scanned_to,
                                        exhausted: false,
                                        passed_through: None,
                                    }
                                } else {
                                    Message::Entries {
                                        entries: Vec::new(),
                                        scanned_to: Hlc::new(1_000_000, 0),
                                        exhausted: true,
                                        passed_through: None,
                                    }
                                }
                            }
                            _ => return,
                        };
                        if write_frame(&mut stream, &answer).await.is_err() {
                            return;
                        }
                    }
                });
            }
        }
    });
    let interval = INTERVAL;

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(vec![fake])], SECRET.into(), d.addr);
    config.fanout = 1;
    config.sync_interval = interval;
    config.discovery_interval = interval;
    config.on_round = Some(Arc::new(move |report| {
        let _ = tx.send(report);
    }));
    let looping = tokio::spawn(replicate(Arc::clone(&d.engine), config));

    let start = tokio::time::Instant::now();
    // Generous against the chain's fixed length, not a fixed wall-clock
    // constant: a stalled host only stretches the holds, and the chain with
    // them.
    let deadline = start + interval * 100 + Duration::from_secs(60);
    let (mut total_ticks, mut opened_ticks, mut reset_ticks) = (0usize, 0usize, 0usize);
    let chain_ended_at = loop {
        let Ok(Some(report)) = tokio::time::timeout_at(deadline, rx.recv()).await else {
            looping.abort();
            panic!(
                "the loop stalled; {total_ticks} ticks so far, {opened_ticks} opened, \
                 {reset_ticks} resets"
            );
        };
        total_ticks += 1;
        opened_ticks += usize::from(report.opened);
        reset_ticks += usize::from(report.reset);
        let now = tokio::time::Instant::now();
        // The tick right after the chain: a reset chain ran (reset_ticks
        // > 0 already) and this tick was not one of it, either because the
        // peer caught up or because it fell back to waiting out the
        // interval -- either way, the chain this test measures is over.
        if reset_ticks > 0 && !report.reset {
            break now;
        }
    };
    looping.abort();
    let elapsed = chain_ended_at.duration_since(start);

    // At most two pulls fit in a tick whatever the load, so `PULLS` pulls
    // are at least `PULLS / 2` ticks, all but the first and last resets.
    assert!(
        reset_ticks >= PULLS / 2 - 2,
        "premise: this needs a real reset chain, several ticks long, not one or two: \
         {reset_ticks} reset ticks over {total_ticks} total"
    );
    assert!(
        total_ticks > opened_ticks,
        "premise: some of the reset chain's ticks must not have opened, or this proves \
         nothing: {total_ticks} total, {opened_ticks} opened"
    );

    // About one open per interval elapsed, generous slack either side for
    // the first tick, scheduling jitter and the chain's own tail.
    let expected_opens = (elapsed.as_secs_f64() / interval.as_secs_f64()).ceil() as usize;
    assert!(
        opened_ticks <= expected_opens + 2,
        "opened {opened_ticks} times over {elapsed:?} at a {interval:?} interval -- about \
         {expected_opens} expected, not open on {opened_ticks} of {total_ticks} total ticks"
    );
}

/// ADR-195's carry-forward gate stays off for a `Ceiling` end even when the
/// contact that hit it was genuinely advancing -- a real drain, not only
/// the wedged, moves-nothing shape ADR-157's own ceiling was written for.
/// A peer that answers every pull with one cheap new entry, truncated,
/// never exhausted, reaches `MAX_PULLS_PER_CONTACT` while advancing on
/// every one of those pulls (the same shape `a_drain_deeper_than_the_ceiling_spills_to_the_next_tick_without_a_warning`
/// reads at `INFO`, not `WARN`): resetting for it, on the reasoning that it
/// is advancing so it "deserves" a reset the way a `Budget` end does, would
/// have the tick spin another 128 cheap pulls back to back instead of
/// waiting for the ordinary next tick -- exactly the unbounded-share-of-
/// every-tick failure ADR-157 exists to prevent, just reached through
/// `Ceiling` instead of `Budget`. The next tick after an advancing
/// `Ceiling` end must land a full interval later, not at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_advancing_contact_ending_at_the_ceiling_is_not_reset_or_carried() {
    use kimmy_cluster::protocol::prove;
    use kimmy_cluster::{
        MAX_PULLS_PER_CONTACT, ReplicationConfig, RoundReport, SeedSource, replicate,
    };

    let b = node().await;
    let coll = b.engine.create_collection("shop", "orders").unwrap();
    let origin = kimmy_core::Origin::new(kimmy_core::NodeId::generate(), kimmy_core::Epoch::ZERO);
    let collection = coll.id;
    let entry = move |n: u64| kimmy_core::OplogEntry {
        stamp: kimmy_core::Stamp::new(Hlc::new(1_000 + n, 0), origin.node, origin.epoch),
        kind: kimmy_core::OpKind::Insert,
        collection,
        doc_id: Some(DocId::String(format!("d{n}"))),
        body: Some(bson::serialize_to_vec(&doc! { "_id": format!("d{n}") }).unwrap()),
        meta: None,
    };
    let mut theirs = kimmy_core::VersionVector::new();
    theirs.insert(origin, Hlc::new(1_000_000, 0));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fake = listener.local_addr().unwrap();
    let pulls = Arc::new(AtomicUsize::new(0));
    tokio::spawn({
        let pulls = Arc::clone(&pulls);
        async move {
            let tls = kimmy_cluster::tls::ClusterTls::new().unwrap();
            while let Ok((tcp, _)) = listener.accept().await {
                let acceptor = tls.acceptor();
                let (theirs, pulls) = (theirs.clone(), Arc::clone(&pulls));
                tokio::spawn(async move {
                    let Ok(mut stream) = acceptor.accept(tcp).await else { return };
                    let binding = kimmy_cluster::tls::binding(stream.get_ref().1).unwrap();
                    let Ok(Message::Hello { nonce, .. }) = read_frame(&mut stream).await else {
                        return;
                    };
                    let welcome = Message::Welcome {
                        node: origin.node,
                        nonce: vec![7; 32],
                        proof: prove(SECRET, &nonce, &binding),
                        protocol: Some(kimmy_cluster::protocol::PROTOCOL),
                        schema: Some(kimmy_cluster::protocol::SCHEMA),
                        epoch: Some(kimmy_core::Epoch::from_u64(1)),
                        guard: None,
                    };
                    if write_frame(&mut stream, &welcome).await.is_err() {
                        return;
                    }
                    let Ok(Message::Confirm { .. }) = read_frame(&mut stream).await else { return };
                    while let Ok(message) = read_frame(&mut stream).await {
                        let answer = match message {
                            Message::AskVersions { .. } => Message::Vectors {
                                servable: theirs.clone(),
                                witnessed: theirs.clone(),
                                facts: None,
                                facts_gen: None,
                                echo: None,
                                replay_from: None,
                                newest_epochs: Vec::new(),
                            },
                            Message::AskEntries { .. } => {
                                let n = pulls.fetch_add(1, Ordering::SeqCst) as u64;
                                let served = entry(n);
                                let scanned_to = served.stamp.hlc;
                                Message::Entries {
                                    entries: vec![served],
                                    scanned_to,
                                    exhausted: false,
                                    passed_through: None,
                                }
                            }
                            _ => return,
                        };
                        if write_frame(&mut stream, &answer).await.is_err() {
                            return;
                        }
                    }
                });
            }
        }
    });

    // The interval is one hour, so the interval can never be what ends the
    // first contact: only the ceiling can, whatever a pull costs on this
    // machine (a pull's cost belongs to the machine, and 128 of them are
    // seconds locally and tens of seconds on a loaded CI runner). The test
    // used to price a fixed interval off a few timed pulls, six times the
    // ceiling's worth of the slowest of them, and then wait out two such
    // intervals for the second and third ticks; that was six minutes on CI.
    // A tick that waits the full hour is never waited for: what is asserted
    // is that nothing comes at once, which is what a reset or a carry would
    // do (`reset_immediately`, a tick at the next scheduler turn).
    const INTERVAL: Duration = Duration::from_secs(3600);
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(vec![fake])], SECRET.into(), b.addr);
    config.sync_interval = INTERVAL;
    config.discovery_interval = Duration::from_millis(10);
    config.on_round = Some(Arc::new(move |report| {
        let _ = tx.send(report);
    }));
    let looping = tokio::spawn(replicate(Arc::clone(&b.engine), config));

    // The first tick that actually reached the peer: the seeds resolve beside
    // the loop, so the first tick or two can find nobody and retry early.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    let first = loop {
        let report = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| panic!("no tick reached the peer"))
            .expect("the loop must keep reporting");
        if pulls.load(Ordering::SeqCst) > 0 {
            break report;
        }
    };
    let contacts = first.pulls.contacts;
    let pulled = pulls.load(Ordering::SeqCst);
    assert_eq!(
        pulled, MAX_PULLS_PER_CONTACT,
        "premise: the first tick must pull exactly up to the ceiling, no more and no fewer"
    );
    assert_eq!(
        contacts[kimmy_cluster::ContactEnd::Ceiling.slot()],
        1,
        "premise: the first tick's one contact must end at the ceiling: {contacts:?}"
    );
    assert_eq!(
        contacts[kimmy_cluster::ContactEnd::Budget.slot()],
        0,
        "premise: an hour-long interval leaves budget for every pull: {contacts:?}"
    );
    assert_eq!(
        first.pulls.entries, MAX_PULLS_PER_CONTACT as u64,
        "premise: every one of those pulls advanced, each applying its one new entry"
    );
    assert!(!first.reset, "premise: the first tick is not itself a reset's continuation");

    // What a reset or a carry would do is start the next tick at once, so
    // that is the window: three seconds in which this process actually ran
    // (a sleep that overshoots its step is a stall of the host, not time the
    // loop had), with no report from a second tick and no further pull
    // from the peer. A bug here is a peer pulled 128 times more, and a
    // report with `reset` set, within moments.
    const STEP: Duration = Duration::from_millis(100);
    const RAN_STEPS: usize = 30;
    let mut ran = 0;
    while ran < RAN_STEPS {
        let slept = std::time::Instant::now();
        match tokio::time::timeout(STEP, rx.recv()).await {
            Err(_) => {}
            Ok(Some(second)) => panic!(
                "a second tick arrived at once after an advancing Ceiling end, with an \
                 {INTERVAL:?} interval (reset: {}) -- it was reset and carried forward despite \
                 ending at the ceiling",
                second.reset
            ),
            Ok(None) => panic!("the loop must keep its report channel open"),
        }
        if slept.elapsed() < STEP * 5 {
            ran += 1;
        }
    }
    looping.abort();
    assert_eq!(
        pulls.load(Ordering::SeqCst),
        pulled,
        "the peer was pulled again at once after an advancing Ceiling end -- it was carried \
         forward despite ending at the ceiling"
    );
}

/// ADR-195: an ordinary tick -- no backlog, no reset in sight -- always
/// opens, exactly as every tick did before this change. `tick_started` is
/// read a few milliseconds after the ticker actually fires, so an ordinary
/// tick's own gap from the last open lands under `sync_interval` as often
/// as over it; gating every tick on `>= sync_interval` (rather than only a
/// reset tick) would silently drop close to half of ordinary opens to that
/// jitter, slowing `REPAIR_COOLDOWN_ROUNDS` and the not-moved-sighting
/// throttle behind `FROZEN_CONTACTS` even on a fully caught-up cluster.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ordinary_tick_against_a_caught_up_peer_always_opens() {
    use kimmy_cluster::{ReplicationConfig, RoundReport, SeedSource, replicate};

    let d = node().await;
    let a = node().await;
    // No backlog at all: every contact ends `CaughtUp` at once, so
    // `resume_next_tick` is always empty and no tick here is ever a reset
    // -- this is purely the ordinary-tick side of the gate.
    let interval = Duration::from_millis(200);
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(vec![a.addr])], SECRET.into(), d.addr);
    config.sync_interval = interval;
    config.discovery_interval = interval;
    config.on_round = Some(Arc::new(move |report| {
        let _ = tx.send(report);
    }));
    let looping = tokio::spawn(replicate(Arc::clone(&d.engine), config));

    const TICKS: usize = 40;
    let mut seen = Vec::with_capacity(TICKS);
    let mut skipped_early = false;
    // 40 ticks at 200 ms nominal is 8 s; a shared, loaded CI runner earns
    // a wide margin over that rather than a tight one; see the other
    // reset-chain test's own note on a fixed deadline failing there.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while seen.len() < TICKS {
        let Ok(Some(report)) = tokio::time::timeout_at(deadline, rx.recv()).await else {
            looping.abort();
            panic!("the loop stalled; {} ticks so far", seen.len());
        };
        assert!(!report.reset, "premise: no backlog exists to reset over: {report:?}");
        // The first tick can come before the seeds are resolved (they resolve beside
        // the loop), and is then followed at once by the early tick the answer earns.
        // An early tick opens none, by design (ADR-195), and is not an ordinary
        // one, which is what this counts. That one, and only that one: an early
        // tick later, or a second, is a loop that was given one it had no call for.
        if report.early_retry {
            assert!(
                seen.len() <= 1 && !skipped_early,
                "only the early tick the first answer earns is skipped: {report:?} after {seen:?}"
            );
            skipped_early = true;
            continue;
        }
        seen.push(report.opened);
    }
    looping.abort();

    let opened = seen.iter().filter(|&&o| o).count();
    assert_eq!(
        opened, TICKS,
        "{opened} of {TICKS} ordinary ticks opened -- every one should, since none of them \
         is a reset and an ordinary tick's own cadence is the ticker's, not an elapsed-time \
         comparison against it"
    );
}

// ---------------------------------------------------------------------------
// The catching-up marker through the real loop (ADR-202)
// ---------------------------------------------------------------------------

/// A wiped member that is marked `restored` facing a populated peer stays marked
/// until it holds everything the peer serves, and clears by dominance then, from
/// what the loop's own successful contacts read. A marker cleared before the
/// documents arrived is a member serving an empty store as complete.
#[tokio::test]
async fn a_wiped_member_clears_its_marker_only_once_it_holds_what_the_peer_holds() {
    use kimmy_cluster::catchup::CatchUp;
    use kimmy_cluster::{CatchUpReason, ReplicationConfig, SeedSource, replicate};

    let a = node().await;
    let b = node().await;
    let meta = a.engine.create_collection("shop", "orders").unwrap();
    let docs: Vec<_> = (0..300i64).map(|i| doc! { "_id": i, "n": i }).collect();
    a.engine.insert_many(&meta, docs).unwrap();

    let marker_dir = tempfile::tempdir().unwrap();
    let catch_up = CatchUp::open(marker_dir.path(), Duration::from_secs(600));
    catch_up.mark(CatchUpReason::Restored).unwrap();

    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(vec![a.addr])], SECRET.into(), b.addr);
    config.sync_interval = Duration::from_millis(100);
    config.discovery_interval = Duration::from_millis(100);
    config.catch_up = Some(Arc::clone(&catch_up));
    let looping = tokio::spawn(replicate(Arc::clone(&b.engine), config));

    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while catch_up.is_set() {
        assert!(tokio::time::Instant::now() < deadline, "the marker never cleared");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let held = b.engine.get_collection("shop", "orders").unwrap();
    assert_eq!(
        b.engine.count(&held, kimmy_storage::WalkScope::Request).unwrap(),
        300,
        "the marker cleared before the member held what the peer holds"
    );
    assert!(
        !marker_dir.path().join(kimmy_cluster::catchup::FILE).exists(),
        "the file goes with the marker"
    );
    looping.abort();
}

/// With no peer reachable the loop learns nothing and the marker stays: nothing
/// in a tick with no contact may clear it, and the operator's deletion of the file
/// is read by the loop itself, with no restart.
#[tokio::test]
async fn a_marker_survives_ticks_that_reach_nobody_and_the_operators_clear_is_read() {
    use kimmy_cluster::catchup::CatchUp;
    use kimmy_cluster::{CatchUpReason, ReplicationConfig, SeedSource, replicate};

    let b = node().await;
    // The peer's address is held for the test's life, bound and never listening: a dial of it is refused, and no other
    // test can take the port while this one runs. A port bound and then freed can be taken by a concurrent test, and
    // the "dead" peer then answers.
    let held = tokio::net::TcpSocket::new_v4().unwrap();
    held.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let dead = held.local_addr().unwrap();
    assert!(
        std::net::TcpStream::connect(dead).is_err(),
        "premise: a dial of the peer's address is refused"
    );
    assert!(
        std::net::TcpListener::bind(dead).is_err(),
        "premise: no other socket can take the port"
    );
    let marker_dir = tempfile::tempdir().unwrap();
    let catch_up = CatchUp::open(marker_dir.path(), Duration::from_secs(600));
    catch_up.mark(CatchUpReason::SeededEmpty).unwrap();

    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(vec![dead])], SECRET.into(), b.addr);
    config.sync_interval = Duration::from_millis(100);
    config.discovery_interval = Duration::from_millis(100);
    config.catch_up = Some(Arc::clone(&catch_up));
    let looping = tokio::spawn(replicate(Arc::clone(&b.engine), config));

    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(catch_up.is_set(), "a tick that reached nobody cleared the marker");

    std::fs::remove_file(marker_dir.path().join(kimmy_cluster::catchup::FILE)).unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while catch_up.is_set() {
        assert!(tokio::time::Instant::now() < deadline, "the loop never read the operator's clear");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    looping.abort();
    drop(held);
}

/// A node that dials an address of its own (a seed naming it by an address it does
/// not bind) is answered with its own node id, and ends the contact: it is no
/// round, and no peer (ADR-202).
#[tokio::test]
async fn a_node_dialling_itself_ends_the_contact() {
    let a = node().await;
    let outcome = sync_once(&a.engine, a.addr, SECRET, None).await;
    assert!(
        matches!(outcome, Err(kimmy_cluster::protocol::ProtocolError::SelfContact)),
        "{outcome:?}"
    );
}

/// A seed that names this node by an address it does not bind reaches the node
/// itself. The loop takes that as "this address is me": no round fails, nothing
/// backs off, and the address is not dialled again, however many ticks pass
/// (ADR-202). It is not a peer that went away.
#[tokio::test]
async fn a_seed_that_reaches_this_node_itself_is_left_out_and_never_a_failure() {
    use kimmy_cluster::{ReplicationConfig, RoundReport, SeedSource, replicate};

    let a = node().await;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
    // The loop's own address is one it does not listen on, as a wildcard bind is:
    // discovery cannot take the seed out by comparing addresses.
    let mut config = ReplicationConfig::new(
        vec![SeedSource::Static(vec![a.addr])],
        SECRET.into(),
        "127.0.0.1:1".parse().unwrap(),
    );
    config.sync_interval = Duration::from_millis(50);
    config.discovery_interval = Duration::from_millis(50);
    config.on_round = Some(Arc::new(move |report| {
        let _ = tx.send(report);
    }));
    let looping = tokio::spawn(replicate(Arc::clone(&a.engine), config));
    tokio::time::sleep(Duration::from_secs(1)).await;
    looping.abort();

    let mut ticks = 0;
    while let Ok(report) = rx.try_recv() {
        ticks += 1;
        assert_eq!(report.failed, 0, "a self-contact was counted as a failed round: {report:?}");
        assert_eq!(report.backing_off, 0, "and backed off from: {report:?}");
    }
    assert!(ticks >= 5, "premise: the loop ran ({ticks} ticks)");
}

/// Once an address has answered as this node itself it is left out of the peers:
/// dialled once, not once a tick. A proxy in front of the node counts the
/// connections its seed receives.
#[tokio::test]
async fn an_address_that_answered_as_this_node_is_not_dialled_again() {
    use kimmy_cluster::{ReplicationConfig, SeedSource, replicate};

    let a = node().await;
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = proxy.local_addr().unwrap();
    let dials = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&dials);
    let target = a.addr;
    tokio::spawn(async move {
        while let Ok((mut inbound, _)) = proxy.accept().await {
            counted.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                if let Ok(mut outbound) = TcpStream::connect(target).await {
                    let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                }
            });
        }
    });

    let mut config = ReplicationConfig::new(
        vec![SeedSource::Static(vec![proxy_addr])],
        SECRET.into(),
        "127.0.0.1:1".parse().unwrap(),
    );
    config.sync_interval = Duration::from_millis(50);
    config.discovery_interval = Duration::from_millis(50);
    let looping = tokio::spawn(replicate(Arc::clone(&a.engine), config));
    tokio::time::sleep(Duration::from_secs(2)).await;
    looping.abort();
    let n = dials.load(Ordering::SeqCst);
    assert!(n >= 1, "premise: the seed was dialled");
    assert!(n <= 2, "the address that answered as this node was dialled {n} times in 2 s");
}

/// An address that answered as this node is dialled again after `self_recheck`: it
/// can come to name another node (a service or load-balancer address whose
/// backends changed, a copy of a data directory fixed and restarted with a new
/// id). Here the proxy in front of the seed first forwards to the node itself, and
/// later to a different one, whose data must then be pulled.
#[tokio::test]
async fn an_address_that_answered_as_this_node_is_dialled_again_after_the_recheck() {
    use kimmy_cluster::{ReplicationConfig, SeedSource, replicate};

    let a = node().await;
    let b = node().await;
    let meta = b.engine.create_collection("shop", "orders").unwrap();
    b.engine.insert(&meta, doc! { "_id": "from-b" }).unwrap();

    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = proxy.local_addr().unwrap();
    let target = Arc::new(std::sync::Mutex::new(a.addr));
    let pointed = Arc::clone(&target);
    tokio::spawn(async move {
        while let Ok((mut inbound, _)) = proxy.accept().await {
            let to = *pointed.lock().unwrap();
            tokio::spawn(async move {
                if let Ok(mut outbound) = TcpStream::connect(to).await {
                    let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                }
            });
        }
    });

    let mut config = ReplicationConfig::new(
        vec![SeedSource::Static(vec![proxy_addr])],
        SECRET.into(),
        "127.0.0.1:1".parse().unwrap(),
    );
    config.sync_interval = Duration::from_millis(50);
    config.discovery_interval = Duration::from_millis(50);
    config.self_recheck = Duration::from_millis(400);
    let looping = tokio::spawn(replicate(Arc::clone(&a.engine), config));

    // It reaches itself first, and nothing is pulled.
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert!(a.engine.get_collection("shop", "orders").is_err(), "premise: nothing from b yet");

    // The address now names a different node.
    *target.lock().unwrap() = b.addr;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(held) = a.engine.get_collection("shop", "orders")
            && a.engine.get(&held, &DocId::String("from-b".into())).unwrap().is_some()
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the address that had answered as this node was never dialled again"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    looping.abort();
}

// ---------------------------------------------------------------------------
// An epoch's start HLC and a clock behind it
// ---------------------------------------------------------------------------

/// The peers of the test below: their clocks, as the clock bound reads them, are where the writer's clock is, an hour
/// and a minute past this machine's. The writer is the one whose clock is behind its epoch's start; a peer whose clock
/// is not there refuses its writes until due, which is the bound and not what that test is about.
const HOUR_AHEAD_MS: i64 = 3_660_000;

/// A member whose epoch was minted at T, reopened on a clock behind T with nothing written under
/// it: the epoch row a mint on a host whose clock read an hour ahead left (a data directory moved
/// to a host whose clock is behind, a boot before the clock was stepped forward, `kimmyd restore`
/// on one host and a start on another). A peer that never witnessed the origin asks for it from T
/// (`behind`'s start-HLC rule), and a push serves from there too, so a write stamped below T is
/// neither pulled nor pushed, and the peer still comes to witness the origin through it: write
/// concern would confirm a write the peer never received.
#[tokio::test]
async fn a_write_on_a_clock_behind_its_epochs_start_is_pulled_and_confirmed_only_once_held() {
    let writer = node().await;
    // behind the epoch's start by less than the clock bound: a member that leads by more refuses schema changes
    let start = Hlc::new(kimmy_storage::engine::physical_now_ms() + 100_000, 0);
    let epoch = Epoch::new(start, [7; 8]);
    writer.engine.set_epoch_row_for_test(epoch);
    let writer = writer.restart().await;
    assert_eq!(writer.engine.epoch(), epoch, "the restart reads the epoch back");
    let meta = writer.engine.create_collection("shop", "orders").unwrap();
    writer.engine.insert(&meta, doc! { "_id": 1 }).unwrap();
    let origin = writer.engine.origin();
    let stamp = kimmy_core::Stamp::new(
        writer.engine.version_vector().unwrap().get(origin),
        origin.node,
        origin.epoch,
    );
    let entry = writer.engine.oplog_entry(&stamp).unwrap().expect("the insert");
    let held = |node: &Node| {
        node.engine
            .get_collection("shop", "orders")
            .ok()
            .and_then(|c| node.engine.get(&c, &DocId::Int64(1)).unwrap())
            .is_some()
    };

    // A push to a peer that has never heard of the origin: confirmed only once it holds the write.
    let pushed_to = node().await;
    pushed_to.engine.set_clock_offset_for_tests(HOUR_AHEAD_MS);
    let (pushed, windows) = confirm(&writer, &pushed_to, &entry).await;
    let pushed_held = held(&pushed_to);

    // A pull: the peer asks from the epoch's start and must be handed the write. Then write
    // concern against that peer: it witnesses the origin through the write, so a confirmation
    // is only right if it holds it.
    let puller = node().await;
    puller.engine.set_clock_offset_for_tests(HOUR_AHEAD_MS);
    let outcome = sync_once(&puller.engine, writer.addr, SECRET, None).await.unwrap();
    let pulled = held(&puller);
    let witnessed = puller.engine.witnessed_vector().unwrap().get(origin);
    let (after_pull, _) = confirm(&writer, &puller, &entry).await;
    let pulled_then_held = held(&puller);

    let seen = format!(
        "write {:?} under an epoch starting at {start:?}; push: {pushed:?}, held {pushed_held}, \
         windows {windows:?}; pull: {outcome:?}, held {pulled}, witnessed through {witnessed:?}; \
         confirm after the pull: {after_pull:?}, held {pulled_then_held}",
        entry.stamp.hlc
    );
    assert!(entry.stamp.hlc >= start, "{seen}");
    assert_eq!(pushed, kimmy_cluster::Resolution::Confirmed, "{seen}");
    assert!(pushed_held, "{seen}");
    assert!(!outcome.truncated && pulled, "{seen}");
    assert_eq!(after_pull, kimmy_cluster::Resolution::Confirmed, "{seen}");
    assert!(pulled_then_held, "a confirmed write is on the peer: {seen}");
}

// ---------------------------------------------------------------------------
// A member that lost writes it made, and a member that fell behind the horizon
// (ADR-202)
// ---------------------------------------------------------------------------

/// A member whose store is a backup taken before `lost` of its writes, with a
/// peer that holds all of them: the shape of a volume restored from a backup, or
/// of a crash that forgot a tail a peer had already pulled.
struct LostTail {
    /// The peer, holding every write.
    peer: Node,
    /// Another peer, which pulled from the writer only up to the backup: it holds
    /// nothing of the tail.
    behind: Node,
    /// The member with the same identity as the writer, from the backup.
    restored: Node,
    /// The origin the member wrote under before the loss: the restore gives it a new epoch, and
    /// what it lost stays owed under this one.
    old: kimmy_core::Origin,
    /// The collection the writes went to, on the restored member.
    documents: u64,
    lost: u64,
}

/// `kept` writes in the backup, `lost` written after it and pulled by the peer.
/// `startup_write` makes the restored member write once before its first contact,
/// as a node does at start (its topology record), at a stamp above the lost ones.
async fn lost_tail(kept: u64, lost: u64, startup_write: bool) -> LostTail {
    let writer = node().await;
    let peer = node().await;
    let behind = node().await;
    let meta = writer.engine.create_collection("shop", "orders").unwrap();
    let batch = |from: u64, to: u64| (from as i64..to as i64).map(|i| doc! { "_id": i }).collect();
    writer.engine.insert_many(&meta, batch(0, kept)).unwrap();
    let mut backup = Vec::new();
    writer.engine.backup_to(&mut backup, kimmy_storage::WalkScope::Request).unwrap();
    sync_once(&behind.engine, writer.addr, SECRET, None).await.unwrap();
    writer.engine.insert_many(&meta, batch(kept, kept + lost)).unwrap();
    // The peer pulls every write, the lost ones included, window by window.
    let mut rounds_pulled = 0;
    while !peer.engine.version_vector().unwrap().covers(&writer.engine.version_vector().unwrap()) {
        // 12 = 4 x 3, the most measured
        kimmy_storage::test_pull::rounds(
            &mut rounds_pulled,
            12,
            sync_once(&peer.engine, writer.addr, SECRET, None).await.unwrap(),
        );
    }

    let old = writer.engine.origin();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    kimmy_storage::backup::restore(&path, &mut backup.as_slice()).unwrap();
    let engine = Arc::new(Engine::open(&path).unwrap());
    assert_eq!(engine.node_id(), writer.engine.node_id(), "the identity comes back with it");
    assert_ne!(engine.origin(), old, "and the restore took a new epoch");
    writer.serving.abort();
    drop(writer);
    let (addr, serving, pushed) = listen(&engine, SECRET).await;
    let restored = Node { engine, addr, serving, pushed, path, _dir: dir };
    if startup_write {
        let meta = restored.engine.create_collection("shop", "startup").unwrap();
        restored.engine.insert(&meta, doc! { "_id": "registered" }).unwrap();
    }
    LostTail { peer, behind, restored, old, documents: kept + lost, lost }
}

fn marker_in(dir: &tempfile::TempDir) -> Arc<kimmy_cluster::catchup::CatchUp> {
    kimmy_cluster::catchup::CatchUp::open(dir.path(), Duration::from_secs(120))
}

/// One round of the restored member against the peer, with the marker handed to
/// the round as the replication loop hands it.
async fn round_with(
    member: &Node,
    peer: &Node,
    catch_up: &Arc<kimmy_cluster::catchup::CatchUp>,
) -> kimmy_storage::SyncOutcome {
    let mut stalls = kimmy_cluster::transport::PeerStalls::new();
    stalls.set_catch_up(Some(Arc::clone(catch_up)));
    kimmy_cluster::transport::sync_once_with(&member.engine, peer.addr, SECRET, None, &mut stalls)
        .await
        .unwrap()
}

/// The ordinary pull now recovers the lost tail by itself (the new truth under
/// epochs): the restored member writes under a new epoch, a new origin, so its
/// coverage of the old origin stays at the backup's position, and the peer holds
/// the tail above it. No replay is armed, and nothing marks the member.
///
/// The round is handed a catch-up state, as the replication loop hands it, that is
/// not armed: the round's own-origin replay runs only on an armed state, and the
/// replay is what marks a member `restored` on finding the tail. So the last check
/// fails if the ordinary round marks the member, or runs the replay unarmed (shown
/// by deleting the `replay_armed()` guard in `sync_round`: the replay asks
/// from the bottom, finds the lost tail and marks the member).
#[tokio::test]
async fn an_ordinary_pull_recovers_the_tail_a_restore_lost_and_marks_nothing() {
    let scenario = lost_tail(2, 3, true).await;
    let restored = &scenario.restored.engine;
    let orders = restored.get_collection("shop", "orders").unwrap();
    assert_eq!(
        restored.count(&orders, kimmy_storage::WalkScope::Request).unwrap(),
        2,
        "premise: the backup lacks the tail"
    );
    let held = restored.version_vector().unwrap();
    let peer = scenario.peer.engine.version_vector().unwrap();
    assert!(
        peer.get(scenario.old) > held.get(scenario.old),
        "premise: the peer holds the old origin above the restored member"
    );
    assert!(
        held.get(restored.origin()) > peer.get(scenario.old),
        "premise: the restored member's own newest stamp (the new origin) is past the tail, \
         which under node-only keying would have hidden it"
    );

    let control_dir = tempfile::tempdir().unwrap();
    let control = marker_in(&control_dir);
    assert!(!control.replay_armed() && !control.is_set(), "premise: handed in, not armed");
    round_with(&scenario.restored, &scenario.peer, &control).await;
    assert_eq!(
        restored.count(&orders, kimmy_storage::WalkScope::Request).unwrap(),
        scenario.documents,
        "the ordinary pull fetched the {} lost writes",
        scenario.lost
    );
    assert_eq!(
        restored.version_vector().unwrap().get(scenario.old),
        peer.get(scenario.old),
        "and they are covered under the old origin"
    );
    assert!(
        !control.is_set(),
        "the ordinary round marks nothing, and an unarmed replay does not run: {:?}",
        control.reason()
    );
}

/// What the replay still gives that the ordinary pull does not: it finds the writes
/// this member made and no longer holds **by node, across epochs** (they sit in the
/// old epoch, not the one this run writes under), marks the member `restored`
/// until it has caught up, and reads them back, though its own startup write put
/// its vector past them.
#[tokio::test]
async fn writes_this_member_made_and_lost_are_found_marked_restored_and_read_back() {
    let scenario = lost_tail(2, 3, true).await;
    let marker_dir = tempfile::tempdir().unwrap();
    let catch_up = marker_in(&marker_dir);
    catch_up.arm_replay(scenario.restored.engine.own_position_at_open(), None).unwrap();
    let orders = scenario.restored.engine.get_collection("shop", "orders").unwrap();
    assert_eq!(
        scenario.restored.engine.count(&orders, kimmy_storage::WalkScope::Request).unwrap(),
        2,
        "premise: the backup lacks the tail"
    );
    assert_ne!(
        scenario.restored.engine.origin(),
        scenario.old,
        "premise: the lost writes are in the old epoch, not the one this run writes under"
    );
    assert!(!catch_up.is_set(), "premise: nothing has marked the member yet");

    round_with(&scenario.restored, &scenario.peer, &catch_up).await;
    assert_eq!(
        catch_up.reason(),
        Some(kimmy_cluster::CatchUpReason::Restored),
        "the replay found writes it made and lost, and marked the member"
    );
    assert!(
        catch_up.replay_answered(scenario.peer.engine.node_id()),
        "the peer has answered the replay"
    );
    assert_eq!(
        scenario.restored.engine.count(&orders, kimmy_storage::WalkScope::Request).unwrap(),
        scenario.documents,
        "the {} lost writes are back",
        scenario.lost
    );
}

/// The control: a member that lost nothing finds nothing, however much of its
/// own origin the peer holds (its startup write among it). A plain restart never
/// marks itself.
#[tokio::test]
async fn a_member_that_lost_nothing_does_not_mark_itself() {
    let scenario = lost_tail(3, 0, true).await;
    // The peer has pulled this member's startup write, so it holds stamps of this
    // member's origin above the position the store had at open.
    sync_once(&scenario.peer.engine, scenario.restored.addr, SECRET, None).await.unwrap();
    assert!(
        scenario.peer.engine.version_vector().unwrap().get(scenario.restored.engine.origin())
            > scenario.restored.engine.own_position_at_open(),
        "premise: the peer holds this run's own writes"
    );
    let marker_dir = tempfile::tempdir().unwrap();
    let catch_up = marker_in(&marker_dir);
    catch_up.arm_replay(scenario.restored.engine.own_position_at_open(), None).unwrap();
    round_with(&scenario.restored, &scenario.peer, &catch_up).await;
    assert!(!catch_up.is_set(), "a plain restart is not a loss: {catch_up:?}");
    assert!(catch_up.replay_answered(scenario.peer.engine.node_id()), "and the replay is done");
}

/// After a rollback the wall clock can sit behind the writes that were lost. The
/// replay moves the local clock past every stamp it reads, so a write made from
/// then on is stamped above the lost ones, whatever the wall clock says.
#[tokio::test]
async fn the_replay_moves_the_clock_past_the_lost_writes() {
    let writer = node().await;
    let peer = node().await;
    let meta = writer.engine.create_collection("shop", "orders").unwrap();
    writer.engine.insert(&meta, doc! { "_id": 0 }).unwrap();
    let mut backup = Vec::new();
    writer.engine.backup_to(&mut backup, kimmy_storage::WalkScope::Request).unwrap();
    sync_once(&peer.engine, writer.addr, SECRET, None).await.unwrap();
    // A write this member made ahead of the clock it will restart with (inside the clock bound, which holds every replicated stamp).
    let ahead = kimmy_storage::physical_now_ms() + 100_000;
    let lost = kimmy_core::OplogEntry {
        stamp: kimmy_core::Stamp::new(
            Hlc::new(ahead, 0),
            writer.engine.node_id(),
            writer.engine.epoch(),
        ),
        kind: kimmy_core::OpKind::Insert,
        collection: meta.id,
        doc_id: Some(DocId::String("99".into())),
        body: Some(bson::serialize_to_vec(&doc! { "_id": "99" }).unwrap()),
        meta: None,
    };
    peer.engine.apply_batch(std::slice::from_ref(&lost)).unwrap();

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    kimmy_storage::backup::restore(&path, &mut backup.as_slice()).unwrap();
    let engine = Arc::new(Engine::open(&path).unwrap());
    writer.serving.abort();
    let (addr, serving, pushed) = listen(&engine, SECRET).await;
    let restored = Node { engine, addr, serving, pushed, path, _dir: dir };
    let here = restored.engine.get_collection("shop", "orders").unwrap();
    restored.engine.insert(&here, doc! { "_id": "startup" }).unwrap();

    let marker_dir = tempfile::tempdir().unwrap();
    let catch_up = marker_in(&marker_dir);
    catch_up.arm_replay(restored.engine.own_position_at_open(), None).unwrap();
    round_with(&restored, &peer, &catch_up).await;
    assert_eq!(catch_up.reason(), Some(kimmy_cluster::CatchUpReason::Restored));

    restored.engine.insert(&here, doc! { "_id": "after" }).unwrap();
    let mine = restored.engine.version_vector().unwrap().get(restored.engine.origin());
    assert!(
        mine > lost.stamp.hlc,
        "a write after the replay is stamped above the lost one: {mine:?} against {:?}",
        lost.stamp.hlc
    );
}

/// A peer that cannot serve this member's origin from where the replay asks (it
/// has collected that history) answers `BeyondHorizon`, which says nothing of what
/// it holds: the replay is not answered by it, and is asked again next round. It
/// is never silently finished.
#[tokio::test]
async fn a_replay_the_peer_answers_with_a_horizon_is_not_answered() {
    let scenario = lost_tail(2, 3, true).await;
    scenario
        .peer
        .engine
        .collect_garbage_at(
            kimmy_storage::physical_now_ms() + 1_000_000_000,
            kimmy_storage::RetentionPolicy::new(0, u64::MAX),
        )
        .unwrap();
    let marker_dir = tempfile::tempdir().unwrap();
    let catch_up = marker_in(&marker_dir);
    catch_up.arm_replay(scenario.restored.engine.own_position_at_open(), None).unwrap();
    for _ in 0..2 {
        round_with(&scenario.restored, &scenario.peer, &catch_up).await;
        assert!(
            !catch_up.replay_answered(scenario.peer.engine.node_id()),
            "a horizon is not an answer to the replay"
        );
    }
    assert_eq!(
        catch_up.replay_beyond_horizon(scenario.peer.engine.node_id(), std::time::Instant::now()),
        kimmy_cluster::catchup::Horizon::Again,
        "and it was reported the first time"
    );
}

/// A peer that answers a horizon for ever, because its retention differs from this
/// member's, is given up on after the wait: the replay stops asking it, it counts
/// as settled, and the floor goes once nothing else is owed.
#[tokio::test]
async fn a_peer_that_answers_a_horizon_for_the_whole_wait_is_given_up_on() {
    let scenario = lost_tail(2, 3, true).await;
    scenario
        .peer
        .engine
        .collect_garbage_at(
            kimmy_storage::physical_now_ms() + 1_000_000_000,
            kimmy_storage::RetentionPolicy::new(0, u64::MAX),
        )
        .unwrap();
    let marker_dir = tempfile::tempdir().unwrap();
    let catch_up =
        kimmy_cluster::catchup::CatchUp::open(marker_dir.path(), Duration::from_millis(300));
    catch_up.arm_replay(scenario.restored.engine.own_position_at_open(), None).unwrap();
    let peer = scenario.peer.engine.node_id();
    let me = scenario.restored.engine.node_id();
    round_with(&scenario.restored, &scenario.peer, &catch_up).await;
    assert!(!catch_up.replay_answered(peer), "not yet: one horizon is not the wait");
    tokio::time::sleep(Duration::from_millis(400)).await;
    round_with(&scenario.restored, &scenario.peer, &catch_up).await;
    assert!(catch_up.replay_answered(peer), "a horizon for the whole wait is given up on");

    let members = kimmy_cluster::Members::default();
    members.insert_for_test(scenario.peer.addr, peer);
    let reached = [kimmy_cluster::catchup::Reached {
        node: peer,
        servable: scenario.peer.engine.version_vector().unwrap(),
        witnessed: kimmy_core::VersionVector::new(),
        facts: None,
    }];
    catch_up.replay_note_members(&kimmy_cluster::catchup::ReplayTick {
        me,
        members: Some(&members),
        reached: &reached,
        expected_members: None,
        now: std::time::Instant::now(),
    });
    catch_up.replay_settle();
    assert!(!catch_up.replay_armed(), "nothing else is owed");
    assert_eq!(
        kimmy_cluster::catchup::replay_floor_on_disk(marker_dir.path()),
        None,
        "and the floor goes"
    );
}

/// A peer that took a snapshot of everything the lost-tail scenario's peer held, so
/// that it holds the restored member's own origin as state and no entries (ADR-224).
async fn a_peer_with_a_hole_at_the_restored_members_origin(scenario: &LostTail) -> Node {
    age_out_fully(&scenario.peer.engine);
    let hole = node().await;
    sync_once(&hole.engine, scenario.peer.addr, SECRET, None).await.unwrap();
    // The lost writes sit in the OLD epoch (the restored member writes under a new
    // one), so the premise is read there: under the new origin both sides are zero.
    let peer_holds = scenario.peer.engine.version_vector().unwrap().get(scenario.old);
    assert!(peer_holds > Hlc::ZERO, "premise: the peer holds the member's old-epoch writes");
    assert_eq!(
        hole.engine.state_held().unwrap().get(scenario.old),
        peer_holds,
        "premise: its hole reaches the restored member's newest lost write"
    );
    hole
}

/// The replay asks a peer for this member's own origin from the floor. A peer whose
/// hole lies over that span cannot say what it holds of it, and answers
/// `BeyondHorizon` as it would for retention: the replay is not answered, it is asked
/// again, and the refusing side counts it as the hole's (the asking side cannot tell).
#[tokio::test]
async fn a_replay_the_peer_refuses_for_a_hole_is_not_answered_and_is_counted_as_one() {
    let scenario = lost_tail(2, 3, true).await;
    let hole = a_peer_with_a_hole_at_the_restored_members_origin(&scenario).await;
    let marker_dir = tempfile::tempdir().unwrap();
    let catch_up = marker_in(&marker_dir);
    catch_up.arm_replay(scenario.restored.engine.own_position_at_open(), None).unwrap();
    for _ in 0..2 {
        round_with(&scenario.restored, &hole, &catch_up).await;
        assert!(
            !catch_up.replay_answered(hole.engine.node_id()),
            "a refusal is not an answer to the replay"
        );
    }
    assert!(
        hole.engine.state_held_refusals() >= 2,
        "and the peer says it was its hole: {}",
        hole.engine.state_held_refusals()
    );
}

/// A peer that refuses the replay for a hole for the whole wait is given up on, as
/// one that does for retention is: the replay terminates.
#[tokio::test]
async fn a_peer_that_refuses_the_replay_for_a_hole_for_the_whole_wait_is_given_up_on() {
    let scenario = lost_tail(2, 3, true).await;
    let hole = a_peer_with_a_hole_at_the_restored_members_origin(&scenario).await;
    let marker_dir = tempfile::tempdir().unwrap();
    let catch_up =
        kimmy_cluster::catchup::CatchUp::open(marker_dir.path(), Duration::from_millis(300));
    catch_up.arm_replay(scenario.restored.engine.own_position_at_open(), None).unwrap();
    let peer = hole.engine.node_id();
    round_with(&scenario.restored, &hole, &catch_up).await;
    assert!(!catch_up.replay_answered(peer), "not yet: one refusal is not the wait");
    tokio::time::sleep(Duration::from_millis(400)).await;
    round_with(&scenario.restored, &hole, &catch_up).await;
    assert!(catch_up.replay_answered(peer), "a refusal for the whole wait is given up on");
}

/// A floor an earlier start left, older than every peer's oplog, is clamped to
/// what the peers keep, so a newer loss is still read back and marked. Without the
/// clamp the same floor is answered `BeyondHorizon` and the loss is never seen.
///
/// **The clamp is `now - retention` on the real clock, so what it can read back
/// is what was written within the retention of the last round.** The loss here is
/// the writes made after the backup, and they are read back only while they are
/// newer than the clamp. The test used to make them, then sync the peer, restore
/// the backup, open the restored store and listen on it before the first round:
/// on a loaded host the steps between the writes and the last round took longer
/// than the retention of 3 s, the clamp passed the writes, and the replay read
/// back 4 rows of 7. A host stall in the same steps did the same. Nothing the
/// clamp does was wrong; the writes had aged out of what it is for. The restore,
/// the open, the listener and the arming now come *before* the writes, so the
/// time between them and the last round is the peer's sync and three rounds,
/// and the retention is 5 s, which a host has to stall for in that stretch to
/// age the writes out. A run that does so says how long it took.
///
/// **That stretch still lost the race under a full parallel run** (9.7 s between
/// the writes and the last round, on 2026-12-04): the retention is also how long
/// the test sleeps to age the first writes out of the peer's oplog, so it cannot
/// grow freely. The loss is now stamped a minute ahead of the real clock instead:
/// the writer's logical clock is led past it (`advance_clock_past`, as a member
/// leads its own startup write past lost ones), so the clamp passes the loss only
/// after the lead and the retention, 65 s, not after 5 s. The lead stays far inside
/// the skew bound (300 s), and everything that makes the floor stale (the first
/// writes, the peer's collection, the backup, the restore, the arming) comes before
/// it, on the real clock.
#[tokio::test]
async fn a_floor_older_than_the_peers_oplog_still_reads_back_a_newer_loss() {
    let retention = Duration::from_secs(5);
    let writer = node().await;
    let peer = node().await;
    let meta = writer.engine.create_collection("shop", "orders").unwrap();
    writer.engine.insert_many(&meta, (0..2i64).map(|i| doc! { "_id": i }).collect()).unwrap();
    let old_floor = writer.engine.version_vector().unwrap().get(writer.engine.origin());
    writer.engine.insert_many(&meta, (2..4i64).map(|i| doc! { "_id": i }).collect()).unwrap();
    let mut rounds_pulled = 0;
    while !peer.engine.version_vector().unwrap().covers(&writer.engine.version_vector().unwrap()) {
        kimmy_storage::test_pull::rounds(
            &mut rounds_pulled,
            8,
            sync_once(&peer.engine, writer.addr, SECRET, None).await.unwrap(),
        );
    }
    // Time passes, and the peer's retention collects what it holds so far.
    tokio::time::sleep(retention + Duration::from_millis(400)).await;
    peer.engine
        .collect_garbage_at(
            kimmy_storage::physical_now_ms(),
            kimmy_storage::RetentionPolicy::new(retention.as_secs(), u64::MAX),
        )
        .unwrap();
    let mut backup = Vec::new();
    writer.engine.backup_to(&mut backup, kimmy_storage::WalkScope::Request).unwrap();

    // The restored member, open and listening, before the loss is made: the
    // loss is what the writer writes next, and what ages is its time to the
    // last round.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    kimmy_storage::backup::restore(&path, &mut backup.as_slice()).unwrap();
    let engine = Arc::new(Engine::open(&path).unwrap());
    let position = engine.own_position_at_open();
    let (addr, serving, pushed) = listen(&engine, SECRET).await;
    let restored = Node { engine, addr, serving, pushed, path, _dir: dir };
    let startup = restored.engine.create_collection("shop", "startup").unwrap();
    restored.engine.insert(&startup, doc! { "_id": "registered" }).unwrap();

    let marker_dir = tempfile::tempdir().unwrap();
    kimmy_cluster::catchup::write_replay_floor(marker_dir.path(), old_floor).unwrap();
    let catch_up = marker_in(&marker_dir);
    catch_up.arm_replay(position, Some(retention)).unwrap();
    assert!(catch_up.replay_floor() > old_floor, "the floor is clamped past the stale one");

    // The loss: writes the backup does not hold, which the peer syncs, stamped
    // LOSS_LEAD_MS ahead of the real clock, so the clamp (`now - retention`, on the
    // process clock) passes it only after LOSS_LEAD_MS and the retention of real
    // time, not after the retention.
    const LOSS_LEAD_MS: u64 = 60_000;
    let origin = writer.engine.origin();
    let lead = Hlc::new(kimmy_storage::physical_now_ms() + LOSS_LEAD_MS, 0);
    writer.engine.advance_clock_past(&kimmy_core::Stamp::new(lead, origin.node, origin.epoch));
    let written = std::time::Instant::now();
    writer.engine.insert_many(&meta, (4..7i64).map(|i| doc! { "_id": i }).collect()).unwrap();
    assert!(
        writer.engine.version_vector().unwrap().get(origin).wall_ms >= lead.wall_ms,
        "premise: the loss is stamped {LOSS_LEAD_MS} ms ahead"
    );
    let mut rounds_pulled = 0;
    while !peer.engine.version_vector().unwrap().covers(&writer.engine.version_vector().unwrap()) {
        kimmy_storage::test_pull::rounds(
            &mut rounds_pulled,
            8,
            sync_once(&peer.engine, writer.addr, SECRET, None).await.unwrap(),
        );
    }
    writer.serving.abort();
    for _ in 0..3 {
        round_with(&restored, &peer, &catch_up).await;
    }
    let orders = restored.engine.get_collection("shop", "orders").unwrap();
    assert_eq!(
        restored.engine.count(&orders, kimmy_storage::WalkScope::Request).unwrap(),
        7,
        "the writes made after the backup are read back ({:?} between the writes and the last \
         round, against a retention of {retention:?}, which is how long the clamp reads back, \
         and a loss stamped {:?} ahead)",
        written.elapsed(),
        Duration::from_millis(LOSS_LEAD_MS)
    );
    // The count alone does not say the replay did it: the restored member's own
    // vector is below the loss here, so an ordinary pull serves the same rows.
    // The mark is the replay's, and it is not set once the writes have aged out
    // of the clamp, so a failure here carries the same elapsed time.
    assert_eq!(
        catch_up.reason(),
        Some(kimmy_cluster::CatchUpReason::Restored),
        "the replay marked the member ({:?} between the writes and the last round, against a \
         retention of {retention:?} and a loss stamped {:?} ahead)",
        written.elapsed(),
        Duration::from_millis(LOSS_LEAD_MS)
    );
}

/// The behind peer first, then the one that holds the tail: with both live, the
/// marker never reads clear on the strength of the first. It clears only after
/// the second has answered and the tail is back.
#[tokio::test]
async fn a_live_peer_that_holds_the_tail_holds_the_clear_until_it_has_answered() {
    use kimmy_cluster::catchup::{Decision, Reached, Tick};
    let scenario = lost_tail(2, 3, true).await;
    let marker_dir = tempfile::tempdir().unwrap();
    kimmy_cluster::catchup::write_marker(marker_dir.path(), kimmy_cluster::CatchUpReason::Restored)
        .unwrap();
    let catch_up = marker_in(&marker_dir);
    catch_up.arm_replay(scenario.restored.engine.own_position_at_open(), None).unwrap();
    let me = scenario.restored.engine.node_id();
    let live: std::collections::BTreeSet<_> =
        [scenario.behind.engine.node_id(), scenario.peer.engine.node_id(), me].into();
    let judge = |reached: &[&Node]| {
        let reached: Vec<Reached> = reached
            .iter()
            .map(|peer| Reached {
                node: peer.engine.node_id(),
                servable: peer.engine.version_vector().unwrap(),
                witnessed: kimmy_core::VersionVector::new(),
                facts: None,
            })
            .collect();
        let mine = scenario.restored.engine.witnessed_vector().unwrap();
        let servable = scenario.restored.engine.version_vector().unwrap();
        catch_up.evaluate(&Tick {
            me,
            reached: &reached,
            mine_witnessed: &mine,
            mine_servable: &servable,
            snapshot_pending: false,
            stalled: &[],
            live: Some(&live),
            expected_members: None,
            now: std::time::Instant::now(),
            since: catch_up.marks_seen(),
            level: None,
        })
    };

    round_with(&scenario.restored, &scenario.behind, &catch_up).await;
    assert!(catch_up.replay_answered(scenario.behind.engine.node_id()));
    assert_eq!(judge(&[&scenario.behind]), Decision::Kept, "the live peer ahead has not answered");
    assert!(catch_up.is_set(), "still gated: it never reads none");

    round_with(&scenario.restored, &scenario.peer, &catch_up).await;
    assert_eq!(catch_up.reason(), Some(kimmy_cluster::CatchUpReason::Restored));
    assert_eq!(judge(&[&scenario.behind, &scenario.peer]), Decision::Cleared("dominance"));
}

/// ADR-212: A restored member whose only holder of the lost writes is
/// listed live and not reached (its cluster port filtered, say) serves as
/// `unknown (owed)` past the holder's hold, naming it, where it used to clear by
/// dominance against the peer that is behind. The first round with the holder
/// proves the loss and gates the member again, the writes are read back, and a
/// covering tick clears it.
#[tokio::test]
async fn a_restored_member_owed_by_a_live_holder_serves_as_unknown_until_it_answers() {
    use kimmy_cluster::catchup::{Decision, Reached, ReplayTick, Tick, UnknownCause};
    let scenario = lost_tail(2, 3, true).await;
    let marker_dir = tempfile::tempdir().unwrap();
    kimmy_cluster::catchup::write_marker(marker_dir.path(), kimmy_cluster::CatchUpReason::Restored)
        .unwrap();
    let catch_up = marker_in(&marker_dir);
    let t0 = std::time::Instant::now();
    catch_up.arm_replay_at(scenario.restored.engine.own_position_at_open(), None, t0).unwrap();
    let me = scenario.restored.engine.node_id();
    let (behind, holder) = (scenario.behind.engine.node_id(), scenario.peer.engine.node_id());
    let members = kimmy_cluster::Members::default();
    members.insert_for_test(scenario.behind.addr, behind);
    members.insert_for_test(scenario.peer.addr, holder);
    let live = members.node_ids();
    let judge = |reached: &[&Node], at: std::time::Instant| {
        let reached: Vec<Reached> = reached
            .iter()
            .map(|peer| Reached {
                node: peer.engine.node_id(),
                servable: peer.engine.version_vector().unwrap(),
                witnessed: kimmy_core::VersionVector::new(),
                facts: None,
            })
            .collect();
        catch_up.replay_note_members(&ReplayTick {
            me,
            members: Some(&members),
            reached: &reached,
            expected_members: None,
            now: at,
        });
        catch_up.replay_settle();
        let mine = scenario.restored.engine.witnessed_vector().unwrap();
        let servable = scenario.restored.engine.version_vector().unwrap();
        catch_up.evaluate(&Tick {
            me,
            reached: &reached,
            mine_witnessed: &mine,
            mine_servable: &servable,
            snapshot_pending: false,
            stalled: &[],
            live: Some(&live),
            expected_members: None,
            now: at,
            since: catch_up.marks_seen(),
            level: None,
        })
    };
    let secs = Duration::from_secs;

    round_with(&scenario.restored, &scenario.behind, &catch_up).await;
    assert!(catch_up.replay_answered(behind), "the peer that is behind answers: nothing lost");
    assert_eq!(judge(&[&scenario.behind], t0 + secs(5)), Decision::Kept);
    assert!(catch_up.gated(t0 + secs(5)), "the holder's hold");
    assert_eq!(judge(&[&scenario.behind], t0 + secs(130)), Decision::Kept, "no clear");
    assert_eq!(catch_up.unknown_because(t0 + secs(130)), Some(UnknownCause::OwedReplay));
    assert_eq!(catch_up.owed_members(), [holder]);

    let mut changes = catch_up.subscribe();
    changes.mark_unchanged();
    round_with(&scenario.restored, &scenario.peer, &catch_up).await;
    assert!(catch_up.gated(std::time::Instant::now()), "the proof gates the member again");
    assert!(changes.has_changed().unwrap(), "and closes its streams");
    let orders = scenario.restored.engine.get_collection("shop", "orders").unwrap();
    assert_eq!(
        scenario.restored.engine.count(&orders, kimmy_storage::WalkScope::Request).unwrap(),
        scenario.documents,
        "the lost writes are read back"
    );
    assert_eq!(
        judge(&[&scenario.behind, &scenario.peer], t0 + secs(135)),
        Decision::Cleared("dominance")
    );
}

/// A peer that answers a pull with `BeyondHorizon` and takes this member to a
/// whole-database snapshot marks it `snapshot` before the snapshot lands; a
/// repair's snapshot of one collection marks nothing.
#[tokio::test]
async fn only_a_whole_database_snapshot_marks_the_member() {
    // Whole database: a member that joins knowing nothing, below the horizon.
    let a = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    for i in 0..20i64 {
        a.engine.insert(&ca, doc! { "_id": i }).unwrap();
    }
    a.engine
        .collect_garbage_at(
            kimmy_storage::physical_now_ms() + 1_000_000_000,
            kimmy_storage::RetentionPolicy::new(0, u64::MAX),
        )
        .unwrap();
    let b = node().await;
    let marker_dir = tempfile::tempdir().unwrap();
    let catch_up = marker_in(&marker_dir);
    round_with(&b, &a, &catch_up).await;
    assert_eq!(catch_up.reason(), Some(kimmy_cluster::CatchUpReason::Snapshot));
    assert!(marker_dir.path().join(kimmy_cluster::catchup::FILE).exists());
}

/// The same handling in the replication loop, end to end: the stale member is
/// marked while the snapshot is under way, and clears once it holds what the peer
/// holds. A repair's scoped snapshot, in the same loop, never touches the marker.
#[tokio::test]
async fn a_repair_snapshot_does_not_mark_and_a_horizon_snapshot_clears_when_caught_up() {
    use kimmy_cluster::{ReplicationConfig, SeedSource, replicate};

    // A repair: B lacks a collection A holds, and asks A for that one snapshot.
    let a = node().await;
    let b = node().await;
    let base = a.engine.create_collection("shop", "base").unwrap();
    a.engine.insert(&base, doc! { "_id": "0" }).unwrap();
    sync(&a, &b).await;
    let late = a.engine.create_collection("shop", "late").unwrap();
    a.engine.insert(&base, doc! { "_id": "past-the-create" }).unwrap();
    let past = a.engine.version_vector().unwrap();
    b.engine.apply_peer_batch(&past, &[], Hlc::ZERO, true).unwrap();
    for i in 0..5 {
        a.engine.insert(&late, doc! { "_id": i }).unwrap();
    }
    let repair_dir = tempfile::tempdir().unwrap();
    let repairing = marker_in(&repair_dir);
    let changes = repairing.subscribe();
    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(vec![a.addr])], SECRET.into(), b.addr);
    config.sync_interval = Duration::from_millis(50);
    config.discovery_interval = Duration::from_millis(50);
    config.catch_up = Some(Arc::clone(&repairing));
    let looping = tokio::spawn(replicate(Arc::clone(&b.engine), config));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if b.engine
            .get_collection("shop", "late")
            .ok()
            .is_some_and(|c| b.engine.count(&c, kimmy_storage::WalkScope::Request).unwrap() == 5)
        {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "the repair never landed");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    looping.abort();
    assert_eq!(*changes.borrow(), 0, "a repair's snapshot set the catching-up marker");
    assert!(!repairing.is_set());

    // A horizon: a stale member is marked and then cleared by the loop.
    let c = node().await;
    let cc = c.engine.create_collection("shop", "orders").unwrap();
    for i in 0..20i64 {
        c.engine.insert(&cc, doc! { "_id": i }).unwrap();
    }
    c.engine
        .collect_garbage_at(
            kimmy_storage::physical_now_ms() + 1_000_000_000,
            kimmy_storage::RetentionPolicy::new(0, u64::MAX),
        )
        .unwrap();
    let d = node().await;
    let stale_dir = tempfile::tempdir().unwrap();
    let stale = marker_in(&stale_dir);
    let changes = stale.subscribe();
    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(vec![c.addr])], SECRET.into(), d.addr);
    config.sync_interval = Duration::from_millis(50);
    config.discovery_interval = Duration::from_millis(50);
    config.catch_up = Some(Arc::clone(&stale));
    let looping = tokio::spawn(replicate(Arc::clone(&d.engine), config));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while stale.is_set() || *changes.borrow() == 0 {
        assert!(tokio::time::Instant::now() < deadline, "never marked and cleared: {stale:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    looping.abort();
    assert!(*changes.borrow() >= 1, "it was marked for the snapshot");
    let held = d.engine.get_collection("shop", "orders").unwrap();
    assert_eq!(d.engine.count(&held, kimmy_storage::WalkScope::Request).unwrap(), 20);
}

/// A tail longer than one window is read back window by window, and the replay
/// is finished only at the end of it.
#[tokio::test]
async fn a_lost_tail_longer_than_a_window_is_read_back_whole() {
    let lost = kimmy_cluster::protocol::MAX_BATCH as u64 * 2 + 300;
    let scenario = lost_tail(2, lost, true).await;
    let marker_dir = tempfile::tempdir().unwrap();
    let catch_up = marker_in(&marker_dir);
    catch_up.arm_replay(scenario.restored.engine.own_position_at_open(), None).unwrap();
    round_with(&scenario.restored, &scenario.peer, &catch_up).await;
    assert_eq!(catch_up.reason(), Some(kimmy_cluster::CatchUpReason::Restored));
    assert!(catch_up.replay_answered(scenario.peer.engine.node_id()));
    let orders = scenario.restored.engine.get_collection("shop", "orders").unwrap();
    assert_eq!(
        scenario.restored.engine.count(&orders, kimmy_storage::WalkScope::Request).unwrap(),
        scenario.documents
    );
}

/// The whole lifecycle of `restored` through the replication loop: found by the
/// replay, held while the member is behind, and cleared by dominance once it holds
/// what its peer holds, the lost tail included. A member cleared before the tail
/// was back would be serving as complete a store that is not.
#[tokio::test]
async fn a_member_marked_restored_by_the_replay_clears_only_once_the_tail_is_back() {
    use kimmy_cluster::{ReplicationConfig, SeedSource, replicate};

    let scenario = lost_tail(2, 40, true).await;
    let marker_dir = tempfile::tempdir().unwrap();
    let catch_up = marker_in(&marker_dir);
    catch_up.arm_replay(scenario.restored.engine.own_position_at_open(), None).unwrap();
    let changes = catch_up.subscribe();
    let mut config = ReplicationConfig::new(
        vec![SeedSource::Static(vec![scenario.peer.addr])],
        SECRET.into(),
        scenario.restored.addr,
    );
    config.sync_interval = Duration::from_millis(50);
    config.discovery_interval = Duration::from_millis(50);
    config.catch_up = Some(Arc::clone(&catch_up));
    let looping = tokio::spawn(replicate(Arc::clone(&scenario.restored.engine), config));

    let orders = scenario.restored.engine.get_collection("shop", "orders").unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while *changes.borrow() == 0
        || catch_up.is_set()
        || !catch_up.replay_answered(scenario.peer.engine.node_id())
    {
        assert!(tokio::time::Instant::now() < deadline, "never marked and cleared: {catch_up:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    looping.abort();
    assert_eq!(
        scenario.restored.engine.count(&orders, kimmy_storage::WalkScope::Request).unwrap(),
        scenario.documents,
        "cleared before the tail was back"
    );
}

/// A peer that holds nothing of the member's origin above the position the store
/// had at open has nothing to replay: the replay is answered without a request.
/// (No startup write here, so the peer's highest stamp of the member's origin is
/// exactly where the store stood.)
#[tokio::test]
async fn a_peer_that_holds_nothing_more_of_this_members_origin_answers_the_replay_at_once() {
    let scenario = lost_tail(3, 0, false).await;
    let marker_dir = tempfile::tempdir().unwrap();
    let catch_up = marker_in(&marker_dir);
    catch_up.arm_replay(scenario.restored.engine.own_position_at_open(), None).unwrap();
    assert_eq!(
        scenario.peer.engine.version_vector().unwrap().get(scenario.old),
        scenario.restored.engine.own_position_at_open(),
        "premise: the peer holds exactly what the store held of this origin"
    );
    round_with(&scenario.restored, &scenario.peer, &catch_up).await;
    assert!(
        catch_up.replay_answered(scenario.peer.engine.node_id()),
        "nothing to ask for, so it is answered"
    );
    assert!(!catch_up.is_set());
}

/// The clock moves past every stamp the replay reads, applied or not: a lost write
/// in a collection this member does not have yet cannot be applied (the ordinary
/// machinery brings the collection), and a write made meanwhile must still be
/// stamped above it.
#[tokio::test]
async fn the_clock_passes_a_lost_write_that_cannot_be_applied_yet() {
    let scenario = lost_tail(2, 0, true).await;
    let peer_only = scenario.peer.engine.create_collection("shop", "peer_only").unwrap();
    let me = scenario.restored.engine.origin();
    // ahead of the clock, inside the clock bound (which holds every replicated stamp)
    let ahead = kimmy_storage::physical_now_ms() + 100_000;
    // A write the member made and lost sits in the epoch it was made under: the old one.
    let lost = kimmy_core::OplogEntry {
        stamp: kimmy_core::Stamp::new(Hlc::new(ahead, 0), scenario.old.node, scenario.old.epoch),
        kind: kimmy_core::OpKind::Insert,
        collection: peer_only.id,
        doc_id: Some(DocId::String("lost".into())),
        body: Some(bson::serialize_to_vec(&doc! { "_id": "lost" }).unwrap()),
        meta: None,
    };
    scenario.peer.engine.apply_batch(std::slice::from_ref(&lost)).unwrap();

    let marker_dir = tempfile::tempdir().unwrap();
    let catch_up = marker_in(&marker_dir);
    catch_up.arm_replay(scenario.restored.engine.own_position_at_open(), None).unwrap();
    round_with(&scenario.restored, &scenario.peer, &catch_up).await;
    assert_eq!(catch_up.reason(), Some(kimmy_cluster::CatchUpReason::Restored));

    let orders = scenario.restored.engine.get_collection("shop", "orders").unwrap();
    scenario.restored.engine.insert(&orders, doc! { "_id": "after" }).unwrap();
    let mine = scenario.restored.engine.version_vector().unwrap().get(me);
    assert!(
        mine > lost.stamp.hlc,
        "a write after the replay is stamped above the lost one: {mine:?}"
    );
}

/// The first run after a loss writes (a topology record, client writes) and stops
/// before it reaches a peer. The next start opens with an own-origin position past
/// the entries it lost, and asks from the floor the first start left on disk, not
/// from there. Under epochs the ordinary pull fetches the tail either way; what the
/// floor gives is the replay: without it the later start's replay has nothing to
/// ask for and the member is never marked `restored`; with it the replay reads the
/// tail back and marks.
///
/// The second half pins a **limitation**, not a wanted behaviour: with the floor
/// file lost and a write already made under the new epoch, the loss goes unseen
/// (the data still comes back by the ordinary pull). Losing the file alone no
/// longer does this: until the new epoch has written, the open's own position is
/// the lowest over the earlier epochs (`Engine::own_position_at_open`).
#[tokio::test]
async fn a_start_that_wrote_and_stopped_before_a_peer_leaves_the_replay_its_floor() {
    let scenario = lost_tail(2, 3, true).await;
    let me = scenario.restored.engine.origin();
    let backup_position = scenario.peer.engine.version_vector().unwrap().get(scenario.old);
    assert!(backup_position > Hlc::ZERO);
    let at_open = scenario.restored.engine.own_position_at_open();
    let later = scenario.restored.engine.version_vector().unwrap().get(me);
    assert!(
        at_open < later,
        "premise: the later start's position ({later:?}) is past the first start's ({at_open:?})"
    );

    // With the floor the first start persisted, the second start reads it back.
    let dir = tempfile::tempdir().unwrap();
    let first = marker_in(&dir);
    first.arm_replay(at_open, None).unwrap();
    assert_eq!(
        kimmy_cluster::catchup::replay_floor_on_disk(dir.path()),
        Some(at_open),
        "the first start left its position as the floor on disk"
    );
    let second = kimmy_cluster::catchup::CatchUp::open(dir.path(), Duration::from_secs(120));
    second.arm_replay(later, None).unwrap();
    assert_eq!(
        second.replay_floor(),
        at_open,
        "the second start asks from the floor, not from its own later position"
    );
    round_with(&scenario.restored, &scenario.peer, &second).await;
    assert_eq!(
        second.reason(),
        Some(kimmy_cluster::CatchUpReason::Restored),
        "the replay from the floor found the tail and marked the member"
    );
    let orders = scenario.restored.engine.get_collection("shop", "orders").unwrap();
    assert_eq!(
        scenario.restored.engine.count(&orders, kimmy_storage::WalkScope::Request).unwrap(),
        scenario.documents,
        "the tail is back"
    );

    // Without a floor on disk, the later start's replay has nothing to ask for. The
    // ordinary pull still brings the tail (the new truth), and the member is never
    // marked: the loss goes unseen.
    let other = lost_tail(2, 3, true).await;
    let other_orders = other.restored.engine.get_collection("shop", "orders").unwrap();
    let other_later =
        other.restored.engine.version_vector().unwrap().get(other.restored.engine.origin());
    let forgetful_dir = tempfile::tempdir().unwrap();
    let forgetful = marker_in(&forgetful_dir);
    forgetful.arm_replay(other_later, None).unwrap();
    assert_eq!(forgetful.replay_floor(), other_later, "premise: no floor, so the later position");
    round_with(&other.restored, &other.peer, &forgetful).await;
    assert_eq!(
        other.restored.engine.count(&other_orders, kimmy_storage::WalkScope::Request).unwrap(),
        other.documents,
        "the ordinary pull brought the tail"
    );
    assert!(!forgetful.is_set(), "but from the later position the replay never marked the member");
}

/// A peer that is behind on this member's origin answers the replay with nothing,
/// and settles nothing for the peer that holds the tail: the replay runs against
/// each distinct peer, the first time it is reached.
#[tokio::test]
async fn a_peer_that_is_behind_does_not_settle_the_replay_for_the_one_that_is_ahead() {
    let scenario = lost_tail(2, 3, true).await;
    let orders = scenario.restored.engine.get_collection("shop", "orders").unwrap();
    let marker_dir = tempfile::tempdir().unwrap();
    let catch_up = marker_in(&marker_dir);
    catch_up.arm_replay(scenario.restored.engine.own_position_at_open(), None).unwrap();

    round_with(&scenario.restored, &scenario.behind, &catch_up).await;
    assert!(catch_up.replay_answered(scenario.behind.engine.node_id()));
    assert!(!catch_up.replay_answered(scenario.peer.engine.node_id()), "not the other");
    assert!(!catch_up.is_set(), "the behind peer proved nothing");

    round_with(&scenario.restored, &scenario.peer, &catch_up).await;
    assert_eq!(catch_up.reason(), Some(kimmy_cluster::CatchUpReason::Restored));
    assert_eq!(
        scenario.restored.engine.count(&orders, kimmy_storage::WalkScope::Request).unwrap(),
        scenario.documents,
        "the tail is back, though the first peer reached was behind"
    );
}

/// The 0.26.0 field sequence, over real transport and three members: the member
/// that drops the database has not received a collection a peer created, and
/// the peer's catch-up must not bring the database back (ADR-229).
#[tokio::test]
async fn a_database_dropped_by_a_member_that_was_behind_stays_dropped() {
    let a = node().await;
    let b = node().await;
    let c = node().await;
    a.engine.create_collection("shop", "orders").unwrap();
    converge(&a, &b, &c).await;

    let late = b.engine.create_collection("shop", "late").unwrap();
    b.engine.insert(&late, doc! { "_id": "x" }).unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    assert!(a.engine.drop_database("shop").unwrap(), "a still holds orders");

    converge(&a, &b, &c).await;
    for (name, member) in [("a", &a), ("b", &b), ("c", &c)] {
        assert!(
            member.engine.get_collection("shop", "late").is_err(),
            "{name} still holds shop.late"
        );
        assert!(!member.engine.database_exists("shop").unwrap(), "{name} still lists shop");
    }

    // And the database can be made again, and replicates.
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    a.engine.create_collection("shop", "fresh").unwrap();
    converge(&a, &b, &c).await;
    for (name, member) in [("b", &b), ("c", &c)] {
        assert!(member.engine.get_collection("shop", "fresh").is_ok(), "{name} lacks shop.fresh");
        assert!(member.engine.get_collection("shop", "late").is_err());
    }
}

// -- A database's drop (ADR-229) ----------------------------------------------

/// `a` holds `shop.orders`, which `m` has pulled; `m` then creates `shop.late`
/// itself, which `a` never receives; `a` drops the database. `p` catches up from
/// `a`, by snapshot or by entries, and `m` talks to `p` alone.
async fn database_dropped_after_m_made_a_collection_a_never_held(
    by_snapshot: bool,
    how: Pull,
) -> (Node, Node) {
    let (a, m, _ca) = origin_and_a_member_that_holds_it(|_, _| {}).await;
    let late = m.engine.create_collection("shop", "late").unwrap();
    m.engine.insert(&late, doc! { "_id": "x" }).unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert!(a.engine.drop_database("shop").unwrap());
    let p = p_catches_up_from(&a, by_snapshot).await;
    m_pulls_from(&m, &p, how).await;
    (a, m)
}

#[tokio::test]
async fn a_relay_member_behind_a_snapshot_caught_up_peer_is_refused_and_takes_the_tombstone_from_the_page()
 {
    // `p` can only have the drop by snapshot, so it serves `m` no entry for it,
    // and it holds a hole (ADR-224) that makes it refuse `m`'s pull. `m` takes
    // `p`'s snapshot, whose page carries the database's tombstone `p` recorded
    // from `a`'s, and buries `late`, a collection neither `a` nor `p` ever held.
    let (a, m) = database_dropped_after_m_made_a_collection_a_never_held(true, Pull::Rounds).await;
    assert!(
        m.engine.get_collection("shop", "late").is_err(),
        "m kept a collection the drop covers"
    );
    assert!(m.engine.get_collection("shop", "orders").is_err());
    assert!(!m.engine.database_exists("shop").unwrap());
    assert!(a.engine.get_collection("shop", "late").is_err(), "a never held it and still does not");
}

#[tokio::test]
async fn a_relay_member_behind_a_snapshot_caught_up_peer_buries_in_the_loop() {
    let (_a, m) = database_dropped_after_m_made_a_collection_a_never_held(true, Pull::Loop).await;
    assert!(m.engine.get_collection("shop", "late").is_err());
    assert!(!m.engine.database_exists("shop").unwrap());
}

#[tokio::test]
async fn control_the_same_database_drop_without_the_snapshot_hop() {
    // `p` catches up by entries, so `m` is served the drop's own entry.
    let (_a, m) =
        database_dropped_after_m_made_a_collection_a_never_held(false, Pull::Rounds).await;
    assert!(m.engine.get_collection("shop", "late").is_err(), "control");
    assert!(!m.engine.database_exists("shop").unwrap());
}

// ---------------------------------------------------------------------------
// Decimal128 arithmetic replicates as a post-image (ADR-252)
// ---------------------------------------------------------------------------

/// An update operator evaluated on one member arrives on another as bytes: the
/// oplog carries the whole post-image, so `$inc` is evaluated once, by the member
/// that took the request, and a peer stores what it was sent and never
/// re-evaluates. So a decimal result is the same bytes on both members, and the
/// cut digest, which hashes key and stamp, agrees.
#[tokio::test]
async fn a_decimal_inc_arrives_on_another_member_as_the_same_bytes() {
    struct Operator(kimmy_query::Update);
    impl kimmy_storage::ModifySpec for Operator {
        fn matches(&self, _: &bson::Document) -> kimmy_core::Result<bool> {
            Ok(true)
        }
        fn compare(&self, _: &bson::Document, _: &bson::Document) -> std::cmp::Ordering {
            std::cmp::Ordering::Equal
        }
        fn apply(&self, doc: &bson::Document) -> Result<Option<bson::Document>, String> {
            let mut next = doc.clone();
            kimmy_query::update::apply(&self.0, &mut next, 0).map_err(|e| e.to_string())?;
            Ok(Some(next))
        }
        fn upsert(&self) -> Option<Result<bson::Document, String>> {
            None
        }
    }
    let dec = |text: &str| bson::Bson::Decimal128(kimmy_core::decimal::parse(text).unwrap());
    let operator = |update: bson::Document| Operator(kimmy_query::update::parse(&update).unwrap());

    let a = node().await;
    let b = node().await;
    let ca = a.engine.create_collection("shop", "accounts").unwrap();
    let id = DocId::String("acct".into());
    a.engine.insert(&ca, doc! { "_id": "acct", "bal": dec("10.00"), "n": 5, "avg": 0.1 }).unwrap();
    sync(&a, &b).await;
    let cb = b.engine.get_collection("shop", "accounts").unwrap();

    let all = kimmy_storage::Candidates::Scan;
    // A decimal operand on a decimal field, an integer made a decimal, and a
    // stored double meeting a decimal operand by R1.
    let update = operator(doc! {
        "$inc": { "bal": dec("0.01"), "n": dec("0.5"), "avg": dec("1") }
    });
    let out = a.engine.modify_where(&ca, &all, &update, None).unwrap();
    assert_eq!((out.matched, out.modified), (1, 1));
    let after_a = a.engine.get(&ca, &id).unwrap().unwrap();
    assert_eq!(after_a.get("bal"), Some(&dec("10.01")));
    assert_eq!(after_a.get("n"), Some(&dec("5.5")));
    assert_eq!(after_a.get("avg"), Some(&dec("1.100000000000000005551115123125783")));

    let pulled = sync_once(&b.engine, a.addr, SECRET, None).await.unwrap();
    assert_eq!(pulled.applied, 1, "{pulled:?}");
    let after_b = b.engine.get(&cb, &id).unwrap().unwrap();
    // The same document, and for each decimal the same 16 bytes.
    assert_eq!(after_b, after_a);
    for field in ["bal", "n", "avg"] {
        let (x, y) = (after_a.get(field).unwrap(), after_b.get(field).unwrap());
        match (x, y) {
            (bson::Bson::Decimal128(x), bson::Bson::Decimal128(y)) => {
                assert_eq!(x.bytes(), y.bytes(), "{field}")
            }
            other => panic!("{field}: {other:?}"),
        }
    }
    assert_eq!(
        a.engine.document_stamp(&ca, &id).unwrap(),
        b.engine.document_stamp(&cb, &id).unwrap()
    );

    // And the members agree by digest.
    let round = probe_twice(&b, &a).await;
    assert_eq!(compared(&round, ca.id), Some(true), "{round:?}");
}

// ---------------------------------------------------------------------------
// B3: the cut digest between two live nodes
// ---------------------------------------------------------------------------

/// One probe through a `PeerStalls` that persists, as the loop's does: the first
/// contact with a peer sends the cut alone, to learn whether it answers digests,
/// and every contact after it asks in full.
async fn probe_twice(into: &Node, from: &Node) -> kimmy_storage::DigestRound {
    let mut stalls = PeerStalls::new();
    let first = sync_once_with(&into.engine, from.addr, SECRET, None, &mut stalls)
        .await
        .expect("the first contact");
    let first = first.digest.expect("the check ran, so the digest was asked");
    assert_eq!(
        first.answered,
        kimmy_storage::DigestAnswered::Probed,
        "a peer not yet known to answer digests is asked with the cut alone"
    );
    assert!(first.verdicts.is_empty());
    let second = sync_once_with(&into.engine, from.addr, SECRET, None, &mut stalls)
        .await
        .expect("the second contact");
    second.digest.expect("asked in full")
}

fn compared(round: &kimmy_storage::DigestRound, id: kimmy_core::CollectionId) -> Option<bool> {
    round.verdicts.iter().find(|v| v.collection == id).and_then(|v| match v.outcome {
        kimmy_storage::DigestOutcome::Compared { equal, .. } => Some(equal),
        kimmy_storage::DigestOutcome::Deferred(_) => None,
    })
}

#[tokio::test]
async fn converged_nodes_compare_equal_by_digest_after_the_first_contact() {
    let a = node().await;
    let b = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    for i in 0..5i64 {
        a.engine.insert(&ca, doc! { "_id": i }).unwrap();
    }
    sync(&a, &b).await;
    sync(&a, &b).await;

    let round = probe_twice(&b, &a).await;
    assert_eq!(round.answered, kimmy_storage::DigestAnswered::Answered);
    assert_eq!(compared(&round, ca.id), Some(true), "{round:?}");
}

#[tokio::test]
async fn the_digest_finds_a_lost_update_that_the_count_cannot_see() {
    let a = node().await;
    let b = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    for i in 0..5i64 {
        a.engine.insert(&ca, doc! { "_id": i, "v": 0 }).unwrap();
    }
    sync(&a, &b).await;
    sync(&a, &b).await;

    // A updates a document; B is made to believe it has witnessed the update
    // without ever applying it: the same count, the same vectors, one stale
    // document.
    a.engine.replace(&ca, &DocId::Int64(2), doc! { "_id": 2i64, "v": 1 }, false).unwrap();
    let theirs = a.engine.version_vector().unwrap();
    b.engine.apply_peer_batch(&theirs, &[], Hlc::ZERO, true).unwrap();
    assert_eq!(a.engine.count_by_id(ca.id).unwrap(), b.engine.count_by_id(ca.id).unwrap());

    let round = probe_twice(&b, &a).await;
    assert_eq!(compared(&round, ca.id), Some(false), "{round:?}");
}

#[tokio::test]
async fn a_write_the_peer_has_not_seen_is_no_finding() {
    let a = node().await;
    let b = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    for i in 0..5i64 {
        a.engine.insert(&ca, doc! { "_id": i, "v": 0 }).unwrap();
    }
    sync(&a, &b).await;
    sync(&a, &b).await;
    // A takes writes B has not pulled: a new document and an update of one B
    // holds. Neither is a divergence, and neither may be reported as one.
    a.engine.insert(&ca, doc! { "_id": 100i64 }).unwrap();
    a.engine.replace(&ca, &DocId::Int64(1), doc! { "_id": 1i64, "v": 9 }, false).unwrap();

    // A probes B, which has not pulled them: the witnessed vectors say so and
    // the cut leaves both writes out of both digests.
    let round = probe_twice(&a, &b).await;
    assert_eq!(
        compared(&round, ca.id),
        Some(true),
        "a write the peer had not processed is set aside on both sides and the rest agrees: \
         {round:?}"
    );
}

/// F1: a fault of the digest's own on the requester costs the digest and never
/// the contact. The existence and count findings of the round are reported, the
/// pull already applied is not lost to a failed round, and the failure is
/// counted (`deferred{reason="error"}`).
#[tokio::test]
async fn a_digest_fault_on_the_requester_costs_the_digest_and_not_the_contact() {
    use kimmy_cluster::transport::sync_once_with;
    for calls in [1u32, 2] {
        let a = node().await;
        let b = node().await;
        let ca = a.engine.create_collection("shop", "orders").unwrap();
        for i in 0..4i64 {
            a.engine.insert(&ca, doc! { "_id": i }).unwrap();
        }
        sync(&a, &b).await;
        sync(&a, &b).await;
        let probe = |engine: &Engine| {
            Some(DivergenceProbe {
                id: ca.id,
                mine_count: engine.count_by_id(ca.id).unwrap(),
                mine_at: None,
            })
        };
        let mut stalls = PeerStalls::new();
        // The first contact only learns that the peer answers digests.
        sync_once_with(&b.engine, a.addr, SECRET, probe(&b.engine), &mut stalls).await.unwrap();
        // The plan (calls 1) or the comparison (calls 2) fails.
        b.engine.fail_digest_probe_in_for_test(calls);
        let outcome = sync_once_with(&b.engine, a.addr, SECRET, probe(&b.engine), &mut stalls)
            .await
            .expect("a digest-only fault must not fail the contact");
        assert_eq!(outcome.divergent, Some(BTreeSet::new()), "the existence half ran: {outcome:?}");
        assert_eq!(outcome.count_probe, Some((ca.id, false)), "the count half ran: {outcome:?}");
        let round = outcome.digest.expect("the round says what happened");
        assert_eq!(round.answered, kimmy_storage::DigestAnswered::Failed, "calls {calls}");
        assert!(round.held >= 1);
        // And the next contact compares again.
        let next =
            sync_once_with(&b.engine, a.addr, SECRET, probe(&b.engine), &mut stalls).await.unwrap();
        assert_eq!(next.digest.unwrap().answered, kimmy_storage::DigestAnswered::Answered);
    }
}

/// The round reads the peer's write before the digest is asked, so this shows
/// only that a named collection compares end to end; that the name reaches the
/// peer is the transport test's (`the_request_names_the_busy_collection_...`).
#[tokio::test]
async fn the_collection_the_rotation_names_is_compared_when_it_is_busy_on_the_peer() {
    use kimmy_cluster::transport::sync_once_with;
    let a = node().await;
    let b = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    for i in 0..4i64 {
        a.engine.insert(&ca, doc! { "_id": i }).unwrap();
    }
    sync(&a, &b).await;
    sync(&a, &b).await;
    // B takes a write A has not seen: busy on B, quiet on A.
    b.engine
        .insert(&b.engine.get_collection("shop", "orders").unwrap(), doc! { "_id": 99i64 })
        .unwrap();
    let probe = Some(DivergenceProbe { id: ca.id, mine_count: None, mine_at: None });
    let mut stalls = PeerStalls::new();
    sync_once_with(&a.engine, b.addr, SECRET, probe.clone(), &mut stalls).await.unwrap();
    let outcome = sync_once_with(&a.engine, b.addr, SECRET, probe, &mut stalls).await.unwrap();
    let round = outcome.digest.expect("asked in full");
    assert_eq!(
        compared(&round, ca.id),
        Some(true),
        "named by the rotation, busy on the peer, and compared: {round:?}"
    );
}

/// F3 (M5): a responder already answering a digest probe says so, end to end,
/// and the requester reads `Busy`, not `Unanswered`.
#[tokio::test]
async fn a_responder_already_answering_says_busy_and_not_nothing() {
    use kimmy_cluster::transport::sync_once_with;
    let a = node().await;
    let b = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": 1i64 }).unwrap();
    sync(&a, &b).await;
    sync(&a, &b).await;
    let mut stalls = PeerStalls::new();
    sync_once_with(&b.engine, a.addr, SECRET, None, &mut stalls).await.unwrap();
    let held = a.engine.hold_digest_probe_for_test();
    let outcome = sync_once_with(&b.engine, a.addr, SECRET, None, &mut stalls).await.unwrap();
    let round = outcome.digest.expect("asked");
    assert_eq!(round.answered, kimmy_storage::DigestAnswered::Busy, "{round:?}");
    assert!(round.verdicts.is_empty());
    drop(held);
    let outcome = sync_once_with(&b.engine, a.addr, SECRET, None, &mut stalls).await.unwrap();
    assert_eq!(outcome.digest.unwrap().answered, kimmy_storage::DigestAnswered::Answered);
}

/// F4: the digest is asked whether or not the count probe is gated. A peer
/// that is behind this node and still advancing defers the count half; the
/// digest goes on.
#[tokio::test]
async fn the_digest_is_asked_when_the_count_half_is_gated() {
    use kimmy_cluster::transport::sync_once_with;
    let a = node().await;
    let b = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": 1i64 }).unwrap();
    sync(&a, &b).await;
    sync(&a, &b).await;
    // B writes; A, the peer, has not pulled it: A is behind B and not frozen.
    b.engine
        .insert(&b.engine.get_collection("shop", "orders").unwrap(), doc! { "_id": 2i64 })
        .unwrap();
    let probe = Some(DivergenceProbe {
        id: ca.id,
        mine_count: b.engine.count_by_id(ca.id).unwrap(),
        mine_at: Some(b.engine.witnessed_vector().unwrap()),
    });
    let mut stalls = PeerStalls::new();
    let outcome = sync_once_with(&b.engine, a.addr, SECRET, probe, &mut stalls).await.unwrap();
    assert!(outcome.count_probe_deferred, "the premise: the count half was gated: {outcome:?}");
    assert!(outcome.digest.is_some(), "the digest is asked all the same: {outcome:?}");
}

/// A collection dropped on one member and created again on another before the
/// drop replicated (the finding behind ADR-231): through the real loop on both,
/// the members end with the same documents, the divergence gauge returns to 0,
/// and the count half's repair stops. Before the late-drop sweep the counts
/// stayed 1 and 2 for good, both gauges stayed at 1, and `repair_rounds` rose
/// about every five seconds without converging anything.
#[tokio::test]
async fn a_drop_and_a_concurrent_create_converge_through_the_loop_and_the_repair_ends() {
    use kimmy_cluster::{ReplicationConfig, RoundReport, SeedSource, replicate};

    let a = node().await;
    let b = node().await;
    let on_a = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&on_a, doc! { "_id": 1i64, "from": "a" }).unwrap();
    assert!(a.engine.drop_collection("shop", "orders").unwrap());
    a.engine.finish_purges_now().unwrap();
    // The second life begins after the drop by stamp, which is the premise.
    std::thread::sleep(Duration::from_millis(5));
    let on_b = b.engine.create_collection("shop", "orders").unwrap();
    let dropped = a.engine.collection_dropped_at(on_a.id).unwrap().expect("the drop is held");
    assert!(on_b.created > dropped.hlc, "premise: the creation is after the drop");
    b.engine.insert(&on_b, doc! { "_id": 2i64, "from": "b" }).unwrap();

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<(bool, RoundReport)>();
    let mut loops = Vec::new();
    for (is_b, me, other) in [(false, &a, &b), (true, &b, &a)] {
        let mut config = ReplicationConfig::new(
            vec![SeedSource::Static(vec![other.addr])],
            SECRET.into(),
            me.addr,
        );
        config.sync_interval = Duration::from_millis(100);
        config.discovery_interval = Duration::from_millis(100);
        let tx = tx.clone();
        config.on_round = Some(Arc::new(move |report| {
            let _ = tx.send((is_b, report));
        }));
        loops.push(tokio::spawn(replicate(Arc::clone(&me.engine), config)));
    }

    // The members agree, and both loops have read it: the gauge at 0 on each,
    // with the counts equal.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut gauge = [usize::MAX; 2];
    let mut checks = [0usize; 2];
    let mut last: [Option<kimmy_cluster::RoundReport>; 2] = std::array::from_fn(|_| None);
    let mut repaired = [0usize; 2];
    let members = [("a", &a), ("b", &b)];
    loop {
        let (is_b, report) = match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(heard)) => heard,
            Ok(None) => panic!("the loops stopped reporting"),
            Err(_) => panic!(
                "the members did not converge:\n{}",
                describe_loop(&members, on_a.id, &gauge, &last, &repaired)
            ),
        };
        let i = usize::from(is_b);
        gauge[i] = report.divergent_collections;
        checks[i] += report.divergence_checks;
        repaired[i] += report.repair_rounds;
        last[i] = Some(report);
        let (ca, cb) =
            (a.engine.count_by_id(on_a.id).unwrap(), b.engine.count_by_id(on_a.id).unwrap());
        if ca == cb && gauge == [0, 0] && checks.iter().all(|c| *c >= 3) {
            assert_eq!(ca, Some(1), "document 2 only");
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the members did not converge, though the loops kept reporting:\n{}",
            describe_loop(&members, on_a.id, &gauge, &last, &repaired)
        );
    }
    // And the repair has ended: no repair round in the next stretch.
    let quiet_until = tokio::time::Instant::now() + Duration::from_secs(8);
    let mut repairs = 0usize;
    while tokio::time::Instant::now() < quiet_until {
        if let Ok(Some((_, report))) =
            tokio::time::timeout(Duration::from_millis(500), rx.recv()).await
        {
            repairs += report.repair_rounds;
            assert_eq!(report.divergent_collections, 0, "{report:?}");
        }
    }
    assert_eq!(repairs, 0, "the repair kept running after the members agreed");
    for l in loops {
        l.abort();
    }
}

/// A drop keeps the writes stamped after it (ADR-231, extended), through the
/// real loops. Case one: nobody recreated the name. D took a write after A's
/// drop; D keeps its collection with it, A has nothing to put it in, the
/// existence half sees a collection D holds and A lacks (dated above A's
/// tombstone, so a recreation), and the repair brings it back: both end with
/// the collection and the write, the gauge returns to 0 and the repair stops.
#[tokio::test]
async fn a_write_after_a_drop_brings_the_collection_back_on_every_member_and_the_repair_ends() {
    use kimmy_cluster::{ReplicationConfig, RoundReport, SeedSource, replicate};

    let a = node().await;
    let d = node().await;
    let on_a = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&on_a, doc! { "_id": 1i64 }).unwrap();
    sync(&a, &d).await;
    assert!(a.engine.drop_collection("shop", "orders").unwrap());
    a.engine.finish_purges_now().unwrap();
    // After the drop by stamp, which is the premise of the test: a write at or
    // before the drop's `Hlc` is swept, correctly, and nothing would come back.
    std::thread::sleep(Duration::from_millis(5));
    let dropped = a.engine.collection_dropped_at(on_a.id).unwrap().expect("the drop is held");
    let on_d = d.engine.get_collection("shop", "orders").unwrap();
    let (_, written) = d.engine.insert_stamped(&on_d, doc! { "_id": 3i64 }).unwrap();
    assert!(
        written.hlc > dropped.hlc,
        "premise: the write {written:?} is after the drop {dropped:?}"
    );

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<(bool, RoundReport)>();
    let mut loops = Vec::new();
    for (is_d, me, other) in [(false, &a, &d), (true, &d, &a)] {
        loops.push(tokio::spawn({
            let engine = Arc::clone(&me.engine);
            async move {
                let _ = engine.run_drop_purger().await;
            }
        }));
        let mut config = ReplicationConfig::new(
            vec![SeedSource::Static(vec![other.addr])],
            SECRET.into(),
            me.addr,
        );
        config.sync_interval = Duration::from_millis(100);
        config.discovery_interval = Duration::from_millis(100);
        let tx = tx.clone();
        config.on_round = Some(Arc::new(move |report| {
            let _ = tx.send((is_d, report));
        }));
        loops.push(tokio::spawn(replicate(Arc::clone(&me.engine), config)));
    }

    let held = |n: &Node| -> Vec<i64> {
        let Ok(c) = n.engine.get_collection("shop", "orders") else { return vec![] };
        (1..=3)
            .filter(|k| n.engine.get(&c, &kimmy_core::DocId::Int64(*k)).unwrap().is_some())
            .collect()
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let mut gauge = [usize::MAX; 2];
    let mut last: [Option<kimmy_cluster::RoundReport>; 2] = std::array::from_fn(|_| None);
    let mut repaired = [0usize; 2];
    let members = [("a", &a), ("d", &d)];
    loop {
        let (is_d, report) = match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(heard)) => heard,
            Ok(None) => panic!("the loops stopped reporting"),
            Err(_) => panic!(
                "the members did not converge:\n{}",
                describe_loop(&members, on_a.id, &gauge, &last, &repaired)
            ),
        };
        let i = usize::from(is_d);
        gauge[i] = report.divergent_collections;
        repaired[i] += report.repair_rounds;
        last[i] = Some(report);
        if held(&a) == vec![3] && held(&d) == vec![3] && gauge == [0, 0] {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the members did not converge, though the loops kept reporting:\n{}",
            describe_loop(&members, on_a.id, &gauge, &last, &repaired)
        );
    }
    let quiet_until = tokio::time::Instant::now() + Duration::from_secs(8);
    let mut repairs = 0usize;
    while tokio::time::Instant::now() < quiet_until {
        if let Ok(Some((_, report))) =
            tokio::time::timeout(Duration::from_millis(500), rx.recv()).await
        {
            repairs += report.repair_rounds;
            assert_eq!(report.divergent_collections, 0, "{report:?}");
        }
    }
    assert_eq!(repairs, 0, "the repair kept running after the members agreed");
    for l in loops {
        l.abort();
    }
}

/// Case two, the original: three members, three loops, the drop made on A, the
/// name created again on B, a write after the drop through D. All three end
/// with documents 2 and 3, the gauge returns to 0 and the repair ends.
#[tokio::test]
async fn a_drop_a_recreation_and_a_write_after_the_drop_converge_on_three_members() {
    three_members_after_a_drop(None).await;
}

/// The same, with A hearing of D's write *before* B's creation: the write
/// reaches a member that holds the drop's tombstone and not yet the collection,
/// and is set aside there. The members must still converge, because the count
/// half's repair replays from where the live life's valid history begins (the
/// floor) and not from the life's creation, which is after the write. Found by
/// a CI run that took the other order: A held {2}, B and D {2, 3}, and the
/// repair ran on for ever.
#[tokio::test]
async fn a_write_after_a_drop_that_reaches_a_member_before_the_recreation_is_still_repaired() {
    three_members_after_a_drop(Some('d')).await;
}

/// And with the recreation first, the order the first test usually takes.
#[tokio::test]
async fn a_recreation_that_reaches_a_member_before_the_write_after_the_drop_converges_too() {
    three_members_after_a_drop(Some('b')).await;
}

/// The three-member case. `first` says which of D's write and B's creation A
/// hears first, before any loop runs; `None` leaves it to the loops.
async fn three_members_after_a_drop(first: Option<char>) {
    use kimmy_cluster::{ReplicationConfig, RoundReport, SeedSource, replicate};

    let a = node().await;
    let b = node().await;
    let d = node().await;
    let on_a = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&on_a, doc! { "_id": 1i64 }).unwrap();
    sync(&a, &d).await;
    assert!(a.engine.drop_collection("shop", "orders").unwrap());
    a.engine.finish_purges_now().unwrap();
    // The write and the creation are *after* the drop by stamp, which is the
    // premise of the whole test: a write at or before the drop's `Hlc` is
    // swept, correctly, and the members would end with {2}. Two members that
    // mint within one millisecond can tie, so wait, and say so if it did.
    std::thread::sleep(Duration::from_millis(5));
    let dropped = a.engine.collection_dropped_at(on_a.id).unwrap().expect("the drop is held");
    let on_d = d.engine.get_collection("shop", "orders").unwrap();
    let (_, written) = d.engine.insert_stamped(&on_d, doc! { "_id": 3i64 }).unwrap();
    assert!(
        written.hlc > dropped.hlc,
        "premise: the write {written:?} is after the drop {dropped:?}"
    );
    let on_b = b.engine.create_collection("shop", "orders").unwrap();
    assert!(on_b.created > dropped.hlc, "premise: the creation is after the drop");
    b.engine.insert(&on_b, doc! { "_id": 2i64 }).unwrap();
    let order: &[&Node] = match first {
        Some('d') => &[&d, &b],
        Some('b') => &[&b, &d],
        _ => &[],
    };
    for peer in order {
        sync_once(&a.engine, peer.addr, SECRET, None).await.expect("a should pull");
    }

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<(usize, RoundReport)>();
    let nodes = [&a, &b, &d];
    let mut loops = Vec::new();
    for (i, me) in nodes.iter().enumerate() {
        loops.push(tokio::spawn({
            let engine = Arc::clone(&me.engine);
            async move {
                let _ = engine.run_drop_purger().await;
            }
        }));
        let seeds: Vec<_> =
            nodes.iter().enumerate().filter(|(j, _)| *j != i).map(|(_, n)| n.addr).collect();
        let mut config =
            ReplicationConfig::new(vec![SeedSource::Static(seeds)], SECRET.into(), me.addr);
        config.sync_interval = Duration::from_millis(100);
        config.discovery_interval = Duration::from_millis(100);
        let tx = tx.clone();
        config.on_round = Some(Arc::new(move |report| {
            let _ = tx.send((i, report));
        }));
        loops.push(tokio::spawn(replicate(Arc::clone(&me.engine), config)));
    }
    let held = |n: &Node| -> Vec<i64> {
        let Ok(c) = n.engine.get_collection("shop", "orders") else { return vec![] };
        (1..=3)
            .filter(|k| n.engine.get(&c, &kimmy_core::DocId::Int64(*k)).unwrap().is_some())
            .collect()
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let mut gauge = [usize::MAX; 3];
    let mut last: [Option<kimmy_cluster::RoundReport>; 3] = std::array::from_fn(|_| None);
    let mut repaired = [0usize; 3];
    let members = [("a", &a), ("b", &b), ("d", &d)];
    loop {
        let (i, report) = match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(heard)) => heard,
            Ok(None) => panic!("the loops stopped reporting"),
            Err(_) => panic!(
                "the members did not converge:\n{}",
                describe_loop(&members, on_a.id, &gauge, &last, &repaired)
            ),
        };
        gauge[i] = report.divergent_collections;
        repaired[i] += report.repair_rounds;
        last[i] = Some(report);
        if nodes.iter().all(|n| held(n) == vec![2, 3]) && gauge == [0, 0, 0] {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the members did not converge, though the loops kept reporting:\n{}",
            describe_loop(&members, on_a.id, &gauge, &last, &repaired)
        );
    }
    let quiet_until = tokio::time::Instant::now() + Duration::from_secs(8);
    let mut repairs = 0usize;
    while tokio::time::Instant::now() < quiet_until {
        if let Ok(Some((_, report))) =
            tokio::time::timeout(Duration::from_millis(500), rx.recv()).await
        {
            repairs += report.repair_rounds;
        }
    }
    assert_eq!(repairs, 0, "the repair kept running after the members agreed");
    for l in loops {
        l.abort();
    }
}

// -- The definition digest, through the real exchange (B3 half 2) ------------------------

/// Two converged nodes holding `shop.orders` with the index `by_a`, and the
/// collection's id.
async fn two_nodes_with_an_index() -> (Node, Node, kimmy_core::CollectionId) {
    let a = node().await;
    let b = node().await;
    let orders = a.engine.create_collection("shop", "orders").unwrap();
    a.engine
        .create_index("shop", "orders", vec![kimmy_core::IndexField::ascending("a")], false, None)
        .unwrap();
    a.engine.insert(&orders, doc! { "_id": 1 }).unwrap();
    sync(&a, &b).await;
    sync(&a, &b).await;
    (a, b, orders.id)
}

fn definition_outcome(
    outcome: &kimmy_storage::SyncOutcome,
    id: kimmy_core::CollectionId,
) -> Option<kimmy_storage::DefinitionOutcome> {
    outcome
        .definitions
        .as_ref()?
        .verdicts
        .iter()
        .find(|v| v.collection == id)
        .map(|v| v.outcome.clone())
}

/// Every checked contact asks for the definition digest, and two members that
/// hold the same definitions compare equal.
#[tokio::test]
async fn a_checked_contact_compares_the_definitions_of_converged_members() {
    use kimmy_cluster::{PeerStalls, sync_once_with};
    let (a, b, orders) = two_nodes_with_an_index().await;
    let mut stalls = PeerStalls::new();
    let outcome = sync_once_with(&a.engine, b.addr, SECRET, None, &mut stalls).await.unwrap();
    let round = outcome.definitions.as_ref().expect("the contact asked");
    assert_eq!(round.answered, kimmy_storage::DefinitionAnswered::Answered);
    assert!(
        matches!(
            definition_outcome(&outcome, orders),
            Some(kimmy_storage::DefinitionOutcome::Compared { equal: true, .. })
        ),
        "{:?}",
        round.verdicts
    );
}

/// A difference the replication did not make is a mismatch, and the next contact,
/// asked for the detail, names the index; a refusal hint on the member that
/// lacks it explains it, as its own outcome.
#[tokio::test]
async fn a_covered_difference_is_found_named_and_explained_by_a_hint() {
    use kimmy_cluster::{PeerStalls, sync_once_with};
    let (a, b, orders) = two_nodes_with_an_index().await;
    b.engine.lose_an_index_silently_for_test("shop", "orders", "a_1").unwrap();
    let mut stalls = PeerStalls::new();
    let outcome = sync_once_with(&a.engine, b.addr, SECRET, None, &mut stalls).await.unwrap();
    match definition_outcome(&outcome, orders) {
        Some(kimmy_storage::DefinitionOutcome::Compared { equal: false, differing, .. }) => {
            assert!(differing.is_empty(), "asked for no detail the first time: {differing:?}");
        }
        other => panic!("expected a mismatch, got {other:?}"),
    }
    stalls.set_definition_detail(b.engine.node_id(), [orders].into_iter().collect());
    let outcome = sync_once_with(&a.engine, b.addr, SECRET, None, &mut stalls).await.unwrap();
    match definition_outcome(&outcome, orders) {
        Some(kimmy_storage::DefinitionOutcome::Compared { equal: false, differing, .. }) => {
            assert_eq!(differing, vec![kimmy_storage::DefinitionKey::index("a_1")]);
        }
        other => panic!("expected a mismatch with its name, got {other:?}"),
    }
    // B refused it, and says so: A (the requester) reads B's raw pair and judges
    // it against both lists.
    let held = a.engine.get_collection("shop", "orders").unwrap();
    let index = held.index("a_1").unwrap();
    let stamp = index.created.unwrap();
    let hash = kimmy_storage::definition_digest::index_hash(index);
    b.engine
        .record_refusal_hint(&kimmy_storage::RefusalHint::new(
            orders,
            kimmy_storage::HintKind::Index,
            "a_1",
            stamp,
            hash,
        ))
        .unwrap();
    let outcome = sync_once_with(&a.engine, b.addr, SECRET, None, &mut stalls).await.unwrap();
    assert!(
        matches!(
            definition_outcome(&outcome, orders),
            Some(kimmy_storage::DefinitionOutcome::Explained { .. })
        ),
        "{:?}",
        outcome.definitions
    );
}

/// The two halves are independent over the wire: a fault of the definition
/// probe on this side costs it and not the cut digest or the contact; a fault of
/// the digest's costs it and not the definitions.
#[tokio::test]
async fn a_fault_of_one_half_costs_that_half_and_not_the_other_nor_the_contact() {
    use kimmy_cluster::{PeerStalls, sync_once_with};
    use kimmy_storage::{DefinitionAnswered, DigestAnswered};
    let (a, b, orders) = two_nodes_with_an_index().await;
    let mut stalls = PeerStalls::new();
    // Teach the requester that the peer answers digests, so the digest is planned.
    sync_once_with(&a.engine, b.addr, SECRET, None, &mut stalls).await.unwrap();

    a.engine.fail_definition_probe_in_for_test(1);
    let outcome = sync_once_with(&a.engine, b.addr, SECRET, None, &mut stalls).await.unwrap();
    assert_eq!(outcome.definitions.as_ref().unwrap().answered, DefinitionAnswered::Failed);
    assert_eq!(outcome.digest.as_ref().unwrap().answered, DigestAnswered::Answered);
    assert!(outcome.divergent.is_some(), "the contact's own findings stand");

    a.engine.fail_digest_probe_in_for_test(1);
    let outcome = sync_once_with(&a.engine, b.addr, SECRET, None, &mut stalls).await.unwrap();
    assert_eq!(outcome.digest.as_ref().unwrap().answered, DigestAnswered::Failed);
    assert_eq!(outcome.definitions.as_ref().unwrap().answered, DefinitionAnswered::Answered);
    assert!(
        matches!(
            definition_outcome(&outcome, orders),
            Some(kimmy_storage::DefinitionOutcome::Compared { equal: true, .. })
        ),
        "the definitions were still compared: {:?}",
        outcome.definitions
    );
}

/// Through the real loops: a definition difference the replication did not make
/// is a finding on both gauges, found on two consecutive compared contacts, and
/// plans no repair (detect only).
#[tokio::test]
async fn the_loop_confirms_a_definition_finding_on_both_gauges_and_repairs_nothing() {
    use kimmy_cluster::{ReplicationConfig, RoundReport, SeedSource, replicate};
    let (a, b, _orders) = two_nodes_with_an_index().await;
    b.engine.lose_an_index_silently_for_test("shop", "orders", "a_1").unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<(usize, RoundReport)>();
    let nodes = [&a, &b];
    let mut loops = Vec::new();
    for (i, me) in nodes.iter().enumerate() {
        let seeds: Vec<_> =
            nodes.iter().enumerate().filter(|(j, _)| *j != i).map(|(_, n)| n.addr).collect();
        let mut config =
            ReplicationConfig::new(vec![SeedSource::Static(seeds)], SECRET.into(), me.addr);
        config.sync_interval = Duration::from_millis(100);
        config.discovery_interval = Duration::from_millis(100);
        let tx = tx.clone();
        config.on_round = Some(Arc::new(move |report| {
            let _ = tx.send((i, report));
        }));
        loops.push(tokio::spawn(replicate(Arc::clone(&me.engine), config)));
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut found = [false; 2];
    let mut repairs = 0usize;
    loop {
        let heard = tokio::time::timeout_at(deadline, rx.recv()).await;
        let Ok(Some((i, report))) = heard else {
            panic!("no definition finding by the deadline: {found:?}");
        };
        repairs += report.repair_rounds;
        if report.definition_divergent_collections == 1 && report.divergent_collections == 1 {
            found[i] = true;
        }
        if found == [true, true] {
            break;
        }
    }
    assert_eq!(repairs, 0, "a definition finding plans nothing");
    for l in loops {
        l.abort();
    }
}

/// A fault of the definition probe on the **responder** costs the answer's
/// definitions and nothing else: the requester reads a peer that did not answer
/// them, the digest's half answers, the contact stands, and the next contact
/// compares again.
#[tokio::test]
async fn a_fault_answering_the_definitions_costs_the_definitions_and_not_the_contact() {
    use kimmy_cluster::{PeerStalls, sync_once_with};
    use kimmy_storage::{DefinitionAnswered, DigestAnswered};
    let (a, b, orders) = two_nodes_with_an_index().await;
    let mut stalls = PeerStalls::new();
    sync_once_with(&a.engine, b.addr, SECRET, None, &mut stalls).await.unwrap();

    b.engine.fail_definition_probe_in_for_test(1);
    let outcome = sync_once_with(&a.engine, b.addr, SECRET, None, &mut stalls)
        .await
        .expect("a fault answering definitions must not fail the contact");
    assert_eq!(outcome.definitions.as_ref().unwrap().answered, DefinitionAnswered::Unanswered);
    assert_eq!(outcome.digest.as_ref().unwrap().answered, DigestAnswered::Answered);
    assert!(outcome.divergent.is_some(), "the contact's own findings stand");

    let outcome = sync_once_with(&a.engine, b.addr, SECRET, None, &mut stalls).await.unwrap();
    assert!(
        matches!(
            definition_outcome(&outcome, orders),
            Some(kimmy_storage::DefinitionOutcome::Compared { equal: true, .. })
        ),
        "the next contact compares: {:?}",
        outcome.definitions
    );
}

// ---------------------------------------------------------------------------
// B3 repair: the loop plans, runs and judges the repairs of confirmed findings
// ---------------------------------------------------------------------------

/// Run B's replication loop against A until `done` holds of what it has reported, or fail
/// with every report's totals. `configure` sets the loop up (the switch, the intervals).
async fn repair_loop(
    a: &Node,
    b: &Node,
    configure: impl FnOnce(&mut kimmy_cluster::ReplicationConfig),
    mut done: impl FnMut(&kimmy_cluster::RoundReport, &kimmy_cluster::RepairCounts) -> bool,
) -> (kimmy_cluster::RepairCounts, kimmy_cluster::RoundReport) {
    use kimmy_cluster::{RepairCounts, ReplicationConfig, RoundReport, SeedSource, replicate};
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(vec![a.addr])], SECRET.into(), b.addr);
    config.sync_interval = Duration::from_millis(100);
    config.discovery_interval = Duration::from_millis(100);
    config.on_round = Some(Arc::new(move |report| {
        let _ = tx.send(report);
    }));
    configure(&mut config);
    let looping = tokio::spawn(replicate(Arc::clone(&b.engine), config));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(45);
    let mut totals = RepairCounts::default();
    let outcome = loop {
        let report = match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(report)) => report,
            _ => break None,
        };
        totals.add(&report.repair);
        if done(&report, &totals) {
            break Some((totals, report));
        }
    };
    looping.abort();
    match outcome {
        Some(found) => found,
        None => panic!("the loop never reached the state asked for; totals {totals:?}"),
    }
}

/// A updates a document and B is made to believe it has witnessed the update without
/// applying it: the same count, the same vectors, one stale document.
async fn a_and_b_with_a_lost_update() -> (Node, Node, kimmy_storage::CollectionMeta) {
    let a = node().await;
    let b = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    for i in 0..5i64 {
        a.engine.insert(&ca, doc! { "_id": i, "v": 0 }).unwrap();
    }
    sync(&a, &b).await;
    sync(&a, &b).await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    a.engine.replace(&ca, &DocId::Int64(2), doc! { "_id": 2i64, "v": 1 }, false).unwrap();
    let theirs = a.engine.version_vector().unwrap();
    b.engine.apply_peer_batch(&theirs, &[], Hlc::ZERO, true).unwrap();
    (a, b, ca)
}

fn version_of(node: &Node, id: i64) -> i32 {
    let meta = node.engine.get_collection("shop", "orders").unwrap();
    node.engine.get(&meta, &DocId::Int64(id)).unwrap().unwrap().get_i32("v").unwrap()
}

#[tokio::test]
async fn a_lost_update_is_repaired_by_the_document_repair_and_judged_effective() {
    use kimmy_cluster::{DigestRepairOutcome, Judgement};
    let (a, b, _ca) = a_and_b_with_a_lost_update().await;
    assert_eq!(version_of(&b, 2), 0, "premise: B holds the stale version");
    let (totals, last) = repair_loop(
        &a,
        &b,
        |_| {},
        |report, totals| {
            totals.digest_judgements[Judgement::Effective.index()] >= 1
                && report.digest_divergent_collections == 0
        },
    )
    .await;
    assert_eq!(version_of(&b, 2), 1, "the update B missed was not repaired");
    assert!(totals.digest_repairs[DigestRepairOutcome::Applied.index()] >= 1, "{totals:?}");
    assert!(totals.digest_rows[kimmy_cluster::RowResult::Applied.index()] >= 1, "{totals:?}");
    assert!(last.repair_enabled);
    assert_eq!(last.digest_repair_stopped, 0);
}

/// Step 3, item (3.3): the member that repaired a field document holds its state and no entry for the write the
/// repair brought, so it must not serve a window that claims it: a member that pulls only from it is sent to a
/// snapshot and ends with the repaired document.
#[tokio::test]
async fn a_member_that_repaired_a_field_document_is_not_served_a_window_without_it_by_a_peer_behind()
 {
    use kimmy_cluster::Judgement;
    let a = node().await;
    let b = node().await;
    let ca = a
        .engine
        .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    for i in 0..5i64 {
        a.engine.insert(&ca, doc! { "_id": i, "v": 0 }).unwrap();
    }
    sync(&a, &b).await;
    sync(&a, &b).await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    a.engine.replace(&ca, &DocId::Int64(2), doc! { "_id": 2i64, "v": 1 }, false).unwrap();
    // B is made to believe it has witnessed the update without applying it.
    let theirs = a.engine.version_vector().unwrap();
    b.engine.apply_peer_batch(&theirs, &[], Hlc::ZERO, true).unwrap();
    assert_eq!(version_of(&b, 2), 0, "premise: B holds the stale version");
    repair_loop(
        &a,
        &b,
        |_| {},
        |report, totals| {
            totals.digest_judgements[Judgement::Effective.index()] >= 1
                && report.digest_divergent_collections == 0
        },
    )
    .await;
    assert_eq!(version_of(&b, 2), 1, "premise: B repaired the document");

    // P, with nothing, pulls only from B.
    let p = node().await;
    sync(&b, &p).await;
    sync(&b, &p).await;
    assert_eq!(
        version_of(&p, 2),
        1,
        "P pulled only the member that repaired X and holds the repaired document"
    );
}

#[tokio::test]
async fn with_the_switch_off_the_finding_stands_and_nothing_is_planned() {
    use kimmy_cluster::DigestRepairOutcome;
    let (a, b, _ca) = a_and_b_with_a_lost_update().await;
    let mut rounds = 0;
    let (totals, last) = repair_loop(
        &a,
        &b,
        |config| config.divergence_repair = false,
        |report, totals| {
            // Counted once for the finding that stands, however many contacts it stands for.
            rounds += 1;
            report.digest_divergent_collections == 1
                && totals.digest_repairs[DigestRepairOutcome::Disabled.index()] >= 1
                && rounds >= 25
        },
    )
    .await;
    assert_eq!(totals.digest_repairs[DigestRepairOutcome::Disabled.index()], 1, "{totals:?}");
    assert_eq!(version_of(&b, 2), 0, "a repair ran with the switch off");
    assert_eq!(totals.digest_repairs[DigestRepairOutcome::Applied.index()], 0, "{totals:?}");
    assert!(!last.repair_enabled, "the gauge says this member only detects");
}

#[tokio::test]
async fn a_collection_over_the_size_gate_is_left_to_the_operator_and_counted() {
    use kimmy_cluster::DigestRepairOutcome;
    let (a, b, _ca) = a_and_b_with_a_lost_update().await;
    let mut rounds = 0;
    let (totals, _) = repair_loop(
        &a,
        &b,
        |config| config.repair_max_documents = 3,
        |_, totals| {
            rounds += 1;
            totals.digest_repairs[DigestRepairOutcome::TooLarge.index()] >= 1 && rounds >= 25
        },
    )
    .await;
    assert_eq!(totals.digest_repairs[DigestRepairOutcome::TooLarge.index()], 1, "{totals:?}");
    assert_eq!(version_of(&b, 2), 0, "a repair ran over the gate");
    assert_eq!(totals.digest_repairs[DigestRepairOutcome::Applied.index()], 0);
}

/// A plain index A holds and B lacks, B made to believe it has witnessed the creation.
async fn a_and_b_with_a_lost_index() -> (Node, Node) {
    let a = node().await;
    let b = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    for i in 0..5i64 {
        a.engine.insert(&ca, doc! { "_id": i, "v": i }).unwrap();
    }
    sync(&a, &b).await;
    sync(&a, &b).await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    a.engine.create_index("shop", "orders", vec![field("v")], false, Some("by_v".into())).unwrap();
    let theirs = a.engine.version_vector().unwrap();
    b.engine.apply_peer_batch(&theirs, &[], Hlc::ZERO, true).unwrap();
    assert!(b.engine.list_indexes("shop", "orders").unwrap().is_empty(), "premise");
    (a, b)
}

#[tokio::test]
async fn a_lost_plain_index_is_built_by_the_definition_repair_and_judged_effective() {
    use kimmy_cluster::DefinitionJudgement;
    let (a, b) = a_and_b_with_a_lost_index().await;
    let (totals, last) = repair_loop(
        &a,
        &b,
        |_| {},
        |report, totals| {
            totals.definition_judgements[DefinitionJudgement::Effective.index()] >= 1
                && report.definition_divergent_collections == 0
        },
    )
    .await;
    let names: Vec<_> =
        b.engine.list_indexes("shop", "orders").unwrap().into_iter().map(|i| i.name).collect();
    assert_eq!(names, vec!["by_v".to_string()], "the index B lacked was not built");
    let built = kimmy_storage::DEFINITION_RESULTS.iter().position(|l| *l == "built").unwrap();
    assert_eq!(totals.definition_indexes[built], 1, "{totals:?}");
    assert_eq!(last.digest_repair_stopped, 0);
}

#[tokio::test]
async fn a_lost_unique_index_stays_a_finding_and_is_never_repaired() {
    let a = node().await;
    let b = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert(&ca, doc! { "_id": 1, "v": 1 }).unwrap();
    sync(&a, &b).await;
    sync(&a, &b).await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    a.engine.create_index("shop", "orders", vec![field("v")], true, Some("u".into())).unwrap();
    let theirs = a.engine.version_vector().unwrap();
    b.engine.apply_peer_batch(&theirs, &[], Hlc::ZERO, true).unwrap();
    let unique = kimmy_storage::DEFINITION_RESULTS.iter().position(|l| *l == "unique").unwrap();
    let (totals, last) = repair_loop(
        &a,
        &b,
        |_| {},
        |report, totals| {
            totals.definition_indexes[unique] >= 1 && report.definition_divergent_collections == 1
        },
    )
    .await;
    assert!(
        b.engine.list_indexes("shop", "orders").unwrap().is_empty(),
        "a unique index was built"
    );
    assert_eq!(last.definition_divergent_collections, 1, "the finding stands");
    let _ = totals;
}

#[tokio::test]
async fn a_member_that_is_catching_up_plans_no_repair() {
    use kimmy_cluster::DigestRepairOutcome;
    let (a, b, _ca) = a_and_b_with_a_lost_update().await;
    let dir = tempfile::tempdir().unwrap();
    let catch_up = kimmy_cluster::catchup::CatchUp::open(dir.path(), Duration::from_secs(120));
    catch_up.mark(kimmy_cluster::facts::CatchUpReason::Snapshot).unwrap();
    let seen = std::cell::Cell::new(0u32);
    let (totals, last) = repair_loop(
        &a,
        &b,
        |config| {
            config.catch_up = Some(Arc::clone(&catch_up));
            // The marker clears only against this many members; two are reached.
            config.expected_members = Some(3);
        },
        |report, _| {
            // Wait until the finding has been confirmed and stood for a few more ticks.
            if report.digest_divergent_collections == 1 {
                seen.set(seen.get() + 1);
            }
            seen.get() >= 8
        },
    )
    .await;
    assert_eq!(version_of(&b, 2), 0, "a repair ran while this member was catching up");
    assert_eq!(totals.digest_repairs[DigestRepairOutcome::Applied.index()], 0, "{totals:?}");
    assert_eq!(last.digest_divergent_collections, 1);
}

// ---------------------------------------------------------------------------
// kimmy_sync_repair_rounds_total is narrowed to the count half (design v3.5 sections 7
// item 3 and 15.2): a repair of the other two kinds must not move it.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_document_repair_does_not_move_the_count_halfs_repair_rounds() {
    use kimmy_cluster::{DigestRepairOutcome, Judgement};
    let (a, b, _ca) = a_and_b_with_a_lost_update().await;
    let rounds = std::cell::Cell::new(0usize);
    let (totals, _) = repair_loop(
        &a,
        &b,
        |_| {},
        |report, totals| {
            rounds.set(rounds.get() + report.repair_rounds);
            totals.digest_judgements[Judgement::Effective.index()] >= 1
        },
    )
    .await;
    assert!(totals.digest_repairs[DigestRepairOutcome::Applied.index()] >= 1, "{totals:?}");
    assert_eq!(
        rounds.get(),
        0,
        "kimmy_sync_repair_rounds_total counted {} rounds of a document repair",
        rounds.get()
    );
}

#[tokio::test]
async fn a_definition_repair_does_not_move_the_count_halfs_repair_rounds() {
    use kimmy_cluster::DefinitionJudgement;
    let (a, b) = a_and_b_with_a_lost_index().await;
    let rounds = std::cell::Cell::new(0usize);
    let _ = repair_loop(
        &a,
        &b,
        |_| {},
        |report, totals| {
            rounds.set(rounds.get() + report.repair_rounds);
            totals.definition_judgements[DefinitionJudgement::Effective.index()] >= 1
        },
    )
    .await;
    assert_eq!(
        rounds.get(),
        0,
        "kimmy_sync_repair_rounds_total counted {} rounds of a definition repair",
        rounds.get()
    );
}

// ---------------------------------------------------------------------------
// Two large integer ids, deleted and repaired by key, through the real exchange
// ---------------------------------------------------------------------------

/// One of a pair of large integer ids, adjacent among the test's ids, so that a
/// repair or a page boundary that mistook one for the other would show.
const A2_A: i64 = 0x5000_0081_0180_0000;
/// The other of the pair.
const A2_B: i64 = 0x5000_7F80_8101_8000;

fn held_live(node: &Node, id: i64) -> bool {
    let meta = node.engine.get_collection("shop", "orders").unwrap();
    node.engine.get(&meta, &DocId::Int64(id)).unwrap().is_some()
}

/// A delete B lost (witnessed, not applied) of the A2 pair's second id, in a collection that
/// holds both, beside an insert it lost too, so the counts agree and only the digest sees it.
/// The document repair's page carries the delete by key: it lands on `A2_B` and never on
/// `A2_A`.
#[tokio::test]
async fn a_lost_delete_of_the_a2_pair_is_repaired_onto_its_own_document() {
    use kimmy_cluster::Judgement;
    let a = node().await;
    let b = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    for id in [1, 2, A2_A, A2_A + 1, A2_B, A2_B + 1] {
        a.engine.insert(&ca, doc! { "_id": id, "v": 0 }).unwrap();
    }
    sync(&a, &b).await;
    sync(&a, &b).await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert!(a.engine.delete(&ca, &DocId::Int64(A2_B)).unwrap());
    a.engine.insert(&ca, doc! { "_id": 3i64, "v": 0 }).unwrap();
    let theirs = a.engine.version_vector().unwrap();
    b.engine.apply_peer_batch(&theirs, &[], Hlc::ZERO, true).unwrap();
    assert!(held_live(&b, A2_B) && held_live(&b, A2_A), "premise: B lost the delete");
    assert_eq!(a.engine.count_by_id(ca.id).unwrap(), b.engine.count_by_id(ca.id).unwrap());

    let (totals, _) = repair_loop(
        &a,
        &b,
        |_| {},
        |report, totals| {
            totals.digest_judgements[Judgement::Effective.index()] >= 1
                && report.digest_divergent_collections == 0
        },
    )
    .await;
    assert!(!held_live(&b, A2_B), "the delete was repaired: {totals:?}");
    assert!(held_live(&b, A2_A), "and landed on its own document, not on A2_A");
    assert!(held_live(&b, A2_A + 1) && held_live(&b, A2_B + 1) && held_live(&b, 3));
}

/// A member past its peer's retention catches up by whole-database pages whose cursor
/// crosses a page boundary at `A2_A` and whose carried deletes include `A2_B`: every row
/// arrives once and each delete lands on the document its key names.
#[tokio::test]
async fn a_whole_database_snapshot_across_an_a2_boundary_lands_every_delete_on_its_own_document() {
    use kimmy_cluster::{PeerStalls, sync_once_with};
    let a = node().await;
    let ca = a.engine.create_collection("shop", "orders").unwrap();
    let mut ids: Vec<i64> = (1..kimmy_storage::SNAPSHOT_PAGE as i64).collect();
    ids.extend([A2_A, A2_A + 1, A2_B - 1, A2_B, A2_B + 1]);
    a.engine.insert_many(&ca, ids.iter().map(|id| doc! { "_id": *id, "v": 0 }).collect()).unwrap();
    let b = node().await;
    sync(&a, &b).await;
    sync(&a, &b).await;
    let deleted = [5i64, A2_B - 1, A2_B];
    for id in deleted {
        assert!(a.engine.delete(&ca, &DocId::Int64(id)).unwrap());
    }
    // A's history is gone, its tombstones kept: B is served pages.
    a.engine
        .collect_garbage_at(
            kimmy_storage::physical_now_ms() + 1_000_000_000,
            kimmy_storage::RetentionPolicy::new(0, u64::MAX),
        )
        .unwrap();
    let mut stalls = PeerStalls::new();
    for _ in 0..16 {
        sync_once_with(&b.engine, a.addr, SECRET, None, &mut stalls).await.unwrap();
        if ids.iter().all(|id| held_live(&b, *id) != deleted.contains(id)) {
            break;
        }
    }
    for id in &ids {
        assert_eq!(held_live(&b, *id), !deleted.contains(id), "{id:#x}");
    }
    let cb = b.engine.get_collection("shop", "orders").unwrap();
    assert_eq!(
        b.engine.count(&cb, kimmy_storage::WalkScope::Request).unwrap(),
        (ids.len() - deleted.len()) as u64
    );
}

// -- Epochs: restore, restore twice, and membership (Q7 Step 1, L26 and L32) ---

/// A node restored from `backup` into a fresh directory, serving: it keeps the backed-up
/// identity and takes a new epoch at its first open.
async fn restored_from(backup: &[u8]) -> Node {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    kimmy_storage::backup::restore(&path, &mut &backup[..]).unwrap();
    let engine = Arc::new(Engine::open(&path).unwrap());
    let (addr, serving, pushed) = listen(&engine, SECRET).await;
    Node { engine, addr, serving, pushed, path, _dir: dir }
}

fn orders_count(node: &Node) -> u64 {
    let orders = node.engine.get_collection("shop", "orders").unwrap();
    node.engine.count(&orders, kimmy_storage::WalkScope::Request).unwrap()
}

/// L26 on a `document` collection: restore the same backup twice. Each restore is a
/// new epoch of the same node, so the second restored member's writes are not covered
/// by anything a peer witnessed of the first's: 100 in the backup, 20 more the peer
/// holds, 5 written after the first restore and 5 after the second read 130 on
/// every member, none lost (the counter form of this, 125 and never 105, needs the
/// merge state of Step 2).
#[tokio::test]
async fn restoring_the_same_backup_twice_loses_no_write_of_either_restore() {
    let writer = node().await;
    let peer = node().await;
    let meta = writer.engine.create_collection("shop", "orders").unwrap();
    writer.engine.insert_many(&meta, (0..100i64).map(|i| doc! { "_id": i }).collect()).unwrap();
    let mut backup = Vec::new();
    writer.engine.backup_to(&mut backup, kimmy_storage::WalkScope::Request).unwrap();
    writer.engine.insert_many(&meta, (100..120i64).map(|i| doc! { "_id": i }).collect()).unwrap();
    sync(&peer, &writer).await;
    assert_eq!(orders_count(&peer), 120, "premise: the peer holds the backup and the 20 after it");
    let old = writer.engine.origin();
    writer.serving.abort();

    let first = restored_from(&backup).await;
    assert_eq!(first.engine.node_id(), old.node, "the identity comes back");
    assert_ne!(first.engine.origin(), old, "and the first restore took a new epoch");
    let meta = first.engine.get_collection("shop", "orders").unwrap();
    first.engine.insert_many(&meta, (1000..1005i64).map(|i| doc! { "_id": i }).collect()).unwrap();
    sync(&peer, &first).await;
    assert_eq!(orders_count(&peer), 125, "the 5 written after the first restore, none lost");
    assert_eq!(orders_count(&first), 125, "and the first restored member holds the 20 it lost");
    first.serving.abort();

    let second = restored_from(&backup).await;
    assert_eq!(second.engine.node_id(), old.node);
    assert_ne!(second.engine.origin(), old);
    assert_ne!(second.engine.origin(), first.engine.origin(), "a second restore is a third epoch");
    let meta = second.engine.get_collection("shop", "orders").unwrap();
    second.engine.insert_many(&meta, (2000..2005i64).map(|i| doc! { "_id": i }).collect()).unwrap();
    sync(&peer, &second).await;
    assert_eq!(
        orders_count(&peer),
        130,
        "the second restore's 5 writes are not covered by the first's"
    );
    assert_eq!(
        orders_count(&second),
        130,
        "and it holds the first restore's writes and the 20 lost"
    );
    let epochs_of_the_node = peer
        .engine
        .version_vector()
        .unwrap()
        .iter()
        .filter(|(origin, _)| origin.node == old.node)
        .count();
    assert_eq!(epochs_of_the_node, 3, "the peer's vector names all three epochs of the node");
}

/// L26, the delete-and-restore half: a backup; the member deletes after it; a peer
/// pulls the delete; the member is restored (it holds the document again, under a new
/// epoch), writes, and a third member pulls from it. All converge, and the delete
/// stands: the restored member's old-epoch delete is read back from the peer by an
/// ordinary pull.
#[tokio::test]
async fn a_delete_made_after_the_backup_stands_when_the_member_is_restored() {
    let a = node().await;
    let b = node().await;
    let c = node().await;
    let meta = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert_many(&meta, (0..3i64).map(|i| doc! { "_id": i }).collect()).unwrap();
    converge(&a, &b, &c).await;
    let mut backup = Vec::new();
    a.engine.backup_to(&mut backup, kimmy_storage::WalkScope::Request).unwrap();
    // A deletes after the backup; C pulls the delete; B never sees it from A.
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert!(a.engine.delete(&meta, &DocId::Int64(0)).unwrap());
    sync(&c, &a).await;
    let old = a.engine.origin();
    a.serving.abort();
    drop(a);

    let restored = restored_from(&backup).await;
    assert_ne!(restored.engine.origin(), old, "the restore took a new epoch");
    let meta = restored.engine.get_collection("shop", "orders").unwrap();
    assert!(
        restored.engine.get(&meta, &DocId::Int64(0)).unwrap().is_some(),
        "premise: the restored member holds the document again"
    );
    restored.engine.insert(&meta, doc! { "_id": "after-restore" }).unwrap();
    converge(&restored, &b, &c).await;
    for (name, member) in [("restored", &restored), ("b", &b), ("c", &c)] {
        let coll = member.engine.get_collection("shop", "orders").unwrap();
        assert!(
            member.engine.get(&coll, &DocId::Int64(0)).unwrap().is_none(),
            "{name} still holds the deleted document"
        );
        assert!(
            member.engine.get(&coll, &DocId::String("after-restore".into())).unwrap().is_some(),
            "{name} lacks the write made after the restore"
        );
        assert_eq!(orders_count(member), 3, "{name}: two of the three, and the new one");
    }
}

/// L32 at Step 1, on a `document` collection: a fourth member joins after a restore
/// and holds every epoch of the restored node, and the others cover its vector. (The
/// retirement half of L32 is a later piece.)
#[tokio::test]
async fn a_fourth_member_joining_after_a_restore_holds_every_epoch_of_the_node() {
    let a = node().await;
    let b = node().await;
    let meta = a.engine.create_collection("shop", "orders").unwrap();
    a.engine.insert_many(&meta, (0..4i64).map(|i| doc! { "_id": i }).collect()).unwrap();
    let mut backup = Vec::new();
    a.engine.backup_to(&mut backup, kimmy_storage::WalkScope::Request).unwrap();
    a.engine.insert_many(&meta, (4..6i64).map(|i| doc! { "_id": i }).collect()).unwrap();
    sync(&b, &a).await;
    let old = a.engine.origin();
    a.serving.abort();
    drop(a);

    let restored = restored_from(&backup).await;
    let meta = restored.engine.get_collection("shop", "orders").unwrap();
    restored.engine.insert(&meta, doc! { "_id": "after" }).unwrap();
    sync(&restored, &b).await;

    let d = node().await;
    sync_once(&d.engine, b.addr, SECRET, None).await.unwrap();
    sync_once(&d.engine, restored.addr, SECRET, None).await.unwrap();
    assert_eq!(orders_count(&d), 7, "the four, the two lost, and the one after the restore");
    let held = d.engine.version_vector().unwrap();
    assert!(held.get(old) > Hlc::ZERO, "the joiner holds the old epoch");
    assert!(held.get(restored.engine.origin()) > Hlc::ZERO, "and the new one");
    assert!(
        b.engine.version_vector().unwrap().covers(&held),
        "and the member that had both covers what the joiner holds"
    );
}

/// Step 3 (S3a): three members over the real sync loop, a collection created with merge policy
/// `field`, a document that each of them writes a different field of while they are apart. The entries
/// alone carry them to one state: the same document and the same version identity (the stamp of
/// the newest write and the hash of the merged state) on every member.
#[tokio::test]
async fn three_members_writing_different_fields_of_one_field_document_converge_by_entries() {
    let a = node().await;
    let b = node().await;
    let c = node().await;
    let ca = a
        .engine
        .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    converge(&a, &b, &c).await;
    let cb = b.engine.get_collection("shop", "orders").unwrap();
    let cc = c.engine.get_collection("shop", "orders").unwrap();
    assert_eq!(
        cb.merge_policy,
        kimmy_core::MergePolicy::Field,
        "the policy travels with the creation"
    );
    assert_eq!(cc.merge_policy, kimmy_core::MergePolicy::Field);

    let x = a.engine.insert(&ca, doc! { "_id": 1 }).unwrap();
    converge(&a, &b, &c).await;
    for (n, coll) in [(&b, &cb), (&c, &cc)] {
        assert!(
            n.engine.get(coll, &x).unwrap().is_some(),
            "premise: the document reached every member"
        );
    }

    // apart: each writes its own field
    std::thread::sleep(Duration::from_millis(5));
    a.engine.replace(&ca, &x, doc! { "_id": 1, "a": 1 }, false).unwrap();
    b.engine.replace(&cb, &x, doc! { "_id": 1, "b": 2 }, false).unwrap();
    c.engine.replace(&cc, &x, doc! { "_id": 1, "c": 3 }, false).unwrap();
    converge(&a, &b, &c).await;

    let mut seen = Vec::new();
    for (n, coll) in [(&a, &ca), (&b, &cb), (&c, &cc)] {
        let (version, document) = n.engine.get_versioned(coll, &x).unwrap().expect("the document");
        assert_eq!(document.get_i32("a").unwrap(), 1, "{document:?}");
        assert_eq!(document.get_i32("b").unwrap(), 2, "{document:?}");
        assert_eq!(document.get_i32("c").unwrap(), 3, "{document:?}");
        seen.push(version);
    }
    assert!(seen.windows(2).all(|w| w[0] == w[1]), "one version identity everywhere: {seen:?}");
}
