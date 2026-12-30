//! A GUARD. Fault 20's delete form with UNEQUAL counts is mended by the COUNT
//! half of the divergence check, through the running loop, with nothing forced: B's count probe of A differs twice (a
//! finding); the loop plans a `Replay` of the collection; A refuses it below its bare tombstone's held span (ADR-284);
//! B takes the collection's snapshot, and ST's C1 applies the carried delete over B's live document, as an entry. GREEN
//! before and after the fix: it pins that route.
//!
//! The planned repair is read from the round report's record (`repairs_planned`). Claims are written as what
//! should hold; a failure at a "premise:" line says nothing about the product.

use std::sync::Arc;
use std::time::Duration;

use bson::doc;
use kimmy_cluster::transport::{serve_with, sync_once};
use kimmy_core::{CollectionId, DocId, Hlc, MergePolicy, OpKind, Stamp};
use kimmy_storage::{CollectionMeta, Engine, SnapshotProgress, WalkScope};
use tokio::net::TcpListener;

const SECRET: &str = "a-shared-cluster-secret";
/// The document the maker deletes (DELETE form).
const GONE: i64 = 1;
/// The document the maker updates (UPDATE form).
const CHANGED: i64 = 2;
/// A document nobody touches again, so that a comparison of the collection has something equal in it.
const STILL: i64 = 5;
/// The document only A holds, in leg (b), so that the counts are equal.
const COMPENSATES: i64 = 9;

struct Member {
    engine: Arc<Engine>,
    addr: std::net::SocketAddr,
    serving: tokio::task::JoinHandle<()>,
    _dir: tempfile::TempDir,
}

async fn member() -> Member {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let tls = Arc::new(kimmy_cluster::tls::ClusterTls::new().expect("cluster TLS"));
    let serving = tokio::spawn(serve_with(
        Arc::clone(&engine),
        listener,
        SECRET.to_string(),
        None,
        None,
        None,
        tls,
        None,
    ));
    Member { engine, addr, serving, _dir: dir }
}

fn later() {
    std::thread::sleep(Duration::from_millis(5));
}

fn orders(e: &Engine) -> CollectionMeta {
    e.get_collection("shop", "orders").unwrap()
}

/// The `v` of document `id`, or `None` where no live document stands.
fn value(e: &Engine, id: i64) -> Option<String> {
    e.get(&orders(e), &DocId::Int64(id)).unwrap().map(|d| d.get_str("v").unwrap_or("?").to_string())
}

fn witnessed_of(e: &Engine, write: &Stamp) -> Hlc {
    e.witnessed_vector().unwrap().get(write.origin())
}

/// The stamp of the newest entry of `kind` for document `id` in the member's log.
fn stamp_of(e: &Engine, kind: OpKind, id: i64) -> Stamp {
    e.entries_for_peer(Hlc::ZERO, 100_000, WalkScope::Background)
        .unwrap()
        .entries
        .into_iter()
        .filter(|x| x.kind == kind && x.doc_id == Some(DocId::Int64(id)))
        .map(|x| x.stamp)
        .max()
        .expect("premise: the write is logged where it was made")
}

/// The transport's own pull, until `to` has witnessed all that `from` can serve.
async fn pull(to: &Member, from: &Member) {
    for _ in 0..20 {
        let theirs = from.engine.version_vector().unwrap();
        if to.engine.witnessed_vector().unwrap().behind(&theirs).is_none() {
            return;
        }
        sync_once(&to.engine, from.addr, SECRET, None).await.expect("premise: a pull");
    }
    panic!("premise: the pull reaches the sender's tail");
}

#[derive(Clone, Copy, PartialEq)]
enum Form {
    Delete,
    /// (this probe's leg (b)) The delete, and a compensating document W inserts that only A takes, by the same page:
    /// the two members' counts of the collection are EQUAL.
    DeleteEqual,
    Update,
}

struct World {
    w: Member,
    a: Member,
    b: Member,
    id: CollectionId,
    /// The maker's write that only A takes, and only by a page.
    write: Stamp,
}

/// W writes; B holds what stood before; A takes W's snapshot of the collection.
async fn world(form: Form) -> World {
    let (w, a, b) = (member().await, member().await, member().await);
    w.engine.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    let on_w = orders(&w.engine);
    let id = on_w.id;
    w.engine.insert(&on_w, doc! { "_id": STILL, "v": "still" }).unwrap();
    if form == Form::Update {
        w.engine.insert(&on_w, doc! { "_id": CHANGED, "v": "old" }).unwrap();
    }
    pull(&a, &w).await;
    pull(&b, &w).await;
    if form != Form::Update {
        // Only B takes the insert: A must hold nothing of the document when the delete reaches it.
        later();
        w.engine.insert(&on_w, doc! { "_id": GONE, "v": "here" }).unwrap();
        pull(&b, &w).await;
        assert_eq!(value(&b.engine, GONE).as_deref(), Some("here"), "premise: B holds it");
    }
    if form == Form::DeleteEqual {
        // The compensating document: after B's last pull, so only A takes it, by the page below.
        later();
        w.engine.insert(&on_w, doc! { "_id": COMPENSATES, "v": "on A only" }).unwrap();
    }
    later();
    let write = match form {
        Form::Delete | Form::DeleteEqual => {
            assert!(w.engine.delete(&on_w, &DocId::Int64(GONE)).unwrap(), "premise: W deletes");
            stamp_of(&w.engine, OpKind::Delete, GONE)
        }
        Form::Update => {
            w.engine
                .replace(&on_w, &DocId::Int64(CHANGED), doc! { "_id": CHANGED, "v": "new" }, false)
                .unwrap();
            w.engine
                .entries_for_peer(Hlc::ZERO, 100_000, WalkScope::Background)
                .unwrap()
                .entries
                .into_iter()
                .filter(|x| x.doc_id == Some(DocId::Int64(CHANGED)))
                .map(|x| x.stamp)
                .max()
                .expect("premise: W logs the update")
        }
    };

    // A takes W's snapshot of the one collection, page by page, by hand.
    let mut progress = SnapshotProgress::of_collection(id);
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = w.engine.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        kimmy_storage::test_pull::counted(
            &mut pages_applied,
            8,
            a.engine
                .apply_snapshot_page(w.engine.node_id(), &mut progress, &page)
                .expect("premise: A takes the page"),
        );
    }

    assert!(witnessed_of(&a.engine, &write) < write.hlc, "premise: A's vector does not cover it");
    assert!(witnessed_of(&b.engine, &write) < write.hlc, "premise: nor does B's");
    match form {
        Form::Delete | Form::DeleteEqual => {
            let page = a.engine.snapshot_page(None, Some(id)).unwrap();
            assert!(
                page.deleted_documents.iter().any(|t| t.stamp == write),
                "premise: A stores the delete's tombstone: {:?}",
                page.deleted_documents.iter().map(|t| t.stamp).collect::<Vec<_>>()
            );
            assert!(
                !a.engine.has_oplog_entry(&write).unwrap(),
                "premise: A holds it with no entry (bare)"
            );
            assert_eq!(value(&a.engine, GONE), None, "premise: A holds no live document");
            assert_eq!(value(&b.engine, GONE).as_deref(), Some("here"), "premise: B holds it");
        }
        Form::Update => {
            assert_eq!(value(&a.engine, CHANGED).as_deref(), Some("new"), "premise: A took it");
            assert!(a.engine.has_oplog_entry(&write).unwrap(), "premise: with an entry on A");
            assert_eq!(value(&b.engine, CHANGED).as_deref(), Some("old"), "premise: B has not");
        }
    }
    World { w, a, b, id, write }
}

/// The maker is gone for good.
fn lose_the_maker(w: Member) {
    w.serving.abort();
    drop(w);
}

/// DV-11. PREMISES (the world only): B holds the document; A holds the delete bare; no vector covers it; the counts
/// differ; A's highest held span is above the `from` B's count repair will ask (B's incarnation floor, or its creation).
/// CLAIMS: the loop confirms a count finding of the collection; it plans a `Replay` of it; B ends without the document,
/// holding the delete's entry.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unequal_count_delete_is_mended_by_the_count_half_through_its_replay_and_c1() {
    use kimmy_cluster::{ReplicationConfig, RoundReport, SeedSource, replicate};
    let World { w, a, b, id, write } = world(Form::Delete).await;
    lose_the_maker(w);
    assert_eq!(value(&b.engine, GONE).as_deref(), Some("here"), "premise: B holds the document");
    assert!(
        witnessed_of(&a.engine, &write) < write.hlc && witnessed_of(&b.engine, &write) < write.hlc,
        "premise: no vector covers the delete"
    );
    assert!(
        a.engine.count(&orders(&a.engine), WalkScope::Request).unwrap()
            != b.engine.count(&orders(&b.engine), WalkScope::Request).unwrap(),
        "premise: the counts differ"
    );
    let on_b = orders(&b.engine);
    let from = on_b.incarnation_floor.unwrap_or(on_b.created);
    let span = a.engine.state_held().unwrap().iter().map(|(_, hlc)| hlc).max();
    assert!(
        span.is_some_and(|span| span > from),
        "premise: A's highest held span ({span:?}) is above the replay's start ({from:?})"
    );

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(vec![a.addr])], SECRET.into(), b.addr);
    // The maker is gone, so A stands behind B for good. The contacts alone say so here, not the minute (ADR-324).
    config.frozen_after = Duration::ZERO;
    config.sync_interval = Duration::from_millis(100);
    config.discovery_interval = Duration::from_millis(100);
    config.record_rounds_for_tests = true;
    config.divergence_repair = false;
    config.on_round = Some(Arc::new(move |report| {
        let _ = tx.send(report);
    }));
    let looping = tokio::spawn(replicate(Arc::clone(&b.engine), config));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let mut divergent = 0usize;
    let mut planned = Vec::new();
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(report)) => {
                divergent = divergent.max(report.divergent_collections);
                planned.extend(report.repairs_planned);
            }
            _ => break,
        }
        if value(&b.engine, GONE).is_none() && b.engine.has_oplog_entry(&write).unwrap() {
            break;
        }
    }
    looping.abort();

    assert!(divergent >= 1, "CLAIM: the loop confirms a count finding of the collection");
    assert!(
        planned.iter().any(|(_, collection, repair)| *collection == id
            && matches!(repair, kimmy_cluster::Repair::Replay { .. })),
        "CLAIM: it plans a Replay of the collection: {planned:?}"
    );
    assert_eq!(value(&b.engine, GONE), None, "CLAIM: B ends without the document");
    assert!(
        b.engine.has_oplog_entry(&write).unwrap(),
        "CLAIM: and B's log holds the delete's entry"
    );
}
