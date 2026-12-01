//! Unit ST, pair 4c (V1; ST plan, draft 13e, 3.5.8 and 4.7), rows NR-29, NR-30 and FS-13's first leg: the tester's probe
//! of candidate 17 (unitST/evidence/probe-vector-handed-on.patch, 4872a1e8) as rows. A resume token's delivered vector
//! says what the client has, and the next member must skip, and hand on, only what IT holds.
//!
//! M0 inserts document 1; M2, which has not heard it, inserts document 1 too, later by the clock (e0); then M0 deletes
//! its own (e1), the newest of the three. M1 takes M0's writes and not M2's. The client reads M1 (no document 1), opens at
//! M1's tail, is sent one event of another document (written on M3, taken by M1 and by M2), and resumes on M2. Every
//! step between members is the transport's `sync_once`. Claims are written as WHAT SHOULD HOLD. A failure at a
//! "premise:" line says nothing about the product.

use std::sync::Arc;
use std::time::Duration;

use bson::doc;
use kimmy_cluster::transport::{serve_with, sync_once};
use kimmy_core::{DocId, Hlc, MergePolicy, OpKind, ResumeToken, Stamp, VersionVector};
use kimmy_storage::{
    ChangeEvent, ChangeStream, CollectionMeta, Engine, WalkScope, WatchOptions, WatchScope,
};
use tokio::net::TcpListener;

const SECRET: &str = "a-shared-cluster-secret";

struct Member {
    engine: Arc<Engine>,
    addr: std::net::SocketAddr,
    _dir: tempfile::TempDir,
}

async fn member() -> Member {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let tls = Arc::new(kimmy_cluster::tls::ClusterTls::new().expect("cluster TLS"));
    tokio::spawn(serve_with(
        Arc::clone(&engine),
        listener,
        SECRET.to_string(),
        None,
        None,
        None,
        tls,
        None,
    ));
    Member { engine, addr, _dir: dir }
}

fn later() {
    std::thread::sleep(Duration::from_millis(5));
}

fn holds_all(of: &Engine, vector: &VersionVector) -> bool {
    of.witnessed_vector().unwrap().behind(vector).is_none()
}

/// The transport's own pull, until `to` has nothing left to take from `from`.
async fn pull(to: &Member, from: &Member) {
    for _ in 0..40 {
        if holds_all(&to.engine, &from.engine.version_vector().unwrap()) {
            return;
        }
        sync_once(&to.engine, from.addr, SECRET, None).await.expect("premise: a pull");
    }
    panic!("premise: the pull reaches the sender's tail");
}

fn orders(e: &Engine) -> CollectionMeta {
    e.get_collection("shop", "orders").unwrap()
}

fn one() -> DocId {
    DocId::Int64(1)
}

fn live(e: &Engine) -> bool {
    e.get(&orders(e), &one()).unwrap().is_some()
}

fn claims(e: &Engine, write: &Stamp) -> bool {
    e.witnessed_vector().unwrap().get(write.origin()) >= write.hlc
}

/// The newest entry of `kind` for document 1 in this member's log.
fn its_entry(e: &Engine, kind: OpKind) -> Stamp {
    e.entries_for_peer(Hlc::ZERO, 100_000, WalkScope::Background)
        .unwrap()
        .entries
        .into_iter()
        .filter(|x| x.kind == kind && x.doc_id.as_ref() == Some(&one()))
        .map(|x| x.stamp)
        .max()
        .expect("premise: an entry of document 1")
}

fn covers(token: &ResumeToken, write: &Stamp) -> bool {
    token.issued.as_ref().expect("premise: an issued token").delivered.get(write.origin())
        >= write.hlc
}

/// What the stream sends of document 1 until it is quiet for a second: each event's entry stamp, its shown operation,
/// its shown text and its token; an end as `None`.
type Sent = Vec<Option<(Stamp, &'static str, Option<String>, ResumeToken)>>;

async fn drain_one(e: &Engine, stream: &mut ChangeStream) -> Sent {
    let mut sent = Vec::new();
    while let Ok(Some(event)) = tokio::time::timeout(Duration::from_secs(1), stream.next(e)).await {
        if let ChangeEvent::Invalidate { .. } = event {
            sent.push(None);
            return sent;
        }
        let ChangeEvent::Change { entry, token, .. } = &event else { unreachable!() };
        if entry.doc_id.as_ref() == Some(&one())
            && let Some(shown) = event.shown()
        {
            let text = shown.document.and_then(|d| d.get_str("text").ok().map(String::from));
            sent.push(Some((entry.stamp, shown.operation, text, token.clone())));
        }
    }
    sent
}

fn resume(on: &Member, token: &ResumeToken) -> ChangeStream {
    let id = orders(&on.engine).id;
    on.engine
        .watch(
            WatchScope::Collection(id),
            WatchOptions { resume_after: Some(token.clone()), ..Default::default() },
        )
        .expect("premise: the resume is served")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Latest {
    /// M0's latest write of document 1 deletes it (NR-29, NR-30).
    Delete,
    /// M0's latest write of document 1 changes it, and so beats M2's insert (FS-13).
    Update,
}

struct World {
    m0: Member,
    m1: Member,
    m2: Member,
    m3: Member,
    /// M2's insert (e0), which M1 never takes.
    theirs: Stamp,
    /// M0's latest write (e1), the newest of document 1.
    latest: Stamp,
}

async fn world(policy: MergePolicy, last: Latest) -> World {
    let (m0, m1, m2, m3) = (member().await, member().await, member().await, member().await);
    m0.engine.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    for other in [&m1, &m2, &m3] {
        pull(other, &m0).await;
    }
    later();
    m0.engine.insert(&orders(&m0.engine), doc! { "_id": 1i64, "text": "from M0" }).unwrap();
    let ours = its_entry(&m0.engine, OpKind::Insert);
    later();
    m2.engine.insert(&orders(&m2.engine), doc! { "_id": 1i64, "text": "from M2" }).unwrap();
    let theirs = its_entry(&m2.engine, OpKind::Insert);
    later();
    let latest = match last {
        Latest::Delete => {
            assert!(m0.engine.delete(&orders(&m0.engine), &one()).unwrap(), "premise: M0 deletes");
            its_entry(&m0.engine, OpKind::Delete)
        }
        Latest::Update => {
            m0.engine
                .replace(
                    &orders(&m0.engine),
                    &one(),
                    doc! { "_id": 1i64, "text": "M0 again" },
                    false,
                )
                .unwrap();
            // The newest entry of document 1 in M0's log: the change, whatever kind the engine logs it as.
            m0.engine
                .entries_for_peer(Hlc::ZERO, 100_000, WalkScope::Background)
                .unwrap()
                .entries
                .into_iter()
                .filter(|x| x.doc_id.as_ref() == Some(&one()))
                .map(|x| x.stamp)
                .max()
                .expect("premise: the change's entry")
        }
    };
    assert!(ours.hlc < theirs.hlc && theirs.hlc < latest.hlc, "premise: e1 is the newest");
    pull(&m1, &m0).await;
    assert!(
        !m0.engine.has_oplog_entry(&theirs).unwrap() && !claims(&m1.engine, &theirs),
        "premise: e0 is in neither M0's log nor M1's vector"
    );
    assert!(claims(&m1.engine, &latest), "premise: M1 holds e1");
    World { m0, m1, m2, m3, theirs, latest }
}

/// The client opens at M1's tail, then is sent the event of another document, written on M3 and taken by M1 and M2.
/// Returns its token.
async fn open_on_m1_and_take_one_event(w: &World) -> ResumeToken {
    let id = orders(&w.m1.engine).id;
    let mut stream =
        w.m1.engine.watch(WatchScope::Collection(id), WatchOptions::default()).unwrap();
    later();
    w.m3.engine.insert(&orders(&w.m3.engine), doc! { "_id": 2i64, "text": "two" }).unwrap();
    pull(&w.m1, &w.m3).await;
    pull(&w.m2, &w.m3).await;
    let token = loop {
        let event = tokio::time::timeout(Duration::from_secs(5), stream.next(&w.m1.engine))
            .await
            .expect("premise: an event")
            .expect("premise: the stream goes on");
        let ChangeEvent::Change { entry, token, .. } = event else {
            panic!("premise: the stream goes on: {event:?}")
        };
        assert_ne!(entry.doc_id, Some(one()), "premise: nothing of document 1 is shown on M1");
        if entry.doc_id == Some(DocId::Int64(2)) {
            break token;
        }
    };
    assert!(covers(&token, &w.latest), "premise: the token's vector covers e1");
    assert!(!covers(&token, &w.theirs), "premise: and not e0");
    assert!(live(&w.m2.engine), "premise: M2 holds its document 1 (e0)");
    assert!(
        !claims(&w.m2.engine, &w.latest),
        "premise: M2 lacks e1, and its vector does not claim it"
    );
    token
}

/// NR-29: the resume on M2 is sent e0; after e1 reaches M2, THE CLIENT IS SENT THE DELETE.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_the_token_covered_and_the_member_lacked_is_sent_when_it_arrives() {
    let w = world(MergePolicy::Document, Latest::Delete).await;
    let token = open_on_m1_and_take_one_event(&w).await;
    let mut stream = resume(&w.m2, &token);
    let mut sent = drain_one(&w.m2.engine, &mut stream).await;
    assert!(
        sent.iter().flatten().any(|(stamp, ..)| *stamp == w.theirs),
        "premise: M2 sends the client e0"
    );
    pull(&w.m2, &w.m0).await;
    assert!(!live(&w.m2.engine), "premise: e1 reaches M2 and wins");
    sent.extend(drain_one(&w.m2.engine, &mut stream).await);
    assert!(
        sent.iter()
            .flatten()
            .any(|(stamp, operation, ..)| *stamp == w.latest && *operation == "delete"),
        "CLAIM: the client is sent the delete: {:?}",
        sent.iter().map(|s| s.as_ref().map(|(_, op, ..)| *op)).collect::<Vec<_>>()
    );
}

/// NR-30 (i): the vector handed on. The client resumes on M2, is sent e0, and returns to M1 with M2's token before e1
/// reaches M2 (premises: M2's token was issued after its resume; M1 held e1 before the second resume, and holds what
/// the client was shown on M2). M1 SENDS THE DELETE.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn back_on_the_member_that_holds_the_delete_the_client_is_sent_it() {
    let w = world(MergePolicy::Document, Latest::Delete).await;
    let token = open_on_m1_and_take_one_event(&w).await;
    let mut on_m2 = resume(&w.m2, &token);
    let sent = drain_one(&w.m2.engine, &mut on_m2).await;
    drop(on_m2);
    let from_m2 = sent
        .iter()
        .flatten()
        .find(|(stamp, ..)| *stamp == w.theirs)
        .map(|(.., token)| token.clone())
        .expect("premise: M2 sends the client e0");
    assert_eq!(
        from_m2.issued.as_ref().map(|i| i.by),
        Some(w.m2.engine.origin()),
        "premise: M2's token, issued after its resume"
    );
    assert!(!claims(&w.m2.engine, &w.latest), "premise: e1 has not reached M2");
    // M1 takes what the client was shown on M2 (e0, which loses there to e1 and is kept marked).
    pull(&w.m1, &w.m2).await;
    assert!(
        holds_all(
            &w.m1.engine,
            from_m2.issued.as_ref().and_then(|i| i.h.as_ref()).expect("premise: H")
        ),
        "premise: M1 holds what the client was shown"
    );
    assert!(w.m1.engine.has_oplog_entry(&w.latest).unwrap(), "premise: M1 holds e1");

    let mut back = resume(&w.m1, &from_m2);
    let again = drain_one(&w.m1.engine, &mut back).await;

    assert!(
        again
            .iter()
            .flatten()
            .any(|(stamp, operation, ..)| *stamp == w.latest && *operation == "delete"),
        "CLAIM: M1 sends the delete: {:?}",
        again.iter().map(|s| s.as_ref().map(|(_, op, ..)| *op)).collect::<Vec<_>>()
    );
}

/// NR-30 (ii): `field`. M0's latest write changes document 1. The client reads and opens on M1, which holds e1; takes a
/// later event; resumes on M2, which lacks e1; M2 writes document 3, and the client takes that event's token; the
/// client resumes on M1 with M2's token, e1 now below M1's boundary (premise). M1 SENDS document 1's current state.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn back_on_a_field_member_the_client_is_sent_the_documents_current_state() {
    let w = world(MergePolicy::Field, Latest::Update).await;
    let token = open_on_m1_and_take_one_event(&w).await;
    let mut on_m2 = resume(&w.m2, &token);
    drain_one(&w.m2.engine, &mut on_m2).await;
    later();
    w.m2.engine.insert(&orders(&w.m2.engine), doc! { "_id": 3i64, "text": "three" }).unwrap();
    let from_m2 = loop {
        let event = tokio::time::timeout(Duration::from_secs(5), on_m2.next(&w.m2.engine))
            .await
            .expect("premise: M2 sends document 3")
            .expect("premise: the stream goes on");
        if let ChangeEvent::Change { entry, token, .. } = event
            && entry.doc_id == Some(DocId::Int64(3))
        {
            break token;
        }
    };
    drop(on_m2);
    assert!(!claims(&w.m2.engine, &w.latest), "premise: e1 has not reached M2");
    pull(&w.m1, &w.m2).await;
    assert!(
        holds_all(
            &w.m1.engine,
            from_m2.issued.as_ref().and_then(|i| i.h.as_ref()).expect("premise: H")
        ),
        "premise: M1 holds what the client was shown"
    );
    let now = w.m1.engine.get(&orders(&w.m1.engine), &one()).unwrap();

    let mut back = resume(&w.m1, &from_m2);
    let again = drain_one(&w.m1.engine, &mut back).await;

    let shown_now = now.and_then(|d| d.get_str("text").ok().map(String::from));
    assert!(
        again
            .iter()
            .flatten()
            .any(|(_, operation, text, _)| *operation != "delete" && *text == shown_now),
        "CLAIM: M1 sends document 1's current state ({shown_now:?}): {:?}",
        again
            .iter()
            .map(|s| s.as_ref().map(|(_, op, text, _)| (*op, text.clone())))
            .collect::<Vec<_>>()
    );
}

/// FS-13's first leg: `document`, M0's latest write an UPDATE of its own insert (e1), which beats e0. The token's
/// vector covers e1, H does not name it, and M2 lacks it at the resume. After the resume e1 arrives and wins: IT IS SENT.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_covered_write_the_member_lacked_is_sent_when_it_arrives_and_wins() {
    let w = world(MergePolicy::Document, Latest::Update).await;
    let token = open_on_m1_and_take_one_event(&w).await;
    assert!(
        token
            .issued
            .as_ref()
            .and_then(|i| i.h.as_ref())
            .is_some_and(|h| h.get(w.latest.origin()) < w.latest.hlc),
        "premise: H does not name e1"
    );
    let mut stream = resume(&w.m2, &token);
    let mut sent = drain_one(&w.m2.engine, &mut stream).await;
    pull(&w.m2, &w.m0).await;
    assert_eq!(
        w.m2.engine.document_stamp(&orders(&w.m2.engine), &one()).unwrap(),
        Some(w.latest),
        "premise: e1 arrives at M2 and wins"
    );
    sent.extend(drain_one(&w.m2.engine, &mut stream).await);
    assert!(
        sent.iter().flatten().any(|(stamp, ..)| *stamp == w.latest),
        "CLAIM: e1 is sent: {:?}",
        sent.iter().map(|s| s.as_ref().map(|(stamp, op, ..)| (*stamp, *op))).collect::<Vec<_>>()
    );
}
