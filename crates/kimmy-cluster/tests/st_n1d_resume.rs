//! Unit ST, pair 4b (N1-D; ST plan, draft 13e, 3.5.4 and 4.5), rows NR-1, NR-1c and NR-14: the coder's probe of fault
//! 13 (unitST/evidence/probe-doc-resume-overwritten.patch, 80e73bd7) as rows. A `document` collection's change stream
//! resumed on ANOTHER member: the client must not end holding an overwritten document.
//!
//! Two writes of one document, made on two members that have not heard each other: C's s', then B's u, which is the
//! later and so the one every member keeps. M1 takes u alone; the client streams on M1, is sent u and then another
//! write, and resumes on M2. Every member's order of arrival is made by the transport's own `sync_once`. Claims are
//! written as WHAT SHOULD HOLD. A failure at a "premise:" line says nothing about the product.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use bson::doc;
use kimmy_cluster::transport::{serve_with, sync_once};
use kimmy_core::{DocId, MergePolicy, ResumeToken, Stamp, VersionVector};
use kimmy_storage::{ChangeEvent, ChangeStream, CollectionMeta, Engine, WatchOptions, WatchScope};
use tokio::net::TcpListener;

const SECRET: &str = "a-shared-cluster-secret";
const BASE: &str = "base";
const OLDER: &str = "OLDER, written on C";
const NEWER: &str = "NEWER, written on B";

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
    for _ in 0..20 {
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

fn stored_text(e: &Engine) -> String {
    let held = e.get(&orders(e), &one()).unwrap().expect("premise: document 1");
    held.get_str("text").unwrap().to_string()
}

fn stored_stamp(e: &Engine) -> Stamp {
    e.document_stamp(&orders(e), &one()).unwrap().expect("premise: document 1")
}

fn holds(e: &Engine, stamp: &Stamp) -> bool {
    e.has_oplog_entry(stamp).unwrap()
}

/// What a client keeps by applying each event it is SHOWN: the text of each document, by id.
type ClientCopy = BTreeMap<String, String>;

/// Apply one document event as a client does; answers its entry's stamp, the text it showed, and its token.
fn apply(
    copy: &mut ClientCopy,
    event: &ChangeEvent,
) -> Option<(Stamp, Option<String>, ResumeToken)> {
    let ChangeEvent::Change { entry, token, .. } = event else {
        panic!("premise: the stream goes on: {event:?}")
    };
    let shown = event.shown()?;
    let id = format!("{:?}", entry.doc_id.as_ref().expect("premise: a document id"));
    let text = match shown.operation {
        "delete" => None,
        _ => shown.document.and_then(|document| document.get_str("text").ok().map(String::from)),
    };
    match &text {
        Some(text) => copy.insert(id, text.clone()),
        None => copy.remove(&id),
    };
    Some((entry.stamp, text, token.clone()))
}

async fn next_document(
    engine: &Engine,
    stream: &mut ChangeStream,
    copy: &mut ClientCopy,
) -> (Stamp, Option<String>, ResumeToken) {
    loop {
        let event = tokio::time::timeout(Duration::from_secs(5), stream.next(engine))
            .await
            .expect("premise: an event")
            .expect("premise: the stream goes on");
        if let Some(sent) = apply(copy, &event) {
            return sent;
        }
    }
}

/// The text of every document event the stream sends until it is quiet for a second.
async fn drain(engine: &Engine, stream: &mut ChangeStream, copy: &mut ClientCopy) -> Vec<String> {
    let mut sent = Vec::new();
    while let Ok(Some(event)) =
        tokio::time::timeout(Duration::from_secs(1), stream.next(engine)).await
    {
        if let Some((_, text, _)) = apply(copy, &event) {
            sent.push(text.unwrap_or_else(|| "(no document)".into()));
        }
    }
    sent
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SecondMemberTakes {
    /// C's older write, then B's: both are appended, s' first.
    OlderFirst,
    /// B's, then C's, which loses and is kept marked, never an event.
    NewerFirst,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ResumesOn {
    TheSecondMember,
    /// The member that issued the token, after a write of another document made on it after the token's entry.
    TheFirstAgain,
}

/// What the client was sent after the resume, in order, and what its copy of document 1 ends as.
struct Outcome {
    sent: Vec<String>,
    client: Option<String>,
}

async fn run(
    order: SecondMemberTakes,
    on: ResumesOn,
    scope: fn(&CollectionMeta) -> WatchScope,
) -> Outcome {
    let (b, c, m1, m2) = (member().await, member().await, member().await, member().await);
    let first = m1
        .engine
        .create_collection_with_policy("shop", "orders", MergePolicy::Document, None)
        .unwrap();
    assert_eq!(orders(&m1.engine).merge_policy, MergePolicy::Document, "premise: `document`");
    m1.engine.insert(&first, doc! { "_id": 1i64, "text": BASE }).unwrap();
    for other in [&b, &c, &m2] {
        pull(other, &m1).await;
        assert_eq!(stored_text(&other.engine), BASE, "premise: every member holds the base");
    }
    later();
    c.engine
        .replace(&orders(&c.engine), &one(), doc! { "_id": 1i64, "text": OLDER }, false)
        .unwrap();
    let older = stored_stamp(&c.engine);
    later();
    b.engine
        .replace(&orders(&b.engine), &one(), doc! { "_id": 1i64, "text": NEWER }, false)
        .unwrap();
    let newer = stored_stamp(&b.engine);
    assert!(newer.hlc > older.hlc, "premise: B's write is the later one");

    // The client streams on M1, which takes B's write alone.
    let mut copy = ClientCopy::new();
    let mut stream = m1.engine.watch(scope(&first), WatchOptions::default()).unwrap();
    pull(&m1, &b).await;
    let (stamp, text, _) = next_document(&m1.engine, &mut stream, &mut copy).await;
    assert_eq!((stamp, text.as_deref()), (newer, Some(NEWER)), "premise: M1 sends B's write");
    m1.engine.insert(&orders(&m1.engine), doc! { "_id": 2i64, "text": "another" }).unwrap();
    let (second, _, token) = next_document(&m1.engine, &mut stream, &mut copy).await;
    drop(stream);
    let issued = token.issued.clone().expect("premise: an issued token");
    assert_eq!(issued.by, m1.engine.origin(), "premise: issued by M1");
    assert!(issued.delivered.get(newer.origin()) >= newer.hlc, "premise: the token covers u");
    assert!(issued.delivered.get(older.origin()) < older.hlc, "premise: and not s'");
    assert!(
        holds(&m1.engine, &newer) && !holds(&m1.engine, &older),
        "premise: M1's log has u and not s'"
    );

    match order {
        SecondMemberTakes::OlderFirst => {
            pull(&m2, &c).await;
            assert!(
                holds(&m2.engine, &older) && !holds(&m2.engine, &newer),
                "premise: M2 appends s' first"
            );
            pull(&m2, &b).await;
            assert!(holds(&m2.engine, &newer), "premise: then u");
            let order: Vec<Stamp> =
                m2.engine.read_arrival_from(0, 100_000).unwrap().iter().map(|e| e.stamp).collect();
            let at = |stamp: &Stamp| order.iter().position(|s| s == stamp);
            assert!(
                at(&older).is_some_and(|o| at(&newer).is_some_and(|n| o < n)),
                "premise: s' lies before u in M2's arrival order"
            );
        }
        SecondMemberTakes::NewerFirst => {
            pull(&m2, &b).await;
            pull(&m2, &c).await;
            assert!(holds(&m2.engine, &newer), "premise: M2 appends u");
        }
    }
    pull(&m2, &m1).await;
    assert!(holds(&m2.engine, &second), "premise: M2 holds the token's entry");
    assert!(
        holds_all(&m2.engine, issued.h.as_ref().expect("premise: the token carries H")),
        "premise: M2 holds all of H"
    );
    assert_eq!(stored_text(&m2.engine), NEWER, "premise: M2 stores u");

    let on_engine = match on {
        ResumesOn::TheSecondMember => &m2.engine,
        ResumesOn::TheFirstAgain => {
            m1.engine.insert(&orders(&m1.engine), doc! { "_id": 3i64, "text": "third" }).unwrap();
            &m1.engine
        }
    };
    let mut resumed = on_engine
        .watch(scope(&first), WatchOptions { resume_after: Some(token), ..Default::default() })
        .expect("premise: the resume is served");
    let mut sent = drain(on_engine, &mut resumed, &mut copy).await;

    // C's write reaches M1 too: it loses there, and is kept marked.
    pull(&m1, &c).await;
    assert!(holds_all(&m1.engine, &c.engine.version_vector().unwrap()), "premise: M1 took C's");
    if on == ResumesOn::TheFirstAgain {
        m1.engine.insert(&orders(&m1.engine), doc! { "_id": 4i64, "text": "fourth" }).unwrap();
    }
    sent.extend(drain(on_engine, &mut resumed, &mut copy).await);
    Outcome { sent, client: copy.get(&format!("{:?}", one())).cloned() }
}

fn collection(meta: &CollectionMeta) -> WatchScope {
    WatchScope::Collection(meta.id)
}

fn database(_: &CollectionMeta) -> WatchScope {
    WatchScope::Database("shop".into())
}

/// NR-1: M2 took s' first, then u. Premise: `another` is sent. Claim: s' is not sent, and the client ends with u.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resume_on_a_member_that_took_the_older_write_first_is_not_sent_it() {
    let out = run(SecondMemberTakes::OlderFirst, ResumesOn::TheSecondMember, collection).await;
    assert!(out.sent.iter().any(|t| t == "another"), "premise: `another` is sent: {:?}", out.sent);
    assert_eq!(
        (out.sent.iter().any(|t| t == OLDER), out.client.as_deref()),
        (false, Some(NEWER)),
        "CLAIM: s' is not sent, and the client ends with u: {:?}",
        out.sent
    );
}

/// NR-1c (a), a guard: M2 took u first; s' loses there. Only `another` is sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resume_on_a_member_that_took_the_newer_write_first_is_sent_only_what_followed() {
    let out = run(SecondMemberTakes::NewerFirst, ResumesOn::TheSecondMember, collection).await;
    assert_eq!(out.sent, vec!["another".to_string()], "CLAIM: only `another` is sent");
}

/// NR-1c (b), a guard: the resume on the member that issued the token. A write of another document made on M1 after
/// the token's entry and before the resume is the FIRST thing sent; a write made after M1 takes s' is the next.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resume_on_the_issuing_member_is_sent_its_later_writes_in_order() {
    let out = run(SecondMemberTakes::OlderFirst, ResumesOn::TheFirstAgain, collection).await;
    assert_eq!(
        out.sent,
        vec!["third".to_string(), "fourth".to_string()],
        "CLAIM: the write before the resume, then the write after the pull"
    );
}

/// NR-14: NR-1's world on a database stream, through storage. Claim: s' is not sent, and the stream ends with u.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_database_streams_resume_is_not_sent_the_older_write() {
    let out = run(SecondMemberTakes::OlderFirst, ResumesOn::TheSecondMember, database).await;
    assert!(out.sent.iter().any(|t| t == "another"), "premise: `another` is sent: {:?}", out.sent);
    assert_eq!(
        (out.sent.iter().any(|t| t == OLDER), out.client.as_deref()),
        (false, Some(NEWER)),
        "CLAIM: s' is not sent, and the stream ends with u: {:?}",
        out.sent
    );
}
