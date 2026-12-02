//! Unit ST, pair 4a (N1 and the one read; ST plan, draft 13d, 3.5.1 to 3.5.3, 3.5.5 and 4.5): every SHOWN stream's
//! token carries H, a vector at or above every write that shaped a document its client was shown; a member serves a
//! resume only once its witnessed vector holds H, and until then answers "not yet", naming the members it is behind;
//! a refusal answers first.
//!
//! "Not yet" is read through `crate::watch::not_yet_of`, named before it exists. Claims are written as what should
//! hold; a failure at a "premise:" line says nothing about the product.

use std::sync::Arc;

use bson::{Document, doc};
use kimmy_core::{CollectionId, DocId, Hlc, MergePolicy, NodeId, OplogEntry, ResumeToken};
use redb::ReadableDatabase;

use crate::watch::{ChangeEvent, ChangeStream, WatchOptions, WatchScope};
use crate::{Engine, RetentionPolicy, SnapshotProgress, WalkScope};

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

fn everything(from: &Engine) -> Vec<OplogEntry> {
    from.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
}

fn own_writes(of: &Engine) -> Vec<OplogEntry> {
    everything(of)
        .into_iter()
        .filter(|e| e.stamp.node == of.node_id() && e.kind.is_document())
        .collect()
}

fn later() {
    std::thread::sleep(std::time::Duration::from_millis(5));
}

fn orders_id() -> CollectionId {
    CollectionId::derive("shop", "orders")
}

fn orders(e: &Engine) -> crate::CollectionMeta {
    e.get_collection("shop", "orders").unwrap()
}

fn x() -> DocId {
    DocId::Int64(1)
}

fn held(e: &Engine, id: &DocId) -> Option<Document> {
    e.get(&orders(e), id).unwrap()
}

/// A whole-document write of `id`, with `field` set to `value`: its entry.
fn set(e: &Engine, id: &DocId, field: &str, value: &str) -> OplogEntry {
    let mut document = held(e, id).expect("premise: the document to change");
    document.insert(field, value);
    e.replace(&orders(e), id, document, false).unwrap();
    own_writes(e).pop().expect("premise: the write's entry")
}

/// A new document `id` of `orders`: its entry.
fn insert(e: &Engine, id: i64) -> OplogEntry {
    e.insert(&orders(e), doc! { "_id": id, "w": "new" }).unwrap();
    own_writes(e).pop().expect("premise: the insert's entry")
}

fn open(e: &Engine, scope: WatchScope, token: Option<ResumeToken>) -> crate::Result<ChangeStream> {
    e.watch(scope, WatchOptions { resume_after: token, ..Default::default() })
}

fn coll() -> WatchScope {
    WatchScope::Collection(orders_id())
}

async fn drain(stream: &mut ChangeStream, e: &Engine) -> Vec<ChangeEvent> {
    let mut out = Vec::new();
    while let Ok(Some(event)) =
        tokio::time::timeout(std::time::Duration::from_millis(700), stream.next(e)).await
    {
        let ends = matches!(event, ChangeEvent::Invalidate { .. });
        out.push(event);
        if ends {
            break;
        }
    }
    out
}

fn last_token(events: &[ChangeEvent]) -> ResumeToken {
    events
        .iter()
        .rev()
        .find_map(|event| match event {
            ChangeEvent::Change { token, .. } => Some(token.clone()),
            ChangeEvent::Invalidate { .. } => None,
        })
        .expect("premise: the stream handed something")
}

/// The stamps of the document entries `events` handed, in order.
fn handed(events: &[ChangeEvent]) -> Vec<kimmy_core::Stamp> {
    events
        .iter()
        .filter_map(|event| match event {
            ChangeEvent::Change { entry, .. } if entry.kind.is_document() => Some(entry.stamp),
            _ => None,
        })
        .collect()
}

/// The members a "not yet" answer names, where the open was one; `None` for any other outcome.
fn not_yet(outcome: &crate::Result<ChangeStream>) -> Option<Vec<NodeId>> {
    match outcome {
        Err(error) => crate::watch::not_yet_of(error),
        Ok(_) => None,
    }
}

fn refused(outcome: &crate::Result<ChangeStream>) -> bool {
    matches!(outcome, Err(crate::StorageError::Core(kimmy_core::Error::ResumeTokenExpired)))
}

fn covers(token: &ResumeToken, entry: &OplogEntry) -> bool {
    token.issued.as_ref().is_some_and(|i| i.delivered.get(entry.stamp.origin()) >= entry.stamp.hlc)
}

/// `a` makes `orders` of `policy` and inserts X; each of `others` takes it.
fn members(policy: MergePolicy, n: usize) -> (Vec<Arc<Engine>>, Vec<tempfile::TempDir>) {
    let (mut engines, mut dirs) = (Vec::new(), Vec::new());
    for _ in 0..n {
        let (e, d) = engine();
        engines.push(Arc::new(e));
        dirs.push(d);
    }
    let made = engines[0].create_collection_with_policy("shop", "orders", policy, None).unwrap();
    engines[0].insert(&made, doc! { "_id": 1i64, "a": "0", "tag": "x" }).unwrap();
    let first = everything(&engines[0]);
    for other in &engines[1..] {
        other.apply_batch(&first).unwrap();
    }
    (engines, dirs)
}

/// On `m1`, a tail stream (`scope`) is shown u (a change of X) and then v (a new document): the token of v, which the
/// stream took past the tail of u's batch, so its vector covers u.
async fn shown_u_then_v(m1: &Engine, scope: WatchScope) -> (OplogEntry, OplogEntry, ResumeToken) {
    let mut stream = open(m1, scope, None).expect("premise: the tail opens");
    let u = set(m1, &x(), "tag", "u");
    assert_eq!(handed(&drain(&mut stream, m1).await), vec![u.stamp], "premise: u shown");
    later();
    let v = insert(m1, 2);
    let events = drain(&mut stream, m1).await;
    assert_eq!(handed(&events), vec![v.stamp], "premise: v shown");
    let token = last_token(&events);
    assert!(covers(&token, &u), "premise: the token is past the tail of u");
    (u, v, token)
}

// -- NR-7: behind, then served (a `field` leg and a `document` leg); NR-15: the wider scopes ----------------------------

/// The client was shown u and v on M1; it resumes on M2, which lacks both: "not yet", naming M1, and no `410`. M2 takes
/// them; the SAME token is served, and after what the replay owes (v, the token's own entry, which its vector does not
/// cover) the next thing sent is a further write made ON M2.
async fn behind_then_served(policy: MergePolicy, scope: WatchScope) {
    let (m, _dirs) = members(policy, 2);
    let (m1, m2) = (&m[0], &m[1]);
    let (u, v, token) = shown_u_then_v(m1, scope.clone()).await;
    assert!(
        m2.witnessed_vector().unwrap().get(m1.origin()) < u.stamp.hlc,
        "premise: M2 lacks u and v"
    );

    let first = open(m2, scope.clone(), Some(token.clone()));
    let waited = not_yet(&first);
    drop(first);
    m2.apply_batch(&[u, v.clone()]).unwrap();
    let mut served =
        open(m2, scope, Some(token)).expect("premise: the same token is served once M2 holds it");
    let w = insert(m2, 3);
    let events = drain(&mut served, m2).await;

    assert_eq!(
        (waited, handed(&events)),
        (Some(vec![m1.node_id()]), vec![v.stamp, w.stamp]),
        "CLAIM: not yet, naming M1; then served, the replay's v and then M2's own later write: {events:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_on_a_member_behind_what_it_was_shown_waits_and_then_is_served_field() {
    behind_then_served(MergePolicy::Field, coll()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_on_a_member_behind_what_it_was_shown_waits_and_then_is_served_document() {
    behind_then_served(MergePolicy::Document, coll()).await;
}

/// NR-15: a database stream's token, shown u and v, waits the same way on a member that lacks them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_database_streams_resume_waits_for_what_it_was_shown() {
    behind_then_served(MergePolicy::Field, WatchScope::Database("shop".into())).await;
}

/// NR-15: a SHOWN cluster stream's token, likewise.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shown_cluster_streams_resume_waits_for_what_it_was_shown() {
    behind_then_served(MergePolicy::Document, WatchScope::Cluster).await;
}

// -- FS-5: the wait, naming e1's writer -------------------------------------------------------------------------------

/// FS-5: `field`. W writes e1 (a change of X) and M1 takes it; M1's stream is shown e1, then M1's own e2 (a new
/// document). The client resumes on M2, which holds e2 and lacks e1: "not yet", naming W. e1 arrives; the resume is
/// served, and a consumer that keeps X from the events ends with M2's document.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_waits_for_the_write_it_lacks_naming_its_writer() {
    let (m, _dirs) = members(MergePolicy::Field, 3);
    let (m1, m2, w) = (&m[0], &m[1], &m[2]);
    let mut stream = open(m1, coll(), None).expect("premise: the tail opens");
    let e1 = set(w, &x(), "tag", "e1");
    m1.apply_batch(std::slice::from_ref(&e1)).unwrap();
    let first = drain(&mut stream, m1).await;
    assert_eq!(handed(&first), vec![e1.stamp], "premise: M1 sent e1");
    let shown_x = first.iter().find_map(ChangeEvent::shown).and_then(|s| s.document);
    later();
    let e2 = insert(m1, 2);
    let events = drain(&mut stream, m1).await;
    assert_eq!(handed(&events), vec![e2.stamp], "premise: M1 sent e2");
    let token = last_token(&events);
    m2.apply_batch(std::slice::from_ref(&e2)).unwrap();
    assert!(
        m2.witnessed_vector().unwrap().get(w.origin()) < e1.stamp.hlc,
        "premise: M2 holds e2 and lacks e1"
    );

    let waiting = open(m2, coll(), Some(token.clone()));
    let waited = not_yet(&waiting);
    drop(waiting);
    m2.apply_batch(std::slice::from_ref(&e1)).unwrap();
    let mut served = open(m2, coll(), Some(token)).expect("premise: served once M2 holds e1");
    let after: Vec<Document> = drain(&mut served, m2)
        .await
        .iter()
        .filter(|e| matches!(e, ChangeEvent::Change { entry, .. } if entry.doc_id == Some(x())))
        .filter_map(ChangeEvent::shown)
        .filter_map(|s| s.document)
        .collect();
    let consumer = after.last().cloned().or(shown_x);

    assert_eq!(
        (waited, consumer),
        (Some(vec![w.node_id()]), held(m2, &x())),
        "CLAIM: not yet, naming e1's writer; then served, and the consumer ends with M2's document"
    );
}

/// FS-12 under N1 (the healthy world: no claim planted). FS-5's world: W writes e1 (a change of X), M1 takes it and
/// shows e1, then its own e2; M2 holds e2 and lacks e1, and its witnessed vector does not claim e1 (premise). The first
/// resume on M2 waits, naming W: M2 hands out no token of its own until it holds e1. e1 arrives; the resume is served;
/// M2 sends e3, its own write of another document. The client reconnects to M2 with M2's own token for e3 (premises:
/// issued by M2, covering e1, which M2 holds): served, and a consumer that keeps X from the events ends with M2's
/// document.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_second_reconnect_is_reached_only_once_the_member_holds_what_the_first_was_shown() {
    let (m, _dirs) = members(MergePolicy::Field, 3);
    let (m1, m2, w) = (&m[0], &m[1], &m[2]);
    let mut stream = open(m1, coll(), None).expect("premise: the tail opens");
    let e1 = set(w, &x(), "tag", "e1");
    m1.apply_batch(std::slice::from_ref(&e1)).unwrap();
    let first = drain(&mut stream, m1).await;
    assert_eq!(handed(&first), vec![e1.stamp], "premise: M1 sent e1");
    later();
    let e2 = insert(m1, 2);
    let events = drain(&mut stream, m1).await;
    assert_eq!(handed(&events), vec![e2.stamp], "premise: M1 sent e2");
    let m1_token = last_token(&events);
    m2.apply_batch(std::slice::from_ref(&e2)).unwrap();
    assert!(
        m2.witnessed_vector().unwrap().get(w.origin()) < e1.stamp.hlc,
        "premise: M2 holds e2, lacks e1, and does not claim it"
    );

    let waiting = open(m2, coll(), Some(m1_token.clone()));
    let waited = not_yet(&waiting);
    drop(waiting);
    m2.apply_batch(std::slice::from_ref(&e1)).unwrap();
    let mut on_m2 = open(m2, coll(), Some(m1_token)).expect("premise: served once M2 holds e1");
    let before = drain(&mut on_m2, m2).await;
    later();
    let e3 = insert(m2, 3);
    let third = drain(&mut on_m2, m2).await;
    assert_eq!(handed(&third), vec![e3.stamp], "premise: M2 sent e3");
    let own = last_token(&third);
    assert!(
        own.issued.as_ref().is_some_and(|i| i.by == m2.origin()) && covers(&own, &e1),
        "premise: M2's own token, covering e1"
    );
    drop(on_m2);
    let again = open(m2, coll(), Some(own));
    let shown_x: Vec<Document> = first
        .iter()
        .chain(&before)
        .chain(&third)
        .filter(|e| matches!(e, ChangeEvent::Change { entry, .. } if entry.doc_id == Some(x())))
        .filter_map(ChangeEvent::shown)
        .filter_map(|s| s.document)
        .collect();

    assert_eq!(
        (waited, again.is_ok(), shown_x.last().cloned()),
        (Some(vec![w.node_id()]), true, held(m2, &x())),
        "CLAIM: the first resume waits, naming W; the second reconnect with M2's own token is served; the consumer ends \
         with M2's document: {:?}",
        again.as_ref().err()
    );
}

// -- NR-5: H and a page ---------------------------------------------------------------------------------------------

/// NR-5: `field`, three members. M0's write u of X reaches M1 by a scoped PAGE only (the cells inside a state; M1's
/// witnessed vector does not cover u). A client is shown, on M1, M1's own later write of X, whose document carries u's
/// cells. M3 holds all M1 has logged (its witnessed vector is at or above M1's) and lacks u: "not yet", naming M0; u
/// taken, served.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_waits_for_cells_the_shown_member_took_by_a_page() {
    let (m, _dirs) = members(MergePolicy::Field, 3);
    let (m0, m1, m3) = (&m[0], &m[1], &m[2]);
    let u = set(m0, &x(), "f", "u");
    let mut progress = SnapshotProgress::of_collection(orders_id());
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = m0.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        crate::test_pull::counted(
            &mut pages_applied,
            8,
            m1.apply_snapshot_page(m0.node_id(), &mut progress, &page).unwrap(),
        );
    }
    assert_eq!(
        held(m1, &x()).and_then(|d| d.get_str("f").ok().map(str::to_string)),
        Some("u".into()),
        "premise: M1 holds u's cell"
    );
    assert!(
        m1.witnessed_vector().unwrap().get(m0.origin()) < u.stamp.hlc,
        "premise: M1's vector does not cover u"
    );
    let mut stream = open(m1, coll(), None).expect("premise: the tail opens");
    set(m1, &x(), "g", "g");
    let events = drain(&mut stream, m1).await;
    assert!(
        events
            .iter()
            .filter_map(ChangeEvent::shown)
            .any(|s| s.document.is_some_and(|d| d.get_str("f").ok() == Some("u"))),
        "premise: the client was shown u's cell: {events:?}"
    );
    let token = last_token(&events);
    m3.apply_batch(&everything(m1)).unwrap();
    assert!(
        m3.witnessed_vector().unwrap().covers(&m1.witnessed_vector().unwrap()),
        "premise: M3's witnessed vector is at or above M1's"
    );
    assert!(m3.witnessed_vector().unwrap().get(m0.origin()) < u.stamp.hlc, "premise: M3 lacks u");

    let waiting = open(m3, coll(), Some(token.clone()));
    let waited = not_yet(&waiting);
    drop(waiting);
    m3.apply_batch(std::slice::from_ref(&u)).unwrap();
    let served = open(m3, coll(), Some(token));

    assert_eq!(
        (waited, served.is_ok()),
        (Some(vec![m0.node_id()]), true),
        "CLAIM: not yet, naming M0; once M3 holds u, served: {:?}",
        served.as_ref().err()
    );
}

/// The issuer's own token (pair 4a, ruled with the cure): NR-5's world on two members. M0's write u reaches M1 by a
/// scoped page only, so M1's witnessed vector does not cover u (premise), and M1 shows its client its own later write of
/// X, whose document carries u's cells. The client resumes on M1 with M1's own token: served at once, with no "not
/// yet". M1 holds everything it showed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_issuer_serves_its_own_token_at_once_after_taking_cells_by_a_page() {
    let (m, _dirs) = members(MergePolicy::Field, 2);
    let (m0, m1) = (&m[0], &m[1]);
    let u = set(m0, &x(), "f", "u");
    let mut progress = SnapshotProgress::of_collection(orders_id());
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = m0.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        crate::test_pull::counted(
            &mut pages_applied,
            8,
            m1.apply_snapshot_page(m0.node_id(), &mut progress, &page).unwrap(),
        );
    }
    assert!(
        m1.witnessed_vector().unwrap().get(m0.origin()) < u.stamp.hlc,
        "premise: M1's witnessed vector does not cover u"
    );
    let mut stream = open(m1, coll(), None).expect("premise: the tail opens");
    set(m1, &x(), "g", "g");
    let events = drain(&mut stream, m1).await;
    assert!(
        events
            .iter()
            .filter_map(ChangeEvent::shown)
            .any(|s| s.document.is_some_and(|d| d.get_str("f").ok() == Some("u"))),
        "premise: the client was shown u's cell: {events:?}"
    );
    let token = last_token(&events);
    assert!(token.issued.as_ref().is_some_and(|i| i.by == m1.origin()), "premise: M1's own token");
    drop(stream);

    let resumed = open(m1, coll(), Some(token));

    assert_eq!(
        (not_yet(&resumed), resumed.is_ok()),
        (None, true),
        "CLAIM: served at once: {:?}",
        resumed.as_ref().err()
    );
}

// -- NR-6 (i): a delete with no record standing -------------------------------------------------------------------

/// NR-6 (i): `field`. M1 deletes X under a tail stream, and its tombstone is then collected, so when the stream makes
/// the event no record stands (premise, read raw). M2 holds everything the stream's H held before that event (nothing:
/// the stream was new) and lacks the delete: "not yet", naming M1.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_shown_with_no_record_standing_waits_on_a_member_that_holds_the_document() {
    let (m, _dirs) = members(MergePolicy::Field, 2);
    let (m1, m2) = (&m[0], &m[1]);
    let mut stream = open(m1, coll(), None).expect("premise: the tail opens");
    assert!(m1.delete(&orders(m1), &x()).unwrap(), "premise: M1 deletes X");
    later();
    m1.collect_garbage_at(crate::physical_now_ms() + 3_600_000, RetentionPolicy::new(u64::MAX, 0))
        .unwrap();
    let id = orders(m1).id;
    let key = crate::docs::doc_key(&x()).unwrap();
    let txn = m1.db().begin_read().unwrap();
    let raw =
        txn.open_table(crate::tables::DOCS).unwrap().get((id.0, key.as_slice())).unwrap().is_some();
    drop(txn);
    assert!(!raw, "premise: no record of X stands on M1");
    let events = drain(&mut stream, m1).await;
    assert_eq!(
        events.iter().filter_map(ChangeEvent::shown).map(|s| s.operation).collect::<Vec<_>>(),
        vec!["delete"],
        "premise: the stream's one event is the delete"
    );
    let token = last_token(&events);
    assert!(held(m2, &x()).is_some(), "premise: M2 still holds X");

    let resumed = open(m2, coll(), Some(token));

    assert_eq!(
        not_yet(&resumed),
        Some(vec![m1.node_id()]),
        "CLAIM: not yet, naming M1: {:?}",
        resumed.as_ref().err()
    );
}

// -- NR-8: a chain of three ---------------------------------------------------------------------------------------

/// NR-8: `document`. M1 shows u (a change of X, writer M1); then y, a new document written by M2 (writer B). The client
/// resumes on M2, which holds u, and is shown there ONLY y again (the token's own entry): nothing of X, and M2's term
/// for what it showed (y's stamp) does not cover u. It resumes M2's token on M3, which holds y and lacks u: "not yet",
/// naming M1; u taken, served.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_chain_of_three_waits_for_what_the_first_member_showed() {
    let (m, _dirs) = members(MergePolicy::Document, 3);
    let (m1, m2, m3) = (&m[0], &m[1], &m[2]);
    let y = insert(m2, 5);
    let mut stream = open(m1, coll(), None).expect("premise: the tail opens on M1");
    let u = set(m1, &x(), "tag", "u");
    assert_eq!(handed(&drain(&mut stream, m1).await), vec![u.stamp], "premise: M1 showed u");
    m1.apply_batch(std::slice::from_ref(&y)).unwrap();
    let shown = drain(&mut stream, m1).await;
    assert_eq!(handed(&shown), vec![y.stamp], "premise: M1 showed y");
    let first_token = last_token(&shown);
    m2.apply_batch(std::slice::from_ref(&u)).unwrap();
    let mut on_m2 =
        open(m2, coll(), Some(first_token)).expect("premise: M2, which holds u, serves");
    let on_m2_events = drain(&mut on_m2, m2).await;
    assert_eq!(handed(&on_m2_events), vec![y.stamp], "premise: M2 sent only y, nothing of X");
    assert!(y.stamp.origin() != u.stamp.origin(), "premise: y's term does not cover u");
    let second_token = last_token(&on_m2_events);
    m3.apply_batch(std::slice::from_ref(&y)).unwrap();
    assert!(m3.witnessed_vector().unwrap().get(m1.origin()) < u.stamp.hlc, "premise: M3 lacks u");

    let waiting = open(m3, coll(), Some(second_token.clone()));
    let waited = not_yet(&waiting);
    drop(waiting);
    m3.apply_batch(std::slice::from_ref(&u)).unwrap();
    let served = open(m3, coll(), Some(second_token));

    assert_eq!(
        (waited, served.is_ok()),
        (Some(vec![m1.node_id()]), true),
        "CLAIM: not yet, naming M1; once M3 holds u, served: {:?}",
        served.as_ref().err()
    );
}

// -- NR-10: a refusal answers before the wait -------------------------------------------------------------------------

/// NR-10's R2 leg: X's life on A, which has not heard D; A's chain is opened BEFORE B's sweep and shown A's later
/// write w. B, a newer life, takes the old life and then D: its sweep marks the life after A's chain was opened. The
/// token on B (which lacks w): `410`, at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_token_the_mark_refuses_is_refused_on_a_member_that_also_lacks_its_h() {
    let (x_member, _dx) = engine();
    let (a, _da) = engine();
    let (b, _db) = engine();
    let life = x_member.create_collection("shop", "orders").unwrap();
    x_member.insert(&life, doc! { "_id": 1i64 }).unwrap();
    let before = everything(&x_member);
    a.apply_batch(&before).unwrap();
    later();
    assert!(x_member.drop_collection("shop", "orders").unwrap(), "premise: the drop");
    x_member.finish_purges_now().unwrap();
    let the_drop: Vec<OplogEntry> = everything(&x_member)
        .into_iter()
        .filter(|e| e.kind == kimmy_core::OpKind::DropCollection && e.collection == orders_id())
        .collect();
    later();
    b.create_collection("shop", "orders").unwrap();
    let mut on_a = open(&a, coll(), None).expect("premise: A's tail opens");
    let w = insert(&a, 2);
    let token = last_token(&drain(&mut on_a, &a).await);
    later();
    b.apply_batch(&before).unwrap();
    b.apply_batch(&the_drop).unwrap();
    let mark = orders(&b).mark.latest().expect("premise: B's sweep marked the life");
    assert!(
        token.issued.as_ref().and_then(|i| i.opened).is_some_and(|opened| opened <= mark),
        "premise: the chain was opened before B's mark"
    );
    assert!(b.witnessed_vector().unwrap().get(a.origin()) < w.stamp.hlc, "premise: B lacks w");

    let resumed = open(&b, coll(), Some(token));

    assert!(refused(&resumed), "CLAIM: 410 at once, not 'not yet': {:?}", resumed.as_ref().err());
}

/// NR-10's retention leg: a client on M1 is shown W's write u (W a third member); M2 took M1's writes and its
/// retention collected them past the token's vector, and M2 lacks u: `410`, at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_token_retention_refuses_is_refused_on_a_member_that_also_lacks_its_h() {
    let (m, _dirs) = members(MergePolicy::Document, 3);
    let (m1, m2, w) = (&m[0], &m[1], &m[2]);
    let mut stream = open(m1, coll(), None).expect("premise: the tail opens");
    insert(m1, 2);
    drain(&mut stream, m1).await;
    let u = set(w, &x(), "tag", "u");
    m1.apply_batch(std::slice::from_ref(&u)).unwrap();
    let events = drain(&mut stream, m1).await;
    assert_eq!(handed(&events), vec![u.stamp], "premise: M1 showed W's u");
    let token = last_token(&events);
    for id in 10..13 {
        insert(m1, id);
    }
    m2.apply_batch(
        &everything(m1).into_iter().filter(|e| e.stamp.origin() == m1.origin()).collect::<Vec<_>>(),
    )
    .unwrap();
    m2.collect_garbage_at(crate::physical_now_ms() + 3_600_000, RetentionPolicy::new(0, u64::MAX))
        .unwrap();
    let collected = m2.oplog_collected().unwrap().get(m1.origin());
    let delivered = token.issued.as_ref().map(|i| i.delivered.get(m1.origin()));
    assert!(
        delivered.is_some_and(|d| collected > d),
        "premise: M2 collected M1's entries past the token's vector"
    );
    assert!(m2.witnessed_vector().unwrap().get(w.origin()) < u.stamp.hlc, "premise: M2 lacks u");

    let resumed = open(m2, coll(), Some(token));

    assert!(refused(&resumed), "CLAIM: 410 at once, not 'not yet': {:?}", resumed.as_ref().err());
}

// -- NR-13: H waits for nothing the client was not shown ---------------------------------------------------------------

/// NR-13, a guard: `field`. M1 holds o, a write of M0's to ANOTHER collection, which it never showed; the client is
/// shown u (M1's change of X) and resumes on M2, which holds u and lacks o: served.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_does_not_wait_for_what_the_client_was_not_shown() {
    let (m, _dirs) = members(MergePolicy::Field, 3);
    let (m1, m2, m0) = (&m[0], &m[1], &m[2]);
    let other = m0.create_collection("shop", "other").unwrap();
    m0.insert(&other, doc! { "_id": "o" }).unwrap();
    m1.apply_batch(
        &everything(m0).into_iter().filter(|e| e.stamp.origin() == m0.origin()).collect::<Vec<_>>(),
    )
    .unwrap();
    let mut stream = open(m1, coll(), None).expect("premise: the tail opens");
    let u = set(m1, &x(), "tag", "u");
    let events = drain(&mut stream, m1).await;
    assert_eq!(handed(&events), vec![u.stamp], "premise: M1 showed u");
    let token = last_token(&events);
    m2.apply_batch(std::slice::from_ref(&u)).unwrap();
    assert!(
        m2.witnessed_vector().unwrap().get(m0.origin())
            < m1.witnessed_vector().unwrap().get(m0.origin()),
        "premise: M2 lacks M0's o, which M1 holds"
    );

    let resumed = open(m2, coll(), Some(token));

    assert!(resumed.is_ok(), "CLAIM: served: {:?}", resumed.as_ref().err());
}

// -- NR-20: every read a refusal rests on is made in the one read or after it --------------------------------------------

/// NR-20 (a): the client was shown insert X on M1; M2 never held X; M1 deletes X. At the seam ahead of the resume's
/// one read, M2 takes M1's whole snapshot: X's delete a bare tombstone, the span granted (premises: before it, M2 does
/// not hold the token's H and nothing refuses; after it, no entry of the delete on M2): `410`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_page_completed_ahead_of_the_one_read_refuses_the_resume() {
    let (m1, _d1) = engine();
    let (m2, _d2) = engine();
    let (m1, m2) = (Arc::new(m1), Arc::new(m2));
    let made = m1.create_collection("shop", "orders").unwrap();
    m2.apply_batch(&everything(&m1)).unwrap();
    let mut stream = open(&m1, coll(), None).expect("premise: the tail opens");
    m1.insert(&made, doc! { "_id": 1i64 }).unwrap();
    let token = last_token(&drain(&mut stream, &m1).await);
    later();
    assert!(m1.delete(&made, &x()).unwrap(), "premise: M1 deletes X");
    let the_delete = own_writes(&m1).pop().unwrap();
    assert!(
        m2.state_held().unwrap().iter().next().is_none(),
        "premise: nothing held as state on M2 before"
    );
    let (receiver, sender) = (Arc::clone(&m2), Arc::clone(&m1));
    m2.during_next_watch_resolve(move || {
        let mut progress = SnapshotProgress::whole_database();
        let mut pages_applied = 0;
        while !progress.is_complete() {
            let page = sender.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
            crate::test_pull::counted(
                &mut pages_applied,
                8,
                receiver.apply_snapshot_page(sender.node_id(), &mut progress, &page).unwrap(),
            );
        }
    });

    let resumed = open(&m2, coll(), Some(token));

    assert!(
        !m2.has_oplog_entry(&the_delete.stamp).unwrap(),
        "premise: no entry of the delete on M2"
    );
    assert!(refused(&resumed), "CLAIM: 410: {:?}", resumed.as_ref().err());
}

/// NR-20 (b): M2 holds X's insert and delete; the client was shown the insert on M1. At the seam ahead of the one read,
/// a retention pass (run by hand) removes the delete's entry, which the token does not cover (premises: before it
/// nothing refuses; after it the entry is gone, and the record of what was collected names it): `410`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retention_pass_ahead_of_the_one_read_refuses_the_resume() {
    let (m1, _d1) = engine();
    let (m2, _d2) = engine();
    let (m1, m2) = (Arc::new(m1), Arc::new(m2));
    let made = m1.create_collection("shop", "orders").unwrap();
    let mut stream = open(&m1, coll(), None).expect("premise: the tail opens");
    m1.insert(&made, doc! { "_id": 1i64 }).unwrap();
    let token = last_token(&drain(&mut stream, &m1).await);
    later();
    assert!(m1.delete(&made, &x()).unwrap(), "premise: M1 deletes X");
    let the_delete = own_writes(&m1).pop().unwrap();
    later();
    m1.insert(&made, doc! { "_id": 9i64 }).unwrap();
    m2.apply_batch(&everything(&m1)).unwrap();
    assert!(!covers(&token, &the_delete), "premise: the token does not cover the delete");
    assert!(
        m2.oplog_collected().unwrap().get(m1.origin()) < the_delete.stamp.hlc,
        "premise: nothing collected yet"
    );
    let remover = Arc::clone(&m2);
    m2.during_next_watch_resolve(move || {
        remover
            .collect_garbage_at(
                crate::physical_now_ms() + 3_600_000,
                RetentionPolicy::new(0, u64::MAX),
            )
            .unwrap();
    });

    let resumed = open(&m2, coll(), Some(token));

    assert!(!m2.has_oplog_entry(&the_delete.stamp).unwrap(), "premise: the delete's entry is gone");
    assert!(
        m2.oplog_collected().unwrap().get(m1.origin()) >= the_delete.stamp.hlc,
        "premise: the record of what was collected names it"
    );
    assert!(refused(&resumed), "CLAIM: 410: {:?}", resumed.as_ref().err());
}
