//! Unit ST, pair 4b (N1-D; ST plan, draft 13e, 3.5.4 and 4.5): at every resume, on a SHOWN stream, a `document`
//! collection's entry that lies below the resume's arrival boundary is judged by the record this member stores for its
//! `_id`. Where a document stands, the entry is sent only if its stamp is not below the record's; where none stands, a
//! delete is sent and anything else is passed over. At or above the boundary, and on an open with no token, nothing is
//! passed over.
//!
//! Worlds are built with `apply_batch`, which appends a write that loses marked and unapplied (K1), as the transport's
//! own pulls do. NR-1, its guards and NR-14 are in kimmy-cluster, on the transport. Claims are written as what should
//! hold; a failure at a "premise:" line says nothing about the product.

use std::sync::Arc;

use bson::doc;
use kimmy_core::{CollectionId, DocId, Hlc, MergePolicy, NodeId, OplogEntry, ResumeToken, Stamp};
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

fn coll() -> WatchScope {
    WatchScope::Collection(orders_id())
}

fn x() -> DocId {
    DocId::Int64(1)
}

fn text_of(e: &Engine, id: i64) -> Option<String> {
    e.get(&orders(e), &DocId::Int64(id))
        .unwrap()
        .and_then(|d| d.get_str("text").ok().map(str::to_string))
}

/// A whole-document write of X with `text`: its entry.
fn write(e: &Engine, text: &str) -> OplogEntry {
    e.replace(&orders(e), &x(), doc! { "_id": 1i64, "text": text }, false).unwrap();
    own_writes(e).pop().expect("premise: the write's entry")
}

/// A new document `id`: its entry.
fn insert(e: &Engine, id: i64) -> OplogEntry {
    e.insert(&orders(e), doc! { "_id": id, "text": format!("doc {id}") }).unwrap();
    own_writes(e).pop().expect("premise: the insert's entry")
}

/// The delete of document `id`: its entry.
fn delete(e: &Engine, id: i64) -> OplogEntry {
    assert!(e.delete(&orders(e), &DocId::Int64(id)).unwrap(), "premise: the delete of {id}");
    own_writes(e).pop().expect("premise: the delete's entry")
}

/// The stamp of the record `e` stores for document `id`, and whether it is live; `None` where no record stands. Read
/// raw.
fn record_of(e: &Engine, id: i64) -> Option<(Stamp, bool)> {
    let key = crate::docs::doc_key(&DocId::Int64(id)).unwrap();
    let txn = e.db().begin_read().unwrap();
    let docs = txn.open_table(crate::tables::DOCS).unwrap();
    let raw = docs.get((orders(e).id.0, key.as_slice())).unwrap()?;
    Some(crate::codec::doc_record_header(raw.value()).unwrap())
}

/// Where `stamp`'s entry arrived on `e`.
fn arrival(e: &Engine, stamp: &Stamp) -> u64 {
    e.arrival_of(stamp).unwrap().expect("premise: the entry is held")
}

fn open(e: &Engine, scope: WatchScope, token: Option<ResumeToken>) -> crate::Result<ChangeStream> {
    e.watch(scope, WatchOptions { resume_after: token, ..Default::default() })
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
fn handed(events: &[ChangeEvent]) -> Vec<Stamp> {
    events
        .iter()
        .filter_map(|event| match event {
            ChangeEvent::Change { entry, .. } if entry.kind.is_document() => Some(entry.stamp),
            _ => None,
        })
        .collect()
}

fn not_yet(outcome: &crate::Result<ChangeStream>) -> Option<Vec<NodeId>> {
    match outcome {
        Err(error) => crate::watch::not_yet_of(error),
        Ok(_) => None,
    }
}

/// `n` members: the first makes `orders` (`document`, said so) and inserts X ("base"); each other takes it.
fn members(n: usize) -> (Vec<Arc<Engine>>, Vec<tempfile::TempDir>) {
    let (mut engines, mut dirs) = (Vec::new(), Vec::new());
    for _ in 0..n {
        let (e, d) = engine();
        engines.push(Arc::new(e));
        dirs.push(d);
    }
    let made = engines[0]
        .create_collection_with_policy("shop", "orders", MergePolicy::Document, None)
        .unwrap();
    engines[0].insert(&made, doc! { "_id": 1i64, "text": "base" }).unwrap();
    let first = everything(&engines[0]);
    for other in &engines[1..] {
        other.apply_batch(&first).unwrap();
    }
    assert_eq!(orders(&engines[0]).merge_policy, MergePolicy::Document, "premise: `document`");
    (engines, dirs)
}

/// On `m1`, a tail stream is shown `shown` (applied to it), then an event with no document past the tail of that
/// batch (an index of `orders`): its token covers `shown` and adds nothing to H.
async fn shown_then_past_the_tail(m1: &Engine, shown: &OplogEntry) -> ResumeToken {
    let mut stream = open(m1, coll(), None).expect("premise: the tail opens on M1");
    m1.apply_batch(std::slice::from_ref(shown)).unwrap();
    assert_eq!(handed(&drain(&mut stream, m1).await), vec![shown.stamp], "premise: M1 showed it");
    let field = crate::meta::IndexField { path: "text".into(), descending: false };
    m1.create_index("shop", "orders", vec![field], false, None).unwrap();
    let past = drain(&mut stream, m1).await;
    assert!(!past.is_empty() && handed(&past).is_empty(), "premise: the index alone: {past:?}");
    let token = last_token(&past);
    assert!(
        token
            .issued
            .as_ref()
            .is_some_and(|i| i.delivered.get(shown.stamp.origin()) >= shown.stamp.hlc),
        "premise: the token covers what was shown"
    );
    token
}

// -- NR-2: the own token --------------------------------------------------------------------------------------------

/// NR-2: C writes s' (older), then B writes u (newer). M1 takes u alone and shows it. M2 logs x (W's insert of another
/// document), then s', then u. The client resumes on M2 (served: M2 holds u), is sent x, and reconnects to M2 with
/// M2's token for x. The NEXT thing sent is a write made on M2 after the second resume.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reconnect_with_the_members_own_token_is_not_sent_an_overwritten_write() {
    let (m, _dirs) = members(5);
    let (m1, m2, b, c, w) = (&m[0], &m[1], &m[2], &m[3], &m[4]);
    let older = write(c, "older");
    later();
    let newer = write(b, "newer");
    let t1 = shown_then_past_the_tail(m1, &newer).await;
    later();
    let x2 = insert(w, 2);
    for entry in [&x2, &older, &newer] {
        m2.apply_batch(std::slice::from_ref(entry)).unwrap();
    }
    assert!(
        arrival(m2, &x2.stamp) < arrival(m2, &older.stamp)
            && arrival(m2, &older.stamp) < arrival(m2, &newer.stamp),
        "premise: M2 logged x, then s', then u"
    );
    assert_eq!(text_of(m2, 1).as_deref(), Some("newer"), "premise: M2 stores u");
    let mut first = open(m2, coll(), Some(t1)).expect("premise: M2 serves the resume");
    let sent = drain(&mut first, m2).await;
    let t2 = sent
        .iter()
        .find_map(|event| match event {
            ChangeEvent::Change { entry, token, .. } if entry.stamp == x2.stamp => {
                Some(token.clone())
            }
            _ => None,
        })
        .expect("premise: M2 sent x");
    assert_eq!(t2.issued.as_ref().map(|i| i.by), Some(m2.origin()), "premise: M2's own token");
    drop(first);

    let mut second = open(m2, coll(), Some(t2)).expect("premise: M2 serves its own token");
    later();
    let y = insert(m2, 3);
    let events = drain(&mut second, m2).await;

    assert_eq!(
        handed(&events).first(),
        Some(&y.stamp),
        "CLAIM: the next thing sent is M2's later write, not s': {events:?}"
    );
}

// -- NR-3: nothing is passed over at or above the boundary, or with no token (guards) ----------------------------------

/// NR-3 (i): an own-token resume; after it, two newer writes of X, both appended before the stream is handed the first
/// (premise: both held). Both are sent, in order.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_writes_after_a_resume_are_both_sent_in_order() {
    let (m, _dirs) = members(1);
    let m0 = &m[0];
    let mut stream = open(m0, coll(), None).expect("premise: the tail opens");
    insert(m0, 2);
    let token = last_token(&drain(&mut stream, m0).await);
    drop(stream);
    let mut resumed = open(m0, coll(), Some(token)).expect("premise: the own token resumes");
    let one = write(m0, "one");
    later();
    let two = write(m0, "two");
    assert!(
        m0.has_oplog_entry(&one.stamp).unwrap() && m0.has_oplog_entry(&two.stamp).unwrap(),
        "premise: both appended before the stream reads"
    );

    let events = drain(&mut resumed, m0).await;

    assert_eq!(
        handed(&events),
        vec![one.stamp, two.stamp],
        "CLAIM: both sent, in order: {events:?}"
    );
}

/// NR-3 (ii): a `from_start` replay; the log holds three versions of X, all before the open. Every logged change is
/// sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replay_from_the_start_sends_every_logged_change() {
    let (m, _dirs) = members(1);
    let m0 = &m[0];
    let first = own_writes(m0).pop().expect("premise: X's insert");
    later();
    let one = write(m0, "one");
    later();
    let two = write(m0, "two");
    let mut replay = m0
        .watch(coll(), WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() })
        .expect("premise: the replay opens");

    let events = drain(&mut replay, m0).await;

    assert_eq!(
        handed(&events),
        vec![first.stamp, one.stamp, two.stamp],
        "CLAIM: every logged change is sent: {events:?}"
    );
}

// -- NR-4: a tombstone, and no record ---------------------------------------------------------------------------------

/// NR-4 (i): under a stored tombstone, below the boundary. The client was shown the insert of document 2; then 2 is
/// deleted, inserted and deleted again, and the client resumes with that token: both deletes are sent, the insert
/// between them is not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn under_a_tombstone_every_delete_is_sent_and_an_insert_is_not() {
    let (m, _dirs) = members(1);
    let m0 = &m[0];
    let mut stream = open(m0, coll(), None).expect("premise: the tail opens");
    insert(m0, 2);
    let token = last_token(&drain(&mut stream, m0).await);
    drop(stream);
    later();
    let d1 = delete(m0, 2);
    later();
    let again = insert(m0, 2);
    later();
    let d2 = delete(m0, 2);
    assert_eq!(record_of(m0, 2).map(|(_, live)| live), Some(false), "premise: a tombstone stands");
    assert!(m0.has_oplog_entry(&again.stamp).unwrap(), "premise: the insert between is held");

    let mut resumed = open(m0, coll(), Some(token)).expect("premise: the own token resumes");
    let events = drain(&mut resumed, m0).await;

    assert_eq!(
        handed(&events),
        vec![d1.stamp, d2.stamp],
        "CLAIM: both deletes, not the insert: {events:?}"
    );
}

/// NR-4 (ii): no record stands. The client was shown the insert of document 2; 2 is changed and deleted, and its
/// tombstone collected (a retention pass that keeps the log; premise read raw). Resumed with that token: the change is
/// passed over and the delete is sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn with_no_record_a_change_is_passed_over_and_a_delete_is_sent() {
    let (m, _dirs) = members(1);
    let m0 = &m[0];
    let mut stream = open(m0, coll(), None).expect("premise: the tail opens");
    insert(m0, 2);
    let token = last_token(&drain(&mut stream, m0).await);
    drop(stream);
    later();
    m0.replace(&orders(m0), &DocId::Int64(2), doc! { "_id": 2i64, "text": "changed" }, false)
        .unwrap();
    let changed = own_writes(m0).pop().unwrap();
    later();
    let gone = delete(m0, 2);
    m0.collect_garbage_at(crate::physical_now_ms() + 3_600_000, RetentionPolicy::new(u64::MAX, 0))
        .unwrap();
    assert_eq!(record_of(m0, 2), None, "premise: no record of 2 stands");
    assert!(
        m0.has_oplog_entry(&changed.stamp).unwrap() && m0.has_oplog_entry(&gone.stamp).unwrap(),
        "premise: the log still holds the change and the delete"
    );

    let mut resumed = open(m0, coll(), Some(token)).expect("premise: the own token resumes");
    let events = drain(&mut resumed, m0).await;

    assert_eq!(handed(&events), vec![gone.stamp], "CLAIM: the delete alone: {events:?}");
}

// -- NR-9: the boundary is read with the vector ---------------------------------------------------------------------

/// NR-9: C writes s' (older), then B writes u (newer); M1 shows u. On M2, at the seam ahead of the resume's one read,
/// s' and then u arrive (premises: s' won as it arrived and was appended; u after it). The resume is served, and the
/// next thing sent is a write made on M2 after it: s' is not sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn writes_that_arrive_ahead_of_the_one_read_lie_below_the_boundary() {
    let (m, _dirs) = members(4);
    let (m1, m2, b, c) = (&m[0], &m[1], &m[2], &m[3]);
    let older = write(c, "older");
    later();
    let newer = write(b, "newer");
    let token = shown_then_past_the_tail(m1, &newer).await;
    assert_eq!(text_of(m2, 1).as_deref(), Some("base"), "premise: M2 holds neither write yet");
    let (receiver, arriving) = (Arc::clone(m2), vec![older.clone(), newer.clone()]);
    m2.during_next_watch_resolve(move || {
        for entry in &arriving {
            receiver.apply_batch(std::slice::from_ref(entry)).unwrap();
        }
    });

    let mut resumed = open(m2, coll(), Some(token)).expect("premise: the resume is served");

    assert!(
        arrival(m2, &older.stamp) < arrival(m2, &newer.stamp),
        "premise: s' was appended, then u"
    );
    later();
    let y = insert(m2, 3);
    let events = drain(&mut resumed, m2).await;
    assert_eq!(
        handed(&events).first(),
        Some(&y.stamp),
        "CLAIM: the next thing sent is M2's later write, not s': {events:?}"
    );
}

// -- NR-19: the only delete --------------------------------------------------------------------------------------------

/// NR-19: two deletes of document 2 that did not see each other: C's d1, then B's newer w. M2 shows the insert of 2 to
/// its client; M2 then takes d1 as an entry, and w arrives BARE (`page`: a scoped page; else a `Converge` pull).
/// Premises: d1 appended; after the bare write the record is w's, the arrival index has not grown, and no mark rose.
/// The client resumes with M2's own token: a delete of the document IS sent.
async fn the_only_delete(page: bool) {
    let (m, _dirs) = members(3);
    let (m2, b, c) = (&m[0], &m[1], &m[2]);
    let mut stream = open(m2, coll(), None).expect("premise: the tail opens on M2");
    let two = insert(m2, 2);
    let token = last_token(&drain(&mut stream, m2).await);
    drop(stream);
    for other in [b, c] {
        other.apply_batch(std::slice::from_ref(&two)).unwrap();
    }
    let d1 = delete(c, 2);
    later();
    let w = delete(b, 2);
    m2.apply_batch(std::slice::from_ref(&d1)).unwrap();
    assert!(m2.has_oplog_entry(&d1.stamp).unwrap(), "premise: d1 appended");
    let arrivals = m2.read_arrival_from(0, 100_000).unwrap().len();
    let mut progress = if page {
        SnapshotProgress::of_collection(orders_id())
    } else {
        SnapshotProgress::of_collection_converging(orders_id(), kimmy_core::VersionVector::new())
    };
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let sent = b.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        crate::test_pull::counted(
            &mut pages_applied,
            8,
            m2.apply_snapshot_page(b.node_id(), &mut progress, &sent).unwrap(),
        );
    }
    assert_eq!(record_of(m2, 2), Some((w.stamp, false)), "premise: the record is w's tombstone");
    assert_eq!(
        m2.read_arrival_from(0, 100_000).unwrap().len(),
        arrivals,
        "premise: the arrival index has not grown"
    );
    assert!(orders(m2).mark.is_empty(), "premise: no mark rose");

    let mut resumed = open(m2, coll(), Some(token)).expect("premise: the own token resumes");
    let events = drain(&mut resumed, m2).await;

    assert!(
        events.iter().filter_map(ChangeEvent::shown).any(|s| s.operation == "delete"),
        "CLAIM: a delete of the document is sent: {events:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_only_delete_is_sent_when_the_newer_one_came_by_a_page() {
    the_only_delete(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_only_delete_is_sent_when_the_newer_one_came_by_a_converge_pull() {
    the_only_delete(false).await;
}

// -- NR-24: a delete under a newer LIVE document ----------------------------------------------------------------------

/// NR-24: C deletes X (d), then B writes X again, newer (u, live). M1 shows u. M2 logs d, then u. The client resumes on
/// M2 (served): d is not sent, and the next thing sent is a write made on M2 after the resume.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_under_a_newer_live_document_is_not_sent() {
    let (m, _dirs) = members(4);
    let (m1, m2, b, c) = (&m[0], &m[1], &m[2], &m[3]);
    let d = delete(c, 1);
    later();
    let newer = write(b, "newer");
    let token = shown_then_past_the_tail(m1, &newer).await;
    for entry in [&d, &newer] {
        m2.apply_batch(std::slice::from_ref(entry)).unwrap();
    }
    assert!(arrival(m2, &d.stamp) < arrival(m2, &newer.stamp), "premise: M2 logged d, then u");
    assert_eq!(text_of(m2, 1).as_deref(), Some("newer"), "premise: a newer live document stands");

    let mut resumed = open(m2, coll(), Some(token)).expect("premise: M2 serves the resume");
    later();
    let y = insert(m2, 3);
    let events = drain(&mut resumed, m2).await;

    assert_eq!(
        handed(&events).first(),
        Some(&y.stamp),
        "CLAIM: the delete is not sent; the next thing sent is M2's later write: {events:?}"
    );
}

// -- NR-25: H and the stored tombstone --------------------------------------------------------------------------------

/// NR-25: C deletes X (older, d_old), then B deletes X (newer, d_new). M1 logs d_old and takes d_new bare, by a scoped
/// page (premise: M1 holds no entry of d_new and its record is d_new's tombstone), and its stream sends the client
/// d_old. The client leaves right after that event for M0, which holds d_old and not d_new: "not yet", naming B. Once
/// M0 takes d_new, the resume is served, and X's document is not shown again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_sent_under_a_newer_tombstone_waits_for_it_elsewhere() {
    let (m, _dirs) = members(4);
    let (m1, m0, b, c) = (&m[0], &m[1], &m[2], &m[3]);
    let d_old = delete(c, 1);
    later();
    let d_new = delete(b, 1);
    let mut stream = open(m1, coll(), None).expect("premise: the tail opens on M1");
    m1.apply_batch(std::slice::from_ref(&d_old)).unwrap();
    let mut progress = SnapshotProgress::of_collection(orders_id());
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let sent = b.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        crate::test_pull::counted(
            &mut pages_applied,
            8,
            m1.apply_snapshot_page(b.node_id(), &mut progress, &sent).unwrap(),
        );
    }
    assert!(
        !m1.has_oplog_entry(&d_new.stamp).unwrap()
            && record_of(m1, 1) == Some((d_new.stamp, false)),
        "premise: M1 took d_new bare"
    );
    let events = drain(&mut stream, m1).await;
    let token = events
        .iter()
        .find_map(|event| match event {
            ChangeEvent::Change { entry, token, .. } if entry.stamp == d_old.stamp => {
                Some(token.clone())
            }
            _ => None,
        })
        .expect("premise: M1 sent d_old");
    m0.apply_batch(std::slice::from_ref(&d_old)).unwrap();
    assert!(
        m0.witnessed_vector().unwrap().get(d_new.stamp.origin()) < d_new.stamp.hlc,
        "premise: M0 holds d_old and not d_new"
    );

    let waiting = open(m0, coll(), Some(token.clone()));
    let waited = not_yet(&waiting);
    drop(waiting);
    m0.apply_batch(std::slice::from_ref(&d_new)).unwrap();
    let mut served = open(m0, coll(), Some(token)).expect("premise: served once M0 holds d_new");
    let after = drain(&mut served, m0).await;
    let shown_again = after
        .iter()
        .filter(|e| matches!(e, ChangeEvent::Change { entry, .. } if entry.doc_id == Some(x())))
        .filter_map(ChangeEvent::shown)
        .any(|s| s.document.is_some());

    assert_eq!(
        (waited, shown_again),
        (Some(vec![b.node_id()]), false),
        "CLAIM: not yet, naming B; then served, and X's document is not shown again: {after:?}"
    );
}
