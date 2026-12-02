//! Unit ST, pair 4d-2 (ST plan, draft 13e, 3.5.2: `conflictResolved` and [MINE 26]): a `conflictResolved` shown to a
//! client is a shown image, so H joins the vector of the record its winner is read from (with no record, the no-record
//! term). The rows read H off the tokens the storage stream mints.
//!
//! Claims are written as what should hold; a failure at a "premise:" line says nothing about the product.

use std::sync::Arc;

use bson::doc;
use kimmy_core::{CollectionId, DocId, Hlc, MergePolicy, NodeId, OpKind, OplogEntry, ResumeToken};

use crate::watch::{ChangeEvent, ChangeStream, WatchOptions, WatchScope};
use crate::{Engine, RetentionPolicy, WalkScope};

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

fn engines(n: usize) -> (Vec<Arc<Engine>>, Vec<tempfile::TempDir>) {
    (0..n)
        .map(|_| {
            let (e, d) = engine();
            (Arc::new(e), d)
        })
        .unzip()
}

/// What a peer is served of `from`.
fn served(from: &Engine) -> Vec<OplogEntry> {
    from.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
}

/// `of`'s own entries.
fn own(of: &Engine) -> Vec<OplogEntry> {
    served(of).into_iter().filter(|e| e.stamp.node == of.node_id()).collect()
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

fn coll() -> WatchScope {
    WatchScope::Collection(orders_id())
}

fn open(e: &Engine, token: Option<ResumeToken>) -> crate::Result<ChangeStream> {
    e.watch(coll(), WatchOptions { resume_after: token, ..Default::default() })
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

fn not_yet(outcome: &crate::Result<ChangeStream>) -> Option<Vec<NodeId>> {
    outcome.as_ref().err().and_then(crate::watch::not_yet_of)
}

/// The kinds of the entries `events` handed, in order.
fn kinds(events: &[ChangeEvent]) -> Vec<OpKind> {
    events
        .iter()
        .filter_map(|event| match event {
            ChangeEvent::Change { entry, .. } => Some(entry.kind),
            ChangeEvent::Invalidate { .. } => None,
        })
        .collect()
}

/// The token of the first loss entry `events` handed.
fn the_reports_token(events: &[ChangeEvent]) -> ResumeToken {
    events
        .iter()
        .find_map(|event| match event {
            ChangeEvent::Change { entry, token, .. } if entry.kind.is_loss_record() => {
                Some(token.clone())
            }
            _ => None,
        })
        .expect("premise: the stream handed the report")
}

/// The clash every leg builds on, `field`: `a` makes `orders` and X, which every other member takes. Then `b` writes X's
/// field `s` as a scalar, and `a`, later and not having heard it, writes `s` as a sub-document: a type clash at `s`, which
/// `a`'s write wins. Answers `a`'s and `b`'s writes.
fn a_type_clash_at_s(a: &Engine, b: &Engine, others: &[&Engine]) -> (OplogEntry, OplogEntry) {
    a.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.insert(&orders(a), doc! { "_id": 1i64, "k": 0 }).unwrap();
    let made = served(a);
    for other in std::iter::once(&b).chain(others) {
        other.apply_batch(&made).unwrap();
    }
    later();
    b.replace(&orders(b), &x(), doc! { "_id": 1i64, "k": 0, "s": 5 }, false).unwrap();
    let theirs = own(b).pop().unwrap();
    later();
    a.replace(&orders(a), &x(), doc! { "_id": 1i64, "k": 0, "s": { "u": 1 } }, false).unwrap();
    let ours = own(a).pop().unwrap();
    (ours, theirs)
}

// -- NR-22: H and a `conflictResolved` -----------------------------------------------------------------------------------

/// NR-22 (i): `field`. X's winner at `s` is a SUB-DOCUMENT made of the writes of two origins: C's w (a leaf `s.v`) and,
/// later, D's w' (a leaf `s.y`), each writer having taken the winner's write and D not having taken w. The register at
/// `s` is stamped by the later write, w', so the winner's stamp names D and not C. M1 holds the winner's write, w and w',
/// and opens its chain after them (so no document event of either is shown); then M1 takes M0's loss entry about `s`,
/// relayed with no document entry of X, and reports it, its own loss entry. Premises: w' is later than w; the report is
/// the first thing the chain is shown; what M1 holds at `s` carries w's part and w''s; M2 holds the winner's write, the
/// loser's and w', and lacks w. CLAIM: the report's token, resumed on M2, answers "not yet", naming C; w taken, served.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reports_token_waits_for_a_write_its_sub_document_winner_shows() {
    let (m, _dirs) = engines(7);
    let (a, b, c, d, m0, m1, m2) = (&m[0], &m[1], &m[2], &m[3], &m[4], &m[5], &m[6]);
    let (ours, theirs) = a_type_clash_at_s(a, b, &[c, d, m0, m1, m2]);
    c.apply_batch(std::slice::from_ref(&ours)).unwrap();
    d.apply_batch(std::slice::from_ref(&ours)).unwrap();
    later();
    c.replace(&orders(c), &x(), doc! { "_id": 1i64, "k": 0, "s": { "u": 1, "v": 9 } }, false)
        .unwrap();
    let w = own(c).pop().unwrap();
    later();
    d.replace(&orders(d), &x(), doc! { "_id": 1i64, "k": 0, "s": { "u": 1, "y": 7 } }, false)
        .unwrap();
    let w_d = own(d).pop().unwrap();
    assert!(w_d.stamp.hlc > w.stamp.hlc, "premise: w' is later than w");
    m0.apply_batch(&[ours.clone(), theirs.clone()]).unwrap();
    let relayed: Vec<OplogEntry> =
        own(m0).into_iter().filter(|e| e.kind.is_loss_record()).collect();
    assert!(!relayed.is_empty(), "premise: M0 reported the clash, its own loss entries");
    m1.apply_batch(&[ours.clone(), w.clone(), w_d.clone()]).unwrap();
    let mut stream = open(m1, None).expect("premise: the tail opens on M1");
    m1.apply_batch(&relayed).unwrap();
    let events = drain(&mut stream, m1).await;
    assert_eq!(
        kinds(&events).first().copied(),
        Some(OpKind::LossRecord),
        "premise: the report is the first thing shown: {events:?}"
    );
    assert!(
        kinds(&events).iter().all(|kind| !kind.is_document()),
        "premise: no document event of X is shown: {events:?}"
    );
    let held = m1.get(&orders(m1), &x()).unwrap().expect("premise: M1 holds X");
    let at_s = held.get_document("s").ok();
    assert_eq!(
        (at_s.and_then(|s| s.get_i32("v").ok()), at_s.and_then(|s| s.get_i32("y").ok())),
        (Some(9), Some(7)),
        "premise: what M1 holds at `s` carries w's part and w''s"
    );
    let token = the_reports_token(&events);
    m2.apply_batch(&[ours.clone(), theirs.clone(), w_d.clone()]).unwrap();
    let m2_holds = m2.witnessed_vector().unwrap();
    assert!(
        m2_holds.get(w.stamp.origin()) < w.stamp.hlc
            && m2_holds.get(w_d.stamp.origin()) >= w_d.stamp.hlc,
        "premise: M2 holds the winner's write, the loser's and w', and lacks w"
    );

    let waiting = open(m2, Some(token.clone()));

    assert_eq!(
        not_yet(&waiting),
        Some(vec![c.node_id()]),
        "CLAIM: the report's token waits on M2, naming w's writer: {:?}",
        waiting.as_ref().err()
    );
    m2.apply_batch(std::slice::from_ref(&w)).unwrap();
    assert!(open(m2, Some(token)).is_ok(), "CLAIM: w taken, the same token is served");
}

/// NR-22 (ii): `field`. M1's own report of the clash at `s` was minted while X stood; then M1 deletes X and its
/// tombstone is collected, so no record stands; a chain replayed from the report's stamp shows the report first, with no
/// winner (`null`). Premises: M2 holds everything of the world but the delete (and so H as it stood before the report:
/// nothing, the chain is new). CLAIM: the report's token, resumed on M2, waits, naming M1; the delete taken, served.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reports_token_with_no_record_standing_waits_for_the_delete() {
    let (m, _dirs) = engines(4);
    let (a, b, m1, m2) = (&m[0], &m[1], &m[2], &m[3]);
    let (ours, theirs) = a_type_clash_at_s(a, b, &[m1, m2]);
    m1.apply_batch(&[ours.clone(), theirs.clone()]).unwrap();
    let report = own(m1)
        .into_iter()
        .find(|e| e.kind.is_loss_record())
        .expect("premise: M1 reported the clash");
    later();
    assert!(m1.delete(&orders(m1), &x()).unwrap(), "premise: M1 deletes X");
    let deleted = own(m1).into_iter().rfind(|e| e.kind == OpKind::Delete).unwrap();
    later();
    m1.collect_garbage_at(crate::physical_now_ms() + 3_600_000, RetentionPolicy::new(u64::MAX, 0))
        .unwrap();
    assert!(m1.get(&orders(m1), &x()).unwrap().is_none(), "premise: X is gone on M1");
    let mut stream = m1
        .watch(coll(), WatchOptions { start_at: Some(report.stamp.hlc), ..Default::default() })
        .expect("premise: the chain opens at the report");
    let events = drain(&mut stream, m1).await;
    assert_eq!(
        kinds(&events).first().copied(),
        Some(OpKind::LossRecord),
        "premise: the report is shown first: {events:?}"
    );
    let token = the_reports_token(&events);
    let all_but_the_delete: Vec<OplogEntry> =
        served(m1).into_iter().filter(|e| e.stamp != deleted.stamp).collect();
    m2.apply_batch(&all_but_the_delete).unwrap();
    assert!(
        m2.witnessed_vector().unwrap().get(m1.origin()) < deleted.stamp.hlc,
        "premise: M2 holds everything of the world but the delete"
    );

    let waiting = open(m2, Some(token.clone()));

    assert_eq!(
        not_yet(&waiting),
        Some(vec![m1.node_id()]),
        "CLAIM: the report's token, with no record standing, waits on M2, naming M1: {:?}",
        waiting.as_ref().err()
    );
    m2.apply_batch(std::slice::from_ref(&deleted)).unwrap();
    assert!(open(m2, Some(token)).is_ok(), "CLAIM: the delete taken, the same token is served");
}

// -- NR-23 (c): a report read under a mark that differs ([MINE 26], [MINE 10]) ------------------------------------------

/// NR-23 (c): `field`. M1's tail stream is open on the standing life. M1 takes M0's report of the clash at `s`, relayed,
/// and reports it itself (no document entry of X ahead of it). The stream reads that batch; then, at the seam between the
/// batch's read and the report's (ST-31's seam), a page from Q applies a CARRIED delete of document 2, which raises the
/// life's `applied` mark (premises: the seam fired; the page removed document 2; the mark rose over the one the stream
/// kept). Pair 1's mark compare at the batch read cannot see it: only the report's own read can. CLAIM: the stream ends,
/// `StateApplied`, before the report is sent: the first thing it gives is the end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_report_read_under_a_mark_that_differs_is_not_sent() {
    let (m, _dirs) = engines(5);
    let (a, b, m0, m1, q) = (&m[0], &m[1], &m[2], &m[3], &m[4]);
    let (ours, theirs) = a_type_clash_at_s(a, b, &[m0, m1, q]);
    a.insert(&orders(a), doc! { "_id": 2i64, "k": 2 }).unwrap();
    let two = own(a).pop().unwrap();
    for to in [m1, q] {
        to.apply_batch(&[ours.clone(), two.clone()]).unwrap();
    }
    m0.apply_batch(&[ours.clone(), theirs.clone()]).unwrap();
    let relayed: Vec<OplogEntry> =
        own(m0).into_iter().filter(|e| e.kind.is_loss_record()).collect();
    assert!(!relayed.is_empty(), "premise: M0 reported the clash");
    later();
    assert!(q.delete(&orders(q), &DocId::Int64(2)).unwrap(), "premise: Q deletes document 2");
    let mut stream = open(m1, None).expect("premise: the tail opens on M1");
    let kept = orders(m1).mark;
    m1.apply_batch(&relayed).unwrap();
    assert!(
        own(m1).iter().any(|e| e.kind.is_loss_record()),
        "premise: M1 reported the clash itself"
    );
    let fired = std::rc::Rc::new(std::cell::Cell::new(false));
    let (seen, receiver, sender) = (std::rc::Rc::clone(&fired), Arc::clone(m1), Arc::clone(q));
    crate::watch::shown_seam::run_before_the_next_document_read(move || {
        seen.set(true);
        let mut progress = crate::SnapshotProgress::of_collection(orders_id());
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

    let events = drain(&mut stream, m1).await;

    assert!(fired.get(), "premise: the seam fired");
    assert!(
        m1.get(&orders(m1), &DocId::Int64(2)).unwrap().is_none(),
        "premise: the page removed document 2"
    );
    assert!(
        orders(m1).mark.risen_over(&kept).is_some(),
        "premise: the life's mark rose over the one the stream kept"
    );
    assert!(
        matches!(events.first(), Some(ChangeEvent::Invalidate { reason }) if reason.as_str() == "StateApplied"),
        "CLAIM: the stream ends, StateApplied, before the report is sent: {events:?}"
    );
}
