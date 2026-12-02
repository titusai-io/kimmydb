//! Unit ST, pair 2 (S2 and S3; ST plan, draft 13b, sections 3.1 to 3.3, 3.5.7 and 4.3): a `field` event is what the
//! member holds, read when the entry is handed over; an entry of an ended life is sent bare; a resumed stream's vector
//! passes over no `field` document entry at or after its boundary; the embedding worker's open (WAKE-UP) keeps pair C's
//! boundary, and every other open is SHOWN.
//!
//! Every claim reads an event through [`ChangeEvent::shown`]: its operation's name and the document it carries. Claims
//! are written as what should hold; a failure at a "premise:" line says nothing about the product.

use std::sync::Arc;

use bson::{Document, doc};
use kimmy_core::{
    CollectionId, DocId, Hlc, MergePolicy, OpKind, OplogEntry, ResumeToken, VersionVector,
};

use crate::sync::race_hooks::{self, Race};
use crate::watch::{ChangeEvent, ChangeStream, Shown, WatchOptions, WatchScope};
use crate::{Engine, SnapshotProgress, WalkScope};

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

fn everything(from: &Engine) -> Vec<OplogEntry> {
    from.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
}

/// The document entries `of` wrote itself, of `orders`.
fn own_writes(of: &Engine) -> Vec<OplogEntry> {
    everything(of)
        .into_iter()
        .filter(|e| {
            e.stamp.node == of.node_id() && e.kind.is_document() && e.collection == orders_id()
        })
        .collect()
}

fn later() {
    std::thread::sleep(std::time::Duration::from_millis(5));
}

fn orders_id() -> CollectionId {
    CollectionId::derive("shop", "orders")
}

fn x() -> DocId {
    DocId::Int64(1)
}

fn held(e: &Engine, id: &DocId) -> Option<Document> {
    let coll = e.get_collection("shop", "orders").unwrap();
    e.get(&coll, id).unwrap()
}

/// A whole-document write, as a client holding `id` would send it back with `field` set to `value`.
fn set(e: &Engine, id: &DocId, field: &str, value: &str) -> OplogEntry {
    let coll = e.get_collection("shop", "orders").unwrap();
    let mut document = e.get(&coll, id).unwrap().expect("premise: the document to change");
    document.insert(field, value);
    e.replace(&coll, id, document, false).unwrap();
    own_writes(e).pop().expect("premise: the write's entry")
}

/// A stream of `orders`, SHOWN: at the tail, or resumed after `token`.
fn open(e: &Engine, token: Option<ResumeToken>) -> crate::Result<ChangeStream> {
    e.watch(
        WatchScope::Collection(orders_id()),
        WatchOptions { resume_after: token, start_at: None, ..Default::default() },
    )
}

/// What `stream` hands out until it has been quiet for 700 ms, or ends.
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

/// What each event for `id` shows, in order.
fn shown_for(events: &[ChangeEvent], id: &DocId) -> Vec<Shown> {
    events
        .iter()
        .filter(|event| {
            matches!(event, ChangeEvent::Change { entry, .. } if entry.doc_id.as_ref() == Some(id))
        })
        .filter_map(ChangeEvent::shown)
        .collect()
}

/// The stamps of the document entries `events` handed out.
fn handed(events: &[ChangeEvent]) -> Vec<kimmy_core::Stamp> {
    events
        .iter()
        .filter_map(|event| match event {
            ChangeEvent::Change { entry, .. } if entry.kind.is_document() => Some(entry.stamp),
            _ => None,
        })
        .collect()
}

fn ended_by(events: &[ChangeEvent]) -> Option<&'static str> {
    events.iter().find_map(|event| match event {
        ChangeEvent::Invalidate { reason } => Some(reason.as_str()),
        ChangeEvent::Change { .. } => None,
    })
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

/// What a consumer that keeps a copy from the events holds after them: `delete` removes it, an event that carries a
/// document replaces it, any other leaves it.
fn mirrored(start: Option<Document>, shown: &[Shown]) -> Option<Document> {
    shown.iter().fold(start, |copy, event| match (event.operation, &event.document) {
        ("delete", _) => None,
        (_, Some(document)) => Some(document.clone()),
        (_, None) => copy,
    })
}

fn bare(operation: &'static str) -> Shown {
    Shown { operation, document: None }
}

fn with(operation: &'static str, document: Option<Document>) -> Shown {
    Shown { operation, document }
}

/// Plant a divergence: `on`'s witnessed vector claims `entry`, which its log and its document lack (unit ST, FS-11's
/// world: what a repair leaves, said to be).
fn claim_without_holding(on: &Engine, entry: &OplogEntry) {
    let mut claimed = VersionVector::new();
    claimed.observe(entry.stamp);
    on.absorb_witnessed(&claimed).unwrap();
    assert!(
        on.witnessed_vector().unwrap().get(entry.stamp.origin()) >= entry.stamp.hlc,
        "premise: the witnessed vector claims the entry"
    );
    assert!(!on.has_oplog_entry(&entry.stamp).unwrap(), "premise: the log lacks it");
}

/// `a` makes `orders` of `policy` and inserts X; `b` takes it. Answers both.
fn two_members(policy: MergePolicy) -> (Engine, Engine, [tempfile::TempDir; 2]) {
    let (a, da) = engine();
    let (b, db) = engine();
    let orders = a.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    a.insert(&orders, doc! { "_id": 1i64, "a": "0", "tag": "x" }).unwrap();
    b.apply_batch(&everything(&a)).unwrap();
    assert_eq!(held(&b, &x()), held(&a, &x()), "premise: the members start alike");
    (a, b, [da, db])
}

// -- S2: what a `field` event carries (FS-3, FS-4, FS-9, FS-10) --------------------------------------------------------

/// Every page of `from`'s whole-database snapshot, applied to `into`.
fn pages(into: &Engine, from: &Engine) {
    let mut progress = SnapshotProgress::whole_database();
    let mut waited = false;
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        let outcome = crate::test_pull::counted(
            &mut pages_applied,
            8,
            into.apply_snapshot_page(from.node_id(), &mut progress, &page).unwrap(),
        );
        assert!(outcome.clock_refused.is_none(), "premise: no page refused by the clock bound");
        if outcome.purge_pending.is_some() {
            assert!(!waited, "premise: a purge that finishes");
            waited = true;
            into.finish_purges_now().unwrap();
            continue;
        }
        waited = false;
    }
}

/// FS-3: a delete that leaves the document. A inserts X, deletes it, and inserts X again (a new life, made after A had
/// its own delete). M takes A's collection by a snapshot: it holds the second life, the delete folded into its state,
/// and no entry of it. A's delete entry then reaches M: it changes nothing M shows, and it is logged. Its event is
/// `replace`, with M's document.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_that_leaves_the_document_is_sent_as_a_replace_with_it() {
    let (a, _da) = engine();
    let (m, _dm) = engine();
    let orders =
        a.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.insert(&orders, doc! { "_id": 1i64, "life": "first" }).unwrap();
    later();
    assert!(a.delete(&orders, &x()).unwrap(), "premise: A deletes X");
    later();
    a.insert(&orders, doc! { "_id": 1i64, "life": "second" }).unwrap();
    let the_delete =
        own_writes(&a).into_iter().find(|e| e.kind == OpKind::Delete).expect("premise: A's delete");
    pages(&m, &a);
    let alive = held(&m, &x()).expect("premise: X stands on M");
    assert_eq!(Some(alive.clone()), held(&a, &x()), "premise: M holds A's second life");
    assert!(
        !m.has_oplog_entry(&the_delete.stamp).unwrap(),
        "premise: M took the delete as state, with no entry"
    );
    let mut stream = open(&m, None).expect("premise: the tail opens");

    m.apply_batch(std::slice::from_ref(&the_delete)).unwrap();

    assert_eq!(
        held(&m, &x()),
        Some(alive.clone()),
        "premise: X stands after the delete, as it was"
    );
    assert!(m.has_oplog_entry(&the_delete.stamp).unwrap(), "premise: the delete is logged");
    let events = drain(&mut stream, &m).await;
    let delete_shown = events
        .iter()
        .find(|event| matches!(event, ChangeEvent::Change { entry, .. } if entry.stamp == the_delete.stamp))
        .and_then(ChangeEvent::shown);
    assert_eq!(
        delete_shown,
        Some(with("replace", Some(alive))),
        "CLAIM: the delete's event is `replace`, with the document M holds: {events:?}"
    );
}

/// A's tail stream handed a write of another document; its token. Then A deletes X; B, not having taken that, changes
/// X's tag (whole-document); the members exchange. Answers A, B, the token, and the stamp of B's change.
async fn a_delete_then_an_update_elsewhere(
    policy: MergePolicy,
) -> (Engine, Engine, ResumeToken, kimmy_core::Stamp, [tempfile::TempDir; 2]) {
    let (a, b, dirs) = two_members(policy);
    let mut stream = open(&a, None).expect("premise: the tail opens");
    let orders = a.get_collection("shop", "orders").unwrap();
    a.insert(&orders, doc! { "_id": 7i64 }).unwrap();
    let token = last_token(&drain(&mut stream, &a).await);
    drop(stream);
    later();
    assert!(a.delete(&orders, &x()).unwrap(), "premise: A deletes X");
    later();
    let update = set(&b, &x(), "tag", "y");
    a.apply_batch(&everything(&b)).unwrap();
    b.apply_batch(&everything(&a)).unwrap();
    assert_eq!(held(&a, &x()), held(&b, &x()), "premise: the members agree");
    (a, b, token, update.stamp, dirs)
}

/// FS-4: a replay. A token from before both writes, resumed on its issuer: the consumer ends holding what the member
/// holds, and B's update, whose document has since gone and whose entry is no history, is `delete`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replay_ends_holding_what_the_member_holds() {
    let (a, _b, token, update, _dirs) = a_delete_then_an_update_elsewhere(MergePolicy::Field).await;
    assert_eq!(held(&a, &x()), None, "premise: X is gone on A");
    assert_eq!(
        a.collection_dropped_at(orders_id()).unwrap(),
        None,
        "premise: no drop: no entry is history"
    );
    let start = Some(doc! { "_id": 1i64, "a": "0", "tag": "x" });

    let mut resumed = open(&a, Some(token)).expect("premise: the issuer resumes its own token");
    let events = drain(&mut resumed, &a).await;

    let update_shown = events
        .iter()
        .find(|event| matches!(event, ChangeEvent::Change { entry, .. } if entry.stamp == update))
        .and_then(ChangeEvent::shown);
    assert_eq!(
        (mirrored(start, &shown_for(&events, &x())), update_shown),
        (None, Some(bare("delete"))),
        "CLAIM: the consumer ends holding nothing, as A does, and B's update is `delete`: {events:?}"
    );
}

/// FS-9, a guard: a `document` collection's event is the entry's, and no read of a stored document is made for it.
#[tokio::test]
async fn a_document_collections_event_is_the_entrys_and_reads_nothing() {
    let (m, _dm) = engine();
    let orders = m.create_collection("shop", "orders").unwrap();
    let mut stream = open(&m, None).expect("premise: the tail opens");
    m.insert(&orders, doc! { "_id": 1i64, "v": 1 }).unwrap();
    m.replace(&orders, &x(), doc! { "_id": 1i64, "v": 2 }, false).unwrap();
    let reads = crate::watch::shown_seam::DOCUMENT_READS.with(std::cell::Cell::get);

    let events = drain(&mut stream, &m).await;

    assert_eq!(
        (
            shown_for(&events, &x()),
            crate::watch::shown_seam::DOCUMENT_READS.with(std::cell::Cell::get) - reads,
        ),
        (
            vec![
                with("insert", Some(doc! { "_id": 1i64, "v": 1 })),
                with("replace", Some(doc! { "_id": 1i64, "v": 2 })),
            ],
            0,
        ),
        "CLAIM: each event is the entry's image, and no stored document was read for them"
    );
}

/// FS-10: the read fails. Under an open `field` stream, X is written, and before the stream reads it its record is made
/// unreadable (its header decodes; its body does not). Nothing of the entry's body is sent, and the stream ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_that_fails_sends_nothing_of_the_entry_and_ends_the_stream() {
    let (m, _dm) = engine();
    let orders =
        m.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    let mut stream = open(&m, None).expect("premise: the tail opens");
    m.insert(&orders, doc! { "_id": 1i64, "secret": "the entry's body" }).unwrap();
    {
        let stamp = m.document_stamp(&orders, &x()).unwrap().expect("premise: X is live");
        let txn = m.begin_write(crate::WriterHolder::Replication).unwrap();
        let mut docs = txn.open_table(crate::tables::DOCS).unwrap();
        let key = crate::docs::doc_key(&x()).unwrap();
        let record = crate::codec::encode_doc_record(&kimmy_core::DocRecord::live(
            stamp,
            b"not a bson document".to_vec(),
        ));
        assert!(crate::codec::doc_record_header(&record).is_ok(), "premise: its header decodes");
        crate::live_count::put_record(&txn, &mut docs, orders.id.0, &key, &record).unwrap();
        drop(docs);
        txn.commit().unwrap();
    }

    let mut events = Vec::new();
    let ended = loop {
        match tokio::time::timeout(std::time::Duration::from_secs(2), stream.next(&m)).await {
            Ok(Some(event)) => events.push(event),
            Ok(None) => break true,
            Err(_) => break false,
        }
    };

    let carried = shown_for(&events, &x()).into_iter().any(|shown| shown.document.is_some());
    assert_eq!(
        (carried, ended),
        (false, true),
        "CLAIM: no event carries the entry's body, and the stream ends: {events:?}"
    );
}

// -- S3: an own token passes over no `field` document entry (FS-11, FS-12; NR-17 on a database stream) ---------------

/// FS-11's world: M and B hold X (`field`); B writes e, a change of X; M does not take it, and M's witnessed vector is
/// planted to claim it. A stream on M (`scope`) is handed a later write of M's, and its token is kept.
async fn a_claimed_entry_the_member_lacks(
    scope: WatchScope,
) -> (Engine, Engine, OplogEntry, ResumeToken, [tempfile::TempDir; 2]) {
    let (b, m, dirs) = two_members(MergePolicy::Field);
    let e = set(&b, &x(), "tag", "from B");
    claim_without_holding(&m, &e);
    let mut stream = m.watch(scope, WatchOptions::default()).expect("premise: the tail opens");
    let orders = m.get_collection("shop", "orders").unwrap();
    m.insert(&orders, doc! { "_id": 7i64 }).unwrap();
    let token = last_token(&drain(&mut stream, &m).await);
    assert!(
        token.issued.as_ref().is_some_and(|i| i.delivered.get(e.stamp.origin()) >= e.stamp.hlc),
        "premise: the token covers e"
    );
    (m, b, e, token, dirs)
}

/// (a) the resume on M, THEN e comes from below; (b) e comes between the disconnect and the resume. Each claims that an
/// event for X is sent, carrying M's document.
async fn the_claimed_entry_is_sent(scope: WatchScope, e_before_the_resume: bool) {
    let (m, _b, e, token, _dirs) = a_claimed_entry_the_member_lacks(scope.clone()).await;
    if e_before_the_resume {
        m.apply_batch(std::slice::from_ref(&e)).unwrap();
        assert!(
            m.arrival_of(&e.stamp).unwrap() > m.arrival_of(&token.to_stamp()).unwrap(),
            "premise: e arrived after the token's entry"
        );
    }
    let mut resumed = m
        .watch(
            scope,
            WatchOptions { resume_after: Some(token), start_at: None, ..Default::default() },
        )
        .expect("premise: the own token resumes");
    if !e_before_the_resume {
        m.apply_batch(std::slice::from_ref(&e)).unwrap();
    }
    let now = held(&m, &x());
    assert!(
        now.as_ref().is_some_and(|d| d.get_str("tag").ok() == Some("from B")),
        "premise: e changed X on M"
    );

    let events = drain(&mut resumed, &m).await;

    assert_eq!(
        shown_for(&events, &x()).last().map(|shown| shown.document.clone()),
        Some(now),
        "CLAIM: an event for X is sent, carrying M's document: {events:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claimed_entry_that_comes_after_an_own_resume_is_sent() {
    the_claimed_entry_is_sent(WatchScope::Collection(orders_id()), false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claimed_entry_that_comes_before_an_own_resume_is_sent() {
    the_claimed_entry_is_sent(WatchScope::Collection(orders_id()), true).await;
}

/// NR-17: FS-11's world on a database stream, both legs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claimed_entry_that_comes_after_an_own_resume_is_sent_on_a_database_stream() {
    the_claimed_entry_is_sent(WatchScope::Database("shop".into()), false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claimed_entry_that_comes_before_an_own_resume_is_sent_on_a_database_stream() {
    the_claimed_entry_is_sent(WatchScope::Database("shop".into()), true).await;
}

/// FS-12, the second reconnect, on the planted divergence. M1 sends e1 and then e2; the client resumes on M2, which
/// holds e2 and lacks e1 while its witnessed vector claims e1 (planted, said to be); M2 sends e3 from its own document.
/// The client reconnects to M2 with M2's own token for e3 (premises: its issuer is M2; it covers e1; M2 lacks e1); then
/// e1 arrives: an event for X is sent, carrying M2's document.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_second_reconnect_on_the_member_that_lacked_e1_is_sent_it() {
    let (m1, m2, _dirs) = two_members(MergePolicy::Field);
    let mut on_m1 = open(&m1, None).expect("premise: the tail opens on M1");
    let e1 = set(&m1, &x(), "tag", "e1");
    later();
    let orders = m1.get_collection("shop", "orders").unwrap();
    m1.insert(&orders, doc! { "_id": 2i64, "w": "e2" }).unwrap();
    let e2 = own_writes(&m1).pop().unwrap();
    let first = drain(&mut on_m1, &m1).await;
    assert_eq!(handed(&first), vec![e1.stamp, e2.stamp], "premise: M1 sent e1 and e2");
    let m1_token = last_token(&first);
    m2.apply_batch(std::slice::from_ref(&e2)).unwrap();
    claim_without_holding(&m2, &e1);

    let mut on_m2 = open(&m2, Some(m1_token)).expect("premise: M2 serves the resume");
    // The stream reads to the tail before e3, so the token e3's event carries is past the tail: its vector is the
    // member's witnessed one, which claims e1.
    let before = drain(&mut on_m2, &m2).await;
    assert!(
        !handed(&before).contains(&e1.stamp),
        "premise: M2 sends no e1, which it lacks: {before:?}"
    );
    let on_m2_orders = m2.get_collection("shop", "orders").unwrap();
    m2.insert(&on_m2_orders, doc! { "_id": 3i64, "w": "e3" }).unwrap();
    let third = drain(&mut on_m2, &m2).await;
    assert!(shown_for(&third, &DocId::Int64(3)).len() == 1, "premise: M2 sent e3: {third:?}");
    let own = last_token(&third);
    assert!(
        own.issued.as_ref().is_some_and(
            |i| i.by == m2.origin() && i.delivered.get(e1.stamp.origin()) >= e1.stamp.hlc
        ),
        "premise: M2's own token, covering e1"
    );
    drop(on_m2);
    let mut again = open(&m2, Some(own)).expect("premise: M2 resumes its own token");

    m2.apply_batch(std::slice::from_ref(&e1)).unwrap();

    let now = held(&m2, &x());
    assert!(
        now.as_ref().is_some_and(|d| d.get_str("tag").ok() == Some("e1")),
        "premise: e1 changed X on M2"
    );
    let events = drain(&mut again, &m2).await;
    assert_eq!(
        shown_for(&events, &x()).last().map(|shown| shown.document.clone()),
        Some(now),
        "CLAIM: an event for X is sent, carrying M2's document: {events:?}"
    );
}

// -- S3: another member's token (FS-14, NR-21) -----------------------------------------------------------------------

/// M1 and M2 hold X (`field`). A client on M1 opens at the tail after M1 wrote e (so its token covers e) and is handed a
/// later write of another document, then the write of 3, both of which M2 takes; M2 lacks e, and its witnessed vector is
/// planted to claim it. The token is taken past the tail of 3's batch from an event that shows no document.
async fn a_foreign_token_covering_e(
    policy: MergePolicy,
) -> (Engine, Engine, OplogEntry, ResumeToken, [tempfile::TempDir; 2]) {
    let (m1, m2, dirs) = two_members(policy);
    let e = set(&m1, &x(), "tag", "e");
    let mut on_m1 = m1
        .watch(
            if policy == MergePolicy::Field {
                WatchScope::Collection(orders_id())
            } else {
                WatchScope::Cluster
            },
            WatchOptions::default(),
        )
        .expect("premise: the tail opens on M1");
    later();
    let orders = m1.get_collection("shop", "orders").unwrap();
    m1.insert(&orders, doc! { "_id": 2i64 }).unwrap();
    let shown = own_writes(&m1).pop().unwrap();
    let events = drain(&mut on_m1, &m1).await;
    assert_eq!(handed(&events), vec![shown.stamp], "premise: M1 handed the later write alone");
    // A token past the tail: one minted in the batch that read 2 carries the vector from before that batch, which does
    // not cover 2. A later write's token does, once the stream has read to the tail.
    later();
    m1.insert(&orders, doc! { "_id": 3i64 }).unwrap();
    let three = own_writes(&m1).pop().unwrap();
    let third = drain(&mut on_m1, &m1).await;
    assert_eq!(handed(&third), vec![three.stamp], "premise: M1 handed the write of 3");
    // An event with no document, past the tail of 3's batch: an index of `orders` for the collection stream, another
    // collection's creation for the cluster stream. Its token covers 2 and 3, and adds nothing to H (unit ST, N1), so M2
    // serves once it holds 2 and 3.
    later();
    if policy == MergePolicy::Field {
        let tag = crate::meta::IndexField { path: "tag".into(), descending: false };
        m1.create_index("shop", "orders", vec![tag], false, None).unwrap();
    } else {
        m1.create_collection("shop", "other").unwrap();
    }
    let past = drain(&mut on_m1, &m1).await;
    assert!(
        !past.is_empty() && handed(&past).is_empty(),
        "premise: M1 handed the event with no document alone: {past:?}"
    );
    let token = last_token(&past);
    assert!(
        token.issued.as_ref().is_some_and(|i| {
            [&e, &shown, &three].iter().all(|w| i.delivered.get(w.stamp.origin()) >= w.stamp.hlc)
        }),
        "premise: the token covers e, the write of 2 and the write of 3"
    );
    m2.apply_batch(&[shown, three]).unwrap();
    claim_without_holding(&m2, &e);
    (m1, m2, e, token, dirs)
}

/// FS-14: the boundary is read first. A foreign resume on M2; e comes after the open and before its first batch: an
/// event for X is sent, carrying M2's document.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_entry_after_a_foreign_resumes_boundary_is_sent() {
    let (_m1, m2, e, token, _dirs) = a_foreign_token_covering_e(MergePolicy::Field).await;
    let mut resumed = open(&m2, Some(token)).expect("premise: M2 serves the foreign resume");

    m2.apply_batch(std::slice::from_ref(&e)).unwrap();

    let now = held(&m2, &x());
    assert!(
        now.as_ref().is_some_and(|d| d.get_str("tag").ok() == Some("e")),
        "premise: e changed X on M2"
    );
    let events = drain(&mut resumed, &m2).await;
    assert_eq!(
        shown_for(&events, &x()).last().map(|shown| shown.document.clone()),
        Some(now),
        "CLAIM: an event for X is sent, carrying M2's document: {events:?}"
    );
}

/// Every position `on` holds before the seam, and that the token covers each entry there: below the boundary the search
/// has no uncovered entry to stop at.
fn the_last_position_all_covered(on: &Engine, token: &ResumeToken) -> u64 {
    let delivered = &token.issued.as_ref().expect("premise: an issued token").delivered;
    let entries = on.read_arrival_from(0, 100_000).unwrap();
    assert!(
        entries.iter().all(|e| e.stamp.hlc <= delivered.get(e.stamp.origin())),
        "premise: the token covers every entry below the boundary"
    );
    entries
        .iter()
        .filter_map(|e| on.arrival_of(&e.stamp).unwrap())
        .max()
        .expect("premise: entries below the boundary")
}

/// Arm the seam between the boundary's read and the search for where the stream starts: `e` is appended on `on` there.
fn append_at_the_resume_start(
    on: &Arc<Engine>,
    e: &OplogEntry,
) -> std::rc::Rc<std::cell::Cell<bool>> {
    let fired = std::rc::Rc::new(std::cell::Cell::new(false));
    let (seen, appender, entry) = (std::rc::Rc::clone(&fired), Arc::clone(on), e.clone());
    race_hooks::at(Race::ResumeStart, move || {
        seen.set(true);
        appender.apply_batch(std::slice::from_ref(&entry)).unwrap();
    });
    fired
}

/// NR-21: the start of a foreign resume. As FS-14, with e appended at the seam after the boundary's read and before the
/// search for where the stream starts (premises: the seam fired; e lies after every position held before; below it the
/// search has no uncovered entry to stop at). An event for X is sent, carrying M2's document.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_entry_appended_before_a_foreign_resumes_search_is_sent() {
    let (_m1, m2, e, token, _dirs) = a_foreign_token_covering_e(MergePolicy::Field).await;
    let m2 = Arc::new(m2);
    let before = the_last_position_all_covered(&m2, &token);
    let fired = append_at_the_resume_start(&m2, &e);

    let resumed = open(&m2, Some(token));

    assert!(fired.get(), "premise: the seam fired");
    let mut resumed = resumed.expect("premise: M2 serves the foreign resume");
    assert!(
        m2.arrival_of(&e.stamp).unwrap().is_some_and(|at| at > before),
        "premise: e lies after every position held before"
    );
    let now = held(&m2, &x());
    let events = drain(&mut resumed, &m2).await;
    assert_eq!(
        shown_for(&events, &x()).last().map(|shown| shown.document.clone()),
        Some(now),
        "CLAIM: an event for X is sent, carrying M2's document: {events:?}"
    );
}

// -- The wider scopes: S2 on a database stream (NR-16); pair C's boundary is the WAKE-UP reader's (FS-13, NR-28) -----

/// NR-16: a live database stream on M, which takes the newer writer's entry and then the older writer's (premises: both
/// appended, in that order; the older copy lacks the newer field). Both events carry M's document: none lacks the newer
/// field.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_database_streams_field_events_carry_what_the_member_holds() {
    let (w0, m, _dirs) = two_members(MergePolicy::Field);
    let (w1, _dw1) = engine();
    w1.apply_batch(&everything(&w0)).unwrap();
    let older = set(&w0, &x(), "b", "old");
    later();
    let newer = set(&w1, &x(), "n", "new");
    let mut stream = m
        .watch(WatchScope::Database("shop".into()), WatchOptions::default())
        .expect("premise: the database stream opens");

    m.apply_batch(std::slice::from_ref(&newer)).unwrap();
    m.apply_batch(std::slice::from_ref(&older)).unwrap();

    assert!(
        m.arrival_of(&newer.stamp).unwrap() < m.arrival_of(&older.stamp).unwrap(),
        "premise: both appended, the newer first"
    );
    assert!(
        older.document().unwrap().is_some_and(|d| !d.contains_key("n")),
        "premise: the older copy lacks the newer field"
    );
    let stored = held(&m, &x()).expect("premise: X stands");
    assert_eq!(stored.get_str("n").ok(), Some("new"), "premise: M holds the newer field");
    let events = drain(&mut stream, &m).await;
    assert_eq!(
        shown_for(&events, &x()).into_iter().map(|shown| shown.document).collect::<Vec<_>>(),
        vec![Some(stored.clone()), Some(stored)],
        "CLAIM: both events carry M's document: {events:?}"
    );
}

/// FS-13's leg on a SHOWN cluster stream, `document` policy, the divergence planted: M2's witnessed vector claims e and
/// lacks it. A client's token from M1 covers e; it resumes on M2's cluster stream (SHOWN, the default); e then arrives
/// and wins: the covered late arrival is passed over, and a later write of M2's is the next thing given.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shown_cluster_stream_passes_over_a_covered_document_entry() {
    let (_m1, m2, e, token, _dirs) = a_foreign_token_covering_e(MergePolicy::Document).await;
    let mut resumed = m2
        .watch(
            WatchScope::Cluster,
            WatchOptions { resume_after: Some(token), start_at: None, ..Default::default() },
        )
        .expect("premise: M2 serves the foreign resume");

    m2.apply_batch(std::slice::from_ref(&e)).unwrap();
    let orders = m2.get_collection("shop", "orders").unwrap();
    m2.insert(&orders, doc! { "_id": 9i64 }).unwrap();
    let later_write = own_writes(&m2).pop().unwrap();

    assert!(
        held(&m2, &x()).is_some_and(|d| d.get_str("tag").ok() == Some("e")),
        "premise: e won on M2"
    );
    let events = drain(&mut resumed, &m2).await;
    assert_eq!(
        handed(&events),
        vec![later_write.stamp],
        "CLAIM: e is passed over, and M2's later write is the next thing given: {events:?}"
    );
}

/// NR-28: the WAKE-UP reader resumes on a token its member did not issue (as after a restore), FS-11's planted
/// divergence; at the seam between the boundary's read and the search for the start, the covered `document` entry is
/// appended. The reader is HANDED that entry.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_wake_up_reader_is_handed_an_entry_appended_before_its_search() {
    let (_m1, m2, e, token, _dirs) = a_foreign_token_covering_e(MergePolicy::Document).await;
    let m2 = Arc::new(m2);
    let before = the_last_position_all_covered(&m2, &token);
    let fired = append_at_the_resume_start(&m2, &e);

    let resumed = m2.watch(WatchScope::Cluster, WatchOptions::wake_up(Some(token)));

    assert!(fired.get(), "premise: the seam fired");
    let mut resumed = resumed.expect("premise: M2 serves the reader's resume");
    assert!(
        m2.arrival_of(&e.stamp).unwrap().is_some_and(|at| at > before),
        "premise: e lies after every position held before"
    );
    let events = drain(&mut resumed, &m2).await;
    assert!(handed(&events).contains(&e.stamp), "CLAIM: the reader is handed e: {events:?}");
}

// -- [MINE 10]: nothing is sent after a mark (ST-31) -----------------------------------------------------------------

/// ST-31, the page leg: a `field` stream on a standing life; a batch read holds entry e of X, history on no test; at the
/// seam between the batch read and the read of X's document, a page applies a CARRIED DELETE of X (premises: X was live
/// and is gone; the arrival index not grown). Nothing is sent for e: the next thing the stream gives is the invalidate,
/// `StateApplied`.
#[tokio::test]
async fn nothing_is_sent_for_an_entry_read_before_a_page_removed_its_document() {
    let (a, b, _dirs) = two_members(MergePolicy::Field);
    let (a, b) = (Arc::new(a), Arc::new(b));
    let mut stream = open(&b, None).expect("premise: the tail opens");
    let e = set(&a, &x(), "tag", "e");
    b.apply_batch(std::slice::from_ref(&e)).unwrap();
    assert_eq!(
        b.collection_dropped_at(orders_id()).unwrap(),
        None,
        "premise: e is history on no test"
    );
    later();
    assert!(
        a.delete(&a.get_collection("shop", "orders").unwrap(), &x()).unwrap(),
        "premise: A deletes X"
    );
    let positions = b.read_arrival_from(0, 100_000).unwrap().len();
    let fired = std::rc::Rc::new(std::cell::Cell::new(false));
    let (seen, receiver, sender) = (std::rc::Rc::clone(&fired), Arc::clone(&b), Arc::clone(&a));
    crate::watch::shown_seam::run_before_the_next_document_read(move || {
        seen.set(true);
        let mut progress = SnapshotProgress::of_collection(orders_id());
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

    let first = tokio::time::timeout(std::time::Duration::from_secs(2), stream.next(&b)).await;

    assert!(fired.get(), "premise: the seam fired");
    assert_eq!(held(&b, &x()), None, "premise: the page removed X");
    assert_eq!(
        b.read_arrival_from(0, 100_000).unwrap().len(),
        positions,
        "premise: the arrival index not grown"
    );
    assert!(
        matches!(&first, Ok(Some(ChangeEvent::Invalidate { reason })) if reason.as_str() == "StateApplied"),
        "CLAIM: nothing is sent for e; the next thing given is the invalidate, StateApplied: {first:?}"
    );
}

/// ST-31, the sweep leg: B's newer life takes life 1's X under an open stream; the batch read holds X's entry, history on
/// no test then; at the seam the drop's entry reaches B and its sweep removes X. Nothing is sent for the entry: the next
/// thing given is the invalidate, `CollectionDropped`.
#[tokio::test]
async fn nothing_is_sent_for_an_entry_read_before_a_sweep_removed_its_document() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let first_life =
        a.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.insert(&first_life, doc! { "_id": 1i64, "life": 1 }).unwrap();
    let before_the_drop = everything(&a);
    later();
    assert!(a.drop_collection("shop", "orders").unwrap(), "premise: A drops life 1");
    a.finish_purges_now().unwrap();
    let the_drop = everything(&a)
        .into_iter()
        .find(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .expect("premise: the drop's entry");
    later();
    b.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    let b = Arc::new(b);
    let mut stream = open(&b, None).expect("premise: the tail opens");
    let of_x: Vec<OplogEntry> =
        before_the_drop.into_iter().filter(|e| e.kind.is_document()).collect();
    b.apply_batch(&of_x).unwrap();
    assert!(held(&b, &x()).is_some(), "premise: B took X");
    assert_eq!(
        b.collection_dropped_at(orders_id()).unwrap(),
        None,
        "premise: X's entry is history on no test"
    );
    let fired = std::rc::Rc::new(std::cell::Cell::new(false));
    let (seen, receiver) = (std::rc::Rc::clone(&fired), Arc::clone(&b));
    crate::watch::shown_seam::run_before_the_next_document_read(move || {
        seen.set(true);
        receiver.apply_batch(std::slice::from_ref(&the_drop)).unwrap();
    });

    let first = tokio::time::timeout(std::time::Duration::from_secs(2), stream.next(&b)).await;

    assert!(fired.get(), "premise: the seam fired");
    assert_eq!(held(&b, &x()), None, "premise: the sweep removed X");
    assert!(
        matches!(&first, Ok(Some(ChangeEvent::Invalidate { reason })) if reason.as_str() == "CollectionDropped"),
        "CLAIM: nothing is sent for X's entry; the next thing given is the invalidate, CollectionDropped: {first:?}"
    );
}

// -- S2-H: an entry of an ended life is sent bare (ST-32a to ST-32d, ST-44) -----------------------------------------

/// Raise both of the mark's times on `orders` (a commit that marked the life, by the one writer).
fn mark_the_life(e: &Engine) {
    let txn = e.begin_write(crate::WriterHolder::Ddl).unwrap();
    let held = e.lock_the_mark();
    let named = [("shop".to_string(), "orders".to_string())];
    crate::collection_mark::raise(e, &txn, &held, &named, crate::collection_mark::Raise::Applied)
        .unwrap();
    txn.commit().unwrap();
    let row = e.get_collection("shop", "orders").unwrap();
    assert!(!row.mark.is_empty(), "premise: the kept mark holds a time");
}

/// A `field` stream opened on a life and not read (`marked`: after a commit that marked the life); two inserts; the
/// collection dropped here; (`again`: the name made again, the same `_id` holding another document). Answers the events.
async fn inserts_then_the_burial(
    policy: MergePolicy,
    marked: bool,
    again: bool,
) -> Vec<ChangeEvent> {
    let (m, _dm) = engine();
    let orders = m.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    if marked {
        mark_the_life(&m);
    }
    let mut stream = open(&m, None).expect("premise: the tail opens");
    m.insert(&orders, doc! { "_id": 1i64, "text": "MARKED ONE" }).unwrap();
    m.insert(&orders, doc! { "_id": 2i64, "text": "MARKED TWO" }).unwrap();
    assert!(m.drop_collection("shop", "orders").unwrap(), "premise: the collection is dropped");
    m.finish_purges_now().unwrap();
    if again {
        let remade = m.create_collection_with_policy("shop", "orders", policy, None).unwrap();
        m.insert(&remade, doc! { "_id": 1i64, "text": "NEW LIFE" }).unwrap();
        let row = m.get_collection("shop", "orders").unwrap();
        assert!(row.mark.is_empty(), "premise: the new row is never marked");
    } else {
        assert!(m.get_collection("shop", "orders").is_err(), "premise: no row");
    }
    drain(&mut stream, &m).await
}

/// The claim of ST-32a, ST-32b and ST-44: each insert of the ended life arrives bare, in order, then `CollectionDropped`.
fn claim_bare_then_dropped(events: &[ChangeEvent]) {
    let documents: Vec<Option<Shown>> = events
        .iter()
        .filter(
            |event| matches!(event, ChangeEvent::Change { entry, .. } if entry.kind.is_document()),
        )
        .map(ChangeEvent::shown)
        .collect();
    assert_eq!(
        (documents, ended_by(events)),
        (vec![Some(bare("insert")), Some(bare("insert"))], Some("CollectionDropped")),
        "CLAIM: each insert arrives bare (its name, no document), then CollectionDropped: {events:?}"
    );
}

/// ST-32a, gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ended_lifes_inserts_arrive_bare_before_the_end() {
    claim_bare_then_dropped(&inserts_then_the_burial(MergePolicy::Field, false, false).await);
}

/// ST-32a's second leg: the kept mark is not empty.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ended_lifes_inserts_arrive_bare_under_a_kept_mark() {
    claim_bare_then_dropped(&inserts_then_the_burial(MergePolicy::Field, true, false).await);
}

/// ST-32b, made again: no event carries the new life's document.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ended_lifes_inserts_arrive_bare_when_the_name_is_made_again() {
    claim_bare_then_dropped(&inserts_then_the_burial(MergePolicy::Field, false, true).await);
}

/// ST-32b's second leg: a kept mark, then the name made again, its row never marked.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ended_lifes_inserts_arrive_bare_when_a_marked_name_is_made_again() {
    claim_bare_then_dropped(&inserts_then_the_burial(MergePolicy::Field, true, true).await);
}

/// ST-44, the `document` leg: the drop's backlog is sent bare.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_document_collections_dropped_backlog_arrives_bare() {
    claim_bare_then_dropped(&inserts_then_the_burial(MergePolicy::Document, false, false).await);
}

/// ST-44, the made-again `document` leg.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_document_collections_dropped_backlog_arrives_bare_when_the_name_is_made_again() {
    claim_bare_then_dropped(&inserts_then_the_burial(MergePolicy::Document, false, true).await);
}

/// ST-32c, kept, by the database's entry HAND-DELIVERED ALONE (said to be). M writes X (life before the drop) and then,
/// after the database drop's stamp, Y (above it); the drop's entry reaches M alone, which keeps the life, re-dated; its
/// sweep is stopped right after its marker commit, ahead of its first changing commit, so X's record stays live. M then
/// writes Z. Premises: `created` moved; no mark has risen; the stream has read nothing yet. X's insert goes bare; Y's and
/// Z's carry M's documents.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_kept_lifes_entries_above_the_drop_carry_the_document_and_below_it_go_bare() {
    let (m, _dm) = engine();
    let (y, _dy) = engine();
    let orders =
        m.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    let created = orders.created;
    let mut stream = open(&m, None).expect("premise: the tail opens");
    m.insert(&orders, doc! { "_id": 1i64, "w": "below" }).unwrap();
    y.create_collection("shop", "z").unwrap();
    later();
    assert!(y.drop_database("shop").unwrap(), "premise: Y drops the database");
    let drop = everything(&y)
        .into_iter()
        .find(|e| {
            e.kind == OpKind::DropCollection && e.collection == kimmy_core::database_drop_id("shop")
        })
        .expect("premise: the database drop's entry");
    later();
    m.insert(&orders, doc! { "_id": 2i64, "w": "above" }).unwrap();
    crate::late_drop::hooks::run_after_the_next_marker_commit(|| {
        Err(crate::StorageError::Stopping(crate::StopReason::Shutdown))
    });
    let stopped = m.apply_batch(std::slice::from_ref(&drop));
    assert!(
        matches!(stopped, Err(crate::StorageError::Stopping(_))),
        "premise: the sweep stopped: {stopped:?}"
    );
    let row = m.get_collection("shop", "orders").expect("premise: the life is kept");
    assert_ne!(row.created, created, "premise: `created` moved");
    assert!(row.mark.is_empty(), "premise: no mark has risen");
    assert!(held(&m, &x()).is_some(), "premise: X's record is still live");
    m.insert(&row, doc! { "_id": 3i64, "w": "after" }).unwrap();
    let (two, three) = (held(&m, &DocId::Int64(2)), held(&m, &DocId::Int64(3)));

    let events = drain(&mut stream, &m).await;

    let documents: Vec<Option<Shown>> = events
        .iter()
        .filter(
            |event| matches!(event, ChangeEvent::Change { entry, .. } if entry.kind.is_document()),
        )
        .map(ChangeEvent::shown)
        .collect();
    assert_eq!(
        documents.into_iter().take(3).collect::<Vec<_>>(),
        vec![Some(bare("insert")), Some(with("insert", two)), Some(with("insert", three))],
        "CLAIM: the ended life's insert goes bare; the kept life's carry M's documents: {events:?}"
    );
}

/// ST-32d, a guard: a standing life with a floor, an entry above it: sent as S2 says, with the document.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_entry_above_a_floor_carries_the_document() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let first_life =
        a.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.insert(&first_life, doc! { "_id": 1i64 }).unwrap();
    let before_the_drop = everything(&a);
    later();
    assert!(a.drop_collection("shop", "orders").unwrap(), "premise: A drops life 1");
    a.finish_purges_now().unwrap();
    let the_drop = everything(&a)
        .into_iter()
        .find(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .expect("premise: the drop's entry");
    later();
    b.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    b.apply_batch(&before_the_drop).unwrap();
    b.apply_batch(std::slice::from_ref(&the_drop)).unwrap();
    let row = b.get_collection("shop", "orders").unwrap();
    assert!(row.floor_in_force().is_some(), "premise: a floor in force");
    let mut stream = open(&b, None).expect("premise: the tail opens");

    b.insert(&row, doc! { "_id": 3i64, "w": "above" }).unwrap();

    let events = drain(&mut stream, &b).await;
    assert_eq!(
        shown_for(&events, &DocId::Int64(3)),
        vec![with("insert", held(&b, &DocId::Int64(3)))],
        "CLAIM: the entry above the floor carries the document: {events:?}"
    );
}
