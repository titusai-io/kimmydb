//! Unit ST, pair 4c (V1; ST plan, draft 13e, 3.5.8 and 4.7): at every resume, the stream's delivered vector, and the
//! vector it skips by, is the token's delivered vector LOWERED to this member's own witnessed vector, origin by origin,
//! read in the resume's one read. A member skips, and hands on, only what it holds; every kind of entry is judged by
//! that one vector.
//!
//! Worlds are built with `apply_batch` and pages. NR-29, NR-30 and FS-13's first leg are in kimmy-cluster, on the
//! transport. Claims are written as what should hold; a failure at a "premise:" line says nothing about the product.

use std::sync::Arc;

use bson::doc;
use kimmy_core::{
    CollectionId, DocId, Hlc, MergePolicy, OpKind, OplogEntry, ResumeToken, Stamp, VersionVector,
};

use crate::sync::race_hooks::{self, Race};
use crate::watch::{ChangeEvent, ChangeStream, WatchOptions, WatchScope};
use crate::{Engine, SnapshotProgress, WalkScope};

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

fn everything(from: &Engine) -> Vec<OplogEntry> {
    from.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
}

fn own_writes(of: &Engine) -> Vec<OplogEntry> {
    everything(of).into_iter().filter(|e| e.stamp.node == of.node_id()).collect()
}

/// `of`'s own last entry.
fn last_own(of: &Engine) -> OplogEntry {
    own_writes(of).pop().expect("premise: an entry of its own")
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

fn make_orders(e: &Engine) {
    e.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
}

fn insert(e: &Engine, id: i64) -> OplogEntry {
    e.insert(&orders(e), doc! { "_id": id, "text": format!("doc {id}") }).unwrap();
    last_own(e)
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

/// The first thing `events` gave: an entry's stamp, or the end's reason.
fn first_given(events: &[ChangeEvent]) -> Option<Result<Stamp, &'static str>> {
    events.first().map(|event| match event {
        ChangeEvent::Change { entry, .. } => Ok(entry.stamp),
        ChangeEvent::Invalidate { reason } => Err(reason.as_str()),
    })
}

fn covers(token: &ResumeToken, stamp: &Stamp) -> bool {
    token.issued.as_ref().is_some_and(|i| i.delivered.get(stamp.origin()) >= stamp.hlc)
}

fn claims(e: &Engine, stamp: &Stamp) -> bool {
    e.witnessed_vector().unwrap().get(stamp.origin()) >= stamp.hlc
}

/// An event with no document past the tail of `stream`'s last batch (an index of `orders`): its token covers what
/// `stream`'s member had witnessed at that tail, and adds nothing to H.
async fn token_past_the_tail(stream: &mut ChangeStream, e: &Engine, field: &str) -> ResumeToken {
    let index = crate::meta::IndexField { path: field.into(), descending: false };
    e.create_index("shop", "orders", vec![index], false, None).unwrap();
    let past = drain(stream, e).await;
    assert!(!past.is_empty() && handed(&past).is_empty(), "premise: the index alone: {past:?}");
    last_token(&past)
}

fn whole_snapshot(into: &Engine, from: &Engine) {
    let mut progress = SnapshotProgress::whole_database();
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        crate::test_pull::counted(
            &mut pages_applied,
            8,
            into.apply_snapshot_page(from.node_id(), &mut progress, &page).unwrap(),
        );
    }
}

// -- NR-31: a bare tombstone under an open stream ---------------------------------------------------------------------

/// NR-31: the client holds X by its own read on M2. It opens a tail on M, which holds nothing of X; M takes D's whole
/// snapshot, which carries X's delete d as a BARE tombstone and grants the span; M then takes two further writes of E,
/// the second made only after the client was handed the first, and the client takes the second's token. Premises: the
/// token covers d; d reaches M2 as an entry, from F, which still holds it; M's snapshot changed no read (no mark rose,
/// the stream went on). It resumes on M2, which lacks d. When d reaches M2, the client is sent it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bare_tombstone_a_token_covers_is_sent_where_its_entry_arrives_later() {
    let (m, _dirs) = engines(6);
    let (o, d, f, mm, m2, e) = (&m[0], &m[1], &m[2], &m[3], &m[4], &m[5]);
    make_orders(o);
    let creation = everything(o);
    let x_insert = insert(o, 1);
    for other in [d, f, mm, m2, e] {
        other.apply_batch(&creation).unwrap();
    }
    for other in [d, m2] {
        other.apply_batch(std::slice::from_ref(&x_insert)).unwrap();
    }
    later();
    assert!(d.delete(&orders(d), &x()).unwrap(), "premise: D deletes X");
    let deleted = last_own(d);
    f.apply_batch(&[x_insert.clone(), deleted.clone()]).unwrap();
    assert!(
        m2.get(&orders(m2), &x()).unwrap().is_some(),
        "premise: the client's read on M2 shows X"
    );

    let mut stream = open(mm, None).expect("premise: the tail opens on M");
    whole_snapshot(mm, d);
    assert!(
        !mm.has_oplog_entry(&deleted.stamp).unwrap() && claims(mm, &deleted.stamp),
        "premise: M took d bare, and its witnessed vector claims it"
    );
    assert!(orders(mm).mark.is_empty(), "premise: M's snapshot changed no read (no mark)");
    later();
    let fifth = insert(e, 5);
    for to in [mm, m2] {
        to.apply_batch(std::slice::from_ref(&fifth)).unwrap();
    }
    assert_eq!(
        handed(&drain(&mut stream, mm).await),
        vec![fifth.stamp],
        "premise: the first, handed"
    );
    later();
    let sixth = insert(e, 6);
    for to in [mm, m2] {
        to.apply_batch(std::slice::from_ref(&sixth)).unwrap();
    }
    let events = drain(&mut stream, mm).await;
    assert_eq!(handed(&events), vec![sixth.stamp], "premise: the second, handed after the first");
    let token = last_token(&events);
    assert!(covers(&token, &deleted.stamp), "premise: the token covers d");
    assert!(!claims(m2, &deleted.stamp), "premise: M2 lacks d");

    let mut resumed = open(m2, Some(token)).expect("premise: M2 serves the resume");
    m2.apply_batch(std::slice::from_ref(&deleted)).unwrap();
    assert!(m2.has_oplog_entry(&deleted.stamp).unwrap(), "premise: d reaches M2 as an entry");
    let after = drain(&mut resumed, m2).await;

    assert!(handed(&after).contains(&deleted.stamp), "CLAIM: the client is sent d: {after:?}");
}

// -- NR-32: a guard ---------------------------------------------------------------------------------------------------

/// NR-32, a guard: an entry M2 HELD at the resume and the token covers, the live record's own (so N1-D would not pass it
/// over), is not sent again: the next thing sent is M2's later write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_entry_held_at_the_resume_and_covered_is_not_sent_again() {
    let (m, _dirs) = engines(2);
    let (m1, m2) = (&m[0], &m[1]);
    make_orders(m1);
    m2.apply_batch(&everything(m1)).unwrap();
    let mut stream = open(m1, None).expect("premise: the tail opens on M1");
    let two = insert(m1, 2);
    assert_eq!(handed(&drain(&mut stream, m1).await), vec![two.stamp], "premise: M1 showed it");
    let token = token_past_the_tail(&mut stream, m1, "text").await;
    assert!(covers(&token, &two.stamp), "premise: the token covers it");
    m2.apply_batch(std::slice::from_ref(&two)).unwrap();
    assert_eq!(
        m2.document_stamp(&orders(m2), &DocId::Int64(2)).unwrap(),
        Some(two.stamp),
        "premise: M2 holds it, the live record's own"
    );

    let mut resumed = open(m2, Some(token)).expect("premise: M2 serves the resume");
    later();
    let y = insert(m2, 3);
    let events = drain(&mut resumed, m2).await;

    assert_eq!(handed(&events), vec![y.stamp], "CLAIM: not sent again: {events:?}");
}

// -- NR-33: the own token (a defence row) -----------------------------------------------------------------------------

/// NR-33, a defence row: no product route gives such a token. HAND-BUILT, said to be: a token this member issued, whose
/// delivered vector claims an entry of O's that this member lacks and does not claim. That entry is sent when it
/// arrives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_own_token_claiming_what_the_member_lacks_is_sent_it_when_it_arrives() {
    let (m, _dirs) = engines(2);
    let (me, o) = (&m[0], &m[1]);
    make_orders(me);
    let mine = insert(me, 1);
    o.apply_batch(&everything(me)).unwrap();
    later();
    let theirs = insert(o, 7);
    let mut delivered = VersionVector::new();
    delivered.observe(mine.stamp);
    delivered.observe(theirs.stamp);
    let token = ResumeToken::issued(mine.stamp, me.origin(), delivered);
    assert!(
        !me.has_oplog_entry(&theirs.stamp).unwrap() && !claims(me, &theirs.stamp),
        "premise: the member lacks O's entry and does not claim it"
    );

    let mut resumed = open(me, Some(token)).expect("premise: the own token resumes");
    me.apply_batch(std::slice::from_ref(&theirs)).unwrap();
    let events = drain(&mut resumed, me).await;

    assert!(
        handed(&events).contains(&theirs.stamp),
        "CLAIM: it is sent when it arrives: {events:?}"
    );
}

// -- NR-34: the one read ----------------------------------------------------------------------------------------------

/// NR-34: NR-29's world (M0 inserts X; M2, not having heard, inserts X too, later; M0 deletes its own, e1, the newest;
/// M1 holds M0's writes and shows the client a write of M3's). The client resumes on M2, and e1 arrives at M2 just
/// AFTER the resume's one read (the seam at the start of a foreign resume). Premises: the token covers e1; M2's
/// witnessed vector lacked it at the read; it lands at or after the boundary. It is sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_covered_delete_that_arrives_just_after_the_one_read_is_sent() {
    let (m, _dirs) = engines(4);
    let (m0, m1, m2, m3) = (&m[0], &m[1], &m[2], &m[3]);
    make_orders(m0);
    let creation = everything(m0);
    for other in [m1, m2, m3] {
        other.apply_batch(&creation).unwrap();
    }
    later();
    let ours = insert(m0, 1);
    later();
    let theirs = insert(m2, 1);
    later();
    assert!(m0.delete(&orders(m0), &x()).unwrap(), "premise: M0 deletes");
    let e1 = last_own(m0);
    assert!(
        ours.stamp.hlc < theirs.stamp.hlc && theirs.stamp.hlc < e1.stamp.hlc,
        "premise: e1 is the newest"
    );
    m1.apply_batch(&[ours.clone(), e1.clone()]).unwrap();
    let mut stream = open(m1, None).expect("premise: the tail opens on M1");
    later();
    let two = insert(m3, 2);
    for to in [m1, m2] {
        to.apply_batch(std::slice::from_ref(&two)).unwrap();
    }
    let events = drain(&mut stream, m1).await;
    assert_eq!(handed(&events), vec![two.stamp], "premise: M1 showed the write of M3's");
    let token = last_token(&events);
    assert!(
        covers(&token, &e1.stamp) && !covers(&token, &theirs.stamp),
        "premise: covers e1, not e0"
    );
    assert!(!claims(m2, &e1.stamp), "premise: M2 lacks e1");
    let last_before = m2.read_arrival_from(0, 100_000).unwrap().len();

    let (arriving, receiver) = (vec![ours.clone(), e1.clone()], Arc::clone(m2));
    // The apply's outcome is not read: where e1 landed is the premise, and only the arrival index below can say it.
    let (resumed, _) = race_hooks::race(
        Race::ResumeStart,
        move || receiver.apply_batch(&arriving).unwrap(),
        || open(m2, Some(token)),
    );
    let mut resumed = resumed.expect("premise: M2 serves the resume");
    let order = m2.read_arrival_from(0, 100_000).unwrap();
    assert!(
        order.iter().position(|entry| entry.stamp == e1.stamp).is_some_and(|at| at >= last_before),
        "premise: e1 landed at or after the boundary"
    );
    let after = drain(&mut resumed, m2).await;

    assert!(handed(&after).contains(&e1.stamp), "CLAIM: e1 is sent: {after:?}");
}

// -- NR-35, NR-36: a covered drop ----------------------------------------------------------------------------------------

/// NR-35: a drop D of the stream's collection, covered by the token's vector and lacked by M2 at the resume, arrives;
/// the stream is not read again until M2 has also applied, by entries, a creation of the name after D (Y's) and an
/// insert into that new life. Premises: D is not below the token's `lowest`; the token covers neither the creation nor
/// the insert; the new life's row holds no mark. The next thing the stream gives is `invalidate` `CollectionDropped`.
///
/// M1's token covers D without M1 holding it: M1 takes X's later writes, made after D in another collection, ahead of D
/// (said to be: an order of arrival a transport would not make, built by `apply_batch`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_covered_drop_that_arrives_ends_the_stream_ahead_of_the_next_life() {
    let (m, _dirs) = engines(4);
    let (xm, m1, m2, y) = (&m[0], &m[1], &m[2], &m[3]);
    make_orders(xm);
    let creation = everything(xm);
    for other in [m1, m2, y] {
        other.apply_batch(&creation).unwrap();
    }
    let mut stream = open(m1, None).expect("premise: the tail opens on M1");
    later();
    let r = insert(xm, 1);
    for to in [m1, m2, y] {
        to.apply_batch(std::slice::from_ref(&r)).unwrap();
    }
    assert_eq!(handed(&drain(&mut stream, m1).await), vec![r.stamp], "premise: M1 showed R");
    later();
    assert!(xm.drop_collection("shop", "orders").unwrap(), "premise: X drops orders");
    xm.finish_purges_now().unwrap();
    let dropped: Vec<OplogEntry> = everything(xm)
        .into_iter()
        .filter(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .collect();
    assert_eq!(dropped.len(), 1, "premise: D's entry");
    later();
    let other = xm.create_collection("shop", "other").unwrap();
    xm.insert(&other, doc! { "_id": 1i64 }).unwrap();
    let after_d: Vec<OplogEntry> =
        everything(xm).into_iter().filter(|e| e.collection == other.id).collect();
    m1.apply_batch(&after_d).unwrap();
    // X's later writes are their own batch of M1's stream: a token carries the vector from before its batch, so the
    // index's token covers D only from a later batch.
    let between = drain(&mut stream, m1).await;
    assert!(
        handed(&between).is_empty(),
        "premise: X's later writes show nothing on orders: {between:?}"
    );
    let token = token_past_the_tail(&mut stream, m1, "text").await;
    assert!(covers(&token, &dropped[0].stamp), "premise: the token covers D");
    assert!(
        token
            .issued
            .as_ref()
            .and_then(|i| i.lowest)
            .is_some_and(|lowest| lowest <= dropped[0].stamp.hlc),
        "premise: D is not below the token's lowest"
    );
    assert!(!claims(m2, &dropped[0].stamp), "premise: M2 lacks D");

    let mut resumed = open(m2, Some(token.clone())).expect("premise: M2 serves the resume");
    y.apply_batch(&dropped).unwrap();
    y.finish_purges_now().unwrap();
    later();
    make_orders(y);
    let new_life: Vec<OplogEntry> =
        own_writes(y).into_iter().filter(|e| e.collection == orders_id()).collect();
    later();
    let nine = insert(y, 9);
    m2.apply_batch(&dropped).unwrap();
    m2.finish_purges_now().unwrap();
    m2.apply_batch(&new_life).unwrap();
    m2.apply_batch(std::slice::from_ref(&nine)).unwrap();
    assert!(
        !covers(&token, &nine.stamp) && new_life.iter().all(|e| !covers(&token, &e.stamp)),
        "premise: the token covers neither the creation nor the insert"
    );
    assert!(orders(m2).mark.is_empty(), "premise: the new life's row holds no mark");
    let events = drain(&mut resumed, m2).await;

    assert_eq!(
        first_given(&events),
        Some(Err("CollectionDropped")),
        "CLAIM: the next thing given is the end, ahead of the new life: {events:?}"
    );
}

/// NR-35b: NR-35's claim with legal operations alone. ENGINE-LEVEL: no product surface hands a client a database or
/// cluster token (the API's only watch route is a collection's, and the worker keeps its own tokens); this pins [MINE 4]
/// with legal operations and guards a future database or cluster watch route. A token carries no scope, and a
/// collection stream accepts a database stream's token ([MINE 4]). M1's database stream on `shop` passes over X's drop D of `orders`: a database stream does
/// not end at a collection's drop, and the batch that takes D merges M1's witnessed vector into its delivered vector,
/// so the stream covers D with the client never told of it. In a LATER batch it shows w, M2's own write into another
/// collection of `shop` (w is not of D's origin, so M2 can hold it without D), and the client takes w's token. Premises:
/// the token covers D; H names neither D nor anything M2 lacks; M2 lacks D; D is not below the token's `lowest`. The
/// client opens a stream on `orders` on M2 with it. M2 then takes D, Y's new life of `orders` and an insert into it, by
/// entries. The next thing the stream gives is `invalidate` `CollectionDropped`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_database_streams_token_that_passed_a_drop_ends_the_collections_stream_where_the_drop_arrives()
 {
    let (m, _dirs) = engines(4);
    let (xm, m1, m2, y) = (&m[0], &m[1], &m[2], &m[3]);
    make_orders(xm);
    let creation = everything(xm);
    for other in [m1, m2, y] {
        other.apply_batch(&creation).unwrap();
    }
    let mut database = m1
        .watch(WatchScope::Database("shop".into()), WatchOptions::default())
        .expect("premise: M1's database stream opens at its tail");
    later();
    let r = insert(xm, 1);
    for to in [m1, m2, y] {
        to.apply_batch(std::slice::from_ref(&r)).unwrap();
    }
    assert_eq!(handed(&drain(&mut database, m1).await), vec![r.stamp], "premise: M1 showed R");
    later();
    assert!(xm.drop_collection("shop", "orders").unwrap(), "premise: X drops orders");
    xm.finish_purges_now().unwrap();
    let dropped: Vec<OplogEntry> = everything(xm)
        .into_iter()
        .filter(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .collect();
    assert_eq!(dropped.len(), 1, "premise: D's entry");
    m1.apply_batch(&dropped).unwrap();
    m1.finish_purges_now().unwrap();
    let passed = drain(&mut database, m1).await;
    assert!(
        handed(&passed).is_empty()
            && !passed.iter().any(|e| matches!(e, ChangeEvent::Invalidate { .. })),
        "premise: M1's database stream passes D, shows no document, and goes on: {passed:?}"
    );
    later();
    let other = m2.create_collection("shop", "other").unwrap();
    m2.insert(&other, doc! { "_id": 1i64 }).unwrap();
    let w = last_own(m2);
    m1.apply_batch(&own_writes(m2)).unwrap();
    let events = drain(&mut database, m1).await;
    assert_eq!(handed(&events), vec![w.stamp], "premise: M1 showed w, in a later batch than D's");
    let token = last_token(&events);
    assert!(covers(&token, &dropped[0].stamp), "premise: the token covers D");
    let issued = token.issued.as_ref().expect("premise: an issued token");
    let h = issued.h.as_ref().expect("premise: the token carries H");
    assert!(
        h.get(dropped[0].stamp.origin()) < dropped[0].stamp.hlc
            && m2.witnessed_vector().unwrap().covers(h),
        "premise: H names neither D nor anything M2 lacks"
    );
    assert!(!claims(m2, &dropped[0].stamp), "premise: M2 lacks D");
    assert!(
        issued.opened.is_none() && dropped[0].stamp.hlc <= token.hlc,
        "premise: a database token, so its `lowest` is its own stamp, and D is not below it"
    );

    let mut resumed = open(m2, Some(token.clone())).expect("premise: M2 serves the resume");
    y.apply_batch(&dropped).unwrap();
    y.finish_purges_now().unwrap();
    later();
    make_orders(y);
    let new_life: Vec<OplogEntry> =
        own_writes(y).into_iter().filter(|e| e.collection == orders_id()).collect();
    later();
    let nine = insert(y, 9);
    m2.apply_batch(&dropped).unwrap();
    m2.finish_purges_now().unwrap();
    m2.apply_batch(&new_life).unwrap();
    m2.apply_batch(std::slice::from_ref(&nine)).unwrap();
    assert!(
        !covers(&token, &nine.stamp) && new_life.iter().all(|e| !covers(&token, &e.stamp)),
        "premise: the token covers neither the creation nor the insert"
    );
    assert!(orders(m2).mark.is_empty(), "premise: the new life's row holds no mark");
    let events = drain(&mut resumed, m2).await;

    assert_eq!(
        first_given(&events),
        Some(Err("CollectionDropped")),
        "CLAIM: the next thing given is the end, ahead of the new life: {events:?}"
    );
}

/// NR-36, a guard: the same with an EARLIER life's drop, relayed, its stamp below the token's `lowest`: passed over, and
/// the stream goes on (a further write is the next thing sent).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_covered_drop_of_an_earlier_life_is_passed_over() {
    // Life 0 is Z's, made and dropped; life 1 is X's, made after D0. M2 takes life 1 alone, so it holds nothing of Z's.
    let (m, _dirs) = engines(4);
    let (z, xm, m1, m2) = (&m[0], &m[1], &m[2], &m[3]);
    make_orders(z);
    later();
    assert!(z.drop_collection("shop", "orders").unwrap(), "premise: Z drops life 0");
    z.finish_purges_now().unwrap();
    let life0 = everything(z);
    let dropped: Vec<OplogEntry> = life0
        .iter()
        .filter(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .cloned()
        .collect();
    assert_eq!(dropped.len(), 1, "premise: D0's entry");
    xm.apply_batch(&life0).unwrap();
    xm.finish_purges_now().unwrap();
    later();
    make_orders(xm);
    let life1: Vec<OplogEntry> =
        own_writes(xm).into_iter().filter(|e| e.kind == OpKind::CreateCollection).collect();
    assert_eq!(life1.len(), 1, "premise: life 1's creation");
    m1.apply_batch(&life0).unwrap();
    m1.finish_purges_now().unwrap();
    m1.apply_batch(&life1).unwrap();
    m2.apply_batch(&life1).unwrap();
    let mut stream = open(m1, None).expect("premise: the tail opens on M1");
    later();
    let r1 = insert(xm, 1);
    for to in [m1, m2] {
        to.apply_batch(std::slice::from_ref(&r1)).unwrap();
    }
    assert_eq!(handed(&drain(&mut stream, m1).await), vec![r1.stamp], "premise: M1 showed R1");
    let token = token_past_the_tail(&mut stream, m1, "text").await;
    assert!(covers(&token, &dropped[0].stamp), "premise: the token covers D0");
    assert!(
        token
            .issued
            .as_ref()
            .and_then(|i| i.lowest)
            .is_some_and(|lowest| dropped[0].stamp.hlc < lowest),
        "premise: D0 is below the token's lowest"
    );
    assert!(!claims(m2, &dropped[0].stamp), "premise: M2 lacks D0");

    let mut resumed = open(m2, Some(token)).expect("premise: M2 serves the resume");
    m2.apply_batch(&dropped).unwrap();
    assert!(m2.has_oplog_entry(&dropped[0].stamp).unwrap(), "premise: D0 relayed into M2's log");
    assert!(orders(m2).mark.is_empty(), "premise: the life M2 follows stands, unmarked");
    later();
    let y = insert(m2, 5);
    let events = drain(&mut resumed, m2).await;

    assert_eq!(
        first_given(&events),
        Some(Ok(y.stamp)),
        "CLAIM: D0 is passed over; the next thing given is M2's later write: {events:?}"
    );
}
