//! A collection stream is told what changed under it with no event of its own.
//! A sweep that removes or thins a live document ends the open stream `CollectionDropped`;
//! state a snapshot page applies, or a held entry delivered again, ends it `StateApplied`; a resume with a token from a
//! chain opened before either is refused (`410`, an expired token).
//!
//! Every claim is read through the stream: an invalidate is compared by its name on the wire (`as_str`), so these rows
//! name `StateApplied` before the product has it. Claims are written as what should hold; a failure at a "premise:"
//! line says nothing about the product.
//!
//! The table's premises (plan 4): every token is stamped above the floor in force; on the member that resumes, the
//! token's stream delivered nothing at or below the floor (its `lowest`, asserted on what it delivered).

use bson::doc;
use kimmy_core::{CollectionId, DocId, Hlc, MergePolicy, OpKind, OplogEntry, ResumeToken, Stamp};
use redb::{ReadableDatabase, ReadableTable};

use crate::watch::{ChangeEvent, ChangeStream, WatchOptions, WatchScope};
use crate::{Engine, SnapshotProgress, WalkScope};

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

fn transfer_under(into: &Engine, from: &Engine, mut progress: SnapshotProgress) {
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

fn transfer(into: &Engine, from: &Engine) {
    transfer_under(into, from, SnapshotProgress::whole_database());
}

fn everything(from: &Engine) -> Vec<OplogEntry> {
    from.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
}

fn pull(into: &Engine, from: &Engine) {
    into.apply_batch(&everything(from)).unwrap();
}

fn later() {
    std::thread::sleep(std::time::Duration::from_millis(5));
}

fn orders_id() -> CollectionId {
    CollectionId::derive("shop", "orders")
}

fn has(e: &Engine, id: i64) -> bool {
    let coll = e.get_collection("shop", "orders").unwrap();
    e.get(&coll, &DocId::Int64(id)).unwrap().is_some()
}

fn contents(e: &Engine) -> std::collections::BTreeMap<i64, bson::Document> {
    let coll = e.get_collection("shop", "orders").unwrap();
    (1..=9).filter_map(|id| e.get(&coll, &DocId::Int64(id)).unwrap().map(|d| (id, d))).collect()
}

fn changed(
    before: &std::collections::BTreeMap<i64, bson::Document>,
    after: &std::collections::BTreeMap<i64, bson::Document>,
) -> Vec<i64> {
    (1..=9).filter(|id| before.get(id) != after.get(id)).collect()
}

/// A stream of `orders`: at the tail, or resumed after `token`.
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

/// The wire name of the invalidate that ended `events`, if one did.
fn ended_by(events: &[ChangeEvent]) -> Option<&'static str> {
    events.iter().find_map(|event| match event {
        ChangeEvent::Invalidate { reason } => Some(reason.as_str()),
        ChangeEvent::Change { .. } => None,
    })
}

/// The documents an event names, in order.
fn told(events: &[ChangeEvent]) -> Vec<Option<DocId>> {
    events
        .iter()
        .filter_map(|event| match event {
            ChangeEvent::Change { entry, .. } => Some(entry.doc_id.clone()),
            ChangeEvent::Invalidate { .. } => None,
        })
        .collect()
}

/// The token of the last thing in `events`.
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

fn refused(outcome: &crate::Result<ChangeStream>) -> bool {
    matches!(outcome, Err(crate::StorageError::Core(kimmy_core::Error::ResumeTokenExpired)))
}

/// The stamps `events` delivered for documents.
fn delivered_stamps(events: &[ChangeEvent]) -> Vec<Stamp> {
    events
        .iter()
        .filter_map(|event| match event {
            ChangeEvent::Change { entry, .. } if entry.kind.is_document() => Some(entry.stamp),
            _ => None,
        })
        .collect()
}

// -- A snapshot page under an open stream (ST-26, FS-8, ST-27, ST-39) -------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Route {
    Whole,
    Repair,
    Converge,
}

fn progress_of(route: Route, from: &Engine) -> SnapshotProgress {
    match route {
        Route::Whole => SnapshotProgress::whole_database(),
        Route::Repair => SnapshotProgress::of_collection(orders_id()),
        Route::Converge => {
            SnapshotProgress::of_collection_converging(orders_id(), from.version_vector().unwrap())
        }
    }
}

/// `b` holds documents 1 and 3 of `a`'s collection and has a tail stream open that has handed out document 7, B's own.
/// `a` then makes `writes`, and `b` takes `a`'s page by `route`, no entries. Answers the stream, its token, what the
/// page changed on `b`, and the engines.
struct PageWorld {
    a: Engine,
    b: Engine,
    stream: ChangeStream,
    token: ResumeToken,
    changed: Vec<i64>,
    _dirs: [tempfile::TempDir; 2],
}

async fn a_page_under_a_stream(
    policy: MergePolicy,
    route: Route,
    writes: impl FnOnce(&Engine),
) -> PageWorld {
    let (a, da) = engine();
    let (b, db) = engine();
    let on_a = a.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    a.insert(&on_a, doc! { "_id": 1, "x": 0 }).unwrap();
    a.insert(&on_a, doc! { "_id": 3, "x": 0 }).unwrap();
    pull(&b, &a);
    assert!(has(&b, 1) && has(&b, 3), "premise: B holds documents 1 and 3");
    let mut stream = open(&b, None).expect("premise: the tail opens");
    b.insert(&b.get_collection("shop", "orders").unwrap(), doc! { "_id": 7 }).unwrap();
    let first = drain(&mut stream, &b).await;
    assert_eq!(told(&first), [Some(DocId::Int64(7))], "premise: the stream is live, and handed 7");
    let token = last_token(&first);
    later();
    writes(&a);
    later();
    let before = contents(&b);
    transfer_under(&b, &a, progress_of(route, &a));
    let changed = changed(&before, &contents(&b));
    PageWorld { a, b, stream, token, changed, _dirs: [da, db] }
}

/// The page's writes of ST-26's world: `a` deletes 1, changes 3 and inserts 2.
fn delete_change_insert(a: &Engine) {
    let on_a = a.get_collection("shop", "orders").unwrap();
    assert!(a.delete(&on_a, &DocId::Int64(1)).unwrap(), "premise: A deletes 1");
    a.replace(&on_a, &DocId::Int64(3), doc! { "_id": 3, "x": 1 }, false).unwrap();
    a.insert(&on_a, doc! { "_id": 2, "x": 0 }).unwrap();
}

/// ST-26's open legs (FS-8 is held by them): a `field` page changes documents under an open stream, with no entry.
async fn a_field_page_ends_the_open_stream(route: Route) {
    let mut w = a_page_under_a_stream(MergePolicy::Field, route, delete_change_insert).await;
    assert!(w.changed.contains(&3), "premise: the page changed document 3: {:?}", w.changed);
    if route != Route::Converge {
        assert!(w.changed.contains(&1), "premise: the page removed document 1: {:?}", w.changed);
    }

    let events = drain(&mut w.stream, &w.b).await;

    assert_eq!(
        ended_by(&events),
        Some("StateApplied"),
        "CLAIM: the open stream ends with the page's reason: {events:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_whole_field_page_ends_the_open_stream() {
    a_field_page_ends_the_open_stream(Route::Whole).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_repair_field_page_ends_the_open_stream() {
    a_field_page_ends_the_open_stream(Route::Repair).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_converge_field_page_ends_the_open_stream() {
    a_field_page_ends_the_open_stream(Route::Converge).await;
}

/// ST-26's resume leg: a chain opened before a repair page is refused after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_from_before_a_field_repair_page_is_refused() {
    let w = a_page_under_a_stream(MergePolicy::Field, Route::Repair, delete_change_insert).await;
    assert!(
        w.changed.contains(&1) && w.changed.contains(&3),
        "premise: the page changed: {:?}",
        w.changed
    );
    drop(w.stream);

    let resumed = open(&w.b, Some(w.token.clone()));

    assert!(refused(&resumed), "CLAIM: the resume is refused: {:?}", resumed.as_ref().err());
}

/// ST-27, a guard: a `document` page marks nothing. Each document it changed was told by an entry that took a new
/// arrival (premise), and the stream goes on.
async fn a_document_page_ends_nothing(route: Route) {
    let mut w = a_page_under_a_stream(MergePolicy::Document, route, delete_change_insert).await;
    assert!(!w.changed.is_empty(), "premise: the page changed documents");

    let events = drain(&mut w.stream, &w.b).await;

    // One claim: a stream that ends before it hands the page's entries over fails here, not at a premise.
    let named = told(&events);
    assert_eq!(
        (ended_by(&events), w.changed.iter().all(|id| named.contains(&Some(DocId::Int64(*id))))),
        (None, true),
        "CLAIM: the stream goes on, and each changed document is told by its entry: changed {:?}, told {named:?}, \
         {events:?}",
        w.changed
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_whole_document_page_ends_nothing() {
    a_document_page_ends_nothing(Route::Whole).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_repair_document_page_ends_nothing() {
    a_document_page_ends_nothing(Route::Repair).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_converge_document_page_ends_nothing() {
    a_document_page_ends_nothing(Route::Converge).await;
}

/// ST-39: a `field` page whose ONLY change is a carried delete of a live document.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_field_page_whose_only_change_is_a_carried_delete_ends_the_open_stream() {
    let mut w = a_page_under_a_stream(MergePolicy::Field, Route::Repair, |a| {
        let on_a = a.get_collection("shop", "orders").unwrap();
        assert!(a.delete(&on_a, &DocId::Int64(1)).unwrap(), "premise: A deletes 1");
    })
    .await;
    assert_eq!(w.changed, [1], "premise: the page's one change is document 1's removal");

    let events = drain(&mut w.stream, &w.b).await;

    assert_eq!(
        ended_by(&events),
        Some("StateApplied"),
        "CLAIM: the open stream ends with the page's reason: {events:?}"
    );
}

// -- A sweep under an open stream, on the NEWER-LIFE route (ST-7, ST-8, ST-20) ----------------------------------------

/// `a` makes `orders` (life 1), inserts document 1, and drops it; `b` makes its own life after the drop. Answers `b`,
/// `a`, the drop's stamp, the entries from before the drop, and the drop's entry. `policy` is life 1's and `b`'s.
struct NewerLife {
    b: Engine,
    a: Engine,
    dropped: Stamp,
    before_the_drop: Vec<OplogEntry>,
    drop_entry: OplogEntry,
    _dirs: [tempfile::TempDir; 2],
}

fn a_newer_life(policy: MergePolicy) -> NewerLife {
    let (a, da) = engine();
    let (b, db) = engine();
    let first = a.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    a.insert(&first, doc! { "_id": 1, "a": 1 }).unwrap();
    let before_the_drop = everything(&a);
    later();
    assert!(a.drop_collection("shop", "orders").unwrap(), "premise: A drops life 1");
    a.finish_purges_now().unwrap();
    let dropped =
        a.collection_dropped_at(orders_id()).unwrap().expect("premise: the drop's tombstone");
    let drop_entry = everything(&a)
        .into_iter()
        .find(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .expect("premise: the drop's entry");
    later();
    b.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    assert!(
        b.get_collection("shop", "orders").unwrap().created > dropped.hlc,
        "premise: B's life began after the drop"
    );
    NewerLife { b, a, dropped, before_the_drop, drop_entry, _dirs: [da, db] }
}

/// `b` takes life 1's document 1, then opens a tail stream, which hands out `b`'s own insert of 3: a token above the
/// drop whose stream delivered nothing at or below the floor (the table's premises).
async fn a_later_token(w: &NewerLife) -> (ChangeStream, ResumeToken) {
    w.b.apply_batch(&w.before_the_drop).unwrap();
    assert!(has(&w.b, 1), "premise: B took in document 1");
    let mut stream = open(&w.b, None).expect("premise: the tail opens");
    later();
    w.b.insert(&w.b.get_collection("shop", "orders").unwrap(), doc! { "_id": 3 }).unwrap();
    let events = drain(&mut stream, &w.b).await;
    assert_eq!(told(&events), [Some(DocId::Int64(3))], "premise: the stream handed 3");
    assert!(
        delivered_stamps(&events).iter().all(|s| *s > w.dropped),
        "premise: the stream delivered nothing at or below the floor"
    );
    let token = last_token(&events);
    assert!(token.to_stamp() > w.dropped, "premise: the token is above the drop");
    (stream, token)
}

/// ST-7 by the entry alone: the drop's entry reaches `b`, whose life is newer; its sweep removes document 1.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sweep_by_the_drops_entry_ends_the_open_stream_and_refuses_its_token() {
    let w = a_newer_life(MergePolicy::Document);
    let (mut stream, token) = a_later_token(&w).await;

    w.b.apply_batch(std::slice::from_ref(&w.drop_entry)).unwrap();

    assert!(!has(&w.b, 1), "premise: the sweep removed document 1");
    assert!(has(&w.b, 3), "premise: and kept B's own life");
    let events = drain(&mut stream, &w.b).await;
    assert_eq!(
        ended_by(&events),
        Some("CollectionDropped"),
        "CLAIM: the open stream ends: {events:?}"
    );
    drop(stream);
    let resumed = open(&w.b, Some(token));
    assert!(
        refused(&resumed),
        "CLAIM: a resume with its token is refused: {:?}",
        resumed.as_ref().err()
    );
}

/// ST-7 by a page: `c` relays `a`'s drop and `a`'s next life by scoped pages and writes into that life; `b` takes `c`'s
/// whole page, whose floor removes document 1 (the first branch: no drop record).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sweep_by_a_pages_floor_ends_the_open_stream_and_refuses_its_token() {
    let w = a_newer_life(MergePolicy::Document);
    let (mut stream, token) = a_later_token(&w).await;
    let (c, _dc) = engine();
    transfer_under(&c, &w.a, SnapshotProgress::of_collection(orders_id()));
    later();
    w.a.create_collection("shop", "orders").unwrap();
    transfer_under(&c, &w.a, SnapshotProgress::of_collection(orders_id()));
    c.insert(&c.get_collection("shop", "orders").unwrap(), doc! { "_id": 2 }).unwrap();
    assert_eq!(
        c.get_collection("shop", "orders").unwrap().incarnation_floor,
        Some(w.dropped.hlc),
        "premise: C carries the floor"
    );

    transfer(&w.b, &c);

    assert!(!has(&w.b, 1), "premise: the page's floor removed document 1");
    assert_eq!(
        w.b.get_collection("shop", "orders").unwrap().incarnation_floor,
        Some(w.dropped.hlc),
        "premise: B took the floor"
    );
    let events = drain(&mut stream, &w.b).await;
    assert_eq!(
        ended_by(&events),
        Some("CollectionDropped"),
        "CLAIM: the open stream ends: {events:?}"
    );
    drop(stream);
    let resumed = open(&w.b, Some(token));
    assert!(
        refused(&resumed),
        "CLAIM: a resume with its token is refused: {:?}",
        resumed.as_ref().err()
    );
}

/// ST-8, the client that listed: a tail stream that has delivered nothing, idle when the sweep removes document 1.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_idle_stream_ends_when_a_sweep_removes_a_document_it_never_delivered() {
    let w = a_newer_life(MergePolicy::Document);
    w.b.apply_batch(&w.before_the_drop).unwrap();
    assert!(has(&w.b, 1), "premise: B took in document 1");
    let mut stream = open(&w.b, None).expect("premise: the tail opens");
    assert!(drain(&mut stream, &w.b).await.is_empty(), "premise: the stream is idle");

    w.b.apply_batch(std::slice::from_ref(&w.drop_entry)).unwrap();

    assert!(!has(&w.b, 1), "premise: the sweep removed document 1");
    let events = drain(&mut stream, &w.b).await;
    assert_eq!(
        ended_by(&events),
        Some("CollectionDropped"),
        "CLAIM: the idle stream ends: {events:?}"
    );
}

/// ST-20: a `field` sweep that only thins. Life 1's document 1 is written after the drop by a member that had not heard
/// it (`a` field `b`), so on `b` its record is stamped after the drop and still holds `a`; the sweep removes `a` and
/// keeps the document. Premises: no document removed, the document live, the field gone.
async fn a_thinning_sweep(resume: bool) {
    let w = a_newer_life(MergePolicy::Field);
    let (x, _dx) = engine();
    x.apply_batch(&w.before_the_drop).unwrap();
    later();
    // X has not heard the drop: its write of `b` is stamped after it.
    let on_x = x.get_collection("shop", "orders").unwrap();
    x.replace(&on_x, &DocId::Int64(1), doc! { "_id": 1, "a": 1, "b": 2 }, false).unwrap();
    let write = everything(&x)
        .into_iter()
        .find(|e| e.kind == OpKind::Replace && e.doc_id == Some(DocId::Int64(1)))
        .expect("premise: X's write");
    assert!(write.stamp > w.dropped, "premise: the write is stamped after the drop");
    w.b.apply_batch(&w.before_the_drop).unwrap();
    let mut stream = open(&w.b, None).expect("premise: the tail opens");
    w.b.apply_batch(std::slice::from_ref(&write)).unwrap();
    let first = drain(&mut stream, &w.b).await;
    assert_eq!(told(&first), [Some(DocId::Int64(1))], "premise: the stream handed the write");
    assert!(
        delivered_stamps(&first).iter().all(|s| *s > w.dropped),
        "premise: the stream delivered nothing at or below the floor"
    );
    let token = last_token(&first);

    w.b.apply_batch(std::slice::from_ref(&w.drop_entry)).unwrap();

    let after = contents(&w.b);
    assert_eq!(
        after.get(&1).map(|d| (d.contains_key("a"), d.contains_key("b"))),
        Some((false, true)),
        "premise: the sweep thinned document 1 and kept it live"
    );
    assert_eq!(after.len(), 1, "premise: no document was removed: {after:?}");
    assert_eq!(
        w.b.get_collection("shop", "orders").unwrap().incarnation_floor,
        Some(w.dropped.hlc),
        "premise: the sweep ran to its end"
    );
    if resume {
        drop(stream);
        let resumed = open(&w.b, Some(token));
        assert!(
            refused(&resumed),
            "CLAIM: a resume from before the thinning is refused: {:?}",
            resumed.as_ref().err()
        );
    } else {
        let events = drain(&mut stream, &w.b).await;
        assert_eq!(
            ended_by(&events),
            Some("CollectionDropped"),
            "CLAIM: the open stream ends: {events:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sweep_that_only_thins_ends_the_open_stream() {
    a_thinning_sweep(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sweep_that_only_thins_refuses_a_resume_from_before_it() {
    a_thinning_sweep(true).await;
}

// -- Guards: a sweep that changes no read, and the wider scopes (ST-9, ST-18) -----------------------------------------

/// ST-9, a guard: a sweep that WROTE and changed no read. `dead`: life 1's document 1 was deleted before the drop, so
/// the sweep tombstones a record already dead. Else (`field`): life 1 wrote and then removed field `a` of document 1,
/// which a member that had not heard the drop wrote again after it; the sweep removes only the dead cell. No stream
/// ends, no token is refused, and a later write is the next thing the stream gives.
async fn a_sweep_that_changes_no_read(dead: bool) {
    let policy = if dead { MergePolicy::Document } else { MergePolicy::Field };
    let (a, _da) = engine();
    let (b, _db) = engine();
    let first = a.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    a.insert(&first, doc! { "_id": 1, "a": 1, "t": 1 }).unwrap();
    if dead {
        assert!(a.delete(&first, &DocId::Int64(1)).unwrap(), "premise: A deletes 1 in life 1");
    } else {
        a.replace(&first, &DocId::Int64(1), doc! { "_id": 1, "t": 1 }, false).unwrap();
    }
    let before_the_drop = everything(&a);
    let (x, _dx) = engine();
    x.apply_batch(&before_the_drop).unwrap();
    later();
    assert!(a.drop_collection("shop", "orders").unwrap(), "premise: A drops life 1");
    let dropped = a.collection_dropped_at(orders_id()).unwrap().expect("premise: the tombstone");
    let drop_entry = everything(&a)
        .into_iter()
        .find(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .expect("premise: the drop's entry");
    later();
    b.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    b.apply_batch(&before_the_drop).unwrap();
    if !dead {
        // X has not heard the drop: its write keeps document 1 live past the floor.
        x.replace(
            &x.get_collection("shop", "orders").unwrap(),
            &DocId::Int64(1),
            doc! { "_id": 1, "t": 2 },
            false,
        )
        .unwrap();
        let write = everything(&x)
            .into_iter()
            .rfind(|e| e.doc_id == Some(DocId::Int64(1)) && e.stamp > dropped)
            .expect("premise: X's write after the drop");
        b.apply_batch(std::slice::from_ref(&write)).unwrap();
    }
    let mut stream = open(&b, None).expect("premise: the tail opens");
    b.insert(&b.get_collection("shop", "orders").unwrap(), doc! { "_id": 3 }).unwrap();
    let first_events = drain(&mut stream, &b).await;
    let token = last_token(&first_events);
    assert!(token.to_stamp() > dropped, "premise: the token is above the drop");
    let before = contents(&b);

    b.apply_batch(std::slice::from_ref(&drop_entry)).unwrap();

    assert_eq!(
        b.get_collection("shop", "orders").unwrap().incarnation_floor,
        Some(dropped.hlc),
        "premise: the sweep ran to its end"
    );
    assert_eq!(contents(&b), before, "premise: no read of the collection changed");
    b.insert(&b.get_collection("shop", "orders").unwrap(), doc! { "_id": 4 }).unwrap();
    let events = drain(&mut stream, &b).await;
    assert_eq!(ended_by(&events), None, "CLAIM: no stream ends: {events:?}");
    assert_eq!(
        told(&events),
        [Some(DocId::Int64(4))],
        "CLAIM: the later write is the next thing given"
    );
    drop(stream);
    let resumed = open(&b, Some(token));
    assert!(resumed.is_ok(), "CLAIM: no token is refused: {:?}", resumed.as_ref().err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sweep_that_tombstones_a_dead_record_ends_nothing() {
    a_sweep_that_changes_no_read(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sweep_that_removes_only_a_dead_cell_ends_nothing() {
    a_sweep_that_changes_no_read(false).await;
}

/// ST-9's guard for a `field` collection: a sweep's chunk that buries ONLY a dead record. Life 1's document 1 was
/// inserted and deleted, and B holds its tombstone. **A PLANTED STATE:** the tombstone is stamped again after the drop,
/// its state unchanged (all of it at or below the drop), as a peer's or a damaged store's state can leave it (the
/// thinning names the case). The sweep thins it to a bare state and buries it, dead as it was. No read changed: the
/// open stream is not ended, and a later write is the next thing it gives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_field_sweep_that_buries_only_a_dead_record_ends_nothing() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let first =
        a.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.insert(&first, doc! { "_id": 1, "a": 1 }).unwrap();
    assert!(a.delete(&first, &DocId::Int64(1)).unwrap(), "premise: A deletes 1 in life 1");
    let before_the_drop = everything(&a);
    later();
    assert!(a.drop_collection("shop", "orders").unwrap(), "premise: A drops life 1");
    let dropped = a.collection_dropped_at(orders_id()).unwrap().expect("premise: the tombstone");
    let drop_entry = everything(&a)
        .into_iter()
        .find(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .expect("premise: the drop's entry");
    later();
    b.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    b.apply_batch(&before_the_drop).unwrap();
    assert!(!has(&b, 1), "premise: B holds document 1 dead");
    let id = b.get_collection("shop", "orders").unwrap().id;
    let key = crate::docs::doc_key(&DocId::Int64(1)).unwrap();
    let stored = |e: &Engine| {
        let txn = e.db().begin_read().unwrap();
        let docs = txn.open_table(crate::tables::DOCS).unwrap();
        let raw = docs.get((id.0, key.as_slice())).unwrap().expect("premise: the record");
        crate::codec::decode_doc_record_with_meta(raw.value()).unwrap()
    };
    {
        let mut record = stored(&b);
        assert!(record.document().unwrap().is_none(), "premise: the record is dead");
        let txn = b.begin_write(crate::WriterHolder::Replication).unwrap();
        // Minted under the writer, as every write path mints (ADR-148).
        record.stamp = b.next_stamp();
        assert!(record.stamp > dropped, "premise: stamped again after the drop");
        let mut docs = txn.open_table(crate::tables::DOCS).unwrap();
        let bytes = crate::codec::encode_doc_record(&record);
        crate::live_count::put_record(&txn, &mut docs, id.0, &key, &bytes).unwrap();
        drop(docs);
        txn.commit().unwrap();
    }
    let mut stream = open(&b, None).expect("premise: the tail opens");
    b.insert(&b.get_collection("shop", "orders").unwrap(), doc! { "_id": 3 }).unwrap();
    assert_eq!(
        told(&drain(&mut stream, &b).await),
        [Some(DocId::Int64(3))],
        "premise: the stream is live, and handed 3"
    );
    let before = contents(&b);

    b.apply_batch(std::slice::from_ref(&drop_entry)).unwrap();

    assert_eq!(
        b.get_collection("shop", "orders").unwrap().incarnation_floor,
        Some(dropped.hlc),
        "premise: the sweep ran to its end"
    );
    let buried = stored(&b);
    assert_eq!(
        (buried.stamp, buried.document().unwrap().is_none()),
        (dropped, true),
        "premise: the sweep buried the record at the drop, dead"
    );
    assert_eq!(contents(&b), before, "premise: no read of the collection changed");
    b.insert(&b.get_collection("shop", "orders").unwrap(), doc! { "_id": 4 }).unwrap();
    let events = drain(&mut stream, &b).await;
    assert_eq!(
        (ended_by(&events), told(&events)),
        (None, vec![Some(DocId::Int64(4))]),
        "CLAIM: the stream is not ended, and the later write is the next thing given: {events:?}"
    );
}

/// ST-9's second leg: a chain opened after a changing sweep is accepted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_chain_opened_after_a_changing_sweep_is_accepted() {
    let w = a_newer_life(MergePolicy::Document);
    w.b.apply_batch(&w.before_the_drop).unwrap();
    w.b.apply_batch(std::slice::from_ref(&w.drop_entry)).unwrap();
    assert!(!has(&w.b, 1), "premise: the sweep removed document 1");
    let mut stream = open(&w.b, None).expect("premise: the tail opens");
    w.b.insert(&w.b.get_collection("shop", "orders").unwrap(), doc! { "_id": 3 }).unwrap();
    let token = last_token(&drain(&mut stream, &w.b).await);
    drop(stream);

    let resumed = open(&w.b, Some(token));

    let mut resumed = resumed.expect("CLAIM: the chain's token is accepted");
    w.b.insert(&w.b.get_collection("shop", "orders").unwrap(), doc! { "_id": 4 }).unwrap();
    let events = drain(&mut resumed, &w.b).await;
    assert_eq!(told(&events), [Some(DocId::Int64(4))], "CLAIM: and it goes on");
}

/// ST-18, a guard: cluster and database streams open across a changing sweep do not end; each delivers a later write,
/// and its earlier token resumes it. The collection stream beside them ends (its own claim, read last).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_wider_scopes_go_on_across_a_changing_sweep() {
    let w = a_newer_life(MergePolicy::Document);
    w.b.apply_batch(&w.before_the_drop).unwrap();
    let scopes = [WatchScope::Cluster, WatchScope::Database("shop".into())];
    let mut wide: Vec<ChangeStream> = scopes
        .iter()
        .map(|scope| w.b.watch(scope.clone(), WatchOptions::default()).unwrap())
        .collect();
    let mut beside = open(&w.b, None).expect("premise: the collection tail opens");
    w.b.insert(&w.b.get_collection("shop", "orders").unwrap(), doc! { "_id": 3 }).unwrap();
    let mut tokens = Vec::new();
    for stream in &mut wide {
        tokens.push(last_token(&drain(stream, &w.b).await));
    }
    drain(&mut beside, &w.b).await;

    w.b.apply_batch(std::slice::from_ref(&w.drop_entry)).unwrap();

    assert!(!has(&w.b, 1), "premise: the sweep removed document 1");
    w.b.insert(&w.b.get_collection("shop", "orders").unwrap(), doc! { "_id": 4 }).unwrap();
    for (scope, stream) in scopes.iter().zip(&mut wide) {
        let events = drain(stream, &w.b).await;
        assert_eq!(ended_by(&events), None, "CLAIM: the {scope:?} stream goes on: {events:?}");
        assert!(
            told(&events).contains(&Some(DocId::Int64(4))),
            "CLAIM: the {scope:?} stream delivers the later write: {events:?}"
        );
    }
    drop(wide);
    for (scope, token) in scopes.iter().zip(tokens) {
        let resumed = w.b.watch(
            scope.clone(),
            WatchOptions { resume_after: Some(token), start_at: None, ..Default::default() },
        );
        assert!(
            resumed.is_ok(),
            "CLAIM: the {scope:?} token resumes: {:?}",
            resumed.as_ref().err()
        );
    }
    let events = drain(&mut beside, &w.b).await;
    assert_eq!(
        ended_by(&events),
        Some("CollectionDropped"),
        "CLAIM: the collection stream beside them ends: {events:?}"
    );
}

// -- Replays, chains and tokens across members (ST-22, ST-23, ST-34) --------------------------------------------------

/// ST-22: after a changing sweep, a stream from the start is handed an entry that arrived before the sweep; its token
/// is accepted and goes on, here and (`elsewhere`) on another member that swept before the open.
async fn a_replay_after_a_changing_sweep(elsewhere: bool) {
    let w = a_newer_life(MergePolicy::Document);
    w.b.apply_batch(&w.before_the_drop).unwrap();
    w.b.insert(&w.b.get_collection("shop", "orders").unwrap(), doc! { "_id": 3 }).unwrap();
    let three = everything(&w.b)
        .into_iter()
        .rfind(|e| e.doc_id == Some(DocId::Int64(3)))
        .expect("premise: B's insert of 3");
    let (c, _dc) = engine();
    if elsewhere {
        pull(&c, &w.b);
        c.apply_batch(std::slice::from_ref(&w.drop_entry)).unwrap();
        assert!(!has(&c, 1) && has(&c, 3), "premise: C swept, and holds 3");
    }
    w.b.apply_batch(std::slice::from_ref(&w.drop_entry)).unwrap();
    assert!(!has(&w.b, 1), "premise: the sweep removed document 1");
    let mut replay =
        w.b.watch(
            WatchScope::Collection(orders_id()),
            WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() },
        )
        .unwrap();
    let events = drain(&mut replay, &w.b).await;
    let token = events
        .iter()
        .find_map(|event| match event {
            ChangeEvent::Change { entry, token, .. } if entry.stamp == three.stamp => {
                Some(token.clone())
            }
            _ => None,
        })
        .expect("premise: the replay handed 3, which arrived before the sweep");
    assert!(
        delivered_stamps(&events).iter().all(|s| *s > w.dropped),
        "premise: the replay delivered nothing at or below the floor"
    );
    drop(replay);
    let on = if elsewhere { &c } else { &w.b };

    let resumed = on.watch(
        WatchScope::Collection(orders_id()),
        WatchOptions { resume_after: Some(token), start_at: None, ..Default::default() },
    );

    let mut resumed = resumed.expect("CLAIM: the replay's token is accepted");
    on.insert(&on.get_collection("shop", "orders").unwrap(), doc! { "_id": 4 }).unwrap();
    let events = drain(&mut resumed, on).await;
    assert!(told(&events).contains(&Some(DocId::Int64(4))), "CLAIM: and it goes on: {events:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replay_after_a_changing_sweep_resumes() {
    a_replay_after_a_changing_sweep(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replay_after_a_changing_sweep_resumes_on_a_member_that_swept_first() {
    a_replay_after_a_changing_sweep(true).await;
}

/// Two members of the newer life, `a2` and `b` (= `w.b`), both holding life 1's document 1. `scope`'s stream is opened
/// on `a2` and hands out `a2`'s insert of 3; then `b` sweeps; then a collection stream is resumed on `a2` (which has
/// not swept) with that token, and hands out `a2`'s insert of 4. Answers the second token, and `b`.
async fn a_chain_across_a_sweep_on_another_member(
    scope: WatchScope,
) -> (NewerLife, ResumeToken, (Engine, tempfile::TempDir)) {
    let w = a_newer_life(MergePolicy::Document);
    w.b.apply_batch(&w.before_the_drop).unwrap();
    let (a2, _d2) = engine();
    pull(&a2, &w.b);
    assert!(has(&a2, 1), "premise: A2 holds document 1");
    let mut first = a2.watch(scope, WatchOptions::default()).unwrap();
    later();
    a2.insert(&a2.get_collection("shop", "orders").unwrap(), doc! { "_id": 3 }).unwrap();
    let token = last_token(&drain(&mut first, &a2).await);
    assert!(token.to_stamp() > w.dropped, "premise: the token is above the drop");
    drop(first);
    later();
    w.b.apply_batch(std::slice::from_ref(&w.drop_entry)).unwrap();
    assert!(!has(&w.b, 1), "premise: B swept");
    later();
    let mut resumed = open(&a2, Some(token)).expect("premise: A2 has not swept, and accepts");
    a2.insert(&a2.get_collection("shop", "orders").unwrap(), doc! { "_id": 4 }).unwrap();
    let events = drain(&mut resumed, &a2).await;
    assert_eq!(told(&events), [Some(DocId::Int64(4))], "premise: the resumed stream handed 4");
    let second = last_token(&events);
    pull(&w.b, &a2);
    (w, second, (a2, _d2))
}

/// ST-23, the chain, not the stream: the chain was opened on A2 before B's sweep, so its later token is refused on B.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_chain_opened_before_another_members_sweep_is_refused_there() {
    let (w, second, _a2) =
        a_chain_across_a_sweep_on_another_member(WatchScope::Collection(orders_id())).await;

    let resumed = open(&w.b, Some(second));

    assert!(
        refused(&resumed),
        "CLAIM: the chain's token is refused on B: {:?}",
        resumed.as_ref().err()
    );
}

/// ST-34, a token with no `opened` (a database stream's), stamped before B's sweep, opens a collection stream on A2;
/// the chain's token carries the database token's own stamp, and B refuses it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_chain_begun_from_a_database_token_before_a_sweep_is_refused_there() {
    let (w, second, _a2) =
        a_chain_across_a_sweep_on_another_member(WatchScope::Database("shop".into())).await;

    let resumed = open(&w.b, Some(second));

    assert!(
        refused(&resumed),
        "CLAIM: the chain's token is refused on B: {:?}",
        resumed.as_ref().err()
    );
}

/// ST-34's first claim: a database token stamped before the sweep, used on a collection stream of the member that
/// swept, is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_database_token_from_before_a_sweep_is_refused_on_a_collection_stream() {
    let w = a_newer_life(MergePolicy::Document);
    w.b.apply_batch(&w.before_the_drop).unwrap();
    let mut db = w.b.watch(WatchScope::Database("shop".into()), WatchOptions::default()).unwrap();
    w.b.insert(&w.b.get_collection("shop", "orders").unwrap(), doc! { "_id": 3 }).unwrap();
    let token = last_token(&drain(&mut db, &w.b).await);
    assert!(token.to_stamp() > w.dropped, "premise: the token is above the drop");
    drop(db);
    later();
    w.b.apply_batch(std::slice::from_ref(&w.drop_entry)).unwrap();
    assert!(!has(&w.b, 1), "premise: the sweep removed document 1");

    let resumed = open(&w.b, Some(token));

    assert!(
        refused(&resumed),
        "CLAIM: the database token is refused: {:?}",
        resumed.as_ref().err()
    );
}

// -- A lagged wake, and a sweep that commits during the open (ST-16, ST-19) -------------------------------------------

/// ST-16: the stream's wake lags past the sweep's (more writes of another collection than the channel holds, unread);
/// the stream still ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_whose_wake_lagged_still_ends() {
    let w = a_newer_life(MergePolicy::Document);
    w.b.apply_batch(&w.before_the_drop).unwrap();
    let mut stream = open(&w.b, None).expect("premise: the tail opens");
    assert!(drain(&mut stream, &w.b).await.is_empty(), "premise: the stream is idle");
    let other = w.b.create_collection("shop", "other").unwrap();
    for n in 0..1_100i64 {
        w.b.insert(&other, doc! { "_id": n }).unwrap();
    }

    w.b.apply_batch(std::slice::from_ref(&w.drop_entry)).unwrap();

    assert!(!has(&w.b, 1), "premise: the sweep removed document 1");
    let events = drain(&mut stream, &w.b).await;
    assert_eq!(
        ended_by(&events),
        Some("CollectionDropped"),
        "CLAIM: the stream ends though its wake lagged: {events:?}"
    );
}

/// ST-19: a changing chunk commits after the open's check and before `watch` returns (the seam at the open's end). The
/// stream ends before it emits anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sweep_during_the_open_ends_the_stream_before_it_emits() {
    let w = a_newer_life(MergePolicy::Document);
    w.b.apply_batch(&w.before_the_drop).unwrap();
    let b = std::sync::Arc::new(w.b);
    let (sweeper, drop_entry) = (std::sync::Arc::clone(&b), w.drop_entry.clone());

    let (opened, ()) = crate::sync::race_hooks::race(
        crate::sync::race_hooks::Race::OpenEnd,
        move || {
            sweeper.apply_batch(std::slice::from_ref(&drop_entry)).unwrap();
        },
        || open(&b, None),
    );

    let mut stream = opened.expect("premise: the open returns");
    assert!(!has(&b, 1), "premise: the sweep at the seam removed document 1");
    b.insert(&b.get_collection("shop", "orders").unwrap(), doc! { "_id": 4 }).unwrap();
    let events = drain(&mut stream, &b).await;
    assert!(
        matches!(events.first(), Some(ChangeEvent::Invalidate { reason }) if reason.as_str() == "CollectionDropped"),
        "CLAIM: the first thing the stream gives is the end: {events:?}"
    );
}

// -- Between the sweep's chunks (ST-13, ST-24) ------------------------------------------------------------------------

/// `e`'s clock put 30 s ahead of the wall (inside the clock bound), so that every time it mints from here, until the
/// wall catches up, has that one wall time and differs from the last only in its logical count. Two marks with nothing
/// between them then differ only if each is minted: a time read from the wall, or the clock's last wall time, gives both
/// the same.
fn the_clock_ahead_of_the_wall(e: &Engine) {
    let ahead = Hlc::new(crate::physical_now_ms() + 30_000, 0);
    e.advance_clock_past(&Stamp::new(ahead, e.node_id(), e.origin().epoch));
    assert!(
        e.clock_last().wall_ms > crate::physical_now_ms(),
        "premise: the clock is ahead of the wall"
    );
}

/// Life 1 with `n` documents (ids 1000 and up) on `b`'s newer life, and the drop's entry.
fn a_newer_life_with_many(n: i64) -> NewerLife {
    let (a, da) = engine();
    let (b, db) = engine();
    let first = a.create_collection("shop", "orders").unwrap();
    for id in 0..n {
        a.insert(&first, doc! { "_id": 1_000 + id }).unwrap();
    }
    let before_the_drop = everything(&a);
    later();
    assert!(a.drop_collection("shop", "orders").unwrap(), "premise: A drops life 1");
    a.finish_purges_now().unwrap();
    let dropped = a.collection_dropped_at(orders_id()).unwrap().expect("premise: the tombstone");
    let drop_entry = everything(&a)
        .into_iter()
        .find(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .expect("premise: the drop's entry");
    later();
    b.create_collection("shop", "orders").unwrap();
    b.apply_batch(&before_the_drop).unwrap();
    NewerLife { b, a, dropped, before_the_drop, drop_entry, _dirs: [da, db] }
}

/// Runs the drop's apply, and so the sweep, on a thread of its own. After each chunk commits, `at(chunk)` runs on THIS
/// thread (the sweep waits for it), with the sweep's writer released. Answers how many chunks committed.
fn sweep_with_a_seam_after_each_chunk(
    b: &std::sync::Arc<Engine>,
    drop_entry: &OplogEntry,
    mut at: impl FnMut(usize),
) -> usize {
    use std::sync::mpsc;
    let (chunk_tx, chunk_rx) = mpsc::channel::<Option<usize>>();
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let (sweeper, entry) = (std::sync::Arc::clone(b), drop_entry.clone());
    let thread = std::thread::spawn(move || {
        fn arm(n: usize, tx: mpsc::Sender<Option<usize>>, go: std::rc::Rc<mpsc::Receiver<()>>) {
            crate::late_drop::hooks::run_after_the_next_chunk(move || {
                tx.send(Some(n)).unwrap();
                go.recv().unwrap();
                arm(n + 1, tx, go);
            });
        }
        let done = chunk_tx.clone();
        arm(1, chunk_tx, std::rc::Rc::new(go_rx));
        sweeper.apply_batch(std::slice::from_ref(&entry)).unwrap();
        done.send(None).unwrap();
    });
    let mut chunks = 0;
    while let Some(n) = chunk_rx.recv().unwrap() {
        chunks = n;
        at(n);
        go_tx.send(()).unwrap();
    }
    thread.join().unwrap();
    chunks
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap()
}

/// ST-13: every changing chunk marks. Life 1 holds 2,500 documents (three chunks). A stream opened between the first
/// and second chunk, whose chain hands out a write made there, ends at the second; that chain's token is refused after
/// it. A stream opened after the last chunk's commit and before its wake goes on.
#[test]
fn every_changing_chunk_of_a_sweep_marks() {
    let rt = runtime();
    let w = a_newer_life_with_many(2_500);
    let b = std::sync::Arc::new(w.b);
    let mut between: Option<(ChangeStream, ResumeToken)> = None;
    let mut after_the_last: Option<ChangeStream> = None;

    let chunks = sweep_with_a_seam_after_each_chunk(&b, &w.drop_entry, |n| {
        if n == 1 {
            let mut stream = open(&b, None).expect("premise: the tail opens between chunks");
            b.insert(&b.get_collection("shop", "orders").unwrap(), doc! { "_id": 9 }).unwrap();
            let events = rt.block_on(drain(&mut stream, &b));
            assert_eq!(told(&events), [Some(DocId::Int64(9))], "premise: it handed the write");
            between = Some((stream, last_token(&events)));
        }
        if n == 3 {
            after_the_last = Some(open(&b, None).expect("premise: the tail opens after the last"));
        }
    });

    assert_eq!(chunks, 3, "premise: three chunks, the third the last");
    assert_eq!(
        b.get_collection("shop", "orders").unwrap().incarnation_floor,
        Some(w.dropped.hlc),
        "premise: the sweep ran to its end"
    );
    let (mut stream, token) = between.expect("premise: the seam ran");
    let events = rt.block_on(drain(&mut stream, &b));
    assert_eq!(
        ended_by(&events),
        Some("CollectionDropped"),
        "CLAIM: the stream opened between the first and second chunk ends: {events:?}"
    );
    drop(stream);
    let resumed = open(&b, Some(token));
    assert!(
        refused(&resumed),
        "CLAIM: that chain's token is refused: {:?}",
        resumed.as_ref().err()
    );
    let mut last = after_the_last.expect("premise: the seam at the last chunk ran");
    b.insert(&b.get_collection("shop", "orders").unwrap(), doc! { "_id": 8 }).unwrap();
    let events = rt.block_on(drain(&mut last, &b));
    assert_eq!(
        ended_by(&events),
        None,
        "CLAIM: the stream opened after the last chunk goes on: {events:?}"
    );
    assert_eq!(told(&events), [Some(DocId::Int64(8))], "CLAIM: and is handed the later write");
}

/// ST-24's stream half: two changing chunks with nothing arriving between them; a stream opened between ends at the
/// second.
#[test]
fn a_stream_opened_between_two_chunks_with_nothing_between_ends_at_the_second() {
    let rt = runtime();
    let w = a_newer_life_with_many(1_500);
    the_clock_ahead_of_the_wall(&w.b);
    let b = std::sync::Arc::new(w.b);
    let mut between: Option<ChangeStream> = None;

    let chunks = sweep_with_a_seam_after_each_chunk(&b, &w.drop_entry, |n| {
        if n == 1 {
            between = Some(open(&b, None).expect("premise: the tail opens between chunks"));
        }
    });

    assert_eq!(chunks, 2, "premise: two chunks");
    let mut stream = between.expect("premise: the seam ran");
    let events = rt.block_on(drain(&mut stream, &b));
    assert_eq!(
        ended_by(&events),
        Some("CollectionDropped"),
        "CLAIM: the stream opened between the two chunks ends: {events:?}"
    );
}

// -- A backlog (ST-15) ----------------------------------------------------------------------------------------------

/// ST-15: a stream holds unread batches when the sweep commits, and an entry is appended after it: the invalidate comes
/// before that entry. A `document` collection.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_with_a_backlog_ends_before_an_entry_appended_after_the_sweep() {
    let w = a_newer_life(MergePolicy::Document);
    w.b.apply_batch(&w.before_the_drop).unwrap();
    let mut stream = open(&w.b, None).expect("premise: the tail opens");
    let other = w.b.get_collection("shop", "orders").unwrap();
    for n in 0..2_500i64 {
        w.b.insert(&other, doc! { "_id": 10_000 + n }).unwrap();
    }
    let first = tokio::time::timeout(std::time::Duration::from_secs(5), stream.next(&w.b))
        .await
        .expect("premise: the stream hands the first of the backlog")
        .expect("premise: the stream goes on");
    assert!(matches!(first, ChangeEvent::Change { .. }), "premise: a backlog to read");

    w.b.apply_batch(std::slice::from_ref(&w.drop_entry)).unwrap();
    w.b.insert(&other, doc! { "_id": 5 }).unwrap();

    assert!(!has(&w.b, 1), "premise: the sweep removed document 1");
    let mut events = Vec::new();
    while let Ok(Some(event)) =
        tokio::time::timeout(std::time::Duration::from_millis(700), stream.next(&w.b)).await
    {
        let ends = matches!(event, ChangeEvent::Invalidate { .. });
        events.push(event);
        if ends {
            break;
        }
    }
    let five = events.iter().position(|event| {
        matches!(event, ChangeEvent::Change { entry, .. } if entry.doc_id == Some(DocId::Int64(5)))
    });
    let end = events.iter().position(|event| matches!(event, ChangeEvent::Invalidate { .. }));
    assert!(
        end.is_some() && five.is_none_or(|five| Some(five) > end),
        "CLAIM: the stream ends before the entry appended after the sweep: end at {end:?}, 5 at {five:?}"
    );
}

// -- A held entry delivered again (ST-40, ST-28's second leg) ------------------------------------------------------

/// M holds document 1 of a `field` collection, an edit of it made after C's drop by A (which had not heard it), and C's
/// drop, whose sweep recorded what it owes and was stopped before it removed anything (the bound is in force by the
/// marker). `first` and `edit` are the document and the write that make the world.
struct Held {
    m: Engine,
    edit: OplogEntry,
    dropped: Stamp,
    _dirs: [tempfile::TempDir; 3],
}

fn a_bound_not_swept_to(first: bson::Document, edit: impl FnOnce(&Engine)) -> Held {
    a_bound_not_swept_to_by(
        |a| {
            let on_a = a.create_collection_with_policy("shop", "orders", MergePolicy::Field, None);
            a.insert(&on_a.unwrap(), first).unwrap();
            None
        },
        |a, _w| edit(a),
    )
}

/// The same world, where `before` makes the documents on `a` (and may hand back a member `w` that took them before
/// their last change), and `edit` makes the edit after the drop on `a`, or on `w` where there is one.
fn a_bound_not_swept_to_by(
    before: impl FnOnce(&Engine) -> Option<(Engine, tempfile::TempDir)>,
    edit: impl FnOnce(&Engine, Option<&Engine>),
) -> Held {
    let (a, da) = engine();
    let (c, dc) = engine();
    let (m, dm) = engine();
    let w = before(&a);
    pull(&c, &a);
    pull(&m, &a);
    later();
    assert!(c.drop_collection("shop", "orders").unwrap(), "premise: C drops it");
    let drop = everything(&c)
        .into_iter()
        .rfind(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .expect("premise: C's drop");
    later();
    edit(&a, w.as_ref().map(|(w, _)| w));
    let writer = w.as_ref().map_or(&a, |(w, _)| w);
    let edit = everything(writer)
        .into_iter()
        .rfind(|e| e.doc_id == Some(DocId::Int64(1)) && e.stamp.hlc > drop.stamp.hlc)
        .expect("premise: the edit is stamped after the drop");
    m.apply_batch(std::slice::from_ref(&edit)).unwrap();
    crate::late_drop::hooks::run_after_the_next_marker_commit(|| {
        Err(crate::StorageError::Stopping(crate::StopReason::Shutdown))
    });
    let _ = m.apply_batch(std::slice::from_ref(&drop));
    let row = m.get_collection("shop", "orders").expect("premise: the later write keeps it");
    assert_eq!(
        (row.sweep_owed.map(|owed| owed.hlc), row.floor_in_force()),
        (Some(drop.stamp.hlc), Some(drop.stamp.hlc)),
        "premise: the bound is in force by the marker"
    );
    assert!(m.has_oplog_entry(&edit.stamp).unwrap(), "premise: M holds the edit's entry");
    Held { m, edit, dropped: drop.stamp, _dirs: [da, dc, dm] }
}

fn arrivals(e: &Engine) -> usize {
    e.read_arrival_from(0, 100_000).unwrap().len()
}

/// A tail stream on M that has handed out M's own insert of 3 (a token above the floor); then the held edit is
/// delivered again; then M writes 4. Answers the events after the delivery, the token, and the document before and
/// after.
async fn the_held_edit_again(
    h: &Held,
) -> (Vec<ChangeEvent>, ResumeToken, bson::Document, bson::Document) {
    let mut stream = open(&h.m, None).expect("premise: the tail opens");
    h.m.insert(&h.m.get_collection("shop", "orders").unwrap(), doc! { "_id": 3 }).unwrap();
    let first = drain(&mut stream, &h.m).await;
    assert_eq!(told(&first), [Some(DocId::Int64(3))], "premise: the stream handed 3");
    let token = last_token(&first);
    assert!(token.to_stamp() > h.dropped, "premise: the token is above the floor");
    let before = contents(&h.m).remove(&1).expect("premise: document 1 is live");
    let arrived = arrivals(&h.m);

    h.m.apply_batch(std::slice::from_ref(&h.edit)).unwrap();

    assert_eq!(arrivals(&h.m), arrived, "premise: the arrival index has not grown");
    let row = h.m.get_collection("shop", "orders").unwrap();
    assert!(row.sweep_owed.is_some(), "premise: the sweep is not resumed before the claim");
    let after = contents(&h.m).remove(&1).expect("premise: document 1 is live");
    h.m.insert(&h.m.get_collection("shop", "orders").unwrap(), doc! { "_id": 4 }).unwrap();
    let events = drain(&mut stream, &h.m).await;
    (events, token, before, after)
}

/// ST-40: the held edit, delivered again, thins document 1: its old field goes, and no stream was handed anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_entry_delivered_again_that_changes_a_read_ends_the_open_stream() {
    let h = a_bound_not_swept_to(doc! { "_id": 1, "text": "old" }, |a| {
        let on_a = a.get_collection("shop", "orders").unwrap();
        a.replace(&on_a, &DocId::Int64(1), doc! { "_id": 1, "text": "old", "note": "new" }, false)
            .unwrap();
    });

    let (events, token, before, after) = the_held_edit_again(&h).await;

    assert!(
        before.contains_key("text") && !after.contains_key("text"),
        "premise: document 1 lost the old field: {before:?} -> {after:?}"
    );
    assert!(
        matches!(events.first(), Some(ChangeEvent::Invalidate { reason }) if reason.as_str() == "StateApplied"),
        "CLAIM: the next thing the stream gives is the end, StateApplied: {events:?}"
    );
    let resumed = open(&h.m, Some(token));
    assert!(refused(&resumed), "CLAIM: its token is refused: {:?}", resumed.as_ref().err());
}

/// ST-28's second leg, a guard: the held edit's thinning removes only a HIDDEN cell. Document 1 holds `a.x` from before
/// the drop; W, which took document 1 before `a.x` was written and never saw it, writes `a` as a string after the drop.
/// The visible document does not change and the state does; no mark rises: the next thing the stream gives is the write
/// of 4.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_entry_whose_thinning_removes_a_hidden_cell_ends_nothing() {
    let h = a_bound_not_swept_to_by(
        |a| {
            let on_a = a
                .create_collection_with_policy("shop", "orders", MergePolicy::Field, None)
                .unwrap();
            a.insert(&on_a, doc! { "_id": 1, "t": 1 }).unwrap();
            let (w, dw) = engine();
            pull(&w, a);
            later();
            a.replace(&on_a, &DocId::Int64(1), doc! { "_id": 1, "t": 1, "a": { "x": 1 } }, false)
                .unwrap();
            Some((w, dw))
        },
        |_a, w| {
            let w = w.expect("premise: W");
            let on_w = w.get_collection("shop", "orders").unwrap();
            w.replace(&on_w, &DocId::Int64(1), doc! { "_id": 1, "t": 2, "a": "s" }, false).unwrap();
        },
    );
    let on_m = h.m.get_collection("shop", "orders").unwrap();
    let state_before =
        h.m.get_versioned(&on_m, &DocId::Int64(1)).unwrap().expect("premise: live").0;

    let (events, _token, before, after) = the_held_edit_again(&h).await;

    assert_eq!(before, after, "premise: the visible document is unchanged");
    let state_after = h.m.get_versioned(&on_m, &DocId::Int64(1)).unwrap().expect("premise: live").0;
    assert_ne!(state_before, state_after, "premise: the state moved");
    assert!(
        matches!(events.first(), Some(ChangeEvent::Change { entry, .. }) if entry.doc_id == Some(DocId::Int64(4))),
        "CLAIM: no mark rises: the next thing the stream gives is the write of 4: {events:?}"
    );
}

/// ST-28's first leg, a guard: a `field` page that moves only state marks nothing; a later write is the next thing the
/// stream gives. A changes document 3 and then changes it back, so its state of 3 moves and the document does not (a
/// replace with what is already there writes nothing).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_field_page_that_moves_only_state_ends_nothing() {
    let rewritten = std::cell::Cell::new(false);
    let mut w = a_page_under_a_stream(MergePolicy::Field, Route::Repair, |a| {
        let on_a = a.get_collection("shop", "orders").unwrap();
        let version = |a: &Engine| a.get_versioned(&on_a, &DocId::Int64(3)).unwrap().map(|v| v.0);
        let before = version(a);
        a.replace(&on_a, &DocId::Int64(3), doc! { "_id": 3, "x": 1 }, false).unwrap();
        a.replace(&on_a, &DocId::Int64(3), doc! { "_id": 3, "x": 0 }, false).unwrap();
        rewritten.set(version(a) != before);
    })
    .await;
    assert!(rewritten.get(), "premise: A's rewrite moved its state of document 3");
    assert!(w.changed.is_empty(), "premise: no visible document changed: {:?}", w.changed);
    let on_b = w.b.get_collection("shop", "orders").unwrap();
    let state = w.b.get_versioned(&on_b, &DocId::Int64(3)).unwrap().expect("premise: 3 is live").0;
    let on_a = w.a.get_collection("shop", "orders").unwrap();
    let theirs = w.a.get_versioned(&on_a, &DocId::Int64(3)).unwrap().expect("premise: 3 is live").0;
    assert_eq!(state, theirs, "premise: the page moved B's state of 3 to A's");

    w.b.insert(&on_b, doc! { "_id": 4 }).unwrap();
    let events = drain(&mut w.stream, &w.b).await;

    assert!(
        matches!(events.first(), Some(ChangeEvent::Change { entry, .. }) if entry.doc_id == Some(DocId::Int64(4))),
        "CLAIM: no mark rises: the next thing the stream gives is the write of 4: {events:?}"
    );
}

// -- The reasons, and an undecodable record (ST-30, ST-38) ---------------------------------------------------------

/// ST-30's both-between-two-reads leg: the SWEEP commits, then a PAGE, with no read between: the stream ends
/// `CollectionDropped` (the sweep's reason wins).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sweep_then_a_page_between_two_reads_ends_the_stream_collection_dropped() {
    let w = a_newer_life(MergePolicy::Field);
    w.b.apply_batch(&w.before_the_drop).unwrap();
    w.b.insert(&w.b.get_collection("shop", "orders").unwrap(), doc! { "_id": 3, "x": 0 }).unwrap();
    let (c, _dc) = engine();
    pull(&c, &w.b);
    later();
    c.replace(
        &c.get_collection("shop", "orders").unwrap(),
        &DocId::Int64(3),
        doc! { "_id": 3, "x": 1 },
        false,
    )
    .unwrap();
    let mut stream = open(&w.b, None).expect("premise: the tail opens");
    assert!(drain(&mut stream, &w.b).await.is_empty(), "premise: the stream is idle");

    w.b.apply_batch(std::slice::from_ref(&w.drop_entry)).unwrap();
    let before = contents(&w.b);
    transfer_under(&w.b, &c, SnapshotProgress::of_collection(orders_id()));

    assert!(!has(&w.b, 1), "premise: the sweep removed document 1");
    assert_eq!(changed(&before, &contents(&w.b)), [3], "premise: the page changed document 3");
    let events = drain(&mut stream, &w.b).await;
    assert_eq!(
        ended_by(&events),
        Some("CollectionDropped"),
        "CLAIM: the sweep's reason wins: {events:?}"
    );
}

/// ST-38: a sweep whose ONLY live removal is a record whose body does not decode (its header does, and it is stamped at
/// or below the drop): the open stream ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sweep_whose_only_removal_is_an_undecodable_record_ends_the_open_stream() {
    let w = a_newer_life(MergePolicy::Document);
    w.b.apply_batch(&w.before_the_drop).unwrap();
    let meta = w.b.get_collection("shop", "orders").unwrap();
    let stamp = w.b.document_stamp(&meta, &DocId::Int64(1)).unwrap().expect("premise: 1 is live");
    assert!(stamp <= w.dropped, "premise: stamped at or below the drop");
    {
        let txn = w.b.begin_write(crate::WriterHolder::Replication).unwrap();
        let mut docs = txn.open_table(crate::tables::DOCS).unwrap();
        let key = crate::docs::doc_key(&DocId::Int64(1)).unwrap();
        let record = crate::codec::encode_doc_record(&kimmy_core::DocRecord::live(
            stamp,
            b"not a bson document".to_vec(),
        ));
        assert!(crate::codec::doc_record_header(&record).is_ok(), "premise: its header decodes");
        crate::live_count::put_record(&txn, &mut docs, meta.id.0, &key, &record).unwrap();
        drop(docs);
        txn.commit().unwrap();
    }
    let mut stream = open(&w.b, None).expect("premise: the tail opens");
    assert!(drain(&mut stream, &w.b).await.is_empty(), "premise: the stream is idle");

    w.b.apply_batch(std::slice::from_ref(&w.drop_entry)).unwrap();

    assert_eq!(
        w.b.get_collection("shop", "orders").unwrap().incarnation_floor,
        Some(w.dropped.hlc),
        "premise: the sweep ran to its end"
    );
    let events = drain(&mut stream, &w.b).await;
    assert_eq!(
        ended_by(&events),
        Some("CollectionDropped"),
        "CLAIM: the open stream ends: {events:?}"
    );
}

/// ST-38 for a `field` collection: a sweep whose ONLY live removal is a record whose body does not decode (its header
/// does, and it is stamped at or below the drop): the open stream ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_field_sweep_whose_only_removal_is_an_undecodable_record_ends_the_open_stream() {
    let w = a_newer_life(MergePolicy::Field);
    w.b.apply_batch(&w.before_the_drop).unwrap();
    let meta = w.b.get_collection("shop", "orders").unwrap();
    let stamp = w.b.document_stamp(&meta, &DocId::Int64(1)).unwrap().expect("premise: 1 is live");
    assert!(stamp <= w.dropped, "premise: stamped at or below the drop");
    {
        let txn = w.b.begin_write(crate::WriterHolder::Replication).unwrap();
        let mut docs = txn.open_table(crate::tables::DOCS).unwrap();
        let key = crate::docs::doc_key(&DocId::Int64(1)).unwrap();
        let record = crate::codec::encode_doc_record(&kimmy_core::DocRecord::live(
            stamp,
            b"not a bson document".to_vec(),
        ));
        assert!(crate::codec::doc_record_header(&record).is_ok(), "premise: its header decodes");
        crate::live_count::put_record(&txn, &mut docs, meta.id.0, &key, &record).unwrap();
        drop(docs);
        txn.commit().unwrap();
    }
    let mut stream = open(&w.b, None).expect("premise: the tail opens");
    assert!(drain(&mut stream, &w.b).await.is_empty(), "premise: the stream is idle");

    w.b.apply_batch(std::slice::from_ref(&w.drop_entry)).unwrap();

    assert_eq!(
        w.b.get_collection("shop", "orders").unwrap().incarnation_floor,
        Some(w.dropped.hlc),
        "premise: the sweep ran to its end"
    );
    let events = drain(&mut stream, &w.b).await;
    assert_eq!(
        ended_by(&events),
        Some("CollectionDropped"),
        "CLAIM: the open stream ends: {events:?}"
    );
}

// -- A stop between chunks (ST-14) ------------------------------------------------------------------------------------

/// ST-14: a stop right after the sweep's first changing chunk (the engine's stop, asked from the seam after that
/// chunk); the member is opened again, with no reconcile run: a token from before the sweep, stamped above the drop (a
/// write of the standing life, handed out before the sweep), is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_token_from_before_a_sweep_stopped_after_one_chunk_is_refused_on_reopening() {
    let w = a_newer_life_with_many(1_500);
    let path = w._dirs[1].path().join("kimmy.redb");
    let mut stream = open(&w.b, None).expect("premise: the tail opens");
    w.b.insert(&w.b.get_collection("shop", "orders").unwrap(), doc! { "_id": 3 }).unwrap();
    let events = drain(&mut stream, &w.b).await;
    assert_eq!(told(&events), [Some(DocId::Int64(3))], "premise: the stream handed 3");
    let token = last_token(&events);
    assert!(token.to_stamp() > w.dropped, "premise: the token is above the drop");
    drop(stream);
    let NewerLife { b, drop_entry, _dirs, .. } = w;
    let b = std::sync::Arc::new(b);
    let stopper = std::sync::Arc::clone(&b);
    crate::late_drop::hooks::run_after_the_next_chunk(move || stopper.stop_walks());

    let stopped = b.apply_batch(std::slice::from_ref(&drop_entry));

    assert!(
        matches!(stopped, Err(crate::StorageError::Stopping(_))),
        "premise: the sweep stopped: {stopped:?}"
    );
    let Ok(b) = std::sync::Arc::try_unwrap(b) else { panic!("premise: no other holder of B") };
    drop(b);
    let b = Engine::open(&path).unwrap();
    let row = b.get_collection("shop", "orders").unwrap();
    assert_eq!(row.incarnation_floor, None, "premise: the sweep did not finish");
    let left = (1_000..2_500i64).filter(|id| has(&b, *id)).count();
    assert!(left > 0 && left < 1_500, "premise: one chunk landed: {left} of life 1's left");
    let resumed = open(&b, Some(token));
    assert!(
        refused(&resumed),
        "CLAIM: the token from before the sweep is refused: {:?}",
        resumed.as_ref().err()
    );
}

// -- A stream that lagged the burial notices (ST-35) -----------------------------------------------------------------

/// `m` holds `orders` of database `shop`; `y` holds `shop` with another collection only, and drops the database. Its
/// drop's entry is handed to `m` ALONE (no entry of `orders` comes with it). `keep`: `m` wrote `orders` after the
/// drop's stamp, so it keeps the life, re-dated (its documents of the ended life inserted and deleted before the drop,
/// so the keep's sweep changes no read). Else it buries `orders` and then makes it again. A collection stream on `m`,
/// busy (not read) meanwhile, misses `orders`' own notice: it is sent first, then more than a channel of other
/// collections'. At its next read the stream ends `CollectionDropped`.
async fn a_stream_that_lagged_the_notices(keep: bool) {
    let (m, _dm) = engine();
    let (y, _dy) = engine();
    let orders = m.create_collection("shop", "orders").unwrap();
    m.insert(&orders, doc! { "_id": 1 }).unwrap();
    if keep {
        assert!(
            m.delete(&orders, &DocId::Int64(1)).unwrap(),
            "premise: the ended life's document is deleted"
        );
    }
    y.create_collection("shop", "z").unwrap();
    later();
    assert!(y.drop_database("shop").unwrap(), "premise: Y drops the database");
    // The database's own drop, filed under the database's id: the burial of `z` that follows it is an entry of `z`.
    let drop = everything(&y)
        .into_iter()
        .find(|e| {
            e.kind == OpKind::DropCollection && e.collection == kimmy_core::database_drop_id("shop")
        })
        .expect("premise: the database drop's entry");
    assert_ne!(drop.collection, orders_id(), "premise: no entry of orders comes with it");
    later();
    if keep {
        m.insert(&orders, doc! { "_id": 2 }).unwrap();
    }
    let mut stream = open(&m, None).expect("premise: the tail opens");
    let ready = drain(&mut stream, &m).await;
    assert_eq!(ended_by(&ready), None, "premise: the stream stands");
    let created = m.get_collection("shop", "orders").unwrap().created;
    let position = m
        .read_arrival_from(0, 100_000)
        .unwrap()
        .last()
        .map(|e| m.arrival_of(&e.stamp).unwrap().expect("premise: a position"));
    let lagged = crate::watch::lag_seam::BURIED_LAGGED.with(std::cell::Cell::get);

    m.apply_batch(std::slice::from_ref(&drop)).unwrap();
    for n in 0..1_100u64 {
        m.send_buried_for_test(vec![crate::BuriedCollection {
            db: "other".into(),
            name: format!("c{n}"),
            ids: vec![CollectionId::derive("other", &format!("c{n}"))],
            cause: crate::BuryCause::Drop,
        }]);
    }
    if !keep {
        assert!(m.get_collection("shop", "orders").is_err(), "premise: orders was buried");
        // The burial's purge holds the name until it ends: run it to its end before the name is made again.
        m.finish_purges_now().unwrap();
        m.create_collection("shop", "orders")
            .expect("premise: the purge has ended, and the name is made again");
    }

    let row = m.get_collection("shop", "orders").expect("premise: orders stands again");
    assert_ne!(row.created, created, "premise: the standing row's `created` moved");
    let after: Vec<OplogEntry> =
        m.read_arrival_from(position.map_or(0, |at| at + 1), 100_000).unwrap();
    assert!(
        !after.iter().any(|e| e.kind == OpKind::DropCollection && e.collection == orders_id()),
        "premise: no drop entry of orders arrived after the stream's position"
    );
    let events = drain(&mut stream, &m).await;
    assert!(
        crate::watch::lag_seam::BURIED_LAGGED.with(std::cell::Cell::get) > lagged,
        "premise: the arm that ran was the lagged one"
    );
    assert_eq!(
        ended_by(&events),
        Some("CollectionDropped"),
        "CLAIM: at its next idle read the stream ends: {events:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_that_lagged_a_re_dating_ends() {
    a_stream_that_lagged_the_notices(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_that_lagged_a_burial_and_a_making_again_ends() {
    a_stream_that_lagged_the_notices(false).await;
}

// -- A page's removals under one stamp (ST-45) -----------------------------------------------------------------------

/// ST-45: B takes page 1 of A's scoped snapshot; A then takes M's drop, keeping its collection by a later write and
/// sweeping the older documents; B takes page 2, which carries two swept tombstones under the drop's ONE stamp over two
/// documents live on B, and no drop. The log takes one entry for that stamp, so the second removal changed a read with
/// no arrival: the open stream ends `StateApplied`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pages_second_removal_under_one_stamp_ends_the_open_stream() {
    let last = crate::SNAPSHOT_PAGE as i64 + 2;
    let (x, y) = (last - 1, last);
    let (m, _dm) = engine();
    let (a, _da) = engine();
    let (b, _db) = engine();
    let on_m = m.create_collection("shop", "orders").unwrap();
    for n in 1..=last {
        m.insert(&on_m, doc! { "_id": n }).unwrap();
    }
    pull(&a, &m);
    pull(&b, &m);
    later();
    assert!(m.drop_collection("shop", "orders").unwrap(), "premise: M drops");
    let drop = everything(&m)
        .into_iter()
        .filter(|e| e.kind == OpKind::DropCollection)
        .map(|e| e.stamp)
        .max()
        .expect("premise: M logs the drop");
    later();
    a.insert(&a.get_collection("shop", "orders").unwrap(), doc! { "_id": 9_000i64 }).unwrap();
    let later_write = everything(&a)
        .into_iter()
        .rfind(|e| e.doc_id == Some(DocId::Int64(9_000)))
        .expect("premise: A's later write");
    let first = a.snapshot_page(None, Some(orders_id())).unwrap();
    assert!(first.next.is_some(), "premise: the collection takes two pages");
    let mut progress = SnapshotProgress::of_collection(orders_id());
    b.apply_snapshot_page(a.node_id(), &mut progress, &first).expect("premise: B takes page 1");
    pull(&a, &m);
    let second = a.snapshot_page(first.next.clone(), Some(orders_id())).unwrap();
    assert!(
        second.next.is_none() && second.dropped.is_none() && second.dropped_collections.is_empty(),
        "premise: page 2 is the last, and carries no drop"
    );
    let swept: Vec<Stamp> = second.deleted_documents.iter().map(|t| t.stamp).collect();
    assert_eq!(swept, vec![drop, drop], "premise: two tombstones, each at the drop's own stamp");
    assert!(has(&b, x) && has(&b, y), "premise: B holds both documents live");
    let mut stream = open(&b, None).expect("premise: the tail opens");
    assert!(drain(&mut stream, &b).await.is_empty(), "premise: the stream is idle");

    b.apply_snapshot_page(a.node_id(), &mut progress, &second).expect("premise: B takes page 2");

    assert!(!has(&b, x) && !has(&b, y), "premise: page 2 removed both");
    let at_the_drop: Vec<OplogEntry> =
        everything(&b).into_iter().filter(|e| e.stamp == drop).collect();
    assert_eq!(
        at_the_drop.len(),
        1,
        "premise: one entry in the log for the stamp: {at_the_drop:?}"
    );
    assert!(
        b.arrival_of(&later_write.stamp).unwrap().is_some(),
        "premise: page 2's later write takes an arrival of its own"
    );
    let events = drain(&mut stream, &b).await;
    assert_eq!(
        ended_by(&events),
        Some("StateApplied"),
        "CLAIM: the open stream ends: the second removal changed a read and took no arrival: {events:?}"
    );
}

// -- The writers of the documents table, each with how a stream is told (ST-29) -------------------------------------

/// How a stream is told of a writer's change.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Told {
    /// A local write: its entry, which takes a new arrival.
    Entry,
    /// A replicated apply: its entry where the append answered with a new arrival; else the mark (`applied`).
    EntryOrMark,
    /// The sweep's chunk: the mark (`swept`).
    Mark,
    /// Nothing a read returns changes.
    NoRead,
    /// The collection is gone: the burial's notice.
    Burial,
    /// The member is stopped while it runs (a rewind); not traced against tokens (plan 1.3).
    Stopped,
    /// A test seam only (`test-hooks`, which only `[dev-dependencies]` turn on), never a product route: nothing is told.
    TestSeam,
}

/// Every product function that writes the documents table through `live_count`, as `file::function`, and how it is
/// told. Plan 1.3's table, read again at 2a03bcc1 (SW pair C added the two shadow writers in late_drop.rs, which go
/// with the sweep's mark).
const WRITERS: &[(&str, Told)] = &[
    ("docs.rs::write_insert", Told::Entry),
    ("engine.rs::store_wave", Told::Entry),
    ("vectors.rs::put_vectors_of_a_client_many", Told::Entry),
    ("docs.rs::replace_in_txn", Told::Entry),
    ("docs.rs::delete_in_txn_as", Told::Entry),
    ("docs.rs::delete_undecodable", Told::Entry),
    ("modify.rs::write_chosen", Told::Entry),
    ("docs.rs::apply_remote_over", Told::EntryOrMark),
    ("docs.rs::join_field_over", Told::EntryOrMark),
    ("docs.rs::apply_new_document_over", Told::EntryOrMark),
    ("docs.rs::relay_loss_record", Told::NoRead),
    ("late_drop.rs::remove_stragglers", Told::Mark),
    ("late_drop.rs::remove_held_chunks_in_txn", Told::Mark),
    ("late_drop.rs::walk_the_shadows_sources", Told::Mark),
    ("snapshot.rs::record_bare_tombstone", Told::NoRead),
    ("gc.rs::remove_tombstones", Told::NoRead),
    ("engine.rs::purge_step", Told::Burial),
    ("purge_order.rs::remove", Told::Burial),
    ("rewind.rs::rewind_to_with", Told::Stopped),
    ("vector_rewind.rs::apply_vector_plan", Told::Stopped),
    // A row removed by the rules of one set of a document's vectors: no entry stands for it. The stream on a vector
    // collection is told of such a removal in the commit that makes it (a later step); until then none is.
    ("vector_set.rs::remove_vector_rows_in", Told::NoRead),
    ("engine.rs::put_raw_record_for_tests", Told::TestSeam),
    // The drop seams (`test-hooks` only, in `lib.rs::drop_seams`) WRITE NOTHING, so none is listed: an entry here
    // would be a writer that no longer writes, and fail the guard below. S-floor (at `docs.rs::floor_in`), S-sweep
    // (`late_drop.rs::sweep_until_with`), S-shadow (`late_drop.rs::finish_the_pass_over_the_shadow`) and S-db
    // (`engine.rs::drop_database`) only answer an error where a stop or a full disk would, or count: nothing is told.
];

/// The one function that writes the mark (plan 1.3, 1.4).
const THE_MARK: &str = "collection_mark::raise(";

/// A replicated apply's note that it owes the mark, which the write transaction's commit raises (engine.rs, by
/// [`THE_MARK`]), last before its inner commit (plan 1.3).
const THE_NOTE: &str = "note_state_applied(";

/// ST-29, the source guard: every product writer of the documents table is listed with how a stream is told, every
/// listed one still writes it, a file holding a sweep's writer calls the one function that writes the mark, and a file
/// holding a replicated apply notes the mark it owes, which the transaction's commit raises.
#[test]
fn every_writer_of_the_documents_table_says_how_a_stream_is_told() {
    let mut found: Vec<String> = Vec::new();
    let mut texts: std::collections::BTreeMap<String, String> = std::collections::BTreeMap::new();
    for path in crate::source_files::all() {
        let name = path.file_name().unwrap().to_string_lossy().to_string();
        if path.extension().is_none_or(|e| e != "rs") || name.ends_with("_tests.rs") {
            continue;
        }
        let whole = std::fs::read_to_string(&path).unwrap();
        let body = match whole.find("#[cfg(test)]\nmod tests") {
            Some(at) => whole[..at].to_string(),
            None => whole,
        };
        let mut function = None;
        for line in body.lines() {
            let trimmed = line.trim_start();
            let after_vis = trimmed
                .strip_prefix("pub(crate) ")
                .or_else(|| trimmed.strip_prefix("pub(super) "))
                .or_else(|| trimmed.strip_prefix("pub "))
                .unwrap_or(trimmed);
            let after_async = after_vis.strip_prefix("async ").unwrap_or(after_vis);
            if let Some(rest) = after_async.strip_prefix("fn ") {
                function = Some(rest.split(['(', '<']).next().unwrap_or("").to_string());
            }
            let writes = [
                "put_record(",
                "put_record_with_view(",
                "put_records_sorted(",
                "put_bare_tombstone(",
                "remove_record(",
                "remove_dropped(",
            ]
            .iter()
            .any(|call| line.contains(&format!("live_count::{call}")));
            if writes && !trimmed.starts_with("//") && !trimmed.starts_with("pub") {
                let key = format!("{name}::{}", function.clone().unwrap_or_default());
                if !found.contains(&key) {
                    found.push(key);
                }
            }
        }
        texts.insert(name, body);
    }
    let listed: Vec<&str> = WRITERS.iter().map(|(w, _)| *w).collect();
    let unlisted: Vec<&String> = found.iter().filter(|w| !listed.contains(&w.as_str())).collect();
    let gone: Vec<&&str> = listed.iter().filter(|w| !found.iter().any(|f| f == *w)).collect();
    assert!(
        unlisted.is_empty(),
        "CLAIM: every writer of the documents table is listed: {unlisted:?}"
    );
    assert!(gone.is_empty(), "CLAIM: every listed writer still writes it: {gone:?}");
    let calls = |file: &str, call: &str| texts.get(file).is_some_and(|text| text.contains(call));
    let unmarked: Vec<&str> = WRITERS
        .iter()
        .filter(|(w, told)| {
            let file = w.split("::").next().unwrap();
            match told {
                Told::Mark => !calls(file, THE_MARK),
                Told::EntryOrMark => !calls(file, THE_NOTE) || !calls("engine.rs", THE_MARK),
                _ => false,
            }
        })
        .map(|(w, _)| *w)
        .collect();
    assert!(
        unmarked.is_empty(),
        "CLAIM: each writer told by the mark is in a file that calls `{THE_MARK}`, or notes it by `{THE_NOTE}` \
         where engine.rs's commit calls it: {unmarked:?}"
    );
}

// -- White-box rows that go with the fix (ST-24's marks, ST-25, ST-36, ST-41) --------------------------------------

/// The row of `orders` as stored, read in a transaction of its own (never a cached copy).
fn stored_row(e: &Engine) -> crate::meta::CollectionMeta {
    let txn = e.db().begin_read().unwrap();
    let rows = txn.open_table(crate::tables::COLLECTIONS).unwrap();
    let raw = rows.get(("shop", "orders")).unwrap().expect("premise: the row");
    serde_json::from_slice(raw.value()).unwrap()
}

/// ST-24, white-box: two changing chunks of one sweep with nothing arriving between them raise two times, the second
/// above the first.
#[test]
fn two_changing_chunks_with_nothing_between_raise_two_marks() {
    let w = a_newer_life_with_many(1_500);
    the_clock_ahead_of_the_wall(&w.b);
    let b = std::sync::Arc::new(w.b);
    assert!(stored_row(&b).mark.is_empty(), "premise: no mark before the sweep");
    let mut first = None;
    let chunks = sweep_with_a_seam_after_each_chunk(&b, &w.drop_entry, |n| {
        if n == 1 {
            first = Some(stored_row(&b).mark);
        }
    });
    assert_eq!(chunks, 2, "premise: two chunks");
    let first = first.expect("premise: the seam ran").swept;
    let second = stored_row(&b).mark.swept;
    assert!(
        first.is_some() && second.is_some_and(|second| Some(second) > first),
        "CLAIM: the marks differ, the second above the first: {first:?}, {second:?}"
    );
}

/// ST-25: a marking commit is held between its mint and its commit; an open of the collection's stream on another
/// thread has not returned (it waits on the mark's lock, as its seam says); released, it returns, STAYS OPEN, is handed
/// a later write, and its token resumes.
#[test]
fn an_open_waits_for_a_marking_commit_and_then_stays_open() {
    use std::sync::mpsc;
    #[derive(Debug, PartialEq)]
    enum Heard {
        Waiting,
        Returned,
    }
    let rt = runtime();
    let w = a_newer_life(MergePolicy::Document);
    w.b.apply_batch(&w.before_the_drop).unwrap();
    assert!(has(&w.b, 1), "premise: B took in document 1");
    let b = std::sync::Arc::new(w.b);

    let (minted_tx, minted_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let (sweeper, entry) = (std::sync::Arc::clone(&b), w.drop_entry.clone());
    let marking = std::thread::spawn(move || {
        crate::collection_mark::seam::run_after_the_next_mint(move || {
            minted_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        sweeper.apply_batch(std::slice::from_ref(&entry)).unwrap();
    });
    minted_rx.recv().expect("premise: the sweep minted a mark");

    let (heard_tx, heard_rx) = mpsc::channel::<Heard>();
    let opener = std::sync::Arc::clone(&b);
    let opening = std::thread::spawn(move || {
        let waiting = heard_tx.clone();
        crate::collection_mark::seam::run_when_the_mark_is_busy(move || {
            waiting.send(Heard::Waiting).unwrap();
        });
        let opened = open(&opener, None);
        heard_tx.send(Heard::Returned).unwrap();
        opened
    });
    let first = heard_rx.recv().unwrap();
    assert_eq!(
        first,
        Heard::Waiting,
        "CLAIM: with the marking commit held, the open has not returned: it waits on the lock"
    );
    release_tx.send(()).unwrap();
    marking.join().unwrap();
    assert_eq!(heard_rx.recv().unwrap(), Heard::Returned, "premise: released, the open returns");
    let mut stream = opening.join().unwrap().expect("premise: the open succeeds");
    assert!(!has(&b, 1), "premise: the sweep removed document 1");

    b.insert(&b.get_collection("shop", "orders").unwrap(), doc! { "_id": 3 }).unwrap();
    let events = rt.block_on(drain(&mut stream, &b));
    assert_eq!(ended_by(&events), None, "CLAIM: the open that waited stays open: {events:?}");
    assert_eq!(told(&events), [Some(DocId::Int64(3))], "CLAIM: and is handed the later write");
    drop(stream);
    let resumed = open(&b, Some(last_token(&events)));
    assert!(resumed.is_ok(), "CLAIM: its token resumes: {:?}", resumed.as_ref().err());
}

/// ST-36: a restart where ONLY the mark is ahead of the clock (planted a minute ahead, inside the clock bound): a new
/// chain's `opened` is above it, and its token resumes.
#[test]
fn a_new_chain_after_a_restart_opens_above_a_mark_ahead_of_the_clock() {
    let rt = runtime();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    let ahead = Hlc::new(crate::physical_now_ms() + 60_000, 0);
    {
        let e = Engine::open(&path).unwrap();
        let coll = e.create_collection("shop", "orders").unwrap();
        e.insert(&coll, doc! { "_id": 1 }).unwrap();
        let txn = e.begin_write(crate::WriterHolder::Ddl).unwrap();
        {
            let mut rows = txn.open_table(crate::tables::COLLECTIONS).unwrap();
            let mut row: serde_json::Value = serde_json::from_slice(
                rows.get(("shop", "orders")).unwrap().expect("premise: the row").value(),
            )
            .unwrap();
            let planted = crate::meta::CollectionMark { swept: Some(ahead), ..Default::default() };
            row["mark"] = serde_json::to_value(planted).unwrap();
            rows.insert(("shop", "orders"), serde_json::to_vec(&row).unwrap().as_slice()).unwrap();
        }
        txn.commit().unwrap();
    }
    let e = Engine::open(&path).unwrap();
    assert_eq!(stored_row(&e).mark.swept, Some(ahead), "premise: the planted mark stands");
    assert!(
        everything(&e).iter().all(|entry| entry.stamp.hlc < ahead),
        "premise: no entry is at or above the mark"
    );
    assert!(crate::physical_now_ms() < ahead.wall_ms, "premise: the wall clock is below the mark");

    let mut stream = open(&e, None).expect("premise: the tail opens");
    e.insert(&e.get_collection("shop", "orders").unwrap(), doc! { "_id": 2 }).unwrap();
    let events = rt.block_on(drain(&mut stream, &e));
    assert_eq!(told(&events), [Some(DocId::Int64(2))], "premise: the stream handed 2");
    let token = last_token(&events);
    let opened = token.issued.as_ref().and_then(|issued| issued.opened);
    assert!(
        opened.is_some_and(|opened| opened > ahead),
        "CLAIM: the new chain's `opened` is above the mark: {opened:?} against {ahead:?}"
    );
    drop(stream);
    let resumed = open(&e, Some(token));
    assert!(resumed.is_ok(), "CLAIM: its token resumes: {:?}", resumed.as_ref().err());
}

/// ST-41: the mark does not travel. A member holding both of the mark's times serves a page of the collection: the
/// page's state carries neither, and a receiver of it holds none; the collection's digest row and its definition
/// digest are the same with the marks and without them.
#[test]
fn the_mark_does_not_travel() {
    let (a, _da) = engine();
    let (r, _dr) = engine();
    let coll = a.create_collection("shop", "orders").unwrap();
    a.insert(&coll, doc! { "_id": 1 }).unwrap();
    let bare = stored_row(&a);
    let digest_bare = a.digest_row(orders_id()).unwrap();
    {
        let txn = a.begin_write(crate::WriterHolder::Ddl).unwrap();
        let held = a.lock_the_mark();
        let named = [("shop".to_string(), "orders".to_string())];
        for raise in [crate::collection_mark::Raise::Swept, crate::collection_mark::Raise::Applied]
        {
            crate::collection_mark::raise(&a, &txn, &held, &named, raise).unwrap();
        }
        txn.commit().unwrap();
    }
    let marked = stored_row(&a);
    assert!(
        marked.mark.swept.is_some() && marked.mark.applied.is_some(),
        "premise: both times are set on the sender: {:?}",
        marked.mark
    );
    let mut unmarked = marked.clone();
    unmarked.mark = Default::default();
    assert_eq!(unmarked, bare, "premise: the marks are all that changed");

    let page = a.snapshot_page(None, Some(orders_id())).unwrap();
    let state = page
        .collections
        .iter()
        .find(|state| state.name == "orders")
        .expect("premise: the page carries the state");
    let carried = serde_json::to_value(state).unwrap();
    assert!(
        carried.get("mark").is_none()
            && carried.get("swept").is_none()
            && carried.get("applied").is_none(),
        "CLAIM: the page's state carries neither time: {carried}"
    );
    transfer_under(&r, &a, SnapshotProgress::of_collection(orders_id()));
    assert!(has(&r, 1), "premise: the receiver took the page");
    assert!(
        stored_row(&r).mark.is_empty(),
        "CLAIM: the receiver holds no mark: {:?}",
        stored_row(&r).mark
    );
    assert_eq!(
        (crate::definition_digest::definition_digest(&marked), a.digest_row(orders_id()).unwrap(),),
        (crate::definition_digest::definition_digest(&bare), digest_bare),
        "CLAIM: the definition digest and the collection's digest are equal with the marks and without them"
    );
}

/// The mark is never lowered by a write of the row (plan 1.2): a writer that read the row before a raise, and writes
/// its copy back, keeps the later of each time. The copy holds an earlier `swept` and no `applied`; the row holds a
/// later `swept` and an `applied`.
#[test]
fn a_write_of_a_stale_copy_of_the_row_lowers_no_mark_time() {
    let (e, _d) = engine();
    e.create_collection("shop", "orders").unwrap();
    let named = [("shop".to_string(), "orders".to_string())];
    let raise = |times: &[crate::collection_mark::Raise]| {
        let txn = e.begin_write(crate::WriterHolder::Ddl).unwrap();
        let held = e.lock_the_mark();
        for raise in times {
            crate::collection_mark::raise(&e, &txn, &held, &named, *raise).unwrap();
        }
        txn.commit().unwrap();
    };
    raise(&[crate::collection_mark::Raise::Swept]);
    let stale = stored_row(&e);
    later();
    raise(&[crate::collection_mark::Raise::Swept, crate::collection_mark::Raise::Applied]);
    let standing = stored_row(&e).mark;
    assert!(
        stale.mark.swept.is_some()
            && standing.swept > stale.mark.swept
            && stale.mark.applied.is_none()
            && standing.applied.is_some(),
        "premise: the copy's `swept` is earlier, and it holds no `applied`: {:?} against {standing:?}",
        stale.mark
    );

    let txn = e.begin_write(crate::WriterHolder::Ddl).unwrap();
    Engine::put_collection_meta(&txn, &stale).unwrap();
    txn.commit().unwrap();

    assert_eq!(stored_row(&e).mark, standing, "CLAIM: no time of the mark is lowered");
}

/// Whether a thread of this process sleeps. One that is in a lock and still spins does not, and is not in its queue yet.
#[cfg(target_os = "linux")]
fn sleeps(thread: libc::pid_t) -> bool {
    let stat = std::fs::read_to_string(format!("/proc/self/task/{thread}/stat")).unwrap();
    // The state is the first thing after the name, which is in brackets and can have any in it.
    stat.rsplit_once(") ").is_some_and(|(_, after)| after.starts_with('S'))
}

/// A sweep's marking commit holds the mark's lock with the writer. A writer that queues meanwhile and raises a mark of its
/// own takes them in the same order, so neither waits for the other for good.
#[cfg(target_os = "linux")]
#[test]
fn a_marking_sweep_and_a_writer_that_marks_do_not_wait_for_each_other() {
    use std::sync::mpsc;
    use std::time::Duration;
    let w = a_newer_life(MergePolicy::Document);
    w.b.apply_batch(&w.before_the_drop).unwrap();
    assert!(has(&w.b, 1), "premise: B took in document 1");
    let b = std::sync::Arc::new(w.b);
    b.set_durability(crate::DurabilityClass::Coalesced, Duration::from_millis(20));

    let (minted_tx, minted_rx) = mpsc::channel::<()>();
    let (queues_tx, queues_rx) = mpsc::channel::<libc::pid_t>();
    let (done_tx, done_rx) = mpsc::channel::<&'static str>();
    let gate = std::sync::Arc::clone(&b);
    let (sweeper, entry, done) = (std::sync::Arc::clone(&b), w.drop_entry.clone(), done_tx.clone());
    std::thread::spawn(move || {
        crate::collection_mark::seam::run_after_the_next_mint(move || {
            minted_tx.send(()).unwrap();
            // Until the other writer is at the gate, so that it is the next to have it.
            let writer = queues_rx.recv_timeout(Duration::from_secs(10)).expect("a writer");
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            while gate.writer_gate_waiters() == 0 || !sleeps(writer) {
                assert!(std::time::Instant::now() < deadline, "premise: the writer queued");
                std::thread::sleep(Duration::from_millis(1));
            }
        });
        sweeper.apply_batch(std::slice::from_ref(&entry)).unwrap();
        done.send("the sweep").unwrap();
    });
    minted_rx.recv().expect("premise: the sweep minted a mark");
    let writer = std::sync::Arc::clone(&b);
    std::thread::spawn(move || {
        // SAFETY: it takes nothing and cannot fail.
        queues_tx.send(unsafe { libc::gettid() }).unwrap();
        let txn = writer.begin_write(crate::WriterHolder::Write).unwrap();
        txn.note_state_applied("shop", "orders");
        txn.commit().unwrap();
        done_tx.send("the writer").unwrap();
    });
    for _ in 0..2 {
        done_rx
            .recv_timeout(Duration::from_secs(20))
            .expect("CLAIM: the sweep and the writer both end");
    }
    assert!(!has(&b, 1), "premise: the sweep removed document 1");
}
