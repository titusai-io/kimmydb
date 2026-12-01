//! Unit ST, pair 3 (R3; ST plan, draft 13c, section 2 and 4.2): a collection stream's token remembers the lowest stamp
//! its chain delivered (`lowest`, creations apart, and under `field` the oldest counted cell of what each event showed),
//! and a resume whose `lowest` is at or below the member's floor in force is refused, on any member; a resumed stream's
//! `lowest` seeds the drop test, so a drop that arrives later by its entry still ends it.
//!
//! Claims are written as what should hold; a failure at a "premise:" line says nothing about the product.

use bson::doc;
use kimmy_core::{
    CollectionId, DocId, Epoch, Hlc, MergePolicy, NodeId, OpKind, OplogEntry, Origin, ResumeToken,
    Stamp, VersionVector,
};

use crate::watch::{ChangeEvent, ChangeStream, WatchOptions, WatchScope};
use crate::{Engine, WalkScope};

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

fn everything(from: &Engine) -> Vec<OplogEntry> {
    from.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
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

/// A stream of `orders`: at the tail, from the start, or resumed after `token`.
fn open(e: &Engine, token: Option<ResumeToken>) -> crate::Result<ChangeStream> {
    e.watch(
        WatchScope::Collection(orders_id()),
        WatchOptions { resume_after: token, ..Default::default() },
    )
}

fn from_start(e: &Engine, scope: WatchScope) -> ChangeStream {
    e.watch(scope, WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() })
        .expect("premise: the stream opens from the start")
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

/// The stamps of the entries `events` handed, of kind `kind`.
fn handed(events: &[ChangeEvent], kind: OpKind) -> Vec<Stamp> {
    events
        .iter()
        .filter_map(|event| match event {
            ChangeEvent::Change { entry, .. } if entry.kind == kind => Some(entry.stamp),
            _ => None,
        })
        .collect()
}

fn refused(outcome: &crate::Result<ChangeStream>) -> bool {
    matches!(outcome, Err(crate::StorageError::Core(kimmy_core::Error::ResumeTokenExpired)))
}

fn opened_of(token: &ResumeToken) -> Option<Hlc> {
    token.issued.as_ref().and_then(|issued| issued.opened)
}

/// X makes `orders` (`policy`) and writes R, an old record (`{_id: 1, f1: "old"}`), then drops the collection (D). A takes
/// the life's entries and has NOT heard D. B makes a newer life after D, takes the old entries and then D's: its sweep
/// removes R, sets the floor at D and marks the life. Answers A, B, D, R's entry and D's entry.
struct Swept {
    a: Engine,
    b: Engine,
    before_the_drop: Vec<OplogEntry>,
    dropped: Stamp,
    the_drop: OplogEntry,
    r: OplogEntry,
    _dirs: [tempfile::TempDir; 3],
}

fn swept_on_b_not_heard_on_a(policy: MergePolicy) -> Swept {
    swept_on_b_not_heard_on_a_after(policy, |_| {})
}

/// As [`swept_on_b_not_heard_on_a`], with `on_a` run on A after D's stamp and before B takes D.
fn swept_on_b_not_heard_on_a_after(policy: MergePolicy, on_a: impl FnOnce(&Engine)) -> Swept {
    let (x, dx) = engine();
    let (a, da) = engine();
    let (b, db) = engine();
    let life = x.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    x.insert(&life, doc! { "_id": 1i64, "f1": "old" }).unwrap();
    let before_the_drop = everything(&x);
    let r = before_the_drop
        .iter()
        .find(|e| e.kind == OpKind::Insert)
        .expect("premise: R's entry")
        .clone();
    a.apply_batch(&before_the_drop).unwrap();
    later();
    assert!(x.drop_collection("shop", "orders").unwrap(), "premise: X drops the life");
    x.finish_purges_now().unwrap();
    let dropped = x.collection_dropped_at(orders_id()).unwrap().expect("premise: the record");
    let the_drop = everything(&x)
        .into_iter()
        .find(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .expect("premise: the drop's entry");
    later();
    on_a(&a);
    later();
    b.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    b.apply_batch(&before_the_drop).unwrap();
    b.apply_batch(std::slice::from_ref(&the_drop)).unwrap();
    let row = orders(&b);
    assert_eq!(row.floor_in_force(), Some(dropped.hlc), "premise: B's floor is at D");
    assert!(row.mark.latest().is_some(), "premise: B's sweep removed R and marked the life");
    assert!(a.collection_dropped_at(orders_id()).unwrap().is_none(), "premise: A has not heard D");
    later();
    Swept { a, b, before_the_drop, dropped, the_drop, r, _dirs: [dx, da, db] }
}

/// The premises every refusal by R3 rests on: the token's chain was opened after B's mark (so R2 accepts it), and its
/// own stamp is above B's floor (so the floor by stamp accepts it).
fn only_r3_can_refuse(token: &ResumeToken, on: &Engine) {
    let row = orders(on);
    let (opened, mark, floor) =
        (opened_of(token), row.mark.latest(), row.floor_in_force().expect("premise: a floor"));
    assert!(
        opened.is_some_and(|opened| mark.is_none_or(|mark| opened > mark)),
        "premise: the chain was opened after the mark: {opened:?} against {mark:?}"
    );
    assert!(token.hlc > floor, "premise: the token's own stamp is above the floor");
}

// -- ST-10, ST-11: another member's token, by what its chain delivered -----------------------------------------------

/// A's stream from the start (opened after B's sweep) delivers R, then a later write W of A's; its token, resumed on B.
async fn a_chain_on_a_that_delivered(w: &Swept) -> ResumeToken {
    let mut stream = from_start(&w.a, WatchScope::Collection(orders_id()));
    let first = drain(&mut stream, &w.a).await;
    assert_eq!(handed(&first, OpKind::Insert), vec![w.r.stamp], "premise: A's stream delivered R");
    w.a.insert(&orders(&w.a), doc! { "_id": 2i64, "f": "later" }).unwrap();
    let events = drain(&mut stream, &w.a).await;
    assert_eq!(handed(&events, OpKind::Insert).len(), 1, "premise: and then A's later write");
    let token = last_token(&events);
    let later_write: Vec<OplogEntry> =
        everything(&w.a).into_iter().filter(|e| e.stamp == token.to_stamp()).collect();
    w.b.apply_batch(&later_write).unwrap();
    token
}

/// ST-10: a token of A's, issued after its chain delivered the old record R and then a later write, resumed on B, which
/// swept R: refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn another_members_token_whose_chain_delivered_a_swept_record_is_refused() {
    let w = swept_on_b_not_heard_on_a(MergePolicy::Document);
    let token = a_chain_on_a_that_delivered(&w).await;
    only_r3_can_refuse(&token, &w.b);

    let resumed = open(&w.b, Some(token));

    assert!(refused(&resumed), "CLAIM: the resume on B is refused: {:?}", resumed.as_ref().err());
}

/// ST-11, a guard: a token of A's whose chain was opened after B's sweep and delivered nothing at or below B's floor,
/// but did deliver a write of A's made after D and BEFORE B's sweep (above the floor, at or below the mark): accepted
/// on B, by both rules.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn another_members_token_whose_chain_delivered_nothing_at_or_below_the_floor_is_accepted() {
    let w = swept_on_b_not_heard_on_a_after(MergePolicy::Document, |a| {
        a.insert(&orders(a), doc! { "_id": 3i64, "f": "between D and the sweep" }).unwrap();
    });
    let between = everything(&w.a)
        .into_iter()
        .find(|e| e.doc_id == Some(DocId::Int64(3)))
        .expect("premise: A's write between D and B's sweep");
    let mark = orders(&w.b).mark.latest().expect("premise: B's mark");
    assert!(
        between.stamp.hlc > w.dropped.hlc && between.stamp.hlc <= mark,
        "premise: the write is above B's floor and at or below B's mark"
    );
    let mut stream =
        w.a.watch(
            WatchScope::Collection(orders_id()),
            WatchOptions { start_at: Some(between.stamp.hlc), ..Default::default() },
        )
        .expect("premise: A's stream opens at that write");
    let first = drain(&mut stream, &w.a).await;
    assert_eq!(
        handed(&first, OpKind::Insert),
        vec![between.stamp],
        "premise: the chain delivered it"
    );
    w.a.insert(&orders(&w.a), doc! { "_id": 2i64, "f": "later" }).unwrap();
    let events = drain(&mut stream, &w.a).await;
    assert!(
        first.iter().chain(&events).all(|e| match e {
            ChangeEvent::Change { entry, .. } => entry.stamp.hlc > w.dropped.hlc,
            ChangeEvent::Invalidate { .. } => false,
        }),
        "premise: the chain delivered nothing at or below the floor"
    );
    let token = last_token(&events);
    let delivered: Vec<OplogEntry> = everything(&w.a)
        .into_iter()
        .filter(|e| e.stamp == token.to_stamp() || e.stamp == between.stamp)
        .collect();
    w.b.apply_batch(&delivered).unwrap();
    only_r3_can_refuse(&token, &w.b);

    let resumed = open(&w.b, Some(token));

    assert!(resumed.is_ok(), "CLAIM: the resume on B is accepted: {:?}", resumed.as_ref().err());
}

// -- ST-37: `lowest` is carried across resumes, and starts from a token with none -------------------------------------

/// ST-37's first leg: A's chain delivers R; it is resumed ONCE on A and takes a later event; THAT token, resumed on B:
/// refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_chains_lowest_is_carried_across_a_resume() {
    let w = swept_on_b_not_heard_on_a(MergePolicy::Document);
    let mut stream = from_start(&w.a, WatchScope::Collection(orders_id()));
    let first = drain(&mut stream, &w.a).await;
    assert_eq!(handed(&first, OpKind::Insert), vec![w.r.stamp], "premise: A's stream delivered R");
    let once = last_token(&first);
    drop(stream);
    let mut again = open(&w.a, Some(once)).expect("premise: A resumes its own token");
    w.a.insert(&orders(&w.a), doc! { "_id": 2i64, "f": "later" }).unwrap();
    let events = drain(&mut again, &w.a).await;
    assert_eq!(
        handed(&events, OpKind::Insert).len(),
        1,
        "premise: the resumed stream delivered the later write alone"
    );
    let token = last_token(&events);
    let later_write: Vec<OplogEntry> =
        everything(&w.a).into_iter().filter(|e| e.stamp == token.to_stamp()).collect();
    w.b.apply_batch(&later_write).unwrap();
    only_r3_can_refuse(&token, &w.b);

    let resumed = open(&w.b, Some(token));

    assert!(refused(&resumed), "CLAIM: the resume on B is refused: {:?}", resumed.as_ref().err());
}

/// ST-37's [MINE 4] leg: B holds D's record and makes the collection over it, so its floor is there from its creation
/// and no mark has risen. A has not heard D. A database token of A's, stamped at R's stamp (at or below D), opens a
/// COLLECTION stream on A, which is sent a later write; that token, resumed on B: refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_chain_begun_from_a_database_token_takes_its_stamp_as_its_lowest() {
    let (x, _dx) = engine();
    let (a, _da) = engine();
    let (b, _db) = engine();
    let life = x.create_collection("shop", "orders").unwrap();
    x.insert(&life, doc! { "_id": 1i64, "f1": "old" }).unwrap();
    let before_the_drop = everything(&x);
    a.apply_batch(&before_the_drop).unwrap();
    later();
    assert!(x.drop_collection("shop", "orders").unwrap(), "premise: X drops the life");
    x.finish_purges_now().unwrap();
    let dropped = x.collection_dropped_at(orders_id()).unwrap().expect("premise: the record");
    let the_drop: Vec<OplogEntry> = everything(&x)
        .into_iter()
        .filter(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .collect();
    b.apply_batch(&the_drop).unwrap();
    assert_eq!(b.collection_dropped_at(orders_id()).unwrap(), Some(dropped), "premise: B holds D");
    later();
    b.create_collection("shop", "orders").unwrap();
    let row = orders(&b);
    assert_eq!(
        row.floor_in_force(),
        Some(dropped.hlc),
        "premise: B's floor is at D from its creation"
    );
    assert!(row.mark.is_empty(), "premise: B's row holds no mark");

    let mut database = from_start(&a, WatchScope::Database("shop".into()));
    let events = drain(&mut database, &a).await;
    let database_token = last_token(&events);
    assert!(
        database_token.hlc <= dropped.hlc,
        "premise: the database token is stamped at or below D"
    );
    drop(database);
    let mut chain =
        open(&a, Some(database_token)).expect("premise: A opens a collection stream on it");
    later();
    a.insert(&orders(&a), doc! { "_id": 2i64, "f": "later" }).unwrap();
    let sent = drain(&mut chain, &a).await;
    assert!(
        sent.iter().all(|e| match e {
            ChangeEvent::Change { entry, .. } => entry.stamp.hlc > dropped.hlc,
            ChangeEvent::Invalidate { .. } => false,
        }) && !sent.is_empty(),
        "premise: the chain was handed the later write and nothing at or below D: {sent:?}"
    );
    let token = last_token(&sent);
    assert!(token.hlc > dropped.hlc, "premise: the chain's token is stamped above B's floor");
    let later_write: Vec<OplogEntry> =
        everything(&a).into_iter().filter(|e| e.stamp == token.to_stamp()).collect();
    b.apply_batch(&later_write).unwrap();

    let resumed = open(&b, Some(token));

    assert!(refused(&resumed), "CLAIM: the resume on B is refused: {:?}", resumed.as_ref().err());
}

// -- ST-42: the tie ---------------------------------------------------------------------------------------------------

/// ST-42: a token whose `lowest` is EXACTLY B's floor (a token of another member's, hand-built: its chain opened after
/// B's mark, its own stamp above the floor): refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_token_whose_lowest_is_the_floors_own_time_is_refused() {
    let w = swept_on_b_not_heard_on_a(MergePolicy::Document);
    let floor = orders(&w.b).floor_in_force().expect("premise: a floor");
    let opened = orders(&w.b).mark.latest().expect("premise: a mark").successor();
    let elsewhere = Origin::new(NodeId::from_bytes([7; 16]), Epoch::ZERO);
    let token = ResumeToken::issued(
        Stamp::new(opened, elsewhere.node, Epoch::ZERO),
        elsewhere,
        VersionVector::new(),
    )
    .in_chain(Some(opened), Some(floor));
    assert_eq!(
        token.issued.as_ref().and_then(|i| i.lowest),
        Some(floor),
        "premise: `lowest` is the floor"
    );
    only_r3_can_refuse(&token, &w.b);

    let resumed = open(&w.b, Some(token));

    assert!(refused(&resumed), "CLAIM: the resume is refused: {:?}", resumed.as_ref().err());
}

// -- ST-43: creations apart -----------------------------------------------------------------------------------------

/// ST-43, a guard: A holds the life's CREATION alone (no record of that age), and its floor in force is below it (A has
/// none). A's stream from the start hands out the creation and then a later write; its token, resumed on B (whose floor
/// is at or above the creation's stamp): accepted. A creation does not lower `lowest`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_relayed_creation_does_not_lower_lowest() {
    let w = swept_on_b_not_heard_on_a(MergePolicy::Document);
    let (a, _da) = engine();
    let creation: Vec<OplogEntry> =
        w.before_the_drop.iter().filter(|e| e.kind == OpKind::CreateCollection).cloned().collect();
    a.apply_batch(&creation).unwrap();
    assert!(orders(&a).floor_in_force().is_none(), "premise: A's floor in force is none");
    later();
    let mut stream = from_start(&a, WatchScope::Collection(orders_id()));
    let first = drain(&mut stream, &a).await;
    assert_eq!(
        handed(&first, OpKind::CreateCollection),
        creation.iter().map(|e| e.stamp).collect::<Vec<_>>(),
        "premise: the creation's event is read off the stream, and nothing else of its age: {first:?}"
    );
    assert!(handed(&first, OpKind::Insert).is_empty(), "premise: no record of that age");
    assert!(
        creation[0].stamp.hlc <= w.dropped.hlc,
        "premise: the creation is stamped at or below B's floor"
    );
    a.insert(&orders(&a), doc! { "_id": 2i64, "f": "later" }).unwrap();
    let events = drain(&mut stream, &a).await;
    let token = last_token(&events);
    let later_write: Vec<OplogEntry> =
        everything(&a).into_iter().filter(|e| e.stamp == token.to_stamp()).collect();
    w.b.apply_batch(&later_write).unwrap();
    only_r3_can_refuse(&token, &w.b);

    let resumed = open(&w.b, Some(token));

    assert!(resumed.is_ok(), "CLAIM: the resume on B is accepted: {:?}", resumed.as_ref().err());
}

// -- ST-12: the drop arrives later --------------------------------------------------------------------------------

/// ST-12: A's chain delivered R and then a later write; its token is resumed on C, which made its own life after D, has
/// not heard D, and never held R's document. Then D's entry reaches C: the open stream ends `CollectionDropped`.
/// Premise: D changes nothing on C (no mark).
///
/// Under N1 (pair 4a) C serves only once it holds what the client was shown, R among it. It does so with no document of
/// R: C writes its own document 1 after D, then takes R, which loses to it and is kept marked, unapplied (K1), which
/// raises C's witnessed vector. C takes A's later write too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_drop_that_arrives_after_a_resume_ends_a_stream_whose_chain_delivered_the_old_life() {
    let w = swept_on_b_not_heard_on_a(MergePolicy::Document);
    let (c, _dc) = engine();
    c.create_collection("shop", "orders").unwrap();
    assert!(orders(&c).created > w.dropped.hlc, "premise: C's life began after D");
    let token = a_chain_on_a_that_delivered(&w).await;
    let own = doc! { "_id": 1i64, "own": "c" };
    c.insert(&orders(&c), own.clone()).unwrap();
    later();
    c.apply_batch(std::slice::from_ref(&w.r)).unwrap();
    let later_write: Vec<OplogEntry> =
        everything(&w.a).into_iter().filter(|e| e.stamp == token.to_stamp()).collect();
    c.apply_batch(&later_write).unwrap();
    assert_eq!(
        c.get(&orders(&c), &DocId::Int64(1)).unwrap(),
        Some(own.clone()),
        "premise: C's document 1 is its own; R lost to it"
    );
    assert!(
        c.witnessed_vector().unwrap().get(w.r.stamp.origin()) >= w.r.stamp.hlc,
        "premise: C's witnessed vector claims R"
    );
    let mut resumed = open(&c, Some(token)).expect("premise: C serves the resume");
    let before = drain(&mut resumed, &c).await;
    assert_eq!(ended_by(&before), None, "premise: the stream stands before D: {before:?}");

    c.apply_batch(std::slice::from_ref(&w.the_drop)).unwrap();

    assert!(orders(&c).mark.is_empty(), "premise: D changed nothing on C (no mark)");
    assert_eq!(
        c.get(&orders(&c), &DocId::Int64(1)).unwrap(),
        Some(own),
        "premise: C never held R's document"
    );
    let events = drain(&mut resumed, &c).await;
    assert_eq!(
        ended_by(&events),
        Some("CollectionDropped"),
        "CLAIM: the open stream ends: {events:?}"
    );
}

// -- ST-33 ([MINE 11]): old cells in a new event ------------------------------------------------------------------

/// ST-33: `field`. A has not heard D; a chain opened at A's tail after B's sweep; A then writes another field of R's
/// document, above D: the event carries A's document, which still holds R's old field. Premises: the entry is above
/// B's floor; the chain was opened after B's mark; the old field is in the event. The resume on B is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_token_whose_event_showed_an_old_cell_is_refused_where_it_was_swept() {
    let w = swept_on_b_not_heard_on_a(MergePolicy::Field);
    let mut stream = open(&w.a, None).expect("premise: A's tail opens");
    let x = DocId::Int64(1);
    let mut document = w.a.get(&orders(&w.a), &x).unwrap().expect("premise: A holds R");
    document.insert("f2", "new");
    w.a.replace(&orders(&w.a), &x, document, false).unwrap();
    let events = drain(&mut stream, &w.a).await;
    let shown = events
        .iter()
        .find_map(|e| match e {
            ChangeEvent::Change { entry, .. } if entry.doc_id == Some(x.clone()) => {
                Some((entry.stamp, e.shown()))
            }
            _ => None,
        })
        .expect("premise: an event for R's document");
    assert!(shown.0.hlc > w.dropped.hlc, "premise: the entry is above B's floor");
    assert!(
        shown
            .1
            .as_ref()
            .and_then(|s| s.document.as_ref())
            .is_some_and(|d| d.get_str("f1").ok() == Some("old")),
        "premise: the event carries R's old field: {:?}",
        shown.1
    );
    let token = last_token(&events);
    // Under N1 (pair 4a), B holds what the client was shown: it takes A's write, so only a refusal can answer.
    let a_write: Vec<OplogEntry> =
        everything(&w.a).into_iter().filter(|e| e.stamp == token.to_stamp()).collect();
    assert_eq!(a_write.len(), 1, "premise: A's write is found");
    w.b.apply_batch(&a_write).unwrap();
    only_r3_can_refuse(&token, &w.b);

    let resumed = open(&w.b, Some(token));

    assert!(refused(&resumed), "CLAIM: the resume on B is refused: {:?}", resumed.as_ref().err());
}

/// ST-33's guard: on B, a THINNED SURVIVOR: R's document made before D, written after it by a member that had not heard
/// D (field `f2`), and swept (its old field taken, its `_id` register at R's stamp, at or below the floor). A stream on
/// B is sent a later write of it; its token, resumed on B: accepted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_thinned_survivors_event_does_not_refuse_its_token() {
    let (x, _dx) = engine();
    let (y, _dy) = engine();
    let (b, _db) = engine();
    let life = x.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    x.insert(&life, doc! { "_id": 1i64, "f1": "old" }).unwrap();
    let before_the_drop = everything(&x);
    y.apply_batch(&before_the_drop).unwrap();
    later();
    assert!(x.drop_collection("shop", "orders").unwrap(), "premise: X drops the life");
    x.finish_purges_now().unwrap();
    let dropped = x.collection_dropped_at(orders_id()).unwrap().expect("premise: the record");
    let the_drop = everything(&x)
        .into_iter()
        .find(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .expect("premise: the drop's entry");
    later();
    let id = DocId::Int64(1);
    let mut document = y.get(&orders(&y), &id).unwrap().expect("premise: Y holds R");
    document.insert("f2", "after the drop");
    y.replace(&orders(&y), &id, document, false).unwrap();
    let r_insert = before_the_drop
        .iter()
        .find(|e| e.kind == OpKind::Insert)
        .expect("premise: R's insert")
        .stamp;
    assert!(
        r_insert.hlc <= dropped.hlc,
        "premise: R was made at or below D (its `_id` register with it)"
    );
    b.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    b.apply_batch(&everything(&y)).unwrap();
    b.apply_batch(std::slice::from_ref(&the_drop)).unwrap();
    let survivor = b.get(&orders(&b), &id).unwrap().expect("premise: R's document survives on B");
    assert!(!survivor.contains_key("f1"), "premise: the sweep thinned the old field away");
    assert_eq!(orders(&b).floor_in_force(), Some(dropped.hlc), "premise: B's floor is at D");
    later();
    let mut stream = open(&b, None).expect("premise: B's tail opens");
    let mut document = survivor.clone();
    document.insert("f3", "later");
    b.replace(&orders(&b), &id, document, false).unwrap();
    let events = drain(&mut stream, &b).await;
    let token = last_token(&events);
    drop(stream);

    let resumed = open(&b, Some(token));

    assert!(resumed.is_ok(), "CLAIM: the resume on B is accepted: {:?}", resumed.as_ref().err());
}

// -- The chain's `opened` is not its `lowest` (the review's guard) --------------------------------------------------

/// A guard: A's tail chain is opened BEFORE X's drop D, and A, which never hears D, delivers only a write above D. B
/// made its life over D's record (its floor there from its creation, no mark), as in ST-37's [MINE 4] leg. Premises:
/// the chain's `opened` is at or below D, its `lowest` above D, B's mark empty. The resume on B is accepted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_chain_opened_before_the_drop_that_delivered_only_later_writes_is_accepted() {
    let (x, _dx) = engine();
    let (a, _da) = engine();
    let (b, _db) = engine();
    let life = x.create_collection("shop", "orders").unwrap();
    x.insert(&life, doc! { "_id": 1i64, "f1": "old" }).unwrap();
    a.apply_batch(&everything(&x)).unwrap();
    let mut stream = open(&a, None).expect("premise: A's tail opens");
    later();
    assert!(x.drop_collection("shop", "orders").unwrap(), "premise: X drops the life");
    x.finish_purges_now().unwrap();
    let dropped = x.collection_dropped_at(orders_id()).unwrap().expect("premise: the record");
    let the_drop: Vec<OplogEntry> = everything(&x)
        .into_iter()
        .filter(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .collect();
    b.apply_batch(&the_drop).unwrap();
    later();
    b.create_collection("shop", "orders").unwrap();
    let row = orders(&b);
    assert_eq!(
        row.floor_in_force(),
        Some(dropped.hlc),
        "premise: B's floor is at D from its creation"
    );
    assert!(row.mark.is_empty(), "premise: B's mark is empty");
    later();
    a.insert(&orders(&a), doc! { "_id": 2i64, "f": "later" }).unwrap();
    let events = drain(&mut stream, &a).await;
    assert!(
        !events.is_empty()
            && events.iter().all(|e| match e {
                ChangeEvent::Change { entry, .. } => entry.stamp.hlc > dropped.hlc,
                ChangeEvent::Invalidate { .. } => false,
            }),
        "premise: the chain delivered only writes above D: {events:?}"
    );
    let token = last_token(&events);
    assert!(
        opened_of(&token).is_some_and(|opened| opened <= dropped.hlc),
        "CLAIM: the token carries the chain's `opened`, at or below D"
    );
    assert!(
        token.issued.as_ref().and_then(|i| i.lowest).is_some_and(|lowest| lowest > dropped.hlc),
        "CLAIM: the token carries the chain's `lowest`, above D: the first thing it delivered, not its opening"
    );
    let later_write: Vec<OplogEntry> =
        everything(&a).into_iter().filter(|e| e.stamp == token.to_stamp()).collect();
    b.apply_batch(&later_write).unwrap();

    let resumed = open(&b, Some(token));

    assert!(resumed.is_ok(), "CLAIM: the resume on B is accepted: {:?}", resumed.as_ref().err());
}
