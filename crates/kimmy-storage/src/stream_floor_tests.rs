//! A collection stream is bounded by the standing life's floor in force, as it is by a drop record (ADR-173, ADR-231).
//!
//! A snapshot page that names a drop only by a life's floor makes the standing life sweep the ended life's records and
//! records no drop. A stream asked the drop record alone: a token from before the removal resumed, this member's or
//! another's, and a stream opened from the start replayed what the member had just removed. An ordinary creation after a
//! drop takes the drop as its floor too, so once the record is collected nothing bounded a stream on any collection made
//! again.
//!
//! The rows here are ST-1 to ST-6 and SWF-1 to SWF-4, and a leg for a stream opened at the tail. SWM-5, a sweep still
//! owed, is with the marker's tests.

use bson::doc;
use kimmy_core::{
    CollectionId, DocId, Epoch, Hlc, NodeId, OpKind, OplogEntry, Origin, ResumeToken, Stamp,
    VersionVector,
};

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
        assert!(
            outcome.clock_refused.is_none(),
            "premise: no page waits on the clock: {outcome:?}"
        );
        if outcome.purge_pending.is_some() {
            assert!(!waited, "premise: the purge a page waits on finishes");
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

/// A page of the one collection, or of the whole database.
fn take_page(into: &Engine, from: &Engine, whole: bool) {
    if whole {
        transfer(into, from);
    } else {
        transfer_under(into, from, SnapshotProgress::of_collection(orders_id()));
    }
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

fn another_node() -> NodeId {
    NodeId::from_bytes([7; 16])
}

/// A member that is none of the engines here.
fn elsewhere() -> Origin {
    Origin::new(NodeId::from_bytes([9; 16]), Epoch::ZERO)
}

fn has(e: &Engine, id: i64) -> bool {
    let meta = e.get_collection("shop", "orders").unwrap();
    e.get(&meta, &DocId::Int64(id)).unwrap().is_some()
}

fn insert(e: &Engine, id: i64) {
    let meta = e.get_collection("shop", "orders").unwrap();
    e.insert(&meta, doc! { "_id": id }).unwrap();
}

fn floor_of_row(e: &Engine) -> Option<Hlc> {
    e.get_collection("shop", "orders").unwrap().incarnation_floor
}

fn record(e: &Engine) -> Option<Stamp> {
    e.collection_dropped_at(orders_id()).unwrap()
}

fn forget_the_record(e: &Engine) {
    let txn = e.begin_write(crate::WriterHolder::Ddl).unwrap();
    txn.open_table(crate::tables::COLLECTIONS_DROPPED).unwrap().remove(orders_id().0).unwrap();
    txn.commit().unwrap();
    assert_eq!(record(e), None, "premise: the drop record is gone");
}

fn insert_of(entries: &[OplogEntry], id: i64) -> OplogEntry {
    entries
        .iter()
        .find(|entry| entry.kind == OpKind::Insert && entry.doc_id == Some(DocId::Int64(id)))
        .expect("premise: the insert's entry")
        .clone()
}

fn creation_of(entries: &[OplogEntry]) -> OplogEntry {
    entries
        .iter()
        .find(|entry| entry.kind == OpKind::CreateCollection && entry.collection == orders_id())
        .expect("premise: the creation's entry")
        .clone()
}

/// `b` is the member under test: it stands a life of `shop.orders` made after `a`'s drop and holds nothing of the old
/// one yet. `before_the_drop` is what `a` logged of the old life.
struct World {
    a: Engine,
    b: Engine,
    c: Engine,
    dropped: Stamp,
    before_the_drop: Vec<OplogEntry>,
    drop_entry: OplogEntry,
    _dirs: [tempfile::TempDir; 3],
}

fn world() -> World {
    let (a, da) = engine();
    let (b, db) = engine();
    let (c, dc) = engine();
    let first = a.create_collection("shop", "orders").unwrap();
    a.insert(&first, doc! { "_id": 1i64 }).unwrap();
    let before_the_drop = everything(&a);
    later();
    a.drop_collection("shop", "orders").unwrap();
    a.finish_purges_now().unwrap();
    let dropped = record(&a).expect("premise: the drop's record");
    let drop_entry = everything(&a)
        .into_iter()
        .find(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .expect("premise: the drop's entry");
    later();
    b.create_collection("shop", "orders").unwrap();
    World { a, b, c, dropped, before_the_drop, drop_entry, _dirs: [da, db, dc] }
}

/// `c` takes `a`'s drop and `a`'s next life by scoped pages, so it holds the drop and cannot vouch for it, and writes
/// document 2 into the new life. Its page names the drop by that life's floor.
fn relay(w: &World) {
    transfer_under(&w.c, &w.a, SnapshotProgress::of_collection(orders_id()));
    later();
    w.a.create_collection("shop", "orders").unwrap();
    transfer_under(&w.c, &w.a, SnapshotProgress::of_collection(orders_id()));
    insert(&w.c, 2);
    let page = w.c.snapshot_page(None, None).unwrap();
    assert!(page.next.is_none(), "premise: one page");
    assert!(
        page.versions.get(w.a.origin()) < w.dropped.hlc,
        "premise: C cannot vouch for A's drop"
    );
    assert_eq!(page.collections[0].incarnation_floor, Some(w.dropped.hlc), "premise: the floor");
}

/// After the page's first branch: the floor is the drop, document 1 is gone, and there is no drop record.
fn first_branch(w: &World) {
    assert_eq!(floor_of_row(&w.b), Some(w.dropped.hlc), "premise: the sweep took the floor");
    assert!(!has(&w.b, 1), "premise: the sweep removed document 1");
    assert_eq!(record(&w.b), None, "premise: no drop record");
}

/// The first branch, with a token whose event is at or before the drop and whose entry the member still holds.
fn first_branch_under(w: &World, token: &ResumeToken) {
    first_branch(w);
    assert!(token.to_stamp() <= w.dropped, "premise: the token's event is at or before the drop");
    assert!(
        w.b.arrival_of(&token.to_stamp()).unwrap().is_some(),
        "premise: the member still holds the token's entry"
    );
}

/// What the stream says until it has been quiet for 700 ms or ends.
async fn drain(stream: &mut ChangeStream, engine: &Engine) -> Vec<ChangeEvent> {
    let mut out = Vec::new();
    while let Ok(Some(event)) =
        tokio::time::timeout(std::time::Duration::from_millis(700), stream.next(engine)).await
    {
        let ends = matches!(event, ChangeEvent::Invalidate { .. });
        out.push(event);
        if ends {
            break;
        }
    }
    out
}

/// How many of the events are entries of the collection stamped at or below `floor`, by `Hlc`.
fn at_or_below(events: &[ChangeEvent], floor: Hlc) -> usize {
    events
        .iter()
        .filter(|event| {
            matches!(event, ChangeEvent::Change { entry, .. }
                if entry.collection == orders_id() && entry.stamp.hlc <= floor)
        })
        .count()
}

fn delivers(events: &[ChangeEvent], id: i64) -> bool {
    events.iter().any(|event| {
        matches!(event, ChangeEvent::Change { entry, .. } if entry.doc_id == Some(DocId::Int64(id)))
    })
}

/// Read the stream until the insert of document `id`, and return its token: what a client holds that has seen it.
async fn token_of(stream: &mut ChangeStream, engine: &Engine, id: i64) -> ResumeToken {
    drain(stream, engine)
        .await
        .into_iter()
        .find_map(|event| match event {
            ChangeEvent::Change { entry, token, .. }
                if entry.kind == OpKind::Insert && entry.doc_id == Some(DocId::Int64(id)) =>
            {
                Some(token)
            }
            _ => None,
        })
        .expect("premise: the stream delivered the insert")
}

fn tail(e: &Engine) -> ChangeStream {
    e.watch(WatchScope::Collection(orders_id()), WatchOptions::default()).unwrap()
}

fn resume(e: &Engine, token: &ResumeToken) -> crate::Result<ChangeStream> {
    e.watch(
        WatchScope::Collection(orders_id()),
        WatchOptions { resume_after: Some(token.clone()), start_at: None, ..Default::default() },
    )
}

fn replay_from(e: &Engine, at: Hlc) -> ChangeStream {
    e.watch(
        WatchScope::Collection(orders_id()),
        WatchOptions { resume_after: None, start_at: Some(at), ..Default::default() },
    )
    .expect("premise: an open with no token succeeds")
}

fn expired(outcome: &crate::Result<ChangeStream>) -> bool {
    matches!(outcome, Err(crate::StorageError::Core(kimmy_core::Error::ResumeTokenExpired)))
}

/// The member under test's own token for document 1: its own stream saw it take the old life in.
async fn own_token(w: &World) -> ResumeToken {
    let mut stream = tail(&w.b);
    w.b.apply_batch(&w.before_the_drop).unwrap();
    assert!(has(&w.b, 1), "premise: B took in document 1");
    let standing = w.b.get_collection("shop", "orders").unwrap();
    assert!(crate::late_drop::owes_a_sweep(&standing, w.dropped.hlc), "premise: it owes the sweep");
    let token = token_of(&mut stream, &w.b, 1).await;
    assert_eq!(token.issued.as_ref().map(|i| i.by), Some(w.b.origin()), "premise: B issued it");
    token
}

/// Another member's token for document 1: `e` holds the old life and has not heard of the drop. With `covering`, it
/// first takes `c`'s own write, so that its token covers what `b` holds only as a snapshot's state.
async fn foreign_token(
    e: &Engine,
    covering: Option<&Engine>,
    before_the_drop: &[OplogEntry],
) -> ResumeToken {
    let split = before_the_drop
        .iter()
        .position(|entry| entry.doc_id == Some(DocId::Int64(1)))
        .expect("premise: the insert's entry");
    e.apply_batch(&before_the_drop[..split]).unwrap();
    if let Some(c) = covering {
        e.apply_batch(&everything(c)).unwrap();
    }
    let mut stream = tail(e);
    e.apply_batch(&before_the_drop[split..]).unwrap();
    let token = token_of(&mut stream, e, 1).await;
    assert_eq!(token.issued.as_ref().map(|i| i.by), Some(e.origin()), "premise: E issued it");
    token
}

fn covers_what_is_held_as_state(b: &Engine, token: &ResumeToken) {
    let covered = &token.issued.as_ref().expect("premise: an issued token").delivered;
    assert!(
        b.state_held().unwrap().iter().all(|(origin, hlc)| hlc <= covered.get(origin)),
        "premise: the token covers every span B holds only as state"
    );
}

// ST-1

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_members_own_token_from_before_a_pages_removal_is_refused() {
    let w = world();
    let token = own_token(&w).await;
    relay(&w);
    transfer(&w.b, &w.c);
    first_branch_under(&w, &token);
    let resumed = resume(&w.b, &token);
    assert!(
        expired(&resumed),
        "CLAIM: a token from before the removal is refused: {:?}",
        resumed.as_ref().err()
    );
}

// ST-2, ST-3

async fn another_members_token_is_refused(whole: bool) {
    let w = world();
    w.b.apply_batch(&w.before_the_drop).unwrap();
    assert!(has(&w.b, 1), "premise: B took in document 1");
    relay(&w);
    let (e, _de) = engine();
    let token = foreign_token(&e, whole.then_some(&w.c), &w.before_the_drop).await;
    take_page(&w.b, &w.c, whole);
    first_branch_under(&w, &token);
    assert_eq!(
        w.b.state_held().unwrap().iter().next().is_some(),
        whole,
        "premise: a whole page leaves a span held as state, a scoped one none"
    );
    covers_what_is_held_as_state(&w.b, &token);
    let resumed = resume(&w.b, &token);
    assert!(
        expired(&resumed),
        "CLAIM: another member's token from before the removal is refused: {:?}",
        resumed.as_ref().err()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn another_members_token_from_before_a_scoped_pages_removal_is_refused() {
    another_members_token_is_refused(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn another_members_token_from_before_a_whole_pages_removal_is_refused() {
    another_members_token_is_refused(true).await;
}

// ST-4

async fn a_stream_with_no_token_replays_nothing_removed(whole: bool, at: Hlc) {
    let w = world();
    w.b.apply_batch(&w.before_the_drop).unwrap();
    assert!(has(&w.b, 1), "premise: B took in document 1");
    relay(&w);
    take_page(&w.b, &w.c, whole);
    first_branch(&w);
    let old = insert_of(&w.before_the_drop, 1);
    assert!(old.stamp.hlc <= w.dropped.hlc, "premise: the insert is at or below the floor");
    assert!(at < old.stamp.hlc, "premise: the start asked for is before it");
    assert!(w.b.arrival_of(&old.stamp).unwrap().is_some(), "premise: B still holds its entry");
    later();
    insert(&w.b, 50);
    let mut stream = replay_from(&w.b, at);
    let events = drain(&mut stream, &w.b).await;
    assert_eq!(
        (at_or_below(&events, w.dropped.hlc), delivers(&events, 50)),
        (0, true),
        "CLAIM: nothing at or below the floor is replayed, and the standing life's write is delivered: {events:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_from_the_start_replays_nothing_a_whole_page_removed() {
    a_stream_with_no_token_replays_nothing_removed(true, Hlc::ZERO).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_from_the_start_replays_nothing_a_scoped_page_removed() {
    a_stream_with_no_token_replays_nothing_removed(false, Hlc::ZERO).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_from_a_time_before_replays_nothing_a_whole_page_removed() {
    a_stream_with_no_token_replays_nothing_removed(true, Hlc::new(1, 0)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_from_a_time_before_replays_nothing_a_scoped_page_removed() {
    a_stream_with_no_token_replays_nothing_removed(false, Hlc::new(1, 0)).await;
}

/// ST-4's tie leg. A floor has no origin: an entry in its own `Hlc` is the drop's, whichever node stamped it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_passes_over_an_entry_in_the_floors_own_time() {
    let w = world();
    w.b.apply_batch(&w.before_the_drop).unwrap();
    let mut tied = insert_of(&w.before_the_drop, 1);
    tied.doc_id = Some(DocId::Int64(7));
    tied.body = Some(bson::serialize_to_vec(&doc! { "_id": 7i64 }).unwrap());
    tied.stamp = Stamp::new(w.dropped.hlc, another_node(), Epoch::ZERO);
    w.b.apply_batch(std::slice::from_ref(&tied)).unwrap();
    assert!(has(&w.b, 7), "premise: B applied the entry in the drop's own time");
    relay(&w);
    transfer(&w.b, &w.c);
    first_branch(&w);
    assert!(!has(&w.b, 7), "premise: the sweep took the tie for the drop's");
    assert!(w.b.arrival_of(&tied.stamp).unwrap().is_some(), "premise: B still holds its entry");
    later();
    insert(&w.b, 50);
    let mut stream = replay_from(&w.b, Hlc::ZERO);
    let events = drain(&mut stream, &w.b).await;
    assert_eq!(
        (delivers(&events, 7), delivers(&events, 50)),
        (false, true),
        "CLAIM: the entry in the floor's own time is passed over, and the standing life's write is not: {events:?}"
    );
}

// ST-5, the controls: the drop arrives as its entry.

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_members_own_token_is_refused_where_the_drop_arrived_as_an_entry() {
    let w = world();
    let token = own_token(&w).await;
    w.b.apply_batch(std::slice::from_ref(&w.drop_entry)).unwrap();
    assert!(!has(&w.b, 1), "premise: the sweep removed document 1");
    assert_eq!(record(&w.b), Some(w.dropped), "premise: the drop record");
    assert!(expired(&resume(&w.b, &token)), "CONTROL: refused as expired");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn another_members_token_is_refused_where_the_drop_arrived_as_an_entry() {
    let w = world();
    w.b.apply_batch(&w.before_the_drop).unwrap();
    let (e, _de) = engine();
    let token = foreign_token(&e, None, &w.before_the_drop).await;
    w.b.apply_batch(std::slice::from_ref(&w.drop_entry)).unwrap();
    assert!(!has(&w.b, 1), "premise: the sweep removed document 1");
    assert_eq!(record(&w.b), Some(w.dropped), "premise: the drop record");
    assert!(expired(&resume(&w.b, &token)), "CONTROL: refused as expired");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_from_the_start_replays_nothing_old_where_the_drop_arrived_as_an_entry() {
    let w = world();
    w.b.apply_batch(&w.before_the_drop).unwrap();
    assert!(has(&w.b, 1), "premise: B took in document 1");
    w.b.apply_batch(std::slice::from_ref(&w.drop_entry)).unwrap();
    assert!(!has(&w.b, 1), "premise: the sweep removed document 1");
    assert_eq!(record(&w.b), Some(w.dropped), "premise: the drop record");
    let mut stream = replay_from(&w.b, Hlc::ZERO);
    let events = drain(&mut stream, &w.b).await;
    assert_eq!(
        at_or_below(&events, w.dropped.hlc),
        0,
        "CONTROL: nothing of the ended life is replayed: {events:?}"
    );
}

// ST-6

/// A guard on the refusal's edge, with another member's token over a scoped page, where nothing but the floor can
/// refuse it. The token one tick above the floor is the control. The page's floor removed document 1 here, which raised
/// the collection's mark (unit ST, R2): a chain opened at or before it is refused for that. So each token's chain is
/// opened after the mark, and only the floor is left to judge the token's own time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_token_in_the_floors_own_time_is_refused_and_one_tick_above_it_opens() {
    let w = world();
    w.b.apply_batch(&w.before_the_drop).unwrap();
    relay(&w);
    take_page(&w.b, &w.c, false);
    first_branch(&w);
    assert!(w.b.state_held().unwrap().iter().next().is_none(), "premise: no span held as state");
    let marked = w.b.get_collection("shop", "orders").unwrap().mark.latest();
    let opened = marked
        .expect("premise: the page's floor removed a document, and marked the life")
        .successor();
    let token = |at: Hlc| {
        ResumeToken::issued(
            Stamp::new(at, another_node(), Epoch::ZERO),
            elsewhere(),
            VersionVector::new(),
        )
        .in_chain(Some(opened), None)
    };
    let above = resume(&w.b, &token(w.dropped.hlc.successor()));
    let tied = resume(&w.b, &token(w.dropped.hlc));
    // The old form: one tick above the floor with no chain fields, judged by its own stamp, which is at or below the
    // mark (unit ST, R2): the mark refuses it, whatever the floor says.
    let chainless = resume(
        &w.b,
        &ResumeToken::issued(
            Stamp::new(w.dropped.hlc.successor(), another_node(), Epoch::ZERO),
            elsewhere(),
            VersionVector::new(),
        ),
    );
    assert!(
        marked.is_some_and(|marked| w.dropped.hlc.successor() <= marked),
        "premise: one tick above the floor is at or below the mark"
    );
    assert_eq!(
        (above.is_ok(), expired(&tied), expired(&chainless)),
        (true, true, true),
        "CLAIM: one tick above the floor opens, the floor's own time is refused, and the chain-less token one tick \
         above it is refused by the mark: {:?}, {:?}, {:?}",
        above.as_ref().err(),
        tied.as_ref().err(),
        chainless.as_ref().err()
    );
}

// SWF-1

/// A drop record older than the floor does not stand in for the floor: both bound a stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_floor_above_an_older_drop_record_bounds_a_stream() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let (c, _dc) = engine();
    let first = a.create_collection("shop", "orders").unwrap();
    a.insert(&first, doc! { "_id": 1i64 }).unwrap();
    later();
    a.drop_collection("shop", "orders").unwrap();
    a.finish_purges_now().unwrap();
    let older = record(&a).expect("premise: the first drop's record");
    b.apply_batch(&everything(&a)).unwrap();
    b.finish_purges_now().unwrap();
    assert_eq!(record(&b), Some(older), "premise: B holds the first drop's record");

    later();
    a.create_collection("shop", "orders").unwrap();
    insert(&a, 20);
    let between = insert_of(&everything(&a), 20);
    later();
    a.drop_collection("shop", "orders").unwrap();
    a.finish_purges_now().unwrap();
    let dropped = record(&a).expect("premise: the second drop's record");
    later();
    b.create_collection("shop", "orders").unwrap();
    let mut stream = tail(&b);
    b.apply_batch(std::slice::from_ref(&between)).unwrap();
    assert!(has(&b, 20), "premise: B took the second life's write into its own life");
    let own = token_of(&mut stream, &b, 20).await;

    transfer_under(&c, &a, SnapshotProgress::of_collection(orders_id()));
    later();
    a.create_collection("shop", "orders").unwrap();
    transfer_under(&c, &a, SnapshotProgress::of_collection(orders_id()));
    insert(&c, 2);
    transfer_under(&b, &c, SnapshotProgress::of_collection(orders_id()));

    assert_eq!(floor_of_row(&b), Some(dropped.hlc), "premise: the floor is the second drop");
    assert_eq!(record(&b), Some(older), "premise: the record is still the first drop's");
    assert!(
        older.hlc < between.stamp.hlc && between.stamp.hlc < dropped.hlc,
        "premise: the entry lies between the record and the floor"
    );
    assert!(b.arrival_of(&between.stamp).unwrap().is_some(), "premise: B still holds it");
    assert!(!has(&b, 20), "premise: the sweep removed it");
    assert!(b.state_held().unwrap().iter().next().is_none(), "premise: no span held as state");
    later();
    insert(&b, 50);

    let mut delivered = VersionVector::new();
    delivered.insert(between.stamp.origin(), between.stamp.hlc);
    let foreign = ResumeToken::issued(between.stamp, elsewhere(), delivered);
    let own_outcome = resume(&b, &own);
    let foreign_outcome = resume(&b, &foreign);
    let mut replay = replay_from(&b, Hlc::ZERO);
    let events = drain(&mut replay, &b).await;
    assert_eq!(
        (
            expired(&own_outcome),
            expired(&foreign_outcome),
            at_or_below(&events, dropped.hlc),
            delivers(&events, 50)
        ),
        (true, true, 0, true),
        "CLAIM: both tokens between the record and the floor are refused, and a replay starts above the floor: {events:?}"
    );
}

// SWF-2

/// An ordinary creation after a drop takes the drop as its floor, which bounds a stream when the record is collected.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_collection_made_again_bounds_its_streams_when_the_drop_record_is_gone() {
    let (a, _da) = engine();
    let first = a.create_collection("shop", "orders").unwrap();
    let mut stream = tail(&a);
    a.insert(&first, doc! { "_id": 1i64 }).unwrap();
    let old = token_of(&mut stream, &a, 1).await;
    drop(stream);
    a.drop_collection("shop", "orders").unwrap();
    a.finish_purges_now().unwrap();
    let dropped = record(&a).expect("premise: the drop's record");
    a.create_collection("shop", "orders").unwrap();
    insert(&a, 99);
    forget_the_record(&a);
    assert_eq!(floor_of_row(&a), Some(dropped.hlc), "premise: the floor is on the row");
    assert!(a.arrival_of(&old.to_stamp()).unwrap().is_some(), "premise: the old entry is held");

    let mut replay = replay_from(&a, Hlc::ZERO);
    let events = drain(&mut replay, &a).await;
    let resumed = resume(&a, &old);
    assert_eq!(
        (at_or_below(&events, dropped.hlc), delivers(&events, 99), expired(&resumed)),
        (0, true, true),
        "CLAIM: the replay holds the new life alone and the earlier life's token is refused: {events:?}"
    );
}

// SWF-3

/// The floor bounds what a stream replays under a token it accepts, too. The token is another member's, which never
/// held the old life; the member resumed on still holds the old life's entry.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_that_is_accepted_replays_nothing_at_or_below_the_floor() {
    let w = world();
    w.b.apply_batch(&w.before_the_drop).unwrap();
    assert!(has(&w.b, 1), "premise: B took in document 1");
    relay(&w);
    transfer(&w.b, &w.c);
    first_branch(&w);
    let after_the_removal = crate::physical_now_ms();
    let (m, _dm) = engine();
    transfer(&m, &w.c);
    assert!(!has(&m, 1) && has(&m, 2), "premise: M holds the new life alone");

    let mut on_m = tail(&m);
    later();
    insert(&w.c, 4);
    m.apply_batch(&everything(&w.c)).unwrap();
    let token = token_of(&mut on_m, &m, 4).await;
    assert_eq!(token.issued.as_ref().map(|i| i.by), Some(m.origin()), "premise: M issued it");
    assert!(token.to_stamp().hlc > w.dropped.hlc, "premise: above B's floor");
    assert!(token.to_stamp().hlc.wall_ms > after_the_removal, "premise: stamped after B's removal");
    covers_what_is_held_as_state(&w.b, &token);
    // Where the token's vector covered the ended life's entries, the stream would pass them over as delivered, and the
    // floor under an accepted token would not be what is tested.
    let covered = &token.issued.as_ref().expect("premise: an issued token").delivered;
    for ended in [creation_of(&w.before_the_drop), insert_of(&w.before_the_drop, 1)] {
        assert!(
            ended.stamp.hlc > covered.get(ended.stamp.origin()),
            "premise: the token does not cover the ended life's {:?}",
            ended.kind
        );
        assert!(w.b.arrival_of(&ended.stamp).unwrap().is_some(), "premise: B holds it");
    }
    // Under N1 (unit ST, pair 4a) B serves only once it holds what the client was shown: it takes C's insert of 4, the
    // token's own entry, above the floor.
    let four: Vec<OplogEntry> =
        everything(&w.c).into_iter().filter(|e| e.stamp == token.to_stamp()).collect();
    assert_eq!(four.len(), 1, "premise: C's insert of 4");
    w.b.apply_batch(&four).unwrap();
    let shown =
        token.issued.as_ref().and_then(|i| i.h.clone()).expect("premise: the token carries H");
    assert!(
        w.b.witnessed_vector().unwrap().covers(&shown),
        "premise: B holds what the client was shown"
    );
    later();
    insert(&w.b, 50);

    let mut stream = resume(&w.b, &token).expect("CLAIM: the token is accepted");
    let events = drain(&mut stream, &w.b).await;
    assert_eq!(
        (at_or_below(&events, w.dropped.hlc), delivers(&events, 50)),
        (0, true),
        "CLAIM: nothing at or below the floor is sent, and the standing life's write is: {events:?}"
    );
}

// The tail

/// A stream opened at the tail is floored too. What is at or below the floor can still arrive after the open: a member
/// that is relayed a creation of the earlier life logs it, whatever becomes of it (ADR-236).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_opened_at_the_tail_passes_over_what_arrives_at_or_below_the_floor() {
    let w = world();
    relay(&w);
    transfer(&w.b, &w.c);
    assert_eq!(floor_of_row(&w.b), Some(w.dropped.hlc), "premise: the sweep took the floor");
    assert_eq!(record(&w.b), None, "premise: no drop record, so only the floor can pass it over");
    let creation = creation_of(&w.before_the_drop);
    assert!(creation.stamp.hlc <= w.dropped.hlc, "premise: at or below the floor");
    assert!(w.b.arrival_of(&creation.stamp).unwrap().is_none(), "premise: B has not logged it");

    let mut stream = tail(&w.b);
    w.b.apply_batch(std::slice::from_ref(&creation)).unwrap();
    assert!(
        w.b.arrival_of(&creation.stamp).unwrap().is_some(),
        "premise: B logged it, after the open"
    );
    assert_eq!(
        (floor_of_row(&w.b), record(&w.b)),
        (Some(w.dropped.hlc), None),
        "premise: the floor and the record are as they were"
    );
    later();
    insert(&w.b, 50);
    let events = drain(&mut stream, &w.b).await;
    assert_eq!(
        (at_or_below(&events, w.dropped.hlc), delivers(&events, 50)),
        (0, true),
        "CLAIM: the creation at or below the floor is passed over, and the standing life's write is sent: {events:?}"
    );
}

// SWF-4

/// Another member's token at or before a drop does not resume past the record because its vector covers the drop.
/// The collection is not made again, so no floor stands to refuse it. (HTTP answers 404 before it opens such a
/// stream; this is the arm itself.)
#[test]
fn a_covering_vector_does_not_resume_a_token_at_the_drop() {
    let (a, _da) = engine();
    a.create_collection("shop", "orders").unwrap();
    insert(&a, 1);
    a.drop_collection("shop", "orders").unwrap();
    a.finish_purges_now().unwrap();
    let dropped = record(&a).expect("premise: the drop's record");
    assert!(a.get_collection("shop", "orders").is_err(), "premise: no row, so no floor");

    let token = |stamp: Stamp| {
        let mut delivered = VersionVector::new();
        delivered.insert(dropped.origin(), dropped.hlc);
        ResumeToken::issued(stamp, elsewhere(), delivered)
    };
    let above =
        resume(&a, &token(Stamp::new(dropped.hlc.successor(), dropped.node, dropped.epoch)));
    let at = resume(&a, &token(dropped));
    assert_eq!(
        (above.is_ok(), expired(&at)),
        (true, true),
        "CLAIM: one tick above the drop resumes, and the drop's own stamp is refused: {:?}, {:?}",
        above.as_ref().err(),
        at.as_ref().err()
    );
}
