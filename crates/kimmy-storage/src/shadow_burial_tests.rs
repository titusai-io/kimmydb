//! The shadow burial and its notice (ADR-272, decisions 5 and 12; Q6.5-2, series B3): a physical the settle pass buries takes its vector
//! shadow with it, and every burial the pass makes is announced once, by the commit that landed it, naming the BURIED PHYSICAL (its
//! database, its own name and every id that went with it).
//!
//! Two consumers wait for the notice: the vector graph cache of kimmy-api (which derives the shadow from the notice's database and name,
//! and ignores the ids) and a stream scoped to one collection. A notice that names the logical name or the physical that is visible now
//! makes the first reconcile the wrong shadow, so the tests name the physical in a first flip (the identity is buried) and in a second
//! flip (a stage is buried), where the three names differ.
//!
//! The fixture is the swap of `out_counter_tests`: `orders`, two long-lived stages and a stage that can never be visible.

use std::time::Duration;

use bson::doc;
use kimmy_core::{
    CollectionBind, CollectionId, DocId, Hlc, MergePolicy, OpKind, OplogEntry, Stamp, VectorRecord,
    VersionVector, vector_meta,
};

use crate::{
    BuriedCollection, ChangeEvent, Engine, InvalidateReason, PeerWindow, SyncOutcome, WalkScope,
    WatchOptions, WatchScope, physical_now_ms,
};

const DB: &str = "app";
/// A stage with a short deadline: doomed by any event stamped above it that makes another physical visible.
const SHORT: &str = "orders.__stg.s1";
/// The stage the tests bind first.
const FIRST: &str = "orders.__stg.s2";
/// The stage the tests bind second.
const SECOND: &str = "orders.__stg.s3";

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("a temporary directory");
    (Engine::open(&dir.path().join("kimmy.redb")).expect("an engine opens"), dir)
}

fn everything(from: &Engine) -> Vec<OplogEntry> {
    from.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background)
        .expect("the oplog is readable")
        .entries
}

fn try_window(b: &Engine, entries: &[OplogEntry]) -> crate::Result<SyncOutcome> {
    let mut theirs = VersionVector::default();
    for entry in entries {
        theirs.observe(entry.stamp);
    }
    let mine = b.witnessed_vector()?;
    let mut outcome = SyncOutcome::default();
    b.apply_peer_window_into(
        &theirs,
        Some(&mine),
        entries,
        PeerWindow {
            scanned_to: entries.last().map_or(Hlc::ZERO, |e| e.stamp.hlc),
            exhausted: true,
            passed_through: None,
            asked_partial: false,
        },
        &mut outcome,
    )?;
    Ok(outcome)
}

fn window(b: &Engine, entries: &[OplogEntry]) -> SyncOutcome {
    try_window(b, entries).expect("the window applies")
}

fn creation_of(a: &Engine, physical: &str) -> OplogEntry {
    everything(a)
        .into_iter()
        .find(|e| {
            e.kind == OpKind::CreateCollection && e.collection == CollectionId::derive(DB, physical)
        })
        .expect("the stage's creation is in the author's oplog")
}

fn bind_of(a: &Engine, physical: &str, wall_ms: u64) -> OplogEntry {
    OplogEntry {
        stamp: Stamp::new(Hlc::new(wall_ms, 0), a.node_id(), a.epoch()),
        kind: OpKind::BindCollection,
        collection: CollectionId::derive(DB, "orders"),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&CollectionBind {
                db: DB.into(),
                name: "orders".into(),
                physical: physical.into(),
            })
            .expect("the binding encodes"),
        ),
        meta: None,
    }
}

/// A drop of `orders`, as the author `a` would mint it at `wall_ms`.
fn drop_of(a: &Engine, wall_ms: u64) -> OplogEntry {
    OplogEntry {
        stamp: Stamp::new(Hlc::new(wall_ms, 0), a.node_id(), a.epoch()),
        kind: OpKind::DropCollection,
        collection: orders_id(),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&kimmy_core::CollectionRef::new(DB, "orders"))
                .expect("the drop encodes"),
        ),
        meta: None,
    }
}

/// The author of the stages and of the bindings of the two long-lived ones, the second stamped above the first.
struct World {
    short: OplogEntry,
    first: OplogEntry,
    second: OplogEntry,
    bind_first: OplogEntry,
    bind_second: OplogEntry,
    /// A logical drop of the name, stamped above both bindings.
    drop: OplogEntry,
    _author: (Engine, tempfile::TempDir),
}

fn world() -> World {
    let (a, dir) = engine();
    let now = physical_now_ms();
    a.create_stage(DB, SHORT, MergePolicy::Document, Hlc::new(now + 5_000, 0))
        .expect("the short-lived stage is created");
    a.create_stage(DB, FIRST, MergePolicy::Document, Hlc::new(now + 120_000, 0))
        .expect("the first long-lived stage is created");
    a.create_stage(DB, SECOND, MergePolicy::Document, Hlc::new(now + 121_000, 0))
        .expect("the second long-lived stage is created");
    let (short, first, second) =
        (creation_of(&a, SHORT), creation_of(&a, FIRST), creation_of(&a, SECOND));
    let bind_first = bind_of(&a, FIRST, now + 20_000);
    let bind_second = bind_of(&a, SECOND, now + 30_000);
    let drop = drop_of(&a, now + 40_000);
    World { short, first, second, bind_first, bind_second, drop, _author: (a, dir) }
}

fn vector_config() -> kimmy_core::VectorConfig {
    kimmy_core::VectorConfig {
        fields: vec!["text".into()],
        provider: kimmy_core::ProviderConfig::Byo {},
        dim: 4,
        metric: Default::default(),
        document_prefix: None,
        query_prefix: None,
        chunk: Default::default(),
    }
}

/// A member holding `orders` with a document, its vector configuration (made before any stage exists, as the door requires) and one
/// chunk in the shadow, and the creations of `stages`.
fn member_with_vectors(stages: &[&OplogEntry]) -> (Engine, tempfile::TempDir) {
    let (m, d) = engine();
    let orders = m.create_collection(DB, "orders").expect("the identity is created");
    m.insert(&orders, doc! { "_id": 1, "text": "old" }).expect("the identity takes a document");
    m.configure_vectors(DB, "orders", vector_config()).expect("vectors are configured");
    let shadow = m.vector_collection(DB, "orders").unwrap().expect("the shadow exists");
    let source = DocId::Int64(1);
    m.put_vectors(
        &shadow,
        &source,
        &[VectorRecord {
            source: source.clone(),
            chunk: 0,
            source_hlc: Hlc::new(1, 0),
            source_node: kimmy_core::NodeId::from_bytes([0; 16]),
            source_epoch: kimmy_core::Epoch::ZERO,
            source_lives: Vec::new(),
            marker: false,
            set: Hlc::new(1, 0),
            source_oldest: None,
            vector: vec![1.0, 0.0, 0.0, 0.0],
            text: "old".into(),
            config: None,
            text_fp: None,
        }],
    )
    .expect("the shadow takes a chunk");
    for creation in stages {
        window(&m, std::slice::from_ref(*creation));
    }
    (m, d)
}

/// A member holding `orders` with a document and no vectors, and the creations of `stages`.
fn member_plain(stages: &[&OplogEntry]) -> (Engine, tempfile::TempDir) {
    let (m, d) = engine();
    let orders = m.create_collection(DB, "orders").expect("the identity is created");
    m.insert(&orders, doc! { "_id": 1, "text": "old" }).expect("the identity takes a document");
    for creation in stages {
        window(&m, std::slice::from_ref(*creation));
    }
    (m, d)
}

fn orders_id() -> CollectionId {
    CollectionId::derive(DB, "orders")
}

fn shadow_id() -> CollectionId {
    CollectionId::derive(DB, &vector_meta::shadow_name("orders"))
}

fn physical_served(e: &Engine) -> String {
    e.resolve(DB, "orders").expect("the name resolves").physical
}

/// Every collection the notices queued on `rx` named, in the order they came, whatever the notices that carried them.
fn notices(
    rx: &mut tokio::sync::broadcast::Receiver<std::sync::Arc<crate::Buried>>,
) -> Vec<BuriedCollection> {
    let mut named = Vec::new();
    loop {
        match rx.try_recv() {
            Ok(notice) => named.extend(notice.collections.iter().cloned()),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty) => return named,
            Err(e) => panic!("the subscriber lost a notice: {e:?}"),
        }
    }
}

fn named(db: &str, name: &str, ids: &[CollectionId], cause: crate::BuryCause) -> BuriedCollection {
    BuriedCollection { db: db.into(), name: name.into(), ids: ids.to_vec(), cause }
}

// -- Test 12: the shadow ---------------------------------------------------------------------------------------------------------------

#[test]
fn the_flip_buries_the_vector_shadow_of_the_identity_with_a_tombstone_at_the_binding_and_defers_its_rows_with_the_parents()
 {
    let w = world();
    let (m, _d) = member_with_vectors(&[&w.first]);
    m.set_purge_deferral(Duration::from_secs(60));
    let shadow_name = vector_meta::shadow_name("orders");
    // premises: the shadow is alive with a row, and no tombstone stands for it
    let shadow = m.get_collection(DB, &shadow_name).expect("premise: the shadow is alive");
    assert_eq!(shadow.id, shadow_id(), "premise: the shadow's id is the one the name derives");
    assert_eq!(
        m.get_vectors(&shadow, &DocId::Int64(1)).expect("the shadow reads").len(),
        1,
        "premise: the shadow holds a chunk"
    );
    assert!(m.rows_under(shadow_id()).unwrap() > 0, "premise: the shadow has rows");
    assert_eq!(m.collection_dropped_at(shadow_id()).unwrap(), None, "premise: no tombstone yet");

    window(&m, std::slice::from_ref(&w.bind_first));
    assert_eq!(physical_served(&m), FIRST, "premise: the binding is visible");
    assert!(m.get_collection(DB, "orders").is_err(), "premise: the identity is buried");

    assert!(
        m.get_collection(DB, &shadow_name).is_err(),
        "the identity's vector shadow is not left standing with no parent"
    );
    assert_eq!(
        m.collection_dropped_at(shadow_id()).unwrap(),
        Some(w.bind_first.stamp),
        "the shadow carries a tombstone at the binding's stamp, as its parent does"
    );
    assert_eq!(
        m.collection_dropped_at(orders_id()).unwrap(),
        Some(w.bind_first.stamp),
        "premise: the parent's tombstone is the binding's"
    );
    assert!(
        m.purge_pending(shadow_id()).unwrap(),
        "the shadow's rows are owed to the purger with the parent's"
    );
    assert_eq!(m.purge_chunk(shadow_id()).unwrap(), 0, "and deferred as the parent's are");
    assert!(m.rows_under(shadow_id()).unwrap() > 0, "so they are still there");
    m.set_clock_offset_for_tests(61_000);
    assert!(m.purge_chunk(shadow_id()).unwrap() > 0, "after the instant the purger takes them");
    assert_eq!(m.rows_under(shadow_id()).unwrap(), 0);
}

#[test]
fn the_notice_of_the_first_flip_names_the_identity_and_its_shadow() {
    let w = world();
    let (m, _d) = member_with_vectors(&[&w.first]);
    let mut rx = m.subscribe_buried();
    assert!(notices(&mut rx).is_empty(), "premise: nothing announced yet");
    window(&m, std::slice::from_ref(&w.bind_first));
    assert_eq!(physical_served(&m), FIRST, "premise: the binding is visible");
    assert_eq!(
        notices(&mut rx),
        [named(DB, "orders", &[orders_id(), shadow_id()], crate::BuryCause::BoundOut)],
        "one burial, announced under the physical's own name with the shadow's id beside the parent's"
    );
}

#[test]
fn the_notice_of_a_second_flip_names_the_stage_it_buries_and_neither_the_logical_name_nor_the_stage_now_visible()
 {
    let w = world();
    let (m, _d) = member_with_vectors(&[&w.first, &w.second]);
    window(&m, std::slice::from_ref(&w.bind_first));
    assert_eq!(physical_served(&m), FIRST, "premise: the first flip");
    let mut rx = m.subscribe_buried();
    assert!(
        notices(&mut rx).is_empty(),
        "premise: the first flip's notice was taken before this subscription"
    );
    window(&m, std::slice::from_ref(&w.bind_second));
    assert_eq!(physical_served(&m), SECOND, "premise: the second flip");
    assert!(
        m.get_collection(DB, FIRST).is_err(),
        "premise: the stage the first flip made visible is buried"
    );
    assert_eq!(
        notices(&mut rx),
        [named(DB, FIRST, &[CollectionId::derive(DB, FIRST)], crate::BuryCause::BoundOut)],
        "the notice names the buried stage: not `orders`, which was buried before, and not the stage that is visible now"
    );
}

#[test]
fn every_burial_a_pass_makes_is_announced_whatever_its_cause() {
    // the identity is buried by the binding (`bound_out`) and the short-lived stage with it (`doomed`): two burials, two announcements;
    // then a logical drop of the name buries the stage that became visible (`drop`)
    let w = world();
    let (m, _d) = member_with_vectors(&[&w.short, &w.first]);
    assert!(m.get_collection(DB, SHORT).is_ok(), "premise: the short-lived stage is held");
    let mut rx = m.subscribe_buried();
    window(&m, std::slice::from_ref(&w.bind_first));
    assert!(
        m.get_collection(DB, SHORT).is_err(),
        "premise: the doomed stage was buried with the binding"
    );
    assert_eq!(
        m.out_buried(),
        [("bound_out", 1), ("doomed", 1), ("orphan", 0), ("drop", 0)],
        "premise: two burials, two causes"
    );
    let mut heard = notices(&mut rx);
    heard.sort_by(|a, b| a.name.cmp(&b.name));
    assert_eq!(
        heard,
        [
            named(DB, "orders", &[orders_id(), shadow_id()], crate::BuryCause::BoundOut),
            named(DB, SHORT, &[CollectionId::derive(DB, SHORT)], crate::BuryCause::Doomed),
        ],
        "each burial the pass made is named once"
    );
    window(&m, std::slice::from_ref(&w.drop));
    assert!(m.get_collection(DB, FIRST).is_err(), "premise: the drop buried the visible stage");
    assert_eq!(
        m.out_buried(),
        [("bound_out", 1), ("doomed", 1), ("orphan", 0), ("drop", 1)],
        "premise: the third burial is a drop's"
    );
    assert_eq!(
        notices(&mut rx),
        [named(DB, FIRST, &[CollectionId::derive(DB, FIRST)], crate::BuryCause::Drop)],
        "a burial by a logical drop is announced as the others are"
    );
}

/// A stream of the collection a recreation of the name took the place of ends as a webhook of the name is told: the collection
/// was dropped, whatever order the drop and the recreation reached this member in. The count keeps the cause of the pass.
#[test]
fn the_collection_a_name_made_again_took_the_place_of_is_announced_as_dropped() {
    let w = world();
    let (m, _d) = member_plain(&[&w.first]);
    window(&m, std::slice::from_ref(&w.bind_first));
    assert_eq!(physical_served(&m), FIRST, "premise: the flip is visible");
    // Another member holds the flip and the drop above it, and makes the name again.
    let (x, _dx) = member_plain(&[&w.first]);
    window(&x, &[w.bind_first.clone(), w.drop.clone()]);
    x.advance_clock_past(&w.drop.stamp);
    std::thread::sleep(Duration::from_millis(5));
    x.create_collection(DB, "orders").expect("the name is made again");
    let again = everything(&x)
        .into_iter()
        .filter(|e| e.kind == OpKind::CreateCollection && e.stamp > w.drop.stamp)
        .max_by_key(|e| e.stamp)
        .expect("the recreation is in the maker's oplog");
    // This member is told of the recreation and not of the drop below it.
    let mut rx = m.subscribe_buried();
    window(&m, std::slice::from_ref(&again));
    assert_ne!(physical_served(&m), FIRST, "premise: the recreation serves the name here");
    let heard = notices(&mut rx);
    let told = heard.iter().find(|n| n.name == FIRST).expect("the stage's burial is announced");
    assert_eq!(told.cause, crate::BuryCause::Drop, "announced as dropped: {heard:?}");
    assert_eq!(
        m.out_buried()[0],
        ("bound_out", 2),
        "the count keeps the pass's cause: the identity at the flip and the stage at the recreation: {:?}",
        m.out_buried()
    );
}

#[test]
fn a_flip_that_fails_after_its_pass_announces_nothing_and_the_redelivery_announces_once() {
    let w = world();
    let (m, _d) = member_with_vectors(&[&w.first]);
    let mut rx = m.subscribe_buried();
    let passes = crate::sync::race_hooks::settle_passes();
    crate::sync::race_hooks::fail_after_the_next_settle();
    let attempt = try_window(&m, std::slice::from_ref(&w.bind_first));
    assert!(attempt.is_err(), "premise: the transaction failed: {attempt:?}");
    assert_eq!(
        crate::sync::race_hooks::settle_passes(),
        passes + 1,
        "premise: the pass ran, and buried, before it failed"
    );
    assert_eq!(physical_served(&m), "orders", "premise: nothing of the binding was committed");
    assert!(
        m.get_collection(DB, &vector_meta::shadow_name("orders")).is_ok(),
        "premise: the shadow stands, so no burial landed"
    );
    assert!(notices(&mut rx).is_empty(), "an aborted transaction announces nothing");
    window(&m, std::slice::from_ref(&w.bind_first));
    assert_eq!(physical_served(&m), FIRST, "the redelivery made the binding visible");
    assert_eq!(
        notices(&mut rx),
        [named(DB, "orders", &[orders_id(), shadow_id()], crate::BuryCause::BoundOut)],
        "and announces its burial once"
    );
}

// -- Test 14: a stream ends at the flip ---------------------------------------------------------------------------------------------

/// What a stream said, in order, until it was quiet for `quiet` or ended with the invalidation of a burial: the schema changes it carried on
/// the way (kind, collection, stamp), and whether the invalidation came. Anything else it says is a failure of the test.
async fn until_a_burial(
    stream: &mut crate::ChangeStream,
    engine: &Engine,
    quiet: Duration,
) -> (Vec<(OpKind, CollectionId, Stamp)>, Option<InvalidateReason>) {
    let mut passed = Vec::new();
    loop {
        match tokio::time::timeout(quiet, stream.next(engine)).await {
            Err(_) | Ok(None) => return (passed, None),
            Ok(Some(ChangeEvent::Change { entry, .. })) if !entry.kind.is_document() => {
                passed.push((entry.kind, entry.collection, entry.stamp));
            }
            Ok(Some(ChangeEvent::Invalidate { reason })) => {
                return (passed, Some(reason));
            }
            Ok(other) => panic!("the stream said something else: {other:?}"),
        }
    }
}

/// A collection stream on a bound-out physical yields exactly ONE event (`CollectionReplaced`)
/// and ends, never yielding a raw `BindCollection` entry. A second flip ends the previous stage's
/// stream with `CollectionReplaced`, and a logical drop ends the visible stage's stream with
/// `CollectionDropped`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_collection_stream_on_the_bound_out_physical_ends_at_the_flip_and_one_on_the_visible_stage_goes_on()
 {
    let w = world();
    let (m, _d) = member_plain(&[&w.first, &w.second]);
    let mut on_identity = m
        .watch(WatchScope::Collection(orders_id()), WatchOptions::default())
        .expect("a stream opens on the identity");
    let mut on_first = m
        .watch(WatchScope::Collection(CollectionId::derive(DB, FIRST)), WatchOptions::default())
        .expect("a stream opens on the first stage");
    window(&m, std::slice::from_ref(&w.bind_first));
    assert_eq!(physical_served(&m), FIRST, "premise: the binding is visible");
    assert!(m.get_collection(DB, "orders").is_err(), "premise: the identity is buried");

    let (passed, ended) = until_a_burial(&mut on_identity, &m, Duration::from_secs(3)).await;
    assert_eq!(
        ended,
        Some(InvalidateReason::CollectionReplaced),
        "the stream of the physical the flip buried ends with CollectionReplaced"
    );
    assert!(
        passed.is_empty(),
        "no raw BindCollection or other event is yielded before CollectionReplaced: {passed:?}"
    );
    let after = tokio::time::timeout(Duration::from_secs(3), on_identity.next(&m)).await;
    assert!(
        matches!(after, Ok(None)),
        "the stream is over once it has ended, and says nothing more: {after:?}"
    );
    // control: the stage the flip made visible was not buried, so its stream is still open and has nothing to say
    let (passed, ended) = until_a_burial(&mut on_first, &m, Duration::from_millis(300)).await;
    assert_eq!(ended, None, "the stream of the visible stage went on");
    assert!(passed.is_empty(), "and carried nothing the flip did not mean for it: {passed:?}");

    // Second flip: FIRST is now bound out by SECOND -> CollectionReplaced.
    let mut on_second = m
        .watch(WatchScope::Collection(CollectionId::derive(DB, SECOND)), WatchOptions::default())
        .expect("a stream opens on the second stage");
    window(&m, std::slice::from_ref(&w.bind_second));
    assert_eq!(physical_served(&m), SECOND, "premise: second binding is visible");
    let (passed, ended) = until_a_burial(&mut on_first, &m, Duration::from_secs(3)).await;
    assert_eq!(ended, Some(InvalidateReason::CollectionReplaced));
    assert!(passed.is_empty(), "no raw BindCollection on second flip: {passed:?}");

    // Logical drop: SECOND is buried by a drop -> CollectionDropped (not CollectionReplaced).
    window(&m, std::slice::from_ref(&w.drop));
    let (passed, ended) = until_a_burial(&mut on_second, &m, Duration::from_secs(3)).await;
    assert_eq!(ended, Some(InvalidateReason::CollectionDropped));
    assert!(passed.is_empty(), "no raw event before drop invalidation: {passed:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lagged_collection_stream_on_a_bound_out_physical_still_ends_with_collection_replaced() {
    let w = world();
    let (m, _d) = member_plain(&[&w.first]);
    let mut on_identity = m
        .watch(WatchScope::Collection(orders_id()), WatchOptions::default())
        .expect("a stream opens on the identity");
    window(&m, std::slice::from_ref(&w.bind_first));
    for i in 0..2_000u64 {
        m.send_buried_for_test(vec![BuriedCollection {
            db: "other".into(),
            name: format!("c{i}"),
            ids: vec![CollectionId(1_000_000 + i)],
            cause: crate::BuryCause::Drop,
        }]);
    }
    let (passed, ended) = until_a_burial(&mut on_identity, &m, Duration::from_secs(3)).await;
    assert_eq!(ended, Some(InvalidateReason::CollectionReplaced));
    assert!(passed.is_empty(), "{passed:?}");
}

/// The burial of a flip mints no entry, so a notice ends the stream of the physical that was bound out. It goes out after
/// the flush, as the entries the commit publishes do: a crash before it takes the flip back, and the stream was not ended
/// by it (ADR-303).
#[test]
fn a_stream_is_told_of_a_flip_only_once_it_is_flushed() {
    use crate::engine::{DurabilityClass, barrier_hooks};
    let w = world();
    let (m, d) = member_plain(&[&w.first]);
    let m = std::sync::Arc::new(m);
    m.set_durability(DurabilityClass::Coalesced, Duration::from_millis(50));
    let mut stream = m
        .watch(WatchScope::Collection(orders_id()), WatchOptions::default())
        .expect("a stream opens on the identity");
    let (notices, entries) = (m.subscribe_buried(), m.subscribe());
    let told = move || (notices.len(), entries.len());
    let before_the_flush = std::rc::Rc::new(std::cell::RefCell::new(None));
    let to = std::rc::Rc::clone(&before_the_flush);
    let path = d.path().join("kimmy.redb");
    // Another writer is queued, as on any busy member, so the flip shares a flush.
    let queued = m.enter_active_writer();
    let seen = std::rc::Rc::new(told);
    let look = std::rc::Rc::clone(&seen);
    barrier_hooks::at(barrier_hooks::Point::Released, move || {
        let there = tempfile::tempdir().unwrap();
        std::fs::copy(&path, there.path().join("kimmy.redb")).unwrap();
        let crashed = Engine::open(&there.path().join("kimmy.redb")).unwrap();
        *to.borrow_mut() = Some((look(), crashed.get_collection(DB, "orders").is_ok()));
    });
    window(&m, std::slice::from_ref(&w.bind_first));
    drop(queued);
    let (told, stands_after_a_crash) = before_the_flush.take().expect("premise: it shared a flush");
    assert!(stands_after_a_crash, "premise: a crash there takes the flip back");
    assert_eq!(told, (0, 0), "CLAIM: nobody was told of it yet");
    assert_eq!(seen().0, 1, "and once it is flushed the notice is out");
    let runtime = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
    let (_, ended) = runtime.block_on(until_a_burial(&mut stream, &m, Duration::from_secs(5)));
    assert_eq!(ended, Some(InvalidateReason::CollectionReplaced));
}

/// What a stream made of its log between the landing of a schema change and its flush ([`read_beside`]).
struct ReadBeside {
    /// The collections of the document events it delivered.
    delivered: Vec<CollectionId>,
    ended: Option<InvalidateReason>,
    /// Whether a crash there still holds what the schema change took.
    stands_after_a_crash: bool,
    /// The same, of a stream opened on the crashed store from the token the first held then.
    after_the_crash: Vec<CollectionId>,
}

async fn all_it_has(
    engine: &Engine,
    stream: &mut crate::ChangeStream,
) -> (Vec<CollectionId>, Option<InvalidateReason>) {
    let mut documents = Vec::new();
    loop {
        match tokio::time::timeout(Duration::from_millis(200), stream.next(engine)).await {
            Err(_) | Ok(None) => return (documents, None),
            Ok(Some(ChangeEvent::Change { entry, .. })) if entry.kind.is_document() => {
                documents.push(entry.collection);
            }
            Ok(Some(ChangeEvent::Invalidate { reason })) => return (documents, Some(reason)),
            Ok(_) => {}
        }
    }
}

/// Open a stream of `scope`, write what `before` writes, flushed and not read yet, land `change` beside a queued writer,
/// and let the stream read between that landing and its flush. `staged`: the member holds a stage of orders, for a swap to
/// bind; with one, a drop of the name is the register's, and flushed by itself.
fn read_beside(
    staged: bool,
    scope: WatchScope,
    before: impl FnOnce(&Engine),
    change: impl FnOnce(&Engine, &World),
) -> ReadBeside {
    use crate::engine::{DurabilityClass, barrier_hooks};
    let w = world();
    let (m, d) = if staged { member_plain(&[&w.first]) } else { member_plain(&[]) };
    let m = std::sync::Arc::new(m);
    m.create_collection(DB, "other").unwrap();
    m.set_durability(DurabilityClass::Coalesced, Duration::from_millis(5));
    let mut stream = m.watch(scope.clone(), WatchOptions::default()).unwrap();
    before(&m);
    let out = std::rc::Rc::new(std::cell::RefCell::new(None));
    let to = std::rc::Rc::clone(&out);
    let engine = std::sync::Arc::clone(&m);
    let path = d.path().join("kimmy.redb");
    let queued = m.enter_active_writer();
    barrier_hooks::at(barrier_hooks::Point::Released, move || {
        let there = tempfile::tempdir().unwrap();
        std::fs::copy(&path, there.path().join("kimmy.redb")).unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
        let (delivered, ended) = runtime.block_on(all_it_has(&engine, &mut stream));
        let crashed = Engine::open(&there.path().join("kimmy.redb")).unwrap();
        let after_the_crash = stream.resume_token().map_or(Vec::new(), |token| {
            let options = WatchOptions { resume_after: Some(token), ..Default::default() };
            let mut again = crashed.watch(scope, options).unwrap();
            runtime.block_on(all_it_has(&crashed, &mut again)).0
        });
        *to.borrow_mut() = Some(ReadBeside {
            delivered,
            ended,
            stands_after_a_crash: crashed.get_collection(DB, "orders").is_ok(),
            after_the_crash,
        });
    });
    change(&m, &w);
    drop(queued);
    out.borrow_mut().take().expect("premise: the change shared a flush")
}

/// e, in orders, and f, in another collection, are flushed; a drop of orders, or a swap over it, has landed and is not. A
/// database or cluster stream that passed over e for it, and delivered f, would hold a token that covers e, and a crash
/// that takes the schema change back leaves e in a standing collection, never sent (ADR-303).
#[test]
fn a_schema_change_that_is_not_flushed_hides_no_flushed_event() {
    let other = CollectionId::derive(DB, "other");
    let e_and_f = |m: &Engine| {
        m.insert(&m.get_collection(DB, "orders").unwrap(), doc! { "_id": 2, "text": "e" }).unwrap();
        m.insert(&m.get_collection(DB, "other").unwrap(), doc! { "_id": 1, "text": "f" }).unwrap();
    };
    type Change = (&'static str, bool, fn(&Engine, &World));
    let changes: [Change; 2] = [
        ("a drop", false, |m, _| {
            m.drop_collection(DB, "orders").unwrap();
        }),
        ("a swap", true, |m, w| {
            window(m, std::slice::from_ref(&w.bind_first));
        }),
    ];
    for scope in [WatchScope::Database(DB.into()), WatchScope::Cluster] {
        for (what, staged, change) in changes {
            let seen = read_beside(staged, scope.clone(), e_and_f, change);
            assert!(seen.stands_after_a_crash, "premise: a crash takes {what} back");
            assert_eq!(seen.delivered, vec![orders_id(), other], "CLAIM: {what}: e, then f");
            assert!(seen.after_the_crash.is_empty(), "each once: {:?}", seen.after_the_crash);
        }
    }
}

/// A stream that missed notices looks for its collection itself, and is not ended by a swap that is not flushed.
#[test]
fn a_stream_that_missed_notices_is_not_ended_by_a_swap_that_is_not_flushed() {
    let miss = |m: &Engine| {
        for i in 0..2_000u64 {
            m.send_buried_for_test(vec![BuriedCollection {
                db: "zzz".into(),
                name: format!("c{i}"),
                ids: vec![CollectionId(1_000_000 + i)],
                cause: crate::BuryCause::Drop,
            }]);
        }
    };
    let seen = read_beside(true, WatchScope::Collection(orders_id()), miss, |m, w| {
        window(m, std::slice::from_ref(&w.bind_first));
    });
    assert!(seen.stands_after_a_crash, "premise");
    assert_eq!(seen.ended, None, "CLAIM: not ended by what is not flushed");
}

/// Whoever opens a stream finds the collection of its name in flushed state, as the stream reads all else: beside a swap
/// that is not flushed the name is still the collection the swap replaces, whose changes are told, and nothing of what was
/// staged is told as changes of the name.
#[test]
fn a_stream_opened_beside_a_swap_that_is_not_flushed_is_of_the_name_before_it() {
    use crate::engine::{DurabilityClass, barrier_hooks};
    let w = world();
    let (m, _d) = member_plain(&[&w.first]);
    m.insert(&m.get_collection(DB, FIRST).unwrap(), doc! { "_id": 1, "text": "staged" }).unwrap();
    let m = std::sync::Arc::new(m);
    m.set_durability(DurabilityClass::Coalesced, Duration::from_millis(5));
    let queued = m.enter_active_writer();
    let out = std::rc::Rc::new(std::cell::RefCell::new(None));
    let to = std::rc::Rc::clone(&out);
    let engine = std::sync::Arc::clone(&m);
    barrier_hooks::at(barrier_hooks::Point::Released, move || {
        let newest = engine.resolve(DB, "orders").unwrap().meta.id;
        let on = engine.flushed_resolve(DB, "orders").unwrap().meta.id;
        let mut stream = engine.watch(WatchScope::Collection(on), from_the_start()).unwrap();
        *to.borrow_mut() =
            Some((newest, on, one_thread().block_on(all_it_has(&engine, &mut stream))));
    });
    window(&m, std::slice::from_ref(&w.bind_first));
    drop(queued);
    let (newest, on, told) = out.borrow_mut().take().expect("premise: it shared a flush");
    assert_eq!(newest, CollectionId::derive(DB, FIRST), "premise: the swap has landed");
    assert_eq!(on, orders_id(), "CLAIM: the name is the collection before the swap");
    assert_eq!(told, (vec![orders_id()], None), "CLAIM: its own change is told, and no staged one");
}

/// The same where the swap's commit is its own flush, and takes an earlier landing to the disk with it: it is visible a
/// moment before it is counted as flushed, and a stream opened then waits that moment.
#[test]
fn a_stream_opened_as_a_swap_becomes_visible_tells_nothing_that_was_staged() {
    use crate::engine::{DurabilityClass, WriterHolder, barrier_hooks};
    let w = world();
    let (m, _d) = member_plain(&[&w.first]);
    m.insert(&m.get_collection(DB, FIRST).unwrap(), doc! { "_id": 1, "text": "staged" }).unwrap();
    let m = std::sync::Arc::new(m);
    m.set_durability(DurabilityClass::Coalesced, Duration::from_millis(5));
    let out = std::sync::Arc::new(parking_lot::Mutex::new(None));
    let (to, engine) = (std::sync::Arc::clone(&out), std::sync::Arc::clone(&m));
    let bind = w.bind_first.clone();
    // Kept for the length of the test process: the hook lets the queued writer go, and must own what it borrows.
    let kept: &'static std::sync::Arc<Engine> = Box::leak(Box::new(std::sync::Arc::clone(&m)));
    let queued = kept.enter_active_writer();
    barrier_hooks::at(barrier_hooks::Point::Released, move || {
        // This one has landed and is not flushed. Nobody else is queued from here, so the swap is its own flush.
        drop(queued);
        let (to, beside) = (std::sync::Arc::clone(&to), std::sync::Arc::clone(&engine));
        barrier_hooks::at(barrier_hooks::Point::VisibleNotCounted, move || {
            // On another thread: this one holds the writer.
            let opened = std::thread::spawn(move || {
                let newest = beside.resolve(DB, "orders").unwrap().meta.id;
                let on = beside.flushed_resolve(DB, "orders").unwrap().meta.id;
                (newest, on, beside.watch(WatchScope::Collection(on), from_the_start()).unwrap())
            });
            std::thread::sleep(Duration::from_millis(50));
            *to.lock() = Some((opened.is_finished(), opened));
        });
        window(&engine, std::slice::from_ref(&bind));
    });
    let txn = m.begin_write(WriterHolder::Write).unwrap();
    txn.open_table(crate::tables::META).unwrap().insert("test", [1].as_slice()).unwrap();
    txn.commit().unwrap();
    let (answered, opened) = out.lock().take().expect("premise: the swap flushed itself");
    assert!(!answered, "CLAIM: no stream is opened between the two");
    let (newest, on, mut stream) = opened.join().unwrap();
    assert_eq!(newest, CollectionId::derive(DB, FIRST), "premise: the swap is visible");
    assert_eq!(on, newest, "CLAIM: and what a stream is opened on, once it is flushed");
    let (told, _) = one_thread().block_on(all_it_has(&m, &mut stream));
    assert!(!told.contains(&newest), "CLAIM: nothing that was staged is told: {told:?}");
}

/// Opening a stream waits for no writer, whatever has landed and is not flushed: here a drop of another collection, with
/// the writer held since.
#[test]
fn a_stream_opens_while_the_writer_is_held_and_a_drop_is_not_flushed() {
    use crate::engine::{DurabilityClass, WriterHolder, barrier_hooks};
    let (m, _d) = member_plain(&[]);
    m.create_collection(DB, "other").unwrap();
    let m = std::sync::Arc::new(m);
    m.set_durability(DurabilityClass::Coalesced, Duration::from_millis(5));
    let queued = m.enter_active_writer();
    let engine = std::sync::Arc::clone(&m);
    let ran = std::rc::Rc::new(std::cell::Cell::new(false));
    let to = std::rc::Rc::clone(&ran);
    barrier_hooks::at(barrier_hooks::Point::Released, move || {
        let (held, is_held) = std::sync::mpsc::channel();
        let (let_go, asked) = std::sync::mpsc::channel::<()>();
        let holder = std::thread::spawn({
            let engine = std::sync::Arc::clone(&engine);
            move || {
                let txn = engine.begin_write(WriterHolder::IndexBuild).unwrap();
                held.send(()).unwrap();
                let opened_first = asked.recv_timeout(Duration::from_secs(20)).is_ok();
                txn.abort().unwrap();
                opened_first
            }
        });
        is_held.recv().unwrap();
        assert!(engine.get_collection(DB, "orders").is_err(), "premise: the drop has landed");
        let other = engine.flushed_resolve(DB, "other").unwrap().meta.id;
        engine.watch(WatchScope::Collection(other), WatchOptions::default()).unwrap();
        let_go.send(()).ok();
        assert!(holder.join().unwrap(), "CLAIM: it opened while the writer was held");
        to.set(true);
    });
    m.drop_collection(DB, "orders").unwrap();
    drop(queued);
    assert!(ran.get(), "premise: the drop shared a flush");
}

fn from_the_start() -> WatchOptions {
    WatchOptions { start_at: Some(kimmy_core::Hlc::ZERO), ..Default::default() }
}

fn one_thread() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap()
}

/// A database or cluster stream keeps what it read of a collection until the register moves, which it does when a swap
/// lands. What it reads between that and the flush is of the state before the swap, so it is not kept: a stream that kept
/// it would pass over every later write of the name.
#[test]
fn what_a_stream_reads_before_a_swap_is_flushed_is_not_kept() {
    use crate::engine::{DurabilityClass, barrier_hooks};
    let runtime = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
    let first = CollectionId::derive(DB, FIRST);
    for scope in [WatchScope::Database(DB.into()), WatchScope::Cluster] {
        let w = world();
        // No collection of the name: a swap that buries one also sends a notice after its flush, which moves the register
        // once more and would hide what is kept here.
        let (m, _d) = engine();
        window(&m, std::slice::from_ref(&w.first));
        let m = std::sync::Arc::new(m);
        m.set_durability(DurabilityClass::Coalesced, Duration::from_millis(5));
        let mut stream = m.watch(scope.clone(), WatchOptions::default()).unwrap();
        m.insert(&m.get_collection(DB, FIRST).unwrap(), doc! { "_id": 1, "text": "staged" })
            .unwrap();
        let out = std::rc::Rc::new(std::cell::RefCell::new(None));
        let to = std::rc::Rc::clone(&out);
        let engine = std::sync::Arc::clone(&m);
        let queued = m.enter_active_writer();
        barrier_hooks::at(barrier_hooks::Point::Released, move || {
            let runtime =
                tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
            let told = runtime.block_on(all_it_has(&engine, &mut stream));
            *to.borrow_mut() = Some((stream, told));
        });
        window(&m, std::slice::from_ref(&w.bind_first));
        drop(queued);
        let (mut stream, told) = out.borrow_mut().take().expect("premise: it shared a flush");
        assert_eq!(told, (Vec::new(), None), "premise: it passed over what was staged");
        let orders = m.resolve(DB, "orders").unwrap().meta;
        assert_eq!(orders.id, first, "premise: the name answers from the stage");
        // Stamped above the binding, which is ahead of the clock.
        m.insert(&orders, doc! { "_id": 2, "text": "after the swap" }).unwrap();
        let (told, ended) = runtime.block_on(all_it_has(&m, &mut stream));
        assert_eq!((told, ended), (vec![first], None), "CLAIM: {scope:?}: the later write is told");
    }
}
