//! Staging traffic is never delivered (ADR-272, decision 10). A database or cluster stream delivers an entry of a
//! hidden physical collection (a stage, a recreation's physical) only where that physical is the one its name answers
//! from on this member, and the entry is stamped above the event that made it so. A stage being filled, a stage that
//! lost and an abandoned one say nothing; nor do a binding and an abandon, which are the register's own entries and no
//! change; nor does the collection a binding replaced, once it is buried. A collection stream opened on a bound stage
//! begins above the binding, and a token at or below the binding is refused.
//!
//! Every "nothing" is read up to a sentinel: a write delivered after the thing that must not be, on the same stream, so
//! that silence is read as silence and not as a stream that would have delivered nothing anyway.

use std::time::Duration;

use bson::doc;
use kimmy_core::{
    CollectionBind, CollectionId, DocId, Hlc, MergePolicy, OpKind, OplogEntry, ResumeToken, Stamp,
};

use crate::gone_arm_guard_tests::{engine, everything, window};
use crate::{
    ChangeEvent, ChangeStream, Engine, StorageError, WatchOptions, WatchScope, physical_now_ms,
};

const DB: &str = "app";
/// The stage the tests bind.
const FIRST: &str = "orders.__stg.f1";
/// A stage that is never bound.
const SECOND: &str = "orders.__stg.f2";

type Seen = Vec<(OpKind, CollectionId, Option<DocId>)>;

fn later() {
    std::thread::sleep(Duration::from_millis(3));
}

fn id(name: &str) -> CollectionId {
    CollectionId::derive(DB, name)
}

fn text(id: &str) -> Option<DocId> {
    Some(DocId::String(id.into()))
}

fn scopes() -> [WatchScope; 2] {
    [WatchScope::Database(DB.into()), WatchScope::Cluster]
}

fn tail(e: &Engine, scope: &WatchScope) -> ChangeStream {
    e.watch(scope.clone(), WatchOptions::default()).expect("a stream opens")
}

fn from_start(e: &Engine, scope: &WatchScope) -> ChangeStream {
    e.watch(scope.clone(), WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() })
        .expect("a stream opens from the start")
}

/// What `stream` says before the write of `_id` `sentinel`, which must come: each event's kind, collection and `_id`.
async fn before(stream: &mut ChangeStream, e: &Engine, sentinel: &str) -> Seen {
    let mut seen = Vec::new();
    loop {
        let event = tokio::time::timeout(Duration::from_secs(5), stream.next(e))
            .await
            .unwrap_or_else(|_| panic!("the sentinel {sentinel} never came; before it: {seen:?}"))
            .expect("the stream goes on");
        match event {
            ChangeEvent::Change { entry, .. } => {
                if entry.doc_id == text(sentinel) {
                    return seen;
                }
                seen.push((entry.kind, entry.collection, entry.doc_id.clone()));
            }
            ChangeEvent::Invalidate { reason } => {
                panic!("the stream ended ({reason:?}) after {seen:?}")
            }
        }
    }
}

/// A write of `_id` `doc_id` to whatever `name` answers from on `e`.
fn write_to_name(e: &Engine, name: &str, doc_id: &str) {
    let served = e.resolve(DB, name).expect("the name resolves");
    e.insert(&served.meta, doc! { "_id": doc_id }).expect("the write lands");
}

/// A member holding `other`, and with `identity` the collection `orders` with one document.
fn member(identity: bool) -> (Engine, tempfile::TempDir) {
    let (m, dir) = engine();
    m.create_collection(DB, "other").expect("other is created");
    if identity {
        let orders = m.create_collection(DB, "orders").expect("the identity is created");
        m.insert(&orders, doc! { "_id": "old" }).expect("the identity takes a document");
    }
    (m, dir)
}

/// The peer whose stages of `orders` the member pulls, and whose bindings it applies.
struct Author {
    e: Engine,
    _dir: tempfile::TempDir,
}

impl Author {
    fn new() -> Self {
        let (e, _dir) = engine();
        Author { e, _dir }
    }

    /// The stage `stage`, made here and filled with `_id` 1 and 2: its creation and the two writes, in order.
    fn filled(&self, stage: &str) -> Vec<OplogEntry> {
        self.e
            .create_stage(DB, stage, MergePolicy::Document, Hlc::new(physical_now_ms() + 60_000, 0))
            .expect("the stage is created");
        let made = self.e.get_collection(DB, stage).expect("the stage stands");
        later();
        self.e.insert(&made, doc! { "_id": 1 }).expect("a staged write");
        self.e.insert(&made, doc! { "_id": 2 }).expect("a staged write");
        let staged: Vec<OplogEntry> =
            everything(&self.e).into_iter().filter(|entry| entry.collection == id(stage)).collect();
        assert_eq!(staged.len(), 3, "premise: the stage's creation and its two writes");
        staged
    }

    /// A binding of `stage` to `orders` under this author's origin, stamped above everything `on` holds; the caller
    /// waits [`later`] before anything that must be stamped above it.
    fn bind(&self, stage: &str, on: &Engine) -> OplogEntry {
        let held =
            everything(on).into_iter().map(|entry| entry.stamp.hlc.wall_ms).max().unwrap_or(0);
        let wall = held.max(physical_now_ms()) + 1;
        OplogEntry {
            stamp: Stamp::new(Hlc::new(wall, 0), self.e.node_id(), self.e.epoch()),
            kind: OpKind::BindCollection,
            collection: id("orders"),
            doc_id: None,
            body: Some(
                bson::serialize_to_vec(&CollectionBind {
                    db: DB.into(),
                    name: "orders".into(),
                    physical: stage.into(),
                })
                .expect("the binding encodes"),
            ),
            meta: None,
        }
    }
}

/// `stage`, filled by `author`, pulled by `m` and bound there: what the binding is.
fn bound(author: &Author, m: &Engine, stage: &str) -> (Vec<OplogEntry>, OplogEntry) {
    let staged = author.filled(stage);
    window(m, &staged);
    let bind = author.bind(stage, m);
    window(m, std::slice::from_ref(&bind));
    assert_eq!(m.resolve(DB, "orders").unwrap().physical, stage, "premise: the binding is visible");
    later();
    (staged, bind)
}

// -- A stage being filled ---------------------------------------------------------------------------------------------

/// A stage being filled says nothing on a stream of `scope`, on the member that writes it and on one that pulls it. The
/// sentinel is a write to the name, which the identity serves.
async fn a_stage_being_filled_says_nothing(scope: WatchScope) {
    let (m, _d) = member(true);
    let mut stream = tail(&m, &scope);

    // The writer: the stage made and filled here.
    let stage = m
        .create_stage(DB, FIRST, MergePolicy::Document, Hlc::new(physical_now_ms() + 60_000, 0))
        .expect("the stage is created");
    m.insert(&stage, doc! { "_id": 1 }).expect("a staged write");
    m.insert(&stage, doc! { "_id": 2 }).expect("a staged write");
    write_to_name(&m, "orders", "s1");
    assert_eq!(
        before(&mut stream, &m, "s1").await,
        [],
        "{scope:?}: the writer's staged rows were delivered"
    );

    // A replica: another member's stage pulled here.
    let author = Author::new();
    window(&m, &author.filled(SECOND));
    write_to_name(&m, "orders", "s2");
    assert_eq!(
        before(&mut stream, &m, "s2").await,
        [],
        "{scope:?}: the pulled staged rows were delivered"
    );
}

#[tokio::test]
async fn a_database_stream_open_during_a_fill_delivers_no_staged_row() {
    a_stage_being_filled_says_nothing(WatchScope::Database(DB.into())).await;
}

#[tokio::test]
async fn a_cluster_stream_open_during_a_fill_delivers_no_staged_row() {
    a_stage_being_filled_says_nothing(WatchScope::Cluster).await;
}

// -- The flip ---------------------------------------------------------------------------------------------------------

/// After the flip a stream open across it delivers a write to the name made after the flip, and nothing stamped at or
/// below the binding: not the stage's creation or its staged writes, though it reads them only after the binding, not
/// the binding, and not the write to the collection the binding replaced. Nothing is awaited between them, so the
/// stream reads all of it after the flip.
#[tokio::test]
async fn after_the_flip_an_open_stream_delivers_writes_to_the_name_and_nothing_at_or_below_the_binding()
 {
    let (m, _d) = member(true);
    let author = Author::new();
    let mut streams: Vec<ChangeStream> = scopes().iter().map(|scope| tail(&m, scope)).collect();
    write_to_name(&m, "orders", "before");
    bound(&author, &m, FIRST);
    write_to_name(&m, "orders", "after");
    m.insert(&m.get_collection(DB, "other").unwrap(), doc! { "_id": "s1" }).unwrap();
    for (scope, stream) in scopes().iter().zip(&mut streams) {
        assert_eq!(
            before(stream, &m, "s1").await,
            [(OpKind::Insert, id(FIRST), text("after"))],
            "{scope:?}: the write to the name after the flip, and nothing else"
        );
    }
}

/// A name that had no collection before its `$out`, so that the binding buries nothing and no burial notice says the
/// stage became visible: a stream that read the staged rows before the binding delivers only the write after it, in
/// the reads after the binding, and never the binding.
#[tokio::test]
async fn an_out_into_a_new_name_delivers_only_the_writes_made_after_its_binding() {
    let (m, _d) = member(false);
    let author = Author::new();
    let mut streams: Vec<ChangeStream> = scopes().iter().map(|scope| tail(&m, scope)).collect();
    let staged = author.filled(FIRST);
    window(&m, &staged);
    m.insert(&m.get_collection(DB, "other").unwrap(), doc! { "_id": "s0" }).unwrap();
    for (scope, stream) in scopes().iter().zip(&mut streams) {
        assert_eq!(before(stream, &m, "s0").await, [], "{scope:?}: the staged rows were delivered");
    }
    let bind = author.bind(FIRST, &m);
    window(&m, std::slice::from_ref(&bind));
    assert_eq!(m.resolve(DB, "orders").unwrap().physical, FIRST, "premise: the binding is visible");
    later();
    write_to_name(&m, "orders", "after");
    m.insert(&m.get_collection(DB, "other").unwrap(), doc! { "_id": "s1" }).unwrap();
    for (scope, stream) in scopes().iter().zip(&mut streams) {
        assert_eq!(
            before(stream, &m, "s1").await,
            [(OpKind::Insert, id(FIRST), text("after"))],
            "{scope:?}: the write after the binding, and nothing else"
        );
    }
}

/// A stage of a name that had no collection, abandoned by its writer, says nothing, its abandon included.
#[tokio::test]
async fn a_new_name_s_abandoned_stage_says_nothing() {
    let (m, _d) = member(false);
    let author = Author::new();
    let mut streams: Vec<ChangeStream> = scopes().iter().map(|scope| tail(&m, scope)).collect();
    window(&m, &author.filled(SECOND));
    assert!(
        author.e.abandon_stage_of_this_origin(DB, SECOND, &|| true).expect("the abandon is minted"),
        "premise: the author abandons the stage"
    );
    let abandon: Vec<OplogEntry> = everything(&author.e)
        .into_iter()
        .filter(|entry| entry.kind == OpKind::AbandonStage)
        .collect();
    window(&m, &abandon);
    assert!(m.get_collection(DB, SECOND).is_err(), "premise: the abandon buried the stage here");
    m.insert(&m.get_collection(DB, "other").unwrap(), doc! { "_id": "s1" }).unwrap();
    for (scope, stream) in scopes().iter().zip(&mut streams) {
        assert_eq!(
            before(stream, &m, "s1").await,
            [],
            "{scope:?}: the stage or its abandon was delivered"
        );
    }
}

// -- A collection stream on a bound stage -----------------------------------------------------------------------------

/// A collection stream opened from the start on the stage a name is bound to begins above the binding: its first event
/// is the first write above it, though the stage holds its creation and two writes below it.
#[tokio::test]
async fn a_collection_stream_opened_from_the_start_on_a_bound_stage_begins_above_the_binding() {
    let (m, _d) = member(true);
    let author = Author::new();
    bound(&author, &m, FIRST);
    let mut stream = from_start(&m, &WatchScope::Collection(id(FIRST)));
    write_to_name(&m, "orders", "after");
    write_to_name(&m, "orders", "s1");
    assert_eq!(
        before(&mut stream, &m, "s1").await,
        [(OpKind::Insert, id(FIRST), text("after"))],
        "the first event is above the binding"
    );
}

/// A token at or below the binding is refused on a stream of the bound stage, as a token from before a drop is: what
/// the stage held then was never the name's. A token above it resumes.
#[tokio::test]
async fn a_token_at_or_below_the_binding_is_refused_on_the_bound_stage() {
    let (m, _d) = member(true);
    let author = Author::new();
    let (staged, bind) = bound(&author, &m, FIRST);
    for (what, stamp) in [("a staged write", staged[2].stamp), ("the binding", bind.stamp)] {
        let opened = m.watch(
            WatchScope::Collection(id(FIRST)),
            WatchOptions {
                resume_after: Some(ResumeToken::from_stamp(stamp)),
                ..Default::default()
            },
        );
        assert!(
            matches!(opened, Err(StorageError::Core(kimmy_core::Error::ResumeTokenExpired))),
            "a token at {what} is refused: {:?}",
            opened.map(|_| ())
        );
    }
    // control: a token above the binding, the stream's own
    let mut stream = tail(&m, &WatchScope::Collection(id(FIRST)));
    write_to_name(&m, "orders", "after");
    write_to_name(&m, "orders", "s1");
    let token = match stream.next(&m).await.expect("the stream goes on") {
        ChangeEvent::Change { entry, token, .. } if entry.doc_id == text("after") => token,
        other => panic!("the stream said something else first: {other:?}"),
    };
    let mut resumed = m
        .watch(
            WatchScope::Collection(id(FIRST)),
            WatchOptions { resume_after: Some(token), ..Default::default() },
        )
        .expect("a token above the binding resumes");
    assert_eq!(before(&mut resumed, &m, "s1").await, [], "and resumes just after it");
}

// -- A stage that never serves the name -------------------------------------------------------------------------------

/// A stage that never serves its name says nothing on either scope: filled while another stage serves the name (its
/// writes are stamped above that stage's binding), then abandoned and buried, its abandon included; a replay from the
/// start opened after it has nothing of it either. Each sentinel is a write to the name, which the bound stage serves.
#[tokio::test]
async fn an_orphaned_stage_s_rows_are_never_delivered() {
    let (m, _d) = member(true);
    let author = Author::new();
    bound(&author, &m, FIRST);
    let mut streams: Vec<ChangeStream> = scopes().iter().map(|scope| tail(&m, scope)).collect();

    window(&m, &author.filled(SECOND));
    write_to_name(&m, "orders", "s1");
    for (scope, stream) in scopes().iter().zip(&mut streams) {
        assert_eq!(
            before(stream, &m, "s1").await,
            [],
            "{scope:?}: the unbound stage's rows were delivered"
        );
    }

    assert!(
        author.e.abandon_stage_of_this_origin(DB, SECOND, &|| true).expect("the abandon is minted"),
        "premise: the author abandons the stage"
    );
    let abandon: Vec<OplogEntry> = everything(&author.e)
        .into_iter()
        .filter(|entry| entry.kind == OpKind::AbandonStage)
        .collect();
    assert_eq!(abandon.len(), 1, "premise: one abandon");
    window(&m, &abandon);
    assert!(m.get_collection(DB, SECOND).is_err(), "premise: the abandon buried the stage here");
    write_to_name(&m, "orders", "s2");
    for (scope, stream) in scopes().iter().zip(&mut streams) {
        assert_eq!(before(stream, &m, "s2").await, [], "{scope:?}: the abandon was delivered");
    }

    write_to_name(&m, "orders", "s3");
    for scope in scopes() {
        let mut replay = from_start(&m, &scope);
        let seen: Seen = before(&mut replay, &m, "s3")
            .await
            .into_iter()
            .filter(|(_, collection, _)| [id("orders"), id(FIRST), id(SECOND)].contains(collection))
            .collect();
        assert_eq!(
            seen,
            [(OpKind::Insert, id(FIRST), text("s1")), (OpKind::Insert, id(FIRST), text("s2"))],
            "{scope:?}: the replay holds the writes to the name above the binding and nothing else of `orders`"
        );
    }
}

// -- A late write to the collection the binding replaced --------------------------------------------------------------

/// A write to the collection a binding replaced, stamped above the binding by a member that had not met it, is applied
/// to nothing here and appended as taken and not applied; it is delivered on neither scope. The sentinel is a write to
/// the name, which the stage serves.
#[tokio::test]
async fn a_late_write_to_the_replaced_collection_is_never_delivered() {
    let (m, _d) = member(true);
    let (c, _dc) = engine();
    let orders_creation: Vec<OplogEntry> = everything(&m)
        .into_iter()
        .filter(|entry| entry.collection == id("orders") && entry.kind == OpKind::CreateCollection)
        .collect();
    window(&c, &orders_creation);
    let author = Author::new();
    let (_, bind) = bound(&author, &m, FIRST);
    let mut streams: Vec<ChangeStream> = scopes().iter().map(|scope| tail(&m, scope)).collect();

    let behind =
        c.get_collection(DB, "orders").expect("premise: the late writer still holds the identity");
    c.insert(&behind, doc! { "_id": "late" }).expect("the late write lands there");
    let late = everything(&c).into_iter().last().expect("the late write's entry");
    assert!(late.stamp > bind.stamp, "premise: the late write is stamped above the binding");
    window(&m, std::slice::from_ref(&late));
    assert!(
        m.oplog_entry(&late.stamp).unwrap().is_some(),
        "premise: the late write is appended here"
    );

    write_to_name(&m, "orders", "s1");
    for (scope, stream) in scopes().iter().zip(&mut streams) {
        assert_eq!(before(stream, &m, "s1").await, [], "{scope:?}: the late write was delivered");
    }
}

// -- Control ----------------------------------------------------------------------------------------------------------

/// A collection no swap touches is delivered as it always was, on both scopes: its creation and a write, and then its
/// drop.
#[tokio::test]
async fn a_plain_collection_s_stream_is_unchanged() {
    let (m, _d) = member(true);
    let mut streams: Vec<ChangeStream> = scopes().iter().map(|scope| tail(&m, scope)).collect();
    let fresh = m.create_collection(DB, "fresh").unwrap();
    m.insert(&fresh, doc! { "_id": "x" }).unwrap();
    write_to_name(&m, "orders", "s1");
    for (scope, stream) in scopes().iter().zip(&mut streams) {
        assert_eq!(
            before(stream, &m, "s1").await,
            [
                (OpKind::CreateCollection, id("fresh"), None),
                (OpKind::Insert, id("fresh"), text("x"))
            ],
            "{scope:?}: the plain collection's creation and write"
        );
    }
    assert!(m.drop_collection(DB, "fresh").unwrap());
    write_to_name(&m, "orders", "s2");
    for (scope, stream) in scopes().iter().zip(&mut streams) {
        assert_eq!(
            before(stream, &m, "s2").await,
            [(OpKind::DropCollection, id("fresh"), None)],
            "{scope:?}: the plain collection's drop"
        );
    }
}
