//! Guards of what a late write to a physical that has ended is judged to be, on a member that holds no collection under its id: by
//! entry (the gone arm of the replicated apply) and by a whole page. Each is a characterization of today's tree and goes green
//! first; they hold the answers still while the readers of the drop tables change.
//!
//! The worlds are built by hand: a stage made by one author, the binding of it (no product code writes one), a database's drop,
//! and writes stamped above or below them.

use bson::doc;
use kimmy_core::{
    CollectionBind, CollectionId, CollectionRef, DocId, Hlc, MergePolicy, OpKind, OplogEntry,
    Stamp, VectorRecord, VersionVector,
};
use redb::ReadableDatabase;

use crate::{Engine, PeerWindow, SnapshotProgress, SyncOutcome, WalkScope, physical_now_ms};

const DB: &str = "app";
const STAGE: &str = "orders.__stg.a1";

pub(crate) fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

pub(crate) fn everything(from: &Engine) -> Vec<OplogEntry> {
    from.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
}

pub(crate) fn window(b: &Engine, entries: &[OplogEntry]) -> SyncOutcome {
    let mut theirs = VersionVector::default();
    for entry in entries {
        theirs.observe(entry.stamp);
    }
    let mine = b.witnessed_vector().unwrap();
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
    )
    .unwrap();
    outcome
}

pub(crate) fn identity() -> CollectionId {
    CollectionId::derive(DB, "orders")
}

pub(crate) fn stage_id() -> CollectionId {
    CollectionId::derive(DB, STAGE)
}

/// One author `a` that has made the stage, and its creation.
pub(crate) struct World {
    pub(crate) a: Engine,
    pub(crate) creation: OplogEntry,
    _dir: tempfile::TempDir,
}

pub(crate) fn world() -> World {
    world_of(MergePolicy::Document)
}

/// [`world`], with a stage of `policy`.
pub(crate) fn world_of(policy: MergePolicy) -> World {
    let (a, dir) = engine();
    let deadline = Hlc::new(physical_now_ms() + 60_000, 0);
    a.create_stage(DB, STAGE, policy, deadline).unwrap();
    let creation = everything(&a)
        .into_iter()
        .find(|e| e.kind == OpKind::CreateCollection && e.collection == stage_id())
        .unwrap();
    World { a, creation, _dir: dir }
}

pub(crate) fn stamp_at(by: &Engine, wall_ms: u64) -> Stamp {
    Stamp::new(Hlc::new(wall_ms, 0), by.node_id(), by.epoch())
}

pub(crate) fn bind_at(w: &World, wall_ms: u64) -> OplogEntry {
    OplogEntry {
        stamp: stamp_at(&w.a, wall_ms),
        kind: OpKind::BindCollection,
        collection: identity(),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&CollectionBind {
                db: DB.into(),
                name: "orders".into(),
                physical: STAGE.into(),
            })
            .unwrap(),
        ),
        meta: None,
    }
}

pub(crate) fn database_drop_at(w: &World, wall_ms: u64) -> OplogEntry {
    crate::engine::ddl_entry(
        stamp_at(&w.a, wall_ms),
        OpKind::DropCollection,
        kimmy_core::database_drop_id(DB),
        &CollectionRef::new(DB, kimmy_core::DATABASE_DROP_NAME),
    )
    .unwrap()
}

/// A write of document 1 to the collection `id`, by `w`'s author, stamped at `wall_ms`.
pub(crate) fn write_to(w: &World, id: CollectionId, wall_ms: u64) -> OplogEntry {
    OplogEntry {
        stamp: stamp_at(&w.a, wall_ms),
        kind: OpKind::Replace,
        collection: id,
        doc_id: Some(DocId::Int64(1)),
        body: Some(bson::serialize_to_vec(&doc! { "_id": 1_i64, "v": "late" }).unwrap()),
        meta: None,
    }
}

/// A delete of vector chunk 0 of document 1 of the collection `id`: judged by its key, since a delete has no body.
fn chunk_delete_of(w: &World, id: CollectionId, wall_ms: u64) -> OplogEntry {
    let source = VectorRecord::parse_id(&DocId::String("1#0".into())).expect("a chunk id").0;
    OplogEntry {
        stamp: stamp_at(&w.a, wall_ms),
        kind: OpKind::Delete,
        collection: id,
        doc_id: Some(VectorRecord::id(&source, 0)),
        body: None,
        meta: None,
    }
}

/// A member that holds `orders` (and a document of it) and the stage's creation, and has not heard of the binding.
pub(crate) fn unflipped(w: &World) -> (Engine, tempfile::TempDir) {
    let (m, d) = engine();
    let orders = m.create_collection(DB, "orders").unwrap();
    m.insert(&orders, doc! { "_id": 1, "v": "old" }).unwrap();
    m.apply_batch(std::slice::from_ref(&w.creation)).unwrap();
    (m, d)
}

/// A member whose name is served by the stage: the binding is above everything the member holds.
pub(crate) fn flipped(w: &World) -> (Engine, tempfile::TempDir, OplogEntry) {
    let (m, d) = unflipped(w);
    let wall = [
        m.get_collection(DB, "orders").unwrap().created.wall_ms,
        w.creation.stamp.hlc.wall_ms,
        physical_now_ms(),
    ]
    .into_iter()
    .max()
    .unwrap()
        + 1;
    let bind = bind_at(w, wall);
    window(&m, std::slice::from_ref(&bind));
    assert_eq!(m.resolve(DB, "orders").unwrap().physical, STAGE, "premise: the flip is visible");
    assert!(
        m.collection_dropped_at(identity()).unwrap().is_some(),
        "premise: the identity is buried and holds a record"
    );
    (m, d, bind)
}

// ---- By entry ---------------------------------------------------------------------------------------------------------------------

#[test]
fn a_late_write_above_the_binding_to_the_bound_out_identity_is_history_not_a_stop() {
    let w = world();
    let (m, _d, bind) = flipped(&w);
    let late = write_to(&w, identity(), bind.stamp.hlc.wall_ms + 5);
    assert!(late.stamp > bind.stamp, "premise: above the binding");
    let outcome = window(&m, std::slice::from_ref(&late));
    assert_eq!(outcome.unknown_collection, 0, "no stop: {:?}", outcome.unknown);
    assert_eq!(outcome.superseded, 1, "counted superseded");
    assert_eq!(outcome.applied, 0);
    assert_eq!(
        m.resolve(DB, "orders").unwrap().physical,
        STAGE,
        "the name is still served by the stage; the identity was not made again"
    );
}

#[test]
fn a_late_write_at_or_below_the_binding_to_the_bound_out_identity_is_history() {
    let w = world();
    let (m, _d, bind) = flipped(&w);
    let late = write_to(&w, identity(), bind.stamp.hlc.wall_ms);
    let outcome = window(&m, std::slice::from_ref(&late));
    assert_eq!((outcome.unknown_collection, outcome.superseded, outcome.applied), (0, 1, 0));
}

/// A stage never bound that a database's drop ended: the stage's own row is what the arm finds, and above the drop only the
/// database's rule speaks for it.
pub(crate) fn a_stage_a_database_drop_ended(w: &World) -> (Engine, tempfile::TempDir, OplogEntry) {
    let (m, d) = engine();
    m.apply_batch(std::slice::from_ref(&w.creation)).unwrap();
    assert!(m.get_collection(DB, STAGE).is_ok(), "premise: the stage is held");
    let wall = w.creation.stamp.hlc.wall_ms.max(physical_now_ms()) + 1;
    let drop = database_drop_at(w, wall);
    window(&m, std::slice::from_ref(&drop));
    assert!(m.get_collection(DB, STAGE).is_err(), "premise: the database's drop buried the stage");
    (m, d, drop)
}

#[test]
fn a_late_write_above_the_database_drop_to_a_stage_it_ended_is_history_not_a_stop() {
    let w = world();
    let (m, _d, drop) = a_stage_a_database_drop_ended(&w);
    let late = write_to(&w, stage_id(), drop.stamp.hlc.wall_ms + 5);
    let outcome = window(&m, std::slice::from_ref(&late));
    assert_eq!(outcome.unknown_collection, 0, "no stop: {:?}", outcome.unknown);
    assert_eq!(outcome.superseded, 1, "counted superseded");
    assert!(m.get_collection(DB, STAGE).is_err(), "and the stage was not made again");
}

// ---- The chunk rule of the gone arm: what a record under the id bounds -------------------------------------------------------------

#[test]
fn a_vector_chunk_at_or_below_a_record_under_its_id_is_history() {
    let w = world();
    let (m, _d, bind) = flipped(&w);
    let chunk = chunk_delete_of(&w, identity(), bind.stamp.hlc.wall_ms);
    let outcome = window(&m, std::slice::from_ref(&chunk));
    assert_eq!((outcome.unknown_collection, outcome.superseded), (0, 1));
}

/// Under a register record (a binding's or an ended physical's), a vector chunk is history at any stamp.
#[test]
fn a_vector_chunk_above_a_register_record_under_its_id_is_history_at_any_stamp() {
    let w = world();
    let (m, _d, bind) = flipped(&w);
    let chunk = chunk_delete_of(&w, identity(), bind.stamp.hlc.wall_ms + 5);
    let outcome = window(&m, std::slice::from_ref(&chunk));
    assert_eq!((outcome.unknown_collection, outcome.superseded), (0, 1));
}

/// A page joiner holds the register's mark under a buried identity's vector shadow and no old tombstone for it; a vector chunk
/// addressed to that marked shadow at any stamp (even above the binding) is history and never stops the batch.
#[test]
fn a_vector_chunk_for_a_marked_shadow_at_a_page_joiner_is_history_at_any_stamp() {
    let w = world();
    let (sender, _ds, bind) = flipped(&w);
    let (joiner, _dj) = engine();
    pull_with(&joiner, &sender, Vec::new());
    let shadow = CollectionId::derive(DB, &kimmy_core::vector_meta::shadow_name("orders"));
    assert!(
        joiner.collection_by_id(shadow).unwrap().is_none(),
        "premise: the joiner holds no shadow collection"
    );
    assert!(
        crate::ended_marks::register_mark_present(&joiner.db().begin_read().unwrap(), shadow)
            .unwrap(),
        "premise: the joiner holds the register's mark under the buried identity's shadow"
    );
    let chunk = chunk_delete_of(&w, shadow, bind.stamp.hlc.wall_ms + 5);
    let outcome = window(&joiner, std::slice::from_ref(&chunk));
    assert_eq!(
        (outcome.unknown_collection, outcome.superseded),
        (0, 1),
        "a chunk addressed to a register-marked shadow is history at any stamp"
    );
}

/// A chunk above a plain (non-register) shadow drop record is left until a scoped page names it (the sender holds no life of
/// the collection and covers the entry).
#[test]
fn a_vector_chunk_a_scoped_page_answered_absent_is_history() {
    let w = world();
    let (m, _d) = engine();
    m.create_collection(DB, "orders").unwrap();
    m.drop_collection(DB, "orders").unwrap();
    let shadow = CollectionId::derive(DB, &kimmy_core::vector_meta::shadow_name("orders"));
    let dropped = m.collection_dropped_at(shadow).unwrap().expect("premise: plain drop on shadow");
    let chunk = chunk_delete_of(&w, shadow, dropped.hlc.wall_ms + 5);
    let stopped = window(&m, std::slice::from_ref(&chunk));
    assert_eq!(
        (stopped.unknown_collection, stopped.superseded),
        (1, 0),
        "premise: above a plain drop, a vector chunk stops the batch before a page answers"
    );
    let mut coverage = VersionVector::default();
    coverage.observe(chunk.stamp);
    m.record_answered_absent(shadow, &coverage);
    let outcome = window(&m, std::slice::from_ref(&chunk));
    assert_eq!((outcome.unknown_collection, outcome.superseded), (0, 1));
}

// ---- By a whole page ----------------------------------------------------------------------------------------------------------------

/// The page of `sender` for a whole-database pull into `joiner`, with `extra` documents added to its first page.
fn pull_with(
    joiner: &Engine,
    sender: &Engine,
    extra: Vec<crate::SnapshotDoc>,
) -> crate::SnapshotApplied {
    let mut progress = SnapshotProgress::whole_database();
    let mut total = crate::SnapshotApplied::default();
    let mut first = true;
    for _ in 0..50 {
        if progress.is_complete() {
            return total;
        }
        let mut page = sender.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        if first {
            page.documents.extend(extra.clone());
            first = false;
        }
        let applied = joiner.apply_snapshot_page(sender.node_id(), &mut progress, &page).unwrap();
        total.superseded += applied.superseded;
        total.applied += applied.applied;
    }
    panic!("the pull did not complete");
}

#[test]
fn a_write_above_the_binding_to_the_bound_out_identity_by_a_whole_page_is_history_and_not_skipped()
{
    let w = world();
    let (m, _d, bind) = flipped(&w);
    let late = crate::SnapshotDoc {
        collection: identity(),
        id: DocId::Int64(1),
        stamp: stamp_at(&w.a, bind.stamp.hlc.wall_ms + 5),
        body: Some(bson::serialize_to_vec(&doc! { "_id": 1_i64, "v": "late" }).unwrap()),
        meta: None,
    };
    let applied = pull_with(&m, &w.a, vec![late]);
    assert!(applied.superseded >= 1, "the write is counted superseded: {}", applied.superseded);
    assert_eq!(
        m.snapshot_documents_skipped(),
        vec![("true", 0), ("false", 0)],
        "and the count of documents skipped for want of a collection does not move"
    );
    assert_eq!(m.resolve(DB, "orders").unwrap().physical, STAGE);
}

#[test]
fn a_write_above_the_database_drop_to_a_stage_it_ended_by_a_whole_page_is_history_and_not_skipped()
{
    let w = world();
    let (m, _d, drop) = a_stage_a_database_drop_ended(&w);
    let late = crate::SnapshotDoc {
        collection: stage_id(),
        id: DocId::Int64(1),
        stamp: stamp_at(&w.a, drop.stamp.hlc.wall_ms + 5),
        body: Some(bson::serialize_to_vec(&doc! { "_id": 1_i64, "v": "late" }).unwrap()),
        meta: None,
    };
    // the sender is a member that never held the stage's drop: it holds nothing of the stage, so the page is the late write alone
    let (sender, _ds) = engine();
    sender.create_collection(DB, "other").unwrap();
    let applied = pull_with(&m, &sender, vec![late]);
    assert!(applied.superseded >= 1, "superseded: {}", applied.superseded);
    assert_eq!(m.snapshot_documents_skipped(), vec![("true", 0), ("false", 0)]);
}
