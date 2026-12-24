//! The definition floor (ADR-272, decision 6; Q6.5-2, series B4): a physical that becomes visible by a binding or a recreation has no
//! incarnation floor and no tombstone of its own, so a definition of an earlier life of the name, served again after the flip, was history on
//! the old physical and not on the new one: the index was built on the member that received the entry after the flip and on no other. The
//! join carries the boundary: the new physical takes the greatest of the old physical's incarnation floor, the old physical's own definition
//! floor and the `hlc` of the tombstone the old physical's id held BEFORE its burial (which moves that tombstone to the binding's stamp),
//! and the one rule a definition is judged by (`definition_of_an_ended_life`) reads it as a third clause. It judges definitions only,
//! never documents: a stage's rows are the job's output.
//!
//! The fixture: an author who made `orders` with an index and a document, dropped it at `T` and made it again, then two stages and the
//! entries of the swap; members that hold the second life (whose incarnation floor is `T`) and are handed the entries in the order each
//! test needs.

use std::sync::Arc;

use bson::doc;
use kimmy_core::{
    CollectionBind, CollectionId, CollectionRef, DocId, Enforcement, Hlc, IndexCreate, IndexField,
    IndexMeta, MergePolicy, OpKind, OplogEntry, Stamp, VersionVector,
};
use redb::ReadableDatabase;

use crate::{Engine, PeerWindow, SyncOutcome, WalkScope, physical_now_ms};

const DB: &str = "app";
const FIRST: &str = "orders.__stg.s1";
const SECOND: &str = "orders.__stg.s2";
const INDEX: &str = "t_idx";

fn engine() -> (Arc<Engine>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("a temporary directory");
    (Arc::new(Engine::open(&dir.path().join("kimmy.redb")).expect("an engine opens")), dir)
}

fn everything(from: &Engine) -> Vec<OplogEntry> {
    from.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background)
        .expect("the oplog is readable")
        .entries
}

fn window(b: &Engine, entries: &[OplogEntry]) -> SyncOutcome {
    let mut theirs = VersionVector::default();
    for entry in entries {
        theirs.observe(entry.stamp);
    }
    let mine = b.witnessed_vector().expect("the member's vector reads");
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
    .expect("the window applies");
    outcome
}

fn orders_id() -> CollectionId {
    CollectionId::derive(DB, "orders")
}

fn bind_of(a: &Engine, wall_ms: u64, physical: &str) -> OplogEntry {
    OplogEntry {
        stamp: Stamp::new(Hlc::new(wall_ms, 0), a.node_id(), a.epoch()),
        kind: OpKind::BindCollection,
        collection: orders_id(),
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

fn drop_of(a: &Engine, wall_ms: u64) -> OplogEntry {
    OplogEntry {
        stamp: Stamp::new(Hlc::new(wall_ms, 0), a.node_id(), a.epoch()),
        kind: OpKind::DropCollection,
        collection: orders_id(),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&CollectionRef::new(DB, "orders")).expect("the drop encodes"),
        ),
        meta: None,
    }
}

/// What the author made, as entries.
struct World {
    /// The creation of the first life, the drop, the creation of the second life (the prefix a member holds the second life from).
    life: Vec<OplogEntry>,
    /// The creation of both stages.
    stages: Vec<OplogEntry>,
    /// The index of the FIRST life, stamped below `T`.
    first_life_index: OplogEntry,
    /// A document of the first life, stamped below `T`, addressed to the first life's collection.
    first_life_doc: OplogEntry,
    /// The hlc of the drop at `T`.
    t: Hlc,
    bind_first: OplogEntry,
    bind_second: OplogEntry,
    /// A logical drop of the name, stamped above the stages' creation and below the second binding.
    drop_between: OplogEntry,
    _author: (Engine, tempfile::TempDir),
    /// The author of the stages when they are made apart from the life (so the life's author never held them).
    _stage_author: Option<(Engine, tempfile::TempDir)>,
    /// The author of the SECOND stage alone, in [`world_two_writers`].
    _second_stage_author: Option<(Arc<Engine>, tempfile::TempDir)>,
}

fn world() -> World {
    world_with(false)
}

/// A world whose stages are created BELOW the drop at `T` (before the first life is made), as when the swap began before the drop.
fn world_below() -> World {
    world_with(true)
}

fn world_with(stages_first: bool) -> World {
    build_world(stages_first, false, false)
}

/// [`world`], but the SECOND stage and its binding are another engine's, made after the second life: for a member that holds both
/// bindings parked, which one origin's replay would not leave it holding.
fn world_two_writers() -> World {
    build_world(false, false, true)
}

/// A world whose FIRST stage is created below the drop at `T` (by another writer, before the life) and whose SECOND stage is created above it
/// (by the life's author, after the second life): a drop judged against the second one alone is ordinary, and the first one's creation, when it
/// arrives, is a stage created below the drop.
fn world_mixed() -> World {
    build_world(true, true, false)
}

fn build_world(stages_first: bool, mixed: bool, second_apart: bool) -> World {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let a = Engine::open(&dir.path().join("kimmy.redb")).expect("the author's engine opens");
    let stage_author = stages_first.then(|| {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let s =
            Engine::open(&dir.path().join("kimmy.redb")).expect("the stage author's engine opens");
        (s, dir)
    });
    let second_stage_author = second_apart.then(engine);
    let make_stages = |a: &Engine, which: &[&str]| {
        let now = physical_now_ms();
        for (n, stage) in which.iter().enumerate() {
            a.create_stage(
                DB,
                stage,
                MergePolicy::Document,
                Hlc::new(now + 120_000 + 1_000 * n as u64, 0),
            )
            .expect("the stage is created");
        }
    };
    let (before_the_life, after_the_life): (&[&str], &[&str]) = match (stages_first, mixed) {
        (false, _) if second_apart => (&[], &[FIRST]),
        (false, _) => (&[], &[FIRST, SECOND]),
        (true, false) => (&[FIRST, SECOND], &[]),
        (true, true) => (&[FIRST], &[SECOND]),
    };
    if let Some((s, _)) = &stage_author {
        // the stages are made by another writer, before the life: they are stamped below the drop, and the life's author never held them
        make_stages(s, before_the_life);
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    let first = a.create_collection(DB, "orders").expect("the first life is created");
    a.create_index(DB, "orders", vec![IndexField::ascending("t")], false, Some(INDEX.into()))
        .expect("the first life takes an index");
    a.insert(&first, doc! { "_id": 77, "t": 1 }).expect("the first life takes a document");
    std::thread::sleep(std::time::Duration::from_millis(5));
    assert!(
        a.drop_collection(DB, "orders").expect("the drop lands"),
        "premise: a life was dropped"
    );
    // the rows of the first life are purged before the name can be made again
    a.finish_purges_now().expect("the purge of the first life finishes");
    std::thread::sleep(std::time::Duration::from_millis(5));
    a.create_collection(DB, "orders").expect("the second life is created");
    make_stages(&a, after_the_life);
    if let Some((s, _)) = &second_stage_author {
        make_stages(s, &[SECOND]);
    }
    let now = physical_now_ms();
    let mut all = everything(&a);
    if let Some((s, _)) = &stage_author {
        all.extend(everything(s));
    }
    if let Some((s, _)) = &second_stage_author {
        all.extend(everything(s));
    }
    let of = |kind: OpKind, id: CollectionId| -> Vec<OplogEntry> {
        all.iter().filter(|e| e.kind == kind && e.collection == id).cloned().collect()
    };
    let creations = of(OpKind::CreateCollection, orders_id());
    assert_eq!(creations.len(), 2, "premise: two lives were created");
    let drop = of(OpKind::DropCollection, orders_id());
    assert_eq!(drop.len(), 1, "premise: one drop");
    let t = drop[0].stamp.hlc;
    let first_life_index = of(OpKind::CreateIndex, orders_id()).remove(0);
    let first_life_doc = of(OpKind::Insert, orders_id()).remove(0);
    assert!(
        first_life_index.stamp.hlc < t && first_life_doc.stamp.hlc < t,
        "premise: the index and the document are of the life the drop ended"
    );
    let mut stages = of(OpKind::CreateCollection, CollectionId::derive(DB, FIRST));
    stages.extend(of(OpKind::CreateCollection, CollectionId::derive(DB, SECOND)));
    assert_eq!(stages.len(), 2, "premise: both stages' creations");
    let life = vec![creations[0].clone(), drop[0].clone(), creations[1].clone()];
    let wall = all.iter().map(|e| e.stamp.hlc.wall_ms).max().expect("entries").max(now) + 10;
    // a binding is valid only from the origin of its stage's creation, so each one is minted by the writer that made its stage
    let first_author = stage_author.as_ref().map_or(&a, |(s, _)| s);
    let second_author = match &second_stage_author {
        Some((s, _)) => s.as_ref(),
        None if mixed => &a,
        None => first_author,
    };
    let bind_first = bind_of(first_author, wall, FIRST);
    let drop_between = drop_of(&a, wall + 10);
    let bind_second = bind_of(second_author, wall + 20, SECOND);
    World {
        life,
        stages,
        first_life_index,
        first_life_doc,
        t,
        bind_first,
        bind_second,
        drop_between,
        _author: (a, dir),
        _stage_author: stage_author,
        _second_stage_author: second_stage_author,
    }
}

/// A member holding the second life of `orders` (its incarnation floor is `T`) and both stages.
fn member(w: &World) -> (Arc<Engine>, tempfile::TempDir) {
    let (m, d) = engine();
    m.apply_batch(&w.life).expect("the lives apply");
    m.apply_batch(&w.stages).expect("the stages apply");
    let held = m.get_collection(DB, "orders").expect("premise: the second life is held");
    assert_eq!(held.incarnation_floor, Some(w.t), "premise: the identity's incarnation floor is T");
    (m, d)
}

/// [`member`], with the creation of `stage` carrying `indexes`: the target's definitions the writer copied into it.
fn member_carrying(
    w: &World,
    stage: &str,
    indexes: Vec<IndexMeta>,
) -> (Arc<Engine>, tempfile::TempDir) {
    let (m, d) = engine();
    m.apply_batch(&w.life).expect("the lives apply");
    m.apply_batch(&carrying(&w.stages, stage, indexes)).expect("the stages apply");
    let held = m.get_collection(DB, "orders").expect("premise: the second life is held");
    assert_eq!(held.incarnation_floor, Some(w.t), "premise: the identity's incarnation floor is T");
    (m, d)
}

/// `stages`, the creation of `stage` carrying `indexes` as the target's definitions.
fn carrying(stages: &[OplogEntry], stage: &str, indexes: Vec<IndexMeta>) -> Vec<OplogEntry> {
    stages
        .iter()
        .map(|e| {
            if e.collection == CollectionId::derive(DB, stage) {
                crate::engine::stage_creation_carrying(e, indexes.clone())
            } else {
                e.clone()
            }
        })
        .collect()
}

/// The definition `name` on `path`, made by the author at `wall_ms`, as a stage's creation carries it.
fn carried(w: &World, name: &str, path: &str, wall_ms: u64) -> IndexMeta {
    crate::engine::carried_index(
        name,
        path,
        Stamp::new(Hlc::new(wall_ms, 0), w._author.0.node_id(), w._author.0.epoch()),
    )
}

/// The copy of the target's definitions a stage's creation carries in these tests: `x` (`INDEX`, on `t`) stamped at `x_wall`, and `kept`
/// (on `v`) above everything.
fn the_copy(w: &World, x_wall: u64) -> Vec<IndexMeta> {
    let wall = w.bind_first.stamp.hlc.wall_ms;
    vec![carried(w, INDEX, "t", x_wall), carried(w, "kept", "v", wall + 7)]
}

fn index_on(m: &Engine, physical: &str) -> bool {
    m.get_collection(DB, physical).expect("the physical is held").index(INDEX).is_some()
}

fn floor_of(m: &Engine, physical: &str) -> Option<Hlc> {
    m.get_collection(DB, physical).expect("the physical is held").definition_floor
}

fn served(m: &Engine) -> String {
    m.resolve(DB, "orders").expect("the name resolves").physical
}

// -- Test 17: the definition floor -------------------------------------------------------------------------------------------------------

#[test]
fn a_definition_of_the_first_life_is_history_on_the_physical_a_flip_made_visible_and_a_document_below_the_floor_is_still_applied()
 {
    let w = world();
    // two members that differ in what they heard before the flip: one has had the entry (and refused it), the other has not
    let (heard, _d1) = member(&w);
    let (unheard, _d2) = member(&w);
    window(&heard, std::slice::from_ref(&w.first_life_index));
    assert!(
        !index_on(&heard, "orders"),
        "premise: the entry is history on the identity, by its incarnation floor"
    );
    assert_eq!(
        floor_of(&heard, FIRST),
        None,
        "premise: the stage has no definition floor before the flip"
    );

    for m in [&heard, &unheard] {
        window(m, std::slice::from_ref(&w.bind_first));
        assert_eq!(served(m), FIRST, "premise: the flip");
        assert_eq!(
            floor_of(m, FIRST),
            Some(w.t),
            "the stage takes the floor of the life it replaces: its value, `T`"
        );
        let outcome = window(m, std::slice::from_ref(&w.first_life_index));
        assert!(!outcome.stopped(), "the entry is judged, not a stop");
        assert!(
            !index_on(m, FIRST),
            "the first life's index, served again after the flip, is history on the stage as it was on the identity"
        );
    }
    // the floor judges definitions and never documents: a document stamped below it, addressed to the stage, is applied
    let stage_id = CollectionId::derive(DB, FIRST);
    let late = OplogEntry { collection: stage_id, ..w.first_life_doc.clone() };
    window(&unheard, std::slice::from_ref(&late));
    let stage = unheard.get_collection(DB, FIRST).expect("the stage is held");
    assert!(
        unheard.get(&stage, &DocId::Int64(77)).expect("the stage reads").is_some(),
        "a document at or below the floor is applied to the stage: the floor is not an incarnation floor"
    );
}

#[test]
fn the_floor_is_carried_from_a_physical_that_had_taken_it_to_the_next_flip() {
    let w = world();
    let (m, _d) = member(&w);
    window(&m, std::slice::from_ref(&w.bind_first));
    assert_eq!(floor_of(&m, FIRST), Some(w.t), "premise: the first flip gave the stage the floor");
    window(&m, std::slice::from_ref(&w.bind_second));
    assert_eq!(served(&m), SECOND, "premise: the second flip");
    assert!(m.get_collection(DB, FIRST).is_err(), "premise: the first stage is buried");
    assert_eq!(
        floor_of(&m, SECOND),
        Some(w.t),
        "the second stage takes the first one's own definition floor"
    );
    window(&m, std::slice::from_ref(&w.first_life_index));
    assert!(!index_on(&m, SECOND), "and the first life's index is history on it");
}

#[test]
fn the_floor_includes_the_tombstone_the_old_id_held_before_its_burial_and_not_the_bindings_stamp() {
    // the identity has no incarnation floor and holds a tombstone of its own id: a drop that this life survived
    // The state is the one a product route leaves: a replicated drop aimed at a previous incarnation is ignored and its tombstone is still
    // recorded (sync.rs `record_collection_drop`), without a floor, on a life created ABOVE it. So the tombstone is set BELOW the life's
    // `created`, and below the stages' creations: a stage created above a drop is one the drop never concerned, and seeds nothing (ADR-272,
    // decision 6). An earlier form of this test set the tombstone above `created` by hand, which no route leaves; under the seed rule as
    // ruled that state has the stages below the drop over a standing identity, which the seed buries, and what it does is pinned by the
    // seed's own tests. The term is still close to DEFENSIVE (the value it returns is under the life's own creation); it stays a live
    // mutant on this test.
    let w = world();
    let (m, _d) = engine();
    let life = m.create_collection(DB, "orders").expect("the identity is created");
    let lowest = w
        .stages
        .iter()
        .map(|entry| entry.stamp.hlc.wall_ms)
        .chain([life.created.wall_ms])
        .min()
        .expect("a stage and a life");
    let tombstone = Stamp::new(Hlc::new(lowest - 1, 0), m.node_id(), m.epoch());
    assert!(
        tombstone.hlc < life.created && w.stages.iter().all(|entry| tombstone < entry.stamp),
        "premise: the tombstone is below the life and below every stage, as a drop a life survived leaves it"
    );
    m.record_collection_drops(&[(orders_id(), tombstone)]).expect("the tombstone is recorded");
    m.apply_batch(&w.stages).expect("the stages apply");
    assert_eq!(
        m.get_collection(DB, "orders").expect("held").incarnation_floor,
        None,
        "premise: no incarnation floor"
    );
    assert_eq!(
        m.collection_dropped_at(orders_id()).expect("reads"),
        Some(tombstone),
        "premise: the id holds a tombstone"
    );
    window(&m, std::slice::from_ref(&w.bind_first));
    assert_eq!(served(&m), FIRST, "premise: the flip");
    assert_eq!(
        floor_of(&m, FIRST),
        Some(tombstone.hlc),
        "the stage takes the tombstone the identity held, read before the burial moved it to the binding's stamp"
    );
}

#[test]
fn the_floor_reaches_the_next_physical_through_the_post_drop_row() {
    let w = world();
    let (m, _d) = member(&w);
    // a logical drop of the name ends the identity (its floor goes into the name's row), and a stage bound above it takes the row
    m.apply_batch(std::slice::from_ref(&w.bind_second)).expect("the binding is stored ahead");
    window(&m, std::slice::from_ref(&w.drop_between));
    assert!(m.get_collection(DB, "orders").is_err(), "premise: the drop buried the identity");
    let row = crate::register::post_row_for_tests(&m, DB, "orders").expect("the row reads");
    assert!(row.is_some(), "the drop wrote a row for the name, though it holds no definition");
    assert_eq!(
        row.map(|row| row.definition_floor),
        Some(Some(w.drop_between.stamp.hlc)),
        "the drop wrote the name's row, raising its definition_floor to the drop"
    );
    let mut granted = VersionVector::default();
    granted.observe(w.bind_second.stamp);
    m.absorb_version_vector(&granted).expect("the grant is absorbed");
    assert_eq!(served(&m), SECOND, "premise: the binding is visible");
    assert_eq!(
        floor_of(&m, SECOND),
        Some(w.drop_between.stamp.hlc),
        "the physical that becomes visible takes the floor from the row"
    );
    assert!(
        crate::register::post_row_for_tests(&m, DB, "orders").expect("reads").is_none(),
        "premise: the row is gone"
    );
}

#[test]
fn a_flip_over_an_identity_that_never_had_a_floor_leaves_the_stage_with_none() {
    // control: nothing to carry, nothing invented
    let w = world();
    let (m, _d) = engine();
    m.create_collection(DB, "orders").expect("the identity is created");
    m.apply_batch(&w.stages).expect("the stages apply");
    window(&m, std::slice::from_ref(&w.bind_first));
    assert_eq!(served(&m), FIRST, "premise: the flip");
    assert_eq!(floor_of(&m, FIRST), None, "a floor is carried, never made up");
}

/// A replicated creation of the index `INDEX` addressed to `collection`, stamped at `wall_ms` by the author `by`.
fn index_entry(by: &Engine, collection: &str, wall_ms: u64) -> OplogEntry {
    let index = IndexMeta {
        id: IndexMeta::derive_id(INDEX),
        name: INDEX.into(),
        fields: vec![IndexField::ascending("t")],
        unique: false,
        enforcement: Enforcement::Local,
        multikey: false,
        expire_after_secs: None,
        partial_filter: None,
        created: None,
    };
    OplogEntry {
        stamp: Stamp::new(Hlc::new(wall_ms, 0), by.node_id(), by.epoch()),
        kind: OpKind::CreateIndex,
        collection: CollectionId::derive(DB, collection),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&IndexCreate {
                db: DB.into(),
                collection: collection.into(),
                index,
            })
            .expect("the creation body encodes"),
        ),
        meta: None,
    }
}

#[test]
fn the_join_carries_no_definition_at_or_below_the_floor_of_the_physical_it_leaves() {
    // the first stage's creation carries an index stamped below `T` (nothing has given it a floor yet); the first flip gives it the floor and
    // floors its own copy at it, so nothing at or below the floor is left for the second flip to carry (the join's own floor, which would
    // refuse it, is a second line of defence that no product state reaches while the flip floors the new physical itself)
    let w = world();
    let below = carried(&w, INDEX, "t", w.t.wall_ms.saturating_sub(1));
    assert!(
        below.created.is_some_and(|created| created.hlc < w.t),
        "premise: the index is stamped below T"
    );
    let (m, _d) = member_carrying(&w, FIRST, vec![below]);
    assert!(index_on(&m, FIRST), "premise: the stage holds the index");
    window(&m, std::slice::from_ref(&w.bind_first));
    assert_eq!(floor_of(&m, FIRST), Some(w.t), "premise: the first flip gave the stage the floor");
    assert!(
        !index_on(&m, FIRST),
        "the flip floored the stage's own copy at the floor it was assigned: the definition below T is gone"
    );
    window(&m, std::slice::from_ref(&w.bind_second));
    assert_eq!(served(&m), SECOND, "premise: the second flip");
    assert!(
        !index_on(&m, SECOND),
        "a definition at or below the floor of the physical that is left is not carried into the next one"
    );
}

#[test]
fn the_incarnation_floor_alone_is_a_source_of_the_floor() {
    // no tombstone of the identity's id and no definition floor: only the incarnation floor, above anything else, can be the value
    let w = world();
    let (m, _d) = engine();
    let mut meta = m.create_collection(DB, "orders").expect("the identity is created");
    let floor = Hlc::new(w.bind_first.stamp.hlc.wall_ms - 5, 0);
    meta.incarnation_floor = Some(floor);
    {
        let txn = m.begin_write(crate::WriterHolder::Ddl).expect("a writer");
        Engine::put_collection_meta(&txn, &meta).expect("the metadata is written");
        txn.commit().expect("the commit lands");
    }
    m.apply_batch(&w.stages).expect("the stages apply");
    assert_eq!(m.collection_dropped_at(orders_id()).expect("reads"), None, "premise: no tombstone");
    window(&m, std::slice::from_ref(&w.bind_first));
    assert_eq!(served(&m), FIRST, "premise: the flip");
    assert_eq!(floor_of(&m, FIRST), Some(floor), "the incarnation floor is the stage's floor");
}

fn put_meta(m: &Engine, meta: &crate::meta::CollectionMeta) {
    let txn = m.begin_write(crate::WriterHolder::Ddl).expect("a writer");
    Engine::put_collection_meta(&txn, meta).expect("the metadata is written");
    txn.commit().expect("the commit lands");
}

#[test]
fn the_floor_is_the_greatest_of_the_three_sources_when_the_greatest_is_neither_the_first_nor_the_last()
 {
    // the old physical's incarnation floor, its own definition floor and the tombstone of its id are three different values, the
    // greatest in the middle: no first, last or least of them is the answer
    let w = world();
    let (m, _d) = member(&w);
    window(&m, std::slice::from_ref(&w.bind_first));
    assert_eq!(served(&m), FIRST, "premise: the first flip");
    let base = w.t.wall_ms;
    let (low, mid, high) = (Hlc::new(base + 1, 0), Hlc::new(base + 2, 0), Hlc::new(base + 3, 0));
    let mut first = m.get_collection(DB, FIRST).expect("the first stage is held");
    first.incarnation_floor = Some(mid);
    first.definition_floor = Some(high);
    put_meta(&m, &first);
    let tombstone = Stamp::new(low, m.node_id(), m.epoch());
    m.record_collection_drops(&[(first.id, tombstone)]).expect("the tombstone is recorded");
    assert_eq!(
        m.collection_dropped_at(first.id).expect("reads"),
        Some(tombstone),
        "premise: the old id holds a tombstone below both floors"
    );
    window(&m, std::slice::from_ref(&w.bind_second));
    assert_eq!(served(&m), SECOND, "premise: the second flip");
    assert_eq!(
        floor_of(&m, SECOND),
        Some(high),
        "the floor is the greatest of the three, and that is the old physical's own definition floor, the value between the other two"
    );
}

#[test]
fn a_definition_between_the_floor_and_a_later_drop_that_the_standing_physical_holds_is_not_carried_by_the_next_flip()
 {
    // the drop `d` is above the first life's floor `T`; the first stage was made visible above `d` and took the floor `T`; a definition
    // stamped between `T` and `d` reached it afterwards (nothing refuses it there yet), and the join into the second stage floors at `d`
    let w = world();
    let (m, _d) = member(&w);
    let wall = w.bind_first.stamp.hlc.wall_ms;
    let drop = drop_of(&w._author.0, wall - 5);
    let between = index_entry(&w._author.0, "orders", wall - 7);
    assert!(
        between.stamp.hlc > w.t && between.stamp.hlc < drop.stamp.hlc,
        "premise: the definition is stamped between the floor and the drop"
    );
    window(&m, std::slice::from_ref(&drop));
    window(&m, std::slice::from_ref(&w.bind_first));
    assert_eq!(served(&m), FIRST, "premise: the first stage is visible above the drop");
    assert_eq!(
        floor_of(&m, FIRST),
        Some(drop.stamp.hlc),
        "premise: it took the raised floor of the drop"
    );
    // by hand: with the drop already in effect the arm refuses a definition at or below it (rule 4), and this test is about the state of the
    // stage that holds one, which the next flip must not carry
    index_by_hand(&m, &w, FIRST, INDEX, "t", between.stamp.hlc.wall_ms);
    assert!(
        index_on(&m, FIRST),
        "premise: the definition between T and the drop is on the first stage"
    );
    window(&m, std::slice::from_ref(&w.bind_second));
    assert_eq!(served(&m), SECOND, "premise: the second flip");
    assert!(
        !index_on(&m, SECOND),
        "the join floors at the later of the drop and the floor of the physical it leaves: the drop"
    );
}

#[test]
fn the_join_floors_at_the_greater_of_the_drop_and_the_floor_of_the_physical_it_leaves_when_that_floor_is_above_the_drop()
 {
    // The join's floor matters on its own only where the left physical's floor `T2` is ABOVE the newest logical drop `d` in effect: the
    // flip's own flooring of the new physical at `d` (the step after the join) removes everything at or below `d`, so below `T2 <= d`
    // the join's choice decides nothing. A real member reaches `T2 > d` when the floor came from an ordinary drop of the identity at `T2`,
    // made before it heard of any stage, while the logical drop `d` (below `T2`) came from a member that had: here the first stage holds a
    // definition stamped between `d` and `T2`, written before the floor reached it (it is applied, as it would be on that member), and the
    // floor is then raised by hand to `T2`, which is that state. The definition must not be carried by the next flip.
    // (A drop at `T2` arriving AFTER a flip would itself be a logical drop and become the newest drop in effect, so this is observable only
    // because `T2` comes from the identity's floor before the flip. Since the flip floors the new physical at the greater of the drop and its
    // own floor after the join, the join's own floor is a second line of defence here and is kept as one.)
    let w = world();
    let (m, _d) = member(&w);
    let wall = w.bind_first.stamp.hlc.wall_ms;
    let drop = drop_of(&w._author.0, wall - 5);
    let between = index_entry(&w._author.0, "orders", wall - 3);
    assert!(between.stamp.hlc > drop.stamp.hlc, "premise: the definition is above the drop");
    window(&m, std::slice::from_ref(&drop));
    window(&m, std::slice::from_ref(&w.bind_first));
    assert_eq!(served(&m), FIRST, "premise: the first stage is visible above the drop");
    window(&m, std::slice::from_ref(&between));
    assert!(
        index_on(&m, FIRST),
        "premise: the definition between the drop and T2 is on the first stage"
    );
    let t2 = Hlc::new(wall - 2, 0);
    assert!(
        t2 > drop.stamp.hlc && t2 >= between.stamp.hlc,
        "premise: T2 is above the drop and the definition"
    );
    let mut first = m.get_collection(DB, FIRST).expect("the first stage is held");
    first.definition_floor = Some(t2);
    put_meta(&m, &first);
    window(&m, std::slice::from_ref(&w.bind_second));
    assert_eq!(served(&m), SECOND, "premise: the second flip");
    assert!(
        !index_on(&m, SECOND),
        "the join floors at the greater of the drop and the held floor: a definition between the drop and the held floor is not carried"
    );
}

/// A replicated `CreateIndex` of `name` on `path` addressed to `collection`, stamped at `wall_ms` by the author `by`.
fn named_index_entry(
    by: &Engine,
    collection: &str,
    name: &str,
    path: &str,
    wall_ms: u64,
) -> OplogEntry {
    let index = IndexMeta {
        id: IndexMeta::derive_id(name),
        name: name.into(),
        fields: vec![IndexField::ascending(path)],
        unique: false,
        enforcement: Enforcement::Local,
        multikey: false,
        expire_after_secs: None,
        partial_filter: None,
        created: None,
    };
    OplogEntry {
        stamp: Stamp::new(Hlc::new(wall_ms, 0), by.node_id(), by.epoch()),
        kind: OpKind::CreateIndex,
        collection: CollectionId::derive(DB, collection),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&IndexCreate {
                db: DB.into(),
                collection: collection.into(),
                index,
            })
            .expect("the creation body encodes"),
        ),
        meta: None,
    }
}

/// A document written by the author to `physical` at `wall_ms`, as an entry.
fn doc_on(w: &World, physical: &str, id: i64, wall_ms: u64) -> OplogEntry {
    let a = &w._author.0;
    let scratch = a
        .get_collection(DB, "scratch")
        .or_else(|_| a.create_collection(DB, "scratch"))
        .expect("the author's scratch collection");
    // written once: a test that builds several members from one world asks for the same document again
    let written = |a: &Engine| {
        everything(a).into_iter().rev().find(|e| {
            e.kind == OpKind::Insert
                && e.collection == scratch.id
                && e.doc_id == Some(DocId::Int64(id))
        })
    };
    if written(a).is_none() {
        a.insert(&scratch, bson::doc! { "_id": id, "t": id, "v": id })
            .expect("the author writes a document");
    }
    let mut entry = written(a).expect("the insert is in the author's oplog");
    entry.collection = CollectionId::derive(DB, physical);
    entry.stamp = Stamp::new(Hlc::new(wall_ms, 0), a.node_id(), a.epoch());
    entry
}

/// How many entries the index `name` holds on `physical` (0 when it has no such index).
fn entries_of_index(m: &Engine, physical: &str, name: &str) -> usize {
    let coll = m.get_collection(DB, physical).expect("the physical is held");
    let Some(index) = coll.index(name) else { return 0 };
    crate::index::scan_range(
        m,
        WalkScope::Request,
        coll.id,
        index.id,
        &[],
        None,
        crate::index::Unkeyed::Exclude,
    )
    .expect("the index is readable")
    .len()
}

/// How many entry rows the index `name` still has under `physical`, whether or not the physical still holds the index's definition
/// (`entries_of_index` answers 0 for an index that is gone, so it cannot say that the rows went with the definition).
fn index_rows(m: &Engine, physical: &str, name: &str) -> usize {
    let coll = m.get_collection(DB, physical).expect("the physical is held");
    crate::index::scan_range(
        m,
        WalkScope::Request,
        coll.id,
        IndexMeta::derive_id(name),
        &[],
        None,
        crate::index::Unkeyed::Include,
    )
    .expect("the index rows are readable")
    .len()
}

/// An index on `physical` made at `wall_ms` by the author, by hand: through the restored-definition door, which names the physical and asks
/// nothing of the register, so it lands where the arm would refuse it (a definition at or below a logical drop in effect, rule 4) and the
/// rows of the documents already there are built under it.
fn index_by_hand(m: &Engine, w: &World, physical: &str, name: &str, path: &str, wall_ms: u64) {
    let created = Stamp::new(Hlc::new(wall_ms, 0), w._author.0.node_id(), w._author.0.epoch());
    m.create_index_inner(
        DB,
        physical,
        vec![IndexField::ascending(path)],
        false,
        Enforcement::Local,
        Some(name.into()),
        None,
        None,
        crate::index::CreateOrigin::Restored(created),
        &|_, _| Ok(false),
    )
    .expect("the index is made by hand");
}

/// The rows of the first stage's copy: three documents, built under the copy (`x` and `kept`, [`the_copy`]) its creation carried.
fn rows_under_the_first_stages_copy(m: &Engine, w: &World) {
    let wall = w.bind_first.stamp.hlc.wall_ms;
    window(
        m,
        &[
            doc_on(w, FIRST, 201, wall - 8),
            doc_on(w, FIRST, 202, wall - 8),
            doc_on(w, FIRST, 203, wall - 8),
        ],
    );
    assert!(entries_of_index(m, FIRST, INDEX) > 0, "premise: x is on the first stage with entries");
    assert!(
        entries_of_index(m, FIRST, "kept") > 0,
        "premise: the index above the floor is on it with entries"
    );
}

#[test]
fn a_flip_floors_the_new_physicals_own_copy_at_the_floor_it_was_assigned_even_with_no_drop_in_effect()
 {
    // The identity's own floor `T2` (as an ordinary drop of the identity at `T2` leaves it). The first stage's creation carries a copy of
    // the target's definitions: `x` stamped in `T2`'s own hlc, and `kept` above it. The flip assigns the stage the floor, and the stage
    // itself must not keep what its floor calls history.
    let w = world();
    let wall = w.bind_first.stamp.hlc.wall_ms;
    let t2 = Hlc::new(wall - 2, 0);
    let (m, _d) = member_carrying(&w, FIRST, the_copy(&w, t2.wall_ms));
    let mut identity = m.get_collection(DB, "orders").expect("the identity is held");
    identity.incarnation_floor = Some(t2);
    put_meta(&m, &identity);
    rows_under_the_first_stages_copy(&m, &w);
    assert_eq!(floor_of(&m, FIRST), None, "premise: the stage has no floor before the flip");
    assert_eq!(logical_drops_in_effect(&m), 0, "premise: no logical drop is in effect");
    window(&m, std::slice::from_ref(&w.bind_first));
    assert_eq!(served(&m), FIRST, "premise: the flip");
    assert_eq!(floor_of(&m, FIRST), Some(t2), "premise: the flip assigned the stage the floor T2");
    assert!(
        !index_on(&m, FIRST),
        "the flip floors the new physical's own copy at the floor it was assigned: x, at T2's own hlc, is gone"
    );
    assert_eq!(index_rows(&m, FIRST, INDEX), 0, "and so are its entries");
    assert!(
        entries_of_index(&m, FIRST, "kept") > 0,
        "an index above the floor stays, with its entries"
    );
}

#[test]
fn two_members_that_meet_the_floor_before_the_flip_and_after_it_end_with_the_same_definitions() {
    // Member 1 knows the floor `T2` (the identity's own) before the flip; member 2 meets the flip first and the drop at `T2` after it, as a
    // logical drop below the visible stage. Each is asserted absolutely: no x, and the index above `T2` is present with entries.
    for floor_first in [true, false] {
        let w = world();
        let wall = w.bind_first.stamp.hlc.wall_ms;
        let t2 = Hlc::new(wall - 2, 0);
        let (m, _d) = member_carrying(&w, FIRST, the_copy(&w, t2.wall_ms));
        let order = if floor_first {
            "the floor, then the flip"
        } else {
            "the flip, then the drop at the floor"
        };
        if floor_first {
            let mut identity = m.get_collection(DB, "orders").expect("the identity is held");
            identity.incarnation_floor = Some(t2);
            put_meta(&m, &identity);
        }
        rows_under_the_first_stages_copy(&m, &w);
        window(&m, std::slice::from_ref(&w.bind_first));
        assert_eq!(served(&m), FIRST, "premise: the flip ({order})");
        if !floor_first {
            assert!(index_on(&m, FIRST), "premise: x is still there before the drop ({order})");
            window(&m, std::slice::from_ref(&drop_of(&w._author.0, t2.wall_ms)));
            assert_eq!(logical_drops_in_effect(&m), 1, "premise: the drop took effect ({order})");
        }
        assert!(!index_on(&m, FIRST), "no x ({order})");
        assert!(
            entries_of_index(&m, FIRST, "kept") > 0,
            "the index above the floor is present, with entries ({order})"
        );
    }
}

#[test]
fn a_flip_over_a_drop_in_effect_floors_the_stages_copy_at_the_drop_and_not_at_the_lesser_floor() {
    // The identity's floor `T` (from the life it replaced) is below the drop `d` in effect: a copy stamped between them is the dropped life's
    let w = world();
    let wall = w.bind_first.stamp.hlc.wall_ms;
    let (m, _d) = member_carrying(&w, FIRST, vec![carried(&w, INDEX, "t", wall - 7)]);
    window(&m, &[doc_on(&w, FIRST, 201, wall - 8), doc_on(&w, FIRST, 202, wall - 8)]);
    let drop = drop_of(&w._author.0, wall - 5);
    assert!(
        w.t < drop.stamp.hlc && Hlc::new(wall - 7, 0) > w.t,
        "premise: the copy is between T and the drop"
    );
    assert!(
        entries_of_index(&m, FIRST, INDEX) > 0,
        "premise: the copy is on the stage with entries"
    );
    window(&m, std::slice::from_ref(&drop));
    window(&m, std::slice::from_ref(&w.bind_first));
    assert_eq!(served(&m), FIRST, "premise: the flip over the drop in effect");
    assert_eq!(
        floor_of(&m, FIRST),
        Some(drop.stamp.hlc),
        "premise: the stage took the drop's floor"
    );
    assert!(
        !index_on(&m, FIRST),
        "the copy between the floor and the drop is the dropped life's: the flip floors at the drop"
    );
}

fn logical_drops_in_effect(m: &Engine) -> usize {
    let txn = m.begin_write(crate::WriterHolder::Ddl).expect("a writer");
    let drops = crate::register::timeline(&txn, DB, "orders")
        .expect("the register reads")
        .events()
        .iter()
        .filter(|(_, event)| event.physical().is_none())
        .count();
    txn.abort().expect("the read ends");
    drops
}

// -- The floor before the flip, through product routes (the shapes A and B) ----------------------------------------------------------------
//
// The two-member test above sets the identity's floor by hand on a member that already holds the stages. These reach the same floor the way a
// member does: built WITHOUT the stages, so the drop at `T` is an ordinary drop (no stage is held, so `drop_is_a_logical_drop` says no), and
// then the stage, its copy and the binding arrive. The copy is written by hand: no product route gives a stage a copy before Q6.7. They run
// against today's seed (register.rs:698); the F3 fix will change how the drop is judged while the name's only events are parked, and so
// the setup of these tests, which is a known future change and not a defect of theirs. The copy rides in the first stage's creation.

#[derive(Clone, Copy, Debug)]
enum Shape {
    /// The drop at `T`, then the name made again (the incarnation floor is `T`).
    A,
    /// The drop at `T` meets a write stamped above it: the life is re-dated, kept, and the id holds the drop's tombstone.
    B,
}

fn stage_copy_and_flip(m: &Engine, w: &World) {
    m.apply_batch(&carrying(&w.stages, FIRST, the_copy(w, w.t.wall_ms))).expect("the stages apply");
    rows_under_the_first_stages_copy(m, w);
    window(m, std::slice::from_ref(&w.bind_first));
    assert_eq!(served(m), FIRST, "premise: the flip");
}

fn the_end_state(m: &Engine, what: &str) {
    assert!(!index_on(m, FIRST), "no x ({what})");
    assert_eq!(index_rows(m, FIRST, INDEX), 0, "and no entries of it ({what})");
    assert!(
        entries_of_index(m, FIRST, "kept") > 0,
        "the index above the floor is present, with entries ({what})"
    );
}

/// What the register holds for the name: how many logical drops are in effect.
fn shapes_end_as_the_flip_first_member(w: &World, below: bool) {
    // the flip-first member: the name made here, the stages, the copy, the binding, and the drop at `T` after the flip (a logical drop,
    // since an event of the name is in effect)
    let (flip_first, _d0) = engine();
    flip_first.create_collection(DB, "orders").expect("the name is made");
    stage_copy_and_flip(&flip_first, w);
    assert!(
        index_on(&flip_first, FIRST),
        "premise: x is still on the stage before the drop arrives"
    );
    window(&flip_first, std::slice::from_ref(&w.life[1]));
    assert_eq!(
        logical_drops_in_effect(&flip_first),
        usize::from(below),
        "premise: a drop is logical iff a stage was created below it (below={below})"
    );
    the_end_state(&flip_first, "the flip, then the drop");

    for shape in [Shape::A, Shape::B] {
        let (m, _d) = engine();
        match shape {
            Shape::A => {
                m.apply_batch(&w.life).expect("the first life, the drop and the second life apply");
                assert_eq!(
                    m.get_collection(DB, "orders").expect("held").incarnation_floor,
                    Some(w.t),
                    "premise: the ordinary drop left the identity's incarnation floor at T"
                );
            }
            Shape::B => {
                window(&m, std::slice::from_ref(&w.life[0]));
                let stray = doc_on(w, "orders", 300, w.t.wall_ms + 1);
                assert!(
                    stray.stamp.hlc > w.t,
                    "premise: the stray write is stamped above the drop"
                );
                window(&m, std::slice::from_ref(&stray));
                window(&m, std::slice::from_ref(&w.life[1]));
                let held =
                    m.get_collection(DB, "orders").expect("premise: the life is kept, re-dated");
                // The survivors path re-dates the life and the sweep it starts gives it the floor `T` (late_drop.rs:317, after the re-dating
                // at 744-775), together with the tombstone at `T`: B closes through Held's incarnation term exactly as A does. Under the old
                // flip rule it diverged all the same (no logical drop in effect, so nothing was floored). The tombstone-only term has its own
                // test (the identity with a tombstone and no floor, set by hand).
                assert_eq!(
                    held.incarnation_floor,
                    Some(w.t),
                    "premise: the re-dated life carries the floor T, set by the sweep ({shape:?})"
                );
                assert_eq!(
                    m.collection_dropped_at(orders_id()).expect("reads").map(|s| s.hlc),
                    Some(w.t),
                    "premise: the id holds the drop's tombstone at T"
                );
            }
        }
        // the copy rides in the first stage's creation, so it is on the stage whether or not the drop is in effect once the stages are here
        // (it is when they were created below it: the seed, or the shape's own recreation)
        m.apply_batch(&carrying(&w.stages, FIRST, the_copy(w, w.t.wall_ms)))
            .expect("the stages apply");
        let before = logical_drops_in_effect(&m);
        rows_under_the_first_stages_copy(&m, w);
        window(&m, std::slice::from_ref(&w.bind_first));
        assert_eq!(served(&m), FIRST, "premise: the flip ({shape:?})");
        let after = logical_drops_in_effect(&m);
        if !below {
            // the stages are made above the drop by a writer that had not received it: no seed fires, in either shape, so a seed that fires
            // wrongly (or a drop judged logical) is seen here
            assert_eq!(
                after, 0,
                "the register's logical drops after the flip ({shape:?}, stages above the drop; before the flip: {before})"
            );
        }
        if below {
            // The stages were created below the drop: the swap began before it. What the register holds records which mechanism closes
            // the shape. In both, the seed writes the logical drop at `T`: a standing identity is judged by the stage's stamp alone (ADR-272,
            // decision 6), and the stages were created below the drop, so the swap began below it, whether the life is the remains the drop
            // re-dated (B) or a life made after the ordinary drop (A). The end state is the same.
            let want = 1;
            assert_eq!(
                after, want,
                "the register's logical drops after the flip ({shape:?}, stages below the drop; before the flip: {before})"
            );
        }
        assert_eq!(
            floor_of(&m, FIRST),
            Some(w.t),
            "premise: the flip assigned the stage the floor T ({shape:?})"
        );
        the_end_state(
            &m,
            &format!(
                "{shape:?}: the drop, then the stages and the flip (stages below the drop: {below})"
            ),
        );
    }
}

#[test]
fn a_member_that_met_the_ordinary_drop_before_the_stages_ends_as_one_that_met_the_flip_first() {
    // the stages are created ABOVE the drop, by a writer that had not received it: its copy still holds x
    shapes_end_as_the_flip_first_member(&world(), false);
}

#[test]
fn the_same_with_the_stages_created_below_the_drop_records_which_mechanism_closes_each_shape() {
    // The swap began before the drop, so the seed writes the logical drop in both shapes: B, the life is kept and re-dated; A, a life made after
    // the ordinary drop, which a standing identity judged by the stage's stamp alone does not spare (ADR-272, decision 6)
    shapes_end_as_the_flip_first_member(&world_below(), true);
}

// -- The side effects of the join's own floor (state tests) ---------------------------------------------------------------------------------
//
// The flip floors the new physical itself after the joins, so the FINAL definitions do not depend on the join's own floor; its SIDE EFFECTS
// do: the join builds what it carries, under the writer, and a unique index whose rows violate it queues a violation that is reported after
// the commit and that nothing takes back. A copy at or below the held floor on the physical that is left cannot be set up through a product
// route (the flip floored it away, and the arm refuses an arrival at or below the floor), so the state is made by hand: the held floor and
// the index are written into the first stage's metadata after the first flip, with the drop in effect.

fn a_unique_index_at_or_below_the_floor_is_not_built_by_the_next_flip(
    d_wall: u64,
    held_wall: u64,
    index_wall: u64,
    what: &str,
) {
    let w = world();
    let (m, _d) = member(&w);
    let wall = w.bind_first.stamp.hlc.wall_ms;
    let (d_wall, held_wall, index_wall) = (wall - d_wall, wall - held_wall, wall - index_wall);
    window(&m, std::slice::from_ref(&w.bind_first));
    assert_eq!(served(&m), FIRST, "premise: the first flip ({what})");
    window(&m, std::slice::from_ref(&drop_of(&w._author.0, d_wall)));
    assert_eq!(logical_drops_in_effect(&m), 1, "premise: the drop is in effect ({what})");
    let mut first = m.get_collection(DB, FIRST).expect("the first stage is held");
    first.definition_floor = Some(Hlc::new(held_wall, 0));
    first.indexes.push(IndexMeta {
        id: IndexMeta::derive_id("u_1"),
        name: "u_1".into(),
        fields: vec![IndexField::ascending("u")],
        unique: true,
        enforcement: Enforcement::Local,
        multikey: false,
        expire_after_secs: None,
        partial_filter: None,
        created: Some(Stamp::new(
            Hlc::new(index_wall, 0),
            w._author.0.node_id(),
            w._author.0.epoch(),
        )),
    });
    put_meta(&m, &first);
    let second = m.get_collection(DB, SECOND).expect("the second stage is held");
    for id in [401, 402] {
        m.insert(&second, bson::doc! { "_id": id, "u": 1 })
            .expect("the second stage takes a row with the same key");
    }
    let (builds, violations) = (m.index_builds_for_tests(), m.unique_violations());
    window(&m, std::slice::from_ref(&w.bind_second));
    assert_eq!(served(&m), SECOND, "premise: the second flip ({what})");
    assert_eq!(
        m.index_builds_for_tests(),
        builds,
        "the join builds nothing at or below the greater of the drop and the held floor: the build counter did not move ({what})"
    );
    assert_eq!(
        m.unique_violations(),
        violations,
        "and no unique violation was reported for an index the join did not carry ({what})"
    );
}

#[test]
fn the_join_builds_and_reports_nothing_for_a_unique_index_at_or_below_the_held_floor_when_that_floor_is_above_the_drop()
 {
    // d = W-5, T2 = W-2, the index at W-3: in (d, T2]
    a_unique_index_at_or_below_the_floor_is_not_built_by_the_next_flip(
        5,
        2,
        3,
        "held floor above the drop",
    );
}

#[test]
fn the_join_builds_and_reports_nothing_for_a_unique_index_at_or_below_the_drop_when_the_drop_is_above_the_held_floor()
 {
    // T2 = W-5, d = W-2, the index at W-3: in (T2, d]
    a_unique_index_at_or_below_the_floor_is_not_built_by_the_next_flip(
        2,
        5,
        3,
        "drop above the held floor",
    );
}

// -- F3 (Q6.5-4): a drop judged ordinary while the name's only events are parked ----------------------------------------------------------
//
// The member holds the first life of `orders` (created below the drop at `T`) and the stages (created above `T`: the swap began after the
// drop ended the life). The binding is known ahead of its position, so no event of the name is in effect, and the drop that arrives next is
// judged ordinary (a stage above it is no reason to call it logical): it buries the identity whole and leaves its tombstone. When the
// binding is released the new physical must still be floored at `T` (decision 6): a definition of the first life that is served after the
// flip is history on it, as it is on a member that met the drop AFTER the binding took effect (a logical drop) or the drop FIRST (the seed).

/// How a parked binding takes effect.
#[derive(Clone, Copy, Debug)]
enum Release {
    /// A window carrying it, in position.
    Window,
    /// A snapshot grant that covers it.
    Grant,
}

const RELEASES: [Release; 2] = [Release::Window, Release::Grant];

fn granted(stamp: Stamp) -> VersionVector {
    let mut vector = VersionVector::default();
    vector.observe(stamp);
    vector
}

fn release_bindings(m: &Engine, bindings: &[&OplogEntry], how: Release) {
    match how {
        Release::Window => {
            for bind in bindings {
                window(m, std::slice::from_ref(bind));
            }
        }
        Release::Grant => {
            // every binding's origin is named: for bindings of one origin this is the newest of them alone
            let mut covered = VersionVector::default();
            for bind in bindings {
                covered.observe(bind.stamp);
            }
            m.absorb_version_vector(&covered).expect("the grant is absorbed");
        }
    }
}

/// A member that holds the first life of the name and both stages, the creation of `copied` carrying [`the_copy`] with `x` in the drop's
/// own `hlc`, and has not met the drop at `T` or the second life.
fn member_of_the_first_life(w: &World, copied: &str) -> (Arc<Engine>, tempfile::TempDir) {
    let (m, d) = engine();
    m.apply_batch(std::slice::from_ref(&w.life[0])).expect("the first life applies");
    m.apply_batch(&carrying(&w.stages, copied, the_copy(w, w.t.wall_ms)))
        .expect("the stages apply");
    let held = m.get_collection(DB, "orders").expect("premise: the first life is held");
    assert!(held.created < w.t, "premise: the life the drop ends was created below it");
    for stage in [FIRST, SECOND] {
        let created = m.get_collection(DB, stage).expect("premise: the stage is held").created;
        assert!(created > w.t, "premise: the stage {stage} was created above the drop");
    }
    (m, d)
}

/// The rows of the copy of the target's definitions on `stage`, whose creation carried it ([`the_copy`], `x` stamped in the drop's own `hlc`,
/// history once the stage is floored at the drop, and `kept` above everything): three documents, built under both.
fn copy_on(m: &Engine, w: &World, stage: &str) {
    let wall = w.bind_first.stamp.hlc.wall_ms;
    window(
        m,
        &[
            doc_on(w, stage, 201, wall - 8),
            doc_on(w, stage, 202, wall - 8),
            doc_on(w, stage, 203, wall - 8),
        ],
    );
    assert!(entries_of_index(m, stage, INDEX) > 0, "premise: x is on {stage} with entries");
    assert!(entries_of_index(m, stage, "kept") > 0, "premise: kept is on {stage} with entries");
}

/// What the flip leaves of the copy on the physical it makes visible: the flip floors it at the drop, so `x` (at the drop's `hlc`) is gone
/// with its entries and `kept` stands. The physical's own `definition_floor` is not the observable: it records the floor the join assigned,
/// and the drop is applied by the flip itself, to the copy, without a field.
fn the_stage_ends_as_a_floored_one(m: &Engine, stage: &str, what: &str) {
    assert!(!index_on(m, stage), "x, a definition at the drop, is gone from {stage} ({what})");
    assert_eq!(entries_of_index(m, stage, INDEX), 0, "and no entries of it ({what})");
    assert!(
        entries_of_index(m, stage, "kept") > 0,
        "the index above the drop is present, with entries ({what})"
    );
}

#[test]
fn a_drop_judged_ordinary_while_the_only_binding_is_parked_still_floors_the_new_physical_when_it_is_released()
 {
    for how in RELEASES {
        let w = world();
        let (m, _d) = member_of_the_first_life(&w, FIRST);
        m.apply_batch(std::slice::from_ref(&w.bind_first)).expect("the binding is stored ahead");
        assert_eq!(
            logical_drops_in_effect(&m),
            0,
            "premise: nothing of the name is in effect ({how:?})"
        );
        window(&m, std::slice::from_ref(&w.life[1]));
        assert!(
            m.get_collection(DB, "orders").is_err(),
            "premise: the drop was judged ordinary and buried the identity whole ({how:?})"
        );
        assert_eq!(
            m.collection_dropped_at(orders_id()).expect("reads").map(|s| s.hlc),
            Some(w.t),
            "premise: the id holds the drop's tombstone ({how:?})"
        );
        copy_on(&m, &w, FIRST);
        release_bindings(&m, &[&w.bind_first], how);
        assert_eq!(served(&m), FIRST, "premise: the flip ({how:?})");
        the_stage_ends_as_a_floored_one(&m, FIRST, &format!("{how:?}"));
    }
}

/// **A stand-in of two engines** ([`world_two_writers`]). A replay stops behind the first event of an origin it parks, so no member
/// holds two parked events of one origin. On a real member two parked events can only be of one node under two epochs: two
/// engines differ in the node as well, which this test does not tell apart.
#[test]
fn a_drop_arriving_between_two_parked_bindings_floors_both_physicals() {
    for how in RELEASES {
        let w = world_two_writers();
        let (m, _d) = member_of_the_first_life(&w, SECOND);
        // before anything makes the drop in effect: the copy's rows (the copy itself rode in the stage's creation)
        copy_on(&m, &w, SECOND);
        m.apply_batch(std::slice::from_ref(&w.bind_first))
            .expect("the first binding is stored ahead");
        window(&m, std::slice::from_ref(&w.life[1]));
        assert!(
            m.get_collection(DB, "orders").is_err(),
            "premise: the drop was judged ordinary and buried the identity whole ({how:?})"
        );
        m.apply_batch(std::slice::from_ref(&w.bind_second))
            .expect("the second binding is stored ahead");
        // no drop is seeded into REGISTER when the second binding is parked: the drop fact alone floors both physicals on release
        assert_eq!(
            logical_drops_in_effect(&m),
            0,
            "parking the second binding puts no spurious drop in REGISTER ({how:?})"
        );
        release_bindings(&m, &[&w.bind_first, &w.bind_second], how);
        assert_eq!(
            served(&m),
            SECOND,
            "premise: both bindings took effect, the second is served ({how:?})"
        );
        the_stage_ends_as_a_floored_one(&m, SECOND, &format!("{how:?}"));
    }
}

#[test]
fn the_drop_first_and_the_binding_parked_after_it_floors_the_new_physical_as_it_always_did() {
    // the symmetric order: the seed fires when the binding is parked, so the release finds the drop in effect
    for how in RELEASES {
        let w = world();
        let (m, _d) = member_of_the_first_life(&w, FIRST);
        // before anything makes the drop in effect: the copy's rows (the copy itself rode in the stage's creation)
        copy_on(&m, &w, FIRST);
        window(&m, std::slice::from_ref(&w.life[1]));
        assert!(
            m.get_collection(DB, "orders").is_err(),
            "premise: the drop was judged ordinary and buried the identity whole ({how:?})"
        );
        m.apply_batch(std::slice::from_ref(&w.bind_first)).expect("the binding is stored ahead");
        release_bindings(&m, &[&w.bind_first], how);
        assert_eq!(served(&m), FIRST, "premise: the flip ({how:?})");
        the_stage_ends_as_a_floored_one(&m, FIRST, &format!("{how:?}"));
    }
}

#[test]
fn a_stage_created_below_a_drop_judged_ordinary_makes_it_logical_when_it_arrives_while_the_names_only_binding_is_parked()
 {
    // The seed of the first event of a name is also run by a stage's creation (the arm that carries no event of its own). A name whose only
    // event is parked has none in effect, so the drop that met it was judged ordinary (its stage is above the drop); the creation of a stage
    // BELOW the drop, arriving after, is a stage the drop ended the life of, and the drop is logical at once, before the binding is released
    for how in RELEASES {
        let w = world_mixed();
        assert!(
            w.stages[0].stamp.hlc < w.t && w.t < w.stages[1].stamp.hlc,
            "premise: the first stage was created below the drop and the second above it ({how:?})"
        );
        let (m, _d) = engine();
        m.apply_batch(std::slice::from_ref(&w.life[0])).expect("the first life applies");
        m.apply_batch(&carrying(&w.stages[1..], SECOND, the_copy(&w, w.t.wall_ms)))
            .expect("the second stage's creation applies, carrying the copy");
        // before anything makes the drop in effect: the copy's rows (the copy itself rode in the stage's creation)
        copy_on(&m, &w, SECOND);
        m.apply_batch(std::slice::from_ref(&w.bind_second)).expect("the binding is stored ahead");
        window(&m, std::slice::from_ref(&w.life[1]));
        assert!(
            m.get_collection(DB, "orders").is_err(),
            "premise: the drop was judged ordinary and buried the identity whole ({how:?})"
        );
        assert_eq!(
            logical_drops_in_effect(&m),
            0,
            "premise: no drop is in effect while the only binding is parked ({how:?})"
        );
        window(&m, std::slice::from_ref(&w.stages[0]));
        assert_eq!(
            logical_drops_in_effect(&m),
            1,
            "a stage created below the drop makes it a logical drop as it arrives ({how:?})"
        );
        let met_first = {
            let (r, _dr) = engine();
            r.apply_batch(std::slice::from_ref(&w.life[0])).expect("the first life applies");
            r.apply_batch(&w.stages).expect("both stages' creations apply");
            r.apply_batch(std::slice::from_ref(&w.bind_second))
                .expect("the binding is stored ahead");
            window(&r, std::slice::from_ref(&w.life[1]));
            assert_eq!(
                logical_drops_in_effect(&r),
                1,
                "premise: a drop that meets a stage below it is logical ({how:?})"
            );
            r.get_collection(DB, FIRST).is_err()
        };
        assert_eq!(
            m.get_collection(DB, FIRST).is_err(),
            met_first,
            "the stage created below the drop ends as it does on a member that met its creation first ({how:?})"
        );
        release_bindings(&m, &[&w.bind_second], how);
        assert_eq!(served(&m), SECOND, "premise: the flip ({how:?})");
        the_stage_ends_as_a_floored_one(&m, SECOND, &format!("{how:?}"));
    }
}

/// **A stand-in of two engines**, with the limit the test above states.
#[test]
fn a_drop_arriving_after_both_bindings_are_parked_floors_the_physical_that_is_served() {
    // B1, B2, the drop, then the release of both: the drop is judged ordinary (every parked binding names a stage above it), and the seed
    // runs at the release of the first of them, the only route to it
    for how in RELEASES {
        let w = world_two_writers();
        let (m, _d) = member_of_the_first_life(&w, SECOND);
        m.apply_batch(&[w.bind_first.clone(), w.bind_second.clone()])
            .expect("both bindings are stored ahead");
        window(&m, std::slice::from_ref(&w.life[1]));
        assert!(
            m.get_collection(DB, "orders").is_err(),
            "premise: the drop was judged ordinary and buried the identity whole ({how:?})"
        );
        assert_eq!(
            logical_drops_in_effect(&m),
            0,
            "premise: no event of the name is in effect, so nothing is seeded before the release ({how:?})"
        );
        copy_on(&m, &w, SECOND);
        release_bindings(&m, &[&w.bind_first, &w.bind_second], how);
        assert_eq!(served(&m), SECOND, "premise: both bindings took effect ({how:?})");
        the_stage_ends_as_a_floored_one(&m, SECOND, &format!("{how:?}"));
    }
}

// -- The definition floor travels in a snapshot page ---------------------------------------------------------------------------
//
// A page's collection state carries the sender's definition floor. The receiver adopts it only inside the coverage the page names
// (ADR-163), into its own definition floor and never into the incarnation floor, passes its clock over it, and floors what it already holds
// at or below it, entry rows and all.

fn the_stage_holds(m: &Engine, name: &str) -> bool {
    m.get_collection(DB, FIRST).expect("the stage is held").index(name).is_some()
}

/// A sender that holds the stages, so its page carries their states, and whose `FIRST` holds the definition floor `floor`.
fn a_sender_whose_stage_holds_a_floor(w: &World, floor: Hlc) -> (Arc<Engine>, tempfile::TempDir) {
    let (s, d) = engine();
    s.apply_batch(&w.stages).expect("the stages apply");
    let mut stage = s.get_collection(DB, FIRST).expect("the sender holds the stage");
    stage.definition_floor = Some(floor);
    put_meta(&s, &stage);
    (s, d)
}

fn apply_the_page(m: &Engine, sender: &Engine, id: CollectionId, page: &crate::SnapshotPage) {
    let mut progress = crate::SnapshotProgress::of_collection(id);
    m.apply_snapshot_page(sender.node_id(), &mut progress, page).expect("the page applies");
}

fn apply_whole_page(m: &Engine, sender: &Engine, page: &crate::SnapshotPage) {
    let mut progress = crate::SnapshotProgress::whole_database();
    m.apply_snapshot_page(sender.node_id(), &mut progress, page).expect("the page applies");
}

fn stage_state(page: &crate::SnapshotPage) -> &crate::CollectionState {
    page.collections
        .iter()
        .find(|c| c.db == DB && c.name == FIRST)
        .expect("premise: the whole page carries the stage")
}

/// A vector that names the author's stamps up to `wall_ms` and nothing above.
fn coverage_to(w: &World, wall_ms: u64) -> VersionVector {
    let mut vector = VersionVector::default();
    vector.observe(Stamp::new(Hlc::new(wall_ms, 0), w._author.0.node_id(), w._author.0.epoch()));
    vector
}

/// Definitions that reach the receiver's hidden `FIRST` after its floor: a second sender's whole page, whose `FIRST` holds `indexes` (its
/// creation carried them) and no floor. A page is the route a hidden stage takes a peer's definitions by after its creation: an entry
/// addressed to it is refused on the name.
fn definitions_by_a_later_page(m: &Engine, w: &World, indexes: Vec<IndexMeta>) {
    let (s, _ds) = engine();
    s.apply_batch(&carrying(&w.stages, FIRST, indexes)).expect("the stages apply");
    let page = s.snapshot_page(None, None).expect("the second sender's page");
    assert!(page.next.is_none(), "premise: whole snapshot fits in one page");
    assert_eq!(
        stage_state(&page).definition_floor,
        None,
        "premise: the second page names no floor"
    );
    apply_whole_page(m, &s, &page);
}

#[test]
fn a_definition_floor_named_by_the_senders_coverage_is_adopted_and_judges_what_arrives_after() {
    let w = world();
    let (m, _d) = member(&w);
    let (s, _ds) = a_sender_whose_stage_holds_a_floor(&w, w.t);
    let page = s.snapshot_page(None, None).expect("the sender's page");
    assert!(page.next.is_none(), "premise: whole snapshot fits in one page");
    assert_eq!(
        stage_state(&page).definition_floor,
        Some(w.t),
        "premise: the page carries the stage's definition floor"
    );
    assert_eq!(floor_of(&m, FIRST), None, "premise: the receiver's stage holds no floor");
    apply_whole_page(&m, &s, &page);
    assert_eq!(floor_of(&m, FIRST), Some(w.t), "the receiver adopts the floor the page names");
    assert_eq!(
        m.get_collection(DB, FIRST).expect("held").incarnation_floor,
        None,
        "and never as its incarnation floor"
    );
    definitions_by_a_later_page(
        &m,
        &w,
        vec![
            carried(&w, "at_floor", "t", w.t.wall_ms),
            carried(&w, "above_floor", "v", w.t.wall_ms + 3),
        ],
    );
    assert!(!the_stage_holds(&m, "at_floor"), "a definition at the floor is history on the stage");
    assert!(
        the_stage_holds(&m, "above_floor"),
        "and one above it is applied: the floor is not a wall"
    );
}

#[test]
fn a_definition_floor_the_senders_coverage_does_not_name_is_not_adopted() {
    let w = world();
    let (m, _d) = member(&w);
    let (s, _ds) = a_sender_whose_stage_holds_a_floor(&w, w.t);
    let mut page = s.snapshot_page(None, None).expect("the sender's page");
    assert!(page.next.is_none(), "premise: whole snapshot fits in one page");
    assert_eq!(
        stage_state(&page).definition_floor,
        Some(w.t),
        "premise: the page carries the stage's definition floor"
    );
    page.versions = coverage_to(&w, w.t.wall_ms - 1);
    apply_whole_page(&m, &s, &page);
    assert_eq!(
        floor_of(&m, FIRST),
        None,
        "a floor the sender's coverage does not name is not adopted"
    );
    assert_eq!(
        m.get_collection(DB, FIRST).expect("held").incarnation_floor,
        None,
        "and is not the incarnation floor either"
    );
    definitions_by_a_later_page(&m, &w, vec![carried(&w, "at_floor", "t", w.t.wall_ms)]);
    assert!(
        the_stage_holds(&m, "at_floor"),
        "nothing was floored: a definition at that floor is applied"
    );
}

#[test]
fn a_page_floor_floors_the_copy_the_receiver_already_holds_entry_rows_and_all() {
    let w = world();
    let (m, _d) = member_carrying(&w, FIRST, the_copy(&w, w.t.wall_ms));
    copy_on(&m, &w, FIRST);
    let (s, _ds) = a_sender_whose_stage_holds_a_floor(&w, w.t);
    let page = s.snapshot_page(None, None).expect("the sender's page");
    assert!(page.next.is_none(), "premise: whole snapshot fits in one page");
    assert_eq!(
        stage_state(&page).definition_floor,
        Some(w.t),
        "premise: the page carries the stage's definition floor"
    );
    apply_whole_page(&m, &s, &page);
    assert!(
        !the_stage_holds(&m, INDEX),
        "x, a definition at the floor, is gone from the stage the receiver holds"
    );
    assert_eq!(index_rows(&m, FIRST, INDEX), 0, "and none of its entry rows remain");
    assert!(
        entries_of_index(&m, FIRST, "kept") > 0,
        "kept, above the floor, stands with its entries"
    );
    assert_eq!(floor_of(&m, FIRST), Some(w.t), "and the stage holds the floor");
}

#[test]
fn a_page_floor_above_the_floor_the_receiver_holds_raises_it_and_floors_the_copy() {
    let w = world();
    let (m, _d) = member_carrying(&w, FIRST, the_copy(&w, w.t.wall_ms));
    let mut stage = m.get_collection(DB, FIRST).expect("the stage is held");
    stage.definition_floor = Some(Hlc::new(w.t.wall_ms - 5, 0));
    put_meta(&m, &stage);
    copy_on(&m, &w, FIRST);
    assert!(index_rows(&m, FIRST, INDEX) > 0, "premise: x is on the stage with entry rows");
    let (s, _ds) = a_sender_whose_stage_holds_a_floor(&w, w.t);
    let page = s.snapshot_page(None, None).expect("the sender's page");
    assert!(page.next.is_none(), "premise: whole snapshot fits in one page");
    apply_whole_page(&m, &s, &page);
    assert_eq!(
        floor_of(&m, FIRST),
        Some(w.t),
        "the floor is raised to the page's: a lower held floor does not stay"
    );
    assert_eq!(
        index_rows(&m, FIRST, INDEX),
        0,
        "and the copy at the new floor is gone, entry rows and all"
    );
}

#[test]
fn a_definition_floor_is_adopted_with_a_collection_the_receiver_creates_and_its_clock_passes_it() {
    let (s, _ds) = engine();
    s.create_collection(DB, "plain").expect("the sender's collection");
    let id = CollectionId::derive(DB, "plain");
    // above the clock, so a clock that did not pass it would mint below it
    let floor = Hlc::new(physical_now_ms() + 5_000, 0);
    let mut meta = s.get_collection(DB, "plain").expect("the sender holds it");
    meta.definition_floor = Some(floor);
    put_meta(&s, &meta);
    let mut page = s.snapshot_page(None, Some(id)).expect("the sender's page");
    assert_eq!(
        page.collections[0].definition_floor,
        Some(floor),
        "premise: the page carries the collection's definition floor"
    );
    page.versions.observe(Stamp::new(floor, s.node_id(), s.epoch()));
    let (m, _d) = engine();
    apply_the_page(&m, &s, id, &page);
    assert_eq!(
        m.get_collection(DB, "plain").expect("created").definition_floor,
        Some(floor),
        "the receiver's new collection holds the floor"
    );
    let local = vec![IndexField::ascending("t")];
    m.create_index(DB, "plain", local, false, Some("local_1".into())).expect("a local index");
    let held = m.get_collection(DB, "plain").expect("held");
    let made = held.index("local_1").and_then(|i| i.created);
    assert!(
        made.is_some_and(|created| created.hlc > floor),
        "the clock passed the floor: a definition minted after the join is not history"
    );
}

#[test]
fn a_page_floor_floors_a_validator_the_receiver_holds_at_or_below_it_and_keeps_one_above() {
    for (above_ms, floored) in [(0u64, true), (3u64, false)] {
        let w = world();
        let (m, _d) = member(&w);
        let mut stage = m.get_collection(DB, FIRST).expect("the stage is held");
        stage.validator = Some(kimmy_core::ValidatorSpec {
            schema: doc! { "bsonType": "object" },
            action: Default::default(),
            level: Default::default(),
        });
        let (node, epoch) = (w._author.0.node_id(), w._author.0.epoch());
        let changed = Hlc::new(w.t.wall_ms + above_ms, 0);
        stage.validator_changed = Some(Stamp::new(changed, node, epoch));
        put_meta(&m, &stage);
        let (s, _ds) = a_sender_whose_stage_holds_a_floor(&w, w.t);
        let page = s.snapshot_page(None, None).expect("the sender's page");
        assert!(page.next.is_none(), "premise: whole snapshot fits in one page");
        apply_whole_page(&m, &s, &page);
        let held = m.get_collection(DB, FIRST).expect("the stage is held");
        assert_eq!(
            held.validator.is_none(),
            floored,
            "a validator is floored only at or below the adopted floor ({above_ms} ms above it)"
        );
    }
}

// -- Settle tail, join floor, joiner drop-fact floor, non-event drops, and retention memory --------------------

fn assert_backup_restores(e: &Engine, what: &str) {
    let mut bytes = Vec::new();
    e.backup_to(&mut bytes, WalkScope::Background).expect("backup writes");
    let dir = tempfile::tempdir().expect("backup dir");
    let restored_path = dir.path().join("restored.redb");
    crate::backup::restore(&restored_path, &mut bytes.as_slice())
        .unwrap_or_else(|err| panic!("backup must restore cleanly ({what}): {err}"));
}

fn index_tombstone_count(e: &Engine, physical: &str) -> usize {
    let id = CollectionId::derive(DB, physical);
    e.indexes_dropped(Some(id)).expect("indexes dropped").len()
}

/// A join from a buried losing stage that carries a higher page-adopted definition floor into an
/// ALREADY-SERVED physical must floor what the served physical holds at or below the raised floor,
/// leave no synthetic index tombstone for the field's own part, and pass backup restore check 4.
#[test]
fn a_join_from_a_buried_losing_stage_into_an_already_served_physical_floors_it_and_restores() {
    let w = world();
    // Receiver M holds both stages, binds SECOND first so SECOND is ALREADY served, and holds NO drop fact >= T.
    let (m, _dm) = engine();
    m.apply_batch(&carrying(&w.stages, SECOND, the_copy(&w, w.t.wall_ms)))
        .expect("the stages apply");
    copy_on(&m, &w, SECOND);
    window(&m, std::slice::from_ref(&w.bind_second));
    assert_eq!(served(&m), SECOND, "premise: SECOND is already served");
    assert!(index_on(&m, SECOND), "premise: SECOND holds x at or below T");
    assert_eq!(floor_of(&m, SECOND), None, "premise: SECOND holds no definition floor yet");
    assert_eq!(
        crate::ended_marks::drops_floor_at(&m.db().begin_read().unwrap(), orders_id()).unwrap(),
        None,
        "premise: M holds no drop fact for orders"
    );
    assert_eq!(
        crate::ended_marks::drops_floor_at(
            &m.db().begin_read().unwrap(),
            kimmy_core::database_drop_id(DB),
        )
        .unwrap(),
        None,
        "premise: M holds no database drop fact"
    );

    // Losing stage FIRST takes definition_floor = T from a snapshot page whose sender had collected the drop fact.
    let (sender, _ds) = a_sender_whose_stage_holds_a_floor(&w, w.t);
    let page = sender.snapshot_page(None, None).expect("the sender's page");
    assert!(page.next.is_none(), "premise: whole snapshot fits in one page");
    apply_whole_page(&m, &sender, &page);
    assert_eq!(
        floor_of(&m, FIRST),
        Some(w.t),
        "premise: losing stage FIRST holds definition_floor T"
    );

    // Now the losing binding for FIRST arrives: SECOND stays served (took_effect != SECOND's binding),
    // FIRST is buried as bound-out, and its join raises SECOND's definition_floor to T.
    window(&m, std::slice::from_ref(&w.bind_first));
    assert_eq!(served(&m), SECOND, "SECOND remains served");
    assert_eq!(floor_of(&m, SECOND), Some(w.t), "SECOND's definition floor rose to T");
    assert!(
        !index_on(&m, SECOND),
        "x, stamped at or below the raised floor, must be removed from the already-served physical"
    );
    assert_eq!(index_rows(&m, SECOND, INDEX), 0, "and none of x's index entry rows remain");
    assert!(
        entries_of_index(&m, SECOND, "kept") > 0,
        "the index stamped above T remains with its entries"
    );
    assert_eq!(
        index_tombstone_count(&m, SECOND),
        0,
        "no synthetic index tombstone is written for flooring by the definition floor"
    );
    assert_backup_restores(&m, "join from losing stage into already-served physical");
}

/// A post-drop row under a later plain drop (not a register event) that holds a unique index stamped
/// at or below the plain drop must not build that index or queue any unique violation during the flip's join.
#[test]
fn a_post_drop_row_unique_index_at_or_below_a_plain_drop_is_not_built_by_the_flip_join() {
    let w = world();
    let (m, _dm) = engine();
    m.create_collection(DB, "orders").expect("identity created");
    m.apply_batch(std::slice::from_ref(&w.stages[0])).expect("FIRST stage applied");

    let wall = w.bind_first.stamp.hlc.wall_ms;
    let logical_drop_wall = wall + 10;
    let unique_wall = wall + 20;
    let plain_drop_wall = wall + 30;
    let second_stage_wall = wall + 40;

    // Bind FIRST, then drop logically at logical_drop_wall so the name reads dropped and holds a post-drop row.
    window(&m, std::slice::from_ref(&w.bind_first));
    assert_eq!(served(&m), FIRST, "premise: FIRST served");
    let logical_drop = drop_of(&w._author.0, logical_drop_wall);
    window(&m, std::slice::from_ref(&logical_drop));
    assert_eq!(logical_drops_in_effect(&m), 1, "premise: one logical drop in effect");

    // Deliver a database drop entry at plain_drop_wall (> unique_wall), which is not a register LogicalDrop event.
    let (node, epoch) = (w._author.0.node_id(), w._author.0.epoch());
    let db_drop_entry = OplogEntry {
        stamp: Stamp::new(Hlc::new(plain_drop_wall, 0), node, epoch),
        kind: OpKind::DropCollection,
        collection: kimmy_core::database_drop_id(DB),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&CollectionRef {
                db: DB.into(),
                name: kimmy_core::DATABASE_DROP_NAME.into(),
            })
            .expect("body encodes"),
        ),
        meta: None,
    };
    window(&m, std::slice::from_ref(&db_drop_entry));

    // Create SECOND strictly above plain_drop_wall and insert two duplicate documents into it so
    // building u_1 would trigger a unique violation.
    let (author2, _da2) = engine();
    author2.advance_clock_past(&Stamp::new(
        Hlc::new(second_stage_wall, 0),
        author2.node_id(),
        author2.epoch(),
    ));
    let deadline = Hlc::new(second_stage_wall + 60_000, 0);
    author2
        .create_stage(DB, SECOND, MergePolicy::Document, deadline)
        .expect("author2 creates SECOND above db drop");
    let second_stage_entry = everything(&author2)
        .into_iter()
        .find(|e| {
            e.kind == OpKind::CreateCollection && e.collection == CollectionId::derive(DB, SECOND)
        })
        .expect("SECOND stage creation entry");
    // Above the creation as it was stamped, which is by the clock where that has passed `second_stage_wall`: one writer never
    // gives two entries one stamp.
    let second_bind_wall = second_stage_entry.stamp.hlc.wall_ms + 20;
    m.apply_batch(std::slice::from_ref(&second_stage_entry)).expect("SECOND stage applied");
    let second = m.get_collection(DB, SECOND).expect("SECOND held");
    for id in [501i64, 502] {
        m.insert(&second, doc! { "_id": id, "u": 7i64 }).expect("duplicate key inserted");
    }

    // Seed u_1 into the post-drop row AFTER SECOND's creation (whose commit ran ended_marks) with
    // post_row.definition_floor below unique_wall so ONLY drops_floor covers u_1 during the join.
    {
        let txn = m.begin_write(crate::engine::WriterHolder::Ddl).expect("write txn");
        let mut row =
            crate::register::post_row(&txn, DB, "orders").expect("post row").unwrap_or_default();
        row.indexes.clear();
        row.indexes.push(IndexMeta {
            id: IndexMeta::derive_id("u_1"),
            name: "u_1".into(),
            fields: vec![IndexField::ascending("u")],
            unique: true,
            enforcement: Enforcement::Local,
            multikey: false,
            expire_after_secs: None,
            partial_filter: None,
            created: Some(Stamp::new(Hlc::new(unique_wall, 0), node, epoch)),
        });
        row.definition_floor = Some(Hlc::new(logical_drop_wall, 0));
        crate::register::write_post_row(&txn, DB, "orders", &row).expect("write post row");
        txn.commit().expect("commit");
    }
    // Verify premises right before flipping to SECOND.
    {
        let txn = m.begin_write(crate::engine::WriterHolder::Ddl).expect("read post row");
        let row =
            crate::register::post_row(&txn, DB, "orders").expect("post row").expect("present");
        assert_eq!(row.indexes.len(), 1, "premise: u_1 is in the post-drop row before the flip");
        assert_eq!(
            row.definition_floor,
            Some(Hlc::new(logical_drop_wall, 0)),
            "premise: post-drop row's own floor is below u_1"
        );
        txn.abort().expect("abort");
    }
    assert_eq!(
        logical_drops_in_effect(&m),
        2,
        "premise: the older logical drop and the database drop above FIRST are both in REGISTER"
    );
    assert_eq!(
        crate::ended_marks::drops_floor_at(
            &m.db().begin_read().unwrap(),
            kimmy_core::database_drop_id(DB),
        )
        .unwrap(),
        Some(db_drop_entry.stamp.hlc),
        "premise: database drops_floor is above u_1"
    );

    let (builds, violations) = (m.index_builds_for_tests(), m.unique_violations());
    let bind_second = bind_of(&author2, second_bind_wall, SECOND);
    window(&m, std::slice::from_ref(&bind_second));
    assert_eq!(served(&m), SECOND, "premise: SECOND is now served");
    assert!(
        m.get_collection(DB, SECOND).expect("SECOND held").index("u_1").is_none(),
        "u_1 at or below the plain drop is not present on SECOND"
    );
    assert_eq!(
        m.index_builds_for_tests(),
        builds,
        "the flip's join must not build a unique index at or below drops_floor"
    );
    assert_eq!(
        m.unique_violations(),
        violations,
        "no unique violation may be reported for an index below drops_floor"
    );
    assert_backup_restores(&m, "post-drop row unique index under plain drop");
}

/// A sender that flipped unfloored (stage carries x and no definition_floor) and a joiner that
/// holds the drop fact: after taking the sender's whole-database pages, the joiner's grant pass
/// floors x and raises definition_floor to the drop.
#[test]
fn a_joiner_holding_a_drop_fact_floors_a_stage_received_unfloored_from_a_sender() {
    let w = world();
    // Sender S flipped without knowing the drop: its stage carries x and definition_floor == None.
    let (s, _ds) = engine();
    s.create_collection(DB, "orders").expect("orders created");
    stage_copy_and_flip(&s, &w);
    assert!(index_on(&s, FIRST), "premise: sender flipped unfloored and holds x");
    assert_eq!(floor_of(&s, FIRST), None, "premise: sender's stage holds no definition floor");

    // Joiner J holds the plain drop fact at T (and no register events yet).
    let (j, _dj) = engine();
    j.apply_batch(&w.life[..2]).expect("joiner applies first life and drop at T");
    assert_eq!(
        crate::ended_marks::drops_floor_at(&j.db().begin_read().unwrap(), orders_id()).unwrap(),
        Some(w.t),
        "premise: joiner holds drop fact at T"
    );

    // Pull whole-database pages from S to J.
    let mut progress = crate::SnapshotProgress::whole_database();
    loop {
        let page = s.snapshot_page(progress.after().cloned(), None).expect("sender page");
        if let Some(st) = page.collections.iter().find(|c| c.name == FIRST) {
            assert!(st.indexes.iter().any(|i| i.name == INDEX), "premise: sender's page carries x");
            assert_eq!(st.definition_floor, None, "premise: sender's page carries no floor");
        }
        j.apply_snapshot_page(s.node_id(), &mut progress, &page).expect("apply page");
        if progress.is_complete() {
            break;
        }
    }

    assert_eq!(served(&j), FIRST, "joiner serves the stage");
    assert_eq!(floor_of(&j, FIRST), Some(w.t), "joiner's stage holds definition_floor T");
    assert!(!index_on(&j, FIRST), "x at or below T is floored on the joiner");
    assert_eq!(index_rows(&j, FIRST, INDEX), 0, "and x's entries are gone");
    assert!(entries_of_index(&j, FIRST, "kept") > 0, "kept above T stays");
    assert_backup_restores(&j, "joiner with drop fact taking unfloored stage");
}

/// A drop that is not a register event (here a database drop) arriving below a served stage, by entry
/// and by whole-database snapshot page, removes definitions at or below it and raises definition_floor.
#[test]
fn a_drop_that_is_no_register_event_arriving_below_a_served_stage_floors_it_by_entry_and_by_page() {
    let w = world();
    let db_drop_entry = OplogEntry {
        stamp: Stamp::new(w.t, w._author.0.node_id(), w._author.0.epoch()),
        kind: OpKind::DropCollection,
        collection: kimmy_core::database_drop_id(DB),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&CollectionRef {
                db: DB.into(),
                name: kimmy_core::DATABASE_DROP_NAME.into(),
            })
            .expect("body encodes"),
        ),
        meta: None,
    };
    let db_drop_hlc = db_drop_entry.stamp.hlc;
    assert!(
        db_drop_hlc < w.bind_first.stamp.hlc,
        "premise: the database drop is below the stage's binding"
    );
    // The first stage's creation carries a copy index stamped at db_drop_hlc (at or below the database drop) and a kept index above it.
    let stages = carrying(
        &w.stages,
        FIRST,
        vec![
            carried(&w, INDEX, "t", db_drop_hlc.wall_ms),
            carried(&w, "kept", "k", db_drop_hlc.wall_ms + 5),
        ],
    );

    // Leg 1: by entry.
    {
        let (m, _dm) = engine();
        m.create_collection(DB, "orders").expect("orders");
        m.apply_batch(&stages).expect("stages");
        let first = m.get_collection(DB, FIRST).expect("FIRST");
        m.insert(&first, doc! { "_id": 1i64, "t": 1i64, "k": 1i64 }).expect("doc");
        window(&m, std::slice::from_ref(&w.bind_first));
        assert_eq!(served(&m), FIRST, "premise (entry): FIRST served");
        assert!(index_on(&m, FIRST), "premise (entry): x held before drop");
        assert_eq!(floor_of(&m, FIRST), None, "premise (entry): no floor yet");

        // Deliver the database drop entry: it is below the binding's stamp and is not a register event.
        window(&m, std::slice::from_ref(&db_drop_entry));
        assert_eq!(served(&m), FIRST, "FIRST stays served (database drop is below binding)");
        assert!(
            floor_of(&m, FIRST).is_some_and(|f| f >= db_drop_hlc),
            "entry leg: definition_floor raised to the database drop"
        );
        assert!(!index_on(&m, FIRST), "entry leg: x at or below the drop is gone");
        assert_eq!(index_rows(&m, FIRST, INDEX), 0, "entry leg: x entries are gone");
        assert!(entries_of_index(&m, FIRST, "kept") > 0, "entry leg: kept above the drop remains");
        assert_backup_restores(&m, "non-event database drop by entry");
    }

    // Leg 2: by whole-database snapshot page.
    {
        let (m, _dm) = engine();
        m.create_collection(DB, "orders").expect("orders");
        m.apply_batch(&stages).expect("stages");
        let first = m.get_collection(DB, FIRST).expect("FIRST");
        m.insert(&first, doc! { "_id": 1i64, "t": 1i64, "k": 1i64 }).expect("doc");
        window(&m, std::slice::from_ref(&w.bind_first));
        assert_eq!(served(&m), FIRST, "premise (page): FIRST served");
        assert!(index_on(&m, FIRST), "premise (page): x held before page");
        assert_eq!(floor_of(&m, FIRST), None, "premise (page): no floor yet");

        // A sender that holds the database drop at db_drop_hlc.
        let (s, _ds) = engine();
        window(&s, std::slice::from_ref(&db_drop_entry));
        let mut progress = crate::SnapshotProgress::whole_database();
        loop {
            let page = s.snapshot_page(progress.after().cloned(), None).expect("sender page");
            m.apply_snapshot_page(s.node_id(), &mut progress, &page).expect("apply page");
            if progress.is_complete() {
                break;
            }
        }
        assert_eq!(served(&m), FIRST, "page leg: FIRST stays served");
        assert!(
            floor_of(&m, FIRST).is_some_and(|f| f >= db_drop_hlc),
            "page leg: definition_floor raised to the database drop"
        );
        assert!(!index_on(&m, FIRST), "page leg: x at or below the drop is gone");
        assert_eq!(index_rows(&m, FIRST, INDEX), 0, "page leg: x entries are gone");
        assert!(entries_of_index(&m, FIRST, "kept") > 0, "page leg: kept above the drop remains");
        assert_backup_restores(&m, "non-event database drop by page");
    }
}

/// After a floored flip and a retention pass that collects the drop fact, the physical's
/// definition_floor stays in place, refuses definitions at or below it (by entry and by page),
/// and is carried by read_held onto the next flip's physical.
#[test]
fn a_floored_flip_keeps_its_floor_through_retention_and_passes_it_to_the_next_flip() {
    let w = world();
    let (m, _dm) = member(&w);
    window(&m, std::slice::from_ref(&w.bind_first));
    assert_eq!(served(&m), FIRST, "premise: FIRST served");
    assert_eq!(floor_of(&m, FIRST), Some(w.t), "premise: FIRST holds floor T");

    // Collect the drop fact via retention at a cutoff past the first flip (and below the later binding).
    let cutoff = Hlc::new(w.bind_first.stamp.hlc.wall_ms + 1, 0);
    let expired = m.scan_dropped_collections(cutoff).expect("scan dropped");
    m.remove_dropped_collections(&expired, cutoff).expect("remove dropped");
    assert_eq!(
        crate::ended_marks::drop_facts_of(&m.db().begin_read().unwrap(), orders_id()).unwrap(),
        Vec::new(),
        "premise: retention collected the drop fact under orders"
    );
    assert_eq!(
        floor_of(&m, FIRST),
        Some(w.t),
        "the physical's definition_floor survives retention"
    );

    // A definition at T arriving by entry (addressed to the name, which FIRST serves) is still history on FIRST.
    let late_at_t = named_index_entry(&w._author.0, "orders", "late_entry", "t", w.t.wall_ms);
    window(&m, std::slice::from_ref(&late_at_t));
    assert!(
        !the_stage_holds(&m, "late_entry"),
        "entry at or below floor is history after retention"
    );

    // A definition at T arriving by page is still history on FIRST.
    let (s, _ds) = engine();
    s.apply_batch(&carrying(&w.stages, FIRST, vec![carried(&w, "late_page", "p", w.t.wall_ms)]))
        .expect("sender stages, its FIRST's creation carrying the index at T");
    let page = s.snapshot_page(None, None).expect("sender page");
    assert!(page.next.is_none(), "premise: whole snapshot fits in one page");
    assert!(
        stage_state(&page).indexes.iter().any(|i| i.name == "late_page"),
        "premise: whole page carries the stage's index at T"
    );
    apply_whole_page(&m, &s, &page);
    assert!(
        !the_stage_holds(&m, "late_page"),
        "page definition at or below floor is history after retention"
    );
    assert_eq!(floor_of(&m, FIRST), Some(w.t), "definition_floor unchanged");

    // Next flip to SECOND: read_held carries FIRST's own definition_floor to SECOND even with the fact gone.
    window(&m, std::slice::from_ref(&w.bind_second));
    assert_eq!(served(&m), SECOND, "premise: SECOND served");
    assert_eq!(
        floor_of(&m, SECOND),
        Some(w.t),
        "SECOND inherits the definition_floor from FIRST even after the drop fact was collected"
    );
    let late_on_second = named_index_entry(&w._author.0, "orders", "late_second", "t", w.t.wall_ms);
    window(&m, std::slice::from_ref(&late_on_second));
    assert!(
        m.get_collection(DB, SECOND).expect("SECOND held").index("late_second").is_none(),
        "a definition at or below the carried floor is history on the next physical too"
    );
}
