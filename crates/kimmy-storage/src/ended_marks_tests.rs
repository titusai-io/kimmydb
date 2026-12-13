//! What ended a collection, kept as drop facts, ended marks and the register's drop rows (`ended_marks.rs`): what each route that
//! records a drop writes, what the pass that settles a swapped name writes, what retention collects, and what a backup carries and a
//! restore refuses. Nothing reads these tables to decide anything yet, so each row reads them back and compares.

use bson::doc;
use kimmy_core::register_function::{FoldFact, FoldKind, fold};
use kimmy_core::{
    CollectionId, Epoch, Hlc, MergePolicy, NodeId, OpKind, RegisterEvent, StageInfo, Stamp,
    database_drop_id, vector_meta,
};
use redb::{ReadableDatabase, ReadableTable};

use crate::ended_marks::{self, Marks};
use crate::{Engine, RemovalTime, SnapshotProgress, WalkScope, WriterHolder, physical_now_ms};

const DB: &str = "app";
const STAGE: &str = "orders.__stg.a1";

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

fn st(wall: u64, origin: u8) -> Stamp {
    Stamp::new(Hlc::new(wall, 0), NodeId::from_bytes([origin; 16]), Epoch::ZERO)
}

fn by(e: &Engine, wall: u64) -> Stamp {
    Stamp::new(Hlc::new(wall, 0), e.node_id(), e.epoch())
}

fn id(name: &str) -> CollectionId {
    CollectionId::derive(DB, name)
}

fn shadow(name: &str) -> CollectionId {
    id(&vector_meta::shadow_name(name))
}

fn marks(e: &Engine, id: CollectionId) -> Marks {
    ended_marks::marks_of(&e.db().begin_read().unwrap(), id).unwrap()
}

fn facts(e: &Engine, scope: CollectionId) -> Vec<ended_marks::DropFact> {
    ended_marks::drop_facts_of(&e.db().begin_read().unwrap(), scope).unwrap()
}

fn register_drops(e: &Engine, logical: CollectionId) -> Vec<(Stamp, u8)> {
    ended_marks::register_drops_of(&e.db().begin_read().unwrap(), logical).unwrap()
}

fn in_txn<T>(e: &Engine, f: impl FnOnce(&redb::WriteTransaction) -> T) -> T {
    let txn = e.begin_write(WriterHolder::Ddl).unwrap();
    let out = f(&txn);
    txn.commit().unwrap();
    out
}

fn everything(from: &Engine) -> Vec<kimmy_core::OplogEntry> {
    from.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
}

fn later() {
    std::thread::sleep(std::time::Duration::from_millis(5));
}

// -- What the routes that record a drop write -------------------------------------------------------------------------------------

#[test]
fn a_collection_drop_is_one_fact_under_its_own_id_and_a_parent_mark_under_its_shadows() {
    let (e, _dir) = engine();
    e.create_collection(DB, "orders").unwrap();
    e.drop_collection(DB, "orders").unwrap();
    let dropped = e.collection_dropped_at(id("orders")).unwrap().expect("the tombstone");

    let held = facts(&e, id("orders"));
    assert_eq!(held.len(), 1, "one fact for one drop");
    assert_eq!(held[0].stamp, dropped);
    assert_eq!(
        held[0].names,
        Some((DB.into(), "orders".into())),
        "the fact keeps the names it came with"
    );
    assert_eq!(
        marks(&e, id("orders")),
        Marks::default(),
        "a drop of the collection is no mark of its own id"
    );

    assert!(facts(&e, shadow("orders")).is_empty(), "never a drop fact of the shadow, held or not");
    assert_eq!(
        marks(&e, shadow("orders")),
        Marks { by_parent: Some(dropped), ..Marks::default() },
        "the shadow's id holds the parent's drop, derived, whether or not the member held the shadow"
    );
}

#[test]
fn a_database_drop_is_one_fact_under_the_databases_id() {
    let (e, _dir) = engine();
    e.create_collection(DB, "orders").unwrap();
    e.create_collection(DB, "users").unwrap();
    e.drop_database(DB).unwrap();
    let dropped = e.database_dropped_at(DB).unwrap().expect("the database's tombstone");

    let held = facts(&e, database_drop_id(DB));
    assert_eq!(
        held.len(),
        1,
        "one fact for one database drop, however many collections it reached"
    );
    assert_eq!(held[0].stamp, dropped);
    assert_eq!(held[0].names, Some((DB.into(), kimmy_core::DATABASE_DROP_NAME.into())));
    assert!(
        marks(&e, shadow(kimmy_core::DATABASE_DROP_NAME)) == Marks::default(),
        "the database's drop id has no shadow"
    );
}

#[test]
fn a_creation_a_database_drop_refuses_marks_the_collection_and_its_shadow_by_database() {
    let (e, _dir) = engine();
    let first = st(1_000, 1);
    e.record_database_tombstone(DB, first).unwrap();
    e.record_database_refusal(DB, "orders", Hlc::new(500, 0)).unwrap();

    for name in [id("orders"), shadow("orders")] {
        assert_eq!(
            marks(&e, name),
            Marks { by_database: Some(first), ..Marks::default() },
            "the database's drop reached the id"
        );
        assert!(facts(&e, name).is_empty(), "and it is the database's fact, not the collection's");
    }
    assert_eq!(facts(&e, database_drop_id(DB)).len(), 1);
}

#[test]
fn a_later_database_drop_is_a_second_fact_and_moves_the_marks_it_follows_to_its_stamp() {
    let (e, _dir) = engine();
    let first = st(1_000, 1);
    let second = st(2_000, 1);
    e.record_database_tombstone(DB, first).unwrap();
    e.record_database_refusal(DB, "orders", Hlc::new(500, 0)).unwrap();
    e.record_database_tombstone(DB, second).unwrap();

    let held: Vec<Stamp> = facts(&e, database_drop_id(DB)).into_iter().map(|f| f.stamp).collect();
    assert_eq!(held, [first, second], "one fact for each drop");
    assert_eq!(marks(&e, id("orders")).by_database, Some(second), "the mark keeps the greater");
    assert_eq!(marks(&e, shadow("orders")).by_database, Some(second));
}

#[test]
fn a_database_drop_reached_by_an_id_alone_is_a_fact_with_no_names() {
    let (e, _dir) = engine();
    let at = st(1_000, 1);
    e.record_database_tombstone_by_id(database_drop_id(DB), at).unwrap();
    let held = facts(&e, database_drop_id(DB));
    assert_eq!(held.len(), 1);
    assert_eq!(held[0].names, None, "a drop that reached this member by an id and a stamp alone");
}

#[test]
fn a_replicated_collection_drop_writes_what_the_local_drop_writes() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    a.create_collection(DB, "orders").unwrap();
    b.apply_batch(&everything(&a)).unwrap();
    later();
    a.drop_collection(DB, "orders").unwrap();
    b.apply_batch(&everything(&a)).unwrap();
    let dropped = b.collection_dropped_at(id("orders")).unwrap().expect("the tombstone");
    assert_eq!(dropped, a.collection_dropped_at(id("orders")).unwrap().unwrap(), "premise");

    for member in [&a, &b] {
        let held = facts(member, id("orders"));
        assert_eq!(held.len(), 1);
        assert_eq!(held[0].stamp, dropped);
        assert_eq!(held[0].names, Some((DB.into(), "orders".into())));
        assert!(facts(member, shadow("orders")).is_empty());
        assert_eq!(marks(member, shadow("orders")).by_parent, Some(dropped));
    }
}

#[test]
fn a_tombstone_recorded_by_its_id_alone_is_a_fact_with_no_names() {
    let (e, _dir) = engine();
    let at = st(1_000, 1);
    e.record_collection_drop(id("orders"), at).unwrap();
    let held = facts(&e, id("orders"));
    assert_eq!(held.len(), 1);
    assert_eq!((held[0].stamp, held[0].names.clone()), (at, None));
}

#[test]
fn a_parent_drop_marks_its_shadow_by_parent_when_the_shadow_already_holds_the_tombstone() {
    let (e, _dir) = engine();
    let at = st(1_000, 1);
    // the shadow's tombstone arrives first, alone and with no names (a page or a route that delivers it before its parent's)
    e.record_collection_drop(shadow("orders"), at).unwrap();
    assert_eq!(e.collection_dropped_at(shadow("orders")).unwrap(), Some(at), "premise");
    assert_eq!(
        marks(&e, shadow("orders")).by_parent,
        None,
        "premise: nothing derived from a parent yet"
    );
    // the parent's drop at the same stamp: the batch holds only the parent, as the shadow's tombstone is not older than the drop
    e.record_ids_at(
        &[id("orders"), shadow("orders")],
        at,
        ended_marks::Cause::Drop,
        Some((DB, "orders")),
    )
    .unwrap();
    assert_eq!(
        e.collection_dropped_at(id("orders")).unwrap(),
        Some(at),
        "the parent's tombstone rose"
    );
    let held = facts(&e, id("orders"));
    assert_eq!(held.len(), 1, "the parent has its fact");
    assert_eq!((held[0].stamp, held[0].names.clone()), (at, Some((DB.into(), "orders".into()))));
    assert_eq!(
        marks(&e, shadow("orders")).by_parent,
        Some(at),
        "the shadow's parent mark comes from the parent's drop, though the batch did not hold the shadow"
    );
}

// -- The floor a page carries -----------------------------------------------------------------------------------------------------

/// The sender dropped life 1 of `shop.orders` and made life 2; the receiver holds life 1 by a snapshot.
fn the_receiver_holds_the_life_before() -> (Engine, Engine, [tempfile::TempDir; 2]) {
    let (a, da) = engine();
    let (b, db) = engine();
    let first = a.create_collection("shop", "orders").unwrap();
    a.insert(&first, doc! { "_id": 1 }).unwrap();
    pull_all(&b, &a);
    later();
    a.drop_collection("shop", "orders").unwrap();
    a.finish_purges_now().unwrap();
    later();
    let second = a.create_collection("shop", "orders").unwrap();
    a.insert(&second, doc! { "_id": 2 }).unwrap();
    // the sender no longer holds the tombstone: the page carries the floor alone
    let txn = a.begin_write(WriterHolder::Ddl).unwrap();
    txn.open_table(crate::tables::COLLECTIONS_DROPPED)
        .unwrap()
        .remove(CollectionId::derive("shop", "orders").0)
        .unwrap();
    txn.commit().unwrap();
    (a, b, [da, db])
}

fn pull_all(into: &Engine, from: &Engine) {
    let mut progress = SnapshotProgress::whole_database();
    while !progress.is_complete() {
        let page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        into.apply_snapshot_page(from.node_id(), &mut progress, &page).unwrap();
    }
}

#[test]
fn the_floor_branch_that_ends_a_life_writes_the_floor_mark_and_its_drop_fact() {
    let (a, b, _dirs) = the_receiver_holds_the_life_before();
    let orders = CollectionId::derive("shop", "orders");
    let page = a.snapshot_page(None, Some(orders)).unwrap();
    let mut state = page.collections[0].clone();
    let floor = state.incarnation_floor.expect("premise: the page carries the floor");
    // the page's life is not above its floor, so the page's floor ends the standing life
    state.created = floor;
    b.bury_the_life_this_one_followed(&state, &page.versions, None).unwrap();

    let at = marks(&b, orders).by_floor.expect("the floor mark");
    assert_eq!(at.hlc, floor, "a floor is the hlc of a drop, and nothing else");
    let held = facts(&b, orders);
    assert!(
        held.iter().any(|fact| fact.stamp == at),
        "the floor's drop is a fact of the collection: {held:?}"
    );
}

#[test]
fn the_floor_branch_that_keeps_a_life_writes_the_floor_mark_too() {
    let (a, b, _dirs) = the_receiver_holds_the_life_before();
    let orders = CollectionId::derive("shop", "orders");
    let page = a.snapshot_page(None, Some(orders)).unwrap();
    let state = &page.collections[0];
    let floor = state.incarnation_floor.expect("premise: the page carries the floor");
    assert!(state.created > floor, "premise: the page's life stands above its floor");
    b.bury_the_life_this_one_followed(state, &page.versions, None).unwrap();
    assert_eq!(marks(&b, orders).by_floor.map(|s| s.hlc), Some(floor));
}

#[test]
fn the_floor_branch_that_only_sweeps_a_standing_life_writes_nothing() {
    let (a, b, _dirs) = the_receiver_holds_the_life_before();
    let orders = CollectionId::derive("shop", "orders");
    let page = a.snapshot_page(None, Some(orders)).unwrap();
    let mut state = page.collections[0].clone();
    // a floor below the life standing here: that life began after the drop, so it owes a sweep and the page's floor ends nothing
    let standing = b.get_collection("shop", "orders").unwrap();
    state.incarnation_floor = Some(Hlc::new(standing.created.wall_ms.saturating_sub(1), 0));
    assert!(
        crate::late_drop::owes_a_sweep(&standing, state.incarnation_floor.unwrap()),
        "premise: the standing life owes the sweep"
    );
    b.bury_the_life_this_one_followed(&state, &page.versions, None).unwrap();

    assert_eq!(marks(&b, orders).by_floor, None, "the first branch writes no floor");
    assert!(facts(&b, orders).is_empty(), "and no fact");
}

// -- The pass that settles a swapped name -----------------------------------------------------------------------------------------

struct Swapped {
    e: Engine,
    _dir: tempfile::TempDir,
    created: Stamp,
    deadline: Hlc,
}

/// A member with the stage of `orders` made by a local `create_stage`, whose deadline is a minute away.
fn with_a_stage() -> Swapped {
    let (e, dir) = engine();
    let deadline = Hlc::new(physical_now_ms() + 60_000, 0);
    e.create_stage(DB, STAGE, MergePolicy::Document, deadline).unwrap();
    let created = everything(&e)
        .into_iter()
        .find(|x| x.kind == OpKind::CreateCollection && x.collection == id(STAGE))
        .expect("the stage's creation entry")
        .stamp;
    Swapped { e, _dir: dir, created, deadline }
}

fn put(e: &Engine, stamp: Stamp, event: RegisterEvent) {
    in_txn(e, |txn| {
        crate::register::put(txn, DB, "orders", stamp, event).unwrap();
    });
}

fn bind() -> RegisterEvent {
    RegisterEvent::Bind { physical: STAGE.into() }
}

/// The answer the function gives for the facts a test knows it wrote, built here and not by the pass.
fn the_function_says(
    swapped: &Swapped,
    more: &[(Stamp, FoldKind)],
) -> kimmy_core::register_function::Answer {
    let mut facts = vec![FoldFact {
        stamp: swapped.created,
        kind: FoldKind::StageCreate {
            physical: STAGE.into(),
            stage: StageInfo { deadline: swapped.deadline },
        },
    }];
    facts.extend(more.iter().map(|(stamp, kind)| FoldFact { stamp: *stamp, kind: kind.clone() }));
    fold("orders", &facts)
}

#[test]
fn the_register_mark_of_every_physical_and_its_shadow_is_what_the_function_answers() {
    let swapped = with_a_stage();
    let e = &swapped.e;
    let bound = by(e, swapped.deadline.wall_ms);
    let dropped = by(e, swapped.deadline.wall_ms + 5);
    put(e, bound, bind());
    put(e, dropped, RegisterEvent::LogicalDrop);

    let answer = the_function_says(
        &swapped,
        &[
            (bound, FoldKind::Bind { physical: STAGE.into() }),
            (dropped, FoldKind::Drop { database_drop: None }),
        ],
    );
    let stage_ends = answer.dead.get(STAGE).copied();
    let identity_ends = answer.superseded.get("orders").copied().flatten();
    assert!(
        stage_ends.is_some() || identity_ends.is_some(),
        "premise: the function ends something for this world"
    );
    assert_eq!(marks(e, id(STAGE)).by_register, stage_ends, "the stage");
    assert_eq!(marks(e, shadow(STAGE)).by_register, stage_ends, "the stage's shadow, held or not");
    assert_eq!(marks(e, id("orders")).by_register, identity_ends, "the identity");
    assert_eq!(marks(e, shadow("orders")).by_register, identity_ends, "the identity's shadow");
}

#[test]
fn the_pass_overwrites_a_register_mark_and_clears_one_the_function_does_not_hold() {
    let swapped = with_a_stage();
    let e = &swapped.e;
    let bound = by(e, swapped.deadline.wall_ms);
    put(e, bound, bind());
    let answer = the_function_says(&swapped, &[(bound, FoldKind::Bind { physical: STAGE.into() })]);
    let true_stage = answer.dead.get(STAGE).copied();
    let true_identity = answer.superseded.get("orders").copied().flatten();

    // a mark another build or damage left, on the ids the pass writes, and one the register never names
    in_txn(e, |txn| {
        for owned in [id(STAGE), id("orders"), shadow(STAGE)] {
            ended_marks::set_marks_for_test(txn, owned, |m| m.by_register = Some(st(77, 7)))
                .unwrap();
        }
        ended_marks::set_marks_for_test(txn, id("unrelated"), |m| m.by_register = Some(st(78, 7)))
            .unwrap();
        ended_marks::note_name(DB, "orders");
    });
    assert_eq!(marks(e, id(STAGE)).by_register, true_stage, "overwritten, not raised");
    assert_eq!(marks(e, id("orders")).by_register, true_identity);
    assert_eq!(marks(e, shadow(STAGE)).by_register, true_stage);
    assert_eq!(
        marks(e, id("unrelated")).by_register,
        Some(st(78, 7)),
        "the pass writes only for the names it was asked about"
    );
}

#[test]
fn a_logical_drop_is_a_register_drop_row_and_stays_when_no_drop_fact_does() {
    let swapped = with_a_stage();
    let e = &swapped.e;
    let dropped = by(e, swapped.deadline.wall_ms + 5);
    put(e, by(e, swapped.deadline.wall_ms), bind());
    put(e, dropped, RegisterEvent::LogicalDrop);
    assert_eq!(register_drops(e, id("orders")), [(dropped, 1)], "kind 1, a drop of the collection");
}

#[test]
fn a_commit_that_touched_no_swapped_name_writes_no_register_mark() {
    let (e, _dir) = engine();
    e.create_collection(DB, "orders").unwrap();
    e.drop_collection(DB, "orders").unwrap();
    for target in [id("orders"), shadow("orders")] {
        assert_eq!(marks(&e, target).by_register, None);
    }
    assert!(register_drops(&e, id("orders")).is_empty());
}

// -- Retention --------------------------------------------------------------------------------------------------------------------

fn collect_at(e: &Engine, cutoff: Hlc) {
    let expired = e.scan_dropped_collections(cutoff).unwrap();
    e.remove_dropped_collections(&expired, cutoff).unwrap();
}

#[test]
fn retention_removes_the_facts_and_marks_of_a_tombstone_it_collects() {
    let (e, _dir) = engine();
    e.create_collection(DB, "orders").unwrap();
    e.drop_collection(DB, "orders").unwrap();
    e.finish_purges_now().unwrap();
    let dropped = e.collection_dropped_at(id("orders")).unwrap().unwrap();
    assert_eq!(facts(&e, id("orders")).len(), 1, "premise");
    collect_at(&e, Hlc::new(dropped.hlc.wall_ms + 1_000, 0));
    assert!(
        e.collection_dropped_at(id("orders")).unwrap().is_none(),
        "premise: the tombstone is collected"
    );
    assert!(facts(&e, id("orders")).is_empty(), "the fact goes with it");
}

#[test]
fn retention_removes_a_shadows_parent_mark_with_the_shadows_tombstone() {
    let (e, _dir) = engine();
    e.create_collection(DB, "orders").unwrap();
    e.drop_collection(DB, "orders").unwrap();
    e.finish_purges_now().unwrap();
    let dropped = e.collection_dropped_at(id("orders")).unwrap().unwrap();
    collect_at(&e, Hlc::new(dropped.hlc.wall_ms + 1_000, 0));
    assert!(e.collection_dropped_at(shadow("orders")).unwrap().is_none(), "premise");
    assert_eq!(marks(&e, shadow("orders")), Marks::default());
}

#[test]
fn retention_keeps_a_fact_at_or_above_its_cutoff() {
    let (e, _dir) = engine();
    let old = st(1_000, 1);
    let newer = st(9_000, 1);
    in_txn(&e, |txn| {
        ended_marks::set_fact_for_test(txn, id("orders"), &old, Some((DB, "orders"))).unwrap();
        ended_marks::set_fact_for_test(txn, id("orders"), &newer, Some((DB, "orders"))).unwrap();
        // the tombstone stands at the older stamp, as one that a later fact of the id has not yet raised
        txn.open_table(crate::tables::COLLECTIONS_DROPPED)
            .unwrap()
            .insert(id("orders").0, crate::codec::oplog_key(&old).as_slice())
            .unwrap();
    });
    collect_at(&e, Hlc::new(5_000, 0));
    let left: Vec<Stamp> = facts(&e, id("orders")).into_iter().map(|f| f.stamp).collect();
    assert_eq!(left, [newer], "only the fact below the cutoff goes");
}

#[test]
fn retention_never_collects_the_register_mark_or_the_register_drop_rows() {
    let swapped = with_a_stage();
    let e = &swapped.e;
    let dropped = by(e, swapped.deadline.wall_ms + 5);
    put(e, by(e, swapped.deadline.wall_ms), bind());
    put(e, dropped, RegisterEvent::LogicalDrop);
    let before = (marks(e, id(STAGE)), marks(e, id("orders")), register_drops(e, id("orders")));
    // the tombstones of the name's collections, however old
    in_txn(e, |txn| {
        for tombstoned in [id("orders"), id(STAGE)] {
            txn.open_table(crate::tables::COLLECTIONS_DROPPED)
                .unwrap()
                .insert(tombstoned.0, crate::codec::oplog_key(&st(1, 1)).as_slice())
                .unwrap();
        }
    });
    collect_at(e, Hlc::new(physical_now_ms() * 4, 0));
    let after = (marks(e, id(STAGE)), marks(e, id("orders")), register_drops(e, id("orders")));
    assert_eq!(
        after, before,
        "the register's answer does not depend on how long a fact outlives its retention"
    );
}

#[test]
fn a_pass_that_follows_a_removal_changes_no_register_mark() {
    let swapped = with_a_stage();
    let e = &swapped.e;
    put(e, by(e, swapped.deadline.wall_ms), bind());
    put(e, by(e, swapped.deadline.wall_ms + 5), RegisterEvent::LogicalDrop);
    let before = marks(e, id(STAGE));
    e.forget_collection_drop_for_test(id("orders")).unwrap();
    in_txn(e, |_| ended_marks::note_name(DB, "orders"));
    assert_eq!(marks(e, id(STAGE)), before);
}

// -- The backup -------------------------------------------------------------------------------------------------------------------

fn rows(e: &Engine, which: ended_marks::Carried) -> Vec<(Vec<u8>, Vec<u8>)> {
    ended_marks::carried_rows(&e.db().begin_read().unwrap(), which).unwrap()
}

#[test]
fn a_backup_carries_the_three_tables_as_stored_and_the_restore_checks_them() {
    let swapped = with_a_stage();
    let e = &swapped.e;
    // just above the stage's creation, so that the member's own later writes carry the version vector past them
    let just_above = |n: u16| {
        let at = swapped.created.hlc;
        Stamp::new(Hlc::new(at.wall_ms, at.counter + n), e.node_id(), e.epoch())
    };
    put(e, just_above(1), bind());
    put(e, just_above(2), RegisterEvent::LogicalDrop);
    e.create_collection(DB, "users").unwrap();
    e.drop_collection(DB, "users").unwrap();
    e.record_database_tombstone("other", st(1_000, 1)).unwrap();

    let all = [
        ended_marks::Carried::Facts,
        ended_marks::Carried::Marks,
        ended_marks::Carried::RegisterDrops,
    ];
    for which in all {
        assert!(!rows(e, which).is_empty(), "premise: {which:?} holds rows");
    }
    let mut out = Vec::new();
    e.backup_to(&mut out, WalkScope::Request).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    crate::backup::restore(&path, &mut out.as_slice()).unwrap();
    let restored = Engine::open(&path).unwrap();
    for which in all {
        assert_eq!(rows(&restored, which), rows(e, which), "{which:?} as stored");
    }
}

fn refused_by_the_check(e: &Engine, tamper: impl FnOnce(&redb::WriteTransaction)) -> String {
    let txn = e.begin_write(WriterHolder::Ddl).unwrap();
    tamper(&txn);
    let verdict = ended_marks::check_restored(&txn);
    txn.abort().unwrap();
    verdict.expect_err("the check refuses").to_string()
}

#[test]
fn the_restore_check_accepts_what_the_writers_wrote() {
    let swapped = with_a_stage();
    let e = &swapped.e;
    put(e, by(e, swapped.deadline.wall_ms), bind());
    e.create_collection(DB, "users").unwrap();
    e.drop_collection(DB, "users").unwrap();
    let txn = e.begin_write(WriterHolder::Ddl).unwrap();
    ended_marks::check_restored(&txn).expect("a store the writers wrote is as they wrote it");
    txn.abort().unwrap();
}

#[test]
fn the_restore_check_refuses_a_floor_mark_with_no_drop_fact() {
    let (e, _dir) = engine();
    let at = st(1_000, 1);
    let said = refused_by_the_check(&e, |txn| {
        txn.open_table(crate::tables::COLLECTIONS_DROPPED)
            .unwrap()
            .insert(id("orders").0, crate::codec::oplog_key(&at).as_slice())
            .unwrap();
        ended_marks::set_marks_for_test(txn, id("orders"), |m| m.by_floor = Some(at)).unwrap();
    });
    assert!(said.contains("floor mark with no drop fact"), "{said}");
}

#[test]
fn the_restore_check_refuses_a_mark_its_tombstone_does_not_reach() {
    let (e, _dir) = engine();
    let said = refused_by_the_check(&e, |txn| {
        ended_marks::set_marks_for_test(txn, id("orders"), |m| m.by_database = Some(st(1_000, 1)))
            .unwrap();
    });
    assert!(said.contains("tombstone does not reach"), "{said}");
}

#[test]
fn the_restore_check_refuses_a_fact_whose_names_derive_another_scope() {
    let (e, _dir) = engine();
    let said = refused_by_the_check(&e, |txn| {
        ended_marks::set_fact_for_test(txn, id("orders"), &st(1_000, 1), Some((DB, "users")))
            .unwrap();
    });
    assert!(said.contains("names derive another scope"), "{said}");
}

#[test]
fn the_restore_check_refuses_a_register_mark_with_no_name_to_explain_it() {
    let (e, _dir) = engine();
    let said = refused_by_the_check(&e, |txn| {
        ended_marks::set_marks_for_test(txn, id("orders"), |m| m.by_register = Some(st(5, 5)))
            .unwrap();
    });
    assert!(said.contains("no name in the register to explain it"), "{said}");
}

/// A swapped name whose register ends something, on a member that holds its marks as the writers wrote them.
fn a_register_that_ends_something() -> (Swapped, (Marks, Marks, Marks)) {
    let swapped = with_a_stage();
    let e = &swapped.e;
    let bound = by(e, swapped.deadline.wall_ms);
    let dropped = by(e, swapped.deadline.wall_ms + 5);
    put(e, bound, bind());
    put(e, dropped, RegisterEvent::LogicalDrop);
    let right = (marks(e, id(STAGE)), marks(e, shadow(STAGE)), marks(e, id("orders")));
    assert!(
        right.0.by_register.is_some() || right.2.by_register.is_some(),
        "premise: the register ends something"
    );
    (swapped, right)
}

#[test]
fn the_restore_writes_the_register_mark_when_the_backup_carried_none() {
    let (swapped, right) = a_register_that_ends_something();
    let e = &swapped.e;
    let txn = e.begin_write(WriterHolder::Ddl).unwrap();
    // a backup of a build that wrote no mark: none carried
    for which in [id(STAGE), shadow(STAGE), id("orders")] {
        ended_marks::set_marks_for_test(&txn, which, |m| m.by_register = None).unwrap();
    }
    ended_marks::check_restored(&txn).expect("a backup that carried no register mark is restored");
    let after = (
        ended_marks::marks_in_txn(&txn, id(STAGE)).unwrap(),
        ended_marks::marks_in_txn(&txn, shadow(STAGE)).unwrap(),
        ended_marks::marks_in_txn(&txn, id("orders")).unwrap(),
    );
    txn.abort().unwrap();
    assert_eq!(after, right, "the marks are what the register's rows answer");
}

#[test]
fn the_restore_refuses_a_carried_register_mark_that_differs_from_the_one_its_rows_derive() {
    let (swapped, _right) = a_register_that_ends_something();
    let said = refused_by_the_check(&swapped.e, |txn| {
        // a wrong mark under an id the register explains
        ended_marks::set_marks_for_test(txn, id(STAGE), |m| m.by_register = Some(st(5, 5)))
            .unwrap();
    });
    assert!(said.contains("differs from the one its rows derive"), "{said}");
}

#[test]
fn the_restore_refuses_a_carried_register_mark_under_an_id_whose_rows_derive_none() {
    // a stage and no event: the register names the name and ends nothing of it
    let swapped = with_a_stage();
    assert_eq!(marks(&swapped.e, id(STAGE)).by_register, None, "premise: the rows derive no mark");
    let said = refused_by_the_check(&swapped.e, |txn| {
        ended_marks::set_marks_for_test(txn, id(STAGE), |m| m.by_register = Some(st(5, 5)))
            .unwrap();
    });
    assert!(said.contains("differs from the one its rows derive"), "{said}");
}

/// The register lost its binding row, and the carried mark is the only witness that it was there.
#[test]
fn the_restore_refuses_a_backup_whose_register_lost_an_event_the_carried_mark_still_counts() {
    let (swapped, _right) = a_register_that_ends_something();
    let gone =
        crate::register::remove_event_rows_valued_for_test(&swapped.e, bind().encode().as_slice());
    assert_eq!(gone, 1, "premise: one binding event row");
    let said = refused_by_the_check(&swapped.e, |_| {});
    assert!(said.contains("differs from the one its rows derive"), "{said}");
}

// -- What two members that met the same drops by different routes hold --------------------------------------------------------------

/// What `e` answers for `id`: the newest stamp that ended it and its floor, the two derived answers a reader of these tables uses.
fn answers(e: &Engine, id: CollectionId) -> (Option<Stamp>, Option<Hlc>) {
    let txn = e.db().begin_read().unwrap();
    (ended_marks::ended_through(&txn, id).unwrap(), ended_marks::drops_floor(&txn, id).unwrap())
}

fn own_entries(e: &Engine, after: &[kimmy_core::OplogEntry]) -> Vec<kimmy_core::OplogEntry> {
    let origin = e.origin();
    everything(e).into_iter().filter(|x| x.stamp.origin() == origin && !after.contains(x)).collect()
}

/// A far cutoff: retention at it collects every tombstone the test made.
fn past_every_drop() -> Hlc {
    Hlc::new(physical_now_ms() + 3_600_000, 0)
}

/// What a backup of `e` restores to: a member opened over the restored file.
fn backed_up_and_restored(e: &Engine) -> (Engine, tempfile::TempDir) {
    let mut out = Vec::new();
    e.backup_to(&mut out, WalkScope::Request).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    crate::backup::restore(&path, &mut out.as_slice()).unwrap();
    (Engine::open(&path).unwrap(), dir)
}

fn assert_alike(world: &str, ids: &[(&str, CollectionId)], a: (&str, &Engine), b: (&str, &Engine)) {
    for (what, which) in ids {
        assert_eq!(
            answers(a.1, *which),
            answers(b.1, *which),
            "{world}, {what}: {} and {} answer differently",
            a.0,
            b.0
        );
    }
}

/// F2-b, world 1: one drop of `orders`. B takes it by entries and C, which never held `orders`, by a whole page. B holds the drop as the
/// parent mark of the shadow and no fact; C holds a fact under the shadow with no names.
struct OneDrop {
    b: Engine,
    c: Engine,
    _dirs: Vec<tempfile::TempDir>,
}

fn one_drop_by_entries_and_by_a_whole_page() -> OneDrop {
    let (a, da) = engine();
    let (b, db) = engine();
    let (c, dc) = engine();
    a.create_collection(DB, "orders").unwrap();
    later();
    a.drop_collection(DB, "orders").unwrap();
    b.apply_batch(&everything(&a)).unwrap();
    pull_all(&c, &a);
    OneDrop { b, c, _dirs: vec![da, db, dc] }
}

fn world_one_ids() -> [(&'static str, CollectionId); 3] {
    [
        ("the collection", id("orders")),
        ("its shadow", shadow("orders")),
        ("the database's drop", database_drop_id(DB)),
    ]
}

/// F2-b-1: the two answer alike, or a reader that asks after the floor of the shadow is told two different things by two members that
/// met one drop.
#[test]
fn one_drop_by_entries_and_by_a_whole_page_answers_the_same_end_and_floor_under_every_id() {
    let world = one_drop_by_entries_and_by_a_whole_page();
    assert_alike("one drop", &world_one_ids(), ("B", &world.b), ("C", &world.c));
    let (_, floor) = answers(&world.b, shadow("orders"));
    assert!(floor.is_some(), "premise: the shadow has a floor to agree on");
}

/// F2-b, world 2: a shadow ended by a database's drop. P refuses the creation of the shadow as history of that drop (`by_parent`), and Q
/// holds the collection and sweeps it and its shadow by the drop (`by_database`).
struct ShadowBothWays {
    p: Engine,
    q: Engine,
    _dirs: Vec<tempfile::TempDir>,
}

fn a_shadow_refused_by_a_database_drop_and_one_swept_by_it() -> ShadowBothWays {
    let (a, da) = engine();
    let (d, dd) = engine();
    let (p, dp) = engine();
    let (q, dq) = engine();
    a.create_collection(DB, "orders").unwrap();
    let base = everything(&a);
    d.apply_batch(&base).unwrap();
    q.apply_batch(&base).unwrap();
    later();
    d.drop_database(DB).unwrap();
    // the database's own drop entry alone: what a member that never held the collection is sent, and what the sweep acts on
    let mut drop = own_entries(&d, &base);
    drop.retain(|x| x.collection == database_drop_id(DB));
    assert_eq!(drop.len(), 1, "premise: the database's drop is one entry");
    p.apply_batch(&drop).unwrap();
    q.apply_batch(&drop).unwrap();
    let at = p.database_dropped_at(DB).unwrap().expect("P holds the database's drop");
    assert_eq!(q.database_dropped_at(DB).unwrap(), Some(at), "premise: both hold one drop");
    p.record_a_shadow_refused_as_history(DB, &vector_meta::shadow_name("orders"), Hlc::new(1, 0))
        .unwrap();
    assert_eq!(
        marks(&p, shadow("orders")).by_parent,
        Some(at),
        "premise: the refusal wrote the parent mark under the shadow"
    );
    assert_eq!(
        marks(&q, shadow("orders")).by_database,
        Some(at),
        "premise: the sweep wrote the database mark under the shadow"
    );
    ShadowBothWays { p, q, _dirs: vec![da, dd, dp, dq] }
}

fn world_two_ids() -> [(&'static str, CollectionId); 2] {
    [("its shadow", shadow("orders")), ("the database's drop", database_drop_id(DB))]
}

/// The refusal and the sweep answer alike: the floor reads both `by_parent` and `by_database` and says one thing.
#[test]
fn a_shadow_refused_by_a_database_drop_and_one_swept_by_it_answer_the_same_end_and_floor() {
    let world = a_shadow_refused_by_a_database_drop_and_one_swept_by_it();
    assert_alike("shadow refused and swept", &world_two_ids(), ("P", &world.p), ("Q", &world.q));
    let (_, floor) = answers(&world.p, shadow("orders"));
    assert!(floor.is_some(), "premise: the shadow has a floor to agree on");
}

/// F2-b-3: after retention collects past the drop, the two members of each world still answer alike. A mark kept with no fact, or a fact
/// with no mark, is a member that is ended (or floored) where its peer is not.
#[test]
fn the_members_of_each_f2b_world_answer_alike_after_retention_collects_past_the_drop() {
    let one = one_drop_by_entries_and_by_a_whole_page();
    for e in [&one.b, &one.c] {
        collect_at(e, past_every_drop());
    }
    assert_alike("one drop, after retention", &world_one_ids(), ("B", &one.b), ("C", &one.c));

    let two = a_shadow_refused_by_a_database_drop_and_one_swept_by_it();
    for e in [&two.p, &two.q] {
        collect_at(e, past_every_drop());
    }
    assert_alike("shadow, after retention", &world_two_ids(), ("P", &two.p), ("Q", &two.q));
}

/// F2-b-4: the same after a backup and restore of each member: a restored member answers what it answered, and the two answer alike.
#[test]
fn the_members_of_each_f2b_world_answer_alike_after_a_backup_and_restore_of_each() {
    let one = one_drop_by_entries_and_by_a_whole_page();
    let (b, _db) = backed_up_and_restored(&one.b);
    let (c, _dc) = backed_up_and_restored(&one.c);
    assert_alike("one drop, B restored", &world_one_ids(), ("B", &one.b), ("B restored", &b));
    assert_alike("one drop, C restored", &world_one_ids(), ("C", &one.c), ("C restored", &c));
    assert_alike("one drop, after restore", &world_one_ids(), ("B", &b), ("C", &c));

    let two = a_shadow_refused_by_a_database_drop_and_one_swept_by_it();
    let (p, _dp) = backed_up_and_restored(&two.p);
    let (q, _dq) = backed_up_and_restored(&two.q);
    assert_alike("shadow, P restored", &world_two_ids(), ("P", &two.p), ("P restored", &p));
    assert_alike("shadow, Q restored", &world_two_ids(), ("Q", &two.q), ("Q restored", &q));
    assert_alike("shadow, after restore", &world_two_ids(), ("P", &p), ("Q", &q));
}

/// Two concurrent ordinary drops of `orders` (D1 < D2) reach X as D2 then D1 and Y as D1 then D2, with `orders` not swapped.
/// A tombstone that does not rise writes no fact, so X holds [D2] and Y [D1, D2]. The name then becomes swapped (the same stage and the
/// same binding on both), and the settle pass reads the drops seen. The two members answer
/// alike through the derived answers, which a missing lower fact cannot move: `ended_through` and `drops_floor` of every id of the name,
/// the PRESENCE of `by_register`, the physical the name serves and the collections held. It does not claim equal raw facts or equal
/// `by_register` values (an accepted difference, with no row).
#[test]
fn two_ordinary_drops_in_either_order_leave_the_same_derived_answers_once_the_name_is_swapped() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let (s, _ds) = engine();
    let (x, _dx) = engine();
    let (y, _dy) = engine();
    a.create_collection(DB, "orders").unwrap();
    let base = everything(&a);
    for m in [&b, &s, &x, &y] {
        m.apply_batch(&base).unwrap();
    }
    later();
    a.drop_collection(DB, "orders").unwrap();
    later();
    b.drop_collection(DB, "orders").unwrap();
    let from_a = own_entries(&a, &base);
    let from_b = own_entries(&b, &base);
    x.apply_batch(&from_b).unwrap();
    x.apply_batch(&from_a).unwrap();
    y.apply_batch(&from_a).unwrap();
    y.apply_batch(&from_b).unwrap();
    // the name becomes swapped: one stage, made on a member that never met a drop, and one binding of it, the same on both
    let deadline = Hlc::new(physical_now_ms() + 60_000, 0);
    s.create_stage(DB, STAGE, MergePolicy::Document, deadline).unwrap();
    let stage = own_entries(&s, &base);
    let bound = st(deadline.wall_ms, 9);
    for m in [&x, &y] {
        m.apply_batch(&stage).unwrap();
        put(m, bound, bind());
    }
    let ids = [
        ("orders", id("orders")),
        ("the stage", id(STAGE)),
        ("orders' shadow", shadow("orders")),
        ("the stage's shadow", shadow(STAGE)),
    ];
    assert_alike("two drops, either order", &ids, ("X", &x), ("Y", &y));
    for (what, which) in ids {
        assert_eq!(
            marks(&x, which).by_register.is_some(),
            marks(&y, which).by_register.is_some(),
            "by_register presence of {what}"
        );
    }
    let served = |e: &Engine| e.resolve(DB, "orders").map(|r| r.physical).ok();
    assert_eq!(served(&x), served(&y), "the physical the name serves");
    let held = |e: &Engine| -> Vec<String> {
        let mut names: Vec<String> =
            e.all_collections().unwrap().into_iter().map(|c| c.name).collect();
        names.sort();
        names
    };
    assert_eq!(held(&x), held(&y), "the collections held");
    assert!(answers(&x, id("orders")).0.is_some(), "premise: the identity is ended on both");
}

/// The world of the old tombstone table of an id the register owns: A drops `orders` at D1 and B, which never met D1, at D2 (D1 < D2); a
/// member Z, that met neither, writes a document between them. X then takes B's page and A's, and Y takes A's page and B's, and every
/// member takes every other's page twice more. Returns A, B, X, Y and the write Z made, with the directories that keep them open.
struct TwoDrops {
    members: [Engine; 4],
    insert: kimmy_core::OplogEntry,
    _dirs: Vec<tempfile::TempDir>,
}

fn two_drops_met_by_pages_in_either_order() -> TwoDrops {
    two_drops_met_in_either_order(Meet::Pages)
}

/// How the members of the two-drops world take what the others hold.
#[derive(Clone, Copy)]
enum Meet {
    Pages,
    Entries,
}

impl Meet {
    fn take(self, into: &Engine, from: &Engine) {
        match self {
            Meet::Pages => pull_all(into, from),
            Meet::Entries => {
                // as a pull makes it: windows of the sender's entries, until the member is no longer behind
                for _ in 0..8 {
                    let theirs = from.version_vector().unwrap();
                    let mine = into.witnessed_vector().unwrap();
                    let Some(start) = mine.behind(&theirs) else { return };
                    let window = from
                        .entries_for_peer_marked(
                            start,
                            1024,
                            Some(&mine),
                            &[],
                            WalkScope::Background,
                        )
                        .unwrap();
                    let mut outcome = crate::SyncOutcome::default();
                    into.apply_peer_window_into(
                        &theirs,
                        Some(&mine),
                        &window.entries,
                        crate::PeerWindow {
                            scanned_to: window.scanned_to,
                            exhausted: window.exhausted,
                            passed_through: None,
                            asked_partial: false,
                        },
                        &mut outcome,
                    )
                    .unwrap();
                    into.finish_purges_now().unwrap();
                }
            }
        }
    }
}

fn two_drops_met_in_either_order(meet: Meet) -> TwoDrops {
    let mut dirs = Vec::new();
    let mut open = || {
        let (e, dir) = engine();
        dirs.push(dir);
        e
    };
    let (a, b, x, y, z) = (open(), open(), open(), open(), open());
    a.create_collection(DB, "orders").unwrap();
    let deadline = Hlc::new(physical_now_ms() + 60_000, 0);
    a.create_stage(DB, STAGE, MergePolicy::Document, deadline).unwrap();
    let base = own_entries(&a, &[]);
    for m in [&b, &x, &y, &z] {
        m.apply_batch(&base).unwrap();
    }
    later();
    a.drop_collection(DB, "orders").unwrap();
    later();
    let coll = z.get_collection(DB, "orders").unwrap();
    z.insert(&coll, doc! { "_id": 1, "v": "written between the drops" }).unwrap();
    later();
    b.drop_collection(DB, "orders").unwrap();
    let insert =
        own_entries(&z, &[]).into_iter().find(|x| x.kind.is_document()).expect("the write Z made");
    meet.take(&x, &b);
    meet.take(&x, &a);
    meet.take(&y, &a);
    meet.take(&y, &b);
    for _ in 0..2 {
        for (into, from) in
            [(&x, &y), (&y, &x), (&a, &b), (&b, &a), (&x, &a), (&y, &b), (&a, &x), (&b, &y)]
        {
            meet.take(into, from);
        }
    }
    TwoDrops { members: [a, b, x, y], insert, _dirs: dirs }
}

/// The ids of the name in that world that the register owns, and the database's drop: those a reader of the tables is asked about and
/// that every member answers alike. **A shadow's id is not among them** (see [`the_shadows_of_orders_agree_on_their_creation_floor`]).
fn the_ids_of_orders() -> [(&'static str, CollectionId); 3] {
    [
        ("orders", id("orders")),
        ("the stage", id(STAGE)),
        ("the database's drop", database_drop_id(DB)),
    ]
}

/// What every re-pointed reader of "is this id ended" and "what is its floor" says of `ids` on `e`, one line each.
fn what_the_readers_say(e: &Engine, ids: &[(&str, CollectionId)]) -> Vec<String> {
    let mut said = Vec::new();
    let ended = e.ended_ids().unwrap().into_iter().collect::<std::collections::BTreeMap<_, _>>();
    let tombstones = e.collection_tombstones().unwrap();
    for (what, which) in ids {
        said.push(format!("{what}: ended_at {:?}", e.ended_at(*which).unwrap()));
        said.push(format!("{what}: floor {:?}", e.floor_of_id(*which).unwrap()));
        said.push(format!("{what}: ended_ids {:?}", ended.get(which)));
        said.push(format!("{what}: divergence tombstone {:?}", tombstones.get(which)));
        said.push(format!("{what}: derived {:?}", answers(e, *which)));
    }
    said.push(format!("removal_time {:?}", e.removal_time(DB, "orders").unwrap()));
    said
}

/// The old tombstone table keeps the first tombstone a member took for an id the register owns, and pages do not move it, so
/// two members that met the same two drops in two orders held different tombstones through every reader of a dropped collection.
/// Every reader that asks whether an id is ended, or for its floor, answers alike on all four members, because none
/// reads the old table for an id the register decides. (The old tombstones may differ for good: an accepted difference, with no row.)
#[test]
fn two_drops_met_in_either_order_by_pages_are_read_alike_by_every_reader() {
    let world = two_drops_met_by_pages_in_either_order();
    let ids = the_ids_of_orders();
    let [a, b, x, y] = &world.members;
    let said = what_the_readers_say(x, &ids);
    for (name, e) in [("A", a), ("B", b), ("Y", y)] {
        assert_eq!(
            what_the_readers_say(e, &ids),
            said,
            "{name} and X read the same drops differently"
        );
    }
    assert!(
        said.iter().any(|line| line.starts_with("orders: ended_at Some")),
        "premise: orders is ended: {said:?}"
    );
}

/// F2-b-5, the entries variant: the same two drops, met as entries and not as pages. Every reader answers alike on all four members for
/// the ids the register owns.
#[test]
fn two_drops_met_in_either_order_by_entries_are_read_alike_by_every_reader() {
    let world = two_drops_met_in_either_order(Meet::Entries);
    let ids = the_ids_of_orders();
    let [a, b, x, y] = &world.members;
    let said = what_the_readers_say(x, &ids);
    for (name, e) in [("A", a), ("B", b), ("Y", y)] {
        assert_eq!(
            what_the_readers_say(e, &ids),
            said,
            "{name} and X read the same drops differently"
        );
    }
}

fn the_shadows_of_orders() -> [(&'static str, CollectionId); 2] {
    [("orders' shadow", shadow("orders")), ("the stage's shadow", shadow(STAGE))]
}

/// The shadow leg: the dropper of D2 (B) holds the register's burial under the shadow and no fact (`record_collection_drop_in`
/// Deferring the carried burial of the shadow of an id the register owns leaves every member holding `by_register` alone
/// under the shadow.
#[test]
fn the_shadows_of_the_name_are_read_alike_by_every_reader_when_the_drops_were_met_by_pages() {
    let world = two_drops_met_by_pages_in_either_order();
    let ids = the_shadows_of_orders();
    let [a, b, x, y] = &world.members;
    let said = what_the_readers_say(x, &ids);
    for (name, e) in [("A", a), ("B", b), ("Y", y)] {
        assert_eq!(what_the_readers_say(e, &ids), said, "{name} and X read a shadow differently");
    }
}

/// The same shadow leg where the drops were met as entries.
#[test]
fn the_shadows_of_the_name_are_read_alike_by_every_reader_when_the_drops_were_met_by_entries() {
    let world = two_drops_met_in_either_order(Meet::Entries);
    let ids = the_shadows_of_orders();
    let [a, b, x, y] = &world.members;
    let said = what_the_readers_say(x, &ids);
    for (name, e) in [("A", a), ("B", b), ("Y", y)] {
        assert_eq!(what_the_readers_say(e, &ids), said, "{name} and X read a shadow differently");
    }
}

/// In that world, a write stamped between D1 and D2 reaches X and Y. Whether it is kept or refused, and what the collection
/// then lists, must not depend on the order the pages came in. Every re-pointed reader of the floor (the floor
/// of an id, a state's floor taken from a collection row) answers the same on all four members: the register has buried the identity,
/// so the write is HISTORY at every reader whatever its stamp (it is above D1 and below D2, and a floor that stopped at either would
/// call it history on one reading and not on the other), and `removal_time` is a finite stamp (the burial or the newest drop of the name), the same on all four.
#[test]
fn a_write_between_two_drops_is_judged_alike_by_members_that_met_the_drops_in_either_order() {
    let world = two_drops_met_by_pages_in_either_order();
    let [a, b, x, y] = &world.members;
    let (d1, d2) = (
        a.collection_dropped_at(id("orders")).unwrap().expect("A holds a drop"),
        b.collection_dropped_at(id("orders")).unwrap().expect("B holds a drop"),
    );
    assert!(
        d1.hlc < world.insert.stamp.hlc && world.insert.stamp.hlc < d2.hlc,
        "premise: the write is stamped between the two drops"
    );
    let floors = |e: &Engine| {
        let mut row = e.get_collection(DB, STAGE).unwrap();
        row.id = id("orders");
        row.name = "orders".into();
        let txn = e.db().begin_read().unwrap();
        (
            e.floor_of_id(id("orders")).unwrap(),
            ended_marks::floor_for(&txn, &row).unwrap(),
            format!("{:?}", e.removal_time(DB, "orders").unwrap()),
        )
    };
    let wanted = floors(a);
    let write = world.insert.stamp.hlc;
    // decided by presence: the identity has the register's mark on every member, so every reader of history answers `Ended`, and
    // the write between the drops is history at each of them
    assert_eq!(
        wanted.0,
        Some(ended_marks::Floor::Ended),
        "premise: floor_of_id says ended for all time"
    );
    assert_eq!(
        wanted.1,
        Some(ended_marks::Floor::Ended),
        "premise: floor_for says ended for all time"
    );
    assert!(
        wanted.0.is_some_and(|floor| floor.covers(write)),
        "the write between the drops is history at floor_of_id"
    );
    assert!(
        wanted.1.is_some_and(|floor| floor.covers(write)),
        "the write between the drops is history at floor_for"
    );
    // the removal time is a finite stamp, never a maximum: the newer of the burial and the newest drop row of the name
    let time_of_the_end = {
        use ended_marks::EndedReads;
        let txn = a.db().begin_read().unwrap();
        let burial = ended_marks::marks_of(&txn, id("orders"))
            .unwrap()
            .by_register
            .expect("the register's mark")
            .hlc;
        let rows = txn.register_drop_rows(id("orders")).unwrap();
        rows.iter().map(|(stamp, _)| stamp.hlc).fold(burial, Ord::max)
    };
    assert_eq!(
        wanted.2,
        format!("{:?}", RemovalTime::Complete(time_of_the_end)),
        "premise: removal_time is the finite time the life ended"
    );
    for (name, e) in [("B", b), ("X", x), ("Y", y)] {
        assert_eq!(floors(e), wanted, "{name}: the floor every reader gives");
    }
    let verdict = |e: &Engine| {
        let outcome = e.apply_batch(std::slice::from_ref(&world.insert)).unwrap();
        let unapplied = e
            .db()
            .begin_read()
            .unwrap()
            .open_table(crate::tables::OPLOG_UNAPPLIED)
            .unwrap()
            .get(crate::codec::oplog_key(&world.insert.stamp).as_slice())
            .unwrap()
            .is_some();
        (
            outcome.applied > 0 || !unapplied,
            outcome.superseded,
            everything(e).iter().any(|held| held.stamp == world.insert.stamp),
            e.list_collections(DB).unwrap().into_iter().map(|c| c.name).collect::<Vec<_>>(),
            floors(e),
        )
    };
    let (vx, vy) = (verdict(x), verdict(y));
    eprintln!("X (B's page first): {vx:?}\nY (A's page first): {vy:?}");
    assert!(!vx.0, "refused as history");
    assert_eq!(vx.0, vy.0, "kept or refused");
    assert_eq!(vx.1, 1, "counted as superseded");
    assert_eq!(vx.1, vy.1, "superseded count");
    assert_eq!(vx.2, vy.2, "kept in the log for peers");
    assert_eq!(vx.3, vy.3, "what is listed");
    assert_eq!(vx.4, vy.4, "the floors, after the write");
}

/// F2-b-div: the divergence check is quiet in that world. Its local state reads the ends this member holds: for two members that met the
/// same drops in two orders it must be one answer, and a peer's collection is then judged against the same drop on both.
#[test]
fn the_divergence_check_is_quiet_between_members_that_met_the_drops_in_either_order() {
    use crate::divergence::{LocalState, PeerAnswer, compare};
    let world = two_drops_met_by_pages_in_either_order();
    let [a, b, x, y] = &world.members;
    // the ends of the ids the register owns and of the database (the shadows' leg is its own row, below)
    let ends = |e: &Engine| {
        let mut ends = e.collection_tombstones().unwrap();
        ends.retain(|which, _| ![shadow("orders"), shadow(STAGE)].contains(which));
        ends
    };
    let tombstones = ends(x);
    assert!(
        tombstones.contains_key(&id("orders")),
        "premise: orders is ended on X: {tombstones:?}"
    );
    for (name, e) in [("A", a), ("B", b), ("Y", y)] {
        assert_eq!(ends(e), tombstones, "{name}: the ends the check compares are X's");
    }
    let state = |e: &Engine| LocalState {
        collections: e.all_collection_ids().unwrap(),
        dropped: e.collection_tombstones().unwrap(),
        probe: None,
    };
    let answer = |e: &Engine| PeerAnswer {
        collections: e.all_collection_ids().unwrap(),
        incarnations: e.collection_incarnations().unwrap(),
        probe_count: None,
    };
    for (mine, theirs) in [(x, y), (y, x), (a, y), (b, x), (x, a), (y, b)] {
        let findings = compare(&state(mine), &answer(theirs));
        assert!(findings.existence.is_empty(), "the existence half is quiet: {findings:?}");
    }
}

/// The divergence check shadow leg: the ends the divergence check compares for the shadows of the name are one answer on every member.
#[test]
fn the_divergence_check_compares_one_end_for_the_shadows_of_the_name() {
    let world = two_drops_met_by_pages_in_either_order();
    let [a, b, x, y] = &world.members;
    let ends = |e: &Engine| {
        let mut ends = e.collection_tombstones().unwrap();
        ends.retain(|which, _| [shadow("orders"), shadow(STAGE)].contains(which));
        ends
    };
    for (name, e) in [("A", a), ("B", b), ("Y", y)] {
        assert_eq!(ends(e), ends(x), "{name}: the shadows' ends the check compares are X's");
    }
}

/// U-drops_floor: what `drops_floor` counts. The facts, the register's drop rows, and the drops that reached an id as its parent's
/// (`by_parent`) or its database's (`by_database`); not `by_register` (a burial's stamp, which may be a binding's) and not `by_floor` (a
/// page's floor, which comes with a fact).
#[test]
fn the_floor_of_an_id_counts_facts_register_drops_parent_and_database_drops_and_not_the_register_mark_or_a_pages_floor()
 {
    let (e, _dir) = engine();
    let which = id("orders");
    let (low, mid, high) = (st(1_000, 1), st(2_000, 2), st(3_000, 3));
    let floor = |e: &Engine| answers(e, which).1;
    let ended = |e: &Engine| answers(e, which).0;
    assert_eq!((floor(&e), ended(&e)), (None, None), "premise: nothing");
    in_txn(&e, |txn| {
        ended_marks::set_marks_for_test(txn, which, |m| m.by_register = Some(high)).unwrap();
    });
    assert_eq!(
        (floor(&e), ended(&e)),
        (None, Some(high)),
        "by_register ends the id and floors nothing"
    );
    in_txn(&e, |txn| {
        ended_marks::set_marks_for_test(txn, which, |m| m.by_floor = Some(high)).unwrap();
    });
    assert_eq!(floor(&e), None, "by_floor alone floors nothing: a page's floor comes with a fact");
    in_txn(&e, |txn| {
        ended_marks::set_marks_for_test(txn, which, |m| *m = Marks::default()).unwrap();
        ended_marks::set_marks_for_test(txn, which, |m| m.by_parent = Some(mid)).unwrap();
    });
    assert_eq!((floor(&e), ended(&e)), (Some(mid.hlc), Some(mid)), "by_parent counts");
    in_txn(&e, |txn| {
        ended_marks::set_marks_for_test(txn, which, |m| {
            *m = Marks::default();
            m.by_database = Some(low);
        })
        .unwrap();
    });
    assert_eq!((floor(&e), ended(&e)), (Some(low.hlc), Some(low)), "by_database counts");
    in_txn(&e, |txn| {
        ended_marks::set_register_drop_for_test(txn, which, &mid, false).unwrap();
    });
    assert_eq!(
        floor(&e),
        Some(mid.hlc),
        "a register drop row counts, and the newest of the two wins"
    );
    in_txn(&e, |txn| {
        ended_marks::set_fact_for_test(txn, which, &high, None).unwrap();
    });
    assert_eq!(floor(&e), Some(high.hlc), "a fact counts");
    in_txn(&e, |txn| {
        ended_marks::set_marks_for_test(txn, which, |m| m.by_parent = Some(st(9_000, 1))).unwrap();
    });
    assert_eq!(
        (floor(&e), ended(&e)),
        (Some(Hlc::new(9_000, 0)), Some(st(9_000, 1))),
        "a newer parent drop moves both: the answer is the max over every source"
    );
}

/// **R1'.** The drop floor that feeds a definition floor, for an id the register owns, leaves the drop FACTS out (where a member recorded a
/// drop is no property of the id) and keeps the register's drop rows, the parent's and the database's marks; the register's burial stamp
/// is not a boundary of the life and does not count. For an id it does not own the old tombstone answers, as before.
#[test]
fn the_definition_floor_of_an_owned_id_leaves_the_facts_out_and_keeps_the_rows_and_the_parent_and_database_marks()
 {
    let (e, _dir) = engine();
    let which = id("orders");
    let floor = |e: &Engine| {
        ended_marks::definition_floor_at(&e.db().begin_read().unwrap(), which).unwrap()
    };
    in_txn(&e, |txn| {
        ended_marks::set_marks_for_test(txn, which, |m| m.by_register = Some(st(99_000, 1)))
            .unwrap();
        ended_marks::set_fact_for_test(txn, which, &st(9_000, 2), None).unwrap();
    });
    assert_eq!(floor(&e), None, "a fact and the burial stamp: neither counts");
    in_txn(&e, |txn| {
        ended_marks::set_register_drop_for_test(txn, which, &st(3_000, 1), false).unwrap();
    });
    assert_eq!(floor(&e), Some(Hlc::new(3_000, 0)), "a register drop row counts");
    in_txn(&e, |txn| {
        ended_marks::set_marks_for_test(txn, which, |m| m.by_parent = Some(st(4_000, 1))).unwrap();
    });
    assert_eq!(floor(&e), Some(Hlc::new(4_000, 0)), "a parent's drop counts");
    in_txn(&e, |txn| {
        ended_marks::set_marks_for_test(txn, which, |m| m.by_database = Some(st(5_000, 1)))
            .unwrap();
    });
    assert_eq!(floor(&e), Some(Hlc::new(5_000, 0)), "a database's drop counts");
    // an id the register does not own: the old tombstone, as drops_floor_at gives it
    let plain = id("plain");
    in_txn(&e, |txn| {
        txn.open_table(crate::tables::COLLECTIONS_DROPPED)
            .unwrap()
            .insert(plain.0, crate::codec::oplog_key(&st(6_000, 1)).as_slice())
            .unwrap();
    });
    assert_eq!(
        ended_marks::definition_floor_at(&e.db().begin_read().unwrap(), plain).unwrap(),
        Some(Hlc::new(6_000, 0)),
        "an id the register does not own: its tombstone"
    );
}

/// A reader asks whether the register has marked an id. Once it has, the id is the register's: the old tombstone is not read,
/// and neither are the facts under it, whatever the member holds, so the answer is the mark's value alone.
#[test]
fn a_reader_asks_for_the_presence_of_the_register_mark_and_never_its_value() {
    let (e, _dir) = engine();
    let which = id("orders");
    let ended = |e: &Engine| e.ended_at(which).unwrap();
    // no mark: the old tombstone answers
    in_txn(&e, |txn| {
        txn.open_table(crate::tables::COLLECTIONS_DROPPED)
            .unwrap()
            .insert(which.0, crate::codec::oplog_key(&st(5_000, 1)).as_slice())
            .unwrap();
    });
    assert_eq!(ended(&e), Some(st(5_000, 1)), "no mark: the tombstone");
    // a mark BELOW the tombstone, whose value would say "not ended after 100": presence makes the id the register's, and the old table
    // is not read, so the answer is the derived one, which here is the mark
    in_txn(&e, |txn| {
        ended_marks::set_marks_for_test(txn, which, |m| m.by_register = Some(st(100, 1))).unwrap();
    });
    assert_eq!(
        ended(&e),
        Some(st(100, 1)),
        "a mark: the derived answer, not the tombstone, whatever the value"
    );
    // a fact above the mark is NOT read: a fact is where THIS member recorded a drop, and a member that took the same drop after
    // the swap holds none, so counting it would give two answers for one ended id
    in_txn(&e, |txn| {
        ended_marks::set_fact_for_test(txn, which, &st(7_000, 2), None).unwrap();
    });
    assert_eq!(ended(&e), Some(st(100, 1)), "a fact above the mark: not read, the mark is the end");
    // the mark moves and the answer follows it, above the fact or below
    in_txn(&e, |txn| {
        ended_marks::set_marks_for_test(txn, which, |m| m.by_register = Some(st(9_999, 1)))
            .unwrap();
    });
    assert_eq!(ended(&e), Some(st(9_999, 1)), "the mark above every fact is the end");
    assert!(
        ended_marks::register_mark_present(&e.db().begin_read().unwrap(), which).unwrap(),
        "present"
    );
    assert!(
        !ended_marks::register_mark_present(&e.db().begin_read().unwrap(), id("users")).unwrap(),
        "absent for an id that holds none"
    );
}

/// U-presence-stays, the retention leg, world 1: the register's mark of the identity is PRESENT and unchanged after retention collects a
/// plain drop of the logical name that sorts below the stage. The world is drop@D (a plain drop of `orders`, before any swap), the stage S
/// created above it and its binding above that. Retention past D removes the drop fact and the tombstone; the function over what is
/// left still ends the identity at the binding (`superseded` is the binding's, from the event and not from the drop), so the pass that
/// retention's commit runs writes the same stamp and the identity stays the register's.
#[test]
fn u_presence_stays_through_retention_of_a_plain_drop_below_the_stage() {
    u_presence_through_retention(false);
}

/// U-presence-stays, the retention leg, world 2: drop@6, stage S16, stage S18 (its deadline between the bindings), bind S16@25 and bind
/// S16@33, with retention past 6. The second binding of S16 is history (REG-1b), so `superseded` is the FIRST binding's, and retention of
/// the drop leaves it, and the identity's mark, as they were.
#[test]
fn u_presence_stays_through_retention_with_a_stage_bound_twice() {
    u_presence_through_retention(true);
}

fn u_presence_through_retention(two_stages_and_two_bindings: bool) {
    const SECOND: &str = "orders.__stg.b2";
    let swapped = with_a_stage();
    let e = &swapped.e;
    let created = swapped.created;
    let mut bindings =
        vec![Stamp::new(Hlc::new(created.hlc.wall_ms + 1, 0), e.node_id(), e.epoch())];
    if two_stages_and_two_bindings {
        later();
        // S18's deadline lies between the two bindings, (31, between 25 and 33)
        let deadline = Hlc::new(physical_now_ms() + 200, 0);
        e.create_stage(DB, SECOND, MergePolicy::Document, deadline).unwrap();
        let second = everything(e)
            .into_iter()
            .find(|x| x.kind == OpKind::CreateCollection && x.collection == id(SECOND))
            .expect("the second stage's creation entry")
            .stamp;
        assert!(created < second, "premise: S16 was created before S18");
        let first = Stamp::new(Hlc::new(second.hlc.wall_ms + 5, 0), e.node_id(), e.epoch());
        let again = Stamp::new(Hlc::new(deadline.wall_ms + 4, 0), e.node_id(), e.epoch());
        assert!(
            second.hlc < first.hlc && first.hlc < deadline && deadline < again.hlc,
            "premise: S18's deadline lies between the bindings"
        );
        bindings = vec![first, again];
    }
    let dropped = Stamp::new(Hlc::new(created.hlc.wall_ms - 10, 0), e.node_id(), e.epoch());
    assert!(
        dropped < created && created < bindings[0],
        "premise: drop, then the stage, then its binding"
    );
    in_txn(e, |txn| {
        ended_marks::set_fact_for_test(txn, id("orders"), &dropped, Some((DB, "orders"))).unwrap();
        txn.open_table(crate::tables::COLLECTIONS_DROPPED)
            .unwrap()
            .insert(id("orders").0, crate::codec::oplog_key(&dropped).as_slice())
            .unwrap();
        for at in &bindings {
            crate::register::put(txn, DB, "orders", *at, bind()).unwrap();
        }
    });
    let answer_of = |e: &Engine| {
        let txn = e.begin_write(WriterHolder::Ddl).unwrap();
        let (answer, _, _) = ended_marks::fold_of_what_is_held(&txn, DB, "orders").unwrap();
        drop(txn);
        answer
    };
    let before = answer_of(e);
    let stamp = before
        .superseded
        .get("orders")
        .copied()
        .flatten()
        .expect("premise: the identity is superseded");
    assert_eq!(
        stamp, bindings[0],
        "premise: the FIRST binding supersedes the identity (REG-1b: the second binding of S16 is history)"
    );
    assert_eq!(
        marks(e, id("orders")).by_register,
        Some(stamp),
        "premise: the pass wrote the identity's mark from `superseded`, whatever it gave"
    );
    assert_eq!(marks(e, shadow("orders")).by_register, Some(stamp), "premise: and its shadow's");
    assert_eq!(facts(e, id("orders")).len(), 1, "premise: the plain drop's fact is held");
    assert!(
        register_drops(e, id("orders")).is_empty(),
        "premise: a plain drop is no register drop row"
    );

    collect_at(e, Hlc::new(created.hlc.wall_ms - 5, 0));

    assert!(
        e.collection_dropped_at(id("orders")).unwrap().is_none(),
        "premise: retention collected the tombstone"
    );
    assert!(facts(e, id("orders")).is_empty(), "premise: the drop fact below the cutoff is gone");
    let after = answer_of(e);
    assert_eq!(
        after.superseded.get("orders"),
        before.superseded.get("orders"),
        "the identity's `superseded` is unchanged by the removal of the drop"
    );
    assert_eq!(after.dead, before.dead, "and so is `dead`");
    assert_eq!(
        marks(e, id("orders")).by_register,
        Some(stamp),
        "the identity is still the register's, with the same stamp"
    );
    assert_eq!(marks(e, shadow("orders")).by_register, Some(stamp), "and so is its shadow");
}

/// A write of `name` made by a member that holds it, restamped by `wall_ms` of a node of its own: an entry addressed to the collection
/// `name`, to give a member that holds none.
fn a_write_to(name: &str, wall_ms: u64) -> kimmy_core::OplogEntry {
    let (x, _dx) = engine();
    x.create_collection_with_policy(DB, name, MergePolicy::Document, None).unwrap();
    let held = x.get_collection(DB, name).unwrap();
    x.insert(&held, doc! { "_id": 1, "text": "a late write" }).unwrap();
    let mut entry = everything(&x).pop().expect("the insert");
    assert_eq!(entry.collection, id(name), "premise: addressed to the collection");
    entry.stamp = Stamp::new(Hlc::new(wall_ms, 0), NodeId::from_bytes([9; 16]), entry.stamp.epoch);
    entry
}

/// G-d1, leg one: an entry for a collection this member does not hold, whose id the register has put a mark under (the identity of a swapped
/// name that is bound out), is history at ANY stamp: above the mark's stamp and below it alike, with no tombstone to find and no stop. The
/// mark's presence decides, never its value. A plain name keeps the old arms: with a tombstone it is history by the tombstone, with neither
/// the batch stops at it.
#[test]
fn g_d1_leg_one_an_entry_for_a_bound_out_identity_with_no_collection_is_history() {
    let swapped = with_a_stage();
    let e = &swapped.e;
    let bound = by(e, swapped.deadline.wall_ms);
    put(e, bound, bind());
    let mark =
        marks(e, id("orders")).by_register.expect("premise: the register marked the identity");
    assert_eq!(mark, bound, "premise: at the binding");
    assert!(
        e.get_collection(DB, "orders").is_err(),
        "premise: no collection is held under the identity"
    );
    assert_eq!(
        e.collection_dropped_at(id("orders")).unwrap(),
        None,
        "premise: and no tombstone says why"
    );
    // a plain name that was dropped here: only the tombstone says so
    e.create_collection(DB, "notes").unwrap();
    e.drop_collection(DB, "notes").unwrap();
    assert!(
        e.collection_dropped_at(id("notes")).unwrap().is_some(),
        "premise: the plain name's tombstone"
    );
    assert_eq!(marks(e, id("notes")).by_register, None, "premise: and no mark");
    assert_eq!(marks(e, id("ghost")).by_register, None, "premise: nor for a name never held");

    let judged = |name: &str, wall_ms: u64| {
        let outcome = e.apply_batch(&[a_write_to(name, wall_ms)]).unwrap();
        (outcome.superseded, outcome.unknown_collection)
    };
    let above = mark.hlc.wall_ms + 1_000;
    let below = mark.hlc.wall_ms - 1_000;
    assert_eq!(judged("orders", above), (1, 0), "above the mark: history, no stop");
    assert_eq!(judged("orders", below), (1, 0), "below the mark: history, no stop");
    // above the tombstone a plain name is made again from its row; at or below it the tombstone says the write is history
    let tombstone = e.collection_dropped_at(id("notes")).unwrap().unwrap().hlc.wall_ms;
    assert_eq!(
        judged("notes", tombstone - 1_000),
        (1, 0),
        "a plain name with a tombstone: history by the tombstone, as before"
    );
    assert_eq!(
        judged("ghost", above),
        (0, 1),
        "a plain name with neither: the batch stops, as before"
    );
}

/// G-shadow-id: no shadow id is ever a register identity. The register owns an identity, the stages and the recreations of a name; a
/// vector shadow's id is only ever marked (`by_register`), and a reader that asks "does the register own this id" must not take a shadow
/// for a name.
#[test]
fn no_shadow_id_is_a_register_identity_or_a_stage() {
    let swapped = with_a_stage();
    let e = &swapped.e;
    put(e, by(e, swapped.deadline.wall_ms), bind());
    let owned = in_read(e, crate::register::owned_ids);
    assert!(
        owned.contains(&id("orders")) && owned.contains(&id(STAGE)),
        "premise: the name is owned: {owned:?}"
    );
    for name in ["orders", STAGE] {
        let shadow = shadow(name);
        assert!(!owned.contains(&shadow), "{name}'s shadow is not owned");
        assert!(
            !in_read(e, |txn| crate::register::owns_id(txn, shadow)),
            "{name}'s shadow is not owned by id"
        );
        assert!(
            marks(e, shadow).by_register.is_some() || name == STAGE,
            "{name}'s shadow carries the register's mark, which is how a reader finds it"
        );
    }
}

fn in_read<T>(e: &Engine, f: impl FnOnce(&redb::ReadTransaction) -> crate::error::Result<T>) -> T {
    f(&e.db().begin_read().unwrap()).unwrap()
}

/// G-old-table: the old tombstone table is opened, and the two functions that read it called, only by the sites listed here, each with its
/// reason, and by no reader of "is this ended" or "what is the floor". Closed-world in both directions, in the form of `BOUNDED_READS` in
/// `tests/walks_stop.rs`: a site not listed is refused, and a site listed that no longer touches the table is refused too.
///
/// A site is a function of a production source (the part before its `#[cfg(test)] mod tests`, and no `*_tests.rs`).
const OLD_TABLE_SITES: &[(&str, &str)] = &[
    ("tables::<module>", "the table's definition"),
    (
        "ended_marks::old_tombstone",
        "the old tombstone read the derived readers fall back to, for an id the register does not decide",
    ),
    (
        "ended_marks::ended_ids",
        "the divergence listing: the tombstones of the ids the register does not decide",
    ),
    (
        "ended_marks::check_restored",
        "the restore's check that every mark is reached by its tombstone: the dual-write's own consistency",
    ),
    ("engine::open_cleared_forced", "creates the table at an open"),
    (
        "engine::collection_dropped_at",
        "the raw accessor (the public API and the writers' pre-checks); readers use ended_at",
    ),
    ("engine::collection_dropped_at_in", "the raw accessor in a caller's transaction"),
    (
        "engine::collections_dropped",
        "the raw list a page carries (the sender side) and a test lists; readers use ended_ids",
    ),
    (
        "engine::record_collection_drop_as",
        "WRITER: the tombstone and its pre-check (skip a drop already held at or above)",
    ),
    ("engine::record_collection_drops_as", "WRITER: a batch of tombstones"),
    (
        "engine::metadata_high_water",
        "the clock's high water: the highest stamp of anything held, tombstones included, whoever decides the id",
    ),
    (
        "engine::create_collection_in_txn",
        "WRITER: the database's drop expanded onto a collection's tombstone; AND the CREATION ARM, which asks the tombstone of its own id until `Change::CreationArm` hands it to the register (a creation of an owned name is made and buried by the pass in the same commit, which writes the tombstone; refusing it as history writes none)",
    ),
    (
        "engine::tombstone_listed_stages_in_txn",
        "WRITER: a stage's tombstone, its own pre-check (skip a stage already tombstoned) and the database drop it re-dates",
    ),
    ("engine::bury_standing_in_txn", "WRITER: the burial's tombstone"),
    (
        "database_tombstone::record_database_tombstone_named",
        "WRITER pre-check: skip a database drop already held at or above",
    ),
    (
        "database_tombstone::record_database_tombstone_in",
        "WRITER: the database's tombstone, and the expansion onto the collections it reaches",
    ),
    ("database_tombstone::record_ids_at", "WRITER pre-check: skip an id already held at or above"),
    (
        "late_drop::drop_keeping_later_writes_with",
        "WRITER: the tombstone of a replicated drop, and its newer-than-held test",
    ),
    (
        "late_drop::judge_a_shadows_drop_by_its_parent",
        "WRITER: the shadow's tombstone, and its newer-than-held test",
    ),
    (
        "register::seed_from_the_tombstone",
        "the register's SEED: reads the identity's tombstone as the input of a register that holds no event of the name yet, before the id is the register's",
    ),
    (
        "register::seed_above_the_grant",
        "the register's SEED from the receiver's own tombstone above a page's grant",
    ),
    ("register::seed_by_id_above_the_grant", "the register's SEED by id, as the previous"),
    (
        "register::options_rows_nothing_holds",
        "retention of the options rows: a row is held while a tombstone of its id is held",
    ),
    ("register::remove_options_rows", "retention of the options rows, re-checked under the writer"),
    ("gc::scan_dropped_collections", "RETENTION: finds the tombstones past the cutoff"),
    ("gc::remove_dropped_collections_after", "RETENTION: removes them, and their facts and marks"),
    (
        "purge::owed_purges",
        "PURGE queue: finds the ids a tombstone says were dropped and that still hold rows",
    ),
    (
        "purge::forget_collection_leaving_rows",
        "an operator hook that forgets a tombstone and leaves its rows",
    ),
    ("backup::<module>", "the backup's table tag"),
    ("backup::backup_to", "BACKUP carries the table as stored"),
    ("backup::restore_to_temp", "RESTORE writes the table as stored"),
    (
        "tombstone_horizon::forget_collection_drop_for_test",
        "a test hook that forgets a tombstone whole",
    ),
    (
        "snapshot::snapshot_page",
        "WRITER-SIDE carry: whole-database page list of non-owned tombstones filtered by owned_ids (including shadows)",
    ),
    (
        "snapshot::apply_carried_drops",
        "WRITER pre-check: skip carried drops already held at or above in the tombstone table",
    ),
    (
        "snapshot::judge_a_stage_a_page_made",
        "SEED pre-check: skip seeding a stage from a tombstone already covered by the page's grant",
    ),
    (
        "sync::apply_ddl",
        "CREATION ARM pre-check (paired with engine::create_collection_in_txn): awaits Change::CreationArm",
    ),
    (
        "sync::append_replicated_ddl_recording",
        "WRITER pre-check (the `owed` filter) and tombstone write",
    ),
];

/// Every reader of the old tombstone table has been re-pointed to `ended_marks`.
const OLD_TABLE_READERS_AWAITING_VS: &[(&str, &str)] = &[];

#[test]
fn only_the_listed_sites_touch_the_old_tombstone_table() {
    let mut found: std::collections::BTreeMap<String, Vec<usize>> = Default::default();
    for (name, text) in sources() {
        if name.ends_with("_tests.rs") {
            continue;
        }
        let production = text.split("#[cfg(test)]\nmod tests").next().unwrap();
        let mut current = "<module>".to_string();
        for (n, line) in production.lines().enumerate() {
            let code = line.trim_start();
            let mut words = code;
            for prefix in ["pub(crate) ", "pub(super) ", "pub ", "async ", "const ", "unsafe "] {
                words = words.strip_prefix(prefix).unwrap_or(words);
            }
            if let Some(rest) = words.strip_prefix("fn ") {
                current = rest.chars().take_while(|c| c.is_alphanumeric() || *c == '_').collect();
            }
            if code.starts_with("//") {
                continue;
            }
            let touches = [
                "COLLECTIONS_DROPPED",
                ".collection_dropped_at(",
                "collection_dropped_at_in(",
                ".collections_dropped(",
            ]
            .iter()
            .any(|needle| line.contains(needle));
            if touches {
                found
                    .entry(format!("{}::{current}", name.trim_end_matches(".rs")))
                    .or_default()
                    .push(n + 1);
            }
        }
    }
    let listed: std::collections::BTreeSet<&str> = OLD_TABLE_SITES
        .iter()
        .chain(OLD_TABLE_READERS_AWAITING_VS)
        .map(|(site, _)| *site)
        .collect();
    let mut problems = Vec::new();
    for (site, lines) in &found {
        if !listed.contains(site.as_str()) {
            problems.push(format!(
                "{site} (lines {lines:?}) touches the old tombstone table and is not listed: a reader asks `ended_at`, `floor_of_id`, \
                 `ended_marks::floor_for` or `ended_ids`; a writer's pre-check is listed in OLD_TABLE_SITES with its reason"
            ));
        }
    }
    for site in &listed {
        if !found.contains_key(*site) {
            problems.push(format!("{site} is listed and no longer touches the table: remove it"));
        }
    }
    assert!(problems.is_empty(), "{} problem(s):\n  {}", problems.len(), problems.join("\n  "));
}

// -- The sources ------------------------------------------------------------------------------------------------------------------

fn sources() -> Vec<(String, String)> {
    fn walk(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(&path, out);
            } else if path.extension().is_some_and(|x| x == "rs") {
                out.push(path);
            }
        }
    }
    let mut files = Vec::new();
    walk(&std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src"), &mut files);
    assert!(files.len() > 50, "premise: the sources were found");
    files
        .into_iter()
        .map(|file| {
            (
                file.file_name().unwrap().to_string_lossy().into_owned(),
                std::fs::read_to_string(&file).unwrap(),
            )
        })
        .collect()
}

#[test]
fn only_the_ended_marks_module_opens_its_three_tables() {
    let mut offenders = Vec::new();
    for (name, text) in sources() {
        if name == "ended_marks.rs" || name == "tables.rs" || name == "ended_marks_tests.rs" {
            continue;
        }
        for table in ["tables::DROP_FACTS", "tables::ENDED_MARKS", "tables::REGISTER_DROPS"] {
            if text.contains(table) {
                offenders.push(format!("{name}: {table}"));
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "a table of the ended marks is opened outside its module: {offenders:?}"
    );
}

/// `Floor::cut` turns "ended for all time" into a maximum stamp, so it may be called only where the answer is compared with a stamp or
/// used to trim or discard, never where it would be stored, reported or sent. The files that call it are these, and a new one is a
/// decision, not an accident.
#[test]
fn the_cut_of_a_floor_is_taken_only_where_it_is_compared_or_discarded() {
    let allowed = ["docs.rs", "rewind.rs", "snapshot.rs"];
    let mut users = Vec::new();
    for (name, text) in sources() {
        if name == "ended_marks.rs" || name == "ended_marks_tests.rs" {
            continue;
        }
        if text.contains(".cut()") || text.contains("Floor::cut") {
            users.push(name);
        }
    }
    users.sort();
    assert_eq!(users, allowed, "the files that take the cut of a floor");
}

#[test]
fn a_floor_is_written_only_by_the_routes_that_carry_a_floor() {
    let mut writers = Vec::new();
    for (name, text) in sources() {
        if name == "ended_marks.rs" || name == "ended_marks_tests.rs" {
            continue;
        }
        let production = text.split("#[cfg(test)]\nmod tests").next().unwrap();
        if production.contains("Cause::Floor") {
            writers.push(name);
        }
    }
    writers.sort();
    assert_eq!(
        writers,
        ["snapshot.rs", "vector_source.rs"],
        "a floor reaches the marks from a page's floor and from a parent's floor, and from no other route"
    );
}

#[test]
fn the_register_module_holds_the_count_of_functions_that_take_a_raw_transaction_it_held() {
    let (_, text) = sources().into_iter().find(|(name, _)| name == "register.rs").unwrap();
    let production = text.split("#[cfg(test)]\nmod tests").next().unwrap();
    let raw = production
        .lines()
        .filter(|line| {
            line.contains("txn: &redb::WriteTransaction")
                || line.contains("txn: &redb::ReadTransaction")
        })
        .count();
    assert_eq!(
        raw, RAW_TRANSACTION_PARAMETERS,
        "a function that takes a raw transaction is a door: count it here when it is added"
    );
}

/// Lines of `register.rs` that declare a raw transaction parameter.
const RAW_TRANSACTION_PARAMETERS: usize = 91;

#[test]
fn the_schema_documentation_names_the_stored_forms_of_what_ended_a_collection() {
    let (_, text) = sources().into_iter().find(|(name, _)| name == "migrate.rs").unwrap();
    for table in ["drop_facts", "ended_marks", "register_drops"] {
        assert!(text.contains(table), "the schema documentation does not name {table}");
    }
}

// -- Presence-first readers and shadow deferral ------------------------------------------------------------------------------------

fn bind_entry(
    by_engine: &Engine,
    wall_ms: u64,
    logical: &str,
    physical: &str,
) -> kimmy_core::OplogEntry {
    kimmy_core::OplogEntry {
        stamp: by(by_engine, wall_ms),
        kind: OpKind::BindCollection,
        collection: id(logical),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&kimmy_core::CollectionBind {
                db: DB.into(),
                name: logical.into(),
                physical: physical.into(),
            })
            .unwrap(),
        ),
        meta: None,
    }
}

fn deliver_window(target: &Engine, entries: &[kimmy_core::OplogEntry]) -> crate::SyncOutcome {
    let mut theirs = kimmy_core::VersionVector::default();
    for entry in entries {
        theirs.observe(entry.stamp);
    }
    let mine = target.witnessed_vector().unwrap();
    let mut outcome = crate::SyncOutcome::default();
    target
        .apply_peer_window_into(
            &theirs,
            Some(&mine),
            entries,
            crate::PeerWindow {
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

fn pull_whole_pages(joiner: &Engine, sender: &Engine) -> crate::SnapshotApplied {
    let mut progress = SnapshotProgress::whole_database();
    let mut total = crate::SnapshotApplied::default();
    for _ in 0..50 {
        if progress.is_complete() {
            return total;
        }
        let page = sender.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        let applied = joiner.apply_snapshot_page(sender.node_id(), &mut progress, &page).unwrap();
        total.applied += applied.applied;
        total.superseded += applied.superseded;
    }
    panic!("snapshot pull did not complete");
}

#[test]
fn a_carried_burial_of_a_swapped_names_vector_shadow_is_omitted_and_deferred() {
    // 1. Sender omission: after a swap buries `orders` (and its vector shadow tombstone exists), a whole-database page omits
    //    both `orders` and `orders.__vectors` from `dropped_collections`.
    let (sender, _ds) = engine();
    sender.create_collection(DB, "orders").unwrap();
    let deadline = Hlc::new(physical_now_ms() + 60_000, 0);
    sender.create_stage(DB, STAGE, MergePolicy::Document, deadline).unwrap();
    let stage_created = everything(&sender)
        .into_iter()
        .find(|e| e.kind == OpKind::CreateCollection && e.collection == id(STAGE))
        .unwrap();
    let bind = bind_entry(&sender, stage_created.stamp.hlc.wall_ms + 5, "orders", STAGE);
    deliver_window(&sender, std::slice::from_ref(&bind));
    assert!(
        sender.collection_dropped_at(shadow("orders")).unwrap().is_some(),
        "premise: sender holds a raw tombstone under the buried identity's vector shadow"
    );
    let page = sender.snapshot_page(None, None).unwrap();
    assert!(
        !page.dropped_collections.iter().any(|(cid, _)| *cid == shadow("orders")),
        "sender omits the vector shadow of a register-owned id from whole-page dropped_collections"
    );

    // 2. Receiver absent-shadow deferral: a page carrying a burial for `orders.__vectors` (as from a behind sender) is
    //    deferred when the receiver's register owns `orders`, leaving no raw tombstone or fact under the shadow.
    let (receiver, _dr) = engine();
    pull_whole_pages(&receiver, &sender);
    assert!(
        receiver.collection_dropped_at(shadow("orders")).unwrap().is_none(),
        "premise: joiner holds no raw tombstone under the buried shadow"
    );
    let mut forged = page.clone();
    let carried_stamp = bind.stamp;
    forged.versions.observe(carried_stamp);
    forged.dropped_collections.push((shadow("orders"), carried_stamp));
    let before = receiver.register_carried_drops_deferred();
    let mut progress = SnapshotProgress::whole_database();
    receiver.apply_snapshot_page(sender.node_id(), &mut progress, &forged).unwrap();
    assert!(
        receiver.register_carried_drops_deferred() > before,
        "receiver deferred the carried burial of the owned id's vector shadow"
    );
    assert!(
        receiver.collection_dropped_at(shadow("orders")).unwrap().is_none(),
        "deferred shadow burial recorded no raw tombstone"
    );
    assert!(
        facts(&receiver, shadow("orders")).is_empty(),
        "deferred shadow burial wrote no drop fact"
    );

    // 3. Receiver held-shadow deferral: when a receiver holds `orders.__vectors` AND `orders` has a stage below the carried
    //    drop (so the drop is logical for the parent), the carried burial of the held shadow is deferred too.
    let (holder, _dh) = engine();
    holder.create_collection(DB, "orders").unwrap();
    let shadow_name = vector_meta::shadow_name("orders");
    holder
        .configure_vectors(
            DB,
            "orders",
            kimmy_core::VectorConfig {
                provider: kimmy_core::ProviderConfig::Byo {},
                fields: vec!["text".into()],
                dim: 4,
                metric: Default::default(),
                document_prefix: None,
                query_prefix: None,
                chunk: Default::default(),
            },
        )
        .unwrap();
    assert!(holder.get_collection(DB, &shadow_name).is_ok(), "premise: holder holds the shadow");
    deliver_window(&holder, std::slice::from_ref(&stage_created));
    let held_before = holder.register_carried_drops_deferred();
    let mut held_page = sender.snapshot_page(None, None).unwrap();
    let later_drop = by(&sender, stage_created.stamp.hlc.wall_ms + 10);
    held_page.collections.clear();
    held_page.register = None;
    held_page.carried.clear();
    held_page.versions.observe(later_drop);
    held_page.dropped_collections = vec![(shadow("orders"), later_drop)];
    let mut progress2 = SnapshotProgress::whole_database();
    holder.apply_snapshot_page(sender.node_id(), &mut progress2, &held_page).unwrap();
    assert!(
        holder.register_carried_drops_deferred() > held_before,
        "held vector shadow of a swapped parent deferred the carried burial"
    );
    assert!(
        holder.get_collection(DB, &shadow_name).is_ok(),
        "deferred carried burial did not bury the held shadow"
    );
}

#[test]
fn is_history_returns_true_at_any_stamp_when_register_mark_is_present() {
    // Part 1: direct `is_history` check with a collection held + `by_register` mark present + entry STRICTLY ABOVE the mark.
    let (m, _dm) = engine();
    let coll = m.create_collection(DB, "orders").unwrap();
    let mark = by(&m, physical_now_ms() + 10);
    in_txn(&m, |txn| {
        ended_marks::set_marks_for_test(txn, coll.id, |entry| entry.by_register = Some(mark))
            .unwrap();
    });
    let above_mark = by(&m, mark.hlc.wall_ms + 50);
    let mut memo = crate::sync::Memo::default();
    assert!(
        m.is_history(&mut memo, Some(&coll), coll.id, above_mark).unwrap(),
        "is_history must return true at ANY stamp (even strictly above by_register) when the register's mark is present"
    );

    // Part 2: a page from a sender BEHIND on the swap (still holding `orders` identity + a document stamped above the
    // binding) is pulled by a page joiner holding the register's mark (and no old tombstone); the stale identity and its
    // documents are NOT applied as live.
    let (behind, _db_dir) = engine();
    let behind_orders = behind.create_collection(DB, "orders").unwrap();
    let (binder, _dbind) = engine();
    binder.create_collection(DB, "orders").unwrap();
    let deadline = Hlc::new(physical_now_ms() + 60_000, 0);
    binder.create_stage(DB, STAGE, MergePolicy::Document, deadline).unwrap();
    let stage_created = everything(&binder)
        .into_iter()
        .find(|e| e.kind == OpKind::CreateCollection && e.collection == id(STAGE))
        .unwrap();
    let bind = bind_entry(&binder, stage_created.stamp.hlc.wall_ms + 5, "orders", STAGE);
    deliver_window(&binder, std::slice::from_ref(&bind));

    // Joiner pulls from binder so it has `by_register` on `orders` and NO old tombstone for `orders`.
    let (joiner, _dj) = engine();
    pull_whole_pages(&joiner, &binder);
    assert!(
        joiner.collection_dropped_at(id("orders")).unwrap().is_none(),
        "premise: joiner holds no old tombstone for the bound-out identity"
    );
    assert!(
        ended_marks::register_mark_present(&joiner.db().begin_read().unwrap(), id("orders"))
            .unwrap(),
        "premise: joiner holds by_register mark for orders"
    );

    // Behind sender writes a document strictly ABOVE `bind.stamp` into its stale identity.
    behind.witness_hlc(Hlc::new(bind.stamp.hlc.wall_ms + 20, 0));
    behind.insert(&behind_orders, doc! { "_id": 1_i64, "v": "stale_from_behind" }).unwrap();

    let applied = pull_whole_pages(&joiner, &behind);
    assert!(applied.superseded >= 1, "behind sender's above-mark document counted superseded");
    assert!(
        joiner.get_collection(DB, "orders").is_err(),
        "behind sender's page did not resurrect the buried identity"
    );
    assert_eq!(
        joiner.resolve(DB, "orders").unwrap().physical,
        STAGE,
        "joiner still serves the bound stage"
    );
    assert_eq!(
        joiner.snapshot_documents_skipped(),
        vec![("true", 0), ("false", 0)],
        "behind sender's stale documents were judged history, not skipped"
    );
}

#[test]
fn a_chunk_or_shadow_for_a_register_marked_parent_is_history_without_storing_max() {
    let (binder, _dbind) = engine();
    binder.create_collection(DB, "orders").unwrap();
    let deadline = Hlc::new(physical_now_ms() + 60_000, 0);
    binder.create_stage(DB, STAGE, MergePolicy::Document, deadline).unwrap();
    let stage_created = everything(&binder)
        .into_iter()
        .find(|e| e.kind == OpKind::CreateCollection && e.collection == id(STAGE))
        .unwrap();
    let bind = bind_entry(&binder, stage_created.stamp.hlc.wall_ms + 5, "orders", STAGE);
    deliver_window(&binder, std::slice::from_ref(&bind));

    // Joiner has `by_register` mark on `orders` and NO old tombstone for `orders`.
    let (joiner, _dj) = engine();
    pull_whole_pages(&joiner, &binder);
    assert!(
        joiner.collection_dropped_at(id("orders")).unwrap().is_none(),
        "premise: joiner holds no old tombstone under orders"
    );

    // 1. `vector_source_is_history` treats ANY `Some(oldest)` (even strictly above `bind.stamp`) as history for the
    //    buried parent's shadow.
    let shadow_name = vector_meta::shadow_name("orders");
    let fake_shadow = crate::CollectionMeta::new(
        shadow("orders"),
        DB,
        &shadow_name,
        Hlc::new(bind.stamp.hlc.wall_ms + 1, 0),
        None,
    );
    let above_bind = Hlc::new(bind.stamp.hlc.wall_ms + 50, 0);
    assert!(
        joiner.vector_source_is_history(&fake_shadow, Some(above_bind)).unwrap(),
        "vector_source_is_history must judge a chunk of a register-marked parent as history at any stamp"
    );
    assert!(
        !joiner.vector_source_is_history(&fake_shadow, None).unwrap(),
        "an empty/untracked source (None) is never history"
    );

    // 2. Replicated shadow creation for that register-marked parent is refused as history (and never creates a shadow or
    //    stores Hlc::MAX in incarnation_floor).
    let shadow_create = kimmy_core::OplogEntry {
        stamp: by(&binder, bind.stamp.hlc.wall_ms + 60),
        kind: OpKind::CreateCollection,
        collection: shadow("orders"),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&kimmy_core::CollectionCreate {
                db: DB.into(),
                name: shadow_name.clone(),
                merge_policy: MergePolicy::Document,
                validator: None,
                join_retention_ms: None,
                loss_limits: None,
                stage: None,
            })
            .unwrap(),
        ),
        meta: None,
    };
    deliver_window(&joiner, std::slice::from_ref(&shadow_create));
    assert!(
        joiner.get_collection(DB, &shadow_name).is_err(),
        "shadow creation for a register-marked parent was refused as history"
    );
}

#[test]
fn a_register_burial_stamp_does_not_make_a_standing_collection_owe_a_sweep() {
    // A standing collection with a `by_register` mark below its `created` (and NO drop below `created`) does NOT owe a sweep
    // in `owes_a_sweep_in_txn`: `owes_a_sweep_in_txn` reads `drops_floor_at` (finite drops only, never `by_register`).
    let (m, _dm) = engine();
    let coll = m.create_collection(DB, "orders").unwrap();
    let mark = by(&m, coll.created.wall_ms - 50);
    in_txn(&m, |txn| {
        ended_marks::set_marks_for_test(txn, coll.id, |entry| entry.by_register = Some(mark))
            .unwrap();
    });
    let txn = m.begin_write(WriterHolder::Ddl).unwrap();
    let owes = m.owes_a_sweep_in_txn(&txn, &coll).unwrap();
    txn.abort().unwrap();
    assert!(
        !owes,
        "a by_register burial stamp (without a drop below created) must not make a standing collection owe a sweep"
    );

    // Control: when a drop fact (in `DROP_FACTS`) IS below `created` (above any incarnation floor), `owes_a_sweep_in_txn`
    // returns true even when no old tombstone exists.
    let drop_stamp = by(&m, coll.created.wall_ms - 25);
    in_txn(&m, |txn| {
        ended_marks::record_collection_drop_in(
            txn,
            ended_marks::Cause::Drop,
            coll.id,
            Some((DB, "orders")),
            &drop_stamp,
        )
        .unwrap();
    });
    let txn2 = m.begin_write(WriterHolder::Ddl).unwrap();
    let owes_after_drop = m.owes_a_sweep_in_txn(&txn2, &coll).unwrap();
    txn2.abort().unwrap();
    assert!(
        owes_after_drop,
        "a drop fact below created (even without an old tombstone) makes the standing collection owe a sweep"
    );
}
