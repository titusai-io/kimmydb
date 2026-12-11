//! What ended a collection, kept as drop facts, ended marks and the register's drop rows (`ended_marks.rs`): what each route that
//! records a drop writes, what the pass that settles a swapped name writes, what retention collects, and what a backup carries and a
//! restore refuses. Nothing reads these tables to decide anything yet, so each row reads them back and compares.

use bson::doc;
use kimmy_core::register_function::{FoldFact, FoldKind, fold};
use kimmy_core::{
    CollectionId, Epoch, Hlc, MergePolicy, NodeId, OpKind, RegisterEvent, StageInfo, Stamp,
    database_drop_id, vector_meta,
};
use redb::ReadableDatabase;

use crate::ended_marks::{self, Marks};
use crate::{Engine, SnapshotProgress, WalkScope, WriterHolder, physical_now_ms};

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

/// The tester's probe of F2 M2: the register lost its binding row, and the carried mark is the only witness that it was there.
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

/// F2-b, world 1: one drop of `orders`. B takes it by entries and C, which never held `orders`, by a whole page. B holds the drop as the
/// parent mark of the shadow and no fact; C holds a fact under the shadow with no names. The two answer alike, or a reader that asks
/// after the floor of the shadow is told two different things by two members that met one drop.
#[test]
#[ignore = "red until M3: F2-b"]
fn one_drop_by_entries_and_by_a_whole_page_answers_the_same_end_and_floor_under_every_id() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let (c, _dc) = engine();
    a.create_collection(DB, "orders").unwrap();
    later();
    a.drop_collection(DB, "orders").unwrap();
    b.apply_batch(&everything(&a)).unwrap();
    pull_all(&c, &a);
    for (what, which) in [
        ("the collection", id("orders")),
        ("its shadow", shadow("orders")),
        ("the database's drop", database_drop_id(DB)),
    ] {
        assert_eq!(
            answers(&b, which),
            answers(&c, which),
            "{what}: entries and a page answer differently"
        );
    }
}

/// F2-b, world 2: a shadow ended by a database's drop. P refuses the creation of the shadow as history of that drop (`by_parent`), and Q
/// holds the collection and sweeps it and its shadow by the drop (`by_database`). Neither mark is read for the floor today, so the two
/// answer alike; this row holds that when the floor reads them.
#[test]
fn a_shadow_refused_by_a_database_drop_and_one_swept_by_it_answer_the_same_end_and_floor() {
    let (a, _da) = engine();
    let (d, _dd) = engine();
    let (p, _dp) = engine();
    let (q, _dq) = engine();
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
    for (what, which) in
        [("its shadow", shadow("orders")), ("the database's drop", database_drop_id(DB))]
    {
        assert_eq!(
            answers(&p, which),
            answers(&q, which),
            "{what}: the refusal and the sweep answer differently"
        );
    }
}

/// F2-a-byid: two concurrent ordinary drops of `orders` (D1 < D2) reach X as D2 then D1 and Y as D1 then D2, with `orders` not swapped.
/// A tombstone that does not rise writes no fact, so X holds [D2] and Y [D1, D2]. The name then becomes swapped (the same stage and the
/// same binding on both), and the settle pass reads the drops seen: the two members must hold the same facts and register marks.
#[test]
#[ignore = "red until M3: F2-a-byid"]
fn two_ordinary_drops_in_either_order_leave_the_same_facts_and_register_marks_once_the_name_is_swapped()
 {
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
    let held = |e: &Engine| -> Vec<Stamp> {
        facts(e, id("orders")).into_iter().map(|f| f.stamp).collect()
    };
    assert_eq!(held(&x), held(&y), "the drop facts under orders' id");
    for which in [id("orders"), shadow("orders"), id(STAGE), shadow(STAGE)] {
        assert_eq!(
            marks(&x, which).by_register,
            marks(&y, which).by_register,
            "by_register of {which:?}"
        );
    }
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
    pull_all(&x, &b);
    pull_all(&x, &a);
    pull_all(&y, &a);
    pull_all(&y, &b);
    for _ in 0..2 {
        for (into, from) in
            [(&x, &y), (&y, &x), (&a, &b), (&b, &a), (&x, &a), (&y, &b), (&a, &x), (&b, &y)]
        {
            pull_all(into, from);
        }
    }
    TwoDrops { members: [a, b, x, y], insert, _dirs: dirs }
}

/// F2-b-5: the old tombstone table keeps the first tombstone a member took for an id the register owns, and pages do not move it, so
/// two members that met the same two drops in two orders answer differently through every reader of a dropped collection.
#[test]
#[ignore = "red until M3: F2-b"]
fn two_drops_met_in_either_order_by_pages_leave_the_same_tombstone_end_and_floor() {
    let world = two_drops_met_by_pages_in_either_order();
    let [_, _, x, y] = &world.members;
    assert_eq!(
        x.collection_dropped_at(id("orders")).unwrap(),
        y.collection_dropped_at(id("orders")).unwrap(),
        "the old tombstone"
    );
    assert_eq!(answers(x, id("orders")), answers(y, id("orders")), "the end and the floor");
}

/// F2-b-6: in that world, a write stamped between D1 and D2 reaches X and Y. Whether it is kept or refused, and what the collection
/// then lists, must not depend on the order the pages came in.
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
    let verdict = |e: &Engine| {
        e.apply_batch(std::slice::from_ref(&world.insert)).unwrap();
        (
            everything(e).iter().any(|held| held.stamp == world.insert.stamp),
            e.list_collections(DB).unwrap().into_iter().map(|c| c.name).collect::<Vec<_>>(),
            e.collection_dropped_at(id("orders")).unwrap(),
        )
    };
    let (vx, vy) = (verdict(x), verdict(y));
    eprintln!("X (B's page first): {vx:?}\nY (A's page first): {vy:?}");
    assert_eq!(vx.0, vy.0, "kept or refused");
    assert_eq!(vx.1, vy.1, "what is listed");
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
const RAW_TRANSACTION_PARAMETERS: usize = 87;

#[test]
fn the_schema_documentation_names_the_stored_forms_of_what_ended_a_collection() {
    let (_, text) = sources().into_iter().find(|(name, _)| name == "migrate.rs").unwrap();
    for table in ["drop_facts", "ended_marks", "register_drops"] {
        assert!(text.contains(table), "the schema documentation does not name {table}");
    }
}
