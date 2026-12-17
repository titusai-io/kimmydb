//! One binding per stage: of a stage's valid bindings only the EARLIEST is a register event. A later binding of an already-bound
//! stage is history: kept as an entry, no event, and it changes nothing (what the name serves, what is buried or doomed, what is
//! superseded, what the function answers). The register is a function of the SET of events, so the order in which the events take effect
//! on a member must not show: the rows here are the order of effect (`bind-order`, on the engine), a stage bound twice and nothing else
//! (`bind-alone`), and a later binding that is known first and displaced by the earlier one that arrives after it (`bind-park`, at the
//! door and at the release).

use bson::doc;
use kimmy_core::register_state::Put;
use kimmy_core::{
    CollectionBind, CollectionId, Hlc, MergePolicy, OpKind, OplogEntry, RegisterEvent, Stamp,
    VersionVector,
};

use crate::gone_arm_guard_tests::{engine, everything, window};
use crate::{Engine, WriterHolder, physical_now_ms};

const DB: &str = "app";
const STAGE: &str = "orders.__stg.a1";
const A_STAGE: &str = "orders.__stg.pa";
const B_STAGE: &str = "orders.__stg.pb";

fn by(e: &Engine, hlc: u64) -> Stamp {
    Stamp::new(Hlc::new(hlc, 0), e.node_id(), e.epoch())
}

fn bind() -> RegisterEvent {
    RegisterEvent::Bind { physical: STAGE.into() }
}

fn in_txn<T>(e: &Engine, f: impl FnOnce(&crate::engine::WriteTxn<'_>) -> T) -> T {
    let txn = e.begin_write(WriterHolder::Ddl).unwrap();
    let out = f(&txn);
    txn.commit().unwrap();
    out
}

/// A member with the identity `orders` and a stage of it made here, its deadline a minute away.
fn with_a_stage() -> (Engine, tempfile::TempDir) {
    let (e, dir) = engine();
    e.create_collection(DB, "orders").unwrap();
    let deadline = Hlc::new(physical_now_ms() + 60_000, 0);
    e.create_stage(DB, STAGE, MergePolicy::Document, deadline).unwrap();
    (e, dir)
}

/// Put `event` in effect as the Effect arm does, settle the name, and say what the door answered.
fn take(e: &Engine, stamp: Stamp, event: RegisterEvent) -> Put {
    in_txn(e, |txn| {
        let put = crate::register::put(txn, DB, "orders", stamp, event).unwrap();
        if put.took_effect() {
            Engine::settle_register_in_txn(txn, DB, "orders", Some(stamp)).unwrap();
        }
        put
    })
}

fn events(e: &Engine) -> Vec<Stamp> {
    let txn = e.begin_write(WriterHolder::Ddl).unwrap();
    let held = crate::register::timeline(&txn, DB, "orders").unwrap();
    txn.abort().unwrap();
    held.events().iter().map(|(stamp, _)| *stamp).collect()
}

fn parked_stamps(e: &Engine) -> Vec<Stamp> {
    let txn = e.begin_write(WriterHolder::Ddl).unwrap();
    let held = crate::register::parked(&txn, DB, "orders").unwrap();
    txn.abort().unwrap();
    held.events().iter().map(|(stamp, _)| *stamp).collect()
}

fn marks(e: &Engine, name: &str) -> crate::ended_marks::Marks {
    use redb::ReadableDatabase;
    crate::ended_marks::marks_of(&e.db().begin_read().unwrap(), CollectionId::derive(DB, name))
        .unwrap()
}

// -- bind-alone ---------------------------------------------------------------------------------------------------------------

#[test]
fn a_second_binding_of_a_stage_is_refused_at_the_door_as_history_and_the_first_is_the_event() {
    let (e, _dir) = with_a_stage();
    assert_eq!(take(&e, by(&e, 10), bind()), Put::Stored);
    assert_eq!(take(&e, by(&e, 20), bind()), Put::History, "the door's answer is part of the row");
    assert_eq!(events(&e), [by(&e, 10)], "the second binding is no event");
    assert_eq!(
        crate::register::event_row_stamps_for_test(&e, DB, "orders"),
        [by(&e, 10)],
        "and no row of the register holds it"
    );
    let resolved = e.resolve(DB, "orders").unwrap();
    assert_eq!(resolved.physical, STAGE, "the stage is served");
    assert_eq!(resolved.visible, Some(by(&e, 10)), "from its first binding");
    assert_eq!(
        marks(&e, "orders").by_register,
        Some(by(&e, 10)),
        "the cause of the mark of the identity is the first binding"
    );
    assert_eq!(marks(&e, STAGE).by_register, None, "the served stage is not ended");
}

#[test]
fn a_store_that_holds_a_second_binding_of_a_stage_reads_it_as_history() {
    // a store written before the single-binding-per-stage rule may hold the row; it is not an event on rebuild, and the pass that settles the name does not read it
    let (e, _dir) = with_a_stage();
    assert_eq!(take(&e, by(&e, 10), bind()), Put::Stored);
    crate::register::write_event_row_for_test(&e, DB, "orders", by(&e, 20), &bind());
    assert_eq!(
        crate::register::event_row_stamps_for_test(&e, DB, "orders"),
        [by(&e, 10), by(&e, 20)],
        "premise: the store holds both rows"
    );
    assert_eq!(events(&e), [by(&e, 10)], "the second is no event on rebuild");
    let resolved = e.resolve(DB, "orders").unwrap();
    assert_eq!((resolved.physical.as_str(), resolved.visible), (STAGE, Some(by(&e, 10))));
    assert_eq!(
        marks(&e, "orders").by_register,
        Some(by(&e, 10)),
        "the mark's cause is the first binding"
    );
    assert_eq!(marks(&e, STAGE).by_register, None);
}

// -- bind-park ----------------------------------------------------------------------------------------------------------------

#[test]
fn a_later_binding_taken_first_is_displaced_by_the_earlier_one_at_the_door() {
    let (e, _dir) = with_a_stage();
    assert_eq!(take(&e, by(&e, 20), bind()), Put::Stored);
    assert_eq!(
        take(&e, by(&e, 10), bind()),
        Put::Displaced(by(&e, 20)),
        "the earlier takes the event and names the one it displaced"
    );
    assert_eq!(events(&e), [by(&e, 10)]);
    assert_eq!(
        crate::register::event_row_stamps_for_test(&e, DB, "orders"),
        [by(&e, 10)],
        "the displaced binding's row is gone"
    );
    let resolved = e.resolve(DB, "orders").unwrap();
    assert_eq!((resolved.physical.as_str(), resolved.visible), (STAGE, Some(by(&e, 10))));
    assert_eq!(marks(&e, "orders").by_register, Some(by(&e, 10)));
}

/// A creation of the stage and two bindings of it, all by one engine.
struct Bound {
    creation: OplogEntry,
    early: OplogEntry,
    late: OplogEntry,
    _da: tempfile::TempDir,
}

fn bind_entry(by: &Engine, wall_ms: u64, physical: &str) -> OplogEntry {
    OplogEntry {
        stamp: Stamp::new(Hlc::new(wall_ms, 0), by.node_id(), by.epoch()),
        kind: OpKind::BindCollection,
        collection: CollectionId::derive(DB, "orders"),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&CollectionBind {
                db: DB.into(),
                name: "orders".into(),
                physical: physical.into(),
            })
            .unwrap(),
        ),
        meta: None,
    }
}

fn creation_of(by: &Engine, stage: &str) -> OplogEntry {
    let id = CollectionId::derive(DB, stage);
    everything(by)
        .into_iter()
        .find(|e| e.kind == OpKind::CreateCollection && e.collection == id)
        .unwrap()
}

fn two_bindings() -> Bound {
    let (a, da) = engine();
    let deadline = Hlc::new(physical_now_ms() + 600_000, 0);
    a.create_stage(DB, STAGE, MergePolicy::Document, deadline).unwrap();
    let creation = creation_of(&a, STAGE);
    let above = creation.stamp.hlc.wall_ms;
    let early = bind_entry(&a, above + 1, STAGE);
    let late = bind_entry(&a, above + 2, STAGE);
    Bound { creation, early, late, _da: da }
}

fn grant_over(stamp: Stamp) -> VersionVector {
    let mut granted = VersionVector::default();
    granted.observe(stamp);
    granted
}

#[test]
fn two_bindings_known_ahead_of_their_position_the_later_first_leave_the_earlier_to_take_effect() {
    let c = two_bindings();
    let (b, _db) = engine();
    b.create_collection(DB, "orders").unwrap();
    b.apply_batch(std::slice::from_ref(&c.creation)).unwrap();
    b.apply_batch(std::slice::from_ref(&c.late)).unwrap();
    b.apply_batch(std::slice::from_ref(&c.early)).unwrap();
    assert_eq!(events(&b), Vec::<Stamp>::new(), "premise: neither is in effect");
    assert_eq!(
        parked_stamps(&b),
        [c.early.stamp],
        "the earlier is the information, the later is history already"
    );
    // one grant covers both, and releases both marks in one batch
    b.absorb_version_vector(&grant_over(c.late.stamp)).unwrap();
    assert_eq!(b.held_marks().unwrap(), 0, "the grant released the marks of both entries");
    assert_eq!(events(&b), [c.early.stamp], "the earlier is the event");
    assert_eq!(parked_stamps(&b), Vec::<Stamp>::new());
    let resolved = b.resolve(DB, "orders").unwrap();
    assert_eq!((resolved.physical.as_str(), resolved.visible), (STAGE, Some(c.early.stamp)));
    assert_eq!(marks(&b, "orders").by_register, Some(c.early.stamp));
}

#[test]
fn two_bindings_known_ahead_of_their_position_in_either_order_end_alike() {
    let c = two_bindings();
    let mut ends = Vec::new();
    for order in [[&c.early, &c.late], [&c.late, &c.early]] {
        let (b, _db) = engine();
        b.create_collection(DB, "orders").unwrap();
        b.apply_batch(std::slice::from_ref(&c.creation)).unwrap();
        for entry in order {
            b.apply_batch(std::slice::from_ref(entry)).unwrap();
        }
        b.absorb_version_vector(&grant_over(c.late.stamp)).unwrap();
        let resolved = b.resolve(DB, "orders").unwrap();
        ends.push((
            events(&b),
            parked_stamps(&b),
            resolved.physical.clone(),
            resolved.visible,
            marks(&b, "orders").by_register,
        ));
    }
    assert_eq!(ends[0], ends[1], "the same entries end alike in both orders: {ends:#?}");
    assert_eq!(ends[0].0, [c.early.stamp]);
}

// -- bind-order ---------------------------------------------------------------------------------------------------------------

fn held(m: &Engine, name: &str) -> bool {
    m.get_collection(DB, name).is_ok()
}

/// Two stages of one name made by two origins, `a` bound at 10 and 20 by its creator and `b` at 15 by its own: taking effect as 10, 15, 20
/// on one member, 10, 20, 15 on another and 20, 10, 15 on a third is the same set of events, so the same register. The second binding of `a` is history, so `b`
/// (15) is the newest event and is served, and `a` is buried, in both orders.
#[test]
fn two_members_that_take_the_same_bindings_in_two_orders_serve_and_hold_the_same() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let deadline = Hlc::new(physical_now_ms() + 600_000, 0);
    a.create_stage(DB, A_STAGE, MergePolicy::Document, deadline).unwrap();
    b.create_stage(DB, B_STAGE, MergePolicy::Document, deadline).unwrap();
    let (make_a, make_b) = (creation_of(&a, A_STAGE), creation_of(&b, B_STAGE));
    let base = physical_now_ms() + 1_000;
    let binds = [
        bind_entry(&a, base + 10, A_STAGE),
        bind_entry(&b, base + 15, B_STAGE),
        bind_entry(&a, base + 20, A_STAGE),
    ];
    let mut ends = Vec::new();
    // the third order takes the later binding of `a` first: the earlier one then displaces it at the door
    for order in [[0_usize, 1, 2], [0, 2, 1], [2, 0, 1]] {
        let (r, _dr) = engine();
        let orders = r.create_collection(DB, "orders").unwrap();
        r.insert(&orders, doc! { "_id": 1, "v": "old" }).unwrap();
        r.apply_batch(std::slice::from_ref(&make_a)).unwrap();
        r.apply_batch(std::slice::from_ref(&make_b)).unwrap();
        let mut answers = Vec::new();
        for i in order {
            let outcome = window(&r, std::slice::from_ref(&binds[i]));
            answers.push(format!("{i}: {outcome:?}"));
        }
        let serving =
            r.resolve(DB, "orders").map(|r| r.physical.clone()).map_err(|e| e.to_string());
        ends.push((
            order,
            held(&r, "orders"),
            held(&r, A_STAGE),
            held(&r, B_STAGE),
            serving,
            answers,
        ));
    }
    let state = |i: usize| (ends[i].1, ends[i].2, ends[i].3, ends[i].4.clone());
    assert_eq!(state(0), state(1), "the two orders end alike: {ends:#?}");
    assert_eq!(state(0), state(2), "and the third: {ends:#?}");
    assert_eq!(state(0).3, Ok(B_STAGE.to_string()), "b is served: {ends:#?}");
    assert!(
        !state(0).0 && !state(0).1 && state(0).2,
        "the identity and a are buried, b is held: {ends:#?}"
    );
}

// -- a member that lost the earlier binding under its kept epoch ---------------------------------------------------------------

const C_STAGE: &str = "orders.__stg.pc";

/// **An open question, open until a writer binds a stage twice.** A binding that is displaced cannot undo the burial it caused, on a
/// kept-epoch member that a repair brings back (a member that lost writes under the epoch it keeps, and re-reads them from a peer).
///
/// A member whose vector covers `a`@10 but which does not hold it takes `c`@12 and then `a`@20 in windows from its own position, which is where a
/// window is served from: `a`@20 is the earliest binding of `a` it holds, so it is the event, and it buries `c` (born at 12, below 20). The register
/// repair then brings `a`@10 (the peer holds it in effect and the member's vector covers it): it displaces `a`@20, and the register is the one every
/// other member holds, but what `a`@20 buried stays buried: `c`, which the member that took 10, 12, 20 serves, is gone.
///
/// The three candidate cures: (i) defer the cross-stage burials until the binding's predecessors are known held (a coverage-complete check);
/// (ii) the register repair restores the buried stage; (iii) no writer ever writes a second binding of a stage, so this stays latent and needs
/// only a guard. It must be closed before any writer binds a stage twice; no writer does today, so no client can reach it.
#[test]
#[ignore = "no writer can bind a stage twice: the bind function refuses it"]
fn a_member_that_lost_the_earlier_binding_and_gets_it_back_by_repair_ends_as_the_member_that_never_lost_it()
 {
    let (a, _da) = engine();
    let (c, _dc) = engine();
    let deadline = Hlc::new(physical_now_ms() + 600_000, 0);
    a.create_stage(DB, A_STAGE, MergePolicy::Document, deadline).unwrap();
    c.create_stage(DB, C_STAGE, MergePolicy::Document, deadline).unwrap();
    let (make_a, make_c) = (creation_of(&a, A_STAGE), creation_of(&c, C_STAGE));
    let base = physical_now_ms() + 1_000;
    let (a10, c12, a20) = (
        bind_entry(&a, base + 10, A_STAGE),
        bind_entry(&c, base + 12, C_STAGE),
        bind_entry(&a, base + 20, A_STAGE),
    );
    let mut ends = Vec::new();
    // the member that never lost it, and the member that lost a@10 and got it back
    for order in [vec![&a10, &c12, &a20], vec![&c12, &a20, &a10]] {
        let (r, _dr) = engine();
        let orders = r.create_collection(DB, "orders").unwrap();
        r.insert(&orders, doc! { "_id": 1, "v": "old" }).unwrap();
        r.apply_batch(std::slice::from_ref(&make_a)).unwrap();
        r.apply_batch(std::slice::from_ref(&make_c)).unwrap();
        for entry in order {
            window(&r, std::slice::from_ref(entry));
        }
        let serving =
            r.resolve(DB, "orders").map(|r| r.physical.clone()).map_err(|e| e.to_string());
        ends.push((held(&r, "orders"), held(&r, A_STAGE), held(&r, C_STAGE), serving));
    }
    assert_eq!(
        ends[0].3,
        Ok(C_STAGE.to_string()),
        "premise: with 10, 12, 20 the member serves c: {ends:#?}"
    );
    assert_eq!(
        ends[0], ends[1],
        "the member that got a@10 back ends as the one that never lost it: {ends:#?}"
    );
}
