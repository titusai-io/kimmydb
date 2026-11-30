//! Burial by a later event, at the storage call (ADR-272, decision 5; Q6.4 item 6). `Timeline::doomed` is the pure rule: a stage
//! with NO binding in effect on this member, whose effective deadline lies STRICTLY below the visible event's stamp, can never be
//! the visible physical (every valid binding of it is stamped at or below the deadline, so in every order of arrival it is older
//! than that event), and is buried with it. Here the rule is called in the one pass that decides visibility (`settle_register_in_txn`)
//! and after a stage's creation that arrives behind the event; a valid binding of a doomed stage that arrives later still takes
//! effect as an event and is never visible. (A staging write addressed to a stage this member holds no collection of, appended and
//! served and storing nothing, is item 6b, below: the trigger is the stage's creation row in the register and no collection alive.)

use bson::doc;
use kimmy_core::{
    CollectionBind, CollectionId, DocId, Epoch, Hlc, MergePolicy, NodeId, OpKind, OplogEntry,
    Stamp, VersionVector,
};

use redb::ReadableDatabase;

use crate::{Engine, PeerWindow, SyncOutcome, WalkScope, physical_now_ms};

const DB: &str = "app";
const S1: &str = "orders.__stg.s1";
const S2: &str = "orders.__stg.s2";

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

fn everything(from: &Engine) -> Vec<OplogEntry> {
    from.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
}

fn window(b: &Engine, entries: &[OplogEntry]) -> SyncOutcome {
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

fn creation_of(a: &Engine, physical: &str) -> OplogEntry {
    everything(a)
        .into_iter()
        .find(|e| {
            e.kind == OpKind::CreateCollection && e.collection == CollectionId::derive(DB, physical)
        })
        .unwrap()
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
            .unwrap(),
        ),
        meta: None,
    }
}

/// The author of two stages: S1 with a short deadline, S2 with a long one, and the binding of S2 stamped above S1's deadline.
struct World {
    a: Engine,
    s1: OplogEntry,
    s2: OplogEntry,
    /// S2's binding: valid (at or below S2's deadline), and strictly above S1's.
    bind_s2: OplogEntry,
    /// S1's own binding: stamped just above S1's creation, so at or below its deadline: a valid binding.
    bind_s1: OplogEntry,
    _dir: tempfile::TempDir,
}

fn world() -> World {
    let (a, dir) = engine();
    let now = physical_now_ms();
    a.create_stage(DB, S1, MergePolicy::Document, Hlc::new(now + 5_000, 0)).unwrap();
    a.create_stage(DB, S2, MergePolicy::Document, Hlc::new(now + 120_000, 0)).unwrap();
    let (s1, s2) = (creation_of(&a, S1), creation_of(&a, S2));
    let bind_s2 = bind_of(&a, S2, now + 20_000);
    let bind_s1 = bind_of(&a, S1, s1.stamp.hlc.wall_ms + 1);
    World { a, s1, s2, bind_s2, bind_s1, _dir: dir }
}

/// A member holding `orders` with a document.
fn with_orders() -> (Engine, tempfile::TempDir) {
    let (m, d) = engine();
    let orders = m.create_collection(DB, "orders").unwrap();
    m.insert(&orders, doc! { "_id": 1, "v": "old" }).unwrap();
    (m, d)
}

fn buried_at(e: &Engine, physical: &str) -> Option<Stamp> {
    e.collection_dropped_at(CollectionId::derive(DB, physical)).unwrap()
}

#[test]
fn a_stage_with_no_binding_whose_deadline_is_below_the_visible_event_is_buried_with_it() {
    let w = world();
    let (m, _d) = with_orders();
    m.apply_batch(&[w.s1.clone(), w.s2.clone()]).unwrap();
    assert!(m.get_collection(DB, S1).is_ok(), "premise: S1 is held");
    window(&m, std::slice::from_ref(&w.bind_s2)); // S2's binding takes effect: strictly above S1's deadline
    assert_eq!(m.resolve(DB, "orders").unwrap().physical, S2, "premise: S2 is visible");
    assert!(
        m.get_collection(DB, S1).is_err(),
        "S1 can never be visible: it is buried with the binding that made S2 so"
    );
    assert_eq!(buried_at(&m, S1), Some(w.bind_s2.stamp), "stamped by the visible event");
}

#[test]
fn a_stage_whose_deadline_is_not_below_the_visible_event_is_left() {
    // S1's deadline above the binding: a binding of S1 stamped between could still arrive and be valid
    let (a, _da) = engine();
    let now = physical_now_ms();
    a.create_stage(DB, S1, MergePolicy::Document, Hlc::new(now + 60_000, 0)).unwrap();
    a.create_stage(DB, S2, MergePolicy::Document, Hlc::new(now + 120_000, 0)).unwrap();
    let (s1, s2) = (creation_of(&a, S1), creation_of(&a, S2));
    let bind_s2 = bind_of(&a, S2, now + 20_000);
    let (m, _d) = with_orders();
    m.apply_batch(&[s1, s2]).unwrap();
    window(&m, std::slice::from_ref(&bind_s2));
    assert_eq!(m.resolve(DB, "orders").unwrap().physical, S2, "premise");
    assert!(m.get_collection(DB, S1).is_ok(), "S1's deadline is above the event: it is not doomed");
}

#[test]
fn an_event_known_ahead_of_its_position_dooms_nothing() {
    let w = world();
    let (m, _d) = with_orders();
    m.apply_batch(&[w.s1.clone(), w.s2.clone()]).unwrap();
    m.apply_batch(std::slice::from_ref(&w.bind_s2)).unwrap(); // information only: no window behind it
    assert!(
        m.get_collection(DB, S1).is_ok(),
        "an event that is not in effect is not a visible event"
    );
}

#[test]
fn a_valid_binding_of_a_doomed_stage_that_arrives_later_takes_effect_and_is_never_visible() {
    let w = world();
    let (m, _d) = with_orders();
    m.apply_batch(&[w.s1.clone(), w.s2.clone()]).unwrap();
    window(&m, std::slice::from_ref(&w.bind_s2));
    assert!(m.get_collection(DB, S1).is_err(), "premise: S1 is doomed");
    window(&m, std::slice::from_ref(&w.bind_s1)); // S1's own binding, at or below its deadline, arrives late
    assert_eq!(m.resolve(DB, "orders").unwrap().physical, S2, "the newer event stays visible");
    assert!(m.get_collection(DB, S1).is_err(), "and the doomed stage is not brought back");
    let events = {
        let txn = m.begin_write(crate::WriterHolder::Ddl).unwrap();
        let n = crate::register::timeline(&txn, DB, "orders").unwrap().events().len();
        txn.abort().unwrap();
        n
    };
    assert_eq!(events, 2, "the late binding took effect as an event (it makes writes to S1 late)");
}

#[test]
fn a_stage_created_behind_an_event_that_is_already_above_its_deadline_is_doomed_at_once() {
    // The member learns S2's binding (and S2) first; S1's creation arrives after, in a later window.
    let w = world();
    let (m, _d) = with_orders();
    m.apply_batch(std::slice::from_ref(&w.s2)).unwrap();
    window(&m, std::slice::from_ref(&w.bind_s2));
    assert_eq!(m.resolve(DB, "orders").unwrap().physical, S2, "premise");
    window(&m, std::slice::from_ref(&w.s1)); // the creation of a stage that is already doomed
    assert!(
        m.get_collection(DB, S1).is_err(),
        "a stage this member knows is alive or buried by its own test: never left standing"
    );
    assert_eq!(buried_at(&m, S1), Some(w.bind_s2.stamp));
}

// -- Item 6b: a staging write addressed to a stage this member holds no collection of (decision 4, rule S widened; D-3) --------------------------------

/// The author's staged row into S1, written before S1's deadline (a stamp below any binding S1 could have).
fn staged_row(w: &World) -> OplogEntry {
    let s1_meta = w.a.get_collection(DB, S1).unwrap();
    w.a.insert(&s1_meta, doc! { "_id": 9, "v": "staged" }).unwrap();
    everything(&w.a)
        .into_iter()
        .find(|e| e.kind == OpKind::Insert && e.collection == CollectionId::derive(DB, S1))
        .expect("the staged row's entry")
}

/// A member holding `orders` that has buried S1 as doomed: it took both creations and S2's binding in effect.
fn member_that_doomed_s1(w: &World) -> (Engine, tempfile::TempDir) {
    let (m, d) = with_orders();
    m.apply_batch(&[w.s1.clone(), w.s2.clone()]).unwrap();
    window(&m, std::slice::from_ref(&w.bind_s2));
    assert!(m.get_collection(DB, S1).is_err(), "premise: S1 is doomed");
    (m, d)
}

fn held_entries_at(e: &Engine, stamp: &Stamp) -> usize {
    everything(e).iter().filter(|x| x.stamp == *stamp).count()
}

/// Whether the log holds the entry stamped `stamp` marked as never applied here (ADR-275). Read from the table.
fn marked(e: &Engine, stamp: &Stamp) -> bool {
    let txn = e.db().begin_read().unwrap();
    let table = txn.open_table(crate::tables::OPLOG_UNAPPLIED).unwrap();
    table.get(crate::codec::oplog_key(stamp).as_slice()).unwrap().is_some()
}

/// Whether a consumer of this member's changes (a stream, webhook delivery, the embedding worker) is handed the entry.
fn delivered(e: &Engine, stamp: &Stamp) -> bool {
    e.entries_for_delivery(Hlc::ZERO, 10_000, WalkScope::Background)
        .unwrap()
        .entries
        .iter()
        .any(|x| x.stamp == *stamp)
}

#[test]
fn a_staging_write_to_a_doomed_stage_is_served_onward_and_stores_nothing() {
    let w = world();
    let row = staged_row(&w);
    let (m, _d) = member_that_doomed_s1(&w);
    window(&m, std::slice::from_ref(&row)); // the staging write arrives after the burial
    assert_eq!(
        m.rows_under(CollectionId::derive(DB, S1)).unwrap(),
        0,
        "nothing is stored for a doomed stage"
    );
    assert_eq!(
        held_entries_at(&m, &row.stamp),
        1,
        "and the write is appended and served onward, so a member behind this one still learns of it"
    );
}

#[test]
fn the_same_staging_write_arriving_again_leaves_one_entry_in_the_oplog() {
    let w = world();
    let row = staged_row(&w);
    let (m, _d) = member_that_doomed_s1(&w);
    window(&m, std::slice::from_ref(&row));
    window(&m, std::slice::from_ref(&row));
    assert_eq!(
        held_entries_at(&m, &row.stamp),
        1,
        "a window sent again appends nothing a second time: the entry is one in the oplog"
    );
}

/// Rule S is gone (ADR-275 supersedes ADR-272's decisions 4 and 9): a write this member takes and does not apply is kept, whatever its
/// writer, its stage or its binding. So this row NO LONGER TELLS the stage's author's row from another origin's: the distinction is gone
/// under K1. Another origin's write into the doomed stage is history here and, as the author's row is, kept and served onward, marked as
/// never applied, storing nothing and handed to no consumer.
#[test]
fn a_write_of_another_origin_to_a_doomed_stage_is_kept_marked_and_stores_nothing() {
    let w = world();
    let (m, _d) = member_that_doomed_s1(&w);
    // another member wrote into a collection of S1's id (it made its own stage of that name): not the stage's author
    let (c, _dc) = engine();
    c.create_stage(DB, S1, MergePolicy::Document, Hlc::new(physical_now_ms() + 500, 0)).unwrap();
    let c_meta = c.get_collection(DB, S1).unwrap();
    c.insert(&c_meta, doc! { "_id": 9, "v": "not the author's" }).unwrap();
    let theirs = everything(&c)
        .into_iter()
        .find(|e| e.kind == OpKind::Insert && e.collection == CollectionId::derive(DB, S1))
        .unwrap();
    window(&m, std::slice::from_ref(&theirs));
    assert_eq!(
        held_entries_at(&m, &theirs.stamp),
        1,
        "it is kept and served to a peer, as the author's row is: no rule tells their origins apart"
    );
    assert!(marked(&m, &theirs.stamp), "marked as never applied here");
    assert_eq!(
        m.rows_under(CollectionId::derive(DB, S1)).unwrap(),
        0,
        "and nothing is stored under S1"
    );
    assert!(!delivered(&m, &theirs.stamp), "and no consumer is handed it");
}

#[test]
fn a_doomed_stage_is_remembered_across_a_restart() {
    let w = world();
    let row = staged_row(&w);
    let (m, d) = member_that_doomed_s1(&w);
    assert!(m.close().is_ok(), "the engine closed");
    let reopened = Engine::open(&d.path().join("kimmy.redb")).unwrap();
    window(&reopened, std::slice::from_ref(&row));
    assert_eq!(
        held_entries_at(&reopened, &row.stamp),
        1,
        "a member that restarted still knows S1 was buried as doomed, and serves the staging write onward"
    );
}

/// `row`, as another write of the same author's, stamped at `wall_ms` (its own `_id`).
fn row_at(w: &World, row: &OplogEntry, wall_ms: u64, id: i32) -> OplogEntry {
    let mut other = row.clone();
    other.stamp = Stamp::new(Hlc::new(wall_ms, 0), w.a.node_id(), w.a.epoch());
    other.doc_id = Some(kimmy_core::DocId::Int64(i64::from(id)));
    other
}

/// Rule S is gone (ADR-275): a write below the stage's binding (a staging row) and one above it (a late write of that binding) now have
/// one outcome on a member that buried the stage: both are kept and served onward, marked as never applied, and neither is stored. So this
/// row NO LONGER TELLS a write below the binding from one above it. The binding's effect as an event is held by
/// `a_valid_binding_of_a_doomed_stage_that_arrives_later_takes_effect_and_is_never_visible`.
#[test]
fn a_write_below_or_above_a_doomed_stages_binding_is_kept_marked_and_stores_nothing() {
    let w = world();
    let row = staged_row(&w);
    let binding_wall = row.stamp.hlc.wall_ms + 5;
    let late_binding = bind_of(&w.a, S1, binding_wall); // valid: at or below S1's deadline
    let above = row_at(&w, &row, binding_wall + 5, 10);
    let (m, _d) = member_that_doomed_s1(&w);
    window(&m, std::slice::from_ref(&late_binding)); // a valid binding of a doomed stage takes effect as an event
    window(&m, std::slice::from_ref(&row));
    window(&m, std::slice::from_ref(&above));
    for (name, write) in [("below", &row), ("above", &above)] {
        assert_eq!(
            held_entries_at(&m, &write.stamp),
            1,
            "the write {name} the stage's binding is kept and served to a peer"
        );
        assert!(
            marked(&m, &write.stamp),
            "the write {name} the binding is marked as never applied"
        );
    }
    assert_eq!(
        m.rows_under(CollectionId::derive(DB, S1)).unwrap(),
        0,
        "and neither is stored under S1"
    );
}

#[test]
fn a_staging_write_with_a_far_future_stamp_is_refused_before_it_is_relayed() {
    let w = world();
    let row = staged_row(&w);
    let far = row_at(&w, &row, physical_now_ms() + 10 * 3_600_000, 11);
    let (m, _d) = member_that_doomed_s1(&w);
    let outcome = window(&m, std::slice::from_ref(&far));
    assert_eq!(
        outcome.clock_refused, 1,
        "the stamp is past the bound U1 holds every replicated entry to: {outcome:?}"
    );
    assert_eq!(
        held_entries_at(&m, &far.stamp),
        0,
        "a relayed write is bounded like every other: nothing is appended or witnessed on a stamp past the bound"
    );
}

// -- Item 6b, the trigger is the creation row and no collection alive: no cause is read --------------------------------------------

#[test]
fn a_stage_buried_by_the_loser_rule_serves_a_staging_write_onward_as_well() {
    let w = world();
    let row = staged_row(&w);
    let binding_wall = row.stamp.hlc.wall_ms + 5;
    let bind_s1 = bind_of(&w.a, S1, binding_wall); // S1's own valid binding, above the staged row
    let (m, _d) = with_orders();
    m.apply_batch(&[w.s1.clone(), w.s2.clone()]).unwrap();
    window(&m, std::slice::from_ref(&bind_s1));
    window(&m, std::slice::from_ref(&w.bind_s2)); // S2's binding is above S1's: S1 is buried by the loser rule, not by a later event alone
    assert!(m.get_collection(DB, S1).is_err(), "premise: S1 is buried");
    window(&m, std::slice::from_ref(&row));
    assert_eq!(
        held_entries_at(&m, &row.stamp),
        1,
        "a staging write below its stage's binding is served onward wherever the stage is not alive here, whatever buried it"
    );
}

#[test]
fn a_staging_write_held_as_state_is_released_when_it_arrives_in_position_after_the_burial() {
    // The stage's deadline is its creation's own HLC, and the event that buries it is ANOTHER origin's drop of the name: an event of the stage's
    // own origin would raise the version vector of that origin above the held row, and the end-of-window sweep of superseded marks would drop
    // the mark before the entry arrives (review of items 6 and 6b, F2)
    let (a, _da) = engine();
    a.create_stage(DB, S1, MergePolicy::Document, Hlc::new(physical_now_ms(), 0)).unwrap();
    let creation = creation_of(&a, S1);
    let stage = a.get_collection(DB, S1).unwrap();
    a.insert(&stage, doc! { "_id": 9, "v": "staged" }).unwrap();
    let row = everything(&a)
        .into_iter()
        .find(|e| e.kind == OpKind::Insert && e.collection == CollectionId::derive(DB, S1))
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(5));
    let (z, _dz) = engine();
    z.create_collection(DB, "orders").unwrap();
    std::thread::sleep(std::time::Duration::from_millis(5));
    assert!(z.drop_collection(DB, "orders").unwrap(), "premise: Z dropped the name");
    let (m, _dm) = engine();
    window(&m, std::slice::from_ref(&creation));
    // the row reached this member first as a snapshot document would: held state, in the oplog with a mark, S1 still alive
    m.apply_held_for_test(&m.get_collection(DB, S1).unwrap(), &row).unwrap();
    window(&m, &everything(&z)); // the drop of the name, stamped above S1's deadline: S1 is buried
    assert!(m.get_collection(DB, S1).is_err(), "premise: S1 is buried");
    let before = m.held_marks_released();
    window(&m, std::slice::from_ref(&row)); // and now it arrives in position
    assert_eq!(
        m.held_marks_released(),
        before + 1,
        "an entry held as state that arrives in a contiguous window has its mark released, wherever it is addressed"
    );
}

#[test]
fn a_staging_row_for_a_creation_a_database_drop_refused_is_served_onward_once() {
    // A starts a replacing `$out`, B drops the database, C hears the drop first (the race of the stage-drop tests): the creation is
    // refused as history here, its row is kept, and the author's staging row for it is still served onward, once
    let (a, _da) = engine();
    let (d, _dd) = engine();
    d.create_collection(DB, "orders").unwrap();
    a.create_stage(DB, S1, MergePolicy::Document, Hlc::new(physical_now_ms() + 60_000, 0)).unwrap();
    let creation = creation_of(&a, S1);
    let stage = a.get_collection(DB, S1).unwrap();
    a.insert(&stage, doc! { "_id": 9, "v": "staged" }).unwrap();
    let row = everything(&a)
        .into_iter()
        .find(|e| e.kind == OpKind::Insert && e.collection == CollectionId::derive(DB, S1))
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(5));
    assert!(d.drop_database(DB).unwrap(), "premise: the database is dropped");
    let (m, _dm) = engine();
    window(&m, &everything(&d));
    window(&m, &[creation, row.clone()]);
    assert!(m.get_collection(DB, S1).is_err(), "premise: the creation was refused as history");
    assert_eq!(
        held_entries_at(&m, &row.stamp),
        1,
        "the author's staging row for a creation the database's drop refused is appended and served onward, once"
    );
}

// -- F1 of the review of items 6 and 6b: the creation of a stage that arrives after the drop of its name ---------------------------------

#[test]
fn a_stage_is_buried_on_both_members_whichever_of_its_creation_and_the_drop_of_its_name_arrives_first()
 {
    // W creates the stage S1 of `orders` (the deadline is its creation's own HLC) and vanishes. Z drops `orders` after the deadline.
    // X meets the creation and then the drop; Y meets the drop first (an ordinary drop: the identity's tombstone) and then the creation.
    let (w, _dw) = engine();
    w.create_stage(DB, S1, MergePolicy::Document, Hlc::new(physical_now_ms(), 0)).unwrap();
    let creation = creation_of(&w, S1);
    std::thread::sleep(std::time::Duration::from_millis(5));
    let (z, _dz) = engine();
    z.create_collection(DB, "orders").unwrap();
    std::thread::sleep(std::time::Duration::from_millis(5));
    assert!(z.drop_collection(DB, "orders").unwrap(), "premise: Z dropped the name");
    let from_z = everything(&z);
    let (x, _dx) = engine();
    window(&x, std::slice::from_ref(&creation));
    window(&x, &from_z);
    let (y, _dy) = engine();
    window(&y, &from_z);
    assert!(
        y.collection_dropped_at(CollectionId::derive(DB, "orders")).unwrap().is_some(),
        "premise: Y holds the drop as the identity's tombstone"
    );
    window(&y, std::slice::from_ref(&creation));
    assert!(
        x.get_collection(DB, S1).is_err(),
        "X, which met the creation first, buried the stage when the drop arrived"
    );
    assert!(
        y.get_collection(DB, S1).is_err(),
        "Y, which met the drop first, buries the stage as soon as its creation arrives: nothing later repairs a stage whose writer is gone"
    );
}

// -- F4 of the review of items 6 and 6b (Chris, 2026-11-23): no cause is recorded; a binding is judged by the register alone ---------------

/// The drop of `orders`, stamped `wall_ms`, as a member `z` would send it.
fn drop_of_orders(z: &Engine, wall_ms: u64) -> OplogEntry {
    OplogEntry {
        stamp: Stamp::new(Hlc::new(wall_ms, 0), z.node_id(), z.epoch()),
        kind: OpKind::DropCollection,
        collection: CollectionId::derive(DB, "orders"),
        doc_id: None,
        body: Some(bson::serialize_to_vec(&kimmy_core::CollectionRef::new(DB, "orders")).unwrap()),
        meta: None,
    }
}

fn register_holds_an_event_for_orders(e: &Engine) -> bool {
    use redb::ReadableDatabase;
    let txn = e.db().begin_read().unwrap();
    crate::register::has_events(&txn, DB, "orders").unwrap()
}

#[test]
fn a_tombstone_on_a_stage_never_makes_its_valid_binding_history() {
    // A stage that carries a tombstone here, whatever buried it and at whatever stamp, still has its valid binding (stamped at or below the deadline, in
    // position) judged by the register alone: it takes effect as a register event, and it is never visible while the stage is not alive here. Two stamps:
    // the tombstone above the binding (the drop of the name after the deadline buried the stage) and below it (the database's drop, before the binding)
    for tombstone_above_the_binding in [true, false] {
        let (a, _da) = engine();
        let (z, _dz) = engine();
        let now = physical_now_ms();
        a.create_stage(DB, S1, MergePolicy::Document, Hlc::new(now + 60_000, 0)).unwrap();
        let creation = creation_of(&a, S1);
        let (m, _dm) = engine();
        window(&m, std::slice::from_ref(&creation));
        let binding_wall = creation.stamp.hlc.wall_ms + 10;
        if tombstone_above_the_binding {
            // the drop of the name stamped above the stage's deadline: the stage is buried by it, with a tombstone at that stamp
            window(&m, std::slice::from_ref(&drop_of_orders(&z, now + 120_000)));
        } else {
            // the database's drop, stamped just above the creation and below the binding: the stage is buried with a tombstone below the binding
            z.create_collection(DB, "orders").unwrap();
            std::thread::sleep(std::time::Duration::from_millis(5));
            assert!(z.drop_database(DB).unwrap());
            window(&m, &everything(&z));
        }
        assert!(
            m.get_collection(DB, S1).is_err(),
            "premise: the stage is buried here (above the binding: {tombstone_above_the_binding})"
        );
        assert!(
            m.collection_dropped_at(CollectionId::derive(DB, S1)).unwrap().is_some(),
            "premise: the stage's own id carries a tombstone"
        );
        let binding_wall = if tombstone_above_the_binding {
            binding_wall
        } else {
            binding_wall.max(
                m.collection_dropped_at(CollectionId::derive(DB, S1)).unwrap().unwrap().hlc.wall_ms
                    + 1,
            )
        };
        let bind = bind_of(&a, S1, binding_wall);
        window(&m, std::slice::from_ref(&bind));
        assert!(
            register_holds_an_event_for_orders(&m),
            "the valid binding is stored in the register, not history (tombstone above the binding: {tombstone_above_the_binding})"
        );
        assert!(
            m.resolve(DB, "orders").is_err() && m.get_collection(DB, S1).is_err(),
            "and it is never visible while its physical is not alive here (tombstone above the binding: {tombstone_above_the_binding})"
        );
    }
}

// -- DOOM and the clock bound (the independent reviewer's out-of-model risk, 2026-11-23) -------------------------------------------
//
// DOOM rests on HLC order: a valid binding is stamped at or below the deadline, and the dooming event strictly above it. The model has
// no clock bound, so it cannot say what a far-future dooming event does. In the product the event is refused until due (U1, decision
// 14 ruling (c)) before it is witnessed or written, so it is not an event in effect, and nothing is doomed by it until it is.

/// The clock bound the tests run under (`max_clock_skew_secs`, 300 s by default).
const CLOCK_BOUND_MS: u64 = 300_000;

/// A member holding `orders` and both stages, as `member_that_doomed_s1` starts, with no binding taken.
fn member_holding_both_stages(w: &World) -> (Engine, tempfile::TempDir) {
    let (m, d) = with_orders();
    m.apply_batch(&[w.s1.clone(), w.s2.clone()]).unwrap();
    assert!(m.get_collection(DB, S1).is_ok(), "premise: S1 is held");
    (m, d)
}

#[test]
fn a_dropping_event_stamped_past_the_bound_dooms_no_stage_until_it_is_due_and_one_inside_the_bound_does()
 {
    let w = world();
    let z = engine().0;
    let s1_deadline = w.s1.stamp.hlc.wall_ms + 5_000;
    assert!(s1_deadline < physical_now_ms() + 10_000, "premise: S1's deadline is a few seconds on");

    // The drop of `orders` stamped above S1's deadline and inside the bound: in effect, and it dooms S1 (the control).
    let (inside, _di) = member_holding_both_stages(&w);
    let due = drop_of_orders(&z, s1_deadline + 1_000);
    let outcome = window(&inside, std::slice::from_ref(&due));
    assert_eq!(outcome.clock_refused, 0, "premise: inside the bound: {outcome:?}");
    assert!(
        inside.get_collection(DB, S1).is_err(),
        "premise: a drop above the deadline, inside the bound, dooms the stage"
    );

    // The same drop stamped hours ahead: refused until due. It is not witnessed, no register event is written, S1 is not doomed.
    let (m, _dm) = member_holding_both_stages(&w);
    let far = drop_of_orders(&z, physical_now_ms() + 10 * 3_600_000);
    assert!(far.stamp.hlc.wall_ms > s1_deadline, "premise: above S1's deadline");
    let outcome = window(&m, std::slice::from_ref(&far));
    assert_eq!(
        outcome.clock_refused, 1,
        "the drop is past the bound U1 holds every replicated entry to: {outcome:?}"
    );
    assert!(
        m.get_collection(DB, S1).is_ok(),
        "S1 is doomed by an event that is refused until due, so by an event that is not in effect"
    );
    assert!(
        m.get_collection(DB, "orders").is_ok(),
        "the far drop is not applied: `orders` is still held"
    );
    assert!(!register_holds_an_event_for_orders(&m), "no event of the far drop is in the register");
    assert_eq!(held_entries_at(&m, &far.stamp), 0, "nothing is appended on a stamp past the bound");
    // What the window claimed to have processed is believed up to the bound and no further (the frame check), never to the far stamp.
    let witnessed = m.witnessed_vector().unwrap().get(far.stamp.origin());
    assert!(
        witnessed.wall_ms <= physical_now_ms() + CLOCK_BOUND_MS,
        "the far drop is not witnessed: the vector reads {witnessed:?} for its origin, past the bound"
    );
}

// -- B1: retention keeps a collection's tombstone while the log holds an entry of it (HP c0a6bf18, part 1) ---------------

/// A write into S1 by a member that never heard of its burial, stamped `wall_ms`. Above S1's tombstone where `wall_ms` is
/// above S2's binding: this member judges it history (a stage's name is not made again here) and keeps it, marked.
fn a_late_write_into_s1(wall_ms: u64) -> OplogEntry {
    OplogEntry {
        stamp: Stamp::new(Hlc::new(wall_ms, 0), NodeId::generate(), Epoch::ZERO),
        kind: OpKind::Insert,
        collection: CollectionId::derive(DB, S1),
        doc_id: Some(DocId::Int64(42)),
        body: Some(bson::serialize_to_vec(&doc! { "_id": 42, "v": "late" }).unwrap()),
        meta: None,
    }
}

/// Whether `e` holds an options row for `physical`.
fn options_row_held(e: &Engine, physical: &str) -> bool {
    let txn = e.db().begin_read().unwrap();
    let key = CollectionId::derive(DB, physical).0.to_be_bytes().to_vec();
    crate::register::carried_rows(&txn, crate::register::Carried::Options)
        .unwrap()
        .into_iter()
        .any(|(k, _)| k == key)
}

/// The world of B1's rows: `m` buried S1 at S2's binding (`t0 + 20 s`) and, if `late`, took the late write at `t0 + 30 s`,
/// kept marked; if `newer`, `m` then wrote something of its own above it, so the late write is not the log's newest.
/// S1's OPTIONS ROW is not B1's to keep here: a stage's names are kept from its creation on (unit N), and an options row
/// whose id has a names row is never collected (P12), so the rows below state it as a premise, not a claim.
struct Late {
    m: Engine,
    _dm: tempfile::TempDir,
    w: World,
    late: Option<OplogEntry>,
    t0: u64,
}

fn a_member_with_a_late_write(late: bool, newer: bool) -> Late {
    let w = world();
    let (m, dm) = member_that_doomed_s1(&w);
    let t0 = w.bind_s2.stamp.hlc.wall_ms - 20_000;
    assert_eq!(buried_at(&m, S1), Some(w.bind_s2.stamp), "premise: S1's tombstone is S2's binding");
    assert!(options_row_held(&m, S1), "premise: m holds S1's options row");
    let late = late.then(|| {
        let entry = a_late_write_into_s1(t0 + 30_000);
        window(&m, std::slice::from_ref(&entry));
        assert!(
            held_entries_at(&m, &entry.stamp) == 1 && marked(&m, &entry.stamp),
            "premise: the late write is history here, kept marked"
        );
        entry
    });
    if newer {
        // Into a collection of its own: `orders` is a swapped name here, served by a stage.
        m.advance_clock_past(&Stamp::new(Hlc::new(t0 + 30_000, 9), m.node_id(), m.epoch()));
        let notes = m.create_collection(DB, "notes").unwrap();
        m.insert(&notes, doc! { "_id": 2, "v": "newer" }).unwrap();
        let landed = crate::docs::record_stamp(&m, &notes, &DocId::Int64(2)).unwrap();
        assert!(
            landed.is_some_and(|stamp| stamp.hlc > Hlc::new(t0 + 30_000, 0)),
            "premise: the newer write landed, above the late write: {landed:?}"
        );
    }
    Late { m, _dm: dm, w, late, t0 }
}

/// Row 1. S1's tombstone is past its retention (cutoff t0 + 25 s) and the late write, above it, is not (t0 + 30 s).
/// While the log holds that write, the tombstone that judged it stays, and its options row with it.
#[test]
fn a_tombstone_past_its_retention_is_kept_while_the_log_holds_an_entry_of_its_collection() {
    let world = a_member_with_a_late_write(true, true);
    let (m, late) = (&world.m, world.late.as_ref().unwrap());

    m.collect_garbage_at(world.t0 + 26_000, crate::RetentionPolicy::new(1, 1)).unwrap();

    assert_eq!(held_entries_at(m, &late.stamp), 1, "premise: the late write is still in the log");
    assert_eq!(
        buried_at(m, S1),
        Some(world.w.bind_s2.stamp),
        "CLAIM: the tombstone that judged it is kept"
    );
    assert!(
        options_row_held(m, S1),
        "premise: and its options row, which its names row keeps (P12)"
    );
}

/// Row 2. Once retention has taken the late write, the next pass takes the tombstone and its options row.
#[test]
fn a_kept_tombstone_goes_with_the_last_entry_of_its_collection() {
    let world = a_member_with_a_late_write(true, true);
    let (m, late) = (&world.m, world.late.as_ref().unwrap());
    m.collect_garbage_at(world.t0 + 26_000, crate::RetentionPolicy::new(1, 1)).unwrap();

    m.collect_garbage_at(world.t0 + 32_000, crate::RetentionPolicy::new(1, 1)).unwrap();

    assert_eq!(held_entries_at(m, &late.stamp), 0, "premise: retention took the late write");
    assert_eq!(buried_at(m, S1), None, "CLAIM: the tombstone goes");
    assert!(
        options_row_held(m, S1),
        "premise: its options row stays, which its names row keeps (P12)"
    );
}

/// Row 3, a control. No entry of S1 in the log past the pass: the tombstone is collected as before.
#[test]
fn a_tombstone_with_no_entry_of_its_collection_left_is_collected_as_before() {
    let world = a_member_with_a_late_write(false, true);
    let m = &world.m;

    m.collect_garbage_at(world.t0 + 26_000, crate::RetentionPolicy::new(1, 1)).unwrap();

    assert_eq!(buried_at(m, S1), None, "CLAIM: the tombstone is collected");
    assert!(
        options_row_held(m, S1),
        "premise: its options row stays, which its names row keeps (P12)"
    );
}

/// Row 4. The late write is the log's newest entry, which retention never takes: its tombstone stays however late the pass.
#[test]
fn a_tombstone_whose_entry_is_the_logs_newest_is_kept() {
    let world = a_member_with_a_late_write(true, false);
    let (m, late) = (&world.m, world.late.as_ref().unwrap());

    m.collect_garbage_at(world.t0 + 86_400_000, crate::RetentionPolicy::new(1, 1)).unwrap();

    assert_eq!(held_entries_at(m, &late.stamp), 1, "premise: the newest entry is never collected");
    assert_eq!(buried_at(m, S1), Some(world.w.bind_s2.stamp), "CLAIM: the tombstone is kept");
}

/// Whether `e` holds any row of the register's carried tables (`which`): a fresh member holds none.
fn carried_rows_held(e: &Engine, which: crate::register::Carried) -> usize {
    let txn = e.db().begin_read().unwrap();
    crate::register::carried_rows(&txn, which).unwrap().len()
}

/// Row 5 (HP's reading at a0e526aa, with its limits as premises). A FRESH member j, holding neither S1 nor a tombstone
/// of it and no register row, is handed the late write (a document write) by `m` after the pass of row 1. It stops and
/// fetches S1's scoped page from `m` once, as the transport plans one. The page carries the tombstone `m` kept; j records
/// it (the register does not own the id on a fresh member), and with the collection's own tombstone held the write is
/// history there too: the window is not stopped again.
#[test]
fn a_fresh_member_handed_a_kept_history_write_is_not_stopped_after_one_fetch() {
    let world = a_member_with_a_late_write(true, true);
    let (m, late) = (&world.m, world.late.as_ref().unwrap());
    m.collect_garbage_at(world.t0 + 26_000, crate::RetentionPolicy::new(1, 1)).unwrap();
    let (j, _dj) = engine();
    for which in [
        crate::register::Carried::Stages,
        crate::register::Carried::Register,
        crate::register::Carried::Info,
    ] {
        assert_eq!(carried_rows_held(&j, which), 0, "premise (a): j is fresh: no {which:?} row");
    }
    assert_eq!(late.kind, OpKind::Insert, "premise (b): the late write is a document write");
    let first = window(&j, std::slice::from_ref(late));
    assert!(first.unknown_collection > 0, "premise: j cannot place the write, and plans a fetch");
    let deferred = j.register_carried_drops_deferred();

    let id = CollectionId::derive(DB, S1);
    let page = m.snapshot_page(None, Some(id)).unwrap();
    j.apply_snapshot_page(m.node_id(), &mut crate::SnapshotProgress::of_collection(id), &page)
        .unwrap();
    assert!(
        j.collection_dropped_at(id).unwrap().is_some(),
        "CLAIM: the fetch brings the tombstone m kept"
    );
    assert_eq!(
        j.register_carried_drops_deferred(),
        deferred,
        "premise (c): j is fresh: the fetch deferred no carried drop"
    );
    let retry = window(&j, std::slice::from_ref(late));

    assert_eq!(retry.unknown_collection, 0, "CLAIM: after one fetch the window is not stopped");
    assert!(j.get_collection(DB, S1).is_err(), "CLAIM: and no collection is made of the write");
}

/// Row 6. A plain collection dropped here, whose drop's own entry is the log's newest. The log holds entries of the collection AT
/// its tombstone's stamp (the drop's own, which retention never takes) and BELOW it (the dropped life's insert), and none above it. The
/// tombstone is kept however late the pass, and the options row follows it (P12: its own tombstone holds it, and a plain name has no
/// names row). Kills "only an entry above the tombstone keeps it" and "the options row does not follow".
#[test]
fn a_tombstone_whose_own_drop_is_the_logs_newest_entry_is_kept_with_its_options_row() {
    const PLAIN: &str = "ledger";
    let (m, _dm) = engine();
    let plain = m.create_collection(DB, PLAIN).unwrap();
    m.insert(&plain, doc! { "_id": 1 }).unwrap();
    assert!(m.drop_collection(DB, PLAIN).unwrap(), "premise: the drop");
    m.finish_purges_now().unwrap();
    let dropped = buried_at(&m, PLAIN).expect("premise: its tombstone");
    assert!(options_row_held(&m, PLAIN), "premise: its options row");
    let newest = everything(&m).pop().expect("premise: an entry");
    assert!(
        newest.collection == CollectionId::derive(DB, PLAIN) && newest.stamp.hlc <= dropped.hlc,
        "premise: the log's newest entry is the collection's own, at or below its tombstone: {newest:?}"
    );
    assert!(
        everything(&m)
            .iter()
            .any(|e| e.collection == CollectionId::derive(DB, PLAIN) && e.stamp.hlc < dropped.hlc),
        "premise: and an entry of it below its tombstone"
    );

    m.collect_garbage_at(physical_now_ms() + 86_400_000, crate::RetentionPolicy::new(1, 1))
        .unwrap();

    assert_eq!(buried_at(&m, PLAIN), Some(dropped), "CLAIM: the tombstone is kept");
    assert!(options_row_held(&m, PLAIN), "CLAIM: and its options row follows it");
}

/// Row 7. Row 1's pass: retention remembers the tombstone it kept, with the newest entry of its collection it saw (the late
/// write). Kills "the memo is never set" (white-box, through the crate's field).
#[test]
fn a_kept_tombstone_is_remembered_with_the_newest_entry_of_its_collection() {
    let world = a_member_with_a_late_write(true, true);
    let (m, late) = (&world.m, world.late.as_ref().unwrap());

    m.collect_garbage_at(world.t0 + 26_000, crate::RetentionPolicy::new(1, 1)).unwrap();

    assert_eq!(buried_at(m, S1), Some(world.w.bind_s2.stamp), "premise: the tombstone is kept");
    assert_eq!(
        m.kept_tombstones.lock().get(&CollectionId::derive(DB, S1).0).copied(),
        Some(late.stamp.hlc),
        "CLAIM: retention remembers it, with the late write's stamp"
    );
}

/// Row 8. Row 1's world, with the late write's entry unreadable in m's log (its value overwritten by hand, as a damaged store holds
/// it). An entry retention cannot read might name any collection, so it keeps every expired collection tombstone it asked about.
/// Kills "an undecodable entry is passed over".
#[test]
fn an_unreadable_entry_keeps_an_expired_collection_tombstone() {
    let world = a_member_with_a_late_write(true, true);
    let (m, late) = (&world.m, world.late.as_ref().unwrap());
    m.corrupt_oplog_entry_for_test(&late.stamp);

    m.collect_garbage_at(world.t0 + 26_000, crate::RetentionPolicy::new(1, 1)).unwrap();

    assert_eq!(buried_at(m, S1), Some(world.w.bind_s2.stamp), "CLAIM: the tombstone is kept");
}

/// Row 9, the race (the tester's SHOULD, ruled in). Retention walks the log and finds no entry of S1, so S1's expired tombstone is
/// to go; between the walk and the writer, a window lands the late write into S1, which is judged history against the tombstone still
/// standing and kept, marked. The pass must not then remove the tombstone that judged it: it is B1's world again. The race is driven
/// by the seam at `Race::TombstoneRemoval`.
#[test]
fn a_write_of_a_collection_kept_between_the_walk_and_the_removal_keeps_its_tombstone() {
    use std::sync::Arc;

    use crate::sync::race_hooks::{self, Race};

    let Late { m, _dm, w, t0, .. } = a_member_with_a_late_write(false, true);
    let m = Arc::new(m);
    let late = a_late_write_into_s1(t0 + 30_000);
    let (competitor, entry) = (Arc::clone(&m), late.clone());

    race_hooks::race(
        Race::TombstoneRemoval,
        move || window(&competitor, std::slice::from_ref(&entry)),
        || m.collect_garbage_at(t0 + 26_000, crate::RetentionPolicy::new(1, 1)).unwrap(),
    );

    assert!(
        held_entries_at(&m, &late.stamp) == 1 && marked(&m, &late.stamp),
        "premise: the write landed between the walk and the removal, kept as history, marked"
    );
    assert_eq!(
        buried_at(&m, S1),
        Some(w.bind_s2.stamp),
        "CLAIM: the tombstone that judged it is kept"
    );
    race_hooks::assert_absorbed(Race::TombstoneRemoval);
}

/// Row 10, the control of row 9. A write of ANOTHER collection lands at the same seam: nothing of S1 arrived during the walk, so the
/// expired tombstone IS collected. A member that is taking writes is never kept from collecting a tombstone by writes of other
/// collections.
#[test]
fn a_write_of_another_collection_between_the_walk_and_the_removal_keeps_nothing() {
    use std::sync::Arc;

    use crate::sync::race_hooks::{self, Race};

    let Late { m, _dm, t0, .. } = a_member_with_a_late_write(false, true);
    let m = Arc::new(m);
    let competitor = Arc::clone(&m);

    race_hooks::race(
        Race::TombstoneRemoval,
        move || {
            let notes = competitor.get_collection(DB, "notes").unwrap();
            competitor.insert(&notes, doc! { "_id": 3, "v": "unrelated" }).unwrap()
        },
        || m.collect_garbage_at(t0 + 26_000, crate::RetentionPolicy::new(1, 1)).unwrap(),
    );

    let notes = m.get_collection(DB, "notes").unwrap();
    assert!(
        m.get(&notes, &DocId::Int64(3)).unwrap().is_some(),
        "premise: the unrelated write landed between the walk and the removal"
    );
    assert_eq!(buried_at(&m, S1), None, "CLAIM: the expired tombstone is collected");
}

/// Row 11, row 9's race with the arrived write's stored entry unreadable (its value overwritten by hand, as a damaged store holds
/// it). An arrival retention cannot read under the writer might name any collection, so the tombstones it asked about are kept, as
/// an unreadable entry in the walk keeps them (row 8).
#[test]
fn an_unreadable_arrival_between_the_walk_and_the_removal_keeps_the_tombstone() {
    use std::sync::Arc;

    use crate::sync::race_hooks::{self, Race};

    let Late { m, _dm, w, t0, .. } = a_member_with_a_late_write(false, true);
    let m = Arc::new(m);
    let late = a_late_write_into_s1(t0 + 30_000);
    let key = crate::codec::oplog_key(&late.stamp);
    let (competitor, entry) = (Arc::clone(&m), late.clone());

    race_hooks::race(
        Race::TombstoneRemoval,
        move || {
            window(&competitor, std::slice::from_ref(&entry));
            competitor.corrupt_oplog_entry_for_test(&entry.stamp);
        },
        || m.collect_garbage_at(t0 + 26_000, crate::RetentionPolicy::new(1, 1)).unwrap(),
    );

    let held = {
        let txn = m.db().begin_read().unwrap();
        let oplog = txn.open_table(crate::tables::OPLOG).unwrap();
        oplog.get(key.as_slice()).unwrap().map(|value| value.value().to_vec())
    };
    assert_eq!(
        held.as_deref(),
        Some(b"not an entry".as_slice()),
        "premise: the arrival is in the log, unreadable"
    );
    assert_eq!(buried_at(&m, S1), Some(w.bind_s2.stamp), "CLAIM: the tombstone is kept");
    race_hooks::assert_absorbed(Race::TombstoneRemoval);
}
