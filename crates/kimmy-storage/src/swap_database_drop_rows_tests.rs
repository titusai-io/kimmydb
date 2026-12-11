//! A swapped name under a database's drop, on one member and by hand-built entries: the rows of the change that makes the register's
//! function decide, written on today's tree and green on it. Each says whether it is a guard or a pin of today's answer.

use bson::doc;
use kimmy_core::{DocId, OpKind};

use crate::gone_arm_guard_tests::{
    bind_at, database_drop_at, engine, flipped, identity, stage_id, stamp_at, window, world,
    write_to,
};
use crate::physical_now_ms;

fn absent(e: &crate::Engine) -> bool {
    matches!(
        e.resolve("app", "orders"),
        Err(crate::StorageError::Core(kimmy_core::Error::CollectionNotFound { .. }))
    )
}

/// A write after a database drop to the bound physical ends absent: the name is gone, the write is history. (A guard.)
#[test]
fn a_write_above_a_database_drop_to_a_bound_stage_is_lost_and_the_name_is_absent() {
    let w = world();
    let (m, _d, bind) = flipped(&w);
    let drop = database_drop_at(&w, bind.stamp.hlc.wall_ms + 5);
    window(&m, std::slice::from_ref(&drop));
    assert!(absent(&m), "the database's drop ended the name");
    let late = write_to(&w, stage_id(), drop.stamp.hlc.wall_ms + 5);
    let outcome = window(&m, std::slice::from_ref(&late));
    assert_eq!((outcome.unknown_collection, outcome.superseded, outcome.applied), (0, 1, 0));
    assert!(absent(&m), "and the name stays absent");
}

/// A stage made at or below the database's drop and bound above it: absent, and the stage never ready. A write above the drop to it
/// is history. (A guard.)
#[test]
fn a_stage_made_below_a_database_drop_and_bound_above_it_is_never_served() {
    let w = world();
    let (m, _d) = engine();
    m.apply_batch(std::slice::from_ref(&w.creation)).unwrap();
    let wall = w.creation.stamp.hlc.wall_ms.max(physical_now_ms()) + 1;
    let drop = database_drop_at(&w, wall);
    window(&m, std::slice::from_ref(&drop));
    let bind = bind_at(&w, wall + 5);
    window(&m, std::slice::from_ref(&bind));
    assert!(absent(&m), "the name is absent: the stage was made below the drop");
    assert!(m.get_collection("app", "orders.__stg.a1").is_err(), "and the stage stands nowhere");
    let late = write_to(&w, stage_id(), wall + 10);
    let outcome = window(&m, std::slice::from_ref(&late));
    assert_eq!((outcome.unknown_collection, outcome.applied), (0, 0), "{outcome:?}");
}

/// The control: a plain collection keeps what it always did. A database drop buries it, and a write above the drop by a member that
/// had not heard of the drop makes it again. (A guard.)
#[test]
fn a_write_above_a_database_drop_makes_a_plain_collection_again() {
    let w = world();
    let (m, _d) = engine();
    let items = m.create_collection("app", "items").unwrap();
    let wall = items.created.wall_ms.max(physical_now_ms()) + 1;
    let drop = database_drop_at(&w, wall);
    window(&m, std::slice::from_ref(&drop));
    assert!(m.get_collection("app", "items").is_err(), "premise: the database's drop buried it");
    let mut late = write_to(&w, kimmy_core::CollectionId::derive("app", "items"), wall + 5);
    late.doc_id = Some(DocId::Int64(1));
    let outcome = window(&m, std::slice::from_ref(&late));
    assert_eq!((outcome.unknown_collection, outcome.applied), (0, 1), "{outcome:?}");
    assert!(m.get_collection("app", "items").is_ok(), "the collection stands again");
    let _ = doc! {};
    let _ = stamp_at;
    let _ = OpKind::Insert;
    let _ = identity;
}

/// TODAY'S ANSWER, a pin: a drop of the name below a stage's creation is not a logical drop, and yet the register of a member that
/// holds the drop and then the binding holds the drop beside the binding (the seed puts it there). The function holds the binding alone.
/// Once the seed is gone the drop is not an event.
#[test]
fn a_drop_below_the_first_stage_is_in_the_register_today() {
    use redb::ReadableDatabase;
    let w = world();
    let (m, _d) = engine();
    let orders = m.create_collection("app", "orders").unwrap();
    let wall = orders.created.wall_ms.max(w.creation.stamp.hlc.wall_ms).max(physical_now_ms()) + 1;
    // the stage's creation is above the drop: the drop is made first by this member, then the stage arrives
    assert!(m.drop_collection("app", "orders").unwrap());
    m.apply_batch(std::slice::from_ref(&w.creation)).unwrap();
    let bind = bind_at(&w, wall.max(w.creation.stamp.hlc.wall_ms) + 5);
    window(&m, std::slice::from_ref(&bind));
    let txn = m.db().begin_read().unwrap();
    let events = crate::register::timeline_read(&txn, "app", "orders").unwrap();
    let kinds: Vec<_> = events.events().iter().map(|(_, e)| e.clone()).collect();
    let drops =
        kinds.iter().filter(|e| matches!(e, kimmy_core::RegisterEvent::LogicalDrop)).count();
    // measured: the register holds the seeded drop today
    assert_eq!(drops, 1, "today: {kinds:?}");
}
