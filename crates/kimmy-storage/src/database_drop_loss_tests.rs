//! The writes a drop of a swapped name's database, or a drop and a creation made by a member that had not heard of the swap, lose
//! (ADR-272, decisions 6, 8 and 17): each write the register function calls late is reported once by a loss record, on every member,
//! whatever order the facts reached it in. The facts are applied to a real engine one window at a time in every order, and the records
//! the member holds at the end are the expected ones, no more and no fewer.

use bson::doc;
use kimmy_core::{
    CollectionCreate, CollectionId, CollectionRef, DocId, Hlc, MergePolicy, OpKind, OplogEntry,
    OutLoss, Stamp,
};

use crate::Engine;
use crate::gone_arm_guard_tests::{
    World, bind_at, database_drop_at, engine, everything, identity, stage_id, window, world,
};
use crate::out_loss::Carried;
use crate::out_loss_late_tests::{late_writes, records, the_record_of};

const DB: &str = "app";

/// Every order of `items`.
fn orders_of<T: Clone>(items: &[T]) -> Vec<Vec<T>> {
    if items.len() <= 1 {
        return vec![items.to_vec()];
    }
    let mut all = Vec::new();
    for at in 0..items.len() {
        let mut rest = items.to_vec();
        let first = rest.remove(at);
        for mut tail in orders_of(&rest) {
            tail.insert(0, first.clone());
            all.push(tail);
        }
    }
    all
}

/// A write of document `id` to the collection `to`, stamped at `wall_ms` by `by`.
fn write_by(by: &Engine, to: CollectionId, id: i64, wall_ms: u64) -> OplogEntry {
    OplogEntry {
        stamp: Stamp::new(Hlc::new(wall_ms, 0), by.node_id(), by.epoch()),
        kind: OpKind::Replace,
        collection: to,
        doc_id: Some(DocId::Int64(id)),
        body: Some(bson::serialize_to_vec(&doc! { "_id": id, "v": "written" }).unwrap()),
        meta: None,
    }
}

/// The loss record a write of `write_by` is expected to leave: its post-image is the whole document, which is small.
fn loss_of(write: &OplogEntry) -> OutLoss {
    let DocId::Int64(id) = write.doc_id.clone().expect("a document write") else { panic!() };
    the_record_of(write, Some(doc! { "_id": id, "v": "written" }), false)
}

/// What the member holds in effect, as (document, physical, wall time of the lost write), oldest write first, and that nothing waits.
fn held(m: &Engine) -> Vec<(DocId, CollectionId, u64)> {
    assert!(records(m, Carried::Pending).is_empty(), "no record waits for an event");
    let mut held: Vec<_> = records(m, Carried::Records)
        .into_iter()
        .map(|r| (r.loss.loser, r.entry.doc_id.clone().unwrap(), r.loss.physical))
        .collect();
    held.sort();
    held.into_iter().map(|(loser, id, physical)| (id, physical, loser.hlc.wall_ms)).collect()
}

/// What a record of `write` is expected to say in brief: the document, the physical it went to and its wall time. `losses` has the full
/// records.
fn said_of(write: &OplogEntry) -> (DocId, CollectionId, u64) {
    (write.doc_id.clone().unwrap(), write.collection, write.stamp.hlc.wall_ms)
}

fn losses(m: &Engine) -> Vec<OutLoss> {
    let mut all: Vec<OutLoss> = records(m, Carried::Records).into_iter().map(|r| r.loss).collect();
    all.sort_by_key(|loss| loss.loser);
    all
}

/// A wall time above everything the member and the stage's author hold: one second ahead, well within the clock bound and below the
/// stage's deadline.
fn base_above(w: &World, m: &Engine) -> u64 {
    [
        everything(m).iter().map(|entry| entry.stamp.hlc.wall_ms).max().unwrap_or(0),
        w.creation.stamp.hlc.wall_ms,
        crate::physical_now_ms(),
    ]
    .into_iter()
    .max()
    .unwrap()
        + 1_000
}

/// `facts` applied to a fresh member seeded with `initial` (`orders`, its initial document and the stage's creation at fixed stamps
/// below `base_above`, so elapsed wall time across permutations cannot overtake `base`), each in a window of its own in `order`, and
/// then every fact in one window, which is what releases what was held ahead of its position.
fn member_given(initial: &[OplogEntry], facts: &[&OplogEntry]) -> (Engine, tempfile::TempDir) {
    let (m, d) = engine();
    let seeded = m.apply_batch(initial).unwrap();
    assert_eq!(
        (seeded.ddl, seeded.applied, seeded.unknown_collection),
        (2, 1, 0),
        "premise: member seeded with orders, its document and the stage's creation"
    );
    assert!(seeded.clock_refused_at.is_none(), "premise: seed accepted within the clock bound");
    for fact in facts {
        window(&m, std::slice::from_ref(*fact));
    }
    let mut all: Vec<OplogEntry> = facts.iter().map(|fact| (*fact).clone()).collect();
    all.sort_by_key(|fact| fact.stamp);
    window(&m, &all);
    (m, d)
}

/// A binding, then the database's drop, then writes to the stage: the write above the drop is lost to it and is the only one reported;
/// the one between the binding and the drop is the stage's own and is not.
#[test]
fn a_write_above_a_database_drop_to_a_bound_stage_it_ended_is_reported_in_every_order() {
    let w = world();
    let (probe, _d) = crate::gone_arm_guard_tests::unflipped(&w);
    let initial = everything(&probe);
    let base = base_above(&w, &probe);
    let bind = bind_at(&w, base);
    let between = write_by(&w.a, stage_id(), 1, base + 10);
    let drop = database_drop_at(&w, base + 20);
    let above = write_by(&w.a, stage_id(), 2, base + 25);
    let orders = orders_of(&[&bind, &between, &drop, &above]);
    assert_eq!(orders.len(), 24);
    for order in orders {
        let (m, _d) = member_given(&initial, &order);
        let named = || {
            order
                .iter()
                .map(|e| match e.kind {
                    OpKind::BindCollection => "bind",
                    OpKind::DropCollection => "database drop",
                    _ if e.stamp == between.stamp => "write between",
                    _ => "write above",
                })
                .collect::<Vec<_>>()
        };
        assert!(m.resolve(DB, "orders").is_err(), "the name is gone ({:?})", named());
        assert_eq!(
            held(&m),
            vec![said_of(&above)],
            "one record, of the write above ({:?})",
            named()
        );
        assert_eq!(losses(&m), vec![loss_of(&above)], "and what it says ({:?})", named());
        assert_eq!(late_writes(&m), 1, "counted once ({:?})", named());
    }
}

/// A stage a database's drop ended before the binding, whose binding then arrives: the binding is a drop at its own stamp, and only a
/// write above the binding is lost. A write below the drop, and one between the drop and the binding, are not.
#[test]
fn only_a_write_above_the_binding_of_a_stage_a_database_drop_ended_is_reported_in_every_order() {
    let w = world();
    let (probe, _d) = crate::gone_arm_guard_tests::unflipped(&w);
    let initial = everything(&probe);
    let base = base_above(&w, &probe);
    let below = write_by(&w.a, stage_id(), 1, base - 5);
    let drop = database_drop_at(&w, base);
    let between = write_by(&w.a, stage_id(), 2, base + 5);
    let bind = bind_at(&w, base + 10);
    let above = write_by(&w.a, stage_id(), 3, base + 15);
    let orders = orders_of(&[&below, &drop, &between, &bind, &above]);
    assert_eq!(orders.len(), 120);
    for order in orders {
        let (m, _d) = member_given(&initial, &order);
        let named = || {
            order
                .iter()
                .map(|e| match e.kind {
                    OpKind::BindCollection => "bind",
                    OpKind::DropCollection => "database drop",
                    _ if e.stamp == below.stamp => "write below",
                    _ if e.stamp == between.stamp => "write between",
                    _ => "write above",
                })
                .collect::<Vec<_>>()
        };
        assert!(m.resolve(DB, "orders").is_err(), "the name is gone ({:?})", named());
        assert_eq!(
            held(&m),
            vec![said_of(&above)],
            "one record, of the write above ({:?})",
            named()
        );
        assert_eq!(losses(&m), vec![loss_of(&above)], "and what it says ({:?})", named());
        assert_eq!(late_writes(&m), 1, "counted once ({:?})", named());
    }
}

/// A member that had not heard of the swap: it drops the name, makes it again and takes a write into the new life, and then meets the
/// stage and its binding that were below the drop. The life it made is history, and the write it took is lost and reported.
fn a_member_that_made_the_name_again_before_it_heard_of_the_swap()
-> (Engine, tempfile::TempDir, OplogEntry) {
    let w = world();
    let (m, d) = engine();
    let orders = m.create_collection(DB, "orders").unwrap();
    m.insert(&orders, doc! { "_id": 1, "v": "old" }).unwrap();
    let (author, _da) = engine();
    let base = base_above(&w, &m);
    let stamp = |wall_ms: u64| Stamp::new(Hlc::new(wall_ms, 0), author.node_id(), author.epoch());
    let drop = OplogEntry {
        stamp: stamp(base + 10),
        kind: OpKind::DropCollection,
        collection: identity(),
        doc_id: None,
        body: Some(bson::serialize_to_vec(&CollectionRef::new(DB, "orders")).unwrap()),
        meta: None,
    };
    let create = crate::engine::ddl_entry(
        stamp(base + 20),
        OpKind::CreateCollection,
        identity(),
        &CollectionCreate {
            db: DB.into(),
            name: "orders".into(),
            merge_policy: MergePolicy::Document,
            validator: None,
            join_retention_ms: None,
            loss_limits: None,
            stage: None,
            indexes: Vec::new(),
            validator_changed: None,
            append_only: false,
        },
    )
    .unwrap();
    let written = write_by(&author, identity(), 7, base + 25);
    let bind = bind_at(&w, base);
    window(&m, std::slice::from_ref(&drop));
    // the drop left the old life's rows to purge, and a creation waits for them
    m.finish_purges_now().unwrap();
    for fact in [&create, &written] {
        window(&m, std::slice::from_ref(fact));
    }
    assert_eq!(
        m.resolve(DB, "orders").unwrap().physical,
        "orders",
        "premise: the member serves the life it made again"
    );
    assert_eq!(m.get_collection(DB, "orders").unwrap().id, identity());
    assert!(
        records(&m, Carried::Records).is_empty(),
        "premise: nothing is late to a member that knows no swap"
    );
    window(&m, std::slice::from_ref(&w.creation));
    window(&m, std::slice::from_ref(&bind));
    window(&m, &[drop, create, written.clone(), bind]);
    (m, d, written)
}

#[test]
fn a_write_into_a_life_made_before_the_member_heard_of_the_swap_is_reported_when_the_swap_buries_it()
 {
    let (m, _d, written) = a_member_that_made_the_name_again_before_it_heard_of_the_swap();
    assert!(
        m.get_collection(DB, "orders").is_err(),
        "the life the member made is history: the swap that began below the drop buries it"
    );
    assert_eq!(held(&m), vec![said_of(&written)], "the write it took is reported");
    assert_eq!(losses(&m), vec![loss_of(&written)], "and what it says");
    assert_eq!(late_writes(&m), 1);
}

/// The same facts, in every order, on a member that holds the name and the stage's creation: the binding, the plain drop, the
/// creation made after the drop by a member that had not heard of the swap, and a write into that creation.
#[test]
fn a_write_into_an_ordinary_creation_of_a_swapped_name_is_reported_in_every_order() {
    let w = world();
    let (probe, _d) = crate::gone_arm_guard_tests::unflipped(&w);
    let initial = everything(&probe);
    let (author, _da) = engine();
    let base = base_above(&w, &probe);
    let stamp = |wall_ms: u64| Stamp::new(Hlc::new(wall_ms, 0), author.node_id(), author.epoch());
    let bind = bind_at(&w, base);
    let drop = OplogEntry {
        stamp: stamp(base + 10),
        kind: OpKind::DropCollection,
        collection: identity(),
        doc_id: None,
        body: Some(bson::serialize_to_vec(&CollectionRef::new(DB, "orders")).unwrap()),
        meta: None,
    };
    let create = crate::engine::ddl_entry(
        stamp(base + 20),
        OpKind::CreateCollection,
        identity(),
        &CollectionCreate {
            db: DB.into(),
            name: "orders".into(),
            merge_policy: MergePolicy::Document,
            validator: None,
            join_retention_ms: None,
            loss_limits: None,
            stage: None,
            indexes: Vec::new(),
            validator_changed: None,
            append_only: false,
        },
    )
    .unwrap();
    let written = write_by(&author, identity(), 7, base + 25);
    let orders = orders_of(&[&bind, &drop, &create, &written]);
    assert_eq!(orders.len(), 24);
    for order in orders {
        let (m, _d) = member_given(&initial, &order);
        let named = || {
            order
                .iter()
                .map(|e| match e.kind {
                    OpKind::BindCollection => "bind",
                    OpKind::DropCollection => "drop",
                    OpKind::CreateCollection => "creation",
                    _ => "write",
                })
                .collect::<Vec<_>>()
        };
        assert!(m.resolve(DB, "orders").is_err(), "the name is gone ({:?})", named());
        assert_eq!(held(&m), vec![said_of(&written)], "one record ({:?})", named());
        assert_eq!(losses(&m), vec![loss_of(&written)], "and what it says ({:?})", named());
        assert_eq!(late_writes(&m), 1, "counted once ({:?})", named());
    }
}

/// A database's drop buries the bound stage once: the burial is counted by the pass that made it, as a drop, and not again by the sweep.
#[test]
fn a_database_drop_over_a_bound_stage_counts_the_stage_as_a_drop_burial_once() {
    let w = world();
    let (m, _d, bind) = crate::gone_arm_guard_tests::flipped(&w);
    let before = m.out_buried();
    let drop = database_drop_at(&w, bind.stamp.hlc.wall_ms + 10);
    window(&m, std::slice::from_ref(&drop));
    assert!(m.get_collection(DB, "orders.__stg.a1").is_err(), "premise: buried");
    let after = m.out_buried();
    let moved: Vec<(&str, u64)> =
        before.iter().zip(&after).map(|(b, a)| (a.0, a.1 - b.1)).filter(|(_, n)| *n > 0).collect();
    assert_eq!(moved, vec![("drop", 1)], "the stage is counted once, as a drop");
}

/// The creation of `physical` with the identity `id`, stamped at `wall_ms` by `by`.
fn creation_by(by: &Engine, physical: &str, id: CollectionId, wall_ms: u64) -> OplogEntry {
    let stamp = Stamp::new(Hlc::new(wall_ms, 0), by.node_id(), by.epoch());
    crate::engine::ddl_entry(
        stamp,
        OpKind::CreateCollection,
        id,
        &CollectionCreate {
            db: DB.into(),
            name: physical.into(),
            merge_policy: MergePolicy::Document,
            validator: None,
            join_retention_ms: None,
            loss_limits: None,
            stage: None,
            indexes: Vec::new(),
            validator_changed: None,
            append_only: false,
        },
    )
    .unwrap()
}

/// The plain drop of `orders` by `by` at `wall_ms`.
fn plain_drop_by(by: &Engine, wall_ms: u64) -> OplogEntry {
    OplogEntry {
        stamp: Stamp::new(Hlc::new(wall_ms, 0), by.node_id(), by.epoch()),
        kind: OpKind::DropCollection,
        collection: identity(),
        doc_id: None,
        body: Some(bson::serialize_to_vec(&CollectionRef::new(DB, "orders")).unwrap()),
        meta: None,
    }
}

/// The same facts as the ordinary creation row, with the database's drop in place of the plain drop: the binding, the database's drop, the
/// creation made above it by a member that had not heard of the swap, and a write into that creation, in every order.
#[test]
fn a_write_into_an_ordinary_creation_made_above_a_database_drop_is_reported_in_every_order() {
    let w = world();
    let (probe, _d) = crate::gone_arm_guard_tests::unflipped(&w);
    let initial = everything(&probe);
    let (author, _da) = engine();
    let base = base_above(&w, &probe);
    let bind = bind_at(&w, base);
    let dbd = database_drop_at(&w, base + 10);
    let create = creation_by(&author, "orders", identity(), base + 20);
    let written = write_by(&author, identity(), 7, base + 25);
    let orders = orders_of(&[&bind, &dbd, &create, &written]);
    assert_eq!(orders.len(), 24);
    for order in orders {
        let (m, _d) = member_given(&initial, &order);
        let named = || {
            order
                .iter()
                .map(|e| match e.kind {
                    OpKind::BindCollection => "bind",
                    OpKind::DropCollection => "database drop",
                    OpKind::CreateCollection => "creation",
                    _ => "write",
                })
                .collect::<Vec<_>>()
        };
        assert!(m.resolve(DB, "orders").is_err(), "the name is gone ({:?})", named());
        assert_eq!(held(&m), vec![said_of(&written)], "one record ({:?})", named());
        assert_eq!(losses(&m), vec![loss_of(&written)], "and what it says ({:?})", named());
        assert_eq!(late_writes(&m), 1, "counted once ({:?})", named());
    }
}

/// A binding, a plain drop, a recreation made after it, then the database's drop, then a write into the recreation: the database's drop
/// buries the recreation too, so the name is absent and the write is lost and reported, in every order.
#[test]
fn a_write_into_a_recreation_made_before_a_database_drop_is_reported_in_every_order() {
    let w = world();
    let (probe, _d) = crate::gone_arm_guard_tests::unflipped(&w);
    let initial = everything(&probe);
    let (author, _da) = engine();
    let base = base_above(&w, &probe);
    let bind = bind_at(&w, base);
    let drop = plain_drop_by(&author, base + 10);
    let recreated_at = Stamp::new(Hlc::new(base + 20, 0), author.node_id(), author.epoch());
    let physical = kimmy_core::recreation_name("orders", &recreated_at);
    let recreated_id = CollectionId::derive(DB, &physical);
    let recreate = creation_by(&author, &physical, recreated_id, base + 20);
    let dbd = database_drop_at(&w, base + 30);
    let written = write_by(&author, recreated_id, 7, base + 35);
    let orders = orders_of(&[&bind, &drop, &recreate, &dbd, &written]);
    assert_eq!(orders.len(), 120);
    for order in orders {
        let (m, _d) = member_given(&initial, &order);
        let named = || {
            order
                .iter()
                .map(|e| match e.kind {
                    OpKind::BindCollection => "bind",
                    OpKind::DropCollection if e.stamp == drop.stamp => "drop",
                    OpKind::DropCollection => "database drop",
                    OpKind::CreateCollection => "recreation",
                    _ => "write",
                })
                .collect::<Vec<_>>()
        };
        assert!(m.resolve(DB, "orders").is_err(), "the name is gone ({:?})", named());
        assert_eq!(held(&m), vec![said_of(&written)], "one record ({:?})", named());
        assert_eq!(losses(&m), vec![loss_of(&written)], "and what it says ({:?})", named());
        assert_eq!(late_writes(&m), 1, "counted once ({:?})", named());
    }
}
