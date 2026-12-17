//! A swap's late writes found by the member that holds them (ADR-272, decision 8): a write that arrives above the event that superseded
//! its physical here, and the writes held when that event arrives, each reported once by a record this member mints, in the
//! transaction that found it, with the image every minter cuts alike.

use bson::doc;
use kimmy_core::{DocId, OpKind, OplogEntry, OutLoss};
use redb::{ReadableDatabase, ReadableTable};

use crate::Engine;
use crate::gone_arm_guard_tests::{bind_at, flipped, identity, unflipped, window, world, write_to};
use crate::out_loss::{Carried, Record};

const DB: &str = "app";

/// The records `e` holds in `which`, as (document, lost write's stamp wall, body).
fn records(e: &Engine, which: Carried) -> Vec<Record> {
    let txn = e.db().begin_read().unwrap();
    crate::out_loss::carried_rows(&txn, which)
        .unwrap()
        .into_iter()
        .map(|(key, value)| match which {
            Carried::Records => crate::out_loss::judge_row(&key, &value).unwrap(),
            Carried::Pending => crate::out_loss::judge_pending_row(&key, &value).unwrap(),
        })
        .collect()
}

fn of_kind(e: &Engine, kind: OpKind) -> Vec<OplogEntry> {
    let txn = e.db().begin_read().unwrap();
    let table = txn.open_table(crate::tables::OPLOG).unwrap();
    table
        .iter()
        .unwrap()
        .map(|row| {
            let (key, value) = row.unwrap();
            crate::codec::decode_oplog_entry(key.value(), value.value()).unwrap()
        })
        .filter(|entry| entry.kind == kind)
        .collect()
}

fn late_writes(e: &Engine) -> u64 {
    e.out_loss_records().into_iter().find(|(kind, _)| *kind == "late_write").unwrap().1
}

/// A wall time above everything `m` holds: its own writes and the stage's creation.
fn above_all_of(m: &Engine) -> u64 {
    crate::gone_arm_guard_tests::everything(m)
        .iter()
        .map(|entry| entry.stamp.hlc.wall_ms)
        .max()
        .unwrap()
        + 1
}

/// The record `e` holds in effect of the lost write `write`, of document 1 of `app.orders`.
fn the_record_of(write: &OplogEntry, image: Option<bson::Document>, cut: bool) -> OutLoss {
    OutLoss {
        db: DB.into(),
        name: "orders".into(),
        physical: write.collection,
        loser: write.stamp,
        image: image.map(|image| bson::serialize_to_vec(&image).unwrap()),
        cut,
    }
}

/// A write that arrives above the binding that bound its physical out here is history, and late: this member mints its record, in
/// effect at once (the physical is buried here), told once and counted once. The same write again mints nothing.
#[test]
fn a_late_write_that_arrives_after_the_binding_is_reported_once() {
    let w = world();
    let (m, _d, bind) = flipped(&w);
    let late = write_to(&w, identity(), bind.stamp.hlc.wall_ms + 5);
    window(&m, std::slice::from_ref(&late));
    let held = records(&m, Carried::Records);
    assert_eq!(held.len(), 1, "one record");
    assert_eq!(held[0].loss, the_record_of(&late, Some(doc! { "_id": 1_i64, "v": "late" }), false));
    assert_eq!(held[0].entry.stamp.origin(), m.origin(), "minted by this member");
    assert_eq!(held[0].entry.doc_id, Some(DocId::Int64(1)));
    assert_eq!(of_kind(&m, OpKind::OutReplaced).len(), 1, "told once");
    assert_eq!(late_writes(&m), 1, "counted once");
    window(&m, std::slice::from_ref(&late));
    assert_eq!(of_kind(&m, OpKind::OutLossRecord).len(), 1, "the same write mints nothing again");
    assert_eq!(late_writes(&m), 1);
}

/// A write stamped below the binding is not late, whichever route takes it: no record.
#[test]
fn a_write_below_the_binding_is_not_reported() {
    let w = world();
    let (m, _d) = unflipped(&w);
    let early = write_to(&w, identity(), above_all_of(&m));
    window(&m, std::slice::from_ref(&early));
    let bind = bind_at(&w, early.stamp.hlc.wall_ms + 5);
    window(&m, std::slice::from_ref(&bind));
    assert!(
        m.collection_dropped_at(identity()).unwrap().is_some(),
        "premise: the identity is buried"
    );
    assert!(records(&m, Carried::Records).is_empty() && records(&m, Carried::Pending).is_empty());
    assert_eq!(late_writes(&m), 0);
}

/// A write of document `id` to `app.orders` by an origin of its own (not the stage's author, whose binding then reaches a member in
/// any order against it), stamped at `wall_ms`, whose post-image is `body`.
fn write_by_another(wall_ms: u64, id: i64, body: bson::Document) -> OplogEntry {
    OplogEntry {
        stamp: kimmy_core::Stamp::new(
            kimmy_core::Hlc::new(wall_ms, 0),
            kimmy_core::NodeId::from_bytes([5; 16]),
            kimmy_core::Epoch::ZERO,
        ),
        kind: OpKind::Replace,
        collection: identity(),
        doc_id: Some(DocId::Int64(id)),
        body: Some(bson::serialize_to_vec(&body).unwrap()),
        meta: None,
    }
}

/// The writes this member holds when the binding arrives are judged by it: the one stamped above it is late and reported, in the
/// binding's transaction, with the image cut as every minter cuts it; the one below it is not.
#[test]
fn the_writes_held_when_the_binding_arrives_are_judged_by_it() {
    let w = world();
    let (m, _d) = unflipped(&w);
    let at = above_all_of(&m);
    let below = write_by_another(at + 1, 1, doc! { "_id": 1_i64, "v": "below" });
    let big = "x".repeat(kimmy_core::merge_state::MAX_LOSS_CUT);
    let above = write_by_another(at + 10, 2, doc! { "_id": 2_i64, "big": big, "v": 1 });
    window(&m, &[below.clone(), above.clone()]);
    assert!(
        records(&m, Carried::Records).is_empty(),
        "premise: nothing is late before the binding"
    );
    let bind = bind_at(&w, at + 5);
    window(&m, std::slice::from_ref(&bind));
    assert!(
        m.collection_dropped_at(identity()).unwrap().is_some(),
        "premise: the identity is buried"
    );
    let held = records(&m, Carried::Records);
    assert_eq!(held.len(), 1, "the write above the binding alone");
    assert_eq!(held[0].loss, the_record_of(&above, Some(doc! { "_id": 2_i64 }), true));
    assert_eq!(of_kind(&m, OpKind::OutReplaced).len(), 1);
    assert_eq!(late_writes(&m), 1);
}

/// A late write retention has collected from the oplog before the binding arrives is found in the row the physical stores: the
/// newest version of its document, reported as the write it is.
#[test]
fn a_late_write_retention_collected_is_found_in_the_stored_row() {
    let w = world();
    let (m, _d) = unflipped(&w);
    let at = above_all_of(&m);
    let above = write_by_another(at + 10, 2, doc! { "_id": 2_i64, "v": "kept in the row" });
    window(&m, std::slice::from_ref(&above));
    m.collect_oplog_entry_for_test(&above.stamp);
    m.set_oplog_collected_through_for_test(&above.stamp);
    assert!(
        of_kind(&m, OpKind::Replace).iter().all(|entry| entry.stamp != above.stamp),
        "premise: collected"
    );
    window(&m, std::slice::from_ref(&bind_at(&w, at + 5)));
    let held = records(&m, Carried::Records);
    assert_eq!(held.len(), 1);
    assert_eq!(
        held[0].loss,
        the_record_of(&above, Some(doc! { "_id": 2_i64, "v": "kept in the row" }), false)
    );
}

/// A write applied to a physical a register event superseded here, which is still alive here (the new physical is not), is late:
/// its record waits for the physical's burial, untold.
#[test]
fn a_late_write_applied_to_a_superseded_physical_still_alive_here_waits() {
    let (m, _d) = crate::gone_arm_guard_tests::engine();
    let orders = m.create_collection(DB, "orders").unwrap();
    m.insert(&orders, doc! { "_id": 1_i64, "v": "old" }).unwrap();
    let superseded = kimmy_core::Stamp::new(
        kimmy_core::Hlc::new(crate::physical_now_ms(), 0),
        kimmy_core::NodeId::from_bytes([6; 16]),
        kimmy_core::Epoch::ZERO,
    );
    crate::out_loss::note_late_from_for_test(&m, identity(), &superseded, DB, "orders");
    let late = write_by_another(superseded.hlc.wall_ms + 5, 3, doc! { "_id": 3_i64 });
    let outcome = window(&m, std::slice::from_ref(&late));
    assert_eq!(outcome.applied, 1, "premise: applied to the physical, alive here");
    let waiting = records(&m, Carried::Pending);
    assert_eq!(waiting.len(), 1, "it waits for the burial");
    assert_eq!(waiting[0].loss, the_record_of(&late, Some(doc! { "_id": 3_i64 }), false));
    assert!(of_kind(&m, OpKind::OutReplaced).is_empty(), "untold");
}

/// A backup does not carry where a physical's late writes start: the open of the restored store judges every swapped name again, so
/// a late write that arrives after the restore is reported there, once.
#[test]
fn a_late_write_that_reaches_a_restored_member_is_reported_once() {
    let w = world();
    let (m, d, bind) = flipped(&w);
    let mut bytes = Vec::new();
    m.backup_to(&mut bytes, crate::WalkScope::Request).unwrap();
    let path = d.path().join("restored.redb");
    crate::backup::restore(&path, &mut &bytes[..]).unwrap();
    let r = Engine::open(&path).unwrap();
    let late = write_to(&w, identity(), bind.stamp.hlc.wall_ms + 5);
    window(&r, std::slice::from_ref(&late));
    let held = records(&r, Carried::Records);
    assert_eq!(held.len(), 1, "one record");
    assert_eq!(held[0].loss, the_record_of(&late, Some(doc! { "_id": 1_i64, "v": "late" }), false));
    assert_eq!(of_kind(&r, OpKind::OutReplaced).len(), 1, "told once");
}

/// A late delete is reported with no image: the write it is has none.
#[test]
fn a_late_delete_is_reported_with_no_image() {
    let w = world();
    let (m, _d, bind) = flipped(&w);
    let mut delete = write_to(&w, identity(), bind.stamp.hlc.wall_ms + 5);
    delete.kind = OpKind::Delete;
    delete.body = None;
    window(&m, std::slice::from_ref(&delete));
    let held = records(&m, Carried::Records);
    assert_eq!(held.len(), 1, "one record");
    assert_eq!(held[0].loss, the_record_of(&delete, None, false));
}

/// An event that lowers the stamp a physical's writes are late from judges the writes held between the two: a write below the
/// binding that arrived first is not late, and is once a binding below it arrives, from another stage's author.
#[test]
fn a_binding_below_the_one_held_makes_the_writes_between_them_late() {
    let w = world();
    let (m, _d) = unflipped(&w);
    let (b, _db) = crate::gone_arm_guard_tests::engine();
    let other = "orders.__stg.b1";
    let deadline = kimmy_core::Hlc::new(crate::physical_now_ms() + 60_000, 0);
    b.create_stage(DB, other, kimmy_core::MergePolicy::Document, deadline).unwrap();
    let creation = crate::gone_arm_guard_tests::everything(&b)
        .into_iter()
        .find(|e| {
            e.kind == OpKind::CreateCollection
                && e.collection == kimmy_core::CollectionId::derive(DB, other)
        })
        .unwrap();
    window(&m, std::slice::from_ref(&creation));
    let at = above_all_of(&m);
    let mut later = bind_at(&w, at + 200);
    later.stamp = kimmy_core::Stamp::new(kimmy_core::Hlc::new(at + 200, 0), b.node_id(), b.epoch());
    later.body = Some(
        bson::serialize_to_vec(&kimmy_core::CollectionBind {
            db: DB.into(),
            name: "orders".into(),
            physical: other.into(),
        })
        .unwrap(),
    );
    window(&m, std::slice::from_ref(&later));
    assert_eq!(
        m.resolve(DB, "orders").unwrap().physical,
        other,
        "premise: the later binding is in effect"
    );
    let between = write_by_another(at + 150, 4, doc! { "_id": 4_i64 });
    window(&m, std::slice::from_ref(&between));
    assert!(records(&m, Carried::Records).is_empty(), "premise: below the binding held, not late");
    window(&m, std::slice::from_ref(&bind_at(&w, at + 100)));
    let held = records(&m, Carried::Records);
    assert_eq!(held.len(), 1, "the write between the two bindings is late now");
    assert_eq!(held[0].loss, the_record_of(&between, Some(doc! { "_id": 4_i64 }), false));
}
