//! What a late write to a `field` physical reports (ADR-272, decision 8): not the document but each cell the write made, a register, an
//! insert, a delete, or a loss that a join had already recorded, read from the state the write carries (a write's arrival, an event's
//! scan of the oplog) or from the state a row stores (the walk, a page's version).
//!
//! The worlds are built by hand as the gone-arm guards build theirs: a stage made by one author, its binding, and a writer of the
//! name `orders` whose writes are stamped below or above the binding. The binding is stamped from the writes themselves, so what is
//! early and what is late does not depend on the clock the test runs by.

use bson::doc;
use kimmy_core::merge_state::{LossAt, LossValue, Path, Value};
use kimmy_core::{DocId, MergePolicy, OplogEntry, Stamp};

use crate::gone_arm_guard_tests::{World, bind_at, everything, identity, window, world_of};
use crate::out_loss::Carried;
use crate::out_loss_record_tests::{DB, NAME, engine, late_writes, rows, told};
use crate::out_retained_tests::{apply, page_of};
use crate::snapshot::SnapshotDoc;
use crate::{CollectionMeta, Engine};

fn field(name: &str) -> LossAt {
    LossAt::Field(Path::flat(name).unwrap())
}

fn pause() {
    std::thread::sleep(std::time::Duration::from_millis(6));
}

/// A writer of `orders`, a `field` collection of three documents, and what it made: its creation and the writes below the binding.
struct Writer {
    e: Engine,
    orders: CollectionMeta,
    early: Vec<OplogEntry>,
    _dir: tempfile::TempDir,
}

fn writer() -> Writer {
    let (e, dir) = engine();
    let orders = e.create_collection_with_policy(DB, NAME, MergePolicy::Field, None).unwrap();
    e.insert(&orders, doc! { "_id": 1_i64, "v": "early", "w": 1_i64 }).unwrap();
    e.insert(&orders, doc! { "_id": 3_i64, "v": "kept" }).unwrap();
    let early = everything(&e);
    Writer { e, orders, early, _dir: dir }
}

impl Writer {
    /// The entries this writer made since `known`.
    fn made_since(&self, known: &[OplogEntry]) -> Vec<OplogEntry> {
        everything(&self.e).into_iter().filter(|entry| !known.contains(entry)).collect()
    }
}

/// A member of the name `orders` that holds the writer's creation and early writes and the stage, and has not heard of the binding.
fn member(w: &World, writer: &Writer) -> (Engine, tempfile::TempDir) {
    let (m, dir) = engine();
    m.apply_batch(&writer.early).unwrap();
    m.apply_batch(std::slice::from_ref(&w.creation)).unwrap();
    (m, dir)
}

/// The binding of the stage, stamped one millisecond below the first of `lates`.
fn bind_below(w: &World, lates: &[OplogEntry]) -> OplogEntry {
    let bind = bind_at(w, lates.iter().map(|e| e.stamp.hlc.wall_ms).min().unwrap() - 1);
    assert!(lates.iter().all(|e| e.stamp > bind.stamp), "premise: above the binding");
    bind
}

/// The (cell, lost write) of each record `e` holds in effect, ascending.
fn cells(e: &Engine) -> Vec<(LossAt, Stamp)> {
    let mut held: Vec<(LossAt, Stamp)> = rows(e, Carried::Records)
        .into_iter()
        .map(|r| (r.loss.cell.as_ref().expect("a cell record").parts().unwrap().0, r.loss.loser))
        .collect();
    held.sort();
    held
}

fn caps(e: &Engine) -> Vec<u16> {
    rows(e, Carried::Records).into_iter().map(|r| r.loss.cell.unwrap().cap).collect()
}

/// A register rewritten above the binding is one lost cell, and the write made nothing else: an early write that arrives after the
/// binding is history below it and reports nothing. The record has the document's `K` as its window and the cell's own value.
#[test]
fn a_late_write_of_registers_reports_each_register_it_wrote_and_an_early_one_reports_none() {
    let w = world_of(MergePolicy::Field);
    let wr = writer();
    wr.e.replace(&wr.orders, &DocId::Int64(1), doc! { "_id": 1_i64, "v": "held" }, false).unwrap();
    let held = wr.made_since(&wr.early);
    pause();
    let known = everything(&wr.e);
    wr.e.replace(
        &wr.orders,
        &DocId::Int64(1),
        doc! { "_id": 1_i64, "v": "late", "w": 2_i64 },
        false,
    )
    .unwrap();
    let late = wr.made_since(&known);
    let bind = bind_below(&w, &late);
    let (m, _d) = member(&w, &wr);
    window(&m, std::slice::from_ref(&bind));

    window(&m, &held);
    assert!(cells(&m).is_empty(), "a write below the binding that arrives after it is not late");
    assert_eq!((late_writes(&m), told(&m).len()), (0, 0));

    window(&m, &late);
    let stamp = late[0].stamp;
    assert_eq!(cells(&m), vec![(field("v"), stamp), (field("w"), stamp)], "one cell each");
    assert_eq!(caps(&m), vec![4, 4], "the window is the document's K");
    assert_eq!((late_writes(&m), told(&m).len()), (2, 2), "counted and told once each");
    let value = |at: &str| {
        rows(&m, Carried::Records)
            .into_iter()
            .filter_map(|r| r.loss.cell.map(|c| c.parts().unwrap()))
            .find(|(a, _)| *a == field(at))
            .unwrap()
            .1
    };
    assert_eq!(value("v"), Some(LossValue::Value(Value::String("late".into()))));
    assert_eq!(value("w"), Some(LossValue::Value(Value::Int64(2))));
    assert!(m.out_loss_dropped().iter().all(|(_, n)| *n == 0), "nothing was refused or evicted");
}

/// An insert above the binding is a lost cell of the whole document, its field order kept as the cut keeps it; a delete is one that
/// keeps no value.
#[test]
fn a_late_insert_reports_the_document_with_its_fields_and_a_late_delete_reports_the_document() {
    let w = world_of(MergePolicy::Field);
    let wr = writer();
    pause();
    let known = everything(&wr.e);
    wr.e.insert(&wr.orders, doc! { "_id": 2_i64, "v": "new", "w": 1_i64 }).unwrap();
    let inserted = wr.made_since(&known);
    let known = everything(&wr.e);
    wr.e.delete(&wr.orders, &DocId::Int64(3)).unwrap();
    let deleted = wr.made_since(&known);
    let all: Vec<OplogEntry> = inserted.iter().chain(&deleted).cloned().collect();
    let bind = bind_below(&w, &all);
    let (m, _d) = member(&w, &wr);
    window(&m, std::slice::from_ref(&bind));

    window(&m, &deleted);
    assert_eq!(cells(&m), vec![(LossAt::Document, deleted[0].stamp)], "a delete is one cell");
    let (_, value) = rows(&m, Carried::Records)[0].loss.cell.as_ref().unwrap().parts().unwrap();
    assert_eq!(value, None, "and it keeps no value");

    window(&m, &inserted);
    let held = cells(&m);
    assert!(held.contains(&(LossAt::Document, inserted[0].stamp)), "an insert is a cell: {held:?}");
    assert!(
        rows(&m, Carried::Records).iter().any(|r| {
            let (at, value) = r.loss.cell.as_ref().unwrap().parts().unwrap();
            at == LossAt::Document
                && r.loss.loser == inserted[0].stamp
                && matches!(value, Some(LossValue::Fields(_) | LossValue::CutFields(_)))
        }),
        "the insert keeps its field order"
    );
}

/// A write that reached this member before the binding does is found when the binding arrives, by the scan of the oplog above it:
/// the same cells, once, and none for a write below the binding.
#[test]
fn a_late_write_held_before_the_binding_arrives_is_found_by_the_scan_of_the_oplog() {
    let w = world_of(MergePolicy::Field);
    let wr = writer();
    wr.e.replace(&wr.orders, &DocId::Int64(1), doc! { "_id": 1_i64, "v": "held" }, false).unwrap();
    let held = wr.made_since(&wr.early);
    pause();
    let known = everything(&wr.e);
    wr.e.replace(
        &wr.orders,
        &DocId::Int64(1),
        doc! { "_id": 1_i64, "v": "late", "w": 2_i64 },
        false,
    )
    .unwrap();
    let late = wr.made_since(&known);
    let bind = bind_below(&w, &late);
    let (m, _d) = member(&w, &wr);
    window(&m, &held);
    window(&m, &late);
    assert!(cells(&m).is_empty(), "premise: nothing is late before the binding");

    window(&m, std::slice::from_ref(&bind));
    let stamp = late[0].stamp;
    assert_eq!(cells(&m), vec![(field("v"), stamp), (field("w"), stamp)]);
    assert_eq!((late_writes(&m), told(&m).len()), (2, 2));
}

/// A write whose entry retention has collected is found in the row the physical stores, by the walk the binding owes: the cells the
/// stored state made above the binding, once the walk has run.
#[test]
fn a_late_write_collected_from_the_oplog_is_found_in_the_stored_row_by_the_walk() {
    let w = world_of(MergePolicy::Field);
    let wr = writer();
    wr.e.replace(&wr.orders, &DocId::Int64(1), doc! { "_id": 1_i64, "v": "held" }, false).unwrap();
    let held = wr.made_since(&wr.early);
    pause();
    let known = everything(&wr.e);
    wr.e.replace(
        &wr.orders,
        &DocId::Int64(1),
        doc! { "_id": 1_i64, "v": "late", "w": 2_i64 },
        false,
    )
    .unwrap();
    let late = wr.made_since(&known);
    let bind = bind_below(&w, &late);
    let (m, _d) = member(&w, &wr);
    window(&m, &held);
    window(&m, &late);
    for entry in held.iter().chain(&late) {
        m.collect_oplog_entry_for_test(&entry.stamp);
    }
    m.set_oplog_collected_through_for_test(&late.last().unwrap().stamp);

    window(&m, std::slice::from_ref(&bind));
    assert!(cells(&m).is_empty(), "the event's scan finds nothing: the entries are collected");
    assert!(m.scan_owed(identity()).unwrap(), "premise: the binding owes the walk");
    while !m.scan_chunk(identity(), 200).unwrap() {}
    let stamp = late[0].stamp;
    assert_eq!(cells(&m), vec![(field("v"), stamp), (field("w"), stamp)], "what the row stores");
    assert_eq!((late_writes(&m), told(&m).len()), (2, 2));
}

/// Two writers' late writes of one register join into a stored state that holds the loser as a record: the walk reports the winner's
/// cell and the cell the join had already lost, each as the write it was.
#[test]
fn the_walk_reports_a_loss_a_join_recorded_in_the_stored_state_above_the_binding() {
    let w = world_of(MergePolicy::Field);
    let wr = writer();
    let other = {
        let (p, dir) = engine();
        p.apply_batch(&wr.early).unwrap();
        let orders = p.get_collection(DB, NAME).unwrap();
        Writer { e: p, orders, early: wr.early.clone(), _dir: dir }
    };
    pause();
    wr.e.replace(
        &wr.orders,
        &DocId::Int64(1),
        doc! { "_id": 1_i64, "v": "by-o", "w": 1_i64 },
        false,
    )
    .unwrap();
    other
        .e
        .replace(
            &other.orders,
            &DocId::Int64(1),
            doc! { "_id": 1_i64, "v": "by-p", "w": 1_i64 },
            false,
        )
        .unwrap();
    let by_o = wr.made_since(&wr.early);
    let by_p = other.made_since(&wr.early);
    let lates: Vec<OplogEntry> = by_o.iter().chain(&by_p).cloned().collect();
    let bind = bind_below(&w, &lates);
    let (m, _d) = member(&w, &wr);
    window(&m, &by_o);
    window(&m, &by_p);
    for entry in &lates {
        m.collect_oplog_entry_for_test(&entry.stamp);
    }
    m.set_oplog_collected_through_for_test(&lates.iter().map(|e| e.stamp).max().unwrap());

    window(&m, std::slice::from_ref(&bind));
    while !m.scan_chunk(identity(), 200).unwrap() {}
    let mut stamps = vec![by_o[0].stamp, by_p[0].stamp];
    stamps.sort();
    let held = cells(&m);
    assert_eq!(
        held.iter().map(|(at, _)| at.clone()).collect::<Vec<_>>(),
        vec![field("v"), field("v")],
        "two cells of one register: {held:?}"
    );
    assert_eq!(held.iter().map(|(_, s)| *s).collect::<Vec<_>>(), stamps, "one for each write");
    assert_eq!((late_writes(&m), told(&m).len()), (2, 2));
}

/// A version of a buried physical's document that a snapshot page brings is judged cell by cell from the state it carries, as the
/// stored row is: the cells above the binding, once.
#[test]
fn a_page_version_of_a_field_document_reports_the_cells_above_the_binding() {
    let w = world_of(MergePolicy::Field);
    let wr = writer();
    pause();
    let known = everything(&wr.e);
    wr.e.replace(
        &wr.orders,
        &DocId::Int64(1),
        doc! { "_id": 1_i64, "v": "late", "w": 2_i64 },
        false,
    )
    .unwrap();
    let late = wr.made_since(&known);
    let bind = bind_below(&w, &late);
    let (m, _d) = member(&w, &wr);
    window(&m, std::slice::from_ref(&bind));
    let (sender, _ds) = engine();
    let version = SnapshotDoc {
        collection: identity(),
        id: DocId::Int64(1),
        stamp: late[0].stamp,
        body: late[0].body.clone(),
        meta: late[0].meta.clone(),
    };
    assert!(version.meta.is_some(), "premise: a field write carries its state");
    apply(&m, &sender, &page_of(&sender, vec![version], Vec::new()));
    let stamp = late[0].stamp;
    assert_eq!(cells(&m), vec![(field("v"), stamp), (field("w"), stamp)]);
    assert_eq!((late_writes(&m), told(&m).len()), (2, 2));
}

/// An upsert spec: nothing matches, the engine inserts `seed`, created as `fx`.
struct Upserting {
    seed: bson::Document,
    fx: fn() -> kimmy_core::effects::UpsertEffects,
}

impl crate::ModifySpec for Upserting {
    fn matches(&self, _: &bson::Document) -> kimmy_core::Result<bool> {
        Ok(false)
    }
    fn compare(&self, _: &bson::Document, _: &bson::Document) -> std::cmp::Ordering {
        std::cmp::Ordering::Equal
    }
    fn apply(&self, _: &bson::Document) -> Result<Option<bson::Document>, String> {
        Ok(None)
    }
    fn upsert(&self) -> Option<Result<bson::Document, String>> {
        Some(Ok(self.seed.clone()))
    }
    fn upsert_effects(
        &self,
        _: &bson::Document,
    ) -> Option<Result<kimmy_core::effects::UpsertEffects, String>> {
        Some(Ok((self.fx)()))
    }
}

/// An upsert that creates a document and increments in the same write takes two stamps in one entry, the creation's and the
/// increments', and the entry carries the later. A late one is reported whole, by its arrival and by the scan of the oplog: the insert
/// and the values it set, which have the earlier stamp, as well as the counter.
#[test]
fn a_late_upsert_that_creates_and_increments_reports_the_insert_and_its_values_as_well_as_the_counter()
 {
    let w = world_of(MergePolicy::Field);
    let wr = writer();
    pause();
    let known = everything(&wr.e);
    let spec = Upserting {
        seed: doc! { "_id": 9_i64, "a": "set", "n": 3 },
        fx: || kimmy_core::effects::UpsertEffects {
            set: vec![(Path::flat("a").unwrap(), Value::String("set".into()))],
            inc: vec![(Path::flat("n").unwrap(), Value::Int32(3))],
            ..Default::default()
        },
    };
    wr.e.find_and_modify(&wr.orders, &crate::Candidates::Scan, &spec).unwrap();
    let late = wr.made_since(&known);
    assert_eq!(late.len(), 1, "premise: one entry");
    let bind = bind_below(&w, &late);

    // by its arrival
    let (m, _d) = member(&w, &wr);
    window(&m, std::slice::from_ref(&bind));
    window(&m, &late);
    let by_arrival = cells(&m);
    // by the scan of the oplog, when the binding arrives after the write
    let (n, _dn) = member(&w, &wr);
    window(&n, &late);
    window(&n, std::slice::from_ref(&bind));
    let by_scan = cells(&n);

    for (route, held) in [("arrival", by_arrival), ("scan", by_scan)] {
        let places: Vec<&LossAt> = held.iter().map(|(at, _)| at).collect();
        assert!(
            places.contains(&&LossAt::Document),
            "CLAIM ({route}): the insert is reported: {held:?}"
        );
        assert!(
            places.contains(&&field("a")),
            "CLAIM ({route}): the value it set is reported: {held:?}"
        );
        assert!(places.contains(&&field("n")), "CLAIM ({route}): and the counter: {held:?}");
    }
}

/// A spec that matches every document and answers `to(doc)`.
struct Changing<F: Fn(&bson::Document) -> Option<bson::Document>>(F);

impl<F: Fn(&bson::Document) -> Option<bson::Document>> crate::ModifySpec for Changing<F> {
    fn matches(&self, _: &bson::Document) -> kimmy_core::Result<bool> {
        Ok(true)
    }
    fn compare(&self, _: &bson::Document, _: &bson::Document) -> std::cmp::Ordering {
        std::cmp::Ordering::Equal
    }
    fn apply(&self, doc: &bson::Document) -> Result<Option<bson::Document>, String> {
        Ok((self.0)(doc))
    }
    fn upsert(&self) -> Option<Result<bson::Document, String>> {
        None
    }
}

/// A write that only sets a field to an empty document makes one cell, an explicit marker of a sub-document, which names no value of its
/// own. It is a lost cell all the same: the write is reported, with the empty document as its value. A marker that only holds up the
/// cells under it (`{ m: { a: 1 } }` writes `m` and `m.a`) is no cell of its own, as it was not.
#[test]
fn a_late_write_that_only_sets_an_empty_document_is_reported_and_one_that_sets_cells_under_it_is_not_reported_twice()
 {
    let w = world_of(MergePolicy::Field);
    let wr = writer();
    pause();
    let known = everything(&wr.e);
    let empty = Changing(|d: &bson::Document| {
        let mut d = d.clone();
        d.insert("m", bson::Document::new());
        Some(d)
    });
    wr.e.modify_where(&wr.orders, &crate::Candidates::Scan, &empty, Some(1)).unwrap();
    let only_empty = wr.made_since(&known);
    pause();
    let known = everything(&wr.e);
    let under = Changing(|d: &bson::Document| {
        let mut d = d.clone();
        d.insert("n", doc! { "a": 1_i64 });
        Some(d)
    });
    wr.e.modify_where(&wr.orders, &crate::Candidates::Scan, &under, Some(1)).unwrap();
    let with_cells = wr.made_since(&known);
    assert!(!only_empty.is_empty() && !with_cells.is_empty(), "premise: both wrote");
    let all: Vec<OplogEntry> = only_empty.iter().chain(&with_cells).cloned().collect();
    let bind = bind_below(&w, &all);
    let (m, _d) = member(&w, &wr);
    window(&m, std::slice::from_ref(&bind));
    window(&m, &only_empty);
    window(&m, &with_cells);
    let held = cells(&m);
    let stamp_of = |entries: &[OplogEntry]| entries[0].stamp;
    assert!(
        held.iter().any(|(at, s)| *at == field("m") && *s == stamp_of(&only_empty)),
        "CLAIM: the write that only set an empty document is reported: {held:?}"
    );
    let under_it: Vec<&LossAt> =
        held.iter().filter(|(_, s)| *s == stamp_of(&with_cells)).map(|(at, _)| at).collect();
    assert_eq!(
        under_it,
        vec![&LossAt::Field(Path::new(["n", "a"]).unwrap())],
        "CLAIM: the marker above a cell that was set is not a cell of its own"
    );
}

/// A late insert of a document with five fields is told as its insert and the first of its fields by name, not as the last four fields
/// with no insert, and `_id` is no cell of it.
#[test]
fn a_late_insert_of_five_fields_is_told_as_the_insert_and_the_first_fields_by_name() {
    let w = world_of(MergePolicy::Field);
    let wr = writer();
    pause();
    let known = everything(&wr.e);
    wr.e.insert(
        &wr.orders,
        doc! { "_id": 2_i64, "Z": 0_i64, "a": 1_i64, "b": 2_i64, "c": 3_i64, "d": 4_i64 },
    )
    .unwrap();
    let late = wr.made_since(&known);
    let bind = bind_below(&w, &late);
    let (m, _d) = member(&w, &wr);
    window(&m, std::slice::from_ref(&bind));
    window(&m, &late);
    let stamp = late[0].stamp;
    let mut want = vec![
        (LossAt::Document, stamp),
        (field("Z"), stamp),
        (field("a"), stamp),
        (field("b"), stamp),
    ];
    want.sort();
    assert_eq!(
        cells(&m),
        want,
        "the insert, then the fields by name: no `_id`, and a capital does not rank below the insert"
    );
    let dropped = m.out_loss_dropped().into_iter().find(|(r, _)| *r == "outranked").unwrap().1;
    assert_eq!(dropped, 2, "`c` and `d`");
}

/// Two late writes of one document, one of them touching more fields than the window holds, are each told by a cell: the larger write
/// does not hide the older one. A member that takes them in the other order holds the same cells.
#[test]
fn a_large_late_write_does_not_hide_an_older_one_and_the_order_the_writes_arrive_in_changes_nothing()
 {
    let w = world_of(MergePolicy::Field);
    let wr = writer();
    pause();
    let known = everything(&wr.e);
    wr.e.replace(
        &wr.orders,
        &DocId::Int64(1),
        doc! { "_id": 1_i64, "v": "older", "w": 1_i64 },
        false,
    )
    .unwrap();
    let older = wr.made_since(&known);
    pause();
    let known = everything(&wr.e);
    wr.e.replace(
        &wr.orders,
        &DocId::Int64(1),
        doc! { "_id": 1_i64, "v": "newer", "w": 2_i64, "x": 1_i64, "y": 1_i64, "z": 1_i64 },
        false,
    )
    .unwrap();
    let newer = wr.made_since(&known);
    let all: Vec<OplogEntry> = older.iter().chain(&newer).cloned().collect();
    let bind = bind_below(&w, &all);
    let held = |first: &[OplogEntry], second: &[OplogEntry]| {
        let (m, d) = member(&w, &wr);
        window(&m, std::slice::from_ref(&bind));
        window(&m, first);
        window(&m, second);
        (cells(&m), d)
    };
    let (one, _a) = held(&older, &newer);
    let (other, _b) = held(&newer, &older);
    assert_eq!(one, other, "the same cells in either order");
    assert_eq!(one.len(), 4);
    for (name, entries) in [("older", &older), ("newer", &newer)] {
        assert!(
            one.iter().any(|(_, s)| *s == entries[0].stamp),
            "the {name} write has a cell: {one:?}"
        );
    }
}

/// A page's version holds the whole state of a document, the cells of every late write that made it: two writes stamped above the
/// binding, of which the member never receives either entry, are both reported from the one version.
#[test]
fn a_page_version_that_holds_the_cells_of_two_late_writes_reports_both() {
    let w = world_of(MergePolicy::Field);
    let wr = writer();
    pause();
    let known = everything(&wr.e);
    wr.e.replace(
        &wr.orders,
        &DocId::Int64(1),
        doc! { "_id": 1_i64, "v": "late1", "w": 1_i64 },
        false,
    )
    .unwrap();
    let first = wr.made_since(&known);
    pause();
    let known = everything(&wr.e);
    wr.e.replace(
        &wr.orders,
        &DocId::Int64(1),
        doc! { "_id": 1_i64, "v": "late1", "w": 6_i64 },
        false,
    )
    .unwrap();
    let second = wr.made_since(&known);
    let bind = bind_below(&w, &first);
    let (m, _d) = member(&w, &wr);
    window(&m, std::slice::from_ref(&bind));
    let (sender, _ds) = engine();
    let version = SnapshotDoc {
        collection: identity(),
        id: DocId::Int64(1),
        stamp: second[0].stamp,
        body: second[0].body.clone(),
        meta: second[0].meta.clone(),
    };
    apply(&m, &sender, &page_of(&sender, vec![version], Vec::new()));
    let want: Vec<(LossAt, Stamp)> = vec![(field("w"), second[0].stamp)];
    let held = cells(&m);
    assert!(held.contains(&want[0]), "the second write's cell: {held:?}");
    assert!(
        held.iter().any(|(at, s)| *at == field("v") && *s == first[0].stamp),
        "CLAIM: the first write's cell, whose entry this member never received: {held:?}"
    );
}

/// The same at a lower event: a version a page brought is kept as history below the binding held, and the lower binding judges the whole
/// state it holds, the cells of both writes, and not only those of the write the version is stamped by.
#[test]
fn a_lower_event_judges_the_whole_state_of_a_kept_version_that_holds_two_late_writes() {
    let w = world_of(MergePolicy::Field);
    let wr = writer();
    pause();
    let known = everything(&wr.e);
    wr.e.replace(
        &wr.orders,
        &DocId::Int64(1),
        doc! { "_id": 1_i64, "v": "late1", "w": 1_i64 },
        false,
    )
    .unwrap();
    let first = wr.made_since(&known);
    pause();
    let known = everything(&wr.e);
    wr.e.replace(
        &wr.orders,
        &DocId::Int64(1),
        doc! { "_id": 1_i64, "v": "late1", "w": 6_i64 },
        false,
    )
    .unwrap();
    let second = wr.made_since(&known);
    let (m, _d) = member(&w, &wr);
    // a binding above both writes buries the name here: the version is history, and kept
    let (b, _db) = engine();
    let other = "orders.__stg.b1";
    let deadline = kimmy_core::Hlc::new(crate::physical_now_ms() + 60_000, 0);
    b.create_stage(DB, other, MergePolicy::Field, deadline).unwrap();
    let creation = everything(&b)
        .into_iter()
        .find(|e| {
            e.kind == kimmy_core::OpKind::CreateCollection
                && e.collection == kimmy_core::CollectionId::derive(DB, other)
        })
        .unwrap();
    window(&m, std::slice::from_ref(&creation));
    let above = second[0].stamp.hlc.wall_ms + 1_000;
    let mut higher = bind_at(&w, above);
    higher.stamp = Stamp::new(kimmy_core::Hlc::new(above, 0), b.node_id(), b.epoch());
    higher.body = Some(
        bson::serialize_to_vec(&kimmy_core::CollectionBind {
            db: DB.into(),
            name: NAME.into(),
            physical: other.into(),
        })
        .unwrap(),
    );
    window(&m, std::slice::from_ref(&higher));
    let version = SnapshotDoc {
        collection: identity(),
        id: DocId::Int64(1),
        stamp: second[0].stamp,
        body: second[0].body.clone(),
        meta: second[0].meta.clone(),
    };
    let (sender, _ds) = engine();
    apply(&m, &sender, &page_of(&sender, vec![version], Vec::new()));
    assert!(cells(&m).is_empty(), "premise: below the binding held, not late");
    window(&m, std::slice::from_ref(&bind_below(&w, &first)));
    let held = cells(&m);
    assert!(
        held.iter().any(|(at, s)| *at == field("w") && *s == second[0].stamp)
            && held.iter().any(|(at, s)| *at == field("v") && *s == first[0].stamp),
        "CLAIM: the cells of both writes: {held:?}"
    );
}

/// The window is strict on the arrival route: six late writes of one register, each an entry that arrives after the binding, leave a
/// member holding the four greatest cells whatever order they arrive in, and a lesser cell that four greater ones are held for is made
/// into no record and told by no observation.
#[test]
fn six_late_writes_of_one_register_arriving_one_by_one_leave_the_four_greatest() {
    let w = world_of(MergePolicy::Field);
    let wr = writer();
    pause();
    let mut lates: Vec<Vec<OplogEntry>> = Vec::new();
    for i in 1..=6_i64 {
        let known = everything(&wr.e);
        wr.e.replace(
            &wr.orders,
            &DocId::Int64(1),
            doc! { "_id": 1_i64, "v": format!("late{i}"), "w": 1_i64 },
            false,
        )
        .unwrap();
        lates.push(wr.made_since(&known));
        pause();
    }
    let all: Vec<OplogEntry> = lates.iter().flatten().cloned().collect();
    let bind = bind_below(&w, &all);
    let want: Vec<(LossAt, Stamp)> = lates[2..].iter().map(|l| (field("v"), l[0].stamp)).collect();

    let (up, _du) = member(&w, &wr);
    window(&up, std::slice::from_ref(&bind));
    for late in &lates {
        window(&up, late);
    }
    assert_eq!(cells(&up), want, "oldest first: the first two are evicted");
    assert_eq!((late_writes(&up), told(&up).len()), (6, 6), "every cell that entered was told");

    let (down, _dd) = member(&w, &wr);
    window(&down, std::slice::from_ref(&bind));
    for late in lates.iter().rev() {
        window(&down, late);
    }
    assert_eq!(cells(&down), want, "newest first: the last two are refused");
    assert_eq!(
        (late_writes(&down), told(&down).len()),
        (4, 4),
        "a refused cell is told by no observation"
    );
}

/// A write's state carries the cells of the earlier writes it did not overwrite, so a member judges a cell it holds again. Five writes
/// of one field each, `K` = 4: the fifth finds the first's cell again, held, and the window puts it out as the fifth's enters. CLAIM: it
/// is evicted, once, and not counted as refused as well.
#[test]
fn a_held_cell_that_a_later_writes_state_carries_and_the_window_puts_out_is_counted_once() {
    let w = world_of(MergePolicy::Field);
    let wr = writer();
    pause();
    let mut writes: Vec<Vec<OplogEntry>> = Vec::new();
    for name in ["p", "q", "r", "s", "t"] {
        let known = everything(&wr.e);
        let sets = Changing(|d: &bson::Document| {
            let mut d = d.clone();
            d.insert(name, 1_i64);
            Some(d)
        });
        wr.e.modify_where(&wr.orders, &crate::Candidates::Scan, &sets, Some(1)).unwrap();
        writes.push(wr.made_since(&known));
        pause();
    }
    let all: Vec<OplogEntry> = writes.iter().flatten().cloned().collect();
    let bind = bind_below(&w, &all);
    let (m, _d) = member(&w, &wr);
    window(&m, std::slice::from_ref(&bind));
    for entries in &writes[..4] {
        window(&m, entries);
    }
    assert_eq!(
        cells(&m).iter().map(|(at, _)| at.clone()).collect::<Vec<_>>(),
        vec![field("p"), field("q"), field("r"), field("s")],
        "premise: four cells held"
    );
    let dropped =
        |reason: &str| m.out_loss_dropped().into_iter().find(|(r, _)| *r == reason).unwrap().1;
    assert_eq!((dropped("outranked"), dropped("evicted")), (0, 0), "premise: nothing dropped yet");

    window(&m, &writes[4]);

    assert_eq!(
        cells(&m).iter().map(|(at, _)| at.clone()).collect::<Vec<_>>(),
        vec![field("q"), field("r"), field("s"), field("t")],
        "the four newest writes' cells"
    );
    assert_eq!(
        (dropped("outranked"), dropped("evicted")),
        (0, 1),
        "CLAIM: the first write's cell, held and found again, is evicted once and not refused"
    );
}
