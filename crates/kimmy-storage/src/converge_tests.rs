//! The `Converge` policy of a scoped snapshot pull (the document repair of a
//! confirmed digest finding): documents only, and only what this member can judge
//! by itself. See [`crate::SnapshotPolicy`].
//!
//! Each test builds a sender `a` and a requester `b` that disagree, takes the
//! sender's scoped page, and applies it under `Converge`.

use bson::doc;
use kimmy_core::{CollectionId, DocId, Hlc, Stamp};

use crate::{Engine, SnapshotApplied, SnapshotPolicy, SnapshotProgress, WalkScope};

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

fn orders() -> CollectionId {
    CollectionId::derive("shop", "orders")
}

fn later() {
    std::thread::sleep(std::time::Duration::from_millis(5));
}

fn pull(into: &Engine, from: &Engine) {
    let entries = from.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries;
    into.apply_batch(&entries).unwrap();
}

/// A sender and a requester that have replicated everything so far.
fn pair() -> (Engine, Engine, [tempfile::TempDir; 2]) {
    let (a, da) = engine();
    let (b, db) = engine();
    a.create_collection("shop", "orders").unwrap();
    pull(&b, &a);
    (a, b, [da, db])
}

fn coll(e: &Engine) -> crate::CollectionMeta {
    e.get_collection("shop", "orders").unwrap()
}

fn value(e: &Engine, id: i64) -> Option<i32> {
    e.get(&coll(e), &DocId::Int64(id)).unwrap().map(|d| d.get_i32("v").unwrap())
}

fn held_row(e: &Engine, id: i64) -> bool {
    use redb::{ReadableDatabase, ReadableTable};
    let key = crate::docs::doc_key(&DocId::Int64(id)).unwrap();
    let txn = e.db().begin_read().unwrap();
    let table = txn.open_table(crate::tables::DOCS).unwrap();
    table.get((orders().0, key.as_slice())).unwrap().is_some()
}

/// Apply the sender's whole scoped snapshot to `into` under `Converge`, page by page,
/// returning the sum of what every page reported.
fn converge(into: &Engine, from: &Engine) -> SnapshotApplied {
    let mut progress =
        SnapshotProgress::of_collection_converging(orders(), kimmy_core::VersionVector::new());
    assert_eq!(progress.policy(), SnapshotPolicy::Converge);
    let mut total = SnapshotApplied::default();
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        let done = crate::test_pull::counted(
            &mut pages_applied,
            8,
            into.apply_snapshot_page(from.node_id(), &mut progress, &page).unwrap(),
        );
        total.applied += done.applied;
        total.left += done.left;
        total.left_tombstone += done.left_tombstone;
        total.created += done.created;
        total.superseded += done.superseded;
        total.sender_dropped |= done.sender_dropped;
        assert!(done.shadows_missing.is_empty() && done.shadows_orphaned.is_empty());
        if done.sender_dropped {
            break;
        }
    }
    total
}

/// [`converge`] with the sender's horizon stripped from every page: the young-stamp rule is
/// off for the pull, as it is against a sender that has collected nothing.
fn converge_without_a_horizon(into: &Engine, from: &Engine) -> SnapshotApplied {
    let mut progress =
        SnapshotProgress::of_collection_converging(orders(), kimmy_core::VersionVector::new());
    let mut total = SnapshotApplied::default();
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let mut page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        page.tombstone_horizon = None;
        let done = crate::test_pull::counted(
            &mut pages_applied,
            8,
            into.apply_snapshot_page(from.node_id(), &mut progress, &page).unwrap(),
        );
        total.applied += done.applied;
        total.left += done.left;
        total.left_tombstone += done.left_tombstone;
        total.created += done.created;
    }
    total
}

// -- Rows one to three of the table: both hold the id, at different stamps ---------------

#[test]
fn a_newer_live_row_is_applied_over_a_held_live_row() {
    let (a, b, _d) = pair();
    let ca = coll(&a);
    a.insert(&ca, doc! { "_id": 1, "v": 1 }).unwrap();
    pull(&b, &a);
    later();
    a.replace(&ca, &DocId::Int64(1), doc! { "_id": 1, "v": 2 }, false).unwrap();
    let done = converge(&b, &a);
    assert_eq!(value(&b, 1), Some(2), "a missed update was not repaired");
    assert_eq!(done.applied, 1);
    assert_eq!(done.left, 0);
}

#[test]
fn a_newer_live_row_is_applied_over_a_held_tombstone() {
    let (a, b, _d) = pair();
    a.insert(&coll(&a), doc! { "_id": 1, "v": 1 }).unwrap();
    pull(&b, &a);
    later();
    b.delete(&coll(&b), &DocId::Int64(1)).unwrap();
    later();
    a.replace(&coll(&a), &DocId::Int64(1), doc! { "_id": 1, "v": 2 }, false).unwrap();
    let done = converge(&b, &a);
    assert_eq!(value(&b, 1), Some(2), "a re-insert this member missed was not repaired");
    assert_eq!(done.applied, 1);
}

#[test]
fn a_newer_tombstone_deletes_a_held_live_row() {
    let (a, b, _d) = pair();
    a.insert(&coll(&a), doc! { "_id": 1, "v": 1 }).unwrap();
    pull(&b, &a);
    later();
    a.delete(&coll(&a), &DocId::Int64(1)).unwrap();
    let done = converge(&b, &a);
    assert_eq!(value(&b, 1), None, "a missed delete was not repaired");
    assert_eq!(done.applied, 1);
}

// -- The rows nothing is written for ----------------------------------------------------

#[test]
fn this_member_ahead_is_left_alone() {
    let (a, b, _d) = pair();
    a.insert(&coll(&a), doc! { "_id": 1, "v": 1 }).unwrap();
    pull(&b, &a);
    later();
    b.replace(&coll(&b), &DocId::Int64(1), doc! { "_id": 1, "v": 9 }, false).unwrap();
    let done = converge(&b, &a);
    assert_eq!(value(&b, 1), Some(9), "an older row overwrote a newer one");
    assert_eq!(done.applied, 0);
}

#[test]
fn a_held_tombstone_rejects_an_older_live_row() {
    let (a, b, _d) = pair();
    a.insert(&coll(&a), doc! { "_id": 1, "v": 1 }).unwrap();
    pull(&b, &a);
    later();
    b.delete(&coll(&b), &DocId::Int64(1)).unwrap();
    let done = converge(&b, &a);
    assert_eq!(value(&b, 1), None, "an older live row beat a newer tombstone");
    assert_eq!(done.applied, 0);
}

#[test]
fn a_live_row_this_member_holds_nothing_for_is_left_not_written() {
    // Ambiguous: never got it, or deleted it and collected the tombstone (F2).
    let (a, b, _d) = pair();
    a.insert(&coll(&a), doc! { "_id": 3, "v": 3 }).unwrap();
    // Against a sender that sends no horizon the young-stamp rule is off.
    let done = converge_without_a_horizon(&b, &a);
    assert_eq!(value(&b, 3), None, "Converge created a row");
    assert!(!held_row(&b, 3));
    assert_eq!(done.applied, 0);
    assert_eq!(done.left, 1, "the row was not counted left");
}

#[test]
fn a_tombstone_for_an_id_with_no_row_writes_nothing_and_records_no_bare_tombstone() {
    let (a, b, _d) = pair();
    a.insert(&coll(&a), doc! { "_id": 4, "v": 4 }).unwrap();
    a.delete(&coll(&a), &DocId::Int64(4)).unwrap();
    let done = converge(&b, &a);
    assert!(!held_row(&b, 4), "a bare tombstone was recorded");
    assert_eq!(done.applied, 0);
    assert_eq!(done.left, 0, "a tombstone row is not a live row left (the WARN cannot name it)");
    assert_eq!(done.left_tombstone, 1, "the tombstone was not counted");
}

/// Turned over in 0.62.0 (fault 14; ADR-163's addendum): under `Converge` too, a tombstone the sender's coverage
/// does not name is applied over a live document it out-stamps. It was "is ignored".
#[test]
fn a_tombstone_the_senders_coverage_does_not_name_is_applied() {
    let (a, b, _d) = pair();
    a.insert(&coll(&a), doc! { "_id": 1, "v": 1 }).unwrap();
    pull(&b, &a);
    later();
    a.delete(&coll(&a), &DocId::Int64(1)).unwrap();
    let mut page = a.snapshot_page(None, Some(orders())).unwrap();
    page.versions = kimmy_core::VersionVector::new();
    let mut progress =
        SnapshotProgress::of_collection_converging(orders(), kimmy_core::VersionVector::new());
    let done = b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
    assert_eq!(value(&b, 1), None, "the uncovered delete was not applied: {done:?}");
    assert_eq!(done.left, 0, "an applied tombstone is not left");
}

#[test]
fn a_row_of_a_buried_life_is_superseded_not_left() {
    let (a, b, _d) = pair();
    a.insert(&coll(&a), doc! { "_id": 9, "v": 9 }).unwrap();
    pull(&b, &a);
    later();
    // The requester buries its life and makes another: its floor is above the row.
    b.drop_collection("shop", "orders").unwrap();
    b.finish_purges_now().unwrap();
    later();
    b.create_collection("shop", "orders").unwrap();
    let done = converge(&b, &a);
    assert_eq!(value(&b, 9), None, "a row of the buried life came back");
    assert_eq!(done.applied, 0);
    assert_eq!(done.left, 0, "a superseded row is not left");
    assert_eq!(done.superseded, 1);
}

// -- The page's other parts are skipped -------------------------------------------------

#[test]
fn the_pages_definitions_are_not_restored() {
    let (a, b, _d) = pair();
    a.create_index_with(
        "shop",
        "orders",
        vec![crate::IndexField::ascending("t")],
        false,
        crate::Enforcement::Local,
        Some("ttl_t".into()),
        Some(3600),
        None,
    )
    .unwrap();
    a.create_index(
        "shop",
        "orders",
        vec![crate::IndexField::ascending("u")],
        true,
        Some("uniq_u".into()),
    )
    .unwrap();
    a.create_index(
        "shop",
        "orders",
        vec![crate::IndexField::ascending("k")],
        false,
        Some("ik".into()),
    )
    .unwrap();
    // The requester has a same-name rival for `ik`, over another field.
    b.create_index(
        "shop",
        "orders",
        vec![crate::IndexField::ascending("other")],
        false,
        Some("ik".into()),
    )
    .unwrap();
    let before = b.list_indexes("shop", "orders").unwrap();
    let meta_before = serde_json::to_vec(&b.get_collection("shop", "orders").unwrap()).unwrap();
    converge(&b, &a);
    let after = b.list_indexes("shop", "orders").unwrap();
    assert_eq!(
        serde_json::to_vec(&before).unwrap(),
        serde_json::to_vec(&after).unwrap(),
        "a Converge page changed the requester's definitions"
    );
    // The whole collection definition, not only its index list.
    assert_eq!(
        meta_before,
        serde_json::to_vec(&b.get_collection("shop", "orders").unwrap()).unwrap(),
        "a Converge page changed the requester's collection metadata"
    );
}

#[test]
fn the_pages_carried_index_drops_are_not_applied() {
    let (a, b, _d) = pair();
    b.create_index(
        "shop",
        "orders",
        vec![crate::IndexField::ascending("k")],
        false,
        Some("ik".into()),
    )
    .unwrap();
    later();
    // The sender created and dropped an index of the same name: the drop is carried.
    a.create_index(
        "shop",
        "orders",
        vec![crate::IndexField::ascending("k")],
        false,
        Some("ik".into()),
    )
    .unwrap();
    later();
    a.drop_index("shop", "orders", "ik").unwrap();
    let page = a.snapshot_page(None, Some(orders())).unwrap();
    assert!(!page.dropped_indexes.is_empty(), "premise: the page carries the drop");
    let mut progress =
        SnapshotProgress::of_collection_converging(orders(), kimmy_core::VersionVector::new());
    b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
    assert_eq!(b.list_indexes("shop", "orders").unwrap().len(), 1, "a carried drop was applied");
}

#[test]
fn a_page_that_says_the_sender_dropped_the_collection_applies_nothing() {
    let (a, b, _d) = pair();
    a.insert(&coll(&a), doc! { "_id": 1, "v": 1 }).unwrap();
    pull(&b, &a);
    later();
    a.replace(&coll(&a), &DocId::Int64(1), doc! { "_id": 1, "v": 2 }, false).unwrap();
    let mut page = a.snapshot_page(None, Some(orders())).unwrap();
    page.dropped = Some(Stamp::new(Hlc::new(1, 0), a.node_id(), a.epoch()));
    let mut progress =
        SnapshotProgress::of_collection_converging(orders(), kimmy_core::VersionVector::new());
    let done = b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
    assert!(done.sender_dropped);
    assert_eq!(done.applied, 0);
    assert_eq!(
        value(&b, 1),
        Some(1),
        "a page from a sender that dropped the collection applied rows"
    );
    assert_eq!(progress.pages(), 0, "the progress moved");
    assert!(b.get_collection("shop", "orders").is_ok(), "the requester's collection was dropped");
}

// -- Progress is never persisted, resumed or forgotten ----------------------------------

fn many(a: &Engine) {
    let ca = coll(a);
    for i in 0..(crate::SNAPSHOT_PAGE as i64 + 40) {
        a.insert(&ca, doc! { "_id": 1000 + i, "v": 1 }).unwrap();
    }
}

#[test]
fn a_converge_pull_persists_no_cursor() {
    let (a, b, _d) = pair();
    many(&a);
    // The requester holds every id (so rows are strictly-newer candidates and the page writes).
    pull(&b, &a);
    later();
    let ca = coll(&a);
    for i in 0..(crate::SNAPSHOT_PAGE as i64 + 40) {
        a.replace(&ca, &DocId::Int64(1000 + i), doc! { "_id": 1000 + i, "v": 2 }, false).unwrap();
    }
    let mut progress =
        SnapshotProgress::of_collection_converging(orders(), kimmy_core::VersionVector::new());
    let page = a.snapshot_page(None, Some(orders())).unwrap();
    assert!(page.next.is_some(), "premise: more than one page");
    let done = b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
    assert!(done.applied > 0, "premise: the page wrote");
    assert!(
        !b.snapshot_progress_recorded(a.node_id(), Some(orders())).unwrap(),
        "a Converge pull recorded a cursor"
    );
    assert!(b.snapshots_to_resume().unwrap().is_empty(), "a Converge cursor would be resumed");
}

#[test]
fn a_converge_completion_leaves_a_stored_all_cursor_in_place() {
    let (a, b, _d) = pair();
    many(&a);
    // An `All` pull that wrote a page and recorded its cursor.
    let mut all = SnapshotProgress::of_collection(orders());
    let first = a.snapshot_page(None, Some(orders())).unwrap();
    assert!(first.next.is_some(), "premise: more than one page");
    b.apply_snapshot_page(a.node_id(), &mut all, &first).unwrap();
    assert!(
        b.snapshot_progress_recorded(a.node_id(), Some(orders())).unwrap(),
        "premise: the All pull recorded its cursor"
    );
    // A Converge pull of the same scope runs to completion against the same peer.
    converge(&b, &a);
    assert!(
        b.snapshot_progress_recorded(a.node_id(), Some(orders())).unwrap(),
        "a Converge completion forgot the stored All cursor"
    );
}

// -- The young-stamp rule (design 13.2) -------------------------------------------------

/// A pair whose engines were both opened before the rows of the test are written, so the
/// reset-at-open horizons sit below every row.
fn young_pair() -> (Engine, Engine, [tempfile::TempDir; 2]) {
    let (a, da) = engine();
    let (b, db) = engine();
    a.create_collection("shop", "orders").unwrap();
    pull(&b, &a);
    later();
    (a, b, [da, db])
}

#[test]
fn a_young_lost_insert_is_written_and_counted_created() {
    let (a, b, _d) = young_pair();
    a.insert(&coll(&a), doc! { "_id": 3, "v": 3 }).unwrap();
    let done = converge(&b, &a);
    assert_eq!(value(&b, 3), Some(3), "a young row this member holds nothing for was not written");
    assert_eq!(done.created, 1);
    assert_eq!(done.applied, 0, "created rows are not counted applied");
    assert_eq!(done.left, 0);
}

#[test]
fn a_row_at_or_below_the_receivers_own_horizon_is_left() {
    let (a, b, _d) = young_pair();
    a.insert(&coll(&a), doc! { "_id": 3, "v": 3 }).unwrap();
    // The receiver has collected tombstones up to a point beyond the row.
    b.test_set_tombstone_horizon(Hlc::new(crate::physical_now_ms() + 3_600_000, 0)).unwrap();
    let done = converge(&b, &a);
    assert_eq!(value(&b, 3), None);
    assert_eq!((done.created, done.left), (0, 1));
}

#[test]
fn a_row_at_or_below_the_senders_horizon_is_left() {
    let (a, b, _d) = young_pair();
    a.insert(&coll(&a), doc! { "_id": 3, "v": 3 }).unwrap();
    a.test_set_tombstone_horizon(Hlc::new(crate::physical_now_ms() + 3_600_000, 0)).unwrap();
    let done = converge(&b, &a);
    assert_eq!(value(&b, 3), None);
    assert_eq!((done.created, done.left), (0, 1));
}

#[test]
fn a_young_row_is_not_written_into_a_life_that_owes_a_sweep() {
    use redb::ReadableDatabase;
    let (a, b, _d) = young_pair();
    a.insert(&coll(&a), doc! { "_id": 3, "v": 3 }).unwrap();
    // A drop tombstone below the receiver's life with the floor not taken up to it: the
    // life owes ADR-231's sweep, so what it holds may include the life before.
    let created = coll(&b).created;
    let stamp = kimmy_core::Stamp::new(Hlc::new(created.wall_ms - 1, 0), b.node_id(), b.epoch());
    {
        let txn = b.begin_write(crate::WriterHolder::Ddl).unwrap();
        txn.open_table(crate::tables::COLLECTIONS_DROPPED)
            .unwrap()
            .insert(orders().0, crate::codec::oplog_key(&stamp).as_slice())
            .unwrap();
        txn.commit().unwrap();
    }
    assert!(coll(&b).incarnation_floor.is_none(), "premise");
    let done = converge(&b, &a);
    assert_eq!(value(&b, 3), None, "a row was written while a sweep was owed");
    assert_eq!((done.created, done.left), (0, 1));
    let _ = b.db().begin_read();
}

#[test]
fn a_young_row_is_not_written_into_a_life_that_owes_a_sweep_for_a_database_drop() {
    let (a, b, _d) = young_pair();
    a.insert(&coll(&a), doc! { "_id": 3, "v": 3 }).unwrap();
    let created = coll(&b).created;
    let stamp = kimmy_core::Stamp::new(Hlc::new(created.wall_ms - 1, 0), b.node_id(), b.epoch());
    {
        let txn = b.begin_write(crate::WriterHolder::Ddl).unwrap();
        txn.open_table(crate::tables::COLLECTIONS_DROPPED)
            .unwrap()
            .insert(
                kimmy_core::database_drop_id("shop").0,
                crate::codec::oplog_key(&stamp).as_slice(),
            )
            .unwrap();
        txn.commit().unwrap();
    }
    let done = converge(&b, &a);
    assert_eq!(value(&b, 3), None, "the database tombstone was not consulted");
    assert_eq!((done.created, done.left), (0, 1));
}

#[test]
fn a_created_row_maintains_the_indexes_like_any_replicated_row() {
    let (a, b, _d) = young_pair();
    for e in [&a, &b] {
        e.create_index(
            "shop",
            "orders",
            vec![crate::IndexField::ascending("v")],
            false,
            Some("by_v".into()),
        )
        .unwrap();
    }
    a.insert(&coll(&a), doc! { "_id": 3, "v": 33 }).unwrap();
    let done = converge(&b, &a);
    assert_eq!(done.created, 1);
    let id = crate::IndexMeta::derive_id("by_v");
    let entries = crate::index::scan_range(
        &b,
        crate::WalkScope::Request,
        orders(),
        id,
        &[],
        None,
        crate::index::Unkeyed::Include,
    )
    .unwrap();
    assert_eq!(entries.len(), 1, "the index does not hold the created row");
}

// -- Progress is counted against the cut of the finding (repair design section 4, R3) -----

/// [`converge`] under the cut of a finding, returning what the pages counted at it.
fn converge_at(into: &Engine, from: &Engine, cut: kimmy_core::VersionVector) -> SnapshotApplied {
    let mut progress = SnapshotProgress::of_collection_converging(orders(), cut);
    let mut total = SnapshotApplied::default();
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        let done = crate::test_pull::counted(
            &mut pages_applied,
            8,
            into.apply_snapshot_page(from.node_id(), &mut progress, &page).unwrap(),
        );
        total.applied += done.applied;
        total.created += done.created;
        total.applied_at_cut += done.applied_at_cut;
        total.created_at_cut += done.created_at_cut;
    }
    total
}

/// Under live writes a pull applies the tail above the finding's cut together with what the
/// finding was about. Only the rows at or below the cut are the repair's progress: the tail
/// is what ordinary replication brings as well.
#[test]
fn only_rows_at_or_below_the_findings_cut_count_as_progress() {
    let (a, b, _d) = pair();
    let ca = coll(&a);
    a.insert(&ca, doc! { "_id": 1, "v": 1 }).unwrap();
    a.insert(&ca, doc! { "_id": 2, "v": 1 }).unwrap();
    pull(&b, &a);
    later();
    a.replace(&ca, &DocId::Int64(1), doc! { "_id": 1, "v": 2 }, false).unwrap();
    let cut = a.witnessed_vector().unwrap();
    later();
    // The tail: written after the finding's cut, while the repair is planned.
    a.replace(&ca, &DocId::Int64(2), doc! { "_id": 2, "v": 2 }, false).unwrap();
    let done = converge_at(&b, &a, cut);
    assert_eq!((value(&b, 1), value(&b, 2)), (Some(2), Some(2)));
    assert_eq!(done.applied, 2, "both rows were applied");
    assert_eq!(done.applied_at_cut, 1, "one of them is at or below the cut");
}

#[test]
fn a_pull_that_applies_only_the_tail_made_no_progress() {
    let (a, b, _d) = pair();
    let ca = coll(&a);
    a.insert(&ca, doc! { "_id": 1, "v": 1 }).unwrap();
    pull(&b, &a);
    let cut = a.witnessed_vector().unwrap();
    later();
    a.replace(&ca, &DocId::Int64(1), doc! { "_id": 1, "v": 2 }, false).unwrap();
    let done = converge_at(&b, &a, cut);
    assert_eq!(done.applied, 1);
    assert_eq!((done.applied_at_cut, done.created_at_cut), (0, 0));
}

#[test]
fn a_delete_at_or_below_the_cut_counts_and_one_above_it_does_not() {
    let (a, b, _d) = pair();
    let ca = coll(&a);
    a.insert(&ca, doc! { "_id": 1, "v": 1 }).unwrap();
    a.insert(&ca, doc! { "_id": 2, "v": 1 }).unwrap();
    pull(&b, &a);
    later();
    a.delete(&ca, &DocId::Int64(1)).unwrap();
    let cut = a.witnessed_vector().unwrap();
    later();
    a.delete(&ca, &DocId::Int64(2)).unwrap();
    let done = converge_at(&b, &a, cut);
    assert!(!held_row(&b, 1) || value(&b, 1).is_none());
    assert_eq!(done.applied, 2);
    assert_eq!(done.applied_at_cut, 1);
}

/// The young lost inserts (design section 13) are counted at the cut the same way.
#[test]
fn a_young_lost_insert_at_the_cut_counts_apart_from_one_above_it() {
    let (a, b, _d) = pair();
    let ca = coll(&a);
    a.insert(&ca, doc! { "_id": 1, "v": 1 }).unwrap();
    let cut = a.witnessed_vector().unwrap();
    later();
    a.insert(&ca, doc! { "_id": 2, "v": 1 }).unwrap();
    // Neither row ever reached b: both are lost inserts, young against b's horizon.
    let done = converge_at(&b, &a, cut);
    assert_eq!(done.created, 2);
    assert_eq!(done.created_at_cut, 1);
}

// -- The first page's life (ADR-235) ----------------------------------------------------------

/// S dropped life 0 and made life 1 (its tombstone aged out), and O still holds life 0:
/// the first page of a repair pull of S carries a life that has not been buried on O.
fn o_holds_the_life_before() -> (Engine, Engine, [tempfile::TempDir; 2]) {
    let (s, ds) = engine();
    let (o, d_o) = engine();
    let first = s.create_collection("shop", "orders").unwrap();
    s.insert(&first, doc! { "_id": 1, "v": 1 }).unwrap();
    pull(&o, &s);
    later();
    assert!(s.drop_collection("shop", "orders").unwrap());
    s.finish_purges_now().unwrap();
    later();
    let second = s.create_collection("shop", "orders").unwrap();
    s.insert(&second, doc! { "_id": 2, "v": 7 }).unwrap();
    // The tombstone has aged out on the sender.
    let txn = s.begin_write(crate::WriterHolder::Ddl).unwrap();
    txn.open_table(crate::tables::COLLECTIONS_DROPPED).unwrap().remove(orders().0).unwrap();
    txn.commit().unwrap();
    // O's position is raised to claim the sender's whole history, as a lost entry leaves it.
    o.absorb_witnessed(&s.witnessed_vector().unwrap()).unwrap();
    (s, o, [ds, d_o])
}

#[test]
fn a_page_of_the_life_after_a_drop_that_ended_the_standing_life_ends_the_pull_and_writes_nothing() {
    let (s, o, _d) = o_holds_the_life_before();
    let mut progress =
        SnapshotProgress::of_collection_converging(orders(), kimmy_core::VersionVector::new());
    let page = s.snapshot_page(None, progress.scope()).unwrap();
    let done = o.apply_snapshot_page(s.node_id(), &mut progress, &page).unwrap();
    assert!(done.history, "the page's life was not recognised as the successor");
    assert_eq!((done.applied, done.created, done.left), (0, 0, 0));
    assert_eq!(value(&o, 1), Some(1), "life 0's document is untouched");
    assert_eq!(value(&o, 2), None, "life 1's young document was written into life 0");
}

/// the page's floor, named by its sender's coverage, is below the life standing here: this member made its life AFTER the drop
/// the floor names, so the drop did not end it, and the first page does not end the pull. (The shared predicate `page_floor_reaches_the_standing_life`
/// asks "at or after the standing creation".) Mutant: the answer is always yes.
#[test]
fn a_page_whose_floor_is_below_the_standing_life_is_not_a_life_this_member_has_not_buried() {
    let (s, ds) = engine();
    let (o, d_o) = engine();
    let _keep = (ds, d_o);
    s.create_collection("shop", "orders").unwrap();
    later();
    assert!(s.drop_collection("shop", "orders").unwrap());
    s.finish_purges_now().unwrap();
    later();
    let second = s.create_collection("shop", "orders").unwrap();
    s.insert(&second, doc! { "_id": 2, "v": 7 }).unwrap();
    later();
    let mine = o.create_collection("shop", "orders").unwrap();
    o.insert(&mine, doc! { "_id": 5, "v": 1 }).unwrap();
    let floor = s.get_collection("shop", "orders").unwrap().incarnation_floor.unwrap();
    assert!(floor < mine.created, "premise: this member's life was made after the drop");
    let mut progress =
        SnapshotProgress::of_collection_converging(orders(), kimmy_core::VersionVector::new());
    let page = s.snapshot_page(None, progress.scope()).unwrap();
    let done = o.apply_snapshot_page(s.node_id(), &mut progress, &page).unwrap();
    assert!(!done.history, "a drop this life was made after ended a repair");
}

#[test]
fn the_same_life_is_not_taken_for_a_successor() {
    // Two members of one life: the page's floor is not above the standing life's creation.
    let (a, b, _d) = pair();
    a.insert(&coll(&a), doc! { "_id": 1, "v": 1 }).unwrap();
    pull(&b, &a);
    later();
    a.replace(&coll(&a), &DocId::Int64(1), doc! { "_id": 1, "v": 2 }, false).unwrap();
    let done = converge(&b, &a);
    assert!(done.applied >= 1 && value(&b, 1) == Some(2));
}

#[test]
fn a_page_whose_floor_the_senders_coverage_does_not_name_is_not_a_successor() {
    let (s, o, _d) = o_holds_the_life_before();
    let mut progress =
        SnapshotProgress::of_collection_converging(orders(), kimmy_core::VersionVector::new());
    let mut page = s.snapshot_page(None, progress.scope()).unwrap();
    page.versions = kimmy_core::VersionVector::new();
    let done = o.apply_snapshot_page(s.node_id(), &mut progress, &page).unwrap();
    assert!(!done.history, "a floor nothing vouched for ended a repair");
}

#[test]
fn only_the_first_page_decides() {
    let (s, o, _d) = o_holds_the_life_before();
    let mut progress =
        SnapshotProgress::of_collection_converging(orders(), kimmy_core::VersionVector::new());
    let page = s.snapshot_page(None, progress.scope()).unwrap();
    // A page this member has already applied one of: the pull is under way, and the decision
    // was made when it began.
    progress.test_mark_paged();
    let done = o.apply_snapshot_page(s.node_id(), &mut progress, &page).unwrap();
    assert!(!done.history);
}

// -- Claims the first tests left open (review revA) --------------------------------------------

/// Rows `created` and `left` of a whole Converge pull of `from`'s scoped snapshot into `into`.
fn converge_created(into: &Engine, from: &Engine) -> (usize, usize) {
    let done = converge(into, from);
    (done.created, done.left)
}

/// Gap (design 2.3 item 1): a Converge page whose collection state carries a vector
/// configuration, a TTL index, a unique index and a same-name rival leaves the requester's
/// whole collection metadata byte-identical, not only its index list.
#[test]
fn a_converge_page_leaves_the_whole_collection_meta_byte_identical() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    a.create_collection("shop", "orders").unwrap();
    pull(&b, &a);
    later();
    a.configure_vectors(
        "shop",
        "orders",
        kimmy_core::VectorConfig {
            fields: vec!["text".into()],
            provider: kimmy_core::ProviderConfig::Byo {},
            dim: 4,
            metric: Default::default(),
            document_prefix: None,
            query_prefix: None,
            chunk: Default::default(),
        },
    )
    .unwrap();
    a.create_index_with(
        "shop",
        "orders",
        vec![crate::IndexField::ascending("t")],
        false,
        crate::Enforcement::Local,
        Some("ttl_t".into()),
        Some(60),
        None,
    )
    .unwrap();
    a.create_index(
        "shop",
        "orders",
        vec![crate::IndexField::ascending("u")],
        true,
        Some("u".into()),
    )
    .unwrap();
    a.create_index(
        "shop",
        "orders",
        vec![crate::IndexField::ascending("k")],
        false,
        Some("ik".into()),
    )
    .unwrap();
    b.create_index(
        "shop",
        "orders",
        vec![crate::IndexField::ascending("z")],
        false,
        Some("ik".into()),
    )
    .unwrap();
    let ca = a.get_collection("shop", "orders").unwrap();
    a.insert(&ca, doc! { "_id": 5, "text": "x" }).unwrap();
    let page = a.snapshot_page(None, Some(orders())).unwrap();
    assert!(page.collections[0].vector.is_some(), "premise: the page carries the configuration");
    let before = serde_json::to_vec(&b.get_collection("shop", "orders").unwrap()).unwrap();
    let shadow = kimmy_core::vector_meta::shadow_name("orders");
    assert!(b.get_collection("shop", &shadow).is_err(), "premise: no shadow here");
    let mut progress =
        SnapshotProgress::of_collection_converging(orders(), kimmy_core::VersionVector::new());
    let done = b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
    let after = serde_json::to_vec(&b.get_collection("shop", "orders").unwrap()).unwrap();
    assert_eq!(before, after, "a Converge page changed the requester's collection metadata");
    assert!(b.get_collection("shop", &shadow).is_err(), "a Converge page created the shadow");
    assert!(done.shadows_missing.is_empty() && done.shadows_orphaned.is_empty());
}

/// Gap: a Converge page for a collection the requester does not hold creates nothing, and
/// its rows are `left`.
#[test]
fn a_converge_page_for_a_collection_this_member_lacks_creates_nothing() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let ca = a.create_collection("shop", "orders").unwrap();
    a.insert(&ca, doc! { "_id": 1, "v": 1 }).unwrap();
    let (created, left) = converge_created(&b, &a);
    assert!(b.get_collection("shop", "orders").is_err(), "a Converge page created a collection");
    assert_eq!((created, left), (0, 1));
}

/// The same for a field collection (item 3.1): its page documents are state, and a Converge page
/// for a collection the requester lacks still creates nothing and leaves the row.
#[test]
fn a_converge_page_for_a_field_collection_this_member_lacks_creates_nothing() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let ca = a
        .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    a.insert(&ca, doc! { "_id": 1, "v": 1 }).unwrap();
    let (created, left) = converge_created(&b, &a);
    assert!(b.get_collection("shop", "orders").is_err(), "a Converge page created a collection");
    assert_eq!((created, left), (0, 1));
}

/// A newer tombstone over an older held tombstone replaces it under Converge (repair review C
/// m2; the design's "gap" is closed): no document is brought back, no row is written, and a live
/// row stamped between the two deletes that arrives later loses to the newer stamp. The page
/// commits for it.
#[test]
fn a_newer_tombstone_over_a_held_older_tombstone_replaces_it() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let ca = a.create_collection("shop", "orders").unwrap();
    pull(&b, &a);
    a.insert(&ca, doc! { "_id": 1, "v": 1 }).unwrap();
    pull(&b, &a);
    later();
    let cb = b.get_collection("shop", "orders").unwrap();
    b.delete(&cb, &DocId::Int64(1)).unwrap();
    later();
    a.replace(&ca, &DocId::Int64(1), doc! { "_id": 1, "v": 2 }, false).unwrap();
    later();
    a.delete(&ca, &DocId::Int64(1)).unwrap();
    let raw = |e: &Engine| {
        use redb::{ReadableDatabase, ReadableTable};
        let key = crate::docs::doc_key(&DocId::Int64(1)).unwrap();
        let txn = e.db().begin_read().unwrap();
        let table = txn.open_table(crate::tables::DOCS).unwrap();
        table.get((orders().0, key.as_slice())).unwrap().map(|v| v.value().to_vec())
    };
    let before = raw(&b);
    let commits = b.commits();
    let mut progress =
        SnapshotProgress::of_collection_converging(orders(), kimmy_core::VersionVector::new());
    let page = a.snapshot_page(None, Some(orders())).unwrap();
    let done = b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
    assert_ne!(raw(&b), before, "the held older tombstone was kept");
    assert!(b.commits() > commits, "a page that replaced a tombstone did not commit");
    assert_eq!((done.applied, done.left, done.left_tombstone), (1, 0, 0));
    assert_eq!(value(&b, 1), None, "a tombstone brought a document back");
    // The replaced stamp is A's, so a live row between the two deletes now loses.
    let stamp_of = |e: &Engine| {
        let raw = raw(e).unwrap();
        crate::codec::decode_doc_record(&raw).unwrap().stamp
    };
    assert_eq!(stamp_of(&b), stamp_of(&a));
}

/// A newer tombstone that replaces an older held one is the repair's progress when the
/// stamp is at or below the finding's cut, as a written row is; above the cut it is the tail
/// ordinary replication brings as well and counts for nothing.
#[test]
fn a_tombstone_replaced_at_the_findings_cut_counts_as_progress() {
    let setup = || {
        let (a, da) = engine();
        let (b, db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        pull(&b, &a);
        a.insert(&ca, doc! { "_id": 1, "v": 1 }).unwrap();
        pull(&b, &a);
        later();
        let cb = b.get_collection("shop", "orders").unwrap();
        b.delete(&cb, &DocId::Int64(1)).unwrap();
        later();
        a.delete(&ca, &DocId::Int64(1)).unwrap();
        (a, b, da, db)
    };
    let (a, b, _da, _db) = setup();
    let done = converge_at(&b, &a, a.version_vector().unwrap());
    assert_eq!(done.applied, 1, "premise: the newer tombstone replaced the older one");
    assert_eq!(done.applied_at_cut, 1, "and it is progress at the cut");
    let (a, b, _da, _db) = setup();
    let done = converge_at(&b, &a, kimmy_core::VersionVector::new());
    assert_eq!(done.applied, 1, "premise");
    assert_eq!(done.applied_at_cut, 0, "above the cut it is the tail");
}

#[test]
fn a_tombstone_for_a_collection_this_member_lacks_is_counted_left_tombstone() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let ca = a.create_collection("shop", "orders").unwrap();
    a.insert(&ca, doc! { "_id": 1, "v": 1 }).unwrap();
    later();
    a.delete(&ca, &DocId::Int64(1)).unwrap();
    let done = converge(&b, &a);
    assert!(b.get_collection("shop", "orders").is_err(), "a Converge page created a collection");
    assert_eq!((done.left, done.left_tombstone), (0, 1), "{done:?}");
}

// -- A retention pass between the plan and the page ------------------------------------------

/// The horizon is read inside the page's write transaction. This member deleted `x` (the sender
/// never heard), and a retention pass collects the tombstone between the plan and the page: the
/// row the page carries is older than the horizon that pass raised, so it is `left`. A horizon
/// read before the writer, or carried from the plan, would call it young and write back a
/// document this member deleted.
#[test]
fn a_tombstone_collected_between_the_plan_and_the_page_does_not_let_the_row_back() {
    use crate::gc::RetentionPolicy;
    let (a, b, _d) = pair();
    a.insert(&coll(&a), doc! { "_id": 1, "v": 1 }).unwrap();
    pull(&b, &a);
    later();
    b.delete(&coll(&b), &DocId::Int64(1)).unwrap();
    assert!(!held_row(&b, 1) || value(&b, 1).is_none(), "premise: deleted on b");
    let page = a.snapshot_page(None, Some(orders())).unwrap();
    let b = std::rc::Rc::new(b);
    let competing = std::rc::Rc::clone(&b);
    let (done, ()) = crate::sync::race_hooks::race(
        crate::sync::race_hooks::Race::ConvergePage,
        move || {
            // Ten minutes on: the cutoff passes the tombstone, which is collected, and the
            // horizon is raised above the row the page carries.
            let now = crate::physical_now_ms() + 10 * 60 * 1_000;
            let outcome = competing.collect_garbage_at(now, RetentionPolicy::new(60, 60)).unwrap();
            assert!(outcome.tombstones_removed >= 1, "premise: the tombstone was collected");
        },
        || {
            let mut progress = SnapshotProgress::of_collection_converging(
                orders(),
                kimmy_core::VersionVector::new(),
            );
            b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap()
        },
    );
    assert_eq!((done.created, done.left), (0, 1), "{done:?}");
    assert!(!held_row(&b, 1), "a document this member deleted came back");
}

/// A sender with no horizon (it has collected nothing) sends none. The rule is then off for the
/// pull: nothing is young and every id this member holds nothing for is `left`, but a strictly
/// newer row still lands over a held one (design 6 test 9).
#[test]
fn a_sender_with_no_horizon_still_has_its_newer_rows_applied_over_held_rows() {
    let (a, b, _d) = pair();
    a.insert(&coll(&a), doc! { "_id": 1, "v": 1 }).unwrap();
    pull(&b, &a);
    later();
    a.replace(&coll(&a), &DocId::Int64(1), doc! { "_id": 1, "v": 2 }, false).unwrap();
    a.insert(&coll(&a), doc! { "_id": 2, "v": 7 }).unwrap();
    let done = converge_without_a_horizon(&b, &a);
    assert_eq!(value(&b, 1), Some(2), "a newer row did not land over a held one");
    assert_eq!(value(&b, 2), None, "a row this member holds nothing for was written");
    assert_eq!((done.applied, done.created, done.left), (1, 0, 1), "{done:?}");
}
