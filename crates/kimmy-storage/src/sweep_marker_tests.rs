//! A sweep that is owed is recorded on the collection's row, and read as its floor until it is done (ADR-231).
//!
//! A snapshot page that names a drop only by a life's floor makes the standing life owe a sweep with no drop record to
//! say so. The floor was written by the sweep's last chunk and by nothing before it, so a stop in the middle left
//! nothing for a start to resume, the dropped life's records stood, and writes of that life were taken in. While a
//! sweep ran, whatever started it, definitions and young rows of the ended life were taken in too.
//!
//! The row says it with `sweep_owed`, a stamp. These tests read and plant it in the stored row as it is written, so
//! that each says what must hold whatever the row's type calls it.

use std::cell::Cell;
use std::collections::BTreeSet;
use std::rc::Rc;
use std::sync::Arc;

use bson::doc;
use kimmy_core::vector_meta::shadow_name;
use kimmy_core::{
    CollectionId, DocId, Epoch, Hlc, NodeId, OpKind, OplogEntry, ProviderConfig, Stamp,
    VectorConfig, VectorRecord,
};
use redb::ReadableTable;

use crate::late_drop::SWEEP_CHUNK;
use crate::{
    Defer, DefinitionAsk, DefinitionDefer, DefinitionOutcome, DigestOutcome, Engine, IndexField,
    ScanBudget, SnapshotPage, SnapshotPolicy, SnapshotProgress, WalkScope, tables,
};

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

fn transfer_under(into: &Engine, from: &Engine, mut progress: SnapshotProgress) {
    let mut waited = false;
    while !progress.is_complete() {
        let page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        let outcome = into.apply_snapshot_page(from.node_id(), &mut progress, &page).unwrap();
        assert!(
            outcome.clock_refused.is_none(),
            "premise: no page waits on the clock: {outcome:?}"
        );
        if outcome.purge_pending.is_some() {
            assert!(!waited, "premise: the purge a page waits on finishes");
            waited = true;
            into.finish_purges_now().unwrap();
            continue;
        }
        waited = false;
    }
}

fn transfer(into: &Engine, from: &Engine) {
    transfer_under(into, from, SnapshotProgress::whole_database());
}

fn everything(from: &Engine) -> Vec<OplogEntry> {
    from.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
}

/// What a contact's window brings `into` from `from`: from the first position it is behind at.
fn pull_behind(into: &Engine, from: &Engine) {
    let mine = into.version_vector().unwrap();
    let theirs = from.version_vector().unwrap();
    if let Some(start) = mine.behind(&theirs) {
        let entries = from.entries_for_peer(start, 10_000, WalkScope::Background).unwrap().entries;
        into.apply_batch(&entries).unwrap();
    }
}

fn level(a: &Engine, b: &Engine) {
    for _ in 0..3 {
        pull_behind(a, b);
        pull_behind(b, a);
    }
}

fn later() {
    std::thread::sleep(std::time::Duration::from_millis(5));
}

fn orders_id() -> CollectionId {
    CollectionId::derive("shop", "orders")
}

fn no_origin() -> NodeId {
    NodeId::from_bytes([0; 16])
}

fn another_node() -> NodeId {
    NodeId::from_bytes([7; 16])
}

fn has(e: &Engine, id: i64) -> bool {
    let meta = e.get_collection("shop", "orders").unwrap();
    e.get(&meta, &DocId::Int64(id)).unwrap().is_some()
}

fn floor_of_row(e: &Engine, name: &str) -> Option<Hlc> {
    e.get_collection("shop", name).unwrap().incarnation_floor
}

/// How many live records the collection holds.
fn records(e: &Engine, name: &str) -> u64 {
    e.count_by_id(CollectionId::derive("shop", name)).unwrap().unwrap_or(0)
}

/// Rewrite the stored row of `shop.<name>` as the JSON it is.
fn edit_row(
    e: &Engine,
    name: &str,
    edit: impl FnOnce(&mut serde_json::Map<String, serde_json::Value>),
) {
    let txn = e.begin_write(crate::WriterHolder::Ddl).unwrap();
    {
        let mut collections = txn.open_table(tables::COLLECTIONS).unwrap();
        let mut row: serde_json::Value = serde_json::from_slice(
            collections.get(("shop", name)).unwrap().expect("premise: the row").value(),
        )
        .unwrap();
        edit(row.as_object_mut().unwrap());
        let bytes = serde_json::to_vec(&row).unwrap();
        collections.insert(("shop", name), bytes.as_slice()).unwrap();
    }
    txn.commit().unwrap();
}

/// The sweep the stored row of `shop.<name>` says is owed.
fn marker_of(e: &Engine, name: &str) -> Option<Stamp> {
    let txn = e.begin_write(crate::WriterHolder::Ddl).unwrap();
    let row: serde_json::Value = {
        let collections = txn.open_table(tables::COLLECTIONS).unwrap();
        serde_json::from_slice(
            collections.get(("shop", name)).unwrap().expect("premise: the row").value(),
        )
        .unwrap()
    };
    txn.abort().unwrap();
    row.get("sweep_owed").map(|owed| serde_json::from_value(owed.clone()).unwrap())
}

fn plant_marker(e: &Engine, name: &str, owed: Stamp) {
    edit_row(e, name, |row| {
        row.insert("sweep_owed".into(), serde_json::to_value(owed).unwrap());
    });
    assert_eq!(marker_of(e, name), Some(owed), "premise: the row says the sweep is owed");
}

fn clear_marker(e: &Engine, name: &str) {
    edit_row(e, name, |row| {
        row.remove("sweep_owed");
    });
    assert_eq!(marker_of(e, name), None, "premise: the row says nothing is owed");
}

/// After a reconcile no standing shadow is below its parent's bound (the later of the parent's floor and its own
/// drop record), and none carries a marker.
fn claim_shadows_settled(e: &Engine) {
    let all = e.all_collections().unwrap();
    for shadow in &all {
        let Some(base) = kimmy_core::vector_meta::base_name(&shadow.name) else {
            continue;
        };
        let parent = all.iter().find(|c| c.db == shadow.db && c.name == base);
        let record = e
            .collection_dropped_at(CollectionId::derive(&shadow.db, base))
            .unwrap()
            .map(|stamp| stamp.hlc);
        let bound = parent.and_then(|p| p.incarnation_floor).max(record);
        assert!(
            shadow.incarnation_floor >= bound,
            "CLAIM: no shadow is left below its parent's bound: {:?} under {bound:?}",
            shadow.incarnation_floor
        );
        assert_eq!(marker_of(e, &shadow.name), None, "CLAIM: no shadow is left marked");
    }
}

fn reopen(e: Arc<Engine>, dir: &tempfile::TempDir) -> Engine {
    Arc::into_inner(e).expect("premise: the last handle").close().expect("premise: a clean close");
    Engine::open(&dir.path().join("kimmy.redb")).unwrap()
}

/// B stands a life of `shop.orders` made after A's drop, holding what it took of the life before. C holds A's next
/// life and cannot vouch for the drop: its page names the drop by that life's floor, which is B's first knowledge of
/// it and leaves B no drop record.
struct Owing {
    b: Arc<Engine>,
    dir: tempfile::TempDir,
    c: Engine,
    _dirs: [tempfile::TempDir; 2],
    page: SnapshotPage,
    dropped: Stamp,
    /// Entries of the life before that B has not taken.
    unheard: Vec<OplogEntry>,
}

const FIRST_UNHEARD: i64 = -1;
const SECOND_UNHEARD: i64 = -2;

/// With `carried`, C's page carries A's drop record, and the sweep it starts is stamped with it. Without, C has
/// forgotten the record, and the sweep is stamped with the drop's time and the zero node.
fn a_life_that_owes_a_long_sweep(carried: bool) -> Owing {
    a_life_that_owes_a_long_sweep_with(carried, &[])
}

/// [`a_life_that_owes_a_long_sweep`], the life before also bringing the indexes named, which B takes.
fn a_life_that_owes_a_long_sweep_with(carried: bool, indexes: &[&str]) -> Owing {
    let n = (SWEEP_CHUNK * 2 + 17) as i64;
    let (a, da) = engine();
    let (b, db) = engine();
    let (c, dc) = engine();
    let first = a.create_collection("shop", "orders").unwrap();
    for i in 0..n {
        a.insert(&first, doc! { "_id": i }).unwrap();
    }
    for name in indexes {
        let field = vec![IndexField::ascending(*name)];
        a.create_index("shop", "orders", field, false, Some((*name).into())).unwrap();
    }
    let before_the_drop = everything(&a);
    later();
    a.insert(&first, doc! { "_id": FIRST_UNHEARD }).unwrap();
    a.insert(&first, doc! { "_id": SECOND_UNHEARD }).unwrap();
    a.create_index("shop", "orders", vec![IndexField::ascending("k")], false, Some("by_k".into()))
        .unwrap();
    let after = everything(&a);
    let unheard: Vec<OplogEntry> = after
        .into_iter()
        .filter(|entry| !before_the_drop.iter().any(|taken| taken.stamp == entry.stamp))
        .collect();
    assert_eq!(unheard.len(), 3, "premise: two records and an index B does not take");
    later();
    a.drop_collection("shop", "orders").unwrap();
    a.finish_purges_now().unwrap();
    let dropped = a.collection_dropped_at(orders_id()).unwrap().expect("premise: the record");
    later();
    b.create_collection("shop", "orders").unwrap();
    b.apply_batch(&before_the_drop).unwrap();
    let standing = b.get_collection("shop", "orders").unwrap();
    assert_eq!(records(&b, "orders"), n as u64, "premise: B took them in");
    assert!(crate::late_drop::owes_a_sweep(&standing, dropped.hlc), "premise: it owes the sweep");
    assert_eq!(b.collection_dropped_at(orders_id()).unwrap(), None, "premise: B has no record");

    transfer_under(&c, &a, SnapshotProgress::of_collection(orders_id()));
    assert_eq!(c.collection_dropped_at(orders_id()).unwrap(), Some(dropped), "premise: C has it");
    later();
    a.create_collection("shop", "orders").unwrap();
    transfer_under(&c, &a, SnapshotProgress::of_collection(orders_id()));
    let on_c = c.get_collection("shop", "orders").unwrap();
    c.insert(&on_c, doc! { "_id": 100_000 }).unwrap();
    if !carried {
        let txn = c.begin_write(crate::WriterHolder::Ddl).unwrap();
        txn.open_table(tables::COLLECTIONS_DROPPED).unwrap().remove(orders_id().0).unwrap();
        txn.commit().unwrap();
    }
    let page = c.snapshot_page(None, None).unwrap();
    assert!(page.next.is_none(), "premise: one page");
    assert!(page.versions.get(a.origin()) < dropped.hlc, "premise: C cannot vouch for the drop");
    assert_eq!(page.collections[0].incarnation_floor, Some(dropped.hlc), "premise: the floor");
    let named =
        page.dropped_collections.iter().any(|(id, at)| *id == orders_id() && *at == dropped);
    assert_eq!(named, carried, "premise: whether the page carries the record");
    Owing { b: Arc::new(b), dir: db, c, _dirs: [da, dc], page, dropped, unheard }
}

fn record_of(unheard: &[OplogEntry], id: i64) -> OplogEntry {
    unheard
        .iter()
        .find(|entry| entry.doc_id == Some(DocId::Int64(id)))
        .expect("premise: the record's entry")
        .clone()
}

fn index_of(unheard: &[OplogEntry]) -> OplogEntry {
    unheard
        .iter()
        .find(|entry| entry.kind == OpKind::CreateIndex)
        .expect("premise: the index's entry")
        .clone()
}

/// Apply C's page to B, run `between` after the sweep's first chunk, and stop the sweep there.
fn stop_the_page_after_a_chunk(world: &Owing, between: impl FnOnce(&Engine) + 'static) {
    let hooked = Arc::clone(&world.b);
    let after_the_chunk = Rc::new(Cell::new(0));
    let counted = Rc::clone(&after_the_chunk);
    crate::late_drop::hooks::run_after_the_next_chunk(move || {
        counted.set(records(&hooked, "orders"));
        between(&hooked);
        hooked.stop_walks();
    });
    let mut progress = SnapshotProgress::whole_database();
    let outcome = world.b.apply_snapshot_page(world.c.node_id(), &mut progress, &world.page);
    assert!(
        matches!(outcome, Err(crate::StorageError::Stopping(_))),
        "premise: the stop: {outcome:?}"
    );
    assert_eq!(
        after_the_chunk.get(),
        (SWEEP_CHUNK + 17) as u64,
        "premise: one chunk, then the stop"
    );
    assert_eq!(floor_of_row(&world.b, "orders"), None, "premise: no floor yet");
}

/// The origins the collection's kept digest row records bare tombstones under: the stamps a sweep's removals carry.
fn removed_under(e: &Engine) -> BTreeSet<NodeId> {
    let row = e.digest_row(orders_id()).unwrap().expect("premise: a kept row");
    row.bare_max.keys().map(|origin| origin.node).collect()
}

fn a_stopped_sweep_is_finished_under_the_same_stamp(carried: bool) {
    let world = a_life_that_owes_a_long_sweep(carried);
    stop_the_page_after_a_chunk(&world, |_| {});
    let dropped = world.dropped;
    let under = BTreeSet::from([if carried { dropped.node } else { no_origin() }]);
    assert_eq!(removed_under(&world.b), under, "premise: what the first chunk removed under");
    let b = reopen(world.b, &world.dir);
    b.reconcile_late_drops().unwrap();
    assert_eq!(
        (floor_of_row(&b, "orders"), records(&b, "orders")),
        (Some(dropped.hlc), 0),
        "CLAIM: the next start finishes the sweep: the floor is set and nothing at or below it remains"
    );
    assert_eq!(
        removed_under(&b),
        under,
        "CLAIM: what is removed after the restart carries the stamp of what was removed before it"
    );
    assert_eq!(marker_of(&b, "orders"), None, "CLAIM: nothing is left owed");
}

#[test]
fn a_stopped_sweep_of_a_page_that_carries_the_drop_is_finished_at_the_next_start() {
    a_stopped_sweep_is_finished_under_the_same_stamp(true);
}

#[test]
fn a_stopped_sweep_under_a_stamp_with_no_origin_is_finished_at_the_next_start() {
    a_stopped_sweep_is_finished_under_the_same_stamp(false);
}

#[test]
fn a_record_of_the_ended_life_offered_while_the_sweep_is_owed_is_refused() {
    let world = a_life_that_owes_a_long_sweep(true);
    let first = record_of(&world.unheard, FIRST_UNHEARD);
    let second = record_of(&world.unheard, SECOND_UNHEARD);
    for entry in [&first, &second] {
        assert!(entry.stamp.hlc <= world.dropped.hlc, "premise: of the ended life");
        assert!(
            world.b.version_vector().unwrap().get(entry.stamp.origin()) < entry.stamp.hlc,
            "premise: B does not cover it"
        );
    }
    let last_removed = crate::docs::doc_key(&DocId::Int64(SWEEP_CHUNK as i64 - 1)).unwrap();
    assert!(
        crate::docs::doc_key(&DocId::Int64(FIRST_UNHEARD)).unwrap() < last_removed,
        "premise: it sorts behind the sweep's cursor"
    );
    let taken = Rc::new(Cell::new(None));
    let seen = Rc::clone(&taken);
    stop_the_page_after_a_chunk(&world, move |b| {
        b.apply_batch(std::slice::from_ref(&first)).unwrap();
        seen.set(Some(has(b, FIRST_UNHEARD)));
    });
    assert_eq!(
        taken.get(),
        Some(false),
        "CLAIM: a record offered between two chunks of the sweep is refused"
    );
    let b = reopen(world.b, &world.dir);
    b.apply_batch(std::slice::from_ref(&second)).unwrap();
    assert!(
        !has(&b, SECOND_UNHEARD),
        "CLAIM: a record offered after a restart, with the sweep still owed, is refused"
    );
    b.reconcile_late_drops().unwrap();
    assert_eq!(records(&b, "orders"), 0, "CLAIM: nothing of the ended life is left");
}

#[test]
fn an_index_of_the_ended_life_offered_while_the_sweep_is_owed_is_refused() {
    let world = a_life_that_owes_a_long_sweep(true);
    let index = index_of(&world.unheard);
    assert!(index.stamp.hlc <= world.dropped.hlc, "premise: of the ended life");
    let held = |b: &Engine| b.get_collection("shop", "orders").unwrap().index("by_k").is_some();
    assert!(!held(&world.b), "premise: B has not taken it");
    let taken = Rc::new(Cell::new(None));
    let seen = Rc::clone(&taken);
    stop_the_page_after_a_chunk(&world, move |b| {
        b.apply_batch(std::slice::from_ref(&index)).unwrap();
        seen.set(Some(held(b)));
    });
    assert_eq!(
        taken.get(),
        Some(false),
        "CLAIM: an index offered between two chunks of the sweep is refused"
    );
    let b = reopen(world.b, &world.dir);
    b.reconcile_late_drops().unwrap();
    assert!(!held(&b), "CLAIM: the ended life's index is not there once the sweep is done");
}

#[test]
fn a_finished_sweep_leaves_a_floor_and_nothing_else() {
    let world = a_life_that_owes_a_long_sweep(false);
    transfer(&world.b, &world.c);
    level(&world.b, &world.c);
    let b = &world.b;
    assert_eq!(floor_of_row(b, "orders"), Some(world.dropped.hlc), "CLAIM: the floor is set");
    assert_eq!(marker_of(b, "orders"), None, "CLAIM: nothing is left owed");
    assert_eq!(b.collection_dropped_at(orders_id()).unwrap(), None, "CLAIM: no drop record");
    for (x, y) in [(b.as_ref(), &world.c), (&world.c, b.as_ref())] {
        let got = digest_of(x, y);
        assert!(
            matches!(got, Some(DigestOutcome::Compared { .. })),
            "CLAIM: the digest compares it: {got:?}"
        );
        let got = definitions_of(x, y);
        assert!(
            matches!(got, Some(DefinitionOutcome::Compared { .. })),
            "CLAIM: the definition digest compares it: {got:?}"
        );
    }
}

fn digest_of(x: &Engine, y: &Engine) -> Option<DigestOutcome> {
    let budget = ScanBudget::default();
    let plan = x.digest_plan(&y.witnessed_vector().unwrap(), None, budget).unwrap();
    let reply = y.digest_answer(&plan.ask, budget).unwrap().expect("premise: answered");
    let verdicts = x.digest_compare(&plan, &reply, budget).unwrap();
    verdicts.iter().find(|v| v.collection == orders_id()).map(|v| v.outcome)
}

fn definitions_of(x: &Engine, y: &Engine) -> Option<DefinitionOutcome> {
    let cut = x.witnessed_vector().unwrap().meet(&y.witnessed_vector().unwrap());
    let ask = DefinitionAsk::new(cut, []);
    let reply = y.definition_answer(&ask).unwrap();
    let verdicts = x.definition_compare(&ask, &reply).unwrap();
    verdicts.into_iter().find(|v| v.collection == orders_id()).map(|v| v.outcome)
}

#[test]
fn both_probes_defer_a_collection_whose_sweep_is_owed() {
    let world = a_life_that_owes_a_long_sweep(false);
    stop_the_page_after_a_chunk(&world, |_| {});
    let c = world.c;
    let b = reopen(world.b, &world.dir);
    level(&b, &c);
    assert_eq!(b.collection_dropped_at(orders_id()).unwrap(), None, "premise: B has no record");
    assert_eq!(b.database_dropped_at("shop").unwrap(), None, "premise: none of the database");
    assert_eq!(
        removed_under(&b),
        BTreeSet::from([no_origin()]),
        "premise: every bare tombstone is one every cut covers"
    );
    for (x, y, who) in [(&b, &c, "B asks C"), (&c, &b, "C asks B")] {
        let got = digest_of(x, y);
        assert!(
            matches!(got, Some(DigestOutcome::Deferred(Defer::Incarnation))),
            "CLAIM: the digest defers a collection whose sweep is owed, {who}: {got:?}"
        );
        let got = definitions_of(x, y);
        assert!(
            matches!(got, Some(DefinitionOutcome::Deferred(DefinitionDefer::Incarnation))),
            "CLAIM: the definition digest defers it too, {who}: {got:?}"
        );
    }
    // The control: the same stopped world with nothing recorded as owed is compared, so nothing else defers it.
    clear_marker(&b, "orders");
    for (x, y, who) in [(&b, &c, "B asks C"), (&c, &b, "C asks B")] {
        let got = digest_of(x, y);
        assert!(
            matches!(got, Some(DigestOutcome::Compared { .. })),
            "CLAIM: with nothing owed the digest compares it, {who}: {got:?}"
        );
        let got = definitions_of(x, y);
        assert!(
            matches!(got, Some(DefinitionOutcome::Compared { .. })),
            "CLAIM: and the definition digest does, {who}: {got:?}"
        );
    }
}

// -- The vector shadow ---------------------------------------------------------------------------------------

const SHADOW_ROWS: usize = SWEEP_CHUNK + 17;

/// The document the old vectors of the two worlds below are of, which their collections never hold: a collection's
/// sweep takes a held vector with the document it removes or thins (ADR-231), and these are to be left for the
/// shadow's.
const NOT_HELD: i64 = 999;

fn byo_config() -> VectorConfig {
    VectorConfig {
        fields: vec!["text".into()],
        provider: ProviderConfig::Byo {},
        dim: 4,
        metric: Default::default(),
        document_prefix: None,
        query_prefix: None,
        chunk: Default::default(),
    }
}

fn chunks_of(source: i64, n: usize) -> Vec<VectorRecord> {
    (0..n)
        .map(|chunk| VectorRecord {
            source: DocId::Int64(source),
            chunk: u32::try_from(chunk).unwrap(),
            source_hlc: Hlc::new(1, 0),
            source_oldest: Some(Hlc::new(1, 0)),
            vector: vec![1.0, 0.0, 0.0, 0.0],
            text: "old".into(),
            config: None,
        })
        .collect()
}

/// [`Owing`] with a vector shadow: B's life made after the drop has vectors configured, and its shadow, made above
/// the drop, holds more of the life before than a sweep takes in one chunk. The collection itself holds one record.
struct OwingVectors {
    b: Arc<Engine>,
    dir: tempfile::TempDir,
    c: Engine,
    _dirs: [tempfile::TempDir; 2],
    page: SnapshotPage,
    dropped: Stamp,
    the_drop: OplogEntry,
}

fn a_life_with_vectors_that_owes_a_sweep() -> OwingVectors {
    let shadow = shadow_name("orders");
    let (a, da) = engine();
    let (b, db) = engine();
    let (c, dc) = engine();
    let first = a.create_collection("shop", "orders").unwrap();
    a.configure_vectors("shop", "orders", byo_config()).unwrap();
    a.insert(&first, doc! { "_id": 1, "text": "old" }).unwrap();
    let old_shadow = a.get_collection("shop", &shadow).unwrap();
    a.put_vectors(&old_shadow, &DocId::Int64(NOT_HELD), &chunks_of(NOT_HELD, SHADOW_ROWS)).unwrap();
    let before_the_drop = everything(&a);
    later();
    a.drop_collection("shop", "orders").unwrap();
    a.finish_purges_now().unwrap();
    let dropped = a.collection_dropped_at(orders_id()).unwrap().expect("premise: the record");
    let the_drop = everything(&a)
        .into_iter()
        .find(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .expect("premise: the drop's entry");
    later();
    b.create_collection("shop", "orders").unwrap();
    b.configure_vectors("shop", "orders", byo_config()).unwrap();
    b.apply_batch(&before_the_drop).unwrap();
    for name in ["orders", shadow.as_str()] {
        let standing = b.get_collection("shop", name).unwrap();
        assert!(
            crate::late_drop::owes_a_sweep(&standing, dropped.hlc),
            "premise: {name} was made above the drop and owes its sweep"
        );
    }
    assert_eq!(records(&b, &shadow), SHADOW_ROWS as u64, "premise: the old vectors are taken in");
    assert_eq!(records(&b, "orders"), 1, "premise: and the old record");

    transfer_under(&c, &a, SnapshotProgress::of_collection(orders_id()));
    later();
    a.create_collection("shop", "orders").unwrap();
    transfer_under(&c, &a, SnapshotProgress::of_collection(orders_id()));
    // A write of C's own, after the drop: a page's floor counts only where the page's coverage reaches its time.
    later();
    let on_c = c.get_collection("shop", "orders").unwrap();
    c.insert(&on_c, doc! { "_id": 100_000 }).unwrap();
    let page = c.snapshot_page(None, None).unwrap();
    assert!(page.versions.get(c.origin()) > dropped.hlc, "premise: the coverage reaches the floor");
    assert!(page.versions.get(a.origin()) < dropped.hlc, "premise: C cannot vouch for the drop");
    assert_eq!(page.collections[0].incarnation_floor, Some(dropped.hlc), "premise: the floor");
    OwingVectors { b: Arc::new(b), dir: db, c, _dirs: [da, dc], page, dropped, the_drop }
}

fn claim_both_swept(b: &Engine, dropped: Stamp) {
    let shadow = shadow_name("orders");
    assert_eq!(
        (records(b, "orders"), records(b, &shadow)),
        (0, 0),
        "CLAIM: one reconcile leaves nothing of the ended life in the collection or its shadow"
    );
    for name in ["orders", shadow.as_str()] {
        assert_eq!(floor_of_row(b, name), Some(dropped.hlc), "CLAIM: {name} takes the floor");
        assert_eq!(marker_of(b, name), None, "CLAIM: nothing is left owed on {name}");
    }
    claim_shadows_settled(b);
}

#[test]
fn a_shadow_made_above_the_drop_is_finished_with_its_parent() {
    let world = a_life_with_vectors_that_owes_a_sweep();
    let shadow = shadow_name("orders");
    // The collection's one chunk is its last; the stop lands before the shadow's first.
    let stopper = Arc::clone(&world.b);
    crate::late_drop::hooks::run_after_the_next_chunk(move || stopper.stop_walks());
    let mut progress = SnapshotProgress::whole_database();
    let outcome = world.b.apply_snapshot_page(world.c.node_id(), &mut progress, &world.page);
    assert!(matches!(outcome, Err(crate::StorageError::Stopping(_))), "premise: the stop");
    assert_eq!(
        floor_of_row(&world.b, "orders"),
        Some(world.dropped.hlc),
        "premise: the collection's sweep is done"
    );
    assert_eq!(
        (records(&world.b, &shadow), floor_of_row(&world.b, &shadow)),
        (SHADOW_ROWS as u64, None),
        "premise: the shadow's has not begun"
    );
    let b = reopen(world.b, &world.dir);
    b.reconcile_late_drops().unwrap();
    claim_both_swept(&b, world.dropped);
}

#[test]
fn a_drop_stopped_before_its_sweep_sweeps_the_collection_and_its_shadow_at_the_next_start() {
    let world = a_life_with_vectors_that_owes_a_sweep();
    let shadow = shadow_name("orders");
    world.b.stop_walks();
    let outcome = world.b.apply_batch(std::slice::from_ref(&world.the_drop));
    assert!(matches!(outcome, Err(crate::StorageError::Stopping(_))), "premise: the stop");
    assert_eq!(
        world.b.collection_dropped_at(orders_id()).unwrap(),
        Some(world.dropped),
        "premise: the collection's record is held"
    );
    // A drop is recorded under the collection's id and under its shadow's, before anything is swept (ADR-231).
    assert_eq!(
        world.b.collection_dropped_at(CollectionId::derive("shop", &shadow)).unwrap(),
        Some(world.dropped),
        "premise: and under the shadow's"
    );
    assert_eq!(
        (records(&world.b, "orders"), records(&world.b, &shadow)),
        (1, SHADOW_ROWS as u64),
        "premise: nothing is swept"
    );
    assert_eq!(
        (marker_of(&world.b, "orders"), marker_of(&world.b, &shadow)),
        (None, None),
        "CLAIM: a sweep that is asked to stop before it begins records nothing"
    );
    let b = reopen(world.b, &world.dir);
    b.reconcile_late_drops().unwrap();
    claim_both_swept(&b, world.dropped);
}

// -- The shadow judged by its parent's life -----------------------------------------------------------------

fn shadow_of_orders() -> CollectionId {
    CollectionId::derive("shop", &shadow_name("orders"))
}

/// B stands a life of `shop.orders` made after A's drop and has taken the dropped life's history afterwards, its vector
/// shadow with it, made at or below the drop and holding more than a sweep takes in one chunk. B has not heard the drop.
struct OldShadow {
    b: Arc<Engine>,
    dir: tempfile::TempDir,
    _dirs: tempfile::TempDir,
    dropped: Stamp,
    the_drop: OplogEntry,
}

fn the_dropped_lifes_shadow_on_a_life_that_owes_a_sweep() -> OldShadow {
    let shadow = shadow_name("orders");
    let (a, da) = engine();
    let (b, db) = engine();
    let first = a.create_collection("shop", "orders").unwrap();
    a.configure_vectors("shop", "orders", byo_config()).unwrap();
    a.insert(&first, doc! { "_id": 1, "text": "old" }).unwrap();
    let old_shadow = a.get_collection("shop", &shadow).unwrap();
    a.put_vectors(&old_shadow, &DocId::Int64(NOT_HELD), &chunks_of(NOT_HELD, SHADOW_ROWS)).unwrap();
    let before_the_drop = everything(&a);
    later();
    a.drop_collection("shop", "orders").unwrap();
    a.finish_purges_now().unwrap();
    let dropped = a.collection_dropped_at(orders_id()).unwrap().expect("premise: the record");
    let the_drop = everything(&a)
        .into_iter()
        .find(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .expect("premise: the drop's entry");
    later();
    b.create_collection("shop", "orders").unwrap();
    b.apply_batch(&before_the_drop).unwrap();
    let parent = b.get_collection("shop", "orders").unwrap();
    assert!(crate::late_drop::owes_a_sweep(&parent, dropped.hlc), "premise: the parent owes");
    assert!(
        b.get_collection("shop", &shadow).unwrap().created <= dropped.hlc,
        "premise: the shadow was made at or below the drop"
    );
    assert_eq!(records(&b, &shadow), SHADOW_ROWS as u64, "premise: the old vectors are taken in");
    OldShadow { b: Arc::new(b), dir: db, _dirs: da, dropped, the_drop }
}

#[test]
fn the_parents_sweep_marks_the_old_shadow_before_a_stop_can_lose_it() {
    let world = the_dropped_lifes_shadow_on_a_life_that_owes_a_sweep();
    let shadow = shadow_name("orders");
    let fired = Rc::new(Cell::new(false));
    let seen = Rc::clone(&fired);
    let stopper = Arc::clone(&world.b);
    // The collection's one chunk is its last.
    crate::late_drop::hooks::run_after_the_next_chunk(move || {
        seen.set(true);
        stopper.stop_walks();
    });
    // The outcome is not asked: with nothing left to walk, the apply may finish.
    let outcome = world.b.apply_batch(std::slice::from_ref(&world.the_drop));
    assert!(fired.get(), "premise: the collection's chunk ran: {outcome:?}");
    assert_eq!(
        floor_of_row(&world.b, "orders"),
        Some(world.dropped.hlc),
        "premise: the collection's sweep is done"
    );
    assert_eq!(
        records(&world.b, &shadow),
        SHADOW_ROWS as u64,
        "premise: nothing of the shadow is swept at the stop"
    );
    let created = world.b.get_collection("shop", &shadow).unwrap().created;
    assert_eq!(
        (marker_of(&world.b, &shadow), created > world.dropped.hlc),
        (Some(world.dropped), true),
        "CLAIM: at the stop the shadow's row says the sweep is owed, and is re-dated above the drop"
    );
    let b = reopen(world.b, &world.dir);
    b.reconcile_late_drops().unwrap();
    assert_eq!(records(&b, &shadow), 0, "CLAIM: one reconcile leaves the old shadow clean");
}

/// A shadow made while the parent's sweep is owed takes the marker's time, which is the parent's floor in force.
#[test]
fn a_shadow_made_while_its_parents_sweep_is_owed_takes_the_markers_time() {
    // A vector row of a third member's, of the life before: written first, so that it is below the drop.
    let (v, _dv) = engine();
    let on_v = v.create_collection("shop", "orders").unwrap();
    v.configure_vectors("shop", "orders", byo_config()).unwrap();
    v.insert(&on_v, doc! { "_id": 1, "text": "old" }).unwrap();
    let shadow_on_v = v.get_collection("shop", &shadow_name("orders")).unwrap();
    v.put_vectors(&shadow_on_v, &DocId::Int64(1), &chunks_of(1, 1)).unwrap();
    let row: Vec<OplogEntry> = everything(&v)
        .into_iter()
        .filter(|e| e.collection == shadow_of_orders() && e.kind.is_document())
        .collect();
    assert_eq!(row.len(), 1, "premise: one vector row: {row:?}");
    later();
    let world = a_life_that_owes_a_long_sweep(false);
    let dropped = world.dropped;
    assert!(row[0].stamp.hlc < dropped.hlc, "premise: the row is below the drop");
    stop_the_page_after_a_chunk(&world, |_| {});
    let b = reopen(world.b, &world.dir);
    assert_eq!(
        (marker_of(&b, "orders").map(|owed| owed.hlc), floor_of_row(&b, "orders")),
        (Some(dropped.hlc), None),
        "premise: the marker, and no floor yet"
    );
    b.configure_vectors("shop", "orders", byo_config()).unwrap();
    let floor = floor_of_row(&b, &shadow_name("orders"));
    b.apply_batch(&row).unwrap();
    assert_eq!(
        (floor, records(&b, &shadow_name("orders"))),
        (Some(dropped.hlc), 0),
        "CLAIM: the new shadow's floor is the marker's time, and the old row is refused"
    );
}

/// A planted state: a standing shadow above a drop record of its own which is above the parent's drop, with no floor.
#[test]
fn keeping_the_parent_does_not_move_a_shadow_below_its_own_record() {
    let shadow = shadow_name("orders");
    let (a, _da) = engine();
    let (m, dm) = engine();
    let (d, _dd) = engine();
    a.create_collection("shop", "orders").unwrap();
    m.apply_batch(&everything(&a)).unwrap();
    later();
    a.drop_collection("shop", "orders").unwrap();
    let dropped = a.collection_dropped_at(orders_id()).unwrap().expect("premise: the record");
    let the_drop = everything(&a)
        .into_iter()
        .find(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .expect("premise: the drop's entry");
    later();
    d.create_collection("shop", "other").unwrap();
    let own = everything(&d).last().expect("premise: an entry").stamp;
    assert!(own.hlc > dropped.hlc.successor(), "premise: well above the parent's drop");
    later();
    m.configure_vectors("shop", "orders", byo_config()).unwrap();
    m.record_database_tombstone_for_test(shadow_of_orders(), own).unwrap();
    let before = m.get_collection("shop", &shadow).unwrap();
    assert_eq!(
        (m.collection_dropped_at(shadow_of_orders()).unwrap(), before.incarnation_floor),
        (Some(own), None),
        "premise: the shadow's own record, and no floor"
    );
    assert!(before.created > own.hlc, "premise: the shadow stands above its record");
    m.apply_batch(std::slice::from_ref(&the_drop)).unwrap();
    assert_eq!(
        m.get_collection("shop", "orders").unwrap().created,
        dropped.hlc.successor(),
        "premise: the parent is kept and re-dated"
    );
    let created = m.get_collection("shop", &shadow).unwrap().created;
    assert!(created > own.hlc, "CLAIM: the shadow stays above its own record: {created:?}");
    let m = reopen(Arc::new(m), &dm);
    m.reconcile_late_drops().unwrap();
    assert_eq!(
        floor_of_row(&m, &shadow),
        Some(own.hlc),
        "CLAIM: a start sweeps the shadow at its own record"
    );
}

// -- Two stamps ----------------------------------------------------------------------------------------------

fn remote_insert(stamp: Stamp, id: i64) -> OplogEntry {
    OplogEntry {
        stamp,
        kind: OpKind::Insert,
        collection: orders_id(),
        doc_id: Some(DocId::Int64(id)),
        body: Some(bson::serialize_to_vec(&doc! { "_id": id }).unwrap()),
        meta: None,
    }
}

const BETWEEN: i64 = 3;

/// A standing life of `shop.orders` made after two drops, at S1 and S2 above it: more than a chunk of records at or
/// below S1, three between S1 and S2, and one above both. Returns `(engine, dir, S1, S2)`.
fn records_under_two_stamps() -> (Engine, tempfile::TempDir, Stamp, Stamp) {
    let (b, db) = engine();
    let coll = b.create_collection("shop", "orders").unwrap();
    b.insert(&coll, doc! { "_id": 900_000 }).unwrap();
    let at = |before_ms: u64, logical: i64| {
        let hlc = Hlc::new(coll.created.wall_ms - before_ms, u16::try_from(logical).unwrap());
        Stamp::new(hlc, another_node(), Epoch::ZERO)
    };
    let old = (SWEEP_CHUNK + 17) as i64;
    let mut entries: Vec<OplogEntry> = (0..old).map(|i| remote_insert(at(30, i), i)).collect();
    entries.extend((0..BETWEEN).map(|i| remote_insert(at(15, i), 500_000 + i)));
    b.apply_batch(&entries).unwrap();
    assert_eq!(records(&b, "orders"), (old + BETWEEN + 1) as u64, "premise: all taken in");
    let (s1, s2) = (at(20, 0), at(10, 0));
    assert!(s2.hlc < coll.created, "premise: the life owes a sweep at either");
    (b, db, s1, s2)
}

#[test]
fn a_lower_sweep_run_after_a_stopped_higher_one_finishes_both() {
    let (b, dir, s1, s2) = records_under_two_stamps();
    let asked = Cell::new(0);
    let stop_before_the_second_chunk = || {
        asked.set(asked.get() + 1);
        match asked.get() {
            1 => Ok(()),
            _ => Err(crate::StorageError::Stopping(crate::StopReason::Shutdown)),
        }
    };
    let stopped = b.sweep_late_drop_until("shop", "orders", s2, &stop_before_the_second_chunk);
    assert!(matches!(stopped, Err(crate::StorageError::Stopping(_))), "premise: the stop");
    assert_eq!(floor_of_row(&b, "orders"), None, "premise: no floor yet");
    assert_eq!(records(&b, "orders"), 17 + BETWEEN as u64 + 1, "premise: one chunk went");
    b.sweep_late_drop_until("shop", "orders", s1, &|| Ok(())).unwrap();
    assert_eq!(
        (records(&b, "orders"), floor_of_row(&b, "orders"), marker_of(&b, "orders")),
        (1, Some(s2.hlc), None),
        "CLAIM: the lower call runs at what is owed, and finishes the higher sweep before it returns"
    );
    b.close().expect("premise: a clean close");
    let b = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    b.reconcile_late_drops().unwrap();
    assert_eq!(
        (records(&b, "orders"), floor_of_row(&b, "orders"), marker_of(&b, "orders")),
        (1, Some(s2.hlc), None),
        "CLAIM: nothing at or below the higher stamp is left, it is the floor, and nothing is owed"
    );
}

#[test]
fn a_lower_sweep_leaves_a_higher_marker_standing() {
    let (b, dir, s1, s2) = records_under_two_stamps();
    let b = Arc::new(b);
    let hooked = Arc::clone(&b);
    crate::late_drop::hooks::run_after_the_next_chunk(move || plant_marker(&hooked, "orders", s2));
    b.sweep_late_drop_until("shop", "orders", s1, &|| Ok(())).unwrap();
    assert_eq!(
        (floor_of_row(&b, "orders"), records(&b, "orders")),
        (Some(s1.hlc), BETWEEN as u64 + 1),
        "premise: the lower sweep ran to its end, and what is between the stamps stands"
    );
    assert_eq!(
        marker_of(&b, "orders"),
        Some(s2),
        "CLAIM: the higher sweep is still owed once the lower one has finished"
    );
    // A record between the floor and what is owed is of the ended life.
    let between =
        Stamp::new(Hlc::new(s1.hlc.wall_ms + 3, 0), NodeId::from_bytes([9; 16]), Epoch::ZERO);
    assert!(s1.hlc < between.hlc && between.hlc <= s2.hlc, "premise: between the two stamps");
    assert!(
        b.version_vector().unwrap().get(between.origin()) < between.hlc,
        "premise: this member does not cover it"
    );
    b.apply_batch(&[remote_insert(between, 700_000)]).unwrap();
    assert!(!has(&b, 700_000), "CLAIM: a record between the floor and what is owed is refused");
    // With the lower drop's record held, which this life's floor already covers.
    b.record_collection_drop(orders_id(), s1).unwrap();
    let b = reopen(b, &dir);
    b.reconcile_late_drops().unwrap();
    assert_eq!(
        (records(&b, "orders"), floor_of_row(&b, "orders"), marker_of(&b, "orders")),
        (1, Some(s2.hlc), None),
        "CLAIM: the next start finishes it"
    );
}

// -- At the sweep's own commits ------------------------------------------------------------------------------

fn stopped() -> crate::StorageError {
    crate::StorageError::Stopping(crate::StopReason::Shutdown)
}

/// Apply C's page to B, where something set ahead of it ends the sweep.
fn the_page_is_stopped(world: &Owing) {
    let mut progress = SnapshotProgress::whole_database();
    let outcome = world.b.apply_snapshot_page(world.c.node_id(), &mut progress, &world.page);
    assert!(matches!(outcome, Err(crate::StorageError::Stopping(_))), "premise: the stop");
}

#[test]
fn a_sweep_records_what_it_owes_before_it_removes_anything() {
    let world = a_life_that_owes_a_long_sweep(true);
    crate::late_drop::hooks::run_after_the_next_marker_commit(|| Err(stopped()));
    the_page_is_stopped(&world);
    assert_eq!(
        (records(&world.b, "orders"), floor_of_row(&world.b, "orders")),
        ((SWEEP_CHUNK * 2 + 17) as u64, None),
        "premise: nothing is removed yet"
    );
    assert_eq!(
        marker_of(&world.b, "orders"),
        Some(world.dropped),
        "CLAIM: the row says what is owed before the sweep removes anything"
    );
    let b = reopen(world.b, &world.dir);
    b.reconcile_late_drops().unwrap();
    assert_eq!(
        (records(&b, "orders"), floor_of_row(&b, "orders"), marker_of(&b, "orders")),
        (0, Some(world.dropped.hlc), None),
        "CLAIM: the next start runs the sweep"
    );
}

#[test]
fn a_stop_after_the_first_definition_is_removed_leaves_the_sweep_owed() {
    let world = a_life_that_owes_a_long_sweep_with(true, &["old_a", "old_b"]);
    let held = |b: &Engine| {
        let meta = b.get_collection("shop", "orders").unwrap();
        ["old_a", "old_b"].iter().filter(|name| meta.index(name).is_some()).count()
    };
    assert_eq!(held(&world.b), 2, "premise: B took both");
    crate::late_drop::hooks::run_after_the_next_definition_commit(|| Err(stopped()));
    the_page_is_stopped(&world);
    assert_eq!(
        (held(&world.b), records(&world.b, "orders"), floor_of_row(&world.b, "orders")),
        (1, (SWEEP_CHUNK * 2 + 17) as u64, None),
        "premise: one definition is gone, and nothing else"
    );
    assert_eq!(
        marker_of(&world.b, "orders"),
        Some(world.dropped),
        "CLAIM: the row says what is owed before a definition is removed"
    );
    let b = reopen(world.b, &world.dir);
    b.reconcile_late_drops().unwrap();
    assert_eq!(
        (held(&b), records(&b, "orders"), floor_of_row(&b, "orders"), marker_of(&b, "orders")),
        (0, 0, Some(world.dropped.hlc), None),
        "CLAIM: the next start finishes the sweep, definitions and records"
    );
}

/// What a stream says until it has been quiet for 700 ms or ends: how many entries of `shop.orders` stamped at or below
/// `bound` it sent, and whether it sent document `standing`.
async fn replayed(
    stream: &mut crate::watch::ChangeStream,
    e: &Engine,
    bound: Hlc,
    standing: i64,
) -> (usize, bool) {
    let (mut old, mut delivered) = (0, false);
    while let Ok(Some(event)) =
        tokio::time::timeout(std::time::Duration::from_millis(700), stream.next(e)).await
    {
        let crate::watch::ChangeEvent::Change { entry, .. } = event else { break };
        old += usize::from(entry.collection == orders_id() && entry.stamp.hlc <= bound);
        delivered |= entry.doc_id == Some(DocId::Int64(standing));
    }
    (old, delivered)
}

/// A stream is bounded by what a sweep still owes, as by the floor the sweep will write (ADR-173, ADR-231).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_is_bounded_by_a_sweep_still_owed() {
    use crate::watch::{ChangeEvent, WatchOptions, WatchScope};

    let world = a_life_that_owes_a_long_sweep(false);
    let from_the_start = WatchOptions { resume_after: None, start_at: Some(Hlc::ZERO) };
    // The member's own token for a record of the ended life, taken before it hears of the drop.
    let mut before =
        world.b.watch(WatchScope::Collection(orders_id()), from_the_start.clone()).unwrap();
    let token = loop {
        let event = tokio::time::timeout(std::time::Duration::from_secs(5), before.next(&world.b))
            .await
            .expect("premise: the stream answers")
            .expect("premise: an event");
        let ChangeEvent::Change { entry, token } = event else { panic!("premise: {event:?}") };
        if entry.kind == OpKind::Insert {
            break token;
        }
    };
    drop(before);
    stop_the_page_after_a_chunk(&world, |_| {});
    let dropped = world.dropped;
    let b = reopen(world.b, &world.dir);
    assert_eq!(floor_of_row(&b, "orders"), None, "premise: no floor");
    assert!(marker_of(&b, "orders").is_some(), "premise: the sweep is owed");
    assert_eq!(b.collection_dropped_at(orders_id()).unwrap(), None, "premise: no drop record");
    assert!(token.to_stamp().hlc <= dropped.hlc, "premise: the token is of the ended life");
    assert!(b.arrival_of(&token.to_stamp()).unwrap().is_some(), "premise: its entry is held");
    later();
    let meta = b.get_collection("shop", "orders").unwrap();
    b.insert(&meta, doc! { "_id": 200_000_i64 }).unwrap();

    let resumed = b.watch(
        WatchScope::Collection(orders_id()),
        WatchOptions { resume_after: Some(token), start_at: None },
    );
    let refused =
        matches!(resumed, Err(crate::StorageError::Core(kimmy_core::Error::ResumeTokenExpired)));
    let mut replay = b.watch(WatchScope::Collection(orders_id()), from_the_start).unwrap();
    let (old, standing) = replayed(&mut replay, &b, dropped.hlc, 200_000).await;
    assert_eq!(
        (refused, old, standing),
        (true, 0, true),
        "CLAIM: a token at or below what is owed is refused, and a replay starts above it"
    );
}

#[test]
fn what_a_member_owes_does_not_travel_on_its_pages() {
    let world = a_life_that_owes_a_long_sweep(false);
    stop_the_page_after_a_chunk(&world, |_| {});
    let b = reopen(world.b, &world.dir);
    assert!(marker_of(&b, "orders").is_some(), "CLAIM: the stopped sweep left what it owes");
    let page = b.snapshot_page(None, None).unwrap();
    let state = page
        .collections
        .iter()
        .find(|state| state.db == "shop" && state.name == "orders")
        .expect("premise: the page carries the collection");
    assert_eq!(
        state.incarnation_floor,
        floor_of_row(&b, "orders"),
        "CLAIM: the page names the row's own floor, and none here"
    );
    assert!(
        page.dropped.is_none() && page.dropped_collections.iter().all(|(id, _)| *id != orders_id()),
        "CLAIM: and no drop of the collection"
    );
    let (d, _dd) = engine();
    transfer(&d, &b);
    assert_eq!(
        (floor_of_row(&d, "orders"), marker_of(&d, "orders")),
        (None, None),
        "CLAIM: a member that takes the page holds neither a floor nor a sweep owed"
    );
}

#[test]
fn a_shadow_that_owes_nothing_is_not_marked_with_its_parent() {
    let world = a_life_with_vectors_that_owes_a_sweep();
    let shadow = shadow_name("orders");
    edit_row(&world.b, &shadow, |row| {
        row.insert("incarnation_floor".into(), serde_json::to_value(world.dropped.hlc).unwrap());
    });
    let standing = world.b.get_collection("shop", &shadow).unwrap();
    assert!(
        !crate::late_drop::owes_a_sweep(&standing, world.dropped.hlc),
        "premise: its own floor covers the drop"
    );
    crate::late_drop::hooks::run_after_the_next_marker_commit(|| Err(stopped()));
    let mut progress = SnapshotProgress::whole_database();
    let outcome = world.b.apply_snapshot_page(world.c.node_id(), &mut progress, &world.page);
    assert!(matches!(outcome, Err(crate::StorageError::Stopping(_))), "premise: the stop");
    assert_eq!(
        marker_of(&world.b, "orders"),
        Some(world.dropped),
        "CLAIM: the collection's row says what is owed"
    );
    assert_eq!(marker_of(&world.b, &shadow), None, "CLAIM: the shadow's says nothing");
}

#[test]
fn a_shadow_that_comes_to_owe_when_the_marker_is_raised_is_marked_in_that_commit() {
    let (b, _dir, s1, s2) = records_under_two_stamps();
    let b = Arc::new(b);
    let hooked = Arc::clone(&b);
    let seen = Rc::new(Cell::new(None));
    let record = Rc::clone(&seen);
    // Between two chunks of the sweep at S1: vectors are configured, and a second apply brings S2 and is stopped
    // right after its own commit.
    crate::late_drop::hooks::run_after_the_next_chunk(move || {
        let shadow = shadow_name("orders");
        hooked.configure_vectors("shop", "orders", byo_config()).unwrap();
        let made = hooked.get_collection("shop", &shadow).unwrap();
        assert!(crate::late_drop::owes_a_sweep(&made, s2.hlc), "premise: the shadow owes at S2");
        assert_eq!(marker_of(&hooked, &shadow), None, "premise: and is not marked");
        crate::late_drop::hooks::run_after_the_next_marker_commit(|| Err(stopped()));
        let raised = hooked.sweep_late_drop("shop", "orders", s2);
        assert!(matches!(raised, Err(crate::StorageError::Stopping(_))), "premise: the stop");
        record.set(Some((marker_of(&hooked, "orders"), marker_of(&hooked, &shadow))));
    });
    b.sweep_late_drop_until("shop", "orders", s1, &|| Ok(())).unwrap();
    let (parent, shadow) = seen.get().expect("premise: the second apply ran");
    assert_eq!(parent, Some(s2), "CLAIM: the second apply raises what the collection owes");
    assert_eq!(shadow, Some(s2), "CLAIM: and marks the shadow in the same commit");
}

#[test]
fn a_sweep_covers_what_was_recorded_under_another_stamp_of_its_time() {
    let world = a_life_that_owes_a_long_sweep(false);
    let real = world.dropped;
    assert!(
        Stamp::new(real.hlc, no_origin(), Epoch::ZERO) < real,
        "premise: the drop's own stamp sorts above the one built from its time"
    );
    let hooked = Arc::clone(&world.b);
    let seen = Rc::new(Cell::new(None));
    let record = Rc::clone(&seen);
    // Between two chunks of the page's sweep, under the built stamp: a second apply brings the drop's own stamp and
    // is stopped right after its commit. The page's sweep then runs to its end.
    crate::late_drop::hooks::run_after_the_next_chunk(move || {
        crate::late_drop::hooks::run_after_the_next_marker_commit(|| Err(stopped()));
        let raised = hooked.sweep_late_drop("shop", "orders", real);
        assert!(matches!(raised, Err(crate::StorageError::Stopping(_))), "premise: the stop");
        record.set(Some(marker_of(&hooked, "orders")));
    });
    let mut progress = SnapshotProgress::whole_database();
    world.b.apply_snapshot_page(world.c.node_id(), &mut progress, &world.page).unwrap();
    assert_eq!(
        seen.get(),
        Some(Some(real)),
        "CLAIM: the second apply raises what is owed to the drop's own stamp"
    );
    assert_eq!(
        (floor_of_row(&world.b, "orders"), marker_of(&world.b, "orders")),
        (Some(real.hlc), None),
        "CLAIM: the sweep that finishes leaves nothing owed at its time"
    );
    level(&world.b, &world.c);
    for (x, y, who) in
        [(world.b.as_ref(), &world.c, "B asks C"), (&world.c, world.b.as_ref(), "C asks B")]
    {
        let got = digest_of(x, y);
        assert!(
            matches!(got, Some(DigestOutcome::Compared { .. })),
            "CLAIM: the digest compares it, {who}: {got:?}"
        );
        let got = definitions_of(x, y);
        assert!(
            matches!(got, Some(DefinitionOutcome::Compared { .. })),
            "CLAIM: the definition digest compares it, {who}: {got:?}"
        );
    }
}

#[test]
fn what_is_recorded_as_owed_is_never_lowered() {
    let (b, _dir, s1, s2) = records_under_two_stamps();
    let b = Arc::new(b);
    let hooked = Arc::clone(&b);
    // Another apply records S2 after the sweep at S1 has begun and before it records its own.
    crate::late_drop::hooks::run_before_the_next_marker(move || {
        plant_marker(&hooked, "orders", s2)
    });
    b.sweep_late_drop_until("shop", "orders", s1, &|| Ok(())).unwrap();
    // Either is safe: the sweep keeps to S1 and S2 stays owed, or it takes S2 up under its writer and finishes it.
    let got = (floor_of_row(&b, "orders"), marker_of(&b, "orders"), records(&b, "orders"));
    let kept_to_its_own = (Some(s1.hlc), Some(s2), BETWEEN as u64 + 1);
    let took_up_the_higher = (Some(s2.hlc), None, 1);
    assert!(
        got == kept_to_its_own || got == took_up_the_higher,
        "CLAIM: what was recorded above the sweep is neither lowered nor lost: {got:?}"
    );
}

#[test]
fn a_lower_sweep_stopped_midway_leaves_the_higher_stamp_recorded() {
    let (b, _dir, s1, s2) = records_under_two_stamps();
    plant_marker(&b, "orders", s2);
    let removed_to = |b: &Engine| {
        let row = b.digest_row(orders_id()).unwrap().expect("premise: a kept row");
        row.bare_max.get(&s2.origin()).copied()
    };
    assert_eq!(removed_to(&b), None, "premise: nothing is removed under either stamp");
    let asked = Cell::new(0);
    let stop_before_the_second_chunk = || {
        asked.set(asked.get() + 1);
        match asked.get() {
            1 => Ok(()),
            _ => Err(stopped()),
        }
    };
    let outcome = b.sweep_late_drop_until("shop", "orders", s1, &stop_before_the_second_chunk);
    assert!(matches!(outcome, Err(crate::StorageError::Stopping(_))), "premise: the stop");
    assert_eq!(
        (records(&b, "orders"), floor_of_row(&b, "orders")),
        (17 + BETWEEN as u64 + 1, None),
        "premise: one chunk went"
    );
    assert_eq!(
        removed_to(&b),
        Some(s2.hlc),
        "CLAIM: the lower call removes under what is recorded"
    );
    assert_eq!(marker_of(&b, "orders"), Some(s2), "CLAIM: and the record is not lowered");
}

#[test]
fn a_start_takes_a_marked_row_at_a_higher_drop_it_holds() {
    let (b, dir, s1, s2) = records_under_two_stamps();
    plant_marker(&b, "orders", s1);
    b.record_collection_drop(orders_id(), s2).unwrap();
    b.close().expect("premise: a clean close");
    let b = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    b.reconcile_late_drops().unwrap();
    assert_eq!(
        (records(&b, "orders"), floor_of_row(&b, "orders"), marker_of(&b, "orders")),
        (1, Some(s2.hlc), None),
        "CLAIM: one reconcile takes a marked row at the higher of what it records and the drop held"
    );
}

#[test]
fn what_a_shadow_is_recorded_as_owing_is_never_lowered() {
    let (b, _dir, s1, s2) = records_under_two_stamps();
    let shadow = shadow_name("orders");
    b.configure_vectors("shop", "orders", byo_config()).unwrap();
    let made = b.get_collection("shop", &shadow).unwrap();
    assert!(crate::late_drop::owes_a_sweep(&made, s2.hlc), "premise: the shadow owes at S2");
    let b = Arc::new(b);
    let hooked = Arc::clone(&b);
    let named = shadow.clone();
    crate::late_drop::hooks::run_before_the_next_marker(move || plant_marker(&hooked, &named, s2));
    b.sweep_late_drop_until("shop", "orders", s1, &|| Ok(())).unwrap();
    assert_eq!(
        (floor_of_row(&b, &shadow), marker_of(&b, &shadow)),
        (Some(s2.hlc), None),
        "CLAIM: the shadow is swept at what it owed, not at the lower stamp of the sweep that marked its parent"
    );
}

#[test]
fn nothing_is_recorded_on_a_row_that_owes_nothing_by_the_time_of_the_writer() {
    let (b, _dir, s1, _s2) = records_under_two_stamps();
    let b = Arc::new(b);
    let hooked = Arc::clone(&b);
    // Another sweep finishes S1 after this one has asked and before it takes the writer.
    crate::late_drop::hooks::run_before_the_next_marker(move || {
        edit_row(&hooked, "orders", |row| {
            row.insert("incarnation_floor".into(), serde_json::to_value(s1.hlc).unwrap());
        });
    });
    b.sweep_late_drop_until("shop", "orders", s1, &|| Ok(())).unwrap();
    assert_eq!(floor_of_row(&b, "orders"), Some(s1.hlc), "premise: the floor covers the stamp");
    assert_eq!(marker_of(&b, "orders"), None, "CLAIM: nothing is recorded as owed");
}

// -- The readers of the floor --------------------------------------------------------------------------------

#[test]
fn a_rewind_below_a_sweep_still_owed_is_refused() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let items = a.create_collection("shop", "orders").unwrap();
    a.insert(&items, doc! { "_id": 1 }).unwrap();
    transfer(&b, &a);
    assert!(
        everything(&b).iter().all(|entry| entry.kind != OpKind::CreateCollection),
        "premise: no creation entry here"
    );
    later();
    let until = Hlc::new(crate::physical_now_ms(), 0);
    later();
    assert_eq!(floor_of_row(&b, "orders"), None, "premise: no floor");
    assert_eq!(b.collection_dropped_at(orders_id()).unwrap(), None, "premise: no record");
    b.rewind_to(until).expect("premise: with nothing owed, the rewind is not refused");
    let owed = Stamp::new(Hlc::new(crate::physical_now_ms(), 0), another_node(), Epoch::ZERO);
    plant_marker(&b, "orders", owed);
    let got = b.rewind_to(until).map(|_| ()).map_err(|e| e.to_string());
    assert!(
        got.as_ref().is_err_and(|e| e.contains("schema change") && e.contains("DropCollection")),
        "CLAIM: a rewind to below a sweep still owed is refused for the drop: {got:?}"
    );
}

#[test]
fn a_converge_page_writes_no_young_row_into_a_life_whose_sweep_is_owed() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    a.create_collection("shop", "orders").unwrap();
    pull(&b, &a);
    later();
    let on_a = a.get_collection("shop", "orders").unwrap();
    a.insert(&on_a, doc! { "_id": 3 }).unwrap();
    let created = b.get_collection("shop", "orders").unwrap().created;
    let owed = Stamp::new(Hlc::new(created.wall_ms - 1, 0), another_node(), Epoch::ZERO);
    plant_marker(&b, "orders", owed);
    assert_eq!(floor_of_row(&b, "orders"), None, "premise: no floor");
    assert_eq!(b.collection_dropped_at(orders_id()).unwrap(), None, "premise: no record");
    let row = a.entries_for_peer(created, 10, WalkScope::Background).unwrap().entries;
    assert!(
        row.iter().any(|e| e.doc_id == Some(DocId::Int64(3)) && e.stamp.hlc > owed.hlc),
        "premise: the row is stamped above what is owed"
    );
    let mut progress =
        SnapshotProgress::of_collection_converging(orders_id(), kimmy_core::VersionVector::new());
    assert_eq!(progress.policy(), SnapshotPolicy::Converge, "premise: a converge pull");
    let (mut created_rows, mut left, mut superseded) = (0, 0, 0);
    while !progress.is_complete() {
        let page = a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        let done = b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
        created_rows += done.created;
        left += done.left;
        superseded += done.superseded;
    }
    assert_eq!(
        (has(&b, 3), created_rows, left, superseded),
        (false, 0, 1, 0),
        "CLAIM: the young row is left: not written, and not counted superseded"
    );
}

fn pull(into: &Engine, from: &Engine) {
    into.apply_batch(&everything(from)).unwrap();
}

#[test]
fn field_state_and_the_join_take_a_sweep_still_owed_as_the_floor() {
    let (b, _db) = engine();
    b.create_collection("shop", "orders").unwrap();
    let owed = Stamp::new(Hlc::new(crate::physical_now_ms(), 0), another_node(), Epoch::ZERO);
    plant_marker(&b, "orders", owed);
    let meta = b.get_collection("shop", "orders").unwrap();
    assert_eq!(meta.incarnation_floor, None, "premise: no floor");
    let txn = b.begin_write(crate::WriterHolder::Ddl).unwrap();
    let floor = {
        let dropped = txn.open_table(tables::COLLECTIONS_DROPPED).unwrap();
        Engine::floor_in(&dropped, &meta).unwrap()
    };
    let passed_on = Engine::read_held(&txn, meta).unwrap().definition_floor;
    txn.abort().unwrap();
    assert_eq!(floor, Some(owed.hlc), "CLAIM: field state is judged by what is owed");
    assert_eq!(passed_on, Some(owed.hlc), "CLAIM: the join passes on what is owed as the floor");
}

#[test]
fn a_page_restores_no_unstamped_index_of_a_life_at_or_below_what_is_owed() {
    let (a, _da) = engine();
    a.create_collection("shop", "orders").unwrap();
    a.create_index("shop", "orders", vec![IndexField::ascending("k")], false, Some("old_k".into()))
        .unwrap();
    let mut page = a.snapshot_page(None, None).unwrap();
    assert!(page.next.is_none(), "premise: one page");
    // No member of this version writes an index with no stamp: the page is made to carry one.
    page.collections[0].indexes[0].created = None;
    later();
    let receiver = || {
        let (b, db) = engine();
        b.create_collection("shop", "orders").unwrap();
        (b, db)
    };
    let restored = |b: &Engine| {
        let mut progress = SnapshotProgress::whole_database();
        b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
        b.get_collection("shop", "orders").unwrap().index("old_k").is_some()
    };
    let (control, _dc) = receiver();
    assert!(restored(&control), "premise: with nothing owed the page restores it");
    let (b, _db) = receiver();
    let created = b.get_collection("shop", "orders").unwrap().created;
    let owed = Stamp::new(Hlc::new(created.wall_ms - 1, 0), another_node(), Epoch::ZERO);
    assert!(
        page.collections[0].created <= owed.hlc && owed.hlc < created,
        "premise: what is owed is above the page's life and below the one that stands"
    );
    plant_marker(&b, "orders", owed);
    assert_eq!(floor_of_row(&b, "orders"), None, "premise: no floor");
    assert!(
        !restored(&b),
        "CLAIM: an unstamped index of a life at or below what is owed is not restored"
    );
}

/// Every product line of this crate that names the row's own floor, by file.
fn direct_reads_of_the_floor() -> Vec<(String, String)> {
    let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut found = Vec::new();
    for entry in std::fs::read_dir(src).unwrap() {
        let path = entry.unwrap().path();
        let file = path.file_name().unwrap().to_str().unwrap().to_string();
        if !file.ends_with(".rs") || file.ends_with("_tests.rs") {
            continue;
        }
        let source = std::fs::read_to_string(&path).unwrap();
        let product = source.split("\n#[cfg(test)]\nmod tests {").next().unwrap();
        for line in product.lines().map(str::trim) {
            if !line.starts_with("//") && line.contains(".incarnation_floor") {
                found.push((file.clone(), line.to_string()));
            }
        }
    }
    found.sort();
    found
}

#[test]
fn the_floor_is_read_directly_only_where_the_list_says() {
    // Everything that refuses by the floor, or asks whether a sweep is owed, reads `floor_in_force`. These read the
    // row's own floor, each for its reason.
    let allowed: &[(&str, &str)] = &[
        // The creation that adopts a page's floor, on a row it has just made: nothing is owed on a new row.
        ("engine.rs", "&& meta.incarnation_floor.is_none_or(|own| own < floor)"),
        ("engine.rs", "meta.incarnation_floor = Some(floor);"),
        // The count repair's lowest place to replay from: what is owed could only raise it.
        ("late_drop.rs", "Ok([Some(standing.created), standing.incarnation_floor, tombstone]"),
        // Whether a sweep is owed by this row: read as a floor, what is owed would say it is done.
        (
            "late_drop.rs",
            "dropped < standing.created && standing.incarnation_floor.is_none_or(|floor| floor < dropped)",
        ),
        // The write of the floor, by the sweep's last chunk.
        ("late_drop.rs", "standing.incarnation_floor = Some(dropped.hlc);"),
        // Whether the sweep a marker records is done, before the pass it owes over the shadow clears the marker: read as
        // a floor in force, the marker itself would say it is.
        (
            "late_drop.rs",
            ".filter(|owed| standing.incarnation_floor.is_some_and(|floor| floor >= owed.hlc))",
        ),
        // Whether a held shadow still has the sweep to its parent's bound ahead of it, and so is to be marked: a marker
        // already on it says nothing of that sweep being done.
        ("late_drop.rs", "if shadow.incarnation_floor.is_none_or(|floor| floor < bound) {"),
        // The one read of both: the floor in force.
        ("meta.rs", "self.incarnation_floor.max(self.sweep_owed.map(|owed| owed.hlc))"),
        // A page's state carries the row's own floor: what a member owes does not travel.
        ("snapshot.rs", "incarnation_floor: meta.incarnation_floor,"),
        // A state that arrived on a page, not a row.
        (
            "snapshot.rs",
            "let Some(floor) = state.incarnation_floor.filter(|floor| hlc_is_named(*floor, versions))",
        ),
        (
            "snapshot.rs",
            "let adopted = state.incarnation_floor.filter(|floor| hlc_is_named(*floor, versions));",
        ),
        ("snapshot.rs", "state.incarnation_floor,"),
        (
            "snapshot.rs",
            "state.incarnation_floor.filter(|floor| hlc_is_named(*floor, &page.versions))",
        ),
        // A stream's own field of that name.
        ("watch.rs", "if let Some((collection, floor)) = self.incarnation_floor"),
    ];
    let mut allowed: Vec<(String, String)> =
        allowed.iter().map(|(file, line)| (file.to_string(), line.to_string())).collect();
    allowed.sort();
    let found = direct_reads_of_the_floor();
    let unlisted: Vec<_> = found.iter().filter(|read| !allowed.contains(read)).collect();
    let gone: Vec<_> = allowed.iter().filter(|read| !found.contains(read)).collect();
    assert!(
        unlisted.is_empty() && gone.is_empty() && found.len() == allowed.len(),
        "CLAIM: the row's own floor is read directly only where the list says.\n\
         unlisted: {unlisted:#?}\ngone: {gone:#?}"
    );
}

// -- A drop of the shadow alone ends nothing of its parent's documents --------------------------------------------

/// The shadow's own sweep runs too for a drop of the shadow alone (vectors turned off with their vectors dropped, on a
/// member whose shadow this one does not hold). A vector of a live document last written before that drop is no
/// history by it, and a client's could not be made again.
#[test]
fn a_drop_of_the_shadow_alone_removes_no_vector_of_a_document_no_drop_ended() {
    let shadow = shadow_name("orders");
    let (a, _da) = engine();
    let (b, _db) = engine();
    let first = a.create_collection("shop", "orders").unwrap();
    a.insert(&first, doc! { "_id": 1, "text": "kept" }).unwrap();
    // The shadow's drop: above the document, below the life B makes of the name and below its shadow.
    later();
    let dropped = a.next_stamp();
    later();
    b.create_collection("shop", "orders").unwrap();
    b.apply_batch(&everything(&a)).unwrap();
    b.configure_vectors("shop", "orders", byo_config()).unwrap();
    let parent = b.get_collection("shop", "orders").unwrap();
    let read = b
        .read_source(&parent, &DocId::Int64(1), &["text".to_string()])
        .unwrap()
        .expect("premise: the document");
    let mut chunk = chunks_of(1, 1);
    chunk[0].source_hlc = read.stamp.hlc;
    chunk[0].source_oldest = read.oldest;
    let on_b = b.get_collection("shop", &shadow).unwrap();
    assert_eq!(b.put_vectors(&on_b, &DocId::Int64(1), &chunk).unwrap(), 1, "premise: stored");
    assert!(read.stamp.hlc < dropped.hlc, "premise: the document is older than the drop");
    for name in ["orders", shadow.as_str()] {
        let standing = b.get_collection("shop", name).unwrap();
        assert!(
            crate::late_drop::owes_a_sweep(&standing, dropped.hlc),
            "premise: {name} was made above the drop"
        );
    }

    b.sweep_after_an_ignored_drop(&on_b, dropped).unwrap();

    assert_eq!(floor_of_row(&b, &shadow), Some(dropped.hlc), "premise: the shadow was swept");
    assert_eq!(
        (has(&b, 1), records(&b, &shadow)),
        (true, 1),
        "CLAIM: the document is there, and so is the client's vector of it"
    );
}

/// Whether a document is left without a vector is asked under the writer, once a document, by every removal. The
/// answer is the same wherever the look ends, so this reads how far it went: **over its own run and one row past it,**
/// with every other document's vectors removed behind it, as a sweep leaves them.
#[test]
fn the_look_for_a_current_chunk_ends_with_the_documents_own_run() {
    const DOCUMENTS: i64 = 50;
    let shadow = shadow_name("orders");
    let (e, _d) = engine();
    let orders = e.create_collection("shop", "orders").unwrap();
    let mut config = byo_config();
    config.provider =
        ProviderConfig::Ollama { model: "m".into(), endpoint: "http://127.0.0.1:1".into() };
    e.configure_vectors("shop", "orders", config).unwrap();
    let standing = e.get_collection("shop", &shadow).unwrap();
    for id in 1..=DOCUMENTS {
        e.insert(&orders, doc! { "_id": id, "text": "t" }).unwrap();
        assert_eq!(e.put_vectors(&standing, &DocId::Int64(id), &chunks_of(id, 1)).unwrap(), 1);
    }
    for id in 2..=DOCUMENTS {
        assert_eq!(e.delete_vectors(&standing, &DocId::Int64(id)).unwrap(), 1, "premise: removed");
    }
    assert_eq!(records(&e, &shadow), 1, "premise: document 1's chunk is the one left");
    let parent = e.get_collection("shop", "orders").unwrap();
    e.clear_vector_rescan(parent.id).unwrap();

    let before = crate::vector_source::run_rows::count();
    let txn = e.begin_write(crate::engine::WriterHolder::Embedding).unwrap();
    e.mark_if_left_without_a_vector_in_txn(&txn, &parent, &DocId::Int64(1)).unwrap();
    txn.commit().unwrap();

    // The chunk is of an earlier version, so the look goes to the end of the run and the document is marked.
    assert!(e.vector_rescan(parent.id).unwrap().is_some(), "premise: no chunk is current");
    assert_eq!(
        crate::vector_source::run_rows::count() - before,
        2,
        "CLAIM: the look reads the document's one chunk and the row that ends its run, and none of the \
         removed chunks after it"
    );
}
