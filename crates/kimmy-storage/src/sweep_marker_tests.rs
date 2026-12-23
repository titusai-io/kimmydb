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
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        // 16 = 4 x 4, the most measured
        let outcome = crate::test_pull::counted(
            &mut pages_applied,
            16,
            into.apply_snapshot_page(from.node_id(), &mut progress, &page).unwrap(),
        );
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
        c.forget_collection_drop_for_test(orders_id()).unwrap();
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
    let plan = x
        .digest_plan(
            &y.witnessed_vector().unwrap(),
            None,
            &std::collections::BTreeSet::new(),
            budget,
        )
        .unwrap();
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

/// A life of a document this member does not hold, for a vector of such a document in a collection that merges by
/// field: a record there names the lives it was made from, and a document that is not held has none to read.
fn a_life_nobody_holds() -> Vec<Stamp> {
    vec![Stamp::new(
        Hlc::new(1, 0),
        kimmy_core::NodeId::from_bytes([9; 16]),
        kimmy_core::Epoch::ZERO,
    )]
}

fn chunks_of(source: i64, n: usize) -> Vec<VectorRecord> {
    (0..n)
        .map(|chunk| VectorRecord {
            source: DocId::Int64(source),
            chunk: u32::try_from(chunk).unwrap(),
            source_hlc: Hlc::new(1, 0),
            source_node: kimmy_core::NodeId::from_bytes([0; 16]),
            source_epoch: kimmy_core::Epoch::ZERO,
            source_lives: Vec::new(),
            marker: false,
            set: Hlc::new(1, 0),
            source_oldest: Some(Hlc::new(1, 0)),
            vector: vec![1.0, 0.0, 0.0, 0.0],
            text: "old".into(),
            config: None,
            text_fp: None,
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
    let from_the_start =
        WatchOptions { resume_after: None, start_at: Some(Hlc::ZERO), ..Default::default() };
    // The member's own token for a record of the ended life, taken before it hears of the drop.
    let mut before =
        world.b.watch(WatchScope::Collection(orders_id()), from_the_start.clone()).unwrap();
    let token = loop {
        let event = tokio::time::timeout(std::time::Duration::from_secs(5), before.next(&world.b))
            .await
            .expect("premise: the stream answers")
            .expect("premise: an event");
        let ChangeEvent::Change { entry, token, .. } = event else { panic!("premise: {event:?}") };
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
        WatchOptions { resume_after: Some(token), start_at: None, ..Default::default() },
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
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        let done = crate::test_pull::counted(
            &mut pages_applied,
            8,
            b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap(),
        );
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
    let floor = Engine::floor_of(&txn, &meta).unwrap();
    let passed_on = Engine::read_held(&txn, meta).unwrap().definition_floor;
    txn.abort().unwrap();
    assert_eq!(
        floor,
        Some(crate::ended_marks::Floor::At(owed.hlc)),
        "CLAIM: field state is judged by what is owed"
    );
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
        ("snapshot.rs", "[state.merge_policy_at, state.incarnation_floor, state.definition_floor]"),
        (
            "snapshot.rs",
            "state.incarnation_floor.filter(|floor| hlc_is_named(*floor, &page.versions))",
        ),
        (
            "snapshot.rs",
            "let shadow_kept_above_floor = state.incarnation_floor.is_some_and(|floor| {",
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
    chunk[0].source_lives = read.lives.clone();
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
        let mut chunk = chunks_of(id, 1);
        chunk[0].source_hlc =
            e.document_stamp(&orders, &DocId::Int64(id)).unwrap().expect("premise").hlc;
        assert_eq!(e.put_vectors(&standing, &DocId::Int64(id), &chunk).unwrap(), 1);
    }
    for id in 2..=DOCUMENTS {
        let chunk =
            kimmy_core::VectorRecord::id(&kimmy_core::ChunkSource::from(&DocId::Int64(id)), 0);
        assert!(e.delete(&standing, &chunk).unwrap(), "premise: removed");
    }
    assert_eq!(records(&e, &shadow), 1, "premise: document 1's chunk is the one left");
    let parent = e.get_collection("shop", "orders").unwrap();
    e.clear_vector_rescan(parent.id).unwrap();

    let before = crate::vector_source::run_rows::count();
    let txn = e.begin_write(crate::engine::WriterHolder::Embedding).unwrap();
    e.mark_if_left_without_a_vector_in_txn(&txn, &parent, &DocId::Int64(1)).unwrap();
    txn.commit().unwrap();

    // The chunk is of the stored version, so the set is current: it is read whole, to the end of its run, and nothing is
    // marked.
    assert_eq!(e.vector_rescan(parent.id).unwrap(), None, "premise: the set is current");
    assert_eq!(
        crate::vector_source::run_rows::count() - before,
        2,
        "CLAIM: the look reads the document's one chunk and the row that ends its run, and none of the \
         removed chunks after it"
    );
}

// -- The door's two facts are of one moment ---------------------------------------------------------------------

/// This member holds the vector collection of `shop.orders` with no collection of its own, a chunk of the dropped
/// life's in it, and has then heard that life's drop.
///
/// A PLANTED ARRIVAL: the vector collection is made on the engine; in the product it arrives ahead of its collection
/// (ADR-178).
fn a_held_vector_collection_whose_drop_was_heard() -> (Arc<Engine>, tempfile::TempDir) {
    let shadow = shadow_name("orders");
    let (a, _da) = engine();
    let (m, dm) = engine();
    let first = a.create_collection("shop", "orders").unwrap();
    a.insert(&first, doc! { "_id": 1 }).unwrap();
    later();
    a.drop_collection("shop", "orders").unwrap();
    let the_drop = everything(&a)
        .into_iter()
        .find(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .expect("premise: the drop's entry");
    later();
    let held = m.create_system_collection("shop", &shadow).unwrap();
    assert_eq!(m.put_vectors(&held, &DocId::Int64(1), &chunks_of(1, 1)).unwrap(), 1, "premise");
    later();
    m.apply_batch(std::slice::from_ref(&the_drop)).unwrap();
    assert!(m.get_collection("shop", "orders").is_err(), "premise: no collection");
    assert_eq!(records(&m, &shadow), 1, "premise: the chunk is held");
    (Arc::new(m), dm)
}

/// Make `shop.orders` over the held vector collection with the walks stopped: the walk is left owed.
fn make_the_collection_with_the_walk_held(m: &Engine) {
    m.stop_walks();
    let made = m.create_collection("shop", "orders");
    assert!(matches!(made, Err(crate::StorageError::Stopping(_))), "premise: held: {made:?}");
}

fn walk_owed(m: &Engine) -> bool {
    m.get_collection("shop", &shadow_name("orders")).unwrap().source_walk_owed.is_some()
}

/// The walk is owed at the door's first read. Before its second the collection is dropped, which takes the vector
/// collection's row and the mark with it, and a vector collection of the name stands alone. Read apart, the collection
/// first, it finds the collection standing and then a row with no mark, and admits a state no one moment had.
#[test]
fn a_collection_dropped_between_the_doors_reads_does_not_open_the_door() {
    let shadow = shadow_name("orders");
    let (m, _dm) = a_held_vector_collection_whose_drop_was_heard();
    make_the_collection_with_the_walk_held(&m);
    assert!(walk_owed(&m), "premise: the walk is owed, the collection standing");
    let fired = Rc::new(Cell::new(false));
    let (seen, seam) = (Rc::clone(&fired), Arc::clone(&m));
    crate::vector_source::door_seam::run_between_the_next_reads(move || {
        seam.lift_stops_for_test();
        seam.drop_collection("shop", "orders").unwrap();
        seam.finish_purges_now().unwrap();
        seam.create_system_collection("shop", &shadow_name("orders")).unwrap();
        seen.set(true);
    });
    let unsettled = m.vector_shadow_is_unsettled("shop", &shadow).unwrap();
    assert!(fired.get(), "premise: the seam fired");
    assert!(m.get_collection("shop", "orders").is_err(), "premise: no collection now");
    assert!(!walk_owed(&m), "premise: and a vector collection with no mark stands");
    assert!(unsettled, "CLAIM: the door does not open");
}

/// No collection stands at the door's first read, and the row has no mark because there is none. Before its second the
/// collection is made, its commit writing the mark. Read apart, the row first, it finds no mark and then a collection,
/// over a chunk the walk has not reached.
#[test]
fn a_collection_made_between_the_doors_reads_does_not_open_the_door() {
    let shadow = shadow_name("orders");
    let (m, _dm) = a_held_vector_collection_whose_drop_was_heard();
    assert!(!walk_owed(&m), "premise: nothing says a walk is owed");
    let fired = Rc::new(Cell::new(false));
    let (seen, seam) = (Rc::clone(&fired), Arc::clone(&m));
    crate::vector_source::door_seam::run_between_the_next_reads(move || {
        make_the_collection_with_the_walk_held(&seam);
        seen.set(true);
    });
    let unsettled = m.vector_shadow_is_unsettled("shop", &shadow).unwrap();
    assert!(fired.get(), "premise: the seam fired");
    assert!(m.get_collection("shop", "orders").is_ok(), "premise: the collection stands now");
    assert!(walk_owed(&m), "premise: and the walk is owed");
    assert_eq!(records(&m, &shadow), 1, "premise: the chunk is still held");
    assert!(unsettled, "CLAIM: the door does not open");
}

// -- The commit that thins a document takes the vector held of it (item 10) ---------------------------------------

/// The last of the documents A writes: more than one commit of a sweep.
const LAST_THINNED: i64 = SWEEP_CHUNK as i64 + 17;
/// A document id outside the world: A writes documents 1 to [`LAST_THINNED`].
const STRAY: i64 = LAST_THINNED + 1;

/// B made `shop.orders`, a `field` collection with vectors under `config`, after A's drop of the name, has taken A's
/// documents and has not heard the drop. Documents 1 and 3 have a field written on B after the drop, so B's sweep thins
/// them and keeps them; document 2 it removes. B holds a vector of documents 1 and 2 and of the last document, each made
/// from the text A wrote, and one of document 3 made from B's own field. B's sweep is then stopped right after its first
/// commit, which is the one that thins documents 1 and 3 and removes document 2. **It also holds a vector made from the
/// text A wrote under a document it does not hold,** which no commit of its parent's sweep takes.
///
/// Returns B, with the premises at the stop asserted: **the pass over the vectors has not run,** which the last
/// document's vector shows, being of a document that commit did not touch.
fn stopped_after_the_commit_that_thins(config: VectorConfig) -> (Arc<Engine>, tempfile::TempDir) {
    let shadow = shadow_name("orders");
    let (a, _da) = engine();
    let (b, db) = engine();
    let first = a
        .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    for id in 1..=LAST_THINNED {
        a.insert(&first, doc! { "_id": id, "text": "old" }).unwrap();
    }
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
    b.create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    b.configure_vectors("shop", "orders", config).unwrap();
    b.apply_batch(&before_the_drop).unwrap();
    let parent = b.get_collection("shop", "orders").unwrap();
    later();
    for id in [1, 3] {
        b.replace(&parent, &DocId::Int64(id), doc! { "text": "old", "note": "kept" }, false)
            .unwrap();
    }
    let standing = b.get_collection("shop", &shadow).unwrap();
    for (id, field) in [(1, "text"), (2, "text"), (LAST_THINNED, "text"), (3, "note")] {
        let read = b
            .read_source(&parent, &DocId::Int64(id), &[field.to_string()])
            .unwrap()
            .expect("premise: the document");
        assert_eq!(
            read.oldest.map(|oldest| oldest <= dropped.hlc),
            Some(field == "text"),
            "premise: its text is from before the drop, and B's field after it: {read:?}"
        );
        let mut chunk = chunks_of(id, 1);
        chunk[0].source_hlc = read.stamp.hlc;
        chunk[0].source_oldest = read.oldest;
        chunk[0].source_lives = read.lives.clone();
        assert_eq!(b.put_vectors(&standing, &DocId::Int64(id), &chunk).unwrap(), 1, "premise");
    }
    assert_eq!(
        b.get(&parent, &DocId::Int64(STRAY)).unwrap(),
        None,
        "premise: B holds no such document"
    );
    let mut strays = chunks_of(STRAY, 1);
    strays[0].source_oldest = Some(dropped.hlc);
    strays[0].source_lives = a_life_nobody_holds();
    assert_eq!(
        b.put_vectors(&standing, &DocId::Int64(STRAY), &strays).unwrap(),
        1,
        "premise: B holds a vector of a document it does not have"
    );
    assert!(crate::late_drop::owes_a_sweep(&parent, dropped.hlc), "premise: B owes the sweep");
    b.clear_vector_rescan(parent.id).unwrap();
    assert_eq!(b.vector_rescan(parent.id).unwrap(), None, "premise: no mark");

    let b = Arc::new(b);
    let stopper = Arc::clone(&b);
    crate::late_drop::hooks::run_after_the_next_chunk(move || stopper.stop_walks());
    let outcome = b.apply_batch(std::slice::from_ref(&the_drop));
    assert!(matches!(outcome, Err(crate::StorageError::Stopping(_))), "premise: the stop");

    let parent = b.get_collection("shop", "orders").unwrap();
    assert_eq!(
        b.get(&parent, &DocId::Int64(1)).unwrap(),
        Some(doc! { "_id": 1_i64, "note": "kept" }),
        "premise: document 1 is thinned and kept"
    );
    assert_eq!(b.get(&parent, &DocId::Int64(2)).unwrap(), None, "premise: document 2 is removed");
    assert_eq!(
        b.get(&parent, &DocId::Int64(3)).unwrap(),
        Some(doc! { "_id": 3_i64, "note": "kept" }),
        "premise: document 3 is thinned and kept"
    );
    assert_eq!(vectors_held_of(&b, LAST_THINNED), 1, "premise: the pass has not run");
    (b, db)
}

fn vectors_held_of(e: &Engine, id: i64) -> usize {
    let shadow = e.get_collection("shop", &shadow_name("orders")).unwrap();
    e.get_vectors(&shadow, &DocId::Int64(id)).unwrap().len()
}

#[test]
fn the_commit_that_thins_a_document_takes_its_vector_and_marks_it_to_be_made_again() {
    // Two embedded fields: a thinned document keeps its note, so it has text to be embedded again. A document left
    // with none, and no chunk, needs no mark.
    let (b, _db) = stopped_after_the_commit_that_thins(server_config());
    let parent = b.get_collection("shop", "orders").unwrap();
    let held = [1, 2, 3].map(|id| vectors_held_of(&b, id));
    assert_eq!(
        (held, b.vector_rescan(parent.id).unwrap().is_some()),
        ([0, 0, 1], true),
        "CLAIM: no vector of removed text is held, of the thinned document or the removed one, the vector made from \
         what came after the drop stays, and the collection is marked to be scanned"
    );
}

#[test]
fn the_commit_that_thins_a_document_takes_a_clients_vector_and_counts_it() {
    let (b, _db) = stopped_after_the_commit_that_thins(byo_config());
    let held = [1, 2, 3].map(|id| vectors_held_of(&b, id));
    assert_eq!(
        (held, b.client_vectors_removed()),
        ([0, 0, 1], 1),
        "CLAIM: no vector of removed text is held and the one made from what came after the drop stays, and one \
         document is counted: the one kept that lost its vector, not the removed one nor the one that keeps its own"
    );
}

// -- A pass that did not finish is finished by running the drop again ---------------------------------------------

/// The records are swept and the floor taken, and the run is then stopped, ahead of the pass over the vectors. The
/// collection still records what it owes, and while it does it stays out of comparisons and repairs. Running the drop
/// again finishes it, with no restart.
#[test]
fn running_the_drop_again_finishes_a_pass_that_was_stopped() {
    let (b, _db) = stopped_after_the_commit_that_thins(byo_config());
    b.lift_stops_for_test();
    let dropped = b.collection_dropped_at(orders_id()).unwrap().expect("premise: the record");
    let stopped_once_swept = || match floor_of_row(&b, "orders") {
        Some(floor) if floor >= dropped.hlc => {
            Err(crate::StorageError::Stopping(crate::StopReason::Shutdown))
        }
        _ => Ok(()),
    };
    let first = b.sweep_late_drop_until("shop", "orders", dropped, &stopped_once_swept);
    assert!(matches!(first, Err(crate::StorageError::Stopping(_))), "premise: {first:?}");
    let owes = || b.get_collection("shop", "orders").unwrap().sweep_owed.is_some();
    assert!(
        floor_of_row(&b, "orders").is_some_and(|floor| floor >= dropped.hlc) && owes(),
        "premise: the records are swept and the pass is owed"
    );
    assert_eq!(vectors_held_of(&b, STRAY), 1, "premise: and the stray vector is still held");
    b.sweep_late_drop("shop", "orders", dropped).unwrap();
    let vectors = shadow_name("orders");
    let shadow = b.get_collection("shop", &vectors).unwrap();
    assert_eq!(
        (
            vectors_held_of(&b, STRAY),
            owes(),
            shadow.sweep_owed.is_some(),
            floor_of_row(&b, &vectors).is_some_and(|floor| floor >= dropped.hlc),
        ),
        (0, false, false, true),
        "CLAIM: the stray vector is gone, neither the collection nor its vector collection owes anything, and the \
         vector collection has the floor"
    );
}

// -- Who asks whether a vector was made from what a drop ended ----------------------------------------------------

/// Every product line of this crate that asks it, by file.
fn calls_of_the_source_test() -> Vec<(String, String)> {
    let asks = [
        "source_is_history(",
        "chunk_record_is_history(",
        "refuses_chunk_of_history",
        "classify_shadow_record(",
        "classify_vector_body(",
        "chunks_made_from_history(",
    ];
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
            if !line.starts_with("//")
                && !line.contains("fn ")
                && asks.iter().any(|ask| line.contains(ask))
            {
                found.push((file.clone(), line.to_string()));
            }
        }
    }
    found.sort();
    found
}

/// A vector row is judged by what it was made from on every route that brings or keeps one. A route that stops asking,
/// and a new one that asks, are both seen here.
#[test]
fn a_vectors_source_is_judged_only_where_the_list_says() {
    let allowed: &[(&str, &str)] = &[
        // The local write of a chunk set, and the test it asks.
        ("docs.rs", "Ok(crate::vector_source::source_is_history(oldest, bound))"),
        ("vectors.rs", "if self.chunks_made_from_history(shadow, effective_source)? {"),
        ("vectors.rs", "if crate::vector_source::source_is_history(effective_source, bound) {"),
        ("vectors.rs", "crate::vector_source::chunk_record_is_history(r, bound)"),
        // A held set that is history by the bound is removed first, wherever the order of the sets is asked.
        ("vector_set.rs", "crate::vector_source::chunk_record_is_history(record, bound)"),
        // A rewind's fold and planner: rows made from removed text are struck as history.
        ("rewind.rs", "&& crate::vector_source::chunk_source_is_history("),
        ("vector_rewind.rs", "&& crate::vector_source::source_is_history(row.oldest, bound)"),
        ("vector_rewind.rs", "&& crate::vector_source::source_is_history(row.oldest, bound)"),
        (
            "vector_rewind.rs",
            "&& crate::vector_source::source_is_history(row.record.source_oldest, bound);",
        ),
        // A replicated entry into a standing vector collection.
        ("sync.rs", "&& self.refuses_chunk_of_history(&collection, body)?"),
        // The retention pass over the records held aside (AS-5).
        (
            "vector_aside.rs",
            "if crate::vector_source::chunk_record_is_history(&record, bounds[&shadow_id]) {",
        ),
        // Shadow remake under a standing parent.
        ("remake.rs", "match crate::vector_source::classify_vector_body(body, parent_bound) {"),
        // A page's row, and a converge page's.
        ("snapshot.rs", "&& self.refuses_chunk_of_history_in(&txn, shadow, body)?"),
        ("snapshot.rs", "&& self.refuses_chunk_of_history_in(&txn, shadow, body)?"),
        // The vector collection's own sweep: Rule 1 classification without reading the parent's row.
        (
            "late_drop.rs",
            "match crate::vectors::classify_shadow_record(parents_bound, value.value()) {",
        ),
        ("vectors.rs", "if crate::vector_source::chunk_record_is_history(&record, ended) {"),
        // The parent's sweep, over the vectors held of what it removes or thins, and the source walk.
        ("late_drop.rs", "if chunk_record_is_history(&chunk, Some(dropped.hlc)) {"),
        ("late_drop.rs", "Ok(chunk) if chunk_record_is_history(&chunk, parents_bound) => {"),
        // The helpers for a row with a body, over what is committed and as a writer sees it.
        ("vector_source.rs", "source_is_history(Some(effective), bound)"),
        ("vector_source.rs", "if chunk_record_is_history(&record, bound) {"),
        (
            "vector_source.rs",
            "Ok(chunk_record_is_history(&record, bound_in(txn, collections, &shadow.db, base)?))",
        ),
        (
            "vector_source.rs",
            "let history = chunk_source_is_history(&txn, &collections, shadow, body)?;",
        ),
        ("vector_source.rs", "chunk_source_is_history(txn, &collections, shadow, body)?"),
        // What the embedding worker asks before it sends text.
        (
            "vector_source.rs",
            "Ok(source_is_history(oldest, bound_in(&txn, &collections, &shadow.db, base)?))",
        ),
    ];
    let mut allowed: Vec<(String, String)> =
        allowed.iter().map(|(file, line)| (file.to_string(), line.to_string())).collect();
    allowed.sort();
    assert_eq!(calls_of_the_source_test(), allowed, "CLAIM: who asks is who the list says");
}

// -- A write that takes a place in the log asks for no scan -------------------------------------------------------

/// A vector configuration the server makes vectors under.
fn server_config() -> VectorConfig {
    let mut config = byo_config();
    config.fields = vec!["text".into(), "note".into()];
    config.provider =
        ProviderConfig::Ollama { model: "m".into(), endpoint: "http://127.0.0.1:1".into() };
    config
}

/// What `e`'s log has taken in, in the order it did.
fn arrivals(e: &Engine) -> usize {
    e.read_arrival_from(0, 100_000).unwrap().len()
}

fn document_1(e: &Engine) -> Option<bson::Document> {
    e.get(&e.get_collection("shop", "orders").unwrap(), &DocId::Int64(1)).unwrap()
}

/// An entry the member did not hold, which thins a live document as it is applied, takes a place in the log, and that
/// brings the worker to the document: no mark is written for it.
#[test]
fn a_new_entry_that_thins_a_document_writes_no_mark() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let (w, _dw) = engine();
    let policy = kimmy_core::MergePolicy::Field;
    let first = a.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    a.insert(&first, doc! { "_id": 1_i64, "text": "old" }).unwrap();
    let before_the_drop = everything(&a);
    w.apply_batch(&before_the_drop).unwrap();
    later();
    a.drop_collection("shop", "orders").unwrap();
    let the_drop = everything(&a)
        .into_iter()
        .find(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .expect("premise: the drop's entry");
    later();
    b.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    b.configure_vectors("shop", "orders", server_config()).unwrap();
    b.apply_batch(&before_the_drop).unwrap();
    let parent = b.get_collection("shop", "orders").unwrap();
    later();
    b.replace(&parent, &DocId::Int64(1), doc! { "text": "old", "note": "kept" }, false).unwrap();
    later();
    let theirs = w.get_collection("shop", "orders").unwrap();
    w.replace(&theirs, &DocId::Int64(1), doc! { "text": "old", "tag": "late" }, false).unwrap();
    let late: Vec<OplogEntry> =
        everything(&w).into_iter().filter(|e| e.stamp.node == w.node_id()).collect();
    assert_eq!(late.len(), 1, "premise: one write of the third member's: {late:?}");
    b.stop_walks();
    let heard = b.apply_batch(std::slice::from_ref(&the_drop));
    assert!(matches!(heard, Err(crate::StorageError::Stopping(_))), "premise: {heard:?}");
    b.lift_stops_for_test();
    b.clear_vector_rescan(parent.id).unwrap();
    let held = arrivals(&b);
    b.apply_batch(&late).unwrap();
    assert_eq!(
        document_1(&b),
        Some(doc! { "_id": 1_i64, "note": "kept", "tag": "late" }),
        "premise: the apply thins the document and changes what shows"
    );
    assert!(arrivals(&b) > held, "premise: the log takes the entry in");
    assert_eq!(b.vector_rescan(parent.id).unwrap(), None, "CLAIM: no mark is written");
}

/// The same for an entry that changes nothing of what shows: it is still new to this member, and takes its place.
#[test]
fn a_new_entry_that_does_not_move_the_document_writes_no_mark() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let policy = kimmy_core::MergePolicy::Field;
    let theirs = a.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    a.configure_vectors("shop", "orders", server_config()).unwrap();
    a.insert(&theirs, doc! { "_id": 1_i64, "note": "base" }).unwrap();
    b.apply_batch(&everything(&a)).unwrap();
    let parent = b.get_collection("shop", "orders").unwrap();
    later();
    a.replace(&theirs, &DocId::Int64(1), doc! { "note": "older" }, false).unwrap();
    let older = everything(&a).pop().expect("premise: an entry");
    later();
    b.replace(&parent, &DocId::Int64(1), doc! { "note": "newer" }, false).unwrap();
    b.clear_vector_rescan(parent.id).unwrap();
    let shown = document_1(&b);
    let held = arrivals(&b);
    b.apply_batch(std::slice::from_ref(&older)).unwrap();
    assert_eq!(document_1(&b), shown, "premise: what shows is unchanged");
    assert!(
        b.read_arrival_from(held as u64, 100).unwrap().iter().any(|e| e.stamp == older.stamp),
        "premise: the log takes the entry in"
    );
    assert_eq!(b.vector_rescan(parent.id).unwrap(), None, "CLAIM: no mark is written");
}

// -- The pass over a vector collection that owes no sweep ----------------------------------------------------------

/// The document whose vector only the pass can take. Its chunks sort after those under [`FILLER_VECTORS`].
const THINNED_AHEAD: i64 = 5_000;
/// A document id no member holds, whose chunks fill more than one commit of the pass and sort first.
const FILLER_VECTORS: i64 = 1;

/// M holds `shop.orders`, a `field` collection with vectors under `config`, written to after another member's drop of
/// the name, which M has not heard. Its vector collection is one that was made again after that drop: A turned vectors
/// off with their vectors dropped, and on again, and made a vector of document [`THINNED_AHEAD`], whose text is from
/// before the drop and which has a field written since. So M's vector collection owes the drop nothing.
///
/// M's sweep for the drop is then stopped after its first commit, ahead of that document, an entry M holds thins it,
/// leaving its version as it was, and the stops are lifted. **The sweep run on finds nothing to thin there,** so
/// nothing but the pass can take the vector.
struct ThinnedAhead {
    m: Arc<Engine>,
    dir: tempfile::TempDir,
    dropped: Stamp,
}

fn a_document_thinned_ahead_of_the_sweep(config: VectorConfig) -> ThinnedAhead {
    let vectors = shadow_name("orders");
    let policy = kimmy_core::MergePolicy::Field;
    let (o, _do) = engine();
    let (a, _da) = engine();
    let (m, dm) = engine();
    let first = o.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    o.configure_vectors("shop", "orders", config.clone()).unwrap();
    // Enough documents ahead of the one looked at for more than one commit of the sweep.
    for id in 2..=SWEEP_CHUNK as i64 + 2 {
        o.insert(&first, doc! { "_id": id, "text": "old" }).unwrap();
    }
    o.insert(&first, doc! { "_id": THINNED_AHEAD, "text": "old" }).unwrap();
    let before_the_drop = everything(&o);
    a.apply_batch(&before_the_drop).unwrap();
    later();
    o.drop_collection("shop", "orders").unwrap();
    o.finish_purges_now().unwrap();
    let dropped = o.collection_dropped_at(orders_id()).unwrap().expect("premise: the record");
    let the_drop = everything(&o)
        .into_iter()
        .find(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .expect("premise: the drop's entry");
    later();
    let on_a = a.get_collection("shop", "orders").unwrap();
    let id = DocId::Int64(THINNED_AHEAD);
    a.replace(&on_a, &id, doc! { "text": "old", "note": "kept" }, false).unwrap();
    let the_note = everything(&a).pop().expect("premise: an entry");
    assert_eq!(the_note.doc_id.as_ref(), Some(&id), "premise: A's write of the note");
    later();
    assert!(a.disable_vectors("shop", "orders", true).unwrap(), "premise: off, and dropped");
    a.finish_purges_now().unwrap();
    later();
    a.configure_vectors("shop", "orders", config).unwrap();
    let new_vectors = a.get_collection("shop", &vectors).unwrap();
    let on_a = a.get_collection("shop", "orders").unwrap();
    let read = a.read_source(&on_a, &id, &["text".to_string()]).unwrap().expect("premise");
    assert!(read.oldest.is_some_and(|oldest| oldest <= dropped.hlc), "premise: {read:?}");
    let mut chunk = chunks_of(THINNED_AHEAD, 1);
    chunk[0].source_hlc = read.stamp.hlc;
    chunk[0].source_oldest = read.oldest;
    chunk[0].source_lives = read.lives.clone();
    assert_eq!(a.put_vectors(&new_vectors, &id, &chunk).unwrap(), 1, "premise");
    // The fillers' document is written after the drop, so every member that takes them has heard of its life: a vector
    // of a life a member has not heard of is held aside there (`vector_aside`), and would not fill the collection.
    let fill = DocId::Int64(FILLER_VECTORS);
    a.insert(&on_a, doc! { "_id": FILLER_VECTORS, "text": "filler" }).unwrap();
    let filler_read = a.read_source(&on_a, &fill, &["text".to_string()]).unwrap().expect("premise");
    let mut fillers = chunks_of(FILLER_VECTORS, SHADOW_ROWS);
    for filler in &mut fillers {
        filler.source_hlc = Hlc::new(dropped.hlc.wall_ms + 60_000, 0);
        filler.source_oldest = None;
        filler.source_lives = filler_read.lives.clone();
    }
    assert_eq!(a.put_vectors(&new_vectors, &fill, &fillers).unwrap(), SHADOW_ROWS, "premise");

    m.apply_batch(&before_the_drop).unwrap();
    // A's vector collection is made again over the one it dropped: M's removal of the old one runs between two pulls.
    let mine = everything(&a);
    m.apply_batch(&mine).unwrap();
    m.finish_purges_now().unwrap();
    m.apply_batch(&mine).unwrap();
    let held = m.get_collection("shop", &vectors).unwrap();
    assert_eq!(m.get_vectors(&held, &id).unwrap().len(), 1, "premise: M takes A's vector");

    let m = Arc::new(m);
    let stopper = Arc::clone(&m);
    crate::late_drop::hooks::run_after_the_next_chunk(move || stopper.stop_walks());
    let outcome = m.apply_batch(std::slice::from_ref(&the_drop));
    assert!(matches!(outcome, Err(crate::StorageError::Stopping(_))), "premise: the stop");
    m.lift_stops_for_test();
    let held = m.get_collection("shop", &vectors).unwrap();
    assert!(
        held.sweep_owed.is_none()
            && held.incarnation_floor.is_some_and(|floor| floor >= dropped.hlc),
        "premise: the vector collection has a floor at or above the drop and owes nothing: {held:?}"
    );
    let parent = m.get_collection("shop", "orders").unwrap();
    assert_eq!(
        m.get(&parent, &id).unwrap(),
        Some(doc! { "_id": THINNED_AHEAD, "text": "old", "note": "kept" }),
        "premise: the stopped sweep has not reached the document"
    );
    let version = m.document_stamp(&parent, &id).unwrap();
    m.clear_vector_rescan(parent.id).unwrap();
    m.apply_batch(std::slice::from_ref(&the_note)).unwrap();
    assert_eq!(
        (m.get(&parent, &id).unwrap(), m.document_stamp(&parent, &id).unwrap()),
        (Some(doc! { "_id": THINNED_AHEAD, "note": "kept" }), version),
        "premise: the entry given again thins the document and leaves its version"
    );
    assert_eq!(m.get_vectors(&held, &id).unwrap().len(), 1, "premise: its vector is still held");
    assert_eq!(m.vector_rescan(parent.id).unwrap(), None, "premise: and it reads as current");
    ThinnedAhead { m, dir: dm, dropped }
}

fn vectors_of_the_thinned(e: &Engine) -> usize {
    vectors_held_of(e, THINNED_AHEAD)
}

fn owes_something(e: &Engine) -> (bool, bool, bool) {
    let parent = e.get_collection("shop", "orders").unwrap();
    let vectors = e.get_collection("shop", &shadow_name("orders")).unwrap();
    (parent.sweep_owed.is_some(), vectors.sweep_owed.is_some(), vectors.source_walk_owed.is_some())
}

/// A vector made from removed text is taken by the pass over the vector collection, whether or not that collection
/// owes a sweep, and the removal marks the collection to be scanned.
#[test]
fn a_vector_collection_that_owes_nothing_is_still_walked_by_its_collections_sweep() {
    let world = a_document_thinned_ahead_of_the_sweep(server_config());
    let m = &world.m;
    m.sweep_late_drop("shop", "orders", world.dropped).unwrap();
    let parent = m.get_collection("shop", "orders").unwrap();
    assert_eq!(
        (vectors_of_the_thinned(m), m.vector_rescan(parent.id).unwrap().is_some()),
        (0, true),
        "CLAIM: no vector of the removed text is held, and the collection is marked to be scanned"
    );
    assert_eq!(
        vectors_held_of(m, FILLER_VECTORS),
        SHADOW_ROWS,
        "CLAIM: and what has no oldest cell is not old: those vectors stay"
    );
}

#[test]
fn a_clients_vector_the_pass_takes_is_counted() {
    let world = a_document_thinned_ahead_of_the_sweep(byo_config());
    let m = &world.m;
    let counted = m.client_vectors_removed();
    m.sweep_late_drop("shop", "orders", world.dropped).unwrap();
    assert_eq!(
        (vectors_of_the_thinned(m), m.client_vectors_removed() - counted),
        (0, 1),
        "CLAIM: no vector of the removed text is held, and the removal is counted"
    );
}

/// Run the sweep with `stop`, whatever it comes to, then close the store, open it again and let a start's one
/// reconcile run.
fn stopped_somewhere_then_started_again(
    world: ThinnedAhead,
    stop: impl Fn(&Engine) -> bool,
) -> (Engine, tempfile::TempDir) {
    let ThinnedAhead { m, dir, dropped } = world;
    {
        let ask = || match stop(&m) {
            true => Err(crate::StorageError::Stopping(crate::StopReason::Shutdown)),
            false => Ok(()),
        };
        let _ = m.sweep_late_drop_until("shop", "orders", dropped, &ask);
    }
    drop(Arc::into_inner(m).expect("premise: the one handle to the store"));
    let again = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    again.reconcile_late_drops().unwrap();
    (again, dir)
}

/// Stopped after the pass's first commit's worth of rows, and started again.
#[test]
fn a_stop_inside_the_pass_leaves_it_to_a_start() {
    let world = a_document_thinned_ahead_of_the_sweep(server_config());
    let dropped = world.dropped.hlc;
    // Asked once at the top of each commit's worth of rows: the second time the records are swept is the pass's
    // second.
    let after_swept = std::cell::Cell::new(0);
    let (m, _dir) = stopped_somewhere_then_started_again(world, |m| {
        if floor_of_row(m, "orders").is_some_and(|floor| floor >= dropped) {
            after_swept.set(after_swept.get() + 1);
        }
        after_swept.get() >= 2
    });
    assert_eq!(
        (vectors_of_the_thinned(&m), owes_something(&m)),
        (0, (false, false, false)),
        "CLAIM: no vector of the removed text is held, and nothing is left owed"
    );
}

/// Stopped at anything asked after the collection's record of what it owes is cleared, and started again.
#[test]
fn a_stop_after_the_record_is_cleared_leaves_nothing_of_the_pass_undone() {
    let world = a_document_thinned_ahead_of_the_sweep(server_config());
    let (m, _dir) = stopped_somewhere_then_started_again(world, |m| {
        m.get_collection("shop", "orders").unwrap().sweep_owed.is_none()
    });
    assert_eq!(
        (vectors_of_the_thinned(&m), owes_something(&m)),
        (0, (false, false, false)),
        "CLAIM: no vector of the removed text is held, and nothing is left owed"
    );
}

// -- A vector made from removed text, from a member that has not heard of the drop --------------------------------

/// W holds document 1 of the dropped life, and after the drop, which it has not heard, writes `after` to it and stores
/// a vector of it made from the fields the configuration names. M's life of the name began after the drop, which M has
/// not heard either.
struct FromAMemberBehind {
    m: Engine,
    w: Engine,
    /// What the dropper's members held before the drop.
    before: Vec<OplogEntry>,
    the_drop: OplogEntry,
    /// W's write after the drop, and its vector's write.
    the_write: OplogEntry,
    the_vector: Vec<OplogEntry>,
    _dirs: [tempfile::TempDir; 3],
}

fn from_a_member_behind(old: bson::Document, after: (&str, &str)) -> FromAMemberBehind {
    let policy = kimmy_core::MergePolicy::Field;
    let vectors = shadow_name("orders");
    let (o, d_o) = engine();
    let (m, dm) = engine();
    let (w, dw) = engine();
    let first = o.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    o.configure_vectors("shop", "orders", server_config()).unwrap();
    o.insert(&first, old).unwrap();
    let before = everything(&o);
    w.apply_batch(&before).unwrap();
    later();
    o.drop_collection("shop", "orders").unwrap();
    o.finish_purges_now().unwrap();
    let the_drop = everything(&o)
        .into_iter()
        .find(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .expect("premise: the drop's entry");
    later();
    m.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    m.configure_vectors("shop", "orders", server_config()).unwrap();
    later();
    let on_w = w.get_collection("shop", "orders").unwrap();
    let mut held = w.get(&on_w, &DocId::Int64(1)).unwrap().expect("premise: document 1");
    held.insert(after.0, after.1);
    w.replace(&on_w, &DocId::Int64(1), held, false).unwrap();
    let the_write = everything(&w).pop().expect("premise: an entry");
    assert_eq!(the_write.stamp.node, w.node_id(), "premise: W's own write");
    assert!(the_write.stamp.hlc > the_drop.stamp.hlc, "premise: stamped above the drop");
    let read = w
        .read_source(&on_w, &DocId::Int64(1), &server_config().fields)
        .unwrap()
        .expect("premise: the document");
    let mut chunk = chunks_of(1, 1);
    chunk[0].source_hlc = read.stamp.hlc;
    chunk[0].source_oldest = read.oldest;
    chunk[0].source_lives = read.lives.clone();
    let shadow = w.get_collection("shop", &vectors).unwrap();
    assert_eq!(w.put_vectors(&shadow, &DocId::Int64(1), &chunk).unwrap(), 1, "premise");
    let shadow_id = CollectionId::derive("shop", &vectors);
    let the_vector: Vec<OplogEntry> = everything(&w)
        .into_iter()
        .filter(|e| {
            e.stamp.node == w.node_id() && e.collection == shadow_id && e.kind.is_document()
        })
        .collect();
    assert_eq!(the_vector.len(), 1, "premise: one entry for the vector: {the_vector:?}");
    FromAMemberBehind { m, w, before, the_drop, the_write, the_vector, _dirs: [d_o, dm, dw] }
}

/// Old text, written to after the drop under another field: what W's vector is made from reaches back past the drop.
fn made_from_the_old_text() -> FromAMemberBehind {
    from_a_member_behind(doc! { "_id": 1_i64, "text": "old" }, ("tag", "after"))
}

/// M takes all W has, its vector too, and then hears the drop.
fn takes_it_all_and_then_hears_the_drop(world: &FromAMemberBehind) {
    let FromAMemberBehind { m, before, the_write, the_vector, the_drop, .. } = world;
    m.apply_batch(before).unwrap();
    m.apply_batch(std::slice::from_ref(the_write)).unwrap();
    m.apply_batch(the_vector).unwrap();
    assert_eq!(vectors_held_of(m, 1), 1, "premise: M takes the vector, having heard of no drop");
    m.apply_batch(std::slice::from_ref(the_drop)).unwrap();
}

/// What the member behind offers again is refused: the vector's key holds the sweep's tombstone, which is stamped below
/// the vector's own write, so nothing but what the vector was made from keeps it out.
#[test]
fn the_same_vector_offered_again_after_the_sweep_is_refused() {
    let world = made_from_the_old_text();
    takes_it_all_and_then_hears_the_drop(&world);
    let m = &world.m;
    let parent = m.get_collection("shop", "orders").unwrap();
    assert_eq!(
        (document_1(m), m.document_stamp(&parent, &DocId::Int64(1)).unwrap().map(|at| at.hlc)),
        (Some(doc! { "_id": 1_i64, "tag": "after" }), Some(world.the_write.stamp.hlc)),
        "premise: the sweep thins the document and leaves its version, which the vector was made at"
    );
    assert_eq!(vectors_held_of(m, 1), 0, "premise: and takes the vector");
    assert!(world.the_vector[0].stamp.hlc > world.the_drop.stamp.hlc, "premise");
    m.apply_batch(&world.the_vector).unwrap();
    assert_eq!(vectors_held_of(m, 1), 0, "CLAIM: it is not taken back");
}

/// The same by a snapshot page of the vector collection.
#[test]
fn the_same_vector_offered_again_by_a_page_is_refused() {
    let world = made_from_the_old_text();
    takes_it_all_and_then_hears_the_drop(&world);
    let m = &world.m;
    assert_eq!(vectors_held_of(m, 1), 0, "premise: the sweep takes the vector");
    let shadow_id = CollectionId::derive("shop", &shadow_name("orders"));
    let mut progress = SnapshotProgress::of_collection(shadow_id);
    let (mut carried, mut superseded) = (0, 0);
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = world.w.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        carried += page.documents.len();
        superseded += crate::test_pull::counted(
            &mut pages_applied,
            8,
            m.apply_snapshot_page(world.w.node_id(), &mut progress, &page).unwrap(),
        )
        .superseded;
    }
    assert!(carried >= 1, "premise: the page carries W's vector");
    assert_eq!(
        (vectors_held_of(m, 1), superseded >= 1),
        (0, true),
        "CLAIM: it is not taken back, and M counts the row superseded"
    );
}

/// The bound first: M has heard the drop before any of the old document arrives, so the document is thinned as it is
/// applied and no sweep rewrites it. W's vector, made from the document as W holds it, is refused.
#[test]
fn a_vector_of_an_unthinned_document_is_refused_where_it_was_thinned_as_it_was_applied() {
    let world = made_from_the_old_text();
    let m = &world.m;
    m.apply_batch(std::slice::from_ref(&world.the_drop)).unwrap();
    m.apply_batch(&world.before).unwrap();
    m.apply_batch(std::slice::from_ref(&world.the_write)).unwrap();
    assert_eq!(
        document_1(m),
        Some(doc! { "_id": 1_i64, "tag": "after" }),
        "premise: the document is applied thinned"
    );
    m.apply_batch(&world.the_vector).unwrap();
    assert_eq!(vectors_held_of(m, 1), 0, "CLAIM: the vector is refused");
}

/// A vector made from the thinned document, at the same version as the refused one, is taken.
#[test]
fn a_vector_made_from_the_thinned_document_at_the_same_version_is_stored() {
    let world = made_from_the_old_text();
    takes_it_all_and_then_hears_the_drop(&world);
    let m = &world.m;
    let parent = m.get_collection("shop", "orders").unwrap();
    let read = m
        .read_source(&parent, &DocId::Int64(1), &["tag".to_string()])
        .unwrap()
        .expect("premise: the document");
    assert_eq!(read.stamp.hlc, world.the_write.stamp.hlc, "premise: the same version");
    let mut chunk = chunks_of(1, 1);
    chunk[0].source_hlc = read.stamp.hlc;
    chunk[0].source_oldest = read.oldest;
    chunk[0].source_lives = read.lives.clone();
    let shadow = m.get_collection("shop", &shadow_name("orders")).unwrap();
    let stored = m.put_vectors(&shadow, &DocId::Int64(1), &chunk).unwrap();
    // What an exact search reads its candidates from.
    let mut served = Vec::new();
    m.for_each_vector(&shadow, WalkScope::Request, |_, record| {
        served.push(record.source_hlc);
        Ok(true)
    })
    .unwrap();
    assert_eq!(
        (stored, vectors_held_of(m, 1), served),
        (1, 1, vec![read.stamp.hlc]),
        "CLAIM: it is stored, and a search reads it"
    );
}

/// The sweep takes a field the vector was never made from: the vector stays, and is taken again when offered again.
#[test]
fn a_thinning_of_a_field_a_vector_never_read_leaves_the_vector() {
    let world = from_a_member_behind(
        doc! { "_id": 1_i64, "other": "old" },
        ("text", "written after the drop"),
    );
    takes_it_all_and_then_hears_the_drop(&world);
    let m = &world.m;
    assert_eq!(
        document_1(m),
        Some(doc! { "_id": 1_i64, "text": "written after the drop" }),
        "premise: the sweep thins the document"
    );
    let after_the_sweep = vectors_held_of(m, 1);
    m.apply_batch(&world.the_vector).unwrap();
    assert_eq!((after_the_sweep, vectors_held_of(m, 1)), (1, 1), "CLAIM: the vector stays");
}

// -- A collection made over a held vector collection that owes the drop nothing ------------------------------------

/// M holds the vector collection of `shop.orders` with no collection of its own: one made again after another member's
/// drop of the name, by a member that had not heard it, with a vector in it made from the text from before the drop,
/// and before that vector many that no floor takes. M has then heard that drop.
///
/// A PLANTED ARRIVAL: M is handed A's writes to the vector collection alone, as when a vector collection arrives ahead
/// of its collection (ADR-178).
struct HeldAhead {
    m: Engine,
    dir: tempfile::TempDir,
}

fn a_held_vector_collection_that_owes_the_drop_nothing() -> HeldAhead {
    let vectors = shadow_name("orders");
    let shadow_id = CollectionId::derive("shop", &vectors);
    let policy = kimmy_core::MergePolicy::Field;
    let (o, _do) = engine();
    let (a, _da) = engine();
    let (m, dm) = engine();
    let first = o.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    o.configure_vectors("shop", "orders", server_config()).unwrap();
    o.insert(&first, doc! { "_id": THINNED_AHEAD, "text": "old" }).unwrap();
    a.apply_batch(&everything(&o)).unwrap();
    later();
    o.drop_collection("shop", "orders").unwrap();
    o.finish_purges_now().unwrap();
    let dropped = o.collection_dropped_at(orders_id()).unwrap().expect("premise: the record");
    let the_drop = everything(&o)
        .into_iter()
        .find(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .expect("premise: the drop's entry");
    later();
    assert!(a.disable_vectors("shop", "orders", true).unwrap(), "premise: off, and dropped");
    a.finish_purges_now().unwrap();
    later();
    a.configure_vectors("shop", "orders", server_config()).unwrap();
    let new_vectors = a.get_collection("shop", &vectors).unwrap();
    let on_a = a.get_collection("shop", "orders").unwrap();
    let id = DocId::Int64(THINNED_AHEAD);
    let read = a.read_source(&on_a, &id, &["text".to_string()]).unwrap().expect("premise");
    assert!(read.oldest.is_some_and(|oldest| oldest <= dropped.hlc), "premise: {read:?}");
    let mut chunk = chunks_of(THINNED_AHEAD, 1);
    chunk[0].source_hlc = read.stamp.hlc;
    chunk[0].source_oldest = read.oldest;
    chunk[0].source_lives = read.lives.clone();
    assert_eq!(a.put_vectors(&new_vectors, &id, &chunk).unwrap(), 1, "premise");
    let mut fillers = chunks_of(FILLER_VECTORS, SHADOW_ROWS);
    for filler in &mut fillers {
        filler.source_hlc = Hlc::new(dropped.hlc.wall_ms + 60_000, 0);
        filler.source_oldest = None;
        filler.source_lives = a_life_nobody_holds();
    }
    let fill = DocId::Int64(FILLER_VECTORS);
    assert_eq!(a.put_vectors(&new_vectors, &fill, &fillers).unwrap(), SHADOW_ROWS, "premise");

    let of_the_vectors: Vec<OplogEntry> = everything(&a)
        .into_iter()
        .filter(|e| e.stamp.node == a.node_id() && e.collection == shadow_id)
        .collect();
    m.apply_batch(&of_the_vectors).unwrap();
    m.apply_batch(std::slice::from_ref(&the_drop)).unwrap();
    assert!(m.get_collection("shop", "orders").is_err(), "premise: M has no collection");
    let held = m.get_collection("shop", &vectors).unwrap();
    assert!(
        held.sweep_owed.is_none()
            && held.source_walk_owed.is_none()
            && held.incarnation_floor.is_some_and(|floor| floor >= dropped.hlc),
        "premise: it has a floor at or above the drop and owes nothing: {held:?}"
    );
    assert_eq!(
        (vectors_held_of(&m, THINNED_AHEAD), vectors_held_of(&m, FILLER_VECTORS)),
        (1, SHADOW_ROWS),
        "premise: M holds the vector of the old text, and the others"
    );
    HeldAhead { m, dir: dm }
}

fn make_orders(m: &Engine) -> crate::Result<crate::CollectionMeta> {
    m.create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
}

/// The claim of every leg: the vector of removed text is gone, nothing is left owed, and the rest stays.
fn claim_the_walk_has_run(m: &Engine) {
    assert_eq!(
        (vectors_held_of(m, THINNED_AHEAD), vectors_held_of(m, FILLER_VECTORS), owes_something(m)),
        (0, SHADOW_ROWS, (false, false, false)),
        "CLAIM: no vector of the removed text is held, the others stay, and nothing is left owed"
    );
}

/// No sweep of any collection takes it: the new collection owes none, and the vector collection owes none. Making the
/// collection walks the vector collection.
#[test]
fn a_collection_made_over_a_held_vector_collection_walks_it() {
    let world = a_held_vector_collection_that_owes_the_drop_nothing();
    make_orders(&world.m).unwrap();
    claim_the_walk_has_run(&world.m);
}

fn started_again(m: Engine, dir: tempfile::TempDir) -> (Engine, tempfile::TempDir) {
    drop(m);
    let again = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    again.reconcile_late_drops().unwrap();
    (again, dir)
}

/// Stopped between the commit that makes the collection and the walk, and started again.
#[test]
fn a_stop_ahead_of_the_walk_leaves_it_to_a_start() {
    let HeldAhead { m, dir } = a_held_vector_collection_that_owes_the_drop_nothing();
    m.stop_walks();
    let made = make_orders(&m);
    assert!(matches!(made, Err(crate::StorageError::Stopping(_))), "premise: the stop: {made:?}");
    let (m, _dir) = started_again(m, dir);
    claim_the_walk_has_run(&m);
}

/// Stopped after the walk's first commit's worth of rows, none of which it takes, and started again.
#[test]
fn a_stop_part_way_through_the_walk_leaves_the_rest_to_a_start() {
    let HeldAhead { m, dir } = a_held_vector_collection_that_owes_the_drop_nothing();
    m.stop_walks();
    let made = make_orders(&m);
    assert!(matches!(made, Err(crate::StorageError::Stopping(_))), "premise: the stop: {made:?}");
    m.lift_stops_for_test();
    let vectors = shadow_name("orders");
    let owed = m
        .get_collection("shop", &vectors)
        .unwrap()
        .source_walk_owed
        .expect("premise: the walk is owed");
    let asked = Cell::new(0);
    let ask = || {
        asked.set(asked.get() + 1);
        match asked.get() {
            1 => Ok(()),
            _ => Err(crate::StorageError::Stopping(crate::StopReason::Shutdown)),
        }
    };
    let walked = m.walk_the_shadows_sources("shop", &vectors, owed, &ask, false);
    assert!(walked.is_err(), "premise: stopped after one commit's worth: {walked:?}");
    let (m, _dir) = started_again(m, dir);
    claim_the_walk_has_run(&m);
}

/// The walk owed is of the latest bound asked for: asking for an earlier one afterwards does not lower it. No order
/// of events in the product is known to ask in that order, so this holds the one function that writes it.
#[test]
fn a_walk_owed_to_a_later_bound_is_not_lowered_to_an_earlier_one() {
    let (e, _d) = engine();
    let orders = e.create_collection("shop", "orders").unwrap();
    e.create_system_collection("shop", &shadow_name("orders")).unwrap();
    let created = orders.created;
    let stamp =
        |ahead: u64| Stamp::new(Hlc::new(created.wall_ms + ahead, 0), another_node(), Epoch::ZERO);
    let (earlier, later) = (stamp(1_000), stamp(2_000));
    edit_row(&e, &shadow_name("orders"), |row| {
        row.insert("source_walk_owed".into(), serde_json::to_value(later).unwrap());
    });
    let mut asking = orders;
    asking.incarnation_floor = Some(earlier.hlc);
    let txn = e.begin_write(crate::WriterHolder::Ddl).unwrap();
    e.owe_a_held_shadow_in_txn(&txn, &asking).unwrap();
    txn.commit().unwrap();
    let held = e.get_collection("shop", &shadow_name("orders")).unwrap().source_walk_owed;
    assert_eq!(held, Some(later), "CLAIM: the later bound stays");
}

/// What a member owes of a walk is its own: it is in no page of the vector collection, a member that takes the page
/// owes none, and it is no part of the collection's definitions.
#[test]
fn a_walk_owed_travels_in_no_page_and_no_digest() {
    let vectors = shadow_name("orders");
    let (a, _da) = engine();
    let (b, _db) = engine();
    a.create_collection("shop", "orders").unwrap();
    a.configure_vectors("shop", "orders", byo_config()).unwrap();
    let before = a.get_collection("shop", &vectors).unwrap();
    let bare = a.snapshot_page(None, None).unwrap();
    let owed = Stamp::new(before.created, another_node(), Epoch::ZERO);
    edit_row(&a, &vectors, |row| {
        row.insert("source_walk_owed".into(), serde_json::to_value(owed).unwrap());
    });
    let owing = a.get_collection("shop", &vectors).unwrap();
    assert_eq!(owing.source_walk_owed, Some(owed), "premise: the sender owes it");
    let page = a.snapshot_page(None, None).unwrap();
    let said = |page: &SnapshotPage| -> Vec<Vec<u8>> {
        page.collections.iter().map(|state| bson::serialize_to_vec(state).unwrap()).collect()
    };
    assert_eq!(said(&page), said(&bare), "CLAIM: the page says of the collections what it said");
    assert_eq!(
        crate::definition_digest::definition_digest(&owing),
        crate::definition_digest::definition_digest(&before),
        "CLAIM: and the definitions' digest is the same"
    );
    b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &page).unwrap();
    let taken = b.get_collection("shop", &vectors).unwrap();
    assert_eq!(taken.source_walk_owed, None, "CLAIM: and the receiver owes nothing");
}

// -- A held row of a live document, made from what the bound ended ------------------------------------------------

/// M is offered a vector of document 1 made from the dropped life's text before it hears of the drop, and holds a
/// document 1 of its own, written since the drop, which no sweep rewrites. The vector names a life M has not heard of,
/// so it is held aside and never stored. M then hears the drop, and its sweep is stopped once the vector collection's own
/// sweep is done, ahead of the pass over it: no row of the removed text is held, and the retention pass collects the
/// record aside, which the drop's bound makes history.
#[test]
fn a_vector_collections_own_sweep_takes_a_row_of_a_live_document_made_from_removed_text() {
    let vectors = shadow_name("orders");
    let world = made_from_the_old_text();
    let (m, the_drop) = (&world.m, &world.the_drop);
    let on_m = m.get_collection("shop", "orders").unwrap();
    m.insert(&on_m, doc! { "_id": 1_i64, "text": "written after the drop" }).unwrap();
    m.apply_batch(&world.the_vector).unwrap();
    // The vector names the life the drop ended, which M never heard of: it holds its own life of document 1. The vector
    // goes aside (`vector_aside`), and is never stored here.
    assert_eq!(
        vectors_held_of(m, 1),
        0,
        "premise: M does not store a vector of a life it has not heard of"
    );
    assert_eq!(m.vector_rows_aside(), 1, "premise: M holds it aside");
    m.stop_walks();
    let heard = m.apply_batch(std::slice::from_ref(the_drop));
    assert!(matches!(heard, Err(crate::StorageError::Stopping(_))), "premise: {heard:?}");
    m.lift_stops_for_test();
    let dropped = m.collection_dropped_at(orders_id()).unwrap().expect("premise: the record");
    let swept = || match floor_of_row(m, &vectors) {
        Some(floor) if floor >= dropped.hlc => {
            Err(crate::StorageError::Stopping(crate::StopReason::Shutdown))
        }
        _ => Ok(()),
    };
    let stopped = m.sweep_late_drop_until("shop", "orders", dropped, &swept);
    assert!(matches!(stopped, Err(crate::StorageError::Stopping(_))), "premise: {stopped:?}");
    let parent = m.get_collection("shop", "orders").unwrap();
    assert_eq!(
        (document_1(m), parent.sweep_owed.is_some()),
        (Some(doc! { "_id": 1_i64, "text": "written after the drop" }), true),
        "premise: the document stands, and the pass is still owed"
    );
    assert_eq!(vectors_held_of(m, 1), 0, "CLAIM: no row of the removed text is held");
    m.collect_garbage_at(
        crate::physical_now_ms(),
        crate::RetentionPolicy::new(365 * 86_400, 365 * 86_400),
    )
    .unwrap();
    assert_eq!(
        m.vector_rows_aside(),
        0,
        "CLAIM: the record aside, made from what the drop ended, is collected"
    );
}

// -- Every writer of a drop record names the vector collection too (ADR-231) --------------------------------------

/// W holds `shop.orders` as `from` has it, makes it take vectors, which `from` never hears of, and stores one of
/// document 1. Returns W and the write of that vector.
fn a_member_whose_vectors_nobody_else_heard_of(
    from: &Engine,
) -> (Engine, tempfile::TempDir, Vec<OplogEntry>) {
    let vectors = shadow_name("orders");
    let shadow_id = CollectionId::derive("shop", &vectors);
    let (w, dw) = engine();
    w.apply_batch(&everything(from)).unwrap();
    w.configure_vectors("shop", "orders", server_config()).unwrap();
    let orders = w.get_collection("shop", "orders").unwrap();
    let one = DocId::Int64(1);
    let read =
        w.read_source(&orders, &one, &["text".to_string()]).unwrap().expect("premise: document 1");
    let mut chunk = chunks_of(1, 1);
    chunk[0].source_hlc = read.stamp.hlc;
    chunk[0].source_oldest = read.oldest;
    chunk[0].source_lives = read.lives.clone();
    let shadow = w.get_collection("shop", &vectors).unwrap();
    assert_eq!(w.put_vectors(&shadow, &one, &chunk).unwrap(), 1, "premise: stored");
    let row: Vec<OplogEntry> = everything(&w)
        .into_iter()
        .filter(|e| {
            e.stamp.node == w.node_id() && e.collection == shadow_id && e.kind.is_document()
        })
        .collect();
    assert_eq!(row.len(), 1, "premise: one write of the vector: {row:?}");
    (w, dw, row)
}

/// `shop.orders` with one document, on the member that will drop it.
fn orders_with_a_document() -> (Engine, tempfile::TempDir) {
    let (a, da) = engine();
    let orders = a.create_collection("shop", "orders").unwrap();
    a.insert(&orders, doc! { "_id": 1_i64, "text": "old" }).unwrap();
    (a, da)
}

/// The drop of `shop.orders` as `a` recorded it, once `a` has dropped it.
fn drops_orders(a: &Engine) -> Stamp {
    later();
    a.drop_collection("shop", "orders").unwrap();
    a.finish_purges_now().unwrap();
    a.collection_dropped_at(orders_id()).unwrap().expect("premise: the record")
}

/// The claim of each of these rows: the member recorded the drop under the vector collection's id, which it holds no
/// collection under; **what is recorded is not what is buried,** so that id is not among those a burial hands to the
/// purger (every burial hands over what it buried, whether or not it sends a notice of it); and a vector of the
/// dropped life offered afterwards is history, so the batch goes on.
fn claim_the_dropped_lifes_vector_is_history(
    x: &Engine,
    buries: bool,
    dropped: Stamp,
    row: &[OplogEntry],
) {
    let vectors = shadow_name("orders");
    assert!(x.get_collection("shop", &vectors).is_err(), "premise: no vector collection here");
    let recorded = x.collection_dropped_at(CollectionId::derive("shop", &vectors)).unwrap();
    let buried = x.queued_purges();
    assert_eq!(
        buried.contains(&orders_id()),
        buries,
        "premise: whether this route buried the collection: {buried:?}"
    );
    assert!(
        !buried.contains(&CollectionId::derive("shop", &vectors)),
        "CLAIM: no burial takes the vector collection this member never held"
    );
    let outcome = x.apply_batch(row).unwrap();
    assert_eq!(
        (recorded, outcome.unknown_collection, outcome.superseded),
        (Some(dropped), 0, 1),
        "CLAIM: the drop is recorded under the vector collection's id, and the vector is history"
    );
}

/// A whole page of `from`'s, **as a sender of the release before sends it:** its list of drops names the collection
/// and not the vector collection it never held. So what the receiver records under that id is its own doing.
fn takes_a_page_that_names_the_collection_alone(x: &Engine, from: &Engine) {
    let vectors = CollectionId::derive("shop", &shadow_name("orders"));
    let mut progress = SnapshotProgress::whole_database();
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let mut page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        page.dropped_collections.retain(|(id, _)| *id != vectors);
        assert!(
            page.dropped_collections.iter().any(|(id, _)| *id == orders_id()),
            "premise: the page carries the collection's drop"
        );
        crate::test_pull::counted(
            &mut pages_applied,
            8,
            x.apply_snapshot_page(from.node_id(), &mut progress, &page).unwrap(),
        );
    }
}

/// The member that drops the whole database records it for a vector collection it never held.
#[test]
fn a_databases_drop_is_recorded_under_the_unheld_vector_collections_id() {
    let (x, _dx) = orders_with_a_document();
    let (_w, _dw, row) = a_member_whose_vectors_nobody_else_heard_of(&x);
    let vectors = CollectionId::derive("shop", &shadow_name("orders"));
    {
        use redb::ReadableDatabase;
        let txn = x.db().begin_read().unwrap();
        let held = crate::register::base_options_of(&txn, vectors).unwrap();
        assert!(held.is_none(), "premise: no options of the vector collection here");
    }
    later();
    assert!(x.drop_database("shop").unwrap());
    let dropped = x.collection_dropped_at(orders_id()).unwrap().expect("premise: the record");
    claim_the_dropped_lifes_vector_is_history(&x, true, dropped, &row);
}

/// A page's drop of a collection that holds a write made since, which is kept.
#[test]
fn a_pages_drop_that_keeps_a_later_write_is_recorded_under_the_vector_collections_id() {
    let (a, _da) = orders_with_a_document();
    let (x, _dx) = engine();
    x.apply_batch(&everything(&a)).unwrap();
    let (_w, _dw, row) = a_member_whose_vectors_nobody_else_heard_of(&a);
    let dropped = drops_orders(&a);
    later();
    let orders = x.get_collection("shop", "orders").unwrap();
    x.insert(&orders, doc! { "_id": 2_i64 }).unwrap();
    takes_a_page_that_names_the_collection_alone(&x, &a);
    let orders = x.get_collection("shop", "orders").expect("premise: the collection is kept");
    assert!(x.get(&orders, &DocId::Int64(2)).unwrap().is_some(), "premise: with the later write");
    claim_the_dropped_lifes_vector_is_history(&x, false, dropped, &row);
}

/// A page's drop of the life before the one standing.
#[test]
fn a_pages_drop_of_an_earlier_life_is_recorded_under_the_vector_collections_id() {
    let (a, _da) = orders_with_a_document();
    let (_w, _dw, row) = a_member_whose_vectors_nobody_else_heard_of(&a);
    let dropped = drops_orders(&a);
    later();
    let (x, _dx) = engine();
    x.create_collection("shop", "orders").unwrap();
    takes_a_page_that_names_the_collection_alone(&x, &a);
    assert!(x.get_collection("shop", "orders").is_ok(), "premise: the newer life stands");
    claim_the_dropped_lifes_vector_is_history(&x, false, dropped, &row);
}

/// A page's drop that removes the collection held.
#[test]
fn a_pages_drop_that_removes_the_collection_is_recorded_under_the_vector_collections_id() {
    let (a, _da) = orders_with_a_document();
    let (x, _dx) = engine();
    x.apply_batch(&everything(&a)).unwrap();
    let (_w, _dw, row) = a_member_whose_vectors_nobody_else_heard_of(&a);
    let dropped = drops_orders(&a);
    takes_a_page_that_names_the_collection_alone(&x, &a);
    assert!(x.get_collection("shop", "orders").is_err(), "premise: the collection is gone");
    claim_the_dropped_lifes_vector_is_history(&x, true, dropped, &row);
}

/// A page of one collection the receiver does not hold, whose sender dropped it: the page names it by the options the
/// sender keeps while it holds the drop's record.
#[test]
fn a_drop_on_a_page_of_an_unheld_collection_is_recorded_under_the_vector_collections_id() {
    let (a, _da) = orders_with_a_document();
    let (_w, _dw, row) = a_member_whose_vectors_nobody_else_heard_of(&a);
    let dropped = drops_orders(&a);
    let (x, _dx) = engine();
    let mut progress = SnapshotProgress::of_collection(orders_id());
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        crate::test_pull::counted(
            &mut pages_applied,
            8,
            x.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap(),
        );
    }
    assert!(x.get_collection("shop", "orders").is_err(), "premise: nothing is held");
    assert_eq!(
        x.collection_dropped_at(orders_id()).unwrap(),
        Some(dropped),
        "premise: the collection's drop is recorded"
    );
    claim_the_dropped_lifes_vector_is_history(&x, false, dropped, &row);
}

// -- A vector collection takes its collection's bound by every route (ADR-231) -----------------------------------

/// Retention can take a record under an id with no rows and keep the collection's, which still has some. Taken here by
/// hand, the one record alone.
fn the_vector_collections_record_is_gone(e: &Engine) {
    let vectors = CollectionId::derive("shop", &shadow_name("orders"));
    assert!(e.collection_dropped_at(vectors).unwrap().is_some(), "premise: it was held");
    e.forget_collection_drop_for_test(vectors).unwrap();
    assert_eq!(e.collection_dropped_at(vectors).unwrap(), None, "premise: nothing under it");
    assert!(e.collection_dropped_at(orders_id()).unwrap().is_some(), "premise: the other stays");
}

/// M takes S's page of the vector collection of `shop.orders`. Returns the floor the page says it has.
fn takes_the_vector_collection_by_a_page(m: &Engine, s: &Engine) -> Option<Hlc> {
    let vectors = CollectionId::derive("shop", &shadow_name("orders"));
    let mut progress = SnapshotProgress::of_collection(vectors);
    let mut said = None;
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = s.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        for state in &page.collections {
            said = state.incarnation_floor;
        }
        crate::test_pull::counted(
            &mut pages_applied,
            8,
            m.apply_snapshot_page(s.node_id(), &mut progress, &page).unwrap(),
        );
    }
    said
}

/// By a page whose word of the vector collection carries no floor, and by one that carries a lower one: the floor is
/// the collection's bound, the greater kept.
fn a_vector_collection_from_a_page_takes_the_bound(the_sender_heard_an_older_drop: bool) {
    let (s, _ds) = engine();
    let older = the_sender_heard_an_older_drop.then(|| {
        let (o, _do) = orders_with_a_document();
        let dropped = drops_orders(&o);
        s.apply_batch(&everything(&o)).unwrap();
        // S makes the name again below: once its own removal is done (ADR-189).
        s.finish_purges_now().unwrap();
        dropped
    });
    later();
    let (a, _da) = orders_with_a_document();
    let dropped = drops_orders(&a);
    later();
    s.create_collection("shop", "orders").unwrap();
    s.configure_vectors("shop", "orders", server_config()).unwrap();
    let (m, _dm) = engine();
    m.create_collection("shop", "orders").unwrap();
    m.apply_batch(&everything(&a)).unwrap();
    assert!(m.collection_dropped_at(orders_id()).unwrap().is_some(), "premise: M has the bound");
    // With a record under the vector collection's own id, the row takes that whatever is asked of its collection.
    the_vector_collections_record_is_gone(&m);
    let said = takes_the_vector_collection_by_a_page(&m, &s);
    assert_eq!(said, older.map(|drop| drop.hlc), "premise: what the page says of its floor");
    assert_eq!(
        floor_of_row(&m, &shadow_name("orders")),
        Some(dropped.hlc),
        "CLAIM: the vector collection's floor is its collection's bound"
    );
}

#[test]
fn a_vector_collection_from_a_page_with_no_floor_takes_its_collections_bound() {
    a_vector_collection_from_a_page_takes_the_bound(false);
}

#[test]
fn a_vector_collection_from_a_page_with_a_lower_floor_takes_its_collections_bound() {
    a_vector_collection_from_a_page_takes_the_bound(true);
}

/// A collection standing with a drop record above its row's floor and no sweep recorded: the record is the bound.
#[test]
fn a_vector_collection_made_beneath_a_drop_record_takes_its_time() {
    let (a, _da) = orders_with_a_document();
    let (m, _dm) = engine();
    let the_drop = {
        drops_orders(&a);
        everything(&a)
            .into_iter()
            .find(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
            .expect("premise: the drop's entry")
    };
    later();
    m.create_collection("shop", "orders").unwrap();
    m.stop_walks();
    let heard = m.apply_batch(std::slice::from_ref(&the_drop));
    assert!(matches!(heard, Err(crate::StorageError::Stopping(_))), "premise: {heard:?}");
    m.lift_stops_for_test();
    let parent = m.get_collection("shop", "orders").unwrap();
    assert_eq!(
        (parent.floor_in_force(), parent.sweep_owed),
        (None, None),
        "premise: the row has no floor and records no sweep"
    );
    the_vector_collections_record_is_gone(&m);
    m.configure_vectors("shop", "orders", server_config()).unwrap();
    assert_eq!(
        floor_of_row(&m, &shadow_name("orders")),
        Some(the_drop.stamp.hlc),
        "CLAIM: the vector collection's floor is the record's time"
    );
}

/// The collection's drop is recorded and no collection stands: a vector collection that arrives takes the record's
/// time, and refuses a vector older than it.
#[test]
fn a_vector_collection_with_only_a_record_of_its_collection_takes_its_time() {
    let (a, _da) = orders_with_a_document();
    let (_w, _dw, row) = a_member_whose_vectors_nobody_else_heard_of(&a);
    let dropped = drops_orders(&a);
    later();
    let (s, _ds) = engine();
    s.create_collection("shop", "orders").unwrap();
    s.configure_vectors("shop", "orders", server_config()).unwrap();
    let (m, _dm) = engine();
    m.apply_batch(&everything(&a)).unwrap();
    assert!(m.get_collection("shop", "orders").is_err(), "premise: no collection");
    the_vector_collections_record_is_gone(&m);
    let said = takes_the_vector_collection_by_a_page(&m, &s);
    assert_eq!(said, None, "premise: the page says no floor");
    let floor = floor_of_row(&m, &shadow_name("orders"));
    m.apply_batch(&row).unwrap();
    assert_eq!(
        (floor, vectors_held_of(&m, 1)),
        (Some(dropped.hlc), 0),
        "CLAIM: the vector collection takes the record's time, and the older vector is refused"
    );
}

// -- The collection after its vector collection (ADR-231) --------------------------------------------------------

/// What O writes of the vector collection of `shop.orders`: its creation and the vector of document 1.
fn of_the_vectors_alone(o: &Engine) -> Vec<OplogEntry> {
    let vectors = CollectionId::derive("shop", &shadow_name("orders"));
    everything(o)
        .into_iter()
        .filter(|e| e.stamp.node == o.node_id() && e.collection == vectors)
        .collect()
}

/// A document id nobody holds, whose vector no drop takes.
const KEPT_VECTOR: i64 = 999;

/// O holds `shop.orders` with vectors and one vector. Where `an_earlier_life` is given, the name had a life before
/// this one, whose drop is returned first.
struct LaterDropped {
    o: Engine,
    earlier: Option<OplogEntry>,
    dropped: Stamp,
    the_drop: OplogEntry,
    /// The vector collection as it stood before the drop.
    vectors: Vec<OplogEntry>,
    _dirs: tempfile::TempDir,
}

fn a_dropped_collection_with_a_vector(an_earlier_life: bool) -> LaterDropped {
    let (o, dir) = engine();
    let drop_entry = |o: &Engine| {
        everything(o)
            .into_iter()
            .rfind(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
            .expect("premise: the drop's entry")
    };
    let earlier = an_earlier_life.then(|| {
        o.create_collection("shop", "orders").unwrap();
        drops_orders(&o);
        let entry = drop_entry(&o);
        later();
        entry
    });
    let orders = o.create_collection("shop", "orders").unwrap();
    o.configure_vectors("shop", "orders", server_config()).unwrap();
    o.insert(&orders, doc! { "_id": 1_i64, "text": "old" }).unwrap();
    let one = DocId::Int64(1);
    let read =
        o.read_source(&orders, &one, &["text".to_string()]).unwrap().expect("premise: doc 1");
    let mut chunk = chunks_of(1, 1);
    chunk[0].source_hlc = read.stamp.hlc;
    chunk[0].source_oldest = read.oldest;
    chunk[0].source_lives = read.lives.clone();
    let shadow = o.get_collection("shop", &shadow_name("orders")).unwrap();
    assert_eq!(o.put_vectors(&shadow, &one, &chunk).unwrap(), 1, "premise");
    let mut vectors = of_the_vectors_alone(&o);
    // What the life before this one had of a vector collection is none.
    vectors.retain(|e| earlier.as_ref().is_none_or(|drop| e.stamp.hlc > drop.stamp.hlc));
    let (w, _dw) = engine();
    w.apply_batch(&everything(&o)).unwrap();
    let dropped = drops_orders(&o);
    let the_drop = drop_entry(&o);
    // **And something no drop takes.** A member that has not heard the drop stores, after it, a vector with no oldest
    // cell under a document nobody holds, made of a version above the drop. Without it the vector collection would be
    // left empty by its sweep with no vectors configured on its collection, and rightly buried.
    later();
    let held_on_w = w.get_collection("shop", &shadow_name("orders")).unwrap();
    let mut stays = chunks_of(KEPT_VECTOR, 1);
    stays[0].source_hlc = Hlc::new(dropped.hlc.wall_ms + 60_000, 0);
    stays[0].source_oldest = None;
    assert_eq!(w.put_vectors(&held_on_w, &DocId::Int64(KEPT_VECTOR), &stays).unwrap(), 1);
    let after_the_drop: Vec<OplogEntry> = of_the_vectors_alone(&w)
        .into_iter()
        .filter(|e| e.kind.is_document() && e.stamp.hlc > dropped.hlc)
        .collect();
    assert_eq!(after_the_drop.len(), 1, "premise: one write of W's after the drop");
    vectors.extend(after_the_drop);
    LaterDropped { o, earlier, dropped, the_drop, vectors, _dirs: dir }
}

/// M is handed the vector collection alone, as when it arrives ahead of its collection (A PLANTED ARRIVAL, ADR-178),
/// and holds it with its vector and no collection.
fn holds_the_vector_collection_ahead(m: &Engine, vectors: &[OplogEntry]) {
    m.apply_batch(vectors).unwrap();
    assert!(m.get_collection("shop", "orders").is_err(), "premise: no collection");
    assert_eq!(
        (vectors_held_of(m, 1), vectors_held_of(m, KEPT_VECTOR)),
        (1, 1),
        "premise: both vectors are held"
    );
}

fn claim_the_old_vector_is_gone(m: &Engine, bound: Hlc) {
    let vectors = shadow_name("orders");
    assert_eq!(
        (
            vectors_held_of(m, 1),
            vectors_held_of(m, KEPT_VECTOR),
            floor_of_row(m, &vectors).is_some_and(|floor| floor >= bound),
            owes_something(m),
        ),
        (0, 1, true, (false, false, false)),
        "CLAIM: nothing of the dropped life is held, what no drop takes stays, the vector collection has the floor, \
         and nothing is left owed"
    );
}

/// The collection arrives by this member's own creation, over the record of its drop, with nothing under the vector
/// collection's id. The held one began before the drop.
#[test]
fn a_collection_made_here_over_an_old_vector_collection_sweeps_it() {
    let world = a_dropped_collection_with_a_vector(false);
    let (m, _dm) = engine();
    holds_the_vector_collection_ahead(&m, &world.vectors);
    m.apply_batch(std::slice::from_ref(&world.the_drop)).unwrap();
    assert_eq!(vectors_held_of(&m, 1), 1, "premise: the drop leaves the held one");
    the_vector_collections_record_is_gone(&m);
    make_orders(&m).unwrap();
    claim_the_old_vector_is_gone(&m, world.dropped.hlc);
}

/// Stopped between the commit that makes the collection and the sweep: that commit has marked the vector collection,
/// and a start finishes it.
#[test]
fn the_commit_that_makes_a_collection_marks_the_old_vector_collection_it_holds() {
    let world = a_dropped_collection_with_a_vector(false);
    let (m, dm) = engine();
    holds_the_vector_collection_ahead(&m, &world.vectors);
    m.apply_batch(std::slice::from_ref(&world.the_drop)).unwrap();
    m.stop_walks();
    let made = make_orders(&m);
    assert!(matches!(made, Err(crate::StorageError::Stopping(_))), "premise: the stop: {made:?}");
    let held = m.get_collection("shop", &shadow_name("orders")).unwrap();
    assert!(
        held.sweep_owed.is_some() && held.created > world.dropped.hlc,
        "CLAIM, at the stop: the vector collection is marked, and re-dated above the drop: {held:?}"
    );
    let (m, _dm) = started_again(m, dm);
    claim_the_old_vector_is_gone(&m, world.dropped.hlc);
}

/// The collection arrives by a page that carries its floor, on a member that has not heard the drop.
fn takes_the_collection_by_a_page_with_the_floor(m: &Engine, world: &LaterDropped) {
    let (s, _ds) = engine();
    // S hears all O did. A name made again over one just dropped waits for S's removal of the old one, which here runs
    // between two pulls.
    let all = everything(&world.o);
    for _ in 0..2 {
        s.apply_batch(&all).unwrap();
        s.finish_purges_now().unwrap();
    }
    assert_eq!(
        s.collection_dropped_at(orders_id()).unwrap(),
        Some(world.dropped),
        "premise: S has heard the drop"
    );
    assert!(s.get_collection("shop", "orders").is_err(), "premise: and holds no collection");
    later();
    make_orders(&s).unwrap();
    let mut progress = SnapshotProgress::of_collection(orders_id());
    let mut floor = None;
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let mut page = s.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        for state in &page.collections {
            floor = floor.max(state.incarnation_floor);
        }
        // The drop reaches M by the collection's floor alone.
        page.dropped = None;
        crate::test_pull::counted(
            &mut pages_applied,
            8,
            m.apply_snapshot_page(s.node_id(), &mut progress, &page).unwrap(),
        );
    }
    assert!(floor.is_some_and(|floor| floor >= world.dropped.hlc), "premise: {floor:?}");
    assert!(m.get_collection("shop", "orders").is_ok(), "premise: the collection stands");
}

#[test]
fn a_collection_from_a_page_with_a_floor_sweeps_the_old_vector_collection() {
    let world = a_dropped_collection_with_a_vector(false);
    let (m, _dm) = engine();
    holds_the_vector_collection_ahead(&m, &world.vectors);
    takes_the_collection_by_a_page_with_the_floor(&m, &world);
    claim_the_old_vector_is_gone(&m, world.dropped.hlc);
}

/// The member holds a record of an older drop of the name, beneath the floor the collection arrives with: what is
/// swept is by the floor.
#[test]
fn the_floor_a_collection_arrives_with_is_swept_to_and_not_an_older_record() {
    let world = a_dropped_collection_with_a_vector(true);
    let (m, _dm) = engine();
    let earlier = world.earlier.clone().expect("premise: an earlier life");
    m.apply_batch(std::slice::from_ref(&earlier)).unwrap();
    holds_the_vector_collection_ahead(&m, &world.vectors);
    assert_eq!(
        m.collection_dropped_at(orders_id()).unwrap(),
        Some(earlier.stamp),
        "premise: M's record is the older drop's"
    );
    takes_the_collection_by_a_page_with_the_floor(&m, &world);
    claim_the_old_vector_is_gone(&m, world.dropped.hlc);
}

// -- A client's vector of a document of its `_id` alone (ADR-231) ---------------------------------------------------

/// `shop.orders`, a `field` collection with a `byo` vector configuration, as O made it with the documents `ids`, each
/// of its `_id` alone, and then dropped it.
struct IdAlone {
    before_the_drop: Vec<OplogEntry>,
    the_drop: OplogEntry,
    dropped: Stamp,
    _o: (Engine, tempfile::TempDir),
}

fn documents_of_their_id_alone_of_a_dropped_life(ids: &[i64]) -> IdAlone {
    let (o, dir) = engine();
    let first = o
        .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    o.configure_vectors("shop", "orders", byo_config()).unwrap();
    for id in ids {
        o.insert(&first, doc! { "_id": *id }).unwrap();
    }
    let before_the_drop = everything(&o);
    later();
    o.drop_collection("shop", "orders").unwrap();
    o.finish_purges_now().unwrap();
    let dropped = o.collection_dropped_at(orders_id()).unwrap().expect("premise: the record");
    let the_drop = everything(&o)
        .into_iter()
        .find(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .expect("premise: the drop's entry");
    IdAlone { before_the_drop, the_drop, dropped, _o: (o, dir) }
}

/// A member that makes the name again without having heard the drop, and takes those documents in. Its vector
/// collection is then swept for a drop of itself alone at that time (run by hand), so that it owes the drop nothing:
/// when the drop arrives, only what the collection's sweep takes with a document, and the pass, can take a vector.
fn a_new_life_holding_them(old: &IdAlone) -> (Engine, tempfile::TempDir) {
    let vectors = shadow_name("orders");
    let (m, dir) = engine();
    later();
    m.create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    m.configure_vectors("shop", "orders", byo_config()).unwrap();
    m.apply_batch(&old.before_the_drop).unwrap();
    let shadow = m.get_collection("shop", &vectors).unwrap();
    m.sweep_after_an_ignored_drop(&shadow, old.dropped).unwrap();
    let shadow = m.get_collection("shop", &vectors).unwrap();
    assert!(
        !crate::late_drop::owes_a_sweep(&shadow, old.dropped.hlc),
        "premise: the vector collection owes the drop nothing: {shadow:?}"
    );
    (m, dir)
}

/// A client's vector of document `id` as the route writes it: made from a read that asks for no path, and carrying
/// what that read gives. How many chunks were stored, and what they carry.
fn a_clients_vector(m: &Engine, id: i64) -> (usize, Option<Hlc>) {
    let parent = m.get_collection("shop", "orders").unwrap();
    let shadow = m.get_collection("shop", &shadow_name("orders")).unwrap();
    let source = DocId::Int64(id);
    let read = m.read_source(&parent, &source, &[]).unwrap().expect("premise: the document");
    let mut chunk = chunks_of(id, 1);
    chunk[0].source_hlc = read.stamp.hlc;
    chunk[0].source_oldest = read.oldest;
    chunk[0].source_lives = read.lives.clone();
    (m.put_vectors(&shadow, &source, &chunk).unwrap(), read.oldest)
}

/// Three vectors a client wrote before the member heard the drop. Document 1, of the dropped life and of its `_id`
/// alone, goes with the sweep and its vector with it. Document 3 was the same and was then given a field, so it stands:
/// its earlier vector goes too, counted as the client's loss. Document 2 was made after the drop and keeps its own.
#[test]
fn the_sweep_takes_a_clients_vector_with_a_document_of_its_id_alone() {
    let old = documents_of_their_id_alone_of_a_dropped_life(&[1, 3]);
    let (m, _dir) = a_new_life_holding_them(&old);
    let parent = m.get_collection("shop", "orders").unwrap();
    m.insert(&parent, doc! { "_id": 2_i64 }).unwrap();
    assert_eq!(
        [1, 2, 3].map(|id| a_clients_vector(&m, id).0),
        [1, 1, 1],
        "premise: stored, the member having heard no drop"
    );
    m.replace(&parent, &DocId::Int64(3), doc! { "tag": "new" }, false).unwrap();
    let counted = m.client_vectors_removed();

    m.apply_batch(std::slice::from_ref(&old.the_drop)).unwrap();

    let parent = m.get_collection("shop", "orders").unwrap();
    assert_eq!(
        [1, 2, 3].map(|id| m.get(&parent, &DocId::Int64(id)).unwrap()),
        [None, Some(doc! { "_id": 2_i64 }), Some(doc! { "_id": 3_i64, "tag": "new" })],
        "premise: the sweep removed document 1, left 2, and kept 3 for its later field"
    );
    assert_eq!(
        ([1, 2, 3].map(|id| vectors_held_of(&m, id)), m.client_vectors_removed() - counted),
        ([0, 1, 0], 1),
        "CLAIM: the vectors of the dropped life are gone, the new document keeps its own, and the one document kept \
         that lost its vector is counted"
    );
    let (stored, carried) = a_clients_vector(&m, 3);
    assert_eq!(
        (stored, carried.is_some_and(|oldest| oldest > old.dropped.hlc), vectors_held_of(&m, 3)),
        (1, true, 1),
        "CLAIM: the kept document's next vector is made from its later field, and is stored and kept"
    );
    m.insert(&parent, doc! { "_id": 1_i64 }).unwrap();
    assert_eq!(
        vectors_held_of(&m, 1),
        0,
        "CLAIM: and a new document under the removed one's `_id` has no vector"
    );
}

/// A member that has not heard the drop takes a client's vector of the old document and sends it to one that has. It
/// carries the stamp of the document's life, so it is refused there; and where it is held, it goes with the document
/// when the drop arrives.
#[test]
fn a_clients_vector_of_a_document_of_its_id_alone_is_refused_where_the_drop_was_heard() {
    let old = documents_of_their_id_alone_of_a_dropped_life(&[1]);
    let (heard, _heard_dir) = a_new_life_holding_them(&old);
    let (behind, _behind_dir) = a_new_life_holding_them(&old);
    heard.apply_batch(std::slice::from_ref(&old.the_drop)).unwrap();
    let parent = heard.get_collection("shop", "orders").unwrap();
    assert_eq!(heard.get(&parent, &DocId::Int64(1)).unwrap(), None, "premise: gone here");
    let (stored, carried) = a_clients_vector(&behind, 1);
    assert_eq!(stored, 1, "premise: stored where the drop was not heard");
    let vectors = CollectionId::derive("shop", &shadow_name("orders"));
    let sent = everything(&behind)
        .into_iter()
        .rfind(|e| e.stamp.node == behind.node_id() && e.collection == vectors)
        .expect("premise: the vector's entry");

    let outcome = heard.apply_batch(std::slice::from_ref(&sent)).unwrap();

    assert_eq!(
        (
            carried.is_some_and(|oldest| oldest <= old.dropped.hlc),
            outcome.superseded,
            vectors_held_of(&heard, 1)
        ),
        (true, 1, 0),
        "CLAIM: it is made from what the drop ended, and is refused and counted where the drop was heard"
    );
    heard.insert(&parent, doc! { "_id": 1_i64 }).unwrap();
    assert_eq!(vectors_held_of(&heard, 1), 0, "CLAIM: a new document under the `_id` has none");

    behind.apply_batch(std::slice::from_ref(&old.the_drop)).unwrap();

    let parent = behind.get_collection("shop", "orders").unwrap();
    assert_eq!(behind.get(&parent, &DocId::Int64(1)).unwrap(), None, "premise: gone there too");
    behind.insert(&parent, doc! { "_id": 1_i64 }).unwrap();
    assert_eq!(
        vectors_held_of(&behind, 1),
        0,
        "CLAIM: and where it was held it went with the document"
    );
}

// -- The writers of the documents table, and what wakes the embedding worker for each ------------------------------

/// **A write that can leave a document's vectors stale wakes the embedding worker, by an entry that takes a new place
/// in this member's log or by the mark.** This holds the LIST of the writers, not the property: a new product call of
/// `put_record` or `put_bare_tombstone` reds it, and is to be added here with what wakes the worker for a row of a
/// collection with vectors (a document) and for a row of a vector collection.
///
/// | Where | A document's row | A vector collection's row |
/// |---|---|---|
/// | `docs.rs`, three local writes; `modify.rs`, one | the write's own entry | this member's own writes of vectors |
/// | `docs.rs`, the replicated apply, policy `document` | its entry, under a newer stamp | **the mark, judged at commit** |
/// | `docs.rs`, a loss record relayed | the held body is kept | the same |
/// | `docs.rs`, the apply under merge policy `field` | a new place, or the mark | no vector collection is `field` |
/// | `late_drop.rs`, the sweep's thinning, its bare tombstone among them | the mark | the same |
/// | `late_drop.rs`, two removals of chunks | not a document | the mark, for this member's own removal |
/// | `snapshot.rs`, a carried delete with no live row under it | no live document is left | no live chunk is removed |
/// | `rewind.rs`, three, with the member stopped | not decided here | not decided here |
/// | `live_count.rs`, one: `put_bare_tombstone` writing through `put_record` | its callers' | its callers' |
/// | `engine.rs`, one: a test seam (`test-hooks` only), a live record over a live one under the document's own stamp | not a product write: no worker is woken | the same |
/// | `docs.rs`, `late_drop.rs`, `engine.rs`: the drop seams (`test-hooks` only, in `lib.rs::drop_seams`), S-floor, S-sweep, S-shadow and S-db | they WRITE NOTHING, so add no call: no worker is woken | the same |
#[test]
fn every_writer_of_the_documents_table_is_listed() {
    let listed: std::collections::BTreeMap<String, usize> = [
        ("docs.rs", 6),
        ("engine.rs", 1),
        ("late_drop.rs", 4),
        ("live_count.rs", 2),
        ("modify.rs", 1),
        ("rewind.rs", 3),
        ("snapshot.rs", 1),
        ("vector_rewind.rs", 1),
    ]
    .into_iter()
    .map(|(file, calls)| (file.to_string(), calls))
    .collect();
    let sources = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut found = std::collections::BTreeMap::new();
    for entry in std::fs::read_dir(sources).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        if !name.ends_with(".rs") || name.ends_with("_tests.rs") {
            continue;
        }
        let text = std::fs::read_to_string(&path).unwrap();
        let calls = text
            .lines()
            .take_while(|line| {
                !line.starts_with("mod tests {") && !line.starts_with("pub(crate) mod tests {")
            })
            .map(str::trim_start)
            .filter(|line| !line.starts_with("//"))
            .filter(|line| {
                ["put_record(", "put_bare_tombstone("]
                    .iter()
                    .any(|call| line.contains(call) && !line.contains(&format!("fn {call}")))
            })
            .count();
        if calls > 0 {
            found.insert(name, calls);
        }
    }
    assert_eq!(found, listed, "CLAIM: these are the writers of the documents table, and no others");
}

// -- A refused row is covered, so it is kept ------------------------------------------------------------------------

/// A vector row refused because it is made from what a drop ended is still covered by the refusing member's vectors: it
/// is kept in that member's log, so that a member behind it can be sent it and judge it by its own bound.
#[test]
fn a_vector_row_refused_as_made_from_removed_text_is_kept_in_the_log() {
    let old = documents_of_their_id_alone_of_a_dropped_life(&[1]);
    let (heard, _heard_dir) = a_new_life_holding_them(&old);
    let (behind, _behind_dir) = a_new_life_holding_them(&old);
    heard.apply_batch(std::slice::from_ref(&old.the_drop)).unwrap();
    let (stored, carried) = a_clients_vector(&behind, 1);
    assert_eq!(stored, 1, "premise: stored where the drop was not heard");
    assert!(
        carried.is_some_and(|oldest| oldest <= old.dropped.hlc),
        "premise: it is made from what the drop ended"
    );
    let vectors = CollectionId::derive("shop", &shadow_name("orders"));
    let sent = everything(&behind)
        .into_iter()
        .rfind(|e| e.stamp.node == behind.node_id() && e.collection == vectors)
        .expect("premise: the vector's entry");

    let outcome = heard.apply_batch(std::slice::from_ref(&sent)).unwrap();

    assert_eq!(
        (outcome.superseded, vectors_held_of(&heard, 1)),
        (1, 0),
        "premise: refused where the drop was heard"
    );
    assert!(
        heard.witnessed_vector().unwrap().get(sent.stamp.origin()) >= sent.stamp.hlc,
        "premise: the refusing member's vector covers the row"
    );
    assert!(heard.has_oplog_entry(&sent.stamp).unwrap(), "CLAIM: the refused row is in its log");
}

/// A refused vector row is kept marked, so no consumer is handed it; and a rewind, whose fold reads other marked entries,
/// does not put this one back. It is made from removed text.
#[test]
fn a_refused_vector_row_is_marked_and_a_rewind_does_not_put_it_back() {
    let old = documents_of_their_id_alone_of_a_dropped_life(&[1]);
    let (heard, _heard_dir) = a_new_life_holding_them(&old);
    let (behind, _behind_dir) = a_new_life_holding_them(&old);
    heard.apply_batch(std::slice::from_ref(&old.the_drop)).unwrap();
    assert_eq!(a_clients_vector(&behind, 1).0, 1, "premise: stored where the drop was not heard");
    let vectors = CollectionId::derive("shop", &shadow_name("orders"));
    let sent = everything(&behind)
        .into_iter()
        .rfind(|e| e.stamp.node == behind.node_id() && e.collection == vectors)
        .expect("premise: the vector's entry");
    heard.apply_batch(std::slice::from_ref(&sent)).unwrap();
    assert_eq!(vectors_held_of(&heard, 1), 0, "premise: refused where the drop was heard");

    let delivered = heard.entries_for_delivery(Hlc::ZERO, 10_000, WalkScope::Background).unwrap();
    assert!(
        !delivered.entries.iter().any(|e| e.stamp == sent.stamp),
        "CLAIM: no consumer is handed the refused row"
    );

    // A document 1 of the standing life, and then a vector of it, which the rewind takes back.
    later();
    let parent = heard.get_collection("shop", "orders").unwrap();
    heard.insert(&parent, doc! { "_id": 1_i64, "tag": "new" }).unwrap();
    let target = everything(&heard)
        .into_iter()
        .rfind(|e| e.stamp.node == heard.node_id() && e.collection == parent.id)
        .expect("premise: the insert")
        .stamp
        .hlc;
    assert!(sent.stamp.hlc < target, "premise: the refused row is below the target");
    later();
    assert_eq!(a_clients_vector(&heard, 1).0, 1, "premise: a vector of the standing document");
    let written = everything(&heard)
        .into_iter()
        .rfind(|e| e.stamp.node == heard.node_id() && e.collection == vectors)
        .expect("premise: its entry");
    assert_eq!(written.kind, OpKind::Insert, "premise: the chunk was not there before");

    heard.rewind_to(target).unwrap();

    assert_eq!(
        vectors_held_of(&heard, 1),
        0,
        "CLAIM: the rewind does not put the refused row back"
    );
}

// -- R1's own row: a client's vector of a document of its `_id` alone, at the commit that buries it (SWV-8) ---------

/// B made `shop.orders`, a `field` collection with a `byo` vector configuration, after A's drop of the name, has taken
/// A's documents and has not heard the drop: document 1 of its `_id` alone, the others with a field, more than one
/// commit of a sweep. B holds a client's vector of document 1 and one of the last document, each made as the route
/// makes it (a read that asks for no path). B's sweep is stopped right after its first commit, which buries document 1.
/// **The vector's `source_oldest` is not a premise:** the claim at the stop is where a fill left NONE is seen.
#[test]
fn the_commit_that_buries_a_document_of_its_id_alone_takes_a_clients_vector_of_it() {
    let policy = kimmy_core::MergePolicy::Field;
    let (a, _da) = engine();
    let (b, _db) = engine();
    let first = a.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    a.insert(&first, doc! { "_id": 1_i64 }).unwrap();
    for id in 2..=LAST_THINNED {
        a.insert(&first, doc! { "_id": id, "text": "old" }).unwrap();
    }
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
    b.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    b.configure_vectors("shop", "orders", byo_config()).unwrap();
    b.apply_batch(&before_the_drop).unwrap();
    let parent = b.get_collection("shop", "orders").unwrap();
    assert_eq!(
        b.get(&parent, &DocId::Int64(1)).unwrap(),
        Some(doc! { "_id": 1_i64 }),
        "premise: document 1 is of its `_id` alone"
    );
    let standing = b.get_collection("shop", &shadow_name("orders")).unwrap();
    for id in [1, LAST_THINNED] {
        let source = DocId::Int64(id);
        let read = b.read_source(&parent, &source, &[]).unwrap().expect("premise: the document");
        let mut chunk = chunks_of(id, 1);
        chunk[0].source_hlc = read.stamp.hlc;
        chunk[0].source_oldest = read.oldest;
        chunk[0].source_lives = read.lives.clone();
        assert_eq!(
            b.put_vectors(&standing, &source, &chunk).unwrap(),
            1,
            "premise: a client's vector of document {id}, stored, no drop heard"
        );
    }
    assert!(crate::late_drop::owes_a_sweep(&parent, dropped.hlc), "premise: B owes the sweep");

    let b = Arc::new(b);
    let stopper = Arc::clone(&b);
    crate::late_drop::hooks::run_after_the_next_chunk(move || stopper.stop_walks());
    let outcome = b.apply_batch(std::slice::from_ref(&the_drop));
    assert!(
        matches!(outcome, Err(crate::StorageError::Stopping(_))),
        "premise: the stop: {outcome:?}"
    );

    let parent = b.get_collection("shop", "orders").unwrap();
    assert_eq!(b.get(&parent, &DocId::Int64(1)).unwrap(), None, "premise: document 1 is buried");
    assert!(
        b.get(&parent, &DocId::Int64(LAST_THINNED)).unwrap().is_some(),
        "premise: the last document is not reached"
    );
    assert_eq!(vectors_held_of(&b, LAST_THINNED), 1, "premise: the pass has not run");
    assert_eq!(
        vectors_held_of(&b, 1),
        0,
        "CLAIM: at the stop no chunk of the buried document of its `_id` alone is held"
    );
    b.insert(&parent, doc! { "_id": 1_i64 }).unwrap();
    assert_eq!(
        vectors_held_of(&b, 1),
        0,
        "CLAIM: and a new document under its `_id`, written there, has none"
    );
}

// -- The doors judge a row by the bound the marker is in (ADR-231) --------------------------------------------------

/// B made `shop.orders` above a drop it holds no record of, and took document 1 of the life before; it holds a
/// client's chunk of document 1 made from it. The sweep is then recorded as owed on the collection and on its vector
/// collection, **A PLANTED STATE:** the marker alone, no record and no floor, as a page that names the drop by a floor
/// leaves it, so the bound in force is the marker's time and comes from nothing else. W, a copy of B taken before the
/// marker, writes the chunk again: stamped above the marker and above B's, made from the same document, at or below
/// the marker. Each door offers W's chunk to B.
struct UnderAMarker {
    b: Engine,
    w: Engine,
    owed: Stamp,
    /// W's write of the chunk, as an entry.
    offered: OplogEntry,
    _dirs: [tempfile::TempDir; 3],
}

/// The texts of the chunks `e` holds of document `id` of `shop.orders`.
fn chunk_texts_of(e: &Engine, id: i64) -> Vec<String> {
    let shadow = e.get_collection("shop", &shadow_name("orders")).unwrap();
    e.get_vectors(&shadow, &DocId::Int64(id)).unwrap().into_iter().map(|c| c.text).collect()
}

fn a_chunk_above_a_marker_with_no_record() -> UnderAMarker {
    let shadow = shadow_name("orders");
    let (a, da) = engine();
    let (b, db) = engine();
    let (w, dw) = engine();
    let first = a.create_collection("shop", "orders").unwrap();
    a.insert(&first, doc! { "_id": 1_i64, "text": "old" }).unwrap();
    let before = everything(&a);
    later();
    let owed = Stamp::new(Hlc::new(crate::physical_now_ms(), 0), no_origin(), Epoch::ZERO);
    later();
    b.create_collection("shop", "orders").unwrap();
    b.configure_vectors("shop", "orders", byo_config()).unwrap();
    b.apply_batch(&before).unwrap();
    let parent = b.get_collection("shop", "orders").unwrap();
    let read = b.read_source(&parent, &DocId::Int64(1), &[]).unwrap().expect("premise: document 1");
    assert!(
        read.oldest.is_some_and(|oldest| oldest <= owed.hlc),
        "premise: a vector of document 1 is made from what is at or below the marker: {read:?}"
    );
    let chunk = |text: &str| {
        let mut chunk = chunks_of(1, 1);
        chunk[0].source_hlc = read.stamp.hlc;
        chunk[0].source_oldest = read.oldest;
        chunk[0].source_lives = read.lives.clone();
        chunk[0].text = text.into();
        chunk
    };
    let standing = b.get_collection("shop", &shadow).unwrap();
    assert_eq!(b.put_vectors(&standing, &DocId::Int64(1), &chunk("held")).unwrap(), 1, "premise");
    let held_at = everything(&b)
        .into_iter()
        .rfind(|e| e.stamp.node == b.node_id() && e.collection == shadow_of_orders())
        .expect("premise: B's chunk's entry")
        .stamp;
    transfer(&w, &b);

    for name in ["orders", shadow.as_str()] {
        let row = b.get_collection("shop", name).unwrap();
        assert!(crate::late_drop::owes_a_sweep(&row, owed.hlc), "premise: {name} owes the sweep");
        plant_marker(&b, name, owed);
        assert_eq!(floor_of_row(&b, name), None, "premise: no floor on {name}");
        assert_eq!(
            b.collection_dropped_at(CollectionId::derive("shop", name)).unwrap(),
            None,
            "premise: no record of {name}"
        );
    }
    assert_eq!(
        b.collection_dropped_at(kimmy_core::database_drop_id("shop")).unwrap(),
        None,
        "premise: nor of the database"
    );

    later();
    let on_w = w.get_collection("shop", &shadow).unwrap();
    assert_eq!(w.put_vectors(&on_w, &DocId::Int64(1), &chunk("offered")).unwrap(), 1, "premise");
    let written: Vec<OplogEntry> = everything(&w)
        .into_iter()
        .filter(|e| {
            e.stamp.node == w.node_id()
                && e.collection == shadow_of_orders()
                && e.kind.is_document()
        })
        .collect();
    let [offered] = written.as_slice() else {
        panic!("premise: one entry for W's chunk: {written:?}");
    };
    assert!(
        offered.stamp.hlc > owed.hlc && offered.stamp > held_at,
        "premise: stamped above the marker and above the chunk B holds"
    );
    assert_eq!(chunk_texts_of(&b, 1), ["held"], "premise: B holds its own chunk");
    UnderAMarker { b, w, owed, offered: offered.clone(), _dirs: [da, db, dw] }
}

/// The claim at each door, `counted` being B's count of refusals before the offer.
fn claim_refused_by(world: &UnderAMarker, counted: u64, door: &str) {
    assert_eq!(marker_of(&world.b, "orders"), Some(world.owed), "premise: the marker stands");
    assert_eq!(
        (chunk_texts_of(&world.b, 1), world.b.vector_source_refusals() > counted),
        (vec!["held".to_string()], true),
        "CLAIM: by {door}, a chunk above the marker made from at or below it is refused and counted"
    );
}

/// W's pages of the vector collection under `progress`, applied to B; how many rows they carried.
fn offered_by_pages(world: &UnderAMarker, mut progress: SnapshotProgress) -> usize {
    let mut carried = 0;
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = world.w.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        carried += page.documents.len();
        crate::test_pull::counted(
            &mut pages_applied,
            8,
            world.b.apply_snapshot_page(world.w.node_id(), &mut progress, &page).unwrap(),
        );
    }
    carried
}

#[test]
fn a_chunk_from_below_a_marker_with_no_record_is_refused_by_an_entry() {
    let world = a_chunk_above_a_marker_with_no_record();
    let counted = world.b.vector_source_refusals();
    world.b.apply_batch(std::slice::from_ref(&world.offered)).unwrap();
    claim_refused_by(&world, counted, "an entry");
}

#[test]
fn a_chunk_from_below_a_marker_with_no_record_is_refused_by_a_snapshot_page() {
    let world = a_chunk_above_a_marker_with_no_record();
    let counted = world.b.vector_source_refusals();
    let carried = offered_by_pages(&world, SnapshotProgress::of_collection(shadow_of_orders()));
    assert!(carried >= 1, "premise: a page carries W's chunk");
    claim_refused_by(&world, counted, "a snapshot page");
}

#[test]
fn a_chunk_from_below_a_marker_with_no_record_is_refused_by_a_converge_page() {
    let world = a_chunk_above_a_marker_with_no_record();
    let progress = SnapshotProgress::of_collection_converging(
        shadow_of_orders(),
        kimmy_core::VersionVector::new(),
    );
    assert_eq!(progress.policy(), SnapshotPolicy::Converge, "premise: a converge pull");
    let counted = world.b.vector_source_refusals();
    let carried = offered_by_pages(&world, progress);
    assert!(carried >= 1, "premise: a page carries W's chunk");
    claim_refused_by(&world, counted, "a converge page");
}

// -- A stream of a vector collection is told when a sweep takes its chunks (R2) ------------------------------

/// ST: a client can watch a vector collection by its name (kimmy-api exec.rs's
/// `collection`, "the one place every client's read, write and subscription by name passes"). B made `shop.orders`, a
/// `field` collection with a `byo` vector configuration, after A's drop of the name, took A's document 1 and holds a
/// client's vector of it. A stream of the vector collection is open and idle when the drop reaches B: the sweep buries
/// document 1 and, in the same commit, takes its chunk, a bare tombstone with no entry. **The stream of the vector
/// collection ends.**
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_of_a_vector_collection_ends_when_a_sweep_takes_its_chunks() {
    let policy = kimmy_core::MergePolicy::Field;
    let (a, _da) = engine();
    let (b, _db) = engine();
    let first = a.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    a.insert(&first, doc! { "_id": 1_i64, "text": "old" }).unwrap();
    let before_the_drop = everything(&a);
    later();
    a.drop_collection("shop", "orders").unwrap();
    a.finish_purges_now().unwrap();
    let the_drop = everything(&a)
        .into_iter()
        .find(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .expect("premise: the drop's entry");
    later();
    b.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    b.configure_vectors("shop", "orders", byo_config()).unwrap();
    b.apply_batch(&before_the_drop).unwrap();
    let parent = b.get_collection("shop", "orders").unwrap();
    let standing = b.get_collection("shop", &shadow_name("orders")).unwrap();
    let read = b.read_source(&parent, &DocId::Int64(1), &[]).unwrap().expect("premise: document 1");
    let mut chunk = chunks_of(1, 1);
    chunk[0].source_hlc = read.stamp.hlc;
    chunk[0].source_oldest = read.oldest;
    chunk[0].source_lives = read.lives.clone();
    assert_eq!(b.put_vectors(&standing, &DocId::Int64(1), &chunk).unwrap(), 1, "premise: a vector");
    let mut stream = b
        .watch(crate::WatchScope::Collection(shadow_of_orders()), crate::WatchOptions::default())
        .expect("premise: the vector collection's stream opens");
    let idle = tokio::time::timeout(std::time::Duration::from_millis(500), stream.next(&b)).await;
    assert!(idle.is_err(), "premise: the stream is idle: {idle:?}");

    b.apply_batch(std::slice::from_ref(&the_drop)).unwrap();

    assert_eq!(b.get(&parent, &DocId::Int64(1)).unwrap(), None, "premise: document 1 is buried");
    assert_eq!(vectors_held_of(&b, 1), 0, "premise: and its chunk is taken");
    assert!(
        b.get_collection("shop", &shadow_name("orders")).is_ok(),
        "premise: the vector collection stands (no burial's notice)"
    );
    let ended = tokio::time::timeout(std::time::Duration::from_secs(2), stream.next(&b)).await;
    assert!(
        matches!(&ended, Ok(Some(crate::ChangeEvent::Invalidate { reason })) if reason.as_str() == "CollectionDropped"),
        "CLAIM: the stream of the vector collection ends: {ended:?}"
    );
}

/// Whether any standing collection, a vector collection included, owes a sweep by the test a start's reconcile makes:
/// the names of those that do.
fn owing_a_sweep(m: &Engine) -> Vec<String> {
    let records_held: std::collections::HashMap<CollectionId, Stamp> =
        m.collections_dropped().unwrap().into_iter().collect();
    m.all_collections()
        .unwrap()
        .into_iter()
        .filter(|standing| {
            records_held
                .get(&standing.id)
                .copied()
                .max(standing.sweep_owed)
                .is_some_and(|dropped| crate::late_drop::owes_a_sweep(standing, dropped.hlc))
        })
        .map(|standing| standing.name)
        .collect()
}

/// The world of the two rows below: `a_held_vector_collection_that_owes_the_drop_nothing`'s M, which then makes the
/// collection with the walk held (it owes the walk; neither collection owes a sweep, the new one's floor being the
/// drop's). Answers M, the stops lifted.
fn the_walk_alone_is_owed() -> (Arc<Engine>, tempfile::TempDir) {
    let HeldAhead { m, dir } = a_held_vector_collection_that_owes_the_drop_nothing();
    m.stop_walks();
    let made = make_orders(&m);
    assert!(matches!(made, Err(crate::StorageError::Stopping(_))), "premise: held: {made:?}");
    assert!(walk_owed(&m), "premise: the walk is owed, the collection standing");
    m.lift_stops_for_test();
    // No collection, the vector collection included, owes a sweep: the start takes no chunk of a sweep of its own
    // (whose commit marks by the chunk's path), and runs the owed walks alone.
    assert_eq!(owing_a_sweep(&m), Vec::<String>::new(), "premise: no collection owes a sweep");
    (Arc::new(m), dir)
}

/// The SOURCE walk alone takes a chunk a client can read on the vector collection, with no chunk of any sweep before
/// it. M holds the vector collection of `shop.orders` with a floor at the drop and a vector made from the text from
/// before it; it makes the collection with the walk held. A stream of the vector collection is open and idle. The
/// start's reconcile runs the owed walk, which takes that vector, a bare tombstone with no entry. **The stream of the
/// vector collection ends.**
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_of_a_vector_collection_ends_when_the_source_walk_alone_takes_a_chunk() {
    let (m, _dm) = the_walk_alone_is_owed();
    let mut stream = m
        .watch(crate::WatchScope::Collection(shadow_of_orders()), crate::WatchOptions::default())
        .expect("premise: the vector collection's stream opens");
    let idle = tokio::time::timeout(std::time::Duration::from_millis(500), stream.next(&m)).await;
    assert!(idle.is_err(), "premise: the stream is idle: {idle:?}");

    m.reconcile_late_drops().unwrap();

    assert_eq!(
        (vectors_held_of(&m, THINNED_AHEAD), vectors_held_of(&m, FILLER_VECTORS), walk_owed(&m)),
        (0, SHADOW_ROWS, false),
        "premise: the walk took the vector of the old text alone, and owes nothing"
    );
    let ended = tokio::time::timeout(std::time::Duration::from_secs(2), stream.next(&m)).await;
    assert!(
        matches!(&ended, Ok(Some(crate::ChangeEvent::Invalidate { reason })) if reason.as_str() == "CollectionDropped"),
        "CLAIM: the stream of the vector collection ends: {ended:?}"
    );
}

/// The wake: a stream of the vector collection is WAITING (blocked in its wait, as the seam says) when the start's
/// reconcile runs the owed source walk (the world above), which takes the vector with no entry and appends nothing, so
/// nothing on disk wakes it. **The mark's wake ends it**, well inside the five seconds it is given.
#[test]
fn a_waiting_stream_of_a_vector_collection_is_woken_by_the_walks_mark() {
    let (m, _dm) = the_walk_alone_is_owed();
    let (waiting_tx, waiting_rx) = std::sync::mpsc::channel::<()>();
    let watcher = Arc::clone(&m);
    let waiting = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let mut stream = watcher
            .watch(
                crate::WatchScope::Collection(shadow_of_orders()),
                crate::WatchOptions::default(),
            )
            .expect("premise: the vector collection's stream opens");
        crate::watch::wait_seam::run_when_a_stream_next_waits(move || waiting_tx.send(()).unwrap());
        // The timeout is made inside the runtime, which its timer needs.
        let next = rt.block_on(async {
            tokio::time::timeout(std::time::Duration::from_secs(5), stream.next(&watcher)).await
        });
        match next {
            Err(_) => "nothing within five seconds".to_string(),
            Ok(None) => "closed".to_string(),
            Ok(Some(crate::ChangeEvent::Invalidate { reason })) => reason.as_str().to_string(),
            Ok(Some(crate::ChangeEvent::Change { .. })) => "a change".to_string(),
        }
    });
    waiting_rx.recv().expect("premise: the stream is waiting");

    m.reconcile_late_drops().unwrap();

    assert_eq!(
        (vectors_held_of(&m, THINNED_AHEAD), walk_owed(&m)),
        (0, false),
        "premise: the walk took the vector of the old text"
    );
    assert_eq!(
        waiting.join().unwrap(),
        "CollectionDropped",
        "CLAIM: the waiting stream is woken by the mark, and ends"
    );
}
