//! A stamp with no origin is never tested against a cut (ADR-230, the cut digest, and ADR-232, the definition digest).
//!
//! A snapshot page that ends a life on its floor alone knows when the drop was and not who made it, so the sweep it
//! starts is stamped with that time and the **zero node** (ADR-235). No member witnesses the zero node: every cut's
//! component for it is zero, for ever. The sweep's tombstones raise the collection's kept digest row under that origin,
//! the definitions it drops are recorded under it, and the drop record it leaves carries it. Tested against a cut like
//! any other stamp, each of those was above every cut, so neither the cut digest nor the definition digest ever
//! compared the collection again.

use bson::doc;
use kimmy_core::{
    CollectionId, DocId, Epoch, Hlc, NodeId, OpKind, OplogEntry, Origin, ProviderConfig, Stamp,
    ValidatorSpec, VectorConfig,
};
use redb::{ReadableDatabase, ReadableTable};

use crate::{
    Defer, DefinitionAsk, DefinitionOutcome, DigestOutcome, Engine, IndexField, RetentionPolicy,
    ScanBudget, SnapshotProgress, WalkScope, codec, tables,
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
        let outcome = crate::test_pull::counted(
            &mut pages_applied,
            8,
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

fn items_id() -> CollectionId {
    CollectionId::derive("shop", "items")
}

fn no_origin() -> NodeId {
    NodeId::from_bytes([0; 16])
}

/// The stamp a floor with no tombstone is ended at.
fn built(at: Hlc) -> Stamp {
    Stamp::new(at, no_origin(), Epoch::ZERO)
}

fn has(e: &Engine, id: i64) -> bool {
    let meta = e.get_collection("shop", "orders").unwrap();
    e.get(&meta, &DocId::Int64(id)).unwrap().is_some()
}

fn forget_the_tombstone(sender: &Engine) {
    let txn = sender.begin_write(crate::WriterHolder::Ddl).unwrap();
    txn.open_table(tables::COLLECTIONS_DROPPED).unwrap().remove(orders_id().0).unwrap();
    txn.commit().unwrap();
    assert!(sender.collection_dropped_at(orders_id()).unwrap().is_none(), "premise: forgotten");
}

/// What `x` makes of `id` by the cut digest, asking `y`.
fn digest_of(
    x: &Engine,
    y: &Engine,
    id: CollectionId,
    budget: ScanBudget,
) -> Option<DigestOutcome> {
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
    verdicts.iter().find(|v| v.collection == id).map(|v| v.outcome)
}

/// What `x` makes of `id` by the definition digest, asking `y`.
fn definitions_of(x: &Engine, y: &Engine, id: CollectionId) -> Option<DefinitionOutcome> {
    let cut = x.witnessed_vector().unwrap().meet(&y.witnessed_vector().unwrap());
    let ask = DefinitionAsk::new(cut, []);
    let reply = y.definition_answer(&ask).unwrap();
    let verdicts = x.definition_compare(&ask, &reply).unwrap();
    verdicts.into_iter().find(|v| v.collection == id).map(|v| v.outcome)
}

fn digest_equal(outcome: &Option<DigestOutcome>) -> bool {
    matches!(outcome, Some(DigestOutcome::Compared { equal: true, .. }))
}

fn definitions_equal(outcome: &Option<DefinitionOutcome>) -> bool {
    matches!(outcome, Some(DefinitionOutcome::Compared { equal: true, .. }))
}

fn claim_digest_equal(a: &Engine, b: &Engine, when: &str) {
    for (x, y, who) in [(b, a, "B asks A"), (a, b, "A asks B")] {
        let got = digest_of(x, y, orders_id(), ScanBudget::default());
        assert!(
            digest_equal(&got),
            "CLAIM: the digest is compared and equal, {who}, {when}: {got:?}"
        );
    }
}

fn claim_definitions_equal(a: &Engine, b: &Engine, when: &str) {
    for (x, y, who) in [(b, a, "B asks A"), (a, b, "A asks B")] {
        let got = definitions_of(x, y, orders_id());
        assert!(
            definitions_equal(&got),
            "CLAIM: the definitions are compared and equal, {who}, {when}: {got:?}"
        );
    }
}

/// Both digests, both directions, the digest ahead of the definitions in each.
fn claim_both_equal(a: &Engine, b: &Engine, when: &str) {
    for (x, y, who) in [(b, a, "B asks A"), (a, b, "A asks B")] {
        let got = digest_of(x, y, orders_id(), ScanBudget::default());
        assert!(
            digest_equal(&got),
            "CLAIM: the digest is compared and equal, {who}, {when}: {got:?}"
        );
        let got = definitions_of(x, y, orders_id());
        assert!(
            definitions_equal(&got),
            "CLAIM: the definitions are compared and equal, {who}, {when}: {got:?}"
        );
    }
}

/// The pair is comparable at all: the collection no drop concerned is compared and equal.
fn premise_items_compare(a: &Engine, b: &Engine) {
    for (x, y) in [(b, a), (a, b)] {
        assert!(
            digest_equal(&digest_of(x, y, items_id(), ScanBudget::default())),
            "premise: the digest compares the untouched collection"
        );
        assert!(
            definitions_equal(&definitions_of(x, y, items_id())),
            "premise: the definition digest compares the untouched collection"
        );
    }
}

fn premise_past_the_drop(a: &Engine, b: &Engine, dropped: Stamp) {
    let cut = a.witnessed_vector().unwrap().meet(&b.witnessed_vector().unwrap());
    assert!(cut.get(dropped.origin()) >= dropped.hlc, "premise: both are past the drop");
}

/// The kept digest row of `orders` names the zero node: in its highest stamps, and in its highest bare tombstones.
fn premise_row_names_no_origin(e: &Engine) {
    let row = e.digest_row(orders_id()).unwrap().expect("premise: a kept row");
    assert!(
        row.maxw.keys().any(|origin| origin.node == no_origin()),
        "premise: the row's highest stamps name no origin: {row:?}"
    );
    assert!(
        row.bare_max.keys().any(|origin| origin.node == no_origin()),
        "premise: the row's bare tombstones name no origin: {row:?}"
    );
}

/// Retention past every cutoff, on both.
fn age(a: &Engine, b: &Engine) {
    let later_ms = crate::physical_now_ms() + 3_600_000;
    for e in [a, b] {
        e.collect_garbage_at(later_ms, RetentionPolicy::new(1, 1)).unwrap();
        assert!(e.oplog_collected_through().unwrap() > Hlc::ZERO, "premise: the pass ran");
    }
}

/// A holds the second life of `shop.orders` (document 2) and an untouched `shop.items`; B holds the first (document
/// 1), made before the drop it has not heard.
fn the_previous_life() -> (Engine, Engine, [tempfile::TempDir; 2], Stamp) {
    let (a, da) = engine();
    let (b, db) = engine();
    let first = a.create_collection("shop", "orders").unwrap();
    a.insert(&first, doc! { "_id": 1 }).unwrap();
    transfer(&b, &a);
    assert!(has(&b, 1), "premise: B holds the first life");
    later();
    a.drop_collection("shop", "orders").unwrap();
    a.finish_purges_now().unwrap();
    later();
    let second = a.create_collection("shop", "orders").unwrap();
    a.insert(&second, doc! { "_id": 2 }).unwrap();
    assert_ne!(first.created, second.created, "premise: two lives");
    let items = a.create_collection("shop", "items").unwrap();
    a.insert(&items, doc! { "_id": 1 }).unwrap();
    let dropped =
        a.collection_dropped_at(orders_id()).unwrap().expect("premise: the drop's record");
    (a, b, [da, db], dropped)
}

fn premise_the_sweep_ran(a: &Engine, b: &Engine, dropped: Stamp) {
    assert!(!has(b, 1) && has(b, 2), "premise: B holds the new life alone");
    assert_eq!(
        b.get_collection("shop", "orders").unwrap().incarnation_floor,
        Some(dropped.hlc),
        "premise: B's floor is the drop"
    );
    assert_eq!(
        a.get_collection("shop", "orders").unwrap().incarnation_floor,
        Some(dropped.hlc),
        "premise: so is the sender's"
    );
}

/// The sender has forgotten the drop's record and B takes its whole page: the page names the drop by its floor alone.
fn a_whole_page_with_the_drop_forgotten() -> (Engine, Engine, [tempfile::TempDir; 2], Stamp) {
    let (a, b, dirs, dropped) = the_previous_life();
    forget_the_tombstone(&a);
    transfer(&b, &a);
    premise_the_sweep_ran(&a, &b, dropped);
    assert_eq!(
        b.collection_dropped_at(orders_id()).unwrap(),
        Some(built(dropped.hlc)),
        "premise: B's record of the drop has no origin"
    );
    premise_row_names_no_origin(&b);
    level(&a, &b);
    premise_past_the_drop(&a, &b, dropped);
    (a, b, dirs, dropped)
}

#[test]
fn a_collection_swept_under_a_stamp_with_no_origin_is_compared_by_both_probes() {
    let (a, b, _dirs, _dropped) = a_whole_page_with_the_drop_forgotten();
    premise_items_compare(&a, &b);
    claim_both_equal(&a, &b, "level");
    age(&a, &b);
    claim_both_equal(&a, &b, "aged");
}

#[test]
fn a_row_left_with_no_origin_is_compared_after_the_real_drop_replaced_the_record() {
    let (a, b, _dirs, dropped) = the_previous_life();
    // A scoped page carries no tombstone for a collection its sender holds; B is not past the drop, so its entry
    // still comes, and replaces the record. The kept digest row is not rewritten by that.
    transfer_under(&b, &a, SnapshotProgress::of_collection(orders_id()));
    premise_the_sweep_ran(&a, &b, dropped);
    assert_eq!(
        b.collection_dropped_at(orders_id()).unwrap(),
        Some(built(dropped.hlc)),
        "premise: the page left a record with no origin"
    );
    level(&a, &b);
    premise_past_the_drop(&a, &b, dropped);
    assert_eq!(
        b.collection_dropped_at(orders_id()).unwrap(),
        Some(dropped),
        "premise: the drop's own entry replaced it"
    );
    premise_row_names_no_origin(&b);
    premise_items_compare(&a, &b);
    claim_both_equal(&a, &b, "level");
    age(&a, &b);
    claim_both_equal(&a, &b, "aged");
}

#[test]
fn a_peer_that_still_holds_the_ended_life_is_reported_as_a_mismatch() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let (c, _dc) = engine();
    let first = a.create_collection("shop", "orders").unwrap();
    a.insert(&first, doc! { "_id": 1 }).unwrap();
    transfer(&b, &a);
    transfer(&c, &a);
    later();
    a.drop_collection("shop", "orders").unwrap();
    a.finish_purges_now().unwrap();
    later();
    let second = a.create_collection("shop", "orders").unwrap();
    a.insert(&second, doc! { "_id": 2 }).unwrap();
    let dropped =
        a.collection_dropped_at(orders_id()).unwrap().expect("premise: the drop's record");
    // C loses the drop's entry and takes everything after it: its vector passes the drop and it holds the ended life.
    let mut entries = a.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries;
    let held = entries.len();
    entries.retain(|e| !(e.kind == OpKind::DropCollection && e.collection == orders_id()));
    assert_eq!(entries.len() + 1, held, "premise: exactly the drop is withheld");
    c.apply_batch(&entries).unwrap();
    forget_the_tombstone(&a);
    transfer(&b, &a);
    premise_the_sweep_ran(&a, &b, dropped);
    premise_row_names_no_origin(&b);
    assert!(
        has(&c, 1) && has(&c, 2),
        "premise: C holds the ended life's record beside the new one"
    );
    assert!(c.collection_dropped_at(orders_id()).unwrap().is_none(), "premise: C has no record");
    premise_past_the_drop(&b, &c, dropped);
    let cut = b.witnessed_vector().unwrap().meet(&c.witnessed_vector().unwrap());
    assert_eq!(
        cut.get(a.origin()),
        a.witnessed_vector().unwrap().get(a.origin()),
        "premise: both have witnessed all A wrote"
    );
    for (x, y, who) in [(&b, &c, "B asks C"), (&c, &b, "C asks B")] {
        let got = digest_of(x, y, orders_id(), ScanBudget::default());
        assert!(
            matches!(got, Some(DigestOutcome::Compared { equal: false, .. })),
            "CLAIM: a mismatch, neither a deferral nor equal, {who}: {got:?}"
        );
    }
}

/// Two members holding `shop.orders` and `shop.items`, level.
fn converged()
-> (Engine, Engine, crate::CollectionMeta, crate::CollectionMeta, [tempfile::TempDir; 2]) {
    let (a, da) = engine();
    let (b, db) = engine();
    let orders = a.create_collection("shop", "orders").unwrap();
    let items = a.create_collection("shop", "items").unwrap();
    for i in 0..6i64 {
        a.insert(&orders, doc! { "_id": i, "n": i }).unwrap();
        a.insert(&items, doc! { "_id": i }).unwrap();
    }
    a.delete(&orders, &DocId::Int64(2)).unwrap();
    level(&a, &b);
    (a, b, orders, items, [da, db])
}

fn remote_insert(into: CollectionId, stamp: Stamp, id: i64) -> OplogEntry {
    OplogEntry {
        stamp,
        kind: OpKind::Insert,
        collection: into,
        doc_id: Some(DocId::Int64(id)),
        body: Some(bson::serialize_to_vec(&doc! { "_id": id }).unwrap()),
        meta: None,
    }
}

#[test]
fn a_bare_tombstone_under_a_real_origin_still_defers_until_the_cut_covers_it() {
    let (a, b, orders, items, _dirs) = converged();
    let other = Origin::new(NodeId::generate(), Epoch::ZERO);
    let at = Hlc::new(crate::physical_now_ms(), 0);
    let key = crate::docs::doc_key(&DocId::Int64(1_000)).unwrap();
    {
        let txn = b.begin_write(crate::engine::WriterHolder::Write).unwrap();
        let mut docs = txn.open_table(tables::DOCS).unwrap();
        let tombstone = kimmy_core::DocRecord::tombstone(Stamp::new(at, other.node, other.epoch));
        crate::live_count::put_bare_tombstone(
            &txn,
            &mut docs,
            orders.id.0,
            &key,
            &codec::encode_doc_record(&tombstone),
            crate::vector_removal::Why::TestOnly,
        )
        .unwrap();
        drop(docs);
        txn.commit().unwrap();
    }
    let cut = a.witnessed_vector().unwrap().meet(&b.witnessed_vector().unwrap());
    assert!(cut.get(other) < at, "premise: the cut does not cover the tombstone");
    let busy = |x: &Engine, y: &Engine| {
        let budget = ScanBudget::default();
        let plan = x
            .digest_plan(
                &y.witnessed_vector().unwrap(),
                Some(orders.id),
                &std::collections::BTreeSet::new(),
                budget,
            )
            .unwrap();
        let reply = y.digest_answer(&plan.ask, budget).unwrap().expect("premise: answered");
        let verdicts = x.digest_compare(&plan, &reply, budget).unwrap();
        verdicts.iter().find(|v| v.collection == orders.id).map(|v| v.outcome)
    };
    for (x, y, who) in [(&a, &b, "the peer's own"), (&b, &a, "this side's own")] {
        let got = busy(x, y);
        assert_eq!(
            got,
            Some(DigestOutcome::Deferred(Defer::BareTombstone)),
            "CLAIM: deferred while the cut does not cover it, {who}"
        );
    }
    // Both take a later write of the same origin: the cut covers the tombstone.
    let covering = Stamp::new(Hlc::new(at.wall_ms, at.counter + 1), other.node, other.epoch);
    for e in [&a, &b] {
        let here = e.get_collection("shop", "items").unwrap();
        e.apply_remote(&here, &remote_insert(items.id, covering, 7_000)).unwrap();
    }
    let cut = a.witnessed_vector().unwrap().meet(&b.witnessed_vector().unwrap());
    assert!(cut.get(other) >= at, "premise: the cut covers the tombstone now");
    claim_digest_equal(&a, &b, "once the cut covers it");
}

/// The stored bytes of the kept digest row.
fn raw_row(e: &Engine, id: CollectionId) -> Vec<u8> {
    let txn = e.db().begin_read().unwrap();
    let rows = txn.open_table(tables::LIVE_DIGESTS).unwrap();
    rows.get(id.0).unwrap().expect("premise: a kept row").value().to_vec()
}

/// Raise the kept row of `id` under the zero node, as a sweep under a stamp with no origin leaves it.
fn plant_no_origin(e: &Engine, id: CollectionId, bare: bool) {
    let mut row = e.digest_row(id).unwrap().expect("premise: a kept row");
    let stamp = built(Hlc::new(crate::physical_now_ms(), 0));
    row.raise_maxw(&stamp);
    if bare {
        row.raise_bare(&stamp);
    }
    let txn = e.begin_write(crate::engine::WriterHolder::Ddl).unwrap();
    txn.open_table(tables::LIVE_DIGESTS).unwrap().insert(id.0, row.encode().as_slice()).unwrap();
    txn.commit().unwrap();
}

#[test]
fn a_row_already_stored_with_no_origin_is_compared_as_it_stands() {
    let (a, b, orders, _items, _dirs) = converged();
    plant_no_origin(&b, orders.id, true);
    premise_row_names_no_origin(&b);
    let planted = raw_row(&b, orders.id);
    claim_digest_equal(&a, &b, "with the row as stored");
    assert_eq!(raw_row(&b, orders.id), planted, "CLAIM: nothing rewrote the row");
}

/// The rule asks for the zero node and nothing of the epoch beside it. No product writer stamps the zero node with an
/// epoch of its own (the stamp built from a floor has the zero epoch), so the row is planted.
#[test]
fn a_stamp_under_the_zero_node_is_covered_whatever_the_epoch_beside_it() {
    let (a, b, orders, _items, _dirs) = converged();
    let other_epoch = Epoch::from_u64(7);
    assert_ne!(other_epoch, Epoch::ZERO, "premise: not the zero epoch");
    let mut row = b.digest_row(orders.id).unwrap().expect("premise: a kept row");
    let stamp = Stamp::new(Hlc::new(crate::physical_now_ms(), 0), no_origin(), other_epoch);
    row.raise_maxw(&stamp);
    row.raise_bare(&stamp);
    let txn = b.begin_write(crate::engine::WriterHolder::Ddl).unwrap();
    txn.open_table(tables::LIVE_DIGESTS)
        .unwrap()
        .insert(orders.id.0, row.encode().as_slice())
        .unwrap();
    txn.commit().unwrap();
    let held = b.digest_row(orders.id).unwrap().unwrap();
    for map in [&held.maxw, &held.bare_max] {
        assert!(
            map.keys().any(|o| o.node == no_origin() && o.epoch == other_epoch),
            "premise: the row names the zero node under another epoch: {held:?}"
        );
    }
    claim_digest_equal(&a, &b, "under the zero node and another epoch");
}

/// The bytes a scan of the oplog from `from` is charged: every row's key and value.
fn oplog_bytes_from(e: &Engine, from: Hlc) -> u64 {
    let txn = e.db().begin_read().unwrap();
    let oplog = txn.open_table(tables::OPLOG).unwrap();
    let start = codec::oplog_key_lower_bound(from);
    oplog
        .range(start.as_slice()..)
        .unwrap()
        .map(|row| {
            let (key, value) = row.unwrap();
            (key.value().len() + value.value().len()) as u64
        })
        .sum()
}

#[test]
fn a_row_with_no_origin_does_not_send_the_scan_back_to_the_start() {
    let (a, b, orders, items, _dirs) = converged();
    for i in 0..400i64 {
        a.insert(&items, doc! { "_id": 10_000 + i }).unwrap();
    }
    level(&a, &b);
    a.insert(&orders, doc! { "_id": 100i64 }).unwrap();
    plant_no_origin(&a, orders.id, false);
    let row = a.digest_row(orders.id).unwrap().unwrap();
    assert!(row.maxw.keys().any(|o| o.node == no_origin()), "premise: planted");
    assert!(
        !row.bare_max.keys().any(|o| o.node == no_origin()),
        "premise: no bare tombstone with no origin, so the row is not deferred for one"
    );
    let tight = ScanBudget {
        wall: std::time::Duration::from_secs(60),
        bytes: 8 * 1024,
        ..ScanBudget::default()
    };
    let cut = a.witnessed_vector().unwrap().meet(&b.witnessed_vector().unwrap());
    assert!(
        oplog_bytes_from(&a, Hlc::ZERO) > tight.bytes,
        "premise: the oplog from the start is past the budget"
    );
    assert!(
        oplog_bytes_from(&a, cut.get(a.origin())) < tight.bytes / 4,
        "premise: from the busy collection's own cut it is well within it"
    );
    let got = digest_of(&a, &b, orders.id, tight);
    assert!(digest_equal(&got), "CLAIM: compared within the budget: {got:?}");
}

fn dropped_index_stamps(e: &Engine, id: CollectionId) -> Vec<Stamp> {
    let txn = e.db().begin_read().unwrap();
    let table = txn.open_table(tables::INDEXES_DROPPED).unwrap();
    table
        .range((id.0, 0)..=(id.0, u32::MAX))
        .unwrap()
        .map(|row| codec::decode_oplog_key(row.unwrap().1.value()).unwrap())
        .collect()
}

#[test]
fn definitions_dropped_under_a_stamp_with_no_origin_do_not_defer_the_definition_digest() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let first = a.create_collection("shop", "orders").unwrap();
    a.create_index("shop", "orders", vec![IndexField::ascending("n")], false, Some("by_n".into()))
        .unwrap();
    a.set_validator(
        "shop",
        "orders",
        Some(ValidatorSpec {
            schema: doc! { "bsonType": "object" },
            action: Default::default(),
            level: Default::default(),
        }),
    )
    .unwrap();
    a.configure_vectors(
        "shop",
        "orders",
        VectorConfig {
            fields: vec!["text".into()],
            provider: ProviderConfig::Byo {},
            dim: 4,
            metric: Default::default(),
            document_prefix: None,
            query_prefix: None,
            chunk: Default::default(),
        },
    )
    .unwrap();
    a.insert(&a.get_collection("shop", "orders").unwrap(), doc! { "_id": 1, "n": 1 }).unwrap();
    transfer(&b, &a);
    let old = b.get_collection("shop", "orders").unwrap();
    assert!(
        old.indexes.iter().any(|i| i.name == "by_n")
            && old.vector.is_some()
            && old.validator.is_some(),
        "premise: B holds the first life's three definitions"
    );
    later();
    a.drop_collection("shop", "orders").unwrap();
    a.finish_purges_now().unwrap();
    later();
    let second = a.create_collection("shop", "orders").unwrap();
    assert_ne!(first.created, second.created, "premise: two lives");
    a.insert(&second, doc! { "_id": 2 }).unwrap();
    let dropped =
        a.collection_dropped_at(orders_id()).unwrap().expect("premise: the drop's record");
    // The floor is above each old definition, so the sweep's stamp for each is the one built from the floor.
    for stamp in old
        .indexes
        .iter()
        .filter_map(|i| i.created)
        .chain(old.vector_changed)
        .chain(old.validator_changed)
    {
        assert!(stamp.hlc < dropped.hlc, "premise: a definition older than the floor");
    }
    forget_the_tombstone(&a);
    transfer(&b, &a);
    premise_the_sweep_ran(&a, &b, dropped);
    let held = b.get_collection("shop", "orders").unwrap();
    assert!(
        held.indexes.is_empty() && held.vector.is_none() && held.validator.is_none(),
        "premise: the sweep removed all three: {held:?}"
    );
    assert!(
        dropped_index_stamps(&b, orders_id()).iter().any(|s| s.node == no_origin()),
        "premise: the dropped index is recorded under no origin"
    );
    level(&a, &b);
    premise_past_the_drop(&a, &b, dropped);
    claim_definitions_equal(&a, &b, "before the dropped indexes' retention");
    age(&a, &b);
    claim_definitions_equal(&a, &b, "after it");
}

/// The page keeps B's life and **re-dates** it only where the page cannot vouch for the new life's creation: where it
/// can, the creation is seen first and the life B keeps is that creation's, with no marker. So the sender here is C,
/// which took the drop by its entry, then the new life by a scoped page (which grants nothing, so its coverage stops
/// just past the drop), and has since forgotten the drop's record. A is the member that made both lives.
fn a_kept_and_re_dated_life() -> (Engine, Engine, [tempfile::TempDir; 3], Stamp) {
    let (a, da) = engine();
    let (b, db) = engine();
    let (c, dc) = engine();
    let first = a.create_collection("shop", "orders").unwrap();
    a.insert(&first, doc! { "_id": 1 }).unwrap();
    let items = a.create_collection("shop", "items").unwrap();
    a.insert(&items, doc! { "_id": 1 }).unwrap();
    transfer(&b, &a);
    assert!(has(&b, 1), "premise: B holds the first life");
    pull_behind(&c, &a);
    later();
    a.drop_collection("shop", "orders").unwrap();
    a.finish_purges_now().unwrap();
    let dropped =
        a.collection_dropped_at(orders_id()).unwrap().expect("premise: the drop's record");
    // A write after the drop, which C takes too: its coverage ends past the drop and not at it, so that B, granted
    // that coverage, is not sent the drop's entry again by the window that begins there.
    later();
    a.insert(&items, doc! { "_id": 2 }).unwrap();
    pull_behind(&c, &a);
    c.finish_purges_now().unwrap();
    assert_eq!(c.collection_dropped_at(orders_id()).unwrap(), Some(dropped), "premise: C has it");
    later();
    let second = a.create_collection("shop", "orders").unwrap();
    a.insert(&second, doc! { "_id": 2 }).unwrap();
    transfer_under(&c, &a, SnapshotProgress::of_collection(orders_id()));
    let covered = c.witnessed_vector().unwrap().get(a.origin());
    assert!(
        covered > dropped.hlc && covered < second.created,
        "premise: C vouches past the drop and not for the new life's creation"
    );
    assert!(has(&c, 2), "premise: C holds the new life");
    forget_the_tombstone(&c);
    transfer(&b, &c);
    premise_the_sweep_ran(&a, &b, dropped);
    let held = b.get_collection("shop", "orders").unwrap();
    assert!(held.is_redated(), "premise: the page kept the life and re-dated it: {held:?}");
    assert_eq!(
        b.collection_dropped_at(orders_id()).unwrap(),
        Some(built(dropped.hlc)),
        "premise: B's record of the drop has no origin"
    );
    premise_row_names_no_origin(&b);
    level(&a, &b);
    premise_past_the_drop(&a, &b, dropped);
    assert_eq!(
        b.collection_dropped_at(orders_id()).unwrap(),
        Some(built(dropped.hlc)),
        "premise: the drop's own entry did not come again"
    );
    (a, b, [da, db, dc], dropped)
}

#[test]
fn a_life_kept_and_re_dated_under_a_stamp_with_no_origin_is_compared_after_retention() {
    let (a, b, _dirs, dropped) = a_kept_and_re_dated_life();
    premise_items_compare(&a, &b);
    premise_past_the_drop(&a, &b, dropped);
    age(&a, &b);
    claim_both_equal(&a, &b, "aged");
}

/// The product half of a probe's source: everything ahead of its test module, comment lines left out.
fn product_lines_with<'a>(source: &'a str, needle: &str) -> Vec<&'a str> {
    let product = source.split("\n#[cfg(test)]\nmod tests {").next().unwrap();
    product
        .lines()
        .map(str::trim)
        .filter(|line| !line.starts_with("//") && line.contains(needle))
        .collect()
}

#[test]
fn both_probes_read_a_cut_for_a_stamp_in_one_place() {
    let digest = product_lines_with(include_str!("digest_probe.rs"), "cut.get(");
    assert_eq!(
        digest.len(),
        1,
        "CLAIM: the cut digest reads the cut for a stamp in one place: {digest:#?}"
    );
    // The one other read reports the component of an origin the one read already found above the cut.
    let definitions = product_lines_with(include_str!("definition_probe.rs"), "cut.get(");
    assert_eq!(
        definitions,
        vec!["above: origin.map(|origin| (origin, ask.cut.get(origin))),"],
        "CLAIM: the definition digest reads no cut for a stamp of its own"
    );
}
