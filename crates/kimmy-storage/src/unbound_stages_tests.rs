//! The stages of this member's own origin that no binding names (ADR-272, decision 9): the question the restart scan asks before it
//! abandons. A stage is listed only while it is alive here, made under this member's current origin, and named by no binding known
//! here, in effect or parked.

use kimmy_core::{CollectionBind, CollectionId, Hlc, MergePolicy, OpKind, OplogEntry, Stamp};

use crate::Engine;
use crate::gone_arm_guard_tests::{engine, everything, window};
use crate::physical_now_ms;

const DB: &str = "app";
const STAGE: &str = "orders.__stg.a1";
const LATER: &str = "orders.__stg.a2";

fn creation_of(by: &Engine, stage: &str) -> OplogEntry {
    let id = CollectionId::derive(DB, stage);
    everything(by)
        .into_iter()
        .find(|e| e.kind == OpKind::CreateCollection && e.collection == id)
        .expect("the stage's creation is in the oplog")
}

/// The binding of `orders` to `physical`, by `by`, stamped just above `above`.
fn bind_above(by: &Engine, above: &OplogEntry, physical: &str) -> OplogEntry {
    OplogEntry {
        stamp: Stamp::new(Hlc::new(above.stamp.hlc.wall_ms + 1, 0), by.node_id(), by.epoch()),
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

fn listed(e: &Engine) -> Vec<String> {
    e.unbound_stages_of_this_origin().unwrap().into_iter().map(|s| s.physical).collect()
}

fn a_minute_away() -> Hlc {
    Hlc::new(physical_now_ms() + 60_000, 0)
}

#[test]
fn a_stage_this_origin_made_and_never_bound_is_listed_and_once_bound_it_is_not() {
    let (e, _d) = engine();
    e.create_collection(DB, "orders").unwrap();
    e.create_stage(DB, STAGE, MergePolicy::Document, a_minute_away()).unwrap();
    let stages = e.unbound_stages_of_this_origin().unwrap();
    assert_eq!(stages.len(), 1, "the question lists a stage it holds: {stages:?}");
    let stage = &stages[0];
    assert_eq!(
        (stage.db.as_str(), stage.logical.as_str(), stage.physical.as_str()),
        (DB, "orders", STAGE)
    );
    assert_eq!(stage.created, creation_of(&e, STAGE).stamp);

    window(&e, &[bind_above(&e, &creation_of(&e, STAGE), STAGE)]);
    assert_eq!(
        e.resolve(DB, "orders").unwrap().physical,
        STAGE,
        "premise: the binding is in effect"
    );
    assert!(listed(&e).is_empty(), "a bound stage is not listed");
}

/// A binding known ahead of its position (a replay that brought it back with no window behind it) counts as a binding: the stage is
/// not listed while the binding is parked, and not after it takes effect either.
#[test]
fn a_parked_binding_of_a_stage_of_this_origin_counts_as_a_binding() {
    let (e, _d) = engine();
    e.create_collection(DB, "orders").unwrap();
    e.create_stage(DB, STAGE, MergePolicy::Document, a_minute_away()).unwrap();
    let bind = bind_above(&e, &creation_of(&e, STAGE), STAGE);
    e.apply_batch(std::slice::from_ref(&bind)).unwrap();
    {
        let txn = e.begin_write(crate::WriterHolder::Ddl).unwrap();
        let parked = crate::register::parked(&txn, DB, "orders").unwrap();
        let held = crate::register::timeline(&txn, DB, "orders").unwrap();
        txn.abort().unwrap();
        assert_eq!(
            parked.earliest_binding_of(STAGE),
            Some(bind.stamp),
            "premise: the binding is parked"
        );
        assert_eq!(held.earliest_binding_of(STAGE), None, "premise: and not in effect");
    }
    assert_eq!(
        e.resolve(DB, "orders").unwrap().physical,
        "orders",
        "premise: the name still serves the identity"
    );
    assert!(listed(&e).is_empty(), "a stage whose binding is parked is not listed");

    window(&e, &[bind]);
    assert_eq!(
        e.resolve(DB, "orders").unwrap().physical,
        STAGE,
        "the release puts the stage in view"
    );
    assert!(listed(&e).is_empty());
}

/// A stage another origin made is not this member's to abandon, though it holds it unbound; the member that made it lists it.
#[test]
fn a_stage_another_origin_made_is_not_listed() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    b.create_collection(DB, "orders").unwrap();
    b.create_stage(DB, STAGE, MergePolicy::Document, a_minute_away()).unwrap();
    window(&a, &everything(&b));
    assert!(a.get_collection(DB, STAGE).is_ok(), "premise: the stage is held here, unbound");
    assert!(listed(&a).is_empty(), "another origin's stage is not listed");
    assert_eq!(listed(&b), vec![STAGE.to_string()], "its maker lists it");
}

/// A stage an earlier epoch of this node made is another origin's: after a rewind and the open that mints a new epoch, the stage is
/// alive and not listed. The node alone does not make the origin.
#[test]
fn a_stage_an_earlier_epoch_of_this_node_made_is_not_listed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    let (node, epoch) = {
        let e = Engine::open(&path).unwrap();
        e.create_collection(DB, "orders").unwrap();
        e.create_stage(DB, STAGE, MergePolicy::Document, a_minute_away()).unwrap();
        assert_eq!(listed(&e), vec![STAGE.to_string()], "premise: its maker lists it");
        let above = everything(&e).iter().map(|x| x.stamp.hlc).max().unwrap();
        e.rewind_to(above).unwrap();
        (e.node_id(), e.epoch())
    };
    let e = Engine::open(&path).unwrap();
    assert_eq!(e.node_id(), node, "premise: the same node");
    assert_ne!(e.epoch(), epoch, "premise: the open after the rewind minted a new epoch");
    assert!(e.get_collection(DB, STAGE).is_ok(), "the stage is alive");
    assert!(listed(&e).is_empty(), "and made under another origin, so not listed");
}

/// A buried stage is not listed: a stage whose deadline is its own creation, doomed when a later stage of the name is bound above it.
#[test]
fn a_buried_stage_of_this_origin_is_not_listed() {
    let (e, _d) = engine();
    e.create_collection(DB, "orders").unwrap();
    e.create_stage(DB, STAGE, MergePolicy::Document, Hlc::ZERO).unwrap();
    e.create_stage(DB, LATER, MergePolicy::Document, a_minute_away()).unwrap();
    assert_eq!(listed(&e).len(), 2, "premise: both stages are listed while alive and unbound");
    window(&e, &[bind_above(&e, &creation_of(&e, LATER), LATER)]);
    assert!(e.get_collection(DB, STAGE).is_err(), "premise: the earlier stage was buried");
    assert!(listed(&e).is_empty(), "a buried stage and a bound one: nothing is listed");
}

#[test]
fn unbound_stages_for_and_summary_count_all_origins_measure_bytes_and_clear_on_bind_or_burial() {
    use crate::WalkScope;

    let (a, _da) = engine();
    let (b, _db) = engine();

    // At rest: zero across both helpers.
    assert!(a.unbound_stages_for(DB, "orders", WalkScope::Request).unwrap().is_empty());
    let at_rest = a.unbound_stages_summary_at(physical_now_ms());
    assert_eq!((at_rest.count, at_rest.oldest_age_secs, at_rest.total_bytes), (0, 0, 0));

    // Peer B creates `orders` and two stages: one with an immediate deadline (clamped to creation)
    // and one with a future deadline, inserting documents into both.
    b.create_collection(DB, "orders").unwrap();
    let s1 = b.create_stage(DB, STAGE, MergePolicy::Document, Hlc::ZERO).unwrap();
    b.insert(&s1, bson::doc! { "_id": "d1", "payload": "alpha" }).unwrap();
    b.insert(&s1, bson::doc! { "_id": "d2", "payload": "beta" }).unwrap();
    let s2 = b.create_stage(DB, LATER, MergePolicy::Document, a_minute_away()).unwrap();
    b.insert(&s2, bson::doc! { "_id": "d3", "payload": "gamma" }).unwrap();

    // Replicate B's stages onto A (another origin): unlike `unbound_stages_of_this_origin`,
    // the operator gauges and `describe` report every alive unbound stage on this member.
    window(&a, &everything(&b));
    // The bytes each stage holds are measured at open and in a retention pass, not on a read.
    a.measure_unbound_stages().unwrap();

    let stages_a = a.unbound_stages_for(DB, "orders", WalkScope::Request).unwrap();
    assert_eq!(stages_a.len(), 2, "member A sees both unbound stages: {stages_a:?}");
    assert_eq!(stages_a[0].physical, STAGE);
    assert_eq!(stages_a[0].documents, 2);
    assert!(stages_a[0].bytes > 0);
    // Clamped deadline: Hlc::ZERO was clamped up to creation's HLC.
    assert_eq!(stages_a[0].deadline, stages_a[0].created.hlc);
    assert_eq!(stages_a[1].physical, LATER);
    assert_eq!(stages_a[1].documents, 1);
    assert!(stages_a[1].bytes > 0);
    assert!(stages_a[1].deadline > stages_a[1].created.hlc);

    // Summary evaluated 120 seconds after the older stage's deadline (its creation, as it was clamped) reports count=2, age=120,
    // and exact sum of stage bytes.
    let probe_now = stages_a[0].created.hlc.wall_ms + 120_000;
    let summary_a = a.unbound_stages_summary_at(probe_now);
    assert_eq!(summary_a.count, 2);
    assert_eq!(summary_a.oldest_age_secs, 120);
    assert_eq!(summary_a.total_bytes, stages_a[0].bytes + stages_a[1].bytes);

    // Unrelated collection sees no unbound stages.
    assert!(a.unbound_stages_for(DB, "other", WalkScope::Request).unwrap().is_empty());

    // Bind LATER on B (dooming STAGE whose deadline was clamped to its creation).
    // B now has 0 unbound stages, while A (which has not received the bind yet) still has 2.
    let bind = bind_above(&b, &creation_of(&b, LATER), LATER);
    window(&b, std::slice::from_ref(&bind));

    assert!(b.unbound_stages_for(DB, "orders", WalkScope::Request).unwrap().is_empty());
    let summary_b = b.unbound_stages_summary_at(probe_now);
    assert_eq!((summary_b.count, summary_b.oldest_age_secs, summary_b.total_bytes), (0, 0, 0));

    let still_a = a.unbound_stages_summary_at(probe_now);
    assert_eq!(still_a.count, 2, "gauges are per-member until the binding arrives on A");

    // Once A receives the binding, A also drops to 0.
    window(&a, &[bind]);
    assert!(a.unbound_stages_for(DB, "orders", WalkScope::Request).unwrap().is_empty());
    let done_a = a.unbound_stages_summary_at(probe_now);
    assert_eq!((done_a.count, done_a.oldest_age_secs, done_a.total_bytes), (0, 0, 0));
}

// ---- the gauges' summary and describe's list: age from the deadline, one stored measure, no walk per read ----

fn summary(e: &Engine) -> crate::unbound_stages::UnboundStagesSummary {
    e.unbound_stages_summary_at(physical_now_ms())
}

/// What `DOCS` holds for the stage `physical`, key (the id and the key bytes) and value: the figure the member measures.
fn stored_bytes_of(e: &Engine, physical: &str) -> u64 {
    use redb::{ReadableDatabase, ReadableTable};
    let txn = e.db().begin_read().unwrap();
    let docs = txn.open_table(crate::tables::DOCS).unwrap();
    let id = CollectionId::derive(DB, physical);
    let mut bytes = 0u64;
    for row in docs.range(crate::engine::doc_range_after(id, None)).unwrap() {
        let (key, value) = row.unwrap();
        bytes += (8 + key.value().1.len() + value.value().len()) as u64;
    }
    bytes
}

/// The age is this member's clock past the stage's deadline, and not past its creation: a stage 30 seconds past its deadline reads 30
/// though it was made 90 seconds before, one within its deadline reads 0 however old it is, and the oldest deadline held decides.
#[test]
fn the_age_is_seconds_past_the_deadline_and_zero_within_it() {
    let (e, _d) = engine();
    e.create_collection(DB, "orders").unwrap();
    e.create_stage(DB, STAGE, MergePolicy::Document, a_minute_away()).unwrap();
    let info = &e.unbound_stages_for(DB, "orders", crate::WalkScope::Request).unwrap()[0];
    let (created, deadline) = (info.created.hlc.wall_ms, info.deadline.wall_ms);
    assert!(
        (55_000..=60_000).contains(&(deadline - created)),
        "premise: about a minute of deadline"
    );
    assert_eq!(
        e.unbound_stages_summary_at(created + 10_000).oldest_age_secs,
        0,
        "within the deadline"
    );
    assert_eq!(e.unbound_stages_summary_at(deadline).oldest_age_secs, 0, "at the deadline");
    assert_eq!(
        e.unbound_stages_summary_at(deadline + 30_000).oldest_age_secs,
        30,
        "30 s past the deadline, 90 s after the creation"
    );
    assert_eq!(
        e.unbound_stages_summary_at(created.saturating_sub(5_000)).oldest_age_secs,
        0,
        "a clock behind saturates at 0"
    );

    // A second stage whose deadline is its creation (clamped): the earliest deadline held is the one that counts.
    e.create_stage(DB, LATER, MergePolicy::Document, Hlc::ZERO).unwrap();
    let both = e.unbound_stages_for(DB, "orders", crate::WalkScope::Request).unwrap();
    let clamped = both.iter().find(|stage| stage.physical == LATER).unwrap();
    assert_eq!(clamped.deadline, clamped.created.hlc, "premise: clamped to the creation");
    let at = clamped.created.hlc.wall_ms + 7_000;
    assert_eq!(e.unbound_stages_summary_at(at).oldest_age_secs, 7);
}

/// A parked binding is a binding: the gauges and describe leave the stage out while it is parked.
#[test]
fn a_parked_binding_keeps_a_stage_out_of_the_summary_and_the_list() {
    let (e, _d) = engine();
    e.create_collection(DB, "orders").unwrap();
    e.create_stage(DB, STAGE, MergePolicy::Document, a_minute_away()).unwrap();
    assert_eq!(summary(&e).count, 1, "premise: counted before any binding");
    let bind = bind_above(&e, &creation_of(&e, STAGE), STAGE);
    e.apply_batch(std::slice::from_ref(&bind)).unwrap();
    assert_eq!(
        e.resolve(DB, "orders").unwrap().physical,
        "orders",
        "premise: parked, not in effect"
    );
    assert_eq!(summary(&e).count, 0, "a parked binding is a binding");
    assert!(e.unbound_stages_for(DB, "orders", crate::WalkScope::Request).unwrap().is_empty());
}

/// A stage a name is served from is bound: it is a live stage, and it is not counted, listed or aged, with the name's register
/// events read or not.
#[test]
fn a_stage_the_name_is_served_from_is_not_unbound() {
    let (e, _d) = engine();
    e.create_collection(DB, "orders").unwrap();
    let served = e.create_stage(DB, STAGE, MergePolicy::Document, a_minute_away()).unwrap();
    e.insert(&served, bson::doc! { "_id": "s1" }).unwrap();
    e.create_stage(DB, LATER, MergePolicy::Document, a_minute_away()).unwrap();
    assert_eq!(summary(&e).count, 2, "premise: two unbound stages");
    window(&e, &[bind_above(&e, &creation_of(&e, STAGE), STAGE)]);
    assert_eq!(
        e.resolve(DB, "orders").unwrap().physical,
        STAGE,
        "premise: the name is served from the stage"
    );
    assert!(e.get_collection(DB, LATER).is_ok(), "premise: the other stage is alive");

    // Only the other stage is unbound; the served one is not, on the gauges, on describe's list or on the restart scan's.
    let listed_for = e.unbound_stages_for(DB, "orders", crate::WalkScope::Request).unwrap();
    assert_eq!(listed_for.iter().map(|s| s.physical.as_str()).collect::<Vec<_>>(), vec![LATER]);
    assert_eq!(summary(&e).count, 1);
    assert_eq!(listed(&e), vec![LATER.to_string()]);
}

/// A deleted document is not one of the stage's documents, and the count is the kept live count: no measure of the stage has run.
#[test]
fn describes_document_count_is_the_live_count_and_needs_no_measure() {
    let (e, _d) = engine();
    e.create_collection(DB, "orders").unwrap();
    let s = e.create_stage(DB, STAGE, MergePolicy::Document, a_minute_away()).unwrap();
    e.insert(&s, bson::doc! { "_id": "k1" }).unwrap();
    let gone = e.insert(&s, bson::doc! { "_id": "k2" }).unwrap();
    e.insert(&s, bson::doc! { "_id": "k3" }).unwrap();
    assert!(e.delete(&s, &gone).unwrap());
    let listed = e.unbound_stages_for(DB, "orders", crate::WalkScope::Request).unwrap();
    assert_eq!(listed[0].documents, 2, "{listed:?}");
    assert_eq!(
        listed[0].bytes, 0,
        "the bytes are those the member measured, and it has not measured since the writes"
    );
}

/// The bytes are what `DOCS` holds for the stage, key and value, pinned exactly against the rows; the gauge sums them; a measure that
/// meets a record that does not decode counts it and does not fail.
#[test]
fn the_bytes_are_pinned_to_the_rows_and_a_bad_record_does_not_fail_the_measure() {
    let (e, _d) = engine();
    e.create_collection(DB, "orders").unwrap();
    let s = e.create_stage(DB, STAGE, MergePolicy::Document, a_minute_away()).unwrap();
    e.insert(&s, bson::doc! { "_id": "b1", "v": "x" }).unwrap();
    e.insert(&s, bson::doc! { "_id": "b2", "v": "yy" }).unwrap();
    assert_eq!(summary(&e).total_bytes, 0, "not measured yet");
    e.measure_unbound_stages().unwrap();
    let want = stored_bytes_of(&e, STAGE);
    assert!(want > 0);
    assert_eq!(summary(&e).total_bytes, want);
    assert_eq!(
        e.unbound_stages_for(DB, "orders", crate::WalkScope::Request).unwrap()[0].bytes,
        want
    );

    e.store_undecodable_doc_for_test(&s, b"\x00broken");
    e.measure_unbound_stages().unwrap();
    assert_eq!(
        summary(&e).total_bytes,
        stored_bytes_of(&e, STAGE),
        "the broken record is counted, and is no failure"
    );
}

/// The gauges move with no measure asked for: on a stage's creation, its binding, its abandon and its doom, and a bind and an abandon
/// that arrive in a peer's window move them as a local one does. A read of the summary measures nothing.
#[test]
fn the_summary_moves_with_the_register_and_a_read_of_it_measures_nothing() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    a.create_collection(DB, "orders").unwrap();
    let before = a.unbound_stages_measurements();
    a.create_stage(DB, STAGE, MergePolicy::Document, Hlc::ZERO).unwrap();
    a.create_stage(DB, LATER, MergePolicy::Document, a_minute_away()).unwrap();
    assert_eq!(summary(&a).count, 2, "created");
    assert!(a.unbound_stages_measurements() > before, "the commits measured");

    let measured = a.unbound_stages_measurements();
    let rows = crate::register::register_opened_for_tests();
    for _ in 0..3 {
        summary(&a);
    }
    assert_eq!(a.unbound_stages_measurements(), measured, "a read measures nothing");
    assert_eq!(crate::register::register_opened_for_tests(), rows, "and opens no register");

    // a peer holds the same two stages, and meets the bind of the later one: it dooms the earlier, and both leave the count
    window(&b, &everything(&a));
    assert_eq!(summary(&b).count, 2, "a peer's window moved it");
    let bind = bind_above(&a, &creation_of(&a, LATER), LATER);
    window(&a, std::slice::from_ref(&bind));
    assert_eq!(summary(&a).count, 0, "bound, and the earlier stage doomed");
    window(&b, &[bind]);
    assert_eq!(summary(&b).count, 0, "bound on the peer in its window");

    let c_stage = "orders.__stg.a3";
    a.create_stage(DB, c_stage, MergePolicy::Document, a_minute_away()).unwrap();
    assert_eq!(summary(&a).count, 1);
    assert!(a.abandon_stage_of_this_origin(DB, c_stage, &|| true).unwrap());
    assert_eq!(summary(&a).count, 0, "abandoned");
}

/// What was measured of a stage's bytes is kept across a commit that changes the register. An open measures who the unbound stages
/// are and reads no stage's documents: their bytes read 0 until the first retention pass takes them.
#[test]
fn the_bytes_are_kept_across_a_register_commit_and_an_open_reads_no_stage_body() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    let bytes = {
        let e = Engine::open(&path).unwrap();
        e.create_collection(DB, "orders").unwrap();
        let s = e.create_stage(DB, STAGE, MergePolicy::Document, a_minute_away()).unwrap();
        e.insert(&s, bson::doc! { "_id": "k1", "v": "some payload" }).unwrap();
        e.measure_unbound_stages().unwrap();
        let measured = summary(&e).total_bytes;
        assert!(measured > 0);
        e.create_stage(DB, LATER, MergePolicy::Document, a_minute_away()).unwrap();
        assert_eq!(summary(&e).count, 2, "premise: the next stage was counted by its commit");
        assert_eq!(summary(&e).total_bytes, measured, "the commit kept the bytes it measured");
        measured
    };
    let e = Engine::open(&path).unwrap();
    assert_eq!(summary(&e).count, 2, "the open measured who the stages are");
    assert_eq!(
        summary(&e).total_bytes,
        0,
        "and read no row of either: nothing measured their bytes"
    );
    assert_eq!(
        e.unbound_stages_for(DB, "orders", crate::WalkScope::Request).unwrap()[0].bytes,
        0,
        "describe reads the same"
    );
    e.collect_garbage(crate::RetentionPolicy::new(86_400, 86_400)).unwrap();
    assert_eq!(summary(&e).total_bytes, bytes, "the first retention pass took them");
}

/// Commits refresh only the touched logical names rather than rescanning the catalogue: plain DDL
/// triggers no unbound-stage refresh at all, and stage create/write/parked-bind/bind/abandon/drop
/// on `orders` never rescans `shipments` while staying exact against a full measure.
#[test]
fn commit_refresh_touches_only_affected_names_and_stays_exact_across_lifecycle() {
    let (e, _d) = engine();
    e.create_collection(DB, "orders").unwrap();
    e.create_collection(DB, "shipments").unwrap();
    e.create_collection(DB, "customers").unwrap();

    let ship_stage = "shipments.__stg.keep1";
    let s_ship = e.create_stage(DB, ship_stage, MergePolicy::Document, a_minute_away()).unwrap();
    e.insert(&s_ship, bson::doc! { "_id": "sh1", "v": "untouched stage payload" }).unwrap();
    e.measure_unbound_stages().unwrap();
    let ship_bytes = summary(&e).total_bytes;
    assert!(ship_bytes > 0);
    assert_eq!(summary(&e).count, 1);

    let full_scans_before = e.unbound_stages_full_scans_for_test();
    let measurements_before = e.unbound_stages_measurements();
    e.take_unbound_stages_scanned_names_for_test();

    // Plain DDL creates must perform zero unbound-stage scans (neither full nor per-name).
    for i in 0..20 {
        e.create_collection(DB, &format!("plain_{i}")).unwrap();
    }
    assert_eq!(
        e.unbound_stages_full_scans_for_test(),
        full_scans_before,
        "plain creates perform no full scan"
    );
    assert_eq!(
        e.unbound_stages_measurements(),
        measurements_before,
        "plain creates trigger no unbound-stage refresh"
    );
    assert!(e.take_unbound_stages_scanned_names_for_test().is_empty());

    let assert_only_orders_scanned = |step: &str| {
        assert_eq!(
            e.unbound_stages_full_scans_for_test(),
            full_scans_before,
            "{step}: no full catalogue scan on commit"
        );
        let scanned = e.take_unbound_stages_scanned_names_for_test();
        assert!(!scanned.is_empty(), "{step}: orders was refreshed");
        assert!(
            scanned.iter().all(|(db, logical)| db == DB && logical == "orders"),
            "{step}: untouched collections must not be rescanned; saw {scanned:?}"
        );
    };

    // 1. Create two stages on `orders` and write docs to them.
    let s1 = e.create_stage(DB, STAGE, MergePolicy::Document, Hlc::ZERO).unwrap();
    e.insert(&s1, bson::doc! { "_id": "o1", "v": "one" }).unwrap();
    assert_eq!(summary(&e).count, 2);
    assert_eq!(summary(&e).total_bytes, ship_bytes);
    assert_only_orders_scanned("create s1");

    let s2 = e.create_stage(DB, LATER, MergePolicy::Document, a_minute_away()).unwrap();
    e.insert(&s2, bson::doc! { "_id": "o2", "v": "two" }).unwrap();
    assert_eq!(summary(&e).count, 3);
    assert_eq!(summary(&e).total_bytes, ship_bytes);
    assert_only_orders_scanned("create s2");

    // 2. Park a binding for s2 (stamped above the latest oplog entry after the staged insert):
    // s2 leaves unbound count without rescanning `shipments`.
    let latest = everything(&e).into_iter().last().unwrap();
    let bind2 = bind_above(&e, &latest, LATER);
    e.apply_batch(std::slice::from_ref(&bind2)).unwrap();
    assert_eq!(summary(&e).count, 2);
    assert_eq!(summary(&e).total_bytes, ship_bytes);
    assert_only_orders_scanned("park bind2");

    // 3. Release bind2 in a window: s1 (clamped deadline) is doomed and buried; only shipments remains.
    window(&e, &[bind2]);
    assert_eq!(summary(&e).count, 1);
    assert_eq!(summary(&e).total_bytes, ship_bytes);
    assert_only_orders_scanned("release bind2");

    // 4. Create and abandon a third stage on `orders`.
    let s3 = "orders.__stg.a3";
    e.create_stage(DB, s3, MergePolicy::Document, a_minute_away()).unwrap();
    assert_eq!(summary(&e).count, 2);
    assert_only_orders_scanned("create s3");
    assert!(e.abandon_stage_of_this_origin(DB, s3, &|| true).unwrap());
    assert_eq!(summary(&e).count, 1);
    assert_eq!(summary(&e).total_bytes, ship_bytes);
    assert_only_orders_scanned("abandon s3");

    // 5. Create a fourth stage with clamped deadline and drop `orders`: s4 is buried by the drop.
    let s4 = "orders.__stg.a4";
    e.create_stage(DB, s4, MergePolicy::Document, Hlc::ZERO).unwrap();
    assert_eq!(summary(&e).count, 2);
    assert_only_orders_scanned("create s4");
    e.drop_collection(DB, "orders").unwrap();
    assert_eq!(summary(&e).count, 1);
    assert_eq!(summary(&e).total_bytes, ship_bytes);
    assert_only_orders_scanned("drop orders");

    // Full measure must match what incremental updates already held.
    let incremental = summary(&e);
    e.measure_unbound_stages().unwrap();
    assert_eq!(e.unbound_stages_full_scans_for_test(), full_scans_before + 1);
    assert_eq!(summary(&e).count, incremental.count);
    assert_eq!(summary(&e).total_bytes, ship_bytes);

    // 6. Drop the database: buries `ship_stage` and drops count/bytes to 0 without a full scan.
    let full_after_measure = e.unbound_stages_full_scans_for_test();
    e.drop_database(DB).unwrap();
    assert_eq!(summary(&e).count, 0);
    assert_eq!(summary(&e).total_bytes, 0);
    assert_eq!(e.unbound_stages_full_scans_for_test(), full_after_measure);
}

/// `create_collection` enforces duplicate refusal, 64-bit id collision detection, hidden/shadow and
/// stage lifecycle tracking without scanning `COLLECTIONS` on every create.
#[test]
fn create_collection_detects_collisions_duplicates_and_tracks_hidden_stages_and_drops() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");

    {
        let e = Engine::open(&path).unwrap();
        let _orders = e.create_collection(DB, "orders").unwrap();
        // Duplicate create is refused with CollectionExists.
        assert!(matches!(
            e.create_collection(DB, "orders"),
            Err(crate::StorageError::Core(kimmy_core::Error::CollectionExists { .. }))
        ));

        // Hidden system collection + unbound stage + drop/recreate keep counts accurate.
        let hidden = e.create_system_collection(DB, "__internal").unwrap();
        assert_eq!(hidden.name, "__internal");
        e.create_stage(DB, STAGE, MergePolicy::Document, a_minute_away()).unwrap();
        assert_eq!(summary(&e).count, 1);
        assert!(e.abandon_stage_of_this_origin(DB, STAGE, &|| true).unwrap());
        assert_eq!(summary(&e).count, 0);

        // Creating many collections stays exact and does not affect unbound-stage count.
        for i in 0..250 {
            let c = e.create_collection(DB, &format!("tenant_{i}")).unwrap();
            assert_eq!(c.id, CollectionId::derive(DB, &format!("tenant_{i}")));
        }
        assert_eq!(summary(&e).count, 0);

        // Drop and recreate a plain collection reuses the same derived id cleanly.
        let plain = e.create_collection(DB, "plain_recreate").unwrap();
        e.drop_collection(DB, "plain_recreate").unwrap();
        let recreated = e.create_collection(DB, "plain_recreate").unwrap();
        assert_eq!(recreated.id, plain.id);

        // Dropping and recreating `orders` (which had register history) succeeds cleanly too.
        e.drop_collection(DB, "orders").unwrap();
        let _ = e.create_collection(DB, "orders").unwrap();
        assert_eq!(summary(&e).count, 0);

        // Plant a synthetic row under `app.occupant` whose stored `CollectionMeta.id` collides
        // with `CollectionId::derive(DB, "colliding")` so we can verify collision refusal after open.
        let colliding_id = CollectionId::derive(DB, "colliding");
        let forged = crate::CollectionMeta::new(
            colliding_id,
            DB,
            "occupant",
            Hlc::new(physical_now_ms(), 0),
            None,
        );
        let txn = e.begin_write(crate::WriterHolder::Ddl).unwrap();
        {
            let mut table = txn.open_table(crate::tables::COLLECTIONS).unwrap();
            table
                .insert((DB, "occupant"), serde_json::to_vec(&forged).unwrap().as_slice())
                .unwrap();
        }
        txn.note_collection_written(&forged);
        txn.commit().unwrap();
    }

    // Reopen: `Engine::open` seeds `collection_names` from `COLLECTIONS`, including the forged id.
    let e = Engine::open(&path).unwrap();
    let err = e
        .create_collection(DB, "colliding")
        .expect_err("a colliding collection id must be refused");
    assert!(
        matches!(&err, crate::StorageError::Corrupt(msg) if msg.contains("collides with app.occupant")),
        "expected Corrupt collision error naming app.occupant, got {err:?}"
    );

    // Dropping `app.occupant` removes its id from `collection_names`, allowing `app.colliding` to be created.
    e.drop_collection(DB, "occupant").unwrap();
    let created = e.create_collection(DB, "colliding").unwrap();
    assert_eq!(created.id, CollectionId::derive(DB, "colliding"));
}

/// The cost of the reads as the catalogue grows and as an unbound stage fills (ignored; run by name with `--nocapture`).
///
/// For each `KIMMY_COST_COLLECTIONS` (comma separated, default 1000,10000,100000) it builds a store with that many plain collections
/// and `KIMMY_COST_STAGES` (default 1000) other names, each served from its own stage and with that stage's row and binding; then one
/// alive unbound stage of `orders` holding `KIMMY_COST_DOCS` documents (default 50000). It prints what a scrape's read, a describe's
/// list, a measure without bytes and a measure with them cost. The build is linear in what it writes: the collections are rows of the
/// collections table made in one transaction per chunk, and each name carries one binding, so no write reads a long timeline.
#[test]
#[ignore]
fn unbound_stages_cost_by_catalogue_size_and_stage_size() {
    use kimmy_core::{RegisterEvent, StageInfo, StageMeta};
    use redb::{ReadableDatabase, ReadableTable};
    use std::time::Instant;
    let env_list = |name: &str, default: &[u64]| -> Vec<u64> {
        std::env::var(name)
            .ok()
            .map(|s| s.split(',').map(|x| x.parse().unwrap()).collect())
            .unwrap_or_else(|| default.to_vec())
    };
    let catalogues = env_list("KIMMY_COST_COLLECTIONS", &[1_000, 10_000, 100_000]);
    let stages_n = env_list("KIMMY_COST_STAGES", &[1_000])[0];
    let docs_n: usize =
        std::env::var("KIMMY_COST_DOCS").ok().map(|s| s.parse().unwrap()).unwrap_or(50_000);
    let median = |f: &dyn Fn()| {
        let mut v: Vec<u128> = (0..7)
            .map(|_| {
                let t = Instant::now();
                f();
                t.elapsed().as_micros()
            })
            .collect();
        v.sort_unstable();
        v[3]
    };
    for &collections_n in &catalogues {
        let (e, _d) = engine();
        e.create_collection(DB, "orders").unwrap();
        // what a collection row holds, copied: the measure reads the keys of the collections table and nothing of a row's value
        let row: Vec<u8> = {
            let txn = e.db().begin_read().unwrap();
            let table = txn.open_table(crate::tables::COLLECTIONS).unwrap();
            let held = table.get((DB, "orders")).unwrap().unwrap();
            held.value().to_vec()
        };
        let node = e.node_id();
        let epoch = e.epoch();
        let base = physical_now_ms().saturating_sub(2 * stages_n + 1_000);
        let mut k = 0;
        while k < collections_n {
            let end = (k + 20_000).min(collections_n);
            let txn = e.begin_write(crate::WriterHolder::Ddl).unwrap();
            {
                let mut table = txn.open_table(crate::tables::COLLECTIONS).unwrap();
                for j in k..end {
                    table.insert((DB, format!("c{j:09}").as_str()), row.as_slice()).unwrap();
                }
            }
            txn.commit().unwrap();
            k = end;
        }
        let mut k = 0;
        while k < stages_n {
            let end = (k + 5_000).min(stages_n);
            let txn = e.begin_write(crate::WriterHolder::Ddl).unwrap();
            for j in k..end {
                let logical = format!("n{j:09}");
                let physical = format!("{logical}{}{j:08x}", kimmy_core::swap::STAGE_NAME_MARK);
                let created = Stamp::new(Hlc::new(base + 2 * j, 0), node, epoch);
                let info = StageInfo { deadline: Hlc::new(base + 2 * j + 30_000, 0) };
                crate::register::write_stage_row(&txn, DB, &physical, &StageMeta { created, info })
                    .unwrap();
                let bound = Stamp::new(Hlc::new(base + 2 * j + 1, 0), node, epoch);
                crate::register::put(
                    &txn,
                    DB,
                    &logical,
                    bound,
                    RegisterEvent::Bind { physical: physical.clone() },
                )
                .unwrap();
                txn.open_table(crate::tables::COLLECTIONS)
                    .unwrap()
                    .insert((DB, physical.as_str()), row.as_slice())
                    .unwrap();
            }
            txn.commit().unwrap();
            k = end;
        }
        e.measure_unbound_stages().unwrap();
        assert_eq!(summary(&e).count, 0, "premise: nothing unbound");
        let at_rest = (
            median(&|| {
                summary(&e);
            }),
            median(&|| {
                drop(e.unbound_stages_for(DB, "orders", crate::WalkScope::Request).unwrap())
            }),
            median(&|| e.refresh_unbound_stages(crate::WalkScope::Background, false).unwrap()),
        );
        let inflight = e
            .create_stage(
                DB,
                &format!("orders{}inflight", kimmy_core::swap::STAGE_NAME_MARK),
                MergePolicy::Document,
                Hlc::new(physical_now_ms() + 600_000, 0),
            )
            .unwrap();
        let mut i = 0usize;
        while i < docs_n {
            let batch: Vec<bson::Document> = (i..(i + 1_000).min(docs_n))
                .map(|x| bson::doc! { "_id": x as i64, "sku": format!("sku-{x:08}"), "qty": x as i64, "note": "a modest payload of some sixty bytes for each document" })
                .collect();
            e.insert_many(&inflight, batch).unwrap();
            i += 1_000;
        }
        let filling = (
            median(&|| {
                summary(&e);
            }),
            median(&|| {
                drop(e.unbound_stages_for(DB, "orders", crate::WalkScope::Request).unwrap())
            }),
            median(&|| e.refresh_unbound_stages(crate::WalkScope::Background, false).unwrap()),
            median(&|| e.measure_unbound_stages().unwrap()),
        );
        eprintln!(
            "unbound stages cost: collections={collections_n} stages={stages_n} docs={docs_n} at_rest_us(scrape,describe,measure)={at_rest:?} filling_us(scrape,describe,measure,measure_with_bytes)={filling:?} bytes={}",
            summary(&e).total_bytes
        );
    }
}
