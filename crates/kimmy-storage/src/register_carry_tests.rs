//! Tests for swap register carry sizing and quarter/half warnings (`register_carry.rs`).

use kimmy_core::{
    CollectionBind, CollectionId, CollectionRef, Hlc, MergePolicy, OpKind, OplogEntry,
    RegisterEvent, Stamp, VersionVector,
};
use redb::ReadableDatabase;

use crate::gc::RetentionPolicy;
use crate::register_carry::{
    REGISTER_CARRY_WARN_EVERY_MS, RegisterCarryState, WarningBand, measure_register_carry_in,
    register_limit, warning_message,
};
use crate::snapshot::{CARRIED_ROW_FRAME, SNAPSHOT_PAGE_BYTES};
use crate::{Engine, PeerWindow, SyncOutcome, WalkScope, WriterHolder, physical_now_ms};

const DB: &str = "app";
const COLL: &str = "orders";
const STAGE1: &str = "orders.__stg.a1";
const STAGE2: &str = "orders.__stg.a2";

fn open_at(dir: &std::path::Path) -> Engine {
    Engine::open(&dir.join("kimmy.redb")).expect("open engine")
}

fn new_engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let e = open_at(dir.path());
    (e, dir)
}

fn creation_of(e: &Engine, physical: &str) -> OplogEntry {
    e.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background)
        .unwrap()
        .entries
        .into_iter()
        .find(|entry| {
            entry.kind == OpKind::CreateCollection
                && entry.collection == CollectionId::derive(DB, physical)
        })
        .expect("stage creation entry")
}

fn bind_of(origin: &Engine, stage: &str, wall_ms: u64) -> OplogEntry {
    OplogEntry {
        stamp: Stamp::new(Hlc::new(wall_ms, 0), origin.node_id(), origin.epoch()),
        kind: OpKind::BindCollection,
        collection: CollectionId::derive(DB, COLL),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&CollectionBind {
                db: DB.into(),
                name: COLL.into(),
                physical: stage.into(),
            })
            .unwrap(),
        ),
        meta: None,
    }
}

fn drop_of(origin: &Engine, wall_ms: u64) -> OplogEntry {
    OplogEntry {
        stamp: Stamp::new(Hlc::new(wall_ms, 0), origin.node_id(), origin.epoch()),
        kind: OpKind::DropCollection,
        collection: CollectionId::derive(DB, COLL),
        doc_id: None,
        body: Some(bson::serialize_to_vec(&CollectionRef::new(DB, COLL)).unwrap()),
        meta: None,
    }
}

fn apply_window(member: &Engine, entries: &[OplogEntry]) {
    let mut theirs = VersionVector::default();
    for entry in entries {
        theirs.observe(entry.stamp);
    }
    let mine = member.witnessed_vector().unwrap();
    let mut outcome = SyncOutcome::default();
    member
        .apply_peer_window_into(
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
}

/// Walk every page of a whole-database snapshot via `snapshot_page`, reconstruct the full
/// register carry (paged stage/event rows plus the last page's `RegisterCarry` and the
/// `REGISTER_NAMES` rows referenced by events), and verify `snapshot_page` recorded the exact
/// same byte total in `register_carry_state`.
fn snapshot_carry_encoded_bytes(e: &Engine) -> usize {
    let mut cursor = None;
    let mut events_bytes: Vec<(serde_bytes::ByteBuf, serde_bytes::ByteBuf)> = Vec::new();
    let mut stages_bytes: Vec<(serde_bytes::ByteBuf, serde_bytes::ByteBuf)> = Vec::new();
    let page = loop {
        let p = e.snapshot_page(cursor, None).unwrap();
        for row in &p.carried {
            match row.table {
                crate::snapshot::CARRY_REGISTER_EVENTS => {
                    events_bytes.push((row.key.clone(), row.value.clone()));
                }
                crate::snapshot::CARRY_REGISTER_STAGES => {
                    stages_bytes.push((row.key.clone(), row.value.clone()));
                }
                _ => {}
            }
        }
        cursor = p.next.clone();
        if cursor.is_none() {
            break p;
        }
    };
    let mut register = page.register.expect("last page carries the register");
    register.events = events_bytes;
    register.stages = stages_bytes;
    let txn = e.db().begin_read().unwrap();
    let events = register.events.iter().map(|(k, v)| (k.as_slice(), v.as_slice()));
    let names_bytes: usize = crate::register::names_rows_of_events(&txn, events)
        .unwrap()
        .iter()
        .map(|(_, key, value)| key.len() + value.len() + CARRIED_ROW_FRAME)
        .sum();
    let expected = register.encoded_len() + names_bytes;
    assert_eq!(
        e.register_carry_state.bytes() as usize,
        expected,
        "snapshot_page recorded the built carry size"
    );
    expected
}

#[test]
fn register_limit_returns_the_five_minute_budget_default() {
    assert_eq!(register_limit(), SNAPSHOT_PAGE_BYTES);
    assert_eq!(register_limit(), 63 * 1024 * 1024);
}

#[test]
fn the_gauge_measures_the_register_directly_without_serving_a_snapshot() {
    let (empty, _d0) = new_engine();
    let empty_before = empty.snapshot_register_carry_bytes() as usize;
    let empty_built = snapshot_carry_encoded_bytes(&empty);
    assert_eq!(
        empty_before, empty_built,
        "an empty member measures its register directly before serving any snapshot"
    );

    let (origin, _da) = new_engine();
    let deadline = Hlc::new(physical_now_ms() + 60_000, 0);
    origin.create_stage(DB, STAGE1, MergePolicy::Document, deadline).unwrap();
    let creation = creation_of(&origin, STAGE1);

    let (member, _dm) = new_engine();
    let orders = member.create_collection(DB, COLL).unwrap();
    let wall = orders.created.wall_ms.max(creation.stamp.hlc.wall_ms).max(physical_now_ms()) + 10;
    let bind = bind_of(&origin, STAGE1, wall);
    member.apply_batch(std::slice::from_ref(&creation)).unwrap();
    apply_window(&member, std::slice::from_ref(&bind));

    // Measure the register BEFORE `member` has ever served a snapshot.
    let before_snapshot = member.refresh_register_carry_at(physical_now_ms()).unwrap() as usize;
    assert!(before_snapshot > empty_before, "swapped register is larger than an empty one");
    let built = snapshot_carry_encoded_bytes(&member);
    assert_eq!(
        before_snapshot, built,
        "zero-copy register measurement matches the built snapshot carry byte for byte"
    );
}

#[test]
fn the_zero_copy_measure_matches_the_built_carry_across_every_row_kind() {
    let (origin, _da) = new_engine();
    let deadline = Hlc::new(physical_now_ms() + 60_000, 0);
    origin.create_stage(DB, STAGE1, MergePolicy::Document, deadline).unwrap();
    origin.create_stage(DB, STAGE2, MergePolicy::Document, deadline).unwrap();
    let c1 = creation_of(&origin, STAGE1);
    let c2 = creation_of(&origin, STAGE2);

    let (member, _dm) = new_engine();
    let orders = member.create_collection(DB, COLL).unwrap();
    let base = orders
        .created
        .wall_ms
        .max(c1.stamp.hlc.wall_ms)
        .max(c2.stamp.hlc.wall_ms)
        .max(physical_now_ms())
        + 10;
    member.apply_batch(&[c1, c2]).unwrap();

    // 1. Active stages only (no events yet).
    let m1 = measure_register_carry_in(&member.db().begin_read().unwrap()).unwrap();
    assert_eq!(m1.stage_rows, 2);
    assert_eq!(m1.events, 0);
    assert_eq!(m1.bytes, snapshot_carry_encoded_bytes(&member));

    // 2. Bind STAGE1 (populates REGISTER + REGISTER_NAMES for identity), then bind STAGE2
    //    (buries STAGE1 so `not_alive_stage_ids` is non-empty).
    let b1 = bind_of(&origin, STAGE1, base);
    let b2 = bind_of(&origin, STAGE2, base + 5);
    apply_window(&member, &[b1, b2]);
    let m2 = measure_register_carry_in(&member.db().begin_read().unwrap()).unwrap();
    assert_eq!(m2.stage_rows, 2);
    assert!(m2.events >= 2);
    assert_eq!(m2.bytes, snapshot_carry_encoded_bytes(&member));

    // 3. Logical drop followed by recreation (adds LogicalDrop + Create events, a physical
    //    names row for the recreation, and a buried stage in `not_alive_stage_ids`).
    let drop_entry = drop_of(&origin, base + 10);
    apply_window(&member, std::slice::from_ref(&drop_entry));
    member.create_collection(DB, COLL).unwrap();
    // 4. Add a non-empty `REGISTER_POST` row so the post-drop table is covered too.
    {
        let txn = member.begin_write(WriterHolder::Ddl).unwrap();
        let post = crate::register::PostRow {
            validator_changed: Some(Stamp::new(
                Hlc::new(base + 20, 0),
                member.node_id(),
                member.epoch(),
            )),
            ..Default::default()
        };
        crate::register::write_post_row(&txn, DB, COLL, &post).unwrap();
        txn.commit().unwrap();
    }
    let txn = member.db().begin_read().unwrap();
    let has_create = crate::register::carried_rows(&txn, crate::register::Carried::Register)
        .unwrap()
        .iter()
        .any(|(_, v)| matches!(RegisterEvent::decode(v), Ok(RegisterEvent::Create { .. })));
    let has_post =
        !crate::register::carried_rows(&txn, crate::register::Carried::Post).unwrap().is_empty();
    let has_not_alive = !crate::register::not_alive_stage_ids(&txn).unwrap().is_empty();
    assert!(has_create, "premise: recreation wrote a Create register event");
    assert!(has_post, "premise: REGISTER_POST holds a row");
    assert!(has_not_alive, "premise: buried stage populates not_alive_stage_ids");

    let m3 = measure_register_carry_in(&txn).unwrap();
    drop(txn);
    assert_eq!(
        m3.bytes,
        snapshot_carry_encoded_bytes(&member),
        "zero-copy measurement matches across events, stages, not_alive, names, recreations, and post rows"
    );
}

#[test]
fn reopening_a_store_populates_the_gauge_at_open() {
    let dir = tempfile::tempdir().unwrap();
    let expected;
    {
        let (origin, _da) = new_engine();
        let deadline = Hlc::new(physical_now_ms() + 60_000, 0);
        let stg = "orders.__stg.reopen1";
        origin.create_stage(DB, stg, MergePolicy::Document, deadline).unwrap();
        let creation = creation_of(&origin, stg);

        let member = open_at(dir.path());
        let orders = member.create_collection(DB, COLL).unwrap();
        let wall =
            orders.created.wall_ms.max(creation.stamp.hlc.wall_ms).max(physical_now_ms()) + 10;
        let bind = bind_of(&origin, stg, wall);
        member.apply_batch(std::slice::from_ref(&creation)).unwrap();
        apply_window(&member, std::slice::from_ref(&bind));
        expected = member.refresh_register_carry_at(physical_now_ms()).unwrap();
    }

    let reopened = open_at(dir.path());
    // Check the cached atomic populated during `Engine::open` before any scrape or snapshot.
    assert_eq!(reopened.register_carry_state.bytes(), expected);
    assert_eq!(reopened.snapshot_register_carry_bytes(), expected);
}

#[test]
fn quarter_and_half_warnings_have_independent_hourly_rate_limits() {
    let state = RegisterCarryState::new();
    let limit = 1_000;
    let t0 = 10_000_000_u64;

    // Below a quarter (249 * 4 = 996 < 1000): no warning.
    state.record(249, 1, 1, limit, t0);
    assert_eq!(state.bytes(), 249);
    assert_eq!(
        (state.quarter_warnings(), state.half_warnings(), state.warnings_total()),
        (0, 0, 0)
    );

    // At exactly a quarter (250 * 4 = 1000): quarter warning fires once.
    state.record(250, 1, 1, limit, t0 + 1);
    assert_eq!(
        (state.quarter_warnings(), state.half_warnings(), state.warnings_total()),
        (1, 0, 1)
    );

    // Repeated inside the hour (59m59.999s later): suppressed.
    state.record(499, 2, 2, limit, t0 + 1 + REGISTER_CARRY_WARN_EVERY_MS - 1);
    assert_eq!(
        (state.quarter_warnings(), state.half_warnings(), state.warnings_total()),
        (1, 0, 1)
    );

    // One full hour after the quarter warning: quarter fires again.
    let t_q2 = t0 + 1 + REGISTER_CARRY_WARN_EVERY_MS;
    state.record(300, 2, 2, limit, t_q2);
    assert_eq!(
        (state.quarter_warnings(), state.half_warnings(), state.warnings_total()),
        (2, 0, 2)
    );

    // Crossing into half (500 * 2 = 1000) ONLY 1 ms after the quarter warning:
    // half has its own hourly timer so it fires IMMEDIATELY.
    state.record(500, 3, 3, limit, t_q2 + 1);
    assert_eq!(
        (state.quarter_warnings(), state.half_warnings(), state.warnings_total()),
        (2, 1, 3)
    );

    // Repeated at/above half inside the hour: suppressed (and does not fall back to quarter).
    state.record(800, 4, 4, limit, t_q2 + 1 + REGISTER_CARRY_WARN_EVERY_MS - 1);
    assert_eq!(
        (state.quarter_warnings(), state.half_warnings(), state.warnings_total()),
        (2, 1, 3)
    );

    // One full hour after the half warning: half fires again.
    state.record(800, 4, 4, limit, t_q2 + 1 + REGISTER_CARRY_WARN_EVERY_MS);
    assert_eq!(
        (state.quarter_warnings(), state.half_warnings(), state.warnings_total()),
        (2, 2, 4)
    );
}

#[test]
fn retention_pass_refreshes_the_gauge_and_emits_threshold_warnings() {
    let (origin, _da) = new_engine();
    let deadline = Hlc::new(physical_now_ms() + 60_000, 0);
    origin.create_stage(DB, STAGE1, MergePolicy::Document, deadline).unwrap();
    let creation = creation_of(&origin, STAGE1);

    let (member, _dm) = new_engine();
    let orders = member.create_collection(DB, COLL).unwrap();
    let wall = orders.created.wall_ms.max(creation.stamp.hlc.wall_ms).max(physical_now_ms()) + 10;
    let bind = bind_of(&origin, STAGE1, wall);
    member.apply_batch(std::slice::from_ref(&creation)).unwrap();
    apply_window(&member, std::slice::from_ref(&bind));

    let size = measure_register_carry_in(&member.db().begin_read().unwrap()).unwrap().bytes;
    let t0 = wall + 100;
    let policy = RetentionPolicy { oplog_secs: 86_400, tombstone_secs: 86_400 };

    // Set limit so `size` is in the quarter band (`[limit/4, limit/2)`), and trigger only via GC.
    member.set_snapshot_page_bytes_for_test(Some(size * 3));
    assert_eq!(member.register_carry_warnings(), 0, "premise: no warning yet");
    member.collect_garbage_at(t0, policy).unwrap();
    assert_eq!(member.register_carry_state.bytes() as usize, size);
    assert_eq!(member.register_carry_quarter_warnings(), 1);
    assert_eq!(member.register_carry_half_warnings(), 0);

    // Lower limit so `size` is in the half band; GC immediately emits the half warning.
    member.set_snapshot_page_bytes_for_test(Some(size + 1));
    member.collect_garbage_at(t0 + 1_000, policy).unwrap();
    assert_eq!(member.register_carry_quarter_warnings(), 1);
    assert_eq!(member.register_carry_half_warnings(), 1);
    assert_eq!(member.register_carry_warnings(), 2);
}

#[test]
fn the_warning_messages_match_the_ruled_wording_and_never_say_cannot_be_served() {
    let q = warning_message(WarningBand::Quarter, 16_777_216);
    let h = warning_message(WarningBand::Half, 33_554_432);
    assert_eq!(
        q,
        "the swap register is 16777216 bytes, a quarter of what a joining member takes in five \
         minutes; a join still works and takes longer; retention compacts superseded history past \
         tombstone_retention_secs"
    );
    assert_eq!(
        h,
        "the swap register is 33554432 bytes, half of what a joining member takes in five \
         minutes; a join still works and takes longer; retention compacts superseded history past \
         tombstone_retention_secs"
    );
    assert!(!q.contains("cannot be served"));
    assert!(!h.contains("cannot be served"));
}

#[test]
fn a_scrape_reads_the_stored_size_and_the_retention_pass_refreshes_it() {
    let (origin, _da) = new_engine();
    let deadline = Hlc::new(physical_now_ms() + 60_000, 0);
    origin.create_stage(DB, STAGE1, MergePolicy::Document, deadline).unwrap();
    let creation = creation_of(&origin, STAGE1);

    let (member, _dm) = new_engine();
    let orders = member.create_collection(DB, COLL).unwrap();
    let wall = orders.created.wall_ms.max(creation.stamp.hlc.wall_ms).max(physical_now_ms()) + 10;
    let at_open = member.snapshot_register_carry_bytes();
    let measured = member.register_carry_measurements();
    assert!(measured >= 1, "premise: opening the store measured the register");

    // The register grows, and no pass, open or snapshot has measured it since.
    member.apply_batch(std::slice::from_ref(&creation)).unwrap();
    apply_window(&member, std::slice::from_ref(&bind_of(&origin, STAGE1, wall)));
    let grown = measure_register_carry_in(&member.db().begin_read().unwrap()).unwrap().bytes as u64;
    assert!(grown > at_open, "premise: the swap made the register larger");

    // A scrape reads the stored value: the old size, and not one more measurement.
    assert_eq!(member.snapshot_register_carry_bytes(), at_open);
    assert_eq!(member.snapshot_register_carry_bytes(), at_open);
    assert_eq!(member.register_carry_measurements(), measured, "a scrape measured the register");

    // The next retention pass measures it, and the scrape then reads the new size.
    let policy = RetentionPolicy { oplog_secs: 86_400, tombstone_secs: 86_400 };
    member.collect_garbage_at(wall + 100, policy).unwrap();
    assert_eq!(member.register_carry_measurements(), measured + 1);
    assert_eq!(member.snapshot_register_carry_bytes(), grown);
    assert_eq!(
        member.register_carry_measurements(),
        measured + 1,
        "and reading it measured nothing"
    );
}

/// A pass that stops at an earlier step still refreshes the carry: otherwise a pass that keeps failing freezes the gauge and its
/// warnings at the last pass that got as far as the end.
#[test]
fn a_retention_pass_that_fails_at_an_earlier_step_still_refreshes_the_register_carry() {
    let (origin, _da) = new_engine();
    let deadline = Hlc::new(physical_now_ms() + 60_000, 0);
    origin.create_stage(DB, STAGE1, MergePolicy::Document, deadline).unwrap();
    let creation = creation_of(&origin, STAGE1);

    let (member, _dm) = new_engine();
    let orders = member.create_collection(DB, COLL).unwrap();
    let wall = orders.created.wall_ms.max(creation.stamp.hlc.wall_ms).max(physical_now_ms()) + 10;
    let at_open = member.snapshot_register_carry_bytes();
    let measured = member.register_carry_measurements();

    member.apply_batch(std::slice::from_ref(&creation)).unwrap();
    apply_window(&member, std::slice::from_ref(&bind_of(&origin, STAGE1, wall)));
    let grown = measure_register_carry_in(&member.db().begin_read().unwrap()).unwrap().bytes as u64;
    assert!(grown > at_open, "premise: the swap made the register larger");
    assert_eq!(member.snapshot_register_carry_bytes(), at_open, "premise: nothing has measured it");

    // The stop signal has arrived, so the pass's first scan, of the oplog, ends with an error.
    // Every oplog entry is older than the cutoff, so the scan has a row to stop at.
    member.stop_walks();
    let policy = RetentionPolicy { oplog_secs: 0, tombstone_secs: 86_400 };
    let failed = member.collect_garbage_at(wall + 100, policy);
    assert!(
        matches!(failed, Err(crate::StorageError::Stopping(_))),
        "premise: the pass fails at its oplog scan: {failed:?}"
    );

    assert_eq!(member.register_carry_measurements(), measured + 1, "the failed pass measured");
    assert_eq!(member.snapshot_register_carry_bytes(), grown, "and stored the size it found");
}
