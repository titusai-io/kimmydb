//! Unit tests for swap register compaction: floor-event preservation, `OUT_LATE_FROM` durability,
//! buried stage skew window, `REGISTER_NAMES` cleanup, in-flight snapshot skip, horizon and metric
//! updates, two-sided `buried_here`, atomic paged snapshot carry, register detector agreement
//! across compacted vs uncompacted peers, and backup/restore preservation.

use std::collections::BTreeSet;

use bson::doc;
use kimmy_core::{
    CollectionBind, CollectionCreate, CollectionId, CollectionRef, DocId, Hlc, MergePolicy, OpKind,
    OplogEntry, OutLoss, RegisterEvent, StageInfo, Stamp, VersionVector,
};
use redb::ReadableDatabase;

use crate::clock_bound::DEFAULT_MAX_CLOCK_SKEW_MS;
use crate::gc::RetentionPolicy;
use crate::out_loss::{Carried, Record};
use crate::register_detector::{
    DropCompareReply, PassedMarks, RegisterDetectorAsk, RegisterDetectorFinding,
    RegisterDetectorReply, RegisterDetectorReplyWithState, RegisterStateReply,
};
use crate::snapshot::SnapshotProgress;
use crate::{Engine, PeerWindow, SyncOutcome, WalkScope, WriterHolder, physical_now_ms};

const DB: &str = "app";
const COLL: &str = "orders";

fn new_engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let e = Engine::open(&dir.path().join("kimmy.redb")).expect("open engine");
    (e, dir)
}

fn all_entries(e: &Engine) -> Vec<OplogEntry> {
    e.entries_for_peer(Hlc::ZERO, 100_000, WalkScope::Background).unwrap().entries
}

fn apply_window_with_vv(member: &Engine, entries: &[OplogEntry], theirs: &VersionVector) {
    let mine = member.witnessed_vector().unwrap();
    let scanned_to = entries
        .iter()
        .map(|e| e.stamp.hlc)
        .chain(theirs.iter().map(|(_, h)| h))
        .max()
        .unwrap_or(Hlc::ZERO);
    let mut outcome = SyncOutcome::default();
    member
        .apply_peer_window_into(
            theirs,
            Some(&mine),
            entries,
            PeerWindow { scanned_to, exhausted: true, passed_through: None, asked_partial: false },
            &mut outcome,
        )
        .unwrap();
    assert!(outcome.unknown.is_none(), "unexpected unknown collection: {outcome:?}");
}

fn apply_window(member: &Engine, entries: &[OplogEntry]) {
    let mut theirs = member.witnessed_vector().unwrap();
    for entry in entries {
        theirs.observe(entry.stamp);
    }
    apply_window_with_vv(member, entries, &theirs);
}

fn sync_pair(a: &Engine, b: &Engine) {
    for (to, from) in [(a, b), (b, a)] {
        let mine = to.witnessed_figure().unwrap();
        let theirs = from.figure_vector().unwrap();
        let window = from
            .entries_for_peer_holding(Hlc::ZERO, 100_000, Some(&mine), WalkScope::Background)
            .unwrap();
        let mut outcome = SyncOutcome::default();
        to.apply_peer_window_into(
            &theirs,
            Some(&mine),
            &window.entries,
            PeerWindow {
                scanned_to: window.scanned_to,
                exhausted: window.exhausted,
                passed_through: None,
                asked_partial: false,
            },
            &mut outcome,
        )
        .unwrap();
        assert!(outcome.unknown.is_none(), "unexpected unknown collection: {outcome:?}");
    }
}

fn stage_name(logical: &str, suffix: &str) -> String {
    format!("{logical}.__stg.{suffix}")
}

fn make_stage_and_bind(
    e: &Engine,
    logical: &str,
    stage: &str,
    policy: MergePolicy,
    bind_wall_ms: u64,
    deadline_wall_ms: u64,
    doc_val: &str,
) -> Stamp {
    let meta = e.create_stage(DB, stage, policy, Hlc::new(deadline_wall_ms, 0)).unwrap();
    e.insert(&meta, doc! { "_id": 1_i64, "v": doc_val }).unwrap();
    let stamp = Stamp::new(Hlc::new(bind_wall_ms, 0), e.node_id(), e.epoch());
    let bind = OplogEntry {
        stamp,
        kind: OpKind::BindCollection,
        collection: CollectionId::derive(DB, logical),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&CollectionBind {
                db: DB.into(),
                name: logical.into(),
                physical: stage.into(),
            })
            .unwrap(),
        ),
        meta: None,
    };
    apply_window(e, &[bind]);
    stamp
}

fn drain_purges(e: &Engine) {
    e.finish_purges_now().unwrap();
}

fn retention_policy() -> RetentionPolicy {
    RetentionPolicy::new(1, 1)
}

fn compacted_count(e: &Engine, table: &str) -> u64 {
    e.register_compacted().into_iter().find(|(t, _)| *t == table).unwrap().1
}

fn buried_count(e: &Engine, cause: &str) -> u64 {
    e.out_buried().into_iter().find(|(c, _)| *c == cause).unwrap().1
}

fn register_snapshot(e: &Engine) -> crate::register::DetectorRegisterSnapshot {
    let txn = e.db().begin_read().unwrap();
    crate::register::detector_read_snapshot(&txn).unwrap()
}

fn check_store_invariants(e: &Engine) {
    let txn = e.begin_write(WriterHolder::Ddl).unwrap();
    crate::register::check_restored(&txn).expect("register check_restored");
    crate::ended_marks::check_restored(&txn).expect("ended_marks check_restored");
}

fn out_loss_rows(e: &Engine, which: Carried) -> Vec<Record> {
    let txn = e.db().begin_read().unwrap();
    crate::out_loss::carried_rows(&txn, which)
        .unwrap()
        .into_iter()
        .map(|(k, v)| match which {
            Carried::Records => crate::out_loss::judge_row(&k, &v).unwrap(),
            Carried::Pending => crate::out_loss::judge_pending_row(&k, &v).unwrap(),
        })
        .collect()
}

fn late_writes_total(e: &Engine) -> u64 {
    e.out_loss_records().into_iter().find(|(k, _)| *k == "late_write").unwrap().1
}

fn oplog_of_kind(e: &Engine, kind: OpKind) -> Vec<OplogEntry> {
    crate::out_loss_late_tests::of_kind(e, kind)
}

fn write_entry(
    origin: &Engine,
    physical: &str,
    doc_id: i64,
    val: &str,
    wall_ms: u64,
) -> OplogEntry {
    let body = bson::serialize_to_vec(&doc! { "_id": doc_id, "v": val }).unwrap();
    OplogEntry {
        stamp: Stamp::new(Hlc::new(wall_ms, 0), origin.node_id(), origin.epoch()),
        kind: OpKind::Insert,
        collection: CollectionId::derive(DB, physical),
        doc_id: Some(DocId::Int64(doc_id)),
        body: Some(body),
        meta: None,
    }
}

fn exchange_detector(
    asker: &Engine,
    responder: &Engine,
    known_peer_horizon: Option<Hlc>,
) -> (RegisterDetectorAsk, RegisterDetectorReply, RegisterDetectorFinding) {
    let peer_vv = responder.witnessed_figure().unwrap();
    let ask =
        asker.register_detector_ask(&peer_vv, known_peer_horizon, &PassedMarks::default()).unwrap();
    let reply =
        responder.register_detector_reply(&ask.cut, ask.drop_bound, &ask.hashes, &[]).unwrap();
    let finding = asker
        .register_detector_finding(&ask.cut, ask.drop_bound, &reply, &PassedMarks::default())
        .unwrap();
    (ask, reply, finding)
}

fn exchange_detector_with_state(
    asker: &Engine,
    responder: &Engine,
    known_peer_horizon: Option<Hlc>,
) -> (RegisterDetectorAsk, RegisterDetectorReplyWithState) {
    let peer_vv = responder.witnessed_figure().unwrap();
    let ask =
        asker.register_detector_ask(&peer_vv, known_peer_horizon, &PassedMarks::default()).unwrap();
    let reply = responder
        .register_detector_reply_with_state(
            &ask.cut,
            ask.drop_bound,
            &ask.hashes,
            &[],
            ask.witnessed_equals_cut,
            ask.state_by_db.as_ref(),
        )
        .unwrap();
    (ask, reply)
}

/// Core compaction rules:
/// - Prefix below `cur` compacts only when both `e_i.hlc < cutoff` and `e_{i+1}.hlc < cutoff`.
/// - Floor event `e_floor` with `e_{floor+1}.hlc >= cutoff` is kept.
/// - Visible head `cur` is never compacted at any cutoff.
/// - Buried stage rows compact once `effective_deadline + DEFAULT_MAX_CLOCK_SKEW_MS < cutoff`.
/// - Unreferenced `REGISTER_NAMES` rows are deleted while referenced names stay.
/// - `META_TOMBSTONE_HORIZON` advances, `register_compacted` increments, and carry bytes drop.
#[test]
fn compaction_preserves_cur_and_floor_event_and_advances_horizon_and_metrics() {
    let (e, _dir) = new_engine();
    let base = physical_now_ms() + 10_000;
    let col = e.create_collection(DB, COLL).unwrap();
    e.insert(&col, doc! { "_id": 1_i64, "v": "v0" }).unwrap();

    let s1 = stage_name(COLL, "s1");
    let s2 = stage_name(COLL, "s2");
    let s3 = stage_name(COLL, "s3");
    let s4 = stage_name(COLL, "s4");

    let t1 = base + 10_000;
    let t2 = base + 20_000;
    let t3 = base + 30_000;
    let t4 = base + 40_000;

    let _b1 = make_stage_and_bind(&e, COLL, &s1, MergePolicy::Document, t1, t1 + 2_000, "v1");
    let _b2 = make_stage_and_bind(&e, COLL, &s2, MergePolicy::Document, t2, t2 + 2_000, "v2");
    let b3 = make_stage_and_bind(&e, COLL, &s3, MergePolicy::Document, t3, t3 + 2_000, "v3");
    let b4 = make_stage_and_bind(&e, COLL, &s4, MergePolicy::Document, t4, t4 + 2_000, "v4");
    drain_purges(&e);

    e.refresh_register_carry_at(t4).unwrap();
    let carry_before = e.snapshot_register_carry_bytes();
    assert!(carry_before > 0);
    let horizon_before = e.tombstone_horizon().unwrap().unwrap_or(Hlc::ZERO);

    // Cutoff strictly between t3 and t4:
    // - b1 (b2 < cutoff) and b2 (b3 < cutoff) compact;
    // - b3 is the floor event (b4 >= cutoff) and MUST stay;
    // - b4 is cur and MUST stay.
    let policy = retention_policy();
    let mid_cutoff_ms = t3 + 5_000;
    e.collect_garbage_at(mid_cutoff_ms + policy.tombstone_secs * 1000, policy).unwrap();
    assert_eq!(compacted_count(&e, "events"), 2, "b1 and b2 compact; b3 is floor, b4 is cur");

    let snap = register_snapshot(&e);
    let logical_id = CollectionId::derive(DB, COLL);
    let kept_stamps: Vec<Stamp> = snap
        .events
        .iter()
        .filter(|(id, _, _, parked)| *id == logical_id && !*parked)
        .map(|(_, s, _, _)| *s)
        .collect();
    assert_eq!(kept_stamps, vec![b3, b4], "floor event b3 and visible head b4 must remain");

    // Horizon advanced to at least mid_cutoff_ms.
    let horizon_mid = e.tombstone_horizon().unwrap().expect("horizon present after compaction");
    assert!(
        horizon_mid >= Hlc::new(mid_cutoff_ms, 0) && horizon_mid > horizon_before,
        "horizon must advance on compaction: before={horizon_before:?} mid={horizon_mid:?}"
    );
    check_store_invariants(&e);

    // Now advance far past t4 and past every buried stage's effective_deadline + skew window.
    let far_cutoff_ms = t4 + 2_000 + DEFAULT_MAX_CLOCK_SKEW_MS + 60_000;
    e.collect_garbage_at(far_cutoff_ms + policy.tombstone_secs * 1000, policy).unwrap();
    assert_eq!(compacted_count(&e, "events"), 3, "b3 compacts now; cur b4 stays");
    assert_eq!(compacted_count(&e, "stages"), 3, "buried stages s1, s2, s3 compact; s4 stays");
    assert_eq!(compacted_count(&e, "names"), 3, "unreferenced names s1, s2, s3 compact");

    let snap2 = register_snapshot(&e);
    let kept_stamps2: Vec<Stamp> = snap2
        .events
        .iter()
        .filter(|(id, _, _, parked)| *id == logical_id && !*parked)
        .map(|(_, s, _, _)| *s)
        .collect();
    assert_eq!(kept_stamps2, vec![b4], "visible head cur must never be compacted");
    assert_eq!(snap2.stages.len(), 1);
    assert_eq!(snap2.stages[0].physical, s4);

    let kept_name_ids: BTreeSet<CollectionId> = snap2.names.iter().map(|(id, _, _)| *id).collect();
    assert!(kept_name_ids.contains(&logical_id));
    assert!(kept_name_ids.contains(&CollectionId::derive(DB, &s4)));
    assert!(!kept_name_ids.contains(&CollectionId::derive(DB, &s1)));
    assert!(!kept_name_ids.contains(&CollectionId::derive(DB, &s2)));
    assert!(!kept_name_ids.contains(&CollectionId::derive(DB, &s3)));

    // Visible collection still resolves and reads cur (v4).
    let resolved = e.resolve(DB, COLL).unwrap();
    assert_eq!(resolved.physical, s4);
    let doc = e.get(&resolved.meta, &DocId::Int64(1)).unwrap().expect("doc present");
    assert_eq!(doc.get_str("v").unwrap(), "v4");

    // Carry bytes strictly dropped after compaction.
    let carry_after = e.snapshot_register_carry_bytes();
    assert!(
        carry_after < carry_before,
        "register carry bytes must drop: before={carry_before} after={carry_after}"
    );
    check_store_invariants(&e);
}

/// While a snapshot pull is in flight (`SNAPSHOT_PROGRESS` persisted), compaction is skipped.
/// Once the pull completes, compaction proceeds cleanly.
#[test]
fn compaction_skipped_when_snapshot_pull_in_flight() {
    let (sender, _ds) = new_engine();
    let (joiner, _dj) = new_engine();
    let base = physical_now_ms() + 10_000;

    // Seed sender with enough documents to span multiple snapshot pages when capped small.
    let scol = sender.create_collection(DB, "seed").unwrap();
    for i in 0..40_i64 {
        let payload = "x".repeat(200);
        sender.insert(&scol, doc! { "_id": i, "p": payload }).unwrap();
    }
    sender.set_snapshot_page_bytes_for_test(Some(4096));

    // Give joiner compactable swap history before starting the pull.
    let jcol = joiner.create_collection(DB, COLL).unwrap();
    joiner.insert(&jcol, doc! { "_id": 1_i64, "v": "v0" }).unwrap();
    let s1 = stage_name(COLL, "j1");
    let s2 = stage_name(COLL, "j2");
    let t1 = base + 5_000;
    let t2 = base + 10_000;
    let b1 = make_stage_and_bind(&joiner, COLL, &s1, MergePolicy::Document, t1, t1 + 1_000, "v1");
    let b2 = make_stage_and_bind(&joiner, COLL, &s2, MergePolicy::Document, t2, t2 + 1_000, "v2");
    drain_purges(&joiner);

    // Apply ONLY page 1 of a whole-database pull so SNAPSHOT_PROGRESS is persisted in-flight.
    let mut progress = SnapshotProgress::whole_database();
    let page1 = sender.snapshot_page(progress.after().cloned(), None).unwrap();
    joiner.apply_snapshot_page(sender.node_id(), &mut progress, &page1).unwrap();
    assert!(!progress.is_complete(), "premise: pull must still be in flight after page 1");

    // Attempt compaction far in the future while pull is in flight -> MUST skip completely.
    let policy = retention_policy();
    let far_ms = t2 + DEFAULT_MAX_CLOCK_SKEW_MS + 120_000;
    joiner.collect_garbage_at(far_ms, policy).unwrap();
    assert_eq!(compacted_count(&joiner, "events"), 0, "must not compact events mid-pull");
    assert_eq!(compacted_count(&joiner, "stages"), 0, "must not compact stages mid-pull");
    assert_eq!(compacted_count(&joiner, "names"), 0, "must not compact names mid-pull");

    let snap = register_snapshot(&joiner);
    let logical_id = CollectionId::derive(DB, COLL);
    let stamps: Vec<Stamp> = snap
        .events
        .iter()
        .filter(|(id, _, _, parked)| *id == logical_id && !*parked)
        .map(|(_, s, _, _)| *s)
        .collect();
    assert_eq!(stamps, vec![b1, b2], "no register events removed during in-flight pull");

    // Finish the pull so SNAPSHOT_PROGRESS is cleared.
    while !progress.is_complete() {
        let page = sender.snapshot_page(progress.after().cloned(), None).unwrap();
        joiner.apply_snapshot_page(sender.node_id(), &mut progress, &page).unwrap();
    }

    // Now compaction runs cleanly.
    joiner.collect_garbage_at(far_ms, policy).unwrap();
    assert_eq!(compacted_count(&joiner, "events"), 1, "b1 compacts after pull completes");
    assert_eq!(compacted_count(&joiner, "stages"), 1, "s1 stage compacts after pull completes");
    check_store_invariants(&joiner);
}

/// An alive/unbound stage in `COLLECTIONS` is never compacted even past its deadline + skew;
/// a buried stage is held until `effective_deadline + DEFAULT_MAX_CLOCK_SKEW_MS < cutoff`.
#[test]
fn compaction_never_deletes_alive_unbound_stage_or_stage_within_skew_window() {
    let (e, _dir) = new_engine();
    let base = physical_now_ms() + 10_000;
    let col = e.create_collection(DB, COLL).unwrap();
    e.insert(&col, doc! { "_id": 1_i64, "v": "v0" }).unwrap();

    let s1 = stage_name(COLL, "s1");
    let s2 = stage_name(COLL, "s2");
    let s_alive = stage_name(COLL, "alive");

    let t1 = base + 5_000;
    let d1 = t1 + 10_000;
    let t2 = base + 8_000;
    let d2 = t2 + 10_000;

    let _b1 = make_stage_and_bind(&e, COLL, &s1, MergePolicy::Document, t1, d1, "v1");
    let _b2 = make_stage_and_bind(&e, COLL, &s2, MergePolicy::Document, t2, d2, "v2");
    // Unbound stage still standing in COLLECTIONS, with a deadline equal to d1.
    let _alive_meta = e.create_stage(DB, &s_alive, MergePolicy::Document, Hlc::new(d1, 0)).unwrap();
    drain_purges(&e);

    let policy = retention_policy();
    // Cutoff past b2 and past d1, but STILL <= d1 + DEFAULT_MAX_CLOCK_SKEW_MS.
    let inside_skew_cutoff = d1 + DEFAULT_MAX_CLOCK_SKEW_MS;
    e.collect_garbage_at(inside_skew_cutoff + policy.tombstone_secs * 1000, policy).unwrap();
    assert_eq!(compacted_count(&e, "events"), 1, "b1 event compacts");
    assert_eq!(
        compacted_count(&e, "stages"),
        0,
        "s1 must stay while effective_deadline + skew >= cutoff"
    );

    let snap1 = register_snapshot(&e);
    let stage_names1: BTreeSet<&str> = snap1.stages.iter().map(|s| s.physical.as_str()).collect();
    assert!(stage_names1.contains(s1.as_str()), "s1 kept inside skew window");
    assert!(stage_names1.contains(s_alive.as_str()), "alive unbound stage kept");
    check_store_invariants(&e);

    // Advance strictly past d1 + DEFAULT_MAX_CLOCK_SKEW_MS: buried s1 compacts, alive s_alive stays.
    let past_skew_cutoff = d1 + DEFAULT_MAX_CLOCK_SKEW_MS + 5_000;
    e.collect_garbage_at(past_skew_cutoff + policy.tombstone_secs * 1000, policy).unwrap();
    assert_eq!(compacted_count(&e, "stages"), 1, "only buried s1 compacts");

    let snap2 = register_snapshot(&e);
    let stage_names2: BTreeSet<&str> = snap2.stages.iter().map(|s| s.physical.as_str()).collect();
    assert!(!stage_names2.contains(s1.as_str()), "buried s1 compacted past skew window");
    assert!(stage_names2.contains(s2.as_str()), "live cur s2 kept");
    assert!(stage_names2.contains(s_alive.as_str()), "alive unbound stage never compacted");
    check_store_invariants(&e);
}

/// Repeated compactions across multiple swaps preserve `OUT_LATE_FROM` so late writes to the
/// earliest compacted physical and the identity collection are still detected for both
/// `MergePolicy::Document` and `MergePolicy::Field` collections.
#[test]
fn repeated_compaction_preserves_late_write_detection_via_out_late_from_doc_and_field() {
    for (policy_kind, logical) in
        [(MergePolicy::Document, "orders_doc"), (MergePolicy::Field, "orders_field")]
    {
        let (e, _dir) = new_engine();
        let (writer, _dw) = new_engine();
        let base = physical_now_ms() + 10_000;

        let col = e.create_collection_with_policy(DB, logical, policy_kind, None).unwrap();
        e.insert(&col, doc! { "_id": 1_i64, "v": "v0" }).unwrap();

        let s1 = stage_name(logical, "s1");
        let s2 = stage_name(logical, "s2");
        let s3 = stage_name(logical, "s3");

        let t1 = base + 5_000;
        let t2 = base + 15_000;
        let t3 = base + 25_000;

        let b1 = make_stage_and_bind(&e, logical, &s1, policy_kind, t1, t1 + 1_000, "v1");
        let b2 = make_stage_and_bind(&e, logical, &s2, policy_kind, t2, t2 + 1_000, "v2");
        drain_purges(&e);

        // First compaction pass: compacts b1 and s1.
        let ret = retention_policy();
        let cut1 = t2 + 1_000 + DEFAULT_MAX_CLOCK_SKEW_MS + 10_000;
        e.collect_garbage_at(cut1 + ret.tombstone_secs * 1000, ret).unwrap();
        assert_eq!(compacted_count(&e, "events"), 1);
        assert_eq!(compacted_count(&e, "stages"), 1);

        // Third swap + second compaction pass: compacts b2 and s2.
        let b3 = make_stage_and_bind(&e, logical, &s3, policy_kind, t3, t3 + 1_000, "v3");
        drain_purges(&e);
        let cut2 = t3 + 1_000 + DEFAULT_MAX_CLOCK_SKEW_MS + 20_000;
        e.collect_garbage_at(cut2 + ret.tombstone_secs * 1000, ret).unwrap();
        assert_eq!(compacted_count(&e, "events"), 2);
        assert_eq!(compacted_count(&e, "stages"), 2);

        let snap = register_snapshot(&e);
        let logical_id = CollectionId::derive(DB, logical);
        let kept: Vec<Stamp> = snap
            .events
            .iter()
            .filter(|(id, _, _, parked)| *id == logical_id && !*parked)
            .map(|(_, s, _, _)| *s)
            .collect();
        assert_eq!(kept, vec![b3], "only cur remains after repeated compaction");
        assert!(
            !snap.names.iter().any(|(id, _, _)| *id == CollectionId::derive(DB, &s1)),
            "s1 name compacted"
        );
        assert!(
            !snap.names.iter().any(|(id, _, _)| *id == CollectionId::derive(DB, &s2)),
            "s2 name compacted"
        );

        // Deliver late writes to identity `logical` (above b1), earliest compacted `s1` (above b2),
        // and compacted `s2` (above b3).
        let late_id = write_entry(&writer, logical, 10, "late_id", b1.hlc.wall_ms + 50);
        let late_s1 = write_entry(&writer, &s1, 11, "late_s1", b2.hlc.wall_ms + 50);
        let late_s2 = write_entry(&writer, &s2, 12, "late_s2", b3.hlc.wall_ms + 50);
        apply_window(&e, &[late_id.clone(), late_s1.clone(), late_s2.clone()]);

        let records = out_loss_rows(&e, Carried::Records);
        assert_eq!(
            records.len(),
            3,
            "all three late writes to compacted physicals must be minted ({policy_kind:?})"
        );
        assert_eq!(late_writes_total(&e), 3);
        assert_eq!(oplog_of_kind(&e, OpKind::OutReplaced).len(), 3);
        let losers: BTreeSet<Stamp> = records.iter().map(|r| r.loss.loser).collect();
        assert!(losers.contains(&late_id.stamp));
        assert!(losers.contains(&late_s1.stamp));
        assert!(losers.contains(&late_s2.stamp));
        check_store_invariants(&e);
    }
}

/// Two-sided `buried_here(P)`:
/// - While `P` is still standing in `COLLECTIONS` (even if `OUT_LATE_FROM[P]` is present), an
///   `OutLossRecord` for `P` waits in `OUT_LOSS_PENDING` with zero `OutReplaced`.
/// - Once `P` is buried, purged, and compacted out of `REGISTER`/`REGISTER_STAGES`/`REGISTER_NAMES`
///   (remaining only in `OUT_LATE_FROM`), an `OutLossRecord` for `P` enters `OUT_LOSS_RECORDS`
///   immediately and emits `OutReplaced`.
#[test]
fn two_sided_buried_here_waits_while_standing_and_fires_after_compaction() {
    let (e, _dir) = new_engine();
    let (peer, _dp) = new_engine();
    let base = physical_now_ms() + 10_000;

    let col = e.create_collection(DB, COLL).unwrap();
    e.insert(&col, doc! { "_id": 1_i64, "v": "v0" }).unwrap();
    let s1 = stage_name(COLL, "s1");
    let s2 = stage_name(COLL, "s2");
    let s1_id = CollectionId::derive(DB, &s1);

    let t1 = base + 5_000;
    let t2 = base + 15_000;
    let _b1 = make_stage_and_bind(&e, COLL, &s1, MergePolicy::Document, t1, t1 + 1_000, "v1");

    // Pre-populate OUT_LATE_FROM[s1] while s1 is STILL standing in COLLECTIONS (simulating a
    // member that received OUT_LATE_FROM before local burial settles).
    let superseded = Stamp::new(Hlc::new(t2, 0), peer.node_id(), peer.epoch());
    {
        let txn = e.begin_write(WriterHolder::Replication).unwrap();
        crate::out_loss::ensure_late_from_in(&txn, s1_id, &superseded, DB, COLL).unwrap();
        txn.commit().unwrap();
    }

    let loss_standing = OutLoss {
        db: DB.into(),
        name: COLL.into(),
        physical: s1_id,
        loser: Stamp::new(Hlc::new(t2 + 10, 0), peer.node_id(), peer.epoch()),
        image: Some(bson::serialize_to_vec(&doc! { "_id": 7_i64, "v": "standing" }).unwrap()),
        cut: false,
        cell: None,
    };
    let rec_standing = OplogEntry {
        stamp: Stamp::new(Hlc::new(t2 + 20, 0), peer.node_id(), peer.epoch()),
        kind: OpKind::OutLossRecord,
        collection: CollectionId::derive(DB, COLL),
        doc_id: Some(DocId::Int64(7)),
        body: Some(bson::serialize_to_vec(&loss_standing).unwrap()),
        meta: None,
    };
    apply_window(&e, &[rec_standing]);
    assert_eq!(
        out_loss_rows(&e, Carried::Pending).len(),
        1,
        "while s1 stands in COLLECTIONS, record must wait in OUT_LOSS_PENDING"
    );
    assert_eq!(out_loss_rows(&e, Carried::Records).len(), 0);
    assert_eq!(oplog_of_kind(&e, OpKind::OutReplaced).len(), 0);

    // Now bury s1 via bind of s2 -> pending record settles, then purge & compact s1 completely.
    let _b2 = make_stage_and_bind(&e, COLL, &s2, MergePolicy::Document, t2, t2 + 1_000, "v2");
    drain_purges(&e);
    assert_eq!(out_loss_rows(&e, Carried::Pending).len(), 0, "pending promoted on burial");
    assert_eq!(out_loss_rows(&e, Carried::Records).len(), 1);
    assert_eq!(oplog_of_kind(&e, OpKind::OutReplaced).len(), 1);

    let ret = retention_policy();
    let far_ms = t2 + 1_000 + DEFAULT_MAX_CLOCK_SKEW_MS + 30_000;
    e.collect_garbage_at(far_ms + ret.tombstone_secs * 1000, ret).unwrap();
    assert_eq!(compacted_count(&e, "events"), 1);
    assert_eq!(compacted_count(&e, "stages"), 1);
    assert_eq!(compacted_count(&e, "names"), 1);

    // Deliver a brand-new OutLossRecord for compacted s1 (absent from REGISTER, STAGES, NAMES).
    let loss_compacted = OutLoss {
        db: DB.into(),
        name: COLL.into(),
        physical: s1_id,
        loser: Stamp::new(Hlc::new(t2 + 100, 0), peer.node_id(), peer.epoch()),
        image: Some(bson::serialize_to_vec(&doc! { "_id": 8_i64, "v": "after_compact" }).unwrap()),
        cut: false,
        cell: None,
    };
    let rec_compacted = OplogEntry {
        stamp: Stamp::new(Hlc::new(t2 + 110, 0), peer.node_id(), peer.epoch()),
        kind: OpKind::OutLossRecord,
        collection: CollectionId::derive(DB, COLL),
        doc_id: Some(DocId::Int64(8)),
        body: Some(bson::serialize_to_vec(&loss_compacted).unwrap()),
        meta: None,
    };
    apply_window(&e, &[rec_compacted]);
    assert_eq!(out_loss_rows(&e, Carried::Pending).len(), 0);
    assert_eq!(
        out_loss_rows(&e, Carried::Records).len(),
        2,
        "post-compaction OutLossRecord enters OUT_LOSS_RECORDS immediately via OUT_LATE_FROM"
    );
    assert_eq!(oplog_of_kind(&e, OpKind::OutReplaced).len(), 2);
    check_store_invariants(&e);
}

/// Compaction defers while a superseded physical still has unpurged documents (owed by drop
/// purger), then compacts cleanly once purges finish.
#[test]
fn compaction_defers_while_physical_owed_by_purger() {
    let (e, _dir) = new_engine();
    let base = physical_now_ms() + 10_000;

    let col = e.create_collection(DB, COLL).unwrap();
    e.insert(&col, doc! { "_id": 1_i64, "v": "v0" }).unwrap();

    let s1 = stage_name(COLL, "s1");
    let s2 = stage_name(COLL, "s2");
    let t1 = base + 5_000;
    let t2 = base + 10_000;

    let _b1 = make_stage_and_bind(&e, COLL, &s1, MergePolicy::Document, t1, t1 + 1_000, "v1");
    let _b2 = make_stage_and_bind(&e, COLL, &s2, MergePolicy::Document, t2, t2 + 1_000, "v2");
    // Do NOT drain purges yet: identity `orders` and `s1` still have unpurged docs in DOCS.

    let ret = retention_policy();
    let far_ms = t2 + 1_000 + DEFAULT_MAX_CLOCK_SKEW_MS + 30_000;
    e.collect_garbage_at(far_ms + ret.tombstone_secs * 1000, ret).unwrap();
    assert_eq!(
        compacted_count(&e, "events"),
        0,
        "must not compact event while physical is still owed by drop purger"
    );
    assert_eq!(
        compacted_count(&e, "stages"),
        0,
        "must not compact stage while physical is still owed by drop purger"
    );

    // Drain purges -> now compaction succeeds.
    drain_purges(&e);
    e.collect_garbage_at(far_ms + ret.tombstone_secs * 1000, ret).unwrap();
    assert_eq!(compacted_count(&e, "events"), 1);
    assert_eq!(compacted_count(&e, "stages"), 1);
    check_store_invariants(&e);
}

/// Compacting a `LogicalDrop` removes both its `REGISTER` event row and its `REGISTER_DROPS` row
/// while keeping the later visible head intact and passing `check_restored`.
#[test]
fn logical_drop_compaction_cleans_register_drops_and_passes_check_restored() {
    let (e, _dir) = new_engine();
    let base = physical_now_ms() + 10_000;

    let col = e.create_collection(DB, COLL).unwrap();
    e.insert(&col, doc! { "_id": 1_i64, "v": "v0" }).unwrap();

    let s1 = stage_name(COLL, "s1");
    let s2 = stage_name(COLL, "s2");
    let t1 = base + 5_000;
    let t_drop = base + 10_000;
    let t2 = base + 15_000;

    let _b1 = make_stage_and_bind(&e, COLL, &s1, MergePolicy::Document, t1, t1 + 1_000, "v1");
    let drop_stamp = Stamp::new(Hlc::new(t_drop, 0), e.node_id(), e.epoch());
    let drop_entry = OplogEntry {
        stamp: drop_stamp,
        kind: OpKind::DropCollection,
        collection: CollectionId::derive(DB, COLL),
        doc_id: None,
        body: Some(bson::serialize_to_vec(&CollectionRef::new(DB, COLL)).unwrap()),
        meta: None,
    };
    apply_window(&e, &[drop_entry]);
    let b2 = make_stage_and_bind(&e, COLL, &s2, MergePolicy::Document, t2, t2 + 1_000, "v2");
    drain_purges(&e);

    let logical_id = CollectionId::derive(DB, COLL);
    {
        let txn = e.db().begin_read().unwrap();
        let drops = crate::ended_marks::register_drops_of(&txn, logical_id).unwrap();
        assert!(
            drops.iter().any(|(s, _)| *s == drop_stamp),
            "premise: REGISTER_DROPS holds the logical drop before compaction"
        );
    }

    let ret = retention_policy();
    let far_ms = t2 + 1_000 + DEFAULT_MAX_CLOCK_SKEW_MS + 30_000;
    e.collect_garbage_at(far_ms + ret.tombstone_secs * 1000, ret).unwrap();
    assert_eq!(compacted_count(&e, "events"), 2, "b1 and LogicalDrop both compact");
    assert_eq!(compacted_count(&e, "stages"), 1, "s1 compacts");

    {
        let txn = e.db().begin_read().unwrap();
        let drops = crate::ended_marks::register_drops_of(&txn, logical_id).unwrap();
        assert!(
            !drops.iter().any(|(s, _)| *s == drop_stamp),
            "REGISTER_DROPS row must be removed when its LogicalDrop event compacts"
        );
    }
    let snap = register_snapshot(&e);
    let kept: Vec<Stamp> = snap
        .events
        .iter()
        .filter(|(id, _, _, parked)| *id == logical_id && !*parked)
        .map(|(_, s, _, _)| *s)
        .collect();
    assert_eq!(kept, vec![b2]);
    check_store_invariants(&e);
}

/// Paged snapshot join while the sender compacts mid-pull:
/// - Joiner starts with an older physical `s1` standing locally and pulls page 1.
/// - Sender compacts `s1` out of `REGISTER`/`REGISTER_STAGES`/`REGISTER_NAMES` between page 1 and
///   the last page.
/// - Last page atomically carries `(register carry, tombstone_horizon, OUT_LATE_FROM)`.
/// - Joiner raises `tombstone_horizon`, merges `OUT_LATE_FROM`, buries non-served local `s1` via
///   `BuryCause::BoundOut` (0 `orphan`), serves `cur`, and detects subsequent late writes to `s1`.
#[test]
fn paged_snapshot_atomic_last_page_from_compacting_sender_and_joiner_burial() {
    let (sender, _ds) = new_engine();
    let (joiner, _dj) = new_engine();
    let (late_writer, _dw) = new_engine();
    let now = physical_now_ms();
    // Place stages and binds far enough in the past that compaction's cutoff stays strictly below
    // `physical_now_ms()` so `adoptable_horizon` adopts `sender_horizon` verbatim without clamping.
    let base = now - DEFAULT_MAX_CLOCK_SKEW_MS - 120_000;

    // Padding collection so snapshot spans multiple pages under a small test page cap.
    let pad = sender.create_collection(DB, "pad").unwrap();
    for i in 0..25_i64 {
        sender.insert(&pad, doc! { "_id": i, "p": "z".repeat(200) }).unwrap();
    }

    let col = sender.create_collection(DB, COLL).unwrap();
    sender.insert(&col, doc! { "_id": 1_i64, "v": "v0" }).unwrap();

    let s1 = stage_name(COLL, "s1");
    let s2 = stage_name(COLL, "s2");
    let t1_create = base + 1_000;
    let t1 = base + 2_000;
    let t2_create = base + 5_000;
    let t2 = base + 6_000;

    let make_past_stage_and_bind = |e: &Engine, stage: &str, create_ms: u64, bind_ms: u64| {
        let create_stamp = Stamp::new(Hlc::new(create_ms, 0), e.node_id(), e.epoch());
        let bind_stamp = Stamp::new(Hlc::new(bind_ms, 0), e.node_id(), e.epoch());
        let create_entry = OplogEntry {
            stamp: create_stamp,
            kind: OpKind::CreateCollection,
            collection: CollectionId::derive(DB, stage),
            doc_id: None,
            body: Some(
                bson::serialize_to_vec(&CollectionCreate {
                    db: DB.to_string(),
                    name: stage.to_string(),
                    validator: None,
                    merge_policy: MergePolicy::Document,
                    join_retention_ms: None,
                    loss_limits: None,
                    stage: Some(StageInfo { deadline: Hlc::new(bind_ms + 1_000, 0) }),
                    indexes: Vec::new(),
                    validator_changed: None,
                    append_only: false,
                })
                .unwrap(),
            ),
            meta: None,
        };
        let bind_entry = OplogEntry {
            stamp: bind_stamp,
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
        };
        apply_window(e, &[create_entry, bind_entry]);
        bind_stamp
    };

    let _b1 = make_past_stage_and_bind(&sender, &s1, t1_create, t1);
    // Replicate up through b1 to joiner so joiner holds s1 standing in COLLECTIONS.
    let entries_at_b1 = all_entries(&sender);
    let vv_at_b1 = sender.version_vector().unwrap();
    apply_window_with_vv(&joiner, &entries_at_b1, &vv_at_b1);
    assert_eq!(joiner.resolve(DB, COLL).unwrap().physical, s1);
    // Start joiner's horizon low so atomic adoption from sender is clearly observable.
    joiner.test_set_tombstone_horizon(Hlc::new(1, 0)).unwrap();

    // Sender now swaps to s2 and purges s1, without compacting yet.
    let b2 = make_past_stage_and_bind(&sender, &s2, t2_create, t2);
    drain_purges(&sender);

    // Start paged pull from sender to joiner: apply page 1 BEFORE sender compacts.
    sender.set_snapshot_page_bytes_for_test(Some(4096));
    let mut progress = SnapshotProgress::whole_database();
    let page1 = sender.snapshot_page(progress.after().cloned(), None).unwrap();
    joiner.apply_snapshot_page(sender.node_id(), &mut progress, &page1).unwrap();
    assert!(!progress.is_complete(), "premise: snapshot must span multiple pages");

    // Mid-pull, sender compacts s1 out of REGISTER, REGISTER_STAGES, REGISTER_NAMES
    // at a cutoff strictly below `physical_now_ms()`.
    let ret = retention_policy();
    let compact_cutoff_ms = now - 5_000;
    sender.test_set_tombstone_horizon(Hlc::new(1, 0)).unwrap();
    sender.collect_garbage_at(compact_cutoff_ms + ret.tombstone_secs * 1000, ret).unwrap();
    assert_eq!(compacted_count(&sender, "events"), 1);
    assert_eq!(compacted_count(&sender, "stages"), 1);
    let sender_horizon = sender.tombstone_horizon().unwrap().expect("sender horizon");
    assert!(sender_horizon >= Hlc::new(compact_cutoff_ms, 0));

    // Finish pulling the remaining pages through the last page.
    let orphans_before = buried_count(&joiner, "orphan");
    while !progress.is_complete() {
        let page = sender.snapshot_page(progress.after().cloned(), None).unwrap();
        joiner.apply_snapshot_page(sender.node_id(), &mut progress, &page).unwrap();
    }
    drain_purges(&joiner);

    // 1. Joiner adopted sender's raised tombstone horizon atomically.
    assert!(
        joiner.tombstone_horizon().unwrap().is_some_and(|h| h >= sender_horizon),
        "joiner must adopt sender's horizon from last page"
    );
    // 2. Joiner buried non-served local s1 via BoundOut (never Orphan).
    assert_eq!(
        buried_count(&joiner, "orphan"),
        orphans_before,
        "compacted non-served physical must not be buried as orphan"
    );
    assert!(buried_count(&joiner, "bound_out") > 0, "s1 buried as bound_out");
    assert_eq!(joiner.resolve(DB, COLL).unwrap().physical, s2);
    // 3. Joiner merged OUT_LATE_FROM for s1 and detects a late write to compacted s1.
    let late_s1 = write_entry(&late_writer, &s1, 99, "late_after_join", b2.hlc.wall_ms + 50);
    apply_window(&joiner, std::slice::from_ref(&late_s1));
    let records = out_loss_rows(&joiner, Carried::Records);
    assert!(
        records.iter().any(|r| r.loss.loser == late_s1.stamp),
        "joiner must detect late write to compacted s1 via carried OUT_LATE_FROM"
    );
    check_store_invariants(&joiner);
}

/// Register detector agreement across compacted vs uncompacted peers and lagging peers:
/// - Contact 1 (uncompacted asks compacted with stale horizon): `NotCompared` + empty
///   `uncollected_differing` (0 false diffs).
/// - Contact 2 (raised `drop_bound`): 0 false diffs in both `uncollected` and `drops`, and
///   identical `RegisterStateDbHash` at equal cut.
/// - Lagging peer (`cut < drop_bound`): 0 false diffs.
/// - Poisoned peer missing visible head `cur` below `drop_bound`: caught by `RegisterStateDbHash`.
#[test]
fn register_detector_compacted_vs_uncompacted_and_lagging_peer_zero_false_diffs() {
    let (compacted, _dc) = new_engine();
    let (uncompacted, _du) = new_engine();
    let (lagging, _dl) = new_engine();
    let base = physical_now_ms() + 10_000;

    let col = compacted.create_collection(DB, COLL).unwrap();
    compacted.insert(&col, doc! { "_id": 1_i64, "v": "v0" }).unwrap();

    let s1 = stage_name(COLL, "s1");
    let s2 = stage_name(COLL, "s2");
    let s3 = stage_name(COLL, "s3");
    let t1 = base + 5_000;
    let t2 = base + 15_000;
    let t3 = base + 25_000;

    let _b1 =
        make_stage_and_bind(&compacted, COLL, &s1, MergePolicy::Document, t1, t1 + 1_000, "v1");
    // Lagging peer only replicates through b1.
    let entries_b1 = all_entries(&compacted);
    let vv_b1 = compacted.figure_vector().unwrap();
    apply_window_with_vv(&lagging, &entries_b1, &vv_b1);

    let _b2 =
        make_stage_and_bind(&compacted, COLL, &s2, MergePolicy::Document, t2, t2 + 1_000, "v2");
    let _b3 =
        make_stage_and_bind(&compacted, COLL, &s3, MergePolicy::Document, t3, t3 + 1_000, "v3");
    drain_purges(&compacted);

    let all = all_entries(&compacted);
    let full_vv = compacted.figure_vector().unwrap();
    apply_window_with_vv(&uncompacted, &all, &full_vv);
    sync_pair(&compacted, &uncompacted);
    drain_purges(&uncompacted);

    // Compact ONLY `compacted` (leaving `uncompacted` with full uncompacted history).
    let ret = retention_policy();
    let far_ms = t3 + 1_000 + DEFAULT_MAX_CLOCK_SKEW_MS + 30_000;
    compacted.collect_garbage_at(far_ms + ret.tombstone_secs * 1000, ret).unwrap();
    assert_eq!(compacted_count(&compacted, "events"), 2);
    assert_eq!(compacted_count(&compacted, "stages"), 2);
    let compacted_horizon = compacted.tombstone_horizon().unwrap().expect("compacted horizon");

    // Contact 1: uncompacted asks compacted with known_peer_horizon = None -> NotCompared + 0 diffs.
    let (_ask1, rep1, find1) = exchange_detector(&uncompacted, &compacted, None);
    assert_eq!(
        rep1.drops,
        DropCompareReply::NotCompared { peer_horizon: compacted_horizon },
        "Contact 1 must return NotCompared with compacted peer horizon"
    );
    assert!(rep1.uncollected_differing.is_empty(), "Contact 1 must skip uncollected diff");
    assert!(find1.asker_lacks.is_empty());
    assert_eq!(find1.peer_horizon_not_compared, Some(compacted_horizon));

    // Contact 2: uncompacted asks compacted with compacted_horizon -> 0 false diffs + equal state hash.
    let (_ask2, rep2, find2) = exchange_detector(&uncompacted, &compacted, Some(compacted_horizon));
    assert!(rep2.uncollected_differing.is_empty(), "Contact 2 uncollected must match");
    assert_eq!(
        rep2.drops,
        DropCompareReply::Compared { differing: Default::default() },
        "Contact 2 drops must match"
    );
    assert!(find2.asker_lacks.is_empty());
    assert!(!find2.peer_lacks_uncollected && !find2.peer_lacks_drops);

    let (_ask_s, rep_s) =
        exchange_detector_with_state(&uncompacted, &compacted, Some(compacted_horizon));
    match &rep_s.state {
        RegisterStateReply::Compared(cmp) => {
            assert!(cmp.compared > 0, "equal-cut compacted vs uncompacted compares > 0 DBs");
            assert!(
                cmp.differs.is_empty(),
                "compacted vs uncompacted must produce identical RegisterStateDbHash: {:?}",
                cmp.differs
            );
        }
        other => panic!("expected Compared at equal cut, got {other:?}"),
    }

    // Lagging peer (`cut < drop_bound`): 0 false diffs against compacted peer.
    let (_ask_l, rep_l, find_l) = exchange_detector(&lagging, &compacted, Some(compacted_horizon));
    assert!(rep_l.uncollected_differing.is_empty(), "lagging peer below drop_bound has 0 diffs");
    assert!(find_l.asker_lacks.is_empty());

    // Poisoned peer missing visible head `cur` below `drop_bound`: RegisterStateDbHash catches it.
    let (author2, _da2) = new_engine();
    let c2 = author2.create_collection(DB, COLL).unwrap();
    author2.insert(&c2, doc! { "_id": 1_i64, "v": "v0" }).unwrap();
    let _a_b1 =
        make_stage_and_bind(&author2, COLL, &s1, MergePolicy::Document, t1, t1 + 1_000, "v1");
    let a_b2 =
        make_stage_and_bind(&author2, COLL, &s2, MergePolicy::Document, t2, t2 + 1_000, "v2");
    drain_purges(&author2);
    let a2_entries = all_entries(&author2);
    let a2_vv = author2.figure_vector().unwrap();
    let (poisoned2, _dp2) = new_engine();
    let a2_without_b2: Vec<OplogEntry> =
        a2_entries.iter().filter(|e| e.stamp != a_b2).cloned().collect();
    apply_window_with_vv(&poisoned2, &a2_without_b2, &a2_vv);
    // Sync poisoned2's servable figure back into author2 so both share the exact same
    // witnessed_figure while poisoned2 still lacks a_b2.
    {
        let p_entries = all_entries(&poisoned2);
        let p_vv = poisoned2.figure_vector().unwrap();
        apply_window_with_vv(&author2, &p_entries, &p_vv);
    }
    author2.collect_garbage_at(far_ms + ret.tombstone_secs * 1000, ret).unwrap();
    let a2_horizon = author2.tombstone_horizon().unwrap();
    let (_ask_p, rep_p) = exchange_detector_with_state(&poisoned2, &author2, a2_horizon);
    assert!(
        matches!(&rep_p.state, RegisterStateReply::Compared(cmp) if cmp.differs == vec![DB.to_string()]),
        "missing visible head cur below drop_bound must be caught by RegisterStateDbHash: {:?}",
        rep_p.state
    );
}

/// Backup and restore of a compacted store carries `OUT_LATE_FROM` (`T_OUT_LATE_FROM = 31`),
/// passes `register::check_restored` + `ended_marks::check_restored`, and still detects a
/// post-restore late write to a pre-backup compacted physical and identity collection.
#[test]
fn backup_and_restore_of_compacted_store_preserves_out_late_from_and_late_writes() {
    let (src, _ds) = new_engine();
    let (late_writer, _dw) = new_engine();
    let base = physical_now_ms() + 10_000;

    let col = src.create_collection(DB, COLL).unwrap();
    src.insert(&col, doc! { "_id": 1_i64, "v": "v0" }).unwrap();

    let s1 = stage_name(COLL, "s1");
    let s2 = stage_name(COLL, "s2");
    let s3 = stage_name(COLL, "s3");
    let t1 = base + 5_000;
    let t2 = base + 15_000;
    let t3 = base + 25_000;

    let b1 = make_stage_and_bind(&src, COLL, &s1, MergePolicy::Document, t1, t1 + 1_000, "v1");
    let b2 = make_stage_and_bind(&src, COLL, &s2, MergePolicy::Document, t2, t2 + 1_000, "v2");
    let b3 = make_stage_and_bind(&src, COLL, &s3, MergePolicy::Document, t3, t3 + 1_000, "v3");
    drain_purges(&src);

    let ret = retention_policy();
    let far_ms = t3 + 1_000 + DEFAULT_MAX_CLOCK_SKEW_MS + 30_000;
    src.collect_garbage_at(far_ms + ret.tombstone_secs * 1000, ret).unwrap();
    assert_eq!(compacted_count(&src, "events"), 2);
    assert_eq!(compacted_count(&src, "stages"), 2);
    assert_eq!(compacted_count(&src, "names"), 2);

    // Take backup and restore into a brand-new store.
    let bdir = tempfile::tempdir().unwrap();
    let restore_path = bdir.path().join("restored.redb");
    let mut backup_bytes = Vec::new();
    src.backup_to(&mut backup_bytes, WalkScope::Background).unwrap();
    crate::backup::restore(&restore_path, &mut backup_bytes.as_slice()).unwrap();

    let restored = Engine::open(&restore_path).unwrap();
    check_store_invariants(&restored);
    assert_eq!(restored.resolve(DB, COLL).unwrap().physical, s3);

    // Post-restore late writes to pre-backup compacted physicals (`orders` identity and `s1`, `s2`)
    // must still be detected and minted via restored `OUT_LATE_FROM`.
    let late_id = write_entry(&late_writer, COLL, 21, "post_restore_id", b1.hlc.wall_ms + 50);
    let late_s1 = write_entry(&late_writer, &s1, 22, "post_restore_s1", b2.hlc.wall_ms + 50);
    let late_s2 = write_entry(&late_writer, &s2, 23, "post_restore_s2", b3.hlc.wall_ms + 50);
    apply_window(&restored, &[late_id.clone(), late_s1.clone(), late_s2.clone()]);

    let records = out_loss_rows(&restored, Carried::Records);
    assert_eq!(
        records.len(),
        3,
        "restored store must detect all 3 late writes to compacted physicals"
    );
    assert_eq!(late_writes_total(&restored), 3);
    assert_eq!(oplog_of_kind(&restored, OpKind::OutReplaced).len(), 3);
    check_store_invariants(&restored);
}

/// Parked events in `REGISTER_INFO` (and the stages/names they reference) are never compacted.
#[test]
fn compaction_preserves_parked_events_and_their_stages_and_names() {
    let (e, _dir) = new_engine();
    let (remote, _dr) = new_engine();
    let base = physical_now_ms() + 10_000;

    let col = e.create_collection(DB, COLL).unwrap();
    e.insert(&col, doc! { "_id": 1_i64, "v": "v0" }).unwrap();

    let s1 = stage_name(COLL, "s1");
    let s2 = stage_name(COLL, "s2");
    let s_parked = stage_name(COLL, "parked");
    let t1 = base + 5_000;
    let t2 = base + 15_000;
    let t_parked = base + 25_000;

    let _b1 = make_stage_and_bind(&e, COLL, &s1, MergePolicy::Document, t1, t1 + 1_000, "v1");
    let _b2 = make_stage_and_bind(&e, COLL, &s2, MergePolicy::Document, t2, t2 + 1_000, "v2");

    // Park a binding from `remote` ahead of its window (with its stage creation already present).
    let _ps = remote
        .create_stage(DB, &s_parked, MergePolicy::Document, Hlc::new(t_parked + 1_000, 0))
        .unwrap();
    let stage_entry = all_entries(&remote)
        .into_iter()
        .find(|entry| {
            entry.kind == OpKind::CreateCollection
                && entry.collection == CollectionId::derive(DB, &s_parked)
        })
        .unwrap();
    apply_window(&e, &[stage_entry]);

    let parked_bind_stamp = Stamp::new(Hlc::new(t_parked, 0), remote.node_id(), remote.epoch());
    {
        let txn = e.begin_write(WriterHolder::Replication).unwrap();
        assert_eq!(
            crate::register::park(
                &txn,
                DB,
                COLL,
                parked_bind_stamp,
                RegisterEvent::Bind { physical: s_parked.clone() },
            )
            .unwrap(),
            kimmy_core::register_state::Put::Stored
        );
        txn.commit().unwrap();
    }
    drain_purges(&e);

    let snap_before = register_snapshot(&e);
    assert!(
        snap_before.events.iter().any(|(_, s, ev, parked)| *s == parked_bind_stamp
            && *parked
            && matches!(ev, RegisterEvent::Bind { physical } if physical == &s_parked)),
        "premise: binding is parked in REGISTER_INFO"
    );

    let ret = retention_policy();
    let far_ms = t_parked + 1_000 + DEFAULT_MAX_CLOCK_SKEW_MS + 60_000;
    e.collect_garbage_at(far_ms + ret.tombstone_secs * 1000, ret).unwrap();
    assert_eq!(compacted_count(&e, "events"), 1, "only unparked superseded b1 compacts");

    let snap_after = register_snapshot(&e);
    assert!(
        snap_after.events.iter().any(|(_, s, _, parked)| *s == parked_bind_stamp && *parked),
        "parked event must remain in REGISTER_INFO"
    );
    assert!(
        snap_after.stages.iter().any(|s| s.physical == s_parked),
        "stage referenced by parked event must remain in REGISTER_STAGES"
    );
    assert!(
        snap_after.names.iter().any(|(id, _, _)| *id == CollectionId::derive(DB, &s_parked)),
        "name referenced by parked event must remain in REGISTER_NAMES"
    );
}

/// Compacted swap physicals (stages and recreations) are permanently buried via `OUT_LATE_FROM`:
/// - Replaying the original replicated `CreateCollection` never resurrects the physical into
///   `COLLECTIONS` or re-inserts a compacted recreation event into `REGISTER`.
/// - Pulling a whole-database snapshot from a lagging peer that still holds the compacted stage
///   standing never resurrects it via `restore_collection`.
#[test]
fn compacted_physical_never_resurrected_by_replicated_create_or_lagging_snapshot() {
    let (e, _dir) = new_engine();
    let (lagging, _dl) = new_engine();
    let base = physical_now_ms() + 10_000;

    let col = e.create_collection(DB, COLL).unwrap();
    e.insert(&col, doc! { "_id": 1_i64, "v": "v0" }).unwrap();

    let s1 = stage_name(COLL, "s1");
    let s2 = stage_name(COLL, "s2");
    let t1 = base + 5_000;
    let t_drop = base + 10_000;
    let t_rc = base + 15_000;
    let t2 = base + 20_000;

    let _b1 = make_stage_and_bind(&e, COLL, &s1, MergePolicy::Document, t1, t1 + 1_000, "v1");
    let s1_create_entry = all_entries(&e)
        .into_iter()
        .find(|entry| {
            entry.kind == OpKind::CreateCollection
                && entry.collection == CollectionId::derive(DB, &s1)
        })
        .expect("s1 CreateCollection entry");

    // Lagging peer stops right here while `s1` is still standing in COLLECTIONS with a doc.
    let entries_at_s1 = all_entries(&e);
    let vv_at_s1 = e.witnessed_vector().unwrap();
    apply_window_with_vv(&lagging, &entries_at_s1, &vv_at_s1);
    assert!(lagging.get_collection(DB, &s1).is_ok(), "premise: lagging peer holds s1 standing");

    // Drop `orders`, recreate via a recreation physical `orders.__rc.<stamp>`, then swap to `s2`.
    let drop_stamp = Stamp::new(Hlc::new(t_drop, 0), e.node_id(), e.epoch());
    let drop_entry = OplogEntry {
        stamp: drop_stamp,
        kind: OpKind::DropCollection,
        collection: CollectionId::derive(DB, COLL),
        doc_id: None,
        body: Some(bson::serialize_to_vec(&CollectionRef::new(DB, COLL)).unwrap()),
        meta: None,
    };
    apply_window(&e, &[drop_entry]);

    let rc_stamp = Stamp::new(Hlc::new(t_rc, 0), e.node_id(), e.epoch());
    let rc_name = kimmy_core::recreation_name(COLL, &rc_stamp);
    let rc_create_entry = OplogEntry {
        stamp: rc_stamp,
        kind: OpKind::CreateCollection,
        collection: CollectionId::derive(DB, &rc_name),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&CollectionCreate {
                db: DB.to_string(),
                name: rc_name.clone(),
                validator: None,
                merge_policy: MergePolicy::Document,
                join_retention_ms: None,
                loss_limits: None,
                stage: None,
                indexes: Vec::new(),
                validator_changed: None,
                append_only: false,
            })
            .unwrap(),
        ),
        meta: None,
    };
    apply_window(&e, std::slice::from_ref(&rc_create_entry));
    assert!(e.get_collection(DB, &rc_name).is_ok(), "premise: recreation stands before s2 bind");

    let b2 = make_stage_and_bind(&e, COLL, &s2, MergePolicy::Document, t2, t2 + 1_000, "v2");
    drain_purges(&e);

    // Compact b1, drop, rc1, and stage s1 completely so s1 and rc1 live only in OUT_LATE_FROM.
    let ret = retention_policy();
    let far_ms = t2 + 1_000 + DEFAULT_MAX_CLOCK_SKEW_MS + 60_000;
    e.collect_garbage_at(far_ms + ret.tombstone_secs * 1000, ret).unwrap();
    assert_eq!(compacted_count(&e, "events"), 3, "b1, drop, and rc1 compacted");
    assert_eq!(compacted_count(&e, "stages"), 1, "s1 stage compacted");
    assert!(e.get_collection(DB, &s1).is_err());
    assert!(e.get_collection(DB, &rc_name).is_err());

    // Route 1: Replicated `CreateCollection` for compacted `s1` and compacted `rc1` must not
    // resurrect either collection into COLLECTIONS or re-insert `rc1` into REGISTER.
    apply_window(&e, &[s1_create_entry, rc_create_entry]);
    assert!(
        e.get_collection(DB, &s1).is_err(),
        "replicated CreateCollection must not resurrect compacted stage s1"
    );
    assert!(
        e.get_collection(DB, &rc_name).is_err(),
        "replicated CreateCollection must not resurrect compacted recreation rc1"
    );
    let logical_id = CollectionId::derive(DB, COLL);
    let snap = register_snapshot(&e);
    let kept_stamps: Vec<Stamp> = snap
        .events
        .iter()
        .filter(|(id, _, _, parked)| *id == logical_id && !*parked)
        .map(|(_, s, _, _)| *s)
        .collect();
    assert_eq!(kept_stamps, vec![b2], "compacted Create event must not resurrect into REGISTER");

    // Route 2: Whole-database snapshot from the lagging peer that still holds `s1` standing must
    // not resurrect `s1` via `restore_collection`.
    let mut progress = SnapshotProgress::whole_database();
    for _ in 0..100 {
        if progress.is_complete() {
            break;
        }
        let page = lagging.snapshot_page(progress.after().cloned(), None).unwrap();
        e.apply_snapshot_page(lagging.node_id(), &mut progress, &page).unwrap();
    }
    assert!(progress.is_complete());
    assert!(
        e.get_collection(DB, &s1).is_err(),
        "snapshot restore_collection from lagging peer must not resurrect compacted stage s1"
    );
    assert_eq!(e.resolve(DB, COLL).unwrap().physical, s2);
    check_store_invariants(&e);
}

/// When `bury_compacted_physicals_in_txn` buries a non-served standing local physical whose birth
/// was already compacted on the snapshot sender (joiner holds `s1` with docs and no `b1` in
/// `REGISTER`, `s1`'s deadline > `b2`), `owed_purges()` discovers `s1` immediately and across a
/// store restart so its documents are never leaked and its late-write scan completes.
#[test]
fn bury_compacted_physical_via_snapshot_discoverable_by_owed_purges_across_restart() {
    let (sender, _ds) = new_engine();
    let jdir = tempfile::tempdir().unwrap();
    let joiner_path = jdir.path().join("joiner.redb");
    let now = physical_now_ms();
    let base = now + 10_000;

    let col = sender.create_collection(DB, COLL).unwrap();
    sender.insert(&col, doc! { "_id": 1_i64, "v": "v0" }).unwrap();

    let s1 = stage_name(COLL, "s1");
    let s2 = stage_name(COLL, "s2");
    let s1_id = CollectionId::derive(DB, &s1);
    let t1 = base + 5_000;
    let t2 = base + 15_000;
    // Give s1 a deadline well above t2 so s2's bind does not doom s1 via deadline alone.
    let d1 = t2 + 60_000;

    let s1_meta = sender.create_stage(DB, &s1, MergePolicy::Document, Hlc::new(d1, 0)).unwrap();
    sender.insert(&s1_meta, doc! { "_id": 10_i64, "v": "s1_doc" }).unwrap();

    // Replicate ONLY s1's creation + document (NOT b1) into joiner so joiner holds s1 standing
    // with docs in DOCS and has NO b1 event in REGISTER.
    let pre_bind_entries = all_entries(&sender);
    let pre_bind_vv = sender.witnessed_vector().unwrap();
    {
        let joiner = Engine::open(&joiner_path).unwrap();
        apply_window_with_vv(&joiner, &pre_bind_entries, &pre_bind_vv);
        assert!(joiner.get_collection(DB, &s1).is_ok());
        assert!(joiner.rows_under(s1_id).unwrap() > 0);
    }

    // Sender now binds s1 (b1), binds s2 (b2), purges s1, and compacts b1 (retaining OUT_LATE_FROM[s1]).
    let b1_stamp = Stamp::new(Hlc::new(t1, 0), sender.node_id(), sender.epoch());
    let b1_entry = OplogEntry {
        stamp: b1_stamp,
        kind: OpKind::BindCollection,
        collection: CollectionId::derive(DB, COLL),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&CollectionBind {
                db: DB.into(),
                name: COLL.into(),
                physical: s1.clone(),
            })
            .unwrap(),
        ),
        meta: None,
    };
    apply_window(&sender, &[b1_entry]);
    let _b2 = make_stage_and_bind(&sender, COLL, &s2, MergePolicy::Document, t2, t2 + 60_000, "v2");
    drain_purges(&sender);

    let ret = retention_policy();
    // Cutoff past b2 (so b1 compacts out of REGISTER while s1 stays in OUT_LATE_FROM).
    let cut_events = t2 + 5_000;
    sender.collect_garbage_at(cut_events + ret.tombstone_secs * 1000, ret).unwrap();
    assert_eq!(compacted_count(&sender, "events"), 1, "b1 compacted on sender");

    // Reopen joiner and pull whole-database snapshot from compacted sender.
    // Because joiner never held b1 and s1's deadline > b2, `settle_noted_names_in_txn` leaves s1
    // alive, and `bury_compacted_physicals_in_txn` takes the `Some((meta, shadow))` burial path.
    {
        let joiner = Engine::open(&joiner_path).unwrap();
        let mut progress = SnapshotProgress::whole_database();
        for _ in 0..100 {
            if progress.is_complete() {
                break;
            }
            let page = sender.snapshot_page(progress.after().cloned(), None).unwrap();
            joiner.apply_snapshot_page(sender.node_id(), &mut progress, &page).unwrap();
        }
        assert!(progress.is_complete());
        assert!(joiner.get_collection(DB, &s1).is_err(), "s1 buried by bury_compacted_physicals");
        assert!(joiner.rows_under(s1_id).unwrap() > 0, "docs remain before purger runs");
        assert!(
            joiner.owed_purges().unwrap().contains(&s1_id),
            "owed_purges must include compacted physical buried via snapshot"
        );
    }

    // Simulate restart before drop purger ran: reopened store must STILL discover s1 in owed_purges
    // and purge every document cleanly.
    let reopened = Engine::open(&joiner_path).unwrap();
    assert!(
        reopened.owed_purges().unwrap().contains(&s1_id),
        "owed_purges must rediscover buried compacted physical after restart"
    );
    drain_purges(&reopened);
    assert_eq!(reopened.rows_under(s1_id).unwrap(), 0, "all docs of buried s1 purged");
    assert!(!reopened.owed_purges().unwrap().contains(&s1_id));
    assert_eq!(reopened.resolve(DB, COLL).unwrap().physical, s2);
    check_store_invariants(&reopened);
}

/// A `LogicalDrop` event must NOT be compacted while `DROP_FACTS` still holds it (for example when
/// `oplog_retention_secs` keeps entries for the collection longer than `tombstone_retention_secs`):
/// otherwise the next settle pass would re-derive and resurrect it. Once `DROP_FACTS` collects,
/// compaction removes `LogicalDrop`, rewrites `REGISTER_VISIBLE` in-place (zero resolve fallback),
/// and a subsequent swap never resurrects it.
#[test]
fn logical_drop_not_compacted_while_drop_facts_held_and_never_resurrects() {
    let (e, _dir) = new_engine();
    let base = physical_now_ms() + 10_000;

    let col = e.create_collection(DB, COLL).unwrap();
    e.insert(&col, doc! { "_id": 1_i64, "v": "v0" }).unwrap();

    let s1 = stage_name(COLL, "s1");
    let s2 = stage_name(COLL, "s2");
    let s3 = stage_name(COLL, "s3");
    let s4 = stage_name(COLL, "s4");
    let t_s1 = base + 4_000;
    let t1 = base + 5_000;
    let t_drop = base + 10_000;
    let t2 = base + 15_000;
    let t3 = base + 20_000;
    let t4 = base + 25_000;

    // Plain `DropCollection` arrives BEFORE any stage of `orders` is known: writes `DROP_FACTS`
    // under `logical_id`. Because `OPLOG` holds `orders`'s insert entry, `collect_dropped_collections`
    // retains `DROP_FACTS[(logical_id, drop_stamp)]` while `oplog_retention_secs` keeps that insert.
    let drop_stamp = Stamp::new(Hlc::new(t_drop, 0), e.node_id(), e.epoch());
    let drop_entry = OplogEntry {
        stamp: drop_stamp,
        kind: OpKind::DropCollection,
        collection: CollectionId::derive(DB, COLL),
        doc_id: None,
        body: Some(bson::serialize_to_vec(&CollectionRef::new(DB, COLL)).unwrap()),
        meta: None,
    };
    apply_window(&e, &[drop_entry]);

    // Now a concurrent stage `s1` created below `drop_stamp` and its binding `b1` arrive,
    // seeding `LogicalDrop@drop_stamp` into `REGISTER` and `REGISTER_DROPS` while `DROP_FACTS`
    // still holds `(logical_id, drop_stamp)`.
    let s1_entry = OplogEntry {
        stamp: Stamp::new(Hlc::new(t_s1, 0), e.node_id(), e.epoch()),
        kind: OpKind::CreateCollection,
        collection: CollectionId::derive(DB, &s1),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&CollectionCreate {
                db: DB.to_string(),
                name: s1.clone(),
                validator: None,
                merge_policy: MergePolicy::Document,
                join_retention_ms: None,
                loss_limits: None,
                stage: Some(StageInfo { deadline: Hlc::new(t1 + 1_000, 0) }),
                indexes: Vec::new(),
                validator_changed: None,
                append_only: false,
            })
            .unwrap(),
        ),
        meta: None,
    };
    let b1_entry = OplogEntry {
        stamp: Stamp::new(Hlc::new(t1, 0), e.node_id(), e.epoch()),
        kind: OpKind::BindCollection,
        collection: CollectionId::derive(DB, COLL),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&CollectionBind {
                db: DB.into(),
                name: COLL.into(),
                physical: s1.clone(),
            })
            .unwrap(),
        ),
        meta: None,
    };
    apply_window(&e, &[s1_entry, b1_entry]);
    let b2 = make_stage_and_bind(&e, COLL, &s2, MergePolicy::Document, t2, t2 + 1_000, "v2");
    drain_purges(&e);

    // Premise: DROP_FACTS holds the collection drop fact at `drop_stamp`.
    let logical_id = CollectionId::derive(DB, COLL);
    {
        let txn = e.db().begin_read().unwrap();
        assert!(
            crate::ended_marks::has_fact_read(&txn, logical_id, &drop_stamp).unwrap(),
            "premise: DROP_FACTS holds plain collection drop fact"
        );
    }

    // Long oplog retention keeps DROP_FACTS alive while tombstone_cutoff is past t2:
    // b1 compacts cleanly, but LogicalDrop@drop_stamp MUST stay while DROP_FACTS holds it.
    let long_oplog = RetentionPolicy::new(86_400, 1);
    let cut1 = t2 + 1_000 + DEFAULT_MAX_CLOCK_SKEW_MS + 30_000;
    e.collect_garbage_at(cut1 + 1_000, long_oplog).unwrap();
    assert_eq!(compacted_count(&e, "events"), 1, "only b1 compacts while DROP_FACTS holds drop");

    let snap1 = register_snapshot(&e);
    let kept1: Vec<Stamp> = snap1
        .events
        .iter()
        .filter(|(id, _, _, parked)| *id == logical_id && !*parked)
        .map(|(_, s, _, _)| *s)
        .collect();
    assert_eq!(kept1, vec![drop_stamp, b2], "LogicalDrop stays until DROP_FACTS is collected");

    // Next swap b3 settles without resurrecting anything.
    let _b3 = make_stage_and_bind(&e, COLL, &s3, MergePolicy::Document, t3, t3 + 1_000, "v3");
    drain_purges(&e);

    // Write an unrelated entry so `b3` (addressed to `logical_id`) is no longer the oplog tail
    // preserved by `collect_oplog`, then run with short oplog retention so `DROP_FACTS` collects
    // and `LogicalDrop` compacts cleanly.
    let other = e.create_collection(DB, "other").unwrap();
    e.insert(&other, doc! { "_id": 1_i64 }).unwrap();
    let short_both = RetentionPolicy::new(1, 1);
    let cut2 = t3 + 1_000 + DEFAULT_MAX_CLOCK_SKEW_MS + 30_000;
    let fallbacks_before = e.register_resolve_fallbacks();
    e.collect_garbage_at(cut2 + 1_000, short_both).unwrap();
    assert_eq!(compacted_count(&e, "events"), 3, "LogicalDrop and b2 now compact");

    // Resolving right after LogicalDrop compaction hits the rewritten VisibleRow with 0 fallbacks.
    assert_eq!(e.resolve(DB, COLL).unwrap().physical, s3);
    assert_eq!(
        e.register_resolve_fallbacks(),
        fallbacks_before,
        "LogicalDrop compaction must rewrite REGISTER_VISIBLE in-place without resolve fallback"
    );

    // Another swap b4 must NEVER resurrect the compacted LogicalDrop.
    let b4 = make_stage_and_bind(&e, COLL, &s4, MergePolicy::Document, t4, t4 + 1_000, "v4");
    drain_purges(&e);
    let snap2 = register_snapshot(&e);
    let kept2: Vec<Stamp> = snap2
        .events
        .iter()
        .filter(|(id, _, _, parked)| *id == logical_id && !*parked)
        .map(|(_, s, _, _)| *s)
        .collect();
    assert!(
        !kept2.contains(&drop_stamp),
        "compacted LogicalDrop must never resurrect on subsequent settle: {kept2:?}"
    );
    assert!(kept2.contains(&b4));
    check_store_invariants(&e);
}

/// Buried stage compaction honors the engine's configured `max_clock_skew` rather than hardcoding
/// the 300s default (both > 300s and < 300s).
#[test]
fn stage_compaction_respects_configured_max_clock_skew() {
    // Part A: max_clock_skew = 600s (> 300s default) holds buried stage past d1 + 350s.
    {
        let (e, _dir) = new_engine();
        e.set_max_clock_skew(std::time::Duration::from_secs(600));
        let base = physical_now_ms() + 10_000;
        let col = e.create_collection(DB, COLL).unwrap();
        e.insert(&col, doc! { "_id": 1_i64, "v": "v0" }).unwrap();

        let s1 = stage_name(COLL, "s1");
        let s2 = stage_name(COLL, "s2");
        let t1 = base + 5_000;
        let d1 = t1 + 1_000;
        let t2 = base + 10_000;
        let d2 = t2 + 1_000;

        let _b1 = make_stage_and_bind(&e, COLL, &s1, MergePolicy::Document, t1, d1, "v1");
        let _b2 = make_stage_and_bind(&e, COLL, &s2, MergePolicy::Document, t2, d2, "v2");
        drain_purges(&e);

        let ret = retention_policy();
        let at_350s = d1 + 350_000;
        e.collect_garbage_at(at_350s + ret.tombstone_secs * 1000, ret).unwrap();
        assert_eq!(compacted_count(&e, "events"), 1);
        assert_eq!(
            compacted_count(&e, "stages"),
            0,
            "stage must not compact at d1 + 350s when max_clock_skew is 600s"
        );

        let at_605s = d1 + 605_000;
        e.collect_garbage_at(at_605s + ret.tombstone_secs * 1000, ret).unwrap();
        assert_eq!(
            compacted_count(&e, "stages"),
            1,
            "stage compacts once cutoff exceeds d1 + configured 600s skew"
        );
    }

    // Part B: max_clock_skew = 5s (< 300s default) compacts buried stage promptly at d1 + 10s.
    {
        let (e, _dir) = new_engine();
        e.set_max_clock_skew(std::time::Duration::from_secs(5));
        let base = physical_now_ms();
        let col = e.create_collection(DB, COLL).unwrap();
        e.insert(&col, doc! { "_id": 1_i64, "v": "v0" }).unwrap();

        let s1 = stage_name(COLL, "s1");
        let s2 = stage_name(COLL, "s2");
        let t1 = base + 500;
        let d1 = t1 + 500;
        let t2 = base + 1_500;
        let d2 = t2 + 500;

        let _b1 = make_stage_and_bind(&e, COLL, &s1, MergePolicy::Document, t1, d1, "v1");
        let _b2 = make_stage_and_bind(&e, COLL, &s2, MergePolicy::Document, t2, d2, "v2");
        drain_purges(&e);

        let ret = retention_policy();
        let at_10s = d1 + 10_000;
        e.collect_garbage_at(at_10s + ret.tombstone_secs * 1000, ret).unwrap();
        assert_eq!(compacted_count(&e, "events"), 1);
        assert_eq!(
            compacted_count(&e, "stages"),
            1,
            "stage compacts promptly at d1 + 10s when max_clock_skew is 5s"
        );
        assert_eq!(compacted_count(&e, "names"), 1);
    }
}

/// Register detector: when Peer A compacted an older unbound stage `s0 < drop` below `drop_bound`
/// (while Peer B still holds `s0`), a newer stage `s1` created strictly above `cut` (`s1 > drop`)
/// on Peer A must NOT mask `RegisterDrop@drop` and cause a false diff against Peer B.
#[test]
fn register_detector_newer_stage_above_cut_does_not_mask_compacted_stage_drop() {
    let (peer_a, _da) = new_engine();
    let (peer_b, _db) = new_engine();
    peer_a.set_max_clock_skew(std::time::Duration::from_secs(2));
    // Place timestamps strictly in the past so peer_a's 2s clock-skew guard accepts them cleanly.
    let base = physical_now_ms() - 60_000;

    let s0 = stage_name(COLL, "s0");
    let s1 = stage_name(COLL, "s1");
    let t_s0 = base + 1_000;
    let d_s0 = t_s0 + 1_000;
    let t_drop = base + 20_000;
    let t_s1 = base + 40_000;

    // Create s0 (short deadline) and drop `orders` at t_drop > t_s0 on peer_a, then replicate
    // both to peer_b so both record `REGISTER_DROPS[(orders, drop_stamp, KIND_DROP)]`.
    let s0_stamp = Stamp::new(Hlc::new(t_s0, 0), peer_a.node_id(), peer_a.epoch());
    let s0_entry = OplogEntry {
        stamp: s0_stamp,
        kind: OpKind::CreateCollection,
        collection: CollectionId::derive(DB, &s0),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&CollectionCreate {
                db: DB.to_string(),
                name: s0.clone(),
                validator: None,
                merge_policy: MergePolicy::Document,
                join_retention_ms: None,
                loss_limits: None,
                stage: Some(StageInfo { deadline: Hlc::new(d_s0, 0) }),
                indexes: Vec::new(),
                validator_changed: None,
                append_only: false,
            })
            .unwrap(),
        ),
        meta: None,
    };
    let drop_stamp = Stamp::new(Hlc::new(t_drop, 0), peer_a.node_id(), peer_a.epoch());
    let drop_entry = OplogEntry {
        stamp: drop_stamp,
        kind: OpKind::DropCollection,
        collection: CollectionId::derive(DB, COLL),
        doc_id: None,
        body: Some(bson::serialize_to_vec(&CollectionRef::new(DB, COLL)).unwrap()),
        meta: None,
    };
    apply_window(&peer_a, &[s0_entry, drop_entry]);
    drain_purges(&peer_a);

    let shared_entries = all_entries(&peer_a);
    let shared_vv = peer_a.witnessed_vector().unwrap();
    apply_window_with_vv(&peer_b, &shared_entries, &shared_vv);
    drain_purges(&peer_b);

    // Compact ONLY s0 on peer_a at cutoff strictly between d_s0 + skew (t_s0 + 3s) and t_drop (t_s0 + 19s),
    // so peer_a's horizon sits strictly below `drop_stamp` while `s0` is gone from peer_a's REGISTER_STAGES.
    peer_a.test_set_tombstone_horizon(Hlc::new(1, 0)).unwrap();
    peer_b.test_set_tombstone_horizon(Hlc::new(1, 0)).unwrap();
    let ret = retention_policy();
    let mid_cutoff = d_s0 + 5_000;
    assert!(mid_cutoff < t_drop);
    peer_a.collect_garbage_at(mid_cutoff + ret.tombstone_secs * 1000, ret).unwrap();
    assert_eq!(compacted_count(&peer_a, "stages"), 1, "premise: s0 compacted on peer_a");
    let a_horizon = peer_a.tombstone_horizon().unwrap().expect("peer_a horizon");
    assert!(
        a_horizon < drop_stamp.hlc,
        "premise: drop_stamp sits strictly above drop_bound ({a_horizon:?} < {:?})",
        drop_stamp.hlc
    );

    // Now peer_a creates a newer stage `s1` strictly ABOVE `cut` (`t_s1 > t_drop`, not replicated to peer_b).
    let s1_stamp = Stamp::new(Hlc::new(t_s1, 0), peer_a.node_id(), peer_a.epoch());
    let s1_entry = OplogEntry {
        stamp: s1_stamp,
        kind: OpKind::CreateCollection,
        collection: CollectionId::derive(DB, &s1),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&CollectionCreate {
                db: DB.to_string(),
                name: s1.clone(),
                validator: None,
                merge_policy: MergePolicy::Document,
                join_retention_ms: None,
                loss_limits: None,
                stage: Some(StageInfo { deadline: Hlc::new(t_s1 + 10_000, 0) }),
                indexes: Vec::new(),
                validator_changed: None,
                append_only: false,
            })
            .unwrap(),
        ),
        meta: None,
    };
    apply_window(&peer_a, &[s1_entry]);

    // Peer B asks Peer A at shared `cut` (covering s0 and drop_stamp, NOT s1):
    // Both peers must include RegisterDrop@drop_stamp -> 0 false diffs!
    let (_ask, reply, finding) = exchange_detector(&peer_b, &peer_a, Some(a_horizon));
    assert!(
        reply.uncollected_differing.is_empty(),
        "newer stage s1 > cut must not mask compacted s0 < drop_stamp: {:?}",
        reply.uncollected_differing
    );
    assert!(finding.asker_lacks.is_empty());
    assert!(!finding.peer_lacks_uncollected);
}
