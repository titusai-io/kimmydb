//! Storage tests for the replacing `$out` bind function: single-binding guard, target
//! comparison by content, vector re-check, parked-event refusal, clock-ahead refusal, deadline
//! expiry, swap counter accounting, and purge independence.

use bson::doc;
use kimmy_core::{
    CollectionBind, CollectionId, Epoch, Hlc, IndexField, MergePolicy, NodeId, OpKind,
    RegisterEvent, Stamp, ValidationAction, ValidationLevel, ValidatorSpec, VectorConfig,
    VectorSet,
};

use crate::engine::{Engine, WriterHolder, physical_now_ms};
use crate::error::{OutTargetChange, StorageError};
use crate::merge::SinkMode;
use crate::walk::WalkScope;

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let e = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    (e, dir)
}

fn future_deadline() -> Hlc {
    Hlc::new(physical_now_ms() + 600_000, 0)
}

fn oplog_bind_count(engine: &Engine) -> usize {
    engine
        .read_oplog_from(Hlc::ZERO, 10_000, WalkScope::Background)
        .unwrap()
        .into_iter()
        .filter(|e| e.kind == OpKind::BindCollection)
        .count()
}

fn oplog_abandon_count(engine: &Engine) -> usize {
    engine
        .read_oplog_from(Hlc::ZERO, 10_000, WalkScope::Background)
        .unwrap()
        .into_iter()
        .filter(|e| e.kind == OpKind::AbandonStage)
        .count()
}

fn orphan_burials(engine: &Engine) -> u64 {
    engine.out_buried().into_iter().find(|(c, _)| *c == "orphan").map_or(0, |(_, n)| n)
}

fn target_changed_count(engine: &Engine, what: OutTargetChange) -> u64 {
    engine.out_target_changed().into_iter().find(|(w, _)| *w == what.as_str()).map_or(0, |(_, n)| n)
}

/// Bind once, then attempt a second bind through the test seam: refused with `Corrupt`, only one
/// `BindCollection` in the oplog, the register unchanged, and `kimmy_out_swaps_total` up by one.
#[test]
fn the_bind_function_refuses_a_second_binding_of_a_stage_and_the_oplog_holds_one() {
    let (e, _d) = engine();
    let target = e.create_collection("app", "orders").unwrap();
    e.insert(&target, doc! { "_id": 1, "v": "old" }).unwrap();

    let pending =
        e.begin_out_stage("app", "orders", MergePolicy::Document, future_deadline(), true).unwrap();
    let physical = pending.physical().to_string();
    e.insert(pending.stage_meta(), doc! { "_id": 2, "v": "new" }).unwrap();

    let first_stamp = e.bind_out_stage(pending).unwrap();
    assert_eq!(e.out_swaps(), 1);
    assert_eq!(oplog_bind_count(&e), 1);
    assert_eq!(e.resolve("app", "orders").unwrap().physical, physical);
    assert_eq!(e.resolve("app", "orders").unwrap().visible, Some(first_stamp));

    let second = e.bind_out_stage_raw_for_test("app", "orders", &physical, true);
    assert!(
        matches!(second, Err(StorageError::Corrupt(ref msg)) if msg.contains("second binding")),
        "expected Corrupt(second binding), got {second:?}"
    );
    assert_eq!(oplog_bind_count(&e), 1, "second bind must write no oplog entry");
    assert_eq!(oplog_abandon_count(&e), 0, "guard refusal must abandon nothing");
    assert_eq!(e.out_swaps(), 1, "out_swaps must stay at 1");
    assert_eq!(e.resolve("app", "orders").unwrap().visible, Some(first_stamp));
}

/// The bind function refuses when the stage's binding is only parked in the register.
#[test]
fn a_parked_binding_of_a_stage_refuses_the_bind() {
    let (e, _d) = engine();
    let target = e.create_collection("app", "orders").unwrap();
    e.insert(&target, doc! { "_id": 1 }).unwrap();

    let pending =
        e.begin_out_stage("app", "orders", MergePolicy::Document, future_deadline(), true).unwrap();
    let physical = pending.physical().to_string();
    let stage_created = pending.stage_created();

    // Plant a parked binding of the same stage (simulating out-of-position arrival).
    let parked_stamp = Stamp::new(
        Hlc::new(stage_created.hlc.wall_ms + 10, 0),
        stage_created.node,
        stage_created.epoch,
    );
    let txn = e.begin_write(WriterHolder::Ddl).unwrap();
    crate::register::park(
        &txn,
        "app",
        "orders",
        parked_stamp,
        RegisterEvent::Bind { physical: physical.clone() },
    )
    .unwrap();
    txn.commit().unwrap();

    let err = e.bind_out_stage(pending);
    assert!(
        matches!(err, Err(StorageError::Corrupt(ref msg)) if msg.contains("second binding")),
        "parked binding must refuse bind, got {err:?}"
    );
    assert_eq!(oplog_abandon_count(&e), 0, "guard refusal must abandon nothing");
}

/// A stage that was already abandoned is never bound.
#[test]
fn an_abandoned_stage_is_never_bound() {
    let (e, _d) = engine();
    let target = e.create_collection("app", "orders").unwrap();
    e.insert(&target, doc! { "_id": 1 }).unwrap();

    let pending =
        e.begin_out_stage("app", "orders", MergePolicy::Document, future_deadline(), true).unwrap();
    let physical = pending.physical().to_string();
    assert!(e.abandon_stage_of_this_origin("app", &physical, &|| true).unwrap());

    let err = e.bind_out_stage(pending);
    assert!(
        matches!(err, Err(StorageError::Corrupt(_))),
        "abandoned stage must be refused as Corrupt, got {err:?}"
    );
    assert_eq!(oplog_bind_count(&e), 0);
}

/// A local binding and a replicated binding each count exactly one swap on their respective members.
#[test]
fn a_local_binding_and_a_replicated_one_count_one_swap_each() {
    let (a, _da) = engine();
    let (b, _db) = engine();

    let target = a.create_collection("app", "orders").unwrap();
    a.insert(&target, doc! { "_id": 1 }).unwrap();

    let pending =
        a.begin_out_stage("app", "orders", MergePolicy::Document, future_deadline(), true).unwrap();
    a.insert(pending.stage_meta(), doc! { "_id": 2 }).unwrap();
    let _bind_stamp = a.bind_out_stage(pending).unwrap();

    assert_eq!(a.out_swaps(), 1, "local binder counts 1 swap");

    // Replicate in a window (complete oplog from `a` up to its witnessed vector).
    let entries = a.read_oplog_from(Hlc::ZERO, 10_000, WalkScope::Background).unwrap();
    let window = a.witnessed_vector().unwrap();
    b.apply_peer_batch(&window, &entries, Hlc::MAX, true).unwrap();
    assert_eq!(b.out_swaps(), 1, "replicated receiver counts 1 swap");
}

/// Target dropped during the `$out`: 409 `out_target_changed` (`dropped`), stage abandoned in the
/// same transaction, `orphan` burial +1, `kimmy_out_target_changed_total{what="dropped"}` +1.
#[test]
fn target_dropped_during_out_abandons_and_reports_dropped() {
    let (e, _d) = engine();
    let target = e.create_collection("app", "orders").unwrap();
    e.insert(&target, doc! { "_id": 1 }).unwrap();

    let pending =
        e.begin_out_stage("app", "orders", MergePolicy::Document, future_deadline(), true).unwrap();
    e.insert(pending.stage_meta(), doc! { "_id": 2 }).unwrap();

    e.drop_collection("app", "orders").unwrap();

    let err = e.bind_out_stage(pending);
    assert!(
        matches!(err, Err(StorageError::OutTargetChanged { what: OutTargetChange::Dropped, .. })),
        "expected OutTargetChanged::Dropped, got {err:?}"
    );
    assert_eq!(oplog_bind_count(&e), 0);
    assert_eq!(oplog_abandon_count(&e), 1);
    assert_eq!(orphan_burials(&e), 1);
    assert_eq!(target_changed_count(&e, OutTargetChange::Dropped), 1);
    assert_eq!(e.out_swaps(), 0);
}

/// Database dropped during the `$out`: target no longer stands -> 409 `dropped`.
#[test]
fn database_dropped_during_out_abandons_and_reports_dropped() {
    let (e, _d) = engine();
    let target = e.create_collection("app", "orders").unwrap();
    e.insert(&target, doc! { "_id": 1 }).unwrap();

    let pending =
        e.begin_out_stage("app", "orders", MergePolicy::Document, future_deadline(), true).unwrap();
    e.insert(pending.stage_meta(), doc! { "_id": 2 }).unwrap();

    e.drop_database("app").unwrap();

    let err = e.bind_out_stage(pending);
    assert!(
        matches!(err, Err(StorageError::OutTargetChanged { what: OutTargetChange::Dropped, .. })),
        "expected OutTargetChanged::Dropped after database drop, got {err:?}"
    );
    assert_eq!(oplog_bind_count(&e), 0);
    assert_eq!(target_changed_count(&e, OutTargetChange::Dropped), 1);
}

/// Target dropped and identically recreated (same options, validator, and indexes) succeeds.
#[test]
fn target_recreated_identically_during_out_succeeds() {
    let (e, _d) = engine();
    let target = e.create_collection("app", "orders").unwrap();
    e.create_index("app", "orders", vec![IndexField::ascending("k")], true, Some("by_k".into()))
        .unwrap();
    e.insert(&target, doc! { "_id": 1, "k": 10 }).unwrap();

    let pending =
        e.begin_out_stage("app", "orders", MergePolicy::Document, future_deadline(), true).unwrap();
    let physical = pending.physical().to_string();
    e.write_documents(pending.stage_meta(), vec![doc! { "_id": 2, "k": 20 }], SinkMode::Insert)
        .unwrap();

    e.drop_collection("app", "orders").unwrap();
    e.finish_purges_now().unwrap();
    let recreated = e.create_collection("app", "orders").unwrap();
    e.create_index("app", "orders", vec![IndexField::ascending("k")], true, Some("by_k".into()))
        .unwrap();
    e.insert(&recreated, doc! { "_id": 3, "k": 30 }).unwrap();

    e.bind_out_stage(pending).unwrap();
    assert_eq!(e.resolve("app", "orders").unwrap().physical, physical);
    assert_eq!(e.out_swaps(), 1);
    assert_eq!(target_changed_count(&e, OutTargetChange::Options), 0);
    assert_eq!(target_changed_count(&e, OutTargetChange::Indexes), 0);
}

/// Target options (validator) changed during the `$out`: 409 `options`, stage abandoned.
#[test]
fn target_validator_changed_during_out_abandons_and_reports_options() {
    let (e, _d) = engine();
    let target = e.create_collection("app", "orders").unwrap();
    e.insert(&target, doc! { "_id": 1, "k": 1 }).unwrap();

    let pending =
        e.begin_out_stage("app", "orders", MergePolicy::Document, future_deadline(), true).unwrap();
    e.insert(pending.stage_meta(), doc! { "_id": 2, "k": 2 }).unwrap();

    let spec = ValidatorSpec {
        schema: doc! { "bsonType": "object", "required": ["k"] },
        level: ValidationLevel::Strict,
        action: ValidationAction::Error,
    };
    e.set_validator("app", "orders", Some(spec)).unwrap();

    let err = e.bind_out_stage(pending);
    assert!(
        matches!(err, Err(StorageError::OutTargetChanged { what: OutTargetChange::Options, .. })),
        "expected OutTargetChanged::Options, got {err:?}"
    );
    assert_eq!(oplog_abandon_count(&e), 1);
    assert_eq!(orphan_burials(&e), 1);
    assert_eq!(target_changed_count(&e, OutTargetChange::Options), 1);
}

/// Target index added or dropped during the `$out`: 409 `indexes`, stage abandoned.
#[test]
fn target_index_changed_during_out_abandons_and_reports_indexes() {
    let (e, _d) = engine();
    let target = e.create_collection("app", "orders").unwrap();
    e.insert(&target, doc! { "_id": 1, "k": 1 }).unwrap();

    let pending =
        e.begin_out_stage("app", "orders", MergePolicy::Document, future_deadline(), true).unwrap();
    e.insert(pending.stage_meta(), doc! { "_id": 2, "k": 2 }).unwrap();

    e.create_index("app", "orders", vec![IndexField::ascending("k")], false, Some("by_k".into()))
        .unwrap();

    let err = e.bind_out_stage(pending);
    assert!(
        matches!(err, Err(StorageError::OutTargetChanged { what: OutTargetChange::Indexes, .. })),
        "expected OutTargetChanged::Indexes, got {err:?}"
    );
    assert_eq!(oplog_abandon_count(&e), 1);
    assert_eq!(orphan_burials(&e), 1);
    assert_eq!(target_changed_count(&e, OutTargetChange::Indexes), 1);
}

/// Target absent at start and created while the `$out` ran: 409 `indexes`, stage abandoned.
#[test]
fn target_created_during_out_when_absent_at_start_reports_indexes() {
    let (e, _d) = engine();
    e.create_database("app").unwrap();

    let pending = e
        .begin_out_stage("app", "orders", MergePolicy::Document, future_deadline(), false)
        .unwrap();
    e.insert(pending.stage_meta(), doc! { "_id": 2 }).unwrap();

    e.create_collection("app", "orders").unwrap();

    let err = e.bind_out_stage(pending);
    assert!(
        matches!(
            err,
            Err(StorageError::OutTargetChanged { what: OutTargetChange::Indexes, ref detail, .. })
            if detail.contains("created while the $out ran")
        ),
        "expected OutTargetChanged::Indexes (created), got {err:?}"
    );
    assert_eq!(oplog_abandon_count(&e), 1);
    assert_eq!(target_changed_count(&e, OutTargetChange::Indexes), 1);
}

/// A parked logical drop on the name refuses the bind with 503 `NameSuperseded` (`parked: true`),
/// abandons the stage in the same transaction, and does NOT move `kimmy_out_target_changed_total`.
#[test]
fn parked_logical_drop_refuses_bind_with_name_superseded_and_no_target_changed_count() {
    let (e, _d) = engine();
    let target = e.create_collection("app", "orders").unwrap();
    e.insert(&target, doc! { "_id": 1 }).unwrap();

    let pending =
        e.begin_out_stage("app", "orders", MergePolicy::Document, future_deadline(), true).unwrap();
    let stage_created = pending.stage_created();

    let drop_stamp =
        Stamp::new(Hlc::new(stage_created.hlc.wall_ms + 5, 0), NodeId::generate(), Epoch::ZERO);
    let txn = e.begin_write(WriterHolder::Ddl).unwrap();
    crate::register::park(&txn, "app", "orders", drop_stamp, RegisterEvent::LogicalDrop).unwrap();
    txn.commit().unwrap();

    let err = e.bind_out_stage(pending);
    assert!(
        matches!(err, Err(StorageError::NameSuperseded { parked: true, .. })),
        "expected NameSuperseded(parked: true), got {err:?}"
    );
    assert_eq!(oplog_abandon_count(&e), 1);
    assert_eq!(orphan_burials(&e), 1);
    assert_eq!(target_changed_count(&e, OutTargetChange::Dropped), 0);
    assert_eq!(target_changed_count(&e, OutTargetChange::Options), 0);
    assert_eq!(target_changed_count(&e, OutTargetChange::Indexes), 0);
}

/// A parked recreation of the name (a `Create` that arrived ahead of its position) refuses the bind the same way a parked
/// logical drop does: `NameSuperseded` (`parked: true`), the stage abandoned, no target change counted.
#[test]
fn parked_recreation_refuses_bind_with_name_superseded_and_no_target_changed_count() {
    let (e, _d) = engine();
    let target = e.create_collection("app", "orders").unwrap();
    e.insert(&target, doc! { "_id": 1 }).unwrap();

    let pending =
        e.begin_out_stage("app", "orders", MergePolicy::Document, future_deadline(), true).unwrap();
    let stage_created = pending.stage_created();

    let create_stamp =
        Stamp::new(Hlc::new(stage_created.hlc.wall_ms + 5, 0), NodeId::generate(), Epoch::ZERO);
    let txn = e.begin_write(WriterHolder::Ddl).unwrap();
    crate::register::park(
        &txn,
        "app",
        "orders",
        create_stamp,
        RegisterEvent::Create { physical: "orders.__rc.x".into() },
    )
    .unwrap();
    txn.commit().unwrap();

    let err = e.bind_out_stage(pending);
    assert!(
        matches!(err, Err(StorageError::NameSuperseded { parked: true, event, .. }) if event == create_stamp),
        "expected NameSuperseded(parked: true) at the recreation's stamp, got {err:?}"
    );
    assert_eq!(oplog_abandon_count(&e), 1);
    assert_eq!(orphan_burials(&e), 1);
    assert_eq!(target_changed_count(&e, OutTargetChange::Dropped), 0);
    assert_eq!(target_changed_count(&e, OutTargetChange::Options), 0);
    assert_eq!(target_changed_count(&e, OutTargetChange::Indexes), 0);
}

/// A database drop held ahead of its position (parked for every name of the database that has a stage below it) refuses the
/// bind with `NameSuperseded` (`parked: true`) at the drop's stamp, and abandons the stage. A database drop parks as a `LogicalDrop`
/// row in the name's own timeline, so the one search of that timeline finds it; this row pins that path.
#[test]
fn parked_database_drop_refuses_bind_with_name_superseded_and_no_target_changed_count() {
    let (e, _d) = engine();
    let target = e.create_collection("app", "orders").unwrap();
    e.insert(&target, doc! { "_id": 1 }).unwrap();

    let pending =
        e.begin_out_stage("app", "orders", MergePolicy::Document, future_deadline(), true).unwrap();
    let stage_created = pending.stage_created();

    let drop_stamp =
        Stamp::new(Hlc::new(stage_created.hlc.wall_ms + 5, 0), NodeId::generate(), Epoch::ZERO);
    let txn = e.begin_write(WriterHolder::Ddl).unwrap();
    assert!(crate::register::park_database_drop_in(&txn, "app", drop_stamp).unwrap());
    txn.commit().unwrap();

    let err = e.bind_out_stage(pending);
    assert!(
        matches!(err, Err(StorageError::NameSuperseded { parked: true, event, .. }) if event == drop_stamp),
        "expected NameSuperseded(parked: true) at the database drop's stamp, got {err:?}"
    );
    assert_eq!(oplog_abandon_count(&e), 1);
    assert_eq!(orphan_burials(&e), 1);
    assert_eq!(target_changed_count(&e, OutTargetChange::Dropped), 0);
    assert_eq!(target_changed_count(&e, OutTargetChange::Options), 0);
    assert_eq!(target_changed_count(&e, OutTargetChange::Indexes), 0);
}

/// Target gains a vector config before bind: refused with `OutTargetHasVectors` and abandoned.
#[test]
fn target_with_vectors_at_bind_is_refused_and_abandoned() {
    let (e, _d) = engine();
    let target = e.create_collection("app", "orders").unwrap();
    e.insert(&target, doc! { "_id": 1, "text": "hello" }).unwrap();

    let pending =
        e.begin_out_stage("app", "orders", MergePolicy::Document, future_deadline(), true).unwrap();
    let stage_created = pending.stage_created();

    // Simulate a vector config arriving via replication while the stage is in flight.
    let cfg = VectorConfig {
        fields: vec!["text".into()],
        provider: kimmy_core::ProviderConfig::Byo {},
        dim: 4,
        metric: kimmy_core::Metric::Cosine,
        document_prefix: None,
        query_prefix: None,
        chunk: kimmy_core::ChunkConfig::default(),
    };
    let vec_stamp =
        Stamp::new(Hlc::new(stage_created.hlc.wall_ms + 2, 0), NodeId::generate(), Epoch::ZERO);
    let vec_entry = kimmy_core::OplogEntry {
        stamp: vec_stamp,
        kind: OpKind::ConfigureVectors,
        collection: target.id,
        doc_id: None,
        meta: None,
        body: Some(
            bson::serialize_to_vec(&VectorSet {
                db: "app".into(),
                collection: "orders".into(),
                config: Some(cfg),
            })
            .unwrap(),
        ),
    };
    e.apply_batch(&[vec_entry]).unwrap();

    let err = e.bind_out_stage(pending);
    assert!(
        matches!(err, Err(StorageError::OutTargetHasVectors { .. })),
        "expected OutTargetHasVectors, got {err:?}"
    );
    assert_eq!(oplog_abandon_count(&e), 1);
    assert_eq!(orphan_burials(&e), 1);
}

/// A stage whose effective deadline has passed before binding is refused with `DeadlineExceeded`
/// and abandoned in the same transaction.
#[test]
fn stage_past_deadline_at_bind_is_refused_and_abandoned() {
    let (e, _d) = engine();
    let target = e.create_collection("app", "orders").unwrap();
    e.insert(&target, doc! { "_id": 1 }).unwrap();

    // Deadline clamped to creation.hlc (Hlc::ZERO < creation.hlc), so any later bind_stamp is
    // strictly above effective_deadline.
    let pending =
        e.begin_out_stage("app", "orders", MergePolicy::Document, Hlc::ZERO, true).unwrap();

    let err = e.bind_out_stage(pending);
    assert!(
        matches!(err, Err(StorageError::Core(kimmy_core::Error::DeadlineExceeded))),
        "expected DeadlineExceeded, got {err:?}"
    );
    assert_eq!(oplog_bind_count(&e), 0);
    assert_eq!(oplog_abandon_count(&e), 1);
    assert_eq!(orphan_burials(&e), 1);
}

/// A replacing `$out` of a name whose old physical is still purging never answers
/// `CollectionPurging`.
#[test]
fn a_replacing_out_of_a_name_whose_old_physical_is_still_purging_never_answers_collection_purging()
{
    let (e, _d) = engine();
    let target = e.create_collection("app", "orders").unwrap();
    e.insert(&target, doc! { "_id": 1 }).unwrap();

    e.set_purge_deferral(std::time::Duration::from_secs(3600));
    let p1 =
        e.begin_out_stage("app", "orders", MergePolicy::Document, future_deadline(), true).unwrap();
    e.insert(p1.stage_meta(), doc! { "_id": 2 }).unwrap();
    e.bind_out_stage(p1).unwrap();
    // the premise: the old physical is bound out, its rows are still held and its purge is deferred past now
    let old_id = target.id;
    assert!(e.purge_pending(old_id).unwrap(), "premise: the old physical's purge is owed");
    assert!(e.rows_under(old_id).unwrap() > 0, "premise: its rows are still there");
    assert!(
        e.purge_deferred_until(old_id).unwrap().is_some(),
        "premise: its purge is deferred past now"
    );

    let p2 =
        e.begin_out_stage("app", "orders", MergePolicy::Document, future_deadline(), true).unwrap();
    let p2_name = p2.physical().to_string();
    e.insert(p2.stage_meta(), doc! { "_id": 3 }).unwrap();
    e.bind_out_stage(p2).unwrap();

    assert_eq!(e.resolve("app", "orders").unwrap().physical, p2_name);
    assert_eq!(e.out_swaps(), 2);
}

/// `bind_out_stage` checks clock health and refuses with `OwnStampsRefused` without minting a
/// bind or abandon when this member's logical clock leads its physical clock past the bound.
#[test]
fn bind_refuses_with_clock_ahead_when_own_stamps_would_be_refused() {
    let (e, _d) = engine();
    let target = e.create_collection("app", "orders").unwrap();
    e.insert(&target, doc! { "_id": 1 }).unwrap();

    let pending =
        e.begin_out_stage("app", "orders", MergePolicy::Document, future_deadline(), true).unwrap();

    let far =
        Stamp::new(Hlc::new(physical_now_ms() + 1_000_000, 0), NodeId::generate(), Epoch::ZERO);
    e.advance_clock_past(&far);

    let err = e.bind_out_stage(pending);
    assert!(
        matches!(err, Err(StorageError::OwnStampsRefused(_))),
        "expected OwnStampsRefused, got {err:?}"
    );
    assert_eq!(oplog_bind_count(&e), 0);
    assert_eq!(oplog_abandon_count(&e), 0, "no abandon is minted while own stamps are refused");
}

/// Two members that share a target `orders` holding one document, as a replacing `$out` on either finds it.
fn two_members_sharing_a_target() -> (Engine, tempfile::TempDir, Engine, tempfile::TempDir) {
    use crate::gone_arm_guard_tests::{everything, window};
    let (a, da) = engine();
    let (b, db) = engine();
    let target = a.create_collection("app", "orders").unwrap();
    a.insert(&target, doc! { "_id": 1, "v": "old" }).unwrap();
    window(&b, &everything(&a));
    (a, da, b, db)
}

/// A peer binds its own `$out` above this writer's stage deadline. The member's own bind then answers the deadline, as any bind
/// of a stage past its deadline does: never a corruption error (and no assertion in a debug build), because a peer's clock running
/// ahead is an ordinary event and not a bug of the executor. The peer's binding buried the stage, so there is nothing left to abandon.
#[test]
fn a_peers_binding_above_the_deadline_makes_the_bind_a_deadline_refusal_and_never_corruption() {
    use crate::gone_arm_guard_tests::{everything, window};
    let (a, _da, b, _db) = two_members_sharing_a_target();
    let short = Hlc::new(physical_now_ms() + 150, 0);
    let mine = a.begin_out_stage("app", "orders", MergePolicy::Document, short, true).unwrap();
    let mine_physical = mine.physical().to_string();
    let theirs =
        b.begin_out_stage("app", "orders", MergePolicy::Document, future_deadline(), true).unwrap();
    b.insert(theirs.stage_meta(), doc! { "_id": 2 }).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(250));
    b.bind_out_stage(theirs).unwrap();
    window(&a, &everything(&b));
    assert!(
        a.get_collection("app", &mine_physical).is_err(),
        "premise: the peer's binding above the deadline buried this member's stage"
    );

    let refused = a.bind_out_stage(mine);
    assert!(
        matches!(refused, Err(StorageError::Core(kimmy_core::Error::DeadlineExceeded))),
        "expected DeadlineExceeded, got {refused:?}"
    );
    assert_eq!(oplog_bind_count(&a), 1, "only the peer's binding is in the log");
    assert_eq!(oplog_abandon_count(&a), 0, "a buried stage is not abandoned again");
}

/// Suppress unused import warning on CollectionBind in tests that don't directly construct it.
#[test]
fn collection_bind_payload_round_trips() {
    let bind = CollectionBind { db: "app".into(), name: "orders".into(), physical: "s".into() };
    let bytes = bson::serialize_to_vec(&bind).unwrap();
    let decoded: CollectionBind = bson::deserialize_from_slice(&bytes).unwrap();
    assert_eq!(decoded, bind);
    let _ = CollectionId::derive("app", "orders");
}
