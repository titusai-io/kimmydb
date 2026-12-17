//! What a replacing `$out`'s bind compares, one field at a time, and what a restart, a second job and a reader on another member see.
//!
//! Each run changes one thing about the target while the job runs, so that a bind which stops comparing that one thing is the only
//! one that passes it.

use bson::doc;
use kimmy_core::{
    Hlc, IndexField, LossLimits, MergePolicy, OpKind, ValidationAction, ValidationLevel,
    ValidatorSpec,
};

use crate::engine::{DurabilityClass, Engine, physical_now_ms};
use crate::error::{OutTargetChange, StorageError};
use crate::gone_arm_guard_tests::{engine, everything, window};
use crate::walk::WalkScope;

fn future() -> Hlc {
    Hlc::new(physical_now_ms() + 600_000, 0)
}

fn count_of(e: &Engine, kind: OpKind) -> usize {
    e.read_oplog_from(Hlc::ZERO, 10_000, WalkScope::Background)
        .unwrap()
        .into_iter()
        .filter(|entry| entry.kind == kind)
        .count()
}

fn orphan_burials(e: &Engine) -> u64 {
    e.out_buried().into_iter().find(|(cause, _)| *cause == "orphan").map_or(0, |(_, n)| n)
}

fn changed(e: &Engine, what: OutTargetChange) -> u64 {
    e.out_target_changed()
        .into_iter()
        .find(|(label, _)| *label == what.as_str())
        .map_or(0, |(_, n)| n)
}

fn documents(e: &Engine) -> Vec<String> {
    let meta = e.resolve("app", "orders").unwrap().meta;
    let mut ids = Vec::new();
    e.for_each_doc(&meta, WalkScope::Background, |_, doc| {
        ids.push(format!("{:?}", doc.get("_id")));
        Ok(true)
    })
    .unwrap();
    ids.sort();
    ids
}

fn validator(level: ValidationLevel, action: ValidationAction) -> ValidatorSpec {
    ValidatorSpec { schema: doc! { "bsonType": "object", "required": ["k"] }, level, action }
}

/// A `field` target with a validator, one document and nothing else, and a stage begun against it with its output staged.
fn field_target_and_stage(e: &Engine) -> crate::PendingBind {
    let target = e
        .create_collection_with_policy(
            "app",
            "orders",
            MergePolicy::Field,
            Some(validator(ValidationLevel::Strict, ValidationAction::Error)),
        )
        .unwrap();
    e.insert(&target, doc! { "_id": 1, "k": 1 }).unwrap();
    let pending = e.begin_out_stage("app", "orders", MergePolicy::Field, future(), true).unwrap();
    e.insert(pending.stage_meta(), doc! { "_id": 2, "k": 2 }).unwrap();
    pending
}

/// What a recreation of the target gives differently from the original, one field at a time.
#[derive(Clone, Copy, Debug)]
enum Differs {
    MergePolicy,
    JoinRetention,
    LossCap,
    ValidatorSchema,
    ValidatorLevel,
    ValidatorAction,
}

/// Drop the target while the job runs and make it again with exactly one option different; the bind must refuse it, and leave the
/// recreated collection as it was made.
fn a_recreation_that_differs_in(what: Differs) {
    let (e, _dir) = engine();
    let pending = field_target_and_stage(&e);
    let original = e.resolve("app", "orders").unwrap().meta;
    e.drop_collection("app", "orders").unwrap();
    e.finish_purges_now().unwrap();
    let (policy, level, action, schema) = match what {
        Differs::MergePolicy => (
            MergePolicy::Document,
            ValidationLevel::Strict,
            ValidationAction::Error,
            doc! { "bsonType": "object", "required": ["k"] },
        ),
        Differs::ValidatorLevel => (
            MergePolicy::Field,
            ValidationLevel::Moderate,
            ValidationAction::Error,
            doc! { "bsonType": "object", "required": ["k"] },
        ),
        Differs::ValidatorAction => (
            MergePolicy::Field,
            ValidationLevel::Strict,
            ValidationAction::Warn,
            doc! { "bsonType": "object", "required": ["k"] },
        ),
        Differs::ValidatorSchema => (
            MergePolicy::Field,
            ValidationLevel::Strict,
            ValidationAction::Error,
            doc! { "bsonType": "object", "required": ["k", "j"] },
        ),
        Differs::JoinRetention | Differs::LossCap => (
            MergePolicy::Field,
            ValidationLevel::Strict,
            ValidationAction::Error,
            doc! { "bsonType": "object", "required": ["k"] },
        ),
    };
    match what {
        Differs::JoinRetention => e.set_default_join_retention(std::time::Duration::from_millis(
            original.join_retention_ms.unwrap() + 3_600_000,
        )),
        Differs::LossCap => e
            .set_default_loss_limits(LossLimits {
                cap: original.loss_limits.unwrap().cap + 1,
                cut_bytes: original.loss_limits.unwrap().cut_bytes,
            })
            .unwrap(),
        _ => {}
    }
    let recreated = e
        .create_collection_with_policy(
            "app",
            "orders",
            policy,
            Some(ValidatorSpec { schema, level, action }),
        )
        .unwrap();
    e.insert(&recreated, doc! { "_id": 7, "k": 7, "j": 7 }).unwrap();

    // the premise: it is the one field that differs
    let now = e.resolve("app", "orders").unwrap().meta;
    let differs = [
        ("merge policy", original.merge_policy != now.merge_policy),
        ("join retention", original.join_retention_ms != now.join_retention_ms),
        ("loss limits", original.loss_limits != now.loss_limits),
        ("validator", original.validator != now.validator),
    ];
    // another merge policy brings its own join retention and loss limits with it; every other run changes one field alone
    let expected = if matches!(what, Differs::MergePolicy) { 3 } else { 1 };
    assert_eq!(
        differs.iter().filter(|(_, d)| *d).count(),
        expected,
        "premise: only what the run changes differs: {differs:?}"
    );

    let outcome = e.bind_out_stage(pending);
    assert!(
        matches!(
            outcome,
            Err(StorageError::OutTargetChanged { what: OutTargetChange::Options, .. })
        ),
        "{what:?}: {outcome:?}"
    );
    assert_eq!(count_of(&e, OpKind::BindCollection), 0, "{what:?}: nothing was bound");
    assert_eq!(count_of(&e, OpKind::AbandonStage), 1, "{what:?}: the stage was abandoned");
    assert_eq!(
        documents(&e),
        vec![format!("{:?}", Some(&bson::Bson::Int32(7)))],
        "{what:?}: the recreation is untouched"
    );
    assert_eq!(changed(&e, OutTargetChange::Options), 1, "{what:?}");
}

#[test]
fn a_target_made_again_with_another_merge_policy_fails_the_bind() {
    a_recreation_that_differs_in(Differs::MergePolicy);
}

#[test]
fn a_target_made_again_with_another_join_retention_fails_the_bind() {
    a_recreation_that_differs_in(Differs::JoinRetention);
}

#[test]
fn a_target_made_again_with_another_loss_cap_fails_the_bind() {
    a_recreation_that_differs_in(Differs::LossCap);
}

#[test]
fn a_target_made_again_with_another_validator_schema_fails_the_bind() {
    a_recreation_that_differs_in(Differs::ValidatorSchema);
}

#[test]
fn a_target_made_again_with_another_validation_level_alone_fails_the_bind() {
    a_recreation_that_differs_in(Differs::ValidatorLevel);
}

#[test]
fn a_target_made_again_with_another_validation_action_alone_fails_the_bind() {
    a_recreation_that_differs_in(Differs::ValidatorAction);
}

/// An index that the target loses while it is made again.
#[test]
fn a_target_made_again_without_one_of_its_indexes_fails_the_bind_and_the_recreation_is_untouched() {
    let (e, _dir) = engine();
    let target = e.create_collection("app", "orders").unwrap();
    e.create_index("app", "orders", vec![IndexField::ascending("k")], false, Some("by_k".into()))
        .unwrap();
    e.insert(&target, doc! { "_id": 1, "k": 1 }).unwrap();
    let pending =
        e.begin_out_stage("app", "orders", MergePolicy::Document, future(), true).unwrap();
    e.insert(pending.stage_meta(), doc! { "_id": 2, "k": 2 }).unwrap();
    e.drop_collection("app", "orders").unwrap();
    e.finish_purges_now().unwrap();
    let recreated = e.create_collection("app", "orders").unwrap();
    e.insert(&recreated, doc! { "_id": 7, "k": 7 }).unwrap();

    let outcome = e.bind_out_stage(pending);
    assert!(
        matches!(
            outcome,
            Err(StorageError::OutTargetChanged { what: OutTargetChange::Indexes, .. })
        ),
        "{outcome:?}"
    );
    assert_eq!(documents(&e), vec![format!("{:?}", Some(&bson::Bson::Int32(7)))]);
}

// -- an index of the same name that is not the same index ------------------------------------------------------------------------

/// The target holds `by_k`; while the job runs it is dropped and made again as `change` says. The names are equal, the content is not.
fn an_index_made_again_as(change: &str, make: impl Fn(&Engine)) {
    let (e, _dir) = engine();
    let target = e.create_collection("app", "orders").unwrap();
    e.create_index("app", "orders", vec![IndexField::ascending("k")], false, Some("by_k".into()))
        .unwrap();
    e.insert(&target, doc! { "_id": 1, "k": 1 }).unwrap();
    let pending =
        e.begin_out_stage("app", "orders", MergePolicy::Document, future(), true).unwrap();
    e.insert(pending.stage_meta(), doc! { "_id": 2, "k": 2 }).unwrap();
    e.drop_index("app", "orders", "by_k").unwrap();
    make(&e);
    let names: Vec<String> =
        e.resolve("app", "orders").unwrap().meta.indexes.iter().map(|i| i.name.clone()).collect();
    assert_eq!(names, vec!["by_k".to_string()], "{change}: premise: the same name stands");
    let outcome = e.bind_out_stage(pending);
    assert!(
        matches!(
            outcome,
            Err(StorageError::OutTargetChanged { what: OutTargetChange::Indexes, .. })
        ),
        "{change}: {outcome:?}"
    );
}

#[test]
fn an_index_of_the_same_name_on_other_keys_fails_the_bind() {
    an_index_made_again_as("other keys", |e| {
        e.create_index(
            "app",
            "orders",
            vec![IndexField::ascending("j")],
            false,
            Some("by_k".into()),
        )
        .unwrap();
    });
}

#[test]
fn an_index_of_the_same_name_made_unique_fails_the_bind() {
    an_index_made_again_as("unique", |e| {
        e.create_index(
            "app",
            "orders",
            vec![IndexField::ascending("k")],
            true,
            Some("by_k".into()),
        )
        .unwrap();
    });
}

#[test]
fn an_index_of_the_same_name_made_descending_fails_the_bind() {
    an_index_made_again_as("descending", |e| {
        e.create_index(
            "app",
            "orders",
            vec![IndexField::descending("k")],
            false,
            Some("by_k".into()),
        )
        .unwrap();
    });
}

#[test]
fn an_index_dropped_and_made_again_just_as_it_was_passes_the_bind() {
    let (e, _dir) = engine();
    let target = e.create_collection("app", "orders").unwrap();
    e.create_index("app", "orders", vec![IndexField::ascending("k")], false, Some("by_k".into()))
        .unwrap();
    e.insert(&target, doc! { "_id": 1, "k": 1 }).unwrap();
    let pending =
        e.begin_out_stage("app", "orders", MergePolicy::Document, future(), true).unwrap();
    e.insert(pending.stage_meta(), doc! { "_id": 2, "k": 2 }).unwrap();
    e.drop_index("app", "orders", "by_k").unwrap();
    e.create_index("app", "orders", vec![IndexField::ascending("k")], false, Some("by_k".into()))
        .unwrap();
    e.bind_out_stage(pending).expect("a definition made again as it was is no change");
    assert_eq!(count_of(&e, OpKind::AbandonStage), 0);
}

#[test]
fn an_index_dropped_while_the_job_runs_fails_the_bind_and_the_drop_stands() {
    let (e, _dir) = engine();
    let target = e.create_collection("app", "orders").unwrap();
    e.create_index("app", "orders", vec![IndexField::ascending("k")], false, Some("by_k".into()))
        .unwrap();
    e.insert(&target, doc! { "_id": 1, "k": 1 }).unwrap();
    let pending =
        e.begin_out_stage("app", "orders", MergePolicy::Document, future(), true).unwrap();
    e.insert(pending.stage_meta(), doc! { "_id": 2, "k": 2 }).unwrap();
    e.drop_index("app", "orders", "by_k").unwrap();
    let outcome = e.bind_out_stage(pending);
    assert!(
        matches!(
            outcome,
            Err(StorageError::OutTargetChanged { what: OutTargetChange::Indexes, .. })
        ),
        "{outcome:?}"
    );
    assert!(
        e.resolve("app", "orders").unwrap().meta.indexes.is_empty(),
        "the drop stands on the old collection"
    );
}

#[test]
fn a_validator_taken_off_the_target_while_the_job_runs_fails_the_bind() {
    let (e, _dir) = engine();
    let target = e
        .create_collection_with_policy(
            "app",
            "orders",
            MergePolicy::Document,
            Some(validator(ValidationLevel::Strict, ValidationAction::Error)),
        )
        .unwrap();
    e.insert(&target, doc! { "_id": 1, "k": 1 }).unwrap();
    let pending =
        e.begin_out_stage("app", "orders", MergePolicy::Document, future(), true).unwrap();
    e.insert(pending.stage_meta(), doc! { "_id": 2, "k": 2 }).unwrap();
    e.set_validator("app", "orders", None).unwrap();
    let outcome = e.bind_out_stage(pending);
    assert!(
        matches!(
            outcome,
            Err(StorageError::OutTargetChanged { what: OutTargetChange::Options, .. })
        ),
        "{outcome:?}"
    );
    assert!(e.resolve("app", "orders").unwrap().meta.validator.is_none(), "the change stands");
}

// -- what is not a change ---------------------------------------------------------------------------------------------------------------

/// A document written to the target while the job runs is no definition change: the bind passes and the output replaces it.
#[test]
fn documents_written_to_the_target_while_the_job_runs_do_not_fail_the_bind_and_are_replaced() {
    let (e, _dir) = engine();
    let target = e.create_collection("app", "orders").unwrap();
    e.insert(&target, doc! { "_id": 1, "k": 1 }).unwrap();
    let pending =
        e.begin_out_stage("app", "orders", MergePolicy::Document, future(), true).unwrap();
    e.insert(pending.stage_meta(), doc! { "_id": 2, "k": 2 }).unwrap();
    e.insert(&target, doc! { "_id": 3, "k": 3 }).unwrap();
    e.bind_out_stage(pending).unwrap();
    assert_eq!(documents(&e), vec![format!("{:?}", Some(&bson::Bson::Int32(2)))]);
}

/// A target that was absent when the job began and still is binds: it is the one case where the stage makes the name.
#[test]
fn a_target_absent_at_the_start_and_untouched_is_bound() {
    let (e, _dir) = engine();
    e.create_database("app").unwrap();
    let pending =
        e.begin_out_stage("app", "orders", MergePolicy::Document, future(), false).unwrap();
    e.insert(pending.stage_meta(), doc! { "_id": 2, "k": 2 }).unwrap();
    e.bind_out_stage(pending).unwrap();
    assert_eq!(documents(&e), vec![format!("{:?}", Some(&bson::Bson::Int32(2)))]);
    assert_eq!(count_of(&e, OpKind::AbandonStage), 0);
}

/// The pass of an identical recreation belongs to a target that existed at the start: one made while the job ran, over an absent one,
/// is a change however alike it is to the stage's own definitions.
#[test]
fn a_target_made_while_the_job_ran_over_an_absent_one_is_a_change_however_alike_it_is_and_is_left_alone()
 {
    let (e, _dir) = engine();
    e.create_database("app").unwrap();
    let pending =
        e.begin_out_stage("app", "orders", MergePolicy::Document, future(), false).unwrap();
    e.insert(pending.stage_meta(), doc! { "_id": 2, "k": 2 }).unwrap();
    let made = e.create_collection("app", "orders").unwrap();
    e.insert(&made, doc! { "_id": 9, "k": 9 }).unwrap();
    let outcome = e.bind_out_stage(pending);
    assert!(
        matches!(
            outcome,
            Err(StorageError::OutTargetChanged { what: OutTargetChange::Indexes, ref detail, .. })
            if detail.contains("created while the $out ran")
        ),
        "{outcome:?}"
    );
    assert_eq!(
        documents(&e),
        vec![format!("{:?}", Some(&bson::Bson::Int32(9)))],
        "the made collection is untouched"
    );
    assert_eq!(orphan_burials(&e), 1);
    assert_eq!(changed(&e, OutTargetChange::Indexes), 1);
}

// -- one transaction ---------------------------------------------------------------------------------------------------------------

/// Whatever a bind does, a stage ends with a binding or with an abandon, never both.
#[test]
fn no_run_ends_with_both_a_binding_and_an_abandon_of_one_stage() {
    type Case = (&'static str, Box<dyn Fn(&Engine)>);
    let cases: Vec<Case> = vec![
        ("nothing changes", Box::new(|_| {})),
        (
            "the target is dropped",
            Box::new(|e| {
                e.drop_collection("app", "orders").unwrap();
            }),
        ),
        (
            "an index is made",
            Box::new(|e| {
                e.create_index(
                    "app",
                    "orders",
                    vec![IndexField::ascending("k")],
                    false,
                    Some("by_k".into()),
                )
                .unwrap();
            }),
        ),
        (
            "the validator changes",
            Box::new(|e| {
                e.set_validator(
                    "app",
                    "orders",
                    Some(validator(ValidationLevel::Strict, ValidationAction::Error)),
                )
                .unwrap();
            }),
        ),
    ];
    for (case, change) in cases {
        let (e, _dir) = engine();
        let target = e.create_collection("app", "orders").unwrap();
        e.insert(&target, doc! { "_id": 1, "k": 1 }).unwrap();
        let pending =
            e.begin_out_stage("app", "orders", MergePolicy::Document, future(), true).unwrap();
        let physical = pending.physical().to_string();
        e.insert(pending.stage_meta(), doc! { "_id": 2, "k": 2 }).unwrap();
        change(&e);
        let _ = e.bind_out_stage(pending);
        let entries = e.read_oplog_from(Hlc::ZERO, 10_000, WalkScope::Background).unwrap();
        let bound = entries.iter().filter(|x| x.kind == OpKind::BindCollection).count();
        let abandoned = entries.iter().filter(|x| x.kind == OpKind::AbandonStage).count();
        assert_eq!(
            bound + abandoned,
            1,
            "{case}: one ending for {physical}: {bound} bindings, {abandoned} abandons"
        );
    }
}

// -- the second job ------------------------------------------------------------------------------------------------------------------

/// Two jobs begun against one target; an index is made between them, so that their snapshots differ. The second binds, and the first,
/// whose snapshot lacks the index the name now has, fails; had the snapshots been equal, both would have bound.
#[test]
fn a_second_job_begun_after_an_index_was_made_binds_and_fails_the_first() {
    let (e, _dir) = engine();
    let target = e.create_collection("app", "orders").unwrap();
    e.insert(&target, doc! { "_id": 1, "k": 1 }).unwrap();
    let first = e.begin_out_stage("app", "orders", MergePolicy::Document, future(), true).unwrap();
    e.insert(first.stage_meta(), doc! { "_id": 2, "k": 2 }).unwrap();
    e.create_index("app", "orders", vec![IndexField::ascending("k")], false, Some("by_k".into()))
        .unwrap();
    let second = e.begin_out_stage("app", "orders", MergePolicy::Document, future(), true).unwrap();
    e.insert(second.stage_meta(), doc! { "_id": 3, "k": 3 }).unwrap();
    e.bind_out_stage(second).expect("the second job saw the index");
    let outcome = e.bind_out_stage(first);
    assert!(
        matches!(
            outcome,
            Err(StorageError::OutTargetChanged { what: OutTargetChange::Indexes, .. })
        ),
        "{outcome:?}"
    );
    assert_eq!(
        documents(&e),
        vec![format!("{:?}", Some(&bson::Bson::Int32(3)))],
        "the second job's output stands"
    );
}

#[test]
fn two_jobs_begun_against_one_unchanged_target_both_bind_and_the_later_wins() {
    let (e, _dir) = engine();
    let target = e.create_collection("app", "orders").unwrap();
    e.insert(&target, doc! { "_id": 1, "k": 1 }).unwrap();
    let first = e.begin_out_stage("app", "orders", MergePolicy::Document, future(), true).unwrap();
    e.insert(first.stage_meta(), doc! { "_id": 2, "k": 2 }).unwrap();
    let second = e.begin_out_stage("app", "orders", MergePolicy::Document, future(), true).unwrap();
    e.insert(second.stage_meta(), doc! { "_id": 3, "k": 3 }).unwrap();
    e.bind_out_stage(second).unwrap();
    e.bind_out_stage(first).expect("an unchanged target is no reason to fail");
    assert_eq!(count_of(&e, OpKind::AbandonStage), 0);
    assert_eq!(count_of(&e, OpKind::BindCollection), 2);
    assert_eq!(
        documents(&e),
        vec![format!("{:?}", Some(&bson::Bson::Int32(2)))],
        "the later binding wins"
    );
}

// -- the label and the counter -----------------------------------------------------------------------------------------------------

#[test]
fn the_change_counter_has_exactly_the_three_labels_a_client_is_told() {
    let (e, _dir) = engine();
    let mut labels: Vec<&str> =
        e.out_target_changed().into_iter().map(|(label, _)| label).collect();
    labels.sort_unstable();
    assert_eq!(labels, vec!["dropped", "indexes", "options"]);
}

// -- a restart --------------------------------------------------------------------------------------------------------------------------

/// A member that is stopped between staging and binding finds the stage on its next start, abandons it, and binds nothing. The
/// executor's pending binding does not outlive the process, and there is no way to bind the stage with a flag the restart made up.
fn a_restart_between_staging_and_the_bind(target_existed: bool) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    let (physical, before) = {
        let e = Engine::open(&path).unwrap();
        if target_existed {
            let target = e.create_collection("app", "orders").unwrap();
            e.insert(&target, doc! { "_id": 1, "k": 1 }).unwrap();
        } else {
            e.create_database("app").unwrap();
        }
        let pending = e
            .begin_out_stage("app", "orders", MergePolicy::Document, future(), target_existed)
            .unwrap();
        e.insert(pending.stage_meta(), doc! { "_id": 2, "k": 2 }).unwrap();
        let physical = pending.physical().to_string();
        // the process stops with the token held: it is leaked, as a stopped process leaks it
        std::mem::forget(pending);
        let before = e.resolve("app", "orders").ok().map(|r| r.physical);
        drop(e);
        (physical, before)
    };

    let e = Engine::open(&path).unwrap();
    assert!(!e.stage_made_this_run("app", &physical), "premise: the stage is no stage of this run");
    assert!(
        e.unbound_stages_of_this_origin().unwrap().iter().any(|s| s.physical == physical),
        "the stage is the scan's"
    );
    assert!(e.abandon_stage_of_this_origin("app", &physical, &|| true).unwrap());
    assert_eq!(count_of(&e, OpKind::AbandonStage), 1, "existed: {target_existed}");
    assert_eq!(count_of(&e, OpKind::BindCollection), 0, "existed: {target_existed}");
    assert_eq!(orphan_burials(&e), 1, "existed: {target_existed}");
    assert_eq!(
        e.resolve("app", "orders").ok().map(|r| r.physical),
        before,
        "the name serves what it did"
    );
    for flag in [true, false] {
        assert!(
            e.bind_out_stage_raw_for_test("app", "orders", &physical, flag).is_err(),
            "the stage cannot be bound with the flag {flag}"
        );
    }
    assert_eq!(
        count_of(&e, OpKind::BindCollection),
        0,
        "existed: {target_existed}: still no binding"
    );
}

#[test]
fn a_restart_between_staging_and_the_bind_abandons_the_stage_of_a_target_that_existed() {
    a_restart_between_staging_and_the_bind(true);
}

#[test]
fn a_restart_between_staging_and_the_bind_abandons_the_stage_of_a_target_that_did_not_exist() {
    a_restart_between_staging_and_the_bind(false);
}

fn crash_image(e: &Engine, into: &std::path::Path) -> Engine {
    let live = e.path().to_path_buf();
    let copy = into.join("kimmy.redb");
    std::fs::copy(&live, &copy).unwrap();
    std::fs::copy(crate::format::sidecar_path(&live), crate::format::sidecar_path(&copy)).unwrap();
    Engine::open(&copy).unwrap()
}

/// The abandon a refused bind mints is flushed before the answer: the store as a crash would leave it, copied the moment the bind
/// returns, holds it, though the class is the coalescing one and a flush is waited for only by a commit that asks.
#[test]
fn the_abandon_a_refused_bind_makes_is_on_the_disk_when_it_answers() {
    let (e, _dir) = engine();
    let target = e.create_collection("app", "orders").unwrap();
    e.insert(&target, doc! { "_id": 1, "k": 1 }).unwrap();
    e.set_durability(DurabilityClass::Coalesced, std::time::Duration::from_secs(30));
    let pending =
        e.begin_out_stage("app", "orders", MergePolicy::Document, future(), true).unwrap();
    e.insert(pending.stage_meta(), doc! { "_id": 2, "k": 2 }).unwrap();
    e.drop_collection("app", "orders").unwrap();
    let outcome = e.bind_out_stage(pending);
    assert!(matches!(outcome, Err(StorageError::OutTargetChanged { .. })), "{outcome:?}");
    let image_dir = tempfile::tempdir().unwrap();
    let image = crash_image(&e, image_dir.path());
    assert_eq!(
        count_of(&image, OpKind::AbandonStage),
        1,
        "the abandon is in the store a crash would leave"
    );
    assert_eq!(count_of(&image, OpKind::BindCollection), 0);
}

// -- three members and a reader ---------------------------------------------------------------------------------------------------

/// Three members hold `orders`; the first replaces it. A reader on another member sees the whole old collection until the binding
/// arrives and the whole new one after, with the old physical buried, and never a mixture of the two.
#[test]
fn a_reader_on_another_member_sees_the_whole_old_collection_or_the_whole_new_one() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let (c, _dc) = engine();
    let target = a.create_collection("app", "orders").unwrap();
    for id in 1..=3 {
        a.insert(&target, doc! { "_id": id, "gen": "old" }).unwrap();
    }
    for other in [&b, &c] {
        window(other, &everything(&a));
    }
    let old_physical = a.resolve("app", "orders").unwrap().physical;

    let pending =
        a.begin_out_stage("app", "orders", MergePolicy::Document, future(), true).unwrap();
    for id in 10..=12 {
        a.insert(pending.stage_meta(), doc! { "_id": id, "gen": "new" }).unwrap();
    }
    // the stage's own entries reach b before the binding does: a stage is never served
    window(&b, &everything(&a));
    let held_by_b = || {
        let meta = b.resolve("app", "orders").unwrap().meta;
        let mut generations = Vec::new();
        b.for_each_doc(&meta, WalkScope::Background, |_, doc| {
            generations.push(doc.get_str("gen").unwrap().to_string());
            Ok(true)
        })
        .unwrap();
        generations
    };
    assert_eq!(
        held_by_b(),
        vec!["old"; 3],
        "before the binding arrives the whole old collection is served"
    );

    a.bind_out_stage(pending).unwrap();
    for other in [&b, &c] {
        window(other, &everything(&a));
    }
    assert_eq!(held_by_b(), vec!["new"; 3], "after it, the whole new one");
    for member in [&a, &b, &c] {
        let now = member.resolve("app", "orders").unwrap();
        assert_ne!(now.physical, old_physical, "the old physical no longer serves the name");
        let buried = member.out_buried().into_iter().find(|(cause, _)| *cause == "bound_out");
        assert_eq!(
            buried.map(|(_, n)| n),
            Some(1),
            "the old physical was buried by the binding, once"
        );
    }
}

// -- a value that is not equal to itself -----------------------------------------------------------------------------------------

/// A partial filter that holds a NaN, dropped and made again just as it was while the job runs, is the same definition: a NaN is
/// not equal to a NaN as a double, and the bind must not make it a change for good.
#[test]
fn a_partial_filter_holding_a_nan_made_again_as_it_was_is_no_change() {
    let (e, _dir) = engine();
    let target = e.create_collection("app", "orders").unwrap();
    let make = |e: &Engine| {
        e.create_index_with(
            "app",
            "orders",
            vec![IndexField::ascending("k")],
            false,
            crate::meta::Enforcement::Local,
            Some("by_k".into()),
            None,
            Some(doc! { "k": { "$gte": f64::NAN } }),
        )
        .unwrap();
    };
    make(&e);
    e.insert(&target, doc! { "_id": 1, "k": 1 }).unwrap();
    let pending =
        e.begin_out_stage("app", "orders", MergePolicy::Document, future(), true).unwrap();
    e.insert(pending.stage_meta(), doc! { "_id": 2, "k": 2 }).unwrap();
    e.drop_index("app", "orders", "by_k").unwrap();
    make(&e);
    e.bind_out_stage(pending).expect("the same filter made again is no change");
}

#[test]
fn a_partial_filter_holding_a_nan_changed_to_another_is_a_change() {
    let (e, _dir) = engine();
    let target = e.create_collection("app", "orders").unwrap();
    e.create_index_with(
        "app",
        "orders",
        vec![IndexField::ascending("k")],
        false,
        crate::meta::Enforcement::Local,
        Some("by_k".into()),
        None,
        Some(doc! { "k": { "$gte": f64::NAN } }),
    )
    .unwrap();
    e.insert(&target, doc! { "_id": 1, "k": 1 }).unwrap();
    let pending =
        e.begin_out_stage("app", "orders", MergePolicy::Document, future(), true).unwrap();
    e.drop_index("app", "orders", "by_k").unwrap();
    e.create_index_with(
        "app",
        "orders",
        vec![IndexField::ascending("k")],
        false,
        crate::meta::Enforcement::Local,
        Some("by_k".into()),
        None,
        Some(doc! { "k": { "$gte": 0.0 } }),
    )
    .unwrap();
    let outcome = e.bind_out_stage(pending);
    assert!(
        matches!(
            outcome,
            Err(StorageError::OutTargetChanged { what: OutTargetChange::Indexes, .. })
        ),
        "{outcome:?}"
    );
}
