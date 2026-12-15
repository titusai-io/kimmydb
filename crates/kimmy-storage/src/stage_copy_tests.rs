//! A stage is made with its target's definitions (ADR-272): the writer reads the physical the target's name answers from when the job
//! begins, and the stage's creation entry carries each of its indexes with the stamp it was made with (none of its index tombstones), its
//! validator with its own stamp, and for a `field` target its `R` and `K`. Every member that takes the creation makes the stage with them,
//! empty, before any staged row, whether or not it ever held the target. A stage made with a policy other than its target's is refused,
//! and with no target the stage has no definitions and the writer's defaults.

use std::time::Duration;

use bson::doc;
use kimmy_core::{
    CollectionBind, CollectionCreate, CollectionId, Hlc, IndexField, IndexMeta, LossLimits,
    MergePolicy, OpKind, OplogEntry, Stamp, ValidatorSpec,
};

use redb::ReadableDatabase;

use crate::gone_arm_guard_tests::{engine, everything, window};
use crate::{Engine, WalkScope, physical_now_ms};

const DB: &str = "app";
const STAGE: &str = "orders.__stg.c1";

fn a_minute_away() -> Hlc {
    Hlc::new(physical_now_ms() + 60_000, 0)
}

fn creation_of(by: &Engine, physical: &str) -> OplogEntry {
    let id = CollectionId::derive(DB, physical);
    everything(by)
        .into_iter()
        .find(|e| e.kind == OpKind::CreateCollection && e.collection == id)
        .expect("the creation is in the oplog")
}

fn body_of(creation: &OplogEntry) -> CollectionCreate {
    bson::deserialize_from_slice(creation.body.as_deref().expect("a creation has a body"))
        .expect("the creation body decodes")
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
            .expect("the binding encodes"),
        ),
        meta: None,
    }
}

fn validator() -> ValidatorSpec {
    ValidatorSpec {
        schema: doc! { "bsonType": "object", "title": "orders" },
        action: Default::default(),
        level: Default::default(),
    }
}

fn index_names(indexes: &[IndexMeta]) -> Vec<String> {
    let mut names: Vec<String> = indexes.iter().map(|i| i.name.clone()).collect();
    names.sort();
    names
}

fn limits(cap: u16, cut_bytes: u32) -> LossLimits {
    LossLimits { cap, cut_bytes }
}

const DAY_MS: u64 = 86_400_000;

#[test]
fn a_field_stage_keeps_its_targets_r_and_k_on_the_writer_and_on_a_replica_after_the_bind() {
    let (w, _dw) = engine();
    w.set_default_join_retention(Duration::from_millis(2 * DAY_MS));
    w.set_default_loss_limits(limits(8, 512)).expect("the writer's limits are in bounds");
    let target = w
        .create_collection_with_policy(DB, "orders", MergePolicy::Field, None)
        .expect("the field target is made");
    assert_eq!(
        (target.join_retention_ms, target.loss_limits),
        (Some(2 * DAY_MS), Some(limits(8, 512))),
        "premise: the target was made with the writer's defaults of the time"
    );
    // the writer's defaults move on: a stage made now must not take them
    w.set_default_join_retention(Duration::from_millis(3 * DAY_MS));
    w.set_default_loss_limits(limits(16, 1024)).expect("the writer's limits are in bounds");
    let stage =
        w.create_stage(DB, STAGE, MergePolicy::Field, a_minute_away()).expect("the stage is made");
    assert_eq!(
        (stage.join_retention_ms, stage.loss_limits),
        (Some(2 * DAY_MS), Some(limits(8, 512))),
        "the writer's stage keeps its target's R and K, not the writer's defaults of today"
    );
    let creation = creation_of(&w, STAGE);
    let body = body_of(&creation);
    assert_eq!(
        (body.join_retention_ms, body.loss_limits),
        (Some(2 * DAY_MS), Some(limits(8, 512))),
        "the creation entry carries the target's R and K"
    );

    // a replica with defaults of its own takes the target, the stage and the binding
    let (r, _dr) = engine();
    r.set_default_join_retention(Duration::from_millis(5 * DAY_MS));
    r.set_default_loss_limits(limits(32, 2048)).expect("the replica's limits are in bounds");
    window(&r, &everything(&w));
    window(&r, std::slice::from_ref(&bind_above(&w, &creation, STAGE)));
    let served = r.resolve(DB, "orders").expect("the name resolves");
    assert_eq!(served.physical, STAGE, "premise: the binding took effect on the replica");
    assert_eq!(
        (served.meta.join_retention_ms, served.meta.loss_limits),
        (Some(2 * DAY_MS), Some(limits(8, 512))),
        "the physical the name answers from after the bind keeps the target's R and K on the replica"
    );
}

#[test]
fn a_stage_is_made_with_its_targets_definitions_and_validator_at_their_original_stamps_on_every_member()
 {
    let (w, _dw) = engine();
    w.create_collection(DB, "orders").expect("the target is made");
    let made = w
        .create_index(DB, "orders", vec![IndexField::ascending("v")], false, None)
        .expect("the target takes an index");
    let orders = w.get_collection(DB, "orders").expect("the target is held");
    w.insert(&orders, doc! { "_id": 1, "v": [1, 2] }).expect("the target takes a row");
    assert!(
        w.get_collection(DB, "orders").expect("held").index("v_1").expect("v_1").multikey,
        "premise: the target's index has seen an array"
    );
    let target = w.set_validator(DB, "orders", Some(validator())).expect("the target's validator");
    let validator_changed = target.validator_changed.expect("premise: a stamped validator");
    std::thread::sleep(Duration::from_millis(3));
    let stage = w
        .create_stage(DB, STAGE, MergePolicy::Document, a_minute_away())
        .expect("the stage is made");
    let creation = creation_of(&w, STAGE);
    assert!(
        made.created.is_some_and(|at| at < creation.stamp) && validator_changed < creation.stamp,
        "premise: the definitions are older than the stage's creation"
    );
    let body = body_of(&creation);
    assert_eq!(
        body.indexes.iter().map(|i| (i.name.as_str(), i.created)).collect::<Vec<_>>(),
        vec![("v_1", made.created)],
        "the creation entry carries the target's index with the stamp it was made with"
    );
    assert_eq!(body.validator, Some(validator()), "and the validator");
    assert_eq!(body.validator_changed, Some(validator_changed), "with the validator's own stamp");

    // the writer, a member that took everything, and one that took the stage's creation alone (it never held the target)
    let (all, _da) = engine();
    window(&all, &everything(&w));
    let (only, _do) = engine();
    window(&only, std::slice::from_ref(&creation));
    assert_eq!(stage.indexes.len(), 1, "premise: the writer's own stage as made");
    for (m, who) in [
        (&w, "the writer"),
        (&all, "a member that took everything"),
        (&only, "a member that took the creation alone"),
    ] {
        let held = m.get_collection(DB, STAGE).expect("the stage is held");
        let index = held
            .index("v_1")
            .unwrap_or_else(|| panic!("{who}: the stage holds the target's index"));
        assert_eq!(index.created, made.created, "{who}: with the stamp it was made with");
        assert_eq!(index.fields, made.fields, "{who}: on the target's fields");
        assert!(!index.multikey, "{who}: the stage has seen no array of its own");
        assert_eq!(
            held.validator,
            Some(validator()),
            "{who}: the stage holds the target's validator"
        );
        assert_eq!(
            held.validator_changed,
            Some(validator_changed),
            "{who}: with the validator's own stamp, not the stage's creation's"
        );
        assert_eq!(
            held.created, creation.stamp.hlc,
            "{who}: the stage's own life is its creation's"
        );
        assert_eq!(
            m.count(&held, WalkScope::Request).expect("the stage reads"),
            0,
            "{who}: it is made empty, so the definitions are there before any staged row"
        );
    }
    assert!(
        only.get_collection(DB, "orders").is_err(),
        "premise: the member that took the creation alone never held the target"
    );

    // a staged row is built under the definition the creation carried
    let on_only = only.get_collection(DB, STAGE).expect("held");
    only.insert(&on_only, doc! { "_id": 7, "v": 7 }).expect("a staged row");
    let held = only.get_collection(DB, STAGE).expect("held");
    let entries = crate::index::scan_range(
        &only,
        WalkScope::Request,
        held.id,
        IndexMeta::derive_id("v_1"),
        &[],
        None,
        crate::index::Unkeyed::Exclude,
    )
    .expect("the index reads")
    .len();
    assert_eq!(entries, 1, "the staged row is in the carried index");
}

#[test]
fn an_index_dropped_before_the_job_is_not_on_the_stage_and_leaves_no_tombstone_there() {
    let (w, _dw) = engine();
    w.create_collection(DB, "orders").expect("the target is made");
    w.create_index(DB, "orders", vec![IndexField::ascending("t")], false, None)
        .expect("the target takes t_1");
    let kept = w
        .create_index(DB, "orders", vec![IndexField::ascending("v")], false, None)
        .expect("the target takes v_1");
    assert!(w.drop_index(DB, "orders", "t_1").expect("the drop runs"), "premise: t_1 is dropped");
    let orders = w.get_collection(DB, "orders").expect("held");
    assert!(
        w.index_dropped_at(orders.id, IndexMeta::derive_id("t_1")).expect("reads").is_some(),
        "premise: the target holds t_1's tombstone"
    );
    w.create_stage(DB, STAGE, MergePolicy::Document, a_minute_away()).expect("the stage is made");
    let creation = creation_of(&w, STAGE);
    assert_eq!(
        index_names(&body_of(&creation).indexes),
        vec!["v_1".to_string()],
        "the creation carries the standing index alone"
    );
    let (only, _do) = engine();
    window(&only, std::slice::from_ref(&creation));
    for (m, who) in [(&w, "the writer"), (&only, "a member that took the creation alone")] {
        let held = m.get_collection(DB, STAGE).expect("the stage is held");
        assert!(
            held.index("t_1").is_none(),
            "{who}: the index dropped before the job is not on the stage"
        );
        assert_eq!(
            held.index("v_1").map(|i| i.created),
            Some(kept.created),
            "{who}: the standing one is, with its stamp"
        );
        assert_eq!(
            m.index_dropped_at(held.id, IndexMeta::derive_id("t_1")).expect("reads"),
            None,
            "{who}: and the target's index tombstone is not carried to the stage"
        );
    }
}

#[test]
fn a_stage_made_with_a_policy_other_than_its_targets_is_refused_and_nothing_is_made() {
    for (target_policy, asked) in
        [(MergePolicy::Document, MergePolicy::Field), (MergePolicy::Field, MergePolicy::Document)]
    {
        let (w, _dw) = engine();
        w.create_collection_with_policy(DB, "orders", target_policy, None)
            .expect("the target is made");
        let before = everything(&w).len();
        let refused = w.create_stage(DB, STAGE, asked, a_minute_away());
        assert!(
            matches!(
                refused,
                Err(crate::StorageError::Core(kimmy_core::Error::Unsupported(ref why)))
                    if why.contains("a stage takes its target's policy")
            ),
            "a {asked:?} stage of a {target_policy:?} target is refused: {refused:?}"
        );
        assert!(w.get_collection(DB, STAGE).is_err(), "no stage is made ({asked:?})");
        assert_eq!(everything(&w).len(), before, "and no entry is minted ({asked:?})");
        assert!(
            !w.stage_made_this_run(DB, STAGE),
            "and the refused name is not noted as this run's stage ({asked:?})"
        );
        let made = w
            .create_stage(DB, STAGE, target_policy, a_minute_away())
            .expect("the same name with the target's policy is made");
        assert_eq!(made.merge_policy, target_policy, "with the target's policy ({asked:?})");
    }
}

#[test]
fn with_no_target_a_stage_has_no_definitions_and_the_writers_defaults() {
    let (w, _dw) = engine();
    w.set_default_join_retention(Duration::from_millis(4 * DAY_MS));
    w.set_default_loss_limits(limits(12, 768)).expect("the writer's limits are in bounds");
    let field = w
        .create_stage(DB, STAGE, MergePolicy::Field, a_minute_away())
        .expect("a field stage with no target is made");
    assert_eq!(
        (field.join_retention_ms, field.loss_limits),
        (Some(4 * DAY_MS), Some(limits(12, 768))),
        "with no target a field stage takes the writer's R and K"
    );
    assert!(field.indexes.is_empty(), "and no definitions");
    assert_eq!(
        (field.validator.as_ref(), field.validator_changed),
        (None, None),
        "and no validator"
    );
    let raw: bson::Document = bson::deserialize_from_slice(
        creation_of(&w, STAGE).body.as_deref().expect("a creation has a body"),
    )
    .expect("the creation body decodes");
    assert!(
        !raw.contains_key("indexes") && !raw.contains_key("validator_changed"),
        "a creation with nothing to carry has neither field in its bytes: {raw:?}"
    );
    let (other, _do) = engine();
    let plain = other
        .create_stage(DB, STAGE, MergePolicy::Document, a_minute_away())
        .expect("a document stage with no target is made");
    assert_eq!(
        (plain.join_retention_ms, plain.loss_limits),
        (None, None),
        "a document stage has neither R nor K"
    );
    assert!(plain.indexes.is_empty() && plain.validator.is_none(), "nor any definition");
    // an ordinary creation's bytes are what they always were, its validator stamped by the creation itself
    let ordinary = other
        .create_collection_with_validator(DB, "plain", validator())
        .expect("an ordinary collection with a validator is made");
    let entry = creation_of(&other, "plain");
    let raw: bson::Document =
        bson::deserialize_from_slice(entry.body.as_deref().expect("a creation has a body"))
            .expect("the creation body decodes");
    assert!(
        !raw.contains_key("indexes") && !raw.contains_key("validator_changed"),
        "an ordinary creation carries neither field: {raw:?}"
    );
    let (replica, _dr) = engine();
    window(&replica, std::slice::from_ref(&entry));
    assert_eq!(
        replica.get_collection(DB, "plain").expect("held").validator_changed,
        ordinary.validator_changed,
        "and its validator is stamped by the creation on every member"
    );
}

// -- The routes a stage reaches a member by agree -----------------------------------------------------------------------------------------

fn other_validator() -> ValidatorSpec {
    ValidatorSpec {
        schema: doc! { "bsonType": "object", "title": "changed during the job" },
        action: Default::default(),
        level: Default::default(),
    }
}

/// Every page of `sender`'s whole snapshot, applied by `m`.
fn take_the_whole_snapshot(m: &Engine, sender: &Engine) {
    let mut progress = crate::SnapshotProgress::whole_database();
    loop {
        let page =
            sender.snapshot_page(progress.after().cloned(), None).expect("the sender's page");
        m.apply_snapshot_page(sender.node_id(), &mut progress, &page).expect("the page applies");
        if progress.is_complete() {
            break;
        }
    }
}

fn the_stages_definitions(m: &Engine) -> (Vec<(String, Option<Stamp>)>, Option<Stamp>) {
    let held = m.get_collection(DB, STAGE).expect("the stage is held");
    let mut indexes: Vec<(String, Option<Stamp>)> =
        held.indexes.iter().map(|i| (i.name.clone(), i.created)).collect();
    indexes.sort();
    (indexes, held.validator_changed)
}

fn entries_except(by: &Engine, physical: &str) -> Vec<OplogEntry> {
    let id = CollectionId::derive(DB, physical);
    everything(by).into_iter().filter(|e| e.collection != id).collect()
}

#[test]
fn a_stages_creation_met_again_over_the_stage_leaves_its_validators_stamp_and_a_page_made_stage_is_the_entry_made_one()
 {
    let (w, _dw) = engine();
    w.create_collection(DB, "orders").expect("the target is made");
    let made = w
        .create_index(DB, "orders", vec![IndexField::ascending("v")], false, None)
        .expect("the target takes an index");
    let v_t = w
        .set_validator(DB, "orders", Some(validator()))
        .expect("the target's validator")
        .validator_changed
        .expect("premise: a stamped validator");
    std::thread::sleep(Duration::from_millis(3));
    w.create_stage(DB, STAGE, MergePolicy::Document, a_minute_away()).expect("the stage is made");
    let creation = creation_of(&w, STAGE);
    assert!(v_t < creation.stamp, "premise: the validator is older than the stage's creation");
    let want = (vec![("v_1".to_string(), made.created)], Some(v_t));

    // the creation met twice
    let (twice, _dt) = engine();
    twice.apply_batch(std::slice::from_ref(&creation)).expect("the creation applies");
    twice.apply_batch(std::slice::from_ref(&creation)).expect("the creation applies again");
    assert_eq!(the_stages_definitions(&twice), want, "the creation met again moves nothing");

    // the stage made by a page, then the creation's own entry
    let (sender, _ds) = engine();
    window(&sender, &everything(&w));
    assert_eq!(the_stages_definitions(&sender), want, "premise: the entry-made stage");
    let (paged, _dp) = engine();
    take_the_whole_snapshot(&paged, &sender);
    assert_eq!(
        the_stages_definitions(&paged),
        want,
        "a page-made stage holds what the entry-made one holds, at the same stamps"
    );
    window(&paged, std::slice::from_ref(&creation));
    assert_eq!(
        the_stages_definitions(&paged),
        want,
        "the creation's entry met over the page-made stage leaves the validator's stamp at the target's"
    );
}

#[test]
fn a_validator_change_made_during_the_job_reaches_the_stage_at_the_bind_on_a_member_that_met_the_creation_again()
 {
    // the target's validator at V_t; another member changes it at V2 during the job, unknown to the writer, which makes the stage at
    // C above V2. At the bind the join carries V2 onto the stage on every member: one that met the creation twice must not hold the
    // validator at C, above V2, and refuse it
    let (w, _dw) = engine();
    w.create_collection(DB, "orders").expect("the target is made");
    w.set_validator(DB, "orders", Some(validator())).expect("the target's validator");
    let (x, _dx) = engine();
    window(&x, &everything(&w));
    std::thread::sleep(Duration::from_millis(3));
    let v2 = x
        .set_validator(DB, "orders", Some(other_validator()))
        .expect("another member changes the validator")
        .validator_changed
        .expect("a stamped validator");
    std::thread::sleep(Duration::from_millis(3));
    w.create_stage(DB, STAGE, MergePolicy::Document, a_minute_away()).expect("the stage is made");
    let creation = creation_of(&w, STAGE);
    assert!(v2 < creation.stamp, "premise: the change is below the stage's creation");
    let change: Vec<OplogEntry> = everything(&x)
        .into_iter()
        .filter(|e| e.kind == OpKind::ConfigureValidator && e.stamp == v2)
        .collect();
    assert_eq!(change.len(), 1, "premise: the change's one entry");
    let bind = bind_above(&w, &creation, STAGE);
    let mut ends = Vec::new();
    for again in [false, true] {
        let (m, _dm) = engine();
        window(&m, &everything(&w));
        if again {
            m.apply_batch(std::slice::from_ref(&creation)).expect("the creation applies again");
        }
        window(&m, &change);
        window(&m, std::slice::from_ref(&bind));
        assert_eq!(m.resolve(DB, "orders").expect("resolves").physical, STAGE, "premise: the bind");
        let held = m.get_collection(DB, STAGE).expect("the stage is held");
        assert_eq!(
            (held.validator, held.validator_changed),
            (Some(other_validator()), Some(v2)),
            "the change made during the job stands on the stage after the bind (creation met again: {again})"
        );
        ends.push(m.register_state_hash_ignoring_sweep_for_test(DB).expect("the state hashes"));
    }
    assert_eq!(ends[0], ends[1], "and the two members hold the same state");
}

#[test]
fn an_index_dropped_during_the_job_outranks_the_copy_the_stage_was_made_with_after_the_bind() {
    let (w, _dw) = engine();
    w.create_collection(DB, "orders").expect("the target is made");
    let made = w
        .create_index(DB, "orders", vec![IndexField::ascending("v")], false, None)
        .expect("the target takes v_1 at S1");
    let (x, _dx) = engine();
    window(&x, &everything(&w));
    std::thread::sleep(Duration::from_millis(3));
    assert!(x.drop_index(DB, "orders", "v_1").expect("the drop runs"), "premise: dropped at D");
    let dropped: Vec<OplogEntry> =
        everything(&x).into_iter().filter(|e| e.kind == OpKind::DropIndex).collect();
    assert_eq!(dropped.len(), 1, "premise: the drop's one entry");
    std::thread::sleep(Duration::from_millis(3));
    w.create_stage(DB, STAGE, MergePolicy::Document, a_minute_away()).expect("the stage is made");
    let creation = creation_of(&w, STAGE);
    assert!(
        made.created.is_some_and(|s1| s1 < dropped[0].stamp) && dropped[0].stamp < creation.stamp,
        "premise: S1 < D < C"
    );
    assert_eq!(
        index_names(&body_of(&creation).indexes),
        vec!["v_1".to_string()],
        "premise: the writer, which never met the drop, copied v_1"
    );
    let (m, _dm) = engine();
    window(&m, &everything(&w));
    window(&m, &dropped);
    assert!(
        m.get_collection(DB, STAGE).expect("held").index("v_1").is_some(),
        "premise: the stage holds its copy until the bind"
    );
    window(&m, std::slice::from_ref(&bind_above(&w, &creation, STAGE)));
    assert_eq!(m.resolve(DB, "orders").expect("resolves").physical, STAGE, "premise: the bind");
    let held = m.get_collection(DB, STAGE).expect("the stage is held");
    assert!(held.index("v_1").is_none(), "the drop made during the job outranks the copy at S1");
    assert_eq!(
        m.index_dropped_at(held.id, IndexMeta::derive_id("v_1")).expect("reads"),
        Some(dropped[0].stamp),
        "and its tombstone is under the stage's id"
    );
}

#[test]
fn a_copy_at_or_below_a_database_drop_is_not_on_the_stage_whichever_a_member_met_first() {
    // the writer holds v_1 at S1; another member drops the database at D, unknown to the writer, which makes the stage at C above D
    let (w, _dw) = engine();
    w.create_collection(DB, "orders").expect("the target is made");
    let made = w
        .create_index(DB, "orders", vec![IndexField::ascending("v")], false, None)
        .expect("the target takes v_1 at S1");
    w.set_validator(DB, "orders", Some(validator())).expect("the target's validator, below D too");
    let before_the_stage = everything(&w);
    let (o, _do) = engine();
    window(&o, &before_the_stage);
    std::thread::sleep(Duration::from_millis(3));
    assert!(o.drop_database(DB).expect("the drop runs"), "premise: the database is dropped at D");
    let drop: Vec<OplogEntry> = everything(&o)
        .into_iter()
        .filter(|e| e.collection == kimmy_core::database_drop_id(DB))
        .collect();
    assert_eq!(drop.len(), 1, "premise: the database drop's one entry");
    std::thread::sleep(Duration::from_millis(3));
    w.create_stage(DB, STAGE, MergePolicy::Document, a_minute_away()).expect("the stage is made");
    let creation = creation_of(&w, STAGE);
    assert!(
        made.created.is_some_and(|s1| s1 < drop[0].stamp) && drop[0].stamp < creation.stamp,
        "premise: S1 < D < C"
    );

    let (stage_first, _d1) = engine();
    window(&stage_first, &everything(&w));
    window(&stage_first, &drop);
    stage_first.finish_purges_now().expect("the sweep finishes");
    let (drop_first, _d2) = engine();
    window(&drop_first, &before_the_stage);
    window(&drop_first, &drop);
    window(&drop_first, std::slice::from_ref(&creation));
    drop_first.finish_purges_now().expect("the sweep finishes");
    for (m, who) in
        [(&stage_first, "the stage, then the drop"), (&drop_first, "the drop, then the stage")]
    {
        let held = m.get_collection(DB, STAGE).expect("the stage above the drop stands");
        assert!(held.index("v_1").is_none(), "{who}: the copy at S1, below D, is not on the stage");
        assert_eq!(held.validator, None, "{who}: nor the validator below D");
    }
    assert_eq!(
        stage_first.register_state_hash_ignoring_sweep_for_test(DB).expect("hashes"),
        drop_first.register_state_hash_ignoring_sweep_for_test(DB).expect("hashes"),
        "both members hold the same state"
    );
    // the creation met again over the stage judges the validator it carries at the validator's own stamp, below D
    for (m, who) in
        [(&stage_first, "the stage, then the drop"), (&drop_first, "the drop, then the stage")]
    {
        m.apply_batch(std::slice::from_ref(&creation)).expect("the creation applies again");
        let held = m.get_collection(DB, STAGE).expect("the stage stands");
        assert_eq!(
            held.validator, None,
            "{who}: met again, the validator below D stays off the stage"
        );
    }
    assert_eq!(
        stage_first.register_state_hash_ignoring_sweep_for_test(DB).expect("hashes"),
        drop_first.register_state_hash_ignoring_sweep_for_test(DB).expect("hashes"),
        "and both still hold the same state"
    );
}

#[test]
fn a_copy_stamped_at_the_database_drop_is_the_drops_and_one_above_it_is_the_stages_whichever_a_member_met_first()
 {
    // a tie on the hlc is the drop's, on the stage's creation as on the sweep of a drop met after it
    let (w, _dw) = engine();
    w.create_collection(DB, "orders").expect("the target is made");
    let before_the_stage = everything(&w);
    let (o, _do) = engine();
    window(&o, &before_the_stage);
    std::thread::sleep(Duration::from_millis(3));
    assert!(o.drop_database(DB).expect("the drop runs"), "premise: the database is dropped at D");
    let drop: Vec<OplogEntry> = everything(&o)
        .into_iter()
        .filter(|e| e.collection == kimmy_core::database_drop_id(DB))
        .collect();
    assert_eq!(drop.len(), 1, "premise: the database drop's one entry");
    std::thread::sleep(Duration::from_millis(3));
    w.create_stage(DB, STAGE, MergePolicy::Document, a_minute_away()).expect("the stage is made");
    let made = creation_of(&w, STAGE);
    assert!(drop[0].stamp < made.stamp, "premise: D < C");
    let at_the_drop = Stamp { hlc: drop[0].stamp.hlc, ..made.stamp };
    let creation = crate::engine::stage_creation_carrying(
        &made,
        vec![
            crate::engine::carried_index("tie_1", "tie", at_the_drop),
            crate::engine::carried_index("above_1", "above", made.stamp),
        ],
    );

    let (stage_first, _d1) = engine();
    window(&stage_first, &before_the_stage);
    window(&stage_first, std::slice::from_ref(&creation));
    window(&stage_first, &drop);
    stage_first.finish_purges_now().expect("the sweep finishes");
    let (drop_first, _d2) = engine();
    window(&drop_first, &before_the_stage);
    window(&drop_first, &drop);
    window(&drop_first, std::slice::from_ref(&creation));
    drop_first.finish_purges_now().expect("the sweep finishes");
    for (m, who) in
        [(&stage_first, "the stage, then the drop"), (&drop_first, "the drop, then the stage")]
    {
        let held = m.get_collection(DB, STAGE).expect("the stage above the drop stands");
        assert!(held.index("tie_1").is_none(), "{who}: the copy stamped at D is the drop's");
        assert!(held.index("above_1").is_some(), "{who}: the copy above D is the stage's");
    }
    assert_eq!(
        stage_first.register_state_hash_ignoring_sweep_for_test(DB).expect("hashes"),
        drop_first.register_state_hash_ignoring_sweep_for_test(DB).expect("hashes"),
        "both members hold the same state"
    );
}

#[test]
fn under_a_logical_drop_in_effect_a_hidden_stage_keeps_its_copy_by_every_route_and_the_bind_floors_it_everywhere()
 {
    // the name has a stage (A) below the drop, so a drop of `orders` at L is a logical drop; the writer, which never met it, makes the
    // stage at C above L with the target's v_1 at S1 below L. A logical drop is not the stage's floor: by the entry met before or after
    // the drop and by a page the hidden stage holds the same copy, and the flip floors it at the drop on every member
    const EARLIER: &str = "orders.__stg.c0";
    let (w, _dw) = engine();
    w.create_collection(DB, "orders").expect("the target is made");
    let made = w
        .create_index(DB, "orders", vec![IndexField::ascending("v")], false, None)
        .expect("the target takes v_1 at S1");
    w.set_validator(DB, "orders", Some(validator())).expect("the target's validator, below L too");
    w.create_stage(DB, EARLIER, MergePolicy::Document, a_minute_away())
        .expect("an earlier stage of the name");
    let before_the_stage = everything(&w);
    let (o, _do) = engine();
    window(&o, &before_the_stage);
    std::thread::sleep(Duration::from_millis(3));
    assert!(o.drop_collection(DB, "orders").expect("the drop runs"), "premise: dropped at L");
    let drop: Vec<OplogEntry> = everything(&o)
        .into_iter()
        .filter(|e| {
            e.kind == OpKind::DropCollection && e.collection == CollectionId::derive(DB, "orders")
        })
        .collect();
    assert_eq!(drop.len(), 1, "premise: the drop's one entry");
    std::thread::sleep(Duration::from_millis(3));
    w.create_stage(DB, STAGE, MergePolicy::Document, a_minute_away()).expect("the stage is made");
    let creation = creation_of(&w, STAGE);
    assert!(
        made.created.is_some_and(|s1| s1 < drop[0].stamp) && drop[0].stamp < creation.stamp,
        "premise: S1 < L < C"
    );

    let (drop_first, _d1) = engine();
    window(&drop_first, &before_the_stage);
    window(&drop_first, &drop);
    let logical = {
        let txn = drop_first.db().begin_read().expect("reads");
        crate::register::newest_logical_drop_read(&txn, DB, "orders").expect("reads").0
    };
    assert_eq!(logical, Some(drop[0].stamp), "premise: the drop is a logical drop in effect");
    window(&drop_first, std::slice::from_ref(&creation));
    let (stage_first, _d2) = engine();
    window(&stage_first, &entries_except(&w, STAGE));
    window(&stage_first, std::slice::from_ref(&creation));
    window(&stage_first, &drop);
    let (paged, _d3) = engine();
    take_the_whole_snapshot(&paged, &stage_first);
    // a member that holds the drop before a page brings it the stage, from a member that met the drop and from the writer, which never did
    let (drop_then_page, _d4) = engine();
    window(&drop_then_page, &before_the_stage);
    window(&drop_then_page, &drop);
    take_the_whole_snapshot(&drop_then_page, &stage_first);
    let (drop_then_writers_page, _d5) = engine();
    window(&drop_then_writers_page, &before_the_stage);
    window(&drop_then_writers_page, &drop);
    take_the_whole_snapshot(&drop_then_writers_page, &w);
    let members = [
        (&drop_then_page, "the drop, then a page"),
        (&drop_then_writers_page, "the drop, then the writer's page"),
        (&drop_first, "the drop, then the stage"),
        (&stage_first, "the stage, then the drop"),
        (&paged, "a page"),
    ];
    let mut hashes = Vec::new();
    for (m, who) in members {
        assert_eq!(
            m.get_collection(DB, STAGE).expect("held").index("v_1").map(|i| i.created),
            Some(made.created),
            "{who}: the hidden stage holds its copy"
        );
        assert_eq!(
            m.get_collection(DB, STAGE).expect("held").validator,
            Some(validator()),
            "{who}: and the validator it was made with"
        );
        hashes.push(m.register_state_hash_ignoring_sweep_for_test(DB).expect("hashes"));
    }
    assert!(
        hashes.windows(2).all(|pair| pair[0] == pair[1]),
        "every route holds the same state before the bind"
    );
    let bind = bind_above(&w, &creation, STAGE);
    let mut ends = Vec::new();
    let mut validators = Vec::new();
    for (m, who) in members {
        window(m, std::slice::from_ref(&bind));
        assert_eq!(
            m.resolve(DB, "orders").expect("resolves").physical,
            STAGE,
            "premise: the bind ({who})"
        );
        assert!(
            m.get_collection(DB, STAGE).expect("held").index("v_1").is_none(),
            "{who}: the flip floors the copy at the logical drop"
        );
        validators.push(m.get_collection(DB, STAGE).expect("held").validator);
        ends.push(m.register_state_hash_ignoring_sweep_for_test(DB).expect("hashes"));
    }
    assert!(
        ends.windows(2).all(|pair| pair[0] == pair[1]),
        "and every member holds the same state after the bind"
    );
    assert!(
        validators.windows(2).all(|pair| pair[0] == pair[1]),
        "and the same validator on the stage it serves"
    );
    // a bound stage is judged by the drop on a page as on every route: a member that never met the drop serves the copy, and its page
    // brings none of it to a member that holds the drop
    let (no_drop, _d6) = engine();
    window(&no_drop, &entries_except(&w, STAGE));
    window(&no_drop, std::slice::from_ref(&creation));
    window(&no_drop, std::slice::from_ref(&bind));
    assert!(
        no_drop.get_collection(DB, STAGE).expect("held").index("v_1").is_some(),
        "premise: the member that never met the drop serves the copy"
    );
    let (late, _d7) = engine();
    window(&late, &before_the_stage);
    window(&late, &drop);
    take_the_whole_snapshot(&late, &no_drop);
    assert_eq!(
        late.resolve(DB, "orders").expect("resolves").physical,
        STAGE,
        "premise: the page bound the stage"
    );
    assert!(
        late.get_collection(DB, STAGE).expect("held").index("v_1").is_none(),
        "the page of a served stage brings no copy at or below the drop"
    );
    assert_eq!(
        late.register_state_hash_ignoring_sweep_for_test(DB).expect("hashes"),
        ends[0],
        "and the member holds what every other one does"
    );
    // and a member that serves the stage already, the drop met, takes nothing of the copy from that page
    let (bound_then_page, _d8) = engine();
    window(&bound_then_page, &before_the_stage);
    window(&bound_then_page, &drop);
    window(&bound_then_page, std::slice::from_ref(&creation));
    window(&bound_then_page, std::slice::from_ref(&bind));
    take_the_whole_snapshot(&bound_then_page, &no_drop);
    assert!(
        bound_then_page.get_collection(DB, STAGE).expect("held").index("v_1").is_none(),
        "a page of the copy reaching a stage a binding in effect names is judged by the drop"
    );
    assert_eq!(
        bound_then_page.register_state_hash_ignoring_sweep_for_test(DB).expect("hashes"),
        ends[0],
        "and that member holds what every other one does"
    );
}

#[test]
fn a_definition_repair_aimed_at_a_hidden_stage_carries_no_definition_and_a_page_that_does_is_refused_with_nothing_written()
 {
    // as above: an earlier stage of the name, a logical drop of `orders` at L that the writer never met, and the stage at C above L
    // with the target's v_1 at S1 below L. A repair never judges a hidden stage's definitions, by either rule: the sender answers a
    // request scoped to the stage with its register answer alone, and the requester refuses a scoped page that defines one before
    // anything of it is applied. So a member whose stage lacks the copy (made here by a creation carrying none) is left as it was
    const EARLIER: &str = "orders.__stg.c0";
    let (w, _dw) = engine();
    w.create_collection(DB, "orders").expect("the target is made");
    let made = w
        .create_index(DB, "orders", vec![IndexField::ascending("v")], false, None)
        .expect("the target takes v_1 at S1");
    w.set_validator(DB, "orders", Some(validator())).expect("the target's validator, below L too");
    w.create_stage(DB, EARLIER, MergePolicy::Document, a_minute_away())
        .expect("an earlier stage of the name");
    let before_the_stage = everything(&w);
    let (o, _do) = engine();
    window(&o, &before_the_stage);
    std::thread::sleep(Duration::from_millis(3));
    assert!(o.drop_collection(DB, "orders").expect("the drop runs"), "premise: dropped at L");
    let drop: Vec<OplogEntry> = everything(&o)
        .into_iter()
        .filter(|e| {
            e.kind == OpKind::DropCollection && e.collection == CollectionId::derive(DB, "orders")
        })
        .collect();
    assert_eq!(drop.len(), 1, "premise: the drop's one entry");
    std::thread::sleep(Duration::from_millis(3));
    w.create_stage(DB, STAGE, MergePolicy::Document, a_minute_away()).expect("the stage is made");
    let creation = creation_of(&w, STAGE);

    let (keeps, _dk) = engine();
    window(&keeps, &before_the_stage);
    window(&keeps, &drop);
    window(&keeps, std::slice::from_ref(&creation));
    assert_eq!(
        keeps.get_collection(DB, STAGE).expect("held").index("v_1").map(|i| i.created),
        Some(made.created),
        "premise: the drop, then the stage, keeps the copy"
    );
    let (missing, _dm) = engine();
    window(&missing, &before_the_stage);
    window(&missing, &drop);
    window(&missing, &[crate::engine::stage_creation_carrying(&creation, Vec::new())]);
    let held = missing.get_collection(DB, STAGE).expect("held");
    assert!(held.index("v_1").is_none(), "premise: this member's stage lacks the copy");
    assert_eq!(held.validator, Some(validator()), "premise: and holds the validator");

    let before = missing.register_state_hash_ignoring_sweep_for_test(DB).expect("hashes");
    let scope = CollectionId::derive(DB, STAGE);

    let mut progress = crate::SnapshotProgress::of_collection_definitions(scope, 1_000_000);
    assert_eq!(progress.policy(), crate::SnapshotPolicy::Definitions, "premise: a repair");
    let scoped = keeps.snapshot_page(None, progress.scope()).expect("the scoped page");
    assert!(scoped.collections.is_empty(), "the sender's page for the stage carries no collection");
    assert!(scoped.register_answer.is_some(), "only its register answer");
    let done = missing
        .apply_snapshot_page(keeps.node_id(), &mut progress, &scoped)
        .expect("the register answer applies");
    assert_eq!(done.definitions.built, 0, "nothing is built: {:?}", done.definitions);

    // a scoped page that does define the stage, as the sender's whole page carries it, is refused
    let mut page = keeps.snapshot_page(None, None).expect("the sender's first page");
    page.collections.retain(|state| state.name == STAGE);
    assert_eq!(page.collections.len(), 1, "premise: the page carries the stage");
    page.register = None;
    page.carried.clear();
    page.documents.clear();
    page.tombstone_horizon = Some(Hlc::ZERO);
    let mut progress = crate::SnapshotProgress::of_collection_definitions(scope, 1_000_000);
    let refused = missing.apply_snapshot_page(keeps.node_id(), &mut progress, &page);
    assert!(
        matches!(&refused, Err(crate::StorageError::Corrupt(why)) if why.contains("defines a hidden collection")),
        "a scoped page defining a stage is refused: {refused:?}"
    );
    let held = missing.get_collection(DB, STAGE).expect("held");
    assert!(held.index("v_1").is_none(), "the stage is as it was");
    assert_eq!(held.validator, Some(validator()), "its validator with it");
    assert_eq!(
        missing.register_state_hash_ignoring_sweep_for_test(DB).expect("hashes"),
        before,
        "and nothing of either page is written"
    );
}
