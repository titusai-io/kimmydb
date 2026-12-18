//! A replacing `$out` between members, through the real bind: what a member that made a change the writer had not received does to the
//! result, and that every member ends on the same physical with the same definitions and documents, whatever order the entries are
//! delivered in.
//!
//! The partition hook is [`Pair::sever`]: while it holds, nothing a member makes reaches the other, so a change made on the second member
//! is kept from the writer until after the bind. The deliveries are the engine's own replicated apply, as a pull makes them.

use bson::doc;
use kimmy_core::{
    Hlc, IndexField, MergePolicy, OpKind, ValidationAction, ValidationLevel, ValidatorSpec,
    VectorConfig,
};

use crate::PendingBind;
use crate::engine::{Engine, physical_now_ms};
use crate::error::{OutTargetChange, StorageError};
use crate::gone_arm_guard_tests::{engine, everything, window};
use crate::walk::WalkScope;

fn future() -> Hlc {
    Hlc::new(physical_now_ms() + 600_000, 0)
}

/// Long enough that stamps made on the two members are ordered the way the test says, whatever their clocks' resolution.
fn tick() {
    std::thread::sleep(std::time::Duration::from_millis(5));
}

/// Two members, `a` the writer of the `$out` and `b` the other, and the link between them.
struct Pair {
    a: Engine,
    b: Engine,
    _dirs: (tempfile::TempDir, tempfile::TempDir),
    severed: bool,
    withheld: usize,
}

impl Pair {
    /// Both members hold `orders` with one document, and `k_index` says whether it has the index `by_k`.
    fn new(k_index: bool) -> Self {
        let (a, da) = engine();
        let (b, db) = engine();
        let target = a.create_collection("app", "orders").unwrap();
        if k_index {
            a.create_index(
                "app",
                "orders",
                vec![IndexField::ascending("k")],
                false,
                Some("by_k".into()),
            )
            .unwrap();
        }
        a.insert(&target, doc! { "_id": 1, "k": 1 }).unwrap();
        let pair = Self { a, b, _dirs: (da, db), severed: false, withheld: 0 };
        pair.exchange();
        pair
    }

    /// The partition hook: from here on nothing either member makes reaches the other, until [`Self::heal`].
    fn sever(&mut self) {
        self.severed = true;
    }

    /// Lift the partition and let everything through, in both directions and twice over, as repeated pulls would.
    fn heal(&mut self) {
        self.severed = false;
        self.exchange();
        self.exchange();
    }

    fn exchange(&self) {
        window(&self.b, &everything(&self.a));
        window(&self.a, &everything(&self.b));
    }

    /// A delivery in one direction while the link is up, and none while it is severed (counted, so a test can say it was kept back).
    fn deliver_to(&mut self, to_a: bool) {
        if self.severed {
            self.withheld += 1;
            return;
        }
        if to_a {
            window(&self.a, &everything(&self.b));
        } else {
            window(&self.b, &everything(&self.a));
        }
    }

    /// A staged `$out` on `a`, its output a second document with the key 2, made while the link is up or severed as it stands.
    fn stage_on_a(&self) -> PendingBind {
        let pending =
            self.a.begin_out_stage("app", "orders", MergePolicy::Document, future(), true).unwrap();
        self.a.insert(pending.stage_meta(), doc! { "_id": 2, "k": 2 }).unwrap();
        pending
    }

    fn physical(e: &Engine) -> String {
        e.resolve("app", "orders").unwrap().physical
    }

    fn index_names(e: &Engine) -> Vec<String> {
        let mut names: Vec<String> = e
            .resolve("app", "orders")
            .unwrap()
            .meta
            .indexes
            .iter()
            .map(|index| index.name.clone())
            .collect();
        names.sort();
        names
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

    /// Both members serve one physical, with the same indexes and the same documents.
    fn assert_converged(&self) {
        assert_eq!(Self::physical(&self.a), Self::physical(&self.b), "one physical on both");
        assert_eq!(Self::index_names(&self.a), Self::index_names(&self.b), "one index set on both");
        assert_eq!(
            Self::documents(&self.a),
            Self::documents(&self.b),
            "the same documents on both"
        );
    }
}

fn count_of(e: &Engine, kind: OpKind) -> usize {
    e.read_oplog_from(Hlc::ZERO, 10_000, WalkScope::Background)
        .unwrap()
        .into_iter()
        .filter(|entry| entry.kind == kind)
        .count()
}

// -- An index made, dropped or violated on another member during the job, kept from the writer until after the bind ------------------------

/// The documents' `_id`s, as [`Pair::documents`] reads them.
fn ids(ids: &[i32]) -> Vec<String> {
    let mut out: Vec<String> =
        ids.iter().map(|id| format!("{:?}", Some(&bson::Bson::Int32(*id)))).collect();
    out.sort();
    out
}

/// An index made on the other member while the job runs, and kept from the writer: the writer binds (it has not seen the change), and
/// after the exchange the new physical holds the index on both members.
#[test]
fn an_index_made_on_another_member_during_the_job_is_on_the_new_physical_of_every_member() {
    let mut pair = Pair::new(false);
    pair.sever();
    let pending = pair.stage_on_a();
    pair.b
        .create_index("app", "orders", vec![IndexField::ascending("k")], false, Some("by_k".into()))
        .unwrap();
    tick();
    pair.deliver_to(true);
    assert!(pair.withheld > 0, "premise: the change was kept from the writer");
    pair.a.bind_out_stage(pending).expect("the writer has not seen the change: it binds");
    pair.heal();
    pair.assert_converged();
    assert_eq!(
        Pair::index_names(&pair.a),
        vec!["by_k".to_string()],
        "the index made during the job"
    );
    assert_eq!(Pair::documents(&pair.a), ids(&[2]), "the output replaced the old collection");
}

/// An index of the target that the stage was built with is dropped on the other member while the job runs and kept from the writer:
/// after the exchange it is gone from the new physical on both members, and its tombstone stands there.
#[test]
fn an_index_dropped_on_another_member_during_the_job_is_gone_from_the_new_physical_with_its_tombstone_on_every_member()
 {
    let mut pair = Pair::new(true);
    pair.sever();
    let pending = pair.stage_on_a();
    let stage = pending.physical().to_string();
    assert_eq!(
        pair.a.get_collection("app", &stage).unwrap().indexes.len(),
        1,
        "premise: the stage was built with the target's index"
    );
    assert!(pair.b.drop_index("app", "orders", "by_k").unwrap());
    tick();
    pair.deliver_to(true);
    assert!(pair.withheld > 0, "premise: the drop was kept from the writer");
    pair.a.bind_out_stage(pending).expect("the writer has not seen the drop: it binds");
    pair.heal();
    pair.assert_converged();
    assert!(Pair::index_names(&pair.a).is_empty(), "the dropped index is gone");
    for member in [&pair.a, &pair.b] {
        let physical = member.resolve("app", "orders").unwrap();
        assert_eq!(physical.physical, stage);
        let id = member.get_collection("app", &stage).unwrap().id;
        assert!(
            member
                .index_dropped_at(id, kimmy_core::IndexMeta::derive_id("by_k"))
                .unwrap()
                .is_some(),
            "the drop's tombstone stands on the new physical"
        );
    }
}

/// The writer's own flip and a replica's end alike: the replica takes the binding after the definition change it made, the writer takes
/// the change after its binding, and both end with one set of definitions, whichever of the two the exchange delivers first.
#[test]
fn the_writers_own_flip_and_a_replicas_end_with_the_same_definitions_in_either_delivery_order() {
    for writer_first in [true, false] {
        let mut pair = Pair::new(true);
        pair.sever();
        let pending = pair.stage_on_a();
        let spec = ValidatorSpec {
            schema: doc! { "required": ["k"] },
            level: ValidationLevel::Strict,
            action: ValidationAction::Error,
        };
        pair.b.set_validator("app", "orders", Some(spec.clone())).unwrap();
        assert!(pair.b.drop_index("app", "orders", "by_k").unwrap());
        tick();
        pair.a.bind_out_stage(pending).unwrap();
        pair.severed = false;
        if writer_first {
            window(&pair.b, &everything(&pair.a));
            window(&pair.a, &everything(&pair.b));
        } else {
            window(&pair.a, &everything(&pair.b));
            window(&pair.b, &everything(&pair.a));
        }
        pair.heal();
        pair.assert_converged();
        for member in [&pair.a, &pair.b] {
            let meta = member.resolve("app", "orders").unwrap().meta;
            assert_eq!(meta.validator, Some(spec.clone()), "writer_first {writer_first}");
        }
    }
}

/// A unique index made on the other member while the job runs, that the output violates: the flip is not refused, the index stands on
/// every member, and each member reports the violation once.
#[test]
fn a_unique_index_made_on_another_member_during_the_job_that_the_output_violates_stands_and_is_reported_once()
 {
    let mut pair = Pair::new(false);
    pair.sever();
    let pending =
        pair.a.begin_out_stage("app", "orders", MergePolicy::Document, future(), true).unwrap();
    pair.a.insert(pending.stage_meta(), doc! { "_id": 2, "k": 7 }).unwrap();
    pair.a.insert(pending.stage_meta(), doc! { "_id": 3, "k": 7 }).unwrap();
    pair.b
        .create_index(
            "app",
            "orders",
            vec![IndexField::ascending("k")],
            true,
            Some("k_unique".into()),
        )
        .unwrap();
    tick();
    pair.a.bind_out_stage(pending).expect("the writer has not seen the index: it binds");
    pair.heal();
    pair.assert_converged();
    for (who, member) in [("writer", &pair.a), ("replica", &pair.b)] {
        let meta = member.resolve("app", "orders").unwrap().meta;
        assert!(
            meta.indexes.iter().any(|index| index.name == "k_unique" && index.unique),
            "{who}: the unique index stands although the output violates it"
        );
        let live = member.live_unique_violations(&meta, None, WalkScope::Request).unwrap();
        assert_eq!(live.len(), 1, "{who}: the one shared key is reported once: {live:?}");
    }
}

// -- A change the writer saw is a refusal, one it had not seen is not, whichever side of the bind the exchange puts it ------------------

/// The same index made on the other member, delivered to the writer before it binds: that is a change the writer saw, and the bind
/// refuses (the control of the three rows above, which keep the change from the writer).
#[test]
fn an_index_made_on_another_member_and_delivered_to_the_writer_before_the_bind_refuses_the_bind() {
    let mut pair = Pair::new(false);
    let pending = pair.stage_on_a();
    pair.b
        .create_index("app", "orders", vec![IndexField::ascending("k")], false, Some("by_k".into()))
        .unwrap();
    tick();
    pair.deliver_to(true);
    assert_eq!(pair.withheld, 0, "premise: the link is up");
    let refused = pair.a.bind_out_stage(pending);
    assert!(
        matches!(
            refused,
            Err(StorageError::OutTargetChanged { what: OutTargetChange::Indexes, .. })
        ),
        "{refused:?}"
    );
}

/// The race, first form: a drop made on the other member below the binding is delivered to the replica before the binding and to the
/// writer right after its bind committed. The bind was not refused; the members end equal, and the name serves the output without the
/// indexes of the collection that was dropped.
#[test]
fn a_drop_made_elsewhere_below_the_binding_and_met_by_the_writer_after_it_leaves_both_members_equal()
 {
    let mut pair = Pair::new(true);
    pair.sever();
    let pending = pair.stage_on_a();
    let stage = pending.physical().to_string();
    assert!(pair.b.drop_collection("app", "orders").unwrap());
    tick();
    let rechecks = pair.a.bind_target_rechecks();
    pair.a
        .bind_out_stage(pending)
        .expect("the writer has not seen the drop: it binds, and is not told otherwise later");
    assert_eq!(
        pair.a.bind_target_rechecks(),
        rechecks + 1,
        "the target was read inside the bind's transaction"
    );
    pair.heal();
    pair.assert_converged();
    assert_eq!(Pair::physical(&pair.a), stage, "the output is what the name serves");
    assert_eq!(Pair::documents(&pair.a), ids(&[2]));
    assert!(
        Pair::index_names(&pair.a).is_empty(),
        "without the indexes of the collection that was dropped: {:?}",
        Pair::index_names(&pair.a)
    );
    assert_eq!(
        count_of(&pair.a, OpKind::AbandonStage),
        0,
        "the answer was not revised by an abandon"
    );
}

/// The race, second form: the same drop is delivered to the writer while it waits, before its bind. The bind reads the target under the
/// writer and sees it gone: the `$out` is abandoned.
#[test]
fn a_drop_made_elsewhere_and_met_by_the_writer_during_the_wait_abandons_the_out() {
    let mut pair = Pair::new(true);
    let pending = pair.stage_on_a();
    assert!(pair.b.drop_collection("app", "orders").unwrap());
    tick();
    pair.deliver_to(true);
    assert_eq!(pair.withheld, 0, "premise: the drop reached the writer");
    let rechecks = pair.a.bind_target_rechecks();
    let refused = pair.a.bind_out_stage(pending);
    assert!(
        matches!(
            refused,
            Err(StorageError::OutTargetChanged { what: OutTargetChange::Dropped, .. })
        ),
        "{refused:?}"
    );
    assert_eq!(
        pair.a.bind_target_rechecks(),
        rechecks + 1,
        "and the decision was read inside the bind's transaction"
    );
    assert_eq!(
        (count_of(&pair.a, OpKind::BindCollection), count_of(&pair.a, OpKind::AbandonStage)),
        (0, 1)
    );
}

/// A replicated database drop authored on another member, stamped above the stage's creation,
/// reaches the writer while it waits to bind: the database drop buries both the target and the
/// stage, and the bind reports `Dropped` without flipping.
#[test]
fn a_database_drop_made_elsewhere_above_the_stage_and_met_during_the_wait_reports_dropped() {
    let mut pair = Pair::new(true);
    let pending = pair.stage_on_a();
    let stage_name = pending.physical().to_string();
    let stage_created = pending.stage_meta().created;
    tick();
    assert!(pair.b.drop_database("app").unwrap());
    let db_drop = everything(&pair.b)
        .into_iter()
        .find(|e| e.kind == OpKind::DropCollection && e.stamp.origin() == pair.b.origin())
        .expect("premise: the peer authored a database drop entry");
    assert!(
        db_drop.stamp.hlc > stage_created,
        "premise: the database drop is stamped above the stage's creation ({:?} > {:?})",
        db_drop.stamp.hlc,
        stage_created
    );
    pair.deliver_to(true);
    assert_eq!(pair.withheld, 0, "premise: the database drop reached the writer");
    assert!(
        pair.a.get_collection("app", &stage_name).is_err(),
        "premise: the database drop buried the stage"
    );
    let refused = pair.a.bind_out_stage(pending);
    assert!(
        matches!(
            refused,
            Err(StorageError::OutTargetChanged { what: OutTargetChange::Dropped, .. })
        ),
        "{refused:?}"
    );
    assert_eq!(count_of(&pair.a, OpKind::BindCollection), 0, "must not flip");
    assert_eq!(
        count_of(&pair.a, OpKind::AbandonStage),
        0,
        "the stage was already buried by the database drop"
    );
    assert!(pair.a.resolve("app", "orders").is_err(), "target remains dropped");
}

/// A replicated database drop authored on another member, stamped below the stage's creation,
/// reaches the writer while it waits to bind: the stage survives the drop, and the bind abandons
/// the stage, reports `Dropped`, and does not flip.
#[test]
fn a_database_drop_made_elsewhere_below_the_stage_and_met_during_the_wait_abandons_the_out() {
    let mut pair = Pair::new(true);
    assert!(pair.b.drop_database("app").unwrap());
    let db_drop = everything(&pair.b)
        .into_iter()
        .find(|e| e.kind == OpKind::DropCollection && e.stamp.origin() == pair.b.origin())
        .expect("premise: the peer authored a database drop entry");
    tick();
    let pending = pair.stage_on_a();
    let stage_name = pending.physical().to_string();
    let stage_created = pending.stage_meta().created;
    assert!(
        db_drop.stamp.hlc < stage_created,
        "premise: the database drop is stamped below the stage's creation ({:?} < {:?})",
        db_drop.stamp.hlc,
        stage_created
    );
    pair.deliver_to(true);
    assert_eq!(pair.withheld, 0, "premise: the database drop reached the writer");
    assert!(
        pair.a.get_collection("app", &stage_name).is_ok(),
        "premise: the stage survives a database drop stamped below its creation"
    );
    assert!(pair.a.resolve("app", "orders").is_err(), "premise: the target was dropped");
    let refused = pair.a.bind_out_stage(pending);
    assert!(
        matches!(
            refused,
            Err(StorageError::OutTargetChanged { what: OutTargetChange::Dropped, .. })
        ),
        "{refused:?}"
    );
    assert_eq!(
        (count_of(&pair.a, OpKind::BindCollection), count_of(&pair.a, OpKind::AbandonStage)),
        (0, 1),
        "must abandon the surviving stage and not flip"
    );
    assert!(pair.a.get_collection("app", &stage_name).is_err(), "the abandoned stage is buried");
    assert!(pair.a.resolve("app", "orders").is_err(), "target remains dropped");
}

// -- Two members, one name ------------------------------------------------------------------------------------------------------------

/// Two members each run a replacing `$out` of one name while they cannot reach each other: both bind, and after the exchange both
/// serve one physical, the later binding's, with the same documents.
#[test]
fn two_members_that_each_replace_one_name_converge_on_the_later_binding() {
    let mut pair = Pair::new(false);
    pair.sever();
    let on_a =
        pair.a.begin_out_stage("app", "orders", MergePolicy::Document, future(), true).unwrap();
    pair.a.insert(on_a.stage_meta(), doc! { "_id": "a" }).unwrap();
    let on_b =
        pair.b.begin_out_stage("app", "orders", MergePolicy::Document, future(), true).unwrap();
    pair.b.insert(on_b.stage_meta(), doc! { "_id": "b" }).unwrap();
    let later = on_b.physical().to_string();
    tick();
    pair.a.bind_out_stage(on_a).expect("a binds");
    tick();
    pair.b.bind_out_stage(on_b).expect("b binds");
    pair.heal();
    pair.assert_converged();
    assert_eq!(Pair::physical(&pair.a), later, "the later binding wins");
    for member in [&pair.a, &pair.b] {
        assert_eq!(count_of(member, OpKind::BindCollection), 2, "both bindings are in the log");
        assert_eq!(count_of(member, OpKind::AbandonStage), 0, "and neither is abandoned");
    }
}

/// A second `$out` of one name binds while the first is still staging: both succeed and the later wins, with no abandon by the target
/// comparison (the second's binding leaves the definitions equal).
#[test]
fn a_second_out_that_binds_while_the_first_stages_does_not_fail_the_first() {
    let (a, _d) = engine();
    let target = a.create_collection("app", "orders").unwrap();
    a.insert(&target, doc! { "_id": 1 }).unwrap();
    let first = a.begin_out_stage("app", "orders", MergePolicy::Document, future(), true).unwrap();
    a.insert(first.stage_meta(), doc! { "_id": 2 }).unwrap();
    let second = a.begin_out_stage("app", "orders", MergePolicy::Document, future(), true).unwrap();
    a.insert(second.stage_meta(), doc! { "_id": 3 }).unwrap();
    let first_physical = first.physical().to_string();
    tick();
    a.bind_out_stage(second).expect("the second binds first");
    tick();
    a.bind_out_stage(first).expect("the first still binds, over the second");
    assert_eq!(
        a.resolve("app", "orders").unwrap().physical,
        first_physical,
        "the later binding wins"
    );
    assert_eq!((count_of(&a, OpKind::BindCollection), count_of(&a, OpKind::AbandonStage)), (2, 0));
}

// -- The vectors of a name that is replaced -------------------------------------------------------------------------------------------

/// A vector configuration made on the other member during the job, kept from the writer: the `$out` is not stopped, and the flip
/// buries the shadow and discards the configuration on every member.
#[test]
fn a_vector_configuration_made_on_another_member_during_the_job_is_discarded_on_every_member() {
    let mut pair = Pair::new(false);
    pair.sever();
    let pending = pair.stage_on_a();
    let config = VectorConfig {
        fields: vec!["k".into()],
        provider: kimmy_core::ProviderConfig::Byo {},
        dim: 2,
        metric: Default::default(),
        chunk: Default::default(),
        document_prefix: None,
        query_prefix: None,
    };
    pair.b.configure_vectors("app", "orders", config).unwrap();
    assert!(
        pair.b.get_collection("app", &kimmy_core::vector_meta::shadow_name("orders")).is_ok(),
        "premise: the other member made the shadow"
    );
    tick();
    pair.a.bind_out_stage(pending).expect("the writer has not seen the configuration: it binds");
    pair.heal();
    pair.assert_converged();
    for (who, member) in [("writer", &pair.a), ("replica", &pair.b)] {
        assert!(
            member.resolve("app", "orders").unwrap().meta.vector.is_none(),
            "{who}: the new physical has no vector configuration"
        );
        assert!(
            member.get_collection("app", &kimmy_core::vector_meta::shadow_name("orders")).is_err(),
            "{who}: no shadow of the old collection stands"
        );
    }
}

// -- What the real bind does to late writes and to the target's stream ------------------------------------------------------------------

/// A write the other member made above the writer's bind, before the binding reached it, is lost to the swap: after the exchange it is not
/// in the new physical, and both members hold its loss record.
#[test]
fn a_write_made_elsewhere_above_the_bind_before_the_binding_arrived_is_a_loss_record_on_both_members()
 {
    let mut pair = Pair::new(false);
    pair.sever();
    let pending = pair.stage_on_a();
    let bind = pair.a.bind_out_stage(pending).expect("binds");
    tick();
    let on_b = pair.b.resolve("app", "orders").unwrap().meta;
    pair.b.insert(&on_b, doc! { "_id": 3, "k": 3 }).unwrap();
    let late = pair
        .b
        .read_oplog_from(Hlc::ZERO, 10_000, WalkScope::Background)
        .unwrap()
        .into_iter()
        .find(|e| e.kind.is_document() && e.stamp.origin() == pair.b.origin())
        .expect("the late write");
    assert!(late.stamp > bind, "premise: the write is above the bind");
    pair.heal();
    pair.assert_converged();
    assert_eq!(Pair::documents(&pair.a), ids(&[2]), "the late write is not in the new physical");
    for (who, m) in [("writer", &pair.a), ("replica", &pair.b)] {
        assert!(count_of(m, OpKind::OutLossRecord) >= 1, "{who}: holds the loss record entry");
    }
    let minted: u64 = [&pair.a, &pair.b]
        .iter()
        .map(|m| m.out_loss_records().iter().find(|(k, _)| *k == "late_write").unwrap().1)
        .sum();
    assert!(minted >= 1, "a member minted the record: {minted}");
}

/// On the writer itself, under its own bind and not a replicated one, a stream on the target ends with one `CollectionReplaced` and is
/// never handed the binding.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_on_the_target_ends_with_collection_replaced_at_the_writers_own_bind() {
    use crate::{ChangeEvent, InvalidateReason, WatchOptions, WatchScope};
    let (a, _da) = engine();
    let target = a.create_collection("app", "orders").unwrap();
    a.insert(&target, doc! { "_id": 1, "k": 1 }).unwrap();
    let mut stream = a
        .watch(
            WatchScope::Collection(kimmy_core::CollectionId::derive("app", "orders")),
            WatchOptions::default(),
        )
        .expect("a stream opens");
    let pending =
        a.begin_out_stage("app", "orders", MergePolicy::Document, future(), true).unwrap();
    a.insert(pending.stage_meta(), doc! { "_id": 2, "k": 2 }).unwrap();
    a.bind_out_stage(pending).expect("binds");
    let mut passed = Vec::new();
    let ended = loop {
        match tokio::time::timeout(std::time::Duration::from_secs(3), stream.next(&a)).await {
            Err(_) | Ok(None) => break None,
            Ok(Some(ChangeEvent::Change { entry, .. })) => {
                passed.push((entry.kind, entry.collection))
            }
            Ok(Some(ChangeEvent::Invalidate { reason })) => break Some(reason),
        }
    };
    assert_eq!(ended, Some(InvalidateReason::CollectionReplaced), "passed: {passed:?}");
    assert!(
        passed.iter().all(|(kind, _)| *kind != OpKind::BindCollection),
        "no raw binding: {passed:?}"
    );
}
