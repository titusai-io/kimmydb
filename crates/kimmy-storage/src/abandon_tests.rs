//! `AbandonStage` (ADR-272, decision 9): a stage's creator withdraws a stage it never bound.
//!
//! The rule, as the register function has it: an abandon from the stage creator's origin, met in position, ends the stage at its own stamp
//! unless a binding of the stage sorts below it; from another origin, or above a binding, it is history. It is appended and served onward
//! whether or not it takes effect; with no window behind it, it is appended and takes no effect, then or at its release; a route that
//! holds its entry refuses it by name. On the member that applied it the abandon is final: a binding that reaches it later is stored and
//! never visible, and the stage's mark stays.

use bson::doc;
use kimmy_core::{
    CollectionBind, CollectionId, Hlc, MergePolicy, OpKind, OplogEntry, StageAbandon, Stamp,
};
use redb::ReadableDatabase;

use crate::gone_arm_guard_tests::{engine, everything, window};
use crate::{Engine, physical_now_ms};

const DB: &str = "app";
const STAGE: &str = "orders.__stg.a1";

fn a_minute_away() -> Hlc {
    Hlc::new(physical_now_ms() + 60_000, 0)
}

/// A writer with the identity `orders`, a document in it, and a stage of it made here.
fn writer() -> (Engine, tempfile::TempDir) {
    let (w, dir) = engine();
    let orders = w.create_collection(DB, "orders").unwrap();
    w.insert(&orders, doc! { "_id": 1, "v": "old" }).unwrap();
    w.create_stage(DB, STAGE, MergePolicy::Document, a_minute_away()).unwrap();
    (w, dir)
}

fn entry(stamp: Stamp, kind: OpKind, body: Vec<u8>) -> OplogEntry {
    OplogEntry {
        stamp,
        kind,
        collection: CollectionId::derive(DB, "orders"),
        doc_id: None,
        body: Some(body),
        meta: None,
    }
}

/// A binding of `STAGE` stamped at `wall_ms` by `by`'s origin.
fn bind_at(by: &Engine, wall_ms: u64) -> OplogEntry {
    let body = CollectionBind { db: DB.into(), name: "orders".into(), physical: STAGE.into() };
    entry(
        Stamp::new(Hlc::new(wall_ms, 0), by.node_id(), by.epoch()),
        OpKind::BindCollection,
        bson::serialize_to_vec(&body).unwrap(),
    )
}

/// An abandon of `STAGE` stamped at `wall_ms` by `by`'s origin.
fn abandon_at(by: &Engine, wall_ms: u64) -> OplogEntry {
    let body = StageAbandon { db: DB.into(), physical: STAGE.into() };
    entry(
        Stamp::new(Hlc::new(wall_ms, 0), by.node_id(), by.epoch()),
        OpKind::AbandonStage,
        bson::serialize_to_vec(&body).unwrap(),
    )
}

fn of_kind(e: &Engine, kind: OpKind) -> Vec<OplogEntry> {
    everything(e).into_iter().filter(|entry| entry.kind == kind).collect()
}

fn held(e: &Engine, name: &str) -> bool {
    e.get_collection(DB, name).is_ok()
}

fn serving(e: &Engine) -> Result<String, String> {
    e.resolve(DB, "orders").map(|r| r.physical.clone()).map_err(|e| e.to_string())
}

fn orphans(e: &Engine) -> u64 {
    e.out_buried().into_iter().find(|(cause, _)| *cause == "orphan").map(|(_, n)| n).unwrap()
}

fn by_register(e: &Engine, name: &str) -> Option<Stamp> {
    let txn = e.db().begin_read().unwrap();
    crate::ended_marks::marks_of(&txn, CollectionId::derive(DB, name)).unwrap().by_register
}

fn abandon_kept(e: &Engine) -> Option<Stamp> {
    let txn = e.db().begin_read().unwrap();
    crate::register::stage_row_named_read(&txn, CollectionId::derive(DB, STAGE))
        .unwrap()
        .and_then(|row| row.abandoned)
}

fn shadow(name: &str) -> String {
    kimmy_core::vector_meta::shadow_name(name)
}

/// The bytes of `STAGE`'s row as `e` keeps it, as a snapshot page carries it.
fn stored_stage_row(e: &Engine) -> Vec<u8> {
    let txn = e.db().begin_read().unwrap();
    crate::register::stored_row_for_tests(
        &txn,
        crate::register::Carried::Stages,
        CollectionId::derive(DB, STAGE),
    )
    .unwrap()
    .expect("premise: the member keeps the stage's row")
}

/// A member that took nothing but the carried `rows` of `STAGE`, one page each, in order, held to `granted`: whether it keeps the
/// stage's row, and the abandon the row keeps.
fn carried(rows: &[&[u8]], granted: &kimmy_core::VersionVector) -> (bool, Option<Stamp>) {
    let id = CollectionId::derive(DB, STAGE);
    let (j, _dj) = engine();
    for row in rows {
        let txn = j.begin_write(crate::WriterHolder::Ddl).unwrap();
        crate::register::apply_carried_stages_in(
            &txn,
            &[(id.0.to_be_bytes().to_vec(), row.to_vec())],
            granted,
            &mut std::collections::BTreeSet::new(),
            &mut std::collections::BTreeMap::new(),
        )
        .unwrap();
        txn.commit().unwrap();
    }
    let txn = j.db().begin_read().unwrap();
    let kept = crate::register::stage_row_named_read(&txn, id).unwrap();
    (kept.is_some(), kept.and_then(|row| row.abandoned))
}

/// The creation of `STAGE` from `w`'s oplog.
fn creation(w: &Engine) -> OplogEntry {
    let id = CollectionId::derive(DB, STAGE);
    everything(w)
        .into_iter()
        .find(|e| e.kind == OpKind::CreateCollection && e.collection == id)
        .unwrap()
}

/// A member that holds `orders` (with its document) and the stage's creation, taken from `w`.
fn replica_of(w: &Engine) -> (Engine, tempfile::TempDir) {
    let (r, dir) = engine();
    let upto: Vec<OplogEntry> =
        everything(w).into_iter().filter(|e| e.stamp <= creation(w).stamp).collect();
    window(&r, &upto);
    assert!(held(&r, STAGE), "premise: the replica holds the stage");
    (r, dir)
}

/// On the writer and on a replica: an abandon minted by the stage's creator buries the stage on the writer and,
/// in position, on a replica; the entry is in both oplogs; `kimmy_out_buried_total{cause="orphan"}` moves by one on each; the identity
/// is served on both.
#[test]
fn an_abandon_buries_its_stage_on_the_writer_and_in_position_on_a_replica_one_orphan_each() {
    let (w, _dw) = writer();
    let (r, _dr) = replica_of(&w);
    let (before_w, before_r) = (orphans(&w), orphans(&r));
    assert!(
        w.abandon_stage_of_this_origin(DB, STAGE, &|| true).unwrap(),
        "the writer abandons its own unbound stage"
    );
    let minted = of_kind(&w, OpKind::AbandonStage);
    assert_eq!(minted.len(), 1, "one abandon in the writer's oplog");
    assert!(!held(&w, STAGE), "the stage is buried on the writer");
    assert_eq!(orphans(&w), before_w + 1, "one orphan on the writer");
    assert_eq!(abandon_kept(&w), Some(minted[0].stamp), "the stage's row keeps the abandon");
    assert_eq!(
        by_register(&w, STAGE),
        Some(minted[0].stamp),
        "and its mark says it ended at the abandon"
    );

    window(&r, &minted);
    assert!(!held(&r, STAGE), "the stage is buried on the replica");
    assert_eq!(orphans(&r), before_r + 1, "one orphan on the replica");
    assert_eq!(
        of_kind(&r, OpKind::AbandonStage),
        minted,
        "the abandon is in the replica's oplog, to serve onward"
    );
    assert_eq!(
        (serving(&w), serving(&r)),
        (Ok("orders".into()), Ok("orders".into())),
        "the identity is served on both"
    );
}

/// The identity has vectors, configured before the stage was made: an abandon buries the stage and leaves the identity and its own
/// vector shadow alive and unmarked, on the writer and in position on a replica. The shadow the burial takes is the buried physical's,
/// never the logical name's.
#[test]
fn an_abandon_leaves_the_identitys_vector_shadow_alive() {
    let (w, _dw) = engine();
    let orders = w.create_collection(DB, "orders").unwrap();
    w.insert(&orders, doc! { "_id": 1, "text": "old" }).unwrap();
    let config = kimmy_core::VectorConfig {
        fields: vec!["text".into()],
        provider: kimmy_core::ProviderConfig::Byo {},
        dim: 4,
        metric: Default::default(),
        document_prefix: None,
        query_prefix: None,
        chunk: Default::default(),
    };
    w.configure_vectors(DB, "orders", config).unwrap();
    w.create_stage(DB, STAGE, MergePolicy::Document, a_minute_away()).unwrap();
    let (r, _dr) = replica_of(&w);
    for m in [&w, &r] {
        assert!(held(m, &shadow("orders")), "premise: the identity's shadow is alive");
    }
    assert!(w.abandon_stage_of_this_origin(DB, STAGE, &|| true).unwrap());
    window(&r, &of_kind(&w, OpKind::AbandonStage));
    for (m, who) in [(&w, "the writer"), (&r, "the replica")] {
        assert!(!held(m, STAGE), "{who}: the stage is buried");
        assert_eq!(serving(m), Ok("orders".into()), "{who}: the identity is served");
        assert!(held(m, &shadow("orders")), "{who}: the identity's shadow is alive");
        assert_eq!(by_register(m, &shadow("orders")), None, "{who}: and carries no mark");
        assert_eq!(by_register(m, "orders"), None, "{who}: nor does the identity");
    }
}

/// An abandon from another origin than the stage's creation's is appended and served onward, and takes no effect.
#[test]
fn an_abandon_from_another_origin_than_the_stages_creation_is_appended_and_takes_no_effect() {
    let (w, _dw) = writer();
    let (r, _dr) = replica_of(&w);
    let (other, _do) = engine();
    let foreign = abandon_at(&other, creation(&w).stamp.hlc.wall_ms + 5);
    window(&r, std::slice::from_ref(&foreign));
    assert!(held(&r, STAGE), "the stage stands");
    assert_eq!(abandon_kept(&r), None, "the row keeps no abandon");
    assert_eq!(orphans(&r), 0);
    assert_eq!(of_kind(&r, OpKind::AbandonStage), vec![foreign], "appended, to serve onward");
}

/// An abandon that arrives where the stage's binding is in effect (stamped below it) is history: the stage still
/// serves, nothing is buried, and the entry is appended.
#[test]
fn an_abandon_above_a_binding_in_effect_takes_no_effect_and_the_stage_still_serves() {
    let (w, _dw) = writer();
    let (r, _dr) = replica_of(&w);
    let made = creation(&w).stamp.hlc.wall_ms;
    let (bound, abandoned) = (bind_at(&w, made + 5), abandon_at(&w, made + 10));
    window(&r, std::slice::from_ref(&bound));
    assert_eq!(serving(&r), Ok(STAGE.into()), "premise: the stage serves");
    window(&r, std::slice::from_ref(&abandoned));
    assert_eq!(serving(&r), Ok(STAGE.into()), "the stage still serves");
    assert_eq!(by_register(&r, STAGE), None, "and carries no mark");
    assert_eq!(orphans(&r), 0);
    assert_eq!(of_kind(&r, OpKind::AbandonStage), vec![abandoned], "appended, to serve onward");
}

/// An abandon is final on the member that applied it: a binding stamped below the abandon that
/// reaches the member after it is stored and never visible; the stage stays buried and its mark stays; the identity is still served.
#[test]
fn a_binding_below_an_abandon_this_member_applied_is_stored_and_never_visible_and_the_mark_stays() {
    let (w, _dw) = writer();
    let (r, _dr) = replica_of(&w);
    let made = creation(&w).stamp.hlc.wall_ms;
    let (bound, abandoned) = (bind_at(&w, made + 5), abandon_at(&w, made + 10));
    window(&r, std::slice::from_ref(&abandoned));
    assert!(!held(&r, STAGE), "premise: the abandon buried the stage");
    let mark = by_register(&r, STAGE);
    assert_eq!(mark, Some(abandoned.stamp));
    assert_eq!(by_register(&r, &shadow(STAGE)), mark, "premise: the shadow's mark is the stage's");
    window(&r, std::slice::from_ref(&bound));
    let txn = r.begin_write(crate::WriterHolder::Ddl).unwrap();
    let events = crate::register::timeline(&txn, DB, "orders").unwrap();
    txn.abort().unwrap();
    assert_eq!(
        events.earliest_binding_of(STAGE),
        Some(bound.stamp),
        "the binding is stored, in effect"
    );
    assert!(!held(&r, STAGE), "the stage stays buried");
    assert_eq!(by_register(&r, STAGE), mark, "its mark stays");
    assert_eq!(by_register(&r, &shadow(STAGE)), mark, "and its shadow's");
    assert_eq!(
        serving(&r),
        Ok("orders".into()),
        "the identity is still served: the binding is never visible"
    );
    assert_eq!(orphans(&r), 1, "one orphan, counted once");
}

/// Ruled: an abandon with no window behind it (the replay of this member's own origin returns one) is appended and takes no effect, and
/// none at its release either.
#[test]
fn an_abandon_with_no_window_behind_it_is_appended_and_takes_no_effect_then_or_at_its_release() {
    let (w, _dw) = writer();
    let (r, _dr) = replica_of(&w);
    let abandoned = abandon_at(&w, creation(&w).stamp.hlc.wall_ms + 10);
    r.apply_ddl(&abandoned, crate::engine::Position::Raise).unwrap();
    assert!(held(&r, STAGE), "the stage stands");
    assert_eq!(of_kind(&r, OpKind::AbandonStage), vec![abandoned.clone()], "appended");
    window(&r, std::slice::from_ref(&abandoned));
    assert!(held(&r, STAGE), "the stage still stands after the release");
    assert_eq!((abandon_kept(&r), orphans(&r)), (None, 0));
}

/// Decision 13: a route that holds its entry out of position refuses an abandon by name, and appends nothing.
#[test]
fn a_route_that_holds_its_entry_refuses_an_abandon_by_name() {
    let (w, _dw) = writer();
    let (r, _dr) = replica_of(&w);
    let abandoned = abandon_at(&w, creation(&w).stamp.hlc.wall_ms + 10);
    match r.apply_ddl(&abandoned, crate::engine::Position::Hold) {
        Err(crate::StorageError::Corrupt(why)) => {
            assert!(why.contains("holds its entry out of position"), "{why}")
        }
        other => panic!("expected a refusal by name, got {other:?}"),
    }
    assert!(of_kind(&r, OpKind::AbandonStage).is_empty(), "nothing was appended");
    assert!(held(&r, STAGE));
}

/// The mint asks again under the writer. A binding that reaches the writer between the scan's question and the mint
/// stops it: no abandon is written, the stage serves, and the mint shows it asked.
#[test]
fn a_binding_between_the_scans_question_and_the_mint_stops_the_abandon() {
    let (w, _dw) = writer();
    let listed = w.unbound_stages_of_this_origin().unwrap();
    assert_eq!(listed.len(), 1, "premise: the question lists the stage");
    window(&w, std::slice::from_ref(&bind_at(&w, physical_now_ms() + 5)));
    let asked = w.abandon_rechecks();
    assert!(
        !w.abandon_stage_of_this_origin(DB, &listed[0].physical, &|| true).unwrap(),
        "the mint finds the binding"
    );
    assert_eq!(w.abandon_rechecks(), asked + 1, "it asked under the writer");
    assert!(of_kind(&w, OpKind::AbandonStage).is_empty(), "no abandon");
    assert_eq!(serving(&w), Ok(STAGE.into()));
}

/// A binding of the stage that this member holds only parked (it came with no window behind it, as the replay of this member's own
/// origin can bring one back) names the stage: the mint leaves it.
#[test]
fn a_binding_held_only_parked_stops_the_abandon() {
    let (w, _dw) = writer();
    w.apply_batch(std::slice::from_ref(&bind_at(&w, physical_now_ms() + 5))).unwrap();
    {
        let txn = w.db().begin_read().unwrap();
        assert!(
            crate::register::has_events(&txn, DB, "orders").unwrap(),
            "premise: the binding is held"
        );
        assert!(
            !crate::register::has_events_in_effect(&txn, DB, "orders").unwrap(),
            "premise: and only parked"
        );
    }
    assert!(
        !w.abandon_stage_of_this_origin(DB, STAGE, &|| true).unwrap(),
        "the mint finds the parked binding"
    );
    assert!(of_kind(&w, OpKind::AbandonStage).is_empty(), "no abandon");
    assert!(held(&w, STAGE), "the stage stands");
}

/// Of two abandons of the stage from its creator met in position, the row keeps the earlier: an abandon its writer lost and minted
/// again leaves the stage's withdrawal where the first put it.
#[test]
fn of_two_abandons_in_position_the_row_keeps_the_earlier() {
    let (w, _dw) = writer();
    let (r, _dr) = replica_of(&w);
    let at = creation(&w).stamp.hlc.wall_ms;
    let (first, second) = (abandon_at(&w, at + 10), abandon_at(&w, at + 20));
    window(&r, std::slice::from_ref(&first));
    window(&r, std::slice::from_ref(&second));
    assert_eq!(abandon_kept(&r), Some(first.stamp), "the earlier is kept");
    assert_eq!(of_kind(&r, OpKind::AbandonStage).len(), 2, "both are appended");
    assert_eq!(orphans(&r), 1, "one burial");
}

/// The caller's gate is read by the mint, under the writer, once per try: shut, it abandons nothing; open, the same stage is abandoned.
#[test]
fn a_gate_shut_at_the_mint_stops_the_abandon() {
    let (w, _dw) = writer();
    let reads = std::cell::Cell::new(0);
    let shut = || {
        reads.set(reads.get() + 1);
        false
    };
    assert!(
        !w.abandon_stage_of_this_origin(DB, STAGE, &shut).unwrap(),
        "a shut gate abandons nothing"
    );
    assert_eq!(reads.get(), 1, "the mint read the gate");
    assert!(of_kind(&w, OpKind::AbandonStage).is_empty(), "no abandon");
    assert!(held(&w, STAGE), "the stage stands");
    assert!(w.abandon_stage_of_this_origin(DB, STAGE, &|| true).unwrap(), "open, it abandons");
}

/// The mint abandons only a stage of this member's current origin that stands and that no abandon has withdrawn.
#[test]
fn the_mint_leaves_another_origins_stage_and_one_already_abandoned() {
    let (w, _dw) = writer();
    let (r, _dr) = replica_of(&w);
    assert!(
        !r.abandon_stage_of_this_origin(DB, STAGE, &|| true).unwrap(),
        "another origin's stage is left"
    );
    assert!(held(&r, STAGE));
    assert!(w.abandon_stage_of_this_origin(DB, STAGE, &|| true).unwrap());
    assert!(
        !w.abandon_stage_of_this_origin(DB, STAGE, &|| true).unwrap(),
        "an abandoned stage is not abandoned again"
    );
    assert_eq!(of_kind(&w, OpKind::AbandonStage).len(), 1);
    assert!(
        w.abandon_stage_of_this_origin(DB, "orders", &|| true).is_err(),
        "a name that is not a stage's is refused"
    );
}

/// A stage's name is made once. A name the register keeps a stage row for, standing or abandoned, is refused.
#[test]
fn a_stage_name_is_never_created_twice() {
    let (w, _dw) = writer();
    assert!(
        w.create_stage(DB, STAGE, MergePolicy::Document, a_minute_away()).is_err(),
        "a standing stage's name"
    );
    assert!(w.abandon_stage_of_this_origin(DB, STAGE, &|| true).unwrap());
    let again = w.create_stage(DB, STAGE, MergePolicy::Document, a_minute_away());
    assert!(again.as_ref().is_err_and(|e| e.to_string().contains("made before")), "{again:?}");
    assert_eq!(
        of_kind(&w, OpKind::CreateCollection)
            .iter()
            .filter(|e| e.collection == CollectionId::derive(DB, STAGE))
            .count(),
        1
    );
}

/// A whole-database pull carries the abandon with the stage's row: the joiner holds the stage's row with the abandon, holds no stage, and
/// serves the identity, as the sender does.
#[test]
fn a_whole_database_pull_carries_the_abandon() {
    let (w, _dw) = writer();
    assert!(w.abandon_stage_of_this_origin(DB, STAGE, &|| true).unwrap());
    let kept = abandon_kept(&w);
    let (j, _dj) = engine();
    let mut progress = crate::SnapshotProgress::whole_database();
    for _ in 0..200 {
        if progress.is_complete() {
            break;
        }
        let page = w.snapshot_page(progress.after().cloned(), None).unwrap();
        j.apply_snapshot_page(w.node_id(), &mut progress, &page).unwrap();
    }
    assert!(progress.is_complete());
    assert_eq!(abandon_kept(&j), kept, "the joiner's row keeps the abandon");
    assert!(!held(&j, STAGE));
    assert_eq!(serving(&j), Ok("orders".into()));
}

/// A carried stage row's abandon is held to the grant as the row is: an abandon above what the page grants is not kept, and the row
/// is; one the grant covers is kept.
#[test]
fn a_carried_abandon_above_the_grant_is_not_kept() {
    let (w, _dw) = writer();
    assert!(w.abandon_stage_of_this_origin(DB, STAGE, &|| true).unwrap());
    let abandoned = abandon_kept(&w).expect("premise: the writer's row keeps its abandon");
    let row = stored_stage_row(&w);
    let mut to_the_creation = kimmy_core::VersionVector::default();
    to_the_creation.observe(creation(&w).stamp);
    assert_eq!(
        carried(&[&row], &to_the_creation),
        (true, None),
        "the row is kept, the abandon above the grant is not"
    );
    let mut to_the_abandon = to_the_creation.clone();
    to_the_abandon.observe(abandoned);
    assert_eq!(
        carried(&[&row], &to_the_abandon),
        (true, Some(abandoned)),
        "a granted abandon is kept"
    );
}

/// A carried stage row met where the row is already held: of the abandon it carries and the one held, the earliest is kept, whichever
/// came first, and a held row without one takes the carried.
#[test]
fn a_carried_abandon_and_a_held_one_merge_to_the_earliest() {
    let (w, _dw) = writer();
    let made = creation(&w).stamp.hlc.wall_ms;
    let (early, late) = (abandon_at(&w, made + 10), abandon_at(&w, made + 20));
    let row_of = |abandon: Option<&OplogEntry>| {
        let (r, _dr) = replica_of(&w);
        if let Some(abandon) = abandon {
            window(&r, std::slice::from_ref(abandon));
        }
        stored_stage_row(&r)
    };
    let (none, early_row, late_row) = (row_of(None), row_of(Some(&early)), row_of(Some(&late)));
    let mut granted = kimmy_core::VersionVector::default();
    granted.observe(late.stamp);
    assert_eq!(carried(&[&late_row], &granted), (true, Some(late.stamp)), "premise: one row alone");
    assert_eq!(
        carried(&[&late_row, &early_row], &granted),
        (true, Some(early.stamp)),
        "an earlier carried abandon replaces the held"
    );
    assert_eq!(
        carried(&[&early_row, &late_row], &granted),
        (true, Some(early.stamp)),
        "a later carried abandon leaves the held"
    );
    assert_eq!(
        carried(&[&none, &early_row], &granted),
        (true, Some(early.stamp)),
        "a held row without an abandon takes the carried"
    );
}

/// A repeat of a stage's creation (the row rewritten from the creation, as the creation's own transaction and an entry taken again
/// write it) keeps the abandon the row holds.
#[test]
fn a_repeated_creation_keeps_the_abandon_the_row_holds() {
    let (w, _dw) = writer();
    assert!(w.abandon_stage_of_this_origin(DB, STAGE, &|| true).unwrap());
    let kept = abandon_kept(&w);
    assert!(kept.is_some(), "premise: the row keeps the abandon");
    let txn = w.begin_write(crate::WriterHolder::Ddl).unwrap();
    let row =
        crate::register::stage_row_named(&txn, CollectionId::derive(DB, STAGE)).unwrap().unwrap();
    crate::register::write_stage_row(&txn, DB, STAGE, &row.meta).unwrap();
    txn.commit().unwrap();
    assert_eq!(abandon_kept(&w), kept, "the repeat keeps it");
}

/// An abandon that was history when it came (a binding of the stage sorts below it) is still kept in the stage's row and buried
/// nothing: the marks of the bound stage and its shadow follow the function, which clears one a damaged store left there.
#[test]
fn a_bound_stage_whose_row_keeps_a_history_abandon_has_its_marks_follow_the_function() {
    let (w, _dw) = writer();
    let (r, _dr) = replica_of(&w);
    let made = creation(&w).stamp.hlc.wall_ms;
    window(&r, std::slice::from_ref(&bind_at(&w, made + 5)));
    window(&r, std::slice::from_ref(&abandon_at(&w, made + 10)));
    assert!(abandon_kept(&r).is_some(), "premise: the row keeps the abandon");
    assert_eq!(serving(&r), Ok(STAGE.into()), "premise: the abandon was history");
    let stray = Some(Stamp::new(Hlc::new(made + 77, 0), w.node_id(), w.epoch()));
    let txn = r.begin_write(crate::WriterHolder::Ddl).unwrap();
    for name in [STAGE.to_string(), shadow(STAGE)] {
        crate::ended_marks::set_marks_for_test(&txn, CollectionId::derive(DB, &name), |m| {
            m.by_register = stray;
        })
        .unwrap();
    }
    crate::ended_marks::note_name(DB, "orders");
    txn.commit().unwrap();
    assert_eq!(by_register(&r, STAGE), None, "the stage's mark follows the function");
    assert_eq!(by_register(&r, &shadow(STAGE)), None, "and its shadow's");
    assert_eq!(serving(&r), Ok(STAGE.into()), "the stage serves");
}

/// A creation refused because the name was made before is no stage of this run's: a stage of that name an earlier run made and never
/// bound stays the restart scan's. A stage this run made stays noted when a second creation of its name is refused.
#[test]
fn a_refused_creation_leaves_an_earlier_runs_stage_to_the_scan() {
    let (w, dir) = writer();
    assert!(w.stage_made_this_run(DB, STAGE), "premise: made this run");
    drop(w);
    let w = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    assert!(!w.stage_made_this_run(DB, STAGE), "premise: a stage of an earlier run");
    assert!(w.create_stage(DB, STAGE, MergePolicy::Document, a_minute_away()).is_err());
    assert!(!w.stage_made_this_run(DB, STAGE), "the refused creation noted nothing");
    let other = "orders.__stg.b2";
    w.create_stage(DB, other, MergePolicy::Document, a_minute_away()).unwrap();
    assert!(w.create_stage(DB, other, MergePolicy::Document, a_minute_away()).is_err());
    assert!(w.stage_made_this_run(DB, other), "this run's stage stays noted");
}

/// A member whose own stamps a peer would refuse mints no abandon, as it makes no schema change a client asks for.
#[test]
fn a_member_whose_own_stamps_would_be_refused_mints_no_abandon() {
    let (w, _dw) = writer();
    w.note_own_stamps_refused(kimmy_core::NodeId::generate(), 600_000);
    assert!(w.own_stamps_refusal().is_some(), "premise: refused");
    let asked = w.abandon_rechecks();
    assert!(!w.abandon_stage_of_this_origin(DB, STAGE, &|| true).unwrap(), "nothing minted");
    assert_eq!(w.abandon_rechecks(), asked + 1, "the mint asked");
    assert!(of_kind(&w, OpKind::AbandonStage).is_empty(), "no abandon");
    assert!(held(&w, STAGE), "the stage stands");
}
