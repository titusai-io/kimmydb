//! A replacing `$out` that ends without binding its stage never leaves it unabandoned for the life of the process: the `$out`
//! abandons it where it can, and hands it to the scan of this member's own stages, and wakes the scan, where it cannot.
//!
//! The ways a stage is left: the staging fails, the request is cut (the handle is dropped), the writer stays busy past the stage's
//! deadline, this member's own stamps are refused, the abandon's own mint fails, a panic unwinds.

use std::sync::Arc;
use std::time::Duration;

use bson::doc;
use kimmy_core::{Epoch, Hlc, MergePolicy, NodeId, OpKind, Stamp};

use crate::engine::{Engine, FailPoint, WriterHolder, physical_now_ms};
use crate::error::StorageError;
use crate::walk::WalkScope;

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

fn future_deadline() -> Hlc {
    Hlc::new(physical_now_ms() + 600_000, 0)
}

fn abandons(engine: &Engine) -> usize {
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

/// A member with a populated `orders` and a stage of its own with one staged document.
fn staged() -> (Engine, tempfile::TempDir, crate::PendingBind) {
    let (e, dir) = engine();
    let target = e.create_collection("app", "orders").unwrap();
    e.insert(&target, doc! { "_id": 1, "v": "old" }).unwrap();
    let pending =
        e.begin_out_stage("app", "orders", MergePolicy::Document, future_deadline(), true).unwrap();
    e.insert(pending.stage_meta(), doc! { "_id": 2, "v": "new" }).unwrap();
    (e, dir, pending)
}

/// The stage as the scan of a member's own stages sees it: listed, and not this run's.
fn the_scans_to_take(e: &Engine, physical: &str) -> bool {
    !e.stage_made_this_run("app", physical)
        && e.unbound_stages_of_this_origin().unwrap().iter().any(|s| s.physical == physical)
}

/// What the scan's pass does for each stage it takes (`kimmy_cluster::stage_scan`), in storage's terms.
fn the_scan_takes_it(e: &Engine, physical: &str) -> bool {
    assert!(the_scans_to_take(e, physical), "premise: the scan is to take the stage");
    e.abandon_stage_of_this_origin("app", physical, &|| true).unwrap()
}

fn clock_ahead(e: &Engine) {
    let far =
        Stamp::new(Hlc::new(physical_now_ms() + 1_000_000, 0), NodeId::generate(), Epoch::ZERO);
    e.advance_clock_past(&far);
}

/// A stage a `$out` binds is nobody's to take, and the scan is not woken.
#[test]
fn a_bound_stage_is_settled_and_wakes_no_scan() {
    let (e, _d, pending) = staged();
    let physical = pending.physical().to_string();
    let woken = e.subscribe_stage_orphans();
    e.bind_out_stage(pending).unwrap();
    assert!(!e.stage_made_this_run("app", &physical), "the bound stage is settled");
    assert!(!woken.has_changed().unwrap(), "binding hands nothing to the scan");
    assert!(e.unbound_stages_of_this_origin().unwrap().is_empty());
}

/// A stage a `$out` abandons itself is settled, and the scan is not woken: one abandon, buried as an orphan once.
#[test]
fn an_abandoned_stage_is_settled_and_wakes_no_scan() {
    let (e, _d, pending) = staged();
    let physical = pending.physical().to_string();
    let woken = e.subscribe_stage_orphans();
    assert!(e.abandon_out_stage(pending).unwrap());
    assert!(!e.stage_made_this_run("app", &physical));
    assert!(!woken.has_changed().unwrap(), "an abandon made here hands nothing to the scan");
    assert_eq!((abandons(&e), orphan_burials(&e)), (1, 1));
    assert!(e.get_collection("app", &physical).is_err(), "the stage is buried");
}

/// A client that goes away: the handle is dropped before the bind. The stage leaves the stages this run's `$out`s own, the scan is
/// woken and takes it, and the abandon then commits.
#[test]
fn a_dropped_handle_hands_its_stage_to_the_scan_and_wakes_it() {
    let (e, _d, pending) = staged();
    let physical = pending.physical().to_string();
    let mut woken = e.subscribe_stage_orphans();
    drop(pending);
    assert!(woken.has_changed().unwrap(), "the scan was woken");
    woken.mark_unchanged();
    assert!(the_scan_takes_it(&e, &physical), "and abandons the stage");
    assert_eq!((abandons(&e), orphan_burials(&e)), (1, 1));
    assert!(e.get_collection("app", &physical).is_err());
}

/// A panic that unwinds with the handle in scope hands the stage off as a drop does.
#[test]
fn a_panic_that_unwinds_a_handle_hands_its_stage_to_the_scan() {
    let (e, _d, pending) = staged();
    let physical = pending.physical().to_string();
    let woken = e.subscribe_stage_orphans();
    let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _held = pending;
        panic!("the pipeline panicked while the stage was in flight");
    }));
    assert!(unwound.is_err(), "premise: the panic unwound");
    assert!(woken.has_changed().unwrap());
    assert!(the_scan_takes_it(&e, &physical));
}

/// Own stamps refused (the clock guard) at the bind: no abandon may be minted while they are (unit 16's rule), so the stage is
/// handed to the scan, which abandons it as soon as the member may mint again.
#[test]
fn a_bind_refused_for_the_clock_hands_its_stage_to_the_scan_which_abandons_it_once_the_clock_heals()
{
    let (e, _d, pending) = staged();
    let physical = pending.physical().to_string();
    let woken = e.subscribe_stage_orphans();
    e.set_clock_offset_for_tests(-400_000);
    let refused = e.bind_out_stage(pending);
    assert!(matches!(refused, Err(StorageError::OwnStampsRefused(_))), "{refused:?}");
    assert_eq!(abandons(&e), 0, "no abandon is minted while own stamps are refused");
    assert!(woken.has_changed().unwrap(), "the scan was woken");
    assert!(the_scans_to_take(&e, &physical));
    assert!(
        !e.abandon_stage_of_this_origin("app", &physical, &|| true).unwrap(),
        "premise: the scan can do nothing while own stamps are refused"
    );
    e.set_clock_offset_for_tests(0);
    assert!(the_scan_takes_it(&e, &physical), "once the member may mint again, the scan abandons");
    assert_eq!(orphan_burials(&e), 1);
}

/// The abandon a failed staging asks for is refused by the same guard: the stage is handed off, not left as this run's.
#[test]
fn an_abandon_refused_for_the_clock_hands_its_stage_to_the_scan() {
    let (e, _d, pending) = staged();
    let physical = pending.physical().to_string();
    let woken = e.subscribe_stage_orphans();
    clock_ahead(&e);
    assert!(!e.abandon_out_stage(pending).unwrap(), "nothing was abandoned");
    assert!(woken.has_changed().unwrap());
    assert!(!e.stage_made_this_run("app", &physical));
    assert!(e.unbound_stages_of_this_origin().unwrap().iter().any(|s| s.physical == physical));
}

/// The abandon's own mint fails, and its error is returned: the stage is handed off, not left as this run's, and the abandon is
/// made by the scan after the failure has passed.
#[test]
fn an_abandon_that_fails_returns_its_error_and_hands_its_stage_to_the_scan() {
    let (e, _d, pending) = staged();
    let physical = pending.physical().to_string();
    let woken = e.subscribe_stage_orphans();
    e.fail_next_for_test(FailPoint::OutStageAbandon, 1);
    let failed = e.abandon_out_stage(pending);
    assert!(matches!(failed, Err(StorageError::Io(_))), "{failed:?}");
    assert!(woken.has_changed().unwrap());
    assert_eq!(abandons(&e), 0);
    assert!(the_scan_takes_it(&e, &physical));
    assert_eq!((abandons(&e), orphan_burials(&e)), (1, 1));
}

/// A bind that refuses the target (it changed) and whose abandon then fails: the error comes back, no abandon is half-minted,
/// and the stage is handed to the scan.
#[test]
fn a_bind_refusal_whose_abandon_fails_hands_its_stage_to_the_scan() {
    let (e, _d, pending) = staged();
    let physical = pending.physical().to_string();
    e.drop_collection("app", "orders").unwrap();
    let woken = e.subscribe_stage_orphans();
    e.fail_next_for_test(FailPoint::OutStageAbandon, 1);
    let failed = e.bind_out_stage(pending);
    assert!(matches!(failed, Err(StorageError::Io(_))), "{failed:?}");
    assert!(woken.has_changed().unwrap());
    assert_eq!(abandons(&e), 0, "the failed mint committed nothing");
    assert!(the_scans_to_take(&e, &physical));
}

/// A refusal that abandons in the bind's own transaction settles the stage: the scan is not woken and has nothing to take.
#[test]
fn a_bind_refused_for_the_target_abandons_in_its_own_transaction_and_hands_nothing_off() {
    let (e, _d, pending) = staged();
    let physical = pending.physical().to_string();
    e.create_index(
        "app",
        "orders",
        vec![kimmy_core::IndexField::ascending("v")],
        false,
        Some("by_v".into()),
    )
    .unwrap();
    let woken = e.subscribe_stage_orphans();
    let refused = e.bind_out_stage(pending);
    assert!(matches!(refused, Err(StorageError::OutTargetChanged { .. })), "{refused:?}");
    assert!(!woken.has_changed().unwrap(), "the stage was abandoned by the bind");
    assert!(!e.stage_made_this_run("app", &physical));
    assert!(e.unbound_stages_of_this_origin().unwrap().is_empty());
    assert_eq!((abandons(&e), orphan_burials(&e)), (1, 1));
}

/// The stage's own `$out` is the writer-busy case's first resort: a writer that frees within the stage's deadline lets the bind
/// through, and nothing is handed off.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bind_that_finds_the_writer_busy_retries_while_the_stage_deadline_stands() {
    let (e, _d) = engine();
    let e = Arc::new(e);
    let target = e.create_collection("app", "orders").unwrap();
    e.insert(&target, doc! { "_id": 1 }).unwrap();
    let deadline = Hlc::new(physical_now_ms() + 30_000, 0);
    let pending =
        e.begin_out_stage("app", "orders", MergePolicy::Document, deadline, true).unwrap();
    let woken = e.subscribe_stage_orphans();

    let hold = e.hold_writer(WriterHolder::Bulk);
    let binder = {
        let e = Arc::clone(&e);
        tokio::spawn(crate::with_write_wait_budget(Duration::from_millis(50), async move {
            e.bind_out_stage(pending)
        }))
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!binder.is_finished(), "premise: the bind is still waiting for the writer");
    drop(hold);
    let bound = binder.await.unwrap();
    assert!(bound.is_ok(), "the writer freed inside the stage's deadline: {bound:?}");
    assert!(!woken.has_changed().unwrap());
    assert_eq!(e.out_swaps(), 1);
}

/// A writer that stays busy past the stage's deadline: the bind answers the busy writer, mints nothing it cannot flush, and hands the
/// stage to the scan, which abandons it when the writer frees.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bind_that_finds_the_writer_busy_to_the_deadline_hands_its_stage_to_the_scan() {
    let (e, _d) = engine();
    let e = Arc::new(e);
    let target = e.create_collection("app", "orders").unwrap();
    e.insert(&target, doc! { "_id": 1 }).unwrap();
    let deadline = Hlc::new(physical_now_ms() + 400, 0);
    let pending =
        e.begin_out_stage("app", "orders", MergePolicy::Document, deadline, true).unwrap();
    let physical = pending.physical().to_string();
    let woken = e.subscribe_stage_orphans();

    let hold = e.hold_writer(WriterHolder::Bulk);
    let binder = {
        let e = Arc::clone(&e);
        tokio::spawn(crate::with_write_wait_budget(Duration::from_millis(50), async move {
            e.bind_out_stage(pending)
        }))
    };
    let refused = binder.await.unwrap();
    assert!(matches!(refused, Err(StorageError::WriterBusy { .. })), "{refused:?}");
    assert!(woken.has_changed().unwrap(), "the stage was handed to the scan");
    drop(hold);
    assert_eq!(abandons(&e), 0, "nothing could be minted with the writer held");
    assert!(the_scan_takes_it(&e, &physical));
}
