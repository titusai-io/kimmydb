//! The restart scan against a writer that stopped, or whose store was put back under the epoch it kept (ADR-272, decision 9): the
//! scan abandons a stage of this origin that no binding names only once the replay of its own origin has settled, so a binding the
//! replay brings back is never abandoned, and a stage nothing bound is abandoned once, on every member.
//!
//! Each writer here is put back by closing it, copying its file and opening it again ([`with_its_file`]): the epoch is the one the file
//! holds, as after a volume rolled back. A fresh catching-up directory stands for each start: no marker, and the floor file the arming
//! writes.

use super::*;

/// The scan's pass, as `kimmyd` runs it at a wake of the gate.
fn pass(member: &Engine, catch_up: &CatchUp) -> usize {
    crate::stage_scan::abandon_unbound_stages(member, catch_up).unwrap()
}

fn abandons(member: &Engine) -> usize {
    whole_oplog(member).iter().filter(|entry| entry.kind == OpKind::AbandonStage).count()
}

fn orphans(member: &Engine) -> u64 {
    member.out_buried().into_iter().find(|(cause, _)| *cause == "orphan").expect("a cause").1
}

fn listed(member: &Engine) -> usize {
    member.unbound_stages_of_this_origin().unwrap().len()
}

/// The sync loop's judgement after a tick whose own rounds reached `reached` (`peers::judge_catch_up_since`, as the loop calls it):
/// what the tick saw, the read of this member's own parked writes (which lowers the flag a replay apply raised, and settles), and the
/// marker's clear rules against the vectors of the peers reached.
fn the_loop_settles(catch_up: &CatchUp, me: &Engine, reached: &[&Engine]) {
    let reached: Vec<crate::catchup::Reached> = reached
        .iter()
        .map(|peer| crate::catchup::Reached {
            node: peer.node_id(),
            servable: peer.version_vector().unwrap(),
            witnessed: peer.witnessed_vector().unwrap(),
            facts: None,
        })
        .collect();
    crate::peers::judge_catch_up_since(
        catch_up,
        me,
        &PeerStalls::new(),
        None,
        &reached,
        None,
        catch_up.marks_seen(),
        std::time::Instant::now(),
    );
}

fn armed(dir: &tempfile::TempDir, member: &Engine) -> Arc<CatchUp> {
    let catch_up = CatchUp::open(dir.path(), Duration::from_secs(120));
    catch_up.arm_replay(member.own_position_at_open(), None).unwrap();
    catch_up
}

/// A writer put back under the epoch it kept, to before its binding. W made a stage and bound it; the holder took both; W's file is put back to after the
/// stage's creation and before the binding. Before W's replay is decided, and while it is armed, the scan finds the stage unbound and
/// mints nothing. One contact brings the binding back and puts it in effect; after the settle the scan lists nothing, and neither member
/// holds an abandon or counts an orphan.
#[tokio::test]
async fn a_writer_put_back_before_its_binding_under_the_epoch_it_kept_abandons_nothing() {
    let mut r = Rolled::new(Gone::Binding);
    assert_eq!(listed(&r.b), 1, "premise: the binding is lost, so the stage is listed");
    let undecided_dir = tempfile::tempdir().unwrap();
    let undecided = CatchUp::open(undecided_dir.path(), Duration::from_secs(120));
    let asked = r.b.abandon_rechecks();
    assert_eq!(pass(&r.b, &undecided), 0, "before this run has armed its replay");
    assert_eq!(pass(&r.b, &r.catch_up), 0, "armed, and the holder has not answered");
    assert_eq!(r.b.abandon_rechecks(), asked + 2, "both passes ran, each asking under the writer");
    assert_eq!(abandons(&r.b), 0, "no abandon");

    r.dials_the_holder(REQUEST_TIMEOUT).await;
    assert!(r.answered(), "premise: the holder answered");
    assert!(serves(&r.b, STAGE), "the binding is back in effect");
    the_loop_settles(&r.catch_up, &r.b, &[&r.holder]);
    assert!(!r.catch_up.replay_armed(), "premise: the replay settled");
    assert!(r.catch_up.abandons_may_run(), "premise: the gate is open");

    assert_eq!(pass(&r.b, &r.catch_up), 0, "nothing to abandon");
    assert_eq!(listed(&r.b), 0, "the stage is bound");
    assert!(serves(&r.b, STAGE) && serves(&r.holder, STAGE), "both serve the stage");
    assert_eq!((abandons(&r.b), abandons(&r.holder)), (0, 0), "no abandon on either");
    assert_eq!((orphans(&r.b), orphans(&r.holder)), (0, 0), "no orphan on either");
}

/// The same put-back with the epoch changed. W's store is restored from a backup taken after the stage's creation; the restored
/// member opens under a new epoch, so the stage is another origin's, never listed, and the ordinary pull binds it.
#[tokio::test]
async fn with_the_epoch_changed_the_stage_is_another_origins_and_the_pull_binds_it() {
    let w_dir = tempfile::tempdir().unwrap();
    let w = Engine::open(&w_dir.path().join("kimmy.redb")).unwrap();
    w.create_collection("shop", "orders").unwrap();
    w.create_collection("shop", "items").unwrap();
    a_stage(&w, STAGE);
    let mut backup = Vec::new();
    w.backup_to(&mut backup, kimmy_storage::WalkScope::Request).unwrap();
    bind(&w, STAGE);
    let holder_dir = tempfile::tempdir().unwrap();
    let holder = Engine::open(&holder_dir.path().join("kimmy.redb")).unwrap();
    take_in_position(&holder, &whole_oplog(&w));

    let b_dir = tempfile::tempdir().unwrap();
    let path = b_dir.path().join("kimmy.redb");
    kimmy_storage::backup::restore(&path, &mut backup.as_slice()).unwrap();
    let b = Engine::open(&path).unwrap();
    assert_eq!(b.node_id(), w.node_id(), "premise: the same node");
    assert_ne!(b.epoch(), w.epoch(), "premise: the restore opened under a new epoch");
    assert!(b.get_collection("shop", STAGE).is_ok(), "premise: the stage is held");
    assert_eq!(listed(&b), 0, "the stage is another origin's");

    let marker = tempfile::tempdir().unwrap();
    let catch_up = armed(&marker, &b);
    contact(&b, &holder, Some(&catch_up), &mut PeerStalls::new(), REQUEST_TIMEOUT).await;
    assert!(serves(&b, STAGE), "the pull brought the binding");
    the_loop_settles(&catch_up, &b, &[&holder]);
    assert_eq!(pass(&b, &catch_up), 0);
    assert_eq!((abandons(&b), abandons(&holder)), (0, 0));
}

/// Nothing was lost. W stopped between its stage's creation and the binding, and no binding exists anywhere. While the
/// holder owes the replay the scan mints nothing; once it has answered and the replay has settled, exactly one abandon: in W's oplog,
/// served to the holder, the stage buried on both, and `orphan` up by one on each.
#[tokio::test]
async fn a_writer_stopped_before_its_binding_abandons_its_stage_once_after_the_replay_settles() {
    let w_dir = tempfile::tempdir().unwrap();
    let path = w_dir.path().join("kimmy.redb");
    let w = Engine::open(&path).unwrap();
    w.create_collection("shop", "orders").unwrap();
    a_stage(&w, STAGE);
    let holder_dir = tempfile::tempdir().unwrap();
    let holder = Engine::open(&holder_dir.path().join("kimmy.redb")).unwrap();
    take_in_position(&holder, &whole_oplog(&w));
    let w = with_its_file(w, &path, || {});
    let marker = tempfile::tempdir().unwrap();
    let catch_up = armed(&marker, &w);

    assert_eq!(pass(&w, &catch_up), 0, "while the holder owes the replay");
    contact(&w, &holder, Some(&catch_up), &mut PeerStalls::new(), REQUEST_TIMEOUT).await;
    assert!(catch_up.replay_answered(holder.node_id()), "premise: answered, with nothing lost");
    assert_eq!(pass(&w, &catch_up), 0, "answered and not yet settled");
    the_loop_settles(&catch_up, &w, &[&holder]);
    assert_eq!(pass(&w, &catch_up), 1, "one abandon after the settle");
    assert_eq!(pass(&w, &catch_up), 0, "and no second");
    assert_eq!(abandons(&w), 1);
    assert!(w.get_collection("shop", STAGE).is_err(), "the stage is buried on W");
    assert_eq!(orphans(&w), 1, "an orphan on W");

    contact(&holder, &w, None, &mut PeerStalls::new(), REQUEST_TIMEOUT).await;
    assert_eq!(abandons(&holder), 1, "the abandon was served to the holder");
    assert!(holder.get_collection("shop", STAGE).is_err(), "the stage is buried on the holder");
    assert_eq!(orphans(&holder), 1, "an orphan on the holder");
    assert!(serves(&w, "orders") && serves(&holder, "orders"), "both serve what they served");
}

/// W stops between the settle and the mint. The next start arms the replay again, the scan waits for it once more,
/// and mints after that settle.
#[tokio::test]
async fn a_stop_between_the_settle_and_the_mint_abandons_after_the_next_starts_settle() {
    let w_dir = tempfile::tempdir().unwrap();
    let path = w_dir.path().join("kimmy.redb");
    let w = Engine::open(&path).unwrap();
    w.create_collection("shop", "orders").unwrap();
    a_stage(&w, STAGE);
    let holder_dir = tempfile::tempdir().unwrap();
    let holder = Engine::open(&holder_dir.path().join("kimmy.redb")).unwrap();
    take_in_position(&holder, &whole_oplog(&w));
    let w = with_its_file(w, &path, || {});
    let marker = tempfile::tempdir().unwrap();
    let catch_up = armed(&marker, &w);
    contact(&w, &holder, Some(&catch_up), &mut PeerStalls::new(), REQUEST_TIMEOUT).await;
    the_loop_settles(&catch_up, &w, &[&holder]);
    assert!(catch_up.abandons_may_run(), "premise: settled, and the mint has not run");

    let w = with_its_file(w, &path, || {});
    let again = tempfile::tempdir().unwrap();
    let catch_up = armed(&again, &w);
    assert_eq!(pass(&w, &catch_up), 0, "the next start waits for its own replay");
    assert!(w.get_collection("shop", STAGE).is_ok());
    contact(&w, &holder, Some(&catch_up), &mut PeerStalls::new(), REQUEST_TIMEOUT).await;
    the_loop_settles(&catch_up, &w, &[&holder]);
    assert_eq!(pass(&w, &catch_up), 1, "and abandons after it");
    assert_eq!(abandons(&w), 1);
}

/// A stage the replay brought back. W's file is put back to before the stage's creation, which the holder holds with
/// no binding. At W's start the scan lists nothing; the replay brings the creation back, and after the settle the scan abandons it.
#[tokio::test]
async fn a_stage_the_replay_brought_back_is_abandoned_after_the_settle() {
    let w_dir = tempfile::tempdir().unwrap();
    let path = w_dir.path().join("kimmy.redb");
    let w = Engine::open(&path).unwrap();
    w.create_collection("shop", "orders").unwrap();
    w.create_collection("shop", "items").unwrap();
    put(&w, "items", 1);
    let save_dir = tempfile::tempdir().unwrap();
    let saved = save_dir.path().join("saved.redb");
    let w = with_its_file(w, &path, || {
        std::fs::copy(&path, &saved).unwrap();
    });
    let epoch = w.epoch();
    a_stage(&w, STAGE);
    let holder_dir = tempfile::tempdir().unwrap();
    let holder = Engine::open(&holder_dir.path().join("kimmy.redb")).unwrap();
    take_in_position(&holder, &whole_oplog(&w));
    // the control: a store that kept the stage lists it
    let w = with_its_file(w, &path, || {});
    assert_eq!(listed(&w), 1, "control: the stage, kept, is listed");

    let w = with_its_file(w, &path, || {
        std::fs::copy(&saved, &path).unwrap();
    });
    assert_eq!(w.epoch(), epoch, "premise: the epoch is the one the file kept");
    assert!(w.get_collection("shop", STAGE).is_err(), "premise: the stage's creation is lost");
    assert_eq!(listed(&w), 0, "at the start the scan lists nothing");
    let marker = tempfile::tempdir().unwrap();
    let catch_up = armed(&marker, &w);
    contact(&w, &holder, Some(&catch_up), &mut PeerStalls::new(), REQUEST_TIMEOUT).await;
    assert!(catch_up.replay_answered(holder.node_id()), "premise: answered");
    assert!(w.get_collection("shop", STAGE).is_ok(), "the replay brought the stage back");
    assert_eq!(listed(&w), 1, "and it is listed");
    assert_eq!(pass(&w, &catch_up), 0, "not before the settle");
    the_loop_settles(&catch_up, &w, &[&holder]);
    assert_eq!(pass(&w, &catch_up), 1, "abandoned after the settle");
    assert!(w.get_collection("shop", STAGE).is_err());
    contact(&holder, &w, None, &mut PeerStalls::new(), REQUEST_TIMEOUT).await;
    assert!(holder.get_collection("shop", STAGE).is_err(), "and on the holder");
}

/// A lost abandon does not stall the replay. W abandoned a stage; the holder holds the abandon and buried the stage;
/// W's file is put back to before the abandon. The replay brings the abandon back with no window behind it: appended, no effect, and
/// the page is answered in the one contact. After the settle the scan mints a second abandon and W buries the stage; the holder
/// appends the second and changes nothing.
#[tokio::test]
async fn a_lost_abandon_does_not_stall_the_replay_and_the_scan_mints_a_second() {
    let w_dir = tempfile::tempdir().unwrap();
    let path = w_dir.path().join("kimmy.redb");
    let w = Engine::open(&path).unwrap();
    w.create_collection("shop", "orders").unwrap();
    a_stage(&w, STAGE);
    let save_dir = tempfile::tempdir().unwrap();
    let saved = save_dir.path().join("saved.redb");
    let w = with_its_file(w, &path, || {
        std::fs::copy(&path, &saved).unwrap();
    });
    assert!(w.abandon_stage_of_this_origin("shop", STAGE, &|| true).unwrap(), "premise: abandoned");
    let holder_dir = tempfile::tempdir().unwrap();
    let holder = Engine::open(&holder_dir.path().join("kimmy.redb")).unwrap();
    take_in_position(&holder, &whole_oplog(&w));
    assert!(holder.get_collection("shop", STAGE).is_err(), "premise: the holder buried the stage");
    assert_eq!(orphans(&holder), 1);

    let w = with_its_file(w, &path, || {
        std::fs::copy(&saved, &path).unwrap();
    });
    assert!(w.get_collection("shop", STAGE).is_ok(), "premise: W holds the stage again");
    assert_eq!(abandons(&w), 0, "premise: and not the abandon");
    let marker = tempfile::tempdir().unwrap();
    let catch_up = armed(&marker, &w);
    let stalled = stalls_counted();
    contact(&w, &holder, Some(&catch_up), &mut PeerStalls::new(), REQUEST_TIMEOUT).await;
    assert!(
        catch_up.replay_answered(holder.node_id()),
        "the page that carries the abandon is answered in one contact (stalls counted since: {})",
        stalls_counted() - stalled
    );
    assert_eq!(abandons(&w), 1, "the replayed abandon is appended");
    assert!(w.get_collection("shop", STAGE).is_ok(), "and takes no effect");

    the_loop_settles(&catch_up, &w, &[&holder]);
    assert_eq!(pass(&w, &catch_up), 1, "a second abandon");
    assert_eq!(abandons(&w), 2);
    assert!(w.get_collection("shop", STAGE).is_err(), "W buries the stage");
    assert_eq!(orphans(&w), 1);

    contact(&holder, &w, None, &mut PeerStalls::new(), REQUEST_TIMEOUT).await;
    assert_eq!(abandons(&holder), 2, "the holder appends the second");
    assert_eq!(orphans(&holder), 1, "and changes nothing");
}
