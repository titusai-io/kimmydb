//! The restart scan's pass (ADR-272, decision 9): abandon the stages of this member's own origin that no binding names.
//!
//! `kimmyd` runs a pass at every wake of the abandon gate ([`crate::catchup::CatchUp::subscribe_abandon_gate`]) once the gate is open.
//! A pass leaves a stage this run made ([`kimmy_storage::Engine::stage_made_this_run`]): that is a `$out` of this process, which binds
//! or abandons it itself. A stage of an earlier run is the scan's, and so is one the replay or a pull brought back, whatever its stamp.
//! Each abandon asks again under the writer, and reads the gate there, immediately before its mint
//! ([`kimmy_storage::Engine::abandon_stage_of_this_origin`]).

use kimmy_storage::Engine;

use crate::catchup::CatchUp;

/// What one pass of the scan did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Pass {
    /// Stages it abandoned.
    pub abandoned: usize,
    /// Stages it took and could not abandon: the gate shut at the mint, or this member's own stamps are refused. They stand until a
    /// later pass, which is the caller's to schedule.
    pub left: usize,
}

/// One pass: abandon each stage of this member's current origin that an earlier run made or that was brought back here, or that a
/// `$out` of this run handed over ([`kimmy_storage::PendingBind`]'s drop), that stands here and that no binding names, while
/// `catch_up` lets abandons run. Answers how many it abandoned.
pub fn abandon_unbound_stages(engine: &Engine, catch_up: &CatchUp) -> kimmy_storage::Result<usize> {
    Ok(pass(engine, catch_up)?.abandoned)
}

/// [`abandon_unbound_stages`], and how many stages it took and could not abandon.
pub fn pass(engine: &Engine, catch_up: &CatchUp) -> kimmy_storage::Result<Pass> {
    let mut done = Pass::default();
    for stage in engine.unbound_stages_of_this_origin()? {
        if engine.stage_made_this_run(&stage.db, &stage.physical) {
            continue;
        }
        if engine.abandon_stage_of_this_origin(&stage.db, &stage.physical, &|| {
            catch_up.abandons_may_run()
        })? {
            done.abandoned += 1;
        } else {
            done.left += 1;
        }
    }
    Ok(done)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use kimmy_core::{Hlc, MergePolicy};

    use super::*;

    const DB: &str = "app";
    const STAGE: &str = "orders.__stg.a1";

    fn a_stage(e: &Engine) {
        e.create_collection(DB, "orders").unwrap();
        let deadline = Hlc::new(kimmy_storage::physical_now_ms() + 60_000, 0);
        e.create_stage(DB, STAGE, MergePolicy::Document, deadline).unwrap();
    }

    /// A stage this run made is its `$out`'s: the pass leaves it, though it is listed. At the next run it is the scan's.
    #[test]
    fn a_pass_leaves_a_stage_this_run_made_and_takes_one_an_earlier_run_made() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let gate = tempfile::tempdir().unwrap();
        let catch_up = CatchUp::open(gate.path(), Duration::from_secs(120));
        catch_up.forget_replay();
        assert!(catch_up.abandons_may_run(), "premise: the gate is open");
        let e = Engine::open(&path).unwrap();
        a_stage(&e);
        assert_eq!(e.unbound_stages_of_this_origin().unwrap().len(), 1, "premise: listed");
        assert_eq!(abandon_unbound_stages(&e, &catch_up).unwrap(), 0, "this run's stage is left");
        assert!(e.get_collection(DB, STAGE).is_ok());
        e.close().unwrap();
        let e = Engine::open(&path).unwrap();
        assert_eq!(
            abandon_unbound_stages(&e, &catch_up).unwrap(),
            1,
            "an earlier run's is abandoned"
        );
        assert!(e.get_collection(DB, STAGE).is_err(), "and buried");
        assert!(e.unbound_stages_of_this_origin().unwrap().is_empty());
    }

    /// A `$out` that ends without binding or abandoning its stage hands it to the scan: the pass takes it in the same run, with no
    /// restart, and the scan is woken to do so.
    #[test]
    fn a_pass_takes_a_stage_a_dropped_out_handed_over() {
        let dir = tempfile::tempdir().unwrap();
        let gate = tempfile::tempdir().unwrap();
        let catch_up = CatchUp::open(gate.path(), Duration::from_secs(120));
        catch_up.forget_replay();
        let e = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        e.create_collection(DB, "orders").unwrap();
        let deadline = Hlc::new(kimmy_storage::physical_now_ms() + 60_000, 0);
        let pending =
            e.begin_out_stage(DB, "orders", MergePolicy::Document, deadline, true).unwrap();
        let physical = pending.physical().to_string();
        let woken = e.subscribe_stage_orphans();
        assert_eq!(
            pass(&e, &catch_up).unwrap(),
            Pass::default(),
            "a stage in flight is its `$out`'s"
        );
        drop(pending);
        assert!(woken.has_changed().unwrap(), "the scan is woken by the hand-off");
        assert_eq!(pass(&e, &catch_up).unwrap(), Pass { abandoned: 1, left: 0 });
        assert!(e.get_collection(DB, &physical).is_err(), "and buried");
    }

    /// A stage the pass takes and cannot abandon is counted, so the caller knows to ask again.
    #[test]
    fn a_pass_behind_a_shut_gate_counts_the_stage_it_left() {
        let dir = tempfile::tempdir().unwrap();
        let gate = tempfile::tempdir().unwrap();
        let catch_up = CatchUp::open(gate.path(), Duration::from_secs(120));
        let e = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        a_stage(&e);
        e.close().unwrap();
        let e = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        assert!(!catch_up.abandons_may_run(), "premise: the replay is not decided");
        assert_eq!(pass(&e, &catch_up).unwrap(), Pass { abandoned: 0, left: 1 });
    }

    /// A shut gate abandons nothing, and the mint shows it asked under the writer.
    #[test]
    fn a_pass_behind_a_shut_gate_abandons_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let e = Engine::open(&path).unwrap();
        a_stage(&e);
        e.close().unwrap();
        let e = Engine::open(&path).unwrap();
        let gate = tempfile::tempdir().unwrap();
        let catch_up = CatchUp::open(gate.path(), Duration::from_secs(120));
        assert!(!catch_up.abandons_may_run(), "premise: the replay is not decided");
        let asked = e.abandon_rechecks();
        assert_eq!(abandon_unbound_stages(&e, &catch_up).unwrap(), 0);
        assert_eq!(e.abandon_rechecks(), asked + 1, "the mint asked, under the writer");
        assert!(e.get_collection(DB, STAGE).is_ok(), "the stage stands");
    }
}
