//! The restart scan's pass (ADR-272, decision 9): abandon the stages of this member's own origin that no binding names.
//!
//! `kimmyd` runs a pass at every wake of the abandon gate ([`crate::catchup::CatchUp::subscribe_abandon_gate`]) once the gate is open.
//! A pass leaves a stage this run made ([`kimmy_storage::Engine::stage_made_this_run`]): that is a `$out` of this process, which binds
//! or abandons it itself. A stage of an earlier run is the scan's, and so is one the replay or a pull brought back, whatever its stamp.
//! Each abandon asks again under the writer, and reads the gate there, immediately before its mint
//! ([`kimmy_storage::Engine::abandon_stage_of_this_origin`]).

use kimmy_storage::Engine;

use crate::catchup::CatchUp;

/// One pass: abandon each stage of this member's current origin that an earlier run made or that was brought back here, that stands
/// here and that no binding names, while `catch_up` lets abandons run. Answers how many it abandoned.
pub fn abandon_unbound_stages(engine: &Engine, catch_up: &CatchUp) -> kimmy_storage::Result<usize> {
    let mut abandoned = 0;
    for stage in engine.unbound_stages_of_this_origin()? {
        if engine.stage_made_this_run(&stage.db, &stage.physical) {
            continue;
        }
        if engine.abandon_stage_of_this_origin(&stage.db, &stage.physical, &|| {
            catch_up.abandons_may_run()
        })? {
            abandoned += 1;
        }
    }
    Ok(abandoned)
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
