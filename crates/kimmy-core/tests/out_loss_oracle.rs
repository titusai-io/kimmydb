//! The oracle that grades a swap's loss records: `kimmy_core::out_loss_oracle`. Lateness comes from the test's own writes and register
//! facts and never from what a member holds; an oracle with no head fails; the members must have converged before a record is read.

use std::collections::BTreeSet;

use kimmy_core::out_loss_oracle::{LateKey, OracleFailure, OracleWrite, grade, late_writes};
use kimmy_core::register_function::{FoldFact, FoldKind};
use kimmy_core::{Epoch, Hlc, NodeId, StageInfo, Stamp};

const IDENTITY: &str = "L";
const STAGE: &str = "L.__stg.a";

fn st(hlc: u64, origin: u8) -> Stamp {
    Stamp::new(Hlc::new(hlc, 0), NodeId::from_bytes([origin; 16]), Epoch::ZERO)
}

/// A stage created at 10 by origin 1 and bound by it at 20: the identity is superseded at 20.
fn swap() -> Vec<FoldFact> {
    vec![
        FoldFact {
            stamp: st(10, 1),
            kind: FoldKind::StageCreate {
                physical: STAGE.into(),
                stage: StageInfo { deadline: Hlc::new(1_000, 0) },
            },
        },
        FoldFact { stamp: st(20, 1), kind: FoldKind::Bind { physical: STAGE.into() } },
    ]
}

fn write(physical: &str, key: u32, hlc: u64, origin: u8, held: bool) -> OracleWrite<u32> {
    OracleWrite { physical: physical.into(), key, stamp: st(hlc, origin), held }
}

/// The writes of the scenario every grading row below uses: to the identity at 15 (below the binding, not late), at 25, 30 and 35
/// (late; the one at 35 is held by no live member), a staging write to the stage at 12 (below its binding, not late), and one write of
/// another document at 40.
fn writes() -> Vec<OracleWrite<u32>> {
    vec![
        write(IDENTITY, 1, 15, 2, true),
        write(IDENTITY, 1, 25, 2, true),
        write(IDENTITY, 1, 30, 3, true),
        write(IDENTITY, 1, 35, 2, false),
        write(STAGE, 1, 12, 1, true),
        write(IDENTITY, 2, 40, 3, true),
    ]
}

fn set(keys: &[(u32, u64, u8)]) -> BTreeSet<LateKey<u32>> {
    keys.iter().map(|&(key, hlc, origin)| (key, st(hlc, origin))).collect()
}

#[test]
fn the_late_writes_are_the_ones_the_register_supersedes_and_a_head_is_the_newest_held() {
    let late = late_writes(IDENTITY, &swap(), &writes());
    assert_eq!(late.allowed, set(&[(1, 25, 2), (1, 30, 3), (1, 35, 2), (2, 40, 3)]));
    assert_eq!(late.held, set(&[(1, 25, 2), (1, 30, 3), (2, 40, 3)]));
    // the write at 35 is the newest of document 1, but no live member holds it: the head is the newest one held
    assert_eq!(late.required, set(&[(1, 30, 3), (2, 40, 3)]));
}

#[test]
fn a_document_lost_in_two_physicals_has_a_head_in_each() {
    // a second stage, created at 22 and bound at 50: the first stage is superseded at 50
    let mut facts = swap();
    facts.push(FoldFact {
        stamp: st(22, 1),
        kind: FoldKind::StageCreate {
            physical: "L.__stg.b".into(),
            stage: StageInfo { deadline: Hlc::new(1_000, 0) },
        },
    });
    facts
        .push(FoldFact { stamp: st(50, 1), kind: FoldKind::Bind { physical: "L.__stg.b".into() } });
    let writes = vec![
        write(IDENTITY, 1, 25, 2, true),
        write(STAGE, 1, 45, 2, true),
        write(STAGE, 1, 55, 2, true),
        write(STAGE, 1, 60, 3, true),
    ];
    let late = late_writes(IDENTITY, &facts, &writes);
    assert_eq!(late.allowed, set(&[(1, 25, 2), (1, 55, 2), (1, 60, 3)]));
    assert_eq!(late.required, set(&[(1, 25, 2), (1, 60, 3)]));
}

#[test]
fn an_oracle_that_requires_no_head_fails_the_grading() {
    // no binding: nothing is late, so nothing is required, and any product would pass
    let late = late_writes(IDENTITY, &swap()[..1], &writes());
    assert!(late.required.is_empty() && late.allowed.is_empty());
    let members = vec![((), BTreeSet::new())];
    assert_eq!(grade(&late, &members), Err(OracleFailure::NothingRequired));
}

#[test]
fn members_that_have_not_converged_are_not_graded() {
    let late = late_writes(IDENTITY, &swap(), &writes());
    let heads = late.required.clone();
    let members = vec![("a", heads.clone()), ("a", heads.clone()), ("b", heads)];
    assert_eq!(grade(&late, &members), Err(OracleFailure::NotConverged { member: 2 }));
    assert_eq!(grade::<u32, ()>(&late, &[]), Err(OracleFailure::NoMember));
}

#[test]
fn every_member_holds_every_head_and_nothing_outside_the_late_writes() {
    let late = late_writes(IDENTITY, &swap(), &writes());
    // a record of a late write that is not a head, and one of a write held by no live member, are both allowed
    let full = set(&[(1, 25, 2), (1, 30, 3), (1, 35, 2), (2, 40, 3)]);
    assert_eq!(grade(&late, &[((), late.required.clone()), ((), full)]), Ok(()));
}

/// The oracle is graded from the test's writes and never from what the members hold: members that hold no record at all fail on a
/// head, and members that agree on a record of a write that is not late fail on it.
#[test]
fn the_grading_reads_lateness_from_the_writes_and_not_from_the_records() {
    let late = late_writes(IDENTITY, &swap(), &writes());
    let none = vec![((), BTreeSet::new()), ((), BTreeSet::new())];
    assert_eq!(
        grade(&late, &none),
        Err(OracleFailure::HeadMissing { member: 0, missing: (1, st(30, 3)) })
    );
    let mut wrong = late.required.clone();
    wrong.insert((1, st(15, 2)));
    let agreeing = vec![((), wrong.clone()), ((), wrong)];
    assert_eq!(
        grade(&late, &agreeing),
        Err(OracleFailure::NotAllowed { member: 0, record: (1, st(15, 2)) })
    );
}
