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
    assert_eq!(grade(&late, &[((), full.clone()), ((), full)]), Ok(()));
    assert_eq!(grade(&late, &[((), late.required.clone()), ((), late.required.clone())]), Ok(()));
}

/// Converged members hold one table: two members that each hold every head, and nothing outside the late writes, still fail when one
/// holds a record the other does not.
#[test]
fn members_whose_record_tables_differ_fail_the_grading() {
    // w1@25 and w2@30 late to the identity, both held: the head is w2
    let late = late_writes(
        IDENTITY,
        &swap(),
        &[write(IDENTITY, 1, 25, 2, true), write(IDENTITY, 1, 30, 3, true)],
    );
    let both = set(&[(1, 25, 2), (1, 30, 3)]);
    let head = set(&[(1, 30, 3)]);
    assert_eq!(late.required, head, "premise: each table holds the head");
    assert_eq!(
        grade(&late, &[((), both.clone()), ((), head.clone())]),
        Err(OracleFailure::RecordsDiffer { member: 1 })
    );
    assert_eq!(
        grade(&late, &[((), head), ((), both)]),
        Err(OracleFailure::RecordsDiffer { member: 1 })
    );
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

fn stage_created(physical: &str, hlc: u64, origin: u8, deadline: u64) -> FoldFact {
    FoldFact {
        stamp: st(hlc, origin),
        kind: FoldKind::StageCreate {
            physical: physical.into(),
            stage: StageInfo { deadline: Hlc::new(deadline, 0) },
        },
    }
}

fn fact(hlc: u64, origin: u8, kind: FoldKind) -> FoldFact {
    FoldFact { stamp: st(hlc, origin), kind }
}

/// A stage created at or below a drop of its database and bound above it: a write through the name after the binding is late, and
/// the stage's own rows, staged on either side of the drop and below the binding, are not. The identity was created at 10, the stage
/// at 40 (deadline 100), the database dropped at 50, the stage bound at 60; `W@65` is the client's write after the flip.
#[test]
fn a_stage_a_database_drop_ended_loses_the_write_above_its_binding_and_not_its_staged_rows() {
    let facts = vec![
        fact(10, 1, FoldKind::Create),
        stage_created(STAGE, 40, 1, 100),
        fact(50, 2, FoldKind::DatabaseDrop),
        fact(60, 1, FoldKind::Bind { physical: STAGE.into() }),
    ];
    let answer = kimmy_core::register_function::fold(IDENTITY, &facts);
    assert!(answer.is_late(STAGE, &st(65, 1)), "W@65 is late: {:?}", answer.superseded);
    assert!(!answer.is_late(STAGE, &st(45, 1)), "the staged row at 45 is not late");
    assert!(!answer.is_late(STAGE, &st(55, 1)), "the staged row at 55 is not late");
    let writes = vec![
        write(STAGE, 1, 45, 1, true),
        write(STAGE, 2, 55, 1, true),
        write(STAGE, 3, 65, 1, true),
    ];
    let late = late_writes(IDENTITY, &facts, &writes);
    assert_eq!(late.allowed, set(&[(3, 65, 1)]));
    assert_eq!(late.required, set(&[(3, 65, 1)]));
}

/// An ordinary creation of a swapped and dropped name, made by a member that did not know of the swap: its write is late, whether the
/// drop was the name's or its database's. The identity was created at 10, a stage at 20 and bound at 30, the name dropped at 50; the
/// creation at 60 is history and `W1@65` was written into what it made.
#[test]
fn a_write_into_an_ordinary_creation_of_a_swapped_and_dropped_name_is_late() {
    for drop in [FoldKind::Drop { database_drop: None }, FoldKind::DatabaseDrop] {
        let facts = vec![
            fact(10, 1, FoldKind::Create),
            stage_created(STAGE, 20, 1, 100),
            fact(30, 1, FoldKind::Bind { physical: STAGE.into() }),
            fact(50, 2, drop.clone()),
            fact(60, 3, FoldKind::Create),
        ];
        let answer = kimmy_core::register_function::fold(IDENTITY, &facts);
        assert!(answer.is_late(IDENTITY, &st(65, 3)), "{drop:?}: W1 is late");
        let late = late_writes(IDENTITY, &facts, &[write(IDENTITY, 1, 65, 3, true)]);
        assert_eq!(late.required, set(&[(1, 65, 3)]), "{drop:?}");
    }
}

/// A stage's own row stamped below its binding is not late, though an event naming another physical lies between the stage's creation
/// and the row: the stage is born at its binding. A write to the identity at the same `hlc`, in the same run, is late.
#[test]
fn a_stages_row_below_its_binding_is_not_late_and_a_write_to_the_old_physical_beside_it_is() {
    let other = "L.__stg.b";
    let facts = vec![
        stage_created(STAGE, 20, 1, 100),
        stage_created(other, 22, 2, 100),
        fact(25, 2, FoldKind::Bind { physical: other.into() }),
        fact(40, 1, FoldKind::Bind { physical: STAGE.into() }),
    ];
    let writes = vec![write(STAGE, 1, 30, 1, true), write(IDENTITY, 1, 30, 3, true)];
    let late = late_writes(IDENTITY, &facts, &writes);
    assert_eq!(late.allowed, set(&[(1, 30, 3)]));
    assert_eq!(late.required, set(&[(1, 30, 3)]));
}

#[test]
fn a_window_keeps_one_cell_of_each_write_before_a_second_of_any_in_whatever_order() {
    use kimmy_core::out_loss_oracle::{outranked, window};
    // (write, place): the places of a write are its cells in order, the whole document first
    let cells = [(5u64, 2u8), (9, 1), (7, 0), (9, 0), (2, 2), (9, 2), (5, 0)];
    let top: BTreeSet<_> = window(&cells, 4);
    assert_eq!(
        top,
        BTreeSet::from([(9, 0), (7, 0), (5, 0), (2, 2)]),
        "the first cell of each of the newest writes: a write's places count among the cells that reached it, so `(2, 2)` is its first"
    );
    let mut backwards = cells;
    backwards.reverse();
    assert_eq!(window(&backwards, 4), top, "the order the records reached it in changes nothing");
    assert_eq!(window(&cells, 9).len(), 7, "fewer than `k` cells are all held");
    assert_eq!(window(&[(1u64, 1u8), (1, 1)], 4).len(), 1, "a cell that reached it twice is one");
    // a write's places are counted among the cells that reached the window: a cell that was the third is the second without the second
    assert!(window(&[(9u64, 0u8), (9, 5), (8, 0)], 3).contains(&(9, 5)));
    assert_eq!(
        window(&[(9u64, 0u8), (9, 5), (8, 0), (7, 0)], 3),
        BTreeSet::from([(9, 0), (8, 0), (7, 0)])
    );
    // a cell is out of the window exactly when the window of all of them leaves it out
    for cell in cells {
        assert_eq!(!top.contains(&cell), outranked(&cell, &cells, 4), "{cell:?}");
    }
    let twice = [(9u64, 0u8), (9, 0), (8, 0), (7, 0)];
    assert!(
        !outranked(&(2, 2), &twice, 4),
        "three distinct cells ahead: a window of four keeps it"
    );
    assert!(outranked(&(2, 2), &twice, 3), "and three is enough for a window of three");
}
