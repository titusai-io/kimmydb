//! Spent lives (ADR-321, [`super::spent`]): what a member that drops them shows is what a member that keeps them
//! shows, in every order of joins, beside members that keep them, and across floors, rewinds, snapshots and a
//! retention that ends between two states.
//!
//! [`run`] makes states as a cluster makes them: by writers and by joins, and never by hand. The same operations run
//! once with every member keeping its spent lives, which is what every release before 0.76.0 does, and once with
//! members that drop them, all or some or now and then. The two runs are compared state by state.

use std::collections::BTreeMap;

use super::hand_built::{self, BUILDERS, Mode};
use super::prop_tests::{Rng, fl, opts, p};
use super::*;
use crate::hlc::Hlc;
use crate::ids::NodeId;

fn wid(member: usize, epoch: u64) -> WriterId {
    WriterId { node: NodeId::from_bytes([b'A' + member as u8; 16]), epoch: Epoch::from_u64(epoch) }
}

fn keeps(ret: u64) -> JoinOptions {
    opts(ret)
}

fn drops(ret: u64) -> JoinOptions {
    opts(ret).with_spent_lives_dropped(true)
}

/// The state without its spent lives: what a member that keeps them and one that drops them agree on.
fn thin(state: &MergeState, o: &JoinOptions) -> MergeState {
    let mut state = state.clone();
    state.drop_spent_lives(&o.clone().with_spent_lives_dropped(true));
    state
}

/// Which members drop spent lives.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Who {
    None,
    All,
    /// Members are of one kind or the other for the whole run.
    Some,
    /// Members change at random steps: a rolling upgrade, and going back.
    Changing,
}

/// A state a member held, with the floor it knew.
#[derive(Clone)]
struct Held {
    state: MergeState,
    floor: Option<Hlc>,
}

struct Run {
    /// Every state, by member, in the order they were held.
    states: Vec<Vec<Held>>,
    members: Vec<Writer>,
    /// What happened: rewinds, snapshots, floors, joins of an old state.
    seen: [usize; 4],
}

fn learn(member: &mut Writer, known: &mut Option<Hlc>, floor: Option<Hlc>) {
    if floor > *known {
        *known = floor;
        let floor = floor.unwrap();
        member.clock = member.clock.max(floor);
        member.state.drop_at_or_below(floor);
        if member.state.is_bare() {
            member.state = MergeState::default();
        }
    }
}

/// `steps` operations on four members, most of them inserts and deletes. The random numbers do not depend on `who`.
fn run(seed: u64, steps: usize, ret: u64, who: Who) -> Run {
    run_as(seed, steps, ret, who, &drops(ret))
}

/// [`run`], with `drops` the options of the members that drop spent lives.
fn run_as(seed: u64, steps: usize, ret: u64, who: Who, drops: &JoinOptions) -> Run {
    const MEMBERS: usize = 4;
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut kind = Rng(seed.wrapping_mul(0xD6E8_FEB8_6659_FD93) | 1);
    let mut members: Vec<Writer> = (0..MEMBERS)
        .map(|m| {
            let on = match who {
                Who::None => false,
                Who::All => true,
                Who::Some => (m + seed as usize).is_multiple_of(2),
                Who::Changing => kind.below(2) == 0,
            };
            Writer::new(wid(m, 0), if on { drops.clone() } else { keeps(ret) })
        })
        .collect();
    let mut floors: Vec<Option<Hlc>> = vec![None; MEMBERS];
    let mut epochs = [0u64; MEMBERS];
    // the writes of all members, each with the state it left: what an oplog holds
    let mut log: Vec<(MStamp, MergeState)> = Vec::new();
    let mut states: Vec<Vec<Held>> = vec![Vec::new(); MEMBERS];
    let mut seen = [0; 4];
    for step in 0..steps {
        let m = rng.below(MEMBERS);
        if who == Who::Changing && kind.below(6) == 0 {
            members[m].opts = if kind.below(2) == 0 { drops.clone() } else { keeps(ret) };
        }
        let skew = *rng.pick(&[0, 0, 0, 4]);
        let other = (m + 1 + rng.below(MEMBERS - 1)) % MEMBERS;
        match rng.below(100) {
            // a state of another member, as it is now or as it was
            0..35 => {
                let mut from = Held { state: members[other].state.clone(), floor: floors[other] };
                if rng.below(4) == 0 && !states[other].is_empty() {
                    from = states[other][rng.below(states[other].len())].clone();
                    seen[3] += 1;
                }
                learn(&mut members[m], &mut floors[m], from.floor);
                if let Some(floor) = floors[m] {
                    from.state.drop_at_or_below(floor);
                }
                members[m].receive(&from.state);
            }
            // a loss record on its own
            35..38 => {
                let losses: Vec<_> = members[other].state.losses.clone().into_iter().collect();
                if !losses.is_empty() && !members[m].state.is_bare() {
                    let (key, value) = losses[rng.below(losses.len())].clone();
                    if floors[m].is_none_or(|floor| key.stamp.hlc > floor) {
                        members[m].receive_loss(key, value);
                    }
                }
            }
            // the collection is dropped and made again
            38 => {
                let floor = members[m].tick(skew).hlc;
                learn(&mut members[m], &mut floors[m], Some(floor));
                seen[2] += 1;
            }
            // a rewind, or a restored backup: the state of a time before, under a new identity
            39 | 40 => {
                let state = &members[m].state;
                let held: Vec<&(MStamp, MergeState)> = log
                    .iter()
                    .filter(|(at, _)| state.vv.get(&at.writer).is_some_and(|seen| *seen >= at.hlc))
                    .collect();
                if !held.is_empty() {
                    let until = held[rng.below(held.len())].0.hlc;
                    let entries = held.iter().map(|(at, state)| (*at, StateAtEntry::Meta(state)));
                    let state = state_at(entries, until, floors[m], &members[m].opts);
                    epochs[m] += 1;
                    let clock = members[m].clock;
                    members[m] =
                        Writer::from_state(wid(m, epochs[m]), state, members[m].opts.clone());
                    members[m].clock = clock;
                    seen[0] += 1;
                }
            }
            // a new member, by a snapshot of another
            41 | 42 => {
                epochs[m] += 1;
                floors[m] = floors[other];
                members[m] = Writer::from_state(
                    wid(m, epochs[m]),
                    members[other].state.clone(),
                    members[m].opts.clone(),
                );
                members[m].clock = members[other].clock;
                seen[1] += 1;
            }
            _ => {
                let w = &mut members[m];
                let v = Value::Int64(step as i64);
                let done = match rng.below(12) {
                    0..=3 => w.insert(&fl(&[("x", v), ("n", Value::String("s".into()))]), skew),
                    4 => w.upsert_inc(&p("x"), 3, skew),
                    5 => w
                        .upsert_soi(&fl(&[("y", v.clone())]), &p("x"), 2, &fl(&[("n", v)]), skew)
                        .map(|(_, second)| second),
                    6 => w.write_set(&p("x"), v, skew),
                    7 => w.write_inc(&p("x"), 5, skew),
                    _ => w.write_delete(skew),
                };
                if let Some(done) = done {
                    log.push((done.stamp, w.state.clone()));
                }
            }
        }
        states[m].push(Held { state: members[m].state.clone(), floor: floors[m] });
    }
    Run { states, members, seen }
}

/// How many seeds a test runs: `n`, or `n` times `KIMMY_SPENT_TIMES` for a long run.
fn seeds(n: u64) -> std::ops::Range<u64> {
    let times = std::env::var("KIMMY_SPENT_TIMES").ok().and_then(|v| v.parse().ok()).unwrap_or(1);
    0..n * times
}

const RETENTIONS: [u64; 6] = [1_000_000_000, 40, 20, 10, 6, 4];

/// Every state of a run in which members drop spent lives is, but for those lives, the state of the run in which none
/// does: the same document, cells, deletes, version vector and loss records.
#[test]
fn a_member_that_drops_spent_lives_holds_what_one_that_keeps_them_holds() {
    for ret in RETENTIONS {
        let o = keeps(ret);
        let (mut shorter, mut seen) = (0, [0; 4]);
        for seed in seeds(40) {
            let kept = run(seed, 80, ret, Who::None);
            for who in [Who::All, Who::Some, Who::Changing] {
                let got = run(seed, 80, ret, who);
                for (a, b) in kept.states.iter().flatten().zip(got.states.iter().flatten()) {
                    let what = || format!("retention {ret}, seed {seed}, {who:?}");
                    assert_eq!(a.state.visible(&o), b.state.visible(&o), "{}", what());
                    assert_eq!(a.state.losses, b.state.losses, "{}", what());
                    assert!(thin(&a.state, &o) == thin(&b.state, &o), "{}", what());
                    assert_eq!(b.state.check_decoded(), Ok(()), "{}", what());
                    shorter += usize::from(a.state.lives.len() > b.state.lives.len());
                }
                (0..4).for_each(|k| seen[k] += got.seen[k]);
            }
        }
        eprintln!(
            "retention {ret}: {shorter} shorter states; rewinds, snapshots, floors, old states: {seen:?}"
        );
        assert!(seen.iter().all(|n| *n > 40), "{seen:?}");
        assert!(shorter > 100, "retention {ret}: {shorter}");
    }
}

/// What a join that drops spent lives relies on, and no state by itself shows: a state that has seen a life and does
/// not list it holds the delete that ended it and a later life, or the life is below its horizon or its floor.
fn accounts_for(a: &Held, life: &MStamp, made: &Life, ret: u64) -> bool {
    let state = &a.state;
    state.lives.contains_key(life)
        || state.vv.get(&life.writer).is_none_or(|seen| *seen < life.hlc)
        || a.floor.is_some_and(|floor| life.hlc <= floor)
        || life.hlc < state.horizon(&keeps(ret))
        || (state.has_spent(life)
            && state.deletes.keys().any(|d| d.hlc >= life.hlc && !made.seen.contains(d)))
}

/// The states of writers and joins have the property of [`accounts_for`], and the join has its laws on them. Any tree
/// of joins gives what the same tree of joins gives where no member drops anything, but for the spent lives, so an
/// order of arrival that did not matter to a document or its loss records before does not matter to them now.
///
/// Which dead lives are listed can depend on the order after the collection was dropped and made again, and only then:
/// one state has lost a life and the delete of it to the floor, another still has the life with a cell written after
/// the drop, and a third holds a later delete. Whether that delete is read beside the first state or the second decides
/// whether the life goes. The members then hold states that differ in a dead life, and the next exchange between them
/// ends it.
#[test]
fn the_join_laws_hold_on_every_state_that_writers_and_joins_make() {
    for ret in RETENTIONS {
        let (off, on) = (keeps(ret), drops(ret));
        let (mut triples, mut kept_differ, mut differ) = (0, 0, 0);
        // the order shows only where some drop: with no floor in the three states, and with one
        let mut only_here = [0, 0];
        for seed in seeds(20) {
            let kept: Vec<Held> =
                run(seed, 60, ret, Who::None).states.into_iter().flatten().collect();
            for who in [Who::All, Who::Some, Who::Changing] {
                let pool: Vec<Held> =
                    run(seed, 60, ret, who).states.into_iter().flatten().collect();
                let mut rng = Rng(seed ^ 0x5151 | 1);
                for _ in 0..40 {
                    let at = [0; 3].map(|_: i32| rng.below(pool.len()));
                    for (x, y) in [(0, 1), (1, 2), (2, 0)] {
                        for (life, made) in &pool[at[y]].state.lives {
                            assert!(
                                accounts_for(&pool[at[x]], life, made, ret),
                                "retention {ret}, seed {seed}, {who:?}: a state has seen {life:?}, does not list it and does not say why"
                            );
                        }
                    }
                    // a member floors what comes in, so the states of one tree stand over one floor
                    let floor = at.iter().filter_map(|k| pool[*k].floor).max();
                    let floored = |from: &[Held], k: usize| {
                        let mut state = from[at[k]].state.clone();
                        if let Some(floor) = floor {
                            state.drop_at_or_below(floor);
                        }
                        state
                    };
                    let trees = |from: &[Held], o: &JoinOptions| {
                        let [a, b, c] = [0, 1, 2].map(|k| floored(from, k));
                        let j = |x: &MergeState, y: &MergeState| join(x, y, o).0;
                        let ab = j(&a, &b);
                        assert!(ab == j(&b, &a), "commutative");
                        assert!(j(&ab, &b) == ab && j(&a, &ab) == ab, "absorbing");
                        assert!(j(&ab, &ab) == ab, "idempotent");
                        (j(&ab, &c), j(&a, &j(&b, &c)))
                    };
                    let (l0, r0) = trees(&kept, &off);
                    let (l, r) = trees(&pool, &on);
                    // a member that keeps them, given the shorter states
                    let (l1, r1) = trees(&pool, &off);
                    for (new, old) in [(&l, &l0), (&r, &r0), (&l1, &l0), (&r1, &r0)] {
                        assert!(
                            thin(new, &off) == thin(old, &off),
                            "retention {ret}, seed {seed}, {who:?}"
                        );
                        assert_eq!(new.visible(&on), old.visible(&off));
                    }
                    let same = |a: &MergeState, b: &MergeState| {
                        let bare = |s: &MergeState| {
                            let mut s = s.clone();
                            s.losses.clear();
                            s
                        };
                        bare(a) == bare(b)
                    };
                    triples += 1;
                    kept_differ += usize::from(!same(&l0, &r0));
                    differ += usize::from(!same(&l, &r));
                    if !same(&l, &r) && same(&l0, &r0) {
                        only_here[usize::from(floor.is_some())] += 1;
                        // the two list other dead lives and agree on the rest (above), and one exchange ends it
                        let (both, back) = (join(&l, &r, &on).0, join(&r, &l, &on).0);
                        assert!(both == back, "retention {ret}, seed {seed}, {who:?}");
                    }
                }
            }
        }
        eprintln!(
            "retention {ret}: of {triples} triples the order of the joins shows in {kept_differ} where all keep, {differ} where some drop, {only_here:?} only there (with no floor, with one)"
        );
        assert_eq!(only_here[0], 0, "retention {ret}: with no floor the order does not show");
    }
}

/// Members that drop spent lives come to equal states when each has had the state of every other, whatever they were
/// before; so do members that keep them beside shorter states, and the two kinds then show one document.
#[test]
fn members_are_not_kept_apart() {
    for ret in RETENTIONS {
        let (mut runs, mut standing, mut hashes_differ) = (0, 0, 0);
        for seed in seeds(40) {
            let got = run(seed, 80, ret, Who::Changing);
            let floor = got.states.iter().filter_map(|s| s.last().and_then(|h| h.floor)).max();
            let settle = |kinds: [bool; 4]| {
                let mut ws: Vec<Writer> = got
                    .members
                    .iter()
                    .zip(kinds)
                    .map(|(w, on)| {
                        let mut state = w.state.clone();
                        if let Some(floor) = floor {
                            state.drop_at_or_below(floor);
                        }
                        Writer::from_state(w.id, state, if on { drops(ret) } else { keeps(ret) })
                    })
                    .collect();
                for _ in 0..2 {
                    for m in 0..4 {
                        for other in 0..4 {
                            let state = ws[other].state.clone();
                            ws[m].receive(&state);
                        }
                    }
                }
                ws
            };
            let (new, old) = (settle([true; 4]), settle([false; 4]));
            for ws in [&new, &old] {
                assert!(ws.iter().all(|w| w.state == ws[0].state), "retention {ret}, seed {seed}");
            }
            assert!(thin(&new[0].state, &keeps(ret)) == thin(&old[0].state, &keeps(ret)));
            let mixed = settle([true, false, true, false]);
            assert!(mixed[0].state == mixed[2].state && mixed[1].state == mixed[3].state);
            assert_eq!(mixed[0].visible(), mixed[1].visible());
            assert!(thin(&mixed[1].state, &keeps(ret)) == thin(&new[0].state, &keeps(ret)));
            runs += 1;
            if mixed[0].visible().is_some() {
                standing += 1;
                hashes_differ +=
                    usize::from(mixed[0].state.loss_free_hash() != mixed[1].state.loss_free_hash());
            }
        }
        // why members drop spent lives together or not at all: beside one that keeps them the hashes stay apart
        eprintln!(
            "retention {ret}: {runs} clusters settled; of {standing} with a document {hashes_differ} differ by hash between a member that drops and one that keeps"
        );
    }
}

/// The premise of the rule: a delete at or above a life is one the life had not seen.
#[test]
fn no_life_has_seen_a_delete_at_or_above_itself() {
    for seed in seeds(40) {
        for held in run(seed, 80, 20, Who::Changing).states.iter().flatten() {
            for (life, made) in &held.state.lives {
                assert!(made.seen.iter().all(|delete| delete.hlc < life.hlc), "seed {seed}");
            }
        }
    }
}

fn rounds(w: &mut Writer, n: usize) {
    for _ in 0..n {
        w.insert(&fl(&[("x", Value::Int64(1))]), 0).unwrap();
        w.write_delete(0).unwrap();
    }
}

/// A document made and deleted 600 times is some kilobytes, and grows with the rounds and not with their square.
#[test]
fn a_document_made_and_deleted_over_and_over_grows_with_the_rounds() {
    let mut sizes = BTreeMap::new();
    for n in [100, 300, 600] {
        for (kind, o) in [("keeps", keeps(1_000_000_000)), ("drops", drops(1_000_000_000))] {
            let mut w = Writer::new(wid(0, 0), o);
            rounds(&mut w, n);
            assert_eq!(w.state.lives.len(), if kind == "keeps" { n } else { 1 });
            assert_eq!(w.state.deletes.len(), n);
            sizes.insert((kind, n), w.state.encode_compact().len());
        }
    }
    eprintln!("{sizes:?}");
    assert!(sizes[&("keeps", 600)] > 1_900_000, "premise: {sizes:?}");
    assert!(sizes[&("drops", 600)] < 25_000, "{sizes:?}");
    assert!(sizes[&("drops", 600)] < 7 * sizes[&("drops", 100)], "{sizes:?}");
}

/// A document that grew before shrinks at its next write, whoever makes it and whether it stands or not; and members
/// that hold the long form take the short one over.
#[test]
fn a_document_that_has_grown_shrinks_at_its_next_write() {
    let ret = 1_000_000_000;
    let mut old = Writer::new(wid(0, 0), keeps(ret));
    rounds(&mut old, 600);
    let gone = old.state.clone();
    old.insert(&fl(&[("x", Value::Int64(7))]), 0).unwrap();
    let standing = old.state.clone();
    let mut left = Vec::new();
    for (state, write) in [(&gone, 0), (&standing, 1), (&standing, 2)] {
        let mut w = Writer::from_state(wid(1, 0), state.clone(), drops(ret));
        match write {
            0 => w.insert(&fl(&[("x", Value::Int64(8))]), 0).map(|_| ()),
            1 => w.write_set(&p("x"), Value::Int64(9), 0).map(|_| ()),
            _ => w.write_delete(0).map(|_| ()),
        }
        .unwrap();
        assert_eq!(w.state.lives.len(), 1, "write {write}");
        assert_eq!(w.state.deletes.len(), 600 + usize::from(write == 2));
        // the member that made the long form, once it drops spent lives, and one that is not there yet
        let mut long = Writer::from_state(wid(0, 0), state.clone(), drops(ret));
        long.receive(&w.state);
        assert!(long.state == w.state, "write {write}");
        let mut keeping = Writer::from_state(wid(0, 0), state.clone(), keeps(ret));
        keeping.receive(&w.state);
        assert_eq!(keeping.visible(), w.visible());
        assert_eq!(keeping.state.lives.len(), 600 + 1, "write {write}");
        left.push(w.state.encode_compact().len());
    }
    eprintln!("{} bytes before, {left:?} after", standing.encode_compact().len());
}

/// Why the deletes stay. A member that keeps every delete reads a life that does not name one of them as killed by
/// it, so a writer that dropped an old delete would lose its next insert there, and then everywhere.
#[test]
fn a_life_that_does_not_name_a_delete_is_lost_where_the_delete_is_held() {
    let o = keeps(1_000_000_000);
    let mut old = Writer::new(wid(0, 0), o.clone());
    rounds(&mut old, 1);
    let mut short = Writer::from_state(wid(1, 0), old.state.clone(), o);
    rounds(&mut short, 1);
    let first = *short.state.deletes.keys().next().unwrap();
    short.state.deletes.remove(&first);
    short.insert(&fl(&[("x", Value::Int64(3))]), 0).unwrap();
    assert!(short.visible().is_some());
    old.receive(&short.state);
    assert_eq!(old.visible(), None);
    // what a writer that drops spent lives makes names them all
    let mut w = Writer::new(wid(2, 0), drops(1_000_000_000));
    rounds(&mut w, 5);
    w.insert(&fl(&[("x", Value::Int64(1))]), 0).unwrap();
    let newest = w.state.lives.values().next_back().unwrap();
    assert!(newest.seen.iter().eq(w.state.deletes.keys()));
}

/// What a tombstone lists is what it ended, until the document is made again: the readers of a tombstone need it.
#[test]
fn a_tombstone_lists_the_lives_it_ended() {
    let mut w = Writer::new(wid(0, 0), drops(1_000_000_000));
    rounds(&mut w, 3);
    let last = *w.state.dead.last().unwrap();
    assert_eq!(w.state.lives.keys().copied().collect::<Vec<_>>(), [last]);
    assert!(!w.state.has_spent(&last));
    w.insert(&fl(&[("x", Value::Int64(1))]), 0).unwrap();
    assert!(!w.state.lives.contains_key(&last) && w.state.has_spent(&last));
}

/// [`MergeState::has_spent`] says it of a life the state has seen and dropped, and of no other.
#[test]
fn a_life_the_state_has_not_seen_is_not_a_spent_one() {
    let mut w = Writer::new(wid(0, 0), drops(1_000_000_000));
    w.insert(&fl(&[("x", Value::Int64(1))]), 0).unwrap();
    let first = *w.state.lives.keys().next().unwrap();
    w.write_delete(0).unwrap();
    rounds(&mut w, 2);
    assert!(w.state.has_spent(&first));
    let unheard = MStamp { writer: wid(3, 0), ..first };
    assert!(!w.state.has_spent(&unheard), "another writer's life");
    let newer = MStamp { hlc: Hlc::new(first.hlc.wall_ms + 1_000, 0), ..first };
    assert!(!w.state.has_spent(&newer), "a life above the vector");
}

/// The twin of `join_laws_on_hand_built_shapes` with spent lives dropped, on states no writer makes. The join is
/// commutative and idempotent, and gives for every tree of joins what the same tree gives where spent lives are kept,
/// but for those lives. Which of them are listed depends on the order of the joins only where the states lack one of
/// two properties that every state of a cluster has: a state that has seen a life and does not list it holds what
/// accounts for it ([`accounts_for`], asserted in `the_join_laws_hold_on_every_state_that_writers_and_joins_make`), and
/// no life has seen a delete at or above itself (`no_life_has_seen_a_delete_at_or_above_itself`).
///
/// The second one alone makes the join absorb its own result. Say each side drops the life by which the other knows
/// that the document was made again, `m` of the one and `n` of the other. Then `m` is not above the newest delete `n`
/// has seen, and `n` not above the newest `m` has seen. If both are above all they have seen, `m < n < m`.
#[test]
fn join_laws_on_hand_built_shapes_with_spent_lives_dropped() {
    for ret in [1_000_000_000, 40, 10, 4] {
        let (off, on) = (keeps(ret), drops(ret));
        let mut rng = Rng(0x4841_4E44_4255_494C ^ ret);
        let (mut triples, mut accounted, mut dropped, mut differ) = (0, 0, 0, 0);
        let (mut not_absorbed, mut other_lives) = (0, 0);
        for builder in 0..BUILDERS.len() {
            for _ in seeds(8) {
                let mut pool = Vec::new();
                for _ in 0..3 {
                    let case = hand_built::case(&mut rng, Mode::Closed, builder, ret);
                    for state in [case.s, case.t] {
                        pool.push(join(&state, &MergeState::default(), &off).0);
                    }
                }
                for _ in 0..12 {
                    let [a, b, c] = [0; 3].map(|_: i32| &pool[rng.below(6)]);
                    let honest = |x: &MergeState| {
                        x.lives.iter().all(|(l, v)| v.seen.iter().all(|d| d.hlc < l.hlc))
                    };
                    let mut trees = |o: &JoinOptions| {
                        let j = |x: &MergeState, y: &MergeState| join(x, y, o).0;
                        let ab = j(a, b);
                        assert!(ab == j(b, a), "commutative");
                        if j(&ab, b) != ab || j(a, &ab) != ab {
                            assert!(
                                o.drops_spent_lives() && !(honest(a) && honest(b)),
                                "retention {ret}: absorbing:\n{a:#?}\n{b:#?}\n{ab:#?}"
                            );
                            not_absorbed += 1;
                        }
                        assert!(j(&ab, &ab) == ab && j(a, a) == *a, "idempotent");
                        (j(&ab, c), j(a, &j(b, c)))
                    };
                    let ((l0, r0), (l, r)) = (trees(&off), trees(&on));
                    let honest = [a, b, c].into_iter().all(honest);
                    for (new, old) in [(&l, &l0), (&r, &r0)] {
                        // the cells, the deletes, the vector and the records, on any states
                        let rest = |s: &MergeState| {
                            let mut s = s.clone();
                            s.lives.retain(|l, _| !s.dead.contains(l));
                            s.dead.clear();
                            s
                        };
                        assert!(
                            rest(new) == rest(old),
                            "retention {ret}, honest {honest}: more than the dead lives:\n{a:#?}\n{b:#?}\n{c:#?}\n{new:#?}\n{old:#?}"
                        );
                        // and which dead lives are not spent
                        if thin(new, &off) != thin(old, &off) {
                            assert!(
                                !honest,
                                "retention {ret}: dead lives:\n{a:#?}\n{b:#?}\n{c:#?}\n{new:#?}\n{old:#?}"
                            );
                            other_lives += 1;
                        }
                    }
                    assert_eq!(
                        (l.visible(&on), r.visible(&on)),
                        (l0.visible(&off), r0.visible(&off))
                    );
                    let held = [a, b, c].map(|s| Held { state: s.clone(), floor: None });
                    let accounts = held.iter().all(|x| {
                        held.iter().all(|y| {
                            y.state
                                .lives
                                .iter()
                                .all(|(life, made)| accounts_for(x, life, made, ret))
                        })
                    });
                    triples += 1;
                    accounted += usize::from(accounts);
                    dropped += usize::from(l != l0);
                    let bare = |mut s: MergeState| {
                        s.losses.clear();
                        s
                    };
                    let (l, r, l0, r0) = (bare(l), bare(r), bare(l0), bare(r0));
                    if l != r && l0 == r0 {
                        differ += 1;
                        assert!(
                            !accounts || !honest,
                            "retention {ret}: the order shows, and the states are as writers make them:\n{a:#?}\n{b:#?}\n{c:#?}\n{l:#?}\n{r:#?}"
                        );
                    }
                }
            }
        }
        eprintln!(
            "retention {ret}: {triples} triples, {accounted} of states that account for their lives, {dropped} with a life dropped; the order shows in {differ} and the join does not absorb its result in {not_absorbed} and other lives than the spent ones go in {other_lives}, none of them as writers make them"
        );
        assert!(accounted > 100 && (accounted < triples && dropped > 0 || ret <= 10));
    }
}

/// The twin of `the_life_table_of_one_to_three_hundred_lives_round_trips` with spent lives dropped.
#[test]
fn the_life_table_without_spent_lives_round_trips() {
    for k in 1..=300 {
        let mut w = Writer::new(wid(0, 0), drops(1_000_000_000));
        rounds(&mut w, k);
        w.insert(&fl(&[("x", Value::Int64(9))]), 0).unwrap();
        let s = &w.state;
        assert_eq!((s.lives.len(), s.dead.len(), s.deletes.len()), (1, 0, k));
        let bytes = s.encode_compact();
        let back = MergeState::decode_compact(&bytes).unwrap();
        assert!(back == *s, "{k} rounds");
        assert_eq!(back.encode_compact(), bytes, "{k} rounds");
        assert_eq!(s.alive_lives().count(), 1);
    }
}

/// A life that a state has not seen is listed when it comes, though a delete the state holds ends it: who applies the
/// join tells by the marks which lives it ended. The next write drops it.
#[test]
fn a_life_that_comes_late_is_listed_where_it_is_first_seen() {
    let ret = 1_000_000_000;
    let mut late = Writer::new(wid(1, 0), drops(ret));
    late.insert(&fl(&[("x", Value::Int64(1))]), 0).unwrap();
    let life = *late.state.lives.keys().next().unwrap();
    let mut w = Writer::new(wid(0, 0), drops(ret));
    rounds(&mut w, 2);
    w.insert(&fl(&[("x", Value::Int64(2))]), 0).unwrap();
    assert!(!w.state.has_spent(&life), "premise: not seen");
    w.receive(&late.state);
    assert!(w.state.dead.contains(&life) && w.state.lives.contains_key(&life));
    w.write_set(&p("x"), Value::Int64(3), 0).unwrap();
    assert!(!w.state.lives.contains_key(&life) && w.state.has_spent(&life));
    // and it does not come back with the state that brought it
    let before = w.state.clone();
    w.receive(&late.state);
    assert!(w.state == before);
}

/// A state that decode accepts and no writer makes: a life lists a delete that the state does not hold. (A horizon or
/// a floor that takes the delete takes the lives below it too, so in the states of writers a life made after a delete
/// says that the delete is there.) The older life stays listed, for nothing else in the state ends it: dropped, it
/// would come back alive with the next state that has it.
#[test]
fn a_life_stays_listed_where_the_state_does_not_hold_the_delete_that_ended_it() {
    let ret = 1_000_000_000;
    let mut faulty = drops(ret);
    faulty.set_spent_without_delete(true);
    for (o, comes_back) in [(drops(ret), false), (faulty, true)] {
        let mut old = Writer::new(wid(0, 0), keeps(ret));
        old.insert(&fl(&[("old", Value::Int64(1))]), 0).unwrap();
        let first = old.state.clone();
        old.write_delete(0).unwrap();
        old.insert(&fl(&[("new", Value::Int64(2))]), 0).unwrap();
        let mut state = old.state.clone();
        state.deletes.clear();
        assert_eq!(state.check_decoded(), Ok(()), "premise: decode accepts it");
        let mut w = Writer::from_state(wid(1, 0), state, o);
        w.write_set(&p("new"), Value::Int64(3), 0).unwrap();
        assert_eq!(w.state.lives.len(), if comes_back { 1 } else { 2 });
        w.receive(&first);
        let shown = w.visible().unwrap();
        assert_eq!(shown.contains_key(&p("old")), comes_back, "{shown:?}");
    }
}

/// The other two conditions of the rule are needed as well.
#[test]
fn a_rule_without_one_of_its_conditions_is_found() {
    let ret = 40;
    // a life dropped before the document is made again: the tombstone does not say what it ended
    let mut fault = drops(ret);
    fault.set_spent_without_remake(true);
    let mut w = Writer::new(wid(0, 0), fault);
    rounds(&mut w, 1);
    assert!(w.state.lives.is_empty(), "without the later life");
    // a life dropped that the state had not seen: nothing says that the join ended one
    let mut fault = drops(ret);
    fault.set_spent_follow_unseen(true);
    let mut late = Writer::new(wid(1, 0), fault.clone());
    late.insert(&fl(&[("x", Value::Int64(1))]), 0).unwrap();
    let mut w = Writer::new(wid(0, 0), fault);
    rounds(&mut w, 2);
    w.insert(&fl(&[("x", Value::Int64(2))]), 0).unwrap();
    w.receive(&late.state);
    assert!(w.state.dead.is_empty(), "without having seen it");
}
