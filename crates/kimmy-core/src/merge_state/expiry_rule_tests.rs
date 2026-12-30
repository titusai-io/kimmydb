//! An expiry that ends only the version it saw: the rule as a model over the product's join.
//!
//! An expiry is a delete whose version vector does not cover its own stamp; every other delete's does. The join does
//! not read an expiry. A life is **asleep** when every cell it has is covered by the vector of some expiry, and a
//! reader does not see it. A write no expiry saw leaves a cell none covers, so the life stays, or comes back, wherever
//! the two meet. Asleep is read off the joined state, so the join stays what it is: in every order the same.
//!
//! [`rejoin`] is that rule in front of [`join()`]. The tests run up to five writes, deletes and expiries on three
//! members that know of one another what chance gives them, join the states in every order and check the answer
//! against the operations themselves.

use std::collections::{BTreeMap, BTreeSet};

use super::prop_tests::{Rng, fl, opts, p};
use super::state::cov;
use super::*;
use crate::hlc::Hlc;
use crate::ids::NodeId;

type Expiries = BTreeMap<MStamp, Vv>;
type Ordered = Option<Vec<(String, OrderedValue)>>;

fn wid(member: usize) -> WriterId {
    WriterId { node: NodeId::from_bytes([b'A' + member as u8; 16]), epoch: Epoch::from_u64(0) }
}

/// The state with its expiries taken out, and the expiries.
fn split(s: &MergeState) -> (MergeState, Expiries) {
    let mut s = s.clone();
    let expiries: Expiries =
        s.deletes.iter().filter(|(d, vv)| !cov(vv, d)).map(|(d, vv)| (*d, vv.clone())).collect();
    s.deletes.retain(|d, _| !expiries.contains_key(d));
    (s, expiries)
}

/// The stamps of an order entry.
fn ord_stamps(x: &FieldOrd) -> Vec<MStamp> {
    let mut all: Vec<MStamp> = x.firsts.iter().map(|(_, c)| c.0).collect();
    all.extend(x.last.map(|c| c.0));
    all.extend(x.lvl);
    all.extend(x.floor.map(|f| f.stamp()));
    all
}

/// The lives of a state without expiries that `expiries` put to sleep.
fn asleep(s: &MergeState, expiries: &Expiries) -> BTreeSet<MStamp> {
    if expiries.is_empty() {
        return BTreeSet::new();
    }
    let seen = |st: &MStamp| expiries.values().any(|vv| cov(vv, st));
    let mut asleep: BTreeSet<MStamp> =
        s.lives.keys().filter(|l| !s.dead.contains(l) && seen(l)).copied().collect();
    for (k, r) in &s.regs {
        if !seen(&r.stamp) {
            asleep.remove(&k.0);
        }
    }
    for (k, v) in &s.slots {
        if !seen(&v.stamp) {
            asleep.remove(&k.0);
        }
    }
    for (k, x) in &s.ords {
        if ord_stamps(x).iter().any(|st| !seen(st)) {
            asleep.remove(&k.0);
        }
    }
    asleep
}

/// What a state keeps of a life that is asleep.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Keep {
    /// The rule, see [`settle`].
    Updates,
    All,
    /// A fault: whoever wakes the life may not know of the updates that the expiry saw.
    Nothing,
    /// A fault: a first insert that is left out no longer takes the place of an older one.
    NoFirsts,
}

fn drop_life(s: &mut MergeState, life: &MStamp) {
    s.lives.remove(life);
    s.dead.remove(life);
    s.regs.retain(|k, _| k.0 != *life);
    s.slots.retain(|k, _| k.0 != *life);
    s.gens.retain(|k, _| k.0 != *life);
    s.ords.retain(|k, _| k.0 != *life);
}

/// What a state keeps of the lives that are asleep. Whoever holds a write that wakes one holds all of its creation: the cells,
/// the names, the deletes it had seen. So these go, and the life with them when it has nothing else. What was written after
/// its creation stays: who wakes the life may not know of it. A first insert stays by name, since it takes the place of
/// an older first insert whether it is asleep or not; so does a life whose write a counter of another one has absorbed.
fn settle(
    s: &mut MergeState,
    asleep: &BTreeSet<MStamp>,
    expiries: &Expiries,
    o: &JoinOptions,
    keep: Keep,
) {
    if keep == Keep::Nothing {
        s.regs.retain(|k, _| !asleep.contains(&k.0));
        s.slots.retain(|k, _| !asleep.contains(&k.0));
        s.ords.retain(|k, _| !asleep.contains(&k.0));
    }
    let counted: BTreeSet<(MStamp, Path)> =
        s.slots.keys().map(|k| (k.0, k.1.clone())).filter(|k| asleep.contains(&k.0)).collect();
    s.regs.retain(|k, r| !asleep.contains(&k.0) || r.stamp != k.0 || counted.contains(k));
    s.ords.retain(|k, x| !asleep.contains(&k.0) || ord_stamps(x).iter().any(|st| *st != k.0));
    let horizon = s.horizon(o);
    let kept: BTreeSet<MStamp> = s
        .regs
        .keys()
        .map(|k| k.0)
        .chain(s.slots.keys().map(|k| k.0))
        .chain(s.ords.keys().map(|k| k.0))
        .chain(s.slots.values().flat_map(|slot| slot.absorbed.iter().map(|pair| pair.life)))
        .collect();
    for life in asleep {
        let made = s.lives.get_mut(life).unwrap();
        let first = made.kind == LifeKind::Insert && made.seen.is_empty();
        if !kept.contains(life) && (!first || keep == Keep::NoFirsts) {
            drop_life(s, life);
            continue;
        }
        // Of the expiries it had seen, the newest: it says that the life is no first insert.
        let newest = made.seen.last().copied();
        made.seen.retain(|d| Some(*d) == newest || d.hlc >= horizon && !expiries.contains_key(d));
    }
}

/// The rule: the product's join of what is no expiry, the union of the expiries, and what they put to sleep.
fn rejoin(s: &MergeState, t: &MergeState, o: &JoinOptions, keep: Keep) -> MergeState {
    let ((mut a, mut expiries), (b, more)) = (split(s), split(t));
    // one of the two may have left out what a life had seen
    for (life, made) in a.lives.iter_mut() {
        made.seen.extend(b.lives.get(life).into_iter().flat_map(|made| &made.seen));
    }
    let (mut out, _) = join(&a, &b, o);
    expiries.extend(more);
    let was = asleep(&out, &expiries);
    let horizon = out.horizon(o);
    expiries.retain(|e, _| e.hlc >= horizon);
    let is = asleep(&out, &expiries);
    for life in was.difference(&is) {
        drop_life(&mut out, life);
    }
    if keep != Keep::All {
        settle(&mut out, &is, &expiries, o, keep);
    }
    out.deletes.extend(expiries);
    out.losses.clear();
    out
}

/// What a reader sees: the state without its expiries and without what they put to sleep.
fn shown(s: &MergeState, o: &JoinOptions) -> Ordered {
    let (mut s, expiries) = split(s);
    for life in asleep(&s, &expiries) {
        drop_life(&mut s, &life);
    }
    s.ordered_document(o)
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Op {
    Insert,
    /// An update that makes the document: `x` and `y` only where it does, and an increment.
    Upsert,
    Set(&'static str),
    Inc,
    Unset,
    Delete,
    Expiry,
}

/// A write as the test knows it, apart from the states.
#[derive(Clone, Debug)]
struct Done {
    op: Op,
    at: MStamp,
    /// The value of a `Set`.
    value: i64,
    /// What the writer had seen of the document, its own write left out.
    saw: Vv,
}

/// One operation of `member` on the state it holds, under the rule. `None` when the document does not allow it.
fn write(
    member: usize,
    held: &MergeState,
    op: Op,
    value: i64,
    skew: u64,
    o: &JoinOptions,
    keep: Keep,
) -> Option<(MergeState, Done)> {
    // The writer sees what a reader sees, and the lives it makes name the expiries.
    let (mut view, expiries) = split(held);
    for life in asleep(&view, &expiries) {
        drop_life(&mut view, &life);
    }
    for (life, made) in view.lives.iter_mut() {
        if !view.dead.contains(life) {
            made.seen.extend(expiries.keys());
        }
    }
    view.deletes.extend(expiries);
    let mut w = Writer::from_state(wid(member), view, opts(o.retention));
    let n = Value::Int64(value);
    let at = match op {
        Op::Insert => w.insert(&fl(&[("x", n.clone()), ("y", n.clone()), ("n", n)]), skew),
        Op::Upsert => {
            let made = fl(&[("x", n.clone()), ("y", n)]);
            w.upsert_soi(&made, &p("n"), 1, &[], skew).map(|(_, inc)| inc)
        }
        Op::Set(f) => w.write_set(&p(f), n, skew),
        Op::Inc => w.write_inc(&p("n"), 1, skew),
        Op::Unset => w.write_unset(&p("y"), skew),
        Op::Delete | Op::Expiry => w.write_delete(skew),
    }?
    .stamp;
    let made = if op == Op::Expiry {
        let mut made = held.clone();
        made.deletes.insert(at, held.vv.clone());
        made.vv.insert(at.writer, at.hlc);
        made
    } else {
        // the lives that the document had have seen what they had
        for (life, made) in w.state.lives.iter_mut() {
            if let Some(had) = held.lives.get(life) {
                made.seen.clone_from(&had.seen);
            }
        }
        w.state
    };
    let mut state = rejoin(held, &made, o, keep);
    if o.drops_spent_lives() {
        let (mut plain, expiries) = split(&state);
        plain.drop_spent_lives(o);
        plain.deletes.extend(expiries);
        state = plain;
    }
    Some((state, Done { op, at, value, saw: held.vv.clone() }))
}

/// Up to `steps` operations on three members: the state each left, and what it was.
fn history(seed: u64, steps: usize, o: &JoinOptions, keep: Keep) -> (Vec<MergeState>, Vec<Done>) {
    let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let (mut states, mut done): (Vec<MergeState>, Vec<Done>) = (Vec::new(), Vec::new());
    let mut members = vec![MergeState::default(); 3];
    for step in 0..steps {
        let m = rng.below(3);
        // it hears of what chance gives it, the first write more often than not
        for (i, s) in states.iter().enumerate() {
            if rng.below(if i == 0 { 5 } else { 2 }) != 0 {
                members[m] = rejoin(&members[m], s, o, keep);
            }
        }
        let gone = shown(&members[m], o).is_none();
        let op = match rng.below(if gone { 1 } else { 12 }) {
            _ if gone => [Op::Insert, Op::Insert, Op::Upsert][rng.below(3)],
            0..=2 => Op::Set("x"),
            3 | 4 => Op::Set("y"),
            5 => Op::Inc,
            6 => Op::Unset,
            7 => Op::Delete,
            _ => Op::Expiry,
        };
        let (value, skew) = (100 * step as i64 + 1, rng.below(9) as u64);
        if let Some((state, d)) = write(m, &members[m], op, value, skew, o, keep) {
            members[m] = state.clone();
            states.push(state);
            done.push(d);
        }
    }
    (states, done)
}

/// Every order of `0..n`.
fn orders(n: usize) -> Vec<Vec<usize>> {
    let mut all = vec![Vec::new()];
    for i in 0..n {
        all = all
            .into_iter()
            .flat_map(|o: Vec<usize>| {
                (0..=o.len()).map(move |at| {
                    let mut o = o.clone();
                    o.insert(at, i);
                    o
                })
            })
            .collect();
    }
    all
}

/// The states joined two at a time as chance has it, some of them twice.
fn grouped(rng: &mut Rng, states: &[MergeState], o: &JoinOptions, keep: Keep) -> MergeState {
    let mut left = states.to_vec();
    left.push(rng.pick(states).clone());
    while left.len() > 1 {
        let a = left.swap_remove(rng.below(left.len()));
        let b = left.swap_remove(rng.below(left.len()));
        left.push(rejoin(&a, &b, o, keep));
    }
    left.remove(0)
}

/// The writes that must show in the end, from the operations alone: the newest write of `x` that no expiry saw, in a
/// life that no delete ended and no newer first insert replaced. Not where an upsert made a life: an insert takes the place
/// of what that wrote.
fn must_show(done: &[Done], end: &MergeState) -> Option<Done> {
    if done.iter().any(|d| d.op == Op::Upsert) {
        return None;
    }
    let newest = done
        .iter()
        .filter(|d| matches!(d.op, Op::Insert | Op::Set("x")))
        .max_by_key(|d| d.at)
        .cloned()?;
    let life = end.regs.iter().find(|(k, r)| k.1 == p("x") && r.stamp == newest.at)?.0.0;
    let expired = done.iter().any(|d| d.op == Op::Expiry && cov(&d.saw, &newest.at));
    (!expired && !end.dead.contains(&life)).then_some(newest)
}

fn retention() -> u64 {
    1_000_000_000
}

/// The state without the marks of lives that a delete it holds ended: where spent lives are dropped (ADR-321), a state may
/// list one of them or not, by the order in which it heard of it. It says nothing that the delete does not say.
fn lean(s: &MergeState) -> MergeState {
    let (mut s, expiries) = split(s);
    let ended = |life: &MStamp| {
        let seen = &s.lives[life].seen;
        s.deletes.keys().any(|d| d.hlc >= life.hlc && !seen.contains(d))
    };
    let spent: Vec<MStamp> = s.dead.iter().filter(|life| ended(life)).copied().collect();
    for life in spent {
        drop_life(&mut s, &life);
    }
    s.deletes.extend(expiries);
    s
}

/// Every order and any grouping of up to five writes, deletes and expiries ends in one state, but for the marks of spent
/// lives where those are dropped.
#[test]
fn every_order_ends_the_same() {
    let (mut runs, mut joined, mut woke, mut slept) = (0, 0, 0, 0);
    for seed in 1..=3_000_u64 {
        let o = opts(retention()).with_spent_lives_dropped(seed % 2 == 0);
        let steps = 2 + (seed % 4) as usize;
        let (states, done) = history(seed, steps, &o, Keep::Updates);
        let same =
            |a: &MergeState, b: &MergeState| a == b || o.drops_spent_lives() && lean(a) == lean(b);
        let mut rng = Rng(seed | 1 << 40);
        let mut end: Option<(MergeState, Ordered)> = None;
        for order in orders(states.len()) {
            let got = order
                .iter()
                .fold(MergeState::default(), |s, i| rejoin(&s, &states[*i], &o, Keep::Updates));
            joined += 1;
            let doc = shown(&got, &o);
            match &end {
                None => end = Some((got, doc)),
                Some((s, d)) => {
                    assert!(same(&got, s), "seed {seed} order {order:?}\n{done:?}\n{s:?}\n{got:?}");
                    assert_eq!(doc, *d, "seed {seed}");
                }
            }
        }
        let (end, doc) = end.unwrap();
        for _ in 0..8 {
            let got = grouped(&mut rng, &states, &o, Keep::Updates);
            assert!(same(&got, &end), "seed {seed}: grouped\n{done:?}");
            assert_eq!(shown(&got, &o), doc, "seed {seed}: grouped");
        }
        let twice = rejoin(&end, &end, &o, Keep::Updates);
        assert!(same(&twice, &end), "seed {seed}: with itself");
        for s in states.iter().chain([&end]) {
            let back = MergeState::decode_compact(&s.encode_compact());
            assert!(back.as_ref().is_ok_and(|b| b == s), "seed {seed}: {back:?}\n{s:#?}");
        }
        runs += 1;
        if done.iter().any(|d| d.op == Op::Expiry) {
            if doc.is_some() {
                woke += 1;
            } else {
                slept += 1;
            }
        }
    }
    println!(
        "{runs} histories, {joined} orders; with an expiry: {woke} show a document, {slept} do not"
    );
    assert!(woke > 300 && slept > 300, "premise: both ends are seen, {woke} and {slept}");
}

/// What the lives asleep leave out is never missed: with the cells of their creation kept, every member reads the same.
#[test]
fn what_a_life_asleep_leaves_out_is_not_missed() {
    for seed in 1..=3_000_u64 {
        let o = opts(retention()).with_spent_lives_dropped(seed % 2 == 0);
        let (thin, done) = history(seed, 5, &o, Keep::Updates);
        let (full, _) = history(seed, 5, &o, Keep::All);
        assert_eq!(thin.len(), full.len());
        let mut rng = Rng(seed | 1 << 41);
        for _ in 0..6 {
            let (mut a, mut b) = (MergeState::default(), MergeState::default());
            for _ in 0..4 {
                let i = rng.below(thin.len());
                a = rejoin(&a, &thin[i], &o, Keep::Updates);
                b = rejoin(&b, &full[i], &o, Keep::All);
                assert_eq!(shown(&a, &o), shown(&b, &o), "seed {seed}\n{done:#?}");
            }
        }
    }
}

/// What it keeps is needed: without the updates, or without the first inserts, the end depends on the order.
#[test]
fn a_life_asleep_that_forgets_what_it_must_keep_is_found() {
    let o = opts(retention());
    for keep in [Keep::Nothing, Keep::NoFirsts] {
        let differs = |seed: &u64| {
            let (states, _) = history(*seed, 5, &o, keep);
            let ends: Vec<Ordered> = orders(states.len())
                .iter()
                .map(|order| {
                    let all = |s: MergeState, i: &usize| rejoin(&s, &states[*i], &o, keep);
                    shown(&order.iter().fold(MergeState::default(), all), &o)
                })
                .collect();
            ends.iter().any(|end| *end != ends[0])
        };
        let found = (1..=4_000).filter(differs).count();
        println!("{keep:?}: {found} of 4000 histories");
        assert!(found > 5, "{keep:?}: {found}");
    }
}

/// A document that is made, updated and expired over and over grows by a line a round and not by the square of the
/// rounds, as one that is deleted and made again does.
#[test]
fn a_document_that_expires_over_and_over_stays_small() {
    let o = opts(retention()).with_spent_lives_dropped(true);
    let after = |rounds: usize, end: Op, update: bool| {
        let mut s = MergeState::default();
        for i in 0..rounds as i64 {
            s = write(0, &s, Op::Insert, i, 0, &o, Keep::Updates).unwrap().0;
            if update {
                s = write(0, &s, Op::Set("x"), -i - 1, 0, &o, Keep::Updates).unwrap().0;
            }
            s = write(0, &s, end, 0, 0, &o, Keep::Updates).unwrap().0;
        }
        write(0, &s, Op::Insert, 0, 0, &o, Keep::Updates).unwrap().0.encode_compact().len()
    };
    for update in [false, true] {
        let [few, many] = [40, 80].map(|n| after(n, Op::Expiry, update));
        let [deleted, deleted_many] = [40, 80].map(|n| after(n, Op::Delete, update));
        println!(
            "update {update}: 40 and 80 rounds, expired {few} {many}, deleted {deleted} {deleted_many} bytes"
        );
        assert!(many < few * 9 / 4, "{few} {many}");
    }
}

/// An expiry goes when retention has passed, and what it put to sleep goes with it: nothing comes back by that.
#[test]
fn a_life_asleep_goes_with_its_expiry() {
    let o = opts(1_000);
    let v1 = write(0, &MergeState::default(), Op::Insert, 1, 0, &o, Keep::Updates).unwrap().0;
    let v2 = write(1, &v1, Op::Set("x"), 2, 5, &o, Keep::Updates).unwrap().0;
    let expired = write(2, &v2, Op::Expiry, 0, 5, &o, Keep::Updates).unwrap().0;
    assert_eq!((shown(&expired, &o), expired.lives.len(), expired.regs.len()), (None, 1, 1));
    let mut later = MergeState::default();
    later.vv.insert(wid(1), Hlc::new(expired.max_vv().wall_ms + 1_001, 0));
    for s in [
        rejoin(&expired, &later, &o, Keep::Updates),
        rejoin(&later, &expired, &o, Keep::Updates),
        rejoin(&rejoin(&later, &v2, &o, Keep::Updates), &expired, &o, Keep::Updates),
    ] {
        let left = (s.lives.len(), s.regs.len(), s.ords.len(), s.deletes.len());
        assert_eq!((left, shown(&s, &o)), ((0, 0, 0, 0), None));
    }
}

/// A write that no expiry saw shows wherever everything has arrived. Under the join as it is, with the expiry an
/// ordinary delete, the same histories lose it, and the expiry reads there as an ordinary delete in either form.
#[test]
fn a_write_no_expiry_saw_shows_in_the_end() {
    let o = opts(retention());
    let (mut held, mut lost_today) = (0, 0);
    for seed in 1..=20_000_u64 {
        let (states, done) = history(seed, 5, &o, Keep::Updates);
        let all = |s: MergeState, t: &MergeState| rejoin(&s, t, &o, Keep::Updates);
        let end = states.iter().fold(MergeState::default(), all);
        let Some(newest) = must_show(&done, &end) else { continue };
        let doc = shown(&end, &o).unwrap_or_else(|| panic!("seed {seed}: lost\n{done:#?}"));
        let x = doc.iter().find(|(f, _)| f == "x").map(|(_, v)| v.clone());
        assert_eq!(x, Some(OrderedValue::Leaf(Value::Int64(newest.value))), "seed {seed}");
        if !done.iter().any(|d| d.op == Op::Expiry) {
            continue;
        }
        held += 1;
        let today = |ordinary: bool| {
            states.iter().fold(MergeState::default(), |s, t| {
                let mut t = t.clone();
                for (d, vv) in t.deletes.iter_mut().filter(|_| ordinary) {
                    vv.insert(d.writer, d.hlc.max(vv.get(&d.writer).copied().unwrap_or(Hlc::ZERO)));
                }
                join(&s, &t, &o).0
            })
        };
        let (as_a_delete, as_it_is) = (today(true), today(false));
        assert_eq!(as_a_delete.ordered_document(&o), as_it_is.ordered_document(&o), "seed {seed}");
        assert_eq!(as_a_delete.dead, as_it_is.dead, "seed {seed}");
        lost_today += usize::from(as_it_is.ordered_document(&o).is_none());
    }
    println!(
        "{held} histories with an expiry and a write it did not see; the join as it is loses {lost_today}"
    );
    assert!(held > 1_000 && lost_today > 500, "premise: {held}, {lost_today}");
}

/// The cases by name.
#[test]
fn the_cases_of_an_expiry() {
    let o = opts(retention());
    let go = |m, held: &MergeState, op, value| {
        write(m, held, op, value, 0, &o, Keep::Updates).unwrap().0
    };
    let both = |a: &MergeState, b: &MergeState| {
        let (ab, ba) = (rejoin(a, b, &o, Keep::Updates), rejoin(b, a, &o, Keep::Updates));
        assert!(ab == ba);
        shown(&ab, &o).map(|d| {
            d.into_iter()
                .filter_map(|(f, v)| match v {
                    OrderedValue::Leaf(Value::Int64(n)) => Some((f, n)),
                    _ => None,
                })
                .collect::<Vec<_>>()
        })
    };
    let doc = |x: i64, y: i64, n: i64| {
        Some(vec![("x".to_string(), x), ("y".to_string(), y), ("n".to_string(), n)])
    };
    let v1 = go(0, &MergeState::default(), Op::Insert, 1);
    // written on 1 before the expiry on 0 is made, and after it: neither has heard of the other
    let v2 = go(1, &v1, Op::Set("x"), 2);
    let e1 = go(0, &v1, Op::Expiry, 0);
    assert_eq!(both(&e1, &v2), doc(2, 1, 1), "a newer version stays");
    // two members expire the same version
    let e1b = go(2, &v1, Op::Expiry, 0);
    assert_eq!(both(&e1, &e1b), None);
    assert_eq!(both(&rejoin(&e1, &e1b, &o, Keep::Updates), &v2), doc(2, 1, 1));
    // one expires the old version, the other the new one
    let e2 = go(1, &v2, Op::Expiry, 0);
    assert_eq!(both(&e1, &e2), None);
    assert_eq!(both(&e2, &v1), None);
    // the document is made again after the expiry
    let again = go(0, &e1, Op::Insert, 7);
    assert_eq!(both(&again, &v1), doc(7, 7, 7), "the old version stays away");
    assert_eq!(both(&again, &e1b), doc(7, 7, 7));
    assert_eq!(both(&again, &v2), doc(7, 7, 7), "the newest write of each field");
    // a client's delete stays a delete
    let deleted = go(0, &v1, Op::Delete, 0);
    assert_eq!(both(&deleted, &v2), None);
    assert_eq!(both(&rejoin(&deleted, &e1b, &o, Keep::Updates), &v2), None);
}

/// The bytes of a tombstone: as a delete leaves it, and as an expiry does.
#[test]
fn the_bytes_of_an_expired_document() {
    let o = opts(retention());
    let names: Vec<String> = (0..12).map(|i| format!("field_{i}")).collect();
    let fields: Vec<(&str, Value)> =
        names.iter().map(|n| (n.as_str(), Value::String("some value".into()))).collect();
    let mut w = Writer::new(wid(0), o.clone());
    w.insert(&fl(&fields), 0).unwrap();
    for (what, sets) in [("never updated", 0), ("1 of 12 fields updated", 1), ("all updated", 11)] {
        for name in names.iter().take(sets) {
            let value = Value::String(format!("another {sets}"));
            w.write_set(&p(name), value, 0).unwrap();
        }
        let live = w.state.encode_compact().len();
        let expiry = write(0, &w.state, Op::Expiry, 0, 0, &o, Keep::Updates).unwrap().0;
        let delete = write(0, &w.state, Op::Delete, 0, 0, &o, Keep::Updates).unwrap().0;
        let (expiry, delete) = (expiry.encode_compact().len(), delete.encode_compact().len());
        println!("{what}: live {live}, deleted {delete}, expired {expiry} bytes");
        if sets == 0 {
            assert!(expiry <= delete + 16, "{expiry} against {delete}");
        }
    }
}
