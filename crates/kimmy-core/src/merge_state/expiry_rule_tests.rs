//! An expiry that ends only the version it saw: the rule as a model over the product's join.
//!
//! An expiry is a delete whose version vector does not cover its own stamp; every other delete's does. The join does
//! not read an expiry. A life is **asleep** when every cell it has is covered by the vector of some expiry, and a
//! reader does not see it. A write no expiry saw leaves a cell none covers, so the life stays, or comes back, wherever
//! the two meet. Asleep is read off the joined state, so the join stays what it is: in every order the same.
//!
//! A life asleep keeps its name and what was written after its creation until the document is made again, and then it
//! goes whole ([`settle`]), as the dead life of a delete does. So a member that was apart and wrote to the old life can still
//! have an update that the expiry had seen, where the others have dropped it, until a repair joins the two. If a life asleep
//! kept its updates that would never be so ([`How::KeepsUpdates`]), and a document that expires over and over would hold all
//! of them. A write leaves a mark in every life that stands ([`mark_every_life`]), so that those that were read as one
//! document fall asleep together or not at all.
//!
//! [`rejoin`] is that rule in front of [`join()`]. The tests run writes, deletes and expiries on members that know of one
//! another what chance gives them, join the states in many orders and check the answer against the operations themselves.

use std::collections::{BTreeMap, BTreeSet};

use super::prop_tests::{Rng, fl, opts, p};
use super::state::cov;
use super::*;
use crate::hlc::Hlc;
use crate::ids::NodeId;

type Expiries = BTreeMap<MStamp, Vv>;
type Ordered = Option<Vec<(String, OrderedValue)>>;

/// The rule, or one that is wrong on purpose or was not taken.
#[derive(Clone, Copy, Debug, PartialEq)]
enum How {
    Rule,
    /// Nothing of a life asleep is left out.
    KeepsAll,
    /// What was written after the creation stays for as long as the expiry does, however often the document is made again.
    KeepsUpdates,
    /// Whoever wakes the life may not know of the updates that the expiry saw.
    KeepsNoUpdates,
    /// A first insert that is left out no longer takes the place of an older one.
    ForgetsFirsts,
    /// A write goes to the newest life only.
    MarksOneLife,
    /// A life that a member of an older build marked dead for an expiry is taken for dead.
    BelievesTheDead,
}
use How::Rule;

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

/// The order entry of the `_id` of a life: a write that makes one has it, and none takes it away.
fn id_of(life: MStamp) -> (MStamp, OrdAt) {
    (life, OrdAt::Field(p("_id")))
}

/// The stamps of an order entry.
fn ord_stamps(x: &FieldOrd) -> Vec<MStamp> {
    let mut all: Vec<MStamp> = x.firsts.iter().map(|(_, c)| c.0).collect();
    all.extend(x.last.map(|c| c.0));
    all.extend(x.lvl);
    all.extend(x.floor.map(|f| f.stamp()));
    all
}

/// The lives of a state without expiries that those of `expiries` which `named` names put to sleep.
fn asleep_by(
    s: &MergeState,
    expiries: &Expiries,
    named: impl Fn(&MStamp) -> bool,
) -> BTreeSet<MStamp> {
    let vectors: Vec<&Vv> = expiries.iter().filter(|(e, _)| named(e)).map(|(_, vv)| vv).collect();
    if vectors.is_empty() {
        return BTreeSet::new();
    }
    let seen = |st: &MStamp| vectors.iter().any(|vv| cov(vv, st));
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

/// The lives that no reader sees. One whose cells a member of an older build has dropped is one of them: until the document
/// comes again from a member that has them there is nothing to show.
fn asleep(s: &MergeState, expiries: &Expiries) -> BTreeSet<MStamp> {
    let mut asleep = asleep_by(s, expiries, |_| true);
    if !expiries.is_empty() {
        let is_empty = |life: &&MStamp| !s.ords.contains_key(&id_of(**life));
        asleep.extend(s.lives.keys().filter(|life| !s.dead.contains(life)).filter(is_empty));
    }
    asleep
}

fn drop_cells(s: &mut MergeState, life: &MStamp) {
    s.regs.retain(|k, _| k.0 != *life);
    s.slots.retain(|k, _| k.0 != *life);
    s.gens.retain(|k, _| k.0 != *life);
    s.ords.retain(|k, _| k.0 != *life);
}

fn drop_life(s: &mut MergeState, life: &MStamp) {
    s.lives.remove(life);
    s.dead.remove(life);
    drop_cells(s, life);
}

/// What a state keeps of the lives that are asleep.
///
/// Whoever holds a write that wakes one holds all of its creation: the cells, the names, the deletes it had seen. So its
/// cells go at once. What was written after its creation stays, and the life by its name: who wakes it may not know of
/// that, and the vectors of a document are cleaned up by the lives that its tombstone lists. When the document has been made
/// again by somebody who knew the expiry, the life goes whole.
///
/// A first insert stays by name, since it takes the place of an older first insert whether it is asleep or not; so does a life
/// whose write a counter of another one has absorbed.
fn settle(s: &mut MergeState, asleep: &BTreeSet<MStamp>, expiries: &Expiries, how: How) {
    let seen: BTreeSet<&BTreeSet<MStamp>> = s.lives.values().map(|made| &made.seen).collect();
    let remade: BTreeSet<MStamp> =
        seen.into_iter().flat_map(|seen| asleep_by(s, expiries, |e| seen.contains(e))).collect();
    let is_emptied = |life: &&MStamp| match how {
        How::KeepsNoUpdates => true,
        How::KeepsUpdates => false,
        _ => remade.contains(life),
    };
    for life in asleep.iter().filter(is_emptied) {
        drop_cells(s, life);
    }
    let counted: BTreeSet<(MStamp, Path)> =
        s.slots.keys().map(|k| (k.0, k.1.clone())).filter(|k| asleep.contains(&k.0)).collect();
    s.regs.retain(|k, r| !asleep.contains(&k.0) || r.stamp != k.0 || counted.contains(k));
    s.ords.retain(|k, x| !asleep.contains(&k.0) || ord_stamps(x).iter().any(|st| *st != k.0));
    let mut kept: BTreeSet<MStamp> =
        s.slots.values().flat_map(|slot| slot.absorbed.iter().map(|pair| pair.life)).collect();
    kept.extend(s.regs.keys().map(|k| k.0));
    kept.extend(s.slots.keys().map(|k| k.0));
    kept.extend(s.ords.keys().map(|k| k.0));
    for life in &remade {
        let made = s.lives.get_mut(life).unwrap();
        let first = made.kind == LifeKind::Insert && made.seen.is_empty();
        if !kept.contains(life) && (!first || how == How::ForgetsFirsts) {
            drop_life(s, life);
        } else if how == How::KeepsUpdates {
            // Of the expiries it had seen, the newest: it says that the life is no first insert.
            let newest = made.seen.last().copied();
            made.seen.retain(|d| Some(*d) == newest || !expiries.contains_key(d));
        }
    }
}

/// A member of an older build takes an expiry for a delete: it marks the life dead, and the mark goes to everybody. Such a mark is
/// not believed: no delete that the state holds explains it, nor a newer first insert, and an expiry does.
fn not_believed(s: &mut MergeState, expiries: &Expiries) {
    let unseen =
        |end: &MStamp, life: &MStamp| s.lives.get(life).is_none_or(|made| !made.seen.contains(end));
    let is_first = |made: &Life| made.kind == LifeKind::Insert && made.seen.is_empty();
    let first = s.lives.iter().filter(|(_, made)| is_first(made)).map(|(life, _)| life).max();
    let replaced = |life: &MStamp| {
        s.lives.get(life).is_some_and(is_first) && first.is_some_and(|first| first > life)
    };
    let wrong: Vec<MStamp> = s
        .dead
        .iter()
        .filter(|life| {
            expiries.keys().any(|e| unseen(e, life)) && !s.deletes.keys().any(|d| unseen(d, life))
        })
        .filter(|life| !replaced(life))
        .copied()
        .collect();
    s.dead.retain(|life| !wrong.contains(life));
}

/// The rule: the product's join of what is no expiry, the union of the expiries, and what they put to sleep.
fn rejoin(s: &MergeState, t: &MergeState, o: &JoinOptions, how: How) -> MergeState {
    let ((mut a, mut expiries), (mut b, more)) = (split(s), split(t));
    if how != How::BelievesTheDead {
        not_believed(&mut a, &expiries);
        not_believed(&mut b, &more);
    }
    if how == How::KeepsUpdates {
        // one of the two may have left out what a life had seen
        for (life, made) in a.lives.iter_mut() {
            made.seen.extend(b.lives.get(life).into_iter().flat_map(|made| &made.seen));
        }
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
    if how != How::KeepsAll {
        settle(&mut out, &is, &expiries, how);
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

/// The write `at` leaves its stamp in every life that stands. In the one it wrote to that is what it wrote; in each other one
/// it is the newest candidate of the order entry of `_id`, which no read looks at, since that field has an earlier one.
fn mark_every_life(s: &mut MergeState, at: MStamp, o: &JoinOptions) {
    for life in s.alive(o) {
        let id = s.ords.get_mut(&id_of(life)).expect("every life has an _id");
        let (newest, pos) = id.last.expect("no write takes the _id away");
        if life != at && newest < at {
            id.last = Some((at, pos));
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Op {
    /// `x`, `y`, the counter `n` and the map `m`.
    Insert,
    /// Other fields than [`Op::Insert`] has.
    InsertOther,
    /// An update that makes the document: `x` and `y` only where it does, and an increment of `n`.
    Upsert,
    Set(&'static str),
    /// `n` gets another number, or a text.
    SetNumber,
    SetText,
    Inc,
    Unset(&'static str),
    SetMap,
    SetInMap,
    IncInMap,
    SetArray,
    Replace,
    Delete,
    Expiry,
}

/// A write as the test knows it, apart from the states.
#[derive(Clone, Debug)]
struct Done {
    op: Op,
    at: MStamp,
    /// The value it wrote.
    value: i64,
    /// What the writer had seen of the document, its own write left out.
    saw: Vv,
    /// What its member showed after it: what the client was told.
    told: Ordered,
}

fn in_map(name: &str) -> Path {
    p("m").child(name).unwrap()
}

/// One operation of `member` on the state it holds, under the rule. `None` when the document does not allow it.
fn write(
    member: usize,
    held: &MergeState,
    op: Op,
    value: i64,
    skew: u64,
    o: &JoinOptions,
    how: How,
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
    let map = || Value::Document(vec![("a".into(), n.clone()), ("c".into(), n.clone())]);
    let id = ("_id", Value::Int64(1));
    let at = match op {
        Op::Insert => {
            let (x, y) = (n.clone(), n.clone());
            w.insert(&fl(&[id, ("x", x), ("y", y), ("n", n.clone()), ("m", map())]), skew)
        }
        Op::InsertOther => w.insert(&fl(&[id, ("x", n.clone()), ("z", n.clone())]), skew),
        Op::Upsert => {
            let made = fl(&[id, ("x", n.clone()), ("y", n.clone())]);
            w.upsert_soi(&made, &p("n"), 1, &[], skew).map(|(_, inc)| inc)
        }
        Op::Set(f) => w.write_set(&p(f), n.clone(), skew),
        Op::SetNumber => w.write_set(&p("n"), n.clone(), skew),
        Op::SetText => w.write_set(&p("n"), Value::String("text".into()), skew),
        Op::Inc => w.write_inc(&p("n"), 1 + value % 7, skew),
        Op::Unset(f) => w.write_unset(&p(f), skew),
        Op::SetMap => w.write_set(&p("m"), map(), skew),
        Op::SetInMap => w.write_set(&in_map("a"), n.clone(), skew),
        Op::IncInMap => w.write_inc(&in_map("c"), 3, skew),
        Op::SetArray => w.write_set(&p("list"), Value::Array(vec![n.clone(), n.clone()]), skew),
        Op::Replace => w.write_replace(&fl(&[id, ("n", n.clone()), ("x", n.clone())]), skew),
        Op::Delete | Op::Expiry => w.write_delete(skew),
    }?
    .stamp;
    let made = if op == Op::Expiry {
        let mut made = held.clone();
        made.deletes.insert(at, held.vv.clone());
        made.vv.insert(at.writer, at.hlc);
        made
    } else {
        if op != Op::Delete && how != How::MarksOneLife {
            let read = w.state.ordered_document(o);
            mark_every_life(&mut w.state, at, o);
            assert_eq!(w.state.ordered_document(o), read, "a mark is not read");
        }
        // the lives that the document had have seen what they had
        for (life, made) in w.state.lives.iter_mut() {
            if let Some(had) = held.lives.get(life) {
                made.seen.clone_from(&had.seen);
            }
        }
        w.state
    };
    let mut state = rejoin(held, &made, o, how);
    if o.drops_spent_lives() {
        let (mut plain, expiries) = split(&state);
        plain.drop_spent_lives(o);
        plain.deletes.extend(expiries);
        state = plain;
    }
    let told = shown(&state, o);
    Some((state, Done { op, at, value, saw: held.vv.clone(), told }))
}

/// `steps` operations on four members: the state each left, and what it was.
fn history(seed: u64, steps: usize, o: &JoinOptions, how: How) -> (Vec<MergeState>, Vec<Done>) {
    history_with_one_that_goes_back(seed, steps, o, how, 0..0)
}

/// What an older build makes of two states: an expiry is a delete.
fn join_as_before(s: &MergeState, t: &MergeState, o: &JoinOptions) -> MergeState {
    let mut out = join(s, t, o).0;
    out.losses.clear();
    out
}

/// The last of the members runs an older build in the steps `back`.
fn history_with_one_that_goes_back(
    seed: u64,
    steps: usize,
    o: &JoinOptions,
    how: How,
    back: std::ops::Range<usize>,
) -> (Vec<MergeState>, Vec<Done>) {
    let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let (mut states, mut done): (Vec<MergeState>, Vec<Done>) = (Vec::new(), Vec::new());
    let mut members = vec![MergeState::default(); 4];
    for step in 0..steps {
        let m = rng.below(4);
        let is_old = m == 3 && back.contains(&step);
        // it hears of what chance gives it, the first write more often than not
        for (i, s) in states.iter().enumerate() {
            if rng.below(if i == 0 { 5 } else { 2 }) != 0 {
                members[m] = match is_old {
                    true => join_as_before(&members[m], s, o),
                    false => rejoin(&members[m], s, o, how),
                };
            }
        }
        if is_old {
            // it writes nothing: what it makes of an expiry is what others get from it
            states.push(members[m].clone());
            continue;
        }
        let gone = shown(&members[m], o).is_none();
        let op = match rng.below(if gone { 1 } else { 24 }) {
            _ if gone => [Op::Insert, Op::Insert, Op::InsertOther, Op::Upsert][rng.below(4)],
            0..=2 => Op::Set("x"),
            3 | 4 => Op::Set("y"),
            5 => Op::Inc,
            6 => Op::SetNumber,
            7 => Op::SetText,
            8 => Op::SetMap,
            9 => Op::SetInMap,
            10 => Op::IncInMap,
            11 => Op::SetArray,
            12 | 13 => Op::Replace,
            14 => Op::Unset(["y", "n", "m"][rng.below(3)]),
            15 => Op::Delete,
            _ => Op::Expiry,
        };
        // some clocks go ahead
        let far = if rng.below(4) == 0 { 20 } else { 1 };
        let (value, skew) = (100 * step as i64 + 1, far * rng.below(9) as u64);
        if let Some((state, d)) = write(m, &members[m], op, value, skew, o, how) {
            members[m] = state.clone();
            states.push(state);
            done.push(d);
        }
    }
    (states, done)
}

/// Every order of `0..n`, or 24 of them where there are more than that.
fn orders(rng: &mut Rng, n: usize) -> Vec<Vec<usize>> {
    if n > 5 {
        let shuffled = |rng: &mut Rng| {
            let mut order: Vec<usize> = (0..n).collect();
            (1..n).rev().for_each(|i| order.swap(i, rng.below(i + 1)));
            order
        };
        return (0..24).map(|_| shuffled(rng)).collect();
    }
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
fn grouped(rng: &mut Rng, states: &[MergeState], o: &JoinOptions, how: How) -> MergeState {
    let mut left = states.to_vec();
    left.push(rng.pick(states).clone());
    while left.len() > 1 {
        let a = left.swap_remove(rng.below(left.len()));
        let b = left.swap_remove(rng.below(left.len()));
        left.push(rejoin(&a, &b, o, how));
    }
    left.remove(0)
}

/// What members hold that heard of all states, each in an order of its own, or in groups.
fn ends(seed: u64, states: &[MergeState], o: &JoinOptions, how: How) -> Vec<MergeState> {
    let mut rng = Rng(seed | 1 << 40);
    let folded = |order: Vec<usize>| {
        order.iter().fold(MergeState::default(), |s, i| rejoin(&s, &states[*i], o, how))
    };
    let mut all: Vec<MergeState> = orders(&mut rng, states.len()).into_iter().map(folded).collect();
    all.extend((0..8).map(|_| grouped(&mut rng, states, o, how)));
    all
}

/// What some of them hold when each has heard once more from each, as a repair has it.
fn after_a_repair(ends: &[MergeState], o: &JoinOptions, how: How) -> Vec<MergeState> {
    let again = |s: &MergeState| ends.iter().fold(s.clone(), |s, t| rejoin(&s, t, o, how));
    ends.iter().take(6).map(again).collect()
}

/// The newest write, where it had seen every other one and an expiry was made that did not know it, but none that did: what
/// its member showed after it is what everybody must show in the end.
fn stands_whole(done: &[Done]) -> Option<&Done> {
    let is_end = |d: &&Done| matches!(d.op, Op::Delete | Op::Expiry);
    let newest = done.iter().filter(|d| !is_end(d)).max_by_key(|d| d.at)?;
    let unknown = |d: &&Done| d.at != newest.at && !cov(&newest.saw, &d.at);
    let blind: Vec<&Done> = done.iter().filter(unknown).collect();
    let all_blind = blind.iter().all(|d| d.op == Op::Expiry && !cov(&d.saw, &newest.at));
    (!blind.is_empty() && all_blind).then_some(newest)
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
        .filter(|d| matches!(d.op, Op::Insert | Op::InsertOther | Op::Replace | Op::Set("x")))
        .max_by_key(|d| d.at)
        .cloned()?;
    let life = end.regs.iter().find(|(k, r)| k.1 == p("x") && r.stamp == newest.at)?.0.0;
    let expired = done.iter().any(|d| d.op == Op::Expiry && cov(&d.saw, &newest.at));
    (!expired && !end.dead.contains(&life)).then_some(newest)
}

fn retention() -> u64 {
    1_000_000_000
}

/// The seeds of a test: `MANY` of them from `FROM` on where those are set.
fn seeds(many: u64) -> std::ops::Range<u64> {
    let of = |k: &str, d: u64| std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d);
    let from = of("FROM", 1);
    from..from + of("MANY", many)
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
/// lives where those are dropped. This is so where a life asleep keeps what was written after its creation.
#[test]
fn every_order_ends_the_same() {
    let (mut runs, mut joined, mut woke, mut slept) = (0, 0, 0, 0);
    for seed in seeds(3_000) {
        let o = opts(retention()).with_spent_lives_dropped(seed % 2 == 0);
        let steps = 2 + (seed % 4) as usize;
        let how = How::KeepsUpdates;
        let (states, done) = history(seed, steps, &o, how);
        let same =
            |a: &MergeState, b: &MergeState| a == b || o.drops_spent_lives() && lean(a) == lean(b);
        let ends = ends(seed, &states, &o, how);
        joined += ends.len() - 8;
        let (end, doc) = (&ends[0], shown(&ends[0], &o));
        for got in &ends {
            assert!(same(got, end), "seed {seed}\n{done:?}\n{end:?}\n{got:?}");
            assert_eq!(shown(got, &o), doc, "seed {seed}");
        }
        assert!(same(&rejoin(end, end, &o, how), end), "seed {seed}: with itself");
        for s in states.iter().chain([end]) {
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

/// What a count over histories found.
#[derive(Debug, Default)]
struct Found {
    /// Histories with an expiry.
    with: usize,
    /// The order in which a member heard of all of it shows in what is read, or in the bytes of a document that stands.
    read: Vec<u64>,
    bytes: Vec<u64>,
    /// It still does when each has heard once more from each.
    stays: Vec<u64>,
    /// Histories where the newest write must stand as it was told ([`stands_whole`]); where some member shows nothing; where one
    /// lacks a field that was told or has another value there; where one shows them all, and besides a field that was not told
    /// or another order of the fields.
    asked: usize,
    gone: Vec<u64>,
    torn: Vec<u64>,
    more: Vec<u64>,
}

impl Found {
    fn print(&self, how: How) {
        let of = [&self.read, &self.bytes, &self.stays, &self.gone, &self.torn, &self.more];
        println!(
            "{how:?}: {} histories with an expiry, asked for the newest version in {}; [read differs by order, bytes of a standing document do, read still does after a repair, newest gone, torn, whole and more] {:?}, seeds {:?}",
            self.with,
            self.asked,
            of.map(Vec::len),
            of.map(|seeds| &seeds[..seeds.len().min(4)])
        );
    }
}

/// Whether every field that was told shows with its value.
fn has_all_of(shows: &Ordered, told: &Ordered) -> bool {
    let shows: &[(String, OrderedValue)] = shows.as_deref().unwrap_or_default();
    told.iter().flatten().all(|field| shows.contains(field))
}

fn look(
    found: &mut Found,
    seed: u64,
    states: &[MergeState],
    done: &[Done],
    o: &JoinOptions,
    how: How,
) {
    if !done.iter().any(|d| d.op == Op::Expiry) {
        return;
    }
    found.with += 1;
    for s in states {
        let back = MergeState::decode_compact(&s.encode_compact());
        assert!(back.as_ref().is_ok_and(|b| b == s), "seed {seed}: {back:?}\n{s:#?}");
    }
    let ends = ends(seed, states, o, how);
    let docs: Vec<Ordered> = ends.iter().map(|s| shown(s, o)).collect();
    if docs.iter().any(|d| *d != docs[0]) {
        found.read.push(seed);
    }
    if docs.iter().all(Option::is_some) && ends.iter().any(|s| *s != ends[0]) {
        found.bytes.push(seed);
    }
    let after = after_a_repair(&ends, o, how);
    if after.iter().any(|s| shown(s, o) != shown(&after[0], o)) {
        found.stays.push(seed);
    }
    if let Some(d) = stands_whole(done) {
        found.asked += 1;
        if docs.iter().any(Option::is_none) {
            found.gone.push(seed);
        } else if docs.iter().any(|doc| !has_all_of(doc, &d.told)) {
            found.torn.push(seed);
        } else if docs.iter().any(|doc| *doc != d.told) {
            found.more.push(seed);
        }
    }
}

fn found(many: u64, how: How) -> Found {
    let mut found = Found::default();
    for seed in seeds(many) {
        let o = opts(retention()).with_spent_lives_dropped(seed % 4 != 0);
        let (states, done) = history(seed, 3 + (seed % 6) as usize, &o, how);
        look(&mut found, seed, &states, &done, &o, how);
    }
    found.print(how);
    found
}

/// A version that no expiry saw stands as its client was told, with every field, in whatever order everything arrives. A write
/// that marks one life only is found, and so is a life asleep that keeps nothing.
#[test]
fn the_newest_version_stands_whole() {
    let rule = found(1_000, Rule);
    assert!(rule.asked > 60, "premise: {}", rule.asked);
    assert_eq!((rule.gone.len(), rule.torn.len(), rule.stays.len()), (0, 0, 0), "{rule:?}");
    let one = found(1_000, How::MarksOneLife);
    assert!(!one.torn.is_empty(), "{one:?}");
}

/// Two members make an expired document again and have not heard of each other. A client updates the older life, the members
/// meet, a client updates the newer one, and an expiry that has not heard of that takes neither.
#[test]
fn two_lives_that_are_read_as_one_fall_asleep_together() {
    let o = opts(retention()).with_spent_lives_dropped(true);
    for how in [Rule, How::MarksOneLife] {
        let go = |m, held: &MergeState, op, value, skew| {
            write(m, held, op, value, skew, &o, how).unwrap().0
        };
        let first = go(0, &MergeState::default(), Op::Insert, 1, 0);
        let gone = go(0, &first, Op::Expiry, 0, 0);
        let (one, two) = (go(0, &gone, Op::Insert, 10, 0), go(1, &gone, Op::Insert, 20, 5));
        let met = rejoin(&go(0, &one, Op::Set("x"), 555, 20), &two, &o, how);
        let told = go(1, &met, Op::Set("y"), 777, 30);
        let stale = go(2, &met, Op::Expiry, 0, 60);
        let end = shown(&rejoin(&told, &stale, &o, how), &o);
        assert_eq!(end, shown(&rejoin(&stale, &told, &o, how), &o));
        assert_eq!(end == shown(&told, &o), how == Rule, "{how:?}: {end:?}");
    }
}

/// A life that has expired is listed until the document is made again: its vectors are cleaned up by its name.
#[test]
fn a_life_asleep_is_listed_until_the_document_is_made_again() {
    let o = opts(retention()).with_spent_lives_dropped(true);
    let go = |held: &MergeState, op, value| write(0, held, op, value, 0, &o, Rule).unwrap().0;
    let gone = go(&go(&MergeState::default(), Op::Insert, 1), Op::Expiry, 0);
    let again = go(&gone, Op::Insert, 2);
    let life = *again.lives.keys().next_back().unwrap();
    let updated = go(&again, Op::Set("x"), 3);
    let ended = go(&updated, Op::Expiry, 0);
    assert!(ended.lives.contains_key(&life) && shown(&ended, &o).is_none());
    assert!(!go(&ended, Op::Insert, 4).lives.contains_key(&life));
}

/// A state read without its cells cannot tell a life that is awake from one asleep.
#[test]
fn a_state_without_its_cells_does_not_tell_who_is_awake() {
    let o = opts(retention()).with_spent_lives_dropped(true);
    let go = |m, held: &MergeState, op, value| write(m, held, op, value, 0, &o, Rule).unwrap().0;
    let v1 = go(0, &MergeState::default(), Op::Insert, 1);
    let v2 = go(1, &v1, Op::Set("x"), 2);
    let back = rejoin(&go(0, &v1, Op::Expiry, 0), &v2, &o, Rule);
    assert_eq!(shown(&back, &o), shown(&v2, &o));
    let bytes = back.encode_compact();
    let asleep_in = |s: &MergeState| {
        let (s, expiries) = split(s);
        (s.lives.len(), asleep(&s, &expiries).len())
    };
    assert_eq!(asleep_in(&MergeState::decode_compact(&bytes).unwrap()), (1, 0));
    assert_eq!(asleep_in(&MergeState::decode_without_cells(&bytes).unwrap()), (1, 1));
}

/// What the lives asleep leave out is never missed: with the cells of their creation kept, every member reads the same.
#[test]
fn what_a_life_asleep_leaves_out_is_not_missed() {
    let how = How::KeepsUpdates;
    for seed in seeds(3_000) {
        let o = opts(retention()).with_spent_lives_dropped(seed % 2 == 0);
        let (thin, done) = history(seed, 5, &o, how);
        let (full, _) = history(seed, 5, &o, How::KeepsAll);
        assert_eq!(thin.len(), full.len());
        let mut rng = Rng(seed | 1 << 41);
        for _ in 0..6 {
            let (mut a, mut b) = (MergeState::default(), MergeState::default());
            for _ in 0..4 {
                let i = rng.below(thin.len());
                a = rejoin(&a, &thin[i], &o, how);
                b = rejoin(&b, &full[i], &o, How::KeepsAll);
                assert_eq!(shown(&a, &o), shown(&b, &o), "seed {seed}\n{done:#?}");
            }
        }
    }
}

/// What it keeps is needed: without the updates, or without the first inserts, the end depends on the order.
#[test]
fn a_life_asleep_that_forgets_what_it_must_keep_is_found() {
    let o = opts(retention());
    for how in [How::KeepsNoUpdates, How::ForgetsFirsts] {
        let differs = |seed: &u64| {
            let (states, _) = history(*seed, 5, &o, how);
            let ends: Vec<Ordered> =
                ends(*seed, &states, &o, how).iter().map(|s| shown(s, &o)).collect();
            ends.iter().any(|end| *end != ends[0])
        };
        let found = seeds(4_000).filter(differs).count();
        println!("{how:?}: {found} of 4000 histories");
        assert!(found > 5, "{how:?}: {found}");
    }
}

/// The document after `rounds` in which it is made, updated and ended, made once more; its tombstone before that; and all
/// states that the log holds.
fn after_rounds(rounds: usize, end: Op, wide: usize, o: &JoinOptions, how: How) -> [usize; 3] {
    let (mut s, mut log, mut last) = (MergeState::default(), 0, 0);
    for i in 0..rounds as i64 {
        for op in [Op::Insert, Op::Set("x"), end] {
            if op == Op::Set("x") && wide == 0 {
                continue;
            }
            let mut made =
                write(0, &s, op, if op == Op::Insert { i } else { -i - 1 }, 0, o, how).unwrap().0;
            if op == Op::Set("x") && wide > 1 {
                let newest = made.vv[&wid(0)];
                for r in made.regs.values_mut().filter(|r| r.stamp.hlc == newest) {
                    r.value = Value::String("v".repeat(wide));
                }
            }
            last = made.encode_compact().len();
            log += last;
            s = made;
        }
    }
    [write(0, &s, Op::Insert, 0, 0, o, how).unwrap().0.encode_compact().len(), last, log]
}

/// A document that is made, updated and expired over and over holds what was written to it once at the most, however often that
/// was; with the updates kept it grows by them each time, by a line a round and not by the square of the rounds.
#[test]
fn a_document_that_expires_over_and_over_stays_small() {
    let o = opts(retention()).with_spent_lives_dropped(true);
    for wide in [0, 1, 16 * 1024] {
        for rounds in [1, 10, 40, 80] {
            let [deleted, kept, rule] =
                [(Op::Delete, Rule), (Op::Expiry, How::KeepsUpdates), (Op::Expiry, Rule)]
                    .map(|(end, how)| after_rounds(rounds, end, wide, &o, how));
            println!(
                "update of {wide} bytes, {rounds} rounds, [made again, tombstone, all in the log]: deleted {deleted:?}, expired {rule:?}, with the updates kept {kept:?}"
            );
            assert!(rule[0] <= deleted[0] + deleted[0] / 5, "{rule:?} {deleted:?}");
            assert!(rule[1] <= deleted[1] + wide + 200, "{rule:?} {deleted:?}");
        }
        let [few, many] =
            [40, 80].map(|n| after_rounds(n, Op::Expiry, wide, &o, How::KeepsUpdates)[0]);
        assert!(many < few * 9 / 4, "{few} {many}");
    }
}

/// An expiry goes when retention has passed, and what it put to sleep goes with it: nothing comes back by that.
#[test]
fn a_life_asleep_goes_with_its_expiry() {
    let o = opts(1_000);
    for how in [Rule, How::KeepsUpdates] {
        let v1 = write(0, &MergeState::default(), Op::Insert, 1, 0, &o, how).unwrap().0;
        let v2 = write(1, &v1, Op::Set("x"), 2, 5, &o, how).unwrap().0;
        let expired = write(2, &v2, Op::Expiry, 0, 5, &o, how).unwrap().0;
        assert_eq!((shown(&expired, &o), expired.lives.len(), expired.regs.len()), (None, 1, 1));
        let mut later = MergeState::default();
        later.vv.insert(wid(1), Hlc::new(expired.max_vv().wall_ms + 1_001, 0));
        for s in [
            rejoin(&expired, &later, &o, how),
            rejoin(&later, &expired, &o, how),
            rejoin(&rejoin(&later, &v2, &o, how), &expired, &o, how),
        ] {
            let left = (s.lives.len(), s.regs.len(), s.ords.len(), s.deletes.len());
            assert_eq!((left, shown(&s, &o)), ((0, 0, 0, 0), None));
        }
    }
}

/// A write that no expiry saw shows wherever everything has arrived. Under the join as it is, with the expiry an
/// ordinary delete, the same histories lose it, and the expiry reads there as an ordinary delete in either form.
#[test]
fn a_write_no_expiry_saw_shows_in_the_end() {
    let o = opts(retention());
    for (how, many) in [(Rule, 5_000), (How::KeepsUpdates, 20_000)] {
        let (mut held, mut lost_today) = (0, 0);
        for seed in seeds(many) {
            let (states, done) = history(seed, 5, &o, how);
            let all = |s: MergeState, t: &MergeState| rejoin(&s, t, &o, how);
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
                        vv.insert(
                            d.writer,
                            d.hlc.max(vv.get(&d.writer).copied().unwrap_or(Hlc::ZERO)),
                        );
                    }
                    join(&s, &t, &o).0
                })
            };
            let (as_a_delete, as_it_is) = (today(true), today(false));
            assert_eq!(
                as_a_delete.ordered_document(&o),
                as_it_is.ordered_document(&o),
                "seed {seed}"
            );
            assert_eq!(as_a_delete.dead, as_it_is.dead, "seed {seed}");
            lost_today += usize::from(as_it_is.ordered_document(&o).is_none());
        }
        println!(
            "{how:?}: {held} histories with an expiry and a write it did not see; the join as it is loses {lost_today}"
        );
        let (some, few) = (many as usize / 20, many as usize / 40);
        assert!(held > some && lost_today > few, "premise: {held}, {lost_today}");
    }
}

/// A member that ran an older build for a while took expiries for deletes and marked lives dead. The others do not
/// believe that, so no document goes that no expiry saw. That member lost the fields of such a life, and whoever hears of it
/// first through it can lack one until a repair: then all show the same.
#[test]
fn a_mark_of_death_that_only_an_expiry_explains_is_not_believed() {
    for how in [Rule, How::BelievesTheDead] {
        let mut found = Found::default();
        for seed in seeds(1_000) {
            let o = opts(retention()).with_spent_lives_dropped(seed % 4 != 0);
            let (states, done) = history_with_one_that_goes_back(seed, 8, &o, how, 3..7);
            if states.len() > done.len() {
                look(&mut found, seed, &states, &done, &o, how);
            }
        }
        found.print(how);
        assert!(found.asked > 40, "premise: {}", found.asked);
        if how == Rule {
            assert_eq!((found.gone.len(), found.stays.len()), (0, 0), "{found:?}");
        } else {
            assert!(!found.gone.is_empty());
        }
    }
}

/// The cases by name.
#[test]
fn the_cases_of_an_expiry() {
    let o = opts(retention());
    for how in [Rule, How::KeepsUpdates] {
        let go = |m, held: &MergeState, op, value| write(m, held, op, value, 0, &o, how).unwrap().0;
        let both = |a: &MergeState, b: &MergeState| {
            let (ab, ba) = (rejoin(a, b, &o, how), rejoin(b, a, &o, how));
            assert!(ab == ba);
            shown(&ab, &o).map(|d| {
                d.into_iter()
                    .filter_map(|(f, v)| match v {
                        OrderedValue::Leaf(Value::Int64(n)) if f != "_id" => Some((f, n)),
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
        assert_eq!(both(&rejoin(&e1, &e1b, &o, how), &v2), doc(2, 1, 1));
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
        assert_eq!(both(&rejoin(&deleted, &e1b, &o, how), &v2), None);
    }
}

/// The bytes of a tombstone: as a delete leaves it, and as an expiry does.
#[test]
fn the_bytes_of_an_expired_document() {
    let o = opts(retention());
    let names: Vec<String> = (0..12).map(|i| format!("field_{i}")).collect();
    let id = [("_id", Value::Int64(1))];
    let fields: Vec<(&str, Value)> = id
        .into_iter()
        .chain(names.iter().map(|n| (n.as_str(), Value::String("some value".into()))))
        .collect();
    let mut w = Writer::new(wid(0), o.clone());
    w.insert(&fl(&fields), 0).unwrap();
    for (what, sets) in [("never updated", 0), ("1 of 12 fields updated", 1), ("all updated", 11)] {
        for name in names.iter().take(sets) {
            let value = Value::String(format!("another {sets}"));
            w.write_set(&p(name), value, 0).unwrap();
        }
        let live = w.state.encode_compact().len();
        let expiry = write(0, &w.state, Op::Expiry, 0, 0, &o, Rule).unwrap().0;
        let delete = write(0, &w.state, Op::Delete, 0, 0, &o, Rule).unwrap().0;
        let (expiry, delete) = (expiry.encode_compact().len(), delete.encode_compact().len());
        println!("{what}: live {live}, deleted {delete}, expired {expiry} bytes");
        if sets == 0 {
            assert!(expiry <= delete + 16, "{expiry} against {delete}");
        }
    }
}
