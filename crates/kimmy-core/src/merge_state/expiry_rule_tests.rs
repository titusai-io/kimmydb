//! The rule of [`super::expiry`]: an expiry ends only the version it saw.
//!
//! The tests run writes, deletes and expiries on members that know of one another what chance gives them, join the states in
//! many orders and check the answer against the operations themselves.
//!
//! The rule is here once more as a model over the join of the writes ([`How::Model`]), written to be read and not to be
//! fast. [`the_product_does_what_the_model_does`] holds the two together, and the rules that are wrong on purpose, or that
//! were not taken, are variants of the model.
//!
//! A life asleep keeps its name and what was written after its creation until the document is made again, and then it
//! goes whole. If it kept its updates ([`How::KeepsUpdates`]) a document that expires over and over would hold all of them.
//! A member that was apart and wrote to the old life wakes it, and whoever has left it out reads what else was written to it
//! in the entry of the expiry ([`hear`]). A member that took the document as a state and not by its entries has no such
//! entry; it can lack an update that the expiry had seen until a repair joins the two.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use super::expiry::Expired;
use super::join::join_writes;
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
    /// As the product has it.
    Rule,
    /// The same without a look into the entry of an expiry.
    NeverLooks,
    /// The same as [`How::NeverLooks`], by the model.
    Model,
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

/// The lives of a state without expiries of which one of `vectors` covers every cell.
fn covered(s: &MergeState, vectors: &[&Vv]) -> BTreeSet<MStamp> {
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

/// The lives of a state without expiries that those of `expiries` which `named` names put to sleep; and those that one of
/// them saw stand beside another life. Such lives sleep together or not at all. A life that had ended by an expiry which the
/// maker of another one had seen did not stand any more.
fn asleep_by(
    s: &MergeState,
    expiries: &Expiries,
    named: impl Fn(&MStamp) -> bool,
) -> (BTreeSet<MStamp>, BTreeSet<MStamp>) {
    let named: Vec<(&MStamp, &Vv)> = expiries.iter().filter(|(e, _)| named(e)).collect();
    let vectors: Vec<&Vv> = named.iter().map(|(_, vv)| *vv).collect();
    asleep_together(s, &named, &covered(s, &vectors))
}

/// [`asleep_by`] where of the lives of `s` those in `covered` have no cell that the expiries `named` had not seen.
fn asleep_together(
    s: &MergeState,
    named: &[(&MStamp, &Vv)],
    covered: &BTreeSet<MStamp>,
) -> (BTreeSet<MStamp>, BTreeSet<MStamp>) {
    let (mut asleep, mut together) = (BTreeSet::new(), BTreeSet::new());
    for (e, vv) in named {
        let saw: Vec<MStamp> =
            s.lives.keys().filter(|l| !s.dead.contains(l) && cov(vv, l)).copied().collect();
        let had_ended = |l: &MStamp| {
            named.iter().any(|(other, vv)| {
                other != e
                    && cov(vv, l)
                    && saw.iter().any(|life| s.lives[life].seen.contains(other))
            })
        };
        let stood: BTreeSet<MStamp> = saw.iter().filter(|l| !had_ended(l)).copied().collect();
        if stood.len() > 1 {
            together.extend(&stood);
        }
        if stood.is_subset(covered) {
            asleep.extend(stood);
        }
    }
    (asleep, together)
}

/// The lives that no reader sees. One whose cells a member of an older build has dropped is one of them: until the document
/// comes again from a member that has them there is nothing to show.
fn asleep(s: &MergeState, expiries: &Expiries) -> BTreeSet<MStamp> {
    let mut asleep = asleep_by(s, expiries, |_| true).0;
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
        seen.into_iter().flat_map(|seen| asleep_by(s, expiries, |e| seen.contains(e)).0).collect();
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
    let together = asleep_by(s, expiries, |_| true).1;
    let thinned = |life: &MStamp| asleep.contains(life) && !together.contains(life);
    s.regs.retain(|k, r| !thinned(&k.0) || r.stamp != k.0 || counted.contains(k));
    s.ords.retain(|k, x| !thinned(&k.0) || ord_stamps(x).iter().any(|st| *st != k.0));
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

/// The stamps of the cells that a state holds of a life.
fn cells_of(s: &MergeState, life: &MStamp) -> Vec<MStamp> {
    let regs = s.regs.iter().filter(|(k, _)| k.0 == *life).map(|(_, r)| r.stamp);
    let slots = s.slots.iter().filter(|(k, _)| k.0 == *life).map(|(_, v)| v.stamp);
    let ords = s.ords.iter().filter(|(k, _)| k.0 == *life).flat_map(|(_, x)| ord_stamps(x));
    regs.chain(slots).chain(ords).collect()
}

/// The cells of a life that one of the two states has left out whole, and had seen all of, do not keep it awake: that one knew
/// that they are over. They go, if the life sleeps without them: one that stood beside a life that is awake wakes with that.
fn drop_what_is_known(a: &mut MergeState, b: &mut MergeState, expiries: &Expiries) {
    let mut names = a.clone();
    for (life, made) in &b.lives {
        names.lives.entry(*life).or_insert_with(|| made.clone());
    }
    names.dead.extend(&b.dead);
    let of = |s: &MergeState, t: &MergeState| {
        let known = |l: &&MStamp| {
            let cells = cells_of(t, l);
            cells_of(s, l).is_empty()
                && !cells.is_empty()
                && cells.iter().chain([*l]).all(|at| cov(&s.vv, at))
                && expiries.iter().any(|(e, saw)| cov(&s.vv, e) && cov(saw, l))
        };
        let lives = t.lives.keys().filter(|l| !names.dead.contains(l));
        lives.filter(known).copied().collect::<Vec<_>>()
    };
    let known = [of(a, b), of(b, a)].concat();
    let seen = |at: &MStamp| expiries.values().any(|saw| cov(saw, at));
    let is_covered = |l: &&MStamp| {
        let mut cells = [&*a, &*b].into_iter().flat_map(|s| cells_of(s, l));
        seen(l) && (known.contains(l) || cells.all(|at| seen(&at)))
    };
    let covered: BTreeSet<MStamp> = names.lives.keys().filter(is_covered).copied().collect();
    let named: Vec<(&MStamp, &Vv)> = expiries.iter().collect();
    let asleep = asleep_together(&names, &named, &covered).0;
    for life in known.iter().filter(|l| asleep.contains(l)) {
        drop_cells(a, life);
        drop_cells(b, life);
    }
}

/// The rule: the join of what is no expiry, the union of the expiries, and what they put to sleep. The records of losses are
/// left out: which member makes one depends on what it heard first.
fn rejoin(s: &MergeState, t: &MergeState, o: &JoinOptions, how: How) -> MergeState {
    if matches!(how, Rule | How::NeverLooks) {
        let mut out = join(s, t, o).0;
        out.losses.clear();
        return out;
    }
    let ((mut a, mut expiries), (mut b, more)) = (split(s), split(t));
    if how == How::KeepsUpdates {
        // one of the two may have left out what a life had seen
        for (life, made) in a.lives.iter_mut() {
            made.seen.extend(b.lives.get(life).into_iter().flat_map(|made| &made.seen));
        }
    }
    expiries.extend(more);
    if how != How::KeepsAll {
        drop_what_is_known(&mut a, &mut b, &expiries);
    }
    let expired = Expired { expiries, ..Expired::default() };
    let mut out = join_writes(a, Cow::Owned(b), o, &expired).0;
    let mut expiries = expired.expiries;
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
    if expiries.is_empty() {
        // as the store has it
        let bare =
            |life: &&MStamp| !out.dead.contains(*life) && !out.ords.contains_key(&id_of(**life));
        for life in out.lives.keys().filter(bare).copied().collect::<Vec<_>>() {
            drop_life(&mut out, &life);
        }
    }
    out.deletes.extend(expiries);
    out.losses.clear();
    out
}

/// A member that holds `s` takes in the entry `t`. It has the entries `log`.
fn hear<'a>(
    s: &MergeState,
    t: &MergeState,
    log: impl Iterator<Item = &'a Done> + Clone,
    o: &JoinOptions,
    how: How,
) -> MergeState {
    if how != Rule {
        return rejoin(s, t, o, how);
    }
    let entry = |at: &MStamp| {
        let of = log.clone().find(|d| d.at == *at);
        Ok::<_, std::convert::Infallible>(of.map(|d| d.left.clone()))
    };
    let Ok((t, _)) = t.clone().with_what_was_left_out(s, o, entry);
    rejoin(s, &t, o, how)
}

/// What a reader sees: the state without its expiries and without what they put to sleep.
fn shown(s: &MergeState, o: &JoinOptions) -> Ordered {
    let read = s.ordered_document(o);
    assert_eq!(read, shown_by_model(s, o));
    read
}

fn shown_by_model(s: &MergeState, o: &JoinOptions) -> Ordered {
    let (mut s, expiries) = split(s);
    for life in asleep(&s, &expiries) {
        drop_life(&mut s, &life);
    }
    s.ordered_document(o)
}

/// The write `at` leaves its stamp in every life that stands. In the one it wrote to that is what it wrote; in each other one
/// it is the newest candidate of the order entry of `_id`, which no read looks at, since that field has an earlier one.
fn mark_every_life(s: &mut MergeState, at: MStamp, o: &JoinOptions) {
    let mut lives = s.alive(o);
    let wrote = s.ords[&id_of(lives.pop().expect("the one it wrote to"))].last;
    let wrote = wrote.filter(|(newest, _)| *newest == at).map(|(_, pos)| pos);
    for life in lives {
        let id = s.ords.get_mut(&id_of(life)).expect("every life has an _id");
        let (newest, pos) = id.last.expect("no write takes the _id away");
        assert!(newest < at);
        id.last = Some((at, wrote.unwrap_or(pos)));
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
    /// The state it left, which its entry carries.
    left: MergeState,
}

fn in_map(name: &str) -> Path {
    p("m").child(name).unwrap()
}

/// One operation of a client on what `w` holds. `None` when the document does not allow it.
fn operate(w: &mut Writer, op: Op, value: i64, skew: u64) -> Option<MStamp> {
    let n = Value::Int64(value);
    let map = || Value::Document(vec![("a".into(), n.clone()), ("c".into(), n.clone())]);
    let id = ("_id", Value::Int64(1));
    let written = match op {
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
        Op::Delete => w.write_delete(skew),
        Op::Expiry => w.write_expiry(skew),
    }?;
    Some(written.stamp)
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
    if matches!(how, Rule | How::NeverLooks) {
        let mut w = Writer::from_state(wid(member), held.clone(), o.clone());
        let at = operate(&mut w, op, value, skew)?;
        w.state.losses.clear();
        let told = shown(&w.state, o);
        let left = w.state.clone();
        return Some((w.state, Done { op, at, value, saw: held.vv.clone(), told, left }));
    }
    // The writer sees what a reader sees, and the lives it makes name the expiries.
    let (mut view, expiries) = split(held);
    let slept = asleep(&view, &expiries);
    for life in &slept {
        drop_life(&mut view, life);
    }
    for (life, made) in view.lives.iter_mut() {
        if !view.dead.contains(life) {
            made.seen.extend(expiries.keys());
        }
    }
    view.deletes.extend(expiries);
    let mut w = Writer::from_state(wid(member), view, opts(o.retention));
    let at = operate(&mut w, if op == Op::Expiry { Op::Delete } else { op }, value, skew)?;
    let made = if op == Op::Expiry {
        let mut made = held.clone();
        made.deletes.insert(at, held.vv.clone());
        made.vv.insert(at.writer, at.hlc);
        made
    } else {
        if op != Op::Delete {
            // the product has marked them already, which no read tells
            let marked = w.state.clone();
            for life in w.state.alive(o).into_iter().rev().skip(1) {
                let id = w.state.ords.get_mut(&id_of(life)).unwrap();
                id.last = held.ords[&id_of(life)].last;
            }
            assert_eq!(w.state.ordered_document(o), marked.ordered_document(o));
            if how != How::MarksOneLife {
                mark_every_life(&mut w.state, at, o);
            }
        }
        // the lives that the document had have seen what they had
        for (life, made) in w.state.lives.iter_mut() {
            if let Some(had) = held.lives.get(life) {
                made.seen.clone_from(&had.seen);
            }
        }
        // it has left out nothing that it held
        for life in &slept {
            let (out, of) = (&mut w.state, held);
            out.lives.insert(*life, of.lives[life].clone());
            out.regs.extend(of.regs.clone().into_iter().filter(|(k, _)| k.0 == *life));
            out.slots.extend(of.slots.clone().into_iter().filter(|(k, _)| k.0 == *life));
            out.gens.extend(of.gens.clone().into_iter().filter(|(k, _)| k.0 == *life));
            out.ords.extend(of.ords.clone().into_iter().filter(|(k, _)| k.0 == *life));
        }
        w.state
    };
    let mut state = rejoin(held, &made, o, how);
    if o.drops_spent_lives() {
        state.drop_spent_lives(o);
    }
    let told = shown(&state, o);
    let left = state.clone();
    Some((state, Done { op, at, value, saw: held.vv.clone(), told, left }))
}

/// The state with its expiries as deletes that end everything: how an older build reads it.
fn as_deletes(s: &MergeState) -> MergeState {
    let mut s = s.clone();
    for (d, saw) in s.deletes.iter_mut() {
        let own = saw.entry(d.writer).or_insert(d.hlc);
        *own = (*own).max(d.hlc);
    }
    s
}

/// What an older build makes of two states. It hands an expiry on as it came.
fn join_as_before(s: &MergeState, t: &MergeState, o: &JoinOptions) -> MergeState {
    let mut out = join(&as_deletes(s), &as_deletes(t), o).0;
    out.losses.clear();
    for (d, saw) in s.deletes.iter().chain(&t.deletes) {
        out.deletes.entry(*d).and_modify(|kept| kept.clone_from(saw));
    }
    out
}

/// `steps` operations on four members: the state each left, and what it was.
fn history(seed: u64, steps: usize, o: &JoinOptions, how: How) -> (Vec<MergeState>, Vec<Done>) {
    let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let (mut states, mut done): (Vec<MergeState>, Vec<Done>) = (Vec::new(), Vec::new());
    let mut members = vec![MergeState::default(); 4];
    // the writes each has heard of
    let mut logs: Vec<BTreeSet<MStamp>> = vec![BTreeSet::new(); 4];
    for step in 0..steps {
        let m = rng.below(4);
        // it hears of what chance gives it, the first write more often than not
        for (i, s) in states.iter().enumerate() {
            if rng.below(if i == 0 { 5 } else { 2 }) != 0 {
                let log = done.iter().filter(|d| logs[m].contains(&d.at));
                members[m] = hear(&members[m], s, log, o, how);
                logs[m].extend(done.iter().find(|d| d.left == *s).map(|d| d.at));
            }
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
            logs[m].insert(d.at);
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

/// What members hold that heard of all of it: each by its entries in an order of its own, and then some that took states of one
/// another.
fn ends(
    seed: u64,
    states: &[MergeState],
    done: &[Done],
    o: &JoinOptions,
    how: How,
) -> (Vec<MergeState>, Vec<MergeState>) {
    let mut rng = Rng(seed | 1 << 40);
    let made: Vec<Option<&Done>> =
        states.iter().map(|s| done.iter().find(|d| d.left == *s)).collect();
    let folded = |order: Vec<usize>| {
        let mut held = MergeState::default();
        for (n, i) in order.iter().enumerate() {
            let log = order[..n].iter().filter_map(|i| made[*i]);
            held = hear(&held, &states[*i], log, o, how);
        }
        held
    };
    let by_entries = orders(&mut rng, states.len()).into_iter().map(folded).collect();
    (by_entries, (0..8).map(|_| grouped(&mut rng, states, o, how)).collect())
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

/// The product's join and its writers leave the state that the model leaves, cell by cell.
#[test]
fn the_product_does_what_the_model_does() {
    let (mut states, mut joins, mut with) = (0, 0, 0);
    for seed in seeds(1_500) {
        let o = opts(retention()).with_spent_lives_dropped(seed % 4 != 0);
        let steps = 3 + (seed % 6) as usize;
        let ran = |how| history(seed, steps, &o, how);
        let ((by_product, done), (by_model, _)) = (ran(How::NeverLooks), ran(How::Model));
        assert_eq!(by_product, by_model, "seed {seed}");
        with += usize::from(done.iter().any(|d| d.op == Op::Expiry));
        states += by_product.len();
        for s in &by_product {
            for t in &by_product {
                let got = rejoin(s, t, &o, How::NeverLooks);
                assert_eq!(got, rejoin(s, t, &o, How::Model), "seed {seed}");
                joins += 1;
            }
        }
    }
    println!("{states} states and {joins} joins, {with} histories with an expiry");
    assert!(with > 500, "premise: {with}");
}

/// Every order and any grouping of up to five writes, deletes and expiries ends in one state, but for the marks of spent
/// lives where those are dropped. This is so where nothing of a life asleep is left out: which lives sleep is read off what has
/// been heard, in whatever order that was.
#[test]
fn every_order_ends_the_same() {
    let (mut runs, mut joined, mut woke, mut slept) = (0, 0, 0, 0);
    for seed in seeds(700) {
        let o = opts(retention()).with_spent_lives_dropped(seed % 2 == 0);
        let steps = 2 + (seed % 4) as usize;
        let how = How::KeepsAll;
        let (states, done) = history(seed, steps, &o, how);
        let same =
            |a: &MergeState, b: &MergeState| a == b || o.drops_spent_lives() && lean(a) == lean(b);
        let (mut ends, by_states) = ends(seed, &states, &done, &o, how);
        joined += ends.len();
        ends.extend(by_states);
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
    assert!(woke > 120 && slept > 120, "premise: both ends are seen, {woke} and {slept}");
}

/// What a count over histories found.
#[derive(Debug, Default)]
struct Found {
    /// Histories with an expiry.
    with: usize,
    /// The order in which a member heard of all of it shows in what is read, or in the bytes of a document that stands.
    read: Vec<u64>,
    bytes: Vec<u64>,
    /// Some member that took a state of another one reads something else.
    by_states: Vec<u64>,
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
        let of = [
            &self.read,
            &self.bytes,
            &self.by_states,
            &self.stays,
            &self.gone,
            &self.torn,
            &self.more,
        ];
        println!(
            "{how:?}: {} histories with an expiry, asked for the newest version in {}; [read differs by order, bytes of a standing document do, read differs where states were taken, still does after a repair, newest gone, torn, whole and more] {:?}, seeds {:?}",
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
    let (mut ends, by_states) = ends(seed, states, done, o, how);
    let mut docs: Vec<Ordered> = ends.iter().map(|s| shown(s, o)).collect();
    if docs.iter().any(|d| *d != docs[0]) {
        found.read.push(seed);
    }
    if docs.iter().all(Option::is_some) && ends.iter().any(|s| *s != ends[0]) {
        found.bytes.push(seed);
    }
    let of_states: Vec<Ordered> = by_states.iter().map(|s| shown(s, o)).collect();
    if of_states.iter().any(|d| *d != docs[0]) {
        found.by_states.push(seed);
    }
    ends.extend(by_states);
    docs.extend(of_states);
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

fn found_seeds(iter: impl Iterator<Item = u64>, how: How, stop: impl Fn(&Found) -> bool) -> Found {
    let mut found = Found::default();
    for seed in iter {
        let o = opts(retention()).with_spent_lives_dropped(seed % 4 != 0);
        let (states, done) = history(seed, 3 + (seed % 6) as usize, &o, how);
        look(&mut found, seed, &states, &done, &o, how);
        if stop(&found) {
            break;
        }
    }
    found.print(how);
    found
}

fn found(many: u64, how: How) -> Found {
    found_seeds(seeds(many), how, |_| false)
}

/// A version that no expiry saw stands as its client was told, with every field, in whatever order everything arrives. A write
/// that marks one life only is found, and so is a life asleep that keeps nothing.
#[test]
fn the_newest_version_stands_whole() {
    let rule = found(550, Rule);
    assert!(rule.asked > 60, "premise: {}", rule.asked);
    assert_eq!((rule.gone.len(), rule.torn.len(), rule.stays.len()), (0, 0, 0), "{rule:?}");
    assert_eq!(rule.read, Vec::<u64>::new(), "who has all entries reads the same");
    let wide = std::env::var_os("MANY").is_some() || std::env::var_os("FROM").is_some();
    let blind = if wide {
        found_seeds(seeds(600), How::NeverLooks, |f| !f.read.is_empty())
    } else {
        found_seeds([123, 250].into_iter(), How::NeverLooks, |_| false)
    };
    assert!(!blind.read.is_empty(), "{blind:?}");
    let one = if wide {
        found_seeds(seeds(600), How::MarksOneLife, |f| !f.torn.is_empty())
    } else {
        found_seeds([448].into_iter(), How::MarksOneLife, |_| false)
    };
    assert!(!one.torn.is_empty(), "{one:?}");
}

/// Where a life stands that an expiry saw, the document reads as if there had been no expiry, with writes at the same time and
/// all: it takes the whole document or nothing of it. If each life slept by itself a document of two lives would come apart
/// where the expiry saw one of two such writes and not the other, since only the newer leaves its mark in both.
#[test]
fn an_expiry_takes_the_whole_document_or_nothing() {
    let (mut asked, mut two, mut by_itself) = (0, 0, 0);
    for seed in seeds(6_000) {
        let o = opts(retention()).with_spent_lives_dropped(true);
        let (states, done) = history(seed, 3 + (seed % 6) as usize, &o, Rule);
        let mut of = states.iter().zip(&done).filter(|(_, d)| d.op == Op::Expiry);
        let (Some((left, expiry)), None) = (of.next(), of.next()) else { continue };
        let end = states.iter().fold(MergeState::default(), |s, t| rejoin(&s, t, &o, Rule));
        let made_after = |l: &MStamp| end.lives[l].seen.contains(&expiry.at);
        let standing = end.alive(&o);
        if standing.iter().any(made_after) || !standing.iter().any(|l| cov(&expiry.saw, l)) {
            continue;
        }
        let mut whole = MergeState::default();
        for mut t in states.iter().cloned() {
            t.deletes.remove(&expiry.at);
            whole = rejoin(&whole, &t, &o, Rule);
        }
        assert_eq!(shown(&end, &o), shown(&whole, &o), "seed {seed}");
        asked += 1;
        two += usize::from(left.lives.len() > left.dead.len() + 1);
        for life in covered(&whole, &[&expiry.saw]) {
            drop_life(&mut whole, &life);
        }
        by_itself += usize::from(whole.ordered_document(&o) != shown(&end, &o));
    }
    println!("{asked} documents, {two} of two lives; each life by itself: {by_itself} come apart");
    assert!(two > 30 && by_itself > 5, "premise: {two} and {by_itself}");
}

/// Two members make an expired document again and have not heard of each other. A client updates the older life, the members
/// meet, a client updates the newer one, and an expiry that has not heard of that takes neither. Its mark in the older life
/// says so, and so does the expiry, which saw both stand.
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
        assert_eq!(end, shown(&told, &o), "{how:?}");
        // each life by itself
        let mut apart = rejoin(&told, &stale, &o, how);
        let expiry = *apart.expiries().last().unwrap().0;
        let saw = apart.deletes.remove(&expiry).unwrap();
        let mut slept = covered(&apart, &[&saw]);
        slept.retain(|life| apart.alive_lives().any(|stands| stands == *life));
        assert_eq!(slept.is_empty(), how == Rule, "{how:?}: {slept:?}");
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
    for seed in seeds(1_500) {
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
    let cases = [
        (How::KeepsNoUpdates, &[23, 39, 60, 123, 137, 211, 250, 255][..]),
        (How::ForgetsFirsts, &[110, 123, 255, 299, 662, 712, 951, 973][..]),
    ];
    for (how, sample) in cases {
        let differs = |seed: &u64| {
            let (states, done) = history(*seed, 5, &o, how);
            let ends: Vec<Ordered> =
                ends(*seed, &states, &done, &o, how).0.iter().map(|s| shown(s, &o)).collect();
            ends.iter().any(|end| *end != ends[0])
        };
        let found = if std::env::var_os("MANY").is_some() || std::env::var_os("FROM").is_some() {
            seeds(4_000).filter(differs).count()
        } else {
            sample.iter().copied().filter(differs).count()
        };
        println!("{how:?}: {found} of {} histories", sample.len());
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
    for wide in [0, 1, 1024] {
        for rounds in [1, 10, 40] {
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
            [20, 40].map(|n| after_rounds(n, Op::Expiry, wide, &o, How::KeepsUpdates)[0]);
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

/// A write that no expiry saw shows wherever everything has arrived. With the expiry an ordinary delete the same histories
/// lose it.
#[test]
fn a_write_no_expiry_saw_shows_in_the_end() {
    let o = opts(retention());
    for (how, many) in [(Rule, 1_250), (How::KeepsUpdates, 5_000)] {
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
            let as_deletes =
                states.iter().fold(MergeState::default(), |s, t| join_as_before(&s, t, &o));
            lost_today += usize::from(as_deletes.ordered_document(&o).is_none());
        }
        println!(
            "{how:?}: {held} histories with an expiry and a write it did not see; as deletes they lose {lost_today}"
        );
        let (some, few) = (many as usize / 20, many as usize / 40);
        assert!(held > some && lost_today > few, "premise: {held}, {lost_today}");
    }
}

/// A client's delete that a life had not seen ends it, and the life stays ended once the delete has passed retention: an expiry
/// that the life had not seen either, made after that, brings nothing back.
#[test]
fn a_delete_that_has_passed_retention_stays_after_an_expiry() {
    let o = opts(400);
    let did = |m, held: &MergeState, op, skew| write(m, held, op, 1, skew, &o, Rule).unwrap().0;
    let made = did(0, &MergeState::default(), Op::Insert, 0);
    let deleted = did(1, &made, Op::Delete, 0);
    // made apart, by a clock that is ahead: the delete ends it
    let apart = did(2, &MergeState::default(), Op::Insert, 99);
    let ended = rejoin(&deleted, &apart, &o, Rule);
    assert_eq!(shown(&ended, &o), None);
    let again = did(3, &ended, Op::Insert, 350);
    assert_eq!(again.deletes.len(), 0, "premise: the delete has passed retention");
    let expired = did(3, &again, Op::Expiry, 0);
    assert_eq!(shown(&expired, &o), None);
    // an update from before the delete, which had not heard of it: the delete ends the life all the same
    let unseen = write(2, &apart, Op::Set("x"), 2, 0, &o, Rule).unwrap().0;
    assert_eq!(shown(&rejoin(&expired, &unseen, &o, Rule), &o), None);
    // and as two members take it from each other
    assert_eq!(shown(&rejoin(&expired, &expired, &o, Rule), &o), None);
    let third = did(1, &expired, Op::Insert, 0);
    let gone = did(1, &third, Op::Expiry, 0);
    assert_eq!(shown(&rejoin(&expired, &gone, &o, Rule), &o), None);
}

/// An expiry is not one of the deletes by which a state drops the lives it need not list (ADR-321).
#[test]
fn an_expiry_does_not_make_a_life_a_spent_one() {
    let o = opts(retention()).with_spent_lives_dropped(true);
    let go = |m, held: &MergeState, op, value| write(m, held, op, value, 0, &o, Rule).unwrap().0;
    let v1 = go(0, &MergeState::default(), Op::Insert, 1);
    let life = *v1.lives.keys().next().unwrap();
    let v2 = go(1, &v1, Op::Set("x"), 2);
    // expired and made again by who has not heard of the update
    let again = go(0, &go(0, &v1, Op::Expiry, 0), Op::InsertOther, 3);
    // (a first insert stays by name)
    let mut left_out = again.clone();
    left_out.lives.remove(&life);
    assert!(!left_out.has_spent(&life), "nothing says that it has ended");
    // the update wakes it, and a client's delete ends both
    let both = rejoin(&again, &v2, &o, Rule);
    assert_eq!(both.alive(&o).len(), 2);
    let ended = go(2, &both, Op::Delete, 0);
    assert_eq!(ended.lives.len(), 2, "each is listed until the document is made again");
    assert!(!ended.has_spent(&life));
    let made = go(2, &ended, Op::Insert, 4);
    assert!(!made.lives.contains_key(&life) && made.has_spent(&life), "as after any delete");
}

/// What is reported lost: not what an expiry had seen, and nothing to a cell that an expiry ended.
#[test]
fn an_expiry_loses_no_write() {
    let o = opts(retention()).with_spent_lives_dropped(true);
    let go = |m, held: &MergeState, op, value, skew| {
        write(m, held, op, value, skew, &o, Rule).unwrap().0
    };
    let losses = |s: &MergeState, t: &MergeState| {
        let of = |s, t| join(s, t, &o).1.into_iter().collect::<Vec<_>>();
        assert_eq!(of(s, t).len(), of(t, s).len());
        of(s, t)
    };
    let gone = go(0, &go(0, &MergeState::default(), Op::Insert, 1, 0), Op::Expiry, 0, 0);
    // two members make it again; the later one expires where nobody has heard of the other
    let (one, two) = (go(0, &gone, Op::InsertOther, 10, 0), go(1, &gone, Op::InsertOther, 20, 50));
    let ended = go(1, &two, Op::Expiry, 0, 0);
    assert_eq!(losses(&one, &two).len(), 3, "premise: each field of the first loses to the second");
    assert_eq!(losses(&one, &ended), vec![], "they stand, since the second is gone");
    assert_eq!(shown(&rejoin(&one, &ended, &o, Rule), &o), shown(&one, &o));
    // with a delete by age of the older the newer stands, and what the older held is not lost to it
    let ended = go(0, &one, Op::Expiry, 0, 0);
    assert_eq!(losses(&ended, &two), vec![]);
    let deleted = go(0, &one, Op::Delete, 0, 0);
    assert_eq!(losses(&deleted, &two).len(), 3, "a client's delete did not know the second");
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

// ---------------------------------------------------------------- what makes members the same again

/// Who looks into the entry of an expiry for what a write that wakes a life lacks.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Looks {
    Nobody,
    Maker,
    Everybody,
}

/// What a cluster did in which every member heard all entries, those too that members sent.
struct Heard {
    ends: Vec<MergeState>,
    /// How many entries each member sent.
    sent: Vec<usize>,
    /// How many of them it sent on an entry whose write each of its expiries had seen.
    on_seen: usize,
}

/// What a member tells carries all it holds, nothing left out: whoever holds the same and takes it in tells nothing, whichever
/// expiry is its own.
fn causes_none(
    seed: u64,
    held: &MergeState,
    told: &MergeState,
    o: &JoinOptions,
    entry: impl Fn(&MStamp) -> Option<MergeState>,
) {
    let same = rejoin(held, told, o, How::NeverLooks);
    for k in 0..4 {
        let found = |at: &MStamp| Ok::<_, std::convert::Infallible>(entry(at));
        let Ok((took, gave)) = told.clone().with_what_was_left_out(&same, o, found);
        let Ok(again) = same
            .to_tell_after(&took, &gave, wid(k), o, |_| Ok::<_, std::convert::Infallible>(None));
        assert_eq!(again, None, "seed {seed}: the maker of member {k}'s expiries");
    }
}

/// Members, what they hold and have heard, and the entries there are.
struct Cluster<'a> {
    o: &'a JoinOptions,
    looks: Looks,
    sends: bool,
    rng: Rng,
    entries: Vec<Done>,
    held: Vec<MergeState>,
    /// The entries each one has, and those which what it holds covers.
    logs: Vec<BTreeSet<usize>>,
    heard: Vec<BTreeSet<usize>>,
    /// Those that are still to come to it, in which order.
    owed: Vec<Vec<usize>>,
    sent: Vec<usize>,
    busy: Vec<usize>,
    seed: u64,
    /// The entries sent on a write that every expiry of the sender had seen.
    on_seen: usize,
}

impl Cluster<'_> {
    /// The member `m` takes in the state `came`, and looks at its own entries for what that left out. Gives what it tells the
    /// others then.
    fn take(&mut self, m: usize, came: MergeState) -> Option<MergeState> {
        let (entries, log) = (&self.entries, &self.logs[m]);
        let of = |at: &MStamp| {
            let of = log.iter().find(|i| entries[**i].at == *at);
            Ok::<_, std::convert::Infallible>(of.map(|i| entries[*i].left.clone()))
        };
        let (everybody, maker) = (self.looks == Looks::Everybody, self.looks == Looks::Maker);
        let entry = |at: &MStamp| match everybody || maker && at.writer == wid(m) {
            true => of(at),
            false => Ok(None),
        };
        let Ok((took, gave)) = came.with_what_was_left_out(&self.held[m], self.o, entry);
        let Ok(tells) = self.held[m].to_tell_after(&took, &gave, wid(m), self.o, of);
        self.held[m] = rejoin(&self.held[m], &took, self.o, How::NeverLooks);
        tells.filter(|_| self.sends)
    }

    fn tell(&mut self, m: usize, mut left: MergeState) {
        let newest = self.held[m].max_vv();
        let at = MStamp { hlc: Hlc::new(newest.wall_ms + 1, 0), writer: wid(m) };
        self.held[m].vv.insert(at.writer, at.hlc);
        left.losses.clear();
        left.vv.insert(at.writer, at.hlc);
        // only a member that made an expiry sends
        let mine = |d: &Done| d.op == Op::Expiry && d.at.writer == wid(m);
        assert!(self.entries.iter().any(mine), "seed {}: member {m}", self.seed);
        let i = self.entries.len();
        self.entries.push(Done {
            op: Op::Set("x"),
            at,
            value: 0,
            saw: Vv::new(),
            told: None,
            left,
        });
        self.sent[m] += 1;
        self.logs[m].insert(i);
        self.heard[m].insert(i);
        causes_none(self.seed, &self.held[m], &self.entries[i].left, self.o, |at| {
            let of = self.logs[m].iter().find(|i| self.entries[**i].at == *at);
            of.map(|i| self.entries[*i].left.clone())
        });
        for other in (0..self.held.len()).filter(|other| *other != m) {
            let place = self.rng.below(self.owed[other].len() + 1);
            self.owed[other].insert(place, i);
            if !self.busy.contains(&other) {
                self.busy.push(other);
            }
        }
    }
}

/// `n` members hear all of it, each what others wrote in an order of its own; some of them take the state of another one on the way, and have no
/// entry of what that covered.
fn cluster(
    seed: u64,
    states: &[MergeState],
    done: &[Done],
    n: usize,
    (looks, sends, pages): (Looks, bool, bool),
    o: &JoinOptions,
) -> Heard {
    let mut rng = Rng(seed | 1 << 47);
    let entries: Vec<Done> =
        states.iter().filter_map(|s| done.iter().find(|d| d.left == *s)).cloned().collect();
    let shuffled = |rng: &mut Rng, m: usize| {
        let mut order: Vec<usize> = (0..m).collect();
        (1..m).rev().for_each(|i| order.swap(i, rng.below(i + 1)));
        order
    };
    // a member that wrote has what it wrote
    let own = |m: usize| {
        entries.iter().enumerate().filter(move |(_, d)| d.at.writer == wid(m)).map(|(i, _)| i)
    };
    let held = (0..n)
        .map(|m| own(m).next_back().map(|i| entries[i].left.clone()).unwrap_or_default())
        .collect();
    let logs: Vec<BTreeSet<usize>> = (0..n).map(|m| own(m).collect()).collect();
    let owed = (0..n).map(|_| shuffled(&mut rng, entries.len())).collect();
    let (heard, sent, busy) = (logs.clone(), vec![0; n], (0..n).collect());
    let mut all = Cluster {
        o,
        looks,
        sends,
        rng,
        entries,
        held,
        logs,
        heard,
        owed,
        sent,
        busy,
        seed,
        on_seen: 0,
    };
    while !all.busy.is_empty() {
        let at = all.rng.below(all.busy.len());
        let m = all.busy[at];
        if pages && all.rng.below(8) == 0 {
            let from = all.rng.below(n);
            let tells = all.take(m, all.held[from].clone());
            let more = all.heard[from].clone();
            all.heard[m].extend(&more);
            if let Some(left) = tells {
                all.tell(m, left);
            }
        }
        let heard_of = all.heard[m].clone();
        all.owed[m].retain(|i| !heard_of.contains(i));
        let Some(i) = all.owed[m].pop() else {
            all.busy.swap_remove(at);
            continue;
        };
        let tells = all.take(m, all.entries[i].left.clone());
        all.logs[m].insert(i);
        all.heard[m].insert(i);
        if let Some(left) = tells {
            let mine = |d: &&Done| d.op == Op::Expiry && d.at.writer == wid(m);
            let had_seen = |d: &Done| cov(&d.saw, &all.entries[i].at);
            all.on_seen += usize::from(all.entries.iter().filter(mine).all(had_seen));
            all.tell(m, left);
        }
    }
    Heard { ends: all.held, sent: all.sent, on_seen: all.on_seen }
}

/// What `n` members did with each history that has an expiry: in how many of them they show different documents in the end, and
/// how many entries they sent.
fn healed(
    n: usize,
    of: impl Iterator<Item = u64>,
    how: (Looks, bool, bool),
) -> (usize, usize, usize) {
    let (mut with, mut differ, mut sent, mut most) = (0, vec![], 0, vec![]);
    let mut on_seen = 0;
    for seed in of {
        let o = opts(retention()).with_spent_lives_dropped(seed % 4 != 0);
        let (states, done) = history(seed, 3 + (seed % 6) as usize, &o, Rule);
        let expiries =
            |m: usize| done.iter().filter(|d| d.op == Op::Expiry && d.at.writer == wid(m)).count();
        if (0..4).all(|m| expiries(m) == 0) {
            continue;
        }
        with += 1;
        let heard = cluster(seed, &states, &done, n, how, &o);
        let first = shown(&heard.ends[0], &o);
        if heard.ends.iter().any(|s| shown(s, &o) != first) {
            differ.push(seed);
        }
        sent += heard.sent.iter().sum::<usize>();
        // each of those the maker sends is on a write that its expiry had not seen
        if how.0 == Looks::Everybody {
            assert_eq!(heard.on_seen, 0, "seed {seed}");
        }
        on_seen += heard.on_seen;
        most.extend(
            (0..n).filter(|m| heard.sent[*m] > expiries(*m)).map(|m| (seed, m, heard.sent[m])),
        );
    }
    println!(
        "{n} members, {how:?}: {with} histories, {} differ {differ:?}, {sent} entries sent, {on_seen} of them on a write that was seen, more than one for an expiry {most:?}",
        differ.len()
    );
    (with, differ.len(), sent)
}

/// Whoever heard of everything shows the same document, without a repair that compares the documents of two members. Two things
/// do that: a member looks into the entry of an expiry for what a write that wakes a life lacks, and the member that made the
/// expiry sends it to those that have the document from a page. With one of them left out members stay apart.
#[test]
fn members_that_heard_of_everything_are_the_same_without_a_repair() {
    for pages in [false, true] {
        let (with, differ, sent) = healed(8, seeds(400), (Looks::Everybody, true, pages));
        assert!(with > 200 && sent > 0);
        assert_eq!(differ, 0, "pages {pages}");
    }
    let known = || {
        [123, 250, 358, 562, 863, 1095, 1529, 1760, 2168, 2530, 2567, 2909, 9329, 12819].into_iter()
    };
    for pages in [false, true] {
        assert!(healed(8, known(), (Looks::Nobody, false, pages)).1 > 0, "pages {pages}");
        assert!(healed(8, known(), (Looks::Nobody, true, pages)).1 > 0, "pages {pages}");
        assert!(healed(8, known(), (Looks::Maker, true, pages)).1 > 0, "pages {pages}");
        assert_eq!(healed(8, known(), (Looks::Everybody, true, pages)).1, 0, "pages {pages}");
    }
    assert!(healed(8, known(), (Looks::Everybody, false, true)).1 > 0);
}

/// The seeds in 30,000 where members ended apart although each had heard of everything. In most of them one of them held an
/// old version awake, by a write that had lost to one that the expiry saw and that it had not heard of, and took a page of a
/// member that had left that version out: it stood again, for everybody once the repair had been there. In others a page
/// brought the write for which a member looks into the entry of the expiry. In the last one only the order of the fields
/// differed, without a page too.
#[test]
fn a_version_that_was_left_out_does_not_come_back_by_a_page() {
    let by_pages = [
        4715, 4889, 9165, 9699, 10659, 12437, 12873, 13439, 15201, 19103, 19889, 21784, 22421,
        28059,
    ];
    let how = |pages| (Looks::Everybody, true, pages);
    let (with, differ, _) = healed(8, by_pages.into_iter(), how(true));
    assert_eq!((with, differ), (by_pages.len(), 0));
    assert_eq!(healed(8, [28059].into_iter(), how(false)).1, 0);

    // Here a member lacks a field and nobody can know it: the one that made the expiry had heard of the write while it held
    // all of the version. The repair that compares two members ends it.
    let o = opts(retention()).with_spent_lives_dropped(true);
    let (states, done) = history(9335, 8, &o, Rule);
    let mut ends = cluster(9335, &states, &done, 8, how(true), &o).ends;
    let are_same = |ends: &[MergeState]| ends.iter().all(|s| shown(s, &o) == shown(&ends[0], &o));
    assert!(!are_same(&ends), "premise");
    for (a, b) in (0..8).flat_map(|a| (0..8).map(move |b| (a, b))) {
        ends[a] = rejoin(&ends[a], &ends[b], &o, How::NeverLooks);
    }
    assert!(are_same(&ends));
}

/// However many members there are: one expiry and one write that it had not seen make one entry, sent by the member that made the
/// expiry. It has made the document again before it hears of that write, so that it has left the ended one out.
#[test]
fn a_hundred_members_send_one_entry_for_an_expiry_and_a_write_it_did_not_see() {
    let o = opts(retention());
    for seed in seeds(20) {
        let mut value = 0;
        let mut did = |m, held: &MergeState, op| {
            value += 1;
            write(m, held, op, value, 0, &o, Rule).unwrap()
        };
        let (made, insert) = did(0, &MergeState::default(), Op::Insert);
        let (updated, update) = did(1, &made, Op::Set("only"));
        let (gone, expiry) = did(2, &updated, Op::Expiry);
        let (_, remade) = did(2, &gone, Op::Insert);
        let (_, unseen) = did(3, &made, Op::Set("x"));
        let done = [insert, update, expiry, remade, unseen];
        let states: Vec<MergeState> = done.iter().map(|d| d.left.clone()).collect();
        let heard = cluster(seed, &states, &done, 100, (Looks::Everybody, true, false), &o);
        let first = shown(&heard.ends[0], &o);
        assert!(first.is_some(), "premise: the document made again stands");
        assert!(heard.ends.iter().all(|s| shown(s, &o) == first), "seed {seed}");
        assert_eq!((heard.sent[2], heard.sent.iter().sum::<usize>()), (1, 1), "seed {seed}");
    }
    let (_, differ, _) = healed(100, seeds(20), (Looks::Everybody, true, true));
    assert_eq!(differ, 0);
}

/// However many members there are, only the one that made the expiry sends anything, and that once: also where each of the others
/// has woken the document from a page, without an update that the expiry had seen, and writes to it.
#[test]
fn a_hundred_members_that_woke_the_document_send_one_entry_between_them() {
    let o = opts(retention());
    let (mut with, mut told) = (0, 0);
    for seed in seeds(4) {
        let mut value = 0;
        let mut did = |m, held: &MergeState, op| {
            value += 1;
            write(m, held, op, value, 0, &o, Rule).unwrap()
        };
        let (made, insert) = did(4, &MergeState::default(), Op::Insert);
        let (updated, update) = did(0, &made, Op::Set("only"));
        let (gone, expiry) = did(1, &updated, Op::Expiry);
        let (again, remade) = did(2, &gone, Op::Insert);
        let (_, unseen) = did(3, &made, Op::Set("x"));
        let woken = rejoin(&again, &unseen.left, &o, How::NeverLooks);
        assert!(shown(&woken, &o) != shown(&rejoin(&woken, &gone, &o, How::NeverLooks), &o));
        let mut done = vec![insert, update, expiry, remade, unseen];
        done.extend((5..100).map(|m| did(m, &woken, Op::Set("x")).1));
        let states: Vec<MergeState> = done.iter().map(|d| d.left.clone()).collect();
        let heard = cluster(seed, &states, &done, 100, (Looks::Everybody, true, false), &o);
        let first = shown(&heard.ends[0], &o);
        assert!(heard.ends.iter().all(|s| shown(s, &o) == first), "seed {seed}");
        assert_eq!(heard.sent.iter().sum::<usize>(), heard.sent[1]);
        assert!(heard.sent[1] <= 1, "seed {seed}: {}", heard.sent[1]);
        told += heard.sent[1];
        with += 1;
    }
    assert!(told > with / 2, "{told} of {with}");
    let (_, differ, _) = healed(100, seeds(4), (Looks::Everybody, true, true));
    assert_eq!(differ, 0);
}
