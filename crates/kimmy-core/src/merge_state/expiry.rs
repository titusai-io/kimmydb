//! An expiry ends only the version it was decided on (ADR-335).
//!
//! A delete that a client sends ends the document. A delete by age (the TTL pass) is decided on what one member holds,
//! and a newer version may be on its way. So it names what its member had seen: its version vector does **not** cover its
//! own stamp. The vector of every other delete does, and that tells the two apart; the form is the one every state has.
//!
//! The join takes the expiries as a set that only grows, and otherwise does not read them. A life is **asleep** when every
//! cell of it is covered by the vector of some expiry; nobody reads it or writes to it. A write that no expiry saw leaves a
//! cell none covers, so its life stays awake, or wakes, wherever the two meet. Asleep is read off the joined state and is
//! not stored, so the order in which a member hears of things does not count. A state that has left out such a life says so by
//! what it had seen: a member that holds the life awake, because it has not heard of all that, puts it to sleep with it
//! ([`known_to_sleep`]).
//!
//! What a state keeps of a life asleep is in [`MergeState::settle`]. A write leaves its stamp in every life that stands
//! ([`MergeState::mark_standing_lives`]), and lives that an expiry saw stand together sleep together or not at all
//! ([`put_to_sleep`]): they are read as one document.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;

use super::join::{JoinOptions, LossCounts, join_into, join_writes};
use super::ord::{FieldOrd, OrdAt};
use super::state::{Life, LifeKind, MergeState, Vv, cov};
use super::types::{LossKey, MStamp, Path, WriterId};
use crate::hlc::Hlc;

/// The expiries of a state: the stamp of each and what its member had seen.
pub(super) type Expiries = BTreeMap<MStamp, Vv>;

/// What the join of the writes of two states has to know of the expiries that were taken out of them.
#[derive(Default)]
pub(super) struct Expired {
    pub(super) expiries: Expiries,
    /// What they had seen, taken together.
    pub(super) seen: Vv,
    /// The lives that they put to sleep, by the cells of both states.
    pub(super) asleep: BTreeSet<MStamp>,
}

static ID: LazyLock<OrdAt> =
    LazyLock::new(|| OrdAt::Field(Path::flat("_id").expect("`_id` is a path")));

/// The key of the order entry of the `_id` of a life: a write that makes a life has it, and none takes it away.
fn id_of(life: MStamp) -> (MStamp, OrdAt) {
    (life, ID.clone())
}

/// The newest stamp of each writer in all of `vectors`: it covers a stamp if one of them does.
fn all_of<'a>(vectors: impl IntoIterator<Item = &'a Vv>) -> Vv {
    let mut all = Vv::new();
    for (writer, hlc) in vectors.into_iter().flatten() {
        note(&mut all, &MStamp { hlc: *hlc, writer: *writer });
    }
    all
}

fn note(vector: &mut Vv, stamp: &MStamp) {
    let newest = vector.entry(stamp.writer).or_insert(Hlc::ZERO);
    *newest = (*newest).max(stamp.hlc);
}

fn covers(vector: &Vv, all: &Vv) -> bool {
    all.iter().all(|(writer, hlc)| vector.get(writer).is_some_and(|seen| seen >= hlc))
}

/// The stamps an order entry holds.
fn stamps_of(entry: &FieldOrd) -> impl Iterator<Item = MStamp> + '_ {
    entry
        .firsts
        .values()
        .map(|cand| cand.0)
        .chain(entry.last.map(|cand| cand.0))
        .chain(entry.lvl)
        .chain(entry.floor.map(|floor| floor.stamp()))
}

/// What `expiries` put to sleep of the lives of `newest`, which has the newest stamp of each writer among the cells of each:
/// those lives, and all that an expiry saw stand beside another one. `made` gives what the maker of a life had seen.
///
/// The lives that stood when the expiry was made were read as one document. They sleep together or not at all: a write that it
/// did not see keeps all of them awake. A life did not stand any more if another one of them was made by somebody who knew an
/// expiry that had ended it.
fn put_to_sleep<'a>(
    expiries: &BTreeMap<&MStamp, &Vv>,
    newest: &BTreeMap<MStamp, Vv>,
    made: impl Fn(&MStamp) -> Option<&'a Life>,
) -> (BTreeSet<MStamp>, BTreeSet<MStamp>) {
    let seen = all_of(expiries.values().copied());
    let covered: BTreeSet<MStamp> =
        newest.iter().filter(|(_, newest)| covers(&seen, newest)).map(|(life, _)| *life).collect();
    // (nearly every document has one life)
    if newest.len() < 2 || covered.is_empty() {
        return (covered, BTreeSet::new());
    }
    let (mut asleep, mut together) = (BTreeSet::new(), BTreeSet::new());
    for at in expiries.keys() {
        let stood = stood_at(at, expiries, newest.keys(), &made);
        if stood.len() > 1 {
            together.extend(stood.iter().copied());
        }
        if stood.iter().all(|life| covered.contains(life)) {
            asleep.extend(stood);
        }
    }
    (asleep, together)
}

/// Which of `lives` stood when the expiry at `at` was made, by what `expiries` had seen.
fn stood_at<'l, 'a>(
    at: &MStamp,
    expiries: &BTreeMap<&MStamp, &Vv>,
    lives: impl Iterator<Item = &'l MStamp>,
    made: impl Fn(&MStamp) -> Option<&'a Life>,
) -> Vec<&'l MStamp> {
    let Some(saw) = expiries.get(at) else { return Vec::new() };
    let lives: Vec<&MStamp> = lives.filter(|life| cov(saw, life)).collect();
    let before: BTreeSet<&MStamp> =
        lives.iter().filter_map(|life| made(life)).flat_map(|made| &made.seen).collect();
    let ended = |life: &MStamp| {
        let by = |end: &&MStamp| expiries.get(*end).is_some_and(|saw| cov(saw, life));
        before.iter().any(|end| *end != at && by(end))
    };
    lives.into_iter().filter(|life| !ended(life)).collect()
}

/// The lives of `states` that nobody reads: what `expiries` put to sleep, and those that have lost their cells.
fn asleep_under<'a>(
    expiries: impl IntoIterator<Item = (&'a MStamp, &'a Vv)>,
    newest: &BTreeMap<MStamp, Vv>,
    states: &[&MergeState],
) -> (BTreeSet<MStamp>, BTreeSet<MStamp>) {
    let expiries: BTreeMap<_, _> = expiries.into_iter().collect();
    if expiries.is_empty() {
        return Default::default();
    }
    let made = |life: &MStamp| states.iter().find_map(|state| state.lives.get(life));
    let (mut asleep, together) = put_to_sleep(&expiries, newest, made);
    let has_cells = |life: MStamp| {
        let id = id_of(life);
        states.iter().any(|state| state.ords.contains_key(&id))
    };
    asleep.extend(newest.keys().filter(|life| !has_cells(**life)));
    (asleep, together)
}

/// The lives that one of `states` has left out whole ([`MergeState::settle`]) and the other holds with nothing that the first
/// had not seen, by the newest stamps of what each of the two holds of its lives (`newest`).
///
/// What the other holds does not say that such a life is awake. Who left it out knew all of that, and that a newer cell, which
/// an expiry had seen, had taken the place of each one that no expiry had. But a life that stood beside one that is awake
/// wakes with it, and then what is held of it is needed.
fn known_to_sleep(
    expiries: &BTreeMap<&MStamp, &Vv>,
    states: [&MergeState; 2],
    newest: [&BTreeMap<MStamp, Vv>; 2],
) -> BTreeSet<MStamp> {
    let mut known = BTreeSet::new();
    for (state, other, newest) in
        [(states[0], states[1], newest[1]), (states[1], states[0], newest[0])]
    {
        let knows_all = |(life, newest): &(&MStamp, &Vv)| {
            covers(&state.vv, newest)
                && expiries.iter().any(|(at, saw)| cov(&state.vv, at) && cov(saw, life))
        };
        let is_left_out = |life: &&MStamp| !state.dead.contains(*life) && !state.has_cells_of(life);
        let of_life = newest.iter().filter(knows_all).map(|(life, _)| life);
        known.extend(of_life.filter(is_left_out).filter(|life| other.has_cells_of(life)));
    }
    if known.is_empty() {
        return known;
    }
    let mut without = BTreeMap::new();
    let is_dead = |life: &MStamp| states.iter().any(|state| state.dead.contains(life));
    for life in newest.iter().flat_map(|newest| newest.keys()).filter(|life| !is_dead(life)) {
        let by_name = Vv::from([(life.writer, life.hlc)]);
        let held = newest.iter().filter_map(|of| of.get(life)).filter(|_| !known.contains(life));
        without.insert(*life, all_of(held.chain([&by_name])));
    }
    let made = |life: &MStamp| states.iter().find_map(|state| state.lives.get(life));
    let asleep = put_to_sleep(expiries, &without, made).0;
    known.retain(|life| asleep.contains(life));
    known
}

impl MergeState {
    /// The expiries the state holds, and what each had seen.
    pub fn expiries(&self) -> impl Iterator<Item = (&MStamp, &Vv)> {
        self.deletes.iter().filter(|(at, saw)| !cov(saw, at))
    }

    /// The deletes that end the document whatever they had seen: all but the expiries.
    pub fn full_deletes(&self) -> impl DoubleEndedIterator<Item = &MStamp> {
        self.deletes.iter().filter(|(at, saw)| cov(saw, at)).map(|(at, _)| at)
    }

    pub fn has_expiry(&self) -> bool {
        self.expiries().next().is_some()
    }

    /// Whether the delete at `at` is an expiry that a life which stands had not seen.
    pub fn outlives(&self, at: &MStamp) -> bool {
        self.expiries().any(|(expiry, _)| expiry == at)
            && self.alive_lives().any(|life| !self.lives[&life].seen.contains(at))
    }

    /// What the expiries of the state had seen, taken together; `None` when it holds none.
    pub fn expired(&self) -> Option<Vv> {
        self.has_expiry().then(|| all_of(self.expiries().map(|(_, saw)| saw)))
    }

    /// The state of an expiry at `at` whose member had seen the writes up to `saw`, and nothing else: what the delete of a
    /// collection without merge states carries.
    pub fn of_expiry(at: MStamp, saw: MStamp) -> MergeState {
        let saw = Vv::from([(saw.writer, saw.hlc)]);
        let mut state =
            MergeState { deletes: [(at, saw.clone())].into(), vv: saw, ..MergeState::default() };
        note(&mut state.vv, &at);
        state
    }

    /// The lives that expiries put to sleep, and nobody reads. None in a state without an expiry.
    ///
    /// A life without its cells is one of them while the state holds an expiry: there is nothing to show until they come from a
    /// state that has them.
    ///
    /// It needs the cells. In a state read without them ([`MergeState::decode_without_cells`]) every life looks asleep.
    pub fn asleep(&self) -> BTreeSet<MStamp> {
        if !self.has_expiry() {
            return BTreeSet::new();
        }
        asleep_under(self.expiries(), &self.newest_of_each_life(), &[self]).0
    }

    /// Whether the state holds a cell of `life`, and not its name only.
    fn has_cells_of(&self, life: &MStamp) -> bool {
        self.ords.keys().any(|key| key.0 == *life)
            || self.regs.keys().any(|key| key.0 == *life)
            || self.slots.keys().any(|key| key.0 == *life)
    }

    /// The newest stamp of each writer among the cells of each life that is not marked dead.
    fn newest_of_each_life(&self) -> BTreeMap<MStamp, Vv> {
        let awake = |life: &&MStamp| !self.dead.contains(*life);
        let of = |life: &MStamp| (*life, Vv::from([(life.writer, life.hlc)]));
        let mut lives: BTreeMap<MStamp, Vv> = self.lives.keys().filter(awake).map(of).collect();
        let mut add = |life: &MStamp, stamp: &MStamp| {
            if let Some(newest) = lives.get_mut(life) {
                note(newest, stamp);
            }
        };
        self.regs.iter().for_each(|(key, reg)| add(&key.0, &reg.stamp));
        self.slots.iter().for_each(|(key, slot)| add(&key.0, &slot.stamp));
        for (key, entry) in &self.ords {
            stamps_of(entry).for_each(|stamp| add(&key.0, &stamp));
        }
        lives
    }

    /// The lives that `other` wakes in this state, which had left them out ([`MergeState::settle`]), and the expiries whose own
    /// entries hold what it may lack then.
    ///
    /// `other` holds the creation of the life and what its writer knew. What was written to it besides, and an expiry saw, is in
    /// the entry of that expiry. Without it this state would lack a field that a member shows which had not left the life out.
    fn left_out_of(&self, other: &MergeState) -> (BTreeSet<MStamp>, Vec<MStamp>) {
        if !self.has_expiry() {
            return Default::default();
        }
        let all: BTreeMap<&MStamp, &Vv> = self.expiries().chain(other.expiries()).collect();
        let seen = all_of(all.values().copied());
        let mut awake = None;
        let mut woken = other.newest_of_each_life();
        woken.retain(|life, newest| {
            cov(&seen, life)
                && !covers(&seen, newest)
                && !self.dead.contains(life)
                && !awake
                    .get_or_insert_with(|| self.alive_lives().collect::<BTreeSet<_>>())
                    .contains(life)
        });
        if !woken.is_empty() {
            let newest = [&self.newest_of_each_life(), &other.newest_of_each_life()];
            let known = known_to_sleep(&all, [self, other], newest);
            woken.retain(|life, _| !known.contains(life));
        }
        let knows = |end: &MStamp| self.lives.values().any(|life| life.seen.contains(end));
        let ended = |saw: &Vv| woken.keys().any(|life| cov(saw, life));
        let expiries: Vec<MStamp> = self
            .expiries()
            .filter(|(at, saw)| ended(saw) && knows(at))
            .map(|(at, _)| *at)
            .collect();
        (woken.into_keys().collect(), expiries)
    }

    /// `self` with what `held` has left out of the lives that `self` wakes in it: what `held` is to take in instead. `entry`
    /// gives the state of the entry at a stamp, if it is held.
    ///
    /// Also the expiries whose entries had something that `self` lacked. A member without the entry, which has the document
    /// from a page, cannot know of it: the member that made the expiry sends it ([`MergeState::to_tell_after`]).
    pub fn with_what_was_left_out<E>(
        mut self,
        held: &MergeState,
        o: &JoinOptions,
        mut entry: impl FnMut(&MStamp) -> Result<Option<MergeState>, E>,
    ) -> Result<(MergeState, BTreeSet<MStamp>), E> {
        let mut gave = BTreeSet::new();
        let (woken, expiries) = held.left_out_of(&self);
        for expiry in expiries {
            let Some(state) = entry(&expiry)? else { continue };
            // (lives that stood together wake together, and `self` may hold one of them only)
            let expiries: BTreeMap<_, _> = state.expiries().collect();
            let lives = state.lives.keys().filter(|life| !state.dead.contains(*life));
            let stood = stood_at(&expiry, &expiries, lives, |life| state.lives.get(life));
            if stood.iter().any(|life| woken.contains(*life)) {
                if state.has_newer_cells(&self, |life, _| stood.contains(&life)) {
                    gave.insert(expiry);
                }
                // (also where `self` lacks no more than the place of a field)
                self = join_into(self, &state, o).0;
            }
        }
        Ok((self, gave))
    }

    /// Whether this state, which has taken in `other`, holds what `other` left out: an update that an expiry had seen, and `other`
    /// too, of a life that stands. Who has heard of `other` first can lack it for good. A cell of the creation of a life is no
    /// update: whoever wakes the life holds all of its creation.
    pub fn holds_what_was_left_out_of(&self, other: &MergeState) -> bool {
        let Some(seen) = self.expired() else { return false };
        let standing: BTreeSet<MStamp> = self.alive_lives().collect();
        self.has_newer_cells(other, |life, stamp| {
            stamp != life && cov(&seen, stamp) && cov(&other.vv, stamp) && standing.contains(life)
        })
    }

    /// Whether this state has a cell that is newer than the one of `other`, among those `asked` for by life and stamp. The cells
    /// of a creation do not count where `other` has the creation.
    fn has_newer_cells(
        &self,
        other: &MergeState,
        asked: impl Fn(&MStamp, &MStamp) -> bool,
    ) -> bool {
        let newer = |life: &MStamp, mine: MStamp, theirs: Option<MStamp>| {
            theirs.is_none_or(|theirs| theirs < mine)
                && (mine != *life || !other.ords.contains_key(&id_of(*life)))
                && asked(life, &mine)
        };
        let floor = |entry: &FieldOrd| entry.floor.map(|floor| floor.stamp());
        self.regs.iter().any(|(k, reg)| newer(&k.0, reg.stamp, other.regs.get(k).map(|r| r.stamp)))
            || self
                .slots
                .iter()
                .any(|(k, slot)| newer(&k.0, slot.stamp, other.slots.get(k).map(|s| s.stamp)))
            || self.ords.iter().any(|(k, entry)| {
                floor(entry).is_some_and(|at| newer(&k.0, at, other.ords.get(k).and_then(floor)))
            })
    }

    /// What the member `me` tells the others in an entry of its own when it holds this state and takes in `came`: the join of the
    /// two, with nothing left out only because it is asleep. `None` where there is nothing to tell, which is nearly always.
    ///
    /// Only the member that made an expiry does it, for one of two reasons. The entry of the expiry had something of a life that
    /// `came` wakes (`gave` names it, [`MergeState::with_what_was_left_out`]): a member that has the document from a page has not
    /// that entry. Or this state holds an update that `came` has left out: who heard `came` first lacks it. For the second
    /// one it looks at its own newest entry of the document first, which `last` gives: that may be on its way there already.
    pub fn to_tell_after<E>(
        &self,
        came: &MergeState,
        gave: &BTreeSet<MStamp>,
        me: WriterId,
        o: &JoinOptions,
        last: impl FnOnce(&MStamp) -> Result<Option<MergeState>, E>,
    ) -> Result<Option<MergeState>, E> {
        if gave.iter().any(|at| at.writer == me) {
            return Ok(Some(self.clone().joined_whole(came, o)));
        }
        let made_one = self.expiries().any(|(at, _)| at.writer == me);
        if !made_one || !self.holds_what_was_left_out_of(came) {
            return Ok(None);
        }
        let whole = self.clone().joined_whole(came, o);
        if !whole.holds_what_was_left_out_of(came) {
            return Ok(None);
        }
        if let Some(hlc) = self.vv.get(&me) {
            let at = MStamp { hlc: *hlc, writer: me };
            if !cov(&came.vv, &at)
                && let Some(mut last) = last(&at)?
            {
                last.vv = whole.vv.clone();
                if !whole.holds_what_was_left_out_of(&last) {
                    return Ok(None);
                }
            }
        }
        Ok(Some(whole))
    }

    /// The join of two states that leaves out nothing only because it is asleep: what one member sends to those that may lack a part of it.
    /// Each takes it as it takes any state, and leaves out what it need not keep.
    fn joined_whole(self, other: &MergeState, o: &JoinOptions) -> MergeState {
        join_expiries(self, Cow::Borrowed(other), o, false).0
    }

    /// Take the expiries out of the deletes.
    fn take_expiries(&mut self) -> Expiries {
        let expiries: Expiries = self.expiries().map(|(at, saw)| (*at, saw.clone())).collect();
        if !expiries.is_empty() {
            self.deletes.retain(|at, _| !expiries.contains_key(at));
        }
        expiries
    }

    fn drop_lives(&mut self, gone: &BTreeSet<MStamp>) {
        if gone.is_empty() {
            return;
        }
        self.lives.retain(|life, _| !gone.contains(life));
        self.dead.retain(|life| !gone.contains(life));
        self.drop_cells(gone);
        for slot in self.slots.values_mut() {
            slot.absorbed.retain(|pair| !gone.contains(&pair.life));
        }
    }

    fn drop_cells(&mut self, of: &BTreeSet<MStamp>) {
        self.regs.retain(|key, _| !of.contains(&key.0));
        self.slots.retain(|key, _| !of.contains(&key.0));
        self.gens.retain(|key, _| !of.contains(&key.0));
        self.ords.retain(|key, _| !of.contains(&key.0));
    }

    /// Leave out what need not be kept of the lives that are `asleep`. `self` is without its `expiries`.
    ///
    /// Whoever holds a write that wakes a life holds all of its creation, so the cells of its creation go at once. What was
    /// written after it stays, and the life by name: who wakes it may not know of that, and the vectors of a document are
    /// cleaned up by the lives that its tombstone lists. Lives that sleep `together` keep their cells: who wakes one of them may
    /// not hold the others. Once the document is made again by somebody who knew the expiry the life goes whole, as the
    /// dead life of a delete does (ADR-321). A write that wakes it after that is joined with what the entry of the expiry
    /// holds of it ([`MergeState::with_what_was_left_out`]).
    ///
    /// By name stays a first insert, which takes the place of an older one whether it is asleep or not, and a life whose
    /// write a counter of another one has absorbed.
    fn settle(
        &mut self,
        (asleep, together): &(BTreeSet<MStamp>, BTreeSet<MStamp>),
        newest: &BTreeMap<MStamp, Vv>,
        expiries: &Expiries,
    ) {
        if asleep.is_empty() {
            return;
        }
        let known: BTreeSet<Vec<&MStamp>> = self
            .lives
            .values()
            .map(|life| life.seen.iter().filter(|end| expiries.contains_key(end)).collect())
            .filter(|known: &Vec<_>| !known.is_empty())
            .collect();
        let slept = |known: Vec<&MStamp>| {
            let known = known.into_iter().map(|end| (end, &expiries[end])).collect();
            put_to_sleep(&known, newest, |life| self.lives.get(life)).0
        };
        let mut remade: BTreeSet<MStamp> = known.into_iter().flat_map(slept).collect();
        remade.retain(|life| asleep.contains(life));
        self.drop_cells(&remade);
        let counted: BTreeSet<(MStamp, Path)> = self
            .slots
            .keys()
            .filter(|key| asleep.contains(&key.0))
            .map(|key| (key.0, key.1.clone()))
            .collect();
        let thinned = |life: &MStamp| asleep.contains(life) && !together.contains(life);
        self.regs
            .retain(|key, reg| !thinned(&key.0) || reg.stamp != key.0 || counted.contains(key));
        self.ords
            .retain(|key, entry| !thinned(&key.0) || stamps_of(entry).any(|stamp| stamp != key.0));
        let absorbed: BTreeSet<MStamp> =
            self.slots.values().flat_map(|slot| slot.absorbed.iter().map(|p| p.life)).collect();
        self.lives.retain(|at, life| {
            !remade.contains(at)
                || absorbed.contains(at)
                || life.kind == LifeKind::Insert && life.seen.is_empty()
        });
    }

    /// The write `at` leaves its stamp in every life that stands. In the newest one it does so by what it wrote. In each
    /// other one it is the newest candidate of the order entry of `_id`, which no read looks at: that field has an earlier
    /// one. So an expiry that did not see the write takes none of them.
    pub(super) fn mark_standing_lives(&mut self, at: MStamp, o: &JoinOptions) {
        // (nearly every document has one life)
        if self.lives.len() < self.dead.len() + 2 {
            return;
        }
        let mut standing = self.alive(o);
        let Some(newest) = standing.pop() else { return };
        let wrote = self.ords.get(&id_of(newest)).and_then(|id| id.last).filter(|id| id.0 == at);
        for life in standing {
            if let Some(id) = self.ords.get_mut(&id_of(life))
                && let Some((last, pos)) = id.last
                && last < at
            {
                id.last = Some((at, wrote.map_or(pos, |(_, pos)| pos)));
            }
        }
    }
}

/// The join of two states of which one at least holds an expiry.
pub(super) fn join_with_expiries(
    out: MergeState,
    t: Cow<'_, MergeState>,
    o: &JoinOptions,
) -> (MergeState, BTreeSet<LossKey>, LossCounts) {
    join_expiries(out, t, o, true)
}

fn join_expiries(
    mut out: MergeState,
    t: Cow<'_, MergeState>,
    o: &JoinOptions,
    settles: bool,
) -> (MergeState, BTreeSet<LossKey>, LossCounts) {
    let mut t = t.into_owned();
    let (mut expiries, more) = (out.take_expiries(), t.take_expiries());
    expiries.extend(more);
    let (mut newest, mut theirs) = (out.newest_of_each_life(), t.newest_of_each_life());
    let known = known_to_sleep(&expiries.iter().collect(), [&out, &t], [&newest, &theirs]);
    if !known.is_empty() {
        out.drop_cells(&known);
        t.drop_cells(&known);
        (newest, theirs) = (out.newest_of_each_life(), t.newest_of_each_life());
    }
    for (life, theirs) in theirs {
        let mine = newest.entry(life).or_default();
        *mine = all_of([&*mine, &theirs]);
    }
    let seen = all_of(expiries.values());
    let asleep = asleep_under(&expiries, &newest, &[&out, &t]).0;
    let expired = Expired { expiries, seen, asleep };
    let (mut out, fresh, counts) = join_writes(out, Cow::Owned(t), o, &expired);

    // An expiry goes when retention has passed, and what it put to sleep goes with it.
    let newest = out.newest_of_each_life();
    let was = asleep_under(&expired.expiries, &newest, &[&out]).0;
    let horizon = out.horizon(o);
    let mut expiries = expired.expiries;
    expiries.retain(|at, _| at.hlc >= horizon);
    let asleep = asleep_under(&expiries, &newest, &[&out]);
    out.drop_lives(&was.difference(&asleep.0).copied().collect());
    if settles {
        out.settle(&asleep, &newest, &expiries);
    }
    out.deletes.extend(expiries);
    (out, fresh, counts)
}
