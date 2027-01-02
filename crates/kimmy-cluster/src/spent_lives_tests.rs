use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::path::PathBuf;

use super::Word::{Old, Open, Undecided};
use super::*;
use crate::discovery::SeedSource;
use crate::facts::{Facts, next_decoded_seq};
use crate::peers::fold_logs::logs_of;
use kimmy_core::{Epoch, Hlc, Origin};

// ---------------------------------------------------------------------------------------------------------------------
// The rule, over every order of words and faults of three members
// ---------------------------------------------------------------------------------------------------------------------

const N: usize = 3;
type Rule = fn(&[Peer], bool, bool) -> Word;

/// What a member knows of the one at an address: nothing, that it is there, or its last block.
type Known = Option<Option<Option<Word>>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Member {
    up: bool,
    new: bool,
    /// Its answer, which its store has too: a build before 0.76.0 leaves it there.
    open: bool,
    known: [Known; N],
    /// The members with recent writes in its store. What a vector names is there with it: a member that is killed
    /// between the two reads the vector again before it opens.
    wrote: [bool; N],
    /// The same of a node that was replaced and is gone for good, which this process has not met.
    gone: bool,
}

type State = [Member; N];
type States = HashMap<State, u8>;

/// Who there is, as a member finds it out for itself.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Store {
    /// The seeds alone say it.
    NotAsked,
    /// And the store has no recent write of a member that was not met.
    NoOther,
    /// Nor has the version vector of any member that was.
    NorTheOthers,
}

/// The addresses in each member's seeds, and which members reach each other.
#[derive(Clone, Copy)]
struct Setup {
    rule: Rule,
    store: Store,
    seeds: [[bool; N]; N],
    /// The seeds are a name, which does not list a member that is down.
    named: bool,
    links: [[bool; N]; N],
}

#[derive(Clone, Copy, PartialEq)]
enum EmptyStores {
    None,
    /// Only while every other member has the writes of all.
    OneAtATime,
    Any,
}

/// Which faults there are, beside a restart and a stop.
#[derive(Clone, Copy, PartialEq)]
struct Faults {
    most: u8,
    /// Members come back with an empty store, as another node.
    empty_stores: EmptyStores,
    upgrades: bool,
    downgrades: bool,
}

#[derive(Debug, Default)]
struct Found {
    states: usize,
    /// Members in contact that have said all there is to say, and have different answers.
    apart: Vec<State>,
    /// All are up, of the new build and in contact, with all said and nobody gone, and one is shut.
    never_opens: Vec<State>,
    /// A member that drops beside one of an older build that it reaches, with all said.
    beside_an_older: usize,
    /// One that was open and is not, of its own store.
    shut: usize,
    /// One that opened when a member that said *old* went down, with none that says *open*.
    opened_by_a_stop: usize,
    /// One that drops after a block without a word.
    open_after_an_older: usize,
    /// One that opened while there is a member of an older build, up or down.
    too_soon: Vec<State>,
    goes_on_for_ever: bool,
}

impl Setup {
    fn word(&self, state: &State, i: usize) -> Word {
        let me = &state[i];
        let others = || (0..N).filter(|j| *j != i);
        let mut peers = [Peer { up: false, said: None }; N];
        let mut met = 0;
        for (j, said) in others().filter_map(|j| me.known[j].map(|said| (j, said))) {
            peers[met] = Peer { up: state[j].up, said };
            met += 1;
        }
        let listed = |j: usize| self.seeds[i][j] && (state[j].up || !self.named);
        let seeds_met = others().all(|j| !listed(j) || me.known[j].is_some());
        let is_met = |j: usize| me.known[j].is_some();
        let no_other = !me.gone && others().all(|j| !me.wrote[j] || is_met(j));
        let store_agrees = self.store == Store::NotAsked || no_other;
        (self.rule)(&peers[..met], seeds_met && met > 0 && store_agrees, me.open)
    }

    fn weigh(&self, mut state: State) -> State {
        for i in 0..N {
            if state[i].up && state[i].new {
                state[i].open = self.word(&state, i) == Open;
            }
        }
        state
    }

    /// The states one contact leads to: the word of `i` acts on `j`, and then its data.
    fn frames(&self, state: &State) -> Vec<(usize, usize, State)> {
        let mut next = Vec::new();
        for i in 0..N {
            for j in 0..N {
                if i == j || !self.links[i][j] || !state[i].up || !state[j].up {
                    continue;
                }
                let of = state[i];
                let mut after = *state;
                if state[j].new {
                    after[j].known[i] = Some(Some(of.new.then(|| self.word(state, i))));
                }
                // the vector comes with the word, or, where nobody reads it, with the data after
                if self.store == Store::NoOther {
                    after = self.weigh(after);
                }
                after[j].gone |= of.gone;
                after[j].wrote =
                    std::array::from_fn(|k| state[j].wrote[k] || of.wrote[k] || k == i);
                let after = self.weigh(after);
                if after != *state {
                    next.push((i, j, after));
                }
            }
        }
        next
    }

    /// The states one fault leads to.
    fn faults(&self, state: &State, faults: Faults) -> Vec<(&'static str, usize, State)> {
        let mut next = Vec::new();
        for i in 0..N {
            let was = state[i];
            let fresh = Member { known: [None; N], ..was };
            let started = |new| Member { up: true, new, ..fresh };
            let mut add = |what, member: Member, met: bool| {
                let mut after = *state;
                after[i] = member;
                for (k, other) in after.iter_mut().enumerate() {
                    if what != "empty store" || k == i {
                        continue;
                    }
                    // another node at the address, met before it has said a word; and the writes of the one that is gone
                    if met && other.up && other.known[i].is_some() {
                        other.known[i] = Some(None);
                    }
                    other.gone |= other.wrote[i] && other.known[i].is_none();
                    other.wrote[i] = false;
                }
                next.push((what, i, self.weigh(after)));
            };
            add("restart", started(was.new), false);
            if was.up {
                add("stop", Member { up: false, ..fresh }, false);
            }
            if if was.new { faults.downgrades } else { faults.upgrades } {
                add("other build", started(!was.new), false);
            }
            let one = (0..N).all(|k| k == i || (0..N).all(|j| j == k || state[k].wrote[j]));
            if was.new
                && (faults.empty_stores == EmptyStores::Any
                    || faults.empty_stores == EmptyStores::OneAtATime && one)
            {
                let empty = Member { open: false, wrote: [false; N], gone: false, ..started(true) };
                add("empty store", empty, false);
                add("empty store", empty, true);
            }
        }
        if state.iter().any(|member| member.gone) {
            let after = self.weigh(state.map(|member| Member { gone: false, ..member }));
            next.push(("the retention passes", N, after));
        }
        next
    }

    fn explore(&self, start: State, faults: Faults) -> Found {
        let mut found = Found::default();
        let start = self.weigh(start);
        let mut best = States::default();
        best.insert(start, 0);
        let mut queue = VecDeque::from([start]);
        while let Some(state) = queue.pop_front() {
            let spent = best[&state];
            let frames = self.frames(&state);
            if frames.is_empty() {
                self.judge(&state, &mut found);
            }
            let older = state.iter().any(|member| !member.new);
            if older && !faults.downgrades && state.iter().any(|m| m.new && m.open) {
                found.too_soon.push(state);
            }
            for (from, to, after) in frames {
                found.open_after_an_older +=
                    usize::from(!state[from].new && after[to].new && after[to].open);
                found.shut += (0..N).filter(|i| state[*i].open && !after[*i].open).count();
                if best.get(&after).is_none_or(|held| *held > spent) {
                    best.insert(after, spent);
                    queue.push_front(after);
                }
            }
            if spent == faults.most {
                continue;
            }
            for (what, at, after) in self.faults(&state, faults) {
                if what != "empty store" {
                    found.shut += (0..N).filter(|i| state[*i].open && !after[*i].open).count();
                }
                if what == "stop" {
                    found.opened_by_a_stop += (0..N)
                        .filter(|i| {
                            let said = |j: usize| state[*i].known[j].flatten().flatten();
                            !state[*i].open
                                && after[*i].open
                                && said(at) == Some(Old)
                                && (0..N).all(|j| said(j) != Some(Open))
                        })
                        .count();
                }
                if best.get(&after).is_none_or(|held| *held > spent + 1) {
                    best.insert(after, spent + 1);
                    queue.push_back(after);
                }
            }
        }
        found.goes_on_for_ever = self.an_exchange_goes_on_for_ever(&best);
        found.states = best.len();
        found
    }

    /// A state in which no member has a word to say, or data, that the other does not have.
    fn judge(&self, state: &State, found: &mut Found) {
        let live = |i: usize| state[i].up && state[i].new;
        let mut group: [usize; N] = std::array::from_fn(|i| i);
        for _ in 0..N {
            for i in 0..N {
                for j in 0..N {
                    if live(i) && live(j) && self.links[i][j] {
                        group[i] = group[i].min(group[j]);
                    }
                }
            }
        }
        let differ = |i: usize, j: usize| {
            live(i) && live(j) && group[i] == group[j] && state[i].open != state[j].open
        };
        if (0..N).any(|i| (0..N).any(|j| differ(i, j))) {
            found.apart.push(*state);
        }
        if (0..N).all(live) && state.iter().any(|m| !m.open) && !state.iter().any(|m| m.gone) {
            found.never_opens.push(*state);
        }
        found.beside_an_older += (0..N)
            .filter(|i| {
                live(*i)
                    && state[*i].open
                    && (0..N).any(|j| j != *i && self.links[*i][j] && state[j].up && !state[j].new)
            })
            .count();
    }

    fn an_exchange_goes_on_for_ever(&self, states: &States) -> bool {
        let mut done: HashMap<State, bool> = HashMap::with_capacity(states.len());
        for from in states.keys() {
            let mut path = vec![(*from, None::<Vec<State>>)];
            while let Some((state, next)) = path.last_mut() {
                let next = next.get_or_insert_with(|| {
                    done.entry(*state).or_insert(false);
                    self.frames(state).into_iter().map(|(_, _, after)| after).collect()
                });
                match next.pop() {
                    Some(after) => match done.get(&after) {
                        Some(true) => {}
                        Some(false) => return true,
                        None => path.push((after, None)),
                    },
                    None => {
                        done.insert(*state, true);
                        path.pop();
                    }
                }
            }
        }
        false
    }
}

/// Whether this is a run by hand, which takes minutes and gigabytes: `KIMMY_GATE_FAULTS` more faults than here, and
/// every setup.
fn by_hand() -> Option<u8> {
    std::env::var("KIMMY_GATE_FAULTS").ok().map(|more| more.parse().unwrap())
}

/// The setups: all with the same seeds; the first alone; a name; and by hand each with the next one's, one without the
/// first, and none. All are in contact.
fn setups(rule: Rule, store: Store) -> Vec<(&'static str, Setup)> {
    let all = [[true; N]; N];
    let next = std::array::from_fn(|i| std::array::from_fn(|j| j == i || j == (i + 1) % N));
    let one_lacks = std::array::from_fn(|i| std::array::from_fn(|j| (i, j) != (1, 0)));
    let setup = |seeds, named| Setup { rule, store, seeds, named, links: all };
    let mut setups = vec![
        ("the same", setup(all, false)),
        ("the first alone", setup([[true, false, false]; N], false)),
        ("a name", setup(all, true)),
    ];
    if by_hand().is_some() {
        setups.extend([
            ("the next one's", setup(next, false)),
            ("one lacks the first", setup(one_lacks, false)),
            ("none", setup([[false; N]; N], false)),
        ]);
    }
    setups
}

/// And each with the last one reached by the first alone.
fn with_one_seen_by_one(setups: Vec<(&'static str, Setup)>) -> Vec<(String, Setup)> {
    let mut links = [[true; N]; N];
    links[1][2] = false;
    links[2][1] = false;
    setups
        .into_iter()
        .flat_map(|(what, setup)| {
            [
                (format!("seeds: {what}"), setup),
                (format!("seeds: {what}, the last sees the first alone"), Setup { links, ..setup }),
            ]
        })
        .collect()
}

fn members(new: bool, wrote: bool) -> State {
    [Member { up: true, new, open: false, known: [None; N], wrote: [wrote; N], gone: false }; N]
}

/// Two of the new build that have met nobody yet, and the last one of the older: all with the writes of all.
fn two_upgraded() -> State {
    let mut state = members(true, true);
    state[2].new = false;
    state
}

/// All of the new build, met, and open.
fn all_open() -> State {
    members(true, true).map(|m| Member { open: true, known: [Some(Some(Some(Open))); N], ..m })
}

const NONE_OLDER: Faults =
    Faults { most: 1, empty_stores: EmptyStores::Any, upgrades: false, downgrades: false };

/// Where every member is of 0.76.0, none that is open ever shuts, whatever stops, starts, joins or comes back empty,
/// and all that are in contact come to one answer: *yes*, once all have met, at the latest when the retention has passed
/// since the last write of a node that is gone.
#[test]
fn where_all_builds_are_new_no_open_member_shuts_and_all_agree() {
    for (what, setup) in with_one_seen_by_one(setups(decide, Store::NorTheOthers)) {
        for (start, faults) in [(members(true, false), 1), (all_open(), 2)] {
            let found = setup
                .explore(start, Faults { most: faults + by_hand().unwrap_or(0), ..NONE_OLDER });
            eprintln!("{what}: {} states", found.states);
            assert!(found.states > 200, "premise: {what}");
            assert!(found.apart.is_empty(), "{what}: {:?}", found.apart[0]);
            assert!(found.never_opens.is_empty(), "{what}: {:?}", found.never_opens[0]);
            assert_eq!(found.shut, 0, "{what}");
            assert!(!found.goes_on_for_ever, "{what}");
        }
    }
}

/// With members that go from the older build to the new one and back in any order, all that are in contact come to one
/// answer, and it is *no* beside an older build. A block without a word shuts the member that hears it, with whatever
/// answer that started. And none opens for the reason alone that the one that said *old* has stopped.
#[test]
fn with_an_older_build_all_agree_and_none_drops_beside_it() {
    let faults =
        Faults { most: 0, empty_stores: EmptyStores::Any, upgrades: true, downgrades: true };
    for (what, setup) in with_one_seen_by_one(setups(decide, Store::NorTheOthers)) {
        let mut shut = 0;
        for (start, faults_here) in [(members(false, true), 2), (all_open(), 2)] {
            let found = setup
                .explore(start, Faults { most: faults_here + by_hand().unwrap_or(0), ..faults });
            eprintln!("{what}: {} states", found.states);
            assert!(found.apart.is_empty(), "{what}: {:?}", found.apart[0]);
            assert!(found.never_opens.is_empty(), "{what}: {:?}", found.never_opens[0]);
            assert_eq!(found.beside_an_older, 0, "{what}");
            assert_eq!(found.open_after_an_older, 0, "{what}");
            assert_eq!(found.opened_by_a_stop, 0, "{what}");
            assert!(!found.goes_on_for_ever, "{what}");
            shut += found.shut;
        }
        assert!(shut > 0, "premise: {what}");
    }
}

/// In an upgrade no member opens before the last one runs the new build, up or down, met or not, whatever the seeds
/// name: the stores say who there is. (Two members that come with empty stores at the same time, while the older one is
/// down and no seed names it, cannot know of it.)
#[test]
fn in_an_upgrade_none_opens_while_there_is_an_older_build() {
    let faults = Faults {
        most: 2 + by_hand().unwrap_or(0),
        empty_stores: EmptyStores::OneAtATime,
        upgrades: true,
        downgrades: false,
    };
    for (what, setup) in with_one_seen_by_one(setups(decide, Store::NorTheOthers)) {
        for start in [members(false, true), two_upgraded()] {
            let found = setup.explore(start, faults);
            eprintln!("{what}: {} states", found.states);
            assert!(found.too_soon.is_empty(), "{what}: {:?}", found.too_soon[0]);
            assert!(found.never_opens.is_empty(), "{what}: {:?}", found.never_opens[0]);
        }
    }
}

/// The model finds the rules that were wrong.
#[test]
fn the_model_finds_a_rule_that_is_wrong() {
    // "old" counts from a member that is down, which cannot take it back
    let old_of_one_that_is_down: Rule = |peers, all_met, open| {
        let peers: Vec<Peer> = peers.iter().map(|peer| Peer { up: true, ..*peer }).collect();
        decide(&peers, all_met, open)
    };
    // else no, in place of as before
    let else_no: Rule = |peers, all_met, _| decide(peers, all_met, false);
    // a member follows no word of another
    let each_alone: Rule = |peers, all_met, _| {
        let can = |peer: &Peer| matches!(peer.said, Some(Some(_)));
        if all_met && peers.iter().all(can) { Open } else { Undecided }
    };
    let finds = |rule: Rule, store, start: State, faults: Faults, is: fn(&Found) -> bool| {
        setups(rule, store).iter().any(|(_, setup)| is(&setup.explore(start, faults)))
    };
    let none =
        Faults { most: 0, empty_stores: EmptyStores::None, upgrades: false, downgrades: false };
    let upgrades = Faults { most: 2, upgrades: true, ..none };
    let whole = Store::NorTheOthers;
    assert!(finds(old_of_one_that_is_down, whole, two_upgraded(), upgrades, |f| !f
        .apart
        .is_empty()));
    assert!(finds(else_no, whole, all_open(), Faults { most: 1, ..none }, |f| f.shut > 0));
    assert!(finds(each_alone, whole, all_open(), Faults { most: 2, ..none }, |f| !f
        .apart
        .is_empty()));
    // the seeds alone say who there is, and the last one is down
    let stops = Faults { most: 1, ..none };
    assert!(finds(decide, Store::NotAsked, two_upgraded(), stops, |f| !f.too_soon.is_empty()));
    assert!(!finds(decide, Store::NoOther, two_upgraded(), stops, |f| !f.too_soon.is_empty()));
    // and one comes with an empty store, which names nobody
    let empties = Faults { most: 2, empty_stores: EmptyStores::OneAtATime, ..none };
    assert!(finds(decide, Store::NoOther, two_upgraded(), empties, |f| !f.too_soon.is_empty()));
}

// ---------------------------------------------------------------------------------------------------------------------
// The same with member sets and stores
// ---------------------------------------------------------------------------------------------------------------------

fn addr(i: usize) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 7900 + i as u16))
}

struct Running {
    engine: Arc<Engine>,
    members: Members,
}

/// Members `0..`, each with a store; `None` is one that is down, or of an older build.
struct Lab {
    dir: tempfile::TempDir,
    ids: Vec<NodeId>,
    stores: Vec<usize>,
    seeds: Vec<Vec<usize>>,
    running: Vec<Option<Running>>,
    older: Vec<bool>,
    /// What each store's version vector says; the stores themselves stay empty.
    vectors: Vec<VersionVector>,
}

impl Lab {
    /// `n` members that have come up, met and written, all with the same seeds.
    fn of(n: usize) -> Self {
        let mut lab = Self::of_older(n);
        (0..n).for_each(|i| lab.start(i));
        lab.all_meet();
        lab
    }

    /// The same, all of an older build.
    fn of_older(n: usize) -> Self {
        let mut lab = Self {
            dir: tempfile::tempdir().unwrap(),
            ids: vec![],
            stores: vec![0; n],
            seeds: vec![(0..n).collect(); n],
            running: (0..n).map(|_| None).collect(),
            older: vec![true; n],
            vectors: vec![VersionVector::new(); n],
        };
        lab.ids = (0..n).map(|i| lab.make_store(i)).collect();
        lab.all_meet();
        lab
    }

    /// Make the store of `i`, and answer the node it is.
    fn make_store(&self, i: usize) -> NodeId {
        Engine::open(&self.path(i)).unwrap().node_id()
    }

    fn path(&self, i: usize) -> PathBuf {
        self.dir.path().join(format!("{i}-{}.redb", self.stores[i]))
    }

    fn start(&mut self, i: usize) {
        self.running[i] = None;
        self.older[i] = false;
        let engine = Arc::new(Engine::open(&self.path(i)).unwrap());
        let members = Members::default();
        members.set_facts_source(Arc::new({
            let engine = Arc::downgrade(&engine);
            move || {
                let open = engine.upgrade().is_some_and(|engine| engine.drops_spent_lives());
                let word = if open { Open } else { Undecided };
                Facts { spent_lives: Some(word), ..Facts::default() }
            }
        }));
        let seeds = self.seeds[i].iter().map(|j| addr(*j)).collect();
        members.seed_static_peers(&[SeedSource::Static(seeds)], addr(i));
        begin(&engine, &members, None);
        members.agreement(About::SpentLives).others.lock().read(&self.vectors[i]);
        self.running[i] = Some(Running { engine, members });
    }

    /// Stop `i`: cleanly, with what it would write by then written, or killed.
    fn stop(&mut self, i: usize, cleanly: bool) {
        if let Some(gone) = self.running[i].take()
            && cleanly
        {
            gone.engine.persist_drops_spent_lives().unwrap();
        }
        self.older[i] = false;
        for other in self.running.iter().flatten() {
            other.members.remove_for_test(&addr(i));
        }
    }

    fn restart(&mut self, i: usize) {
        self.stop(i, true);
        self.start(i);
    }

    /// `i` comes back as another node, with an empty store.
    fn replace(&mut self, i: usize) {
        self.stop(i, false);
        self.stores[i] += 1;
        self.vectors[i] = VersionVector::new();
        self.ids[i] = self.make_store(i);
        self.start(i);
    }

    fn downgrade(&mut self, i: usize) {
        self.stop(i, true);
        self.older[i] = true;
    }

    /// One contact, with what each says and has at that moment, as the frames carry it. Both have written before.
    fn contact(&mut self, i: usize, j: usize) {
        for k in [i, j].into_iter().filter(|k| self.running[*k].is_some() || self.older[*k]) {
            let now = Hlc { wall_ms: kimmy_storage::physical_now_ms(), counter: 0 };
            self.vectors[k].insert(Origin::new(self.ids[k], Epoch::ZERO), now);
        }
        for (from, to) in [(i, j), (j, i)] {
            let word = match &self.running[from] {
                Some(from) => from.members.local_facts().unwrap().0.spent_lives,
                None if self.older[from] => None,
                None => continue,
            };
            if let Some(to) = &self.running[to] {
                to.members.insert_for_test(addr(from), self.ids[from]);
                let (vector, seq) = (&self.vectors[from], next_decoded_seq());
                to.members.hear_spent_lives(self.ids[from], word, Some(vector), seq);
                to.engine.persist_drops_spent_lives().unwrap();
            } else if !self.older[to] {
                continue;
            }
            let vector = self.vectors[from].clone();
            self.vectors[to].merge(&vector);
        }
    }

    /// The tombstone retention passes, and nothing is heard.
    fn the_retention_passes(&self) {
        for member in self.running.iter().flatten() {
            member.engine.set_default_join_retention(Duration::from_millis(1));
        }
        std::thread::sleep(Duration::from_millis(20));
        self.running.iter().flatten().for_each(|member| member.members.weigh_words());
    }

    fn all_meet(&mut self) {
        for _ in 0..3 {
            for i in 0..self.stores.len() {
                for j in 0..i {
                    self.contact(i, j);
                }
            }
        }
    }

    fn open(&self) -> Vec<bool> {
        self.running.iter().flatten().map(|member| member.engine.drops_spent_lives()).collect()
    }

    fn all_are(&self, open: bool, when: &str) {
        assert!(self.open().iter().all(|is| *is == open), "{when}: {:?}", self.open());
    }
}

#[test]
fn a_member_that_is_restarted_or_killed_starts_with_its_answer_and_nobody_shuts() {
    let mut lab = Lab::of(3);
    lab.all_are(true, "all new");
    for cleanly in [true, false] {
        for i in 0..3 {
            lab.stop(i, cleanly);
            lab.all_are(true, "one is down");
            lab.start(i);
            lab.all_are(true, "before it has met anybody");
            lab.contact(i, (i + 1) % 3);
            lab.all_are(true, "it has met one");
            lab.all_meet();
            lab.all_are(true, "all have met");
        }
    }
}

/// The case that kept two members apart: one is away for long, and another comes with an empty store, joins, or starts
/// with other seeds.
#[test]
fn a_member_that_comes_while_another_is_away_takes_the_answer_of_the_one_that_is_there() {
    let mut lab = Lab::of(3);
    lab.stop(2, true);
    lab.replace(1);
    assert_eq!(lab.open(), [true, false], "it has met nobody, and has no answer");
    lab.contact(0, 1);
    lab.all_are(true, "an empty store");

    // one more joins, whom the others' seeds do not name
    lab.stores.push(0);
    lab.ids.push(lab.make_store(3));
    lab.older.push(false);
    lab.vectors.push(VersionVector::new());
    lab.running.push(None);
    lab.seeds.push((0..4).collect());
    lab.start(3);
    lab.contact(1, 3);
    lab.all_are(true, "one joins");

    // a seed that nobody answers at, in one member's configuration alone
    lab.seeds[0].push(8);
    lab.restart(0);
    lab.all_are(true, "a stale seed, after a restart");
    lab.replace(0);
    lab.contact(0, 1);
    lab.all_are(true, "a stale seed and an empty store");
    lab.start(2);
    lab.all_meet();
    lab.all_are(true, "all are back");
}

#[test]
fn all_shut_when_one_goes_back_and_open_when_it_is_upgraded_again() {
    let mut lab = Lab::of(3);
    lab.downgrade(2);
    lab.all_are(true, "it has met nobody yet");
    // seen by one alone, which tells the other
    lab.contact(2, 0);
    assert_eq!(lab.open(), [false, true]);
    lab.contact(0, 1);
    lab.all_are(false, "one has seen it, the other has heard of it");
    lab.stop(2, true);
    lab.all_are(false, "it is down, and still a member");
    lab.start(2);
    lab.all_are_after_meeting(true, "upgraded again");
}

impl Lab {
    fn all_are_after_meeting(&mut self, open: bool, when: &str) {
        self.all_meet();
        self.all_are(open, when);
    }
}

/// All go back, and one comes forward with the answer it had: the first block of an older build shuts it. So does an
/// old directory of a member that was open.
#[test]
fn a_member_that_starts_open_beside_an_older_build_shuts_at_the_first_contact() {
    let mut lab = Lab::of(3);
    (0..3).for_each(|i| lab.downgrade(i));
    for (i, open) in [(0, false), (1, false), (2, true)] {
        lab.start(i);
        assert!(lab.running[i].as_ref().unwrap().engine.drops_spent_lives(), "as it stopped");
        if let Some(older) = (0..3).find(|j| lab.older[*j]) {
            lab.contact(i, older);
            assert!(!lab.running[i].as_ref().unwrap().engine.drops_spent_lives());
        }
        lab.all_are_after_meeting(open, "upgraded so far");
    }
}

/// Three that have all heard *old* of each other take it back once the one it was about is upgraded: none passes on
/// what it has only heard.
#[test]
fn an_old_that_is_heard_is_not_passed_on() {
    let mut lab = Lab::of(4);
    lab.downgrade(3);
    lab.all_are_after_meeting(false, "all three know it");
    lab.start(3);
    lab.contact(3, 0);
    assert!(!lab.open()[0], "the others still say it");
    lab.contact(3, 1);
    lab.contact(3, 2);
    lab.all_are_after_meeting(true, "all have its new word");
}

/// operations.md forbids a rewind by a build before 0.76.0 from the time that a member logs that it drops the lives. So
/// each time that a member begins to is in its log, also where it starts with that answer.
#[test]
fn a_member_logs_each_time_that_it_begins_to_drop_them_and_each_time_that_it_stops() {
    let drops = "every member can drop the spent lives of merge states: this one drops them now";
    let keeps = "runs a build before 0.76.0, which cannot drop the spent lives of merge states: this one keeps them too";
    let mut lab = Lab::of_older(3);
    let mut said = |what: &str, step: &mut dyn FnMut(&mut Lab)| {
        let logs = logs_of(|| step(&mut lab));
        assert_eq!(
            logs.lines().filter(|line| line.contains("spent lives")).count(),
            logs.matches(what).count(),
            "{logs}"
        );
        logs.matches(what).count()
    };
    assert_eq!(
        said(drops, &mut |lab| (0..3).for_each(|i| lab.start(i))),
        0,
        "none has met another"
    );
    assert_eq!(said(drops, &mut Lab::all_meet), 3);
    assert_eq!(said(drops, &mut |lab| lab.restart(0)), 1, "its store says so");
    assert_eq!(said(drops, &mut Lab::all_meet), 0, "nothing changes");
    let met = said(&format!("a member {keeps}"), &mut |lab| {
        lab.downgrade(2);
        lab.contact(2, 0);
    });
    assert_eq!(met, 1);
    let heard =
        said(&format!("a member says that another one {keeps}"), &mut |lab| lab.contact(0, 1));
    assert_eq!(heard, 1);
    assert_eq!(said(drops, &mut |lab| lab.restart(1)), 0, "it starts with no");
    assert_eq!(
        said(drops, &mut |lab| lab.start(2)),
        1,
        "a second upgrade: its store still says so"
    );
}

/// A member of an older build that is taken away for good counts until the others are started without it, its address no
/// longer in their seeds, and until its last write is as old as the retention: a process that has not met it cannot tell
/// it from one that is down.
#[test]
fn a_member_of_an_older_build_that_is_removed_counts_until_its_writes_are_old() {
    let mut lab = Lab::of(3);
    lab.downgrade(2);
    lab.all_meet();
    lab.stop(2, true);
    lab.all_are_after_meeting(false, "it is gone, and nobody knows for good");
    lab.restart(0);
    lab.restart(1);
    lab.all_are_after_meeting(false, "it is still a seed");
    lab.seeds[0].retain(|seed| *seed != 2);
    lab.seeds[1].retain(|seed| *seed != 2);
    lab.restart(0);
    lab.all_are_after_meeting(false, "one still has its last block");
    lab.restart(1);
    lab.all_are_after_meeting(false, "it has written, and was not met");
    lab.the_retention_passes();
    lab.all_are(true, "its writes are old");
}

/// The seeds leave out a member that is down, as a name does. None of the others opens before it has met it, nor does
/// one that comes with an empty store: the vectors of the others name it.
#[test]
fn in_an_upgrade_a_member_that_is_down_and_in_no_seeds_is_waited_for() {
    let mut lab = Lab::of_older(3);
    lab.stop(2, true);
    lab.seeds = vec![vec![0, 1]; 3];
    lab.start(0);
    lab.start(1);
    lab.all_are_after_meeting(false, "their stores name the one that is down");
    lab.replace(1);
    lab.all_are_after_meeting(false, "one has an empty store");
    lab.older[2] = true;
    lab.all_are_after_meeting(false, "it is back, of the older build");
    // The node that lost its store is in the vectors too, and is gone. The first member has met it, and heard that its
    // build could: that stays true.
    lab.start(2);
    lab.all_are_after_meeting(true, "all are of the new build");
}

/// A node that lost its store before anybody has met it is waited for until its writes are as old as the retention:
/// nobody knows what build it was, or that it does not come back.
#[test]
fn a_node_that_was_replaced_before_it_was_met_is_waited_for_until_its_writes_are_old() {
    let mut lab = Lab::of_older(3);
    lab.replace(1);
    lab.start(0);
    lab.start(2);
    lab.all_are_after_meeting(false, "it has written, and nobody has met it");
    (0..3).for_each(|i| lab.restart(i));
    lab.all_are_after_meeting(false, "nor after a restart of all");
    lab.the_retention_passes();
    lab.all_are(true, "its writes are old");
}

/// A member of an older build is down, and its address is given to another one, as happens to the pods of a cluster that is
/// upgraded. It is waited for all the same: nobody knows whether it comes back at another address.
#[test]
fn a_member_of_an_older_build_whose_address_another_one_got_is_waited_for() {
    let mut lab = Lab::of(3);
    lab.downgrade(2);
    lab.all_are_after_meeting(false, "one is of an older build");
    lab.replace(2);
    lab.all_are_after_meeting(false, "another node is at its address, and it was not met again");
    lab.the_retention_passes();
    lab.all_are(true, "its writes are old");

    // where it was of this build, nobody waits
    let mut lab = Lab::of(3);
    lab.replace(2);
    lab.all_are_after_meeting(true, "another node is at its address");
}

/// Only a node whose cluster is switched off drops them alone. One that knows no other member may have seeds that name
/// itself, or a name that nobody else is behind yet.
#[test]
fn a_node_that_knows_no_other_member_is_undecided_unless_it_is_said_to_be_the_only_one() {
    let dir = tempfile::tempdir().unwrap();
    let engine = |name: &str| Arc::new(Engine::open(&dir.path().join(name)).unwrap());
    let named = || vec![SeedSource::Dns { name: "members".into(), port: 1 }];
    let itself = || vec![SeedSource::Static(vec![addr(0)])];
    for (name, seeds) in [("none", vec![]), ("itself", itself()), ("a name", named())] {
        for expected in [None, Some(1), Some(2)] {
            let members = Members::default();
            members.seed_static_peers(&seeds, addr(0));
            members.record_discovered_peers([addr(0)], &Default::default());
            let store = engine(&format!("{name} {expected:?}"));
            begin(&store, &members, expected);
            members.weigh_words();
            assert_eq!(store.drops_spent_lives(), expected == Some(1), "{name}, {expected:?}");
        }
    }
}

/// A member whose seeds are a name waits for what it stands for, whoever has called it before.
#[test]
fn a_member_waits_until_its_seeds_are_known() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    let members = Members::default();
    members.seed_static_peers(&[SeedSource::Dns { name: "members".into(), port: 1 }], addr(0));
    begin(&store, &members, None);
    let node = NodeId::from_bytes([1; 16]);
    members.insert_for_test(addr(1), node);
    members.hear_spent_lives(node, Some(Undecided), Some(&VersionVector::new()), 1);
    assert!(!store.drops_spent_lives(), "the name has not been resolved");
    members.record_discovered_peers([addr(0), addr(1), addr(2)], &Default::default());
    members.weigh_words();
    assert!(!store.drops_spent_lives(), "it stands for one more");
    members.record_discovered_peers([addr(0), addr(1)], &Default::default());
    members.weigh_words();
    assert!(store.drops_spent_lives());
}

/// Where the operator says how many members there are, that many have to be known, and an address that stands for no
/// single member (a service's) holds nothing up. A member counts once its version vector was read, which a request does
/// not carry.
#[test]
fn the_operators_count_of_members_stands_in_for_the_seeds() {
    let dir = tempfile::tempdir().unwrap();
    let node = |n: u8| NodeId::from_bytes([n; 16]);
    for (expected, needed) in [(Some(3), 2), (Some(2), 1), (None, usize::MAX)] {
        let members = Members::default();
        members.seed_static_peers(&[SeedSource::Static(vec![addr(0), addr(9)])], addr(0));
        let store = Arc::new(Engine::open(&dir.path().join(format!("{expected:?}"))).unwrap());
        begin(&store, &members, expected);
        for known in 1..=2 {
            assert_eq!(store.drops_spent_lives(), known > needed, "{expected:?}");
            let peer = node(known as u8);
            members.insert_for_test(addr(known), peer);
            members.hear_spent_lives(peer, Some(Undecided), None, 2 * known as u64);
            assert_eq!(store.drops_spent_lives(), known > needed, "{expected:?}: it has asked");
            let vector = VersionVector::new();
            members.hear_spent_lives(peer, Some(Undecided), Some(&vector), 2 * known as u64 + 1);
        }
        assert_eq!(store.drops_spent_lives(), needed <= 2, "{expected:?}");
    }
}

/// A word that was decoded before another does not replace it, and a member is heard before gossip has brought it.
#[test]
fn words_count_in_the_order_they_were_decoded_and_before_the_member_is_known() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    let members = Members::default();
    members.seed_static_peers(&[SeedSource::Static(vec![addr(1)])], addr(0));
    begin(&store, &members, None);
    let peer = NodeId::from_bytes([1; 16]);
    members.hear_spent_lives(peer, Some(Open), None, 7);
    assert!(store.drops_spent_lives(), "not in the member set yet");
    members.hear_spent_lives(peer, None, None, 6);
    assert!(store.drops_spent_lives(), "decoded earlier");
    members.hear_spent_lives(peer, None, None, 8);
    assert!(!store.drops_spent_lives());
}

/// What is on the wire: a word, no word from an older build, and one of a later build that is not known here.
#[test]
fn a_block_of_an_older_build_has_no_word_and_a_word_of_a_later_one_is_undecided() {
    let read = |block: bson::Document| bson::deserialize_from_document::<Facts>(block).unwrap();
    for (word, name) in [(Open, "open"), (Undecided, "undecided"), (Old, "old")] {
        let block =
            bson::serialize_to_document(&Facts { spent_lives: Some(word), ..Facts::default() })
                .unwrap();
        assert_eq!(block.get_str("spent_lives").unwrap(), name);
        assert_eq!(read(block).spent_lives, Some(word));
    }
    let older = bson::serialize_to_document(&Facts::default()).unwrap();
    assert!(!older.contains_key("spent_lives"));
    assert_eq!(read(older.clone()).spent_lives, None);
    let mut later = older;
    later.insert("spent_lives", "some new word");
    assert_eq!(read(later).spent_lives, Some(Undecided));
}

/// It names each node it waits for and why, and nobody once it drops them.
#[test]
fn a_member_says_for_whom_it_waits() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    let members = Members::default();
    assert_eq!(members.spent_lives_wait(), None, "there is no gate yet");
    let node = |n: u8| NodeId::from_bytes([n; 16]);
    members.seed_static_peers(&[SeedSource::Static(vec![addr(1), addr(2)])], addr(0));
    begin(&store, &members, None);
    let waits = || members.spent_lives_wait().unwrap();
    let wait = |nodes: &[(u8, WaitsFor)], unnamed| SpentLivesWait {
        dropped: false,
        nodes: nodes.iter().map(|(n, why)| (node(*n), *why)).collect(),
        unnamed,
    };
    assert_eq!(waits(), wait(&[], true));
    members.insert_for_test(addr(1), node(1));
    members.insert_for_test(addr(2), node(2));
    assert_eq!(waits(), wait(&[(1, WaitsFor::NotHeard), (2, WaitsFor::NotHeard)], false));
    // `1` holds a write of `3`, which is not there; `2` is of an older build.
    let mut vector = VersionVector::new();
    let now = kimmy_storage::physical_now_ms();
    vector.insert(kimmy_core::Origin::new(node(3), Epoch::ZERO), Hlc::new(now, 0));
    members.hear_spent_lives(node(1), Some(Old), Some(&vector), 1);
    members.hear_spent_lives(node(2), None, Some(&VersionVector::new()), 2);
    let three =
        [(1, WaitsFor::KnowsOlderBuild), (2, WaitsFor::OlderBuild), (3, WaitsFor::NeverMet)];
    assert_eq!(waits(), wait(&three, false));
    // What one said that has gone down since still counts.
    members.remove_for_test(&addr(1));
    assert_eq!(waits(), wait(&three, false));
    members.insert_for_test(addr(1), node(1));
    // Both were upgraded: only the one that is gone is left.
    members.hear_spent_lives(node(1), Some(Undecided), None, 3);
    members.hear_spent_lives(node(2), Some(Undecided), None, 4);
    assert_eq!(waits(), wait(&[(3, WaitsFor::NeverMet)], false));
    assert!(!store.drops_spent_lives());
    members.hear_spent_lives(node(3), Some(Undecided), Some(&VersionVector::new()), 5);
    assert!(store.drops_spent_lives());
    assert_eq!(waits(), SpentLivesWait { dropped: true, ..SpentLivesWait::default() });
}

/// The version that an expiry ended has a word of its own (ADR-335). A member of 0.76.0 can drop spent lives and has no word on
/// the versions: the first is agreed on beside it, the second waits for it, and stops when such a member comes back.
#[test]
fn a_member_that_cannot_read_which_version_an_expiry_ended_holds_up_that_and_nothing_else() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    let members = Members::default();
    members.set_facts_source(Arc::new(|| Facts {
        spent_lives: Some(Undecided),
        expired_versions: Some(Undecided),
        ..Facts::default()
    }));
    members.seed_static_peers(&[SeedSource::Static(vec![addr(1)])], addr(0));
    begin(&store, &members, None);
    let node = NodeId::from_bytes([1; 16]);
    members.insert_for_test(addr(1), node);
    let does = || (store.drops_spent_lives(), store.names_expired_versions());
    let says = || {
        let block = members.local_facts().unwrap().0;
        (block.spent_lives, block.expired_versions)
    };
    let hears = |spent_lives, expired_versions, seq| {
        let block = Facts { spent_lives, expired_versions, ..Facts::default() };
        members.hear_words(node, &block, Some(&VersionVector::new()), seq);
    };
    assert_eq!((does(), says()), ((false, false), (Some(Undecided), Some(Undecided))));
    hears(Some(Undecided), None, 1);
    assert_eq!((does(), says()), ((true, false), (Some(Open), Some(Old))));
    hears(Some(Open), Some(Undecided), 2);
    assert_eq!((does(), says()), ((true, true), (Some(Open), Some(Open))));
    hears(Some(Open), None, 3);
    assert_eq!((does(), says()), ((true, false), (Some(Open), Some(Old))));

    // on the wire
    let block = Facts { expired_versions: Some(Open), ..Facts::default() };
    let block = bson::serialize_to_document(&block).unwrap();
    assert_eq!(block.get_str("expired_versions").unwrap(), "open");
    assert!(!block.contains_key("spent_lives"));
    assert!(
        !bson::serialize_to_document(&Facts::default()).unwrap().contains_key("expired_versions")
    );
}
