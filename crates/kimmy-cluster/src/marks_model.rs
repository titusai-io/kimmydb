//! Model of the catching-up marks (ADR-202, ADR-212, ADR-224): random schedules of 2 to 6 members over the real
//! [`CatchUp`], with documents that expire. It counts what the marks are for: a member that expires a document from an
//! old version, while another member, listed or absent, holds a newer one that was acknowledged.
//!
//! What is modelled is what stands around `CatchUp`: the tick with its contacts, the answer that is set aside and asked
//! again (ADR-224), what a peer can serve as entries and what only as state, retention, whole-database pulls, SWIM's
//! list, the expiry pass and who owns a document. Everything a mark does is the product's own code.
//!
//! One schedule is one seed and one [`Cfg`]. What happens to the members from outside (starts, stops, cut links, client
//! writes, whose turn it is, how time passes) comes from one stream of numbers that no rule touches, so the rules of
//! [`Rule`] are compared over the same schedules.
//!
//! `RULE=a|b|c SEEDS=2000 TTL_MS=60000 cargo test -p kimmy-cluster --lib marks_model -- --ignored --nocapture`
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use kimmy_core::{Epoch, Hlc, NodeId, Origin, VersionVector};

use crate::catchup::{
    CatchUp, Decision, Marker, MarksSeen, PageEnd, Reached, ReplayTick, StalledPull, Tick,
};
use crate::facts::{CatchUpReason, Facts};
use crate::health::DEFAULT_FANOUT;
use crate::membership::Members;

const WAIT: Duration = Duration::from_secs(120);
const SYNC: Duration = Duration::from_secs(5);
const M: usize = 6;
const DOCS: usize = 24;
/// What a clear stood on: only judges that had been told and had not begun, or others that had cleared against such.
const TOLD: &str = "against told";
const AFTER_TOLD: &str = "after one against told";
const FOR_EVER: i64 = i64::MAX;
/// Members and their writes: how far each origin is held.
type V = [u64; M];

// -- the rules -----------------------------------------------------------------------------------------------------------

/// What a member that was told that it lacks history, and has not begun to take it, may do.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Rule {
    /// (a) 0.76.0: nothing is different about it. It is a judge and does owner work.
    Now,
    /// (b) It judges nobody and does no owner work, until it begins, has the entries, or was not told for the wait.
    Strict,
    /// (c) It does no owner work, as in (b), and says that it was told. A member that would clear against it takes it for
    /// a judge only if it has itself reached, within the wait, every member that it knows of.
    WhileAway,
}

thread_local! {
    static RULE: Cell<Rule> = const { Cell::new(Rule::Now) };
}

/// Under (c) such a member says so by a reason without `catching_up`: 0.76.0 never sends that.
pub(crate) fn says_told(peer: &Reached) -> bool {
    peer.facts.as_deref().is_some_and(|f| !f.catching_up && f.catching_up_reason.is_some())
}

/// Asked by [`CatchUp::evaluate`]: is a peer that says so a judge for this member now?
pub(crate) fn told_judges(
    marker: &Marker,
    reached: &BTreeMap<NodeId, (Instant, Reached)>,
    tick: &Tick<'_>,
) -> bool {
    if RULE.get() != Rule::WhileAway {
        return true;
    }
    // Whom this member knows of: every id that it saw since the mark was set, which the marker keeps on disk (SWIM's
    // list, contacts, and the origins in the vectors that it was shown), and every origin of its own vector.
    let own = tick.mine_witnessed.iter().map(|(origin, _)| origin.node);
    let known: BTreeSet<NodeId> =
        marker.seen.iter().copied().chain(own).filter(|id| *id != tick.me).collect();
    !marker.overflowed
        && tick.expected_members.is_none_or(|expected| known.len() + 1 >= expected)
        && known.iter().all(|id| {
            tick.live.is_none_or(|live| live.contains(id))
                && reached.get(id).is_some_and(|(at, _)| tick.now.duration_since(*at) <= WAIT)
        })
}

// -- small things -------------------------------------------------------------------------------------------------------

fn addr(i: usize) -> std::net::SocketAddr {
    ([127, 0, 0, 1], 7_000 + i as u16).into()
}
fn node(n: usize) -> NodeId {
    NodeId::from_bytes([n as u8 + 1; 16])
}
fn vv(v: &V) -> VersionVector {
    let mut out = VersionVector::new();
    for (i, at) in v.iter().enumerate().filter(|(_, at)| **at > 0) {
        out.insert(Origin::new(node(i), Epoch::ZERO), Hlc::new(*at, 0));
    }
    out
}
fn covers(a: &V, b: &V) -> bool {
    a.iter().zip(b).all(|(a, b)| a >= b)
}
fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

#[derive(Clone)]
struct Rng(u64);
impl Rng {
    fn new(seed: u64, stream: u64) -> Self {
        let mut r = Self(
            (seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ stream.wrapping_mul(0xD1B5_4A32_D192_ED03))
                | 1,
        );
        (0..4).for_each(|_| {
            r.pick(2);
        });
        r
    }
    fn pick(&mut self, of: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        ((self.0 >> 11) % of.max(1) as u64) as usize
    }
    fn chance(&mut self, per_mille: usize) -> bool {
        self.pick(1000) < per_mille
    }
    fn between(&mut self, from: i64, to: i64) -> i64 {
        from + self.pick((to - from).max(1) as usize) as i64
    }
}

// -- what is modelled ----------------------------------------------------------------------------------------------------

/// A version of a document: the write `k` of the member `o`.
#[derive(Clone, Copy, Debug)]
struct Version {
    o: usize,
    k: u64,
    at: i64,
    expires: i64,
}

enum Answer {
    /// What it brings, and up to where.
    Entries(V, Box<[Vec<u64>; M]>),
    Horizon,
    /// The next entry is too large to be sent ("cannot replicate").
    Nothing,
}

/// What a contact read of a peer.
#[derive(Clone)]
struct Said {
    p: usize,
    theirs: V,
    facts: Arc<Facts>,
    /// It had been told that it lacks history, and had not begun to take it, whether its facts say so or not.
    told: bool,
}

enum Doing {
    Idle,
    Begin(usize),
    AskedVersions(usize),
    GotVersions(Said),
    Answered(Said, Answer),
    AskedPage(Said),
}

struct Pull {
    grant: Option<V>,
    left: usize,
    moved: Instant,
}

/// How a member lost its last mark.
#[derive(Clone, Copy)]
struct Clear {
    /// What it stood on, see [`World::judge`].
    why: &'static str,
}

struct Member {
    r: Rng,
    dir: tempfile::TempDir,
    /// `None` while it does not run.
    c: Option<Arc<CatchUp>>,
    starts_at: Option<Instant>,
    /// It never comes back.
    gone: bool,
    fresh: bool,
    level: V,
    log: [BTreeSet<u64>; M],
    collected: V,
    /// What it holds as a snapshot's state (ADR-224).
    state: V,
    /// Its own entries that no frame holds.
    unsend: Vec<u64>,
    pulls: BTreeMap<usize, Pull>,
    /// Peers whose answer was set aside, and in which tick.
    deferred: BTreeMap<usize, u64>,
    /// Who told it of history that it has not begun to take, and when last.
    told: BTreeMap<usize, Instant>,
    tick: u64,
    tick_started: Instant,
    cursor: usize,
    queue: VecDeque<usize>,
    set_aside: Vec<usize>,
    carried: Vec<usize>,
    tried: BTreeSet<usize>,
    doing: Doing,
    since: Option<MarksSeen>,
    reached: Vec<Reached>,
    next_try: BTreeMap<usize, (Instant, u32)>,
    tick_at: Instant,
    gc_at: Instant,
    expiry_at: Instant,
    contact_at: Instant,
    listed: BTreeSet<usize>,
    members: Members,
    alive: BTreeMap<usize, Instant>,
    /// Whether each peer said last that it is catching up.
    heard: BTreeMap<usize, bool>,
    last: BTreeMap<usize, (Instant, Said)>,
    cleared: Option<Clear>,
    whole_pulls: usize,
}

impl Member {
    fn up(&self) -> bool {
        self.c.is_some()
    }
    fn is_set(&self) -> bool {
        match &self.c {
            Some(c) => c.is_set(),
            None => self.dir.path().join(crate::catchup::FILE).exists(),
        }
    }
    /// It was told that it lacks history and has not begun to take it. One that is not told again within the wait goes on
    /// without: the peer is gone.
    fn is_told(&self, now: Instant) -> bool {
        self.told.values().any(|at| now.duration_since(*at) < WAIT)
    }
    fn works(&self, now: Instant) -> bool {
        self.up() && !self.is_set() && (RULE.get() == Rule::Now || !self.is_told(now))
    }
    fn facts(&self, now: Instant) -> Facts {
        let reason = self.c.as_ref().unwrap().reason();
        let told = reason.is_none() && self.is_told(now);
        Facts {
            catching_up: reason.is_some() || told && RULE.get() == Rule::Strict,
            catching_up_reason: reason
                .or((told && RULE.get() == Rule::WhileAway).then_some(CatchUpReason::Snapshot)),
            ..Facts::default()
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct Cfg {
    n: usize,
    /// Members that begin empty, at some time before `faults_ms` or within a minute.
    joiners: usize,
    /// In thousandths: contacts that fail at each of their steps; and for each step of the schedule a stop or start, a
    /// link cut or mended, a client's write. Until `faults_ms`.
    loss: usize,
    restarts: usize,
    partitions: usize,
    writes: usize,
    faults_ms: u64,
    /// Time one step takes at most, in ms. One member does one step at a time.
    step_ms: usize,
    /// Pages of a whole-database pull, at most.
    pages: usize,
    /// How often a member begins with an entry that no frame holds, in thousandths.
    large: usize,
    /// How long the oplog is kept, or 0 for ever.
    ret_ms: i64,
    /// Members that come back from a backup.
    restored: usize,
    /// How often another member begins as it was some time ago, up to twice the retention, in thousandths.
    stale: usize,
    /// A stale member starts up to so many ms later than the rest.
    late_ms: usize,
    /// How often a member holds an origin only as state from the start, in thousandths.
    history: usize,
    /// One more member holds all there is and is away for this many ms, or for good with `u64::MAX`, or never was.
    away_ms: u64,
    /// The members are cut into two halves from 10 s on until then.
    halves_ms: u64,
    /// The last member without a mark is stopped once, for this long.
    kill_last_ms: u64,
    /// All members are restarted one after the other from 30 s on, each once the one before answers clients.
    roll: bool,
    /// An origin whose member was replaced long ago is in every vector.
    replaced: bool,
    /// When the versions that a newer one follows expire.
    expire_ms: (i64, i64),
}

#[derive(Default, Debug, Clone)]
struct Out {
    all_marked: bool,
    silent_ms: u128,
    settled: bool,
    /// Every member is marked for good.
    stuck: bool,
    /// They all hold the same then.
    stuck_level: bool,
    /// And one of them at least has reached, within the wait, every member that it knows of.
    stuck_knows_all: bool,
    /// The reason of each mark then.
    stuck_as: String,
    end_ms: i64,
    /// Documents that were expired from an old version, by what let the member do it. `lost`: a member that is there, or
    /// comes back, holds a newer version. `gone`: only one that never comes back does.
    lost: BTreeMap<&'static str, usize>,
    gone: BTreeMap<&'static str, usize>,
    /// Clears by the rule and what they stood on, and those by a member that was behind any other.
    clears: BTreeMap<&'static str, usize>,
    behind: BTreeMap<&'static str, usize>,
    bad: Vec<String>,
    trace: Vec<String>,
}

struct World {
    out: Out,
    m: Vec<Member>,
    cut: BTreeSet<(usize, usize)>,
    now: Instant,
    t0: Instant,
    r: Rng,
    cfg: Cfg,
    traced: bool,
    expiry: Duration,
    /// When each write was made, in ms from the start.
    wrote: [Vec<i64>; M],
    docs: Vec<Vec<Version>>,
    deleted: Vec<bool>,
}

impl World {
    fn ms(&self) -> i64 {
        self.now.duration_since(self.t0).as_millis() as i64
    }
    fn at(&self, o: usize, k: u64) -> i64 {
        self.wrote[o][k as usize - 1]
    }
    fn linked(&self, a: usize, b: usize) -> bool {
        self.m[a].up() && self.m[b].up() && !self.cut.contains(&(a.min(b), a.max(b)))
    }
    fn component(&self, i: usize) -> BTreeSet<usize> {
        let mut seen = BTreeSet::from([i]);
        let mut todo = vec![i];
        while let Some(a) = todo.pop() {
            for b in 0..self.m.len() {
                if self.linked(a, b) && seen.insert(b) {
                    todo.push(b);
                }
            }
        }
        seen.remove(&i);
        seen
    }
    fn say(&mut self, what: impl FnOnce(&Self) -> String) {
        if !self.traced {
            return;
        }
        let marks: String = self
            .m
            .iter()
            .map(|m| match &m.c {
                None if m.gone => '-',
                None => 'x',
                Some(c) if c.is_set() && c.unknown(self.now) => 'u',
                Some(c) if c.is_set() => match c.reason() {
                    Some(CatchUpReason::Restored) => 'R',
                    Some(CatchUpReason::SeededEmpty) => 'E',
                    _ => 'S',
                },
                Some(_) if m.is_told(self.now) => 't',
                Some(_) => '.',
            })
            .collect();
        let line = format!("{:>8} [{marks}] {}", self.ms(), what(self));
        self.out.trace.push(line);
    }
    fn bad(&mut self, what: String) {
        self.say(|_| format!("BAD: {what}"));
        self.out.bad.push(what);
    }

    /// Whether one that holds `level` lacks history of `p`.
    fn lacks_history(&self, p: usize, level: &V) -> bool {
        let mine = &self.m[p];
        let below = |of: &V| (0..M).any(|o| level[o] < mine.level[o].min(of[o]));
        below(&mine.collected) || below(&mine.state)
    }
    fn is_behind(&self, level: &V) -> bool {
        self.m.iter().any(|m| !covers(level, &m.level))
    }

    /// What `p` answers one that holds `level`.
    fn serve(&mut self, p: usize, level: &V) -> Answer {
        if self.lacks_history(p, level) {
            return Answer::Horizon;
        }
        let mine = &self.m[p];
        let mut brought = mine.level;
        let blocked = mine.unsend.iter().find(|u| **u > level[p] && mine.log[p].contains(u));
        if let Some(u) = blocked {
            brought[p] = u - 1;
        }
        if blocked.is_some() && !(0..M).any(|o| brought[o] > level[o]) {
            return Answer::Nothing;
        }
        let entries = std::array::from_fn(|o| {
            mine.log[o].range(level[o] + 1..).take_while(|k| **k <= brought[o]).copied().collect()
        });
        let gap = (0..M).find_map(|o| {
            (level[o] + 1..=brought[o]).find(|k| !mine.log[o].contains(k)).map(|k| (o, k))
        });
        if let Some(gap) = gap {
            self.bad(format!("{p} passes over {gap:?} in what it serves"));
        }
        Answer::Entries(brought, Box::new(entries))
    }

    fn reached(&mut self, i: usize, said: Said) {
        let (p, now) = (said.p, self.now);
        let m = &mut self.m[i];
        m.reached.push(Reached {
            node: node(p),
            servable: vv(&said.theirs),
            witnessed: vv(&said.theirs),
            facts: Some(Arc::clone(&said.facts)),
        });
        m.next_try.remove(&p);
        m.last.insert(p, (now, said));
        if m.r.chance(700) {
            m.c.as_ref().unwrap().replay_finished(node(p));
        }
        m.doing = Doing::Idle;
    }

    fn failed(&mut self, i: usize, p: usize) {
        let entry = self.m[i].next_try.entry(p).or_insert((self.now, 0));
        entry.1 += 1;
        entry.0 = self.now + Duration::from_secs((5u64 << (entry.1 - 1).min(6)).min(300));
        self.m[i].doing = Doing::Idle;
    }

    /// Retention.
    fn collect(&mut self, i: usize) {
        if self.cfg.ret_ms == 0 || self.now < self.m[i].gc_at {
            return;
        }
        self.m[i].gc_at = self.now + Duration::from_secs(30);
        self.collect_before(i, self.ms() - self.cfg.ret_ms);
    }
    fn collect_before(&mut self, i: usize, cutoff: i64) {
        for o in 0..M {
            let gone: Vec<u64> =
                self.m[i].log[o].iter().copied().filter(|k| self.at(o, *k) < cutoff).collect();
            let m = &mut self.m[i];
            for k in gone {
                m.log[o].remove(&k);
                m.collected[o] = m.collected[o].max(k);
            }
        }
    }

    /// Peers that this tick has not tried and that are not backing off.
    fn extras(&self, i: usize) -> Vec<usize> {
        let m = &self.m[i];
        let ready = |p: &usize| m.next_try.get(p).is_none_or(|(at, _)| *at <= self.now);
        m.listed.iter().copied().filter(|p| !m.tried.contains(p) && ready(p)).collect()
    }

    fn tick_begins(&mut self, i: usize) {
        let now = self.now;
        for p in self.component(i) {
            self.m[i].alive.insert(p, now);
        }
        let me = &mut self.m[i];
        // A member that is gone is listed for some seconds more, and not for the same time at each.
        let lag = Duration::from_secs(3 + me.r.pick(12) as u64);
        let listed: BTreeSet<usize> = me
            .alive
            .iter()
            .filter(|(_, at)| now.duration_since(**at) < lag)
            .map(|(p, _)| *p)
            .collect();
        for p in listed.difference(&me.listed) {
            me.members.insert_for_test(addr(*p), node(*p));
            me.next_try.remove(p);
        }
        for p in me.listed.difference(&listed) {
            me.members.remove_for_test(&addr(*p));
            me.heard.remove(p);
        }
        me.listed = listed;
        me.tick += 1;
        me.tick_started = now;
        let c = me.c.as_ref().unwrap();
        c.first_tick(now);
        me.since = Some(c.marks_seen());
        me.reached.clear();
        me.tried.clear();
        // Those carried over from the last tick first, and then the rotation.
        let mut chosen: Vec<usize> =
            std::mem::take(&mut me.carried).into_iter().filter(|p| me.listed.contains(p)).collect();
        chosen.truncate(DEFAULT_FANOUT);
        me.tried.extend(chosen.iter().copied());
        let rest = self.extras(i);
        let me = &mut self.m[i];
        let take = (DEFAULT_FANOUT - chosen.len()).min(rest.len());
        chosen.extend((0..take).map(|k| rest[(me.cursor + k) % rest.len()]));
        me.cursor = me.cursor.wrapping_add(take);
        me.tried.extend(chosen.iter().copied());
        me.queue = chosen.into();
    }

    fn step(&mut self, i: usize, faults: bool) {
        if !self.m[i].up() {
            return;
        }
        self.collect(i);
        if self.now >= self.m[i].expiry_at {
            self.m[i].expiry_at = self.now + self.expiry;
            self.expire(i);
        }
        let now = self.now;
        let loss = if faults { self.cfg.loss } else { 0 };
        match std::mem::replace(&mut self.m[i].doing, Doing::Idle) {
            Doing::Idle => {
                let me = &mut self.m[i];
                if let Some(p) = me.queue.pop_front() {
                    me.doing = Doing::Begin(p);
                } else if let Some(p) = me.set_aside.pop() {
                    if now < me.tick_started + SYNC {
                        me.doing = Doing::Begin(p);
                    } else {
                        me.carried.push(p);
                        me.carried.append(&mut me.set_aside);
                    }
                } else if let Some(since) = me.since.take() {
                    me.tick_at = now.max(me.tick_started + SYNC);
                    self.judge(i, since);
                } else if now >= me.tick_at {
                    self.tick_begins(i);
                }
            }
            Doing::Begin(p) => {
                self.m[i].contact_at = now;
                self.m[i].doing = Doing::AskedVersions(p);
            }
            Doing::AskedVersions(p) => {
                if self.lost(i, p, loss) {
                    return self.failed(i, p);
                }
                // Each hears what the other says of itself.
                let facts = Arc::new(self.m[p].facts(now));
                let mine = self.m[i].facts(now).catching_up;
                self.m[p].heard.insert(i, mine);
                self.m[i].heard.insert(p, facts.catching_up);
                let (theirs, told) = (self.m[p].level, self.m[p].is_told(now));
                self.m[i].doing = Doing::GotVersions(Said { p, theirs, facts, told });
            }
            Doing::GotVersions(said) => {
                let p = said.p;
                if covers(&self.m[i].level, &said.theirs) {
                    let me = &mut self.m[i];
                    me.pulls.remove(&p);
                    me.deferred.remove(&p);
                    me.told.remove(&p);
                    return self.reached(i, said);
                }
                if self.lost(i, p, loss) {
                    return self.failed(i, p);
                }
                let level = self.m[i].level;
                let answer = self.serve(p, &level);
                self.m[i].doing = Doing::Answered(said, answer);
            }
            Doing::Answered(said, answer) => self.answered(i, said, answer, loss),
            Doing::AskedPage(said) => {
                let p = said.p;
                if self.lost(i, p, loss) {
                    return self.failed(i, p);
                }
                let grant = self.m[p].level;
                let me = &mut self.m[i];
                let (mut page, marked) = me.c.as_ref().unwrap().page_arrives(now);
                marked.unwrap();
                page.end(PageEnd::MovedThePull);
                drop(page);
                let pull = me.pulls.get_mut(&p).unwrap();
                let grant = *pull.grant.get_or_insert(grant);
                pull.left -= 1;
                pull.moved = now;
                if pull.left > 0 {
                    // A round ends five seconds before its timeout of 30; the next contact goes on.
                    if now.duration_since(me.contact_at) >= Duration::from_secs(25) {
                        return self.reached(i, said);
                    }
                    me.doing = Doing::AskedPage(said);
                    return;
                }
                me.pulls.remove(&p);
                for (o, grant) in grant.into_iter().enumerate() {
                    if grant > me.level[o] {
                        me.level[o] = grant;
                        me.state[o] = grant;
                    }
                }
                self.say(|_| format!("{i} has {p}'s snapshot"));
                self.reached(i, said);
            }
        }
    }

    fn lost(&mut self, i: usize, p: usize, loss: usize) -> bool {
        !self.linked(i, p) || self.m[i].r.chance(loss)
    }

    fn answered(&mut self, i: usize, said: Said, answer: Answer, loss: usize) {
        let (p, now) = (said.p, self.now);
        if self.m[i].r.chance(loss) {
            return self.failed(i, p);
        }
        match answer {
            Answer::Nothing => return self.failed(i, p),
            Answer::Entries(brought, entries) => {
                for (o, has) in entries.into_iter().enumerate() {
                    let m = &mut self.m[i];
                    let level = m.level[o];
                    m.log[o].extend(has.into_iter().filter(|k| *k > level));
                    m.level[o] = level.max(brought[o]);
                }
                let me = &mut self.m[i];
                me.deferred.remove(&p);
                me.told.remove(&p);
                if covers(&me.level, &said.theirs) {
                    me.pulls.remove(&p);
                }
                return self.reached(i, said);
            }
            Answer::Horizon => {}
        }
        if !self.m[i].pulls.contains_key(&p) {
            let more = self.extras(i);
            let me = &mut self.m[i];
            let live = me.deferred.remove(&p).is_some_and(|set| me.tick <= set + 1);
            if !live && !(me.queue.is_empty() && more.is_empty()) {
                // Set aside: the others first (ADR-224).
                me.deferred.insert(p, me.tick);
                me.told.insert(p, now);
                me.next_try.remove(&p);
                if me.queue.is_empty() {
                    let from = me.cursor % more.len();
                    let more: Vec<usize> =
                        (0..more.len().min(2)).map(|k| more[(from + k) % more.len()]).collect();
                    me.tried.extend(more.iter().copied());
                    me.queue.extend(more);
                }
                me.set_aside.push(p);
                self.say(|_| {
                    format!("{i} is told by {p} that it lacks history, and asks others first")
                });
                return;
            }
            me.told.remove(&p);
            me.c.as_ref().unwrap().pull_begins(now).unwrap();
            let left = 1 + me.r.pick(self.cfg.pages);
            me.pulls.insert(p, Pull { grant: None, left, moved: now });
            me.whole_pulls += 1;
            self.say(|_| format!("{i} begins a whole pull from {p}"));
        }
        self.m[i].doing = Doing::AskedPage(said);
    }

    fn judge(&mut self, i: usize, since: MarksSeen) {
        let now = self.now;
        let me = &self.m[i];
        let c = Arc::clone(me.c.as_ref().unwrap());
        let live: BTreeSet<NodeId> = me.members.node_ids();
        let mine = vv(&me.level);
        let held: Vec<(&usize, &Pull)> =
            me.pulls.iter().filter(|(p, _)| me.listed.contains(p)).collect();
        let is_moving = |pull: &Pull| now.duration_since(pull.moved) <= WAIT;
        let stalled: Vec<StalledPull> = held
            .iter()
            .filter(|(_, pull)| !is_moving(pull))
            .map(|(p, pull)| StalledPull {
                peer: node(**p),
                pages: 1,
                idle: now.duration_since(pull.moved),
            })
            .collect();
        c.replay_note_members(&ReplayTick {
            me: node(i),
            members: Some(&me.members),
            reached: &me.reached,
            expected_members: None,
            now,
        });
        c.replay_settle();
        c.refresh();
        let decided = c.evaluate(&Tick {
            me: node(i),
            reached: &me.reached,
            mine_witnessed: &mine,
            mine_servable: &mine,
            snapshot_pending: held.iter().any(|(_, pull)| is_moving(pull)),
            stalled: &stalled,
            live: Some(&live),
            expected_members: None,
            now,
            since,
        });
        let Decision::Cleared(rule) = decided else { return };
        // Whom it cleared against: the peers reached within the wait that said that they are not catching up.
        let judges: Vec<&Said> = me
            .last
            .values()
            .filter(|(at, said)| now.duration_since(*at) <= WAIT && !said.facts.catching_up)
            .map(|(_, said)| said)
            .collect();
        // Why each of them is no judge to stand on, if so: it knew itself that it lacks history; it was cleared against
        // such a one and is still behind; or it did not know it, but this member would tell it.
        let after = |said: &Said| {
            let judge = &self.m[said.p];
            let by = judge.cleared.map_or("", |clear| clear.why);
            !judge.is_set() && matches!(by, TOLD | AFTER_TOLD) && self.is_behind(&judge.level)
        };
        let class = |said: &&Said| match () {
            () if said.told => TOLD,
            () if after(said) => AFTER_TOLD,
            () if self.lacks_history(i, &said.theirs) => "judge lacks history, not told yet",
            () => "judge not told",
        };
        let classes: BTreeSet<&str> = judges.iter().map(class).collect();
        let why = if rule != "dominance" {
            rule
        } else if classes.is_empty() {
            "no judge"
        } else if classes.iter().all(|class| *class == TOLD || *class == AFTER_TOLD) {
            if classes.contains(TOLD) { TOLD } else { AFTER_TOLD }
        } else if !classes.contains("judge not told") {
            "judge lacks history, not told yet"
        } else {
            "judge not told"
        };
        let behind = self.is_behind(&me.level);
        *self.out.clears.entry(why).or_default() += 1;
        *self.out.behind.entry(why).or_default() += usize::from(behind);
        self.m[i].cleared = Some(Clear { why });
        self.say(|_| format!("{i} clears by {rule}: {why}, behind some member: {behind}"));
    }

    /// The version of `doc` that one with `level` holds.
    fn held(&self, doc: usize, level: &V) -> Option<Version> {
        self.docs[doc].iter().copied().filter(|v| level[v.o] >= v.k).max_by_key(|v| (v.at, v.o))
    }

    /// The expiry pass of `i`.
    fn expire(&mut self, i: usize) {
        if !self.m[i].works(self.now) {
            return;
        }
        let at = self.ms();
        for doc in 0..self.docs.len() {
            if self.deleted[doc] {
                continue;
            }
            let me = &self.m[i];
            // Rendezvous over itself and the listed peers that it has heard say that they are not catching up.
            let weight = |p: usize| Rng::new(doc as u64 + 1, p as u64 + 99).pick(1 << 40);
            let candidates =
                me.listed.iter().copied().filter(|p| me.heard.get(p).is_some_and(|behind| !behind));
            if candidates.chain([i]).max_by_key(|p| (weight(*p), *p)) != Some(i) {
                continue;
            }
            let Some(mine) = self.held(doc, &me.level).filter(|v| v.expires <= at) else {
                continue;
            };
            let newest = *self.docs[doc].iter().max_by_key(|v| (v.at, v.o)).unwrap();
            self.deleted[doc] = true;
            if newest.expires <= at {
                continue;
            }
            let holders: Vec<usize> = (0..self.m.len())
                .filter(|p| *p != i && self.m[*p].level[newest.o] >= newest.k)
                .collect();
            // One that a restore took back before anybody else had it was lost by that.
            if holders.is_empty() {
                continue;
            }
            let only_gone = holders.iter().all(|p| self.m[*p].gone);
            let linked = holders.iter().any(|p| self.linked(i, *p));
            let why = match me.cleared {
                _ if me.is_told(self.now) => "told itself, has not begun",
                Some(Clear { why: "judge not told" }) if linked => "judge not told, holder linked",
                Some(Clear { why }) => why,
                // It was told, and then the peer had only an entry that cannot be sent, or was gone.
                None if !me.told.is_empty() => "told, then nothing more",
                None if linked => "never told, holder linked",
                None => "never told",
            };
            let out = if only_gone { &mut self.out.gone } else { &mut self.out.lost };
            *out.entry(why).or_default() += 1;
            self.say(|_| {
                format!("LOST ({why}, only one that is gone has it: {only_gone}): {i} expires {doc} from {mine:?}, newest {newest:?}")
            });
        }
    }

    // -- starts and stops ------------------------------------------------------------------------------------------------

    fn start(&mut self, i: usize) {
        let now = self.now;
        let (level, expiry) = (self.m[i].level[i], self.expiry);
        let m = &mut self.m[i];
        let c = CatchUp::open(m.dir.path(), WAIT);
        if std::mem::take(&mut m.fresh) {
            c.note_store_created_this_run();
            c.arm_replay_at(Hlc::ZERO, None, now).unwrap();
            c.mark_at(CatchUpReason::SeededEmpty, now).unwrap();
        } else {
            c.arm_replay_at(Hlc::new(level, 0), None, now).unwrap();
        }
        m.c = Some(c);
        m.starts_at = None;
        m.tick_at = now + ms(m.r.pick(500) as u64);
        m.gc_at = now + Duration::from_secs(15);
        m.expiry_at = now + expiry;
        self.say(|_| format!("{i} starts"));
    }

    /// What is only in memory is gone, what it was told among it.
    fn stop(&mut self, i: usize) {
        let m = &mut self.m[i];
        m.c = None;
        m.doing = Doing::Idle;
        m.queue.clear();
        m.set_aside.clear();
        m.carried.clear();
        m.since = None;
        m.deferred.clear();
        m.told.clear();
        m.next_try.clear();
        m.listed.clear();
        m.members = Members::default();
        m.alive.clear();
        m.heard.clear();
        m.last.clear();
        self.say(|_| format!("{i} stops"));
    }

    /// A member as it is before it starts.
    fn add(&mut self, seed: u64, starts_at: Option<Instant>) -> usize {
        let i = self.m.len();
        self.m.push(Member {
            r: Rng::new(seed, 1 + i as u64),
            dir: tempfile::tempdir().unwrap(),
            c: None,
            starts_at,
            gone: starts_at.is_none(),
            fresh: false,
            level: [0; M],
            log: Default::default(),
            collected: [0; M],
            state: [0; M],
            unsend: Vec::new(),
            pulls: BTreeMap::new(),
            deferred: BTreeMap::new(),
            told: BTreeMap::new(),
            tick: 0,
            tick_started: self.now,
            cursor: 0,
            queue: VecDeque::new(),
            set_aside: Vec::new(),
            carried: Vec::new(),
            tried: BTreeSet::new(),
            doing: Doing::Idle,
            since: None,
            reached: Vec::new(),
            next_try: BTreeMap::new(),
            tick_at: self.now,
            gc_at: self.now,
            expiry_at: self.now,
            contact_at: self.now,
            listed: BTreeSet::new(),
            members: Members::default(),
            alive: BTreeMap::new(),
            heard: BTreeMap::new(),
            last: BTreeMap::new(),
            cleared: None,
            whole_pulls: 0,
        });
        i
    }

    /// What a member that is not new holds at its start.
    fn fill(
        &mut self,
        i: usize,
        large: &[Option<u64>; M],
        holds_all: bool,
        restored: bool,
        ago: i64,
    ) {
        let cfg = self.cfg;
        self.m[i].unsend.extend(large[i]);
        for o in 0..M {
            if self.wrote[o].is_empty() {
                continue;
            }
            // It holds what there was so long ago, but of its own writes only a restored member lacks some.
            let own = o == i && !restored;
            let mut level = match own {
                true => self.wrote[o].len() as u64,
                false => self.wrote[o].iter().filter(|at| **at <= -ago).count() as u64,
            };
            // Beside what it lacks for its age, a member lacks some of what the others wrote.
            let lacks = self.r.chance(500);
            let up_to = self.r.pick(11) as u64;
            if lacks && !own && !holds_all {
                level = level.min(up_to);
            }
            // An entry that no frame holds never reached another member.
            if let Some(large) = large[o].filter(|_| o != i) {
                level = level.min(large - 1);
            }
            // Some of it only as state, from an earlier snapshot.
            let as_state = self.r.chance(cfg.history);
            let through = 1 + self.r.pick(level as usize) as u64;
            let m = &mut self.m[i];
            m.level[o] = level;
            m.log[o] = (1..=level).collect();
            if as_state && level > 0 {
                m.log[o] = m.log[o].split_off(&(through + 1));
                m.state[o] = through;
            }
        }
        if cfg.ret_ms > 0 {
            self.collect_before(i, -ago - cfg.ret_ms);
        }
        if restored {
            // As the restore command leaves it.
            crate::catchup::write_marker(self.m[i].dir.path(), CatchUpReason::Restored).unwrap();
        }
    }

    /// A client writes to `i`: it extends a document that would expire.
    fn write(&mut self, i: usize, doc: usize, large: bool) {
        let (at, level) = (self.ms(), self.m[i].level);
        // Its later writes would be above what it lost: a restored member has a new epoch, which is not modelled.
        if !self.m[i].up() || level[i] as usize != self.wrote[i].len() {
            return;
        }
        let k = level[i] + 1;
        self.wrote[i].push(at);
        self.m[i].level[i] = k;
        self.m[i].log[i].insert(k);
        if large {
            self.m[i].unsend.push(k);
        }
        if !self.deleted[doc] && self.held(doc, &level).is_some_and(|v| v.expires > at) {
            self.docs[doc].push(Version { o: i, k, at, expires: FOR_EVER });
        }
    }

    fn there(&self) -> impl Iterator<Item = &Member> {
        self.m.iter().filter(|m| !m.gone)
    }

    /// Whether `i` has reached every member that it knows of within the wait: by its marker and its own vector.
    fn has_reached_all(&self, i: usize) -> bool {
        let m = &self.m[i];
        let Some(marker) = m.c.as_ref().and_then(|c| c.marker()) else { return false };
        (0..M)
            .filter(|p| *p != i && (m.level[*p] > 0 || marker.seen.contains(&node(*p))))
            .all(|p| m.last.get(&p).is_some_and(|(at, _)| self.now.duration_since(*at) <= WAIT))
    }

    fn done(&self) -> bool {
        let top = self.there().fold([0; M], |mut top: V, m| {
            (0..M).for_each(|o| top[o] = top[o].max(m.level[o]));
            top
        });
        self.there().all(|m| m.up() && !m.is_set() && covers(&m.level, &top))
    }
}

fn run(seed: u64, cfg: Cfg, traced: bool) -> Out {
    let t0 = Instant::now();
    let expiry = std::env::var("TTL_MS").ok().and_then(|s| s.parse().ok()).unwrap_or(60_000);
    let mut w = World {
        out: Out::default(),
        m: Vec::new(),
        cut: BTreeSet::new(),
        now: t0,
        t0,
        r: Rng::new(seed, 0),
        cfg,
        traced,
        expiry: ms(expiry),
        wrote: Default::default(),
        docs: vec![Vec::new(); DOCS],
        deleted: vec![false; DOCS],
    };
    let has_away = cfg.away_ms > 0;
    let named = cfg.n + usize::from(has_away);
    let span = if cfg.ret_ms > 0 { 2 * cfg.ret_ms } else { 600_000 };

    // What was written before the start, and which of it no frame holds.
    let mut large = [None; M];
    for o in 0..named {
        let mut at: Vec<i64> = (0..10).map(|_| -w.r.between(0, span)).collect();
        at.sort_unstable();
        w.wrote[o] = at;
        let (is_large, which) = (w.r.chance(cfg.large), 1 + w.r.pick(10) as u64);
        large[o] = is_large.then_some(which);
        for k in 1..=10 {
            let (doc, at) = (w.r.pick(DOCS), w.at(o, k));
            w.docs[doc].push(Version { o, k, at, expires: FOR_EVER });
        }
    }
    if cfg.replaced {
        assert!(named < M, "no place for the one that was replaced");
        w.wrote[M - 1] = vec![-span; 1];
    }
    for doc in 0..DOCS {
        w.docs[doc].sort_by_key(|v| (v.at, v.o));
        // A version expires after the next one was written. Half of the documents wait for a client to extend them.
        for v in 0..w.docs[doc].len() {
            let next = w.docs[doc].get(v + 1).map(|next| next.at);
            let (from, to) = cfg.expire_ms;
            let expires = w.r.between(from.max(next.unwrap_or(0)), to);
            if w.r.chance(500) || next.is_some() {
                w.docs[doc][v].expires = expires;
            }
        }
    }

    // The members.
    let first = w.r.pick(cfg.n);
    for i in 0..cfg.n {
        let restored = (i + cfg.n - first) % cfg.n < cfg.restored;
        let (stale, back, late) =
            (w.r.chance(cfg.stale), w.r.between(0, span), w.r.pick(cfg.late_ms) as u64);
        let ago = if restored || stale { back } else { 0 };
        let late = if stale && !restored { late } else { 0 };
        let begins = w.r.pick(5_000) as u64;
        w.add(seed, Some(t0 + ms(begins + late)));
        w.fill(i, &large, false, restored, ago);
    }
    if has_away {
        let back = (cfg.away_ms != u64::MAX).then(|| t0 + ms(cfg.away_ms));
        let i = w.add(seed, back);
        w.fill(i, &large, true, false, 0);
    }
    for _ in 0..cfg.joiners {
        let at = w.r.pick(cfg.faults_ms.max(60_000) as usize) as u64;
        let i = w.add(seed, Some(t0 + ms(at)));
        w.m[i].fresh = true;
    }
    if cfg.replaced {
        w.m.iter_mut().filter(|m| !m.fresh).for_each(|m| {
            m.level[M - 1] = 1;
            m.collected[M - 1] = u64::from(cfg.ret_ms > 0);
            if cfg.ret_ms == 0 {
                m.log[M - 1].insert(1);
            }
        });
    }
    let half = 1 + w.r.pick(cfg.n - 1);

    let mut rolled = if cfg.roll { 0 } else { cfg.n };
    let mut roll_at = t0 + Duration::from_secs(30);
    let mut killed_last = cfg.kill_last_ms == 0;
    let mut stuck_since: Option<Instant> = None;
    let away_ms = if cfg.away_ms == u64::MAX { 0 } else { cfg.away_ms };
    let last_event = cfg.faults_ms.max(away_ms).max(cfg.halves_ms).max(cfg.late_ms as u64);
    let limit = t0 + ms(last_event) + Duration::from_secs(4_000);
    let (mut halved, mut quiet) = (false, false);
    while w.now < limit {
        let was = w.now;
        w.now += ms(1 + w.r.pick(cfg.step_ms) as u64);
        let now = w.now;
        // What comes from outside. Its numbers are drawn whatever the members do.
        for i in 0..w.m.len() {
            if w.m[i].starts_at.is_some_and(|at| now >= at) {
                w.start(i);
            }
        }
        let faults = w.ms() < cfg.faults_ms as i64;
        if faults {
            let (stops, i) = (w.r.chance(cfg.restarts), w.r.pick(w.m.len()));
            if stops && w.m[i].up() {
                w.stop(i);
            } else if stops && w.m[i].starts_at.is_none() && !w.m[i].gone {
                w.start(i);
            }
            let (cuts, a, b) =
                (w.r.chance(cfg.partitions), w.r.pick(w.m.len()), w.r.pick(w.m.len()));
            let link = (a.min(b), a.max(b));
            if cuts && a != b && !w.cut.remove(&link) {
                w.cut.insert(link);
            }
            if cuts {
                w.say(|w| format!("links cut: {:?}", w.cut));
            }
        } else if !quiet {
            quiet = true;
            if !halved {
                w.cut.clear();
            }
            for i in 0..w.m.len() {
                if !w.m[i].up() && w.m[i].starts_at.is_none() && !w.m[i].gone {
                    w.start(i);
                }
            }
        }
        if faults || w.ms() < cfg.halves_ms as i64 {
            let (writes, i, doc) = (w.r.chance(cfg.writes), w.r.pick(w.m.len()), w.r.pick(DOCS));
            let is_large = w.r.chance(cfg.large / 3);
            if writes {
                w.write(i, doc, is_large);
            }
        }
        if cfg.halves_ms > 0 && !halved && w.ms() >= 10_000 && w.ms() < cfg.halves_ms as i64 {
            halved = true;
            for a in 0..half {
                w.cut.extend((half..w.m.len()).map(|b| (a, b)));
            }
            w.say(|w| format!("two halves: {:?}", w.cut));
        }
        if halved && w.ms() >= cfg.halves_ms as i64 {
            halved = false;
            w.cut.clear();
            w.say(|_| "the halves see each other".into());
        }
        if rolled < cfg.n && now >= roll_at {
            let answers = |m: &Member| m.c.as_ref().is_some_and(|c| !c.gated(now));
            if (0..rolled).all(|i| answers(&w.m[i])) {
                if w.m[rolled].up() {
                    w.stop(rolled);
                    w.m[rolled].starts_at = Some(now + Duration::from_secs(2));
                }
                rolled += 1;
                roll_at = now + Duration::from_secs(20);
            }
        }
        if !killed_last {
            let free: Vec<usize> = (0..w.m.len()).filter(|i| !w.m[*i].is_set()).collect();
            if let [last] = free[..]
                && w.m[last].up()
            {
                w.stop(last);
                w.m[last].starts_at = Some(now + ms(cfg.kill_last_ms));
                killed_last = true;
            }
        }
        let i = w.r.pick(w.m.len());
        w.step(i, faults);

        let is_all = w.there().all(Member::is_set);
        if is_all && !w.out.all_marked {
            w.out.all_marked = true;
            w.say(|_| "EVERY MEMBER IS MARKED".into());
        }
        if w.m.iter().all(|m| m.c.as_ref().is_none_or(|c| c.gated(now))) {
            w.out.silent_ms += now.duration_since(was).as_millis();
        }
        let ready = !faults
            && !halved
            && rolled == cfg.n
            && w.ms() >= last_event as i64
            && w.m.iter().all(|m| m.starts_at.is_none());
        if ready && w.done() {
            w.out.settled = true;
            break;
        }
        // All of them marked for half an hour, with nothing to come: that is for good.
        stuck_since = if ready && is_all { stuck_since.or(Some(now)) } else { None };
        if stuck_since.is_some_and(|since| now.duration_since(since) > Duration::from_secs(1_800)) {
            break;
        }
    }
    w.out.end_ms = w.ms();
    if !w.out.settled {
        let levels: Vec<V> = w.there().map(|m| m.level).collect();
        if w.there().all(Member::is_set) {
            w.out.stuck = true;
            w.out.stuck_level = levels.iter().all(|level| *level == levels[0]);
            w.out.stuck_knows_all = (0..w.m.len()).any(|i| w.has_reached_all(i));
            let mut reasons: Vec<&str> = w
                .there()
                .filter_map(|m| m.c.as_ref()?.reason())
                .map(|reason| reason.label())
                .collect();
            reasons.sort_unstable();
            reasons.dedup();
            w.out.stuck_as = reasons.join("+");
            w.say(|_| format!("every member is marked for good: {levels:?}"));
        } else {
            w.bad(format!("it does not end: {levels:?}"));
        }
    }
    w.out
}

// -- the cases -----------------------------------------------------------------------------------------------------------

fn count_seeds(outs: &[(u64, Out)], is: impl Fn(&Out) -> bool) -> Vec<u64> {
    outs.iter().filter(|(_, out)| is(out)).map(|(seed, _)| *seed).collect()
}

fn sweep(case: &str, row: &str, base: impl Fn(u64) -> Cfg) {
    let env = |name: &str| std::env::var(name).ok();
    let which = env("RULE").unwrap_or_else(|| "a".into());
    RULE.set(match &*which {
        "a" => Rule::Now,
        "b" => Rule::Strict,
        "c" => Rule::WhileAway,
        other => panic!("no rule {other}"),
    });
    if env("ROW").is_some_and(|only| only != row) {
        return;
    }
    // One seed, with all that happens in it.
    if let Some(seed) = env("SEED").and_then(|s| s.parse().ok()) {
        let out = run(seed, base(seed), true);
        println!("{case} {row} rule {which} seed {seed} {:?}", base(seed));
        out.trace.iter().for_each(|line| println!("{line}"));
        println!("lost {:?} gone {:?} settled {}", out.lost, out.gone, out.settled);
        return;
    }
    let seeds: u64 = env("SEEDS").and_then(|s| s.parse().ok()).unwrap_or(300);
    let outs: Vec<(u64, Out)> =
        (1..=seeds).map(|seed| (seed, run(seed, base(seed), false))).collect();
    let mut sums: [BTreeMap<&str, usize>; 4] = Default::default();
    let mut schedules: [BTreeMap<&str, usize>; 2] = Default::default();
    for (_, out) in &outs {
        for (sum, of) in sums.iter_mut().zip([&out.lost, &out.gone, &out.clears, &out.behind]) {
            of.iter().for_each(|(why, n)| *sum.entry(why).or_default() += n);
        }
        for (sum, of) in schedules.iter_mut().zip([&out.lost, &out.gone]) {
            of.keys().for_each(|why| *sum.entry(why).or_default() += 1);
        }
    }
    let lost = count_seeds(&outs, |out| !out.lost.is_empty());
    let gone = count_seeds(&outs, |out| !out.gone.is_empty());
    let stuck = count_seeds(&outs, |out| out.stuck);
    let level = count_seeds(&outs, |out| out.stuck_level && out.stuck_knows_all);
    let mut stuck_as = BTreeMap::<&str, usize>::new();
    outs.iter()
        .filter(|(_, o)| o.stuck)
        .for_each(|(_, o)| *stuck_as.entry(&o.stuck_as).or_default() += 1);
    let bad = count_seeds(&outs, |out| !out.bad.is_empty());
    let all = count_seeds(&outs, |out| out.all_marked);
    let mut silent: Vec<u128> = outs.iter().map(|(_, out)| out.silent_ms / 1000).collect();
    silent.sort_unstable();
    println!(
        "== {case} | {row} | rule {which} | runs {seeds} | lost {} | lost, holder gone {} | against told {} | for good {} \
         | of them all level and one has reached all {} | bad {} | ever all marked {} | silent p50 {} p99 {}",
        lost.len(),
        gone.len(),
        sums[2].get("against told").unwrap_or(&0),
        stuck.len(),
        level.len(),
        bad.len(),
        all.len(),
        silent[silent.len() / 2],
        silent[(silent.len() - 1) * 99 / 100],
    );
    println!("   lost, schedules by cause {:?}, documents {:?}", schedules[0], sums[0]);
    println!("   holder gone, schedules by cause {:?}", schedules[1]);
    println!("   clears {:?}, by a member behind another {:?}", sums[2], sums[3]);
    println!(
        "   for good, by the reasons {stuck_as:?}, not level {}",
        count_seeds(&outs, |out| out.stuck && !out.stuck_level).len()
    );
    println!("   seeds lost {lost:?}");
    println!("   seeds for good {stuck:?}");
    if !bad.is_empty() {
        println!("   seeds bad {bad:?}");
        let (seed, out) = outs.iter().find(|(_, out)| !out.bad.is_empty()).unwrap();
        println!("   first bad: seed {seed}: {:?}", &out.bad[..out.bad.len().min(3)]);
    }
}

const PLAIN: Cfg = Cfg {
    n: 3,
    joiners: 0,
    loss: 0,
    restarts: 0,
    partitions: 0,
    writes: 0,
    faults_ms: 0,
    step_ms: 40,
    pages: 6,
    large: 0,
    ret_ms: 240_000,
    restored: 0,
    stale: 0,
    late_ms: 0,
    history: 0,
    away_ms: 0,
    halves_ms: 0,
    kill_last_ms: 0,
    roll: false,
    replaced: false,
    expire_ms: (-60_000, 900_000),
};
/// Lost connections, restarts, links cut and writes, and pulls of minutes, for 20 minutes.
const LONG: Cfg = Cfg {
    loss: 10,
    restarts: 2,
    partitions: 2,
    writes: 2,
    faults_ms: 1_200_000,
    step_ms: 400,
    pages: 200,
    expire_ms: (-60_000, 1_800_000),
    ..PLAIN
};
const FOR_GOOD: u64 = u64::MAX;

fn away(ms: u64) -> String {
    match ms {
        0 => "all there".into(),
        FOR_GOOD => "newest away for good".into(),
        ms => format!("newest away {} s", ms / 1000),
    }
}
fn n(s: u64) -> usize {
    2 + (s % 4) as usize
}

/// One restored, some hold state.
#[test]
#[ignore = "a model, run by hand"]
fn b03_restored_history() {
    for away_ms in [0, 100_000, 300_000, FOR_GOOD] {
        sweep("b03", &away(away_ms), |s| Cfg {
            n: n(s),
            restored: 1,
            away_ms,
            history: 300,
            ret_ms: 0,
            ..PLAIN
        });
    }
}
/// One restored, others back after longer than retention, the newest away.
#[test]
#[ignore = "a model, run by hand"]
fn c01_stale() {
    for away_ms in [150_000, 420_000, FOR_GOOD] {
        sweep("c01", &away(away_ms), |s| Cfg {
            n: n(s),
            restored: 1,
            stale: 500,
            large: 250,
            away_ms,
            ..PLAIN
        });
    }
}
/// The same, and those others start later than the restored one, which is through with its waits then.
#[test]
#[ignore = "a model, run by hand"]
fn c01_stale_late() {
    for away_ms in [420_000, 900_000, FOR_GOOD] {
        sweep("c01 late", &away(away_ms), |s| Cfg {
            n: n(s),
            restored: 1,
            stale: 500,
            late_ms: 400_000,
            away_ms,
            ..PLAIN
        });
    }
}
/// What a loss against a told judge needs on 0.76.0: some members with a mark that are through with their waits, the newest
/// away, and one that comes back after longer than retention and has somebody else to ask first.
#[test]
#[ignore = "a model, run by hand"]
fn m01_window() {
    for away_ms in [900_000, FOR_GOOD] {
        sweep("m01", &away(away_ms), |s| {
            let n = 3 + (s % 3) as usize;
            Cfg { n, restored: n - 1, stale: 1000, late_ms: 400_000, away_ms, ..PLAIN }
        });
    }
}
/// Some restored, some back after a time, some hold state.
#[test]
#[ignore = "a model, run by hand"]
fn c02_stale_state() {
    for away_ms in [0, 150_000, 420_000, FOR_GOOD] {
        sweep("c02", &away(away_ms), |s| Cfg {
            n: n(s),
            restored: (s % 3) as usize % 2,
            stale: 500,
            large: 250,
            history: 350,
            away_ms,
            ..PLAIN
        });
    }
}
/// The same, and a member was replaced long ago: its origin is in every vector, and nobody comes.
#[test]
#[ignore = "a model, run by hand"]
fn c02_replaced() {
    for away_ms in [0, 420_000] {
        sweep("c02 replaced", &away(away_ms), |s| Cfg {
            n: 2 + (s % 3) as usize,
            restored: (s % 3) as usize % 2,
            stale: 500,
            history: 350,
            replaced: true,
            away_ms,
            ..PLAIN
        });
    }
}
#[test]
#[ignore = "a model, run by hand"]
fn c03_stale_faults() {
    for away_ms in [0, 200_000, FOR_GOOD] {
        sweep("c03 faults", &away(away_ms), |s| Cfg {
            n: n(s),
            restored: (s % 2) as usize,
            stale: 400,
            large: 150,
            ret_ms: [240_000, 600_000][(s / 2 % 2) as usize],
            history: 300,
            away_ms,
            ..LONG
        });
    }
}
#[test]
#[ignore = "a model, run by hand"]
fn c04_retention_and_joins() {
    sweep("c04", "faults, members join empty", |s| Cfg {
        n: 2 + (s % 3) as usize,
        joiners: 1 + (s % 2) as usize,
        ret_ms: 300_000,
        stale: 300,
        history: 200,
        ..LONG
    });
}
#[test]
#[ignore = "a model, run by hand"]
fn c05_kill_last_retention() {
    sweep("c05", "the last without a mark is stopped", |s| Cfg {
        n: 3 + (s % 3) as usize,
        step_ms: 200,
        pages: 60,
        kill_last_ms: 200_000,
        ret_ms: 300_000,
        stale: 300,
        history: 300,
        ..PLAIN
    });
}
/// All members are restarted one after the other, as an upgrade does it.
#[test]
#[ignore = "a model, run by hand"]
fn c06_roll() {
    for away_ms in [0, 420_000] {
        sweep("c06 roll", &away(away_ms), |s| Cfg {
            n: n(s),
            restored: (s % 2) as usize,
            stale: 300,
            history: 300,
            roll: true,
            away_ms,
            ..PLAIN
        });
    }
}
/// Two halves of a cluster, both written to, see each other again after longer than retention.
#[test]
#[ignore = "a model, run by hand"]
fn e01_two_halves() {
    for away_ms in [0, 900_000, FOR_GOOD] {
        sweep("e01 halves", &away(away_ms), |s| {
            let halves_ms = [300_000, 600_000][(s / 4 % 2) as usize];
            Cfg {
                n: n(s),
                halves_ms,
                writes: 4,
                away_ms,
                expire_ms: (halves_ms as i64, 1_500_000),
                ..PLAIN
            }
        });
    }
}
/// The same, and one in the halves was restored or was away before, and some hold state.
#[test]
#[ignore = "a model, run by hand"]
fn e02_two_halves_and_state() {
    for away_ms in [0, 900_000, FOR_GOOD] {
        sweep("e02 halves, state", &away(away_ms), |s| {
            let halves_ms = [300_000, 600_000][(s / 4 % 2) as usize];
            Cfg {
                n: n(s),
                halves_ms,
                writes: 4,
                restored: (s % 3) as usize % 2,
                stale: 300,
                history: 200,
                away_ms,
                expire_ms: (halves_ms as i64, 1_500_000),
                ..PLAIN
            }
        });
    }
}
