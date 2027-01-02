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
//! In the first three rules an expiry is done everywhere at once, and a loss is counted where one is decided. In the others
//! (`o`, `d`, `e`) it is an entry that travels as the writes do, each member has a record of each document, tombstones go
//! after retention, and a loss is what no member holds in the end.
//!
//! `RULE=a|b|c|o|d|e SEEDS=2000 TTL_MS=60000 cargo test -p kimmy-cluster --lib marks_model -- --ignored --nocapture`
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

/// A number that a run by hand sets in the environment: what a row does not say, and rules that are broken on purpose, so
/// that it shows whether the counts notice it.
fn knob(name: &'static str, or: u64) -> u64 {
    thread_local! {
        static READ: std::cell::RefCell<BTreeMap<&'static str, u64>> = const { std::cell::RefCell::new(BTreeMap::new()) };
    }
    READ.with_borrow_mut(|read| {
        *read
            .entry(name)
            .or_insert_with(|| std::env::var(name).ok().and_then(|s| s.parse().ok()).unwrap_or(or))
    })
}
fn wait() -> Duration {
    Duration::from_secs(knob("WAIT_S", 120))
}
fn fanout() -> usize {
    knob("FANOUT", DEFAULT_FANOUT as u64) as usize
}
fn absent() -> Duration {
    Duration::from_secs(knob("ABSENT_S", 600))
}
const SYNC: Duration = Duration::from_secs(5);
const M: usize = 6;
/// Origins: the writes of each member, and the expiries it makes during a schedule. These have an origin of their own, as all
/// that a restored member writes has.
const O: usize = 2 * M;
const DOCS: usize = 24;
/// What a clear stood on: only judges that had been told and had not begun, or others that had cleared against such.
const TOLD: &str = "against told";
const AFTER_TOLD: &str = "after one against told";
const FOR_EVER: i64 = i64::MAX;
/// Members and their writes: how far each origin is held.
type V = [u64; O];
/// A stamp: when, in ms from the start, and by which origin.
type At = (i64, usize);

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

/// What an expiry ends, and how it is counted.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Expiry {
    /// (a), (b), (c): it is done everywhere at once.
    AtOnce,
    /// (o) An entry that travels. A delete like any other, as in 0.76.0: it beats every version with an older stamp.
    BeatsOlder,
    /// (d), (e): it beats the version it saw, and what that one beats.
    BeatsSeen,
}

/// Whether members that are level clear against each other, marked or not.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Level {
    No,
    /// (e): one that has been absent for [`absent`] is left out.
    ButTheAbsent,
    /// (f): see [`all_are_level`].
    Known,
}

thread_local! {
    static RULE: Cell<Rule> = const { Cell::new(Rule::Now) };
    static EXPIRY: Cell<Expiry> = const { Cell::new(Expiry::AtOnce) };
    static LEVEL: Cell<Level> = const { Cell::new(Level::No) };
    static FOR_F: std::cell::RefCell<ForF> = std::cell::RefCell::default();
    static LEVEL_SEEN: std::cell::RefCell<Option<LevelSeen>> =
        const { std::cell::RefCell::new(None) };
    /// Whether the member that is judged now has reached every member it knows of that is not absent.
    static ASKED_ALL: Cell<bool> = const { Cell::new(false) };
}

/// What the product's [`crate::level_clear::Sights::level_with`] judged when it held: its window and each reached peer's
/// tick-end time and whether `mine_witnessed` covered what it served.
struct LevelSeen {
    within: Duration,
    reached: BTreeMap<NodeId, (Instant, bool)>,
}

/// Record the window and contacts that [`crate::level_clear::Sights::level_with`] stood on, for [`World::ahead_of`].
pub(crate) fn note_level(
    within: Duration,
    reached: &BTreeMap<NodeId, (Instant, Reached)>,
    mine: &VersionVector,
) {
    LEVEL_SEEN.set(Some(LevelSeen {
        within,
        reached: reached
            .iter()
            .map(|(id, (at, peer))| (*id, (*at, mine.covers(&peer.servable))))
            .collect(),
    }));
}

/// Asked by [`CatchUp::evaluate`] where no rule of its own clears the mark.
pub(crate) fn level_clears(
    marker: &Marker,
    reached: &BTreeMap<NodeId, (Instant, Reached)>,
    tick: &Tick<'_>,
    window: &[&Reached],
) -> bool {
    match LEVEL.get() {
        Level::No => false,
        // A member that nobody it reached within the wait is ahead of, marked or not, and that has reached everybody it
        // knows of but those that are absent.
        Level::ButTheAbsent => {
            let is_mark = |reason| matches!(reason, None | Some(CatchUpReason::Snapshot));
            let only_marks = is_mark(Some(marker.reason))
                && window
                    .iter()
                    .all(|p| is_mark(p.facts.as_deref().and_then(|f| f.catching_up_reason)));
            (knob("MARKS_ONLY", 0) == 0 || only_marks)
                && (ASKED_ALL.get() || knob("NOT_ASKED", 0) == 1)
                && !tick.reached.is_empty()
                && !tick.snapshot_pending
                && (knob("NO_COVER", 0) == 1
                    || window.iter().all(|peer| tick.mine_witnessed.covers(&peer.servable)))
        }
        Level::Known => trial() && FOR_F.with_borrow(|f| all_are_level(marker, reached, tick, f)),
    }
}

/// What (f) needs beside the tick.
#[derive(Default)]
pub(crate) struct ForF {
    /// The longer of the wait and what the rotation takes for a full turn.
    pub(crate) within: Duration,
    /// Those that count no more: neither listed nor reached for longer than the retention, and no newer write of theirs known.
    pub(crate) gone: BTreeSet<NodeId>,
}

/// (f): a member marked `snapshot` that is level with every member it knows of. Each of them it has reached within the
/// time, none is ahead of the other, and none says that it was restored or begins empty: those are for the operator, or for
/// the mutual clear.
pub(crate) fn all_are_level(
    marker: &Marker,
    reached: &BTreeMap<NodeId, (Instant, Reached)>,
    tick: &Tick<'_>,
    f: &ForF,
) -> bool {
    let any_reason = knob("ANY_REASON", 0) == 1;
    let any_cover = knob("NO_COVER", 0) == 1;
    let named = |vector: &VersionVector| -> Vec<NodeId> {
        vector.iter().map(|(origin, _)| origin.node).collect()
    };
    let mut known: BTreeSet<NodeId> = marker.seen.clone();
    known.extend(tick.live.into_iter().flatten());
    known.extend(named(tick.mine_witnessed));
    for (_, peer) in reached.values() {
        known.extend(named(&peer.servable).into_iter().chain(named(&peer.witnessed)));
    }
    known.remove(&tick.me);
    let counting: Vec<&NodeId> = known.iter().filter(|id| !f.gone.contains(id)).collect();
    let is_level = |id: &NodeId| {
        let last = reached
            .get(id)
            .filter(|(at, _)| tick.now.saturating_duration_since(*at) <= f.within)
            .map(|(_, peer)| peer);
        let Some(peer) = last else { return knob("NOT_ASKED", 0) == 1 };
        let reason = peer.facts.as_deref().and_then(|facts| facts.catching_up_reason);
        let is_theirs = matches!(reason, None | Some(CatchUpReason::Snapshot));
        let covered = tick.mine_witnessed.covers(&peer.servable)
            && (knob("ONE_WAY", 0) == 1 || peer.witnessed.covers(tick.mine_servable));
        tick.live.is_none_or(|live| live.contains(id))
            && (is_theirs || any_reason)
            && (covered || any_cover)
    };
    (marker.reason == CatchUpReason::Snapshot || any_reason)
        && !marker.overflowed
        && !tick.reached.is_empty()
        && !tick.snapshot_pending
        && tick.expected_members.is_none_or(|expected| counting.len() + 1 >= expected)
        && !counting.is_empty()
        && counting.into_iter().all(is_level)
}

// -- the order -----------------------------------------------------------------------------------------------------------

/// What was said last of a document.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Word {
    Version(Version),
    /// A client's delete.
    Deleted(At),
    /// An expiry, and the version it was decided on.
    Expired {
        at: At,
        saw: At,
    },
}

impl Word {
    fn at(&self) -> At {
        match self {
            Self::Version(v) => v.stamp(),
            Self::Deleted(at) | Self::Expired { at, .. } => *at,
        }
    }
    /// Its place in the one order of all that is said of a document. A write and a client's delete are at their stamp. An
    /// expiry is directly above the version it saw, whenever it was made; of two of the same version the later is above.
    fn place(&self) -> (At, Option<At>) {
        match self {
            Self::Expired { at, saw } if EXPIRY.get() == Expiry::BeatsSeen => (*saw, Some(*at)),
            other => (other.at(), None),
        }
    }
}

/// The merge of a document: the highest place wins.
fn merged(a: Option<Word>, b: Option<Word>) -> Option<Word> {
    match (a, b) {
        (Some(a), Some(b)) => Some(if b.place() > a.place() { b } else { a }),
        (a, b) => a.or(b),
    }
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
                && reached.get(id).is_some_and(|(at, _)| tick.now.duration_since(*at) <= wait())
        })
}

// -- small things -------------------------------------------------------------------------------------------------------

fn addr(i: usize) -> std::net::SocketAddr {
    ([127, 0, 0, 1], 7_000 + i as u16).into()
}
fn node(n: usize) -> NodeId {
    NodeId::from_bytes([n as u8 + 1; 16])
}
/// The time by the clock on the wall at the start of a run, so that what was written before it has one too.
const WALL: i64 = 1 << 40;

/// Whether rule (f) is the model's own, [`all_are_level`], with or without something in it broken on purpose, and not the
/// product's.
fn trial() -> bool {
    ["TRIAL", "NOT_ASKED", "NO_COVER", "ANY_REASON"].iter().any(|name| knob(name, 0) == 1)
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
#[derive(Clone, Copy, Debug, PartialEq)]
struct Version {
    o: usize,
    k: u64,
    at: i64,
    expires: i64,
}
impl Version {
    fn stamp(&self) -> At {
        (self.at, self.o)
    }
}

enum Answer {
    /// What it brings, and up to where.
    Entries(V, Box<[Vec<u64>; O]>),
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
    /// How far the one that serves it was at the first page, and what it said of each document then.
    grant: Option<(V, [Option<Word>; DOCS])>,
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
    log: [BTreeSet<u64>; O],
    /// What it says of each document, where an expiry travels.
    words: [Option<Word>; DOCS],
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
    /// How long the last ticks took.
    ticks: VecDeque<Duration>,
    /// When it was last seen to get a mark.
    marked_at: Option<Instant>,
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
    /// When each peer was last listed or reached, since the start.
    there: BTreeMap<usize, Instant>,
    started: Instant,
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
        self.told.values().any(|at| now.duration_since(*at) < wait())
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
    /// Where an expiry travels: documents that a member expired from an old version while another member held a newer one, by
    /// what let it do so. That is what `lost` and `gone` are in the other rules; here they are what the end shows.
    decided: BTreeMap<&'static str, usize>,
    decided_gone: BTreeMap<&'static str, usize>,
    expiries: usize,
    /// Documents that a member had as expired and then as a newer version.
    back: usize,
    /// Documents that members that are level show differently in the end. `apart`: one shows the newest version that any of
    /// them was given, whose time is not up, and another does not. `apart_old`: one shows a version whose time is up, or an
    /// older one than they were given: it was away for longer than retention, and the others have collected the tombstone.
    apart: usize,
    apart_old: usize,
    /// Clears of a member that is level with all it reached and behind another, by [`World::ahead_of`].
    ahead: BTreeMap<&'static str, usize>,
    /// Marked for good while all members there ever were are back.
    stuck_all_back: bool,
    unmarked_behind_ms: u128,
    all_marked_ms: u128,
    level_early: usize,
    level_early_behind: usize,
    served_behind_unsaid_ms: u128,
    lost_given: usize,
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
    wrote: [Vec<i64>; O],
    docs: Vec<Vec<Version>>,
    deleted: Vec<bool>,
    /// What each entry says of which document.
    says: BTreeMap<(usize, u64), (usize, Word)>,
    /// The newest version at the last expiry that was decided on an older one, and what let the member do it.
    over: BTreeMap<usize, (At, &'static str)>,
    came_back: BTreeSet<usize>,
}

impl World {
    fn ms(&self) -> i64 {
        self.now.duration_since(self.t0).as_millis() as i64
    }
    fn at(&self, o: usize, k: u64) -> i64 {
        self.wrote[o][k as usize - 1]
    }
    /// Where the write `k` of the origin `o` stands, as the product reads it: its time, and its place among the writes.
    fn hlc(&self, o: usize, k: u64) -> Hlc {
        if k == 0 {
            return Hlc::ZERO;
        }
        Hlc::new(u64::try_from(WALL + self.at(o, k)).unwrap(), k.try_into().unwrap())
    }

    fn vv(&self, v: &V) -> VersionVector {
        let mut out = VersionVector::new();
        for (o, k) in v.iter().enumerate().filter(|(_, k)| **k > 0) {
            let origin = Origin::new(node(o % M), Epoch::from_u64((o / M) as u64));
            out.insert(origin, self.hlc(o, *k));
        }
        out
    }

    fn wall_ms(&self) -> u64 {
        u64::try_from(WALL + self.ms()).unwrap()
    }

    fn linked(&self, a: usize, b: usize) -> bool {
        let lasting = knob("RING", 0) == 1 && a.abs_diff(b) == 2 && self.m.len() == 4;
        self.m[a].up() && self.m[b].up() && !lasting && !self.cut.contains(&(a.min(b), a.max(b)))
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
        let below = |of: &V| (0..O).any(|o| level[o] < mine.level[o].min(of[o]));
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
        if blocked.is_some() && !(0..O).any(|o| brought[o] > level[o]) {
            return Answer::Nothing;
        }
        let entries = std::array::from_fn(|o| {
            mine.log[o].range(level[o] + 1..).take_while(|k| **k <= brought[o]).copied().collect()
        });
        let gap = (0..O).find_map(|o| {
            (level[o] + 1..=brought[o]).find(|k| !mine.log[o].contains(k)).map(|k| (o, k))
        });
        if let Some(gap) = gap {
            self.bad(format!("{p} passes over {gap:?} in what it serves"));
        }
        Answer::Entries(brought, Box::new(entries))
    }

    fn reached(&mut self, i: usize, said: Said) {
        let (p, now, theirs) = (said.p, self.now, self.vv(&said.theirs));
        let m = &mut self.m[i];
        m.reached.push(Reached {
            node: node(p),
            servable: theirs.clone(),
            witnessed: theirs,
            facts: Some(Arc::clone(&said.facts)),
        });
        m.next_try.remove(&p);
        m.there.insert(p, now);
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
        for word in &mut self.m[i].words {
            if word.is_some_and(|w| !matches!(w, Word::Version(_)) && w.at().0 < cutoff) {
                *word = None;
            }
        }
        for o in 0..O {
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
        me.there.extend(listed.iter().map(|p| (*p, now)));
        me.listed = listed;
        me.tick += 1;
        me.ticks.push_back(now.duration_since(me.tick_started));
        if me.ticks.len() > 16 {
            me.ticks.pop_front();
        }
        me.tick_started = now;
        let c = me.c.as_ref().unwrap();
        c.first_tick(now);
        me.since = Some(c.marks_seen());
        me.reached.clear();
        me.tried.clear();
        // Those carried over from the last tick first, and then the rotation.
        let mut chosen: Vec<usize> =
            std::mem::take(&mut me.carried).into_iter().filter(|p| me.listed.contains(p)).collect();
        chosen.truncate(fanout());
        me.tried.extend(chosen.iter().copied());
        let rest = self.extras(i);
        let me = &mut self.m[i];
        let take = (fanout() - chosen.len()).min(rest.len());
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
                let grant = (self.m[p].level, self.m[p].words);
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
                let (grant, words) = grant;
                for (o, grant) in grant.into_iter().enumerate() {
                    if grant > me.level[o] {
                        me.level[o] = grant;
                        me.state[o] = grant;
                    }
                }
                for (doc, word) in words.into_iter().enumerate() {
                    self.hears(i, doc, word);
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
                    let level = self.m[i].level[o];
                    for k in has.iter().filter(|k| **k > level) {
                        if let Some((doc, word)) = self.says.get(&(o, *k)).copied() {
                            self.hears(i, doc, Some(word));
                        }
                    }
                    let m = &mut self.m[i];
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
            let there: BTreeSet<NodeId> = me.listed.iter().copied().chain([i]).map(node).collect();
            let c = Arc::clone(me.c.as_ref().unwrap());
            let level = self.m[i].level;
            let (held, wall_ms) = (self.vv(&level), self.wall_ms());
            c.pull_begins_holding(now, node(p), Some(&held), &there, wall_ms).unwrap();
            let me = &mut self.m[i];
            let left = 1 + me.r.pick(self.cfg.pages);
            me.pulls.insert(p, Pull { grant: None, left, moved: now });
            me.whole_pulls += 1;
            self.say(|_| format!("{i} begins a whole pull from {p}"));
        }
        self.m[i].doing = Doing::AskedPage(said);
    }

    /// `i` hears a word of `doc`.
    fn hears(&mut self, i: usize, doc: usize, word: Option<Word>) {
        let mine = &mut self.m[i].words[doc];
        let was = std::mem::replace(mine, merged(*mine, word));
        if matches!((was, *mine), (Some(Word::Expired { .. }), Some(Word::Version(_)))) {
            self.came_back.insert(doc);
        }
    }

    /// What `i` could know of those that hold more than it does. The first of these is a wrong clear.
    fn ahead_of(&self, i: usize, known: &BTreeSet<usize>) -> &'static str {
        const CLASSES: [&str; 4] = [
            "KNOWN, and not reached or ahead",
            "wrote since it was reached",
            "not seen for longer than the retention",
            "never heard of",
        ];
        let mine = &self.m[i];
        let cap = wait().saturating_mul(10);
        let seen_within = |p: usize| {
            LEVEL_SEEN.with_borrow(|seen| match seen {
                Some(seen) => seen.reached.get(&node(p)).is_some_and(|(at, covered)| {
                    self.now.saturating_duration_since(*at) <= seen.within.min(cap) && *covered
                }),
                None => {
                    let within = FOR_F.with_borrow(|f| f.within).max(wait());
                    mine.last.get(&p).is_some_and(|(at, said)| {
                        self.now.duration_since(*at) <= within && covers(&mine.level, &said.theirs)
                    })
                }
            })
        };
        let class = |p: usize| match () {
            () if seen_within(p) => 1,
            () if !known.contains(&p) && !mine.there.contains_key(&p) => 3,
            () if self.is_gone_for(i, p) => 2,
            () => 0,
        };
        let ahead = |p: &usize| *p != i && !covers(&mine.level, &self.m[*p].level);
        CLASSES[(0..self.m.len()).filter(ahead).map(class).min().unwrap_or(0)]
    }

    /// Whom `i` knows of: whom its marker has seen, and the origins of its vector.
    fn knows(&self, i: usize) -> Vec<usize> {
        let m = &self.m[i];
        let marker = m.c.as_ref().and_then(|c| c.marker());
        let seen = |p: usize| marker.as_ref().is_some_and(|m| m.seen.contains(&node(p)));
        (0..M).filter(|p| *p != i && (m.level[*p] + m.level[M + p] > 0 || seen(*p))).collect()
    }

    /// Whether `i` has reached, within the wait, every member it knows of but those that are absent.
    fn has_asked_all(&self, i: usize) -> bool {
        let m = &self.m[i];
        let within = |at: Instant, wait| self.now.duration_since(at) <= wait;
        self.knows(i).iter().all(|p| {
            m.last.get(p).is_some_and(|(at, _)| within(*at, wait()))
                || !within(m.there.get(p).map_or(m.started, |at| *at), absent())
        })
    }

    /// What `i` knows beside its tick, for (f).
    fn for_f(&self, i: usize) -> ForF {
        let m = &self.m[i];
        let turn = m.listed.len().div_ceil(fanout()) as u32 + 1;
        let tick = m.ticks.iter().max().copied().unwrap_or(SYNC).max(SYNC);
        let gone = (0..M).filter(|p| *p != i && self.is_gone_for(i, *p)).map(node).collect();
        ForF { within: wait().max(turn * tick), gone }
    }

    /// Whether `p` counts no more for `i`: `i` has neither seen nor reached it for the retention, and knows of no write of it
    /// that is not older.
    fn is_gone_for(&self, i: usize, p: usize) -> bool {
        // With DAY=1 the retention is a day, as it is by default: only the one that was replaced long ago is gone.
        let was_replaced = self.cfg.replaced && p == M - 1;
        if self.cfg.ret_ms == 0 || knob("DAY", 0) == 1 && !was_replaced {
            return false;
        }
        let (m, since) = (&self.m[i], self.ms() - self.cfg.ret_ms);
        let vectors = m.last.values().map(|(_, said)| &said.theirs).chain([&m.level]);
        let newest = vectors
            .flat_map(|v| [p, M + p].map(|o| (v[o] > 0).then(|| self.at(o, v[o]))))
            .flatten()
            .max();
        let is_old =
            |at: Instant| (at.saturating_duration_since(self.t0).as_millis() as i64) < since;
        newest.is_none_or(|at| at < since)
            && m.there.get(&p).is_none_or(|at| is_old(*at))
            && (newest.is_some() || m.marked_at.is_none_or(is_old))
    }

    fn judge(&mut self, i: usize, since: MarksSeen) {
        let now = self.now;
        ASKED_ALL.set(LEVEL.get() == Level::ButTheAbsent && self.has_asked_all(i));
        let is_set = self.m[i].is_set();
        self.m[i].marked_at = is_set.then(|| self.m[i].marked_at.unwrap_or(now));
        if LEVEL.get() == Level::Known {
            FOR_F.set(self.for_f(i));
        }
        let known: BTreeSet<usize> =
            self.knows(i)
                .into_iter()
                .chain(self.m[i].last.values().flat_map(|(_, said)| {
                    (0..M).filter(|p| said.theirs[*p] + said.theirs[M + p] > 0)
                }))
                .collect();
        let me = &self.m[i];
        let c = Arc::clone(me.c.as_ref().unwrap());
        let live: BTreeSet<NodeId> = me.members.node_ids();
        let mine = self.vv(&me.level);
        let unfinished: BTreeSet<NodeId> = me.pulls.keys().map(|p| node(*p)).collect();
        let held: Vec<(&usize, &Pull)> =
            me.pulls.iter().filter(|(p, _)| me.listed.contains(p)).collect();
        let is_moving = |pull: &Pull| now.duration_since(pull.moved) <= wait();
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
        LEVEL_SEEN.set(None);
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
            // The product's rule (f). With SHUT=1 the gate of the version is shut.
            level: (LEVEL.get() == Level::Known && !trial()).then(|| crate::level_clear::Level {
                in_force: knob("SHUT", 0) == 0,
                unfinished: &unfinished,
                wall_ms: self.wall_ms(),
            }),
        });
        let Decision::Cleared(rule) = decided else { return };
        // Whom it cleared against: the peers reached within the wait that said that they are not catching up.
        let judges: Vec<&Said> = me
            .last
            .values()
            .filter(|(at, said)| now.duration_since(*at) <= wait() && !said.facts.catching_up)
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
        if why == "level" && self.now.duration_since(self.m[i].started) < wait() {
            self.out.level_early += 1;
            self.out.level_early_behind += usize::from(behind);
        }
        if why == "level" && behind {
            let class = self.ahead_of(i, &known);
            *self.out.ahead.entry(class).or_default() += 1;
            self.say(|_| format!("{i} clears by {rule} behind one: {class}"));
        }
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
            let travels = EXPIRY.get() != Expiry::AtOnce;
            let mine = match me.words[doc] {
                _ if !travels => self.held(doc, &me.level),
                Some(Word::Version(v)) => Some(v),
                _ => None,
            };
            let Some(mine) = mine.filter(|v| v.expires <= at) else {
                continue;
            };
            let newest = *self.docs[doc].iter().max_by_key(|v| (v.at, v.o)).unwrap();
            if travels {
                let word = Word::Expired { at: (at, M + i), saw: mine.stamp() };
                self.wrote[M + i].push(at);
                let k = self.wrote[M + i].len() as u64;
                self.says.insert((M + i, k), (doc, word));
                self.out.expiries += 1;
                let me = &mut self.m[i];
                me.level[M + i] = k;
                me.log[M + i].insert(k);
                me.words[doc] = merged(me.words[doc], Some(word));
                assert_eq!(me.words[doc], Some(word), "an expiry ends what it saw");
            } else {
                self.deleted[doc] = true;
            }
            let me = &self.m[i];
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
            if travels {
                self.over.insert(doc, (newest.stamp(), why));
            }
            let out = match (only_gone, travels) {
                (true, false) => &mut self.out.gone,
                (false, false) => &mut self.out.lost,
                (true, true) => &mut self.out.decided_gone,
                (false, true) => &mut self.out.decided,
            };
            *out.entry(why).or_default() += 1;
            self.say(|_| {
                format!("LOST ({why}, only one that is gone has it: {only_gone}): {i} expires {doc} from {mine:?}, newest {newest:?}")
            });
        }
    }

    /// What the end shows, where an expiry travels: the newest version of each document must be what the members that are
    /// there say of it between them, unless its time was up, or only one that never comes back had it.
    fn judge_the_end(&mut self) {
        let at = self.ms();
        let present: Vec<usize> = (0..self.m.len()).filter(|i| !self.m[*i].gone).collect();
        let level = present.iter().all(|i| self.m[*i].level == self.m[present[0]].level);
        for doc in 0..self.docs.len() {
            let Some(newest) = self.docs[doc].iter().max_by_key(|v| v.stamp()).copied() else {
                continue;
            };
            let word = |i: usize| self.m[i].words[doc];
            let shows = |i: usize| match word(i) {
                Some(Word::Version(v)) => Some(v.stamp()),
                _ => None,
            };
            let is_apart = present.iter().any(|i| shows(*i) != shows(present[0]));
            let there = present.iter().fold(None, |all, i| merged(all, word(*i)));
            let given = |v: &&Version| present.iter().any(|i| self.m[*i].level[v.o] >= v.k);
            let last = self.docs[doc].iter().filter(given).max_by_key(|v| v.stamp()).copied();
            let stands = self.docs[doc]
                .iter()
                .filter(given)
                .max_by_key(|v| v.stamp())
                .is_some_and(|v| v.expires > at && there == Some(Word::Version(*v)));
            if level && is_apart {
                let out = if stands { &mut self.out.apart } else { &mut self.out.apart_old };
                *out += 1;
                self.say(|w| {
                    let words: Vec<_> = w.m.iter().map(|m| m.words[doc]).collect();
                    format!("APART (stands: {stands}): {doc}, newest {newest:?}: {words:?}")
                });
            }
            if last.is_some_and(|v| v.expires > at && there != Some(Word::Version(v))) {
                self.out.lost_given += 1;
            }
            let word = |i: usize| self.m[i].words[doc];
            if newest.expires <= at {
                continue;
            }
            let says = |i: usize| self.m[i].level[newest.o] >= newest.k;
            let gone: Vec<usize> = (0..self.m.len()).filter(|i| self.m[*i].gone).collect();
            let with_gone = gone.iter().fold(there, |all, i| merged(all, word(*i)));
            let (had, gone_had) = (present.iter().any(|i| says(*i)), gone.iter().any(|i| says(*i)));
            let holds = |word: Option<Word>| word == Some(Word::Version(newest));
            if holds(there) || !had && (holds(with_gone) || !gone_had) {
                continue;
            }
            let why = match self.over.get(&doc) {
                Some((over, why)) if *over == newest.stamp() => why,
                _ => "by no expiry",
            };
            let out = if had { &mut self.out.lost } else { &mut self.out.gone };
            *out.entry(why).or_default() += 1;
            self.say(|_| format!("LOST IN THE END ({why}): {doc} is {there:?}, newest {newest:?}"));
        }
        self.out.back = self.came_back.len();
    }

    // -- starts and stops ------------------------------------------------------------------------------------------------

    fn start(&mut self, i: usize) {
        let now = self.now;
        let (level, expiry) = (self.hlc(i, self.m[i].level[i]), self.expiry);
        let retention = match knob("DAY", 0) {
            1 => 86_400_000,
            _ => u64::try_from(self.cfg.ret_ms).unwrap(),
        };
        let m = &mut self.m[i];
        let c = CatchUp::open(m.dir.path(), wait());
        c.configure(fanout(), ms(retention));
        if std::mem::take(&mut m.fresh) {
            c.note_store_created_this_run();
            c.arm_replay_at(Hlc::ZERO, None, now).unwrap();
            c.mark_at(CatchUpReason::SeededEmpty, now).unwrap();
        } else {
            c.arm_replay_at(level, None, now).unwrap();
        }
        m.c = Some(c);
        m.started = now;
        m.tick_started = now;
        m.ticks.clear();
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
        m.there.clear();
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
            level: [0; O],
            log: Default::default(),
            words: [None; DOCS],
            collected: [0; O],
            state: [0; O],
            unsend: Vec::new(),
            pulls: BTreeMap::new(),
            deferred: BTreeMap::new(),
            told: BTreeMap::new(),
            tick: 0,
            tick_started: self.now,
            ticks: VecDeque::new(),
            marked_at: None,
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
            there: BTreeMap::new(),
            started: self.now,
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
        let level = self.m[i].level;
        self.m[i].words = std::array::from_fn(|doc| self.held(doc, &level).map(Word::Version));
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
        let mine = match self.m[i].words[doc] {
            _ if EXPIRY.get() == Expiry::AtOnce => self.held(doc, &level),
            Some(Word::Version(v)) => Some(v),
            _ => None,
        };
        if !self.deleted[doc] && mine.is_some_and(|v| v.expires > at) {
            let v = Version { o: i, k, at, expires: FOR_EVER };
            self.docs[doc].push(v);
            self.says.insert((i, k), (doc, Word::Version(v)));
            self.hears(i, doc, Some(Word::Version(v)));
        }
    }

    fn there(&self) -> impl Iterator<Item = &Member> {
        self.m.iter().filter(|m| !m.gone)
    }

    /// Whether `i` has reached every member that it knows of within the wait: by its marker and its own vector.
    fn has_reached_all(&self, i: usize) -> bool {
        let m = &self.m[i];
        m.c.as_ref().is_some_and(|c| c.marker().is_some())
            && self.knows(i).iter().all(|p| {
                m.last.get(p).is_some_and(|(at, _)| self.now.duration_since(*at) <= wait())
            })
    }

    fn done(&self) -> bool {
        let top = self.there().fold([0; O], |mut top: V, m| {
            (0..O).for_each(|o| top[o] = top[o].max(m.level[o]));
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
        says: BTreeMap::new(),
        over: BTreeMap::new(),
        came_back: BTreeSet::new(),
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
            let v = w.docs[doc][v];
            w.says.insert((v.o, v.k), (doc, Word::Version(v)));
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
    // With BUSY_S the clients go on writing for so long after all else is over.
    let busy_from = last_event;
    let last_event = last_event + 1_000 * knob("BUSY_S", 0);
    let limit = t0 + ms(last_event) + Duration::from_secs(4_000);
    let (mut halved, mut quiet) = (false, false);
    let mut bounced = [0i64; M];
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
        let busy = w.ms() >= busy_from as i64 && w.ms() < last_event as i64;
        if faults || w.ms() < cfg.halves_ms as i64 || busy {
            let often = if busy { 50 } else { cfg.writes };
            let (writes, i, doc) = (w.r.chance(often), w.r.pick(w.m.len()), w.r.pick(DOCS));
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
        let bounce = knob("BOUNCE_S", 0) as i64 * 1000;
        if bounce > 0 {
            for i in 0..w.m.len() {
                let turn = (w.ms() - 20_000 * i as i64) / bounce;
                if w.m[i].up() && turn > bounced[i] {
                    bounced[i] = turn;
                    w.stop(i);
                    w.m[i].starts_at = Some(now + Duration::from_secs(2));
                }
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
        if is_all {
            w.out.all_marked_ms += now.duration_since(was).as_millis();
        }
        if is_all && !w.out.all_marked {
            w.out.all_marked = true;
            w.say(|_| "EVERY MEMBER IS MARKED".into());
        }
        if w.m.iter().all(|m| m.c.as_ref().is_none_or(|c| c.gated(now))) {
            w.out.silent_ms += now.duration_since(was).as_millis();
        }
        for i in 0..w.m.len() {
            let m = &w.m[i];
            if m.up() && !m.is_set() && w.is_behind(&m.level) {
                w.out.unmarked_behind_ms += now.duration_since(was).as_millis();
                if m.cleared.is_some_and(|c| c.why == "level") {
                    w.out.served_behind_unsaid_ms += now.duration_since(was).as_millis();
                }
            }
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
    if EXPIRY.get() != Expiry::AtOnce {
        w.judge_the_end();
    }
    if !w.out.settled {
        let levels: Vec<V> = w.there().map(|m| m.level).collect();
        if w.there().all(Member::is_set) {
            w.out.stuck = true;
            w.out.stuck_all_back = !cfg.replaced && w.m.iter().all(|m| !m.gone);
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
    let (rule, expiry) = match &*which {
        "a" => (Rule::Now, Expiry::AtOnce),
        "b" => (Rule::Strict, Expiry::AtOnce),
        "c" => (Rule::WhileAway, Expiry::AtOnce),
        "o" => (Rule::Now, Expiry::BeatsOlder),
        "s" | "fs" => (Rule::Now, Expiry::BeatsOlder),
        "d" | "e" | "f" => (Rule::Now, Expiry::BeatsSeen),
        other => panic!("no rule {other}"),
    };
    RULE.set(rule);
    EXPIRY.set(expiry);
    LEVEL.set(match &*which {
        "e" | "s" => Level::ButTheAbsent,
        "f" | "fs" => Level::Known,
        _ => Level::No,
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
        println!("decided {:?} {:?} back {}", out.decided, out.decided_gone, out.back);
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
    if EXPIRY.get() != Expiry::AtOnce {
        let mut by: [BTreeMap<&str, usize>; 2] = Default::default();
        for (_, out) in &outs {
            for (sum, of) in by.iter_mut().zip([&out.decided, &out.decided_gone]) {
                of.keys().for_each(|why| *sum.entry(why).or_default() += 1);
            }
        }
        println!(
            "   expired over a newer version: schedules {}, by cause {:?}, documents {}; the newer one gone for good: schedules {}, \
             by cause {:?}",
            count_seeds(&outs, |out| !out.decided.is_empty()).len(),
            by[0],
            outs.iter().map(|(_, out)| out.decided.values().sum::<usize>()).sum::<usize>(),
            count_seeds(&outs, |out| !out.decided_gone.is_empty()).len(),
            by[1],
        );
        println!(
            "   expiries {}, came back: schedules {}, documents {}; level and show it differently: schedules {}, documents {}; \
             an old version still shows: schedules {}, documents {}",
            outs.iter().map(|(_, out)| out.expiries).sum::<usize>(),
            count_seeds(&outs, |out| out.back > 0).len(),
            outs.iter().map(|(_, out)| out.back).sum::<usize>(),
            count_seeds(&outs, |out| out.apart > 0).len(),
            outs.iter().map(|(_, out)| out.apart).sum::<usize>(),
            count_seeds(&outs, |out| out.apart_old > 0).len(),
            outs.iter().map(|(_, out)| out.apart_old).sum::<usize>(),
        );
    }
    let sum = |of: &dyn Fn(&Out) -> u128| outs.iter().map(|(_, out)| of(out)).sum::<u128>();
    let mut ahead = BTreeMap::<&str, usize>::new();
    for (_, out) in &outs {
        out.ahead.iter().for_each(|(class, n)| *ahead.entry(class).or_default() += n);
    }
    println!(
        "   for good, all are back {}, one is away or gone {}",
        count_seeds(&outs, |out| out.stuck && out.stuck_all_back).len(),
        count_seeds(&outs, |out| out.stuck && !out.stuck_all_back).len(),
    );
    println!("   level clears of a member behind one that it {ahead:?}");
    println!(
        "   newest that a member there was given, lost: schedules {}, documents {}; unmarked and behind: member seconds {}, \
         after a level clear {}, schedules {}",
        count_seeds(&outs, |out| out.lost_given > 0).len(),
        sum(&|out| out.lost_given as u128),
        sum(&|out| out.unmarked_behind_ms) / 1000,
        sum(&|out| out.served_behind_unsaid_ms) / 1000,
        count_seeds(&outs, |out| out.served_behind_unsaid_ms > 0).len(),
    );
    let mut marked: Vec<u128> = outs.iter().map(|(_, out)| out.all_marked_ms / 1000).collect();
    marked.sort_unstable();
    println!(
        "   every member marked at once, seconds: p50 {} p90 {} p99 {} max {}; level clears within the wait of a start {}, of \
         them behind {}",
        marked[marked.len() / 2],
        marked[(marked.len() - 1) * 9 / 10],
        marked[(marked.len() - 1) * 99 / 100],
        marked[marked.len() - 1],
        sum(&|out| out.level_early as u128),
        sum(&|out| out.level_early_behind as u128),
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

// -- the merge alone ------------------------------------------------------------------------------------------------------

/// Every order of `0..n`.
fn orders(n: usize) -> Vec<Vec<usize>> {
    (0..n).fold(vec![Vec::new()], |all, i| {
        let with = |order: Vec<usize>| {
            (0..=order.len()).map(move |at| {
                let mut order = order.clone();
                order.insert(at, i);
                order
            })
        };
        all.into_iter().flat_map(with).collect()
    })
}

/// Up to five writes, client's deletes and expiries of one document on three origins, each of which has heard what chance
/// gave it and stamps above that.
fn words_of_a_document(seed: u64) -> Vec<Word> {
    let mut r = Rng::new(seed, 7);
    let mut words: Vec<Word> = Vec::new();
    let mut members = [(None, 0_i64); 3];
    for _ in 0..2 + r.pick(4) {
        let o = r.pick(3);
        for word in &words {
            if r.chance(500) {
                members[o] = (merged(members[o].0, Some(*word)), members[o].1.max(word.at().0));
            }
        }
        let (mine, clock) = members[o];
        let at = (clock + 1 + r.pick(4) as i64, o);
        let word = match mine {
            Some(Word::Version(_)) if r.chance(150) => Word::Deleted(at),
            Some(Word::Version(saw)) if r.chance(500) => Word::Expired { at, saw: saw.stamp() },
            _ => Word::Version(Version { o, k: 0, at: at.0, expires: 0 }),
        };
        members[o] = (merged(mine, Some(word)), at.0);
        words.push(word);
    }
    words
}

/// Every order, and any grouping with some of them twice, ends in the highest place; and a write or a client's delete
/// that is the newest of them stands unless an expiry saw it.
#[test]
fn every_order_of_the_words_of_a_document_ends_the_same() {
    EXPIRY.set(Expiry::BeatsSeen);
    let (mut joined, mut stands, mut by_stamp_loses, mut pairwise_differs) = (0, 0, 0, 0);
    for seed in 1..=20_000 {
        let words = words_of_a_document(seed);
        let end = words.iter().fold(None, |all, word| merged(all, Some(*word)));
        let orders = orders(words.len());
        for order in &orders {
            joined += 1;
            assert_eq!(
                order.iter().fold(None, |all, i| merged(all, Some(words[*i]))),
                end,
                "{words:?}"
            );
        }
        let mut r = Rng::new(seed, 8);
        for _ in 0..8 {
            let mut left: Vec<Option<Word>> = words.iter().copied().map(Some).collect();
            left.push(left[r.pick(left.len())]);
            while left.len() > 1 {
                let (a, b) = (left.swap_remove(r.pick(left.len())), left.pop());
                left.insert(0, merged(a, b.unwrap()));
            }
            assert_eq!(left[0], end, "{words:?}");
        }
        let said = |word: &&Word| !matches!(word, Word::Expired { .. });
        let newest = *words.iter().filter(said).max_by_key(|word| word.at()).unwrap();
        let expired =
            words.iter().any(|w| matches!(w, Word::Expired { saw, .. } if *saw == newest.at()));
        assert_eq!(end == Some(newest), !expired, "{words:?}");
        if !expired && matches!(newest, Word::Version(_)) {
            stands += 1;
            // As it is in 0.76.0, by the stamp of the expiry.
            let last = words.iter().max_by_key(|word| word.at()).unwrap();
            by_stamp_loses += usize::from(matches!(last, Word::Expired { .. }));
        }
        // What looks the same and is no order: two expiries by their own stamps, and an expiry against anything else by what
        // it saw.
        let pairwise = |a: Word, b: Word| {
            let b_wins = match (a, b) {
                (Word::Expired { saw, .. }, b) if !matches!(b, Word::Expired { .. }) => {
                    b.at() > saw
                }
                (a, Word::Expired { saw, .. }) if !matches!(a, Word::Expired { .. }) => {
                    a.at() <= saw
                }
                (a, b) => b.at() > a.at(),
            };
            if b_wins { b } else { a }
        };
        let ends: Vec<Word> = orders
            .iter()
            .map(|order| order.iter().map(|i| words[*i]).reduce(pairwise).unwrap())
            .collect();
        pairwise_differs += usize::from(ends.iter().any(|end| *end != ends[0]));
    }
    println!(
        "{joined} orders; the newest write stands in {stands}, by the stamp of the expiry it is lost in {by_stamp_loses}; \
         by pairs {pairwise_differs} histories depend on the order"
    );
    assert!(stands > 1_000 && by_stamp_loses > 100 && pairwise_differs > 10);
}
