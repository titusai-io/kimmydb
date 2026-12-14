//! A convergence model test: concurrent creates of one collection name are not
//! settled (each member keeps its own `created`, ADR-235 "Left open"), and every
//! member must still end with the same **observable state**, whatever the delivery
//! order and route.
//!
//! **Members.** Three engines in one process, opened from template stores whose node
//! identities are fixed (`0x11..`, `0x22..`, `0x33..`), so A sorts below B below C and a
//! stamp tie breaks the same way on every run.
//!
//! **Clocks.** Every local step carries a time `t` (milliseconds past a base an hour
//! ahead of the wall clock), and the member's clock is moved to it before the step
//! (`advance_clock_past`). The wall clock never overtakes the base during a run, so
//! the stamps a schedule mints are a function of the schedule alone: skew between
//! members is a choice of `t`, and two members minting the same `t` without having
//! seen each other tie on the `Hlc` and are ordered by node.
//!
//! **Steps.** Create a collection; write (an upsert) or delete a document; create or
//! drop a plain index (two definitions share the name `k_1`, so a rival is possible);
//! drop the collection; drop the database; pull entries from a peer (the transport's
//! request: the witnessed vector as `held`, the marked spans, the sender's verdict,
//! with the protocol's own fallbacks, a whole-database page beyond the horizon and a
//! scoped page for an unknown collection); pull a short window (a batch cut after two
//! entries); take a scoped snapshot; take a whole-database snapshot (coverage granted
//! on completion); restart (close, open, the two start reconciles `node::run` makes);
//! collect garbage honouring the operator rule (only what every member has witnessed);
//! age out everything a member holds (the rule broken: ADR-235's premise); a retention
//! pass past the oplog window and within the tombstone window; and a point-in-time
//! rewind (`kimmyd restore --until`) followed by a start. The last two are taken by named
//! rows only; the generator does not draw them.
//!
//! **Quiescence.** After a schedule, every ordered pair syncs until nothing moves (the
//! observable state, `created` and the vectors all stand still for a whole round),
//! **once by entries and once by whole-database pages**, each from the same pre-state:
//! the schedule is run twice from the templates and the two pre-states are compared
//! first (a difference is reported as nondeterminism, not hidden).
//!
//! **The assertion.** Equal on all three members: the databases, the collections, each
//! collection's documents (`_id`, stamp, body), its indexes (name and the definition
//! `IndexMeta::differences` compares), its incarnation floor, and the collection and
//! database tombstones (full stamps; below the highest cutoff garbage collection used
//! anywhere they are not compared, since each member collects on its own). `created`
//! (and the re-dating marker, and an index's creation stamp) is **recorded and not
//! asserted**: that is the decision under test. And **no lost write**: computed from a
//! ghost history the test keeps (the stamps minted, the collection and database
//! drops), not from the engine, a document whose latest event is a write stamped
//! after every drop that applies to it (its collection's, and every database drop,
//! whether or not the writer had heard of it: ADR-236) must be on every member with
//! that stamp.
//!
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::OnceLock;

use bson::doc;
use kimmy_core::{CollectionId, DocId, Hlc, IndexField, Stamp};

use crate::{
    Engine, MarkedRange, PeerWindow, RetentionPolicy, ServeVerdict, SnapshotProgress, StorageError,
    SyncOutcome, WalkScope, tables,
};

/// Every member against the register function, on these engines.
#[path = "eq_tests.rs"]
mod eq_tests;

/// A creation is served onward whatever becomes of it: its rows, the schedules this model's cluster runs among them.
#[path = "creation_relay_tests.rs"]
mod creation_relay_tests;

const DB: &str = "shop";
const NAMES: [&str; 2] = ["orders", "items"];
const LETTERS: [char; 3] = ['A', 'B', 'C'];
const BATCH: usize = 1024;
/// A batch cut: the window a short pull takes.
const SHORT: usize = 2;
/// Rounds of quiescence before a cluster that still moves is reported.
const QUIESCE_ROUNDS: usize = 8;

pub(crate) const A: u8 = 0;
pub(crate) const B: u8 = 1;
pub(crate) const C: u8 = 2;
pub(crate) const ORDERS: u8 = 0;
pub(crate) const ITEMS: u8 = 1;

// -- Schedules ----------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Step {
    Create {
        m: u8,
        c: u8,
    },
    Write {
        m: u8,
        c: u8,
        d: u8,
    },
    Delete {
        m: u8,
        c: u8,
        d: u8,
    },
    Index {
        m: u8,
        c: u8,
        ix: u8,
    },
    DropIndex {
        m: u8,
        c: u8,
        ix: u8,
    },
    Drop {
        m: u8,
        c: u8,
    },
    DropDb {
        m: u8,
    },
    Pull {
        to: u8,
        from: u8,
    },
    PullShort {
        to: u8,
        from: u8,
    },
    Scoped {
        to: u8,
        from: u8,
        c: u8,
    },
    Whole {
        to: u8,
        from: u8,
    },
    Restart {
        m: u8,
    },
    Gc {
        m: u8,
    },
    AgeOut {
        m: u8,
    },
    /// From here until quiescence the drop purger runs only where a `Purge` step
    /// says: a creation over a dropped life's rows waits (ADR-189), as it does while a
    /// live purger has not yet reached it.
    PurgerOff,
    Purge {
        m: u8,
    },
    /// A retention pass at `t` with the oplog window passed and the tombstone window
    /// not: the oplog below `t` less [`RETENTION_OPLOG_SECS`] is collected, the
    /// tombstones are kept (`tombstone_retention_secs >= oplog_retention_secs`).
    Retention {
        m: u8,
    },
    /// A point-in-time rewind to `t` (`kimmyd restore --until`, offline), then a start.
    Rewind {
        m: u8,
    },
    /// Member `m` creates stage slot `s` of collection `c` (`{name}.__stg.g{s}`).
    Stage {
        m: u8,
        c: u8,
        s: u8,
    },
    /// Member `m` (the stage's creator) binds stage slot `s` of collection `c` below its deadline
    /// (at most once per stage).
    Bind {
        m: u8,
        c: u8,
        s: u8,
    },
}

fn stage_name(c: u8, s: u8) -> String {
    format!("{}.__stg.g{s}", NAMES[c as usize])
}

/// The oplog window of a [`Step::Retention`] pass.
const RETENTION_OPLOG_SECS: u64 = 1;
/// Its tombstone window: longer than any schedule, so the pass keeps every tombstone.
const RETENTION_TOMBSTONE_SECS: u64 = 24 * 60 * 60;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Op {
    pub step: Step,
    /// The member's wall clock for a local step, ms past the base. Ignored by a
    /// delivery.
    pub t: u32,
}

/// The index slots: `k_1` has two definitions, so two members can create rivals.
fn index_slot(ix: u8) -> (&'static str, Vec<IndexField>) {
    match ix {
        0 => ("k_1", vec![IndexField::ascending("k")]),
        1 => ("k_1", vec![IndexField::descending("k")]),
        _ => ("j_1", vec![IndexField::ascending("j")]),
    }
}

impl Step {
    fn is_local(&self) -> bool {
        matches!(
            self,
            Step::Create { .. }
                | Step::Write { .. }
                | Step::Delete { .. }
                | Step::Index { .. }
                | Step::DropIndex { .. }
                | Step::Drop { .. }
                | Step::DropDb { .. }
                | Step::Stage { .. }
                | Step::Bind { .. }
        )
    }
}

impl std::fmt::Display for Op {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let l = |m: u8| LETTERS[m as usize];
        let n = |c: u8| NAMES[c as usize];
        let t = self.t;
        match self.step {
            Step::Create { m, c } => write!(f, "{}.create({})@{t}", l(m), n(c)),
            Step::Write { m, c, d } => write!(f, "{}.write({}/{d})@{t}", l(m), n(c)),
            Step::Delete { m, c, d } => write!(f, "{}.delete({}/{d})@{t}", l(m), n(c)),
            Step::Index { m, c, ix } => {
                let (name, fields) = index_slot(ix);
                let dir = if fields[0].descending { "desc" } else { "asc" };
                write!(f, "{}.index({},{name}:{dir})@{t}", l(m), n(c))
            }
            Step::DropIndex { m, c, ix } => {
                write!(f, "{}.dropindex({},{})@{t}", l(m), n(c), index_slot(ix).0)
            }
            Step::Drop { m, c } => write!(f, "{}.drop({})@{t}", l(m), n(c)),
            Step::DropDb { m } => write!(f, "{}.dropdb@{t}", l(m)),
            Step::Pull { to, from } => write!(f, "{}<-{} entries", l(to), l(from)),
            Step::PullShort { to, from } => {
                write!(f, "{}<-{} entries(cut at {SHORT})", l(to), l(from))
            }
            Step::Scoped { to, from, c } => write!(f, "{}<-{} scoped({})", l(to), l(from), n(c)),
            Step::Whole { to, from } => write!(f, "{}<-{} whole", l(to), l(from)),
            Step::Restart { m } => write!(f, "{}.restart", l(m)),
            Step::Gc { m } => write!(f, "{}.gc", l(m)),
            Step::AgeOut { m } => write!(f, "{}.ageout", l(m)),
            Step::PurgerOff => write!(f, "purger off"),
            Step::Purge { m } => write!(f, "{}.purge", l(m)),
            Step::Retention { m } => write!(f, "{}.retention@{t}", l(m)),
            Step::Rewind { m } => write!(f, "{}.rewind@{t}", l(m)),
            Step::Stage { m, c, s } => write!(f, "{}.stage({},{s})@{t}", l(m), n(c)),
            Step::Bind { m, c, s } => write!(f, "{}.bind({},{s})@{t}", l(m), n(c)),
        }
    }
}

pub(crate) fn show(ops: &[Op]) -> String {
    ops.iter().map(|op| op.to_string()).collect::<Vec<_>>().join("; ")
}

/// The schedule as Rust, to paste into a named row.
pub(crate) fn as_rust(ops: &[Op]) -> String {
    let mut out = String::from("vec![");
    for op in ops {
        let _ = write!(out, "op(Step::{:?}, {}), ", op.step, op.t);
    }
    out.push(']');
    out
}

/// Read back what [`show`] prints.
pub(crate) fn parse(text: &str) -> Vec<Op> {
    let member = |c: char| LETTERS.iter().position(|l| *l == c).expect("a member") as u8;
    let coll = |n: &str| NAMES.iter().position(|x| *x == n).expect("a collection") as u8;
    text.split(';')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| {
            if s == "purger off" {
                return Op { step: Step::PurgerOff, t: 0 };
            }
            let (body, t) = match s.rsplit_once('@') {
                Some((body, t)) => (body, t.parse::<u32>().expect("a time")),
                None => (s, 0),
            };
            let first = body.chars().next().expect("a step");
            if let Some(rest) = body.strip_prefix(&format!("{first}<-")) {
                let from = member(rest.chars().next().expect("a peer"));
                let to = member(first);
                let how = rest[1..].trim();
                let step = if how == "entries" {
                    Step::Pull { to, from }
                } else if how.starts_with("entries(") {
                    Step::PullShort { to, from }
                } else if how == "whole" {
                    Step::Whole { to, from }
                } else if let Some(c) =
                    how.strip_prefix("scoped(").and_then(|r| r.strip_suffix(')'))
                {
                    Step::Scoped { to, from, c: coll(c) }
                } else {
                    panic!("a delivery: {s}")
                };
                return Op { step, t };
            }
            let m = member(first);
            let verb = &body[2..];
            let (name, arg) = match verb.split_once('(') {
                Some((name, arg)) => (name, arg.strip_suffix(')').expect("a closing paren")),
                None => (verb, ""),
            };
            let step = match name {
                "create" => Step::Create { m, c: coll(arg) },
                "drop" => Step::Drop { m, c: coll(arg) },
                "dropdb" => Step::DropDb { m },
                "restart" => Step::Restart { m },
                "gc" => Step::Gc { m },
                "ageout" => Step::AgeOut { m },
                "purge" => Step::Purge { m },
                "retention" => Step::Retention { m },
                "rewind" => Step::Rewind { m },
                "write" | "delete" => {
                    let (c, d) = arg.split_once('/').expect("collection/doc");
                    let (c, d) = (coll(c), d.parse().expect("a doc"));
                    if name == "write" { Step::Write { m, c, d } } else { Step::Delete { m, c, d } }
                }
                "index" => {
                    let (c, ix) = arg.split_once(',').expect("collection,index");
                    let ix = match ix {
                        "k_1:asc" => 0,
                        "k_1:desc" => 1,
                        _ => 2,
                    };
                    Step::Index { m, c: coll(c), ix }
                }
                "dropindex" => {
                    let (c, ix) = arg.split_once(',').expect("collection,index");
                    Step::DropIndex { m, c: coll(c), ix: if ix == "k_1" { 0 } else { 2 } }
                }
                "stage" => {
                    let (c, s) = arg.split_once(',').expect("collection,slot");
                    Step::Stage { m, c: coll(c), s: s.parse().expect("a stage slot") }
                }
                "bind" => {
                    let (c, s) = arg.split_once(',').expect("collection,slot");
                    Step::Bind { m, c: coll(c), s: s.parse().expect("a stage slot") }
                }
                _ => panic!("a step: {s}"),
            };
            Op { step, t }
        })
        .collect()
}

pub(crate) fn op(step: Step, t: u32) -> Op {
    Op { step, t }
}

// -- Templates and members ------------------------------------------------------------------

/// Three empty stores with fixed identities, opened once and copied per run.
fn templates() -> &'static [PathBuf; 3] {
    static TEMPLATES: OnceLock<(tempfile::TempDir, [PathBuf; 3])> = OnceLock::new();
    &TEMPLATES
        .get_or_init(|| {
            let dir = tempfile::tempdir().unwrap();
            let paths = std::array::from_fn(|i| {
                let path = dir.path().join(format!("member{i}.redb"));
                Engine::open(&path).unwrap().close().expect("a fresh store closes cleanly");
                let db = redb::Database::open(&path).unwrap();
                let txn = db.begin_write().unwrap();
                {
                    let mut meta = txn.open_table(tables::META).unwrap();
                    let id = [0x11u8 * (i as u8 + 1); 16];
                    meta.insert(tables::META_NODE_ID, id.as_slice()).unwrap();
                }
                txn.commit().unwrap();
                drop(db);
                path
            });
            (dir, paths)
        })
        .1
}

struct Member {
    _dir: tempfile::TempDir,
    path: PathBuf,
    engine: Option<Engine>,
}

// -- The ghost -----------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct GhostWrite {
    c: usize,
    d: i64,
    stamp: Stamp,
    by: usize,
    step: usize,
}

/// What happened, as the test saw it: the stamps the members minted for what they
/// were asked to do. Nothing here is read back from what a member kept.
#[derive(Clone, Debug, Default)]
struct Ghost {
    writes: Vec<GhostWrite>,
    deletes: Vec<(usize, i64, Stamp)>,
    /// Every collection drop minted, a database drop's own drops of its collections
    /// included.
    drops: Vec<(usize, Stamp)>,
    db_drops: Vec<Stamp>,
}

impl Ghost {
    fn last_event_is_a_delete(&self, c: usize, d: i64) -> bool {
        let write = self.writes.iter().filter(|w| w.c == c && w.d == d).map(|w| w.stamp).max();
        let delete = self.deletes.iter().filter(|x| x.0 == c && x.1 == d).map(|x| x.2).max();
        match (write, delete) {
            (_, None) => false,
            (None, Some(_)) => true,
            (Some(w), Some(x)) => x > w,
        }
    }
}

// -- Observable state --------------------------------------------------------------------

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Coll {
    documents: BTreeMap<i64, (Stamp, String)>,
    indexes: BTreeMap<String, String>,
    floor: Option<Hlc>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Observed {
    databases: BTreeSet<String>,
    collections: BTreeMap<&'static str, Coll>,
    /// Collection tombstones by name, the database's as `#database`.
    tombstones: BTreeMap<String, Stamp>,
}

/// Recorded, not asserted: what concurrent creates are allowed to leave different.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Recorded {
    created: BTreeMap<&'static str, Hlc>,
    index_created: BTreeMap<String, Option<Stamp>>,
}

fn name_of(id: CollectionId) -> Option<String> {
    if id == kimmy_core::database_drop_id(DB) {
        return Some("#database".into());
    }
    NAMES.iter().find(|n| CollectionId::derive(DB, n) == id).map(|n| n.to_string())
}

fn index_definition(meta: &kimmy_core::IndexMeta) -> String {
    format!(
        "{:?} unique={} {:?} ttl={:?} partial={:?}",
        meta.fields, meta.unique, meta.enforcement, meta.expire_after_secs, meta.partial_filter
    )
}

// -- Findings ------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum Category {
    Error,
    Nondeterministic,
    NotQuiescent,
    Databases,
    Collections,
    Docs,
    /// Documents differ after a member aged out what the operator rule says it must
    /// keep (ADR-085's documented resurrection); reported, not a finding by itself.
    DocsAfterAgeOut,
    Indexes,
    Floor,
    CollTombstone,
    DbTombstone,
    /// Two tombstones of one drop at the same `Hlc` and different nodes.
    TombstoneNode,
    /// Each route converged, to different states: the same schedule ends one way by
    /// entries (with the repair loop) and another by pages.
    RouteDependent,
    /// A collection tombstone one member holds and another does not (or holds
    /// older), where both hold the collection live with a floor at or above it: the
    /// floor already refuses everything the tombstone would, so nothing either
    /// member decides differs. Reported (the tombstone table is observable, and it
    /// is what the existence half reads), kept out of the signature a sweep groups
    /// by, so it does not hide the differences that decide something.
    TombstoneSubsumed,
    /// The one subsumed difference ADR-236 accepts as by design (its residual 1): one member
    /// holds a collection's tombstone at a drop of the collection itself (an explicit drop,
    /// or a database drop's own burial of it, an entry of its dropper's stamp, which is not
    /// an expansion of a database's drop, so the raise does not move it) and another at a
    /// later database drop's expansion (it met the collection's creation only under that
    /// drop). Both lack the collection under a database tombstone at or above both, so
    /// nothing either decides differs. Classified by that exact shape from the ghost, pinned
    /// by named tests, and kept out of the signature a sweep groups by; any other subsumed
    /// difference is `TombstoneSubsumed`.
    KnownSubsumed,
    LostWrite,
    /// A member holds a document live that a delete the ghost says must stand removed
    /// (the mirror of `LostWrite`): a delete lost and the document written back.
    LostDelete,
    /// A page left its receiver's clock behind a stamp it restored that the sender's
    /// coverage names (ADR-233 item 1: a collection's `created`, a carried collection or
    /// index drop, a scoped page's `dropped`). The receiver's next local stamp could then
    /// sort below state it holds; the consequences reach other members only through a
    /// later step that mints, so this is checked where it arises.
    ClockBehind,
    /// Once quiet, a member has not taken everything a peer holds: its witnessed vector
    /// does not cover the peer's version vector. Replication from that peer is stuck at
    /// an entry it cannot take, so nothing the peer writes after it arrives by entries,
    /// whether or not the state shows it yet (F7's stop once did this with every
    /// member's state equal).
    Wedged,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum Route {
    /// Pulls only, with the protocol's own fallbacks.
    Entries,
    /// The same cluster after `Entries`, with the divergence check's repairs
    /// added (the existence half's scoped page, the count half's replay from
    /// `min(floor, created, tombstone)`): the entries route as the loop runs it.
    Repaired,
    /// Whole-database pages only.
    Pages,
}

#[derive(Clone, Debug)]
pub(crate) struct Failure {
    pub category: Category,
    pub detail: String,
}

#[derive(Debug)]
pub(crate) struct RouteOutcome {
    pub route: Route,
    pub failures: Vec<Failure>,
    pub report: String,
    /// Pages the entries route needed (the protocol's own fallbacks).
    pub fallbacks: usize,
    /// Whether `created` differs between members at the end (recorded only).
    pub created_differs: bool,
    /// Member A's databases, collections, documents, indexes and floors, when the
    /// route converged: what the routes are compared by.
    pub settled: Option<String>,
}

impl RouteOutcome {
    pub(crate) fn signature(&self) -> BTreeSet<Category> {
        self.failures
            .iter()
            .map(|f| f.category)
            .filter(|c| {
                !matches!(
                    c,
                    Category::DocsAfterAgeOut
                        | Category::TombstoneSubsumed
                        | Category::KnownSubsumed
                )
            })
            .collect()
    }
}

// -- The cluster ---------------------------------------------------------------------------

struct Cluster {
    members: Vec<Member>,
    base: u64,
    ghost: Ghost,
    notes: Vec<String>,
    fallbacks: usize,
    /// The highest cutoff any member collected garbage at.
    gc_cutoff: Option<Hlc>,
    aged_out: bool,
    /// The latest time an age-out collected at: retention has passed for the stamps below
    /// it, and at quiescence every member collects at it, as each one's own retention pass
    /// would once that time is past.
    aged_out_at: Option<u64>,
    step: usize,
    /// Set by `PurgerOff`: purges run only at `Purge` steps until quiescence.
    defer_purges: bool,
    /// Every page that left its receiver's clock behind a stamp it vouched for.
    clock_behind: Vec<String>,
}

type Res<T> = std::result::Result<T, String>;

fn err(what: &str, e: impl std::fmt::Display) -> String {
    format!("{what}: {e}")
}

/// A member's clock, as the clock bound reads it, a thousand seconds past `base`: the schedule's stamps are an hour
/// ahead of the wall clock, and a member that took them from a peer would otherwise refuse them (a schema change
/// past the bound is refused until due) and adopt a collected horizon only up to its own clock. Modelled as the
/// receivers' clocks being where the schedule is, not as a peer being far ahead.
fn model_clock(engine: &Engine, base: u64) {
    engine.set_clock_offset_for_tests((base + 1_000_000) as i64 - crate::physical_now_ms() as i64);
}

impl Cluster {
    fn new(base: u64) -> Self {
        let members = templates()
            .iter()
            .map(|template| {
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("kimmy.redb");
                std::fs::copy(template, &path).unwrap();
                let engine = Engine::open(&path).unwrap();
                model_clock(&engine, base);
                Member { _dir: dir, path, engine: Some(engine) }
            })
            .collect();
        Cluster {
            members,
            base,
            ghost: Ghost::default(),
            notes: Vec::new(),
            fallbacks: 0,
            gc_cutoff: None,
            aged_out: false,
            aged_out_at: None,
            step: 0,
            defer_purges: false,
            clock_behind: Vec::new(),
        }
    }

    fn e(&self, m: usize) -> &Engine {
        self.members[m].engine.as_ref().expect("the member is open")
    }

    fn letter_of(&self, node: kimmy_core::NodeId) -> char {
        (0..3).find(|m| self.e(*m).node_id() == node).map_or('?', |m| LETTERS[m])
    }

    fn hlc(&self, h: Hlc) -> String {
        if h == Hlc::ZERO {
            return "0".into();
        }
        let rel = h.wall_ms as i64 - self.base as i64;
        if h.counter == 0 { format!("t{rel}") } else { format!("t{rel}.{}", h.counter) }
    }

    fn stamp(&self, s: Stamp) -> String {
        format!("{}{}", self.hlc(s.hlc), self.letter_of(s.node))
    }

    fn note(&mut self, s: String) {
        self.notes.push(format!("  [{}] {s}", self.step));
    }

    /// Move member `m`'s clock to `t` before a local step.
    fn clock(&self, m: usize, t: u32) {
        let e = self.e(m);
        e.advance_clock_past(&Stamp::new(
            Hlc::new(self.base + u64::from(t), 0),
            e.node_id(),
            e.epoch(),
        ));
    }

    fn tombstones(&self, m: usize) -> Res<BTreeMap<CollectionId, Stamp>> {
        Ok(self
            .e(m)
            .collections_dropped()
            .map_err(|e| err("collections_dropped", e))?
            .into_iter()
            .collect())
    }

    fn finish_purges(&self) -> Res<()> {
        for m in 0..3 {
            self.e(m).finish_purges_now().map_err(|e| err("finish_purges_now", e))?;
        }
        Ok(())
    }

    fn run(&mut self, ops: &[Op]) -> Res<()> {
        for (i, op) in ops.iter().enumerate() {
            self.step = i;
            self.apply(*op).map_err(|e| format!("step {i} ({op}): {e}"))?;
            if !self.defer_purges {
                self.finish_purges()?;
            }
        }
        Ok(())
    }

    fn apply(&mut self, op: Op) -> Res<()> {
        let before = if op.step.is_local() {
            Some(self.tombstones(Self::member_of(op.step))?)
        } else {
            None
        };
        match op.step {
            Step::Create { m, c } => {
                let m = m as usize;
                self.clock(m, op.t);
                let mut attempt = 0;
                loop {
                    match self.e(m).create_collection(DB, NAMES[c as usize]) {
                        Ok(meta) => {
                            let s = format!("{} created {}", LETTERS[m], self.hlc(meta.created));
                            self.note(s);
                        }
                        Err(StorageError::Core(kimmy_core::Error::CollectionExists { .. })) => {
                            self.note(format!("{} holds it already", LETTERS[m]));
                        }
                        Err(StorageError::CollectionPurging { .. }) if attempt == 0 => {
                            attempt += 1;
                            self.finish_purges()?;
                            continue;
                        }
                        Err(e) => return Err(err("create_collection", e)),
                    }
                    break;
                }
            }
            Step::Write { m, c, d } => {
                let m = m as usize;
                let Ok(coll) = self.e(m).get_collection(DB, NAMES[c as usize]) else {
                    self.note(format!("{} lacks {}: no write", LETTERS[m], NAMES[c as usize]));
                    return Ok(());
                };
                self.clock(m, op.t);
                let body = doc! {
                    "_id": i64::from(d), "k": i64::from(d), "j": i64::from(d),
                    "v": self.step as i64, "by": LETTERS[m].to_string(),
                };
                let out = self
                    .e(m)
                    .replace(&coll, &DocId::Int64(i64::from(d)), body, true)
                    .map_err(|e| err("replace", e))?;
                let stamp = out.stamp.ok_or("a write that wrote nothing")?;
                self.ghost.writes.push(GhostWrite {
                    c: c as usize,
                    d: i64::from(d),
                    stamp,
                    by: m,
                    step: self.step,
                });
                let s = format!("wrote {}/{d} at {}", NAMES[c as usize], self.stamp(stamp));
                self.note(s);
            }
            Step::Delete { m, c, d } => {
                let m = m as usize;
                let Ok(coll) = self.e(m).get_collection(DB, NAMES[c as usize]) else {
                    return Ok(());
                };
                self.clock(m, op.t);
                if let Some(stamp) = self
                    .e(m)
                    .delete_if(&coll, &DocId::Int64(i64::from(d)), None)
                    .map_err(|e| err("delete", e))?
                {
                    self.ghost.deletes.push((c as usize, i64::from(d), stamp));
                    let s = format!("deleted {}/{d} at {}", NAMES[c as usize], self.stamp(stamp));
                    self.note(s);
                }
            }
            Step::Index { m, c, ix } => {
                let m = m as usize;
                if self.e(m).get_collection(DB, NAMES[c as usize]).is_err() {
                    return Ok(());
                }
                self.clock(m, op.t);
                let (name, fields) = index_slot(ix);
                match self.e(m).create_index(
                    DB,
                    NAMES[c as usize],
                    fields,
                    false,
                    Some(name.to_string()),
                ) {
                    Ok(meta) => {
                        let s = format!(
                            "{} index {name} at {:?}",
                            LETTERS[m],
                            meta.created.map(|s| self.stamp(s))
                        );
                        self.note(s);
                    }
                    // A rival definition of a name held here: the client's error.
                    Err(e) => self.note(format!("{} index {name} refused: {e}", LETTERS[m])),
                }
            }
            Step::DropIndex { m, c, ix } => {
                let m = m as usize;
                if self.e(m).get_collection(DB, NAMES[c as usize]).is_err() {
                    return Ok(());
                }
                self.clock(m, op.t);
                let name = index_slot(ix).0;
                match self.e(m).drop_index(DB, NAMES[c as usize], name) {
                    Ok(held) => {
                        self.note(format!("{} dropped index {name} (held {held})", LETTERS[m]))
                    }
                    Err(e) => self.note(format!("{} drop index {name} refused: {e}", LETTERS[m])),
                }
            }
            Step::Drop { m, c } => {
                let m = m as usize;
                self.clock(m, op.t);
                let held =
                    self.e(m).drop_collection(DB, NAMES[c as usize]).map_err(|e| err("drop", e))?;
                self.note(format!("{} dropped {} (held {held})", LETTERS[m], NAMES[c as usize]));
            }
            Step::DropDb { m } => {
                let m = m as usize;
                self.clock(m, op.t);
                let held = self.e(m).drop_database(DB).map_err(|e| err("drop_database", e))?;
                self.note(format!("{} dropped the database (held {held})", LETTERS[m]));
            }
            Step::Pull { to, from } => self.pull(to as usize, from as usize, BATCH)?,
            Step::PullShort { to, from } => self.pull(to as usize, from as usize, SHORT)?,
            Step::Scoped { to, from, c } => self.transfer(
                to as usize,
                from as usize,
                Some(CollectionId::derive(DB, NAMES[c as usize])),
            )?,
            Step::Whole { to, from } => self.transfer(to as usize, from as usize, None)?,
            Step::Restart { m } => self.restart(m as usize)?,
            Step::Gc { m } => self.gc(m as usize, false)?,
            Step::AgeOut { m } => self.gc(m as usize, true)?,
            Step::PurgerOff => self.defer_purges = true,
            Step::Purge { m } => {
                self.e(m as usize).finish_purges_now().map_err(|e| err("finish_purges_now", e))?;
            }
            Step::Retention { m } => {
                let m = m as usize;
                let now = self.base + u64::from(op.t);
                let out = self
                    .e(m)
                    .collect_garbage_at(
                        now,
                        RetentionPolicy::new(RETENTION_OPLOG_SECS, RETENTION_TOMBSTONE_SECS),
                    )
                    .map_err(|e| err("collect_garbage", e))?;
                let s = format!(
                    "{} retention at t{}: {} entries, {} tombstones",
                    LETTERS[m], op.t, out.oplog_removed, out.tombstones_removed
                );
                self.note(s);
            }
            Step::Rewind { m } => {
                let m = m as usize;
                // `--until` is a millisecond: what is stamped in it after its first
                // stamp is discarded.
                let until = Hlc::new(self.base + u64::from(op.t), 0);
                match self.e(m).rewind_to(until) {
                    Ok(out) => {
                        let s = format!(
                            "{} rewound to t{}: {} entries discarded, {} reverted, {} removed",
                            LETTERS[m], op.t, out.oplog_discarded, out.reverted, out.removed
                        );
                        self.note(s);
                        // The ghost forgets what the rewind undid for good: a write or
                        // a delete stamped after the target that no other member has
                        // witnessed. One another member has comes back by anti-entropy
                        // (the operations guide's warning), so it is still expected.
                        let mut others = Vec::new();
                        for j in (0..3).filter(|j| *j != m) {
                            others.push(
                                self.e(j).witnessed_vector().map_err(|e| err("witnessed", e))?,
                            );
                        }
                        let undone = |stamp: &Stamp| {
                            stamp.hlc > until
                                && others.iter().all(|w| w.get(stamp.origin()) < stamp.hlc)
                        };
                        self.ghost.writes.retain(|w| !undone(&w.stamp));
                        self.ghost.deletes.retain(|(_, _, stamp)| !undone(stamp));
                    }
                    Err(e) => self.note(format!("{} rewind to t{} refused: {e}", LETTERS[m], op.t)),
                }
                // The restore command exits; the node starts on the rewound store.
                self.restart(m)?;
            }
            Step::Stage { m, c, s } => {
                let m = m as usize;
                self.clock(m, op.t);
                let physical = stage_name(c, s);
                let deadline = Hlc::new(self.base + u64::from(op.t) + 60_000, 0);
                match self.e(m).create_stage(
                    DB,
                    &physical,
                    kimmy_core::MergePolicy::Document,
                    deadline,
                ) {
                    Ok(meta) => {
                        let note = format!(
                            "{} staged {physical} at {}",
                            LETTERS[m],
                            self.hlc(meta.created)
                        );
                        self.note(note);
                    }
                    Err(StorageError::Core(kimmy_core::Error::CollectionExists { .. })) => {
                        self.note(format!("{} holds {physical} already", LETTERS[m]));
                    }
                    Err(e) => return Err(err("create_stage", e)),
                }
            }
            Step::Bind { m, c, s } => {
                let m = m as usize;
                let physical = stage_name(c, s);
                let Ok(meta) = self.e(m).get_collection(DB, &physical) else {
                    self.note(format!("{} lacks stage {physical}: no bind", LETTERS[m]));
                    return Ok(());
                };
                let Some(stage_info) = meta.stage else {
                    return Ok(());
                };
                if stage_info.created.origin() != self.e(m).origin() {
                    return Ok(());
                }
                self.clock(m, op.t);
                let now = self
                    .e(m)
                    .version_vector()
                    .map_err(|e| err("version_vector", e))?
                    .get(self.e(m).origin());
                let wall_ms = (self.base + u64::from(op.t))
                    .max(stage_info.created.hlc.wall_ms + 1)
                    .max(now.wall_ms + 1);
                let hlc = Hlc::new(wall_ms, 0);
                if hlc >= stage_info.info.deadline {
                    self.note(format!("{} past deadline for {physical}: no bind", LETTERS[m]));
                    return Ok(());
                }
                let stamp = Stamp::new(hlc, self.e(m).node_id(), self.e(m).epoch());
                let body = kimmy_core::CollectionBind {
                    db: DB.into(),
                    name: NAMES[c as usize].into(),
                    physical: physical.clone(),
                };
                let entry = kimmy_core::OplogEntry {
                    stamp,
                    kind: kimmy_core::OpKind::BindCollection,
                    collection: CollectionId::derive(DB, NAMES[c as usize]),
                    doc_id: None,
                    body: Some(
                        bson::serialize_to_vec(&body).map_err(|e| err("serialize bind", e))?,
                    ),
                    meta: None,
                };
                let mut theirs = kimmy_core::VersionVector::default();
                theirs.observe(stamp);
                let mine = self.e(m).witnessed_vector().map_err(|e| err("witnessed_vector", e))?;
                let mut out = SyncOutcome::default();
                self.e(m)
                    .apply_peer_window_into(
                        &theirs,
                        Some(&mine),
                        std::slice::from_ref(&entry),
                        PeerWindow {
                            scanned_to: stamp.hlc,
                            exhausted: true,
                            passed_through: None,
                            asked_partial: false,
                        },
                        &mut out,
                    )
                    .map_err(|e| err("apply bind", e))?;
                self.e(m).advance_clock_past(&stamp);
                let note = format!("{} bound {physical} at {}", LETTERS[m], self.stamp(stamp));
                self.note(note);
            }
        }
        // The drops a local step minted, read as the tombstones it wrote.
        if let Some(before) = before {
            let m = Self::member_of(op.step);
            for (id, stamp) in self.tombstones(m)? {
                if before.get(&id).is_some_and(|held| *held >= stamp) {
                    continue;
                }
                if id == kimmy_core::database_drop_id(DB) {
                    self.ghost.db_drops.push(stamp);
                } else if let Some(c) = NAMES.iter().position(|n| CollectionId::derive(DB, n) == id)
                {
                    self.ghost.drops.push((c, stamp));
                }
            }
        }
        Ok(())
    }

    fn member_of(step: Step) -> usize {
        match step {
            Step::Create { m, .. }
            | Step::Write { m, .. }
            | Step::Delete { m, .. }
            | Step::Index { m, .. }
            | Step::DropIndex { m, .. }
            | Step::Drop { m, .. }
            | Step::DropDb { m }
            | Step::Stage { m, .. }
            | Step::Bind { m, .. }
            | Step::Restart { m }
            | Step::Gc { m }
            | Step::AgeOut { m }
            | Step::Purge { m }
            | Step::Retention { m }
            | Step::Rewind { m } => m as usize,
            Step::PurgerOff => 0,
            Step::Pull { to, .. }
            | Step::PullShort { to, .. }
            | Step::Scoped { to, .. }
            | Step::Whole { to, .. } => to as usize,
        }
    }

    /// One pull, as the transport makes it: the witnessed vector as `held`, the
    /// marked spans, the sender's verdict, and the protocol's fallbacks (a
    /// whole-database page beyond the horizon, a scoped page for a collection the
    /// batch stopped at). `limit` below [`BATCH`] takes one short window only.
    fn pull(&mut self, to: usize, from: usize, limit: usize) -> Res<()> {
        self.probe_digests(to, from)?;
        let mut stopped_at: Option<Stamp> = None;
        for _ in 0..32 {
            let src = self.e(from);
            let dst = self.e(to);
            let theirs = src.version_vector().map_err(|e| err("version_vector", e))?;
            let mine = dst.witnessed_vector().map_err(|e| err("witnessed_vector", e))?;
            let marked: Vec<MarkedRange> = dst
                .held_marks_covered_by(&mine)
                .map_err(|e| err("held_marks_covered_by", e))?
                .into_iter()
                .filter_map(|(span, _)| {
                    let through = span.through.min(theirs.get(span.origin));
                    (through >= span.from).then_some(MarkedRange { through, ..span })
                })
                .collect();
            let start = mine.behind(&theirs).or_else(|| {
                (!marked.is_empty())
                    .then(|| theirs.iter().map(|(_, h)| h).max().unwrap_or(Hlc::ZERO))
            });
            let Some(start) = start else { return Ok(()) };
            match src.serve_verdict(&mine).map_err(|e| err("serve_verdict", e))? {
                ServeVerdict::Serve => {}
                verdict => {
                    self.fallbacks += 1;
                    self.note(format!(
                        "{}<-{}: {verdict:?}, a whole-database page instead",
                        LETTERS[to], LETTERS[from]
                    ));
                    return self.transfer(to, from, None);
                }
            }
            let window = src
                .entries_for_peer_marked(start, limit, Some(&mine), &marked, WalkScope::Background)
                .map_err(|e| err("entries_for_peer", e))?;
            let mut outcome = SyncOutcome::default();
            let applied = dst.apply_peer_window_into(
                &theirs,
                Some(&mine),
                &window.entries,
                PeerWindow {
                    scanned_to: window.scanned_to,
                    exhausted: window.exhausted,
                    passed_through: None,
                    asked_partial: false,
                },
                &mut outcome,
            );
            applied.map_err(|e| err("apply_peer_window", e))?;
            if outcome.purge_pending_at.is_some() {
                if self.defer_purges {
                    // The window ends before the creation; a later round asks again.
                    self.note(format!(
                        "{}<-{}: a creation waits for the purger; the window ends before it",
                        LETTERS[to], LETTERS[from]
                    ));
                    return Ok(());
                }
                dst.finish_purges_now().map_err(|e| err("finish_purges_now", e))?;
                continue;
            }
            if let Some(unknown) = outcome.unknown.clone() {
                if stopped_at == Some(unknown.stamp) {
                    // The scoped page did not give it the collection: the entries
                    // route stops here for good.
                    self.note(format!(
                        "{}<-{}: stuck at an entry for {} it cannot get",
                        LETTERS[to],
                        LETTERS[from],
                        name_of(unknown.id).unwrap_or_default()
                    ));
                    return Ok(());
                }
                stopped_at = Some(unknown.stamp);
                self.fallbacks += 1;
                self.note(format!(
                    "{}<-{}: stopped at {} for {}, a scoped page of it",
                    LETTERS[to],
                    LETTERS[from],
                    self.stamp(unknown.stamp),
                    name_of(unknown.id).unwrap_or_default()
                ));
                self.transfer(to, from, Some(unknown.id))?;
                continue;
            }
            if limit < BATCH || window.exhausted {
                return Ok(());
            }
        }
        Err("a pull that never ended".into())
    }

    /// A cut-digest probe of `from` by `to`, each collection named busy in turn, as a contact
    /// makes one before its pull: read only. Its verdicts are not judged here: members differ mid-schedule by design.
    fn probe_digests(&self, to: usize, from: usize) -> Res<()> {
        let (requester, answerer) = (self.e(to), self.e(from));
        let budget = crate::ScanBudget::default();
        for name in NAMES {
            let busy = Some(CollectionId::derive(DB, name));
            let witnessed = answerer.witnessed_vector().map_err(|e| err("witnessed_vector", e))?;
            let plan = requester
                .digest_plan(&witnessed, busy, &std::collections::BTreeSet::new(), budget)
                .map_err(|e| err("digest_plan", e))?;
            let Some(reply) =
                answerer.digest_answer(&plan.ask, budget).map_err(|e| err("digest_answer", e))?
            else {
                continue;
            };
            requester
                .digest_compare(&plan, &reply, budget)
                .map_err(|e| err("digest_compare", e))?;
        }
        Ok(())
    }

    fn transfer(&mut self, to: usize, from: usize, scope: Option<CollectionId>) -> Res<()> {
        let mut progress =
            scope.map_or_else(SnapshotProgress::whole_database, SnapshotProgress::of_collection);
        let mut waits = 0;
        let mut pages_applied = 0;
        while !progress.is_complete() {
            let src = self.e(from);
            let dst = self.e(to);
            let page = src
                .snapshot_page(progress.after().cloned(), progress.scope())
                .map_err(|e| err("snapshot_page", e))?;
            let applied = crate::test_pull::counted(
                &mut pages_applied,
                8,
                dst.apply_snapshot_page(src.node_id(), &mut progress, &page),
            )
            .map_err(|e| err("apply_snapshot_page", e))?;
            if let Some(stop) = &applied.clock_refused {
                // A stop is not progress: the same page is asked for again and refused again until it is due,
                // so a schedule whose stamps are past the clock bound would loop here for ever.
                return Err(format!(
                    "{}<-{}: a page was refused until due by the clock bound ({stop:?}): the schedule's \
                     stamps are past it",
                    LETTERS[to], LETTERS[from]
                ));
            }
            if applied.purge_pending.is_none() {
                self.check_the_clock_followed(to, from, scope, &page);
                continue;
            }
            if self.defer_purges {
                self.note(format!(
                    "{}<-{}: a page waits for the purger; asked again in a later round",
                    LETTERS[to], LETTERS[from]
                ));
                return Ok(());
            }
            waits += 1;
            if waits > 4 {
                return Err("a page that waits for a purge that never finishes".into());
            }
            self.e(to).finish_purges_now().map_err(|e| err("finish_purges_now", e))?;
        }
        Ok(())
    }

    /// ADR-233 item 1, checked where it arises: once a page is applied, the receiver's
    /// clock is at or past every stamp the page restores that the sender's own coverage
    /// names. A stamp the coverage does not name is stored and not witnessed by design
    /// (ADR-163), and is not checked.
    fn check_the_clock_followed(
        &mut self,
        to: usize,
        from: usize,
        scope: Option<CollectionId>,
        page: &crate::SnapshotPage,
    ) {
        let named = |hlc: Hlc| page.versions.iter().any(|(_, covered)| hlc <= covered);
        let covered = |stamp: &Stamp| stamp.hlc <= page.versions.get(stamp.origin());
        let mut vouched: Vec<(&str, Hlc)> = Vec::new();
        for state in &page.collections {
            if let Some(created) = Some(state.created).filter(|c| named(*c)) {
                vouched.push(("a creation", created));
            }
        }
        if scope.is_none() {
            for (_, dropped) in page.dropped_collections.iter().filter(|(_, s)| covered(s)) {
                vouched.push(("a carried drop", dropped.hlc));
            }
        }
        if let Some(dropped) = page.dropped.filter(|s| scope.is_some() && covered(s)) {
            vouched.push(("a scoped page's drop", dropped.hlc));
        }
        for (collection, _, dropped) in &page.dropped_indexes {
            if scope.is_none_or(|scope| scope == *collection) && covered(dropped) {
                vouched.push(("a carried index drop", dropped.hlc));
            }
        }
        let last = self.e(to).clock_last();
        for (what, stamp) in vouched {
            if last < stamp {
                let s = format!(
                    "step {}: {}<-{} left the clock at {} behind {what} at {}",
                    self.step,
                    LETTERS[to],
                    LETTERS[from],
                    self.hlc(last),
                    self.hlc(stamp)
                );
                if !self.clock_behind.contains(&s) {
                    self.clock_behind.push(s);
                }
            }
        }
    }

    fn restart(&mut self, m: usize) -> Res<()> {
        let engine = self.members[m].engine.take().expect("open");
        engine.close().map_err(|e| format!("close: {e:?}"))?;
        let engine = Engine::open(&self.members[m].path).map_err(|e| err("open", e))?;
        model_clock(&engine, self.base);
        engine.reconcile_database_tombstones().map_err(|e| err("reconcile_database", e))?;
        engine.reconcile_late_drops().map_err(|e| err("reconcile_late_drops", e))?;
        engine.finish_purges_now().map_err(|e| err("finish_purges_now", e))?;
        self.members[m].engine = Some(engine);
        Ok(())
    }

    /// Collect what is older than a cutoff on member `m`: with `aged_out`, everything it
    /// holds (the operator rule broken: a peer partitioned past retention); otherwise
    /// only what every member has witnessed (the rule kept).
    fn gc(&mut self, m: usize, aged_out: bool) -> Res<()> {
        let mut origins = BTreeSet::new();
        let mut witnessed = Vec::new();
        for j in 0..3 {
            let w = self.e(j).witnessed_vector().map_err(|e| err("witnessed_vector", e))?;
            let v = self.e(j).version_vector().map_err(|e| err("version_vector", e))?;
            for (node, _) in w.iter().chain(v.iter()) {
                origins.insert(node);
            }
            witnessed.push(w);
        }
        let cutoff = if aged_out {
            let w = &witnessed[m];
            w.iter().map(|(_, h)| h).max().unwrap_or(Hlc::ZERO).wall_ms + 1
        } else {
            origins
                .iter()
                .flat_map(|node| witnessed.iter().map(move |w| w.get(*node)))
                .min()
                .unwrap_or(Hlc::ZERO)
                .wall_ms
        };
        if cutoff == 0 {
            return Ok(());
        }
        let out = self
            .e(m)
            .collect_garbage_at(cutoff + 1_000, RetentionPolicy::new(1, 1))
            .map_err(|e| err("collect_garbage", e))?;
        let at = Hlc::new(cutoff, 0);
        if self.gc_cutoff.is_none_or(|held| held < at) {
            self.gc_cutoff = Some(at);
        }
        self.aged_out |= aged_out;
        if aged_out && self.aged_out_at.is_none_or(|held| held < cutoff + 1_000) {
            self.aged_out_at = Some(cutoff + 1_000);
        }
        let s = format!(
            "{} collected below {} ({} entries, {} tombstones)",
            LETTERS[m],
            self.hlc(at),
            out.oplog_removed,
            out.tombstones_removed
        );
        self.note(s);
        Ok(())
    }

    // -- Quiescence and comparison ----------------------------------------------------

    /// Everything that can still move: the observable state, what is recorded, and both
    /// vectors of every member.
    fn fingerprint(&self) -> Res<String> {
        let mut out = String::new();
        for m in 0..3 {
            let (observed, recorded) = self.observe(m)?;
            let e = self.e(m);
            let _ = write!(
                out,
                "{observed:?}{recorded:?}{:?}{:?}",
                e.version_vector().map_err(|e| err("version_vector", e))?,
                e.witnessed_vector().map_err(|e| err("witnessed_vector", e))?
            );
        }
        Ok(epochs_by_first_appearance(&out))
    }

    fn quiesce(&mut self, route: Route) -> Res<bool> {
        self.step = usize::MAX;
        // The purger catches up.
        self.defer_purges = false;
        self.finish_purges()?;
        // Retention is a matter of time, not of the member: an age-out says a member's
        // retention passed what it held, and by quiescence every member's own pass has
        // collected at that time too, its tombstones included (ADR-236 item 4). The age-out
        // step keeps its one-member meaning for the state the schedule runs on.
        if let Some(now) = self.aged_out_at {
            for (m, letter) in LETTERS.iter().enumerate() {
                let out = self
                    .e(m)
                    .collect_garbage_at(now, RetentionPolicy::new(1, 1))
                    .map_err(|e| err("collect_garbage", e))?;
                if !out.is_empty() {
                    let s = format!(
                        "{letter} collected at quiescence ({} entries, {} tombstones)",
                        out.oplog_removed, out.tombstones_removed
                    );
                    self.note(s);
                }
            }
            self.finish_purges()?;
        }
        for _ in 0..QUIESCE_ROUNDS {
            let before = self.fingerprint()?;
            for to in 0..3 {
                for from in 0..3 {
                    if to == from {
                        continue;
                    }
                    match route {
                        Route::Entries | Route::Repaired => self.pull(to, from, BATCH)?,
                        Route::Pages => self.transfer(to, from, None)?,
                    }
                    self.finish_purges()?;
                }
            }
            if route == Route::Repaired {
                self.repair_round()?;
                self.finish_purges()?;
            }
            if self.fingerprint()? == before {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The divergence check every contact makes, and the repair it plans
    /// (`peers.rs`): a collection the peer holds that this member does not, past
    /// this member's tombstone, is pulled as a scoped page; a collection whose live
    /// count differs is replayed from the peer's oplog from `min(floor, created,
    /// tombstone)` (`Engine::count_repair_replay_from`), or
    /// pulled as a scoped page when the peer cannot serve from there. One check is
    /// enough here: the cluster is level, so the second check would confirm it.
    fn repair_round(&mut self) -> Res<()> {
        for (me, my_letter) in LETTERS.iter().enumerate() {
            for (peer, peer_letter) in LETTERS.iter().enumerate() {
                if me == peer {
                    continue;
                }
                let (mine, theirs) = (self.e(me), self.e(peer));
                let local = crate::DivergenceLocalState {
                    collections: mine.all_collection_ids().map_err(|e| err("ids", e))?,
                    probe: None,
                    dropped: mine.collection_tombstones().map_err(|e| err("tombstones", e))?,
                };
                let answer = crate::DivergencePeerAnswer {
                    collections: theirs.all_collection_ids().map_err(|e| err("ids", e))?,
                    probe_count: None,
                    incarnations: theirs
                        .collection_incarnations()
                        .map_err(|e| err("incarnations", e))?,
                };
                let findings = crate::compare_divergence(&local, &answer);
                let common: Vec<CollectionId> =
                    local.collections.intersection(&answer.collections).copied().collect();
                let mut counts = Vec::new();
                for id in common {
                    let a = mine.count_by_id(id).map_err(|e| err("count", e))?;
                    let b = theirs.count_by_id(id).map_err(|e| err("count", e))?;
                    if a != b {
                        let meta = mine.collection_by_id(id).map_err(|e| err("by_id", e))?;
                        counts.push((id, meta));
                    }
                }
                for id in findings.existence {
                    self.note(format!(
                        "repair: {} lacks {}, a scoped page from {}",
                        my_letter,
                        name_of(id).unwrap_or_default(),
                        peer_letter
                    ));
                    self.transfer(me, peer, Some(id))?;
                }
                for (id, meta) in counts {
                    match meta {
                        Some(meta) => {
                            // Where `peers.rs` plans it from.
                            let from = self
                                .e(me)
                                .count_repair_replay_from(&meta)
                                .map_err(|e| err("count_repair_replay_from", e))?;
                            self.note(format!(
                                "repair: {}'s count of {} differs from {}'s, a replay from {}",
                                my_letter,
                                name_of(id).unwrap_or_default(),
                                peer_letter,
                                self.hlc(from)
                            ));
                            self.replay(me, peer, from, id)?;
                        }
                        None => self.transfer(me, peer, Some(id))?,
                    }
                }
            }
        }
        Ok(())
    }

    /// A replay (`Repair::Replay`): the peer's oplog from `floor`, below this member's
    /// position, with no `held`, window by window; a peer that cannot serve from
    /// there sends a scoped page instead.
    fn replay(&mut self, to: usize, from: usize, floor: Hlc, id: CollectionId) -> Res<()> {
        let src = self.e(from);
        if src.serve_verdict_from(floor).map_err(|e| err("serve_verdict_from", e))?
            != ServeVerdict::Serve
        {
            self.note(format!("replay: {} cannot serve from there, a scoped page", LETTERS[from]));
            return self.transfer(to, from, Some(id));
        }
        let mut start = floor;
        for _ in 0..32 {
            let src = self.e(from);
            let dst = self.e(to);
            let theirs = src.version_vector().map_err(|e| err("version_vector", e))?;
            let mine = dst.witnessed_vector().map_err(|e| err("witnessed_vector", e))?;
            let start_at = mine.behind(&theirs).map_or(start, |behind| behind.min(start));
            let window = src
                .entries_for_peer_holding(start_at, BATCH, None, WalkScope::Background)
                .map_err(|e| err("entries_for_peer", e))?;
            let mut outcome = SyncOutcome::default();
            dst.apply_peer_window_into(
                &theirs,
                Some(&mine),
                &window.entries,
                PeerWindow {
                    scanned_to: window.scanned_to,
                    exhausted: window.exhausted,
                    passed_through: None,
                    asked_partial: false,
                },
                &mut outcome,
            )
            .map_err(|e| err("apply_peer_window", e))?;
            if outcome.purge_pending_at.is_some() {
                dst.finish_purges_now().map_err(|e| err("finish_purges_now", e))?;
                continue;
            }
            if let Some(unknown) = outcome.unknown {
                self.note(format!(
                    "replay: stopped at {}, a scoped page",
                    name_of(unknown.id).unwrap_or_default()
                ));
                return self.transfer(to, from, Some(unknown.id));
            }
            if window.exhausted {
                return Ok(());
            }
            start = window.scanned_to.successor();
        }
        Err("a replay that never ended".into())
    }

    fn observe(&self, m: usize) -> Res<(Observed, Recorded)> {
        let e = self.e(m);
        let mut observed = Observed::default();
        let mut recorded = Recorded::default();
        for db in e.list_databases().map_err(|e| err("list_databases", e))? {
            observed.databases.insert(db.name);
        }
        for meta in e.all_collections().map_err(|e| err("all_collections", e))? {
            let Some(name) = NAMES.iter().find(|n| meta.db == DB && meta.name == **n) else {
                continue;
            };
            let mut coll = Coll { floor: meta.incarnation_floor, ..Coll::default() };
            for index in &meta.indexes {
                coll.indexes.insert(index.name.clone(), index_definition(index));
                recorded.index_created.insert(format!("{name}.{}", index.name), index.created);
            }
            e.for_each_record_after(&meta, None, WalkScope::Background, |id, stamp, doc| {
                let DocId::Int64(n) = id else { panic!("an id the model never writes") };
                coll.documents.insert(n, (stamp, doc.to_string()));
                Ok(true)
            })
            .map_err(|e| err("for_each_record_after", e))?;
            recorded.created.insert(name, meta.created);
            observed.collections.insert(name, coll);
        }
        // The named collections' and the database's; a vector shadow's tombstone is
        // vector machinery the model does not exercise.
        for (id, stamp) in self.tombstones(m)? {
            if let Some(key) = name_of(id) {
                observed.tombstones.insert(key, stamp);
            }
        }
        Ok((observed, recorded))
    }

    fn describe(&self, observed: &Observed, recorded: &Recorded) -> String {
        let mut out = String::new();
        let _ = write!(out, "dbs {:?}", observed.databases);
        for (name, coll) in &observed.collections {
            let docs: Vec<String> = coll
                .documents
                .iter()
                .map(|(d, (s, _))| format!("{d}@{}", self.stamp(*s)))
                .collect();
            let indexes: Vec<String> = coll
                .indexes
                .iter()
                .map(|(n, def)| {
                    let dir = if def.contains("descending: true") { "desc" } else { "asc" };
                    format!("{n}:{dir}")
                })
                .collect();
            let _ = write!(
                out,
                " | {name}: created {} floor {} docs [{}] indexes [{}]",
                recorded.created.get(name).map_or("-".into(), |h| self.hlc(*h)),
                coll.floor.map_or("-".into(), |h| self.hlc(h)),
                docs.join(" "),
                indexes.join(" ")
            );
        }
        let tombstones: Vec<String> =
            observed.tombstones.iter().map(|(k, s)| format!("{k}@{}", self.stamp(*s))).collect();
        let _ = write!(out, " | tombstones [{}]", tombstones.join(" "));
        out
    }

    /// Compare the three members, and check the ghost's writes.
    /// What two routes that both converged must agree on: member A's databases and
    /// collections, with their documents (unless an age-out let a delete be lost, the
    /// documented ADR-085 class), indexes and floors.
    fn settled(&self) -> Res<String> {
        let (observed, _) = self.observe(0)?;
        let mut out = format!("{:?}", observed.databases);
        for (name, coll) in &observed.collections {
            let docs = if self.aged_out {
                String::from("(not compared after an age-out)")
            } else {
                coll.documents
                    .iter()
                    .map(|(d, (s, _))| format!("{d}@{}", self.stamp(*s)))
                    .collect::<Vec<_>>()
                    .join(" ")
            };
            let _ = write!(
                out,
                " | {name}: floor {} docs [{docs}] indexes {:?}",
                coll.floor.map_or("-".into(), |h| self.hlc(h)),
                coll.indexes.keys().collect::<Vec<_>>()
            );
        }
        Ok(out)
    }

    fn compare(&self) -> Res<(Vec<Failure>, String, bool)> {
        let mut states = Vec::new();
        let mut report = String::new();
        for (m, letter) in LETTERS.iter().enumerate() {
            let (observed, recorded) = self.observe(m)?;
            let _ = writeln!(report, "  {letter}: {}", self.describe(&observed, &recorded));
            states.push((observed, recorded));
        }
        let created_differs = states[0].1.created != states[1].1.created
            || states[0].1.created != states[2].1.created;
        let mut failures = Vec::new();
        let mut fail = |category: Category, detail: String| {
            if !failures.iter().any(|f: &Failure| f.category == category && f.detail == detail) {
                failures.push(Failure { category, detail });
            }
        };
        let below_cutoff = |s: &Stamp| self.gc_cutoff.is_some_and(|cut| s.hlc <= cut);
        for m in 1..3 {
            let (a, b) = (&states[0].0, &states[m].0);
            let pair = format!("A/{}", LETTERS[m]);
            if a.databases != b.databases {
                fail(
                    Category::Databases,
                    format!("{pair}: {:?} vs {:?}", a.databases, b.databases),
                );
            }
            let names_a: BTreeSet<_> = a.collections.keys().collect();
            let names_b: BTreeSet<_> = b.collections.keys().collect();
            if names_a != names_b {
                fail(Category::Collections, format!("{pair}: {names_a:?} vs {names_b:?}"));
            }
            for (name, ca) in &a.collections {
                let Some(cb) = b.collections.get(name) else { continue };
                if ca.documents != cb.documents {
                    let show = |c: &Coll| -> Vec<String> {
                        c.documents
                            .iter()
                            .map(|(d, (s, _))| format!("{d}@{}", self.stamp(*s)))
                            .collect()
                    };
                    // After an age-out, a document whose last event is a delete may come
                    // back where the delete was collected (ADR-085): that class only.
                    let c = NAMES.iter().position(|n| n == name).expect("named");
                    let differing: BTreeSet<i64> = ca
                        .documents
                        .iter()
                        .chain(cb.documents.iter())
                        .filter(|(d, v)| {
                            ca.documents.get(d) != Some(v) || cb.documents.get(d) != Some(v)
                        })
                        .map(|(d, _)| *d)
                        .collect();
                    let resurrection_only = self.aged_out
                        && differing.iter().all(|d| self.ghost.last_event_is_a_delete(c, *d));
                    let category =
                        if resurrection_only { Category::DocsAfterAgeOut } else { Category::Docs };
                    fail(category, format!("{pair} {name}: {:?} vs {:?}", show(ca), show(cb)));
                }
                if ca.indexes != cb.indexes {
                    fail(
                        Category::Indexes,
                        format!(
                            "{pair} {name}: {:?} vs {:?}",
                            ca.indexes.keys().collect::<Vec<_>>(),
                            cb.indexes.keys().collect::<Vec<_>>()
                        ),
                    );
                }
                if ca.floor != cb.floor {
                    let h = |f: Option<Hlc>| f.map_or("-".into(), |h| self.hlc(h));
                    fail(
                        Category::Floor,
                        format!("{pair} {name}: {} vs {}", h(ca.floor), h(cb.floor)),
                    );
                }
            }
            let keys: BTreeSet<&String> = a.tombstones.keys().chain(b.tombstones.keys()).collect();
            for key in keys {
                let ta = a.tombstones.get(key).filter(|s| !below_cutoff(s));
                let tb = b.tombstones.get(key).filter(|s| !below_cutoff(s));
                if ta == tb {
                    continue;
                }
                // Whole-database pages carry only drop facts (`DROP_FACTS`), never local
                // `by_database` expansion marks: when both members lack the collection and hold
                // the exact same `#database` drop stamp `db_t`, one side holding a local
                // `by_database` mark at that exact `db_t` and the other holding none is equivalent.
                if key != "#database"
                    && !a.collections.contains_key(key.as_str())
                    && !b.collections.contains_key(key.as_str())
                    && let (Some(db_a), Some(db_b)) =
                        (a.tombstones.get("#database"), b.tombstones.get("#database"))
                    && db_a == db_b
                    && matches!((ta, tb), (Some(x), None) | (None, Some(x)) if x == db_a)
                {
                    continue;
                }
                let show = |t: Option<&Stamp>| t.map_or("-".into(), |s| self.stamp(*s));
                let detail = format!("{pair} {key}: {} vs {}", show(ta), show(tb));
                let newest = ta.max(tb).expect("one side holds it");
                // Subsumed: live on both with a floor at or above it, or absent on both
                // under a database tombstone at or above it (which refuses every
                // creation and document of the collection the tombstone would).
                let subsumed = |o: &Observed| match o.collections.get(key.as_str()) {
                    Some(c) => c.floor.is_some_and(|floor| floor >= newest.hlc),
                    None => o.tombstones.get("#database").is_some_and(|db| db.hlc >= newest.hlc),
                };
                // ADR-236's residual 1, by its exact shape: one side is a drop of the
                // collection itself (explicit, or a database drop's own burial of it), the
                // other a later database drop's stamp.
                let known = |x: &Stamp, y: &Stamp| {
                    let c = NAMES.iter().position(|n| n == key);
                    let burial =
                        |s: &Stamp| self.ghost.drops.iter().any(|(bc, b)| Some(*bc) == c && b == s);
                    let expansion = |s: &Stamp| self.ghost.db_drops.contains(s);
                    (burial(x) && expansion(y) && y > x) || (burial(y) && expansion(x) && x > y)
                };
                // The residual's shape is checked first: its two drops can tie in `Hlc`
                // (the same millisecond on two members) and differ by node only.
                let category = match (ta, tb) {
                    (Some(x), Some(y)) if subsumed(a) && subsumed(b) && known(x, y) => {
                        Category::KnownSubsumed
                    }
                    (Some(x), Some(y)) if x.hlc == y.hlc => Category::TombstoneNode,
                    _ if key == "#database" => Category::DbTombstone,
                    _ if subsumed(a) && subsumed(b) => Category::TombstoneSubsumed,
                    _ => Category::CollTombstone,
                };
                fail(category, detail);
            }
        }
        for behind in &self.clock_behind {
            fail(Category::ClockBehind, behind.clone());
        }
        // Once quiet, every member has taken what every peer holds; a pair that has
        // not is a replication wedge, whatever the state shows.
        for (i, taker) in LETTERS.iter().enumerate() {
            for (j, holder) in LETTERS.iter().enumerate() {
                if i == j {
                    continue;
                }
                let mine = self.e(i).witnessed_vector().map_err(|e| err("witnessed", e))?;
                let theirs = self.e(j).version_vector().map_err(|e| err("versions", e))?;
                if !mine.covers(&theirs) {
                    fail(Category::Wedged, format!("{taker} has not taken all {holder} holds"));
                }
            }
        }
        // No lost write, from the ghost.
        let mut latest: BTreeMap<(usize, i64), (Stamp, Option<usize>)> = BTreeMap::new();
        for (i, w) in self.ghost.writes.iter().enumerate() {
            let slot = latest.entry((w.c, w.d)).or_insert((w.stamp, Some(i)));
            if w.stamp > slot.0 {
                *slot = (w.stamp, Some(i));
            }
        }
        for (c, d, stamp) in &self.ghost.deletes {
            let slot = latest.entry((*c, *d)).or_insert((*stamp, None));
            if *stamp > slot.0 {
                *slot = (*stamp, None);
            }
        }
        // No lost delete, the same way: a document whose latest event is a delete stamped
        // after every drop that applies to it (a delete after a drop is a write after it,
        // ADR-231 and ADR-236) is live on no member with a stamp below the delete, unless
        // retention collected the delete (below the cutoff). A member may hold the
        // collection without the delete's tombstone record: a relay that took the life by a
        // scoped page cannot vouch for the delete, and its page does not carry it (ADR-163).
        for ((c, d), (stamp, winner)) in &latest {
            if winner.is_some() || below_cutoff(stamp) {
                continue;
            }
            let after_every_drop =
                self.ghost.drops.iter().filter(|(dc, _)| dc == c).all(|(_, s)| stamp.hlc > s.hlc);
            let after_every_db_drop = self.ghost.db_drops.iter().all(|s| stamp.hlc > s.hlc);
            if !(after_every_drop && after_every_db_drop) {
                continue;
            }
            for (m, (observed, _)) in states.iter().enumerate() {
                let held = observed
                    .collections
                    .get(NAMES[*c])
                    .and_then(|coll| coll.documents.get(d))
                    .map(|(s, _)| *s);
                if let Some(held) = held.filter(|held| held < stamp) {
                    fail(
                        Category::LostDelete,
                        format!(
                            "{} holds {}/{d} at {}, which a delete at {} removed",
                            LETTERS[m],
                            NAMES[*c],
                            self.stamp(held),
                            self.stamp(*stamp)
                        ),
                    );
                }
            }
        }
        for ((c, d), (_, winner)) in latest {
            let Some(i) = winner else { continue };
            let w = &self.ghost.writes[i];
            let after_every_drop = self
                .ghost
                .drops
                .iter()
                .filter(|(dc, _)| *dc == c)
                .all(|(_, s)| w.stamp.hlc > s.hlc);
            // A database's drop keeps what is stamped after it as a collection's does
            // (ADR-236), whether or not the writer had heard of it.
            let after_every_db_drop = self.ghost.db_drops.iter().all(|s| w.stamp.hlc > s.hlc);
            if !(after_every_drop && after_every_db_drop) {
                continue;
            }
            for (m, (observed, _)) in states.iter().enumerate() {
                let held =
                    observed.collections.get(NAMES[c]).and_then(|coll| coll.documents.get(&d));
                if held.map(|(s, _)| *s) != Some(w.stamp) {
                    fail(
                        Category::LostWrite,
                        format!(
                            "{} lacks {}/{d} written by {} at {} (step {}); holds {:?}",
                            LETTERS[m],
                            NAMES[c],
                            LETTERS[w.by],
                            self.stamp(w.stamp),
                            w.step,
                            held.map(|(s, _)| self.stamp(*s))
                        ),
                    );
                }
            }
        }
        Ok((failures, report, created_differs))
    }
}

// -- Running a schedule ----------------------------------------------------------------------

/// The base the schedule's times are counted from: an hour ahead of the wall clock,
/// so no stamp a run mints comes from the wall clock.
fn base() -> u64 {
    (crate::physical_now_ms() / 1000 + 3_600) * 1000
}

/// Quiesce `cluster` by `route` and compare.
fn settle(cluster: &mut Cluster, route: Route) -> RouteOutcome {
    let mut failures = Vec::new();
    let mut report = String::new();
    let mut created_differs = false;
    let mut settled = None;
    let notes_from = cluster.notes.len();
    let quiesced = cluster.quiesce(route);
    match quiesced {
        Err(e) => {
            failures.push(Failure { category: Category::Error, detail: format!("quiescence: {e}") })
        }
        Ok(stable) => {
            if !stable {
                failures.push(Failure {
                    category: Category::NotQuiescent,
                    detail: format!("still moving after {QUIESCE_ROUNDS} rounds"),
                });
            }
            match cluster.compare() {
                Ok((found, r, differs)) => {
                    let converged = found.iter().all(|f| {
                        matches!(
                            f.category,
                            Category::TombstoneSubsumed
                                | Category::KnownSubsumed
                                | Category::DocsAfterAgeOut
                        )
                    });
                    failures.extend(found);
                    report = r;
                    created_differs = differs;
                    if stable && converged {
                        settled = cluster.settled().ok();
                    }
                }
                Err(e) => failures.push(Failure { category: Category::Error, detail: e }),
            }
        }
    }
    let mut full = String::new();
    let _ = writeln!(full, "  notes:");
    let shown =
        if route == Route::Repaired { &cluster.notes[notes_from..] } else { &cluster.notes[..] };
    for n in shown {
        let _ = writeln!(full, "  {n}");
    }
    full.push_str(&report);
    RouteOutcome {
        route,
        failures,
        report: full,
        fallbacks: cluster.fallbacks,
        created_differs,
        settled,
    }
}

/// Run `ops` on a fresh cluster and settle it by `route` (`Entries` also settles the
/// same cluster again with the repairs, as `Repaired`).
fn one_route(ops: &[Op], route: Route, base: u64) -> (Vec<RouteOutcome>, String) {
    let mut cluster = Cluster::new(base);
    if let Err(e) = cluster.run(ops) {
        let failed = |route| RouteOutcome {
            route,
            failures: vec![Failure { category: Category::Error, detail: e.clone() }],
            report: cluster.notes.join("\n"),
            fallbacks: 0,
            created_differs: false,
            settled: None,
        };
        let routes = if route == Route::Entries {
            vec![Route::Entries, Route::Repaired]
        } else {
            vec![route]
        };
        return (routes.into_iter().map(failed).collect(), String::new());
    }
    let pre = cluster.fingerprint().unwrap_or_else(|e| e);
    let mut outcomes = vec![settle(&mut cluster, route)];
    if route == Route::Entries {
        outcomes.push(settle(&mut cluster, Route::Repaired));
    }
    (outcomes, pre)
}

/// Run `ops` twice from the same templates, quiescing once by entries and once by
/// pages, and check that the two pre-states were the same.
/// The fingerprint with each epoch named by the order it first appears in, not by its bytes. A
/// member that reopens after a rewind mints a new epoch (a random one, started at the clock of
/// the open), which two runs of one schedule cannot share; what they must share is which
/// origins stand where, and which stamps sit under which of them.
fn epochs_by_first_appearance(fingerprint: &str) -> String {
    let (mut out, mut seen) = (String::new(), Vec::<&str>::new());
    let mut rest = fingerprint;
    while let Some(at) = rest.find("Epoch([") {
        let Some(len) = rest[at..].find("])") else { break };
        let epoch = &rest[at..at + len + 2];
        let n = seen.iter().position(|e| *e == epoch).unwrap_or_else(|| {
            seen.push(epoch);
            seen.len() - 1
        });
        let _ = write!(out, "{}Epoch#{n}", &rest[..at]);
        rest = &rest[at + len + 2..];
    }
    out.push_str(rest);
    out
}

pub(crate) fn check(ops: &[Op]) -> Vec<RouteOutcome> {
    check_routes(ops, &[Route::Entries, Route::Pages])
}

pub(crate) fn check_routes(ops: &[Op], routes: &[Route]) -> Vec<RouteOutcome> {
    let base = base();
    let mut outcomes = Vec::new();
    let mut first_pre: Option<String> = None;
    for route in routes {
        let (mut found, pre) = one_route(ops, *route, base);
        if let Some(first) = &first_pre {
            if *first != pre && !pre.is_empty() {
                found[0].failures.push(Failure {
                    category: Category::Nondeterministic,
                    detail: "the two runs of the schedule left different pre-states".into(),
                });
            }
        } else {
            first_pre = Some(pre);
        }
        outcomes.extend(found);
    }
    // Both routes converged: to the same state?
    let settled = |route| {
        outcomes.iter().find(|o: &&RouteOutcome| o.route == route).and_then(|o| o.settled.clone())
    };
    if let (Some(by_entries), Some(by_pages)) = (settled(Route::Repaired), settled(Route::Pages))
        && by_entries != by_pages
    {
        let pages = outcomes.iter_mut().find(|o| o.route == Route::Pages).expect("ran");
        pages.failures.push(Failure {
            category: Category::RouteDependent,
            detail: format!("by entries: {by_entries}\n    by pages:   {by_pages}"),
        });
    }
    outcomes
}

pub(crate) fn render(ops: &[Op], outcomes: &[RouteOutcome]) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "schedule: {}", show(ops));
    let _ = writeln!(out, "as rust:  {}", as_rust(ops));
    for o in outcomes {
        let _ = writeln!(
            out,
            "route {:?}: {} failure(s), fallbacks {}, created differs: {}",
            o.route,
            o.failures.len(),
            o.fallbacks,
            o.created_differs
        );
        for f in &o.failures {
            let _ = writeln!(out, "  {:?}: {}", f.category, f.detail);
        }
        out.push_str(&o.report);
    }
    out
}

fn run_route(ops: &[Op], route: Route) -> Vec<RouteOutcome> {
    match route {
        Route::Repaired | Route::Entries => check_routes(ops, &[Route::Entries]),
        // A page route's finding may be the comparison with the entries route.
        Route::Pages => check_routes(ops, &[Route::Entries, Route::Pages]),
    }
}

fn route_signature(ops: &[Op], route: Route) -> BTreeSet<Category> {
    run_route(ops, route)
        .into_iter()
        .find(|o| o.route == route)
        .map(|o| o.signature())
        .unwrap_or_default()
}

/// Remove steps while the failure keeps its signature on `route`.
pub(crate) fn minimise(ops: &[Op], route: Route, want: &BTreeSet<Category>) -> Vec<Op> {
    shrink(ops, |candidate| {
        let got = route_signature(candidate, route);
        !got.is_empty() && want.iter().all(|c| got.contains(c))
    })
}

/// [`minimise`] for a category the signature leaves out.
fn minimise_on(ops: &[Op], route: Route, _: &BTreeSet<Category>, category: Category) -> Vec<Op> {
    shrink(ops, |candidate| {
        run_route(candidate, route)
            .iter()
            .any(|o| o.route == route && o.failures.iter().any(|f| f.category == category))
    })
}

fn shrink(ops: &[Op], still_fails: impl Fn(&[Op]) -> bool) -> Vec<Op> {
    let mut current = ops.to_vec();
    loop {
        let mut shrunk = false;
        let mut i = current.len();
        while i > 0 {
            i -= 1;
            let mut candidate = current.clone();
            candidate.remove(i);
            if still_fails(&candidate) {
                current = candidate;
                shrunk = true;
            }
        }
        if !shrunk {
            return current;
        }
    }
}

// -- Generation ------------------------------------------------------------------------------

/// SplitMix64: reproducible from a seed, no dependency.
pub(crate) struct Rng(u64);

impl Rng {
    pub(crate) fn new(seed: u64) -> Self {
        Rng(seed)
    }

    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn member(&mut self) -> u8 {
        self.below(3) as u8
    }

    fn pair(&mut self) -> (u8, u8) {
        let to = self.member();
        let from = (to + 1 + self.below(2) as u8) % 3;
        (to, from)
    }
}

/// Which steps a track draws from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Track {
    /// Every step but aging out (plain collections only).
    Full,
    /// Every step, aging out included (plain collections only).
    AgedOut,
    /// Plain steps plus `Stage` and `Bind` (one binding per stage, by its creator, below its deadline).
    Swapped,
}

/// A schedule of `len` steps from `seed`. Each member's clock runs at a skew drawn
/// for the schedule (a multiple of 10 ms, as is the step, so ties are common), and a
/// member's skew can jump mid-schedule.
pub(crate) fn generate(seed: u64, len: usize, track: Track) -> Vec<Op> {
    let mut rng = Rng::new(seed);
    let skews = [-20i64, -10, 0, 0, 0, 10, 20];
    let mut skew: [i64; 3] = std::array::from_fn(|_| skews[rng.below(skews.len() as u64) as usize]);
    let mut ops = Vec::with_capacity(len + 1);
    // A quarter of the schedules run with the drop purger behind: a creation over a
    // dropped life's rows waits (ADR-189) until a `Purge` step or quiescence.
    let purger_off = rng.below(4) == 0;
    if purger_off {
        ops.push(Op { step: Step::PurgerOff, t: 0 });
    }
    let mut g: i64 = 100;
    let coll = |rng: &mut Rng| if rng.below(5) == 0 { ITEMS } else { ORDERS };
    // For Track::Swapped: stages created so far as `(creator, coll, slot, created_t, bound)`.
    let mut stages: Vec<(u8, u8, u8, u32, bool)> = Vec::new();
    let mut next_slot: u8 = 0;
    for i in 0..len {
        g += 10;
        // A schedule opens with a creation, so its steps have something to act on.
        if i == 0 {
            let m = rng.member();
            ops.push(Op {
                step: Step::Create { m, c: ORDERS },
                t: (g + skew[m as usize]).max(1) as u32,
            });
            continue;
        }
        if rng.below(12) == 0 {
            let m = rng.below(3) as usize;
            skew[m] = skews[rng.below(skews.len() as u64) as usize];
        }
        if track == Track::Swapped {
            let roll = rng.below(100);
            let (step, forced_t) = match roll {
                0..=8 => (Step::Create { m: rng.member(), c: coll(&mut rng) }, None),
                9..=18 => {
                    let m = rng.member();
                    let c = coll(&mut rng);
                    let s = next_slot;
                    next_slot = next_slot.wrapping_add(1);
                    let t = (g + skew[m as usize]).max(1) as u32;
                    stages.push((m, c, s, t, false));
                    (Step::Stage { m, c, s }, Some(t))
                }
                19..=30 => {
                    let unbound: Vec<usize> = stages
                        .iter()
                        .enumerate()
                        .filter(|(_, (_, _, _, _, bound))| !*bound)
                        .map(|(idx, _)| idx)
                        .collect();
                    if let Some(&pick) = (!unbound.is_empty())
                        .then(|| &unbound[rng.below(unbound.len() as u64) as usize])
                    {
                        let (creator, c, s, stage_t, ref mut bound) = stages[pick];
                        *bound = true;
                        let t = ((g + skew[creator as usize]).max(1) as u32).max(stage_t + 1);
                        (Step::Bind { m: creator, c, s }, Some(t))
                    } else {
                        let m = rng.member();
                        let c = coll(&mut rng);
                        let s = next_slot;
                        next_slot = next_slot.wrapping_add(1);
                        let t = (g + skew[m as usize]).max(1) as u32;
                        stages.push((m, c, s, t, false));
                        (Step::Stage { m, c, s }, Some(t))
                    }
                }
                31..=44 => (
                    Step::Write { m: rng.member(), c: coll(&mut rng), d: 1 + rng.below(3) as u8 },
                    None,
                ),
                45..=48 => (
                    Step::Delete { m: rng.member(), c: coll(&mut rng), d: 1 + rng.below(3) as u8 },
                    None,
                ),
                49..=52 => (
                    Step::Index { m: rng.member(), c: coll(&mut rng), ix: rng.below(3) as u8 },
                    None,
                ),
                53..=54 => (
                    Step::DropIndex { m: rng.member(), c: coll(&mut rng), ix: rng.below(3) as u8 },
                    None,
                ),
                55..=63 => (Step::Drop { m: rng.member(), c: coll(&mut rng) }, None),
                64..=67 => (Step::DropDb { m: rng.member() }, None),
                68..=79 => {
                    let (to, from) = rng.pair();
                    (Step::Pull { to, from }, None)
                }
                80..=83 => {
                    let (to, from) = rng.pair();
                    (Step::PullShort { to, from }, None)
                }
                84..=88 => {
                    let (to, from) = rng.pair();
                    (Step::Scoped { to, from, c: coll(&mut rng) }, None)
                }
                89..=95 => {
                    let (to, from) = rng.pair();
                    (Step::Whole { to, from }, None)
                }
                96..=97 if purger_off => (Step::Purge { m: rng.member() }, None),
                _ => (Step::Restart { m: rng.member() }, None),
            };
            let t = forced_t.unwrap_or_else(|| match step {
                Step::Create { m, .. }
                | Step::Write { m, .. }
                | Step::Delete { m, .. }
                | Step::Index { m, .. }
                | Step::DropIndex { m, .. }
                | Step::Drop { m, .. }
                | Step::DropDb { m }
                | Step::Stage { m, .. }
                | Step::Bind { m, .. } => (g + skew[m as usize]).max(1) as u32,
                _ => 0,
            });
            ops.push(Op { step, t });
            continue;
        }
        let roll = rng.below(100);
        let step = match roll {
            0..=13 => Step::Create { m: rng.member(), c: coll(&mut rng) },
            14..=31 => {
                Step::Write { m: rng.member(), c: coll(&mut rng), d: 1 + rng.below(3) as u8 }
            }
            32..=36 => {
                Step::Delete { m: rng.member(), c: coll(&mut rng), d: 1 + rng.below(3) as u8 }
            }
            37..=41 => Step::Index { m: rng.member(), c: coll(&mut rng), ix: rng.below(3) as u8 },
            42..=43 => {
                Step::DropIndex { m: rng.member(), c: coll(&mut rng), ix: rng.below(3) as u8 }
            }
            44..=53 => Step::Drop { m: rng.member(), c: coll(&mut rng) },
            54..=57 => Step::DropDb { m: rng.member() },
            58..=71 => {
                let (to, from) = rng.pair();
                Step::Pull { to, from }
            }
            72..=75 => {
                let (to, from) = rng.pair();
                Step::PullShort { to, from }
            }
            76..=81 => {
                let (to, from) = rng.pair();
                Step::Scoped { to, from, c: coll(&mut rng) }
            }
            82..=89 => {
                let (to, from) = rng.pair();
                Step::Whole { to, from }
            }
            90..=93 if purger_off && rng.below(2) == 0 => Step::Purge { m: rng.member() },
            90..=93 => Step::Restart { m: rng.member() },
            _ => {
                if track == Track::AgedOut && rng.below(2) == 0 {
                    Step::AgeOut { m: rng.member() }
                } else {
                    Step::Gc { m: rng.member() }
                }
            }
        };
        let t = match step {
            Step::Create { m, .. }
            | Step::Write { m, .. }
            | Step::Delete { m, .. }
            | Step::Index { m, .. }
            | Step::DropIndex { m, .. }
            | Step::Drop { m, .. }
            | Step::DropDb { m } => (g + skew[m as usize]).max(1) as u32,
            _ => 0,
        };
        ops.push(Op { step, t });
    }
    ops
}

// -- Tests ---------------------------------------------------------------------------------

#[test]
fn smoke_templates_have_fixed_identities() {
    let cluster = Cluster::new(base());
    let ids: Vec<_> = (0..3).map(|m| cluster.e(m).node_id()).collect();
    assert!(ids[0] < ids[1] && ids[1] < ids[2], "{ids:?}");
    for m in 0..3 {
        assert!(cluster.e(m).version_vector().unwrap().iter().next().is_none());
    }
}

// -- Named rows ------------------------------------------------------------------------------

use Step::*;

fn create(m: u8, c: u8, t: u32) -> Op {
    op(Create { m, c }, t)
}
fn write(m: u8, c: u8, d: u8, t: u32) -> Op {
    op(Write { m, c, d }, t)
}
fn drop_coll(m: u8, c: u8, t: u32) -> Op {
    op(Drop { m, c }, t)
}
fn drop_db(m: u8, t: u32) -> Op {
    op(DropDb { m }, t)
}
fn pull(to: u8, from: u8) -> Op {
    op(Pull { to, from }, 0)
}
fn pull_short(to: u8, from: u8) -> Op {
    op(PullShort { to, from }, 0)
}
fn whole(to: u8, from: u8) -> Op {
    op(Whole { to, from }, 0)
}
fn scoped(to: u8, from: u8, c: u8) -> Op {
    op(Scoped { to, from, c }, 0)
}
fn age_out(m: u8) -> Op {
    op(AgeOut { m }, 0)
}
fn retention(m: u8, t: u32) -> Op {
    op(Retention { m }, t)
}
fn rewind(m: u8, t: u32) -> Op {
    op(Rewind { m }, t)
}

/// A delivery of every member's news to every other, in the order `order` names
/// the pairs, by `how`.
fn deliver(how: fn(u8, u8) -> Op, order: &[(u8, u8)]) -> Vec<Op> {
    order.iter().map(|(to, from)| how(*to, *from)).collect()
}

/// What every member must hold at the end of a named row, beside convergence: the
/// documents of each named collection, or `None` for a collection that is absent.
type Expect = &'static [(u8, Option<&'static [i64]>)];

/// Run a named row on both quiescence routes, after each delivery variant, and fail
/// with every schedule that did not converge (or did not end as `expect` says).
fn row(name: &str, pre: &[Op], variants: &[(&str, Vec<Op>)], expect: Expect) {
    row_on(name, pre, variants, expect, &[Route::Entries, Route::Pages]);
}

/// [`row`] on the routes named. A row whose premise is a tombstone collected before
/// every member applied it (ADR-235's own) runs on pages only: past retention the entries
/// route answers `BeyondHorizon` by design (ADR-085), and a peer takes a whole page.
fn row_on(name: &str, pre: &[Op], variants: &[(&str, Vec<Op>)], expect: Expect, routes: &[Route]) {
    if census_takes(name, pre, variants, expect) {
        return;
    }
    let mut failed = Vec::new();
    for (variant, delivery) in variants {
        let mut ops = pre.to_vec();
        ops.extend(delivery.iter().copied());
        let mut outcomes = check_routes(&ops, routes);
        for outcome in &mut outcomes {
            expected_end(&ops, outcome, expect);
        }
        if failing(&outcomes) {
            failed.push(format!("--- {name} / {variant}\n{}", render(&ops, &outcomes)));
        } else if outcomes.iter().any(|o| !o.signature().is_empty()) {
            println!(
                "--- {name} / {variant}: pure entries needed the repair loop\n{}",
                render(&ops, &outcomes)
            );
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
}

/// [`row_strict`] for each of several schedules of one row.
fn row_strict_each(name: &str, variants: &[(&str, Vec<Op>)], expect: Expect) {
    for (variant, ops) in variants {
        row_strict(&format!("{name} / {variant}"), ops, expect);
    }
}

/// A schedule fails when the entries route as the loop runs it (with its repairs) or
/// the pages route fails; pure entries that the repair loop then converges are not a
/// failure of the route, only a note.
fn failing(outcomes: &[RouteOutcome]) -> bool {
    let strict =
        |o: &RouteOutcome| o.failures.iter().any(|f| f.category != Category::DocsAfterAgeOut);
    outcomes.iter().any(|o| o.route != Route::Entries && strict(o))
        || outcomes
            .iter()
            .any(|o| o.route == Route::Entries && o.signature().contains(&Category::Error))
}

/// Check `expect` against the route's report: every member's line names the documents
/// it holds per collection.
fn expected_end(ops: &[Op], outcome: &mut RouteOutcome, expect: Expect) {
    if expect.is_empty() {
        return;
    }
    // Re-run cheaply is not possible here; the report carries each member's state.
    for line in outcome
        .report
        .lines()
        .filter(|l| l.starts_with("  A:") || l.starts_with("  B:") || l.starts_with("  C:"))
    {
        for (c, docs) in expect {
            let name = NAMES[*c as usize];
            let section = line.split(" | ").find(|part| part.starts_with(&format!("{name}:")));
            match (docs, section) {
                (None, None) => {}
                (None, Some(_)) => outcome.failures.push(Failure {
                    category: Category::Collections,
                    detail: format!("expected {name} absent: {}", &line[..4]),
                }),
                (Some(_), None) => outcome.failures.push(Failure {
                    category: Category::Collections,
                    detail: format!("expected {name} present: {}", &line[..4]),
                }),
                (Some(want), Some(section)) => {
                    let held: Vec<i64> = section
                        .split("docs [")
                        .nth(1)
                        .and_then(|rest| rest.split(']').next())
                        .unwrap_or("")
                        .split_whitespace()
                        .filter_map(|d| d.split('@').next()?.parse().ok())
                        .collect();
                    if held != *want {
                        outcome.failures.push(Failure {
                            category: Category::Docs,
                            detail: format!(
                                "expected {name} to hold {want:?}{}: holds {held:?}",
                                &line[1..4]
                            ),
                        });
                    }
                }
            }
        }
    }
    let _ = ops;
}

/// Every pair, in two opposite orders.
const FORWARD: &[(u8, u8)] = &[(B, A), (A, B), (C, A), (C, B), (A, C), (B, C)];
const BACKWARD: &[(u8, u8)] = &[(A, B), (B, A), (C, B), (C, A), (B, C), (A, C)];

fn both_orders_both_routes() -> Vec<(&'static str, Vec<Op>)> {
    vec![
        ("forward by entries", deliver(pull, FORWARD)),
        ("backward by entries", deliver(pull, BACKWARD)),
        ("forward by whole pages", deliver(whole, FORWARD)),
        ("backward by whole pages", deliver(whole, BACKWARD)),
        ("forward by scoped pages", FORWARD.iter().map(|(t, f)| scoped(*t, *f, ORDERS)).collect()),
        (
            "backward by scoped pages",
            BACKWARD.iter().map(|(t, f)| scoped(*t, *f, ORDERS)).collect(),
        ),
    ]
}

/// The decision's own row: A creates at t136, writes, drops at t150; B, which saw
/// none of it, creates at t162 and writes.
#[test]
fn row_a_creates_drops_b_creates_after_by_a_collection_drop() {
    let pre = [
        create(A, ORDERS, 136),
        write(A, ORDERS, 1, 140),
        drop_coll(A, ORDERS, 150),
        create(B, ORDERS, 162),
        write(B, ORDERS, 2, 165),
    ];
    row("collection drop", &pre, &both_orders_both_routes(), &[(ORDERS, Some(&[2]))]);
}

#[test]
fn row_a_creates_drops_b_creates_after_by_a_database_drop() {
    let pre = [
        create(A, ORDERS, 136),
        write(A, ORDERS, 1, 140),
        drop_db(A, 150),
        create(B, ORDERS, 162),
        write(B, ORDERS, 2, 165),
    ];
    row("database drop", &pre, &both_orders_both_routes(), &[(ORDERS, Some(&[2]))]);
}

#[test]
fn row_three_creators_of_one_name() {
    let pre = [
        create(A, ORDERS, 136),
        create(B, ORDERS, 138),
        create(C, ORDERS, 140),
        write(A, ORDERS, 1, 142),
        write(B, ORDERS, 2, 144),
        write(C, ORDERS, 3, 146),
    ];
    row("three creators", &pre, &both_orders_both_routes(), &[(ORDERS, Some(&[1, 2, 3]))]);
}

#[test]
fn row_three_creators_of_one_name_in_one_millisecond() {
    let pre = [
        create(A, ORDERS, 136),
        create(B, ORDERS, 136),
        create(C, ORDERS, 136),
        write(A, ORDERS, 1, 137),
        write(B, ORDERS, 2, 137),
        write(C, ORDERS, 3, 137),
    ];
    row("three creators, one ms", &pre, &both_orders_both_routes(), &[(ORDERS, Some(&[1, 2, 3]))]);
}

#[test]
fn row_three_creators_with_a_drop_between() {
    let pre = [
        create(A, ORDERS, 136),
        write(A, ORDERS, 1, 140),
        drop_coll(A, ORDERS, 150),
        create(B, ORDERS, 162),
        write(B, ORDERS, 2, 165),
        create(C, ORDERS, 170),
        write(C, ORDERS, 3, 172),
    ];
    row(
        "three creators, drop between",
        &pre,
        &both_orders_both_routes(),
        &[(ORDERS, Some(&[2, 3]))],
    );
}

/// ADR-231's re-dated life beside a concurrent create: C holds A's life
/// and writes after A's drop without having seen it; B creates the name after the drop.
/// C learns the create first in one variant and the drop first in the other.
#[test]
fn row_a_re_dated_life_and_a_concurrent_create() {
    let pre = [
        create(A, ORDERS, 100),
        write(A, ORDERS, 1, 105),
        pull(C, A),
        drop_coll(A, ORDERS, 150),
        write(C, ORDERS, 5, 155),
        create(B, ORDERS, 162),
        write(B, ORDERS, 2, 165),
    ];
    let variants = vec![
        (
            "C learns the create first",
            vec![pull(C, B), pull(C, A), pull(B, C), pull(A, C), pull(B, A), pull(A, B)],
        ),
        (
            "C learns the drop first",
            vec![pull(C, A), pull(C, B), pull(B, A), pull(B, C), pull(A, B), pull(A, C)],
        ),
        (
            "C learns the create first, by pages",
            vec![whole(C, B), whole(C, A), whole(B, C), whole(A, C), whole(B, A), whole(A, B)],
        ),
        (
            "C learns the drop first, by pages",
            vec![whole(C, A), whole(C, B), whole(B, A), whole(B, C), whole(A, B), whole(A, C)],
        ),
        (
            "C by scoped pages",
            vec![
                scoped(C, B, ORDERS),
                scoped(C, A, ORDERS),
                scoped(B, C, ORDERS),
                scoped(A, C, ORDERS),
            ],
        ),
    ];
    row("re-dated + concurrent create", &pre, &variants, &[(ORDERS, Some(&[2, 5]))]);
}

/// A re-dated sender whose tombstone aged out. B keeps a
/// write made after A's drop, so its life is re-dated; A and B both age out (the
/// operator rule broken, ADR-235's own premise); C still holds the life before, with a
/// straggler of its own stamped before the drop, and takes a scoped page from B.
#[test]
fn row_a_re_dated_sender_whose_tombstone_aged_out() {
    let pre = [
        create(A, ORDERS, 100),
        write(A, ORDERS, 1, 105),
        pull(B, A),
        pull(C, A),
        write(C, ORDERS, 4, 148),
        drop_coll(A, ORDERS, 150),
        write(B, ORDERS, 3, 155),
        pull(B, A),
        create(A, ITEMS, 160),
        write(A, ITEMS, 1, 161),
        age_out(A),
        age_out(B),
    ];
    let variants = vec![
        ("C takes a scoped page from B", vec![scoped(C, B, ORDERS)]),
        ("C takes a whole page from B", vec![whole(C, B)]),
        ("C pulls from B", vec![pull(C, B)]),
    ];
    row_on("re-dated sender, aged out", &pre, &variants, &[(ORDERS, Some(&[3]))], &[Route::Pages]);
}

/// Two second lives after one drop: every member saw the drop, then B and C each make
/// a life of the name.
#[test]
fn row_two_second_lives_after_one_drop() {
    let pre = [
        create(A, ORDERS, 100),
        write(A, ORDERS, 1, 105),
        pull(B, A),
        pull(C, A),
        drop_coll(A, ORDERS, 150),
        pull(B, A),
        pull(C, A),
        create(B, ORDERS, 160),
        write(B, ORDERS, 2, 161),
        create(C, ORDERS, 165),
        write(C, ORDERS, 3, 166),
    ];
    row("two second lives", &pre, &both_orders_both_routes(), &[(ORDERS, Some(&[2, 3]))]);
}

/// Two second lives after one drop that only one of them saw (the other made its life
/// with no floor).
#[test]
fn row_two_second_lives_one_without_the_drop() {
    let pre = [
        create(A, ORDERS, 100),
        write(A, ORDERS, 1, 105),
        pull(B, A),
        drop_coll(A, ORDERS, 150),
        pull(B, A),
        create(B, ORDERS, 160),
        write(B, ORDERS, 2, 161),
        create(C, ORDERS, 165),
        write(C, ORDERS, 3, 166),
    ];
    row(
        "two second lives, one blind",
        &pre,
        &both_orders_both_routes(),
        &[(ORDERS, Some(&[2, 3]))],
    );
}

/// B holds its own life (162) and took a cut window
/// of A's that ends after A's create and write (so not the drop); C applied A's whole
/// window (the tombstone, no collection) and takes B's whole-database page.
#[test]
fn row_a_cut_window_then_a_whole_page_to_a_member_holding_the_drop() {
    let pre = [
        create(A, ORDERS, 136),
        write(A, ORDERS, 1, 140),
        drop_coll(A, ORDERS, 150),
        create(B, ORDERS, 162),
        write(B, ORDERS, 2, 165),
        pull_short(B, A),
        pull(C, A),
        whole(C, B),
    ];
    let variants = vec![
        ("then entries", deliver(pull, FORWARD)),
        ("then pages", deliver(whole, FORWARD)),
        ("nothing more", vec![]),
    ];
    row("cut window then whole page", &pre, &variants, &[(ORDERS, Some(&[2]))]);
}

/// A creation a page restores and its receiver's
/// clock does not follow (the sender's own coverage does not name it), then a local
/// drop on the receiver.
#[test]
fn row_a_local_drop_below_an_unwitnessed_creation() {
    let pre = [
        create(A, ORDERS, 300),
        write(A, ORDERS, 1, 301),
        scoped(B, A, ORDERS),
        scoped(C, B, ORDERS),
        drop_coll(C, ORDERS, 110),
    ];
    let variants =
        vec![("then entries", deliver(pull, FORWARD)), ("then pages", deliver(whole, FORWARD))];
    row("local drop below an unwitnessed creation", &pre, &variants, &[(ORDERS, None)]);
}

/// The ADR-235 case itself, through the model: the receiver holds life 1, the sender
/// dropped it and made life 2, and the sender's tombstone aged out (its life 2 held no
/// record yet, so retention could take it).
#[test]
fn row_the_adr_235_case_with_the_tombstone_aged_out() {
    let pre = parse(
        "A.create(orders)@100; A.write(orders/1)@105; B<-A entries; A.drop(orders)@150; \
         A.create(orders)@160; A.ageout; A.write(orders/2)@170",
    );
    let variants = vec![
        ("B takes a whole page", parse("B<-A whole")),
        ("B takes a scoped page", parse("B<-A scoped(orders)")),
        ("B pulls", parse("B<-A entries")),
    ];
    row_on("ADR-235", &pre, &variants, &[(ORDERS, Some(&[2]))], &[Route::Pages]);
}

/// A write made after a drop by a member that
/// had not heard of it reaches an entries-only third member in the same window as the
/// drop and before the recreation, finds the collection absent under a tombstone, and is
/// set aside as history (`judge_document`); the recreation then lands without it. Pure
/// entries leave it so; the count half's replay from `min(floor, created)` (ADR-231
/// item 7) brings it back, and pages never lose it.
#[test]
fn row_pr193b_a_write_after_a_drop_set_aside_before_the_recreation() {
    let pre = parse(
        "A.create(orders)@100; A.write(orders/1)@105; B<-A entries; C<-A entries; \
         A.drop(orders)@110; B.write(orders/5)@115; A.create(orders)@120; \
         A.write(orders/7)@125; A<-B entries; C<-A entries",
    );
    row("pr193b signature 1", &pre, &[("as found", vec![])], &[(ORDERS, Some(&[5, 7]))]);
}

/// A member pulls a drop and the
/// recreation in one window, then a bystander's entries, before its purger has run. The
/// window ends before the creation (ADR-189), nothing past it is witnessed, and the next
/// round brings the creation: the collection is late, not lost.
#[test]
fn row_pr193b_a_recreation_that_waits_for_the_purger() {
    let variants = vec![
        (
            "R by entries",
            parse(
                "A.create(orders)@100; A.write(orders/1)@105; B<-A entries; B.write(orders/2)@110; \
                 A.drop(orders)@115; A.create(orders)@120; A.write(orders/3)@125; purger off; \
                 C<-A entries; C<-B entries; C.purge",
            ),
        ),
        (
            "R by a whole page",
            parse(
                "A.create(orders)@100; A.write(orders/1)@105; B<-A whole; B.write(orders/2)@110; \
                 A.drop(orders)@115; A.create(orders)@120; A.write(orders/3)@125; purger off; \
                 C<-A entries; C<-B entries; C.purge",
            ),
        ),
    ];
    row("pr193b signature 2", &[], &variants, &[(ORDERS, Some(&[3]))]);
}

/// ADR-233's witness of a page's `created`: a member whose clock trails a creation it
/// restores by a page that vouches for it. Without the witness its clock stays at its own
/// time (here 110, the creation at 300) and its next write into the life is stamped
/// below the life (the report's vacuity gap: every other schedule moved the clock past
/// the creation by something else first, a document or a local step).
#[test]
fn row_a_page_moves_the_clock_past_the_creation_it_vouches_for() {
    let pre = parse("C.write(items/1)@110; A.create(orders)@300");
    let variants = vec![
        ("by a scoped page", parse("C<-A scoped(orders); C.write(orders/1)@120")),
        ("by a whole page", parse("C<-A whole; C.write(orders/1)@120")),
    ];
    row("clock past a vouched creation", &pre, &variants, &[(ORDERS, Some(&[1]))]);
}

/// ADR-233's witness of a carried drop: a whole page carrying a tombstone its sender's
/// coverage names, to a member whose clock trails it. Without the witness the member's
/// next local creation of the name is minted below the floor it takes from that
/// tombstone, and its creation and writes are history everywhere else.
#[test]
fn row_a_page_moves_the_clock_past_the_drop_it_vouches_for() {
    let pre = parse("C.write(items/1)@110; A.create(orders)@300; A.drop(orders)@310");
    let variants = vec![
        ("by a whole page", parse("C<-A whole; C.create(orders)@200; C.write(orders/1)@205")),
        ("by a scoped page", parse("C<-A scoped(orders); C.create(orders)@200")),
    ];
    row("clock past a vouched drop", &pre, &variants, &[]);
}

// -- The census a vacuity check compares -------------------------------------------------

/// A named schedule, with what its row expects at the end.
type Named = (String, Vec<Op>, Expect);

thread_local! {
    static CENSUS: std::cell::RefCell<Option<Vec<Named>>> =
        const { std::cell::RefCell::new(None) };
}

/// In a census, a row records its schedules instead of running them.
fn census_takes(name: &str, pre: &[Op], variants: &[(&str, Vec<Op>)], expect: Expect) -> bool {
    CENSUS.with(|c| match c.borrow_mut().as_mut() {
        Some(list) => {
            for (variant, delivery) in variants {
                let mut ops = pre.to_vec();
                ops.extend(delivery.iter().copied());
                list.push((format!("{name} / {variant}"), ops, expect));
            }
            true
        }
        None => false,
    })
}

/// Every named row's schedules, every finding's, generated seeds of both tracks and the
/// exhaustive depth: each schedule's strict signature on each route, one line each, into
/// `CONV_CENSUS`. A vacuity check runs it on the code as it is and on the code broken,
/// and diffs the two.
#[test]
#[ignore = "the vacuity census; see the convergence model test report"]
fn vacuity_census() {
    CENSUS.with(|c| *c.borrow_mut() = Some(Vec::new()));
    let named: [fn(); 38] = [
        finding_f7_an_index_created_and_dropped_after_a_drop_wedges_the_window,
        finding_f10_a_write_into_a_life_a_page_installed_over_an_unwitnessed_floor,
        finding_f7_seed_13739_wedges_without_a_visible_difference,
        finding_f7_seed_13739_without_the_write,
        known_residual_a_collections_own_drop_and_a_later_database_drop,
        finding_f16_a_delete_made_after_a_drop_is_kept_as_a_write_after_it_is,
        known_residual_two_drops_of_one_database_the_first_dropper_held_the_collection,
        finding_f14_an_expansion_of_a_database_drop_stayed_at_the_drop_it_was_made_under,
        finding_f12_a_page_refused_a_definition_its_drop_keeps,
        finding_f13_an_index_in_the_drops_hlc_was_kept_by_the_member_that_swept_it,
        finding_f11_a_local_creation_below_the_floor_it_takes_is_history_everywhere,
        row_a_page_moves_the_clock_past_the_creation_it_vouches_for,
        row_a_page_moves_the_clock_past_the_drop_it_vouches_for,
        finding_f10_a_local_drop_below_an_unwitnessed_creation_is_undone,
        row_pr193b_a_write_after_a_drop_set_aside_before_the_recreation,
        row_pr193b_a_recreation_that_waits_for_the_purger,
        row_a_creates_drops_b_creates_after_by_a_collection_drop,
        row_a_creates_drops_b_creates_after_by_a_database_drop,
        row_three_creators_of_one_name,
        row_three_creators_of_one_name_in_one_millisecond,
        row_three_creators_with_a_drop_between,
        row_a_re_dated_life_and_a_concurrent_create,
        row_a_re_dated_sender_whose_tombstone_aged_out,
        row_two_second_lives_after_one_drop,
        row_two_second_lives_one_without_the_drop,
        row_a_cut_window_then_a_whole_page_to_a_member_holding_the_drop,
        row_a_local_drop_below_an_unwitnessed_creation,
        row_the_adr_235_case_with_the_tombstone_aged_out,
        finding_f1_an_ignored_drop_from_a_page_records_no_tombstone,
        finding_f3_a_drop_and_a_creation_in_one_hlc,
        finding_f4_an_ignored_drop_is_not_relayed_and_the_relay_advertises_past_it,
        finding_f5_a_survivors_tombstone_is_recorded_on_one_path_only,
        finding_f6_a_definition_of_a_life_the_database_drop_buried_survives_in_a_newer_life,
        finding_f7_an_index_of_a_newer_life_that_arrives_before_the_life_is_lost,
        finding_f8_a_life_installed_from_a_page_takes_no_floor,
        row_a_relay_without_the_floor_after_the_drop_aged_out,
        finding_f9_a_burial_from_a_page_names_the_sender_as_the_drops_maker,
        the_enumeration_counts,
    ];
    for f in named {
        f();
    }
    let mut all: Vec<Named> = CENSUS.with(|c| c.borrow_mut().take()).expect("collected");
    let seeds = env_u64("CONV_SEEDS", 3000);
    for seed in 0..seeds {
        let len = 8 + (seed % 5) as usize;
        all.push((format!("seed {seed} Full"), generate(seed, len, Track::Full), &[]));
        if seed % 2 == 0 {
            all.push((format!("seed {seed} AgedOut"), generate(seed, len, Track::AgedOut), &[]));
        }
    }
    let alphabet: Vec<Step> = vec![
        Create { m: A, c: ORDERS },
        Create { m: B, c: ORDERS },
        Write { m: A, c: ORDERS, d: 1 },
        Write { m: B, c: ORDERS, d: 2 },
        Drop { m: A, c: ORDERS },
        DropDb { m: B },
        Pull { to: B, from: A },
        Pull { to: A, from: B },
        PullShort { to: B, from: A },
        Whole { to: C, from: B },
        Scoped { to: C, from: A, c: ORDERS },
        Restart { m: B },
    ];
    for (i, ops) in enumerate(&alphabet, env_u64("CONV_DEPTH", 4) as usize).into_iter().enumerate()
    {
        all.push((format!("exhaustive #{i}"), ops, &[]));
    }
    let threads =
        env_u64("CONV_THREADS", std::thread::available_parallelism().map_or(4, |n| n.get() as u64))
            as usize;
    let next = std::sync::atomic::AtomicUsize::new(0);
    let lines: Vec<std::sync::Mutex<Vec<String>>> =
        all.iter().map(|_| std::sync::Mutex::new(Vec::new())).collect();
    std::thread::scope(|scope| {
        for _ in 0..threads.max(1) {
            scope.spawn(|| {
                loop {
                    let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let Some((id, ops, expect)) = all.get(i) else { break };
                    let mut outcomes = check(ops);
                    for outcome in &mut outcomes {
                        expected_end(ops, outcome, expect);
                        let strict: BTreeSet<Category> = outcome
                            .failures
                            .iter()
                            .map(|f| f.category)
                            .filter(|c| *c != Category::DocsAfterAgeOut)
                            .collect();
                        lines[i]
                            .lock()
                            .unwrap()
                            .push(format!("{id}\t{:?}\t{:?}", outcome.route, strict));
                    }
                }
            });
        }
    });
    let mut out: Vec<String> = lines.into_iter().flat_map(|l| l.into_inner().unwrap()).collect();
    out.sort();
    let failing = out.iter().filter(|l| !l.ends_with("{}")).count();
    let text = out.join("\n");
    println!("census: {} schedules, {} route runs, {failing} failing", all.len(), out.len());
    if let Ok(path) = std::env::var("CONV_CENSUS") {
        std::fs::write(path, text + "\n").unwrap();
    }
}

// -- Findings, one minimal schedule each (see the report) ---------------------------------

/// A finding's schedule, on every route: it must converge (and end as `expect` says).
fn finding(name: &str, schedule: &str, expect: Expect) {
    row(name, &parse(schedule), &[("as found", vec![])], expect);
}

/// F1. A page's drop that the receiver ignores (its life is newer) records no tombstone,
/// where the same drop by entries does.
#[test]
fn finding_f1_an_ignored_drop_from_a_page_records_no_tombstone() {
    finding(
        "F1",
        "B.create(orders)@100; B.drop(orders)@130; C.create(orders)@200; C<-B whole",
        &[(ORDERS, Some(&[]))],
    );
}

/// F3. A drop and another member's creation of the name in one `Hlc`: the creation's
/// stamp sorts above the drop's, so a member that has the drop first created the life;
/// the member that made the creation took the drop as aimed at its life (`Hlc`, not
/// `Stamp`) and buried it, and a write into the life then never reached that member.
/// ADR-236: a tie in one `Hlc` is the drop's on every route, so the creation is
/// history everywhere, nobody holds the life, and the write finds no collection.
#[test]
fn finding_f3_a_drop_and_a_creation_in_one_hlc() {
    finding(
        "F3",
        "B.create(orders)@110; C.create(orders)@190; B.drop(orders)@190; A<-B entries; \
         A<-C entries; A.write(orders/1)@300",
        &[(ORDERS, None)],
    );
}

/// F4. A drop a member ignores (its life is newer) is not appended to its oplog, and the
/// member then relays the dropper's later entries: a peer that pulls the relay takes its
/// vector and is never served the drop by anyone. Here the peer made its own life after
/// the drop, so the count repair's replay from `min(floor, created)` starts above the drop
/// too, and the document of the life the drop ended stays on it for good.
#[test]
fn finding_f4_an_ignored_drop_is_not_relayed_and_the_relay_advertises_past_it() {
    finding(
        "F4",
        "C.create(orders)@110; C.write(orders/1)@140; C.drop(orders)@150; \
         C.create(orders)@170; B.create(orders)@190",
        &[(ORDERS, Some(&[]))],
    );
}

/// F5. A database's drop gives the collection it spares a tombstone at its stamp; a
/// member that creates the same life after holding the drop floors it and records none.
#[test]
fn finding_f5_a_survivors_tombstone_is_recorded_on_one_path_only() {
    finding(
        "F5",
        "C.create(orders)@90; C.dropdb@150; A.create(items)@220",
        &[(ITEMS, Some(&[])), (ORDERS, None)],
    );
}

/// F6. A definition made in a life its database's drop covers (created before the drop,
/// the index after it) is buried with that life where the life stood, and kept by a
/// member that already held a newer life of the name, which takes it as written after the
/// drop. A document made the same way converges only because the count repair replays it
/// back; nothing replays a definition.
#[test]
fn finding_f6_a_definition_of_a_life_the_database_drop_buried_survives_in_a_newer_life() {
    let variants = vec![
        // An index alone: nothing makes the count repair replay it.
        (
            "an index",
            parse(
                "A.create(orders)@110; C<-A scoped(orders); A.dropdb@140; \
                 C.index(orders,k_1:asc)@170; A.create(orders)@175",
            ),
        ),
        // Two members write one document, the later stamp into the life the database's
        // drop covers: its writer buries it with that life and then takes the earlier
        // write; the others keep the later one. The counts agree, so nothing repairs it.
        (
            "two writes of one document",
            parse(
                "A.create(orders)@110; A.write(orders/3)@120; A.dropdb@130; B.create(orders)@160; \
                 C<-A entries(cut at 2); B.write(orders/3)@210; C.write(orders/3)@210",
            ),
        ),
        // With a document: the entries route replays both back, the pages route buries
        // both.
        (
            "an index and a document",
            parse(
                "B.create(orders)@110; A<-B entries; A.dropdb@160; B.index(orders,k_1:asc)@190; \
                 B.write(orders/1)@191; C.create(orders)@220",
            ),
        ),
    ];
    row("F6", &[], &variants, &[]);
}

/// F7. A `CreateIndex` for a collection the receiver dropped, stamped after the drop (so
/// of a newer life whose creation the receiver has not had yet), is skipped as gone and
/// witnessed: the index never reaches that member.
#[test]
fn finding_f7_an_index_of_a_newer_life_that_arrives_before_the_life_is_lost() {
    finding(
        "F7",
        "A.create(orders)@110; A.drop(orders)@130; C<-A entries; A.create(orders)@160; \
         B<-A scoped(orders); B.index(orders,j_1:asc)@200; C<-B entries",
        &[(ORDERS, Some(&[]))],
    );
}

/// F8 (#193 MAJOR-1, being fixed). A member that installs a life from a page takes no
/// incarnation floor from it:
/// ADR-235 puts the sender's floor on the page and only a standing life's burial reads
/// it. With F1, a whole page from a member whose life ignored the drop carries neither
/// the tombstone nor a floor the receiver keeps, and its coverage hides the drop's entry.
#[test]
fn finding_f8_a_life_installed_from_a_page_takes_no_floor() {
    finding(
        "F8",
        "B.create(orders)@100; B.drop(orders)@110; A.create(orders)@190; A<-B whole",
        &[(ORDERS, Some(&[]))],
    );
}

/// The aged-out shape of F8: the drop's maker aged out its tombstone, a relay took the
/// new life by a page (no floor), and a member holding the life before takes the relay's
/// page. Past retention by design (ADR-085), so pages only: there, the maker's own page
/// still carries the floor and ends the life before everywhere.
#[test]
fn row_a_relay_without_the_floor_after_the_drop_aged_out() {
    let pre = parse(
        "A.create(orders)@100; A.write(orders/1)@105; B<-A entries; B.write(orders/3)@140; \
         A.drop(orders)@150; A.create(orders)@160; A.ageout; C<-A whole; B<-C whole; \
         C.write(orders/2)@170",
    );
    row_on(
        "aged-out relay",
        &pre,
        &[("as found", vec![])],
        &[(ORDERS, Some(&[2]))],
        &[Route::Pages],
    );
}

/// A later-life stop past retention (ADR-236 item 4): B collects C's drop of `orders` before A
/// hears it and grants A the coverage of it, so A, holding the life with an index made after
/// the drop, never hears the drop, and C stops at the index on every pull while it holds the
/// drop's tombstone. C's own retention pass collects that tombstone at the same age, and the
/// stop then clears: the index's life arrives with the scoped page, as for a collection C has
/// no record of. Generated AgedOut seed 6883 as found, and a shape that reaches the stop by
/// entries alone; both converge on every route once every member has collected.
#[test]
fn row_a_later_life_stop_past_retention_clears_once_every_member_collects() {
    let variants = [
        (
            "seed 6883",
            parse(
                "purger off; A.create(orders)@90; C.create(orders)@120; \
                 B.dropindex(orders,j_1)@110; C.drop(orders)@140; B.create(orders)@130; \
                 B<-C entries; A.index(orders,k_1:asc)@150; C.gc; B.ageout; B.ageout; \
                 B<-A entries",
            ),
        ),
        (
            "by entries alone",
            parse(
                "A.create(orders)@90; C.create(orders)@120; B.create(orders)@130; \
                 C<-B entries; C.drop(orders)@140; B<-C entries; A.index(orders,k_1:asc)@150; \
                 B.ageout; B<-A entries; A<-B whole",
            ),
        ),
    ];
    if census_takes("a stop past retention", &[], &variants, &[(ORDERS, Some(&[]))]) {
        return;
    }
    for (variant, ops) in &variants {
        let mut outcomes = check(ops);
        for outcome in &mut outcomes {
            expected_end(ops, outcome, &[(ORDERS, Some(&[]))]);
        }
        assert!(
            outcomes.iter().all(|o| o.failures.is_empty()),
            "{variant}: every route converges, the pure entries one included\n{}",
            render(ops, &outcomes)
        );
    }
}

/// F9. The tombstone ADR-235 records for the drop a page's floor stands for is stamped
/// with the page's sender, not the drop's maker; when the real drop never arrives (its
/// coverage came with a page), the two members name one drop by two stamps.
#[test]
fn finding_f9_a_burial_from_a_page_names_the_sender_as_the_drops_maker() {
    finding(
        "F9",
        "C.create(orders)@110; A<-C entries; C.drop(orders)@140; B.create(orders)@150; B<-C whole",
        &[(ORDERS, Some(&[]))],
    );
}

/// F10. A local drop is minted at the member's clock, not above the life it buries: a
/// creation a page stored and did not witness (the sender's own coverage does not name it,
/// ADR-233's deliberate trade) leaves the clock below it, the drop is stamped before the
/// creation, every other member takes it as aimed at a life already over, and the
/// acknowledged drop is undone everywhere, the dropping member included.
#[test]
fn finding_f10_a_local_drop_below_an_unwitnessed_creation_is_undone() {
    finding(
        "F10",
        "A.create(orders)@300; B<-A scoped(orders); C<-B scoped(orders); C.drop(orders)@110",
        &[(ORDERS, None)],
    );
}

/// F11 (found while closing the vacuity gap of ADR-233's witnesses). A scoped page from a
/// relay carries the drop of the collection it no longer holds, a stamp the relay's own
/// coverage does not name: recorded, not witnessed. A local creation of the name then took
/// its floor from that tombstone and was minted at the member's clock, below it: the
/// creation and every write into the life were history on every other member.
#[test]
fn finding_f11_a_local_creation_below_the_floor_it_takes_is_history_everywhere() {
    finding(
        "F11",
        "A.create(orders)@300; A.drop(orders)@310; B<-A scoped(orders); C<-B scoped(orders); \
         C.create(orders)@200; C.write(orders/1)@205",
        &[(ORDERS, Some(&[1]))],
    );
}

/// F12 (found by the generated run once the first findings were fixed). A whole page of a
/// life the receiver's floor says has ended carried an index stamped after that drop, which
/// the drop keeps (ADR-231, extended): the page refused every definition of the life
/// wholesale, and granted the coverage of the index's entry with it, so the receiver never
/// held the index its sender kept. A page now judges each definition by its stamp against
/// the floor, as the entries route does.
#[test]
fn finding_f12_a_page_refused_a_definition_its_drop_keeps() {
    finding(
        "F12",
        "A.create(orders)@110; C<-A whole; B<-A entries; A.drop(orders)@140; \
         C.drop(orders)@130; B.index(orders,k_1:desc)@170; B<-C whole; A.create(orders)@210",
        &[(ORDERS, Some(&[]))],
    );
}

/// F13 (found by the generated run). An index created in a drop's own `Hlc` by a node
/// above the dropper's: the member holding it swept it as the drop's (`Hlc`, not strict)
/// and then declined to drop it (the replicated `DropIndex`'s `Stamp` rule), while every
/// other member refused it by its floor. A tie is the drop's on every path.
#[test]
fn finding_f13_an_index_in_the_drops_hlc_was_kept_by_the_member_that_swept_it() {
    finding(
        "F13",
        "C.create(orders)@120; A.create(orders)@110; B<-A whole; C.index(orders,k_1:asc)@170; \
         B.drop(orders)@170; A.index(orders,j_1:asc)@180; C<-A whole",
        &[(ORDERS, Some(&[]))],
    );
}

/// F14 (found by the generated run). Two members drop one database in the same
/// millisecond and a third had created a collection of it: each member gave the collection
/// a tombstone at whichever of the two drops it held when it met the collection (the
/// creation refused, or the life buried by the sweep), and kept it when the other, higher
/// one arrived. An expansion follows the database's tombstone up.
#[test]
fn finding_f14_an_expansion_of_a_database_drop_stayed_at_the_drop_it_was_made_under() {
    finding(
        "F14",
        "B.create(orders)@130; C<-B scoped(orders); B.dropdb@210; C.dropdb@210; \
         A.create(items)@210",
        &[(ORDERS, None), (ITEMS, None)],
    );
}

/// F16 (the young-stamp model test's YS1). A drop reached a member whose
/// life held, after the drop, only a delete it had made: the sweep's last commit buried the
/// life as left with nothing live, and the purge removed the delete, a write after the drop.
/// The member then took a newer life of the name and held no record of the delete, so a
/// scoped page from a member not yet past it wrote the document back. A delete after the
/// drop is kept as a live write is: the life is re-dated and keeps the tombstone.
#[test]
fn finding_f16_a_delete_made_after_a_drop_is_kept_as_a_write_after_it_is() {
    finding(
        "F16",
        "C.create(orders)@100; A<-C entries; B<-C entries; B.drop(orders)@142; \
         B.create(orders)@145; C.write(orders/1)@148; A<-C entries; A.delete(orders/1)@154; \
         A<-B entries",
        &[(ORDERS, Some(&[]))],
    );
}

/// A rewind after a retention pass (ADR-243). B drops `items`; B's retention pass collects its
/// own drop entry before A or C has taken it (they are past the oplog window and within the
/// tombstone window); B rewinds to a moment after the pass, discarding nothing; A, which never
/// heard of the drop, writes into `items`. B's drop reaches A and C only by a whole-database
/// page, given to a peer that lacks a collected entry (ADR-036, ADR-097), and A keeps its
/// writes made after the drop (ADR-236). The control variant is the same schedule without the
/// rewind.
#[test]
fn row_a_rewind_after_retention_keeps_the_members_collected_drop() {
    let pre = [
        create(A, ORDERS, 100),
        create(A, ITEMS, 110),
        write(A, ORDERS, 1, 120),
        pull(B, A),
        pull(C, A),
        drop_coll(B, ITEMS, 170),
        write(C, ORDERS, 0, 190),
        pull(B, C),
        retention(B, 1730),
    ];
    let after = [write(A, ITEMS, 5, 1800), write(A, ITEMS, 6, 1801)];
    let mut rewound = vec![rewind(B, 1757)];
    rewound.extend(after);
    row(
        "a rewind after retention",
        &pre,
        &[("rewound after the pass", rewound), ("control: not rewound", after.to_vec())],
        &[(ORDERS, Some(&[0, 1])), (ITEMS, Some(&[5, 6]))],
    );
}

/// Every route, pure entries included (no repair loop), converges and ends as `expect`.
fn row_strict(name: &str, ops: &[Op], expect: Expect) {
    let mut outcomes = check_routes(ops, &[Route::Entries, Route::Pages]);
    let mut bad = Vec::new();
    for outcome in &mut outcomes {
        expected_end(ops, outcome, expect);
        let failures: Vec<String> = outcome
            .failures
            .iter()
            .filter(|f| f.category != Category::DocsAfterAgeOut)
            .map(|f| format!("{:?}: {}", f.category, f.detail))
            .collect();
        if !failures.is_empty() {
            bad.push(format!("{:?}: {failures:?}\n{}", outcome.route, outcome.report));
        }
    }
    assert!(bad.is_empty(), "{name}:\n{}", bad.join("\n"));
}

/// The bound counts a document put back to a delete (ADR-243). B deletes `orders/1` at t120;
/// C's t150 write of it loses on B to B's own t300 write. The rewind to t200 puts the document
/// back to B's t120 delete, and B's coverage of C comes down to that restored entry, so B asks
/// for C's write again and takes it over the restored tombstone. Every route, pure entries
/// included.
#[test]
fn row_a_rewind_that_restores_a_document_to_a_delete_asks_again_for_a_loser_it_judged() {
    let ops = parse(
        "A.create(orders)@100; A.write(orders/1)@110; B<-A entries; C<-A entries; \
         B.delete(orders/1)@120; C.write(orders/1)@150; B.write(orders/1)@300; B<-C entries; \
         A<-C entries; B.rewind@200",
    );
    row_strict("a document put back to a delete", &ops, &[(ORDERS, Some(&[1]))]);
}

/// The bound never counts an entry held as state as kept (ADR-243, ADR-160). C's t150 write of
/// `orders/1` loses on B to B's own t300 write; C's t160 and t170 rows reach B by a scoped page
/// and are held above B's coverage of C. The rewind puts `orders/1` back to A's t110 entry;
/// counted as kept, the held rows would keep B's coverage of C over the t150 write, and B would
/// never ask for it again. Every route, pure entries included.
#[test]
fn row_a_rewind_never_counts_an_entry_held_as_state_as_kept() {
    let pre = "A.create(orders)@100; A.write(orders/1)@110; B<-A entries; C<-A entries; \
               C.write(orders/1)@150; B.write(orders/1)@300; B<-C entries; C.write(orders/2)@160; \
               C.write(orders/3)@170; B<-C scoped(orders); A<-C entries";
    let mut cluster = Cluster::new(base());
    cluster.run(&parse(pre)).expect("the schedule runs");
    assert!(
        cluster.e(B as usize).held_marks().expect("marks") > 0,
        "premise: B holds C's later rows as state"
    );
    row_strict(
        "an entry held as state",
        &parse(&format!("{pre}; B.rewind@200")),
        &[(ORDERS, Some(&[1, 2, 3]))],
    );
}

/// A rewind that restores a document to an entry that arrived after a retention pass, stamped
/// below what the pass collected. B drops `items` at t170; A's t190 write is B's newest entry,
/// so B's retention pass collects B's own drop and keeps A's write. C, cut off until then,
/// wrote `orders/5` at t120; B takes it after the pass, below its horizon, and writes the
/// document at t1800, above the target. The rewind restores `orders/5` to C's t120 entry and
/// keeps no entry of B's own origin, so bounded by the restored entry alone B's coverage of its
/// own origin would fall below its collected drop, and no peer would be told it lacks it: the
/// bound is also never below what retention collected of the origin (ADR-243). A then writes
/// into `items`, never having heard of the drop.
#[test]
fn row_a_rewind_that_restores_a_late_entry_keeps_the_coverage_of_what_retention_collected() {
    let ops = parse(
        "A.create(orders)@100; A.create(items)@110; B<-A entries; C<-A entries; \
         B.drop(items)@170; A.write(orders/0)@190; B<-A entries; C.write(orders/5)@120; \
         B.retention@1730; B<-C entries; B.write(orders/5)@1800; B.rewind@1757; \
         A.write(items/5)@1850; A.write(items/6)@1851",
    );
    row(
        "a late restored entry and a collected drop",
        &[],
        &[("as found", ops)],
        &[(ORDERS, Some(&[0, 5])), (ITEMS, Some(&[5, 6]))],
    );
}

/// A rewind that restores a document asks again for a write it judged against the write it
/// discarded (ADR-243). B holds A's `orders/1` at t110; C's t150 write of it reaches B only
/// after B's own t300 write, so B witnesses it without an append, having lost last-writer-wins.
/// The rewind to t200 discards t300 and puts the document back to t110; bounded by that
/// restored entry, B's coverage of C no longer names t150, B asks for it again and takes it.
/// Every member ends with `1@t150.1C`, whether B alone is rewound or every member is (A's own
/// write at t300 in the second schedule).
#[test]
fn row_a_rewind_that_restores_a_document_asks_again_for_a_loser_it_judged() {
    let alone = parse(
        "A.create(orders)@100; A.write(orders/1)@110; B<-A entries; C<-A entries; \
         C.write(orders/1)@150; B.write(orders/1)@300; B<-C entries; A<-C entries; B.rewind@200",
    );
    let every = parse(
        "A.create(orders)@100; A.write(orders/1)@110; B<-A entries; C<-A entries; \
         C.write(orders/1)@150; A.write(orders/1)@300; B<-A entries; B<-C entries; \
         A.rewind@200; B.rewind@200; C.rewind@200",
    );
    row(
        "a restored document and a loser",
        &[],
        &[("B alone rewound past its own write", alone), ("every member rewound", every)],
        &[(ORDERS, Some(&[1]))],
    );
}

/// The same through a whole-database grant: B's coverage of C's t150 write comes from a page
/// whose document A had already superseded at t300. The rewind puts B's document back to the
/// t110 entry it restores, and B asks for C's write again.
#[test]
fn row_a_rewind_that_restores_a_document_asks_again_for_a_granted_write() {
    let pre = parse(
        "A.create(orders)@100; A.write(orders/1)@110; B<-A entries; C<-A entries; \
         C.write(orders/1)@150; A<-C entries; A.write(orders/1)@300; B<-A whole",
    );
    row(
        "a restored document and a grant",
        &pre,
        &[
            ("every member rewound", parse("A.rewind@200; B.rewind@200; C.rewind@200")),
            ("B alone rewound", parse("B.rewind@200")),
        ],
        &[(ORDERS, Some(&[1]))],
    );
}

/// A loser above the target: lowered to the target, B asks for it again.
#[test]
fn row_a_rewind_lowers_a_loser_above_the_target() {
    let pre = parse(
        "A.create(orders)@100; A.write(orders/1)@110; B<-A entries; C<-A entries; \
         C.write(orders/1)@250; B.write(orders/1)@300; B<-C entries; A<-C entries",
    );
    row(
        "a loser above the target",
        &pre,
        &[("B rewound", parse("B.rewind@200"))],
        &[(ORDERS, Some(&[1]))],
    );
}

/// A re-fetch after a rewind never brings back a deleted document (ADR-085's class, under the
/// operator rule `tombstone_retention_secs >= oplog_retention_secs`). C's t120 insert of
/// `orders/1` loses on B to B's own t125 write, and B deletes the document at t130; B's t300
/// write of `orders/3` is above the target, so the rewind restores `orders/3`.
/// - Restored to A's t105 entry, below C's insert: B's coverage of C comes down to t105, B is
///   served the insert again, and it loses to the tombstone, which retention has not collected.
/// - Restored to A's t140 entry, after a retention pass that collected the delete's entry (its
///   tombstone stays): every entry the rewind keeps or restores is above what retention
///   collected, so above the delete and the insert before it, and the insert is not asked for.
///
/// No member holds `orders/1` in either.
#[test]
fn row_a_refetch_after_a_rewind_does_not_resurrect_a_deleted_document() {
    let below = parse(
        "A.create(orders)@100; A.write(orders/3)@105; B<-A entries; C<-A entries; \
         B.write(orders/1)@125; C.write(orders/1)@120; B<-C entries; B.delete(orders/1)@130; \
         B.write(orders/3)@300; B.rewind@200",
    );
    let collected = parse(
        "A.create(orders)@100; B<-A entries; C<-A entries; B.write(orders/1)@125; \
         C.write(orders/1)@120; B<-C entries; B.delete(orders/1)@130; A.write(orders/3)@140; \
         B<-A entries; B.write(orders/3)@300; B.retention@1135; B.rewind@200",
    );
    row(
        "a re-fetch after a rewind",
        &[],
        &[("restored below the insert", below), ("the delete's entry collected", collected)],
        &[(ORDERS, Some(&[3]))],
    );
}

/// The stamp `orders/1` is held at on member `m`, as the model prints it.
fn held_one(cluster: &Cluster, m: u8) -> String {
    let (observed, _) = cluster.observe(m as usize).expect("observe");
    let coll = observed.collections.get(NAMES[ORDERS as usize]).expect("orders is held");
    let (stamp, _) = coll.documents.get(&1).expect("orders/1 is held");
    cluster.stamp(*stamp)
}

/// The schedule of the two rows below, up to the rewind: C's t150 write of `orders/1` loses on
/// B to B's own t300 write, and C's t180 write of `orders/2` is appended.
const JUDGED_BELOW_A_KEPT_ENTRY: &str = "A.create(orders)@100; A.write(orders/1)@110; B<-A entries; C<-A entries; \
     C.write(orders/1)@150; C.write(orders/2)@180; B.write(orders/1)@300; B<-C entries; \
     A<-C entries";

/// A rewind that restores a document, where the member also keeps a later entry of the origin
/// whose write it judged. B's log keeps C's t150 write, marked as never applied (ADR-275), and
/// B took no whole pull and ran no retention, so the rewind's fold reads it: at the target the
/// cluster held `1@t150.1C`, and B puts that back. The members then agree with no document
/// repair: the residual the row below pins does not arise.
#[test]
fn a_restored_document_below_a_kept_entry_of_the_judged_origin_restores_the_kept_write() {
    let ops = parse(&format!("{JUDGED_BELOW_A_KEPT_ENTRY}; B.rewind@200"));
    let mut cluster = Cluster::new(base());
    cluster.run(&ops).expect("the schedule runs");
    assert_eq!(held_one(&cluster, B), "t150.1C", "CLAIM: B restores C's kept write");
    let settled = settle(&mut cluster, Route::Repaired);
    assert!(settled.failures.is_empty(), "CLAIM: nothing is left behind: {:?}", settled.failures);
    assert_eq!(
        [held_one(&cluster, A), held_one(&cluster, B), held_one(&cluster, C)],
        ["t150.1C", "t150.1C", "t150.1C"],
        "CLAIM: every member holds C's write"
    );
}

/// The same, where B's log no longer holds C's t150 write (taken out by hand, as retention
/// takes an entry, before the rewind; the vectors are left as they were, so B still covers
/// it). The rewind puts `orders/1` back to A's t110 entry, but B's coverage of C cannot come
/// below the t180 entry it keeps (invariant I), so no pull sends C's t150 write again: the
/// entries and repaired routes end with B holding `1@t110.1A` against `1@t150.1C` on A and C
/// (ADR-243's limit). The cut digest finds the difference, and the document repair (a
/// `Converge` pull of the collection, as the transport runs one for a confirmed digest
/// finding, ADR-237) takes C's row: one pull writes it, and a second writes nothing.
#[test]
fn a_restored_document_below_a_kept_entry_of_the_judged_origin_is_healed_by_the_document_repair() {
    let mut cluster = Cluster::new(base());
    cluster.run(&parse(JUDGED_BELOW_A_KEPT_ENTRY)).expect("the schedule runs");
    let judged = {
        let c = cluster.e(C as usize);
        let coll = c.get_collection(DB, NAMES[ORDERS as usize]).unwrap();
        crate::docs::record_stamp(c, &coll, &DocId::Int64(1)).unwrap().expect("C holds its write")
    };
    assert_eq!(cluster.stamp(judged), "t150.1C", "premise: C's write");
    assert!(
        cluster.e(B as usize).has_oplog_entry(&judged).unwrap(),
        "premise: B's log keeps C's write"
    );
    cluster.e(B as usize).collect_oplog_entry_for_test(&judged);
    assert!(
        !cluster.e(B as usize).has_oplog_entry(&judged).unwrap(),
        "premise: and no longer holds it"
    );
    cluster.run(&parse("B.rewind@200")).expect("the rewind runs");
    let settled = settle(&mut cluster, Route::Repaired);
    assert!(
        settled.failures.iter().any(|f| f.category == Category::Docs),
        "premise: the routes leave B behind: {:?}",
        settled.failures
    );
    let orders = CollectionId::derive(DB, NAMES[ORDERS as usize]);
    assert_eq!(held_one(&cluster, B), "t110.1A", "premise: B holds the restored entry");
    assert_eq!(
        (held_one(&cluster, A), held_one(&cluster, C)),
        ("t150.1C".into(), "t150.1C".into())
    );
    let budget = crate::ScanBudget::default();
    let (requester, answerer) = (cluster.e(B as usize), cluster.e(C as usize));
    let plan = requester
        .digest_plan(
            &answerer.witnessed_vector().unwrap(),
            None,
            &std::collections::BTreeSet::new(),
            budget,
        )
        .expect("a plan");
    let reply = answerer.digest_answer(&plan.ask, budget).unwrap().expect("an answer");
    let verdicts = requester.digest_compare(&plan, &reply, budget).unwrap();
    assert!(
        verdicts
            .iter()
            .any(|v| matches!(v.outcome, crate::DigestOutcome::Compared { equal: false, .. })),
        "the cut digest finds it: {verdicts:?}"
    );
    let pull = |cluster: &Cluster| {
        let (to, from) = (cluster.e(B as usize), cluster.e(C as usize));
        let mut progress =
            SnapshotProgress::of_collection_converging(orders, kimmy_core::VersionVector::new());
        let mut applied = 0;
        let mut pages_applied = 0;
        while !progress.is_complete() {
            let page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
            let page_applied = crate::test_pull::counted(
                &mut pages_applied,
                8,
                to.apply_snapshot_page(from.node_id(), &mut progress, &page).unwrap(),
            );
            assert!(
                page_applied.clock_refused.is_none(),
                "a page refused until due by the clock bound never completes: {page_applied:?}"
            );
            applied += page_applied.applied;
        }
        applied
    };
    assert_eq!(pull(&cluster), 1, "the repair writes C's row");
    assert_eq!(held_one(&cluster, B), "t150.1C");
    assert_eq!(pull(&cluster), 0, "a second repair writes nothing: no loop");
}

/// The insert a rewind removes was judged against a write at or below the target. C inserts
/// `orders/1` at t150; B takes an insert of it stamped t300 first (its own, or A's), and C's
/// loses last-writer-wins there, witnessed without an append. B's oplog holds no entry of the
/// document at or below the target t200, so the rewind removes it. C's t150 write is at or below
/// the target and is kept, so every member ends holding it: whether B alone is rewound, or every
/// member is (A and B remove the document, C keeps its own), or every member is after A's t300
/// insert reached C as well (C puts its own t150 entry back). By pure entries too: B and A ask
/// again for C's write (ADR-246).
#[test]
fn row_a_rewind_that_removes_a_document_keeps_a_judged_write_at_or_below_the_target() {
    let alone = parse(
        "A.create(orders)@100; B<-A entries; C<-A entries; C.write(orders/1)@150; \
         B.write(orders/1)@300; B<-C entries; A<-C entries; B.rewind@200",
    );
    let every = parse(
        "A.create(orders)@100; B<-A entries; C<-A entries; C.write(orders/1)@150; \
         A.write(orders/1)@300; B<-A entries; B<-C entries; A.rewind@200; B.rewind@200; \
         C.rewind@200",
    );
    let every_c_lost = parse(
        "A.create(orders)@100; B<-A entries; C<-A entries; C.write(orders/1)@150; \
         A.write(orders/1)@300; B<-A entries; C<-A entries; B<-C entries; A<-C entries; \
         A.rewind@200; B.rewind@200; C.rewind@200",
    );
    row_strict_each(
        "a removal and a judged write",
        &[
            ("B alone rewound past its own insert", alone),
            ("every member rewound", every),
            ("every member rewound, C's write lost on C too", every_c_lost),
        ],
        &[(ORDERS, Some(&[1]))],
    );
}

/// The same schedules, and then a rewound member writes again. Whatever the removal leaves on
/// a rewound member must not delete C's kept t150 write on the members that hold it, once that
/// member's coverage moves past it.
#[test]
fn row_a_rewind_that_removes_a_document_deletes_no_kept_write_once_the_member_writes_again() {
    let alone = "A.create(orders)@100; B<-A entries; C<-A entries; C.write(orders/1)@150; \
                 B.write(orders/1)@300; B<-C entries; A<-C entries; B.rewind@200";
    let every = "A.create(orders)@100; B<-A entries; C<-A entries; C.write(orders/1)@150; \
                 A.write(orders/1)@300; B<-A entries; B<-C entries; A.rewind@200; B.rewind@200; \
                 C.rewind@200";
    row_strict_each(
        "a removal, a judged write, and a later write",
        &[
            ("B alone rewound, then B writes", parse(&format!("{alone}; B.write(orders/2)@400"))),
            (
                "every member rewound, then B writes",
                parse(&format!("{every}; B.write(orders/2)@400")),
            ),
            (
                "every member rewound, then A writes",
                parse(&format!("{every}; A.write(orders/2)@400")),
            ),
        ],
        &[(ORDERS, Some(&[1, 2]))],
    );
}

/// A removal does not bring back a document a delete at or below the target removed. C inserts
/// `orders/1` at t120 and B deletes it at t130; A takes the delete, C does not. B inserts it
/// again at t300, over its tombstone, and a retention pass collects every entry of B's at or
/// below t135. The rewind to t200 finds no entry of the document at or below the target and
/// removes it; the document was deleted at the target, so no member ends holding it, C's stale
/// t120 copy included.
#[test]
fn row_a_rewind_that_removes_a_document_brings_back_no_deleted_one() {
    let ops = parse(
        "A.create(orders)@100; B<-A entries; C<-A entries; C.write(orders/1)@120; B<-C entries; \
         A<-C entries; B.delete(orders/1)@130; A<-B entries; A.write(orders/3)@140; \
         B<-A entries; B.write(orders/1)@300; B.retention@1135; B.rewind@200",
    );
    row_strict_each(
        "a removal over a deleted document",
        &[("A holds the delete", ops)],
        &[(ORDERS, Some(&[3]))],
    );
}

/// A document deleted at the target keeps its delete's own tombstone. A and C miss B's t130
/// delete of `orders/1`; B inserts it again at t300 and is rewound to t200. The delete's entry
/// is at or below the target, so the rewind puts the document back to it, a tombstone at the
/// delete's stamp, which A and C take by entries over C's t120 copy. Removed instead, the
/// delete would be forgotten, and C's copy would come back to every member.
#[test]
fn row_a_rewind_keeps_the_tombstone_of_a_document_deleted_at_the_target() {
    let ops = parse(
        "A.create(orders)@100; B<-A entries; C<-A entries; C.write(orders/1)@120; B<-C entries; \
         A<-C entries; B.delete(orders/1)@130; A.write(orders/3)@140; B<-A entries; \
         B.write(orders/1)@300; B.rewind@200",
    );
    row_strict_each(
        "a document deleted at the target",
        &[("B alone rewound", ops)],
        &[(ORDERS, Some(&[3]))],
    );
}

/// A removed row that is itself a tombstone bounds the vectors as a live one does. B inserts
/// `orders/1` at t300 and deletes it at t310, both after the target; C's t150 insert, judged
/// against B's, reaches B in between. The rewind removes B's tombstone row, and B asks C again
/// for its write by entries.
#[test]
fn row_a_rewind_that_removes_a_deleted_document_asks_again_for_a_judged_write() {
    let ops = parse(
        "A.create(orders)@100; B<-A entries; C<-A entries; C.write(orders/1)@150; \
         B.write(orders/1)@300; B<-C entries; A<-C entries; B.delete(orders/1)@310; B.rewind@200",
    );
    row_strict_each(
        "a removed tombstone row",
        &[("B alone rewound", ops)],
        &[(ORDERS, Some(&[1]))],
    );
}

/// A judged write above a non-zero horizon still comes back by pure entries (ADR-246). B's
/// retention pass collects its own t155 entry, so the horizon is t155; C's t170 write of
/// `orders/1` loses on B to B's own t300 insert. The rewind to t200 removes the document and
/// floors at the horizon, below C's write, which B asks for again and takes.
#[test]
fn row_a_rewind_that_removes_a_document_asks_again_for_a_judged_write_above_the_horizon() {
    let ops = parse(
        "A.create(orders)@100; B<-A entries; C<-A entries; B.write(orders/2)@155; A<-B entries; \
         C<-B entries; C.write(orders/1)@170; B.write(orders/1)@300; B<-C entries; A<-C entries; \
         B.retention@1160; B.rewind@200",
    );
    row_strict("a judged write above the horizon", &ops, &[(ORDERS, Some(&[1, 2]))]);
}

/// A judged write at or below the horizon that arrived on time stays covered, and the
/// divergence check's repair heals it (accepted, ADR-246). C's t150 write of `orders/1` reaches
/// B before any retention pass and loses to B's own t300 insert; B's pass then collects its own
/// t155 entry, so the horizon is t155, above C's write. The rewind to t200 removes the document
/// and floors at the horizon: pure entries leave B without C's write, and the repaired and pages
/// routes converge. A target this close to the horizon is what it takes.
#[test]
fn a_removal_leaves_an_on_time_judged_write_at_or_below_the_horizon_to_the_repair() {
    let ops = parse(
        "A.create(orders)@100; B<-A entries; C<-A entries; C.write(orders/1)@150; \
         B.write(orders/2)@155; A<-B entries; C<-B entries; B.write(orders/1)@300; B<-C entries; \
         A<-C entries; B.retention@1160; B.rewind@200",
    );
    let expect: Expect = &[(ORDERS, Some(&[1, 2]))];
    for mut outcome in check_routes(&ops, &[Route::Entries, Route::Pages]) {
        expected_end(&ops, &mut outcome, expect);
        let failures: Vec<(Category, String)> = outcome
            .failures
            .iter()
            .filter(|f| f.category != Category::DocsAfterAgeOut)
            .map(|f| (f.category, f.detail.clone()))
            .collect();
        if outcome.route == Route::Entries {
            assert!(
                failures
                    .iter()
                    .any(|(c, d)| *c == Category::LostWrite && d.starts_with("B lacks orders/1")),
                "pinned: pure entries leave B without C's write: {failures:?}\n{}",
                outcome.report
            );
        } else {
            assert!(
                failures.is_empty(),
                "{:?} converges: {failures:?}\n{}",
                outcome.route,
                outcome.report
            );
        }
    }
}

/// A removal beside a late restored entry keeps what retention collected covered (ADR-243,
/// ADR-246). C's t120 insert of `orders/5` reaches B only after B's retention pass, below its
/// horizon; B then writes `orders/5` and inserts `orders/9` after the target. The rewind puts
/// `orders/5` back to C's late entry and removes `orders/9`, so the floor is the late entry,
/// below the horizon, and only the bound's `collected` term keeps B's own collected drop of
/// `items` covered.
#[test]
fn row_a_removal_beside_a_late_restored_entry_keeps_the_members_collected_drop() {
    let ops = parse(
        "A.create(orders)@100; A.create(items)@110; B<-A entries; C<-A entries; \
         B.drop(items)@170; A.write(orders/0)@190; B<-A entries; C.write(orders/5)@120; \
         B.retention@1730; B<-C entries; B.write(orders/5)@1800; B.write(orders/9)@1801; \
         B.rewind@1757; A.write(items/5)@1850; A.write(items/6)@1851",
    );
    row(
        "a removal beside a late restored entry",
        &[],
        &[("B's later writes discarded", ops)],
        &[(ORDERS, Some(&[0, 5])), (ITEMS, Some(&[5, 6]))],
    );
}

/// The schedule of the two rows below, up to the rewind.
const BESIDE_A_RESTORED_ENTRY_BELOW_THE_HORIZON: &str = "A.create(orders)@100; B<-A entries; \
     C<-A entries; C.write(orders/5)@120; A.write(orders/5)@150; B.write(orders/1)@170; \
     B.write(orders/2)@190; B.retention@1730; B<-C entries; B.write(orders/5)@1800; B<-A entries; \
     B.write(orders/9)@1801";

/// The stamp document `doc` of `orders` is held at on member `m`, as the model prints it.
fn held_at(cluster: &Cluster, m: u8, doc: i64) -> String {
    let (observed, _) = cluster.observe(m as usize).expect("observe");
    let coll = observed.collections.get(NAMES[ORDERS as usize]).expect("orders is held");
    let (stamp, _) = coll.documents.get(&doc).expect("the document is held");
    cluster.stamp(*stamp)
}

/// A removal beside a restored entry below the horizon. C's t120 insert of `orders/5` reaches B
/// late, below B's horizon t170; A's t150 insert of the same document reaches B only after B's own
/// t1800 write of it, loses there and is kept, marked (ADR-275). A's t150 is below the horizon, but
/// the fold holds C's t120, a live entry, below it, so it reads it: the rewind restores A's t150
/// itself (1 reverted, 1 removed: `orders/9`), and every route, pure entries included, ends as A and
/// C hold it. ADR-246's ground, the floor at a restored entry below the horizon, is held by the row
/// below, where A's t150 is no longer in B's log.
#[test]
fn row_a_removal_beside_a_restored_entry_below_the_horizon_floors_at_that_entry() {
    let ops = parse(&format!("{BESIDE_A_RESTORED_ENTRY_BELOW_THE_HORIZON}; B.rewind@1757"));
    row_strict(
        "a removal beside a restored entry below the horizon",
        &ops,
        &[(ORDERS, Some(&[1, 2, 5]))],
    );
}

/// The row above, with A's t150 entry taken out of B's log by hand before the rewind, as retention
/// takes an entry (the vectors are left as they were, so B still covers it): ADR-246's ground. The
/// rewind puts `orders/5` back to C's t120 entry and removes `orders/9`. The Entries leg holds the
/// floor: floored at t120, below the horizon, B asks A again for its t150 write and takes it by pure
/// entries; floored at the horizon, B would go on claiming it and never be sent it. The Pages leg pins
/// convergence only: the model's Pages route is an unconditional whole-database transfer, which
/// brings A's write whatever the floor.
#[test]
fn row_a_removal_beside_a_restored_entry_below_the_horizon_floors_at_it_when_the_judged_write_is_gone()
 {
    for route in [Route::Entries, Route::Pages] {
        let mut cluster = Cluster::new(base());
        cluster.run(&parse(BESIDE_A_RESTORED_ENTRY_BELOW_THE_HORIZON)).expect("the schedule runs");
        let judged = {
            let a = cluster.e(A as usize);
            let coll = a.get_collection(DB, NAMES[ORDERS as usize]).unwrap();
            crate::docs::record_stamp(a, &coll, &DocId::Int64(5))
                .unwrap()
                .expect("A holds its write")
        };
        assert_eq!(cluster.stamp(judged), "t150.1A", "premise: A's write");
        assert!(
            cluster.e(B as usize).has_oplog_entry(&judged).unwrap(),
            "premise: B's log keeps A's write"
        );
        cluster.e(B as usize).collect_oplog_entry_for_test(&judged);
        cluster.run(&parse("B.rewind@1757")).expect("the rewind runs");
        assert_eq!(held_at(&cluster, B, 5), "t120.1C", "premise: the rewind restores C's t120");
        let settled = settle(&mut cluster, route);
        let failures: Vec<&Failure> =
            settled.failures.iter().filter(|f| f.category != Category::DocsAfterAgeOut).collect();
        assert!(failures.is_empty(), "CLAIM ({route:?}): B converges: {failures:?}");
        assert_eq!(held_at(&cluster, B, 5), "t150.1A", "CLAIM ({route:?}): B takes A's t150 again");
    }
}

/// A removal asks again for nothing at or below the oplog horizon (ADR-246). C's t110 insert of
/// `orders/1` loses on B to B's t120 write and is witnessed only, so B appends no entry of C's.
/// B deletes the document at t130, every member applies the delete, and B's retention pass
/// collects the delete's entry and its tombstone (a one-second tombstone window here); C's
/// pass has not run. B inserts `orders/7` at t300 and is rewound to t200, which removes it.
/// Bounded below the horizon, B's coverage of C would fall to zero and B would take C's t110
/// insert back from C's oplog, and the count repair would spread it to every member.
#[test]
fn a_removal_does_not_ask_below_the_horizon_for_an_insert_whose_delete_was_collected() {
    let base = base();
    let mut cluster = Cluster::new(base);
    cluster
        .run(&parse(
            "A.create(orders)@100; B<-A entries; C<-A entries; C.write(orders/1)@110; \
             B.write(orders/1)@120; B<-C entries; B.delete(orders/1)@130; B.write(orders/3)@140; \
             C<-B entries; A<-B entries; A<-C entries; C<-A entries",
        ))
        .expect("the schedule runs");
    let collect = |cluster: &Cluster, m: u8| {
        cluster
            .e(m as usize)
            .collect_garbage_at(base + 1135, RetentionPolicy::new(1, 1))
            .expect("a retention pass");
    };
    let holds = |cluster: &Cluster, m: u8| {
        let e = cluster.e(m as usize);
        let coll = e.get_collection(DB, NAMES[ORDERS as usize]).unwrap();
        crate::docs::record_stamp(e, &coll, &DocId::Int64(1)).unwrap().is_some()
            && e.get(&coll, &DocId::Int64(1)).unwrap().is_some()
    };
    collect(&cluster, B);
    assert!([A, B, C].iter().all(|m| !holds(&cluster, *m)), "premise: every member deleted it");
    cluster.run(&parse("B.write(orders/7)@300; B.rewind@200")).expect("the rewind runs");
    cluster.run(&parse("B<-C entries")).expect("B pulls C before C's pass");
    assert!(!holds(&cluster, B), "B takes back nothing at or below its horizon");
    collect(&cluster, A);
    collect(&cluster, C);
    let settled = settle(&mut cluster, Route::Repaired);
    assert!(
        [A, B, C].iter().all(|m| !holds(&cluster, *m)),
        "no member holds the deleted document: {:?}",
        settled.failures.iter().map(|f| (f.category, f.detail.clone())).collect::<Vec<_>>()
    );
}

/// A removal after a retention pass keeps what retention collected covered (ADR-243): the
/// case of `row_a_rewind_after_retention_keeps_the_members_collected_drop`, with an insert of
/// B's after the target that the rewind removes. Bounded by what it keeps alone, B's own
/// origin, every entry of which retention collected, would fall below its collected drop.
#[test]
fn row_a_rewind_that_removes_a_document_after_retention_keeps_the_members_collected_drop() {
    let ops = vec![
        create(A, ORDERS, 100),
        create(A, ITEMS, 110),
        write(A, ORDERS, 1, 120),
        pull(B, A),
        pull(C, A),
        drop_coll(B, ITEMS, 170),
        write(C, ORDERS, 0, 190),
        pull(B, C),
        retention(B, 1730),
        write(B, ORDERS, 7, 1760),
        rewind(B, 1757),
        write(A, ITEMS, 5, 1800),
        write(A, ITEMS, 6, 1801),
    ];
    row(
        "a removal after retention",
        &[],
        &[("B's insert after the target removed", ops)],
        &[(ORDERS, Some(&[0, 1])), (ITEMS, Some(&[5, 6]))],
    );
}

/// A judged write below a kept entry of its origin (accepted, ADR-246). C writes `orders/1` at
/// t150, which loses on B to B's own t300 insert, and `orders/2` at t180, which B appends. The
/// rewind removes `orders/1`, but invariant I keeps B's coverage of C at the t180 entry it
/// keeps, above the judged write, so pure entries never send it again. The divergence check's
/// count half does: B holds one document fewer than its peers, and the replay from the
/// collection's creation brings C's write to a row B no longer holds.
#[test]
fn row_a_rewind_that_removes_a_document_below_a_kept_entry_of_the_judged_origin() {
    let ops = parse(
        "A.create(orders)@100; B<-A entries; C<-A entries; C.write(orders/1)@150; \
         C.write(orders/2)@180; B.write(orders/1)@300; B<-C entries; A<-C entries; B.rewind@200",
    );
    row(
        "a removal and a judged write below a kept entry",
        &[],
        &[("B alone rewound", ops)],
        &[(ORDERS, Some(&[1, 2]))],
    );
}

/// The residual of a removal (accepted as ADR-085's stale-rejoiner class, ADR-246), pinned by
/// its exact shape so that a change in it shows. C inserts `orders/1` at t120 and B deletes it
/// at t130; neither A nor C takes the delete before B's retention pass collects its entry. B
/// inserts the document again at t300, over its tombstone, and is rewound to t200: its oplog
/// holds no entry of the document at or below the target, so the rewind removes it, and the
/// delete, which only B applied and whose tombstone B replaced, is forgotten. A and C, which
/// missed the delete for longer than B's oplog window, hold the document from before it, and
/// it comes back to every member on the repaired and the pages routes.
#[test]
fn residual_a_rewind_forgets_a_delete_only_the_rewound_member_applied() {
    let ops = parse(
        "A.create(orders)@100; B<-A entries; C<-A entries; C.write(orders/1)@120; \
         B<-C entries; A<-C entries; B.delete(orders/1)@130; A.write(orders/3)@140; \
         B<-A entries; B.write(orders/1)@300; B.retention@1135; B.rewind@200",
    );
    for outcome in check_routes(&ops, &[Route::Entries, Route::Pages]) {
        if outcome.route == Route::Entries {
            continue;
        }
        let found: Vec<(Category, String)> =
            outcome.failures.iter().map(|f| (f.category, f.detail.clone())).collect();
        let expected: Vec<(Category, String)> = ["A", "B", "C"]
            .into_iter()
            .map(|m| {
                (
                    Category::LostDelete,
                    format!("{m} holds orders/1 at t120.1C, which a delete at t130.1B removed"),
                )
            })
            .collect();
        assert_eq!(
            found, expected,
            "{:?}: the residual's exact shape\n{}",
            outcome.route, outcome.report
        );
    }
}

/// A rewind puts back no version of a life a drop ended. B writes `items/1` at t120 and drops
/// `items` at t260; C takes both and creates `items` again at t330. A, which never heard of the
/// drop, writes `items/1` at t386 and C takes it into the life standing there. A's rewind to
/// t352 discards t386, which C holds, so every member is rewound to t352. C's oplog still holds
/// B's t120 entry, the latest of the document at or below the target, but it is of the life
/// the drop at t260 ended: at t352 the document did not exist in the standing life, so every
/// member ends without it. By pure entries too. The drop reaches C by entries, by a
/// whole-database page (no drop entry in C's oplog), or as the database's drop.
#[test]
fn row_a_rewind_puts_back_no_version_of_a_life_a_drop_ended() {
    let tail = "C.create(items)@330; A.write(items/1)@386; C<-A entries; A.rewind@352; \
                B.rewind@352; C.rewind@352";
    row_strict_each(
        "a version of an ended life",
        &[
            (
                "the drop by entries",
                parse(&format!(
                    "A.create(items)@100; B<-A entries; C<-A entries; B.write(items/1)@120; \
                     B.drop(items)@260; C<-B entries; {tail}"
                )),
            ),
            (
                "the drop by a whole-database page",
                parse(&format!(
                    "A.create(items)@100; B<-A entries; C<-A entries; B.write(items/1)@120; \
                     C<-B entries; B.drop(items)@260; C<-B whole; {tail}"
                )),
            ),
            (
                "the database's drop",
                parse(&format!(
                    "A.create(items)@100; B<-A entries; C<-A entries; B.write(items/1)@120; \
                     B.dropdb@260; C<-B entries; {tail}"
                )),
            ),
        ],
        &[(ITEMS, Some(&[]))],
    );
}

/// The same, with the write into the standing life a replacement: A held `items/1` in the life
/// the drop ended, so its t386 write is a `Replace`. C's oplog holds no entry of the document in
/// the standing life at or below the target, and a replacement says the document had a value
/// before it, which C does not hold: C refuses the rewind and names the document, as it refuses
/// one whose earlier value was collected or is held only as a page's state (ADR-044). A guess of
/// "absent" would be wrong for a page's row, which is a `Replace` with no history behind it.
/// Every member then ends with A's t386 write, which C still holds. Whether C held the document
/// in the ended life or not, and with the ended life's write stamped in the drop's own
/// millisecond (a tie on the `Hlc` is the drop's, ADR-236).
#[test]
fn row_a_rewind_refuses_a_replacement_whose_only_earlier_version_is_of_an_ended_life() {
    let tail = "C.create(items)@330; A.write(items/1)@386; C<-A entries; A.rewind@352; \
                B.rewind@352; C.rewind@352";
    let variants = [
        (
            "C held the document in the ended life",
            format!(
                "A.create(items)@100; B<-A entries; C<-A entries; C.write(items/1)@120; \
                 A<-C entries; B.drop(items)@260; C<-B entries; {tail}"
            ),
        ),
        (
            "C never held it",
            format!(
                "A.create(items)@100; B<-A entries; C<-A entries; A.write(items/1)@120; \
                 B.drop(items)@260; C<-B entries; {tail}"
            ),
        ),
        (
            "the ended life's write in the drop's millisecond",
            format!(
                "A.create(items)@100; B<-A entries; C<-A entries; A.write(items/1)@260; \
                 C<-A entries; B.drop(items)@260; C<-B entries; {tail}"
            ),
        ),
    ];
    for (variant, schedule) in variants {
        let ops = parse(&schedule);
        let mut outcomes = check_routes(&ops, &[Route::Entries, Route::Pages]);
        let mut bad = Vec::new();
        for outcome in &mut outcomes {
            expected_end(&ops, outcome, &[(ITEMS, Some(&[1]))]);
            let failures: Vec<String> = outcome
                .failures
                .iter()
                .filter(|f| f.category != Category::DocsAfterAgeOut)
                .map(|f| format!("{:?}: {}", f.category, f.detail))
                .collect();
            let held = ["  A:", "  B:", "  C:"].iter().all(|m| {
                outcome.report.lines().any(|l| {
                    l.starts_with(m) && l.contains("items:") && l.contains("docs [1@t386.1A]")
                })
            });
            // The repaired route's notes are the repair's own; the schedule's are on the others.
            let refused = outcome.route == Route::Repaired
                || outcome.report.contains("C rewind to t352 refused")
                    && outcome.report.contains("not in this member's oplog");
            if !failures.is_empty() || !held || !refused {
                bad.push(format!(
                    "{:?}: {failures:?}, every member holds t386: {held}, C refused: {refused}\n{}",
                    outcome.route, outcome.report
                ));
            }
        }
        assert!(
            bad.is_empty(),
            "a replacement in the standing life / {variant}:\n{}",
            bad.join("\n")
        );
    }
}

/// An entry stamped in the drop's own millisecond is of the life the drop ended (a tie on the
/// `Hlc` is the drop's, ADR-236). C writes `items/1` at t260 and B drops `items` at t260, both
/// minted without having seen the other; C takes the drop, which removes its write, and creates
/// `items` again at t330. The rewind to t352 does not put C's t260 version back. By pure entries
/// too.
#[test]
fn row_a_rewind_takes_an_entry_in_the_drops_millisecond_as_the_ended_lifes() {
    let ops = parse(
        "A.create(items)@100; B<-A entries; C<-A entries; C.write(items/1)@260; \
         B.drop(items)@260; C<-B entries; C.create(items)@330; A.write(items/1)@386; \
         C<-A entries; A.rewind@352; B.rewind@352; C.rewind@352",
    );
    row_strict_each("a tie with the drop", &[("every member rewound", ops)], &[(ITEMS, Some(&[]))]);
}

/// A write made after a drop by a member that never heard of it, before the collection was
/// created again, is of the standing life (ADR-236 keeps it), though it predates the creation:
/// the rewind puts it back. A writes `items/2` at t290, after B's drop at t260; C creates
/// `items` at t330 and takes it, then A's t386 replacement. Every member ends with `2@t290`. B,
/// which dropped the collection, judges A's t290 write before it holds the new life, and pure
/// entries do not bring it back to B with no rewind either; the repair loop and pages do.
#[test]
fn row_a_rewind_puts_back_a_write_made_after_the_drop_before_the_re_creation() {
    let ops = parse(
        "A.create(items)@100; B<-A entries; C<-A entries; B.drop(items)@260; \
         A.write(items/2)@290; C<-B entries; C.create(items)@330; C<-A entries; \
         A.write(items/2)@386; C<-A entries; A.rewind@352; B.rewind@352; C.rewind@352",
    );
    row(
        "a write between the drop and the re-creation",
        &[],
        &[("every member rewound", ops)],
        &[(ITEMS, Some(&[2]))],
    );
}

/// The removal of an ended life's version composes with ADR-246's: a write of the standing life
/// at or below the target that C judged against the write the rewind discards is taken again.
/// B writes `items/1` at t340 into the life C created; it reaches C after A's t386 write and
/// loses there. C's rewind removes the document (its t120 entry is of the ended life) and asks
/// B again, by entries, for what it judged. Every member ends with `1@t340`. By pure entries
/// too.
#[test]
fn row_a_rewind_that_removes_an_ended_lifes_version_asks_again_for_a_judged_write() {
    let ops = parse(
        "A.create(items)@100; B<-A entries; C<-A entries; B.write(items/1)@120; \
         B.drop(items)@260; C<-B entries; C.create(items)@330; B<-C entries; \
         B.write(items/1)@340; A.write(items/1)@386; C<-A entries; C<-B entries; \
         A.rewind@352; B.rewind@352; C.rewind@352",
    );
    row_strict_each(
        "an ended life's version and a judged write",
        &[("every member rewound", ops)],
        &[(ITEMS, Some(&[1]))],
    );
}

/// The control: a version of the standing life at or below the target is put back. C writes
/// `items/1` at t340 into the life it created at t330, and the rewind to t352 puts it back on
/// every member, B's t120 version of the ended life notwithstanding.
#[test]
fn row_a_rewind_puts_back_the_standing_lifes_version_over_an_ended_lifes() {
    let ops = parse(
        "A.create(items)@100; B<-A entries; C<-A entries; B.write(items/1)@120; \
         B.drop(items)@260; C<-B entries; C.create(items)@330; C.write(items/1)@340; \
         A.write(items/1)@386; C<-A entries; A.rewind@352; B.rewind@352; C.rewind@352",
    );
    row_strict_each(
        "the standing life's version",
        &[("every member rewound", ops)],
        &[(ITEMS, Some(&[1]))],
    );
}

/// ADR-236's residual 1, accepted as by design, pinned by its exact shape
/// so that a change in it shows. A drops the database while holding `items`, and buries it with
/// an entry of its own stamp (t130.2A). B drops the database later, never having held `items`,
/// and meets its creation only under its own drop, so it records the second drop's expansion
/// (t190.1B). The entries routes end with the two stamps; that decides nothing, since both
/// members lack `items` under the database's tombstone t190.1B. Pages carry both and converge.
#[test]
fn known_residual_two_drops_of_one_database_the_first_dropper_held_the_collection() {
    let ops = parse("B.create(orders)@90; A.create(items)@110; A.dropdb@130; B.dropdb@190");
    if census_takes("known residual", &ops, &[("as found", vec![])], &[]) {
        return;
    }
    let outcomes = check(&ops);
    let found: Vec<(Route, Vec<(Category, String)>)> = outcomes
        .iter()
        .map(|o| (o.route, o.failures.iter().map(|f| (f.category, f.detail.clone())).collect()))
        .collect();
    assert_eq!(
        found,
        vec![(Route::Entries, vec![]), (Route::Repaired, vec![]), (Route::Pages, vec![])],
        "{}",
        render(&ops, &outcomes)
    );
}

/// ADR-236's residual 1 in its other shape, pinned the same way: the collection's own drop
/// (A drops `orders`, t150.1A) against a later database drop's expansion (C drops the
/// database, never having held `orders`, and meets its creation only under that drop,
/// t200.1C).
#[test]
fn known_residual_a_collections_own_drop_and_a_later_database_drop() {
    let ops = parse("A.create(orders)@100; C.create(items)@160; A.drop(orders)@150; C.dropdb@200");
    if census_takes("known residual, own drop", &ops, &[("as found", vec![])], &[]) {
        return;
    }
    let outcomes = check(&ops);
    let found: Vec<(Route, Vec<(Category, String)>)> = outcomes
        .iter()
        .map(|o| (o.route, o.failures.iter().map(|f| (f.category, f.detail.clone())).collect()))
        .collect();
    let known = vec![(Category::KnownSubsumed, "A/C orders: t150.1A vs t200.1C".to_string())];
    assert_eq!(
        found,
        vec![(Route::Entries, known.clone()), (Route::Repaired, known), (Route::Pages, vec![])],
        "{}",
        render(&ops, &outcomes)
    );
}

/// ADR-236's residual 4, CLOSED by the remake on every route (it was accepted, with the divergence repair restoring it, and pinned by
/// its exact failures). C writes `orders/2` into its life after A's database drop (t150.1C), B takes that life by a whole page and writes
/// the document again (t160.1B). A, holding the drop, used to refuse B's life on a whole page and take the write as history, and C was
/// granted past B's write, so the three members held different documents. Now A holds the name's row, so each write above the drop is a
/// fact above the floor that makes the collection again on A from the row: every member ends in one life holding `orders/2` at t160.1B,
/// on the entries route, the repaired route and the pages route. The document repair that once restored it (ADR-237) is pinned by
/// `converge_tests::a_newer_live_row_is_applied_over_a_held_live_row`, which this schedule no longer needs to reach.
#[test]
fn residual_4_is_closed_by_the_remake_on_all_three_routes() {
    let ops = parse(
        "A.create(orders)@100; C.create(orders)@110; A.dropdb@130; C.write(orders/2)@150; \
         B<-C whole; B.write(orders/2)@160",
    );
    if census_takes(
        "known residual, a later write granted past",
        &ops,
        &[("as found", vec![])],
        &[],
    ) {
        return;
    }
    let outcomes = check(&ops);
    let found: Vec<(Route, Vec<(Category, String)>)> = outcomes
        .iter()
        .map(|o| (o.route, o.failures.iter().map(|f| (f.category, f.detail.clone())).collect()))
        .collect();
    assert_eq!(
        found,
        vec![(Route::Entries, vec![]), (Route::Repaired, vec![]), (Route::Pages, vec![])],
        "{}",
        render(&ops, &outcomes)
    );
}

// `residual_4_is_closed_by_the_document_repair` (ADR-237) is retired in 0.62.0: its premise, "the residual stands before the repair" (C
// granted past B's write), no longer arises, since the remake closes it on every route (the test above). The Converge pull of a newer
// write over a held older one, which it also exercised, is pinned by `converge_tests::a_newer_live_row_is_applied_over_a_held_live_row`.

// -- Generated schedules -------------------------------------------------------------------

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

/// Whether a schedule collects garbage.
fn collects(ops: &[Op]) -> bool {
    ops.iter().any(|o| matches!(o.step, Step::Gc { .. } | Step::AgeOut { .. }))
}

/// Whether the schedule without its collection steps still fails on `route` with at
/// least `signature`: if not, the divergence is the collection's, a tombstone collected
/// before every member applied it (ADR-085's resurrection case, by design).
fn reproduces_without_collection(ops: &[Op], route: Route, signature: &[Category]) -> bool {
    let kept: Vec<Op> = ops
        .iter()
        .filter(|o| !matches!(o.step, Step::Gc { .. } | Step::AgeOut { .. }))
        .copied()
        .collect();
    let got = route_signature(&kept, route);
    signature.iter().all(|c| got.contains(c))
}

/// Failing schedules by route and signature.
type Groups = BTreeMap<(Route, Vec<Category>), Vec<(String, Vec<Op>)>>;

/// Run `schedules`, group the failures by route and signature, minimise the first of
/// each group, and fail with the summary.
fn sweep(label: &str, schedules: impl Iterator<Item = (String, Vec<Op>)>) {
    let started = std::time::Instant::now();
    let mut groups: Groups = BTreeMap::new();
    let mut needed_repair: BTreeMap<Vec<Category>, usize> = BTreeMap::new();
    let mut ran = 0usize;
    let mut created_differs = 0usize;
    let mut fallbacks = 0usize;
    let mut aged = 0usize;
    let mut subsumed: BTreeMap<Route, usize> = BTreeMap::new();
    let mut known: BTreeMap<Route, usize> = BTreeMap::new();
    let mut by_design: BTreeMap<(Route, Vec<Category>), usize> = BTreeMap::new();
    let mut subsumed_example: Option<(Route, String, Vec<Op>)> = None;
    let mut classes = String::new();
    let schedules: Vec<(String, Vec<Op>)> = schedules.collect();
    let threads =
        env_u64("CONV_THREADS", std::thread::available_parallelism().map_or(4, |n| n.get() as u64))
            as usize;
    let next = std::sync::atomic::AtomicUsize::new(0);
    let results: Vec<std::sync::Mutex<Option<Vec<RouteOutcome>>>> =
        schedules.iter().map(|_| std::sync::Mutex::new(None)).collect();
    std::thread::scope(|scope| {
        for _ in 0..threads.max(1) {
            scope.spawn(|| {
                loop {
                    let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let Some((_, ops)) = schedules.get(i) else { break };
                    *results[i].lock().unwrap() = Some(check(ops));
                }
            });
        }
    });
    for ((id, ops), result) in schedules.iter().zip(results) {
        let (id, ops) = (id.clone(), ops.clone());
        ran += 1;
        aged += usize::from(ops.iter().any(|o| matches!(o.step, Step::AgeOut { .. })));
        let outcomes = result.into_inner().unwrap().expect("ran");
        // The repair loop converged it: the repaired route is clean, or fails only past
        // retention (by design, below), which also leaves the pure entries route failing
        // where the schedule without its collection step converges.
        let repaired_ok = outcomes.iter().any(|o| {
            o.route == Route::Repaired && {
                let signature: Vec<Category> = o.signature().into_iter().collect();
                signature.is_empty()
                    || (collects(&ops)
                        && !signature.contains(&Category::Error)
                        && !reproduces_without_collection(&ops, Route::Repaired, &signature))
            }
        });
        for outcome in &outcomes {
            created_differs +=
                usize::from(outcome.route == Route::Pages && outcome.created_differs);
            fallbacks += usize::from(outcome.route == Route::Entries && outcome.fallbacks > 0);
            if outcome.route != Route::Entries
                && outcome.failures.iter().any(|f| f.category == Category::KnownSubsumed)
            {
                *known.entry(outcome.route).or_default() += 1;
            }
            if outcome.route != Route::Entries
                && outcome.failures.iter().any(|f| f.category == Category::TombstoneSubsumed)
            {
                *subsumed.entry(outcome.route).or_default() += 1;
                if subsumed_example.is_none() {
                    subsumed_example = Some((outcome.route, id.clone(), ops.clone()));
                }
            }
            let signature: Vec<Category> = outcome.signature().into_iter().collect();
            let mut class = |class: &str| {
                let _ = writeln!(classes, "{id}\t{:?}\t{signature:?}\t{class}", outcome.route);
            };
            if signature.is_empty() {
                class("ok");
                continue;
            }
            if outcome.route == Route::Entries
                && repaired_ok
                && !signature.contains(&Category::Error)
            {
                class("needed repair");
                *needed_repair.entry(signature).or_default() += 1;
                continue;
            }
            if collects(&ops) && !reproduces_without_collection(&ops, outcome.route, &signature) {
                class("past retention");
                *by_design.entry((outcome.route, signature)).or_default() += 1;
                continue;
            }
            class("failing");
            groups.entry((outcome.route, signature)).or_default().push((id.clone(), ops.clone()));
        }
    }
    // Each route run's signature and how the sweep classified it, one line each, to compare
    // two builds' runs schedule by schedule.
    if let Ok(path) = std::env::var("CONV_CLASSES") {
        std::fs::write(path, &classes).unwrap();
    }
    let elapsed = started.elapsed();
    let mut out = String::new();
    let _ = writeln!(
        out,
        "{label}: {ran} schedules ({aged} with an age-out), each settled by entries, by entries \
         with the repair loop, and by pages, in {elapsed:?}; {} failing groups; `created` \
         differed at the end (pages route) in {created_differs}; the pure entries route needed a \
         page in {fallbacks}; pure entries left divergence the repair loop then converged in: \
         {needed_repair:?}; a subsumed tombstone difference in {subsumed:?}; the known \
         subsumed difference ADR-236 accepts (its residual 1) in {known:?}; a divergence \
         that needs a collection step (gone without it: past retention, by design under \
         ADR-085) in {by_design:?}",
        groups.len()
    );
    if let Some((route, id, ops)) = &subsumed_example {
        let want: BTreeSet<Category> = BTreeSet::new();
        let small = minimise_on(ops, *route, &want, Category::TombstoneSubsumed);
        let _ = writeln!(
            out,
            "== subsumed tombstone example, {id}, minimised to {} steps",
            small.len()
        );
        out.push_str(&render(&small, &run_route(&small, *route)));
    }
    let minimise_cap = env_u64("CONV_MINIMISE", 3) as usize;
    for ((route, signature), members) in &groups {
        let _ = writeln!(
            out,
            "== {route:?} {signature:?}: {} schedule(s), first {}",
            members.len(),
            members[0].0
        );
        let mut seen = BTreeSet::new();
        for (id, ops) in members.iter().take(minimise_cap) {
            let want: BTreeSet<Category> = signature.iter().copied().collect();
            let small = minimise(ops, *route, &want);
            if !seen.insert(show(&small)) {
                let _ = writeln!(out, "-- {id}: minimises to the same schedule as above");
                continue;
            }
            let outcomes = run_route(&small, *route);
            let _ = writeln!(out, "-- {id}, minimised from {} to {} steps", ops.len(), small.len());
            out.push_str(&render(&small, &outcomes));
        }
    }
    println!("{out}");
    if let Ok(path) = std::env::var("CONV_REPORT") {
        std::fs::write(path, &out).unwrap();
    }
    assert!(groups.is_empty(), "{out}");
}

/// The seeded generator: `CONV_SEEDS` schedules (default 200) from `CONV_SEED_START`,
/// each 8 to 12 steps. `CONV_CLASSES` names a file for each route run's signature and class.
#[test]
#[ignore = "the model's long run; see the convergence model test report"]
fn generated_schedules() {
    let start = env_u64("CONV_SEED_START", 0);
    let count = env_u64("CONV_SEEDS", 200);
    let track = if std::env::var("CONV_TRACK").is_ok_and(|t| t == "aged") {
        Track::AgedOut
    } else {
        Track::Full
    };
    sweep(
        &format!("generated {track:?}"),
        (start..start + count).map(move |seed| {
            let len = 8 + (seed % 5) as usize;
            (format!("seed {seed} len {len} {track:?}"), generate(seed, len, track))
        }),
    );
}

/// One seed, printed in full: `CONV_SEED=n`.
#[test]
#[ignore = "reproduces one generated schedule"]
fn one_seed() {
    let seed = env_u64("CONV_SEED", 0);
    let len = 8 + (seed % 5) as usize;
    let track = if std::env::var("CONV_TRACK").is_ok_and(|t| t == "aged") {
        Track::AgedOut
    } else {
        Track::Full
    };
    let ops = generate(seed, len, track);
    println!("{}", render(&ops, &check(&ops)));
}

/// One schedule, printed in full: `CONV_SCHEDULE="A.create(orders)@100; B<-A entries"`.
#[test]
#[ignore = "reproduces one schedule"]
fn one_schedule() {
    let ops = parse(&std::env::var("CONV_SCHEDULE").expect("CONV_SCHEDULE"));
    assert_eq!(parse(&show(&ops)), ops, "the printed form reads back");
    println!("{}", render(&ops, &check(&ops)));
}

/// The reduced alphabet, every schedule up to `CONV_DEPTH` steps (default 4), with
/// the steps that cannot do anything pruned (a write or a drop on a member that cannot
/// hold the collection yet, a delivery from a member that knows nothing the receiver
/// does not): such a schedule is the shorter one without the step, enumerated too.
#[test]
#[ignore = "the model's exhaustive run; see the convergence model test report"]
fn exhaustive_reduced_alphabet() {
    let depth = env_u64("CONV_DEPTH", 4) as usize;
    let alphabet: Vec<Step> = vec![
        Create { m: A, c: ORDERS },
        Create { m: B, c: ORDERS },
        Write { m: A, c: ORDERS, d: 1 },
        Write { m: B, c: ORDERS, d: 2 },
        Drop { m: A, c: ORDERS },
        DropDb { m: B },
        Pull { to: B, from: A },
        Pull { to: A, from: B },
        PullShort { to: B, from: A },
        Whole { to: C, from: B },
        Scoped { to: C, from: A, c: ORDERS },
        Restart { m: B },
    ];
    let schedules = enumerate(&alphabet, depth);
    sweep(
        &format!("exhaustive depth {depth}"),
        schedules.into_iter().enumerate().map(|(i, ops)| (format!("#{i}"), ops)),
    );
}

/// Every schedule of 1..=`depth` steps over `alphabet` in which every step can do
/// something, timed `100 + 10 * position` (the reduced alphabet has no skew).
pub(crate) fn enumerate(alphabet: &[Step], depth: usize) -> Vec<Vec<Op>> {
    #[derive(Clone)]
    struct Knows {
        /// Local steps each member may know of, as a bit set over positions.
        knows: [u64; 3],
        may_hold: [bool; 3],
    }
    fn effective(step: Step, k: &Knows, position: usize) -> Option<Knows> {
        let mut next = k.clone();
        match step {
            Create { m, .. } | Stage { m, .. } | Bind { m, .. } => {
                next.may_hold[m as usize] = true;
                next.knows[m as usize] |= 1 << position;
            }
            Write { m, .. }
            | Drop { m, .. }
            | Index { m, .. }
            | DropIndex { m, .. }
            | Delete { m, .. }
            | DropDb { m } => {
                if !k.may_hold[m as usize] {
                    return None;
                }
                next.knows[m as usize] |= 1 << position;
            }
            Pull { to, from }
            | PullShort { to, from }
            | Whole { to, from }
            | Scoped { to, from, .. } => {
                let (to, from) = (to as usize, from as usize);
                if k.knows[from] & !k.knows[to] == 0 {
                    return None;
                }
                next.knows[to] |= k.knows[from];
                next.may_hold[to] |= k.may_hold[from];
            }
            Restart { m }
            | Gc { m }
            | AgeOut { m }
            | Purge { m }
            | Retention { m }
            | Rewind { m } => {
                if k.knows[m as usize] == 0 {
                    return None;
                }
            }
            PurgerOff => {}
        }
        Some(next)
    }
    let mut out = Vec::new();
    let mut frontier: Vec<(Vec<Op>, Knows)> =
        vec![(Vec::new(), Knows { knows: [0; 3], may_hold: [false; 3] })];
    for position in 0..depth {
        let mut next_frontier = Vec::new();
        for (ops, k) in &frontier {
            for step in alphabet {
                if let Some(k2) = effective(*step, k, position) {
                    let mut ops2 = ops.clone();
                    ops2.push(Op { step: *step, t: 100 + 10 * position as u32 });
                    out.push(ops2.clone());
                    next_frontier.push((ops2, k2));
                }
            }
        }
        frontier = next_frontier;
    }
    out
}

#[test]
#[ignore = "timing probe"]
fn timing_probe() {
    let n = env_u64("CONV_N", 10);
    let _ = templates();
    for _ in 0..3 {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let t0 = std::time::Instant::now();
        std::fs::copy(&templates()[0], &path).unwrap();
        let copied = t0.elapsed();
        let e = Engine::open(&path).unwrap();
        let opened = t0.elapsed();
        let c = e.commits();
        drop(e);
        println!(
            "copy {copied:?} open {opened:?} commits at open {c} size {}",
            std::fs::metadata(&path).unwrap().len()
        );
    }
    let started = std::time::Instant::now();
    let mut commits = 0;
    for seed in 0..n {
        let ops = generate(seed, 10, Track::Full);
        let t0 = std::time::Instant::now();
        let mut cluster = Cluster::new(base());
        let opened = t0.elapsed();
        cluster.run(&ops).unwrap();
        let ran = t0.elapsed();
        let c0: u64 = (0..3).map(|m| cluster.e(m).commits()).sum();
        cluster.quiesce(Route::Entries).unwrap();
        let q = t0.elapsed();
        let c1: u64 = (0..3).map(|m| cluster.e(m).commits()).sum();
        commits += c1;
        println!("seed {seed}: open {opened:?} run {ran:?} quiesce {q:?} commits {c0} -> {c1}");
    }
    println!("{n} in {:?}, {commits} commits", started.elapsed());
}

#[test]
fn the_enumeration_counts() {
    let alphabet = [Create { m: A, c: ORDERS }, Pull { to: B, from: A }];
    // A.create; A.create,A.create(no: held is still "may do"); B<-A after a create.
    let all = enumerate(&alphabet, 2);
    assert!(
        all.iter().all(|ops| ops[0].step == Create { m: A, c: ORDERS }),
        "a first delivery does nothing"
    );
}

/// F7's stop. An index created after a concurrent drop and
/// dropped again before the drop arrives: the creating member buried the life (nothing
/// was stamped after the drop) and still served the `CreateIndex`; every member that
/// lacked the collection stopped at it on every round, and A's later write in another
/// collection never reached them by entries or by the repair. the index's
/// tombstone is a fact above the drop, so the keep test spares the life (re-dated, empty), and
/// a member that holds the row makes the collection again at the `CreateIndex` and does not
/// stop: `orders` stands, empty, on every member.
#[test]
fn finding_f7_an_index_created_and_dropped_after_a_drop_wedges_the_window() {
    finding(
        "F7 wedge",
        "A.create(items)@100; A.create(orders)@110; C<-A entries; C.drop(orders)@150; \
         A.index(orders,k_1:asc)@200; A.dropindex(orders,k_1)@210; A<-C entries; \
         A.write(items/1)@220",
        &[(ORDERS, Some(&[])), (ITEMS, Some(&[1]))],
    );
}

/// F10/F11's class (ADR-236 item 6). A life a page installs over a floor its
/// clock trails: the floor (the drop's tombstone, recorded from a relay's scoped page) and
/// the creation are both stamps the senders' coverage does not name, so neither moves
/// C's clock, and C's write into the life is minted below the floor. Every other member
/// takes it as history; C keeps it. Item 6 mints a local creation and a local drop above
/// what they change, not a write.
#[test]
fn finding_f10_a_write_into_a_life_a_page_installed_over_an_unwitnessed_floor() {
    finding(
        "item 6 write",
        "A.create(orders)@300; A.drop(orders)@310; B<-A scoped(orders); C<-B scoped(orders); \
         A.create(orders)@320; B<-A scoped(orders); C<-B scoped(orders); C.write(orders/1)@205",
        &[(ORDERS, Some(&[1]))],
    );
}

/// F7's stop, the generator's own shape (seed 13739, minimised): no
/// delivery in the schedule at all. B's life was buried by A's drop at quiescence with
/// nothing stamped after it (the index was dropped), and A and C stopped at B's
/// `CreateIndex` for good. Visible only to the `Wedged` check or a later write;
/// `finding_f7_seed_13739_without_the_write` is the shape with no write. the
/// dropped index's tombstone keeps B's life (re-dated, empty), and every member holds `orders`, empty.
#[test]
fn finding_f7_seed_13739_without_the_write() {
    finding(
        "F7 seed 13739, no write",
        "B.create(orders)@120; A.create(orders)@130; A.drop(orders)@140; \
         B.index(orders,k_1:desc)@160; B.dropindex(orders,k_1)@170",
        &[(ORDERS, Some(&[]))],
    );
}

#[test]
fn finding_f7_seed_13739_wedges_without_a_visible_difference() {
    finding(
        "F7 seed 13739",
        "B.create(items)@110; B.create(orders)@120; A.create(orders)@130; A.drop(orders)@140; \
         B.index(orders,k_1:desc)@160; B.dropindex(orders,k_1)@170; B.write(items/1)@180",
        &[(ORDERS, Some(&[])), (ITEMS, Some(&[1]))],
    );
}

/// F18 (generated Full seed 48093, minimised). C creates `orders` after A's, B takes C's life
/// by a whole page, writes into it after A's database drop and, later, makes an index on it.
/// At quiescence A takes B's whole page while B's life is still the one the drop covers
/// (created before it): A refuses the life, and the page granted A the coverage of its
/// index's entry, made after the drop, which A never held. C then takes A's whole page and is
/// granted the same coverage; C keeps its own life, re-dated by A's carried drop with the
/// write, and never receives the index. Nothing repairs a definition, so C lacked it for good
/// on the entries routes. A refused life's definition stamped after the drop is not granted
/// (ADR-236 item 4): A takes it once the life it belongs to reaches it, as by entries.
#[test]
fn finding_f18_seed_48093_an_index_on_a_kept_life_is_granted_past_a_member_that_refused_it() {
    finding(
        "F18 seed 48093",
        "A.create(orders)@100; C.create(orders)@110; A.dropdb@130; B<-C whole; \
         B.write(orders/2)@160; C<-B entries; B.index(orders,k_1:asc)@210",
        &[(ORDERS, Some(&[2]))],
    );
}

/// F18 by the collection's own drop: A drops `orders` (its own life) in place of the
/// database. C's life was created before that drop too, so A refuses it the same way.
#[test]
fn finding_f18_the_same_by_a_collection_drop() {
    finding(
        "F18 by a collection drop",
        "A.create(orders)@100; C.create(orders)@110; A.drop(orders)@130; B<-C whole; \
         B.write(orders/2)@160; C<-B entries; B.index(orders,k_1:asc)@210",
        &[(ORDERS, Some(&[2]))],
    );
}

/// ADR-236's residual 1 in the drops' own `Hlc` (generated Full seeds 27993 and 41044,
/// AgedOut 20069): the collection's own drop (t190.1A) and a later database drop's expansion
/// (t190.1C) tie in `Hlc` and differ by node. The same shape as the row above, classified as
/// it is: both members lack `orders` under the database's tombstone t190.1C.
#[test]
fn known_residual_a_collections_own_drop_and_a_later_database_drop_in_one_hlc() {
    let ops = parse("A.create(orders)@120; C.create(items)@160; C.dropdb@190; A.drop(orders)@190");
    if census_takes("known residual, one hlc", &ops, &[("as found", vec![])], &[]) {
        return;
    }
    let outcomes = check(&ops);
    let found: Vec<(Route, Vec<(Category, String)>)> = outcomes
        .iter()
        .map(|o| (o.route, o.failures.iter().map(|f| (f.category, f.detail.clone())).collect()))
        .collect();
    let known = vec![(Category::KnownSubsumed, "A/C orders: t190.1A vs t190.1C".to_string())];
    assert_eq!(
        found,
        vec![(Route::Entries, known.clone()), (Route::Repaired, known), (Route::Pages, vec![])],
        "{}",
        render(&ops, &outcomes)
    );
}

/// F19 (generated Full seed 86387, minimised). A's database drop buries A's own life of
/// `orders` at t160.2A; C takes A's whole page and creates `orders` over that tombstone
/// (created t160.3, floor t160.2). B, holding its own life (t130.1), takes C's scoped page:
/// the page's floor ends B's life (ADR-235), and with no tombstone on a scoped page the burial
/// was stamped `Stamp(floor, C)` = t160.2C (ADR-236 item 7), which sorts above the real
/// tombstone t160.2A by node, so the real one never replaced it: B held `orders@t160.2C` for
/// good, A and C `orders@t160.2A` (`TombstoneNode` on Entries and Repaired), and pages carried
/// the synthetic stamp to everyone. The burial is stamped with the zero node now, below any
/// real drop in its `Hlc`, which replaces it.
#[test]
fn finding_f19_seed_86387_a_floor_burial_stamp_tied_the_real_tombstone_by_node() {
    finding(
        "F19 seed 86387",
        "A.create(orders)@130; B.create(orders)@130; A.dropdb@160; C<-A whole; \
         C.create(orders)@150; B<-C scoped(orders)",
        &[(ORDERS, Some(&[]))],
    );
}
